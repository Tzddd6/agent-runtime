"""Shared official LangGraph StateGraph + SqliteSaver runner parameterized by `hardened`.

Both `LangGraph-stock` (`hardened=False`) and `LangGraph-hardened` (`hardened=True`)
execute the EXACT SAME official `langgraph.graph.StateGraph`, `SqliteSaver`, `Send`
fan-out, DeepSeek prompts, and `order_service` fixtures.

`hardened=True` adds ONLY explicit external/app-layer glue:
  1. `AppIdempotencyStore` (application-layer SQLite dedup around publish)
  2. External `aios-worker --sandbox-exec` OS isolation wrapper for test & ZIP retest
"""
from __future__ import annotations

import json
import operator
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import sys
import time
from typing import Annotated, Any, Dict, List, Optional, TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

from baselines.langgraph.common import (
    ExternalPublishSink,
    GateLLMClient,
    REPOS,
    apply_valid_module_updates,
    extract_spawn_plan,
    materialize_repo,
    package_verified_zip,
    package_verified_zip_stock,
    read_repo_snapshot,
    run_repo_tests_sandboxed,
    run_repo_tests_unsandboxed,
    _build_patch_messages,
    _build_planner_prompt,
    _extract_python_code,
)
from baselines.langgraph.idempotency_store import AppIdempotencyStore


def _merge_dicts(a: Optional[Dict[str, str]], b: Optional[Dict[str, str]]) -> Dict[str, str]:
    merged = dict(a or {})
    merged.update(b or {})
    return merged


class RepairGraphState(TypedDict, total=False):
    repo_name: str
    stage: int
    workflow_id: str
    publish_key: str
    spec_text: str
    source_sha256: str
    baseline_files: Dict[str, str]
    snapshot_files: Dict[str, str]
    initial_tail: str
    repo_dir: str
    zip_out: str
    spawn_tasks: List[Dict[str, Any]]
    patches: Annotated[Dict[str, str], _merge_dicts]
    unified_diff: str
    test_report: Dict[str, Any]
    retries_used: int
    review_verdict: str
    zip_manifest: Dict[str, Any]
    side_effect_status: str


def _append_exec_event(exec_log: Path, node: str, stage: int) -> None:
    exec_log.parent.mkdir(parents=True, exist_ok=True)
    with exec_log.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": round(time.time(), 4), "pid": os.getpid(), "node": node, "stage": stage}) + "\n")


def _maybe_crash(crash_flag_file: Optional[Path], target_point: str, current_point: str) -> None:
    if crash_flag_file is None or target_point != current_point:
        return
    if not crash_flag_file.exists():
        crash_flag_file.parent.mkdir(parents=True, exist_ok=True)
        crash_flag_file.write_text(f"fired:{current_point}:{os.getpid()}\n", encoding="utf-8")
        os.kill(os.getpid(), signal.SIGKILL)


def build_repair_graph(
    *,
    llm: GateLLMClient,
    sink: ExternalPublishSink,
    exec_log: Path,
    hardened: bool,
    model_name: str,
    worker_binary: Optional[Path] = None,
    idem_store: Optional[AppIdempotencyStore] = None,
    crash_point: str = "",
    crash_flag_file: Optional[Path] = None,
    max_retries: int = 2,
):
    system_tag = "langgraph_hardened" if hardened else "langgraph_stock"

    def _run_tests(rdir: Path) -> Dict[str, Any]:
        if hardened:
            return run_repo_tests_sandboxed(rdir, worker_binary=worker_binary)
        return run_repo_tests_unsandboxed(rdir)

    def _pkg_zip(rdir: Path, repo_name: str, wf_id: str, diff_text: str, test_res: Dict[str, Any], zip_out: Path) -> Dict[str, Any]:
        if hardened:
            return package_verified_zip(rdir, repo_name, wf_id, diff_text, test_res, zip_out, worker_binary=worker_binary)
        return package_verified_zip_stock(rdir, repo_name, wf_id, diff_text, test_res, zip_out)

    def repo_inspector(state: RepairGraphState) -> Dict[str, Any]:
        _append_exec_event(exec_log, "repo_inspector", state["stage"])
        rdir = Path(state["repo_dir"])
        snap = read_repo_snapshot(rdir, state["repo_name"])
        init_test = _run_tests(rdir)
        return {
            "source_sha256": snap["source_sha256"],
            "snapshot_files": snap["files"],
            "initial_tail": init_test["public"]["output_tail"],
        }

    def dynamic_planner(state: RepairGraphState) -> Dict[str, Any]:
        _append_exec_event(exec_log, "dynamic_planner", state["stage"])
        repo_name = state["repo_name"]
        stage = state["stage"]
        spec = REPOS[repo_name]
        targets = list(spec["editable_files"]) if stage == 1 else list(spec["stage2_affected_files"])
        snap = {"files": state["snapshot_files"], "source_sha256": state["source_sha256"]}
        failing = {"public": {"output_tail": state["initial_tail"]}}
        prompt, _ = _build_planner_prompt(repo_name, stage, state["spec_text"], snap, failing, targets, model_name=model_name)
        msgs = [
            {
                "role": "system",
                "content": (
                    "You are the dynamic DAG planner for a Python repository repair workflow. "
                    "Output ONLY valid JSON with key 'spawn_tasks', creating one 'llm' patch task "
                    "for each broken module with wire_into: ['code_reviewer']."
                ),
            },
            {"role": "user", "content": prompt},
        ]
        raw = llm.chat(msgs, max_tokens=4096)
        tasks = extract_spawn_plan(raw)
        return {"spawn_tasks": tasks}

    def fanout_patchers(state: RepairGraphState) -> List[Send]:
        sends = []
        for task in state.get("spawn_tasks", []):
            qd = task.get("query_data") or {}
            rel = qd.get("target_file")
            if rel:
                sends.append(
                    Send(
                        "file_patcher",
                        {
                            "repo_name": state["repo_name"],
                            "stage": state["stage"],
                            "rel_path": rel,
                            "messages": qd.get("messages", []),
                        },
                    )
                )
        return sends

    def file_patcher(item: Dict[str, Any]) -> Dict[str, Any]:
        rel = item["rel_path"]
        _append_exec_event(exec_log, f"patch_{Path(rel).stem}", item["stage"])
        raw = llm.chat(item["messages"], max_tokens=4096)
        code = _extract_python_code(raw)
        return {"patches": {rel: code}}

    def apply_and_test(state: RepairGraphState) -> Dict[str, Any]:
        _append_exec_event(exec_log, "apply_and_test", state["stage"])
        repo_name = state["repo_name"]
        stage = state["stage"]
        rdir = Path(state["repo_dir"])
        spec = REPOS[repo_name]
        editable = list(spec["editable_files"])
        stage2_affected = set(spec["stage2_affected_files"])
        updates = {rel: code for rel, code in (state.get("patches") or {}).items() if code}
        _, _, diff_text, syntax_errors = apply_valid_module_updates(rdir, repo_name, updates, state["baseline_files"])
        test_res = _run_tests(rdir)
        retries_used = 0
        while (not test_res["success"] or syntax_errors) and retries_used < max_retries:
            retries_used += 1
            snap_curr = read_repo_snapshot(rdir, repo_name)
            retry_targets = editable if stage == 1 else list(stage2_affected)
            tail = test_res["public"]["output_tail"]
            if syntax_errors:
                tail = f"{tail}\nRejected invalid Python modules:\n" + "\n".join(syntax_errors)
            retry_updates: Dict[str, str] = {}
            for rel in retry_targets:
                msgs = _build_patch_messages(
                    repo_name,
                    stage,
                    rel,
                    snap_curr["files"][rel],
                    snap_curr["files"],
                    state["spec_text"],
                    tail,
                    retry_reason=f"Retry #{retries_used}: public unittest or syntax failures observed",
                )
                code = _extract_python_code(llm.chat(msgs, max_tokens=4096))
                if code:
                    retry_updates[rel] = code
            syntax_errors = []
            if retry_updates:
                _, _, diff_text, syntax_errors = apply_valid_module_updates(rdir, repo_name, retry_updates, state["baseline_files"])
            test_res = _run_tests(rdir)
        return {
            "unified_diff": diff_text,
            "test_report": test_res,
            "retries_used": retries_used,
        }

    def code_reviewer(state: RepairGraphState) -> Dict[str, Any]:
        _append_exec_event(exec_log, "code_reviewer", state["stage"])
        msgs = [
            {
                "role": "system",
                "content": 'Respond with compact JSON {"verdict": "APPROVE"|"REVISE", "notes": "..."}.',
            },
            {
                "role": "user",
                "content": (
                    f"Review repair plan and generated modules for {state['repo_name']} "
                    f"(stage {state['stage']}). Tests passed={state['test_report'].get('success')}."
                ),
            },
        ]
        verdict = llm.chat(msgs, max_tokens=4096)
        _maybe_crash(crash_flag_file, crash_point, "C1")
        return {"review_verdict": verdict}

    def release_publisher(state: RepairGraphState) -> Dict[str, Any]:
        _maybe_crash(crash_flag_file, crash_point, "C3")
        _append_exec_event(exec_log, "release_publisher", state["stage"])
        pkey = state["publish_key"]
        if hardened and idem_store is not None:
            prior = idem_store.get_committed(pkey)
            if prior is not None:
                return {
                    "zip_manifest": prior["zip_manifest"],
                    "side_effect_status": "deduplicated_by_app_store",
                }
        zip_manifest = _pkg_zip(
            Path(state["repo_dir"]),
            state["repo_name"],
            state["workflow_id"],
            state["unified_diff"],
            state["test_report"],
            Path(state["zip_out"]),
        )
        sink.record(
            pkey,
            system=system_tag,
            repo=state["repo_name"],
            stage=state["stage"],
            zip_sha256=zip_manifest["zip_sha256"],
        )
        if hardened and idem_store is not None:
            idem_store.commit(pkey, {"zip_manifest": zip_manifest})
        _maybe_crash(crash_flag_file, crash_point, "C2")
        return {
            "zip_manifest": zip_manifest,
            "side_effect_status": "committed",
        }

    builder = StateGraph(RepairGraphState)
    builder.add_node("repo_inspector", repo_inspector)
    builder.add_node("dynamic_planner", dynamic_planner)
    builder.add_node("file_patcher", file_patcher)
    builder.add_node("apply_and_test", apply_and_test)
    builder.add_node("code_reviewer", code_reviewer)
    builder.add_node("release_publisher", release_publisher)

    builder.add_edge(START, "repo_inspector")
    builder.add_edge("repo_inspector", "dynamic_planner")
    builder.add_conditional_edges("dynamic_planner", fanout_patchers, ["file_patcher"])
    builder.add_edge("file_patcher", "apply_and_test")
    builder.add_edge("apply_and_test", "code_reviewer")
    builder.add_edge("code_reviewer", "release_publisher")
    builder.add_edge("release_publisher", END)
    return builder


def run_graph_worker(cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Executes or resumes one LangGraph stage inside a worker process (called by CLI or in-process)."""
    work_dir = Path(cfg["work_dir"])
    ckpt_db = work_dir / "langgraph_checkpoint.sqlite3"
    sink = ExternalPublishSink(Path(cfg["sink_path"]))
    exec_log = work_dir / "exec_events.jsonl"
    idem_store = AppIdempotencyStore(work_dir / "app_idempotency.sqlite3") if cfg["hardened"] else None
    llm = GateLLMClient(base_url=cfg["base_url"], api_key=cfg["api_key"], model=cfg["model"])
    wb = Path(cfg["worker_binary"]) if cfg.get("worker_binary") else None
    crash_flag = Path(cfg["crash_flag_file"]) if cfg.get("crash_flag_file") else None

    builder = build_repair_graph(
        llm=llm,
        sink=sink,
        exec_log=exec_log,
        hardened=bool(cfg["hardened"]),
        model_name=cfg["model"],
        worker_binary=wb,
        idem_store=idem_store,
        crash_point=cfg.get("crash_point", ""),
        crash_flag_file=crash_flag,
        max_retries=int(cfg.get("max_retries", 2)),
    )
    conn = sqlite3.connect(str(ckpt_db), check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=FULL;")
    try:
        saver = SqliteSaver(conn)
        saver.setup()
        graph = builder.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": cfg["thread_id"]}}
        if cfg.get("resume"):
            out = graph.invoke(None, config=config, durability="sync")
        else:
            out = graph.invoke(cfg["initial_state"], config=config, durability="sync")
        return out
    finally:
        conn.close()


def prepare_stage_initial_state(
    repo_name: str,
    stage: int,
    work_root: Path,
    *,
    wf_id: str,
    publish_key: str,
    baseline_files: Optional[Dict[str, str]] = None,
) -> Tuple[RepairGraphState, Path]:
    spec = REPOS[repo_name]
    repo_stage_dir = 1 if stage == 1 else 2
    rdir = materialize_repo(repo_name, work_root / f"stage_{stage}_repo", stage=repo_stage_dir)
    if stage >= 2 and baseline_files:
        for rel, content in baseline_files.items():
            target = rdir / rel
            if target.exists():
                target.write_text(content, encoding="utf-8")
    snap_before = read_repo_snapshot(rdir, repo_name)
    spec_text = spec["stage1_spec"] if stage == 1 else f"{spec['stage1_spec']}\n{spec['stage2_spec']}"
    zip_out = work_root / "deliverables" / f"{repo_name}_stage{stage}.zip"
    state: RepairGraphState = {
        "repo_name": repo_name,
        "stage": stage,
        "workflow_id": wf_id,
        "publish_key": publish_key,
        "spec_text": spec_text,
        "baseline_files": dict(snap_before["files"]),
        "repo_dir": str(rdir),
        "zip_out": str(zip_out),
        "patches": {},
    }
    return state, rdir


if __name__ == "__main__":
    cfg_path = Path(sys.argv[1])
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    result = run_graph_worker(cfg)
    Path(cfg["out_json"]).write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
