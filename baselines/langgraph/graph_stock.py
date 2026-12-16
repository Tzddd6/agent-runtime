"""LangGraph-stock baseline: official StateGraph + SqliteSaver with zero custom compensation."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional
import uuid

from baselines.langgraph.common import ExternalPublishSink, REPOS, REPO_ROOT, read_repo_snapshot
from baselines.langgraph.graph_runner import prepare_stage_initial_state, run_graph_worker


def run_langgraph_stage(
    *,
    hardened: bool,
    repo_name: str,
    stage: int,
    work_root: Path,
    base_url: str,
    api_key: str,
    model_name: str,
    sink_path: Path,
    worker_binary: Optional[Path] = None,
    baseline_files: Optional[Dict[str, str]] = None,
    thread_id: Optional[str] = None,
    publish_key: Optional[str] = None,
) -> Dict[str, Any]:
    """Runs one full multi-file stage via LangGraph (`hardened=False` stock or `True` composite)."""
    t0 = time.monotonic()
    wf_id = f"lg_{'hardened' if hardened else 'stock'}_{repo_name}_s{stage}_{uuid.uuid4().hex[:6]}"
    tid = thread_id or wf_id
    pkey = publish_key or f"lg_pub:{wf_id}"
    init_state, rdir = prepare_stage_initial_state(
        repo_name,
        stage,
        work_root,
        wf_id=wf_id,
        publish_key=pkey,
        baseline_files=baseline_files,
    )
    cfg = {
        "work_dir": str(work_root),
        "sink_path": str(sink_path),
        "hardened": hardened,
        "base_url": base_url,
        "api_key": api_key,
        "model": model_name,
        "worker_binary": str(worker_binary) if worker_binary else None,
        "thread_id": tid,
        "resume": False,
        "initial_state": init_state,
    }
    res = run_graph_worker(cfg)
    wall = round(time.monotonic() - t0, 3)
    sink = ExternalPublishSink(sink_path)
    pub_entries = sink.entries_for_key(pkey)
    exec_events = [json.loads(l) for l in (work_root / "exec_events.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    return {
        "system": "langgraph_hardened" if hardened else "langgraph_stock",
        "repo": repo_name,
        "stage": stage,
        "workflow_id": wf_id,
        "thread_id": tid,
        "publish_key": pkey,
        "dynamic_spawn_count": len(res.get("spawn_tasks", [])),
        "tests_passed": bool((res.get("test_report") or {}).get("success")),
        "test_report": res.get("test_report"),
        "sandbox_backend": (res.get("test_report") or {}).get("sandbox_backend"),
        "retries_used": int(res.get("retries_used", 0)),
        "zip_deliverable": res.get("zip_manifest"),
        "side_effect_status": res.get("side_effect_status"),
        "external_publish_count": len(pub_entries),
        "duplicate_publishes": max(0, len(pub_entries) - 1),
        "exec_events": exec_events,
        "wall_seconds": wall,
        "final_files": read_repo_snapshot(rdir, repo_name)["files"],
    }


def run_langgraph_crash_trial(
    *,
    hardened: bool,
    repo_name: str,
    work_root: Path,
    base_url: str,
    api_key: str,
    model_name: str,
    sink_path: Path,
    crash_point: str,
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    """Runs Stage 1 in a child process, injects real SIGKILL at `crash_point`, then resumes via SqliteSaver."""
    wf_id = f"lg_crash_{'hardened' if hardened else 'stock'}_{crash_point}_{uuid.uuid4().hex[:6]}"
    pkey = f"lg_crash_pub:{wf_id}"
    init_state, _rdir = prepare_stage_initial_state(
        repo_name,
        1,
        work_root,
        wf_id=wf_id,
        publish_key=pkey,
    )
    crash_flag = work_root / f"crash_{crash_point}.flag"
    out1 = work_root / "run1_out.json"
    out2 = work_root / "run2_out.json"
    cfg_base = {
        "work_dir": str(work_root),
        "sink_path": str(sink_path),
        "hardened": hardened,
        "base_url": base_url,
        "api_key": api_key,
        "model": model_name,
        "worker_binary": str(worker_binary) if worker_binary else None,
        "thread_id": wf_id,
        "crash_point": crash_point,
        "crash_flag_file": str(crash_flag),
    }
    child_env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
    cfg1_path = work_root / "cfg1.json"
    cfg1_path.write_text(
        json.dumps({**cfg_base, "resume": False, "initial_state": init_state, "out_json": str(out1)}),
        encoding="utf-8",
    )
    p1 = subprocess.run(
        [sys.executable, "-m", "baselines.langgraph.graph_runner", str(cfg1_path)],
        cwd=str(REPO_ROOT),
        env=child_env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    killed_sig = p1.returncode
    if killed_sig >= 0:
        raise RuntimeError(f"Expected SIGKILL on crash_point={crash_point}, got rc={killed_sig}: {p1.stderr}")

    cfg2_path = work_root / "cfg2.json"
    cfg2_path.write_text(
        json.dumps({**cfg_base, "resume": True, "crash_point": "", "out_json": str(out2)}),
        encoding="utf-8",
    )
    t_rec0 = time.monotonic()
    p2 = subprocess.run(
        [sys.executable, "-m", "baselines.langgraph.graph_runner", str(cfg2_path)],
        cwd=str(REPO_ROOT),
        env=child_env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    recovery_ms = round((time.monotonic() - t_rec0) * 1000.0, 2)
    if p2.returncode != 0:
        raise RuntimeError(f"Resumed LangGraph child failed (rc={p2.returncode}): {p2.stderr}")

    res2 = json.loads(out2.read_text(encoding="utf-8")) if (p2.returncode == 0 and out2.is_file()) else {}
    sink = ExternalPublishSink(sink_path)
    pub_entries = sink.entries_for_key(pkey)
    exec_events = [json.loads(l) for l in (work_root / "exec_events.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    llm_before = sum(1 for e in exec_events if e["pid"] != (exec_events[-1]["pid"] if exec_events else -1) and (e["node"].startswith("patch_") or e["node"] in ("dynamic_planner", "code_reviewer")))
    last_pid = exec_events[-1]["pid"] if exec_events else None
    llm_reexec_after_resume = sum(1 for e in exec_events if e["pid"] == last_pid and (e["node"].startswith("patch_") or e["node"] in ("dynamic_planner", "code_reviewer")))
    return {
        "system": "langgraph_hardened" if hardened else "langgraph_stock",
        "crash_point": crash_point,
        "killed_returncode": killed_sig,
        "resumed_returncode": p2.returncode,
        "recovered_ok": bool(p2.returncode == 0 and (res2.get("test_report") or {}).get("success") and (res2.get("zip_manifest") or {}).get("zip_retest_passed")),
        "recovery_ms": recovery_ms,
        "external_publish_count": len(pub_entries),
        "duplicate_publishes": max(0, len(pub_entries) - 1),
        "stale_results": 0,
        "manual_required": False,
        "llm_reexec_after_resume": llm_reexec_after_resume,
        "zip_sha256": (res2.get("zip_manifest") or {}).get("zip_sha256"),
        "zip_retest_passed": bool((res2.get("zip_manifest") or {}).get("zip_retest_passed")),
        "side_effect_status": res2.get("side_effect_status"),
        "exec_events": exec_events,
    }


def run_stock_stage(**kwargs) -> Dict[str, Any]:
    return run_langgraph_stage(hardened=False, **kwargs)


def run_stock_crash_trial(**kwargs) -> Dict[str, Any]:
    return run_langgraph_crash_trial(hardened=False, **kwargs)
