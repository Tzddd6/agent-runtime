"""End-to-end Multi-Agent Multi-File Repository Repair Application on AIOS/VIEG.

Exercises all core VIEG & AEO mechanisms on real multi-file Python repositories:
  1. Sealed `memfd` shared context handles (`shared: true`, `/api/v2/context/open-shared-lease`)
     passed across agents via scoped `aios-ipc` (`refs`).
  2. Runtime LLM-driven dynamic DAG expansion (`query_data.dynamic_plan = true`),
     spawning per-module repair tasks wired into downstream review.
  3. Real `step-5` (or configured model backend) multi-file code generation + isolated
     `aios-worker --sandbox-exec` unittest execution + failure-traceback retry loop.
  4. Stage 2 incremental requirement revision with persistent `VecStore` reuse of
     untouched module patchers + Stage 3 `/api/v2/tenants/revoke-epoch` proving
     real `stale_rejections > 0` in `vec_audit_log`.
  5. Managed at-most-once ZIP deliverable publication via `SideEffectLedger` +
     independent unpacked archive re-verification.
  6. Live resource-constrained batch admission (`POST /api/v2/workflows/admit-batch`)
     comparing `joint2` vs `fifo` on real workflows under CPU/memory/call limits.
"""
from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.request
import uuid

from aios.apps.repo_fixtures import (
    REPOS,
    apply_valid_module_updates,
    materialize_repo,
    package_verified_zip,
    read_repo_snapshot,
    run_repo_tests_sandboxed,
)


def _strip_code_fences(text: str) -> str:
    s = (text or "").strip()
    if s.startswith("```"):
        lines = s.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        s = "\n".join(lines).strip()
    return s


def _extract_python_code(raw: str) -> str:
    s = _strip_code_fences(raw)
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict) and isinstance(obj.get("code"), str):
                return _strip_code_fences(obj["code"])
        except json.JSONDecodeError:
            pass
    m = re.search(r"```(?:python|py)?\s*\n(.*?)```", raw or "", re.DOTALL)
    if m:
        return m.group(1).strip()
    return s


class AiosClient:
    """Thin HTTP client for live `aiosd` `/api/v2/*` endpoints."""

    def __init__(self, base_url: str, csrf_token: str = "", timeout: float = 120.0):
        self.base_url = base_url.rstrip("/")
        self.csrf_token = csrf_token
        self.timeout = timeout

    def request(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.base_url}{path}"
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if self.csrf_token:
            headers["X-AgentRT-CSRF"] = self.csrf_token
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code} on {method} {path}: {body}") from exc


def _extract_module_interface(src: str) -> str:
    """Extracts complete imports and full function signatures via AST (multi-line safe)."""
    try:
        tree = ast.parse(src)
        items: List[str] = []
        for node in tree.body:
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                items.append(ast.unparse(node))
            elif isinstance(node, ast.FunctionDef):
                items.append(f"def {node.name}({ast.unparse(node.args)})")
        if items:
            return "; ".join(items)
    except SyntaxError:
        pass
    return ", ".join(ln.strip() for ln in src.splitlines() if ln.strip().startswith("def "))


def _build_canonical_patch_spec(
    repo_name: str,
    rel_path: str,
    mod_spec: str,
    contract_files: Dict[str, str],
    model_name: str,
    *,
    stage_label: int = 1,
    wire_into: Optional[List[str]] = None,
    depends_on: Optional[List[str]] = None,
    current_code: Optional[str] = None,
) -> Dict[str, Any]:
    """Canonical self-contained patch node spec matching Stage 1 dynamic spawn and Stage 2 VEC lookup."""
    peer_sigs = []
    for peer_rel, content in sorted(contract_files.items()):
        if peer_rel != rel_path:
            peer_sigs.append(f"{peer_rel}: {_extract_module_interface(content)}")
    single_line_spec = " ".join((mod_spec or "").split())
    user_parts = [
        f"Target: {rel_path} in {repo_name} (stage {stage_label}).",
        f"Contract: {_extract_module_interface(contract_files[rel_path])}.",
        f"Peers: {'; '.join(peer_sigs)}.",
        f"Spec: {single_line_spec}.",
    ]
    if current_code is not None:
        user_parts.append(f"Current code for revision:\n```python\n{current_code}```")
    task: Dict[str, Any] = {
        "id": f"patch_{Path(rel_path).stem}",
        "agent": "file_patcher",
        "query_type": "llm",
        "cacheable": True,
        "self_contained_key": True,
        "max_retries": 2,
        "query_data": {
            "repo": repo_name,
            "target_file": rel_path,
            "model": model_name,
            "temperature": 0,
            "reasoning_effort": "low",
            "max_new_tokens": 4096,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        f"Fix module {rel_path} in Python repo {repo_name} keeping exact public function "
                        "signatures compatible with peer modules. Return ONLY corrected Python module code."
                    ),
                },
                {"role": "user", "content": " ".join(user_parts)},
            ],
        },
    }
    if wire_into is not None:
        task["wire_into"] = list(wire_into)
    if depends_on is not None:
        task["depends_on"] = list(depends_on)
    return task


def _build_planner_prompt(
    repo_name: str,
    stage: int,
    spec_text: str,
    snapshot: Dict[str, Any],
    failing_report: Dict[str, Any],
    target_files: List[str],
    model_name: str = "step-5",
) -> Tuple[str, List[Dict[str, Any]]]:
    contract_files = {
        rel: REPOS[repo_name]["broken_files"][rel]
        for rel in REPOS[repo_name]["editable_files"]
    }
    spawn_template = [
        _build_canonical_patch_spec(
            repo_name,
            rel,
            REPOS[repo_name]["stage1_spec"],
            contract_files,
            model_name,
            stage_label=stage,
            wire_into=["code_reviewer"],
        )
        for rel in target_files
    ]
    prompt = (
        f"Plan multi-file repairs for repository '{repo_name}' (stage {stage}). "
        f"Target files to spawn: {target_files}. "
        "Respond with ONLY valid JSON containing key 'spawn_tasks', preserving each entry's "
        "id, agent, query_type, cacheable, self_contained_key, max_retries, wire_into, and query_data verbatim:\n"
        + json.dumps({"spawn_tasks": spawn_template}, ensure_ascii=False)
    )
    return prompt, spawn_template


def _build_patch_messages(
    repo_name: str,
    stage: int,
    rel_path: str,
    current_code: str,
    all_files: Dict[str, str],
    spec_text: str,
    test_tail: str,
    retry_reason: Optional[str] = None,
) -> List[Dict[str, str]]:
    peer_sigs = []
    for peer_rel, content in sorted(all_files.items()):
        if peer_rel != rel_path:
            peer_sigs.append(f"{peer_rel}: {_extract_module_interface(content)}")
    extra_retry = f"\nPrevious attempt failed tests:\n{retry_reason}\n" if retry_reason else ""
    return [
        {
            "role": "system",
            "content": (
                "You are an expert Python engineer fixing a multi-module codebase. "
                "Output ONLY the complete corrected Python source code for the single target module "
                "keeping exact function signatures and names compatible with peer modules."
            ),
        },
        {
            "role": "user",
            "content": (
                f"Repository: {repo_name} | Target file: {rel_path} | Stage: {stage}\n"
                f"Peer module signatures: {'; '.join(peer_sigs)}\n"
                f"Requirements:\n{spec_text}\n"
                f"Current `{rel_path}`:\n```python\n{current_code}```\n"
                f"Failing test output:\n{test_tail[-1000:]}{extra_retry}\n"
                f"Return ONLY valid Python code for `{rel_path}`."
            ),
        },
    ]


def _call_retry_patch(
    client: AiosClient,
    tenant_id: str,
    workflow_id: str,
    repo_name: str,
    stage: int,
    rel_path: str,
    current_code: str,
    all_files: Dict[str, str],
    spec_text: str,
    test_tail: str,
    retry_idx: int,
    epoch: int,
    model_name: str,
) -> str:
    msgs = _build_patch_messages(
        repo_name,
        stage,
        rel_path,
        current_code,
        all_files,
        spec_text,
        test_tail,
        retry_reason=f"Retry #{retry_idx}: public unittest failures observed",
    )
    resp = client.request(
        "POST",
        "/api/v2/workflows/run",
        {
            "workflow_id": f"{workflow_id}_retry_{retry_idx}_{Path(rel_path).stem}",
            "tenant_id": tenant_id,
            "epoch": epoch,
            "min_valid_epoch": epoch,
            "tasks": [
                {
                    "id": f"retry_{Path(rel_path).stem}",
                    "agent": "file_patcher",
                    "query_type": "llm",
                    "cacheable": False,
                    "max_retries": 1,
                    "query_data": {
                        "messages": msgs,
                        "model": model_name,
                        "temperature": 0,
                        "reasoning_effort": "low",
                        "max_new_tokens": 4096,
                    },
                }
            ],
        },
    )
    node_out = resp["results"][f"retry_{Path(rel_path).stem}"]
    msg = node_out.get("response", {}).get("response_message", "")
    return _extract_python_code(msg)


def _setup_repo_ipc_and_shared_memfd(
    client: AiosClient,
    tenant_id: str,
    epoch: int,
    snapshot: Dict[str, Any],
    failing_report: Dict[str, Any],
) -> Dict[str, Any]:
    # Store full repository context via sealed memfd shared transport.
    ctx_put = client.request(
        "POST",
        "/api/v2/context/put",
        {
            "tenant_id": tenant_id,
            "epoch": epoch,
            "owner": "repo_inspector",
            "authorized": ["dynamic_planner", "file_patcher", "code_reviewer", "release_publisher"],
            "shared": True,
            "tags": [snapshot["repo"], f"stage_{epoch}"],
            "data": {
                "repo": snapshot["repo"],
                "source_sha256": snapshot["source_sha256"],
                "files": snapshot["files"],
                "public_test_summary": failing_report["public"]["output_tail"][-1200:],
            },
        },
    )
    ctx_id = ctx_put["id"]

    tok_insp = client.request(
        "POST", "/api/v2/ipc/issue-token", {"tenant_id": tenant_id, "agent": "repo_inspector"}
    )["token"]
    tok_plan = client.request(
        "POST", "/api/v2/ipc/issue-token", {"tenant_id": tenant_id, "agent": "dynamic_planner"}
    )["token"]

    sent = client.request(
        "POST",
        "/api/v2/ipc/send",
        {
            "tenant_id": tenant_id,
            "sender": "repo_inspector",
            "recipient": "dynamic_planner",
            "token": tok_insp,
            "refs": [ctx_id],
            "payload": {"repo": snapshot["repo"], "source_sha256": snapshot["source_sha256"]},
        },
    )
    recv = client.request(
        "POST",
        "/api/v2/ipc/receive",
        {"tenant_id": tenant_id, "recipient": "dynamic_planner", "token": tok_plan},
    )
    msgs = recv.get("messages", [])
    recv_refs = [r for m in msgs for r in m.get("refs", [])]
    if ctx_id not in recv_refs:
        raise RuntimeError(f"IPC ref handoff failed for {ctx_id}: {recv}")
    for m in msgs:
        client.request(
            "POST",
            "/api/v2/ipc/ack",
            {
                "tenant_id": tenant_id,
                "recipient": "dynamic_planner",
                "message_id": m["message_id"],
                "token": tok_plan,
            },
        )

    lease = client.request(
        "POST",
        "/api/v2/context/open-shared-lease",
        {
            "tenant_id": tenant_id,
            "id": ctx_id,
            "reader": "dynamic_planner",
            "min_epoch": epoch,
            "epoch": epoch,
            "bind_live_reader": False,
        },
    )
    bview = client.request(
        "POST",
        "/api/v2/context/view",
        {
            "tenant_id": tenant_id,
            "id": ctx_id,
            "reader": "dynamic_planner",
            "min_epoch": epoch,
            "byte_budget": 1024,
        },
    )
    return {
        "ctx_id": ctx_id,
        "ipc_message_id": sent["message_id"],
        "ipc_refs_received": recv_refs,
        "shared_memfd": bool(lease.get("shared_memfd")),
        "lease_id": lease["lease_id"],
        "budget_view_raw_bytes": bview["raw_bytes"],
        "budget_view_truncated": bview["truncated"],
    }


def run_repo_stage(
    client: AiosClient,
    repo_name: str,
    work_root: Path,
    stage: int,
    *,
    tenant_id: str,
    epoch: int,
    min_valid_epoch: int,
    model_name: str = "step-5",
    max_retries: int = 2,
    incremental: bool = False,
    baseline_files: Optional[Dict[str, str]] = None,
    prime_stage1_cache: bool = False,
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    """Runs one full multi-agent repair stage (1=initial, 2=incremental, 3=post-revoke)."""
    t0 = time.monotonic()
    spec = REPOS[repo_name]
    repo_stage_dir = 1 if (stage == 1 or prime_stage1_cache) else 2
    repo_dir = materialize_repo(repo_name, work_root / f"stage_{stage}_{uuid.uuid4().hex[:6]}", stage=repo_stage_dir)
    snap_before = read_repo_snapshot(repo_dir, repo_name)
    initial_test = run_repo_tests_sandboxed(repo_dir, worker_binary=worker_binary)

    spec_text = spec["stage1_spec"] if (stage == 1 or prime_stage1_cache) else f"{spec['stage1_spec']}\n{spec['stage2_spec']}"
    handoff = _setup_repo_ipc_and_shared_memfd(client, tenant_id, epoch, snap_before, initial_test)

    editable = list(spec["editable_files"])
    stage2_affected = set(spec["stage2_affected_files"])
    wf_id = f"repo_{repo_name}_s{stage}_{uuid.uuid4().hex[:6]}"
    publish_se_key = f"zip_publish:{tenant_id}:{repo_name}:stage_{stage}:{'prime' if prime_stage1_cache else 'run'}:{snap_before['source_sha256'][:12]}"

    tasks: List[Dict[str, Any]] = []
    dynamic_spawn_count = 0
    if stage == 1 and not prime_stage1_cache:
        # Stage 1: dynamic_planner LLM emits JSON spawn_tasks at runtime inside aiosd!
        planner_prompt, _ = _build_planner_prompt(
            repo_name,
            stage,
            spec_text,
            snap_before,
            initial_test,
            editable,
            model_name=model_name,
        )
        # Keep patchers with peer context in messages while dynamic_planner chooses which modules to spawn.
        tasks = [
            {
                "id": "repo_inspector",
                "agent": "repo_inspector",
                "query_type": "pure",
                "cacheable": True,
                "query_data": {
                    "repo": repo_name,
                    "ctx_id": handoff["ctx_id"],
                    "source_sha256": snap_before["source_sha256"],
                    "public_success": initial_test["public"]["success"],
                    "files": snap_before["files"],
                },
            },
            {
                "id": "dynamic_planner",
                "agent": "dynamic_planner",
                "depends_on": ["repo_inspector"],
                "max_retries": 2,
                "query_type": "llm",
                "cacheable": False,
                "query_data": {
                    "dynamic_plan": True,
                    "allowed_wire_into": ["code_reviewer"],
                    "model": model_name,
                    "temperature": 0,
                    "reasoning_effort": "low",
                    "max_new_tokens": 4096,
                    "messages": [
                        {
                            "role": "system",
                            "content": (
                                "You are the dynamic DAG planner for a Python repository repair workflow. "
                                "Output ONLY valid JSON with key 'spawn_tasks', creating one 'llm' patch task "
                                "for each broken module with wire_into: ['code_reviewer']."
                            ),
                        },
                        {"role": "user", "content": planner_prompt},
                    ],
                },
            },
            {
                "id": "code_reviewer",
                "agent": "code_reviewer",
                "depends_on": ["dynamic_planner"],
                "max_retries": 2,
                "context_byte_budget": 1024,
                "query_type": "llm",
                "cacheable": True,
                "query_data": {
                    "model": model_name,
                    "temperature": 0,
                    "reasoning_effort": "low",
                    "max_new_tokens": 4096,
                    "inject_upstream": True,
                    "messages": [
                        {
                            "role": "system",
                            "content": "Respond with compact JSON {\"verdict\": \"APPROVE\"|\"REVISE\", \"notes\": \"...\"}.",
                        },
                        {
                            "role": "user",
                            "content": f"Review repair plan and generated modules for {repo_name} (stage {stage}).",
                        },
                    ],
                },
            },
            {
                "id": "release_publisher",
                "agent": "release_publisher",
                "depends_on": ["code_reviewer"],
                "query_type": "pure",
                "cacheable": False,
                "idempotent": False,
                "side_effect_key": publish_se_key,
                "query_data": {"repo": repo_name, "stage": stage, "action": "publish_zip"},
            },
        ]
    else:
        # Stage 2 / Stage 3: Explicit per-module specs allow unaffected modules to hit VEC
        # cleanly (`incremental_revision: True`) and Stage 3 revoke-epoch to reject stale entries.
        rev_suffix = f"\nRevision for affected module: {spec['stage2_spec']}"
        contract_files = {rel: spec["broken_files"][rel] for rel in editable}
        stable_baseline = baseline_files or contract_files
        tasks.append({
            "id": "repo_inspector",
            "agent": "repo_inspector",
            "query_type": "pure",
            "cacheable": True,
            "query_data": {"repo": repo_name, "stable_modules": True},
        })
        patch_node_ids = []
        for rel in editable:
            mod_short = Path(rel).stem
            pid = f"patch_{mod_short}"
            patch_node_ids.append(pid)
            is_affected = (not prime_stage1_cache) and (rel in stage2_affected)
            mod_req = (spec["stage1_spec"] + rev_suffix) if is_affected else spec["stage1_spec"]
            tasks.append(
                _build_canonical_patch_spec(
                    repo_name,
                    rel,
                    mod_req,
                    contract_files,
                    model_name,
                    stage_label=2 if is_affected else 1,
                    depends_on=["repo_inspector"],
                    current_code=stable_baseline.get(rel) if is_affected else None,
                )
            )
        tasks.extend([
            {
                "id": "code_reviewer",
                "agent": "code_reviewer",
                "depends_on": patch_node_ids,
                "max_retries": 2,
                "context_byte_budget": 1024,
                "query_type": "llm",
                "cacheable": True,
                "query_data": {
                    "model": model_name,
                    "temperature": 0,
                    "reasoning_effort": "low",
                    "max_new_tokens": 4096,
                    "stage_tag": stage,
                    "inject_upstream": True,
                    "messages": [
                        {
                            "role": "system",
                            "content": "Respond with compact JSON {\"verdict\": \"APPROVE\"|\"REVISE\", \"notes\": \"...\"}.",
                        },
                        {"role": "user", "content": f"Review stage {stage} modules for {repo_name}."},
                    ],
                },
            },
            {
                "id": "release_publisher",
                "agent": "release_publisher",
                "depends_on": ["code_reviewer"],
                "query_type": "pure",
                "cacheable": False,
                "idempotent": False,
                "side_effect_key": publish_se_key,
                "query_data": {"repo": repo_name, "stage": stage, "action": "publish_zip"},
            },
        ])

    wf_rep = client.request(
        "POST",
        "/api/v2/workflows/run",
        {
            "workflow_id": wf_id,
            "tenant_id": tenant_id,
            "epoch": epoch,
            "min_valid_epoch": min_valid_epoch,
            "incremental_revision": incremental or stage >= 2,
            "resume": incremental or stage >= 2,
            "tasks": tasks,
        },
    )
    if wf_rep.get("states", {}).get("release_publisher") != "succeeded":
        raise RuntimeError(
            f"Workflow {wf_id} did not complete release_publisher: "
            f"states={wf_rep.get('states')} failures={wf_rep.get('failures')}"
        )

    if stage == 1:
        planner_res = wf_rep["results"].get("dynamic_planner", {})
        dynamic_spawn_count = int(planner_res.get("dynamic_spawn_count", 0))

    # Extract generated code per spawned or static patch_* node, validate, apply, and test!
    updates: Dict[str, str] = {}
    for rel in editable:
        mod_short = Path(rel).stem
        pid = f"patch_{mod_short}"
        if pid in wf_rep.get("results", {}):
            msg = wf_rep["results"][pid].get("response", {}).get("response_message", "")
            code = _extract_python_code(msg)
            if code:
                updates[rel] = code

    retries_used = 0
    _, _, diff_text, syntax_errors = apply_valid_module_updates(repo_dir, repo_name, updates, snap_before["files"])
    test_res = run_repo_tests_sandboxed(repo_dir, worker_binary=worker_binary)

    while (not test_res["success"] or syntax_errors) and retries_used < max_retries:
        retries_used += 1
        snap_curr = read_repo_snapshot(repo_dir, repo_name)
        retry_targets = editable if stage == 1 else list(stage2_affected)
        tail = test_res["public"]["output_tail"]
        if syntax_errors:
            tail = f"{tail}\nRejected invalid Python modules:\n" + "\n".join(syntax_errors)
        retry_updates: Dict[str, str] = {}
        for rel in retry_targets:
            code = _call_retry_patch(
                client,
                tenant_id,
                wf_id,
                repo_name,
                stage,
                rel,
                snap_curr["files"][rel],
                snap_curr["files"],
                spec_text,
                tail,
                retries_used,
                epoch,
                model_name,
            )
            if code:
                retry_updates[rel] = code
        syntax_errors = []
        if retry_updates:
            _, _, diff_text, syntax_errors = apply_valid_module_updates(repo_dir, repo_name, retry_updates, snap_before["files"])
        test_res = run_repo_tests_sandboxed(repo_dir, worker_binary=worker_binary)

    # Ensure deterministic ZIP deliverable matches final tested repository state.
    zip_out = work_root / "deliverables" / f"{repo_name}_stage{stage}.zip"
    zip_manifest = package_verified_zip(
        repo_dir,
        repo_name,
        wf_id,
        diff_text,
        test_res,
        zip_out,
        worker_binary=worker_binary,
    )
    se_record = client.request("GET", f"/api/v2/side-effects?key={publish_se_key}")
    audit_after = client.request("GET", f"/api/v2/vec/audit-log?tenant_id={tenant_id}&limit=100")

    return {
        "repo": repo_name,
        "stage": stage,
        "workflow_id": wf_id,
        "tenant_id": tenant_id,
        "epoch": epoch,
        "min_valid_epoch": min_valid_epoch,
        "handoff": handoff,
        "dynamic_spawn_count": dynamic_spawn_count,
        "vec_hits": wf_rep.get("vec_hits", []),
        "vec_stats": wf_rep.get("vec_stats", {}),
        "vec_audit_log_count": len(audit_after.get("events", [])),
        "vec_audit_events": audit_after.get("events", []),
        "retries_used": retries_used,
        "tests_passed": bool(test_res["success"]),
        "test_report": test_res,
        "sandbox_backend": test_res["sandbox_backend"],
        "unified_diff": diff_text,
        "zip_deliverable": zip_manifest,
        "side_effect_status": se_record.get("status"),
        "final_files": read_repo_snapshot(repo_dir, repo_name)["files"],
        "wall_seconds": round(time.monotonic() - t0, 3),
    }


def run_repo_lifecycle(
    client: AiosClient,
    repo_name: str,
    work_root: Path,
    *,
    model_name: str = "step-5",
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    """Runs full Stage 1 (dynamic DAG) -> Stage 2 (VEC partial recompute) -> Stage 3 (epoch revoke + stale rejection)."""
    tenant_id = f"app_{repo_name}_{uuid.uuid4().hex[:6]}"
    # Stage 1: Initial multi-file repair with dynamic_plan=true.
    s1 = run_repo_stage(
        client,
        repo_name,
        work_root,
        stage=1,
        tenant_id=tenant_id,
        epoch=1,
        min_valid_epoch=1,
        model_name=model_name,
        incremental=False,
        worker_binary=worker_binary,
    )

    # Prime Stage 2 baseline VEC entries at epoch 1 for all 3 modules so Stage 2
    # differential hits VEC cleanly for the 2 untouched modules while recomputing only
    # the 1 affected module.
    baseline = {rel: REPOS[repo_name]["broken_files"][rel] for rel in REPOS[repo_name]["editable_files"]}
    s2_prime = run_repo_stage(
        client,
        repo_name,
        work_root,
        stage=2,
        tenant_id=tenant_id,
        epoch=1,
        min_valid_epoch=1,
        model_name=model_name,
        incremental=True,
        baseline_files=baseline,
        prime_stage1_cache=True,
        worker_binary=worker_binary,
    )
    # Stage 2 rerun on incremental requirement change (unaffected modules MUST hit VEC!).
    s2 = run_repo_stage(
        client,
        repo_name,
        work_root,
        stage=2,
        tenant_id=tenant_id,
        epoch=2,
        min_valid_epoch=1,
        model_name=model_name,
        incremental=True,
        baseline_files=baseline,
        worker_binary=worker_binary,
    )

    # Stage 3: Explicit tenant epoch revocation -> true stale_rejections > 0 + clean recompute.
    revoke_res = client.request(
        "POST",
        "/api/v2/tenants/revoke-epoch",
        {"tenant_id": tenant_id, "max_epoch": 2},
    )
    s3 = run_repo_stage(
        client,
        repo_name,
        work_root,
        stage=3,
        tenant_id=tenant_id,
        epoch=3,
        min_valid_epoch=3,
        model_name=model_name,
        incremental=True,
        baseline_files=baseline,
        worker_binary=worker_binary,
    )
    return {
        "repo": repo_name,
        "tenant_id": tenant_id,
        "stage1": s1,
        "stage2_prime": s2_prime,
        "stage2": s2,
        "epoch_revoke": revoke_res,
        "stage3": s3,
    }


def run_constrained_batch_comparison(
    client: AiosClient,
    work_root: Path,
    *,
    model_name: str = "step-5",
    cpu_milli: int = 1000,
    memory_mib: int = 512,
    calls: int = 14,
) -> Dict[str, Any]:
    """Submits a multi-tenant batch of real repo-repair workflows under constrained resources
    comparing `joint2` vs `fifo` via `POST /api/v2/workflows/admit-batch`."""
    results: Dict[str, Any] = {}
    for policy in ("joint2", "fifo"):
        jobs = []
        # Create 5 simultaneously arriving jobs (all arrival_ms=0) contending over
        # cpu_milli=1000, memory_mib=512, calls=14: head-of-line FIFO runs batch_01_heavy
        # first and delays short urgent jobs past their tight deadlines, while joint2
        # packs the urgent jobs first and still finishes heavy on time (both failed_count=0).
        specs = [
            ("batch_01_heavy", "order_service", "tenant_alpha", 0, 25_000, 5_500, 1000, 384, 5, 4_800),
            ("batch_02_urgent_1", "inventory_ledger", "tenant_beta", 0, 5_200, 2_000, 500, 256, 2, 700),
            ("batch_03_urgent_2", "rate_gateway", "tenant_gamma", 0, 6_000, 2_000, 500, 256, 2, 700),
            ("batch_04_urgent_3", "invoice_engine", "tenant_delta", 0, 9_500, 2_000, 500, 256, 2, 500),
            ("batch_05_excess_budget", "order_service", "tenant_epsilon", 0, 20_000, 2_500, 500, 256, 9, 50),
        ]
        for jid, repo_name, tenant, arr, dl, dur, cpu, mem, est_calls, inspect_sleep_ms in specs:
            rdir = materialize_repo(repo_name, work_root / f"{policy}_{jid}", stage=1)
            snap = read_repo_snapshot(rdir, repo_name)
            editable = REPOS[repo_name]["editable_files"]
            first_rel = editable[0]
            jobs.append({
                "id": f"{policy}_{jid}",
                "tenant_id": f"{policy}_{tenant}",
                "arrival_ms": arr,
                "deadline_ms": dl,
                "estimated_duration_ms": dur,
                "cpu_milli": cpu,
                "memory_mib": mem,
                "estimated_calls": est_calls,
                "workflow": {
                    "workflow_id": f"wf_{policy}_{jid}_{uuid.uuid4().hex[:4]}",
                    "max_workers": 2,
                    "tasks": [
                        {
                            "id": "inspect",
                            "agent": "repo_inspector",
                            "query_type": "pure",
                            "cacheable": False,
                            "query_data": {"repo": repo_name, "source_sha256": snap["source_sha256"], "sleep_ms": inspect_sleep_ms},
                        },
                        {
                            "id": "patch_primary",
                            "agent": "file_patcher",
                            "depends_on": ["inspect"],
                            "query_type": "llm",
                            "cacheable": False,
                            "query_data": {
                                "model": model_name,
                                "temperature": 0,
                                "reasoning_effort": "low",
                                "max_new_tokens": 1024,
                                "messages": _build_patch_messages(
                                    repo_name,
                                    1,
                                    first_rel,
                                    snap["files"][first_rel],
                                    snap["files"],
                                    REPOS[repo_name]["stage1_spec"],
                                    "See unit specification",
                                ),
                            },
                        },
                    ],
                },
            })
        rep = client.request(
            "POST",
            "/api/v2/workflows/admit-batch",
            {
                "policy": policy,
                "capacity": {"cpu_milli": cpu_milli, "memory_mib": memory_mib, "calls": calls},
                "execute_live": True,
                "jobs": jobs,
            },
        )
        results[policy] = rep
    return results
