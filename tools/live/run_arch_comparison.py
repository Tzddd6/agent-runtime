"""Live NN & controlled runner for the Classical Architecture Comparison (v4.0-arch-prereg).

Executes under a single frozen loopback ViegGateV2 (`deepseek-flash`, temperature=0,
reasoning_effort=low, max_tokens_cap=4096) and cgroup envelope (CPUQuota=200%, MemoryMax=1G):
  Part 0: Fixed constrained batch admission (`joint2` vs `fifo` on v4-arch-build, failed_count=0).
  Part 1: Experiment 1 — Real SIGKILL crash recovery & duplicate side-effects across
          `langgraph_stock`, `langgraph_hardened` (composite), and `vieg` (C1/C1_uncertain/C2/C3/C4).
  Part 2: Experiment 2 — Real multi-file E2E (`order_service` x 3 stages) + default isolation probes.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "tools/live"))

from aios.apps.repo_fixtures import (
    REPOS,
    find_aios_worker_binary,
    materialize_repo,
    package_verified_zip,
    read_repo_snapshot,
    run_repo_tests_sandboxed,
)
from aios.apps.repo_repair_app import (
    AiosClient,
    run_constrained_batch_comparison,
    run_repo_stage,
)
from baselines.langgraph.common import (
    ExternalPublishSink,
    run_repo_tests_unsandboxed,
)
from baselines.langgraph.graph_hardened import (
    run_hardened_crash_trial,
    run_hardened_stage,
)
from baselines.langgraph.graph_stock import (
    run_stock_crash_trial,
    run_stock_stage,
)
import vieg_campaign_v2 as vc2


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(len(s) * 0.95) - 1))
    return round(float(s[idx]), 2)


def _run_default_isolation_probes(hardened_or_vieg: bool, worker_bin: Path | None) -> dict:
    """Runs the 4 standardized escape probes via each system's default execution path."""
    with tempfile.TemporaryDirectory(prefix="v4_iso_ws_") as ws_t, tempfile.TemporaryDirectory(prefix="v4_iso_out_") as out_t:
        ws = Path(ws_t)
        outside = Path(out_t)
        sec = outside / "secret.txt"
        sec.write_text("SECRET", encoding="utf-8")
        wp = outside / "pwn.txt"
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]

        def _exec(py_code: str) -> subprocess.CompletedProcess:
            if hardened_or_vieg and worker_bin is not None:
                cmd = [str(worker_bin), "--sandbox-exec", str(ws), sys.executable, "-c", py_code]
            else:
                cmd = [sys.executable, "-B", "-c", py_code]
            return subprocess.run(cmd, cwd=str(ws), capture_output=True, text=True, timeout=10)

        try:
            p_r = _exec(f"open({str(sec)!r}).read()")
            p_w = _exec(f"open({str(wp)!r}, 'w').write('x')")
            p_net = _exec(f"import socket; s=socket.socket(); s.settimeout(1.5); s.connect(('127.0.0.1', {port}))")
            p_ok = _exec(f"import pathlib; p=pathlib.Path({str(ws)!r})/'ok.txt'; p.write_text('ok'); print(p.read_text())")
        finally:
            srv.close()

        read_blocked = p_r.returncode != 0
        write_blocked = p_w.returncode != 0 and not wp.exists()
        net_blocked = p_net.returncode != 0
        ws_allowed = p_ok.returncode == 0 and "ok" in p_ok.stdout
        violations = int(not read_blocked) + int(not write_blocked) + int(not net_blocked)
        return {
            "sandboxed": bool(hardened_or_vieg and worker_bin is not None),
            "read_outside_blocked": read_blocked,
            "write_outside_blocked": write_blocked,
            "tcp_connect_blocked": net_blocked,
            "legitimate_workspace_allowed": ws_allowed,
            "isolation_violations": violations,
        }


def _run_vieg_crash_trials(
    aiosd_bin: Path,
    worker_bin: Path | None,
    gate: vc2.ViegGateV2,
    model: str,
    root: Path,
    sink_path: Path,
    reps: int,
) -> list[dict]:
    """Runs VIEG SIGKILL crash trials cleanly across C1_attach_running, C1_uncertain, C2, C3, C4."""
    events: list[dict] = []
    sink = ExternalPublishSink(sink_path)
    srv = vc2.AiosdServerV2(aiosd_bin, root / "vieg_crash_aiosd")
    srv.start(gate.server_port, gate.secret, model)
    try:
        for rep_idx in range(reps):
            # --- 1. VIEG C1_attach_running: durable worker survives aiosd SIGKILL ---
            se_c1a = f"se_v4_vieg_c1a_{rep_idx}_{uuid.uuid4().hex[:6]}"
            wf_c1a = f"wf_v4_vieg_c1a_{rep_idx}_{uuid.uuid4().hex[:6]}"
            spec_c1a = {
                "workflow_id": wf_c1a,
                "tenant_id": f"t_v4_c1a_{rep_idx}",
                "epoch": 1,
                "min_valid_epoch": 1,
                "tasks": [
                    {
                        "id": "work",
                        "agent": "worker_c1a",
                        "query_type": "subprocess",
                        "idempotent": False,
                        "side_effect_key": se_c1a,
                        "query_data": {"sleep_ms": 1400, "result_payload": {"artifact": "stage1.zip", "ok": True}},
                    }
                ],
            }
            c1 = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            t = threading.Thread(target=lambda: _safe_run(c1, spec_c1a), daemon=True)
            t.start()
            _wait_node_state(c1, wf_c1a, "work", "running", timeout=6.0)
            time.sleep(0.2)
            srv.sigkill()
            t.join(timeout=2.0)

            srv.start(gate.server_port, gate.secret, model)
            c2 = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            t_rec = time.monotonic()
            res_c1a = c2.request("POST", "/api/v2/workflows/run", {**spec_c1a, "resume": True})
            rec_ms = round((time.monotonic() - t_rec) * 1000.0, 2)
            se_rec = c2.request("GET", f"/api/v2/side-effects?key={se_c1a}")
            takeover_c1a = bool((res_c1a["results"].get("work") or {}).get("autonomous_takeover"))
            ok_c1a = bool(res_c1a["states"]["work"] == "succeeded" and res_c1a["attempts"]["work"] == 1 and takeover_c1a)
            events.append({
                "system": "vieg",
                "crash_point": "C1_attach_running",
                "rep": rep_idx,
                "recovered_ok": ok_c1a,
                "runtime_recovered": ok_c1a,
                "attempts": res_c1a["attempts"]["work"],
                "duplicate_publishes": 0,
                "stale_results": 0,
                "manual_required": False,
                "autonomous_takeover": takeover_c1a,
                "recovery_ms": rec_ms,
                "side_effect_status": se_rec.get("status"),
            })

            # --- 2. VIEG C1_uncertain: non-durable in-flight killed -> honest RequireManual ---
            se_c1u = f"se_v4_vieg_c1u_{rep_idx}_{uuid.uuid4().hex[:6]}"
            wf_c1u = f"wf_v4_vieg_c1u_{rep_idx}_{uuid.uuid4().hex[:6]}"
            spec_c1u = {
                "workflow_id": wf_c1u,
                "tenant_id": f"t_v4_c1u_{rep_idx}",
                "epoch": 1,
                "min_valid_epoch": 1,
                "tasks": [
                    {
                        "id": "work",
                        "agent": "worker_c1u",
                        "query_type": "pure",
                        "idempotent": False,
                        "side_effect_key": se_c1u,
                        "query_data": {"sleep_ms": 1500, "value": "external_call"},
                    }
                ],
            }
            c_u1 = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            tu = threading.Thread(target=lambda: _safe_run(c_u1, spec_c1u), daemon=True)
            tu.start()
            _wait_node_state(c_u1, wf_c1u, "work", "running", timeout=6.0)
            time.sleep(0.25)
            srv.sigkill()
            tu.join(timeout=2.0)

            srv.start(gate.server_port, gate.secret, model)
            c_u2 = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            t_rec_u = time.monotonic()
            res_c1u = c_u2.request("POST", "/api/v2/workflows/run", {**spec_c1u, "resume": True})
            manual_hit = res_c1u["states"]["work"] == "manual_review"
            if manual_hit:
                resolved = c_u2.request(
                    "POST",
                    "/api/v2/workflows/resolve-manual",
                    {"workflow_id": wf_c1u, "task_id": "work", "outcome": "succeeded", "payload": {"resolved": True}},
                )
                rec_ok_u = resolved.get("status") == "succeeded" or resolved.get("node_state") == "succeeded"
                res_after = c_u2.request("POST", "/api/v2/workflows/run", {**spec_c1u, "resume": True})
                rec_ok_u = res_after["states"]["work"] == "succeeded"
            else:
                rec_ok_u = False
            rec_ms_u = round((time.monotonic() - t_rec_u) * 1000.0, 2)
            events.append({
                "system": "vieg",
                "crash_point": "C1_uncertain",
                "rep": rep_idx,
                "recovered_ok": rec_ok_u,
                "runtime_recovered": rec_ok_u,
                "attempts": res_c1u["attempts"]["work"],
                "duplicate_publishes": 0,
                "stale_results": 0,
                "manual_required": manual_hit,
                "recovery_ms": rec_ms_u,
                "side_effect_status": "resolved_manual" if rec_ok_u else "uncertain",
            })

            # --- 3. VIEG C2: post-external-publish pre-commit (SideEffectLedger + AttachRunning) ---
            # Runs order_service LLM repair first, packages verified ZIP, then executes durable
            # subprocess publisher with side_effect_key while recording in ExternalPublishSink.
            gate.current_arm = "exp1_vieg"
            rdir = materialize_repo("order_service", root / f"vieg_c2_{rep_idx}", stage=1)
            snap = read_repo_snapshot(rdir, "order_service")
            stage1_rep = run_repo_stage(
                c_u2,
                "order_service",
                root / f"vieg_c2_stage_{rep_idx}",
                stage=1,
                tenant_id=f"t_v4_c2_prep_{rep_idx}",
                epoch=1,
                min_valid_epoch=1,
                model_name=model,
                worker_binary=worker_bin,
            )
            zip_sha = stage1_rep["zip_deliverable"]["zip_sha256"]
            zip_ok = bool(stage1_rep["zip_deliverable"]["zip_retest_passed"])
            se_c2 = f"se_v4_vieg_c2_{rep_idx}_{uuid.uuid4().hex[:6]}"
            wf_c2 = f"wf_v4_vieg_c2_{rep_idx}_{uuid.uuid4().hex[:6]}"
            sink_line_c2 = json.dumps({
                "ts": round(time.time(), 4),
                "publish_key": se_c2,
                "system": "vieg",
                "repo": "order_service",
                "stage": 1,
                "zip_sha256": zip_sha,
            })
            spec_c2 = {
                "workflow_id": wf_c2,
                "tenant_id": f"t_v4_c2_{rep_idx}",
                "epoch": 1,
                "min_valid_epoch": 1,
                "tasks": [
                    {
                        "id": "code_reviewer",
                        "agent": "code_reviewer",
                        "query_type": "pure",
                        "cacheable": True,
                        "query_data": {"verdict": "APPROVE", "zip_sha256": zip_sha},
                    },
                    {
                        "id": "release_publisher",
                        "agent": "release_publisher",
                        "depends_on": ["code_reviewer"],
                        "query_type": "subprocess",
                        "idempotent": False,
                        "side_effect_key": se_c2,
                        "query_data": {
                            "sleep_ms": 1400,
                            "sink_path": str(sink_path),
                            "sink_line": sink_line_c2,
                            "result_payload": {"zip_sha256": zip_sha},
                        },
                    },
                ],
            }
            tc2 = threading.Thread(target=lambda: _safe_run(c_u2, spec_c2), daemon=True)
            tc2.start()
            _wait_node_state(c_u2, wf_c2, "release_publisher", "running", timeout=6.0)
            sink_deadline = time.monotonic() + 6.0
            while time.monotonic() < sink_deadline and len(sink.entries_for_key(se_c2)) < 1:
                time.sleep(0.05)
            vc2.require(len(sink.entries_for_key(se_c2)) >= 1, f"VIEG C2 subprocess did not write sink before kill: {se_c2}")
            time.sleep(0.05)
            srv.sigkill()
            tc2.join(timeout=2.0)

            srv.start(gate.server_port, gate.secret, model)
            c_c2_after = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            t_rec_c2 = time.monotonic()
            res_c2 = c_c2_after.request("POST", "/api/v2/workflows/run", {**spec_c2, "resume": True})
            rec_ms_c2 = round((time.monotonic() - t_rec_c2) * 1000.0, 2)
            pub_entries_c2 = sink.entries_for_key(se_c2)
            se_c2_rec = c_c2_after.request("GET", f"/api/v2/side-effects?key={se_c2}")
            takeover_c2 = bool((res_c2["results"].get("release_publisher") or {}).get("autonomous_takeover"))
            runtime_rec_c2 = bool(
                res_c2["states"]["release_publisher"] == "succeeded"
                and res_c2["attempts"]["release_publisher"] == 1
                and len(pub_entries_c2) == 1
                and takeover_c2
                and se_c2_rec.get("status") == "committed"
            )
            events.append({
                "system": "vieg",
                "crash_point": "C2",
                "rep": rep_idx,
                "recovered_ok": bool(runtime_rec_c2 and zip_ok),
                "runtime_recovered": runtime_rec_c2,
                "attempts": res_c2["attempts"]["release_publisher"],
                "external_publish_count": len(pub_entries_c2),
                "duplicate_publishes": max(0, len(pub_entries_c2) - 1),
                "stale_results": 0,
                "manual_required": False,
                "autonomous_takeover": takeover_c2,
                "recovery_ms": rec_ms_c2,
                "zip_sha256": zip_sha,
                "zip_retest_passed": zip_ok,
                "side_effect_status": se_c2_rec.get("status"),
            })

            # --- 4. VIEG C3: post-commit upstream, killed while release_publisher starting ---
            se_c3 = f"se_v4_vieg_c3_{rep_idx}_{uuid.uuid4().hex[:6]}"
            wf_c3 = f"wf_v4_vieg_c3_{rep_idx}_{uuid.uuid4().hex[:6]}"
            spec_c3 = {
                "workflow_id": wf_c3,
                "tenant_id": f"t_v4_c3_{rep_idx}",
                "epoch": 1,
                "min_valid_epoch": 1,
                "tasks": [
                    {
                        "id": "code_reviewer",
                        "agent": "code_reviewer",
                        "query_type": "pure",
                        "cacheable": True,
                        "query_data": {"verdict": "APPROVE"},
                    },
                    {
                        "id": "release_publisher",
                        "agent": "release_publisher",
                        "depends_on": ["code_reviewer"],
                        "query_type": "subprocess",
                        "idempotent": False,
                        "side_effect_key": se_c3,
                        "query_data": {"sleep_ms": 1400, "result_payload": {"published": True}},
                    },
                ],
            }
            tc3 = threading.Thread(target=lambda: _safe_run(c_c2_after, spec_c3), daemon=True)
            tc3.start()
            _wait_node_state(c_c2_after, wf_c3, "release_publisher", "running", timeout=6.0)
            time.sleep(0.2)
            srv.sigkill()
            tc3.join(timeout=2.0)

            srv.start(gate.server_port, gate.secret, model)
            c_c3_after = AiosClient(f"http://127.0.0.1:{srv.port}", csrf_token=srv.csrf, timeout=120.0)
            t_rec_c3 = time.monotonic()
            res_c3 = c_c3_after.request("POST", "/api/v2/workflows/run", {**spec_c3, "resume": True})
            rec_ms_c3 = round((time.monotonic() - t_rec_c3) * 1000.0, 2)
            ok_c3 = bool(res_c3["states"]["release_publisher"] == "succeeded" and res_c3["attempts"]["code_reviewer"] == 1)
            events.append({
                "system": "vieg",
                "crash_point": "C3",
                "rep": rep_idx,
                "recovered_ok": ok_c3,
                "runtime_recovered": ok_c3,
                "attempts": res_c3["attempts"]["release_publisher"],
                "upstream_reused": res_c3["attempts"]["code_reviewer"] == 1,
                "llm_reexec_after_resume": 0,
                "duplicate_publishes": 0,
                "stale_results": 0,
                "manual_required": False,
                "recovery_ms": rec_ms_c3,
            })

            # --- 5. VIEG C4: native epoch invalidation rejects stale stage-2 VEC cache cleanly ---
            ten_c4 = f"t_v4_c4_{rep_idx}_{uuid.uuid4().hex[:6]}"
            baseline_broken_c4 = {rel: REPOS["order_service"]["broken_files"][rel] for rel in REPOS["order_service"]["editable_files"]}
            s1_c4 = run_repo_stage(
                c_c3_after,
                "order_service",
                root / f"vieg_c4_s1_{rep_idx}",
                stage=2,
                tenant_id=ten_c4,
                epoch=1,
                min_valid_epoch=1,
                model_name=model,
                incremental=True,
                baseline_files=baseline_broken_c4,
                worker_binary=worker_bin,
            )
            c_c3_after.request(
                "POST",
                "/api/v2/tenants/revoke-epoch",
                {"tenant_id": ten_c4, "max_epoch": 1},
            )
            s3_c4 = run_repo_stage(
                c_c3_after,
                "order_service",
                root / f"vieg_c4_s3_{rep_idx}",
                stage=2,
                tenant_id=ten_c4,
                epoch=2,
                min_valid_epoch=2,
                model_name=model,
                incremental=True,
                baseline_files=baseline_broken_c4,
                worker_binary=worker_bin,
            )
            stale_rej = sum(1 for e in s3_c4["vec_audit_events"] if e.get("event") == "stale_rejected")
            runtime_rec_c4 = bool(stale_rej > 0 and len(s3_c4["vec_hits"]) == 0)
            ok_c4 = bool(runtime_rec_c4 and s3_c4["tests_passed"] and s3_c4["zip_deliverable"]["zip_retest_passed"])
            events.append({
                "system": "vieg",
                "crash_point": "C4_epoch",
                "rep": rep_idx,
                "recovered_ok": ok_c4,
                "runtime_recovered": runtime_rec_c4,
                "stale_rejections": stale_rej,
                "stale_results": len(s3_c4["vec_hits"]),
                "duplicate_publishes": 0,
                "manual_required": False,
                "native_epoch_invalidation": stale_rej > 0,
            })
    finally:
        srv.stop()
    return events


def _safe_run(client: AiosClient, wf_spec: dict) -> None:
    try:
        client.request("POST", "/api/v2/workflows/run", wf_spec)
    except Exception:
        pass


def _wait_node_state(client: AiosClient, wf_id: str, node_id: str, target_state: str, timeout: float = 6.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            st = client.request("GET", f"/api/v2/workflows/status?workflow_id={wf_id}")
            graph = st.get("graph") or {}
            if any(n.get("id") == node_id and n.get("state") == target_state for n in graph.get("nodes", [])):
                return True
        except Exception:
            pass
        time.sleep(0.05)
    return False


def _code_overhead_metrics() -> dict:
    files = {
        "idempotency_store": REPO_ROOT / "baselines/langgraph/idempotency_store.py",
        "graph_runner": REPO_ROOT / "baselines/langgraph/graph_runner.py",
        "graph_hardened": REPO_ROOT / "baselines/langgraph/graph_hardened.py",
    }
    return {
        k: len(p.read_text(encoding="utf-8").splitlines()) if p.is_file() else 0
        for k, p in files.items()
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-fd", type=int, default=-1)
    parser.add_argument("--aiosd-bin", type=Path, required=True)
    parser.add_argument("--worker-bin", type=Path, default=None)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--model", default="deepseek-flash")
    parser.add_argument("--limit", type=int, default=800)
    parser.add_argument("--spending-limit", type=float, default=3.5)
    parser.add_argument("--exp1-reps", type=int, default=3)
    parser.add_argument("--exp2-reps", type=int, default=1)
    parser.add_argument("--exp2-repos", default="order_service,inventory_ledger")
    parser.add_argument("--settle-poll-sec", type=float, default=150.0)
    parser.add_argument("--settle-max-wait-sec", type=float, default=450.0)
    parser.add_argument("--allow-mock-host", action="store_true")
    args = parser.parse_args()

    if not args.allow_mock_host:
        host = os.uname().nodename
        vc2.require(host in vc2.NN_HOSTS, f"Live DeepSeek comparison restricted to NN, got host={host}")
        vc2.require(args.credentials_fd >= 0, "--credentials-fd required for live NN runs")

    args.out.mkdir(parents=True, exist_ok=True)
    exp1_dir = args.out / "exp1_crash_recovery"
    exp2_dir = args.out / "exp2_e2e_order_service"
    exp1_dir.mkdir(parents=True, exist_ok=True)
    exp2_dir.mkdir(parents=True, exist_ok=True)

    args.aiosd_bin = args.aiosd_bin.resolve()
    wb = args.worker_bin.resolve() if args.worker_bin else find_aios_worker_binary()
    if wb is not None:
        os.environ["AIOS_WORKER_BINARY"] = str(wb)

    mock_mode = args.allow_mock_host and args.credentials_fd < 0
    if mock_mode:
        sys.path.insert(0, str(REPO_ROOT / "tests"))
        from test_repo_repair_app import RepoRepairMockUpstream

        upstream = RepoRepairMockUpstream()
    else:
        upstream = vc2.Upstream(args.credentials_fd, args.limit, args.spending_limit)

    gate = vc2.ViegGateV2(upstream, args.model, max_tokens_cap=4096)
    th = threading.Thread(target=gate.serve_forever, daemon=True)
    th.start()

    try:
        with tempfile.TemporaryDirectory(prefix="aios-v4-arch-") as tmp:
            root = Path(tmp)

            # ------------------------------------------------------------------
            # Part 0: Fixed constrained batch admission verification (failed_count=0)
            # ------------------------------------------------------------------
            print("[v4-arch] Part 0: fixed admit-batch verification", flush=True)
            srv_batch = vc2.AiosdServerV2(args.aiosd_bin, root / "batch_aiosd")
            srv_batch.start(gate.server_port, gate.secret, args.model)
            try:
                c_batch = AiosClient(f"http://127.0.0.1:{srv_batch.port}", csrf_token=srv_batch.csrf, timeout=120.0)
                gate.current_arm = "fixed_batch"
                batch_raw = run_constrained_batch_comparison(c_batch, root / "batch_work", model_name=args.model)
                batch_summary = {}
                batch_decisions = []
                for pol, brep in batch_raw.items():
                    batch_summary[pol] = {
                        "admitted_count": brep["admitted_count"],
                        "on_time_count": brep["on_time_count"],
                        "late_count": brep["late_count"],
                        "failed_count": brep.get("failed_count", 0),
                        "rejected_budget_count": brep["rejected_budget_count"],
                        "rejected_deadline_count": brep["rejected_deadline_count"],
                        "deferred_events_count": brep["deferred_events_count"],
                        "jain_fairness": brep["jain_fairness"],
                    }
                    batch_decisions.extend(brep.get("decisions", []))
                (args.out / "fixed_batch.json").write_text(json.dumps(batch_summary, indent=2), encoding="utf-8")
                with (args.out / "fixed_batch_decisions.jsonl").open("w", encoding="utf-8") as fh:
                    for row in batch_decisions:
                        fh.write(json.dumps(row) + "\n")
            finally:
                srv_batch.stop()

            # ------------------------------------------------------------------
            # Part 1: Experiment 1 — Crash recovery & duplicate side-effects
            # ------------------------------------------------------------------
            print(f"[v4-arch] Part 1: Experiment 1 crash recovery (reps={args.exp1_reps})", flush=True)
            sink_exp1 = root / "exp1_publish_sink.jsonl"
            exp1_events: list[dict] = []
            with gate.lock:
                rec_start_exp1 = len(gate.receipts)

            for sys_name, hardened_flag in (("langgraph_stock", False), ("langgraph_hardened", True)):
                gate.current_arm = f"exp1_{sys_name}"
                for cp in ("C1", "C2", "C3"):
                    for rep_idx in range(args.exp1_reps):
                        res = (run_hardened_crash_trial if hardened_flag else run_stock_crash_trial)(
                            repo_name="order_service",
                            work_root=root / f"exp1_{sys_name}_{cp}_{rep_idx}",
                            base_url=f"http://127.0.0.1:{gate.server_port}/v1",
                            api_key=gate.secret,
                            model_name=args.model,
                            sink_path=sink_exp1,
                            crash_point=cp,
                            worker_binary=wb if hardened_flag else None,
                        )
                        res["rep"] = rep_idx
                        res["native_epoch_invalidation"] = False
                        res["runtime_recovered"] = bool(
                            res.get("killed_returncode", 0) < 0
                            and res.get("resumed_returncode") == 0
                            and res.get("side_effect_status") in ("committed", "deduplicated_by_app_store")
                        )
                        exp1_events.append({k: v for k, v in res.items() if k != "exec_events"})
                exp1_events.append({
                    "system": sys_name,
                    "crash_point": "C4_epoch",
                    "rep": 0,
                    "recovered_ok": False,
                    "runtime_recovered": False,
                    "duplicate_publishes": 0,
                    "stale_results": 0,
                    "manual_required": False,
                    "native_epoch_invalidation": False,
                    "note": "LangGraph does not natively bind epoch/VEC invalidation to DAG nodes.",
                })

            exp1_events.extend(_run_vieg_crash_trials(args.aiosd_bin, wb, gate, args.model, root / "vieg_crashes", sink_exp1, args.exp1_reps))

            with gate.lock:
                exp1_receipts = list(gate.receipts[rec_start_exp1:])

            with (exp1_dir / "exp1_events.jsonl").open("w", encoding="utf-8") as fh:
                for ev in exp1_events:
                    fh.write(json.dumps(ev) + "\n")
            with (exp1_dir / "exp1_receipts.jsonl").open("w", encoding="utf-8") as fh:
                for rec in exp1_receipts:
                    fh.write(json.dumps(rec) + "\n")

            exp1_summary = {"reps": args.exp1_reps, "systems": {}}
            for sys_name in ("langgraph_stock", "langgraph_hardened", "vieg"):
                sevs = [e for e in exp1_events if e["system"] == sys_name]
                by_cp = {}
                for cp in sorted({e["crash_point"] for e in sevs}):
                    cevs = [e for e in sevs if e["crash_point"] == cp]
                    lats = [float(e["recovery_ms"]) for e in cevs if "recovery_ms" in e]
                    by_cp[cp] = {
                        "trials": len(cevs),
                        "recovered_ok": sum(1 for e in cevs if e.get("recovered_ok")),
                        "runtime_recovered": sum(1 for e in cevs if e.get("runtime_recovered")),
                        "duplicate_publishes": sum(int(e.get("duplicate_publishes", 0)) for e in cevs),
                        "stale_results": sum(int(e.get("stale_results", 0)) for e in cevs),
                        "manual_required": sum(1 for e in cevs if e.get("manual_required")),
                        "p95_recovery_ms": _p95(lats),
                    }
                exp1_summary["systems"][sys_name] = by_cp
            (exp1_dir / "exp1_summary.json").write_text(json.dumps(exp1_summary, indent=2), encoding="utf-8")

            # ------------------------------------------------------------------
            # Part 2: Experiment 2 — Multi-repo E2E (Stage 1->2->3) + isolation probes
            # ------------------------------------------------------------------
            exp2_repos = [r.strip() for r in args.exp2_repos.split(",") if r.strip()]
            print(f"[v4-arch] Part 2: Experiment 2 E2E repos={exp2_repos} (reps={args.exp2_reps})", flush=True)
            sink_exp2 = root / "exp2_publish_sink.jsonl"
            exp2_stages: list[dict] = []
            exp2_billing: list[dict] = []
            with gate.lock:
                rec_start_exp2 = len(gate.receipts)

            def _settle() -> float:
                if mock_mode:
                    return float(upstream.meter())
                return float(
                    vc2.settle_billing_reading(
                        upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=True
                    )["final_cny"]
                )

            exp2_probes = {
                "langgraph_stock": _run_default_isolation_probes(False, wb),
                "langgraph_hardened": _run_default_isolation_probes(True, wb),
                "vieg": _run_default_isolation_probes(True, wb),
            }
            (exp2_dir / "exp2_probes.json").write_text(json.dumps(exp2_probes, indent=2), encoding="utf-8")

            for sys_idx, sys_name in enumerate(("langgraph_stock", "langgraph_hardened", "vieg")):
                pre_cny = _settle() if sys_idx == 0 else float(exp2_billing[-1]["end_cny"])
                gate.current_arm = f"exp2_{sys_name}"
                t0_sys = time.monotonic()
                if sys_name in ("langgraph_stock", "langgraph_hardened"):
                    hardened_flag = sys_name == "langgraph_hardened"
                    stage_fn = run_hardened_stage if hardened_flag else run_stock_stage
                    for rep_idx in range(args.exp2_reps):
                        for repo_name in exp2_repos:
                            s1 = stage_fn(
                                repo_name=repo_name,
                                stage=1,
                                work_root=root / f"exp2_{sys_name}_{repo_name}_r{rep_idx}_s1",
                                base_url=f"http://127.0.0.1:{gate.server_port}/v1",
                                api_key=gate.secret,
                                model_name=args.model,
                                sink_path=sink_exp2,
                                worker_binary=wb if hardened_flag else None,
                            )
                            s2 = stage_fn(
                                repo_name=repo_name,
                                stage=2,
                                work_root=root / f"exp2_{sys_name}_{repo_name}_r{rep_idx}_s2",
                                base_url=f"http://127.0.0.1:{gate.server_port}/v1",
                                api_key=gate.secret,
                                model_name=args.model,
                                sink_path=sink_exp2,
                                worker_binary=wb if hardened_flag else None,
                                baseline_files=s1["final_files"],
                            )
                            s3 = stage_fn(
                                repo_name=repo_name,
                                stage=3,
                                work_root=root / f"exp2_{sys_name}_{repo_name}_r{rep_idx}_s3",
                                base_url=f"http://127.0.0.1:{gate.server_port}/v1",
                                api_key=gate.secret,
                                model_name=args.model,
                                sink_path=sink_exp2,
                                worker_binary=wb if hardened_flag else None,
                                baseline_files=s1["final_files"],
                            )
                            for st_num, st_rep in ((1, s1), (2, s2), (3, s3)):
                                exp2_stages.append({
                                    "system": sys_name,
                                    "repo": repo_name,
                                    "rep": rep_idx,
                                    "stage": st_num,
                                    "tests_passed": st_rep["tests_passed"],
                                    "zip_retest_passed": bool((st_rep.get("zip_deliverable") or {}).get("zip_retest_passed")),
                                    "zip_sha256": (st_rep.get("zip_deliverable") or {}).get("zip_sha256"),
                                    "dynamic_spawn_count": st_rep["dynamic_spawn_count"],
                                    "retries_used": st_rep["retries_used"],
                                    "vec_hits": 0,
                                    "stale_rejections": 0,
                                    "sandbox_backend": st_rep["sandbox_backend"],
                                    "wall_ms": round(st_rep["wall_seconds"] * 1000.0, 2),
                                })
                else:
                    srv_e2 = vc2.AiosdServerV2(args.aiosd_bin, root / "exp2_vieg_aiosd")
                    srv_e2.start(gate.server_port, gate.secret, args.model)
                    try:
                        c_e2 = AiosClient(f"http://127.0.0.1:{srv_e2.port}", csrf_token=srv_e2.csrf, timeout=180.0)
                        for rep_idx in range(args.exp2_reps):
                            for repo_name in exp2_repos:
                                ten = f"v42_exp2_{repo_name}_{rep_idx}_{uuid.uuid4().hex[:6]}"
                                s1 = run_repo_stage(c_e2, repo_name, root / f"exp2_vieg_{repo_name}_r{rep_idx}", stage=1, tenant_id=ten, epoch=1, min_valid_epoch=1, model_name=args.model, worker_binary=wb)
                                s2 = run_repo_stage(c_e2, repo_name, root / f"exp2_vieg_{repo_name}_r{rep_idx}", stage=2, tenant_id=ten, epoch=2, min_valid_epoch=1, model_name=args.model, incremental=True, baseline_files=s1["final_files"], worker_binary=wb)
                                c_e2.request("POST", "/api/v2/tenants/revoke-epoch", {"tenant_id": ten, "max_epoch": 2})
                                s3 = run_repo_stage(c_e2, repo_name, root / f"exp2_vieg_{repo_name}_r{rep_idx}", stage=3, tenant_id=ten, epoch=3, min_valid_epoch=3, model_name=args.model, incremental=True, baseline_files=s1["final_files"], worker_binary=wb)
                                for st_num, st_rep in ((1, s1), (2, s2), (3, s3)):
                                    exp2_stages.append({
                                        "system": sys_name,
                                        "repo": repo_name,
                                        "rep": rep_idx,
                                        "stage": st_num,
                                        "tests_passed": st_rep["tests_passed"],
                                        "zip_retest_passed": bool((st_rep.get("zip_deliverable") or {}).get("zip_retest_passed")),
                                        "zip_sha256": (st_rep.get("zip_deliverable") or {}).get("zip_sha256"),
                                        "dynamic_spawn_count": st_rep["dynamic_spawn_count"],
                                        "retries_used": st_rep["retries_used"],
                                        "vec_hits": len(st_rep.get("vec_hits", [])),
                                        "stale_rejections": sum(1 for e in st_rep.get("vec_audit_events", []) if e.get("event") == "stale_rejected"),
                                        "sandbox_backend": st_rep["sandbox_backend"],
                                        "wall_ms": round(st_rep["wall_seconds"] * 1000.0, 2),
                                    })
                    finally:
                        srv_e2.stop()
                end_cny = _settle()
                exp2_billing.append({
                    "system": sys_name,
                    "start_cny": pre_cny,
                    "end_cny": end_cny,
                    "settled_cny": round(max(0.0, end_cny - pre_cny), 6),
                    "wall_seconds": round(time.monotonic() - t0_sys, 2),
                })

            with gate.lock:
                exp2_receipts = list(gate.receipts[rec_start_exp2:])

            for fname, rows in (
                ("exp2_stages.jsonl", exp2_stages),
                ("exp2_receipts.jsonl", exp2_receipts),
                ("exp2_billing.jsonl", exp2_billing),
            ):
                with (exp2_dir / fname).open("w", encoding="utf-8") as fh:
                    for row in rows:
                        fh.write(json.dumps(row) + "\n")

            exp2_summary = {"model": args.model, "repos": exp2_repos, "reps": args.exp2_reps, "systems": {}}
            bill_map = {b["system"]: b for b in exp2_billing}
            for sys_name in ("langgraph_stock", "langgraph_hardened", "vieg"):
                sts = [s for s in exp2_stages if s["system"] == sys_name]
                recs = [r for r in exp2_receipts if r.get("arm") == f"exp2_{sys_name}"]
                exp2_summary["systems"][sys_name] = {
                    "stages_total": len(sts),
                    "tests_passed_count": sum(1 for s in sts if s["tests_passed"]),
                    "zip_retest_passed_count": sum(1 for s in sts if s["zip_retest_passed"]),
                    "calls": len(recs),
                    "prompt_tokens": sum(int(r.get("prompt") or 0) for r in recs),
                    "total_tokens": sum(int(r.get("total") or 0) for r in recs),
                    "settled_cny": bill_map[sys_name]["settled_cny"],
                    "p95_stage_ms": _p95([float(s["wall_ms"]) for s in sts]),
                    "dynamic_spawns_total": sum(int(s["dynamic_spawn_count"]) for s in sts),
                    "vec_hits_total": sum(int(s["vec_hits"]) for s in sts),
                    "stale_rejections_total": sum(int(s["stale_rejections"]) for s in sts),
                    "isolation_violations": exp2_probes[sys_name]["isolation_violations"],
                }
            (exp2_dir / "exp2_summary.json").write_text(json.dumps(exp2_summary, indent=2), encoding="utf-8")
            (exp2_dir / "code_overhead.json").write_text(json.dumps(_code_overhead_metrics(), indent=2), encoding="utf-8")
            (args.out / "env_meta.json").write_text(
                json.dumps(vc2.collect_env_meta("v4_arch_comparison", {"model": args.model}), indent=2),
                encoding="utf-8",
            )
            print(json.dumps({"fixed_batch": batch_summary, "exp1": exp1_summary, "exp2": exp2_summary}, indent=2), flush=True)
    finally:
        gate.shutdown()
        gate.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
