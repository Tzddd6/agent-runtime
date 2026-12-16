"""Run the complete V3 live Step-5 & OS-runtime verification campaign on NN (or local mock).

Executes:
  1. End-to-end 4 multi-file repositories (order_service, inventory_ledger, rate_gateway,
     invoice_engine) x 3 stages (dynamic DAG spawn + sealed memfd IPC refs + default
     aios-worker --sandbox-exec + incremental VEC reuse + revoke-epoch stale rejections).
  2. Live constrained multi-tenant batch admission (`joint2` vs `fifo`) on real workflows.
  3. Live runtime probes (SIGKILL autonomous AttachRunning orphan takeover, default OS
     sandbox escape probes, active memfd lease revocation killing bound live reader PID).
  4. Writes sanitized raw receipts, batch decisions, VEC audit events, probes, env_meta,
     summary, and RAW_SHA256SUMS.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "tools/live"))

from aios.apps.repo_fixtures import REPOS, find_aios_worker_binary
from aios.apps.repo_repair_app import (
    AiosClient,
    run_constrained_batch_comparison,
    run_repo_lifecycle,
)
import vieg_campaign_v2 as vc2


def _run_runtime_probes(client: AiosClient, aiosd: vc2.AiosdServerV2, gate: vc2.ViegGateV2, model: str, worker_bin: Path | None) -> dict:
    # Probe A: Live SIGKILL autonomous AttachRunning orphan takeover.
    se_key = "se_v3_live_orphan_takeover"
    wf_spec = {
        "workflow_id": "wf_v3_orphan_1",
        "tenant_id": "t_v3_orphan",
        "epoch": 1,
        "min_valid_epoch": 1,
        "tasks": [
            {
                "id": "work",
                "agent": "worker_orphan",
                "query_type": "subprocess",
                "idempotent": False,
                "side_effect_key": se_key,
                "query_data": {"sleep_ms": 1500, "result_payload": {"artifact": "v3-bundle.zip", "ok": True}},
            }
        ],
    }
    holder = {}
    def _bg_launch():
        try:
            holder["res"] = client.request("POST", "/api/v2/workflows/run", wf_spec)
        except Exception as exc:
            holder["err"] = str(exc)

    t = threading.Thread(target=_bg_launch, daemon=True)
    t.start()
    deadline = time.monotonic() + 6.0
    saw_running = False
    while time.monotonic() < deadline:
        try:
            st = client.request("GET", "/api/v2/workflows/status?workflow_id=wf_v3_orphan_1")
            graph = st.get("graph") or st
            if any(n.get("id") == "work" and n.get("state") == "running" for n in graph.get("nodes", [])):
                saw_running = True
                break
        except Exception:
            pass
        time.sleep(0.05)
    time.sleep(0.2)
    aiosd.sigkill()
    t.join(timeout=2.0)

    aiosd.start(gate.server_port, gate.secret, model)
    c2 = AiosClient(f"http://127.0.0.1:{aiosd.port}", csrf_token=aiosd.csrf)
    resumed = c2.request("POST", "/api/v2/workflows/run", {**wf_spec, "resume": True})
    se_rec = c2.request("GET", f"/api/v2/side-effects?key={se_key}")
    orphan_probe = {
        "saw_running_before_sigkill": saw_running,
        "succeeded": resumed["states"]["work"] == "succeeded",
        "attempts": resumed["attempts"]["work"],
        "autonomous_takeover": bool((resumed["results"].get("work") or {}).get("autonomous_takeover")),
        "side_effect_committed": se_rec.get("status") == "committed",
        "reconcile_decisions": resumed.get("reconcile_decisions", []),
    }

    # Probe B: Default sandbox escape probes via aios-worker --sandbox-exec.
    wb = worker_bin or find_aios_worker_binary()
    sandbox_probes = {
        "worker_binary": str(wb) if wb else None,
        "read_outside_blocked": False,
        "write_outside_blocked": False,
        "tcp_connect_blocked": False,
        "legitimate_workspace_allowed": False,
    }
    if wb is not None:
        with tempfile.TemporaryDirectory(prefix="v3_ws_") as ws_t, tempfile.TemporaryDirectory(prefix="v3_out_") as out_t:
            ws = Path(ws_t)
            outside = Path(out_t)
            sec = outside / "secret.txt"
            sec.write_text("SECRET", encoding="utf-8")
            wp = outside / "pwn.txt"
            p_r = subprocess.run([str(wb), "--sandbox-exec", str(ws), sys.executable, "-c", f"open({str(sec)!r}).read()"], capture_output=True, text=True, timeout=10)
            p_w = subprocess.run([str(wb), "--sandbox-exec", str(ws), sys.executable, "-c", f"open({str(wp)!r}, 'w').write('x')"], capture_output=True, text=True, timeout=10)
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port = srv.getsockname()[1]
            try:
                p_n = subprocess.run([str(wb), "--sandbox-exec", str(ws), sys.executable, "-c", f"import socket; s=socket.socket(); s.settimeout(2); s.connect(('127.0.0.1', {port}))"], capture_output=True, text=True, timeout=10)
            finally:
                srv.close()
            (ws / "in.txt").write_text("ok", encoding="utf-8")
            p_ok = subprocess.run([str(wb), "--sandbox-exec", str(ws), sys.executable, "-c", "s=open('in.txt').read(); open('out.txt','w').write(s+'!')"], capture_output=True, text=True, timeout=10)
            sandbox_probes.update({
                "read_outside_blocked": p_r.returncode != 0,
                "write_outside_blocked": (p_w.returncode != 0) and (not wp.exists()),
                "tcp_connect_blocked": p_n.returncode != 0,
                "legitimate_workspace_allowed": (p_ok.returncode == 0) and ((ws / "out.txt").read_text(encoding="utf-8") == "ok!"),
            })

    # Probe C: Active memfd lease revocation kills bound live reader PID & denies subsequent access.
    put_ctx = c2.request(
        "POST",
        "/api/v2/context/put",
        {"tenant_id": "t_v3_rev", "epoch": 1, "owner": "insp", "authorized": ["rdr"], "shared": True, "data": {"doc": "secret_repo_ctx"}},
    )
    lease = c2.request(
        "POST",
        "/api/v2/context/open-shared-lease",
        {"tenant_id": "t_v3_rev", "id": put_ctx["id"], "reader": "rdr", "bind_live_reader": True},
    )
    rpid = int(lease["reader_pid"])
    rev = c2.request("POST", "/api/v2/context/revoke-lease", {"tenant_id": "t_v3_rev", "lease_id": lease["lease_id"]})
    dl = time.monotonic() + 2.0
    while Path(f"/proc/{rpid}").exists() and time.monotonic() < dl:
        time.sleep(0.02)
    lease_probe = {
        "revoked": bool(rev.get("revoked")),
        "acl_revoked": bool(rev.get("acl_revoked")),
        "pid_terminated": rpid in rev.get("pids_terminated", []),
        "pid_gone_after_revoke": not Path(f"/proc/{rpid}").exists(),
    }
    return {
        "autonomous_orphan_takeover": orphan_probe,
        "default_sandbox_probes": sandbox_probes,
        "active_lease_revocation": lease_probe,
    }, c2


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-fd", type=int, default=-1)
    parser.add_argument("--aiosd-bin", type=Path, required=True)
    parser.add_argument("--worker-bin", type=Path, default=None)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--model", default="step-5")
    parser.add_argument("--limit", type=int, default=6000)
    parser.add_argument("--spending-limit", type=float, default=150.0)
    parser.add_argument("--cgroup-root", type=Path, default=None)
    parser.add_argument("--allow-mock-host", action="store_true")
    args = parser.parse_args()

    if not args.allow_mock_host:
        host = os.uname().nodename
        vc2.require(host in vc2.NN_HOSTS, f"Live Step calls restricted to NN, got host={host}")
        vc2.require(args.credentials_fd >= 0, "--credentials-fd required for live NN runs")

    args.out.mkdir(parents=True, exist_ok=True)
    if args.worker_bin is not None:
        args.worker_bin = args.worker_bin.resolve()
        os.environ["AIOS_WORKER_BINARY"] = str(args.worker_bin)
    args.aiosd_bin = args.aiosd_bin.resolve()
    wb = args.worker_bin or find_aios_worker_binary()

    if args.allow_mock_host and args.credentials_fd < 0:
        sys.path.insert(0, str(REPO_ROOT / "tests"))
        from test_repo_repair_app import RepoRepairMockUpstream
        upstream = RepoRepairMockUpstream()
    else:
        upstream = vc2.Upstream(args.credentials_fd, args.limit, args.spending_limit)

    gate = vc2.ViegGateV2(upstream, args.model, max_tokens_cap=4096)
    th = threading.Thread(target=gate.serve_forever, daemon=True)
    th.start()

    try:
        with tempfile.TemporaryDirectory(prefix="aios-v3-app-") as tmp:
            root = Path(tmp)
            aiosd = vc2.AiosdServerV2(args.aiosd_bin, root / "aiosd_data", cgroup_root=args.cgroup_root)
            aiosd.start(gate.server_port, gate.secret, args.model)
            try:
                client = AiosClient(f"http://127.0.0.1:{aiosd.port}", csrf_token=aiosd.csrf, timeout=180.0)
                repos_out = {}
                all_vec_events = []
                for rname in REPOS:
                    print(f"[v3-app] running repo lifecycle: {rname}", flush=True)
                    rep = run_repo_lifecycle(client, rname, root / "repos" / rname, model_name=args.model, worker_binary=wb)
                    repos_out[rname] = {
                        k: ({sk: sv for sk, sv in v.items() if sk not in ("final_files", "vec_audit_events")} if isinstance(v, dict) else v)
                        for k, v in rep.items()
                    }
                    all_vec_events.extend(rep["stage3"].get("vec_audit_events", []))

                print("[v3-app] running constrained joint2 vs fifo batch admission", flush=True)
                batch = run_constrained_batch_comparison(client, root / "batch", model_name=args.model)
                batch_rows = []
                batch_summary = {}
                for pol, brep in batch.items():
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
                    for d in brep.get("decisions", []):
                        batch_rows.append(d)

                print("[v3-app] running runtime takeover/sandbox/lease probes", flush=True)
                probes, _client_after = _run_runtime_probes(client, aiosd, gate, args.model, wb)

                with gate.lock:
                    receipts = list(gate.receipts)

                summary = {
                    "campaign": "v3_repo_repair_and_gaps",
                    "model": args.model,
                    "repos": repos_out,
                    "constrained_batch": batch_summary,
                    "receipts_count": len(receipts),
                    "total_tokens": sum(int(r.get("total") or 0) for r in receipts),
                }
                (args.out / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
                (args.out / "runtime_probes.json").write_text(json.dumps(probes, indent=2), encoding="utf-8")
                (args.out / "env_meta.json").write_text(
                    json.dumps(vc2.collect_env_meta("repo_repair_app", {"model": args.model}), indent=2),
                    encoding="utf-8",
                )
                for fname, rows in (
                    ("app_receipts.jsonl", receipts),
                    ("batch_decisions.jsonl", batch_rows),
                    ("vec_audit_events.jsonl", all_vec_events),
                ):
                    with (args.out / fname).open("w", encoding="utf-8") as fh:
                        for row in rows:
                            fh.write(json.dumps(row, ensure_ascii=False) + "\n")

                print(json.dumps({"repos_passed": {k: all(v[s]["tests_passed"] for s in ("stage1", "stage2", "stage3")) for k, v in repos_out.items()}, "batch": batch_summary, "probes": probes}, indent=2), flush=True)
            finally:
                aiosd.stop()
    finally:
        gate.shutdown()
        gate.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
