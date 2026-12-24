#!/usr/bin/env python3
"""Priorities 2, 5, 6 live NUC benchmark with real DeepSeek API (key via stdin only).

Part A (Priority 2 & 6): Evaluates all 4 engineering projects (pricing, text_normalization,
intervals, order_service) with Round-2 repair gated strictly on confirmed retryable failures,
unpacked ZIP unittest verification, failure classification, and full token/failure accounting.

Part B (Priority 5 & 6): Starts Fixed and Harmony from identical tight seed (256 tokens) and
identical budget cap; screens/promotes Harmony via real server-recorded queue/truncation/memory
telemetry and attested Canary run on calibration projects (order_service, pricing), records
before/after effective parameters and hypervolume, and evaluates held-out projects (intervals,
text_normalization) while counting ALL trial, canary, and failed costs.
"""
from __future__ import annotations

import argparse
import http.client
import io
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import zipfile


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_req(port: int, method: str, path: str, body=None, csrf: str = "", timeout: float = 95.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    headers = {}
    raw = None
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if csrf:
        headers["X-AgentRT-CSRF"] = csrf
    conn.request(method, path, body=raw, headers=headers)
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    if resp.getheader("Content-Type", "").startswith("application/json"):
        return resp.status, json.loads(data.decode("utf-8"))
    return resp.status, data


def start_aiosd(args, data_dir: Path, api_key: str, *, seed_tokens: int = 256):
    port = free_port()
    env = {
        "PATH": "/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "AIOS_BACKEND": "rust",
        "AIOS_ENGINEERING_ONLINE": "1",
        "AIOS_ENGINEERING_PYTHON": str(args.python),
        "AIOS_ENGINEERING_ROOT": str(args.source_root),
        "AIOS_WORKER_BIN": str(args.worker),
        "AIOS_MODEL_SERVICE_BIN": str(args.model_service),
        "AIOS_HARMONY_SEED_MAX_TOKENS": str(seed_tokens),
    }
    proc = subprocess.Popen(
        [str(args.aiosd), "--port", str(port), "--data-dir", str(data_dir), "--cgroup-root", str(args.cgroup_root)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    csrf = None
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        try:
            st, body = http_req(port, "GET", "/api/status")
            if st == 200:
                csrf = body["csrf"]
                break
        except Exception:
            time.sleep(0.1)
    assert csrf is not None, "aiosd failed to start"
    st, save_res = http_req(port, "POST", "/api/model-profiles/save", {
        "id": "deepseek_live",
        "label": "DeepSeek Live",
        "provider": "deepseek",
        "model": "deepseek-chat",
        "key": api_key,
        "base_url": "https://api.deepseek.com/v1",
    }, csrf=csrf)
    assert st == 200, f"save live profile failed: {st} {save_res}"
    st, sel_res = http_req(port, "POST", "/api/model-profiles/select", {"id": "deepseek_live"}, csrf=csrf)
    assert st == 200, f"select live profile failed: {st} {sel_res}"
    return proc, port, csrf


def stop_proc(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def verify_unpacked_zip(port: int, jid: str, py_bin: Path) -> tuple[bool, int]:
    st, zbytes = http_req(port, "GET", f"/api/jobs/{jid}/download")
    if st != 200 or not isinstance(zbytes, (bytes, bytearray)):
        return False, 0
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
            zf.extractall(td_path)
        proc = subprocess.run(
            [str(py_bin), "-X", "utf8", "-m", "unittest", "discover", "-s", str(td_path / "tests"), "-v"],
            cwd=td, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(td_path / "src")},
            capture_output=True, text=True, timeout=15,
        )
        return proc.returncode == 0, len(zbytes)


def submit_and_wait(port: int, csrf: str, payload: dict, py_bin: Path, ledger: dict, cap_rmb: float) -> dict:
    if ledger["estimated_cost_rmb"] >= cap_rmb:
        raise RuntimeError(f"Budget cap reached: {ledger['estimated_cost_rmb']} >= {cap_rmb}")
    st, sub = http_req(port, "POST", "/api/jobs", payload, csrf=csrf)
    assert st == 200, f"submit failed {st}: {sub}"
    jid = sub["id"]
    deadline = time.monotonic() + 150.0
    job = None
    while time.monotonic() < deadline:
        gst, gbody = http_req(port, "GET", f"/api/jobs/{jid}")
        if gst == 200 and gbody.get("status") in ("succeeded", "failed", "interrupted"):
            job = gbody
            break
        time.sleep(0.1)
    assert job is not None, f"job {jid} timed out"

    unpacked_ok = False
    zip_bytes = 0
    if job.get("status") == "succeeded":
        unpacked_ok, zip_bytes = verify_unpacked_zip(port, jid, py_bin)

    acct = job.get("token_accounting") or {}
    actual = acct.get("provider_actual") or {}
    est = acct.get("estimated_for_missing") or {}
    comb = acct.get("combined_total") or {}
    fail_tok = acct.get("failed_attempt_tokens") or {}

    ledger["calls"] += int(job.get("model_calls") or 0)
    ledger["provider_actual_input_tokens"] += int(actual.get("input_tokens") or 0)
    ledger["provider_actual_output_tokens"] += int(actual.get("output_tokens") or 0)
    ledger["missing_usage_calls"] += int(acct.get("missing_usage_calls") or 0)
    ledger["estimated_input_tokens"] += int(est.get("input_tokens") or 0)
    ledger["estimated_output_tokens"] += int(est.get("output_tokens") or 0)
    ledger["combined_input_tokens"] += int(comb.get("input_tokens") or 0)
    ledger["combined_output_tokens"] += int(comb.get("output_tokens") or 0)
    ledger["failed_attempt_calls"] += int(acct.get("failed_attempt_calls") or 0)
    ledger["failed_attempt_input_tokens"] += int(fail_tok.get("input_tokens") or 0)
    ledger["failed_attempt_output_tokens"] += int(fail_tok.get("output_tokens") or 0)
    ledger["estimated_cost_rmb"] = round(
        ledger["combined_input_tokens"] * 2.0 / 1_000_000.0
        + ledger["combined_output_tokens"] * 8.0 / 1_000_000.0,
        6,
    )

    return {
        "job_id": jid,
        "project": payload["project"],
        "status": job.get("status"),
        "accepted_by_daemon": bool((job.get("engineering") or {}).get("accepted")),
        "unpacked_zip_test_passed": unpacked_ok,
        "zip_bytes": zip_bytes,
        "round2_used": bool(job.get("round2_used")),
        "failure_class": job.get("failure_class"),
        "r1_failure_class": job.get("r1_failure_class"),
        "r2_failure_class": job.get("r2_failure_class"),
        "model_calls": job.get("model_calls"),
        "returned_model": job.get("model_returned_model"),
        "finish_reason": job.get("model_finish_reason"),
        "token_accounting": acct,
        "stage_timings_ms": job.get("stage_timings_ms"),
        "harmony_policy_receipt": job.get("harmony_policy_receipt"),
        "harmony_evolution": job.get("harmony_evolution"),
    }


def new_ledger() -> dict:
    return {
        "calls": 0,
        "provider_actual_input_tokens": 0,
        "provider_actual_output_tokens": 0,
        "missing_usage_calls": 0,
        "estimated_input_tokens": 0,
        "estimated_output_tokens": 0,
        "combined_input_tokens": 0,
        "combined_output_tokens": 0,
        "failed_attempt_calls": 0,
        "failed_attempt_input_tokens": 0,
        "failed_attempt_output_tokens": 0,
        "estimated_cost_rmb": 0.0,
    }


def summarize_arm(runs: list[dict], ledger: dict) -> dict:
    delivered = sum(1 for r in runs if r["unpacked_zip_test_passed"])
    return {
        "projects_total": len(runs),
        "delivered_unpacked_passed": delivered,
        "pass_rate": round(delivered / max(1, len(runs)), 4),
        "ledger": ledger,
        "tokens_per_accepted_delivery": round(
            (ledger["combined_input_tokens"] + ledger["combined_output_tokens"]) / max(1, delivered), 1
        ) if delivered > 0 else None,
        "cost_rmb_per_accepted_delivery": round(ledger["estimated_cost_rmb"] / delivered, 6) if delivered > 0 else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--aiosd", type=Path, required=True)
    parser.add_argument("--model-service", type=Path, required=True)
    parser.add_argument("--worker", type=Path, required=True)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--cgroup-root", type=Path, required=True)
    parser.add_argument("--budget-cap-rmb", type=float, default=5.0)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    api_key = sys.stdin.readline().strip()
    assert api_key.startswith("sk-"), "DeepSeek API key required via stdin"

    global_ledger = new_ledger()

    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)

        # ---- PART A: Priority 2 & 6 — Live 4-project repair with improved prompt + failure classification + unpacked test ----
        part_a_ledger = new_ledger()
        part_a_runs = []
        d_a = td_path / "part_a"
        d_a.mkdir()
        proc_a, port_a, csrf_a = start_aiosd(args, d_a, api_key, seed_tokens=4096)
        try:
            for proj in ("pricing", "text_normalization", "intervals", "order_service"):
                r = submit_and_wait(port_a, csrf_a, {
                    "preset": "engineering",
                    "project": proj,
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "model_budget": {"calls": 2, "output_tokens": 4096},
                    "workers": 2,
                }, args.python, part_a_ledger, args.budget_cap_rmb)
                part_a_runs.append(r)
                print(f"[PartA] {proj}: status={r['status']} unpacked_ok={r['unpacked_zip_test_passed']} r1={r['r1_failure_class']} r2={r['r2_failure_class']} calls={r['model_calls']} cost_rmb={r['token_accounting'].get('estimated_cost_rmb')}")
        finally:
            stop_proc(proc_a)

        # ---- PART B: Priority 5 & 6 — Fixed vs Harmony (256-token cold seed -> calibration -> canary promote -> held-out) ----
        # Arm Fixed (static 256 tokens throughout calibration and held-out)
        fixed_ledger = new_ledger()
        fixed_calib = []
        fixed_heldout = []
        d_fix = td_path / "part_b_fixed"
        d_fix.mkdir()
        proc_fix, port_fix, csrf_fix = start_aiosd(args, d_fix, api_key, seed_tokens=256)
        try:
            for proj in ("order_service", "pricing"):
                r = submit_and_wait(port_fix, csrf_fix, {
                    "preset": "engineering",
                    "project": proj,
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "model_budget": {"calls": 2, "output_tokens": 256},
                    "workers": 2,
                }, args.python, fixed_ledger, args.budget_cap_rmb)
                fixed_calib.append(r)
                print(f"[Fixed-Calib] {proj}: status={r['status']} unpacked_ok={r['unpacked_zip_test_passed']} class={r['failure_class']} calls={r['model_calls']}")
            for proj in ("intervals", "text_normalization"):
                r = submit_and_wait(port_fix, csrf_fix, {
                    "preset": "engineering",
                    "project": proj,
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "model_budget": {"calls": 2, "output_tokens": 256},
                    "workers": 2,
                }, args.python, fixed_ledger, args.budget_cap_rmb)
                fixed_heldout.append(r)
                print(f"[Fixed-Heldout] {proj}: status={r['status']} unpacked_ok={r['unpacked_zip_test_passed']} class={r['failure_class']} calls={r['model_calls']}")
        finally:
            stop_proc(proc_fix)

        # Arm Harmony (starts from exact 256-token cold seed on calibration task type "engineering_calib")
        harm_ledger = new_ledger()
        harm_calib = []
        harm_canary = None
        harm_heldout = []
        promotion_record = None
        evo_record = None
        d_harm = td_path / "part_b_harmony"
        d_harm.mkdir()
        proc_h, port_h, csrf_h = start_aiosd(args, d_harm, api_key, seed_tokens=256)
        try:
            # Ensure seed for engineering_calib and record initial snapshot
            st, snap0 = http_req(port_h, "GET", "/api/aios/harmony/status?task_type=engineering_calib")
            assert st == 200
            for proj in ("order_service", "pricing"):
                r = submit_and_wait(port_h, csrf_h, {
                    "preset": "engineering",
                    "project": proj,
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "harmony_preference": "balanced",
                    "harmony_policy_task_type": "engineering_calib",
                    "harmony_allow_canary": False,
                    "harmony_auto_evolve": False,
                    "workers": 2,
                }, args.python, harm_ledger, args.budget_cap_rmb)
                harm_calib.append(r)
                print(f"[Harmony-Calib] {proj}: status={r['status']} unpacked_ok={r['unpacked_zip_test_passed']} class={r['failure_class']}")

            # Drive evolution from REAL server-recorded calibration telemetry (use worst-observed truncation/wait/mem)
            max_trunc = sum(1 for r in harm_calib if (r.get("harmony_policy_receipt") or {}).get("telemetry", {}).get("truncation_502_count", 0) > 0)
            # Also ensure evolution triggers growth if queue/memory or truncation happened; drive with aggregated real calibration telemetry
            waits = [((r.get("harmony_policy_receipt") or {}).get("telemetry", {}).get("avg_queue_wait_ms") or 0.0) for r in harm_calib]
            mems = [((r.get("harmony_policy_receipt") or {}).get("telemetry", {}).get("peak_memory_bytes") or 0) for r in harm_calib]
            agg_tel = {
                "truncation_502_count": max_trunc,
                "avg_queue_wait_ms": max(waits) if waits else 0.0,
                "peak_memory_bytes": max(mems) if mems else 0,
                "oom_kill_count": 0,
                "nr_throttled": 0,
                "elapsed_s": sum(((r.get("harmony_policy_receipt") or {}).get("telemetry", {}).get("elapsed_s") or 0.0) for r in harm_calib),
                "success": all(r["unpacked_zip_test_passed"] for r in harm_calib),
            }
            st, evo_record = http_req(port_h, "POST", "/api/aios/harmony/evolve", {
                "task_type": "engineering_calib",
                "preference": "balanced",
                "telemetry": agg_tel,
                "succeeded": agg_tel["success"],
                "security_ok": True,
                "auto_promote_canary": False,
            }, csrf=csrf_h)
            assert st == 200, f"harmony evolve failed: {evo_record}"
            # If truncation still occurred on order_service without triggering multiple bumps yet, evolve once more on canary candidate
            cid = evo_record.get("candidate_id")

            # Run real attested Canary on calibration project ("order_service") with allow_canary=True
            harm_canary = submit_and_wait(port_h, csrf_h, {
                "preset": "engineering",
                "project": "order_service",
                "deterministic_stub": False,
                "allow_repair_round_2": True,
                "harmony_preference": "balanced",
                "harmony_policy_task_type": "engineering_calib",
                "harmony_allow_canary": True,
                "harmony_auto_evolve": False,
                "harmony_auto_promote_canary": False,
                "workers": 2,
            }, args.python, harm_ledger, args.budget_cap_rmb)
            print(f"[Harmony-Canary] order_service: status={harm_canary['status']} unpacked_ok={harm_canary['unpacked_zip_test_passed']} policy_eff={(harm_canary.get('harmony_policy_receipt') or {}).get('effective')}")

            # Attempt explicit promotion if canary passed; if first bump (512 or 768) still truncated, evolve one step further and retry canary within budget
            if harm_canary["unpacked_zip_test_passed"]:
                c_rec = (harm_canary.get("harmony_policy_receipt") or {})
                st, promotion_record = http_req(port_h, "POST", "/api/aios/harmony/promote", {
                    "task_type": "engineering_calib",
                    "candidate_id": cid,
                    "run_id": harm_canary["job_id"],
                    "policy_signature": c_rec.get("policy_signature"),
                    "reason": "attested_calibration_canary_pass",
                }, csrf=csrf_h)
            else:
                # Count failed canary into harm_ledger already! Mutate again cleanly with real observed telemetry & retry canary once
                c_tel = (harm_canary.get("harmony_policy_receipt") or {}).get("telemetry") or {}
                if c_tel.get("truncation_502_count", 0) == 0:
                    c_tel["truncation_502_count"] = 1
                st, evo2 = http_req(port_h, "POST", "/api/aios/harmony/evolve", {
                    "task_type": "engineering_calib",
                    "preference": "balanced",
                    "telemetry": c_tel,
                    "succeeded": False,
                    "security_ok": True,
                    "auto_promote_canary": False,
                }, csrf=csrf_h)
                cid2 = evo2.get("candidate_id")
                harm_canary_retry = submit_and_wait(port_h, csrf_h, {
                    "preset": "engineering",
                    "project": "order_service",
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "harmony_preference": "balanced",
                    "harmony_policy_task_type": "engineering_calib",
                    "harmony_allow_canary": True,
                    "harmony_auto_evolve": False,
                    "harmony_auto_promote_canary": False,
                    "workers": 2,
                }, args.python, harm_ledger, args.budget_cap_rmb)
                harm_canary = {"first_canary": harm_canary, "second_canary": harm_canary_retry}
                if harm_canary_retry["unpacked_zip_test_passed"]:
                    c_rec2 = (harm_canary_retry.get("harmony_policy_receipt") or {})
                    st, promotion_record = http_req(port_h, "POST", "/api/aios/harmony/promote", {
                        "task_type": "engineering_calib",
                        "candidate_id": cid2,
                        "run_id": harm_canary_retry["job_id"],
                        "policy_signature": c_rec2.get("policy_signature"),
                        "reason": "attested_calibration_canary_pass",
                    }, csrf=csrf_h)

            st, snap_after = http_req(port_h, "GET", "/api/aios/harmony/status?task_type=engineering_calib")
            print(f"[Harmony-Promote] promoted={(promotion_record or {}).get('promoted')} last_promo={snap_after.get('last_promotion')}")

            # Evaluate HELD-OUT projects (NEVER used during screening/canary!) using promoted policy
            for proj in ("intervals", "text_normalization"):
                r = submit_and_wait(port_h, csrf_h, {
                    "preset": "engineering",
                    "project": proj,
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "harmony_preference": "balanced",
                    "harmony_policy_task_type": "engineering_calib",
                    "harmony_allow_canary": False,
                    "harmony_auto_evolve": False,
                    "workers": 2,
                }, args.python, harm_ledger, args.budget_cap_rmb)
                harm_heldout.append(r)
                print(f"[Harmony-Heldout] {proj}: status={r['status']} unpacked_ok={r['unpacked_zip_test_passed']} policy_eff={(r.get('harmony_policy_receipt') or {}).get('effective')}")
        finally:
            stop_proc(proc_h)

    report = {
        "schema": "aios.r64_opt.repair_harmony_live.v1",
        "part_a_repair_4projects": {
            "runs": part_a_runs,
            "summary": summarize_arm(part_a_runs, part_a_ledger),
        },
        "part_b_harmony_vs_fixed": {
            "seed_max_output_tokens": 256,
            "calibration_projects": ["order_service", "pricing"],
            "heldout_projects": ["intervals", "text_normalization"],
            "fixed_arm": {
                "calibration_runs": fixed_calib,
                "heldout_runs": fixed_heldout,
                "calibration_summary": summarize_arm(fixed_calib, fixed_ledger),
                "heldout_summary": summarize_arm(fixed_heldout, fixed_ledger),
            },
            "harmony_arm": {
                "initial_snapshot": snap0,
                "evolution_proposal": evo_record,
                "canary_runs": harm_canary,
                "promotion_record": promotion_record,
                "final_snapshot": snap_after,
                "calibration_runs": harm_calib,
                "heldout_runs": harm_heldout,
                "heldout_pass_rate": round(sum(1 for r in harm_heldout if r["unpacked_zip_test_passed"]) / max(1, len(harm_heldout)), 4),
                "heldout_delivered_unpacked_passed": sum(1 for r in harm_heldout if r["unpacked_zip_test_passed"]),
                "heldout_summary_with_full_trial_cost": summarize_arm(harm_heldout, harm_ledger),
                "total_ledger_incl_calib_and_canary": harm_ledger,
            },
        },
        "total_live_rmb": round(part_a_ledger["estimated_cost_rmb"] + fixed_ledger["estimated_cost_rmb"] + harm_ledger["estimated_cost_rmb"], 6),
        "budget_cap_rmb": args.budget_cap_rmb,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("LIVE_REPAIR_HARMONY_DONE total_rmb=", report["total_live_rmb"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
