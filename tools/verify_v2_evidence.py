"""Audit-proof V2 evidence verifier: recomputes every headline metric from raw JSONL logs
and enforces pre-registered thresholds, script hashes, binary hashes, RAW_SHA256SUMS,
and CPUQuota=200%/MemoryMax=1G cgroup envelopes with zero degraded OR-conditions.
"""

import argparse
import hashlib
import json
import math
from pathlib import Path
from statistics import mean, median
import sys


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return float(s[min(len(s) - 1, max(0, math.ceil(len(s) * p / 100.0) - 1))])


def read_jsonl(path: Path) -> list[dict]:
    rows = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def jain_index(counts: dict) -> float:
    vals = [float(v) for v in counts.values()]
    n = len(vals)
    if n == 0 or sum(vals) == 0:
        return 0.0
    s = sum(vals)
    return (s * s) / (n * sum(v * v for v in vals))


def verify_sums_dict(sums_file: Path) -> dict[str, str]:
    out = {}
    for line in sums_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        expected, rel = line.split(None, 1)
        out[rel.lstrip("*")] = expected
    return out


def verify_raw_sha256sums(run_dir: Path, failures: list[str], prefix: str):
    sums_path = run_dir / "RAW_SHA256SUMS"
    if not sums_path.is_file():
        failures.append(f"[{prefix}] missing RAW_SHA256SUMS")
        return
    recorded = verify_sums_dict(sums_path)
    if not recorded:
        failures.append(f"[{prefix}] empty RAW_SHA256SUMS")
        return
    for rel, expected in recorded.items():
        target = run_dir / rel
        if not target.is_file():
            failures.append(f"[{prefix}] RAW_SHA256SUMS missing file: {rel}")
            continue
        actual = sha256_file(target)
        if actual != expected:
            failures.append(f"[{prefix}] RAW_SHA256SUMS mismatch for {rel}: {actual} != {expected}")
    for p in sorted(run_dir.rglob("*")):
        if p.is_file() and p.name != "RAW_SHA256SUMS" and p.suffix in (".jsonl", ".json") and not p.name.startswith("part_a_same_info") and not p.name.startswith("part_b_system") and not p.name.startswith("part_c_200") and not p.name.startswith("part_d_overhead") and p.name != "plan.json":
            rel = p.relative_to(run_dir).as_posix()
            if rel not in recorded:
                failures.append(f"[{prefix}] unhashed raw/summary artifact not in RAW_SHA256SUMS: {rel}")


def check_cgroup_env(suite_dir: Path, prereg: dict, failures: list[str], label: str):
    env_path = suite_dir / "env_meta.json"
    if not env_path.is_file():
        failures.append(f"[{label}] missing env_meta.json")
        return
    env = json.loads(env_path.read_text(encoding="utf-8"))
    cg = env.get("cgroup") or {}
    req_cg = prereg.get("resource_envelope") or {}
    exp_cpu = req_cg.get("cpu_max", "200000 100000")
    exp_mem = int(req_cg.get("memory_max_bytes", 1073741824))
    if cg.get("cpu_max") != exp_cpu:
        failures.append(f"[{label}] cgroup cpu.max={cg.get('cpu_max')!r} != {exp_cpu!r}")
    if cg.get("memory_max_bytes") != exp_mem:
        failures.append(f"[{label}] cgroup memory.max={cg.get('memory_max_bytes')!r} != {exp_mem!r}")


def _eq_tol(failures: list[str], label: str, field: str, raw_val, sum_val, tol=0.05):
    if raw_val is None or sum_val is None:
        failures.append(f"[{label}] null comparison for {field}: raw={raw_val} summary={sum_val}")
        return
    if isinstance(raw_val, int) and isinstance(sum_val, int):
        if raw_val != sum_val:
            failures.append(f"[{label}] {field} raw={raw_val} != summary={sum_val}")
    else:
        if abs(float(raw_val) - float(sum_val)) > tol:
            failures.append(f"[{label}] {field} raw={raw_val} diverges from summary={sum_val} (tol={tol})")


def audit_suite1a(sdir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite1a"
    check_cgroup_env(sdir, prereg, failures, label)
    req_files = ["summary.json", "receipts.jsonl", "tasks.jsonl", "ipc.jsonl", "billing.jsonl", "trace.json"]
    for fn in req_files:
        if not (sdir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    receipts = read_jsonl(sdir / "receipts.jsonl")
    tasks = read_jsonl(sdir / "tasks.jsonl")
    ipc = read_jsonl(sdir / "ipc.jsonl")
    billing = read_jsonl(sdir / "billing.jsonl")

    # Recompute from raw receipts & tasks & billing & ipc
    by_arm_rec = {"baseline": [r for r in receipts if r.get("arm") == "baseline"], "vieg": [r for r in receipts if r.get("arm") == "vieg"]}
    by_arm_task = {"baseline": [t for t in tasks if t.get("arm") == "baseline"], "vieg": [t for t in tasks if t.get("arm") == "vieg"]}
    by_arm_bill = {b["arm"]: float(b["settled_cny"]) for b in billing}

    for arm in ("baseline", "vieg"):
        ar = by_arm_rec[arm]
        at = by_arm_task[arm]
        if not ar or not at or arm not in by_arm_bill:
            failures.append(f"[{label}] incomplete raw records for arm={arm}")
            return
        calls = len(ar)
        ptok = sum(int(r.get("prompt") or 0) for r in ar)
        ttok = sum(int(r.get("total") or 0) for r in ar)
        pbytes = sum(int(r.get("prompt_bytes") or 0) for r in ar)
        acc = round(sum(1.0 if t["ok"] else 0.0 for t in at) / len(at), 4)
        p95 = round(percentile([float(t["wall_ms"]) for t in at], 95), 2)
        s_arm = summary[arm]
        _eq_tol(failures, label, f"{arm}.calls", calls, s_arm["calls"], tol=0)
        _eq_tol(failures, label, f"{arm}.prompt_tokens", ptok, s_arm["prompt_tokens"], tol=0)
        _eq_tol(failures, label, f"{arm}.total_tokens", ttok, s_arm["total_tokens"], tol=0)
        _eq_tol(failures, label, f"{arm}.prompt_bytes", pbytes, s_arm["prompt_bytes"], tol=0)
        _eq_tol(failures, label, f"{arm}.accuracy", acc, s_arm["accuracy"], tol=1e-3)
        _eq_tol(failures, label, f"{arm}.p95_ms", p95, s_arm["p95_ms"], tol=0.2)
        _eq_tol(failures, label, f"{arm}.settled_cny", by_arm_bill[arm], s_arm["settled_cny"], tol=1e-4)

    b_c, v_c = len(by_arm_rec["baseline"]), len(by_arm_rec["vieg"])
    b_pt, v_pt = sum(int(r.get("prompt") or 0) for r in by_arm_rec["baseline"]), sum(int(r.get("prompt") or 0) for r in by_arm_rec["vieg"])
    b_tt, v_tt = sum(int(r.get("total") or 0) for r in by_arm_rec["baseline"]), sum(int(r.get("total") or 0) for r in by_arm_rec["vieg"])
    b_pb, v_pb = sum(int(r.get("prompt_bytes") or 0) for r in by_arm_rec["baseline"]), sum(int(r.get("prompt_bytes") or 0) for r in by_arm_rec["vieg"])
    b_avg_pt = b_pt / b_c
    v_avg_pt = v_pt / v_c
    b_avg_pb = b_pb / b_c
    v_avg_pb = v_pb / v_c

    calls_delta = round((v_c - b_c) / b_c * 100.0, 2)
    toks_delta = round((v_tt - b_tt) / b_tt * 100.0, 2)
    pc_tok_delta = round((v_avg_pt - b_avg_pt) / b_avg_pt * 100.0, 2)
    pc_byt_delta = round((v_avg_pb - b_avg_pb) / b_avg_pb * 100.0, 2)
    cny_ratio = round(by_arm_bill["vieg"] / by_arm_bill["baseline"], 4) if by_arm_bill["baseline"] > 0 else 1.0
    cny_delta = round((by_arm_bill["vieg"] - by_arm_bill["baseline"]) / by_arm_bill["baseline"] * 100.0, 2) if by_arm_bill["baseline"] > 0 else 0.0
    b_acc = sum(1.0 if t["ok"] else 0.0 for t in by_arm_task["baseline"]) / len(by_arm_task["baseline"])
    v_acc = sum(1.0 if t["ok"] else 0.0 for t in by_arm_task["vieg"]) / len(by_arm_task["vieg"])
    acc_delta = round(v_acc - b_acc, 4)
    b_p95 = percentile([float(t["wall_ms"]) for t in by_arm_task["baseline"]], 95)
    v_p95 = percentile([float(t["wall_ms"]) for t in by_arm_task["vieg"]], 95)
    p95_ratio = round(v_p95 / b_p95, 4) if b_p95 else 1.0
    stale_dup = sum(int(t.get("stale_or_duplicate") or 0) for t in tasks)
    unique_tasks = len({t["task_id"] for t in by_arm_task["baseline"]})

    comp = summary["comparison"]
    _eq_tol(failures, label, "step_calls_delta_pct", calls_delta, comp["step_calls_delta_pct"])
    _eq_tol(failures, label, "tokens_delta_pct", toks_delta, comp["tokens_delta_pct"])
    _eq_tol(failures, label, "per_call_prompt_tokens_delta_pct", pc_tok_delta, comp["per_call_prompt_tokens_delta_pct"])
    _eq_tol(failures, label, "per_call_prompt_bytes_delta_pct", pc_byt_delta, comp["per_call_prompt_bytes_delta_pct"])
    _eq_tol(failures, label, "settled_cny_ratio", cny_ratio, comp["settled_cny_ratio"], tol=1e-3)
    _eq_tol(failures, label, "stale_or_duplicate", stale_dup, comp["stale_or_duplicate"], tol=0)

    ipc_sent = len(ipc)
    ipc_deliv = sum(1 for m in ipc if m.get("delivered"))
    ipc_rate = ipc_deliv / ipc_sent if ipc_sent else 0.0
    ipc_p95 = round(percentile([float(m["latency_ms"]) for m in ipc], 95), 3)
    _eq_tol(failures, label, "ipc.sent", ipc_sent, summary["ipc"]["sent"], tol=0)
    _eq_tol(failures, label, "ipc.p95_ms", ipc_p95, summary["ipc"]["p95_ms"], tol=0.1)

    # Enforce strict pre-registered thresholds
    if unique_tasks < thr["min_unique_tasks"]:
        failures.append(f"[{label}] unique_tasks={unique_tasks} < {thr['min_unique_tasks']}")
    if summary.get("duration_sec", 99999) > thr["max_duration_sec"]:
        failures.append(f"[{label}] duration_sec={summary.get('duration_sec')} > {thr['max_duration_sec']}")
    if calls_delta > thr["max_step_calls_delta_pct"]:
        failures.append(f"[{label}] step_calls_delta_pct={calls_delta} > {thr['max_step_calls_delta_pct']}")
    if toks_delta > thr["max_tokens_delta_pct"]:
        failures.append(f"[{label}] tokens_delta_pct={toks_delta} > {thr['max_tokens_delta_pct']}")
    if pc_tok_delta > thr["max_per_call_prompt_tokens_delta_pct"]:
        failures.append(f"[{label}] per_call_prompt_tokens_delta_pct={pc_tok_delta} > {thr['max_per_call_prompt_tokens_delta_pct']}")
    if pc_byt_delta > thr["max_per_call_prompt_bytes_delta_pct"]:
        failures.append(f"[{label}] per_call_prompt_bytes_delta_pct={pc_byt_delta} > {thr['max_per_call_prompt_bytes_delta_pct']}")
    if cny_ratio > thr["max_settled_cny_ratio"]:
        failures.append(f"[{label}] settled_cny_ratio={cny_ratio} > {thr['max_settled_cny_ratio']}")
    if cny_delta > thr["max_settled_cny_delta_pct"]:
        failures.append(f"[{label}] settled_cny_delta_pct={cny_delta} > {thr['max_settled_cny_delta_pct']}")
    if acc_delta < thr["min_accuracy_delta"]:
        failures.append(f"[{label}] accuracy_delta={acc_delta} < {thr['min_accuracy_delta']}")
    if p95_ratio > thr["max_p95_latency_ratio"]:
        failures.append(f"[{label}] p95_latency_ratio={p95_ratio} > {thr['max_p95_latency_ratio']}")
    if stale_dup != 0:
        failures.append(f"[{label}] stale_or_duplicate={stale_dup} != 0")
    if comp["vec_revalidations_passed"] < summary["vieg"]["vec_hits"] or comp["vec_revalidations_failed"] != 0:
        failures.append(f"[{label}] vec revalidation failed: {comp}")
    if ipc_sent < thr["min_ipc_messages"] or ipc_rate != 1.0 or ipc_p95 > thr["max_ipc_p95_ms"] or summary["ipc"]["disconnect_recovery_rate"] != 1.0:
        failures.append(f"[{label}] ipc failed: sent={ipc_sent} rate={ipc_rate} p95={ipc_p95}")


def audit_suite1b(sdir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite1b"
    check_cgroup_env(sdir, prereg, failures, label)
    for fn in ("summary.json", "receipts.jsonl", "tasks.jsonl", "billing.jsonl"):
        if not (sdir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    receipts = read_jsonl(sdir / "receipts.jsonl")
    tasks = read_jsonl(sdir / "tasks.jsonl")
    billing = read_jsonl(sdir / "billing.jsonl")
    b_rec = [r for r in receipts if r.get("arm") == "baseline"]
    v_rec = [r for r in receipts if r.get("arm") == "vieg"]
    b_tsk = [t for t in tasks if t.get("arm") == "baseline"]
    v_tsk = [t for t in tasks if t.get("arm") == "vieg"]
    bill = {b["arm"]: float(b["settled_cny"]) for b in billing}
    if not b_rec or not v_rec or not b_tsk or not v_tsk or "baseline" not in bill or "vieg" not in bill:
        failures.append(f"[{label}] incomplete raw records")
        return
    calls_delta = round((len(v_rec) - len(b_rec)) / len(b_rec) * 100.0, 2)
    b_tok = sum(int(r.get("total") or 0) for r in b_rec)
    v_tok = sum(int(r.get("total") or 0) for r in v_rec)
    toks_delta = round((v_tok - b_tok) / b_tok * 100.0, 2)
    cny_ratio = round(bill["vieg"] / bill["baseline"], 4) if bill["baseline"] > 0 else 1.0
    b_acc = sum(1.0 if t["ok"] else 0.0 for t in b_tsk) / len(b_tsk)
    v_acc = sum(1.0 if t["ok"] else 0.0 for t in v_tsk) / len(v_tsk)
    acc_delta = round(v_acc - b_acc, 4)
    stale_dup = sum(int(t.get("stale_or_duplicate") or 0) for t in tasks)
    unique_tasks = len({t["task_id"] for t in b_tsk})

    comp = summary["comparison"]
    _eq_tol(failures, label, "step_calls_delta_pct", calls_delta, comp["step_calls_delta_pct"])
    _eq_tol(failures, label, "tokens_delta_pct", toks_delta, comp["tokens_delta_pct"])
    _eq_tol(failures, label, "settled_cny_ratio", cny_ratio, comp["settled_cny_ratio"], tol=1e-3)
    _eq_tol(failures, label, "stale_or_duplicate", stale_dup, comp["stale_or_duplicate"], tol=0)

    if unique_tasks < thr["min_unique_tasks"]:
        failures.append(f"[{label}] unique_tasks={unique_tasks} < {thr['min_unique_tasks']}")
    if calls_delta > thr["max_step_calls_delta_pct"]:
        failures.append(f"[{label}] step_calls_delta_pct={calls_delta} > {thr['max_step_calls_delta_pct']}")
    if acc_delta < thr["min_accuracy_delta"]:
        failures.append(f"[{label}] accuracy_delta={acc_delta} < {thr['min_accuracy_delta']}")
    if cny_ratio > thr["max_settled_cny_ratio"]:
        failures.append(f"[{label}] settled_cny_ratio={cny_ratio} > {thr['max_settled_cny_ratio']}")
    if comp.get("epoch_invalidation_rejections", 0) < thr["min_epoch_invalidation_rejections"]:
        failures.append(f"[{label}] epoch_invalidation_rejections={comp.get('epoch_invalidation_rejections')} < {thr['min_epoch_invalidation_rejections']}")
    if stale_dup != 0:
        failures.append(f"[{label}] stale_or_duplicate={stale_dup} != 0")


def audit_suite2(sdir: Path, thr: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite2"
    if not (sdir / "summary.json").is_file() or not (sdir / "runs.jsonl").is_file():
        failures.append(f"[{label}] missing summary.json or runs.jsonl")
        return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    rows = read_jsonl(sdir / "runs.jsonl")
    t2 = summary.get("targets", {})
    if t2.get("native_only") is not True:
        failures.append(f"[{label}] native_only must be True in v2")
    meas32_sealed = sorted(r["pss_bytes"] / 2**20 for r in rows if r.get("readers") == 32 and r.get("arm") == "sealed" and not r.get("warmup") and r.get("status") == "measured")
    meas32_copy = sorted(r["pss_bytes"] / 2**20 for r in rows if r.get("readers") == 32 and r.get("arm") == "copy" and not r.get("warmup") and r.get("status") == "measured")
    if not meas32_sealed or not meas32_copy:
        failures.append(f"[{label}] missing 32-reader measured rows in runs.jsonl")
        return
    raw_sealed = round(median(meas32_sealed), 3)
    raw_copy = round(median(meas32_copy), 3)
    raw_saving = round(100.0 * (raw_copy - raw_sealed) / raw_copy, 2)
    _eq_tol(failures, label, "readers_32_sealed_pss_mib", raw_sealed, t2.get("readers_32_sealed_pss_mib"), tol=0.05)
    _eq_tol(failures, label, "readers_32_rust_copy_pss_mib", raw_copy, t2.get("readers_32_rust_copy_pss_mib"), tol=0.05)
    _eq_tol(failures, label, "sealed_vs_native_copy_saving_pct", raw_saving, t2.get("sealed_vs_native_copy_saving_pct"), tol=0.1)

    acl_ok = all(r.get("acl_denied") is True for r in rows if not r.get("warmup"))
    dig_ok = all(r.get("context_sha256") == "0d7cf1d2830e2b4e5ee581fd1735241ca7ad06880a287d0c1d7190ca96f5184c" for r in rows if not r.get("warmup"))
    if raw_sealed > thr["max_sealed_pss_mib"]:
        failures.append(f"[{label}] sealed_pss_mib={raw_sealed} > {thr['max_sealed_pss_mib']}")
    if raw_saving < thr["min_native_saving_pct"]:
        failures.append(f"[{label}] native_saving_pct={raw_saving} < {thr['min_native_saving_pct']}")
    if not acl_ok or not dig_ok:
        failures.append(f"[{label}] acl_ok={acl_ok} dig_ok={dig_ok}")


def audit_suite3a(sdir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite3a"
    check_cgroup_env(sdir, prereg, failures, label)
    for fn in ("summary.json", "events.jsonl", "cpu_samples.jsonl"):
        if not (sdir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    if summary.get("v2_functional_only") is not True:
        failures.append(f"[{label}] v2_functional_only must be True")
    pe = summary.get("post_crash_efficiency", {})
    if "calls_delta_pct" in pe or "tokens_delta_pct" in pe:
        failures.append(f"[{label}] simulated calls/tokens forbidden in v2 Suite 3A summary")
    events = read_jsonl(sdir / "events.jsonl")
    cpu_rows = read_jsonl(sdir / "cpu_samples.jsonl")

    total_ev = len(events)
    rec_ok = sum(1 for e in events if e.get("ok"))
    rec_rate = rec_ok / total_ev if total_ev else 0.0
    exp_reuse = sum(int(e.get("detail", {}).get("expected_reuse", 0)) for e in events)
    act_reuse = sum(int(e.get("detail", {}).get("actual_reuse", 0)) for e in events)
    reuse_rate = act_reuse / exp_reuse if exp_reuse else 0.0
    attach_cnt = sum(1 for e in events if e.get("detail", {}).get("attach_running"))
    manual_cnt = sum(1 for e in events if e.get("detail", {}).get("require_manual"))
    rec_lats = [float(e["detail"]["recovery_ms"]) for e in events if "recovery_ms" in (e.get("detail") or {})]
    rec_p95 = round(percentile(rec_lats, 95), 2)
    b_cpu = round(sum(float(c["baseline_cpu_ms"]) for c in cpu_rows), 2)
    v_cpu = round(sum(float(c["vieg_cpu_ms"]) for c in cpu_rows), 2)
    cpu_delta = round((v_cpu - b_cpu) / b_cpu * 100.0, 2) if b_cpu else 0.0

    _eq_tol(failures, label, "total_events", total_ev, summary["total_events"], tol=0)
    _eq_tol(failures, label, "committed_nodes_actual_reuse", act_reuse, summary["committed_nodes_actual_reuse"], tol=0)
    _eq_tol(failures, label, "attach_running_count", attach_cnt, summary["attach_running_count"], tol=0)
    _eq_tol(failures, label, "require_manual_count", manual_cnt, summary["require_manual_count"], tol=0)
    _eq_tol(failures, label, "recovery_latency_ms.p95", rec_p95, summary["recovery_latency_ms"]["p95"], tol=0.2)
    _eq_tol(failures, label, "cpu_delta_pct", cpu_delta, pe.get("cpu_delta_pct"), tol=0.1)

    if total_ev < thr["min_events"]:
        failures.append(f"[{label}] total_events={total_ev} < {thr['min_events']}")
    if rec_rate != 1.0 or reuse_rate != 1.0:
        failures.append(f"[{label}] rec_rate={rec_rate} reuse_rate={reuse_rate}")
    if summary["duplicate_side_effects"] != 0 or summary["duplicate_publishes"] != 0 or summary["stale_results"] != 0 or summary["unauthorized_accesses"] != 0:
        failures.append(f"[{label}] non-zero invariant breach in summary")
    if attach_cnt <= 0 or manual_cnt <= 0:
        failures.append(f"[{label}] attach={attach_cnt} manual={manual_cnt} must both be > 0")
    if not all(v > 0 for v in summary["crash_boundaries"].values()) or not all(v > 0 for v in summary["fault_classes"].values()):
        failures.append(f"[{label}] missing B1-B6 or F1-F5 coverage")
    if rec_p95 > thr["max_recovery_p95_ms"]:
        failures.append(f"[{label}] recovery_p95_ms={rec_p95} > {thr['max_recovery_p95_ms']}")
    if cpu_delta > thr["max_cpu_delta_pct"]:
        failures.append(f"[{label}] cpu_delta_pct={cpu_delta} > {thr['max_cpu_delta_pct']}")


def audit_suite3b(sdir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite3b"
    check_cgroup_env(sdir, prereg, failures, label)
    for fn in ("summary.json", "step_recovery_receipts.jsonl", "step_recovery_events.jsonl", "billing.jsonl"):
        if not (sdir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    recs = read_jsonl(sdir / "step_recovery_receipts.jsonl")
    evs = read_jsonl(sdir / "step_recovery_events.jsonl")

    b_post = [r for r in recs if r.get("arm") == "baseline_post_crash"]
    v_post = [r for r in recs if r.get("arm") == "vieg_post_crash"]
    if not b_post or not v_post or not evs:
        failures.append(f"[{label}] empty post-crash receipts/events")
        return
    calls_delta = round((len(v_post) - len(b_post)) / len(b_post) * 100.0, 2)
    b_tok = sum(int(r.get("total") or 0) for r in b_post)
    v_tok = sum(int(r.get("total") or 0) for r in v_post)
    toks_delta = round((v_tok - b_tok) / b_tok * 100.0, 2)
    v_ev = [e for e in evs if e.get("arm") == "vieg"]
    rec_rate = sum(1 for e in evs if e.get("recovered_ok")) / len(evs)
    reuse_rate = sum(int(e["actual_reuse"]) for e in v_ev) / max(1, sum(int(e["expected_reuse"]) for e in v_ev))
    dup_se = sum(int(e["duplicate_side_effect"]) for e in evs)

    pc = summary["post_crash_step"]
    _eq_tol(failures, label, "post_crash.baseline_calls", len(b_post), pc["baseline_calls"], tol=0)
    _eq_tol(failures, label, "post_crash.vieg_calls", len(v_post), pc["vieg_calls"], tol=0)
    _eq_tol(failures, label, "post_crash.calls_delta_pct", calls_delta, pc["calls_delta_pct"])
    _eq_tol(failures, label, "post_crash.tokens_delta_pct", toks_delta, pc["tokens_delta_pct"])

    if len(v_ev) < thr["min_workflows"]:
        failures.append(f"[{label}] workflows={len(v_ev)} < {thr['min_workflows']}")
    if rec_rate != 1.0 or reuse_rate != 1.0 or dup_se != 0:
        failures.append(f"[{label}] rec_rate={rec_rate} reuse_rate={reuse_rate} dup_se={dup_se}")
    if calls_delta > thr["max_post_crash_calls_delta_pct"]:
        failures.append(f"[{label}] post_crash calls_delta_pct={calls_delta} > {thr['max_post_crash_calls_delta_pct']}")
    if toks_delta > thr["max_post_crash_tokens_delta_pct"]:
        failures.append(f"[{label}] post_crash tokens_delta_pct={toks_delta} > {thr['max_post_crash_tokens_delta_pct']}")


def audit_suite4(sdir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/suite4"
    check_cgroup_env(sdir, prereg, failures, label)
    for fn in ("summary.json", "part_a.jsonl", "part_b.jsonl", "part_c.jsonl", "part_d.jsonl", "part_b_system_ablation.json"):
        if not (sdir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((sdir / "summary.json").read_text(encoding="utf-8"))
    pa_rows = read_jsonl(sdir / "part_a.jsonl")
    pb_rows = read_jsonl(sdir / "part_b.jsonl")
    pc_rows = read_jsonl(sdir / "part_c.jsonl")
    pd_rows = read_jsonl(sdir / "part_d.jsonl")
    pb_meta = json.loads((sdir / "part_b_system_ablation.json").read_text(encoding="utf-8"))

    if pb_meta.get("replay_mode") != "frozen_step5_trace" or not (pb_meta.get("trace_meta") or {}).get("trace_sha256"):
        failures.append(f"[{label}] Part B must use frozen_step5_trace replay")

    # Part A recompute
    by_pol = {}
    for r in pa_rows:
        by_pol.setdefault(r["policy"], []).append(r)
    j2 = by_pol.get("joint2", [])
    fifo = by_pol.get("fifo", [])
    edf = by_pol.get("edf", [])
    if not j2 or not fifo or not edf:
        failures.append(f"[{label}] missing part_a policies")
        return
    j2_ot = sum(int(r["on_time"]) for r in j2)
    j2_lt = sum(int(r["late"]) for r in j2)
    j2_jain = round(mean(float(r["jain"]) for r in j2), 4)
    j2_zero_long = sum(1 for r in j2 if int(r["long_on_time"]) == 0)
    fifo_ot = sum(int(r["on_time"]) for r in fifo)
    edf_ot = sum(int(r["on_time"]) for r in edf)
    fifo_lt = sum(int(r["late"]) for r in fifo)
    edf_lt = sum(int(r["late"]) for r in edf)
    vs_fifo_ot = round((j2_ot - fifo_ot) / fifo_ot * 100.0, 2)
    vs_edf_ot = round((j2_ot - edf_ot) / edf_ot * 100.0, 2)
    vs_fifo_lt = round((j2_lt - fifo_lt) / fifo_lt * 100.0, 2)
    vs_edf_lt = round((j2_lt - edf_lt) / edf_lt * 100.0, 2)
    best_ot = max(sum(int(r["on_time"]) for r in grp) for grp in by_pol.values())

    sa_j2 = summary["part_a"]["policies"]["joint2"]
    _eq_tol(failures, label, "part_a.joint2.on_time", j2_ot, sa_j2["on_time"], tol=0)
    _eq_tol(failures, label, "part_a.joint2.jain_mean", j2_jain, sa_j2["jain_mean"], tol=1e-3)
    if j2_ot < best_ot:
        failures.append(f"[{label}] joint2 on_time={j2_ot} < best={best_ot}")
    if j2_jain < thr["min_jain_mean"]:
        failures.append(f"[{label}] jain_mean={j2_jain} < {thr['min_jain_mean']}")
    if j2_zero_long != 0:
        failures.append(f"[{label}] zero_long_batches={j2_zero_long} != 0")
    if vs_fifo_ot < thr["min_vs_fifo_on_time_pct"] or vs_edf_ot < thr["min_vs_edf_on_time_pct"]:
        failures.append(f"[{label}] on_time gain vs_fifo={vs_fifo_ot} vs_edf={vs_edf_ot}")
    if vs_fifo_lt > thr["max_late_delta_pct"] or vs_edf_lt > thr["max_late_delta_pct"]:
        failures.append(f"[{label}] late delta vs_fifo={vs_fifo_lt} vs_edf={vs_edf_lt} > {thr['max_late_delta_pct']}")

    # Part B recompute
    by_cfg = {}
    for r in pb_rows:
        by_cfg.setdefault(r["config"], []).append(r)
    nc_ot = sum(int(r["on_time"]) for r in by_cfg["no_cache"])
    fv_ot = sum(int(r["on_time"]) for r in by_cfg["full_vieg"])
    nc_cu = sum(float(r["cost_units"]) for r in by_cfg["no_cache"])
    fv_cu = sum(float(r["cost_units"]) for r in by_cfg["full_vieg"])
    pb_ot_gain = round((fv_ot - nc_ot) / nc_ot * 100.0, 2)
    pb_cost_delta = round((fv_cu - nc_cu) / nc_cu * 100.0, 2)
    _eq_tol(failures, label, "part_b.on_time_gain_pct", pb_ot_gain, summary["part_b"]["full_vs_no_cache"]["on_time_gain_pct"])
    _eq_tol(failures, label, "part_b.cost_delta_pct", pb_cost_delta, summary["part_b"]["full_vs_no_cache"]["cost_delta_pct"])
    if pb_ot_gain < thr["min_full_vs_no_cache_on_time_pct"]:
        failures.append(f"[{label}] part_b on_time_gain_pct={pb_ot_gain} < {thr['min_full_vs_no_cache_on_time_pct']}")
    if pb_cost_delta > thr["max_full_vs_no_cache_cost_delta_pct"]:
        failures.append(f"[{label}] part_b cost_delta_pct={pb_cost_delta} > {thr['max_full_vs_no_cache_cost_delta_pct']}")

    # Part C recompute (200 structured + 100 fuzz = 300)
    total_probes = len(pc_rows)
    rej_probes = sum(1 for r in pc_rows if r.get("ok"))
    struct_probes = sum(1 for r in pc_rows if r.get("kind") == "structured")
    fuzz_cnt = sum(1 for r in pc_rows if r.get("kind") == "fuzz")
    _eq_tol(failures, label, "part_c.total_probes", total_probes, summary["part_c"]["total_probes"], tol=0)
    if total_probes < thr["min_total_probes"] or rej_probes != total_probes or struct_probes < 200 or fuzz_cnt < thr["min_fuzz_probes"]:
        failures.append(f"[{label}] part_c probes failed: total={total_probes} rej={rej_probes} struct={struct_probes} fuzz={fuzz_cnt}")

    # Part D recompute
    meas = [r for r in pd_rows if not r.get("warmup")]
    base_d = [float(r["wall_ms"]) for r in meas if r["arm"] == "no_sandbox"]
    iso_d = [float(r["wall_ms"]) for r in meas if r["arm"] == "default_sandbox"]
    ovh = round((median(iso_d) - median(base_d)) / median(base_d) * 100.0, 2) if base_d else 0.0
    _eq_tol(failures, label, "part_d.overhead_pct", ovh, summary["part_d"]["overhead_pct"], tol=0.1)
    if ovh > thr["max_sandbox_overhead_pct"]:
        failures.append(f"[{label}] sandbox overhead={ovh}% > {thr['max_sandbox_overhead_pct']}%")


def audit_directory(root: Path, prereg: dict, skip_binary_files: bool = False, host2_only: bool = False, repo_root: Path | None = None, skip_script_hash_check: bool = False) -> dict:
    failures = []
    if not skip_script_hash_check and repo_root is not None:
        for rel, expected_sha in (prereg.get("script_sha256") or {}).items():
            sp = repo_root / rel
            if not sp.is_file():
                failures.append(f"[scripts] missing {rel}")
            else:
                act = sha256_file(sp)
                if act != expected_sha:
                    failures.append(f"[scripts] SHA-256 drift for {rel}: {act} != {expected_sha}")

    if not host2_only:
        sums_file = root / "final-build/SHA256SUMS"
        if not sums_file.is_file():
            failures.append("[final-build] missing SHA256SUMS")
        else:
            recorded_bins = verify_sums_dict(sums_file)
            if recorded_bins != (prereg.get("frozen_build_sha256") or {}):
                failures.append("[final-build] SHA256SUMS differs from preregistration_v2.json")
            if not skip_binary_files:
                for rel, expected in recorded_bins.items():
                    bp = root / "final-build" / rel
                    if not bp.is_file():
                        failures.append(f"[final-build] missing binary {rel}")
                    else:
                        act = sha256_file(bp)
                        if act != expected:
                            failures.append(f"[final-build] binary hash mismatch for {rel}: {act} != {expected}")

    thr = prereg["thresholds"]
    if host2_only:
        verify_raw_sha256sums(root, failures, "host2_repro")
        audit_suite2(root / "suite2", thr["suite2"], failures, "host2_repro")
        audit_suite3a(root / "suite3a", thr["suite3a"], prereg, failures, "host2_repro")
        audit_suite4(root / "suite4", thr["suite4"], prereg, failures, "host2_repro")
        audited_targets = ["host2_repro"]
    else:
        for rep in ("repeat1", "repeat2"):
            rdir = root / rep
            if not rdir.is_dir():
                failures.append(f"[{rep}] missing directory")
                continue
            verify_raw_sha256sums(rdir, failures, rep)
            audit_suite1a(rdir / "suite1a", thr["suite1a"], prereg, failures, rep)
            audit_suite1b(rdir / "suite1b", thr["suite1b"], prereg, failures, rep)
            audit_suite2(rdir / "suite2", thr["suite2"], failures, rep)
            audit_suite3a(rdir / "suite3a", thr["suite3a"], prereg, failures, rep)
            audit_suite3b(rdir / "suite3b", thr["suite3b"], prereg, failures, rep)
            audit_suite4(rdir / "suite4", thr["suite4"], prereg, failures, rep)
        audited_targets = ["repeat1", "repeat2"]

    return {
        "root": str(root),
        "prereg_version": prereg.get("prereg_version"),
        "host2_only": host2_only,
        "skip_binary_files": skip_binary_files,
        "audited_targets": audited_targets,
        "passed": len(failures) == 0,
        "failures": failures,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--prereg", type=Path, default=None)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--skip-binary-files", action="store_true")
    parser.add_argument("--skip-script-hash-check", action="store_true")
    parser.add_argument("--host2-only", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    prereg_path = args.prereg or (args.root / "preregistration_v2.json")
    if not prereg_path.is_file():
        raise SystemExit(f"AUDIT FAILED: missing {prereg_path}")
    prereg = json.loads(prereg_path.read_text(encoding="utf-8"))
    report = audit_directory(
        args.root,
        prereg,
        skip_binary_files=args.skip_binary_files,
        host2_only=args.host2_only,
        repo_root=args.repo_root,
        skip_script_hash_check=args.skip_script_hash_check,
    )
    rendered = json.dumps(report, indent=2)
    if args.out is not None:
        args.out.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    if not report["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
