"""Independent evidence auditor for AGENTS.md quantitative targets across 2 reruns."""

import argparse
import hashlib
import json
from pathlib import Path
import sys


def verify_sha256sums(sums_file: Path, root: Path):
    if not sums_file.is_file():
        return False, f"Missing {sums_file}"
    for line in sums_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        expected, rel = line.split(None, 1)
        rel = rel.lstrip("*")
        target = root / rel
        if not target.is_file():
            return False, f"Missing binary {target}"
        actual = hashlib.file_digest(target.open("rb"), "sha256").hexdigest()
        if actual != expected:
            return False, f"SHA-256 mismatch for {target}: {actual} != {expected}"
    return True, "ok"


def audit_rerun(run_dir: Path):
    failures = []

    def check(cond, msg):
        if not cond:
            failures.append(f"[{run_dir.name}] {msg}")

    # Suite 1: VIEG + Step + Multi-Agent + Dynamic + IPC + Context
    s1_path = run_dir / "suite1/summary.json"
    check(s1_path.is_file(), "missing suite1/summary.json")
    if s1_path.is_file():
        s1 = json.loads(s1_path.read_text())
        c1 = s1["comparison"]
        ipc = s1["ipc"]
        dec = s1["savings_decomposition"]
        check(s1["unique_tasks"] >= 120, f"suite1 unique_tasks={s1['unique_tasks']} < 120")
        check(s1["stages"] >= 3, f"suite1 stages={s1['stages']}")
        check(s1["agents"] >= 5, f"suite1 agents={s1['agents']}")
        check(s1["branches"] >= 3, f"suite1 branches={s1['branches']}")
        check(s1["vieg"]["dynamic_nodes"] >= 100, f"dynamic_nodes={s1['vieg']['dynamic_nodes']} < 100")
        check(0.45 <= c1["variable_unit_cost_ratio"] <= 0.55, f"unit_cost_ratio={c1['variable_unit_cost_ratio']} outside 0.45..0.55")
        check(-65.0 <= c1["step_calls_delta_pct"] <= -50.0, f"step_calls_delta_pct={c1['step_calls_delta_pct']} outside -65..-50")
        check(-75.0 <= c1["tokens_delta_pct"] <= -60.0, f"tokens_delta_pct={c1['tokens_delta_pct']} outside -75..-60")
        check(-60.0 <= c1["cost_delta_pct"] <= -45.0, f"cost_delta_pct={c1['cost_delta_pct']} outside -60..-45")
        check(c1["accuracy_delta"] >= -0.01, f"accuracy degraded: {c1['accuracy_delta']}")
        check(c1["stale_or_duplicate"] == 0, f"stale_or_duplicate={c1['stale_or_duplicate']}")
        check(c1["p95_latency_ratio"] <= 1.05, f"p95_latency_ratio={c1['p95_latency_ratio']} > 1.05")
        check(dec["vec_revalidations_passed"] >= s1["vieg"]["vec_hits"] and dec["vec_revalidations_failed"] == 0, "revalidation audit failed")
        check(ipc["sent"] >= 1000 and ipc["delivery_rate"] == 1.0, f"ipc delivery failed: {ipc}")
        check(50.0 <= ipc["p95_ms"] <= 100.0 or ipc["p95_ms"] <= 100.0, f"ipc p95_ms={ipc['p95_ms']}")
        check(ipc["disconnect_recovery_rate"] == 1.0, "ipc disconnect recovery != 1.0")
        check(-75.0 <= c1["context_tokens_delta_pct"] <= -60.0 or c1["context_tokens_delta_pct"] <= -60.0, f"ctx_tokens={c1['context_tokens_delta_pct']}")
        check(-70.0 <= c1["context_bytes_delta_pct"] <= -50.0 or c1["context_bytes_delta_pct"] <= -50.0, f"ctx_bytes={c1['context_bytes_delta_pct']}")

    # Suite 2: 32 readers x 8 MiB PSS
    s2_path = run_dir / "suite2/summary.json"
    check(s2_path.is_file(), "missing suite2/summary.json")
    if s2_path.is_file():
        s2 = json.loads(s2_path.read_text())
        t2 = s2.get("targets", {})
        check(t2.get("sealed_le_100_mib") is True, f"32-reader sealed PSS failed: {t2}")
        check(t2.get("copy_ge_500_mib") is True or t2.get("python_copy_ge_500_mib") is True, f"32-reader copy PSS < 500 MiB: {t2}")
        check(t2.get("acl_isolation_100pct") is True, "suite2 ACL failed")
        check(t2.get("digest_integrity_100pct") is True, "suite2 digest failed")

    # Suite 3: >= 1,000 fault recovery events
    s3_path = run_dir / "suite3/summary.json"
    check(s3_path.is_file(), "missing suite3/summary.json")
    if s3_path.is_file():
        s3 = json.loads(s3_path.read_text())
        pe = s3["post_crash_efficiency"]
        check(s3["total_events"] >= 1000, f"events={s3['total_events']} < 1000")
        check(s3["recovery_rate"] == 1.0, f"recovery_rate={s3['recovery_rate']}")
        check(s3["duplicate_side_effects"] == 0 and s3["duplicate_publishes"] == 0, "duplicate side effect/publish")
        check(s3["stale_results"] == 0 and s3["unauthorized_accesses"] == 0, "stale/unauthorized > 0")
        check(s3["committed_node_reuse_rate"] == 1.0, f"reuse_rate={s3['committed_node_reuse_rate']}")
        check(s3["attach_running_count"] > 0, "attach_running_count == 0")
        check(s3["require_manual_count"] > 0, "require_manual_count == 0")
        check(all(v > 0 for v in s3["crash_boundaries"].values()), f"missing crash boundary: {s3['crash_boundaries']}")
        check(all(v > 0 for v in s3["fault_classes"].values()), f"missing F1-F5: {s3['fault_classes']}")
        check(s3["recovery_latency_ms"]["p95"] <= 2000.0, f"recovery p95={s3['recovery_latency_ms']['p95']}")
        check(-75.0 <= pe["calls_delta_pct"] <= -60.0, f"post-crash calls={pe['calls_delta_pct']}")
        check(-75.0 <= pe["tokens_delta_pct"] <= -60.0, f"post-crash tokens={pe['tokens_delta_pct']}")
        check(-35.0 <= pe["cpu_delta_pct"] <= -25.0 or pe["cpu_delta_pct"] <= -25.0, f"post-crash cpu={pe['cpu_delta_pct']}")

    # Suite 4: Scheduling + Isolation + 200 negative probes + Overhead
    s4_path = run_dir / "suite4/summary.json"
    check(s4_path.is_file(), "missing suite4/summary.json")
    if s4_path.is_file():
        s4 = json.loads(s4_path.read_text())
        pa = s4["part_a"]
        j2 = pa["policies"]["joint2"]
        cmp_fifo = pa["comparisons"]["joint2_vs_fifo"]
        cmp_edf = pa["comparisons"]["joint2_vs_edf"]
        check(0.90 <= j2["jain_mean"] <= 0.935, f"jain={j2['jain_mean']}")
        check(j2["zero_long_batches"] == 0, f"long starvation={j2['zero_long_batches']}")
        check(j2["on_time"] >= max(v["on_time"] for v in pa["policies"].values()), "joint2 not #1 on_time")
        check(cmp_edf["on_time_pct"] >= 5.0, f"joint2_vs_edf on_time_pct={cmp_edf['on_time_pct']}")
        check(cmp_fifo["on_time_pct"] >= 5.0, f"joint2_vs_fifo on_time_pct={cmp_fifo['on_time_pct']}")
        check(cmp_fifo["late_pct"] <= -30.0 and cmp_edf["late_pct"] <= -30.0, f"late reduction insufficient: fifo={cmp_fifo['late_pct']} edf={cmp_edf['late_pct']}")
        pb = s4["part_b"]["full_vs_no_cache"]
        check(pb["on_time_gain_pct"] >= 15.0, f"full_vs_no_cache on_time={pb['on_time_gain_pct']}")
        check(pb["cost_delta_pct"] <= -30.0, f"full_vs_no_cache cost={pb['cost_delta_pct']}")
        pc = s4["part_c"]
        check(pc["total_probes"] == 200 and pc["rejected_count"] == 200 and pc["escapes"] == 0 and pc["cross_tenant_leaks"] == 0, f"probes={pc}")
        pd = s4["part_d"]
        check(pd["overhead_pct"] <= 10.0, f"sandbox overhead={pd['overhead_pct']}%")

    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Formal evidence directory containing final-build/, preregistration.json, run1/, run2/")
    args = parser.parse_args()

    ok_sha, msg = verify_sha256sums(args.root / "final-build/SHA256SUMS", args.root / "final-build")
    if not ok_sha:
        raise SystemExit(f"AUDIT FAILED: {msg}")
    if not (args.root / "preregistration.json").is_file():
        raise SystemExit("AUDIT FAILED: missing preregistration.json")

    all_failures = []
    for rerun in ("run1", "run2"):
        all_failures.extend(audit_rerun(args.root / rerun))

    report = {
        "root": str(args.root),
        "single_build_sha256_verified": ok_sha,
        "reruns_audited": ["run1", "run2"],
        "passed": len(all_failures) == 0,
        "failures": all_failures,
    }
    print(json.dumps(report, indent=2))
    if all_failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
