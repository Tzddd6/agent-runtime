"""Audit-proof V4 Classical Architecture Comparison evidence verifier.

Independently recomputes every metric in `fixed_batch.json`, `exp1_summary.json`,
and `exp2_summary.json` directly from raw JSONL logs, verifies billing math,
LLM gate receipts, CPUQuota=200%/MemoryMax=1G cgroup envelope, frozen script &
dependency lock hashes, binary SHA256SUMS, and RAW_SHA256SUMS.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

from verify_v2_evidence import (  # noqa: E402
    _eq_tol,
    check_cgroup_env,
    read_jsonl,
    sha256_file,
    verify_raw_sha256sums,
    verify_sums_dict,
)


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(len(s) * 0.95) - 1))
    return round(float(s[idx]), 2)


def verify_frozen_hashes(prereg: dict, repo_root: Path, failures: list[str]) -> None:
    frozen = prereg.get("frozen_hashes") or {}
    if not frozen:
        failures.append("[prereg] frozen_hashes missing or empty")
        return
    for rel, expected in frozen.items():
        p = repo_root / rel
        if not p.is_file():
            failures.append(f"[prereg] frozen file missing: {rel}")
            continue
        actual = sha256_file(p)
        if actual != expected:
            failures.append(f"[prereg] frozen hash mismatch for {rel}: {actual} != {expected}")


def verify_build_hashes(
    prereg: dict,
    repo_root: Path,
    build_dir: Path | None,
    skip_binary_files: bool,
    failures: list[str],
) -> None:
    expected_sums_hash = prereg.get("build_sha256sums_hash")
    local_sums = repo_root / "docs/data/v4_arch_comparison/v4-arch-build/SHA256SUMS"
    if not local_sums.is_file():
        failures.append("[build] missing docs/data/v4_arch_comparison/v4-arch-build/SHA256SUMS")
    elif expected_sums_hash:
        actual = sha256_file(local_sums)
        if actual != expected_sums_hash:
            failures.append(f"[build] local SHA256SUMS hash mismatch: {actual} != {expected_sums_hash}")

    if skip_binary_files:
        return

    bdir = build_dir
    if bdir is None:
        failures.append("[build] --build-dir required unless --skip-binary-files is set")
        return
    sums_path = bdir / "SHA256SUMS"
    if not sums_path.is_file():
        failures.append(f"[build] missing {sums_path}")
        return
    if expected_sums_hash:
        actual = sha256_file(sums_path)
        if actual != expected_sums_hash:
            failures.append(f"[build] build-dir SHA256SUMS hash mismatch: {actual} != {expected_sums_hash}")
    for name, expected in verify_sums_dict(sums_path).items():
        target = bdir / name
        if not target.is_file():
            failures.append(f"[build] missing binary {target}")
            continue
        actual = sha256_file(target)
        if actual != expected:
            failures.append(f"[build] binary hash mismatch for {name}: {actual} != {expected}")


def audit_fixed_batch(run_dir: Path, failures: list[str], report: dict) -> None:
    label = "fixed_batch"
    sum_path = run_dir / "fixed_batch.json"
    raw_path = run_dir / "fixed_batch_decisions.jsonl"
    if not sum_path.is_file() or not raw_path.is_file():
        failures.append(f"[{label}] missing fixed_batch.json or fixed_batch_decisions.jsonl")
        return
    summary = json.loads(sum_path.read_text(encoding="utf-8"))
    rows = read_jsonl(raw_path)

    for pol in ("joint2", "fifo"):
        if pol not in summary:
            failures.append(f"[{label}] missing policy {pol}")
            continue
        prows = [r for r in rows if r.get("policy") == pol]
        raw_admitted = sum(1 for r in prows if r.get("status") in ("admitted", "queued_then_admitted"))
        raw_on_time = sum(1 for r in prows if r.get("outcome") == "on_time")
        raw_late = sum(1 for r in prows if r.get("outcome") == "late")
        raw_failed = sum(1 for r in prows if r.get("outcome") == "failed")
        raw_rej_b = sum(1 for r in prows if r.get("status") == "rejected_budget")
        raw_rej_d = sum(1 for r in prows if r.get("status") == "rejected_deadline")

        pol_s = summary[pol]
        _eq_tol(failures, label, f"{pol}.admitted_count", raw_admitted, pol_s.get("admitted_count"))
        _eq_tol(failures, label, f"{pol}.on_time_count", raw_on_time, pol_s.get("on_time_count"))
        _eq_tol(failures, label, f"{pol}.late_count", raw_late, pol_s.get("late_count"))
        _eq_tol(failures, label, f"{pol}.failed_count", raw_failed, pol_s.get("failed_count"))
        _eq_tol(failures, label, f"{pol}.rejected_budget_count", raw_rej_b, pol_s.get("rejected_budget_count"))
        _eq_tol(failures, label, f"{pol}.rejected_deadline_count", raw_rej_d, pol_s.get("rejected_deadline_count"))

        if raw_failed != 0:
            failures.append(f"[{label}] {pol} expected failed_count == 0, got {raw_failed}")

    if "joint2" in summary and "fifo" in summary:
        j_on = int(summary["joint2"].get("on_time_count", 0))
        f_on = int(summary["fifo"].get("on_time_count", 0))
        if j_on < f_on:
            failures.append(f"[{label}] expected joint2.on_time_count ({j_on}) >= fifo.on_time_count ({f_on})")

    report["fixed_batch"] = summary


def audit_exp1(run_dir: Path, prereg: dict, failures: list[str], report: dict) -> None:
    label = "exp1"
    edir = run_dir / "exp1_crash_recovery"
    for fn in ("exp1_summary.json", "exp1_events.jsonl", "exp1_receipts.jsonl"):
        if not (edir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((edir / "exp1_summary.json").read_text(encoding="utf-8"))
    events = read_jsonl(edir / "exp1_events.jsonl")
    receipts = read_jsonl(edir / "exp1_receipts.jsonl")
    expected_model = (prereg.get("llm") or {}).get("model", "deepseek-flash")

    if not receipts:
        failures.append(f"[{label}] empty exp1_receipts.jsonl")
    for idx, rec in enumerate(receipts):
        if rec.get("http") != 200:
            failures.append(f"[{label}] receipt[{idx}] http={rec.get('http')} != 200")
        if rec.get("model_match") is not True or rec.get("res_model") != expected_model:
            failures.append(f"[{label}] receipt[{idx}] model mismatch: {rec.get('res_model')} != {expected_model}")

    reps = int(summary.get("reps", 0))
    if reps < 1:
        failures.append(f"[{label}] invalid reps={reps}")

    systems = summary.get("systems") or {}
    for sys_name in ("langgraph_stock", "langgraph_hardened", "vieg"):
        if sys_name not in systems:
            failures.append(f"[{label}] missing system {sys_name}")
            continue
        sevs = [e for e in events if e.get("system") == sys_name]
        by_cp = systems[sys_name]
        raw_cps = sorted({e.get("crash_point") for e in sevs})
        if sorted(by_cp.keys()) != raw_cps:
            failures.append(f"[{label}] {sys_name} crash points mismatch summary={sorted(by_cp.keys())} raw={raw_cps}")
        for cp in raw_cps:
            cevs = [e for e in sevs if e.get("crash_point") == cp]
            s_cp = by_cp.get(cp) or {}
            raw_trials = len(cevs)
            raw_ok = sum(1 for e in cevs if e.get("recovered_ok"))
            raw_dup = sum(int(e.get("duplicate_publishes", 0)) for e in cevs)
            raw_stale = sum(int(e.get("stale_results", 0)) for e in cevs)
            raw_manual = sum(1 for e in cevs if e.get("manual_required"))
            raw_p95 = _p95([float(e["recovery_ms"]) for e in cevs if "recovery_ms" in e])
            _eq_tol(failures, label, f"{sys_name}.{cp}.trials", raw_trials, s_cp.get("trials"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.recovered_ok", raw_ok, s_cp.get("recovered_ok"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.duplicate_publishes", raw_dup, s_cp.get("duplicate_publishes"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.stale_results", raw_stale, s_cp.get("stale_results"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.manual_required", raw_manual, s_cp.get("manual_required"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.p95_recovery_ms", raw_p95, s_cp.get("p95_recovery_ms"), tol=0.1)

    # Pre-registered correctness assertions for Experiment 1
    def _evs(s: str, cp: str) -> list[dict]:
        return [e for e in events if e.get("system") == s and e.get("crash_point") == cp]

    vieg_c1a = _evs("vieg", "C1_attach_running")
    if len(vieg_c1a) != reps or sum(1 for e in vieg_c1a if e.get("recovered_ok")) != reps:
        failures.append(f"[{label}] vieg C1_attach_running failed recovery: {vieg_c1a}")
    vieg_c1u = _evs("vieg", "C1_uncertain")
    if len(vieg_c1u) != reps or sum(1 for e in vieg_c1u if e.get("manual_required")) != reps:
        failures.append(f"[{label}] vieg C1_uncertain expected manual_required={reps}: {vieg_c1u}")
    vieg_c2 = _evs("vieg", "C2")
    if (
        len(vieg_c2) != reps
        or sum(1 for e in vieg_c2 if e.get("recovered_ok")) != reps
        or any(int(e.get("duplicate_publishes", 0)) != 0 or int(e.get("external_publish_count", 0)) != 1 for e in vieg_c2)
    ):
        failures.append(f"[{label}] vieg C2 failed 1-publish / 0-duplicate requirement: {vieg_c2}")
    vieg_c3 = _evs("vieg", "C3")
    if len(vieg_c3) != reps or sum(1 for e in vieg_c3 if e.get("recovered_ok")) != reps or any(int(e.get("duplicate_publishes", 0)) != 0 for e in vieg_c3):
        failures.append(f"[{label}] vieg C3 failed recovery/duplicate requirement: {vieg_c3}")
    vieg_c4 = _evs("vieg", "C4_epoch")
    if (
        len(vieg_c4) != reps
        or sum(1 for e in vieg_c4 if e.get("recovered_ok")) != reps
        or any(int(e.get("stale_rejections", 0)) <= 0 or int(e.get("stale_results", 0)) != 0 for e in vieg_c4)
    ):
        failures.append(f"[{label}] vieg C4_epoch failed stale_rejections > 0 & stale_results == 0: {vieg_c4}")

    stock_c2 = _evs("langgraph_stock", "C2")
    if len(stock_c2) != reps or sum(1 for e in stock_c2 if e.get("recovered_ok")) != reps:
        failures.append(f"[{label}] langgraph_stock C2 recovered_ok != {reps}: {stock_c2}")
    hard_c2 = _evs("langgraph_hardened", "C2")
    if len(hard_c2) != reps or sum(1 for e in hard_c2 if e.get("recovered_ok")) != reps or any(int(e.get("duplicate_publishes", 0)) != 0 for e in hard_c2):
        failures.append(f"[{label}] langgraph_hardened C2 failed 0-duplicate requirement: {hard_c2}")

    report["exp1"] = {
        "reps": reps,
        "receipts_count": len(receipts),
        "systems": systems,
    }


def audit_exp2(run_dir: Path, prereg: dict, failures: list[str], report: dict) -> None:
    label = "exp2"
    edir = run_dir / "exp2_e2e_order_service"
    for fn in (
        "exp2_summary.json",
        "exp2_stages.jsonl",
        "exp2_receipts.jsonl",
        "exp2_billing.jsonl",
        "exp2_probes.json",
        "code_overhead.json",
    ):
        if not (edir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return
    summary = json.loads((edir / "exp2_summary.json").read_text(encoding="utf-8"))
    stages = read_jsonl(edir / "exp2_stages.jsonl")
    receipts = read_jsonl(edir / "exp2_receipts.jsonl")
    billing = read_jsonl(edir / "exp2_billing.jsonl")
    probes = json.loads((edir / "exp2_probes.json").read_text(encoding="utf-8"))
    expected_model = (prereg.get("llm") or {}).get("model", "deepseek-flash")

    if not receipts:
        failures.append(f"[{label}] empty exp2_receipts.jsonl")
    for idx, rec in enumerate(receipts):
        if rec.get("http") != 200:
            failures.append(f"[{label}] receipt[{idx}] http={rec.get('http')} != 200")
        if rec.get("model_match") is not True or rec.get("res_model") != expected_model:
            failures.append(f"[{label}] receipt[{idx}] model mismatch: {rec.get('res_model')} != {expected_model}")

    reps = int(summary.get("reps", 0))
    expected_stages = 3 * reps
    bill_map = {b.get("system"): b for b in billing}
    systems = summary.get("systems") or {}
    for sys_name in ("langgraph_stock", "langgraph_hardened", "vieg"):
        if sys_name not in systems or sys_name not in bill_map or sys_name not in probes:
            failures.append(f"[{label}] missing records for {sys_name}")
            continue
        sts = [s for s in stages if s.get("system") == sys_name]
        recs = [r for r in receipts if r.get("arm") == f"exp2_{sys_name}"]
        b = bill_map[sys_name]
        raw_settled = round(max(0.0, float(b["end_cny"]) - float(b["start_cny"])), 6)
        _eq_tol(failures, label, f"{sys_name}.billing.settled_cny", raw_settled, b.get("settled_cny"), tol=1e-5)

        s_rep = systems[sys_name]
        raw_tests_ok = sum(1 for s in sts if s.get("tests_passed"))
        raw_zip_ok = sum(1 for s in sts if s.get("zip_retest_passed"))
        raw_prompt = sum(int(r.get("prompt") or 0) for r in recs)
        raw_total = sum(int(r.get("total") or 0) for r in recs)
        raw_p95 = _p95([float(s.get("wall_ms", 0.0)) for s in sts])
        raw_dyn = sum(int(s.get("dynamic_spawn_count", 0)) for s in sts)
        raw_vec = sum(int(s.get("vec_hits", 0)) for s in sts)
        raw_stale = sum(int(s.get("stale_rejections", 0)) for s in sts)
        raw_viol = int(probes[sys_name].get("isolation_violations", -1))

        _eq_tol(failures, label, f"{sys_name}.stages_total", len(sts), s_rep.get("stages_total"))
        _eq_tol(failures, label, f"{sys_name}.tests_passed_count", raw_tests_ok, s_rep.get("tests_passed_count"))
        _eq_tol(failures, label, f"{sys_name}.zip_retest_passed_count", raw_zip_ok, s_rep.get("zip_retest_passed_count"))
        _eq_tol(failures, label, f"{sys_name}.calls", len(recs), s_rep.get("calls"))
        _eq_tol(failures, label, f"{sys_name}.prompt_tokens", raw_prompt, s_rep.get("prompt_tokens"))
        _eq_tol(failures, label, f"{sys_name}.total_tokens", raw_total, s_rep.get("total_tokens"))
        _eq_tol(failures, label, f"{sys_name}.settled_cny", b.get("settled_cny"), s_rep.get("settled_cny"), tol=1e-5)
        _eq_tol(failures, label, f"{sys_name}.p95_stage_ms", raw_p95, s_rep.get("p95_stage_ms"), tol=0.1)
        _eq_tol(failures, label, f"{sys_name}.dynamic_spawns_total", raw_dyn, s_rep.get("dynamic_spawns_total"))
        _eq_tol(failures, label, f"{sys_name}.vec_hits_total", raw_vec, s_rep.get("vec_hits_total"))
        _eq_tol(failures, label, f"{sys_name}.stale_rejections_total", raw_stale, s_rep.get("stale_rejections_total"))
        _eq_tol(failures, label, f"{sys_name}.isolation_violations", raw_viol, s_rep.get("isolation_violations"))

        if len(sts) != expected_stages or raw_tests_ok != expected_stages or raw_zip_ok != expected_stages:
            failures.append(
                f"[{label}] {sys_name} expected {expected_stages}/{expected_stages} stage tests & ZIP retests, "
                f"got total={len(sts)}, tests={raw_tests_ok}, zip={raw_zip_ok}"
            )
        if sys_name in ("langgraph_hardened", "vieg") and raw_viol != 0:
            failures.append(f"[{label}] {sys_name} expected isolation_violations == 0, got {raw_viol}")

    if int((systems.get("vieg") or {}).get("stale_rejections_total", 0)) <= 0:
        failures.append(f"[{label}] vieg expected stale_rejections_total > 0 on stage 3 after revoke-epoch")

    report["exp2"] = {
        "reps": reps,
        "receipts_count": len(receipts),
        "systems": systems,
        "probes": probes,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument(
        "--prereg",
        type=Path,
        default=REPO_ROOT / "docs/data/v4_arch_comparison/preregistration_v4_arch.json",
    )
    parser.add_argument("--build-dir", type=Path, default=None)
    parser.add_argument("--skip-binary-files", action="store_true")
    parser.add_argument("--allow-mock-env", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    prereg = json.loads(args.prereg.read_text(encoding="utf-8"))
    failures: list[str] = []
    report: dict = {
        "run_dir": str(args.run_dir),
        "prereg_version": prereg.get("version"),
        "prereg_tag": prereg.get("tag"),
    }

    verify_frozen_hashes(prereg, REPO_ROOT, failures)
    verify_build_hashes(prereg, REPO_ROOT, args.build_dir, args.skip_binary_files, failures)
    verify_raw_sha256sums(args.run_dir, failures, "v4_arch")
    if not args.allow_mock_env:
        check_cgroup_env(args.run_dir, prereg, failures, "v4_arch")

    audit_fixed_batch(args.run_dir, failures, report)
    audit_exp1(args.run_dir, prereg, failures, report)
    audit_exp2(args.run_dir, prereg, failures, report)

    report["passed"] = len(failures) == 0
    report["failures"] = failures

    rendered = json.dumps(report, indent=2)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
