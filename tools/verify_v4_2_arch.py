"""Untouched pre-registered auditor for V4.2 Classical Architecture Comparison (v4.2-arch-prereg).

Recomputes every headline metric directly from raw JSONL logs, fixes the receipt
model field (`rec['model']` + `rec['model_match']`), separates runtime crash-recovery
from stochastic LLM ZIP retest, enforces zero-prime native VEC reuse (`vec_hits_total`)
across multi-repo Stage 2 revisions, enforces `stale_rejections_total`, and checks all
frozen script hashes, dependency lock, v4.2-arch-build SHA256SUMS, RAW_SHA256SUMS,
and CPUQuota=200%/MemoryMax=1G cgroup envelopes with zero errata.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

from verify_arch_comparison import (  # noqa: E402
    _p95,
    audit_fixed_batch,
    verify_frozen_hashes,
)
from verify_v2_evidence import (  # noqa: E402
    _eq_tol,
    check_cgroup_env,
    read_jsonl,
    sha256_file,
    verify_raw_sha256sums,
    verify_sums_dict,
)


def verify_v4_2_build_hashes(
    prereg: dict,
    repo_root: Path,
    build_dir: Path | None,
    skip_binary_files: bool,
    failures: list[str],
) -> None:
    sums_rel = prereg.get(
        "build_sha256sums_rel",
        "docs/data/v4_2_arch_comparison/v4.2-arch-build/SHA256SUMS",
    )
    expected_sums_hash = prereg.get("build_sha256sums_hash")
    local_sums = repo_root / sums_rel
    if not local_sums.is_file():
        failures.append(f"[build] missing {sums_rel}")
    elif expected_sums_hash:
        actual = sha256_file(local_sums)
        if actual != expected_sums_hash:
            failures.append(f"[build] local SHA256SUMS hash mismatch: {actual} != {expected_sums_hash}")

    if skip_binary_files:
        return

    if build_dir is None:
        failures.append("[build] --build-dir required unless --skip-binary-files is set")
        return
    sums_path = build_dir / "SHA256SUMS"
    if not sums_path.is_file():
        failures.append(f"[build] missing {sums_path}")
        return
    if expected_sums_hash:
        actual = sha256_file(sums_path)
        if actual != expected_sums_hash:
            failures.append(f"[build] build-dir SHA256SUMS hash mismatch: {actual} != {expected_sums_hash}")
    for name, expected in verify_sums_dict(sums_path).items():
        target = build_dir / name
        if not target.is_file():
            failures.append(f"[build] missing binary {target}")
            continue
        actual = sha256_file(target)
        if actual != expected:
            failures.append(f"[build] binary hash mismatch for {name}: {actual} != {expected}")


def _verify_receipts(receipts: list[dict], expected_model: str, label: str, failures: list[str]) -> None:
    if not receipts:
        failures.append(f"[{label}] empty receipts log")
        return
    for idx, rec in enumerate(receipts):
        if rec.get("http") != 200:
            failures.append(f"[{label}] receipt[{idx}] http={rec.get('http')} != 200")
        if rec.get("model_match") is not True or rec.get("model") != expected_model:
            failures.append(
                f"[{label}] receipt[{idx}] model mismatch: model={rec.get('model')!r}, "
                f"model_match={rec.get('model_match')!r} (expected {expected_model!r})"
            )


def audit_exp1_v4_2(run_dir: Path, prereg: dict, failures: list[str], report: dict) -> None:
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
    _verify_receipts(receipts, expected_model, label, failures)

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
            _eq_tol(failures, label, f"{sys_name}.{cp}.trials", len(cevs), s_cp.get("trials"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.recovered_ok", sum(1 for e in cevs if e.get("recovered_ok")), s_cp.get("recovered_ok"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.runtime_recovered", sum(1 for e in cevs if e.get("runtime_recovered")), s_cp.get("runtime_recovered"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.duplicate_publishes", sum(int(e.get("duplicate_publishes", 0)) for e in cevs), s_cp.get("duplicate_publishes"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.stale_results", sum(int(e.get("stale_results", 0)) for e in cevs), s_cp.get("stale_results"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.manual_required", sum(1 for e in cevs if e.get("manual_required")), s_cp.get("manual_required"))
            _eq_tol(failures, label, f"{sys_name}.{cp}.p95_recovery_ms", _p95([float(e["recovery_ms"]) for e in cevs if "recovery_ms" in e]), s_cp.get("p95_recovery_ms"), tol=0.1)

    def _evs(s: str, cp: str) -> list[dict]:
        return [e for e in events if e.get("system") == s and e.get("crash_point") == cp]

    vieg_c1a = _evs("vieg", "C1_attach_running")
    if len(vieg_c1a) != reps or sum(1 for e in vieg_c1a if e.get("runtime_recovered")) != reps:
        failures.append(f"[{label}] vieg C1_attach_running failed runtime recovery: {vieg_c1a}")
    vieg_c1u = _evs("vieg", "C1_uncertain")
    if len(vieg_c1u) != reps or sum(1 for e in vieg_c1u if e.get("manual_required") and e.get("runtime_recovered")) != reps:
        failures.append(f"[{label}] vieg C1_uncertain failed manual_required={reps}: {vieg_c1u}")
    vieg_c2 = _evs("vieg", "C2")
    if (
        len(vieg_c2) != reps
        or sum(1 for e in vieg_c2 if e.get("runtime_recovered")) != reps
        or any(
            int(e.get("attempts", 0)) != 1
            or int(e.get("external_publish_count", 0)) != 1
            or int(e.get("duplicate_publishes", 0)) != 0
            or e.get("autonomous_takeover") is not True
            or e.get("side_effect_status") != "committed"
            for e in vieg_c2
        )
    ):
        failures.append(f"[{label}] vieg C2 runtime recovery invariant failed: {vieg_c2}")
    vieg_c3 = _evs("vieg", "C3")
    if len(vieg_c3) != reps or sum(1 for e in vieg_c3 if e.get("runtime_recovered")) != reps or any(int(e.get("duplicate_publishes", 0)) != 0 for e in vieg_c3):
        failures.append(f"[{label}] vieg C3 failed runtime recovery/duplicate check: {vieg_c3}")
    vieg_c4 = _evs("vieg", "C4_epoch")
    if (
        len(vieg_c4) != reps
        or sum(1 for e in vieg_c4 if e.get("runtime_recovered")) != reps
        or any(int(e.get("stale_rejections", 0)) <= 0 or int(e.get("stale_results", 0)) != 0 for e in vieg_c4)
    ):
        failures.append(f"[{label}] vieg C4_epoch failed stale_rejections > 0 & stale_results == 0: {vieg_c4}")

    stock_c2 = _evs("langgraph_stock", "C2")
    if len(stock_c2) != reps or sum(1 for e in stock_c2 if e.get("runtime_recovered")) != reps:
        failures.append(f"[{label}] langgraph_stock C2 runtime_recovered != {reps}: {stock_c2}")
    hard_c2 = _evs("langgraph_hardened", "C2")
    if len(hard_c2) != reps or sum(1 for e in hard_c2 if e.get("runtime_recovered")) != reps or any(int(e.get("duplicate_publishes", 0)) != 0 for e in hard_c2):
        failures.append(f"[{label}] langgraph_hardened C2 failed 0-duplicate requirement: {hard_c2}")

    report["exp1"] = {"reps": reps, "receipts_count": len(receipts), "systems": systems}


def audit_exp2_v4_2(run_dir: Path, prereg: dict, failures: list[str], report: dict) -> None:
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
    _verify_receipts(receipts, expected_model, label, failures)

    reps = int(summary.get("reps", 0))
    repos = list(summary.get("repos") or [])
    if not repos:
        failures.append(f"[{label}] missing repos list in exp2_summary.json")
        return
    expected_stages = 3 * len(repos) * reps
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

        if len(sts) != expected_stages:
            failures.append(f"[{label}] {sys_name} expected stages_total={expected_stages}, got {len(sts)}")
        if sys_name == "vieg":
            if raw_tests_ok != expected_stages or raw_zip_ok != expected_stages:
                failures.append(
                    f"[{label}] vieg expected {expected_stages}/{expected_stages} stage tests & ZIP retests, "
                    f"got tests={raw_tests_ok}, zip={raw_zip_ok}"
                )
            min_vec = 2 * len(repos) * reps
            if raw_vec < min_vec:
                failures.append(f"[{label}] vieg expected zero-prime Stage 2 vec_hits_total >= {min_vec}, got {raw_vec}")
            min_stale = 4 * len(repos) * reps
            if raw_stale < min_stale:
                failures.append(f"[{label}] vieg expected stale_rejections_total >= {min_stale}, got {raw_stale}")
        if sys_name in ("langgraph_hardened", "vieg") and raw_viol != 0:
            failures.append(f"[{label}] {sys_name} expected isolation_violations == 0, got {raw_viol}")

    report["exp2"] = {"repos": repos, "reps": reps, "receipts_count": len(receipts), "systems": systems, "probes": probes}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument(
        "--prereg",
        type=Path,
        default=REPO_ROOT / "docs/data/v4_2_arch_comparison/preregistration_v4_2_arch.json",
    )
    parser.add_argument("--build-dir", type=Path, default=None)
    parser.add_argument("--skip-binary-files", action="store_true")
    parser.add_argument("--allow-mock-env", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    prereg = json.loads(args.prereg.read_text(encoding="utf-8"))
    failures: list[str] = []
    report: dict = {
        "auditor": "tools/verify_v4_2_arch.py",
        "run_dir": str(args.run_dir),
        "prereg_version": prereg.get("version"),
        "prereg_tag": prereg.get("tag"),
    }

    verify_frozen_hashes(prereg, REPO_ROOT, failures)
    verify_v4_2_build_hashes(prereg, REPO_ROOT, args.build_dir, args.skip_binary_files, failures)
    verify_raw_sha256sums(args.run_dir, failures, "v4_2_arch")
    if not args.allow_mock_env:
        check_cgroup_env(args.run_dir, prereg, failures, "v4_2_arch")

    audit_fixed_batch(args.run_dir, failures, report)
    audit_exp1_v4_2(args.run_dir, prereg, failures, report)
    audit_exp2_v4_2(args.run_dir, prereg, failures, report)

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
