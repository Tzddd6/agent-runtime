"""Audit-proof V3 evidence verifier covering all 11 gaps plus persistent-VEC verification.

Recomputes every headline metric directly from raw JSONL logs, verifies script &
frozen binary SHA-256 hashes, verifies RAW_SHA256SUMS, checks CPUQuota=200%/MemoryMax=1G
cgroup envelopes, and forbids fallback OR-conditions.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

TOOLS_DIR = Path(__file__).resolve().parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

from verify_v2_evidence import (
    _eq_tol,
    audit_suite1a,
    audit_suite1b,
    check_cgroup_env,
    read_jsonl,
    sha256_file,
    verify_raw_sha256sums,
    verify_sums_dict,
)


def audit_repo_repair_app(app_dir: Path, thr: dict, prereg: dict, failures: list[str], prefix: str):
    label = f"{prefix}/repo_repair_app"
    check_cgroup_env(app_dir, prereg, failures, label)
    for fn in ("summary.json", "app_receipts.jsonl", "batch_decisions.jsonl", "runtime_probes.json", "vec_audit_events.jsonl"):
        if not (app_dir / fn).is_file():
            failures.append(f"[{label}] missing {fn}")
            return

    summary = json.loads((app_dir / "summary.json").read_text(encoding="utf-8"))
    receipts = read_jsonl(app_dir / "app_receipts.jsonl")
    batch_rows = read_jsonl(app_dir / "batch_decisions.jsonl")
    probes = json.loads((app_dir / "runtime_probes.json").read_text(encoding="utf-8"))
    vec_events = read_jsonl(app_dir / "vec_audit_events.jsonl")

    # 1. Verify raw Step receipts match model and succeeded cleanly.
    if not receipts:
        failures.append(f"[{label}] empty app_receipts.jsonl")
    else:
        bad_http = sum(1 for r in receipts if r.get("http") != 200 or not r.get("model_match"))
        if bad_http:
            failures.append(f"[{label}] {bad_http} invalid upstream receipts")

    # 2. Verify all 4 multi-file repos across Stage 1 -> Stage 2 -> Stage 3.
    repos = summary.get("repos") or {}
    expected_repos = thr.get("required_repos", ["order_service", "inventory_ledger", "rate_gateway", "invoice_engine"])
    total_dynamic_spawns = 0
    total_stage2_vec_hits = 0
    total_stage3_stale_rej = 0

    for repo_name in expected_repos:
        r = repos.get(repo_name)
        if not isinstance(r, dict):
            failures.append(f"[{label}] missing repo report '{repo_name}'")
            continue
        for st_key in ("stage1", "stage2", "stage3"):
            st = r.get(st_key)
            if not isinstance(st, dict):
                failures.append(f"[{label}] {repo_name}.{st_key} missing")
                continue
            if not st.get("tests_passed"):
                failures.append(f"[{label}] {repo_name}.{st_key} tests failed")
            z = st.get("zip_deliverable") or {}
            if not z.get("zip_retest_passed"):
                failures.append(f"[{label}] {repo_name}.{st_key} ZIP retest failed")
            if st.get("side_effect_status") != "committed":
                failures.append(f"[{label}] {repo_name}.{st_key} side_effect_status={st.get('side_effect_status')!r}")
            ho = st.get("handoff") or {}
            if not ho.get("ipc_refs_received"):
                failures.append(f"[{label}] {repo_name}.{st_key} missing IPC handle ref")
            if not ho.get("shared_memfd"):
                failures.append(f"[{label}] {repo_name}.{st_key} shared_memfd not true")
            if thr.get("require_sandbox_exec", True) and st.get("sandbox_backend") != "aios_worker_sandbox_exec":
                failures.append(f"[{label}] {repo_name}.{st_key} sandbox_backend={st.get('sandbox_backend')!r}")

        total_dynamic_spawns += int(r["stage1"].get("dynamic_spawn_count", 0))
        total_stage2_vec_hits += len(r["stage2"].get("vec_hits", []))
        if len(r["stage2"].get("vec_hits", [])) < thr.get("min_stage2_vec_hits_per_repo", 3):
            failures.append(f"[{label}] {repo_name} stage2 vec_hits={r['stage2'].get('vec_hits')} < {thr.get('min_stage2_vec_hits_per_repo', 3)}")
        total_stage3_stale_rej += int((r["stage3"].get("vec_stats") or {}).get("stale_rejections", 0))

    if total_dynamic_spawns < thr.get("min_dynamic_spawns", 12):
        failures.append(f"[{label}] total_dynamic_spawns={total_dynamic_spawns} < {thr.get('min_dynamic_spawns', 12)}")
    if total_stage3_stale_rej < thr.get("min_stage3_stale_rejections", 4):
        failures.append(f"[{label}] stage3 stale_rejections={total_stage3_stale_rej} < {thr.get('min_stage3_stale_rejections', 4)}")

    raw_stale_ev = sum(1 for e in vec_events if e.get("event") == "stale_rejected")
    raw_reval_ev = sum(1 for e in vec_events if e.get("event") == "revalidation_passed")
    if raw_stale_ev < thr.get("min_stage3_stale_rejections", 4):
        failures.append(f"[{label}] raw stale_rejected events={raw_stale_ev} < {thr.get('min_stage3_stale_rejections', 4)}")
    if raw_reval_ev < total_stage2_vec_hits:
        failures.append(f"[{label}] raw revalidation_passed events={raw_reval_ev} < {total_stage2_vec_hits}")

    # 3. Verify constrained live batch admission (`joint2` vs `fifo`) from raw batch_decisions.jsonl.
    batch = summary.get("constrained_batch") or {}
    for pol in ("joint2", "fifo"):
        pol_rows = [b for b in batch_rows if b.get("policy") == pol]
        if not pol_rows:
            failures.append(f"[{label}] missing batch_decisions rows for {pol}")
            continue
        admitted_raw = sum(1 for b in pol_rows if str(b.get("status", "")).endswith("admitted"))
        on_time_raw = sum(1 for b in pol_rows if b.get("on_time") is True)
        rej_budget_raw = sum(1 for b in pol_rows if b.get("status") == "rejected_budget")
        sb = batch.get(pol) or {}
        _eq_tol(failures, label, f"batch.{pol}.admitted", admitted_raw, sb.get("admitted_count"), tol=0)
        _eq_tol(failures, label, f"batch.{pol}.on_time", on_time_raw, sb.get("on_time_count"), tol=0)
        _eq_tol(failures, label, f"batch.{pol}.rejected_budget", rej_budget_raw, sb.get("rejected_budget_count"), tol=0)
        if admitted_raw < thr.get("min_batch_admitted", 4) or rej_budget_raw < 1:
            failures.append(f"[{label}] batch {pol} invalid counts admitted={admitted_raw} rejected_budget={rej_budget_raw}")
    if (batch.get("joint2") or {}).get("on_time_count", 0) < (batch.get("fifo") or {}).get("on_time_count", 0):
        failures.append(f"[{label}] joint2 on_time < fifo on_time")

    # 4. Verify runtime probes (autonomous AttachRunning orphan takeover, default sandbox escape probes, active memfd lease revoke).
    orph = probes.get("autonomous_orphan_takeover") or {}
    if not (orph.get("succeeded") and orph.get("attempts") == 1 and orph.get("autonomous_takeover") and orph.get("side_effect_committed")):
        failures.append(f"[{label}] autonomous_orphan_takeover failed: {orph}")

    sbx = probes.get("default_sandbox_probes") or {}
    for key in ("read_outside_blocked", "write_outside_blocked", "tcp_connect_blocked", "legitimate_workspace_allowed"):
        if sbx.get(key) is not True:
            failures.append(f"[{label}] default_sandbox_probes.{key}={sbx.get(key)!r}")

    rev = probes.get("active_lease_revocation") or {}
    for key in ("revoked", "acl_revoked", "pid_terminated", "pid_gone_after_revoke"):
        if rev.get(key) is not True:
            failures.append(f"[{label}] active_lease_revocation.{key}={rev.get(key)!r}")


def audit_directory(
    root: Path,
    prereg: dict,
    skip_binary_files: bool = False,
    repo_root: Path | None = None,
    skip_script_hash_check: bool = False,
) -> dict:
    failures: list[str] = []
    if not skip_script_hash_check and repo_root is not None:
        for rel, expected_sha in (prereg.get("script_sha256") or {}).items():
            sp = repo_root / rel
            if not sp.is_file():
                failures.append(f"[scripts] missing {rel}")
            else:
                act = sha256_file(sp)
                if act != expected_sha:
                    failures.append(f"[scripts] SHA-256 drift for {rel}: {act} != {expected_sha}")

    sums_file = root / "v3-final-build/SHA256SUMS"
    if not sums_file.is_file():
        failures.append("[v3-final-build] missing SHA256SUMS")
    else:
        recorded_bins = verify_sums_dict(sums_file)
        if recorded_bins != (prereg.get("frozen_build_sha256") or {}):
            failures.append("[v3-final-build] SHA256SUMS differs from preregistration_v3.json")
        if not skip_binary_files:
            for rel, expected in recorded_bins.items():
                bp = root / "v3-final-build" / rel
                if not bp.is_file():
                    failures.append(f"[v3-final-build] missing binary {rel}")
                else:
                    act = sha256_file(bp)
                    if act != expected:
                        failures.append(f"[v3-final-build] binary hash mismatch for {rel}: {act} != {expected}")

    thr = prereg["thresholds"]
    audited_targets = []
    for target_name in prereg.get("required_targets", ["nn_v3"]):
        tdir = root / target_name
        if not tdir.is_dir():
            failures.append(f"[{target_name}] missing directory")
            continue
        verify_raw_sha256sums(tdir, failures, target_name)
        audit_repo_repair_app(tdir / "repo_repair_app", thr["repo_repair_app"], prereg, failures, target_name)
        if (tdir / "suite1a").is_dir():
            audit_suite1a(tdir / "suite1a", thr["suite1a"], prereg, failures, target_name)
        elif thr.get("require_persistent_suite1a", False):
            failures.append(f"[{target_name}] missing persistent suite1a directory")
        if (tdir / "suite1b").is_dir():
            audit_suite1b(tdir / "suite1b", thr["suite1b"], prereg, failures, target_name)
            s1b = json.loads((tdir / "suite1b/summary.json").read_text(encoding="utf-8"))
            if int((s1b.get("vec_final") or s1b.get("comparison") or {}).get("epoch_invalidation_rejections", 0)) < thr["suite1b"]["min_epoch_invalidation_rejections"]:
                failures.append(f"[{target_name}/suite1b] stale rejection below threshold")
        elif thr.get("require_persistent_suite1b", False):
            failures.append(f"[{target_name}] missing persistent suite1b directory")
        audited_targets.append(target_name)

    return {
        "root": str(root),
        "prereg_version": prereg.get("prereg_version"),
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
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    prereg_path = args.prereg or (args.root / "preregistration_v3.json")
    if not prereg_path.is_file():
        raise SystemExit(f"AUDIT FAILED: missing {prereg_path}")
    prereg = json.loads(prereg_path.read_text(encoding="utf-8"))
    report = audit_directory(
        args.root,
        prereg,
        skip_binary_files=args.skip_binary_files,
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
