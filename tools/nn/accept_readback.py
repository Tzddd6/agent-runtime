#!/usr/bin/env python3
"""Read-only independent verification of FINAL_CHECK_RUST.sh acceptance evidence.

``n3_only`` means N7 is still FAILED: only the N3 160-read P95 gate failed.
It is deliberately not acceptance success. ``passed`` requires a complete PASSED
run whose N3 fix, commit, label, N4 summary and accepted marker are all bound to
the same acceptance directory. Evidence is never modified; the sole output is a
new JSON file opened with exclusive creation.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from pathlib import Path

# Import the gate's own trusted helper, never code from the evidence directory.
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from tools import acceptance_common  # noqa: E402

ROLE = "independent follow-up after N3; N7 status remains authoritative"
N3_REASON = "N3 web stress failed; see N3/n3_web_stress.json"
N3_GATES = {
    "read_160_all_200",
    "read_1000_recorded",
    "read_batches_start_together",
    "submit_exactly_one_admitted_nine_rejected",
    "three_busy_idle_switches",
    "artifact_verified",
    "exactly_four_fixture_calls",
    "zero_marker_leaks",
    "rust_read_160_p95_at_most_5ms",
}
N3_ONLY_FALSE = "rust_read_160_p95_at_most_5ms"
EARLY_STEPS = [
    "00_preflight", "01_verify_manifest", "02_copy_workdir", "02a_cargo_fmt",
    "02b_cargo_clippy", "03_offline_build", "04_offline_test",
    "05_abi_binaries", "06_delegated_regression", "07_delegated_validate",
]
PRODUCED = ("N0", "N1", "N2", "N3", "N4", "N5", "N6")
ACCEPT_PATH_RE = re.compile(
    r"(?:^|/)formal/(accept-([A-Za-z0-9_-]+)\.[A-Za-z0-9]{6})/evidence(?:/|$)"
)


def _read_text(path: Path) -> tuple[str | None, str | None]:
    try:
        return path.read_text(encoding="utf-8", errors="replace"), None
    except OSError as exc:
        return None, f"cannot read {path}: {exc}"


def _read_json(path: Path) -> tuple[object | None, str | None]:
    text, error = _read_text(path)
    if error:
        return None, error
    try:
        return json.loads(text), None
    except ValueError as exc:
        return None, f"invalid JSON {path}: {exc}"


def _dict(value: object) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value: object) -> list:
    return value if isinstance(value, list) else []


def _number(value: object) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _steps(evidence: Path) -> tuple[list[dict], str | None]:
    text, error = _read_text(evidence / "steps.jsonl")
    if error:
        return [], error
    rows = []
    try:
        for number, line in enumerate(text.splitlines(), 1):
            if not line.strip():
                continue
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"line {number} is not an object")
            rows.append(row)
    except ValueError as exc:
        return [], f"invalid steps.jsonl: {exc}"
    return rows, None


def evidence_hashes(evidence: Path) -> dict:
    """Hash every regular file, recording read failures instead of hiding them."""
    files = {}
    errors = {}
    if not evidence.is_dir():
        return {"files": files, "errors": {str(evidence): "evidence directory is absent"}}
    for path in sorted(evidence.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(evidence).as_posix()
        try:
            digest = hashlib.sha256()
            with path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1 << 20), b""):
                    digest.update(chunk)
            files[relative] = digest.hexdigest()
        except OSError as exc:
            errors[relative] = str(exc)
    return {"files": files, "errors": errors}


def _check(checks: list[dict], number: int, name: str, ok: bool, detail: str):
    checks.append({"number": number, "name": name, "ok": bool(ok), "detail": detail})


def _accept_path_label(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    match = ACCEPT_PATH_RE.search(value)
    return match.group(2) if match else None


def _label_binding(summary: dict, steps: list[dict], evidence: Path, label: str) -> tuple[bool, str, dict]:
    """Bind the caller label to original NN paths, not the local copy name."""
    sources = {}
    errors = []
    n7_path = _dict(_dict(summary.get("evidence")).get("N7")).get("path")
    n7_label = _accept_path_label(n7_path)
    sources["N7.path"] = {"path": n7_path, "label": n7_label}
    if n7_label is None:
        errors.append("N7.path does not identify formal/accept-<label>.<suffix>/evidence")
    step_labels = []
    for index, row in enumerate(steps, 1):
        log_path = row.get("log")
        step_label = _accept_path_label(log_path)
        sources[f"steps[{index}].log"] = {"path": log_path, "label": step_label}
        if step_label is None:
            errors.append(f"steps[{index}].log does not identify an accept evidence path")
        else:
            step_labels.append(step_label)
    local_label = _accept_path_label(str(evidence.resolve()))
    sources["local_copy"] = {"path": str(evidence.resolve()), "label": local_label,
                             "authoritative": False}
    original_labels = ([n7_label] if n7_label is not None else []) + step_labels
    ok = (
        not errors and bool(original_labels) and n7_label == label
        and all(step_label == label for step_label in step_labels)
    )
    detail = (
        f"expected_label={label!r} N7_label={n7_label!r} "
        f"step_labels={sorted(set(step_labels))} local_copy_label={local_label!r} "
        f"errors={errors}"
    )
    return ok, detail, sources


def evaluate(evidence: Path, *, label: str, commit: str) -> dict:
    """Evaluate evidence without writing anything or executing evidence code."""
    evidence = Path(evidence)
    summary, summary_error = _read_json(evidence / "N7/final_summary.json")
    summary = _dict(summary)
    overall = summary.get("overall")
    passed_mode = overall == "PASSED"
    checks: list[dict] = []

    steps, steps_error = _steps(evidence)
    if passed_mode:
        expected_ids = EARLY_STEPS + ["08_standalone_smoke", "09_summary"]
        steps_ok = (
            steps_error is None and len(steps) == 12
            and [row.get("id") for row in steps] == expected_ids
            and all(row.get("status") == "pass" and row.get("exit_code") == 0 for row in steps)
        )
        steps_detail = f"expected 12 passing steps through 09_summary; got {len(steps)}"
    else:
        steps_ok = (
            steps_error is None and len(steps) == 11
            and [row.get("id") for row in steps[:10]] == EARLY_STEPS
            and all(row.get("status") == "pass" and row.get("exit_code") == 0 for row in steps[:10])
            and steps[10].get("id") == "08_standalone_smoke"
            and steps[10].get("status") == "fail"
            and steps[10].get("exit_code") == 101
        )
        tail = steps[-1] if steps else {}
        steps_detail = (
            f"got {len(steps)} steps; tail={tail.get('id')} "
            f"status={tail.get('status')} exit={tail.get('exit_code')}"
        )
    if steps_error:
        steps_detail = steps_error
    _check(checks, 1, "steps.jsonl ordered gate sequence", steps_ok, steps_detail)

    git = _dict(summary.get("git"))
    stages = _dict(summary.get("evidence"))
    stage_status = {stage: _dict(stages.get(stage)).get("status") for stage in PRODUCED}
    label_ok, label_detail, label_sources = _label_binding(summary, steps, evidence, label)
    if passed_mode:
        summary_ok = (
            summary.get("failed_step") is None and summary.get("failed_reason") is None
            and git.get("git_commit") == commit and git.get("git_dirty") is False
            and all(stage_status[stage] == "produced" for stage in PRODUCED)
            and label_ok
        )
    else:
        summary_ok = (
            overall == "FAILED" and summary.get("failed_step") == "08_standalone_smoke"
            and summary.get("failed_reason") == N3_REASON
            and git.get("git_commit") == commit and git.get("git_dirty") is False
            and all(stage_status[stage] == "produced" for stage in PRODUCED if stage != "N4")
            and stage_status["N4"] == "not_produced" and label_ok
        )
    summary_detail = (
        f"overall={overall!r} failed_step={summary.get('failed_step')!r} "
        f"reason={summary.get('failed_reason')!r} commit={git.get('git_commit')!r} "
        f"dirty={git.get('git_dirty')!r} stages={stage_status}; {label_detail}"
    )
    if summary_error:
        summary_detail = summary_error
    _check(checks, 2, "final summary, commit, label and produced stages", summary_ok, summary_detail)

    n3, n3_error = _read_json(evidence / "N3/n3_web_stress.json")
    n3 = _dict(n3)
    gates = _dict(n3.get("gates"))
    false_gates = sorted(key for key, value in gates.items() if value is False)
    if passed_mode:
        n3_ok = (
            n3_error is None and n3.get("passed") is True and "run_error" not in n3
            and set(gates) == N3_GATES and all(value is True for value in gates.values())
        )
    else:
        n3_ok = (
            n3_error is None and n3.get("passed") is False and "run_error" not in n3
            and set(gates) == N3_GATES and false_gates == [N3_ONLY_FALSE]
            and all(gates.get(key) is True for key in N3_GATES - {N3_ONLY_FALSE})
        )
    n3_detail = (
        f"passed={n3.get('passed')!r} gates={len(gates)} false={false_gates} "
        f"run_error={n3.get('run_error')!r}"
    )
    if n3_error:
        n3_detail = n3_error
    _check(checks, 3, "N3 gate set (all true for passed, only P95 false for n3_only)", n3_ok, n3_detail)

    log, log_error = _read_text(evidence / "N2/delegated_unittest.log")
    minimum = _number(_dict(summary.get("expectations")).get("tests"))
    if log_error:
        unittest_ok, unittest_detail = False, log_error
    elif minimum is None or minimum < 1 or int(minimum) != minimum:
        unittest_ok, unittest_detail = False, f"invalid expectations.tests={minimum!r}"
    else:
        parsed = acceptance_common.parse_unittest_summary(log)
        unittest_ok, reasons = acceptance_common.unittest_verdict(
            parsed, min_tests=int(minimum), allow_skipped=False,
        )
        unittest_detail = f"ran={parsed['ran']} skipped={parsed['skipped']} min={int(minimum)} reasons={reasons}"
    _check(checks, 4, "delegated unittest via acceptance_common.unittest_verdict", unittest_ok, unittest_detail)

    hard, hard_error = _read_json(evidence / "N2/n2_linux_hardening.json")
    hard = _dict(hard)
    sections = _dict(hard.get("sections"))
    assertions = _list(hard.get("assertions"))
    hard_ok = (
        hard_error is None and hard.get("status") == "passed"
        and set(sections) == {"fork_bomb", "concurrency_32", "chaos", "quarantine"}
        and _dict(_dict(sections.get("fork_bomb")).get("slice")).get("mode") == "cgroup_v2_enforced"
        and hard.get("failures") == [] and bool(assertions)
        and all(_dict(item).get("ok") is True for item in assertions)
        and _dict(sections.get("chaos")).get("rounds") == 600
    )
    hard_detail = (
        f"status={hard.get('status')!r} sections={sorted(sections)} "
        f"rounds={_dict(sections.get('chaos')).get('rounds')!r} assertions={len(assertions)}"
    )
    if hard_error:
        hard_detail = hard_error
    _check(checks, 5, "Linux hardening report", hard_ok, hard_detail)

    linux, linux_error = _read_json(evidence / "N2/validate_linux.json")
    linux = _dict(linux)
    ratio = _number(linux.get("cpu_core_ratio"))
    throttled = _number(_dict(linux.get("cpu_stat")).get("nr_throttled"))
    linux_ok = (
        linux_error is None and ratio is not None and 0.15 < ratio < 0.30
        and throttled is not None and throttled > 0
        and linux.get("enforcement") == "cgroup_v2"
        and linux.get("zero_orphan_cgroups") is True and linux.get("proj3_e2e") == "passed"
    )
    linux_detail = (
        f"ratio={ratio!r} nr_throttled={throttled!r} enforcement={linux.get('enforcement')!r} "
        f"zero_orphan={linux.get('zero_orphan_cgroups')!r} proj3={linux.get('proj3_e2e')!r}"
    )
    if linux_error:
        linux_detail = linux_error
    _check(checks, 6, "validate_linux five checks (numeric strings accepted)", linux_ok, linux_detail)

    chat, chat_error = _read_json(evidence / "N4/delegate-native-chat.json")
    engineering, eng_error = _read_json(evidence / "N4/delegate-native-engineering.json")
    chat, engineering = _dict(chat), _dict(engineering)
    receipts = _list(engineering.get("worker_receipts"))
    raw_n4_ok = (
        chat_error is None and eng_error is None and chat.get("status") == "pass"
        and engineering.get("status") == "passed" and bool(receipts)
        and all(_dict(receipt).get("enforcement") == "cgroup_v2" for receipt in receipts)
    )
    n4_detail = (
        f"chat={chat.get('status')!r} engineering={engineering.get('status')!r} "
        f"receipts={len(receipts)} enforcements={sorted({str(_dict(r).get('enforcement')) for r in receipts})}"
    )
    if chat_error or eng_error:
        n4_detail = "; ".join(error for error in (chat_error, eng_error) if error)
    if passed_mode:
        n4_summary, n4_error = _read_json(evidence / "N4/native_smoke_summary.json")
        n4_summary = _dict(n4_summary)
        raw_n4_ok = (
            raw_n4_ok and n4_error is None and n4_summary.get("status") == "passed"
            and n4_summary.get("zero_orphan_cgroups") is True
            and n4_summary.get("chat") == chat and n4_summary.get("engineering") == engineering
        )
        if n4_error:
            n4_detail += f"; {n4_error}"
    _check(checks, 7, "N4 raw smoke records and summary when PASSED", raw_n4_ok, n4_detail)

    phase3, p3_error = _read_json(evidence / "N2/phase3_metrics.json")
    phase2, p2_error = _read_json(evidence / "N2/phase2_kernel_gates.json")
    r67, r67_error = _read_json(evidence / "N5/r67_features.json")
    wal, wal_error = _read_json(evidence / "N6/wal_crash_recovery.json")
    phase3, phase2, r67, wal = map(_dict, (phase3, phase2, r67, wal))
    degraded_value = phase2.get("degraded_capabilities")
    degraded_valid = (
        isinstance(degraded_value, list)
        and all(isinstance(item, str) for item in degraded_value)
    )
    degraded = degraded_valid and "landlock_abi" in degraded_value
    phase_ok = (
        all(error is None for error in (p3_error, p2_error, r67_error, wal_error))
        and phase3.get("status") == "passed" and phase2.get("accepted") is True
        and degraded_valid and r67.get("ok") is True and wal.get("passed") is True
    )
    if passed_mode:
        phase_ok = phase_ok and n3_ok
    phase_detail = (
        f"phase3={phase3.get('status')!r} phase2={phase2.get('accepted')!r} "
        f"degraded_capabilities={degraded_value!r} valid={degraded_valid} "
        f"r67={r67.get('ok')!r} wal={wal.get('passed')!r}"
    )
    phase_errors = [error for error in (p3_error, p2_error, r67_error, wal_error) if error]
    if phase_errors:
        phase_detail = "; ".join(phase_errors)
    _check(checks, 8, "phase3, phase2, R6.7 and WAL release gates", phase_ok, phase_detail)

    probe, probe_error = _read_json(evidence / "N2/zip_namespace_probe.json")
    probe = _dict(probe)
    sandbox = _dict(probe.get("sandbox"))
    probe_flags = [probe.get(key) for key in (
        "zip_unpacked_test_passed", "isolated_filesystem_and_tcp_probes_passed", "worker_reclaimed",
    )]
    probe_ok = (
        degraded_valid and probe_error is None and all(value is True for value in probe_flags)
        and sandbox.get("no_new_privs_applied") is True
        and sandbox.get("rlimits_applied") is True and bool(_list(sandbox.get("namespaces_applied")))
    )
    if degraded:
        probe_ok = (
            probe_ok and sandbox.get("landlock_enforced") is False
            and isinstance(sandbox.get("landlock_degradation"), str)
            and sandbox["landlock_degradation"].startswith("ENOSYS")
        )
    elif degraded_valid and not (evidence / "N2/zip_namespace_probe.json").exists():
        probe_ok, probe_error = True, None  # Gate does not produce this probe without degradation.
    probe_detail = (
        f"flags={probe_flags} namespaces={sandbox.get('namespaces_applied')!r} "
        f"landlock={sandbox.get('landlock_enforced')!r} host_landlock_degraded={degraded} "
        f"degraded_capabilities={degraded_value!r} valid={degraded_valid}"
    )
    if probe_error:
        probe_detail += f"; {probe_error}"
    _check(checks, 9, "ZIP namespace probe (or not applicable without Landlock degradation)", probe_ok, probe_detail)

    sdk, sdk_error = _read_json(evidence / "N6/sdk-contract/matrix.json")
    sdk = _dict(sdk)
    sdk_ok = (
        sdk_error is None and _number(sdk.get("passed")) is not None
        and _number(sdk.get("expected")) is not None
        and sdk.get("passed") == sdk.get("expected")
        and _dict(sdk.get("standalone")).get("status") == "pass"
    )
    sdk_detail = f"passed={sdk.get('passed')!r} expected={sdk.get('expected')!r} standalone={_dict(sdk.get('standalone')).get('status')!r}"
    if sdk_error:
        sdk_detail = sdk_error
    _check(checks, 10, "SDK contract", sdk_ok, sdk_detail)

    eighth = steps[10] if len(steps) > 10 else {}
    exit_ok = eighth.get("id") == "08_standalone_smoke" and eighth.get("exit_code") == (0 if passed_mode else 101)
    _check(checks, 11, "step 08 exit code and orphan-check ordering", exit_ok, f"exit_code={eighth.get('exit_code')!r}")

    acceptance_root = evidence.resolve().parent
    accepted = acceptance_root.parent / f"accepted-{label}"
    n4_summary_path = evidence / "N4/native_smoke_summary.json"
    if passed_mode:
        marker, marker_error = _read_text(accepted)
        marker_path = Path(marker.strip()).resolve() if marker and marker.strip() else None
        final_ok = (
            marker_error is None and marker_path == acceptance_root.resolve()
            and n4_summary_path.is_file()
        )
        final_detail = f"accepted={accepted} marker_target={marker_path!r} evidence_root={acceptance_root.resolve()!r}"
        if marker_error:
            final_detail = marker_error
    else:
        final_ok = not n4_summary_path.exists() and not accepted.exists()
        final_detail = f"N4_summary_exists={n4_summary_path.exists()} accepted_exists={accepted.exists()} path={accepted}"
    _check(checks, 12, "N4 summary and accepted marker match the selected flow", final_ok, final_detail)

    all_ok = all(item["ok"] for item in checks)
    if passed_mode:
        verdict = "passed" if all_ok else "regression"
    else:
        verdict = "n3_only" if all_ok else "regression"
    return {
        "schema": "aios.accept_readback.v1",
        "role": ROLE,
        "verdict": verdict,
        "acceptance_success": verdict == "passed",
        "label": label,
        "expected_commit": commit,
        "evidence": str(evidence.resolve()),
        "overall": overall,
        "failed_step": summary.get("failed_step"),
        "failed_reason": summary.get("failed_reason"),
        "git": git,
        "label_binding": {"ok": label_ok, "expected": label, "sources": label_sources},
        "checks": checks,
        "failed_checks": [item["number"] for item in checks if not item["ok"]],
        "n3_only_is_not_acceptance_success": True,
    }


def readback(evidence: Path, out: Path, *, label: str, commit: str) -> tuple[int, dict]:
    """Verify read-only behavior and exclusively create one diagnostic JSON."""
    evidence = Path(evidence)
    out = Path(out)
    accepted = evidence.resolve().parent.parent / f"accepted-{label}"
    if not out.parent.is_dir():
        raise ValueError(f"output directory does not exist: {out.parent}")
    if out == accepted or evidence.resolve() in out.resolve().parents or out.resolve() == evidence.resolve():
        raise ValueError("output must be outside the evidence directory and must not replace accepted marker")

    before = evidence_hashes(evidence)
    report = evaluate(evidence, label=label, commit=commit)
    after = evidence_hashes(evidence)
    unchanged = before == after
    report["read_only"] = {
        "before": before,
        "after": after,
        "unchanged": unchanged,
        "file_count": len(before["files"]),
    }
    if not unchanged:
        report["verdict"] = "regression"
        report["acceptance_success"] = False
        report["failed_checks"] = sorted(set(report["failed_checks"]) | {0})
        report["checks"].insert(0, {
            "number": 0, "name": "evidence hashes unchanged before/after",
            "ok": False, "detail": "evidence changed or became unreadable during verification",
        })
    report["output"] = str(out.resolve())
    payload = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    try:
        with out.open("x", encoding="utf-8") as handle:
            handle.write(payload)
    except FileExistsError as exc:
        raise FileExistsError(f"refusing to overwrite existing output: {out}") from exc
    return (0 if report["verdict"] in ("n3_only", "passed") else 1), report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path, help="acceptance evidence directory (read-only)")
    parser.add_argument("--label", required=True, help="label used for accepted-<label> binding")
    parser.add_argument("--commit", required=True, help="expected 40-hex label commit")
    parser.add_argument("--out", required=True, type=Path, help="new diagnostic JSON path; never overwritten")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.label):
        parser.error("--label must contain only letters, digits, underscore or hyphen")
    if not re.fullmatch(r"[0-9a-f]{40}", args.commit):
        parser.error("--commit must be a lowercase 40-hex commit")
    try:
        code, report = readback(args.evidence, args.out, label=args.label, commit=args.commit)
    except (ValueError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(
        f"overall: {report['overall']} verdict: {report['verdict']} "
        f"failed_checks: {report['failed_checks']} output: {args.out}"
    )
    if report["verdict"] == "n3_only":
        print("N7 FAILED (only N3 160-read P95 failed); this is NOT acceptance success")
    return code


if __name__ == "__main__":
    sys.exit(main())
