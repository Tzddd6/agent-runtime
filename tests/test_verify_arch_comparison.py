"""Unit tests and tamper-detection tests for tools/verify_arch_comparison.py."""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

from verify_v2_evidence import sha256_file  # noqa: E402


def _seal_raw_sha256sums(run_dir: Path) -> None:
    lines = []
    for p in sorted(run_dir.rglob("*")):
        if p.is_file() and p.name != "RAW_SHA256SUMS" and p.suffix in (".json", ".jsonl"):
            rel = p.relative_to(run_dir).as_posix()
            lines.append(f"{sha256_file(p)}  {rel}")
    (run_dir / "RAW_SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_synthetic_run(run_dir: Path, *, build_dir: Path | None = None) -> Path:
    exp1 = run_dir / "exp1_crash_recovery"
    exp2 = run_dir / "exp2_e2e_order_service"
    exp1.mkdir(parents=True, exist_ok=True)
    exp2.mkdir(parents=True, exist_ok=True)

    (run_dir / "env_meta.json").write_text(
        json.dumps({"cgroup": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824}}),
        encoding="utf-8",
    )

    decisions = [
        {"policy": "joint2", "status": "admitted", "outcome": "on_time"},
        {"policy": "joint2", "status": "queued_then_admitted", "outcome": "on_time"},
        {"policy": "joint2", "status": "rejected_budget"},
        {"policy": "fifo", "status": "admitted", "outcome": "on_time"},
        {"policy": "fifo", "status": "admitted", "outcome": "late"},
        {"policy": "fifo", "status": "rejected_budget"},
    ]
    (run_dir / "fixed_batch_decisions.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in decisions),
        encoding="utf-8",
    )
    (run_dir / "fixed_batch.json").write_text(
        json.dumps({
            "joint2": {
                "admitted_count": 2,
                "on_time_count": 2,
                "late_count": 0,
                "failed_count": 0,
                "rejected_budget_count": 1,
                "rejected_deadline_count": 0,
            },
            "fifo": {
                "admitted_count": 2,
                "on_time_count": 1,
                "late_count": 1,
                "failed_count": 0,
                "rejected_budget_count": 1,
                "rejected_deadline_count": 0,
            },
        }),
        encoding="utf-8",
    )

    exp1_events = [
        {"system": "langgraph_stock", "crash_point": "C2", "rep": 0, "recovered_ok": True, "duplicate_publishes": 1, "stale_results": 0, "manual_required": False, "recovery_ms": 500.0},
        {"system": "langgraph_hardened", "crash_point": "C2", "rep": 0, "recovered_ok": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 520.0},
        {"system": "vieg", "crash_point": "C1_attach_running", "rep": 0, "recovered_ok": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 900.0},
        {"system": "vieg", "crash_point": "C1_uncertain", "rep": 0, "recovered_ok": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": True, "recovery_ms": 10.0},
        {"system": "vieg", "crash_point": "C2", "rep": 0, "recovered_ok": True, "external_publish_count": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 950.0},
        {"system": "vieg", "crash_point": "C3", "rep": 0, "recovered_ok": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 910.0},
        {"system": "vieg", "crash_point": "C4_epoch", "rep": 0, "recovered_ok": True, "stale_rejections": 3, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False},
    ]
    (exp1 / "exp1_events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in exp1_events), encoding="utf-8")
    (exp1 / "exp1_receipts.jsonl").write_text(
        json.dumps({"arm": "exp1_vieg", "http": 200, "model_match": True, "res_model": "deepseek-flash", "prompt": 100, "total": 150}) + "\n",
        encoding="utf-8",
    )
    (exp1 / "exp1_summary.json").write_text(
        json.dumps({
            "reps": 1,
            "systems": {
                "langgraph_stock": {"C2": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 1, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 500.0}},
                "langgraph_hardened": {"C2": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 520.0}},
                "vieg": {
                    "C1_attach_running": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 900.0},
                    "C1_uncertain": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 1, "p95_recovery_ms": 10.0},
                    "C2": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 950.0},
                    "C3": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 910.0},
                    "C4_epoch": {"trials": 1, "recovered_ok": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 0.0},
                },
            },
        }),
        encoding="utf-8",
    )

    exp2_stages = []
    exp2_receipts = []
    exp2_billing = []
    exp2_probes = {}
    exp2_systems = {}
    for idx, sys_name in enumerate(("langgraph_stock", "langgraph_hardened", "vieg")):
        viol = 3 if sys_name == "langgraph_stock" else 0
        stale_rej = 4 if sys_name == "vieg" else 0
        for st in (1, 2, 3):
            exp2_stages.append({
                "system": sys_name,
                "rep": 0,
                "stage": st,
                "tests_passed": True,
                "zip_retest_passed": True,
                "dynamic_spawn_count": 1,
                "vec_hits": 1 if (sys_name == "vieg" and st == 2) else 0,
                "stale_rejections": stale_rej if (sys_name == "vieg" and st == 3) else 0,
                "wall_ms": 200.0,
            })
        exp2_receipts.append({"arm": f"exp2_{sys_name}", "http": 200, "model_match": True, "res_model": "deepseek-flash", "prompt": 300, "total": 450})
        start_cny = round(5.0 - idx * 0.05, 4)
        end_cny = round(start_cny - 0.05, 4)
        # billing uses monotonic increase field for settled tests, e.g. start=0.05 end=0.10
        b_start = round(idx * 0.05, 4)
        b_end = round((idx + 1) * 0.05, 4)
        exp2_billing.append({"system": sys_name, "start_cny": b_start, "end_cny": b_end, "settled_cny": round(b_end - b_start, 6)})
        exp2_probes[sys_name] = {"isolation_violations": viol}
        exp2_systems[sys_name] = {
            "stages_total": 3,
            "tests_passed_count": 3,
            "zip_retest_passed_count": 3,
            "calls": 1,
            "prompt_tokens": 300,
            "total_tokens": 450,
            "settled_cny": round(b_end - b_start, 6),
            "p95_stage_ms": 200.0,
            "dynamic_spawns_total": 3,
            "vec_hits_total": 1 if sys_name == "vieg" else 0,
            "stale_rejections_total": stale_rej,
            "isolation_violations": viol,
        }
    (exp2 / "exp2_stages.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_stages), encoding="utf-8")
    (exp2 / "exp2_receipts.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_receipts), encoding="utf-8")
    (exp2 / "exp2_billing.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_billing), encoding="utf-8")
    (exp2 / "exp2_probes.json").write_text(json.dumps(exp2_probes), encoding="utf-8")
    (exp2 / "code_overhead.json").write_text(json.dumps({"idempotency_store": 49}), encoding="utf-8")
    (exp2 / "exp2_summary.json").write_text(
        json.dumps({"model": "deepseek-flash", "repo": "order_service", "reps": 1, "systems": exp2_systems}),
        encoding="utf-8",
    )

    _seal_raw_sha256sums(run_dir)

    sums_path = REPO_ROOT / "docs/data/v4_arch_comparison/v4-arch-build/SHA256SUMS"
    frozen_files = [
        "baselines/langgraph/requirements.lock",
        "tools/live/run_arch_comparison.py",
        "tools/verify_arch_comparison.py",
    ]
    prereg_path = run_dir.parent / "prereg.json"
    prereg_path.write_text(
        json.dumps({
            "version": "4.0-arch",
            "tag": "v4.0-arch-prereg",
            "resource_envelope": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824},
            "llm": {"model": "deepseek-flash"},
            "build_sha256sums_hash": sha256_file(sums_path) if sums_path.is_file() else "",
            "frozen_hashes": {rel: sha256_file(REPO_ROOT / rel) for rel in frozen_files},
        }),
        encoding="utf-8",
    )
    if build_dir is not None and sums_path.is_file():
        shutil.copy2(sums_path, build_dir / "SHA256SUMS")
    return prereg_path


class TestVerifyArchComparison(unittest.TestCase):
    def test_valid_run_passes_and_tamper_fails(self):
        with tempfile.TemporaryDirectory(prefix="v4_ver_test_") as tmp:
            root = Path(tmp)
            run_dir = root / "run"
            prereg_path = _write_synthetic_run(run_dir)

            ok_proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "tools/verify_arch_comparison.py"),
                    "--run-dir",
                    str(run_dir),
                    "--prereg",
                    str(prereg_path),
                    "--skip-binary-files",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(ok_proc.returncode, 0, ok_proc.stdout + ok_proc.stderr)
            ok_rep = json.loads(ok_proc.stdout)
            self.assertTrue(ok_rep["passed"], ok_rep)
            self.assertEqual(ok_rep["failures"], [])

            # Tamper 1: summary diverges from raw log (and re-seal RAW_SHA256SUMS to prove recomputation catches it)
            fb_path = run_dir / "fixed_batch.json"
            fb = json.loads(fb_path.read_text(encoding="utf-8"))
            fb["joint2"]["on_time_count"] = 99
            fb_path.write_text(json.dumps(fb), encoding="utf-8")
            _seal_raw_sha256sums(run_dir)

            bad_proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "tools/verify_arch_comparison.py"),
                    "--run-dir",
                    str(run_dir),
                    "--prereg",
                    str(prereg_path),
                    "--skip-binary-files",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad_proc.returncode, 0)
            bad_rep = json.loads(bad_proc.stdout)
            self.assertFalse(bad_rep["passed"])
            self.assertTrue(any("joint2.on_time_count" in f for f in bad_rep["failures"]), bad_rep["failures"])


if __name__ == "__main__":
    unittest.main()
