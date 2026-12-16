"""Unit and tamper-detection tests for tools/verify_v4_2_arch.py."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

from verify_v2_evidence import sha256_file  # noqa: E402


def _seal(run_dir: Path) -> None:
    lines = []
    for p in sorted(run_dir.rglob("*")):
        if p.is_file() and p.name != "RAW_SHA256SUMS" and p.suffix in (".json", ".jsonl"):
            lines.append(f"{sha256_file(p)}  {p.relative_to(run_dir).as_posix()}")
    (run_dir / "RAW_SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_v42_fixture(root: Path) -> tuple[Path, Path]:
    run_dir = root / "run"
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
        {"policy": "fifo", "status": "queued_then_admitted", "outcome": "late"},
        {"policy": "fifo", "status": "rejected_budget"},
    ]
    (run_dir / "fixed_batch_decisions.jsonl").write_text(
        "".join(json.dumps(r) + "\n" for r in decisions),
        encoding="utf-8",
    )
    (run_dir / "fixed_batch.json").write_text(
        json.dumps({
            "joint2": {"admitted_count": 2, "on_time_count": 2, "late_count": 0, "failed_count": 0, "rejected_budget_count": 1, "rejected_deadline_count": 0},
            "fifo": {"admitted_count": 2, "on_time_count": 1, "late_count": 1, "failed_count": 0, "rejected_budget_count": 1, "rejected_deadline_count": 0},
        }),
        encoding="utf-8",
    )

    exp1_events = [
        {"system": "langgraph_stock", "crash_point": "C2", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "duplicate_publishes": 1, "stale_results": 0, "manual_required": False, "recovery_ms": 500.0},
        {"system": "langgraph_hardened", "crash_point": "C2", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 510.0},
        {"system": "vieg", "crash_point": "C1_attach_running", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 900.0},
        {"system": "vieg", "crash_point": "C1_uncertain", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": True, "recovery_ms": 5.0},
        {"system": "vieg", "crash_point": "C2", "rep": 0, "recovered_ok": False, "runtime_recovered": True, "attempts": 1, "external_publish_count": 1, "duplicate_publishes": 0, "autonomous_takeover": True, "side_effect_status": "committed", "stale_results": 0, "manual_required": False, "recovery_ms": 920.0},
        {"system": "vieg", "crash_point": "C3", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False, "recovery_ms": 905.0},
        {"system": "vieg", "crash_point": "C4_epoch", "rep": 0, "recovered_ok": True, "runtime_recovered": True, "stale_rejections": 5, "duplicate_publishes": 0, "stale_results": 0, "manual_required": False},
    ]
    (exp1 / "exp1_events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in exp1_events), encoding="utf-8")
    (exp1 / "exp1_receipts.jsonl").write_text(
        json.dumps({"arm": "exp1_vieg", "http": 200, "model_match": True, "model": "deepseek-flash", "prompt": 100, "total": 150}) + "\n",
        encoding="utf-8",
    )
    (exp1 / "exp1_summary.json").write_text(
        json.dumps({
            "reps": 1,
            "systems": {
                "langgraph_stock": {"C2": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 1, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 500.0}},
                "langgraph_hardened": {"C2": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 510.0}},
                "vieg": {
                    "C1_attach_running": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 900.0},
                    "C1_uncertain": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 1, "p95_recovery_ms": 5.0},
                    "C2": {"trials": 1, "recovered_ok": 0, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 920.0},
                    "C3": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 905.0},
                    "C4_epoch": {"trials": 1, "recovered_ok": 1, "runtime_recovered": 1, "duplicate_publishes": 0, "stale_results": 0, "manual_required": 0, "p95_recovery_ms": 0.0},
                },
            },
        }),
        encoding="utf-8",
    )

    repos = ["order_service", "inventory_ledger"]
    exp2_stages, exp2_receipts, exp2_billing, exp2_probes, exp2_systems = [], [], [], {}, {}
    for idx, sys_name in enumerate(("langgraph_stock", "langgraph_hardened", "vieg")):
        viol = 3 if sys_name == "langgraph_stock" else 0
        for rname in repos:
            for st in (1, 2, 3):
                exp2_stages.append({
                    "system": sys_name,
                    "repo": rname,
                    "rep": 0,
                    "stage": st,
                    "tests_passed": True,
                    "zip_retest_passed": True,
                    "dynamic_spawn_count": 3 if st == 1 else 0,
                    "vec_hits": 2 if (sys_name == "vieg" and st == 2) else 0,
                    "stale_rejections": 5 if (sys_name == "vieg" and st == 3) else 0,
                    "wall_ms": 150.0,
                })
        exp2_receipts.append({"arm": f"exp2_{sys_name}", "http": 200, "model_match": True, "model": "deepseek-flash", "prompt": 200, "total": 350})
        b_start, b_end = round(idx * 0.1, 4), round((idx + 1) * 0.1, 4)
        exp2_billing.append({"system": sys_name, "start_cny": b_start, "end_cny": b_end, "settled_cny": round(b_end - b_start, 6)})
        exp2_probes[sys_name] = {"isolation_violations": viol}
        exp2_systems[sys_name] = {
            "stages_total": 6,
            "tests_passed_count": 6,
            "zip_retest_passed_count": 6,
            "calls": 1,
            "prompt_tokens": 200,
            "total_tokens": 350,
            "settled_cny": round(b_end - b_start, 6),
            "p95_stage_ms": 150.0,
            "dynamic_spawns_total": 6,
            "vec_hits_total": 4 if sys_name == "vieg" else 0,
            "stale_rejections_total": 10 if sys_name == "vieg" else 0,
            "isolation_violations": viol,
        }
    (exp2 / "exp2_stages.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_stages), encoding="utf-8")
    (exp2 / "exp2_receipts.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_receipts), encoding="utf-8")
    (exp2 / "exp2_billing.jsonl").write_text("".join(json.dumps(r) + "\n" for r in exp2_billing), encoding="utf-8")
    (exp2 / "exp2_probes.json").write_text(json.dumps(exp2_probes), encoding="utf-8")
    (exp2 / "code_overhead.json").write_text(json.dumps({"idempotency_store": 66}), encoding="utf-8")
    (exp2 / "exp2_summary.json").write_text(
        json.dumps({"model": "deepseek-flash", "repos": repos, "reps": 1, "systems": exp2_systems}),
        encoding="utf-8",
    )
    _seal(run_dir)

    sums_rel = "docs/data/v4_2_arch_comparison/v4.2-arch-build/SHA256SUMS"
    prereg_path = root / "prereg.json"
    prereg_path.write_text(
        json.dumps({
            "version": "4.2-arch",
            "tag": "v4.2-arch-prereg",
            "resource_envelope": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824},
            "llm": {"model": "deepseek-flash"},
            "build_sha256sums_rel": sums_rel,
            "build_sha256sums_hash": sha256_file(REPO_ROOT / sums_rel),
            "frozen_hashes": {
                "tools/verify_v4_2_arch.py": sha256_file(REPO_ROOT / "tools/verify_v4_2_arch.py"),
            },
        }),
        encoding="utf-8",
    )
    return run_dir, prereg_path


class TestVerifyV42Arch(unittest.TestCase):
    def test_valid_passes_and_low_vec_or_tamper_fails(self):
        with tempfile.TemporaryDirectory(prefix="v42_ver_") as tmp:
            run_dir, prereg_path = _write_v42_fixture(Path(tmp))
            ok = subprocess.run(
                [sys.executable, str(REPO_ROOT / "tools/verify_v4_2_arch.py"), "--run-dir", str(run_dir), "--prereg", str(prereg_path), "--skip-binary-files"],
                capture_output=True,
                text=True,
            )
            self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
            self.assertTrue(json.loads(ok.stdout)["passed"])

            # Verify zero-prime VEC threshold enforcement: drop vec_hits_total to 0 and re-seal.
            sp = run_dir / "exp2_e2e_order_service/exp2_summary.json"
            s = json.loads(sp.read_text(encoding="utf-8"))
            s["systems"]["vieg"]["vec_hits_total"] = 0
            sp.write_text(json.dumps(s), encoding="utf-8")
            _seal(run_dir)
            bad = subprocess.run(
                [sys.executable, str(REPO_ROOT / "tools/verify_v4_2_arch.py"), "--run-dir", str(run_dir), "--prereg", str(prereg_path), "--skip-binary-files"],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad.returncode, 0)
            rep = json.loads(bad.stdout)
            self.assertFalse(rep["passed"])
            self.assertTrue(any("vec_hits_total" in f for f in rep["failures"]), rep["failures"])


if __name__ == "__main__":
    unittest.main()
