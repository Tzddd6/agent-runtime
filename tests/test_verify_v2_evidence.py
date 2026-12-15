"""Unit tests for tools/verify_v2_evidence.py ensuring raw-to-headline audit catches every tamper/breach."""

import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "tools/live"))

import verify_v2_evidence as v2  # noqa: E402
from v2_common import write_raw_sha256sums  # noqa: E402


EXPECTED_SHA256 = "0d7cf1d2830e2b4e5ee581fd1735241ca7ad06880a287d0c1d7190ca96f5184c"


def _write_jsonl(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def _prereg_template(bin_hashes: dict) -> dict:
    return {
        "prereg_version": "v2.0",
        "frozen_build_sha256": bin_hashes,
        "script_sha256": {},
        "resource_envelope": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824},
        "thresholds": {
            "suite1a": {
                "min_unique_tasks": 128,
                "max_duration_sec": 3600.0,
                "max_step_calls_delta_pct": -50.0,
                "max_tokens_delta_pct": -60.0,
                "max_per_call_prompt_tokens_delta_pct": -60.0,
                "max_per_call_prompt_bytes_delta_pct": -50.0,
                "max_settled_cny_ratio": 0.55,
                "max_settled_cny_delta_pct": -45.0,
                "min_accuracy_delta": -0.01,
                "max_p95_latency_ratio": 1.05,
                "min_ipc_messages": 1200,
                "max_ipc_p95_ms": 100.0,
            },
            "suite1b": {
                "min_unique_tasks": 32,
                "max_step_calls_delta_pct": -25.0,
                "min_accuracy_delta": -0.05,
                "max_settled_cny_ratio": 0.85,
                "min_epoch_invalidation_rejections": 1,
            },
            "suite2": {"max_sealed_pss_mib": 80.0, "min_native_saving_pct": 80.0},
            "suite3a": {"min_events": 1080, "max_recovery_p95_ms": 2000.0, "max_cpu_delta_pct": -20.0},
            "suite3b": {
                "min_workflows": 24,
                "max_post_crash_calls_delta_pct": -60.0,
                "max_post_crash_tokens_delta_pct": -60.0,
            },
            "suite4": {
                "min_jain_mean": 0.90,
                "min_vs_fifo_on_time_pct": 5.0,
                "min_vs_edf_on_time_pct": 5.0,
                "max_late_delta_pct": -30.0,
                "min_full_vs_no_cache_on_time_pct": 15.0,
                "max_full_vs_no_cache_cost_delta_pct": -30.0,
                "min_total_probes": 300,
                "min_fuzz_probes": 100,
                "max_sandbox_overhead_pct": 10.0,
            },
        },
    }


def _populate_valid_run(run_dir: Path):
    cg = {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824, "enforced_2vcpu_1gib": True}

    # Suite 1A: 128 tasks, 2688 baseline calls vs 1280 vieg calls, -65% per-call prompt tokens
    s1a = run_dir / "suite1a"
    s1a_rec = (
        [{"arm": "baseline", "http": 200, "prompt": 600, "total": 620, "prompt_bytes": 2400} for _ in range(2688)]
        + [{"arm": "vieg", "http": 200, "prompt": 200, "total": 220, "prompt_bytes": 800} for _ in range(1280)]
    )
    s1a_tasks = (
        [{"arm": "baseline", "task_id": f"t{i}", "stage": st, "ok": True, "wall_ms": 100.0 + (i % 10), "vec_hits": 0, "stale_or_duplicate": 0} for i in range(128) for st in (1, 2, 3)]
        + [{"arm": "vieg", "task_id": f"t{i}", "stage": st, "ok": True, "wall_ms": 80.0 + (i % 10), "vec_hits": (0 if st == 1 else 6), "stale_or_duplicate": 0} for i in range(128) for st in (1, 2, 3)]
    )
    s1a_ipc = [{"latency_ms": 2.0, "delivered": True} for _ in range(1536)]
    s1a_bill = [{"arm": "baseline", "settled_cny": 10.0}, {"arm": "vieg", "settled_cny": 4.2}]
    _write_jsonl(s1a / "receipts.jsonl", s1a_rec)
    _write_jsonl(s1a / "tasks.jsonl", s1a_tasks)
    _write_jsonl(s1a / "ipc.jsonl", s1a_ipc)
    _write_jsonl(s1a / "billing.jsonl", s1a_bill)
    (s1a / "trace.json").write_text(json.dumps({"tasks": [{"task_id": "t0"}]}), encoding="utf-8")
    (s1a / "env_meta.json").write_text(json.dumps({"cgroup": cg}), encoding="utf-8")
    (s1a / "summary.json").write_text(json.dumps({
        "suite": "1a", "duration_sec": 2100.0, "unique_tasks": 128,
        "baseline": {"calls": 2688, "prompt_tokens": 1612800, "total_tokens": 1666560, "prompt_bytes": 6451200, "accuracy": 1.0, "p95_ms": 109.0, "settled_cny": 10.0, "vec_hits": 0},
        "vieg": {"calls": 1280, "prompt_tokens": 256000, "total_tokens": 281600, "prompt_bytes": 1024000, "accuracy": 1.0, "p95_ms": 89.0, "settled_cny": 4.2, "vec_hits": 1536},
        "ipc": {"sent": 1536, "delivered": 1536, "delivery_rate": 1.0, "disconnect_recovery_rate": 1.0, "p95_ms": 2.0},
        "comparison": {
            "step_calls_delta_pct": -52.38, "tokens_delta_pct": -83.10,
            "per_call_prompt_tokens_delta_pct": -66.67, "per_call_prompt_bytes_delta_pct": -66.67,
            "settled_cny_ratio": 0.42, "settled_cny_delta_pct": -58.0, "stale_or_duplicate": 0,
            "vec_revalidations_passed": 1536, "vec_revalidations_failed": 0,
        },
    }), encoding="utf-8")

    # Suite 1B
    s1b = run_dir / "suite1b"
    _write_jsonl(s1b / "receipts.jsonl", [{"arm": "baseline", "total": 400} for _ in range(288)] + [{"arm": "vieg", "total": 400} for _ in range(180)])
    _write_jsonl(s1b / "tasks.jsonl", [{"arm": "baseline", "task_id": f"c{i}", "ok": True, "stale_or_duplicate": 0} for i in range(32)] + [{"arm": "vieg", "task_id": f"c{i}", "ok": True, "stale_or_duplicate": 0} for i in range(32)])
    _write_jsonl(s1b / "billing.jsonl", [{"arm": "baseline", "settled_cny": 2.0}, {"arm": "vieg", "settled_cny": 1.25}])
    (s1b / "env_meta.json").write_text(json.dumps({"cgroup": cg}), encoding="utf-8")
    (s1b / "summary.json").write_text(json.dumps({
        "suite": "1b", "unique_tasks": 32,
        "comparison": {"step_calls_delta_pct": -37.5, "tokens_delta_pct": -37.5, "settled_cny_ratio": 0.625, "stale_or_duplicate": 0, "epoch_invalidation_rejections": 16},
    }), encoding="utf-8")

    # Suite 2
    s2 = run_dir / "suite2"
    s2_rows = (
        [{"readers": 32, "arm": "sealed", "warmup": False, "status": "measured", "pss_bytes": int(52.5 * 2**20), "acl_denied": True, "context_sha256": EXPECTED_SHA256} for _ in range(4)]
        + [{"readers": 32, "arm": "copy", "warmup": False, "status": "measured", "pss_bytes": int(428.0 * 2**20), "acl_denied": True, "context_sha256": EXPECTED_SHA256} for _ in range(4)]
    )
    _write_jsonl(s2 / "runs.jsonl", s2_rows)
    (s2 / "summary.json").write_text(json.dumps({
        "targets": {"native_only": True, "readers_32_sealed_pss_mib": 52.5, "readers_32_rust_copy_pss_mib": 428.0, "sealed_vs_native_copy_saving_pct": 87.73},
    }), encoding="utf-8")

    # Suite 3A
    s3a = run_dir / "suite3a"
    evs = []
    for i in range(1080):
        detail = {"recovery_ms": 400.0} if i < 20 else {}
        if i == 0:
            detail.update({"expected_reuse": 60, "actual_reuse": 60, "attach_running": True})
        if i == 1:
            detail["require_manual"] = True
        evs.append({"idx": i + 1, "kind": "ev", "ok": True, "detail": detail})
    _write_jsonl(s3a / "events.jsonl", evs)
    _write_jsonl(s3a / "cpu_samples.jsonl", [{"cycle": 1, "baseline_cpu_ms": 100.0, "vieg_cpu_ms": 60.0}])
    (s3a / "env_meta.json").write_text(json.dumps({"cgroup": cg}), encoding="utf-8")
    (s3a / "summary.json").write_text(json.dumps({
        "v2_functional_only": True, "total_events": 1080, "committed_nodes_actual_reuse": 60,
        "attach_running_count": 1, "require_manual_count": 1,
        "duplicate_side_effects": 0, "duplicate_publishes": 0, "stale_results": 0, "unauthorized_accesses": 0,
        "crash_boundaries": {f"B{i}": 1 for i in range(1, 7)},
        "fault_classes": {f"F{i}": 1 for i in range(1, 6)},
        "recovery_latency_ms": {"p95": 400.0},
        "post_crash_efficiency": {"baseline_cpu_ms": 100.0, "vieg_cpu_ms": 60.0, "cpu_delta_pct": -40.0},
    }), encoding="utf-8")

    # Suite 3B
    s3b = run_dir / "suite3b"
    _write_jsonl(s3b / "step_recovery_receipts.jsonl", [{"arm": "baseline_post_crash", "total": 400} for _ in range(96)] + [{"arm": "vieg_post_crash", "total": 400} for _ in range(24)])
    _write_jsonl(s3b / "step_recovery_events.jsonl", [{"arm": "vieg", "wf_tag": f"w{i}", "recovered_ok": True, "expected_reuse": 3, "actual_reuse": 3, "duplicate_side_effect": 0} for i in range(24)])
    _write_jsonl(s3b / "billing.jsonl", [{"arm": "baseline", "settled_cny": 1.0}, {"arm": "vieg", "settled_cny": 0.4}])
    (s3b / "env_meta.json").write_text(json.dumps({"cgroup": cg}), encoding="utf-8")
    (s3b / "summary.json").write_text(json.dumps({
        "post_crash_step": {"baseline_calls": 96, "vieg_calls": 24, "calls_delta_pct": -75.0, "tokens_delta_pct": -75.0},
    }), encoding="utf-8")

    # Suite 4
    s4 = run_dir / "suite4"
    _write_jsonl(s4 / "part_a.jsonl", [
        {"policy": "joint2", "on_time": 220, "late": 2, "long_on_time": 45, "jain": 0.935},
        {"policy": "fifo", "on_time": 182, "late": 8, "long_on_time": 40, "jain": 0.85},
        {"policy": "edf", "on_time": 200, "late": 8, "long_on_time": 40, "jain": 0.88},
    ])
    _write_jsonl(s4 / "part_b.jsonl", [
        {"config": "no_cache", "on_time": 180, "cost_units": 1000.0},
        {"config": "full_vieg", "on_time": 260, "cost_units": 500.0},
    ])
    _write_jsonl(s4 / "part_c.jsonl", [{"kind": "structured", "ok": True} for _ in range(200)] + [{"kind": "fuzz", "ok": True} for _ in range(100)])
    _write_jsonl(s4 / "part_d.jsonl", [{"warmup": False, "arm": "no_sandbox", "wall_ms": 100.0}, {"warmup": False, "arm": "default_sandbox", "wall_ms": 100.5}])
    (s4 / "part_b_system_ablation.json").write_text(json.dumps({"replay_mode": "frozen_step5_trace", "trace_meta": {"trace_sha256": "abc123"}}), encoding="utf-8")
    (s4 / "env_meta.json").write_text(json.dumps({"cgroup": cg}), encoding="utf-8")
    (s4 / "summary.json").write_text(json.dumps({
        "part_a": {"policies": {"joint2": {"on_time": 220, "jain_mean": 0.935}}},
        "part_b": {"full_vs_no_cache": {"on_time_gain_pct": 44.44, "cost_delta_pct": -50.0}},
        "part_c": {"total_probes": 300},
        "part_d": {"overhead_pct": 0.5},
    }), encoding="utf-8")

    write_raw_sha256sums(run_dir)


class VerifyV2EvidenceTests(unittest.TestCase):
    def _build_fixture(self, tmp: Path):
        fb = tmp / "final-build"
        fb.mkdir(parents=True)
        b = fb / "aiosd"
        b.write_bytes(b"fake-aiosd")
        b_sha = hashlib.sha256(b"fake-aiosd").hexdigest()
        (fb / "SHA256SUMS").write_text(f"{b_sha}  aiosd\n", encoding="utf-8")
        prereg = _prereg_template({"aiosd": b_sha})
        _populate_valid_run(tmp / "repeat1")
        _populate_valid_run(tmp / "repeat2")
        return prereg

    def test_valid_raw_evidence_passes_full_audit(self):
        with TemporaryDirectory() as td:
            root = Path(td)
            prereg = self._build_fixture(root)
            rep = v2.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertTrue(rep["passed"], rep["failures"])
            self.assertEqual(rep["failures"], [])

    def test_catches_summary_tamper_diverging_from_raw(self):
        with TemporaryDirectory() as td:
            root = Path(td)
            prereg = self._build_fixture(root)
            s1_sum = root / "repeat1/suite1a/summary.json"
            data = json.loads(s1_sum.read_text())
            data["comparison"]["step_calls_delta_pct"] = -99.0
            s1_sum.write_text(json.dumps(data))
            write_raw_sha256sums(root / "repeat1")
            rep = v2.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertFalse(rep["passed"])
            self.assertTrue(any("step_calls_delta_pct" in f for f in rep["failures"]))

    def test_catches_missing_cgroup_envelope(self):
        with TemporaryDirectory() as td:
            root = Path(td)
            prereg = self._build_fixture(root)
            em = root / "repeat2/suite4/env_meta.json"
            em.write_text(json.dumps({"cgroup": {"cpu_max": "max 100000", "memory_max_bytes": 1073741824}}))
            write_raw_sha256sums(root / "repeat2")
            rep = v2.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertFalse(rep["passed"])
            self.assertTrue(any("cgroup cpu.max" in f for f in rep["failures"]))

    def test_catches_raw_hash_tamper(self):
        with TemporaryDirectory() as td:
            root = Path(td)
            prereg = self._build_fixture(root)
            (root / "repeat1/suite2/runs.jsonl").write_text("{}\n")
            rep = v2.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertFalse(rep["passed"])
            self.assertTrue(any("RAW_SHA256SUMS mismatch" in f for f in rep["failures"]))

    def test_catches_threshold_breach_and_host2_audit(self):
        with TemporaryDirectory() as td:
            root = Path(td)
            _populate_valid_run(root / "host2")
            prereg = _prereg_template({})
            rep_ok = v2.audit_directory(root / "host2", prereg, host2_only=True, skip_binary_files=True, skip_script_hash_check=True)
            self.assertTrue(rep_ok["passed"], rep_ok["failures"])

            # Breach per-call compression in suite1a and check preservation
            prereg2 = self._build_fixture(root / "full")
            prereg2["thresholds"]["suite2"]["max_sealed_pss_mib"] = 40.0
            rep_bad = v2.audit_directory(root / "full", prereg2, skip_script_hash_check=True)
            self.assertFalse(rep_bad["passed"])
            self.assertEqual(sum(1 for f in rep_bad["failures"] if "sealed_pss_mib" in f), 2)


if __name__ == "__main__":
    unittest.main()
