"""Synthetic receipt validation only. No affinity, cgroup or NN requirement."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import urgent_floor as floor


def receipts():
    tasks = {}
    refs = {}
    for i, name in enumerate(floor.JOBS):
        refs[name] = dict(name=name, checksum=name, process_cpu_ns=1)
        tasks[name] = dict(name=name, checksum=name, pid=10+i%4, affinity=[0, 1],
                           submitted_ns=110, started_ns=115, finished_ns=120,
                           process_cpu_ns=5, callback_ns=100+floor.SLO_NS+i+1)
    return dict(tasks=tasks, reference=refs, warm_pids=[10, 11, 12, 13],
                shared_cpu_affinity=[0, 1], released_ns=100,
                workflow_return_ns=100+floor.SLO_NS+200)


class TestUrgentFloor(unittest.TestCase):
    def test_cpu_only_and_callback_boundary(self):
        row = receipts()
        summary = floor.summarize(row)
        self.assertEqual(summary["p95_ns"], floor.SLO_NS + 16)
        self.assertEqual(summary["checksum_cpu_ns"], 80)
        self.assertEqual(summary["compute_only_ns_at_measured_cpu"], 40)
        self.assertEqual(summary["cpu_budget_ns"], 400_000_000)
        self.assertEqual(summary["urgent_slo_jobs"], 16)
        self.assertEqual(summary["urgent_slo_hits"], 0)
        self.assertIsNone(summary["jain_index"])
        row["tasks"]["urgent-00"]["callback_ns"] = 100 + floor.SLO_NS
        summary = floor.summarize(row)
        self.assertEqual(summary["urgent_slo_hits"], 1)
        self.assertEqual(summary["jain_index"], .25)

    def test_missing_tampered_or_misplaced_receipts_fail(self):
        row = receipts()
        del row["tasks"]["urgent-15"]
        with self.assertRaises(ValueError):
            floor.summarize(row)
        for key, value in (("checksum", "wrong"), ("pid", 999), ("affinity", [1, 2]),
                           ("callback_ns", 114), ("process_cpu_ns", 0)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                row = receipts()
                row["tasks"]["urgent-04"][key] = value
                floor.summarize(row)
