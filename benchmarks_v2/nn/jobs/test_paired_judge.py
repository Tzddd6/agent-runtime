"""Run with python -m unittest benchmarks_v2.nn.jobs.test_paired_judge."""
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from aios.tool import engineering


class IsolatedSuites(unittest.TestCase):
    def test_process_identity_is_receipt_only(self):
        from runtime.engineering_protocol import stable_context
        original = {"public": {"failed": 2, "evaluator_pid": 1001},
                    "nested": [{"evaluator_pid": 1002, "tests_run": 2}]}
        public_view = stable_context(original)
        self.assertEqual(public_view, {"public": {"failed": 2}, "nested": [{"tests_run": 2}]})
        self.assertEqual(original["public"]["evaluator_pid"], 1001)
        self.assertEqual(original["nested"][0]["evaluator_pid"], 1002)
        self.assertEqual(stable_context(public_view), public_view)

    def test_same_work_and_verdict_with_and_without_preload(self):
        for switches in ("B5", ""):
            with self.subTest(switches=switches), patch.dict(os.environ, AIOS_NN_DISABLE=switches):
                failing = engineering.run_multifile_check(engineering.ORDER_SERVICE_FILES)
                passing = engineering.run_multifile_check(engineering.ORDER_SERVICE_REFERENCE_FIX)
                self.assertFalse(failing["success"])
                self.assertTrue(passing["success"])
                for result in (failing, passing):
                    self.assertTrue(result["tests_intact"])
                    self.assertEqual(result["public"]["tests_run"], 3)
                    self.assertEqual(result["heldout"]["tests_run"], 2)
                    self.assertNotIn("details", result["heldout"])
                    self.assertNotIn("log", result["heldout"])
                    if not switches and sys.platform == "linux":
                        self.assertNotEqual(result["public"]["evaluator_pid"], result["heldout"]["evaluator_pid"])
                self.assertEqual(failing["test_hashes"], passing["test_hashes"])

    @unittest.skipUnless(sys.platform == "linux", "Linux fork supervisor")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_cpu_stats_are_receipt_only(self):
        stats = {}
        result = engineering.run_multifile_check(engineering.ORDER_SERVICE_REFERENCE_FIX, stats=stats)
        self.assertTrue(result["success"])
        self.assertNotIn("stats", result)
        self.assertNotIn("suites", result)
        self.assertIn("supervisor_boot_us", stats)
        self.assertEqual(len(stats["fork_parent_us"]), 2)
        self.assertEqual(len(stats["suite_us"]), 2)
        self.assertGreaterEqual(stats["supervisor_boot_us"], 0)

    @unittest.skipUnless(sys.platform == "linux", "Linux fork supervisor")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_no_inherited_user_state_and_timeouts_fail_closed(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            (path / "tests").mkdir()
            public = path / "tests" / "test_public.py"
            hidden = path / "tests" / "test_hidden.py"
            public.write_text("import unittest, builtins\nclass Public(unittest.TestCase):\n"
                              "    def test_mutate(self): builtins.marker = True\n")
            hidden.write_text("import unittest, builtins\nclass Hidden(unittest.TestCase):\n"
                              "    def test_fresh(self): self.assertFalse(hasattr(builtins,'marker'))\n")
            a, b = engineering._run_order_suites(path, 5)
            self.assertTrue(a["success"] and b["success"])
            self.assertNotEqual(a["evaluator_pid"], b["evaluator_pid"])
            public.write_text("import time\ntime.sleep(3)\n")
            a, b = engineering._run_order_suites(path, 0.7)
            self.assertTrue(a["timed_out"])
            self.assertFalse(a["success"])
            self.assertTrue(b["success"])
            public.write_text("import unittest\n")
            a, b = engineering._run_order_suites(path, 5)
            self.assertFalse(a["success"])
            self.assertEqual(a["tests_run"], 0)
            self.assertTrue(b["success"])
