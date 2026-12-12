"""Run with python -m unittest benchmarks_v2.nn.jobs.test_paired_judge."""
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from aios.tool import engineering


def _write_suites(root, public_source, hidden_source=None):
    tests = root / "tests"
    tests.mkdir()
    (tests / "test_public.py").write_text(public_source)
    (tests / "test_hidden.py").write_text(hidden_source or (
        "import unittest\nclass Hidden(unittest.TestCase):\n"
        "    def test_ok(self): self.assertTrue(True)\n"
    ))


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
        from runtime.engineering_protocol import stable_context
        with patch.dict(os.environ, AIOS_NN_DISABLE="B5"):
            baseline = engineering.run_multifile_check(engineering.ORDER_SERVICE_REFERENCE_FIX)
        stats = {}
        with patch.object(engineering.subprocess, "run", side_effect=AssertionError("supervisor launched")):
            result = engineering.run_multifile_check(engineering.ORDER_SERVICE_REFERENCE_FIX, stats=stats)
        self.assertTrue(result["success"])
        self.assertNotIn("stats", result)
        self.assertNotIn("suites", result)
        self.assertNotIn("launch_cpu_us", result)
        self.assertNotIn("children_cpu_us", result)
        self.assertNotIn("self_total_cpu_us", result)
        self.assertEqual(stats["supervisor_boot_us"], 0.0)
        self.assertEqual(len(stats["fork_call_parent_us"]), 2)
        self.assertEqual(len(stats["suite_us"]), 2)
        self.assertGreaterEqual(stats["fork_call_parent_us"][0], 0)
        self.assertGreaterEqual(stats["fork_call_parent_us"][1], 0)
        self.assertGreaterEqual(stats["suite_us"][0], 0)
        self.assertGreaterEqual(stats["suite_us"][1], 0)
        self.assertEqual(stats["resolution"], "us")
        self.assertNotIn("fork_parent_us", stats)
        self.assertNotEqual(result["public"]["evaluator_pid"], result["heldout"]["evaluator_pid"])
        self.assertEqual(stable_context(result), stable_context(baseline))

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_forked_suite_cwd_and_sys_argv(self):
        source = (
            "import json, os, sys, unittest\n"
            "class Context(unittest.TestCase):\n"
            "    def test_context(self):\n"
            "        with open('context.json', 'w') as stream:\n"
            "            json.dump({'cwd': os.getcwd(), 'argv': sys.argv}, stream)\n"
        )
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source)
            public, hidden = engineering._run_order_suites(path, 2)
            self.assertTrue(public["success"], public["log"])
            self.assertTrue(hidden["success"], hidden["log"])
            context = json.loads((path / "context.json").read_text())
            self.assertEqual(context["cwd"], str(path.resolve()))
            self.assertEqual(context["argv"], ["-c", str((path / "tests").resolve()), "test_public.py"])

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_sys_stdout_redirection_does_not_leak_child_output(self):
        source = (
            "import os, sys, unittest\n"
            "print('PRINT_LEAK', flush=True)\n"
            "os.write(1, b'FD1_LEAK\\n')\n"
            "os.write(2, b'FD2_LEAK\\n')\n"
            "sys.__stdout__.write('RAW_STDOUT_LEAK\\n')\n"
            "sys.__stdout__.flush()\n"
            "sys.__stderr__.write('RAW_STDERR_LEAK\\n')\n"
            "sys.__stderr__.flush()\n"
            "class Output(unittest.TestCase):\n"
            "    def test_ok(self): self.assertTrue(True)\n"
        )
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source)
            log_path = path / "worker.log"
            with log_path.open("w") as worker_log, patch.object(sys, "__stdout__", worker_log), patch.object(sys, "__stderr__", worker_log):
                public, hidden = engineering._run_order_suites(path, 2)
            self.assertTrue(public["success"], public["log"])
            self.assertTrue(hidden["success"], hidden["log"])
            self.assertEqual(log_path.read_text(), "")
            self.assertIn("PRINT_LEAK", public["log"])
            self.assertIn("RAW_STDOUT_LEAK", public["log"])
            self.assertIn("RAW_STDERR_LEAK", public["log"])

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_parent_hard_timeout_marks_both_suites_timed_out(self):
        source = (
            "import signal, time, unittest\n"
            "signal.signal(signal.SIGALRM, signal.SIG_IGN)\n"
            "time.sleep(0.5)\n"
            "class Slow(unittest.TestCase):\n"
            "    def test_never_finishes(self): self.assertTrue(True)\n"
        )
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source, source)
            original_cwd = os.getcwd()
            real_fork_one = engineering._fork_one_suite
            child_pids = []

            def record_fork(*args, **kwargs):
                result = real_fork_one(*args, **kwargs)
                child_pids.append(result[0])
                return result

            started = time.monotonic()
            with patch.object(engineering, "_fork_one_suite", side_effect=record_fork):
                public, hidden = engineering._run_order_suites(path, 0.05)
            elapsed = time.monotonic() - started
            self.assertTrue(public["timed_out"])
            self.assertTrue(hidden["timed_out"])
            self.assertFalse(public["success"] or hidden["success"])
            self.assertGreaterEqual(elapsed, 0.08)
            self.assertLess(elapsed, 0.45)
            self.assertEqual(os.getcwd(), original_cwd)
            self.assertEqual(len(child_pids), 2)
            for pid in child_pids:
                with self.assertRaises(ChildProcessError):
                    os.waitpid(pid, os.WNOHANG)

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_alarm_after_wait4_reap_cannot_kill_recycled_pid(self):
        source = "import unittest\nclass Fast(unittest.TestCase):\n    def test_ok(self): self.assertTrue(True)\n"
        real_fork_one = engineering._fork_one_suite
        real_read_receipts = engineering._read_forked_receipts
        real_wait4 = os.wait4
        real_kill = os.kill
        child_pids = []
        killed_pids = []
        alarm_fired = False

        def record_fork(*args, **kwargs):
            result = real_fork_one(*args, **kwargs)
            child_pids.append(result[0])
            return result

        def wait4_then_pending_alarm(pid, options):
            nonlocal alarm_fired
            result = real_wait4(pid, options)
            if options & os.WNOHANG and result[0] == pid and not alarm_fired:
                alarm_fired = True
                # SIGALRM is blocked across wait4 + registration. It becomes
                # pending here and must be delivered only after `reaped`.
                real_kill(os.getpid(), signal.SIGALRM)
            return result

        def record_kill(pid, sig):
            if pid != os.getpid():
                killed_pids.append(pid)
            return real_kill(pid, sig)

        def read_after_children_exit(children, deadline):
            # Make the race deterministic: both children are zombies before
            # the first wait4, but remain unreaped so the alarm can pending.
            for pid, _ in children:
                while True:
                    if time.monotonic() >= deadline:
                        raise engineering._PairedJudgeTimeout()
                    if os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None:
                        break
                    time.sleep(.001)
            return real_read_receipts(children, deadline)

        stats = {}
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source, source)
            with patch.object(engineering, "_fork_one_suite", side_effect=record_fork), \
                    patch.object(engineering, "_read_forked_receipts", side_effect=read_after_children_exit), \
                    patch.object(engineering.os, "wait4", side_effect=wait4_then_pending_alarm), \
                    patch.object(engineering.os, "kill", side_effect=record_kill):
                public, hidden = engineering._run_order_suites(path, 2, stats)
            self.assertTrue(alarm_fired)
            self.assertTrue(public["timed_out"] and hidden["timed_out"])
            self.assertEqual(len(child_pids), 2)
            self.assertNotIn(child_pids[0], killed_pids)
            self.assertEqual(len(stats["suite_us"]), 2)
            for pid in child_pids:
                with self.assertRaises(ChildProcessError):
                    os.waitpid(pid, os.WNOHANG)

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_signal_without_receipt_becomes_failure_receipt(self):
        source = "import os, signal\nos.kill(os.getpid(), signal.SIGKILL)\n"
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source)
            public, hidden = engineering._run_order_suites(path, 2)
            self.assertFalse(public["success"])
            self.assertEqual(public["exit_code"], -signal.SIGKILL)
            self.assertEqual(public["tests_run"], 0)
            self.assertEqual(public["details"], [])
            self.assertTrue(hidden["success"])

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_first_fork_blocking_falls_back_to_independent_subprocesses(self):
        stats = {}
        with patch.object(engineering.os, "fork", side_effect=BlockingIOError()), \
                patch.object(engineering, "_run_unittest_file_in_subprocess", side_effect=[{"suite": "public"}, {"suite": "hidden"}]) as run:
            public, hidden = engineering._run_order_suites(Path("/unused"), 1, stats)
        self.assertEqual(public, {"suite": "public"})
        self.assertEqual(hidden, {"suite": "hidden"})
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args_list[0].args, (Path("/unused"), "tests/test_public.py"))
        self.assertEqual(run.call_args_list[1].args, (Path("/unused"), "tests/test_hidden.py"))
        self.assertTrue(all(call.kwargs["stats"] is stats for call in run.call_args_list))

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_first_fork_blocking_runs_real_subprocess_fallback(self):
        source = "import unittest\nclass Public(unittest.TestCase):\n    def test_ok(self): self.assertTrue(True)\n"
        stats = {}
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source)
            with patch.object(engineering.os, "fork", side_effect=BlockingIOError()) as fork:
                public, hidden = engineering._run_order_suites(path, 2, stats)
            fork.assert_called_once()
            self.assertTrue(public["success"], public["log"])
            self.assertTrue(hidden["success"], hidden["log"])
            self.assertEqual(public["tests_run"], 1)
            self.assertEqual(hidden["tests_run"], 1)
            self.assertNotIn("evaluator_pid", public)
            self.assertNotIn("evaluator_pid", hidden)
            self.assertEqual(len(stats["suite_us"]), 2)

    @unittest.skipUnless(sys.platform == "linux", "Linux fork evaluator")
    @patch.dict(os.environ, AIOS_NN_DISABLE="")
    def test_second_fork_failure_propagates_and_reaps_first_child(self):
        source = "import unittest\nclass Public(unittest.TestCase):\n    def test_ok(self): self.assertTrue(True)\n"
        real_fork = os.fork
        first_pids = []

        def fail_second_fork():
            if first_pids:
                raise BlockingIOError("second fork blocked")
            pid = real_fork()
            first_pids.append(pid)
            return pid

        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            _write_suites(path, source)
            with patch.object(engineering.os, "fork", side_effect=fail_second_fork):
                with self.assertRaises(BlockingIOError):
                    engineering._run_order_suites(path, 2)
            self.assertEqual(len(first_pids), 1)
            with self.assertRaises(ChildProcessError):
                os.waitpid(first_pids[0], os.WNOHANG)

    @unittest.skipUnless(sys.platform == "linux", "Linux subprocess fallback")
    @patch.dict(os.environ, AIOS_NN_DISABLE="B5")
    def test_b5_disable_uses_independent_subprocesses(self):
        stats = {}
        with patch.object(engineering, "_run_forked_order_suites", side_effect=AssertionError("fork path used")), \
                patch.object(engineering, "_run_unittest_file_in_subprocess", side_effect=[{"suite": "public"}, {"suite": "hidden"}]) as run:
            public, hidden = engineering._run_order_suites(Path("/unused"), 1, stats)
        self.assertEqual((public, hidden), ({"suite": "public"}, {"suite": "hidden"}))
        self.assertEqual(run.call_count, 2)
        self.assertTrue(all(call.kwargs["stats"] is stats for call in run.call_args_list))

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
