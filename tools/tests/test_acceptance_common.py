"""Counter-example tests for the shared Phase 6 helpers (unittest-summary parsing, credential hygiene, bindings)."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools import acceptance_common

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SUMMARY_OK = "test_a (tests.test_x.A.test_a) ... ok\ntest_b (tests.test_x.A.test_b) ... ok\n----\nRan 2 tests in 0.010s\n\nOK\n"
SUMMARY_SKIPPED = "Ran 111 tests in 1.5s\n\nOK (skipped=1)\n"
SUMMARY_FAILED = "Ran 3 tests in 0.5s\n\nFAILED (failures=1, errors=2, skipped=1)\n"


class UnittestSummaryTests(unittest.TestCase):
    def test_correct_ok_summary(self):
        summary = acceptance_common.parse_unittest_summary(SUMMARY_OK)
        self.assertEqual((summary["ran"], summary["status"], summary["failures"], summary["errors"]), (2, "OK", 0, 0))
        self.assertEqual(summary["verdict_lines"]["ok"], 2)
        self.assertEqual(acceptance_common.unittest_verdict(summary, min_tests=2), (True, []))

    def test_skipped_count_comes_from_status_line(self):
        summary = acceptance_common.parse_unittest_summary(SUMMARY_SKIPPED)
        self.assertEqual((summary["ran"], summary["status"], summary["skipped"]), (111, "OK", 1))
        ok, reasons = acceptance_common.unittest_verdict(summary, min_tests=111)
        self.assertFalse(ok)
        self.assertTrue(any("skipped=1" in reason for reason in reasons))
        self.assertTrue(acceptance_common.unittest_verdict(summary, min_tests=111, allow_skipped=True)[0])

    def test_failed_summary(self):
        summary = acceptance_common.parse_unittest_summary(SUMMARY_FAILED)
        self.assertEqual((summary["failures"], summary["errors"], summary["skipped"]), (1, 2, 1))
        ok, reasons = acceptance_common.unittest_verdict(summary, min_tests=1)
        self.assertFalse(ok)
        self.assertEqual(len(reasons), 4)  # status, failures, errors and skipped are each reported

    def test_too_few_tests_is_not_a_pass(self):
        summary = acceptance_common.parse_unittest_summary("Ran 110 tests in 1.0s\n\nOK\n")
        ok, reasons = acceptance_common.unittest_verdict(summary, min_tests=111)
        self.assertFalse(ok)
        self.assertIn("ran 110 tests, expected at least 111", reasons)

    def test_tampered_or_missing_summary_lines(self):
        self.assertEqual(acceptance_common.parse_unittest_summary("")["status"], None)
        self.assertIsNone(acceptance_common.parse_unittest_summary("Ran 5 tests\n")["ran"])
        self.assertEqual(acceptance_common.parse_unittest_summary("Ran 0 tests in 0.0s\n\nNO TESTS RAN\n")["status"], "NO_TESTS_RAN")
        self.assertEqual(acceptance_common.parse_unittest_summary("Ran 5 tests in 1s\n\nOK")["ran"], 5)
        ok, reasons = acceptance_common.unittest_verdict(acceptance_common.parse_unittest_summary("noise only\n"), min_tests=1)
        self.assertFalse(ok)
        self.assertEqual(len(reasons), 2)

    def test_interleaved_logs_do_not_break_counts(self):
        text = "test_a (tests.test_x.A.test_a) ... log line\nmore log\nok\nRan 1 test in 0.1s\n\nOK\n"
        summary = acceptance_common.parse_unittest_summary(text)
        self.assertEqual((summary["ran"], summary["status"]), (1, "OK"))
        self.assertTrue(acceptance_common.unittest_verdict(summary, min_tests=1)[0])


class CredentialHygieneTests(unittest.TestCase):
    def test_correct_scrub_keeps_harmless_variables(self):
        env, removed = acceptance_common.scrubbed_env(
            {"PATH": "/usr/bin", "AIOS_BACKEND": "rust", "AIOS_TEST_CGROUP_ROOT": "/sys/fs/cgroup/x",
             "TOKENIZERS_PARALLELISM": "false", "DEEPSEEK_API_KEY": "secret-value", "GITHUB_TOKEN": "t", "MY_PASSWORD": "p"},
            {"AIOS_BACKEND": "python"})
        self.assertEqual(removed, ["DEEPSEEK_API_KEY", "GITHUB_TOKEN", "MY_PASSWORD"])
        self.assertNotIn("DEEPSEEK_API_KEY", env)
        self.assertEqual(env["AIOS_BACKEND"], "python")
        self.assertEqual(env["TOKENIZERS_PARALLELISM"], "false")

    def test_credential_variable_cannot_be_injected(self):
        with self.assertRaises(ValueError):
            acceptance_common.scrubbed_env({}, {"OPENAI_API_KEY": "x"})

    def test_findings_are_shapes_only(self):
        text = "prefix sk-" + "a" * 30 + " suffix\n-----BEGIN OPENSSH PRIVATE KEY-----\n"
        findings = acceptance_common.credential_findings(text)
        self.assertEqual([item["kind"] for item in findings], ["api_key", "private_key"])
        self.assertTrue(all("a" * 10 not in item["shape"] for item in findings))
        self.assertEqual(acceptance_common.credential_findings("sk-short and plain text\n"), [])

    def test_tampered_file_is_redacted_in_place(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "log.txt"
            path.write_text("call ok\nkey sk-" + "b" * 24 + "\n", encoding="utf-8")
            report = acceptance_common.scan_and_redact([path, Path(tmp) / "missing.txt"])
            self.assertEqual((report["files_scanned"], report["findings"]), (1, 1))
            self.assertEqual(report["files_with_findings"], [str(path)])
            self.assertNotIn("b" * 10, path.read_text(encoding="utf-8"))
            self.assertIn("<REDACTED api_key>", path.read_text(encoding="utf-8"))


class BindingTests(unittest.TestCase):
    def test_correct_git_binding(self):
        binding = acceptance_common.git_binding(PROJECT_ROOT)
        self.assertRegex(binding["git_commit"] or "", r"^[0-9a-f]{40}$")
        self.assertIsNone(binding["git_error"])
        self.assertIsInstance(binding["git_dirty"], bool)

    def test_non_git_directory_reports_error_not_a_commit(self):
        with tempfile.TemporaryDirectory() as tmp:
            binding = acceptance_common.git_binding(tmp)
            self.assertIsNone(binding["git_commit"])
            self.assertIsNotNone(binding["git_error"])

    def test_backend_probe_reports_the_real_selection(self):
        env, _ = acceptance_common.scrubbed_env(extra={"AIOS_BACKEND": "python"})
        self.assertEqual(acceptance_common.resolve_backend(env, PROJECT_ROOT)["selected_backend"], "python")
        rust = acceptance_common.resolve_backend(dict(env, AIOS_BACKEND="rust"), PROJECT_ROOT)
        self.assertTrue(rust["selected_backend"] == "rust" or "_aios_native" in (rust["error"] or ""))
        bogus = acceptance_common.resolve_backend(dict(env, AIOS_BACKEND="bogus"), PROJECT_ROOT)
        self.assertIsNone(bogus["selected_backend"])
        self.assertIn("AIOS_BACKEND", bogus["error"])


class CgroupParserTests(unittest.TestCase):
    def test_correct_parsers(self):
        self.assertEqual(acceptance_common.parse_cpu_stat("usage_usec 12\nnr_periods 3\nnr_throttled 1\nthrottled_usec 9\n"),
                         {"usage_usec": 12, "nr_periods": 3, "nr_throttled": 1, "throttled_usec": 9})
        self.assertEqual(acceptance_common.parse_memory_events("low 0\nmax 4\noom 2\noom_kill 2\n"),
                         {"low": 0, "max": 4, "oom": 2, "oom_kill": 2})
        self.assertEqual(acceptance_common.parse_pids_events("max 7\nlocal 0\n"), {"max": 7, "local": 0})
        self.assertEqual(acceptance_common.parse_cgroup_events("populated 1\nfrozen 0\n"), {"populated": 1, "frozen": 0})

    def test_garbage_never_raises(self):
        for text in ("", "abc", "key", "a b c", "x -1\ny 1.5"):
            self.assertEqual(acceptance_common.parse_cpu_stat(text), {})
        self.assertEqual(acceptance_common.parse_cgroup_keyvals("a b\nc\n\n d e "), {"a": "b", "c": "", "d": "e"})


class ProcessHelperTests(unittest.TestCase):
    def test_run_logged_captures_exit_code_and_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "step.log"
            record = acceptance_common.run_logged([sys.executable, "-c", "import sys; print('out'); sys.exit(3)"],
                                                  env=dict(os.environ), log_path=log)
            self.assertEqual((record["exit_code"], record["timed_out"]), (3, False))
            self.assertIn("out", log.read_text(encoding="utf-8"))

    def test_subcommand_timeout_kills_the_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            start = time.monotonic()
            record = acceptance_common.run_logged([sys.executable, "-c", "import time; time.sleep(60)"],
                                                  env=dict(os.environ), log_path=Path(tmp) / "slow.log", timeout=1)
            self.assertTrue(record["timed_out"])
            self.assertLess(time.monotonic() - start, 30)

    def test_json_round_trip_and_broken_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "nested" / "report.json"
            acceptance_common.write_json(path, {"b": 1, "a": [1, 2], "t": "中文"})
            self.assertEqual(acceptance_common.read_json(path), {"b": 1, "a": [1, 2], "t": "中文"})
            self.assertEqual(acceptance_common.sha256_file(path), acceptance_common.sha256_bytes(path.read_bytes()))
            path.write_text("{not json", encoding="utf-8")
            with self.assertRaises(ValueError):
                acceptance_common.read_json(path)

    def test_bash_is_resolved(self):
        bash = acceptance_common.find_bash()
        if bash:
            self.assertTrue(Path(bash).is_file())
            self.assertNotIn("system32", bash.lower())
        else:
            self.skipTest("no bash available on this machine")

    def test_utc_now_format(self):
        self.assertRegex(acceptance_common.utc_now(), r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


if __name__ == "__main__":
    unittest.main()
