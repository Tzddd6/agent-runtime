import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import py_coldstart as cold


class AggregationTests(unittest.TestCase):
    def test_percentiles_linear_interpolation(self):
        self.assertEqual(cold.percentile([1, 2, 3, 4], 50), 2.5)
        self.assertAlmostEqual(cold.percentile([1, 2, 3, 4], 95), 3.85)
        self.assertAlmostEqual(cold.percentile([1, 2, 3, 4], 99), 3.97)
        self.assertIsNone(cold.percentile([], 95))
        self.assertEqual(cold.percentile([7], 99), 7.0)

    def test_aggregation_and_failed_round_retention(self):
        samples = [
            {"round": 1, "cpu_ms": 10.0, "error": None},
            {"round": 2, "cpu_ms": 30.0, "error": None},
            {"round": 3, "cpu_ms": None, "error": "child exited 1",
             "returncode": 1, "stderr": "kept"},
        ]
        result = cold.aggregate(samples)
        self.assertEqual(result["attempts"], 3)
        self.assertEqual(result["successful_rounds"], 2)
        self.assertEqual(result["failed_rounds"], 1)
        self.assertEqual(result["median"], 20.0)
        self.assertEqual(result["p95"], 29.0)
        self.assertEqual(result["raw_samples"], samples)
        self.assertIn("1/3", result["error"])
        self.assertIsNotNone(result["failures"][0])

    def test_all_failed_is_none_not_zero(self):
        result = cold.aggregate([{"round": 1, "cpu_ms": None, "error": "boom"}])
        for key in ("median", "p95", "p99", "mean", "min", "max"):
            self.assertIsNone(result[key])
        self.assertEqual(result["failed_rounds"], 1)


class FormulaTests(unittest.TestCase):
    def setUp(self):
        self.cases = {}
        for key in cold.CASE_IDS:
            final = ({"parent_total_ms": 10.0, "parent_system_ms": 10.0}
                     if key.startswith("C12") else 0.01)
            self.cases[key] = {"id": key, "median": 10.0, "error": None,
                               "raw_samples": [{"error": None, "final": final}]}

    def test_synthetic_formulas_and_fork_increment(self):
        self.cases["C8"]["median"] = 20.0
        self.cases["C9"]["median"] = 999.0  # total cold CPU must not enter G1
        self.cases["C12_zip"]["raw_samples"][0]["final"] = {
            "parent_total_ms": 200.0, "parent_system_ms": 2.0}
        self.cases["C12_judge"]["raw_samples"][0]["final"] = {
            "parent_total_ms": 300.0, "parent_system_ms": 3.0}
        result = cold.compute_formulas(self.cases, {
            "supervisor_boot_us": 40000, "fork_parent_us": [1000, 2000]})
        self.assertAlmostEqual(result["fork_increment_us"], 60.0)
        self.assertEqual(result["formula_inputs"]["C9"], 10.0)
        self.assertAlmostEqual(result["G1_zip_net"], 9.92)
        self.assertEqual(result["G2_p2_net"], 40000 + 3000 - 10000 - 60)
        self.assertAlmostEqual(result["G3_judge_net"], 9.94)
        self.assertAlmostEqual(result["G3_after_R1"], 19.94)
        self.assertEqual(result["P6_upper_bound"], 10.0)
        self.assertEqual(result["external_judge_total"], 30.0)
        result = cold.compute_formulas(self.cases, {
            "supervisor_boot_us": 40000, "fork_parent_us": [1000, 2000]}, 123.0)
        self.assertEqual(result["fork_increment_us"], 123.0)
        self.assertEqual(result["fork_increment_source"], "CLI --fork-increment-us")

    def test_missing_or_failed_operands_stay_none(self):
        self.cases["C8"] = {"median": None, "error": "setup failed"}
        self.cases["C12_judge"]["error"] = "round failed"
        result = cold.compute_formulas(self.cases)
        self.assertIsNone(result["G1_zip_net"])
        self.assertIsNone(result["G2_p2_net"])
        self.assertIsNone(result["G3_judge_net"])
        self.assertTrue(any("M2 JSON not supplied" in e for e in result["unavailable_errors"]))
        self.assertTrue(any("C8" in e for e in result["unavailable_errors"]))

    def test_invalid_m2_values(self):
        for m2 in ({}, {"supervisor_boot_us": "bad", "fork_parent_us": [1]},
                   {"supervisor_boot_us": 1, "fork_parent_us": []}):
            with self.subTest(m2=m2):
                result = cold.compute_formulas(self.cases, m2)
                self.assertIsNone(result["G2_p2_net"])
                self.assertTrue(result["unavailable_errors"])


class OutputAndIdentityTests(unittest.TestCase):
    def test_output_refuses_formal_and_requires_new_child(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            with self.assertRaisesRegex(ValueError, "formal"):
                cold.validate_output_root(base / "formal")
            with self.assertRaisesRegex(ValueError, "formal"):
                cold.create_output_dir(base / "formal" / "nested", "m3")
            root = cold.validate_output_root(base / "diagnostic")
            first = cold.create_output_dir(root, "m3")
            second = cold.create_output_dir(root, "m3")
            self.assertNotEqual(first, second)
            self.assertTrue(first.is_dir())
            self.assertEqual(first.parent, root)
            with self.assertRaisesRegex(ValueError, "invalid label"):
                cold.create_output_dir(root, "../escape")

    def test_identity_uses_real_interpreter(self):
        identity = cold.interpreter_identity(cold.sys.executable)
        self.assertNotIn("error", identity)
        self.assertEqual(len(identity["sha256"]), 64)
        self.assertIn("Python", identity["version"])
        self.assertTrue(identity["platform"])
        self.assertEqual(identity["version_exit_code"], 0)

    def test_failed_run_retains_sample(self):
        command = [cold.sys.executable, "-c", "import sys; sys.exit(3)"]
        case = {"command": command, "cwd": ".", "env": {"PATH": "/usr/bin:/bin"}}
        result = cold.run_case("C14_public", case, 1, 5)
        self.assertEqual(result["failed_rounds"], 1)
        self.assertIsNone(result["median"])
        self.assertEqual(result["raw_samples"][0]["returncode"], 3)
        self.assertIn("exited 3", result["raw_samples"][0]["error"])
        self.assertEqual(len(result["command_sha256"]), 64)

    def test_c14_exact_command_has_no_instrumentation_requirement(self):
        command = [cold.sys.executable, "-I", "-S", "-B", "-c",
                   "import sys, unittest; sys.path.insert(0,'.'); "
                   "unittest.main(module='suite',verbosity=2)"]
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            (work / "suite.py").write_text(
                "import unittest\nclass T(unittest.TestCase):\n"
                "    def test_ok(self): self.assertEqual(2+2, 4)\n")
            for name in ("pricing.py", "refunds.py", "shipping.py"):
                (work / name).write_text("# trusted empty fixture\n")
            case = {"command": command, "cwd": work, "template_dir": work,
                    "env": {"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"}}
            result = cold.run_case("C14_public", case, 1, 5)
            self.assertIsNone(result["error"])
            self.assertGreaterEqual(result["successful_rounds"], 1)
            self.assertEqual(result["raw_samples"][0]["returncode"], 0)


class ProductionContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(__file__).resolve().parents[2]
        cls.production = cold.extract_production(cls.root)
        cls.temporary = tempfile.TemporaryDirectory()
        cls.work = Path(cls.temporary.name)
        cls.module, cls.c3_dir = cold.prepare_fixtures(cls.work, cls.production)
        cls.cases = cold.build_cases(cold.sys.executable, cls.root, cls.work,
                                     cls.production, None, cls.c3_dir)

    @classmethod
    def tearDownClass(cls):
        cls.temporary.cleanup()

    def source(self, case_id):
        command = self.cases[case_id]["command"]
        return command[command.index("-c") + 1]

    def test_c1_c2_exact_bare_commands(self):
        self.assertEqual(self.source("C1"), "pass")
        self.assertEqual(self.source("C2"), "pass")
        self.assertEqual(self.cases["C1"]["command"][1:6], ["-I", "-S", "-B", "-X", "utf8"])
        self.assertEqual(self.cases["C2"]["command"][1:5], ["-S", "-B", "-X", "utf8"])

    def test_c8_exact_production_verifier(self):
        archive = self.work / "fixture.zip"
        archive.write_bytes(b"fixture")
        cases = cold.build_cases(cold.sys.executable, self.root, self.work,
                                 self.production, archive, self.c3_dir, "wf")
        command = cases["C8"]["command"]
        self.assertEqual(command[command.index("-c") + 1], self.production["verify"])
        self.assertNotIn("__M3_CPU__", command[command.index("-c") + 1])
        self.assertNotIn("C8", self.cases)

    def test_main_branch_r1_engineering_is_extractable(self):
        roots = (Path(__file__).resolve().parents[2], Path(__file__).resolve().parents[4])
        main_root = next((root for root in roots
                          if (root / "aios/tool/engineering.py").is_file()
                          and (root / "benchmarks_v2/nn/n3_parallel.py").is_file()), None)
        if main_root is None:
            self.skipTest("merged main worktree is not available")
        production = cold.extract_production(main_root)
        self.assertEqual(production["preload_schema"], "r1-top-level-imports")
        self.assertEqual(production["preload_source"],
                         "engineering.py::executable-top-level-imports")
        preload = production["judge_preload"]
        for statement in ("import io", "import json", "import os", "import signal",
                          "import subprocess", "import sys", "import time", "import unittest"):
            self.assertIn(statement, preload)
        self.assertIn("from aios.backend import native_extension", preload)
        self.assertNotIn("import pathlib", preload)  # TYPE_CHECKING-only in R1
        self.assertNotIn("_PAIRED_JUDGE", preload)
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            _, c3_dir = cold.prepare_fixtures(work, production)
            cases = cold.build_cases(cold.sys.executable, main_root, work,
                                     production, None, c3_dir)
            c4_source = cases["C4"]["command"][cases["C4"]["command"].index("-c") + 1]
            c12_source = cases["C12_judge"]["command"][
                cases["C12_judge"]["command"].index("-c") + 1]
            self.assertEqual(c4_source, production["judge_preload"])
            self.assertEqual(c12_source.split("import time as _m3_time", 1)[0],
                             production["judge_preload"])
            compile(c12_source, "<r1-c12-judge>", "exec")

    def test_preload_sets_match_production_and_r4(self):
        schema = self.production["preload_schema"]
        if schema == "legacy-paired-judge":
            self.assertEqual(self.production["paired_import"],
                             "import io, json, os, signal, sys, time, unittest")
            self.assertEqual(self.production["judge_preload"], cold.JUDGE_PRELOAD)
            self.assertEqual(self.source("C4"), self.production["paired_import"])
            for module in ("time", "json", "sys", "pathlib", "resource", "io", "unittest",
                           "difflib", "tempfile", "os", "signal", "subprocess"):
                self.assertIn(module, cold.JUDGE_PRELOAD)
            self.assertIn("from aios.tool import engineering", cold.JUDGE_PRELOAD)
        elif schema == "r1-top-level-imports":
            # R1 has no supervisor literal: its actual executable top-level
            # imports are the single source for both C4 and C12_judge.
            self.assertEqual(self.production["judge_preload"],
                             self.production["paired_import"])
            self.assertEqual(self.source("C4"), self.production["judge_preload"])
            c12_preload = self.source("C12_judge").split(
                "import time as _m3_time", 1)[0]
            self.assertEqual(c12_preload, self.production["judge_preload"])
        else:
            self.fail("unknown preload schema: %s" % schema)
        self.assertIn("import time\n", self.production["bootstrap"])
        self.assertIn("import os\n", self.production["bootstrap"])
        self.assertIn("from pathlib import Path\n", self.production["bootstrap"])
        self.assertEqual(self.production["preload_zip"],
                         "import os\nfrom pathlib import Path\nimport runpy\nimport stat\n"
                         "import sys\nimport tempfile\nimport unittest\nimport zipfile\n")
        self.assertTrue(self.source("C12_zip").startswith(self.production["preload_zip"]))
        self.assertTrue(self.source("C12_judge").startswith(
            self.production["judge_preload"]))

    def test_c9_timer_wraps_only_verification_call(self):
        archive = self.work / "fixture.zip"
        archive.write_bytes(b"fixture")
        cases = cold.build_cases(cold.sys.executable, self.root, self.work,
                                 self.production, archive, self.c3_dir, "wf")
        command = cases["C9"]["command"]
        source = command[command.index("-c") + 1]
        self.assertTrue(source.startswith(self.production["preload_zip"]))
        self.assertLess(source.index("def _m3_verify_body"), source.index("_m3_start ="))
        self.assertLess(source.index("_m3_start ="), source.rindex("_m3_verify_body()"))
        self.assertEqual(source.count("_m3_start ="), 1)

    def test_c12_uses_self_system_not_os_times_or_total(self):
        for case_id in ("C12_zip", "C12_judge"):
            source = self.source(case_id)
            self.assertIn("RUSAGE_SELF", source)
            self.assertIn("ru_stime", source)
            self.assertNotIn("os.times", source)
            self.assertIn("parent_system_ms", source)
            compile(source, "<%s>" % case_id, "exec")

    def test_c3_matches_production_workspace_layout(self):
        case = self.cases["C3"]
        command = case["command"]
        workspace = self.c3_dir
        self.assertEqual(case["cwd"], workspace)
        self.assertEqual(command[-2:], [str(workspace / "tests"), "test_public.py"])
        self.assertEqual(case["env"]["PYTHONPATH"], str(workspace))
        self.assertTrue((workspace / "tests" / "test_public.py").is_file())
        self.assertFalse((workspace / "test_public.py").exists())
        for name in ("pricing.py", "refunds.py", "shipping.py"):
            self.assertTrue((workspace / name).is_file())

    def test_c4_flags_cwd_env_match_executor(self):
        case = self.cases["C4"]
        command = case["command"]
        self.assertEqual(command[1:5], ["-S", "-B", "-X", "utf8"])
        self.assertNotIn("-I", command)
        self.assertEqual(case["cwd"], self.root)
        self.assertEqual(case["env"]["AIOS_BACKEND"], "python")
        self.assertNotIn("PYTHONPATH", case["env"])
        executor = (self.root / "rust/crates/aios-worker/src/executor.rs").read_text()
        self.assertIn('args.push(OsString::from("-S"))', executor)
        self.assertIn('OsString::from("AIOS_BACKEND")', executor)
        self.assertIn('"python".to_owned()', executor)
        self.assertIn("cwd: Some(self.config.project_root.clone())", executor)

    def test_c6_c12_judge_environment_matches_production(self):
        for case_id in ("C6", "C12_judge"):
            env = self.cases[case_id]["env"]
            self.assertEqual(env["AIOS_BACKEND"], "python")
            self.assertNotIn("PYTHONPATH", env)
            self.assertEqual(self.cases[case_id]["cwd"], self.root)

    def test_c14_built_without_zip(self):
        for case_id in ("C14_public", "C14_hidden"):
            self.assertIn(case_id, self.cases)
            self.assertEqual(self.source(case_id),
                             "import sys, unittest; sys.path.insert(0,'.'); "
                             "unittest.main(module='suite',verbosity=2)")

    def test_every_generated_command_compiles(self):
        archive = self.work / "fixture.zip"
        archive.write_bytes(b"fixture")
        cases = cold.build_cases(cold.sys.executable, self.root, self.work,
                                 self.production, archive, self.c3_dir, "wf")
        for case_id, case in cases.items():
            with self.subTest(case=case_id):
                command = case["command"]
                compile(command[command.index("-c") + 1], "<%s>" % case_id, "exec")


class McpShapeAndIsolationTests(unittest.TestCase):
    def test_real_production_m2_shapes(self):
        stats = {"supervisor_boot_us": 40000, "fork_parent_us": [1000, 2000],
                 "suite_us": [3, 4]}
        shapes = [stats, {"suites": stats}, {"evaluator_timing": {"suites": stats}},
                  {"performance": {"verify_evaluator": {"suites": stats}}},
                  {"result": {"evaluator_timing": {"suites": stats}}}]
        for shape in shapes:
            with self.subTest(shape=shape):
                normalized = cold.normalize_m2(shape)
                self.assertEqual(normalized["supervisor_boot_us"], 40000)
                self.assertEqual(normalized["fork_parent_us"], [1000, 2000])
                self.assertEqual(normalized["suite_us"], [3, 4])
        normalized = cold.normalize_m2({"suites": {
            "supervisor_boot_us": 1, "fork_call_parent_us": {"a": 2, "b": 3}}})
        self.assertEqual(normalized["fork_parent_us"], [2, 3])
        self.assertEqual(normalized["fork_field"], "fork_call_parent_us")

    def test_sealed_zip_path_and_hash(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "formal"
            path = root / "orders-fixture" / "16" / "0000.zip"
            path.parent.mkdir(parents=True)
            path.write_bytes(b"sealed")
            digest = cold.source_sha(path)
            self.assertEqual(cold.validate_order_zip(path, root, digest), (path.resolve(), digest))
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                cold.validate_order_zip(path, root, "00")
            outside = Path(temporary) / "outside.zip"
            outside.write_bytes(b"x")
            with self.assertRaisesRegex(ValueError, "sealed root"):
                cold.validate_order_zip(outside, root)

    def test_architecture_specific_seccomp_mappings(self):
        x86_arch, x86 = cold.seccomp_policy("x86_64")
        arm_arch, arm = cold.seccomp_policy("aarch64")
        self.assertEqual(x86_arch, 0xC000003E)
        self.assertEqual(arm_arch, 0xC00000B7)
        self.assertEqual(x86[:11], (41, 42, 43, 44, 45, 46, 47, 49, 50, 53, 288))
        self.assertEqual(arm[:11], (198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 242))
        self.assertEqual(x86[-3:], (425, 426, 427))
        self.assertEqual(arm[-3:], (425, 426, 427))
        self.assertNotEqual(x86[0], arm[0])
        self.assertEqual(cold.seccomp_policy("amd64"), cold.seccomp_policy("x86_64"))
        self.assertEqual(cold.seccomp_policy("arm64"), cold.seccomp_policy("aarch64"))
        with self.assertRaisesRegex(ValueError, "unsupported seccomp architecture"):
            cold.seccomp_policy("riscv64")
        with mock.patch.object(cold.platform, "machine", return_value="riscv64"):
            with self.assertRaisesRegex(ValueError, "unsupported seccomp architecture"):
                cold.install_network_seccomp()

    def test_io_uring_setup_denied_in_child(self):
        source = ("import ctypes,errno; libc=ctypes.CDLL(None,use_errno=True); "
                  "rc=libc.syscall(425,0,ctypes.c_void_p()); "
                  "print('rc',rc,'errno',ctypes.get_errno()); "
                  "raise SystemExit(0 if rc == -1 and ctypes.get_errno() == errno.EPERM else 2)")
        case = {"command": [cold.sys.executable, "-I", "-S", "-B", "-c", source],
                "cwd": ".", "env": {"PATH": "/usr/bin:/bin"}, "network_sensitive": True}
        result = cold.run_case("C8", case, 1, 5)
        sample = result["raw_samples"][0]
        self.assertIsNone(sample["error"])
        self.assertEqual(sample["returncode"], 0)
        self.assertIn("rc -1 errno 1", sample["stdout"])

    def test_network_syscalls_denied_in_child(self):
        case = {"command": [cold.sys.executable, "-I", "-S", "-B", "-c",
                            "import socket; socket.socket()"],
                "cwd": ".", "env": {"PATH": "/usr/bin:/bin"}, "network_sensitive": True}
        result = cold.run_case("C8", case, 1, 5)
        sample = result["raw_samples"][0]
        self.assertEqual(result["failed_rounds"], 1)
        self.assertNotEqual(sample["returncode"], 0)
        self.assertIsNotNone(sample["cpu_ms"])
        self.assertIn("seccomp", result["network_isolation"])


class FailureAndIntegrationTests(unittest.TestCase):
    def test_timeout_retains_cpu_wall_and_partial_output(self):
        command = [cold.sys.executable, "-c",
                   "import sys,time; print('before',flush=True); time.sleep(5)"]
        case = {"command": command, "cwd": ".", "env": {"PATH": "/usr/bin:/bin"}}
        result = cold.run_case("C14_public", case, 1, 0.2)
        sample = result["raw_samples"][0]
        self.assertTrue(sample["timed_out"])
        self.assertIsNone(sample["returncode"])
        self.assertIsNotNone(sample["cpu_ms"])
        self.assertIsNotNone(sample["wall_ms"])
        self.assertIn("before", sample["stdout"])
        self.assertIn("TimeoutExpired", sample["error"])

    def test_c14_hidden_success(self):
        command = [cold.sys.executable, "-I", "-S", "-B", "-c",
                   "import sys, unittest; sys.path.insert(0,'.'); "
                   "unittest.main(module='suite',verbosity=2)"]
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            (work / "suite.py").write_text(
                "import unittest\nclass H(unittest.TestCase):\n"
                "    def test_hidden(self): self.assertTrue(True)\n")
            for name in ("pricing.py", "refunds.py", "shipping.py"):
                (work / name).write_text("# trusted\n")
            case = {"command": command, "cwd": work, "template_dir": work,
                    "env": {"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"}}
            result = cold.run_case("C14_hidden", case, 1, 5)
            self.assertIsNone(result["error"])
            self.assertEqual(result["raw_samples"][0]["returncode"], 0)

    def _run_main_without_zip(self, extra):
        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as temporary:
            out = Path(temporary) / "diagnostic"
            argv = ["--root", str(root), "--out-root", str(out),
                    "--rounds", "1", "--label", "test"] + extra

            def fake_run(case_id, case, rounds, timeout):
                return cold.aggregate([{"round": 1, "cpu_ms": 1.0, "error": None,
                                        "final": None, "returncode": 0}])

            output = io.StringIO()
            with mock.patch.object(cold, "run_case", side_effect=fake_run), \
                    contextlib.redirect_stdout(output):
                code = cold.main(argv)
            results = list(out.glob("py-coldstart-test-*/results.json"))
            self.assertEqual(len(results), 1)
            return code, json.loads(results[0].read_text()), output.getvalue()

    def test_no_zip_runs_other_cases_and_keeps_c14(self):
        code, report, output = self._run_main_without_zip([])
        self.assertEqual(code, 1)  # partial availability is explicit
        for case_id in cold.CASE_IDS:
            case = report["cases"][case_id]
            if case_id in cold.ZIP_CASES:
                self.assertIsNone(case["median"])
                self.assertIn("ZIP", case["error"])
            else:
                self.assertEqual(case["median"], 1.0)
                self.assertEqual(len(case["raw_samples"]), 1)
        self.assertIn("development-diagnostic", output)

    def test_bad_m2_does_not_discard_measurements(self):
        with tempfile.TemporaryDirectory() as temporary:
            bad = Path(temporary) / "bad.json"
            bad.write_text("{not json")
            code, report, output = self._run_main_without_zip(["--m2-json", str(bad)])
            self.assertEqual(code, 1)
            self.assertIn("JSONDecodeError", report["m2_error"])
            self.assertEqual(report["cases"]["C1"]["median"], 1.0)
            self.assertEqual(len(report["cases"]["C1"]["raw_samples"]), 1)
            self.assertIsNone(report["formulas"]["G2_p2_net"])
            self.assertIn("measurements retained", output)

    def test_script_identity_and_argv_recorded(self):
        _, report, _ = self._run_main_without_zip([])
        self.assertEqual(len(report["diagnostic_script_sha256"]), 64)
        self.assertEqual(report["label"], "test")
        self.assertIn("--rounds", report["argv"])
        self.assertIn("source_commit", report)


class ArgumentTests(unittest.TestCase):
    def test_defaults_and_options(self):
        args = cold.parse_args(["--root", "/src", "--out-root", "/diagnostic"])
        self.assertEqual(args.rounds, 30)
        self.assertEqual(args.python, cold.sys.executable)
        args = cold.parse_args(["--root", "/src", "--out-root", "/diagnostic",
                                "--rounds", "1", "--m2-json", "/m2.json"])
        self.assertEqual(args.rounds, 1)
        self.assertEqual(args.m2_json, Path("/m2.json"))

    def test_invalid_arguments(self):
        base = ["--root", "/src", "--out-root", "/diagnostic"]
        for extra in (["--rounds", "0"], ["--rounds", "x"],
                      ["--timeout", "0"], ["--fork-increment-us", "nan"]):
            with self.subTest(extra=extra), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as caught:
                    cold.parse_args(base + extra)
                self.assertEqual(caught.exception.code, 2)

    def test_help(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output), self.assertRaises(SystemExit) as caught:
            cold.parse_args(["--help"])
        self.assertEqual(caught.exception.code, 0)
        self.assertIn("development-diagnostic", output.getvalue())
        self.assertIn("--rounds", output.getvalue())

    def test_load_m2_flat_and_wrapped(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "m2.json"
            path.write_text(json.dumps({"supervisor_boot_us": 10, "fork_parent_us": [2, 3]}))
            self.assertEqual(cold.load_m2(path)["fork_parent_us"], [2, 3])
            path.write_text(json.dumps({"evaluator_timing": {
                "supervisor_boot_us": 10, "fork_parent_us": [2, 3]}}))
            self.assertEqual(cold.load_m2(path)["supervisor_boot_us"], 10)
            path.write_text(json.dumps({"performance": {"verify_evaluator": {"suites": {
                "supervisor_boot_us": 10, "fork_parent_us": [2, 3], "suite_us": [4, 5]}}}}))
            self.assertEqual(cold.load_m2(path)["fork_parent_us"], [2, 3])


if __name__ == "__main__":
    unittest.main()
