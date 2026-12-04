"""Independent counter-example tests for tools/benchmark_three_arm_abba.py."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tools import acceptance_common  # noqa: E402

TOOL_PATH = PROJECT_ROOT / "tools" / "benchmark_three_arm_abba.py"
BENCHMARK_TIMEOUT = 900

LEGACY_RUN_FIELDS = (
    "arm",
    "arm_code",
    "round",
    "status",
    "error_type",
    "elapsed_ms",
    "coordinator_cpu_seconds",
    "projects_passed",
    "projects_total",
    "repair_success_rate",
    "model_calls",
    "input_tokens",
    "output_tokens",
    "token_metric_kind",
    "peak_rss_kib",
    "worker_receipts",
    "projects",
)

EXTENDED_RUN_FIELDS = (
    "matrix",
    "mode",
    "backend",
    "worker_binding",
    "resources",
    "durability",
)


def _run_tool(
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    timeout: int = BENCHMARK_TIMEOUT,
) -> subprocess.CompletedProcess[str]:
    cmd = [sys.executable, "-B", str(TOOL_PATH), *args]
    return subprocess.run(
        cmd,
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


def _load_json(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _assert_no_credential_shapes_under(test_case: unittest.TestCase, directory: Path) -> None:
    scanned = 0
    for path in sorted(directory.rglob("*")):
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        findings = acceptance_common.credential_findings(text)
        test_case.assertEqual(
            findings,
            [],
            f"Credential-like pattern found in {path}: {findings}",
        )
        scanned += 1
    test_case.assertGreater(scanned, 0, "Expected at least one output file to scan")


class TestBenchmarkThreeArmAbba(unittest.TestCase):
    # ------------------------------------------------------------------
    # Correct input
    # ------------------------------------------------------------------

    def test_correct_process_group_pd_one_round(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            out_path = out_dir / "pd.json"
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "process_group",
                    "--matrix",
                    "4A",
                    "--arms",
                    "P,D",
                    "--rounds",
                    "1",
                    "--projects",
                    "order_service",
                ]
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"Expected rc 0, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            self.assertTrue(out_path.is_file(), "Output JSON was not written")
            data = _load_json(out_path)

            self.assertEqual(data.get("schema"), "aios.three_arm_abba.v1")
            self.assertEqual(data.get("status"), "valid")
            self.assertEqual(data.get("projects"), ["order_service"])
            self.assertEqual(data.get("stage7_real_model", {}).get("status"), "not_run")
            self.assertEqual(data.get("credentials", {}).get("findings"), 0)

            fixed = data.get("fixed_conditions", {})
            self.assertEqual(fixed.get("concurrency"), 1)
            self.assertEqual(fixed.get("temperature"), 0.0)
            self.assertEqual(fixed.get("max_output_tokens"), 4096)
            self.assertEqual(
                fixed.get("model_budget"),
                {"calls": 2, "output_tokens": 8192},
            )
            self.assertIn("max_patch_rounds", fixed)

            arms = data.get("arms", {})
            self.assertTrue(arms.get("P", {}).get("prerequisite", {}).get("ok"))
            self.assertTrue(arms.get("D", {}).get("prerequisite", {}).get("ok"))

            groups = data.get("groups", [])
            self.assertEqual(len(groups), 1)
            group = groups[0]
            self.assertEqual(group.get("matrix"), "4A")
            self.assertEqual(group.get("mode"), "process_group")
            self.assertEqual(group.get("status"), "completed")
            self.assertEqual(group.get("same_prompt_hash_by_pair"), [True])
            self.assertEqual(group.get("same_durability_by_pair"), [True])

            raw_order = group.get("raw_order", [])
            self.assertEqual([entry.get("arm") for entry in raw_order], ["P", "D"])

            runs = group.get("runs", [])
            self.assertEqual(len(runs), 2)
            for run in runs:
                for key in LEGACY_RUN_FIELDS + EXTENDED_RUN_FIELDS:
                    self.assertIn(key, run, f"Missing key {key!r} in run record for arm {run.get('arm')}")
                self.assertIn("peak_rss_kib", run)
                self.assertEqual(run.get("backend", {}).get("selected_backend"), "python")

            _assert_no_credential_shapes_under(self, out_dir)

    def test_correct_two_rounds_abba_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "pd2.json"
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "process_group",
                    "--matrix",
                    "4A",
                    "--arms",
                    "P,D",
                    "--rounds",
                    "2",
                    "--projects",
                    "order_service",
                ]
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"Expected rc 0, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            data = _load_json(out_path)
            groups = data.get("groups", [])
            self.assertEqual(len(groups), 1)
            group = groups[0]
            raw_order = group.get("raw_order", [])
            round1 = [entry.get("arm") for entry in raw_order if entry.get("round") == 1]
            round2 = [entry.get("arm") for entry in raw_order if entry.get("round") == 2]
            self.assertEqual(round1, ["P", "D"])
            self.assertEqual(round2, ["D", "P"])
            self.assertEqual(group.get("same_prompt_hash_by_pair"), [True, True])

    # ------------------------------------------------------------------
    # Content tamper (pure-function tests via pair_checks)
    # ------------------------------------------------------------------

    def test_tamper_pair_checks_identical_passes(self) -> None:
        from tools.benchmark_three_arm_abba import pair_checks

        runs = [
            {
                "arm": "P",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa", "bbb"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
            {
                "arm": "D",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa", "bbb"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
        ]
        result = pair_checks(runs)
        self.assertEqual(result.get("same_prompt_hash_by_pair"), [True])
        self.assertEqual(result.get("same_durability_by_pair"), [True])

    def test_tamper_pair_checks_prompt_hash_mismatch(self) -> None:
        from tools.benchmark_three_arm_abba import pair_checks

        runs = [
            {
                "arm": "P",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa", "bbb"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
            {
                "arm": "D",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa", "ccc"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
        ]
        result = pair_checks(runs)
        self.assertEqual(result.get("same_prompt_hash_by_pair"), [False])

    def test_tamper_pair_checks_missing_or_failed_arm(self) -> None:
        from tools.benchmark_three_arm_abba import pair_checks

        with self.subTest(case="failed_arm"):
            failed_runs = [
                {
                    "arm": "P",
                    "round": 1,
                    "status": "succeeded",
                    "input_sha256s": ["aaa"],
                    "durability": {
                        "applicable": True,
                        "verified": True,
                        "db_journal_modes": {"state.sqlite3": "wal"},
                    },
                },
                {
                    "arm": "D",
                    "round": 1,
                    "status": "failed",
                    "input_sha256s": [],
                    "durability": {
                        "applicable": False,
                        "verified": False,
                        "db_journal_modes": {},
                    },
                },
            ]
            result = pair_checks(failed_runs)
            # Contract B3: false when a requested arm ran but failed.
            self.assertEqual(result.get("same_prompt_hash_by_pair"), [False])
            self.assertEqual(result.get("arms_compared_by_pair"), [["P"]])
            # Contract B2: only persisting arms (applicable=True) are compared.
            self.assertEqual(result.get("same_durability_by_pair"), [True])
            self.assertEqual(result.get("durability_arms_compared_by_pair"), [["P"]])

        with self.subTest(case="not_run_arm"):
            not_run_runs = [
                {
                    "arm": "P",
                    "round": 1,
                    "status": "succeeded",
                    "input_sha256s": ["aaa"],
                    "durability": {
                        "applicable": True,
                        "verified": True,
                        "db_journal_modes": {"state.sqlite3": "wal"},
                    },
                },
                {
                    "arm": "D",
                    "round": 1,
                    "status": "not_run",
                    "input_sha256s": [],
                    "durability": {
                        "applicable": False,
                        "verified": False,
                        "db_journal_modes": {},
                    },
                },
            ]
            result = pair_checks(not_run_runs)
            # Contract B3/B2: null iff a requested arm did not run (not_run).
            self.assertEqual(result.get("same_prompt_hash_by_pair"), [None])
            self.assertEqual(result.get("same_durability_by_pair"), [None])
            self.assertEqual(result.get("arms_compared_by_pair"), [["P"]])
            self.assertEqual(result.get("durability_arms_compared_by_pair"), [[]])

    def test_tamper_strace_and_native_leaf_helpers(self) -> None:
        from tools.benchmark_three_arm_abba import _parse_strace_counts, native_leaf_observed

        strace_text = (
            "% time     seconds  usecs/call     calls    errors syscall\n"
            "------ ----------- ----------- --------- --------- ----------------\n"
            " 65.12    0.001234          41        30           fdatasync\n"
            " 34.88    0.000661          33        20         1 fsync\n"
            "------ ----------- ----------- --------- --------- ----------------\n"
            "100.00    0.001895                    50         1 total\n"
        )
        self.assertEqual(_parse_strace_counts(strace_text), {"fsync": 20, "fdatasync": 30})

        complete_run = {
            "receipt_kinds": [
                {"operation": "project.test", "kind": "leaf_unittest"},
                {"operation": "project.patch_check", "kind": "leaf_unittest"},
            ]
        }
        incomplete_run = {
            "receipt_kinds": [
                {"operation": "project.test", "kind": "leaf_unittest"},
            ]
        }
        self.assertTrue(native_leaf_observed([complete_run]))
        self.assertFalse(native_leaf_observed([complete_run, incomplete_run]))

    def test_tamper_pair_checks_durability_unverified_or_mismatch(self) -> None:
        from tools.benchmark_three_arm_abba import pair_checks

        unverified_runs = [
            {
                "arm": "P",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
            {
                "arm": "D",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa"],
                "durability": {
                    "verified": False,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
        ]
        res_unverified = pair_checks(unverified_runs)
        self.assertNotEqual(res_unverified.get("same_durability_by_pair"), [True])

        mismatch_runs = [
            {
                "arm": "P",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "wal"},
                },
            },
            {
                "arm": "D",
                "round": 1,
                "status": "succeeded",
                "input_sha256s": ["aaa"],
                "durability": {
                    "verified": True,
                    "db_journal_modes": {"state.sqlite3": "rollback"},
                },
            },
        ]
        res_mismatch = pair_checks(mismatch_runs)
        self.assertNotEqual(res_mismatch.get("same_durability_by_pair"), [True])

    # ------------------------------------------------------------------
    # Sub-command failure
    # ------------------------------------------------------------------

    def test_subcommand_failure_inject_failure_p(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "inject_p.json"
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "process_group",
                    "--matrix",
                    "4A",
                    "--arms",
                    "P,D",
                    "--rounds",
                    "1",
                    "--projects",
                    "order_service",
                    "--inject-failure",
                    "P",
                ]
            )
            self.assertEqual(
                proc.returncode,
                1,
                f"Expected rc 1, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            data = _load_json(out_path)
            self.assertEqual(data.get("status"), "invalid")

            fault_injection = data.get("fault_injection")
            self.assertIsNotNone(fault_injection)
            self.assertIn("P", json.dumps(fault_injection))

            groups = data.get("groups", [])
            self.assertEqual(len(groups), 1)
            group = groups[0]
            runs_by_arm = {r.get("arm"): r for r in group.get("runs", [])}
            self.assertIn("P", runs_by_arm)
            self.assertIn("D", runs_by_arm)
            self.assertEqual(runs_by_arm["P"].get("status"), "failed")
            self.assertNotIn(True, group.get("same_prompt_hash_by_pair", []))

    # ------------------------------------------------------------------
    # Missing precondition
    # ------------------------------------------------------------------

    def test_precondition_missing_rust_arm_r(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "rpd.json"
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "process_group",
                    "--matrix",
                    "4A",
                    "--arms",
                    "R,P,D",
                    "--rounds",
                    "1",
                    "--projects",
                    "order_service",
                ]
            )
            self.assertEqual(
                proc.returncode,
                1,
                f"Expected rc 1, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            data = _load_json(out_path)
            arm_r_prereq = data.get("arms", {}).get("R", {}).get("prerequisite", {})
            self.assertIs(arm_r_prereq.get("ok"), False)
            self.assertIn("_aios_native", json.dumps(arm_r_prereq))

            groups = data.get("groups", [])
            self.assertEqual(len(groups), 1)
            group = groups[0]
            self.assertNotEqual(group.get("status"), "completed")
            self.assertEqual(group.get("same_prompt_hash_by_pair"), [None])

            runs = group.get("runs", [])
            r_runs = [r for r in runs if r.get("arm") == "R"]
            p_runs = [r for r in runs if r.get("arm") == "P"]
            d_runs = [r for r in runs if r.get("arm") == "D"]
            self.assertGreater(len(r_runs), 0)
            self.assertTrue(all(r.get("status") == "not_run" for r in r_runs))
            self.assertTrue(len(p_runs) > 0 and all(r.get("status") == "succeeded" for r in p_runs))
            self.assertTrue(len(d_runs) > 0 and all(r.get("status") == "succeeded" for r in d_runs))

    def test_precondition_cgroup_v2_without_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "cg_no_root.json"
            env = dict(os.environ)
            env.pop("AIOS_TEST_CGROUP_ROOT", None)
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "cgroup_v2",
                    "--matrix",
                    "4A",
                    "--arms",
                    "P,D",
                    "--rounds",
                    "1",
                    "--projects",
                    "order_service",
                ],
                env=env,
                timeout=120,
            )
            self.assertEqual(
                proc.returncode,
                4,
                f"Expected rc 4, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            data = _load_json(out_path)
            self.assertEqual(data.get("precondition", {}).get("reason_code"), "CGROUP_MODE_WITHOUT_ROOT")

    @unittest.skipUnless(sys.platform == "win32", "Windows-only cgroup_v2 invalid root check")
    def test_precondition_cgroup_v2_invalid_root_windows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "cg_invalid_root.json"
            fake_root = Path(tmp) / "fake_cgroup_root"
            fake_root.mkdir()
            proc = _run_tool(
                [
                    "--output",
                    str(out_path),
                    "--mode",
                    "cgroup_v2",
                    "--cgroup-root",
                    str(fake_root),
                    "--matrix",
                    "4A",
                    "--arms",
                    "P,D",
                    "--rounds",
                    "1",
                    "--projects",
                    "order_service",
                ],
                timeout=120,
            )
            self.assertEqual(
                proc.returncode,
                4,
                f"Expected rc 4, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            data = _load_json(out_path)
            self.assertEqual(data.get("precondition", {}).get("reason_code"), "CGROUP_ROOT_INVALID")

    def test_precondition_cli_usage_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "usage.json"
            cases = [
                ("rounds_0", ["--output", str(out_path), "--rounds", "0"]),
                ("rounds_11", ["--output", str(out_path), "--rounds", "11"]),
                ("concurrency_2", ["--output", str(out_path), "--concurrency", "2"]),
                ("missing_output", ["--mode", "process_group", "--rounds", "1"]),
            ]
            for label, args in cases:
                with self.subTest(case=label):
                    proc = _run_tool(args, timeout=60)
                    self.assertEqual(
                        proc.returncode,
                        2,
                        f"Case {label}: expected rc 2, got {proc.returncode}\nstderr:\n{proc.stderr}",
                    )


if __name__ == "__main__":
    unittest.main()
