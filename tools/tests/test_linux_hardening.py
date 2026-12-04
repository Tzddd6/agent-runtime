from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

import tools.test_linux_hardening as h

TOOL_PATH = PROJECT_ROOT / "tools" / "test_linux_hardening.py"


def _is_strict_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _make_fake_cgroup_root(
    base_dir: Path,
    *,
    sysfs_name: str = "sysfs_cgroup",
    root_rel: str = "delegated",
    controllers: str = "cpuset cpu io memory hugetlb pids rdma misc\n",
    include_controllers: bool = True,
    include_kill: bool = True,
    include_subtree_control: bool = True,
    subtree_control_is_dir: bool = False,
    include_procs: bool = True,
) -> tuple[Path, Path]:
    sysfs = base_dir / sysfs_name
    sysfs.mkdir(parents=True, exist_ok=True)
    root = sysfs / root_rel
    root.mkdir(parents=True, exist_ok=True)
    if include_controllers:
        (root / "cgroup.controllers").write_text(controllers, encoding="utf-8")
    if include_kill:
        (root / "cgroup.kill").write_text("", encoding="utf-8")
    if subtree_control_is_dir:
        (root / "cgroup.subtree_control").mkdir(exist_ok=True)
    elif include_subtree_control:
        (root / "cgroup.subtree_control").write_text("", encoding="utf-8")
    if include_procs:
        (root / "cgroup.procs").write_text("", encoding="utf-8")
    return sysfs, root


def _run_cli(
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    timeout: int = 120,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-B", str(TOOL_PATH), *args],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


class TestLinuxHardeningContract(unittest.TestCase):
    # ------------------------------------------------------------------
    # Category 1: Correct input
    # ------------------------------------------------------------------

    def test_correct_preconditions_complete_fixture(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(Path(tmp))
            result = h.evaluate_preconditions(
                root, linux=True, sysfs_prefix=sysfs
            )
            self.assertIsInstance(result, dict)
            self.assertTrue(result.get("ok"), msg=f"unexpected failure: {result}")
            self.assertIsNone(result.get("reason_code"))
            controllers = set(result.get("controllers") or [])
            self.assertTrue(
                {"cpu", "memory", "pids"}.issubset(controllers),
                msg=f"missing expected controllers in {controllers}",
            )
            checks = result.get("checks")
            self.assertIsInstance(checks, list)
            self.assertGreater(len(checks), 0)
            for item in checks:
                self.assertIsInstance(item, dict)
                self.assertIn("name", item)
                self.assertIn("ok", item)
                self.assertIn("detail", item)
                self.assertTrue(item["ok"], msg=f"check failed: {item}")
            leftover_probes = list(root.glob("hardening_probe_*"))
            self.assertEqual(
                leftover_probes,
                [],
                msg=f"probe subtree left behind: {leftover_probes}",
            )

    def test_correct_parsers_valid_inputs(self) -> None:
        cpu = h.parse_cpu_stat(
            "usage_usec 12345\n"
            "nr_periods 4\n"
            "nr_throttled 1\n"
            "throttled_usec 2000\n"
        )
        self.assertIsInstance(cpu, dict)
        for key, expected in {
            "usage_usec": 12345,
            "nr_periods": 4,
            "nr_throttled": 1,
            "throttled_usec": 2000,
        }.items():
            self.assertIn(key, cpu)
            self.assertEqual(cpu[key], expected)
            self.assertTrue(_is_strict_int(cpu[key]), msg=f"{key} not int: {cpu[key]!r}")

        mem = h.parse_memory_events(
            "low 1\nhigh 2\nmax 3\noom 4\noom_kill 5\n"
        )
        self.assertIsInstance(mem, dict)
        for key, expected in {
            "low": 1,
            "max": 3,
            "oom": 4,
            "oom_kill": 5,
        }.items():
            self.assertIn(key, mem)
            self.assertEqual(mem[key], expected)
            self.assertTrue(_is_strict_int(mem[key]), msg=f"{key} not int: {mem[key]!r}")

        pids = h.parse_pids_events("max 17\n")
        self.assertIsInstance(pids, dict)
        self.assertIn("max", pids)
        self.assertEqual(pids["max"], 17)
        self.assertTrue(_is_strict_int(pids["max"]))

        cg_events = h.parse_cgroup_events("populated 1\nfrozen 0\n")
        self.assertEqual(cg_events, {"populated": 1, "frozen": 0})
        for key, value in cg_events.items():
            self.assertTrue(_is_strict_int(value), msg=f"{key} not int: {value!r}")

    @unittest.skipUnless(sys.platform == "linux", "Linux cgroup v2 only")
    def test_correct_linux_full_run(self) -> None:
        cg_root = os.environ.get("AIOS_TEST_CGROUP_ROOT", "").strip()
        if not cg_root:
            self.skipTest("AIOS_TEST_CGROUP_ROOT not set")
        with tempfile.TemporaryDirectory() as tmp:
            out_json = Path(tmp) / "hardening.json"
            proc = _run_cli(
                [
                    "--cgroup-root",
                    cg_root,
                    "--out",
                    str(out_json),
                    "--rounds",
                    "8",
                    "--concurrency",
                    "32",
                    "--fork-children",
                    "4",
                    "--child-lifetime",
                    "15",
                ],
                timeout=300,
            )
            self.assertEqual(
                proc.returncode,
                0,
                msg=f"rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}",
            )
            self.assertTrue(out_json.is_file(), msg="output JSON not written")
            report = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(report.get("schema"), "aios.linux_hardening.v1")
            self.assertEqual(report.get("enforcement"), "cgroup_v2")
            self.assertEqual(report.get("status"), "passed")
            self.assertIs(report.get("zero_orphan_cgroups"), True)
            tests = report.get("tests") or []
            self.assertEqual(len(tests), 4)
            expected_ids = {
                "fork_bomb_pids_max",
                "concurrent_spawn_32",
                "chaos_stability_600",
                "cleanup_failure_quarantine",
            }
            self.assertEqual({t.get("id") for t in tests}, expected_ids)
            for test_entry in tests:
                self.assertEqual(
                    test_entry.get("status"),
                    "pass",
                    msg=f"test did not pass: {test_entry}",
                )

    # ------------------------------------------------------------------
    # Category 2: Content tampering / broken input
    # ------------------------------------------------------------------

    def test_tamper_missing_required_controllers(self) -> None:
        cases = [
            ("memory", "cpuset cpu io hugetlb pids rdma misc\n"),
            ("cpu", "cpuset io memory hugetlb pids rdma misc\n"),
            ("pids", "cpuset cpu io memory hugetlb rdma misc\n"),
        ]
        for missing_ctrl, content in cases:
            with self.subTest(missing=missing_ctrl):
                with tempfile.TemporaryDirectory() as tmp:
                    sysfs, root = _make_fake_cgroup_root(
                        Path(tmp), controllers=content
                    )
                    res = h.evaluate_preconditions(
                        root, linux=True, sysfs_prefix=sysfs
                    )
                    self.assertIs(res.get("ok"), False)
                    self.assertEqual(res.get("reason_code"), "CONTROLLERS_MISSING")
                    self.assertIn(
                        missing_ctrl,
                        str(res.get("detail") or "").lower(),
                        msg=f"detail should mention {missing_ctrl}: {res}",
                    )

    def test_tamper_controllers_file_absent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(
                Path(tmp), include_controllers=False
            )
            res = h.evaluate_preconditions(root, linux=True, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "CONTROLLERS_MISSING")

    def test_tamper_cgroup_kill_absent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(Path(tmp), include_kill=False)
            res = h.evaluate_preconditions(root, linux=True, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "CGROUP_KILL_MISSING")

    def test_tamper_root_outside_or_equal_sysfs_prefix(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            sysfs, _ = _make_fake_cgroup_root(base, sysfs_name="cgroup")

            # Sibling directory outside prefix
            sibling = base / "other_dir"
            sibling.mkdir()
            (sibling / "cgroup.controllers").write_text("cpu memory pids\n", encoding="utf-8")
            (sibling / "cgroup.kill").write_text("", encoding="utf-8")
            (sibling / "cgroup.subtree_control").write_text("", encoding="utf-8")
            (sibling / "cgroup.procs").write_text("", encoding="utf-8")

            # Prefix string-collision sibling (starts with "<sysfs>" as a string, not a subpath)
            collision = base / "cgroup_fake"
            collision.mkdir()
            (collision / "cgroup.controllers").write_text("cpu memory pids\n", encoding="utf-8")
            (collision / "cgroup.kill").write_text("", encoding="utf-8")

            # Put valid cgroup files in sysfs itself so only the "strictly below" check rejects it
            (sysfs / "cgroup.controllers").write_text("cpu memory pids\n", encoding="utf-8")
            (sysfs / "cgroup.kill").write_text("", encoding="utf-8")
            (sysfs / "cgroup.subtree_control").write_text("", encoding="utf-8")
            (sysfs / "cgroup.procs").write_text("", encoding="utf-8")

            cases = [
                ("sibling_outside", sibling),
                ("equals_prefix", sysfs),
                ("dotdot_escape", sysfs / ".." / "other_dir"),
                ("prefix_string_collision", collision),
            ]
            for label, candidate in cases:
                with self.subTest(case=label):
                    res = h.evaluate_preconditions(
                        candidate, linux=True, sysfs_prefix=sysfs
                    )
                    self.assertIs(res.get("ok"), False, msg=f"{label}: {res}")
                    self.assertEqual(
                        res.get("reason_code"),
                        "NOT_UNDER_SYSFS_CGROUP",
                        msg=f"{label}: {res}",
                    )

    def test_tamper_parsers_malformed_and_binary_inputs(self) -> None:
        parsers = [
            ("parse_cpu_stat", h.parse_cpu_stat),
            ("parse_memory_events", h.parse_memory_events),
            ("parse_pids_events", h.parse_pids_events),
            ("parse_cgroup_events", h.parse_cgroup_events),
        ]
        samples = [
            "",
            "   \n\t\n",
            "abc",
            "key",
            "usage_usec not_an_int\nmax 3.14\noom --1\n",
            "\x00\xff\xfe binary\x01text \x02\nkey \x00123\n\x03 456\n",
            "key1 10 trailing_garbage\nkey2\n",
        ]
        for parser_name, parser in parsers:
            for idx, sample in enumerate(samples):
                with self.subTest(parser=parser_name, sample_idx=idx):
                    parsed = parser(sample)
                    self.assertIsInstance(parsed, dict)
                    for k, v in parsed.items():
                        self.assertTrue(
                            _is_strict_int(v),
                            msg=f"{parser_name} returned non-int value {v!r} for key {k!r}",
                        )

    def test_tamper_precondition_evaluation_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            sysfs = base / "sysfs_cgroup"
            sysfs.mkdir()

            # Missing root outside prefix -> ROOT_MISSING must precede NOT_UNDER_SYSFS_CGROUP
            missing_outside = base / "no_such_dir"
            r1 = h.evaluate_preconditions(
                missing_outside, linux=True, sysfs_prefix=sysfs
            )
            self.assertEqual(r1.get("reason_code"), "ROOT_MISSING")

            # Existing root outside prefix also missing controllers -> NOT_UNDER_SYSFS_CGROUP first
            outside_empty = base / "outside_empty"
            outside_empty.mkdir()
            r2 = h.evaluate_preconditions(
                outside_empty, linux=True, sysfs_prefix=sysfs
            )
            self.assertEqual(r2.get("reason_code"), "NOT_UNDER_SYSFS_CGROUP")

            # Existing root inside prefix missing both controllers and kill -> CONTROLLERS_MISSING first
            inside_empty = sysfs / "inside_empty"
            inside_empty.mkdir()
            r3 = h.evaluate_preconditions(
                inside_empty, linux=True, sysfs_prefix=sysfs
            )
            self.assertEqual(r3.get("reason_code"), "CONTROLLERS_MISSING")

    # ------------------------------------------------------------------
    # Category 3: Sub-command failure / status reporting
    # ------------------------------------------------------------------

    @unittest.skipIf(sys.platform == "linux", "non-Linux CLI NOT_LINUX check")
    def test_subcommand_failure_cli_non_linux_precondition_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cg_root = tmp_path / "fake_cg"
            cg_root.mkdir()
            out_json = tmp_path / "h.json"

            proc = _run_cli(
                ["--cgroup-root", str(cg_root), "--out", str(out_json)]
            )
            self.assertEqual(
                proc.returncode,
                4,
                msg=f"expected rc=4, got {proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}",
            )
            self.assertTrue(out_json.is_file(), msg="JSON report must be written on rc 4")
            report = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(report.get("schema"), "aios.linux_hardening.v1")
            self.assertEqual(report.get("status"), "precondition_failed")
            precond = report.get("precondition") or {}
            self.assertEqual(precond.get("reason_code"), "NOT_LINUX")
            self.assertTrue(
                isinstance(precond.get("detail"), str) and len(precond["detail"]) > 0,
                msg=f"missing human detail in precondition: {precond}",
            )
            self.assertNotEqual(
                report.get("enforcement"),
                "cgroup_v2",
                msg="must not claim enforcement == cgroup_v2 on precondition failure",
            )
            self.assertTrue(report.get("generated_at_utc"))
            self.assertIsInstance(report.get("git"), dict)
            combined_output = f"{proc.stdout}\n{proc.stderr}"
            self.assertIn(
                "NOT_LINUX",
                combined_output,
                msg=f"NOT_LINUX missing from stdout/stderr: {combined_output!r}",
            )

    def test_subcommand_failure_linux_false_overrides_tree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(Path(tmp))
            res = h.evaluate_preconditions(root, linux=False, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "NOT_LINUX")
            self.assertEqual(list(root.glob("hardening_probe_*")), [])

            missing_outside = Path(tmp) / "does_not_exist"
            res2 = h.evaluate_preconditions(
                missing_outside, linux=False, sysfs_prefix=sysfs
            )
            self.assertIs(res2.get("ok"), False)
            self.assertEqual(res2.get("reason_code"), "NOT_LINUX")

    @unittest.skipIf(sys.platform == "linux", "non-Linux CLI credential scrub check")
    def test_subcommand_failure_cli_no_credential_leak(self) -> None:
        secret = "sk-proj-fakeSecretValue9876543210ABCDEF"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cg_root = tmp_path / "fake_cg"
            cg_root.mkdir()
            out_json = tmp_path / "h.json"

            env = dict(os.environ)
            env["OPENAI_API_KEY"] = secret
            proc = _run_cli(
                ["--cgroup-root", str(cg_root), "--out", str(out_json)],
                env=env,
            )
            self.assertEqual(proc.returncode, 4)
            self.assertNotIn(secret, proc.stdout)
            self.assertNotIn(secret, proc.stderr)
            self.assertTrue(out_json.is_file())
            raw_json = out_json.read_text(encoding="utf-8")
            self.assertNotIn(secret, raw_json)
            report = json.loads(raw_json)
            self.assertIn("credentials", report)
            creds = report["credentials"]
            self.assertIsInstance(creds, dict)
            self.assertFalse(creds.get("findings"))

    # ------------------------------------------------------------------
    # Category 4: Missing precondition / usage
    # ------------------------------------------------------------------

    def test_precondition_root_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs = Path(tmp) / "sysfs_cgroup"
            sysfs.mkdir()
            missing_root = sysfs / "nonexistent_delegated"
            res = h.evaluate_preconditions(
                missing_root, linux=True, sysfs_prefix=sysfs
            )
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "ROOT_MISSING")

    def test_precondition_subtree_control_denied(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(
                Path(tmp), subtree_control_is_dir=True
            )
            res = h.evaluate_preconditions(root, linux=True, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "SUBTREE_CONTROL_DENIED")
            self.assertEqual(list(root.glob("hardening_probe_*")), [])

        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(
                Path(tmp), include_subtree_control=False
            )
            res = h.evaluate_preconditions(root, linux=True, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "SUBTREE_CONTROL_DENIED")
            self.assertEqual(list(root.glob("hardening_probe_*")), [])

    def test_precondition_cgroup_kill_is_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysfs, root = _make_fake_cgroup_root(Path(tmp), include_kill=False)
            (root / "cgroup.kill").mkdir()
            res = h.evaluate_preconditions(root, linux=True, sysfs_prefix=sysfs)
            self.assertIs(res.get("ok"), False)
            self.assertEqual(res.get("reason_code"), "CGROUP_KILL_MISSING")
            self.assertEqual(list(root.glob("hardening_probe_*")), [])

    def test_precondition_cli_missing_required_args(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cg_root = tmp_path / "cg"
            cg_root.mkdir()
            out_json = tmp_path / "h.json"

            with self.subTest(missing="--cgroup-root"):
                proc = _run_cli(["--out", str(out_json)])
                self.assertEqual(
                    proc.returncode,
                    2,
                    msg=f"expected rc=2, got {proc.returncode}\nstderr={proc.stderr}",
                )
                self.assertFalse(out_json.exists())

            with self.subTest(missing="--out"):
                proc = _run_cli(["--cgroup-root", str(cg_root)])
                self.assertEqual(
                    proc.returncode,
                    2,
                    msg=f"expected rc=2, got {proc.returncode}\nstderr={proc.stderr}",
                )

            with self.subTest(missing="both"):
                proc = _run_cli([])
                self.assertEqual(
                    proc.returncode,
                    2,
                    msg=f"expected rc=2, got {proc.returncode}\nstderr={proc.stderr}",
                )

    def test_precondition_cli_invalid_backend_choice(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cg_root = tmp_path / "cg"
            cg_root.mkdir()
            out_json = tmp_path / "h.json"
            proc = _run_cli(
                [
                    "--cgroup-root",
                    str(cg_root),
                    "--out",
                    str(out_json),
                    "--backend",
                    "not_a_real_backend",
                ]
            )
            self.assertEqual(
                proc.returncode,
                2,
                msg=f"expected rc=2 for invalid --backend, got {proc.returncode}\nstderr={proc.stderr}",
            )

    @unittest.skipUnless(sys.platform == "linux", "Linux CLI ROOT_MISSING check")
    def test_precondition_cli_linux_missing_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_json = Path(tmp) / "h.json"
            missing = "/sys/fs/cgroup/aios_nonexistent_test_root_9f8e7d"
            proc = _run_cli(["--cgroup-root", missing, "--out", str(out_json)])
            self.assertEqual(
                proc.returncode,
                4,
                msg=f"expected rc=4, got {proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}",
            )
            self.assertTrue(out_json.is_file())
            report = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(report.get("status"), "precondition_failed")
            self.assertEqual(
                (report.get("precondition") or {}).get("reason_code"),
                "ROOT_MISSING",
            )
            self.assertNotEqual(report.get("enforcement"), "cgroup_v2")
            self.assertIn("ROOT_MISSING", f"{proc.stdout}\n{proc.stderr}")


if __name__ == "__main__":
    unittest.main()
