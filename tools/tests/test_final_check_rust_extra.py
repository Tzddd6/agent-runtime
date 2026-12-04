"""Additional counter-example tests for tools/FINAL_CHECK_RUST.sh (Contract Section D + amendments D1, D4, A2).

Reuses the fixture of test_final_check_rust.py (same fake toolchain, same fake sub-tools) and covers the paths that
suite does not: --static-gates, --hardening-rounds, non-git delivery trees bound by release_manifest.json or --repo,
D1 step recording when a command exits 0 but its acceptance checks fail, and the evidence-dir precondition.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sys
import unittest
from pathlib import Path

import test_final_check_rust as base

PASSED_MARKER = base.PASSED_MARKER
FAILED_MARKER_PREFIX = base.FAILED_MARKER_PREFIX

STATIC_GATE_STEP_IDS = (
    base.EXPECTED_STEP_IDS[:3] + ["02a_cargo_fmt", "02b_cargo_clippy"] + base.EXPECTED_STEP_IDS[3:]
)

# Prepended to the fixture's fake tools/test_linux_hardening.py: records the argv it received (one JSON list per line).
HARDENING_ARGV_RECORDER = """\
import json as _json, os as _os, sys as _sys
if _os.environ.get("FAKE_HARDENING_ARGV"):
    with open(_os.environ["FAKE_HARDENING_ARGV"], "a", encoding="utf-8") as _handle:
        _handle.write(_json.dumps(_sys.argv[1:]) + "\\n")
"""

_FMT_CLIPPY_ORIGINAL = "  fmt|clippy)\n    exit 0\n    ;;\n"
_FMT_CLIPPY_FAILABLE = """\
  fmt|clippy)
    if [ "${FAKE_CARGO_FAIL:-}" = "$sub" ]; then
      printf 'error: fake cargo %s failure\\n' "$sub" >&2
      exit 1
    fi
    exit 0
    ;;
"""
_CARGO_SUB_LINE = 'sub="${1:-}"\n'
_CARGO_SUB_LOGGED = 'sub="${1:-}"\n[ -z "${FAKE_CARGO_LOG:-}" ] || printf \'%s\\n\' "$*" >> "$FAKE_CARGO_LOG"\n'


def _fake_cargo_extended() -> str:
    text = base.FAKE_CARGO_SH
    if _FMT_CLIPPY_ORIGINAL not in text or _CARGO_SUB_LINE not in text:
        raise AssertionError("base FAKE_CARGO_SH changed; update the extended fake cargo")
    return text.replace(_FMT_CLIPPY_ORIGINAL, _FMT_CLIPPY_FAILABLE).replace(_CARGO_SUB_LINE, _CARGO_SUB_LOGGED, 1)


def _commit_fixture(fix: Path, message: str) -> str:
    """Regenerate FILES.sha256 first (it must cover the change), then commit; return the new HEAD."""
    base._generate_files_sha256(fix)
    base._git(fix, "add", "-A")
    base._git(fix, "commit", "-m", message)
    return base._git(fix, "rev-parse", "HEAD")


def _read_jsonl(path: Path) -> list:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


class FinalCheckRustExtraTest(base.FinalCheckRustTest):
    """Only the tests defined in this class run (see load_tests); the inherited ones belong to the base module."""

    # ------------------------------------------------------------------ helpers

    def _fixture_ext(self):
        """Base fixture + argv-recording hardening fake + fake cargo that can fail fmt/clippy and log its argv."""
        work_base, fix, fake_bin, _head = self._build_fixture()
        base._write_text_lf(
            fix / "tools" / "test_linux_hardening.py", HARDENING_ARGV_RECORDER + base.FAKE_HARDENING_PY
        )
        head = _commit_fixture(fix, "record hardening argv")
        self.assertEqual(base._git(fix, "status", "--porcelain"), "", "fixture must be clean after commit")
        base._write_text_lf(fake_bin / "cargo", _fake_cargo_extended(), executable=True)
        return work_base, fix, fake_bin, head

    def _non_git_copy(self, fix: Path, dest: Path, release_manifest: object = None, raw: str | None = None) -> Path:
        """Copy the fixture tree without .git; optionally add release_manifest.json; regenerate FILES.sha256."""
        shutil.copytree(fix, dest, ignore=shutil.ignore_patterns(".git"))
        self.assertFalse((dest / ".git").exists())
        (dest / "FILES.sha256").unlink()
        if raw is not None:
            base._write_text_lf(dest / "release_manifest.json", raw)
        elif release_manifest is not None:
            base._write_text_lf(dest / "release_manifest.json", json.dumps(release_manifest, indent=2) + "\n")
        manifest = base._generate_files_sha256(dest)
        if raw is not None or release_manifest is not None:
            self.assertIn("  release_manifest.json\n", manifest.read_text(encoding="utf-8"),
                          "FILES.sha256 must cover release_manifest.json")
        return dest

    @staticmethod
    def _diag(proc) -> str:
        return f"rc={proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"

    def _assert_passed(self, proc, ev_dir: Path, expected_ids: list[str]) -> dict:
        diag = self._diag(proc)
        self.assertEqual(proc.returncode, 0, diag)
        self.assertEqual(proc.stdout.count(PASSED_MARKER), 1, diag)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc.stdout, diag)
        rows = _read_jsonl(ev_dir / "steps.jsonl")
        self.assertEqual([row["id"] for row in rows], expected_ids, diag)
        for row in rows:
            self.assertEqual((row["status"], row["exit_code"]), ("pass", 0), f"{row}\n{diag}")
        summary = json.loads((ev_dir / "N7" / "final_summary.json").read_text(encoding="utf-8"))
        self.assertEqual(summary.get("overall"), "PASSED", summary)
        # write_summary runs inside 09_summary before end_step appends 09_summary to steps.jsonl,
        # so summary["steps"] contains every prior step (expected_ids[:-1]) while steps.jsonl contains all of them.
        self.assertEqual(expected_ids[-1], "09_summary", expected_ids)
        self.assertEqual([s.get("id") for s in summary.get("steps", [])], expected_ids[:-1], summary.get("steps"))
        self.assertEqual(summary.get("steps"), rows[:-1], summary.get("steps"))
        return summary

    def _assert_precondition(self, proc, ev_dir: Path, reason: str) -> None:
        diag = self._diag(proc)
        self.assertEqual(proc.returncode, 4, diag)
        self.assertIn(f"PRECONDITION_FAILED {reason}", proc.stderr, diag)
        self.assertNotIn(PASSED_MARKER, proc.stdout, diag)
        self.assertNotIn(FAILED_MARKER_PREFIX, proc.stdout, diag)
        self.assertNotIn("=== AIOS_PROJ3_RUST_ACCEPTANCE", proc.stdout, diag)
        self.assertFalse((ev_dir / "steps.jsonl").exists(), f"no step may run on a precondition failure\n{diag}")

    # ------------------------------------------------------------------ (1) --static-gates

    def test_extra_01_static_gates_pass_and_default_hardening_args(self) -> None:
        work_base, fix, fake_bin, _head = self._fixture_ext()
        ev_dir = work_base / "ev"
        cargo_log, argv_log = work_base / "cargo_calls.log", work_base / "hardening_argv.jsonl"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir, extra=["--static-gates"]),
            extra_env={"FAKE_CARGO_LOG": cargo_log.as_posix(), "FAKE_HARDENING_ARGV": argv_log.as_posix()},
        )
        self._assert_passed(proc, ev_dir, STATIC_GATE_STEP_IDS)
        calls = cargo_log.read_text(encoding="utf-8").splitlines()
        self.assertIn("fmt --all -- --check", calls, calls)
        self.assertTrue(any(c.startswith("clippy ") and c.endswith("-- -D warnings") for c in calls), calls)
        self.assertLess(calls.index("fmt --all -- --check"),
                        min(i for i, c in enumerate(calls) if c.startswith("build ")), calls)
        # without --hardening-rounds the tool's own default applies: no --rounds is passed
        recorded = _read_jsonl(argv_log)
        self.assertEqual(len(recorded), 1, recorded)
        self.assertNotIn("--rounds", recorded[0], recorded)
        self.assertIn("--cgroup-root", recorded[0], recorded)

    def test_extra_02_static_gates_fmt_failure(self) -> None:
        work_base, fix, fake_bin, _head = self._fixture_ext()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir, extra=["--static-gates"]), extra_env={"FAKE_CARGO_FAIL": "fmt"}
        )
        self._assert_step_failed(proc, ev_dir, "02a_cargo_fmt")
        rows = _read_jsonl(ev_dir / "steps.jsonl")
        self.assertEqual([r["id"] for r in rows], STATIC_GATE_STEP_IDS[:4], rows)
        self.assertEqual(rows[-1]["exit_code"], 1, rows[-1])
        self.assertEqual(proc.stdout.count(FAILED_MARKER_PREFIX), 1, self._diag(proc))

    def test_extra_03_static_gates_clippy_failure(self) -> None:
        work_base, fix, fake_bin, _head = self._fixture_ext()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir, extra=["--static-gates"]), extra_env={"FAKE_CARGO_FAIL": "clippy"}
        )
        self._assert_step_failed(proc, ev_dir, "02b_cargo_clippy")
        rows = _read_jsonl(ev_dir / "steps.jsonl")
        self.assertEqual([r["id"] for r in rows], STATIC_GATE_STEP_IDS[:5], rows)

    # ------------------------------------------------------------------ (2) --hardening-rounds

    def test_extra_04_hardening_rounds_passed_verbatim(self) -> None:
        work_base, fix, fake_bin, _head = self._fixture_ext()
        ev_dir = work_base / "ev"
        argv_log = work_base / "hardening_argv.jsonl"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir, extra=["--hardening-rounds", "7"]),
            extra_env={"FAKE_HARDENING_ARGV": argv_log.as_posix()},
        )
        self._assert_passed(proc, ev_dir, base.EXPECTED_STEP_IDS)
        recorded = _read_jsonl(argv_log)
        self.assertEqual(len(recorded), 1, recorded)
        argv = recorded[0]
        self.assertEqual(argv.count("--rounds"), 1, argv)
        self.assertEqual(argv[argv.index("--rounds") + 1], "7", argv)
        self.assertTrue(argv[argv.index("--out") + 1].endswith("N2/n2_linux_hardening.json"), argv)

    def test_extra_05_hardening_rounds_usage_errors(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        for bad in ("abc", "7x", "-1", ""):
            ev_dir = work_base / f"ev_{bad or 'empty'}"
            proc = self._run_final_check(fix, fake_bin, self._default_args(ev_dir, extra=["--hardening-rounds", bad]))
            diag = self._diag(proc)
            # contract D4: a non-integer value (the empty string included) is a usage error
            self.assertEqual(proc.returncode, 2, f"--hardening-rounds {bad!r}\n{diag}")
            self.assertNotIn("=== AIOS_PROJ3_RUST_ACCEPTANCE", proc.stdout, diag)
            self.assertFalse(ev_dir.exists(), f"usage error must not create the evidence dir\n{diag}")
        proc = self._run_final_check(fix, fake_bin, self._default_args(work_base / "ev_missing") + ["--hardening-rounds"])
        self.assertEqual(proc.returncode, 2, self._diag(proc))

    # ------------------------------------------------------------------ (3)(4)(5) version binding of non-git trees

    def test_extra_06_non_git_tree_bound_by_release_manifest(self) -> None:
        work_base, fix, fake_bin, head = self._build_fixture()
        commit = hashlib.sha1(b"aios phase6 release").hexdigest()
        self.assertNotEqual(commit, head)
        delivery = self._non_git_copy(
            fix, work_base / "delivery",
            release_manifest={"schema": "aios.offline_release.v1",
                              "git": {"git_commit": commit, "git_branch": "x", "git_dirty": False}},
        )
        ev_dir = work_base / "ev"
        proc = self._run_final_check(delivery, fake_bin, self._default_args(ev_dir))
        summary = self._assert_passed(proc, ev_dir, base.EXPECTED_STEP_IDS)
        git = summary["git"]
        self.assertEqual(git.get("binding_source"), "release_manifest", git)
        self.assertEqual(git.get("git_commit"), commit, git)
        self.assertEqual(git.get("git_branch"), "x", git)
        self.assertIs(git.get("git_dirty"), False, git)
        fingerprint = json.loads((ev_dir / "N0" / "nuc_env_fingerprint.json").read_text(encoding="utf-8"))
        self.assertEqual(fingerprint["git"].get("git_commit"), commit, fingerprint["git"])
        self.assertEqual(fingerprint["git"].get("binding_source"), "caller", fingerprint["git"])
        self.assertEqual(fingerprint["git"].get("git_branch"), "x", fingerprint["git"])
        self.assertIsNone(fingerprint["git"].get("repo_root"), fingerprint["git"])
        build = json.loads((ev_dir / "N1" / "build_manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(build.get("git_commit"), commit, build)
        self.assertEqual(summary["manifest"].get("verified_files"),
                         len((delivery / "FILES.sha256").read_text(encoding="utf-8").splitlines()), summary["manifest"])

    def test_extra_07_non_git_tree_without_valid_binding(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        good = hashlib.sha1(b"x").hexdigest()
        cases = {
            "none": None,
            "short": {"git": {"git_commit": "abc123", "git_branch": "x"}},
            "long": {"git": {"git_commit": good + "a", "git_branch": "x"}},
            "null": {"git": {"git_commit": None, "git_branch": "x"}},
            "uppercase": {"git": {"git_commit": good.upper(), "git_branch": "x"}},
            "git_not_dict": {"git": [good]},
            # only git.git_commit counts (contract D); a 40-hex value elsewhere must not bind the run
            "elsewhere": {"git": {"git_commit": "not-a-commit"}, "artifacts": [{"git_commit": good}]},
        }
        for name, content in cases.items():
            delivery = work_base / f"delivery_{name}"
            if content is None:
                self._non_git_copy(fix, delivery)
                self.assertFalse((delivery / "release_manifest.json").exists())
            else:
                self._non_git_copy(fix, delivery, release_manifest=content)
            ev_dir = work_base / f"ev_{name}"
            with self.subTest(case=name):
                proc = self._run_final_check(delivery, fake_bin, self._default_args(ev_dir))
                self._assert_precondition(proc, ev_dir, "NO_VERSION_BINDING")
        # --repo pointing at a directory that is not a git checkout gives no binding either
        delivery = work_base / "delivery_none"
        ev_dir = work_base / "ev_repo_not_git"
        with self.subTest(case="repo_not_git"):
            proc = self._run_final_check(
                delivery, fake_bin, self._default_args(ev_dir, extra=["--repo", (work_base / "delivery_short").as_posix()])
            )
            self._assert_precondition(proc, ev_dir, "NO_VERSION_BINDING")

    def test_extra_08_non_git_tree_bound_by_repo_option(self) -> None:
        work_base, fix, fake_bin, head = self._build_fixture()
        delivery = self._non_git_copy(fix, work_base / "delivery")
        ev_dir = work_base / "ev"
        proc = self._run_final_check(delivery, fake_bin, self._default_args(ev_dir, extra=["--repo", fix.as_posix()]))
        summary = self._assert_passed(proc, ev_dir, base.EXPECTED_STEP_IDS)
        self.assertEqual(summary["git"].get("binding_source"), "git", summary["git"])
        self.assertEqual(summary["git"].get("git_commit"), head, summary["git"])
        self.assertIs(summary["git"].get("git_dirty"), False, summary["git"])
        fingerprint = json.loads((ev_dir / "N0" / "nuc_env_fingerprint.json").read_text(encoding="utf-8"))
        self.assertEqual(fingerprint["git"].get("git_commit"), head, fingerprint["git"])
        self.assertEqual(fingerprint["git"].get("binding_source"), "git", fingerprint["git"])

    # ------------------------------------------------------------------ (6) D1: command exit 0 but checks fail

    def test_extra_09_required_cargo_test_not_reported(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir, extra=["--require-cargo-test", "no_such_cargo_test_xyz"])
        )
        failed_line, _ = self._assert_step_failed(proc, ev_dir, "04_offline_test")
        self.assertIn("no_such_cargo_test_xyz", failed_line)
        self.assertEqual(_read_jsonl(ev_dir / "steps.jsonl")[-1]["exit_code"], 1)
        # the same pattern that is reported ok passes
        ev_ok = work_base / "ev_ok"
        proc_ok = self._run_final_check(fix, fake_bin, self._default_args(ev_ok, extra=["--require-cargo-test", "fake_unit"]))
        self._assert_passed(proc_ok, ev_ok, base.EXPECTED_STEP_IDS)

    def test_extra_10_three_arm_exit0_but_invalid_report(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        override = work_base / "bench_invalid.json"
        base._write_text_lf(override, json.dumps({"status": "invalid"}) + "\n")
        ev_dir = work_base / "ev"
        proc = self._run_final_check(
            fix, fake_bin, self._default_args(ev_dir), extra_env={"FAKE_BENCH_JSON": override.as_posix()}
        )
        self._assert_step_failed(proc, ev_dir, "08_three_arm_smoke")
        self.assertEqual(_read_jsonl(ev_dir / "steps.jsonl")[-1]["exit_code"], 1)

    def test_extra_11_offline_build_failure(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        proc = self._run_final_check(fix, fake_bin, self._default_args(ev_dir), extra_env={"FAKE_CARGO_FAIL": "build"})
        self._assert_step_failed(proc, ev_dir, "03_offline_build")
        self.assertEqual(_read_jsonl(ev_dir / "steps.jsonl")[-1]["exit_code"], 1)

    def test_extra_12_not_vendor_locked(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        base._rmtree_force(fix / "rust" / "vendor")
        _commit_fixture(fix, "drop vendor")
        ev_dir = work_base / "ev"
        proc = self._run_final_check(fix, fake_bin, self._default_args(ev_dir))
        failed_line, _ = self._assert_step_failed(proc, ev_dir, "02_copy_workdir")
        self.assertIn("NOT_VENDOR_LOCKED", failed_line)

    # ------------------------------------------------------------------ D4: evidence dir must be absent or empty

    def test_extra_13_evidence_dir_not_empty(self) -> None:
        work_base, fix, fake_bin, _head = self._build_fixture()
        ev_dir = work_base / "ev"
        ev_dir.mkdir()
        stale = ev_dir / "stale.txt"
        stale.write_text("previous run\n", encoding="utf-8")
        proc = self._run_final_check(fix, fake_bin, self._default_args(ev_dir))
        self._assert_precondition(proc, ev_dir, "EVIDENCE_DIR_NOT_EMPTY")
        self.assertEqual(sorted(p.name for p in ev_dir.iterdir()), ["stale.txt"])
        self.assertEqual(stale.read_text(encoding="utf-8"), "previous run\n")
        # an existing but empty directory is accepted
        empty = work_base / "ev_empty"
        empty.mkdir()
        proc_empty = self._run_final_check(fix, fake_bin, self._default_args(empty))
        self._assert_passed(proc_empty, empty, base.EXPECTED_STEP_IDS)


def load_tests(loader: unittest.TestLoader, standard_tests: unittest.TestSuite, pattern: str | None) -> unittest.TestSuite:
    names = sorted(name for name in FinalCheckRustExtraTest.__dict__ if name.startswith("test_"))
    return unittest.TestSuite(FinalCheckRustExtraTest(name) for name in names)


if __name__ == "__main__":
    unittest.main()
