"""Independent counter-example tests for tools/nuc_preflight.sh (CONTRACT.md section A)."""
from __future__ import annotations

import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools import acceptance_common  # noqa: E402

PROJECT_ROOT = acceptance_common.PROJECT_ROOT
SCRIPT_PATH = PROJECT_ROOT / "tools" / "nuc_preflight.sh"

EXPECTED_TOP_LEVEL_KEYS = {
    "schema",
    "generated_at_utc",
    "hostname",
    "user",
    "uid",
    "kernel",
    "os_release",
    "cpu",
    "memory",
    "compiler",
    "runtime",
    "probes",
    "git",
    "tools",
    "missing_tools",
    # CONTRACT amendment A1: top-level array of required tools that are present but fail their probe.
    "unusable_tools",
    "status",
    "raw_outputs",
}

EXPECTED_STANDARD_TOOLS = {
    "git",
    "python3",
    "cargo",
    "rustc",
    "maturin",
    "sha256sum",
    "systemd-run",
    "lscpu",
    "nproc",
    "free",
    "ldd",
    "gcc",
    "bwrap",
    "perf",
    "strace",
    "node",
}

DEFAULT_REQUIRED_TOOLS = (
    "git",
    "python3",
    "cargo",
    "rustc",
    "sha256sum",
    "systemd-run",
)

EXPECTED_TOOL_ENTRY_KEYS = {"required", "present", "path", "version", "exit_code"}

EXPECTED_SUBKEYS = {
    "kernel": {"sysname", "nodename", "release", "version", "machine", "uname_a"},
    "os_release": {"id", "version_id", "pretty_name", "raw"},
    "cpu": {
        "architecture",
        "model_name",
        "sockets",
        "cores_per_socket",
        "threads_per_core",
        "cpu_cores",
        "logical_cpus",
        "cpu_mhz",
    },
    "memory": {"total_bytes", "free_bytes", "available_bytes", "source"},
    "compiler": {"gcc", "ld", "rustc", "cargo", "rustc_host", "maturin"},
    "runtime": {"python3", "python3_path", "node", "systemd_run"},
    "probes": {"bwrap", "perf", "strace"},
    "git": {
        "repo_root",
        "git_commit",
        "git_branch",
        "git_dirty",
        "git_modified_count",
        "git_untracked_count",
        # CONTRACT amendment A2: "git" (resolved from a checkout) or "caller" (AIOS_GIT_COMMIT passed down).
        "binding_source",
    },
    "missing_tools": {"required", "optional"},
}

HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
MSYS_DRIVE_RE = re.compile(r"^/([a-zA-Z])/(.*)$")
WIN_ABS_RE = re.compile(r"^[A-Za-z]:[/\\]")


def _git_repo_root() -> Path:
    proc = subprocess.run(
        ["git", "-C", str(PROJECT_ROOT), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        check=True,
    )
    return Path(proc.stdout.strip())


def _git_head(repo: Path) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        check=True,
    )
    return proc.stdout.strip()


def _resolve_reported_path(raw: str, bash: str | None = None) -> Path:
    candidate = Path(raw)
    if candidate.exists():
        return candidate
    if sys.platform == "win32" and raw.startswith("/"):
        if bash:
            proc = subprocess.run(
                [bash, "-c", 'cygpath -w "$1"', "_", raw],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=30,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return Path(proc.stdout.strip())
        match = MSYS_DRIVE_RE.match(raw)
        if match:
            drive, rest = match.group(1).upper(), match.group(2)
            return Path(f"{drive}:/{rest}")
    return candidate


def _is_absolute_path_str(raw: str) -> bool:
    return raw.startswith("/") or bool(WIN_ABS_RE.match(raw))


def _prepend_path(env: dict[str, str], directory: Path) -> dict[str, str]:
    updated = dict(env)
    path_key = "PATH"
    if sys.platform == "win32":
        for key in updated:
            if key.upper() == "PATH":
                path_key = key
                break
    existing = updated.get(path_key, "")
    updated[path_key] = f"{directory}{os.pathsep}{existing}" if existing else str(directory)
    return updated


def _write_fake_tool(bin_dir: Path, name: str, script_bytes: bytes) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool_path = bin_dir / name
    tool_path.write_bytes(script_bytes)
    mode = tool_path.stat().st_mode
    tool_path.chmod(mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return tool_path


class TestNucPreflight(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.bash = acceptance_common.find_bash()
        if not cls.bash:
            raise unittest.SkipTest("usable bash executable not found")
        cls.repo_root = _git_repo_root()
        cls.expected_head = _git_head(cls.repo_root)

    def _run(
        self,
        args: list[str],
        *,
        extra_env: dict[str, str] | None = None,
        prepend_bin: Path | None = None,
        timeout: int = 120,
    ) -> subprocess.CompletedProcess[str]:
        self.assertTrue(SCRIPT_PATH.is_file(), f"missing tool under test: {SCRIPT_PATH}")
        env, _ = acceptance_common.scrubbed_env(extra=extra_env)
        if prepend_bin is not None:
            env = _prepend_path(env, prepend_bin)
        return subprocess.run(
            [self.bash, SCRIPT_PATH.as_posix(), *args],
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )

    def _generate_minimal(self, out_dir: Path, extra_args: list[str] | None = None):
        args = [
            "--out-dir",
            out_dir.as_posix(),
            "--no-default-requirements",
            "--require",
            "git",
            "--require",
            "sha256sum",
        ]
        if extra_args:
            args.extend(extra_args)
        proc = self._run(args)
        self.assertEqual(
            proc.returncode,
            0,
            f"expected rc 0, got {proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
        )
        json_path = out_dir / "nuc_env_fingerprint.json"
        self.assertTrue(json_path.is_file(), f"fingerprint JSON not written at {json_path}")
        raw_text = json_path.read_bytes().decode("utf-8")
        data = json.loads(raw_text)
        return proc, json_path, data

    # ------------------------------------------------------------------
    # Category 1: Correct input
    # ------------------------------------------------------------------

    def test_correct_minimal_requirements_fingerprint(self) -> None:
        canary = "aios_preflight_env_canary_do_not_dump_9f3c"
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                    "--require",
                    "sha256sum",
                ],
                extra_env={"AIOS_PREFLIGHT_CANARY": canary},
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )

            stdout_lines = proc.stdout.splitlines()
            self.assertTrue(stdout_lines, "stdout was empty")
            last_line = stdout_lines[-1]
            self.assertTrue(
                last_line.startswith("FINGERPRINT "),
                f"last stdout line must start with 'FINGERPRINT ', got: {last_line!r}",
            )
            reported_str = last_line[len("FINGERPRINT ") :].strip()
            self.assertTrue(
                _is_absolute_path_str(reported_str),
                f"FINGERPRINT path must be absolute, got: {reported_str!r}",
            )
            reported_path = _resolve_reported_path(reported_str, self.bash)
            self.assertTrue(
                reported_path.is_file(),
                f"FINGERPRINT path does not exist: {reported_str!r} -> {reported_path}",
            )
            expected_json_path = out_dir / "nuc_env_fingerprint.json"
            self.assertEqual(reported_path.resolve(), expected_json_path.resolve())

            raw_bytes = reported_path.read_bytes()
            raw_text = raw_bytes.decode("utf-8")
            self.assertNotIn(canary, raw_text, "environment variable value leaked into fingerprint JSON")
            data = json.loads(raw_text)
            self.assertIsInstance(data, dict)

            self.assertEqual(set(data.keys()), EXPECTED_TOP_LEVEL_KEYS)
            self.assertEqual(data["schema"], "aios.nuc_env_fingerprint.v1")
            self.assertEqual(data["status"], "ok")
            self.assertIsInstance(data["generated_at_utc"], str)
            self.assertTrue(data["generated_at_utc"])

            for section, expected_keys in EXPECTED_SUBKEYS.items():
                self.assertIsInstance(data[section], dict, f"{section} must be a dict")
                self.assertEqual(
                    set(data[section].keys()),
                    expected_keys,
                    f"{section} keys mismatch",
                )

            git_info = data["git"]
            self.assertIsInstance(git_info["git_commit"], str)
            self.assertRegex(git_info["git_commit"], HEX40_RE)
            self.assertEqual(git_info["git_commit"], self.expected_head)
            self.assertIsInstance(git_info["git_dirty"], bool)

            self.assertIsInstance(data["kernel"]["uname_a"], str)
            self.assertTrue(data["kernel"]["uname_a"].strip())

            tools = data["tools"]
            self.assertIsInstance(tools, dict)
            self.assertEqual(set(tools.keys()), EXPECTED_STANDARD_TOOLS)
            for name, entry in tools.items():
                self.assertIsInstance(entry, dict, f"tools.{name} must be a dict")
                self.assertEqual(
                    set(entry.keys()),
                    EXPECTED_TOOL_ENTRY_KEYS,
                    f"tools.{name} keys mismatch",
                )
                expected_req = name in {"git", "sha256sum"}
                self.assertIs(entry["required"], expected_req, f"tools.{name}.required mismatch")
                self.assertIsInstance(entry["present"], bool)

            for req_name in ("git", "sha256sum"):
                self.assertIs(tools[req_name]["present"], True)
                self.assertIsInstance(tools[req_name]["version"], str)
                self.assertTrue(tools[req_name]["version"].strip())

            self.assertEqual(data["missing_tools"]["required"], [])
            self.assertIsInstance(data["missing_tools"]["optional"], list)

            raw_outputs = data["raw_outputs"]
            self.assertIsInstance(raw_outputs, dict)
            self.assertGreater(len(raw_outputs), 0, "raw_outputs must not be empty")
            for raw_name, entry in raw_outputs.items():
                self.assertIsInstance(entry, dict, f"raw_outputs.{raw_name} must be a dict")
                self.assertEqual(set(entry.keys()), {"file", "sha256"})
                rel_file = entry["file"]
                self.assertIsInstance(rel_file, str)
                self.assertFalse(
                    _is_absolute_path_str(rel_file),
                    f"raw_outputs.{raw_name}.file must be relative to out_dir: {rel_file!r}",
                )
                raw_file_path = out_dir / rel_file
                self.assertTrue(
                    raw_file_path.is_file(),
                    f"raw_outputs.{raw_name} file missing: {raw_file_path}",
                )
                if entry["sha256"] is not None:
                    self.assertRegex(entry["sha256"], HEX64_RE)
                    self.assertEqual(
                        entry["sha256"],
                        acceptance_common.sha256_file(raw_file_path),
                        f"sha256 mismatch for {rel_file}",
                    )

    def test_correct_explicit_repo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            _, _, data = self._generate_minimal(out_dir, ["--repo", self.repo_root.as_posix()])
            self.assertEqual(data["status"], "ok")
            self.assertEqual(data["git"]["git_commit"], self.expected_head)

    def test_correct_verify_untampered(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            _, json_path, _ = self._generate_minimal(out_dir)
            verify_proc = self._run(["--verify", json_path.as_posix()])
            self.assertEqual(
                verify_proc.returncode,
                0,
                f"verify failed: rc={verify_proc.returncode}\nstdout:\n{verify_proc.stdout}\nstderr:\n{verify_proc.stderr}",
            )

    # ------------------------------------------------------------------
    # Category 2: Content tamper
    # ------------------------------------------------------------------

    def test_tamper_raw_file_appended_byte(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            _, json_path, data = self._generate_minimal(out_dir)
            target_entry = next(
                (entry for entry in data["raw_outputs"].values() if entry.get("sha256")),
                None,
            )
            self.assertIsNotNone(target_entry, "no hashed raw_outputs entry found to tamper with")
            rel_file = target_entry["file"]
            raw_path = out_dir / rel_file
            with open(raw_path, "ab") as handle:
                handle.write(b"X")

            verify_proc = self._run(["--verify", json_path.as_posix()])
            self.assertEqual(
                verify_proc.returncode,
                1,
                f"expected rc 1 on tampered raw file, got {verify_proc.returncode}\nstderr:\n{verify_proc.stderr}",
            )
            self.assertIn("TAMPERED", verify_proc.stderr)
            self.assertIn(Path(rel_file).name, verify_proc.stderr)

    def test_tamper_raw_file_deleted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            _, json_path, data = self._generate_minimal(out_dir)
            target_entry = next(iter(data["raw_outputs"].values()))
            rel_file = target_entry["file"]
            (out_dir / rel_file).unlink()

            verify_proc = self._run(["--verify", json_path.as_posix()])
            self.assertEqual(
                verify_proc.returncode,
                1,
                f"expected rc 1 on deleted raw file, got {verify_proc.returncode}\nstderr:\n{verify_proc.stderr}",
            )
            self.assertIn("MISSING_RAW", verify_proc.stderr)
            self.assertIn(Path(rel_file).name, verify_proc.stderr)

    def test_tamper_corrupted_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            _, json_path, _ = self._generate_minimal(out_dir)
            json_path.write_text("{not valid json!!! corrupted", encoding="utf-8")

            verify_proc = self._run(["--verify", json_path.as_posix()])
            self.assertEqual(
                verify_proc.returncode,
                1,
                f"expected rc 1 on corrupted JSON, got {verify_proc.returncode}\nstderr:\n{verify_proc.stderr}",
            )
            self.assertIn("INVALID", verify_proc.stderr)

    def test_tamper_weird_tool_output_escaping(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_bin = tmp_path / "fake_bin"
            out_dir = tmp_path / "fp"
            _write_fake_tool(
                fake_bin,
                "weird",
                b"#!/bin/sh\n"
                b"printf 'a \"quoted\" \\\\ backslash \\t \\001 \xe4\xb8\xad\xe6\x96\x87\\n'\n",
            )
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                    "--require",
                    "sha256sum",
                    "--require",
                    "weird",
                ],
                prepend_bin=fake_bin,
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            json_path = out_dir / "nuc_env_fingerprint.json"
            data = json.loads(json_path.read_bytes().decode("utf-8"))
            self.assertIn("weird", data["tools"])
            weird = data["tools"]["weird"]
            self.assertIs(weird["present"], True)
            self.assertIs(weird["required"], True)
            self.assertIsInstance(weird["version"], str)
            self.assertIn("quoted", weird["version"])
            self.assertIn("backslash", weird["version"])
            self.assertIn("中文", weird["version"])

    # ------------------------------------------------------------------
    # Category 3: Sub-command failure
    # ------------------------------------------------------------------

    def test_subcommand_failure_broken_tool_nonzero_exit(self) -> None:
        broken_script = (
            b"#!/bin/sh\n"
            b"printf 'garbage stderr \"boom\" \\\\ fail\\n' >&2\n"
            b"exit 3\n"
        )
        # CONTRACT amendment A1: a *required* tool that is present but fails its probe is unusable -> exit 4.
        with self.subTest("required_broken_tool_is_unusable"), tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_bin = tmp_path / "fake_bin"
            out_dir = tmp_path / "fp"
            _write_fake_tool(fake_bin, "broken", broken_script)
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                    "--require",
                    "sha256sum",
                    "--require",
                    "broken",
                ],
                prepend_bin=fake_bin,
            )
            diag = f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            self.assertEqual(proc.returncode, 4, diag)
            self.assertIn("UNUSABLE_REQUIRED_TOOL broken (exit 3)", proc.stderr, diag)
            data = json.loads((out_dir / "nuc_env_fingerprint.json").read_bytes().decode("utf-8"))
            self.assertEqual(data["status"], "incomplete")
            self.assertEqual(data["git"]["git_commit"], self.expected_head)
            self.assertIn({"name": "broken", "exit_code": 3}, data["unusable_tools"])
            self.assertNotIn("broken", data["missing_tools"]["required"])
            broken = data["tools"]["broken"]
            self.assertIs(broken["present"], True)
            self.assertEqual(broken["exit_code"], 3)
            self.assertIsNone(broken["version"])

        # CONTRACT amendment A1: an *optional* tool that fails its probe is only recorded, exit stays 0.
        with self.subTest("optional_broken_tool_is_recorded_only"), tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_bin = tmp_path / "fake_bin"
            out_dir = tmp_path / "fp"
            # perf, not strace: Git for Windows ships /usr/bin/strace, which would shadow a fake strace.
            _write_fake_tool(fake_bin, "perf", broken_script)
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                    "--require",
                    "sha256sum",
                ],
                prepend_bin=fake_bin,
            )
            diag = f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            self.assertEqual(proc.returncode, 0, diag)
            self.assertNotIn("UNUSABLE_REQUIRED_TOOL", proc.stderr, diag)
            data = json.loads((out_dir / "nuc_env_fingerprint.json").read_bytes().decode("utf-8"))
            self.assertEqual(data["status"], "ok")
            self.assertEqual(data["unusable_tools"], [])
            perf = data["tools"]["perf"]
            self.assertIs(perf["required"], False)
            self.assertIs(perf["present"], True)
            self.assertEqual(perf["exit_code"], 3)
            self.assertIsNone(perf["version"])

    def test_correct_caller_binding_outside_git(self) -> None:
        """CONTRACT amendment A2: without --repo, a 40-hex AIOS_GIT_COMMIT binds a non-git copy."""
        commit = "0123456789abcdef0123456789abcdef01234567"
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            tools_dir = tmp_path / "delivery" / "tools"
            tools_dir.mkdir(parents=True)
            shutil.copyfile(SCRIPT_PATH, tools_dir / "nuc_preflight.sh")
            out_dir = tmp_path / "fp"
            env, _ = acceptance_common.scrubbed_env(
                extra={"AIOS_GIT_COMMIT": commit, "AIOS_GIT_BRANCH": "release-x", "AIOS_GIT_DIRTY": "false"}
            )
            proc = subprocess.run(
                [self.bash, (tools_dir / "nuc_preflight.sh").as_posix(), "--out-dir", out_dir.as_posix(),
                 "--no-default-requirements", "--require", "git"],
                cwd=str(tmp_path),
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=120,
            )
            diag = f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            self.assertEqual(proc.returncode, 0, diag)
            data = json.loads((out_dir / "nuc_env_fingerprint.json").read_bytes().decode("utf-8"))
            self.assertEqual(data["git"]["git_commit"], commit)
            self.assertEqual(data["git"]["git_branch"], "release-x")
            self.assertIs(data["git"]["git_dirty"], False)
            self.assertEqual(data["git"]["binding_source"], "caller")
            self.assertIsNone(data["git"]["git_modified_count"])

            # Without the caller binding the same non-git copy cannot bind: fatal exit 1.
            env_no, _ = acceptance_common.scrubbed_env()
            env_no.pop("AIOS_GIT_COMMIT", None)
            proc = subprocess.run(
                [self.bash, (tools_dir / "nuc_preflight.sh").as_posix(), "--out-dir", (tmp_path / "fp2").as_posix(),
                 "--no-default-requirements", "--require", "git"],
                cwd=str(tmp_path),
                env=env_no,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=120,
            )
            self.assertEqual(proc.returncode, 1, f"rc={proc.returncode}\nstderr:\n{proc.stderr}")
            self.assertIn("ERROR", proc.stderr)

    def test_subcommand_failure_probe_timeout_bounded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_bin = tmp_path / "fake_bin"
            out_dir = tmp_path / "fp"
            _write_fake_tool(
                fake_bin,
                "perf",
                b"#!/bin/sh\nexec sleep 60\n",
            )
            start = time.monotonic()
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                    "--require",
                    "sha256sum",
                ],
                prepend_bin=fake_bin,
                timeout=90,
            )
            elapsed = time.monotonic() - start
            self.assertLess(
                elapsed,
                60.0,
                f"probe timeout was not bounded below 60s (elapsed={elapsed:.2f}s)",
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            json_path = out_dir / "nuc_env_fingerprint.json"
            data = json.loads(json_path.read_bytes().decode("utf-8"))
            self.assertEqual(data["status"], "ok")
            self.assertIs(data["tools"]["perf"]["present"], True)
            self.assertIsNone(data["tools"]["perf"]["version"])

    # ------------------------------------------------------------------
    # Category 4: Missing precondition
    # ------------------------------------------------------------------

    def test_precondition_missing_required_tool(self) -> None:
        missing_name = "zcode_missing_tool_xyz"
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    missing_name,
                ]
            )
            self.assertEqual(
                proc.returncode,
                4,
                f"expected rc 4 for missing required tool, got {proc.returncode}\nstderr:\n{proc.stderr}",
            )
            self.assertIn(f"MISSING_REQUIRED_TOOL {missing_name}", proc.stderr)

            json_path = out_dir / "nuc_env_fingerprint.json"
            self.assertTrue(json_path.is_file(), "fingerprint JSON must still be written on rc 4")
            data = json.loads(json_path.read_bytes().decode("utf-8"))
            self.assertEqual(data["status"], "incomplete")
            self.assertIn(missing_name, data["missing_tools"]["required"])
            self.assertIn(missing_name, data["tools"])
            self.assertIs(data["tools"][missing_name]["required"], True)
            self.assertIs(data["tools"][missing_name]["present"], False)

    def test_precondition_non_git_repo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            out_dir = tmp_path / "fp"
            non_git = tmp_path / "not_a_git_repo"
            non_git.mkdir()
            proc = self._run(
                [
                    "--out-dir",
                    out_dir.as_posix(),
                    "--repo",
                    non_git.as_posix(),
                    "--no-default-requirements",
                    "--require",
                    "git",
                ]
            )
            self.assertEqual(
                proc.returncode,
                1,
                f"expected rc 1 for non-git --repo, got {proc.returncode}\nstderr:\n{proc.stderr}",
            )
            self.assertIn("ERROR", proc.stderr)

    def test_precondition_usage_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            with self.subTest("unknown_option"):
                proc = self._run(["--out-dir", out_dir.as_posix(), "--definitely-unknown-opt"])
                self.assertEqual(
                    proc.returncode,
                    2,
                    f"expected rc 2 for unknown option, got {proc.returncode}\nstderr:\n{proc.stderr}",
                )
            with self.subTest("missing_out_dir_no_args"):
                proc = self._run([])
                self.assertEqual(
                    proc.returncode,
                    2,
                    f"expected rc 2 when --out-dir is omitted, got {proc.returncode}\nstderr:\n{proc.stderr}",
                )
            with self.subTest("missing_out_dir_with_flag"):
                proc = self._run(["--no-default-requirements"])
                self.assertEqual(
                    proc.returncode,
                    2,
                    f"expected rc 2 when --out-dir is missing, got {proc.returncode}\nstderr:\n{proc.stderr}",
                )

    def test_precondition_default_requirements(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "fp"
            proc = self._run(["--out-dir", out_dir.as_posix()])

            json_path = out_dir / "nuc_env_fingerprint.json"
            self.assertTrue(
                json_path.is_file(),
                f"fingerprint JSON missing (rc={proc.returncode})\nstderr:\n{proc.stderr}",
            )
            data = json.loads(json_path.read_bytes().decode("utf-8"))

            for name in EXPECTED_STANDARD_TOOLS:
                self.assertIs(
                    data["tools"][name]["required"],
                    name in DEFAULT_REQUIRED_TOOLS,
                    f"default required flag wrong for {name}",
                )

            # The tool resolves names inside bash (on Windows: Git Bash, whose /usr/bin carries sha256sum), so the
            # host's view must come from the same shell, not from the Windows PATH seen by shutil.which.
            probe_env, _ = acceptance_common.scrubbed_env()
            host_missing = []
            for name in DEFAULT_REQUIRED_TOOLS:
                found = subprocess.run(
                    [self.bash, "-c", 'command -v "$1" >/dev/null 2>&1', "_", name],
                    env=probe_env,
                    capture_output=True,
                    timeout=30,
                )
                if found.returncode != 0:
                    host_missing.append(name)
            reported_missing = data["missing_tools"]["required"]

            for name in host_missing:
                self.assertIn(
                    name,
                    reported_missing,
                    f"host-absent default tool {name} missing from missing_tools.required",
                )

            if host_missing or reported_missing:
                self.assertEqual(
                    proc.returncode,
                    4,
                    f"expected rc 4 when default tools missing ({reported_missing}), got {proc.returncode}\nstderr:\n{proc.stderr}",
                )
                self.assertEqual(data["status"], "incomplete")
                for name in reported_missing:
                    self.assertIn(
                        f"MISSING_REQUIRED_TOOL {name}",
                        proc.stderr,
                        f"missing default tool {name} not reported on stderr",
                    )
                    self.assertIs(data["tools"][name]["present"], False)
            else:
                self.assertEqual(
                    proc.returncode,
                    0,
                    f"expected rc 0 when all default tools present, got {proc.returncode}\nstderr:\n{proc.stderr}",
                )
                self.assertEqual(data["status"], "ok")


if __name__ == "__main__":
    unittest.main()
