"""Independent counter-example tests for tools/verify_tree.py (Contract E)
and tools/package_offline_release.py (Contract F).

Derived exclusively from CONTRACT.md sections E & F. Stdlib unittest only;
all outputs live inside cleaned temporary directories; never touches source tree
or reports/. Heavy tests needing a real Rust toolchain are gated on
AIOS_PHASE6_TOOLCHAIN_BIN.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tools import acceptance_common as common
from tools import package_offline_release as pkg

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VERIFY_TOOL = PROJECT_ROOT / "tools" / "verify_tree.py"
PACKAGE_TOOL = PROJECT_ROOT / "tools" / "package_offline_release.py"

ALLOWED_LICENSES = {
    "MIT",
    "Apache-2.0",
    "BSD-3-Clause",
    "BSD-2-Clause",
    "ISC",
    "Zlib",
    "Unicode-3.0",
}
ALLOWED_EXCEPTIONS = {"LLVM-exception"}
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


def _force_rmtree(path: Path) -> None:
    def _on_error(func, target, _exc):
        try:
            os.chmod(target, stat.S_IWRITE | stat.S_IREAD)
        except OSError:
            pass
        func(target)

    if path.exists():
        shutil.rmtree(path, onerror=_on_error)


@contextlib.contextmanager
def _temp_dir(prefix: str = "aios_p6_pkg_test_"):
    path = Path(tempfile.mkdtemp(prefix=prefix))
    try:
        yield path
    finally:
        _force_rmtree(path)


def _run_tool(tool_path: Path, args: list[str], *, env: dict[str, str] | None = None, timeout: int = 120):
    return subprocess.run(
        [sys.executable, "-B", str(tool_path), *args],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


def _parse_json_stdout(proc: subprocess.CompletedProcess) -> dict:
    text = proc.stdout.strip()
    if not text:
        raise AssertionError(f"Expected JSON on stdout, got empty stdout (rc={proc.returncode}, stderr={proc.stderr!r})")
    try:
        return json.loads(text)
    except ValueError as exc:
        raise AssertionError(
            f"Stdout is not valid JSON ({exc}): stdout={proc.stdout!r}, stderr={proc.stderr!r}"
        ) from exc


def _write_tree_and_manifest(root: Path, files: dict[str, bytes]) -> tuple[Path, str]:
    """Create files under ``root`` and write a compliant FILES.sha256 (UTF-8, LF, sorted)."""
    entries: list[tuple[str, str]] = []
    for rel, content in sorted(files.items()):
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        entries.append((hashlib.sha256(content).hexdigest(), rel))
    manifest = root / "FILES.sha256"
    lines = [f"{digest}  {rel}" for digest, rel in sorted(entries, key=lambda item: item[1])]
    manifest.write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    return manifest, common.sha256_file(manifest)


def _contains_rel_path(items, rel_path: str) -> bool:
    for item in items or []:
        if isinstance(item, str) and item == rel_path:
            return True
        if isinstance(item, dict) and (item.get("path") == rel_path or item.get("file") == rel_path):
            return True
    return False


def _toolchain_bin() -> Path | None:
    raw = os.environ.get("AIOS_PHASE6_TOOLCHAIN_BIN", "").strip()
    if not raw:
        return None
    tc = Path(raw)
    if not tc.is_dir():
        return None
    cargo = tc / ("cargo.exe" if sys.platform == "win32" else "cargo")
    rustc = tc / ("rustc.exe" if sys.platform == "win32" else "rustc")
    if cargo.is_file() and rustc.is_file():
        return tc
    return None


def _toolchain_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = os.environ.copy()
    tc = _toolchain_bin()
    if tc is not None:
        tc_str = str(tc)
        cur_path = env.get("PATH", "")
        parts = cur_path.split(os.pathsep) if cur_path else []
        if tc_str not in parts:
            env["PATH"] = tc_str + (os.pathsep + cur_path if cur_path else "")
    if extra:
        env.update(extra)
    return env


def _init_git_repo(repo: Path) -> None:
    def _git(*args: str) -> None:
        proc = subprocess.run(
            ["git", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr or proc.stdout}")

    _git("init")
    _git("config", "user.name", "Phase6 Tester")
    _git("config", "user.email", "phase6-tester@example.invalid")
    _git("config", "commit.gpgsign", "false")


def _git_add_commit(repo: Path, message: str = "init") -> None:
    for args in (("add", "."), ("commit", "-m", message)):
        proc = subprocess.run(
            ["git", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr or proc.stdout}")


def _format_drill_failure(label: str, proc: subprocess.CompletedProcess, out_dir: Path) -> str:
    parts = [f"{label} (rc={proc.returncode})", f"stdout:\n{proc.stdout}", f"stderr:\n{proc.stderr}"]
    report_path = out_dir / "package_report.json"
    if report_path.is_file():
        try:
            report = common.read_json(report_path)
            manifest_path = Path(report["delivery"]) / "release_manifest.json"
            if manifest_path.is_file():
                manifest = common.read_json(manifest_path)
                parts.append(f"missing_artifacts={manifest.get('missing_artifacts')!r}")
                parts.append(f"artifacts={manifest.get('artifacts')!r}")
                parts.append(f"license_audit={manifest.get('license_audit')!r}")
                parts.append(f"steps={[(s.get('name'), s.get('status'), s.get('exit_code')) for s in manifest.get('steps', [])]!r}")
        except (OSError, ValueError, KeyError) as exc:
            parts.append(f"(could not read manifest detail: {exc})")
    return "\n".join(parts)


def _copy_project_as_standalone_git_root(dest: Path) -> None:
    """Copy tracked files of PROJECT_ROOT into ``dest`` and initialize a standalone throwaway git repo."""
    ls_proc = subprocess.run(
        ["git", "-C", str(PROJECT_ROOT), "ls-files", "-z", "--", "."],
        capture_output=True,
        timeout=60,
    )
    if ls_proc.returncode != 0:
        raise RuntimeError(f"git ls-files failed: {ls_proc.stderr!r}")
    dest.mkdir(parents=True, exist_ok=True)
    for rel in ls_proc.stdout.decode("utf-8").split("\0"):
        if not rel:
            continue
        src = PROJECT_ROOT / rel
        if not src.is_file():
            continue
        dst = dest / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
    _init_git_repo(dest)
    _git_add_commit(dest, "standalone fixture")


def _dep_allowed(matcher, dep_name: str) -> bool:
    if isinstance(matcher, re.Pattern):
        return bool(matcher.search(dep_name))
    if callable(matcher):
        return bool(matcher(dep_name))
    if isinstance(matcher, (list, tuple, set, frozenset)):
        flags = re.IGNORECASE if sys.platform == "win32" else 0
        for pat in matcher:
            if isinstance(pat, re.Pattern):
                if pat.search(dep_name):
                    return True
            elif isinstance(pat, str):
                if re.search(pat, dep_name, flags):
                    return True
            else:
                raise AssertionError(f"Unexpected entry in allowed_dependencies(): {pat!r}")
        return False
    raise AssertionError(f"Unexpected return type from allowed_dependencies(): {type(matcher)!r}")


# =============================================================================
# Section E: tools/verify_tree.py
# =============================================================================


class TestVerifyTree(unittest.TestCase):
    """Counter-example tests for tools/verify_tree.py (Contract E)."""

    def test_correct_verify_tree_valid_with_non_ascii(self):
        with _temp_dir() as tmp:
            files = {
                "README.txt": b"hello world\n",
                "sub/data.bin": bytes(range(256)),
                "sub/\u4e2d\u6587\u8bf4\u660e.txt": "中文内容验证\n".encode("utf-8"),
            }
            _, expected_manifest_sha = _write_tree_and_manifest(tmp, files)

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr!r}, stdout={proc.stdout!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], True)
            self.assertEqual(data["verified_files"], len(files))
            self.assertEqual(data["filename_aliases"], {})
            self.assertEqual(data["untracked"], [])
            self.assertEqual(data["missing"], [])
            self.assertEqual(data["mismatched"], [])
            self.assertEqual(data["symlinks"], [])
            self.assertIs(data["partial_verification"], False)
            self.assertEqual(data["manifest_sha256"], expected_manifest_sha)

            # Matching --manifest-sha256 pin must also succeed.
            proc_pin = _run_tool(VERIFY_TOOL, ["--root", str(tmp), "--manifest-sha256", expected_manifest_sha])
            self.assertEqual(proc_pin.returncode, 0, proc_pin.stderr)
            self.assertIs(_parse_json_stdout(proc_pin)["ok"], True)

    def test_correct_verify_tree_exclude_glob(self):
        with _temp_dir() as tmp:
            _write_tree_and_manifest(tmp, {"a.txt": b"tracked\n"})
            untracked_bin = tmp / "rust" / "target" / "release" / "x.bin"
            untracked_bin.parent.mkdir(parents=True, exist_ok=True)
            untracked_bin.write_bytes(b"\x7fELFbinary")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp), "--exclude", "rust/target"])
            self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr!r}, stdout={proc.stdout!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], True)
            self.assertEqual(data["untracked"], [])
            self.assertIn("excluded", data)
            self.assertTrue(
                _contains_rel_path(data["excluded"], "rust/target/release/x.bin"),
                f"Expected rust/target/release/x.bin in excluded, got {data['excluded']!r}",
            )

    def test_tamper_verify_tree_modified_file(self):
        with _temp_dir() as tmp:
            _write_tree_and_manifest(tmp, {"a.txt": b"original", "sub/b.txt": b"untouched"})
            (tmp / "a.txt").write_bytes(b"tampered")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("VERIFY_FAILED", proc.stderr)
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)
            self.assertTrue(
                _contains_rel_path(data["mismatched"], "a.txt"),
                f"Expected a.txt in mismatched, got {data['mismatched']!r}",
            )

    def test_tamper_verify_tree_deleted_file(self):
        with _temp_dir() as tmp:
            _write_tree_and_manifest(tmp, {"a.txt": b"keep", "sub/gone.txt": b"bye"})
            (tmp / "sub" / "gone.txt").unlink()

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)
            self.assertTrue(
                _contains_rel_path(data["missing"], "sub/gone.txt"),
                f"Expected sub/gone.txt in missing, got {data['missing']!r}",
            )

    def test_tamper_verify_tree_untracked_file(self):
        with _temp_dir() as tmp:
            _write_tree_and_manifest(tmp, {"a.txt": b"keep"})
            (tmp / "rogue.txt").write_bytes(b"untracked payload")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)
            self.assertTrue(
                _contains_rel_path(data["untracked"], "rogue.txt"),
                f"Expected rogue.txt in untracked, got {data['untracked']!r}",
            )

    def test_tamper_verify_tree_invalid_manifest_records(self):
        valid_hex = hashlib.sha256(b"payload").hexdigest()
        bad_cases = {
            "parent_traversal": f"{valid_hex}  ../escape.txt\n",
            "embedded_dotdot": f"{valid_hex}  sub/../a.txt\n",
            "absolute_posix": f"{valid_hex}  /etc/passwd\n",
            "backslash": f"{valid_hex}  sub\\b.txt\n",
            "colon": f"{valid_hex}  C:/temp/a.txt\n",
            "duplicate": f"{valid_hex}  a.txt\n{valid_hex}  a.txt\n",
            "short_digest": f"{valid_hex[:63]}  a.txt\n",
            "uppercase_digest": f"{valid_hex.upper()}  a.txt\n",
            "non_hex_digest": f"{'g' * 64}  a.txt\n",
            "single_space_sep": f"{valid_hex} a.txt\n",
        }
        for label, manifest_text in bad_cases.items():
            with self.subTest(case=label):
                with _temp_dir() as tmp:
                    (tmp / "a.txt").write_bytes(b"payload")
                    (tmp / "FILES.sha256").write_bytes(manifest_text.encode("utf-8"))

                    proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
                    self.assertEqual(proc.returncode, 1, f"{label}: stdout={proc.stdout!r}, stderr={proc.stderr!r}")
                    data = _parse_json_stdout(proc)
                    self.assertIs(data["ok"], False)
                    self.assertTrue(
                        data.get("invalid_records"),
                        f"{label}: expected non-empty invalid_records, got {data!r}",
                    )

    def test_tamper_verify_tree_empty_manifest(self):
        with _temp_dir() as tmp:
            (tmp / "a.txt").write_bytes(b"data")
            (tmp / "FILES.sha256").write_bytes(b"")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)

    def test_tamper_verify_tree_wrong_manifest_sha256(self):
        with _temp_dir() as tmp:
            _, real_sha = _write_tree_and_manifest(tmp, {"a.txt": b"ok"})
            wrong_sha = ("0" if real_sha[0] != "0" else "1") + real_sha[1:]

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp), "--manifest-sha256", wrong_sha])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)

    def test_tamper_verify_tree_unicode_alias(self):
        payload = b"unique unicode payload content"
        digest = hashlib.sha256(payload).hexdigest()
        listed_non_ascii = "docs/\u62a5\u544a.txt"

        # Unique same-digest file in the same parent directory -> rc 0 and mapped in filename_aliases.
        with self.subTest(case="unique_alias_succeeds"):
            with _temp_dir() as tmp:
                (tmp / "docs").mkdir(parents=True, exist_ok=True)
                (tmp / "docs" / "garbled_alias.txt").write_bytes(payload)
                (tmp / "FILES.sha256").write_bytes(f"{digest}  {listed_non_ascii}\n".encode("utf-8"))

                proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
                self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
                data = _parse_json_stdout(proc)
                self.assertIs(data["ok"], True)
                self.assertEqual(data["missing"], [])
                self.assertEqual(data["untracked"], [])
                self.assertEqual(data["filename_aliases"].get(listed_non_ascii), "docs/garbled_alias.txt")

        # Two untracked files with the same digest in the same directory -> ambiguous, must fail (rc 1).
        with self.subTest(case="ambiguous_two_candidates_fails"):
            with _temp_dir() as tmp:
                (tmp / "docs").mkdir(parents=True, exist_ok=True)
                (tmp / "docs" / "cand_1.txt").write_bytes(payload)
                (tmp / "docs" / "cand_2.txt").write_bytes(payload)
                (tmp / "FILES.sha256").write_bytes(f"{digest}  {listed_non_ascii}\n".encode("utf-8"))

                proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
                self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
                data = _parse_json_stdout(proc)
                self.assertIs(data["ok"], False)

        # Same-digest file in a DIFFERENT directory must NOT satisfy the alias.
        with self.subTest(case="different_directory_rejected"):
            with _temp_dir() as tmp:
                (tmp / "other").mkdir(parents=True, exist_ok=True)
                (tmp / "other" / "garbled_alias.txt").write_bytes(payload)
                (tmp / "FILES.sha256").write_bytes(f"{digest}  {listed_non_ascii}\n".encode("utf-8"))

                proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
                self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
                self.assertIs(_parse_json_stdout(proc)["ok"], False)

    def test_tamper_verify_tree_symlink_rejected(self):
        with _temp_dir() as tmp:
            _write_tree_and_manifest(tmp, {"real.txt": b"hello"})
            link = tmp / "link.txt"
            try:
                os.symlink(tmp / "real.txt", link)
            except OSError as exc:
                self.skipTest(f"OS does not permit unprivileged symlinks: {exc}")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)
            self.assertTrue(data["symlinks"], f"Expected symlink reported in symlinks, got {data!r}")

    def test_precondition_verify_tree_missing_manifest(self):
        with _temp_dir() as tmp:
            (tmp / "a.txt").write_bytes(b"hello")

            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            data = _parse_json_stdout(proc)
            self.assertIs(data["ok"], False)
            self.assertTrue(
                any("FILES.sha256" in str(item) for item in data.get("missing", [])),
                f"Expected missing to name FILES.sha256, got {data!r}",
            )

    def test_precondition_verify_tree_nonexistent_root(self):
        with _temp_dir() as tmp:
            missing_root = tmp / "does_not_exist"
            proc = _run_tool(VERIFY_TOOL, ["--root", str(missing_root)])
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")

    def test_precondition_verify_tree_bogus_flag(self):
        proc = _run_tool(VERIFY_TOOL, ["--bogus"])
        self.assertEqual(proc.returncode, 2, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")


# =============================================================================
# Section F: tools/package_offline_release.py — pure functions
# =============================================================================


class TestPackageOfflineReleasePure(unittest.TestCase):
    """Pure-function tests for tools/package_offline_release.py (Contract F)."""

    def test_correct_spdx_parse_and_evaluate(self):
        # MIT OR Apache-2.0 -> (True, "MIT")
        node = pkg.parse_spdx("MIT OR Apache-2.0")
        self.assertEqual(node[0], "or")
        ok, selected = pkg.evaluate_license(node, ALLOWED_LICENSES, ALLOWED_EXCEPTIONS)
        self.assertIs(ok, True)
        self.assertEqual(selected, "MIT")

        # (MIT OR Apache-2.0) AND Unicode-3.0 -> True
        node = pkg.parse_spdx("(MIT OR Apache-2.0) AND Unicode-3.0")
        self.assertEqual(node[0], "and")
        ok, selected = pkg.evaluate_license(node, ALLOWED_LICENSES, ALLOWED_EXCEPTIONS)
        self.assertIs(ok, True)
        self.assertIn("MIT", selected)
        self.assertIn("Unicode-3.0", selected)

        # Apache-2.0 WITH LLVM-exception -> True
        node = pkg.parse_spdx("Apache-2.0 WITH LLVM-exception")
        self.assertEqual(node[0], "with")
        ok, selected = pkg.evaluate_license(node, ALLOWED_LICENSES, ALLOWED_EXCEPTIONS)
        self.assertIs(ok, True)
        self.assertIn("Apache-2.0", selected)
        self.assertIn("LLVM-exception", selected)

        # GPL-3.0-only -> False
        ok, _ = pkg.evaluate_license(pkg.parse_spdx("GPL-3.0-only"), ALLOWED_LICENSES, ALLOWED_EXCEPTIONS)
        self.assertIs(ok, False)

        # Unicode-DFS-2016 AND MIT -> False
        ok, _ = pkg.evaluate_license(pkg.parse_spdx("Unicode-DFS-2016 AND MIT"), ALLOWED_LICENSES, ALLOWED_EXCEPTIONS)
        self.assertIs(ok, False)

        # Apache-2.0 WITH Bison-exception-2.2 -> False
        ok, _ = pkg.evaluate_license(
            pkg.parse_spdx("Apache-2.0 WITH Bison-exception-2.2"), ALLOWED_LICENSES, ALLOWED_EXCEPTIONS
        )
        self.assertIs(ok, False)

        # MIT AND (LGPL-2.1 OR BSD-3-Clause) -> True with BSD-3-Clause selected
        ok, selected = pkg.evaluate_license(
            pkg.parse_spdx("MIT AND (LGPL-2.1 OR BSD-3-Clause)"), ALLOWED_LICENSES, ALLOWED_EXCEPTIONS
        )
        self.assertIs(ok, True)
        self.assertIn("BSD-3-Clause", selected)
        self.assertNotIn("LGPL-2.1", selected)

        # Disallowed license even with allowed exception -> False
        ok, _ = pkg.evaluate_license(
            pkg.parse_spdx("GPL-3.0-only WITH LLVM-exception"), ALLOWED_LICENSES, ALLOWED_EXCEPTIONS
        )
        self.assertIs(ok, False)

        # Malformed SPDX expressions -> ValueError
        for bad in ("MIT OR", "((MIT)", "", "   ", "OR MIT", "MIT AND", "MIT Apache-2.0", "MIT WITH", "()", "MIT )"):
            with self.subTest(malformed=bad):
                with self.assertRaises(ValueError):
                    pkg.parse_spdx(bad)

    @unittest.skipUnless(sys.platform == "win32", "sys.executable is a PE binary only on Windows")
    def test_correct_pe_imports_on_python_executable(self):
        imports = pkg.pe_imports(Path(sys.executable))
        self.assertIsInstance(imports, list)
        self.assertTrue(imports, "Expected non-empty PE import table for sys.executable")
        lowered = {name.lower() for name in imports}
        self.assertIn("kernel32.dll", lowered)

    def test_correct_allowed_dependencies(self):
        matcher = pkg.allowed_dependencies()
        if sys.platform == "win32":
            self.assertTrue(_dep_allowed(matcher, "kernel32.dll"), "Expected kernel32.dll allowed on Windows")
            self.assertTrue(_dep_allowed(matcher, "KERNEL32.DLL"), "Expected case-insensitive Windows DLL match")
        elif sys.platform == "linux":
            self.assertTrue(_dep_allowed(matcher, "libc.so.6"), "Expected libc.so.6 allowed on Linux")
        self.assertFalse(_dep_allowed(matcher, "libssl.so.3"), "Expected libssl.so.3 rejected")
        self.assertFalse(_dep_allowed(matcher, "libcustom_unlisted.so.9"), "Expected unlisted shared lib rejected")

        extended = pkg.allowed_dependencies(extra=(r"^libcustom_extra\.so\.1$",))
        self.assertTrue(_dep_allowed(extended, "libcustom_extra.so.1"))
        self.assertFalse(_dep_allowed(extended, "libssl.so.3"))

    def test_linux_loader_accepts_only_standard_system_paths(self):
        matcher = pkg.allowed_dependencies(platform="linux")
        for name in (
            "ld-linux-x86-64.so.2",
            "/lib64/ld-linux-x86-64.so.2",
            "/usr/lib64/ld-linux-aarch64.so.1",
            "/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2",
        ):
            with self.subTest(name=name):
                self.assertIsNotNone(matcher.fullmatch(name))
        for name in (
            "/tmp/ld-linux-x86-64.so.2",
            "/lib64/../tmp/ld-linux-x86-64.so.2",
            "/lib64/untrusted/ld-linux-x86-64.so.2",
            "/usr/local/lib64/ld-linux-x86-64.so.2",
            "/lib64/libssl.so.3",
        ):
            with self.subTest(name=name):
                self.assertIsNone(matcher.fullmatch(name))

    def test_linux_abi_fails_on_lookup_or_loader_errors(self):
        from unittest.mock import patch

        path = Path("/artifact/aiosd")
        ldd_output = (
            "\tlinux-vdso.so.1 (0x00007000)\n"
            "\tlibc.so.6 => /lib64/libc.so.6 (0x00006000)\n"
            "\t/lib64/ld-linux-x86-64.so.2 (0x00005000)\n"
        )
        matcher = pkg.allowed_dependencies(platform="linux")
        for stdout, stderr, code, expected in (
            (ldd_output, "", 0, True),
            (ldd_output + "\tlibm.so.6 => not found\n", "", 0, False),
            (ldd_output, "version `GLIBC_2.99' not found", 0, False),
            (ldd_output, "", 1, False),
            ("", "", 0, False),
        ):
            with self.subTest(stdout=stdout, stderr=stderr, exit_code=code):
                output = subprocess.CompletedProcess(["ldd", str(path)], code, stdout, stderr)
                with patch.object(pkg.subprocess, "run", return_value=output) as command:
                    dependencies = pkg.dynamic_dependencies(path, "linux")
                self.assertEqual(command.call_args.kwargs["env"]["LC_ALL"], "C")
                self.assertEqual(pkg.abi_check(dependencies, matcher), (expected, []))

    def test_correct_write_manifest(self):
        with _temp_dir() as tmp:
            files = {
                "z_last.txt": b"last\n",
                "a_dir/first.txt": b"first\n",
                "a_dir/\u6d4b\u8bd5.txt": "非ASCII\n".encode("utf-8"),
            }
            for rel, content in files.items():
                dest = tmp / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(content)

            result = pkg.write_manifest(tmp)
            manifest_path = tmp / "FILES.sha256"
            self.assertTrue(manifest_path.is_file(), "write_manifest must create FILES.sha256")
            raw_bytes = manifest_path.read_bytes()
            self.assertNotIn(b"\r\n", raw_bytes, "FILES.sha256 must use LF line endings")
            actual_sha = common.sha256_file(manifest_path)

            # Extract returned sha256 regardless of whether write_manifest returns str, dict, or tuple.
            returned_sha = None
            if isinstance(result, str) and SHA256_HEX_RE.match(result):
                returned_sha = result
            elif isinstance(result, dict):
                returned_sha = result.get("sha256")
            elif isinstance(result, (tuple, list)):
                for item in result:
                    if isinstance(item, str) and SHA256_HEX_RE.match(item):
                        returned_sha = item
                        break
            self.assertEqual(returned_sha, actual_sha, f"Unexpected write_manifest return value: {result!r}")

            lines = raw_bytes.decode("utf-8").splitlines()
            self.assertEqual(len(lines), len(files))
            parsed_paths = []
            for line in lines:
                self.assertRegex(line, r"^[0-9a-f]{64}  [^\r\n]+$")
                digest, rel = line.split("  ", 1)
                self.assertNotEqual(rel, "FILES.sha256", "Manifest must not list itself")
                self.assertNotIn("\\", rel, "Manifest must use POSIX forward slashes")
                self.assertEqual(digest, common.sha256_file(tmp / rel))
                parsed_paths.append(rel)
            self.assertEqual(parsed_paths, sorted(parsed_paths), "Manifest lines must be sorted by path")

            # Cross-check with verify_tree.py.
            proc = _run_tool(VERIFY_TOOL, ["--root", str(tmp), "--manifest-sha256", actual_sha])
            self.assertEqual(proc.returncode, 0, f"verify_tree failed on write_manifest output: {proc.stderr!r}")
            self.assertIs(_parse_json_stdout(proc)["ok"], True)

    def test_correct_update_notices(self):
        audit_v1 = {
            "schema": "aios.license_inventory.v1",
            "status": "pass",
            "packages": 2,
            "third_party": 1,
            "gpl_family": 0,
            "problems": [],
            "entries": [
                {
                    "name": "aios-ws",
                    "version": "0.1.0",
                    "third_party": False,
                    "spdx_declared": "MIT",
                    "spdx_effective": "MIT",
                    "selected": "MIT",
                    "leaves": [{"id": "MIT", "allowlisted": True, "gpl_family": False, "restricted": False}],
                    "license_texts": [{"file": "LICENSE", "sha256": "0" * 64}],
                    "problems": [],
                },
                {
                    "name": "alpha-crate",
                    "version": "1.2.3",
                    "third_party": True,
                    "spdx_declared": "MIT OR Apache-2.0",
                    "spdx_effective": "MIT OR Apache-2.0",
                    "selected": "MIT",
                    "leaves": [
                        {"id": "MIT", "allowlisted": True, "gpl_family": False, "restricted": False},
                        {"id": "Apache-2.0", "allowlisted": True, "gpl_family": False, "restricted": False},
                    ],
                    "license_texts": [{"file": "rust/licenses/alpha-crate-1.2.3/LICENSE-MIT", "sha256": "a" * 64}],
                    "problems": [],
                },
            ],
        }
        block_v1 = pkg.notices_block(audit_v1)
        self.assertIn("<!-- BEGIN", block_v1)
        self.assertIn("<!-- END", block_v1)
        self.assertIn("alpha-crate", block_v1)
        self.assertIn("1.2.3", block_v1)

        with _temp_dir() as tmp:
            # Case 1: file without markers -> appends block and preserves existing prose.
            no_markers = tmp / "NO_MARKERS.md"
            original_prose = "# Third-Party Notices\n\nKeep this intro prose verbatim.\n"
            no_markers.write_text(original_prose, encoding="utf-8")
            pkg.update_notices(no_markers, block_v1)
            updated = no_markers.read_text(encoding="utf-8")
            self.assertIn("Keep this intro prose verbatim.", updated)
            self.assertEqual(updated.count("<!-- BEGIN"), 1)
            self.assertEqual(updated.count("<!-- END"), 1)
            self.assertIn("alpha-crate", updated)

            # Case 2: file with markers -> replaces between markers and keeps prose before & after.
            audit_v2 = json.loads(json.dumps(audit_v1))
            audit_v2["entries"][1]["name"] = "beta-crate"
            audit_v2["entries"][1]["version"] = "9.8.7"
            audit_v2["entries"][1]["license_texts"] = [
                {"file": "rust/licenses/beta-crate-9.8.7/LICENSE-MIT", "sha256": "b" * 64}
            ]
            block_v2 = pkg.notices_block(audit_v2)

            with_markers = tmp / "WITH_MARKERS.md"
            with_markers.write_text(
                "Intro before markers.\n\n" + block_v1 + "\n\nFooter after markers.\n",
                encoding="utf-8",
            )
            pkg.update_notices(with_markers, block_v2)
            replaced = with_markers.read_text(encoding="utf-8")
            self.assertIn("Intro before markers.", replaced)
            self.assertIn("Footer after markers.", replaced)
            self.assertEqual(replaced.count("<!-- BEGIN"), 1)
            self.assertEqual(replaced.count("<!-- END"), 1)
            self.assertNotIn("alpha-crate", replaced)
            self.assertIn("beta-crate", replaced)
            self.assertIn("9.8.7", replaced)

    def test_correct_expected_artifacts(self):
        metadata = {
            "packages": [
                {
                    "name": "demo-ws",
                    "version": "0.1.0",
                    "targets": [
                        {"name": "demo-bin", "kind": ["bin"]},
                        {"name": "demo_native", "kind": ["cdylib"]},
                        {"name": "demo_core", "kind": ["rlib"]},
                    ],
                }
            ]
        }
        with _temp_dir() as tmp:
            target_dir = tmp / "target"
            artifacts = pkg.expected_artifacts(metadata, target_dir)
            self.assertIsInstance(artifacts, list)
            by_name = {item["name"]: item for item in artifacts}
            self.assertIn("demo-bin", by_name)
            self.assertIn("demo_native", by_name)
            self.assertNotIn("demo_core", by_name)
            self.assertEqual(by_name["demo-bin"]["kind"], "bin")
            self.assertEqual(by_name["demo_native"]["kind"], "cdylib")


# =============================================================================
# Section F: tools/package_offline_release.py — preconditions & failures
# =============================================================================


class TestPackageOfflineReleasePreconditions(unittest.TestCase):
    """Precondition and usage-error tests for tools/package_offline_release.py."""

    def test_precondition_package_nonempty_out(self):
        with _temp_dir() as tmp:
            out_dir = tmp / "out"
            out_dir.mkdir()
            sentinel = out_dir / "existing.txt"
            sentinel.write_text("do not clobber", encoding="utf-8")

            proc = _run_tool(PACKAGE_TOOL, ["--project", str(PROJECT_ROOT), "--out", str(out_dir)])
            self.assertEqual(proc.returncode, 4, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("PRECONDITION_FAILED", proc.stderr)
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "do not clobber")

    def test_precondition_package_missing_cargo_lock(self):
        with _temp_dir() as tmp:
            proj = tmp / "proj"
            proj.mkdir()
            _init_git_repo(proj)
            (proj / "README.md").write_text("no cargo lock\n", encoding="utf-8")
            _git_add_commit(proj)
            out_dir = tmp / "out"

            proc = _run_tool(PACKAGE_TOOL, ["--project", str(proj), "--out", str(out_dir)])
            self.assertEqual(proc.returncode, 4, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("PRECONDITION_FAILED", proc.stderr)

    def test_precondition_package_missing_out_flag(self):
        proc = _run_tool(PACKAGE_TOOL, ["--project", str(PROJECT_ROOT)])
        self.assertEqual(proc.returncode, 2, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")

    def test_precondition_package_not_git_repo(self):
        with _temp_dir() as tmp:
            proj = tmp / "not_a_repo"
            (proj / "rust").mkdir(parents=True)
            (proj / "rust" / "Cargo.lock").write_text("# dummy\n", encoding="utf-8")
            out_dir = tmp / "out"

            proc = _run_tool(PACKAGE_TOOL, ["--project", str(proj), "--out", str(out_dir)])
            self.assertEqual(proc.returncode, 4, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("PRECONDITION_FAILED", proc.stderr)

    def test_precondition_package_missing_tracked_file(self):
        with _temp_dir() as tmp:
            proj = tmp / "proj"
            (proj / "rust").mkdir(parents=True)
            (proj / "rust" / "Cargo.lock").write_text("version = 3\n", encoding="utf-8")
            tracked = proj / "tracked.txt"
            tracked.write_text("present at commit\n", encoding="utf-8")
            _init_git_repo(proj)
            _git_add_commit(proj)
            tracked.unlink()
            out_dir = tmp / "out"

            proc = _run_tool(PACKAGE_TOOL, ["--project", str(proj), "--out", str(out_dir)])
            self.assertEqual(proc.returncode, 4, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("PRECONDITION_FAILED", proc.stderr)

    def test_precondition_package_missing_toolchain(self):
        git_exe = shutil.which("git")
        if not git_exe:
            self.skipTest("git not available on PATH")
        with _temp_dir() as tmp:
            out_dir = tmp / "out"
            fake_home = tmp / "empty_home"
            fake_home.mkdir()
            git_dir = Path(git_exe).resolve().parent
            has_cargo_beside_git = (
                (git_dir / "cargo").exists()
                or (git_dir / "cargo.exe").exists()
                or (git_dir / "rustc").exists()
                or (git_dir / "rustc.exe").exists()
            )
            if has_cargo_beside_git:
                isolated_bin = tmp / "bin_only_git"
                isolated_bin.mkdir()
                try:
                    os.symlink(git_exe, isolated_bin / Path(git_exe).name)
                except OSError:
                    self.skipTest("Cannot isolate git from cargo/rustc on this host")
                path_parts = [str(isolated_bin)]
            else:
                path_parts = [str(git_dir)]

            if sys.platform == "win32":
                sys_root = os.environ.get("SYSTEMROOT", r"C:\Windows")
                path_parts.append(str(Path(sys_root) / "System32"))

            env = {
                key: value
                for key, value in os.environ.items()
                if key.upper() not in {"AIOS_PHASE6_TOOLCHAIN_BIN", "CARGO_HOME", "RUSTUP_HOME"}
            }
            env["PATH"] = os.pathsep.join(path_parts)
            env["HOME"] = str(fake_home)
            env["USERPROFILE"] = str(fake_home)

            proc = _run_tool(PACKAGE_TOOL, ["--project", str(PROJECT_ROOT), "--out", str(out_dir)], env=env)
            self.assertEqual(proc.returncode, 4, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")
            self.assertIn("PRECONDITION_FAILED", proc.stderr)


# =============================================================================
# Section F: tools/package_offline_release.py — gated real-toolchain tests
# =============================================================================


@unittest.skipUnless(
    _toolchain_bin() is not None,
    "Gated heavy test: set AIOS_PHASE6_TOOLCHAIN_BIN to a directory containing cargo and rustc",
)
class TestPackageOfflineReleaseHeavy(unittest.TestCase):
    """Real-toolchain tests for tools/package_offline_release.py (Contract F)."""

    def test_subcommand_failure_package_bad_cargo_lock_and_credential_scrubbing(self):
        fake_secret = "sk-phase6testsecret1234567890abcdef"
        with _temp_dir() as tmp:
            proj = tmp / "broken_proj"
            (proj / "rust" / "src").mkdir(parents=True)
            (proj / "rust" / "Cargo.toml").write_text(
                '[package]\nname = "broken-demo"\nversion = "0.1.0"\nedition = "2021"\nlicense = "MIT"\n',
                encoding="utf-8",
            )
            (proj / "rust" / "src" / "lib.rs").write_text("pub fn x() -> u32 { 1 }\n", encoding="utf-8")
            (proj / "rust" / "Cargo.lock").write_text("THIS IS NOT VALID TOML = [[[\n", encoding="utf-8")
            _init_git_repo(proj)
            _git_add_commit(proj)

            out_dir = tmp / "out"
            env = _toolchain_env({"OPENAI_API_KEY": fake_secret})
            proc = _run_tool(
                PACKAGE_TOOL,
                ["--project", str(proj), "--out", str(out_dir), "--maturin", "no"],
                env=env,
                timeout=180,
            )
            self.assertEqual(proc.returncode, 1, f"stdout={proc.stdout!r}, stderr={proc.stderr!r}")

            report_path = out_dir / "package_report.json"
            self.assertTrue(report_path.is_file(), "package_report.json must still be written on step failure")
            report = common.read_json(report_path)
            self.assertEqual(report["schema"], "aios.package_report.v1")
            self.assertEqual(report["overall"], "failed")
            self.assertEqual(report["exit_code"], 1)
            self.assertEqual(report["credentials"]["findings"], 0)

            delivery = Path(report["delivery"])
            manifest_path = delivery / "release_manifest.json"
            self.assertTrue(manifest_path.is_file(), "release_manifest.json must be kept on step failure")
            manifest = common.read_json(manifest_path)
            self.assertEqual(manifest["overall"], "failed")
            failed_steps = [s for s in manifest.get("steps", []) if s.get("status") == "fail"]
            self.assertTrue(failed_steps, f"Expected a failed step recorded, got {manifest.get('steps')!r}")
            self.assertTrue(
                Path(failed_steps[0]["log_path"]).is_file(),
                f"Failed step log must exist: {failed_steps[0]!r}",
            )

            # Credential must never leak into any output file or log.
            for file_path in out_dir.rglob("*"):
                if file_path.is_file():
                    text = file_path.read_bytes().decode("utf-8", errors="replace")
                    self.assertNotIn(fake_secret, text, f"Secret leaked into {file_path}")

    def test_correct_package_full_drill(self):
        before_status = subprocess.run(
            ["git", "-C", str(PROJECT_ROOT), "status", "--porcelain"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        ).stdout

        with _temp_dir(prefix="aios_p6_drill_") as tmp:
            out_dir = tmp / "drill"
            env = _toolchain_env()
            proc = _run_tool(
                PACKAGE_TOOL,
                ["--project", str(PROJECT_ROOT), "--out", str(out_dir)],
                env=env,
                timeout=600,
            )
            self.assertEqual(
                proc.returncode,
                0,
                _format_drill_failure("Full drill failed", proc, out_dir),
            )

            # Checkout must never be modified.
            after_status = subprocess.run(
                ["git", "-C", str(PROJECT_ROOT), "status", "--porcelain"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=60,
            ).stdout
            self.assertEqual(before_status, after_status, "Packaging tool modified the project checkout")

            # Check layout.
            delivery = out_dir / "aios-proj3"
            self.assertTrue(delivery.is_dir())
            self.assertTrue((out_dir / "target").is_dir())
            self.assertTrue((out_dir / "_work" / "isolated_cargo_home").is_dir())
            self.assertTrue((out_dir / "_logs").is_dir())
            self.assertFalse((delivery / "rust" / "target").exists(), "target must stay outside delivery tree")

            # Check package_report.json.
            report = common.read_json(out_dir / "package_report.json")
            self.assertEqual(report["schema"], "aios.package_report.v1")
            self.assertEqual(report["overall"], "complete")
            self.assertEqual(report["exit_code"], 0)
            self.assertEqual(report["credentials"]["findings"], 0)
            files_manifest = report["files_manifest"]
            self.assertGreater(files_manifest["entries"], 0)
            self.assertEqual(files_manifest["sha256"], common.sha256_file(delivery / "FILES.sha256"))

            # Check release_manifest.json fields per Contract F.
            manifest = common.read_json(delivery / "release_manifest.json")
            self.assertEqual(manifest["schema"], "aios.offline_release.v1")
            self.assertEqual(manifest["overall"], "complete")
            self.assertEqual(manifest["credentials"]["findings"], 0)
            self.assertTrue(manifest.get("generated_at_utc"))

            git_info = manifest["git"]
            self.assertRegex(git_info["git_commit"], r"^[0-9a-f]{40}$")
            self.assertIn("git_branch", git_info)
            self.assertIsInstance(git_info["git_dirty"], bool)
            self.assertGreater(git_info["tracked_files"], 0)
            self.assertGreater(git_info["tracked_bytes"], 0)

            tc_info = manifest["toolchain"]
            self.assertIs(tc_info["isolated_cargo_home"], True)
            self.assertTrue(tc_info["rustc"].get("version"))
            self.assertTrue(tc_info["rustc"].get("host"))
            self.assertTrue(tc_info["rustc"].get("release"))
            self.assertTrue(tc_info["cargo"].get("version"))
            self.assertIn("python", tc_info)
            self.assertIn("maturin", tc_info)
            self.assertIn("toolchain_bin", tc_info)

            # Steps: all pass, expected required steps present, log files exist.
            steps = manifest["steps"]
            self.assertTrue(steps)
            step_names = [s["name"] for s in steps]
            for required_step in ("cargo_vendor", "cargo_metadata", "cargo_build_release", "cargo_test"):
                self.assertIn(required_step, step_names)
            for step in steps:
                self.assertEqual(step["status"], "pass", f"Step did not pass: {step!r}")
                self.assertEqual(step["exit_code"], 0, f"Non-zero exit for step: {step!r}")
                self.assertTrue(Path(step["log_path"]).is_file(), f"Missing step log: {step!r}")

            # Cargo.lock sha256 (delivery tree uses git-cleaned LF bytes even on Windows autocrlf checkouts).
            self.assertEqual(
                manifest["cargo_lock_sha256"],
                common.sha256_file(delivery / "rust" / "Cargo.lock"),
            )
            expected_lock_bytes = (PROJECT_ROOT / "rust" / "Cargo.lock").read_bytes().replace(b"\r\n", b"\n")
            self.assertEqual(
                manifest["cargo_lock_sha256"],
                common.sha256_bytes(expected_lock_bytes),
            )

            # Vendor config & directory.
            cargo_cfg = (delivery / "rust" / ".cargo" / "config.toml").read_text(encoding="utf-8")
            self.assertIn("vendored-sources", cargo_cfg)
            self.assertIn('directory = "vendor"', cargo_cfg)
            self.assertIn("offline = true", cargo_cfg)

            vendor_dir = delivery / "rust" / "vendor"
            self.assertTrue(vendor_dir.is_dir())
            vendor_pkg_dirs = [p for p in vendor_dir.iterdir() if p.is_dir()]

            # License inventory.
            inv_path = delivery / "rust" / "license_inventory.json"
            self.assertTrue(inv_path.is_file())
            inv = common.read_json(inv_path)
            self.assertEqual(inv["schema"], "aios.license_inventory.v1")
            self.assertEqual(inv["status"], "pass")
            self.assertEqual(inv["gpl_family"], 0)
            self.assertEqual(inv["problems"], [])
            self.assertEqual(manifest["license_audit"]["status"], "pass")
            self.assertEqual(manifest["license_audit"]["gpl_family"], 0)
            self.assertEqual(len(vendor_pkg_dirs), inv["third_party"])
            self.assertEqual(manifest["vendor"]["packages"], inv["third_party"])

            third_party_entries = [e for e in inv["entries"] if e.get("third_party")]
            self.assertEqual(len(third_party_entries), inv["third_party"])
            for entry in third_party_entries:
                texts = entry.get("license_texts") or []
                self.assertGreaterEqual(len(texts), 1, f"Missing license_texts for {entry['name']}@{entry['version']}")
                for txt in texts:
                    lic_file = delivery / txt["file"]
                    self.assertTrue(lic_file.is_file(), f"License text missing on disk: {lic_file}")
                    self.assertEqual(txt["sha256"], common.sha256_file(lic_file))

            # Artifacts match cargo metadata (bin / cdylib targets).
            meta_env = env.copy()
            meta_env["CARGO_HOME"] = str(out_dir / "_work" / "isolated_cargo_home")
            meta_proc = subprocess.run(
                ["cargo", "metadata", "--no-deps", "--format-version", "1", "--offline", "--locked"],
                cwd=str(delivery / "rust"),
                env=meta_env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=120,
            )
            self.assertEqual(meta_proc.returncode, 0, meta_proc.stderr)
            meta = json.loads(meta_proc.stdout)
            expected_targets = {
                (target["name"], kind)
                for package in meta["packages"]
                for target in package["targets"]
                for kind in target["kind"]
                if kind in ("bin", "cdylib")
            }
            self.assertEqual(manifest["missing_artifacts"], [])
            actual_targets = {(a["name"], a["kind"]) for a in manifest["artifacts"]}
            self.assertEqual(actual_targets, expected_targets)
            for art in manifest["artifacts"]:
                self.assertIs(art["abi_ok"], True, f"ABI check failed: {art!r}")
                self.assertEqual(art["unexpected"], [])
                raw_art_path = Path(art["path"])
                art_path = raw_art_path if raw_art_path.is_absolute() else (out_dir / raw_art_path)
                self.assertTrue(art_path.is_file(), f"Artifact missing: {art_path}")
                self.assertEqual(art["bytes"], art_path.stat().st_size)
                self.assertEqual(art["sha256"], common.sha256_file(art_path))

            # Delivery FILES.sha256 must verify cleanly with verify_tree.py.
            verify_proc = _run_tool(
                VERIFY_TOOL,
                ["--root", str(delivery), "--manifest-sha256", files_manifest["sha256"]],
            )
            self.assertEqual(
                verify_proc.returncode,
                0,
                f"verify_tree failed on delivery tree: stdout={verify_proc.stdout!r}, stderr={verify_proc.stderr!r}",
            )
            vdata = _parse_json_stdout(verify_proc)
            self.assertIs(vdata["ok"], True)
            self.assertEqual(vdata["verified_files"], files_manifest["entries"])

    def test_correct_package_update_notices_drill(self):
        source_notices = PROJECT_ROOT / "THIRD_PARTY_NOTICES.md"
        original_bytes = source_notices.read_bytes()

        with _temp_dir(prefix="aios_p6_notices_") as tmp:
            out_dir = tmp / "drill_notices"
            env = _toolchain_env()
            proc = _run_tool(
                PACKAGE_TOOL,
                [
                    "--project",
                    str(PROJECT_ROOT),
                    "--out",
                    str(out_dir),
                    "--skip-build",
                    "--skip-test",
                    "--maturin",
                    "no",
                    "--update-notices",
                ],
                env=env,
                timeout=300,
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"--update-notices drill failed (rc={proc.returncode})\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )

            # Source checkout THIRD_PARTY_NOTICES.md must stay untouched.
            self.assertEqual(source_notices.read_bytes(), original_bytes)

            report = common.read_json(out_dir / "package_report.json")
            self.assertEqual(report["overall"], "partial")

            delivery = out_dir / "aios-proj3"
            inv = common.read_json(delivery / "rust" / "license_inventory.json")
            notices_text = (delivery / "THIRD_PARTY_NOTICES.md").read_text(encoding="utf-8")

            # Existing prose before and after markers is preserved.
            self.assertIn("# 开源与第三方来源说明", notices_text)
            self.assertIn("Python 构建工具 maturin", notices_text)

            lines = notices_text.splitlines()
            begin_indices = [i for i, line in enumerate(lines) if line.strip().startswith("<!-- BEGIN")]
            end_indices = [i for i, line in enumerate(lines) if line.strip().startswith("<!-- END")]
            self.assertEqual(len(begin_indices), 1, f"Expected exactly 1 BEGIN marker, got {begin_indices}")
            self.assertEqual(len(end_indices), 1, f"Expected exactly 1 END marker, got {end_indices}")
            self.assertLess(begin_indices[0], end_indices[0])

            between = lines[begin_indices[0] + 1 : end_indices[0]]
            table_rows = [
                line
                for line in between
                if line.strip().startswith("|") and not re.match(r"^\|\s*[-:]+\s*\|", line.strip())
            ]
            # First matching pipe line is the header row; remaining lines are one row per third-party package.
            self.assertGreaterEqual(len(table_rows), 1, f"Missing markdown table header in {between!r}")
            data_rows = table_rows[1:]
            self.assertEqual(
                len(data_rows),
                inv["third_party"],
                f"Expected {inv['third_party']} package rows, got {len(data_rows)}: {data_rows!r}",
            )
            for entry in inv["entries"]:
                if entry.get("third_party"):
                    self.assertTrue(
                        any(entry["name"] in row and entry["version"] in row for row in data_rows),
                        f"Missing row for {entry['name']} {entry['version']} in notices table",
                    )

            # Delivery tree FILES.sha256 must match the updated THIRD_PARTY_NOTICES.md.
            verify_proc = _run_tool(VERIFY_TOOL, ["--root", str(delivery)])
            self.assertEqual(
                verify_proc.returncode,
                0,
                f"verify_tree failed after --update-notices: {verify_proc.stdout!r} {verify_proc.stderr!r}",
            )
            self.assertIs(_parse_json_stdout(verify_proc)["ok"], True)

    def test_correct_package_standalone_git_root_partial_and_update_notices(self):
        with _temp_dir(prefix="aios_p6_standalone_partial_") as tmp:
            proj = tmp / "aios-proj3"
            _copy_project_as_standalone_git_root(proj)
            out_dir = tmp / "out"
            env = _toolchain_env()
            proc = _run_tool(
                PACKAGE_TOOL,
                [
                    "--project",
                    str(proj),
                    "--out",
                    str(out_dir),
                    "--skip-build",
                    "--skip-test",
                    "--maturin",
                    "no",
                    "--update-notices",
                ],
                env=env,
                timeout=300,
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"Standalone partial drill failed (rc={proc.returncode})\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
            )
            report = common.read_json(out_dir / "package_report.json")
            delivery = Path(report["delivery"])
            inv = common.read_json(delivery / "rust" / "license_inventory.json")

            # Verify THIRD_PARTY_NOTICES.md prose, markers, and rows.
            notices_text = (delivery / "THIRD_PARTY_NOTICES.md").read_text(encoding="utf-8")
            self.assertIn("# 开源与第三方来源说明", notices_text)
            self.assertIn("Python 构建工具 maturin", notices_text)
            lines = notices_text.splitlines()
            begin_indices = [i for i, line in enumerate(lines) if line.strip().startswith("<!-- BEGIN")]
            end_indices = [i for i, line in enumerate(lines) if line.strip().startswith("<!-- END")]
            self.assertEqual(len(begin_indices), 1)
            self.assertEqual(len(end_indices), 1)
            between = lines[begin_indices[0] + 1 : end_indices[0]]
            table_rows = [
                line
                for line in between
                if line.strip().startswith("|") and not re.match(r"^\|\s*[-:]+\s*\|", line.strip())
            ]
            self.assertEqual(len(table_rows) - 1, inv["third_party"])

            # Verify delivery FILES.sha256 with verify_tree.py.
            verify_proc = _run_tool(VERIFY_TOOL, ["--root", str(delivery)])
            self.assertEqual(verify_proc.returncode, 0, f"{verify_proc.stdout!r} {verify_proc.stderr!r}")
            self.assertIs(_parse_json_stdout(verify_proc)["ok"], True)

            # Contract F: Exit 0 with overall == "partial" when both --skip-build and --skip-test are set.
            self.assertEqual(report["overall"], "partial", f"package_report overall was {report['overall']!r}")
            manifest = common.read_json(delivery / "release_manifest.json")
            self.assertEqual(manifest["overall"], "partial", f"release_manifest overall was {manifest['overall']!r}")

    def test_correct_package_standalone_git_root_full_drill(self):
        with _temp_dir(prefix="aios_p6_standalone_drill_") as tmp:
            proj = tmp / "aios-proj3"
            _copy_project_as_standalone_git_root(proj)
            out_dir = tmp / "drill"
            env = _toolchain_env()
            proc = _run_tool(
                PACKAGE_TOOL,
                ["--project", str(proj), "--out", str(out_dir)],
                env=env,
                timeout=600,
            )
            self.assertEqual(
                proc.returncode,
                0,
                _format_drill_failure("Standalone full drill failed", proc, out_dir),
            )

            report = common.read_json(out_dir / "package_report.json")
            self.assertEqual(report["schema"], "aios.package_report.v1")
            self.assertEqual(report["overall"], "complete")
            self.assertEqual(report["exit_code"], 0)
            self.assertEqual(report["credentials"]["findings"], 0)

            delivery = Path(report["delivery"])
            manifest = common.read_json(delivery / "release_manifest.json")
            self.assertEqual(manifest["schema"], "aios.offline_release.v1")
            self.assertEqual(manifest["overall"], "complete")
            self.assertIs(manifest["toolchain"]["isolated_cargo_home"], True)
            if env.get("RUSTFLAGS"):
                self.assertEqual(manifest["toolchain"].get("rustflags"), env["RUSTFLAGS"])

            for step in manifest["steps"]:
                self.assertEqual(step["status"], "pass", f"Step failed: {step!r}")
                self.assertEqual(step["exit_code"], 0)
                self.assertTrue(Path(step["log_path"]).is_file())

            inv = common.read_json(delivery / "rust" / "license_inventory.json")
            self.assertEqual(inv["status"], "pass")
            self.assertEqual(inv["gpl_family"], 0)
            vendor_pkg_dirs = [p for p in (delivery / "rust" / "vendor").iterdir() if p.is_dir()]
            self.assertEqual(len(vendor_pkg_dirs), inv["third_party"])
            self.assertEqual(manifest["vendor"]["packages"], inv["third_party"])

            self.assertEqual(manifest["missing_artifacts"], [])
            for art in manifest["artifacts"]:
                self.assertIs(art["abi_ok"], True, f"ABI check failed: {art!r}")
                self.assertEqual(art["unexpected"], [])
                raw_art_path = Path(art["path"])
                art_path = raw_art_path if raw_art_path.is_absolute() else (out_dir / raw_art_path)
                self.assertTrue(art_path.is_file(), f"Artifact missing: {art_path}")
                self.assertEqual(art["bytes"], art_path.stat().st_size)
                self.assertEqual(art["sha256"], common.sha256_file(art_path))

            verify_proc = _run_tool(VERIFY_TOOL, ["--root", str(delivery)])
            self.assertEqual(verify_proc.returncode, 0, f"{verify_proc.stdout!r} {verify_proc.stderr!r}")
            self.assertIs(_parse_json_stdout(verify_proc)["ok"], True)


if __name__ == "__main__":
    unittest.main()
