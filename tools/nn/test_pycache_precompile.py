"""Focused local tests for O2 trusted-fixture bytecode precompilation.

These tests execute the exact Python program embedded in aiosd/sdk.rs. Rust
unit tests cover the daemon/worker wiring; this file needs no Rust build.
"""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SDK = ROOT / "rust/crates/aios-web/src/bin/aiosd/sdk.rs"
REPRODUCE = ROOT / "tools/nn/reproduce.sh"


def embedded_precompile_source():
    text = SDK.read_text(encoding="utf-8")
    marker = 'const PYCACHE_PRECOMPILE_SOURCE: &str = r#"'
    return text.split(marker, 1)[1].split('"#;', 1)[0]


class PycachePrecompileTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="o2-pycache-test-")
        self.base = Path(self.temporary.name)
        self.source = self.base / "source"
        self.cache = self.base / "data" / "python-pycache"
        self.cache.mkdir(parents=True)
        (self.source / "aios" / "tool").mkdir(parents=True)
        (self.source / "aios" / "__init__.py").write_text("VALUE = 1\n", encoding="utf-8")
        (self.source / "aios" / "tool" / "engineering.py").write_text(
            "import unittest\nVALUE = 2\n", encoding="utf-8")

    def tearDown(self):
        self.temporary.cleanup()

    def run_precompile(self, max_files=4096, max_bytes=64 * 1024 * 1024):
        environment = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": "C.UTF-8",
            "PYTHONPYCACHEPREFIX": str(self.cache),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        return subprocess.run(
            [sys.executable, "-S", "-B", "-c", embedded_precompile_source(),
             str(self.source), str(self.cache), str(max_files), str(max_bytes)],
            cwd=self.base,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_compileall_writes_pyc_despite_dontwritebytecode(self):
        result = self.run_precompile()
        self.assertEqual(result.returncode, 0, result.stderr)
        stats = json.loads(result.stdout)
        self.assertGreaterEqual(stats["source_files"], 2)
        self.assertEqual(stats["pyc_files"], stats["source_files"])
        self.assertEqual(stats["peak_written_bytes"], stats["pyc_bytes"])
        self.assertLessEqual(stats["peak_written_bytes"], 64 * 1024 * 1024)
        self.assertIs(type(stats["source_files"]), int)
        self.assertIs(type(stats["force_rebuild"]), bool)
        self.assertTrue(stats["force_rebuild"])
        self.assertEqual(len(list(self.cache.rglob("*.pyc"))), stats["source_files"])
        self.assertEqual(list(self.source.rglob("*.pyc")), [])

    def test_precompile_includes_trusted_stdlib_import_closure(self):
        result = self.run_precompile()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(any("unittest" in str(path) for path in self.cache.rglob("*.pyc")))
        self.assertGreater(json.loads(result.stdout)["source_files"], 2)

    def test_cache_is_per_data_dir_and_not_in_source(self):
        result = self.run_precompile()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.cache.parent, self.base / "data")
        self.assertFalse(self.cache.is_relative_to(self.source))
        self.assertEqual(list(self.source.rglob("*.pyc")), [])

    def test_judge_style_s_import_uses_precompiled_cache(self):
        precompiled = self.run_precompile()
        self.assertEqual(precompiled.returncode, 0, precompiled.stderr)
        environment = dict(os.environ)
        environment.update({
            "AIOS_BACKEND": "python",
            "PYTHONPATH": str(self.source),
            "PYTHONPYCACHEPREFIX": str(self.cache),
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        imported = subprocess.run(
            [sys.executable, "-S", "-B", "-c",
             "import aios.tool.engineering as fixture; print(fixture.__cached__)"],
            cwd=self.base,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(imported.returncode, 0, imported.stderr)
        self.assertTrue(Path(imported.stdout.strip()).is_relative_to(self.cache))
        self.assertEqual(list(self.source.rglob("*.pyc")), [])

    def test_isolated_zip_style_interpreter_ignores_prefix(self):
        environment = dict(os.environ)
        environment["PYTHONPYCACHEPREFIX"] = str(self.cache)
        isolated = subprocess.run(
            [sys.executable, "-I", "-S", "-B", "-c",
             "import sys; print(repr(sys.pycache_prefix))"],
            cwd=self.base,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertEqual(isolated.returncode, 0, isolated.stderr)
        self.assertEqual(isolated.stdout.strip(), "None")

    def test_embedded_program_rejects_cache_inside_source(self):
        self.cache = self.source / "python-pycache"
        self.cache.mkdir()
        result = self.run_precompile()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("outside the trusted source tree", result.stderr)

    def test_symlink_directory_is_rejected_not_silently_skipped(self):
        outside = self.base / "outside"
        outside.mkdir()
        (outside / "hidden.py").write_text("VALUE = 9\n", encoding="utf-8")
        (self.source / "aios" / "linked").symlink_to(outside, target_is_directory=True)
        result = self.run_precompile()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("symlink directory", result.stderr)
        self.assertEqual(list(self.cache.rglob("*.pyc")), [])

    def test_source_change_forces_pyc_rebuild_even_with_same_mtime(self):
        first = self.run_precompile()
        self.assertEqual(first.returncode, 0, first.stderr)
        pyc = next(self.cache.rglob("engineering*.pyc"))
        before = pyc.read_bytes()
        source = self.source / "aios" / "tool" / "engineering.py"
        stat = source.stat()
        source.write_text("import unittest\nVALUE = 3\n", encoding="utf-8")
        os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))

        second = self.run_precompile()
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertNotEqual(pyc.read_bytes(), before)
        self.assertTrue(json.loads(second.stdout)["force_rebuild"])

    def test_precompile_failure_is_reported(self):
        (self.source / "aios" / "tool" / "engineering.py").write_text(
            "def broken(:\n", encoding="utf-8")
        result = self.run_precompile()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("trusted import closure import failed", result.stderr)
        self.assertEqual(list(self.cache.rglob("*.pyc")), [])

    def test_cache_bounds_fail_before_compile(self):
        result = self.run_precompile(max_files=1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("exceeds bytecode cache bounds", result.stderr)
        self.assertEqual(list(self.cache.rglob("*.pyc")), [])

    def test_planned_byte_limit_prevents_any_write(self):
        result = self.run_precompile(max_bytes=174)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("trusted import closure exceeds bytecode cache bounds", result.stderr)
        self.assertEqual(list(self.cache.rglob("*.pyc")), [])

    def test_reproduce_accepts_only_implemented_ablation_tokens(self):
        text = REPRODUCE.read_text(encoding="utf-8")
        match = re.search(r"\[\[ \$switch =~ \^\(([^)]+)\)\$ \]\]", text)
        self.assertIsNotNone(match)
        pattern = re.compile(match.group(1))
        for token in [f"A{number}" for number in range(1, 7)] + [
                f"B{number}" for number in range(1, 9)] + ["D5"]:
            with self.subTest(token=token):
                self.assertIsNotNone(pattern.fullmatch(token))
        for token in ("A0", "A7", "B0", "B9", "D1", "D2", "D3", "D4", "D6", "D50"):
            with self.subTest(token=token):
                self.assertIsNone(pattern.fullmatch(token))


if __name__ == "__main__":
    unittest.main()
