"""Regression checks for the current submission entry points, with no cloud access."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class SubmissionChecks(unittest.TestCase):
    def test_cli_preserves_existing_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / "order.zip"
            archive.write_bytes(b"existing")
            run = subprocess.run(
                [sys.executable, "-B", "tools/validate_native_engineering.py",
                 "--binary", sys.executable, "--save-zip", archive],
                cwd=ROOT, capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(run.returncode, 2)
            self.assertIn("--save-zip must name a new file", run.stderr)
            self.assertEqual(archive.read_bytes(), b"existing")

    def test_cli_rejects_optimized_python(self):
        run = subprocess.run(
            [sys.executable, "-B", "-O", "tools/validate_native_engineering.py",
             "--binary", sys.executable], cwd=ROOT, capture_output=True, text=True, timeout=10,
        )
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("requires Python assertions", run.stderr)

    @unittest.skipUnless(sys.platform == "linux", "Linux release procedure")
    def test_lifecycle_preserves_existing_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "used"
            target.mkdir()
            marker = target / "keep"
            marker.write_bytes(b"keep")
            run = subprocess.run(
                ["bash", "tools/verify_offline_release_lifecycle.sh", tmp, str(target)],
                cwd=ROOT, capture_output=True, timeout=10,
            )
            self.assertNotEqual(run.returncode, 0)
            self.assertEqual(marker.read_bytes(), b"keep")

    def test_seven_topics_have_raw_sources(self):
        names = {"scheduling", "incremental", "memory", "communication",
                 "recovery", "isolation", "comparison"}
        for name in names:
            with self.subTest(name=name):
                page = ROOT / "experiments" / name / "README.md"
                self.assertTrue(page.is_file())
                self.assertIn(".json", page.read_text("utf-8"))
