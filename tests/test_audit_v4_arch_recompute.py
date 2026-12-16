"""Tests for tools/audit_v4_arch_recompute.py against sealed NN evidence & tampered copies."""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "tools") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools"))

from verify_v2_evidence import sha256_file  # noqa: E402


class TestAuditV4ArchRecompute(unittest.TestCase):
    def test_sealed_nn_evidence_passes_and_tamper_fails(self):
        nn_dir = REPO_ROOT / "docs/data/v4_arch_comparison/nn_v4_arch"
        prereg = REPO_ROOT / "docs/data/v4_arch_comparison/preregistration_v4_arch.json"

        ok_proc = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "tools/audit_v4_arch_recompute.py"),
                "--run-dir",
                str(nn_dir),
                "--prereg",
                str(prereg),
                "--skip-binary-files",
                "--skip-frozen-hashes",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(ok_proc.returncode, 0, ok_proc.stdout + ok_proc.stderr)
        rep = json.loads(ok_proc.stdout)
        self.assertTrue(rep["passed"], rep)
        self.assertEqual(rep["failures"], [])
        self.assertEqual(rep["exp1"]["vieg_c2_runtime_recoveries"], 3)
        self.assertTrue(len(rep["prereg_deviations"]) >= 1)

        with tempfile.TemporaryDirectory(prefix="v4_recomp_tamper_") as tmp:
            copy_dir = Path(tmp) / "nn_v4_arch"
            shutil.copytree(nn_dir, copy_dir)

            # Tamper exp2_summary without changing raw exp2_stages.jsonl, then re-seal RAW_SHA256SUMS
            s_path = copy_dir / "exp2_e2e_order_service/exp2_summary.json"
            s = json.loads(s_path.read_text(encoding="utf-8"))
            s["systems"]["vieg"]["calls"] = 1
            s_path.write_text(json.dumps(s, indent=2), encoding="utf-8")

            lines = []
            for p in sorted(copy_dir.rglob("*")):
                if p.is_file() and p.name != "RAW_SHA256SUMS" and p.suffix in (".json", ".jsonl"):
                    lines.append(f"{sha256_file(p)}  {p.relative_to(copy_dir).as_posix()}")
            (copy_dir / "RAW_SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")

            bad_proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "tools/audit_v4_arch_recompute.py"),
                    "--run-dir",
                    str(copy_dir),
                    "--prereg",
                    str(prereg),
                    "--skip-binary-files",
                    "--skip-frozen-hashes",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad_proc.returncode, 0)
            bad_rep = json.loads(bad_proc.stdout)
            self.assertFalse(bad_rep["passed"])
            self.assertTrue(any("vieg.calls" in f for f in bad_rep["failures"]), bad_rep["failures"])


if __name__ == "__main__":
    unittest.main()
