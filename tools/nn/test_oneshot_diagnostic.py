"""Order diagnostic must distinguish a real isolated launch from a fallback."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import oneshot_diagnostic as diag


def example(index):
    return {
        "index": index, "verified": True,
        "performance": {"verify_worker": {"spawn_method": "ZygoteOneShot"},
                        "verify_evaluator": {"launch_mode": "zygote_oneshot"}},
        "artifact": {
            "zip_worker_spawn": "ZygoteOneShot", "zip_worker_reclaimed": True,
            "zip_worker_receipt": {"reclaimed": True}, "zip_unpacked_test_passed": True,
            "zip_executor": {"pid": 1, "ppid": 0}, "zip_memory_scope": "post_fork",
            "zip_sandbox": {"no_new_privs_applied": True, "rlimits_applied": True,
                            "namespaces_applied": ["user", "mount", "network", "ipc",
                                                   "pid_children", "pivot_root_ro"]},
        }
    }


class DiagnosticTests(unittest.TestCase):
    def audit(self, row, **overrides):
        run = dict(config={"daemon_env": {"AIOS_NN_ONESHOT": "both"}, "disable": ""},
                   rows=[row, {"index": 1, "verified": False, "http": 429}])
        result = dict(publication_audit={"passed": True}, oom_kills=0, leftover_groups=0,
                      verified=1, http_429=1, attempts=2)
        result.update(overrides)
        with (patch.object(diag, "read", return_value=example(-1)),
              patch.object(diag, "load_run", return_value=run),
              patch.object(diag, "summarize", return_value=result)):
            return diag.audit(Path("test"), "both")[1]

    def test_warmup_and_429_are_not_hits(self):
        self.assertEqual(self.audit(example(0)), {"judge.ZygoteOneShot": 1, "zip.ZygoteOneShot": 1})

    def test_incomplete_receipts_are_rejected(self):
        for key, value in (("zip_worker_spawn", "CloneInto"), ("zip_executor", {"pid": 20}),
                           ("zip_worker_reclaimed", False), ("zip_unpacked_test_passed", False)):
            row = example(0)
            row["artifact"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.audit(row)
        row = example(0)
        row["performance"]["verify_evaluator"]["launch_mode"] = "cold_exec"
        with self.assertRaises(ValueError):
            self.audit(row)
        for options in (dict(publication_audit={"passed": None}), dict(leftover_groups=1),
                        dict(oom_kills=1), dict(attempts=3)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.audit(example(0), **options)
