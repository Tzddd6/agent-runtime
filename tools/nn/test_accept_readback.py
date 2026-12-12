"""Pure-Python tests for accept_readback; no NN, cargo, or privileged cgroups."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.nn import accept_readback as readback

COMMIT = "a" * 40
LABEL = "tk-test"
LOCAL_EVIDENCE = Path("/home/lululu/ML/runtime/NN-takeover-20261212/evidence")
NN_EVIDENCE = Path("/var/tmp/nn-bcae/formal")


def write_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def make_evidence(root: Path) -> Path:
    """Create the minimal rc3-shaped evidence tree, entirely synthetic."""
    evidence = root / "formal" / f"accept-{LABEL}.ABC123" / "evidence"
    original = root / "nn-copy" / "formal" / f"accept-{LABEL}.ABC123" / "evidence"
    ids = readback.EARLY_STEPS
    rows = [
        {"seq": index, "id": name, "status": "pass", "exit_code": 0,
         "log": str(original / "logs" / f"{index:02d}_{name}.log")}
        for index, name in enumerate(ids, 1)
    ]
    rows.append({"seq": 11, "id": "08_standalone_smoke", "status": "fail", "exit_code": 101,
                 "log": str(original / "logs/11_08_standalone_smoke.log")})
    evidence.mkdir(parents=True)
    (evidence / "steps.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
    )
    stages = {stage: {"status": "not_produced" if stage == "N4" else "produced"}
              for stage in readback.PRODUCED}
    stages["N7"] = {"status": "produced", "path": str(original / "N7/final_summary.json")}
    write_json(evidence / "N7/final_summary.json", {
        "overall": "FAILED", "failed_step": "08_standalone_smoke",
        "failed_reason": readback.N3_REASON,
        "git": {"git_commit": COMMIT, "git_dirty": False},
        "evidence": stages, "expectations": {"tests": 2},
    })
    gates = {name: True for name in readback.N3_GATES}
    gates[readback.N3_ONLY_FALSE] = False
    write_json(evidence / "N3/n3_web_stress.json", {"passed": False, "gates": gates})
    (evidence / "N2").mkdir(parents=True)
    (evidence / "N2/delegated_unittest.log").write_text(
        "test_one (test_fixture.TestOne) ... ok\n"
        "test_two (test_fixture.TestTwo) ... ok\n"
        "----------------------------------------------------------------------\n"
        "Ran 2 tests in 0.001s\n\nOK\n", encoding="utf-8",
    )
    write_json(evidence / "N2/n2_linux_hardening.json", {
        "status": "passed", "failures": [], "assertions": [{"ok": True}],
        "sections": {
            "fork_bomb": {"slice": {"mode": "cgroup_v2_enforced"}},
            "concurrency_32": {}, "chaos": {"rounds": 600}, "quarantine": {},
        },
    })
    write_json(evidence / "N2/validate_linux.json", {
        "cpu_core_ratio": 0.2, "cpu_stat": {"nr_throttled": "21"},
        "enforcement": "cgroup_v2", "zero_orphan_cgroups": True, "proj3_e2e": "passed",
    })
    write_json(evidence / "N4/delegate-native-chat.json", {"status": "pass"})
    write_json(evidence / "N4/delegate-native-engineering.json", {
        "status": "passed", "worker_receipts": [{"enforcement": "cgroup_v2"}],
    })
    write_json(evidence / "N2/phase3_metrics.json", {"status": "passed"})
    write_json(evidence / "N2/phase2_kernel_gates.json", {
        "accepted": True, "degraded_capabilities": ["landlock_abi"],
    })
    write_json(evidence / "N5/r67_features.json", {"ok": True})
    write_json(evidence / "N6/wal_crash_recovery.json", {"passed": True})
    write_json(evidence / "N2/zip_namespace_probe.json", {
        "zip_unpacked_test_passed": True,
        "isolated_filesystem_and_tcp_probes_passed": True,
        "worker_reclaimed": True,
        "sandbox": {
            "no_new_privs_applied": True, "rlimits_applied": True,
            "namespaces_applied": ["mount", "pid_children"],
            "landlock_enforced": False, "landlock_degradation": "ENOSYS: test",
        },
    })
    write_json(evidence / "N6/sdk-contract/matrix.json", {
        "passed": 2, "expected": 2, "standalone": {"status": "pass"},
    })
    return evidence


def update_json(path: Path, change):
    value = json.loads(path.read_text(encoding="utf-8"))
    change(value)
    write_json(path, value)


def update_steps(evidence: Path, change):
    path = evidence / "steps.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    change(rows)
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


class AcceptReadbackTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.evidence = make_evidence(self.root)
        self.out = self.root / "diagnostic" / "readback.json"
        self.out.parent.mkdir()

    def run_readback(self):
        return readback.readback(self.evidence, self.out, label=LABEL, commit=COMMIT)

    def assert_verdict(self, expected):
        code, report = self.run_readback()
        self.assertEqual(report["verdict"], expected, report["checks"])
        self.assertEqual(code, 0 if expected in ("n3_only", "passed") else 1)
        self.assertEqual(json.loads(self.out.read_text(encoding="utf-8")), report)
        return report

    def test_n3_only_all_twelve_checks_and_not_success(self):
        report = self.assert_verdict("n3_only")
        self.assertTrue(all(item["ok"] for item in report["checks"]))
        self.assertEqual(report["overall"], "FAILED")
        self.assertFalse(report["acceptance_success"])
        self.assertTrue(report["n3_only_is_not_acceptance_success"])

    def test_wrong_label_cannot_borrow_real_shaped_evidence(self):
        code, report = readback.readback(self.evidence, self.out, label="rc3", commit=COMMIT)
        self.assertEqual(code, 1)
        self.assertEqual(report["verdict"], "regression")
        self.assertIn(2, report["failed_checks"])
        self.assertFalse(report["label_binding"]["ok"])
        self.assertIn("expected_label='rc3'", report["checks"][1]["detail"])

    def test_missing_original_summary_path_is_regression(self):
        update_json(self.evidence / "N7/final_summary.json",
                    lambda value: value["evidence"]["N7"].pop("path"))
        report = self.assert_verdict("regression")
        self.assertIn(2, report["failed_checks"])
        self.assertIn("N7.path", report["checks"][1]["detail"])

    def test_regression_extra_false_n3_gate(self):
        update_json(self.evidence / "N3/n3_web_stress.json",
                    lambda value: value["gates"].update({"artifact_verified": False}))
        report = self.assert_verdict("regression")
        self.assertIn(3, report["failed_checks"])

    def test_regression_step08_exit_96(self):
        update_steps(self.evidence, lambda rows: rows[10].update({"exit_code": 96}))
        report = self.assert_verdict("regression")
        self.assertIn(1, report["failed_checks"])
        self.assertIn(11, report["failed_checks"])

    def test_regression_step06_failure_and_missing_later_evidence(self):
        update_steps(self.evidence, lambda rows: rows[8].update({"status": "fail", "exit_code": 1}))
        (self.evidence / "steps.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in
                    [json.loads(line) for line in (self.evidence / "steps.jsonl").read_text().splitlines()][:9]),
            encoding="utf-8",
        )
        for stage in ("N3", "N4", "N5", "N6"):
            for path in (self.evidence / stage).rglob("*"):
                if path.is_file():
                    path.unlink()
        report = self.assert_verdict("regression")
        self.assertTrue({1, 2, 3, 7, 8, 10, 11}.intersection(report["failed_checks"]))

    def test_regression_only_nine_steps(self):
        lines = (self.evidence / "steps.jsonl").read_text().splitlines()
        (self.evidence / "steps.jsonl").write_text("\n".join(lines[:9]) + "\n", encoding="utf-8")
        self.assert_verdict("regression")

    def promote_to_passed(self):
        update_steps(self.evidence, lambda rows: rows[10].update({"status": "pass", "exit_code": 0}))
        rows = [json.loads(line) for line in (self.evidence / "steps.jsonl").read_text().splitlines()]
        rows.append({"seq": 12, "id": "09_summary", "status": "pass", "exit_code": 0,
                     "log": str(self.root / "nn-copy/formal" / f"accept-{LABEL}.ABC123/evidence/logs/12_09_summary.log")})
        (self.evidence / "steps.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8",
        )
        def fix_summary(value):
            value.update({"overall": "PASSED", "failed_step": None, "failed_reason": None})
            value["evidence"]["N4"]["status"] = "produced"
        update_json(self.evidence / "N7/final_summary.json", fix_summary)
        update_json(self.evidence / "N3/n3_web_stress.json",
                    lambda value: value.update({"passed": True, "gates": {k: True for k in readback.N3_GATES}}))
        write_json(self.evidence / "N4/native_smoke_summary.json", {
            "status": "passed", "zero_orphan_cgroups": True,
            "chat": json.loads((self.evidence / "N4/delegate-native-chat.json").read_text()),
            "engineering": json.loads((self.evidence / "N4/delegate-native-engineering.json").read_text()),
        })
        acceptance_root = self.evidence.parent
        (acceptance_root.parent / f"accepted-{LABEL}").write_text(str(acceptance_root) + "\n", encoding="utf-8")

    def test_passed_requires_n3_fix_n4_summary_and_bound_accepted_marker(self):
        self.promote_to_passed()
        report = self.assert_verdict("passed")
        self.assertTrue(report["acceptance_success"])
        (self.evidence.parent.parent / f"accepted-{LABEL}").write_text(str(self.root / "wrong") + "\n", encoding="utf-8")
        self.out.unlink()
        self.assert_verdict("regression")

    def test_passed_missing_degraded_capabilities_without_probe_is_regression(self):
        self.promote_to_passed()
        (self.evidence / "N2/zip_namespace_probe.json").unlink()
        update_json(self.evidence / "N2/phase2_kernel_gates.json",
                    lambda value: value.pop("degraded_capabilities"))
        report = self.assert_verdict("regression")
        self.assertIn(8, report["failed_checks"])
        self.assertIn(9, report["failed_checks"])
        self.assertIn("valid=False", report["checks"][7]["detail"])
        self.assertIn("valid=False", report["checks"][8]["detail"])

    def test_invalid_degraded_capabilities_types_are_regression(self):
        self.promote_to_passed()
        (self.evidence / "N2/zip_namespace_probe.json").unlink()
        for invalid in ("landlock_abi", ["landlock_abi", 1], None):
            with self.subTest(value=invalid):
                write_json(self.evidence / "N2/phase2_kernel_gates.json", {
                    "accepted": True, "degraded_capabilities": invalid,
                })
                report = readback.evaluate(self.evidence, label=LABEL, commit=COMMIT)
                self.assertEqual(report["verdict"], "regression")
                self.assertFalse(report["checks"][7]["ok"])
                self.assertFalse(report["checks"][8]["ok"])

    def test_passed_summary_alone_is_not_enough(self):
        update_json(self.evidence / "N7/final_summary.json", lambda value: value.update({"overall": "PASSED"}))
        self.assert_verdict("regression")

    def test_string_valued_cpu_stat_is_n3_only(self):
        value = json.loads((self.evidence / "N2/validate_linux.json").read_text())
        self.assertEqual(value["cpu_stat"]["nr_throttled"], "21")
        self.assert_verdict("n3_only")

    def test_huge_json_integer_is_regression_not_overflow(self):
        update_json(self.evidence / "N2/validate_linux.json",
                    lambda value: value.update({"cpu_core_ratio": 10 ** 400}))
        report = self.assert_verdict("regression")
        self.assertIn(6, report["failed_checks"])
        self.assertIn("ratio=None", report["checks"][5]["detail"])

    def test_missing_files_are_false_with_reasons(self):
        for relative, check_number in (
            ("N3/n3_web_stress.json", 3), ("N2/validate_linux.json", 6),
            ("N4/delegate-native-chat.json", 7), ("N6/sdk-contract/matrix.json", 10),
        ):
            with self.subTest(path=relative):
                path = self.evidence / relative
                saved = path.read_bytes()
                path.unlink()
                report = readback.evaluate(self.evidence, label=LABEL, commit=COMMIT)
                self.assertEqual(report["verdict"], "regression")
                item = next(item for item in report["checks"] if item["number"] == check_number)
                self.assertFalse(item["ok"])
                self.assertIn("cannot read", item["detail"])
                path.write_bytes(saved)

    def test_missing_final_summary_is_false_with_reason(self):
        (self.evidence / "N7/final_summary.json").unlink()
        report = self.assert_verdict("regression")
        self.assertIn(2, report["failed_checks"])
        self.assertIn("cannot read", report["checks"][1]["detail"])

    def test_bad_json_is_false_with_reason(self):
        (self.evidence / "N5/r67_features.json").write_text("{broken", encoding="utf-8")
        report = self.assert_verdict("regression")
        item = next(item for item in report["checks"] if item["number"] == 8)
        self.assertIn("invalid JSON", item["detail"])

    def test_bad_steps_json_is_false_with_reason(self):
        (self.evidence / "steps.jsonl").write_text("not-json\n", encoding="utf-8")
        report = self.assert_verdict("regression")
        self.assertIn("invalid steps.jsonl", report["checks"][0]["detail"])

    def test_existing_output_refused_without_overwrite(self):
        self.out.write_text("keep me\n", encoding="utf-8")
        with self.assertRaises(FileExistsError):
            self.run_readback()
        self.assertEqual(self.out.read_text(encoding="utf-8"), "keep me\n")

    def test_output_inside_evidence_refused(self):
        with self.assertRaises(ValueError):
            readback.readback(self.evidence, self.evidence / "new.json", label=LABEL, commit=COMMIT)
        self.assertFalse((self.evidence / "new.json").exists())

    def test_evidence_hash_invariance_and_gate_helper_reuse(self):
        before = readback.evidence_hashes(self.evidence)
        with patch.object(readback.acceptance_common, "unittest_verdict",
                          wraps=readback.acceptance_common.unittest_verdict) as verdict:
            report = self.assert_verdict("n3_only")
        verdict.assert_called_once()
        self.assertEqual(report["read_only"]["before"], before)
        self.assertEqual(report["read_only"]["after"], before)
        self.assertTrue(report["read_only"]["unchanged"])
        self.assertEqual(readback.evidence_hashes(self.evidence), before)

    def test_detects_evidence_change_during_readback(self):
        original = readback.evidence_hashes
        calls = 0
        def changing(path):
            nonlocal calls
            calls += 1
            snapshot = original(path)
            if calls == 1:
                (path / "N3/n3_web_stress.json").write_text("{}\n", encoding="utf-8")
            return snapshot
        with patch.object(readback, "evidence_hashes", side_effect=changing):
            code, report = self.run_readback()
        self.assertEqual(code, 1)
        self.assertEqual(report["verdict"], "regression")
        self.assertFalse(report["read_only"]["unchanged"])
        self.assertIn(0, report["failed_checks"])


class RealEvidenceSelfTests(unittest.TestCase):
    def check_real(self, name, expected, commit, label_override=None):
        local = LOCAL_EVIDENCE / name
        nn_name = name.removeprefix("plan-orders-accept-")
        if local.is_dir():
            evidence = local
            label = name.removeprefix("plan-orders-accept-")
        else:
            matches = sorted(
                path for path in NN_EVIDENCE.glob(f"accept-{nn_name}.*/evidence")
                if path.is_dir()
            )
            if not matches:
                self.skipTest(
                    f"real {name} evidence absent; local={local}, "
                    f"NN glob={NN_EVIDENCE / f'accept-{nn_name}.*/evidence'}"
                )
            if len(matches) != 1:
                self.fail(f"NN evidence glob must match exactly one directory, got {matches}")
            evidence = matches[0]
            label = readback._accept_path_label(str(evidence.resolve()))
            self.assertEqual(label, nn_name)
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp) / f"{name}-readback.json"
            code, report = readback.readback(
                evidence, out, label=label_override or label, commit=commit,
            )
            self.assertEqual(report["verdict"], expected, report["checks"])
            self.assertEqual(code, 0 if expected == "n3_only" else 1)
            self.assertTrue(report["read_only"]["unchanged"])

    def test_nn_glob_with_multiple_matches_fails_instead_of_skipping(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            local = root / "local"
            formal = root / "formal"
            local.mkdir()
            for suffix in ("AAAAAA", "BBBBBB"):
                (formal / f"accept-rc3.{suffix}" / "evidence").mkdir(parents=True)
            with patch.object(sys.modules[__name__], "LOCAL_EVIDENCE", local), \
                 patch.object(sys.modules[__name__], "NN_EVIDENCE", formal):
                with self.assertRaisesRegex(AssertionError, "exactly one"):
                    self.check_real("plan-orders-accept-rc3", "n3_only", "c" * 40)

    def test_real_rc3_is_n3_only(self):
        self.check_real("plan-orders-accept-rc3", "n3_only", "c983ae30a8be13687c625f232ddc31de5e98f15c")

    def test_real_rc3_wrong_label_is_regression(self):
        self.check_real(
            "plan-orders-accept-rc3", "regression",
            "c983ae30a8be13687c625f232ddc31de5e98f15c", label_override="not-rc3",
        )

    def test_real_rc2_is_regression(self):
        self.check_real("plan-orders-accept-rc2", "regression", "a9f6fe7041241c0a4eeafa59109a377478ada868")


if __name__ == "__main__":
    unittest.main()
