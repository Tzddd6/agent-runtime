import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import n3_cgroup_runner as runner


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "src"
        self.source.mkdir()
        self.bench = self.root / "python"
        self.bench.write_text("")
        self.aiosd = self.root / "aiosd"
        self.aiosd.write_text("")
        self.diagnostic = self.root / "diagnostic"
        self.diagnostic.mkdir()
        self.out = self.diagnostic / "n3-test"

    def tearDown(self):
        self.temp.cleanup()

    def args(self):
        return runner.parse_args([
            "--bench", str(self.bench), "--source", str(self.source),
            "--label", "tk-test", "--aiosd", str(self.aiosd),
            "--out", str(self.out), "--diagnostic-root", str(self.diagnostic),
            "--workers", "8", "--blocks", "6",
        ])

    def test_validate_accepts_new_diagnostic_child(self):
        self.assertEqual(runner.validate(self.args()), self.out.resolve())

    def test_validate_rejects_existing_or_outside_output(self):
        self.out.mkdir()
        with self.assertRaises(ValueError):
            runner.validate(self.args())
        self.out.rmdir()
        outside = self.root / "outside"
        args = self.args()
        args.out = outside
        with self.assertRaises(ValueError):
            runner.validate(args)

    def test_command_pins_frozen_inputs_and_bounds(self):
        args = self.args()
        with mock.patch.dict(os.environ, N3_LEAF="/sys/fs/cgroup/test/n3-aiosd"):
            command = runner.command(args, self.out)
        self.assertEqual(command[:4], [str(self.bench), "-I", "-B",
                                      str(self.source / "benchmarks_v2/nn/n3_side_by_side.py")])
        self.assertIn("--cgroup-root", command)
        self.assertEqual(command[command.index("--cgroup-root") + 1], "/sys/fs/cgroup/test/n3-aiosd")
        self.assertEqual(command[command.index("--count") + 1], "160")
        self.assertEqual(command[command.index("--blocks") + 1], "6")

    def test_remove_group_removes_empty_tree(self):
        group = self.root / "group"
        child = group / "child"
        child.mkdir(parents=True)
        runner.remove_group(group)
        self.assertFalse(group.exists())

    def test_empty_busy_coordinator_is_a_recorded_warning(self):
        root = self.root / "unit"
        coordinator = root / "coordinator"
        coordinator.mkdir(parents=True)
        (root / "cgroup.subtree_control").write_text("")
        warning = self.root / "cleanup-warning.json"
        with mock.patch.object(runner, "remove_group", side_effect=OSError(16, "Device or resource busy")):
            runner.cleanup(root, "", coordinator, root / "absent-leaf", warning)
        self.assertIn("Device or resource busy", warning.read_text())

    def test_populated_coordinator_is_still_fatal(self):
        root = self.root / "unit"
        coordinator = root / "coordinator"
        coordinator.mkdir(parents=True)
        (root / "cgroup.subtree_control").write_text("")
        with mock.patch.object(runner, "remove_group", side_effect=OSError("cgroup stayed populated")):
            with self.assertRaises(RuntimeError):
                runner.cleanup(root, "", coordinator, root / "absent-leaf", self.root / "warning.json")


if __name__ == "__main__":
    unittest.main()
