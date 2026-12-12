"""Pure-Python unit tests for the M5 zygote probe; never launches aios-worker."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import textwrap
import time
import unittest
from unittest import mock


MODULE_PATH = Path(__file__).with_name("zygote_python_probe.py")
SPEC = importlib.util.spec_from_file_location("zygote_python_probe_under_test", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class FrameTests(unittest.TestCase):
    def test_encode_parse_round_trip(self):
        value = {"op": "spawn", "cgroup": "/sys/fs/cgroup/x", "socket": "/tmp/x.sock"}
        raw = probe.encode_frame(value)
        self.assertTrue(raw.endswith(b"\n"))
        self.assertEqual(probe.parse_frame(raw), value)

    def test_frame_rejects_malformed_incomplete_oversize_and_non_object(self):
        for raw in (b"", b"{}", b"not-json\n", b"[]\n", b"{}\n"):
            with self.subTest(raw=raw):
                if raw == b"{}\n":
                    self.assertEqual(probe.parse_frame(raw), {})
                else:
                    with self.assertRaises(probe.ProbeError):
                        probe.parse_frame(raw)
        with self.assertRaises(probe.ProbeError):
            probe.parse_frame(b'{"x":1}\n', max_bytes=2)

    def test_frame_reader_buffers_multiple_frames_and_times_out(self):
        left, right = socket.socketpair()
        try:
            left.sendall(probe.encode_frame({"n": 1}) + probe.encode_frame({"n": 2}))
            reader = probe.FrameReader(right.fileno(), probe.CONTROL_MAX_BYTES)
            self.assertEqual(reader.read_frame(1.0), {"n": 1})
            self.assertEqual(reader.read_frame(1.0), {"n": 2})
            with self.assertRaises(probe.ProbeError):
                reader.read_frame(0.01)
        finally:
            left.close()
            right.close()


class ValidationTests(unittest.TestCase):
    def test_ready_requires_pid_and_exact_mechanism(self):
        frame = {"ready": 42, "mechanism": "python_cow_clone3"}
        self.assertEqual(probe.validate_ready(frame, 42, "python_cow_clone3"), frame)
        with self.assertRaises(probe.ProbeError):
            probe.validate_ready(frame, 43, "python_cow_clone3")
        with self.assertRaises(probe.ProbeError):
            probe.validate_ready(frame, 42, "native_cow_clone3")
        cold = {"ready": 42, "mechanism": "python_cold_exec_cgroup_migration"}
        self.assertEqual(
            probe.validate_ready(cold, 42, "python_cold_exec_cgroup_migration"),
            cold,
        )

    def test_thread_check_requires_exactly_one(self):
        self.assertEqual(probe.validate_threads(1), 1)
        for value in (None, 0, 2, True, "1"):
            with self.subTest(value=value):
                with self.assertRaises(probe.ProbeError):
                    probe.validate_threads(value)

    def test_ping_math_shutdown_and_exit_validation(self):
        self.assertEqual(probe.validate_ping({"ok": True, "pid": 7}, 7)["pid"], 7)
        with self.assertRaises(probe.ProbeError):
            probe.validate_ping({"ok": True, "pid": 8}, 7)
        good = {"ok": True, "pid": 7, "result": {"result": 4}}
        self.assertEqual(probe.validate_math(good, 7), good)
        for result in (None, {"result": 5}, {"result": True}, {"result": "4"}):
            with self.subTest(result=result):
                with self.assertRaises(probe.ProbeError):
                    probe.validate_math({"ok": True, "pid": 7, "result": result}, 7)
        self.assertEqual(probe.validate_shutdown({"ok": True, "bye": True})["bye"], True)
        with self.assertRaises(probe.ProbeError):
            probe.validate_shutdown({"ok": True, "bye": False})
        self.assertEqual(probe.validate_exit_code(0), 0)
        for code in (None, 1, -9, False, "0"):
            with self.subTest(code=code):
                with self.assertRaises(probe.ProbeError):
                    probe.validate_exit_code(code)

    def test_proc_cgroup_parser(self):
        self.assertEqual(probe.parse_proc_cgroup("0::/user.slice/x.service\n"), "/user.slice/x.service")
        with self.assertRaises(probe.ProbeError):
            probe.parse_proc_cgroup("1:name=systemd:/x\n")
        with self.assertRaises(probe.ProbeError):
            probe.parse_proc_cgroup("0::/../escape\n")


class OutputAndIdentityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.diagnostic = self.base / "diagnostic"
        self.diagnostic.mkdir()

    def tearDown(self):
        self.temporary.cleanup()

    def test_output_must_be_new_empty_and_under_diagnostic_root(self):
        out = self.diagnostic / "fresh"
        root, observed = probe.prepare_output(self.diagnostic, out)
        self.assertEqual(root, self.diagnostic.resolve())
        self.assertEqual(observed, out)
        (out / "stale").write_text("x")
        with self.assertRaises(probe.ProbeError):
            probe.prepare_output(self.diagnostic, out)
        with self.assertRaises(probe.ProbeError):
            probe.prepare_output(self.diagnostic, self.base / "escape")
        with self.assertRaises(probe.ProbeError):
            probe.prepare_output(self.diagnostic, self.diagnostic)

    def test_formal_and_symlink_escape_are_refused(self):
        formal = self.diagnostic / "formal"
        formal.mkdir()
        with self.assertRaises(probe.ProbeError):
            probe.prepare_output(self.diagnostic, formal / "run")
        outside = self.base / "outside"
        outside.mkdir()
        link = self.diagnostic / "link"
        link.symlink_to(outside, target_is_directory=True)
        with self.assertRaises(probe.ProbeError):
            probe.prepare_output(self.diagnostic, link / "run")

    def test_hash_source_inputs_covers_trusted_runtime_files(self):
        source = self.base / "source"
        for relative in probe.SOURCE_INPUTS:
            path = source / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(relative + "\n", encoding="utf-8")
        (source / "aios" / "extra.py").write_text("VALUE = 1\n", encoding="utf-8")
        identity = probe.hash_source_inputs(source)
        self.assertIn("aios/tool/worker.py", identity["files"])
        self.assertIn("aios/extra.py", identity["files"])
        expected = hashlib.sha256((source / "aios" / "tool" / "worker.py").read_bytes()).hexdigest()
        self.assertEqual(identity["files"]["aios/tool/worker.py"], expected)
        self.assertEqual(len(identity["combined_sha256"]), 64)

    def test_attempt_limits_match_order_tester(self):
        self.assertEqual(
            probe.ATTEMPT_LIMITS,
            {
                "cpu.max": "40000 100000",
                "memory.max": "134217728",
                "pids.max": "8",
            },
        )
        self.assertEqual(probe.OPTIONAL_ATTEMPT_LIMITS, {"memory.swap.max": "0"})
        self.assertEqual(probe.SPAWN_COUNT, 20)


class EnvironmentAndSummaryTests(unittest.TestCase):
    def test_worker_environment_is_fixed_whitelist(self):
        with mock.patch.dict(
            os.environ,
            {
                "PATH": "/trusted/bin",
                "AIOS_BACKEND": "rust",
                "AIOS_SANDBOX_POLICY": "caller-policy",
                "PYTHONPATH": "/candidate",
                "SECRET_TOKEN": "must-not-leak",
            },
            clear=True,
        ):
            self.assertEqual(
                probe.worker_environment(),
                {
                    "PATH": "/trusted/bin",
                    "LANG": "C.UTF-8",
                    "PYTHONDONTWRITEBYTECODE": "1",
                    "AIOS_BACKEND": "python",
                },
            )

    def test_optional_swap_file_is_not_mandatory(self):
        with tempfile.TemporaryDirectory() as temporary:
            cgroups = probe.DelegatedCgroups()
            cgroups.root = Path(temporary)
            cgroups._enabled_controllers = True
            group = cgroups.create_attempt("attempt")
            self.assertFalse((group / "memory.swap.max").exists())
            self.assertEqual((group / "cpu.max").read_text().strip(), "40000 100000")

    def test_failed_receipts_are_excluded_from_success_metrics(self):
        arm = {
            "receipts": [
                {"ok": True, "spawn_to_ready_ms": 10, "math": {"result": {"result": 4}}, "exit_code": 0},
                {"ok": False, "spawn_to_ready_ms": 1000, "math": None, "exit_code": None},
            ],
            "errors": ["synthetic"],
        }
        summary = probe.summarize_arm(arm)
        self.assertEqual(summary["metrics"]["spawn_to_ready_ms"], {"n": 1, "median": 10, "p95": 10})
        self.assertEqual(
            summary["failure_metrics"]["spawn_to_ready_ms"], {"n": 1, "median": 1000, "p95": 1000}
        )
        self.assertEqual(summary["successful"], 1)
        self.assertEqual(summary["failed"], 1)

    @staticmethod
    def _successful_arm(mechanism: str, count: int = 20):
        receipts = [
            {
                "ok": True,
                "threads_before_fork": 1,
                "math": {"result": {"result": 4}},
                "exit_code": 0,
                "spawn_to_ready_ms": 10,
            }
            for _ in range(count)
        ]
        return {
            "ready": {"mechanism": mechanism},
            "receipts": receipts,
            "errors": [],
            "fatal_error": None,
            "stats": {"ok": True},
            "shutdown": {"exit_code": 0, "errors": []},
        }

    def test_cold_failure_does_not_block_cow_gate(self):
        cow = self._successful_arm("python_cow_clone3")
        cold = self._successful_arm("python_cold_exec_cgroup_migration", 19)
        summary = probe.build_summary({"kind": "development-diagnostic"}, None, cow, cold, {"passed": True}, None)
        self.assertTrue(summary["cow_gate_passed"])
        self.assertTrue(summary["r2_r4_eligible"])
        self.assertFalse(summary["cold_comparison_valid"])
        self.assertFalse(summary["comparison_complete"])

    def test_cow_ready_failure_keeps_partial_arm_and_fails_gate(self):
        cow = {
            "ready": None,
            "receipts": [],
            "errors": ["Ready mechanism mismatch"],
            "fatal_error": "Ready mechanism mismatch",
        }
        cold = self._successful_arm("python_cold_exec_cgroup_migration")
        summary = probe.build_summary({"kind": "development-diagnostic"}, None, cow, cold, {"passed": True}, None)
        self.assertFalse(summary["cow_gate_passed"])
        self.assertFalse(summary["r2_r4_eligible"])
        self.assertTrue(summary["cold_comparison_valid"])
        self.assertEqual(summary["cow"]["fatal_error"], "Ready mechanism mismatch")


class FakeCgroups(probe.DelegatedCgroups):
    def __init__(self, base: Path, fail_group: str | None = None):
        super().__init__()
        self.root = base
        self.root_pids = [os.getpid()]
        (base / "cgroup.procs").write_text("\n".join(map(str, self.root_pids)) + "\n")
        self.self_group = base / "self"
        self.self_group.mkdir()
        self.bad = base / fail_group if fail_group else None
        if self.bad:
            self.bad.mkdir()
        self._self_created = True
        self._moved_self = False
        self._enabled_controllers = False
        self.alive_pids: set[int] = set()

    def _kill_and_remove(self, group: Path) -> None:
        if group == self.bad:
            raise probe.ProbeError("synthetic kill failure")
        shutil.rmtree(group)

    def _group_pids(self, group: Path):
        if group == self.root:
            return list(self.root_pids)
        return [123] if group.exists() else None

    def _pid_exists(self, pid: int) -> bool:
        return pid in self.alive_pids

    @staticmethod
    def _pid_cgroup(pid: int):
        return "/escaped.service"


class CleanupTests(unittest.TestCase):
    def test_cleanup_success_removes_created_groups(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            attempt = base / "attempt"
            attempt.mkdir()
            cgroups = FakeCgroups(base)
            cgroups.attempts = [attempt]
            report = cgroups.cleanup()
            self.assertTrue(report["passed"])
            self.assertEqual(report["leftovers"], [])
            self.assertFalse(attempt.exists())
            self.assertFalse(cgroups.self_group.exists())

    def test_cleanup_failure_is_explicit_not_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            cgroups = FakeCgroups(base, fail_group="bad")
            cgroups.attempts = [cgroups.bad]
            cgroups._created_groups.add(cgroups.bad)
            report = cgroups.cleanup()
            self.assertFalse(report["passed"])
            self.assertEqual(len(report["leftovers"]), 1)
            self.assertEqual(report["leftovers"][0]["pids"], [123])
            self.assertIn("synthetic kill failure", report["leftovers"][0]["reason"])

    def test_cleanup_rejects_unknown_root_process(self):
        with tempfile.TemporaryDirectory() as temporary:
            cgroups = FakeCgroups(Path(temporary))
            cgroups.root_pids.append(os.getpid() + 10000)
            report = cgroups.cleanup()
            self.assertFalse(report["passed"])
            self.assertTrue(any(item["kind"] == "unknown_root_process" for item in report["leftovers"]))

    def test_cleanup_rejects_unknown_cgroup_and_known_alive_pid(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            cgroups = FakeCgroups(base)
            unknown = base / "unknown"
            unknown.mkdir()
            (unknown / "cgroup.procs").write_text("222\n")
            cgroups.known_pids.add(333)
            cgroups.alive_pids.add(333)
            report = cgroups.cleanup()
            self.assertFalse(report["passed"])
            kinds = {item["kind"] for item in report["leftovers"]}
            self.assertIn("unknown_cgroup", kinds)
            self.assertIn("residual_process", kinds)
            self.assertIn("known_process_alive", kinds)

    def test_missing_observations_stay_none(self):
        summary = probe.build_summary(None, None, None, None, {"passed": True}, "synthetic")
        self.assertEqual(summary["kind"], "development-diagnostic")
        self.assertIsNone(summary["cow"]["metrics"]["spawn_to_ready_ms"]["median"])
        self.assertEqual(summary["cow"]["metrics"]["spawn_to_ready_ms"]["n"], 0)
        self.assertEqual(summary["cow"]["exit_codes_collected"], 0)
        self.assertFalse(summary["r2_r4_eligible"])
        self.assertEqual(summary["fatal_error"], "synthetic")


FAKE_WORKER = r'''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import socket
import sys
import time

mode = sys.argv[1]
source = Path(sys.argv[-1])
record = {"argv": sys.argv, "env": dict(os.environ)}
fd = os.open(source / "fake-observations.jsonl", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
os.write(fd, (json.dumps(record, sort_keys=True) + "\n").encode())
os.close(fd)


def serve(listener, ready_fd=None):
    if ready_fd is not None:
        os.write(ready_fd, b"R")
        os.close(ready_fd)
    connection, _ = listener.accept()
    with connection, connection.makefile("rb") as reader:
        for line in reader:
            request = json.loads(line)
            op = request.get("op")
            if op == "ping":
                time.sleep(0.003)
                response = {"ok": True, "pid": os.getpid(), "ts": time.time()}
            elif op == "exec":
                time.sleep(0.003)
                response = {"ok": True, "pid": os.getpid(), "result": {"result": 4}}
            elif op == "shutdown":
                time.sleep(0.003)
                response = {"ok": True, "bye": True}
            else:
                response = {"ok": False, "error": "unsupported"}
            connection.sendall((json.dumps(response) + "\n").encode())
            if op == "shutdown":
                return


if mode == "--zygote-python":
    if (source / "fail-cow").exists():
        print(json.dumps({"ready": os.getpid(), "mechanism": "native_cow_clone3"}), flush=True)
        raise SystemExit(0)
    print(json.dumps({"ready": os.getpid(), "mechanism": "python_cow_clone3"}), flush=True)
    children = {}
    first_poll = set()
    for line in sys.stdin:
        request = json.loads(line)
        op = request.get("op")
        if op == "spawn":
            read_fd, write_fd = os.pipe()
            pid = os.fork()
            if pid == 0:
                os.close(read_fd)
                listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                listener.bind(request["socket"])
                listener.listen(1)
                try:
                    serve(listener, write_fd)
                finally:
                    listener.close()
                    try:
                        os.unlink(request["socket"])
                    except FileNotFoundError:
                        pass
                    os._exit(0)
            os.close(write_fd)
            os.read(read_fd, 1)
            os.close(read_fd)
            children[pid] = None
            print(json.dumps({"ok": True, "pid": pid, "mechanism": "python_cow_clone3"}), flush=True)
        elif op == "poll":
            pid = request["pid"]
            if pid not in first_poll:
                first_poll.add(pid)
                print(json.dumps({"ok": True, "exit": None}), flush=True)
                continue
            waited, status = os.waitpid(pid, 0)
            code = os.waitstatus_to_exitcode(status)
            children[pid] = code
            print(json.dumps({"ok": True, "exit": code}), flush=True)
        elif op == "stats":
            print(json.dumps({"ok": True, "stats": {"ready_workers": len(children)}}), flush=True)
        elif op == "shutdown":
            print(json.dumps({"ok": True, "stats": {"ready_workers": 0}}), flush=True)
            raise SystemExit(0)
        else:
            print(json.dumps({"ok": False, "error": "unsupported"}), flush=True)
else:
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(sys.argv[4])
    listener.listen(1)
    print(json.dumps({"ready": os.getpid(), "mechanism": "python_cold_exec_cgroup_migration"}), flush=True)
    try:
        serve(listener)
    finally:
        listener.close()
        try:
            os.unlink(sys.argv[4])
        except FileNotFoundError:
            pass
'''


class FakeAttemptCgroups:
    def __init__(self, base: Path):
        self.mount = base
        self.root = base / "unit.service"
        self.root.mkdir()
        self.current_group: Path | None = None

    def register_pid(self, pid: int) -> None:
        pass

    def create_attempt(self, name: str) -> Path:
        group = self.root / name
        group.mkdir()
        for control, value in probe.ATTEMPT_LIMITS.items():
            (group / control).write_text(value + "\n")
        (group / "cpu.stat").write_text("usage_usec 100\nuser_usec 60\nsystem_usec 40\n")
        (group / "memory.peak").write_text("4096\n")
        (group / "pids.peak").write_text("1\n")
        (group / "memory.events").write_text("oom 0\noom_kill 0\n")
        (group / "pids.events").write_text("max 0\n")
        self.current_group = group
        return group

    def remove_attempt(self, group: Path) -> None:
        shutil.rmtree(group)


class TwentyRoundStateMachineTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.source = self.base / "source"
        self.source.mkdir()
        self.binary = self.base / "fake-worker"
        self.binary.write_text(FAKE_WORKER, encoding="utf-8")
        self.binary.chmod(0o700)
        self.out = self.base / "out"
        (self.out / "run").mkdir(parents=True)
        self.cgroups = FakeAttemptCgroups(self.base)

    def tearDown(self):
        self.temporary.cleanup()

    def _membership(self, pid: int) -> str:
        self.assertIsNotNone(self.cgroups.current_group)
        return "/" + str(self.cgroups.current_group.relative_to(self.cgroups.mount))

    @staticmethod
    def _metrics(pid: int, clock_ticks: int) -> dict[str, object]:
        return {"cpu_ms": 1.0, "vm_rss_kb": 1024, "vm_rss_bytes": 1048576, "threads": 1}

    def test_cow_and_cold_complete_twenty_rounds_with_real_protocol(self):
        emitted: list[dict[str, object]] = []
        with mock.patch.dict(
            os.environ,
            {
                "AIOS_BACKEND": "rust",
                "AIOS_SANDBOX_POLICY": "caller-policy",
                "PYTHONPATH": "/candidate",
                "SECRET_TOKEN": "must-not-leak",
            },
        ), mock.patch.object(probe, "read_process_metrics", side_effect=self._metrics), mock.patch.object(
            probe, "read_process_cgroup", side_effect=self._membership
        ):
            cow = probe.run_cow_arm(
                self.binary,
                self.source,
                self.base / "libpython.so",
                self.base / "python",
                self.cgroups.root,
                self.out,
                self.cgroups,
                emitted.append,
            )
            cold = probe.run_cold_arm(
                self.binary,
                self.source,
                self.base / "libpython.so",
                self.base / "python",
                self.cgroups.root,
                self.out,
                self.cgroups,
                emitted.append,
            )
        self.assertEqual(len(cow["receipts"]), 20)
        self.assertEqual(len(cold["receipts"]), 20)
        self.assertTrue(all(receipt["ok"] for receipt in cow["receipts"]))
        self.assertTrue(all(receipt["ok"] for receipt in cold["receipts"]))
        self.assertTrue(all(receipt["poll_attempts"] == 2 for receipt in cow["receipts"]))
        self.assertTrue(all(receipt["exit_code"] == 0 for receipt in cow["receipts"]))
        self.assertTrue(all(receipt["exit_code"] == 0 for receipt in cold["receipts"]))
        self.assertEqual(len(emitted), 40)
        for receipt in cow["receipts"] + cold["receipts"]:
            self.assertLess(receipt["ping_done_at"], receipt["math_done_at"])
            self.assertLess(receipt["math_done_at"], receipt["shutdown_done_at"])
            self.assertLess(
                receipt["spawn_to_first_work_ms"],
                (receipt["shutdown_done_at"] - receipt["spawn_started_at"]) * 1000.0,
            )
        observations = [json.loads(line) for line in (self.source / "fake-observations.jsonl").read_text().splitlines()]
        self.assertEqual(len(observations), 21)
        expected_env = probe.worker_environment()
        for observation in observations:
            self.assertEqual(observation["env"], expected_env)
            self.assertNotIn("SECRET_TOKEN", observation["env"])
            self.assertNotIn("AIOS_SANDBOX_POLICY", observation["env"])
        cow_argv = observations[0]["argv"]
        self.assertEqual(cow_argv[1], "--zygote-python")
        self.assertEqual(len(cow_argv), 6)
        for observation in observations[1:]:
            self.assertEqual(observation["argv"][1], "--cold-resident-python")
            self.assertEqual(len(observation["argv"]), 8)
        self.assertIsNotNone(cow["template_startup"]["startup_rusage_children_ms"])
        self.assertTrue(all(receipt["process_cpu_ms"] is not None for receipt in cold["receipts"]))
        self.assertTrue(all(receipt["process_cpu_source"].startswith("RUSAGE_CHILDREN") for receipt in cold["receipts"]))

    def test_cow_ready_failure_still_runs_cold_arm(self):
        (self.source / "fail-cow").write_text("fail\n")
        emitted: list[dict[str, object]] = []
        with mock.patch.object(probe, "read_process_metrics", side_effect=self._metrics), mock.patch.object(
            probe, "read_process_cgroup", side_effect=self._membership
        ):
            cow = probe.run_cow_arm(
                self.binary,
                self.source,
                self.base / "libpython.so",
                self.base / "python",
                self.cgroups.root,
                self.out,
                self.cgroups,
                emitted.append,
            )
            cold = probe.run_cold_arm(
                self.binary,
                self.source,
                self.base / "libpython.so",
                self.base / "python",
                self.cgroups.root,
                self.out,
                self.cgroups,
                emitted.append,
            )
        self.assertIsNotNone(cow["fatal_error"])
        self.assertEqual(cow["receipts"], [])
        self.assertEqual(len(cold["receipts"]), 20)
        self.assertTrue(all(receipt["ok"] for receipt in cold["receipts"]))
        summary = probe.build_summary(
            {"kind": "development-diagnostic"}, None, cow, cold, {"passed": True}, None
        )
        self.assertFalse(summary["r2_r4_eligible"])
        self.assertTrue(summary["cold_comparison_valid"])


if __name__ == "__main__":
    unittest.main()
