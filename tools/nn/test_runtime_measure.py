"""Regression tests for runtime_measure.py; no NN or privileged cgroup access."""
import io
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import runtime_measure as measure


class PureMeasurements(unittest.TestCase):
    def test_cpu_lists(self):
        self.assertEqual(measure.cpu_list("0,2-4,7\n"), [0, 2, 3, 4, 7])
        self.assertEqual(measure.parse_shared_cpus("0-1"), [0, 1])
        self.assertIsNone(measure.parse_shared_cpus("not-a-list"))

    def test_nearest_rank_and_empty(self):
        self.assertEqual(measure.percentile([30, 10, 20], .5), 20)
        self.assertEqual(measure.percentile(range(1, 201), .99), 198)
        self.assertIsNone(measure.percentile([], .95))
        with self.assertRaises(ValueError):
            measure.percentile([1], 1.1)

    def test_latency_distribution_retains_raw_marker(self):
        row = measure.latency_distribution([
            {"confirmation_ns": 4}, {"confirmation_ns": None}, {"confirmation_ns": 2},
        ], "confirmation_ns")
        self.assertEqual((row["count"], row["p50_ns"], row["max_ns"]), (2, 2, 4))
        self.assertTrue(row["raw_samples_retained"])

    def test_rollup_units_and_missing_fields(self):
        row = measure.parse_rollup("Pss: 10\nPss_Anon: 7\nPss_File: 3\nRss: 20\n")
        self.assertEqual(row, {"Pss": 10240, "Pss_Anon": 7168, "Pss_File": 3072, "Rss": 20480})
        self.assertNotIn("Pss_Shmem", row)

    def test_smaps_aggregates_segments_and_keeps_top_eight(self):
        lines = [
            "1000-2000 rw-p 00000000 00:00 0 [heap]",
            "Size: 4 kB", "Rss: 3 kB", "Pss: 2 kB",
            "3000-4000 rw-p 00000000 00:00 0 [stack]",
            "Size: 4 kB", "Rss: 1 kB", "Pss: 1 kB",
            "5000-6000 r--p 00000000 08:01 10 /lib/a file.so",
            "Size: 4 kB", "Rss: 4 kB", "Pss: 3 kB", "AnonHugePages: 0 kB",
            "6000-7000 r--p 00000000 08:01 10 /lib/a file.so",
            "Size: 4 kB", "Rss: 2 kB", "Pss: 1 kB",
        ]
        for index in range(10):
            lines.extend([f"{8000 + index * 4096:x}-{9000 + index * 4096:x} r--p 00000000 08:01 1 /lib/f{index}.so",
                          "Size: 4 kB", "Rss: 4 kB", f"Pss: {index + 1} kB"])
        row = measure.parse_smaps("\n".join(lines))
        self.assertEqual(row["heap"], {"size_bytes": 4096, "rss_bytes": 3072, "pss_bytes": 2048})
        self.assertEqual(row["stack"]["pss_bytes"], 1024)
        named = {item["path"]: item for item in row["file_mappings"]}
        self.assertEqual(named["/lib/a file.so"]["pss_bytes"], 4096)
        self.assertEqual(named["/lib/a file.so"]["size_bytes"], 8192)
        self.assertEqual(len(row["file_mappings"]), 8)
        self.assertGreater(row["other_file_pss_bytes"], 0)

    def test_agent_directory_translation_never_guesses(self):
        names = measure.agent_name_map("order_service", "default", slots=2)
        self.assertEqual(names[measure.agent_dir_name("order_service_tester_agent_slot_1")],
                         "order_service_tester_agent_slot_1")
        self.assertNotIn("agent_deadbeef", names)

    def test_memory_peak_uses_anon_file_kernel(self):
        rows = [{"anon_file_kernel_bytes": 10, "anon": 10},
                {"anon_file_kernel_bytes": 30, "anon": 30},
                {"anon_file_kernel_bytes": None}]
        self.assertIs(measure.memory_peak_sample(rows), rows[1])
        self.assertIsNone(measure.memory_peak_sample([]))

    def test_pressure_parser_uses_real_some_full_rows(self):
        text = ("some avg10=1.23 avg60=0.50 avg300=0.10 total=123456\n"
                "full avg10=0.10 avg60=0.05 avg300=0.01 total=7890\n"
                "some total=bad\n")
        self.assertEqual(measure.pressure_totals(text, "cpu"),
                         {"cpu.some_total_usec": 123456, "cpu.full_total_usec": 7890})
        self.assertEqual(measure.pressure_totals(text, "memory"),
                         {"memory.some_total_usec": 123456, "memory.full_total_usec": 7890})
        self.assertEqual(measure.pressure_totals("some total=bad\nfull avg10=1.0\n", "io"), {})
        self.assertEqual(measure.pressure_totals("", "io"), {})
        self.assertEqual(measure.key_values("usage_usec 42\nnot-a-number x\n"), {"usage_usec": 42})

    def test_output_is_new_and_confined_to_diagnostic(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            out = measure.prepare_output(root / "diagnostic" / "one", root)
            self.assertTrue(out.is_dir())
            with self.assertRaises(FileExistsError):
                measure.prepare_output(out, root)
            for invalid in (root / "formal" / "forbidden", root / "build" / "forbidden",
                            root / "diagnostic"):
                with self.subTest(path=invalid), self.assertRaises(ValueError):
                    measure.prepare_output(invalid, root)

    def test_identity_prefers_frozen_commit_and_denies_artifact_use(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            (artifacts / "aiosd").write_bytes(b"synthetic-binary")
            frozen = root / "frozen" / "rt0"
            frozen.mkdir(parents=True)
            (frozen / "source.sha256").write_text("synthetic-manifest\n")
            (frozen / "commit").write_text("frozen-commit\n")
            args = SimpleNamespace(root=root, label="rt0", artifacts=artifacts,
                                   command="micro_topology")
            completed = SimpleNamespace(returncode=0, stdout="worktree-commit\n", stderr="")
            with patch.object(measure.subprocess, "run", return_value=completed), \
                    patch.object(measure, "process_cgroup", return_value=Path("/sys/fs/cgroup/test.service")):
                identity = measure.build_identity(args, root / "out")
            self.assertEqual(identity["kind"], "development-diagnostic")
            self.assertEqual(identity["git_commit"], "frozen-commit")
            self.assertEqual(identity["worktree_git_commit"], "worktree-commit")
            self.assertEqual(identity["commit_source"], "frozen")
            self.assertFalse(identity["runtime_artifacts_used"])
            self.assertEqual(identity["artifact_sha256"]["aiosd"], measure.sha256_file(artifacts / "aiosd"))
            self.assertIsNotNone(identity["source_manifest_sha256"])

    def test_identity_works_without_git_in_frozen_tree(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            frozen = root / "frozen" / "rt0"
            frozen.mkdir(parents=True)
            (frozen / "commit").write_text("archive-commit\n")
            args = SimpleNamespace(root=root, label="rt0", artifacts=None, command="observer")
            failed = SimpleNamespace(returncode=128, stdout="", stderr="not a git repository")
            with patch.object(measure.subprocess, "run", return_value=failed), \
                    patch.object(measure, "process_cgroup", return_value=Path("/sys/fs/cgroup/test.service")):
                identity = measure.build_identity(args, root / "out")
            self.assertEqual(identity["git_commit"], "archive-commit")
            self.assertIsNone(identity["worktree_git_commit"])
            self.assertEqual(identity["commit_source"], "frozen")
            self.assertFalse(identity["runtime_artifacts_used"])

    def test_json_lines_are_strict(self):
        stream = io.StringIO()
        measure._json_line(stream, {"sample": 1})
        self.assertEqual(json.loads(stream.getvalue()), {"sample": 1})
        with self.assertRaises(ValueError):
            measure._json_line(io.StringIO(), {"sample": float("nan")})

    def test_snapshot_status_and_pss_evidence_do_not_hide_missing_data(self):
        self.assertEqual(measure.snapshot_status([], []), "measured")
        self.assertEqual(measure.snapshot_status(["port failed"], []), "measured_with_errors")
        self.assertEqual(measure.snapshot_status([], ["attempts missing"]), "inconclusive")
        self.assertEqual(measure.pss_evidence({"pss_processes": 0, "pss_unreadable": 0})[1],
                         ["no processes were available for PSS observation"])
        self.assertEqual(measure.pss_evidence({"pss_processes": 2, "pss_unreadable": 2})[1],
                         ["all target processes were unreadable for PSS"])
        errors, inconclusive = measure.pss_evidence({"pss_processes": 2, "pss_unreadable": 1})
        self.assertEqual(inconclusive, [])
        self.assertIn("1 of 2", errors[0])

    def test_schedstat_unavailable_is_none_not_zero(self):
        missing = {"available": False, "tasks": {}, "errors": ["missing"]}
        delta = measure._sched_delta(missing, missing)
        self.assertFalse(delta["available"])
        self.assertIsNone(delta["run_ns"])
        self.assertIsNone(delta["wait_ns"])

    def test_freeze_deadline_rejects_late_matching_read(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cgroup.events"
            path.write_text("populated 1\nfrozen 1\n")
            met, observed = measure._wait_flag(path, "frozen", 1, time.perf_counter_ns() + 1_000_000)
            self.assertTrue(met)
            self.assertLessEqual(observed, time.perf_counter_ns() + 1_000_000)
            met, _ = measure._wait_flag(path, "frozen", 1, time.perf_counter_ns() - 1)
            self.assertFalse(met)

    def test_freeze_preflight_rejects_foreign_or_stale_state(self):
        with tempfile.TemporaryDirectory() as directory:
            scope = Path(directory)
            (scope / "cgroup.events").write_text("populated 1\nfrozen 0\n")
            (scope / "cgroup.freeze").write_text("0\n")
            measure._preflight_freeze(scope)
            (scope / "cgroup.freeze").write_text("1\n")
            with self.assertRaisesRegex(RuntimeError, "already owned"):
                measure._preflight_freeze(scope)
            (scope / "cgroup.freeze").write_text("0\n")
            (scope / "cgroup.events").write_text("populated 1\nfrozen 1\n")
            with self.assertRaisesRegex(RuntimeError, "stale"):
                measure._preflight_freeze(scope)

    def test_coordinator_migration_precedes_cpu_enable(self):
        class Node:
            def __init__(self, path, events, root_procs=""):
                self.path, self.events, self.root_procs = path, events, root_procs

            def __truediv__(self, name):
                return Node(f"{self.path}/{name}", self.events, self.root_procs)

            def write_text(self, value):
                self.events.append(("write", self.path, value))

            def read_text(self):
                self.events.append(("read", self.path))
                return self.root_procs

        events = []
        parent, coordinator = Node("root", events), Node("root/coordinator", events)
        measure._enable_cpu_after_migration(parent, coordinator, 123)
        self.assertEqual(events, [
            ("write", "root/coordinator/cgroup.procs", "123"),
            ("read", "root/cgroup.procs"),
            ("write", "root/cgroup.subtree_control", "+cpu"),
        ])
        events.clear()
        occupied = Node("root", events, root_procs="123")
        with self.assertRaisesRegex(RuntimeError, "internal processes"):
            measure._enable_cpu_after_migration(occupied, Node("root/coordinator", events), 123)
        self.assertNotIn(("write", "root/cgroup.subtree_control", "+cpu"), events)

    def test_observer_parser_is_distinct_from_measurement_command(self):
        args = measure.build_parser().parse_args([
            "observer", "order", "--root", "/tmp/root", "--out", "/tmp/root/diagnostic/run",
            "--cgroup", "/sys/fs/cgroup/example", "--port", "1234",
        ])
        self.assertEqual(args.command, "observer")
        self.assertIs(args.function, measure._order_snapshot)

    def test_observer_rejects_exclusive_measurement_commands(self):
        for command in ("micro_topology", "micro_freezer", "micro_share"):
            with self.subTest(command=command), patch("sys.stderr", new=io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    measure.build_parser().parse_args(["observer", command])
                self.assertEqual(raised.exception.code, 2)


class TopologyEvidence(unittest.TestCase):
    def topology(self, smt=1):
        rows = []
        for cpu, core, siblings in ((0, 10, [0, 1]), (1, 10, [0, 1]),
                                    (2, 11, [2, 3]), (3, 11, [2, 3]),
                                    (4, 12, [4, 5]), (5, 12, [4, 5])):
            text = ",".join(map(str, siblings))
            rows.append({"cpu": cpu, "physical_package_id": "0", "core_id": str(core),
                         "thread_siblings": siblings, "shared_cpus": siblings,
                         "thread_siblings_list": text, "shared_cpu_list": text})
        return {"online_cpus": [0, 1, 2, 3, 4, 5], "smt_active": smt, "cpus": rows}

    def session(self, number, topology, sibling=140, others=105):
        values = {"baseline:1": 100, "sibling_pair:2": sibling,
                  "independent_pair_0:2": others, "independent_pair_1:2": others,
                  "independent_pair_2:2": others}
        return {"session": number, "topology": topology,
                "combinations": {key: {"median_makespan_ns": value} for key, value in values.items()}}

    def test_layout_uses_actual_siblings_and_online_cpus(self):
        topology = self.topology()
        layout = {row["role"]: row["cpus"] for row in measure.topology_layout(topology)}
        self.assertEqual(layout["sibling_pair"], [0, 1])
        self.assertEqual(layout["independent_pair_0"], [0, 2])
        self.assertEqual(layout["independent_pair_1"], [0, 4])
        self.assertEqual(layout["independent_pair_2"], [2, 4])
        self.assertTrue(measure.topology_sysfs_ok(topology))
        self.assertFalse(measure.topology_sysfs_ok(self.topology(smt=0)))

    def test_adjacent_smt_pairs_are_deduplicated_by_physical_core(self):
        topology = self.topology()
        layout = {row["role"]: row["cpus"] for row in measure.topology_layout(topology)}
        self.assertEqual(layout["single_independent"], [2])
        self.assertEqual(layout["independent_pair_2"], [2, 4])
        self.assertNotEqual(layout["independent_pair_2"], [2, 3])
        self.assertTrue(measure.cpus_are_siblings(topology, 2, 3))
        self.assertFalse(measure.cpus_are_siblings(topology, 2, 4))
        self.assertTrue(measure.topology_sysfs_ok(topology))

    def test_verdict_requires_two_sessions_and_sysfs_facts(self):
        topology = self.topology()
        supported = measure.analyze_topology([self.session(1, topology), self.session(2, topology, 150, 110)])
        self.assertEqual(supported["verdict"], "hyperthread_supported")
        self.assertEqual(measure.analyze_topology([self.session(1, topology)])["verdict"], "inconclusive")
        no_smt = measure.analyze_topology([self.session(1, self.topology(smt=0)),
                                           self.session(2, self.topology(smt=0))])
        self.assertEqual(no_smt["verdict"], "inconclusive")
        slow = measure.analyze_topology([self.session(1, topology, 140, 130),
                                         self.session(2, topology, 150, 140)])
        self.assertEqual(slow["verdict"], "all_pairs_slow_T1_not_supported")

    def test_merge_topology_combines_session_outputs(self):
        topology = self.topology()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inputs = []
            for number in (1, 2):
                output = root / f"session-{number}"
                output.mkdir()
                payload = self.session(number, topology)
                payload.update(session=number, sysfs_topology=topology)
                (output / "result.json").write_text(json.dumps(payload))
                inputs.append(str(output))
            merged = measure._merge_topology(SimpleNamespace(input=inputs))
            self.assertEqual(merged["status"], "measured")
            self.assertEqual(merged["topology_verdict"]["verdict"], "hyperthread_supported")


class SnapshotEvidence(unittest.TestCase):
    def test_b4_port_failure_and_unreadable_pss_are_not_measured(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scope = root / "scope"
            scope.mkdir()
            (scope / "cgroup.procs").write_text("")
            (scope / "memory.stat").write_text("anon 10\nfile 20\nkernel 30\n")
            out = root / "out"
            out.mkdir()
            args = SimpleNamespace(cgroup=[str(scope)], pid=[], self_mappings=False,
                                   status_port=1, out=out)
            detail = {"pss_processes": 1, "pss_unreadable": 0}
            with patch.object(measure, "pss_detail", return_value=detail), \
                    patch.object(measure, "runtime_status", return_value={"http_status": None, "error": "refused"}):
                row = measure._b4_snapshot(args)
            self.assertEqual(row["status"], "measured_with_errors")
            self.assertTrue(any("port 1 failed" in error for error in row["errors"]))
            detail["pss_unreadable"] = 1
            args.out = root / "out-unreadable"
            args.out.mkdir()
            with patch.object(measure, "pss_detail", return_value=detail), \
                    patch.object(measure, "runtime_status", return_value={"http_status": 200, "body": {}}):
                row = measure._b4_snapshot(args)
            self.assertEqual(row["status"], "inconclusive")

    def test_main_returns_nonzero_and_result_is_self_describing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scope = root / "scope"
            scope.mkdir()
            (scope / "cgroup.procs").write_text("")
            (scope / "memory.stat").write_text("anon 10\nfile 20\nkernel 30\n")
            out = root / "diagnostic" / "run"
            detail = {"pss_processes": 1, "pss_unreadable": 1}
            failed_git = SimpleNamespace(returncode=128, stdout="", stderr="not a git repository")
            with patch.object(measure, "pss_detail", return_value=detail), \
                    patch.object(measure, "runtime_status", return_value={"http_status": None, "error": "refused"}), \
                    patch.object(measure, "process_cgroup", return_value=Path("/sys/fs/cgroup/test.service")), \
                    patch.object(measure.subprocess, "run", return_value=failed_git), \
                    patch("builtins.print"):
                code = measure.main(["snapshot", "b4", "--root", str(root), "--label", "rt0",
                                     "--out", str(out), "--cgroup", str(scope), "--status-port", "1"])
            self.assertEqual(code, 2)
            result = json.loads((out / "result.json").read_text())
            self.assertEqual(result["kind"], "development-diagnostic")
            self.assertEqual(result["status"], "inconclusive")
            self.assertIn("frozen_commit", result)
            self.assertIn("source_manifest_sha256", result)


class WorkerProtocol(unittest.TestCase):
    def read_ready(self, child):
        with selectors.DefaultSelector() as ready:
            ready.register(child.stdout, selectors.EVENT_READ)
            if not ready.select(5):
                self.fail("worker did not become ready")
            return json.loads(child.stdout.readline())

    @staticmethod
    def cpu_ticks(pid):
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return int(fields[11]) + int(fields[12])

    def test_both_worker_kinds_consume_cpu_after_g_and_exit_on_eof(self):
        cpus = ",".join(map(str, sorted(os.sched_getaffinity(0))))
        for kind in ("foreground", "background"):
            with self.subTest(kind=kind):
                child = subprocess.Popen(
                    [sys.executable, "-I", str(Path(measure.__file__).resolve()), "_busy", cpus, kind],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    self.assertTrue(self.read_ready(child)["ready"])
                    ticks_before = self.cpu_ticks(child.pid)
                    child.stdin.write("G")
                    child.stdin.flush()
                    time.sleep(.3)
                    self.assertGreater(self.cpu_ticks(child.pid), ticks_before)
                    child.stdin.close()
                    child.stdin = None
                    stdout, stderr = child.communicate(timeout=2)
                    self.assertEqual(child.returncode, 0, stderr)
                    self.assertGreater(json.loads(stdout.splitlines()[-1])["completed"], 0)
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.communicate(timeout=2)


if __name__ == "__main__":
    unittest.main()
