"""Protocol invariants. No network or built binaries required."""
import ast
import contextlib
import hashlib
import http.client
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from order_judge import FILES, RESPONSE, SUMS, TREE, TRUSTED, judge, sha, unpack
from order_ab import DEADLINE_NS, Telemetry, parse_daemon_env, pressure_totals, process_identity, tree_pids, write
import order_ab
import order_matrix
from order_matrix import completed, hashes, paths, schedule
from order_stats import cpu_metrics, percentile, pressure_events, status, summarize


def fixture_zip(extra=False, tamper=False):
    tree = hashlib.sha256()
    items = {}
    for name in FILES:
        bare = name.removeprefix("src/")
        data = RESPONSE[bare].encode()
        tree.update(f"{bare}:{len(data)}\n".encode() + data + b"\n")
        items[name] = data
    report = dict(workflow_id="sample", project="order_service", tests_intact=True,
                  verified_source_sha256=tree.hexdigest())
    items.update({
        "execution_evidence.json": json.dumps(
            dict(report, schema_version=1, candidate_sha256=tree.hexdigest())).encode(),
        "test_verification_log.json": json.dumps(report).encode(),
        "tests/test_public.py": b"# empty" if tamper else TRUSTED["tests/test_public.py"].encode(),
        "README.md": b"", "patch.diff": b"",
    })
    if extra:
        items["../outside"] = b"never extract"
    items[SUMS] = ("".join(f"{sha(v)}  {k}\n" for k, v in items.items()) +
                   f"{tree.hexdigest()}  {TREE}\n").encode()
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w") as archive:
        for name, blob in items.items():
            archive.writestr(name, blob)
    return result.getvalue()


class Protocol(unittest.TestCase):
    def test_external_public_and_hidden(self):
        response = judge(fixture_zip(), "sample")
        self.assertTrue(response["passed"])
        self.assertEqual((response["public"]["passed"], response["hidden"]["passed"]), (3, 2))

    def test_rejects_extra_paths_tampered_tests_and_wrong_workflow(self):
        for raw, workflow in ((fixture_zip(extra=True), "sample"),
                              (fixture_zip(tamper=True), "sample"), (fixture_zip(), "other")):
            with self.assertRaises(ValueError):
                unpack(raw, workflow)

    def test_server_deadline_does_not_determine_score(self):
        row = dict(status="succeeded", download_http=200, planned_ns=77, deadline_met=False,
                   downloaded_ns=77 + DEADLINE_NS, judged_ns=78 + DEADLINE_NS,
                   judge={"passed": True, "public": {"passed": 3}, "hidden": {"passed": 2}})
        self.assertEqual(status(row), (True, True, False))
        self.assertEqual(status(dict(row, downloaded_ns=row["judged_ns"], deadline_met=True)),
                         (True, False, False))
        row["judge"]["hidden"]["passed"] = 1
        self.assertEqual(status(row), (False, False, False))
        self.assertEqual(status({"http": 429}), (False, False, False))

    def test_nearest_rank(self):
        self.assertEqual(percentile([30, 20, 10, 60], .5), 20)
        self.assertEqual(percentile(range(1, 121), .95), 114)
        self.assertIsNone(percentile([], .95))

    def test_matrix_size_and_order(self):
        layout = dict(sequence="ABBA", warmup_blocks=2, widths=[16, 32], blocks=10)
        rounds = list(schedule(Path("."), layout))
        self.assertEqual(len(rounds), 24)
        self.assertEqual(sum(1 for _, label, _ in rounds if label == "measure"), 20)
        self.assertTrue(all("".join(k for k, _ in paths(block)) == "ABBA"
                            for _, _, block in rounds))
        with self.assertRaises(ValueError):
            list(schedule(Path("."), dict(layout, blocks=9)))

    def test_timed_path_and_measurement_segment_are_unchanged(self):
        source = (Path(__file__).resolve().parent / "order_ab.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        functions = {node.name: ast.get_source_segment(source, node)
                     for node in tree.body if isinstance(node, ast.FunctionDef)}
        self.assertEqual(hashlib.sha256(functions["order"].encode()).hexdigest(),
                         "7698abc0effe30044e84e3e97b9d31c25ed4af97c467e127bba7ab8f6a6c6f17")
        lines = functions["arm"].splitlines()
        start = next(i for i, line in enumerate(lines) if "warm = order(" in line)
        end = next(i for i, line in enumerate(lines) if "pss = tree_pss(" in line)
        segment = lines[start:end + 1]
        kept = [line for line in segment if "NN-ORDER-TELEMETRY" not in line]
        self.assertEqual(len(segment) - len(kept), 2)
        self.assertEqual(hashlib.sha256("\n".join(kept).encode()).hexdigest(),
                         "11e51fd00b5d414e7bf5be1d61acf22a1e201356adf8d43d18745ea47db6cd01")

    def test_diagnostic_daemon_environment_is_whitelisted(self):
        self.assertEqual(parse_daemon_env(["AIOS_NN_DISABLE=B7", "AIOS_MAX_CONCURRENT_JOBS=4"]),
                         {"AIOS_NN_DISABLE": "B7", "AIOS_MAX_CONCURRENT_JOBS": "4"})
        for mode in ("zip", "judge", "both"):
            self.assertEqual(parse_daemon_env(["AIOS_NN_ONESHOT=" + mode]), {"AIOS_NN_ONESHOT": mode})
        for invalid in ("AIOS_NN_LIBPYTHON=/tmp/bad", "AIOS_NN_ONESHOT=other", "PATH=/tmp", "AIOS_NN_DISABLE=", "AIOS_NN_DISABLE=B7 B1", "AIOS_NN_DISABLE"):
            with self.subTest(invalid=invalid), self.assertRaises(Exception):
                parse_daemon_env([invalid])

    def test_order_capacity_requires_an_explicit_audited_cold_or_both_diagnostic(self):
        key = "AIOS_NN_ORDER_MAX_CALLS"
        for limit in ("121", "122", "100", "0"):
            with self.subTest(limit=limit), self.assertRaises(order_ab.argparse.ArgumentTypeError):
                parse_daemon_env([f"{key}={limit}"])
        base = ["order_ab.py", "_arm", "--binary", "aiosd", "--out", "sample",
                "--width", "16", "--size", "120"]
        with mock.patch.object(order_ab, "arm") as arm:
            for option in ([], ["--daemon-env", "AIOS_NN_ONESHOT=both"]):
                with mock.patch.object(sys, "argv", base + ["--capacity", "--audit-budget"] + option):
                    order_ab.main()
                env = arm.call_args.args[0].daemon_env
                self.assertEqual(env, {key: "121", **parse_daemon_env(option[1:])})
            for option in ([], ["--audit-budget", "--disable", "B7"],
                           ["--audit-budget", "--daemon-env", "AIOS_NN_ONESHOT=zip"],
                           ["--audit-budget", "--daemon-env", "AIOS_MAX_CONCURRENT_JOBS=5"]):
                with (self.subTest(option=option), mock.patch.object(sys, "argv", base + ["--capacity"] + option),
                      contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit)):
                    order_ab.main()
            self.assertEqual(arm.call_count, 2)

    def test_summary_only_on_audited_both_capacity_arm(self):
        with self.assertRaises(order_ab.argparse.ArgumentTypeError):
            parse_daemon_env(["AIOS_NN_STATUS_SUMMARY=1"])
        base = ["order_ab.py", "_arm", "--binary", "aiosd", "--out", "sample",
                "--width", "16", "--size", "120", "--audit-budget", "--status-summary"]
        both = ["--daemon-env", "AIOS_NN_ONESHOT=both"]
        with mock.patch.object(order_ab, "arm") as arm:
            for flags in (["--capacity"], both):
                with (mock.patch.object(sys, "argv", base + flags),
                      contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit)):
                    order_ab.main()
            with mock.patch.object(sys, "argv", base + ["--capacity"] + both):
                order_ab.main()
            self.assertEqual(arm.call_args.args[0].daemon_env, {
                "AIOS_NN_STATUS_SUMMARY": "1", "AIOS_NN_ORDER_MAX_CALLS": "121", "AIOS_NN_ONESHOT": "both"})

    def test_template_settings_are_diagnostic_only(self):
        with self.assertRaises(order_ab.argparse.ArgumentTypeError):
            parse_daemon_env(["AIOS_NN_TEMPLATE_COW=freeze"])
        base = ["order_ab.py", "_arm", "--binary", "aiosd", "--out", "sample",
                "--width", "32", "--size", "120", "--audit-budget", "--capacity",
                "--daemon-env", "AIOS_NN_ONESHOT=both"]
        with mock.patch.object(order_ab, "arm") as arm:
            for flags in (["--template-cow", "prepare"],
                          ["--status-summary", "--template-cow", "other"]):
                with (mock.patch.object(sys, "argv", base + flags),
                      contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit)):
                    order_ab.main()
            for setting in ("prepare", "freeze", "both"):
                opts = ["--status-summary", "--template-cow", setting]
                with mock.patch.object(sys, "argv", base + opts):
                    order_ab.main()
                self.assertEqual(arm.call_args.args[0].daemon_env, {
                    "AIOS_NN_TEMPLATE_COW": setting, "AIOS_NN_STATUS_SUMMARY": "1",
                    "AIOS_NN_ORDER_MAX_CALLS": "121", "AIOS_NN_ONESHOT": "both"})
            self.assertEqual(arm.call_count, 3)

    def test_budget_snapshot_reads_the_order_principal(self):
        name = "order_service_patcher_agent"
        agent = dict(model_calls_used=3, max_model_calls=121, tokens_used=630, max_tokens=200_000,
                     input_tokens_used=360, output_tokens_used=270)
        drf = dict(agents={name: agent, "other": {}}, global_model_calls={"limit": 1000, "used": 3},
                   global_output_tokens={"limit": 1_000_000, "used": 630})
        with mock.patch.object(order_ab, "request", return_value=(200, json.dumps({"drf": drf}))) as request:
            snapshot = order_ab.diagnostic_snapshot(42)
        request.assert_called_once_with(42, "/core/status")
        budget = dict(agent=name, global_model_calls=drf["global_model_calls"],
                      global_output_tokens=drf["global_output_tokens"], **agent)
        self.assertEqual(snapshot, {"model_budget": budget})
        stats = dict(hits=2, misses=1, entries=1, hit_bytes=300)
        raw = json.dumps({"drf": drf, "console_summary": stats})
        with mock.patch.object(order_ab, "request", return_value=(200, raw)) as request:
            self.assertEqual(order_ab.diagnostic_snapshot(42), dict(model_budget=budget, console_summary=stats))
        request.assert_called_once_with(42, "/core/status")

    def test_cpu_metrics_read_real_model_process_without_mixing_counter_names(self):
        def measure(start, end):
            run = {"meta": {"before": {"proc_cpu_ms": start}, "after": {"proc_cpu_ms": end}},
                   "rows": [{"verified": True}]}
            return cpu_metrics([run])["cpu_split.model_service_ms_per_accepted"]

        exe = "aios-model-service"
        self.assertEqual(measure({exe: 10}, {exe: 30}), 20)
        self.assertEqual(measure({"model_service": 10}, {"model_service": 35}), 25)
        self.assertEqual(measure({exe: 10, "model_service": 0}, {exe: 30, "model_service": 99}), 20)
        self.assertIsNone(measure({exe: 10}, {"model_service": 35}))
        self.assertIsNone(measure(None, {exe: 30}))
        self.assertIsNone(measure({exe: 5}, {exe: None}))

    def test_cpu_metrics_keep_missing_observations_as_none(self):
        empty = cpu_metrics([])
        self.assertIsNone(empty["cpu_ms_per_accepted"])
        self.assertIsNone(empty["cpu_split.aiosd_ms_per_accepted"])
        meta = {"before": {"cpu_stat": {"usage_usec": 1_000_000},
                           "proc_cpu_ms": {"aiosd": 0.0},
                           "rusage_ms": {"driver_self": 0.0, "judge_children": 0.0}},
                "after": {"cpu_stat": {"usage_usec": 3_000_000},
                          "proc_cpu_ms": {"aiosd": 20.0},
                          "rusage_ms": {"driver_self": 5.0, "judge_children": 10.0}},
                "duration_s": 1.0}
        row = {"verified": True,
               "performance": {"verify_worker_cpu": "usage_usec 500000\n"},
               "artifact": {"zip_worker_receipt": {"usage": {"cpu.stat": "usage_usec 250000\n"}}}}
        values = cpu_metrics([{"meta": meta, "rows": [row]}])
        self.assertEqual(values["cpu_ms_per_accepted"], 2000.0)
        self.assertEqual(values["judge_worker_ms_per_accepted"], 500.0)
        self.assertEqual(values["zip_worker_ms_per_accepted"], 250.0)
        self.assertEqual(values["cpu_split.aiosd_ms_per_accepted"], 20.0)
        self.assertEqual(values["cpu_split.driver_self_ms_per_accepted"], 5.0)
        self.assertEqual(values["cpu_split.judge_children_ms_per_accepted"], 10.0)
        self.assertIsNone(values["cpu_split.model_service_ms_per_accepted"])
        self.assertIsNone(values["cpu_split.unattributed_ms_per_accepted"])

    def test_cpu_metrics_do_not_reset_a_missing_observation_across_runs(self):
        def meta(rusage):
            return {"before": {"cpu_stat": {"usage_usec": 0}, "proc_cpu_ms": {"aiosd": 0.0, "model_service": 0.0},
                               "rusage_ms": {"driver_self": 0.0, "judge_children": 0.0} if rusage else None},
                    "after": {"cpu_stat": {"usage_usec": 2_000_000},
                              "proc_cpu_ms": {"aiosd": 100.0, "model_service": 50.0},
                              "rusage_ms": {"driver_self": 40.0, "judge_children": 60.0} if rusage else None}}
        row = {"verified": True, "performance": {}, "artifact": {}}
        runs = [{"meta": meta(rusage), "rows": [row]} for rusage in (False, True)]
        values = cpu_metrics(runs)
        # The cgroup total and both daemon processes were observed in both runs.
        self.assertEqual(values["cpu_ms_per_accepted"], 2000.0)
        self.assertEqual(values["cpu_split.aiosd_ms_per_accepted"], 100.0)
        self.assertEqual(values["cpu_split.model_service_ms_per_accepted"], 50.0)
        # The driver was observed in one of two runs: its sum would not cover the denominator.
        for key in ("cpu_split.driver_self_ms_per_accepted", "cpu_split.judge_children_ms_per_accepted",
                    "judge_worker_ms_per_accepted", "zip_worker_ms_per_accepted",
                    "cpu_split.unattributed_ms_per_accepted"):
            self.assertIsNone(values[key], key)

    def test_cpu_metrics_report_each_component_on_its_own(self):
        meta = {"before": {"cpu_stat": {"usage_usec": 0},
                           "proc_cpu_ms": {"aiosd": 0.0, "model_service": 0.0},
                           "rusage_ms": {"driver_self": 0.0, "judge_children": 0.0}},
                "after": {"cpu_stat": {"usage_usec": 5_000_000},
                          "proc_cpu_ms": {"aiosd": 1000.0, "model_service": 500.0},
                          "rusage_ms": {"driver_self": 1000.0, "judge_children": 500.0}}}
        receipt = {"verified": True, "performance": {"verify_worker_cpu": "usage_usec 500000\n"},
                   "artifact": {"zip_worker_receipt": {"usage": {"cpu.stat": "usage_usec 500000\n"}}}}
        values = cpu_metrics([{"meta": meta, "rows": [receipt, {"verified": False}]}])
        self.assertEqual(values["cpu_ms_per_accepted"], 5000.0)
        self.assertEqual(values["cpu_split.unattributed_ms_per_accepted"], 1000.0)
        # A judge receipt missing on an accepted order hides the judge and the remainder only.
        values = cpu_metrics([{"meta": meta, "rows": [dict(receipt, performance={})]}])
        self.assertEqual(values["cpu_ms_per_accepted"], 5000.0)
        self.assertEqual(values["zip_worker_ms_per_accepted"], 500.0)
        self.assertEqual(values["cpu_split.aiosd_ms_per_accepted"], 1000.0)
        self.assertIsNone(values["judge_worker_ms_per_accepted"])
        self.assertIsNone(values["cpu_split.unattributed_ms_per_accepted"])
        # A ZIP receipt missing on an accepted order likewise leaves the judge figure alone.
        values = cpu_metrics([{"meta": meta, "rows": [dict(receipt, artifact={})]}])
        self.assertEqual(values["judge_worker_ms_per_accepted"], 500.0)
        self.assertIsNone(values["zip_worker_ms_per_accepted"])
        # An explicit null is a missing observation, not a subtraction error.
        values = cpu_metrics([{"meta": dict(meta, after=dict(meta["after"], cpu_stat={"usage_usec": None})),
                               "rows": [receipt]}])
        self.assertIsNone(values["cpu_ms_per_accepted"])
        self.assertIsNone(values["cpu_split.unattributed_ms_per_accepted"])

    def test_pressure_events_separate_root_and_subgroups(self):
        root = {".:cpu.some": 10, ".:cpu.full": 5, "coordinator:memory.some": 1}
        def run(before, after):
            return {"meta": {"before": {"pressure_totals": before}, "after": {"pressure_totals": after}}}
        # A subgroup created inside the interval stalled only inside the interval.
        values = pressure_events([run(root, dict(root, **{".:cpu.some": 110, ".:cpu.full": 25,
                                                       "coordinator:memory.some": 2,
                                                       "attempts/job-1:cpu.some": 700}))])
        self.assertEqual(values["psi_events"], {"cpu.some": 100, "cpu.full": 20})
        self.assertEqual(values["psi_leaf_events"], {"memory.some": 1, "cpu.some": 700})
        # A subgroup that was there before and is gone afterwards leaves its stall unknown.
        values = pressure_events([run(dict(root, **{"attempts/warmup:cpu.some": 30}),
                                      dict(root, **{".:cpu.some": 110, ".:cpu.full": 25,
                                                    "coordinator:memory.some": 2}))])
        self.assertEqual(values["psi_events"], {"cpu.some": 100, "cpu.full": 20})
        self.assertIsNone(values["psi_leaf_events"])
        # An unobserved run hides both, and no pressure files is no observation.
        self.assertEqual(pressure_events([run(root, dict(root, **{".:cpu.some": 110})),
                                          run(None, None)]),
                         {"psi_events": None, "psi_leaf_events": None})
        self.assertEqual(pressure_events([run({}, {})]), {"psi_events": None, "psi_leaf_events": None})

    def test_tree_reads_visit_each_pid_and_pressure_file_once(self):
        with tempfile.TemporaryDirectory() as d:
            group = Path(d)
            (group / "cgroup.procs").write_text("1\n2\n")
            (group / "cpu.pressure").write_text("some avg10=0.00 total=5\n")
            (group / "coordinator").mkdir()
            (group / "coordinator" / "cgroup.procs").write_text("2 3\n")
            (group / "coordinator" / "cpu.pressure").write_text(
                "some avg10=0.00 avg60=0.00 avg300=0.00 total=12\nfull avg10=0.00 total=7\n")
            (group / "attempts" / "job-1").mkdir(parents=True)
            (group / "attempts" / "job-1" / "cpu.pressure").write_text("some avg10=1.00 total=40\n")
            (group / "attempts" / "job-1" / "memory.pressure").write_text("some avg10=0.00 total=3\n")
            self.assertEqual(tree_pids(group), {"1", "2", "3"})
            self.assertEqual(pressure_totals(group),
                             {".:cpu.some": 5, "coordinator:cpu.some": 12, "coordinator:cpu.full": 7,
                              "attempts/job-1:cpu.some": 40, "attempts/job-1:memory.some": 3})

    def test_non_dumpable_model_service_uses_comm_identity(self):
        with mock.patch("order_ab.os.readlink", side_effect=PermissionError("non-dumpable")), \
                mock.patch("order_ab.Path.read_text", return_value="aios-model-serv\n"):
            identity = process_identity("123")
        self.assertEqual(identity["exe"], "aios-model-service")
        self.assertEqual(identity["exe_source"], "comm")
        self.assertEqual(identity["comm"], "aios-model-serv")
        self.assertIn("PermissionError", identity["exe_error"])

    def test_optional_telemetry_failure_is_recorded_not_raised(self):
        def missing():
            raise FileNotFoundError("gone")
        def broken():
            raise http.client.BadStatusLine("x")
        def bug():
            raise TypeError("programming error")
        telemetry = Telemetry()
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "cgroup.procs").write_text("7\n")
            self.assertEqual(telemetry("ok", tree_pids, Path(d)), {"7"})
        self.assertEqual(telemetry.errors, {})
        self.assertIsNone(telemetry("file", missing))
        self.assertIsNone(telemetry("http", broken))
        with self.assertRaises(TypeError):
            telemetry("bug", bug)
        self.assertEqual(sorted(telemetry.errors), ["file", "http"])
        self.assertIn("FileNotFoundError", telemetry.errors["file"])

    def test_formal_matrix_launches_with_an_empty_daemon_environment(self):
        layout = dict(arms={"A": dict(binary="/a/aiosd", source="/a/src", disable=""),
                            "B": dict(binary="/b/aiosd", source="/b/src", disable="")})
        launched = []
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(order_matrix, "schedule", return_value=[(16, "measure", Path(d))]), \
                mock.patch.object(order_matrix, "launch", side_effect=lambda args: launched.append(args)), \
                mock.patch.object(order_matrix, "collect", return_value={"A": [], "B": []}):
            with contextlib.redirect_stdout(io.StringIO()):
                order_matrix.execute(Path(d), layout)
        self.assertEqual([args.out.name[2] for args in launched], list("ABBA"))
        for args in launched:
            self.assertEqual(vars(args)["daemon_env"], {})
            self.assertEqual(set(vars(args)), {"binary", "source", "width", "size", "disable",
                                               "out", "daemon_env"})
        self.assertEqual([str(args.binary) for args in launched], ["/a/aiosd"] + ["/b/aiosd"] * 2 + ["/a/aiosd"])
        with (tempfile.TemporaryDirectory() as tmp, mock.patch.object(order_ab.subprocess, "run") as run,
              contextlib.redirect_stdout(io.StringIO())):
            run.return_value.stdout = ""
            args = launched[0]
            args.out = Path(tmp) / "formal"
            order_ab.launch(args)
            cmd = run.call_args.args[0]
            for flag in ("--capacity", "--audit-budget", "--daemon-env", "--status-summary"):
                self.assertNotIn(flag, cmd)
            args.out = Path(tmp) / "capacity"
            args.audit_budget = args.capacity = True
            order_ab.launch(args)
            cmd = run.call_args.args[0]
            self.assertIn("--capacity", cmd)
            self.assertIn("--audit-budget", cmd)

    def test_summarize_merges_cpu_and_pressure_metrics(self):
        meta = {
            "duration_s": 1.0,
            "before": {"cpu_stat": {"usage_usec": 0},
                       "proc_cpu_ms": {"aiosd": 0.0, "model_service": 0.0},
                       "rusage_ms": {"driver_self": 0.0, "judge_children": 0.0},
                       "pressure_totals": {".:cpu.some": 0}},
            "after": {"cpu_stat": {"usage_usec": 1_000_000},
                      "proc_cpu_ms": {"aiosd": 100.0, "model_service": 50.0},
                      "rusage_ms": {"driver_self": 10.0, "judge_children": 20.0},
                      "pressure_totals": {".:cpu.some": 5},
                      "memory_peak_bytes": 1024, "pids_peak": 2},
            "post_stop": {"memory_events": {"oom_kill": 0}}, "leftovers": [],
        }
        row = {"verified": True, "on_time": True, "strict": True, "outcome": "on_time",
               "planned_ns": 0, "finished_ns": 2_000_000_000,
               "elapsed_ms": 1000.0, "strict_ms": 1000.0,
               "performance": {"verify_worker_cpu": "usage_usec 100000\n"},
               "artifact": {"zip_worker_receipt": {"usage": {"cpu.stat": "usage_usec 200000\n"}}}}
        result = summarize([{"meta": meta, "rows": [row], "provider": []}])
        self.assertEqual(result["cpu_ms_per_accepted"], 1000.0)
        self.assertEqual(result["judge_worker_ms_per_accepted"], 100.0)
        self.assertEqual(result["zip_worker_ms_per_accepted"], 200.0)
        self.assertEqual(result["cpu_split.unattributed_ms_per_accepted"], 520.0)
        self.assertEqual(result["psi_events"], {"cpu.some": 5})
        self.assertIsNone(result["psi_leaf_events"])

    def test_partial_attempt_never_replaces_completed_block(self):
        with tempfile.TemporaryDirectory() as d:
            block = Path(d)
            first = block / "attempt-001"
            first.mkdir()
            (first / "interrupted.txt").write_text("pending")
            self.assertIsNone(completed(block))
            second = block / "attempt-002"
            second.mkdir()
            (second / "data").write_text("record")
            write(second / "complete.json", hashes(second))
            self.assertEqual(completed(block), second)
            self.assertTrue((first / "interrupted.txt").is_file())
            (second / "data").write_text("changed")
            with self.assertRaises(ValueError):
                completed(block)


if __name__ == "__main__":
    unittest.main()
