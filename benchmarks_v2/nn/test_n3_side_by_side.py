"""Synthetic unit tests for the N3 ABBA development-diagnostic driver."""

import asyncio
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
from types import SimpleNamespace
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import n3_side_by_side as side


def arguments(source, out, **overrides):
    values = {"source": source, "out": out, "aiosd": source / "aiosd",
              "cgroup_root": source / "cgroup", "label": "tk-test",
              "workers": 8, "count": 160, "route": "/api/status", "blocks": 1,
              "warmup_blocks": 0, "cooldown_s": 0, "round_timeout_s": 120.0}
    values.update(overrides)
    return SimpleNamespace(**values)


def make_source(root):
    source = root / "src"
    (source / "tools").mkdir(parents=True)
    (source / "benchmarks_v2" / "nn").mkdir(parents=True)
    (source / "cgroup").mkdir()
    (source / "tools" / "n3_web_stress.py").write_text("# synthetic old client\n")
    (source / "benchmarks_v2" / "nn" / "n3_parallel.py").write_text("# synthetic new client\n")
    (source / "aiosd").write_bytes(b"synthetic aiosd")
    return source


def target_identity(protocol, pid=500, port=12345):
    return {"target": "aiosd", "pid": pid, "port": port,
            "executable_sha256": protocol["aiosd"]["sha256"]}


def synthetic_report(client, p95=4.0, **overrides):
    batch = {"sample_count": 160, "http_200": 160, "timeout_count": 0,
             "error_count": 0, "peak_http_attempts": 160,
             "latency_http_200_ms": {"p50": p95 - 1, "p95": p95, "p99": p95 + 1},
             "total_ms": p95}
    report = {"read_batches": [batch], "target_identity": {"target": "aiosd", "pid": 500,
                                                           "port": 12345,
                                                           "executable_sha256": "set-by-record"}}
    if client == "old":
        # Real old reports contain acceptance gates, but no all_requests_http_200 field.
        report.update({"gates": {"read_160_all_200": True}, "passed": True,
                       "read_p95_limit_ms": 5.0})
    else:
        batch.update({"all_requests_http_200": True,
                      "concurrency_proof": {"connected_before_release": 160},
                      "worker_pids": list(range(100, 108)),
                      "client_cpu_ms": {"workers": 20.0, "parent": 2.0}})
        report.update({**side.diagnostic_labels(), "clock_selftest": {"pass": True},
                       "synthetic_marker_scanned_objects": {"responses": 164},
                       "synthetic_marker_leaks": {"responses": 0}})
    for key, value in overrides.items():
        if key in batch:
            batch[key] = value
        else:
            report[key] = value
    return report


def synthetic_record(command, out, client, protocol, p95=4.0, pid=500, **report_overrides):
    out.mkdir(parents=True, exist_ok=True)
    report = synthetic_report(client, p95, **report_overrides)
    report["target_identity"] = target_identity(protocol, pid)
    client_out = out / "client"
    client_out.mkdir(exist_ok=True)
    native = client_out / side.CLIENT_REPORT_NAMES[client]
    side.write_json(native, report)
    path = side.package_client_report(out, client, report)
    parsed, source_raw, source_hash = side.read_evidence_report(path, client)
    record = {**side.diagnostic_labels(), "client": client, "command": command, "output_dir": str(out),
              "exit_code": 0, "timed_out": False, "report_path": str(path),
              "report_sha256": side.sha256(path), "report_error": None,
              "run_error": parsed.get("run_error"), "raw_artifact_path": None,
              "raw_client_report": {"filename": side.CLIENT_REPORT_NAMES[client],
                                    "sha256": source_hash, "bytes": len(source_raw),
                                    "encoding": "base64" if client == "old" else "identity",
                                    "contains_legacy_gate_fields": client == "old",
                                    "gate_applied": False, "scored": False},
              "evidence_role": ("old-client-raw-report" if client == "old"
                                else "new-client-diagnostic-report"),
              "first_batch": side.extract_first_batch(parsed, client),
              "target_identity": parsed.get("target_identity")}
    record["valid"], record["invalid_reasons"] = side.validity_reasons(record, protocol)
    return record


def fake_runner(p95s=None, invalid_clients=()):
    p95s = p95s or {}
    calls = []
    next_pid = 500

    def run(command, out, client, protocol):
        nonlocal next_pid
        calls.append((client, command, out, protocol))
        overrides = {"http_200": 159} if client in invalid_clients else {}
        record = synthetic_record(command, out, client, protocol, p95s.get(client, 4.0),
                                  pid=next_pid, **overrides)
        next_pid += 1
        return record

    return run, calls


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.source = make_source(self.root)
        self.out = self.root / "diagnostic" / "run"
        self.args = arguments(self.source, self.out)

    def tearDown(self):
        self.temporary.cleanup()

    def test_round_commands_use_fresh_client_subdir_and_preserve_old_imports(self):
        protocol = side.build_protocol(self.args)
        old = side.round_command(protocol, "old", self.out / "round")
        new = side.round_command(protocol, "new", self.out / "round")
        self.assertNotIn("-I", old)
        self.assertIn("-I", new)
        for command in (old, new):
            self.assertEqual(Path(command[command.index("--out") + 1]),
                             self.out / "round" / "client")

    def test_protocol_is_written_before_first_round_and_has_required_identity(self):
        observed = []

        def runner(command, out, client, protocol):
            observed.append(side.load_json(self.out / "protocol.json"))
            return synthetic_record(command, out, client, protocol, pid=500 + len(observed))

        self.assertEqual(side.run_command(self.args, runner=runner, sleep=lambda _: None), 0)
        self.assertEqual(len(observed), 4)
        protocol = observed[0]
        self.assertEqual(protocol["kind"], "development-diagnostic")
        self.assertFalse(protocol["gate_applied"])
        self.assertFalse(protocol["scored"])
        self.assertEqual(protocol["workers"], 8)
        self.assertEqual(protocol["count"], 160)
        self.assertEqual(protocol["blocks"], 1)
        self.assertEqual(protocol["warmup_blocks"], 0)
        self.assertEqual(protocol["sequence"], side.abba_sequence(1, 0))
        self.assertEqual([item["client"] for item in protocol["sequence"]],
                         ["old", "new", "new", "old"])
        self.assertEqual(protocol["clients"]["old"]["sha256"],
                         side.sha256(self.source / "tools" / "n3_web_stress.py"))
        self.assertEqual(protocol["clients"]["new"]["sha256"],
                         side.sha256(self.source / "benchmarks_v2" / "nn" / "n3_parallel.py"))
        self.assertEqual(protocol["aiosd"]["sha256"], side.sha256(self.source / "aiosd"))
        self.assertTrue(protocol["host"])
        self.assertTrue(protocol["kernel"])
        self.assertEqual(protocol["host_detail"]["system"], "Linux")
        self.assertIn("comparison_warning", protocol)
        self.assertIn("asymmetry_warning", protocol)

    def test_default_blocks_give_twelve_measured_rounds_per_client(self):
        args = arguments(self.source, self.out, blocks=side.DEFAULT_BLOCKS, warmup_blocks=0)
        runner, _ = fake_runner()
        with contextlib.redirect_stdout(io.StringIO()):
            side.run_command(args, runner=runner, sleep=lambda _: None)
        protocol = side.load_json(self.out / "protocol.json")
        summary = side.load_json(self.out / "summary.json")
        self.assertEqual(side.DEFAULT_BLOCKS, 6)
        self.assertEqual(protocol["measured_rounds"], 24)
        self.assertEqual(protocol["measured_rounds_per_client"], 12)
        self.assertEqual(summary["summaries"]["old"]["N"], 12)
        self.assertEqual(summary["summaries"]["new"]["N"], 12)

    def test_old_raw_report_is_wrapped_and_never_left_with_acceptance_filename(self):
        runner, _ = fake_runner()
        with contextlib.redirect_stdout(io.StringIO()):
            side.run_command(self.args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        old_record = run["rounds"][0]
        old_dir = Path(old_record["output_dir"])
        self.assertFalse((old_dir / "n3_web_stress.json").exists())
        wrapper = side.load_json(old_record["report_path"])
        self.assertEqual(wrapper["kind"], "development-diagnostic")
        self.assertFalse(wrapper["gate_applied"])
        self.assertFalse(wrapper["scored"])
        self.assertEqual(wrapper["evidence_role"], "old-client-raw-report")
        self.assertTrue(wrapper["contains_legacy_gate_fields"])
        self.assertTrue(wrapper["legacy_gate_fields_ignored"])
        self.assertEqual(old_record["evidence_role"], "old-client-raw-report")
        self.assertFalse(old_record["raw_client_report"]["gate_applied"])
        summary = side.load_json(self.out / "summary.json")
        self.assertIn("not applied or scored", summary["evidence_roles"]["old"])
        self.assertFalse(summary["old_raw_evidence_policy"]["gate_applied"])

    def test_duplicate_target_pid_is_rejected(self):
        runner, _ = fake_runner()
        side.run_command(self.args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        duplicate_pid = run["rounds"][0]["target_identity"]["pid"]
        report_path = Path(run["rounds"][1]["report_path"])
        report = side.load_json(report_path)
        report["target_identity"]["pid"] = duplicate_pid
        side.write_json(report_path, report)
        run["rounds"][1]["target_identity"]["pid"] = duplicate_pid
        run["rounds"][1]["report_sha256"] = side.sha256(report_path)
        run["rounds"][1]["raw_client_report"]["sha256"] = side.sha256(report_path)
        run["rounds"][1]["raw_client_report"]["bytes"] = report_path.stat().st_size
        side.write_json(self.out / "run.json", run)
        with self.assertRaisesRegex(ValueError, "reused aiosd PID"):
            side.verify_evidence(self.out)

    def test_missing_report_rejects_injected_first_batch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            with mock.patch.object(side, "_run_process", return_value=(7, False)):
                with contextlib.redirect_stdout(io.StringIO()):
                    side.run_command(arguments(source, out), sleep=lambda _: None)
            run = side.load_json(out / "run.json")
            run["rounds"][0]["first_batch"] = {"all_200_observed": True}
            side.write_json(out / "run.json", run)
            with self.assertRaisesRegex(ValueError, "injected derived fields"):
                side.verify_evidence(out)

    def test_timeout_round_is_retained_and_process_group_is_killed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            args = arguments(source, out, round_timeout_s=1.0)
            with mock.patch.object(side, "_run_process", return_value=(None, True)):
                with contextlib.redirect_stdout(io.StringIO()):
                    side.run_command(args, sleep=lambda _: None)
            run = side.load_json(out / "run.json")
            summary = side.load_json(out / "summary.json")
            self.assertEqual(len(run["rounds"]), 4)
            self.assertTrue(all(record["timed_out"] for record in run["rounds"]))
            self.assertTrue(all(record["report_error"] == "round_timeout" for record in run["rounds"]))
            self.assertEqual(summary["summaries"]["old"]["I"], 2)
            self.assertEqual(summary["summaries"]["new"]["I"], 2)

    def test_warmup_is_abba_and_excluded_from_measured_denominator(self):
        args = arguments(self.source, self.out, blocks=2, warmup_blocks=1)
        runner, calls = fake_runner()
        side.run_command(args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        self.assertEqual([item["client"] for item in run["rounds"][:4]],
                         ["old", "new", "new", "old"])
        # Block parity continues across warmup and measured phases.
        self.assertEqual([item["client"] for item in run["rounds"][4:8]],
                         ["old", "new", "new", "old"])
        self.assertEqual([item["client"] for item in run["rounds"][8:]],
                         ["new", "old", "old", "new"])
        self.assertEqual(len(calls), 12)
        summary = side.load_json(self.out / "summary.json")
        self.assertEqual(summary["warmup_rounds_excluded"], 4)
        self.assertEqual(summary["summaries"]["old"]["N"], 4)
        self.assertEqual(summary["summaries"]["new"]["N"], 4)

    def test_protocol_actual_round_mismatch_is_rejected(self):
        runner, _ = fake_runner()
        side.run_command(self.args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        run["rounds"][1]["client"] = "old"
        side.write_json(self.out / "run.json", run)
        with self.assertRaisesRegex(ValueError, "protocol/actual round mismatch"):
            side.summarize_command(arguments(self.source, self.out))

    def test_protocol_command_mismatch_is_rejected(self):
        runner, _ = fake_runner()
        side.run_command(self.args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        run["rounds"][0]["command"][-1] = "/wrong"
        side.write_json(self.out / "run.json", run)
        with self.assertRaisesRegex(ValueError, "command mismatch"):
            side.verify_evidence(self.out)

    def test_report_hash_mismatch_is_rejected(self):
        runner, _ = fake_runner()
        side.run_command(self.args, runner=runner, sleep=lambda _: None)
        run = side.load_json(self.out / "run.json")
        Path(run["rounds"][0]["report_path"]).write_text("{}\n")
        with self.assertRaisesRegex(ValueError, "report hash mismatch"):
            side.verify_evidence(self.out)

    def test_tampered_metric_or_valid_flag_is_rejected(self):
        for field in ("metric", "valid"):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                source = make_source(root)
                out = root / "run"
                runner, _ = fake_runner()
                side.run_command(arguments(source, out), runner=runner, sleep=lambda _: None)
                run = side.load_json(out / "run.json")
                if field == "metric":
                    run["rounds"][0]["first_batch"]["latency_http_200_ms"]["p95"] = 0.001
                else:
                    run["rounds"][0]["valid"] = False
                    run["rounds"][0]["invalid_reasons"] = ["tampered"]
                side.write_json(out / "run.json", run)
                with self.assertRaisesRegex(ValueError, "mismatch"):
                    side.verify_evidence(out)

    def test_output_labels_are_propagated(self):
        args = arguments(self.source, self.out, label="tk-measure1")
        runner, _ = fake_runner()
        with contextlib.redirect_stdout(io.StringIO()):
            side.run_command(args, runner=runner, sleep=lambda _: None)
        protocol = side.load_json(self.out / "protocol.json")
        summary = side.load_json(self.out / "summary.json")
        run = side.load_json(self.out / "run.json")
        self.assertEqual(protocol["label"], "tk-measure1")
        self.assertEqual(summary["label"], "tk-measure1")
        self.assertEqual(run["label"], "tk-measure1")
        self.assertIn("round-000-measured-block-00-0-old", run["rounds"][0]["output_dir"])

    def test_invalid_configuration_is_rejected_before_output_creation(self):
        for overrides in ({"count": 1000}, {"workers": 0}, {"workers": 65}, {"blocks": 0},
                          {"blocks": 51}, {"warmup_blocks": -1}, {"warmup_blocks": 11},
                          {"cooldown_s": -1}, {"cooldown_s": float("nan")},
                          {"cooldown_s": float("inf")}, {"cooldown_s": 61},
                          {"round_timeout_s": float("nan")}, {"round_timeout_s": 0.5},
                          {"round_timeout_s": 601}, {"label": "../bad"}):
            with self.subTest(overrides=overrides):
                args = arguments(self.source, self.out, **overrides)
                with self.assertRaises(ValueError):
                    side.build_protocol(args)
        self.assertFalse(self.out.exists())


class ValidityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.source = make_source(self.root)
        self.protocol = side.build_protocol(arguments(self.source, self.root / "unused"))

    def tearDown(self):
        self.temporary.cleanup()

    def record(self, client, **overrides):
        report = synthetic_report(client, **overrides)
        return {"client": client, "exit_code": 0, "report_error": None,
                "run_error": report.get("run_error"),
                "first_batch": side.extract_first_batch(report, client),
                "target_identity": target_identity(self.protocol)}

    def test_new_valid_round_predicate_true_and_false(self):
        good = self.record("new")
        self.assertTrue(side.valid_new_round(good))
        mutations = [
            {"http_200": 159}, {"timeout_count": 1}, {"error_count": 1},
            {"sample_count": 159}, {"peak_http_attempts": 159},
            {"concurrency_proof": {"connected_before_release": 159}},
            {"synthetic_marker_scanned_objects": {"responses": 159}},
            {"synthetic_marker_scanned_objects": {"responses": 160}},
            {"synthetic_marker_leaks": {"responses": 1}},
            {"clock_selftest": {"pass": False}}, {"worker_pids": [1, 2, 3]},
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.assertFalse(side.valid_new_round(self.record("new", **mutation)))
        bad = self.record("new")
        bad["exit_code"] = 1
        self.assertFalse(side.valid_new_round(bad))
        bad = self.record("new", run_error="RuntimeError")
        self.assertFalse(side.valid_new_round(bad))

    def test_old_valid_round_predicate_ignores_later_checks_and_nonzero_gate_exit(self):
        good = self.record("old")
        good["exit_code"] = 1
        self.assertTrue(side.valid_old_round(good))
        for mutation in ({"sample_count": 159}, {"http_200": 159},
                         {"timeout_count": 1}, {"error_count": 1}):
            with self.subTest(mutation=mutation):
                self.assertFalse(side.valid_old_round(self.record("old", **mutation)))
        self.assertFalse(side.valid_old_round(self.record("old", run_error="RuntimeError")))

    def test_all_workers_must_be_distinct_positive_pids(self):
        report = synthetic_report("new", worker_pids=[1, 1, 3, 4, 5, 6, 7, 8])
        record = {"client": "new", "exit_code": 0, "report_error": None, "run_error": None,
                  "first_batch": side.extract_first_batch(report, "new"),
                  "target_identity": target_identity(self.protocol)}
        self.assertFalse(side.valid_new_round(record, protocol=self.protocol))

    def test_malformed_pid_elements_fail_closed_without_type_error(self):
        for pids in ([{}] * 8, [[]] * 8, [None] * 8, [True] * 8, [0] * 8):
            with self.subTest(pids=pids):
                report = synthetic_report("new", worker_pids=pids)
                record = {"client": "new", "exit_code": 0, "report_error": None, "run_error": None,
                          "first_batch": side.extract_first_batch(report, "new"),
                          "target_identity": target_identity(self.protocol)}
                valid, reasons = side.validity_reasons(record, self.protocol)
                self.assertFalse(valid)
                self.assertIn("worker_receipts_malformed_incomplete_or_duplicated", reasons)

    def test_real_old_client_batch_schema_is_valid(self):
        root = HERE.parents[1]
        sys.path.insert(0, str(root / "tools"))
        import n3_web_stress as legacy

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            batch = asyncio.run(legacy.synchronized_requests(
                f"http://127.0.0.1:{server.server_port}", "/api/status", 2,
                legacy.MarkerScan("not-present")))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
        self.assertNotIn("all_requests_http_200", batch)
        self.assertEqual((batch["sample_count"], batch["http_200"],
                          batch["timeout_count"], batch["error_count"]), (2, 2, 0, 0))
        record = {"client": "old", "exit_code": 1, "report_error": None, "run_error": None,
                  "first_batch": side.extract_first_batch({"read_batches": [batch]}, "old"),
                  "target_identity": target_identity(self.protocol)}
        self.assertTrue(side.valid_old_round(record, count=2, protocol=self.protocol))


class SummaryTests(unittest.TestCase):
    @staticmethod
    def summary(n, v, median):
        return {"N": n, "V": v, "I": n - v, "median_per_round_l1_p95_ms": median}

    def test_four_tier_boundaries(self):
        cases = [
            (0, 0, None, "insufficient-evidence"),
            (7, 7, 5.0, "stable-pass"),
            (7, 7, 5.0001, "insufficient-evidence"),
            (12, 12, 5.0, "stable-pass"),
            (12, 12, 6.0, "fail"),
            (12, 10, 5.0, "pass-with-variance"),
            (12, 10, 5.0001, "fail"),
            (12, 9, 4.0, "insufficient-evidence"),
            (28, 10, 4.0, "pass-with-variance"),
            (28, 9, 4.0, "insufficient-evidence"),
        ]
        for n, v, median, expected in cases:
            with self.subTest(N=n, V=v, median=median):
                conclusion = side.classify_new_client(self.summary(n, v, median))
                self.assertEqual(conclusion["tier"], expected)
                self.assertFalse(conclusion["gate_applied"])
                self.assertFalse(conclusion["scored"])

    def test_bootstrap_ci_degenerates_to_point_for_constant_input(self):
        self.assertEqual(side.bootstrap_ci([3.25] * 12),
                         {"median": [3.25, 3.25], "mean": [3.25, 3.25]})
        self.assertEqual(side.bootstrap_ci([]), {"median": None, "mean": None})

    def test_bootstrap_ci_is_ordered_and_reproducible_for_nonconstant_input(self):
        first = side.bootstrap_ci([1.0, 2.0, 4.0, 8.0], samples=500)
        self.assertEqual(first, side.bootstrap_ci([1.0, 2.0, 4.0, 8.0], samples=500))
        for key in ("median", "mean"):
            low, high = first[key]
            self.assertLessEqual(low, high)
            self.assertGreaterEqual(low, 1.0)
            self.assertLessEqual(high, 8.0)

    def test_old_and_new_summaries_remain_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            args = arguments(source, out)
            runner, _ = fake_runner(p95s={"old": 9.0, "new": 4.0})
            with contextlib.redirect_stdout(io.StringIO()):
                side.run_command(args, runner=runner, sleep=lambda _: None)
            summary = side.load_json(out / "summary.json")
        self.assertEqual(summary["summaries"]["old"]["N"], 2)
        self.assertEqual(summary["summaries"]["new"]["N"], 2)
        self.assertEqual(summary["summaries"]["old"]["median_per_round_l1_p95_ms"], 9.0)
        self.assertEqual(summary["summaries"]["new"]["median_per_round_l1_p95_ms"], 4.0)
        self.assertEqual(summary["summaries"]["old"]["per_round_l1_p95"]["p95"], 9.0)
        self.assertEqual(summary["summaries"]["new"]["per_round_l1_p95"]["p95"], 4.0)
        self.assertEqual(summary["summaries"]["old"]["all_200_rate"], 1.0)
        self.assertEqual(summary["summaries"]["new"]["all_200_rate"], 1.0)
        self.assertIsNone(summary["summaries"]["old"]["median_client_cpu_ms"])
        self.assertEqual(summary["summaries"]["new"]["median_client_cpu_ms"], 22.0)
        self.assertNotIn("speedup", json.dumps(summary).lower())
        self.assertNotIn("system_gain", json.dumps(summary).lower())
        self.assertIn("不是被测系统加速", summary["comparison_warning"])
        self.assertIn("1000-read", summary["asymmetry_warning"])

    def test_failed_round_is_retained_in_raw_evidence_and_denominator(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            protocol = side.build_protocol(arguments(source, out))
            command = ["synthetic-client"]
            def failed_process(_command, round_out, _timeout):
                (round_out / "client.stdout.log").write_bytes(b"")
                (round_out / "client.stderr.log").write_bytes(b"")
                return 7, False

            with mock.patch.object(side, "_run_process", side_effect=failed_process):
                record = side.execute_round(command, out / "failed-round", "new", protocol)
            self.assertEqual(record["exit_code"], 7)
            self.assertFalse(record["valid"])
            self.assertEqual(record["report_error"], "missing_report")
            self.assertIsNone(record["first_batch"])
            self.assertEqual(record["output_dir"], str(out / "failed-round"))
            self.assertTrue((out / "failed-round" / "client.stderr.log").is_file())
            summary = side.summarize_client([record])
            self.assertEqual((summary["N"], summary["V"], summary["I"]), (1, 0, 1))
            self.assertEqual(summary["all_200_rate"], 0.0)
            self.assertIsNone(summary["median_per_round_l1_p95_ms"])

    def test_malformed_raw_report_is_retained_without_acceptance_filename(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"

            def malformed_process(command, round_out, _timeout):
                name = ("n3_web_stress.json" if any("n3_web_stress.py" in str(part) for part in command)
                        else "n3_parallel_stress.json")
                client_out = round_out / "client"
                client_out.mkdir()
                (client_out / name).write_bytes(b"not-json")
                return 0, False

            with mock.patch.object(side, "_run_process", side_effect=malformed_process):
                with contextlib.redirect_stdout(io.StringIO()):
                    side.run_command(arguments(source, out), sleep=lambda _: None)
            run = side.load_json(out / "run.json")
            self.assertEqual(len(run["rounds"]), 4)
            for record in run["rounds"]:
                self.assertFalse(record["valid"])
                self.assertIsNone(record["first_batch"])
                self.assertTrue(Path(record["raw_artifact_path"]).is_file())
                self.assertFalse((Path(record["output_dir"]) / "n3_web_stress.json").exists())

    def test_malformed_pid_report_is_written_as_invalid_round(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            protocol = side.build_protocol(arguments(source, out))

            def fake_process(_command, round_out, _timeout):
                report = synthetic_report("new", worker_pids=[{}] * 8)
                report["target_identity"] = target_identity(protocol)
                client_out = round_out / "client"
                client_out.mkdir()
                side.write_json(client_out / side.CLIENT_REPORT_NAMES["new"], report)
                return 0, False

            with mock.patch.object(side, "_run_process", side_effect=fake_process):
                record = side.execute_round(["synthetic"], out / "round", "new", protocol)
            self.assertFalse(record["valid"])
            self.assertIn("worker_receipts_malformed_incomplete_or_duplicated", record["invalid_reasons"])
            self.assertTrue(Path(record["report_path"]).is_file())
            self.assertEqual(record["first_batch"]["workers_reported"], 8)

    def test_process_group_timeout_kills_group(self):
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            proc = mock.Mock(pid=4321)
            proc.wait.side_effect = [subprocess.TimeoutExpired("synthetic", 0.01), 0]
            with mock.patch.object(side.subprocess, "Popen", return_value=proc) as popen, \
                    mock.patch.object(side.os, "killpg") as killpg:
                result = side._run_process(["synthetic"], out, 0.01)
            self.assertEqual(result, (None, True))
            self.assertTrue(popen.call_args.kwargs["start_new_session"])
            killpg.assert_called_once_with(4321, side.signal.SIGKILL)
            self.assertEqual(proc.wait.call_count, 2)

    def test_failed_round_is_kept_when_orchestrating(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = make_source(root)
            out = root / "run"
            runner, _ = fake_runner(invalid_clients=("new",))
            with contextlib.redirect_stdout(io.StringIO()):
                side.run_command(arguments(source, out), runner=runner, sleep=lambda _: None)
            run = side.load_json(out / "run.json")
            summary = side.load_json(out / "summary.json")
            self.assertEqual(len(run["rounds"]), 4)
            self.assertEqual(sum(record["valid"] for record in run["rounds"]), 2)
            self.assertEqual(summary["summaries"]["new"]["N"], 2)
            self.assertEqual(summary["summaries"]["new"]["I"], 2)
            self.assertEqual(len(summary["invalid_rounds"]), 2)


CGROUP_WRAPPER = r'''
set -euo pipefail
unit=${N3_UNIT_CGROUP:-"/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)"}
bench=$1; src=$2; label=$3; aiosd=$4; out=$5; workers=$6; blocks=$7
coordinator="$unit/n3-coordinator"
leaf="$unit/n3-aiosd"
original=$(cat "$unit/cgroup.subtree_control")
cleanup() {
    status=$?
    cleanup_status=0
    trap - EXIT
    printf '%s\n' "$$" > "$unit/cgroup.procs" 2>/dev/null || true
    printf '%s\n' "$original" > "$unit/cgroup.subtree_control" 2>/dev/null || true
    if [ -d "$leaf" ]; then
        if [ -f "$leaf/cgroup.kill" ]; then printf '1\n' > "$leaf/cgroup.kill" 2>/dev/null || true; fi
        for _ in {1..100}; do
            if find "$leaf" -depth -type d -exec rmdir {} + 2>/dev/null; then break; fi
            sleep 0.05
        done
        if [ -d "$leaf" ]; then cleanup_status=1; fi
    fi
    if ! rmdir "$coordinator" 2>/dev/null; then cleanup_status=1; fi
    if [ "$status" -ne 0 ]; then exit "$status"; fi
    exit "$cleanup_status"
}
trap cleanup EXIT
for controller in cpu memory pids; do
    case " $(cat "$unit/cgroup.controllers") " in
        *" $controller "*) ;;
        *) echo "DELEGATION_FAILED available $controller" >&2; exit 92 ;;
    esac
done
mkdir "$coordinator" "$leaf"
printf '%s\n' "$$" > "$coordinator/cgroup.procs"
printf '+cpu +memory +pids\n' > "$unit/cgroup.subtree_control"
printf '+cpu +memory +pids\n' > "$leaf/cgroup.subtree_control"
for controller in cpu memory pids; do
    controls=$(tr '+' ' ' < "$leaf/cgroup.subtree_control")
    case " $controls " in
        *" $controller "*) ;;
        *) echo "DELEGATION_FAILED $controller" >&2; exit 92 ;;
    esac
done
test -f "$leaf/cgroup.kill"
test -z "$(find "$leaf" -mindepth 1 -maxdepth 1 -type d -print -quit)"
"$bench" -I -B "$src/benchmarks_v2/nn/n3_side_by_side.py" run \
    --label "$label" --source "$src" --aiosd "$aiosd" \
    --cgroup-root "$leaf" --out "$out" --count 160 \
    --workers "$workers" --blocks "$blocks" --warmup-blocks 1 \
    --cooldown-s 2 --round-timeout-s 120 --route /api/status
test -z "$(find "$leaf" -mindepth 1 -maxdepth 1 -type d -print -quit)"
'''


class CgroupSnippetTests(unittest.TestCase):
    def test_dedicated_aiosd_child_controllers_and_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            unit = root / "unit.service"
            unit.mkdir()
            (unit / "cgroup.procs").write_text("1\n")
            (unit / "cgroup.subtree_control").write_text("cpu memory\n")
            (unit / "cgroup.controllers").write_text("cpu memory pids\n")
            record = root / "args"
            bench = root / "fake-bench"
            bench.write_text(
                "#!/bin/bash\nset -euo pipefail\n"
                "printf '%s\\n' \"$@\" > \"$N3_TEST_RECORD.args\"\n"
                "cat \"$N3_TEST_UNIT/cgroup.subtree_control\" > \"$N3_TEST_RECORD.root\"\n"
                "cat \"$N3_TEST_UNIT/n3-aiosd/cgroup.subtree_control\" > \"$N3_TEST_RECORD.leaf\"\n"
                "test -f \"$N3_TEST_UNIT/n3-aiosd/cgroup.kill\"\n")
            bench.chmod(0o755)
            fake_bin = root / "bin"
            fake_bin.mkdir()
            fake_rmdir = fake_bin / "rmdir"
            fake_rmdir.write_text(
                "#!/bin/bash\nset -euo pipefail\n"
                "for p in \"$@\"; do if [ -d \"$p\" ]; then "
                "find \"$p\" -maxdepth 1 -type f -delete; fi; done\n"
                "exec /bin/rmdir \"$@\"\n")
            fake_rmdir.chmod(0o755)
            env = {"PATH": f"{fake_bin}:/usr/bin:/bin", "N3_TEST_RECORD": str(record),
                   "N3_TEST_UNIT": str(unit), "N3_UNIT_CGROUP": str(unit)}
            simulated_cgroupfs = (
                'mkdir() { command mkdir "$@"; : > "$unit/n3-aiosd/cgroup.kill"; }\n'
                + CGROUP_WRAPPER)
            completed = subprocess.run(
                ["bash", "-c", simulated_cgroupfs, "_", str(bench), str(root / "src"),
                 "tk-test", str(root / "aiosd"), str(root / "diagnostic" / "run"), "8", "6"],
                env=env, capture_output=True, text=True, timeout=10)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            args = record.with_suffix(".args").read_text().splitlines()
            root_index = args.index("--cgroup-root")
            self.assertEqual(Path(args[root_index + 1]), unit / "n3-aiosd")
            self.assertNotEqual(Path(args[root_index + 1]), unit)
            self.assertEqual(set(record.with_suffix(".leaf").read_text().split()),
                             {"+cpu", "+memory", "+pids"})
            self.assertEqual((unit / "cgroup.subtree_control").read_text(), "cpu memory\n")
            self.assertFalse((unit / "n3-aiosd").exists())
            self.assertFalse((unit / "n3-coordinator").exists())


if __name__ == "__main__":
    unittest.main()
