"""Protocol invariants. No network or built binaries required."""
import ast
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from order_judge import FILES, RESPONSE, SUMS, TREE, TRUSTED, judge, sha, unpack
from order_ab import DEADLINE_NS, parse_daemon_env, write
from order_matrix import completed, hashes, paths, schedule
from order_stats import cpu_metrics, percentile, status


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
        for invalid in ("PATH=/tmp", "AIOS_NN_DISABLE=", "AIOS_NN_DISABLE=B7 B1", "AIOS_NN_DISABLE"):
            with self.subTest(invalid=invalid), self.assertRaises(Exception):
                parse_daemon_env([invalid])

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
