"""Protocol invariants. No network or built binaries required."""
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
from order_ab import DEADLINE_NS, write
from order_matrix import completed, hashes, paths, schedule
from order_stats import percentile, status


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
