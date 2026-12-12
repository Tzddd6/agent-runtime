"""Exercise the Linux publication observer with real persist and overwrite events."""
import os
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from order_judge import sha
from order_stats import audit_publications, publication_summary
from publication_watch import PublicationWatch, publication_counts


def publish(directory, name, *, link=False):
    staged = directory / ".staged"
    staged.write_bytes(name.encode())
    target = directory / f"{name}_delivery.zip"
    if link:
        os.link(staged, target)
        staged.unlink()
    else:
        staged.replace(target)
    return dict(job_id=name, status="succeeded", zip_sha256=sha(name.encode()),
                request={"request_id": name}, wal_recovery={"zip_publish_count": 1})


class Publication(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.watch = self.enterContext(PublicationWatch(self.path))
        self.warm = publish(self.path, "setup", link=True)
        self.row = publish(self.path, "order")
        self.before = self.watch.snapshot()

    def run_audit(self, receipt, *rows):
        return dict(rows=rows, publication=audit_publications(receipt, rows, self.warm))

    def test_same_ids_in_distinct_runs_are_not_duplicates(self):
        run = self.run_audit(self.before, self.row)
        summary = publication_summary([run, run])
        self.assertIs(summary["passed"], True)
        self.assertEqual(summary["observed_publications"], 2)
        self.assertEqual(summary["duplicate_events"], 0)

    def test_overwrite_same_bytes_after_restart(self):
        publish(self.path, "order")
        after = self.watch.snapshot()
        self.assertEqual(publication_counts(self.before)[0]["order"], 1)
        self.assertEqual(publication_counts(after)[0]["order"], 2)
        result = publication_summary([self.run_audit(after, self.row)])
        self.assertIs(result["passed"], False)
        self.assertEqual(result["duplicate_jobs"], 1)
        self.assertEqual(result["duplicate_events"], 1)

    def test_mutation_and_digest_mismatch(self):
        (self.path / "order_delivery.zip").write_bytes(b"corrupt")
        result = publication_summary([self.run_audit(self.watch.snapshot(), self.row)])
        self.assertIs(result["passed"], False)
        self.assertGreater(result["modifications_or_removals"], 0)
        self.assertEqual(result["mismatched_jobs"], 1)

    def test_missing_observer_or_overflow_inconclusive(self):
        run = self.run_audit(self.before, self.row)
        self.assertIsNone(publication_summary([run, {"rows": [self.row]}])["passed"])
        lost = self.run_audit(dict(self.before, watch_loss=[0x4000]), self.row)
        self.assertIsNone(publication_summary([lost])["passed"])

    def test_lost_download_and_wrong_receipt(self):
        for row in (dict(self.row, zip_sha256=None),
                    dict(self.row, wal_recovery={"zip_publish_count": 0, "zip_publication": "reused"})):
            run = self.run_audit(self.before, row)
            self.assertIs(publication_summary([run])["passed"], False)

    def test_one_order_cannot_map_to_two_jobs(self):
        other = publish(self.path, "other")
        other["request"] = self.row["request"]
        run = self.run_audit(self.watch.snapshot(), self.row, other)
        result = publication_summary([run])
        self.assertIs(result["passed"], False)
        self.assertEqual(result["duplicate_events"], 1)


if __name__ == "__main__":
    unittest.main()
