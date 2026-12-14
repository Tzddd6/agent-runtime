"""Exercise the compiled Rust example with local callbacks and no network services."""
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import unittest

if __package__:
    from .live_admission import FIELDS, MS, POLICIES, run_batch
else:
    from live_admission import FIELDS, MS, POLICIES, run_batch


DEFAULT = Path(__file__).resolve().parents[2] / "rust/target/release/examples/live_admission"
BIN = Path(os.environ.get("AIOS_LIVE_ADMISSION_BIN", DEFAULT))
CAP = (1000, 256, 4)


def job(key, **changes):
    data = dict(id=key, tenant="customer", calls=1, cpu=500, memory=128,
                arrival=0, duration=5, deadline=5000)
    return {**data, **changes}


class TestValidation(unittest.TestCase):
    def test_invalid_work_fails_before_launch(self):
        for limits, jobs in [
            ((0, 256, 1), []), ((2001, 256, 1), []), ((1000, 769, 1), []),
            ((1000, 256, 121), []), (CAP, [job("a"), job("a")]),
            (CAP, [job("a", calls=True)]), (CAP, [job("a", cpu=1001)]),
            (CAP, [job("a", calls=5)]), (CAP, [job("a", arrival=-1)]),
            (CAP, [job("a", tenant="\0long")]), (CAP, [job(str(i)) for i in range(33)]),
        ]:
            with self.subTest(limits=limits, n=len(jobs)), self.assertRaises(ValueError):
                run_batch(BIN, "fifo", limits, jobs, self.fail)


class TestRustLedger(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not BIN.is_file():
            raise FileNotFoundError("build --example live_admission or set AIOS_LIVE_ADMISSION_BIN")

    def test_private_socket_and_fixed_caps(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as folder, socket.socket(socket.AF_UNIX) as server:
            path = os.path.join(folder, "admit")
            server.bind(path)
            server.listen(2)
            pid = os.getpid()
            for policy, cap, mode, permissions, owner in [
                ("invalid", CAP, 0o700, 0o600, pid),
                ("fifo", (0, 1, 1), 0o700, 0o600, pid),
                ("fifo", (2001, 1, 1), 0o700, 0o600, pid),
                ("fifo", (1, 769, 1), 0o700, 0o600, pid),
                ("fifo", (1, 1, 121), 0o700, 0o600, pid),
                ("fifo", CAP, 0o750, 0o600, pid),
                ("fifo", CAP, 0o700, 0o660, pid),
                ("fifo", CAP, 0o700, 0o600, pid + 1),
            ]:
                os.chmod(folder, mode)
                os.chmod(path, permissions)
                with self.subTest(cap=cap, mode=mode, permissions=permissions, owner=owner):
                    result = subprocess.run([BIN, path, policy, json.dumps(cap), str(owner)],
                                            env={}, capture_output=True, timeout=3, check=False)
                    self.assertGreater(result.returncode, 0)

    def test_all_policies_at_maximum_capacity(self):
        limits = (2000, 768, 120)
        jobs = [job("full", cpu=2000, memory=768, calls=120)]
        for policy in POLICIES:
            with self.subTest(policy=policy):
                arm = run_batch(BIN, policy, limits, jobs, lambda j: {"verified": j == jobs[0]})
                self.assertNotEqual(arm["pid"], os.getpid())
                for event in arm["events"]:
                    self.assertEqual(event["reply"]["pid"], arm["pid"])
                    self.assertEqual(event["reply"]["policy"], policy)
                self.assertEqual(arm["events"][0]["free_after"], [0, 0, 0])
                self.assertEqual(arm["conservation"]["final_free"], [2000, 768, 0])
                self.assertEqual(arm["summary"]["on_time"], 1)

    def test_concurrency_and_failure_never_refund_calls(self):
        barrier = threading.Barrier(2)

        def execute(j):
            barrier.wait(timeout=3)
            if j["id"] == "a":
                raise ValueError("private callback details")
            return {"verified": j["id"] == "b", "artifact": sum(range(10))}

        arm = run_batch(BIN, "fifo", CAP, [job("a", calls=3), job("b"), job("c")], execute)
        self.assertEqual(arm["events"][0]["reply"]["take"], ["a", "b"])
        self.assertEqual(arm["results"]["a"]["reason"], "ValueError")
        self.assertNotIn("private callback details", json.dumps(arm))
        self.assertEqual(arm["results"]["b"]["result"]["artifact"], 45)
        self.assertEqual(arm["results"]["c"]["reason"], "budget")
        self.assertEqual(arm["summary"], dict(total=3, admitted=2, not_admitted=1, failed=1,
                                             late=0, on_time=1, verified=1,
                                             reserved_calls=4, remaining_calls=0))

    def test_arrival_partial_failure_and_settlement(self):
        jobs = [job("a", calls=3, cpu=1000, private="excluded"),
                job("b", arrival=60, tenant="other")]

        def execute(j):
            if j["id"] == "a":
                return {"verified": False, "status": 429}
            return {"verified": True}

        arm = run_batch(BIN, "joint2", CAP, jobs, execute)
        self.assertEqual(arm["results"]["a"]["result"]["status"], 429)
        self.assertGreaterEqual(arm["results"]["b"]["start_ns"], 60 * MS)
        self.assertNotIn("excluded", json.dumps(arm["events"]))
        for event in arm["events"]:
            req = event["request"]
            for j in req["ready"]:
                self.assertEqual(set(j), set(FIELDS))
                self.assertLessEqual(j["arrival"], req["now"])
            for key, report in req["reports"].items():
                self.assertEqual(report["end_ns"], arm["results"][key]["end_ns"])
                self.assertEqual(report["verified"], key == "b")
        last = arm["events"][-1]["reply"]
        self.assertEqual(last["free"], [1000, 256, 0])
        self.assertEqual(last["long_calls"], 3)
        self.assertEqual(last["plan"]["credit"], {"other": 1.0})
        self.assertEqual(sum(last["plan"]["samples"]), 1)

    def test_late_timeout_and_invalid_receipt(self):
        def slow(j):
            time.sleep(0.2)
            return {"verified": j["id"] == "slow"}

        jobs = [job("slow", deadline=120), job("future", arrival=500), job("expired", deadline=0)]
        arm = run_batch(BIN, "balanced", CAP, jobs, slow, timeout_s=0.1)
        self.assertEqual(arm["results"]["future"]["reason"], "timeout")
        self.assertEqual(arm["results"]["expired"]["reason"], "slack")
        self.assertEqual(arm["summary"]["late"], 1)
        self.assertEqual(arm["summary"]["on_time"], 0)
        self.assertEqual(arm["events"][-1]["reply"]["plan"]["credit"], {})
        arm = run_batch(BIN, "fifo", CAP, [job("malformed")], lambda _: {"verified": 1})
        self.assertEqual(arm["results"]["malformed"]["reason"], "invalid_result")
        self.assertEqual(arm["summary"]["remaining_calls"], 3)


if __name__ == "__main__":
    unittest.main()
