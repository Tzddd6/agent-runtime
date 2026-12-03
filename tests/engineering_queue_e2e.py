"""Exercise durable admission, duplicate requests, overload and restart via HTTP."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, closing
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import urlopen

from runtime_support import BIN, rpc, verify_download

PAYLOAD = {"preset": "engineering", "project": "order_service", "deterministic_stub": True,
           "deadline_ms": 60_000}


@contextmanager
def serve(state):
    env = {**os.environ, "AIOS_ENGINEERING_SLOTS": "1", "AIOS_ENGINEERING_QUEUE_LIMIT": "1"}
    with subprocess.Popen([BIN, "serve", "0", "--state", state], stderr=subprocess.PIPE,
                          text=True, env=env) as process:
        try:
            line = process.stderr.readline()
            address = re.search(r"http://127\.0\.0\.1:\d+", line)
            assert address, line
            yield process, address.group()
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=30)


def submit(address, key, payload=PAYLOAD):
    return rpc(address, "/api/jobs", payload, {"Idempotency-Key": key})["id"]


def expect_error(code, operation):
    try:
        operation()
    except HTTPError as error:
        assert error.code == code, (error.code, error.read())
    else:
        raise AssertionError(f"expected HTTP {code}")


def detail(address, job):
    return rpc(address, f"/api/jobs/{job}")


def verify(address, job):
    result = detail(address, job)
    assert result["status"] == "succeeded" and result["deadline_met"], result
    states = [e["state"] for e in result["events"] if e.get("kind") == "job"]
    assert states == ["queued", "running", "succeeded"], states
    with urlopen(address + result["download_url"], timeout=10) as response:
        archive = response.read()
    assert hashlib.sha256(archive).hexdigest() == result["artifact"]["zip_sha256"]
    evidence = verify_download(archive, result["source_sha256"], multi_file=True)
    # SQLite JSON Merge Patch omits optional null fields in the public job record.
    assert {field: value for field, value in evidence.items() if value is not None} == result["execution_evidence"]


def main():
    with tempfile.TemporaryDirectory() as folder:
        state = Path(folder)
        with serve(state) as (process, address):
            # A real lock on the verification checkpoint DB holds the first job
            # without blocking admission to the separate jobs DB.
            with closing(sqlite3.connect(state / "engineering" / "workflows.sqlite3")) as gate:
                gate.execute("BEGIN IMMEDIATE")
                first = submit(address, "started")
                with ThreadPoolExecutor(max_workers=5) as pool:
                    responses = list(pool.map(lambda _: submit(address, "waiting"), range(5)))
                assert len(set(responses)) == 1
                second = responses[0]
                assert detail(address, first)["status"] == "running"
                queued = detail(address, second)
                assert queued["status"] == "queued" and queued["admission_reason"] == "engineering_slots_busy"
                expect_error(429, lambda: submit(address, "excess"))
                expect_error(409, lambda: submit(address, "waiting", {**PAYLOAD, "prompt": "different"}))
                process.kill()
                process.wait(timeout=5)
        with serve(state) as (process, address):
            assert submit(address, "waiting") == second
            assert detail(address, first)["status"] in ("interrupted", "needs_reconciliation")
            # SIGTERM should finish admitted jobs even after the listener closes.
            third = submit(address, "after-restart")
            short = rpc(address, "/api/jobs", {"preset": "document", "deadline_ms": 3_000})["id"]
            process.terminate()
            assert process.wait(timeout=40) == 0
        with serve(state) as (_, address):
            for job in (second, third):
                verify(address, job)
            assert detail(address, short)["status"] == "succeeded"
            assert len(rpc(address, "/api/jobs")["jobs"]) == 4
    print("Durable FIFO, overload, idempotency, crash recovery and graceful drain verified")


if __name__ == "__main__":
    main()
