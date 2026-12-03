"""Measure scheduled order_service requests through the local runtime's public HTTP API."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen
import uuid
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from runtime_support import BIN, rpc, rust_server, verify_download


@contextmanager
def frozen_dzh(root, directory):
    bins = root / "target/release"
    env = {"PATH": os.defpath, "HOME": directory, "TMPDIR": directory, "LANG": "C.UTF-8",
           "AIOS_BACKEND": "rust", "AIOS_OFFLINE_CHAT": "1", "AIOS_ENGINEERING_PYTHON": sys.executable,
           "AIOS_ENGINEERING_ROOT": str(root / "source"), "AIOS_WORKER_BIN": str(bins / "aios-worker"),
           "AIOS_MODEL_SERVICE_BIN": str(bins / "aios-model-service")}
    log = Path(directory) / "daemon.log"
    with log.open("wb") as output, subprocess.Popen(
        [bins / "aiosd", "--port", "0", "--data-dir", Path(directory) / "data"],
        cwd=directory, env=env, stdout=output, stderr=subprocess.STDOUT,
    ) as daemon:
        until = time.monotonic() + 20
        try:
            while daemon.poll() is None and time.monotonic() < until:
                match = re.search(rb"(http://127\.0\.0\.1:\d+)/console/", log.read_bytes())
                if match:
                    yield match[1].decode()
                    return
                time.sleep(.025)
            raise RuntimeError("DZH did not start: " + log.read_text(errors="replace")[-500:])
        finally:
            if daemon.poll() is None:
                daemon.terminate()
                try:
                    daemon.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait()


def grade(archive_bytes, expected_zip, files, suites, segmented):
    if hashlib.sha256(archive_bytes).hexdigest() != expected_zip:
        raise ValueError("downloaded ZIP digest differs from job receipt")
    tree = hashlib.sha256()
    with ZipFile(BytesIO(archive_bytes)) as archive, tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for name, source in sorted(files.items()):
            data = archive.read("src/" + name)
            if data != source.encode():
                raise ValueError(f"deterministic fixture output differs in {name}")
            tree.update(f"{name}:{len(data)}\n".encode() + data + b"\n")
            (root / name).write_bytes(data)
        evidence = verify_download(archive_bytes, tree.hexdigest(), multi_file=True)
        if segmented:
            ids = {n["task_id"] for n in evidence["nodes"] if n["state"] == "succeeded"}
            if not {"verify_public_0", "verify_public_1", "verify_heldout_0", "verify"} <= ids:
                raise ValueError("delivery lacks the requested verification groups")
        for name, suite in suites.items():
            (root / Path(name).name).write_text(suite, encoding="utf-8")
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c",
             "import sys,unittest; sys.path.insert(0,sys.argv[1]); "
             "suite=unittest.defaultTestLoader.discover(sys.argv[1]); "
             "result=unittest.TextTestRunner().run(suite); "
             "sys.exit(not (result.testsRun and result.wasSuccessful() and not result.skipped))",
             str(root)], capture_output=True, timeout=10,
        )
        if result.returncode:
            raise ValueError(result.stderr.decode(errors="replace")[-500:])
    return tree.hexdigest()


def measure(address, csrf, request_id, due, deadline_ms, files, suites, segmented, send_deadline):
    def elapsed():
        return round((time.monotonic() - due) * 1000, 3)

    row = {"request_id": request_id, "dispatch_lag_ms": elapsed(), "admitted": False}
    payload = {"preset": "engineering", "project": "order_service", "deterministic_stub": True,
               "workers": 2, "queue": True, "tenant_id": "benchmark", "request_id": request_id}
    if send_deadline:
        payload["deadline_ms"] = deadline_ms
    if segmented:
        payload["segmented_verification"] = True
    try:
        request = Request(address + "/api/jobs", json.dumps(payload).encode(),
                          {"Content-Type": "application/json", "Origin": address,
                           "X-AgentRT-CSRF": csrf, "Idempotency-Key": request_id})
        try:
            with urlopen(request, timeout=15) as response:
                submission = json.load(response)
                if response.status != 202:
                    raise ValueError(f"submission returned {response.status}")
        except HTTPError as exc:
            if exc.code not in (409, 429):
                raise
            row.update(outcome="refused", http=exc.code, reason=exc.read(256).decode(errors="replace"))
            return row
        row.update(admitted=True, id=submission["id"], admitted_ms=elapsed())
        path = "/api/jobs/" + quote(submission["id"], safe="")
        while elapsed() < deadline_ms + 30000:
            job = rpc(address, path)
            if job["status"] == "succeeded":
                break
            if job["status"] not in ("running", "queued"):
                raise ValueError(f"job ended in {job['status']}: {job.get('error')}")
            time.sleep(.025)
        else:
            row.update(outcome="timeout")
            return row
        row["completion_seen_ms"] = elapsed()
        with urlopen(address + path + "/download", timeout=15) as response:
            data = response.read(8 * 1024 * 1024 + 1)
        if len(data) > 8 * 1024 * 1024:
            raise ValueError("unexpected delivery size")
        receipt = job["engineering"]["artifact"]["zip_sha256"]
        row.update(tree_sha256=grade(data, receipt, files, suites, segmented), zip_sha256=receipt,
                   outcome="verified")
        row["verified_ms"] = elapsed()
        row["on_time"] = row["verified_ms"] <= deadline_ms
    except Exception as exc:
        row.update(outcome="error", error=f"{type(exc).__name__}: {exc}")
    finally:
        row["finished_ms"] = elapsed()
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    backend = parser.add_mutually_exclusive_group()
    backend.add_argument("--address", help="existing loopback daemon, default starts a fresh Rust service")
    backend.add_argument("--dzh-root", type=Path, help="extracted DZH frozen package with source/ and target/release/")
    parser.add_argument("--binary", type=Path, help="Rust executable to launch, or externally launched daemon to fingerprint")
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--arrival-ms", type=int, default=25)
    parser.add_argument("--deadline-ms", type=int, default=30000)
    parser.add_argument("--send-deadline", action="store_true",
                        help="also submit the client deadline to runtimes supporting engineering deadlines")
    parser.add_argument("--segmented", action="store_true", help="request the prototype's verifier groups")
    parser.add_argument("--label", default="local")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("the archive verifier requires Python assertions")
    if not 1 <= args.jobs <= 64 or args.arrival_ms < 0 or args.deadline_ms <= 0:
        parser.error("jobs must be 1..64, interval nonnegative and deadline positive")
    if args.address:
        parsed = urlsplit(args.address)
        if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port
                or parsed.path or parsed.query or parsed.fragment or parsed.username):
            parser.error("address must be http://127.0.0.1:PORT")
    if args.dzh_root and (args.segmented or args.binary):
        parser.error("DZH uses the frozen executable and its own verifier")
    files = json.loads((ROOT / "assets/engineering-reference.json").read_text())["order_service"]["files"]
    suites = json.loads((ROOT / "assets/engineering-test-specs.json").read_text())["order_service"]
    run = uuid.uuid4().hex[:12]
    binary = args.binary or (None if args.address else BIN)
    if args.dzh_root:
        binary = args.dzh_root / "target/release/aiosd"
    send_deadline = args.send_deadline or args.dzh_root is not None
    fingerprint = hashlib.sha256(binary.read_bytes()).hexdigest() if binary else None
    with tempfile.TemporaryDirectory() as state:
        if args.dzh_root:
            service = frozen_dzh(args.dzh_root.resolve(), state)
        elif args.address:
            service = nullcontext(args.address)
        else:
            service = rust_server(state, binary=binary.resolve())
        with service as address, ThreadPoolExecutor(max_workers=args.jobs) as pool:
            csrf = rpc(address, "/api/status")["csrf"]
            started = time.monotonic()
            futures = []
            for index in range(args.jobs):
                due = started + index * args.arrival_ms / 1000
                time.sleep(max(0, due - time.monotonic()))
                futures.append(pool.submit(measure, address, csrf, f"bench_{run}_{index}", due,
                                           args.deadline_ms, files, suites, args.segmented, send_deadline))
            rows = [f.result() for f in futures]
            wall = time.monotonic() - started
    counts = Counter(row["outcome"] for row in rows)
    samples = sorted(row["verified_ms"] for row in rows if row["outcome"] == "verified")
    on_time = sum(row.get("on_time", False) for row in rows)
    summary = {"arrived": len(rows), "admitted": sum(row["admitted"] for row in rows),
               "verified": len(samples), "on_time": on_time, "refused": counts["refused"],
               "failed": counts["error"], "timeout": counts["timeout"],
               "on_time_fraction": on_time / len(rows), "window_seconds": round(wall, 4),
               "on_time_per_second": round(on_time / wall, 3),
               "verified_p95_ms": samples[math.ceil(len(samples) * .95) - 1] if samples else None}
    report = {"schema": 1, "utc": datetime.now(timezone.utc).isoformat(), "label": args.label,
              "platform": platform.platform(), "affinity_cpus": len(os.sched_getaffinity(0)),
              "fixture": "order_service/deterministic", "interval_ms": args.arrival_ms,
              "deadline_ms": args.deadline_ms, "server_deadline_sent": send_deadline,
              "segmented_requested": args.segmented,
              "binary_sha256": fingerprint, "client_cgroup_root_set": bool(os.environ.get("AIOS_CGROUP_ROOT")),
              "summary": summary, "rows": rows}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary))
    return int(bool(counts["error"] or counts["timeout"] or not samples))


if __name__ == "__main__":
    sys.exit(main())
