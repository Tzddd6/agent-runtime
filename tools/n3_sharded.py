"""Independent N3 v2. The v1 script remains the default acceptance client.

Only GET scheduling changes. A parity check protects the request coroutine,
the fixture workflow and the original score function against drift.
"""

import gc
import multiprocessing as mp
import select
import argparse
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import socket
import sys
import time
from urllib.parse import urlsplit

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from phase5_target import add_target_arguments, launch_target


from n3_web_stress import (
    MarkerScan, READ_LIMIT_MS, ReceivedBytes, TIMEOUT, elapsed_ms, evaluate,
    synchronized_requests as original_requests, wait_for,
)

SHARDS = 8
MODE = "sharded-epoll-v2"


async def read_shard(base_url, route, count, scans, group):
    payload = csrf = None
    url = urlsplit(base_url)
    if url.scheme != "http" or url.hostname != "127.0.0.1" or not url.port:
        raise ValueError("N3 requires an IPv4 loopback HTTP target")
    method = "POST" if payload is not None else "GET"
    body = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else b""
    headers = (
        f"{method} {route} HTTP/1.1\r\nHost: {url.netloc}\r\n"
        "Accept: application/json\r\nConnection: close\r\n"
    )
    if payload is not None:
        headers += (
            f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
            f"X-AgentRT-CSRF: {csrf}\r\n"
        )
    wire = headers.encode("ascii") + b"\r\n" + body
    ready = asyncio.Event()
    launch_gate = asyncio.Event()
    loop = asyncio.get_running_loop()
    address = (url.hostname, url.port)
    arrived = attempts = peak_attempts = sent = peak_sent = 0
    batch_start = 0.0

    async def request(index):
        nonlocal arrived, attempts, peak_attempts, sent, peak_sent
        arrived += 1
        if arrived == count:
            ready.set()
        await launch_gate.wait()
        start = time.perf_counter()
        attempts += 1
        peak_attempts = max(peak_attempts, attempts)
        connection = None
        error = sent_at = None
        raw = b""
        try:
            async with asyncio.timeout(TIMEOUT):
                connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                connection.setblocking(False)
                await loop.sock_connect(connection, address)
                await loop.sock_sendall(connection, wire)
                sent_at = time.perf_counter()
                sent += 1
                peak_sent = max(peak_sent, sent)
                chunks = []
                while chunk := await loop.sock_recv(connection, 65_536):
                    chunks.append(chunk)
                raw = b"".join(chunks)
        except OSError as exc:
            error = type(exc).__name__
        finally:
            finished = time.perf_counter()
            attempts -= 1
            if sent_at is not None:
                sent -= 1
            if connection is not None:
                connection.close()

        return {
            "index": index, "status": None, "error": error,
            "timeout": error == "TimeoutError", "response_bytes": 0,
            "start_offset_ms": (start - batch_start) * 1000,
            "elapsed_ms": (finished - start) * 1000,
            "after_write_ms": None if sent_at is None else (finished - sent_at) * 1000,
        }, raw

    tasks = [asyncio.create_task(request(index)) for index in range(count)]
    await ready.wait()
    group.release()
    batch_start = time.perf_counter()
    launch_gate.set()
    # FIFO call_soon runs after the local connect attempts, before their
    # ready notifications. This rendezvous is INSIDE the measured interval.
    loop.call_soon(group.rendezvous)
    responses = await asyncio.gather(*tasks)
    if group.failed:
        raise TimeoutError("connect rendezvous timed out")
    batch_total = elapsed_ms(batch_start)
    rows = []
    for row, raw in responses:
        rows.append(row)
        if row["error"] is not None:
            continue
        try:
            response = http.client.HTTPResponse(ReceivedBytes(raw), method=method)
            response.begin()
            row["status"] = response.status
            body_bytes = response.read()
            row["response_bytes"] = len(body_bytes)
            scans.check("responses", body_bytes)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            row["error"] = type(exc).__name__
    return batch_start, batch_total, rows


class ReadLoop(asyncio.SelectorEventLoop):
    """Linux worker loop. One level-triggered epoll queue for the shard's data sockets."""

    def __init__(self):
        super().__init__()
        self.queue = select.epoll()
        self.pending = {}
        self.add_reader(self.queue.fileno(), self.dispatch)

    def dispatch(self):
        for fd, _ in self.queue.poll(0, 1024):
            self.queue.unregister(fd)
            future = self.pending.pop(fd)
            if not future.done():
                future.set_result(None)

    async def wait_socket(self, sock, mask):
        fd = sock.fileno()
        future = self.create_future()
        self.queue.register(fd, mask)
        self.pending[fd] = future
        try:
            await future
        finally:
            if fd in self.pending:
                self.queue.unregister(fd)
                del self.pending[fd]

    async def sock_connect(self, sock, address):
        # The caller has already checked AF_INET numeric loopback.
        try:
            sock.connect(address)
        except (BlockingIOError, InterruptedError):
            await self.wait_socket(sock, select.EPOLLOUT)
            err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            if err:
                raise OSError(err, os.strerror(err))

    async def sock_recv(self, sock, n):
        while True:
            try:
                return sock.recv(n)
            except (BlockingIOError, InterruptedError):
                await self.wait_socket(sock, select.EPOLLIN)

    def close(self):
        if not self.is_closed():
            self.remove_reader(self.queue.fileno())
            self.queue.close()
        super().close()


class Gate:
    """One generation per batch. All workers share the same monotonic clock."""
    def __init__(self, ctx, n):
        self.n = n
        self.ready = ctx.Barrier(n, timeout=20)
        self.deadline = ctx.Value('d', 0.0, lock=False)
        self.connected = ctx.RawArray('b', n*64)
        self.failed = False

    def release(self):
        if self.ready.wait() == 0:
            self.deadline.value = time.perf_counter() + .003
        self.ready.wait()
        until = self.deadline.value
        while time.perf_counter() < until:
            pass

    def rendezvous(self):
        # Single writer per cache line, read only by the other processes.
        self.connected[self.index * 64] = 1
        for i in range(self.n):
            while not self.connected[i * 64]:
                if time.perf_counter() > self.deadline.value + 2:
                    self.failed = True
                    return


def peak(intervals):
    events = [(a, 1) for a, b in intervals] + [(b, -1) for a, b in intervals]
    now = best = 0
    for _, delta in sorted(events):
        now += delta
        best = max(best, now)
    return best


def shard(pipe, group, worker, base_url, route, size, marker, cpu):
    try:
        os.sched_setaffinity(0, {cpu})
        scans = MarkerScan(marker)
        group.index = worker
        # This process serves exactly one batch, then exits.
        gc.collect()
        gc.disable()
        with asyncio.Runner(loop_factory=ReadLoop) as runner:
            batch = runner.run(read_shard(base_url, route, size, scans, group))
        pipe.send((*batch, scans.counts, scans.scanned))
    finally:
        pipe.close()


def parallel_reads(base_url, route, count, scans):
    ctx = mp.get_context("spawn")
    cpus = sorted(os.sched_getaffinity(0))
    n = SHARDS
    if len(cpus) < n:
        raise RuntimeError("N3 v2 requires eight available logical CPUs")
    group = Gate(ctx, n)
    workers = []
    parts = []
    try:
        for i in range(n):
            recv, send = ctx.Pipe(duplex=False)
            size = count // n + int(i < count % n)
            cpu = cpus[i]
            p = ctx.Process(target=shard, args=(send, group, i, base_url, route, size, scans.marker.decode(), cpu))
            p.start()
            send.close()
            workers.append((p, recv))
        for p, recv in workers:
            if not recv.poll(40):
                raise TimeoutError("reader timed out")
            parts.append(recv.recv())
            p.join(5)
            if p.exitcode != 0:
                raise RuntimeError("reader exited abnormally")
    finally:
        for p, recv in workers:
            recv.close()
            if p.is_alive():
                p.kill()
            p.join()
    return aggregate(route, count, scans, parts)


def aggregate(route, count, scans, parts):
    if len(parts) != SHARDS:
        raise RuntimeError("incomplete shard set")
    rows = []
    epoch = min(start for start, *_ in parts)
    for i, (start, _, samples, leaks, checked) in enumerate(parts):
        size = count // SHARDS + int(i < count % SHARDS)
        if sorted(r["index"] for r in samples) != list(range(size)):
            raise RuntimeError("missing or duplicate request")
        for key in checked:
            scans.counts[key] += leaks[key]
            scans.scanned[key] += checked[key]
        for sample in samples:
            row = dict(sample, index=len(rows), shard=i)
            row["start_offset_ms"] += (start - epoch) * 1000
            rows.append(row)
    # Common host monotonic clock. Never sum local peaks or average P95s.
    intervals = [(r["start_offset_ms"], r["start_offset_ms"] + r["elapsed_ms"]) for r in rows]
    sent_intervals = [(b - r["after_write_ms"], b) for (_, b), r in zip(intervals, rows)
                      if r["after_write_ms"] is not None]
    peak_attempts = peak(intervals)
    peak_sent = peak(sent_intervals)
    batch_total = max((start - epoch) * 1000 + total for start, total, *_ in parts)
    method = "GET"
    successes = [row for row in rows if row["status"] == 200 and row["error"] is None]

    def percentiles(values):
        ordered = sorted(values)
        return {
            label: ordered[math.ceil(p * len(ordered)) - 1] if ordered else None
            for label, p in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99))
        }

    return {
        "method": method, "route": route, "sample_count": len(rows),
        "concurrency_requested": count, "peak_http_attempts": peak_attempts,
        "peak_requests_written_awaiting_response": peak_sent,
        "total_ms": batch_total,
        "status_counts": dict(Counter(str(row["status"]) for row in rows if row["status"] is not None)),
        "http_200": len(successes),
        "timeout_count": sum(row["timeout"] for row in rows),
        "error_count": sum(row["error"] is not None for row in rows),
        "percentile_method": "nearest rank ceil(p*n), HTTP 200 elapsed_ms from before TCP connect through response EOF",
        "latency_http_200_ms": percentiles(row["elapsed_ms"] for row in successes),
        "client_timing_breakdown_ms": {
            "connect_through_write": percentiles(
                row["elapsed_ms"] - row["after_write_ms"] for row in successes
            ),
            "after_write_through_eof": percentiles(row["after_write_ms"] for row in successes),
        },
        "samples": rows,
    }


def run_stress(target, args, result):
    from aios.tool.engineering import verify_delivery_zip_bytes_python
    from phase5_fixture import ModelFixture, console_request

    base_url = target.base_url
    with ModelFixture() as fixture:
        scans = MarkerScan(fixture.marker)

        def call(route, payload=None, csrf=None):
            status, raw = console_request(base_url, route, payload, csrf, timeout=TIMEOUT)
            scans.check("pages" if route in {"/", "/console/"} else "responses", raw)
            return status, raw

        def json_call(route, payload=None, csrf=None):
            status, raw = call(route, payload, csrf)
            return status, json.loads(raw)

        def profile(operation, payload):
            return json_call("/api/model-profiles/" + operation, payload, csrf)

        def status():
            code, value = json_call("/api/status")
            if code != 200:
                return {}
            return value

        try:
            code, snapshot = json_call("/api/chat/status")
            if code != 200:
                raise RuntimeError("chat status did not load")
            csrf = snapshot["csrf"]

            result["profiles_saved"] = [
                profile("save", fixture.profile(identity, model=identity))[0]
                for identity in ("phase5a", "phase5b")
            ]
            result["initial_select_status"] = profile("select", {"id": "phase5a"})[0]
            if result["profiles_saved"] != [200, 200] or result["initial_select_status"] != 200:
                raise RuntimeError("unavailable loopback model profile")
            for route in ("/", "/console/"):
                if call(route)[0] != 200:
                    raise RuntimeError("fixture page did not load")

            for count in (160, 1000):
                batch = parallel_reads(base_url, args.read_route, count, scans)
                result["read_batches"].append(batch)

            fixture.entered.clear()
            fixture.release.clear()
            try:
                payload = {
                    "preset": "engineering", "project": "order_service",
                    "include_audit_branch": True, "allow_repair_round_2": False,
                    "prompt": "Phase 5 Track 4 synthetic order_service repair",
                    "model_budget": {"calls": 1, "output_tokens": 4096},
                }
                if args.target == "aiosd":
                    payload["deterministic_stub"] = False
                submissions = asyncio.run(
                    original_requests(base_url, "/api/jobs", 10, scans, payload=payload, csrf=csrf)
                )
                result["submit_batch"] = submissions
                result["submit_fixture_entered"] = fixture.entered.wait(timeout=4)
            finally:
                fixture.release.set()

            admitted_status = 200 if args.target == "aiosd" else 202
            accepted = [
                row.get("job_id") for row in submissions["samples"] if row["status"] == admitted_status
            ]
            if len(accepted) == 1 and accepted[0]:
                job_path = "/api/jobs/" + accepted[0]

                def finished_job():
                    http_status, data = json_call(job_path)
                    return data if http_status == 200 and data.get("status") != "running" else None

                job = wait_for(finished_job, seconds=10)
                if job:
                    result["submitted_job_status"] = job["status"]
                    raw_status, raw = call(job_path + "/download")
                    result["download_status"] = raw_status
                    if raw_status == 200:
                        scans.archive(raw)
                        engineering = job["engineering"]
                        tree = verify_delivery_zip_bytes_python(raw, engineering["source_sha256"], multi_file=True)
                        result["artifact"] = {
                            "zip_digest_verified": (
                                hashlib.sha256(raw).hexdigest() == engineering["artifact"]["zip_sha256"]
                            ),
                            "source_digest_verified": tree["verified"],
                            "source_file_count": len(tree["files"]),
                        }

            with ThreadPoolExecutor(max_workers=1) as pool:
                for round_number in range(1, 4):
                    before_id = "phase5a" if round_number % 2 else "phase5b"
                    after_id = "phase5b" if round_number % 2 else "phase5a"
                    fixture.entered.clear()
                    fixture.release.clear()
                    payload = {
                        "conversation_id": f"phase5-stress-{round_number}",
                        "request_id": f"phase5-stress-request-{round_number}",
                        "mode": "llm", "prompt": "Phase 5 Track 4 synthetic profile switch",
                        "use_memory": False, "use_knowledge": False,
                        "model_budget": {"calls": 1, "output_tokens": 2048},
                    }
                    receipt = {"round": round_number, "from": before_id, "to": after_id}
                    result["profile_switches"].append(receipt)
                    turn = pool.submit(json_call, "/api/chat/turns", payload, csrf)
                    try:
                        receipt["model_call_in_flight"] = fixture.entered.wait(timeout=4)
                        receipt["busy_select_status"] = profile("select", {"id": after_id})[0]
                        receipt["busy_selected_profile"] = json_call("/api/model-profiles")[1].get("selected")
                    finally:
                        fixture.release.set()
                    receipt["turn_status"], final_turn = turn.result()
                    receipt["turn_result"] = final_turn.get("status")
                    start = time.perf_counter()
                    receipt["idle_select_status"] = profile("select", {"id": after_id})[0]

                    def is_visible():
                        model = status().get("model")
                        if args.target == "aiosd":
                            return isinstance(model, dict) and model.get("profile_id") == after_id
                        return model == after_id

                    receipt["status_visible"] = bool(wait_for(is_visible, seconds=2))
                    receipt["visibility_ms"] = elapsed_ms(start)
                    receipt["idle_selected_profile"] = json_call("/api/model-profiles")[1].get("selected")
        finally:
            for file in target.data_dir.rglob("*"):
                if file.is_file() and not file.is_symlink():
                    try:
                        raw = file.read_bytes()
                    except OSError:
                        # SQLite working files can vanish while closing.
                        continue
                    scans.check("artifacts", raw)
            result["fixture_calls"] = fixture.calls
            result["fixture_rejected"] = fixture.rejected
            result["synthetic_marker_leaks"] = scans.counts
            result["synthetic_marker_scanned_objects"] = scans.scanned


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_target_arguments(parser)
    parser.add_argument("--read-route", choices=("/api/status", "/core/status"), default="/api/status")
    args = parser.parse_args()
    if args.target != "aiosd":
        parser.error("N3 v2 only supports the standalone Rust target")
    # The independent scorer of a standalone Rust process only needs the
    # Python reference verifier; the Facade arm must load the native extension.
    os.environ["AIOS_BACKEND"] = "rust" if args.target == "facade" else "python"
    if args.target == "aiosd":
        if args.cgroup_root is None:
            parser.error("standalone engineering stress requires --cgroup-root")
        # Exercise exactly one live job against a local, bounded model fixture.
        os.environ.update(
            AIOS_ENGINEERING_ROOT=str(PROJECT_ROOT),
            AIOS_ENGINEERING_PYTHON=sys.executable,
            AIOS_ENGINEERING_ONLINE="1",
            AIOS_MAX_CONCURRENT_JOBS="1",
        )
    out = (args.out or PROJECT_ROOT / "reports" / f"n3_sharded-{args.target}").resolve()
    out.mkdir(parents=True, exist_ok=True)
    report = out / "n3_web_stress.json"
    if report.exists():
        parser.error("evidence already exists; specify a fresh --out directory")

    result = {
        "measurement": MODE, "shards": SHARDS, "reader_cpus": sorted(os.sched_getaffinity(0))[:SHARDS],
        "target_requested": args.target,
        "scope": "python-reference" if args.target == "python" else "native-candidate",
        "model_source": "loopback-synthetic-chat-completions",
        "paid_calls": 0,
        "read_batches": [], "profile_switches": [], "request_timeout_seconds": TIMEOUT,
        "read_p95_limit_ms": READ_LIMIT_MS,
        "concurrency_observation": (
            "Client-side GET/POST requests. HTTP attempts include connect; "
            "written-and-awaiting does not assert server execution concurrency."
        ),
        "marker_scan_scope": "HTTP response bodies, served HTML, isolated data files and uncompressed ZIP members",
    }
    try:
        with launch_target(args, out) as target:
            result["target_identity"] = target.identity
            if target.identity.get("runtime_available") is False:
                result["run_error"] = "integration_pending"
                print("Track 4 requires the integrated runtime; consult target.json.", file=sys.stderr)
            else:
                run_stress(target, args, result)
    except Exception as exc:
        # The launcher owns its diagnostics. Keep credential-bearing request data out of evidence.
        result["run_error"] = type(exc).__name__
        brief = str(exc).replace(str(PROJECT_ROOT), "<project>").replace(str(out), "<out>")
        if isinstance(exc, (RuntimeError, ImportError)):
            result["run_error_reason"] = brief
        print(f"Track 4 could not complete ({type(exc).__name__}). Check the target diagnostics.", file=sys.stderr)

    result["gates"] = evaluate(result, args.target)
    result["passed"] = "run_error" not in result and all(
        value for value in result["gates"].values() if value is not None
    )
    report.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"measurement": MODE, "scope": result["scope"], "passed": result["passed"], "gates": result["gates"]}, ensure_ascii=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
