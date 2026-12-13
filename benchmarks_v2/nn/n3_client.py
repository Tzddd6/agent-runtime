"""Diagnostic only. Exercise the unmodified N3 client before any server accept().

The measured TCP connect-through-write interval includes the host kernel,
asyncio and task scheduling. It is an observed component of the same request,
not a transferable lower bound on a different server's performance. EOF times
from this deliberately delayed peer must never be used for scoring.
"""
import argparse
import asyncio
from hashlib import sha256
import json
import multiprocessing
import os
from pathlib import Path
import select
import socket
import statistics
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import n3_web_stress as n3

COUNT = 160
REPEATS = 10
PAUSE_S = 0.5


def peer(listener, pipe):
    listener.settimeout(n3.TIMEOUT)
    if not select.select([listener], [], [], n3.TIMEOUT)[0]:
        raise TimeoutError("no loopback connection")
    time.sleep(PAUSE_S)
    pipe.send(time.perf_counter())
    pipe.close()
    for _ in range(COUNT):
        with listener.accept()[0] as connection:
            connection.settimeout(n3.TIMEOUT)
            headers = b""
            while b"\r\n\r\n" not in headers:
                raw = connection.recv(4096)
                if not raw or len(headers) > 4096:
                    raise ValueError("invalid client request")
                headers += raw
            if not headers.startswith(b"GET /api/status HTTP/1.1\r\n"):
                raise ValueError("unexpected route")
            connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n"
                               b"Content-Type: application/json\r\nConnection: close\r\n\r\n{}")


def trial():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(2 * COUNT)
        ctx = multiprocessing.get_context("spawn")
        read, send = ctx.Pipe(duplex=False)
        proc = ctx.Process(target=peer, args=(listener, send))
        proc.start()
        send.close()
        try:
            target = f"http://127.0.0.1:{listener.getsockname()[1]}"
            batch = asyncio.run(n3.synchronized_requests(
                target, "/api/status", COUNT, n3.MarkerScan("no-sensitive-data")))
            ended = time.perf_counter()
            if not read.poll(n3.TIMEOUT):
                raise TimeoutError("peer did not report earliest accept")
            earliest = read.recv()
            proc.join(n3.TIMEOUT)
            if proc.exitcode != 0 or batch["http_200"] != COUNT:
                raise RuntimeError(f"missing loopback receipts: {batch['http_200']}/{COUNT}")
            # N3 batch timing excludes parsing and asyncio.run teardown. Subtracting
            # it from the return time yields a conservative upper bound on start.
            last_offset = max(r["start_offset_ms"] + r["elapsed_ms"] - r["after_write_ms"]
                              for r in batch["samples"])
            last_write_upper = ended - (batch["total_ms"] - last_offset) / 1000
            margin = (earliest - last_write_upper) * 1000
            if margin <= 0:
                raise RuntimeError("could not establish that all writes preceded first accept")
            return {"pre_accept_margin_ms": margin, "diagnostic_batch": batch}
        finally:
            read.close()
            if proc.is_alive():
                proc.kill()
                proc.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    values = []
    for index in range(1, REPEATS + 1):
        data = trial()
        (args.out / f"trial-{index:02d}.json").write_text(json.dumps(data, indent=2))
        timing = data["diagnostic_batch"]["client_timing_breakdown_ms"]
        values.append(timing["connect_through_write"]["p95"])
    result = {
        "kind": "client_only_diagnostic", "scored": False,
        "client_sha256": sha256(Path(n3.__file__).read_bytes()).hexdigest(),
        "python": sys.version, "host": list(os.uname()), "count": COUNT,
        "peer": "backlogged TCP listener; application accepts only after final request sent",
        "warning": "Use connect-through-write only. Deliberately delayed EOF has no scoring meaning.",
        "connect_through_write_p95_ms": values,
        "median_connect_through_write_p95_ms": statistics.median(values),
        "minimum_connect_through_write_p95_ms": min(values),
    }
    (args.out / "diagnostic.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
