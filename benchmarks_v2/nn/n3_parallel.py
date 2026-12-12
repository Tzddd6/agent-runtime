#!/usr/bin/env python3
"""N3 parallel, independent-process epoll diagnostic (never an acceptance gate).

The worker protocol deliberately contains no synthetic marker.  Raw HTTP bytes go
back to the parent, which reuses the legacy N3 parser and marker scanner.
"""

import argparse
import base64
import ctypes
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
import errno
import gc
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import resource
import select
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from threading import Event, Thread
from urllib.parse import urlsplit


PROJECT_ROOT = Path(__file__).resolve().parents[2]
TIMEOUT_S = 10.0
PARENT_STAGE_TIMEOUT_S = 30.0
WARM_RESPONSE = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"


def now_ns():
    return time.perf_counter_ns()


def _write_message(stream, value):
    stream.write(json.dumps(value, separators=(",", ":")) + "\n")
    stream.flush()


def _gc_record(events):
    def record(phase, info):
        events.append({"phase": phase, "generation": info["generation"],
                       "collected": info["collected"], "uncollectable": info["uncollectable"],
                       "ns": now_ns()})
    return record


def _rusage_ms(usage):
    return (usage.ru_utime + usage.ru_stime) * 1000.0


def _so_error(sock):
    return sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)


def _poll(epoll, remaining_ns, maxevents):
    # epoll.poll has always interpreted its timeout as seconds on CPython.
    return epoll.poll(remaining_ns / 1e9, maxevents)


def _diagnostic_labels(measurement_model):
    return {"schema": "aios.nn.n3_parallel.v1", "kind": "development-diagnostic",
            "scored": False, "gate_applied": False, "measurement_model": measurement_model}


def _parent_deadline(timeout_s):
    return now_ns() + int(max(PARENT_STAGE_TIMEOUT_S, float(timeout_s) + 5.0) * 1e9)


def _set_parent_death_signal(expected_parent_pid):
    """Ask Linux to SIGTERM this child if its coordinating parent disappears."""
    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(1, int(signal.SIGTERM), 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
            raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG) failed")
    if os.getppid() != int(expected_parent_pid):
        raise SystemExit(128 + signal.SIGTERM)


def _fail(row, exc, *, timeout=False, finish_ns=None):
    row["error"] = "TimeoutError" if timeout else type(exc).__name__
    row["timeout"] = timeout
    row["finish_ns"] = now_ns() if finish_ns is None else finish_ns
    sock = row.pop("_sock", None)
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def _complete(row, finish_ns):
    row["finish_ns"] = finish_ns
    sock = row.pop("_sock", None)
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def _send_all(sock, row, wire, deadline_ns=None):
    """Return True when fully written; False means wait for EPOLLOUT.

    Interrupted and would-block calls retain the offset.  A short write is normal,
    not completion.  EINPROGRESS belongs to connect, not TCP send.
    """
    view = memoryview(wire)
    while row["_offset"] < len(view):
        if deadline_ns is not None and now_ns() >= deadline_ns:
            raise TimeoutError("batch write deadline")
        try:
            written = sock.send(view[row["_offset"]:])
        except InterruptedError:
            continue
        except BlockingIOError:
            return False
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                return False
            raise
        if written <= 0:
            raise ConnectionError("socket send returned zero")
        row["_offset"] += written
    row["sent_ns"] = now_ns()
    return True


def _one_request(address, wire, timeout_s):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout_s)
        sock.connect(address)
        sock.sendall(wire)
        while sock.recv(65_536):
            pass


def _unregister(epoll, row):
    sock = row.get("_sock")
    if sock is not None:
        try:
            epoll.unregister(sock.fileno())
        except OSError:
            pass


def run_worker(config, input_stream=None, output_stream=None):
    """Execute one worker.  Injectable streams make GC restoration testable."""
    input_stream = sys.stdin if input_stream is None else input_stream
    output_stream = sys.stdout if output_stream is None else output_stream
    if config is None:
        config = json.loads(input_stream.readline())
    if config.get("parent_pid") is not None:
        _set_parent_death_signal(config["parent_pid"])
    count = int(config["count"])
    timeout_s = float(config["timeout_s"])
    if count < 0 or timeout_s <= 0:
        raise ValueError("count must be nonnegative and timeout_s positive")
    wire = base64.b64decode(config["wire"], validate=True)
    address = (config["host"], int(config["port"]))
    warm = config.get("warm")
    warm_address = (warm["host"], warm["port"]) if warm else address
    for _ in range(int(config.get("warmup", 0))):
        _one_request(warm_address, wire, timeout_s)

    was_enabled = gc.isenabled()
    events = []
    callback = None
    if config.get("gc", "frozen") == "frozen":
        gc.collect()
        gc.freeze()
        gc.disable()
    else:
        callback = _gc_record(events)
        gc.callbacks.append(callback)
    usage_before = resource.getrusage(resource.RUSAGE_SELF)
    epoll = select.epoll()
    slots = []
    registered = set()
    pending_connect = set()
    pending_write = set()
    pending_read = set()
    try:
        _write_message(output_stream, {"op": "ARMED", "pid": os.getpid()})
        gate = json.loads(input_stream.readline())
        if gate.get("op") != "G1":
            raise RuntimeError("worker expected G1")
        go1_ns = now_ns()
        for index in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM | socket.SOCK_NONBLOCK)
            row = {"slot": index, "start_ns": now_ns(), "sent_ns": None,
                   "first_byte_ns": None, "eof_ns": None, "finish_ns": None,
                   "error": None, "timeout": False, "connect_rc": None,
                   "connected_at_go2": False, "chunks": [], "_sock": sock, "_offset": 0}
            slots.append(row)
            try:
                rc = sock.connect_ex(address)
            except InterruptedError:
                rc = errno.EINPROGRESS
            except OSError as exc:
                row["connect_rc"] = exc.errno
                _fail(row, exc)
                continue
            row["connect_rc"] = rc
            if rc == 0 or rc == errno.EINPROGRESS:
                epoll.register(sock.fileno(), select.EPOLLOUT)
                registered.add(sock.fileno())
                pending_connect.add(index)
            else:
                _fail(row, OSError(rc, os.strerror(rc)))

        connect_deadline = go1_ns + int(timeout_s * 1e9)
        while pending_connect:
            remaining = connect_deadline - now_ns()
            if remaining <= 0:
                finished = now_ns()
                for index in tuple(pending_connect):
                    _unregister(epoll, slots[index])
                    registered.discard(slots[index]["_sock"].fileno())
                    _fail(slots[index], TimeoutError(), timeout=True, finish_ns=finished)
                    pending_connect.discard(index)
                break
            for fd, _event in _poll(epoll, remaining, count or 1):
                if fd not in registered:
                    continue
                index = next((i for i in pending_connect if slots[i]["_sock"].fileno() == fd), None)
                if index is None:
                    continue
                row = slots[index]
                error = _so_error(row["_sock"])
                _unregister(epoll, row)
                registered.discard(fd)
                pending_connect.discard(index)
                if error:
                    _fail(row, OSError(error, os.strerror(error)))
        connected_ns = now_ns()
        connected = sum(row["error"] is None for row in slots)
        _write_message(output_stream, {"op": "CONNECTED", "pid": os.getpid(),
                                       "connected": connected, "go1_ns": go1_ns,
                                       "connected_ns": connected_ns})
        gate = json.loads(input_stream.readline())
        if gate.get("op") != "G2":
            raise RuntimeError("worker expected G2")
        go2_ns = now_ns()
        for row in slots:
            row["connected_at_go2"] = row["error"] is None
        deadline = go2_ns + int(timeout_s * 1e9)

        # Initiate every write before entering the read phase.  Even rows which
        # cannot be written remain in slots and therefore in the denominator.
        for row in slots:
            if row["error"] is not None:
                continue
            pending_write.add(row["slot"])
            epoll.register(row["_sock"].fileno(), select.EPOLLOUT)
            registered.add(row["_sock"].fileno())
            try:
                if not _send_all(row["_sock"], row, wire, deadline):
                    continue
                epoll.unregister(row["_sock"].fileno())
                registered.discard(row["_sock"].fileno())
                pending_write.discard(row["slot"])
            except TimeoutError:
                _unregister(epoll, row)
                registered.discard(row["_sock"].fileno())
                pending_write.discard(row["slot"])
                _fail(row, TimeoutError(), timeout=True)
            except OSError as exc:
                _unregister(epoll, row)
                registered.discard(row["_sock"].fileno())
                pending_write.discard(row["slot"])
                _fail(row, exc)

        while pending_write:
            remaining = deadline - now_ns()
            if remaining <= 0:
                finished = now_ns()
                for index in tuple(pending_write):
                    row = slots[index]
                    _unregister(epoll, row)
                    registered.discard(row["_sock"].fileno())
                    _fail(row, TimeoutError(), timeout=True, finish_ns=finished)
                    pending_write.discard(index)
                break
            for fd, event in _poll(epoll, remaining, count or 1):
                if fd not in registered:
                    continue
                row = next((r for r in slots if r.get("_sock") is not None
                            and r["_sock"].fileno() == fd), None)
                if row is None or row["slot"] not in pending_write:
                    continue
                error = _so_error(row["_sock"]) if event & select.EPOLLERR else 0
                if error:
                    _unregister(epoll, row)
                    registered.discard(fd)
                    pending_write.discard(row["slot"])
                    _fail(row, OSError(error, os.strerror(error)))
                    continue
                try:
                    if _send_all(row["_sock"], row, wire, deadline):
                        epoll.unregister(fd)
                        registered.discard(fd)
                        pending_write.discard(row["slot"])
                except TimeoutError:
                    _unregister(epoll, row)
                    registered.discard(fd)
                    pending_write.discard(row["slot"])
                    _fail(row, TimeoutError(), timeout=True)
                except OSError as exc:
                    _unregister(epoll, row)
                    registered.discard(fd)
                    pending_write.discard(row["slot"])
                    _fail(row, exc)

        # No recv is attempted until every write has completed or failed.
        for row in slots:
            if row["error"] is not None:
                continue
            pending_read.add(row["slot"])
            epoll.register(row["_sock"].fileno(), select.EPOLLIN)
            registered.add(row["_sock"].fileno())
        while pending_read:
            remaining = deadline - now_ns()
            if remaining <= 0:
                finished = now_ns()
                for index in tuple(pending_read):
                    row = slots[index]
                    _unregister(epoll, row)
                    registered.discard(row["_sock"].fileno())
                    _fail(row, TimeoutError(), timeout=True, finish_ns=finished)
                    pending_read.discard(index)
                break
            for fd, event in _poll(epoll, remaining, count or 1):
                if fd not in registered:
                    continue
                row = next((r for r in slots if r.get("_sock") is not None
                            and r["_sock"].fileno() == fd), None)
                if row is None or row["slot"] not in pending_read:
                    continue
                try:
                    # Do not consume SO_ERROR speculatively: it clears the error
                    # and can make a later RST look like a clean EOF to recv().
                    error = _so_error(row["_sock"]) if event & select.EPOLLERR else 0
                    if error:
                        raise OSError(error, os.strerror(error))
                    while True:
                        if now_ns() >= deadline:
                            raise TimeoutError("batch read deadline")
                        data = row["_sock"].recv(65_536)
                        if not data:
                            row["eof_ns"] = now_ns()
                            _complete(row, now_ns())
                            _unregister(epoll, row)
                            registered.discard(fd)
                            pending_read.discard(row["slot"])
                            break
                        if row["first_byte_ns"] is None:
                            row["first_byte_ns"] = now_ns()
                        row["chunks"].append(data)
                except BlockingIOError:
                    pass
                except TimeoutError:
                    _unregister(epoll, row)
                    registered.discard(fd)
                    pending_read.discard(row["slot"])
                    _fail(row, TimeoutError(), timeout=True)
                except OSError as exc:
                    _unregister(epoll, row)
                    registered.discard(fd)
                    pending_read.discard(row["slot"])
                    _fail(row, exc)
        done_ns = now_ns()
        rows = []
        for row in slots:
            raw = b"".join(row.pop("chunks"))
            rows.append({key: value for key, value in row.items() if not key.startswith("_")} | {
                "raw": base64.b64encode(raw).decode("ascii")})
        result = {"op": "RESULT", "pid": os.getpid(), "rows": rows,
                  "rusage_before_ms": _rusage_ms(usage_before),
                  "rusage_after_ms": _rusage_ms(resource.getrusage(resource.RUSAGE_SELF)),
                  "gc_events": events, "gc_stats": gc.get_stats(),
                  "go1_ns": go1_ns, "connected_ns": connected_ns,
                  "go2_ns": go2_ns, "done_ns": done_ns}
        _write_message(output_stream, result)
        return result
    finally:
        for row in slots:
            sock = row.pop("_sock", None)
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        epoll.close()
        if config.get("gc", "frozen") == "frozen":
            gc.unfreeze()
            if was_enabled:
                gc.enable()
        elif callback is not None:
            gc.callbacks.remove(callback)


def peak(intervals):
    """Maximum overlap of half-open [start, end) intervals."""
    events = []
    for start, end in intervals:
        if end < start:
            raise ValueError("interval ends before it starts")
        if start == end:
            continue
        events.append((start, 1))
        events.append((end, -1))
    active = maximum = 0
    for _time, delta in sorted(events):
        active += delta
        maximum = max(maximum, active)
    return maximum


def nearest_rank(values, fraction):
    ordered = sorted(values)
    if not 0 < fraction <= 1:
        raise ValueError("fraction must be in (0, 1]")
    return ordered[math.ceil(fraction * len(ordered)) - 1] if ordered else None


def percentiles(values):
    values = list(values)
    return {label: nearest_rank(values, fraction)
            for label, fraction in (("p50", .50), ("p95", .95), ("p99", .99))}


def _offset_ms(start_ns, end_ns):
    return (end_ns - start_ns) / 1e6


def merge_results(results, release_ns, scans, parser):
    """Merge raw worker receipts; only successful HTTP 200 rows enter latencies."""
    entries = [(worker, row) for worker, result in enumerate(results) for row in result["rows"]]
    if not entries:
        raise ValueError("cannot merge an empty batch")
    batch_start = min(row["start_ns"] for _worker, row in entries)
    samples = []
    successes = []
    for worker, source in entries:
        row = {"worker": worker, **{key: value for key, value in source.items() if key != "raw"},
               "start_offset_ms": _offset_ms(batch_start, source["start_ns"]),
               "elapsed_ms": _offset_ms(source["start_ns"], source["finish_ns"]),
               "after_write_ms": None if source["sent_ns"] is None else
               _offset_ms(source["sent_ns"], source["finish_ns"]),
               "status": None, "response_bytes": 0, "method": "GET",
               "sent_offset_ms": None if source["sent_ns"] is None else
               _offset_ms(batch_start, source["sent_ns"]),
               "eof_offset_ms": None if source["eof_ns"] is None else
               _offset_ms(batch_start, source["eof_ns"]),
               "first_byte_after_write_ms": None if source["sent_ns"] is None or
               source["first_byte_ns"] is None else
               _offset_ms(source["sent_ns"], source["first_byte_ns"]),
               "from_origin_ms": _offset_ms(batch_start, source["finish_ns"]),
               "from_release_ms": _offset_ms(release_ns, source["finish_ns"])}
        if row["error"] is None:
            raw = base64.b64decode(source["raw"], validate=True)
            try:
                response = http.client.HTTPResponse(parser.ReceivedBytes(raw), method="GET")
                response.begin()
                row["status"] = response.status
                body = response.read()
                row["response_bytes"] = len(body)
                scans.check("responses", body)
            except (OSError, ValueError, http.client.HTTPException) as exc:
                row["error"] = type(exc).__name__
        samples.append(row)
        if row["status"] == 200 and row["error"] is None:
            successes.append(row)

    status_counts = Counter(str(row["status"]) for row in samples if row["status"] is not None)
    sent_times = [row["sent_ns"] for row in samples if row["sent_ns"] is not None]
    eof_times = [row["eof_ns"] for row in samples if row["eof_ns"] is not None]
    attempts = [(row["start_ns"], row["finish_ns"]) for row in samples]
    awaiting = [(row["sent_ns"], row["finish_ns"]) for row in samples if row["sent_ns"] is not None]
    go1 = [result["go1_ns"] for result in results]
    connected = [result["connected_ns"] for result in results]
    go2 = [result["go2_ns"] for result in results]
    connected_at_release = sum(
        result["connected_ns"] < release_ns and source.get("connected_at_go2", False)
        for result in results for source in result["rows"])
    failed_slots = [{"worker": row["worker"], "slot": row["slot"], "error": row["error"],
                     "timeout": row["timeout"], "status": row["status"]}
                    for row in samples if row["status"] != 200 or row["error"] is not None]
    batch = {
        **_diagnostic_labels("parallel-epoll"),
        "method": "GET", "route": "/api/status", "sample_count": len(samples),
        "concurrency_requested": len(samples), "peak_http_attempts": peak(attempts),
        "peak_requests_written_awaiting_response": peak(awaiting),
        "total_ms": _offset_ms(batch_start, max(row["finish_ns"] for row in samples)),
        "status_counts": dict(status_counts), "http_200": len(successes),
        "all_requests_http_200": len(successes) == len(samples),
        "failed_slots": failed_slots,
        "concurrency_observation": (
            "Client-side GET requests. HTTP attempts include connect; "
            "written-and-awaiting does not assert server execution concurrency."
        ),
        "timeout_count": sum(row["timeout"] for row in samples),
        "error_count": sum(row["error"] is not None for row in samples),
        "percentile_method": "nearest rank ceil(p*n), HTTP 200 elapsed_ms from before TCP connect through response EOF",
        "latency_http_200_ms": percentiles(row["elapsed_ms"] for row in successes),
        "client_timing_breakdown_ms": {
            "connect_through_write": percentiles(
                row["elapsed_ms"] - row["after_write_ms"] for row in successes),
            "after_write_through_eof": percentiles(row["after_write_ms"] for row in successes),
        },
        "latency_from_origin_ms": percentiles(row["from_origin_ms"] for row in successes),
        "latency_from_release_ms": percentiles(row["from_release_ms"] for row in successes),
        "server_turnaround_upper_bound_ms": percentiles([
            row["first_byte_after_write_ms"] for row in successes
            if row["first_byte_after_write_ms"] is not None]),
        "barrier": {
            "go1_skew_ms": _offset_ms(min(go1), max(go1)),
            "connect_phase_ms": _offset_ms(min(go1), max(connected)),
            "barrier_wait_ms": _offset_ms(min(connected), max(go2)),
            "hold_ms": 0, "go2_skew_ms": _offset_ms(min(go2), max(go2)),
        },
        "concurrency_proof": {
            "connected_before_release": connected_at_release,
            "release_after_all_connected": connected_at_release == len(samples),
            "failed_after_release": sum(source.get("connected_at_go2", False) and row["error"] is not None
                                        for result in results for source, row in zip(result["rows"], samples)),
            "attempts_peak_is_count": peak(attempts) == len(samples),
            "first_eof_after_last_write": bool(sent_times and eof_times) and
            max(sent_times) <= min(eof_times),
            "cross_worker_read_order_proven": False,
            "ordering_note": (
                "Each worker writes all of its requests before reading. The merged field only compares "
                "the last write with the first EOF; it does not prove cross-worker write/read ordering."
            ),
            "written_spread_ms": _offset_ms(min(sent_times), max(sent_times)) if sent_times else None,
            "go2_to_last_write_ms": _offset_ms(min(go2), max(sent_times)) if sent_times else None,
        },
        "client_cpu_ms": {
            "workers": sum(result["rusage_after_ms"] - result["rusage_before_ms"] for result in results),
        },
        "samples": samples,
    }
    return batch


def _load_legacy(source):
    source = Path(source).resolve()
    for directory in (source, source / "tools"):
        if str(directory) not in sys.path:
            sys.path.insert(0, str(directory))
    import n3_web_stress
    return n3_web_stress


def _read_message(proc, buffer, deadline):
    while b"\n" not in buffer:
        remaining = deadline - now_ns()
        if remaining <= 0:
            raise TimeoutError("worker protocol deadline")
        readable, _, _ = select.select([proc.stdout], [], [], min(1.0, remaining / 1e9))
        if not readable:
            continue
        data = os.read(proc.stdout.fileno(), 65_536)
        if not data:
            raise RuntimeError(f"worker {proc.pid} closed its protocol stream")
        buffer.extend(data)
    line, _, rest = buffer.partition(b"\n")
    buffer[:] = rest
    return json.loads(line)


def _receive(procs, buffers, expected, deadline):
    messages = {}
    outstanding = set(procs)
    while outstanding:
        for proc in tuple(outstanding):
            if b"\n" not in buffers[proc]:
                continue
            message = _read_message(proc, buffers[proc], deadline)
            if message.get("op") != expected:
                raise RuntimeError(f"worker {proc.pid}: expected {expected}, got {message.get('op')}")
            messages[proc] = message
            outstanding.remove(proc)
        if not outstanding:
            break
        remaining = deadline - now_ns()
        if remaining <= 0:
            raise TimeoutError(f"workers did not report {expected}")
        by_stream = {proc.stdout: proc for proc in outstanding}
        readable, _, _ = select.select(list(by_stream), [], [], remaining / 1e9)
        for stream in readable:
            proc = by_stream[stream]
            message = _read_message(proc, buffers[proc], deadline)
            if message.get("op") != expected:
                raise RuntimeError(f"worker {proc.pid}: expected {expected}, got {message.get('op')}")
            messages[proc] = message
            outstanding.discard(proc)
    return messages


def _stop_workers(procs):
    for proc in procs:
        if proc.poll() is None:
            proc.terminate()
    for proc in procs:
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                stream.close()


@contextmanager
def _warm_peer(expected):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(max(1, expected))
    listener.settimeout(.2)
    address = {"host": listener.getsockname()[0], "port": listener.getsockname()[1]}
    stopped = Event()

    def serve():
        served = 0
        try:
            while served < expected and not stopped.is_set():
                try:
                    connection, _ = listener.accept()
                except socket.timeout:
                    continue
                with connection:
                    connection.settimeout(TIMEOUT_S)
                    request = b""
                    while b"\r\n\r\n" not in request:
                        chunk = connection.recv(4096)
                        if not chunk:
                            break
                        request += chunk
                    connection.sendall(WARM_RESPONSE)
                served += 1
        finally:
            listener.close()

    thread = Thread(target=serve, name="n3-warm-peer", daemon=True)
    thread.start()
    try:
        yield address
    finally:
        stopped.set()
        thread.join(timeout=3)


@contextmanager
def _echo_children(count):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(max(8, count))
    children = []
    try:
        for _ in range(8):
            children.append(subprocess.Popen(
                [sys.executable, "-I", str(Path(__file__).resolve()), "--echo-peer", str(listener.fileno()),
                 "--parent-pid", str(os.getpid())],
                pass_fds=(listener.fileno(),), stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        yield {"host": "127.0.0.1", "port": listener.getsockname()[1]}
    finally:
        listener.close()
        for proc in children:
            if proc.poll() is None:
                proc.terminate()
        for proc in children:
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)


def _echo_peer(fd, parent_pid):
    _set_parent_death_signal(parent_pid)
    listener = socket.socket(fileno=int(fd))
    while True:
        try:
            connection, _ = listener.accept()
        except OSError:
            return
        with connection:
            try:
                # Consume the small GET before closing with unread data, which
                # would otherwise turn the floor peer into an RST generator.
                request = b""
                while b"\r\n\r\n" not in request:
                    chunk = connection.recv(4096)
                    if not chunk:
                        break
                    request += chunk
                connection.sendall(WARM_RESPONSE)
            except OSError:
                pass


def _hold_observation(cgroup_scope=None):
    paths = {name: Path("/proc/net") / name for name in ("tcp", "netstat", "snmp")}
    if cgroup_scope is not None:
        paths["cgroup_procs"] = Path(cgroup_scope) / "cgroup.procs"
    observation = {"paths": {name: str(path) for name, path in paths.items()}}
    for name, path in paths.items():
        try:
            observation[name] = path.read_text(errors="replace")
        except OSError as exc:
            observation[name] = {"error": type(exc).__name__}
    return observation


def _cgroup_counters(scope):
    def number(name):
        try:
            return int((scope / name).read_text())
        except (OSError, ValueError):
            return None

    cpu_stat = {}
    try:
        cpu_stat = {key: int(value) for key, value in
                    (line.split() for line in (scope / "cpu.stat").read_text().splitlines())}
    except (OSError, ValueError):
        pass
    try:
        procs = [int(value) for value in (scope / "cgroup.procs").read_text().split()]
    except OSError:
        procs = []
    return {"memory_peak_bytes": number("memory.peak"), "pids_peak": number("pids.peak"),
            "cpu_stat": cpu_stat, "cgroup_procs": procs}


@contextmanager
def _worker_cgroup(root):
    """Create one short-lived leaf, move workers into it, and always remove it."""
    leaf = Path(root) / f"n3-workers-{os.getpid()}-{time.time_ns()}"
    leaf.mkdir()
    try:
        yield leaf
    finally:
        kill_file = leaf / "cgroup.kill"
        if kill_file.exists():
            try:
                kill_file.write_text("1")
            except OSError:
                pass
        leaf.rmdir()


def run_parallel(config, *, cgroup_scope=None):
    """Drive P workers against a loopback address and return (batch, raw_results)."""
    workers = int(config["workers"])
    count = int(config["count"])
    if workers < 1 or count < workers:
        raise ValueError("workers must be positive and count must be at least workers")
    route = config.get("route", "/api/status")
    if route not in ("/api/status", "/core/status"):
        raise ValueError("route must be /api/status or /core/status")
    host = config["host"]
    port = int(config["port"])
    url = f"http://{host}:{port}"
    parsed = urlsplit(url)
    if parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port:
        raise ValueError("N3 parallel requires an IPv4 loopback HTTP target")
    wire = (f"GET {route} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Accept: application/json\r\nConnection: close\r\n\r\n").encode("ascii")
    procs = []
    stderr_files = []
    timeout_s = float(config.get("timeout_s", TIMEOUT_S))
    with ExitStack() as stack:
        cgroup_leaf = stack.enter_context(_worker_cgroup(cgroup_scope)) if cgroup_scope is not None else None
        cgroup_before = _cgroup_counters(cgroup_leaf) if cgroup_leaf is not None else None
        warm = stack.enter_context(_warm_peer(workers * int(config.get("warmup", 0))))
        worker_host, worker_port = host, port
        if config.get("peer") == "echo":
            echo = stack.enter_context(_echo_children(workers))
            worker_host, worker_port = echo["host"], echo["port"]
        was_enabled = gc.isenabled()
        buffers = defaultdict(bytearray)
        try:
            for worker in range(workers):
                stderr = tempfile.TemporaryFile(mode="w+b")
                stderr_files.append(stderr)
                proc = subprocess.Popen(
                    [sys.executable, "-I", str(Path(__file__).resolve()), "--worker",
                     "--parent-pid", str(os.getpid())],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr, bufsize=0)
                procs.append(proc)
                if cgroup_leaf is not None:
                    (cgroup_leaf / "cgroup.procs").write_text(str(proc.pid))
            for worker, proc in enumerate(procs):
                cfg = {"host": worker_host, "port": worker_port,
                       "count": count // workers + (worker < count % workers),
                       "wire": base64.b64encode(wire).decode("ascii"),
                       "timeout_s": timeout_s, "parent_pid": os.getpid(),
                       "warmup": config.get("warmup", 0), "gc": config.get("gc", "frozen")}
                cfg["warm"] = warm
                proc.stdin.write(json.dumps(cfg, separators=(",", ":")).encode() + b"\n")
                proc.stdin.flush()
            _receive(procs, buffers, "ARMED", _parent_deadline(timeout_s))
            parent_usage_before = resource.getrusage(resource.RUSAGE_SELF)
            parent_events = []
            parent_callback = _gc_record(parent_events)
            freeze_parent = config.get("gc", "frozen") == "frozen" and config.get("freeze_parent_gc", True)
            if freeze_parent:
                gc.collect()
                gc.freeze()
                gc.disable()
            elif config.get("gc", "frozen") == "enabled":
                gc.callbacks.append(parent_callback)
            release_ns = None
            try:
                for proc in procs:
                    proc.stdin.write(b'{"op":"G1"}\n')
                    proc.stdin.flush()
                _receive(procs, buffers, "CONNECTED", _parent_deadline(timeout_s))
                before_hold = _hold_observation(cgroup_leaf) if config.get("hold_ms", 0) else None
                hold_started = now_ns()
                if config.get("hold_ms", 0):
                    time.sleep(int(config["hold_ms"]) / 1000)
                hold_elapsed_ms = _offset_ms(hold_started, now_ns())
                after_hold = _hold_observation(cgroup_leaf) if before_hold is not None else None
                release_ns = now_ns()
                for proc in procs:
                    proc.stdin.write(b'{"op":"G2"}\n')
                    proc.stdin.flush()
                result_messages = _receive(
                    procs, buffers, "RESULT", release_ns +
                    int(max(PARENT_STAGE_TIMEOUT_S, timeout_s + 5.0) * 1e9))
                results = [result_messages[proc] for proc in procs]
                for proc in procs:
                    if proc.wait(timeout=3) != 0:
                        raise RuntimeError("worker exited unsuccessfully")
                parent_usage_after = resource.getrusage(resource.RUSAGE_SELF)
                cgroup_after = _cgroup_counters(cgroup_leaf) if cgroup_leaf is not None else None
                legacy = _load_legacy(config.get("source", PROJECT_ROOT))
                scans = config.get("scans") or legacy.MarkerScan("n3-parallel-loopback-only")
                batch = merge_results(results, release_ns, scans, legacy)
                batch["route"] = route
                if config.get("gc", "frozen") == "enabled":
                    batch["gc_events"] = parent_events
                    batch["gc_events_by_worker"] = [result["gc_events"] for result in results]
                if before_hold is not None:
                    batch["hold_observation"] = {"before": before_hold, "after": after_hold,
                                                 "elapsed_ms": hold_elapsed_ms}
                batch["barrier"]["hold_ms"] = int(config.get("hold_ms", 0))
                batch["barrier"]["hold_elapsed_ms"] = hold_elapsed_ms if before_hold is not None else None
                batch["client_cpu_ms"]["parent"] = _rusage_ms(parent_usage_after) - _rusage_ms(parent_usage_before)
                batch["worker_pids"] = [result["pid"] for result in results]
                batch["peer"] = config.get("peer", "aiosd")
                batch["system_under_test_exercised"] = config.get("peer", "aiosd") != "echo"
                batch["gc_scope"] = (
                    "workers-only; in-process target excluded" if not freeze_parent
                    else "workers-and-parent; target must be a separate process"
                )
                if cgroup_leaf is not None:
                    batch["client_cgroup"] = {"path": str(cgroup_leaf), "before": cgroup_before,
                                              "after": cgroup_after, "cleaned_up": True}
                return batch, results
            except Exception as exc:
                if release_ns is None:
                    for proc in procs:
                        if proc.poll() is None:
                            try:
                                proc.stdin.write(b'{"op":"G2"}\n')
                                proc.stdin.flush()
                            except OSError:
                                pass
                diagnostics = []
                for stream in stderr_files:
                    stream.seek(0)
                    diagnostics.append(stream.read().decode(errors="replace")[-2000:])
                detail = " | ".join(value for value in diagnostics if value)
                raise RuntimeError("worker_failed: " + detail) from exc
            finally:
                if freeze_parent:
                    gc.unfreeze()
                    if was_enabled:
                        gc.enable()
                elif parent_callback is not None and parent_callback in gc.callbacks:
                    gc.callbacks.remove(parent_callback)
        finally:
            _stop_workers(procs)
            for stream in stderr_files:
                stream.close()


def _time_namespace(pid):
    try:
        return os.stat(f"/proc/{pid}/ns/time").st_ino
    except OSError:
        return None


def _clock_child():
    for line in sys.stdin:
        request = json.loads(line)
        t2 = now_ns()
        _write_message(sys.stdout, {"seq": request["seq"], "t2": t2, "t3": now_ns()})
    return 0


def clock_handshake(rounds=2000):
    if rounds < 1:
        raise ValueError("rounds must be positive")
    samples = []
    children = []
    info = time.get_clock_info("perf_counter")
    namespaces = [_time_namespace("self"), _time_namespace(1)]
    try:
        for child_index in range(2):
            proc = subprocess.Popen([sys.executable, "-I", str(Path(__file__).resolve()), "--clock-child",
                                     "--parent-pid", str(os.getpid())],
                                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
            children.append(proc)
            namespaces.append(_time_namespace(proc.pid))
            buffer = bytearray()
            for seq in range(rounds):
                t1 = now_ns()
                proc.stdin.write(json.dumps({"seq": seq}) + "\n")
                proc.stdin.flush()
                message = _read_message(proc, buffer, now_ns() + int(PARENT_STAGE_TIMEOUT_S * 1e9))
                t4 = now_ns()
                rtt = (t4 - t1) - (message["t3"] - message["t2"])
                offset = ((message["t2"] - t1) + (message["t3"] - t4)) / 2
                samples.append((child_index, rtt, offset))
            proc.stdin.close()
            if proc.wait(timeout=5) != 0:
                raise RuntimeError("clock child failed")
            proc.stdout.close()
        minimum = min(sample[1] for sample in samples)
        accepted = [sample for sample in samples if sample[1] <= minimum * 3]
        offsets = [sample[2] for sample in accepted]
        result = {
            **_diagnostic_labels("clock-handshake"),
            "rounds_per_child": rounds, "samples": len(samples), "accepted_samples": len(accepted),
            "minimum_rtt_ns": minimum, "rtt_ns": percentiles([sample[1] for sample in accepted]),
            "offset_ns": percentiles(offsets), "offset_median_ns": statistics.median(offsets),
            "offset_abs_max_ns": max(abs(value) for value in offsets),
            "implementation": info.implementation,
            "time_namespace_inodes": {"parent": namespaces[0], "pid1": namespaces[1],
                                      "children": namespaces[2:]},
            "time_namespaces_equal": bool(namespaces[0] is not None and
                                          all(value == namespaces[0] for value in namespaces[1:])),
        }
        result["pass"] = (info.implementation in ("CLOCK_MONOTONIC", "clock_gettime(CLOCK_MONOTONIC)") and
                          abs(result["offset_median_ns"]) <= 200_000 and
                          result["offset_abs_max_ns"] <= 2_000_000)
        return result
    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)


@contextmanager
def _prepare_cgroups(provided=None):
    if provided is not None:
        root = Path(provided)
        if not root.is_dir():
            raise ValueError("cgroup root does not exist")
        yield root / "workers" if (root / "workers").is_dir() else root
        return
    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))
    from benchmarks_v2.isolation import process_cgroup
    root = process_cgroup("self")
    if not root.name.endswith(".service"):
        raise RuntimeError("N3 parallel requires a systemd Delegate=yes unit or --cgroup-root")
    available = set((root / "cgroup.controllers").read_text().split())
    if {"cpu", "memory", "pids"} - available:
        raise RuntimeError("delegated cgroup lacks cpu, memory, or pids")
    if set((root / "cgroup.procs").read_text().split()) != {str(os.getpid())}:
        raise RuntimeError("benchmark coordinator must be alone in its delegated root")
    coordinator = root / "aios_self"
    workers = root / "workers"
    created_coordinator = not coordinator.exists()
    created_workers = not workers.exists()
    original_control = (root / "cgroup.subtree_control").read_text()
    coordinator.mkdir(exist_ok=True)
    workers.mkdir(exist_ok=True)
    try:
        (coordinator / "cgroup.procs").write_text(str(os.getpid()))
        (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
        yield workers
    finally:
        (root / "cgroup.procs").write_text(str(os.getpid()))
        if created_workers:
            workers.rmdir()
        if created_coordinator:
            coordinator.rmdir()
        (root / "cgroup.subtree_control").write_text(original_control)


def _sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _prepare_target(base_url, scans, fixture):
    from phase5_fixture import console_request

    def call(route):
        status, raw = console_request(base_url, route, timeout=TIMEOUT_S)
        scans.check("pages" if route in {"/", "/console/"} else "responses", raw)
        return status, raw

    status, raw = call("/api/chat/status")
    if status != 200:
        raise RuntimeError("chat status did not load")
    csrf = json.loads(raw)["csrf"]
    saved = []
    for identity in ("phase5a", "phase5b"):
        status, raw = console_request(base_url, "/api/model-profiles/save",
                                      fixture.profile(identity, model=identity), csrf, timeout=TIMEOUT_S)
        scans.check("responses", raw)
        saved.append(status)
    status, raw = console_request(base_url, "/api/model-profiles/select", {"id": "phase5a"},
                                  csrf, timeout=TIMEOUT_S)
    scans.check("responses", raw)
    if saved != [200, 200] or status != 200:
        raise RuntimeError("unavailable loopback model profile")
    for route in ("/", "/console/"):
        if call(route)[0] != 200:
            raise RuntimeError("fixture page did not load")


def run(args):
    if args.out is None:
        raise ValueError("run requires --out NEWDIR (the directory must not already exist)")
    args.out.mkdir(parents=True, exist_ok=False)
    clock = clock_handshake(args.clock_rounds)
    if not clock["pass"]:
        raise RuntimeError("clock_selftest_failed")
    legacy = _load_legacy(args.source)
    from phase5_fixture import ModelFixture
    from phase5_target import launch_target

    os.environ.update(AIOS_BACKEND="python", AIOS_ENGINEERING_ROOT=str(Path(args.source).resolve()),
                      AIOS_ENGINEERING_PYTHON=sys.executable, AIOS_ENGINEERING_ONLINE="1",
                      AIOS_MAX_CONCURRENT_JOBS="1")
    result = {
        **_diagnostic_labels("parallel-epoll"),
        "comparison_warning": "Diagnostic only. No acceptance or performance gate is applied.",
        "peer": args.peer, "route": args.route,
        "system_under_test_exercised": args.peer != "echo",
        "arguments": {key: str(value) if isinstance(value, Path) else value
                      for key, value in vars(args).items()},
        "client_identity": {"parallel_client_sha256": _sha256(__file__),
                            "gate_client_sha256": _sha256(legacy.__file__),
                            "python": sys.version, "host": list(os.uname())},
        "target_identity": None, "target_origin": {"source": str(Path(args.source).resolve()),
                                                   "aiosd": str(args.aiosd) if args.aiosd else None},
        "clock_selftest": clock, "request_timeout_seconds": args.timeout_s,
    }
    with ExitStack() as stack:
        cgroup_scope = stack.enter_context(_prepare_cgroups(args.cgroup_root))
        try:
            with launch_target(args, args.out) as target, ModelFixture() as fixture:
                result["target_identity"] = target.identity
                scans = legacy.MarkerScan(fixture.marker)
                _prepare_target(target.base_url, scans, fixture)
                url = urlsplit(target.base_url)
                config = {"source": args.source, "host": url.hostname, "port": url.port,
                          "route": args.route, "count": args.count, "workers": args.workers,
                          "gc": args.gc, "warmup": args.warmup, "hold_ms": args.hold_ms,
                          "peer": args.peer, "timeout_s": args.timeout_s, "scans": scans,
                          "freeze_parent_gc": args.target == "aiosd"}
                batch, _results = run_parallel(config, cgroup_scope=cgroup_scope)
                result["read_batches"] = [batch]
                result["client_model"] = {
                    "workers": args.workers,
                    "per_worker": [args.count // args.workers + (i < args.count % args.workers)
                                   for i in range(args.workers)],
                    "gc": args.gc, "gc_scope": batch["gc_scope"],
                    "warmup_requests": args.workers * args.warmup, "peer": args.peer,
                }
                for path in target.data_dir.rglob("*"):
                    if path.is_file() and not path.is_symlink():
                        try:
                            scans.check("artifacts", path.read_bytes())
                        except OSError:
                            pass
                result["synthetic_marker_leaks"] = scans.counts
                result["synthetic_marker_scanned_objects"] = scans.scanned
        except Exception as exc:
            result["run_error"] = "worker_failed" if isinstance(exc, RuntimeError) and str(exc).startswith("worker_failed") else type(exc).__name__
            reason = str(exc).replace(str(args.source), "<source>").replace(str(args.out), "<out>")
            if isinstance(exc, (RuntimeError, ImportError, ValueError)):
                result["run_error_reason"] = reason
    report_name = "n3_parallel_echo_floor.json" if args.peer == "echo" else "n3_parallel_stress.json"
    report = args.out / report_name
    report.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"report": str(report), "run_error": result.get("run_error"),
                      "gate_applied": False}, ensure_ascii=False))
    return 1 if "run_error" in result else 0


def _terminate(signum, _frame):
    raise SystemExit(128 + signum)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--clock-child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--echo-peer", help=argparse.SUPPRESS)
    parser.add_argument("--parent-pid", type=int, help=argparse.SUPPRESS)
    subparsers = parser.add_subparsers(dest="command")
    clock_parser = subparsers.add_parser("clock")
    clock_parser.add_argument("--rounds", type=int, default=2000)
    clock_parser.add_argument("--out", type=Path, required=True)
    run_parser = subparsers.add_parser("run")
    if str(PROJECT_ROOT / "tools") not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT / "tools"))
    from phase5_target import add_target_arguments
    add_target_arguments(run_parser)
    run_parser.set_defaults(target="aiosd")
    run_parser.add_argument("--source", type=Path, required=True)
    run_parser.add_argument("--count", type=int, default=160)
    run_parser.add_argument("--workers", type=int, default=8)
    run_parser.add_argument("--route", choices=("/api/status", "/core/status"), default="/api/status")
    run_parser.add_argument("--hold-ms", type=int, default=0)
    run_parser.add_argument("--timeout-s", type=float, default=TIMEOUT_S)
    run_parser.add_argument("--gc", choices=("frozen", "enabled"), default="frozen")
    run_parser.add_argument("--warmup", type=int, default=3)
    run_parser.add_argument("--peer", choices=("aiosd", "echo"), default="aiosd")
    run_parser.add_argument("--clock-rounds", type=int, default=2000, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.worker:
        if args.parent_pid is not None:
            _set_parent_death_signal(args.parent_pid)
        run_worker(None)
        return 0
    if args.clock_child:
        if args.parent_pid is not None:
            _set_parent_death_signal(args.parent_pid)
        return _clock_child()
    if args.echo_peer is not None:
        if args.parent_pid is None:
            parser.error("--echo-peer requires --parent-pid")
        _echo_peer(args.echo_peer, args.parent_pid)
        return 0
    if args.command == "clock":
        result = clock_handshake(args.rounds)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result))
        return 0 if result["pass"] else 2
    if args.command == "run":
        if args.count < 1 or args.workers < 1 or args.warmup < 0 or args.hold_ms < 0 or args.timeout_s <= 0:
            parser.error("invalid count/workers/warmup/hold-ms/timeout-s")
        if args.out is None:
            parser.error("run requires --out NEWDIR (the directory must not already exist)")
        if args.target == "aiosd" and args.cgroup_root is None:
            parser.error("default target aiosd requires --cgroup-root with a pre-created delegated cgroup")
        signal.signal(signal.SIGTERM, _terminate)
        return run(args)
    parser.error("a command is required")


if __name__ == "__main__":
    raise SystemExit(main())
