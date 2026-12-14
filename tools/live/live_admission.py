"""Run a live arm through the Rust admission ledger. Linux, standard library only.

CPU (millicores) and memory (MiB) are concurrent reservations, not OS limits.
Calls are booked permanently. The executor must enforce each job's own call cap,
bound its I/O and return only data safe to retain. No provider state enters Rust.
"""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time


POLICIES = ("fifo", "drf", "edf", "fewest", "joint", "adaptive", "balanced", "joint2")
RESOURCES = ("cpu", "memory", "calls")
FIELDS = ("id", "tenant", "arrival", "duration", "deadline", *RESOURCES)
MS = 1_000_000
CLOCK = time.monotonic_ns


def _require(condition, message):
    if not condition:
        raise RuntimeError(message)


def _effective_calls(job):
    return max(1, job["calls"] - int(job.get("vec_saved_calls") or 0))


def _effective_duration(job):
    return max(1, job["duration"] - int(job.get("vec_saved_duration_ms") or 0))


def _inputs(policy, limits, jobs, timeout_s):
    if (policy not in POLICIES or len(limits) != 3
            or any(type(x) is not int or not 1 <= x <= m
                   for x, m in zip(limits, (2000, 768, 120)))):
        raise ValueError("invalid policy or capacity")
    if type(timeout_s) not in (int, float) or not 0 < timeout_s <= 600 or len(jobs) > 128:
        raise ValueError("invalid batch horizon or size")
    tasks = {}
    for j in jobs:
        if (not isinstance(j, dict) or not all(k in j for k in FIELDS)
                or any(not isinstance(j[k], str) or not j[k].isprintable()
                       or not 1 <= len(j[k].encode()) <= 128 for k in ("id", "tenant"))
                or j["id"] in tasks
                or any(type(j[k]) is not int for k in FIELDS[2:])
                or not 0 <= j["arrival"] <= j["deadline"] <= 600_000
                or not 1 <= j["duration"] <= 600_000
                or any(not 1 <= j[k] <= m for k, m in zip(RESOURCES, limits))):
            raise ValueError("invalid or duplicate job")
        row = {k: j[k] for k in FIELDS}
        for opt in ("vec_saved_calls", "vec_saved_duration_ms"):
            if opt in j:
                if type(j[opt]) is not int or j[opt] < 0:
                    raise ValueError(f"invalid {opt}")
                row[opt] = j[opt]
        tasks[j["id"]] = row
    # Reject a potentially overfull Rust window before doing billable work.
    # No Python ranking or truncation of the contenders.
    for t in {j["arrival"] for j in jobs}:
        if sum(j["arrival"] <= t <= j["deadline"] - j["duration"] for j in jobs) > 32:
            raise ValueError("more than 32 simultaneous contenders")
    return tasks


@contextmanager
def _controller(executable, policy, limits):
    binary = Path(executable).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="aios-live-", dir="/tmp") as folder:
        path = os.path.join(folder, "admit")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(path)
            os.chmod(path, 0o600)
            listener.listen(1)
            listener.settimeout(5)
            cmd = [binary, path, policy, json.dumps(limits), str(os.getpid())]
            with subprocess.Popen(cmd, env={}, stdin=subprocess.DEVNULL,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as child:
                try:
                    with listener.accept()[0] as conn:
                        peer = struct.unpack("3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                        _require(peer == (child.pid, os.geteuid(), os.getegid())
                                 and os.path.samefile(binary, f"/proc/{child.pid}/exe"),
                                 "unexpected scheduler process")
                        listener.close()
                        os.unlink(path)
                        conn.settimeout(5)
                        with conn.makefile("rwb") as channel:
                            yield child.pid, channel
                    _require(child.wait(timeout=5) == 0, "scheduler did not exit cleanly")
                finally:
                    if child.poll() is None:
                        child.kill()


def _decision(channel, pid, policy, free, long_calls, request):
    began = CLOCK()
    data = json.dumps(request, ensure_ascii=False, separators=(",", ":")).encode() + b"\n"
    _require(len(data) <= 65536, "oversized Rust request")
    channel.write(data)
    channel.flush()
    raw = channel.readline(65536)
    _require(raw.endswith(b"\n"), "missing or truncated Rust reply")
    reply = json.loads(raw)
    _require(reply["pid"] == pid and reply["policy"] == policy
             and reply["free"] == free and reply["long_calls"] == long_calls,
             "Rust scheduler identity or capacity mismatch")
    take = reply["take"]
    _require(isinstance(take, list) and len(set(take)) == len(take), "invalid Rust batch")
    ready = {j["id"]: j for j in request["ready"]}
    left = free.copy()
    for key in take:
        _require(key in ready, "unavailable job selected")
        j = ready[key]
        _require(j["arrival"] <= request["now"] <= j["deadline"] - _effective_duration(j),
                 "job selected outside its feasible window")
        left = [
            x - (_effective_calls(j) if k == "calls" else j[k])
            for x, k in zip(left, RESOURCES)
        ]
        _require(min(left) >= 0, "admission capacity exceeded")
    return dict(request=request, reply=reply, decision_ns=CLOCK() - began, free_after=left)


def _invoke(execute, job, origin):
    start = CLOCK() - origin
    try:
        result = execute(dict(job))
    except Exception as exc:
        # Exception messages may include request headers or prompt data.
        return start, CLOCK() - origin, None, type(exc).__name__
    end = CLOCK() - origin
    if not isinstance(result, dict) or type(result.get("verified")) is not bool:
        return start, end, None, "invalid_result"
    return start, end, result, None if result["verified"] else "verification"


def _rejected(reason):
    return dict(status="not_admitted", reason=reason, admitted=False, verified=False,
                on_time=False, start_ns=None, end_ns=None, result=None)


def _summarize(tasks, results, events, limits):
    _require(tasks.keys() == results.keys(), "incomplete denominator")
    booked = [i for i, row in results.items() if row["admitted"]]
    charged = sum(_effective_calls(tasks[i]) for i in booked)
    remaining = limits[2] - charged
    taken = [i for e in events for i in e["reply"]["take"]]
    settled = [i for e in events for i in e["request"]["reports"]]
    _require(sorted(booked) == sorted(taken) == sorted(settled) and remaining >= 0
             and events[-1]["free_after"] == [*limits[:2], remaining],
             "final admission ledger did not reconcile")
    counts = {name: sum(r["status"] == name for r in results.values())
              for name in ("not_admitted", "failed", "late", "on_time")}
    _require(sum(counts.values()) == len(tasks), "non-exclusive outcomes")
    summary = dict(total=len(tasks), admitted=len(booked), **counts,
                   verified=counts["on_time"] + counts["late"],
                   reserved_calls=charged, remaining_calls=remaining)
    conservation = dict(checked=True, admitted=len(taken), settled=len(settled),
                        reserved_calls=charged, final_free=events[-1]["free_after"])
    return summary, conservation


def run_batch(executable: Path, policy: str, limits: tuple, jobs: list[dict],
              execute, timeout_s=180, same_info: bool = False) -> dict:
    """Times are relative to arm start, in ms on input and ns on receipts.

    timeout_s stops admission. Drain in-flight callbacks to their actual end,
    including failed and late results. A protocol failure aborts without replay.
    """
    tasks = _inputs(policy, limits, jobs, timeout_s)
    originals = {j["id"]: dict(j) for j in jobs}
    pending = tasks.copy()
    active, results, events = {}, {}, []
    booked = set()
    cutoff = int(timeout_s * 1e9)
    with _controller(executable, policy, limits) as (pid, channel), \
            ThreadPoolExecutor(max_workers=max(1, len(tasks))) as pool:
        origin = CLOCK()
        while True:
            reports = {}
            for key, future in list(active.items()):
                if not future.done():
                    continue
                start, end, value, reason = future.result()
                del active[key]
                valid = reason is None
                on_time = valid and end <= tasks[key]["deadline"] * MS
                status = ("on_time" if on_time else "late") if valid else "failed"
                results[key] = dict(status=status, reason=reason, admitted=True, verified=valid,
                                    on_time=on_time, start_ns=start, end_ns=end, result=value)
                reports[key] = dict(end_ns=end, verified=valid)
            elapsed = CLOCK() - origin
            now = elapsed // MS
            _require(now <= 600_000, "Rust ledger time horizon exceeded")
            free = [limits[i] - sum(tasks[k][field] for k in active)
                    for i, field in enumerate(("cpu", "memory"))]
            free.append(limits[2] - sum(_effective_calls(tasks[k]) for k in booked))
            long_calls = sum(tasks[k]["calls"] for k in booked if tasks[k]["calls"] >= 3)
            ready = []
            for key, j in list(pending.items()):
                if elapsed >= cutoff:
                    results[key] = _rejected("timeout")
                elif j["arrival"] > now:
                    continue
                elif now + max(1, j["duration"] - int(j.get("vec_saved_duration_ms") or 0)) > j["deadline"]:
                    results[key] = _rejected("slack")
                else:
                    ready.append(j)
                    continue
                del pending[key]
            request = dict(now=now, ready=ready, running=list(active), reports=reports)
            if same_info:
                request["same_info"] = True
            event = _decision(channel, pid, policy, free, long_calls, request)
            events.append(event)
            for key in event["reply"]["take"]:
                del pending[key]
                booked.add(key)
                active[key] = pool.submit(_invoke, execute, originals[key], origin)
            for j in ready:
                key = j["id"]
                if key in pending and (_effective_calls(j) > event["free_after"][2] or not active):
                    del pending[key]
                    results[key] = _rejected("budget" if _effective_calls(j) > event["free_after"][2] else "policy")
            if not active and not pending:
                break
            wake = min((j["arrival"] * MS for j in pending.values() if j["arrival"] > now),
                       default=cutoff)
            delay = max(0, (origin + min(wake, cutoff) - CLOCK()) / 1e9)
            if active:
                wait(active.values(), timeout=delay if pending else None, return_when=FIRST_COMPLETED)
            else:
                time.sleep(delay)
        elapsed = CLOCK() - origin
    summary, conservation = _summarize(tasks, results, events, limits)
    return dict(policy=policy, pid=pid, limits=list(limits), elapsed_ns=elapsed,
                events=events, results=results, summary=summary, conservation=conservation)
