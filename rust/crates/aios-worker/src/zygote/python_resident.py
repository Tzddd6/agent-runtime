"""Bounded Python resident comparator loaded only by the dedicated Zygote executable."""

import json
import os
import socket
import sys
import time

from aios.tool.worker import execute

_FRAME_LIMIT = 2 * 1024 * 1024
_OPERATIONS = {"math.calculate", "text.stats"}

# Exercise imports and the same bounded dispatch later called by the child.
assert execute("math.calculate", {"expression": "2+2"})["result"] == 4


def aios_resident_serve(descriptor, sandbox):
    report = json.loads(sandbox)
    with socket.socket(fileno=os.dup(descriptor)) as channel:
        with channel.makefile("rb") as reader:
            while frame := reader.readline(_FRAME_LIMIT + 1):
                if len(frame) > _FRAME_LIMIT:
                    return
                try:
                    req = json.loads(frame)
                    op = req.get("op")
                    if op == "ping":
                        response = {"ok": True, "pid": os.getpid(), "ts": time.time()}
                    elif op == "shutdown":
                        response = {"ok": True, "bye": True}
                    elif op == "exec" and req.get("operation") in _OPERATIONS:
                        params = req.get("params") or {}
                        if not isinstance(params, dict):
                            raise ValueError("Operation parameters must be an object")
                        response = {
                            "ok": True, "pid": os.getpid(),
                            "result": execute(req["operation"], params),
                        }
                    else:
                        raise ValueError("Unsupported isolated Python resident request")
                except (TypeError, ValueError, KeyError, AttributeError) as error:
                    op = None
                    response = {"ok": False, "error": f"{type(error).__name__}: {error}"}
                response["sandbox"] = report
                channel.sendall(json.dumps(response, ensure_ascii=False).encode() + b"\n")
                if op == "shutdown":
                    return


def _oneshot_fds():
    # listdir opens its own transient FD. Probe every candidate again after
    # enumeration so an inherited non-stdio descriptor cannot be hidden.
    live = []
    for fd in map(int, os.listdir("/proc/self/fd")):
        try:
            os.fstat(fd)
        except OSError as exc:
            if exc.errno != 9:  # EBADF
                raise
        else:
            live.append(fd)
    return sorted(live)


def _oneshot_write_result(path, document):
    payload = json.dumps(document, ensure_ascii=False).encode("utf-8")
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("short result write")
            view = view[written:]
    finally:
        os.close(descriptor)


def aios_resident_oneshot(ticket_path, result_path, profile, probe, sandbox):
    """Execute one fork child after fd hygiene; never return to the zygote loop."""
    if os.read(0, 1) != b"G":
        os._exit(2)
    task_id = ""
    try:
        descriptor = os.open(ticket_path, os.O_RDONLY)
        try:
            chunks = []
            remaining = 1024 * 1024 + 1
            while remaining:
                chunk = os.read(descriptor, min(remaining, 65536))
                if not chunk:
                    break
                chunks.append(chunk)
                remaining -= len(chunk)
            raw = b"".join(chunks)
        finally:
            os.close(descriptor)
        if len(raw) > 1024 * 1024:
            raise ValueError("ticket payload exceeds 1 MiB")
        os.unlink(ticket_path)
        document = json.loads(raw)
        task_id = document.get("id", "") if isinstance(document, dict) else ""
        if probe == "ping":
            print("oneshot-stdout", file=sys.stdout, flush=True)
            print("oneshot-stderr", file=sys.stderr, flush=True)
            with open("/proc/self/cgroup", "r", encoding="utf-8") as handle:
                cgroup = handle.read().strip()
            result = {
                "pid": os.getpid(),
                "fds": _oneshot_fds(),
                "profile": profile,
                "cgroup": cgroup,
            }
        elif probe == "fail":
            _oneshot_write_result(
                result_path, {"task_id": task_id, "error": "Isolated operation failed"}
            )
            os._exit(1)
        elif probe == "hang":
            while True:
                time.sleep(3600)
        else:
            operation = document.get("operation")
            params = document.get("parameters") or {}
            if operation not in _OPERATIONS or not isinstance(params, dict):
                raise ValueError("Unsupported experimental one-shot operation")
            result = execute(operation, params)
        response = {"task_id": task_id, "result": result, "sandbox": json.loads(sandbox)}
        _oneshot_write_result(result_path, response)
        os._exit(0)
    except Exception:
        try:
            _oneshot_write_result(
                result_path, {"task_id": task_id, "error": "Isolated operation failed"}
            )
        finally:
            os._exit(1)
