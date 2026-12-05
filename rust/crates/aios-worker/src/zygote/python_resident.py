"""Bounded Python resident comparator loaded only by the dedicated Zygote executable."""

import json
import os
import socket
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
