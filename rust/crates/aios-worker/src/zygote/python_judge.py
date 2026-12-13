"""Read-only judge template. Only the forked child runs the ticket reader."""

import os
import sys

if os.environ.pop("AIOS_ONESHOT_ROLE", None) != "judge":
    raise RuntimeError("missing judge role")
if os.environ.get("AIOS_BACKEND") != "python":
    raise RuntimeError("judge template requires the Python backend")

# Warm only trusted dependencies. No attempt path, source or workspace is
# resolved here. The runner and run_check still own both isolated suites.
import difflib
import json
import pathlib
import resource
import tempfile
import time

from aios.tool import engineering

if globals().get("_AIOS_TEMPLATE_COW") in ("prepare", "both"):
    engineering._prepare_order_suite_runner()

_JUDGE_RUNNER = compile(_AIOS_JUDGE_SOURCE, "<aios-judge>", "exec", dont_inherit=True)


def aios_resident_oneshot(ticket_path, result_path, profile, probe, sandbox):
    if profile != "judge" or probe is not None:
        os._exit(1)
    scope = {"__name__": "__main__", "_AIOS_JUDGE_MODE": "zygote_oneshot"}
    if "_AIOS_TEMPLATE_COW" in globals():
        _aios_activate_child()
        scope["_AIOS_TEMPLATE_COW"] = _AIOS_TEMPLATE_COW
    # Rust already applied the sandbox and installed the Go gate on stdin.
    # Use the cold runner's argv, rlimits, gate, receipt and timing verbatim.
    sys.argv = ["-c", result_path, ticket_path]
    try:
        exec(_JUDGE_RUNNER, scope)
    except SystemExit as exc:
        os._exit(exc.code if exc.code in (0, 1, 2) else 1)
    os._exit(1)
