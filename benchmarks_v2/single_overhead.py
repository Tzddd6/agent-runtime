"""A6: native isolated one-shot execution versus a bare Python child."""

from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import subprocess
import sys
import time

from isolation import process_cgroup, tree_pss
from sandbox_density import EXPECTED, REFERENCE_WORKER, REQUEST


def _native(artifacts):
    from _aios_native import NativeExecutor

    scope = process_cgroup("self")
    coordinator = scope / "coordinator"
    coordinator.mkdir()
    (coordinator / "cgroup.procs").write_text(str(os.getpid()))
    (scope / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    attempts = scope / "attempts"
    attempts.mkdir()
    (attempts / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    with TemporaryDirectory(prefix="aios-a6-") as scratch:
        executor = NativeExecutor(
            str(attempts), sys.executable, os.environ["AIOS_BENCH_SOURCE"],
            str(artifacts / "aios-worker"), "rust", os.environ["PATH"],
        )
        try:
            path = Path(scratch) / "attempt"
            launch = {"id": "bounded-job", "agent": "a6-agent", "operation": "text.stats",
                      "parameters": REQUEST["params"], "timeout": 10}
            limits = {"cpu_milli": 1000, "memory_bytes": 32 * 2**20, "pids": 16}
            started = time.perf_counter_ns()
            handle = executor.launch(launch, str(path), limits)
            try:
                status = handle.wait(10)
                ready = time.perf_counter_ns()
                raw = json.loads((path / "result.json").read_text(encoding="utf-8"))
                if status != 0 or raw.get("result") != EXPECTED:
                    raise RuntimeError("Native one-shot result did not match the fixture")
            finally:
                _, _, usage = handle.cleanup()
            teardown = time.perf_counter_ns()
            return {
                "latency_ns": ready - started, "warmdown_inclusive_ns": teardown - started,
                "native_enforcement": handle.enforcement, "one_shot_usage": usage,
                "tool_result": EXPECTED, **tree_pss([scope]),
            }
        finally:
            executor.close()


def measure(runtime, artifacts):
    if runtime == "aios":
        return _native(artifacts)
    wire = json.dumps(REQUEST).encode() + b'\n{"op":"shutdown"}\n'
    started = time.perf_counter_ns()
    result = subprocess.run(
        [sys.executable, "-B", str(REFERENCE_WORKER)], input=wire, capture_output=True, check=True, timeout=10,
    )
    elapsed = time.perf_counter_ns() - started
    if json.loads(result.stdout.splitlines()[0]).get("result") != EXPECTED:
        raise RuntimeError("Bare child did not return the fixture result")
    return {
        "latency_ns": elapsed, "native_enforcement": None, "tool_result": EXPECTED,
        **tree_pss([process_cgroup("self")]),
    }
