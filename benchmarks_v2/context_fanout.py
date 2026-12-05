"""Run identical context consumers with native references or full payload delivery."""

from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
import statistics
import time

from frameworks import batch, preload
from isolation import process_cgroup, tree_pss


_RETAINED = []


def _consume_bytes(payload):
    # Keep completed reads resident until the same point in each arm.
    _RETAINED.append(payload)
    return sha256(payload).hexdigest()


def _consume_ref(location, context_id, agent_name):
    from _aios_native import NativeContextStore

    store = NativeContextStore(location, 16 * 2**20, 64, True)
    return _consume_bytes(store.get(context_id, agent_name))


def measure(runtime, consumers, payload_bytes):
    preload(runtime)
    body = Random(42).randbytes(payload_bytes)
    expected = sha256(body).hexdigest()
    jobs = [f"reader-{index:02}" for index in range(consumers)]
    with TemporaryDirectory(prefix="aios-context-") as scratch, ProcessPoolExecutor(
        max_workers=min(consumers, 8), mp_context=get_context("spawn"),
    ) as pool:
        denied = None
        root = Path(scratch) / "context"
        if runtime == "aios":
            from _aios_native import NativeContextStore

            store = NativeContextStore(root, 16 * 2**20, 64, True)
            context_id = store.put("publisher", body, jobs, [])
            try:
                store.get(context_id, "unregistered-reader")
            except PermissionError:
                denied = True
            else:
                raise RuntimeError("Native context store exposed the fixture to an unauthorized reader")

        released = time.perf_counter_ns()

        def execute(name):
            if runtime == "aios":
                digest = pool.submit(_consume_ref, root, context_id, name).result(timeout=30)
            else:
                digest = pool.submit(_consume_bytes, body).result(timeout=30)
            return {"digest": digest, "completed_ns": time.perf_counter_ns() - released}

        results = batch(runtime, jobs, execute)
        pss = tree_pss([process_cgroup("self")])
    if set(results) != set(jobs) or any(answer["digest"] != expected for answer in results.values()):
        raise ValueError("Context readers did not all receive the exact source bytes")
    latency = [result["completed_ns"] for result in results.values()]
    return {
        "latency_ns": statistics.median(latency),
        "completion_latency_ns": latency,
        "context_sha256": expected,
        "acl_denied": denied,
        "application_payload_argument_bytes": 0 if runtime == "aios" else consumers * payload_bytes,
        "ipc_wire_bytes": None,
        "mechanism": "persistent NativeContextStore reference read" if runtime == "aios" else "Python process payload",
        **pss,
    }
