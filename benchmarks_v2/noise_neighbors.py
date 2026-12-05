"""Compare bounded urgent batches while two local co-tenants consume resources."""

from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from threading import Event, Thread
import selectors
import statistics
import subprocess
import sys
import time
import os

from frameworks import batch, preload
from isolation import process_cgroup, tree_pss


SLO_NS = 200_000_000


def _checksum(name):
    block = (name.encode() + b"|runtime-trace") * 512
    for _ in range(160):
        block = sha256(block).digest() + block[32:]
    return sha256(block).hexdigest()


def _pressure():
    memory = bytearray(32 * 2**20)
    for i in range(0, len(memory), 4096):
        memory[i] = 127
    print("ready", flush=True)
    if sys.stdin.buffer.read(1) != b"G":
        return
    stop = Event()

    def wait_for_release():
        os.read(sys.stdin.fileno(), 1)
        stop.set()

    Thread(target=wait_for_release, daemon=True).start()
    started = time.monotonic()
    completed = 0
    while not stop.is_set() and time.monotonic() - started < 4:
        _checksum("background")
        completed += 1
    print(completed, flush=True)


def measure(runtime):
    preload(runtime)
    pressure = []
    try:
        for _ in range(2):
            pressure.append(subprocess.Popen(
                [sys.executable, "-B", str(Path(__file__).resolve())],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            ))
        with selectors.DefaultSelector() as ready:
            for process in pressure:
                ready.register(process.stdout, selectors.EVENT_READ)
            while ready.get_map():
                if not (events := ready.select(timeout=5)):
                    raise TimeoutError("Bounded co-tenant did not initialize")
                for key, _ in events:
                    if key.fileobj.readline() != b"ready\n":
                        raise RuntimeError("Bounded co-tenant failed initialization")
                    ready.unregister(key.fileobj)

        jobs = [f"urgent-{index:02}" for index in range(16)]
        reference = {name: _checksum(name) for name in jobs}
        with ProcessPoolExecutor(max_workers=4, mp_context=get_context("spawn")) as pool:
            # Check process worker startup before releasing the loaded batch.
            pool.submit(_checksum, "preflight").result(timeout=5)
            for process in pressure:
                process.stdin.write(b"G")
                process.stdin.flush()
            released = time.perf_counter_ns()

            def execute(name):
                checksum = pool.submit(_checksum, name).result(timeout=10)
                return {"checksum": checksum, "completed_ns": time.perf_counter_ns() - released}

            result = batch(runtime, jobs, execute)
            pss = tree_pss([process_cgroup("self")])
            for process in pressure:
                if process.poll() is None:
                    try:
                        process.stdin.write(b"T")
                        process.stdin.flush()
                    except BrokenPipeError:
                        pass
        if set(result) != set(reference) or any(row["checksum"] != reference[name] for name, row in result.items()):
            raise ValueError("Batch did not return the expected result for all 16 urgent jobs")
        latencies = [result[name]["completed_ns"] for name in jobs]
        hit_counts = [sum(value <= SLO_NS for value in latencies[index::4]) for index in range(4)]
        throughput = []
        for process in pressure:
            if process.wait(timeout=5) != 0:
                raise RuntimeError("Bounded co-tenant failed")
            throughput.append(int(process.stdout.readline()))
        return {
            "latency_ns": statistics.median(latencies),
            "urgent_completion_ns": dict(zip(jobs, latencies, strict=True)),
            "slo_ns": SLO_NS,
            "urgent_slo_hits": sum(hit_counts),
            "urgent_slo_jobs": len(latencies),
            "jain_index": sum(hit_counts)**2 / (4 * sum(value**2 for value in hit_counts)) if any(hit_counts) else None,
            "jain_basis": "SLO completions across four equal-demand urgent tenants",
            "background_workloads_completed": throughput,
            **pss,
        }
    finally:
        for process in pressure:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdin.close()
            process.stdout.close()


if __name__ == "__main__":
    _pressure()
