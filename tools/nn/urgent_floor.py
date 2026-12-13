#!/usr/bin/env python3
"""B2 diagnostic without background processes or PSI. Never a scored B2 arm.

Keep the original workload, native workflow, worker count and callback boundary.
Report CPU demand for this execution. It can change with code or CPU placement.
"""

import argparse
from concurrent.futures import ProcessPoolExecutor
import hashlib
import json
from multiprocessing import get_context
import os
from pathlib import Path
import statistics
import sys
import time


JOBS = [f"urgent-{i:02}" for i in range(16)]
WORKERS = 4
SLO_NS = 200_000_000
ROUNDS = 12_000
CPU_COUNT = 2


def timed_checksum(name, rounds):
    from noise_neighbors import _checksum

    started = time.perf_counter_ns()
    cpu_start = time.process_time_ns()
    value = _checksum(name, rounds)
    cpu_ns = time.process_time_ns() - cpu_start
    finished = time.perf_counter_ns()
    return {"name": name, "checksum": value, "pid": os.getpid(),
            "affinity": sorted(os.sched_getaffinity(0)), "started_ns": started,
            "finished_ns": finished, "process_cpu_ns": cpu_ns}


def summarize(row):
    """Validate all 16 receipts before computing the per-batch nearest rank."""
    tasks = row["tasks"]
    if set(tasks) != set(JOBS) or set(row["reference"]) != set(JOBS):
        raise ValueError("missing or additional job")
    if len(set(row["shared_cpu_affinity"])) != CPU_COUNT:
        raise ValueError("wrong CPU count")
    workers = set(row["warm_pids"])
    if len(workers) != WORKERS:
        raise ValueError("missing prewarmed worker")
    for name in JOBS:
        task = tasks[name]
        ref = row["reference"][name]
        if task["name"] != name or ref["name"] != name or task["checksum"] != ref["checksum"]:
            raise ValueError(f"incorrect checksum for {name}")
        if task["pid"] not in workers or task["affinity"] != row["shared_cpu_affinity"]:
            raise ValueError(f"wrong process or affinity for {name}")
        if not (row["released_ns"] <= task["submitted_ns"] <= task["started_ns"]
                <= task["finished_ns"] <= task["callback_ns"] <= row["workflow_return_ns"]):
            raise ValueError(f"invalid timing for {name}")
        if task["process_cpu_ns"] <= 0 or ref["process_cpu_ns"] <= 0:
            raise ValueError(f"missing CPU measurement for {name}")
        task.update(
            release_to_submit_ns=task["submitted_ns"] - row["released_ns"],
            submit_to_start_ns=task["started_ns"] - task["submitted_ns"],
            worker_wall_ns=task["finished_ns"] - task["started_ns"],
            return_to_callback_ns=task["callback_ns"] - task["finished_ns"],
        )
    times = {name: tasks[name]["callback_ns"] - row["released_ns"] for name in JOBS}
    cpu = sum(task["process_cpu_ns"] for task in tasks.values())
    tenants = [sum(times[name] <= SLO_NS for name in JOBS[i::4]) for i in range(4)]
    # ceil(.95 * 16) = 16. This capacity bound is conditional on observed CPU
    # demand, not a lower bound across algorithms, processors or placements.
    return {
        "urgent_completion_ns": times, "p95_ns": max(times.values()),
        "verified_batch_ns": row["workflow_return_ns"] - row["released_ns"],
        "urgent_slo_hits": sum(tenants), "urgent_slo_jobs": len(times),
        "jain_index": sum(tenants)**2 / (4 * sum(v**2 for v in tenants)) if any(tenants) else None,
        "checksum_cpu_ns": cpu, "cpu_budget_ns": CPU_COUNT * SLO_NS,
        "compute_only_ns_at_measured_cpu": (cpu + CPU_COUNT - 1) // CPU_COUNT,
        "cpu_budget_ratio": cpu / (CPU_COUNT * SLO_NS),
    }


def cpu_stat(scope):
    return {key: int(value) for key, value in
            (line.split() for line in (scope / "cpu.stat").read_text().splitlines())}


def measure(row, scope):
    from noise_neighbors import _warm_process, batch

    # As in noise_neighbors.measure, compute references outside the measured
    # window. Never pass the reference answers to the spawned workers.
    row["reference"] = {name: timed_checksum(name, ROUNDS) for name in JOBS}
    with ProcessPoolExecutor(max_workers=WORKERS, mp_context=get_context("spawn")) as pool:
        for _ in range(3):
            warm = [pool.submit(_warm_process) for _ in range(WORKERS)]
            row["warm_pids"] = [future.result(timeout=5) for future in warm]
            if len(set(row["warm_pids"])) == WORKERS:
                break
        else:
            raise RuntimeError("four distinct workers did not warm up")

        tasks = {}
        row["tasks"] = tasks

        def execute(name):
            submitted = time.perf_counter_ns()
            task = pool.submit(timed_checksum, name, ROUNDS).result(timeout=10)
            callback = time.perf_counter_ns()
            # Retain timing locally so the workflow checkpoints the same
            # checksum and callback fields as a normal B2 execution.
            tasks[name] = dict(task, submitted_ns=submitted, callback_ns=callback)
            return {"checksum": task["checksum"], "completed_ns": callback - row["released_ns"]}

        wal = {}
        row["cpu_stat_before"] = cpu_stat(scope)
        row["released_ns"] = time.perf_counter_ns()
        result = batch("aios", JOBS, execute, checkpoint_metrics=wal)
        row["workflow_return_ns"] = time.perf_counter_ns()
        row["cpu_stat_after"] = cpu_stat(scope)
        row["group_commit"] = wal
        if set(result) != set(JOBS) or any(
            result[name]["checksum"] != row["reference"][name]["checksum"]
            or result[name]["completed_ns"] != tasks[name]["callback_ns"] - row["released_ns"]
            for name in JOBS
        ):
            raise ValueError("workflow did not preserve the verified callbacks")
    row.update(summarize(row))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        print(json.dumps(value, allow_nan=False, sort_keys=True), file=stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", required=True, type=Path)
    parser.add_argument("--artifacts", required=True, type=Path)
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--batches", default=3, type=int, choices=range(1, 9))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    if any(args.out.iterdir()):
        parser.error("output directory must be empty")
    src = args.source_root.resolve()
    bench = src / "benchmarks_v2"
    artifacts = args.artifacts.resolve()
    sys.path[:0] = [str(bench), str(artifacts), str(src)]
    os.environ.pop("AIOS_NN_DISABLE", None)
    os.environ.update(AIOS_BENCH_V3="1", AIOS_BENCH_V0_COMPAT="0",
                      OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    import noise_neighbors as noise
    import frameworks

    if (noise.V3_CHECKSUM_ROUNDS, noise.V3_SHARED_CPUS, noise.SLO_NS) != (ROUNDS, CPU_COUNT, SLO_NS):
        raise RuntimeError("B2 parameters have changed")
    noise.preload("aios")
    import _aios_native

    sources = [Path(module.__file__).resolve() for module in (noise, frameworks, _aios_native)]
    if sources != [bench / "noise_neighbors.py", bench / "frameworks.py", artifacts / "_aios_native.so"]:
        raise RuntimeError("unexpected B2 module or extension path")
    cpus = sorted(os.sched_getaffinity(0))[:CPU_COUNT]
    if len(cpus) != CPU_COUNT:
        raise RuntimeError("two logical CPUs are required")
    os.sched_setaffinity(0, cpus)
    scope = noise.process_cgroup("self")
    quota = (scope / "cpu.max").read_text().split()
    if quota != ["200000", "100000"]:
        raise RuntimeError(f"expected B2 cpu.max 200000 100000, got {quota}")
    identity = {
        "label": args.label, "kind": "diagnostic", "scored_b2": False,
        "runtime": "aios", "python": sys.version, "executable": sys.executable,
        "background": 0, "psi_watcher": False, "background_throughput": None,
        "jobs": len(JOBS), "rounds": ROUNDS, "workers": WORKERS, "slo_ns": SLO_NS,
        "shared_cpu_affinity": cpus, "cgroup": str(scope), "cpu_max": " ".join(quota),
        "requested_batches": args.batches, "timing_endpoint": "common release to checksum callback",
        "sha256": {str(path): digest(path) for path in [Path(__file__).resolve(), *sources]},
    }
    write_json(args.out / "identity.json", identity)
    rows = []
    with (args.out / "raw_samples.jsonl").open("x", encoding="utf-8") as raw:
        for i in range(args.batches):
            row = {"batch": i, "shared_cpu_affinity": cpus, "status": "failed"}
            try:
                measure(row, scope)
                row["status"] = "measured"
                rows.append(row)
            except BaseException as exc:
                row["error"] = repr(exc)
                raise
            finally:
                print(json.dumps(row, allow_nan=False, sort_keys=True), file=raw, flush=True)
    summary = {
        "label": args.label, "kind": "diagnostic", "scored_b2": False,
        "batches": len(rows), "urgent_slo_jobs": len(rows) * len(JOBS),
        "urgent_slo_hits": sum(row["urgent_slo_hits"] for row in rows),
        "p95_ns_by_batch": [row["p95_ns"] for row in rows],
        "median_p95_ns": statistics.median(row["p95_ns"] for row in rows),
        "min_checksum_cpu_ns": min(row["checksum_cpu_ns"] for row in rows),
        "median_checksum_cpu_ns": statistics.median(row["checksum_cpu_ns"] for row in rows),
        "cpu_budget_ns_per_batch": SLO_NS * CPU_COUNT,
        "median_cpu_budget_ratio": statistics.median(row["cpu_budget_ratio"] for row in rows),
        "median_compute_only_ns_at_measured_cpu": statistics.median(
            row["compute_only_ns_at_measured_cpu"] for row in rows),
        "raw_sha256": digest(args.out / "raw_samples.jsonl"),
        "identity_sha256": digest(args.out / "identity.json"),
    }
    write_json(args.out / "result.json", summary)
    print(json.dumps(summary, sort_keys=True), flush=True)
    print(f"diagnostic directory: {args.out}", flush=True)


if __name__ == "__main__":
    main()
