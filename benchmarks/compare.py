#!/usr/bin/env python3
"""Paired offline benchmark against Python WorkflowEngine or another Rust binary."""
import argparse
from datetime import datetime, timezone
import importlib.util
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PYTHON_PROJECT = Path(os.environ.get("AIOS_REFERENCE_ROOT", ROOT.parent / "agent-runtime" / "aios-proj3")).resolve()
BASELINE = PYTHON_PROJECT / "benchmarks" / "cross_runtime"
FIXTURE = BASELINE / "verify_workload.py"
BINARY = ROOT / "target" / "release" / "rust-runtime"


def baseline_module():
    spec = importlib.util.spec_from_file_location("python_baseline", BASELINE / "bench.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_python(jobs, slots, arrival, persistent, fixed_tools=False):
    baseline = baseline_module()

    if fixed_tools:
        values = {node: value for kind in baseline.DEADLINES for node, value in baseline.expected(kind).items()}
        baseline.work = values.__getitem__

    class PythonBackend(baseline.NativeBackend):
        def __init__(self, slots):
            super().__init__(slots)
            self.temp_checkpoint = tempfile.TemporaryDirectory(prefix="python-checkpoints-") if persistent else None
            self.kernel.workflow_engine.checkpoint_dir = (
                self.temp_checkpoint.name if self.temp_checkpoint else None
            )

        def close(self):
            try:
                super().close()
            finally:
                if self.temp_checkpoint:
                    self.temp_checkpoint.cleanup()

    print(json.dumps(baseline.trial(PythonBackend, jobs, slots, arrival)))


def timed(command):
    # wait4 reports CPU usage for this child and its waited descendants.
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        with subprocess.Popen(["timeout", "90s", *command], stdout=stdout, stderr=stderr, cwd=PYTHON_PROJECT) as process:
            _, status, usage = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(status)
        stdout.seek(0)
        stderr.seek(0)
        if process.returncode:
            raise RuntimeError(f"{command[0]} exited {process.returncode}: {stderr.read().decode(errors='replace')}")
        data = json.load(stdout)
    return data, {
        "combined_cpu_ms": (usage.ru_utime + usage.ru_stime) * 1000,
        "max_single_process_rss_kib": usage.ru_maxrss,
    }


def plans(baseline, jobs, slots, arrival):
    return {
        "config": {"slots": slots, "policy": "critical_path"},
        "workflows": [
            {
                "id": f"job-{index:03}",
                "arrival_ms": index * arrival,
                "deadline_ms": round(baseline.DEADLINES[kind] * 1000),
                "nodes": [
                    {
                        "id": node,
                        "depends_on": parents,
                        "estimate_ms": round(baseline.DURATION[node] * 1000),
                        "operation": {"type": "mock", "response": baseline.expected(kind)[node]},
                    }
                    for node, parents in baseline.DEPENDENCIES[kind].items()
                ],
            }
            for index in range(jobs)
            for kind in [baseline.PATTERN[index % len(baseline.PATTERN)]]
        ],
    }


def run_rust(directory, baseline, request, persistent, fixed_tools, binary=BINARY):
    request_path = directory / "workload.json"
    request_path.write_text(json.dumps(request), encoding="utf-8")
    if fixed_tools:
        command = [str(binary), "run", str(request_path)]
    else:
        command = [str(binary), "benchmark", str(request_path), str(FIXTURE)]
    if persistent:
        command.extend(["--state", str(directory / "state")])
    report, metrics = timed(command)
    assert report["resources_remaining"] == {"cpu_milli": 0, "memory_bytes": 0, "pids": 0}
    assert report["peak_active"] <= request["config"]["slots"]
    synthetic_rows = []
    for index, (job, spec) in enumerate(zip(report["workflows"], request["workflows"], strict=True)):
        kind = baseline.PATTERN[index % len(baseline.PATTERN)]
        outputs = {node["id"]: node["result"] for node in job["nodes"]}
        if spec["id"] != job["id"] or not job["successful"] or outputs != baseline.expected(kind):
            raise RuntimeError(f"incorrect Rust results for {spec['id']}")
        synthetic_rows.append({
            "id": index, "kind": kind, "submission_delay_ms": job["submission_delay_ms"],
            "latency_ms": job["latency_ms"], "on_time": job["deadline_met"], "error": None,
            "nodes": job["nodes"],
        })
    return synthetic_rows, metrics


def percentile(values, quantile):
    return sorted(values)[math.ceil(len(values) * quantile) - 1]


def summarize(trials):
    rows = [row for trial in trials for row in trial["rows"]]
    return {
        "successful": sum(row["error"] is None for row in rows),
        "tasks": len(rows),
        "on_time": sum(row["on_time"] for row in rows),
        "p50_ms": statistics.median(row["latency_ms"] for row in rows),
        "p95_ms": percentile([row["latency_ms"] for row in rows], .95),
        "p95_run_range_ms": [min(trial["p95_ms"] for trial in trials), max(trial["p95_ms"] for trial in trials)],
        "median_cpu_ms_per_run": statistics.median(trial["combined_cpu_ms"] for trial in trials),
        "median_max_single_process_rss_kib": statistics.median(
            trial["max_single_process_rss_kib"] for trial in trials
        ),
    }


def compare(args):
    baseline = baseline_module()
    rust_binaries = {"rust": BINARY}
    if args.rust_baseline:
        rust_binaries["rust_baseline"] = args.rust_baseline.resolve()
    backends = ("rust_baseline" if args.rust_baseline else "python", "rust")
    binary_hashes = {backend: sha256(binary.read_bytes()).hexdigest()
                     for backend, binary in rust_binaries.items()}
    report = {
        "environment": {
            "date_utc": datetime.now(timezone.utc).isoformat(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "python_commit": subprocess.check_output(
                ["git", "-C", str(PYTHON_PROJECT), "rev-parse", "HEAD"], text=True).strip(),
            "rust_binary_sha256": binary_hashes,
        },
        "fixed_tool_results": args.fixed_tools, "jobs_per_run": args.jobs, "runs_per_backend": args.repeats, "scenarios": [],
    }
    for persistent in (False, True):
        for arrival in args.arrival_ms:
            request = plans(baseline, args.jobs, args.slots, arrival)
            trials = {backend: [] for backend in backends}
            for repeat in range(args.repeats):
                order = backends if repeat % 2 == 0 else backends[::-1]
                for backend in order:
                    with tempfile.TemporaryDirectory(prefix="rust-comparison-") as temp:
                        if backend in rust_binaries:
                            rows, metrics = run_rust(
                                Path(temp), baseline, request, persistent, args.fixed_tools, rust_binaries[backend]
                            )
                        else:
                            rows, metrics = timed([sys.executable, str(Path(__file__).resolve()), "--python-worker",
                                str(args.jobs), str(args.slots), str(arrival), str(int(persistent)), str(int(args.fixed_tools))])
                        if len(rows) != args.jobs or any(row["error"] for row in rows):
                            raise RuntimeError(f"incorrect {backend} results: {[row for row in rows if row['error']]}")
                        trials[backend].append({
                            **metrics, "p95_ms": percentile([row["latency_ms"] for row in rows], .95), "rows": rows,
                        })
            summary = {backend: summarize(records) for backend, records in trials.items()}
            scenario = {"checkpoints": persistent, "arrival_ms": arrival, "slots": args.slots,
                        "summary": summary, "trials": trials}
            report["scenarios"].append(scenario)
            print(json.dumps({key: value for key, value in scenario.items() if key != "trials"}), flush=True)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--python-worker":
        run_python(*map(int, sys.argv[2:]))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=60)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--arrival-ms", nargs="+", type=int, default=[24, 12, 6])
    parser.add_argument("--slots", type=int, default=4)
    parser.add_argument("--rust-baseline", type=Path, help="compare against this Rust binary instead of Python")
    parser.add_argument("--fixed-tools", action="store_true", help="replace test subprocesses with fixed results")
    args = parser.parse_args()
    if args.jobs < 1 or args.repeats < 1 or min(args.arrival_ms) < 0 or args.slots not in range(1, 33):
        parser.error("use positive job and repeat counts, nonnegative arrival intervals, and 1–32 slots")
    compare(args)


if __name__ == "__main__":
    main()
