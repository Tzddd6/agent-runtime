"""Measure identical resident tool work on real subprocess, Docker and Ray arms."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
import json
import os
import selectors
import signal
import subprocess
import sys
import time

from isolation import counters, merge_counters, process_cgroup, tree_pss
from wire_worker import text_stats


TEXT = "Analyze a bounded runtime work item. 容量评测。\n" * 32
REQUEST = {"op": "exec", "operation": "text.stats", "params": {"text": TEXT}}
EXPECTED = text_stats(TEXT)
REFERENCE_WORKER = Path(__file__).with_name("wire_worker.py").resolve()


class Worker:
    """One resident tool endpoint with a checked NDJSON exchange."""

    def __init__(self, runtime, worker_binary, docker_image):
        self.container = None
        self.runtime = runtime
        match runtime:
            case "aios":
                command = [str(worker_binary), "--stdio"]
            case "python":
                command = [sys.executable, "-B", str(REFERENCE_WORKER)]
            case "docker":
                self.container = f"aios-bench-{uuid4().hex}"
                command = [
                    "docker", "run", "--rm", "-i", "--name", self.container, "--network", "none", "--pull=never",
                    "--label", f"org.aios.benchmark.sample={os.environ['AIOS_BENCH_SAMPLE']}",
                    "--memory", "24m", "--memory-swap", "24m", "--pids-limit", "32",
                    "--security-opt", "no-new-privileges", "--user", f"{os.getuid()}:{os.getgid()}",
                    "--mount", f"type=bind,src={REFERENCE_WORKER},dst=/work/wire_worker.py,readonly",
                    docker_image, "python", "-B", "-u", "/work/wire_worker.py",
                ]
            case _:
                raise ValueError(f"Unknown worker runtime {runtime}")
        started = time.perf_counter_ns()
        self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            self.request({"op": "ping"})
            self.ready_ns = time.perf_counter_ns() - started
        except BaseException:
            self.close()
            raise

    def request(self, request):
        with selectors.DefaultSelector() as selector:
            selector.register(self.proc.stdout, selectors.EVENT_READ)
            self.proc.stdin.write(json.dumps(request).encode() + b"\n")
            self.proc.stdin.flush()
            if not selector.select(timeout=20):
                raise TimeoutError(f"{self.runtime} worker response timed out")
            reply = json.loads(self.proc.stdout.readline())
            if reply.get("ok") is not True:
                raise RuntimeError(f"{self.runtime} worker rejected the benchmark request")
            return reply

    def scope(self):
        pid = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.State.Pid}}", self.container], text=True, timeout=10
        )
        if int(pid) < 2:
            raise RuntimeError("Benchmark container did not report a running participant")
        return process_cgroup(int(pid))

    def kill(self):
        if self.container is not None:
            subprocess.run(["docker", "kill", self.container], check=True, capture_output=True, timeout=15)
        else:
            self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=15)

    def close(self):
        try:
            if self.proc.poll() is None:
                try:
                    self.request({"op": "shutdown"})
                    self.proc.wait(timeout=5)
                except (OSError, ValueError, RuntimeError, TimeoutError, subprocess.TimeoutExpired):
                    if self.container is not None:
                        subprocess.run(
                            ["docker", "rm", "--force", self.container], capture_output=True, timeout=15
                        )
                    if self.proc.poll() is None:
                        self.proc.kill()
                    self.proc.wait(timeout=5)
        finally:
            self.proc.stdin.close()
            self.proc.stdout.close()


def _resident_density(runtime, count, worker_binary, docker_image):
    workers = []
    executor = ThreadPoolExecutor(max_workers=min(count, 24))

    def create(_):
        worker = Worker(runtime, worker_binary, docker_image)
        workers.append(worker)
        return worker

    try:
        started = time.perf_counter_ns()
        ordered = list(executor.map(create, range(count)))
        cold_batch_ns = time.perf_counter_ns() - started
        cold_ns = [worker.ready_ns for worker in ordered]
        scopes = [process_cgroup("self")]
        container_scopes = [] if runtime != "docker" else [worker.scope() for worker in ordered]
        scopes.extend(container_scopes)
        pss = tree_pss(scopes)
        started = time.perf_counter_ns()
        replies = list(executor.map(lambda worker: worker.request(REQUEST), ordered))
        batch_work_ns = time.perf_counter_ns() - started
        if any(reply["result"] != EXPECTED for reply in replies):
            raise ValueError("Resident worker returned a different tool result")
        docker_stats = [counters(path) for path in container_scopes]
        victim = ordered[count // 2]
        victim.kill()
        started = time.perf_counter_ns()
        recovery = create(0)
        result = recovery.request(REQUEST)["result"]
        recovery_ns = time.perf_counter_ns() - started
        if result != EXPECTED:
            raise ValueError("Replacement worker returned a different tool result")
        return {
            "latency_ns": cold_batch_ns,
            "cold_ready_ns": cold_ns,
            "work_batch_ns": batch_work_ns,
            "restart_to_verified_work_ns": recovery_ns,
            "restart_policy": "experiment supervisor replaces one SIGKILLed participant",
            "container_scopes": [str(path) for path in container_scopes],
            "container_cgroup_snapshots": docker_stats,
            "container_peak_bounds": merge_counters(docker_stats) if docker_stats else None,
            "tool_result": EXPECTED,
            **pss,
        }
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
        with ThreadPoolExecutor(max_workers=12) as cleanup:
            list(cleanup.map(lambda worker: worker.close(), workers))


class _RayTool:
    def __init__(self):
        self.started_ns = time.perf_counter_ns()
        self.used = 0

    def ready(self):
        return self.started_ns

    def run(self, text):
        self.used += 1
        return text_stats(text)


def _ray_density(count):
    import ray

    # Ray adds a timestamped session and sockets/plasma_store suffix. An
    # otherwise valid long scratch root can exceed the Linux sockaddr limit.
    with TemporaryDirectory(prefix="ab-", dir="/tmp") as scratch:
        started = time.perf_counter_ns()
        ray.init(
            num_cpus=min(4, os.cpu_count() or 1), object_store_memory=96 * 1024 * 1024,
            include_dashboard=False, _temp_dir=scratch, _node_ip_address="127.0.0.1", logging_level="ERROR",
        )
        try:
            actor_type = ray.remote(num_cpus=0)(_RayTool)
            actors = [actor_type.remote() for _ in range(count)]
            ray.get([actor.ready.remote() for actor in actors], timeout=45)
            cold_batch_ns = time.perf_counter_ns() - started
            pss = tree_pss([process_cgroup("self")])
            started = time.perf_counter_ns()
            replies = ray.get([actor.run.remote(TEXT) for actor in actors], timeout=30)
            batch_work_ns = time.perf_counter_ns() - started
            if any(reply != EXPECTED for reply in replies):
                raise ValueError("Ray actor returned a different tool result")
            ray.kill(actors[count // 2])
            started = time.perf_counter_ns()
            replacement = actor_type.remote()
            result = ray.get(replacement.run.remote(TEXT), timeout=30)
            recovery_ns = time.perf_counter_ns() - started
            if result != EXPECTED:
                raise ValueError("Replacement actor returned a different tool result")
            return {
                "latency_ns": cold_batch_ns,
                "work_batch_ns": batch_work_ns,
                "restart_to_verified_work_ns": recovery_ns,
                "restart_policy": "Ray explicit actor kill followed by harness instantiation",
                "tool_result": EXPECTED,
                **pss,
            }
        finally:
            ray.shutdown()


def measure(runtime, count, worker_binary, docker_image):
    if runtime == "ray":
        return _ray_density(count)
    return _resident_density(runtime, count, worker_binary, docker_image)
