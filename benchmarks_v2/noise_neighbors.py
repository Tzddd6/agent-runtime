"""Compare bounded urgent batches while two local co-tenants consume resources."""

from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from threading import Event, Thread
import json
import selectors
import statistics
import subprocess
import sys
import time
import os

from frameworks import batch, preload
from isolation import process_cgroup, tree_pss


SLO_NS = 200_000_000
V3_SHARED_CPUS = 2
V3_CHECKSUM_ROUNDS = 12_000
PSI_STALL_US = 10_000


def _checksum(name, rounds=160):
    block = (name.encode() + b"|runtime-trace") * 512
    for _ in range(rounds):
        block = sha256(block).digest() + block[32:]
    return sha256(block).hexdigest()


def _warm_process():
    time.sleep(0.2)
    return os.getpid()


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


def _qos_groups():
    root = process_cgroup("self")
    foreground = root / "foreground"
    background = root / "background"
    foreground.mkdir()
    background.mkdir()
    (foreground / "cgroup.procs").write_text(str(os.getpid()))
    (root / "cgroup.subtree_control").write_text("+cpu")
    return root, foreground, background


def pressure_window_us():
    line = next(line for line in Path("/proc/self/status").read_text().splitlines()
                if line.startswith("CapEff:"))
    capabilities = int(line.split()[1], 16)
    # Linux requires two-second multiples without CAP_SYS_RESOURCE (24).
    return 500_000 if capabilities & (1 << 24) else 2_000_000


def _start_preemption(binary, root, foreground, background, window_us):
    watcher = subprocess.Popen(
        [str(binary), str(root), str(foreground), str(background), str(PSI_STALL_US), str(window_us), "20"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0,
    )
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(watcher.stdout, selectors.EVENT_READ)
            if not ready.select(timeout=5):
                raise TimeoutError("Kernel PSI trigger did not register in time")
            line = watcher.stdout.readline()
        if not line or json.loads(line) != {
            "ready": True, "interactive_weight": 10000, "background_weight": 1,
        }:
            raise RuntimeError("Kernel PSI and priority weights were not armed")
    except BaseException:
        watcher.communicate(timeout=5)
        raise
    return watcher


def _finish_preemption(watcher):
    output, _ = watcher.communicate(timeout=5)
    if watcher.returncode:
        raise RuntimeError("Kernel PSI watcher exited unsuccessfully")
    report = json.loads(output)
    if report.get("last_error") or report["psi_freeze_events"] != report["psi_restore_events"]:
        raise RuntimeError(f"Kernel PSI failed to complete its freeze and restore cycle: {report}")
    return report


def measure(runtime, psi_binary=None, *, enable_preemption=True):
    preload(runtime)
    pressure = []
    watcher = None
    psi_window = None
    root = process_cgroup("self")
    background = None
    try:
        if psi_binary is not None:
            cpus = sorted(os.sched_getaffinity(0))[:V3_SHARED_CPUS]
            if len(cpus) != V3_SHARED_CPUS:
                raise RuntimeError("The v3 workload requires two shared logical CPUs")
            os.sched_setaffinity(0, cpus)
            root, foreground, background = _qos_groups()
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
        if background is not None:
            for process in pressure:
                (background / "cgroup.procs").write_text(str(process.pid))

        jobs = [f"urgent-{index:02}" for index in range(16)]
        rounds = 160 if psi_binary is None else V3_CHECKSUM_ROUNDS
        reference = {name: _checksum(name, rounds) for name in jobs}
        with ProcessPoolExecutor(max_workers=4, mp_context=get_context("spawn")) as pool:
            if psi_binary is None:
                pool.submit(_checksum, "preflight").result(timeout=5)
            else:
                for _ in range(3):
                    warm = [pool.submit(_warm_process) for _ in range(4)]
                    if len({future.result(timeout=5) for future in warm}) == 4:
                        break
                else:
                    raise RuntimeError("Four urgent worker processes did not warm up")
            if background is not None and runtime == "aios":
                if enable_preemption:
                    psi_window = pressure_window_us()
                    watcher = _start_preemption(psi_binary, root, foreground, background, psi_window)
                else:
                    (foreground / "cpu.weight").write_text("10000")
                    (background / "cpu.weight").write_text("1")
            weights = None if background is None else {
                "foreground_cpu_weight": int((foreground / "cpu.weight").read_text()),
                "background_cpu_weight": int((background / "cpu.weight").read_text()),
                "shared_cpu_affinity": cpus,
            }
            # Only the foreground completion ledger is sent to the watcher.
            # Both the fixed and adaptive arms account for the same feedback.
            if watcher is not None and watcher.stdin.write(b"Q" * len(jobs)) != len(jobs):
                raise OSError("PSI watcher did not receive the urgent batch")
            released = time.perf_counter_ns()
            for process in pressure:
                process.stdin.write(b"G")
                process.stdin.flush()
            if psi_binary is None:
                released = time.perf_counter_ns()

            def execute(name):
                checksum = pool.submit(_checksum, name, rounds).result(timeout=10)
                elapsed = time.perf_counter_ns() - released
                if watcher is not None:
                    if watcher.stdin.write(b"H" if elapsed <= SLO_NS else b"M") != 1:
                        raise OSError("PSI watcher did not receive completion")
                return {"checksum": checksum, "completed_ns": elapsed}

            wal = {} if psi_binary is not None and runtime == "aios" else None
            result = batch(runtime, jobs, execute, checkpoint_metrics=wal)
            verified_batch_ns = time.perf_counter_ns() - released
            pss = tree_pss([root])
            for process in pressure:
                if process.poll() is None:
                    try:
                        process.stdin.write(b"T")
                        process.stdin.flush()
                    except BrokenPipeError:
                        pass
            background_elapsed_ns = time.perf_counter_ns() - released
            if watcher is not None:
                psi = _finish_preemption(watcher)
                watcher = None
            else:
                psi = None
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
            "slo_hit_rate": sum(hit_counts) / len(latencies),
            "verified_batch_ns": verified_batch_ns,
            "urgent_timing_endpoint": "verified checksum callback; workflow return timed separately",
            "jain_index": sum(hit_counts)**2 / (4 * sum(value**2 for value in hit_counts)) if any(hit_counts) else None,
            "jain_basis": "SLO completions across four equal-demand urgent tenants",
            "background_workloads_completed": throughput,
            "background_throughput": sum(throughput) * 1e9 / background_elapsed_ns,
            "background_elapsed_ns": background_elapsed_ns,
            "background_policy": ("psi_pollpri" if psi is not None else "weights_only"
                                  if runtime == "aios" and weights is not None else "default"),
            "group_commit": wal,
            "psi_window_us": psi_window,
            **(weights or {}),
            **(psi or {}),
            **pss,
        }
    finally:
        if watcher is not None:
            try:
                watcher.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
                watcher.communicate(timeout=5)
        for process in pressure:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdin.close()
            process.stdout.close()


if __name__ == "__main__":
    _pressure()
