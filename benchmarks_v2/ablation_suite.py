"""Run the same native workload with exactly one v3 mechanism disabled."""

from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import selectors
import socket
import subprocess
import time

from arena_fanout import measure as fanout
from isolation import process_cgroup, tree_pss
from noise_neighbors import measure as noise
from sandbox_density import EXPECTED, REQUEST
from stream_latency import measure as stream


def _event(process, request=None):
    if request is not None:
        process.stdin.write(json.dumps(request).encode() + b"\n")
        process.stdin.flush()
    with selectors.DefaultSelector() as events:
        events.register(process.stdout, selectors.EVENT_READ)
        if not events.select(10):
            raise TimeoutError("Worker did not report its control event")
        line = process.stdout.readline()
        if not line:
            raise RuntimeError("Worker closed its control protocol")
        return json.loads(line)


@contextmanager
def _process(command):
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
    try:
        yield process
    finally:
        process.stdin.close()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
        process.stdout.close()


def _resident_work(path, pid):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(10)
        peer.connect(str(path))
        peer.sendall(json.dumps(REQUEST).encode() + b'\n{"op":"shutdown"}\n')
        with peer.makefile("rb") as wire:
            result = json.loads(wire.readline())
            shutdown = json.loads(wire.readline())
        if (result.get("ok") is not True or result.get("result") != EXPECTED
                or result.get("pid") != pid or shutdown.get("ok") is not True):
            raise RuntimeError("Resident worker did not confirm the expected result")


def _worker_probe(binary, cold):
    root = process_cgroup("self")
    coordinator = root / "ablation-coordinator"
    coordinator.mkdir()
    (coordinator / "cgroup.procs").write_text(str(os.getpid()))
    (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    leaves = [root / f"ablation-worker-{index}" for index in range(4)]
    for leaf in leaves:
        leaf.mkdir()
        (leaf / "pids.max").write_text("16")
        (leaf / "memory.max").write_text(str(32 * 2**20))
        (leaf / "memory.swap.max").write_text("0")
    timings = []
    with TemporaryDirectory(prefix="a3-", dir="/tmp") as directory:
        def use(leaf, path, pid, started):
            if process_cgroup(pid) != leaf:
                raise RuntimeError("Resident child did not enter its assigned kernel cgroup")
            _resident_work(path, pid)
            timings.append(time.perf_counter_ns() - started)

        if cold:
            for index, leaf in enumerate(leaves):
                path = Path(directory) / f"worker-{index}.sock"
                started = time.perf_counter_ns()
                with _process([str(binary), "--cold-resident", str(root), str(leaf), str(path)]) as worker:
                    ready = _event(worker)
                    if ready.get("ready") != worker.pid:
                        raise RuntimeError("Cold resident worker did not verify readiness")
                    use(leaf, path, worker.pid, started)
                    if worker.wait(timeout=5) != 0:
                        raise RuntimeError("Cold resident worker exited unsuccessfully")
        else:
            with _process([str(binary), "--zygote", str(root)]) as zygote:
                ready = _event(zygote)
                if not ready.get("ready"):
                    raise RuntimeError("CoW Zygote did not initialize")
                for index, leaf in enumerate(leaves):
                    path = Path(directory) / f"worker-{index}.sock"
                    started = time.perf_counter_ns()
                    reply = _event(zygote, {"op": "spawn", "cgroup": str(leaf), "socket": str(path)})
                    if reply.get("ok") is not True:
                        raise RuntimeError(f"Enrolled Zygote spawn failed: {reply}")
                    use(leaf, path, reply["pid"], started)
                _event(zygote, {"op": "shutdown"})
                if zygote.wait(timeout=5) != 0:
                    raise RuntimeError("CoW Zygote exited unsuccessfully")
    return {"worker_latency_ns": timings, "worker_path": "cold_exec" if cold else "clone3_into_cgroup"}


def measure(arm, artifacts):
    if arm not in ("A0", "A1", "A2", "A3", "A4", "A5"):
        raise ValueError(f"Unsupported integrated ablation: {arm}")
    scope = process_cgroup("self")
    worker = artifacts / "aios-worker"
    started = time.perf_counter_ns()
    context = fanout(8, 2**20, worker, sealed=arm != "A1")
    model = stream("aios", 32, artifacts / "aios-model-service", prefix_affinity=arm != "A5")
    worker_result = _worker_probe(worker, cold=arm == "A3")
    if arm == "A4":
        os.environ["AIOS_WORKFLOW_SCHEDULER"] = "fifo"
    urgency = noise("aios", artifacts / "aios-psi-preempt", enable_preemption=arm != "A2")
    return {
        "latency_ns": time.perf_counter_ns() - started,
        "configured_ablation": arm,
        "context_latency_ns": context["latency_ns"],
        "context_pss_bytes": context["pss_bytes"],
        "ipc_wire_bytes": context["ipc_wire_bytes"],
        "model_ttft_ns": model["latency_ns"],
        "prefix_cache_hit_rate": model["prefix_cache_hit_rate"],
        "urgent_completion_ns": urgency["urgent_completion_ns"],
        "verified_batch_ns": urgency["verified_batch_ns"],
        "slo_hit_rate": urgency["slo_hit_rate"],
        "background_throughput": urgency["background_throughput"],
        "psi_trigger_events": urgency.get("psi_trigger_events"),
        "psi_freeze_events": urgency.get("psi_freeze_events"),
        "psi_restore_events": urgency.get("psi_restore_events"),
        "psi_freeze_ack_timeouts": urgency.get("psi_freeze_ack_timeouts"),
        "context_mechanism": context["mechanism"],
        "background_policy": urgency["background_policy"],
        **worker_result,
        **tree_pss([scope]),
    }
