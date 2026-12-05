"""Run bounded local failure probes and observe persisted workflow recovery."""

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from typing import Annotated, TypedDict
import errno
import json
import operator
import os
import selectors
import signal
import subprocess
import sys
import time

from frameworks import batch
from isolation import counters, process_cgroup, tree_pss


SCRIPT = Path(__file__).resolve()
BRANCHES = [f"healthy-{index}" for index in range(8)]


def _line(process, timeout):
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        if not selector.select(timeout):
            raise TimeoutError("Fault participant timed out before its event")
        return process.stdout.readline()


def _prepare_fault_leaf():
    root = process_cgroup("self")
    workload = root / "workload"
    workload.mkdir()
    (workload / "cgroup.procs").write_text(str(os.getpid()))
    (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    leaf = root / "fault"
    leaf.mkdir()
    (leaf / "memory.max").write_text(str(32 * 2**20))
    (leaf / "memory.swap.max").write_text("0")
    (leaf / "pids.max").write_text("8")
    return root, leaf


def _fault_child(fault):
    if sys.stdin.buffer.read(1) != b"G":
        return 2
    print("ready", flush=True)
    match fault:
        case "F1":
            # An 80 MiB allocation under the explicitly bounded 32 MiB leaf.
            memory = bytearray(80 * 2**20)
            for offset in range(0, len(memory), 4096):
                memory[offset] = 1
        case "F2":
            children = []
            denied = False
            try:
                for _ in range(12):
                    try:
                        children.append(subprocess.Popen(["/bin/sleep", "2"]))
                    except OSError as err:
                        if err.errno != errno.EAGAIN:
                            raise
                        denied = True
                        break
            finally:
                for child in children:
                    child.terminate()
                    child.wait(timeout=3)
            return 72 if denied else 3
        case "F3":
            # This workload finishes even in a broken timeout mechanism.
            time.sleep(2.0)
        case "F4":
            # The parent kills a known owned process only after the readiness frame.
            time.sleep(2.0)
    return 0


def _inject(fault, leaf):
    with subprocess.Popen(
        [sys.executable, "-B", str(SCRIPT), "--fault-child", fault],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    ) as process:
        started = time.perf_counter_ns()
        (leaf / "cgroup.procs").write_text(str(process.pid))
        try:
            process.stdin.write(b"G")
            process.stdin.flush()
            if _line(process, 5) != b"ready\n":
                raise RuntimeError(f"{fault} participant failed initial readiness")
            if fault == "F4":
                process.send_signal(signal.SIGKILL)
            timed_out = False
            try:
                process.wait(timeout=0.15 if fault == "F3" else 8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
                timed_out = True
            evidence = counters(leaf)
            expected = {
                "F1": process.returncode == -signal.SIGKILL and evidence["memory_events"]["oom_kill"] > 0,
                "F2": process.returncode == 72 and evidence["pids_events"]["max"] > 0,
                "F3": timed_out and process.returncode == -signal.SIGKILL,
                "F4": process.returncode == -signal.SIGKILL and not timed_out,
            }[fault]
            if not expected:
                raise RuntimeError(f"{fault} requested failure did not occur")
            return {"observed_ns": time.perf_counter_ns() - started, "exit": process.returncode, **evidence}
        finally:
            if process.poll() is None:
                (leaf / "cgroup.kill").write_text("1")
                process.wait(timeout=5)


def _digest(name):
    return sha256(("frozen payload:" + name).encode()).hexdigest()


def _siblings(runtime, fault):
    root, leaf = _prepare_fault_leaf()
    started = time.perf_counter_ns()

    def execute(name):
        if name == "fault":
            return _inject(fault, leaf)
        return {"digest": _digest(name)}

    results = batch(runtime, [*BRANCHES, "fault"], execute)
    completed = sum(results.get(name, {}).get("digest") == _digest(name) for name in BRANCHES)
    if completed != len(BRANCHES) or "fault" not in results:
        raise RuntimeError("Fault evidence or healthy branch output is missing")
    return {
        "latency_ns": time.perf_counter_ns() - started,
        "healthy_branches_completed": completed,
        "healthy_branches_total": len(BRANCHES),
        "fault_evidence": results["fault"],
        "fault_scope": "dedicated bounded descendant cgroup owned by the test harness",
        **tree_pss([root]),
    }


def _record(path):
    with path.open("a", encoding="ascii") as sink:
        sink.write("prefix\n")
        sink.flush()
        os.fsync(sink.fileno())
    return {"digest": _digest("prefix")}


def _coordinator(runtime, folder, resume):
    ledger = folder / "effects.txt"
    once = Lock()
    announced = False

    def execute(name):
        nonlocal announced
        if name == "prefix":
            return _record(ledger)
        if not resume:
            with once:
                if not announced:
                    print("prefix-settled", flush=True)
                    announced = True
            Event().wait(timeout=30)
        return {"digest": _digest(name)}

    match runtime:
        case "aios":
            from _aios_native.scheduler import PyDRFController
            from _aios_native.workflow import NativeWorkflowEngine

            class Adapter:
                def uses_syscall(self, name):
                    return False

                def execute(self, name, dependencies, upstream, attempt):
                    return json.dumps(execute(name))

            nodes = [{"id": "prefix"}] + [{"id": name, "depends_on": ["prefix"]} for name in BRANCHES]
            engine = NativeWorkflowEngine(PyDRFController(), folder / "wal")
            v0_compat = os.environ.get("AIOS_BENCH_V0_COMPAT") == "1"
            # The append-and-fsync prefix has an external side effect. Only the
            # deterministic digest branches may run again after a lost lease.
            recovery = {} if v0_compat else {"replayable_tasks": BRANCHES}
            report = json.loads(engine.run(
                "recover", json.dumps(nodes), "fixture-b3-v1" if v0_compat else "fixture-b3-v2",
                resume, 1024, 8, 30.0, Adapter(), False, **recovery,
            ))
            results = report["results"]
        case "langgraph":
            from langgraph.checkpoint.sqlite import SqliteSaver
            from langgraph.graph import END, START, StateGraph

            class State(TypedDict):
                results: Annotated[list, operator.add]

            def node(name):
                def task(state):
                    return {"results": [(name, execute(name))]}

                return task

            graph = StateGraph(State)
            graph.add_node("prefix", node("prefix"))
            graph.add_edge(START, "prefix")
            for name in BRANCHES:
                graph.add_node(name, node(name))
                graph.add_edge("prefix", name)
            graph.add_edge(BRANCHES, END)
            with SqliteSaver.from_conn_string(str(folder / "graph.sqlite")) as checkpointer:
                chain = graph.compile(checkpointer=checkpointer)
                inputs = None if resume else {"results": []}
                result = chain.invoke(inputs, {"configurable": {"thread_id": "recovery"}})
            results = dict(result["results"])
        case "autogen":
            # These adapters do not implement application checkpoint persistence.
            prefix = batch(runtime, ["prefix"], execute)
            results = {**prefix, **batch(runtime, BRANCHES, execute)}
        case "ray":
            prefix = batch(runtime, ["prefix"], lambda name: _record(ledger))
            if not resume:
                print("prefix-settled", flush=True)
                Event().wait(timeout=30)
            results = {**prefix, **batch(runtime, BRANCHES, lambda name: {"digest": _digest(name)})}
        case _:
            raise ValueError(f"Unknown recovery runtime: {runtime}")
    if any(results.get(name, {}).get("digest") != _digest(name) for name in BRANCHES):
        raise RuntimeError("Recovered workflow returned incorrect branch outputs")
    print(json.dumps({"healthy": len(BRANCHES)}), flush=True)


def _coordinator_crash(runtime):
    with TemporaryDirectory(prefix="aios-recovery-") as scratch:
        launch = [sys.executable, "-B", str(SCRIPT), "--coordinator", runtime, scratch]
        with subprocess.Popen([*launch, "first"], stdout=subprocess.PIPE) as initial:
            try:
                if _line(initial, 45) != b"prefix-settled\n":
                    raise RuntimeError("Coordinator did not reach the durable fixture boundary")
                initial.kill()
                initial.wait(timeout=5)
                if initial.returncode != -signal.SIGKILL:
                    raise RuntimeError("Coordinator did not exit from the observed SIGKILL")
            finally:
                if initial.poll() is None:
                    initial.kill()
                    initial.wait(timeout=5)
        started = time.perf_counter_ns()
        restarted = subprocess.run([*launch, "resume"], capture_output=True, timeout=45)
        report = json.loads(restarted.stdout.splitlines()[-1]) if restarted.returncode == 0 else {}
        calls = (Path(scratch) / "effects.txt").read_text(encoding="ascii").splitlines()
        return {
            "latency_ns": time.perf_counter_ns() - started,
            "healthy_branches_completed": report.get("healthy", 0),
            "healthy_branches_total": len(BRANCHES),
            "duplicate_effects": len(calls) - 1,
            "recovery_exit_code": restarted.returncode,
            "recovery_error": restarted.stderr.decode(errors="replace").splitlines()[-1:] if restarted.returncode else [],
            "fault_scope": "SIGKILL of the benchmark workflow coordinator, not the production aiosd binary",
            "checkpoint_mode": "runtime-native" if runtime in {"aios", "langgraph"} else "no application persistence",
        }


def measure(runtime, fault):
    return _coordinator_crash(runtime) if fault == "F5" else _siblings(runtime, fault)


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["--fault-child", fault]:
            raise SystemExit(_fault_child(fault))
        case ["--coordinator", runtime, folder, mode]:
            _coordinator(runtime, Path(folder), mode == "resume")
        case _:
            raise SystemExit("For isolated benchmark use only.")
