"""Linux cgroup v2 enrollment and accounting for benchmark samples."""

from collections import Counter
from pathlib import Path
import os
import subprocess
import time


CGROUP = Path("/sys/fs/cgroup")
CONTROLLERS = {"cpu", "memory", "pids"}


def process_cgroup(pid):
    for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
        if line.startswith("0::/"):
            return CGROUP / line[4:]
    raise RuntimeError(f"PID {pid} has no cgroup v2 membership")


def prepare_delegation():
    root = process_cgroup("self")
    if root == CGROUP or not root.name.endswith(".service"):
        raise RuntimeError("Start with systemd-run --user --pipe --wait --collect -p Delegate=yes")
    available = set((root / "cgroup.controllers").read_text().split())
    if missing := CONTROLLERS - available:
        raise RuntimeError(f"Delegated cgroup lacks controllers: {', '.join(sorted(missing))}")
    if set((root / "cgroup.procs").read_text().split()) != {str(os.getpid())}:
        raise RuntimeError("Benchmark coordinator must be the only process in its delegated root")
    coordinator = root / "coordinator"
    coordinator.mkdir()
    (coordinator / "cgroup.procs").write_text(str(os.getpid()))
    (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    return root


def _key_values(path):
    return {key: int(value) for key, value in (line.split() for line in path.read_text().splitlines())}


def _pressure(scope):
    values = {}
    for resource in ("cpu", "memory", "io"):
        path = scope / f"{resource}.pressure"
        if not path.exists():
            continue
        for line in path.read_text().splitlines():
            kind, *fields = line.split()
            total = next(value.removeprefix("total=") for value in fields if value.startswith("total="))
            values[f"{resource}.{kind}"] = int(total)
    return values


def counters(scope):
    return {
        "memory_peak_bytes": int((scope / "memory.peak").read_text()),
        "pids_peak": int((scope / "pids.peak").read_text()),
        "cpu_stat": _key_values(scope / "cpu.stat"),
        "memory_events": _key_values(scope / "memory.events"),
        "pids_events": _key_values(scope / "pids.events"),
        "pressure_total_usec": _pressure(scope),
    }


def tree_pss(scopes):
    pids = set()
    for scope in scopes:
        paths = [scope / "cgroup.procs", *scope.glob("**/cgroup.procs")]
        for path in paths:
            try:
                pids.update(int(pid) for pid in path.read_text().split())
            except FileNotFoundError:
                continue
    total = 0
    unreadable = 0
    for pid in pids:
        try:
            with Path(f"/proc/{pid}/smaps_rollup").open() as mapping:
                total += next(int(line.split()[1]) * 1024 for line in mapping if line.startswith("Pss:"))
        except (ProcessLookupError, FileNotFoundError, PermissionError, StopIteration):
            unreadable += 1
    return {
        "pss_bytes": total if not unreadable else None,
        "pss_observed_bytes": total,
        "pss_processes": len(pids),
        "pss_unreadable": unreadable,
    }


def merge_counters(snapshots):
    return {
        key: dict(sum((Counter(row[key]) for row in snapshots), Counter()))
        if isinstance(snapshots[0][key], dict)
        else sum(row[key] for row in snapshots)
        for key in snapshots[0]
    }


def _cleanup(group):
    (group / "cgroup.kill").write_text("1")
    expiry = time.monotonic() + 5
    while True:
        try:
            for nested in sorted(group.glob("**/"), key=lambda p: len(p.parts), reverse=True):
                if nested != group:
                    nested.rmdir()
            group.rmdir()
            return
        except OSError:
            if time.monotonic() >= expiry:
                raise
            time.sleep(0.05)


def run_isolated(root, run_id, command, env, timeout, memory_bytes, pids_max, cpu_milli=None):
    group = root / run_id
    group.mkdir()
    proc = None
    try:
        (group / "memory.max").write_text(str(memory_bytes))
        (group / "memory.swap.max").write_text("0")
        (group / "pids.max").write_text(str(pids_max))
        if cpu_milli is not None:
            (group / "cpu.max").write_text(f"{cpu_milli * 100} 100000")
        before = counters(group)
        proc = subprocess.Popen(
            command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        (group / "cgroup.procs").write_text(str(proc.pid))
        timed_out = False
        try:
            stdout, stderr = proc.communicate(b"G", timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            (group / "cgroup.kill").write_text("1")
            stdout, stderr = proc.communicate(timeout=10)
        after = counters(group)
        for key in ("cpu_stat", "memory_events", "pids_events", "pressure_total_usec"):
            after[key] = {name: value - before[key].get(name, 0) for name, value in after[key].items()}
        return stdout, {
            "returncode": proc.returncode,
            "timed_out": timed_out,
            "cgroup_v2": after,
            "stderr_tail": stderr.decode(errors="replace")[-1200:],
        }
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        _cleanup(group)
