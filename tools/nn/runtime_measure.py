#!/usr/bin/env python3
"""Development-only rt0 measurements; never changes runtime source or defaults.

Run under the same delegated systemd user unit and benchmark Python as probe.py.
The synthetic micro experiments create and remove only their own cgroup children.
The snapshot commands only read existing cgroup/proc/http state.  No command writes
under formal/, and every output directory is new and carries identity.json.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import ctypes
from datetime import datetime, timezone
import errno
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import random
import select
import selectors
import signal
import statistics
import subprocess
import sys
import time
import traceback
import uuid

REPO = Path(__file__).resolve().parents[2]
CGROUP = Path("/sys/fs/cgroup")
ARTIFACT_NAMES = (
    "aiosd", "aios-worker", "aios-worker-v3", "aios-psi-preempt",
    "aios-model-service", "lib_aios_native.so", "_aios_native.so", "SHA256SUMS",
)
MEMORY_KEYS = (
    "anon", "file", "shmem", "file_mapped", "file_dirty", "kernel", "slab", "anon_thp",
)
UNVERIFIED = {
    "M4_t1_t3": "Requires arena_fanout.measure instrumentation; not injected by this file.",
    "M4_store_stats": "ContextStore::stats() exists in Rust, but the B4 harness does not expose it here.",
    "M5_order_runner": "Requires order_ab.py sampling hooks; snapshot order attaches to an existing group instead.",
    "M3_a6_a7": "Real B2 arms remain existing probe runs; this file implements synthetic a0-a5 only.",
    "remote_results": "No NN execution was performed while developing this entry point.",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_text(path):
    try:
        return Path(path).read_text(errors="replace")
    except (OSError, ValueError) as exc:
        return None


def key_values(text):
    result = {}
    for line in (text or "").splitlines():
        fields = line.split()
        if len(fields) == 2:
            try:
                result[fields[0]] = int(fields[1])
            except ValueError:
                pass
    return result


def pressure_totals(text, resource):
    """Parse a real cgroup/proc PSI file whose rows begin with some/full."""
    result = {}
    for line in (text or "").splitlines():
        fields = line.split()
        if not fields or fields[0] not in ("some", "full"):
            continue
        for field in fields[1:]:
            if field.startswith("total="):
                try:
                    result[f"{resource}.{fields[0]}_total_usec"] = int(field.split("=", 1)[1])
                except ValueError:
                    pass
    return result


def percentile(values, fraction):
    """Nearest-rank percentile; returns None rather than inventing an empty value."""
    ordered = sorted(values)
    if not ordered:
        return None
    if not 0 <= fraction <= 1:
        raise ValueError("percentile fraction must be in [0, 1]")
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def latency_distribution(samples, field):
    values = [row[field] for row in samples if row.get(field) is not None]
    return {
        "count": len(values),
        "p50_ns": percentile(values, .50),
        "p95_ns": percentile(values, .95),
        "p99_ns": percentile(values, .99),
        "max_ns": max(values) if values else None,
        "raw_samples_retained": True,
    }


def process_cgroup(pid="self"):
    for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
        if line.startswith("0::/"):
            path = CGROUP / line[4:].lstrip("/")
            if path != CGROUP and CGROUP not in path.parents:
                raise RuntimeError(f"unsafe cgroup path: {path}")
            return path
    raise RuntimeError(f"PID {pid} has no cgroup v2 membership")


def cpu_list(text):
    cpus = set()
    for item in (text or "").strip().split(","):
        if not item:
            continue
        bounds = item.split("-")
        if len(bounds) == 1:
            cpus.add(int(bounds[0]))
        elif len(bounds) == 2:
            cpus.update(range(int(bounds[0]), int(bounds[1]) + 1))
        else:
            raise ValueError(f"invalid CPU list: {text!r}")
    return sorted(cpus)


def parse_shared_cpus(text):
    try:
        return cpu_list(text)
    except ValueError:
        return None


def sysfs_topology():
    base = Path("/sys/devices/system/cpu")
    rows = []
    for topology in sorted(base.glob("cpu[0-9]*/topology")):
        cpu = int(topology.parent.name.removeprefix("cpu"))
        siblings = read_text(topology / "thread_siblings_list")
        shared = read_text(topology / "shared_cpu_list")
        rows.append({
            "cpu": cpu,
            "physical_package_id": read_text(topology / "physical_package_id"),
            "core_id": read_text(topology / "core_id"),
            "thread_siblings_list": siblings,
            "thread_siblings": parse_shared_cpus(siblings),
            "shared_cpu_list": shared,
            "shared_cpus": parse_shared_cpus(shared),
        })
    return {"online_cpus": cpu_list(read_text(base / "online")),
            "smt_active": read_int(base / "smt/active"), "cpus": rows}


def physical_core_key(row):
    package, core = row.get("physical_package_id"), row.get("core_id")
    if package is None or core is None:
        return None
    package, core = str(package).strip(), str(core).strip()
    return (package, core) if package and core else None


def cpus_are_siblings(topology, first_cpu, second_cpu):
    rows = {row.get("cpu"): row for row in topology.get("cpus", [])}
    first, second = rows.get(first_cpu, {}), rows.get(second_cpu, {})
    first_key, second_key = physical_core_key(first), physical_core_key(second)
    if first_key is not None and first_key == second_key:
        return True
    return (second_cpu in (first.get("thread_siblings") or [])
            or first_cpu in (second.get("thread_siblings") or []))


def topology_layout(topology):
    online = topology.get("online_cpus") or []
    if not online:
        return []
    rows = {row.get("cpu"): row for row in topology.get("cpus", [])}
    base = online[0]
    siblings = [base]
    if rows.get(base, {}).get("thread_siblings"):
        siblings = rows[base]["thread_siblings"]
    sibling = next((cpu for cpu in siblings if cpu != base and cpu in online), None)
    # One representative per physical (package, core).  Adjacent SMT siblings
    # must never be emitted as an "independent" pair.
    representatives, seen_cores = [], set()
    for cpu in online:
        key = physical_core_key(rows.get(cpu, {}))
        if key is None or key in seen_cores:
            continue
        seen_cores.add(key)
        representatives.append(cpu)
    base_key = physical_core_key(rows.get(base, {}))
    independent = [cpu for cpu in representatives if cpu != base
                   and physical_core_key(rows.get(cpu, {})) != base_key
                   and not cpus_are_siblings(topology, base, cpu)]
    layout = [{"role": "baseline", "cpus": [base]}]
    if independent:
        layout.append({"role": "single_independent", "cpus": [independent[0]]})
    if sibling is not None:
        layout.append({"role": "sibling_pair", "cpus": [base, sibling]})
    if independent:
        layout.append({"role": "independent_pair_0", "cpus": [base, independent[0]]})
    if len(independent) >= 2:
        layout.extend([
            {"role": "independent_pair_1", "cpus": [base, independent[1]]},
            {"role": "independent_pair_2", "cpus": [independent[0], independent[1]]},
        ])
    if len(online) >= 4:
        layout.append({"role": "four_cpu", "cpus": online[:4]})
    return layout


def topology_sysfs_ok(topology):
    if topology.get("smt_active") != 1:
        return False
    layout = {row["role"]: row["cpus"] for row in topology_layout(topology)}
    required = ("sibling_pair", "independent_pair_0", "independent_pair_1", "independent_pair_2")
    if any(role not in layout for role in required):
        return False
    online = set(topology.get("online_cpus") or [])
    pair = layout["sibling_pair"]
    rows = {row.get("cpu"): row for row in topology.get("cpus", [])}
    first, second = (rows.get(cpu, {}) for cpu in pair)
    sibling_ok = (len(pair) == 2 and set(pair) <= online
                  and physical_core_key(first) is not None
                  and physical_core_key(first) == physical_core_key(second)
                  and set(pair) <= set(first.get("thread_siblings") or [])
                  and set(pair) <= set(first.get("shared_cpus") or []))
    if not sibling_ok:
        return False
    for role in ("independent_pair_0", "independent_pair_1", "independent_pair_2"):
        independent = layout[role]
        if len(independent) != 2 or not set(independent) <= online:
            return False
        if cpus_are_siblings(topology, *independent):
            return False
        if any(physical_core_key(rows.get(cpu, {})) is None for cpu in independent):
            return False
    return True


def analyze_topology(session_summaries):
    """Require both sysfs SMT facts and the plan's cross-session timing rule."""
    by_session = {row["session"]: row for row in session_summaries}
    evidence = {}
    for session, payload in sorted(by_session.items()):
        combinations = payload["combinations"]
        sysfs_ok = topology_sysfs_ok(payload.get("topology", {}))
        baseline = combinations.get("baseline:1", {}).get("median_makespan_ns")
        ratios = {}
        if baseline:
            for role in ("sibling_pair", "independent_pair_0", "independent_pair_1", "independent_pair_2"):
                value = combinations.get(f"{role}:2", {}).get("median_makespan_ns")
                ratios[role] = value / baseline if value else None
        evidence[str(session)] = {"baseline_ns": baseline, "ratios": ratios, "sysfs_ok": sysfs_ok}
    qualified, all_pairs_slow = [], []
    for row in evidence.values():
        ratios = row["ratios"]
        values = list(ratios.values())
        if row["sysfs_ok"] and len(values) == 4 and all(value is not None for value in values):
            if ratios["sibling_pair"] >= 1.25 and all(ratios[role] <= 1.15 for role in
                                                       ("independent_pair_0", "independent_pair_1", "independent_pair_2")):
                qualified.append(row)
            if all(value > 1.15 for value in values):
                all_pairs_slow.append(row)
    if len(qualified) >= 2:
        verdict = "hyperthread_supported"
    elif len(all_pairs_slow) >= 2:
        verdict = "all_pairs_slow_T1_not_supported"
    else:
        verdict = "inconclusive"
    return {"verdict": verdict, "sessions_supporting": len(qualified),
            "sessions_all_pairs_slow": len(all_pairs_slow), "evidence": evidence,
            "criterion": ">=2 sessions with sysfs SMT evidence; sibling ratio>=1.25 and three independent ratios<=1.15",
            "single_session_reason": "one session is evidence only; merge at least two sessions" if len(evidence) == 1 else None}


def parse_rollup(text):
    return {key: int(value) * 1024 for key, value in
            ((fields[0].rstrip(":"), fields[1]) for fields in
             (line.split() for line in (text or "").splitlines()) if len(fields) >= 2)
            if key in ("Pss", "Pss_Anon", "Pss_File", "Pss_Shmem", "AnonHugePages", "Rss")}


def parse_smaps(text):
    """Aggregate the sampler's own smaps; file PSS is summed across segments."""
    result = {"heap": {}, "stack": {}, "file_mappings": [], "anon_huge_pages_bytes": 0}
    files = {}
    current = None
    heap = {"size_bytes": 0, "rss_bytes": 0, "pss_bytes": 0}
    stack = {"size_bytes": 0, "rss_bytes": 0, "pss_bytes": 0}
    for line in (text or "").splitlines():
        header = line.split(maxsplit=5)
        if len(header) >= 5 and "-" in header[0]:
            start, end = header[0].split("-", 1)
            current = {"name": header[5] if len(header) == 6 else "",
                       "size_bytes": int(end, 16) - int(start, 16)}
            if current["name"].startswith("/"):
                row = files.setdefault(current["name"], {"path": current["name"], "pss_bytes": 0,
                                                         "rss_bytes": 0, "size_bytes": 0})
                row["size_bytes"] += current["size_bytes"]
            continue
        if current is None or len(header) < 2:
            continue
        try:
            value = int(header[1]) * 1024
        except ValueError:
            continue
        key = header[0].rstrip(":")
        if key == "AnonHugePages":
            result["anon_huge_pages_bytes"] += value
        if current["name"] in ("[heap]", "[stack]"):
            target = heap if current["name"] == "[heap]" else stack
            field = {"Size": "size_bytes", "Rss": "rss_bytes", "Pss": "pss_bytes"}.get(key)
            if field:
                target[field] += value
        elif current["name"].startswith("/"):
            row = files.setdefault(current["name"], {"path": current["name"], "pss_bytes": 0,
                                                     "rss_bytes": 0, "size_bytes": 0})
            if key == "Pss":
                row["pss_bytes"] += value
            elif key == "Rss":
                row["rss_bytes"] += value
    result["heap"], result["stack"] = heap, stack
    ordered = sorted(files.values(), key=lambda row: (-row["pss_bytes"], row["path"]))
    result["file_mappings"] = ordered[:8]
    result["other_file_pss_bytes"] = sum(row["pss_bytes"] for row in ordered[8:])
    return result


def pss_detail(scopes, extra_pids=()):
    pids = set(extra_pids)
    for scope in scopes:
        paths = [scope / "cgroup.procs", *scope.glob("**/cgroup.procs")]
        for path in paths:
            try:
                pids.update(int(pid) for pid in path.read_text().split())
            except FileNotFoundError:
                continue
    rows, unreadable = [], []
    for pid in sorted(pids):
        comm = read_text(f"/proc/{pid}/comm")
        row = {"pid": pid, "comm": comm.strip() if comm else None}
        try:
            values = parse_rollup(Path(f"/proc/{pid}/smaps_rollup").read_text())
            if "Pss" not in values:
                raise ValueError("smaps_rollup has no Pss")
            row.update({key: values.get(key) for key in
                        ("Pss", "Pss_Anon", "Pss_File", "Pss_Shmem", "AnonHugePages", "Rss")})
        except (OSError, ValueError, StopIteration) as exc:
            row["error"] = f"{type(exc).__name__}: {exc}"
            unreadable.append(row)
        rows.append(row)
    observed = sum(row.get("Pss") or 0 for row in rows)
    return {"pss_bytes": observed if not unreadable else None,
            "pss_observed_bytes": observed, "pss_processes": len(rows),
            "pss_unreadable": len(unreadable), "processes": rows, "unreadable": unreadable}


class _Mallinfo2(ctypes.Structure):
    _fields_ = [(name, ctypes.c_size_t) for name in (
        "arena", "ordblks", "smblks", "hblks", "hblkhd", "usmblks", "fsmblks",
        "uordblks", "fordblks", "keepcost")]


def malloc_free_bytes():
    """glibc >=2.33 mallinfo2 for this process only; unsupported stays explicit."""
    try:
        function = ctypes.CDLL(None, use_errno=True).mallinfo2
        function.argtypes = []
        function.restype = _Mallinfo2
        info = function()
        return {"uordblks": int(info.uordblks), "fordblks": int(info.fordblks),
                "available": True, "error": None}
    except (AttributeError, OSError) as exc:
        return {"uordblks": None, "fordblks": None, "available": False,
                "error": f"{type(exc).__name__}: {exc}"}


def cgroup_memory(scope):
    path = Path(scope)
    values = key_values(read_text(path / "memory.stat"))
    row = {key: values.get(key) for key in MEMORY_KEYS}
    row["anon_file_kernel_bytes"] = sum(row[key] or 0 for key in ("anon", "file", "kernel"))
    row["memory_peak_bytes"] = read_int(path / "memory.peak")
    row["pids_peak"] = read_int(path / "pids.peak")
    row["pressure"] = {resource: pressure_totals(read_text(path / f"{resource}.pressure"), resource)
                       for resource in ("cpu", "memory", "io")}
    return row


def read_int(path):
    text = read_text(path)
    try:
        return int(text.strip()) if text is not None else None
    except ValueError:
        return None


def memory_peak_sample(rows):
    usable = [row for row in rows if row.get("anon_file_kernel_bytes") is not None]
    return max(usable, key=lambda row: row["anon_file_kernel_bytes"]) if usable else None


def agent_dir_name(agent):
    return "agent_" + hashlib.sha256(agent.encode()).hexdigest()[:24]


def agent_name_map(project, tenant, slots=64):
    names = {f"{project}_baseline", f"{project}_tester", tenant}
    names.update(f"{project}_baseline_agent_slot_{index}" for index in range(slots))
    names.update(f"{project}_tester_agent_slot_{index}" for index in range(slots))
    return {agent_dir_name(name): name for name in sorted(names)}


def agent_weights(attempts, names):
    observed = {}
    for path in sorted(Path(attempts).glob("agent_*")):
        if not path.is_dir():
            continue
        weight = read_int(path / "cpu.weight")
        procs = read_text(path / "cgroup.procs")
        count = len(procs.split()) if procs is not None else None
        row = observed.setdefault(path.name, {"directory": path.name, "agent": names.get(path.name),
                                              "weights": [], "max_processes": 0, "samples": 0})
        if weight is not None and weight not in row["weights"]:
            row["weights"].append(weight)
        row["max_processes"] = max(row["max_processes"], count or 0)
        row["samples"] += 1
    return [observed[key] for key in sorted(observed)]


def runtime_status(port):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", "/core/status", headers={"Accept": "application/json"})
        response = connection.getresponse()
        raw = response.read()
        if response.status != 200:
            return {"http_status": response.status, "error": raw.decode(errors="replace")[-500:]}
        try:
            return {"http_status": response.status, "body": json.loads(raw)}
        except json.JSONDecodeError as exc:
            return {"http_status": response.status, "error": f"invalid JSON: {exc}"}
    except OSError as exc:
        return {"http_status": None, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        connection.close()


def _json_line(stream, row):
    stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
    stream.flush()


def _write_json(path, row):
    Path(path).write_text(json.dumps(row, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def prepare_output(path, root):
    path = Path(path).resolve()
    diagnostic = (Path(root).resolve() / "diagnostic").resolve()
    if diagnostic not in path.parents:
        raise ValueError(f"out must be a new child of {diagnostic}")
    path.mkdir(parents=True, exist_ok=False)
    return path


def build_identity(args, out):
    worktree_commit = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"],
                                     capture_output=True, text=True, check=False)
    worktree_git_commit = worktree_commit.stdout.strip() if worktree_commit.returncode == 0 else None
    artifacts = Path(args.artifacts) if args.artifacts else Path(args.root) / "frozen" / args.label / "artifacts"
    if not args.artifacts and not artifacts.is_dir():
        artifacts = None
    artifact_hashes, artifact_errors = {}, {}
    if artifacts is not None:
        for name in ARTIFACT_NAMES:
            path = artifacts / name
            if path.is_file():
                artifact_hashes[name] = sha256_file(path)
            else:
                artifact_errors[name] = "not present"
    manifest = None
    frozen_commit = None
    if args.root and args.label:
        frozen = Path(args.root) / "frozen" / args.label
        source_manifest = frozen / "source.sha256"
        if source_manifest.is_file():
            manifest = sha256_file(source_manifest)
        commit_file = frozen / "commit"
        if commit_file.is_file():
            frozen_commit = commit_file.read_text().strip()
    git_commit = frozen_commit or worktree_git_commit
    return {
        "schema_version": 1, "kind": "development-diagnostic", "command": args.command,
        "created_at": utc_now(), "output_directory": str(out),
        "git_commit": git_commit,
        "commit_source": "frozen" if frozen_commit else "worktree" if worktree_git_commit else None,
        "worktree_git_commit": worktree_git_commit,
        "worktree_git_error": worktree_commit.stderr.strip() if worktree_commit.returncode else None,
        "frozen_commit": frozen_commit, "source_manifest_sha256": manifest,
        "artifact_directory": str(artifacts) if artifacts else None,
        "artifact_sha256": artifact_hashes, "artifact_missing": artifact_errors,
        "harness_sha256": sha256_file(Path(__file__).resolve()),
        "host": {"node": platform.node(), "kernel": platform.release(), "machine": platform.machine(),
                 "python": sys.version, "pid": os.getpid(), "cgroup": str(process_cgroup()),
                 "affinity": sorted(os.sched_getaffinity(0))},
        "runtime_artifacts_used": False,
        "unverified": UNVERIFIED,
    }


def _readline(process, timeout=10):
    with selectors.DefaultSelector() as ready:
        ready.register(process.stdout, selectors.EVENT_READ)
        if not ready.select(timeout):
            raise TimeoutError(f"child {process.pid} did not become ready")
        line = process.stdout.readline()
    if not line:
        raise RuntimeError(f"child {process.pid} exited before ready: {process.stderr.read()[-500:]}")
    return line


def _checksum_child(noise_path, cpus, name, rounds):
    os.sched_setaffinity(0, cpus)
    sys.path.insert(0, str(Path(noise_path).resolve().parent))
    from noise_neighbors import _checksum
    print(json.dumps({"ready": True, "pid": os.getpid(), "affinity": sorted(os.sched_getaffinity(0))}), flush=True)
    if sys.stdin.buffer.read(1) != b"G":
        return 2
    started = time.perf_counter_ns()
    cpu_started = time.process_time_ns()
    checksum = _checksum(name, rounds)
    print(json.dumps({"checksum": checksum, "wall_ns": time.perf_counter_ns() - started,
                      "process_cpu_ns": time.process_time_ns() - cpu_started}), flush=True)
    return 0


def _busy_child(cpus, background):
    os.sched_setaffinity(0, cpus)
    print(json.dumps({"ready": True, "pid": os.getpid(), "background": background}), flush=True)
    # Main owns the start byte.  Only after consuming G may the watcher read the
    # next byte/EOF, otherwise it can steal G and deterministically stop at zero.
    if sys.stdin.buffer.read(1) != b"G":
        return 2
    stop = __import__("threading").Event()

    def wait_for_release():
        try:
            sys.stdin.buffer.read(1)
        finally:
            stop.set()

    __import__("threading").Thread(target=wait_for_release, daemon=True).start()
    sys.path.insert(0, str(REPO / "benchmarks_v2"))
    from noise_neighbors import _checksum
    completed = 0
    started = time.monotonic()
    while not stop.is_set() and time.monotonic() - started < 600:
        _checksum("background" if background else "foreground")
        completed += 1
    print(json.dumps({"completed": completed}), flush=True)
    return 0


def _psi_watch_child(scope):
    flags = os.O_RDWR
    fd = os.open(Path("/proc/pressure/cpu"), flags)
    try:
        trigger = b"some 10000 500000\0"
        trigger_error = None
        try:
            if os.write(fd, trigger) != len(trigger):
                raise OSError("short PSI trigger write")
        except OSError as exc:
            trigger_error = f"{type(exc).__name__}: {exc}"
        print(json.dumps({"ready": True, "pid": os.getpid(),
                          "trigger_supported": trigger_error is None,
                          "trigger_error": trigger_error}), flush=True)
        events = 0
        if trigger_error is None:
            poller = select.poll()
            poller.register(fd, select.POLLPRI)
            while True:
                if poller.poll(100):
                    events += 1
                try:
                    if select.select([sys.stdin], [], [], 0)[0]:
                        break
                except (OSError, ValueError):
                    break
        else:
            # Some kernels expose /proc/pressure but reject trigger writes.
            # Keep the share run usable with an explicitly labelled 10 ms
            # total-change fallback rather than discarding all measurements.
            previous = pressure_totals(Path("/proc/pressure/cpu").read_text(), "cpu")
            while True:
                time.sleep(.01)
                current = pressure_totals(Path("/proc/pressure/cpu").read_text(), "cpu")
                if current != previous:
                    events += 1
                    previous = current
                try:
                    if select.select([sys.stdin], [], [], 0)[0]:
                        break
                except (OSError, ValueError):
                    break
        print(json.dumps({"psi_trigger_events": events,
                          "trigger_supported": trigger_error is None,
                          "trigger_error": trigger_error}), flush=True)
        return 0
    finally:
        os.close(fd)


def _hidden_child(argv):
    if argv[0] == "_checksum_task":
        return _checksum_child(argv[1], cpu_list(argv[2]), argv[3], int(argv[4]))
    if argv[0] == "_busy":
        return _busy_child(cpu_list(argv[1]), argv[2] == "background")
    if argv[0] == "_psi_watch":
        return _psi_watch_child(argv[1])
    raise ValueError(f"unknown internal command {argv[0]}")


def _topology(args):
    if args.repetitions <= 0 or args.checksum_rounds <= 0:
        raise ValueError("repetitions and checksum rounds must be positive")
    topology = sysfs_topology()
    allowed = set(os.sched_getaffinity(0))
    topology["online_cpus"] = [cpu for cpu in topology["online_cpus"] if cpu in allowed]
    requested = topology_layout(topology)
    roles = {row["role"] for row in requested}
    required = {"baseline", "sibling_pair", "independent_pair_0", "independent_pair_1", "independent_pair_2"}
    if not required <= roles or not topology_sysfs_ok(topology):
        raise RuntimeError("online/affinity topology lacks a verified SMT pair and three independent pairs")
    jobs = [(entry["role"], entry["cpus"], concurrency, repetition)
            for repetition in range(args.repetitions) for entry in requested for concurrency in (1, 2, 4)]
    random.Random(args.seed + args.session).shuffle(jobs)
    combinations = {}
    with (args.out / "raw_samples.jsonl").open("x") as raw:
        for role, cpus, concurrency, repetition in jobs:
            workers, tasks = [], []
            try:
                for _ in range(concurrency):
                    child = subprocess.Popen(
                        [sys.executable, "-I", str(Path(__file__).resolve()), "_checksum_task",
                         str(REPO / "benchmarks_v2/noise_neighbors.py"),
                         ",".join(map(str, cpus)), "urgent-00", str(args.checksum_rounds)],
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                    workers.append(child)
                    ready = json.loads(_readline(child))
                    if ready["affinity"] != list(cpus):
                        raise RuntimeError(f"child affinity mismatch: {ready}")
                released = time.perf_counter_ns()
                for child in workers:
                    child.stdin.write("G")
                    child.stdin.flush()
                for child in workers:
                    line = child.stdout.readline()
                    if not line:
                        raise RuntimeError(f"checksum child failed: {child.stderr.read()[-500:]}")
                    row = json.loads(line)
                    child.wait(timeout=10)
                    if child.returncode:
                        raise RuntimeError(f"checksum child exited {child.returncode}")
                    tasks.append(row)
                elapsed = time.perf_counter_ns() - released
                key = f"{role}:{concurrency}"
                sample = {"session": args.session, "repetition": repetition, "role": role,
                          "cpus": list(cpus), "concurrency": concurrency, "makespan_ns": elapsed,
                          "tasks_per_second": concurrency * 1e9 / elapsed, "tasks": tasks}
                _json_line(raw, sample)
                combinations.setdefault(key, []).append(sample)
            finally:
                for child in workers:
                    if child.poll() is None:
                        child.kill()
                    child.communicate(timeout=5)
    summary = []
    for entry in requested:
        for concurrency in (1, 2, 4):
            key = f"{entry['role']}:{concurrency}"
            rows = combinations[key]
            summary.append({"role": entry["role"], "cpus": list(entry["cpus"]), "concurrency": concurrency,
                            "median_makespan_ns": int(statistics.median(row["makespan_ns"] for row in rows)),
                            "median_task_wall_ns": int(statistics.median(
                                task["wall_ns"] for row in rows for task in row["tasks"])),
                            "median_task_cpu_ns": int(statistics.median(
                                task["process_cpu_ns"] for row in rows for task in row["tasks"])),
                            "median_tasks_per_second": statistics.median(row["tasks_per_second"] for row in rows)})
    combinations = {f"{row['role']}:{row['concurrency']}": row for row in summary}
    return {"session": args.session, "checksum_rounds": args.checksum_rounds,
            "sysfs_topology": topology, "layout": requested, "combinations": combinations,
            "table": summary, "topology_verdict": analyze_topology([
                {"session": args.session, "topology": topology, "combinations": combinations}])}


def _merge_topology(args):
    sessions = []
    for item in args.input:
        path = Path(item)
        if path.is_dir():
            path = path / "result.json"
        payload = json.loads(path.read_text())
        sessions.append({"session": payload["session"], "topology": payload["sysfs_topology"],
                         "combinations": payload["combinations"]})
    verdict = analyze_topology(sessions)
    return {"status": "measured" if verdict["verdict"] != "inconclusive" else "inconclusive",
            "sessions": len(sessions), "topology_verdict": verdict,
            "inputs": [str(Path(item)) for item in args.input]}


def _write_readback(path, value):
    Path(path).write_text(str(value))
    actual = Path(path).read_text().strip()
    if actual != str(value):
        raise RuntimeError(f"readback mismatch for {path}: wanted {value}, got {actual}")


def _schedstat(pid):
    paths = list(Path(f"/proc/{pid}/task").glob("*/schedstat"))
    rows, errors = {}, []
    for path in paths:
        try:
            fields = [int(value) for value in path.read_text().split()]
            if len(fields) < 3:
                raise ValueError("schedstat has fewer than three fields")
            rows[path.parent.name] = {"run_ns": fields[0], "wait_ns": fields[1], "timeslices": fields[2]}
        except (OSError, ValueError) as exc:
            errors.append(f"{path}: {type(exc).__name__}: {exc}")
    if not paths:
        errors.append(f"/proc/{pid}/task/*/schedstat is unavailable")
    return {"available": bool(rows) and not errors, "tasks": rows, "errors": errors}


def _combine_schedstat(snapshots):
    available = bool(snapshots) and all(row["available"] for row in snapshots)
    tasks = {tid: value for row in snapshots if row["available"] for tid, value in row["tasks"].items()}
    errors = [error for row in snapshots for error in row["errors"]]
    return {"available": available, "tasks": tasks if available else {}, "errors": errors}


def _sched_delta(before, after):
    if not before["available"] or not after["available"]:
        return {"available": False, "run_ns": None, "wait_ns": None, "timeslices": None,
                "errors": before["errors"] + after["errors"]}
    return {"available": True,
            **{key: sum(max(0, row.get(key, 0) - before["tasks"].get(tid, {}).get(key, 0))
                        for tid, row in after["tasks"].items())
               for key in ("run_ns", "wait_ns", "timeslices")}, "errors": []}


def _wait_flag(path, key, expected, deadline_ns):
    """Return (met_deadline, observed_at); a late matching read is not success."""
    with Path(path).open() as stream:
        fd = stream.fileno()
        poller = None
        try:
            poller = select.epoll()
            poller.register(fd, select.EPOLLPRI | select.EPOLLERR | select.EPOLLHUP)
        except OSError:
            if poller is not None:
                poller.close()
                poller = None
        try:
            while True:
                stream.seek(0)
                values = key_values(stream.read())
                now = time.perf_counter_ns()
                if values.get(key) == int(expected):
                    return now <= deadline_ns, now
                if now >= deadline_ns:
                    return False, now
                remaining_ms = max(1, math.ceil((deadline_ns - now) / 1_000_000))
                if poller is not None:
                    try:
                        poller.poll(remaining_ms)
                    except InterruptedError:
                        continue
                    except OSError:
                        # Some cgroupfs/kernel combinations reject epoll for
                        # cgroup.events. Keep the diagnostic usable with an
                        # explicitly bounded 1 ms readback fallback.
                        poller.close()
                        poller = None
                else:
                    time.sleep(min(.001, (deadline_ns - now) / 1_000_000_000))
        finally:
            if poller is not None:
                poller.close()


def _preflight_freeze(background):
    events = key_values(read_text(background / "cgroup.events"))
    if events.get("populated") != 1:
        raise RuntimeError("freezer target is not populated")
    if read_int(background / "cgroup.freeze") != 0:
        raise RuntimeError("freezer request is already owned")
    if events.get("frozen") != 0:
        raise RuntimeError("freezer target has stale frozen=1 state")


def _freeze_pulse(background, hold_ms=15):
    _preflight_freeze(background)
    started = time.perf_counter_ns()
    _write_readback(background / "cgroup.freeze", 1)
    met, observed = _wait_flag(background / "cgroup.events", "frozen", True, started + 20_000_000)
    confirmed = met and observed <= started + 20_000_000
    if confirmed:
        time.sleep(hold_ms / 1000)
    thaw_started = time.perf_counter_ns()
    _write_readback(background / "cgroup.freeze", 0)
    thawed, thaw_observed = _wait_flag(background / "cgroup.events", "frozen", False,
                                       thaw_started + 1_000_000_000)
    if not thawed:
        raise RuntimeError("freezer thaw was not confirmed; group is unusable")
    return {"confirmed": confirmed, "confirmation_ns": observed - started,
            "thawed": True, "thaw_ns": thaw_observed - thaw_started}


def _stop_workers(workers):
    for child in workers:
        if child.stdin and not child.stdin.closed:
            child.stdin.close()
            child.stdin = None
    output = []
    for child in workers:
        try:
            stdout, stderr = child.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            stdout, stderr = child.communicate(timeout=5)
        output.append({"pid": child.pid, "returncode": child.returncode,
                       "stdout_tail": stdout[-300:], "stderr_tail": stderr[-300:]})
    return output


def _remove_group(group):
    try:
        (group / "cgroup.kill").write_text("1")
    except OSError:
        pass
    expiry = time.monotonic() + 5
    while True:
        try:
            for nested in sorted(group.glob("**/"), key=lambda path: len(path.parts), reverse=True):
                if nested != group:
                    nested.rmdir()
            group.rmdir()
            return
        except OSError:
            if time.monotonic() >= expiry:
                raise
            time.sleep(.02)


def _enable_cpu_after_migration(parent, coordinator, pid):
    (coordinator / "cgroup.procs").write_text(str(pid))
    if (parent / "cgroup.procs").read_text().split():
        raise RuntimeError("delegated root still has internal processes after coordinator migration")
    (parent / "cgroup.subtree_control").write_text("+cpu")


@contextmanager
def qos_layout(cpus):
    current = process_cgroup()
    if current.name == "coordinator" and current.parent.name.endswith(".service"):
        parent, coordinator = current.parent, current
    else:
        parent = current
        if not parent.name.endswith(".service"):
            raise RuntimeError("run under systemd-run --user -p Delegate=yes")
        available = set((parent / "cgroup.controllers").read_text().split())
        if "cpu" not in available:
            raise RuntimeError("delegated root lacks cpu controller")
        coordinator = parent / "coordinator"
        coordinator.mkdir()
    # cgroup v2 no-internal-process: migrate self out before enabling +cpu.
    _enable_cpu_after_migration(parent, coordinator, os.getpid())
    # The coordinator contains this process, so it cannot enable subtree
    # controllers. Create the empty measurement group directly under the
    # delegated root, where cpu/memory/pids are already enabled.
    group = parent / f"rt0-{uuid.uuid4().hex[:12]}"
    group.mkdir()
    workers = []
    try:
        foreground, background = group / "foreground", group / "background"
        foreground.mkdir()
        background.mkdir()
        (group / "cgroup.subtree_control").write_text("+cpu")
        _write_readback(foreground / "cpu.weight", 10000)
        _write_readback(background / "cpu.weight", 1)
        yield {"parent": parent, "coordinator": coordinator, "group": group,
               "foreground": foreground, "background": background,
               "workers": workers, "cpus": list(cpus)}
    finally:
        for scope in (group / "foreground", group / "background"):
            try:
                if read_text(scope / "cgroup.freeze") not in (None, "0\n", "0"):
                    _write_readback(scope / "cgroup.freeze", 0)
                if (scope / "cpu.max").exists() and scope == group / "background":
                    scope.joinpath("cpu.max").write_text("max 100000")
            except OSError:
                pass
        if workers:
            _stop_workers(workers)
        _remove_group(group)


def _start_qos_workers(layout):
    for background, count in ((False, 4), (True, 2)):
        for _ in range(count):
            child = subprocess.Popen(
                [sys.executable, "-I", str(Path(__file__).resolve()), "_busy",
                 ",".join(map(str, layout["cpus"])), "background" if background else "foreground"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            layout["workers"].append(child)
            scope = layout["background"] if background else layout["foreground"]
            (scope / "cgroup.procs").write_text(str(child.pid))
            json.loads(_readline(child))
    for child in layout["workers"]:
        child.stdin.write("G")
        child.stdin.flush()


def _usage(scope):
    values = key_values(read_text(scope / "cpu.stat"))
    if "usage_usec" not in values:
        raise RuntimeError(f"cpu.stat usage_usec is unavailable in {scope}")
    return values["usage_usec"]


def _freezer(args):
    if args.trials <= 0 or args.interval_ms < 0 or args.steady_seconds < 0:
        raise ValueError("trials must be positive and intervals non-negative")
    if not 0 <= args.hold_ms <= 100:
        raise ValueError("hold must be in 0..=100 ms")
    samples = []
    with (args.out / "raw_trials.jsonl").open("x") as raw:
        with qos_layout(cpu_list(args.pin)) as layout:
            background = layout["background"]
            _start_qos_workers(layout)
            time.sleep(args.steady_seconds)
            original_max = (background / "cpu.max").read_text().strip()
            for variant in ("V0", "V1", "V2", "V3"):
                for trial in range(args.trials):
                    _preflight_freeze(background)
                    before_usage = _usage(background)
                    before_background = _combine_schedstat(
                        [_schedstat(child.pid) for child in layout["workers"][4:]])
                    before_foreground = _combine_schedstat(
                        [_schedstat(child.pid) for child in layout["workers"][:4]])
                    row = {"variant": variant, "trial": trial, "started_at": utc_now()}
                    started = time.perf_counter_ns()
                    fatal = None
                    try:
                        if variant == "V3":
                            _write_readback(background / "cpu.max", "1000 100000")
                            previous, stable = None, 0
                            while time.perf_counter_ns() - started < 20_000_000:
                                current = _usage(background)
                                stable = stable + 1 if current == previous else 0
                                previous = current
                                if stable >= 2:
                                    break
                                time.sleep(.001)
                            row.update(confirmed=stable >= 2, confirmation_ns=time.perf_counter_ns() - started,
                                       thaw_ns=None, throttle_effective=True)
                            _write_readback(background / "cpu.max", original_max)
                        else:
                            if variant != "V0":
                                weight = 1000 if variant == "V1" else 10000
                                _write_readback(background / "cpu.weight", weight)
                                row["elevated_weight_readback"] = int((background / "cpu.weight").read_text())
                            row["pre_freeze_ns"] = time.perf_counter_ns() - started
                            freeze_t0 = time.perf_counter_ns()
                            _write_readback(background / "cgroup.freeze", 1)
                            deadline = freeze_t0 + 20_000_000
                            met, observed = _wait_flag(background / "cgroup.events", "frozen", True, deadline)
                            confirmed = met and observed <= deadline
                            if variant != "V0":
                                _write_readback(background / "cpu.weight", 1)
                            if confirmed:
                                time.sleep(args.hold_ms / 1000)
                            thaw_started = time.perf_counter_ns()
                            _write_readback(background / "cgroup.freeze", 0)
                            thawed, thaw_observed = _wait_flag(background / "cgroup.events", "frozen", False,
                                                               thaw_started + 1_000_000_000)
                            row.update(confirmed=confirmed, confirmation_ns=observed - freeze_t0,
                                       thawed=thawed, thaw_ns=thaw_observed - thaw_started,
                                       throttle_effective=False)
                            if not thawed:
                                fatal = "freezer thaw was not confirmed; group is unusable"
                    except Exception as exc:
                        row["error"] = f"{type(exc).__name__}: {exc}"
                        fatal = row["error"]
                        try:
                            _write_readback(background / "cgroup.freeze", 0)
                            _write_readback(background / "cpu.weight", 1)
                            _write_readback(background / "cpu.max", original_max)
                        except Exception:
                            pass
                    row["trial_wall_ns"] = time.perf_counter_ns() - started
                    row["background_usage_delta_usec"] = _usage(background) - before_usage
                    row["background_schedstat_delta"] = _sched_delta(
                        before_background,
                        _combine_schedstat([_schedstat(child.pid) for child in layout["workers"][4:]]))
                    row["foreground_schedstat_delta"] = _sched_delta(
                        before_foreground,
                        _combine_schedstat([_schedstat(child.pid) for child in layout["workers"][:4]]))
                    _json_line(raw, row)
                    samples.append(row)
                    if fatal:
                        raise RuntimeError(fatal)
                    remaining = args.interval_ms * 1_000_000 - (time.perf_counter_ns() - started)
                    if remaining > 0:
                        time.sleep(remaining / 1e9)
    summary = {}
    for variant in ("V0", "V1", "V2", "V3"):
        rows = [row for row in samples if row["variant"] == variant]
        confirmed = [row for row in rows if row.get("confirmed")]
        summary[variant] = {
            "trials": len(rows), "confirmed": len(confirmed),
            "success_rate": len(confirmed) / len(rows) if rows else None,
            "confirmation": latency_distribution(rows, "confirmation_ns"),
            "thaw": latency_distribution(rows, "thaw_ns"),
            "background_cpu": latency_distribution(rows, "background_usage_delta_usec"),
            "background_sched_run": latency_distribution(
                [{"run_ns": row["background_schedstat_delta"]["run_ns"]} for row in rows], "run_ns"),
            "foreground_sched_wait": latency_distribution(
                [{"wait_ns": row["foreground_schedstat_delta"]["wait_ns"]} for row in rows], "wait_ns"),
            "background_schedstat_available": all(row["background_schedstat_delta"]["available"] for row in rows),
            "foreground_schedstat_available": all(row["foreground_schedstat_delta"]["available"] for row in rows),
            "errors": [row["error"] for row in rows if row.get("error")],
        }
    errors = [error for row in summary.values() for error in row["errors"]]
    if any(not row["background_schedstat_available"] or not row["foreground_schedstat_available"]
           for row in summary.values()):
        errors.append("schedstat unavailable; zero values were not substituted")
    return {"status": "measured_with_errors" if errors else "measured",
            "variants": summary, "raw_samples": "raw_trials.jsonl", "pin": cpu_list(args.pin),
            "note": "V3 confirmation means two equal 1ms usage_usec samples, not cgroup.freeze confirmation."}


def _sched_fields(pid):
    fields = {}
    text = read_text(f"/proc/{pid}/sched")
    for line in (text or "").splitlines():
        stripped = line.strip()
        for name in ("se.vruntime", "se.deadline", "se.slice"):
            if stripped.startswith(name + ":"):
                fields[name] = stripped.split(":", 1)[1].strip()
    return fields


def _share_set(layout, arm, weight, bucket_ms, seconds):
    background = layout["background"]
    _write_readback(background / "cpu.weight", weight)
    started = time.perf_counter_ns()
    usage_start = _usage(background)
    sched_start = _combine_schedstat([_schedstat(child.pid) for child in layout["workers"][4:]])
    buckets, pulses = [], []
    pulse_times = []
    if arm == "a1":
        pulse_times = [.5]
    elif arm == "a2":
        pulse_times = [.5 * index for index in range(1, 10)]
    for index in range(max(1, round(seconds * 1000 / bucket_ms))):
        boundary = started + (index + 1) * bucket_ms * 1_000_000
        delay = (boundary - time.perf_counter_ns()) / 1e9
        if delay > 0:
            time.sleep(delay)
        event_time = (index + 1) * bucket_ms / 1000
        if any(abs(event_time - value) < 1e-9 for value in pulse_times):
            pulse = _freeze_pulse(background)
            pulse["at_seconds"] = event_time
            pulses.append(pulse)
        if arm == "a5" and index == 0:
            for child in layout["workers"][4:]:
                os.kill(child.pid, signal.SIGSTOP)
            time.sleep(.05)
            for child in layout["workers"][4:]:
                os.kill(child.pid, signal.SIGCONT)
            pulses.append({"signal_stop_continue": True, "at_seconds": event_time, "stop_ms": 50})
        ended = time.perf_counter_ns()
        usage_end = _usage(background)
        elapsed = ended - (buckets[-1]["end_ns"] if buckets else started)
        sched_end = _combine_schedstat([_schedstat(child.pid) for child in layout["workers"][4:]])
        delta = _sched_delta(sched_start, sched_end)
        buckets.append({"index": index, "start_ns": buckets[-1]["end_ns"] if buckets else started,
                        "end_ns": ended, "elapsed_ns": elapsed, "usage_end": usage_end,
                        "background_usage_delta_usec": usage_end - (buckets[-1]["usage_end"] if buckets else usage_start),
                        "background_share": (usage_end - (buckets[-1]["usage_end"] if buckets else usage_start)) * 1000
                        / (elapsed * len(layout["cpus"])) if elapsed else None,
                        "foreground_weight_readback": int((layout["foreground"] / "cpu.weight").read_text()),
                        "background_weight_readback": int((background / "cpu.weight").read_text()),
                        "background_schedstat_delta": delta})
        sched_start = sched_end
    ended = time.perf_counter_ns()
    sched_end = _combine_schedstat([_schedstat(child.pid) for child in layout["workers"][4:]])
    sched_fields = {str(child.pid): _sched_fields(child.pid) for child in layout["workers"][4:]}
    return {"arm": arm, "weight": weight, "elapsed_ns": ended - started,
            "background_share": (_usage(background) - usage_start) * 1000
            / ((ended - started) * len(layout["cpus"])),
            "buckets": buckets, "pulses": pulses,
            "background_schedstat": sched_end,
            "background_sched_fields": sched_fields}


def _share(args):
    if args.sets <= 0 or args.seconds <= 0 or args.bucket_ms <= 0 or args.steady_seconds < 0:
        raise ValueError("sets, seconds and bucket size must be positive; steady must be non-negative")
    choices = {"a0": 1, "a1": 1, "a2": 1, "a3": 1, "a5": 1}
    jobs = []
    for arm in args.arms:
        weights = (1, 10, 100, 1000, 10000) if arm == "a4" else (choices[arm],)
        jobs.extend((f"a4_w{weight}" if arm == "a4" else arm, weight, index)
                    for weight in weights for index in range(args.sets))
    random.Random(args.seed).shuffle(jobs)
    with (args.out / "raw_buckets.jsonl").open("x") as raw_buckets, \
            (args.out / "raw_sets.jsonl").open("x") as raw_sets:
        for arm, weight, index in jobs:
            watcher = None
            watcher_report = None
            with qos_layout(cpu_list(args.pin)) as layout:
                try:
                    if arm == "a3":
                        watcher = subprocess.Popen(
                            [sys.executable, "-I", str(Path(__file__).resolve()), "_psi_watch", str(layout["group"])],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                        json.loads(_readline(watcher))
                    _start_qos_workers(layout)
                    time.sleep(args.steady_seconds)
                    row = _share_set(layout, arm, weight, args.bucket_ms, args.seconds)
                finally:
                    if watcher is not None:
                        if watcher.poll() is None:
                            watcher.stdin.close()
                            watcher.stdin = None
                        stdout, stderr = watcher.communicate(timeout=5)
                        if watcher.returncode:
                            raise RuntimeError(f"PSI watcher failed: {stderr[-500:]}")
                        watcher_report = json.loads(stdout.splitlines()[-1])
            row.update(set_index=index, started_at=utc_now())
            if watcher_report is not None:
                row["psi_trigger_events"] = watcher_report["psi_trigger_events"]
                row["psi_trigger_supported"] = watcher_report.get("trigger_supported")
                row["psi_trigger_error"] = watcher_report.get("trigger_error")
            for bucket in row["buckets"]:
                _json_line(raw_buckets, dict(bucket, arm=arm, weight=weight, set_index=index))
            _json_line(raw_sets, row)
    rows = [json.loads(line) for line in (args.out / "raw_sets.jsonl").read_text().splitlines()]
    summary = {}
    for arm in sorted({row["arm"] for row in rows}):
        selected = [row for row in rows if row["arm"] == arm]
        curve = []
        for bucket in range(len(selected[0]["buckets"])):
            values = [row["buckets"][bucket]["background_share"] for row in selected]
            curve.append(percentile(values, .5))
        shares = [row["background_share"] for row in selected]
        summary[arm] = {"sets": len(selected), "median_share": percentile(shares, .5),
                        "min_share": min(shares), "max_share": max(shares), "median_curve": curve,
                        "weights_observed": sorted({bucket["background_weight_readback"]
                                                    for row in selected for bucket in row["buckets"]})}
    curve = sorted((int(arm.split("w")[1]), row["median_share"]) for arm, row in summary.items() if arm.startswith("a4_w"))
    sched_available = all(row["background_schedstat"]["available"] for row in rows)
    return {"status": "measured" if sched_available else "measured_with_errors",
            "arms": summary, "weight_share_curve": curve, "pin": cpu_list(args.pin),
            "schedstat_available": sched_available,
            "raw_samples": ["raw_sets.jsonl", "raw_buckets.jsonl"],
            "a6_a7": "Run the existing probe separately; see the returned integration commands."}


def _validate_scope(scope):
    if not scope.is_dir() or not (scope / "cgroup.procs").is_file():
        raise ValueError(f"not a readable cgroup v2 scope: {scope}")


def snapshot_status(errors, inconclusive=()):
    if inconclusive:
        return "inconclusive"
    return "measured_with_errors" if errors else "measured"


def pss_evidence(detail):
    if detail["pss_processes"] == 0:
        return [], ["no processes were available for PSS observation"]
    if detail["pss_unreadable"] == detail["pss_processes"]:
        return [], ["all target processes were unreadable for PSS"]
    errors = []
    if detail["pss_unreadable"]:
        errors.append(f"{detail['pss_unreadable']} of {detail['pss_processes']} PSS observations were unreadable")
    return errors, []


def _b4_snapshot(args):
    scopes = [Path(path).resolve() for path in args.cgroup]
    for scope in scopes:
        _validate_scope(scope)
    started = time.perf_counter_ns()
    detail = pss_detail(scopes, args.pid)
    mappings = None
    if args.self_mappings:
        mappings = parse_smaps(Path("/proc/self/smaps").read_text())
        mappings["malloc"] = malloc_free_bytes()
    errors, inconclusive = pss_evidence(detail)
    errors.extend(["M4 publisher_timeline is not instrumented", "M4 store_stats is not exposed by the B4 harness"])
    row = {"sampled_at": utc_now(), "pss_detail": detail, "publisher_mappings": mappings,
           "mapping_owner_pid": os.getpid() if mappings is not None else None,
           "mapping_note": "publisher_mappings describes this snapshot process, not an external B4 publisher",
           "cgroups": {str(scope): cgroup_memory(scope) for scope in scopes},
           "detail_sampling_ns": time.perf_counter_ns() - started,
           "publisher_timeline": None,
           "store_stats": None,
           "unverified": ["M4_t1_t3", "M4_store_stats"]}
    for scope, memory in row["cgroups"].items():
        if all(memory.get(key) is None for key in MEMORY_KEYS):
            errors.append(f"memory.stat core fields are unavailable for {scope}")
    if args.status_port is not None:
        row["runtime_status"] = runtime_status(args.status_port)
        if row["runtime_status"].get("http_status") != 200:
            errors.append(f"runtime status port {args.status_port} failed: {row['runtime_status'].get('error')}")
    row["status"] = snapshot_status(errors, inconclusive)
    row["errors"] = errors
    row["inconclusive_reasons"] = inconclusive
    _write_json(args.out / "snapshot.json", row)
    return row


def _order_snapshot(args):
    if args.duration_seconds < 0 or args.interval_seconds <= 0:
        raise ValueError("duration must be non-negative and interval positive")
    scope = Path(args.cgroup).resolve()
    _validate_scope(scope)
    names = agent_name_map(args.project, args.tenant)
    attempts = scope / "attempts"
    attempts_available = attempts.is_dir()
    samples, observed = [], {}
    started = time.perf_counter_ns()
    deadline = started + args.duration_seconds * 1e9
    with (args.out / "timeline.jsonl").open("x") as raw:
        while True:
            sample_started = time.perf_counter_ns()
            weights = agent_weights(attempts, names) if attempts_available else []
            for row in weights:
                key = row["directory"]
                merged = observed.setdefault(key, dict(row))
                merged["weights"] = sorted(set(merged["weights"]) | set(row["weights"]))
                merged["max_processes"] = max(merged["max_processes"], row["max_processes"])
                merged["samples"] += row["samples"]
            status = runtime_status(args.port)
            row = {"sampled_at": utc_now(), "sample_wall_ns": time.perf_counter_ns() - sample_started,
                   "memory_stat": cgroup_memory(scope), "agent_weights": weights,
                   "runtime_status": status}
            _json_line(raw, row)
            samples.append(row)
            remaining = deadline - time.perf_counter_ns()
            if remaining <= 0:
                break
            time.sleep(min(args.interval_seconds, remaining / 1e9))
    detail = pss_detail([scope], [args.aiosd_pid] if args.aiosd_pid else ())
    aiosd = None
    if args.aiosd_pid:
        pid = args.aiosd_pid
        aiosd = {"pid": pid, "sampled_at": utc_now()}
        try:
            aiosd["smaps_rollup"] = parse_rollup(Path(f"/proc/{pid}/smaps_rollup").read_text())
            heap = parse_smaps(Path(f"/proc/{pid}/smaps").read_text())["heap"]
            aiosd["heap"] = heap
        except (OSError, ValueError) as exc:
            aiosd["error"] = f"{type(exc).__name__}: {exc}"
        try:
            aiosd["cgroup"] = str(process_cgroup(pid))
            aiosd["memory_stat"] = cgroup_memory(process_cgroup(pid))
        except (OSError, RuntimeError) as exc:
            aiosd["cgroup_error"] = f"{type(exc).__name__}: {exc}"
    errors, inconclusive = pss_evidence(detail)
    if not attempts_available:
        inconclusive.append("order attempts directory is missing")
    if not samples:
        inconclusive.append("zero snapshot samples were collected")
    if not observed:
        errors.append("no agent cgroups were observed")
    failed_statuses = [row["runtime_status"] for row in samples
                       if row["runtime_status"].get("http_status") != 200]
    if failed_statuses:
        errors.append(f"runtime status failed in {len(failed_statuses)} of {len(samples)} samples")
    if aiosd is not None and (aiosd.get("error") or aiosd.get("cgroup_error")):
        errors.append("requested aiosd observation was incomplete")
    if any(all((row["memory_stat"].get(key) is None) for key in MEMORY_KEYS) for row in samples):
        errors.append("memory.stat core fields were unavailable in at least one sample")
    errors.append("M5 before/after/post_stop order hooks are not instrumented")
    result = {"scope": str(scope), "duration_seconds": args.duration_seconds,
              "sample_count": len(samples), "pss_detail": detail, "aiosd": aiosd,
              "agent_weights_observed": [observed[key] for key in sorted(observed)],
              "memory_stat_peak_sample": memory_peak_sample([row["memory_stat"] for row in samples]),
              "last_runtime_status": samples[-1]["runtime_status"] if samples else None,
              "raw_samples": "timeline.jsonl",
              "unverified": ["M5_order_runner"],
              "note": "Attach-only snapshot; before/after/post_stop order hooks require order_ab.py integration.",
              "status": snapshot_status(errors, inconclusive), "errors": errors,
              "inconclusive_reasons": inconclusive}
    _write_json(args.out / "snapshot.json", result)
    return result


def _common_parser():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--root", type=Path, default=REPO)
    parser.add_argument("--label", default="candidate")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, help="frozen artifact directory to hash")
    return parser


def build_parser():
    common = _common_parser()
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    topology = commands.add_parser("micro_topology", parents=[common])
    topology.add_argument("--session", type=int, required=True)
    topology.add_argument("--repetitions", type=int, default=12)
    topology.add_argument("--checksum-rounds", type=int, default=12000)
    topology.add_argument("--seed", type=int, default=20261213)
    topology.set_defaults(function=_topology)
    freezer = commands.add_parser("micro_freezer", parents=[common])
    freezer.add_argument("--pin", default="0,1")
    freezer.add_argument("--trials", type=int, default=200)
    freezer.add_argument("--interval-ms", type=int, default=100)
    freezer.add_argument("--hold-ms", type=int, default=15)
    freezer.add_argument("--steady-seconds", type=float, default=1)
    freezer.set_defaults(function=_freezer)
    share = commands.add_parser("micro_share", parents=[common])
    share.add_argument("--pin", default="0,1")
    share.add_argument("--sets", type=int, default=20)
    share.add_argument("--seconds", type=float, default=5)
    share.add_argument("--bucket-ms", type=int, default=500)
    share.add_argument("--steady-seconds", type=float, default=.2)
    share.add_argument("--arms", nargs="+", choices=("a0", "a1", "a2", "a3", "a4", "a5"),
                       default=["a0", "a1", "a2", "a3", "a4", "a5"])
    share.add_argument("--seed", type=int, default=20261213)
    share.set_defaults(function=_share)
    def add_snapshot_modes(name):
        group = commands.add_parser(name)
        modes = group.add_subparsers(dest="mode", required=True)
        b4 = modes.add_parser("b4", parents=[common])
        b4.add_argument("--cgroup", action="append", required=True)
        b4.add_argument("--pid", action="append", type=int, default=[])
        b4.add_argument("--self-mappings", action="store_true")
        b4.add_argument("--status-port", type=int)
        b4.set_defaults(function=_b4_snapshot)
        order = modes.add_parser("order", parents=[common])
        order.add_argument("--cgroup", required=True)
        order.add_argument("--port", type=int, required=True)
        order.add_argument("--aiosd-pid", type=int)
        order.add_argument("--project", default="order_service")
        order.add_argument("--tenant", default="default")
        order.add_argument("--duration-seconds", type=float, default=15)
        order.add_argument("--interval-seconds", type=float, default=.5)
        order.set_defaults(function=_order_snapshot)

    add_snapshot_modes("snapshot")
    add_snapshot_modes("observer")
    merge = commands.add_parser("merge_topology", parents=[common])
    merge.add_argument("--input", action="append", required=True,
                       help="session output directory or result.json; repeat for each session")
    merge.set_defaults(function=_merge_topology)
    return parser


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0].startswith("_"):
        return _hidden_child(argv)
    args = build_parser().parse_args(argv)
    try:
        out = prepare_output(args.out, args.root)
        identity = build_identity(args, out)
        _write_json(out / "identity.json", identity)
        if args.artifacts is not None and not args.artifacts.is_dir():
            raise ValueError(f"artifact directory does not exist: {args.artifacts}")
        result = args.function(args)
        status = result.get("status", "measured")
        provenance = {key: identity[key] for key in
                      ("kind", "git_commit", "frozen_commit", "source_manifest_sha256")}
        _write_json(out / "result.json", {"identity": "identity.json", **provenance, **result})
        print(json.dumps({"status": status, "out": str(out)}, ensure_ascii=False))
        return 0 if status == "measured" else 2
    except Exception as exc:
        error = {"status": "error", "kind": "development-diagnostic",
                 "error": f"{type(exc).__name__}: {exc}", "traceback": traceback.format_exc(),
                 "at": utc_now()}
        try:
            if "out" in locals():
                _write_json(out / "error.json", error)
        except OSError:
            pass
        print(json.dumps(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
