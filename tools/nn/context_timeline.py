"""Separate, instrumented B4 publisher and per-reader snapshots. Not a scored arm."""

import argparse
import json
import os
from pathlib import Path
import sys
import time


def sample(pid):
    root = Path("/proc") / str(pid)
    memory = {}
    for line in (root / "smaps_rollup").read_text().splitlines():
        key, _, value = line.partition(":")
        if key in {"Pss", "Pss_Anon", "Pss_File", "Pss_Shmem", "Rss"}:
            memory[key] = int(value.split()[0]) * 1024
    handles = set()
    for path in (root / "fd").iterdir():
        try:
            if os.readlink(path).startswith("/memfd:aios-context"):
                handles.add(path.stat().st_ino)
        except FileNotFoundError:
            continue
    return {"pid": pid, "bytes": memory, "context_inodes": sorted(handles)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    src = Path(__file__).resolve().parents[2]
    artifacts = args.artifacts.resolve(strict=True)
    sys.path[:0] = [str(src / "benchmarks_v2"), str(artifacts), str(src)]
    from arena_fanout import measure
    from isolation import process_cgroup
    import _aios_native

    if Path(_aios_native.__file__).resolve() != artifacts / "_aios_native.so":
        raise RuntimeError("unexpected extension")
    root = process_cgroup("self")
    enabled = os.environ.get("AIOS_NN_SHARED_PUT") == "1"
    with args.out.open("x") as stream:
        def observe(phase):
            started = time.perf_counter_ns()
            pids = {int(p) for p in (root / "cgroup.procs").read_text().split()}
            pids.remove(os.getpid())
            if len(pids) != (8 if phase == "verified" else 0):
                raise RuntimeError(f"unexpected process count at {phase}: {pids}")
            row = {"phase": phase, "shared_put": enabled, "publisher": sample(os.getpid()),
                   "readers": [sample(pid) for pid in sorted(pids)]}
            row["measurement_ns"] = time.perf_counter_ns() - started
            print(json.dumps(row), file=stream, flush=True)

        observe("initial")
        row = measure(8, 8 * 2**20, artifacts / "aios-worker", observe=observe)
        if row["pss_processes"] != 9 or row["pss_unreadable"] != 0:
            raise RuntimeError("incomplete reader tree")
        print(json.dumps({"kind": "instrumented", "scored": False, "row": row}), file=stream)


if __name__ == "__main__":
    main()
