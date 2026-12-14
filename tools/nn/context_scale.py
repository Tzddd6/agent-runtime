"""Standalone NN transport sensitivity study on frozen full SDK/worker binaries.

The only changed argument to arena_fanout.measure within each pair is sealed.
No changes to the official B4 harness, publisher allocation or PSS sampling.
"""

import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4


SCRIPT = Path(__file__).resolve()
READERS = (1, 2, 4, 8)
SIZE = 8 * 2**20
EXPECTED = "0d7cf1d2830e2b4e5ee581fd1735241ca7ad06880a287d0c1d7190ca96f5184c"
ARMS = {"A": "copy", "B": "sealed"}
WARMUP = 1
MEASURED = 5
METRICS = ("pss_bytes", "memory_peak_bytes", "ipc_wire_bytes", "ipc_receiver_control_bytes",
           "application_payload_argument_bytes", "latency_ns", "last_verified_ns",
           "last_handoff_ns", "cpu_usage_usec")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def fingerprint(args):
    files = [SCRIPT, args.source / "benchmarks_v2/arena_fanout.py",
             args.source / "benchmarks_v2/isolation.py"]
    files += [args.artifacts / name for name in ("_aios_native.so", "aios-worker", "aios-worker-v3")]
    files += [p for p in (args.source.parent / "source.sha256", args.source.parent / "commit",
                          args.artifacts / "SHA256SUMS") if p.is_file()]
    hashes = {}
    for path in files:
        with path.open("rb") as stream:
            hashes[str(path)] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def save(path, data):
    with path.open("x") as stream:
        print(json.dumps(data, indent=2, allow_nan=False), file=stream)


def run_child(args):
    import arena_fanout
    import _aios_native

    require(Path(arena_fanout.__file__).samefile(args.source / "benchmarks_v2/arena_fanout.py"),
            "unexpected fanout implementation")
    require(Path(_aios_native.__file__).samefile(args.artifacts / "_aios_native.so")
            and not getattr(_aios_native, "CONTEXT_ONLY", False), "full SDK required")
    require("AIOS_NN_SHARED_PUT" not in os.environ and "AIOS_NN_DISABLE" not in os.environ,
            "unexpected context switches")
    result = arena_fanout.measure(args.readers, SIZE, args.artifacts / "aios-worker",
                                  sealed=args.arm == "sealed")
    print(json.dumps(result, allow_nan=False), flush=True)


def validate(row):
    count = row["readers"]
    cg = row["cgroup_v2"]
    require(not cg["pids_events"]["max"] and not cg["memory_events"]["oom"]
            and not cg["memory_events"]["oom_kill"], "cgroup failure")
    require(row["pss_processes"] == count + 1 and row["pss_unreadable"] == 0
            and row["pss_bytes"] == row["pss_observed_bytes"] > 0, "incomplete tree PSS")
    require(row["reader_processes"] == count and row["acl_denied"] is True
            and row["context_sha256"] == EXPECTED, "reader, ACL or digest mismatch")
    handoffs = row["handoff_latency_ns"]
    require(len(handoffs) == count and min(handoffs) > 0
            and row["latency_ns"] >= median(handoffs), "invalid verification timestamps")
    if row["arm"] == "copy":
        require(row["application_payload_argument_bytes"] == count * SIZE
                and row["ipc_wire_bytes"] == count * (SIZE + 8)
                and row["ipc_receiver_control_bytes"] == count * 8, "invalid copy receipt")
    else:
        require(row["application_payload_argument_bytes"] == 0
                and 5 * count < row["ipc_wire_bytes"] == row["ipc_receiver_control_bytes"] <= 4101 * count,
                "invalid sealed receipt")
    row["memory_peak_bytes"] = cg["memory_peak_bytes"]
    row["cpu_usage_usec"] = cg["cpu_stat"]["usage_usec"]
    require(row["memory_peak_bytes"] > 0 and row["cpu_usage_usec"] > 0, "missing resource counters")
    row["last_handoff_ns"] = max(handoffs)
    # The same finish timestamps are measured from start and from release.
    row["last_verified_ns"] = row["latency_ns"] - median(handoffs) + max(handoffs)


def trial(root, args, row):
    from isolation import run_isolated

    env = {key: os.environ[key] for key in ("HOME", "PATH", "XDG_RUNTIME_DIR", "LD_LIBRARY_PATH",
                                            "LANG", "LC_ALL") if key in os.environ}
    env.update(PYTHONHASHSEED="0", PYTHONNOUSERSITE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    command = [sys.executable, "-s", "-P", "-B", str(SCRIPT), "--source", str(args.source),
               "--artifacts", str(args.artifacts), "--readers", str(row["readers"]), "--arm", row["arm"]]
    with TemporaryDirectory(prefix="arm-", dir=args.out) as scratch:
        env["TMPDIR"] = scratch
        stdout, meta = run_isolated(root, row["run_id"], command, env, 120, 1536 * 2**20, 768)
    row.update(meta)
    require(meta["returncode"] == 0 and not meta["timed_out"], f"child failed: {meta['stderr_tail']}")
    row.update(json.loads(stdout))
    validate(row)


def summarize(rows, count):
    group = {"readers": count, "pss_processes": count + 1, "payload_bytes": SIZE}
    selected = [r for r in rows if r["readers"] == count]
    for block in range(WARMUP + MEASURED):
        block_rows = [r for r in selected if r["block"] == block]
        require([r["side"] for r in block_rows] == list("ABBA")
                and all(r["status"] == "measured" and r["warmup"] == (block < WARMUP)
                        and r["arm"] == ARMS[r["side"]] for r in block_rows), "incomplete ABBA")
    for arm in ARMS.values():
        measured = [r for r in selected if r["arm"] == arm and not r["warmup"]]
        require(len(measured) == 2 * MEASURED, "invalid sample count")
        group[arm] = {"runs": len(measured)}
        for field in METRICS:
            values = sorted(r[field] for r in measured)
            group[arm][field] = {"median": median(values), "p95": values[math.ceil(.95 * len(values)) - 1],
                                 "min": values[0], "max": values[-1]}
    for field in ("pss_bytes", "memory_peak_bytes", "ipc_wire_bytes", "latency_ns", "last_verified_ns"):
        a, b = (group[arm][field]["median"] for arm in ARMS.values())
        group[field + "_saved"] = a - b
        group[field.removesuffix("_bytes").removesuffix("_ns") + "_saving_pct"] = 100 * (a - b) / a
    return group


def campaign(args):
    from isolation import prepare_delegation

    args.out.mkdir(exist_ok=True)
    files = ("plan.json", "runs.jsonl", "summary.json", "summary.csv")
    require(not any((args.out / name).exists() for name in files), "use a fresh output directory")
    fingerprint_before = fingerprint(args)
    save(args.out / "plan.json", {
        "kind": "context_transport_scale", "scored": False, "host": os.uname().nodename,
        "python": sys.version, "files_sha256": fingerprint_before, "readers": READERS,
        "bytes_per_context": SIZE, "context_sha256": EXPECTED, "arms": ARMS, "order": "ABBA",
        "warmup_blocks": WARMUP, "measurement_blocks": MEASURED, "shared_put": False,
        "profile": "Full SDK and worker in both arms, per-arm cgroup v2, 1536 MiB, swap off, pids 768",
        "latency_ns": "Median reader verification time since starting reader launch",
        "last_verified_ns": "Last reader verification since starting reader launch, excludes put and cleanup",
        "last_handoff_ns": "Last reader verification since all readers reported ready",
        "pss_bytes": "Whole tree after all digests verified, before releasing any reader",
        "ipc_wire_bytes": "Application protocol bytes including framing, excludes kernel ancillary overhead",
    })
    root = prepare_delegation()
    rows = []
    with (args.out / "runs.jsonl").open("x") as stream:
        for block in range(WARMUP + MEASURED):
            for count in READERS:
                for position, side in enumerate("ABBA"):
                    row = dict(readers=count, side=side, arm=ARMS[side], block=block, position=position,
                               bytes=SIZE, warmup=block < WARMUP, run_id="scale-" + uuid4().hex[:12],
                               scored=False, status="failed")
                    try:
                        trial(root, args, row)
                        row["status"] = "measured"
                    except Exception as error:
                        row["failure"] = repr(error)
                        raise
                    finally:
                        print(json.dumps(row, allow_nan=False), file=stream, flush=True)
                    rows.append(row)
                print("block", block, "readers", count, "ABBA complete", flush=True)
    require(fingerprint(args) == fingerprint_before, "frozen inputs changed during the experiment")
    groups = {str(count): summarize(rows, count) for count in READERS}
    save(args.out / "summary.json", {"kind": "context_transport_scale", "scored": False,
                                     "total_runs": len(rows), "groups": groups})
    with (args.out / "summary.csv").open("x", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["readers", "arm", "runs", "pss_processes", "pss_mib", "memory_peak_mib",
                         "ipc_wire_bytes", "latency_ms", "last_verified_ms", "cpu_ms"])
        for count, group in groups.items():
            for arm in ARMS.values():
                value = group[arm]
                writer.writerow([count, arm, value["runs"], group["pss_processes"],
                                 value["pss_bytes"]["median"] / 2**20,
                                 value["memory_peak_bytes"]["median"] / 2**20,
                                 value["ipc_wire_bytes"]["median"], value["latency_ns"]["median"] / 1e6,
                                 value["last_verified_ns"]["median"] / 1e6,
                                 value["cpu_usage_usec"]["median"] / 1e3])
    print((args.out / "summary.csv").read_text(), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--readers", type=int, choices=READERS, help=argparse.SUPPRESS)
    parser.add_argument("--arm", choices=tuple(ARMS.values()), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.arm:
        require(args.readers and sys.stdin.buffer.read(1) == b"G", "missing cgroup gate")
    elif not args.out or args.readers:
        parser.error("provide --out for the complete matrix")
    args.source = args.source.resolve(strict=True)
    args.artifacts = args.artifacts.resolve(strict=True)
    bench = args.source / "benchmarks_v2"
    sys.path[:0] = [str(bench), str(args.artifacts), str(args.source)]
    import isolation
    require(Path(isolation.__file__).samefile(bench / "isolation.py"), "unexpected isolation module")
    if args.arm:
        run_child(args)
    else:
        campaign(args)


if __name__ == "__main__":
    main()
