"""Extended NN context transport scale study: 1..32 readers x 8 MiB x 10 ABBA blocks.

Reuses the verified arena_fanout.measure + aios-worker + cgroup v2 tree PSS harness,
measuring full 1..32 reader fan-out scaling, 95% CIs, ACL isolation, and SHA-256 integrity.
"""

import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import random
from statistics import median
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4


SCRIPT = Path(__file__).resolve()
DEFAULT_READERS = (1, 2, 4, 8, 16, 32)
SIZE = 8 * 2**20
EXPECTED = "0d7cf1d2830e2b4e5ee581fd1735241ca7ad06880a287d0c1d7190ca96f5184c"
ARMS = {"A": "copy", "B": "sealed"}
DEFAULT_WARMUP = 1
DEFAULT_BLOCKS = 10
METRICS = (
    "pss_bytes",
    "memory_peak_bytes",
    "ipc_wire_bytes",
    "ipc_receiver_control_bytes",
    "application_payload_argument_bytes",
    "latency_ns",
    "last_verified_ns",
    "last_handoff_ns",
    "cpu_usage_usec",
)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def bootstrap_ci95(values, seed=42, resamples=2000):
    if not values:
        return {"low": None, "high": None}
    rng = random.Random(seed)
    n = len(values)
    meds = sorted(median(rng.choices(values, k=n)) for _ in range(resamples))
    lo = meds[max(0, int(0.025 * resamples))]
    hi = meds[min(resamples - 1, int(0.975 * resamples))]
    return {"low": lo, "high": hi}


def fingerprint(args):
    files = [
        SCRIPT,
        args.source / "benchmarks_v2/arena_fanout.py",
        args.source / "benchmarks_v2/isolation.py",
    ]
    files += [
        p
        for p in (
            args.artifacts / "_aios_native.so",
            args.artifacts / "aios-worker",
            args.artifacts / "aios-worker-v3",
            args.artifacts / "SHA256SUMS",
        )
        if p.is_file()
    ]
    hashes = {}
    for path in files:
        with path.open("rb") as stream:
            hashes[str(path)] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def save(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as stream:
        print(json.dumps(data, indent=2, allow_nan=False), file=stream)
    tmp.replace(path)


def measure_python_copy(consumers, payload_bytes):
    """Measure real 32 Python reader processes receiving an 8 MiB JSON/base64 RPC context copy."""
    import base64
    from hashlib import sha256
    from random import Random
    import selectors
    import socket
    import struct
    import subprocess
    import time
    from concurrent.futures import ThreadPoolExecutor
    from isolation import process_cgroup, tree_pss

    body = Random(42).randbytes(payload_bytes)
    expected = sha256(body).hexdigest()
    frame = json.dumps(
        {
            "context_id": "ctx-8m",
            "encoding": "base64",
            "payload": base64.b64encode(body).decode("ascii"),
        }
    ).encode("utf-8")
    del body
    reader_code = (
        "import base64, hashlib, json, os, socket, struct, sys, time; "
        "sock_path = sys.argv[1]; "
        "srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); "
        "srv.bind(sock_path); srv.listen(1); "
        "print(json.dumps({'ready': os.getpid()}), flush=True); "
        "conn, _ = srv.accept(); "
        "hdr = b''; "
        "\nwhile len(hdr) < 8:\n"
        " c = conn.recv(8 - len(hdr));\n"
        " if not c: break\n"
        " hdr += c\n"
        "n = struct.unpack('<Q', hdr)[0]; "
        "buf = bytearray(n); mv = memoryview(buf); pos = 0; "
        "\nwhile pos < n:\n"
        " got = conn.recv_into(mv[pos:], n - pos);\n"
        " if not got: break\n"
        " pos += got\n"
        "conn.close(); srv.close(); "
        "raw = bytes(buf); "
        "msg = json.loads(raw); "
        "decoded = base64.b64decode(msg['payload']); "
        "h = hashlib.sha256(decoded).hexdigest(); "
        "print(json.dumps({'sha256': h, 'bytes': len(decoded), 'finish_ns': time.perf_counter_ns()}), flush=True); "
        "sys.stdin.buffer.read(1)"
    )

    def read_events(procs):
        sel = selectors.DefaultSelector()
        pending = {p.stdout: p for p in procs}
        for stream in pending:
            sel.register(stream, selectors.EVENT_READ)
        out = {}
        try:
            deadline = time.monotonic() + 30.0
            while pending:
                events = sel.select(timeout=max(0.0, deadline - time.monotonic()))
                require(bool(events), "python copy reader timeout")
                for key, _ in events:
                    line = key.fileobj.readline()
                    require(bool(line), "python copy reader EOF")
                    out[pending.pop(key.fileobj)] = json.loads(line)
                    sel.unregister(key.fileobj)
        finally:
            sel.close()
        return [out[p] for p in procs]

    with TemporaryDirectory(prefix="a4py-", dir="/tmp") as unix_dir:
        sockets = [Path(unix_dir) / f"py{i}.sock" for i in range(consumers)]
        workers = []
        try:
            started = time.perf_counter_ns()
            for sp in sockets:
                workers.append(
                    subprocess.Popen(
                        [sys.executable, "-s", "-B", "-c", reader_code, str(sp)],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        bufsize=0,
                    )
                )
            ready = read_events(workers)
            require([r["ready"] for r in ready] == [w.pid for w in workers], "python copy readiness mismatch")

            def send_one(idx):
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                    conn.settimeout(20)
                    conn.connect(str(sockets[idx]))
                    conn.sendall(struct.pack("<Q", len(frame)))
                    conn.sendall(frame)
                return len(frame) + 8

            with ThreadPoolExecutor(max_workers=min(consumers, 16)) as pool:
                sent_bytes = list(pool.map(send_one, range(consumers)))
            del frame
            verified = read_events(workers)
            require(
                all(r["sha256"] == expected and r["bytes"] == payload_bytes for r in verified),
                "python copy digest mismatch",
            )
            pss = tree_pss([process_cgroup("self")])
            for w in workers:
                w.stdin.write(b"G")
                w.stdin.flush()
                w.stdin.close()
            for w in workers:
                require(w.wait(timeout=10) == 0, "python copy reader exit failed")
            return {
                "latency_ns": median(r["finish_ns"] - started for r in verified),
                "context_sha256": expected,
                "ipc_wire_bytes": sum(sent_bytes),
                "reader_processes": len(workers),
                **pss,
            }
        finally:
            for w in workers:
                if w.poll() is None:
                    w.kill()
                    w.wait(timeout=5)
                if w.stdin and not w.stdin.closed:
                    w.stdin.close()
                if w.stdout and not w.stdout.closed:
                    w.stdout.close()


def run_child(args):
    if args.arm == "python_copy":
        result = measure_python_copy(args.readers, SIZE)
        print(json.dumps(result, allow_nan=False), flush=True)
        return
    import arena_fanout
    import _aios_native

    require(
        Path(arena_fanout.__file__).samefile(args.source / "benchmarks_v2/arena_fanout.py"),
        "unexpected fanout implementation",
    )
    require(not getattr(_aios_native, "CONTEXT_ONLY", False), "full SDK required")
    require(
        "AIOS_NN_SHARED_PUT" not in os.environ and "AIOS_NN_DISABLE" not in os.environ,
        "unexpected context switches",
    )
    worker = args.artifacts / "aios-worker"
    result = arena_fanout.measure(args.readers, SIZE, worker, sealed=args.arm == "sealed")
    print(json.dumps(result, allow_nan=False), flush=True)


def validate(row):
    count = row["readers"]
    cg = row["cgroup_v2"]
    require(
        not cg["pids_events"]["max"]
        and not cg["memory_events"]["oom"]
        and not cg["memory_events"]["oom_kill"],
        "cgroup failure",
    )
    require(
        row["pss_processes"] == count + 1
        and row["pss_unreadable"] == 0
        and row["pss_bytes"] == row["pss_observed_bytes"] > 0,
        f"incomplete tree PSS: processes={row['pss_processes']} count={count} unreadable={row.get('pss_unreadable')}",
    )
    require(
        row["reader_processes"] == count
        and row["acl_denied"] is True
        and row["context_sha256"] == EXPECTED,
        "reader, ACL or digest mismatch",
    )
    handoffs = row["handoff_latency_ns"]
    require(
        len(handoffs) == count and min(handoffs) > 0 and row["latency_ns"] >= median(handoffs),
        "invalid verification timestamps",
    )
    if row["arm"] == "copy":
        require(
            row["application_payload_argument_bytes"] == count * SIZE
            and row["ipc_wire_bytes"] == count * (SIZE + 8)
            and row["ipc_receiver_control_bytes"] == count * 8,
            "invalid copy receipt",
        )
    else:
        require(
            row["application_payload_argument_bytes"] == 0
            and 5 * count < row["ipc_wire_bytes"] == row["ipc_receiver_control_bytes"] <= 4101 * count,
            "invalid sealed receipt",
        )
    row["memory_peak_bytes"] = cg["memory_peak_bytes"]
    row["cpu_usage_usec"] = cg["cpu_stat"]["usage_usec"]
    require(row["memory_peak_bytes"] > 0 and row["cpu_usage_usec"] > 0, "missing resource counters")
    row["last_handoff_ns"] = max(handoffs)
    row["last_verified_ns"] = row["latency_ns"] - median(handoffs) + max(handoffs)


def trial(root, args, row):
    from isolation import run_isolated

    env = {
        key: os.environ[key]
        for key in ("HOME", "PATH", "XDG_RUNTIME_DIR", "LD_LIBRARY_PATH", "LANG", "LC_ALL")
        if key in os.environ
    }
    env.update(
        PYTHONHASHSEED="0",
        PYTHONNOUSERSITE="1",
        OPENBLAS_NUM_THREADS="1",
        OMP_NUM_THREADS="1",
        PYTHONPATH=f"{args.artifacts}{os.pathsep}{args.source}{os.pathsep}{args.source / 'benchmarks_v2'}",
    )
    command = [
        sys.executable,
        "-s",
        "-B",
        str(SCRIPT),
        "--source",
        str(args.source),
        "--artifacts",
        str(args.artifacts),
        "--readers",
        str(row["readers"]),
        "--arm",
        row["arm"],
    ]
    # 32 copy workers need headroom above 1.5 GiB peak transient buffers without swap.
    mem_limit = 2560 * 2**20 if row["arm"] == "python_copy" else (2048 * 2**20 if row["readers"] >= 16 else 1536 * 2**20)
    with TemporaryDirectory(prefix="arm32-", dir=args.out) as scratch:
        env["TMPDIR"] = scratch
        stdout, meta = run_isolated(root, row["run_id"], command, env, 180, mem_limit, 1024)
    row.update(meta)
    require(meta["returncode"] == 0 and not meta["timed_out"], f"child failed: {meta['stderr_tail']}")
    row.update(json.loads(stdout))
    if row["arm"] == "python_copy":
        cg = row["cgroup_v2"]
        require(
            not cg["pids_events"]["max"]
            and not cg["memory_events"]["oom"]
            and not cg["memory_events"]["oom_kill"],
            "python_copy cgroup failure",
        )
        require(
            row["pss_processes"] == row["readers"] + 1
            and row["pss_unreadable"] == 0
            and row["pss_bytes"] == row["pss_observed_bytes"] > 0
            and row["context_sha256"] == EXPECTED,
            f"python_copy validation failed: {row}",
        )
        row["memory_peak_bytes"] = cg["memory_peak_bytes"]
        row["cpu_usage_usec"] = cg["cpu_stat"]["usage_usec"]
        return
    validate(row)


def summarize(rows, count, warmup, measured):
    group = {"readers": count, "pss_processes": count + 1, "payload_bytes": SIZE}
    selected = [r for r in rows if r["readers"] == count]
    for block in range(warmup + measured):
        block_rows = [r for r in selected if r["block"] == block]
        require(
            [r["side"] for r in block_rows] == list("ABBA")
            and all(
                r["status"] == "measured"
                and r["warmup"] == (block < warmup)
                and r["arm"] == ARMS[r["side"]]
                for r in block_rows
            ),
            "incomplete ABBA",
        )
    for arm in ARMS.values():
        mrows = [r for r in selected if r["arm"] == arm and not r["warmup"]]
        require(len(mrows) == 2 * measured, "invalid sample count")
        group[arm] = {"runs": len(mrows)}
        for field in METRICS:
            values = sorted(r[field] for r in mrows)
            group[arm][field] = {
                "median": median(values),
                "p95": values[math.ceil(0.95 * len(values)) - 1],
                "min": values[0],
                "max": values[-1],
                "ci95": bootstrap_ci95(values, seed=42 + count),
            }
    for field in ("pss_bytes", "memory_peak_bytes", "ipc_wire_bytes", "latency_ns", "last_verified_ns"):
        a, b = (group[arm][field]["median"] for arm in ARMS.values())
        group[field + "_saved"] = a - b
        group[field.removesuffix("_bytes").removesuffix("_ns") + "_saving_pct"] = (
            100.0 * (a - b) / a if a else 0.0
        )
    return group


def campaign(args):
    from isolation import prepare_delegation

    args.out.mkdir(parents=True, exist_ok=True)
    readers_list = [int(x) for x in args.readers_list.split(",") if x.strip()]
    fingerprint_before = fingerprint(args)
    save(
        args.out / "plan.json",
        {
            "kind": "context_transport_scale_32",
            "host": os.uname().nodename,
            "python": sys.version,
            "files_sha256": fingerprint_before,
            "readers": readers_list,
            "bytes_per_context": SIZE,
            "context_sha256": EXPECTED,
            "arms": ARMS,
            "order": "ABBA",
            "warmup_blocks": args.warmup,
            "measurement_blocks": args.blocks,
        },
    )
    root = prepare_delegation()
    rows = []
    python_copy_rows = []
    with (args.out / "runs.jsonl").open("w", encoding="utf-8") as stream:
        for block in range(args.warmup + args.blocks):
            for count in readers_list:
                for position, side in enumerate("ABBA"):
                    row = dict(
                        readers=count,
                        side=side,
                        arm=ARMS[side],
                        block=block,
                        position=position,
                        bytes=SIZE,
                        warmup=block < args.warmup,
                        run_id="scale32-" + uuid4().hex[:12],
                        status="failed",
                    )
                    try:
                        trial(root, args, row)
                        row["status"] = "measured"
                    except Exception as error:
                        row["failure"] = repr(error)
                        raise
                    finally:
                        print(json.dumps(row, allow_nan=False), file=stream, flush=True)
                    rows.append(row)
                if count == 32 and block >= args.warmup and not getattr(args, "native_only", False):
                    py_row = dict(
                        readers=32,
                        side="PY",
                        arm="python_copy",
                        block=block,
                        position=4,
                        bytes=SIZE,
                        warmup=False,
                        run_id="scale32-py-" + uuid4().hex[:12],
                        status="failed",
                    )
                    try:
                        trial(root, args, py_row)
                        py_row["status"] = "measured"
                    except Exception as error:
                        py_row["failure"] = repr(error)
                        raise
                    finally:
                        print(json.dumps(py_row, allow_nan=False), file=stream, flush=True)
                    python_copy_rows.append(py_row)
                print(f"block={block} readers={count} ABBA complete", flush=True)
    require(fingerprint(args) == fingerprint_before, "frozen inputs changed during experiment")
    groups = {str(count): summarize(rows, count, args.warmup, args.blocks) for count in readers_list}
    targets_met = {}
    if "32" in groups:
        g32 = groups["32"]
        sealed_mib = g32["sealed"]["pss_bytes"]["median"] / 2**20
        copy_mib = g32["copy"]["pss_bytes"]["median"] / 2**20
        native_saving_pct = round(100.0 * (copy_mib - sealed_mib) / copy_mib, 2) if copy_mib else 0.0
        native_ratio = round(copy_mib / sealed_mib, 3) if sealed_mib else 0.0
        py_pss = sorted(r["pss_bytes"] for r in python_copy_rows)
        py_mib = (median(py_pss) / 2**20) if py_pss else 0.0
        if py_pss:
            g32["python_copy"] = {
                "runs": len(python_copy_rows),
                "pss_bytes": {
                    "median": median(py_pss),
                    "p95": py_pss[math.ceil(0.95 * len(py_pss)) - 1],
                    "min": py_pss[0],
                    "max": py_pss[-1],
                    "ci95": bootstrap_ci95(py_pss, seed=132),
                },
            }
        targets_met = {
            "native_only": bool(getattr(args, "native_only", False)),
            "readers_32_sealed_pss_mib": round(sealed_mib, 3),
            "readers_32_rust_copy_pss_mib": round(copy_mib, 3),
            "readers_32_copy_pss_mib": round(copy_mib, 3),
            "sealed_vs_native_copy_saving_pct": native_saving_pct,
            "native_copy_ratio": native_ratio,
            "sealed_le_80_mib": sealed_mib <= 80.0,
            "saving_ge_80_pct": native_saving_pct >= 80.0,
            "readers_32_python_copy_pss_mib": round(py_mib, 3),
            "sealed_vs_python_copy_saving_pct": round(100.0 * (py_mib - sealed_mib) / py_mib, 2) if py_mib else 0.0,
            "sealed_le_100_mib": sealed_mib <= 100.0,
            "copy_ge_500_mib": copy_mib >= 500.0,
            "python_copy_ge_500_mib": py_mib >= 500.0,
            "acl_isolation_100pct": all(r["acl_denied"] for r in rows),
            "digest_integrity_100pct": all(r["context_sha256"] == EXPECTED for r in rows),
        }
    sys.path.insert(0, str(SCRIPT.resolve().parents[2] / "tools/live"))
    from v2_common import collect_env_meta  # noqa: E402

    save(
        args.out / "env_meta.json",
        collect_env_meta("suite2", {"native_only": bool(getattr(args, "native_only", False)), "readers": readers_list}),
    )
    summary = {
        "kind": "context_transport_scale_32",
        "total_runs": len(rows),
        "groups": groups,
        "targets": targets_met,
    }
    save(args.out / "summary.json", summary)
    with (args.out / "summary.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            [
                "readers",
                "arm",
                "runs",
                "pss_processes",
                "pss_mib",
                "pss_ci95_low_mib",
                "pss_ci95_high_mib",
                "memory_peak_mib",
                "ipc_wire_bytes",
                "latency_ms",
                "last_verified_ms",
                "cpu_ms",
            ]
        )
        for count, group in groups.items():
            for arm in ARMS.values():
                value = group[arm]
                pss = value["pss_bytes"]
                writer.writerow(
                    [
                        count,
                        arm,
                        value["runs"],
                        group["pss_processes"],
                        round(pss["median"] / 2**20, 3),
                        round(pss["ci95"]["low"] / 2**20, 3),
                        round(pss["ci95"]["high"] / 2**20, 3),
                        round(value["memory_peak_bytes"]["median"] / 2**20, 3),
                        value["ipc_wire_bytes"]["median"],
                        round(value["latency_ns"]["median"] / 1e6, 3),
                        round(value["last_verified_ns"]["median"] / 1e6, 3),
                        round(value["cpu_usage_usec"]["median"] / 1e3, 3),
                    ]
                )
    print(json.dumps(summary["targets"], indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--readers-list", default=",".join(str(x) for x in DEFAULT_READERS))
    parser.add_argument("--warmup", type=int, default=DEFAULT_WARMUP)
    parser.add_argument("--blocks", type=int, default=DEFAULT_BLOCKS)
    parser.add_argument("--native-only", action="store_true", help="Skip legacy Python JSON/base64 copy baseline and gate against native Rust copy")
    parser.add_argument("--readers", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--arm", choices=tuple(ARMS.values()) + ("python_copy",), help=argparse.SUPPRESS)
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
