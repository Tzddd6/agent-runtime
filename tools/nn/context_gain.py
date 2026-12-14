"""NN-only native context ABBA. The B4 lane calls the frozen sample unchanged.

The transport lane is separate: it switches the existing arena_fanout.measure
between authenticated Unix copy and sealed-fd delivery on the *full* SDK.
Publisher/reader snapshots run in independent, unscored preflight processes.
"""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
from random import Random
import statistics
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from uuid import uuid4


SOURCE = Path(__file__).resolve().parents[2]
BENCH = SOURCE / "benchmarks_v2"
sys.path.insert(0, str(BENCH))
PARAMETERS = {"consumers": 8, "bytes": 8 * 2**20}
EXPECTED_SHA256 = "0d7cf1d2830e2b4e5ee581fd1735241ca7ad06880a287d0c1d7190ca96f5184c"
# Each role-specific binary is built from the same checkout and uses the same
# context implementation as the general SDK and worker.
# Values: (stage on put, context-only publisher, context-only reader)
PROFILES = {
    "default": (False, False, False),
    "direct": (True, False, False),
    "publisher": (False, True, False),
    "reader": (False, False, True),
    "both_roles": (False, True, True),
    "direct_publisher": (True, True, False),
    "direct_reader": (True, False, True),
    "combined": (True, True, True),
}
SCREEN = {
    "direct": ("default", "direct"),
    "publisher": ("default", "publisher"),
    "reader": ("default", "reader"),
    "add_direct": ("both_roles", "combined"),
    "add_publisher": ("direct_reader", "combined"),
    "add_reader": ("direct_publisher", "combined"),
}
PAIRS = {"b4": ("default", "combined"), "transport": ("copy", "sealed")}
METRICS = ("pss_bytes", "latency_ns", "ipc_wire_bytes", "application_payload_argument_bytes",
           "memory_peak_bytes", "cpu_usage_usec")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, value):
    with path.open("x") as stream:
        print(json.dumps(value, allow_nan=False, indent=2), file=stream)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def layout(scratch, artifacts, release):
    """Only private import/executable paths differ. Never touch frozen artifacts."""
    profiles = {}
    for name, (_, publisher, reader) in PROFILES.items():
        root = scratch / name
        root.mkdir()
        sdk = release / "examples/libcontext_sdk.so" if publisher else artifacts / "_aios_native.so"
        worker = release / "aios-context-reader" if reader else artifacts / "aios-worker"
        (root / "_aios_native.so").symlink_to(sdk.resolve(strict=True))
        (root / "aios-worker").symlink_to(worker.resolve(strict=True))
        profiles[name] = root
    return profiles


def profile_proof(profiles, artifacts):
    paths = {"general_companion": artifacts / "aios-worker-v3"}
    for name, root in profiles.items():
        for component in ("_aios_native.so", "aios-worker"):
            paths[f"{name}/{component}"] = (root / component).resolve(strict=True)
    hashes = {path: digest(path) for path in set(paths.values())}
    return {name: {"source": str(path), "sha256": hashes[path]} for name, path in paths.items()}


def child(action, profile, directory):
    """Separate transport or instrumented process. The timed B4 never runs this."""
    require(sys.stdin.buffer.read(1) == b"G", "missing cgroup gate")
    from arena_fanout import measure
    from isolation import process_cgroup
    import _aios_native

    root = Path(directory)
    require(Path(_aios_native.__file__).samefile(root / "_aios_native.so"), "unexpected SDK")
    direct, small_sdk, small_reader = PROFILES[profile]
    require(getattr(_aios_native, "CONTEXT_ONLY", False) is small_sdk, "unexpected SDK profile")
    require((os.getenv("AIOS_NN_SHARED_PUT") == "1") is direct, "incorrect staging switch")
    worker = root / "aios-worker"
    if action == "verify-store":
        sys.path.insert(0, str(SOURCE / "tests"))
        from test_native_shared_put import run_child
        run_child()
        return {"store_verified": True}
    snapshots = {}

    def observe(phase):
        from context_timeline import sample

        publisher = sample(os.getpid())
        snapshots[phase] = {"publisher": publisher}
        if phase != "verified":
            return
        group = process_cgroup("self")
        pids = set(map(int, (group / "cgroup.procs").read_text().split()))
        pids.remove(os.getpid())
        require(len(pids) == PARAMETERS["consumers"], f"unexpected readers {pids}")
        expected = worker.resolve() if small_reader else worker.resolve().with_name("aios-worker-v3")
        for pid in pids:
            require(Path(f"/proc/{pid}/exe").samefile(expected), f"unexpected reader {pid}")
        readers = [sample(pid) for pid in sorted(pids)]
        inodes = publisher["context_inodes"]
        require(len(inodes) == 1 and all(row["context_inodes"] == inodes for row in readers),
                "readers and publisher must hold the same sealed inode")
        put = snapshots["put"]["publisher"]["context_inodes"]
        require(put == (inodes if direct else []), "staging path missed")
        snapshots[phase].update(readers=readers, executable=str(expected))

    row = measure(PARAMETERS["consumers"], PARAMETERS["bytes"], worker,
                  sealed=action != "copy", observe=observe if action == "inspect" else None)
    if snapshots:
        row["snapshots"] = snapshots
    return row


def isolated(root, run_id, action, profile, directory, scratch):
    from isolation import run_isolated

    env = {key: os.environ[key] for key in ("HOME", "PATH", "XDG_RUNTIME_DIR", "LD_LIBRARY_PATH",
                                            "LANG", "LC_ALL") if key in os.environ}
    env.update(PYTHONPATH=os.pathsep.join(map(str, (BENCH, directory, SOURCE))),
               PYTHONHASHSEED="0", PYTHONNOUSERSITE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    if PROFILES[profile][0]:
        env["AIOS_NN_SHARED_PUT"] = "1"
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "_child", action, profile, str(directory)]
    with TemporaryDirectory(prefix="context-", dir=scratch) as temp:
        env["TMPDIR"] = temp
        stdout, meta = run_isolated(root, run_id, command, env, 120, 1536 * 2**20, 768)
    if meta["returncode"] != 0:
        return {"status": "failed", **meta}
    try:
        return {"status": "measured", **meta, **json.loads(stdout.splitlines()[-1])}
    except (IndexError, ValueError):
        return {"status": "invalid_output", **meta}


def b4(root, run_id, profile, directory, scratch):
    from run_all import sample

    args = SimpleNamespace(source=SOURCE, artifacts=directory, context_transport="sealed-arena",
                           v3=True, v0_compat=False, scratch=scratch, timeout=120, memory_mib=1536,
                           pids_max=768, docker_image="", disabled=[], shared_put=PROFILES[profile][0])
    return sample(root, run_id, "B4", PARAMETERS, "aios", args)


def validate(row):
    require(row["status"] == "measured" and row["returncode"] == 0 and not row["timed_out"],
            f"child failed: {row.get('stderr_tail')}")
    cg = row["cgroup_v2"]
    require(not cg["pids_events"]["max"] and not cg["memory_events"]["oom"]
            and not cg["memory_events"]["oom_kill"], "cgroup limit failure")
    row["memory_peak_bytes"] = cg["memory_peak_bytes"]
    row["cpu_usage_usec"] = cg["cpu_stat"]["usage_usec"]
    require(all(type(value) is int and value > 0 for value in
                (row["memory_peak_bytes"], row["cpu_usage_usec"])), "invalid cgroup counters")
    if row["action"] == "verify-store":
        require(row["store_verified"] is True, "context storage regression")
        return
    count = PARAMETERS["consumers"]
    require(row["pss_processes"] == count + 1 and row["pss_unreadable"] == 0
            and row["pss_bytes"] == row["pss_observed_bytes"] > 0, "incomplete tree PSS")
    require(row["reader_processes"] == count and len(row["handoff_latency_ns"]) == count
            and row["acl_denied"] is True and row["context_sha256"] == EXPECTED_SHA256,
            "wrong input, ACL or fanout")
    require(all(type(value) in (int, float) and math.isfinite(value) and value > 0
                for value in [row["latency_ns"], *row["handoff_latency_ns"]]),
            "invalid reader timing")
    if row["action"] == "copy":
        payload = count * PARAMETERS["bytes"]
        require(row["application_payload_argument_bytes"] == payload
                and row["ipc_wire_bytes"] == payload + count * 8
                and row["ipc_receiver_control_bytes"] == count * 8, "invalid copy receipt")
    else:
        require(row["application_payload_argument_bytes"] == 0
                and 5 * count < row["ipc_wire_bytes"] == row["ipc_receiver_control_bytes"] <= 4101 * count,
                "invalid sealed receipt")


def quantile(values, p):
    import math

    return sorted(values)[math.ceil(p * len(values)) - 1]


def report(rows, pair):
    measured = [row for row in rows if row["pair"] == pair and not row["warmup"]]
    blocks = {}
    for row in measured:
        blocks.setdefault(row["block"], []).append(row)
    require(blocks and all([item["side"] for item in block] == list("ABBA")
                           for block in blocks.values()), "incomplete ABBA")
    result = {"measured_blocks": len(blocks), "pss_goal_applicable": pair == "b4"}
    for side in "AB":
        arm = [row for row in measured if row["side"] == side]
        stats = {}
        for field in METRICS:
            values = [row[field] for row in arm]
            stats[field] = {"median": statistics.median(values),
                            "p95": quantile(values, .95), "p99": quantile(values, .99)}
        result[side] = {"profile": arm[0]["variant"], "runs": len(arm), **stats}
    paired = [[row["pss_bytes"] for row in block] for block in blocks.values()]

    def saving(samples):
        a = statistics.median(x for s in samples for x in (s[0], s[3]))
        b = statistics.median(x for s in samples for x in (s[1], s[2]))
        return (a - b) * 100 / a

    result["pss_saving_pct"] = saving(paired)
    result["pss_saving_pct_ci95"] = None
    if len(paired) >= 10:
        rng = Random(79991)
        values = [saving(rng.choices(paired, k=len(paired))) for _ in range(5000)]
        result["pss_saving_pct_ci95"] = [quantile(values, q) for q in (.025, .975)]
    if pair == "b4":
        result["point_estimate_reaches_20_pct"] = result["pss_saving_pct"] >= 20
    return result


def campaign(args, frozen, scratch):
    from isolation import prepare_delegation

    out = args.out
    profiles = layout(scratch, frozen / "artifacts", args.release)
    proof = profile_proof(profiles, frozen / "artifacts")
    pairs = {**SCREEN, **PAIRS} if args.phase == "screen" else PAIRS
    warmup, measured = (0, 1) if args.phase == "screen" else (2, 10)
    save(out / "plan.json", {
        "phase": args.phase, "scored": False, "label": args.label, "host": os.uname().nodename,
        "commit": (frozen / "commit").read_text().strip(), "python": sys.version,
        "source_sha256": digest(frozen / "source.sha256"), "artifacts": proof,
        "parameters": PARAMETERS, "profiles": {
            name: {"shared_put": direct, "context_only_sdk": publisher, "context_only_reader": reader}
            for name, (direct, publisher, reader) in PROFILES.items()
        },
        "pairs": pairs, "order": "ABBA", "warmup_blocks": warmup, "measurement_blocks": measured,
        "transport": "Full SDK and full worker in both arms; shared put disabled in both",
        "bootstrap": "5000 draws of whole measured blocks, seed 79991, percentile CI, >=10 blocks",
    })
    root = prepare_delegation()
    rows = []
    with (out / "runs.jsonl").open("x") as stream:
        def trial(pair, block, side, variant, action, profile, is_warmup=False):
            run_id = "context-" + uuid4().hex[:12]
            row = dict(run_id=run_id, pair=pair, block=block, side=side, variant=variant,
                       warmup=is_warmup, profile=profile, action=action, scored=False)
            try:
                if action == "b4":
                    row.update(b4(root, run_id, profile, profiles[profile], scratch))
                else:
                    row.update(isolated(root, run_id, action, profile, profiles[profile], scratch))
                validate(row)
            except Exception as error:
                row["status"] = "failed"
                row["failure"] = repr(error)
                raise
            finally:
                print(json.dumps(row, allow_nan=False), file=stream, flush=True)
            rows.append(row)

        for profile in ("publisher", "combined"):
            trial("preflight", 0, "-", profile, "verify-store", profile)
        for profile in profiles:
            trial("preflight", 0, "-", profile, "inspect", profile)
        print("Both SDK tests and all eight profile receipts verified", flush=True)
        for pair, (left, right) in pairs.items():
            for block in range(warmup + measured):
                for side in "ABBA":
                    variant = left if side == "A" else right
                    action, profile = (variant, "default") if pair == "transport" else ("b4", variant)
                    trial(pair, block, side, variant, action, profile, block < warmup)
                print(pair, block + 1, "/", warmup + measured, flush=True)
    require(profile_proof(profiles, frozen / "artifacts") == proof, "binaries changed during experiment")
    summary = {pair: report(rows, pair) for pair in pairs}
    save(out / "summary.json", {"scored": False, "pairs": summary})
    for pair, result in summary.items():
        print(pair, result["pss_saving_pct"], result["pss_saving_pct_ci95"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--phase", choices=("screen", "load"), required=True)
    args = parser.parse_args()
    frozen = args.root / "frozen" / args.label
    require((frozen / "src").resolve(strict=True) == SOURCE, "run from frozen source")
    args.out.mkdir(exist_ok=True)
    require(not any(args.out.iterdir()), "new output directory required")
    with TemporaryDirectory(prefix="context-gain-", dir=args.root / "diagnostic") as scratch:
        campaign(args, frozen, Path(scratch))


if __name__ == "__main__":
    if sys.argv[1:2] == ["_child"]:
        print(json.dumps(child(*sys.argv[2:]), allow_nan=False), flush=True)
    else:
        main()
