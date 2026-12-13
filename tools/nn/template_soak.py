"""Isolated worker-pair stress, no model calls. Never count these as orders."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import sysconfig
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks_v2"))
sys.path.insert(0, str(ROOT / "benchmarks_v2/nn"))
from isolation import counters, prepare_delegation
from order_judge import RESPONSE, check, sha, unpack

MODES = ("base", "freeze", "prepare", "both")


def sample(pid, origin, depth, role):
    """Only inspect our templates and their own descendants. Never enter a namespace."""
    stat = Path(f"/proc/{pid}/stat")
    identity = stat.read_text().rsplit(")", 1)[-1].split()[19]
    item = dict(pid=pid, starttime=identity, role=role, depth=depth, elapsed_ms=(time.monotonic() - origin)*1000)
    try:
        rows = Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines()
        fields = {"Private_Dirty", "Pss", "Pss_Anon", "Shared_Dirty"}
        item["kib"] = {line.split(":")[0]: int(line.split()[1])
                       for line in rows if line.split(":")[0] in fields}
        check(fields == set(item["kib"]), "incomplete smaps")
    except PermissionError:
        item["kib"] = None
    if stat.read_text().rsplit(")", 1)[-1].split()[19] != identity:
        return []
    observations = [item]
    if depth < 2:
        for child in Path(f"/proc/{pid}/task/{pid}/children").read_text().split():
            try:
                observations.extend(sample(int(child), origin, depth+1, role))
            except (FileNotFoundError, ProcessLookupError):
                pass
    return observations


def profile(proc, path, start):
    # The expensive sampler is a separate experiment, never enabled during
    # throughput measurement. It holds no control descriptors in the worker.
    roles = {}
    skipped = Counter()
    with path.open() as stream, path.with_name("smaps.jsonl").open("x") as trace:
        while proc.poll() is None:
            while len(roles) < 2:
                offset = stream.tell()
                line = stream.readline()
                if not line.endswith("\n"):
                    stream.seek(offset)
                    break
                record = json.loads(line)
                if record["kind"] == "template" and record["phase"] == "start":
                    roles[record["role"]] = record["pid"]
            for role, pid in roles.items():
                try:
                    for item in sample(pid, start, 0, role):
                        trace.write(json.dumps(item) + "\n")
                except (OSError, ValueError, IndexError) as error:
                    skipped[type(error).__name__] += 1
            time.sleep(.05)
    return dict(skipped)


def run(args):
    check(os.geteuid() != 0 and [n for _, n in socket.if_nameindex()] == ["lo"],
          "use private networking under a delegated non-root account")
    root = prepare_delegation()
    limits = {k: (root / k).read_text().strip() for k in ("cpu.max", "memory.max", "memory.swap.max")}
    check(limits == {"cpu.max": "200000 100000", "memory.max": str(1 << 30), "memory.swap.max": "0"},
          "unexpected service cgroup limits")
    attempts = root / "attempts"
    attempts.mkdir()
    (attempts / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    check(args.archive.stat().st_size <= 8 << 20, "oversized fixture")
    data = args.archive.read_bytes()
    check(sha(data) == args.sha256, "wrong staged archive digest")
    _, tree = unpack(data)
    lib = (Path(sys.base_prefix) / "lib" / sysconfig.get_config_var("LDLIBRARY")).resolve(strict=True)
    env = dict(PATH="/usr/bin:/bin", LANG="C.UTF-8", PYTHONDONTWRITEBYTECODE="1",
               AIOS_TEST_CGROUP_ROOT=str(attempts), AIOS_NN_COW_COUNTERS="1",
               AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS="1",
               AIOS_TEST_PYTHON_ZYGOTE=f"{lib},{sys.executable},{ROOT}")
    if args.mode != "base":
        env["AIOS_NN_TEMPLATE_COW"] = args.mode
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    out = args.out
    out.mkdir(parents=True, exist_ok=False)
    inputs = dict(scored=False, kind="worker_pairs", mode=args.mode, lanes=4, rounds=args.rounds,
                  smaps=args.smaps, archive_sha256=sha(data), source_tree=tree, cgroup=str(root),
                  limits=limits, libpython=str(lib), binary_sha256=sha(args.binary.read_bytes()),
                  worker_sha256=sha(args.worker.read_bytes()), python=sys.version)
    (out / "config.json").write_text(json.dumps(inputs, indent=2))
    receipts = out / "pairs.jsonl"
    with tempfile.TemporaryDirectory(dir=out) as temp:
        scratch = Path(temp)
        env.update(HOME=temp, TMPDIR=temp)
        files = scratch / "correct_files.json"
        files.write_text(json.dumps(RESPONSE))
        archive = scratch / "delivery.zip"
        archive.write_bytes(data)
        command = [args.binary, args.worker, scratch / "work", files, archive, str(args.rounds)]
        before = counters(root)
        start = time.monotonic()
        with receipts.open("xb") as log, (out / "worker.log").open("xb") as err:
            with subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=err) as proc:
                skipped = profile(proc, receipts, start) if args.smaps else None
                rc = proc.wait()
        elapsed = time.monotonic() - start
        after = counters(root)
        check(sha(archive.read_bytes()) == args.sha256, "fixture changed")
    leftovers = [p.name for p in attempts.iterdir() if p.is_dir()]
    result = dict(before=before, after=after, elapsed_s=elapsed, rc=rc,
                  leftovers=leftovers, incomplete_samples=skipped)
    (out / "run.json").write_text(json.dumps(result, indent=2))
    check(rc == 0 and not leftovers and not after["memory_events"]["oom_kill"],
          f"soak failure in {out}, inspect worker.log")
    print(out, args.mode, "pairs", 4*args.rounds, "elapsed_s", round(elapsed, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "worker", "archive", "out"):
        parser.add_argument("--"+name, type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--mode", required=True, choices=MODES)
    parser.add_argument("--rounds", type=int, required=True)
    parser.add_argument("--smaps", action="store_true")
    options = parser.parse_args()
    check(options.rounds > 0, "positive number of rounds required")
    run(options)
