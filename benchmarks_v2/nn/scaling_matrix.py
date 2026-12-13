"""Paired scaling runs. Acquires an output lock; caller holds the NN host lock.

Each trial runs the existing three-size probe in its original delegated units.
Failures are sealed and reported. Only interrupted (unsealed) blocks can restart.
"""
import argparse
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import random
from statistics import fmean, median
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
SIZES = {"jobs": (0, 1000, 10000), "dag": (100, 1000, 10000)}
SEQUENCE = "ABBA"
WARMUPS = 2


def check(ok, message):
    if not ok:
        raise ValueError(message)


def write(path, data):
    temp = path.with_suffix(".pending")
    temp.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    temp.replace(path)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def plan(args):
    probe = HERE / args.probe
    files = [Path(__file__), probe / "build.sh", probe / "run.sh",
             probe / ("job_scaling.rs" if args.probe == "jobs" else "dag_scaling.rs")]
    return {
        "schema": "nn.scale.abba.v1", "probe": args.probe, "sequence": SEQUENCE,
        "sizes": list(SIZES[args.probe]), "warmups": WARMUPS, "blocks": args.blocks,
        "host": list(os.uname()), "machine_sha256": digest(Path("/etc/machine-id")),
        "python": sys.version, "disabled": os.environ.get("AIOS_NN_DISABLE", ""),
        "harness": {str(f.relative_to(HERE)): digest(f) for f in files},
        "arms": {a: {"path": str(p.resolve(strict=True)), "sha256": digest(p)}
                 for a, p in (("A", args.baseline), ("B", args.candidate))},
        "limits": {"cpu_quota": "200%", "memory": "1G", "swap": 0},
    }


def quantile(xs, q):
    return sorted(xs)[math.ceil(len(xs) * q) - 1]


def validate(kind, size, row, disabled):
    check(row["disabled"] == disabled, "unexpected ablation")
    if kind == "dag":
        check(row["nodes"] == row["completed"] == size and row["events"] == 2 * size
              and row["width"] == 8 and row["strategy"] == "drf"
              and row["durable"] is False, "DAG contract mismatch")
        metrics = {"elapsed_us": row["elapsed_us"]}
    else:
        samples = row["samples"]
        check(row["history"] == size and row["window"] == 16 and row["verified_after_restart"] is True,
              "job store contract mismatch")
        check([(s["id"], s["status"]) for s in samples] ==
              [(f"newjob{i:06}", status) for i in range(16)
               for status in ("queued", "running", "succeeded")], "job lifecycle mismatch")
        metrics = {"first_load_us": row["first_load_us"]}
        for key in ("save_us", "load_us"):
            values = [s[key] for s in samples]
            check(all(isinstance(v, int) and v >= 0 for v in values), "invalid observation")
            metrics["median_" + key] = median(values)
            metrics["p95_" + key] = quantile(values, .95)
    check(all(math.isfinite(v) and v >= 0 for v in metrics.values()), "invalid timing")
    return metrics


def seal(root):
    return {str(p.relative_to(root)): digest(p) for p in sorted(root.rglob("*"))
            if p.is_file() and p != root / "complete.json"}


def run_trial(folder, layout, position, arm):
    kind = layout["probe"]
    out = folder / f"{position}-{arm}"
    command = ["bash", str(HERE / kind / "run.sh"), layout["arms"][arm]["path"], str(out)]
    start = time.time_ns()
    write(folder / f"{position}-start.json", {"time_ns": start, "command": command})
    with (folder / f"{position}.log").open("xb") as log:
        rc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False).returncode
    trial = {"arm": arm, "position": position, "returncode": rc, "start_ns": start,
             "end_ns": time.time_ns(), "observations": {}}
    for size in layout["sizes"]:
        try:
            if kind == "dag":
                check(int((out / f"{size}.exit").read_text()) == 0, "DAG process failed")
            data = json.loads((out / f"{size}.json").read_text())
            result = {"metrics": validate(kind, size, data, layout["disabled"])}
        except (OSError, ValueError, TypeError, KeyError, OverflowError) as exc:
            result = {"error": str(exc)}
        trial["observations"][str(size)] = result
    write(folder / f"{position}-trial.json", trial)


def run_block(block, layout, args):
    block.mkdir(exist_ok=True)
    prior = sorted(block.glob("attempt-*"))
    done = [p for p in prior if (p / "complete.json").exists()]
    check(len(done) <= 1, "duplicate sealed blocks")
    if done:
        folder = done[0]
        check(seal(folder) == json.loads((folder / "complete.json").read_text()),
              f"changed evidence in {folder}")
    else:
        folder = block / f"attempt-{len(prior)+1:03d}"
        folder.mkdir()
        for i, arm in enumerate(SEQUENCE):
            check(plan(args) == layout, "inputs changed between trials")
            print(folder, i, arm, flush=True)
            run_trial(folder, layout, i, arm)
        check(plan(args) == layout, "inputs changed during trial")
        write(folder / "complete.json", seal(folder))
    trials = [json.loads((folder / f"{i}-trial.json").read_text()) for i in range(4)]
    return trials, [str(p.relative_to(args.out)) for p in prior if p != folder]


def interval(pairs):
    # Resample intact blocks, preserving pairing and both observations per arm.
    def stats(blocks):
        a = fmean(x for x, _ in blocks)
        b = fmean(y for _, y in blocks)
        return {"baseline": a, "candidate": b, "difference": b-a,
                "reduction": 1-b/a if a else None}
    point = stats(pairs)
    rng = random.Random(20261212)
    draws = [stats(rng.choices(pairs, k=len(pairs))) for _ in range(2000)]
    ci = {}
    for key in point:
        vals = [d[key] for d in draws]
        ci[key] = None if None in vals else [quantile(vals, q) for q in (.025, .975)]
    return {"mean": point, "ci95": ci, "block_pairs": pairs}


def execute(args):
    layout = plan(args)
    path = args.out / "plan.json"
    if args.resume:
        check(json.loads(path.read_text()) == layout, "cannot resume with changed inputs")
    else:
        write(path, layout)
    failures, interrupted, measured = [], [], []
    for phase, count in [("warmup", WARMUPS), ("measure", args.blocks)]:
        for index in range(count):
            block = args.out / f"{phase}-{index:02d}"
            trials, prior = run_block(block, layout, args)
            interrupted.extend(prior)
            for row in trials:
                if row["returncode"] or any("error" in s for s in row["observations"].values()):
                    failures.append({"block": block.name, **row})
            if phase == "measure":
                measured.append(trials)
    results = {}
    if not failures:
        for size in map(str, layout["sizes"]):
            results[size] = {}
            for metric in measured[0][0]["observations"][size]["metrics"]:
                pairs = [[fmean(r["observations"][size]["metrics"][metric] for r in block if r["arm"] == a)
                          for a in "AB"] for block in measured]
                results[size][metric] = interval(pairs)
    summary = {"probe": args.probe, "warmup_blocks": WARMUPS, "measured_blocks": len(measured),
               "failed_trials": failures, "interrupted_attempts": interrupted,
               "status": "failed" if failures else "measured", "results": results,
               "method": "Per-block arm means, paired bootstrap over 10+ ABBA blocks, 2000 draws, seed 20261212. "
                         "Difference = B - A, reduction = 1 - B/A. P95 uses nearest rank per trial. "
                         "Failed trials invalidate the matrix. Interrupted attempts are retained separately."}
    write(args.out / "summary.json", summary)
    write(args.out / "index.json", {str(f.relative_to(args.out)): digest(f)
                                  for f in [path, args.out / "summary.json",
                                            *sorted(args.out.glob("*/attempt-*/complete.json"))]})
    return int(bool(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--probe", choices=SIZES, required=True)
    for option in ("baseline", "candidate", "out"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--blocks", type=int, default=10)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    check(args.blocks >= 10, "at least ten measured blocks required")
    args.out = args.out.resolve()
    if not args.resume:
        args.out.mkdir(parents=True)
    with (args.out / "matrix.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return execute(args)


if __name__ == "__main__":
    sys.exit(main())
