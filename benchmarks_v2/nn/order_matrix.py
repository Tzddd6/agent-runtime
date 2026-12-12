"""Serial ABBA runner, evidence checks and block-level resume for order_service.

run --baseline .../aiosd --base-source .../src --candidate .../aiosd
    --candidate-source .../src --out .../orders [--resume]
summarize --out .../orders_or_single
rejudge --out .../orders_or_single
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

from order_ab import HERE, ROOT, SIZE, harness_hashes, launch, record, write
from order_judge import check, judge, sha
from order_stats import compare, load_run, read, summarize

WIDTHS = (16, 32)
SEQUENCE = "ABBA"
WARMUPS = 2
EXPLANATION = {
    "workload": "Per daemon: 1 setup order (-1), then 120 at 8/s, 4000 ms deadline. "
                "Identical single tenant and deterministic 80 ms HTTP response. "
                "Each matrix width starts with 2 full setup ABBA blocks outside the denominator.",
    "provenance": "Reconstruction. Historical release opt-evidence.tar.gz contained records, "
                  "not this driver. It used 2x60 per arm. Single tenant inferred from all "
                  "baseline_reused and delay inferred from ~82 ms model_call.",
    "publication": "Linux directory events and final file digests, per daemon and job ID. "
                   "Independent rounds may repeat IDs. Missing or incomplete watches are inconclusive.",
    "rate": "All 120 scheduled arrivals per run, including rejections, timeouts and late work.",
    "e2e_ms": "Planned arrival through last downloaded ZIP byte, all complete downloads, "
              "including late and independently rejected ZIPs. Success requires independent 3+2.",
    "strict_ms": "Planned arrival through independent public and hidden verification.",
    "attempt_ms": "All attempts through final observation, including failures and telemetry.",
    "cpu": "CPU delta across 120 scheduled orders. Cgroup includes client, daemon, "
           "workers, loopback model and external judge. Peak memory also covers setup.",
    "cpu_split": "Per accepted order: judge worker and ZIP worker from receipts; aiosd, "
                 "model service, driver and external judge from before/after counters. "
                 "Missing observations are None, never zero; unattributed is the remainder.",
    "psi_events": "Stall totals of the arm's root cgroup across the measured interval; "
                  "psi_leaf_events sums its subgroups, a subgroup present before the interval "
                  "and gone after makes it None. Observation only; no threshold or score is "
                  "derived from them.",
    "goodput": "On-time verified deliveries / seconds from first planned arrival to last observation.",
    "ci": "95% percentile bootstrap, 2000 resamples of entire paired ABBA blocks, fixed seed. "
          "Block estimates use both runs per arm. Tail quantiles by nearest rank. "
          "Goals compare pooled arms. Per-run results remain in raw evidence.",
}


def hashes(root):
    return {str(p.relative_to(root)): sha(p.read_bytes()) for p in sorted(root.rglob("*"))
            if p.is_file() and p != root / "complete.json"}


def spec(binary, source, disable):
    check(binary.name == "aiosd", "binary must be named aiosd")
    return {
        "binary": str(binary.resolve()), "source": str(source.resolve()), "disable": disable,
        "sha256": {k: sha((binary.parent / k).read_bytes())
                   for k in ("aiosd", "aios-worker", "aios-model-service")},
        "size": SIZE, "python": sys.version,
        "harness_sha256": harness_hashes(),
    }


def plan(args):
    check(args.blocks >= 10, "minimum ten measured ABBA blocks")
    sources = {"A": args.base_source, "B": args.candidate_source}
    return {
        "schema": "nn.order.abba.v1", "sequence": SEQUENCE, "widths": list(WIDTHS),
        "host": list(os.uname()), "warmup_blocks": WARMUPS, "blocks": args.blocks,
        "machine_hash": sha(Path("/etc/machine-id").read_bytes()),
        "methods": EXPLANATION,
        "manifest_sha256": {k: sha((src / "FILES.sha256").read_bytes()) for k, src in sources.items()},
        "evaluator_sha256": {k: sha((src / "aios/tool/engineering.py").read_bytes())
                             for k, src in sources.items()},
        "runner_sha256": {k: sha((HERE / k).read_bytes())
                          for k in ("order_matrix.py", "order_stats.py")},
        "arms": {"A": spec(args.baseline, sources["A"], ""),
                 "B": spec(args.candidate, sources["B"], args.disable)},
    }


def paths(block):
    for slot, label in enumerate(SEQUENCE):
        yield label, block / f"{slot}-{label}"


def schedule(root, layout):
    check(layout["sequence"] == SEQUENCE and layout["warmup_blocks"] == WARMUPS
          and layout["widths"] == list(WIDTHS) and layout["blocks"] >= 10, "invalid ABBA plan")
    for width in WIDTHS:
        for phase, count in [("warmup", WARMUPS), ("measure", layout["blocks"])]:
            for i in range(count):
                yield width, phase, root / f"w{width}" / f"{phase}-{i:02d}"


def completed(block):
    records = list(block.glob("attempt-*/complete.json"))
    check(len(records) <= 1, f"{block}: duplicate completed trials")
    if records:
        folder = records[0].parent
        check(read(records[0]) == hashes(folder), f"{block}: changed sealed evidence")
        return folder
    return None


def collect(folder, layout, width):
    result = {"A": [], "B": []}
    for label, path in paths(folder):
        expected = {**layout["arms"][label], "width": width}
        result[label].append(load_run(path, expected))
    return result


def execute(out, layout):
    for width, phase, block in schedule(out, layout):
        if completed(block):
            continue
        block.mkdir(parents=True, exist_ok=True)
        prior = sorted(block.glob("attempt-*"))
        for old in prior:
            for config in old.glob("*/config.json"):
                group = Path(read(config)["cgroup"])
                check(not group.exists(), f"{old}: previous service may still be running")
        folder = block / f"attempt-{len(prior) + 1:03d}"
        folder.mkdir()
        for label, path in paths(folder):
            print("Running", path, flush=True)
            arm = layout["arms"][label]
            launch(SimpleNamespace(binary=Path(arm["binary"]), source=Path(arm["source"]),
                                   width=width, size=SIZE, disable=arm["disable"], out=path,
                                   daemon_env={}))
        collect(folder, layout, width)
        write(folder / "complete.json", hashes(folder))


def analyze(out):
    if not (out / "plan.json").exists():
        run = load_run(out)
        return {"kind": "diagnostic", "methods": EXPLANATION, "width": run["config"]["width"],
                "summary": summarize([run])}
    layout = read(out / "plan.json")
    measured = {w: [] for w in WIDTHS}
    missing, interrupted, warmups = [], [], {}
    for width, phase, block in schedule(out, layout):
        folder = completed(block)
        interrupted.extend(str(p.relative_to(out)) for p in sorted(block.glob("attempt-*"))
                           if p != folder)
        if not folder:
            missing.append(str(block.relative_to(out)))
            continue
        paired = collect(folder, layout, width)
        if phase == "measure":
            measured[width].append(paired)
        else:
            warmups[str(block.relative_to(out))] = {k: summarize(v) for k, v in paired.items()}
    return {
        "kind": "ablation" if layout["arms"]["B"]["disable"] else "order_abba",
        "methods": EXPLANATION, "all_blocks_complete": not missing,
        "missing_blocks": missing, "interrupted_attempts": interrupted, "warmup_only": warmups,
        "widths": {str(w): compare(blocks) for w, blocks in measured.items()
                   if len(blocks) == layout["blocks"] and not missing},
    }


def rejudge(out):
    if (out / "plan.json").exists():
        folders = [completed(block) for _, _, block in schedule(out, read(out / "plan.json"))]
        check(all(folders), "finish all scheduled blocks before matrix-wide rejudge")
        targets = [path for folder in folders for _, path in paths(folder)]
    else:
        targets = [out]
    checked = errors = 0
    with (out / "rejudge.jsonl").open("x") as _:
        pass
    for path in targets:
        run = load_run(path)
        for row in [read(path / "warmup.json"), *run["rows"]]:
            if not row["verified"]:
                continue
            i = row["index"]
            result = {"arm": str(path.relative_to(out)), "index": i, "zip_sha256": row["zip_sha256"]}
            try:
                result["judge"] = judge((path / f"{i:04d}.zip").read_bytes(), row["job_id"])
                result["passed"] = result["judge"]["passed"]
            except Exception as exc:
                result.update(passed=False, error=str(exc))
            checked += 1
            errors += int(not result["passed"])
            record(out / "rejudge.jsonl", result)
    print(f"{checked} verified ZIPs including setup, {errors} mismatches")
    check(checked and not errors, "no verified ZIPs or independent rejudge mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--baseline", type=Path, required=True)
    run.add_argument("--base-source", type=Path, required=True)
    run.add_argument("--candidate", type=Path, required=True)
    run.add_argument("--candidate-source", type=Path, default=ROOT)
    run.add_argument("--blocks", type=int, default=10)
    run.add_argument("--disable", default="", help="AIOS_NN_DISABLE for B, labels matrix as ablation")
    run.add_argument("--resume", action="store_true")
    for p in (run, commands.add_parser("summarize"), commands.add_parser("rejudge")):
        p.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "run" and not args.resume:
        args.out.mkdir(parents=True, exist_ok=False)
    with (args.out / "orders.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.command == "rejudge":
            rejudge(args.out)
            return
        if args.command == "run":
            layout = plan(args)
            file = args.out / "plan.json"
            if args.resume:
                check(read(file) == layout, "resume blocked by changed inputs")
            else:
                write(file, layout)
            execute(args.out, layout)
            check(layout == plan(args), "inputs changed during ABBA")
        results = analyze(args.out)
        write(args.out / "summary.json", results)
        print(json.dumps(results.get("summary") or {"summary": str(args.out / "summary.json"),
                                                   "all_blocks_complete": results["all_blocks_complete"]}))


if __name__ == "__main__":
    main()
