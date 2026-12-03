"""Rotate fresh DZH, original CP and prototype services through the identical HTTP grader."""

import argparse
import gzip
import json
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dzh-root", required=True, type=Path)
    parser.add_argument("--cp-binary", required=True, type=Path)
    parser.add_argument("--prototype-binary", type=Path, default=HERE.parent / "target/release/rust-runtime")
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--arrival-ms", type=int, default=25)
    parser.add_argument("--deadline-ms", type=int, default=30000)
    parser.add_argument("--output", type=Path, required=True, help="gzip-compressed JSON")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    arms = [("cp-original", ["--binary", args.cp_binary]),
            ("dzh", ["--dzh-root", args.dzh_root]),
            ("prototype", ["--binary", args.prototype_binary, "--send-deadline"]),
            ("prototype-segmented", ["--binary", args.prototype_binary, "--send-deadline", "--segmented"])]
    records = []
    with tempfile.TemporaryDirectory() as directory:
        output = Path(directory) / "run.json"
        for i in range(args.rounds):
            offset = i % len(arms)
            for name, options in arms[offset:] + arms[:offset]:
                subprocess.run([sys.executable, "-B", HERE / "http_delivery.py", *options,
                                "--label", name, "--jobs", str(args.jobs), "--arrival-ms",
                                str(args.arrival_ms), "--deadline-ms", str(args.deadline_ms),
                                "--output", output], check=True, stdout=subprocess.DEVNULL)
                report = json.loads(output.read_text())
                records.append({"round": i + 1, **report})
                print(i + 1, name, report["summary"]["verified"], "/", args.jobs, flush=True)
    summaries = {}
    for name, _ in arms:
        rows = [r["summary"] for r in records if r["label"] == name]
        summaries[name] = {field: sum(row[field] for row in rows)
                           for field in ("arrived", "admitted", "verified", "on_time", "refused", "failed", "timeout")}
        observed = [r["verified_p95_ms"] for r in rows if r["verified_p95_ms"] is not None]
        summaries[name]["median_round_verified_p95_ms"] = statistics.median(observed) if observed else None
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump({"schema": 1, "rounds": args.rounds, "summary": summaries, "runs": records}, stream)
    print(json.dumps(summaries, indent=2))


if __name__ == "__main__":
    main()
