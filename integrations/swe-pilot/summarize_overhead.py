"""Summarize matched native-openEuler Docker and DZH overhead samples."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from statistics import median


LIFECYCLE = ["queued", "allocated", "worker_spawn", "container_exec", "worker_exit", "completed"]
NS_PER_MS = 1_000_000


def read_rows(path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def check(condition, message):
    if not condition:
        raise ValueError(message)


def describe(values):
    ordered = sorted(values)
    return {
        "n": len(values),
        "p50_ms": median(ordered),
        "p95_ms": ordered[math.ceil(0.95 * len(ordered)) - 1],
    }


def phases(row, events):
    run = row["run_id"]
    start, spawn, finish = (row[key] for key in ("started_ns", "host_spawn_ns", "finished_ns"))
    check(start <= spawn <= finish, f"{run}: inconsistent caller timestamps")
    check(row["exit_code"] == 0, f"{run}: command failed ({row['exit_code']})")
    check(row["mode"] in {"plain", "probe"}, f"{run}: unknown mode")
    check(row["backend"] in {"direct", "dzh"}, f"{run}: unknown backend")
    check(row["order"] in {"AB", "BA"}, f"{run}: unknown order")
    check(isinstance(row["result_signature"], str) and row["result_signature"],
          f"{run}: missing result signature")
    result = {"total": (finish - start) / NS_PER_MS}
    if row["backend"] == "dzh":
        check([e["event"] for e in events] == LIFECYCLE, f"{run}: incomplete or duplicated lifecycle")
        check(len({(e["action_id"], e["syscall_id"]) for e in events}) == 1,
              f"{run}: lifecycle spans multiple actions")
        times = [e["unix_ns"] - row["wall_offset_ns"] for e in events]
        check(start <= times[0] and times == sorted(times) and times[-1] <= finish,
              f"{run}: broker timestamps outside sample or out of order")
        queued, allocated, spawn = times[:3]
        completed = events[-1]
        check(events[-2]["code"] == row["exit_code"] and completed["scheduler_status"] == 200
              and completed.get("scheduler_error") is None, f"{run}: unsuccessful completion")
        used = completed["resources_used_after_reply"]
        check(all(used.get(key) == 0 for key in ("cpu_milli", "memory_bytes", "pids")),
              f"{run}: resources still in use")
        result.update(
            pre_queue=(queued - start) / NS_PER_MS,
            queue=(allocated - queued) / NS_PER_MS,
            engine_queue=completed["engine_wait_ms"],
            launch=(spawn - allocated) / NS_PER_MS,
        )
    else:
        check(not events, f"{run}: direct backend has broker events")
        result["launch"] = (spawn - start) / NS_PER_MS
    result["prep"] = (spawn - start) / NS_PER_MS
    if row["mode"] == "probe":
        begin, end = row["command_begin_ns"], row["command_end_ns"]
        check(spawn <= begin <= end <= finish, f"{run}: probe timestamps outside sample or out of order")
        result.update(
            host_cli_to_command=(begin - spawn) / NS_PER_MS,
            execution=(end - begin) / NS_PER_MS,
            result=(finish - end) / NS_PER_MS,
            outside_execution=((finish - start) - (end - begin)) / NS_PER_MS,
        )
    return result


def summarize(samples, broker):
    spans = defaultdict(list)
    for event in read_rows(broker):
        if "run" in event:
            spans[event["run"]].append(event)
    seen_runs = set()
    groups = defaultdict(lambda: defaultdict(dict))
    raw = []
    for row in read_rows(samples):
        run = row["run_id"]
        check(run not in seen_runs, f"duplicate run ID: {run}")
        seen_runs.add(run)
        pair = groups[row["workload"], row["mode"]][row["pair"]]
        backend = row["backend"]
        check(backend not in pair, f"{run}: duplicate backend in matched pair")
        values = phases(row, spans.get(run, []))
        pair[backend] = (row, values)
        raw.append({**row, "phases_ms": values})
    check(raw, "empty sample file")
    summaries = []
    for (workload, mode), pairs in sorted(groups.items()):
        orders = Counter()
        by_backend = {"direct": defaultdict(list), "dzh": defaultdict(list)}
        differences = defaultdict(list)
        for number, pair in sorted(pairs.items()):
            label = f"{workload}/{mode} pair {number}"
            check(pair.keys() == {"direct", "dzh"}, f"{label}: missing backend")
            (a, av), (b, bv) = pair["direct"], pair["dzh"]
            check(a["result_signature"] == b["result_signature"], f"{label}: result signatures differ")
            order = a["order"]
            check(order == b["order"], f"{label}: conflicting order labels")
            first, second = (a, b) if order == "AB" else (b, a)
            check(first["finished_ns"] <= second["started_ns"], f"{label}: overlap or wrong order")
            orders[order] += 1
            for backend, (_, values) in pair.items():
                for key, value in values.items():
                    by_backend[backend][key].append(value)
            for key in av.keys() & bv.keys():
                differences[key].append(bv[key] - av[key])
        check(orders["AB"] == orders["BA"], f"{workload}/{mode}: unbalanced order {dict(orders)}")
        summaries.append({
            "workload": workload,
            "mode": mode,
            "pairs": len(pairs),
            "order_counts": dict(orders),
            "backends": {backend: {key: describe(values) for key, values in sorted(metrics.items())}
                         for backend, metrics in by_backend.items()},
            "paired_dzh_minus_direct": {
                key: {**describe(values), "dzh_greater": sum(v > 0 for v in values)}
                for key, values in sorted(differences.items())
            },
        })
    return {
        "units": "ms",
        "percentiles": "p50 is the sample median; p95 is nearest rank. With four long pairs p95 is the maximum and is descriptive only.",
        "phase_boundaries": {
            "total": "caller start to caller finish",
            "prep": "caller start to observed Docker CLI spawn",
            "launch": "direct: caller start to observed Docker CLI spawn; dzh: allocation to observed Docker CLI spawn",
            "pre_queue": "DZH only: caller start to broker queue event",
            "queue": "DZH only: broker queue event to allocation event",
            "engine_queue": "DZH only: engine-reported waiting time; overlaps queue",
            "host_cli_to_command": "observed Docker CLI spawn to in-container probe start",
            "execution": "in-container probe start through spawned command exit and wait",
            "result": "in-container probe end to caller finish",
            "outside_execution": "total less in-container execution",
        },
        "max_abs_wall_offset_drift_ns": max(abs(row["wall_offset_drift_ns"]) for row in raw),
        "groups": summaries,
    }, raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sample_path", type=Path, help="run directory or samples.jsonl")
    parser.add_argument("broker_path", type=Path, nargs="?", help="defaults to broker.jsonl next to samples")
    parser.add_argument("--output", type=Path, help="write summary JSON in place of stdout")
    parser.add_argument("--phase-rows", type=Path, help="write input samples with phase durations as JSONL")
    args = parser.parse_args()
    samples = args.sample_path / "samples.jsonl" if args.sample_path.is_dir() else args.sample_path
    result, rows = summarize(samples, args.broker_path or samples.with_name("broker.jsonl"))
    document = json.dumps(result, indent=2, allow_nan=False)
    if args.output:
        args.output.write_text(document + "\n", encoding="utf-8")
    else:
        print(document)
    if args.phase_rows:
        args.phase_rows.write_text("".join(json.dumps(row, allow_nan=False) + "\n" for row in rows), encoding="utf-8")


if __name__ == "__main__":
    main()
