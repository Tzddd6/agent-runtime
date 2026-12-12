"""Recompute order results from raw attempts, including failures and late downloads."""
from collections import Counter
import json
from math import ceil
import random
from statistics import fmean

from order_ab import ANSWER, DEADLINE_NS, INTERVAL_NS, REQUEST, SIZE
from order_judge import TESTS, check, sha


def read(path):
    return json.loads(path.read_bytes())


def readlines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def percentile(xs, q):
    # Nearest rank, no interpolation between actual deliveries.
    return sorted(xs)[ceil(len(xs) * q) - 1] if xs else None


def status(row):
    verified = (row.get("download_http") == 200
                and row.get("status") == "succeeded"
                and row.get("judge", {}).get("passed") is True
                and all(row["judge"][k]["passed"] == n for k, (n, _) in TESTS.items()))
    on_time = verified and row["downloaded_ns"] - row["planned_ns"] <= DEADLINE_NS
    strict = verified and row["judged_ns"] - row["planned_ns"] <= DEADLINE_NS
    return verified, on_time, strict


def load_run(path, expected=None):
    config = read(path / "config.json")
    meta = read(path / "run.json")
    rows = sorted(readlines(path / "rows.jsonl"), key=lambda row: row["index"])
    arrivals = readlines(path / "arrivals.jsonl")
    provider = readlines(path / "provider.jsonl")
    warmup = read(path / "warmup.json")
    n = config["size"]
    check(n == meta["total"] == len(arrivals) == len(rows) and n in (SIZE, 2),
          f"{path}: incomplete attempt denominator")
    check(config["limits"]["cpu.max"] == "200000 100000"
          and config["limits"]["memory.max"] == str(1 << 30)
          and config["limits"]["memory.swap.max"] == "0", "resource limits changed")
    check(config["interval_ms"] == 125 and config["deadline_ms"] == 4000
          and config["delay_ms"] == 80 and config["request"] == REQUEST
          and config["response_sha256"] == sha(ANSWER), "order protocol changed")
    check(provider and all(x["response_sha256"] == sha(ANSWER)
                           and x["max_tokens"] == 4096 for x in provider),
          "wrong offline response")
    if expected is not None:
        check(all(config[k] == v for k, v in expected.items()), f"{path}: config drift")
    first = rows[0]["planned_ns"]
    for i, row in enumerate(rows):
        planned = first + i * INTERVAL_NS
        check(arrivals[i] == {"index": i, "planned_ns": planned}
              and row["index"] == i and row["planned_ns"] == planned
              and row["request"] == dict(REQUEST, request_id=f"ord{i:04d}"),
              f"{path}: missing, duplicate, or changed request {i}")
        check(row["started_ns"] >= planned and row["finished_ns"] >= row["started_ns"],
              f"{path}: non-monotonic request {i}")
        if "downloaded_ns" in row:
            check(row["started_ns"] <= row["downloaded_ns"] <= row["finished_ns"]
                  and row["elapsed_ms"] == (row["downloaded_ns"] - planned) / 1e6
                  and sha((path / f"{i:04d}.zip").read_bytes()) == row["zip_sha256"],
                  f"{path}: invalid ZIP evidence {i}")
        if "judged_ns" in row:
            check(row["downloaded_ns"] <= row["judged_ns"] <= row["finished_ns"]
                  and row["strict_ms"] == (row["judged_ns"] - planned) / 1e6,
                  f"{path}: invalid judge timing {i}")
        check(status(row) == (row["verified"], row["on_time"], row["strict"]),
              f"{path}: scoring mismatch {i}")
    check(status(warmup)[0] and warmup["index"] == -1
          and sha((path / "-001.zip").read_bytes()) == warmup["zip_sha256"],
          f"{path}: missing warmup")
    check(all(meta[k] == sum(r[k] for r in rows) for k in ("verified", "on_time", "strict"))
          and meta["http_429"] == sum(r.get("http") == 429 for r in rows)
          and meta["duration_s"] == (max(r["finished_ns"] for r in rows) - first) / 1e9,
          f"{path}: counts or duration mismatch")
    return dict(config=config, meta=meta, rows=rows, provider=provider)


def summarize(runs):
    rows = [row for run in runs for row in run["rows"]]
    check(rows, "no attempts")
    times = {
        "e2e_ms": [r["elapsed_ms"] for r in rows if "downloaded_ns" in r],
        "strict_ms": [r["strict_ms"] for r in rows if "judged_ns" in r],
        "attempt_ms": [(r["finished_ns"] - r["planned_ns"]) / 1e6 for r in rows],
    }
    for field in ("client_queue_ms", "admission_queue_ms", "submit_http_ms",
                  "download_ms", "judge_ms"):
        times[field] = [r[field] for r in rows if r.get(field) is not None]
    for stage in sorted({k for r in rows for k in (r.get("stage_timings_ms") or {})}):
        values = [(r.get("stage_timings_ms") or {}).get(stage) for r in rows]
        times[stage] = [x for x in values if x is not None]
    dist = {field: {"n": len(xs), **{f"p{q}": percentile(xs, q / 100)
                                      for q in (50, 95, 99)}} for field, xs in times.items()}
    meta = [run["meta"] for run in runs]
    duration = sum(m["duration_s"] for m in meta)
    count = sum(r["on_time"] for r in rows)
    cpu_seconds = sum(m["after"]["cpu_stat"]["usage_usec"] - m["before"]["cpu_stat"]["usage_usec"]
                      for m in meta) / 1e6
    return {
        "attempts": len(rows), "runs": len(runs),
        "outcomes": dict(Counter(r["outcome"] for r in rows)),
        "verified": sum(r["verified"] for r in rows), "on_time": count,
        "on_time_rate": count / len(rows), "on_time_per_120": 120 * count / len(rows),
        "strict": sum(r["strict"] for r in rows),
        "strict_rate": sum(r["strict"] for r in rows) / len(rows),
        "http_429": sum(r.get("http") == 429 for r in rows),
        "http_429_per_120": 120 * sum(r.get("http") == 429 for r in rows) / len(rows),
        "duration_s": duration, "goodput_per_s": count / duration,
        "cpu_seconds": cpu_seconds, "cpu_cores_avg": cpu_seconds / duration,
        "peak_memory_bytes": max(m["after"]["memory_peak_bytes"] for m in meta),
        "peak_pids": max(m["after"]["pids_peak"] for m in meta),
        "oom_kills": sum(m["post_stop"]["memory_events"]["oom_kill"] for m in meta),
        "leftover_groups": sum(len(m["leftovers"]) for m in meta),
        "provider_calls_including_warmup": sum(len(run["provider"]) for run in runs),
        "telemetry_missing": sum("telemetry_error" in r for r in rows),
        "duplicate_publish_rows": sum((r.get("wal_recovery") or {}).get("zip_publish_count", 0) > 1
                                      for r in rows),
        "publication_receipts": sum("zip_publish_count" in (r.get("wal_recovery") or {}) for r in rows),
        "distributions": dist,
    }


def compare(blocks):
    """Pair A and B within each ABBA block. Intervals are for means of block statistics."""
    arms = {arm: summarize([run for block in blocks for run in block[arm]]) for arm in "AB"}
    stats = [{arm: summarize(block[arm]) for arm in "AB"} for block in blocks]
    rng = random.Random(20261212)
    draws = [rng.choices(range(len(stats)), k=len(stats)) for _ in range(2000)]

    def estimate(values):
        if any(x is None for x in values):
            return {"mean": None, "ci95": None}
        samples = [fmean(values[i] for i in sample) for sample in draws]
        return {"mean": fmean(values),
                "ci95": [percentile(samples, .025), percentile(samples, .975)]}

    def metrics(result):
        values = {k: result[k] for k in ("on_time_rate", "strict_rate", "on_time_per_120",
                                          "http_429_per_120", "goodput_per_s", "cpu_seconds",
                                          "cpu_cores_avg", "peak_memory_bytes")}
        for field in ("e2e_ms", "strict_ms", "admission_queue_ms", "client_queue_ms", "attempt_ms"):
            for q in ("p50", "p95", "p99"):
                values[f"{field}.{q}"] = result["distributions"][field][q]
        return values

    paired = {}
    series = {arm: [metrics(block[arm]) for block in stats] for arm in "AB"}
    for metric in series["A"][0]:
        a, b = ([record[metric] for record in series[arm]] for arm in "AB")
        delta = [y - x if x is not None and y is not None else None for x, y in zip(a, b)]
        paired[metric] = {"A": estimate(a), "B": estimate(b), "B_minus_A": estimate(delta)}
    ap, bp = (arms[k]["distributions"]["e2e_ms"]["p95"] for k in "AB")
    gain = 1 - bp / ap if ap and bp is not None else None
    return {
        "arms": arms, "measured_blocks": len(blocks), "block_metrics": series,
        "paired_block_bootstrap": paired, "pooled_p95_reduction": gain,
        "goals": {"on_time": arms["B"]["on_time_per_120"] >= 110,
                  "http_429": arms["B"]["http_429_per_120"] <= 5,
                  "p95": gain is not None and gain >= .30},
    }
