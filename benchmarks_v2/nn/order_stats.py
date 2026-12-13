"""Recompute order results from raw attempts, including failures and late downloads."""
from collections import Counter
import json
from math import ceil
import random
from statistics import fmean

from order_ab import ANSWER, DEADLINE_NS, INTERVAL_NS, REQUEST, SIZE
from order_judge import TESTS, check, sha
from publication_watch import publication_counts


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
        check(not config.get("daemon_env"), f"{path}: diagnostic daemon environment in a formal arm")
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
    # Older sealed runs have no directory observer. Their timing and score
    # remain valid; their telemetry alone cannot establish unique publication.
    audit = None
    if "publication_watch.py" in config.get("harness_sha256", {}):
        evidence = path / "publications.json"
        if evidence.is_file():
            audit = audit_publications(read(evidence), rows, warmup)
    return dict(config=config, meta=meta, rows=rows, provider=provider, publication=audit)


def audit_publications(receipt, rows, warmup):
    """Reconcile each physical job once in this daemon's private directory."""
    counts, mutations = publication_counts(receipt)
    files = receipt["files"]
    expected = {}
    mismatches = set()
    setup = warmup["job_id"]
    by_request = {}
    by_job = {}
    for row in [warmup, *rows]:
        jid = row.get("job_id")
        if row is not warmup and jid == setup:
            mismatches.add(jid)
        request_id = row.get("request", {}).get("request_id")
        if jid and request_id:
            first_id = by_request.setdefault(request_id, jid)
            first_request = by_job.setdefault(jid, request_id)
            if first_id != jid or first_request != request_id:
                mismatches.add(jid)
        if row.get("status") == "succeeded" or row.get("download_http") == 200:
            digest = row.get("zip_sha256")
            if not jid or not digest:
                mismatches.add(jid or f"no-id-{row.get('index')}")
                continue
            if expected.setdefault(jid, digest) != digest:
                mismatches.add(jid)
            artifact = row.get("artifact") or {}
            if artifact and (artifact.get("workflow_id") != jid or artifact.get("zip_sha256") != digest):
                mismatches.add(jid)
            wal = row.get("wal_recovery") or {}
            action = wal.get("zip_publication")
            if wal.get("zip_publish_count", 1) != 1 or action not in (None, "created"):
                # Each arm starts fresh and does not exercise restart or resume.
                mismatches.add(jid)
    for jid in set(files) | set(counts) | set(expected):
        if (counts[jid] != 1 or jid not in expected or jid not in files
                or files[jid].get("sha256") != expected.get(jid)):
            mismatches.add(jid)
    orders = Counter()
    for jid, n in counts.items():
        if jid != setup:
            # An idempotency bug can create two jobs for a single request.
            # Keep unassociated events distinct and fail reconciliation above.
            orders[by_job.get(jid, jid)] += n
    return {
        "watch_loss": bool(receipt["watch_loss"]),
        "measured_jobs": len(set(expected) - {setup}),
        "observed_publications": sum(orders.values()),
        "duplicate_jobs": sum(n > 1 for n in orders.values()),
        "duplicate_events": sum(n - 1 for n in orders.values()),
        "modifications_or_removals": len(mutations),
        "mismatched_job_ids": sorted(mismatches),
    }


def publication_summary(runs):
    # IDs are deterministic across independent arms. Combining their counters
    # before checking for a repeat would falsely report every second delivery.
    audits = [r["publication"] for r in runs if r.get("publication") is not None]
    missing = len(runs) - len(audits)
    total = {key: sum(a[key] for a in audits) for key in (
        "watch_loss", "measured_jobs", "observed_publications", "duplicate_jobs",
        "duplicate_events", "modifications_or_removals")}
    inconsistent = sum(len(a["mismatched_job_ids"]) for a in audits)
    reported = sum(((row.get("wal_recovery") or {}).get("zip_publish_count") or 0) > 1
                   for run in runs for row in run.get("rows", []))
    confirmed = not missing and not total["watch_loss"] and total["measured_jobs"] > 0
    failed = reported or total["duplicate_events"] or total["modifications_or_removals"] or inconsistent
    return {**total, "observed_runs": len(audits), "missing_runs": missing,
            "mismatched_jobs": inconsistent, "runtime_duplicate_rows": reported,
            "passed": False if failed else (True if confirmed else None)}


def _usage_usec(raw):
    if not raw:
        return None
    for line in raw.splitlines():
        if line.startswith("usage_usec "):
            return int(line.split()[1])
    return None


def _number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _delta(before, after, key):
    if not (isinstance(before, dict) and isinstance(after, dict)
            and _number(before.get(key)) and _number(after.get(key))):
        return None
    return after[key] - before[key]


CPU_KEYS = ("cpu_ms_per_accepted", "judge_worker_ms_per_accepted", "zip_worker_ms_per_accepted",
            "cpu_split.aiosd_ms_per_accepted", "cpu_split.model_service_ms_per_accepted",
            "cpu_split.driver_self_ms_per_accepted", "cpu_split.judge_children_ms_per_accepted",
            "cpu_split.unattributed_ms_per_accepted")
SPLIT_SOURCES = (("aiosd", "proc_cpu_ms"), ("model_service", "proc_cpu_ms"),
                 ("driver_self", "rusage_ms"), ("judge_children", "rusage_ms"))


def cpu_metrics(runs):
    """Per-accepted-order CPU split. Missing observations stay None, never zero.

    A component observed in only some of the runs is None: its sum would cover
    a different denominator. unattributed needs every component.
    """
    rows = [row for run in runs for row in run["rows"]]
    accepted = sum(row["verified"] for row in rows)
    if not accepted:
        return dict.fromkeys(CPU_KEYS)
    total = judge = zip_worker = 0.0
    complete = dict.fromkeys(("total", "judge", "zip_worker", *(key for key, _ in SPLIT_SOURCES)), True)
    split = dict.fromkeys((key for key, _ in SPLIT_SOURCES), 0.0)
    for run in runs:
        before, after = run["meta"].get("before") or {}, run["meta"].get("after") or {}
        usage = _delta(before.get("cpu_stat"), after.get("cpu_stat"), "usage_usec")
        total += (usage or 0) / 1000.0
        complete["total"] &= usage is not None
        for key, source in SPLIT_SOURCES:
            start, end = before.get(source), after.get(source)
            # proc_cpu_ms records executable names. Older fixtures used the
            # output label instead. Never combine different keys within one run.
            counter = key
            if key == "model_service" and any(
                    isinstance(sample, dict) and "aios-model-service" in sample
                    for sample in (start, end)):
                counter = "aios-model-service"
            value = _delta(start, end, counter)
            split[key] += value or 0.0
            complete[key] &= value is not None
    for row in rows:
        if not row["verified"]:
            continue
        performance = row.get("performance") or {}
        worker = _usage_usec(performance.get("verify_worker_cpu"))
        receipt = ((row.get("artifact") or {}).get("zip_worker_receipt") or {})
        usage = _usage_usec((receipt.get("usage") or {}).get("cpu.stat"))
        judge += (worker or 0) / 1000.0
        zip_worker += (usage or 0) / 1000.0
        complete["judge"] &= worker is not None
        complete["zip_worker"] &= usage is not None

    def per(value, ok):
        return value / accepted if ok else None

    return {
        "cpu_ms_per_accepted": per(total, complete["total"]),
        "judge_worker_ms_per_accepted": per(judge, complete["judge"]),
        "zip_worker_ms_per_accepted": per(zip_worker, complete["zip_worker"]),
        **{f"cpu_split.{key}_ms_per_accepted": per(value, complete[key])
           for key, value in split.items()},
        "cpu_split.unattributed_ms_per_accepted": per(
            total - judge - zip_worker - sum(split.values()), all(complete.values())),
    }


def pressure_events(runs):
    """Stall totals in usec across the measured interval: the root cgroup, then its subgroups."""
    totals = {"psi_events": {}, "psi_leaf_events": {}}
    complete = dict.fromkeys(totals, True)
    for run in runs:
        before = (run["meta"].get("before") or {}).get("pressure_totals")
        after = (run["meta"].get("after") or {}).get("pressure_totals")
        if not (isinstance(before, dict) and isinstance(after, dict)):
            complete = dict.fromkeys(totals, False)
            continue
        for path in set(before) | set(after):
            name = "psi_events" if path.startswith(".:") else "psi_leaf_events"
            if path not in after or not _number(after[path]):
                delta = None
            elif path in before:
                delta = _delta(before, after, path)
            else:
                delta = after[path]  # a subgroup created inside the interval
            if delta is None:
                # Unobserved, or a subgroup that vanished: its stall inside the interval is unknown.
                complete[name] = False
            else:
                resource = path.rpartition(":")[2]
                totals[name][resource] = totals[name].get(resource, 0) + delta
    return {name: totals[name] if complete[name] and totals[name] else None for name in totals}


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
    publication = publication_summary(runs)
    meta = [run["meta"] for run in runs]
    duration = sum(m["duration_s"] for m in meta)
    count = sum(r["on_time"] for r in rows)
    cpu_seconds = sum(m["after"]["cpu_stat"]["usage_usec"] - m["before"]["cpu_stat"]["usage_usec"]
                      for m in meta) / 1e6
    result = {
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
        "publication_audit": publication,
        "duplicate_publish_rows": publication["duplicate_jobs"] if (
            publication["duplicate_jobs"] or publication["passed"] is True
        ) else None,
        "publication_receipts": sum("zip_publish_count" in (r.get("wal_recovery") or {}) for r in rows),
        "distributions": dist,
    }
    result.update(cpu_metrics(runs))
    result.update(pressure_events(runs))
    return result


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
                                          "cpu_cores_avg", "peak_memory_bytes", "cpu_ms_per_accepted",
                                          "judge_worker_ms_per_accepted", "zip_worker_ms_per_accepted",
                                          "cpu_split.aiosd_ms_per_accepted",
                                          "cpu_split.model_service_ms_per_accepted",
                                          "cpu_split.driver_self_ms_per_accepted",
                                          "cpu_split.judge_children_ms_per_accepted",
                                          "cpu_split.unattributed_ms_per_accepted")}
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
        "goals": {"unique_publication": arms["B"]["publication_audit"]["passed"],
                  "on_time": arms["B"]["on_time_per_120"] >= 110,
                  "http_429": arms["B"]["http_429_per_120"] <= 5,
                  "p95": gain is not None and gain >= .30},
    }
