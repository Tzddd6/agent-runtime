"""Summarize raw, paired Runtime measurements without treating failures as data."""

from collections import defaultdict
from pathlib import Path
import argparse
import json
import math
import statistics

import numpy
from scipy.stats import wilcoxon


TRACKS = ("B1", "B2", "B3", "B4", "B5A", "B5B", "B6")
SCHEMA = "aios.bench_v2.summary.v1"


def distribution(values):
    if not values:
        return None
    samples = numpy.asarray(values, dtype=float)
    p25, p50, p75, p95, p99 = numpy.percentile(samples, [25, 50, 75, 95, 99])
    draws = numpy.random.default_rng(42).choice(samples, size=(10_000, len(samples)), replace=True)
    interval = numpy.percentile(numpy.median(draws, axis=1), [2.5, 97.5])
    return {
        "n": len(samples), "median": float(p50), "p50": float(p50), "p95": float(p95), "p99": float(p99),
        "iqr": float(p75 - p25), "bootstrap_median_ci95": interval.tolist(),
    }


def _paired(values_by_arm, pair):
    ai = values_by_arm[pair[0]]
    baseline = values_by_arm[pair[1]]
    blocks = [
        statistics.median(ai[repeat]) - statistics.median(baseline[repeat])
        for repeat in sorted(ai.keys() & baseline.keys())
        if len(ai[repeat]) == len(baseline[repeat]) == 2
    ]
    p_value = None
    if blocks and any(blocks):
        observed = float(wilcoxon(blocks).pvalue)
        p_value = observed if math.isfinite(observed) else None
    return {"median_difference_ns": distribution(blocks), "wilcoxon_p": p_value, "paired_blocks": len(blocks)}


def _group(records, pair, required_blocks):
    by_arm = {arm: [] for arm in pair}
    blocks = {arm: defaultdict(list) for arm in pair}
    for record in records:
        if record["status"] == "measured":
            by_arm[record["arm"]].append(record)
            blocks[record["arm"]][record["repeat"]].append(record["latency_ns"])
    grouped = {}
    for arm, rows in by_arm.items():
        grouped[arm] = {"measured_runs": len(rows)}
        for metric in ("latency_ns", "work_batch_ns", "restart_to_verified_work_ns", "pss_bytes", "jain_index",
                       "slo_hit_rate", "background_throughput", "psi_trigger_events", "psi_freeze_events",
                       "psi_restore_events", "psi_freeze_ack_timeouts", "verified_batch_ns",
                       "prefix_cache_hit_rate", "context_latency_ns", "context_pss_bytes", "model_ttft_ns"):
            grouped[arm][metric] = distribution([r[metric] for r in rows if r.get(metric) is not None])
        grouped[arm]["cgroup_memory_peak_bytes"] = distribution([r["cgroup_v2"]["memory_peak_bytes"] for r in rows])
        grouped[arm]["request_ttft_ns"] = distribution(
            [sample["ttft_ns"] for row in rows for sample in row.get("samples", ()) if "ttft_ns" in sample]
        )
        urgent = sorted(sample for row in rows for sample in row.get("urgent_completion_ns", {}).values())
        grouped[arm]["urgent_completion_ns"] = distribution(urgent)
        if urgent and all(row["track"] == "B2" for row in rows):
            grouped[arm]["urgent_ecdf_ns"] = urgent
        grouped[arm]["worker_latency_ns"] = distribution(
            [sample for row in rows for sample in row.get("worker_latency_ns", ())]
        )
        wal = [row["group_commit"] for row in rows if row.get("group_commit")]
        if wal:
            grouped[arm]["group_commit_avg_batch"] = distribution(
                [sample["records_committed"] / sample["batches"] for sample in wal if sample["batches"]]
            )
            grouped[arm]["group_commit_fsyncs_saved"] = distribution([sample["fsyncs_saved"] for sample in wal])
        grouped[arm]["healthy_branch_rate"] = distribution(
            [row["healthy_branches_completed"] / row["healthy_branches_total"] for row in rows if "healthy_branches_total" in row]
        )
        grouped[arm]["duplicate_effects"] = (
            sum(row["duplicate_effects"] for row in rows) if any("duplicate_effects" in row for row in rows) else None
        )
        for metric in ("ipc_wire_bytes", "application_payload_argument_bytes", "ipc_receiver_control_bytes"):
            grouped[arm][metric] = distribution([row[metric] for row in rows if row.get(metric) is not None])
        grouped[arm]["merged_memory_peak_upper_bound_bytes"] = distribution(
            [r["merged_memory_peak_upper_bound_bytes"] for r in rows if r.get("merged_memory_peak_upper_bound_bytes") is not None]
        )
    paired = _paired(blocks, pair)
    failed = [record for record in records if record["status"] != "measured"]
    return {
        "status": "measured" if paired["paired_blocks"] == required_blocks else "incomplete",
        "arms": grouped, "paired": paired,
        "failed_runs": len(failed),
        "failed_with_pids_limit_events": sum(
            record.get("cgroup_v2", {}).get("pids_events", {}).get("max", 0) > 0 for record in failed
        ),
        "failed_with_oom_kill": sum(
            record.get("cgroup_v2", {}).get("memory_events", {}).get("oom_kill", 0) > 0 for record in failed
        ),
        "timed_out_runs": sum(bool(record.get("timed_out")) for record in failed),
    }


def write_summary(directory, requested=TRACKS, compare=None):
    raw = directory / "runs.jsonl"
    provenance = json.loads((directory / "provenance.json").read_text())
    grouped = defaultdict(list)
    if raw.exists():
        with raw.open() as source:
            for line in source:
                if not line.endswith("\n"):
                    break
                record = json.loads(line)
                if not record["warmup"]:
                    parameters = json.dumps(record["parameters"], sort_keys=True)
                    grouped[(record["track"], parameters, tuple(record["pair"]))].append(record)
    tracks = {}
    expected = provenance.get("planned_groups", {})
    for track in TRACKS:
        groups = [
            {"parameters": json.loads(parameters), "pair": list(pair),
             **_group(records, pair, provenance["repeats_abba"])}
            for (kind, parameters, pair), records in grouped.items() if kind == track
        ]
        if groups:
            all_measured = all(group["status"] == "measured" for group in groups)
            status = "measured" if len(groups) == expected.get(track, len(groups)) and all_measured else "incomplete"
            reason = None
        else:
            status = "not_run"
            reason = {
                "B1": "No completed density pair",
                "B2": "Noise-neighbor matrix not collected",
                "B3": "Fault-class and durable recovery matrix not collected",
                "B4": "Context fan-out matrix not collected",
                "B5A": "Offline streaming matrix not collected",
                "B5B": "No verified paid paired run",
                "B6": "No completed overhead pair",
            }[track]
        tracks[track] = {"status": status, "reason": reason, "requested": track in requested, "groups": groups}
    summary = {
        "schema": SCHEMA, "provenance": provenance, "tracks": tracks,
        "kpi_gate_verdict": "not_evaluated", "vs_baseline_v0": None,
    }
    if compare is not None:
        baseline = json.loads(compare.read_text())
        baseline_provenance = baseline["provenance"]
        host_keys = ("machine_id_sha256", "hostname", "platform")
        if not all(provenance.get(key) and provenance[key] == baseline_provenance.get(key) for key in host_keys):
            raise ValueError("Longitudinal comparison requires evidence from the same machine and OS")
        comparison_keys = (
            "python", "packages", "docker_image_id", "sample_memory_ceiling_bytes", "sample_pids_ceiling",
            "b2_cpu_milli_ceiling",
        )
        if any(provenance.get(key) != baseline_provenance.get(key) for key in comparison_keys):
            raise ValueError("Longitudinal comparison requires identical benchmark resource and dependency settings")
        replayable_f5 = provenance.get("b3_f5_native_replayable_tasks")
        same_f5_replay = bool(replayable_f5) and (
            replayable_f5 == baseline["provenance"].get("b3_f5_native_replayable_tasks")
        )
        differences = {}
        for track, row in tracks.items():
            index = {
                (json.dumps(group["parameters"], sort_keys=True), tuple(group["pair"])): group
                for group in baseline["tracks"][track]["groups"] if group["status"] == "measured"
            }
            deltas = []
            for group in row["groups"]:
                if track == "B3" and group["parameters"].get("fault") == "F5" and not same_f5_replay:
                    continue
                key = (json.dumps(group["parameters"], sort_keys=True), tuple(group["pair"]))
                baseline_group = index.get(key)
                if group["status"] != "measured" or baseline_group is None:
                    continue
                for arm in group["pair"]:
                    before = baseline_group["arms"][arm]["latency_ns"]["median"]
                    after = group["arms"][arm]["latency_ns"]["median"]
                    deltas.append({
                        "parameters": group["parameters"], "pair": group["pair"], "arm": arm,
                        "baseline_ns": before, "candidate_ns": after,
                        "relative_change": (after - before) / before if before else None,
                    })
            differences[track] = deltas
        summary["vs_baseline_v0"] = differences
    destination = directory / "summary.json"
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(destination)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    parser.add_argument("--compare", type=Path, help="Path to Baseline v0 summary.json")
    args = parser.parse_args()
    write_summary(args.run_directory, compare=args.compare)


if __name__ == "__main__":
    main()
