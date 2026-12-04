"""Audit real regression recovery cases using result, process and native Tool records."""

import argparse
from collections import Counter
import json
from pathlib import Path

from check_segment_recovery import trace_rows
from measure_managed_recovery import MODES, validate, window
from measure_overhead import sha
from replay_recovery import GROUPS, require


def read_json(path):
    return json.loads(path.read_text())


def derive_starts(case, metrics, digest):
    old, new = metrics["old_container"], metrics["new_container"]
    point, selected, _ = window(metrics["fault"])
    if metrics["mode"] == "docker_restart":
        outputs = []
        for attempt in (1, 2):
            path = case / f"direct-{attempt}.jsonl"
            events = trace_rows(path) if path.exists() else []
            launches = [row["segment"] for row in events if row["event"] == "dispatch"]
            finishes = {row["segment"] for row in events if row["event"] == "exec_complete"}
            if attempt == 1 and point == "active":
                finishes.add(selected)
            require(set(launches) == finishes, f"Docker actual execution evidence incomplete in {case.name}")
            outputs.append(launches)
        return outputs
    events = trace_rows(case / "broker.jsonl")
    runtimes = {row["pid"] for row in events if row["event"] == "engine_start"}
    expected_pids = {metrics["first_process_id"]}
    if point != "none":
        expected_pids.add(metrics["second_process_id"])
    require(runtimes == expected_pids, f"Unexpected broker processes in {case.name}")
    receipts = read_json(case / "workflows.json")["workflows"]
    reports = [state for state in receipts.values() if state["publication"] is not None]
    require(len(reports) == 1 and reports[0]["manifest_sha256"] == digest and reports[0]["active"] is None,
            f"Durable broker state did not contain exactly one completed report: {case.name}")
    state = reports[0]
    require(state["publication"]["id"] == metrics["report_id"] and state["receipts"] == read_json(case / "report.json")["receipts"],
            f"Broker receipt/report mismatch: {case.name}")
    publications = [row for row in events if row["event"] == "workflow_published"]
    require(len(publications) == 1 and publications[0]["publication"] == state["publication"],
            f"Native publication is missing or duplicated: {case.name}")
    starts = [row for row in events if row["event"] == "container_exec" and row.get("workflow")]
    require(all(row["container_pid"] > 0 and row["generation"] > 0 and row["container"] in {old, new} for row in starts),
            f"Invalid native process observation: {case.name}")
    return [[row["segment"] for row in starts if row["container"] == container] for container in (old, new)]


def verify_case(case, manifest):
    metrics = read_json(case / "metrics.json")
    report = read_json(case / "report.json")
    require(validate(report["receipts"], manifest["reference_inventory"]) == report["counts"],
            f"Final regression report counts mismatch: {case.name}")
    point, selected, committed = window(metrics["fault"])
    bars = trace_rows(case / "fault.jsonl") if (case / "fault.jsonl").exists() else []
    if point == "none":
        require(not bars and metrics["fault_to_report_ms"] is None, f"Uninterrupted baseline contains a fault: {case.name}")
    else:
        require(len(bars) == 1, f"Missing or duplicate fault records: {case.name}")
        fault = bars[0]
        require(fault["killed_process"] == metrics["first_process_id"] and fault["fault_ns"] == metrics["fault_ns"]
                and fault["old_container"] == metrics["old_container"] and fault["receipts_before"] == committed,
                f"Fault boundary or process mismatch: {case.name}")
        require(metrics["fault_to_report_ms"] == (metrics["completed_ns"]-metrics["fault_ns"])/1e6,
                f"Incorrect reported time: {case.name}")
        if point == "active":
            witness = fault["witness"]
            require(witness["segment"] == selected and witness["container_pid"] > 0
                    and metrics["fault_ns"] >= witness["command_started_ns"], f"Missing live SymPy process: {case.name}")
        if metrics["mode"] != "docker_restart" and point in {"active", "before_commit"}:
            require(bool(fault["reclaim_refused"]), f"Missing safe reclaim proof: {case.name}")

    digest = sha(json.dumps(dict(base=manifest["base"], tree=manifest["tree"], image=manifest["image_id"],
                                patch=manifest["patch_sha256"], groups=manifest["groups"], fault=metrics["fault"]),
                            sort_keys=True).encode())
    first, second = derive_starts(case, metrics, digest)
    expected_first = list(range(len(GROUPS) if point in {"before_publish", "none"} else selected+1))
    expected_second = [] if point == "none" else list(range(committed if metrics["mode"] == "dzh_resume" else 0, len(GROUPS)))
    require(first == expected_first == metrics["segment_starts_before"] and second == expected_second == metrics["segment_starts_after"],
            f"Actual and expected segment starts do not agree: {case.name}")
    require(metrics["already_committed_restarts"] == sum(segment < committed for segment in second),
            f"Rework count disagrees with raw starts: {case.name}")
    return metrics


def verify(bundle, partial):
    manifest = read_json(bundle / "manifest.json")
    cases = [verify_case(path.parent, manifest) for path in sorted(bundle.glob("*/metrics.json"))]
    counts = Counter((case["fault"], case["mode"]) for case in cases)
    expected = {(fault, mode): manifest["pairs"] for fault in manifest["faults"] for mode in MODES}
    case_keys = {(case["fault"], case["mode"], case["pair"]) for case in cases}
    expected_keys = {(fault, mode, pair) for fault, mode in expected for pair in range(1, manifest["pairs"]+1)}
    require(cases and len(case_keys) == len(cases) and case_keys <= expected_keys
            and (partial or case_keys == expected_keys), "Matrix has missing, duplicate, or unexpected cases")
    return dict(cases_verified=len(cases), total_expected=sum(expected.values()),
                counts={f"{fault}/{mode}": count for (fault, mode), count in sorted(counts.items())},
                real_file_count=len(manifest["reference_inventory"]),
                prior_group_restarts=sum(case["already_committed_restarts"] for case in cases))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--partial", action="store_true", help="audit completed cases while a matrix is still running")
    args = parser.parse_args()
    print(json.dumps(verify(args.bundle, args.partial), indent=2))


if __name__ == "__main__":
    main()
