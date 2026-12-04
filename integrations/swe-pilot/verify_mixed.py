"""Verify durable mixed-workload reports against coordinator and executor evidence."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from measure_mixed import SCENARIOS, URGENT, validate_report
from measure_overhead import sha
from replay_recovery import GROUPS, group_command
from segment_inventory import build_segments, segment_command
from verify_recovery_logs import inventory


WORKFLOWS = ("long-a", "long-b", "urgent")
LIFECYCLE = (
    "workflow_ready", "workflow_choice", "workflow_lease", "queued", "allocated",
    "worker_spawn", "container_exec", "worker_exit", "workflow_boundary",
    "workflow_committed", "completed",
)
TOOL_EVENTS = ("queued", "allocated", "worker_spawn", "container_exec", "worker_exit", "completed")
SLOT_LIMIT = 2


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def read_json(path):
    return json.loads(path.read_text())


def read_jsonl(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def select_one(events, name):
    require(len(events[name]) == 1, f"expected exactly one {name}, found {len(events[name])}")
    return events[name][0]


def interval(start, end):
    return (end["unix_ns"] - start["unix_ns"]) / 1e6


def peak_spans(spans, start, end):
    edges = []
    for span in spans:
        opened, closed = (span[name]["unix_ns"] for name in (start, end))
        require(opened < closed, f"empty or reversed interval {start} to {end}")
        edges.extend(((opened, 1), (closed, -1)))
    active = peak = 0
    for _, delta in sorted(edges):
        active += delta
        require(active >= 0, f"unbalanced {start}/{end} span")
        peak = max(active, peak)
    require(active == 0, f"unterminated {start}/{end} span")
    return peak


def verify_segment(events, number, container, receipt, command_hash, policy):
    require(set(events) == set(LIFECYCLE), f"unexpected segment events: {sorted(events)}")
    span = {name: select_one(events, name) for name in LIFECYCLE}
    times = [event["unix_ns"] for event in span.values()]
    require(times == sorted(times), f"out-of-order segment evidence: {times}")
    generation = receipt["generation"]
    require(receipt["segment"] == number and generation == number + 1, "wrong receipt identity")
    for name in (*TOOL_EVENTS, "workflow_lease", "workflow_boundary", "workflow_committed"):
        require(span[name]["generation"] == generation, f"stale {name} generation")
    actions = [span[name] for name in TOOL_EVENTS]
    require(len({(event["action_id"], event["syscall_id"]) for event in actions}) == 1 and
            all(event["command_sha256"] == command_hash for event in actions), "tool identity or command mismatch")
    for name in ("workflow_lease", "allocated", "worker_spawn", "container_exec", "workflow_boundary"):
        require(span[name]["container"] == container, f"wrong container at {name}")
    choice, lease, ready = (span[name] for name in ("workflow_choice", "workflow_lease", "workflow_ready"))
    policy_names = {"fifo": "Fifo", "segment-fifo": "SegmentFifo", "edf": "Edf", "dzh": "Dzh"}
    picked = [candidate for candidate in choice["ready"]
              if candidate["workflow"] == lease["workflow"] and candidate["segment"] == number]
    require(len(picked) == 1 and picked[0]["ready_order"] == ready["ready_order"] and
            choice["lane"] == lease["lane"] and choice["policy"] == policy_names[policy], "unexplained policy choice")
    require(span["worker_spawn"]["host_cli_pid"] == span["container_exec"]["host_cli_pid"] ==
            span["worker_exit"]["host_cli_pid"] and span["container_exec"]["container_pid"] > 0,
            "tool worker identities differ")
    completed = span["completed"]
    commit = span["workflow_committed"]
    result = receipt["result"]
    require(completed["scheduler_status"] == 200 and completed.get("scheduler_error") is None and
            span["worker_exit"]["code"] == result["code"] == 0 and
            commit["elapsed_ms"] == result["elapsed_ms"] and
            commit["finished_unix_ms"] == result["finished_unix_ms"], "returned result differs from receipt")
    return span


def verify_urgency(case, metrics, spans, terminal, scenario, layout):
    arrival = read_json(case / "at-arrival.json")
    coarse, fine, deadline_ms = SCENARIOS[scenario]
    arrival_segment = coarse if layout == "coarse" else fine
    urgent = spans[("urgent", 0)]
    ready, start = (urgent[name] for name in ("workflow_ready", "container_exec"))
    registered, published = (terminal["urgent"][name] for name in ("workflow_registered", "workflow_published"))
    require(arrival["deadline_ms"] == metrics["urgent_deadline_ms"] == deadline_ms and
            0 < registered["deadline_ms"] - registered["broker_elapsed_ms"] <= deadline_ms, "deadline mismatch")
    require(set(arrival["active"]) == set(arrival["started"]) == set(WORKFLOWS) - {"urgent"}, "wrong arrival barrier")
    active = [spans[(name, arrival_segment)] for name in arrival["active"]]
    for name, span in zip(arrival["active"], active):
        observed, lease = arrival["started"][name], arrival["active"][name]
        require(observed == span["container_exec"] and lease["segment"] == arrival_segment and
                lease["generation"] == span["workflow_lease"]["generation"] and
                lease["container"] == span["workflow_lease"]["container"], "barrier does not identify active lease")
    clean = min((span["workflow_boundary"] for span in active), key=lambda row: row["unix_ns"])
    release = min((span["completed"] for span in active), key=lambda row: row["unix_ns"])
    require(all(span["container_exec"]["unix_ns"] <= registered["unix_ns"] for span in active) and
            clean["unix_ns"] >= ready["unix_ns"] and release["unix_ns"] <= urgent["workflow_choice"]["unix_ns"],
            "urgent was not queued while both arrival segments remained in flight")
    broker_ms = interval(registered, published)
    client_ms = metrics["urgent_ms"]
    require(client_ms >= broker_ms - 3 and metrics["urgent_on_time"] == (client_ms <= deadline_ms),
            "client urgency measurement inconsistent with broker evidence")
    phases = dict(
        broker_registered_to_ready_ms=interval(registered, ready),
        ready_to_first_clean_boundary_ms=interval(ready, clean),
        ready_to_first_slot_release_observed_ms=interval(ready, release),
        first_boundary_to_exec_ms=interval(clean, start),
        first_release_to_choice_ms=interval(release, urgent["workflow_choice"]),
        first_release_to_exec_ms=interval(release, start),
        choice_to_lease_ms=interval(urgent["workflow_choice"], urgent["workflow_lease"]),
        lease_to_exec_ms=interval(urgent["workflow_lease"], start),
        command_and_cli_output_ms=interval(start, urgent["worker_exit"]),
        exit_to_clean_boundary_ms=interval(urgent["worker_exit"], urgent["workflow_boundary"]),
        boundary_to_committed_ms=interval(urgent["workflow_boundary"], urgent["workflow_committed"]),
        commit_to_slot_release_ms=interval(urgent["workflow_committed"], urgent["completed"]),
        slot_release_to_publication_ms=interval(urgent["completed"], published),
        broker_registered_to_publication_ms=broker_ms,
        client_only_total_ms=client_ms - broker_ms,
    )
    if "arrivals_unix_ns" in metrics and "published_unix_ns" in metrics:
        received = metrics["arrivals_unix_ns"]["urgent"]
        returned = metrics["published_unix_ns"]["urgent"]
        require(received <= registered["unix_ns"] <= ready["unix_ns"] <= published["unix_ns"] <= returned,
                "urgent client and broker timestamp order differs")
        require(abs((returned - received) / 1e6 - client_ms) < 3, "wall-clock and monotonic client time differ")
        phases.update(arrival_to_first_clean_boundary_ms=(clean["unix_ns"] - received) / 1e6,
                      publication_to_client_result_ms=(returned - published["unix_ns"]) / 1e6)
    return phases


def verify_choices(spans):
    first_ready = {name: spans[(name, 0)]["workflow_ready"]["ready_order"] for name in WORKFLOWS}
    pending, executing = {}, {}
    relevant = ("workflow_ready", "workflow_choice", "completed")
    events = [(span[kind]["unix_ns"], kind, reference, span[kind])
              for reference, span in spans.items() for kind in relevant]
    events.sort(key=lambda item: (item[0], relevant.index(item[1])))
    for _, kind, reference, event in events:
        name, number = reference
        if kind == "workflow_ready":
            require(name not in pending and name not in executing, f"reused pending/active workflow {name}")
            pending[name] = event
        elif kind == "completed":
            require(executing.pop(name, None) == number, f"unexpected completed segment {reference}")
        else:
            candidates = event["ready"]
            require({(candidate["workflow"], candidate["segment"], candidate["ready_order"])
                     for candidate in candidates} == {(key, row["segment"], row["ready_order"])
                                                     for key, row in pending.items()}, "policy-ready set differs")

            def choose_key(candidate):
                deadline = candidate["deadline_ms"]
                ready_order = candidate["ready_order"]
                if event["policy"] == "Fifo":
                    return first_ready[candidate["workflow"]], ready_order
                if event["policy"] == "SegmentFifo":
                    return (ready_order,)
                if event["policy"] == "Edf":
                    return deadline is None, deadline, ready_order
                now_ms = event["broker_elapsed_ms"]
                ready_ms = pending[candidate["workflow"]]["broker_elapsed_ms"]
                if deadline is None and now_ms - ready_ms >= 30_000:
                    return 0, ready_order
                slack = float("inf") if deadline is None else deadline - now_ms - candidate["remaining_path_ms"]
                return 1, slack, ready_order

            expected = min(candidates, key=choose_key)["workflow"]
            allowed = {expected}
            if event["policy"] == "Dzh":
                now_ms = event["broker_elapsed_ms"]
                if any(candidate["deadline_ms"] is None and
                       abs(now_ms - pending[candidate["workflow"]]["broker_elapsed_ms"] - 30_000) <= 1
                       for candidate in candidates):
                    allowed.update(candidate["workflow"] for candidate in candidates)
            require(name in allowed, f"choice {reference} does not follow {event['policy']} rank")
            require(pending.pop(name)["segment"] == number, f"wrong selected ready segment {reference}")
            executing[name] = number
    require(not pending and not executing, "unclosed ready or execution states")


def verify_case(case, metrics, parts, regression, reference):
    require(read_json(case / "metrics.json") == metrics and metrics["containers_removed"], "bad final metrics")
    containers = metrics["containers"]
    require(set(containers) == set(WORKFLOWS) and len({item["id"] for item in containers.values()}) == len(WORKFLOWS)
            and len({item["tree"] for item in containers.values()}) == 1, "shared or inconsistent test containers")
    events = defaultdict(lambda: defaultdict(list))
    completion = defaultdict(lambda: defaultdict(list))
    engines = []
    for row in read_jsonl(case / "events.jsonl"):
        name = row.get("workflow")
        if row["event"] == "engine_start":
            engines.append(row)
            continue
        require(name in WORKFLOWS, f"unexpected workload event: {row}")
        if "segment" in row:
            events[(name, row["segment"])][row["event"]].append(row)
        else:
            completion[name][row["event"]].append(row)
    require(len(engines) == 1 and engines[0]["slots"] == SLOT_LIMIT, "wrong executor slot limit")
    plans = {"long-a": regression, "long-b": regression, "urgent": (URGENT,)}
    require(set(events) == {(name, index) for name in WORKFLOWS for index in range(len(plans[name]))},
            "wrong managed segment events")
    spans, terminal = {}, {}
    snapshot = read_json(case / "workflows.json")
    for name in WORKFLOWS:
        report = read_json(case / f"report-{name}.json")
        require(report == snapshot["workflows"][name] and report["workflow"] == name and report["active"] is None,
                "published report differs from durable workflow state")
        require(report["publication"]["id"] == f"{name}:{report['manifest_sha256']}", "unbound publication ID")
        validate_report(report, name, reference, parts)
        kinds = ("workflow_registered", "workflow_completed", "workflow_published")
        require(set(completion[name]) == set(kinds), "unexpected workflow terminal events")
        terminal[name] = {kind: select_one(completion[name], kind) for kind in kinds}
        closed, published = (terminal[name][kind] for kind in kinds[1:])
        receipts = report["receipts"]
        require(len(receipts) == len(plans[name]) == report["generation"] == closed["segments"], "wrong terminal generation")
        require(published["publication"] == report["publication"], "trace and durable publication IDs differ")
        previous = terminal[name]["workflow_registered"]
        for number, (receipt, command) in enumerate(zip(receipts, plans[name])):
            span = verify_segment(events[(name, number)], number, containers[name]["id"], receipt,
                                  sha(command.encode()), metrics["policy"])
            require(interval(previous, span["workflow_ready"]) >= 0, "workflow advanced before its predecessor released")
            spans[(name, number)] = span
            previous = span["completed"]
        require(interval(previous, closed) >= 0 and interval(closed, published) >= 0, "premature publication")

    all_spans = spans.values()
    peaks = dict(live_exec=peak_spans(all_spans, "container_exec", "worker_exit"),
                 coordinator_leases=peak_spans(all_spans, "workflow_lease", "completed"))
    require(max(peaks.values()) <= SLOT_LIMIT and peaks["live_exec"] == SLOT_LIMIT, "worker slot limit or contention not demonstrated")
    masks = [span["completed"]["resources_used_after_reply"] for span in all_spans]
    require(all(0 <= mask["pids"] <= SLOT_LIMIT for mask in masks) and any(not any(mask.values()) for mask in masks),
            "unfinished or invalid resource accounting")
    require(len(spans) == metrics["starts"], "reported number of starts differs from trace")
    verify_choices(spans)
    phases = verify_urgency(case, metrics, spans, terminal, metrics["scenario"], metrics["layout"])
    return dict(layout=metrics["layout"], scenario=metrics["scenario"], policy=metrics["policy"], pair=metrics["pair"],
                urgent_ms=metrics["urgent_ms"], urgent_on_time=metrics["urgent_on_time"], peaks=peaks, **phases)


def compare(rows, near_tie_ms):
    groups = defaultdict(dict)
    for row in rows:
        groups[(row["layout"], row["scenario"])][(row["pair"], row["policy"])] = row
    result = {}
    phase_keys = ("urgent_ms", "ready_to_first_slot_release_observed_ms", "first_release_to_exec_ms")
    for (layout, scenario), group in groups.items():
        policies = {policy for _, policy in group}
        deltas = {}
        for other in sorted(policies - {"dzh"}):
            pairs = [(row, group[(pair, other)]) for (pair, policy), row in sorted(group.items())
                     if policy == "dzh" and (pair, other) in group]
            if not pairs:
                continue
            deltas[other] = {phase: [dzh[phase] - baseline[phase] for dzh, baseline in pairs] for phase in phase_keys}
            deltas[other]["median_urgent_difference_ms"] = median(deltas[other]["urgent_ms"])
            deltas[other]["same_deadline_outcome_pairs"] = sum(dzh["urgent_on_time"] == baseline["urgent_on_time"]
                                                              for dzh, baseline in pairs)
            deltas[other]["within_reporting_band_pairs"] = sum(abs(value) <= near_tie_ms for value in deltas[other]["urgent_ms"])
        result[f"{layout}/{scenario}"] = deltas
    return result


def verify(bundle, near_tie_ms, partial=False):
    manifest = read_json(bundle / "manifest.json")
    require(manifest["parent_limits"] == {"cpu.max": "200000 100000", "memory.max": "8589934592", "pids.max": "1024"},
            "mismatched shared resource limit")
    reference = inventory((bundle / "regression-reference.log").read_text())
    require(len(reference) == 87, "unexpected reference coverage")
    parts = [tuple(part) for part in manifest["groups"]]
    if manifest["layout"] == "coarse":
        regression = [group_command(path, False) for path in GROUPS]
        require(parts == [tuple(path for path in reference if group in path) for group in GROUPS], "wrong coarse groups")
    else:
        require(manifest["layout"] == "fine", "unknown partition layout")
        segments = build_segments(reference)
        require(parts == [segment.paths for segment in segments], "wrong fine groups")
        regression = [segment_command(segment) for segment in segments]
    rows = []
    for metric in read_jsonl(bundle / "samples.jsonl"):
        layout, scenario, pair, policy = (metric[key] for key in ("layout", "scenario", "pair", "policy"))
        require(layout == manifest["layout"] and scenario in manifest["scenarios"] and policy in manifest["policies"],
                "case not declared in manifest")
        for info in metric["containers"].values():
            require(info["limits"] == ["100000 100000", "4294967296", "512"] and
                    Path(info["cgroup"]).parent == Path(manifest["shared_cgroup"]), "wrong child cgroup evidence")
        rows.append(verify_case(bundle / f"{layout}-{scenario}-{pair:02d}-{policy}", metric, parts, regression, reference))
    expected = {(scenario, pair, policy) for scenario in manifest["scenarios"] for policy in manifest["policies"]
                for pair in range(1, manifest["benchmark_rounds"] + 1)}
    observed = {(r["scenario"], r["pair"], r["policy"]) for r in rows}
    require(len(rows) == len(observed) and observed <= expected, "duplicate or unexpected case in experiment matrix")
    require(partial or observed == expected, "incomplete experiment matrix")
    return dict(cases_verified=len(rows), test_files=len(reference), rows=rows, comparisons=compare(rows, near_tie_ms),
                near_tie_reporting_band_ms=near_tie_ms, complete=(observed == expected))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--partial", action="store_true")
    parser.add_argument("--near-tie-ms", type=float, default=250,
                        help="descriptive reporting band, not an equivalence test")
    args = parser.parse_args()
    require(args.near_tie_ms >= 0, "reporting band must be nonnegative")
    print(json.dumps(verify(args.bundle, args.near_tie_ms, args.partial), indent=2))


if __name__ == "__main__":
    main()
