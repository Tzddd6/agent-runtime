"""Measure real SymPy fault recovery using the native DZH broker's durable receipts."""

import argparse
from collections import Counter
from itertools import permutations
import json
import os
from pathlib import Path
import platform
import signal
from statistics import median
import subprocess
import sys
import time
import uuid

from check_segment_recovery import Broker, request, trace_rows, wait_until
from measure_overhead import IMAGE, IMAGE_ID, PATCH_HASH, sha
from replay_recovery import (FAULT_WORK_NS, GROUPS, REFERENCE, atomic_json, check_runner_children,
                             group_command, group_result, in_container_start, new_container, remove_container,
                             require, setup_imports)
from verify_recovery_logs import inventory


MODES = ("docker_restart", "dzh_restart", "dzh_resume")
FAULTS = ("none", "active-2", "active-3", "active-5", "before-commit-3", "after-commit-3", "before-publish")
ESTIMATES = (1900, 5000, 26000, 27000, 900)
WAIT_LIMIT = 180


def window(fault):
    if fault == "none":
        return "none", None, 0
    if fault == "before-publish":
        return "before_publish", len(GROUPS) - 1, len(GROUPS)
    mode, number = fault.rsplit("-", 1)
    group = int(number) - 1
    return mode.replace("-", "_"), group, group + (mode == "after-commit")


def evidence(path, event, **values):
    with path.open("a") as stream:
        stream.write(json.dumps(dict(event=event, ts_ns=time.monotonic_ns(), **values)) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def direct_receipts(case, attempt):
    return [json.loads(path.read_text()) for path in sorted(case.glob(f"direct-{attempt}-receipt-*.json"))]


def direct_worker(root, bundle, case, attempt, docker, container, fault):
    setup_imports(root)
    sys.path.insert(0, str(Path(__file__).resolve().parent / "agent"))
    from resident_dzh import make_environment

    config = json.loads((bundle / "manifest.json").read_text())["harness"]
    env = make_environment("direct", config, docker=str(docker), container_id=container)
    trace = case / f"direct-{attempt}.jsonl"
    point, selected, _ = window(fault)
    for index, group in enumerate(GROUPS):
        command = group_command(group, point == "active" and index == selected)
        started = time.monotonic_ns()
        evidence(trace, "dispatch", segment=index, container=container, command_sha256=sha(command.encode()))
        result = env.execute({"command": command}, timeout=WAIT_LIMIT)
        require(result["returncode"] == 0 and not result.get("exception_info"), f"Docker group failed: {result}")
        require(bool(inventory(result["output"])), f"Docker group did not execute tests: {group}")
        evidence(trace, "exec_complete", segment=index, container=container)
        if index == selected and point == "before_commit":
            evidence(trace, "fault_ready", segment=index, phase=point, container=container)
            signal.pause()
        payload = dict(code=result["returncode"], output=result["output"],
                       elapsed_ms=(time.monotonic_ns() - started) / 1e6,
                       finished_unix_ms=time.time_ns() // 1_000_000)
        atomic_json(case / f"direct-{attempt}-receipt-{index:02d}.json", dict(segment=index, result=payload))
        if index == selected and point == "after_commit":
            evidence(trace, "fault_ready", segment=index, phase=point, container=container)
            signal.pause()
    if point == "before_publish":
        evidence(trace, "fault_ready", segment=selected, phase=point, container=container)
        signal.pause()


def start_direct(root, bundle, case, attempt, docker, container, fault):
    with (case / f"direct-{attempt}.log").open("xb") as log:
        return subprocess.Popen([sys.executable, "-B", __file__, str(root), str(bundle), "--runner",
                                 str(case), str(attempt), str(docker), container, fault],
                                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                start_new_session=True)


def stop_direct(worker, killed):
    if worker is None:
        return
    if worker.poll() is None:
        worker.kill()
    status = worker.wait(timeout=20)
    if killed:
        require(status == -signal.SIGKILL, "Fault did not SIGKILL the Docker validation runner")


def managed_start(broker, workflow, container, manifest, digest, fault):
    from resident_dzh import make_environment

    point, selected, _ = window(fault)
    segments = [(group_command(group, point == "active" and index == selected), estimate)
                for index, (group, estimate) in enumerate(zip(GROUPS, ESTIMATES))]
    env = make_environment("dzh", manifest["harness"], docker=broker.environment["DZH_DOCKER"],
                           container_id=container, dzh_socket=broker.socket, run_id=workflow)
    env.register_validation(digest, segments)
    env.workflow_request("start")


def managed_status(broker, workflow, brief=False):
    status = request(broker.socket, workflow, "status", brief=brief)
    require(status["phase"] != "failed", f"Managed workflow failed: {status['error']}")
    return status


def complete(broker, workflow):
    status = managed_status(broker, workflow, brief=True)
    return status if status["phase"] == "complete" else None


def validate(receipts, files):
    require([row["segment"] for row in receipts] == list(range(len(GROUPS))), "Incomplete or unordered receipts")
    aggregate = Counter()
    seen = {}
    for group, receipt in zip(GROUPS, receipts):
        result = receipt["result"]
        listed = inventory(result["output"])
        expected = {path: count for path, count in files.items() if path == group or path.startswith(group + "/")}
        require(result["code"] == 0 and expected and listed == expected and not listed.keys() & seen.keys(),
                f"Real test inventory differs for {group}")
        seen.update(listed)
        aggregate.update(group_result(result["output"]))
    require(seen == files and aggregate == REFERENCE, "Regression outcomes differ from pinned full test")
    return dict(aggregate)


def wait_fault(case, worker, broker, workflow, docker, container, fault):
    point, selected, _ = window(fault)
    if point == "active":
        path = broker.trace if broker is not None else case / "direct-1.jsonl"
        event_name = "container_exec" if broker is not None else "dispatch"

        def dispatched():
            process = worker if worker is not None else broker.process
            require(process.poll() is None, "Validation process stopped before the fault point")
            return path.exists() and any(row["event"] == event_name and row.get("segment") == selected
                                         and row.get("container") == container for row in trace_rows(path))

        wait_until(dispatched, "Selected SymPy group was not launched", limit=WAIT_LIMIT)

        def running():
            if worker is not None:
                require(worker.poll() is None, "Docker runner stopped before the fault point")
            else:
                require(broker.process.poll() is None, "DZH broker stopped before the fault point")
            return in_container_start(docker, container)

        pid, started_ns = wait_until(running, "Selected SymPy group did not start", limit=WAIT_LIMIT)
        delay = (started_ns + FAULT_WORK_NS - time.monotonic_ns()) / 1e9
        if delay > 0:
            time.sleep(delay)
        return dict(segment=selected, container_pid=pid, command_started_ns=started_ns)
    if point == "before_publish" and broker is not None:
        finished = wait_until(lambda: complete(broker, workflow), "All managed receipts not committed", limit=WAIT_LIMIT)
        require(finished["state"]["publication"] is None, "All receipts were already published before fault")
        return dict(segment=selected, phase=point, receipts=len(finished["state"]["receipts"]))
    event_name = "workflow_test_pause" if broker is not None else "fault_ready"
    path = broker.trace if broker is not None else case / "direct-1.jsonl"

    def paused():
        if not path.exists():
            return None
        return next((row for row in trace_rows(path) if row["event"] == event_name
                     and row.get("phase") == point and row.get("segment") == selected), None)

    return wait_until(paused, f"Timed out waiting for {fault}", limit=WAIT_LIMIT)


def starts(case, broker, workflow, post_workflow, old_id, new_id, point, selected):
    if broker is not None:
        rows = [row for row in trace_rows(broker.trace) if row.get("event") == "container_exec"
                and row.get("workflow") in {workflow, post_workflow}]
        return ([row["segment"] for row in rows if row["container"] == old_id],
                [row["segment"] for row in rows if row["container"] == new_id])
    recorded = []
    for attempt in (1, 2):
        path = case / f"direct-{attempt}.jsonl"
        rows = trace_rows(path) if path.exists() else []
        launched = [row["segment"] for row in rows if row["event"] == "dispatch"]
        finished = {row["segment"] for row in rows if row["event"] == "exec_complete"}
        if attempt == 1 and point == "active":
            finished.add(selected)
        require(set(launched) == finished, "Docker dispatch lacks completion or injected fault proof")
        recorded.append(launched)
    return tuple(recorded)


def run_case(root, bundle, mode, fault, pair, manifest, digest, patch, binary, docker):
    point, selected, committed_count = window(fault)
    case = bundle / f"{pair:02d}-{fault}-{mode}"
    case.mkdir()
    is_managed = mode != "docker_restart"
    resume = mode == "dzh_resume"
    workflow = "regression"
    post_workflow = "regression-restart" if mode == "dzh_restart" else workflow
    broker = Broker(binary, docker, case) if is_managed else None
    if broker is not None:
        broker.socket = bundle / "recovery.sock"
        broker.environment["DZH_SOCKET"] = str(broker.socket)
    old_id = new_container(root, manifest, patch)
    new_id = None
    old_live = True
    worker = None
    committed = []
    first_process_id = second_process_id = fault_ns = None
    refusal = None
    started_ns = time.monotonic_ns()
    try:
        pause = f"{workflow}:{selected}:{point}" if point in {"before_commit", "after_commit"} else None
        if is_managed:
            first_process_id = broker.start(pause)
            managed_start(broker, workflow, old_id, manifest, digest, fault)
        else:
            worker = start_direct(root, bundle, case, 1, docker, old_id, fault)
            first_process_id = worker.pid
        if point != "none":
            witness = wait_fault(case, worker, broker, workflow, docker, old_id, fault)
            if is_managed:
                previous = managed_status(broker, workflow)["state"]
                committed = previous["receipts"]
                active = previous["active"]
                if point in {"active", "before_commit"}:
                    require(active is not None and active["segment"] == selected and active["container"] == old_id,
                            "Managed fault missed the active lease boundary")
                else:
                    require(active is None, "Managed fault missed the post-commit boundary")
                if point == "active":
                    real_starts = [row for row in trace_rows(broker.trace) if row["event"] == "container_exec"
                                   and row.get("workflow") == workflow and row.get("segment") == selected]
                    require(len(real_starts) == 1 and real_starts[0]["generation"] == active["generation"],
                            "No native execution evidence for the killed lease")
            else:
                committed = direct_receipts(case, 1)
            require(len(committed) == committed_count, f"Fault missed the expected commit window: {committed_count}")
            fault_ns = time.monotonic_ns()
            if is_managed:
                broker.stop(killed=True)
                second_process_id = broker.start()
                retained = managed_status(broker, workflow)
                require(retained["state"] == previous, "Managed broker restart changed durable progress")
                if active is not None:
                    reclaim = dict(container=old_id, generation=active["generation"])
                    refusal = request(broker.socket, workflow, "reclaim", expect_error=True, **reclaim)
            else:
                stop_direct(worker, True)
            remove_container(str(docker), old_id)
            old_live = False
            if is_managed and active is not None:
                state = request(broker.socket, workflow, "reclaim", **reclaim)["state"]
                require(state["active"] is None and state["receipts"] == committed, "Reclaim discarded durable progress")
            elif worker is not None:
                check_runner_children(worker)
            evidence(case / "fault.jsonl", "sigkill", fault=fault, witness=witness, fault_ns=fault_ns,
                     killed_process=first_process_id, old_container=old_id, receipts_before=committed_count,
                     reclaim_refused=refusal)
            if not resume or committed_count < len(GROUPS):
                new_id = new_container(root, manifest, patch)
                if is_managed:
                    managed_start(broker, post_workflow, new_id, manifest, digest, fault)
                else:
                    worker = start_direct(root, bundle, case, 2, docker, new_id, "none")
                    second_process_id = worker.pid

        if is_managed:
            actual = workflow if point == "none" else post_workflow
            wait_until(lambda: complete(broker, actual), "Managed validation did not finish", limit=WAIT_LIMIT)
            report = request(broker.socket, actual, "publish", input_sha256=digest)
            receipts = report["receipts"]
            require(report["active"] is None and report["publication"]["id"], "Incomplete durable report")
            if resume:
                require(receipts[:committed_count] == committed, "Recovery reexecuted previously committed receipts")
                if point in {"active", "before_commit"}:
                    require(receipts[committed_count]["generation"] > active["generation"],
                            "Recovered segment reused its old lease generation")
        else:
            require(worker.wait(timeout=WAIT_LIMIT) == 0, "Docker restart runner failed")
            receipts = direct_receipts(case, 1 if point == "none" else 2)
            report = dict(receipts=receipts, publication=dict(id=f"docker-{uuid.uuid4().hex}"))
        report["counts"] = validate(receipts, manifest["reference_inventory"])
        atomic_json(case / "report.json", report)
        report_ns = time.monotonic_ns()
        first, second = starts(case, broker, workflow, post_workflow, old_id, new_id, point, selected)
        expected_first = list(range(len(GROUPS) if point in {"none", "before_publish"} else selected + 1))
        expected_second = [] if point == "none" else list(range(committed_count if resume else 0, len(GROUPS)))
        require(first == expected_first and second == expected_second, f"Unexpected test starts: {first}, {second}")
        if is_managed:
            pubs = [row for row in trace_rows(broker.trace) if row["event"] == "workflow_published"]
            require(len(pubs) == 1 and pubs[0]["publication"] == report["publication"], "Report published more than once")
            replay = request(broker.socket, actual, "publish", input_sha256=digest)
            require(replay["publication"] == report["publication"] and replay["receipts"] == receipts,
                    "Repeated publish changed original report")
        summary = dict(mode=mode, fault=fault, pair=pair, first_process_id=first_process_id,
                       second_process_id=second_process_id, fault_ns=fault_ns, completed_ns=report_ns,
                       case_elapsed_ms=(report_ns - started_ns) / 1e6,
                       fault_to_report_ms=None if fault_ns is None else (report_ns - fault_ns) / 1e6,
                       segment_starts_before=first, segment_starts_after=second,
                       already_committed_restarts=len([segment for segment in second if segment < committed_count]),
                       old_container=old_id, new_container=new_id, report_id=report["publication"]["id"])
    finally:
        if worker is not None and worker.poll() is None:
            stop_direct(worker, False)
        if broker is not None:
            broker.stop()
        if old_live:
            remove_container(str(docker), old_id)
        if new_id is not None:
            remove_container(str(docker), new_id)
        if worker is not None:
            check_runner_children(worker)
    atomic_json(case / "metrics.json", summary)
    print(f"{case.name}: {summary['fault_to_report_ms']!r} ms after fault, starts {first} / {second}", flush=True)
    return summary


def summarize(results, faults, pairs):
    comparisons = {}
    samples = {(row["fault"], row["pair"], row["mode"]): row for row in results}
    for fault in faults:
        metric = "case_elapsed_ms" if fault == "none" else "fault_to_report_ms"
        paired = {}
        for control in MODES[:-1]:
            differences = [samples[fault, pair, control][metric] - samples[fault, pair, "dzh_resume"][metric]
                           for pair in range(1, pairs + 1)]
            paired[control] = dict(paired_saving_ms=differences, median_saving_ms=median(differences))
        comparisons[fault] = dict(metric=metric, controls=paired)
    return dict(pairs=pairs, comparisons=comparisons, cases=results)


def run_all(root, bundle, binary, docker, reference, pairs, faults):
    setup_imports(root)
    sys.path.insert(0, str(Path(__file__).resolve().parent / "agent"))
    from minisweagent import __version__
    from minisweagent.config import get_config_from_spec

    require(Path(docker) == root / "engine/bin/docker", "Container prep and runner require the same pinned Docker CLI")
    patch = (bundle / "submission.patch").read_bytes()
    require(sha(patch) == PATCH_HASH, "Unexpected fixture patch")
    original = reference.read_text()
    require(group_result(original) == REFERENCE, "Previous full regression log yielded different outcomes")
    files = inventory(original)
    require(len(files) == 87, "Previous full regression inventory is incomplete")
    task = json.loads((root / "agent/task.json").read_text())
    config = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    config.pop("environment_class", None)
    config["image"] = IMAGE
    manifest = dict(image_id=IMAGE_ID, base=task["base_commit"], tree="7d23c0279ecd62722b2c0d71d6596bbd9eabdd32",
                    patch_sha256=PATCH_HASH, harness=config, groups=GROUPS, reference_inventory=files,
                    host=platform.node(), kernel=platform.release(), mini_version=__version__, faults=faults, pairs=pairs)
    manifest_path = bundle / "manifest.json"
    if manifest_path.exists():
        expected_manifest = json.loads(json.dumps(manifest))
        prior = json.loads(manifest_path.read_text())
        require(prior == expected_manifest, "Existing run manifest differs; use a new bundle")
    else:
        atomic_json(manifest_path, manifest)
    results = []
    order = list(permutations(MODES))
    for pair in range(1, pairs + 1):
        for fault in faults:
            for mode in order[(pair - 1 + FAULTS.index(fault)) % len(order)]:
                case = bundle / f"{pair:02d}-{fault}-{mode}"
                if (case / "metrics.json").exists():
                    results.append(json.loads((case / "metrics.json").read_text()))
                    continue
                if case.exists():
                    interrupted = bundle / "interrupted" / f"{case.name}-{uuid.uuid4().hex[:8]}"
                    interrupted.parent.mkdir(exist_ok=True)
                    case.rename(interrupted)
                    (bundle / "recovery.sock").unlink(missing_ok=True)
                digest = sha(json.dumps(dict(base=manifest["base"], tree=manifest["tree"], image=IMAGE_ID,
                                             patch=PATCH_HASH, groups=GROUPS, fault=fault), sort_keys=True).encode())
                results.append(run_case(root, bundle, mode, fault, pair, manifest, digest, patch, binary, docker))
    atomic_json(bundle / "summary.json", summarize(results, faults, pairs))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--broker", type=Path)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--pairs", type=int, default=6)
    parser.add_argument("--faults", nargs="+", choices=FAULTS, default=FAULTS)
    parser.add_argument("--runner", nargs=5, help=argparse.SUPPRESS)
    args = parser.parse_args()
    root, bundle = args.root.resolve(), args.bundle.resolve()
    docker = root / "engine/bin/docker"
    if args.runner:
        case, attempt, executable, container, point = args.runner
        direct_worker(root, bundle, Path(case), int(attempt), executable, container, point)
        return
    require(args.reference is not None and args.pairs >= 1 and len(set(args.faults)) == len(args.faults),
            "Reference log, positive repeat count and distinct windows are required")
    require(len(os.fsencode(bundle / "recovery.sock")) < 108, "Use a shorter output directory for the Unix socket")
    broker = (args.broker or root / "dzh/target/release/examples/swe_tool").resolve()
    run_all(root, bundle, broker, docker, args.reference, args.pairs, args.faults)


if __name__ == "__main__":
    main()
