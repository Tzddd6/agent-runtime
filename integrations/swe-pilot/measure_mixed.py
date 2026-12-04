"""Compare segmented scheduling policies on real SymPy jobs."""

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess
import sys
import time
import uuid

from measure_overhead import IMAGE, IMAGE_ID, PATCH_HASH, jwrite, sha
from replay_recovery import GROUPS, REFERENCE, group_command, group_result
from segment_inventory import build_segments, segment_command
from verify_recovery_logs import inventory


ESTIMATES = (1900, 5000, 26000, 27000, 900)
URGENT = "cd /testbed && git diff --check && python - <<'PY'\nimport sympy\nx = sympy.Symbol('x')\nassert not hasattr(x, '__dict__')\nassert x + x == 2*x\nassert str(x) == 'x'\nprint('patch-validated')\nPY"
POLICIES = ("fifo", "edf", "dzh", "segment-fifo")
SCENARIOS = {"early": (0, 0, 6000), "busy": (1, 1, 6000), "long-segment": (2, 4, 6000)}
FLAGS = ["--rm", "--network=none", "--cpus=1", "--memory=4g", "--pids-limit=512",
         "--cap-drop=ALL", "--security-opt=no-new-privileges"]


def check(condition, problem):
    if not condition:
        raise RuntimeError(problem)


def command(args, timeout=45):
    return subprocess.check_output(args, text=True, timeout=timeout).strip()


def remove(docker, container):
    command([docker, "rm", "-f", container])
    check(not command([docker, "ps", "-aq", "--no-trunc", "--filter", f"id={container}"]), "leftover container")


def prepare_container(stack, docker, config, patch, task, cgroup, slice_name):
    from pilot import prepare

    container = command([docker, "run", "-d", "--name", f"swe-mixed-{uuid.uuid4().hex[:12]}",
                         "--cgroup-parent", slice_name, "-w", config["cwd"], *FLAGS, IMAGE, "sleep", "2h"])
    stack.callback(remove, docker, container)
    detail = json.loads(command([docker, "inspect", container]))[0]
    check(detail["Image"] == IMAGE_ID and detail["HostConfig"]["NetworkMode"] == "none", "wrong image or network")
    child = Path(f"/proc/{detail['State']['Pid']}/cgroup").read_text().strip().removeprefix("0::")
    check(Path(child).parent == Path(cgroup), f"container outside shared cgroup: {child}")
    limits = command([docker, "exec", container, "cat", "/sys/fs/cgroup/cpu.max",
                      "/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/pids.max"]).splitlines()
    check(limits == ["100000 100000", "4294967296", "512"], f"unexpected child limits: {limits}")
    base, tree = prepare(docker, container, task)
    check(base == task["base_commit"], "wrong baseline")
    prefix = [docker, "exec", "-w", config["cwd"]]
    subprocess.run([*prefix, "-i", container, "git", "apply", "-"], input=patch, check=True, timeout=30)
    check(subprocess.check_output([*prefix, container, "git", "diff", "--binary"], timeout=30) == patch, "wrong patch")
    return dict(id=container, tree=tree, cgroup=child, limits=limits)


def validate_report(report, role, expected_inventory, inventory_parts):
    check(report["publication"]["id"], "missing durable report ID")
    receipts = report["receipts"]
    if role == "urgent":
        check(len(receipts) == 1 and receipts[0]["result"]["code"] == 0 and
              receipts[0]["result"]["output"].strip() == "patch-validated", "urgent validation failed")
        return
    counts = Counter()
    seen = {}
    check(len(receipts) == len(inventory_parts), "incomplete receipts")
    for index, receipt in enumerate(receipts):
        result = receipt["result"]
        check(receipt["segment"] == index and result["code"] == 0, "invalid segment receipt")
        listed = inventory(result["output"])
        expected = {key: expected_inventory[key] for key in inventory_parts[index]}
        check(listed == expected and not seen.keys() & listed.keys(), f"wrong regression coverage in segment {index}")
        seen.update(listed)
        counts.update(group_result(result["output"]))
    check(seen == expected_inventory and counts == REFERENCE, "long regression differed from reference")


def read_events(stream):
    while True:
        cursor = stream.tell()
        line = stream.readline()
        if not line.endswith("\n"):
            stream.seek(cursor)
            return
        yield json.loads(line)


def cpu_usage(cgroup):
    return int(dict(line.split() for line in (Path("/sys/fs/cgroup" + cgroup) / "cpu.stat").read_text().splitlines())["usage_usec"])


def run_case(root, bundle, broker, docker, config, parent, scenario, policy, pair, expected_inventory,
             layout, regression, inventory_parts):
    from resident_dzh import make_environment

    case = bundle / f"{layout}-{scenario}-{pair:02d}-{policy}"
    case.mkdir()
    trace = case / "events.jsonl"
    socket = bundle / "broker.sock"
    patch = (bundle / "submission.patch").read_bytes()
    check(sha(patch) == PATCH_HASH, "wrong patch")
    task = json.loads((root / "agent/task.json").read_text())
    cgroup, slice_name = parent
    coarse, fine, deadline_ms = SCENARIOS[scenario]
    group_at_arrival = coarse if layout == "coarse" else fine
    envvars = dict(os.environ, DZH_DOCKER=docker, DZH_SOCKET=str(socket), DZH_TRACE=str(trace), DZH_SLOTS="2",
                   DZH_WORKFLOW_STATE=str(case / "workflows.json"), DZH_WORKFLOW_POLICY=policy)
    plans = {"long-a": regression, "long-b": regression, "urgent": ((URGENT, 1300),)}
    with ExitStack() as stack:
        containers = {name: prepare_container(stack, docker, config, patch, task, cgroup, slice_name) for name in plans}
        check(len({detail["tree"] for detail in containers.values()}) == 1, "worktrees differ")
        envs = {name: make_environment("dzh", config, docker=docker, container_id=detail["id"],
                                      dzh_socket=str(socket), run_id=name) for name, detail in containers.items()}
        log = stack.enter_context((case / "broker.log").open("w"))
        worker = subprocess.Popen([broker], stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=envvars)

        def stop():
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=10)
            socket.unlink(missing_ok=True)

        stack.callback(stop)
        for _ in range(200):
            if socket.is_socket():
                break
            check(worker.poll() is None, "broker failed at startup")
            time.sleep(.025)
        check(socket.is_socket(), "broker socket unavailable")
        arrivals, starts, published = {}, {}, {}
        arrivals_wall, published_wall = {}, {}
        finished = set()
        initial_cpu = cpu_usage(cgroup)

        def submit(name):
            arrivals[name] = time.monotonic_ns()
            arrivals_wall[name] = time.time_ns()
            digest = sha(json.dumps([IMAGE_ID, PATCH_HASH, containers[name]["tree"], plans[name]]).encode())
            envs[name].register_validation(digest, plans[name], deadline_ms=deadline_ms if name == "urgent" else None)
            envs[name].workflow_request("start")
            return digest

        inputs = {name: submit(name) for name in ("long-a", "long-b")}
        with trace.open() as raw:
            expire = time.monotonic() + 210
            while len(published) != len(plans) and time.monotonic() < expire:
                check(worker.poll() is None, "broker stopped during jobs")
                for event in read_events(raw):
                    name = event.get("workflow") or event.get("run")
                    kind = event["event"]
                    if kind == "container_exec" and name in plans:
                        key = (name, event["segment"])
                        check(key not in starts, f"duplicate execution {key}")
                        starts[key] = event
                    if kind == "workflow_completed" and name in plans:
                        finished.add(name)
                    if kind == "workflow_failed" and name in plans:
                        raise RuntimeError(f"workflow {name} failed: {event}")
                if "urgent" not in arrivals and all((name, group_at_arrival) in starts for name in ("long-a", "long-b")):
                    active = {name: envs[name].workflow_request("status", brief=True)["state"]["active"] for name in ("long-a", "long-b")}
                    check(all(lease and lease["segment"] == group_at_arrival for lease in active.values()),
                          f"arrival barrier missed simultaneous segment {group_at_arrival}: {active}")
                    jwrite(case / "at-arrival.json", dict(active=active, deadline_ms=deadline_ms,
                           started={name: starts[(name, group_at_arrival)] for name in active}))
                    inputs["urgent"] = submit("urgent")
                for name in sorted(finished - published.keys()):
                    document = envs[name].workflow_request("publish", input_sha256=inputs[name])
                    published[name] = time.monotonic_ns()
                    published_wall[name] = time.time_ns()
                    validate_report(document, name, expected_inventory, inventory_parts)
                    jwrite(case / f"report-{name}.json", document)
                time.sleep(.01)
        check(len(published) == len(plans), "did not publish all reports")
        check(set(starts) == {(name, i) for name, segments in plans.items() for i in range(len(segments))}, "wrong segment starts")
        cpu = cpu_usage(cgroup) - initial_cpu
        latency = {name: (published[name] - start) / 1e6 for name, start in arrivals.items()}
        elapsed = (max(published.values()) - min(arrivals.values())) / 1e6
        row = dict(policy=policy, layout=layout, scenario=scenario, pair=pair, urgent_ms=latency["urgent"], urgent_deadline_ms=deadline_ms,
                   urgent_on_time=latency["urgent"] <= deadline_ms, latencies_ms=latency, makespan_ms=elapsed,
                   reports_per_hour=3 * 3_600_000 / elapsed, shared_cpu_us=cpu, starts=len(starts), containers=containers,
                   arrivals_unix_ns=arrivals_wall, published_unix_ns=published_wall)
    row["containers_removed"] = True
    jwrite(case / "metrics.json", row)
    print(f"{case.name}: urgent {row['urgent_ms']:.1f} ms, all reports {row['makespan_ms']/1000:.2f} s", flush=True)
    return row


def summarize(rows):
    def p95(values):
        return sorted(values)[(95 * len(values) + 99) // 100 - 1]

    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["scenario"], row["policy"])].append(row)
    result = {}
    for (scenario, policy), data in grouped.items():
        urgent = [row["urgent_ms"] for row in data]
        long = [row["latencies_ms"][name] for row in data for name in ("long-a", "long-b")]
        metrics = dict(n=len(data), urgent_p50_ms=median(urgent), urgent_p95_ms=p95(urgent),
                       urgent_values_ms=urgent, urgent_ontime=sum(row["urgent_on_time"] for row in data),
                       long_p95_ms=p95(long), makespan_p50_ms=median(row["makespan_ms"] for row in data),
                       mean_reports_per_hour=sum(row["reports_per_hour"] for row in data) / len(data),
                       cpu_p50_ms=median(row["shared_cpu_us"] for row in data) / 1000)
        if policy == "dzh":
            comparisons = {key: {row["pair"]: row for row in other} for (current, key), other in grouped.items()
                           if current == scenario and key != "dzh"}
            metrics["paired_urgent_delta_ms"] = {key: [row["urgent_ms"] - other[row["pair"]]["urgent_ms"]
                                                      for row in data if row["pair"] in other]
                                                  for key, other in comparisons.items()}
        result.setdefault(scenario, {})[policy] = metrics
    return result


def orders(policies):
    index = [0, 1, 3, 2] if len(policies) == 4 else list(range(len(policies)))
    cycles = [tuple(policies[(position + shift) % len(policies)] for position in index) for shift in range(len(policies))]
    return cycles if len(policies) == 4 else cycles + [tuple(reversed(row)) for row in cycles]


def run(args):
    root, bundle, broker = args.root.resolve(), args.bundle.resolve(), args.broker.resolve()
    sample_path = bundle / "samples.jsonl"
    manifest_path = bundle / "manifest.json"
    check(args.resume or not manifest_path.exists(), "use a fresh bundle or pass --resume")
    check(len(os.fsencode(bundle / "broker.sock")) < 108, "bundle path exceeds socket limit")
    sys.path[:0] = [str(Path(__file__).resolve().parent / "agent"), str(root / "agent"), str(root / "agent/site")]
    os.environ.update(MSWEA_GLOBAL_CONFIG_DIR=str(root / "agent/settings"),
                      LITELLM_LOCAL_MODEL_COST_MAP="True", MSWEA_SILENT_STARTUP="1")
    from minisweagent import __version__
    from minisweagent.config import get_config_from_spec

    docker = str(root / "engine/bin/docker")
    config = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    config.pop("environment_class")
    config.update(image=IMAGE, run_args=FLAGS)
    expected_inventory = inventory((bundle / "regression-reference.log").read_text())
    check(len(expected_inventory) == 87, "unexpected reference coverage")
    if args.layout == "coarse":
        parts = [tuple(path for path in expected_inventory if group in path) for group in GROUPS]
        regression = tuple(zip((group_command(name, False) for name in GROUPS), ESTIMATES))
    else:
        finer = build_segments(expected_inventory)
        parts = [segment.paths for segment in finer]
        regression = [(segment_command(segment), segment.estimate_ms) for segment in finer]
    slice_name = f"app-swemixed{uuid.uuid4().hex[:8]}.slice"
    command(["systemctl", "--user", "start", slice_name])
    try:
        command(["systemctl", "--user", "set-property", "--runtime", slice_name,
                 "CPUQuota=200%", "MemoryMax=8G", "TasksMax=1024"])
        cgroup = command(["systemctl", "--user", "show", "-p", "ControlGroup", "--value", slice_name])
        parent = Path("/sys/fs/cgroup" + cgroup)
        limits = {name: (parent / name).read_text().strip() for name in ("cpu.max", "memory.max", "pids.max")}
        check(list(limits.values()) == ["200000 100000", "8589934592", "1024"], f"wrong aggregate quota: {limits}")
        blocks = orders(args.policies)
        manifest = dict(kernel=platform.release(), host=platform.node(), mini=__version__,
               scenarios={name: SCENARIOS[name] for name in args.scenarios}, orders=blocks, policies=args.policies,
               layout=args.layout, groups=parts, estimates_ms=[estimate for _, estimate in regression],
               urgent=URGENT, benchmark_rounds=args.rounds,
               shared_cgroup=cgroup, parent_limits=limits, flags=FLAGS, image=IMAGE_ID,
               patch_sha256=PATCH_HASH, broker_sha256=sha(broker.read_bytes()))
        if manifest_path.exists():
            frozen = json.loads(manifest_path.read_text())
            check({**json.loads(json.dumps(manifest)), "shared_cgroup": frozen["shared_cgroup"]} == frozen,
                  "resume changed the frozen workload, policies, host, or binary")
        else:
            jwrite(manifest_path, manifest)
        rows = [json.loads(line) for line in sample_path.read_text().splitlines()] if sample_path.exists() else []
        completed = {(row["scenario"], row["pair"], row["policy"]) for row in rows}
        check(len(completed) == len(rows), "duplicate case in existing result")
        for pair in range(1, args.rounds + 1):
            for scenario in args.scenarios:
                for policy in blocks[(pair - 1) % len(blocks)]:
                    if (scenario, pair, policy) in completed:
                        continue
                    case = bundle / f"{args.layout}-{scenario}-{pair:02d}-{policy}"
                    if case.exists():
                        check(args.resume, f"unexpected existing case {case.name}")
                        failure = bundle / "interrupted" / f"{case.name}-{uuid.uuid4().hex[:8]}"
                        failure.parent.mkdir(exist_ok=True)
                        case.rename(failure)
                    row = run_case(root, bundle, str(broker), docker, config, (cgroup, slice_name),
                                   scenario, policy, pair, expected_inventory, args.layout, regression, parts)
                    rows.append(row)
                    with sample_path.open("a") as stream:
                        stream.write(json.dumps(row) + "\n")
        jwrite(bundle / "summary.json", summarize(rows))
    finally:
        command(["systemctl", "--user", "stop", slice_name])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("broker", type=Path)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--layout", choices=("coarse", "fine"), default="coarse")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--scenarios", nargs="+", choices=SCENARIOS, default=["busy"])
    parser.add_argument("--policies", nargs="+", choices=POLICIES, default=["fifo", "edf", "dzh"])
    args = parser.parse_args()
    check(args.rounds >= 1 and len(args.policies) >= 2 and len(set(args.policies)) == len(args.policies)
          and len(set(args.scenarios)) == len(args.scenarios), "invalid workload matrix")
    run(args)


if __name__ == "__main__":
    main()
