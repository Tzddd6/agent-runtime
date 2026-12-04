"""Compare three actual mini-SWE-agent Docker execution paths on fixed short commands."""

import argparse
from collections import defaultdict
from contextlib import ExitStack
from itertools import permutations
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time

from measure_overhead import FLAGS, IMAGE, IMAGE_ID, PATCH_HASH, SHORT, jwrite, offset, sha
from summarize_overhead import LIFECYCLE, check, describe, read_rows


BACKENDS = ("direct", "dzh-cli", "dzh")
ORDER = list(permutations(BACKENDS))
STARTUP_THRESHOLD_MS = 10
IMPROVEMENT_THRESHOLD_MS = 15


def run(root, bundle, repeats):
    sys.path[:0] = [str(bundle / "agent"), str(root / "agent"), str(root / "agent" / "site")]
    os.environ.update(MSWEA_GLOBAL_CONFIG_DIR=str(root / "agent" / "settings"),
                      LITELLM_LOCAL_MODEL_COST_MAP="True", MSWEA_SILENT_STARTUP="1")
    from minisweagent import __version__
    from minisweagent.config import get_config_from_spec
    from pilot import prepare
    from resident_dzh import make_environment

    docker = str(root / "engine/bin/docker")
    adapter = str(root / "dzh/dzh-docker")
    broker = root / "dzh/target/release/examples/swe_tool"
    socket = bundle / "dzh.sock"
    os.environ.update(DZH_DOCKER=docker, DZH_SOCKET=str(socket), DZH_TRACE=str(bundle / "broker.jsonl"), DZH_SLOTS="2")
    patch = (bundle / "submission.patch").read_bytes()
    check(sha(patch) == PATCH_HASH, "wrong patch")
    task = json.loads((root / "agent/task.json").read_text())
    cfg = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    cfg.pop("environment_class")
    metadata = dict(host=platform.node(), kernel=platform.release(), mini_version=__version__,
                    image=IMAGE, image_id=IMAGE_ID, base=task["base_commit"], patch_sha256=PATCH_HASH,
                    broker_sha256=sha(broker.read_bytes()), resident_sha256=sha((bundle / "agent/resident_dzh.py").read_bytes()),
                    flags=FLAGS, workloads=SHORT, repeats=repeats, containers={}, load_start=os.getloadavg())

    with ExitStack() as stack:
        log = stack.enter_context((bundle / "broker.log").open("w"))
        worker = subprocess.Popen([broker], stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        stack.callback(socket.unlink, missing_ok=True)
        stack.callback(worker.wait, timeout=10)
        stack.callback(worker.terminate)
        for _ in range(200):
            if socket.is_socket():
                break
            check(worker.poll() is None, "broker exited at startup")
            time.sleep(0.05)
        else:
            raise RuntimeError("broker startup timed out")

        def remove(env):
            subprocess.run([docker, "rm", "-f", env.container_id], stdout=subprocess.DEVNULL, check=True, timeout=30)
            env.container_id = None

        envs = {}
        for backend in BACKENDS:
            env = make_environment(backend, dict(cfg, image=IMAGE, run_args=FLAGS), docker=docker,
                                   dzh_executable=adapter, dzh_socket=str(socket), run_id=f"short-{backend}")
            envs[backend] = env
            stack.callback(remove, env)
            container = env.container_id
            details = json.loads(subprocess.check_output([docker, "inspect", container]))[0]
            host = details["HostConfig"]
            check((details["Image"], host["NetworkMode"], host["NanoCpus"], host["Memory"], host["PidsLimit"])
                  == (IMAGE_ID, "none", 2_000_000_000, 4 * 1024 ** 3, 512), "wrong image or requested limits")
            base, tree = prepare(docker, container, task)
            check(base == task["base_commit"], "wrong base commit")
            cmd = [docker, "exec", "-w", cfg["cwd"], container]
            subprocess.run([docker, "exec", "-i", "-w", cfg["cwd"], container, "git", "apply", "-"],
                           input=patch, check=True, timeout=30)
            check(subprocess.check_output([*cmd, "git", "diff", "--binary"], timeout=30) == patch, "wrong worktree")
            limits = subprocess.check_output([*cmd, "sh", "-c",
                "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max"], text=True, timeout=20).splitlines()
            quota, period = map(int, limits[0].split())
            check(quota == 2 * period and limits[1:] == ["4294967296", "512"], "wrong effective cgroup limits")
            metadata["containers"][backend] = dict(id=container, tree=tree, limits=limits)
        check(len({x["tree"] for x in metadata["containers"].values()}) == 1, "different trees")
        jwrite(bundle / "environment.json", metadata)

        for workload, command in SHORT.items():
            action = {"command": command}
            expected = "swe-overhead-ok\n" if workload == "short_printf" else task["base_commit"] + "\n"
            for filename, orders in (("warmups.jsonl", (ORDER[0], ORDER[-1])), ("samples.jsonl", ORDER * repeats)):
                with (bundle / filename).open("a") as stream:
                    for pair, order in enumerate(orders, 1):
                        for position, backend in enumerate(order, 1):
                            env = envs[backend]
                            if backend == "dzh-cli":
                                os.environ["DZH_RUN_ID"] = f"short-{backend}"
                            before = offset()
                            start = time.monotonic_ns()
                            result = env.execute(action)
                            end = time.monotonic_ns()
                            after = offset()
                            check(result["returncode"] == 0 and not result.get("exception_info") and result["output"] == expected,
                                  f"{backend}/{workload}: {result}")
                            row = dict(workload=workload, backend=backend, pair=pair, order=order, position=position,
                                       start_ns=start, end_ns=end, offset_ns=(before + after) // 2,
                                       offset_drift_ns=after - before, result_sha256=sha(result["output"].encode()),
                                       command_sha256=sha(command.encode()), action_id=getattr(env, "last_dzh_action_id", None))
                            stream.write(json.dumps(row) + "\n")
                            stream.flush()
            print(f"{workload}: {6 * repeats} matched triples", flush=True)
    for container in metadata["containers"].values():
        check(not subprocess.check_output([docker, "ps", "-aq", "--filter", f"id={container['id']}"], timeout=15).strip(),
              "experiment container still exists")
    metadata.update(containers_removed=True, load_end=os.getloadavg())
    jwrite(bundle / "environment.json", metadata)


def summarize(bundle):
    events = defaultdict(list)
    for event in read_rows(bundle / "broker.jsonl"):
        if "run" in event:
            events[(event["run"], event["action_id"])].append(event)
    samples = defaultdict(lambda: defaultdict(dict))
    for file in ("warmups.jsonl", "samples.jsonl"):
        for row in read_rows(bundle / file):
            backend, start, end = (row[key] for key in ("backend", "start_ns", "end_ns"))
            row["total_ms"] = (end - start) / 1e6
            if backend != "direct":
                shortlist = [key for key, span in events.items() if key[0] == f"short-{backend}" and
                             ((row["action_id"] == key[1]) if row["action_id"] else
                              start <= span[0]["unix_ns"] - row["offset_ns"] <= end)]
                check(len(shortlist) == 1, f"expected one matched DZH action for {row}")
                events_for_action = events.pop(shortlist[0])
                check([event["event"] for event in events_for_action] == LIFECYCLE and
                      len({event["syscall_id"] for event in events_for_action}) == 1 and
                      all(event["command_sha256"] == row["command_sha256"] for event in events_for_action), "wrong DZH lifecycle")
                times = [e["unix_ns"] - row["offset_ns"] for e in events_for_action]
                check([start, *times, end] == sorted([start, *times, end]), "mismatched clocks")
                completed = events_for_action[-1]
                check(completed["scheduler_status"] == 200 and events_for_action[-2]["code"] == 0 and
                      all(completed["resources_used_after_reply"][key] == 0 for key in ("cpu_milli", "memory_bytes", "pids")),
                      "wrong DZH exit or resource usage")
                row.update(pre_queue_ms=(times[0] - start) / 1e6, queue_ms=(times[1] - times[0]) / 1e6,
                           post_completed_ms=(end - times[-1]) / 1e6)
            if file == "samples.jsonl":
                triple = samples[row["workload"]][row["pair"]]
                check(backend not in triple, "duplicate backend")
                triple[backend] = row
    check(not events and samples.keys() == SHORT.keys(), "unexpected/missing actions or workloads")
    summary = {}
    for workload, triples in samples.items():
        measures = defaultdict(lambda: defaultdict(list))
        deltas = defaultdict(list)
        orders = defaultdict(int)
        for triple in triples.values():
            check(triple.keys() == set(BACKENDS) and len({v["result_sha256"] for v in triple.values()}) == 1, "incomplete triple")
            rows = sorted(triple.values(), key=lambda row: row["position"])
            order = tuple(row["backend"] for row in rows)
            check(all(tuple(row["order"]) == order for row in rows) and
                  all(a["end_ns"] <= b["start_ns"] for a, b in zip(rows, rows[1:])), "bad sequence")
            orders[order] += 1
            for backend, row in triple.items():
                for key, value in row.items():
                    if key.endswith("_ms"):
                        measures[backend][key].append(value)
            for other in ("direct", "dzh-cli"):
                deltas["resident_minus_" + other].append(triple["dzh"]["total_ms"] - triple[other]["total_ms"])
            deltas["cli_minus_direct"].append(triple["dzh-cli"]["total_ms"] - triple["direct"]["total_ms"])
        check(orders.keys() == set(ORDER) and len(set(orders.values())) == 1, "unbalanced triple orders")
        summary[workload] = dict(triples=len(triples), order_counts={" / ".join(k): v for k, v in orders.items()},
                                 backends={k: {m: describe(v) for m, v in cols.items()} for k, cols in measures.items()},
                                 paired={k: {**describe(v), "positive": sum(x > 0 for x in v)} for k, v in deltas.items()})
    passed = all(abs(s["paired"]["resident_minus_direct"]["p50_ms"]) <= STARTUP_THRESHOLD_MS and
                 s["paired"]["resident_minus_dzh-cli"]["p50_ms"] <= -IMPROVEMENT_THRESHOLD_MS for s in summary.values())
    return dict(workloads=summary, gate=dict(passed=passed, resident_direct_p50_abs_max_ms=STARTUP_THRESHOLD_MS,
                                            resident_cli_p50_min_saved_ms=IMPROVEMENT_THRESHOLD_MS))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--repeats", type=int, default=4, help="number of six-order cycles")
    args = parser.parse_args()
    bundle = args.bundle.resolve()
    if args.repeats < 1 or len(os.fsencode(bundle / "dzh.sock")) >= 108 or (bundle / "broker.jsonl").exists():
        parser.error("use a fresh bundle with a short path and a positive cycle count")
    run(args.root.resolve(), bundle, args.repeats)
    summary = summarize(bundle)
    jwrite(bundle / "summary.json", summary)
    print(json.dumps(summary["gate"]), flush=True)


if __name__ == "__main__":
    main()
