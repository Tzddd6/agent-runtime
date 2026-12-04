"""Compare invoking the unchanged DZH CLI adapter in a subprocess and in a resident Python process."""

import argparse
from collections import defaultdict
from contextlib import ExitStack, redirect_stdout
import io
import json
import os
from pathlib import Path
import platform
import runpy
import signal
import subprocess
import sys
import time
import uuid

from measure_overhead import FLAGS, IMAGE, IMAGE_ID, SHORT, jwrite, offset, sha
from summarize_overhead import LIFECYCLE, check, describe, read_rows


def invoke(client, adapter_main, argv, pair, order):
    run = uuid.uuid4().hex
    os.environ["DZH_RUN_ID"] = run
    environment = os.environ.copy()
    initial_offset = offset()
    if client == "cli":
        start = time.monotonic_ns()
        process = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, timeout=30, env=environment)
        end = time.monotonic_ns()
        code, output = process.returncode, process.stdout
    else:
        old_argv = sys.argv
        sys.argv = argv
        try:
            with io.BytesIO() as buffer, io.TextIOWrapper(buffer) as capture, redirect_stdout(capture):
                signal.alarm(30)
                start = time.monotonic_ns()
                code = adapter_main()
                end = time.monotonic_ns()
                output = buffer.getvalue()
        finally:
            signal.alarm(0)
            sys.argv = old_argv
    final_offset = offset()
    check(code == 0 and output == b"swe-overhead-ok\n",
          f"{client} {run} returned {code} and {output[:500]!r}")
    return dict(client=client, run_id=run, pair=pair, order=order, started_ns=start, finished_ns=end,
                exit_code=code, output_sha256=sha(output), wall_offset_ns=(initial_offset + final_offset) // 2,
                wall_offset_drift_ns=final_offset - initial_offset)


def analyze(bundle, argv):
    spans = defaultdict(list)
    for event in read_rows(bundle / "broker.jsonl"):
        if "run" in event:
            spans[event["run"]].append(event)
    argv_hash = sha(json.dumps(argv[1:], ensure_ascii=False).encode())
    cmd_hash = sha(argv[-1].encode())
    pairs = defaultdict(dict)
    observed = set()
    traces = []
    for name in ("warmups", "samples"):
        for row in read_rows(bundle / f"{name}.jsonl"):
            run = row["run_id"]
            events = spans[run]
            check(run not in observed and [e["event"] for e in events] == LIFECYCLE,
                  f"{run}: unexpected lifecycle")
            observed.add(run)
            check(len({(e["syscall_id"], e["action_id"]) for e in events}) == 1
                  and all(e["argv_sha256"] == argv_hash and e["command_sha256"] == cmd_hash for e in events),
                  f"{run}: unexpected arguments or action")
            completed = events[-1]
            check(events[-2]["code"] == row["exit_code"] == 0 and completed["scheduler_status"] == 200
                  and completed.get("scheduler_error") is None
                  and all(completed["resources_used_after_reply"].get(k) == 0
                          for k in ("cpu_milli", "memory_bytes", "pids")), f"{run}: invalid completion")
            q, a, _, _, _, done = [e["unix_ns"] - row["wall_offset_ns"] for e in events]
            start, end = row["started_ns"], row["finished_ns"]
            check(start <= q <= a <= done <= end, f"{run}: inconsistent clocks")
            metrics = dict(total=(end - start)/1e6, pre_queue=(q - start)/1e6, queue=(a - q)/1e6,
                           allocated_to_completed=(done - a)/1e6, result=(end - done)/1e6)
            traces.append(dict(**row, warmup=name == "warmups", metrics_ms=metrics))
            if name == "samples":
                pair = pairs[row["pair"]]
                check(row["client"] not in pair, f"{run}: duplicate client")
                pair[row["client"]] = (row, metrics)
    check(observed == spans.keys(), "unmatched broker events")
    clients = {client: defaultdict(list) for client in ("cli", "resident")}
    deltas = defaultdict(list)
    orders = defaultdict(int)
    for number, pair in pairs.items():
        check(pair.keys() == clients.keys(), f"pair {number}: missing client")
        (cr, cm), (rr, rm) = pair["cli"], pair["resident"]
        check(cr["order"] == rr["order"] and cr["output_sha256"] == rr["output_sha256"],
              f"pair {number}: sample mismatch")
        first, second = (cr, rr) if cr["order"] == "AB" else (rr, cr)
        check(first["finished_ns"] <= second["started_ns"], f"pair {number}: unexpected order")
        orders[cr["order"]] += 1
        for key in cm:
            clients["cli"][key].append(cm[key])
            clients["resident"][key].append(rm[key])
            deltas[key].append(cm[key] - rm[key])
    check(orders["AB"] == orders["BA"] and orders["AB"] > 0, "unbalanced order")
    with (bundle / "phase_rows.jsonl").open("w") as stream:
        for row in traces:
            stream.write(json.dumps(row) + "\n")
    return {
        "pairs": len(pairs), "order_counts": dict(orders), "A": "cli", "B": "resident",
        "clock": "monotonic, with broker realtime converted via per-call offset",
        "max_abs_wall_offset_drift_ns": max(abs(r["wall_offset_drift_ns"]) for r in traces),
        "percentiles": "median and nearest-rank p95, milliseconds",
        "clients": {c: {k: describe(v) for k, v in cols.items()} for c, cols in clients.items()},
        "paired_cli_minus_resident": {k: {**describe(v), "cli_greater": sum(x > 0 for x in v)}
                                      for k, v in deltas.items()},
    }


def run(root, bundle, count):
    sys.path.insert(0, str(root / "agent" / "site"))
    os.environ.update(MSWEA_GLOBAL_CONFIG_DIR=str(root / "agent" / "settings"),
                      LITELLM_LOCAL_MODEL_COST_MAP="True", MSWEA_SILENT_STARTUP="1")
    from minisweagent.config import get_config_from_spec
    from minisweagent.environments.docker import DockerEnvironment

    docker = str(root / "engine/bin/docker")
    adapter = str(root / "dzh/dzh-docker")
    broker = root / "dzh/target/release/examples/swe_tool"
    endpoint = bundle / "dzh.sock"
    os.environ.update(DZH_DOCKER=docker, DZH_SOCKET=str(endpoint), DZH_TRACE=str(bundle / "broker.jsonl"),
                      DZH_SLOTS="2")
    config = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    config.pop("environment_class")
    adapter_main = runpy.run_path(adapter)["main"]
    with ExitStack() as stack:
        log = stack.enter_context((bundle / "broker.log").open("w"))
        worker = subprocess.Popen([broker], stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        stack.callback(endpoint.unlink, missing_ok=True)
        stack.callback(worker.wait, timeout=10)
        stack.callback(worker.terminate)
        for _ in range(200):
            if endpoint.is_socket():
                break
            check(worker.poll() is None, "broker exited at startup")
            time.sleep(0.05)
        else:
            raise RuntimeError("broker startup timed out")
        env = DockerEnvironment(executable=docker, image=IMAGE, run_args=FLAGS, **config)
        container = env.container_id
        def remove_container():
            subprocess.run([docker, "rm", "-f", container], check=True, stdout=subprocess.DEVNULL, timeout=30)
            env.container_id = None
        stack.callback(remove_container)
        details = json.loads(subprocess.check_output([docker, "inspect", container]))[0]
        host = details["HostConfig"]
        check((details["Image"], host["NetworkMode"], host["NanoCpus"], host["Memory"], host["PidsLimit"])
              == (IMAGE_ID, "none", 2_000_000_000, 4 * 1024 ** 3, 512), "wrong image or limits")
        argv = [adapter, "exec", "-w", config["cwd"]]
        for key, value in config["env"].items():
            argv.extend(["-e", f"{key}={value}"])
        argv.extend([container, *config["interpreter"], SHORT["short_printf"]])
        environment = dict(image_id=details["Image"], container=container, flags=FLAGS, exec_args=argv[1:],
                           host=platform.node(), kernel=platform.release(), adapter_sha256=sha(Path(adapter).read_bytes()),
                           broker_sha256=sha(broker.read_bytes()), python=sys.executable, pairs=count, warmup_pairs=2)
        jwrite(bundle / "environment.json", environment)
        def resident_timeout(signum, frame):
            raise TimeoutError("resident adapter timed out")
        old_handler = signal.signal(signal.SIGALRM, resident_timeout)
        stack.callback(signal.signal, signal.SIGALRM, old_handler)
        for filename, pairs in (("warmups", 2), ("samples", count)):
            with (bundle / f"{filename}.jsonl").open("x") as out:
                for pair in range(1, pairs + 1):
                    clients = ("cli", "resident") if pair % 2 else ("resident", "cli")
                    order = "AB" if pair % 2 else "BA"
                    for client in clients:
                        row = invoke(client, adapter_main, argv, pair, order)
                        out.write(json.dumps(row) + "\n")
                        out.flush()
    check(not subprocess.check_output([docker, "ps", "-aq", "--filter", f"id={container}"]).strip(),
          "benchmark container still exists")
    environment["container_removed"] = True
    jwrite(bundle / "environment.json", environment)
    summary = analyze(bundle, argv)
    jwrite(bundle / "summary.json", summary)
    print(json.dumps(summary, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="remote SWE pilot installation")
    parser.add_argument("bundle", type=Path, help="new run directory")
    parser.add_argument("--pairs", default=24, type=int)
    args = parser.parse_args()
    bundle = args.bundle.resolve()
    if args.pairs < 2 or args.pairs % 2:
        parser.error("use a positive even pair count")
    bundle.mkdir(parents=True, exist_ok=True)
    if any((bundle / name).exists() for name in ("dzh.sock", "broker.jsonl", "samples.jsonl", "warmups.jsonl", "environment.json")):
        parser.error("use a fresh bundle")
    if len(os.fsencode(bundle / "dzh.sock")) >= 108:
        parser.error("bundle path is too long for a Unix socket")
    run(args.root.resolve(), bundle, args.pairs)


if __name__ == "__main__":
    main()
