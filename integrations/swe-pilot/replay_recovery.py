"""Measure restart and durable group recovery for the real SymPy regression on openEuler."""

import argparse
from collections import Counter
from contextlib import closing
import json
import os
from pathlib import Path
import platform
import re
import shlex
import signal
import sqlite3
from statistics import median
import subprocess
import sys
import time
import uuid

from measure_overhead import FLAGS, IMAGE, IMAGE_ID, LONG_HASH, PATCH_HASH, sha


GROUPS = (
    "sympy/polys/tests/test_fields.py",
    "sympy/printing/tests",
    "sympy/combinatorics/tests",
    "sympy/core/tests",
    "sympy/polys/tests/test_rings.py",
)
EMPTY_ORIGINAL_SELECTOR = "sympy/polys/tests/test_domains.py"
REFERENCE = {"passed": 2852, "skipped": 97, "expected to fail": 54, "expected to fail but passed": 1}
MARKER = "/tmp/swe-recovery-start"
FAULT_GROUP = 3
FAULT_WORK_NS = 150_000_000
MODES = {"docker_restart": ("direct", False), "dzh_restart": ("dzh", False), "dzh_resume": ("dzh", True)}


def require(condition, problem):
    if not condition:
        raise RuntimeError(problem)


def atomic_json(path, payload):
    temp = path.with_suffix(".partial")
    with temp.open("x") as stream:
        json.dump(payload, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temp.rename(path)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def setup_imports(root):
    sys.path[:0] = [str(Path(__file__).resolve().parent / "agent"), str(root / "agent"), str(root / "agent/site")]
    os.environ.update(MSWEA_GLOBAL_CONFIG_DIR=str(root / "agent/settings"),
                      LITELLM_LOCAL_MODEL_COST_MAP="True", MSWEA_SILENT_STARTUP="1")


def open_db(path):
    database = sqlite3.connect(path)
    database.row_factory = sqlite3.Row
    database.execute("PRAGMA synchronous=FULL")
    return database


def create_db(path, input_digest):
    with closing(open_db(path)) as database, database:
        database.executescript("""
            CREATE TABLE manifest (digest TEXT NOT NULL);
            CREATE TABLE groups (
                attempt INTEGER NOT NULL,
                group_no INTEGER NOT NULL,
                name TEXT NOT NULL,
                container TEXT NOT NULL,
                run_id TEXT NOT NULL,
                started_ns INTEGER NOT NULL,
                finished_ns INTEGER,
                result TEXT,
                log_sha256 TEXT,
                PRIMARY KEY (attempt, group_no)
            );
        """)
        database.execute("INSERT INTO manifest VALUES (?)", (input_digest,))


def group_result(output):
    match = re.search(r"tests finished:\s*(.*?)\s+in\s+[\d.]+\s+seconds?", output, re.S)
    require(match is not None, "SymPy output omitted the canonical suite summary")
    summary = " ".join(match[1].split())
    counts = dict.fromkeys(REFERENCE, 0)
    for part in summary.rstrip(",").split(","):
        term = re.fullmatch(r"\s*(\d+) (.+?)\s*", part)
        require(term is not None and term[2] in counts, f"Unexpected SymPy result: {summary}")
        counts[term[2]] = int(term[1])
    require(counts["passed"] > 0, "Group ran zero passing tests")
    return counts


def group_command(name, mark):
    return f"cd /testbed && python - <<'PY'\n" + (
        "import os\nimport time\nfrom pathlib import Path\nimport sympy\n"
        + (f"Path({MARKER!r}).write_text(f'{{os.getpid()}} {{time.monotonic_ns()}}\\n')\n" if mark else "")
        + f"raise SystemExit(not sympy.test({name!r}, subprocess=False, colors=False))\nPY"
    )


def run_attempt(root, bundle, case, mode, attempt, container, digest):
    setup_imports(root)
    from resident_dzh import make_environment

    backend, use_receipts = MODES[mode]
    settings = json.loads((bundle / "manifest.json").read_text())
    args = dict(container_id=container, docker=str(root / "engine/bin/docker"),
                dzh_executable=str(root / "dzh/dzh-docker"), dzh_socket=str(bundle / "dzh.sock"))
    with closing(open_db(case / "groups.sqlite")) as database:
        require(database.execute("SELECT digest FROM manifest").fetchone()[0] == digest, "Input digest changed")
        for group_no, name in enumerate(GROUPS, 1):
            if attempt == 2 and use_receipts:
                receipt = database.execute("SELECT result, log_sha256 FROM groups WHERE attempt=1 AND group_no=?",
                                           (group_no,)).fetchone()
                if receipt is not None and receipt["result"] is not None:
                    logfile = case / f"attempt-1-group-{group_no}.log"
                    require(sha(logfile.read_bytes()) == receipt["log_sha256"], f"Receipt log changed: {logfile}")
                    continue
            run_id = uuid.uuid4().hex
            env = make_environment(backend, settings["harness"], run_id=run_id, **args)
            with database:
                database.execute("INSERT INTO groups VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL)",
                                 (attempt, group_no, name, container, run_id, time.monotonic_ns()))
            result = env.execute({"command": group_command(name, attempt == 1 and group_no == FAULT_GROUP)},
                                 timeout=180)
            logfile = case / f"attempt-{attempt}-group-{group_no}.log"
            output = result["output"]
            data = output.encode()
            with logfile.open("xb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            directory = os.open(case, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            require(result["returncode"] == 0 and not result.get("exception_info"),
                    f"Group {name} failed, see {logfile}")
            counts = group_result(output)
            with database:
                database.execute("UPDATE groups SET finished_ns=?, result=?, log_sha256=? WHERE attempt=? AND group_no=?",
                                 (time.monotonic_ns(), json.dumps(counts, sort_keys=True), sha(data), attempt, group_no))


def new_container(root, manifest, patch):
    from pilot import prepare

    docker = str(root / "engine/bin/docker")
    ident = subprocess.check_output([docker, "run", "-d", "--name", f"swe-recovery-{uuid.uuid4().hex[:12]}",
                                     "-w", "/testbed", *FLAGS, IMAGE, "sleep", "2h"], text=True, timeout=60).strip()
    try:
        info = json.loads(subprocess.check_output([docker, "inspect", ident], timeout=20))[0]
        require(info["Image"] == IMAGE_ID and info["HostConfig"]["NetworkMode"] == "none", "Container image or network differs")
        require(prepare(docker, ident, {"base_commit": manifest["base"]}) == [manifest["base"], manifest["tree"]],
                "Unexpected git base")
        prefix = [docker, "exec", "-w", "/testbed"]
        subprocess.run([*prefix, "-i", ident, "git", "apply", "-"], input=patch, check=True, timeout=30)
        require(subprocess.check_output([*prefix, ident, "git", "diff", "--binary"], timeout=30) == patch,
                "Patched tree differs from the replay")
        limits = subprocess.check_output([*prefix, ident, "cat", "/sys/fs/cgroup/cpu.max", "/sys/fs/cgroup/memory.max",
                                          "/sys/fs/cgroup/pids.max"], text=True, timeout=20).splitlines()
        require(limits == ["200000 100000", "4294967296", "512"], f"Effective cgroup limits differ: {limits}")
    except BaseException:
        remove_container(docker, ident)
        raise
    return ident


def remove_container(docker, ident):
    subprocess.run([docker, "rm", "-f", ident], stdout=subprocess.DEVNULL, timeout=45, check=True)
    require(not subprocess.check_output([docker, "ps", "-aq", "--filter", f"id={ident}"], timeout=20).strip(),
            "Container remained after cleanup")


def start_runner(root, bundle, case, mode, attempt, container, input_digest):
    with (case / f"runner-{attempt}.log").open("xb") as stream:
        return subprocess.Popen([sys.executable, "-B", __file__, str(root), str(bundle), "--runner",
                                 str(case), mode, str(attempt), container, input_digest],
                                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                start_new_session=True)


def in_container_start(docker, ident):
    check = f"if read pid started < {shlex.quote(MARKER)} 2>/dev/null && kill -0 \"$pid\" 2>/dev/null; then echo \"$pid $started\"; fi"
    found = subprocess.run([docker, "exec", ident, "sh", "-c", check], capture_output=True, text=True, timeout=10)
    require(found.returncode == 0, f"Could not observe recovery workload: {found.stderr}")
    if found.stdout.strip():
        pid, started_ns = map(int, found.stdout.split())
        return pid, started_ns
    return None


def inject_fault(docker, ident, runner, case):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        require(runner.poll() is None, f"Runner exited before the selected fault, see {case / 'runner-1.log'}")
        with closing(open_db(case / "groups.sqlite")) as database:
            rows = database.execute("SELECT * FROM groups WHERE attempt=1 ORDER BY group_no").fetchall()
        if len(rows) == FAULT_GROUP:
            require(all(row["result"] is not None for row in rows[:-1]), "Pre-fault receipts were not durable")
            require(rows[-1]["result"] is None, "Group ended before planned kill")
            marker = in_container_start(docker, ident)
            if marker:
                test_pid, started_ns = marker
                delay = (started_ns + FAULT_WORK_NS - time.monotonic_ns()) / 1e9
                if delay > 0:
                    time.sleep(delay)
                cutoff_ns = time.monotonic_ns()
                require(started_ns <= cutoff_ns, "Container and host use different monotonic clocks")
                runner.kill()
                require(runner.wait(timeout=20) == -signal.SIGKILL, "Fault did not terminate the attempt with SIGKILL")
                return dict(fault_ns=cutoff_ns, case_runner_pid=runner.pid, group=FAULT_GROUP,
                            group_pid=test_pid, group_start_ns=started_ns,
                            group_work_before_fault_ms=(cutoff_ns-started_ns)/1e6,
                            action_run=rows[-1]["run_id"])
        time.sleep(0.025 if len(rows) >= FAULT_GROUP else 0.10)
    raise TimeoutError(f"No live marker from group {FAULT_GROUP}: {case}")


def check_runner_children(runner):
    for _ in range(100):
        entries = subprocess.check_output(["ps", "-eo", "pgid=,stat="], text=True, timeout=5).splitlines()
        if not any(int(pgid) == runner.pid and not status.startswith("Z")
                   for pgid, status in map(str.split, entries)):
            return
        time.sleep(0.05)
    raise RuntimeError(f"Live descendants remained in runner process group {runner.pid}")


def verify_rows(case, reuse):
    with closing(open_db(case / "groups.sqlite")) as database:
        rows = [dict(row) for row in database.execute("SELECT * FROM groups ORDER BY attempt, group_no")]
    before = [row for row in rows if row["attempt"] == 1]
    after = [row for row in rows if row["attempt"] == 2]
    require([row["group_no"] for row in before] == list(range(1, FAULT_GROUP + 1))
            and before[-1]["result"] is None, "Incorrect fault window")
    require([row["group_no"] for row in after] == list(range(FAULT_GROUP if reuse else 1, len(GROUPS)+1)),
            "Resume started the wrong groups")
    completed = (before[:-1] if reuse else []) + after
    total = Counter()
    for row in completed:
        require(row["result"] is not None, f"Group absent from complete report: {row['group_no']}")
        total.update(json.loads(row["result"]))
    require(total == REFERENCE, f"Aggregate of independent groups differs from original single regression: {total}")
    if not reuse:
        for initial, repeated in zip(before[:-1], after):
            require(initial["result"] == repeated["result"], "Rerun changed a completed group's test result")
    return rows, completed, dict(total)


def run_case(root, bundle, mode, pair, manifest, input_digest, patch):
    case = bundle / f"{pair}-{mode}"
    case.mkdir()
    create_db(case / "groups.sqlite", input_digest)
    docker = str(root / "engine/bin/docker")
    ident = new_container(root, manifest, patch)
    runner = None
    try:
        runner = start_runner(root, bundle, case, mode, 1, ident, input_digest)
        fault = inject_fault(docker, ident, runner, case)
        atomic_json(case / "fault.json", fault)
    finally:
        if runner and runner.poll() is None:
            runner.kill()
            runner.wait(timeout=20)
        remove_container(docker, ident)
        if runner:
            check_runner_children(runner)

    recovered = new_container(root, manifest, patch)
    runner = None
    try:
        runner = start_runner(root, bundle, case, mode, 2, recovered, input_digest)
        require(runner.wait(timeout=360) == 0, f"Recovery runner failed: {case / 'runner-2.log'}")
        rows, completed, total = verify_rows(case, MODES[mode][1])
        report = dict(mode=mode, pair=pair, input_digest=input_digest, groups=completed, result=total, fault=fault)
        atomic_json(case / "report.json", report)
        returned = time.monotonic_ns()
    finally:
        if runner and runner.poll() is None:
            runner.kill()
            runner.wait(timeout=20)
        remove_container(docker, recovered)
        if runner:
            check_runner_children(runner)

    before, after = ([row for row in rows if row["attempt"] == attempt] for attempt in (1, 2))
    wasted = sum(row["finished_ns"]-row["started_ns"] for row in after if row["group_no"] < FAULT_GROUP)
    metrics = dict(mode=mode, pair=pair, fault_to_report_ms=(returned-fault["fault_ns"])/1e6,
                   repeated_committed_group_ms=wasted/1e6, group_work_before_fault_ms=fault["group_work_before_fault_ms"],
                   starts_before_fault=[row["group_no"] for row in before],
                   starts_after_fault=[row["group_no"] for row in after],
                   previously_committed_groups_restarted=FAULT_GROUP-1 if not MODES[mode][1] else 0,
                   interrupted_group_restarted=True, result=total,
                   group_results={row["name"]: json.loads(row["result"]) for row in completed}, original_container_removed=True,
                   resumed_container_removed=True)
    atomic_json(case / "metrics.json", metrics)
    print(f"{case.name}: {metrics['fault_to_report_ms']/1000:.3f} s from SIGKILL to durable complete report", flush=True)
    return metrics, rows


def verify_broker(trace, expected):
    records = {}
    for record in map(json.loads, trace.read_text().splitlines()):
        if "run" in record:
            records.setdefault(record["run"], []).append(record)
    require(records.keys() == expected, "Broker events do not match observed DZH groups")
    for run_id, events in records.items():
        require([event["event"] for event in events] == ["queued", "allocated", "worker_spawn", "container_exec",
                                                        "worker_exit", "completed"], f"Incomplete group {run_id}")
        completed = events[-1]
        require(completed["scheduler_status"] == 200 and all(value == 0 for value in completed["resources_used_after_reply"].values()),
                f"Resources not released after {run_id}")


def run_all(root, bundle, pairs, modes):
    setup_imports(root)
    from minisweagent import __version__
    from minisweagent.config import get_config_from_spec

    path = bundle / "dzh.sock"
    require(len(os.fsencode(path)) < 108 and not path.exists(), "Use a fresh short socket path")
    docker = str(root / "engine/bin/docker")
    broker = root / "dzh/target/release/examples/swe_tool"
    os.environ.update(DZH_DOCKER=docker, DZH_SOCKET=str(path), DZH_TRACE=str(bundle / "broker.jsonl"), DZH_SLOTS="2")
    task = json.loads((root / "agent/task.json").read_text())
    source = json.loads((bundle / "dzh-tool-example.json").read_text())["command"]
    patch = (bundle / "submission.patch").read_bytes()
    require(sha(patch) == PATCH_HASH and sha(source.encode()) == LONG_HASH
            and all(group in source for group in (*GROUPS, EMPTY_ORIGINAL_SELECTOR)),
            "Retained SWE-pilot workload changed")
    config = dict(get_config_from_spec("benchmarks/swebench")["environment"])
    config.pop("environment_class")
    config.update(image=IMAGE, run_args=FLAGS)
    manifest = dict(image_id=IMAGE_ID, base=task["base_commit"], tree="7d23c0279ecd62722b2c0d71d6596bbd9eabdd32",
                    patch_sha256=PATCH_HASH, original_command_sha256=LONG_HASH, harness=config, mini_version=__version__,
                    group_commands=[group_command(group, False) for group in GROUPS], fault_group=FAULT_GROUP,
                    fault_work_ns=FAULT_WORK_NS, empty_original_selector=EMPTY_ORIGINAL_SELECTOR,
                    host=platform.node(), kernel=platform.release(),
                    expected_full_suite_result=REFERENCE)
    input_digest = sha(json.dumps(manifest, sort_keys=True).encode())
    atomic_json(bundle / "manifest.json", manifest)
    with (bundle / "broker.log").open("x") as log:
        worker = subprocess.Popen([broker], stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            for _ in range(100):
                if path.is_socket():
                    break
                require(worker.poll() is None, "DZH broker exited before listening")
                time.sleep(0.05)
            require(path.is_socket(), "DZH broker socket startup timed out")
            results = []
            dzh_runs = set()
            for pair in range(1, pairs+1):
                for mode in modes if pair % 2 else reversed(modes):
                    metric, rows = run_case(root, bundle, mode, pair, manifest, input_digest, patch)
                    require(not results or results[0]["group_results"] == metric["group_results"],
                            "Independent group results disagree between cases")
                    results.append(metric)
                    if MODES[mode][0] == "dzh":
                        dzh_runs.update(row["run_id"] for row in rows)
            if dzh_runs:
                verify_broker(bundle / "broker.jsonl", dzh_runs)
        finally:
            worker.terminate()
            worker.wait(timeout=10)
            path.unlink(missing_ok=True)
    comparison = {}
    for mode in modes:
        if mode == "dzh_resume" or "dzh_resume" not in modes:
            continue
        paired = []
        for pair in range(1, pairs+1):
            first = next(row for row in results if row["mode"] == mode and row["pair"] == pair)
            second = next(row for row in results if row["mode"] == "dzh_resume" and row["pair"] == pair)
            paired.append(first["fault_to_report_ms"]-second["fault_to_report_ms"])
        comparison[mode] = dict(paired_savings_ms=paired, median_savings_ms=median(paired))
    atomic_json(bundle / "summary.json", dict(input_digest=input_digest, pairs=pairs, results=results, comparison=comparison))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--pairs", type=int, default=2)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--runner", nargs=5, metavar=("CASE", "MODE", "ATTEMPT", "CONTAINER", "INPUT_DIGEST"),
                        help=argparse.SUPPRESS)
    args = parser.parse_args()
    root, bundle = args.root.resolve(), args.bundle.resolve()
    if args.runner:
        case, mode, attempt, container, digest = args.runner
        run_attempt(root, bundle, Path(case), mode, int(attempt), container, digest)
    else:
        require(args.pairs >= 1 and len(args.modes) == len(set(args.modes)), "Invalid case count or modes")
        run_all(root, bundle, args.pairs, args.modes)


if __name__ == "__main__":
    main()
