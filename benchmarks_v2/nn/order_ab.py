"""Offline order_service load driver. Run on Linux with a delegated systemd user manager.

single and smoke are diagnostics. Each arm runs inside its own network namespace
and 2 CPU / 1 GiB cgroup, including daemon, workers, client, mock and judge.
Never derive success or E2E from the daemon's deadline_met.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import resource
import selectors
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from isolation import counters, prepare_delegation, tree_pss
from order_judge import RESPONSE, ROOT, check, judge, sha

WATCH_PATH = ROOT / "tools/nn/publication_watch.py"
sys.path.insert(0, str(WATCH_PATH.parent))
from publication_watch import PublicationWatch


def harness_hashes():
    return {p.name: sha(p.read_bytes()) for p in (HERE / "order_ab.py", HERE / "order_judge.py", WATCH_PATH)}


CLOCK = time.monotonic_ns
INTERVAL_NS = 125_000_000
DEADLINE_NS = 4_000_000_000
SIZE = 120
CAPACITY_ENV = "AIOS_NN_ORDER_MAX_CALLS"
SUMMARY_ENV = "AIOS_NN_STATUS_SUMMARY"
COW_ENV = "AIOS_NN_TEMPLATE_COW"
COW_MODES = ("freeze", "prepare", "both")
CAPACITY_CALLS = 121  # One setup request, then the full batch. Diagnostic only.
REQUEST = dict(preset="engineering", project="order_service", workers=2,
               queue=True, deterministic_stub=False, tenant_id="default", deadline_ms=4000,
               model_budget={"calls": 1, "output_tokens": 4096})
ANSWER = json.dumps({
    "model": "deepseek-chat", "object": "chat.completion",
    "choices": [{"index": 0, "message": {"role": "assistant",
                 "content": json.dumps({"files": RESPONSE})}, "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 120, "completion_tokens": 90, "total_tokens": 210},
}).encode()


def write(path, data):
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    tmp.replace(path)


def record(path, data):
    with path.open("a") as stream:
        stream.write(json.dumps(data, ensure_ascii=False, allow_nan=False) + "\n")


DAEMON_ENV_KEYS = ("AIOS_MAX_CONCURRENT_JOBS", "AIOS_ENGINEERING_TESTER_CPU_MILLI",
                   "AIOS_ENGINEERING_QUEUE_PER_TENANT", "AIOS_NN_DISABLE", "AIOS_NN_ONESHOT")


class Telemetry:
    """Optional reads outside the timed path. One that fails stays None and is recorded."""

    def __init__(self):
        self.errors = {}

    def __call__(self, name, function, *args):
        try:
            return function(*args)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            self.errors[name] = f"{type(exc).__name__}: {exc}"
            return None


def tree_pids(group):
    """PIDs of every cgroup in the tree, once each, as strings."""
    pids = set()
    for procs in group.glob("**/cgroup.procs"):
        try:
            pids.update(procs.read_text().split())
        except OSError:
            continue  # a subgroup can go away between listing and reading
    return pids


def process_identity(pid):
    """Executable identity, falling back to comm for hardened non-dumpable processes."""
    row = {"pid": int(pid)}
    try:
        row["exe"] = os.path.basename(os.readlink(f"/proc/{pid}/exe"))
    except OSError as exc:
        row["exe_error"] = f"{type(exc).__name__}: {exc}"
        try:
            row["comm"] = Path(f"/proc/{pid}/comm").read_text().strip()
        except OSError:
            pass
        if row.get("comm", "").startswith("aios-model-serv"):
            row["exe"] = "aios-model-service"
            row["exe_source"] = "comm"
    return row


def process_inventory(group):
    """Executable identity of every process in the tree, including unreadable ones."""
    return [process_identity(pid) for pid in sorted(tree_pids(group), key=int)]


def proc_cpu_ms(group):
    """CPU time of aiosd/model-service in this cgroup tree, outside the timed path."""
    tick = 1000.0 / os.sysconf("SC_CLK_TCK")
    result = {}
    for pid in tree_pids(group):
        try:
            exe = process_identity(pid).get("exe")
            if exe not in ("aiosd", "aios-model-service"):
                continue
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            result[exe] = result.get(exe, 0.0) + (int(fields[11]) + int(fields[12])) * tick
        except OSError:
            continue
    return result


def rusage_ms():
    result = {}
    for name, who in (("driver_self", resource.RUSAGE_SELF),
                      ("judge_children", resource.RUSAGE_CHILDREN)):
        usage = resource.getrusage(who)
        result[name] = (usage.ru_utime + usage.ru_stime) * 1000.0
    return result


def pressure_totals(group):
    """Stall totals in usec per cgroup, keyed `<relative path>:<resource>.<kind>`."""
    result = {}
    for directory in [group, *group.glob("**/")]:
        for resource in ("cpu", "memory", "io"):
            try:
                lines = (directory / f"{resource}.pressure").read_text().splitlines()
            except OSError:
                continue  # not tracked here, or a subgroup that already went away
            for line in lines:
                kind, _, raw = line.partition(" ")
                total = next((int(item.split("=")[1]) for item in raw.split()
                              if item.startswith("total=")), None)
                if total is not None:
                    result[f"{directory.relative_to(group)}:{resource}.{kind}"] = total
    return result


def diagnostic_snapshot(port):
    code, raw = request(port, "/core/status")
    check(code == 200, "missing DRF snapshot")
    status = json.loads(raw)
    drf = status["drf"]
    name = REQUEST["project"] + "_patcher_agent"
    agent = drf["agents"][name]
    keys = ("model_calls_used", "max_model_calls", "tokens_used",
            "input_tokens_used", "output_tokens_used", "max_tokens")
    budget = {"agent": name, "global_model_calls": drf["global_model_calls"],
              "global_output_tokens": drf["global_output_tokens"], **{k: agent[k] for k in keys}}
    result = {"model_budget": budget}
    if "console_summary" in status:
        result["console_summary"] = status["console_summary"]
    return result


def status_psi(port):
    code, raw = request(port, "/api/status")
    if code != 200:
        return {"http": code}
    return json.loads(raw).get("psi_preemption")


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        if (self.path != "/v1/chat/completions" or body.get("model") != "deepseek-chat"
                or body.get("max_tokens") != 4096 or body.get("temperature") != 0):
            self.send_error(400)
            return
        with self.server.log_lock:
            record(self.server.log_path, {"body_sha256": sha(raw), "max_tokens": 4096,
                                          "start_ns": CLOCK(), "response_sha256": sha(ANSWER)})
        time.sleep(.080)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(ANSWER)))
        self.end_headers()
        self.wfile.write(ANSWER)


def request(port, route, body=None, csrf=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        if body is None:
            conn.request("GET", route)
        else:
            conn.request("POST", route, json.dumps(body), {
                "Content-Type": "application/json", "X-AgentRT-CSRF": csrf})
        res = conn.getresponse()
        return res.status, res.read()
    finally:
        conn.close()


def terminal(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request("GET", path + "/events")
        res = conn.getresponse()
        check(res.status == 200, f"SSE HTTP {res.status}")
        complete = False
        for line in res:
            if line.startswith(b"event:"):
                complete = line[6:].strip() == b"complete"
            elif complete and line.startswith(b"data:"):
                return json.loads(line[5:])
        raise ValueError("missing terminal event")
    finally:
        conn.close()


@contextmanager
def server(args, attempts):
    with (ThreadingHTTPServer(("127.0.0.1", 8000), Fixture) as provider,
          tempfile.TemporaryDirectory(prefix="state-", dir=args.out) as scratch,
          (args.out / "aiosd.log").open("wb") as log, ExitStack() as watches):
        watch = None
        provider.log_lock = threading.Lock()
        provider.log_path = args.out / "provider.jsonl"
        provider.log_path.touch()
        threading.Thread(target=provider.serve_forever, daemon=True).start()
        bindir = args.binary.parent
        env = dict(PATH="/usr/bin:/bin", LANG="C.UTF-8", HOME=scratch,
                   TMPDIR=scratch, AIOS_BACKEND="rust", AIOS_ENGINEERING_ONLINE="1",
                   AIOS_WORKER_BIN=str(bindir / "aios-worker"),
                   AIOS_MODEL_SERVICE_BIN=str(bindir / "aios-model-service"),
                   AIOS_ENGINEERING_PYTHON=sys.executable, AIOS_ENGINEERING_ROOT=str(args.source),
                   AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS="1", AIOS_NN_DISABLE=args.disable)
        env.update(args.daemon_env)
        if "AIOS_NN_ONESHOT" in args.daemon_env:
            import sysconfig
            library = Path(sys.base_prefix) / "lib" / sysconfig.get_config_var("LDLIBRARY")
            env["AIOS_NN_LIBPYTHON"] = str(library.resolve(strict=True))
        proc = subprocess.Popen([args.binary, "--port", "0", "--data-dir",
                                 Path(scratch) / "data", "--cgroup-root", attempts],
                                cwd=args.source, env=env, stdout=subprocess.PIPE, stderr=log)
        try:
            with selectors.DefaultSelector() as poller:
                poller.register(proc.stdout, selectors.EVENT_READ)
                check(poller.select(20), "daemon startup timeout")
            url = proc.stdout.readline().decode().strip()
            match = re.fullmatch(r"http://127\.0\.0\.1:(\d+)/(?:api/status|console/)", url)
            check(match, "missing local daemon URL (see aiosd.log)")
            port = int(match[1])
            csrf = json.loads(request(port, "/api/status")[1])["csrf"]
            profile = dict(id="local-mock", label="Local Loopback Mock", provider="vllm",
                           model="deepseek-chat", key="offline-only-test-id",
                           base_url=f"http://127.0.0.1:{provider.server_port}/v1")
            for action, data in [("save", profile), ("select", {"id": profile["id"]})]:
                status, _ = request(port, "/api/model-profiles/" + action, data, csrf)
                check(status == 200, f"local profile {action} HTTP {status}")
            watch = watches.enter_context(PublicationWatch(Path(scratch) / "data" / "jobs"))
            yield port, csrf, watch
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            proc.stdout.close()
            provider.shutdown()
            # After daemon exit and outside the measured interval, verify final
            # files independently of its telemetry. Keep the setup receipt too.
            if watch is not None:
                write(args.out / "publications.json", watch.snapshot())


def order(port, csrf, index, target, out):
    start = CLOCK()
    body = dict(REQUEST, request_id=("warmup" if index < 0 else f"ord{index:04d}"))
    row = dict(index=index, planned_ns=target, started_ns=start, request=body,
               client_queue_ms=(start - target) / 1e6, outcome="error", on_time=False,
               strict=False, verified=False)
    try:
        code, data = request(port, "/api/jobs", body, csrf)
        row.update(submit_http_ms=(CLOCK() - start) / 1e6, http=code)
        reply = json.loads(data)
        if code != 202:
            row.update(outcome=f"http_{code}", error=reply.get("error"))
            return row
        job_id = row["job_id"] = reply["id"]
        check(re.fullmatch("[a-f0-9]{32}", job_id), "unexpected job id")
        path = "/api/jobs/" + job_id
        event = terminal(port, path)
        row.update(terminal_ns=CLOCK(), status=event["status"])
        if event["status"] == "succeeded":
            begin = CLOCK()
            code, raw = request(port, path + "/download")
            complete = CLOCK()
            row.update(download_http=code, download_ms=(complete - begin) / 1e6)
            check(code == 200, f"download HTTP {code}")
            row.update(downloaded_ns=complete, elapsed_ms=(complete - target) / 1e6,
                       zip_sha256=sha(raw), zip_bytes=len(raw))
            try:
                verdict = judge(raw, job_id)
                finish = CLOCK()
                row.update(judge=verdict, judged_ns=finish, judge_ms=(finish - complete) / 1e6,
                           strict_ms=(finish - target) / 1e6, verified=verdict["passed"])
            finally:
                (out / f"{index:04d}.zip").write_bytes(raw)
            if row["verified"]:
                row["on_time"] = complete - target <= DEADLINE_NS
                row["strict"] = finish - target <= DEADLINE_NS
                row["outcome"] = "on_time" if row["on_time"] else "late"
            else:
                row["outcome"] = "judge_failed"
        else:
            row["outcome"] = event["status"]
        try:
            code, data = request(port, path)
            check(code == 200, f"job HTTP {code}")
            job = json.loads(data)
            row.update({k: job.get(k) for k in (
                "admission_queue_ms", "stage_timings_ms", "performance", "wal_recovery",
                "deadline_met", "agent_telemetry", "model_calls", "error", "states")})
            row["artifact"] = (job.get("engineering") or {}).get("artifact")
        except Exception as exc:
            row["telemetry_error"] = str(exc)
    except Exception as exc:
        row.update(error=f"{type(exc).__name__}: {exc}",
                   outcome="timeout" if isinstance(exc, TimeoutError) else "error")
    finally:
        row["finished_ns"] = CLOCK()
    return row


def arm(args):
    check(os.geteuid() != 0, "run as a delegated unprivileged user")
    group = prepare_delegation()
    check([name for _, name in socket.if_nameindex()] == ["lo"], "need private network")
    limits = {k: (group / k).read_text().strip() for k in (
        "cpu.max", "memory.max", "memory.swap.max", "pids.max")}
    check(limits["cpu.max"] == "200000 100000" and limits["memory.max"] == str(1 << 30)
          and limits["memory.swap.max"] == "0", "wrong cgroup limits")
    attempts = group / "attempts"
    attempts.mkdir()
    (attempts / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    config = dict(binary=str(args.binary), source=str(args.source), width=args.width,
                  disable=args.disable, size=args.size, limits=limits, cgroup=str(group),
                  interval_ms=125, deadline_ms=4000, delay_ms=80, python=sys.version,
                  sha256={k: sha((args.binary.parent / k).read_bytes())
                          for k in ("aiosd", "aios-worker", "aios-model-service")},
                  harness_sha256=harness_hashes(), daemon_env=args.daemon_env,
                  request=REQUEST, response_sha256=sha(ANSWER))
    write(args.out / "config.json", config)
    telemetry = Telemetry()
    with server(args, attempts) as (port, csrf, watch):
        psi_before = status_psi(port)
        warm = order(port, csrf, -1, CLOCK(), args.out)
        write(args.out / "warmup.json", warm)
        check(warm["verified"], f"warmup failed: {warm.get('error', warm['outcome'])}")
        before = counters(group)
        before.update(proc_cpu_ms=telemetry("proc_cpu_ms", proc_cpu_ms, group), process_inventory=telemetry("process_inventory", process_inventory, group), rusage_ms=telemetry("rusage_ms", rusage_ms), pressure_totals=telemetry("pressure_totals", pressure_totals, group))  # NN-ORDER-TELEMETRY
        rows = []
        with ThreadPoolExecutor(max_workers=args.width) as pool:
            started = CLOCK()
            futures = []
            for i in range(args.size):
                scheduled = started + INTERVAL_NS * i
                wait = (scheduled - CLOCK()) / 1e9
                if wait > 0:
                    time.sleep(wait)
                record(args.out / "arrivals.jsonl", {"index": i, "planned_ns": scheduled})
                futures.append(pool.submit(order, port, csrf, i, scheduled, args.out))
                if i % 16 == 0:
                    watch.drain()
                for future in list(futures):
                    if future.done():
                        rows.append(future.result())
                        record(args.out / "rows.jsonl", rows[-1])
                        futures.remove(future)
            for future in futures:
                rows.append(future.result())
                record(args.out / "rows.jsonl", rows[-1])
        duration = (max(r["finished_ns"] for r in rows) - started) / 1e9
        after = counters(group)
        after.update(proc_cpu_ms=telemetry("proc_cpu_ms", proc_cpu_ms, group), process_inventory=telemetry("process_inventory", process_inventory, group), rusage_ms=telemetry("rusage_ms", rusage_ms), pressure_totals=telemetry("pressure_totals", pressure_totals, group), psi_preemption=telemetry("psi_preemption", status_psi, port))  # NN-ORDER-TELEMETRY
        pss = tree_pss([group])
        # Unscored diagnostics only. Keep this extra read outside the timed
        # interval, the CPU counters and the fixed PSS sampling point.
        if args.audit_budget:
            after.update(diagnostic_snapshot(port))
    summary = dict(total=len(rows), on_time=sum(r["on_time"] for r in rows),
                   strict=sum(r["strict"] for r in rows), duration_s=duration,
                   http_429=sum(r.get("http") == 429 for r in rows),
                   verified=sum(r["verified"] for r in rows), before=before, after=after,
                   tree_pss_after_drain=pss, psi_before=psi_before, post_stop=counters(group),
                   leftovers=[p.name for p in attempts.iterdir() if p.is_dir()],
                   telemetry_errors=telemetry.errors)
    write(args.out / "run.json", summary)
    print(json.dumps({k: v for k, v in summary.items() if not isinstance(v, dict)}))


def launch(args):
    args.out.mkdir(parents=True, exist_ok=False)
    cmd = ["systemd-run", "--user", "--pipe", "--wait", "--collect",
           "-p", "Delegate=yes", "-p", "PrivateNetwork=yes",
           "-p", "CPUQuota=200%", "-p", "MemoryMax=1G", "-p", "MemorySwapMax=0",
           "-p", "RuntimeMaxSec=300", "--working-directory=" + str(ROOT),
           sys.executable, "-B", str(Path(__file__).resolve()), "_arm",
           "--binary", str(args.binary.resolve()), "--source", str(args.source.resolve()),
           "--width", str(args.width), "--out", str(args.out.resolve()),
           "--disable", args.disable, "--size", str(args.size)]
    # Formal order_matrix launches supply neither diagnostic flag.
    if getattr(args, "audit_budget", False):
        cmd.append("--audit-budget")
    if getattr(args, "capacity", False):
        cmd.append("--capacity")
    if getattr(args, "status_summary", False):
        cmd.append("--status-summary")
    if getattr(args, "template_cow", None):
        cmd.extend(["--template-cow", args.template_cow])
    for key, value in args.daemon_env.items():
        cmd.extend(["--daemon-env", f"{key}={value}"])
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    (args.out / "service.log").write_text(res.stdout)
    print(res.stdout, flush=True)
    res.check_returncode()


def parse_daemon_env(items):
    result = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or key not in DAEMON_ENV_KEYS or not value or any(ch.isspace() for ch in value):
            raise argparse.ArgumentTypeError(f"invalid diagnostic daemon environment: {item!r}")
        if key == "AIOS_NN_ONESHOT" and value not in ("zip", "judge", "both"):
            raise argparse.ArgumentTypeError("one-shot mode must be zip, judge or both")
        result[key] = value
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["single", "smoke", "_arm"])
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--source", type=Path, default=ROOT)
    parser.add_argument("--width", type=int, choices=[16, 32], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--disable", default="")
    parser.add_argument("--size", type=int, choices=[2, SIZE], help=argparse.SUPPRESS)
    parser.add_argument("--audit-budget", action="store_true", help="Read DRF counters after draining")
    parser.add_argument("--capacity", action="store_true",
                        help="Isolated cold/both diagnostic with 121 order patcher calls")
    parser.add_argument("--status-summary", action="store_true",
                        help="Enable status summaries only on an audited both capacity arm")
    parser.add_argument("--template-cow", choices=COW_MODES,
                        help="Test one template change on the audited 121-call summary arm")
    parser.add_argument("--daemon-env", action="append", default=[], metavar="KEY=VALUE")
    args = parser.parse_args()
    args.daemon_env = parse_daemon_env(args.daemon_env)
    if args.template_cow and not args.status_summary:
        parser.error("--template-cow requires --status-summary")
    if args.status_summary and (not args.capacity or args.daemon_env != {"AIOS_NN_ONESHOT": "both"}):
        parser.error("--status-summary requires --capacity with both one-shot workers")
    if args.capacity:
        if (not args.audit_budget or args.disable
                or args.daemon_env not in ({}, {"AIOS_NN_ONESHOT": "both"})):
            parser.error("--capacity requires --audit-budget and an unmodified cold or both arm")
        # Keep the override out of the general daemon-env whitelist. A formal
        # reader rejects this nonempty environment even on the cold arm.
        if args.command == "_arm":
            args.daemon_env[CAPACITY_ENV] = str(CAPACITY_CALLS)
            if args.status_summary:
                args.daemon_env[SUMMARY_ENV] = "1"
            if args.template_cow:
                args.daemon_env[COW_ENV] = args.template_cow
    if args.command == "_arm":
        arm(args)
    else:
        args.size = 2 if args.command == "smoke" else SIZE
        launch(args)


if __name__ == "__main__":
    main()
