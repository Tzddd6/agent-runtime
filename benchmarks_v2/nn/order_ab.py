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
        proc = subprocess.Popen([args.binary, "--port", "0", "--data-dir",
                                 Path(scratch) / "data", "--cgroup-root", attempts],
                                cwd=args.source, env=env, stdout=subprocess.PIPE, stderr=log)
        try:
            with selectors.DefaultSelector() as poller:
                poller.register(proc.stdout, selectors.EVENT_READ)
                check(poller.select(20), "daemon startup timeout")
            url = proc.stdout.readline().decode().strip()
            match = re.fullmatch(r"http://127\.0\.0\.1:(\d+)/console/", url)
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
                  harness_sha256=harness_hashes(),
                  request=REQUEST, response_sha256=sha(ANSWER))
    write(args.out / "config.json", config)
    with server(args, attempts) as (port, csrf, watch):
        warm = order(port, csrf, -1, CLOCK(), args.out)
        write(args.out / "warmup.json", warm)
        check(warm["verified"], f"warmup failed: {warm.get('error', warm['outcome'])}")
        before = counters(group)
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
        pss = tree_pss([group])
    summary = dict(total=len(rows), on_time=sum(r["on_time"] for r in rows),
                   strict=sum(r["strict"] for r in rows), duration_s=duration,
                   http_429=sum(r.get("http") == 429 for r in rows),
                   verified=sum(r["verified"] for r in rows), before=before, after=after,
                   tree_pss_after_drain=pss, post_stop=counters(group),
                   leftovers=[p.name for p in attempts.iterdir() if p.is_dir()])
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
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    (args.out / "service.log").write_text(res.stdout)
    print(res.stdout, flush=True)
    res.check_returncode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["single", "smoke", "_arm"])
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--source", type=Path, default=ROOT)
    parser.add_argument("--width", type=int, choices=[16, 32], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--disable", default="")
    parser.add_argument("--size", type=int, choices=[2, SIZE], help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.command == "_arm":
        arm(args)
    else:
        args.size = 2 if args.command == "smoke" else SIZE
        launch(args)


if __name__ == "__main__":
    main()
