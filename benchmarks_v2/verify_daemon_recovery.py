"""Supplemental B3 F5 probe against the actual loopback aiosd daemon."""

from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event, Lock, Thread
import argparse
import importlib.util
import json
import os
import re
import selectors
import signal
import subprocess
import sys
import time

from isolation import prepare_delegation


class StartupRefused(RuntimeError):
    pass


def _load_fixture(source):
    path = source / "tools" / "verify_wal_crash_recovery.py"
    spec = importlib.util.spec_from_file_location("aios_frozen_recovery_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PausedProvider(ThreadingHTTPServer):
    def __init__(self, fixture):
        self.fixture = fixture
        self.calls = 0
        self.call_lock = Lock()
        self.second_request = Event()
        self.release = Event()
        super().__init__(("127.0.0.1", 0), Handler)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        _ = self.rfile.read(int(self.headers["Content-Length"]))
        provider = self.server
        with provider.call_lock:
            provider.calls += 1
            sequence = provider.calls
        if sequence == 2:
            provider.second_request.set()
            if not provider.release.wait(timeout=25):
                self.send_error(504)
                return
        source = provider.fixture.PRICING_BUGGY_VALID_AST if sequence == 1 else provider.fixture.PRICING_FIXED
        value = {
            "id": f"fixture-{sequence}", "model": "deepseek-chat",
            "choices": [{"index": 0, "finish_reason": "stop", "message": {
                "role": "assistant", "content": json.dumps({"source": source}),
            }}],
            "usage": {"prompt_tokens": 200, "completion_tokens": 90, "total_tokens": 290},
        }
        raw = json.dumps(value).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            # The first daemon is deliberately torn down with this request in flight.
            pass


@contextmanager
def _daemon(source, artifacts, data, attempts, fixture):
    env = {
        "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "AIOS_BACKEND": "rust",
        "AIOS_ENGINEERING_ONLINE": "1", "AIOS_ENGINEERING_PYTHON": sys.executable,
        "AIOS_ENGINEERING_ROOT": str(source), "AIOS_WORKER_BIN": str(artifacts / "aios-worker"),
        "AIOS_MODEL_SERVICE_BIN": str(artifacts / "aios-model-service"),
    }
    diagnostics = TemporaryFile()
    proc = subprocess.Popen(
        [str(artifacts / "aiosd"), "--port", "0", "--data-dir", str(data), "--cgroup-root", str(attempts)],
        env=env, stdout=subprocess.PIPE, stderr=diagnostics,
    )
    try:
        with selectors.DefaultSelector() as ready:
            ready.register(proc.stdout, selectors.EVENT_READ)
            if not ready.select(timeout=15):
                raise TimeoutError("aiosd emitted no readiness frame")
            line = proc.stdout.readline()
        match = re.fullmatch(rb"http://127\.0\.0\.1:(\d+)/(?:api/status|console/)\r?\n", line)
        if not match:
            diagnostics.seek(0)
            raise StartupRefused(diagnostics.read(4096).decode(errors="replace").strip() or "Missing loopback readiness frame")
        port = int(match.group(1))
        status, body = fixture.http_json(port, "GET", "/api/status")
        if status != 200:
            raise RuntimeError("aiosd status precondition failed")
        yield proc, port, body["csrf"]
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        proc.stdout.close()
        diagnostics.close()


def _model_profile(fixture, local, port, csrf):
    status, _ = fixture.http_json(port, "POST", "/api/model-profiles/save", {
        "id": "fixture", "label": "Loopback fixture", "provider": "vllm", "model": "deepseek-chat",
        "key": "synthetic-loopback-key", "base_url": f"http://127.0.0.1:{local.server_port}/v1",
    }, csrf)
    if status != 200:
        raise RuntimeError("Could not save the loopback fixture profile")
    status, _ = fixture.http_json(port, "POST", "/api/model-profiles/select", {"id": "fixture"}, csrf)
    if status != 200:
        raise RuntimeError("Could not select the loopback fixture profile")


def _await_terminal(port, job):
    connection = HTTPConnection("127.0.0.1", port, timeout=35)
    try:
        connection.request("GET", f"/api/jobs/{job}/events")
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Unexpected status from aiosd events endpoint: {response.status}")
        event = None
        for line in response:
            if line.startswith(b"event:"):
                event = line[6:].strip()
            if event == b"complete" and line.startswith(b"data:"):
                return json.loads(line[5:])
        raise RuntimeError("aiosd finished its events stream without terminal evidence")
    finally:
        connection.close()


def measure(source, artifacts):
    fixture = _load_fixture(source)
    root = prepare_delegation()
    attempts = root / "isolated-attempts"
    attempts.mkdir()
    (attempts / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    job_body = {
        "preset": "engineering", "project": "pricing", "deterministic_stub": False,
        "allow_repair_round_2": True, "model_budget": {"calls": 2, "output_tokens": 2048}, "workers": 2,
    }
    with TemporaryDirectory(prefix="aios-daemon-f5-") as work, PausedProvider(fixture) as provider:
        folder = Path(work) / "data"
        folder.mkdir()
        server = Thread(target=provider.serve_forever, daemon=True)
        server.start()
        try:
            with _daemon(source, artifacts, folder, attempts, fixture) as (proc, port, csrf):
                _model_profile(fixture, provider, port, csrf)
                submit, initial = fixture.http_json(port, "POST", "/api/jobs", job_body, csrf)
                if submit != 200:
                    raise RuntimeError(f"aiosd did not submit the frozen pricing fixture: HTTP {submit}")
                job = initial["id"]
                if not provider.second_request.wait(timeout=25):
                    raise TimeoutError("aiosd never reached the second model request")
                first_pid = proc.pid
                killed = time.perf_counter_ns()
                proc.kill()
                proc.wait(timeout=5)
                if proc.returncode != -signal.SIGKILL:
                    raise RuntimeError("Failed to observe SIGKILL of the owned aiosd process")
            provider.release.set()
            result = {
                "schema": "aios.bench_v2.daemon_recovery.v1",
                "source_manifest_sha256": sha256((source / "FILES.sha256").read_bytes()).hexdigest(),
                "fault": "SIGKILL after loopback provider received the second completion request",
                "coordinator_pid": first_pid,
                "cgroups_after_kill": sorted(path.name for path in attempts.iterdir() if path.is_dir()),
                "paid_model_calls": 0,
            }
            try:
                with _daemon(source, artifacts, folder, attempts, fixture) as (restarted, port, csrf):
                    _model_profile(fixture, provider, port, csrf)
                    result_status, persisted = fixture.http_json(port, "GET", f"/api/jobs/{job}")
                    resume_status, _ = fixture.http_json(
                        port, "POST", "/api/jobs", {**job_body, "resume_job_id": job}, csrf
                    )
                    terminal = _await_terminal(port, job) if resume_status == 200 else {}
                    result.update(
                        restart_pid=restarted.pid, durable_job_http=result_status,
                        durable_job_status=persisted.get("status"), resume_http=resume_status,
                        terminal_status=terminal.get("status"),
                    )
            except StartupRefused as error:
                result["restart_refused"] = str(error)
            result["recovery_elapsed_ns"] = time.perf_counter_ns() - killed
            result["fixture_requests"] = provider.calls
            return result
        finally:
            provider.release.set()
            provider.shutdown()
            server.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    observed = measure(args.source.resolve(strict=True), args.artifacts.resolve(strict=True))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        output.write(json.dumps(observed, indent=2) + "\n")
    print(json.dumps(observed), flush=True)


if __name__ == "__main__":
    main()
