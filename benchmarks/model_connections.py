"""Compare model connection counts and HTTP syscall latency with a loopback provider."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from time import perf_counter
from urllib.request import Request, urlopen

from compare import BINARY, percentile


class Provider(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    reply = b'{"choices":[{"message":{"content":"fixture"},"finish_reason":"stop"}]}'

    def log_message(self, *_args):
        pass

    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        assert self.headers.get("Authorization") is None
        assert json.loads(self.rfile.read(int(self.headers["Content-Length"])))["model"] == "fixture"
        self.server.requests += 1
        self.send_response(200)
        self.send_header("Content-Length", str(len(self.reply)))
        self.end_headers()
        self.wfile.write(self.reply)


class Server(ThreadingHTTPServer):
    def get_request(self):
        request = super().get_request()
        self.connections += 1
        return request


def trial(binary, provider, calls):
    before = provider.connections, provider.requests
    env = {key: value for key, value in os.environ.items() if key.upper() not in {
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "AIOS_MODEL_API_KEY", "DEEPSEEK_API_KEY",
    }}
    env.update(AIOS_MODEL_BASE_URL=f"http://127.0.0.1:{provider.server_port}/v1",
               AIOS_MODEL_NAME="fixture", AIOS_MODEL_ROUTING="manual",
               AIOS_GLOBAL_MODEL_CALLS=str(calls), AIOS_GLOBAL_MODEL_TOKENS=str(calls * 2048))
    body = json.dumps({"query_type": "llm", "query_data": {
        "model": "fixture", "messages": [{"role": "user", "content": "fixture"}],
    }}).encode()
    latency = []
    with TemporaryDirectory() as state, subprocess.Popen(
        [binary, "serve", "0", "--state", state], env=env, stderr=subprocess.PIPE, text=True
    ) as runtime:
        try:
            line = runtime.stderr.readline()
            address = re.search(r"http://127\.0\.0\.1:\d+", line)
            assert address, line
            request = Request(address.group() + "/query", body, {"Content-Type": "application/json"})
            for _ in range(calls):
                started = perf_counter()
                with urlopen(request, timeout=5) as response:
                    reply = json.load(response)["response"]
                latency.append((perf_counter() - started) * 1000)
                assert reply["status_code"] == 200 and reply["response_message"] == "fixture"
        finally:
            runtime.terminate()
            runtime.wait(timeout=5)
    assert provider.requests - before[1] == calls
    return {"connections": provider.connections - before[0], "latency_ms": latency}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust-baseline", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    binaries = {"rust_baseline": args.rust_baseline.resolve(), "rust": BINARY}
    trials = {key: [] for key in binaries}
    with Server(("127.0.0.1", 0), Provider) as provider:
        provider.connections = provider.requests = 0
        serving = Thread(target=provider.serve_forever)
        serving.start()
        try:
            order = tuple(binaries)
            for repeat in range(5):
                for backend in order if repeat % 2 == 0 else order[::-1]:
                    trials[backend].append(trial(binaries[backend], provider, 80))
        finally:
            provider.shutdown()
            serving.join()
    summary = {}
    for backend, runs in trials.items():
        latencies = [ms for run in runs for ms in run["latency_ms"]]
        summary[backend] = {"calls": len(latencies), "connections": sum(run["connections"] for run in runs),
                            "p50_ms": median(latencies), "p95_ms": percentile(latencies, .95)}
    args.output.write_text(json.dumps({"summary": summary, "trials": trials}, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
