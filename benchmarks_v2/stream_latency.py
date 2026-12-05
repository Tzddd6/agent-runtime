"""Measure model-service streaming against a deterministic loopback provider."""

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
import json
import statistics
import time

from frameworks import batch, preload
from isolation import process_cgroup, tree_pss


ANSWER = "verified completion"
MODEL = "bench-stream-v1"
PREFIX = "Task evidence and executor instructions. " * 150


class Fixture(ThreadingHTTPServer):
    request_queue_size = 256

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.lock = Lock()
        self.prefixes = set()
        self.requests = 0
        self.hits = 0
        self.max_active = 0
        self.active = 0


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return
        server = self.server
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        prefix = request["messages"][0]["content"]
        with server.lock:
            hit = prefix in server.prefixes
            server.prefixes.add(prefix)
            server.requests += 1
            server.hits += hit
            server.active += 1
            server.max_active = max(server.active, server.max_active)
        try:
            time.sleep(0.004 if hit else 0.025)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            for fragment in ("verified", " completion"):
                frame = {"choices": [{"index": 0, "delta": {"content": fragment}, "finish_reason": None}]}
                self.wfile.write(b"data: " + json.dumps(frame).encode() + b"\n\n")
                self.wfile.flush()
                time.sleep(0.003)
            self.wfile.write(b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n')
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        finally:
            with server.lock:
                server.active -= 1


def _fixture_messages(name):
    tenant = int(name.rsplit("-", 1)[-1]) % 8
    return [{"role": "system", "content": PREFIX + f"Tenant {tenant}."}, {"role": "user", "content": name}]


def _native_call(client, name, released):
    messages = _fixture_messages(name)
    token_event = []

    def on_delta(delta):
        if delta and not token_event:
            token_event.append(time.perf_counter_ns())

    request = {"model": MODEL, "messages": messages, "stream": True, "temperature": 0.0, "max_new_tokens": 8}
    reply = json.loads(client.request("complete", json.dumps(request), on_delta, 20))
    if reply.get("status_code") != 200 or reply.get("response_message") != ANSWER or not token_event:
        raise RuntimeError("Model service did not return the expected streamed completion")
    return {"ttft_ns": token_event[0] - released, "completion_ns": time.perf_counter_ns() - released}


def _http_call(client, endpoint, name, released):
    request = {"model": MODEL, "messages": _fixture_messages(name), "stream": True,
               "temperature": 0.0, "max_tokens": 8}
    answer = []
    first_token = None
    with client.stream("POST", endpoint, json=request) as response:
        response.raise_for_status()
        for line in response.iter_lines():
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            for choice in json.loads(line[6:]).get("choices", ()):
                if text := choice.get("delta", {}).get("content"):
                    if first_token is None:
                        first_token = time.perf_counter_ns()
                    answer.append(text)
    if "".join(answer) != ANSWER or first_token is None:
        raise RuntimeError("Comparator did not return the expected streamed completion")
    return {"ttft_ns": first_token - released, "completion_ns": time.perf_counter_ns() - released}


def measure(runtime, requested_parallel, binary):
    preload(runtime)
    names = [f"query-{index:03}" for index in range(requested_parallel)]
    with Fixture() as fixture:
        listening = Thread(target=fixture.serve_forever, daemon=True)
        listening.start()
        endpoint = f"http://127.0.0.1:{fixture.server_port}/v1"
        try:
            if runtime == "aios":
                from _aios_native import ModelServiceClient

                client = ModelServiceClient(binary)
                try:
                    client.save_profile({
                        "id": "fixture", "provider": "vllm", "label": "Offline benchmark provider",
                        "base_url": endpoint, "model": MODEL, "key": "synthetic-loopback-key",
                    })
                    client.request("select", '{"id":"fixture"}')
                    with ThreadPoolExecutor(max_workers=requested_parallel) as pool:
                        released = time.perf_counter_ns()
                        samples = list(pool.map(lambda name: _native_call(client, name, released), names))
                        pss = tree_pss([process_cgroup("self")])
                finally:
                    client.close()
            else:
                import httpx

                limits = httpx.Limits(max_connections=requested_parallel, max_keepalive_connections=requested_parallel)
                with httpx.Client(limits=limits, timeout=20.0, trust_env=False) as client:
                    released = time.perf_counter_ns()
                    samples = list(batch(runtime, names, lambda name: _http_call(
                        client, endpoint + "/chat/completions", name, released
                    ), max_parallel=requested_parallel).values())
                    pss = tree_pss([process_cgroup("self")])
        finally:
            fixture.shutdown()
            listening.join()
        if fixture.requests != requested_parallel or len(samples) != requested_parallel:
            raise RuntimeError("Loopback provider and caller counts differ")
        ttft = [sample["ttft_ns"] for sample in samples]
        return {
            "latency_ns": statistics.median(ttft),
            "samples": samples,
            "fixture_requests": fixture.requests,
            "fixture_prefix_hits": fixture.hits,
            "fixture_max_active": fixture.max_active,
            "provider": "deterministic loopback SSE fixture; no remote API or model token evidence",
            **pss,
        }
