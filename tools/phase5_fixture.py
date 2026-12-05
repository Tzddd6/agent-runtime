"""Process-local, IPv4 loopback Chat Completions fixture for Phase 5 acceptance."""
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Event, Lock, Thread
from urllib.parse import urlsplit
from uuid import uuid4

from aios.tool.engineering import manifest


def console_request(base_url, path, value=None, csrf=None, timeout=10):
    """Return status and bytes without proxying or following redirects."""
    url = urlsplit(base_url)
    if (
        url.scheme != "http" or url.hostname != "127.0.0.1" or not url.port
        or url.username or url.password or url.path not in ("", "/")
        or url.query or url.fragment or not path.startswith("/")
    ):
        raise ValueError("expected an IPv4 loopback console URL")
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=timeout)
    headers = {"Accept": "application/json"}
    if value is not None:
        headers["Content-Type"] = "application/json"
    if csrf is not None:
        headers["X-AgentRT-CSRF"] = csrf
    try:
        connection.request(
            "GET" if value is None else "POST",
            path,
            body=None if value is None else json.dumps(value).encode("utf-8"),
            headers=headers,
        )
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


class ModelFixture:
    def __init__(self):
        self.marker = "phase5-acceptance-" + uuid4().hex
        self.entered = Event()
        self.release = Event()
        self.release.set()
        self._lock = Lock()
        self._calls = 0
        self._rejected = 0
        self._patch = json.dumps(
            {"files": manifest("order_service")["reference_fix_files"]},
            ensure_ascii=False,
        )

    @property
    def calls(self):
        with self._lock:
            return self._calls

    @property
    def rejected(self):
        with self._lock:
            return self._rejected

    def profile(self, identity="phase5", label="Phase 5 fixture", model="phase5-fixture"):
        return {
            "id": identity, "label": label, "provider": "vllm", "model": model,
            "key": self.marker, "base_url": self.base_url,
        }

    def __enter__(self):
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                try:
                    if self.path != "/v1/chat/completions":
                        raise ValueError("unexpected fixture path")
                    expected = "Bearer " + fixture.marker
                    if not hmac.compare_digest(self.headers.get("Authorization", ""), expected):
                        raise ValueError("unexpected fixture authorization")
                    size = int(self.headers.get("Content-Length", "0"))
                    if not 0 < size <= 1024 * 1024:
                        raise ValueError("unexpected fixture body size")
                    value = json.loads(self.rfile.read(size))
                    messages = value["messages"]
                    if not isinstance(messages, list):
                        raise ValueError("unexpected fixture request format")
                    model = value["model"]
                    stream = value.get("stream", False)
                    system = next(
                        (message.get("content", "") for message in messages if message.get("role") == "system"),
                        "",
                    )
                    engineering = (
                        "patcher_agent" in system or "多文件工程修复代理" in system
                        or system.startswith("修复受控 Python 订单服务。")
                    )
                    if not isinstance(stream, bool) or (not stream and not engineering):
                        raise ValueError("unexpected fixture request format")
                    if engineering:
                        prompt = json.dumps(messages, ensure_ascii=False)
                        if any(marker in prompt for marker in (
                            "reference_fix", "test_hidden", "TestOrderServiceHidden",
                            "test_shipped_full_return_excludes_shipping_and_caps_remaining", "heldout",
                        )):
                            raise ValueError("engineering prompt contains restricted material")
                        answer = fixture._patch
                    else:
                        answer = r"Phase 5 回环夹具。验证公式：\(x^2 + y^2\)。"
                except (KeyError, TypeError, ValueError, AttributeError):
                    with fixture._lock:
                        fixture._rejected += 1
                    self.send_error(400, "Fixture request rejected")
                    return

                with fixture._lock:
                    fixture._calls += 1
                fixture.entered.set()
                if not fixture.release.wait(timeout=15):
                    self.send_error(504, "Fixture gate timed out")
                    return
                usage = {"prompt_tokens": 100, "completion_tokens": 100, "total_tokens": 200}
                if not stream:
                    raw = json.dumps({
                        "model": model,
                        "choices": [{
                            "index": 0, "message": {"role": "assistant", "content": answer},
                            "finish_reason": "stop",
                        }],
                        "usage": usage,
                    }, ensure_ascii=False).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    try:
                        self.wfile.write(raw)
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()

                def emit(chunk):
                    raw = json.dumps(chunk, ensure_ascii=False).encode("utf-8")
                    self.wfile.write(b"data: " + raw + b"\r\n\r\n")
                    self.wfile.flush()

                try:
                    width = max(1, (len(answer) + 5) // 6)
                    for offset in range(0, len(answer), width):
                        emit({
                            "model": model,
                            "choices": [{"index": 0, "delta": {"content": answer[offset:offset + width]},
                                         "finish_reason": None}],
                        })
                    emit({
                        "model": model, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                        "usage": usage,
                    })
                    self.wfile.write(b"data: [DONE]\r\n\r\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_port}/v1"
        self._thread = Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_):
        self.release.set()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def configure_fixture(base_url, fixture, identity="phase5"):
    status, body = console_request(base_url, "/api/chat/status")
    if status != 200:
        raise RuntimeError(f"Chat status returned HTTP {status}")
    csrf = json.loads(body)["csrf"]
    for operation, payload in (("save", fixture.profile(identity)), ("select", {"id": identity})):
        status, _ = console_request(base_url, "/api/model-profiles/" + operation, payload, csrf)
        if status != 200:
            raise RuntimeError(f"Fixture profile {operation} returned HTTP {status}")
    return csrf
