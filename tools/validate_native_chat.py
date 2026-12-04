#!/usr/bin/env python3
"""Verify standalone aiosd chat over loopback using the offline Rust broker."""

import argparse
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import socket
import subprocess
from tempfile import TemporaryDirectory
import time


RUNNING = {"running", "cancelling"}
FAST_PROMPT = "离线验收 alpha beta gamma delta epsilon"
SLOW_PROMPT = "取消与恢复 " + "step " * 60 + "end"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class ChatApi:
    def __init__(self, port):
        self.port = port
        self.csrf = None
        status = self.get("/api/chat/status")
        require(status.get("native_chat") is True, "independent native chat unavailable")
        require(status.get("model") == "mock-aios-core", "offline model was not selected")
        require(status.get("cancel") is True, "cancellation not advertised")
        require({"auto", "llm"}.issubset(status.get("modes", [])), "chat modes unavailable")
        self.csrf = status.get("csrf")
        require(bool(self.csrf), "missing CSRF token")

    @contextmanager
    def request(self, path, payload=None, abort=False):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        response = None
        try:
            headers = {"Origin": f"http://127.0.0.1:{self.port}"}
            if payload is not None:
                headers["Content-Type"] = "application/json"
                if self.csrf:
                    headers["X-AgentRT-CSRF"] = self.csrf
            body = json.dumps(payload, ensure_ascii=False).encode() if payload is not None else None
            connection.request("POST" if payload is not None else "GET", path, body, headers)
            response = connection.getresponse()
            yield response
        finally:
            if abort and connection.sock is not None:
                try:
                    connection.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            if response is not None:
                response.close()
            connection.close()

    def get(self, path):
        with self.request(path) as response:
            require(response.status == 200, f"GET {path} returned {response.status}")
            return json.load(response)

    def post(self, path, payload, expected=(200,)):
        with self.request(path, payload) as response:
            require(response.status in expected, f"POST {path} returned {response.status}")
            return json.load(response)

    def turns(self, conversation):
        return self.get("/api/chat/conversations/" + conversation)["turns"]


@contextmanager
def daemon(binary, data_dir, work, name, timeout_ms=9000):
    # Carry only platform variables required to launch the supplied binaries.
    allow = {"PATH", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP", "TMPDIR"}
    env = {k: v for k, v in os.environ.items() if k.upper() in allow}
    env.update(AIOS_OFFLINE_CHAT="1", AIOS_CHAT_TIMEOUT_MS=str(timeout_ms),
               AIOS_MOCK_CHAT_DELAY_MS="80")
    command = [str(binary), "--port", "0", "--data-dir", str(data_dir)]
    log_path = work / f"{name}.log"
    with log_path.open("wb") as log, subprocess.Popen(
        command, cwd=work, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
    ) as proc:
        try:
            deadline = time.monotonic() + 20
            while proc.poll() is None and time.monotonic() < deadline:
                match = re.search(rb"http://127\.0\.0\.1:(\d+)/console/", log_path.read_bytes())
                if match:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError(f"aiosd did not announce a loopback port ({proc.poll()})")
            yield ChatApi(int(match.group(1))), proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def payload(conversation, request, prompt, stream=True):
    return {"conversation_id": conversation, "request_id": request, "prompt": prompt,
            "mode": "auto", "use_memory": False, "use_knowledge": False,
            "attachments": [], "stream": stream}


def frames(response):
    require(response.status == 200, f"stream returned {response.status}")
    require(response.getheader("Content-Type", "").startswith("text/event-stream"),
            "stream response is not SSE")
    kind, data = None, []
    for raw in iter(response.readline, b""):
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line:
            if data:
                yield kind, json.loads("\n".join(data))
            kind, data = None, []
        elif line.startswith("event:"):
            kind = line[6:].lstrip(" ")
        elif line.startswith("data:"):
            data.append(line[5:].lstrip(" "))


def finish(events, status):
    all_events = list(events)
    terminal = [(kind, body) for kind, body in all_events if kind in {"complete", "failed"}]
    require(len(terminal) == 1, "stream should end with exactly one terminal event")
    kind, result = terminal[0]
    require(kind == "complete", "stream ended without a persisted terminal record")
    require(result["status"] == status, f"expected {status}, received {result['status']}")
    require(all_events[-1] == terminal[0], "unexpected event after terminal event")
    deltas = [body["text"] for event, body in all_events if event == "delta"]
    return result, deltas


def first_delta(events):
    for kind, body in events:
        if kind == "delta":
            require(bool(body["text"]), "empty initial delta")
            return
        require(kind not in {"complete", "failed"}, "conversation finished before any delta")
    raise AssertionError("stream disconnected before any delta")


def wait_for_turn(api, conversation, request):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        turn = next(t for t in api.turns(conversation) if t["request_id"] == request)
        if turn["status"] not in RUNNING:
            return turn
        time.sleep(0.05)
    raise AssertionError(f"{request} was left running after disconnect")


def test_chat(binary, work):
    data_dir = work / "durable"
    chat = "conv_durable"
    first = payload(chat, "req_first", FAST_PROMPT)
    cancelled = payload(chat, "req_cancel", SLOW_PROMPT)
    disconnected = payload(chat, "req_disconnect", SLOW_PROMPT)
    crash = payload(chat, "req_crash", SLOW_PROMPT)

    with daemon(binary, data_dir, work, "initial") as (api, proc):
        with api.request("/") as response:
            require(response.status == 200, "browser chat page is unavailable")
            page = response.read()
            require(b"chatForm" in page and b"/static/native-chat.js" in page,
                    "native browser chat form is unavailable")
        with api.request("/api/chat/turns", first) as response:
            completed, deltas = finish(frames(response), "succeeded")
        answer = completed["answer"]
        require(len(deltas) >= 2, "expected multiple distinct SSE text updates")
        require(all(new.startswith(old) and new != old for old, new in zip(deltas, deltas[1:])),
                "SSE text must grow cumulatively")
        require(answer.startswith(deltas[-1]) and FAST_PROMPT in answer, "streamed answer mismatch")
        require(api.turns(chat) == [completed], "completed turn not persisted")

        with api.request("/api/chat/turns", first) as response:
            replayed, deltas_on_replay = finish(frames(response), "succeeded")
        require(replayed == completed and not deltas_on_replay and api.turns(chat) == [completed],
                "exact request replay repeated model generation or wrote a duplicate")
        api.post("/api/chat/turns", dict(first, prompt="changed", stream=False), expected=(400, 409))
        require(api.turns(chat) == [completed], "conflicting replay changed history")

        with api.request("/api/chat/turns", cancelled) as response:
            events = frames(response)
            first_delta(events)
            api.post("/api/chat/turns", dict(cancelled, stream=False), expected=(409,))
            cancel_ids = {k: cancelled[k] for k in ("conversation_id", "request_id")}
            csrf = api.csrf
            api.csrf = None
            try:
                api.post("/api/chat/cancel", cancel_ids, expected=(403,))
            finally:
                api.csrf = csrf
            api.post("/api/chat/cancel", cancel_ids)
            cancelled_result, _ = finish(events, "cancelled")
        require(api.turns(chat)[-1] == cancelled_result, "cancelled turn not persisted")

        with api.request("/api/chat/turns", disconnected, abort=True) as response:
            first_delta(frames(response))
        disconnected_result = wait_for_turn(api, chat, disconnected["request_id"])
        require(disconnected_result["status"] in {"interrupted", "cancelled"},
                "dropping the stream did not cancel model generation")

        with api.request("/api/chat/turns", crash, abort=True) as response:
            first_delta(frames(response))
            require(api.turns(chat)[-1]["status"] == "running", "expected a durable running intent")
            proc.kill()
            proc.wait(timeout=5)

    with daemon(binary, data_dir, work, "restarted", timeout_ms=800) as (api, _):
        turns = api.turns(chat)
        require(len(turns) == 4 and turns[0] == completed and turns[1] == cancelled_result,
                "completed and cancelled turns did not survive restart")
        require(turns[2] == disconnected_result, "disconnect state changed after restart")
        require(turns[3]["request_id"] == crash["request_id"] and turns[3]["status"] == "interrupted",
                "restart did not mark the abandoned intent interrupted")
        with api.request("/api/chat/turns", crash) as response:
            abandoned, replayed_deltas = finish(frames(response), "interrupted")
        require(abandoned == turns[3] and not replayed_deltas, "abandoned request was replayed")
        listing = api.get("/api/chat/conversations")["conversations"]
        require(any(row["id"] == chat and row["turns"] == 4 for row in listing),
                "conversation is absent from the history list")

        timeout = payload(chat, "req_timeout", SLOW_PROMPT)
        with api.request("/api/chat/turns", timeout) as response:
            timed_out, _ = finish(frames(response), "timed_out")
        require(api.turns(chat)[-1] == timed_out, "model timeout was not persisted")
        recovery = dict(payload(chat, "req_recovery", "恢复"), mode="llm")
        with api.request("/api/chat/turns", recovery) as response:
            recovered, _ = finish(frames(response), "succeeded")
        turns = api.turns(chat)
        require(len(turns) == 6 and turns[-2:] == [timed_out, recovered],
                "timeout left the conversation unavailable")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="path to aiosd beside the Rust model-service binary")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    name = "aios-model-service.exe" if os.name == "nt" else "aios-model-service"
    require(binary.with_name(name).is_file(), f"{name} must be beside aiosd")
    with TemporaryDirectory(prefix="aios-native-chat-") as folder:
        test_chat(binary, Path(folder))
    print(json.dumps({
        "status": "pass",
        "scope": "standalone aiosd with the offline Rust model service",
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "checks": ["chat page", "multi-frame SSE", "completed request replay", "explicit cancel",
                   "SSE disconnect", "hard restart", "interrupted replay", "timeout", "recovery"],
    }))


if __name__ == "__main__":
    main()
