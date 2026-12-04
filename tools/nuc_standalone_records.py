"""Exercise the standalone Rust process's durable records over loopback."""

from contextlib import contextmanager
import hashlib
import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time


def request(port, path, value=None, csrf=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    headers = {"X-AgentRT-CSRF": csrf, "Content-Type": "application/json"} if csrf else {}
    try:
        connection.request("POST" if value is not None else "GET", path,
                           body=json.dumps(value).encode() if value is not None else None, headers=headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


@contextmanager
def daemon(binary, cgroup, work, marker):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    command = [str(binary), "--port", str(port), "--data-dir", str(work), "--cgroup-root", str(cgroup)]
    with (work.parent / (marker + ".log")).open("wb") as log, subprocess.Popen(
        command, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT
    ) as proc:
        try:
            deadline = time.monotonic() + 15
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    code, status = request(port, "/api/status")
                    if code == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError(f"aiosd did not start ({proc.poll()})")
            assert status["enforcement"] == "cgroup_v2"
            yield port, status["csrf"], proc.pid
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(5)


def main():
    binary, cgroup = map(Path, sys.argv[1:])
    text = "交接测试保留旧档案"
    with TemporaryDirectory(prefix="aios-native-records-") as folder:
        root = Path(folder) / "data"
        chats = root / "conversations"
        chats.mkdir(parents=True)
        # R6's flat durable format, seeded before the Rust service is started.
        (chats / "phase7-legacy.json").write_text(
            json.dumps({"id": "phase7-legacy", "title": "旧会话", "updated": 1, "turns": [{"prompt": text}]},
                       ensure_ascii=False), encoding="utf-8")
        with daemon(binary, cgroup, root, "first") as (port, csrf, first):
            code, chat = request(port, "/api/chat/conversations/phase7-legacy")
            assert code == 200 and chat["turns"][0]["prompt"] == text
            code, saved = request(port, "/api/knowledge/save", {"title": "旧档案", "body": text}, csrf)
            assert code == 200
        with daemon(binary, cgroup, root, "second") as (port, _, second):
            code, result = request(port, "/api/knowledge")
            assert code == 200 and sum(x["id"] == saved["id"] for x in result["documents"]) == 1
    print(json.dumps({"status": "pass", "pids": [first, second],
                      "enforcement": "cgroup_v2", "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}))


if __name__ == "__main__":
    main()
