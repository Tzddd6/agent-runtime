"""Black-box checks for the release binary, including an interrupted checkpoint."""
import json
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.request

from runtime_support import BIN, ROOT


def read_http(url, body=None):
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def check_http():
    with subprocess.Popen([BIN, "serve", "0"], stderr=subprocess.PIPE, text=True) as server:
        try:
            address = re.search(r"http://127\.0\.0\.1:\d+", server.stderr.readline()).group()
            assert read_http(f"{address}/health") == {"status": "ok"}
            result = read_http(f"{address}/workflows/run", (ROOT / "examples/workflow.json").read_bytes())
            assert result["workflows"][0]["successful"]
            assert result["workflows"][0]["nodes"][2]["result"]["index"]["words"] == 3
        finally:
            server.terminate()
            server.wait(timeout=5)


def check_crash_resume(directory, *, replay_safe=True):
    plan = {
        "workflows": [
            {
                "id": "resume",
                "nodes": [
                    {"id": "completed", "operation": {"type": "mock", "response": "retain"}},
                    {"id": "interrupted", "depends_on": ["completed"], "replay_safe": replay_safe,
                     "operation": {"type": "sleep", "milliseconds": 1000}},
                ],
            }
        ],
    }
    input_path = directory / "input.json"
    input_path.write_text(json.dumps(plan), encoding="utf-8")
    database = directory / "state" / "workflows.sqlite3"
    command = [BIN, "run", input_path, "--state", database.parent]
    show = [BIN, "workflow-checkpoint", "show", database.parent, "resume"]
    with subprocess.Popen(command, stdout=subprocess.DEVNULL) as worker:
        try:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                if worker.poll() is not None:
                    raise AssertionError("worker exited before the interruption")
                if database.exists():
                    result = subprocess.run(show, capture_output=True, timeout=2)
                    snapshot = json.loads(result.stdout) if result.returncode == 0 else None
                    if snapshot and [node["state"] for node in snapshot["nodes"]] == ["succeeded", "running"]:
                        worker.kill()
                        break
                time.sleep(.005)
            else:
                raise AssertionError("did not observe a running node")
        finally:
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=5)

    resumed = subprocess.run([*command, "--resume"], capture_output=True, timeout=5, check=False)
    if not replay_safe:
        assert resumed.returncode != 0
        assert b"needs reconciliation" in resumed.stderr
        nodes = json.loads(subprocess.check_output(show, timeout=2))["nodes"]
        assert [node["attempts"] for node in nodes] == [1, 1]
        assert nodes[-1]["state"] == "running"
        return
    resumed.check_returncode()
    output = json.loads(resumed.stdout)
    result = output["workflows"][0]
    assert result["successful"]
    assert [node["attempts"] for node in result["nodes"]] == [1, 2]
    assert result["nodes"][0]["result"] == "retain"


if __name__ == "__main__":
    check_http()
    request = '\n{"method":"ping"}\n{"method":"unknown"}\n{"method":"ping"}\n'
    actual = subprocess.run([BIN, 'mcp'], input=request, capture_output=True, text=True, check=True, timeout=10)
    assert [json.loads(line) for line in actual.stdout.splitlines()] == [
        {"status": "ok", "server": "aios-mcp"},
        {"status": "ok", "server": "aios-mcp"},
    ]
    with tempfile.TemporaryDirectory() as temp:
        check_crash_resume(Path(temp))
    with tempfile.TemporaryDirectory() as temp:
        check_crash_resume(Path(temp), replay_safe=False)
    print("HTTP, checkpoint recovery and uncertain-operation protection passed")
