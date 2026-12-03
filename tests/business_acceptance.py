"""Exercise the same console, conversation, and delivery scenarios on both runtimes."""

import base64
from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

from compare_python import rust_server
from aios.tool.engineering import verify_delivery_zip_bytes
from runtime.launch import AIOSKernelRuntime
from runtime.web import NativeConsole, create_server


ANSWER = "Loopback model fixture completed."
KEY = "fixture-round-eight-key"
NOTE = "paired business fixture content"
PROMPT = "verify attached content and resource scheduling"


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def send_body(self, data, media):
        self.send_response(200)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        assert self.path == "/v1/models"
        self.send_body(b'{"data":[{"id":"fixture-model"}]}', "application/json")

    def completion(self, stream, message, finish_reason):
        usage = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        if stream:
            if "tool_calls" in message:
                message["tool_calls"][0]["index"] = 0
            frames = [{"choices": [{"delta": message, "finish_reason": None}]},
                      {"choices": [{"delta": {}, "finish_reason": finish_reason}]},
                      {"choices": [], "usage": usage}]
            body = "".join(f"data: {json.dumps(frame)}\n\n" for frame in frames) + "data: [DONE]\n\n"
            self.send_body(body.encode(), "text/event-stream")
        else:
            body = {"choices": [{"message": message, "finish_reason": finish_reason}], "usage": usage}
            self.send_body(json.dumps(body).encode(), "application/json")

    def do_POST(self):
        assert self.path == "/v1/chat/completions"
        assert self.headers.get("Authorization") == f"Bearer {KEY}"
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        last = request["messages"][-1]
        if request.get("tools") and last["role"] != "tool":
            assert any(tool["function"]["name"] == "file_write" for tool in request["tools"])
            calls = [{"id": "fixture-write", "type": "function", "function": {
                "name": "file_write", "arguments": json.dumps({"path": "paired/auto.txt", "content": NOTE}),
            }}]
            self.completion(request.get("stream"), {"tool_calls": calls}, "tool_calls")
        else:
            if last["role"] == "tool":
                assert json.loads(last["content"])["ok"] is True
            self.completion(request.get("stream"), {"content": ANSWER}, "stop")


@contextmanager
def running(server):
    worker = Thread(target=server.serve_forever)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        worker.join()


@contextmanager
def python_server(state):
    with AIOSKernelRuntime(storage_root=str(state / "storage")) as kernel:
        console = NativeConsole(kernel, state / "jobs")
        try:
            with create_server(console, 0) as server, running(server) as address:
                yield address
        finally:
            console.close()


class BrowserApi:
    def __init__(self, address):
        self.address = address
        self.csrf = self.json("/api/status")["csrf"]

    def request(self, route, value=None, *, expected=200, headers=None):
        request_headers = {"Content-Type": "application/json"}
        if value is not None:
            request_headers.update({"Origin": self.address, "X-AgentRT-CSRF": self.csrf})
        request_headers.update(headers or {})
        data = json.dumps(value).encode() if value is not None else None
        try:
            response = urlopen(Request(self.address + route, data, request_headers), timeout=30)
        except HTTPError as failure:
            response = failure
        with response:
            body = response.read()
            assert response.code == expected, (route, response.code, body[:500])
            return body, response.headers

    def json(self, route, value=None, **options):
        return json.loads(self.request(route, value, **options)[0])

    def storage(self, operation, path, **params):
        reply = self.json("/query", {"agent_name": "acceptance", "query_type": "storage",
            "query_data": {"operation_type": operation, "params": dict(params, path=path)}})["response"]
        assert reply["status_code"] == 200, reply
        return reply["response_message"]

    def job(self, preset, **params):
        return self.json("/api/jobs", dict(params, preset=preset), expected=202)["id"]

    def finished(self, identity, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            job = self.json(f"/api/jobs/{identity}")
            if job["status"] not in ("queued", "running"):
                return job
            time.sleep(.05)
        raise AssertionError(f"Job {identity} remained running after {timeout} seconds")


def check_web_boundaries(client):
    for path in ("/", "/console"):
        body, headers = client.request(path)
        assert headers.get_content_type() == "text/html" and b"</html>" in body
    body, headers = client.request("/static/guizang.css")
    assert body and headers.get_content_type() == "text/css"
    assert client.request("/favicon.ico", expected=204)[0] == b""
    for override in ({"Origin": "https://example.org"}, {"X-AgentRT-CSRF": ""}, {"Host": "example.org"}):
        client.json("/api/jobs", {"preset": "document"}, expected=403, headers=override)
    client.json("/api/chat/conversations/missing", expected=404)
    client.json("/api/jobs/missing/download", expected=404)


def check_console_scenarios(client):
    outcomes = {}
    presets = ("document", "dynamic", "kernel", "resources", "agents", "ipc", "litecua")
    for preset in presets:
        identity = client.job(preset, prompt=NOTE, workers=4)
        job = client.finished(identity)
        expected = "completed_with_failures" if preset == "dynamic" else "succeeded"
        assert job["status"] == expected, (preset, job["status"])
        states = {name: "blocked" if value == "isolated_skipped" else value for name, value in job["states"].items()}
        assert job["graph"] and set(job["context_refs"]) == {name for name, state in states.items() if state == "succeeded"}, preset
        assert client.json("/core/status")["processes"]["active"] == 0, preset
        results = job["results"]
        if preset in ("document", "dynamic"):
            outputs = {name: results[name] for name, state in states.items() if state == "succeeded"}
        elif preset == "kernel":
            outputs = {"calculation": results["calculate"],
                       "stored": client.storage("read", f"verification/{identity}.txt")}
        elif preset == "agents":
            outputs = {key: results["lifecycle"][key] for key in ("state", "active_tasks")}
        elif preset == "ipc":
            outputs = {key: results["exchange"][key] for key in ("received", "acknowledged")}
        elif preset == "litecua":
            tree = client.json("/api/aios/litecua", {"action": "observe"})["state"]["a11y_tree"]
            outputs = next(node["value"] for node in tree if node["element_id"] == "input_search_bar")
            assert outputs == ""
        else:
            assert len(results) == 4 and all(value["cpu_seconds"] > 0 for value in results.values()), preset
            outputs = sorted(results)
        outcomes[preset] = {"states": states, "outputs": outputs}
    for preset in ("scheduling", "workflow_scheduling"):
        job = client.finished(client.job(preset), timeout=90)
        assert job["status"] == "succeeded" and job[preset]["verified"], preset
    for preset, tasks in (("llm", {"answer"}), ("team", {"analysis", "testing", "answer"})):
        job = client.finished(client.job(preset, prompt=PROMPT))
        assert job["status"] == "succeeded", (preset, job["status"])
        assert job["states"] == dict.fromkeys(tasks, "succeeded"), (preset, job["states"])
    return outcomes


def check_chat(client, provider):
    profile = {"id": "fixture", "label": "Acceptance provider", "provider": "ollama",
               "model": "fixture-model", "base_url": provider + "/v1", "key": KEY}
    client.json("/api/model-profiles/save-and-select", profile)
    assert KEY not in client.request("/api/model-profiles")[0].decode()
    model_check = client.json("/api/model-profiles/test", {})
    assert model_check["code"] == "available", model_check
    document = {"id": "paired-source", "title": "Resource scheduling", "body": "Resource scheduling must handle queue pressure."}
    saved = client.json("/api/knowledge/save", document)
    sources = client.json("/api/knowledge/search?q=" + quote("resource scheduling"))["sources"]
    assert sources and sources[0]["document_id"] == document["id"]
    attachment = client.json("/api/attachments", {"conversation_id": "paired_chat", "name": "notes.txt",
        "data": base64.b64encode(NOTE.encode()).decode()}, expected=201)["id"]
    common = {"conversation_id": "paired_chat", "prompt": PROMPT}
    turn = dict(common, request_id="paired_llm", mode="llm", attachments=[attachment])
    client.json("/api/chat/turns", {**turn, "conversation_id": "other_chat"}, expected=400)
    raw, headers = client.request("/api/chat/turns", {**turn, "stream": True})
    assert headers.get_content_type() == "text/event-stream"
    frames = [block for block in raw.decode().split("\n\n") if block.startswith("event:")]
    assert any(block.startswith("event: delta") for block in frames), raw[:300]
    label, _, data = frames[-1].partition("\n")
    assert label.strip() == "event: complete"
    result = json.loads(data.removeprefix("data: "))
    assert result["status"] == "succeeded" and result["answer"] == ANSWER, result
    assert {source["document_id"] for source in result["citations"]} == {document["id"]}
    assert client.json("/api/chat/turns", turn)["answer"] == ANSWER
    client.json("/api/chat/turns", {**turn, "prompt": "different intent"}, expected=400)
    result = client.json("/api/chat/turns", dict(common, request_id="paired_auto", mode="auto"))
    assert result["status"] == "succeeded" and result["answer"] == ANSWER, result
    assert client.storage("read", "paired/auto.txt") == NOTE
    result = client.json("/api/chat/turns", dict(common, request_id="paired_team", mode="team"))
    assert result["status"] == "succeeded" and result["answer"] == ANSWER, result
    job = client.json(f"/api/jobs/{result['job_id']}")
    assert all(job["states"][task] == "succeeded" for task in ("analysis", "testing", "answer"))
    result = client.json("/api/chat/turns", dict(common, request_id="paired_lsfs", mode="lsfs", prompt="read paired/auto.txt"))
    assert result["status"] == "succeeded" and NOTE in result["answer"]
    client.json("/api/memory/save", {"content": "shared acceptance note"})
    ecosystem = client.json("/api/aios/ecosystem")
    # Compare the shared Python contract while allowing the native group verifier.
    ecosystem["capabilities"]["plugins"] = [
        plugin for plugin in ecosystem["capabilities"]["plugins"] if plugin["id"] != "project.verify_group"
    ]
    assert len(ecosystem["capabilities"]["plugins"]) == 25
    assert len(ecosystem["agent_hub_apps"]) == 4
    assert any(note["content"] == "shared acceptance note" for note in ecosystem["amem_notes"])
    return saved["sha256"], ecosystem["capabilities"]


def archive(client, job):
    info = job["engineering"]
    data, headers = client.request(f"/api/jobs/{job['id']}/download")
    assert headers.get_content_type() == "application/zip"
    assert sha256(data).hexdigest() == info["artifact"]["zip_sha256"]
    verified = verify_delivery_zip_bytes(data, info["source_sha256"], multi_file=info.get("multi_file", False))
    return data, verified


def check_engineering(client):
    checked = {}
    saved_job = saved_archive = None
    for project in ("pricing", "intervals", "text_normalization", "order_service", "json_pointer"):
        identity = client.job("engineering", project=project, deterministic_stub=True)
        job = client.finished(identity)
        assert job["status"] == "succeeded" and job["engineering"]["accepted"], (project, job["status"])
        saved_archive, _ = archive(client, job)
        saved_job = identity
        eng = job["engineering"]
        checked[project] = (eng["source_sha256"], eng["public"]["passed"], eng["heldout"]["passed"])
    client.json(f"/api/jobs/{saved_job}/retention", {"pinned": True})
    pending = client.job("engineering", project="pricing", deterministic_stub=True, interrupt_verification=True)
    assert client.finished(pending)["recovery_available"]
    return checked, saved_job, saved_archive, pending


def exercise(server, state, provider):
    with server(state) as address:
        client = BrowserApi(address)
        check_web_boundaries(client)
        knowledge_sha, capabilities = check_chat(client, provider)
        print(f"{server.__name__}: chats passed", flush=True)
        projects, saved_job, saved_archive, pending = check_engineering(client)
        print(f"{server.__name__}: engineering projects passed", flush=True)
        scenarios = check_console_scenarios(client)
        print(f"{server.__name__}: console scenarios passed", flush=True)
    with server(state) as address:
        client = BrowserApi(address)
        assert client.storage("read", "paired/auto.txt") == NOTE
        assert client.json("/api/knowledge")["documents"][0]["sha256"] == knowledge_sha
        chat = client.json("/api/chat/conversations/paired_chat")
        assert [turn["request_id"] for turn in chat["turns"]] == ["paired_llm", "paired_auto", "paired_team", "paired_lsfs"]
        job = client.json("/api/jobs/" + saved_job)
        assert job["pinned"] and archive(client, job)[0] == saved_archive
        client.json(f"/api/jobs/{pending}/resume", {}, expected=202)
        job = client.finished(pending)
        assert job["status"] == "succeeded"
        _, verified = archive(client, job)
        assert verified["execution_evidence"]["model_calls_during_resume"] == 0
        assert verified["execution_evidence"]["resumed"] is True
    return scenarios, projects, capabilities


def main():
    with TemporaryDirectory() as directory, ThreadingHTTPServer(("127.0.0.1", 0), Provider) as fixture:
        state = Path(directory)
        with running(fixture) as provider:
            python = exercise(python_server, state / "python", provider)
            rust = exercise(rust_server, state / "rust", provider)
        assert rust == python, {"python": python, "rust": rust}
    print("Paired business acceptance passed: Web boundaries, all 12 console presets, 5 chat modes, five engineering projects, restart and resume.")


if __name__ == "__main__":
    main()
