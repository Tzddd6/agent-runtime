"""Exercise live agent admission while a workflow is executing over HTTP."""
import concurrent.futures
import json
import os
import re
import signal
import subprocess
import tempfile
import time
import urllib.error
from pathlib import Path
from smoke import BIN, read_http


def post(url, obj=None):
    return read_http(url, json.dumps(obj or {}).encode())


def wait_for(url, predicate, agent="worker"):
    end = time.monotonic() + 5
    while time.monotonic() < end:
        status = read_http(url)["agents"].get(agent)
        if status and predicate(status):
            return status
        time.sleep(.01)
    raise AssertionError("agent state did not change")


def check_resident_termination(address, listing, pool):
    def ipc(agent, operation, **payload):
        return post(f"{address}/core/ipc/{agent}/{operation}", payload)

    resident = "resident"
    sender, doomed, reader = [ipc(agent, "issue-token")["token"]
                              for agent in ("sender", resident, "reader")]
    private = ipc(resident, "put-context", token=doomed, value="private")['ctx_id']
    shared = ipc(resident, "put-context", token=doomed, value="shared")['ctx_id']
    ipc("sender", "send", token=sender,
        message={"request_id": "pending", "recipient": resident, "payload": {}})
    outgoing = ipc(resident, "send", token=doomed, message={
        "request_id": "outgoing", "recipient": "reader", "payload": {}, "context_refs": [shared],
    })
    workers = address + "/core/workers"
    worker = workers + "/" + resident
    pid = read_http(worker + "/health")["pid"]
    os.kill(pid, signal.SIGSTOP)
    pending = pool.submit(post, worker + "/execute", {
        "operation": "text.stats", "params": {"text": "blocked"}, "timeout_ms": 10_000,
    })
    wait_for(listing, lambda status: status["active_tasks"] > 0, resident)
    assert not pending.done()
    terminations = [pool.submit(post, f"{listing}/{resident}/terminate") for _ in range(2)]
    results = [termination.result(timeout=2) for termination in terminations]
    assert all(result["state"] == "terminated" for result in results), results
    for count in ("resident_worker_reclaimed", "discarded_messages", "reclaimed_contexts"):
        assert sum(result["cleanup"][count] for result in results) == 1, results
    assert not Path(f"/proc/{pid}").exists()
    try:
        pending.result(timeout=2)
        raise AssertionError("resident request survived termination")
    except urllib.error.HTTPError as exc:
        assert exc.code == 502 and "terminated" in json.load(exc)["error"]
    wait_for(listing, lambda status: status["active_tasks"] == 0, resident)
    assert resident not in read_http(workers)["workers"]
    assert resident not in read_http(address + "/core/status")["ipc_mailboxes"]["inboxes"]
    assert post(f"{listing}/{resident}/terminate")["cleanup"] == {
        "resident_worker_reclaimed": False, "discarded_messages": 0, "reclaimed_contexts": 0,
    }
    for request, expected in (
        (lambda: read_http(worker + "/health"), 409),
        (lambda: ipc(resident, "receive", token=doomed), 409),
        (lambda: ipc(resident, "issue-token"), 409),
        (lambda: ipc("reader", "read-context", token=reader, ctx_id=private), 400),
        (lambda: ipc("sender", "send", token=sender, message={
            "request_id": "pending", "recipient": "reader", "payload": {},
        }), 400),
    ):
        try:
            request()
            raise AssertionError(f"expected HTTP {expected}")
        except urllib.error.HTTPError as exc:
            assert exc.code == expected, exc
    assert ipc("reader", "receive", token=reader)["messages"][0]["id"] == outgoing["id"]
    assert json.loads(ipc("reader", "read-context", token=reader, ctx_id=shared)["slice"]) == "shared"


def main():
    with tempfile.TemporaryDirectory() as directory, subprocess.Popen(
        [BIN, "serve", "0", "--state", directory], stderr=subprocess.PIPE, text=True
    ) as server, concurrent.futures.ThreadPoolExecutor() as pool:
        try:
            address = re.search(r"http://127\.0\.0\.1:\d+", server.stderr.readline()).group()
            listing = address + "/api/aios/agents"
            endpoint = listing + "/worker/"
            plan = {"workflows": [{"id": "lifecycle", "nodes": [
                {"id": "first", "agent": "worker", "operation": {"type": "sleep", "milliseconds": 500}},
                {"id": "second", "agent": "worker", "depends_on": ["first"], "operation": {"type": "sleep", "milliseconds": 500}},
                {"id": "third", "agent": "worker", "depends_on": ["second"], "operation": {"type": "mock", "response": "unreachable"}},
                {"id": "downstream", "agent": "other", "depends_on": ["third"], "operation": {"type": "mock", "response": "unreachable"}},
            ]}]}
            future = pool.submit(post, address + "/workflows/run", plan)
            wait_for(listing, lambda s: s["state"] == "running")
            assert post(endpoint + "pause")["state"] == "paused"
            wait_for(listing, lambda s: s["state"] == "paused" and s["active_tasks"] == 0)
            assert not future.done()
            assert post(endpoint + "resume")["state"] == "ready"
            wait_for(listing, lambda s: s["state"] == "running")
            assert post(endpoint + "terminate")["state"] == "terminated"
            try:
                post(endpoint + "resume")
                raise AssertionError("terminated agent resumed")
            except urllib.error.HTTPError as exc:
                assert exc.code == 409
            report = future.result(timeout=5)["workflows"][0]
            second = "failed" if os.environ.get("AIOS_CGROUP_ROOT") else "succeeded"
            assert [node["state"] for node in report["nodes"]] == ["succeeded", second, "failed", "blocked"]
            assert [node["attempts"] for node in report["nodes"]] == [1, 1, 0, 0]
            assert read_http(listing)["agents"]["worker"] == {"state": "terminated", "active_tasks": 0}
            query = {"agent_name": "direct-agent", "query_type": "llm", "query_data": {"model": "mock-aios-core", "messages": []}}
            assert post(address + "/query", query)["response"]["error"] is None
            assert post(listing + "/direct-agent/pause")["state"] == "paused"
            assert post(address + "/query", query)["response"]["status_code"] == 409
            long_tool = {"agent_name": "isolated-worker", "query_type": "tool", "query_data": {"tool_calls": [
                {"name": "runtime.load", "parameters": {"seconds": 3}},
            ]}}
            isolated = pool.submit(post, address + "/query", long_tool)
            deadline = time.monotonic() + 5
            while not read_http(address + "/core/status")["processes"]["active"]:
                assert time.monotonic() < deadline, "isolated Worker did not start"
                time.sleep(.01)
            assert post(listing + "/isolated-worker/terminate")["state"] == "terminated"
            assert isolated.result(timeout=2)["response"]["error"] == "isolated Worker terminated with its Agent"
            receipts = read_http(address + "/core/status")["processes"]["receipts"]
            receipt = next(receipt for receipt in reversed(receipts) if receipt["agent"] == "isolated-worker")
            assert receipt["terminated"] and receipt["reclaimed"], receipt
            if receipt["pid"] is not None:
                assert not Path(f'/proc/{receipt["pid"]}').exists()
            post(listing + "/direct-agent/resume")
            assert post(address + "/query", query)["response"]["error"] is None
            post(listing + "/direct-agent/terminate")
            assert post(address + "/query", query)["response"]["status_code"] == 409
            tool_plan = {"workflows": [{"id": "tool-state", "nodes": [
                {"id": "write", "operation": {"type": "syscall", "query_type": "tool", "query_data": {"tool_calls": [{"name": "file.write", "parameters": {"path": "test/result.txt", "content": "persisted"}}]}}},
                {"id": "read", "depends_on": ["write"], "operation": {"type": "syscall", "query_type": "tool", "query_data": {"tool_calls": [{"name": "file.read", "parameters": {"path": "test/result.txt"}}]}}},
            ]}]}
            assert post(address + "/workflows/run", tool_plan)["workflows"][0]["nodes"][1]["result"] == "persisted"
            memory_plan = {"workflows": [{"id": "tool-memory", "nodes": [
                {"id": "remember", "agent": "memory-agent", "operation": {"type": "syscall", "query_type": "tool", "query_data": {"tool_calls": [{"name": "memory.remember", "parameters": {"content": "durable memory sample"}}]}}},
                {"id": "recall", "agent": "memory-agent", "depends_on": ["remember"], "operation": {"type": "syscall", "query_type": "tool", "query_data": {"tool_calls": [{"name": "memory.recall", "parameters": {"query": "durable"}}]}}},
            ]}]}
            memory_nodes = post(address + "/workflows/run", memory_plan)["workflows"][0]["nodes"]
            assert memory_nodes[1]["result"][0]["content"] == "durable memory sample"
            mixed = {"agent_name": "direct-agent2", "query_type": "tool", "query_data": {"tool_calls": [
                {"name": "file.write", "parameters": {"path": "test/mixed.txt", "content": "mixed batch"}},
                {"name": "text.stats", "parameters": {"text": "mixed batch"}},
                {"name": "runtime.observe", "parameters": {}},
            ]}}
            response = post(address + "/query", mixed)["response"]
            assert response["status_code"] == 200, response
            assert response["response_message"][1]["result"]["words"] == 2
            assert response["response_message"][2]["result"]["active_syscalls"]["tool"] >= 1
            assert response["metadata"]["workers"][0]["reclaimed"]
            assert post(listing + "/direct-agent2/pause")["state"] == "paused"
            mixed["query_data"]["tool_calls"][0]["parameters"]["path"] = "test/paused.txt"
            assert post(address + "/query", mixed)["response"]["status_code"] == 409
            read = {"agent_name": "other", "query_type": "tool", "query_data": {"tool_calls": [
                {"name": "file.read", "parameters": {"path": "test/paused.txt"}},
            ]}}
            assert post(address + "/query", read)["response"]["status_code"] >= 400
            read["query_data"]["tool_calls"][0]["parameters"]["path"] = "test/mixed.txt"
            assert post(address + "/query", read)["response"]["response_message"] == "mixed batch"
            check_resident_termination(address, listing, pool)
            print("agent lifecycle: pause, drain, resume, terminate, dependency blocking and direct query passed")
            print("resident termination: in-flight RPC, process reaping, inbox and context cleanup passed")
        finally:
            server.terminate()
            server.wait(timeout=5)

if __name__ == "__main__":
    main()
