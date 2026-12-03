"""Offline SDK contract checks against the sibling Python runtime."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from datetime import datetime
from urllib.error import HTTPError

from runtime_support import ROOT, rpc, rust_server
PYTHON = Path(os.environ.get("AIOS_REFERENCE_ROOT", ROOT.parent / "agent-runtime" / "aios-proj3")).resolve()
sys.path.insert(0, str(PYTHON))
from cerebrum.client import CerebrumClient
from cerebrum.tool.apis import ToolQuery
from runtime.launch import AIOSKernelRuntime
from aios.tool.engineering import PROJECTS


CATALOG_ONLY = {
    "context.search", "file.copy", "file.replace", "runtime.configure", "workspace.inspect",
    "workspace.import", "workspace.apply_patch", "workspace.test", "computer.run", "command.run",
}


def check_tool_catalog(python, rust, address):
    agent = "catalog-check"
    for query in ("", "workspace.", "command.run", "隔离"):
        params = {"query": query}
        baseline = python.call_tool(agent, "tools.discover", params)["response"]["response_message"]
        actual = rust.call_tool(agent, "tools.discover", params)["response"]["response_message"]
        # The native verifier adds a group operation to the original Python catalog.
        shared = [row for row in actual["matches"] if row["id"] != "project.verify_group"]
        assert dict(actual, matches=shared) == baseline, query
    capabilities = rpc(address, "/api/aios/ecosystem")["capabilities"]["plugins"]
    catalog = rust.call_tool(agent, "tools.discover", {"query": ""})["response"]["response_message"]
    all_tools = {row["id"] for row in catalog["matches"]}
    assert len(all_tools) == 37 and CATALOG_ONLY | {"project.verify_group"} <= all_tools
    assert {row["id"] for row in capabilities} == all_tools - CATALOG_ONLY - {"project.apply_edits"}
    for name in sorted(CATALOG_ONLY):
        expected = python.call_tool(agent, name, {})["response"]
        actual = rust.call_tool(agent, name, {})["response"]
        assert expected["status_code"] == 500
        for field in ("status_code", "finished", "error", "response_message"):
            assert actual[field] == expected[field], (name, field, actual, expected)


ORDERED_TOOL_STEPS = [
    ("file.write", {"path": "ordered/first.txt", "content": "甲 乙"}),
    ("text.stats", {"text": "甲 乙"}),
    ("file.read", {"path": "ordered/first.txt"}),
    ("math.calculate", {"expression": "6 * 7"}),
]


def ordered_tool_plan():
    calls = [{"name": name, "parameters": args} for name, args in ORDERED_TOOL_STEPS]
    return {"workflows": [{"id": "ordered-tool-batch", "nodes": [{
        "id": "ordered",
        "operation": {"type": "syscall", "query_type": "tool", "query_data": {"tool_calls": calls}},
    }]}]}


def check_ordered_tool_batch(python, rust, address):
    agent = "ordered-tools"

    def call(client, steps):
        request = ToolQuery(tool_calls=[{"name": name, "parameters": args} for name, args in steps])
        return client.query(agent, request)["response"]

    expected = call(python, ORDERED_TOOL_STEPS)
    actual = call(rust, ORDERED_TOOL_STEPS)
    assert actual["status_code"] == expected["status_code"] == 200
    outputs = expected["response_message"]
    assert actual["response_message"] == outputs, (actual, expected)
    assert [row["operation"] for row in actual["metadata"]["workers"]] == ["text.stats", "math.calculate"]
    assert all(row["reclaimed"] for row in actual["metadata"]["workers"])
    if os.getenv("AIOS_CGROUP_ROOT"):
        assert all(row["enforcement"] == "cgroup_v2" and not Path(row["cgroup_path"]).exists()
                   for row in actual["metadata"]["workers"])
    report = rpc(address, "/workflows/run", ordered_tool_plan(), timeout=20)
    assert report["workflows"][0]["nodes"][0]["result"] == outputs, report

    steps = [
        ("file.write", {"path": "ordered/before-failure.txt", "content": "kept"}),
        ("text.stats", {"text": "one"}),
        ("file.copy", {}),
        ("file.write", {"path": "ordered/after-failure.txt", "content": "must not execute"}),
    ]
    expected = call(python, steps)
    actual = call(rust, steps)
    assert actual["status_code"] == expected["status_code"] == 500
    assert actual["error"] == expected["error"] and actual["response_message"] == expected["response_message"]
    assert [row["operation"] for row in actual["metadata"]["workers"]] == ["text.stats"]
    assert rust.call_tool(agent, "file.read", {"path": "ordered/before-failure.txt"})["response"]["response_message"] == "kept"
    assert rust.call_tool(agent, "file.read", {"path": "ordered/after-failure.txt"})["response"]["status_code"] >= 400
    return outputs


def check_csv_aggregate(python, rust):
    for source, column, valid in (
        ("amount\n１２.３０\n-٢.٠٥\n𝟟.१\n", "amount", True),
        ("amount\n\n1.00\n\n2.30\n", "amount", True),
        ("amount,amount\n3,09.00\n1,0.10\n", "amount", True),
        ("\ufeffamount\n2.30\n", "\ufeffamount", True),
        ("\ufeffamount\n2.30\n", "amount", False),
        ("\namount\n1.00\n", "amount", False),
        ("amount\n²\n", "amount", False),
    ):
        params = {"text": source, "column": column}
        expected = python.call_tool("decimals", "csv.aggregate", params)["response"]
        actual = rust.call_tool("decimals", "csv.aggregate", params)["response"]
        assert actual["status_code"] == expected["status_code"] == (200 if valid else 500), (params, actual, expected)
        if valid:
            assert actual["response_message"] == expected["response_message"], (params, actual, expected)


def check_observation_and_network_boundary(python, rust):
    for client in (python, rust):
        observed = client.call_tool("observer", "runtime.observe", {})["response"]
        assert observed["status_code"] == 200
        assert observed["response_message"]["active"] is True
        assert observed["response_message"]["components"]["llm"]
        for field in ("queues", "drf_resources", "ipc_mailboxes", "processes", "context_store"):
            assert isinstance(observed["response_message"][field], dict), (field, observed)
        denied = client.call_tool("observer", "web.fetch", {"url": "https://127.0.0.1/"})["response"]
        assert denied["status_code"] >= 400 and denied["error"], denied


def check_client(python, rust):
    agent = "fixture"
    for name in ['pricing', 'time-intervals', 'text_normalization', 'order-service', 'json_pointer']:
        parameters = {'project': name}
        expected = python.call_tool(agent, 'project.inspect', parameters)['response']
        actual = rust.call_tool(agent, 'project.inspect', parameters)['response']
        assert actual['response_message'] == expected['response_message'], name
    for project in ['pricing', 'intervals', 'text_normalization']:
        for tool, params in [('project.test', {'project': project}),
                             ('project.patch_check', {'project': project, 'source': PROJECTS[project]['reference_fix']}),
                             ('project.apply_edits', {'project': project, 'source': PROJECTS[project]['reference_fix']})]:
            expected = python.call_tool(agent, tool, params)['response']
            actual = rust.call_tool(agent, tool, params)['response']
            assert actual['response_message'] == expected['response_message'], (project, tool, actual)
    source = PROJECTS['pricing']['reference_fix'].replace('return ', 'return __import__("os") or ', 1)
    assert rust.call_tool(agent, 'project.patch_check', {'project': 'pricing', 'source': source})['response']['status_code'] >= 400
    for project in ['order_service', 'json_pointer']:
        for tool, params in [('project.test', {'project': project}),
                             ('project.patch_check', {'project': project, 'source': PROJECTS[project]['reference_fix_files']}),
                             ('project.apply_edits', {'project': project, 'source': PROJECTS[project]['reference_fix_files']})]:
            expected = python.call_tool(agent, tool, params)['response']
            actual = rust.call_tool(agent, tool, params)['response']
            assert actual['status_code'] == 200, (project, tool, actual)
            expected, actual = expected['response_message'], actual['response_message']
            for field in ['project', 'multi_file', 'success', 'files', 'file_hashes', 'test_hashes', 'tests_intact',
                          'unified_diff', 'source', 'source_sha256', 'tree_sha256', 'workspace_written', 'heldout', 'failing_count']:
                assert actual[field] == expected[field], (project, tool, field, actual[field], expected[field])
            for field in ['total', 'tests_run', 'passed', 'skipped', 'failed', 'failures', 'errors', 'timed_out', 'exit_code', 'success']:
                assert actual['public'][field] == expected['public'][field], (project, tool, field)
    for name, params in [('memory.remember', {'content': '测试状态工具记忆'}),
                         ('memory.recall', {'query': '测试状态工具记忆'})]:
        expected = python.call_tool(agent, name, params)['response']
        actual = rust.call_tool(agent, name, params)['response']
        if name == 'memory.remember':
            assert actual['response_message'].startswith('Memory added: mem_') and expected['response_message'].startswith('Memory added: mem_')
        else:
            for response in (actual, expected):
                assert any(row['content'] == '测试状态工具记忆' and row['agent_id'] == agent for row in response['response_message'])
            for key in ('keywords', 'tags'):
                assert actual['response_message'][0][key] == expected['response_message'][0][key]
    for client in (python, rust):
        created = client.call_tool(agent, 'memory.remember', {'content':'待删除记忆'})['response']['response_message']
        memory_id = created.removeprefix('Memory added: ')
        assert client.call_tool(agent, 'memory.forget', {'memory_id':memory_id})['response']['status_code'] == 200
        recalled = client.call_tool(agent, 'memory.recall', {'query':'待删除记忆'})['response']['response_message']
        assert not any(row['id'] == memory_id for row in recalled)
    for name, params in [('file.write', {'path': 'tool/sample.txt', 'content': '文件工具'}),
                         ('file.read', {'path': 'tool/sample.txt'}),
                         ('file.list', {'path': 'tool'}),
                         ('artifact.write', {'path': 'tool/artifact.txt', 'content': '交付'})]:
        expected = python.call_tool(agent, name, params)['response']
        actual = rust.call_tool(agent, name, params)['response']
        assert actual['response_message'] == expected['response_message'], (name, actual, expected)
    for name, params in [('library.read', {'id': 'python-testing'}),
                         ('library.search', {'query': 'Python 测试与资源隔离', 'limit': 4}),
                         ('library.search', {'query': 'sqlite SQL', 'limit': 2}),
                         ('library.search', {'query': 'xyzunlikely', 'limit': 4})]:
        expected = python.call_tool(agent, name, params)['response']
        actual = rust.call_tool(agent, name, params)['response']
        assert actual['response_message'] == expected['response_message'], (name, params)
    for timezone in ['Asia/Shanghai', 'America/New_York', 'UTC']:
        expected = python.call_tool(agent, 'clock.now', {'timezone': timezone})['response']['response_message']
        actual = rust.call_tool(agent, 'clock.now', {'timezone': timezone})['response']['response_message']
        assert actual['timezone'] == expected['timezone'] and actual['source'] == expected['source'] and actual['executed'] is True
        assert abs((datetime.fromisoformat(actual['iso8601']) - datetime.fromisoformat(expected['iso8601'])).total_seconds()) <= 2
    for query in ['csv.', 'library.', 'project.inspect', 'text.stats']:
        params = {'query': query}
        expected = python.call_tool(agent, 'tools.discover', params)['response']['response_message']
        actual = rust.call_tool(agent, 'tools.discover', params)['response']['response_message']
        assert actual == expected, query
    found = rust.call_tool(agent, 'tools.discover', {'query': ''})['response']['response_message']['matches']
    assert any(item['id'] == 'project.patch_check' for item in found)
    for expression in ['2**3**2', '-2**2', '7//-3', '-7%3', '1.25 * 4', '999999999999999999999999**2', '2**-2', '0.1%1.0', '1.0//0.1']:
        expected = python.call_tool(agent, 'math.calculate', {'expression': expression})['response']
        actual = rust.call_tool(agent, 'math.calculate', {'expression': expression})['response']
        assert actual['response_message'] == expected['response_message'], expression
    for expression in ['1/0', '__import__("os")', '2 +']:
        assert rust.call_tool(agent, 'math.calculate', {'expression': expression})['response']['status_code'] >= 400
    for before, after in [('', ''), ('one\ntwo\n', 'one\nthree\n'), ('甲\r\n乙\u2028', '甲\r\n丙\u2028'), ('last', 'other'), ('', 'new\n'),
                          ('A\n' * 210 + 'old\n' + 'B\n' * 40, 'A\n' * 210 + 'new\n' + 'B\n' * 40),
                          (''.join(f'{i}\n' for i in range(240)), ''.join(f'{i}\n' for i in range(120)) + 'new\n' + ''.join(f'{i}\n' for i in range(120, 240)))]:
        params = {'before': before, 'after': after}
        expected = python.call_tool(agent, 'text.diff', params)['response']['response_message']
        actual = rust.call_tool(agent, 'text.diff', params)['response']['response_message']
        assert actual == expected, (params, actual, expected)
    for source in ['', 'def outer():\n def nested(): pass\nclass A:\n def method(self): pass\n',
                   'try:\n def in_try(): pass\nexcept Exception:\n def in_except(): pass\nfinally:\n def in_finally(): pass\n']:
        params = {'source': source}
        expected = python.call_tool(agent, 'python.syntax', params)['response']['response_message']
        actual = rust.call_tool(agent, 'python.syntax', params)['response']['response_message']
        assert actual == expected, (source, actual, expected)
    assert rust.call_tool(agent, 'python.syntax', {'source': 'def broken(: pass'})['response']['status_code'] >= 400
    messages = [{"role": "system", "content": "context"}, {"role": "user", "content": "离线回复"}]
    for client in [python, rust]:
        llm = client.llm_chat(agent, messages, model="mock-aios-core")
        assert llm["response"]["response_message"] == "[mock-aios-core] [ctx:1] Processed: 离线回复", llm
        assert llm["response"]["usage"]["total_tokens"] == 4, llm
        result = client.call_tool(agent, "text.stats", {"text": "甲\r乙\u2028丙\r\n"})
        assert result["response"]["response_message"] == {"chars": 7, "words": 3, "lines": 3}, result
        result = client.call_tool(agent, "text.search", {"text": "甲\r\n乙甲\u2028甲", "query": "甲"})
        assert result["response"]["response_message"] == {"query": "甲", "count": 3, "matches": [
            {"line": 1, "content": "甲"}, {"line": 2, "content": "乙甲"}, {"line": 3, "content": "甲"}]}, result
        result = client.call_tool(agent, "json.validate", {"text": "[1, 2]"})
        assert result["response"]["response_message"] == {"valid": True, "type": "list"}, result
        result = client.call_tool(agent, "csv.profile", {"text": '姓名,备注\r\n甲,"两行\n文字"\r\n乙, \r\n丙\r\n'})
        assert result["response"]["response_message"] == {"rows": 3, "columns": 2, "headers": ["姓名", "备注"], "missing_cells": 1}, result
        for value, expected in [("\n\n", {"rows": 1, "columns": 0, "headers": [], "missing_cells": 0}),
                                ('a,b\r\n\r\n1,"first\n\nlast"\r\n', {"rows": 2, "columns": 2, "headers": ["a", "b"], "missing_cells": 0})]:
            result = client.call_tool(agent, "csv.profile", {"text": value})
            assert result["response"]["response_message"] == expected, result
        for value, expected in [
            ('price\n100000000000000000000000000000.00000000000000000001\n-0.01\n', '99999999999999999999999999999.99000000000000000001'),
            ('price\n1.20\n\n-1.20\n', '0.00'),
        ]:
            result = client.call_tool(agent, 'csv.aggregate', {'text': value, 'column': 'price'})
            assert result['response']['response_message']['sum_decimal'] == expected, result
        assert client.call_tool(agent, 'csv.aggregate', {'text': 'price\n1e2\n', 'column': 'price'})['response']['status_code'] >= 400

        def store(op, **params):
            return client.storage_op(agent, op, params)["response"]

        assert store("create_dir", path="audit")["status_code"] == 200
        assert store("create_file", path="audit/log.txt")["status_code"] == 200
        for value in ["first", "second"]:
            assert store("write", path="audit/log.txt", content=value)["status_code"] == 200
        assert store("read", path="audit/log.txt")["response_message"] == "second"
        assert store("rollback", path="audit/log.txt", n=1)["response_message"] == "first"
        assert json.loads(store("list", path="audit")["response_message"]) == ["log.txt"]
        assert json.loads(store("retrieve", query="first")["response_message"])[0]["file_path"] == "audit/log.txt"
        shared = json.loads(store("share", path="audit/log.txt", target_agent="reviewer")["response_message"])
        assert shared["shared_with"] == "reviewer" and shared["share_link"].startswith("lsfs://share/")

        def memory(actor, user, op, **params):
            return client.memory_op(actor, op, params, user_id=user)["response"]

        private = memory(agent, "owner", "add_memory", content="private note")["memory_id"]
        shared = memory(agent, "owner", "add_memory", content="shared note", metadata={"policy": "shared"})["memory_id"]
        assert memory("reviewer", "owner", "get_memory", memory_id=private)["status_code"] == 403
        assert memory("reviewer", "owner", "get_memory", memory_id=shared)["response_message"] == "shared note"
        assert memory("reviewer", "other", "get_memory", memory_id=shared)["status_code"] == 403
        assert memory(agent, "owner", "update_memory", memory_id=private, content="updated note")["status_code"] == 200
        hits = memory(agent, "owner", "retrieve_memory", query="updated")["search_results"]
        assert any(row["id"] == private for row in hits), hits
    return shared


def main():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        with AIOSKernelRuntime(storage_root=str(root / "python" / "storage")) as kernel:
            with rust_server(root / "rust") as address:
                python = CerebrumClient(rpc_handler=kernel.handle_query_payload)
                rust = CerebrumClient(kernel_url=address)
                shared = check_client(python, rust)
                check_tool_catalog(python, rust, address)
                tool_output = check_ordered_tool_batch(python, rust, address)
                check_csv_aggregate(python, rust)
                check_observation_and_network_boundary(python, rust)
                mapped = rpc(address, "/api/aios/intent", {"prompt": "read audit/log.txt"})
                assert mapped["mapped_syscall"] == "read", mapped
                assert mapped["response"]["response_message"] == "first", mapped
                desktop = rpc(address, "/api/aios/litecua", {"action": "observe"})
                assert desktop["action"] == "observe" and desktop["result"] == desktop["state"], desktop
                for path, body, code, detail in (
                    ("/api/aios/intent", {"prompt": 1}, 400, "输入无效或场景尚未接通"),
                    ("/api/aios/litecua", {"action": "type_query", "text": None}, 400, "输入无效或场景尚未接通"),
                    ("/api/unknown", None, 404, "此功能尚未接通"),
                ):
                    try:
                        rpc(address, path, body)
                    except HTTPError as actual:
                        with actual:
                            assert actual.code == code and json.load(actual) == {"error": detail}
                            assert actual.headers["Cache-Control"] == "no-store"
                            assert actual.headers["X-Content-Type-Options"] == "nosniff"
                    else:
                        raise AssertionError(f"unexpected success for {path}")
                status = rpc(address, "/core/status")
                assert set(status["components"]["tools"]) >= {"text.stats"}
                assert len(rpc(address, "/core/syscalls")["syscalls"]) == status["total_syscalls"]
                plan = {"workflows": [{"id": "syscall_graph", "nodes": [
                    {"id": "write", "operation": {"type": "syscall", "query_type": "storage",
                     "query_data": {"operation_type": "write", "params": {"path": "graph.txt", "content": "node"}}}},
                    {"id": "read", "depends_on": ["write"], "operation": {"type": "syscall", "query_type": "storage",
                     "query_data": {"operation_type": "read", "params": {"path": "graph.txt"}}}},
                    {"id": "model", "depends_on": ["read"], "context_byte_budget": 256,
                     "operation": {"type": "syscall", "query_type": "llm", "query_data": {
                         "model": "mock-aios-core", "messages": [{"role": "user", "content": "review"}]
                     }}},
                ]}]}
                report = rpc(address, "/workflows/run", plan)
                assert report["workflows"][0]["nodes"][1]["result"] == "node", report
                assert report["workflows"][0]["nodes"][2]["result"] == "[mock-aios-core] [ctx:1] Processed: review", report
                try:
                    rpc(address, "/core/status", headers={"Origin": "https://example.org"})
                except HTTPError as error:
                    assert error.code == 403
                    error.close()
                else:
                    raise AssertionError("unexpected cross-origin response")
        with rust_server(root / "rust") as address:
            rust = CerebrumClient(kernel_url=address)
            assert rust.storage_op("fixture", "read", {"path": "graph.txt"})["response"]["response_message"] == "node"
            assert rust.call_tool('fixture', 'file.read', {'path': 'tool/sample.txt'})['response']['response_message'] == '文件工具' 
            response = rust.memory_op("reviewer", "get_memory", {"memory_id": shared}, user_id="owner")
            assert response["response"]["response_message"] == "shared note"
        plan_path = root / "ordered-tools.json"
        plan_path.write_text(json.dumps(ordered_tool_plan()), encoding="utf-8")
        completed = subprocess.run(
            [ROOT / "target/release/rust-runtime", "run", plan_path, "--state", root / "cli"],
            text=True, capture_output=True, check=True, timeout=30,
        )
        report = json.loads(completed.stdout)
        assert report["workflows"][0]["nodes"][0]["result"] == tool_output, report
    print("Python and Rust SDK checks passed for LLM, tool, storage and memory; Rust restart passed")


if __name__ == "__main__":
    main()
