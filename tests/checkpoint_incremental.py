"""Check incremental writes, migration and transaction boundaries on disk."""

from contextlib import closing
import json
from pathlib import Path
import select
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from runtime_support import BIN


def snapshot(state, workflow="delta"):
    return json.loads(subprocess.check_output([BIN, "workflow-checkpoint", "show", state, workflow], timeout=5))


def write_plan(root, nodes, workflow="delta"):
    plan = root / "plan.json"
    plan.write_text(json.dumps({"config": {"slots": 1}, "workflows": [{"id": workflow, "nodes": nodes}]}),
                    encoding="utf-8")
    return plan


def mock(name, value, **options):
    return {"id": name, "operation": {"type": "mock", "response": value}, **options}


def check_expansion(root, *, inject_failure):
    state = root / "state"
    plan = write_plan(root, [
        mock("anchor", "committed"),
        {"id": "parent", "depends_on": ["anchor"], "operation": {"type": "callback", "handler": "spawn"}},
        {"id": "join", "depends_on": ["parent"], "operation": {"type": "collect"}},
    ])
    command = [BIN, "workflow-callbacks", plan, "--state", state]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as process:
        try:
            assert select.select([process.stdout], [], [], 5)[0], "callback did not start"
            frame = json.loads(process.stdout.readline())
            assert frame["kind"] == "callback" and frame["task"]["id"] == "parent"
            previous = snapshot(state)
            assert [node["state"] for node in previous["nodes"]] == ["succeeded", "running", "waiting"]
            with closing(sqlite3.connect(state / "workflows.sqlite3")) as db, db:
                db.executescript("""
                    CREATE TRIGGER keep_anchor BEFORE UPDATE ON workflow_nodes WHEN old.ordinal=0
                    BEGIN SELECT RAISE(ABORT, 'completed node was rewritten'); END;
                    CREATE TRIGGER keep_history BEFORE UPDATE ON workflow_events
                    BEGIN SELECT RAISE(ABORT, 'history was rewritten'); END;
                """)
                if inject_failure:
                    db.executescript("""
                        CREATE TRIGGER abort_spawn BEFORE INSERT ON workflow_events
                        WHEN json_extract(new.event, '$.task_id')='extra'
                        BEGIN SELECT RAISE(ABORT, 'injected expansion write failure'); END;
                    """)
            reply = {"id": frame["id"], "status": "succeeded", "result": {"spawn_tasks": [
                mock("extra", "child", wire_into=["join"]),
            ]}}
            output, error = process.communicate(json.dumps(reply) + "\n", timeout=5)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    current = snapshot(state)
    if inject_failure:
        assert process.returncode != 0 and "injected expansion write failure" in error, error
        assert current == previous
        with closing(sqlite3.connect(state / "workflows.sqlite3")) as db:
            assert db.execute("SELECT expanded_plan FROM workflows").fetchone() == (None,)
        return

    assert process.returncode == 0, error
    report = json.loads(output)["result"]["workflows"][0]
    assert report["successful"] and set(report["nodes"][2]["result"]) == {"extra", "parent"}
    assert current["events"][:len(previous["events"])] == previous["events"]
    assert current["events"] == report["events"] and current["nodes"] == report["nodes"]
    assert [node["id"] for node in current["nodes"]] == ["anchor", "parent", "join", "extra"]

    # Reconstruct the previous on-disk format with a real expanded plan and event history.
    with closing(sqlite3.connect(state / "workflows.sqlite3")) as db, db:
        db.executescript("""
            DROP TABLE workflow_events;
            DROP TABLE workflow_nodes;
            ALTER TABLE workflows DROP COLUMN incremental;
        """)
        db.execute("UPDATE workflows SET nodes=?, events=?", (json.dumps(current["nodes"]), json.dumps(current["events"])))
    assert snapshot(state) == current
    resumed = subprocess.run([*command, "--resume"], input="", capture_output=True, text=True, check=True, timeout=5)
    restored = json.loads(resumed.stdout)["result"]["workflows"][0]
    assert restored["successful"] and restored["events"] == current["events"]
    assert [node["attempts"] for node in restored["nodes"]] == [1, 1, 1, 1]
    with closing(sqlite3.connect(state / "workflows.sqlite3")) as db:
        assert db.execute("SELECT incremental, nodes, events FROM workflows").fetchone() == (1, "[]", "[]")
        assert db.execute("SELECT count(*) FROM workflow_nodes").fetchone() == (4,)
    subprocess.run([BIN, "workflow-checkpoint", "purge", state, "delta"], check=True, timeout=5)
    assert snapshot(state) is None
    with closing(sqlite3.connect(state / "workflows.sqlite3")) as db:
        for table in ("workflow_nodes", "workflow_events"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)


def check_initial_block(root):
    plan = write_plan(root, [
        {"id": "too-big", "resources": {"cpu_milli": 100_000}},
        mock("blocked", None, depends_on=["too-big"]),
    ])
    state = root / "state"
    completed = subprocess.run([BIN, "run", plan, "--state", state], capture_output=True, timeout=5)
    assert completed.returncode != 0 and b"one or more workflows failed" in completed.stderr
    assert [node["state"] for node in snapshot(state)["nodes"]] == ["unschedulable", "blocked"]


def check_memory_recovery(root, query_type, query_data):
    state = root / "state"
    user = "recovery-user"
    seed = write_plan(root, [{
        "id": "seed", "agent": "reader", "operation": {"type": "syscall", "query_type": "memory", "query_data": {
            "user_id": user, "operation_type": "add_memory", "params": {"content": "checkpoint note"},
        }},
    }], "seed")
    subprocess.run([BIN, "run", seed, "--state", state], capture_output=True, check=True, timeout=5)
    with closing(sqlite3.connect(state / "workflows.sqlite3")) as db, db:
        db.executescript("""
            CREATE TRIGGER stop_after_lookup BEFORE INSERT ON workflow_nodes
            WHEN json_extract(new.report, '$.id')='lookup'
                AND json_extract(new.report, '$.state')='succeeded'
            BEGIN SELECT RAISE(ABORT, 'lookup checkpoint write failed'); END;
        """)
    plan = write_plan(root, [{
        "id": "lookup", "agent": "reader", "operation": {
            "type": "syscall", "query_type": query_type, "query_data": {**query_data, "user_id": user},
        },
    }])
    command = [BIN, "run", plan, "--state", state]
    failed = subprocess.run(command, capture_output=True, timeout=5)
    assert failed.returncode != 0 and b"lookup checkpoint write failed" in failed.stderr, failed.stderr
    pending = snapshot(state)["nodes"][0]
    assert pending["state"] == "running" and pending["attempts"] == 1
    with closing(sqlite3.connect(state / "workflows.sqlite3")) as db, db:
        db.execute("DROP TRIGGER stop_after_lookup")
    with closing(sqlite3.connect(state / "kernel.sqlite3")) as db:
        before = db.execute("SELECT access_history FROM notes").fetchone()[0]
    assert len(json.loads(before)) == 2, (query_type, query_data, before)

    resumed = subprocess.run([*command, "--resume"], capture_output=True, timeout=5)
    with closing(sqlite3.connect(state / "kernel.sqlite3")) as db:
        assert db.execute("SELECT access_history FROM notes").fetchone() == (before,), (query_type, query_data)
    assert resumed.returncode != 0 and b"node lookup needs reconciliation" in resumed.stderr, resumed.stderr
    assert snapshot(state)["nodes"][0] == pending


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check_expansion(Path(directory), inject_failure=False)
    with TemporaryDirectory() as directory:
        check_expansion(Path(directory), inject_failure=True)
    with TemporaryDirectory() as directory:
        check_initial_block(Path(directory))
    for query_type, query_data in [
        ("memory", {"operation_type": "retrieve_memory"}),
        ("memory", {"operation_type": "retrieve_memory_raw"}),
        ("memory", {"operation_type": "get_memory", "params": {"id": "1"}}),
        ("memory", {}),
        ("tool", {"tool_calls": [{"name": "clock.now"}, {"name": "memory.recall"}]}),
        ("llm", {"model": "mock-aios-core", "messages": [{"role": "user", "content": "checkpoint"}]}),
    ]:
        with TemporaryDirectory() as directory:
            check_memory_recovery(Path(directory), query_type, query_data)
    print("Incremental checkpoints preserve completed rows, append events, migrate legacy graphs and roll back failed expansion")
    print("Interrupted memory lookups preserve access history and require reconciliation")
