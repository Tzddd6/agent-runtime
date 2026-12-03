"""Exercise committed context leases through checkpoint purge and restart."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
from urllib.error import HTTPError

from runtime_support import BIN, rpc, rust_server


def checkpoint(operation, root, workflow):
    return subprocess.check_output([BIN, "workflow-checkpoint", operation, root, workflow], text=True)


def run(address, workflow, resume=False):
    report = rpc(address, "/workflows/run", {"workflows": [workflow], "resume": resume})["workflows"][0]
    assert report["successful"], report
    return report


def mock(node, value, reader=None):
    result = {"id": node, "operation": {"type": "mock", "response": value}}
    if reader is not None:
        result["authorize_agents"] = [reader]
    return result


def workflow_holder(workflow):
    return json.dumps(["workflow", workflow], ensure_ascii=False, separators=(",", ":"))


def objects(root):
    with closing(sqlite3.connect(root / "contexts.sqlite3")) as db:
        return {identifier for (identifier,) in db.execute("SELECT id FROM contexts")}


def check_read(address, agent, reference, expected=None):
    endpoint = f"/core/ipc/{agent}"
    token = rpc(address, endpoint + "/issue-token", {})["token"]
    try:
        response = rpc(address, endpoint + "/read-context", {"ctx_id": reference, "token": token})
    except HTTPError as error:
        assert expected is None and error.code == 400, error
    else:
        assert expected is not None and json.loads(response["slice"]) == expected, response


def check_shared(root):
    first = {"id": "first", "nodes": [mock("shared", "common", "first-reader"),
                                       mock("private", "first-only", "first-reader")]}
    second = {"id": "second", "nodes": [mock("shared", "common", "second-reader"),
                                         mock("private", "second-only", "second-reader")]}
    with rust_server(root) as address:
        left = run(address, first)["context_refs"]
        right = run(address, second)["context_refs"]
        assert left["shared"] == right["shared"]
        check_read(address, "first-reader", left["private"], "first-only")
    assert objects(root) == set(left.values()) | set(right.values())
    with closing(sqlite3.connect(root / "workflows.sqlite3")) as db, db:
        db.execute("""CREATE TRIGGER block_purge BEFORE DELETE ON workflows
                      BEGIN SELECT RAISE(ABORT, 'injected checkpoint delete failure'); END""")
    failed = subprocess.run([BIN, "workflow-checkpoint", "purge", root, first["id"]], capture_output=True)
    assert failed.returncode != 0 and b"injected checkpoint delete failure" in failed.stderr
    assert objects(root) == set(left.values()) | set(right.values())
    assert json.loads(checkpoint("show", root, first["id"]))["nodes"]
    with closing(sqlite3.connect(root / "workflows.sqlite3")) as db, db:
        db.execute("DROP TRIGGER block_purge")
    checkpoint("purge", root, first["id"])
    checkpoint("purge", root, first["id"])
    assert json.loads(checkpoint("show", root, first["id"])) is None
    assert json.loads(checkpoint("show", root, second["id"]))["nodes"]
    assert objects(root) == set(right.values())
    with rust_server(root) as address:
        check_read(address, "first-reader", left["private"])
        check_read(address, "second-reader", right["shared"], "common")
        assert run(address, second, resume=True)["context_refs"] == right
    checkpoint("purge", root, second["id"])
    assert not objects(root)


def check_legacy(root, old_id, collision_first=False):
    old = {"id": old_id, "nodes": [mock("source", "budgeted"), {
        **mock("consumer", "consumer"), "depends_on": ["source"], "context_byte_budget": 32,
    }]}
    other = {"id": "source", "nodes": [mock("shared", "budgeted", "surviving-reader")]}
    with rust_server(root) as address:
        run(address, old)
        reference = run(address, other)["context_refs"]["shared"]
    with closing(sqlite3.connect(root / "workflows.sqlite3")) as db, db:
        db.execute("UPDATE workflows SET context_lease_version=0 WHERE id=?", (old_id,))
    with closing(sqlite3.connect(root / "contexts.sqlite3")) as db, db:
        assert db.execute("DELETE FROM context_holders WHERE holder=?", (workflow_holder(old_id),)).rowcount == 1
        for alias in ("source", "consumer"):
            holder = json.dumps([old_id, alias], ensure_ascii=False, separators=(",", ":"))
            db.execute("INSERT OR IGNORE INTO context_holders VALUES (?,?)", (reference, holder))
            db.execute("INSERT OR IGNORE INTO readers VALUES (?,?)", (reference, holder))
    if collision_first:
        checkpoint("purge", root, other["id"])
        assert objects(root) == {reference}
        checkpoint("purge", root, old_id)
    else:
        checkpoint("purge", root, old_id)
        assert objects(root) == {reference}
        with rust_server(root) as address:
            check_read(address, "surviving-reader", reference, "budgeted")
        checkpoint("purge", root, other["id"])
    assert not objects(root)


def check_modern_names(root):
    budgeted = {"id": "workflow", "nodes": [mock("source", "budgeted"), {
        **mock("consumer", "consumer"), "depends_on": ["source"], "context_byte_budget": 32,
    }]}
    distinct = {"id": "source", "nodes": [mock("private", "exclusive", "observer")]}
    with rust_server(root) as address:
        run(address, budgeted)
        reference = run(address, distinct)["context_refs"]["private"]
    assert reference in objects(root)
    checkpoint("purge", root, distinct["id"])
    assert reference not in objects(root) and len(objects(root)) == 1
    checkpoint("purge", root, budgeted["id"])
    assert not objects(root)


def check_local_sdk(root):
    workflow = {"id": "sdk-local", "nodes": [mock("source", "callback output", "observer")]}
    plan = root / "plan.json"
    plan.write_text(json.dumps({"workflows": [workflow], "callback_options": {"shared_policy": "drf"}}))
    completed = subprocess.run([BIN, "workflow-callbacks", plan, "--state", root],
                               input="", capture_output=True, text=True, check=True)
    report = json.loads(completed.stdout.splitlines()[-1])
    assert report["kind"] == "result" and report["result"]["workflows"][0]["successful"] and objects(root), report
    checkpoint("purge", root, workflow["id"])
    assert not objects(root)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check_shared(Path(directory))
    for old_id, collision_first in (('old-"预算', False), ("workflow", False), ("workflow", True)):
        with TemporaryDirectory() as directory:
            check_legacy(Path(directory), old_id, collision_first)
    with TemporaryDirectory() as directory:
        check_modern_names(Path(directory))
    with TemporaryDirectory() as directory:
        check_local_sdk(Path(directory))
    print("Checkpoint purge reclaims exclusive and legacy leases, preserves shared readers and permits resume")
