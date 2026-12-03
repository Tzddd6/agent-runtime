"""Exercise the grouped verifier through the console and the shared workflow scheduler."""

import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.request import Request, urlopen

from runtime_support import BIN, ROOT, rpc, rust_server, verify_download


def terminal(address, job):
    until = time.monotonic() + 30
    while time.monotonic() < until:
        result = rpc(address, f"/api/jobs/{job}")
        if result["status"] not in {"running", "queued"}:
            return result
        time.sleep(.025)
    raise AssertionError(f"job {job} did not finish")


def console_recovery(root):
    request = {"preset": "engineering", "project": "order_service", "deterministic_stub": True,
               "segmented_verification": True, "interrupt_verification": True}
    state = root / "console"
    earlier = ("verify_public_0", "verify_public_1", "verify_heldout_0")
    with rust_server(state) as address:
        job = rpc(address, "/api/jobs", request)["id"]
        interrupted = terminal(address, job)
        assert interrupted["status"] == "interrupted", interrupted
        assert all(interrupted["states"][name] == "succeeded" for name in earlier)
        assert interrupted["states"]["verify"] == "interrupted"
    with rust_server(state) as address:
        with urlopen(Request(address + interrupted["resume_url"], data=b"", method="POST"), timeout=10) as response:
            assert response.status == 202
        delivered = terminal(address, job)
        assert delivered["status"] == "succeeded", delivered
        assert delivered["attempts"]["verify"] == 2
        assert all(delivered["attempts"][name] == 1 for name in (*earlier, "patch"))
        with urlopen(address + delivered["download_url"], timeout=10) as response:
            data = response.read()
        assert hashlib.sha256(data).hexdigest() == delivered["artifact"]["zip_sha256"]
        evidence = verify_download(data, delivered["source_sha256"], multi_file=True)
        assert evidence["model_calls_during_resume"] == 0
        workers = evidence["verification_workers"]
        assert len(workers) == 5 and all(w["reclaimed"] for w in workers)
        assert all(w["operation"] == "project.verify_group" for w in workers)
        assert len({w["id"] for w in workers}) == 5
        assert workers[-2]["interrupted_before_start"] and workers[-2]["returncode"] != 0
        assert workers[-2]["parameters_sha256"] == workers[-1]["parameters_sha256"]
        assert all(w["returncode"] == 0 for w in workers[:3] + workers[-1:])
        assert delivered["engineering"]["public"]["tests_run"] == 3
        assert delivered["engineering"]["heldout"]["tests_run"] == 2
        # Normal, uninterrupted jobs use the same segment evidence and archive verifier.
        another = rpc(address, "/api/jobs", {**request, "interrupt_verification": False})["id"]
        steady = terminal(address, another)
        assert steady["status"] == "succeeded" and steady["source_sha256"] == delivered["source_sha256"], steady
        assert len(steady["execution_evidence"]["verification_groups"]) == 4
    return {"group_workers": len(workers), "attempts": {k: delivered["attempts"][k] for k in (*earlier, "verify")},
            "model_calls_during_resume": 0, "delivered_sha256": delivered["source_sha256"]}


def reject_damaged_receipts(root):
    request = {"preset": "engineering", "project": "order_service", "deterministic_stub": True,
               "segmented_verification": True, "interrupt_verification": True}
    for flaw in ("wrong_input", "duplicate", "missing", "wrong_result"):
        state = root / flaw
        with rust_server(state) as address:
            job = rpc(address, "/api/jobs", request)["id"]
            prior = terminal(address, job)
            assert prior["status"] == "interrupted", prior["status"]
        with sqlite3.connect(state / "chat.sqlite3") as conn:
            job_id, raw = conn.execute("SELECT job_id, checkpoint FROM engineering_checkpoints").fetchone()
            checkpoint = json.loads(raw)
            workers = checkpoint["worker_receipts"]
            completed = [w for w in workers if w["operation"] == "project.verify_group" and not w["interrupted_before_start"]]
            if flaw == "wrong_input":
                completed[0]["parameters_sha256"] = "0" * 64
            elif flaw == "duplicate":
                completed[1]["id"] = completed[0]["id"]
            elif flaw == "missing":
                workers.remove(completed[1])
            else:
                completed[1]["result_sha256"] = "0" * 64
            conn.execute("UPDATE engineering_checkpoints SET checkpoint=? WHERE job_id=?", (json.dumps(checkpoint), job_id))
        with rust_server(state) as address:
            with urlopen(Request(address + prior["resume_url"], data=b"", method="POST"), timeout=10) as response:
                assert response.status == 202
            after = terminal(address, job)
            assert after["status"] == "needs_reconciliation", (flaw, after["status"])
            assert after["attempts"]["verify"] == 1, (flaw, after["attempts"])
        with sqlite3.connect(state / "chat.sqlite3") as conn:
            assert conn.execute("SELECT count(*) FROM deliveries").fetchone() == (0,)
    return ["wrong_input", "duplicate", "missing", "wrong_result"]


def plans():
    name = "order_service"
    candidate = json.loads((ROOT / "assets/engineering-reference.json").read_text())[name]["files"]
    # This pins the exact fixed tests and project manifest used to create these segments.
    manifest = json.loads((ROOT / "assets/engineering-projects.json").read_text())[name]
    tests = json.loads((ROOT / "assets/engineering-test-specs.json").read_text())[name]
    version = hashlib.sha256(json.dumps({"manifest": manifest, "tests": tests},
                                       ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    nodes = []
    for i in range(4):
        nodes.append({"id": f"group{i}", "agent": "tester", "depends_on": [f"group{i-1}"] if i else [],
                      "evidence": version, "operation": {"type": "syscall", "query_type": "tool", "query_data": {
                          "tool_calls": [{"name": "project.verify_group",
                                          "parameters": {"project": name, "files": candidate, "group": i,
                                                         "input_version": version}}]}}})
    long = {"id": "verification", "nodes": nodes}
    short = {"id": "foreground", "arrival_ms": 10, "deadline_ms": 250,
             "nodes": [{"id": "quick", "evidence": "foreground", "operation": {"type": "text_stats", "text": "short"}}]}
    return {"config": {"policy": "critical_path", "slots": 1}, "workflows": [long, short]}


def live_test_worker(parent):
    """Identify the bounded Python verifier under the coordinator on Linux."""
    pending = [parent]
    while pending:
        pid = pending.pop()
        try:
            proc = Path(f"/proc/{pid}")
            if pid != parent and b"Run fixed test vectors" in (proc / "cmdline").read_bytes():
                return pid
            for children in (proc / "task").glob("*/children"):
                pending.extend(int(child) for child in children.read_text().split())
        except (FileNotFoundError, ProcessLookupError):
            continue
    return None


def dispatch_and_crash(root):
    plan = plans()
    path = root / "plan.json"
    path.write_text(json.dumps(plan))
    # Check that actual short work acquires the sole slot between two verification groups.
    completed = subprocess.run([BIN, "run", path, "--state", root / "scheduling"], check=True,
                               capture_output=True, text=True, timeout=30)
    report = json.loads(completed.stdout)
    long, short = report["workflows"]
    assert report["peak_active"] == 1 and long["successful"] and short["successful"], report
    begin = next(e["time"] for e in short["events"] if e["state"] == "running")
    finish = next(e["time"] for e in short["events"] if e["state"] == "succeeded")
    stops = [e["time"] for e in long["events"] if e["state"] == "succeeded"]
    starts = [e["time"] for e in long["events"] if e["state"] == "running"]
    assert any(a <= begin <= finish <= b for a, b in zip(stops, starts[1:])), (long, short)

    # Poll the durable record, then terminate the coordinator with a real SIGKILL.
    state = root / "crash"
    path.write_text(json.dumps({**plan, "workflows": [plan["workflows"][0]]}))
    command = [BIN, "run", path, "--state", state]
    with subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as process:
        db = state / "workflows.sqlite3"
        until = time.monotonic() + 15
        victim = None
        try:
            while time.monotonic() < until and process.poll() is None:
                if db.exists():
                    try:
                        with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as connection:
                            rows = [json.loads(row[0]) for row in connection.execute(
                                "SELECT report FROM workflow_nodes WHERE workflow_id='verification' ORDER BY ordinal")]
                    except sqlite3.OperationalError:
                        rows = []
                    if len(rows) == 4 and rows[0]["state"] == "succeeded" and rows[1]["state"] == "running":
                        victim = live_test_worker(process.pid)
                        if victim is not None:
                            process.kill()
                            break
                time.sleep(.002)
            assert process.wait(timeout=10) == -9, "missed the live second segment"
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
    assert victim is not None
    until = time.monotonic() + 3
    while time.monotonic() < until:
        try:
            if Path(f"/proc/{victim}/stat").read_text().split(") ")[1][0] == "Z":
                break
        except FileNotFoundError:
            break
        time.sleep(.01)
    else:
        raise AssertionError("verifier survived its coordinator")
    resumed = subprocess.run([*command, "--resume"], capture_output=True, text=True, timeout=30, check=True)
    result = json.loads(resumed.stdout)["workflows"][0]
    assert result["successful"] and [n["attempts"] for n in result["nodes"]] == [1, 2, 1, 1], result
    assert all(n["result"]["tests"]["success"] for n in result["nodes"])
    return {"peak_active": report["peak_active"], "short_ms": short["latency_ms"],
            "ordered_handoff": True, "interrupted_verifier_pid": victim, "attempts_after_sigkill": [n["attempts"] for n in result["nodes"]]}


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        root = Path(directory)
        print(json.dumps({"workflow": dispatch_and_crash(root), "engineering_console": console_recovery(root),
                          "damaged_receipts_rejected_before_resume": reject_damaged_receipts(root)},
                         indent=2), flush=True)
