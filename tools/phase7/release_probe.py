"""Verify the standalone release through its public loopback console API."""

from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import time

from backup import preflight_direct_rollback, restore_backup


def request(port, endpoint, value=None, csrf=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    headers = {"Content-Type": "application/json"} if value is not None else {}
    if csrf:
        headers["X-AgentRT-CSRF"] = csrf
    try:
        body = json.dumps(value, ensure_ascii=False).encode("utf-8") if value is not None else None
        connection.request("POST" if body is not None else "GET", endpoint, body=body, headers=headers)
        response = connection.getresponse()
        data = response.read(16 * 1024 * 1024 + 1)
        if response.status not in {200, 201}:
            raise RuntimeError(f"{endpoint}: HTTP {response.status}")
        if len(data) > 16 * 1024 * 1024:
            raise RuntimeError(f"{endpoint}: response exceeds synthetic fixture limit")
        return data if endpoint.endswith("/download") else json.loads(data)
    finally:
        connection.close()


@contextmanager
def running_server(matrix, data_root, name):
    args = matrix.args
    command = [str(args.aiosd), "--port", "0", "--data-dir", str(data_root),
               "--cgroup-root", str(args.cgroup_root)]
    output = args.work / f"aiosd-{name}.raw.log"
    evidence = args.out / f"aiosd-{name}.log"
    names = ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMPDIR", "LANG", "LC_ALL", "LD_LIBRARY_PATH")
    env = {key: os.environ[key] for key in names if key in os.environ}
    with output.open("xb") as log:
        process = subprocess.Popen(command, cwd=args.current_root, env=env,
                                   stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"aiosd exited {process.returncode}, see {evidence.name}")
                match = re.search(r"http://127\.0\.0\.1:(\d+)/console/", output.read_text(
                    encoding="utf-8", errors="replace"))
                if match:
                    break
                time.sleep(0.05)
            else:
                raise TimeoutError("aiosd did not advertise a loopback console URL")
            port = int(match.group(1))
            state = request(port, "/api/status")
            if state["enforcement"] != "cgroup_v2":
                raise RuntimeError("Release is not running with cgroup v2")
            if not state["csrf"]:
                raise RuntimeError("Release did not provide its instance CSRF token")
            yield port, state["csrf"], {"pid": process.pid, "port": port, "enforcement": state["enforcement"],
                                        "reported_version": state.get("version")}
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(5)
            lines = output.read_text(encoding="utf-8", errors="replace")
            evidence.write_text(matrix.redact(lines) + f"\nexit_code={process.returncode}\n",
                                encoding="utf-8")


def read_generation(port, record):
    conversation = request(port, "/api/chat/conversations/" + record["chat_id"])
    if conversation["id"] != record["chat_id"] or not conversation["turns"]:
        raise AssertionError("Release did not read the committed conversation")
    job = record["zip"]["job_id"]
    job_status = request(port, "/api/jobs/" + job)
    if job_status["id"] != job:
        raise AssertionError("Release returned a different archived job")
    digest = hashlib.sha256(request(port, "/api/jobs/" + job + "/download")).hexdigest()
    if digest != record["zip"]["sha256"]:
        raise AssertionError("Release returned different delivery ZIP bytes")
    knowledge_ids = {row["id"] for row in request(port, "/api/knowledge")["documents"]}
    if record["knowledge"]["id"] not in knowledge_ids:
        raise AssertionError("Release is missing archived knowledge")
    return {"conversation_id": record["chat_id"], "job_id": job, "zip_sha256": digest}


def verify_release(matrix, old_backup, old_record, r6):
    """Run only when the independently supplied release and delegate are ready."""
    args = matrix.args
    live = args.work / "aiosd-upgrade"
    preserved = args.work / "aiosd-preserved"
    restore_backup(old_backup, live)
    observations = []
    marker = "Phase 7 旧数据升级后的独立服务写入"
    with running_server(matrix, live, "upgrade") as (port, csrf, receipt):
        receipt["legacy"] = read_generation(port, old_record)
        receipt["written"] = request(port, "/api/knowledge/save",
                                     {"title": "Phase 7 release marker", "body": marker}, csrf)
        observations.append(receipt)
    marker_id = observations[0]["written"]["id"]
    imported = []
    for attempt in (1, 2):
        with running_server(matrix, live, f"restart-{attempt}") as (port, _, receipt):
            receipt["legacy"] = read_generation(port, old_record)
            ids = [row["id"] for row in request(port, "/api/knowledge")["documents"]]
            if ids.count(marker_id) != 1:
                raise AssertionError("Release marker did not survive exactly once")
            imported.append(receipt)
    snapshot = matrix.snapshot(live, preserved, "aiosd-after-upgrade")
    direct_root = args.work / "aiosd-direct"
    restore_backup(preserved, direct_root)
    decision = preflight_direct_rollback(direct_root)
    if decision["allowed"]:
        matrix.probe(r6, "verify", direct_root, records=[old_record])
        legacy_write = matrix.probe(r6, "seed", direct_root, generation="aiosdr6")["record"]
        with running_server(matrix, direct_root, "direct") as (port, _, receipt):
            receipt["legacy_write"] = read_generation(port, legacy_write)
            if marker_id not in {row["id"] for row in request(port, "/api/knowledge")["documents"]}:
                raise AssertionError("Direct downgrade lost a committed release write")
        decision["validated"] = receipt
    else:
        # An incompatible release-only checkpoint is a protected path. Preserve
        # the post-upgrade archive and still exercise the backup rollback below.
        if {issue["kind"] for issue in decision["issues"]} != {"unfolded_workflow_wal"}:
            raise AssertionError(f"Release direct rollback preflight failed: {decision['issues']}")
        decision["preserved_manifest_sha256"] = snapshot["manifest_sha256"]

    restored = args.work / "aiosd-rollback-r6"
    restore_backup(old_backup, restored)
    rollback = [matrix.probe(r6, "verify", restored, records=[old_record]) for _ in range(2)]
    with running_server(matrix, restored, "after-rollback") as (port, _, receipt):
        receipt["legacy"] = read_generation(port, old_record)
        if marker_id in {row["id"] for row in request(port, "/api/knowledge")["documents"]}:
            raise AssertionError("Backup rollback contains data from after the recovery point")
    if any(entry.is_dir() for entry in args.cgroup_root.iterdir()):
        raise AssertionError("Release stopped with residual cgroup directories")
    with args.aiosd.open("rb") as handle:
        binary_sha256 = hashlib.file_digest(handle, "sha256").hexdigest()
    return {"binary": Path(args.aiosd).name, "binary_sha256": binary_sha256,
            "upgrade": observations, "restarts": imported, "direct": decision,
            "backup_rollback": rollback, "reupgrade": receipt, "preserved": snapshot,
            "upgrade_only_knowledge_id": marker_id}
