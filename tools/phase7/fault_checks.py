"""Phase 7 fault checks on disposable data and child processes owned by the harness."""

import argparse
import base64
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time


OWNER = "phase7-fault-owner"
CHAT_ID = "phase7-fault-chat"
JOB_ID = "phase7faultjob"
DB_PATH = Path("jobs/database/aios_runtime.sqlite3")
ATTACHMENTS = Path("jobs/attachments")
BODY = "Phase 7 附件完整性对照\n".encode()
INFLIGHT_BODY = b"phase7 owned in-flight upload\n"
CAPTURE_FILE = Path("process-ready.json")
SENTINEL = b"Unrelated Phase 7 control. Keep unchanged.\n"
ATTACHMENT_MARKER = b"AIOS attachment v1\n"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def sync_write(path, data):
    with path.open("wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def emit_ready(root, **values):
    target = root / CAPTURE_FILE
    temp = target.with_suffix(".tmp")
    sync_write(temp, json.dumps({"pid": os.getpid(), **values}).encode())
    temp.replace(target)


def fingerprint(root):
    """Record relative file paths and hashes for a stopped, synthetic tree."""
    return {
        path.relative_to(root).as_posix(): sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def rejected(function, expected):
    try:
        function()
    except expected:
        return True
    raise RuntimeError("the expected refusal did not occur")


def wait_for(process, observe, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"child exited before the injection boundary ({process.returncode})")
        value = observe()
        if value:
            return value
        time.sleep(0.008)
    raise RuntimeError("the injection boundary did not become observable")


class FaultProcesses:
    """Start only explicit probe actions with the requested version and backend."""

    def __init__(self, project, backend, native_site):
        self.project = project.resolve()
        self.backend = backend
        keep = {
            "PATH", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP", "TMPDIR",
            "USERPROFILE", "HOME", "COMSPEC", "PATHEXT", "LANG", "LC_ALL",
            "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH",
            "AIOS_WORKER_BIN", "AIOS_MODEL_SERVICE_BIN",
        }
        self.env = {name: value for name, value in os.environ.items() if name.upper() in keep}
        self.env.update(AIOS_BACKEND=backend, PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1")
        if backend == "rust" and native_site is not None:
            self.env["PYTHONPATH"] = str(native_site.resolve())

    @contextmanager
    def start(self, action, work, *arguments):
        executable, env = direct_python(self.env)
        with subprocess.Popen(
            [executable, "-B", "-s", str(Path(__file__).resolve()), action,
             str(self.project), str(work.resolve()), *map(str, arguments)],
            cwd=self.project, env=env, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
        ) as process:
            try:
                yield process
            finally:
                if process.poll() is None:
                    process.kill()
                process.communicate(timeout=5)

    def done(self, action, work, *arguments):
        with self.start(action, work, *arguments) as process:
            stdout, stderr = process.communicate(timeout=30)
            if process.returncode != 0:
                last = (stderr or stdout).splitlines()[-1:] or ["no child output"]
                message = last[0].replace(str(work.resolve()), "<work>")
                message = message.replace(str(self.project), "<project>")
                raise RuntimeError(f"{action}: child exit {process.returncode}: {message}")
            lines = stdout.splitlines()
            require(lines, f"{action}: child returned no evidence")
            return {"pid": process.pid, "exit_code": process.returncode, "backend": self.backend,
                    "result": json.loads(lines[-1])}


def direct_python(env):
    # The Windows virtual environment executable launches another process.
    # Bypass that redirector but keep CPython's virtual environment identity.
    if sys.platform == "win32" and sys.prefix != sys.base_prefix:
        return sys._base_executable, {**env, "__PYVENV_LAUNCHER__": sys.executable}
    return sys.executable, env


def kill_at(process, boundary):
    process.kill()
    exit_code = process.wait(timeout=5)
    require(exit_code != 0, "fault process did not terminate abnormally")
    return {"pid": process.pid, "exit_code": exit_code, "boundary": boundary}


def readonly(path, *, immutable=False):
    arguments = "?mode=ro&immutable=1" if immutable else "?mode=ro"
    return closing(sqlite3.connect(path.resolve().as_uri() + arguments, uri=True, timeout=3))


def audits(path, *, immutable=False):
    with readonly(path, immutable=immutable) as db:
        return db.execute("SELECT action FROM audit ORDER BY id").fetchall()


def upload(store, data):
    return store.upload({"conversation_id": OWNER, "name": "phase7-probe.txt",
                         "data": base64.b64encode(data).decode("ascii")})


@contextmanager
def attachment_store(work):
    from aios.storage.attachments import AttachmentStore
    from aios.storage.database import RuntimeDatabase

    database = RuntimeDatabase(work / DB_PATH.parent)
    try:
        yield AttachmentStore(work / ATTACHMENTS, database), database
    finally:
        if hasattr(database, "close"):
            database.close()


def attachment_seed(work, data):
    with attachment_store(work) as (store, _):
        row = upload(store, data)
        stored_row, stored_data = store.read(row["id"], OWNER)
        require(stored_data == data, "committed attachment bytes differ")
        require(stored_row["sha256"] == sha256(data).hexdigest(), "incorrect committed attachment digest")
        return row


def inspect_attachment(work, key):
    with attachment_store(work) as (store, database):
        row, data = store.read(key, OWNER)
        require(data == BODY and row["sha256"] == sha256(BODY).hexdigest(),
                "completed attachment became unreadable")
        denied = rejected(lambda: store.read(key, "phase7-sibling-owner"), ValueError)
        return {"owner_denied": denied, "sha256": row["sha256"],
                "ids": sorted(row["id"] for row in database.attachments_for(OWNER))}


def wal_writer(work):
    source = work / "source"
    with attachment_store(source) as (store, db), closing(sqlite3.connect(source / DB_PATH)) as connection:
        connection.execute("PRAGMA wal_autocheckpoint=0")
        connection.execute("PRAGMA synchronous=FULL")
        db.audit(JOB_ID, "phase7-initial", "allow")
        require(connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0,
                "could not establish the pre-WAL control")
        uploaded = upload(store, BODY)
        db.audit(JOB_ID, "phase7-last-committed", "allow")
        emit_ready(work, phase="committed-wal", attachment_id=uploaded["id"])
        deadline = time.monotonic() + 45
        while not (work / "resume-writer").is_file():
            require(time.monotonic() < deadline, "timed out waiting for the backup test")
            time.sleep(0.01)
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            "INSERT INTO audit(job,action,decision,created) VALUES(?,?,?,?)",
            (JOB_ID, "phase7-uncommitted", "allow", time.time()),
        )
        emit_ready(work, phase="uncommitted-write")
        time.sleep(45)
        raise RuntimeError("the writer was not terminated at the uncommitted boundary")


def wal_read(source, attachment_id):
    with attachment_store(source) as (store, database):
        metadata, body = store.read(attachment_id, OWNER)
        require(body == BODY and metadata["sha256"] == sha256(body).hexdigest(),
                "attachment row and body disagree after the WAL was recovered")
        return {"audits": [row["action"] for row in reversed(database.recent_audits())],
                "attachment_id": attachment_id, "body_sha256": metadata["sha256"]}


def read_ready(work, phase):
    marker = work / CAPTURE_FILE
    if marker.is_file():
        receipt = json.loads(marker.read_bytes())
        if receipt["phase"] == phase:
            return receipt
    return None


def sqlite_wal_writer_kill(work, child):
    from backup import BackupError, create_backup, restore_backup

    source = work / "source"
    source.mkdir()
    sync_write(source / "unrelated.txt", SENTINEL)
    with child.start("wal-writer", work) as process:
        ready = wait_for(process, lambda: read_ready(work, "committed-wal"))
        path = source / DB_PATH
        sidecar = path.with_name(path.name + "-wal")
        wal_digest = sha256(sidecar.read_bytes()).hexdigest()
        wal_size = sidecar.stat().st_size
        expected = [("phase7-initial",), ("phase7-last-committed",)]
        require(wal_size > 32, "injected WAL has no frames")
        require(audits(path, immutable=True) == expected[:1],
                "the latest commit was already visible without its WAL")
        require(audits(path) == expected, "live connection did not see its latest commit")
        require_writer_stop = rejected(
            lambda: create_backup(source, work / "busy-backup", recovery_point="busy-control",
                                  writer_state="active"),
            (RuntimeError, ValueError),
        )
        create_backup(source, work / "backup", recovery_point="phase7-frozen-wal",
                      writer_state="frozen")
        restore_backup(work / "backup", work / "restored")
        require(audits(work / "restored" / DB_PATH) == expected,
                "online backup omitted the latest WAL commit")
        attachment = ready["attachment_id"]
        restored = child.done("wal-read", work / "restored", attachment)
        require(restored["result"]["audits"] == [row[0] for row in expected],
                "application read of the restored SQLite backup missed a commit")
        require((work / "restored/unrelated.txt").read_bytes() == SENTINEL,
                "the synchronized file missed the recovery point")
        sync_write(work / "resume-writer", b"proceed")
        pending = wait_for(process, lambda: read_ready(work, "uncommitted-write"))
        require(ready["pid"] == pending["pid"] == process.pid, "writer receipt PID mismatch")
        try:
            create_backup(source, work / "active-writer-output",
                          recovery_point="active-writer-control", writer_state="frozen")
        except BackupError as exc:
            require(exc.issue["kind"] == "writer_not_frozen",
                    "active writer backup failed at an unrelated boundary")
            writer_lock_issue = exc.issue
        else:
            raise RuntimeError("the backup admitted a live SQLite write transaction")
        require(not (work / "active-writer-output").exists(), "a live-writer snapshot was published")
        killed = kill_at(process, "SQLite write applied to an open, uncommitted transaction")
    recovered = child.done("wal-read", source, attachment)
    require(recovered["result"] == restored["result"],
            "new process did not recover exactly the confirmed transactions")
    require((source / "unrelated.txt").read_bytes() == SENTINEL, "source sentinel changed")
    return {"frozen_wal_sha256": wal_digest, "frozen_wal_bytes": wal_size,
            "commits_without_wal": 1, "commits_in_backup": 2, "active_writer_refused": require_writer_stop,
            "writer_lock_issue": writer_lock_issue, "terminated": killed, "reopened": recovered,
            "restored_attachment": restored,
            "confirmed_rows_preserved": 2, "uncommitted_rows_recovered": 0}


def workflow_action(work, resume):
    from runtime.launch import AIOSKernelRuntime

    def append_attempt(name):
        with (work / "side-effects.txt").open("ab") as stream:
            stream.write(name + b"\n")
            stream.flush()
            os.fsync(stream.fileno())

    def confirmed(*_):
        append_attempt(b"confirmed")
        return {"confirmed": 21}

    def effect(*_):
        append_attempt(b"uncertain")
        emit_ready(work, phase="running-effect")
        time.sleep(45)
        raise RuntimeError("the workflow was not terminated inside the running node")

    with AIOSKernelRuntime(storage_root=str(work / "storage")) as kernel:
        engine = kernel.workflow_engine
        tasks = [{"id": "prepare", "handler": confirmed},
                 {"id": "effect", "handler": effect, "depends_on": ["prepare"]}]
        if not resume:
            engine.run_workflow("phase7-workflow", tasks, max_workers=1)
            raise RuntimeError("the crash workflow returned without a process termination")
        saved = engine.load_checkpoint("phase7-workflow")
        try:
            engine.run_workflow("phase7-workflow", tasks, resume=True, max_workers=1)
        except RuntimeError as exc:
            require("reconciliation" in str(exc), "resume blocked for an unrelated reason")
        else:
            raise RuntimeError("resume admitted an uncertain effect")
        return {"reconciliation_required": True, "states": saved["states"],
                "attempts": (work / "side-effects.txt").read_text().splitlines()}


def workflow_running_kill(work, writer, rollback_reader):
    from backup import preflight_direct_rollback

    sync_write(work / "unrelated.txt", SENTINEL)
    directory = work / "storage_checkpoints"
    wal = directory / "phase7-workflow_checkpoint.wal"
    legacy = directory / "phase7-workflow_checkpoint.json"
    states = {"prepare": "succeeded", "effect": "running"}
    with writer.start("workflow-crash", work) as process:
        receipt = wait_for(process, lambda: read_ready(work, "running-effect"))
        require(receipt["pid"] == process.pid, "workflow receipt PID mismatch")
        path = wal if wal.is_file() and wal.stat().st_size else legacy
        checkpoint = path.read_bytes()
        if path == legacy:
            require(json.loads(checkpoint)["states"] == states, "wrong legacy checkpoint states")
        stopped = kill_at(process, "after confirmed node, during a recorded running effect")
    if path == wal:
        decision = preflight_direct_rollback(work)
        require(not decision["allowed"] and any(row["kind"] == "unfolded_workflow_wal"
                                                for row in decision["issues"]),
                "R6 preflight allowed an unfolded native WAL")
        readers = (writer,)
    else:
        decision = None
        readers = (writer, rollback_reader)
    reopened = [reader.done("workflow-read", work) for reader in readers]
    for receipt in reopened:
        require(receipt["result"]["states"] == states, "wrong recovered checkpoint states")
        require(receipt["result"]["attempts"] == ["confirmed", "uncertain"],
                "the completed or uncertain effect was repeated")
    require(path.read_bytes() == checkpoint, "resume mutated the recovery checkpoint")
    require((work / "unrelated.txt").read_bytes() == SENTINEL, "workflow sentinel changed")
    return {"terminated": stopped, "reopened": reopened,
            "checkpoint_sha256": sha256(checkpoint).hexdigest(), "effect_count": 1,
            "repeated_effects": 0, "r6_wal_preflight": decision}


def seed_corruption_source(work):
    from aios.tool import engineering
    from runtime.launch import AIOSKernelRuntime
    from runtime.web import NativeConsole

    with AIOSKernelRuntime(storage_root=str(work / "storage")) as kernel:
        console = NativeConsole(kernel, work / "jobs")
        try:
            row = upload(console.attachments, BODY)
            chat = console.conversations.store
            chat.intent(CHAT_ID, "phase7-fault-request", "合成会话")
            chat.update(CHAT_ID, "phase7-fault-request", status="completed", answer="已确认")
            source = engineering.manifest("pricing", include_reference=True)["reference_fix"]
            checked = engineering.run_check(source, "pricing")
            require(checked["success"], "control source did not pass its own fixture tests")
            raw, artifact = engineering.build_delivery_zip_bytes(checked, JOB_ID)
            job = {
                "id": JOB_ID, "preset": "engineering", "policy": "native_drf",
                "status": "succeeded", "created": time.time(), "states": {},
                "attempts": {}, "events": [],
                "engineering": {"accepted": True, "artifact": artifact,
                                "source_sha256": checked["source_sha256"], "multi_file": False},
            }
            (console.root / f"{JOB_ID}_delivery.zip").write_bytes(raw)
            console.save(job)
            require(chat.read(CHAT_ID)["turns"][0]["request_id"] == "phase7-fault-request",
                    "valid conversation fixture was not visible")
            return {"attachment_id": row["id"], "zip_sha256": artifact["zip_sha256"],
                    "source_sha256": checked["source_sha256"]}
        finally:
            console.close()


def check_corruption_source(work, key, fault="none"):
    from runtime.launch import AIOSKernelRuntime
    from runtime.web import NativeConsole

    with AIOSKernelRuntime(storage_root=str(work / "storage")) as kernel:
        console = NativeConsole(kernel, work / "jobs")
        try:
            if fault == "attachment":
                result = rejected(lambda: console.attachments.read(key, OWNER), ValueError)
            elif fault == "zip":
                result = rejected(lambda: console.download_zip(JOB_ID), ValueError)
            elif fault == "json":
                result = rejected(lambda: console.conversations.store.read(CHAT_ID), ValueError)
            else:
                _, data = console.attachments.read(key, OWNER)
                require(data == BODY, "valid attachment was not restored")
                require(console.conversations.store.read(CHAT_ID)["id"] == CHAT_ID,
                        "valid conversation was not restored")
                raw = console.download_zip(JOB_ID)
                return {"attachment_sha256": sha256(data).hexdigest(), "zip_sha256": sha256(raw).hexdigest(),
                        "sibling_owner_denied": rejected(
                            lambda: console.attachments.read(key, "phase7-sibling-owner"), ValueError)}
            return {"refused": result}
        finally:
            console.close()


def corrupt_byte(path):
    payload = path.read_bytes()
    require(bool(payload), "cannot flip a byte of an empty fixture")
    path.write_bytes(bytes([payload[0] ^ 1]) + payload[1:])


def prepare_corruption(work, writer, reader):
    from backup import create_backup, restore_backup

    source = work / "source"
    source.mkdir()
    seed = writer.done("corruption-seed", source)["result"]
    sync_write(source / "unrelated.txt", SENTINEL)
    key = seed["attachment_id"]
    backup = work / "backup"
    create_backup(source, backup, recovery_point="phase7-corruption-control")
    clean = work / "clean-output"
    restore_backup(backup, clean)
    control = reader.done("corruption-read", clean, key)["result"]
    require(control["zip_sha256"] == seed["zip_sha256"] and control["sibling_owner_denied"],
            "backup control did not produce a valid ZIP and required attachment isolation")
    return backup, clean, key, control


def backup_corruption(work, backup, *_controls):
    from backup import BackupError, MANIFEST, restore_backup

    baseline = fingerprint(backup)
    damaged = work / "damaged-backup"
    shutil.copytree(backup, damaged)
    corrupt_byte(damaged / "data/unrelated.txt")
    try:
        restore_backup(damaged, work / "damaged-output")
    except BackupError as exc:
        require(exc.issue["kind"] == "backup_sha256" and exc.issue["path"] == "unrelated.txt",
                "restore rejected the damaged backup at an unrelated boundary")
        refusal = exc.issue
    else:
        raise RuntimeError("damaged backup became public")
    require(not (work / "damaged-output").exists(), "invalid backup became public")
    require(fingerprint(backup) == baseline, "damage changed the valid backup")
    return {"bit_flip_rejected": refusal, "destination_unpublished": True,
            "manifest_sha256": baseline[MANIFEST], "healthy_control_passed": True}


def source_corruption(work, backup, _clean, key, control, reader):
    from backup import preflight_direct_rollback, restore_backup

    baseline = fingerprint(backup)
    damaged_files = {
        "attachment": ATTACHMENTS / f"{key}.bin",
        "zip": Path("jobs") / f"{JOB_ID}_delivery.zip",
        "json": Path("conversations") / f"{CHAT_ID}.json",
    }
    outcomes = {}
    for case, path in damaged_files.items():
        clone = work / f"pipeline-{case}"
        restore_backup(backup, clone)
        known_good = sha256((clone / path).read_bytes()).hexdigest()
        (clone / path).write_bytes(b"{" if case == "json" else b"x")
        modified = sha256((clone / path).read_bytes()).hexdigest()
        require(known_good != modified, "fault did not alter the intended file")
        verdict = preflight_direct_rollback(clone)
        require(not verdict["allowed"], f"direct-rollback preflight accepted damaged {case}")
        require(any(issue["path"] == path.as_posix() for issue in verdict["issues"]),
                f"preflight did not identify the damaged {case} path")
        probe = reader.done("corruption-read", clone, key, case)
        require(probe["result"]["refused"], f"runtime read accepted damaged {case}")
        require((clone / "unrelated.txt").read_bytes() == SENTINEL, "damage touched an unrelated file")
        outcomes[case] = {"path": path.as_posix(), "sha256_before": known_good,
                          "sha256_damaged": modified, "runtime": probe,
                          "preflight_issues": verdict["issues"]}
    require(fingerprint(backup) == baseline, "negative checks changed the good backup")
    return {"individual_rejections": outcomes, "healthy_controls": control}


def restore_stage_kill(work, backup, clean, key, control, writer, reader):
    from backup import restore_backup

    known_good_state = fingerprint(clean)
    stage = work / "stage-control"
    stage.mkdir()
    with writer.start("restore-stage", stage, backup, work / "interrupted-output") as process:
        ready = wait_for(process, lambda: read_ready(stage, "before-publication"))
        require(ready["pid"] == process.pid, "restore receipt PID mismatch")
        require(not (work / "interrupted-output").exists(), "staging published too soon")
        stopped = kill_at(process, "staging verified, before publication")
    require(not (work / "interrupted-output").exists(), "half-restored data became public")
    require(fingerprint(clean) == known_good_state, "restore crash modified known-good data")
    retry = work / "fresh-restore"
    restore_backup(backup, retry)
    require(reader.done("corruption-read", retry, key)["result"] == control,
            "fresh restore following the interruption differs from the control")
    return {"terminated": stopped, "destination_unpublished": True,
            "staging_was_present": ready["staging_was_present"],
            "known_good_unchanged": True, "retry_verified": True}


def direct_rollback_incompatible_wal(work, backup, clean, *_controls):
    from backup import preflight_direct_rollback, restore_backup

    guard = work / "incompatible-checkpoint"
    restore_backup(backup, guard)
    checkpoint = guard / "storage_checkpoints/phase7_boundary_checkpoint.wal"
    checkpoint.parent.mkdir(exist_ok=True)
    sync_write(checkpoint, b'{"format":2,"state":"running","node":"synthetic_phase7_boundary"}\n')
    before = fingerprint(guard)
    verdict = preflight_direct_rollback(guard)
    require(not verdict["allowed"], "direct rollback admitted an unfinished newer checkpoint WAL")
    require(any(issue["path"] == checkpoint.relative_to(guard).as_posix() for issue in verdict["issues"]),
            "direct rollback did not identify the WAL")
    require(before == fingerprint(guard), "direct rollback preflight modified recovery materials")
    require(preflight_direct_rollback(clean)["allowed"], "direct rollback rejected the valid control")
    return {"preflight_issues": verdict["issues"], "recovery_materials_unchanged": True,
            "healthy_control_allowed": True}


def attachment_sql_failure(work, child):
    saved = child.done("attachment-seed", work)["result"]["id"]
    before = fingerprint(work / ATTACHMENTS)
    with closing(sqlite3.connect(work / DB_PATH)) as db, db:
        db.execute(
            "CREATE TRIGGER phase7_abort BEFORE INSERT ON attachments "
            "BEGIN SELECT RAISE(ABORT, 'phase7 injected database refusal'); END"
        )
    receipt = child.done("attachment-reject", work, saved)
    require(fingerprint(work / ATTACHMENTS) == before, "failed metadata publication left a file")
    require(receipt["result"]["ids"] == [saved], "failed metadata publication left a row")
    with closing(sqlite3.connect(work / DB_PATH)) as db, db:
        db.execute("DROP TRIGGER phase7_abort")
    succeeding = child.done("attachment-seed", work)["result"]["id"]
    require(succeeding != saved, "post-error upload did not create a new attachment")
    return {"injected_db_error": receipt, "body_fingerprints_before_and_after": before,
            "post_error_upload_id": succeeding}


def attachment_reject(work, known):
    with attachment_store(work) as (store, database):
        try:
            upload(store, INFLIGHT_BODY)
        except (ValueError, sqlite3.IntegrityError) as exc:
            require("phase7 injected database refusal" in str(exc), "upload failed before the injected SQL error")
        else:
            raise RuntimeError("upload succeeded during the injected SQL refusal")
        row, data = store.read(known, OWNER)
        require(data == BODY and row["sha256"] == sha256(BODY).hexdigest(),
                "failed insert damaged an already committed attachment")
        return {"rejected": True, "ids": sorted(row["id"] for row in database.attachments_for(OWNER))}


def native_attachment_kill(work, child):
    known = child.done("attachment-seed", work)["result"]["id"]
    root = work / ATTACHMENTS
    first = root / f"{known}.bin"
    sentinel = root / "unmarked.bin"
    sync_write(sentinel, SENTINEL)
    with closing(sqlite3.connect(work / DB_PATH)) as db, db:
        db.execute(
            "CREATE TRIGGER phase7_hold BEFORE INSERT ON attachments BEGIN "
            "SELECT sum(n) FROM (WITH RECURSIVE steps(n) AS "
            "(VALUES(1) UNION ALL SELECT n+1 FROM steps WHERE n<50000000) SELECT n FROM steps); END"
        )

    def observe_boundary():
        for marker in root.glob(".aios-upload-*"):
            identity = marker.name.removeprefix(".aios-upload-")
            body = root / f"{identity}.bin"
            if marker.read_bytes() != ATTACHMENT_MARKER or not body.is_file():
                continue
            if body.read_bytes() == INFLIGHT_BODY:
                return identity
        return None

    with child.start("attachment-crash", work) as process:
        abandoned = wait_for(process, observe_boundary)
        require(abandoned != known, "in-flight attachment reused a committed ID")
        stopped = kill_at(process, "native upload body and marker visible during delayed SQLite insert")
    with closing(sqlite3.connect(work / DB_PATH)) as db, db:
        require(db.execute("SELECT count(*) FROM attachments WHERE id=?", (abandoned,)).fetchone() == (0,),
                "attached row committed before termination")
        db.execute("DROP TRIGGER phase7_hold")
    stopped["abandoned_row_count"] = 0
    # Model a stale marker left after an earlier successful commit.
    sync_write(root / f".aios-upload-{known}", ATTACHMENT_MARKER)
    before = fingerprint(root)
    require(f"{abandoned}.bin" in before and f".aios-upload-{abandoned}" in before,
            "child termination left no recoverable marked orphan")
    reopened = [child.done("attachment-inspect", work, known) for _ in range(2)]
    require(all(row["result"]["ids"] == [known] and row["result"]["owner_denied"] for row in reopened),
            "native recovery changed a known row or attachment owner")
    after = fingerprint(root)
    require(after == {first.name: before[first.name], sentinel.name: before[sentinel.name]},
            "native recovery did not remove exactly the unconfirmed marked upload")
    return {"terminated": stopped, "uncommitted_id": abandoned, "committed_id": known,
            "before_recovery": before, "after_two_reopens": after, "reopened": reopened}


def run_faults(*, work, r6_root, current_root, backend, native_site=None):
    """Return independently scored fault cells. The caller records the evidence."""
    work.mkdir(parents=True)
    current = FaultProcesses(current_root, backend, native_site)
    old = FaultProcesses(r6_root, "python", None)
    report = {}
    checks = {
        "sqlite_wal_writer_kill": lambda folder: sqlite_wal_writer_kill(folder, current),
        "workflow_running_kill": lambda folder: workflow_running_kill(folder, current, old),
        "attachment_sqlite_failure": lambda folder: attachment_sql_failure(folder, current),
    }
    if backend == "rust":
        checks["native_attachment_kill"] = lambda folder: native_attachment_kill(folder, current)
    else:
        report["native_attachment_kill"] = {"status": "blocked",
                                            "details": {"reason": "requires the Phase 1 Rust attachment backend"}}
    def run_cell(name, check, *args):
        started = time.monotonic()
        try:
            report[name] = {"status": "pass", "details": check(*args)}
        except (OSError, RuntimeError, ValueError, KeyError, ImportError, sqlite3.Error,
                subprocess.SubprocessError) as exc:
            report[name] = {"status": "fail",
                            "details": {"reason": str(exc).replace(str(work.resolve()), "<work>")}}
        report[name]["seconds"] = round(time.monotonic() - started, 6)

    for name, check in checks.items():
        folder = work / name
        folder.mkdir()
        run_cell(name, check, folder)

    folder = work / "corruption"
    folder.mkdir()
    run_cell("corruption_control", prepare_corruption, folder, current, old)
    corruption = report["corruption_control"]
    operations = (
        (backup_corruption, ()), (source_corruption, (old,)),
        (restore_stage_kill, (current, old)), (direct_rollback_incompatible_wal, ()),
    )
    if corruption["status"] == "pass":
        controls = corruption["details"]
        corruption["details"] = controls[-1]
        for operation, arguments in operations:
            run_cell(operation.__name__, operation, folder, *controls, *arguments)
    else:
        for operation, _ in operations:
            report[operation.__name__] = {"status": "blocked",
                                          "details": {"reason": "Valid recovery control could not be restored"}}
    return report


def main():
    parser = argparse.ArgumentParser(description="Run one internal Phase 7 fault subprocess")
    parser.add_argument("action")
    parser.add_argument("project", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("parameters", nargs="*")
    args = parser.parse_args()
    sys.path.insert(0, str(args.project.resolve()))
    work = args.work

    def restore_stage(backup, target):
        from backup import restore_backup

        def interrupt(stage):
            emit_ready(work, phase="before-publication", staging_was_present=stage.is_dir())
            time.sleep(45)
            raise RuntimeError("staging process was not terminated")

        restore_backup(Path(backup), Path(target), stage_hook=interrupt)

    actions = {
        "wal-writer": lambda: wal_writer(work),
        "wal-read": lambda: wal_read(work, *args.parameters),
        "workflow-crash": lambda: workflow_action(work, False),
        "workflow-read": lambda: workflow_action(work, True),
        "corruption-seed": lambda: seed_corruption_source(work),
        "corruption-read": lambda: check_corruption_source(work, *args.parameters),
        "restore-stage": lambda: restore_stage(*args.parameters),
        "attachment-seed": lambda: attachment_seed(work, BODY),
        "attachment-crash": lambda: attachment_seed(work, INFLIGHT_BODY),
        "attachment-inspect": lambda: inspect_attachment(work, *args.parameters),
        "attachment-reject": lambda: attachment_reject(work, *args.parameters),
    }
    if args.action not in actions:
        parser.error("unknown internal fault action")
    result = actions[args.action]()
    print(json.dumps(result, ensure_ascii=True, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
