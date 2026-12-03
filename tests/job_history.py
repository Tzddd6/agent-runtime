"""Verify console retention and durable cleanup against the Python console rule."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import urlopen

from compare_python import rpc, rust_server
from web_replay import wait_finished
from runtime.launch import AIOSKernelRuntime
from runtime.web import NativeConsole


def expect_missing(address, path):
    try:
        rpc(address, path)
    except HTTPError as error:
        assert error.code == 404, (path, error.code)
        error.close()
    else:
        raise AssertionError(f"retired job is still visible at {path}")


def python_retention(root, jobs, new_job):
    with AIOSKernelRuntime(storage_root=str(root / "storage")) as kernel:
        console = NativeConsole(kernel, root / "jobs")
        try:
            for job in jobs:
                console.save(job)
                console.jobs[job["id"]] = job.copy()
            console.prune_jobs()
            assert len(console.jobs) == 21
            console.jobs[new_job["id"]] = {**new_job, "status": "running"}
            console.prune_jobs()
            after_submit = set(console.jobs)
            console.jobs[new_job["id"]]["status"] = new_job["status"]
            console.pin_job(jobs[0]["id"], False)
            return after_submit, set(console.jobs)
        finally:
            console.close()


def main():
    with TemporaryDirectory() as directory:
        base = Path(directory)
        root = base / "rust"
        with rust_server(root) as address:
            finished = rpc(address, "/api/jobs", {
                "preset": "engineering", "project": "pricing", "deterministic_stub": True,
            })["id"]
            ready = wait_finished(address, finished)
            assert ready["status"] == "succeeded" and ready["engineering"]["accepted"], ready
            rpc(address, f"/api/jobs/{finished}/retention", {"pinned": True})
            pending = rpc(address, "/api/jobs", {
                "preset": "engineering", "project": "json_pointer",
                "deterministic_stub": True, "interrupt_verification": True,
            })["id"]
            aborted = wait_finished(address, pending)
            assert aborted["status"] == "interrupted" and aborted["recovery_available"], aborted

        jobs = [
            {"id": finished, "policy": "native_drf", "preset": "engineering", "status": "succeeded",
             "pinned": True, "created": 1},
            {"id": pending, "policy": "native_drf", "preset": "engineering", "status": "interrupted",
             "created": 2},
        ] + [
            {"id": f"fixture{index:02}", "policy": "native_drf", "preset": "document",
             "status": "succeeded", "created": index + 3}
            for index in range(19)
        ]
        with closing(sqlite3.connect(root / "jobs.sqlite3")) as db, db:
            for job in jobs[:2]:
                db.execute("UPDATE jobs SET created=? WHERE id=?", (job["created"], job["id"]))
            db.executemany("INSERT INTO jobs(id,preset,policy,status,created,detail) VALUES(?,?,?,?,?,'{}')",
                           [(j["id"], j["preset"], j["policy"], j["status"], j["created"]) for j in jobs[2:]])
            db.execute("ALTER TABLE jobs DROP COLUMN retiring")
        holder = json.dumps(["workflow", pending], separators=(",", ":"))
        with closing(sqlite3.connect(root / "contexts.sqlite3")) as db, db:
            shared = db.execute("SELECT id FROM context_holders WHERE holder=? ORDER BY id LIMIT 1", (holder,)).fetchone()[0]
            old_owner = aborted["engineering_job_id"]
            assert db.execute("SELECT count(*) FROM readers WHERE id=? AND reader LIKE ?", (shared, f"{old_owner}-%")).fetchone()[0] > 0
            db.execute("INSERT INTO context_holders VALUES(?,?)", (shared, "another-scope"))
            db.execute("INSERT INTO readers VALUES(?,?)", (shared, "another-reader"))

        with rust_server(root) as address:
            initial = rpc(address, "/api/jobs")["jobs"]
            assert len(initial) == 21 and sum(job["pinned"] for job in initial) == 1
            with urlopen(address + f"/api/jobs/{finished}/download", timeout=5) as response:
                assert response.read(2) == b"PK"
            new = rpc(address, "/api/jobs", {"preset": "dynamic"})["id"]
            expect_missing(address, f"/api/jobs/{pending}")
            expect_missing(address, f"/api/jobs/{pending}/events")
            after_submit = {job["id"] for job in rpc(address, "/api/jobs")["jobs"]}
            new_job = wait_finished(address, new)
            checkpoint_directory = root / "python-checkpoints"
            outside = base / "outside-state"
            outside.mkdir()
            sentinel = outside / f"{finished}.json"
            sentinel.write_text("unrelated state", encoding="utf-8")
            checkpoint_directory.symlink_to(outside, target_is_directory=True)
            rpc(address, f"/api/jobs/{finished}/retention", {"pinned": False})
            after_unpin = {job["id"] for job in rpc(address, "/api/jobs")["jobs"]}
            assert (after_submit, after_unpin) == python_retention(base / "python", jobs, new_job)
            expect_missing(address, f"/api/jobs/{finished}/download")
            expect_missing(address, f"/api/jobs/{ready['engineering_job_id']}/download")
            assert sentinel.read_text(encoding="utf-8") == "unrelated state"
            with closing(sqlite3.connect(root / "jobs.sqlite3")) as db:
                assert db.execute("SELECT retiring FROM jobs WHERE id=?", (finished,)).fetchone() == (1,)
            checkpoint_directory.unlink()
            checkpoint_directory.mkdir()
            pending_cleanup = checkpoint_directory / f"{finished}.json"
            pending_cleanup.write_text("old checkpoint", encoding="utf-8")
            history = rpc(address, f"/api/chat/conversations/{ready['conversation_id']}")
            assert any(turn["request_id"] == finished and turn["status"] == "succeeded" for turn in history["turns"])
            reader = rpc(address, "/core/ipc/another-reader/issue-token", {})["token"]
            assert rpc(address, "/core/ipc/another-reader/read-context",
                       {"ctx_id": shared, "token": reader})["ctx_id"] == shared

        with rust_server(root) as address:
            assert {job["id"] for job in rpc(address, "/api/jobs")["jobs"]} == after_unpin
            expect_missing(address, f"/api/jobs/{ready['engineering_job_id']}/download")
        assert not pending_cleanup.exists() and sentinel.read_text(encoding="utf-8") == "unrelated state"
        with closing(sqlite3.connect(root / "jobs.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM jobs").fetchone() == (20,)
            assert db.execute("SELECT count(*) FROM job_events WHERE job_id IN (?,?)", (finished, pending)).fetchone() == (0,)
        with closing(sqlite3.connect(root / "chat.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM deliveries").fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM engineering_checkpoints").fetchone() == (0,)
        with closing(sqlite3.connect(root / "engineering" / "workflows.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM workflows WHERE id IN (?,?)", (finished, pending)).fetchone() == (0,)
        with closing(sqlite3.connect(root / "contexts.sqlite3")) as db:
            assert db.execute("SELECT count(*) FROM context_holders WHERE holder=?", (holder,)).fetchone() == (0,)
            assert db.execute("SELECT count(*) FROM readers WHERE id=? AND reader LIKE ?", (shared, f"{old_owner}-%")).fetchone() == (0,)
            assert db.execute("SELECT holder FROM context_holders WHERE id=? AND holder='another-scope'", (shared,)).fetchone()
    print("Python–Rust job retention, pinned ZIPs, interrupted retirement, context leases and restart passed")


if __name__ == "__main__":
    main()
