#!/usr/bin/env python3
"""Priority 4 verification: Round-2 & delivery WAL 6-point injected interruption and resume on real aiosd."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent / "nn"))
from publication_watch import PublicationWatch, publication_counts

PRICING_BUGGY_VALID_AST = """def line_total_cents(unit_cents, quantity, discount_pct):
    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:
        raise ValueError("invalid")
    return (unit_cents * quantity * (100 - discount_pct)) // 100

def shipping_cents(subtotal_cents):
    if subtotal_cents < 0:
        raise ValueError("invalid")
    return 0 if subtotal_cents > 5000 else 599

def refund_cents(paid_cents, returned_qty, total_qty):
    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:
        raise ValueError("invalid")
    return (paid_cents * returned_qty) // total_qty
"""

PRICING_FIXED = """def line_total_cents(unit_cents, quantity, discount_pct):
    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:
        raise ValueError("invalid")
    return (unit_cents * quantity * (100 - discount_pct)) // 100

def shipping_cents(subtotal_cents):
    if subtotal_cents < 0:
        raise ValueError("invalid")
    if subtotal_cents >= 5000:
        return 0
    return 599

def refund_cents(paid_cents, returned_qty, total_qty):
    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:
        raise ValueError("invalid")
    return (paid_cents * returned_qty) // total_qty
"""


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class MockTwoRoundServer:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls = 0
        self.port = free_port()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                with outer.lock:
                    outer.calls += 1
                    idx = outer.calls
                src = PRICING_BUGGY_VALID_AST if idx == 1 else PRICING_FIXED
                payload = {
                    "id": f"mock-{idx}",
                    "model": "deepseek-chat",
                    "choices": [{
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": json.dumps({"source": src})},
                    }],
                    "usage": {"prompt_tokens": 200, "completion_tokens": 90, "total_tokens": 290},
                }
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


def http_json(port: int, method: str, path: str, body=None, csrf: str = ""):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    headers = {}
    raw = None
    if body is not None:
        raw = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if csrf:
        headers["X-AgentRT-CSRF"] = csrf
    conn.request(method, path, body=raw, headers=headers)
    resp = conn.getresponse()
    data = resp.read()
    conn.close()
    return resp.status, json.loads(data.decode("utf-8")) if resp.getheader("Content-Type", "").startswith("application/json") else data


def start_aiosd(
    *,
    aiosd_bin: Path,
    model_bin: Path,
    worker_bin: Path,
    source_root: Path,
    py_bin: Path,
    data_dir: Path,
    cgroup_root: Path,
    nn_oneshot: bool = False,
    fault_point: str | None = None,
    fault_dir: Path | None = None,
):
    port = free_port()
    env = {
        "PATH": "/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "AIOS_BACKEND": "rust",
        "AIOS_ENGINEERING_ONLINE": "1",
        "AIOS_ENGINEERING_PYTHON": str(py_bin),
        "AIOS_ENGINEERING_ROOT": str(source_root),
        "AIOS_WORKER_BIN": str(worker_bin),
        "AIOS_MODEL_SERVICE_BIN": str(model_bin),
    }
    if os.environ.get("AIOS_NN_DISABLE"):
        env["AIOS_NN_DISABLE"] = os.environ["AIOS_NN_DISABLE"]
    if os.environ.get("AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS") == "1":
        env["AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS"] = "1"
    if nn_oneshot:
        import sysconfig
        if py_bin.resolve() != Path(sys.executable).resolve():
            raise ValueError("NN recovery requires the running interpreter")
        library = Path(sysconfig.get_config_var("LIBDIR")) / sysconfig.get_config_var("LDLIBRARY")
        env.update(AIOS_NN_ONESHOT="both", AIOS_NN_LIBPYTHON=str(library.resolve(strict=True)))
    if fault_point:
        env["AIOS_TEST_FAULT_POINT"] = fault_point
    if fault_dir:
        env["AIOS_TEST_FAULT_ONCE_DIR"] = str(fault_dir)
    proc = subprocess.Popen(
        [str(aiosd_bin), "--port", str(port), "--data-dir", str(data_dir), "--cgroup-root", str(cgroup_root)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    deadline = time.monotonic() + 15.0
    csrf = None
    while time.monotonic() < deadline:
        try:
            st, body = http_json(port, "GET", "/api/status")
            if st == 200:
                csrf = body["csrf"]
                break
        except Exception:
            time.sleep(0.1)
    assert csrf is not None, "aiosd failed to start"
    return proc, port, csrf


def wait_job(port: int, jid: str, timeout_s: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        st, body = http_json(port, "GET", f"/api/jobs/{jid}")
        if st == 200 and body.get("status") in ("succeeded", "failed", "interrupted"):
            return body
        time.sleep(0.05)
    raise RuntimeError(f"Timed out waiting for job {jid}")


def stop_proc(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def verify_point(point: str, args, evidence: dict | None = None) -> dict:
    if evidence is None:
        evidence = {}
    mock = MockTwoRoundServer()
    try:
        with tempfile.TemporaryDirectory() as td, ExitStack() as watches:
            td_path = Path(td)
            data_dir = td_path / "data"
            data_dir.mkdir(parents=True, exist_ok=True)
            fault_dir = td_path / "faults"

            jobs = data_dir / "jobs"
            jobs.mkdir()
            watch = watches.enter_context(PublicationWatch(jobs))

            # Phase 1: submit and trigger fault injection
            proc, port, csrf = start_aiosd(
                aiosd_bin=args.aiosd,
                model_bin=args.model_service,
                worker_bin=args.worker,
                source_root=args.source_root,
                py_bin=args.python,
                data_dir=data_dir,
                cgroup_root=args.cgroup_root,
                nn_oneshot=args.nn_oneshot,
                fault_point=point,
                fault_dir=fault_dir,
            )
            try:
                st, save_res = http_json(port, "POST", "/api/model-profiles/save", {
                    "id": "mock_r2",
                    "label": "Mock R2",
                    "provider": "vllm",
                    "model": "deepseek-chat",
                    "key": "synth-valid-key-1234567890",
                    "base_url": f"http://127.0.0.1:{mock.port}/v1",
                }, csrf=csrf)
                assert st == 200, f"save failed: {st} {save_res}"
                st, sel_res = http_json(port, "POST", "/api/model-profiles/select", {"id": "mock_r2"}, csrf=csrf)
                assert st == 200, f"select failed: {st} {sel_res}"
                st, sub = http_json(port, "POST", "/api/jobs", {
                    "preset": "engineering",
                    "project": "pricing",
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "model_budget": {"calls": 2, "output_tokens": 2048},
                    "workers": 2,
                }, csrf=csrf)
                assert st == 200, sub
                jid = sub["id"]
                evidence["job_id"] = jid
                interrupted = wait_job(port, jid)
                assert interrupted["status"] == "interrupted", f"{point} did not interrupt: {interrupted}"
                delivery = data_dir / "jobs" / f"{jid}_delivery.zip"
                delivery_exists_before_resume = delivery.is_file()
                published = point in {"after_publish_zip", "before_final_state"}
                assert delivery_exists_before_resume == published, f"{point}: wrong ZIP publication state"
                if published:
                    before_sha = hashlib.sha256(delivery.read_bytes()).hexdigest()
                    before_stat = delivery.stat()
                    assert http_json(port, "GET", f"/api/jobs/{jid}/download")[0] == 409
                if point in {"after_publication_intent", "after_publish_zip", "before_final_state"}:
                    ledger = json.loads((data_dir / "jobs" / f"{jid}_round_two.wal").read_bytes())
                    assert ledger["phase"] == "publication_ready"
                    assert ledger["artifact"]["zip_unpacked_test_passed"] is True
                    assert ledger["artifact"]["zip_worker_reclaimed"] is True
                    if published:
                        assert ledger["artifact"]["zip_sha256"] == before_sha
                calls_at_interrupt = mock.calls
                assert calls_at_interrupt == 2, f"{point}: expected 2 model calls before fault, got {calls_at_interrupt}"
            finally:
                stop_proc(proc)
                before = evidence["before_restart_publication"] = watch.snapshot()

            counts, mutations = publication_counts(before)
            assert not before["watch_loss"] and not mutations, before
            assert counts == ({jid: 1} if published else {}), before
            assert set(before["files"]) == ({jid} if published else set()), before

            # Phase 2: clean restart without fault, resume interrupted job
            proc2, port2, csrf2 = start_aiosd(
                aiosd_bin=args.aiosd,
                model_bin=args.model_service,
                worker_bin=args.worker,
                source_root=args.source_root,
                py_bin=args.python,
                data_dir=data_dir,
                cgroup_root=args.cgroup_root,
                nn_oneshot=args.nn_oneshot,
            )
            try:
                st, save_res2 = http_json(port2, "POST", "/api/model-profiles/save", {
                    "id": "mock_r2",
                    "label": "Mock R2",
                    "provider": "vllm",
                    "model": "deepseek-chat",
                    "key": "synth-valid-key-1234567890",
                    "base_url": f"http://127.0.0.1:{mock.port}/v1",
                }, csrf=csrf2)
                assert st == 200, f"save2 failed: {st} {save_res2}"
                st, sel_res2 = http_json(port2, "POST", "/api/model-profiles/select", {"id": "mock_r2"}, csrf=csrf2)
                assert st == 200, f"select2 failed: {st} {sel_res2}"
                st, res_sub = http_json(port2, "POST", "/api/jobs", {
                    "preset": "engineering",
                    "project": "pricing",
                    "deterministic_stub": False,
                    "allow_repair_round_2": True,
                    "model_budget": {"calls": 2, "output_tokens": 2048},
                    "workers": 2,
                    "resume_job_id": jid,
                }, csrf=csrf2)
                assert st == 200 and res_sub["id"] == jid, res_sub
                final = wait_job(port2, jid)
                assert final["status"] == "succeeded", f"{point} resume failed: {final}"
                assert final["model_calls"] == 2
                assert mock.calls == 2, f"{point}: REPLAY LEAK! mock calls={mock.calls}"
                assert final["wal_recovery"]["resumed"] is True
                assert final["wal_recovery"]["zip_publish_count"] == (0 if published else 1)
                action = final["wal_recovery"].get("zip_publication")
                if action is not None:  # legacy baselines only have zip_publish_count
                    assert action == ("reused" if published else "created"), action
                if published:
                    assert "publish_delivery" in final["wal_recovery"]["reused_nodes"]
                    after_stat = delivery.stat()
                    assert (before_stat.st_ino, before_stat.st_mtime_ns) == (after_stat.st_ino, after_stat.st_mtime_ns)
                    assert hashlib.sha256(delivery.read_bytes()).hexdigest() == before_sha
                assert "patch_round_2" in final["wal_recovery"]["reused_nodes"]
                if point != "after_patch_round_2":
                    assert "verify_round_2" in final["wal_recovery"]["reused_nodes"]

                st, zbytes = http_json(port2, "GET", f"/api/jobs/{jid}/download")
                assert st == 200 and isinstance(zbytes, (bytes, bytearray))
                zip_sha = hashlib.sha256(zbytes).hexdigest()
                assert zip_sha == final["engineering"]["artifact"]["zip_sha256"]
                if args.nn_oneshot:
                    archive = final["engineering"]["artifact"]
                    assert archive["zip_worker_spawn"] == "ZygoteOneShot"
                    assert archive["zip_executor"] == {"pid": 1, "ppid": 0}
                    assert archive["zip_worker_reclaimed"] is True
                    evidence["zip_worker_spawn"] = archive["zip_worker_spawn"]
                    evidence["zip_executor"] = archive["zip_executor"]
                assert zip_sha == hashlib.sha256(delivery.read_bytes()).hexdigest()
                assert len(list((data_dir / "jobs").glob(f"{jid}*_delivery.zip"))) == 1
                with tempfile.TemporaryDirectory() as udir:
                    with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
                        zf.extractall(udir)
                    up = subprocess.run(
                        [str(args.python), "-X", "utf8", "-m", "unittest", "discover", "-s", str(Path(udir) / "tests"), "-v"],
                        cwd=udir, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(Path(udir) / "src")},
                        capture_output=True, text=True, timeout=15,
                    )
                    assert up.returncode == 0, up.stderr
                # Close writers before sampling the whole two-process history.
                stop_proc(proc2)
                after = evidence["after_restart_publication"] = watch.snapshot()
                counts, mutations = publication_counts(after)
                assert not after["watch_loss"] and not mutations, after
                assert dict(counts) == {jid: 1} and set(after["files"]) == {jid}, after
                assert after["files"][jid]["sha256"] == zip_sha
                if published:
                    assert before["files"] == after["files"], "published ZIP replaced on resume"
                assert mock.calls == calls_at_interrupt
                return {
                    "fault_point": point,
                    "job_id": jid,
                    "calls_at_interrupt": calls_at_interrupt,
                    "total_provider_calls_after_resume": mock.calls,
                    "reported_model_calls": final["model_calls"],
                    "zip_publish_count": final["wal_recovery"]["zip_publish_count"],
                    "reused_nodes": final["wal_recovery"]["reused_nodes"],
                    "unique_publications": counts[jid],
                    **evidence,
                    "runtime_publication_action": action,
                    "zip_sha256": zip_sha,
                    "previous_zip_sha256": before_sha if published else None,
                    "previous_inode": before_stat.st_ino if published else None,
                    "final_inode": delivery.stat().st_ino,
                    "delivery_exists_before_resume": delivery_exists_before_resume,
                    "unpacked_unittest_ok": True,
                    "zip_bytes": len(zbytes),
                    "passed": True,
                }
            finally:
                if proc2.poll() is None:
                    stop_proc(proc2)
                if "after_restart_publication" not in evidence:
                    evidence["after_restart_publication"] = watch.snapshot()
    finally:
        mock.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--aiosd", type=Path, required=True)
    parser.add_argument("--model-service", type=Path, required=True)
    parser.add_argument("--worker", type=Path, required=True)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--cgroup-root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--nn-oneshot", action="store_true", help="Exercise both NN one-shot templates")
    args = parser.parse_args()

    if not __debug__:
        parser.error("verification requires enabled Python assertions")
    results = []
    for point in (
        "after_patch_round_2", "after_verify_round_2", "before_publish_zip",
        "after_publication_intent", "after_publish_zip", "before_final_state",
    ):
        evidence = {}
        try:
            results.append(verify_point(point, args, evidence))
        except Exception as exc:
            traceback.print_exc()
            results.append({"fault_point": point, "passed": False, **evidence,
                            "error": f"{type(exc).__name__}: {exc}"})

    report = {
        "schema": "aios.r64_opt.wal_crash_recovery.v1",
        "passed": all(r["passed"] for r in results),
        "points": results,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    label = "OK" if report["passed"] else "FAILED"
    print(f"WAL_CRASH_RECOVERY_{label}:", json.dumps(report, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
