#!/usr/bin/env python3
"""Verify all 4 merged R6.7 / rust-runtime features end-to-end against compiled aiosd."""
from __future__ import annotations

import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import zipfile


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_json(port: int, method: str, path: str, body=None, csrf: str = ""):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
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
    ct = resp.getheader("Content-Type", "")
    if ct.startswith("application/json"):
        return resp.status, json.loads(data.decode("utf-8"))
    return resp.status, data


def fetch_sse(port: int, path: str, last_event_id: str | None = None) -> tuple[int, list[dict]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
    headers = {}
    if last_event_id is not None:
        headers["Last-Event-ID"] = last_event_id
    conn.request("GET", path, headers=headers)
    resp = conn.getresponse()
    raw = resp.read().decode("utf-8", errors="replace")
    conn.close()
    frames = []
    cur: dict[str, str] = {}
    for line in raw.splitlines():
        if not line:
            if cur:
                frames.append(cur)
                cur = {}
            continue
        if ":" in line:
            k, v = line.split(":", 1)
            cur[k.strip()] = v.lstrip()
    if cur:
        frames.append(cur)
    return resp.status, frames


def test_mcp_stdio(aiosd_bin: Path, worker_bin: Path, cgroup_root: Path) -> dict:
    with tempfile.TemporaryDirectory(prefix="aios_mcp_") as tmp:
        data_dir = Path(tmp) / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        env = {
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "AIOS_WORKER_BIN": str(worker_bin),
        }
        reqs = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "ping"},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "math.calculate", "arguments": {"expression": "(12 + 8) * 3"}}},
            {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "text.stats", "arguments": {"text": "alpha beta\ngamma"}}},
            {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "text.search", "arguments": {"text": "foo\nbar baz\n", "query": "bar"}}},
            {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "json.validate", "arguments": {"text": "{\"ok\":true}"}}},
            {"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "python.syntax", "arguments": {"source": "def f(x):\n    return x + 1\n"}}},
        ]
        stdin_payload = "\n".join(json.dumps(r) for r in reqs) + "\n"
        proc = subprocess.run(
            [str(aiosd_bin), "--mcp", "--data-dir", str(data_dir), "--cgroup-root", str(cgroup_root)],
            input=stdin_payload,
            text=True,
            capture_output=True,
            env=env,
            timeout=30,
        )
        assert proc.returncode == 0, f"mcp failed rc={proc.returncode} stderr={proc.stderr}"
        lines = [json.loads(line) for line in proc.stdout.strip().splitlines() if line.strip()]
        assert len(lines) == 8, f"expected 8 responses, got {len(lines)}: {lines}"
        assert lines[0]["result"]["protocolVersion"] == "2025-11-25"
        assert lines[1]["result"] == {}
        tool_names = [t["name"] for t in lines[2]["result"]["tools"]]
        assert len(tool_names) == 5
        assert lines[3]["result"]["isError"] is False
        assert "60" in lines[3]["result"]["content"][0]["text"]
        assert lines[4]["result"]["isError"] is False
        assert lines[5]["result"]["isError"] is False
        assert lines[6]["result"]["isError"] is False
        assert lines[7]["result"]["isError"] is False
        return {"ok": True, "protocol": lines[0]["result"]["protocolVersion"], "tools": tool_names}


def wait_terminal(port: int, jid: str, timeout_s: float = 45.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        st, body = http_json(port, "GET", f"/api/jobs/{jid}")
        if st == 200 and body.get("status") in ("succeeded", "failed", "expired", "interrupted"):
            return body
        time.sleep(0.1)
    raise TimeoutError(f"job {jid} did not complete in {timeout_s}s")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--aiosd", required=True)
    ap.add_argument("--worker", required=True)
    ap.add_argument("--source-root", required=True)
    ap.add_argument("--python", required=True)
    ap.add_argument("--cgroup-root", required=True)
    ap.add_argument("--output", required=True)
    args = ap.parse_args()

    aiosd_bin = Path(args.aiosd)
    worker_bin = Path(args.worker)
    source_root = Path(args.source_root)
    py_bin = Path(args.python)
    cg_root = Path(args.cgroup_root)

    mcp_res = test_mcp_stdio(aiosd_bin, worker_bin, cg_root)

    with tempfile.TemporaryDirectory(prefix="aios_r67_feat_") as tmp:
        data_dir = Path(tmp) / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        port = free_port()
        env = {
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "AIOS_BACKEND": "rust",
            "AIOS_ENGINEERING_PYTHON": str(py_bin),
            "AIOS_ENGINEERING_ROOT": str(source_root),
            "AIOS_WORKER_BIN": str(worker_bin),
        }
        if os.environ.get("AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS") == "1":
            env["AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS"] = "1"
        proc = subprocess.Popen(
            [str(aiosd_bin), "--port", str(port), "--data-dir", str(data_dir), "--cgroup-root", str(cg_root)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            csrf = None
            for _ in range(100):
                try:
                    st, status_body = http_json(port, "GET", "/api/status")
                    if st == 200:
                        csrf = status_body["csrf"]
                        break
                except Exception:
                    time.sleep(0.1)
            assert csrf is not None, "aiosd failed to become ready"

            st, eco = http_json(port, "GET", "/api/aios/ecosystem")
            assert st == 200 and eco.get("mcp_stdio") == "2025-11-25"

            payload = {
                "preset": "engineering",
                "project": "order_service",
                "deterministic_stub": True,
                "workers": 2,
                "queue": True,
                "request_id": "feat_req_order_1",
                "deadline_ms": 120000,
                "tenant_id": "tenant_alpha",
            }
            st1, body1 = http_json(port, "POST", "/api/jobs", payload, csrf=csrf)
            assert st1 == 202, f"expected 202 queued, got {st1}: {body1}"
            jid = body1["id"]

            st_rep, body_rep = http_json(port, "POST", "/api/jobs", payload, csrf=csrf)
            assert st_rep == 200 and body_rep.get("replayed") is True and body_rep["id"] == jid

            bad_payload = dict(payload, project="pricing")
            st_conf, _ = http_json(port, "POST", "/api/jobs", bad_payload, csrf=csrf)
            assert st_conf == 409, f"expected 409 conflict, got {st_conf}"

            job = wait_terminal(port, jid)
            assert job["status"] == "succeeded", f"unexpected job status: {job}"
            assert job["strategy"] == "critical_path", f"unexpected strategy: {job.get('strategy')}"
            assert job["deadline_met"] is True, f"deadline_met not true: {job.get('deadline_met')}"
            assert isinstance(job.get("context_refs"), dict) and len(job["context_refs"]) >= 6, (
                f"missing context_refs: {job.get('context_refs')}"
            )
            perf = job.get("performance", {})
            assert isinstance(perf.get("baseline_evaluator"), dict), f"missing baseline_evaluator: {perf}"
            assert isinstance(perf.get("verify_evaluator"), dict), f"missing verify_evaluator: {perf}"

            st_zip, zip_bytes = http_json(port, "GET", f"/api/jobs/{jid}/download")
            assert st_zip == 200 and isinstance(zip_bytes, bytes)
            receipt = job["engineering"]["artifact"]
            assert receipt["zip_sha256"] == hashlib.sha256(zip_bytes).hexdigest()
            assert receipt["readback_verified"] is True
            assert receipt["zip_unpacked_test_passed"] is True
            assert receipt["zip_worker_reclaimed"] is True
            with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
                assert "execution_evidence.json" in zf.namelist()
                ev = json.loads(zf.read("execution_evidence.json").decode("utf-8"))
                assert ev["schema_version"] == 1
                assert ev["verified_source_sha256"] == ev["candidate_sha256"]
                # The ZIP precedes its own independent recheck and durable
                # publication. The final value is asserted on the job above.
                assert ev["deadline_met"] is None
                assert ev["deadline_scope"] == "pending_publication"
                assert ev["workflow_deadline_met"] is True
                assert ev["strategy"] == "critical_path"

            st_sse1, frames1 = fetch_sse(port, f"/api/jobs/{jid}/events")
            assert st_sse1 == 200
            job_ev_frames = [f for f in frames1 if f.get("event") == "job_event"]
            complete_frames1 = [f for f in frames1 if f.get("event") == "complete"]
            assert len(job_ev_frames) >= 4 and len(complete_frames1) == 1

            st_sse2, frames2 = fetch_sse(port, f"/api/jobs/{jid}/events", last_event_id="2")
            assert st_sse2 == 200
            resumed_ids = [int(f["id"]) for f in frames2 if f.get("event") == "job_event"]
            assert resumed_ids and min(resumed_ids) == 3, f"expected resume at id 3, got {resumed_ids}"

            report = {
                "schema": "aios.r67.all4.v1",
                "mcp": mcp_res,
                "ecosystem_runtime": eco.get("runtime"),
                "queue_admission": {
                    "queued_status": st1,
                    "replay_status": st_rep,
                    "conflict_status": st_conf,
                    "admission_queue_ms": job.get("admission_queue_ms"),
                },
                "scheduling_and_context": {
                    "strategy": job.get("strategy"),
                    "deadline_met": job.get("deadline_met"),
                    "submission_delay_ms": job.get("submission_delay_ms"),
                    "context_ref_keys": sorted(job.get("context_refs", {}).keys()),
                },
                "evaluator_timing": {
                    "baseline_evaluator": perf.get("baseline_evaluator"),
                    "verify_evaluator": perf.get("verify_evaluator"),
                },
                "execution_evidence": {
                    "present": True,
                    "schema_version": ev["schema_version"],
                    "workflow_deadline_met": ev["workflow_deadline_met"],
                    "deadline_scope": ev["deadline_scope"],
                    "receipt_zip_sha256": receipt["zip_sha256"],
                    "verified_source_sha256": ev["verified_source_sha256"],
                },
                "sse_resume": {
                    "full_event_count": len(job_ev_frames),
                    "resumed_ids_after_2": resumed_ids,
                },
                "ok": True,
            }
            Path(args.output).write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
            print(json.dumps(report, ensure_ascii=False))
            return 0
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
