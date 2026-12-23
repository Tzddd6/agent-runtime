"""Verify aiosd's offline order_service API and ZIP from a fresh data directory."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import queue
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import zipfile


PRESET = {
    "preset": "engineering",
    "project": "order_service",
    "workers": 2,
    "deterministic_stub": True,
}
EXPECTED_CODE = {"src/pricing.py", "src/refunds.py", "src/shipping.py"}
EXECUTION_EVIDENCE = "execution_evidence.json"
CHECKSUMS = "SHA256SUMS.txt"
TREE_CHECKSUM = "__SOURCE_TREE_SHA256__"
EXPECTED_ZIP = EXPECTED_CODE | {
    "tests/test_public.py",
    "README.md",
    "patch.diff",
    "test_verification_log.json",
    EXECUTION_EVIDENCE,
    CHECKSUMS,
}
FAILED_STATES = {"failed", "interrupted", "cancelled"}


class Standalone:
    def __init__(self, args, temp):
        self.args = args
        self.data = temp / "data"
        self.process = None
        self.log = temp / "aiosd-errors.log"

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        self.stop()
        if exc_type and self.log.exists():
            # aiosd only reports generic failures in this offline test.
            print(self.log.read_text(encoding="utf-8"), file=sys.stderr)

    def start(self, *, configured=True, online=False, fault_point=None):
        env = os.environ.copy()
        for key in list(env):
            if (key.endswith(("_API_KEY", "_API_TOKEN"))
                    or key in {"AIOS_ENGINEERING_ROOT", "AIOS_ENGINEERING_PYTHON", "AIOS_ENGINEERING_ONLINE",
                               "AIOS_TEST_FAULT_POINT", "AIOS_TEST_FAULT_ONCE_DIR"}):
                env.pop(key)
        if configured:
            env.update(
                AIOS_ENGINEERING_ROOT=str(self.args.repo_root),
                AIOS_ENGINEERING_PYTHON=str(self.args.python),
            )
        if online:
            env["AIOS_ENGINEERING_ONLINE"] = "1"
        if fault_point:
            env["AIOS_TEST_FAULT_POINT"] = fault_point
        command = [str(self.args.binary), "--port", "0", "--data-dir", str(self.data)]
        if self.args.cgroup_root:
            command += ["--cgroup-root", str(self.args.cgroup_root)]
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=log,
                text=True, encoding="utf-8", env=env,
            )
        events = queue.Queue()
        threading.Thread(target=lambda: events.put(self.process.stdout.readline()), daemon=True).start()
        try:
            url = events.get(timeout=15).strip()
        except queue.Empty:
            raise RuntimeError("aiosd did not report its loopback URL") from None
        assert re.fullmatch(r"http://127\.0\.0\.1:\d+/api/status", url), url
        self.url = url.removesuffix("/api/status")
        state = self.get("/api/status")
        self.csrf = state["csrf"]
        assert state["native_engineering_offline"] is configured, state

    def stop(self):
        process = self.process
        if process is not None:
            self.process = None
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            process.stdout.close()

    def request(self, route, data=None, *, expected=200, csrf=True):
        headers = {}
        body = None
        if data is not None:
            body = json.dumps(data).encode()
            headers["Content-Type"] = "application/json"
            if csrf:
                headers["X-AgentRT-CSRF"] = self.csrf
        request = Request(self.url + route, body, headers=headers)
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            raw, status = response.read(), response.status
        assert status == expected, (route, status, expected)
        return raw

    def get(self, route):
        return json.loads(self.request(route))

    def post(self, data, **kwargs):
        return json.loads(self.request("/api/jobs", data, **kwargs))

    def wait(self, job_id, *, status="succeeded"):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            job = self.get(f"/api/jobs/{job_id}")
            if job["status"] == status:
                return job
            assert job["status"] not in FAILED_STATES, (
                job["status"], job.get("error"), job.get("states"), job.get("events"),
            )
            time.sleep(0.08)
        raise RuntimeError("engineering workflow did not finish before the test deadline")


def independent_test(raw, dest, python):
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        names = archive.namelist()
        assert set(names) == EXPECTED_ZIP and len(set(names)) == len(names), names
        checksums = {}
        for line in archive.read(CHECKSUMS).decode().splitlines():
            digest, name = line.split("  ", 1)
            assert name not in checksums, name
            checksums[name] = digest
        assert checksums.keys() == (EXPECTED_ZIP - {CHECKSUMS}) | {TREE_CHECKSUM}, checksums.keys()
        for name in EXPECTED_ZIP - {CHECKSUMS}:
            assert hashlib.sha256(archive.read(name)).hexdigest() == checksums[name], name

        source_tree = hashlib.sha256()
        for name in sorted(EXPECTED_CODE):
            source = archive.read(name)
            source_tree.update(f"{name.removeprefix('src/')}:{len(source)}\n".encode())
            source_tree.update(source)
            source_tree.update(b"\n")
        source_sha256 = source_tree.hexdigest()
        report = json.loads(archive.read("test_verification_log.json"))
        evidence = json.loads(archive.read(EXECUTION_EVIDENCE))
        assert evidence["schema_version"] == 1
        assert evidence["workflow_id"] == report["workflow_id"]
        assert evidence["project"] == report["project"] == PRESET["project"]
        assert evidence["candidate_sha256"] == evidence["verified_source_sha256"] == source_sha256
        assert report["verified_source_sha256"] == checksums[TREE_CHECKSUM] == source_sha256
        assert report["public"]["passed"] == 3
        assert report["heldout"]["passed"] == 2
        archive.extractall(dest)
    result = subprocess.run(
        [str(python), "-B", "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=dest, env={**os.environ, "PYTHONPATH": str(dest / "src")},
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0 and "Ran 3 tests" in result.stderr, result.stderr
    return report


def check_concurrency(server):
    with ThreadPoolExecutor(max_workers=4) as pool:
        submitted = list(pool.map(server.post, [PRESET] * 4))
        job_ids = {entry["id"] for entry in submitted}
        assert len(job_ids) == 4
        completed = list(pool.map(server.wait, job_ids))
    receipt_pids = {receipt["last_pid"] for job in completed for receipt in job["agent_telemetry"]}
    assert len(receipt_pids) == 8, receipt_pids
    if server.args.cgroup_root:
        paths = {receipt["cgroup_path"] for job in completed for receipt in job["agent_telemetry"]}
        assert len(paths) == 8 and all(paths), paths
    for job in completed:
        assert job["engineering"]["artifact"]["zip_download_url"] == f"/api/jobs/{job['id']}/download"
        assert job["results"]["public"]["passed"] == 3
    print(json.dumps({"concurrent_jobs": 4, "passed": 4, "distinct_reclaimed_workers": 8}))


def check_loopback_provider(server, temp, args):
    """Exercise the public provider protocol without a key or a paid model."""
    source = args.repo_root / "rust/crates/aios-web/src/bin/aiosd/native_engineering.rs"
    fixture = re.search(r'const OFFLINE_PATCH\s*:\s*&str\s*=\s*r###"(.*?)"###;',
                        source.read_text(encoding="utf-8"), re.DOTALL)
    assert fixture, "missing trusted offline answer fixture"
    text = json.dumps({"files": json.loads(fixture[1])}, ensure_ascii=False)
    seen = []

    class Provider(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, request))
            reply = json.dumps({
                "choices": [{"message": {"role": "assistant", "content": text},
                             "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 75, "completion_tokens": 120, "total_tokens": 195},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 11434), Provider) as provider:
        thread = threading.Thread(target=provider.serve_forever, daemon=True)
        thread.start()
        try:
            server.start(online=True)
            assert server.get("/api/status")["native_engineering_online"] is True
            saved = json.loads(server.request("/api/model-profiles/save", {
                "id": "fixture", "provider": "ollama", "model": "fixture-model",
                "label": "Local fixture", "key": secrets.token_hex(16),
            }))
            assert saved["id"] == "fixture"
            server.request("/api/model-profiles/select", {"id": "fixture"})
            job = server.wait(server.post({
                **PRESET, "deterministic_stub": False,
                "model_budget": {"calls": 1, "output_tokens": 4096},
            })["id"])
            assert job["native_online_engineering"] and job["model_calls"] == 1
            assert job["model_usage"]["total_tokens"] == 195
            assert len(seen) == 1
            path, body = seen[0]
            assert path == "/v1/chat/completions" and body["model"] == "fixture-model"
            assert body["max_tokens"] == 4096 and body["temperature"] == 0
            raw = server.request(f"/api/jobs/{job['id']}/download")
            independent_test(raw, temp / "provider_download", args.python)
            print(json.dumps({"provider": "localhost fixed-response HTTP fixture",
                              "requests": len(seen), "usage": job["model_usage"],
                              "zip_independent_tests": 3}))
        finally:
            server.stop()
            provider.shutdown()
            thread.join(timeout=5)


def run(args):
    with tempfile.TemporaryDirectory(prefix="aios-native-engineering-") as tmp:
        temp = Path(tmp)
        with Standalone(args, temp) as server:
            server.start(configured=False)
            server.post(PRESET, expected=503)
            server.stop()

            server.start(fault_point="after_publish_zip")
            server.post(PRESET, expected=403, csrf=False)
            server.post({**PRESET, "project": "../anything"}, expected=400)
            server.post({**PRESET, "deterministic_stub": False}, expected=400)
            server.post({**PRESET, "workers": 0}, expected=400)
            job_id = server.post(PRESET)["id"]
            job = server.wait(job_id, status="interrupted")
            assert job["error"] == "注入中断点：交付打包后模拟进程中断"
            assert job["model_calls"] == 0
            assert job["results"]["baseline"]["failed"] > 0
            assert job["results"]["tests_intact"] is True
            assert all(state == "succeeded" for state in job["states"].values())
            assert len(job["states"]) == 6
            assert len(job["agent_telemetry"]) == 2
            for receipt in job["agent_telemetry"]:
                assert receipt["last_pid"] > 0 and receipt["state"] == "reclaimed"
                if args.cgroup_root:
                    assert receipt["enforcement"] == "cgroup_v2" and receipt["cgroup_path"]
            archive = server.data / "jobs" / f"{job_id}_delivery.zip"
            raw = archive.read_bytes()
            original_mtime = archive.stat().st_mtime_ns
            report = independent_test(raw, temp / "download", args.python)
            assert report["workflow_id"] == job_id
            server.stop()
            server.start()
            assert server.get(f"/api/jobs/{job_id}")["status"] == "interrupted"
            server.request(f"/api/jobs/{job_id}/download", expected=409)
            assert server.post({**PRESET, "resume_job_id": job_id})["id"] == job_id
            recovered = server.wait(job_id)
            assert recovered["engineering"]["accepted"] is True
            assert report["verified_source_sha256"] == recovered["engineering"]["source_sha256"]
            assert hashlib.sha256(raw).hexdigest() == recovered["engineering"]["artifact"]["zip_sha256"]
            assert recovered["agent_telemetry"] == job["agent_telemetry"]
            assert recovered["attempts"] == job["attempts"]
            assert recovered["wal_recovery"]["zip_publish_count"] == 0
            assert "publish_delivery" in recovered["wal_recovery"]["reused_nodes"]
            assert archive.stat().st_mtime_ns == original_mtime
            downloaded = server.request(f"/api/jobs/{job_id}/download")
            assert downloaded == raw
            server.post({**PRESET, "resume_job_id": job_id}, expected=409)
            if args.save_zip:
                with args.save_zip.open("xb") as output:
                    output.write(downloaded)
            archive.write_bytes(raw + b"tamper-check")
            server.request(f"/api/jobs/{job_id}/download", expected=409)
            print(json.dumps({
                "status": "passed",
                "job": job_id,
                "source_sha256": recovered["engineering"]["source_sha256"],
                "zip_sha256": recovered["engineering"]["artifact"]["zip_sha256"],
                "baseline_failures": job["results"]["baseline"]["failed"],
                "independent_public": report["public"]["passed"],
                "heldout": report["heldout"]["passed"],
                "recovery": "durable_artifact_intent_replay_without_worker_or_publish",
                "model_calls": 0,
                "worker_receipts": job["agent_telemetry"],
            }, ensure_ascii=False))
            if args.concurrency_check:
                check_concurrency(server)
            if args.loopback_provider:
                server.stop()
                check_loopback_provider(server, temp, args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="Path to the aiosd binary")
    parser.add_argument("--python", type=Path, default=Path(sys.executable), help="Trusted evaluator interpreter")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).absolute().parents[1])
    parser.add_argument("--cgroup-root", type=Path, help="Delegated cgroup v2 attempts subtree")
    parser.add_argument("--concurrency-check", action="store_true", help="Also verify four isolated concurrent submissions")
    parser.add_argument("--loopback-provider", action="store_true",
                        help="Exercise the online mode using a fixed provider stub on localhost port 11434")
    parser.add_argument("--save-zip", type=Path, help="Save the verified offline ZIP to a new file")
    args = parser.parse_args()
    if not __debug__:
        parser.error("validation requires Python assertions")
    if args.save_zip and args.save_zip.exists():
        parser.error("--save-zip must name a new file")
    if args.loopback_provider and not args.cgroup_root:
        parser.error("--loopback-provider requires --cgroup-root")
    args.binary = args.binary.resolve(strict=True)
    args.repo_root = args.repo_root.resolve(strict=True)
    args.python = args.python.absolute()
    run(args)


if __name__ == "__main__":
    main()
