"""Open-loop deadline benchmark for the frozen pricing repair workflow."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import statistics
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time


PROFILES = ((24, 4), (12, 4), (6, 4), (12, 2), (12, 1))

class MeasuredSemaphore:
    def __init__(self, permits):
        self.semaphore = threading.Semaphore(permits)
        self.samples = []
        self.lock = threading.Lock()

    def __enter__(self):
        start = time.monotonic()
        self.semaphore.acquire()
        with self.lock:
            self.samples.append((time.monotonic() - start) * 1000)

    def __exit__(self, *unused):
        self.semaphore.release()


def scenario(args, interval, slots, helpers):
    mock = helpers.FixedMockModelServer(latency_s=0.08, model_conc=slots, patch=None)
    measured_slots = MeasuredSemaphore(slots)
    mock.sem = measured_slots
    port = helpers.free_port()
    with tempfile.TemporaryDirectory() as data:
        binaries = args.bundle / "target" / "release"
        source = args.bundle / "source"
        env = {
            "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "AIOS_BACKEND": "rust",
            "AIOS_ENGINEERING_ONLINE": "1", "AIOS_ENGINEERING_ROOT": str(source),
            "AIOS_ENGINEERING_PYTHON": sys.executable, "AIOS_WORKER_BIN": str(binaries / "aios-worker"),
            "AIOS_MODEL_SERVICE_BIN": str(binaries / "aios-model-service"),
            "AIOS_MAX_CONCURRENT_JOBS": str(max(4, slots)), "AIOS_WEB_WORKERS": "8",
            "AIOS_MODEL_CONCURRENCY_LIMIT": str(slots), "AIOS_ENGINEERING_MODEL_SLOTS": str(slots),
        }
        daemon = subprocess.Popen([str(binaries / "aiosd"), "--port", str(port), "--data-dir", data,
                                   "--cgroup-root", str(args.cgroup_root)], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            end = time.monotonic() + 15
            while time.monotonic() < end:
                try:
                    status, body = helpers.http_req(port, "GET", "/api/status")
                    if status == 200:
                        csrf = body["csrf"]
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError("aiosd startup timed out")
            for action, payload in (
                ("save", {"id": "deadline-poc", "label": "Fixed reply", "provider": "vllm",
                          "model": "deepseek-chat", "key": "synth-valid-key-1234567890",
                          "base_url": f"http://127.0.0.1:{mock.port}/v1"}),
                ("select", {"id": "deadline-poc"}),
            ):
                status, body = helpers.http_req(port, "POST", f"/api/model-profiles/{action}", payload, csrf=csrf)
                if status != 200:
                    raise RuntimeError(f"profile {action} returned HTTP {status}")

            def evaluate(index, planned):
                submitted = time.monotonic()
                try:
                    status, body = helpers.http_req(port, "POST", "/api/jobs", {
                        "preset": "engineering", "project": "pricing", "queue": True,
                        "request_id": f"deadline-{index}", "deadline_ms": args.deadline_ms,
                        "deterministic_stub": False, "allow_repair_round_2": False,
                        "model_budget": {"calls": 1, "output_tokens": 2048}, "workers": 2,
                    }, csrf=csrf)
                    if status not in (200, 202):
                        return row(index, planned, submitted, f"http_{status}", detail(body))
                    job = body["id"]
                    admitted_ms = (time.monotonic() - submitted) * 1000
                    while time.monotonic() < planned + (args.deadline_ms + 1500) / 1000:
                        status, body = helpers.http_req(port, "GET", f"/api/jobs/{job}")
                        state = body.get("status") if isinstance(body, dict) else None
                        if status == 200 and state in ("failed", "interrupted", "expired"):
                            return row(index, planned, submitted, state, detail(body))
                        if status == 200 and state == "succeeded":
                            status, bundle = helpers.http_req(port, "GET", f"/api/jobs/{job}/download")
                            if status != 200 or not isinstance(bundle, bytes):
                                return row(index, planned, submitted, "download_failed")
                            valid = helpers.verify_zip_bytes(bundle, Path(sys.executable), source)
                            result = row(index, planned, submitted, "verified" if valid else "verification_failed")
                            perf = body.get("performance") or {}
                            workers = [perf.get(k) or {} for k in ("baseline_worker", "verify_worker")]
                            result["stages_ms"] = {
                                "admission_http": admitted_ms,
                                "admission_queue": body.get("admission_queue_ms"),
                                "worker": sum(sum(w.get(key, 0) for key in ("launch_us", "execution_us", "cleanup_us")) for w in workers) / 1000,
                                "wal_sync": (perf.get("workflow_sync") or {}).get("elapsed_us", 0) / 1000,
                                "model_slot_wait": perf.get("model_slot_wait_ms"),
                                "model_call": perf.get("model_call_ms"),
                            }
                            result["baseline_reused"] = perf.get("baseline_reused") is True
                            return result
                        time.sleep(0.05)
                    return row(index, planned, submitted, "poll_timeout")
                except OSError:
                    return row(index, planned, submitted, "connection_error")
                except subprocess.TimeoutExpired:
                    return row(index, planned, submitted, "verification_timeout")

            with ThreadPoolExecutor(max_workers=96) as pool:
                start = time.monotonic() + 0.05
                futures = []
                for index in range(args.jobs):
                    planned = start + index * interval / 1000
                    delay = planned - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                    futures.append(pool.submit(evaluate, index, planned))
                records = [future.result() for future in futures]
            code, status = helpers.http_req(port, "GET", "/core/status")
            if code != 200:
                raise RuntimeError(f"budget status returned HTTP {code}")
            agent = status["drf"]["agents"].get("pricing_patcher_agent", {})
            budget = {k: agent.get(k) for k in ("max_tokens", "tokens_used", "input_tokens_used",
                                               "output_tokens_used", "model_calls_used")}
            verified = [entry["elapsed_ms"] for entry in records if entry["status"] == "verified"]
            stages = {}
            for entry in records:
                for key, value in entry.get("stages_ms", {}).items():
                    if value is not None:
                        stages.setdefault(key, []).append(value)
            return {"arrival_interval_ms": interval, "model_slots": slots,
                    "total": len(records), "verified": len(verified),
                    "on_time_verified": sum(v <= args.deadline_ms for v in verified),
                    "p95_verified_ms": helpers.percentile(verified, 0.95),
                    "p95_submission_delay_ms": helpers.percentile([e["submission_delay_ms"] for e in records], 0.95),
                    "provider_calls": mock.calls, "provider_peak_inflight": mock.max_inflight,
                    "patcher_budget": budget,
                    "outcomes": Counter(entry["status"] for entry in records),
                    "failure_details": Counter(entry["detail"] for entry in records if entry.get("detail")),
                    "late_verified": len(verified) - sum(v <= args.deadline_ms for v in verified),
                    "stages": {k: {"n": len(v), "p50_ms": statistics.median(v), "p95_ms": helpers.percentile(v, 0.95)}
                               for k, v in stages.items()},
                    "provider_slot_wait_p95_ms": helpers.percentile(measured_slots.samples, 0.95),
                    "baseline_reused": sum(r.get("baseline_reused", False) for r in records),
                    "rows": records}
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()
            mock.close()


def detail(body):
    value = body.get("error") if isinstance(body, dict) else None
    return value[:160] if isinstance(value, str) else None


def row(index, planned, submitted, status, reason=None):
    return {"index": index, "submission_delay_ms": (submitted - planned) * 1000,
            "elapsed_ms": (time.monotonic() - planned) * 1000, "status": status, "detail": reason}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("cgroup_root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--frozen-sha256", required=True)
    parser.add_argument("--jobs", type=int, default=300)
    parser.add_argument("--deadline-ms", type=int, default=4000)
    parser.add_argument("--budget-probe", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(args.bundle / "source" / "tools"))
    if __package__:
        from . import benchmark_concurrency_segments as helpers
    else:
        import benchmark_concurrency_segments as helpers

    results = []
    binary = args.bundle / "target" / "release" / "aiosd"
    with binary.open("rb") as file:
        binary_digest = hashlib.file_digest(file, "sha256").hexdigest()
    for interval, slots in ([(180, 4)] if args.budget_probe else PROFILES):
        report = scenario(args, interval, slots, helpers)
        results.append(report)
        print(json.dumps({k: v for k, v in report.items() if k != "rows"}), flush=True)
        args.output.write_text(json.dumps({"project": "pricing", "model_latency_ms": 80,
                                          "frozen_sha256": args.frozen_sha256, "aiosd_sha256": binary_digest,
                                          "deadline_ms": args.deadline_ms, "profiles": results}), encoding="utf-8")


if __name__ == "__main__":
    main()
