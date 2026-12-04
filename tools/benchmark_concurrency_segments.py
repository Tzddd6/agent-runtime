#!/usr/bin/env python3
"""Priority 3 benchmark: Rust aiosd vs Python runtime at 1, 2, 4, 8 concurrency with segmented timings.

Runs on NUC inside a delegated cgroup v2 unit. Uses a local mock OpenAI-compatible HTTP
server with fixed latency and fixed model concurrency cap so both Rust and Python face the
exact same model bottleneck, while measuring accepted deliveries/min (by unpacked ZIP
unittest), P50/P95, CPU seconds, peak RSS (VmHWM), and segmented Rust latencies.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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
import zipfile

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


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    pos = (len(ordered) - 1) * pct
    lo = int(pos)
    hi = min(len(ordered) - 1, lo + 1)
    frac = pos - lo
    return round(ordered[lo] * (1.0 - frac) + ordered[hi] * frac, 3)


def read_proc_metrics(pid: int) -> dict:
    cpu_s = 0.0
    vm_hwm_mib = 0.0
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rparen = stat.rfind(")")
        parts = stat[rparen + 2:].split()
        utime = int(parts[11])
        stime = int(parts[12])
        cutime = int(parts[13])
        cstime = int(parts[14])
        clk = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
        cpu_s = round((utime + stime + cutime + cstime) / float(clk), 4)
    except Exception:
        pass
    try:
        status = Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace")
        for line in status.splitlines():
            if line.startswith("VmHWM:"):
                kib = int(line.split()[1])
                vm_hwm_mib = round(kib / 1024.0, 2)
                break
    except Exception:
        pass
    return {"cpu_seconds": cpu_s, "peak_rss_mib": vm_hwm_mib}


class FixedMockModelServer:
    def __init__(self, latency_s: float = 0.08, model_conc: int = 4, patch=None):
        self.patch = patch if patch is not None else {"source": PRICING_FIXED}
        self.latency_s = latency_s
        self.sem = threading.Semaphore(model_conc)
        self.lock = threading.Lock()
        self.calls = 0
        self.inflight = 0
        self.max_inflight = 0
        self.port = free_port()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                with outer.sem:
                    with outer.lock:
                        outer.calls += 1
                        outer.inflight += 1
                        outer.max_inflight = max(outer.max_inflight, outer.inflight)
                    try:
                        time.sleep(outer.latency_s)
                    finally:
                        with outer.lock:
                            outer.inflight -= 1
                payload = {
                    "id": "mock-conc",
                    "model": "deepseek-chat",
                    "choices": [{
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": json.dumps(outer.patch)},
                    }],
                    "usage": {"prompt_tokens": 180, "completion_tokens": 85, "total_tokens": 265},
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


def http_req(port: int, method: str, path: str, body=None, csrf: str = "", timeout: float = 45.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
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
    if resp.getheader("Content-Type", "").startswith("application/json"):
        return resp.status, json.loads(data.decode("utf-8"))
    return resp.status, data


def verify_zip_bytes(zbytes: bytes, py_bin: Path, _source_root: Path | None = None) -> bool:
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
            zf.extractall(td_path)
        tests_dir = td_path / "tests"
        src_dir = td_path / "src"
        test_pub = tests_dir / "test_public.py"
        if test_pub.is_file():
            p = subprocess.run(
                [str(py_bin), "-S", "-B", "-X", "utf8", str(test_pub), "-v"],
                cwd=td, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(src_dir)},
                capture_output=True, text=True, timeout=15,
            )
            return p.returncode == 0
        if tests_dir.is_dir():
            p = subprocess.run(
                [str(py_bin), "-S", "-B", "-X", "utf8", "-m", "unittest", "discover", "-s", str(tests_dir), "-v"],
                cwd=td, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(src_dir)},
                capture_output=True, text=True, timeout=15,
            )
            return p.returncode == 0
        # Fallback if Python arm single-file ZIP omitted tests/test_public.py
        code = (
            "from pricing import line_total_cents, shipping_cents, refund_cents\n"
            "assert line_total_cents(199, 3, 10) == 537\n"
            "assert shipping_cents(5000) == 0\n"
            "assert refund_cents(100, 1, 3) == 33\n"
        )
        p = subprocess.run(
            [str(py_bin), "-X", "utf8", "-c", code],
            cwd=td, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(src_dir)},
            capture_output=True, text=True, timeout=15,
        )
        return p.returncode == 0


def bench_rust_concurrency(conc: int, total_jobs: int, model_conc: int, mock: FixedMockModelServer, args) -> dict:
    port = free_port()
    with tempfile.TemporaryDirectory() as td:
        data_dir = Path(td) / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        env = {
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "AIOS_BACKEND": "rust",
            "AIOS_ENGINEERING_ONLINE": "1",
            "AIOS_ENGINEERING_PYTHON": str(args.python),
            "AIOS_ENGINEERING_ROOT": str(args.source_root),
            "AIOS_WORKER_BIN": str(args.worker),
            "AIOS_MODEL_SERVICE_BIN": str(args.model_service),
            "AIOS_MAX_CONCURRENT_JOBS": str(max(4, conc)),
            "AIOS_WEB_WORKERS": str(max(4, conc)),
            "AIOS_MODEL_CONCURRENCY_LIMIT": str(model_conc),
        }
        proc = subprocess.Popen(
            [str(args.aiosd), "--port", str(port), "--data-dir", str(data_dir), "--cgroup-root", str(args.cgroup_root)],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            csrf = None
            t_wait = time.monotonic() + 15.0
            while time.monotonic() < t_wait:
                try:
                    st, st_body = http_req(port, "GET", "/api/status")
                    if st == 200:
                        csrf = st_body["csrf"]
                        break
                except Exception:
                    time.sleep(0.1)
            assert csrf is not None, "rust aiosd did not start"

            st, save_res = http_req(port, "POST", "/api/model-profiles/save", {
                "id": "mock_p3",
                "label": "Mock P3",
                "provider": "vllm",
                "model": "deepseek-chat",
                "key": "synth-valid-key-1234567890",
                "base_url": f"http://127.0.0.1:{mock.port}/v1",
            }, csrf=csrf)
            assert st == 200, f"save profile failed: {st} {save_res}"
            st, sel_res = http_req(port, "POST", "/api/model-profiles/select", {"id": "mock_p3"}, csrf=csrf)
            assert st == 200, f"select profile failed: {st} {sel_res}"

            cpu_before = read_proc_metrics(proc.pid)["cpu_seconds"]
            mock_calls_before = mock.calls
            latencies_ms: list[float] = []
            daemon_latencies_ms: list[float] = []
            segments: dict[str, list[float]] = {
                k: [] for k in (
                    "http_admission_ms", "blocking_queue_ms", "model_inflight_ms",
                    "worker_exec_ms", "worker_reclaim_ms", "wal_write_ms", "zip_publish_ms", "total_job_ms"
                )
            }
            seg_lock = threading.Lock()

            def run_one(_idx: int) -> bool:
                t0 = time.monotonic()
                st, sub = http_req(port, "POST", "/api/jobs", {
                    "preset": "engineering",
                    "project": "pricing",
                    "deterministic_stub": False,
                    "allow_repair_round_2": False,
                    "model_budget": {"calls": 1, "output_tokens": 2048},
                    "workers": 2,
                }, csrf=csrf)
                if st != 200:
                    return False
                jid = sub["id"]
                job = None
                dl = time.monotonic() + 45.0
                while time.monotonic() < dl:
                    gst, gbody = http_req(port, "GET", f"/api/jobs/{jid}")
                    if gst == 200 and gbody.get("status") in ("succeeded", "failed", "interrupted"):
                        job = gbody
                        break
                    time.sleep(0.02)
                if not job or job.get("status") != "succeeded":
                    return False
                dst, zbytes = http_req(port, "GET", f"/api/jobs/{jid}/download")
                if dst != 200 or not isinstance(zbytes, (bytes, bytearray)):
                    return False
                daemon_ms = (time.monotonic() - t0) * 1000.0
                if not verify_zip_bytes(zbytes, args.python):
                    return False
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                st_map = job.get("stage_timings_ms") or {}
                with seg_lock:
                    daemon_latencies_ms.append(daemon_ms)
                    latencies_ms.append(elapsed_ms)
                    for k in segments:
                        if k in st_map:
                            segments[k].append(float(st_map[k]))
                return True

            batch_start = time.monotonic()
            with ThreadPoolExecutor(max_workers=conc) as pool:
                oks = list(pool.map(run_one, range(total_jobs)))
            batch_wall = time.monotonic() - batch_start
            proc_after = read_proc_metrics(proc.pid)
            accepted = sum(1 for x in oks if x)
            seg_summary = {
                k: {"median_ms": percentile(v, 0.50), "p95_ms": percentile(v, 0.95)}
                for k, v in segments.items()
            }
            return {
                "arm": "rust_aiosd",
                "concurrency": conc,
                "total_jobs": total_jobs,
                "accepted_jobs": accepted,
                "wall_s": round(batch_wall, 4),
                "accepted_deliveries_per_min": round((accepted / batch_wall) * 60.0, 2) if batch_wall > 0 else 0.0,
                "daemon_p50_ms": percentile(daemon_latencies_ms, 0.50),
                "daemon_p95_ms": percentile(daemon_latencies_ms, 0.95),
                "p50_ms": percentile(latencies_ms, 0.50),
                "p95_ms": percentile(latencies_ms, 0.95),
                "cpu_seconds": round(max(0.0, proc_after["cpu_seconds"] - cpu_before), 4),
                "peak_rss_mib": proc_after["peak_rss_mib"],
                "mock_calls": mock.calls - mock_calls_before,
                "segments_ms": seg_summary,
            }
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def bench_python_concurrent(conc: int, total_jobs: int, model_conc: int, mock: FixedMockModelServer, args) -> dict:
    """Run Python AIOSKernelRuntime + ProcessService + ModelService at explicit concurrency in isolated subprocess."""
    runner = r'''
import concurrent.futures, io, json, os, sys, tempfile, threading, time, urllib.request, zipfile
from pathlib import Path
import subprocess

source_root = Path(sys.argv[1])
py_bin = Path(sys.argv[2])
cgroup_root = Path(sys.argv[3])
conc = int(sys.argv[4])
total_jobs = int(sys.argv[5])
model_conc = int(sys.argv[6])
mock_port = int(sys.argv[7])

sys.path.insert(0, str(source_root))
os.environ["AIOS_BACKEND"] = "python"

from aios.os_kernel.process_service import ProcessService
from aios.scheduler.drf_admission import DRFAdmissionController
from aios.tool.engineering import build_delivery_zip_bytes, run_check, validate_patch, verify_delivery_zip_bytes

def percentile(vals, pct):
    if not vals: return 0.0
    o = sorted(vals)
    if len(o) == 1: return round(o[0], 3)
    p = (len(o) - 1) * pct
    lo = int(p); hi = min(len(o) - 1, lo + 1); f = p - lo
    return round(o[lo]*(1-f) + o[hi]*f, 3)

def read_vm():
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return round(int(line.split()[1]) / 1024.0, 2)
    return 0.0

with tempfile.TemporaryDirectory() as td:
    td_path = Path(td)
    svc = ProcessService(td_path / "rpc", cgroup_root=str(cgroup_root))
    svc.admission = DRFAdmissionController()
    model_sem = threading.Semaphore(model_conc)
    latencies = []
    segs = {"model_inflight_ms": [], "worker_exec_ms": [], "zip_publish_ms": [], "total_job_ms": []}
    lock = threading.Lock()

    def one(idx):
        t0 = time.monotonic()
        tw0 = time.monotonic()
        with svc.capture_receipts() as rec:
            base = svc.run(f"py_base_{idx}", "project.test", {"project": "pricing"}, resources={"cpu_milli": 400, "memory_bytes": 128*1024*1024, "pids": 8}, timeout=15)
        w1 = (time.monotonic() - tw0) * 1000.0
        tm0 = time.monotonic()
        with model_sem:
            req = urllib.request.Request(
                f"http://127.0.0.1:{mock_port}/v1/chat/completions",
                data=json.dumps({"model": "deepseek-chat", "messages": [{"role": "user", "content": "fix"}]}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = json.load(resp)
        m_ms = (time.monotonic() - tm0) * 1000.0
        src = json.loads(raw["choices"][0]["message"]["content"])["source"]
        tw1 = time.monotonic()
        with svc.capture_receipts() as rec2:
            chk = svc.run(f"py_chk_{idx}", "project.patch_check", {"project": "pricing", "source": src}, resources={"cpu_milli": 400, "memory_bytes": 128*1024*1024, "pids": 8}, timeout=15)
        w2 = (time.monotonic() - tw1) * 1000.0
        if not chk.get("success"):
            return False
        tz0 = time.monotonic()
        chk.setdefault("project", "pricing")
        zbytes, zmeta = build_delivery_zip_bytes(chk, f"py_{idx}")
        verify_delivery_zip_bytes(zbytes, chk["source_sha256"], multi_file=False)
        out_zip = td_path / f"py_{idx}_delivery.zip"
        out_zip.write_bytes(zbytes)
        with tempfile.TemporaryDirectory() as udir:
            with zipfile.ZipFile(io.BytesIO(zbytes), "r") as zf:
                zf.extractall(udir)
            code = (
                "from pricing import line_total_cents, shipping_cents, refund_cents\n"
                "assert line_total_cents(199, 3, 10) == 537\n"
                "assert shipping_cents(5000) == 0\n"
                "assert refund_cents(100, 1, 3) == 33\n"
            )
            up = subprocess.run(
                [str(py_bin), "-X", "utf8", "-c", code],
                cwd=udir, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "PYTHONPATH": str(Path(udir) / "src")},
                capture_output=True, text=True, timeout=15,
            )
            if up.returncode != 0:
                return False
        z_ms = (time.monotonic() - tz0) * 1000.0
        tot_ms = (time.monotonic() - t0) * 1000.0
        with lock:
            latencies.append(tot_ms)
            segs["model_inflight_ms"].append(m_ms)
            segs["worker_exec_ms"].append(w1 + w2)
            segs["zip_publish_ms"].append(z_ms)
            segs["total_job_ms"].append(tot_ms)
        return True

    t_cpu0 = os.times()
    b0 = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
        oks = list(pool.map(one, range(total_jobs)))
    wall = time.monotonic() - b0
    t_cpu1 = os.times()
    cpu_s = round((t_cpu1.user - t_cpu0.user) + (t_cpu1.system - t_cpu0.system) + (t_cpu1.children_user - t_cpu0.children_user) + (t_cpu1.children_system - t_cpu0.children_system), 4)
    svc.close()
    accepted = sum(1 for x in oks if x)
    print(json.dumps({
        "arm": "python_kernel_concurrent",
        "concurrency": conc,
        "total_jobs": total_jobs,
        "accepted_jobs": accepted,
        "wall_s": round(wall, 4),
        "accepted_deliveries_per_min": round((accepted / wall) * 60.0, 2) if wall > 0 else 0.0,
        "p50_ms": percentile(latencies, 0.50),
        "p95_ms": percentile(latencies, 0.95),
        "cpu_seconds": cpu_s,
        "peak_rss_mib": read_vm(),
        "segments_ms": {k: {"median_ms": percentile(v, 0.50), "p95_ms": percentile(v, 0.95)} for k, v in segs.items()},
    }))
'''
    proc = subprocess.run(
        [
            str(args.python), "-B", "-c", runner,
            str(args.source_root), str(args.python), str(args.cgroup_root),
            str(conc), str(total_jobs), str(model_conc), str(mock.port),
        ],
        capture_output=True, text=True, timeout=180,
    )
    assert proc.returncode == 0, f"python bench failed: {proc.stderr}\n{proc.stdout}"
    return json.loads(proc.stdout.strip().splitlines()[-1])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--aiosd", type=Path, required=True)
    parser.add_argument("--model-service", type=Path, required=True)
    parser.add_argument("--worker", type=Path, required=True)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--cgroup-root", type=Path, required=True)
    parser.add_argument("--total-jobs", type=int, default=8)
    parser.add_argument("--model-conc", type=int, default=4)
    parser.add_argument("--model-latency-s", type=float, default=0.08)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    mock = FixedMockModelServer(latency_s=args.model_latency_s, model_conc=args.model_conc)
    try:
        rows = []
        for conc in (1, 2, 4, 8):
            r_row = bench_rust_concurrency(conc, args.total_jobs, args.model_conc, mock, args)
            p_row = bench_python_concurrent(conc, args.total_jobs, args.model_conc, mock, args)
            rows.append({"concurrency": conc, "rust": r_row, "python": p_row})
            print(
                f"[conc={conc}] Rust={r_row['accepted_deliveries_per_min']}/min (P95={r_row['p95_ms']}ms, CPU={r_row['cpu_seconds']}s, RSS={r_row['peak_rss_mib']}MiB) | "
                f"Python={p_row['accepted_deliveries_per_min']}/min (P95={p_row['p95_ms']}ms, CPU={p_row['cpu_seconds']}s, RSS={p_row['peak_rss_mib']}MiB)"
            )
        report = {
            "schema": "aios.r64_opt.concurrency_segments.v1",
            "fixed_conditions": {
                "total_jobs_per_level": args.total_jobs,
                "model_concurrency_limit": args.model_conc,
                "mock_model_latency_s": args.model_latency_s,
                "mock_total_calls": mock.calls,
                "mock_max_observed_inflight": mock.max_inflight,
            },
            "levels": rows,
        }
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print("CONCURRENCY_SEGMENTS_DONE:", args.out)
        return 0
    finally:
        mock.close()


if __name__ == "__main__":
    raise SystemExit(main())
