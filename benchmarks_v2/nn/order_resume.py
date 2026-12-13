"""Live demo: inject interruption after round-two verification, stop, restart and resume."""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading

from order_ab import ANSWER, ROOT, prepare_delegation, record, write
from order_judge import RESPONSE, check, judge, sha
from publication_watch import PublicationWatch, publication_counts

sys.path.insert(0, str(ROOT / "tools"))
from verify_wal_crash_recovery import http_json, start_aiosd, stop_proc, wait_job


class TwoRounds(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.counter_lock:
            self.server.calls += 1
            n = self.server.calls
            record(self.server.log_path, {"request_index": n, "body_sha256": sha(raw)})
        body = json.loads(ANSWER)
        if n == 1:
            # An intentionally incomplete patch forces real second-round execution.
            body["choices"][0]["message"]["content"] = json.dumps(
                {"files": {k: "# incomplete first round\n" for k in RESPONSE}})
        reply = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)


@contextmanager
def daemon(artifacts, scratch, attempts, port, point=None):
    proc, url, csrf = start_aiosd(
        aiosd_bin=artifacts / "aiosd", model_bin=artifacts / "aios-model-service",
        worker_bin=artifacts / "aios-worker", source_root=ROOT, py_bin=Path(sys.executable),
        data_dir=scratch / "data", cgroup_root=attempts, fault_point=point)
    try:
        profile = dict(id="local-mock", label="Loopback", provider="vllm",
                       model="deepseek-chat", base_url=f"http://127.0.0.1:{port}/v1",
                       key="offline-only-test-id")
        for action, body in [("save", profile), ("select", {"id": profile["id"]})]:
            code, _ = http_json(url, "POST", "/api/model-profiles/" + action, body, csrf)
            check(code == 200, "loopback profile setup failed")
        yield proc, url, csrf
    finally:
        stop_proc(proc)


def demonstrate(artifacts, out, attempts, scratch, provider):
    jobs = scratch / "data/jobs"
    jobs.mkdir(parents=True)
    with PublicationWatch(jobs) as watch:
        try:
            demonstrate_with_watch(artifacts, out, attempts, scratch, provider, watch)
        finally:
            # Also preserve physical events when the service or a demo check fails.
            write(out / "publications.json", watch.snapshot())


def demonstrate_with_watch(artifacts, out, attempts, scratch, provider, watch):
    request = dict(project="order_service", preset="engineering", workers=2,
                   deterministic_stub=False, allow_repair_round_2=True,
                   model_budget={"calls": 2, "output_tokens": 4096})
    fault = "after_verify_round_2"
    with daemon(artifacts, scratch, attempts, provider.server_port, fault) as (old, port, csrf):
        code, reply = http_json(port, "POST", "/api/jobs", request, csrf)
        check(code == 200, f"first admission HTTP {code}")
        job_id = reply["id"]
        first = wait_job(port, job_id)
        check(first["status"] == "interrupted" and provider.calls == 2, "fault not reproduced")
        check(not (scratch / "data/jobs" / f"{job_id}_delivery.zip").exists(), "early ZIP")
        before = dict(job_id=job_id, pid=old.pid, fault_point=fault, status=first["status"],
                      provider_calls=provider.calls, zip_exists=False)
        write(out / "interrupted.json", before)
        print(f"进程 {old.pid} 在第二轮验证后进入中断状态。模型调用 {provider.calls} 次，尚未交付。", flush=True)
        # Kill only the isolated daemon we launched after it has recorded interruption.
        old.kill()
        before["exit"] = old.wait(timeout=10)
    initial = before["before_restart_publication"] = watch.snapshot()
    write(out / "interrupted.json", before)
    check(not initial["events"] and not initial["files"] and not initial["watch_loss"],
          "unexpected or unobserved ZIP activity before restart")
    with daemon(artifacts, scratch, attempts, provider.server_port) as (new, port, csrf):
        code, reply = http_json(port, "POST", "/api/jobs", dict(request, resume_job_id=job_id), csrf)
        check(code == 200 and reply["id"] == job_id, f"resume HTTP {code}")
        final = wait_job(port, job_id)
        check(final["status"] == "succeeded", "resume failed")
        wal = final["wal_recovery"]
        check(wal["resumed"] and {"patch_round_2", "verify_round_2"} <= set(wal["reused_nodes"]),
              "missing checkpoint reuse")
        check(wal["zip_publish_count"] == 1 and wal.get("zip_publication", "created") == "created"
              and final["model_calls"] == provider.calls == 2,
              "unexpected repeated call or delivery")
        code, raw = http_json(port, "GET", f"/api/jobs/{job_id}/download")
        check(code == 200 and sha(raw) == final["engineering"]["artifact"]["zip_sha256"],
              "download digest mismatch")
        (out / "order.zip").write_bytes(raw)
        grade = judge(raw, job_id)
        check(grade["passed"], "independent ZIP tests failed")
        delivered = watch.snapshot()
        code, _ = http_json(port, "POST", "/api/jobs", dict(request, resume_job_id=job_id), csrf)
        code_again, again = http_json(port, "GET", f"/api/jobs/{job_id}/download")
    # The original watch remains live until the second daemon exits.
    after = watch.snapshot()
    counts, mutations = publication_counts(after)
    duplicates = sum(n - 1 for n in counts.values())
    identical = code_again == 200 and again == raw
    unique = (not after["watch_loss"] and not mutations and counts == {job_id: 1}
              and set(after["files"]) == {job_id}
              and after["files"][job_id]["sha256"] == sha(raw)
              and after == delivered)
    passed = unique and code == 409 and identical and provider.calls == 2
    write(out / "resumed.json", dict(
        job_id=job_id, pid=new.pid, wal_recovery=wal, provider_calls=provider.calls,
        judge=grade, zip_sha256=sha(raw), duplicate_resume_http=code,
        repeated_download_http=code_again, repeated_download_identical=identical,
        repeated_zip_sha256=sha(again) if isinstance(again, bytes) else None,
        before_duplicate_resume=delivered, after_restart_publication=after,
        observed_publications=counts[job_id], duplicate_publications=duplicates,
        unique_publication_verified=unique, passed=passed))
    check(code == 409, "duplicate resume was not rejected")
    check(identical and provider.calls == 2, "delivery or model call count changed")
    check(unique, "ZIP publication missing, repeated, changed or incompletely observed")
    print(f"新进程 {new.pid} 复用 {', '.join(wal['reused_nodes'])}。"
          f"模型调用仍为 {provider.calls} 次。跨进程观察到发布 {counts[job_id]} 次，重复 {duplicates} 次。"
          "重复恢复返回 409，两次下载与落盘 ZIP 的 SHA-256 一致，3 个公开和 2 个隐藏测试全部通过。")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    check(os.geteuid() != 0 and [name for _, name in socket.if_nameindex()] == ["lo"],
          "requires unprivileged user and PrivateNetwork=yes")
    attempts = prepare_delegation() / "attempts"
    attempts.mkdir()
    (attempts / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    args.out.mkdir()
    with (ThreadingHTTPServer(("127.0.0.1", 8000), TwoRounds) as provider,
          tempfile.TemporaryDirectory(dir=args.out) as scratch):
        provider.counter_lock = threading.Lock()
        provider.calls = 0
        provider.log_path = args.out / "provider.jsonl"
        threading.Thread(target=provider.serve_forever, daemon=True).start()
        try:
            demonstrate(args.artifacts, args.out, attempts, Path(scratch), provider)
        finally:
            provider.shutdown()
    check(not any(p.is_dir() for p in attempts.iterdir()), "worker cgroup leftovers")


if __name__ == "__main__":
    main()
