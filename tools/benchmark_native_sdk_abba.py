"""Pair two aiosd builds on the common SDK path with a fixed offline model."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager


@contextmanager
def server(binary, work):
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP")}
    proc = subprocess.Popen(
        [str(binary), "--port", "0", "--data-dir", str(work)],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env,
    )
    ready, output = threading.Event(), []

    def wait_for_port():
        output.append(proc.stdout.readline())
        ready.set()

    threading.Thread(target=wait_for_port, daemon=True).start()
    try:
        if not ready.wait(10) or not (port := re.search(rb"127\.0\.0\.1:(\d+)/(?:api/status|console/)", output[0])):
            raise RuntimeError("aiosd did not start")
        yield int(port[1])
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(5)
        proc.stdout.close()


def sample(port, body, barrier):
    con = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    barrier.wait(timeout=15)
    started = time.perf_counter()
    try:
        con.request("POST", "/query", body, {"Content-Type": "application/json"})
        response = con.getresponse()
        value = json.load(response)
        elapsed = time.perf_counter() - started
        result = value.get("response") or {}
        return {"ok": response.status == 200 and result.get("status_code") == 200,
                "seconds": elapsed, "answer": result.get("response_message"),
                "usage": result.get("usage"), "waiting": value.get("metrics", {}).get("waiting_times")}
    finally:
        con.close()


def requests():
    return [json.dumps({"agent_name": "pair_" + str(i), "query_type": "llm", "query_data": {
        "model": "mock-aios-core", "messages": [{"role": "user", "content": (
            f"Exercise {i} exact shared request. " + "deterministic response tokens " * 8
        )}], "max_new_tokens": 64, "temperature": 0.0, "action_type": "chat",
    }}, separators=(",", ":")).encode() for i in range(12)]


def run_block(binary, body_list, concurrency, work):
    with server(binary, work) as port, ThreadPoolExecutor(concurrency) as pool:
        sample(port, body_list[0], threading.Barrier(1))
        samples = []
        started = time.perf_counter()
        for offset in range(0, len(body_list), concurrency):
            group = body_list[offset:offset + concurrency]
            gate = threading.Barrier(len(group))
            calls = [pool.submit(sample, port, body, gate) for body in group]
            samples.extend(call.result() for call in calls)
        total = time.perf_counter() - started
    return {"seconds": total, "requests": samples}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    binaries = {"A": args.baseline.resolve(strict=True), "B": args.candidate.resolve(strict=True)}
    bodies = requests()
    runs = []
    with tempfile.TemporaryDirectory(prefix="aios-sdk-abba-") as td:
        for concurrent in (1, 2, 4):
            for i, arm in enumerate("ABBA" * 3):
                work = Path(td) / f"{concurrent}-{i}"
                runs.append({"arm": arm, "concurrency": concurrent, "run": i,
                             **run_block(binaries[arm], bodies, concurrent, work)})
    summary = {}
    equivalent = True
    for concurrent in (1, 2, 4):
        selected = [r for r in runs if r["concurrency"] == concurrent]
        expected = [(v["answer"], v["usage"]) for v in selected[0]["requests"]]
        equivalent &= all(
            all(v["ok"] for v in row["requests"])
            and [(v["answer"], v["usage"]) for v in row["requests"]] == expected
            for row in selected
        )
        summary[str(concurrent)] = {}
        for arm in binaries:
            rows = [r for r in selected if r["arm"] == arm]
            timing = [r["seconds"] * 1000 for r in rows]
            samples = [v for row in rows for v in row["requests"]]
            summary[str(concurrent)][arm] = {
                "batch_ms_median": round(statistics.median(timing), 3),
                "completed": sum(v["ok"] for v in samples),
                "requests": len(samples),
                "mock_usage": sum((v["usage"] or {}).get("total_tokens", 0) for v in samples),
            }
    report = {"scope": "offline mock /query SDK transport from matching build profiles",
              "arms": {"A": "baseline", "B": "candidate"},
              "binary_sha256": {k: hashlib.sha256(v.read_bytes()).hexdigest() for k, v in binaries.items()},
              "requests_sha256": [hashlib.sha256(b).hexdigest() for b in bodies],
              "matches_quality_and_mock_usage": equivalent, "summary": summary, "runs": runs}
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"matches_quality_and_mock_usage": equivalent, "summary": summary}))
    return 0 if equivalent else 1


if __name__ == "__main__":
    raise SystemExit(main())
