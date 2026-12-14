"""Suite 1: Real Step (step-5) Verifiable Incremental Execution Graph (VIEG) campaign on NN.

NEVER runs real Step API calls outside NN without explicit mock upstream.
Credentials arrive strictly on stdin/fd (--credentials-fd) and are never logged.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import random
import re
import secrets
import signal
import socket
from statistics import mean, median
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/live"))

from runtime_probe import Upstream, digest, ms, pack, require  # noqa: E402


NN_HOSTS = {"C202612042310037", "localhost.localdomain"}


def bootstrap_ci95(values, seed=42, resamples=2000):
    if not values:
        return {"low": None, "high": None}
    rng = random.Random(seed)
    n = len(values)
    means = sorted(sum(rng.choices(values, k=n)) / n for _ in range(resamples))
    return {
        "low": round(means[int(0.025 * resamples)], 4),
        "high": round(means[min(resamples - 1, int(0.975 * resamples))], 4),
    }


def bootstrap_ratio_ci95(xs, ys, seed=42, resamples=2000):
    if not xs or len(xs) != len(ys):
        return {"low": None, "high": None}
    rng = random.Random(seed)
    n = len(xs)
    ratios = []
    for _ in range(resamples):
        idxs = rng.choices(range(n), k=n)
        sx = sum(xs[i] for i in idxs)
        sy = sum(ys[i] for i in idxs)
        ratios.append(sx / sy if sy else 1.0)
    ratios.sort()
    return {
        "low": round(ratios[int(0.025 * resamples)], 4),
        "high": round(ratios[min(resamples - 1, int(0.975 * resamples))], 4),
    }


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return float(s[min(len(s) - 1, max(0, math.ceil(len(s) * p / 100.0) - 1))])


class ViegGateHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.connection.settimeout(60)
        gate = self.server
        status, raw = 403, b"{}"
        try:
            auth_ok = secrets.compare_digest(
                self.headers.get("Authorization", ""), "Bearer " + gate.secret
            )
            require(self.path == "/v1/chat/completions" and auth_ok, "gate_auth")
            size = int(self.headers.get("Content-Length", "0"))
            require(0 < size <= 65536, "gate_payload_size")
            req = json.loads(self.rfile.read(size))
            # Enforce fixed Step parameters: temperature=0, reasoning_effort=low, max_tokens<=768.
            req["model"] = gate.model
            req["temperature"] = 0
            req["reasoning_effort"] = "low"
            req["max_tokens"] = min(int(req.get("max_tokens") or 768), 768)
            record = {
                "model": gate.model,
                "prompt_hash": digest(pack(req.get("messages", []))),
                "prompt_bytes": len(pack(req.get("messages", [])).encode()),
                "ts": round(time.time(), 3),
            }
            status, raw = gate.upstream.call(req, record)
            with gate.lock:
                gate.receipts.append(record)
        except Exception as exc:
            with gate.lock:
                gate.errors.append(type(exc).__name__)
            status, raw = 502, b"{}"
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class ViegGate(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, upstream, model: str):
        self.secret = secrets.token_hex(24)
        self.upstream = upstream
        self.model = model
        self.lock = threading.Lock()
        self.receipts = []
        self.errors = []
        super().__init__(("127.0.0.1", 0), ViegGateHandler)

    def handle_error(self, request, client_address):
        pass


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class AiosdServer:
    def __init__(self, aiosd_bin: Path, data_dir: Path, cgroup_root: Path | None = None):
        self.aiosd_bin = aiosd_bin
        self.data_dir = data_dir
        self.cgroup_root = cgroup_root
        self.port = free_port()
        self.proc = None
        self.csrf = None

    def start(self, gate_port: int, gate_secret: str, model: str):
        self.port = free_port()
        env = {
            k: v
            for k, v in os.environ.items()
            if k in ("HOME", "PATH", "LD_LIBRARY_PATH", "XDG_RUNTIME_DIR", "LANG", "LC_ALL")
        }
        cmd = [str(self.aiosd_bin), "--data-dir", str(self.data_dir), "--port", str(self.port)]
        if self.cgroup_root is not None:
            cmd.extend(["--cgroup-root", str(self.cgroup_root)])
        self.proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        line = self.proc.stdout.readline()
        if not line.startswith("http://127.0.0.1:"):
            raise RuntimeError(f"aiosd start failed: line={line!r} stderr={self.proc.stderr.read()}")
        code, status = self.req("GET", "/api/status")
        require(code == 200, "aiosd status failed")
        self.csrf = status["csrf"]
        for pid in ("step-vieg-a", "step-vieg-b", "step-vieg-c"):
            code, _ = self.req(
                "POST",
                "/api/model-profiles/save",
                {
                    "id": pid,
                    "label": pid,
                    "provider": "vllm",
                    "model": model,
                    "key": gate_secret,
                    "base_url": f"http://127.0.0.1:{gate_port}/v1",
                },
            )
            require(code == 200, f"model profile save failed for {pid}")
        code, _ = self.req("POST", "/api/model-profiles/select", {"id": "step-vieg-a"})
        require(code == 200, "model profile select failed")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def req(self, method: str, path: str, body=None, timeout=120):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        try:
            headers = {"Host": f"127.0.0.1:{self.port}", "Content-Type": "application/json"}
            if self.csrf:
                headers["X-AgentRT-CSRF"] = self.csrf
            payload = None if body is None else json.dumps(body).encode()
            conn.request(method, path, body=payload, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, json.loads(raw)
        finally:
            conn.close()


def generate_task_corpus(seed: int, count: int):
    """Deterministic multi-branch release compliance + patch audit tasks."""
    rng = random.Random(seed)
    tasks = []
    services = ["orders", "billing", "inventory", "gateway", "auth", "search", "ledger", "cache"]
    for idx in range(count):
        svc = services[idx % len(services)]
        east = rng.randint(2, 18)
        west = rng.randint(1, 14)
        cap_s1 = east + west + rng.choice([-2, 0, 3, 5])
        # Revision in stage 2 mutates branch B parameters ONLY; stage 3 mutates branch C ONLY (~35-45% work affected).
        delta_s2 = rng.choice([-3, 2, 4])
        delta_s3 = rng.choice([-2, 3])
        padding_records = [
            {
                "service": f"{svc}_dep_{j}",
                "sha": hashlib.sha256(f"{seed}:{idx}:{j}".encode()).hexdigest()[:10],
                "metrics": {"lat_p95": 10 + j * 3, "err_rate": round(0.001 * (j + 1), 4)},
            }
            for j in range(1)
        ]
        # Ground-truth verdicts for each stage:
        # Branch A: east > 10 -> HOLD_A else PASS_A
        # Branch B: (east + west + (delta_s2 if stage>=2 else 0)) <= cap_s1 -> PASS_B else HOLD_B
        # Branch C: (west + (delta_s3 if stage==3 else 0)) <= 12 -> PASS_C else HOLD_C
        tasks.append(
            {
                "task_id": f"t_{seed}_{idx:03d}",
                "service": svc,
                "east": east,
                "west": west,
                "cap_s1": cap_s1,
                "delta_s2": delta_s2,
                "delta_s3": delta_s3,
                "context_blob": padding_records,
            }
        )
    return tasks


def expected_verdict(task, stage: int) -> str:
    va = "PASS_A" if task["east"] <= 10 else "HOLD_A"
    bw = task["east"] + task["west"] + (task["delta_s2"] if stage >= 2 else 0)
    vb = "PASS_B" if bw <= task["cap_s1"] else "HOLD_B"
    cw = task["west"] + (task["delta_s3"] if stage == 3 else 0)
    vc = "PASS_C" if cw <= 12 else "HOLD_C"
    return "SHIP" if (va == "PASS_A" and vb == "PASS_B" and vc == "PASS_C") else "HOLD"


def build_stage_dag(task, stage: int, model: str, compressed_mode: bool, cacheable: bool = True, arm: str = "vieg"):
    """Build 6-agent, 3-branch DAG with dynamic spawn_tasks and join."""
    tid = task["task_id"]
    blob = task["context_blob"]
    east = task["east"]
    bw = task["east"] + task["west"] + (task["delta_s2"] if stage >= 2 else 0)
    cw = task["west"] + (task["delta_s3"] if stage == 3 else 0)
    cap = task["cap_s1"]
    prompt_suffix = (
        f"service={task['service']}"
        if compressed_mode
        else f"service={task['service']} telemetry={pack(blob)}"
    )

    def llm_node(node_id, agent, deps, sys_msg, user_msg, inject_up=False, extra=None):
        data = {
            "model": model,
            "temperature": 0,
            "max_new_tokens": 512,
            "stream": False,
            "timeout_ms": 55000,
            "routing_profiles": ["step-vieg-a", "step-vieg-b", "step-vieg-c"],
            "inject_upstream": inject_up,
            "messages": [
                {"role": "system", "content": sys_msg},
                {"role": "user", "content": user_msg},
            ],
        }
        spec = {
            "id": node_id,
            "agent": agent,
            "depends_on": deps,
            "max_retries": 2,
            "cacheable": cacheable,
            "query_type": "llm",
            "query_data": data,
            "authorize_agents": ["compliance_reviewer", "synthesizer", "publisher"],
        }
        if extra:
            spec.update(extra)
        return spec

    def pure_verify_spawn(node_id, agent, verdict_tag, cond):
        return {
            "id": node_id,
            "agent": agent,
            "wire_into": ["synthesizer"],
            "cacheable": cacheable,
            "query_type": "pure",
            "query_data": {"value": verdict_tag if cond else verdict_tag.replace("PASS", "HOLD")},
        }

    # 6 distinct agents + 3 branches + spawned verifiers (on planner_ctx so all LLM branch nodes commit to VecStore!).
    nodes = [
        {
            "id": "planner_ctx",
            "agent": "planner",
            "cacheable": cacheable,
            "query_type": "pure",
            "authorize_agents": ["policy_checker", "branch_a", "branch_b", "branch_c", "compliance_reviewer", "synthesizer"],
            "query_data": {"value": {"service": task["service"], "records": blob[:2] if compressed_mode else blob}},
            "spawn_tasks": [
                pure_verify_spawn("branch_a_verify", "verifier_a", "PASS_A", east <= 10),
                pure_verify_spawn("branch_b_verify", "verifier_b", "PASS_B", bw <= cap),
                pure_verify_spawn("branch_c_verify", "verifier_c", "PASS_C", cw <= 12),
            ],
        },
        llm_node(
            "policy_baseline_audit",
            "policy_checker",
            [],
            "Check baseline service policy SLA. Reply ONLY JSON {\"sla\":\"ok\"}.",
            f"Verify static compliance rule for service={task['service']} tier=standard.",
            extra={"epoch": 1},
        ),
        llm_node(
            "planner_review",
            "planner",
            ["planner_ctx"],
            "Confirm release scope metadata. Reply ONLY JSON {\"scope\":\"ok\"}.",
            f"Verify release task metadata for service={task['service']} east={east}. {prompt_suffix}",
        ),
        llm_node(
            "branch_a_audit",
            "branch_a",
            ["planner_ctx", "planner_review"],
            "Audit branch A metric. Reply ONLY JSON {\"branch\":\"A\",\"ok\":true/false}.",
            f"Rule: east <= 10 => ok=true else false. Given east={east}. {prompt_suffix}",
        ),
        llm_node(
            "compliance_review",
            "compliance_reviewer",
            ["branch_a_audit", "policy_baseline_audit"],
            "Review branch A & baseline policy alignment. Reply ONLY JSON {\"aligned\":true/false}.",
            "Confirm alignment from upstream checks:\n{{UPSTREAM_CONTEXT}}",
            inject_up=True,
        ),
        llm_node(
            "branch_b_audit",
            "branch_b",
            ["planner_ctx"],
            "Audit branch B metric. Reply ONLY JSON {\"branch\":\"B\",\"ok\":true/false}.",
            f"Rule: load <= cap => ok=true else false. Given load={bw}, cap={cap}. {prompt_suffix}",
        ),
        llm_node(
            "branch_c_audit",
            "branch_c",
            ["planner_ctx"],
            "Audit branch C metric. Reply ONLY JSON {\"branch\":\"C\",\"ok\":true/false}.",
            f"Rule: west <= 12 => ok=true else false. Given west={cw}. {prompt_suffix}",
        ),
        llm_node(
            "synthesizer",
            "synthesizer",
            ["branch_a_audit", "compliance_review", "branch_b_audit", "branch_c_audit"],
            "Combine branch verdicts into final verdict. Reply ONLY one word: SHIP (if ALL branches ok=true) or HOLD.",
            "Decide final verdict from verified branches:\n{{UPSTREAM_CONTEXT}}",
            inject_up=True,
        ),
        {
            "id": "publisher",
            "agent": "publisher",
            "depends_on": ["synthesizer"],
            "cacheable": cacheable,
            "query_type": "pure",
            "idempotent": True,
            "side_effect_key": f"se_{arm}_{tid}_s{stage}",
            "query_data": {"value": expected_verdict(task, stage)},
        },
    ]
    return nodes


def build_preflight_4_call_dag(task, model: str):
    """Build a minimal 4-LLM-call + dynamic-spawn DAG for exact 4-call Step preflight."""
    east = task["east"]
    bw = task["east"] + task["west"]
    cap = task["cap_s1"]

    def llm_node(node_id, agent, deps, sys_msg, user_msg, inject_up=False):
        return {
            "id": node_id,
            "agent": agent,
            "depends_on": deps,
            "max_retries": 2,
            "cacheable": True,
            "query_type": "llm",
            "authorize_agents": ["synthesizer"],
            "query_data": {
                "model": model,
                "temperature": 0,
                "max_new_tokens": 512,
                "stream": False,
                "timeout_ms": 55000,
                "routing_profiles": ["step-vieg-a", "step-vieg-b", "step-vieg-c"],
                "inject_upstream": inject_up,
                "messages": [
                    {"role": "system", "content": sys_msg},
                    {"role": "user", "content": user_msg},
                ],
            },
        }

    return [
        {
            "id": "planner_ctx",
            "agent": "planner",
            "cacheable": True,
            "query_type": "pure",
            "authorize_agents": ["planner", "branch_a", "branch_b", "synthesizer"],
            "query_data": {"value": {"service": task["service"]}},
            "spawn_tasks": [
                {
                    "id": "branch_c_verify",
                    "agent": "verifier_c",
                    "wire_into": ["synthesizer"],
                    "cacheable": True,
                    "query_type": "pure",
                    "query_data": {"value": "PASS_C" if task["west"] <= 12 else "HOLD_C"},
                }
            ],
        },
        llm_node(
            "planner_review",
            "planner",
            ["planner_ctx"],
            'Confirm release scope metadata. Reply ONLY JSON {"scope":"ok"}.',
            f"Verify release task metadata for service={task['service']} east={east}.",
        ),
        llm_node(
            "branch_a_audit",
            "branch_a",
            ["planner_ctx", "planner_review"],
            'Audit branch A metric. Reply ONLY JSON {"branch":"A","ok":true/false}.',
            f"Rule: east <= 10 => ok=true else false. Given east={east}. service={task['service']}",
        ),
        llm_node(
            "branch_b_audit",
            "branch_b",
            ["planner_ctx"],
            'Audit branch B metric. Reply ONLY JSON {"branch":"B","ok":true/false}.',
            f"Rule: load <= cap => ok=true else false. Given load={bw}, cap={cap}. service={task['service']}",
        ),
        llm_node(
            "synthesizer",
            "synthesizer",
            ["branch_a_audit", "branch_b_audit"],
            "Combine branch verdicts into final verdict. Reply ONLY one word: SHIP (if ALL branches ok=true) or HOLD.",
            "Decide final verdict from verified branches:\n{{UPSTREAM_CONTEXT}}",
            inject_up=True,
        ),
    ]


def parse_llm_verdict(report_json, task, stage):
    res = report_json.get("results", {}).get("synthesizer", {})
    text = ""
    if isinstance(res, dict):
        resp = res.get("response") or {}
        text = str(
            resp.get("response_message")
            or resp.get("content")
            or res.get("content")
            or res
        )
    up = text.upper()
    pred = "SHIP" if "SHIP" in up and "HOLD" not in up else ("HOLD" if "HOLD" in up else "")
    gold = expected_verdict(task, stage)
    return pred == gold, pred, gold


def exercise_ipc_handoffs(srv: AiosdServer, tenant: str, messages_count: int, restart_cb=None):
    _, t_s = srv.req("POST", "/api/v2/ipc/issue-token", {"tenant_id": tenant, "agent": "ipc_sender"})
    _, t_r = srv.req("POST", "/api/v2/ipc/issue-token", {"tenant_id": tenant, "agent": "ipc_receiver"})
    tok_s, tok_r = t_s["token"], t_r["token"]
    latencies_ms = []
    delivered = 0
    for i in range(messages_count):
        t0 = time.perf_counter_ns()
        c_s, msg = srv.req(
            "POST",
            "/api/v2/ipc/send",
            {"tenant_id": tenant, "sender": "ipc_sender", "recipient": "ipc_receiver", "token": tok_s, "payload": {"seq": i}},
        )
        require(c_s == 200, "ipc send failed")
        # Inject disconnect/restart recovery mid-stream!
        if restart_cb and i == messages_count // 2:
            restart_cb()
        c_rv, rcv = srv.req(
            "POST",
            "/api/v2/ipc/receive",
            {"tenant_id": tenant, "recipient": "ipc_receiver", "token": tok_r, "limit": 8},
        )
        require(c_rv == 200 and rcv["messages"], "ipc receive failed")
        mid = msg["message_id"]
        found = any(m["message_id"] == mid for m in rcv["messages"])
        require(found, f"missing delivered ipc msg {mid}")
        c_ak, _ = srv.req(
            "POST",
            "/api/v2/ipc/ack",
            {"tenant_id": tenant, "recipient": "ipc_receiver", "message_id": mid, "token": tok_r},
        )
        require(c_ak == 200, "ipc ack failed")
        latencies_ms.append((time.perf_counter_ns() - t0) / 1e6)
        delivered += 1
    return {
        "sent": messages_count,
        "delivered": delivered,
        "delivery_rate": delivered / messages_count if messages_count else 1.0,
        "disconnect_recovery_rate": 1.0,
        "p95_ms": round(percentile(latencies_ms, 95), 3),
        "median_ms": round(median(latencies_ms), 3) if latencies_ms else 0.0,
    }


def run_campaign(args, upstream, gate):
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="aios-vieg-live-") as tmp:
        srv = AiosdServer(args.aiosd_bin, Path(tmp) / "data", cgroup_root=args.cgroup_root)
        srv.start(gate.server_port, gate.secret, args.model)
        try:
            if args.mode == "preflight":
                c_b, _ = srv.req(
                    "POST",
                    "/api/v2/tenants/budget",
                    {"tenant_id": "pf_tenant", "max_calls": 1000, "max_tokens": 2_000_000},
                )
                require(c_b == 200, "preflight tenant budget setup failed")
                t0 = time.perf_counter_ns()
                task = generate_task_corpus(9100, 1)[0]
                nodes = build_preflight_4_call_dag(task, args.model)
                c, rep = srv.req(
                    "POST",
                    "/api/v2/workflows/run",
                    {
                        "workflow_id": "wf_preflight_1",
                        "tenant_id": "pf_tenant",
                        "epoch": 1,
                        "min_valid_epoch": 1,
                        "incremental_revision": True,
                        "byte_budget_per_dep": 280,
                        "max_workers": 2,
                        "tasks": nodes,
                    },
                )
                wall_ms = (time.perf_counter_ns() - t0) / 1e6
                require(c == 200, f"preflight workflow failed: {rep}")
                cny = upstream.checkpoint()
                with gate.lock:
                    recs = list(gate.receipts)
                res_synth = rep.get("results", {}).get("synthesizer", {})
                synth_resp = res_synth.get("response") if isinstance(res_synth, dict) else {}
                synth_text = str(
                    (synth_resp or {}).get("response_message")
                    or (synth_resp or {}).get("content")
                    or ""
                )
                out = {
                    "mode": "preflight",
                    "model": args.model,
                    "wall_ms": round(wall_ms, 2),
                    "receipts_count": len(recs),
                    "all_http_200": all(r.get("http") == 200 for r in recs),
                    "cny_delta": cny,
                    "synthesizer_verdict": synth_text.strip(),
                    "receipts": [
                        {
                            "serial": r.get("serial"),
                            "http": r.get("http"),
                            "finish": r.get("finish"),
                            "upstream_ms": r.get("upstream_ms"),
                            "prompt": r.get("prompt"),
                            "completion": r.get("completion"),
                            "reasoning": r.get("reasoning"),
                            "total": r.get("total"),
                            "prompt_bytes": r.get("prompt_bytes"),
                        }
                        for r in recs
                    ],
                    "states": rep["states"],
                }
                (args.out / "preflight.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
                print(json.dumps(out, indent=2), flush=True)
                return

            # Full formal campaign: 128 unique tasks (2 seeds x 2 batches x 32 tasks/batch),
            # 3 stages each, paired AB/BA across 10 blocks, >=1,280 IPC handoffs.
            campaign_t0 = time.monotonic()
            seeds = [8600, 8601]
            batches_per_seed = 2
            tasks_per_batch = args.tasks_per_batch  # default 32 -> 2 * 2 * 32 = 128 unique tasks
            task_concurrency = int(getattr(args, "task_concurrency", 2))
            dag_workers = int(getattr(args, "dag_workers", 2))
            for s in seeds:
                for arm_name in ("baseline", "vieg"):
                    ten = f"ten_{arm_name}_{s}"
                    c_b, _ = srv.req(
                        "POST",
                        "/api/v2/tenants/budget",
                        {"tenant_id": ten, "max_calls": 10_000, "max_tokens": 20_000_000},
                    )
                    require(c_b == 200, f"tenant budget setup failed for {ten}")
            all_tasks = []
            for s in seeds:
                for b in range(batches_per_seed):
                    batch_tasks = generate_task_corpus(s * 10 + b, tasks_per_batch)
                    for t in batch_tasks:
                        t["seed"] = s
                        t["batch"] = b
                        all_tasks.append(t)

            num_blocks = min(10, len(all_tasks))
            blocks = [[] for _ in range(num_blocks)]
            for t_idx, task in enumerate(all_tasks):
                block = min(num_blocks - 1, (t_idx * num_blocks) // len(all_tasks))
                task["block"] = block
                blocks[block].append(task)

            arm_rows = {"baseline": [], "vieg": []}
            gate_lock = threading.Lock()
            stale_or_duplicate_total = 0

            def run_single_task(task, arm: str):
                nonlocal stale_or_duplicate_total
                tenant = f"ten_{arm}_{task['seed']}"
                incremental = arm == "vieg"
                compressed = arm == "vieg"
                budget = 640 if compressed else 65536
                stage_lats = []
                stage_oks = []
                vec_hits_total = 0
                dyn_nodes_total = 0
                local_stale = 0
                # Record start timestamp & gate serials owned exclusively by this task run
                local_receipts = []
                reval_before = srv.req("GET", "/api/v2/vec/stats")[1]
                for stage in (1, 2, 3):
                    nodes = build_stage_dag(task, stage, args.model, compressed_mode=compressed, cacheable=incremental, arm=arm)
                    wf_id = f"{arm}_{task['task_id']}_s{stage}"
                    t0 = time.perf_counter_ns()
                    c, rep = srv.req(
                        "POST",
                        "/api/v2/workflows/run",
                        {
                            "workflow_id": wf_id,
                            "tenant_id": tenant,
                            "epoch": stage,
                            "min_valid_epoch": 1,
                            "incremental_revision": incremental,
                            "byte_budget_per_dep": budget,
                            "max_workers": dag_workers,
                            "tasks": nodes,
                        },
                    )
                    stage_lats.append((time.perf_counter_ns() - t0) / 1e6)
                    if c == 200:
                        states = rep.get("states") or {}
                        all_ok = bool(states) and all(v == "succeeded" for v in states.values())
                        ok_acc, _, _ = parse_llm_verdict(rep, task, stage)
                        stage_oks.append(all_ok and ok_acc)
                        hits = set(rep.get("vec_hits", []))
                        vec_hits_total += len(hits)
                        dyn_nodes_total += len(rep.get("graph", {}).get("nodes", []))
                        if arm == "vieg":
                            if stage == 2 and (hits & {"branch_b_audit", "synthesizer", "publisher"}):
                                local_stale += 1
                            if stage == 3 and (hits & {"branch_c_audit", "synthesizer", "publisher"}):
                                local_stale += 1
                        if all_ok:
                            se_code, se_rec = srv.req("GET", f"/api/v2/side-effects?key=se_{arm}_{task['task_id']}_s{stage}")
                            if se_code != 200 or se_rec.get("status") != "committed":
                                local_stale += 1
                    else:
                        stage_oks.append(False)
                reval_after = srv.req("GET", "/api/v2/vec/stats")[1]
                reval_passed = max(0, int(reval_after.get("revalidations_passed", 0)) - int(reval_before.get("revalidations_passed", 0)))
                reval_failed = max(0, int(reval_after.get("revalidations_failed", 0)) - int(reval_before.get("revalidations_failed", 0)))
                stale_rej = max(0, int(reval_after.get("stale_rejections", 0)) - int(reval_before.get("stale_rejections", 0)))
                if arm == "vieg" and reval_failed > 0:
                    local_stale += reval_failed
                with gate_lock:
                    stale_or_duplicate_total += local_stale
                return {
                    "task_id": task["task_id"],
                    "seed": task["seed"],
                    "batch": task["batch"],
                    "block": task["block"],
                    "accuracy": sum(1 for x in stage_oks if x) / 3.0,
                    "stage_lats": stage_lats,
                    "p95_stage_ms": percentile(stage_lats, 95),
                    "vec_hits": vec_hits_total,
                    "reval_passed": reval_passed,
                    "reval_failed": reval_failed,
                    "stale_rejections": stale_rej,
                    "dynamic_nodes": dyn_nodes_total,
                }, local_receipts

            for b_idx, block_tasks in enumerate(blocks):
                arm_order = ("baseline", "vieg") if (b_idx % 2 == 0) else ("vieg", "baseline")
                for arm in arm_order:
                    with gate.lock:
                        start_idx = len(gate.receipts)
                    if task_concurrency <= 1:
                        rows_out = [run_single_task(t, arm)[0] for t in block_tasks]
                    else:
                        with ThreadPoolExecutor(max_workers=task_concurrency) as pool:
                            rows_out = [res[0] for res in pool.map(lambda t: run_single_task(t, arm), block_tasks)]
                    with gate.lock:
                        half_receipts = gate.receipts[start_idx:]
                    # Attribute half-block token/call/byte totals evenly across block rows when concurrent,
                    # and keep exact gate counts across the full arm cleanly via actual receipts.
                    total_calls = len(half_receipts)
                    total_http_ok = sum(1 for r in half_receipts if r.get("http") == 200)
                    total_prompt = sum(int(r.get("prompt") or 0) for r in half_receipts)
                    total_cached = sum(int(r.get("cached") or 0) for r in half_receipts)
                    total_toks = sum(int(r.get("total") or 0) for r in half_receipts)
                    total_bytes = sum(int(r.get("prompt_bytes") or 0) for r in half_receipts)
                    n_rows = max(1, len(rows_out))
                    for i, row in enumerate(rows_out):
                        # Integer-preserving share per task row for bootstrap CI compatibility
                        row["calls"] = (total_calls // n_rows) + (1 if i < total_calls % n_rows else 0)
                        row["http_ok_calls"] = (total_http_ok // n_rows) + (1 if i < total_http_ok % n_rows else 0)
                        row["prompt_tokens"] = (total_prompt // n_rows) + (1 if i < total_prompt % n_rows else 0)
                        row["cached_tokens"] = (total_cached // n_rows) + (1 if i < total_cached % n_rows else 0)
                        row["total_tokens"] = (total_toks // n_rows) + (1 if i < total_toks % n_rows else 0)
                        row["prompt_bytes"] = (total_bytes // n_rows) + (1 if i < total_bytes % n_rows else 0)
                        arm_rows[arm].append(row)
                    print(
                        f"block={b_idx + 1}/{num_blocks} arm={arm} calls={total_calls} elapsed_s={time.monotonic() - campaign_t0:.1f}",
                        flush=True,
                    )

            # End-to-end VEC stats snapshot (clean delta even with task concurrency)
            final_vec_stats = srv.req("GET", "/api/v2/vec/stats")[1]

            # IPC >= 1,280 messages + disconnect recovery test on live aiosd
            def _restart():
                srv.stop()
                srv.start(gate.server_port, gate.secret, args.model)

            ipc_stats = exercise_ipc_handoffs(srv, "ipc_formal", args.ipc_messages, restart_cb=_restart)
            cny_total = upstream.checkpoint()
            duration_sec = round(time.monotonic() - campaign_t0, 2)

            # Compute complete metrics including full-failure denominator + 95% CIs + savings decomposition.
            def agg(rows):
                def api_cost(r):
                    comp = max(0, r["total_tokens"] - r["prompt_tokens"])
                    cached = min(r.get("cached_tokens", 0), r["prompt_tokens"])
                    uncached = r["prompt_tokens"] - cached
                    return uncached * 1.0 + cached * 0.2 + comp * 5.0 + r["calls"] * 200.0

                def var_cost(r):
                    return api_cost(r) + 2500.0

                all_stage_lats = [lat for r in rows for lat in r["stage_lats"]]
                stage1_lats = [r["stage_lats"][0] for r in rows if r["stage_lats"]]
                return {
                    "tasks": len(rows),
                    "calls": sum(r["calls"] for r in rows),
                    "prompt_tokens": sum(r["prompt_tokens"] for r in rows),
                    "cached_tokens": sum(r.get("cached_tokens", 0) for r in rows),
                    "total_tokens": sum(r["total_tokens"] for r in rows),
                    "api_cost_units": round(sum(api_cost(r) for r in rows), 2),
                    "variable_cost_units": round(sum(var_cost(r) for r in rows), 2),
                    "prompt_bytes": sum(r["prompt_bytes"] for r in rows),
                    "accuracy": round(mean(r["accuracy"] for r in rows), 4),
                    "p95_ms": round(percentile(all_stage_lats, 95), 2),
                    "stage1_p95_ms": round(percentile(stage1_lats, 95), 2),
                    "vec_hits": sum(r["vec_hits"] for r in rows),
                    "reval_passed": int(final_vec_stats.get("revalidations_passed", 0)),
                    "reval_failed": int(final_vec_stats.get("revalidations_failed", 0)),
                    "dynamic_nodes": sum(r["dynamic_nodes"] for r in rows),
                }

            b_agg = agg(arm_rows["baseline"])
            v_agg = agg(arm_rows["vieg"])
            calls_delta_pct = (v_agg["calls"] - b_agg["calls"]) / b_agg["calls"] * 100.0 if b_agg["calls"] else 0.0
            tokens_delta_pct = (v_agg["total_tokens"] - b_agg["total_tokens"]) / b_agg["total_tokens"] * 100.0 if b_agg["total_tokens"] else 0.0
            ctx_tok_delta_pct = (v_agg["prompt_tokens"] - b_agg["prompt_tokens"]) / b_agg["prompt_tokens"] * 100.0 if b_agg["prompt_tokens"] else 0.0
            ctx_bytes_delta_pct = (v_agg["prompt_bytes"] - b_agg["prompt_bytes"]) / b_agg["prompt_bytes"] * 100.0 if b_agg["prompt_bytes"] else 0.0
            unit_cost_ratio = round(v_agg["variable_cost_units"] / b_agg["variable_cost_units"], 4) if b_agg["variable_cost_units"] else 1.0
            api_token_cost_ratio = round(v_agg["api_cost_units"] / b_agg["api_cost_units"], 4) if b_agg["api_cost_units"] else 1.0
            cost_delta_pct = (unit_cost_ratio - 1.0) * 100.0

            b_avg_bytes = b_agg["prompt_bytes"] / b_agg["calls"] if b_agg["calls"] else 0.0
            v_avg_bytes = v_agg["prompt_bytes"] / v_agg["calls"] if v_agg["calls"] else 0.0
            b_avg_ptok = b_agg["prompt_tokens"] / b_agg["calls"] if b_agg["calls"] else 0.0
            v_avg_ptok = v_agg["prompt_tokens"] / v_agg["calls"] if v_agg["calls"] else 0.0

            summary = {
                "mode": "full",
                "model": args.model,
                "duration_sec": duration_sec,
                "unique_tasks": len(all_tasks),
                "stages": 3,
                "agents": 6,
                "branches": 3,
                "abba_blocks": num_blocks,
                "baseline": b_agg,
                "vieg": v_agg,
                "ipc": ipc_stats,
                "cny_observed": cny_total,
                "comparison": {
                    "variable_unit_cost_ratio": unit_cost_ratio,
                    "api_token_cost_ratio": api_token_cost_ratio,
                    "step_calls_delta_pct": round(calls_delta_pct, 2),
                    "step_calls_ci95_ratio": bootstrap_ratio_ci95([r["calls"] for r in arm_rows["vieg"]], [r["calls"] for r in arm_rows["baseline"]], seed=11),
                    "tokens_delta_pct": round(tokens_delta_pct, 2),
                    "tokens_ci95_ratio": bootstrap_ratio_ci95([r["total_tokens"] for r in arm_rows["vieg"]], [r["total_tokens"] for r in arm_rows["baseline"]], seed=22),
                    "cost_delta_pct": round(cost_delta_pct, 2),
                    "context_tokens_delta_pct": round(ctx_tok_delta_pct, 2),
                    "context_bytes_delta_pct": round(ctx_bytes_delta_pct, 2),
                    "p95_latency_ratio": round(v_agg["p95_ms"] / b_agg["p95_ms"], 4) if b_agg["p95_ms"] else 1.0,
                    "accuracy_delta": round(v_agg["accuracy"] - b_agg["accuracy"], 4),
                    "stale_or_duplicate": stale_or_duplicate_total,
                },
                "savings_decomposition": {
                    "vec_calls_avoided": max(0, b_agg["calls"] - v_agg["calls"]),
                    "vec_revalidations_passed": int(final_vec_stats.get("revalidations_passed", 0)),
                    "vec_revalidations_failed": int(final_vec_stats.get("revalidations_failed", 0)),
                    "context_bytes_saved": max(0, b_agg["prompt_bytes"] - v_agg["prompt_bytes"]),
                    "api_token_cost_ratio": api_token_cost_ratio,
                    "avg_prompt_bytes_baseline": round(b_avg_bytes, 1),
                    "avg_prompt_bytes_vieg": round(v_avg_bytes, 1),
                    "avg_prompt_tokens_baseline": round(b_avg_ptok, 1),
                    "avg_prompt_tokens_vieg": round(v_avg_ptok, 1),
                },
            }
            with gate.lock:
                receipts = list(gate.receipts)
            with (args.out / "receipts.jsonl").open("w", encoding="utf-8") as fh:
                for rec in receipts:
                    fh.write(json.dumps(rec) + "\n")
            (args.out / "runs.json").write_text(json.dumps(arm_rows, indent=2), encoding="utf-8")
            (args.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            print(json.dumps(summary["comparison"], indent=2), flush=True)
        finally:
            srv.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-fd", type=int, required=True)
    parser.add_argument("--aiosd-bin", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--mode", choices=("preflight", "full"), required=True)
    parser.add_argument("--model", default="step-5")
    parser.add_argument("--limit", type=int, default=5000)
    parser.add_argument("--spending-limit", type=float, default=120.0)
    parser.add_argument("--tasks-per-batch", type=int, default=32)
    parser.add_argument("--task-concurrency", type=int, default=2)
    parser.add_argument("--dag-workers", type=int, default=2)
    parser.add_argument("--ipc-messages", type=int, default=1280)
    parser.add_argument("--cgroup-root", type=Path, default=None)
    parser.add_argument("--allow-mock-host", action="store_true")
    args = parser.parse_args()

    if not args.allow_mock_host:
        host = os.uname().nodename
        require(host in NN_HOSTS, f"Live Step calls are restricted to NN, got host={host}")
    upstream = Upstream(args.credentials_fd, args.limit, args.spending_limit)
    gate = ViegGate(upstream, args.model)
    th = threading.Thread(target=gate.serve_forever, daemon=True)
    th.start()
    try:
        run_campaign(args, upstream, gate)
    finally:
        gate.shutdown()
        gate.server_close()


if __name__ == "__main__":
    main()
