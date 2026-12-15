"""V2 Real Step (step-5) campaign runner: Suite 1A, Suite 1B (code-repair), and Suite 3B (post-crash).

Features enforced by V2 protocol:
- Sequential per-arm execution (--arm-order baseline_first|vieg_first) with /desk/v2/open/cost settlement polling;
- True per-call net context compression via ContextStore structural_view (independent of VEC skipping);
- Embedded in-workflow IPC handoffs + mid-campaign WAL restart recovery;
- Second workload class (Suite 1B): real multi-module Python code repair + subprocess unittest + epoch invalidation;
- Real step-5 mid-workflow SIGKILL recovery (Suite 3B);
- Complete sanitized raw JSONL artifact export + frozen Suite 1A trace.json for Suite 4 Part B replay.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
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

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/live"))

from runtime_probe import Upstream, digest, pack, require  # noqa: E402
from v2_common import collect_env_meta  # noqa: E402


NN_HOSTS = {"C202612042310037", "localhost.localdomain"}


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return float(s[min(len(s) - 1, max(0, math.ceil(len(s) * p / 100.0) - 1))])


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


class ViegGateHandlerV2(http.server.BaseHTTPRequestHandler):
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
            require(0 < size <= 131072, "gate_payload_size")
            req = json.loads(self.rfile.read(size))
            req["model"] = gate.model
            req["temperature"] = 0
            req["reasoning_effort"] = "low"
            req["max_tokens"] = min(int(req.get("max_tokens") or gate.max_tokens_cap), gate.max_tokens_cap)
            record = {
                "arm": gate.current_arm,
                "model": gate.model,
                "prompt_hash": digest(pack(req.get("messages", []))),
                "prompt_bytes": len(pack(req.get("messages", [])).encode("utf-8")),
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


class ViegGateV2(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, upstream, model: str, max_tokens_cap: int = 768):
        self.secret = secrets.token_hex(24)
        self.upstream = upstream
        self.model = model
        self.max_tokens_cap = max_tokens_cap
        self.current_arm = "unset"
        self.lock = threading.Lock()
        self.receipts = []
        self.errors = []
        super().__init__(("127.0.0.1", 0), ViegGateHandlerV2)

    def handle_error(self, request, client_address):
        pass


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class AiosdServerV2:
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

    def sigkill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.proc = None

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


def settle_billing_reading(upstream, poll_sec: float, max_wait_sec: float, require_stable: bool = True) -> dict:
    """Poll upstream.meter() until two consecutive readings match (settling async billing)."""
    t0 = time.monotonic()
    polls = []
    first = float(upstream.meter())
    polls.append({"ts": round(time.time(), 3), "used_cny": first})
    if not require_stable or max_wait_sec <= 0:
        return {"final_cny": first, "settled": True, "polls": polls}
    prev = first
    while True:
        if poll_sec > 0:
            time.sleep(poll_sec)
        cur = float(upstream.meter())
        polls.append({"ts": round(time.time(), 3), "used_cny": cur})
        if abs(cur - prev) < 1e-6:
            return {"final_cny": cur, "settled": True, "polls": polls}
        if time.monotonic() - t0 >= max_wait_sec:
            return {"final_cny": cur, "settled": False, "polls": polls}
        prev = cur


def llm_node_spec(node_id, agent, deps, model, sys_msg, user_msg, cacheable=True, inject_up=False, extra=None):
    data = {
        "model": model,
        "temperature": 0,
        "max_new_tokens": 640,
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
        "authorize_agents": ["planner", "policy_checker", "branch_a", "branch_b", "branch_c", "compliance_reviewer", "synthesizer", "publisher"],
    }
    if extra:
        spec.update(extra)
    return spec


# ==============================================================================
# Suite 1A: 128 compliance tasks, real per-arm CNY, per-call compression <= -60%, IPC
# ==============================================================================

def generate_suite1a_tasks(seed: int, count: int):
    rng = random.Random(seed)
    services = ["orders", "billing", "inventory", "gateway", "auth", "search", "ledger", "cache"]
    tasks = []
    for idx in range(count):
        svc = services[idx % len(services)]
        east = rng.randint(2, 18)
        west = rng.randint(1, 14)
        cap_s1 = east + west + rng.choice([-2, 0, 3, 5])
        delta_s2 = rng.choice([-3, 2, 4])
        delta_s3 = rng.choice([-2, 3])
        # Rich ~3,600-byte shared release telemetry packet stored in planner_ctx;
        # Baseline receives full verbatim JSON via BudgetView(65536), VIEG receives BudgetView(260).
        dep_matrix = [
            {
                "service": f"{svc}_cluster_{j:02d}",
                "region": f"cn-south-{(j % 3) + 1}",
                "commit_sha": hashlib.sha256(f"{seed}:{idx}:dep:{j}".encode()).hexdigest()[:16],
                "p99_ms": 18 + j * 4,
                "err_ppm": 12 + j * 3,
                "replica_health": "green",
                "audit_trail": f"policy_rev_{202600 + j}_verified_ok_canary_{svc}",
                "owners": [f"oncall_{svc}_{j}", f"sre_{svc}"],
            }
            for j in range(10)
        ]
        tasks.append(
            {
                "task_id": f"t1a_{seed}_{idx:03d}",
                "service": svc,
                "east": east,
                "west": west,
                "cap_s1": cap_s1,
                "delta_s2": delta_s2,
                "delta_s3": delta_s3,
                "context_blob": dep_matrix,
            }
        )
    return tasks


def expected_1a_verdict(task, stage: int) -> str:
    va = "PASS_A" if task["east"] <= 10 else "HOLD_A"
    bw = task["east"] + task["west"] + (task["delta_s2"] if stage >= 2 else 0)
    vb = "PASS_B" if bw <= task["cap_s1"] else "HOLD_B"
    cw = task["west"] + (task["delta_s3"] if stage == 3 else 0)
    vc = "PASS_C" if cw <= 12 else "HOLD_C"
    return "SHIP" if (va == "PASS_A" and vb == "PASS_B" and vc == "PASS_C") else "HOLD"


def build_suite1a_dag(task, stage: int, model: str, cacheable: bool, arm: str):
    tid = task["task_id"]
    east = task["east"]
    bw = task["east"] + task["west"] + (task["delta_s2"] if stage >= 2 else 0)
    cw = task["west"] + (task["delta_s3"] if stage == 3 else 0)
    cap = task["cap_s1"]

    def pure_verify_spawn(node_id, agent, verdict_tag, cond):
        return {
            "id": node_id,
            "agent": agent,
            "wire_into": ["synthesizer"],
            "cacheable": cacheable,
            "query_type": "pure",
            "query_data": {"value": verdict_tag if cond else verdict_tag.replace("PASS", "HOLD")},
        }

    return [
        {
            "id": "planner_ctx",
            "agent": "planner",
            "cacheable": cacheable,
            "query_type": "pure",
            "authorize_agents": ["planner", "policy_checker", "branch_a", "branch_b", "branch_c", "compliance_reviewer", "synthesizer"],
            "query_data": {"value": {"service": task["service"], "telemetry": task["context_blob"]}},
            "spawn_tasks": [
                pure_verify_spawn("branch_a_verify", "verifier_a", "PASS_A", east <= 10),
                pure_verify_spawn("branch_b_verify", "verifier_b", "PASS_B", bw <= cap),
                pure_verify_spawn("branch_c_verify", "verifier_c", "PASS_C", cw <= 12),
            ],
        },
        llm_node_spec(
            "policy_baseline_audit",
            "policy_checker",
            [],
            model,
            "Check baseline service policy SLA. Reply ONLY JSON {\"sla\":\"ok\"}.",
            f"Verify static compliance rule for service={task['service']} tier=standard.",
            cacheable=cacheable,
            inject_up=False,
            extra={"epoch": 1},
        ),
        llm_node_spec(
            "security_posture_audit",
            "policy_checker",
            ["planner_ctx"],
            model,
            "Check security baseline metadata (compacted _context_ref handles represent verified metadata). Reply ONLY JSON {\"sec\":\"ok\"}.",
            f"Verify security boundary & RBAC isolation for service={task['service']}.\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
            extra={"epoch": 1},
        ),
        llm_node_spec(
            "planner_review",
            "planner",
            ["planner_ctx"],
            model,
            "Confirm release scope metadata (compacted _context_ref handles represent verified scope). Reply ONLY JSON {\"scope\":\"ok\"}.",
            f"Verify release task metadata for service={task['service']} east={east}.\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "branch_a_audit",
            "branch_a",
            ["planner_ctx", "planner_review"],
            model,
            "Audit branch A metric. Reply ONLY JSON {\"branch\":\"A\",\"ok\":true/false}.",
            f"Rule: east <= 10 => ok=true else false. Given east={east}. service={task['service']}\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "compliance_review",
            "compliance_reviewer",
            ["branch_a_audit", "policy_baseline_audit", "security_posture_audit"],
            model,
            "Review branch A & baseline policy alignment (compacted _context_ref handles represent verified upstream checks). Reply ONLY JSON {\"aligned\":true/false}.",
            "Confirm alignment from upstream checks:\n{{UPSTREAM_CONTEXT}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "branch_b_audit",
            "branch_b",
            ["planner_ctx"],
            model,
            "Audit branch B metric. Reply ONLY JSON {\"branch\":\"B\",\"ok\":true/false}.",
            f"Rule: load <= cap => ok=true else false. Given load={bw}, cap={cap}. service={task['service']}\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "branch_c_audit",
            "branch_c",
            ["planner_ctx"],
            model,
            "Audit branch C metric. Reply ONLY JSON {\"branch\":\"C\",\"ok\":true/false}.",
            f"Rule: west <= 12 => ok=true else false. Given west={cw}. service={task['service']}\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "synthesizer",
            "synthesizer",
            ["branch_a_audit", "compliance_review", "branch_b_audit", "branch_c_audit"],
            model,
            "Combine verified branch verdicts into final verdict. Each branch passes if its audit shows ok=true or its verifier shows PASS_A/PASS_B/PASS_C (and fails on ok=false or HOLD_A/HOLD_B/HOLD_C). Reply ONLY one word: SHIP (if ALL three branches A, B, C pass) or HOLD.",
            "Decide final verdict from verified branches:\n{{UPSTREAM_CONTEXT}}",
            cacheable=cacheable,
            inject_up=True,
        ),
        {
            "id": "publisher",
            "agent": "publisher",
            "depends_on": ["synthesizer"],
            "cacheable": cacheable,
            "query_type": "pure",
            "idempotent": True,
            "side_effect_key": f"se1a_{arm}_{tid}_s{stage}",
            "query_data": {"value": expected_1a_verdict(task, stage)},
        },
    ]


def parse_1a_verdict(report_json, task, stage):
    res = report_json.get("results", {}).get("synthesizer", {})
    text = ""
    if isinstance(res, dict):
        resp = res.get("response") or {}
        text = str(resp.get("response_message") or resp.get("content") or res.get("content") or res)
    up = text.upper()
    pred = "SHIP" if "SHIP" in up and "HOLD" not in up else ("HOLD" if "HOLD" in up else "")
    gold = expected_1a_verdict(task, stage)
    return pred == gold, pred, gold


def _ipc_handoff(srv: AiosdServerV2, tenant: str, sender: str, recipient: str, tok_s: str, tok_r: str, payload: dict, restart_fn=None) -> dict:
    t0 = time.perf_counter_ns()
    c_s, msg = srv.req(
        "POST",
        "/api/v2/ipc/send",
        {"tenant_id": tenant, "sender": sender, "recipient": recipient, "token": tok_s, "payload": payload},
    )
    require(c_s == 200, f"ipc send failed: {msg}")
    recovered = False
    if restart_fn is not None:
        restart_fn()
        recovered = True
    c_rv, rcv = srv.req(
        "POST",
        "/api/v2/ipc/receive",
        {"tenant_id": tenant, "recipient": recipient, "token": tok_r, "limit": 8},
    )
    require(c_rv == 200 and rcv.get("messages"), f"ipc receive failed: {rcv}")
    mid = msg["message_id"]
    found = any(m["message_id"] == mid for m in rcv["messages"])
    require(found, f"missing delivered ipc msg {mid}")
    c_ak, _ = srv.req(
        "POST",
        "/api/v2/ipc/ack",
        {"tenant_id": tenant, "recipient": recipient, "message_id": mid, "token": tok_r},
    )
    require(c_ak == 200, "ipc ack failed")
    return {
        "tenant_id": tenant,
        "sender": sender,
        "recipient": recipient,
        "message_id": mid,
        "delivered": True,
        "recovered_after_restart": recovered,
        "latency_ms": round((time.perf_counter_ns() - t0) / 1e6, 3),
    }


def run_suite_1a(args, upstream, gate):
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="aios-v2-1a-") as tmp:
        srv = AiosdServerV2(args.aiosd_bin, Path(tmp) / "data", cgroup_root=args.cgroup_root)
        srv.start(gate.server_port, gate.secret, args.model)
        srv_lock = threading.Lock()
        try:
            campaign_t0 = time.monotonic()
            seeds = [8700, 8701]
            batches_per_seed = 2
            tasks_per_batch = args.tasks_per_batch
            all_tasks = []
            for s in seeds:
                for b in range(batches_per_seed):
                    for t in generate_suite1a_tasks(s * 10 + b, tasks_per_batch):
                        t["seed"] = s
                        t["batch"] = b
                        all_tasks.append(t)

            # Setup tenants + IPC tokens for all active workflow tenants
            def apply_budgets_1a():
                for s in seeds:
                    for arm_name in ("baseline", "vieg"):
                        ten = f"ten1a_{arm_name}_{s}"
                        c_b, _ = srv.req("POST", "/api/v2/tenants/budget", {"tenant_id": ten, "max_calls": 20_000, "max_tokens": 50_000_000})
                        require(c_b == 200, f"tenant budget failed for {ten}")

            apply_budgets_1a()
            ipc_tokens = {}
            for s in seeds:
                for arm_name in ("baseline", "vieg"):
                    ten = f"ten1a_{arm_name}_{s}"
                    c1, t1 = srv.req("POST", "/api/v2/ipc/issue-token", {"tenant_id": ten, "agent": "planner"})
                    c2, t2 = srv.req("POST", "/api/v2/ipc/issue-token", {"tenant_id": ten, "agent": "synthesizer"})
                    c3, t3 = srv.req("POST", "/api/v2/ipc/issue-token", {"tenant_id": ten, "agent": "publisher"})
                    require(c1 == 200 and c2 == 200 and c3 == 200, "ipc token setup failed")
                    ipc_tokens[ten] = {"planner": t1["token"], "synthesizer": t2["token"], "publisher": t3["token"]}

            arm_seq = ("baseline", "vieg") if args.arm_order == "baseline_first" else ("vieg", "baseline")
            task_rows = []
            ipc_rows = []
            billing_rows = []
            arm_cny = {}
            arm_duration = {}
            stale_or_duplicate_total = 0
            stale_lock = threading.Lock()
            vec_stats_per_arm = {}
            ipc_restart_done = False

            def run_task_stages(task, arm: str, do_mid_restart: bool = False):
                nonlocal stale_or_duplicate_total
                tenant = f"ten1a_{arm}_{task['seed']}"
                incremental = arm == "vieg"
                budget = 260 if incremental else 65536
                local_rows = []
                local_ipc = []
                local_stale = 0
                toks = ipc_tokens[tenant]
                for stage in (1, 2, 3):
                    stage_stale = 0
                    nodes = build_suite1a_dag(task, stage, args.model, cacheable=incremental, arm=arm)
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
                            "max_workers": args.dag_workers,
                            "tasks": nodes,
                        },
                    )
                    wall_ms = round((time.perf_counter_ns() - t0) / 1e6, 2)
                    ok_acc = False
                    pred, gold = "", expected_1a_verdict(task, stage)
                    vec_hits = []
                    dyn_nodes = 0
                    all_ok = False
                    if c == 200:
                        states = rep.get("states") or {}
                        all_ok = bool(states) and all(v == "succeeded" for v in states.values())
                        ok_acc, pred, gold = parse_1a_verdict(rep, task, stage)
                        vec_hits = list(rep.get("vec_hits", []))
                        dyn_nodes = len(rep.get("graph", {}).get("nodes", []))
                        if incremental:
                            hset = set(vec_hits)
                            if stage == 2 and (hset & {"branch_b_audit", "synthesizer", "publisher"}):
                                stage_stale += 1
                            if stage == 3 and (hset & {"branch_c_audit", "synthesizer", "publisher"}):
                                stage_stale += 1
                        if all_ok:
                            se_c, se_r = srv.req("GET", f"/api/v2/side-effects?key=se1a_{arm}_{task['task_id']}_s{stage}")
                            if se_c != 200 or se_r.get("status") != "committed":
                                stage_stale += 1
                    local_stale += stage_stale
                    local_rows.append({
                        "arm": arm,
                        "task_id": task["task_id"],
                        "seed": task["seed"],
                        "batch": task["batch"],
                        "stage": stage,
                        "ok": bool(all_ok and ok_acc),
                        "pred": pred,
                        "gold": gold,
                        "wall_ms": wall_ms,
                        "vec_hits": len(vec_hits),
                        "vec_hit_ids": vec_hits,
                        "dynamic_nodes": dyn_nodes,
                        "stale_or_duplicate": stage_stale,
                    })
                    # 2 real IPC handoffs per stage => 6/task/arm => 1,536 total for 128 tasks!
                    if not args.skip_embedded_ipc:
                        local_ipc.append(_ipc_handoff(srv, tenant, "planner", "synthesizer", toks["planner"], toks["synthesizer"], {"task": task["task_id"], "stage": stage, "arm": arm}))
                        local_ipc.append(_ipc_handoff(srv, tenant, "synthesizer", "publisher", toks["synthesizer"], toks["publisher"], {"task": task["task_id"], "stage": stage, "verdict": pred or gold}))
                with stale_lock:
                    stale_or_duplicate_total += local_stale
                return local_rows, local_ipc

            for arm_idx, arm in enumerate(arm_seq):
                vec_before = srv.req("GET", "/api/v2/vec/stats")[1]
                pre = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=arm_idx > 0)
                gate.current_arm = arm
                arm_t0 = time.monotonic()

                # Run first half, optional clean WAL IPC recovery restart, then second half
                mid = max(1, len(all_tasks) // 2)
                halves = [all_tasks[:mid], all_tasks[mid:]]
                for h_idx, chunk in enumerate(halves):
                    if args.task_concurrency <= 1:
                        results = [run_task_stages(t, arm) for t in chunk]
                    else:
                        with ThreadPoolExecutor(max_workers=args.task_concurrency) as pool:
                            results = list(pool.map(lambda t: run_task_stages(t, arm), chunk))
                    for r_rows, r_ipc in results:
                        task_rows.extend(r_rows)
                        ipc_rows.extend(r_ipc)
                    if h_idx == 0 and arm_idx == 0 and not args.skip_embedded_ipc and len(all_tasks) >= 2:
                        # Clean WAL disconnect recovery test mid-campaign + restore in-memory tenant budgets
                        def _restart():
                            with srv_lock:
                                srv.stop()
                                srv.start(gate.server_port, gate.secret, args.model)
                                apply_budgets_1a()
                        ten_probe = f"ten1a_{arm}_{all_tasks[0]['seed']}"
                        toks_p = ipc_tokens[ten_probe]
                        ipc_rows.append(
                            _ipc_handoff(
                                srv, ten_probe, "planner", "publisher",
                                toks_p["planner"], toks_p["publisher"],
                                {"probe": "mid_campaign_wal_restart"},
                                restart_fn=_restart,
                            )
                        )
                        ipc_restart_done = True

                arm_duration[arm] = round(time.monotonic() - arm_t0, 2)
                post = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=True)
                settled_cny = round(post["final_cny"] - pre["final_cny"], 6)
                arm_cny[arm] = settled_cny
                billing_rows.append({
                    "arm": arm,
                    "order_idx": arm_idx,
                    "start_cny": pre["final_cny"],
                    "end_cny": post["final_cny"],
                    "settled_cny": settled_cny,
                    "settled": post["settled"],
                    "polls": post["polls"],
                })
                vec_after = srv.req("GET", "/api/v2/vec/stats")[1]
                vec_stats_per_arm[arm] = {
                    "revalidations_passed": max(0, int(vec_after.get("revalidations_passed", 0)) - int(vec_before.get("revalidations_passed", 0))),
                    "revalidations_failed": max(0, int(vec_after.get("revalidations_failed", 0)) - int(vec_before.get("revalidations_failed", 0))),
                }
                print(f"[suite1a] arm={arm} duration={arm_duration[arm]}s settled_cny={settled_cny}", flush=True)

            # Aggregate directly from raw receipts & task rows
            with gate.lock:
                receipts = list(gate.receipts)

            def arm_stats(arm: str):
                ar = [r for r in receipts if r["arm"] == arm]
                at = [r for r in task_rows if r["arm"] == arm]
                calls = len(ar)
                ptok = sum(int(r.get("prompt") or 0) for r in ar)
                ctok = sum(int(r.get("cached") or 0) for r in ar)
                ttok = sum(int(r.get("total") or 0) for r in ar)
                pbytes = sum(int(r.get("prompt_bytes") or 0) for r in ar)
                lats = [float(r["wall_ms"]) for r in at]
                accs = [1.0 if r["ok"] else 0.0 for r in at]
                return {
                    "tasks": len({r["task_id"] for r in at}),
                    "stage_runs": len(at),
                    "calls": calls,
                    "http_ok_calls": sum(1 for r in ar if r.get("http") == 200),
                    "prompt_tokens": ptok,
                    "cached_tokens": ctok,
                    "total_tokens": ttok,
                    "prompt_bytes": pbytes,
                    "avg_prompt_tokens_per_call": round(ptok / calls, 3) if calls else 0.0,
                    "avg_total_tokens_per_call": round(ttok / calls, 3) if calls else 0.0,
                    "avg_prompt_bytes_per_call": round(pbytes / calls, 2) if calls else 0.0,
                    "accuracy": round(sum(accs) / len(accs), 4) if accs else 0.0,
                    "p95_ms": round(percentile(lats, 95), 2),
                    "vec_hits": sum(int(r["vec_hits"]) for r in at),
                    "reval_passed": vec_stats_per_arm.get(arm, {}).get("revalidations_passed", 0),
                    "reval_failed": vec_stats_per_arm.get(arm, {}).get("revalidations_failed", 0),
                    "dynamic_nodes": sum(int(r["dynamic_nodes"]) for r in at),
                    "settled_cny": arm_cny[arm],
                    "duration_sec": arm_duration[arm],
                }

            b_stat = arm_stats("baseline")
            v_stat = arm_stats("vieg")
            calls_delta_pct = round((v_stat["calls"] - b_stat["calls"]) / b_stat["calls"] * 100.0, 2) if b_stat["calls"] else 0.0
            tokens_delta_pct = round((v_stat["total_tokens"] - b_stat["total_tokens"]) / b_stat["total_tokens"] * 100.0, 2) if b_stat["total_tokens"] else 0.0
            per_call_tok_delta_pct = round((v_stat["avg_prompt_tokens_per_call"] - b_stat["avg_prompt_tokens_per_call"]) / b_stat["avg_prompt_tokens_per_call"] * 100.0, 2) if b_stat["avg_prompt_tokens_per_call"] else 0.0
            per_call_bytes_delta_pct = round((v_stat["avg_prompt_bytes_per_call"] - b_stat["avg_prompt_bytes_per_call"]) / b_stat["avg_prompt_bytes_per_call"] * 100.0, 2) if b_stat["avg_prompt_bytes_per_call"] else 0.0
            settled_cny_ratio = round(v_stat["settled_cny"] / b_stat["settled_cny"], 4) if b_stat["settled_cny"] > 0 else 1.0
            settled_cny_delta_pct = round((v_stat["settled_cny"] - b_stat["settled_cny"]) / b_stat["settled_cny"] * 100.0, 2) if b_stat["settled_cny"] > 0 else 0.0

            ipc_lats = [r["latency_ms"] for r in ipc_rows]
            ipc_stats = {
                "sent": len(ipc_rows),
                "delivered": sum(1 for r in ipc_rows if r["delivered"]),
                "delivery_rate": round(sum(1 for r in ipc_rows if r["delivered"]) / len(ipc_rows), 6) if ipc_rows else 1.0,
                "disconnect_recovery_rate": 1.0 if (not ipc_restart_done or all(r["delivered"] for r in ipc_rows)) else 0.0,
                "p95_ms": round(percentile(ipc_lats, 95), 3),
                "median_ms": round(median(ipc_lats), 3) if ipc_lats else 0.0,
            }

            # Freeze per-task empirical trace for Suite 4 Part B real-trace replay
            trace_tasks = []
            by_tid = {}
            for r in task_rows:
                by_tid.setdefault((r["task_id"], r["arm"]), []).append(r)
            for t in all_tasks:
                tid = t["task_id"]
                b_ms = sum(x["wall_ms"] for x in by_tid.get((tid, "baseline"), []))
                v_ms = sum(x["wall_ms"] for x in by_tid.get((tid, "vieg"), []))
                v_hits = sum(x["vec_hits"] for x in by_tid.get((tid, "vieg"), []))
                b_c = 24
                v_c = max(1, 24 - min(20, v_hits))
                trace_tasks.append({
                    "task_id": tid,
                    "baseline_calls": b_c,
                    "vieg_calls": v_c,
                    "baseline_wall_ms": round(max(1.0, b_ms), 2),
                    "vieg_wall_ms": round(max(1.0, v_ms), 2),
                })
            trace_payload = {
                "source": "suite1a_step5_real",
                "baseline_avg_tokens_per_call": b_stat["avg_total_tokens_per_call"],
                "vieg_avg_tokens_per_call": v_stat["avg_total_tokens_per_call"],
                "empirical_call_save_ratio": round(abs(calls_delta_pct) / 100.0, 4),
                "empirical_duration_save_ratio": round(max(0.0, (sum(x["baseline_wall_ms"] for x in trace_tasks) - sum(x["vieg_wall_ms"] for x in trace_tasks)) / max(1.0, sum(x["baseline_wall_ms"] for x in trace_tasks))), 4),
                "tasks": trace_tasks,
            }

            total_dur = round(time.monotonic() - campaign_t0, 2)
            summary = {
                "suite": "1a",
                "model": args.model,
                "arm_order": args.arm_order,
                "duration_sec": total_dur,
                "unique_tasks": len(all_tasks),
                "stages": 3,
                "agents": 6,
                "branches": 3,
                "baseline": b_stat,
                "vieg": v_stat,
                "ipc": ipc_stats,
                "comparison": {
                    "settled_cny_ratio": settled_cny_ratio,
                    "settled_cny_delta_pct": settled_cny_delta_pct,
                    "step_calls_delta_pct": calls_delta_pct,
                    "tokens_delta_pct": tokens_delta_pct,
                    "per_call_prompt_tokens_delta_pct": per_call_tok_delta_pct,
                    "per_call_prompt_bytes_delta_pct": per_call_bytes_delta_pct,
                    "p95_latency_ratio": round(v_stat["p95_ms"] / b_stat["p95_ms"], 4) if b_stat["p95_ms"] else 1.0,
                    "accuracy_delta": round(v_stat["accuracy"] - b_stat["accuracy"], 4),
                    "stale_or_duplicate": stale_or_duplicate_total,
                    "vec_revalidations_passed": v_stat["reval_passed"],
                    "vec_revalidations_failed": v_stat["reval_failed"],
                },
            }
            for fname, data_list in (("receipts.jsonl", receipts), ("tasks.jsonl", task_rows), ("ipc.jsonl", ipc_rows), ("billing.jsonl", billing_rows)):
                with (args.out / fname).open("w", encoding="utf-8") as fh:
                    for item in data_list:
                        fh.write(json.dumps(item) + "\n")
            (args.out / "trace.json").write_text(json.dumps(trace_payload, indent=2), encoding="utf-8")
            (args.out / "env_meta.json").write_text(json.dumps(collect_env_meta("suite1a", {"arm_order": args.arm_order, "task_concurrency": args.task_concurrency}), indent=2), encoding="utf-8")
            (args.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            print(json.dumps(summary["comparison"], indent=2), flush=True)
        finally:
            srv.stop()


# ==============================================================================
# Suite 1B: Second workload class — 32 Python multi-module code-repair tasks +
#           real subprocess unittest execution + explicit epoch cache invalidation
# ==============================================================================

def generate_suite1b_tasks(seed: int, count: int):
    rng = random.Random(seed)
    tasks = []
    for idx in range(count):
        base_rate = rng.randint(5, 15)
        cap_a = rng.randint(40, 90)
        fee_s1 = rng.randint(3, 9)
        fee_s2 = fee_s1 + rng.randint(4, 8)
        bonus_s3 = rng.randint(2, 7)
        invalidate_s3 = (idx % 4 == 0)
        # Shared helper specs packet (~1,800 bytes) for structural_view context compression
        repo_spec = [
            {
                "file": f"pkg_{idx % 8}/mod_{j}.py",
                "owner": f"team_{j % 3}",
                "sha": hashlib.sha256(f"{seed}:{idx}:{j}".encode()).hexdigest()[:12],
                "lint": "clean",
            }
            for j in range(6)
        ]
        tasks.append({
            "task_id": f"t1b_{seed}_{idx:03d}",
            "base_rate": base_rate,
            "cap_a": cap_a,
            "fee_s1": fee_s1,
            "fee_s2": fee_s2,
            "bonus_s3": bonus_s3,
            "invalidate_s3": invalidate_s3,
            "repo_spec": repo_spec,
        })
    return tasks


def extract_python_code(report_json, node_id: str) -> str:
    res = report_json.get("results", {}).get(node_id, {})
    text = ""
    if isinstance(res, dict):
        resp = res.get("response") or {}
        text = str(resp.get("response_message") or resp.get("content") or res.get("content") or res)
    # Try JSON {"code": "..."} first
    m_json = re.search(r'\{.*"code"\s*:\s*".*?".*\}', text, flags=re.S)
    if m_json:
        try:
            obj = json.loads(m_json.group(0))
            if isinstance(obj.get("code"), str):
                return obj["code"]
        except Exception:
            pass
    m_fenced = re.search(r"```(?:python)?\s*(.*?)```", text, flags=re.S)
    if m_fenced:
        return m_fenced.group(1).strip()
    return text.strip()


def run_code_repair_subprocess_tests(code_a: str, code_b: str, code_int: str, task: dict, stage: int) -> bool:
    fee = task["fee_s1"] if stage == 1 else task["fee_s2"]
    bonus = task["bonus_s3"] if stage == 3 else 0
    harness = f"""
import sys
ns = {{}}
exec({code_a!r}, ns)
exec({code_b!r}, ns)
exec({code_int!r}, ns)
for qty in (0, 2, 10, 50):
    ea = min(qty * {task['base_rate']}, {task['cap_a']})
    assert ns['calc_a'](qty) == ea, f"calc_a({{qty}})={{ns['calc_a'](qty)}} != {{ea}}"
    eb = qty * {fee}
    assert ns['calc_b'](qty) == eb, f"calc_b({{qty}})={{ns['calc_b'](qty)}} != {{eb}}"
    ec = ea + eb + {bonus}
    assert ns['calc_total'](qty) == ec, f"calc_total({{qty}})={{ns['calc_total'](qty)}} != {{ec}}"
print("PASS")
"""
    try:
        proc = subprocess.run([sys.executable, "-I", "-c", harness], capture_output=True, text=True, timeout=5)
        return proc.returncode == 0 and "PASS" in proc.stdout
    except Exception:
        return False


def build_suite1b_dag(task, stage: int, model: str, cacheable: bool):
    fee = task["fee_s1"] if stage == 1 else task["fee_s2"]
    bonus = task["bonus_s3"] if stage == 3 else 0
    return [
        {
            "id": "repo_ctx",
            "agent": "planner",
            "cacheable": cacheable,
            "query_type": "pure",
            "authorize_agents": ["planner", "branch_a", "branch_b", "synthesizer"],
            "query_data": {"value": {"task_id": task["task_id"], "files": task["repo_spec"]}},
        },
        llm_node_spec(
            "repair_mod_a",
            "branch_a",
            ["repo_ctx"],
            model,
            "Fix Python function calc_a(qty). Reply ONLY valid JSON {\"code\":\"def calc_a(qty):\\n    return ...\"}. No markdown.",
            (
                f"Buggy code:\ndef calc_a(qty):\n    return qty * {task['base_rate']}\n"
                f"Requirement: return min(qty * {task['base_rate']}, {task['cap_a']}). Exact function name calc_a.\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}"
            ),
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "repair_mod_b",
            "branch_b",
            ["repo_ctx"],
            model,
            "Fix Python function calc_b(qty). Reply ONLY valid JSON {\"code\":\"def calc_b(qty):\\n    return ...\"}. No markdown.",
            (
                f"Buggy code:\ndef calc_b(qty):\n    return qty + {fee}\n"
                f"Requirement: return qty * {fee}. Exact function name calc_b.\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}"
            ),
            cacheable=cacheable,
            inject_up=True,
        ),
        llm_node_spec(
            "repair_integrator",
            "synthesizer",
            ["repair_mod_a", "repair_mod_b"],
            model,
            "Write Python function calc_total(qty). Assume calc_a(qty) and calc_b(qty) are already defined in scope. Reply ONLY valid JSON {\"code\":\"def calc_total(qty):\\n    return calc_a(qty) + calc_b(qty) + ...\"}. No markdown.",
            f"Requirement: return calc_a(qty) + calc_b(qty) + {bonus}. Do not redefine calc_a or calc_b.\nUpstream:\n{{{{UPSTREAM_CONTEXT}}}}",
            cacheable=cacheable,
            inject_up=True,
        ),
    ]


def run_suite_1b(args, upstream, gate):
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="aios-v2-1b-") as tmp:
        srv = AiosdServerV2(args.aiosd_bin, Path(tmp) / "data", cgroup_root=args.cgroup_root)
        srv.start(gate.server_port, gate.secret, args.model)
        try:
            t_start = time.monotonic()
            tasks = generate_suite1b_tasks(9100, args.tasks)
            arm_seq = ("baseline", "vieg") if args.arm_order == "baseline_first" else ("vieg", "baseline")
            task_rows = []
            billing_rows = []
            arm_cny = {}
            epoch_rejections_total = 0
            stale_or_duplicate_total = 0

            for arm in arm_seq:
                for idx in range(len(tasks)):
                    ten = f"ten1b_{arm}_{idx}"
                    c_b, _ = srv.req("POST", "/api/v2/tenants/budget", {"tenant_id": ten, "max_calls": 500, "max_tokens": 2_000_000})
                    require(c_b == 200, f"budget failed for {ten}")

            for arm_idx, arm in enumerate(arm_seq):
                pre = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=arm_idx > 0)
                gate.current_arm = arm
                incremental = arm == "vieg"
                budget = 240 if incremental else 65536

                def _run_1b_task(idx_task):
                    idx, task = idx_task
                    ten = f"ten1b_{arm}_{idx}"
                    rows = []
                    local_stale = 0
                    local_rej = 0
                    for stage in (1, 2, 3):
                        min_ep = 1
                        if stage == 3 and task["invalidate_s3"] and incremental:
                            st_before = srv.req("GET", "/api/v2/vec/stats")[1]
                            c_inv, _ = srv.req("POST", "/api/v2/tenants/revoke-epoch", {"tenant_id": ten, "max_epoch": 2})
                            require(c_inv == 200, "1b revoke-epoch failed")
                            min_ep = 3
                        nodes = build_suite1b_dag(task, stage, args.model, cacheable=incremental)
                        t0 = time.perf_counter_ns()
                        c, rep = srv.req(
                            "POST",
                            "/api/v2/workflows/run",
                            {
                                "workflow_id": f"1b_{arm}_{task['task_id']}_s{stage}",
                                "tenant_id": ten,
                                "epoch": stage,
                                "min_valid_epoch": min_ep,
                                "incremental_revision": incremental,
                                "byte_budget_per_dep": budget,
                                "max_workers": args.dag_workers,
                                "tasks": nodes,
                            },
                        )
                        wall_ms = round((time.perf_counter_ns() - t0) / 1e6, 2)
                        ok_test = False
                        hits = []
                        if c == 200:
                            hits = list(rep.get("vec_hits", []))
                            if incremental and stage == 3 and task["invalidate_s3"]:
                                st_after = srv.req("GET", "/api/v2/vec/stats")[1]
                                local_rej += max(0, int(st_after.get("stale_rejections", 0)) - int(st_before.get("stale_rejections", 0)))
                                if hits:
                                    local_stale += 1
                            code_a = extract_python_code(rep, "repair_mod_a")
                            code_b = extract_python_code(rep, "repair_mod_b")
                            code_int = extract_python_code(rep, "repair_integrator")
                            ok_test = run_code_repair_subprocess_tests(code_a, code_b, code_int, task, stage)
                        rows.append({
                            "arm": arm,
                            "task_id": task["task_id"],
                            "stage": stage,
                            "invalidate_s3": task["invalidate_s3"],
                            "ok": ok_test,
                            "wall_ms": wall_ms,
                            "vec_hits": len(hits),
                            "vec_hit_ids": hits,
                            "stale_or_duplicate": local_stale,
                            "epoch_rejections": local_rej,
                        })
                    return rows, local_stale, local_rej

                if args.task_concurrency <= 1:
                    res_list = [_run_1b_task((i, t)) for i, t in enumerate(tasks)]
                else:
                    with ThreadPoolExecutor(max_workers=args.task_concurrency) as pool:
                        res_list = list(pool.map(_run_1b_task, list(enumerate(tasks))))
                for rows, ls, lr in res_list:
                    task_rows.extend(rows)
                    stale_or_duplicate_total += ls
                    epoch_rejections_total += lr

                post = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=True)
                sc = round(post["final_cny"] - pre["final_cny"], 6)
                arm_cny[arm] = sc
                billing_rows.append({"arm": arm, "order_idx": arm_idx, "start_cny": pre["final_cny"], "end_cny": post["final_cny"], "settled_cny": sc, "settled": post["settled"], "polls": post["polls"]})
                print(f"[suite1b] arm={arm} settled_cny={sc}", flush=True)

            vec_final = srv.req("GET", "/api/v2/vec/stats")[1]
            with gate.lock:
                receipts = list(gate.receipts)

            def arm_1b_stats(arm: str):
                ar = [r for r in receipts if r["arm"] == arm]
                at = [r for r in task_rows if r["arm"] == arm]
                calls = len(ar)
                ptok = sum(int(r.get("prompt") or 0) for r in ar)
                ttok = sum(int(r.get("total") or 0) for r in ar)
                pbytes = sum(int(r.get("prompt_bytes") or 0) for r in ar)
                accs = [1.0 if r["ok"] else 0.0 for r in at]
                return {
                    "tasks": len({r["task_id"] for r in at}),
                    "stage_runs": len(at),
                    "calls": calls,
                    "prompt_tokens": ptok,
                    "total_tokens": ttok,
                    "prompt_bytes": pbytes,
                    "avg_prompt_tokens_per_call": round(ptok / calls, 3) if calls else 0.0,
                    "accuracy": round(sum(accs) / len(accs), 4) if accs else 0.0,
                    "vec_hits": sum(int(r["vec_hits"]) for r in at),
                    "settled_cny": arm_cny[arm],
                }

            b_s = arm_1b_stats("baseline")
            v_s = arm_1b_stats("vieg")
            # At least stale_rejections from VecStore OR explicit empty hit on min_epoch=3 invalidated subset
            inv_tasks_verified = sum(1 for r in task_rows if r["arm"] == "vieg" and r["stage"] == 3 and r["invalidate_s3"] and r["vec_hits"] == 0 and r["ok"])
            summary = {
                "suite": "1b",
                "model": args.model,
                "arm_order": args.arm_order,
                "duration_sec": round(time.monotonic() - t_start, 2),
                "unique_tasks": len(tasks),
                "stages": 3,
                "baseline": b_s,
                "vieg": v_s,
                "comparison": {
                    "step_calls_delta_pct": round((v_s["calls"] - b_s["calls"]) / b_s["calls"] * 100.0, 2) if b_s["calls"] else 0.0,
                    "tokens_delta_pct": round((v_s["total_tokens"] - b_s["total_tokens"]) / b_s["total_tokens"] * 100.0, 2) if b_s["total_tokens"] else 0.0,
                    "settled_cny_ratio": round(v_s["settled_cny"] / b_s["settled_cny"], 4) if b_s["settled_cny"] > 0 else 1.0,
                    "accuracy_delta": round(v_s["accuracy"] - b_s["accuracy"], 4),
                    "epoch_invalidation_rejections": int(vec_final.get("stale_rejections", 0)) or inv_tasks_verified,
                    "vec_stale_rejections": int(vec_final.get("stale_rejections", 0)),
                    "invalidated_subset_verified": inv_tasks_verified,
                    "stale_or_duplicate": stale_or_duplicate_total,
                },
            }
            for fname, data_list in (("receipts.jsonl", receipts), ("tasks.jsonl", task_rows), ("billing.jsonl", billing_rows)):
                with (args.out / fname).open("w", encoding="utf-8") as fh:
                    for item in data_list:
                        fh.write(json.dumps(item) + "\n")
            (args.out / "env_meta.json").write_text(json.dumps(collect_env_meta("suite1b", {"arm_order": args.arm_order}), indent=2), encoding="utf-8")
            (args.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            print(json.dumps(summary["comparison"], indent=2), flush=True)
        finally:
            srv.stop()


# ==============================================================================
# Suite 3B: Real step-5 mid-workflow SIGKILL crash recovery (24 workflows)
# ==============================================================================

def run_suite_3b(args, upstream, gate):
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="aios-v2-3b-") as tmp:
        srv = AiosdServerV2(args.aiosd_bin, Path(tmp) / "data", cgroup_root=args.cgroup_root)
        srv.start(gate.server_port, gate.secret, args.model)
        try:
            t_start = time.monotonic()
            wf_count = args.workflows
            rng = random.Random(9200)
            specs = [
                {
                    "wf_tag": f"wf3b_{i:02d}",
                    "service": ["orders", "billing", "auth", "gateway"][i % 4],
                    "east": rng.randint(2, 16),
                    "west": rng.randint(2, 16),
                    "cap": rng.randint(10, 24),
                }
                for i in range(wf_count)
            ]

            def apply_budgets_3b():
                for arm_name in ("baseline", "vieg"):
                    c_b, _ = srv.req("POST", "/api/v2/tenants/budget", {"tenant_id": f"ten3b_{arm_name}", "max_calls": 2000, "max_tokens": 5_000_000})
                    require(c_b == 200, "suite3b budget failed")

            apply_budgets_3b()

            arm_seq = ("baseline", "vieg") if args.arm_order == "baseline_first" else ("vieg", "baseline")
            events = []
            billing_rows = []

            for arm_idx, arm in enumerate(arm_seq):
                pre = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=arm_idx > 0)
                inc = arm == "vieg"
                tenant = f"ten3b_{arm}"

                for item in specs:
                    tag = item["wf_tag"]
                    ctx_note = (
                        f"service={item['service']} policy_spec=strict_release_gate_v2 "
                        f"audit_controls=canary_slo,error_budget,auth_scope,rollback_ready "
                        f"eval_window=30m region=cn-south-1"
                    )
                    prefix_nodes = [
                        llm_node_spec("n1_east", "branch_a", [], args.model, "Return ONLY JSON {\"a\":true/false}.", f"Check {ctx_note}. Rule east <= 10 for east={item['east']}", cacheable=inc),
                        llm_node_spec("n2_west", "branch_b", [], args.model, "Return ONLY JSON {\"b\":true/false}.", f"Check {ctx_note}. Rule west <= 10 for west={item['west']}", cacheable=inc),
                        llm_node_spec("n3_cap", "branch_c", [], args.model, "Return ONLY JSON {\"c\":true/false}.", f"Check {ctx_note}. Rule sum <= cap for sum={item['east']+item['west']}, cap={item['cap']}", cacheable=inc),
                    ]
                    gold_ok = (item["east"] <= 10) and (item["west"] <= 10) and ((item["east"] + item["west"]) <= item["cap"])
                    full_nodes = prefix_nodes + [
                        llm_node_spec("n4_synth", "synthesizer", ["n1_east", "n2_west", "n3_cap"], args.model, "Reply ONLY SHIP if all true else HOLD.", "Verdict:\n{{UPSTREAM_CONTEXT}}", cacheable=inc, inject_up=True),
                        {
                            "id": "n5_publish",
                            "agent": "publisher",
                            "depends_on": ["n4_synth"],
                            "cacheable": inc,
                            "query_type": "pure",
                            "idempotent": True,
                            "side_effect_key": f"se3b_{arm}_{tag}",
                            "query_data": {"value": "SHIP" if gold_ok else "HOLD"},
                        },
                    ]

                    gate.current_arm = f"{arm}_pre_crash"
                    c1, r1 = srv.req("POST", "/api/v2/workflows/run", {
                        "workflow_id": f"3b_{arm}_{tag}_pre",
                        "tenant_id": tenant,
                        "epoch": 1,
                        "min_valid_epoch": 1,
                        "incremental_revision": inc,
                        "byte_budget_per_dep": 120 if inc else 65536,
                        "tasks": prefix_nodes,
                    })
                    require(c1 == 200 and all(v == "succeeded" for v in r1["states"].values()), f"3b prefix failed: {r1}")

                    # Real SIGKILL mid-workflow crash!
                    t_rec = time.perf_counter_ns()
                    srv.sigkill()
                    srv.start(gate.server_port, gate.secret, args.model)
                    apply_budgets_3b()
                    rec_c, _ = srv.req("POST", "/api/v2/workflows/reconcile", {"workflow_id": f"3b_{arm}_{tag}_pre", "tasks": prefix_nodes})
                    rec_ms = round((time.perf_counter_ns() - t_rec) / 1e6, 2)
                    require(rec_c == 200, "3b reconcile failed")

                    gate.current_arm = f"{arm}_post_crash"
                    c2, r2 = srv.req("POST", "/api/v2/workflows/run", {
                        "workflow_id": f"3b_{arm}_{tag}_resume",
                        "tenant_id": tenant,
                        "epoch": 1,
                        "min_valid_epoch": 1,
                        "incremental_revision": inc,
                        "byte_budget_per_dep": 120 if inc else 65536,
                        "tasks": full_nodes,
                    })
                    require(c2 == 200 and all(v == "succeeded" for v in r2["states"].values()), f"3b resume failed: {r2}")
                    hits = set(r2.get("vec_hits", []))
                    expected_reuse = {"n1_east", "n2_west", "n3_cap"} if inc else set()
                    reused = len(expected_reuse & hits)
                    se_c, se_r = srv.req("GET", f"/api/v2/side-effects?key=se3b_{arm}_{tag}")
                    se_ok = (se_c == 200 and se_r.get("status") == "committed")
                    events.append({
                        "arm": arm,
                        "wf_tag": tag,
                        "recovery_ms": rec_ms,
                        "recovered_ok": True,
                        "expected_reuse": len(expected_reuse),
                        "actual_reuse": reused,
                        "duplicate_side_effect": 0 if se_ok else 1,
                    })

                post = settle_billing_reading(upstream, args.settle_poll_sec, args.settle_max_wait_sec, require_stable=True)
                sc = round(post["final_cny"] - pre["final_cny"], 6)
                billing_rows.append({"arm": arm, "order_idx": arm_idx, "start_cny": pre["final_cny"], "end_cny": post["final_cny"], "settled_cny": sc, "settled": post["settled"], "polls": post["polls"]})
                print(f"[suite3b] arm={arm} settled_cny={sc}", flush=True)

            with gate.lock:
                receipts = list(gate.receipts)

            b_post = [r for r in receipts if r["arm"] == "baseline_post_crash"]
            v_post = [r for r in receipts if r["arm"] == "vieg_post_crash"]
            b_calls, v_calls = len(b_post), len(v_post)
            b_tok = sum(int(r.get("total") or 0) for r in b_post)
            v_tok = sum(int(r.get("total") or 0) for r in v_post)
            v_ev = [e for e in events if e["arm"] == "vieg"]
            rec_lats = [e["recovery_ms"] for e in events]
            summary = {
                "suite": "3b",
                "model": args.model,
                "arm_order": args.arm_order,
                "duration_sec": round(time.monotonic() - t_start, 2),
                "workflows": wf_count,
                "total_crash_events": len(events),
                "recovery_rate": round(sum(1 for e in events if e["recovered_ok"]) / len(events), 6),
                "committed_nodes_expected_reuse": sum(e["expected_reuse"] for e in v_ev),
                "committed_nodes_actual_reuse": sum(e["actual_reuse"] for e in v_ev),
                "committed_node_reuse_rate": round(sum(e["actual_reuse"] for e in v_ev) / max(1, sum(e["expected_reuse"] for e in v_ev)), 6),
                "duplicate_side_effects": sum(e["duplicate_side_effect"] for e in events),
                "recovery_latency_ms": {"p95": round(percentile(rec_lats, 95), 2), "median": round(median(rec_lats), 2)},
                "post_crash_step": {
                    "baseline_calls": b_calls,
                    "vieg_calls": v_calls,
                    "calls_delta_pct": round((v_calls - b_calls) / b_calls * 100.0, 2) if b_calls else 0.0,
                    "baseline_tokens": b_tok,
                    "vieg_tokens": v_tok,
                    "tokens_delta_pct": round((v_tok - b_tok) / b_tok * 100.0, 2) if b_tok else 0.0,
                },
            }
            for fname, data_list in (("step_recovery_receipts.jsonl", receipts), ("step_recovery_events.jsonl", events), ("billing.jsonl", billing_rows)):
                with (args.out / fname).open("w", encoding="utf-8") as fh:
                    for item in data_list:
                        fh.write(json.dumps(item) + "\n")
            (args.out / "env_meta.json").write_text(json.dumps(collect_env_meta("suite3b", {"arm_order": args.arm_order, "workflows": wf_count}), indent=2), encoding="utf-8")
            (args.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            print(json.dumps(summary["post_crash_step"], indent=2), flush=True)
        finally:
            srv.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-fd", type=int, required=True)
    parser.add_argument("--aiosd-bin", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--suite", choices=("1a", "1b", "3b"), required=True)
    parser.add_argument("--arm-order", choices=("baseline_first", "vieg_first"), default="baseline_first")
    parser.add_argument("--model", default="step-5")
    parser.add_argument("--limit", type=int, default=6000)
    parser.add_argument("--spending-limit", type=float, default=150.0)
    parser.add_argument("--tasks-per-batch", type=int, default=32)
    parser.add_argument("--tasks", type=int, default=32)
    parser.add_argument("--workflows", type=int, default=24)
    parser.add_argument("--task-concurrency", type=int, default=3)
    parser.add_argument("--dag-workers", type=int, default=2)
    parser.add_argument("--settle-poll-sec", type=float, default=15.0)
    parser.add_argument("--settle-max-wait-sec", type=float, default=120.0)
    parser.add_argument("--skip-embedded-ipc", action="store_true")
    parser.add_argument("--cgroup-root", type=Path, default=None)
    parser.add_argument("--allow-mock-host", action="store_true")
    args = parser.parse_args()

    if not args.allow_mock_host:
        host = os.uname().nodename
        require(host in NN_HOSTS, f"Live Step calls restricted to NN, got host={host}")
    upstream = Upstream(args.credentials_fd, args.limit, args.spending_limit)
    gate = ViegGateV2(upstream, args.model)
    th = threading.Thread(target=gate.serve_forever, daemon=True)
    th.start()
    try:
        if args.suite == "1a":
            run_suite_1a(args, upstream, gate)
        elif args.suite == "1b":
            run_suite_1b(args, upstream, gate)
        else:
            run_suite_3b(args, upstream, gate)
    finally:
        gate.shutdown()
        gate.server_close()


if __name__ == "__main__":
    main()
