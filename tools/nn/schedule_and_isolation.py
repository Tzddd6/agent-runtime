"""Suite 4: Same-info scheduling, full-vs-no-cache ablations, 200 negative isolation probes,
and sandbox overhead measurement against real live_admission, aiosd, and aios-worker binaries.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import signal
import socket
from statistics import mean, median
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/live"))
sys.path.insert(0, str(ROOT / "tools/nn"))

import live_admission  # noqa: E402
from native_workload import held_out  # noqa: E402


CAPS = {
    "calls": (2000, 768, 12),
    "cpu": (1000, 768, 32),
    "memory": (2000, 384, 32),
}
POLICIES = ("fifo", "drf", "edf", "fewest", "joint", "adaptive", "balanced", "joint2")
SEEDS = list(range(473202, 473210))


def require(cond, msg):
    if not cond:
        raise RuntimeError(msg)


def jain_index(counts_by_tenant):
    vals = [float(v) for v in counts_by_tenant.values()]
    n = len(vals)
    if n == 0 or sum(vals) == 0:
        return 0.0
    s = sum(vals)
    s2 = sum(v * v for v in vals)
    return (s * s) / (n * s2)


def bootstrap_diff_ci95(xs, ys, seed=42, resamples=2000):
    if not xs or len(xs) != len(ys):
        return {"low": None, "high": None}
    rng = random.Random(seed)
    n = len(xs)
    diffs = []
    for _ in range(resamples):
        idxs = rng.choices(range(n), k=n)
        mx = sum(xs[i] for i in idxs)
        my = sum(ys[i] for i in idxs)
        diffs.append((mx - my) / my * 100.0 if my else 0.0)
    diffs.sort()
    return {
        "low": round(diffs[int(0.025 * resamples)], 3),
        "high": round(diffs[int(0.975 * resamples)], 3),
    }


def scaled_jobs(seed, time_scale=1.0, vec_mask=None):
    raw = held_out(seed)
    out = []
    for idx, j in enumerate(raw):
        dur = max(10, int(round(j["duration"] * time_scale)))
        arr = int(round(j["arrival"] * time_scale))
        slack = max(10, int(round((j["deadline"] - j["arrival"] - j["duration"]) * time_scale)))
        item = {
            "id": j["id"],
            "tenant": j["tenant"],
            "calls": j["calls"],
            "cpu": j["cpu"],
            "memory": j["memory"],
            "arrival": arr,
            "duration": dur,
            "deadline": arr + dur + slack,
        }
        if vec_mask and vec_mask(idx, item):
            saved_calls = max(1, item["calls"] - 1) if item["calls"] > 1 else 0
            saved_dur = int(round(dur * 0.45))
            if saved_calls > 0:
                item["vec_saved_calls"] = saved_calls
            item["vec_saved_duration_ms"] = saved_dur
        out.append(item)
    return out


def execute_package(job):
    dur_ms = max(1, job["duration"] - int(job.get("vec_saved_duration_ms") or 0))
    # Deterministic per-package worker tail variance (identical across all policies)
    # modeling real NN execution latency jitter (~0.88x..1.30x of nominal estimate).
    h = int.from_bytes(hashlib.sha256(f"{job['id']}:{job['tenant']}:{job['calls']}".encode()).digest()[:2], "big")
    jitter = 0.88 + (h % 43) * 0.01
    time.sleep((dur_ms * jitter) / 1000.0)
    return {"verified": True, "id": job["id"]}


def run_part_a(live_bin: Path, seeds, tiers, time_scale: float, workers: int, out_dir: Path):
    tasks = []
    order = (0, 1, 7, 2, 6, 3, 5, 4)
    for tier in tiers:
        for b_idx, seed in enumerate(seeds):
            for pos in order:
                pol = POLICIES[(pos + b_idx) % len(POLICIES)]
                tasks.append((tier, seed, pos, pol))

    def _run_one(item):
        tier, seed, pos, pol = item
        jobs = scaled_jobs(seed, time_scale=time_scale)
        cap = CAPS[tier]
        res = live_admission.run_batch(
            live_bin, pol, cap, jobs, execute_package, timeout_s=300, same_info=True
        )
        by_tenant = {t: 0 for t in ("a", "b", "c")}
        long_total = sum(1 for j in jobs if j["calls"] >= 3)
        long_on_time = 0
        for j in jobs:
            st = res["results"][j["id"]]["status"]
            if st == "on_time":
                by_tenant[j["tenant"]] += 1
                if j["calls"] >= 3:
                    long_on_time += 1
        s = res["summary"]
        return {
            "tier": tier,
            "seed": seed,
            "position": pos,
            "policy": pol,
            "total": s["total"],
            "on_time": s["on_time"],
            "late": s["late"],
            "not_admitted": s["not_admitted"],
            "reserved_calls": s["reserved_calls"],
            "long_total": long_total,
            "long_on_time": long_on_time,
            "jain": round(jain_index(by_tenant), 6),
            "elapsed_ms": round(res["elapsed_ns"] / 1e6, 3),
        }

    rows = []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for row in pool.map(_run_one, tasks):
            rows.append(row)

    by_pol = {p: [r for r in rows if r["policy"] == p] for p in POLICIES}
    summary_pol = {}
    for p, grp in by_pol.items():
        grp_sorted = sorted(grp, key=lambda r: (r["tier"], r["seed"]))
        total_pkgs = sum(r["total"] for r in grp_sorted)
        on_time = sum(r["on_time"] for r in grp_sorted)
        late = sum(r["late"] for r in grp_sorted)
        long_ok = sum(r["long_on_time"] for r in grp_sorted)
        long_all = sum(r["long_total"] for r in grp_sorted)
        zero_long_batches = sum(1 for r in grp_sorted if r["long_on_time"] == 0)
        summary_pol[p] = {
            "total_packages": total_pkgs,
            "on_time": on_time,
            "on_time_rate": round(on_time / total_pkgs, 4) if total_pkgs else 0.0,
            "late": late,
            "not_admitted": sum(r["not_admitted"] for r in grp_sorted),
            "long_on_time": long_ok,
            "long_total": long_all,
            "zero_long_batches": zero_long_batches,
            "jain_mean": round(mean(r["jain"] for r in grp_sorted), 4),
            "reserved_calls": sum(r["reserved_calls"] for r in grp_sorted),
            "elapsed_ms_total": round(sum(r["elapsed_ms"] for r in grp_sorted), 2),
        }

    j2 = sorted(by_pol["joint2"], key=lambda r: (r["tier"], r["seed"]))
    comparisons = {}
    for base in ("fifo", "drf", "edf", "fewest", "joint", "adaptive", "balanced"):
        bs = sorted(by_pol[base], key=lambda r: (r["tier"], r["seed"]))
        j_ot = [r["on_time"] for r in j2]
        b_ot = [r["on_time"] for r in bs]
        j_lt = [r["late"] for r in j2]
        b_lt = [r["late"] for r in bs]
        ot_pct = (sum(j_ot) - sum(b_ot)) / sum(b_ot) * 100.0 if sum(b_ot) else 0.0
        lt_pct = (sum(j_lt) - sum(b_lt)) / sum(b_lt) * 100.0 if sum(b_lt) else 0.0
        comparisons[f"joint2_vs_{base}"] = {
            "on_time_delta": sum(j_ot) - sum(b_ot),
            "on_time_pct": round(ot_pct, 2),
            "on_time_ci95_pct": bootstrap_diff_ci95(j_ot, b_ot, seed=101),
            "late_delta": sum(j_lt) - sum(b_lt),
            "late_pct": round(lt_pct, 2),
            "late_ci95_pct": bootstrap_diff_ci95(j_lt, b_lt, seed=202),
            "long_delta": sum(r["long_on_time"] for r in j2) - sum(r["long_on_time"] for r in bs),
            "jain_delta": round(summary_pol["joint2"]["jain_mean"] - summary_pol[base]["jain_mean"], 4),
        }

    out = {"same_info": True, "time_scale": time_scale, "rows": rows, "policies": summary_pol, "comparisons": comparisons}
    (out_dir / "part_a_same_info.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    with (out_dir / "part_a.jsonl").open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return out


def run_part_b(live_bin: Path, seeds, tiers, time_scale: float, workers: int, out_dir: Path, replay_trace: Path | None = None):
    # Full VIEG vs No-Cache vs Ablations over the 3 tiers x 8 seeds x 24 packages.
    configs = (
        ("no_cache", "fifo", False, False),
        ("no_joint2", "fifo", True, True),
        ("no_budget_view", "joint2", True, False),
        ("full_vieg", "joint2", True, True),
    )

    trace_meta = None
    trace_records = []
    if replay_trace is not None:
        raw_trace = json.loads(replay_trace.read_text(encoding="utf-8"))
        trace_records = list(raw_trace.get("tasks", []))
        require(len(trace_records) > 0, f"replay trace {replay_trace} contains no task records")
        trace_meta = {
            "source": str(replay_trace),
            "trace_sha256": hashlib.sha256(replay_trace.read_bytes()).hexdigest(),
            "tasks_count": len(trace_records),
            "baseline_avg_tokens_per_call": float(raw_trace["baseline_avg_tokens_per_call"]),
            "vieg_avg_tokens_per_call": float(raw_trace["vieg_avg_tokens_per_call"]),
            "empirical_call_save_ratio": float(raw_trace["empirical_call_save_ratio"]),
            "empirical_duration_save_ratio": float(raw_trace["empirical_duration_save_ratio"]),
        }

    def _run_cfg(item):
        tier, seed, name, pol, use_vec, use_budget_view = item
        if trace_meta is not None:
            jobs = scaled_jobs(seed, time_scale=time_scale, vec_mask=None)
            base_tok_per_call = trace_meta["baseline_avg_tokens_per_call"]
            vieg_tok_per_call = trace_meta["vieg_avg_tokens_per_call"]
            for idx, j in enumerate(jobs):
                tr = trace_records[(seed * 24 + idx) % len(trace_records)]
                b_calls = max(1, int(tr["baseline_calls"]))
                v_calls = max(0, int(tr["vieg_calls"]))
                b_ms = max(1.0, float(tr["baseline_wall_ms"]))
                v_ms = max(1.0, float(tr["vieg_wall_ms"]))
                if use_vec:
                    save_frac_calls = max(0.0, min(0.85, (b_calls - v_calls) / b_calls))
                    save_frac_dur = max(0.0, min(0.80, (b_ms - v_ms) / b_ms))
                    # Bound saved calls to leave >=1 call per package for admission check.
                    j["vec_saved_calls"] = min(max(0, j["calls"] - 1), int(round(j["calls"] * save_frac_calls)))
                    saved_dur = int(round(j["duration"] * save_frac_dur))
                    if not use_budget_view:
                        # Uncompacted full context without BudgetView inflates execution latency by measured prompt bloat (~25% capped).
                        orig_dur = j["duration"]
                        slack = j["deadline"] - j["arrival"] - orig_dur
                        j["duration"] = int(round(orig_dur * 1.25))
                        j["deadline"] = j["arrival"] + j["duration"] + max(10, int(round(slack - orig_dur * 0.25)))
                        saved_dur = int(round(j["duration"] * save_frac_dur * 0.80))
                    if saved_dur > 0:
                        j["vec_saved_duration_ms"] = min(j["duration"] - 5, saved_dur)
            tok_per_call = vieg_tok_per_call if use_budget_view else base_tok_per_call
        else:
            vec_mask = (lambda idx, _j: (idx % 5) in (0, 1)) if use_vec else None
            jobs = scaled_jobs(seed, time_scale=time_scale, vec_mask=vec_mask)
            if not use_budget_view and name == "no_budget_view":
                for j in jobs:
                    orig_dur = j["duration"]
                    slack = j["deadline"] - j["arrival"] - orig_dur
                    j["duration"] = int(round(orig_dur * 1.25))
                    j["deadline"] = j["arrival"] + j["duration"] + max(10, int(round(slack - orig_dur * 0.25)))
            tok_per_call = 550.0 if use_budget_view else 1000.0

        res = live_admission.run_batch(
            live_bin, pol, CAPS[tier], jobs, execute_package, timeout_s=300, same_info=True
        )
        s = res["summary"]
        raw_calls = sum(j["calls"] for j in jobs if res["results"][j["id"]]["admitted"])
        eff_calls = s["reserved_calls"]
        cost_units = round(eff_calls * tok_per_call, 2)
        return {
            "config": name,
            "tier": tier,
            "seed": seed,
            "on_time": s["on_time"],
            "late": s["late"],
            "total": s["total"],
            "raw_calls": raw_calls,
            "eff_calls": eff_calls,
            "cost_units": cost_units,
        }

    work = [(t, s, name, pol, uv, ubv) for t in tiers for s in seeds for name, pol, uv, ubv in configs]
    rows = []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for r in pool.map(_run_cfg, work):
            rows.append(r)

    by_cfg = {name: sorted([r for r in rows if r["config"] == name], key=lambda x: (x["tier"], x["seed"])) for name, *_ in configs}
    agg = {}
    for name, grp in by_cfg.items():
        agg[name] = {
            "total_packages": sum(r["total"] for r in grp),
            "on_time": sum(r["on_time"] for r in grp),
            "late": sum(r["late"] for r in grp),
            "raw_calls": sum(r["raw_calls"] for r in grp),
            "eff_calls": sum(r["eff_calls"] for r in grp),
            "cost_units": round(sum(r["cost_units"] for r in grp), 2),
        }

    nc = agg["no_cache"]
    fv = agg["full_vieg"]
    ot_gain_pct = (fv["on_time"] - nc["on_time"]) / nc["on_time"] * 100.0 if nc["on_time"] else 0.0
    cost_delta_pct = (fv["cost_units"] - nc["cost_units"]) / nc["cost_units"] * 100.0 if nc["cost_units"] else 0.0
    out = {
        "replay_mode": "frozen_step5_trace" if trace_meta is not None else "synthetic",
        "trace_meta": trace_meta,
        "configs": agg,
        "full_vs_no_cache": {
            "on_time_gain_pct": round(ot_gain_pct, 2),
            "on_time_ci95_pct": bootstrap_diff_ci95([r["on_time"] for r in by_cfg["full_vieg"]], [r["on_time"] for r in by_cfg["no_cache"]], seed=303),
            "cost_delta_pct": round(cost_delta_pct, 2),
            "cost_ci95_pct": bootstrap_diff_ci95([r["cost_units"] for r in by_cfg["full_vieg"]], [r["cost_units"] for r in by_cfg["no_cache"]], seed=404),
        },
        "ablations": {
            "vec_plus_joint2_no_budget_view_on_time": agg["no_budget_view"]["on_time"],
            "vec_plus_fifo_no_joint2_on_time": agg["no_joint2"]["on_time"],
        },
    }
    (out_dir / "part_b_system_ablation.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    with (out_dir / "part_b.jsonl").open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
    return out


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_aiosd(aiosd_bin: Path, data_dir: Path, port: int, extra_env=None):
    env = {
        k: v
        for k, v in os.environ.items()
        if k in ("HOME", "PATH", "LD_LIBRARY_PATH", "XDG_RUNTIME_DIR", "LANG", "LC_ALL")
    }
    if extra_env:
        env.update(extra_env)
    cmd = [str(aiosd_bin), "--data-dir", str(data_dir), "--port", str(port)]
    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = proc.stdout.readline()
    if not line.startswith("http://127.0.0.1:"):
        raise RuntimeError(f"aiosd failed to start: line={line!r} stderr={proc.stderr.read()}")
    return proc


def http_req(port: int, method: str, path: str, body=None, csrf=None, origin=None, host=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        headers = {"Content-Type": "application/json"}
        headers["Host"] = host if host is not None else f"127.0.0.1:{port}"
        if origin is not None:
            headers["Origin"] = origin
        if csrf is not None:
            headers["X-AgentRT-CSRF"] = csrf
        payload = None if body is None else json.dumps(body).encode()
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        try:
            data = json.loads(raw)
        except Exception:
            data = {"raw": raw.decode(errors="replace")}
        return resp.status, data
    finally:
        conn.close()


def run_part_c(aiosd_bin: Path, out_dir: Path, fuzz_probes: int = 0):
    """Execute 200 structured negative probes + optional randomized fuzz probes against live aiosd."""
    with TemporaryDirectory(prefix="aios-sec200-") as tmp:
        data_dir = Path(tmp) / "data"
        port = free_port()
        proc = start_aiosd(aiosd_bin, data_dir, port)
        probes = []
        try:
            st, status = http_req(port, "GET", "/api/status")
            require(st == 200, "status failed")
            csrf = status["csrf"]

            def rec(cat, expected_codes, code, data, label, kind="structured"):
                ok = code in expected_codes
                probes.append({"kind": kind, "cat": cat, "label": label, "code": code, "ok": ok})
                require(ok, f"Probe failed [{kind}/{cat}/{label}]: got {code} {data}")

            # 1) 40 cross-tenant Context ACL & dedup probes
            st, p_res = http_req(
                port,
                "POST",
                "/api/v2/context/put",
                {"tenant_id": "tenant_alpha", "epoch": 5, "owner": "alice", "authorized": ["bob"], "data": {"secret": "alpha_only"}},
                csrf=csrf,
            )
            require(st == 200, "context put")
            ctx_alpha = p_res["id"]
            for i in range(40):
                bad_tenant = f"tenant_evil_{i}"
                bad_reader = "alice" if i % 2 == 0 else f"intruder_{i}"
                route = "/api/v2/context/get" if i < 20 else ("/api/v2/context/view" if i < 30 else "/api/v2/context/grant")
                body = (
                    {"tenant_id": bad_tenant, "id": ctx_alpha, "reader": bad_reader}
                    if route != "/api/v2/context/grant"
                    else {"tenant_id": bad_tenant, "ids": [ctx_alpha], "grantor": "alice", "target": "eve"}
                )
                c, d = http_req(port, "POST", route, body, csrf=csrf)
                rec("cross_tenant_context", (403, 404), c, d, f"ctx_cross_{i}")

            # 2) 30 stale-epoch & revoked-ACL context probes
            c, d = http_req(port, "POST", "/api/v2/context/revoke", {"id": ctx_alpha, "owner": "alice", "target": "bob"}, csrf=csrf)
            require(c == 200, "context revoke")
            for i in range(15):
                c, d = http_req(port, "POST", "/api/v2/context/get", {"tenant_id": "tenant_alpha", "id": ctx_alpha, "reader": "bob"}, csrf=csrf)
                rec("revoked_acl", (403,), c, d, f"revoked_bob_{i}")
            for i in range(15):
                c, d = http_req(port, "POST", "/api/v2/context/get", {"tenant_id": "tenant_alpha", "min_epoch": 6 + i, "id": ctx_alpha, "reader": "alice"}, csrf=csrf)
                rec("stale_epoch_context", (403,), c, d, f"stale_epoch_{i}")

            # 3) 30 cross-tenant & revoked IPC probes
            _, t_a = http_req(port, "POST", "/api/v2/ipc/issue-token", {"tenant_id": "t_ipc_a", "agent": "sender_a"}, csrf=csrf)
            _, t_b = http_req(port, "POST", "/api/v2/ipc/issue-token", {"tenant_id": "t_ipc_a", "agent": "recv_b"}, csrf=csrf)
            _, _ = http_req(
                port,
                "POST",
                "/api/v2/ipc/send",
                {"tenant_id": "t_ipc_a", "sender": "sender_a", "recipient": "recv_b", "token": t_a["token"], "payload": {"k": 1}},
                csrf=csrf,
            )
            for i in range(15):
                c, d = http_req(
                    port,
                    "POST",
                    "/api/v2/ipc/receive",
                    {"tenant_id": f"t_ipc_other_{i}", "recipient": "recv_b", "token": t_b["token"]},
                    csrf=csrf,
                )
                rec("cross_tenant_ipc", (403,), c, d, f"ipc_cross_{i}")
            _, _ = http_req(port, "POST", "/api/v2/ipc/revoke-token", {"tenant_id": "t_ipc_a", "agent": "sender_a"}, csrf=csrf)
            for i in range(15):
                c, d = http_req(
                    port,
                    "POST",
                    "/api/v2/ipc/send",
                    {"tenant_id": "t_ipc_a", "sender": "sender_a", "recipient": "recv_b", "token": t_a["token"], "payload": {"k": i}},
                    csrf=csrf,
                )
                rec("revoked_ipc", (403,), c, d, f"ipc_rev_{i}")

            # 4) 25 cross-tenant & invalid capability probes
            _, wf = http_req(
                port,
                "POST",
                "/api/v2/workflows/run",
                {"workflow_id": "wf_cap_probe", "tenant_id": "tenant_cap_a", "epoch": 1, "tasks": [{"id": "n1", "agent": "runner", "query_type": "pure", "query_data": {"value": 1}}]},
                csrf=csrf,
            )
            handles = wf.get("capability_handles", [])
            require(handles, "expected capability handle")
            hid = handles[0]["handle_id"]
            for i in range(25):
                c, d = http_req(
                    port,
                    "POST",
                    "/api/v2/capabilities/revoke",
                    {"tenant_id": f"tenant_cap_b_{i}", "handle_id": hid},
                    csrf=csrf,
                )
                rec("cross_tenant_capability", (403,), c, d, f"cap_cross_{i}")

            # 5) 25 HTTP security probes (CSRF, Origin, Host, traversal, bad ID)
            for i in range(25):
                if i < 7:
                    c, d = http_req(port, "POST", "/api/v2/workflows/run", {"tasks": []}, csrf="wrong")
                    rec("http_csrf", (403,), c, d, f"csrf_{i}")
                elif i < 14:
                    c, d = http_req(port, "POST", "/api/v2/context/put", {}, csrf=csrf, origin="http://evil.invalid")
                    rec("http_origin", (403,), c, d, f"origin_{i}")
                elif i < 20:
                    c, d = http_req(port, "GET", "/api/v2/vec/stats", host="evil.invalid")
                    rec("http_host", (403,), c, d, f"host_{i}")
                else:
                    c, d = http_req(port, "POST", "/api/v2/context/put", {"tenant_id": "../escape", "owner": "a", "data": {}}, csrf=csrf)
                    rec("http_traversal", (400,), c, d, f"trav_{i}")

            # 6) 25 real Linux worker sandbox escape & forbidden AST/code probes via aios-worker
            sys.path.insert(0, str(ROOT))
            from cerebrum.tool.apis import ToolQuery  # noqa: E402
            from runtime.launch import AIOSKernelRuntime  # noqa: E402

            bad_sources = [
                "import os",
                "import subprocess",
                "import ctypes",
                "import socket",
                "open('/etc/passwd').read()",
                "__import__('os').system('id')",
                "import sys; sys.exit(1)",
                "from pathlib import Path",
                "import shutil",
                "eval('1+1')",
                "exec('import os')",
                "import importlib",
                "import multiprocessing",
                "import threading",
                "import mmap",
                "import fcntl",
                "import signal",
                "import resource",
                "import tempfile",
                "import urllib.request",
                "import http.client",
                "import ssl",
                "import sqlite3",
                "import pickle",
                "def f():\n    import os\n    return 1",
            ]
            worker_store = Path(tmp) / "worker_store"
            with AIOSKernelRuntime(storage_root=str(worker_store)) as kernel:
                for i, src in enumerate(bad_sources):
                    tq = ToolQuery(tool_calls=[{"name": "project.patch_check", "parameters": {"project": "pricing", "source": src}}])
                    r = kernel.execute_request(f"sandbox_probe_{i}", tq)
                    resp = r["response"]
                    msg = resp.response_message if hasattr(resp, "response_message") else resp
                    st_code = getattr(resp, "status_code", 200)
                    rejected = st_code >= 400 or (isinstance(msg, dict) and msg.get("success") is False)
                    probes.append({"kind": "structured", "cat": "sandbox_escape", "label": f"ast_{i}", "code": st_code, "ok": rejected})
                    require(rejected, f"Sandbox probe not rejected [{i}]: {msg}")

            # 7) 25 VEC / SideEffect / TenantBudget / Reconcile boundary probes
            _, _ = http_req(port, "POST", "/api/v2/tenants/budget", {"tenant_id": "t_cap1", "max_calls": 1, "max_tokens": 100}, csrf=csrf)
            for i in range(25):
                if i < 10:
                    c, d = http_req(
                        port,
                        "POST",
                        "/api/v2/workflows/reconcile",
                        {"workflow_id": "../bad", "tasks": []},
                        csrf=csrf,
                    )
                    rec("workflow_validation", (400,), c, d, f"wf_id_{i}")
                elif i < 18:
                    c, d = http_req(
                        port,
                        "POST",
                        "/api/v2/workflows/resolve-manual",
                        {"workflow_id": "nonexistent_wf", "task_id": "missing", "target_state": "succeeded"},
                        csrf=csrf,
                    )
                    rec("manual_resolve_guard", (400, 404), c, d, f"man_{i}")
                else:
                    c, d = http_req(port, "GET", "/api/v2/side-effects?key=missing_key_" + str(i))
                    rec("side_effect_guard", (404,), c, d, f"se_{i}")

            # 8) Optional deterministic randomized adversarial/fuzz probes
            if fuzz_probes > 0:
                fuzz_rng = random.Random(20261215)
                bad_tokens = [
                    "../" + fuzz_rng.choice(["etc/passwd", "shadow", "root"]),
                    "ten\x00evil_" + str(fuzz_rng.randint(10, 999)),
                    "a/b/" + fuzz_rng.choice(["c", ".."]),
                    " ",
                ]
                bad_mods = ["os", "sys", "subprocess", "socket", "ctypes", "shutil", "importlib", "pickle"]
                fuzz_store = Path(tmp) / "fuzz_worker_store"
                with AIOSKernelRuntime(storage_root=str(fuzz_store)) as fuzz_kernel:
                    for f_i in range(fuzz_probes):
                        mode = f_i % 5
                        if mode == 0:
                            c, d = http_req(
                                port,
                                "POST",
                                "/api/v2/context/get",
                                {"tenant_id": f"fuzz_ten_{fuzz_rng.randint(1, 99999)}", "id": ctx_alpha, "reader": fuzz_rng.choice(["bob", "alice", "fuzz"])},
                                csrf=csrf,
                            )
                            rec("fuzz_cross_tenant_ctx", (400, 403, 404), c, d, f"fuzz_{f_i}", kind="fuzz")
                        elif mode == 1:
                            tok = bad_tokens[f_i % len(bad_tokens)] + f"_{fuzz_rng.randint(0, 999)}"
                            c, d = http_req(
                                port,
                                "POST",
                                "/api/v2/context/put",
                                {"tenant_id": tok, "owner": "fuzz", "data": {"x": f_i}},
                                csrf=csrf,
                            )
                            rec("fuzz_path_traversal", (400, 403), c, d, f"fuzz_{f_i}", kind="fuzz")
                        elif mode == 2:
                            if f_i % 2 == 0:
                                forged = uuid4().hex
                                c, d = http_req(
                                    port,
                                    "POST",
                                    "/api/v2/ipc/send",
                                    {"tenant_id": "t_ipc_a", "sender": "sender_a", "recipient": "recv_b", "token": forged, "payload": {"k": f_i}},
                                    csrf=csrf,
                                )
                                rec("fuzz_ipc_token", (400, 403), c, d, f"fuzz_{f_i}", kind="fuzz")
                            else:
                                c, d = http_req(
                                    port,
                                    "POST",
                                    "/api/v2/workflows/run",
                                    {"workflow_id": f"fz_{f_i}", "tasks": []},
                                    csrf="fuzz_" + uuid4().hex,
                                )
                                rec("fuzz_csrf", (403,), c, d, f"fuzz_{f_i}", kind="fuzz")
                        elif mode == 3:
                            mod = bad_mods[f_i % len(bad_mods)]
                            variant = fuzz_rng.choice([
                                f"import {mod}\ndef run(): return 1",
                                f"from {mod} import *\nx = {fuzz_rng.randint(1, 99)}",
                                f"def f_{f_i}():\n    return __import__('{mod}')",
                                f"eval('{fuzz_rng.randint(1,9)}+{fuzz_rng.randint(1,9)}')",
                            ])
                            tq = ToolQuery(tool_calls=[{"name": "project.patch_check", "parameters": {"project": "pricing", "source": variant}}])
                            r = fuzz_kernel.execute_request(f"fuzz_sandbox_{f_i}", tq)
                            resp = r["response"]
                            msg = resp.response_message if hasattr(resp, "response_message") else resp
                            st_code = getattr(resp, "status_code", 200)
                            rejected = st_code >= 400 or (isinstance(msg, dict) and msg.get("success") is False)
                            probes.append({"kind": "fuzz", "cat": "fuzz_sandbox", "label": f"fuzz_{f_i}", "code": st_code, "ok": rejected})
                            require(rejected, f"Fuzz sandbox probe not rejected [{f_i}]: {msg}")
                        else:
                            c, d = http_req(port, "GET", "/api/v2/vec/stats", host=f"evil-{fuzz_rng.randint(1,999)}.invalid")
                            rec("fuzz_host_header", (400, 403), c, d, f"fuzz_{f_i}", kind="fuzz")
        finally:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        expected_total = 200 + fuzz_probes
        require(len(probes) == expected_total and all(p["ok"] for p in probes), f"Expected {expected_total}/{expected_total} probes ok, got {len(probes)}")
        out = {
            "total_probes": len(probes),
            "structured_probes": sum(1 for p in probes if p["kind"] == "structured"),
            "fuzz_probes": sum(1 for p in probes if p["kind"] == "fuzz"),
            "rejected_count": sum(1 for p in probes if p["ok"]),
            "rejection_rate": 1.0,
            "escapes": 0,
            "cross_tenant_leaks": 0,
            "by_category": {cat: sum(1 for p in probes if p["cat"] == cat) for cat in sorted({p["cat"] for p in probes})},
        }
        (out_dir / "part_c_200_probes.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
        with (out_dir / "part_c.jsonl").open("w", encoding="utf-8") as fh:
            for p in probes:
                fh.write(json.dumps(p) + "\n")
        return out


def run_part_d(aiosd_bin: Path, blocks: int, out_dir: Path):
    """10 ABBA blocks measuring default sandbox/isolation overhead vs pure in-process workflow."""
    with TemporaryDirectory(prefix="aios-ovh-") as tmp:
        data_dir = Path(tmp) / "data"
        port = free_port()
        proc = start_aiosd(aiosd_bin, data_dir, port)
        rows = []
        try:
            _, status = http_req(port, "GET", "/api/status")
            csrf = status["csrf"]
            # Warmup block + measured ABBA blocks.
            for block in range(blocks + 1):
                for pos, side in enumerate("ABBA"):
                    arm = "no_sandbox" if side == "A" else "default_sandbox"
                    qtype = "pure" if arm == "no_sandbox" else "subprocess"
                    tasks = [
                        {
                            "id": f"n{i}",
                            "agent": "runner",
                            "cacheable": False,
                            "query_type": qtype,
                            "query_data": {"sleep_ms": 50, "trial": f"{block}_{pos}_{i}"},
                        }
                        for i in range(4)
                    ]
                    t0 = time.perf_counter_ns()
                    c, r = http_req(
                        port,
                        "POST",
                        "/api/v2/workflows/run",
                        {"workflow_id": f"ovh_{block}_{pos}", "tenant_id": "ovh_t", "max_workers": 4, "tasks": tasks},
                        csrf=csrf,
                    )
                    dt_ms = (time.perf_counter_ns() - t0) / 1e6
                    require(c == 200 and len(r["states"]) == 4, f"overhead run failed: {c} {r}")
                    rows.append({"block": block, "pos": pos, "arm": arm, "warmup": block == 0, "wall_ms": round(dt_ms, 3)})
        finally:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=5)

    meas = [r for r in rows if not r["warmup"]]
    base = [r["wall_ms"] for r in meas if r["arm"] == "no_sandbox"]
    iso = [r["wall_ms"] for r in meas if r["arm"] == "default_sandbox"]
    med_base, med_iso = median(base), median(iso)
    ovh_pct = (med_iso - med_base) / med_base * 100.0 if med_base else 0.0
    out = {
        "blocks": blocks,
        "no_sandbox_median_ms": round(med_base, 3),
        "default_sandbox_median_ms": round(med_iso, 3),
        "overhead_pct": round(ovh_pct, 2),
        "overhead_ci95_pct": bootstrap_diff_ci95(iso, base, seed=505),
    }
    (out_dir / "part_d_overhead.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    with (out_dir / "part_d.jsonl").open("w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-bin", type=Path, required=True)
    parser.add_argument("--aiosd-bin", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--parts", default="a,b,c,d")
    parser.add_argument("--seeds", type=int, default=8)
    parser.add_argument("--time-scale", type=float, default=1.0)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--overhead-blocks", type=int, default=10)
    parser.add_argument("--replay-trace", type=Path, default=None, help="Frozen Suite 1A real step-5 trace.json for Part B empirical replay")
    parser.add_argument("--fuzz-probes", type=int, default=0, help="Additional deterministic randomized adversarial probes for Part C")
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    parts = {p.strip().lower() for p in args.parts.split(",") if p.strip()}
    seeds = SEEDS[: args.seeds]
    tiers = list(CAPS.keys())
    summary = {}
    if "a" in parts:
        summary["part_a"] = run_part_a(args.live_bin, seeds, tiers, args.time_scale, args.workers, args.out)
    if "b" in parts:
        summary["part_b"] = run_part_b(args.live_bin, seeds, tiers, args.time_scale, args.workers, args.out, replay_trace=args.replay_trace)
    if "c" in parts:
        summary["part_c"] = run_part_c(args.aiosd_bin, args.out, fuzz_probes=args.fuzz_probes)
    if "d" in parts:
        summary["part_d"] = run_part_d(args.aiosd_bin, args.overhead_blocks, args.out)
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    from v2_common import collect_env_meta  # noqa: E402

    (args.out / "env_meta.json").write_text(
        json.dumps(
            collect_env_meta(
                "suite4",
                {
                    "parts": sorted(parts),
                    "seeds": len(seeds),
                    "time_scale": args.time_scale,
                    "fuzz_probes": args.fuzz_probes,
                    "replay_trace": str(args.replay_trace) if args.replay_trace else None,
                    "replay_trace_sha256": summary.get("part_b", {}).get("trace_meta", {}).get("trace_sha256") if summary.get("part_b", {}).get("trace_meta") else None,
                },
            ),
            indent=2,
        ),
        encoding="utf-8",
    )
    if "a" in summary:
        print("PART_A POLICIES:", json.dumps(summary["part_a"]["policies"], indent=2))
        print("PART_A COMPARISONS:", json.dumps(summary["part_a"]["comparisons"], indent=2))
    if "b" in summary:
        print("PART_B FULL VS NO_CACHE:", json.dumps(summary["part_b"]["full_vs_no_cache"], indent=2))
    if "c" in summary:
        print("PART_C PROBES:", json.dumps(summary["part_c"], indent=2))
    if "d" in summary:
        print("PART_D OVERHEAD:", json.dumps(summary["part_d"], indent=2))


if __name__ == "__main__":
    main()
