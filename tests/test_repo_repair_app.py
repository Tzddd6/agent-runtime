"""End-to-end tests for all 11 AIOS/VIEG capabilities via repo_repair_app & aiosd."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "tools/live"))

from aios.apps.repo_fixtures import REPOS, apply_valid_module_updates, find_aios_worker_binary, materialize_repo, read_repo_snapshot
from aios.apps.repo_repair_app import (
    AiosClient,
    run_constrained_batch_comparison,
    run_repo_lifecycle,
    run_repo_stage,
)
import vieg_campaign_v2 as vc2


def _find_aiosd() -> Path | None:
    cands = [
        p
        for p in (
            REPO_ROOT / "rust" / "target" / "debug" / "aiosd",
            REPO_ROOT / "rust" / "target" / "release" / "aiosd",
        )
        if p.is_file() and os.access(p, os.X_OK)
    ]
    return max(cands, key=lambda p: p.stat().st_mtime) if cands else None


class RepoRepairMockUpstream:
    """Deterministic OpenAI-compatible mock LLM backend exercising dynamic plans + multi-file repair."""

    def __init__(self):
        self.lock = threading.Lock()
        self.count = 0
        self.used_cny = 1.0

    def meter(self):
        with self.lock:
            return round(self.used_cny, 6)

    def call(self, data, record):
        with self.lock:
            self.count += 1
            serial = self.count
        msgs = data["messages"]
        sys_txt = msgs[0]["content"]
        user_txt = msgs[-1]["content"]

        if "dynamic DAG planner" in sys_txt:
            # Parse which repo & stage, emit spawn_tasks JSON preserving embedded template fields!
            repo_name = None
            for name in REPOS:
                if f"'{name}'" in user_txt:
                    repo_name = name
                    break
            assert repo_name is not None, f"missing repo in planner prompt: {user_txt}"
            spec = REPOS[repo_name]
            stage = 2 if "(stage 2)" in user_txt else 1
            m_json = re.search(r"(\{\s*\"spawn_tasks\".*\})", user_txt, re.DOTALL)
            if m_json:
                parsed = json.loads(m_json.group(1))
                content = json.dumps({"spawn_tasks": parsed["spawn_tasks"]}, ensure_ascii=False)
            else:
                targets = list(spec["editable_files"]) if stage == 1 else list(spec["stage2_affected_files"])
                spawn_tasks = [
                    {
                        "id": f"patch_{Path(rel).stem}",
                        "agent": "file_patcher",
                        "query_type": "llm",
                        "wire_into": ["code_reviewer"],
                        "query_data": {
                            "repo": repo_name,
                            "target_file": rel,
                            "stage": stage,
                            "model": data["model"],
                            "temperature": 0,
                            "reasoning_effort": "low",
                            "max_tokens": 900,
                            "messages": [
                                {"role": "system", "content": f"Fix module {rel} in Python repo {repo_name}."},
                                {"role": "user", "content": f"Target file: {rel} | Repo: {repo_name} | Stage: {stage}"},
                            ],
                        },
                    }
                    for rel in targets
                ]
                content = json.dumps({"spawn_tasks": spawn_tasks})
        elif "code_reviewer" in sys_txt or "Review " in user_txt:
            content = json.dumps({"verdict": "APPROVE", "notes": "all modules verified"})
        else:
            # Identify repo + file + stage cleanly from messages.
            combined = f"{sys_txt}\n{user_txt}"
            repo_name = next((r for r in REPOS if r in combined), None)
            assert repo_name is not None, f"repo missing in prompt: {combined[:240]}"
            spec = REPOS[repo_name]
            stage = 2 if ("Stage: 2" in combined or "Stage 2" in combined or "(stage 2)" in combined or "Revision for affected module" in combined or "7500" in combined or "cooldown extension" in combined or "bonus = 60" in combined or "3x base_cap" in combined or "tax_exempt" in combined) else 1
            m_tgt = re.search(r"Target(?: file)?:\s*([^\s|]+)", combined)
            if m_tgt and m_tgt.group(1) in spec["editable_files"]:
                target_rel = m_tgt.group(1)
            else:
                target_rel = next((rel for rel in spec["editable_files"] if rel in combined), spec["editable_files"][0])
            if stage == 2 and target_rel in spec["reference_stage2"]:
                content = spec["reference_stage2"][target_rel]
            else:
                content = spec["reference_stage1"][target_rel]

        ptoks = max(16, len(vc2.pack(msgs).encode("utf-8")) // 4)
        ctoks = max(4, len(content.encode("utf-8")) // 4)
        payload = json.dumps({
            "id": f"mock_repo_{serial}",
            "model": data["model"],
            "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": ptoks, "completion_tokens": ctoks, "total_tokens": ptoks + ctoks},
        }).encode("utf-8")
        record.update(
            serial=serial,
            upstream_ms=1.0,
            http=200,
            model_match=True,
            id_hash=vc2.digest(f"mock_repo_{serial}"),
            finish="stop",
            prompt=ptoks,
            completion=ctoks,
            cached=0,
            reasoning=0,
            total=ptoks + ctoks,
        )
        return 200, payload


AIOSD_BIN = _find_aiosd()


@unittest.skipUnless(AIOSD_BIN is not None, "compiled aiosd binary required")
class EndToEndRepoRepairAppTests(unittest.TestCase):
    def _with_aiosd_and_gate(self, fn):
        upstream = RepoRepairMockUpstream()
        gate = vc2.ViegGateV2(upstream, "step-5")
        th = threading.Thread(target=gate.serve_forever, daemon=True)
        th.start()
        with tempfile.TemporaryDirectory(prefix="aios_app_ut_") as tmp:
            data_dir = Path(tmp) / "data"
            data_dir.mkdir()
            aiosd = vc2.AiosdServerV2(AIOSD_BIN, data_dir, None)
            aiosd.start(gate.server_port, gate.secret, "step-5")
            try:
                client = AiosClient(f"http://127.0.0.1:{aiosd.port}", csrf_token=aiosd.csrf)
                fn(upstream, gate, aiosd, client, Path(tmp))
            finally:
                aiosd.stop()
                gate.shutdown()
                gate.server_close()

    def test_multifile_app_lifecycle_persistence_and_admit_batch(self):
        def _run(upstream, gate, aiosd, client, root):
            wb = find_aios_worker_binary()
            # 1. Full Stage 1 -> Stage 2 -> Stage 3 lifecycle for order_service & invoice_engine.
            for repo_name in ("order_service", "invoice_engine"):
                rep = run_repo_lifecycle(client, repo_name, root / "runs", model_name="step-5", worker_binary=wb)
                s1 = rep["stage1"]
                s2 = rep["stage2"]
                s3 = rep["stage3"]

                self.assertTrue(s1["tests_passed"], f"{repo_name} s1 failed: {s1['test_report']}")
                self.assertEqual(s1["dynamic_spawn_count"], 3, f"expected dynamic 3 module spawn: {s1}")
                self.assertTrue(s1["handoff"]["ipc_refs_received"], "expected IPC handle ref")
                self.assertTrue(s1["zip_deliverable"]["zip_retest_passed"], "expected ZIP retest pass")
                self.assertEqual(s1["side_effect_status"], "committed")

                # Stage 2 incremental revision: untouched 2 modules + repo_inspector hit VEC!
                self.assertTrue(s2["tests_passed"], f"{repo_name} s2 failed: {s2['test_report']}")
                self.assertGreaterEqual(len(s2["vec_hits"]), 3, f"expected VEC reuse on untouched nodes: {s2['vec_hits']}")
                self.assertIn("repo_inspector", s2["vec_hits"])

                # Stage 3 post revoke-epoch: stale_rejections > 0 logged in vec_audit_log!
                self.assertTrue(s3["tests_passed"], f"{repo_name} s3 failed")
                self.assertGreater(s3["vec_stats"]["stale_rejections"], 0)
                events = [e["event"] for e in s3["vec_audit_events"]]
                self.assertIn("stale_rejected", events)
                self.assertIn("revalidation_passed", events)
                self.assertEqual(s3["side_effect_status"], "committed")

            # 2. Persist tenant budget + VEC counters across SIGKILL + restart!
            bset = client.request("POST", "/api/v2/tenants/budget", {"tenant_id": "t_sigkill", "max_calls": 33, "max_tokens": 8800})
            self.assertEqual(bset["max_calls"], 33)
            stats_before = client.request("GET", "/api/v2/vec/stats")
            aiosd.sigkill()
            aiosd.start(gate.server_port, gate.secret, "step-5")
            client2 = AiosClient(f"http://127.0.0.1:{aiosd.port}", csrf_token=aiosd.csrf)

            bget = client2.request("GET", "/api/v2/tenants/budget?tenant_id=t_sigkill")
            self.assertTrue(bget["configured"])
            self.assertEqual(bget["max_calls"], 33)
            self.assertEqual(bget["max_tokens"], 8800)

            stats_after = client2.request("GET", "/api/v2/vec/stats")
            self.assertEqual(stats_after["revalidations_passed"], stats_before["revalidations_passed"])
            self.assertEqual(stats_after["stale_rejections"], stats_before["stale_rejections"])
            audit_after = client2.request("GET", "/api/v2/vec/audit-log?limit=20")
            self.assertGreater(len(audit_after["events"]), 0)

            # 3. Live constrained batch admission (`joint2` vs `fifo`).
            batch = run_constrained_batch_comparison(client2, root / "batch", model_name="step-5")
            for pol in ("joint2", "fifo"):
                self.assertEqual(batch[pol]["failed_count"], 0, f"{pol}: {batch[pol]}")
                self.assertEqual(batch[pol]["rejected_budget_count"], 1, f"{pol}: {batch[pol]}")
                total_accounted = (
                    batch[pol]["admitted_count"]
                    + batch[pol]["rejected_budget_count"]
                    + batch[pol]["rejected_deadline_count"]
                )
                self.assertEqual(total_accounted, 5, f"{pol}: {batch[pol]}")
            self.assertEqual(batch["joint2"]["admitted_count"], 4, batch["joint2"])
            self.assertEqual(batch["joint2"]["on_time_count"], 4, batch["joint2"])
            self.assertGreater(batch["joint2"]["on_time_count"], batch["fifo"]["on_time_count"])

            # 3b. Zero-prime native VEC reuse from Stage 1 dynamic spawn -> Stage 2 unaffected nodes!
            ten_zp = "t_zero_prime_order"
            s1_zp = run_repo_stage(client2, "order_service", root / "zp", stage=1, tenant_id=ten_zp, epoch=1, min_valid_epoch=1, model_name="step-5", worker_binary=wb)
            self.assertTrue(s1_zp["tests_passed"])
            s2_zp = run_repo_stage(client2, "order_service", root / "zp", stage=2, tenant_id=ten_zp, epoch=2, min_valid_epoch=1, model_name="step-5", incremental=True, baseline_files=s1_zp["final_files"], worker_binary=wb)
            self.assertTrue(s2_zp["tests_passed"])
            self.assertGreaterEqual(len(s2_zp["vec_hits"]), 2, f"expected zero-prime VEC hits from stage 1 dynamic spawn: {s2_zp['vec_hits']}")

            # 4. Active memfd lease revocation kills bound live reader PID.
            put_ctx = client2.request(
                "POST",
                "/api/v2/context/put",
                {"tenant_id": "t_rev", "epoch": 1, "owner": "insp", "authorized": ["rdr"], "shared": True, "data": {"k": "v"}},
            )
            lease = client2.request(
                "POST",
                "/api/v2/context/open-shared-lease",
                {"tenant_id": "t_rev", "id": put_ctx["id"], "reader": "rdr", "bind_live_reader": True},
            )
            rpid = int(lease["reader_pid"])
            self.assertTrue(Path(f"/proc/{rpid}").exists())
            rev = client2.request(
                "POST",
                "/api/v2/context/revoke-lease",
                {"tenant_id": "t_rev", "lease_id": lease["lease_id"]},
            )
            self.assertTrue(rev["revoked"])
            self.assertIn(rpid, rev["pids_terminated"])
            deadline = time.monotonic() + 2.0
            while Path(f"/proc/{rpid}").exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertFalse(Path(f"/proc/{rpid}").exists(), "bound reader PID must terminate cleanly")

        self._with_aiosd_and_gate(_run)

    def test_apply_valid_module_updates_rejects_syntax_error_safely(self):
        with tempfile.TemporaryDirectory(prefix="aios_syntax_ut_") as tmp:
            rdir = materialize_repo("order_service", Path(tmp) / "order", stage=1)
            snap = read_repo_snapshot(rdir, "order_service")
            orig_refunds = snap["files"]["src/order_service/refunds.py"]
            all_files, _, _, errs = apply_valid_module_updates(
                rdir,
                "order_service",
                {
                    "src/order_service/pricing.py": REPOS["order_service"]["reference_stage1"]["src/order_service/pricing.py"],
                    "src/order_service/refunds.py": "def broken(:\n",
                },
                snap["files"],
            )
            self.assertEqual(len(errs), 1)
            self.assertIn("refunds.py", errs[0])
            self.assertEqual(all_files["src/order_service/refunds.py"], orig_refunds)
            self.assertEqual(
                all_files["src/order_service/pricing.py"].strip(),
                REPOS["order_service"]["reference_stage1"]["src/order_service/pricing.py"].strip(),
            )

    def test_live_aiosd_sigkill_autonomous_attach_running_takeover(self):
        def _run(upstream, gate, aiosd, client, root):
            se_key = "se_live_orphan_takeover_1"
            wf_spec = {
                "workflow_id": "wf_live_orphan_1",
                "tenant_id": "t_orphan",
                "epoch": 1,
                "min_valid_epoch": 1,
                "tasks": [
                    {
                        "id": "work",
                        "agent": "worker_orphan",
                        "query_type": "subprocess",
                        "idempotent": False,
                        "side_effect_key": se_key,
                        "query_data": {"sleep_ms": 1200, "result_payload": {"artifact": "bundle.zip", "ok": True}},
                    }
                ],
            }

            result_holder = {}

            def _launch():
                try:
                    result_holder["res"] = client.request("POST", "/api/v2/workflows/run", wf_spec)
                except Exception as exc:
                    result_holder["err"] = repr(exc)

            t = threading.Thread(target=_launch, daemon=True)
            t.start()

            # Wait until checkpoint shows 'work' in running state with a live pid, then SIGKILL aiosd!
            deadline = time.monotonic() + 5.0
            live_pid = None
            while time.monotonic() < deadline:
                try:
                    st = client.request("GET", "/api/v2/workflows/status?workflow_id=wf_live_orphan_1")
                    graph = st.get("graph") or st
                    nodes = graph.get("nodes", [])
                    if any(n.get("id") == "work" and n.get("state") == "running" for n in nodes):
                        live_pid = True
                        break
                except Exception:
                    pass
                time.sleep(0.05)
            self.assertTrue(live_pid, f"workflow never entered running state: {result_holder}")
            time.sleep(0.15)
            aiosd.sigkill()
            t.join(timeout=2.0)

            # Restart aiosd cleanly; resume=True defaults reconcile_live=True and adopts orphan autonomously!
            aiosd.start(gate.server_port, gate.secret, "step-5")
            client2 = AiosClient(f"http://127.0.0.1:{aiosd.port}", csrf_token=aiosd.csrf)
            resumed = client2.request(
                "POST",
                "/api/v2/workflows/run",
                {**wf_spec, "resume": True},
            )
            self.assertEqual(resumed["states"]["work"], "succeeded", f"resumed={resumed}")
            self.assertEqual(resumed["attempts"]["work"], 1, "must NOT replay surviving orphan")
            self.assertEqual(resumed["results"]["work"]["autonomous_takeover"], True)
            self.assertEqual(resumed["results"]["work"]["payload"]["artifact"], "bundle.zip")
            se = client2.request("GET", f"/api/v2/side-effects?key={se_key}")
            self.assertEqual(se["status"], "committed")

        self._with_aiosd_and_gate(_run)

    def test_apply_valid_module_updates_rejects_syntax_error_safely(self):
        with tempfile.TemporaryDirectory(prefix="aios_syntax_ut_") as tmp:
            rdir = materialize_repo("order_service", Path(tmp) / "order", stage=1)
            snap = read_repo_snapshot(rdir, "order_service")
            orig_refunds = snap["files"]["src/order_service/refunds.py"]
            all_files, _, _, errs = apply_valid_module_updates(
                rdir,
                "order_service",
                {
                    "src/order_service/pricing.py": REPOS["order_service"]["reference_stage1"]["src/order_service/pricing.py"],
                    "src/order_service/refunds.py": "def broken(:\n",
                },
                snap["files"],
            )
            self.assertEqual(len(errs), 1)
            self.assertIn("refunds.py", errs[0])
            self.assertEqual(all_files["src/order_service/refunds.py"], orig_refunds)
            self.assertEqual(
                all_files["src/order_service/pricing.py"].strip(),
                REPOS["order_service"]["reference_stage1"]["src/order_service/pricing.py"].strip(),
            )


if __name__ == "__main__":
    unittest.main()
