"""Unit tests for tools/verify_v3_evidence.py ensuring raw recomputation and tamper detection."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "tools"))

import verify_v3_evidence as v3


def _write_jsonl(path: Path, rows: list[dict]):
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def _write_raw_sums(run_dir: Path):
    lines = []
    for p in sorted(run_dir.rglob("*")):
        if p.is_file() and p.name != "RAW_SHA256SUMS" and p.suffix in (".jsonl", ".json"):
            digest = hashlib.sha256(p.read_bytes()).hexdigest()
            lines.append(f"{digest}  {p.relative_to(run_dir).as_posix()}")
    (run_dir / "RAW_SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


class VerifyV3EvidenceTests(unittest.TestCase):
    def test_verify_v3_passes_clean_data_and_catches_zero_stale_rejections(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bdir = root / "v3-final-build"
            bdir.mkdir()
            (bdir / "aiosd").write_bytes(b"bin-aiosd")
            bin_sha = hashlib.sha256(b"bin-aiosd").hexdigest()
            (bdir / "SHA256SUMS").write_text(f"{bin_sha}  aiosd\n", encoding="utf-8")

            tdir = root / "nn_v3"
            app = tdir / "repo_repair_app"
            app.mkdir(parents=True)
            (app / "env_meta.json").write_text(
                json.dumps({"cgroup": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824}}),
                encoding="utf-8",
            )
            repos_summary = {}
            vec_events = []
            for name in ("order_service", "inventory_ledger", "rate_gateway", "invoice_engine"):
                repos_summary[name] = {
                    "stage1": {
                        "tests_passed": True,
                        "dynamic_spawn_count": 3,
                        "zip_deliverable": {"zip_retest_passed": True},
                        "side_effect_status": "committed",
                        "handoff": {"ipc_refs_received": ["ctx_1"], "shared_memfd": True},
                        "sandbox_backend": "aios_worker_sandbox_exec",
                    },
                    "stage2": {
                        "tests_passed": True,
                        "vec_hits": ["repo_inspector", "patch_a", "patch_b"],
                        "zip_deliverable": {"zip_retest_passed": True},
                        "side_effect_status": "committed",
                        "handoff": {"ipc_refs_received": ["ctx_2"], "shared_memfd": True},
                        "sandbox_backend": "aios_worker_sandbox_exec",
                    },
                    "stage3": {
                        "tests_passed": True,
                        "vec_stats": {"stale_rejections": 2},
                        "zip_deliverable": {"zip_retest_passed": True},
                        "side_effect_status": "committed",
                        "handoff": {"ipc_refs_received": ["ctx_3"], "shared_memfd": True},
                        "sandbox_backend": "aios_worker_sandbox_exec",
                    },
                }
                vec_events.extend([
                    {"event": "revalidation_passed", "tenant_id": name},
                    {"event": "revalidation_passed", "tenant_id": name},
                    {"event": "revalidation_passed", "tenant_id": name},
                    {"event": "stale_rejected", "tenant_id": name},
                    {"event": "stale_rejected", "tenant_id": name},
                ])
            batch_rows = [
                {"policy": "joint2", "status": "admitted", "on_time": True},
                {"policy": "joint2", "status": "queued_then_admitted", "on_time": True},
                {"policy": "joint2", "status": "admitted", "on_time": True},
                {"policy": "joint2", "status": "admitted", "on_time": True},
                {"policy": "joint2", "status": "rejected_budget", "on_time": False},
                {"policy": "fifo", "status": "admitted", "on_time": True},
                {"policy": "fifo", "status": "admitted", "on_time": True},
                {"policy": "fifo", "status": "admitted", "on_time": False},
                {"policy": "fifo", "status": "admitted", "on_time": False},
                {"policy": "fifo", "status": "rejected_budget", "on_time": False},
            ]
            (app / "summary.json").write_text(
                json.dumps({
                    "repos": repos_summary,
                    "constrained_batch": {
                        "joint2": {"admitted_count": 4, "on_time_count": 4, "rejected_budget_count": 1},
                        "fifo": {"admitted_count": 4, "on_time_count": 2, "rejected_budget_count": 1},
                    },
                }),
                encoding="utf-8",
            )
            _write_jsonl(app / "app_receipts.jsonl", [{"http": 200, "model_match": True, "total": 100}])
            _write_jsonl(app / "batch_decisions.jsonl", batch_rows)
            _write_jsonl(app / "vec_audit_events.jsonl", vec_events)
            (app / "runtime_probes.json").write_text(
                json.dumps({
                    "autonomous_orphan_takeover": {
                        "succeeded": True,
                        "attempts": 1,
                        "autonomous_takeover": True,
                        "side_effect_committed": True,
                    },
                    "default_sandbox_probes": {
                        "read_outside_blocked": True,
                        "write_outside_blocked": True,
                        "tcp_connect_blocked": True,
                        "legitimate_workspace_allowed": True,
                    },
                    "active_lease_revocation": {
                        "revoked": True,
                        "acl_revoked": True,
                        "pid_terminated": True,
                        "pid_gone_after_revoke": True,
                    },
                }),
                encoding="utf-8",
            )
            _write_raw_sums(tdir)

            prereg = {
                "prereg_version": "v3.0-test",
                "frozen_build_sha256": {"aiosd": bin_sha},
                "required_targets": ["nn_v3"],
                "resource_envelope": {"cpu_max": "200000 100000", "memory_max_bytes": 1073741824},
                "thresholds": {
                    "require_persistent_suite1a": False,
                    "require_persistent_suite1b": False,
                    "repo_repair_app": {
                        "min_dynamic_spawns": 12,
                        "min_stage2_vec_hits_per_repo": 3,
                        "min_stage3_stale_rejections": 4,
                        "min_batch_admitted": 4,
                        "require_sandbox_exec": True,
                    },
                },
            }
            rep_ok = v3.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertTrue(rep_ok["passed"], f"failures={rep_ok['failures']}")

            # Tamper stale_rejected events out -> RAW_SHA256SUMS & stale count failure caught!
            _write_jsonl(app / "vec_audit_events.jsonl", [{"event": "revalidation_passed"} for _ in range(12)])
            _write_raw_sums(tdir)
            rep_bad = v3.audit_directory(root, prereg, skip_script_hash_check=True)
            self.assertFalse(rep_bad["passed"])
            self.assertTrue(any("stale_rejected" in f for f in rep_bad["failures"]))


if __name__ == "__main__":
    unittest.main()
