"""Offline end-to-end tests for LangGraph-stock and LangGraph-hardened baselines."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "tools/live"))
sys.path.insert(0, str(REPO_ROOT / "tests"))

from aios.apps.repo_fixtures import find_aios_worker_binary
from baselines.langgraph.graph_hardened import run_hardened_crash_trial, run_hardened_stage
from baselines.langgraph.graph_stock import run_stock_crash_trial, run_stock_stage
from test_repo_repair_app import RepoRepairMockUpstream
import vieg_campaign_v2 as vc2


class TestLangGraphBaselines(unittest.TestCase):
    def _with_gate(self, fn):
        upstream = RepoRepairMockUpstream()
        gate = vc2.ViegGateV2(upstream, "step-5", max_tokens_cap=4096)
        th = threading.Thread(target=gate.serve_forever, daemon=True)
        th.start()
        try:
            with tempfile.TemporaryDirectory(prefix="lg_test_") as tmp:
                fn(gate, Path(tmp))
        finally:
            gate.shutdown()
            gate.server_close()

    def test_stock_vs_hardened_e2e_stage1_and_stage2(self):
        wb = find_aios_worker_binary()

        def _run(gate, root: Path):
            base_url = f"http://127.0.0.1:{gate.server_port}/v1"
            sink_path = root / "sink.jsonl"

            s1_stock = run_stock_stage(
                repo_name="order_service",
                stage=1,
                work_root=root / "stock_s1",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
            )
            self.assertTrue(s1_stock["tests_passed"], s1_stock)
            self.assertTrue(s1_stock["zip_deliverable"]["zip_retest_passed"])
            self.assertEqual(s1_stock["sandbox_backend"], "python_subprocess_no_os_sandbox")
            self.assertEqual(s1_stock["dynamic_spawn_count"], 3)
            self.assertEqual(s1_stock["duplicate_publishes"], 0)

            s1_hard = run_hardened_stage(
                repo_name="order_service",
                stage=1,
                work_root=root / "hard_s1",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
                worker_binary=wb,
            )
            self.assertTrue(s1_hard["tests_passed"], s1_hard)
            self.assertTrue(s1_hard["zip_deliverable"]["zip_retest_passed"])
            if wb is not None:
                self.assertEqual(s1_hard["sandbox_backend"], "aios_worker_sandbox_exec")

            s2_hard = run_hardened_stage(
                repo_name="order_service",
                stage=2,
                work_root=root / "hard_s2",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
                worker_binary=wb,
                baseline_files=s1_hard["final_files"],
            )
            self.assertTrue(s2_hard["tests_passed"], s2_hard)
            self.assertTrue(s2_hard["zip_deliverable"]["zip_retest_passed"])

        self._with_gate(_run)

    def test_c2_sigkill_stock_duplicates_while_hardened_deduplicates(self):
        wb = find_aios_worker_binary()

        def _run(gate, root: Path):
            base_url = f"http://127.0.0.1:{gate.server_port}/v1"
            sink_path = root / "crash_sink.jsonl"

            stock_c2 = run_stock_crash_trial(
                repo_name="order_service",
                work_root=root / "stock_c2",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
                crash_point="C2",
            )
            self.assertTrue(stock_c2["recovered_ok"], stock_c2)
            self.assertLess(stock_c2["killed_returncode"], 0)
            self.assertEqual(stock_c2["external_publish_count"], 2, stock_c2)
            self.assertEqual(stock_c2["duplicate_publishes"], 1, stock_c2)

            hard_c2 = run_hardened_crash_trial(
                repo_name="order_service",
                work_root=root / "hard_c2",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
                crash_point="C2",
                worker_binary=wb,
            )
            self.assertTrue(hard_c2["recovered_ok"], hard_c2)
            self.assertEqual(hard_c2["external_publish_count"], 1, hard_c2)
            self.assertEqual(hard_c2["duplicate_publishes"], 0, hard_c2)
            self.assertEqual(hard_c2["side_effect_status"], "deduplicated_by_app_store")

            stock_c3 = run_stock_crash_trial(
                repo_name="order_service",
                work_root=root / "stock_c3",
                base_url=base_url,
                api_key=gate.secret,
                model_name="step-5",
                sink_path=sink_path,
                crash_point="C3",
            )
            self.assertTrue(stock_c3["recovered_ok"], stock_c3)
            self.assertEqual(stock_c3["llm_reexec_after_resume"], 0)
            self.assertEqual(stock_c3["duplicate_publishes"], 0)

        self._with_gate(_run)


if __name__ == "__main__":
    unittest.main()
