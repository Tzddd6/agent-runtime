"""Offline unit tests for vieg_campaign.py using a strictly local mock upstream."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/live"))

import vieg_campaign as vc  # noqa: E402


AIOSD_BIN = ROOT / "rust/target/release/aiosd"


class MockUpstream:
    def __init__(self):
        self.count = 0
        self.lock = threading.Lock()

    def checkpoint(self):
        return round(self.count * 0.002, 6)

    def call(self, data, record):
        with self.lock:
            self.count += 1
            serial = self.count
        assert data["temperature"] == 0
        assert data["reasoning_effort"] == "low"
        assert data["max_tokens"] <= 768
        msgs = data["messages"]
        sys_txt = msgs[0]["content"]
        user_txt = msgs[-1]["content"]
        # Deterministic responses matching real Step JSON verdicts.
        if "baseline service policy" in sys_txt:
            content = json.dumps({"sla": "ok"})
        elif "policy alignment" in sys_txt:
            content = json.dumps({"aligned": True})
        elif "Audit branch" in sys_txt:
            if "east=" in user_txt:
                val = int(user_txt.split("east=")[1].split(".")[0])
                ok = val <= 10
                content = json.dumps({"branch": "A", "ok": ok})
            elif "load=" in user_txt:
                load = int(user_txt.split("load=")[1].split(",")[0])
                cap = int(user_txt.split("cap=")[1].split(".")[0])
                content = json.dumps({"branch": "B", "ok": load <= cap})
            else:
                west = int(user_txt.split("west=")[1].split(".")[0])
                content = json.dumps({"branch": "C", "ok": west <= 12})
        else:
            ok_all = user_txt.count('"ok":false') == 0 and user_txt.count('"ok": false') == 0
            content = "SHIP" if ok_all else "HOLD"
        prompt_toks = max(16, len(vc.pack(msgs)) // 4)
        comp_toks = max(4, len(content) // 4)
        payload = json.dumps(
            {
                "id": f"mock_{serial}",
                "model": data["model"],
                "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": prompt_toks,
                    "completion_tokens": comp_toks,
                    "total_tokens": prompt_toks + comp_toks,
                },
            }
        ).encode()
        record.update(
            serial=serial,
            upstream_ms=2.5,
            http=200,
            model_match=True,
            id_hash=vc.digest(f"mock_{serial}"),
            finish="stop",
            prompt=prompt_toks,
            completion=comp_toks,
            cached=0,
            reasoning=0,
            total=prompt_toks + comp_toks,
        )
        return 200, payload


@unittest.skipUnless(AIOSD_BIN.is_file(), "release aiosd binary required")
class ViegCampaignUnitTests(unittest.TestCase):
    def test_gate_vieg_incremental_ipc_and_savings(self):
        upstream = MockUpstream()
        gate = vc.ViegGate(upstream, "step-5")
        th = threading.Thread(target=gate.serve_forever, daemon=True)
        th.start()
        try:
            with TemporaryDirectory(prefix="vieg-ut-") as tmp:
                out = Path(tmp) / "out"
                args = type(
                    "Args",
                    (),
                    {
                        "aiosd_bin": AIOSD_BIN,
                        "out": out,
                        "mode": "full",
                        "model": "step-5",
                        "tasks_per_batch": 2,  # 2*2*2 = 8 tasks x 3 stages
                        "ipc_messages": 60,
                        "cgroup_root": None,
                    },
                )()
                vc.run_campaign(args, upstream, gate)
                summary = json.loads((out / "summary.json").read_text())
                comp = summary["comparison"]
                self.assertEqual(summary["unique_tasks"], 8)
                self.assertEqual(summary["ipc"]["sent"], 60)
                self.assertEqual(summary["ipc"]["delivery_rate"], 1.0)
                self.assertLess(comp["step_calls_delta_pct"], -40.0)
                self.assertLess(comp["tokens_delta_pct"], -50.0)
                self.assertLess(comp["context_bytes_delta_pct"], -40.0)
                self.assertEqual(comp["stale_or_duplicate"], 0)
                self.assertGreater(summary["vieg"]["vec_hits"], 0)
                self.assertGreaterEqual(summary["vieg"]["reval_passed"], summary["vieg"]["vec_hits"])
                self.assertEqual(summary["vieg"]["reval_failed"], 0)
                self.assertGreaterEqual(summary["vieg"]["accuracy"], summary["baseline"]["accuracy"])
        finally:
            gate.shutdown()
            gate.server_close()

    def test_preflight_makes_exact_4_calls(self):
        upstream = MockUpstream()
        gate = vc.ViegGate(upstream, "step-5")
        th = threading.Thread(target=gate.serve_forever, daemon=True)
        th.start()
        try:
            with TemporaryDirectory(prefix="vieg-pf-") as tmp:
                out = Path(tmp) / "pf"
                args = type(
                    "Args",
                    (),
                    {
                        "aiosd_bin": AIOSD_BIN,
                        "out": out,
                        "mode": "preflight",
                        "model": "step-5",
                        "cgroup_root": None,
                    },
                )()
                vc.run_campaign(args, upstream, gate)
                pf = json.loads((out / "preflight.json").read_text())
                self.assertEqual(pf["receipts_count"], 4)
                self.assertTrue(pf["all_http_200"])
                self.assertIn(pf["synthesizer_verdict"], ("SHIP", "HOLD"))
        finally:
            gate.shutdown()
            gate.server_close()


if __name__ == "__main__":
    unittest.main()
