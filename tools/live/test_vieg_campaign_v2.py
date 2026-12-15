"""Offline unit tests for vieg_campaign_v2.py (Suites 1A, 1B, and 3B) against live aiosd + mock upstream."""

import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
import threading
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/live"))

import vieg_campaign_v2 as vc2  # noqa: E402


AIOSD_BIN = ROOT / "rust/target/release/aiosd"


class MockUpstreamV2:
    def __init__(self):
        self.count = 0
        self.used_cny = 10.0
        self.lock = threading.Lock()

    def meter(self):
        with self.lock:
            return round(self.used_cny, 6)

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

        # Suite 1B Python code-repair tasks (check calc_total first since its prompt mentions calc_a/calc_b)
        if "calc_total(qty)" in sys_txt:
            m = re.search(r"calc_a\(qty\) \+ calc_b\(qty\) \+ (\d+)", user_txt)
            code = f"def calc_total(qty):\n    return calc_a(qty) + calc_b(qty) + {m.group(1)}"
            content = json.dumps({"code": code})
        elif "calc_a(qty)" in sys_txt:
            m = re.search(r"min\(qty \* (\d+), (\d+)\)", user_txt)
            code = f"def calc_a(qty):\n    return min(qty * {m.group(1)}, {m.group(2)})"
            content = json.dumps({"code": code})
        elif "calc_b(qty)" in sys_txt:
            m = re.search(r"return qty \* (\d+)\.", user_txt)
            code = f"def calc_b(qty):\n    return qty * {m.group(1)}"
            content = json.dumps({"code": code})
        # Suite 3B workflow nodes
        elif '"a":true/false' in sys_txt:
            val = int(user_txt.split("east=")[1].split()[0])
            content = json.dumps({"a": val <= 10})
        elif '"b":true/false' in sys_txt:
            val = int(user_txt.split("west=")[1].split()[0])
            content = json.dumps({"b": val <= 10})
        elif '"c":true/false' in sys_txt:
            s_val = int(user_txt.split("sum=")[1].split(",")[0])
            c_val = int(user_txt.split("cap=")[1].split()[0])
            content = json.dumps({"c": s_val <= c_val})
        elif "all true else HOLD" in sys_txt:
            ok_all = user_txt.count(":false") == 0 and user_txt.count(": false") == 0
            content = "SHIP" if ok_all else "HOLD"
        # Suite 1A compliance audit tasks
        elif "security baseline metadata" in sys_txt:
            content = json.dumps({"sec": "ok"})
        elif "baseline service policy" in sys_txt:
            content = json.dumps({"sla": "ok"})
        elif "Confirm release scope" in sys_txt:
            content = json.dumps({"scope": "ok"})
        elif "policy alignment" in sys_txt:
            content = json.dumps({"aligned": True})
        elif "Audit branch" in sys_txt:
            if "east=" in user_txt:
                val = int(user_txt.split("east=")[1].split(".")[0])
                content = json.dumps({"branch": "A", "ok": val <= 10})
            elif "load=" in user_txt:
                load = int(user_txt.split("load=")[1].split(",")[0])
                cap = int(user_txt.split("cap=")[1].split(".")[0])
                content = json.dumps({"branch": "B", "ok": load <= cap})
            else:
                west = int(user_txt.split("west=")[1].split(".")[0])
                content = json.dumps({"branch": "C", "ok": west <= 12})
        else:
            compact = user_txt.replace("\\", "").replace(" ", "")
            ok_all = ('"ok":false' not in compact) and ("HOLD_" not in compact)
            content = "SHIP" if ok_all else "HOLD"

        prompt_toks = max(16, len(vc2.pack(msgs).encode("utf-8")) // 4)
        comp_toks = max(4, len(content.encode("utf-8")) // 4)
        total_toks = prompt_toks + comp_toks
        with self.lock:
            self.used_cny += round(prompt_toks * 0.00001 + comp_toks * 0.00005 + 0.001, 6)
        payload = json.dumps(
            {
                "id": f"mock2_{serial}",
                "model": data["model"],
                "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": prompt_toks,
                    "completion_tokens": comp_toks,
                    "total_tokens": total_toks,
                },
            }
        ).encode("utf-8")
        record.update(
            serial=serial,
            upstream_ms=2.0,
            http=200,
            model_match=True,
            id_hash=vc2.digest(f"mock2_{serial}"),
            finish="stop",
            prompt=prompt_toks,
            completion=comp_toks,
            cached=0,
            reasoning=0,
            total=total_toks,
        )
        return 200, payload


def _make_args(**kw):
    defaults = {
        "aiosd_bin": AIOSD_BIN,
        "model": "step-5",
        "tasks_per_batch": 1,
        "tasks": 4,
        "workflows": 3,
        "task_concurrency": 2,
        "dag_workers": 2,
        "settle_poll_sec": 0.0,
        "settle_max_wait_sec": 0.0,
        "skip_embedded_ipc": False,
        "cgroup_root": None,
        "arm_order": "baseline_first",
    }
    defaults.update(kw)
    return type("Args", (), defaults)()


@unittest.skipUnless(AIOSD_BIN.is_file(), "release aiosd binary required")
class ViegCampaignV2UnitTests(unittest.TestCase):
    def _with_gate(self, fn):
        upstream = MockUpstreamV2()
        gate = vc2.ViegGateV2(upstream, "step-5")
        th = threading.Thread(target=gate.serve_forever, daemon=True)
        th.start()
        try:
            fn(upstream, gate)
        finally:
            gate.shutdown()
            gate.server_close()

    def test_suite1a_per_call_compression_settled_cny_and_ipc(self):
        def _run(upstream, gate):
            with TemporaryDirectory(prefix="v2-1a-ut-") as tmp:
                out = Path(tmp) / "s1a"
                # 3 tasks/batch -> 12 unique tasks (6 pre-restart + 6 post-restart, >100 calls per arm,
                # proving mid-campaign WAL restart restores tenant budget ceilings and preserves accuracy==1.0).
                args = _make_args(out=out, suite="1a", tasks_per_batch=3)
                vc2.run_suite_1a(args, upstream, gate)
                s = json.loads((out / "summary.json").read_text())
                c = s["comparison"]
                self.assertEqual(s["unique_tasks"], 12)
                self.assertEqual(s["baseline"]["accuracy"], 1.0)
                self.assertEqual(s["vieg"]["accuracy"], 1.0)
                self.assertLessEqual(c["step_calls_delta_pct"], -50.0)
                self.assertLessEqual(c["per_call_prompt_tokens_delta_pct"], -60.0)
                self.assertLessEqual(c["per_call_prompt_bytes_delta_pct"], -50.0)
                self.assertLess(s["vieg"]["settled_cny"], s["baseline"]["settled_cny"])
                self.assertEqual(c["stale_or_duplicate"], 0)
                self.assertEqual(c["accuracy_delta"], 0.0)
                self.assertGreaterEqual(s["ipc"]["sent"], 72)
                self.assertEqual(s["ipc"]["delivery_rate"], 1.0)
                self.assertEqual(s["ipc"]["disconnect_recovery_rate"], 1.0)
                self.assertTrue((out / "receipts.jsonl").is_file())
                self.assertTrue((out / "billing.jsonl").is_file())
                self.assertTrue((out / "trace.json").is_file())

        self._with_gate(_run)

    def test_suite1b_code_repair_and_epoch_invalidation(self):
        def _run(upstream, gate):
            with TemporaryDirectory(prefix="v2-1b-ut-") as tmp:
                out = Path(tmp) / "s1b"
                args = _make_args(out=out, suite="1b", tasks=4, arm_order="vieg_first")
                vc2.run_suite_1b(args, upstream, gate)
                s = json.loads((out / "summary.json").read_text())
                c = s["comparison"]
                self.assertEqual(s["unique_tasks"], 4)
                self.assertEqual(s["baseline"]["accuracy"], 1.0)
                self.assertEqual(s["vieg"]["accuracy"], 1.0)
                self.assertLess(c["step_calls_delta_pct"], -20.0)
                self.assertGreater(c["epoch_invalidation_rejections"], 0)
                self.assertEqual(c["stale_or_duplicate"], 0)

        self._with_gate(_run)

    def test_suite3b_real_sigkill_step_recovery(self):
        def _run(upstream, gate):
            with TemporaryDirectory(prefix="v2-3b-ut-") as tmp:
                out = Path(tmp) / "s3b"
                args = _make_args(out=out, suite="3b", workflows=3)
                vc2.run_suite_3b(args, upstream, gate)
                s = json.loads((out / "summary.json").read_text())
                pc = s["post_crash_step"]
                self.assertEqual(s["recovery_rate"], 1.0)
                self.assertEqual(s["committed_node_reuse_rate"], 1.0)
                self.assertEqual(s["duplicate_side_effects"], 0)
                self.assertEqual(pc["calls_delta_pct"], -75.0)
                self.assertLess(pc["tokens_delta_pct"], -60.0)

        self._with_gate(_run)


if __name__ == "__main__":
    unittest.main()
