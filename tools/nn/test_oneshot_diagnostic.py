"""Order diagnostic must distinguish a real isolated launch from a fallback."""
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import oneshot_diagnostic as diag


def example(index):
    return {
        "index": index, "verified": True, "http": 202, "model_calls": 1,
        "request": dict(diag.REQUEST, request_id="warmup" if index < 0 else f"ord{index:04d}"),
        "wal_recovery": {"zip_publish_count": 1, "zip_publication": "created"},
        "agent_telemetry": [{"state": "reclaimed", "enforcement": "cgroup_v2"}],
        "performance": {"verify_worker": {"spawn_method": "ZygoteOneShot"},
                        "verify_evaluator": {"launch_mode": "zygote_oneshot"}},
        "artifact": {
            "zip_worker_spawn": "ZygoteOneShot", "zip_worker_reclaimed": True,
            "zip_worker_receipt": {"reclaimed": True, "enforcement": "cgroup_v2",
                                   "operation": "project.zip_verify"},
            "zip_unpacked_test_passed": True,
            "zip_executor": {"pid": 1, "ppid": 0}, "zip_memory_scope": "post_fork",
            "zip_sandbox": {"no_new_privs_applied": True, "rlimits_applied": True,
                            "namespaces_applied": ["user", "mount", "network", "ipc",
                                                   "pid_children", "pivot_root_ro"]},
        }
    }


def receipt(used, cap=100):
    return dict(agent="order_service_patcher_agent", model_calls_used=used, max_model_calls=cap,
                tokens_used=210 * used, input_tokens_used=120 * used, output_tokens_used=90 * used,
                max_tokens=200_000, global_model_calls={"used": used, "limit": 1000},
                global_output_tokens={"used": 210 * used, "limit": 1_000_000})


class DiagnosticTests(unittest.TestCase):
    def test_only_proven_budget_rejections_are_classified(self):
        budget = receipt(100)
        reject = dict(verified=False, index=99, http=202, status="failed", error="模型预算拒绝，未发起请求",
                      model_calls=0, wal_recovery={"zip_publish_count": 0})
        run = dict(meta={"after": {"model_budget": budget}}, provider=[{}]*100,
                   rows=[example(i) for i in range(99)] + [reject])
        self.assertEqual(diag.budget_failures(run), 1)
        for field, bad in (("model_calls", 1), ("artifact", {}), ("error", "failure")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                diag.budget_failures(dict(run, rows=run["rows"][:-1]+[{**reject, field: bad}]))
        budget["max_model_calls"] = 101
        with self.assertRaises(ValueError):
            diag.budget_failures(run)

    def test_capacity_checks_principal_and_both_settlements_including_warmup(self):
        run = dict(meta={"after": {"model_budget": receipt(121, 121)}}, provider=[{}] * 121,
                   rows=[example(i) for i in range(120)])
        self.assertEqual(diag.budget_failures(run, True), 0)
        with self.assertRaises(ValueError):
            diag.budget_failures(run)
        for key, bad in (("agent", "another_patcher_agent"), ("max_model_calls", 122),
                         ("model_calls_used", 120), ("max_tokens", 300_000),
                         ("input_tokens_used", 0), ("output_tokens_used", 0), ("tokens_used", 210),
                         ("global_model_calls", {"limit": 2000, "used": 121}),
                         ("global_model_calls", {"limit": 1000, "used": 120}),
                         ("global_output_tokens", {"limit": 1_000_000, "used": 210})):
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                wrong = {**receipt(121, 121), key: bad}
                diag.budget_failures(dict(run, meta={"after": {"model_budget": wrong}}), True)
        with self.assertRaises(ValueError):
            diag.budget_failures(dict(run, provider=run["provider"][1:]), True)
        run["rows"][0]["model_calls"] = 0
        with self.assertRaises(ValueError):
            diag.budget_failures(run, True)

    def audit(self, row, capacity=False, env_cap=None, warmup=None, mode="both", stats=None, **overrides):
        env = {"AIOS_NN_ONESHOT": "both"}
        if env_cap is not None:
            env["AIOS_NN_ORDER_MAX_CALLS"] = env_cap
        run = dict(config={"daemon_env": env, "disable": ""},
                   meta={"after": {"model_budget": receipt(2, 121 if capacity else 100)}},
                   provider=[{}, {}], rows=[row, {"index": 1, "verified": False, "http": 429}])
        if mode.startswith("cow-"):
            env["AIOS_NN_TEMPLATE_COW"] = mode[4:]
        if mode == "summary" or mode.startswith("cow-"):
            env["AIOS_NN_STATUS_SUMMARY"] = "1"
        if stats is not None:
            run["meta"]["after"]["console_summary"] = stats
        result = dict(publication_audit={"passed": True}, oom_kills=0, leftover_groups=0,
                      verified=1, http_429=1, attempts=2)
        result.update(overrides)
        with (patch.object(diag, "read", return_value=warmup or example(-1)),
              patch.object(diag, "load_run", return_value=run),
              patch.object(diag, "summarize", return_value=result)):
            return diag.audit(Path("test"), mode, capacity)[1]

    def test_template_receipts_include_warmup_and_both_roles(self):
        stats = dict(hits=2, misses=1, hit_bytes=300, entries=30)
        for mode in diag.COW_MODES:
            row, warm = example(0), example(-1)
            for x in (row, warm):
                x["performance"]["verify_evaluator"]["template_cow"] = mode
                x["artifact"]["zip_template_cow"] = mode
                if mode in ("prepare", "both"):
                    x["performance"]["verify_evaluator"]["suites"] = {"prepared_runner": True}
            options = dict(capacity=True, env_cap="121", mode="cow-"+mode, stats=stats, warmup=warm)
            self.assertEqual(self.audit(row, **options)["zip.ZygoteOneShot"], 1)
            with self.assertRaises(ValueError):
                self.audit(row, **dict(options, mode="summary"))
            with self.assertRaises(ValueError):
                self.audit(row, **dict(options, warmup=example(-1)))
            del row["artifact"]["zip_template_cow"]
            with self.assertRaises(ValueError):
                self.audit(row, **options)

    def test_summary_requires_hits_and_a_bounded_cache_only_on_candidate(self):
        stats = dict(hits=2, misses=1, hit_bytes=300, entries=30)
        hits = self.audit(example(0), True, "121", mode="summary", stats=stats)
        self.assertEqual(hits, self.audit(example(0), True, "121"))
        for bad in (None, dict(stats, hits=0), dict(stats, entries=31), dict(stats, hit_bytes=0)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.audit(example(0), True, "121", mode="summary", stats=bad)
        with self.assertRaises(ValueError):
            self.audit(example(0), True, "121", stats=stats)

    def test_capacity_is_explicit_even_below_the_normal_cap(self):
        self.assertEqual(self.audit(example(0), True, "121"), self.audit(example(0)))
        for capacity, limit in ((True, None), (False, "121"), (True, "122")):
            with self.subTest(capacity=capacity, limit=limit), self.assertRaises(ValueError):
                self.audit(example(0), capacity, limit)
        with self.assertRaises(ValueError):
            self.audit(example(0), True, "121", warmup=dict(example(-1), model_calls=0))

    def test_warmup_and_429_are_not_hits(self):
        self.assertEqual(self.audit(example(0)), {"judge.ZygoteOneShot": 1, "zip.ZygoteOneShot": 1})

    def test_incomplete_receipts_are_rejected(self):
        for change in (dict(agent_telemetry=[]),
                       dict(wal_recovery={"zip_publish_count": 0, "zip_publication": "created"})):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.audit(dict(example(0), **change))
        for key, value in (("zip_worker_spawn", "CloneInto"), ("zip_executor", {"pid": 20}),
                           ("zip_worker_reclaimed", False), ("zip_unpacked_test_passed", False)):
            row = example(0)
            row["artifact"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.audit(row)
        row = example(0)
        row["performance"]["verify_evaluator"]["launch_mode"] = "cold_exec"
        with self.assertRaises(ValueError):
            self.audit(row)
        for options in (dict(publication_audit={"passed": None}), dict(leftover_groups=1),
                        dict(oom_kills=1), dict(attempts=3)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.audit(example(0), **options)

    def test_diagnostic_sequence_and_incomplete_run(self):
        def fake_run(cmd, check):
            path = Path(cmd[cmd.index("--out") + 1])
            path.mkdir(parents=True)
            mode = path.name.split("-", 1)[1]
            self.assertTrue(check)
            self.assertIn("--audit-budget", cmd)
            self.assertEqual("--daemon-env" in cmd, mode != "cold")
            self.assertEqual("--status-summary" in cmd, mode == "summary" or mode.startswith("cow-"))
            if mode.startswith("cow-"):
                self.assertEqual(cmd[cmd.index("--template-cow") + 1], mode[4:])
            else:
                self.assertNotIn("--template-cow", cmd)
            if mode != "cold":
                self.assertIn("AIOS_NN_ONESHOT=" + ("both" if mode == "summary" or mode.startswith("cow-") else mode), cmd)
            calls.append((int(path.parent.name), mode, "--capacity" in cmd))

        def fake_audit(path, mode, capacity):
            cfg = dict(width=int(path.parent.name), size=2 if smoke else 120, cgroup=str(path),
                       source="src", sha256={}, harness_sha256={}, python="test", limits={})
            return {"config": cfg}, {}

        proof = {"budget_rejected": 0, "publication_audit": {"passed": True}}
        with (tempfile.TemporaryDirectory() as tmp, patch("builtins.print"),
              patch.object(diag.subprocess, "run", side_effect=fake_run),
              patch.object(diag, "audit", side_effect=fake_audit) as audit,
              patch.object(diag, "arm_summary", return_value=proof)):
            for smoke, capacity in ((True, False), (True, True), (False, False), (False, True)):
                out = Path(tmp) / f"{smoke}-{capacity}"
                calls = []
                diag.run_block("binary", out, smoke, capacity)
                modes = ("cold", "both", "both", "cold")
                if smoke:
                    modes = ("cold", "both") if capacity else ("cold", "zip", "judge", "both")
                widths = (16,) if smoke else (16, 32)
                self.assertEqual(calls, [(w, m, capacity) for w in widths for m in modes])
                summary = diag.read(out / "diagnostic.json")
                self.assertFalse(summary["scored"])
                self.assertEqual(summary["max_model_calls"], 121 if capacity else 100)
            for smoke in (True, False):
                calls = []
                out = Path(tmp) / f"summary-{smoke}"
                diag.run_block("binary", out, smoke, status_summary=True)
                modes = ("both", "summary") if smoke else ("both", "summary", "summary", "both")
                widths = (16,) if smoke else (16, 32)
                self.assertEqual(calls, [(w, m, True) for w in widths for m in modes])
                self.assertTrue(diag.read(out / "diagnostic.json")["capacity"])
            for smoke in (True, False):
                calls = []
                out = Path(tmp) / f"cow-{smoke}"
                diag.run_block("binary", out, smoke, template_cow="both")
                modes = ("summary", "cow-both") if smoke else ("summary", "cow-both", "cow-both", "summary")
                widths = (16,) if smoke else (16, 32)
                self.assertEqual(calls, [(w, m, True) for w in widths for m in modes])
            out = Path(tmp) / "interrupt"
            audit.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                diag.run_block("binary", out, False, True)
            progress = diag.read(out / "progress.json")
            self.assertEqual((progress["state"], progress["arm"]), ("incomplete", "16/0-cold"))
            self.assertTrue((out / "16/0-cold").is_dir())
            self.assertFalse((out / "diagnostic.json").exists())
