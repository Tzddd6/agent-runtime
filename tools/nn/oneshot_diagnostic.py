"""A single diagnostic block. No formal labels, acceptance claims or retries."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks_v2/nn"))
from order_stats import load_run, read, summarize
from order_judge import check


def budget_failures(run):
    """Count pre-call rejections as failed orders, never as 429 or a successful delivery."""
    budget = run["meta"]["after"]["model_budget"]
    used = budget["model_calls_used"]
    verified = sum(row["verified"] for row in run["rows"])
    check(used == len(run["provider"]) == verified + 1, "unexpected call or replay")
    check(used == budget["global_model_calls"]["used"], "global and agent calls disagree")
    failed = [row for row in run["rows"] if not row["verified"] and row.get("http") != 429]
    for row in failed:
        check(row.get("http") == 202 and row.get("status") == "failed"
              and row.get("error") == "模型预算拒绝，未发起请求" and row.get("model_calls") == 0
              and row.get("artifact") is None and "downloaded_ns" not in row
              and (row.get("wal_recovery") or {}).get("zip_publish_count") == 0,
              f"unexplained failure at {row['index']}")
        check(used == budget["max_model_calls"] and used < budget["global_model_calls"]["limit"]
              and budget["tokens_used"] < budget["max_tokens"], "unconfirmed call cap")
    return len(failed)


def audit(path, mode):
    run = load_run(path)
    config = run["config"]
    expected = {} if mode == "cold" else {"AIOS_NN_ONESHOT": mode}
    check(config["daemon_env"] == expected and not config["disable"], "unexpected environment")
    result = summarize([run])
    check(result["publication_audit"]["passed"] is True, "missing or inconsistent publication evidence")
    check(not result["oom_kills"] and not result["leftover_groups"], "resource or cleanup failure")
    rejected = budget_failures(run)
    check(result["verified"] and result["verified"] + result["http_429"] + rejected == result["attempts"],
          "unverified or missing orders")
    hits = Counter()
    for row in [read(path / "warmup.json"), *run["rows"]]:
        if not row["verified"]:
            continue
        perf, archive = row["performance"], row["artifact"]
        worker = perf["verify_worker"]["spawn_method"]
        judge = perf["verify_evaluator"]["launch_mode"]
        zipper = archive["zip_worker_spawn"]
        for role, method in (("judge", worker), ("zip", zipper)):
            hot = mode in (role, "both")
            check(method in (("ZygoteOneShot",) if hot else ("CloneInto", "ProcsWrite")),
                  f"{path} {row['index']} {role} unexpected method {method}")
            if row["index"] >= 0:
                hits[f"{role}.{method}"] += 1
        check(judge == ("zygote_oneshot" if mode in ("judge", "both") else "cold_exec"),
              "judge execution mode drift")
        check(archive["zip_worker_reclaimed"] and archive["zip_worker_receipt"]["reclaimed"]
              and archive["zip_unpacked_test_passed"], "incomplete verification")
        sandbox = archive["zip_sandbox"]
        check(sandbox["no_new_privs_applied"] and sandbox["rlimits_applied"] and
              {"mount", "network", "pivot_root_ro", "pid_children", "ipc", "user"}
              <= set(sandbox["namespaces_applied"]), "incomplete namespace evidence")
        if mode in ("zip", "both"):
            check(archive.get("zip_executor") == {"pid": 1, "ppid": 0} and
                  archive.get("zip_memory_scope") == "post_fork", "ZIP identity mismatch")
    return run, dict(hits)


def arm_summary(runs):
    result = summarize(runs)
    result["budget_rejected"] = sum(budget_failures(run) for run in runs)
    result["budget_rejected_per_120"] = 120 * result["budget_rejected"] / result["attempts"]
    result["total_not_verified"] = result["attempts"] - result["verified"]
    result["drf_receipts"] = [run["meta"]["after"]["model_budget"] for run in runs]
    # "before" is sampled after starting the daemon and its warmup. Keep the
    # existing steady-state definition and report the full arm separately.
    for phase in ("before", "post_stop"):
        result[f"{phase}_cpu_ms"] = sum(
            run["meta"][phase]["cpu_stat"]["usage_usec"] for run in runs
        ) / 1000
    result["full_cpu_ms_per_verified"] = result["post_stop_cpu_ms"] / result["verified"]
    result["post_drain_tree_pss_bytes"] = [
        run["meta"]["tree_pss_after_drain"]["pss_bytes"] for run in runs
    ]
    return result


def run_block(binary, out, smoke):
    out.mkdir(parents=True, exist_ok=False)
    identity = None
    widths = (16,) if smoke else (16, 32)
    modes = ("cold", "zip", "judge", "both") if smoke else ("cold", "both", "both", "cold")
    summary = {"kind": "diagnostic", "scored": False, "smoke": smoke, "arms": {}}
    for width in widths:
        by_mode = {}
        for i, mode in enumerate(modes):
            path = out / str(width) / f"{i}-{mode}"
            cmd = [sys.executable, "-B", str(ROOT / "benchmarks_v2/nn/order_ab.py"),
                   "smoke" if smoke else "single", "--binary", str(binary), "--source", str(ROOT),
                   "--width", str(width), "--out", str(path), "--audit-budget"]
            if mode != "cold":
                cmd.extend(["--daemon-env", "AIOS_NN_ONESHOT=" + mode])
            print(path, flush=True)
            subprocess.run(cmd, check=True)
            run, hits = audit(path, mode)
            cfg = run["config"]
            check(cfg["width"] == width and cfg["size"] == (2 if smoke else 120), "wrong arm")
            same = [cfg[k] for k in ("source", "sha256", "harness_sha256", "python")]
            if identity is None:
                identity = same
            check(identity == same, "binaries, interpreter or driver changed")
            by_mode.setdefault(mode, []).append(run)
            proof = dict(hits=hits, mode=mode, **arm_summary([run]))
            (path / "audit.json").write_text(json.dumps(proof, indent=2) + "\n")
            print(width, mode, hits, "budget_failed", proof["budget_rejected"], "publication", proof["publication_audit"]["passed"], flush=True)
        summary["arms"][width] = {mode: arm_summary(runs) for mode, runs in by_mode.items()}
    (out / "diagnostic.json").write_text(json.dumps(summary, allow_nan=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("mode", choices=("smoke", "abba"))
    options = parser.parse_args()
    run_block(options.binary.resolve(strict=True), options.out, options.mode == "smoke")
