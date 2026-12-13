"""A single diagnostic block. No formal labels, acceptance claims or retries."""

import argparse
from collections import Counter
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks_v2/nn"))
from order_stats import load_run, read, summarize
from order_ab import CAPACITY_CALLS, CAPACITY_ENV, COW_ENV, COW_MODES, REQUEST, SIZE, SUMMARY_ENV, write
from order_judge import check


def budget_failures(run, capacity=False):
    """Count pre-call rejections as failed orders, never as 429 or a successful delivery."""
    budget = run["meta"]["after"]["model_budget"]
    used = budget["model_calls_used"]
    verified = sum(row["verified"] for row in run["rows"])
    cap = CAPACITY_CALLS if capacity else 100
    check(budget["agent"] == "order_service_patcher_agent" and budget["max_model_calls"] == cap,
          "wrong budget principal or call limit")
    check(used == len(run["provider"]) == verified + 1 <= cap, "unexpected call or replay")
    check(budget["global_model_calls"] == {"used": used, "limit": 1000},
          "global calls or limit changed")
    check(budget["max_tokens"] == 200_000 and budget["tokens_used"] == 210 * used
          and budget["input_tokens_used"] == 120 * used and budget["output_tokens_used"] == 90 * used,
          "agent token settlement or limit changed")
    # The DRF field retains its historical name. At drain, settle() charges
    # confirmed input plus output to both the global and agent token counters.
    global_tokens = budget["global_output_tokens"]
    check(global_tokens["used"] == 210 * used and global_tokens["limit"] == 1_000_000,
          "global token settlement or limit changed")
    for row in run["rows"]:
        if row["verified"]:
            check(row.get("http") == 202 and row.get("model_calls") == 1,
                  f"unexpected per-order calls at {row['index']}")
        elif row.get("http") == 429:
            check(not row.get("job_id") and not row.get("model_calls")
                  and row.get("artifact") is None and "downloaded_ns" not in row,
                  f"admission rejection has side effects at {row['index']}")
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


def audit(path, mode, capacity=False):
    run = load_run(path)
    config = run["config"]
    after = run["meta"]["after"]
    cow = mode.removeprefix("cow-") if mode.startswith("cow-") else None
    check(cow is None or cow in COW_MODES, "unknown template optimization")
    use_summary = mode == "summary" or cow is not None
    if use_summary:
        check(capacity, "summary requires the capacity protocol")
        stats = after.get("console_summary")
        check(isinstance(stats, dict) and all(type(stats.get(k)) is int and stats[k] >= 0
              for k in ("hits", "misses", "hit_bytes", "entries"))
              and stats["hits"] > 0 and stats["hit_bytes"] > 0 and stats["entries"] <= 30,
              "missing, unused or oversized console summary")
        mode = "both"  # Same worker, judge and ZIP checks as the control.
    else:
        check("console_summary" not in after, "unexpected console summary on control")
    expected = {} if mode == "cold" else {"AIOS_NN_ONESHOT": mode}
    if use_summary:
        expected[SUMMARY_ENV] = "1"
    if cow:
        expected[COW_ENV] = cow
    if capacity:
        check(mode in ("cold", "both"), "unexpected capacity arm")
        expected[CAPACITY_ENV] = str(CAPACITY_CALLS)
    check(config["daemon_env"] == expected and not config["disable"], "unexpected environment")
    result = summarize([run])
    check(result["publication_audit"]["passed"] is True, "missing or inconsistent publication evidence")
    check(not result["oom_kills"] and not result["leftover_groups"], "resource or cleanup failure")
    rejected = budget_failures(run, capacity)
    check(result["verified"] and result["verified"] + result["http_429"] + rejected == result["attempts"],
          "unverified or missing orders")
    hits = Counter()
    warmup = read(path / "warmup.json")
    check(warmup["verified"] and warmup["http"] == 202 and warmup["model_calls"] == 1
          and warmup["request"] == dict(REQUEST, request_id="warmup"), "invalid setup order")
    for row in [warmup, *run["rows"]]:
        if not row["verified"]:
            continue
        perf, archive = row["performance"], row["artifact"]
        check(perf["verify_evaluator"].get("template_cow") == cow
              and archive.get("zip_template_cow") == cow, "template optimization receipt mismatch")
        prepared = perf["verify_evaluator"].get("suites", {}).get("prepared_runner", False)
        check(prepared is (cow in ("prepare", "both")), "missing or unexpected precompiled runner")
        wal = row["wal_recovery"]
        check(wal["zip_publish_count"] == 1 and wal["zip_publication"] == "created",
              "missing fresh publication")
        agents = row["agent_telemetry"]
        check(agents and all(a["state"] == "reclaimed" and a["enforcement"] == "cgroup_v2"
                             for a in agents), "incomplete worker cleanup")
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
        receipt = archive["zip_worker_receipt"]
        check(archive["zip_worker_reclaimed"] and receipt["reclaimed"]
              and receipt["enforcement"] == "cgroup_v2" and receipt["operation"] == "project.zip_verify"
              and archive["zip_unpacked_test_passed"], "incomplete verification")
        sandbox = archive["zip_sandbox"]
        check(sandbox["no_new_privs_applied"] and sandbox["rlimits_applied"] and
              {"mount", "network", "pivot_root_ro", "pid_children", "ipc", "user"}
              <= set(sandbox["namespaces_applied"]), "incomplete namespace evidence")
        if mode in ("zip", "both"):
            check(archive.get("zip_executor") == {"pid": 1, "ppid": 0} and
                  archive.get("zip_memory_scope") == "post_fork", "ZIP identity mismatch")
    return run, dict(hits)


def arm_summary(runs, capacity=False):
    result = summarize(runs)
    result["budget_rejected"] = sum(budget_failures(run, capacity) for run in runs)
    result["budget_rejected_per_120"] = 120 * result["budget_rejected"] / result["attempts"]
    result["total_not_verified"] = result["attempts"] - result["verified"]
    result["drf_receipts"] = [run["meta"]["after"]["model_budget"] for run in runs]
    if "console_summary" in runs[0]["meta"]["after"]:
        result["console_summary_receipts"] = [run["meta"]["after"]["console_summary"] for run in runs]
    if capacity and all(run["config"]["size"] == SIZE for run in runs):
        result["on_time_by_run"] = [run["meta"]["on_time"] for run in runs]
        result["mean_at_least_110"] = result["on_time_per_120"] >= 110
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


def run_block(binary, out, smoke, capacity=False, status_summary=False, template_cow=None):
    if template_cow is not None:
        check(template_cow in COW_MODES, "invalid template optimization")
        status_summary = True
    if status_summary:
        capacity = True
    out.mkdir(parents=True, exist_ok=False)
    identity = None
    groups = set()
    widths = (16,) if smoke else (16, 32)
    modes = ("cold", "both", "both", "cold")
    if smoke:
        modes = ("cold", "both") if capacity else ("cold", "zip", "judge", "both")
    if status_summary:
        modes = ("both", "summary") if smoke else ("both", "summary", "summary", "both")
    if template_cow:
        candidate = "cow-" + template_cow
        modes = ("summary", candidate) if smoke else ("summary", candidate, candidate, "summary")
    summary = {"kind": "diagnostic", "scored": False, "smoke": smoke, "capacity": capacity,
               "max_model_calls": CAPACITY_CALLS if capacity else 100, "arms": {}}
    progress = {"scored": False, "capacity": capacity, "smoke": smoke, "completed": []}
    if status_summary:
        summary["status_summary"] = progress["status_summary"] = True
    if template_cow:
        summary["template_cow"] = progress["template_cow"] = template_cow
    for width in widths:
        by_mode = {}
        for i, mode in enumerate(modes):
            path = out / str(width) / f"{i}-{mode}"
            cmd = [sys.executable, "-B", str(ROOT / "benchmarks_v2/nn/order_ab.py"),
                   "smoke" if smoke else "single", "--binary", str(binary), "--source", str(ROOT),
                   "--width", str(width), "--out", str(path), "--audit-budget"]
            if mode == "summary" or mode.startswith("cow-"):
                cmd.extend(["--daemon-env", "AIOS_NN_ONESHOT=both", "--status-summary"])
                if mode.startswith("cow-"):
                    cmd.extend(["--template-cow", template_cow])
            elif mode != "cold":
                cmd.extend(["--daemon-env", "AIOS_NN_ONESHOT=" + mode])
            if capacity:
                cmd.append("--capacity")
            print(path, flush=True)
            relative = str(path.relative_to(out))
            write(out / "progress.json", dict(progress, state="running", arm=relative))
            try:
                subprocess.run(cmd, check=True)
                run, hits = audit(path, mode, capacity)
                cfg = run["config"]
                check(cfg["width"] == width and cfg["size"] == (2 if smoke else SIZE), "wrong arm")
                check(cfg["cgroup"] not in groups, "reused cgroup")
                groups.add(cfg["cgroup"])
                same = [cfg[k] for k in ("source", "sha256", "harness_sha256", "python", "limits")]
                if identity is None:
                    identity = same
                check(identity == same, "binaries, interpreter, driver or limits changed")
                by_mode.setdefault(mode, []).append(run)
                proof = dict(hits=hits, mode=mode, scored=False, capacity=capacity,
                             **arm_summary([run], capacity))
                write(path / "audit.json", proof)
            except BaseException as exc:
                write(out / "progress.json", dict(progress, state="incomplete", arm=relative,
                      error=f"{type(exc).__name__}: {exc}"))
                raise
            progress["completed"].append(relative)
            print(width, mode, hits, "budget_failed", proof["budget_rejected"], "publication", proof["publication_audit"]["passed"], flush=True)
        summary["arms"][width] = {mode: arm_summary(runs, capacity) for mode, runs in by_mode.items()}
    write(out / "diagnostic.json", summary)
    write(out / "progress.json", dict(progress, state="complete"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    variants = {f"cow-{mode}{suffix}": mode for mode in COW_MODES for suffix in ("", "-smoke")}
    parser.add_argument("mode", choices=("smoke", "abba", "capacity-smoke", "capacity",
                                         "summary-smoke", "summary", *variants))
    options = parser.parse_args()
    run_block(options.binary.resolve(strict=True), options.out,
              smoke=options.mode.endswith("smoke"),
              capacity=options.mode in ("capacity", "capacity-smoke"),
              status_summary=options.mode in ("summary", "summary-smoke"),
              template_cow=variants.get(options.mode))
