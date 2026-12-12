#!/usr/bin/env python3
"""Development-diagnostic ABBA driver for the serial and parallel N3 clients.

This tool never applies an acceptance gate and never writes accepted evidence.
The two clients have different measurement models; their results are deliberately
kept separate and no client-caused improvement is called a system speedup.
"""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import signal
import statistics
import subprocess
import sys
import time


KIND = "development-diagnostic"
COMPARISON_WARNING = (
    "客户端测量模型不同：旧客户端是单进程 asyncio 并发，新客户端是多进程 epoll。"
    "新旧结果必须分别报告；任何客户端导致的降幅都不是被测系统加速。本工具不判定验收门槛。"
)
ASYMMETRY_WARNING = (
    "旧客户端还会执行额外的 1000-read 与 workflow 检查；本工具只取其首个 160-read batch，"
    "与新客户端的 160-read batch 对照。额外检查不属于旧客户端首批有效性条件。"
)
CLIENTS = ("old", "new")
CLIENT_REPORT_NAMES = {"old": "n3_web_stress.json", "new": "n3_parallel_stress.json"}
EVIDENCE_REPORT_NAMES = {"old": "old-client-report.json", "new": "n3_parallel_stress.json"}
NEW_PREPARATION_SCANS = 4
DEFAULT_BLOCKS = 6  # 24 measured rounds total; 12 per client.
DEFAULT_ROUND_TIMEOUT_S = 120.0
MAX_WORKERS = 64
MAX_BLOCKS = 50
MAX_WARMUP_BLOCKS = 10
MAX_COOLDOWN_S = 60.0
MAX_ROUND_TIMEOUT_S = 600.0
BLOCK_ORDERS = {0: ("old", "new", "new", "old"),
                1: ("new", "old", "old", "new")}
BOOTSTRAP_SAMPLES = 5000
BOOTSTRAP_SEED = 20261213
L1_LIMIT_MS = 5.0
MIN_VALID_FOR_DECISION = 10


def diagnostic_labels():
    return {"schema": "aios.nn.n3_side_by_side.v1", "kind": KIND,
            "gate_applied": False, "scored": False, "not_a_gate_verdict": True}


def sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n",
                         encoding="utf-8")
    temporary.replace(path)


def load_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def package_client_report(out, client, report):
    """Keep old raw bytes, but never leave an unlabelled acceptance-named report."""
    out = Path(out)
    native_path = out / "client" / CLIENT_REPORT_NAMES[client]
    evidence_path = out / EVIDENCE_REPORT_NAMES[client]
    if client == "old":
        raw = native_path.read_bytes()
        wrapper = {
            **diagnostic_labels(),
            "evidence_role": "old-client-raw-report",
            "source_filename": native_path.name,
            "source_sha256": hashlib.sha256(raw).hexdigest(),
            "source_bytes": len(raw),
            "raw_base64": base64.b64encode(raw).decode("ascii"),
            "contains_legacy_gate_fields": isinstance(report, dict) and (
                "gates" in report or "passed" in report),
            "legacy_gate_fields_ignored": True,
            "warning": "Old client raw evidence only; its gates/passed fields are not applied or scored here.",
        }
        write_json(evidence_path, wrapper)
        native_path.unlink()
    else:
        native_path.replace(evidence_path)
    return evidence_path


def read_evidence_report(path, client):
    """Return (parsed report, raw bytes, raw sha256) from a labelled evidence file."""
    path = Path(path)
    raw = path.read_bytes()
    if client == "old":
        wrapper = json.loads(raw)
        if (not isinstance(wrapper, dict) or wrapper.get("kind") != KIND
                or wrapper.get("gate_applied") is not False or wrapper.get("scored") is not False
                or wrapper.get("evidence_role") != "old-client-raw-report"
                or wrapper.get("source_filename") != CLIENT_REPORT_NAMES["old"]):
            raise ValueError("old client evidence wrapper is not diagnostic")
        source_raw = base64.b64decode(wrapper["raw_base64"], validate=True)
        source_hash = hashlib.sha256(source_raw).hexdigest()
        if source_hash != wrapper.get("source_sha256") or len(source_raw) != wrapper.get("source_bytes"):
            raise ValueError("old client raw evidence hash mismatch")
        return json.loads(source_raw), source_raw, source_hash
    report = json.loads(raw)
    if (not isinstance(report, dict) or report.get("kind") != KIND
            or report.get("gate_applied") is not False or report.get("scored") is not False):
        raise ValueError("new client evidence is not diagnostic")
    return report, raw, hashlib.sha256(raw).hexdigest()


def abba_sequence(blocks, warmup_blocks):
    """Return the exact warmup/measured round schedule, starting at index zero."""
    if blocks < 1 or warmup_blocks < 0:
        raise ValueError("blocks must be positive and warmup_blocks nonnegative")
    sequence = []
    for phase, count in (("warmup", warmup_blocks), ("measured", blocks)):
        for block in range(count):
            order = BLOCK_ORDERS[block % 2]
            for position, client in enumerate(order):
                sequence.append({"round_index": len(sequence), "phase": phase,
                                 "block": block, "position": position, "client": client})
    return sequence


def round_directory(out, item):
    name = (f"round-{item['round_index']:03d}-{item['phase']}-"
            f"block-{item['block']:02d}-{item['position']}-{item['client']}")
    return Path(out) / name


def round_command(protocol, client, out):
    source = protocol["source"]["path"]
    client_out = Path(out) / "client"
    common = ["--target", "aiosd", "--aiosd", protocol["aiosd"]["path"],
              "--cgroup-root", protocol["cgroup_root"], "--out", str(client_out)]
    if client == "old":
        # The accepted client imports phase5_target from its own directory;
        # isolated mode would remove that path and change the measurement.
        return [protocol["coordinator_python"], "-B",
                str(Path(source) / "tools" / "n3_web_stress.py"), *common,
                "--read-route", protocol["route"]]
    if client == "new":
        return [protocol["coordinator_python"], "-I", "-B",
                str(Path(source) / "benchmarks_v2" / "nn" / "n3_parallel.py"),
                "run", *common, "--source", source, "--count", str(protocol["count"]),
                "--workers", str(protocol["workers"]), "--route", protocol["route"]]
    raise ValueError(f"unknown client: {client}")


def _number(value):
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def extract_first_batch(report, client):
    batches = report.get("read_batches")
    if not isinstance(batches, list) or not batches or not isinstance(batches[0], dict):
        return None
    batch = batches[0]
    latency = batch.get("latency_http_200_ms")
    latency = latency if isinstance(latency, dict) else {}
    proof = batch.get("concurrency_proof")
    proof = proof if isinstance(proof, dict) else {}
    scanned = report.get("synthetic_marker_scanned_objects")
    leaks = report.get("synthetic_marker_leaks")
    scanned = scanned if isinstance(scanned, dict) else {}
    leaks = leaks if isinstance(leaks, dict) else {}
    cpu = batch.get("client_cpu_ms")
    cpu = cpu if isinstance(cpu, dict) else {}
    clock = report.get("clock_selftest")
    clock = clock if isinstance(clock, dict) else {}
    worker_pids = batch.get("worker_pids")
    worker_pids = worker_pids if isinstance(worker_pids, list) else []
    client_cpu = None
    if client == "new" and all(_number(cpu.get(key)) is not None for key in ("workers", "parent")):
        client_cpu = cpu["workers"] + cpu["parent"]
    sample_count = batch.get("sample_count")
    http_200 = batch.get("http_200")
    return {
        "sample_count": sample_count,
        "http_200": http_200,
        "timeout_count": batch.get("timeout_count"),
        "error_count": batch.get("error_count"),
        # Derived for both schemas; the real old batch has no all_requests_http_200 field.
        "all_200_observed": (isinstance(sample_count, int) and not isinstance(sample_count, bool)
                             and sample_count > 0 and sample_count == http_200),
        "all_requests_http_200": batch.get("all_requests_http_200") is True,
        "peak_http_attempts": batch.get("peak_http_attempts"),
        "connected_before_release": proof.get("connected_before_release"),
        "scanned_responses": scanned.get("responses"),
        "preparation_scanned_responses": NEW_PREPARATION_SCANS if client == "new" else None,
        "measured_scanned_responses": (scanned.get("responses") - NEW_PREPARATION_SCANS
                                       if client == "new" and _number(scanned.get("responses")) is not None
                                       else None),
        "marker_hits": leaks.get("responses"),
        "clock_selftest_pass": clock.get("pass") is True,
        "workers_reported": len(worker_pids) if client == "new" else None,
        "worker_pids": worker_pids if client == "new" else [],
        "latency_http_200_ms": {key: _number(latency.get(key)) for key in ("p50", "p95", "p99")},
        "client_cpu_ms": client_cpu,
        "total_ms": _number(batch.get("total_ms")),
    }


def valid_worker_pids(pids, workers):
    """Fail closed on malformed or unhashable PID elements."""
    return (isinstance(pids, list) and len(pids) == workers
            and all(isinstance(pid, int) and not isinstance(pid, bool) and pid > 0 for pid in pids)
            and len(set(pids)) == workers)


def valid_target_identity(record, protocol):
    identity = record.get("target_identity")
    if not isinstance(identity, dict) or identity.get("target") != "aiosd":
        return False
    pid = identity.get("pid")
    port = identity.get("port")
    return (isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
            and isinstance(port, int) and not isinstance(port, bool) and 0 < port <= 65535
            and identity.get("executable_sha256") == protocol["aiosd"]["sha256"])


def valid_new_round(record, count=160, workers=8, protocol=None):
    """A new round is valid only with all protocol and concurrency receipts."""
    batch = record.get("first_batch")
    if record.get("exit_code") != 0 or record.get("report_error") or record.get("run_error"):
        return False
    if not isinstance(batch, dict):
        return False
    required = {"sample_count": count, "http_200": count, "timeout_count": 0,
                "error_count": 0, "peak_http_attempts": count,
                "connected_before_release": count,
                "scanned_responses": count + NEW_PREPARATION_SCANS,
                "preparation_scanned_responses": NEW_PREPARATION_SCANS,
                "measured_scanned_responses": count,
                "marker_hits": 0, "workers_reported": workers}
    if any(batch.get(key) != value for key, value in required.items()):
        return False
    if batch.get("all_200_observed") is not True or batch.get("clock_selftest_pass") is not True:
        return False
    pids = batch.get("worker_pids")
    latency = batch.get("latency_http_200_ms")
    return (valid_worker_pids(pids, workers)
            and _number((latency if isinstance(latency, dict) else {}).get("p95")) is not None
            and (protocol is None or valid_target_identity(record, protocol)))


def valid_old_round(record, count=160, protocol=None):
    """Validity covers the real old first-batch fields, not its later gate checks."""
    batch = record.get("first_batch")
    if record.get("report_error") or record.get("run_error") or not isinstance(batch, dict):
        return False
    latency = batch.get("latency_http_200_ms")
    return (batch.get("sample_count") == count and batch.get("http_200") == count
            and batch.get("timeout_count") == 0 and batch.get("error_count") == 0
            and _number((latency if isinstance(latency, dict) else {}).get("p95")) is not None
            and (protocol is None or valid_target_identity(record, protocol)))


def validity_reasons(record, protocol):
    count = protocol["count"]
    workers = protocol["workers"]
    valid = (valid_new_round(record, count, workers, protocol) if record["client"] == "new"
             else valid_old_round(record, count, protocol))
    reasons = []
    batch = record.get("first_batch")
    if record.get("exit_code") != 0 and record["client"] == "new":
        reasons.append("new_client_exit_nonzero")
    if record.get("report_error"):
        reasons.append("report_error:" + record["report_error"])
    if record.get("run_error"):
        reasons.append("run_error:" + record["run_error"])
    if not isinstance(batch, dict):
        reasons.append("missing_first_batch")
        return valid, reasons
    for key, expected in (("sample_count", count), ("http_200", count),
                          ("timeout_count", 0), ("error_count", 0)):
        if batch.get(key) != expected:
            reasons.append(f"{key}={batch.get(key)!r}, expected {expected!r}")
    if batch.get("all_200_observed") is not True:
        reasons.append("not_all_http_200")
    latency = batch.get("latency_http_200_ms")
    if _number((latency if isinstance(latency, dict) else {}).get("p95")) is None:
        reasons.append("missing_l1_p95")
    if not valid_target_identity(record, protocol):
        reasons.append("target_identity_missing_mismatched_or_not_fresh_input")
    if record["client"] == "new":
        for key, expected in (("peak_http_attempts", count),
                              ("connected_before_release", count),
                              ("scanned_responses", count + NEW_PREPARATION_SCANS),
                              ("preparation_scanned_responses", NEW_PREPARATION_SCANS),
                              ("measured_scanned_responses", count), ("marker_hits", 0),
                              ("workers_reported", workers)):
            if batch.get(key) != expected:
                reasons.append(f"{key}={batch.get(key)!r}, expected {expected!r}")
        if batch.get("clock_selftest_pass") is not True:
            reasons.append("clock_selftest_not_passed")
        pids = batch.get("worker_pids")
        if not valid_worker_pids(pids, workers):
            reasons.append("worker_receipts_malformed_incomplete_or_duplicated")
    return valid, reasons


def _run_process(command, out, timeout_s):
    """Run a client in its own process group and kill the whole group on timeout."""
    with (out / "client.stdout.log").open("wb") as stdout, \
            (out / "client.stderr.log").open("wb") as stderr:
        proc = subprocess.Popen(command, cwd=out, stdout=stdout, stderr=stderr,
                                start_new_session=True)
        try:
            return proc.wait(timeout=timeout_s), False
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            return None, True
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            raise


def execute_round(command, out, client, protocol):
    """Run one client in a fresh directory; failures become evidence, not exceptions."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=False)
    record = {**diagnostic_labels(), "round_index": None, "phase": None, "block": None,
              "position": None, "client": client, "command": command,
              "output_dir": str(out), "exit_code": None, "timed_out": False,
              "report_path": None, "report_sha256": None, "report_error": None,
              "run_error": None, "raw_client_report": None, "raw_artifact_path": None,
              "evidence_role": ("old-client-raw-report" if client == "old"
                                else "new-client-diagnostic-report"),
              "stdout_path": str(out / "client.stdout.log"),
              "stderr_path": str(out / "client.stderr.log"), "first_batch": None,
              "target_identity": None, "valid": False, "invalid_reasons": []}
    try:
        record["exit_code"], record["timed_out"] = _run_process(
            command, out, protocol["round_timeout_s"])
        if record["timed_out"]:
            record["report_error"] = "round_timeout"
    except OSError as exc:
        record["report_error"] = type(exc).__name__
    native_path = out / "client" / CLIENT_REPORT_NAMES[client]
    if native_path.is_file():
        try:
            native_raw = native_path.read_bytes()
            report = json.loads(native_raw)
            if not isinstance(report, dict):
                raise ValueError("client report is not an object")
            evidence_path = package_client_report(out, client, report)
            parsed, source_raw, source_hash = read_evidence_report(evidence_path, client)
            record["report_path"] = str(evidence_path)
            record["report_sha256"] = sha256(evidence_path)
            record["raw_client_report"] = {
                "filename": CLIENT_REPORT_NAMES[client], "sha256": source_hash,
                "bytes": len(source_raw), "encoding": "base64" if client == "old" else "identity",
                "contains_legacy_gate_fields": client == "old" and (
                    "gates" in parsed or "passed" in parsed),
                "gate_applied": False, "scored": False,
            }
            record["first_batch"] = extract_first_batch(parsed, client)
            record["run_error"] = parsed.get("run_error")
            record["target_identity"] = parsed.get("target_identity")
        except (OSError, ValueError, TypeError, AttributeError, KeyError) as exc:
            record["report_error"] = type(exc).__name__
            if native_path.is_file():
                raw_path = native_path.rename(out / f"{client}-client-report.raw")
                record["raw_artifact_path"] = str(raw_path)
                record["raw_client_report"] = {
                    "filename": raw_path.name, "sha256": sha256(raw_path),
                    "bytes": raw_path.stat().st_size, "encoding": "identity",
                    "contains_legacy_gate_fields": False, "gate_applied": False, "scored": False,
                }
    elif record["report_error"] is None:
        record["report_error"] = "missing_report"
    try:
        record["valid"], record["invalid_reasons"] = validity_reasons(record, protocol)
    except Exception as exc:  # A malformed receipt must remain a failed round, not abort ABBA.
        record["valid"] = False
        record["invalid_reasons"] = ["validity_evaluation:" + type(exc).__name__]
    return record


def build_protocol(args):
    source = Path(args.source).resolve(strict=True)
    aiosd = Path(args.aiosd).resolve(strict=True)
    cgroup_root = Path(args.cgroup_root).resolve(strict=True)
    if not source.is_dir() or not aiosd.is_file() or not cgroup_root.is_dir():
        raise ValueError("source/cgroup-root must be directories and aiosd must be a file")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.label):
        raise ValueError("label must contain only letters, digits, dot, underscore, or dash")
    if args.count != 160:
        raise ValueError("N2 compares fixed 160-read batches; --count must be 160")
    if not 1 <= args.workers <= MAX_WORKERS:
        raise ValueError(f"workers must be in 1..{MAX_WORKERS}")
    if not 1 <= args.blocks <= MAX_BLOCKS:
        raise ValueError(f"blocks must be in 1..{MAX_BLOCKS}")
    if not 0 <= args.warmup_blocks <= MAX_WARMUP_BLOCKS:
        raise ValueError(f"warmup-blocks must be in 0..{MAX_WARMUP_BLOCKS}")
    if not math.isfinite(args.cooldown_s) or not 0 <= args.cooldown_s <= MAX_COOLDOWN_S:
        raise ValueError(f"cooldown-s must be finite and in 0..{MAX_COOLDOWN_S}")
    if not math.isfinite(args.round_timeout_s) or not 1 <= args.round_timeout_s <= MAX_ROUND_TIMEOUT_S:
        raise ValueError(f"round-timeout-s must be finite and in 1..{MAX_ROUND_TIMEOUT_S}")
    old = source / "tools" / "n3_web_stress.py"
    new = source / "benchmarks_v2" / "nn" / "n3_parallel.py"
    if not old.is_file() or not new.is_file():
        raise ValueError("frozen source is missing an N3 client")
    sequence = abba_sequence(args.blocks, args.warmup_blocks)
    source_manifest = source.parent / "source.sha256"
    uname = os.uname()
    protocol = {
        **diagnostic_labels(),
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "label": args.label,
        "source": {"path": str(source), "source_sha256": str(source_manifest) if source_manifest.is_file() else None,
                   "source_manifest_sha256": sha256(source_manifest) if source_manifest.is_file() else None},
        "coordinator_python": sys.executable,
        "aiosd": {"path": str(aiosd), "sha256": sha256(aiosd)},
        "cgroup_root": str(cgroup_root),
        "clients": {"old": {"path": str(old), "sha256": sha256(old),
                            "model": "serial-asyncio", "extra_checks": "1000-read and workflow"},
                    "new": {"path": str(new), "sha256": sha256(new), "model": "parallel-epoll"}},
        "workers": args.workers, "count": args.count, "route": args.route,
        "blocks": args.blocks, "warmup_blocks": args.warmup_blocks,
        "measured_rounds": args.blocks * 4, "measured_rounds_per_client": args.blocks * 2,
        "warmup_rounds": args.warmup_blocks * 4,
        "cooldown_s": args.cooldown_s, "round_timeout_s": args.round_timeout_s,
        "parameter_limits": {"workers": MAX_WORKERS, "blocks": MAX_BLOCKS,
                             "warmup_blocks": MAX_WARMUP_BLOCKS,
                             "cooldown_s": MAX_COOLDOWN_S,
                             "round_timeout_s": MAX_ROUND_TIMEOUT_S},
        "sequence": sequence,
        "block_orders": {"even": list(BLOCK_ORDERS[0]), "odd": list(BLOCK_ORDERS[1])},
        "warmup_rule": "Warmup blocks run first in the same ABBA order and are excluded from N.",
        "validity_definition": {
            "old": "First batch only: sample_count=K, http_200=K, timeout_count=0, error_count=0; no run/report error.",
            "new": ("exit_code=0; no run/report error/timeout; sample_count=K; HTTP 200=K; no errors/timeouts; "
                    f"{NEW_PREPARATION_SCANS} preparation scans + K measured scans with zero marker hits; "
                    "connected_before_release=K; peak_http_attempts=K; clock self-test pass; "
                    "all P workers reported; matching fresh aiosd identity."),
            "target_identity": "target=aiosd, positive PID/port, executable_sha256 matches protocol; PID unique across all rounds.",
            "old_raw_evidence": "Old gates/passed fields are preserved only inside a diagnostic wrapper and are never applied or scored.",
        },
        "l1_definition": "latency_http_200_ms.p95; barrier wait included; each request ends at response EOF.",
        "verdict_thresholds": {
            "l1_p95_limit_ms": L1_LIMIT_MS,
            "minimum_valid_for_nonstable_decision": MIN_VALID_FOR_DECISION,
            "stable_pass": "N=V>0 and every valid round L1 P95 <= 5 ms.",
            "pass_with_variance": "V>=10 and median valid-round L1 P95 <= 5 ms (and not stable pass).",
            "fail": "V>=10 and median valid-round L1 P95 > 5 ms (and not stable pass).",
            "insufficient_evidence": "All other cases; default 6 blocks give 12 measured rounds per client.",
            "supplementary_rule": "No automatic supplementary run; any rerun must be separately declared.",
        },
        "bootstrap": {"samples": BOOTSTRAP_SAMPLES, "seed": BOOTSTRAP_SEED,
                      "interval": "percentile 95% (2.5%, 97.5%)"},
        "host": uname.nodename, "kernel": uname.release,
        "host_detail": {"node": uname.nodename, "system": uname.sysname,
                        "release": uname.release, "version": uname.version,
                        "machine": uname.machine},
        "comparison_warning": COMPARISON_WARNING,
        "asymmetry_warning": ASYMMETRY_WARNING,
        "evidence_policy": "Raw client reports are diagnostic artifacts only; never accepted evidence or a gate verdict.",
    }
    return protocol


def verify_evidence(out):
    """Reject any protocol/round mismatch before a summary can be produced."""
    out = Path(out)
    protocol = load_json(out / "protocol.json")
    run = load_json(out / "run.json")
    for label, document in (("protocol", protocol), ("run", run)):
        if document.get("kind") != KIND:
            raise ValueError(f"{label} evidence kind is not development-diagnostic")
        if document.get("gate_applied") is not False or document.get("scored") is not False:
            raise ValueError(f"{label} diagnostic evidence must be unscored and gate-free")
    if run.get("protocol_sha256") != sha256(out / "protocol.json"):
        raise ValueError("protocol hash does not match run.json")
    sequence = abba_sequence(protocol["blocks"], protocol["warmup_blocks"])
    if protocol.get("sequence") != sequence:
        raise ValueError("protocol sequence is not the requested ABBA schedule")
    rounds = run.get("rounds")
    if not isinstance(rounds, list) or len(rounds) != len(sequence):
        raise ValueError("actual round count does not match protocol")
    seen_target_pids = set()
    for item, record in zip(sequence, rounds):
        if (record.get("kind") != KIND or record.get("gate_applied") is not False
                or record.get("scored") is not False):
            raise ValueError(f"round {item['round_index']} is not labelled diagnostic")
        for key in ("round_index", "phase", "block", "position", "client"):
            if record.get(key) != item[key]:
                raise ValueError(f"protocol/actual round mismatch at round {item['round_index']}: {key}")
        expected_dir = round_directory(out, item)
        if Path(record.get("output_dir", "")).resolve() != expected_dir.resolve():
            raise ValueError(f"round {item['round_index']} output directory mismatch")
        expected_command = round_command(protocol, item["client"], expected_dir)
        if record.get("command") != expected_command:
            raise ValueError(f"round {item['round_index']} command mismatch")
        if record.get("report_path") is not None:
            report_path = Path(record["report_path"]).resolve()
            if not report_path.is_relative_to(expected_dir.resolve()):
                raise ValueError(f"round {item['round_index']} report path escapes its directory")
            if report_path.name != EVIDENCE_REPORT_NAMES[item["client"]]:
                raise ValueError(f"round {item['round_index']} report filename mismatch")
            if not report_path.is_file() or sha256(report_path) != record.get("report_sha256"):
                raise ValueError(f"round {item['round_index']} report hash mismatch")
            report, source_raw, source_hash = read_evidence_report(report_path, item["client"])
            actual_batch = extract_first_batch(report, item["client"])
            if record.get("first_batch") != actual_batch or record.get("target_identity") != report.get("target_identity"):
                raise ValueError(f"round {item['round_index']} extracted report mismatch")
            if record.get("run_error") != report.get("run_error"):
                raise ValueError(f"round {item['round_index']} run error mismatch")
            raw_metadata = record.get("raw_client_report")
            if (not isinstance(raw_metadata, dict)
                    or raw_metadata.get("sha256") != source_hash
                    or raw_metadata.get("bytes") != len(source_raw)
                    or raw_metadata.get("gate_applied") is not False
                    or raw_metadata.get("scored") is not False):
                raise ValueError(f"round {item['round_index']} raw evidence metadata mismatch")
            actual_valid, actual_reasons = validity_reasons(record, protocol)
            if record.get("valid") is not actual_valid or record.get("invalid_reasons") != actual_reasons:
                raise ValueError(f"round {item['round_index']} validity mismatch")
        else:
            derived = ("first_batch", "report_sha256", "run_error", "target_identity")
            if (record.get("valid") is not False or not record.get("report_error")
                    or any(record.get(key) is not None for key in derived)
                    or (record.get("raw_artifact_path") is None
                        and record.get("raw_client_report") is not None)):
                raise ValueError(f"round {item['round_index']} missing report has injected derived fields")
        raw_artifact = record.get("raw_artifact_path")
        if raw_artifact is not None:
            raw_path = Path(raw_artifact).resolve()
            metadata = record.get("raw_client_report")
            if (not raw_path.is_relative_to(expected_dir.resolve()) or not raw_path.is_file()
                    or not isinstance(metadata, dict) or sha256(raw_path) != metadata.get("sha256")):
                raise ValueError(f"round {item['round_index']} raw artifact mismatch")
        identity = record.get("target_identity")
        if isinstance(identity, dict) and isinstance(identity.get("pid"), int):
            pid = identity["pid"]
            if pid in seen_target_pids:
                raise ValueError(f"round {item['round_index']} reused aiosd PID {pid}")
            seen_target_pids.add(pid)
    for identity_path, expected_hash in (
            (protocol["aiosd"]["path"], protocol["aiosd"]["sha256"]),
            (protocol["clients"]["old"]["path"], protocol["clients"]["old"]["sha256"]),
            (protocol["clients"]["new"]["path"], protocol["clients"]["new"]["sha256"])):
        if not Path(identity_path).is_file() or sha256(identity_path) != expected_hash:
            raise ValueError("frozen input changed after protocol creation")
    return protocol, run


def nearest_rank(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return None
    return ordered[math.ceil(fraction * len(ordered)) - 1]


def percentiles(values):
    return {label: nearest_rank(values, fraction)
            for label, fraction in (("p50", .50), ("p95", .95), ("p99", .99))}


def bootstrap_ci(values, samples=BOOTSTRAP_SAMPLES, seed=BOOTSTRAP_SEED):
    """Deterministic percentile bootstrap for both median and arithmetic mean."""
    values = list(values)
    if not values:
        return {"median": None, "mean": None}
    rng = random.Random(seed)
    medians = []
    means = []
    for _ in range(samples):
        resample = rng.choices(values, k=len(values))
        medians.append(statistics.median(resample))
        means.append(statistics.fmean(resample))
    return {"median": [nearest_rank(medians, .025), nearest_rank(medians, .975)],
            "mean": [nearest_rank(means, .025), nearest_rank(means, .975)]}


def summarize_client(records):
    valid = [record for record in records if record.get("valid") is True]
    p95_values = [record["first_batch"]["latency_http_200_ms"]["p95"] for record in valid]
    cpu_values = [record["first_batch"]["client_cpu_ms"] for record in valid
                  if _number(record["first_batch"].get("client_cpu_ms")) is not None]
    return {"N": len(records), "V": len(valid), "I": len(records) - len(valid),
            "per_round_l1_p95": percentiles(p95_values),
            "median_per_round_l1_p95_ms": statistics.median(p95_values) if p95_values else None,
            "all_200_rate": (sum(record.get("report_path") is not None
                                 and (record.get("first_batch") or {}).get("all_200_observed") is True
                                 for record in records) / len(records)) if records else None,
            "median_client_cpu_ms": statistics.median(cpu_values) if cpu_values else None,
            "client_cpu_available_rounds": len(cpu_values),
            "bootstrap_95_ci": bootstrap_ci(p95_values)}


def classify_new_client(summary):
    """Four-tier diagnostic conclusion; this is explicitly not an acceptance verdict."""
    valid = summary["V"]
    median = summary["median_per_round_l1_p95_ms"]
    if summary["N"] > 0 and valid == summary["N"] and median is not None and median <= L1_LIMIT_MS:
        tier = "stable-pass"
    elif valid >= MIN_VALID_FOR_DECISION and median is not None and median <= L1_LIMIT_MS:
        tier = "pass-with-variance"
    elif valid >= MIN_VALID_FOR_DECISION and median is not None and median > L1_LIMIT_MS:
        tier = "fail"
    else:
        tier = "insufficient-evidence"
    return {"tier": tier, "diagnostic_only": True, "gate_applied": False, "scored": False,
            "reason": {"N": summary["N"], "V": valid, "I": summary["I"],
                       "median_l1_p95_ms": median, "l1_limit_ms": L1_LIMIT_MS,
                       "minimum_valid_for_nonstable_decision": MIN_VALID_FOR_DECISION}}


def build_summary(protocol, run):
    measured = [record for record in run["rounds"] if record["phase"] == "measured"]
    clients = {client: [record for record in measured if record["client"] == client]
               for client in CLIENTS}
    summaries = {client: summarize_client(clients[client]) for client in CLIENTS}
    return {**diagnostic_labels(), "label": protocol["label"], "source": protocol["source"],
            "aiosd": protocol["aiosd"], "protocol_sha256": run["protocol_sha256"],
            "comparison_warning": COMPARISON_WARNING, "asymmetry_warning": ASYMMETRY_WARNING,
            "client_models": {client: protocol["clients"][client]["model"] for client in CLIENTS},
            "evidence_roles": {"old": "old-client-raw-report; legacy gates/passed preserved but not applied or scored",
                               "new": "new-client-diagnostic-report"},
            "old_raw_evidence_policy": {"gate_applied": False, "scored": False,
                                        "legacy_gate_fields_ignored": True},
            "summaries": summaries, "new_client_conclusion": classify_new_client(summaries["new"]),
            "old_client_conclusion": {"tier": "reported-separately", "diagnostic_only": True,
                                      "gate_applied": False, "scored": False},
            "statistics_scope": "Latency percentiles, bootstrap CIs, and CPU medians use valid measured rounds only; N includes every measured round.",
            "warmup_rounds_excluded": sum(record["phase"] == "warmup" for record in run["rounds"]),
            "invalid_rounds": [{"round_index": record["round_index"], "client": record["client"],
                                "reasons": record.get("invalid_reasons", [])}
                               for record in measured if record.get("valid") is not True]}



def run_command(args, runner=execute_round, sleep=time.sleep):
    out = Path(args.out).resolve()
    if out.exists():
        raise ValueError("run requires --out NEWDIR; the directory must not already exist")
    protocol = build_protocol(args)
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "protocol.json", protocol)
    run = {**diagnostic_labels(), "label": protocol["label"],
           "protocol_sha256": sha256(out / "protocol.json"), "rounds": []}
    for item in protocol["sequence"]:
        directory = round_directory(out, item)
        record = runner(round_command(protocol, item["client"], directory), directory,
                        item["client"], protocol)
        record.update(item)
        try:
            record["valid"], record["invalid_reasons"] = validity_reasons(record, protocol)
        except Exception as exc:
            record["valid"] = False
            record["invalid_reasons"] = ["validity_evaluation:" + type(exc).__name__]
        run["rounds"].append(record)
        write_json(out / "run.json", run)
        if item["round_index"] + 1 < len(protocol["sequence"]):
            sleep(protocol["cooldown_s"])
    protocol, run = verify_evidence(out)
    summary = build_summary(protocol, run)
    write_json(out / "summary.json", summary)
    print(json.dumps({"label": protocol["label"], "out": str(out),
                      "summary": str(out / "summary.json"),
                      "new_client_conclusion": summary["new_client_conclusion"]["tier"],
                      "kind": KIND, "gate_applied": False, "scored": False}, ensure_ascii=False))
    return 0


def summarize_command(args):
    out = Path(args.out).resolve()
    protocol, run = verify_evidence(out)
    summary = build_summary(protocol, run)
    write_json(out / "summary.json", summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    run_parser = subparsers.add_parser("run", help="run ABBA rounds and write diagnostic evidence")
    run_parser.add_argument("--source", type=Path, required=True, help="frozen source tree")
    run_parser.add_argument("--aiosd", type=Path, required=True, help="frozen aiosd binary")
    run_parser.add_argument("--cgroup-root", type=Path, required=True, help="delegated cgroup root")
    run_parser.add_argument("--label", "--target-label", dest="label", required=True)
    run_parser.add_argument("--out", type=Path, required=True, help="new diagnostic output directory")
    run_parser.add_argument("--workers", type=int, default=8, help="P, parallel workers")
    run_parser.add_argument("--count", type=int, default=160, help="K, fixed at 160")
    run_parser.add_argument("--route", choices=("/api/status", "/core/status"), default="/api/status")
    run_parser.add_argument("--blocks", type=int, default=DEFAULT_BLOCKS,
                            help="ABBA blocks; default 6 gives 12 measured rounds per client")
    run_parser.add_argument("--warmup-blocks", type=int, default=1)
    run_parser.add_argument("--cooldown-s", type=float, default=2.0)
    run_parser.add_argument("--round-timeout-s", type=float, default=DEFAULT_ROUND_TIMEOUT_S,
                            help="per-round process-group timeout")
    summarize_parser = subparsers.add_parser("summarize", help="verify and summarize diagnostic evidence")
    summarize_parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            return run_command(args)
        return summarize_command(args)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(2, f"n3_side_by_side: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
