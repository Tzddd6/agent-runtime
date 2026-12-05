#!/usr/bin/env python3
"""Fail-closed metric binding, validation, and template auditing for docs/TECHNICAL_REPORT.md.

Acceptance and performance numbers bind to official-target evidence only:

  summary   benchmarks_v2/results/<run_tag>/summary.json   (aios.bench_v2.summary.v1,
            written by benchmarks_v2/analyze.py; provenance mirrors run_all.py)
  qa        <evidence>/N7/final_summary.json               (aios.final_check_rust.v1,
            written by tools/FINAL_CHECK_RUST.sh)
  gates     <evidence>/N2/phase2_kernel_gates.json         (aios.phase2.kernel_gates.v1,
            written by tools/verify_phase2_kernel_gates.py)
  baseline  optional Baseline v0 summary.json              (aios.bench_v2.summary.v1)
  figures   benchmarks_v2/results/<run_tag>/figures/fig{1..6}_*.svg, each of which
            must be covered by the run's EVIDENCE.sha256 manifest (the seal
            seal_results.py writes for a complete collection, or the file-integrity
            manifest of a diagnostic package whose strict seal was refused)

A developer machine may be cited for one thing only, through a separate lane that
the report must label as non-acceptance evidence:

  local        <local evidence>/N7/final_summary.json
  local_gates  <local evidence>/N2/phase2_kernel_gates.json

The report never names a host. Platform identity (target label, hostname, kernel
release, OS release, CPU, memory) is read from the evidence and cross-checked:
summary.provenance (bound by run_all.py --tianhuoyun-evidence) must agree with the
N7 acceptance on host, kernel, OS, the N0 fingerprint digest, the accepted source
commit, the accepted artifact digests and the capability profile, and the N7 file
handed in must hash to the value the benchmark run recorded. A developer
measurement is refused as a source of acceptance or performance numbers.

Landlock is presented on two honestly separated lanes. The official target records
whatever capability profile its N7 carries; the single approved degradation is the
openEuler 24.03 default kernel without Landlock (ENOSYS), which must show
passed=false / enforced=false and is never rendered as a pass. The developer
machine may only show full capability (strict profile, every gate passed) and
must be a different host from the official target.

Track integrity is derived from summary.json, never typed into the report. The
AIOS arm must be 100% complete in every planned group; any gap refuses the
render. A competitor that fails at high density is disclosed instead of hidden:
it is 'capped' when every one of its failed runs carries a pids-limit event and
'incomplete' when the cause is not fully classified. Its numbers and the paired
statistics are citable only from groups it completed. B5B (paid provider
pairing) may stay not_run, and only when it was neither requested nor planned;
the template must then carry an explicit disclosure branch.

An acceptance whose only failure is the N3 read-latency gate may be bound, but
only on request and never as a pass (--allow-n3-latency-only-fail). The rule is
narrow and the same on both sites: every step before 08_standalone_smoke passed,
the failing step is exactly 08_standalone_smoke, every evidence stage except the
fail-fast N4 was produced, the N3 file records every functional, concurrency,
ZIP and privacy gate as true and exactly rust_read_160_p95_at_most_5ms as false
with a recorded p95 above its own limit, and the R6.7, WAL and SDK reports pass.
Those files are read from the acceptance package next to N7. The N3, R6.7 and WAL
files and the N0 fingerprint must each hash to the digest the N7 summary recorded;
N7 lists the SDK matrix as related evidence without a digest, so that one file is
tied by content instead: the aiosd and _aios_native digests it names must be the
accepted binaries. The renderer then derives a
'verdict' root (and 'local_verdict' for the developer machine) whose status is
'passed' or 'latency_only_fail'; the template must carry a branch for the latter
and renders qa.overall, the real p95 and its client-side timing breakdown there.
Two more gates hold in every mode: the rendered text may not contain
placeholder-like text in single braces (it would bind nothing and be printed as
content), and a document about to be written or confirmed by --check must keep
its prose, measured on the bound text, inside the 6,500-8,500 CJK band.

A benchmark collection may also be bound as what it is: a diagnostic run
(--diagnostic-benchmark) measured on the acceptance host before the accepted
commit, never an official_target_measurement. Every file of its package must
match the package EVIDENCE.sha256, provenance.json must equal the summary's
provenance, the package must state in as many words that it is a diagnostic
whose strict seal was refused, its host and kernel must equal the N7 acceptance
and the N0 fingerprint, and runs.jsonl is replayed against the summary group by
group. Such a report must also bind, side by side, the same-commit paired F5
retest (--f5-retest) and may cite a Baseline v0 only for where it came from:
no before/after delta is ever taken across hosts. A B3 group whose AIOS arm ran
but did not complete its healthy branches yields no latency and no paired
statistic, in any mode; its rates are reported instead.

Nothing is written to disk unless --write is given. --write first collects and
seal-verifies the figures and renders the whole report, and only then installs
fig1..fig6.svg into the figures destination and writes the document, re-checking
every copied figure by SHA-256. --template defaults to
docs/TECHNICAL_REPORT.template.md and --output to docs/TECHNICAL_REPORT.md; in
--check mode an existing output document and figure destination are compared
with what the evidence renders now.

Zero external dependencies (Python 3.11+ standard library only).
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import datetime
import hashlib
import io
import json
import math
import os
import random
import re
import statistics
import sys
import tarfile
import tempfile
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SUMMARY_SCHEMA = "aios.bench_v2.summary.v1"
QA_SCHEMA = "aios.final_check_rust.v1"
GATES_SCHEMA = "aios.phase2.kernel_gates.v1"
FINGERPRINT_SCHEMA = "aios.nuc_env_fingerprint.v1"
TRACKS = ("B1", "B2", "B3", "B4", "B5A", "B5B", "B6")
# Tracks that must carry measurements. B5B (paid provider pairing) is the one
# track that may stay unrun, and only when it was neither requested nor planned.
REQUIRED_TRACKS = ("B1", "B2", "B3", "B4", "B5A", "B6")
OPTIONAL_TRACK = "B5B"
# Reasons analyze.write_summary records when a track produced no group at all.
NOT_RUN_REASONS = {
    "B1": "No completed density pair",
    "B2": "Noise-neighbor matrix not collected",
    "B3": "Fault-class and durable recovery matrix not collected",
    "B4": "Context fan-out matrix not collected",
    "B5A": "Offline streaming matrix not collected",
    "B5B": "No verified paid paired run",
    "B6": "No completed overhead pair",
}
# The parameter that scales the load of a track; it names the groups an arm finished.
DENSITY_KEYS = {"B1": "agents", "B2": "urgent", "B3": "fault", "B4": "consumers", "B5A": "concurrency", "B6": "ablation"}
ARM_COMPLETE, ARM_CAPPED, ARM_INCOMPLETE = "complete", "capped", "incomplete"
ARM_LABELS = {
    "python": "裸 Python 子进程",
    "docker": "Docker",
    "ray": "Ray",
    "langgraph": "LangGraph",
    "autogen": "AutoGen",
    "asyncio": "直接 asyncio",
}
GATE_NAMES = (
    "freeze_thaw",
    "pidfd_exit",
    "cgroup_pressure",
    "landlock_abi",
    "sealed_memfd",
    "scm_rights",
)

# The official acceptance target. This is the one value the evidence must declare
# (summary.provenance.target_platform); nothing about the host itself is assumed.
DEFAULT_TARGET_PLATFORM = "tianhuoyun"
OFFICIAL_PLATFORM_ROLE = "official_target_measurement"
DEVELOPER_PLATFORM_ROLE = "developer_measurement"
BENCHMARK_BINARIES = ("aiosd", "aios-worker", "aios-model-service", "_aios_native.so")

# Capability profiles written by tools/verify_phase2_kernel_gates.py. "strict" means
# every kernel gate passed. The other is the single degradation approved for the
# official target: the openEuler 24.03 default kernel is built without Landlock, so
# the syscall returns ENOSYS. It is recorded as such and never counted as a pass.
STRICT_PROFILE = "strict"
LANDLOCK_ENOSYS_PROFILE = "openeuler-2403-landlock-enosys"
LANDLOCK_ENOSYS_OS = {"id": "openeuler", "version_id": "24.03"}
LANDLOCK_GATE = "landlock_abi"
LANDLOCK_UNSUPPORTED = "unsupported_enosys"

# tools/FINAL_CHECK_RUST.sh runs the audited delivery-sandbox probe on a degraded
# host and copies its result row into N7. The sandbox reached that way is a
# namespace equivalent, never Landlock, so the row must say landlock_enforced=false.
ZIP_PROBE_FLAGS = ("zip_unpacked_test_passed", "isolated_filesystem_and_tcp_probes_passed", "worker_reclaimed")
ZIP_PROBE_SANDBOX_KEYS = (
    "no_new_privs_applied",
    "rlimits_applied",
    "landlock_enforced",
    "landlock_degradation",
    "namespaces_applied",
)
ZIP_EQUIVALENT_PREFIX = "ENOSYS: enforced audited"

# The narrow disclosure rule for an N7 that failed on nothing but the N3 read
# latency. Gate and step names are those tools/FINAL_CHECK_RUST.sh and
# tools/n3_web_stress.py write; a run that failed anywhere else is refused.
N3_LATENCY_GATE = "rust_read_160_p95_at_most_5ms"
N3_SMOKE_STEP = "08_standalone_smoke"
# The steps a failed smoke step leaves behind; N4 is not produced behind it.
N3_STEPS_BEFORE_SMOKE = (
    "00_preflight",
    "01_verify_manifest",
    "02_copy_workdir",
    "02a_cargo_fmt",
    "02b_cargo_clippy",
    "03_offline_build",
    "04_offline_test",
    "05_abi_binaries",
    "06_delegated_regression",
    "07_delegated_validate",
)
N3_REQUIRED_GATES = (
    "read_160_all_200",
    "read_1000_recorded",
    "read_batches_start_together",
    N3_LATENCY_GATE,
    "submit_exactly_one_admitted_nine_rejected",
    "three_busy_idle_switches",
    "artifact_verified",
    "exactly_four_fixture_calls",
    "zero_marker_leaks",
)
N3_STRESS_FILE = "N3/n3_web_stress.json"
N3_STRESS_CONCURRENCY = 160
N3_TIMING_STAGES = ("connect_through_write", "after_write_through_eof")
R67_FEATURES_FILE = "N5/r67_features.json"
R67_SCHEMA = "aios.r67.all4.v1"
WAL_FILE = "N6/wal_crash_recovery.json"
WAL_SCHEMA = "aios.r64_opt.wal_crash_recovery.v1"
SDK_MATRIX_FILE = "N6/sdk-contract/matrix.json"
N0_FINGERPRINT_FILE = "N0/nuc_env_fingerprint.json"
VERDICT_PASSED, VERDICT_LATENCY_ONLY = "passed", "latency_only_fail"
VERDICT_STATUSES = (VERDICT_PASSED, VERDICT_LATENCY_ONLY)
NOT_PRODUCED = "not_produced"

# A diagnostic benchmark package. The statements are the package's own words and
# are checked for the terms that make it a diagnostic, never trusted as a seal.
DIAGNOSTIC_SCOPE_FILE = "INTEGRITY_SCOPE.txt"
DIAGNOSTIC_SCOPE_TERMS = ("diagnostic", "seal", "refused")
DIAGNOSTIC_CONTEXT_FILE = "diagnostic-context.txt"
DIAGNOSTIC_CONTEXT_TERM = "not official acceptance"
DIAGNOSTIC_SEAL_LOG = "strict_seal.log"
DIAGNOSTIC_SEAL_REFUSAL_PREFIX = "Cannot seal "
DIAGNOSTIC_SOURCE_MANIFEST = "FILES.sha256"
BENCHMARK_OFFICIAL, BENCHMARK_DIAGNOSTIC = "official", "diagnostic"
BENCHMARK_STATUSES = (BENCHMARK_OFFICIAL, BENCHMARK_DIAGNOSTIC)
# The same-commit paired retest of one fault class on the acceptance host.
RETEST_SCOPE = "target_f5_paired_smoke"
RETEST_SCOPE_TERMS = ("not n7 certification", "not the full abba benchmark")
RETEST_TRACK = "B3"
# B3 groups carry a healthy-branch contract: the AIOS arm may run every sample
# and still leave healthy branches undone after recovery.
RECOVERY_VERIFIED, RECOVERY_UNVERIFIED = "verified", "unverified"
RECOVERY_STATUSES = (RECOVERY_VERIFIED, RECOVERY_UNVERIFIED)

REQUIRED_FIGURES = (
    "fig1_sandbox_density",
    "fig2_fairness_psi",
    "fig3_fault_recovery",
    "fig4_shared_context_ipc",
    "fig5_llm_prefix_and_e2e",
    "fig6_ablation_overhead",
)

REQUIRED_CLAUSES = ("4.1", "4.2", "4.3", "4.4", "4.5", "4.6", "4.7")
REQUIRED_TABLES = ("表 1", "表 2", "表 3", "表 4")
REQUIRED_SECTIONS = ("## 摘要", "## 1 ", "## 2 ", "## 3 ", "## 4 ", "## 5 ", "## 6 ")
REQUIRED_MECHANISM_SECTIONS = 5
MIN_MERMAID_BLOCKS = REQUIRED_MECHANISM_SECTIONS

# Platform identity must be read from evidence, never typed into the report.
REQUIRED_PLATFORM_PATHS = (
    "summary.provenance.platform_role",
    "summary.provenance.target_platform",
    "summary.provenance.hardware_fingerprint.hostname",
    "summary.provenance.hardware_fingerprint.kernel_release",
    "summary.provenance.hardware_fingerprint.os_release.pretty_name",
    "qa.hardware_fingerprint.cpu_model_name",
    "qa.hardware_fingerprint.logical_cpus",
    "qa.hardware_fingerprint.memory_total_bytes",
    "qa.overall",
    "qa.capability_profile",
    "qa.landlock_abi.passed",
    "qa.zip_namespace_probe.isolated_filesystem_and_tcp_probes_passed",
    "qa.zip_namespace_probe.sandbox.landlock_enforced",
    "gates.gates",
    "local.hardware_fingerprint.hostname",
    "local.hardware_fingerprint.kernel_release",
    "local.capability_profile",
    "local_gates.gates.landlock_abi.evidence.kernel_abi",
)
# Every line citing the developer machine must say so in as many words.
LOCAL_LANE_MARKERS = ("非验收证据", "开发机")
LOCAL_PLACEHOLDER_RE = re.compile(r"\{\{\s*local(?:_gates|_verdict|_n3)?\.")

MAX_CODE_BLOCK_LINES = 10
CJK_MIN_CHARS = 6500
CJK_MAX_CHARS = 8500

VALID_ROOTS = frozenset(
    {
        "summary", "qa", "baseline", "gates", "local", "local_gates", "view", "figures",
        "verdict", "local_verdict", "n3", "local_n3", "benchmark", "retest", "v3",
    }
)
VALID_FUNCS = frozenset({"ratio", "reduction_pct", "delta_pct"})
VALID_FILTERS = frozenset(
    {
        "ns_to_ms",
        "ns_to_ms_num",
        "ns_to_us",
        "ns_to_us_num",
        "us_to_ms",
        "us_to_ms_num",
        "bytes_to_mib",
        "bytes_to_mib_num",
        "bytes_to_kib",
        "bytes_to_kib_num",
        "bytes_to_gib",
        "bytes_to_gib_num",
        "ci_ns_to_ms",
        "ci_ns_to_ms_num",
        "ci_bytes_to_mib",
        "ci_bytes_to_mib_num",
        "ci_fixed",
        "ci_pct",
        "pct",
        "signed_pct",
        "raw_pct",
        "x",
        "fixed",
        "int",
        "comma_int",
        "pval",
        "short_sha",
        "str",
        "expect",
        "none_as",
        "count",
        "count_passed",
        "join",
        "json",
        "first",
        "unset_as",
        "withheld_as",
    }
)

# analyze.py leaves a metric null in exactly one measured situation: a B2 arm
# whose tenants never once met the SLO has no defined Jain index. Only such a
# null may be rendered as text (via none_as); every other null fails closed.
CONTRACT_NULLABLE_METRICS = frozenset({"jain_index"})
# Leaves analyze.py writes as null in a measured group: the Wilcoxon p-value of
# a pairing whose per-block differences are all zero (or come out non-finite).
CONTRACT_NULLABLE_LEAVES = frozenset({"wilcoxon_p"})
# What a report on a diagnostic benchmark may say about Baseline v0: where the
# baseline was measured, never a reading and never a delta against it.
BASELINE_IDENTITY_KEYS = frozenset(
    {"platform_role", "hostname", "platform", "source_commit", "source_manifest_sha256"}
)
MAX_SHA_PREFIX = 64

# Conditional blocks: <!-- if view.<track>.status == not_run --> … (<!-- elif … -->)
# (<!-- else -->) … <!-- /if -->. Conditions compare a renderer-derived status
# only, so a branch never depends on a typed-in number.
COND_MARKER_RE = re.compile(r"<!--\s*(?:(if|elif)\s+(.+?)|(/if)|(else))\s*-->")
CONDITION_RE = re.compile(r"^([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)+)\s*(==|!=)\s*([A-Za-z0-9_]+)$")
_TRACK_PATTERN = r"B(?:[1-46]|5[AB])"  # B1..B4, B5A, B5B, B6
VIEW_TRACK_STATUS_RE = re.compile(rf"^view\.{_TRACK_PATTERN}\.status$")
VIEW_ARM_STATUS_RE = re.compile(rf"^view\.{_TRACK_PATTERN}\.([a-z][a-z0-9_]*)\.status$")
# B3 names whether the AIOS arm completed every healthy branch it was to finish.
VIEW_RECOVERY_STATUS_RE = re.compile(rf"^view\.{_TRACK_PATTERN}\.recovery_status$")
# Conditions may also compare the renderer-derived acceptance verdict of either
# site and the identity of the bound benchmark collection.
V3_BOUND, V3_NONE = "bound", "none"
V3_STATUSES = (V3_BOUND, V3_NONE)
ROOT_STATUS_DOMAINS = {
    "verdict.status": VERDICT_STATUSES,
    "local_verdict.status": VERDICT_STATUSES,
    "benchmark.status": BENCHMARK_STATUSES,
    "v3.status": V3_STATUSES,
}
_VIEW_ARM_FIELD = (
    r"(?:status|complete_groups|incomplete_groups|failed_runs|pids_limit_events|oom_kills|timed_out_runs"
    r"|incomplete_at|highest_complete|where|brief|note)"
)
_VIEW_METRIC = r"(?:pss_median|restart_p95|latency_median)"
VIEW_PATH_RE = re.compile(
    rf"^view\.{_TRACK_PATTERN}\.(?:"
    rf"status|planned_groups|groups|recovery_status|competitor_incomplete_groups|competitor_capped_groups"
    rf"|aios\.(?:complete_groups|unfinished_work_groups|unfinished_work_at)"
    rf"|[a-z][a-z0-9_]*\.(?:{_VIEW_ARM_FIELD}|at_highest_complete\.[a-z]+\.(?:{_VIEW_METRIC})))$"
)
VIEW_TRACK_STATUSES = ("measured", "incomplete", "not_run")
VIEW_ARM_STATUSES = (ARM_COMPLETE, ARM_CAPPED, ARM_INCOMPLETE)
# The path a citation takes into a B3 group whose AIOS arm left healthy branches
# undone: neither arm's latency nor the paired statistics are a result there.
RESULT_METRICS = frozenset({"latency_ns"})
# Optional provenance statements: run_all.py declares a scope for the tracks it
# chooses, so an absent statement is rendered as such instead of failing.
UNSET_SCOPE_PATH_RE = re.compile(r"^summary\.provenance\.scope_limits\.([A-Z0-9]+)$")
# Absent by evidence, not by omission: a competitor that completed no group has
# no highest complete load to compare at.
UNSET_HIGHEST_RE = re.compile(rf"^view\.{_TRACK_PATTERN}\.[a-z][a-z0-9_]*\.highest_complete$")
# A comparator's reading, or the paired statistics of its group, are the only
# citations the renderer may withhold: they render as the given text when that
# comparator did not finish the group, and as the evidence value when it did.
WITHHELD = object()
WITHHELD_PATH_RE = re.compile(
    rf"^summary\.tracks\.{_TRACK_PATTERN}\.groups\[[^\]]*\]\.(?:arms\.(?P<arm>[a-z]+)|paired)(?:\.|$)"
)
GROUP_CITATION_RE = re.compile(
    rf"summary\.tracks\.(?P<track>{_TRACK_PATTERN})\.groups\[(?P<selector>[^\]]*)\]"
    rf"\.(?:arms\.(?P<arm>[a-z]+)|(?P<paired>paired))(?:\.|$)"
)
FALLBACK_FILTERS = ("none_as", "unset_as", "withheld_as")
FIGURE_PATH_RE = re.compile(r"^figures\.(fig[1-6]_[a-z0-9_]+)\.(sha256|bytes)$")
FIGURE_SEAL_NAME = "EVIDENCE.sha256"
SEAL_LINE_RE = re.compile(r"^([0-9a-f]{64})\s+\*?(.+)$")

PLACEHOLDER_RE = re.compile(r"\{\{(.*?)\}\}", re.DOTALL)
UNCLOSED_BRACE_RE = re.compile(r"\{\{|\}\}")
# A placeholder that lost one brace on each side binds nothing and would be printed
# as content; the zero-placeholder check never sees it, so it is named here.
BROKEN_PLACEHOLDER_RE = re.compile(r"(?<!\{)\{\s*(?:" + "|".join(sorted(VALID_ROOTS)) + r")\s*[.|]")
FUNC_CALL_RE = re.compile(r"^([a-zA-Z_][a-zA-Z0-9_]*)\((.*)\)$", re.DOTALL)
FILTER_RE = re.compile(r"^([a-zA-Z_][a-zA-Z0-9_]*)(?:\(([^)]*)\))?$")
SEGMENT_RE = re.compile(r"^([a-zA-Z0-9_\-]+)(?:\[([^\]]+)\])?$")
CJK_RE = re.compile(r"[\u4e00-\u9fff]")
FORBIDDEN_STUB_RE = re.compile(r"\b(?:TODO|FIXME|TBD|XXX)\b|待补充|待填写")
HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
# A quantity carrying a physical unit is a measurement; outside a placeholder it
# is handwritten. The confidence level of an interval is method, not measurement.
HANDWRITTEN_QUANTITY_RE = re.compile(
    r"(?<![\w.])(\d+(?:\.\d+)?)\s*"
    r"(?:ms|µs|us|ns|KiB|MiB|GiB|KB|MB|GB|TB|×|%|毫秒|微秒|纳秒|秒|字节|[Tt]okens?)(?![A-Za-z])"
)
QUANTITY_ALLOWLIST = ("95% CI", "95% 置信区间")
# The retired acceptance platform must not reappear in the report. The name is
# assembled from two pieces so that this file itself stays free of it.
RETIRED_PLATFORM_RE = re.compile(re.escape("NN" + "server"), re.IGNORECASE)

DISTRIBUTION_KEYS = ("n", "median", "p50", "p95", "p99", "iqr", "bootstrap_median_ci95")
SUMMARY_TOP_KEYS = ("schema", "provenance", "tracks", "kpi_gate_verdict", "vs_baseline_v0")
TRACK_KEYS = ("status", "reason", "requested", "groups")
GROUP_KEYS = ("parameters", "pair", "status", "arms", "paired", "failed_runs")
GROUP_COUNTER_KEYS = ("failed_with_pids_limit_events", "failed_with_oom_kill", "timed_out_runs")
# Group-level facts that stay readable when a group is incomplete; arm data of a
# competitor and the paired statistics do not.
GROUP_FACT_KEYS = frozenset({"status", "pair", "parameters", "failed_runs", *GROUP_COUNTER_KEYS})
PAIRED_KEYS = ("median_difference_ns", "wilcoxon_p", "paired_blocks")
SUMMARY_HARDWARE_KEYS = ("schema", "sha256", "hostname", "kernel_release", "os_release")
QA_TOP_KEYS = (
    "schema",
    "overall",
    "failed_step",
    "failed_reason",
    "capability_profile",
    "degraded_capabilities",
    "landlock_abi",
    "zip_namespace_probe",
    "git",
    "hardware_fingerprint",
    "manifest",
    "toolchain",
    "binaries",
    "steps",
    "evidence",
    "expectations",
    "credentials",
    "workdir",
)
QA_HARDWARE_KEYS = (
    "sha256",
    "hostname",
    "kernel_release",
    "os_release",
    "cpu_model_name",
    "logical_cpus",
    "memory_total_bytes",
)
OS_RELEASE_KEYS = ("id", "version_id", "pretty_name")
EVIDENCE_STAGES = ("N0", "N1", "N2", "N3", "N4", "N5", "N6")
PRODUCED_STATUSES = frozenset({"produced", "attached"})

PREVIEW_BANNER = (
    "> **预览渲染（非提交稿）**：本次渲染以 `--allow-incomplete-tracks` 放宽了赛道完整性门禁，"
    "含有未完整计量的数值，不得用于验收、提交或对外引用。\n\n"
)


class BindingError(Exception):
    """Raised whenever a template expression or metric binding fails closed."""


@dataclass(frozen=True)
class ParsedPlaceholder:
    raw: str
    expr: str
    filters: tuple[tuple[str, tuple[str, ...]], ...]
    line: int


def _line_of_offset(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def _split_top_level(text: str, sep: str, *, escaped_sep: bool = False) -> list[str]:
    """Split on `sep` outside brackets. With `escaped_sep`, `\\<sep>` splits too.

    Markdown tables use `\\|` for a literal pipe inside a cell, so a filter chain
    inside a table cell is written `{{path \\| filter}}`.
    """
    parts: list[str] = []
    buf: list[str] = []
    depth_paren = 0
    depth_bracket = 0
    index = 0
    while index < len(text):
        ch = text[index]
        if escaped_sep and ch == "\\" and index + 1 < len(text) and text[index + 1] == sep:
            index += 1
            continue
        if ch == "(":
            depth_paren += 1
        elif ch == ")":
            depth_paren -= 1
            if depth_paren < 0:
                raise BindingError(f"Unbalanced ')' in expression: {text!r}")
        elif ch == "[":
            depth_bracket += 1
        elif ch == "]":
            depth_bracket -= 1
            if depth_bracket < 0:
                raise BindingError(f"Unbalanced ']' in expression: {text!r}")
        if ch == sep and depth_paren == 0 and depth_bracket == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        index += 1
    if depth_paren != 0 or depth_bracket != 0:
        raise BindingError(f"Unclosed delimiter in expression: {text!r}")
    parts.append("".join(buf).strip())
    return parts


def parse_placeholder(inner: str, line: int) -> ParsedPlaceholder:
    cleaned = " ".join(inner.strip().split())
    if not cleaned:
        raise BindingError(f"Line {line}: empty placeholder '{{{{}}}}'")
    parts = _split_top_level(cleaned, "|", escaped_sep=True)
    expr = parts[0]
    if not expr:
        raise BindingError(f"Line {line}: missing expression before '|' in {{{{{cleaned}}}}}")
    filters: list[tuple[str, tuple[str, ...]]] = []
    for raw_filter in parts[1:]:
        match = FILTER_RE.match(raw_filter)
        if not match:
            raise BindingError(f"Line {line}: malformed filter {raw_filter!r} in {{{{{cleaned}}}}}")
        fname = match.group(1)
        if fname not in VALID_FILTERS:
            raise BindingError(f"Line {line}: unknown filter {fname!r} in {{{{{cleaned}}}}}")
        arg_str = match.group(2)
        fargs: tuple[str, ...] = ()
        if arg_str is not None and arg_str.strip():
            fargs = tuple(a.strip() for a in arg_str.split(","))
        filters.append((fname, fargs))
    return ParsedPlaceholder(raw=cleaned, expr=expr, filters=tuple(filters), line=line)


def _validate_path_syntax(path: str, line: int) -> None:
    segments = _split_top_level(path, ".")
    if len(segments) < 2:
        raise BindingError(f"Line {line}: path {path!r} must have root and at least one field")
    root = segments[0]
    if root not in VALID_ROOTS:
        raise BindingError(f"Line {line}: invalid root {root!r} (allowed: {sorted(VALID_ROOTS)})")
    for seg in segments[1:]:
        match = SEGMENT_RE.match(seg)
        if not match:
            raise BindingError(f"Line {line}: malformed path segment {seg!r} in {path!r}")
        selector = match.group(2)
        if selector is not None:
            for clause in selector.split(","):
                if "=" not in clause:
                    raise BindingError(
                        f"Line {line}: selector clause {clause!r} missing '=' in {path!r}"
                    )
                key, val = clause.split("=", 1)
                if not key.strip() or not val.strip():
                    raise BindingError(
                        f"Line {line}: empty selector key/value in {clause!r} ({path!r})"
                    )
    compact = path.strip()
    if root == "view" and not VIEW_PATH_RE.match(compact):
        raise BindingError(
            f"Line {line}: unknown view path {compact!r}; the view exposes only the track, arm and "
            f"figure facts documented in the module docstring"
        )
    if root == "figures":
        match = FIGURE_PATH_RE.match(compact)
        if not match or match.group(1) not in REQUIRED_FIGURES:
            raise BindingError(
                f"Line {line}: figure path {compact!r} must name one of {list(REQUIRED_FIGURES)} "
                f"and its sha256 or bytes"
            )


def validate_expression_syntax(expr: str, line: int) -> set[str]:
    """Validate expression syntax and return the set of root namespaces referenced."""
    func_match = FUNC_CALL_RE.match(expr)
    if func_match:
        fname, raw_args = func_match.group(1), func_match.group(2)
        if fname not in VALID_FUNCS:
            raise BindingError(
                f"Line {line}: unknown function {fname!r} (allowed: {sorted(VALID_FUNCS)})"
            )
        args = _split_top_level(raw_args, ",")
        if len(args) != 2:
            raise BindingError(f"Line {line}: function {fname}() requires exactly 2 path arguments")
        roots: set[str] = set()
        for arg in args:
            _validate_path_syntax(arg, line)
            roots.add(_split_top_level(arg, ".")[0])
        return roots
    _validate_path_syntax(expr, line)
    return {_split_top_level(expr, ".")[0]}


# ----------------------------------------------------------------------------------
# Conditional blocks. A branch is kept or dropped from the evidence-derived view,
# never from a typed-in number, and dropped text leaves its newlines behind so
# error line numbers still point at the template.
# ----------------------------------------------------------------------------------


@dataclass
class CondBlock:
    """One if/elif/else chain; each branch holds text and nested CondBlock nodes."""

    conditions: list[str | None]
    branches: list[list[Any]]
    lines: list[int]
    end_line: int = 0


TEMPLATE_TOKEN_RE = re.compile(
    r"<!--\s*(?:(?P<open>if)\s+(?P<open_cond>.+?)|(?P<elif>elif)\s+(?P<elif_cond>.+?)"
    r"|(?P<close>/if)|(?P<else>else))\s*-->|\{\{(?P<placeholder>.*?)\}\}",
    re.DOTALL,
)


def scan_template(text: str) -> tuple[list[Any], list[tuple[int, tuple[tuple[bool, str, str, str], ...]]]]:
    """Split template text into strings and CondBlock nodes.

    Also returns, for every placeholder, its offset and the conditions of the
    branches enclosing it; a guard is (negated, path, operator, literal).
    """
    root: list[Any] = []
    stack: list[CondBlock] = []
    guarded: list[tuple[int, tuple[tuple[bool, str, str, str], ...]]] = []

    def target() -> list[Any]:
        return stack[-1].branches[-1] if stack else root

    def guards() -> tuple[tuple[bool, str, str, str], ...]:
        found: list[tuple[bool, str, str, str]] = []
        for block in stack:
            for index, condition in enumerate(block.conditions):
                if condition is None:
                    continue
                path, operator, literal = CONDITION_RE.match(condition).groups()
                found.append((index != len(block.conditions) - 1, path, operator, literal))
        return tuple(found)

    position = 0
    for match in TEMPLATE_TOKEN_RE.finditer(text):
        line = _line_of_offset(text, match.start())
        target().append(text[position:match.start()])
        position = match.end()
        if match.group("placeholder") is not None:
            target().append(match.group(0))
            guarded.append((match.start(), guards()))
            continue
        if match.group("open") is not None:
            block = CondBlock(
                conditions=[match.group("open_cond").strip()], branches=[[]], lines=[line]
            )
            target().append(block)
            stack.append(block)
        elif match.group("elif") is not None:
            if not stack:
                raise BindingError(f"Line {line}: 'elif' without a matching 'if'")
            if stack[-1].conditions[-1] is None:
                raise BindingError(f"Line {line}: 'elif' after 'else' in the same if-chain")
            stack[-1].conditions.append(match.group("elif_cond").strip())
            stack[-1].branches.append([])
            stack[-1].lines.append(line)
        elif match.group("else") is not None:
            if not stack:
                raise BindingError(f"Line {line}: 'else' without a matching 'if'")
            if stack[-1].conditions[-1] is None:
                raise BindingError(f"Line {line}: second 'else' in the same if-chain")
            stack[-1].conditions.append(None)
            stack[-1].branches.append([])
            stack[-1].lines.append(line)
        else:
            if not stack:
                raise BindingError(f"Line {line}: '/if' without a matching 'if'")
            stack.pop().end_line = line
    target().append(text[position:])
    if stack:
        raise BindingError(f"Line {stack[-1].lines[0]}: 'if' without a closing '/if'")
    return root, guarded


def _check_condition(condition: str | None, line: int) -> None:
    if condition is None:
        return
    match = CONDITION_RE.match(condition)
    if not match:
        raise BindingError(
            f"Line {line}: malformed condition {condition!r}; expected 'view.<path> == <value>' or '!='"
        )
    path, _, literal = match.groups()
    if path in ROOT_STATUS_DOMAINS:
        domain = ROOT_STATUS_DOMAINS[path]
    elif VIEW_TRACK_STATUS_RE.match(path):
        domain = VIEW_TRACK_STATUSES
    elif VIEW_RECOVERY_STATUS_RE.match(path):
        domain = RECOVERY_STATUSES
    elif VIEW_ARM_STATUS_RE.match(path):
        domain = VIEW_ARM_STATUSES
    else:
        raise BindingError(
            f"Line {line}: condition {condition!r} may only compare view.<track>.status, "
            f"view.<track>.recovery_status, view.<track>.<arm>.status, verdict.status, "
            f"local_verdict.status or benchmark.status"
        )
    if literal not in domain:
        raise BindingError(f"Line {line}: {path} is never {literal!r}; expected one of {list(domain)}")


def validate_conditionals(nodes: list[Any]) -> None:
    for node in nodes:
        if isinstance(node, CondBlock):
            for condition, line in zip(node.conditions, node.lines):
                _check_condition(condition, line)
            validate_conditionals([child for branch in node.branches for child in branch])


def _view_status(statuses: dict[str, Any], path: str, line: int) -> str:
    """The status a condition names: the first segment selects a derived root."""
    segments = path.split(".")
    cur: Any = statuses.get(segments[0])
    for segment in segments[1:]:
        if not isinstance(cur, dict) or segment not in cur:
            raise BindingError(f"Line {line}: {path!r} is undefined for this evidence")
        cur = cur[segment]
    if not isinstance(cur, str):
        raise BindingError(f"Line {line}: {path!r} is not a status for this evidence")
    return cur


def _condition_holds(condition: str | None, statuses: dict[str, Any], line: int) -> bool:
    if condition is None:
        return True
    path, operator, literal = CONDITION_RE.match(condition).groups()
    actual = _view_status(statuses, path, line)
    return (actual == literal) if operator == "==" else (actual != literal)


def _flatten(nodes: list[Any]) -> str:
    out: list[str] = []
    for node in nodes:
        if isinstance(node, str):
            out.append(node)
        else:
            out.append("".join(_flatten(branch) for branch in node.branches))
    return "".join(out)


def _render_tree(nodes: list[Any], choose: Callable[[CondBlock], int]) -> str:
    out: list[str] = []
    for node in nodes:
        if isinstance(node, str):
            out.append(node)
            continue
        index = choose(node)
        kept = "" if index < 0 else _render_tree(node.branches[index], choose)
        dropped = "".join(
            _flatten(branch) for position, branch in enumerate(node.branches) if position != index
        )
        out.append(kept + "\n" * dropped.count("\n"))
    return "".join(out)


def apply_conditionals(nodes: list[Any], statuses: dict[str, Any]) -> str:
    """Keep the branch that matches the evidence; drop every other one."""

    def choose(block: CondBlock) -> int:
        for index, (condition, line) in enumerate(zip(block.conditions, block.lines)):
            if _condition_holds(condition, statuses, line):
                return index
        return -1

    return _render_tree(nodes, choose)


def longest_variant(nodes: list[Any]) -> str:
    """The variant with the most prose: an upper bound on what any render can produce."""

    def choose(block: CondBlock) -> int:
        sizes = [len(CJK_RE.findall(longest_variant(branch))) for branch in block.branches]
        return sizes.index(max(sizes))

    return _render_tree(nodes, choose)


def _iter_text_with_guards(
    nodes: list[Any],
    guards: tuple[tuple[bool, str, str, str], ...] = (),
):
    """Yield (text, guards); a guard is (negated, path, operator, literal)."""
    for node in nodes:
        if isinstance(node, str):
            yield node, guards
            continue
        for index, branch in enumerate(node.branches):
            inherited = tuple(
                (True, *CONDITION_RE.match(condition).groups())
                for condition in node.conditions[:index]
                if condition is not None
            )
            if node.conditions[index] is None:
                # An else-branch holds where every earlier condition is false.
                yield from _iter_text_with_guards(branch, guards + inherited)
            else:
                path, operator, literal = CONDITION_RE.match(node.conditions[index]).groups()
                yield from _iter_text_with_guards(branch, guards + ((False, path, operator, literal),))


def _uses_condition(nodes: list[Any], path: str, literal: str) -> bool:
    for _, guards in _iter_text_with_guards(nodes):
        for _, guard_path, _, guard_literal in guards:
            if guard_path == path and guard_literal == literal:
                return True
    return False


def _guards_assert_measured(guards: tuple[tuple[bool, str, str, str], ...], path: str) -> bool:
    """True where the enclosing branches guarantee <path>.status == 'measured'.

    Either a branch says so directly, or it is the fallback of a branch testing
    'not_run' (the only other status the renderer lets through for that track).
    """
    direct = any(
        not negated and guard_path == path and operator == "==" and literal == "measured"
        for negated, guard_path, operator, literal in guards
    )
    fallback = any(
        negated and guard_path == path and operator == "==" and literal == "not_run"
        for negated, guard_path, operator, literal in guards
    )
    return direct or fallback


def _guards_assert_complete(guards: tuple[tuple[bool, str, str, str], ...], path: str) -> bool:
    """True where an enclosing branch asserts <path> == 'complete' directly."""
    return any(
        not negated and guard_path == path and operator == "==" and literal == ARM_COMPLETE
        for negated, guard_path, operator, literal in guards
    )


def _optional_measurement_paths(expr: str) -> list[str]:
    """Paths in expr that read a measurement of the track that may stay unrun."""
    stripped = expr.strip()
    func_match = FUNC_CALL_RE.match(stripped)
    candidates = _split_top_level(func_match.group(2), ",") if func_match else [stripped]
    return [
        candidate
        for candidate in candidates
        if candidate.strip().startswith(f"summary.tracks.{OPTIONAL_TRACK}.groups")
    ]


def _matches_selector_value(actual: Any, expected_str: str) -> bool:
    if isinstance(actual, bool):
        return str(actual).lower() == expected_str.lower()
    if isinstance(actual, (int, float)):
        try:
            return float(actual) == float(expected_str)
        except ValueError:
            return False
    if isinstance(actual, list):
        return "+".join(str(x) for x in actual) == expected_str
    return str(actual) == expected_str


def _item_matches_clause(item: Any, key: str, expected_str: str) -> bool:
    if not isinstance(item, dict):
        return False
    if key in item and _matches_selector_value(item[key], expected_str):
        return True
    params = item.get("parameters")
    if isinstance(params, dict) and key in params and _matches_selector_value(params[key], expected_str):
        return True
    return False


def _resolve_path(
    path: str,
    context: dict[str, Any],
    line: int,
    *,
    allow_incomplete_tracks: bool = False,
    allow_null: bool = False,
    withheld: bool = False,
) -> Any:
    segments = _split_top_level(path, ".")
    root = segments[0]
    if root not in context or context[root] is None:
        raise BindingError(f"Line {line}: namespace {root!r} was not provided for {path!r}")
    cur: Any = context[root]
    traversed = [root]

    for index, seg in enumerate(segments[1:], start=1):
        if cur is None:
            # A null on the way down means the contract left this metric undefined.
            if allow_null:
                return None
            raise BindingError(
                f"Line {line}: resolved value is null for {path!r} "
                f"(null at {'.'.join(traversed)})"
            )
        match = SEGMENT_RE.match(seg)
        if not match:
            raise BindingError(f"Line {line}: malformed segment {seg!r} in {path!r}")
        field, selector = match.group(1), match.group(2)
        rest = segments[index + 1:]

        if not isinstance(cur, dict) or field not in cur:
            if root == "view" and len(traversed) == 3 and field == "at_highest_complete" and isinstance(cur, dict):
                if cur.get("complete_groups") == 0:
                    raise BindingError(
                        f"Line {line}: the {traversed[2]} arm of {traversed[1]} completed no group, so there is no "
                        f"complete group to compare at; cite view.{'.'.join(traversed[1:])}.note instead"
                    )
                if "highest_complete" in cur:
                    raise BindingError(
                        f"Line {line}: the complete groups of the {traversed[2]} arm of {traversed[1]} carry no "
                        f"numeric load, so there is no highest complete group; cite its finished groups directly"
                    )
            raise BindingError(
                f"Line {line}: missing key {field!r} at {'.'.join(traversed)} (full path: {path!r})"
            )
        cur = cur[field]
        traversed.append(field)

        # A diagnostic benchmark is never put before/after another collection:
        # Baseline v0 may be cited for where it came from, nothing else.
        if (
            context.get("_benchmark_mode") == BENCHMARK_DIAGNOSTIC
            and traversed[0] == "baseline"
            and (
                (len(traversed) == 2 and field != "provenance")
                or (len(traversed) == 3 and traversed[1] == "provenance" and field not in BASELINE_IDENTITY_KEYS)
            )
        ):
            raise BindingError(
                f"Line {line}: a diagnostic benchmark is never compared with another collection; "
                f"baseline.{field} may be cited only for where Baseline v0 came from "
                f"({sorted(BASELINE_IDENTITY_KEYS)}), never for a before/after delta"
            )

        # The track gate. The official summary may carry incomplete *competitor*
        # arms (the view has already proven the AIOS arm complete in every planned
        # group); a track that was not run yields nothing but its own status.
        is_track_row = (
            len(traversed) == 3
            and traversed[0] in ("summary", "baseline")
            and traversed[1] == "tracks"
            and isinstance(cur, dict)
        )
        if is_track_row and not allow_incomplete_tracks:
            track_status = cur.get("status")
            if traversed[0] == "baseline" and track_status != "measured":
                raise BindingError(
                    f"Line {line}: baseline track {traversed[2]!r} has status={track_status!r}; "
                    f"fail-closed requires 'measured'"
                )
            if traversed[0] == "summary" and track_status not in ("measured", "incomplete"):
                scalar_only = len(rest) == 1 and rest[0] in ("status", "reason", "requested")
                if not (track_status == "not_run" and scalar_only):
                    raise BindingError(
                        f"Line {line}: track {traversed[2]!r} has status={track_status!r} "
                        f"(reason={cur.get('reason')!r}); no measurement may be cited from a "
                        f"track that was not run"
                    )

        if selector is not None:
            if not isinstance(cur, list):
                raise BindingError(
                    f"Line {line}: selector [{selector}] applied to non-list at {'.'.join(traversed)}"
                )
            clauses = [
                (k.strip(), v.strip())
                for k, v in (c.split("=", 1) for c in selector.split(","))
            ]
            matches = [
                item
                for item in cur
                if all(_item_matches_clause(item, k, v) for k, v in clauses)
            ]
            if len(matches) == 0:
                raise BindingError(
                    f"Line {line}: selector [{selector}] matched 0 entries at {'.'.join(traversed)}"
                )
            if len(matches) > 1:
                raise BindingError(
                    f"Line {line}: selector [{selector}] is ambiguous ({len(matches)} matches) "
                    f"at {'.'.join(traversed)}"
                )
            cur = matches[0]
            traversed[-1] = f"{field}[{selector}]"

            # A group whose AIOS arm left healthy branches undone reports its
            # rates and duplicate counts; neither arm's latency nor the paired
            # statistics are a result there, whatever branch cites them.
            unverified = context.get("_recovery_unverified")
            if (
                traversed[0] == "summary"
                and traversed[1] == "tracks"
                and field == "groups"
                and isinstance(unverified, frozenset)
                and _group_key(traversed[2], cur) in unverified
                and (
                    rest[:1] == ["paired"]
                    or (len(rest) >= 3 and rest[0] == "arms" and rest[2] in RESULT_METRICS)
                )
            ):
                raise BindingError(
                    f"Line {line}: in {traversed[2]} group {json.dumps(cur.get('parameters'), sort_keys=True)} the AIOS arm "
                    f"ran but did not complete its healthy branches (see view.{traversed[2]}.aios.unfinished_work_at), "
                    f"so the latency of either arm and the paired statistics are not a result; cite "
                    f"healthy_branch_rate and duplicate_effects"
                )

            # The group gate. In an incomplete group only the AIOS arm and the
            # group's own facts stay readable; the baseline must be complete.
            if (
                not allow_incomplete_tracks
                and field == "groups"
                and traversed[0] in ("summary", "baseline")
                and traversed[1] == "tracks"
                and isinstance(cur, dict)
                and not _group_complete(cur, context.get("summary"))
            ):
                aios_arm = rest[:2] == ["arms", "aios"]
                # The group's own facts stay readable, parameters at any depth included:
                # a load such as N=32 is a fact of the plan, not a measurement.
                group_fact = rest[:1] == ["parameters"] or (
                    len(rest) <= 1 and (not rest or rest[0] in GROUP_FACT_KEYS)
                )
                if traversed[0] == "baseline" or not (aios_arm or group_fact):
                    if withheld and traversed[0] == "summary":
                        return WITHHELD
                    raise BindingError(
                        f"Line {line}: {traversed[2]} group {json.dumps(cur.get('parameters'), sort_keys=True)} "
                        f"is incomplete (status={cur.get('status')!r}, failed_runs={cur.get('failed_runs')}, "
                        f"pids-limit events={cur.get('failed_with_pids_limit_events')}); the AIOS arm, the "
                        f"group facts and view.{traversed[2]}.<arm> stay readable, but a competitor's numbers "
                        f"and the paired statistics come only from complete groups"
                    )

    if cur is None and not allow_null:
        raise BindingError(f"Line {line}: resolved value is null for {path!r}")
    if isinstance(cur, float) and not math.isfinite(cur):
        raise BindingError(f"Line {line}: resolved float is non-finite ({cur}) for {path!r}")
    return cur


def _group_key(track: str, group: dict[str, Any]) -> tuple[str, str, str]:
    """Identity of a planned group as analyze.py keys it: track, parameters, pair."""
    return (
        track,
        json.dumps(group.get("parameters"), sort_keys=True),
        json.dumps(group.get("pair")),
    )


def _group_complete(group: dict[str, Any], summary: Any) -> bool:
    """A group is citable only when it is measured and both arms hold every planned run.

    The run count is re-checked here instead of trusting the status alone, so a
    summary whose status and arms disagree can never lend a short distribution.
    """
    if group.get("status") != "measured":
        return False
    provenance = summary.get("provenance") if isinstance(summary, dict) else None
    repeats = provenance.get("repeats_abba") if isinstance(provenance, dict) else None
    if isinstance(repeats, bool) or not isinstance(repeats, int):
        return True  # no summary in context: build_track_view checks the baseline's own plan
    arms, pair = group.get("arms"), group.get("pair")
    return isinstance(arms, dict) and isinstance(pair, list) and all(
        isinstance(arms.get(arm), dict) and arms[arm].get("measured_runs") == 2 * repeats for arm in pair
    )


def _require_number(value: Any, label: str, line: int) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BindingError(f"Line {line}: expected number for {label}, got {type(value).__name__} ({value!r})")
    num = float(value)
    if not math.isfinite(num):
        raise BindingError(f"Line {line}: non-finite number {num} for {label}")
    return num


def _require_ci_pair(value: Any, label: str, line: int) -> tuple[float, float]:
    if not isinstance(value, list) or len(value) != 2:
        raise BindingError(f"Line {line}: expected 2-element CI list for {label}, got {value!r}")
    lo = _require_number(value[0], f"{label}[0]", line)
    hi = _require_number(value[1], f"{label}[1]", line)
    return lo, hi


def _parse_digits(fargs: tuple[str, ...], default: int, fname: str, line: int) -> int:
    if not fargs:
        return default
    if len(fargs) != 1:
        raise BindingError(f"Line {line}: filter {fname} accepts at most 1 argument")
    try:
        digits = int(fargs[0])
    except ValueError as exc:
        raise BindingError(f"Line {line}: invalid integer arg {fargs[0]!r} for {fname}") from exc
    if digits < 0 or digits > 8:
        raise BindingError(f"Line {line}: digits {digits} out of range 0..8 for {fname}")
    return digits


def _parse_sha_prefix(fargs: tuple[str, ...], line: int) -> int:
    if not fargs:
        return 12
    if len(fargs) != 1:
        raise BindingError(f"Line {line}: filter short_sha accepts at most 1 argument")
    try:
        length = int(fargs[0])
    except ValueError as exc:
        raise BindingError(f"Line {line}: invalid integer arg {fargs[0]!r} for short_sha") from exc
    if length < 1 or length > MAX_SHA_PREFIX:
        raise BindingError(f"Line {line}: short_sha length {length} out of range 1..{MAX_SHA_PREFIX}")
    return length


def _apply_filter(value: Any, fname: str, fargs: tuple[str, ...], line: int, raw: str) -> Any:
    if fname in ("ns_to_ms", "ns_to_ms_num"):
        d = _parse_digits(fargs, 2, fname, line)
        v = _require_number(value, raw, line) / 1e6
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} ms"
    if fname in ("ns_to_us", "ns_to_us_num"):
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line) / 1e3
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} us"
    if fname in ("us_to_ms", "us_to_ms_num"):
        d = _parse_digits(fargs, 2, fname, line)
        v = _require_number(value, raw, line) / 1e3
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} ms"
    if fname in ("bytes_to_mib", "bytes_to_mib_num"):
        d = _parse_digits(fargs, 2, fname, line)
        v = _require_number(value, raw, line) / (1024.0 * 1024.0)
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} MiB"
    if fname in ("bytes_to_kib", "bytes_to_kib_num"):
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line) / 1024.0
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} KiB"
    if fname in ("bytes_to_gib", "bytes_to_gib_num"):
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line) / (1024.0**3)
        return f"{v:.{d}f}" if fname.endswith("_num") else f"{v:.{d}f} GiB"
    if fname in ("ci_ns_to_ms", "ci_ns_to_ms_num"):
        d = _parse_digits(fargs, 2, fname, line)
        lo, hi = _require_ci_pair(value, raw, line)
        body = f"[{lo / 1e6:.{d}f}, {hi / 1e6:.{d}f}]"
        return body if fname.endswith("_num") else f"{body} ms"
    if fname in ("ci_bytes_to_mib", "ci_bytes_to_mib_num"):
        d = _parse_digits(fargs, 2, fname, line)
        lo, hi = _require_ci_pair(value, raw, line)
        scale = 1024.0 * 1024.0
        body = f"[{lo / scale:.{d}f}, {hi / scale:.{d}f}]"
        return body if fname.endswith("_num") else f"{body} MiB"
    if fname == "ci_fixed":
        d = _parse_digits(fargs, 2, fname, line)
        lo, hi = _require_ci_pair(value, raw, line)
        return f"[{lo:.{d}f}, {hi:.{d}f}]"
    if fname == "ci_pct":
        d = _parse_digits(fargs, 1, fname, line)
        lo, hi = _require_ci_pair(value, raw, line)
        return f"[{lo * 100.0:.{d}f}%, {hi * 100.0:.{d}f}%]"
    if fname == "pct":
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line) * 100.0
        return f"{v:.{d}f}%"
    if fname == "signed_pct":
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line) * 100.0
        return f"{v:+.{d}f}%"
    if fname == "raw_pct":
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line)
        return f"{v:.{d}f}%"
    if fname == "x":
        d = _parse_digits(fargs, 1, fname, line)
        v = _require_number(value, raw, line)
        return f"{v:.{d}f}×"
    if fname == "fixed":
        d = _parse_digits(fargs, 2, fname, line)
        v = _require_number(value, raw, line)
        return f"{v:.{d}f}"
    if fname == "int":
        v = _require_number(value, raw, line)
        return str(int(round(v)))
    if fname == "comma_int":
        v = _require_number(value, raw, line)
        return f"{int(round(v)):,}"
    if fname == "pval":
        v = _require_number(value, raw, line)
        if v < 1e-4:
            return "< 1e-4"
        return f"{v:.4f}"
    if fname == "short_sha":
        text = str(value).strip()
        if not text:
            raise BindingError(f"Line {line}: empty hash string for {raw}")
        return text[: _parse_sha_prefix(fargs, line)]
    if fname == "str":
        if isinstance(value, bool):
            return "PASS" if value else "FAIL"
        text = str(value).strip()
        if not text:
            raise BindingError(f"Line {line}: empty string for {raw}")
        return text
    if fname == "expect":
        if len(fargs) != 1 or not fargs[0]:
            raise BindingError(f"Line {line}: filter expect() requires exactly 1 literal argument")
        if not _matches_selector_value(value, fargs[0]):
            raise BindingError(
                f"Line {line}: evidence precondition failed for {{{{{raw}}}}}: "
                f"expected {fargs[0]!r}, evidence reports {value!r}"
            )
        return str(value).strip()
    if fname == "count":
        if isinstance(value, (dict, list)):
            return str(len(value))
        raise BindingError(f"Line {line}: count() needs a JSON array or object for {raw}")
    if fname == "count_passed":
        items = list(value.values()) if isinstance(value, dict) else value if isinstance(value, list) else None
        if items is None or not all(
            isinstance(item, dict) and isinstance(item.get("passed"), bool) for item in items
        ):
            raise BindingError(
                f"Line {line}: count_passed() needs gate rows carrying a boolean 'passed' for {raw}"
            )
        return str(sum(1 for item in items if item["passed"]))
    if fname == "join":
        if not isinstance(value, list) or not all(
            isinstance(item, (str, int, float)) and not isinstance(item, bool) for item in value
        ):
            raise BindingError(f"Line {line}: join() needs a JSON array of scalars for {raw}")
        if not value:
            raise BindingError(f"Line {line}: join() received an empty array for {raw}")
        return ", ".join(str(item) for item in value)
    if fname == "first":
        if isinstance(value, list) and value:
            return str(value[0])
        raise BindingError(f"Line {line}: first() needs a non-empty JSON array for {raw}")
    if fname == "json":
        # Literal JSON spelling (true / false / numbers / a list), for flags whose
        # PASS/FAIL rendering would read as a verdict rather than a recorded value.
        if isinstance(value, (dict, list)) or value is None or not isinstance(value, (bool, int, float, str)):
            raise BindingError(f"Line {line}: json() needs a JSON scalar or array for {raw}")
        return json.dumps(value, ensure_ascii=False)
    raise BindingError(f"Line {line}: unsupported filter {fname!r}")


def _fallback_text(spec: tuple[str, tuple[str, ...]], fname: str, line: int) -> str:
    """A fallback filter takes exactly one text argument, and that text never carries a digit."""
    if len(spec[1]) != 1 or not spec[1][0]:
        raise BindingError(f"Line {line}: filter {fname}() requires exactly 1 text argument")
    if any(character.isdigit() for character in spec[1][0]):
        raise BindingError(
            f"Line {line}: filter {fname}() text must not carry digits ({spec[1][0]!r}); "
            f"quantities come from evidence only"
        )
    return spec[1][0]


def _cited_group_readings(expr: str) -> list[tuple[str, str | None, bool]]:
    """(track, comparator, is_paired) for every comparator reading of a group cited in expr.

    A paired citation names no arm; its comparator is read from the selector's
    pair clause, and is None when the selector does not carry one.
    """
    found: list[tuple[str, str | None, bool]] = []
    for match in GROUP_CITATION_RE.finditer(expr):
        arm, paired = match.group("arm"), match.group("paired") is not None
        if arm == "aios":
            continue
        if arm is None:
            clause = re.search(r"(?:^|,)\s*pair=aios\+([a-z]+)\s*(?:,|$)", match.group("selector"))
            arm = clause.group(1) if clause else None
        found.append((match.group("track"), arm, paired))
    return found


def evaluate_placeholder(
    parsed: ParsedPlaceholder,
    context: dict[str, Any],
    *,
    allow_incomplete_tracks: bool = False,
) -> str:
    func_match = FUNC_CALL_RE.match(parsed.expr)
    # Fallback filters lead the chain: each may hand over to the next, and none
    # may follow a formatting filter.
    leading = 0
    for fname, _ in parsed.filters:
        if fname not in FALLBACK_FILTERS:
            break
        leading += 1
    for position, (fname, _) in enumerate(parsed.filters):
        if fname in FALLBACK_FILTERS and position >= leading:
            raise BindingError(
                f"Line {parsed.line}: filter {fname}() must come first, before any formatting filter"
            )

    def head(name: str) -> tuple[str, tuple[str, ...]] | None:
        return next((spec for spec in parsed.filters[:leading] if spec[0] == name), None)

    none_as, unset_as, withheld_as = head("none_as"), head("unset_as"), head("withheld_as")
    func_args = _split_top_level(func_match.group(2), ",") if func_match else []
    for fname, spec in (("none_as", none_as), ("unset_as", unset_as), ("withheld_as", withheld_as)):
        if spec is not None:
            _fallback_text(spec, fname, parsed.line)
    if withheld_as is not None:
        withheld_args = [
            argument.strip()
            for argument in (func_args or [])
            if (argument_match := WITHHELD_PATH_RE.match(argument.strip())) is not None
            and argument_match.group("arm") != "aios"
        ]
        if func_match:
            if not withheld_args:
                raise BindingError(
                    f"Line {parsed.line}: withheld_as() on {func_match.group(1)}() needs a comparator's reading "
                    f"among its arguments, not for {parsed.expr!r}"
                )
        else:
            withheld_match = WITHHELD_PATH_RE.match(parsed.expr.strip())
            if withheld_match is None or withheld_match.group("arm") == "aios":
                raise BindingError(
                    f"Line {parsed.line}: withheld_as() is defined only for a comparator's reading or the paired "
                    f"statistics inside summary.tracks.<track>.groups[...], not for {parsed.expr!r}"
                )
    if unset_as is not None:
        # run_all.py declares a scope statement per track it chooses to describe;
        # a track without one renders the given text instead of failing. The same
        # holds for the highest complete load of a competitor that never completed.
        scope_match = UNSET_SCOPE_PATH_RE.match(parsed.expr.strip())
        unset_ok = (scope_match is not None and scope_match.group(1) in TRACKS) or bool(
            UNSET_HIGHEST_RE.match(parsed.expr.strip())
        )
        if func_match or not unset_ok:
            raise BindingError(
                f"Line {parsed.line}: unset_as() is defined only for summary.provenance.scope_limits.<track> "
                f"and view.<track>.<arm>.highest_complete, not for {parsed.expr!r}"
            )
        if len(unset_as[1]) != 1 or not unset_as[1][0]:
            raise BindingError(f"Line {parsed.line}: filter unset_as() requires exactly 1 text argument")
    if none_as is not None:
        # The template cites a statistic of the metric (…jain_index.median); the
        # metric itself is the nullable node.
        parts = _split_top_level(parsed.expr, ".")
        parent = parts[-2] if len(parts) >= 2 else ""
        if func_match or not (
            parent in CONTRACT_NULLABLE_METRICS or parts[-1] in CONTRACT_NULLABLE_LEAVES
        ):
            raise BindingError(
                f"Line {parsed.line}: none_as() is defined only for a contract-nullable metric "
                f"({sorted(CONTRACT_NULLABLE_METRICS)}) or field ({sorted(CONTRACT_NULLABLE_LEAVES)}), "
                f"not for {parsed.expr!r}"
            )
        if len(none_as[1]) != 1 or not none_as[1][0]:
            raise BindingError(f"Line {parsed.line}: filter none_as() requires exactly 1 text argument")
    if func_match:
        fname, raw_args = func_match.group(1), func_match.group(2)
        operands: list[float] = []
        for argument in _split_top_level(raw_args, ","):
            # A ratio over a comparator's reading is withheld with that reading.
            withholdable = withheld_as is not None and argument.strip() in withheld_args
            value = _resolve_path(
                argument,
                context,
                parsed.line,
                allow_incomplete_tracks=allow_incomplete_tracks,
                withheld=withholdable,
            )
            if value is WITHHELD:
                return withheld_as[1][0]
            operands.append(_require_number(value, argument, parsed.line))
        val_a, val_b = operands
        if fname == "ratio":
            if val_b == 0.0:
                raise BindingError(f"Line {parsed.line}: division by zero in {parsed.expr}")
            result: Any = val_a / val_b
        elif fname == "reduction_pct":
            if val_a == 0.0:
                raise BindingError(f"Line {parsed.line}: zero baseline in {parsed.expr}")
            result = ((val_a - val_b) / val_a) * 100.0
        elif fname == "delta_pct":
            if val_a == 0.0:
                raise BindingError(f"Line {parsed.line}: zero baseline in {parsed.expr}")
            result = (val_b - val_a) / val_a
        else:
            raise BindingError(f"Line {parsed.line}: unsupported function {fname!r}")
    else:
        if unset_as is not None and scope_match is not None:
            summary_row: Any = context.get("summary")
            scope = summary_row.get("provenance", {}).get("scope_limits") if isinstance(summary_row, dict) else None
            statement = scope.get(UNSET_SCOPE_PATH_RE.match(parsed.expr.strip()).group(1)) if isinstance(scope, dict) else None
            result = None if statement is None else str(statement)
        else:
            result = _resolve_path(
                parsed.expr,
                context,
                parsed.line,
                allow_incomplete_tracks=allow_incomplete_tracks,
                # unset_as reaches here only for view.<track>.<arm>.highest_complete.
                allow_null=none_as is not None or unset_as is not None,
                withheld=withheld_as is not None,
            )

    for fname, fargs in parsed.filters:
        if fname in FALLBACK_FILTERS:
            if result is None or result is WITHHELD:
                return fargs[0]
            continue
        result = _apply_filter(result, fname, fargs, parsed.line, parsed.raw)

    if isinstance(result, (dict, list)):
        raise BindingError(
            f"Line {parsed.line}: {{{{{parsed.raw}}}}} resolves to a compound value; "
            f"cite a field or apply count()/count_passed()/join()"
        )
    rendered = str(result)
    if not rendered or "{{" in rendered or "}}" in rendered:
        raise BindingError(
            f"Line {parsed.line}: invalid rendered output {rendered!r} for {{{{{parsed.raw}}}}}"
        )
    return rendered


def validate_loaded_json(name: str, payload: Any, expected_schema: str) -> None:
    if not isinstance(payload, dict):
        raise BindingError(f"{name}: expected top-level JSON object")
    schema = payload.get("schema")
    if schema != expected_schema:
        raise BindingError(f"{name}: schema mismatch: expected {expected_schema!r}, got {schema!r}")


def _require_mapping(value: Any, label: str, keys: tuple[str, ...], *, allow_null: tuple[str, ...] = ()) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise BindingError(f"{label}: expected a JSON object, got {type(value).__name__}")
    missing = [key for key in keys if key not in value]
    if missing:
        raise BindingError(f"{label}: missing key(s) {missing}")
    for key in keys:
        if key not in allow_null and value[key] is None:
            raise BindingError(f"{label}.{key}: must not be null")
    return value


def _require_hex(value: Any, label: str, length: int) -> str:
    text = value if isinstance(value, str) else ""
    pattern = HEX40_RE if length == 40 else HEX64_RE
    if not pattern.match(text):
        raise BindingError(f"{label}: expected a {length}-hex digest, got {value!r}")
    return text


def validate_summary_structure(name: str, payload: dict[str, Any], *, current_contract: bool) -> None:
    """Check the key layout written by analyze.py; unknown extra keys are tolerated."""
    _require_mapping(
        payload,
        name,
        SUMMARY_TOP_KEYS,
        allow_null=("kpi_gate_verdict", "vs_baseline_v0"),
    )
    if not isinstance(payload["provenance"], dict):
        raise BindingError(f"{name}.provenance: expected a JSON object")
    _require_mapping(payload["tracks"], f"{name}.tracks", TRACKS)
    for track, row in payload["tracks"].items():
        _require_mapping(row, f"{name}.tracks.{track}", TRACK_KEYS, allow_null=("reason",))
        if row["status"] not in ("measured", "incomplete", "not_run"):
            raise BindingError(f"{name}.tracks.{track}.status: unknown value {row['status']!r}")
        if not isinstance(row["groups"], list):
            raise BindingError(f"{name}.tracks.{track}.groups: expected a JSON array")
        keys = GROUP_KEYS + (GROUP_COUNTER_KEYS if current_contract else ())
        for index, group in enumerate(row["groups"]):
            label = f"{name}.tracks.{track}.groups[{index}]"
            _require_mapping(group, label, keys)
            if group["status"] not in ("measured", "incomplete"):
                raise BindingError(f"{label}.status: unknown value {group['status']!r}")
            # A group without paired blocks carries a null difference; citing it still fails.
            _require_mapping(
                group["paired"],
                f"{label}.paired",
                PAIRED_KEYS,
                allow_null=("wilcoxon_p", "median_difference_ns"),
            )
            if not isinstance(group["arms"], dict):
                raise BindingError(f"{label}.arms: expected a JSON object")
            for arm, metrics in group["arms"].items():
                _require_mapping(metrics, f"{label}.arms.{arm}", ("measured_runs",))
                for metric, sample in metrics.items():
                    if isinstance(sample, dict):
                        dist = f"{label}.arms.{arm}.{metric}"
                        _require_mapping(sample, dist, DISTRIBUTION_KEYS)
                        _require_ci_pair(sample["bootstrap_median_ci95"], f"{dist}.bootstrap_median_ci95", 0)


def _as_count(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BindingError(f"{label}: expected a non-negative integer, got {value!r}")
    return value


def _density_text(track: str, values: list[Any]) -> str:
    """How the report names the groups of a track: 'N=16、32', 'F5' or '并发 8'."""
    prefix = {"B1": "N=", "B4": "N="}.get(track)
    if track == "B5A":
        prefix = "并发 "
    return (prefix or "") + "、".join(str(value) for value in values)


def _density_label(track: str, parameters: Any, where: str, problems: list[str]) -> Any:
    """The value that names a group's load: the scaling parameter of its track.

    B5B has no scaling-parameter contract (the offline runner does not implement
    the paid track), so its groups are named by their parameters instead.
    """
    if not isinstance(parameters, dict):
        problems.append(f"{where}: parameters must be a JSON object")
        return None
    key = DENSITY_KEYS.get(track)
    if key is None:
        if not parameters:
            return None
        return ", ".join(f"{name}={value}" for name, value in sorted(parameters.items()))
    if key not in parameters:
        problems.append(f"{where}: parameters lack the scaling key {key!r}")
    return parameters.get(key)


def _is_number(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _incomplete_where(track: str, incomplete: list[Any], complete: list[Any]) -> str:
    """'N≥16' when every group at or above one load failed, else the explicit list.

    A threshold is stated only when the evidence carries it: at least two failed
    groups, all loads numeric, and every completed group below the lowest failed
    one. Otherwise the failed groups are named one by one.
    """
    if (
        len(incomplete) >= 2
        and all(_is_number(value) for value in incomplete)
        and all(_is_number(value) for value in complete)
    ):
        lowest = min(incomplete)
        prefix = {"B1": "N≥", "B4": "N≥", "B5A": "并发≥"}.get(track)
        if prefix is not None and all(value < lowest for value in complete):
            return f"{prefix}{lowest}"
    return _density_text(track, incomplete)


def _quota_text(ceiling: Any) -> str:
    return f"`pids.max`（{ceiling}）" if isinstance(ceiling, int) else "`pids.max`"


def _ceiling_clause(failed: int, pids: int, oom: int, quota: str) -> str:
    """What the failed runs of one group recorded, from that group's counters.

    The caller has established that one counter covers every failed run, so
    'each failed run recorded …' is exactly what the counters say.
    """
    if oom == failed:
        if pids == failed:
            return f"每次均记录到内存上限 OOM 击杀与进程数配额 {quota}的触顶事件"
        if pids:
            return f"每次均记录到内存上限 OOM 击杀，其中 {pids} 次同时记录到进程数配额 {quota}的触顶事件"
        return f"每次均记录到内存上限 OOM 击杀，均未记录到进程数配额 {quota}的触顶事件"
    if oom:
        return f"每次均记录到进程数配额 {quota}的触顶事件，其中 {oom} 次同时记录到内存上限 OOM 击杀"
    return f"每次均记录到进程数配额 {quota}的触顶事件"


def _arm_notes(track: str, arm: str, row: dict[str, Any], ceiling: Any) -> tuple[str, str]:
    """(brief, note) for a competitor that did not finish every planned group.

    Every number and every group name comes from the summary. The wording names
    `pids.max`, the memory ceiling, or both only when every failed run of that
    arm carries the matching event, and it says exactly that: the event was
    recorded on each failed run. The cause of a failure is the evaluator's to
    establish, not the report's.
    """
    label = ARM_LABELS.get(arm, arm)
    at = _density_text(track, row["incomplete_at"])
    count, failed = row["incomplete_groups"], row["failed_runs"]
    if row["status"] == ARM_CAPPED:
        quota = _quota_text(ceiling)
        if not any(group["failed_with_oom_kill"] for group in row["groups"]):
            # Every failed run hit the process quota and nothing else was recorded.
            if row["highest_complete"] is None:
                return (
                    f"{label} 的全部 {count} 个组（{failed} 次失败运行）记录到 `pids.max` 触顶",
                    f"{label} 的 {count} 个计划组（{at}）共 {failed} 次失败运行，每次均记录到进程数配额 {quota}的触顶事件，"
                    f"因此本报告不给出 {label} 在该赛道的任何读数",
                )
            highest = _density_text(track, [row["highest_complete"]])
            events = f"每次均记录到进程数配额 {quota}的触顶事件"
            if count == 1:
                return (
                    f"{label} 在 {at} 的 1 个组（{failed} 次失败运行）记录到 `pids.max` 触顶",
                    f"{label} 在 {at} 的这个组有 {failed} 次失败运行，{events}，"
                    f"该组不给出 {label} 的读数；其最高的完整组为 {highest}",
                )
            if row["where"] != at:
                return (
                    f"{label} 自 {row['where']} 起 {count} 个组（{failed} 次失败运行）记录到 `pids.max` 触顶",
                    f"{label} 自 {row['where']} 起的 {count} 个组（{at}）共有 {failed} 次失败运行，{events}，"
                    f"这些组不给出 {label} 的读数；其最高的完整组为 {highest}",
                )
            return (
                f"{label} 在 {at} 的 {count} 个组（{failed} 次失败运行）记录到 `pids.max` 触顶",
                f"{label} 在 {at} 的 {count} 个组共有 {failed} 次失败运行，{events}，"
                f"这些组不给出 {label} 的读数；其最高的完整组为 {highest}",
            )
        # The memory ceiling is in play as well, so each group is stated by itself.
        touched = "每次均记录到内存上限 OOM 击杀或 `pids.max` 触顶事件"
        clauses = "；".join(
            f"{_density_text(track, [group['at']])} 的 {group['failed_runs']} 次运行"
            f"{_ceiling_clause(group['failed_runs'], group['failed_with_pids_limit_events'], group['failed_with_oom_kill'], quota)}"
            for group in row["groups"]
        )
        kept = "该组" if count == 1 else "这些组"
        if row["highest_complete"] is None:
            return (
                f"{label} 的全部 {count} 个组（{failed} 次失败运行）{touched}",
                f"{label} 的 {count} 个计划组（{at}）共有 {failed} 次失败运行：{clauses}，"
                f"因此本报告不给出 {label} 在该赛道的任何读数",
            )
        highest = _density_text(track, [row["highest_complete"]])
        if count == 1:
            return (
                f"{label} 在 {at} 的 1 个组（{failed} 次失败运行）{touched}",
                f"{label} 在 {at} 的这个组有 {failed} 次失败运行，"
                f"{_ceiling_clause(failed, row['pids_limit_events'], row['oom_kills'], quota)}，"
                f"该组不给出 {label} 的读数；其最高的完整组为 {highest}",
            )
        if row["where"] != at:
            brief = f"{label} 自 {row['where']} 起 {count} 个组（{failed} 次失败运行）{touched}"
            head = f"{label} 自 {row['where']} 起的 {count} 个组（{at}）"
        else:
            brief = f"{label} 在 {at} 的 {count} 个组（{failed} 次失败运行）{touched}"
            head = f"{label} 在 {at} 的 {count} 个组"
        return (
            brief,
            f"{head}共有 {failed} 次失败运行：{clauses}。"
            f"{kept}不给出 {label} 的读数；其最高的完整组为 {highest}",
        )
    groups_text = "这 1 个组" if count == 1 else f"{count} 个组"
    kept = "该组" if count == 1 else "这些组"
    return (
        f"{label} 在 {at} 的{groups_text}有 {failed} 次失败运行（原因未完全归类）",
        f"{label} 在 {at} 的{groups_text}共有 {failed} 次失败运行（配额事件 {row['pids_limit_events']}、"
        f"OOM {row['oom_kills']}、超时 {row['timed_out_runs']}），原因未完全归类，"
        f"{kept}不给出 {label} 的读数",
    )


def _view_metrics(arm: dict[str, Any]) -> dict[str, Any]:
    def stat(metric: str, key: str) -> Any:
        block = arm.get(metric)
        return block.get(key) if isinstance(block, dict) else None

    return {
        "pss_median": stat("pss_bytes", "median"),
        "restart_p95": stat("restart_to_verified_work_ns", "p95"),
        "latency_median": stat("latency_ns", "median"),
    }


# What a raw sample record of runs.jsonl must carry to be replayed.
RAW_RECORD_KEYS = (
    "run_id", "track", "parameters", "pair", "arm", "repeat", "position", "warmup",
    "status", "timed_out", "cgroup_v2",
)


def _replay_runs(
    summary: dict[str, Any], records: list[Any], *, strict: bool
) -> dict[tuple[str, str, str], dict[str, Any]]:
    """Count runs.jsonl group by group, the way analyze.py grouped it.

    With ``strict`` the counts must also agree with what the summary states for
    every group, so a summary that drifted from its raw samples is refused.
    ``aios_undone`` counts the AIOS arm's measured samples that left healthy
    branches uncompleted; it exists only where the records carry that contract.
    """
    provenance = summary["provenance"]
    repeats = _as_count(provenance.get("repeats_abba"), "summary.provenance.repeats_abba")
    warmup = _as_count(provenance.get("warmup_abba"), "summary.provenance.warmup_abba")
    planned = provenance.get("planned_groups")
    if not isinstance(planned, dict):
        raise BindingError(
            "summary.provenance.planned_groups: expected the per-track plan counts written by run_all.py"
        )
    groups = sum(_as_count(count, f"summary.provenance.planned_groups.{track}") for track, count in planned.items())
    scheduled = groups * (repeats + warmup) * 4  # four runs per ABBA block: A, B, B, A
    if len(records) != scheduled:
        raise BindingError(
            f"runs.jsonl holds {len(records)} records; the plan schedules {scheduled} "
            f"({groups} groups x ({repeats} measured + {warmup} warm-up blocks) x 4 runs)"
        )
    stats: dict[tuple[str, str, str], dict[str, Any]] = {}
    for record in records:
        _require_mapping(record, "runs.jsonl record", RAW_RECORD_KEYS)
        if record["warmup"]:
            continue
        key = (record["track"], json.dumps(record["parameters"], sort_keys=True), json.dumps(record["pair"]))
        entry = stats.setdefault(
            key,
            {"measured": Counter(), "failed": 0, "pids": 0, "oom": 0, "ceiling": 0, "timeouts": 0, "healthy": False, "aios_undone": 0},
        )
        if record["status"] == "measured":
            entry["measured"][record["arm"]] += 1
            if record["arm"] == "aios" and "healthy_branches_total" in record:
                entry["healthy"] = True
                if record["healthy_branches_completed"] < record["healthy_branches_total"]:
                    entry["aios_undone"] += 1
            continue
        cgroup = record["cgroup_v2"] if isinstance(record["cgroup_v2"], dict) else {}
        pids_events = cgroup.get("pids_events") if isinstance(cgroup.get("pids_events"), dict) else {}
        memory_events = cgroup.get("memory_events") if isinstance(cgroup.get("memory_events"), dict) else {}
        hit_pids = pids_events.get("max", 0) > 0
        hit_memory = memory_events.get("oom_kill", 0) > 0
        entry["failed"] += 1
        entry["pids"] += hit_pids
        entry["oom"] += hit_memory
        entry["ceiling"] += hit_pids or hit_memory
        entry["timeouts"] += bool(record["timed_out"])

    if not strict:
        return stats
    listed = set()
    for track, row in summary["tracks"].items():
        for group in row.get("groups") or []:
            key = _group_key(track, group)
            listed.add(key)
            entry = stats.get(key)
            if entry is None:
                raise BindingError(
                    f"runs.jsonl holds no measured sample of {track} group "
                    f"{json.dumps(group.get('parameters'), sort_keys=True)} {group.get('pair')}"
                )
            where = f"{track} group {json.dumps(group.get('parameters'), sort_keys=True)} {group.get('pair')}"
            for arm in group["pair"]:
                if entry["measured"][arm] != group["arms"][arm]["measured_runs"]:
                    raise BindingError(
                        f"{where}: runs.jsonl holds {entry['measured'][arm]} measured {arm} samples, "
                        f"the summary states {group['arms'][arm]['measured_runs']}"
                    )
            stated = (
                group["failed_runs"], group["failed_with_pids_limit_events"],
                group["failed_with_oom_kill"], group["timed_out_runs"],
            )
            found = (entry["failed"], entry["pids"], entry["oom"], entry["timeouts"])
            if stated != found:
                raise BindingError(
                    f"{where}: failure counters (failed, pids-limit, OOM-killed, timed out) are {found} "
                    f"in runs.jsonl but {stated} in the summary"
                )
    stray = sorted(set(stats) - listed)
    if stray:
        raise BindingError(f"runs.jsonl holds samples of groups the summary does not list: {stray[:3]}")
    return stats


def _ceiling_covers(failed: int, pids: int, oom: int, exact: int | None) -> bool:
    """Whether every failed run of a group recorded a resource-ceiling event.

    From the group counters alone that is proven only when one counter covers
    all failed runs (a run may carry both events, so two partial counters never
    add up to a proof); replayed raw records give the exact count instead.
    """
    if failed <= 0:
        return False
    if exact is not None:
        return exact == failed
    return pids == failed or oom == failed


def _left_work_undone(rate: Any, replayed: dict[str, Any] | None) -> bool:
    """Whether a B3 group's AIOS arm left healthy branches uncompleted.

    Raw samples settle it run by run; from the summary alone the median rate is
    what the evidence states.
    """
    if replayed is not None and replayed["healthy"]:
        return replayed["aios_undone"] > 0
    median = rate.get("median") if isinstance(rate, dict) else None
    if isinstance(median, bool) or not isinstance(median, (int, float)):
        return False
    return median < 1.0


def build_track_view(
    summary: dict[str, Any] | None,
    *,
    lenient: bool = False,
    replays: dict[tuple[str, str, str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Check track integrity and derive the facts the report may state about it.

    The AIOS arm must be complete in every planned group of every required track:
    one missing or failed AIOS run refuses the render. A competitor may fail to
    finish a group; the failure is classified from the group counters (every
    failed run carries a pids-limit event or an OOM kill, or not) and disclosed
    through the view. B5B may stay unrun only when it was neither requested nor
    planned. For B3 the view also says whether the AIOS arm completed every
    healthy branch it was to finish; where it did not, the group's latency and
    paired statistics are withheld by the resolver.
    """
    if summary is None:
        return {}
    provenance = summary["provenance"]
    planned = provenance.get("planned_groups")
    if not isinstance(planned, dict):
        raise BindingError(
            "summary.provenance.planned_groups: expected the per-track plan counts written by run_all.py"
        )
    repeats = _as_count(provenance.get("repeats_abba"), "summary.provenance.repeats_abba")
    expected_runs = 2 * repeats  # every ABBA block measures each arm twice
    ceiling = provenance.get("sample_pids_ceiling")
    view: dict[str, Any] = {}

    for track in TRACKS:
        row = summary["tracks"][track]
        status, reason = row.get("status"), row.get("reason")
        groups = row.get("groups") or []
        planned_count = _as_count(planned.get(track, 0), f"summary.provenance.planned_groups.{track}")

        if status == "not_run":
            unrequested = (
                track == OPTIONAL_TRACK
                and row.get("requested") is False
                and planned_count == 0
                and not groups
                and reason == NOT_RUN_REASONS[track]
            )
            if not unrequested and not lenient:
                raise BindingError(
                    f"track {track} was not run (reason={reason!r}, requested={row.get('requested')!r}, "
                    f"planned_groups={planned_count}); only {OPTIONAL_TRACK} may stay unrun, and only when it "
                    f"was neither requested nor planned"
                )
            view[track] = {"status": "not_run", "planned_groups": planned_count, "groups": 0}
            continue

        problems: list[str] = []
        if status not in ("measured", "incomplete"):
            problems.append(f"status={status!r}")
        if not groups:
            problems.append("no group was produced")
        if track in REQUIRED_TRACKS and track not in planned:
            problems.append("provenance.planned_groups has no entry for it")
        if planned_count and len(groups) != planned_count:
            problems.append(f"{len(groups)} groups were produced but {planned_count} were planned")
        all_measured = all(isinstance(group, dict) and group.get("status") == "measured" for group in groups)
        expected_status = "measured" if all_measured and len(groups) == planned.get(track, len(groups)) else "incomplete"
        if status != expected_status:
            problems.append(f"status={status!r} disagrees with its groups (expected {expected_status!r})")

        aios_complete = 0
        aios_undone: list[Any] = []  # load labels of groups whose AIOS arm left healthy branches uncompleted
        healthy_contract = False
        arms: dict[str, dict[str, Any]] = {}
        for group in groups:
            where = f"{track} group {json.dumps(group.get('parameters'), sort_keys=True)}"
            pair = group.get("pair")
            if not (isinstance(pair, list) and len(pair) == 2 and pair[0] == "aios" and isinstance(pair[1], str)):
                problems.append(f"{where}: pair must be [aios, comparator]")
                continue
            comparator = pair[1]
            arm_rows = group.get("arms")
            if not isinstance(arm_rows, dict) or not all(isinstance(arm_rows.get(arm), dict) for arm in pair):
                problems.append(f"{where}: arms of {pair} are missing")
                continue
            replays_here = replays.get(_group_key(track, group)) if replays else None
            rate = arm_rows["aios"].get("healthy_branch_rate")
            if isinstance(rate, dict):
                healthy_contract = True
                if _left_work_undone(rate, replays_here):
                    aios_undone.append((_density_label(track, group.get("parameters"), where, problems), _group_key(track, group)))
            runs = {
                arm: _as_count(arm_rows[arm].get("measured_runs"), f"{where} arms.{arm}.measured_runs")
                for arm in pair
            }
            deficits = {arm: expected_runs - runs[arm] for arm in pair}
            if any(deficit < 0 for deficit in deficits.values()):
                problems.append(f"{where}: more measured runs than the {expected_runs} planned per arm")
                continue
            failed = _as_count(group.get("failed_runs"), f"{where}.failed_runs")
            counters = {key: _as_count(group.get(key), f"{where}.{key}") for key in GROUP_COUNTER_KEYS}
            paired = group.get("paired") if isinstance(group.get("paired"), dict) else {}
            paired_blocks = _as_count(paired.get("paired_blocks"), f"{where}.paired.paired_blocks")

            if deficits["aios"] != 0:
                problems.append(
                    f"the AIOS arm is incomplete in {where}: {runs['aios']} of {expected_runs} measured runs "
                    f"(failed_runs={failed}); the report refuses any AIOS failure or gap"
                )
            else:
                aios_complete += 1
            missing = sum(deficits.values())
            if missing != failed:
                problems.append(
                    f"{where}: failed_runs={failed} does not account for the {missing} missing measured runs"
                )
            group_status = "measured" if paired_blocks == repeats else "incomplete"
            if group.get("status") != group_status:
                problems.append(
                    f"{where}: status={group.get('status')!r} disagrees with paired_blocks={paired_blocks}"
                )

            entry = arms.setdefault(
                comparator,
                {
                    "complete": [], "incomplete": [], "groups": [],
                    "failed": 0, "pids": 0, "oom": 0, "timeouts": 0, "capped": True,
                },
            )
            density = _density_label(track, group.get("parameters"), where, problems)
            if deficits[comparator] == 0 and group_status == "measured":
                entry["complete"].append((density, group))
                continue
            entry["incomplete"].append(density)
            entry["groups"].append({"at": density, "failed_runs": failed, **counters})
            entry["failed"] += failed
            entry["pids"] += counters["failed_with_pids_limit_events"]
            entry["oom"] += counters["failed_with_oom_kill"]
            entry["timeouts"] += counters["timed_out_runs"]
            exact = replays_here["ceiling"] if replays_here is not None else None
            if not _ceiling_covers(
                failed, counters["failed_with_pids_limit_events"], counters["failed_with_oom_kill"], exact
            ):
                entry["capped"] = False

        if problems and not lenient:
            more = f" (+{len(problems) - 6} more)" if len(problems) > 6 else ""
            raise BindingError(
                f"Track integrity refused for {track}: " + "; ".join(problems[:6]) + more
            )

        track_view: dict[str, Any] = {
            "status": status,
            "planned_groups": planned_count or len(groups),
            "groups": len(groups),
            "aios": {"complete_groups": aios_complete, "expected_runs": expected_runs},
            "competitor_incomplete_groups": sum(len(entry["incomplete"]) for entry in arms.values()),
            "competitor_capped_groups": sum(len(entry["incomplete"]) for entry in arms.values() if entry["capped"]),
        }
        if healthy_contract:
            # The groups named here yield no latency and no paired statistic. The
            # count is per group; the labels are named once each.
            labels: list[Any] = []
            for label, _ in aios_undone:
                if label not in labels:
                    labels.append(label)
            track_view["recovery_status"] = RECOVERY_UNVERIFIED if aios_undone else RECOVERY_VERIFIED
            track_view["aios"]["unfinished_work_groups"] = len(aios_undone)
            track_view["aios"]["unfinished_work_at"] = labels
        for comparator, entry in arms.items():
            arm_status = (
                ARM_COMPLETE
                if not entry["incomplete"]
                else ARM_CAPPED
                if entry["capped"]
                else ARM_INCOMPLETE
            )
            densities = [density for density, _ in entry["complete"]]
            arm_view: dict[str, Any] = {
                "status": arm_status,
                "complete_groups": len(entry["complete"]),
                "incomplete_groups": len(entry["incomplete"]),
                "failed_runs": entry["failed"],
                "pids_limit_events": entry["pids"],
                "oom_kills": entry["oom"],
                "timed_out_runs": entry["timeouts"],
                "incomplete_at": list(entry["incomplete"]),
                "highest_complete": (
                    max(densities) if densities and all(_is_number(item) for item in densities) else None
                ),
            }
            if arm_status != ARM_COMPLETE:
                arm_view["where"] = _incomplete_where(track, entry["incomplete"], densities)
                arm_view["brief"], arm_view["note"] = _arm_notes(
                    track, comparator, {**arm_view, "groups": entry["groups"]}, ceiling
                )
                if arm_view["highest_complete"] is not None:
                    top = max(entry["complete"], key=lambda item: item[0])[1]
                    arm_view["at_highest_complete"] = {
                        comparator: _view_metrics(top["arms"][comparator]),
                        "aios": _view_metrics(top["arms"]["aios"]),
                    }
            track_view[comparator] = arm_view
        view[track] = track_view
    return view


def validate_qa_structure(name: str, payload: dict[str, Any]) -> None:
    """Check the key layout written by tools/FINAL_CHECK_RUST.sh write_summary."""
    _require_mapping(
        payload,
        name,
        QA_TOP_KEYS,
        # The three capability keys and the sandbox probe stay null when a failed
        # run never reached the kernel gate step; validate_platform_binding reports
        # that run first.
        allow_null=(
            "failed_step",
            "failed_reason",
            "capability_profile",
            "degraded_capabilities",
            "landlock_abi",
            "zip_namespace_probe",
        ),
    )
    _require_mapping(payload["git"], f"{name}.git", ("git_commit", "git_branch", "git_dirty", "binding_source"))
    _require_mapping(
        payload["hardware_fingerprint"],
        f"{name}.hardware_fingerprint",
        QA_HARDWARE_KEYS,
        allow_null=(),
    )
    for key in ("manifest", "toolchain", "expectations", "credentials", "workdir"):
        if not isinstance(payload[key], dict):
            raise BindingError(f"{name}.{key}: expected a JSON object")
    if not isinstance(payload["binaries"], list) or not all(isinstance(row, dict) and "name" in row for row in payload["binaries"]):
        raise BindingError(f"{name}.binaries: expected an array of rows carrying 'name'")
    step_keys = ("seq", "id", "title", "status", "exit_code", "seconds", "log")
    if not payload["steps"] or not all(isinstance(step, dict) and all(key in step for key in step_keys) for step in payload["steps"]):
        raise BindingError(f"{name}.steps: expected non-empty step rows carrying {step_keys}")
    _require_mapping(payload["evidence"], f"{name}.evidence", ("N0", "N1", "N2", "N3", "N4", "N5", "N6", "N7"))


def _step_recital(doc: dict[str, Any]) -> str:
    """'`00_preflight` 为 pass、…' from the N7 step rows; nothing is typed."""
    return "、".join(f"`{step['id']}` 为 {step['status']}" for step in doc["steps"])


def _validate_acceptance_package(label: str, doc: dict[str, Any], package: dict[str, Any]) -> None:
    """Tie the files read next to N7 to that N7 by the digests it recorded.

    tools/FINAL_CHECK_RUST.sh stores, per evidence stage, the SHA-256 of the file
    that stage produced, and hashes the N0 fingerprint once more into the hardware
    fingerprint. A file that does not hash to the recorded value is not the file
    this acceptance ran on. The N0 fingerprint must then name the same host,
    kernel, OS and commit as the N7 summary copied out of it.
    """
    for key, stage, relative in (
        ("n3", "N3", N3_STRESS_FILE),
        ("r67", "N5", R67_FEATURES_FILE),
        ("wal", "N6", WAL_FILE),
    ):
        recorded = _require_hex(doc["evidence"][stage].get("sha256"), f"{label}.evidence.{stage}.sha256", 64)
        if package[f"{key}_sha256"] != recorded:
            raise BindingError(
                f"{relative} hashes to {package[f'{key}_sha256'][:12]} but {label}.evidence.{stage}.sha256 "
                f"records {recorded[:12]}; it is not the file this acceptance ran on"
            )
    fingerprint = doc["hardware_fingerprint"]
    n0_digest = _require_hex(package["n0_sha256"], f"{N0_FINGERPRINT_FILE} digest", 64)
    accepted_digest = _require_hex(fingerprint["sha256"], f"{label}.hardware_fingerprint.sha256", 64)
    if accepted_digest != n0_digest or doc["evidence"]["N0"].get("sha256") != n0_digest:
        raise BindingError(
            f"{N0_FINGERPRINT_FILE} hashes to {n0_digest[:12]} but {label} records the N0 fingerprint "
            f"as {accepted_digest[:12]}"
        )
    n0 = package["n0"]
    if n0.get("schema") != FINGERPRINT_SCHEMA:
        raise BindingError(f"{N0_FINGERPRINT_FILE}: expected schema {FINGERPRINT_SCHEMA!r}, got {n0.get('schema')!r}")
    kernel = n0.get("kernel") if isinstance(n0.get("kernel"), dict) else {}
    git = n0.get("git") if isinstance(n0.get("git"), dict) else {}
    release = n0.get("os_release") if isinstance(n0.get("os_release"), dict) else {}
    disagreement = [
        f"{name}: N0 {found!r} vs N7 {accepted!r}"
        for name, found, accepted in (
            ("hostname", n0.get("hostname"), fingerprint["hostname"]),
            ("kernel.release", kernel.get("release"), fingerprint["kernel_release"]),
            ("git.git_commit", git.get("git_commit"), doc["git"]["git_commit"]),
            *[(f"os_release.{key}", release.get(key), fingerprint["os_release"].get(key)) for key in OS_RELEASE_KEYS],
        )
        if found != accepted
    ]
    if disagreement:
        raise BindingError(f"the N0 fingerprint disagrees with the {label} summary on {disagreement}")


def _acceptance_findings(label: str, doc: dict[str, Any], package: dict[str, Any], status: str) -> dict[str, Any]:
    """What the N3, R6.7, WAL and SDK files recorded; the numbers the report may state."""
    n3 = package["n3"]
    gates = n3.get("gates")
    if not isinstance(gates, dict) or not gates or not all(isinstance(value, bool) for value in gates.values()):
        raise BindingError(f"{label}: N3 gates must be a non-empty map of gate name -> boolean")
    missing = [gate for gate in N3_REQUIRED_GATES if gate not in gates]
    if missing:
        raise BindingError(f"{label}: N3 gates lack {missing}; every gate tools/n3_web_stress.py writes is checked")
    failing = sorted(name for name, value in gates.items() if value is False)
    if status == VERDICT_LATENCY_ONLY:
        if n3.get("passed") is not False:
            raise BindingError(
                f"{label}: N3 reports passed={n3.get('passed')!r} although step {N3_SMOKE_STEP!r} failed"
            )
        beyond = [gate for gate in failing if gate != N3_LATENCY_GATE]
        if failing != [N3_LATENCY_GATE]:
            raise BindingError(
                f"{label}: the N3 gates failing are {failing or 'none'}; the narrow rule admits exactly "
                f"{N3_LATENCY_GATE!r} and nothing else"
                + (f" (beyond it: {beyond})" if beyond else "")
            )
    elif n3.get("passed") is not True or failing:
        raise BindingError(
            f"{label}: the acceptance passed although N3 reports passed={n3.get('passed')!r} "
            f"with these gates failing: {failing or 'none'}"
        )

    limit = _require_number(n3.get("read_p95_limit_ms"), f"{label}: N3 read_p95_limit_ms", 0)
    batches = [
        batch
        for batch in n3.get("read_batches") or []
        if isinstance(batch, dict) and batch.get("concurrency_requested") == N3_STRESS_CONCURRENCY
    ]
    if len(batches) != 1:
        raise BindingError(f"{label}: N3 must record exactly one read batch at concurrency {N3_STRESS_CONCURRENCY}")
    batch = batches[0]
    answered, total = batch.get("http_200"), batch.get("sample_count")
    if not (isinstance(answered, int) and isinstance(total, int) and answered == total == N3_STRESS_CONCURRENCY):
        raise BindingError(
            f"{label}: the {N3_STRESS_CONCURRENCY}-concurrency read batch answered HTTP 200 to {answered!r} "
            f"of {total!r} requests; the functional part of N3 must pass"
        )
    if batch.get("error_count") != 0 or batch.get("timeout_count") != 0:
        raise BindingError(
            f"{label}: the {N3_STRESS_CONCURRENCY}-concurrency read batch records error_count="
            f"{batch.get('error_count')!r} and timeout_count={batch.get('timeout_count')!r}"
        )
    latency = batch.get("latency_http_200_ms")
    p95 = _require_number(
        latency.get("p95") if isinstance(latency, dict) else None, f"{label}: N3 read p95", 0
    )
    if status == VERDICT_LATENCY_ONLY and not p95 > limit:
        raise BindingError(
            f"{label}: N3 gate {N3_LATENCY_GATE!r} is false but the recorded p95 {p95} is not above its "
            f"limit {limit}; the failure is not the latency limit"
        )
    breakdown = batch.get("client_timing_breakdown_ms")
    stages: dict[str, float] = {}
    for stage in N3_TIMING_STAGES:
        row = breakdown.get(stage) if isinstance(breakdown, dict) else None
        if not isinstance(row, dict):
            raise BindingError(f"{label}: N3 read batch lacks client_timing_breakdown_ms.{stage}")
        stages[stage] = _require_number(row.get("p95"), f"{label}: N3 client_timing_breakdown_ms.{stage}.p95", 0)
    target = n3.get("target_identity") if isinstance(n3.get("target_identity"), dict) else {}
    stressed = target.get("executable_sha256")
    accepted = {row.get("name"): row.get("sha256") for row in doc["binaries"] if isinstance(row, dict)}
    if stressed is None or stressed != accepted.get("aiosd"):
        raise BindingError(
            f"{label}: N3 stressed an aiosd hashing to {str(stressed)[:12]}, not the accepted binary "
            f"{str(accepted.get('aiosd'))[:12]}"
        )

    r67 = package["r67"]
    if r67.get("schema") != R67_SCHEMA or r67.get("ok") is not True:
        raise BindingError(f"{label}: the R6.7 feature verification reports ok={r67.get('ok')!r}; it must pass")
    wal = package["wal"]
    points = wal.get("points")
    if (
        wal.get("schema") != WAL_SCHEMA
        or wal.get("passed") is not True
        or not isinstance(points, list)
        or not points
        or not all(isinstance(point, dict) and point.get("passed") is True for point in points)
    ):
        raise BindingError(f"{label}: the WAL crash recovery does not report every fault point as passed")
    # tools record the SDK contract as a matrix: passed cells out of expected
    # cells, one row per (entry, query) and backend, plus a standalone aiosd row.
    sdk = package["sdk"]
    sdk_runs = sdk.get("runs")
    cells = [row for run in sdk_runs or [] if isinstance(run, dict) for row in run.get("rows") or []]
    expected, passed = sdk.get("expected"), sdk.get("passed")
    counts = (
        isinstance(expected, int) and not isinstance(expected, bool)
        and isinstance(passed, int) and not isinstance(passed, bool)
        and 0 < passed == expected == len(cells)
    )
    if not (
        counts
        and sdk_runs
        and all(isinstance(run, dict) and run.get("exit_code") == 0 for run in sdk_runs)
        and all(isinstance(row, dict) and row.get("status") == "pass" for row in cells)
    ):
        raise BindingError(
            f"{label}: the SDK contract matrix reports passed={passed!r} of expected={expected!r} over "
            f"{len(cells)} cells; every cell must pass"
        )
    standalone = sdk.get("standalone") if isinstance(sdk.get("standalone"), dict) else {}
    if (
        standalone.get("status") != "pass"
        or standalone.get("exit_code") != 0
        or not all(isinstance(row, dict) and row.get("status") == "pass" for row in standalone.get("rows") or [])
    ):
        raise BindingError(f"{label}: the standalone aiosd SDK row does not report a pass")
    if standalone.get("binary_sha256") != accepted.get("aiosd"):
        raise BindingError(
            f"{label}: the SDK matrix exercised an aiosd hashing to {str(standalone.get('binary_sha256'))[:12]}, "
            f"not the accepted binary {str(accepted.get('aiosd'))[:12]}"
        )
    native = [run.get("extension_sha256") for run in sdk_runs if isinstance(run, dict) and run.get("backend") == "rust"]
    if native != [accepted.get("_aios_native")]:
        raise BindingError(
            f"{label}: the SDK matrix did not load the accepted _aios_native extension "
            f"({str(accepted.get('_aios_native'))[:12]})"
        )
    return {
        "n3_gate": N3_LATENCY_GATE,
        "n3_gates_passed": sum(value is True for value in gates.values()),
        "n3_gates_total": len(gates),
        "n3_limit_ms": limit,
        "n3_p95_ms": p95,
        "n3_connect_write_p95_ms": stages["connect_through_write"],
        "n3_after_write_p95_ms": stages["after_write_through_eof"],
        "n3_read_200": answered,
        "n3_read_total": total,
        "wal_points_passed": sum(1 for point in points if point.get("passed") is True),
        "wal_points_total": len(points),
        "sdk_rows_passed": passed,
        "sdk_rows_total": expected,
        "r67_ok": True,
    }


def _require_latency_only_failure(label: str, doc: dict[str, Any], failed_steps: list[str], unproduced: list[str]) -> None:
    """The shape of a run that stopped at the smoke step and nowhere earlier."""
    if doc["failed_step"] != N3_SMOKE_STEP:
        raise BindingError(
            f"{label}.failed_step is {doc['failed_step']!r}; the only failing step the narrow rule admits "
            f"is {N3_SMOKE_STEP!r}"
        )
    if failed_steps != [N3_SMOKE_STEP]:
        raise BindingError(
            f"{label}.steps contain non-passing step(s) {failed_steps}; every step but {N3_SMOKE_STEP!r} must pass"
        )
    ids = [step["id"] for step in doc["steps"]]
    missing = [step for step in N3_STEPS_BEFORE_SMOKE if step not in ids]
    if missing:
        raise BindingError(
            f"{label}.steps lack {missing}; the narrow rule checks every step before {N3_SMOKE_STEP!r}"
        )
    behind = [stage for stage in unproduced if stage != "N4"]
    if behind:
        raise BindingError(
            f"{label}.evidence stage(s) not produced: {behind}; behind a failed {N3_SMOKE_STEP!r} "
            f"only N4 may be missing"
        )


def acceptance_verdict(
    label: str,
    doc: dict[str, Any],
    *,
    package: dict[str, Any] | None,
    allow_latency_only: bool,
) -> dict[str, Any]:
    """The floor every acceptance document must meet before it may be bound.

    ``passed``: every step passed and every stage was produced.
    ``latency_only_fail``: the run failed on the N3 read-latency gate and on
    nothing else, which is checked file by file from the acceptance package and
    only when the caller asked for the narrow rule. Anything else refuses the
    render. The verdict never turns a failure into a pass: its ``overall`` is
    whatever the N7 summary says.
    """
    if doc["git"]["git_dirty"] is not False:
        raise BindingError(f"{label}.git.git_dirty is not false; acceptance must identify a clean source tree")
    steps = doc["steps"]
    failed_steps = [step["id"] for step in steps if step["status"] != "pass"]
    unproduced = [
        stage for stage in EVIDENCE_STAGES if doc["evidence"][stage].get("status") not in PRODUCED_STATUSES
    ]
    overall = doc["overall"]
    if overall == "PASSED":
        if failed_steps:
            raise BindingError(f"{label}.steps contain non-passing step(s): {failed_steps}")
        if unproduced:
            raise BindingError(f"{label}.evidence stage(s) not produced: {unproduced}")
        status = VERDICT_PASSED
    elif overall == "FAILED" and allow_latency_only:
        if package is None:
            raise BindingError(
                f"{label}: the narrow N3 rule is checked against the acceptance package next to N7 "
                f"({N3_STRESS_FILE}, {R67_FEATURES_FILE}, {WAL_FILE}, {SDK_MATRIX_FILE}, {N0_FINGERPRINT_FILE}); "
                f"none was read"
            )
        _require_latency_only_failure(label, doc, failed_steps, unproduced)
        status = VERDICT_LATENCY_ONLY
    else:
        refusal = f"{label}.overall is {overall!r}; only a PASSED acceptance may be reported"
        if overall == "FAILED":
            refusal += (
                f", or under --allow-n3-latency-only-fail one that failed on nothing but the N3 "
                f"read-latency gate {N3_LATENCY_GATE!r}"
            )
        raise BindingError(refusal)
    verdict: dict[str, Any] = {
        "status": status,
        "overall": overall,
        "failed_step": doc["failed_step"],
        "steps_total": len(steps),
        "steps_passed": len(steps) - len(failed_steps),
        "step_results": _step_recital(doc),
        "n4_status": doc["evidence"]["N4"].get("status"),
    }
    if package is not None:
        _validate_acceptance_package(label, doc, package)
        verdict.update(_acceptance_findings(label, doc, package, status))
    return verdict


def _validate_capability_lane(label: str, doc: dict[str, Any], *, lane: str) -> None:
    """Keep the Landlock capability claim exactly as narrow as the evidence allows.

    ``strict``: every kernel gate passed, Landlock included.
    ``openeuler-2403-landlock-enosys``: the only approved degradation. The probe
    got ENOSYS, so Landlock is *unsupported* on that host and nothing may read as
    if it had passed there. The developer machine may only supply a strict lane.
    """
    profile = doc["capability_profile"]
    degraded = doc["degraded_capabilities"]
    landlock = doc["landlock_abi"]
    if profile is None or degraded is None or not isinstance(landlock, dict):
        raise BindingError(
            f"{label}: capability_profile, degraded_capabilities or landlock_abi are missing; "
            f"the acceptance never produced a kernel gate report"
        )
    if profile not in (STRICT_PROFILE, LANDLOCK_ENOSYS_PROFILE):
        raise BindingError(
            f"{label}.capability_profile is {profile!r}; expected {STRICT_PROFILE!r} or {LANDLOCK_ENOSYS_PROFILE!r}"
        )
    if not isinstance(degraded, list) or not all(isinstance(item, str) for item in degraded):
        raise BindingError(f"{label}.degraded_capabilities: expected an array of strings")
    if not isinstance(landlock.get("passed"), bool):
        raise BindingError(f"{label}.landlock_abi.passed: expected a boolean")
    if lane == "local" and profile != STRICT_PROFILE:
        raise BindingError(
            f"{label}.capability_profile is {profile!r}; the developer-machine capability "
            f"contrast must be a strict full-capability acceptance"
        )
    if profile == STRICT_PROFILE:
        if degraded != []:
            raise BindingError(
                f"{label}: capability_profile is {STRICT_PROFILE!r} but degraded_capabilities is {degraded!r}"
            )
        if landlock["passed"] is not True:
            raise BindingError(
                f"{label}: capability_profile is {STRICT_PROFILE!r} but the Landlock gate did not pass"
            )
        _require_mapping(landlock.get("evidence"), f"{label}.landlock_abi.evidence", ("kernel_abi",))
        _require_number(landlock["evidence"]["kernel_abi"], f"{label}.landlock_abi.evidence.kernel_abi", 0)
        if landlock["evidence"]["kernel_abi"] < 1:
            raise BindingError(f"{label}.landlock_abi.evidence.kernel_abi must be >= 1 when the gate passes")
        # The acceptance only runs the audited probe on a degraded host; a strict
        # host may carry none, but never a failing one.
        if doc.get("zip_namespace_probe") is not None:
            _validate_zip_probe(label, doc["zip_namespace_probe"], degraded=False)
        return
    if degraded != [LANDLOCK_GATE]:
        raise BindingError(
            f"{label}: profile {profile!r} degrades {degraded!r}; only [{LANDLOCK_GATE!r}] is an approved degradation"
        )
    if landlock["passed"] is not False:
        raise BindingError(f"{label}: Landlock is listed as degraded but its gate reports passed")
    if landlock.get("enforced") is not False or landlock.get("status") != LANDLOCK_UNSUPPORTED:
        raise BindingError(
            f"{label}: a degraded Landlock gate must be recorded as {LANDLOCK_UNSUPPORTED!r} with "
            f"enforced=false; got status={landlock.get('status')!r} enforced={landlock.get('enforced')!r}"
        )
    hardware = _hardware_block(doc, label, QA_HARDWARE_KEYS)
    for key, expected in LANDLOCK_ENOSYS_OS.items():
        found = hardware["os_release"].get(key)
        # The target's /etc/os-release spells ID="openEuler"; match it the way
        # tools/verify_phase2_kernel_gates.py does, independent of letter case.
        if not isinstance(found, str) or found.casefold() != expected.casefold():
            raise BindingError(
                f"{label}: profile {profile!r} is approved only for {LANDLOCK_ENOSYS_OS}, but the host "
                f"reports os_release id={hardware['os_release'].get('id')!r} "
                f"version_id={hardware['os_release'].get('version_id')!r}"
            )
        # A degraded official host must also carry the audited in-sandbox probe.
        _validate_zip_probe(label, doc.get("zip_namespace_probe"), degraded=True)


def _validate_zip_probe(label: str, probe: Any, *, degraded: bool) -> dict[str, Any]:
    """Check N7.zip_namespace_probe: the audited sandbox run tools/FINAL_CHECK_RUST.sh records.

    On a degraded host the dedicated delivery-verifier sandbox takes the namespace
    equivalent of Landlock; the probe proves it with negative tests run *inside*
    the sandbox and must still report ``landlock_enforced=false``.
    """
    if not isinstance(probe, dict):
        raise BindingError(
            f"{label}.zip_namespace_probe: the audited sandbox probe was not recorded; a degraded "
            f"host may not claim the equivalent isolation without it"
        )
    for key in ZIP_PROBE_FLAGS:
        if probe.get(key) is not True:
            raise BindingError(
                f"{label}.zip_namespace_probe.{key} is {probe.get(key)!r}; every probe flag must be true"
            )
    sandbox = probe.get("sandbox")
    _require_mapping(
        sandbox,
        f"{label}.zip_namespace_probe.sandbox",
        ZIP_PROBE_SANDBOX_KEYS,
        allow_null=("landlock_degradation",),
    )
    if sandbox["no_new_privs_applied"] is not True or sandbox["rlimits_applied"] is not True:
        raise BindingError(f"{label}.zip_namespace_probe.sandbox: no-new-privs and rlimits must be applied")
    if not isinstance(sandbox["namespaces_applied"], list) or not sandbox["namespaces_applied"]:
        raise BindingError(f"{label}.zip_namespace_probe.sandbox.namespaces_applied: expected a non-empty array")
    if degraded:
        if sandbox["landlock_enforced"] is not False:
            raise BindingError(
                f"{label}.zip_namespace_probe.sandbox.landlock_enforced is {sandbox['landlock_enforced']!r}; "
                f"the equivalent isolation is not Landlock and must not be reported as enforced"
            )
        reason = sandbox["landlock_degradation"]
        if not isinstance(reason, str) or not reason.startswith(ZIP_EQUIVALENT_PREFIX):
            raise BindingError(
                f"{label}.zip_namespace_probe.sandbox.landlock_degradation must start with "
                f"{ZIP_EQUIVALENT_PREFIX!r}; got {reason!r}"
            )
    return probe


def validate_gates_structure(name: str, payload: dict[str, Any], *, reference_qa: dict[str, Any]) -> None:
    """Check tools/verify_phase2_kernel_gates.py output and tie it to its N7 summary."""
    _require_mapping(
        payload,
        name,
        ("schema", "precondition", "gates", "capability_profile", "degraded_capabilities", "passed", "accepted"),
    )
    if not isinstance(payload["precondition"], dict) or payload["precondition"].get("ok") is not True:
        raise BindingError(f"{name}.precondition: kernel gates were not collected under an ok cgroup v2 precondition")
    gates = payload["gates"]
    if not isinstance(gates, dict) or set(gates) != set(GATE_NAMES):
        found = sorted(gates) if isinstance(gates, dict) else type(gates).__name__
        raise BindingError(f"{name}.gates: expected exactly the gates {list(GATE_NAMES)}, got {found}")
    for gate, row in gates.items():
        if not isinstance(row, dict) or not isinstance(row.get("passed"), bool):
            raise BindingError(f"{name}.gates.{gate}: expected a row carrying a boolean 'passed'")
    if payload["passed"] != all(row["passed"] for row in gates.values()):
        raise BindingError(f"{name}.passed disagrees with its own gate rows")
    accepted = all(row["passed"] or gate in payload["degraded_capabilities"] for gate, row in gates.items())
    if payload["accepted"] is not True or payload["accepted"] != accepted:
        raise BindingError(f"{name}.accepted is {payload['accepted']!r}; the report binds only accepted kernel gates")
    if payload["capability_profile"] != reference_qa["capability_profile"] or list(
        payload["degraded_capabilities"]
    ) != list(reference_qa["degraded_capabilities"]):
        raise BindingError(f"{name}: capability profile differs from the N7 summary it was copied into")
    if gates[LANDLOCK_GATE] != reference_qa["landlock_abi"]:
        raise BindingError(f"{name}.gates.{LANDLOCK_GATE} differs from N7 landlock_abi")


def _hardware_block(provenance: dict[str, Any], label: str, keys: tuple[str, ...]) -> dict[str, Any]:
    block = provenance.get("hardware_fingerprint")
    _require_mapping(block, f"{label}.hardware_fingerprint", keys)
    os_release = block.get("os_release")
    _require_mapping(os_release, f"{label}.hardware_fingerprint.os_release", OS_RELEASE_KEYS)
    for key in ("hostname", "kernel_release"):
        if not str(block[key]).strip():
            raise BindingError(f"{label}.hardware_fingerprint.{key}: must not be empty")
    return block


def _require_official_summary(
    payload: dict[str, Any],
    name: str,
    *,
    expected_target: str,
) -> dict[str, Any]:
    provenance = payload["provenance"]
    role = provenance.get("platform_role")
    if role != OFFICIAL_PLATFORM_ROLE:
        raise BindingError(
            f"{name}.provenance.platform_role is {role!r}; the report binds only to "
            f"{OFFICIAL_PLATFORM_ROLE!r} evidence produced on the official target "
            f"(rerun benchmarks_v2/run_all.py with its target-evidence binding)"
        )
    target = provenance.get("target_platform")
    if target != expected_target:
        raise BindingError(
            f"{name}.provenance.target_platform is {target!r}, expected {expected_target!r}"
        )
    block = _hardware_block(provenance, name, SUMMARY_HARDWARE_KEYS)
    if block["schema"] != FINGERPRINT_SCHEMA:
        raise BindingError(
            f"{name}.provenance.hardware_fingerprint.schema: expected "
            f"{FINGERPRINT_SCHEMA!r}, got {block['schema']!r}"
        )
    _require_hex(block["sha256"], f"{name}.provenance.hardware_fingerprint.sha256", 64)
    _require_hex(provenance.get("acceptance_summary_sha256"), f"{name}.provenance.acceptance_summary_sha256", 64)
    _require_hex(provenance.get("source_commit"), f"{name}.provenance.source_commit", 40)
    return block


def _bind_baseline_identity(baseline: dict[str, Any], qa: dict[str, Any]) -> dict[str, Any]:
    """Next to a diagnostic benchmark, Baseline v0 is cited for where it came from.

    The report then says, in as many words, that the baseline was measured on the
    developer machine; the evidence must make that sentence true.
    """
    provenance = _require_mapping(
        baseline.get("provenance"), "baseline.provenance", ("platform_role", "hostname", "platform", "source_commit")
    )
    role = provenance["platform_role"]
    if role != DEVELOPER_PLATFORM_ROLE:
        raise BindingError(
            f"baseline.provenance.platform_role is {role!r}; next to a diagnostic benchmark the report "
            f"states that Baseline v0 came from the developer machine, so the baseline must be a "
            f"{DEVELOPER_PLATFORM_ROLE!r}"
        )
    accepted = qa["hardware_fingerprint"]
    if provenance["hostname"] == accepted["hostname"]:
        raise BindingError(
            "baseline.provenance.hostname equals the official target; the report states that Baseline v0 "
            "was measured on the developer machine"
        )
    return {
        "platform_role": role,
        "hostname": provenance["hostname"],
        "platform": provenance["platform"],
        "source_commit": _require_hex(provenance["source_commit"], "baseline.provenance.source_commit", 40),
        "source_manifest_sha256": provenance.get("source_manifest_sha256"),
    }


def _evidence_time(path: Path, root: Path) -> tuple[int, str]:
    """When the evidence says a file was last written, and where it says so.

    An export archive inside the package carries the file times of the machine
    that produced the evidence, so it is preferred; the time of the file on disk
    is the fallback for a package copied without its archive.
    """
    suffix = "/" + path.resolve().relative_to(root.resolve()).as_posix()
    for folder in (root, root.parent):
        for archive in sorted(folder.glob("*.tar.gz")) if folder.is_dir() else []:
            try:
                with tarfile.open(archive, "r:gz") as tar:
                    times = [
                        member.mtime
                        for member in tar
                        if member.isfile() and ("/" + member.name.lstrip("./")).endswith(suffix)
                    ]
            except (OSError, tarfile.TarError) as exc:
                raise BindingError(f"cannot read the export archive {archive}: {exc}") from exc
            if times:
                return max(times), "archive"
    return int(path.stat().st_mtime), "file time"


def _bind_diagnostic_benchmark(
    summary: dict[str, Any],
    qa: dict[str, Any],
    package: dict[str, Any],
    *,
    n0_package: dict[str, Any] | None,
    qa_digest: str | None,
    expected_target: str,
) -> tuple[dict[str, Any], dict[tuple[str, str, str], dict[str, Any]]]:
    """Bind a benchmark collection as the diagnostic run it is.

    Everything an official binding proves from provenance is proved here from
    the package itself: integrity from its manifest, identity from the N7
    acceptance and the N0 fingerprint of the host it ran on, the build from the
    context record, and the summary from a replay of its raw samples. The run
    must also have ended before the acceptance started, as the report says.
    """
    provenance = summary["provenance"]
    if package["provenance"] != provenance:
        raise BindingError(
            "provenance.json differs from summary.provenance; the diagnostic summary and its provenance "
            "file must be one collection"
        )
    role = provenance.get("platform_role")
    if role != DEVELOPER_PLATFORM_ROLE:
        raise BindingError(
            f"summary.provenance.platform_role is {role!r}; a diagnostic binding carries "
            f"{DEVELOPER_PLATFORM_ROLE!r} exactly (an {OFFICIAL_PLATFORM_ROLE!r} summary is bound "
            f"without --diagnostic-benchmark)"
        )
    present = [key for key in ("hardware_fingerprint", "target_platform") if key in provenance]
    if present:
        raise BindingError(
            f"summary.provenance carries {present}; a diagnostic run is identified by its host, kernel "
            f"and build record, not by an official binding"
        )
    if provenance.get("source_commit") is not None:
        raise BindingError(
            "summary.provenance.source_commit is set; the diagnostic build is identified by the commit "
            "diagnostic-context.txt records, which is not an accepted commit"
        )
    accepted = qa["hardware_fingerprint"]
    if provenance.get("hostname") != accepted["hostname"]:
        raise BindingError(
            f"summary.provenance.hostname is {provenance.get('hostname')!r} but the N7 acceptance ran on "
            f"{accepted['hostname']!r}; the diagnostic benchmark is bound only to the acceptance host"
        )
    platform = provenance.get("platform")
    if not isinstance(platform, str) or not platform.startswith(f"Linux-{accepted['kernel_release']}-"):
        raise BindingError(
            f"summary.provenance.platform is {platform!r}; it must report the accepted kernel "
            f"{accepted['kernel_release']!r}"
        )
    if n0_package is None:
        raise BindingError(
            "the diagnostic benchmark is bound against the acceptance N0 fingerprint; the acceptance "
            "package next to N7 was not read"
        )

    scope = package["scope_statement"]
    lacking = [term for term in DIAGNOSTIC_SCOPE_TERMS if term not in scope.lower()]
    if lacking:
        raise BindingError(
            f"{DIAGNOSTIC_SCOPE_FILE} lacks the words {lacking}; a diagnostic package states that it is a "
            f"diagnostic whose strict seal was refused, and reads {scope!r}"
        )
    context = package["context_statement"]
    if DIAGNOSTIC_CONTEXT_TERM not in context.lower():
        raise BindingError(
            f"{DIAGNOSTIC_CONTEXT_FILE} does not state {DIAGNOSTIC_CONTEXT_TERM!r}; it reads {context!r}"
        )
    if not package["seal_refusal"].startswith(DIAGNOSTIC_SEAL_REFUSAL_PREFIX):
        raise BindingError(
            f"{DIAGNOSTIC_SEAL_LOG} does not record the refused strict seal; it reads "
            f"{package['seal_refusal']!r}"
        )

    lines = package["context_lines"]
    build_commit = _require_hex(lines[1] if len(lines) > 1 else None, "diagnostic build commit", 40)
    if build_commit == qa["git"]["git_commit"]:
        raise BindingError(
            "the diagnostic build commit equals the accepted commit; a diagnostic benchmark is bound to "
            "the build it ran on, which is not the accepted one"
        )
    recorded: dict[str, str] = {}
    for line in lines[2:]:
        match = re.match(r"^([0-9a-f]{64})\s+(\S+)$", line)
        if not match:
            raise BindingError(
                f"{DIAGNOSTIC_CONTEXT_FILE}: expected '<sha256>  <path>' lines after the build commit, "
                f"got {line!r}"
            )
        recorded[Path(match.group(2)).name] = match.group(1)
    if recorded.get(DIAGNOSTIC_SOURCE_MANIFEST) != provenance.get("source_manifest_sha256"):
        raise BindingError(
            f"{DIAGNOSTIC_CONTEXT_FILE} records the source manifest as "
            f"{str(recorded.get(DIAGNOSTIC_SOURCE_MANIFEST))[:12]}, summary.provenance.source_manifest_sha256 "
            f"says {str(provenance.get('source_manifest_sha256'))[:12]}"
        )
    artifacts = _require_mapping(provenance.get("artifacts_sha256"), "summary.provenance.artifacts_sha256", BENCHMARK_BINARIES)
    for name, digest in artifacts.items():
        if recorded.get(name) != digest:
            raise BindingError(
                f"{DIAGNOSTIC_CONTEXT_FILE} does not record artifact {name!r} with the digest "
                f"summary.provenance.artifacts_sha256 states"
            )

    replays = _replay_runs(summary, package["records"], strict=True)
    samples = len(package["records"])
    measured = sum(sum(entry["measured"].values()) for entry in replays.values())
    failed = sum(entry["failed"] for entry in replays.values())
    # The summary's counters cover measured runs only; a warm-up run that failed
    # is still a run that hit the ceiling, so it is counted from the raw samples.
    warmups = [record for record in package["records"] if record["warmup"]]
    warmup_failed = sum(record["status"] != "measured" for record in warmups)
    finished, clock = max(_evidence_time(package["root"] / name, package["root"]) for name in ("runs.jsonl", "summary.json"))
    try:
        started = datetime.datetime.fromisoformat(str(n0_package["n0"].get("generated_at_utc")).replace("Z", "+00:00"))
    except ValueError as exc:
        raise BindingError(f"{N0_FINGERPRINT_FILE}: generated_at_utc is not a timestamp: {exc}") from exc
    if started.tzinfo is None:
        raise BindingError(f"{N0_FINGERPRINT_FILE}: generated_at_utc carries no time zone")
    if finished >= int(started.timestamp()):
        raise BindingError(
            f"the diagnostic benchmark was last written at {_utc_text(finished)}, not before the acceptance "
            f"started at {started.isoformat()}; the report states that it ran before the accepted commit"
        )
    return (
        {
            "status": BENCHMARK_DIAGNOSTIC,
            "target_platform": expected_target,
            "role": role,
            "build_commit": build_commit,
            "accepted_commit": qa["git"]["git_commit"],
            "n7_summary_sha256": _require_hex(qa_digest, "N7 summary digest", 64),
            "hostname": accepted["hostname"],
            "kernel_release": accepted["kernel_release"],
            "os_release": {key: accepted["os_release"][key] for key in OS_RELEASE_KEYS},
            "n0_fingerprint_sha256": accepted["sha256"],
            "samples": samples,
            "measured_samples": measured,
            "failed_samples": failed,
            "warmup_samples": len(warmups),
            "warmup_failed": warmup_failed,
            "manifest_entries": package["manifest_entries"],
            "finished_at_utc": _utc_text(finished),
            "acceptance_started_at_utc": n0_package["n0"].get("generated_at_utc"),
            "file_time_source": "export archive" if clock == "archive" else "file time of the copied package",
            "scope_statement": scope,
            "context_statement": context,
            "seal_refusal": package["seal_refusal"],
        },
        replays,
    )


def _utc_text(epoch: int) -> str:
    return datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _bind_f5_retest(
    package: dict[str, Any],
    *,
    qa: dict[str, Any],
    diagnostic_provenance: dict[str, Any],
) -> dict[str, Any]:
    """The same-commit paired retest of one fault class on the acceptance host.

    It supplies correctness facts only: how many runs each arm completed, how
    many healthy branches it finished, what it counted as duplicate effects and
    how recovery exited. A single paired round without warm-up yields no latency.
    """
    scope = package["scope_statement"]
    lacking = [term for term in RETEST_SCOPE_TERMS if term not in scope.lower()]
    if lacking:
        raise BindingError(
            f"{DIAGNOSTIC_SCOPE_FILE} lacks the words {lacking}; the retest package states in as many "
            f"words that it is neither N7 certification nor the full ABBA benchmark, and reads {scope!r}"
        )
    provenance = _require_mapping(
        package["provenance"], "retest provenance.json",
        ("scope", "planned_groups", "repeats_abba", "warmup_abba", "hostname", "platform",
         "source_manifest_sha256", "artifacts_sha256"),
    )
    if provenance["scope"] != RETEST_SCOPE:
        raise BindingError(f"retest provenance.scope is {provenance['scope']!r}, expected {RETEST_SCOPE!r}")
    if provenance.get("source_commit") is not None:
        raise BindingError(
            "retest provenance.json carries source_commit; the retest is bound to the commit its "
            "source_commit file names, and that file is what the package seals"
        )
    commit = _require_hex(package["commit"], "retest source_commit", 40)
    if commit != qa["git"]["git_commit"]:
        raise BindingError(
            f"the retest ran on commit {commit[:12]}, not the accepted {qa['git']['git_commit'][:12]}; "
            f"the paired retest must be produced from the accepted source"
        )
    pairs_planned = provenance["planned_groups"]
    if pairs_planned != {RETEST_TRACK: 3}:
        raise BindingError(
            f"retest planned_groups is {pairs_planned!r}; expected {{{RETEST_TRACK!r}: 3}}, the three "
            f"aios+comparator pairs"
        )
    if provenance["repeats_abba"] != 1 or provenance["warmup_abba"] != 0:
        raise BindingError(
            f"retest repeats_abba/warmup_abba are {provenance['repeats_abba']!r}/{provenance['warmup_abba']!r}; "
            f"the report describes it as a single paired round without warm-up"
        )
    accepted = qa["hardware_fingerprint"]
    if provenance["hostname"] != accepted["hostname"]:
        raise BindingError(
            f"retest provenance.hostname is {provenance['hostname']!r} but the N7 acceptance ran on "
            f"{accepted['hostname']!r}; the retest is bound only to the acceptance host"
        )
    if not str(provenance["platform"]).startswith(f"Linux-{accepted['kernel_release']}-"):
        raise BindingError(f"retest provenance.platform is {provenance['platform']!r}; it must report the accepted kernel")
    if provenance["source_manifest_sha256"] != qa["manifest"].get("sha256"):
        raise BindingError("retest provenance.source_manifest_sha256 differs from the manifest the N7 acceptance verified")
    binaries = {row.get("name"): row.get("sha256") for row in qa["binaries"] if isinstance(row, dict)}
    for name, digest in _require_mapping(provenance["artifacts_sha256"], "retest provenance.artifacts_sha256", BENCHMARK_BINARIES).items():
        if binaries.get(name.removesuffix(".so")) != digest:
            raise BindingError(f"retest artifact {name!r} is not the N7-accepted binary")
    for key in (
        "platform", "python", "packages", "docker_image_id",
        "sample_memory_ceiling_bytes", "sample_pids_ceiling", "b2_cpu_milli_ceiling",
    ):
        if provenance.get(key) != diagnostic_provenance.get(key):
            raise BindingError(
                f"retest provenance.{key} differs from the diagnostic benchmark's; the retest is set beside "
                f"that run as the same target configuration"
            )

    records = package["records"]
    if not records:
        raise BindingError("the retest holds no sample record")
    per_arm: dict[str, dict[str, list[Any]]] = {}
    per_pair: dict[tuple[Any, ...], Counter] = {}
    faults = {json.dumps(record.get("parameters"), sort_keys=True) for record in records}
    if len(faults) != 1:
        raise BindingError(f"the retest mixes parameter sets {sorted(faults)}; it re-tests one fault class")
    parameters = records[0]["parameters"]
    for record in records:
        _require_mapping(
            record, "retest record",
            ("track", "pair", "arm", "position", "warmup", "status", "healthy_branches_completed",
             "healthy_branches_total", "duplicate_effects", "recovery_exit_code"),
        )
        if record["track"] != RETEST_TRACK or record["warmup"] is not False:
            raise BindingError(f"retest record {record.get('run_id')!r} is not a measured {RETEST_TRACK} sample")
        pair = record["pair"] if isinstance(record["pair"], list) else []
        if len(pair) != 2 or pair[0] != "aios" or record["arm"] not in pair:
            raise BindingError(f"retest record {record.get('run_id')!r} does not pair aios with one comparator")
        if record["status"] != "measured":
            raise BindingError(
                f"retest record {record.get('run_id')!r} has status {record['status']!r}; a retest with a "
                f"failed sample states nothing and is refused"
            )
        per_pair.setdefault(tuple(pair), Counter())[record["arm"]] += 1
        for key in ("healthy_branches_completed", "healthy_branches_total", "duplicate_effects", "recovery_exit_code"):
            per_arm.setdefault(record["arm"], {}).setdefault(key, []).append(record[key])
    arms: dict[str, dict[str, Any]] = {}
    for arm, columns in per_arm.items():
        for key, values in columns.items():
            if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values):
                raise BindingError(f"retest records of the {arm} arm carry non-count values for {key}")
            if len(set(values)) != 1:
                raise BindingError(
                    f"retest records of the {arm} arm disagree on {key}: {sorted(set(values))}; a retest "
                    f"is stated only where every record says the same thing"
                )
        arms[arm] = {
            "runs": len(columns["duplicate_effects"]),
            "healthy_completed": columns["healthy_branches_completed"][0],
            "healthy_total": columns["healthy_branches_total"][0],
            "duplicate_effects": columns["duplicate_effects"][0],
            "recovery_exit": columns["recovery_exit_code"][0],
        }
    for pair, counted in per_pair.items():
        if counted["aios"] != 2 or counted[pair[1]] != 2:
            raise BindingError(
                f"the retest pair {list(pair)} holds {dict(counted)}; one paired round is two aios samples "
                f"against two comparator samples"
            )
    comparators = sorted(arm for arm in arms if arm != "aios")
    if not comparators:
        raise BindingError("the retest holds no comparator sample")

    summary = package["summary"]
    native = arms["aios"]
    native_clean = (
        native["healthy_completed"] == native["healthy_total"]
        and native["duplicate_effects"] == 0
        and native["recovery_exit"] == 0
    )
    _require_mapping(
        summary, "retest summary.json",
        ("scope", "records", "native_records", "native_passed", "zero_orphan_samples", "comparison_arms"),
    )
    stated = (
        summary["scope"], summary["records"], summary["native_records"], summary["comparison_arms"],
        summary["zero_orphan_samples"],
    ) == (RETEST_SCOPE, len(records), native["runs"], comparators, True)
    if not stated or summary["native_passed"] is not native_clean:
        raise BindingError(
            f"retest summary.json disagrees with runs.jsonl (scope, records, native_records, "
            f"comparison_arms, zero_orphan_samples stated: {summary!r}; found {len(records)} records, "
            f"{native['runs']} native, arms {comparators}, native clean={native_clean})"
        )
    return {
        "scope": RETEST_SCOPE,
        "commit": commit,
        "records": len(records),
        "pairs": len(per_pair),
        "repeats": provenance["repeats_abba"],
        "warmup": provenance["warmup_abba"],
        "fault": parameters.get("fault"),
        "healthy_total": native["healthy_total"],
        "comparison_arms": comparators,
        "arms": arms,
        "manifest_entries": package["manifest_entries"],
        "scope_statement": scope,
    }


def validate_platform_binding(
    *,
    summary: dict[str, Any] | None,
    qa: dict[str, Any] | None,
    baseline: dict[str, Any] | None,
    gates: dict[str, Any] | None = None,
    local: dict[str, Any] | None = None,
    local_gates: dict[str, Any] | None = None,
    expected_target: str = DEFAULT_TARGET_PLATFORM,
    qa_digest: str | None = None,
    acceptance: dict[str, Any] | None = None,
    local_acceptance: dict[str, Any] | None = None,
    allow_latency_only: bool = False,
    benchmark_mode: str = BENCHMARK_OFFICIAL,
    diagnostic: dict[str, Any] | None = None,
    retest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Fail unless every provided evidence set belongs to one official target measurement.

    The official lane is ``summary``/``qa``/``baseline``/``gates``. The developer
    machine (``local`` + ``local_gates``) is a separate, labelled lane: it may only
    contrast kernel *capability* against the official host, never supply numbers.
    With ``benchmark_mode`` set to diagnostic the summary is a diagnostic run on
    the acceptance host, bound through its package, and Baseline v0 may only be
    named for where it came from. Returns the platform identity that the report
    is allowed to state.
    """
    if benchmark_mode not in BENCHMARK_STATUSES:
        raise BindingError(f"unknown benchmark mode {benchmark_mode!r}")
    identity: dict[str, Any] = {"target_platform": expected_target}

    if qa is not None:
        identity["verdict"] = acceptance_verdict(
            "qa", qa, package=acceptance, allow_latency_only=allow_latency_only
        )
        hardware = _hardware_block(qa, "qa", QA_HARDWARE_KEYS)
        _require_hex(hardware["sha256"], "qa.hardware_fingerprint.sha256", 64)
        _require_hex(qa["git"]["git_commit"], "qa.git.git_commit", 40)
        for key in ("cpu_model_name",):
            if not str(hardware[key]).strip():
                raise BindingError(f"qa.hardware_fingerprint.{key}: must not be empty")
        for key in ("logical_cpus", "memory_total_bytes"):
            _require_number(hardware[key], f"qa.hardware_fingerprint.{key}", 0)
        _validate_capability_lane("qa", qa, lane="official")
        identity.update(
            n0_fingerprint_sha256=hardware["sha256"],
            source_commit=qa["git"]["git_commit"],
            hostname=hardware["hostname"],
            kernel_release=hardware["kernel_release"],
            os_release={key: hardware["os_release"][key] for key in OS_RELEASE_KEYS},
            cpu_model_name=hardware["cpu_model_name"],
            logical_cpus=hardware["logical_cpus"],
            memory_total_bytes=hardware["memory_total_bytes"],
            capability_profile=qa["capability_profile"],
            degraded_capabilities=list(qa["degraded_capabilities"]),
            landlock_abi=dict(qa["landlock_abi"]),
            zip_namespace_probe={
                "probe_flags": {key: qa["zip_namespace_probe"][key] for key in ZIP_PROBE_FLAGS},
                "landlock_enforced": qa["zip_namespace_probe"]["sandbox"]["landlock_enforced"],
                "namespaces_applied": list(qa["zip_namespace_probe"]["sandbox"]["namespaces_applied"]),
            }
            if qa["zip_namespace_probe"] is not None
            else None,
        )

    official = benchmark_mode == BENCHMARK_OFFICIAL
    if summary is not None and official:
        block = _require_official_summary(summary, "summary", expected_target=expected_target)
        identity.setdefault("n0_fingerprint_sha256", block["sha256"])
        identity.setdefault("source_commit", summary["provenance"]["source_commit"])
        identity.setdefault("hostname", block["hostname"])
        identity.setdefault("kernel_release", block["kernel_release"])
        identity.setdefault("os_release", {key: block["os_release"][key] for key in OS_RELEASE_KEYS})

    if baseline is not None and official:
        block = _require_official_summary(baseline, "baseline", expected_target=expected_target)
        identity["baseline_source_commit"] = baseline["provenance"]["source_commit"]
        reference = summary["provenance"]["hardware_fingerprint"] if summary is not None else block
        for key in ("hostname", "kernel_release"):
            if block[key] != reference[key]:
                raise BindingError(
                    f"baseline.provenance.hardware_fingerprint.{key} is {block[key]!r} but the "
                    f"candidate evidence reports {reference[key]!r}; cross-platform "
                    f"before/after comparison refused"
                )

    replays: dict[tuple[str, str, str], dict[str, Any]] | None = None
    if summary is not None and qa is not None and official:
        provenance = summary["provenance"]
        candidate = provenance["hardware_fingerprint"]
        accepted = qa["hardware_fingerprint"]
        if qa_digest is not None and qa_digest != provenance.get("acceptance_summary_sha256"):
            raise BindingError(
                "the N7 file passed with --qa hashes to a different summary than the benchmark "
                "run recorded in summary.provenance.acceptance_summary_sha256"
            )
        if candidate["sha256"] != accepted["sha256"]:
            raise BindingError("N0 fingerprint digest differs between summary provenance and N7")
        for key in ("hostname", "kernel_release"):
            if candidate[key] != accepted[key]:
                raise BindingError(
                    f"{key} differs between summary provenance ({candidate[key]!r}) "
                    f"and N7 ({accepted[key]!r})"
                )
        for key in OS_RELEASE_KEYS:
            if candidate["os_release"][key] != accepted["os_release"].get(key):
                raise BindingError(
                    f"os_release.{key} differs between summary provenance "
                    f"({candidate['os_release'][key]!r}) and N7 ({accepted['os_release'].get(key)!r})"
                )
        if provenance["source_commit"] != qa["git"]["git_commit"]:
            raise BindingError(
                "summary.provenance.source_commit differs from the N7 accepted git.git_commit"
            )
        artifacts = provenance.get("artifacts_sha256")
        _require_mapping(artifacts, "summary.provenance.artifacts_sha256", BENCHMARK_BINARIES)
        rows = {row.get("name"): row for row in qa["binaries"]}
        for name, digest in artifacts.items():
            row = rows.get(name.removesuffix(".so"))
            if row is None:
                raise BindingError(f"N7 acceptance has no row for benchmark artifact {name!r}")
            if row.get("abi_ok") is not True:
                raise BindingError(f"N7 acceptance did not pass the ABI check for {name!r}")
            if row.get("sha256") != digest:
                raise BindingError(f"benchmarked artifact {name!r} is not the N7-accepted binary")
        identity["n7_summary_sha256"] = provenance["acceptance_summary_sha256"]
        identity["artifacts_sha256"] = dict(artifacts)
        for key in ("capability_profile", "degraded_capabilities"):
            if provenance.get(key) != qa[key]:
                raise BindingError(
                    f"summary.provenance.{key} is {provenance.get(key)!r} but the N7 acceptance "
                    f"records {qa[key]!r}"
                )
        identity["benchmark"] = {
            "status": BENCHMARK_OFFICIAL,
            "target_platform": expected_target,
            "role": provenance["platform_role"],
            "build_commit": provenance["source_commit"],
            "accepted_commit": qa["git"]["git_commit"],
            "n7_summary_sha256": provenance["acceptance_summary_sha256"],
            "hostname": candidate["hostname"],
            "kernel_release": candidate["kernel_release"],
            "os_release": {key: candidate["os_release"][key] for key in OS_RELEASE_KEYS},
            "n0_fingerprint_sha256": candidate["sha256"],
        }
    elif summary is not None and qa is not None:
        # The diagnostic binding: proved from the package, the acceptance and N0.
        if diagnostic is None:
            raise BindingError(
                "--diagnostic-benchmark needs the package around summary.json (EVIDENCE.sha256, "
                "provenance.json, runs.jsonl, INTEGRITY_SCOPE.txt, diagnostic-context.txt, strict_seal.log)"
            )
        identity["benchmark"], replays = _bind_diagnostic_benchmark(
            summary,
            qa,
            diagnostic,
            n0_package=acceptance,
            qa_digest=qa_digest,
            expected_target=expected_target,
        )
    elif diagnostic is not None or retest is not None:
        raise BindingError("--diagnostic-benchmark and --f5-retest are bound next to --summary and --qa")
    identity["sample_replay"] = replays

    if baseline is not None and not official:
        if qa is None:
            raise BindingError("next to a diagnostic benchmark, Baseline v0 is named against the official N7 acceptance; provide --qa")
        identity["baseline_identity"] = _bind_baseline_identity(baseline, qa)

    if retest is not None:
        if not official and summary is not None and qa is not None:
            identity["retest"] = _bind_f5_retest(retest, qa=qa, diagnostic_provenance=summary["provenance"])
        else:
            raise BindingError(
                "the F5 retest is bound only next to the diagnostic benchmark it re-tests "
                "(--diagnostic-benchmark with --summary and --qa)"
            )

    if gates is not None:
        if qa is None:
            raise BindingError("the kernel gate report belongs to the official N7 acceptance; provide --qa")
        validate_gates_structure("gates", gates, reference_qa=qa)
        identity["kernel_gates"] = {gate: row["passed"] for gate, row in gates["gates"].items()}

    if (local is None) != (local_gates is None):
        raise BindingError("--local-qa and --local-gates describe one developer-machine run; provide both or neither")
    if local is not None:
        if qa is None:
            raise BindingError(
                "the developer-machine capability contrast is only meaningful next to the official "
                "N7 acceptance; provide --qa"
            )
        identity["developer_verdict"] = acceptance_verdict(
            "local", local, package=local_acceptance, allow_latency_only=allow_latency_only
        )
        _validate_capability_lane("local", local, lane="local")
        validate_gates_structure("local_gates", local_gates, reference_qa=local)
        hardware = _hardware_block(local, "local", QA_HARDWARE_KEYS)
        _require_hex(hardware["sha256"], "local.hardware_fingerprint.sha256", 64)
        _require_hex(local["git"]["git_commit"], "local.git.git_commit", 40)
        if local["git"]["git_commit"] != qa["git"]["git_commit"]:
            raise BindingError(
                "local.git.git_commit differs from the official N7 commit; the capability contrast "
                "must be produced from the same accepted source"
            )
        if hardware["hostname"] == identity["hostname"]:
            raise BindingError(
                "local.hardware_fingerprint.hostname equals the official target; the capability "
                "contrast must come from a different machine"
            )
        identity["developer_machine_capability"] = {
            "hostname": hardware["hostname"],
            "kernel_release": hardware["kernel_release"],
            "os_release": {key: hardware["os_release"][key] for key in OS_RELEASE_KEYS},
            "capability_profile": local["capability_profile"],
            "landlock_kernel_abi": local["landlock_abi"]["evidence"]["kernel_abi"],
            "kernel_gates": {gate: row["passed"] for gate, row in local_gates["gates"].items()},
        }

    return identity


def _unverified_recovery(
    summary: dict[str, Any] | None, replays: dict[tuple[str, str, str], dict[str, Any]] | None
) -> frozenset[tuple[str, str, str]]:
    """Every group whose AIOS arm left the healthy branches it was to finish undone."""
    if summary is None:
        return frozenset()
    keys = set()
    for track, row in summary["tracks"].items():
        for group in row.get("groups") or []:
            aios = group.get("arms", {}).get("aios") if isinstance(group.get("arms"), dict) else None
            rate = aios.get("healthy_branch_rate") if isinstance(aios, dict) else None
            if not isinstance(rate, dict):
                continue
            if _left_work_undone(rate, replays.get(_group_key(track, group)) if replays else None):
                keys.add(_group_key(track, group))
    return frozenset(keys)


def blank_fenced(text: str) -> str:
    """The text with every fenced code block blanked out, line numbers kept."""
    lines: list[str] = []
    in_fence = False
    for line in text.split("\n"):
        if line.strip().startswith("```"):
            in_fence = not in_fence
            lines.append("")
            continue
        lines.append("" if in_fence else line)
    return "\n".join(lines)


def rendered_prose_cjk(text: str) -> tuple[int, int]:
    """(prose, total) CJK characters of a rendered document.

    Prose is what is neither a table row, an image line nor a fenced block, the
    same selection the template audit makes, but counted on the bound text:
    failure notes, step recitals and other placeholder values have become words
    the template audit never sees.
    """
    prose = total = 0
    for line in blank_fenced(text).split("\n"):
        stripped = line.strip()
        if not stripped:
            continue
        count = len(CJK_RE.findall(stripped))
        total += count
        if not (stripped.startswith("|") or stripped.startswith("![")):
            prose += count
    return prose, total


def require_prose_band(text: str) -> tuple[int, int]:
    """The final gate for a document about to be written or confirmed."""
    prose, total = rendered_prose_cjk(text)
    if not CJK_MIN_CHARS <= prose <= CJK_MAX_CHARS:
        raise BindingError(
            f"the rendered report has {prose} prose CJK characters (tables, figures and code excluded), "
            f"outside the required band [{CJK_MIN_CHARS}, {CJK_MAX_CHARS}]"
        )
    return prose, total


def render_document(
    template_text: str,
    *,
    summary: dict[str, Any] | None = None,
    qa: dict[str, Any] | None = None,
    baseline: dict[str, Any] | None = None,
    gates: dict[str, Any] | None = None,
    local: dict[str, Any] | None = None,
    local_gates: dict[str, Any] | None = None,
    figures: dict[str, dict[str, Any]] | None = None,
    allow_incomplete_tracks: bool = False,
    expected_target: str = DEFAULT_TARGET_PLATFORM,
    qa_digest: str | None = None,
    acceptance: dict[str, Any] | None = None,
    local_acceptance: dict[str, Any] | None = None,
    allow_latency_only: bool = False,
    benchmark_mode: str = BENCHMARK_OFFICIAL,
    diagnostic: dict[str, Any] | None = None,
    retest: dict[str, Any] | None = None,
    v3: dict[str, Any] | None = None,
) -> tuple[str, int, dict[str, Any]]:
    """Render the template against the evidence, or refuse.

    ``acceptance``/``local_acceptance`` are the packages read next to the N7
    files, ``diagnostic`` a diagnostic benchmark package and ``retest`` a
    same-commit paired retest; see validate_platform_binding for what each must
    prove. Returns the rendered text, the number of placeholders bound and the
    platform identity the evidence allowed.
    """
    if summary is not None:
        validate_loaded_json("summary", summary, SUMMARY_SCHEMA)
        validate_summary_structure("summary", summary, current_contract=True)
    if qa is not None:
        validate_loaded_json("qa", qa, QA_SCHEMA)
        validate_qa_structure("qa", qa)
    if baseline is not None:
        validate_loaded_json("baseline", baseline, SUMMARY_SCHEMA)
        validate_summary_structure("baseline", baseline, current_contract=False)
    if gates is not None:
        validate_loaded_json("gates", gates, GATES_SCHEMA)
    if local is not None:
        validate_loaded_json("local", local, QA_SCHEMA)
        validate_qa_structure("local", local)
    if local_gates is not None:
        validate_loaded_json("local_gates", local_gates, GATES_SCHEMA)
    identity = validate_platform_binding(
        summary=summary,
        qa=qa,
        baseline=baseline,
        gates=gates,
        local=local,
        local_gates=local_gates,
        expected_target=expected_target,
        qa_digest=qa_digest,
        acceptance=acceptance,
        local_acceptance=local_acceptance,
        allow_latency_only=allow_latency_only,
        benchmark_mode=benchmark_mode,
        diagnostic=diagnostic,
        retest=retest,
    )
    if gates is not None:
        validate_gates_structure("gates", gates, reference_qa=qa)
    if local_gates is not None:
        validate_gates_structure("local_gates", local_gates, reference_qa=local)

    # Track integrity first: it decides which conditional branches exist at all.
    nodes, _ = scan_template(template_text)
    validate_conditionals(nodes)
    replays = identity.get("sample_replay")
    view = build_track_view(summary, lenient=allow_incomplete_tracks, replays=replays)
    v3_ctx = v3 if v3 is not None else {"status": V3_NONE}
    identity["track_view"] = view
    statuses = {
        "view": view,
        "verdict": identity.get("verdict"),
        "local_verdict": identity.get("developer_verdict"),
        "benchmark": identity.get("benchmark"),
        "v3": v3_ctx,
    }
    selected = apply_conditionals(nodes, statuses)

    context = {
        "summary": summary,
        "qa": qa,
        "baseline": baseline,
        "gates": gates,
        "local": local,
        "local_gates": local_gates,
        "view": view,
        "figures": figures,
        "verdict": identity.get("verdict"),
        "local_verdict": identity.get("developer_verdict"),
        "n3": acceptance.get("n3") if acceptance is not None else None,
        "local_n3": local_acceptance.get("n3") if local_acceptance is not None else None,
        "benchmark": identity.get("benchmark"),
        "retest": identity.get("retest"),
        "v3": v3_ctx,
        # Private to the resolver; not a citable namespace.
        "_recovery_unverified": _unverified_recovery(summary, replays),
        "_benchmark_mode": benchmark_mode,
    }
    errors: list[str] = []
    count = 0

    def _replace(match: re.Match[str]) -> str:
        nonlocal count
        count += 1
        line = _line_of_offset(selected, match.start())
        try:
            parsed = parse_placeholder(match.group(1), line)
            validate_expression_syntax(parsed.expr, line)
            return evaluate_placeholder(
                parsed, context, allow_incomplete_tracks=allow_incomplete_tracks
            )
        except BindingError as exc:
            errors.append(str(exc))
            return match.group(0)

    rendered = PLACEHOLDER_RE.sub(_replace, selected)

    if errors:
        joined = "\n  - ".join(errors[:25])
        extra = f"\n  ... and {len(errors) - 25} more error(s)" if len(errors) > 25 else ""
        raise BindingError(f"Failed closed with {len(errors)} placeholder error(s):\n  - {joined}{extra}")

    # Fail closed if any stray or unclosed double-braces remain anywhere.
    stray = UNCLOSED_BRACE_RE.search(rendered)
    if stray:
        line = _line_of_offset(rendered, stray.start())
        raise BindingError(f"Line {line}: unclosed or stray template brace {stray.group(0)!r} in output")
    blanked = blank_fenced(rendered)
    broken = BROKEN_PLACEHOLDER_RE.search(blanked)
    if broken:
        line = _line_of_offset(blanked, broken.start())
        raise BindingError(
            f"Line {line}: placeholder-like text in single braces ({broken.group(0).strip()!r} ...) binds nothing "
            "and would be printed as content; a placeholder is written with double braces"
        )
    if COND_MARKER_RE.search(rendered):
        line = _line_of_offset(rendered, COND_MARKER_RE.search(rendered).start())
        raise BindingError(f"Line {line}: a conditional marker survived rendering")
    # Dropped branches leave blank lines behind.
    rendered = re.sub(r"\n{3,}", "\n\n", rendered)
    return rendered, count, identity


def collect_figures(figures_dir: Path) -> dict[str, dict[str, Any]]:
    """Read the six required SVG figures: stem -> {path, sha256, bytes}."""
    entries: dict[str, dict[str, Any]] = {}
    for stem in REQUIRED_FIGURES:
        path = figures_dir / f"{stem}.svg"
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise BindingError(f"required figure {stem}.svg is missing under {figures_dir}: {exc}") from exc
        if not data.strip():
            raise BindingError(f"required figure is empty: {path}")
        entries[stem] = {"path": path, "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
    return entries


def verify_figure_seal(entries: dict[str, dict[str, Any]], figures_dir: Path) -> Path:
    """Every figure must be covered by the run's sealed EVIDENCE.sha256 manifest.

    The manifest is written by benchmarks_v2/seal_results.py next to the figures
    directory (or inside it) with '<sha256>  <relative path>' lines.
    """
    for manifest in (figures_dir / FIGURE_SEAL_NAME, figures_dir.parent / FIGURE_SEAL_NAME):
        if not manifest.is_file():
            continue
        try:
            lines = manifest.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError) as exc:
            raise BindingError(f"cannot read the figure seal {manifest}: {exc}") from exc
        sealed: dict[str, set[str]] = {}
        for line in lines:
            match = SEAL_LINE_RE.match(line.strip())
            if match:
                sealed.setdefault(match.group(2).strip().lstrip("./"), set()).add(match.group(1))
        for stem, entry in entries.items():
            digests = set(sealed.get(f"{stem}.svg", set())) | set(sealed.get(f"figures/{stem}.svg", set()))
            if entry["sha256"] not in digests:
                raise BindingError(
                    f"figure {stem}.svg (sha256 {entry['sha256'][:12]}) is not covered by the sealed manifest "
                    f"{manifest}; figures are taken only from the sealed run directory"
                )
        return manifest
    raise BindingError(
        f"no sealed {FIGURE_SEAL_NAME} manifest was found in {figures_dir} or its parent; figures are "
        f"bound only from a sealed run directory"
    )


def _file_digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def _read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise BindingError(f"Failed to read {path}: {exc}") from exc


def _load_runs(path: Path) -> list[Any]:
    """Parse runs.jsonl the way analyze.py does: stop at a line that lacks its newline."""
    lines = _read_text(path).split("\n")
    records: list[Any] = []
    # A file ending in a newline yields one empty trailing piece; an unterminated
    # last line is where analyze.py stops, so it is dropped here as well.
    for number, line in enumerate(lines[:-1], start=1):
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise BindingError(f"{path}:{number}: malformed JSON line: {exc}") from exc
    return records


def _read_manifest(path: Path) -> dict[str, str]:
    """'<sha256>  <relative path>' lines; a './' prefix and a binary '*' marker are tolerated."""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as exc:
        raise BindingError(f"cannot read the manifest {path}: {exc}") from exc
    entries: dict[str, str] = {}
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        match = SEAL_LINE_RE.match(line.strip())
        if not match or not HEX64_RE.match(match.group(1)):
            raise BindingError(
                f"{path}:{number}: malformed manifest line {line!r}; expected '<sha256>  <path>'"
            )
        relative = match.group(2).strip()
        while relative.startswith("./"):
            relative = relative[2:]
        if not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise BindingError(
                f"{path}:{number}: manifest entry {match.group(2)!r} does not name a file of its own package"
            )
        entries[relative] = match.group(1)
    if not entries:
        raise BindingError(f"{path}: the manifest lists no file")
    return entries


def verify_manifest(root: Path, name: str = FIGURE_SEAL_NAME) -> dict[str, str]:
    """Every file a package manifest lists must exist under root and hash to its entry."""
    entries = _read_manifest(root / name)
    for relative, digest in sorted(entries.items()):
        path = root / relative
        if path.is_symlink() or not path.is_file():
            raise BindingError(f"{name} lists {relative}, which is not a regular file under {root}")
        if _file_digest(path) != digest:
            raise BindingError(
                f"{relative} does not match its {name} entry ({digest[:12]}); the package is not intact"
            )
    return entries


def _require_covered(entries: dict[str, str], names: tuple[str, ...], manifest: Path) -> None:
    lacking = [name for name in names if name not in entries]
    if lacking:
        raise BindingError(f"{manifest} does not cover {lacking}")


def acceptance_package_root(qa_path: Path) -> Path:
    """tools/FINAL_CHECK_RUST.sh writes <evidence>/N7/final_summary.json; N0..N6 sit next to N7."""
    if qa_path.name != "final_summary.json" or qa_path.parent.name != "N7":
        raise BindingError(
            f"{qa_path} is not <evidence>/N7/final_summary.json; the N3, N5, N6 and N0 files of an "
            f"acceptance are read from the evidence directory that holds its N7 summary"
        )
    return qa_path.parent.parent


def load_acceptance_package(root: Path, doc: dict[str, Any]) -> dict[str, Any]:
    """Read the files one N7 summary refers to, without trusting any of them yet.

    Each payload travels with the SHA-256 of the bytes it was read from; whether
    that is the digest the N7 recorded is checked by _validate_acceptance_package.
    """
    package: dict[str, Any] = {"root": root}
    for key, relative in (
        ("n3", N3_STRESS_FILE),
        ("r67", R67_FEATURES_FILE),
        ("wal", WAL_FILE),
        ("n0", N0_FINGERPRINT_FILE),
        ("sdk", SDK_MATRIX_FILE),
    ):
        try:
            package[key], package[f"{key}_sha256"] = _load_json(root / relative)
        except BindingError as exc:
            raise BindingError(
                f"{exc}; {relative} is part of every acceptance package written by tools/FINAL_CHECK_RUST.sh"
            ) from exc
    for stage, row in doc["evidence"].items():
        for name in row.get("related") or []:
            if Path(name).is_absolute() or ".." in Path(name).parts or not (root / name).is_file():
                raise BindingError(f"the acceptance package {root} lacks {name}, which N7 lists under {stage}")
    return package


def load_diagnostic_benchmark(summary_path: Path) -> dict[str, Any]:
    """Read the diagnostic benchmark package: the directory that holds summary.json.

    Every file its EVIDENCE.sha256 lists must match before anything in it is used.
    """
    root = summary_path.parent
    entries = verify_manifest(root)
    _require_covered(
        entries,
        ("summary.json", "provenance.json", "runs.jsonl", DIAGNOSTIC_SCOPE_FILE, DIAGNOSTIC_CONTEXT_FILE, DIAGNOSTIC_SEAL_LOG)
        + tuple(f"figures/{stem}.svg" for stem in REQUIRED_FIGURES),
        root / FIGURE_SEAL_NAME,
    )
    package: dict[str, Any] = {"root": root, "manifest_entries": len(entries)}
    package["provenance"], package["provenance_sha256"] = _load_json(root / "provenance.json")
    package["records"] = _load_runs(root / "runs.jsonl")
    package["scope_statement"] = _read_text(root / DIAGNOSTIC_SCOPE_FILE).strip()
    package["context_lines"] = [
        line.strip() for line in _read_text(root / DIAGNOSTIC_CONTEXT_FILE).splitlines() if line.strip()
    ]
    if not package["context_lines"]:
        raise BindingError(f"{root / DIAGNOSTIC_CONTEXT_FILE} is empty; it must state what the build was")
    package["context_statement"] = package["context_lines"][0]
    seal_log = _read_text(root / DIAGNOSTIC_SEAL_LOG).splitlines()
    package["seal_refusal"] = seal_log[0].strip() if seal_log else ""
    return package


def load_f5_retest(directory: Path) -> dict[str, Any]:
    """Read a same-commit paired retest package; every manifest entry must match."""
    entries = verify_manifest(directory)
    _require_covered(
        entries,
        ("summary.json", "provenance.json", "runs.jsonl", "source_commit", DIAGNOSTIC_SCOPE_FILE),
        directory / FIGURE_SEAL_NAME,
    )
    package: dict[str, Any] = {"root": directory, "manifest_entries": len(entries)}
    package["summary"], _ = _load_json(directory / "summary.json")
    package["provenance"], _ = _load_json(directory / "provenance.json")
    package["commit"] = _read_text(directory / "source_commit").strip()
    package["scope_statement"] = _read_text(directory / DIAGNOSTIC_SCOPE_FILE).strip()
    package["records"] = _load_runs(directory / "runs.jsonl")
    return package


def _find_n3_batch(n3_doc: dict[str, Any], concurrency: int, label: str) -> dict[str, Any]:
    for batch in n3_doc.get("read_batches") or []:
        if isinstance(batch, dict) and batch.get("concurrency_requested") == concurrency:
            return batch
    raise BindingError(f"{label}: missing read_batches entry for concurrency_requested={concurrency}")


def _parse_control_loopback(path: Path) -> dict[str, Any]:
    p95_values: list[float] = []
    for raw_line in _read_text(path).splitlines():
        stripped = raw_line.strip()
        if not stripped.startswith("{'200':"):
            continue
        # Lines are written as 3 space-separated Python dict reprs: status, latency, breakdown.
        marker = "} {"
        first_end = stripped.find(marker)
        second_end = stripped.find(marker, first_end + 1) if first_end != -1 else -1
        if first_end == -1 or second_end == -1:
            raise BindingError(f"{path}: malformed control loopback summary line {stripped!r}")
        lat_dict = ast.literal_eval(stripped[first_end + 2 : second_end + 1])
        p95 = float(lat_dict["p95"])
        if not math.isfinite(p95):
            raise BindingError(f"{path}: non-finite control p95")
        p95_values.append(p95)
    if not p95_values:
        raise BindingError(f"{path}: no 160-concurrency C loopback control measurement recorded")
    over_limit = sum(1 for val in p95_values if val > 5.0)
    return {
        "runs": len(p95_values),
        "over_limit": over_limit,
        "min_p95_ms": min(p95_values),
        "max_p95_ms": max(p95_values),
    }


def load_v3_bundle(
    bundle_dir: Path,
    *,
    qa: dict[str, Any] | None = None,
    local: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load and verify the checksummed AIOS v3 evidence tree (SHA256SUMS + evidence-index.json)."""
    if not bundle_dir.is_dir():
        raise BindingError(f"--v3-bundle directory does not exist: {bundle_dir}")
    entries = verify_manifest(bundle_dir, name="SHA256SUMS")
    required = (
        "evidence-index.json",
        "local-acceptance/N7/final_summary.json",
        "local-acceptance/N2/phase3_metrics.json",
        "local-acceptance/N2/phase2_kernel_gates.json",
        "local-acceptance/N3/n3_web_stress.json",
        "tianhuoyun-acceptance/evidence/N7/final_summary.json",
        "tianhuoyun-acceptance/evidence/N2/phase2_kernel_gates.json",
        "tianhuoyun-acceptance/evidence/N3/n3_web_stress.json",
        "tianhuoyun-diagnostic/control.log",
        "tianhuoyun-diagnostic/probe/runs.jsonl",
        "tianhuoyun-freezer-followup/probe/runs.jsonl",
        "local-freezer-followup-1/N7/final_summary.json",
        "local-freezer-followup-2/N7/final_summary.json",
        "same-host-a6/summary.json",
        "tianhuoyun-v0-a6/results/summary.json",
    )
    _require_covered(entries, required, bundle_dir / "SHA256SUMS")

    index, _ = _load_json(bundle_dir / "evidence-index.json")
    local_n7, _ = _load_json(bundle_dir / "local-acceptance/N7/final_summary.json")
    local_p3, _ = _load_json(bundle_dir / "local-acceptance/N2/phase3_metrics.json")
    local_gates, _ = _load_json(bundle_dir / "local-acceptance/N2/phase2_kernel_gates.json")
    local_n3, _ = _load_json(bundle_dir / "local-acceptance/N3/n3_web_stress.json")

    target_n7, _ = _load_json(bundle_dir / "tianhuoyun-acceptance/evidence/N7/final_summary.json")
    target_gates, _ = _load_json(bundle_dir / "tianhuoyun-acceptance/evidence/N2/phase2_kernel_gates.json")
    target_n3, _ = _load_json(bundle_dir / "tianhuoyun-acceptance/evidence/N3/n3_web_stress.json")

    local_commit = local_n7["git"]["git_commit"]
    target_commit = target_n7["git"]["git_commit"]
    if local_n7["git"]["git_dirty"] is not False or target_n7["git"]["git_dirty"] is not False:
        raise BindingError("v3 bundle acceptance trees must be clean (git_dirty=false)")
    if local_commit != index["local_gate"]["commit"] or target_commit != index["tianhuoyun_gate"]["commit"]:
        raise BindingError("v3 bundle git commit disagrees with evidence-index.json")
    if local_commit != target_commit:
        raise BindingError("v3 local and tianhuoyun N7 gates must come from the same commit")
    if local_n7["overall"] != "PASSED":
        raise BindingError(f"v3 local gate must be PASSED, got {local_n7['overall']!r}")
    if target_n7["overall"] != "FAILED" or target_n7.get("failed_step") != N3_SMOKE_STEP:
        raise BindingError("v3 tianhuoyun gate must honestly record N3-only FAILED")
    if qa is not None:
        if target_n7["hardware_fingerprint"]["hostname"] != qa["hardware_fingerprint"]["hostname"]:
            raise BindingError("v3 tianhuoyun hostname disagrees with --qa")
        if target_n7["hardware_fingerprint"]["kernel_release"] != qa["hardware_fingerprint"]["kernel_release"]:
            raise BindingError("v3 tianhuoyun kernel disagrees with --qa")
    if local is not None and local_n7["hardware_fingerprint"]["hostname"] != local["hardware_fingerprint"]["hostname"]:
        raise BindingError("v3 developer-machine hostname disagrees with --local-qa")

    local_b160 = _find_n3_batch(local_n3, 160, "v3 local N3")
    local_b1000 = _find_n3_batch(local_n3, 1000, "v3 local N3")
    if local_n3.get("passed") is not True or local_b160.get("http_200") != 160 or local_b1000.get("http_200") != 1000:
        raise BindingError("v3 local N3 must pass with all 160 and 1000 HTTP 200")
    local_p95 = float(local_b160["latency_http_200_ms"]["p95"])
    if abs(local_p95 - float(index["local_gate"]["n3_160_p95_ms"])) > 1e-6 or local_p95 > 5.0:
        raise BindingError("v3 local N3 P95 disagrees with index or exceeds 5.0 ms")
    local_n6_sha = local_n7["evidence"]["N6"]["related_sha256"][SDK_MATRIX_FILE]
    if local_n6_sha != index["local_gate"]["n6_matrix_sha256"]:
        raise BindingError("v3 local N6 matrix SHA-256 disagrees with evidence-index.json")

    target_b160 = _find_n3_batch(target_n3, 160, "v3 target N3")
    target_b1000 = _find_n3_batch(target_n3, 1000, "v3 target N3")
    if target_b160.get("http_200") != 160 or target_b1000.get("http_200") != 1000:
        raise BindingError("v3 target N3 did not complete all 160/1000 HTTP 200 responses")
    target_p95 = float(target_b160["latency_http_200_ms"]["p95"])
    if abs(target_p95 - float(index["tianhuoyun_gate"]["n3_160_p95_ms"])) > 1e-6:
        raise BindingError("v3 target N3 P95 disagrees with evidence-index.json")
    target_n6_sha = target_n7["evidence"]["N6"]["related_sha256"][SDK_MATRIX_FILE]
    if target_n6_sha != index["tianhuoyun_gate"]["n6_matrix_sha256"]:
        raise BindingError("v3 target N6 matrix SHA-256 disagrees with evidence-index.json")

    c_loopback = _parse_control_loopback(bundle_dir / "tianhuoyun-diagnostic/control.log")

    same_host_a6, _ = _load_json(bundle_dir / "same-host-a6/summary.json")
    v0_a6, _ = _load_json(bundle_dir / "tianhuoyun-v0-a6/results/summary.json")
    if same_host_a6["provenance"]["hostname"] != target_n7["hardware_fingerprint"]["hostname"]:
        raise BindingError("v3 same-host A6 summary came from a different host than tianhuoyun N7")
    a6_deltas = [row for row in same_host_a6["vs_baseline_v0"]["B6"] if row.get("arm") == "aios"]
    if len(a6_deltas) != 1:
        raise BindingError("v3 same-host A6 summary must record exactly one AIOS v0->v3 delta")
    a6_delta = a6_deltas[0]
    a6_group = same_host_a6["tracks"]["B6"]["groups"][0]
    a6_info = {
        "v0_commit": v0_a6["provenance"]["source_commit"],
        "v3_commit": target_commit,
        "v0_median_ms": float(a6_delta["baseline_ns"]) / 1_000_000.0,
        "v3_median_ms": float(a6_delta["candidate_ns"]) / 1_000_000.0,
        "reduction_pct": -float(a6_delta["relative_change"]) * 100.0,
        "python_median_ms": float(a6_group["arms"]["python"]["latency_ns"]["median"]) / 1_000_000.0,
        "wilcoxon_p": float(a6_group["paired"]["wilcoxon_p"]),
        "paired_blocks": int(a6_group["paired"]["paired_blocks"]),
    }

    diag_rows = _load_runs(bundle_dir / "tianhuoyun-diagnostic/probe/runs.jsonl")
    by_ta: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in diag_rows:
        by_ta[(str(row.get("track")), str(row.get("arm")))].append(row.get("result") or {})
    b4_aios = by_ta[("B4", "aios")][0]
    b4_lg = by_ta[("B4", "langgraph")][0]
    b4_ag = by_ta[("B4", "autogen")][0]
    b4_info = {
        "consumers": 32,
        "payload_mib": 8,
        "aios_pss_bytes": int(b4_aios["pss_bytes"]),
        "langgraph_pss_bytes": int(b4_lg["pss_bytes"]),
        "autogen_pss_bytes": int(b4_ag["pss_bytes"]),
        "langgraph_pss_ratio": float(b4_lg["pss_bytes"]) / float(b4_aios["pss_bytes"]),
        "autogen_pss_ratio": float(b4_ag["pss_bytes"]) / float(b4_aios["pss_bytes"]),
        "aios_latency_ns": float(b4_aios["latency_ns"]),
        "langgraph_latency_ns": float(b4_lg["latency_ns"]),
        "autogen_latency_ns": float(b4_ag["latency_ns"]),
        "wire_bytes": int(b4_aios["ipc_wire_bytes"]),
        "payload_copy_bytes": int(b4_aios["application_payload_argument_bytes"]),
    }

    b5_aios = by_ta[("B5A", "aios")][0]
    b5_lg = by_ta[("B5A", "langgraph")][0]
    b5_ag = by_ta[("B5A", "autogen")][0]
    b5_info = {
        "aios_hits": int(b5_aios["fixture_prefix_hits"]),
        "aios_total": int(b5_aios["fixture_requests"]),
        "aios_hit_rate_pct": float(b5_aios["prefix_cache_hit_rate"]) * 100.0,
        "aios_latency_ns": float(b5_aios["latency_ns"]),
        "langgraph_latency_ns": float(b5_lg["latency_ns"]),
        "autogen_latency_ns": float(b5_ag["latency_ns"]),
    }

    b3_aios = by_ta[("B3", "aios")][0]
    b3_lg = by_ta[("B3", "langgraph")][0]
    b3_info = {
        "aios_latency_ns": float(b3_aios["latency_ns"]),
        "langgraph_latency_ns": float(b3_lg["latency_ns"]),
        "aios_dup": int(b3_aios["duplicate_effects"]),
        "langgraph_dup": int(b3_lg["duplicate_effects"]),
    }

    b1_aios = by_ta[("B1", "aios")][0]
    b1_py = by_ta[("B1", "python")][0]
    b1_info = {
        "aios_latency_ns": float(b1_aios["latency_ns"]),
        "python_latency_ns": float(b1_py["latency_ns"]),
    }

    f_rows = _load_runs(bundle_dir / "tianhuoyun-freezer-followup/probe/runs.jsonl")
    f_by_ta: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in f_rows:
        f_by_ta[(str(row.get("track")), str(row.get("arm")))].append(row.get("result") or {})
    b2_aios = f_by_ta[("B2", "aios")]
    b2_lg = f_by_ta[("B2", "langgraph")]
    b2_ag = f_by_ta[("B2", "autogen")]
    b2_as = f_by_ta[("B2", "asyncio")]
    b2_aios_lats = [float(r["latency_ns"]) / 1e9 for r in b2_aios]
    b2_lg_lats = [float(r["latency_ns"]) / 1e9 for r in b2_lg]
    b2_ag_lats = [float(r["latency_ns"]) / 1e9 for r in b2_ag]
    b2_as_lats = [float(r["latency_ns"]) / 1e9 for r in b2_as]
    b2_gc = b2_aios[0]["group_commit"]
    b2_info = {
        "samples": len(f_rows),
        "aios_runs": len(b2_aios),
        "aios_min_s": min(b2_aios_lats),
        "aios_max_s": max(b2_aios_lats),
        "aios_median_s": statistics.median(b2_aios_lats),
        "langgraph_min_s": min(b2_lg_lats),
        "langgraph_max_s": max(b2_lg_lats),
        "autogen_min_s": min(b2_ag_lats),
        "autogen_max_s": max(b2_ag_lats),
        "asyncio_min_s": min(b2_as_lats),
        "asyncio_max_s": max(b2_as_lats),
        "psi_triggers": sum(int(r.get("psi_trigger_events") or 0) for r in b2_aios),
        "psi_ack_timeouts": sum(int(r.get("psi_freeze_ack_timeouts") or 0) for r in b2_aios),
        "psi_freezes": sum(int(r.get("psi_freeze_events") or 0) for r in b2_aios),
        "wal_records": int(b2_gc["records_committed"]),
        "wal_fsyncs": int(b2_gc["fsync_calls"]),
        "wal_fsyncs_saved": int(b2_gc["fsyncs_saved"]),
        "wal_max_batch": int(b2_gc["max_batch_size"]),
    }

    b6_arms = {arm: f_by_ta[("B6", arm)][0] for arm in ("A0", "A1", "A2", "A3", "A4", "A5")}
    b6_info = {
        "a0_wire_bytes": int(b6_arms["A0"]["ipc_wire_bytes"]),
        "a1_wire_bytes": int(b6_arms["A1"]["ipc_wire_bytes"]),
        "a1_wire_ratio": float(b6_arms["A1"]["ipc_wire_bytes"]) / float(b6_arms["A0"]["ipc_wire_bytes"]),
        "a0_hit_rate_pct": float(b6_arms["A0"]["prefix_cache_hit_rate"]) * 100.0,
        "a5_hit_rate_pct": float(b6_arms["A5"]["prefix_cache_hit_rate"]) * 100.0,
        "a4_freezes": int(b6_arms["A4"].get("psi_freeze_events") or 0),
    }

    fn1, _ = _load_json(bundle_dir / "local-freezer-followup-1/N7/final_summary.json")
    fn2, _ = _load_json(bundle_dir / "local-freezer-followup-2/N7/final_summary.json")
    followup_gates = index["freezer_followup_local_gates"]
    followup_commit = fn1["git"]["git_commit"]
    if fn2["git"]["git_commit"] != followup_commit or followup_commit != followup_gates[0]["commit"]:
        raise BindingError("v3 followup commit disagrees across local-freezer-followup summaries")

    return {
        "status": V3_BOUND,
        "commit": target_commit,
        "followup_commit": followup_commit,
        "manifest_entries": len(entries),
        "local": {
            "hostname": local_n7["hardware_fingerprint"]["hostname"],
            "kernel": local_n7["hardware_fingerprint"]["kernel_release"],
            "overall": local_n7["overall"],
            "n3_p95_ms": local_p95,
            "n3_gate_ms": float(index["local_gate"]["n3_gate_ms"]),
            "n3_160_ok": int(local_b160["http_200"]),
            "n3_1000_ok": int(local_b1000["http_200"]),
            "rss_max_mib": float(local_p3["peak_rss"]["max_mib"]),
            "cold_start_ms": float(local_p3["cold_start"]["summary_ms"]["median"]),
            "recovery_ms": float(local_p3["sigkill_recovery"]["summary_ms"]["median"]),
            "landlock_abi": int(local_gates["gates"]["landlock_abi"]["evidence"]["kernel_abi"]),
            "n6_matrix_sha256": local_n6_sha,
        },
        "target": {
            "hostname": target_n7["hardware_fingerprint"]["hostname"],
            "kernel": target_n7["hardware_fingerprint"]["kernel_release"],
            "overall": target_n7["overall"],
            "n3_p95_ms": target_p95,
            "n3_gate_ms": float(index["tianhuoyun_gate"]["n3_gate_ms"]),
            "n3_connect_write_p95_ms": float(target_b160["client_timing_breakdown_ms"]["connect_through_write"]["p95"]),
            "n3_after_write_p95_ms": float(target_b160["client_timing_breakdown_ms"]["after_write_through_eof"]["p95"]),
            "n3_160_ok": int(target_b160["http_200"]),
            "n3_1000_ok": int(target_b1000["http_200"]),
            "landlock_errno": int(target_n7["landlock_abi"]["errno"]),
            "gates_passed": sum(1 for row in target_gates["gates"].values() if row.get("passed")),
            "gates_total": len(target_gates["gates"]),
            "n6_matrix_sha256": target_n6_sha,
        },
        "c_loopback": c_loopback,
        "a6": a6_info,
        "b4": b4_info,
        "b5a": b5_info,
        "b3_f5": b3_info,
        "b1_probe": b1_info,
        "b2": b2_info,
        "b6": b6_info,
        "followup": {
            "commit": followup_commit,
            "local_n3_1_ms": float(followup_gates[0]["n3_160_p95_ms"]),
            "local_n3_2_ms": float(followup_gates[1]["n3_160_p95_ms"]),
        },
    }


def install_figures(
    entries: dict[str, dict[str, Any]], figures_dir: Path, dest_dir: Path
) -> dict[str, str]:
    """Copy the figures into dest_dir and verify each copy by SHA-256.

    Every destination is checked before the first byte is copied, so a refusal
    leaves docs/figures exactly as it was.
    """
    source_root = figures_dir.resolve()
    target_root = dest_dir.resolve()
    if target_root == source_root or source_root in target_root.parents or target_root in source_root.parents:
        raise BindingError(f"figures destination {dest_dir} must be separate from the evidence directory {figures_dir}")
    for stem in entries:
        dest = dest_dir / f"{stem}.svg"
        if dest.is_symlink() or (dest.exists() and not dest.is_file()):
            raise BindingError(f"refusing to replace {dest}: not a regular file")
    dest_dir.mkdir(parents=True, exist_ok=True)
    actions: dict[str, str] = {}
    for stem, entry in entries.items():
        source: Path = entry["path"]
        dest = dest_dir / f"{stem}.svg"
        data = source.read_bytes()
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise BindingError(f"figure {source} changed while rendering")
        existed = dest.is_file()
        if existed and hashlib.sha256(dest.read_bytes()).hexdigest() == entry["sha256"]:
            actions[stem] = "unchanged"
            continue
        temporary = dest.with_name(dest.name + ".tmp")
        try:
            temporary.write_bytes(data)
            temporary.replace(dest)
        finally:
            if temporary.exists():
                temporary.unlink()
        if hashlib.sha256(dest.read_bytes()).hexdigest() != entry["sha256"]:
            raise BindingError(f"installed figure {dest} does not match its source by SHA-256")
        actions[stem] = "replaced" if existed else "installed"
    return actions


def _mechanism_section_count(template_text: str) -> int:
    return len(re.findall(r"^### 3\.\d+ ", template_text, flags=re.MULTILINE))


# Tracks whose competitors are expected to hit a resource ceiling at high density.
# Every comparator reading cited from them must either sit inside a branch that
# asserts the comparator completed, or carry a withheld_as() fallback.
DISCLOSURE_TRACKS = ("B1", "B3")

# Acceptance detail that exists only where the narrow rule was applied: the N3
# file of either site and what the verdict roots read out of the packages.
VERDICT_DETAIL_RE = re.compile(r"^(?:local_)?n3\.|^(?:local_)?verdict\.(?:n3_|wal_|sdk_|r67_ok)")
# Fields of the benchmark root that every binding carries; every other field,
# and the whole retest root, exist only for a diagnostic benchmark.
BENCHMARK_ROOT_RE = re.compile(r"^(benchmark|retest)\.")
V3_ROOT_RE = re.compile(r"^v3\.(?!status$)")
BENCHMARK_ALWAYS_RE = re.compile(
    r"^benchmark\.(?:status|target_platform|role|build_commit|accepted_commit|n7_summary_sha256|hostname"
    r"|kernel_release|n0_fingerprint_sha256)$"
    r"|^benchmark\.os_release\.(?:id|version_id|pretty_name)$"
)
VERDICT_CITATION_RE = re.compile(r"^(?:qa|local|verdict|local_verdict)\.overall$")
# A line that binds the acceptance verdict may not also claim a pass in prose.
PASS_CLAIM_RE = re.compile(r"验收通过|验收全部通过|终验通过|验收 PASSED|结论 PASSED")
B3_RESULT_RE = re.compile(r"^summary\.tracks\.B3\.groups\[")


def _cited_paths(expr: str) -> list[str]:
    """The path an expression cites, or both arguments of its ratio-style function."""
    func_match = FUNC_CALL_RE.match(expr.strip())
    if func_match:
        return [argument.strip() for argument in _split_top_level(func_match.group(2), ",")]
    return [expr.strip()]


def _asserts(guards: tuple[tuple[bool, str, str, str], ...], path: str, literal: str) -> bool:
    """True where an enclosing branch states '<path> == <literal>' outright."""
    return any(
        not negated and guard_path == path and operator == "==" and guard_literal == literal
        for negated, guard_path, operator, guard_literal in guards
    )


def audit_template(template_text: str) -> dict[str, Any]:
    """Static audit of docs/TECHNICAL_REPORT.md against the SPEC-04 report contract."""
    errors: list[str] = []
    warnings: list[str] = []
    lines = template_text.splitlines()

    # 0. Fenced code is literal text: blank it out (keeping line numbers) before the
    #    conditional parser sees it, and lint handwritten quantities on prose lines.
    parse_lines: list[str] = []
    prose_lines: list[str] = []
    in_fence = False
    fence_lang = ""
    fence_start = 0
    fence_lines = 0
    mermaid_blocks = 0
    for idx, line in enumerate(lines, start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            if not in_fence:
                in_fence, fence_lang, fence_start, fence_lines = True, stripped[3:].strip().lower(), idx, 0
                if fence_lang == "mermaid":
                    mermaid_blocks += 1
            else:
                if fence_lang != "mermaid" and fence_lines > MAX_CODE_BLOCK_LINES:
                    errors.append(
                        f"Line {fence_start}: fenced '{fence_lang or 'text'}' block has "
                        f"{fence_lines} lines (limit <= {MAX_CODE_BLOCK_LINES})"
                    )
                in_fence, fence_lang = False, ""
            parse_lines.append("")
            continue
        if in_fence:
            fence_lines += 1
            if COND_MARKER_RE.search(line):
                errors.append(f"Line {idx}: conditional marker inside a fenced code block")
            parse_lines.append("")
            continue
        parse_lines.append(line)
        # Exclude Markdown tables and image links from the prose CJK budget.
        if not (stripped.startswith("|") or stripped.startswith("![")):
            prose_lines.append(line)
        clean_line = PLACEHOLDER_RE.sub("", line)
        stub = FORBIDDEN_STUB_RE.search(clean_line)
        if stub:
            errors.append(f"Line {idx}: forbidden stub token {stub.group(0)!r}")
        literal = clean_line
        for allowed in QUANTITY_ALLOWLIST:
            literal = literal.replace(allowed, "")
        quantity = HANDWRITTEN_QUANTITY_RE.search(literal)
        if quantity:
            where = "table" if stripped.startswith("|") else "prose"
            errors.append(
                f"Line {idx}: handwritten quantity {quantity.group(0)!r} in {where} outside a placeholder"
            )
    if in_fence:
        errors.append(f"Line {fence_start}: unclosed fenced code block")
    parse_text = "\n".join(parse_lines)

    broken = BROKEN_PLACEHOLDER_RE.search(parse_text)
    if broken:
        errors.append(
            f"Line {_line_of_offset(parse_text, broken.start())}: placeholder in single braces "
            f"({broken.group(0).strip()!r} ...) binds nothing; write it with double braces"
        )

    # 1. Parse conditionals and validate every placeholder where it is guarded.
    nodes: list[Any] = []
    guarded: list[tuple[int, tuple[tuple[bool, str, str, str], ...]]] = []
    try:
        nodes, guarded = scan_template(parse_text)
        validate_conditionals(nodes)
    except BindingError as exc:
        errors.append(str(exc))
    placeholders = 0
    roots_used: set[str] = set()
    expressions: set[str] = set()
    cited_competitors: set[tuple[str, str]] = set()
    binds_verdict: set[str] = set()  # 'qa' or 'local': the template binds that site's overall
    cites_b3_results = False
    optional_status = f"view.{OPTIONAL_TRACK}.status"
    for offset, guards in guarded:
        line = _line_of_offset(parse_text, offset)
        match = PLACEHOLDER_RE.match(parse_text, offset)
        try:
            parsed = parse_placeholder(match.group(1), line)
            roots_used |= validate_expression_syntax(parsed.expr, line)
            placeholders += 1
            expressions.add(parsed.expr)
            if _optional_measurement_paths(parsed.expr) and not _guards_assert_measured(guards, optional_status):
                errors.append(
                    f"Line {line}: a {OPTIONAL_TRACK} measurement is cited outside a branch guarded by "
                    f"'{optional_status} == measured'"
                )
            # Acceptance detail exists only under the narrow rule, the diagnostic
            # roots only for a diagnostic benchmark, and a pass is never typed.
            for candidate in _cited_paths(parsed.expr):
                if VERDICT_DETAIL_RE.search(candidate):
                    lane = "local_" if candidate.startswith("local_") else ""
                    if not _asserts(guards, f"{lane}verdict.status", VERDICT_LATENCY_ONLY):
                        errors.append(
                            f"Line {line}: acceptance detail ({candidate}) exists only under the narrow N3 "
                            f"rule; cite it inside a branch guarded by "
                            f"'{lane}verdict.status == {VERDICT_LATENCY_ONLY}'"
                        )
                if BENCHMARK_ROOT_RE.match(candidate) and not BENCHMARK_ALWAYS_RE.match(candidate):
                    if not _asserts(guards, "benchmark.status", BENCHMARK_DIAGNOSTIC):
                        errors.append(
                            f"Line {line}: {candidate} exists only for a diagnostic benchmark; cite it inside "
                            f"a branch guarded by 'benchmark.status == {BENCHMARK_DIAGNOSTIC}'"
                        )
                if V3_ROOT_RE.match(candidate):
                    if not _asserts(guards, "v3.status", V3_BOUND):
                        errors.append(
                            f"Line {line}: {candidate} exists only when a verified v3 bundle is bound; cite it inside "
                            f"a branch guarded by 'v3.status == {V3_BOUND}'"
                        )
                if VERDICT_CITATION_RE.match(candidate):
                    lane = "local_" if candidate.startswith("local") else ""
                    binds_verdict.add("local" if lane else "qa")
                    if PASS_CLAIM_RE.search(lines[line - 1]) and not _asserts(guards, f"{lane}verdict.status", VERDICT_PASSED):
                        errors.append(
                            f"Line {line}: this line binds the acceptance verdict and also claims a pass in "
                            f"prose; a pass may be stated only inside a branch guarded by "
                            f"'{lane}verdict.status == {VERDICT_PASSED}'"
                        )
                if B3_RESULT_RE.match(candidate):
                    cites_b3_results = True
            # A comparator reading of a disclosure track is protected when an
            # enclosing branch asserts that comparator completed, or when the
            # citation itself carries a withheld_as() fallback.
            leading = 0
            for fname, _ in parsed.filters:
                if fname not in FALLBACK_FILTERS:
                    break
                leading += 1
            for position, (fname, _) in enumerate(parsed.filters):
                if fname in FALLBACK_FILTERS and position >= leading:
                    errors.append(
                        f"Line {line}: filter {fname}() must come first, before any formatting filter"
                    )
            carries_withheld = any(fname == "withheld_as" for fname, _ in parsed.filters[:leading])
            for track, arm, paired in _cited_group_readings(parsed.expr):
                if track not in DISCLOSURE_TRACKS:
                    continue
                cited_competitors.add((track, arm) if arm else (track, None))
                arm_path = f"view.{track}.{arm}.status" if arm else "view.<track>.<arm>.status"
                if paired:
                    what = f"the paired statistics of {arm}" if arm else "paired statistics without a pair clause"
                else:
                    what = f"a reading of {arm}"
                if not (carries_withheld or (arm is not None and _guards_assert_complete(guards, arm_path))):
                    errors.append(
                        f"Line {line}: {track} cites {what} neither inside a branch guarded by "
                        f"'{arm_path} == complete' nor with a withheld_as() fallback"
                    )
        except BindingError as exc:
            errors.append(str(exc))
    stripped_of_placeholders = PLACEHOLDER_RE.sub("", parse_text)
    stray = UNCLOSED_BRACE_RE.search(stripped_of_placeholders)
    if stray:
        line = _line_of_offset(stripped_of_placeholders, stray.start())
        errors.append(f"Line {line}: stray or unclosed brace token {stray.group(0)!r}")

    # 2. Every optional or fail-prone citation needs a branch that discloses it.
    conditional_blocks = 0
    if nodes:
        conditional_blocks = sum(1 for _ in _iter_blocks(nodes))
        if not _uses_condition(nodes, optional_status, "not_run"):
            errors.append(
                f"the template has no branch for an unrun {OPTIONAL_TRACK} "
                f"(no condition compares {optional_status} with 'not_run')"
            )
        for track, arm in sorted(cited_competitors, key=lambda item: (item[0], item[1] or "")):
            if arm is not None and not _uses_condition(nodes, f"view.{track}.{arm}.status", ARM_COMPLETE):
                errors.append(
                    f"{track} cites {arm} readings but has no branch disclosing an incomplete {arm} "
                    f"(no condition compares view.{track}.{arm}.status with '{ARM_COMPLETE}')"
                )
        # The verdict is bound as the evidence states it, so the template must
        # be able to say what a latency-only failure is.
        for site in sorted(binds_verdict):
            verdict_path = "local_verdict.status" if site == "local" else "verdict.status"
            if not _uses_condition(nodes, verdict_path, VERDICT_LATENCY_ONLY):
                errors.append(
                    f"the template binds the {site} acceptance verdict but has no branch for a run that "
                    f"failed on nothing but the N3 read-latency gate "
                    f"(no condition compares {verdict_path} with '{VERDICT_LATENCY_ONLY}')"
                )
        if cites_b3_results and not _uses_condition(nodes, "view.B3.recovery_status", RECOVERY_UNVERIFIED):
            errors.append(
                f"B3 results are cited but the template has no branch for an AIOS arm that left healthy "
                f"branches undone after recovery (no condition compares view.B3.recovery_status with "
                f"'{RECOVERY_UNVERIFIED}')"
            )

    # 3. Check required sections, figures, tables, clauses, and mechanism diagrams.
    missing_sections = [section for section in REQUIRED_SECTIONS if section not in template_text]
    if missing_sections:
        errors.append(f"Missing required sections: {missing_sections}")

    for stem in REQUIRED_FIGURES:
        if stem not in template_text:
            errors.append(f"Missing required figure reference: {stem}")
            continue
        if not re.search(r"!\[[^\]]*\]\([^)\n]*" + re.escape(stem) + r"\.(?:svg|png)\s*\)", template_text):
            errors.append(f"Figure {stem} is named but never embedded as a Markdown image")

    missing_tables = [tbl for tbl in REQUIRED_TABLES if tbl not in template_text]
    if missing_tables:
        errors.append(f"Missing required tables: {missing_tables}")

    missing_clauses = [c for c in REQUIRED_CLAUSES if c not in template_text]
    if missing_clauses:
        errors.append(f"Missing required contest clauses: {missing_clauses}")

    sections = _mechanism_section_count(template_text)
    if sections < REQUIRED_MECHANISM_SECTIONS:
        errors.append(
            f"Section 3 defines {sections} mechanism subsections "
            f"(requires >= {REQUIRED_MECHANISM_SECTIONS})"
        )
    if mermaid_blocks < MIN_MERMAID_BLOCKS:
        errors.append(f"Only {mermaid_blocks} Mermaid diagram(s) (requires >= {MIN_MERMAID_BLOCKS})")

    # 4. Platform identity must be bound, and the retired platform must stay retired.
    missing_platform = [path for path in REQUIRED_PLATFORM_PATHS if path not in expressions]
    if missing_platform:
        errors.append(f"Platform identity is not bound to evidence: {missing_platform}")
    retired = RETIRED_PLATFORM_RE.search(template_text)
    if retired:
        line = _line_of_offset(template_text, retired.start())
        errors.append(f"Line {line}: retired acceptance platform {retired.group(0)!r} must not appear")
    for idx, line in enumerate(lines, start=1):
        if LOCAL_PLACEHOLDER_RE.search(line) and not any(marker in line for marker in LOCAL_LANE_MARKERS):
            errors.append(
                f"Line {idx}: developer-machine evidence is cited without labelling the line "
                f"with one of {LOCAL_LANE_MARKERS}"
            )

    # 5. Character count: the longest branch of every conditional chain, so the
    #    figure is an upper bound on any single rendered variant.
    variant = longest_variant(nodes) if nodes else parse_text
    variant_prose = [
        line
        for line in variant.splitlines()
        if not (line.strip().startswith("|") or line.strip().startswith("!["))
    ]
    prose_cjk = len(CJK_RE.findall(PLACEHOLDER_RE.sub("", "\n".join(variant_prose))))
    total_cjk = len(CJK_RE.findall(PLACEHOLDER_RE.sub("", variant)))
    whole_cjk = len(CJK_RE.findall(PLACEHOLDER_RE.sub("", parse_text)))

    if prose_cjk < CJK_MIN_CHARS or prose_cjk > CJK_MAX_CHARS:
        warnings.append(
            f"Prose CJK count {prose_cjk} outside target band [{CJK_MIN_CHARS}, {CJK_MAX_CHARS}] "
            f"(total CJK including tables: {total_cjk})"
        )

    return {
        "ok": len(errors) == 0,
        "placeholders": placeholders,
        "roots_used": sorted(roots_used),
        "conditional_blocks": conditional_blocks,
        "mermaid_blocks": mermaid_blocks,
        "mechanism_sections": sections,
        "prose_cjk": prose_cjk,
        "total_cjk": total_cjk,
        "template_cjk_all_branches": whole_cjk,
        "errors": errors,
        "warnings": warnings,
    }


def _iter_blocks(nodes: list[Any]):
    for node in nodes:
        if not isinstance(node, str):
            yield node
            yield from _iter_blocks([child for branch in node.branches for child in branch])


# ----------------------------------------------------------------------------------
# Self-test fixtures. They mirror the documents written by benchmarks_v2/analyze.py,
# benchmarks_v2/run_all.py (_provenance, _target_provenance) and
# tools/FINAL_CHECK_RUST.sh (write_summary), so the self-test exercises the real
# key layout. Every value is synthetic and stays in memory.
# ----------------------------------------------------------------------------------

_FIXTURE_HOST = "selftest-host.invalid"
_FIXTURE_KERNEL = "0.0.0-selftest"
# The official fixture mirrors the approved degradation: an openEuler 24.03 host
# whose kernel answers the Landlock syscall with ENOSYS. The ID keeps the capital
# E that the target's /etc/os-release really carries, so the self-test exercises
# the case-insensitive match.
_FIXTURE_OS = {"id": "openEuler", "version_id": "24.03", "pretty_name": "openEuler 24.03 (LTS) (synthetic fixture)"}
_FIXTURE_CPU = "Synthetic Selftest CPU"
_FIXTURE_LANDLOCK_UNSUPPORTED = {"passed": False, "enforced": False, "errno": 38, "status": LANDLOCK_UNSUPPORTED}
_FIXTURE_LOCAL_HOST = "selftest-devbox.invalid"
_FIXTURE_LOCAL_KERNEL = "0.0.0-selftest-dev"
_FIXTURE_LOCAL_OS = {"id": "ubuntu", "version_id": "0", "pretty_name": "Selftest Ubuntu (synthetic fixture)"}
_FIXTURE_LANDLOCK_STRICT = {"passed": True, "evidence": {"kernel_abi": 3, "scope": "capability_probe"}}


def _fixture_zip_probe() -> dict[str, Any]:
    """Mirrors the row the audited ZIP sandbox probe prints on a degraded host."""
    return {
        "sandbox": {
            "no_new_privs_applied": True,
            "rlimits_applied": True,
            "landlock_enforced": False,
            "landlock_degradation": ZIP_EQUIVALENT_PREFIX + " CLONE_NEWNET+CLONE_NEWNS+pivot_root_ro equivalent",
            "namespaces_applied": ["user", "mount", "network", "pivot_root_ro", "pid_children", "ipc"],
        },
        "zip_unpacked_test_passed": True,
        "isolated_filesystem_and_tcp_probes_passed": True,
        "worker_reclaimed": True,
    }
_FIXTURE_N0_SHA = "a" * 64
_FIXTURE_STEPS = (
    "00_preflight",
    "01_verify_manifest",
    "02_copy_workdir",
    "02a_cargo_fmt",
    "02b_cargo_clippy",
    "03_offline_build",
    "04_offline_test",
    "05_abi_binaries",
    "06_delegated_regression",
    "07_delegated_validate",
    "08_standalone_smoke",
    "09_summary",
)


def _percentile(ordered: list[float], fraction: float) -> float:
    """numpy's default linear interpolation."""
    position = (len(ordered) - 1) * fraction
    low = math.floor(position)
    high = math.ceil(position)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def _fixture_distribution(values: list[float], rng: random.Random) -> dict[str, Any] | None:
    if not values:
        return None
    ordered = sorted(float(value) for value in values)
    resampled = [
        statistics.median(rng.choices(ordered, k=len(ordered))) for _ in range(200)
    ]
    resampled.sort()
    return {
        "n": len(ordered),
        "median": _percentile(ordered, 0.50),
        "p50": _percentile(ordered, 0.50),
        "p95": _percentile(ordered, 0.95),
        "p99": _percentile(ordered, 0.99),
        "iqr": _percentile(ordered, 0.75) - _percentile(ordered, 0.25),
        "bootstrap_median_ci95": [_percentile(resampled, 0.025), _percentile(resampled, 0.975)],
    }


def _fixture_wilcoxon_p(differences: list[float]) -> float | None:
    """Exact two-sided signed-rank p-value (ties averaged, zeros dropped)."""
    kept = [value for value in differences if value != 0]
    count = len(kept)
    if count == 0:
        return None
    magnitudes = [abs(value) for value in kept]
    ranks = [
        sum(1 for other in magnitudes if other < value) + (magnitudes.count(value) + 1) / 2
        for value in magnitudes
    ]
    total = sum(ranks)
    observed = min(
        sum(rank for rank, value in zip(ranks, kept) if value > 0),
        sum(rank for rank, value in zip(ranks, kept) if value < 0),
    )
    extreme = 0
    for mask in range(1 << count):
        plus = sum(ranks[index] for index in range(count) if mask >> index & 1)
        if min(plus, total - plus) <= observed:
            extreme += 1
    return min(1.0, 2.0 * extreme / (1 << count))


def _fixture_paired(blocks: dict[str, dict[int, list[float]]], pair: tuple[str, ...]) -> dict[str, Any]:
    native, reference = blocks[pair[0]], blocks[pair[1]]
    differences = [
        statistics.median(native[repeat]) - statistics.median(reference[repeat])
        for repeat in sorted(native.keys() & reference.keys())
        if len(native[repeat]) == len(reference[repeat]) == 2
    ]
    return {
        "median_difference_ns": _fixture_distribution(differences, random.Random(7)),
        "wilcoxon_p": _fixture_wilcoxon_p(differences),
        "paired_blocks": len(differences),
    }


def _fixture_group(records: list[dict[str, Any]], pair: tuple[str, ...], required_blocks: int, rng: random.Random) -> dict[str, Any]:
    by_arm: dict[str, list[dict[str, Any]]] = {arm: [] for arm in pair}
    blocks: dict[str, dict[int, list[float]]] = {arm: defaultdict(list) for arm in pair}
    for record in records:
        if record["status"] == "measured":
            by_arm[record["arm"]].append(record)
            blocks[record["arm"]][record["repeat"]].append(record["latency_ns"])
    grouped: dict[str, Any] = {}
    for arm, rows in by_arm.items():
        grouped[arm] = {"measured_runs": len(rows)}
        for metric in ("latency_ns", "work_batch_ns", "restart_to_verified_work_ns", "pss_bytes", "jain_index"):
            grouped[arm][metric] = _fixture_distribution([row[metric] for row in rows if row.get(metric) is not None], rng)
        grouped[arm]["cgroup_memory_peak_bytes"] = _fixture_distribution([row["cgroup_v2"]["memory_peak_bytes"] for row in rows], rng)
        grouped[arm]["request_ttft_ns"] = _fixture_distribution(
            [sample["ttft_ns"] for row in rows for sample in row.get("samples", ()) if "ttft_ns" in sample], rng
        )
        grouped[arm]["urgent_completion_ns"] = _fixture_distribution(
            [sample for row in rows for sample in row.get("urgent_completion_ns", {}).values()], rng
        )
        grouped[arm]["healthy_branch_rate"] = _fixture_distribution(
            [row["healthy_branches_completed"] / row["healthy_branches_total"] for row in rows if "healthy_branches_total" in row],
            rng,
        )
        grouped[arm]["duplicate_effects"] = (
            sum(row["duplicate_effects"] for row in rows) if any("duplicate_effects" in row for row in rows) else None
        )
        for metric in ("ipc_wire_bytes", "application_payload_argument_bytes", "ipc_receiver_control_bytes"):
            grouped[arm][metric] = _fixture_distribution([row[metric] for row in rows if row.get(metric) is not None], rng)
        grouped[arm]["merged_memory_peak_upper_bound_bytes"] = _fixture_distribution(
            [row["merged_memory_peak_upper_bound_bytes"] for row in rows if row.get("merged_memory_peak_upper_bound_bytes") is not None],
            rng,
        )
    paired = _fixture_paired(blocks, pair)
    failed = [record for record in records if record["status"] != "measured"]
    return {
        "status": "measured" if paired["paired_blocks"] == required_blocks else "incomplete",
        "arms": grouped,
        "paired": paired,
        "failed_runs": len(failed),
        "failed_with_pids_limit_events": sum(
            record.get("cgroup_v2", {}).get("pids_events", {}).get("max", 0) > 0 for record in failed
        ),
        "failed_with_oom_kill": sum(
            record.get("cgroup_v2", {}).get("memory_events", {}).get("oom_kill", 0) > 0 for record in failed
        ),
        "timed_out_runs": sum(bool(record.get("timed_out")) for record in failed),
    }


def _fixture_write_summary(
    records: list[dict[str, Any]],
    provenance: dict[str, Any],
    planned: Counter[str],
    seed: int,
    requested: tuple[str, ...] = TRACKS,
) -> dict[str, Any]:
    """Port of analyze.write_summary over synthetic raw records."""
    grouped: dict[tuple[str, str, tuple[str, ...]], list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        if not record["warmup"]:
            parameters = json.dumps(record["parameters"], sort_keys=True)
            grouped[(record["track"], parameters, tuple(record["pair"]))].append(record)
    tracks: dict[str, Any] = {}
    for track in TRACKS:
        groups = []
        for (kind, parameters, pair), rows in grouped.items():
            if kind != track:
                continue
            rng = random.Random(f"{seed}:{track}:{parameters}:{pair}")
            groups.append(
                {
                    "parameters": json.loads(parameters),
                    "pair": list(pair),
                    **_fixture_group(rows, pair, provenance["repeats_abba"], rng),
                }
            )
        if groups:
            complete = all(group["status"] == "measured" for group in groups)
            status = "measured" if len(groups) == planned.get(track, len(groups)) and complete else "incomplete"
            reason = None
        else:
            status, reason = "not_run", NOT_RUN_REASONS[track]
        tracks[track] = {
            "status": status, "reason": reason, "requested": track in requested, "groups": groups
        }
    return {
        "schema": SUMMARY_SCHEMA,
        "provenance": provenance,
        "tracks": tracks,
        "kpi_gate_verdict": "not_evaluated",
        "vs_baseline_v0": None,
    }


def _fixture_plan(with_paid: bool = True) -> list[tuple[str, dict[str, Any], tuple[str, ...]]]:
    """The default run_all.make_plan matrix plus, optionally, a paid-provider track."""
    plan = []
    for count in (1, 8, 16, 32, 64, 128):
        for comparator in ("python", "docker", "ray"):
            plan.append(("B1", {"agents": count}, ("aios", comparator)))
    for comparator in ("langgraph", "autogen", "asyncio"):
        plan.append(("B2", {"urgent": 16, "background": 2, "slo_ms": 200}, ("aios", comparator)))
    for fault in ("F1", "F2", "F3", "F4", "F5"):
        for comparator in ("langgraph", "autogen", "ray"):
            plan.append(("B3", {"fault": fault, "healthy_branches": 8}, ("aios", comparator)))
    for consumers in (2, 4, 8, 16, 32):
        for payload in (100_000, 2**20, 8 * 2**20):
            for comparator in ("langgraph", "autogen"):
                plan.append(("B4", {"consumers": consumers, "bytes": payload}, ("aios", comparator)))
    for concurrent in (32, 64, 128):
        for comparator in ("langgraph", "autogen"):
            plan.append(("B5A", {"concurrency": concurrent}, ("aios", comparator)))
    if with_paid:
        for comparator in ("langgraph", "autogen"):
            plan.append(("B5B", {"provider": "deepseek"}, ("aios", comparator)))
    plan.append(("B6", {"agents": 1, "ablation": "A6"}, ("aios", "python")))
    return plan


def _capped_competitor_faults(
    track: str, params: dict[str, Any], arm: str, repeat: int, position: int
) -> dict[str, Any] | None:
    """The shape of a run where competitors exhaust the shared pids quota.

    In B1, Ray fails from N=16 and Docker at N=128, every failed run carrying
    a pids-limit event; one Ray F5 recovery fails without any classification.
    """
    if track == "B1" and (
        (arm == "ray" and params["agents"] >= 16) or (arm == "docker" and params["agents"] == 128)
    ):
        return {
            "status": "failed", "returncode": 1, "timed_out": False,
            "stderr_tail": "synthetic self-test: could not create process (pids.max)",
            "cgroup_v2": {"pids_events": {"max": 1}},
        }
    if track == "B3" and arm == "ray" and params["fault"] == "F5" and repeat == 3 and position == 0:
        return {
            "status": "failed", "returncode": 1, "timed_out": False,
            "stderr_tail": "synthetic self-test: recovery did not verify in time",
        }
    return None


def _fixture_sample(rng: random.Random, track: str, arm: str, params: dict[str, Any]) -> dict[str, Any]:
    def around(base: float, spread: float = 0.08) -> float:
        return base * (1.0 + rng.uniform(-spread, spread))

    native = arm == "aios"
    size = params.get("agents", params.get("consumers", params.get("concurrency", 1)))
    mib = float(2**20)
    sample: dict[str, Any]
    if track == "B1":
        cold = {"aios": 4.0e6 * size**0.25, "python": 24e6 * size**0.6, "docker": 340e6 + 44e6 * size, "ray": 260e6 + 28e6 * size}[arm]
        tree = {"aios": (3.2 + 0.6 * size) * mib, "python": (14 + 5.5 * size) * mib, "docker": (30 + 22 * size) * mib, "ray": (170 + 9 * size) * mib}[arm]
        sample = {
            "latency_ns": around(cold),
            "work_batch_ns": around(1.5e6 * size**0.5),
            "restart_to_verified_work_ns": around(cold / size + 4e6),
            "pss_bytes": int(around(tree)),
            "restart_policy": "synthetic self-test policy",
            "tool_result": {"synthetic": True},
        }
        if arm == "docker":
            sample["merged_memory_peak_upper_bound_bytes"] = int(around(tree * 1.25))
    elif track == "B2":
        urgent = {"aios": 40e6, "langgraph": 420e6, "autogen": 510e6, "asyncio": 260e6}[arm]
        latencies = [around(urgent, 0.35) for _ in range(16)]
        hits = [sum(1 for value in latencies[index::4] if value <= 200e6) for index in range(4)]
        sample = {
            "latency_ns": statistics.median(latencies),
            "urgent_completion_ns": {f"urgent-{index:02}": value for index, value in enumerate(latencies)},
            "slo_ns": 200_000_000,
            "urgent_slo_hits": sum(hits),
            "urgent_slo_jobs": 16,
            "jain_index": sum(hits) ** 2 / (4 * sum(hit**2 for hit in hits)) if any(hits) else None,
            "jain_basis": "synthetic self-test basis",
            "background_workloads_completed": [90, 92],
            "pss_bytes": int(around(120 * mib)),
        }
    elif track == "B3":
        fault = params["fault"]
        if fault == "F5":
            healthy = {"aios": 8, "langgraph": 8, "autogen": 0, "ray": 8 - rng.randint(0, 3)}[arm]
            sample = {
                "latency_ns": around({"aios": 20e6, "langgraph": 60e6, "autogen": 45e6, "ray": 55e6}[arm]),
                "healthy_branches_completed": healthy,
                "healthy_branches_total": 8,
                "duplicate_effects": {"aios": 0, "langgraph": 0, "autogen": 1, "ray": 8 - healthy}[arm],
                "fault_scope": "synthetic self-test scope",
                "checkpoint_mode": "synthetic",
            }
        else:
            healthy = 8 if native or rng.random() < 0.8 else 7
            sample = {
                "latency_ns": around(30e6),
                "healthy_branches_completed": healthy,
                "healthy_branches_total": 8,
                "fault_evidence": {"synthetic": True},
                "fault_scope": "synthetic self-test scope",
            }
        sample["pss_bytes"] = int(around(110 * mib))
    elif track == "B4":
        payload, readers = params["bytes"], params["consumers"]
        if native:
            tree, wire, control, argument = 18 * mib + payload * 1.3 + 0.05 * mib * readers, 420 * readers, 96 * readers, 0
            latency = 3e6 + payload / 2e3
        else:
            tree, wire, control = 30 * mib + payload * readers * (1.15 if arm == "langgraph" else 1.3), None, None
            argument, latency = readers * payload, 20e6 + payload * readers / 5e7
        sample = {
            "latency_ns": around(latency),
            "pss_bytes": int(around(tree)),
            "application_payload_argument_bytes": argument,
            "ipc_wire_bytes": wire,
            "ipc_receiver_control_bytes": control,
            "context_sha256": "f" * 64,
            "acl_denied": native,
            "mechanism": "synthetic self-test mechanism",
        }
    elif track in ("B5A", "B5B"):
        if track == "B5A":
            ttft = {"aios": 110e6, "langgraph": 300e6, "autogen": 380e6}[arm] * (1 + size / 512)
            samples = [{"ttft_ns": around(ttft, 0.25), "completion_ns": around(ttft + 15e6, 0.25)} for _ in range(size)]
            tree = (40 + 0.2 * size) * mib if native else (90 + 1.1 * size) * mib
        else:
            samples = [{"ttft_ns": around(600e6, 0.2), "completion_ns": around(4.0e9 if native else 6.5e9, 0.2)}]
            tree = (38 if native else 190) * mib
        sample = {
            "latency_ns": statistics.median(item["ttft_ns"] for item in samples) if track == "B5A" else samples[0]["completion_ns"],
            "samples": samples,
            "provider": "synthetic self-test fixture; no remote API or model token evidence",
            "pss_bytes": int(around(tree)),
        }
    else:
        sample = {
            "latency_ns": around({"aios": 1.4e6, "python": 0.8e6}[arm], 0.15),
            "pss_bytes": int(around((2.9 if native else 14.0) * mib)),
            "native_enforcement": "cgroup_v2" if native else None,
            "tool_result": {"synthetic": True},
        }
    sample["cgroup_v2"] = {
        "memory_peak_bytes": int(sample["pss_bytes"] * 1.25),
        "pids_peak": 24,
        "cpu_stat": {"usage_usec": 2_000_000},
        "memory_events": {"oom_kill": 0},
        "pids_events": {"max": 0},
        "pressure_total_usec": {},
    }
    return sample


def _fixture_records(
    seed: int,
    slowdown: float = 1.0,
    *,
    with_paid: bool = True,
    faults: Callable[[str, dict[str, Any], str, int, int], dict[str, Any] | None] | None = None,
) -> tuple[list[dict[str, Any]], Counter[str]]:
    rng = random.Random(seed)
    records: list[dict[str, Any]] = []
    planned: Counter[str] = Counter()
    for track, params, pair in _fixture_plan(with_paid):
        planned[track] += 1
        for repeat in range(-2, 10):
            first, second = pair if repeat % 2 == 0 else tuple(reversed(pair))
            for position, arm in enumerate((first, second, second, first)):
                sample = _fixture_sample(rng, track, arm, params)
                for key in ("latency_ns", "work_batch_ns", "restart_to_verified_work_ns"):
                    if key in sample:
                        sample[key] *= slowdown
                record = {
                    "run_id": f"{track.lower()}-{len(records):06d}",
                    "track": track,
                    "parameters": params,
                    "pair": list(pair),
                    "arm": arm,
                    "repeat": repeat,
                    "position": position,
                    "warmup": repeat < 0,
                    "status": "measured",
                    "returncode": 0,
                    "timed_out": False,
                    "stderr_tail": "",
                    **sample,
                }
                failure = faults(track, params, arm, repeat, position) if faults and repeat >= 0 else None
                if failure is not None:
                    cgroup = {**record["cgroup_v2"], **failure.get("cgroup_v2", {})}
                    record.update(failure)
                    record["cgroup_v2"] = cgroup
                records.append(record)
    return records, planned


def _fixture_qa(
    seed_char: str,
    commit: str,
    artifacts: dict[str, str],
    *,
    host: str = _FIXTURE_HOST,
    kernel_release: str = _FIXTURE_KERNEL,
    os_release: dict[str, str] = _FIXTURE_OS,
    landlock: dict[str, Any] = _FIXTURE_LANDLOCK_UNSUPPORTED,
) -> dict[str, Any]:
    evidence = "/synthetic-selftest-evidence"
    strict = landlock["passed"]
    return {
        "schema": QA_SCHEMA,
        "overall": "PASSED",
        "failed_step": None,
        "failed_reason": None,
        "capability_profile": STRICT_PROFILE if strict else LANDLOCK_ENOSYS_PROFILE,
        "degraded_capabilities": [] if strict else [LANDLOCK_GATE],
        "landlock_abi": dict(landlock),
        "zip_namespace_probe": None if strict else _fixture_zip_probe(),
        "git": {"git_commit": commit, "git_branch": "main", "git_dirty": False, "binding_source": "git"},
        "hardware_fingerprint": {
            "path": f"{evidence}/N0/nuc_env_fingerprint.json",
            "sha256": _FIXTURE_N0_SHA,
            "hostname": host,
            "user": "selftest",
            "uid": 1000,
            "os_release": {**os_release, "raw": f"ID={os_release['id']}\n"},
            "kernel_release": kernel_release,
            "cpu_model_name": _FIXTURE_CPU,
            "logical_cpus": 8,
            "memory_total_bytes": 8 * 1024**3,
        },
        "manifest": {"path": "/synthetic-selftest-workdir/FILES.sha256", "sha256": "b" * 64, "verified_files": 1234},
        "toolchain": {"rustc": "rustc 0.0.0-selftest", "cargo": "cargo 0.0.0-selftest"},
        "binaries": [
            {"name": name.removesuffix(".so"), "bytes": 1, "sha256": digest, "abi_ok": True}
            for name, digest in artifacts.items()
        ],
        "steps": [
            {
                "seq": index,
                "id": step,
                "title": f"Synthetic self-test step {step}",
                "status": "pass",
                "exit_code": 0,
                "seconds": 1,
                "log": f"{evidence}/logs/{index:02d}_{step}.log",
            }
            for index, step in enumerate(_FIXTURE_STEPS, start=1)
        ],
        "evidence": {
            **{
                stage: {
                    "path": f"{evidence}/{stage}/synthetic.json",
                    "sha256": _FIXTURE_N0_SHA if stage == "N0" else "c" * 64,
                    "status": "produced",
                    "binding": "git",
                    "related": [],
                }
                for stage in ("N0", "N1", "N2", "N3", "N4", "N5", "N6")
            },
            "N7": {"path": f"{evidence}/N7/final_summary.json", "sha256": None, "status": "produced", "binding": "git", "related": ["steps.jsonl"]},
        },
        "expectations": {"tests": 123, "skipped_allowed": 0},
        "credentials": {"env_vars_scrubbed": [], "findings": 0},
        "workdir": {"path": "/synthetic-selftest-workdir", "kept": False},
    }


def _fixture_gates(landlock: dict[str, Any]) -> dict[str, Any]:
    """Mirrors tools/verify_phase2_kernel_gates.py on a host whose other gates pass."""
    passed = landlock["passed"]
    return {
        "schema": GATES_SCHEMA,
        "precondition": {"ok": True, "reason_code": None, "detail": "", "controllers": [], "checks": []},
        "gates": {
            "freeze_thaw": {"passed": True, "evidence": {"frozen": {"frozen": "1"}, "thawed": {"frozen": "0"}}},
            "pidfd_exit": {"passed": True, "evidence": {"pidfd_exit_ready": True}},
            "cgroup_pressure": {"passed": True, "evidence": {"cpu": {"some": {"avg10": 0.0}}}},
            LANDLOCK_GATE: dict(landlock),
            "sealed_memfd": {"passed": True, "evidence": {"seals": 15, "write_denied": True, "payload_bytes": 16384}},
            "scm_rights": {"passed": True, "evidence": {"sealed": True, "sha256": "a" * 64, "control_bytes": 48}},
        },
        "capability_profile": STRICT_PROFILE if passed else LANDLOCK_ENOSYS_PROFILE,
        "degraded_capabilities": [] if passed else [LANDLOCK_GATE],
        "passed": passed,
        "accepted": True,
    }


def _fixture_provenance(commit: str, artifacts: dict[str, str], acceptance_digest: str) -> dict[str, Any]:
    """Mirrors run_all._provenance merged with run_all._target_provenance."""
    return {
        "source_commit": commit,
        "source_manifest_sha256": "b" * 64,
        "artifacts_sha256": dict(artifacts),
        "harness_sha256": {"analyze.py": "d" * 64, "run_all.py": "e" * 64},
        "platform": "Linux-0.0.0-selftest-x86_64",
        "python": "3.12.0",
        "packages": {
            "langgraph": "0.0.0-selftest",
            "langgraph-checkpoint-sqlite": "0.0.0-selftest",
            "autogen-agentchat": "0.0.0-selftest",
            "ray": "0.0.0-selftest",
            "tiktoken": "0.0.0-selftest",
        },
        "docker_image": "python@sha256:" + "5" * 64,
        "docker_image_id": "sha256:" + "5" * 64,
        "hostname": _FIXTURE_HOST,
        "repeats_abba": 10,
        "warmup_abba": 2,
        "sample_memory_ceiling_bytes": 1536 * 2**20,
        "sample_pids_ceiling": 768,
        "b2_cpu_milli_ceiling": 2000,
        "b4_context_transport": "sealed-arena",
        "b4_reference_delivery": "process-payload",
        "platform_role": OFFICIAL_PLATFORM_ROLE,
        "target_platform": DEFAULT_TARGET_PLATFORM,
        "capability_profile": LANDLOCK_ENOSYS_PROFILE,
        "degraded_capabilities": [LANDLOCK_GATE],
        "hardware_fingerprint": {
            "schema": FINGERPRINT_SCHEMA,
            "sha256": _FIXTURE_N0_SHA,
            "hostname": _FIXTURE_HOST,
            "kernel_release": _FIXTURE_KERNEL,
            "os_release": dict(_FIXTURE_OS),
        },
        "acceptance_summary_sha256": acceptance_digest,
        # run_all.py declares no scope statement for B2; mirror that key set exactly.
        "scope_limits": {track: f"Synthetic self-test scope statement for {track}." for track in TRACKS if track != "B2"},
    }


def _fixture_artifacts(seed_char: str) -> dict[str, str]:
    return {name: seed_char * 64 for name in BENCHMARK_BINARIES}


def _build_self_test_fixtures() -> dict[str, Any]:
    """Synthetic evidence shaped like the real documents; every value stays in memory."""
    qa = _fixture_qa("9", "1" * 40, _fixture_artifacts("4"))
    qa_bytes = json.dumps(qa, ensure_ascii=False, indent=2).encode("utf-8") + b"\n"
    qa_digest = hashlib.sha256(qa_bytes).hexdigest()

    records, planned = _fixture_records(seed=2026)
    provenance = {**_fixture_provenance("1" * 40, _fixture_artifacts("4"), qa_digest), "planned_groups": dict(planned)}
    summary = _fixture_write_summary(records, provenance, planned, seed=11)

    # The no-paid-credential run in which competitors exhaust the shared pids quota:
    # B5B is neither requested nor planned, Ray and Docker fail at high density.
    capped_records, capped_planned = _fixture_records(
        seed=2026, with_paid=False, faults=_capped_competitor_faults
    )
    capped_provenance = {
        **_fixture_provenance("1" * 40, _fixture_artifacts("4"), qa_digest),
        "planned_groups": dict(capped_planned),
    }
    capped = _fixture_write_summary(
        capped_records, capped_provenance, capped_planned, seed=11,
        requested=tuple(track for track in TRACKS if track != OPTIONAL_TRACK),
    )

    # Failures that are not a clean threshold: Ray fails at N=16 and N=64 but
    # finishes N=32 and N=128, and Docker fails at every density.
    def spotty_faults(
        track: str, params: dict[str, Any], arm: str, repeat: int, position: int
    ) -> dict[str, Any] | None:
        if track == "B1" and arm == "docker":
            return _capped_competitor_faults(track, {"agents": 128}, arm, repeat, position)
        if track == "B1" and arm == "ray" and params["agents"] in (16, 64):
            return _capped_competitor_faults(track, params, arm, repeat, position)
        return None

    spotty_records, spotty_planned = _fixture_records(seed=2026, with_paid=False, faults=spotty_faults)
    spotty = _fixture_write_summary(
        spotty_records,
        {
            **_fixture_provenance("1" * 40, _fixture_artifacts("4"), qa_digest),
            "planned_groups": dict(spotty_planned),
        },
        spotty_planned,
        seed=11,
        requested=tuple(track for track in TRACKS if track != OPTIONAL_TRACK),
    )

    # The paid track ran, but one of its comparators failed every run without a
    # classified cause: planned and incomplete, which is neither measured nor unrun.
    def paid_faults(
        track: str, params: dict[str, Any], arm: str, repeat: int, position: int
    ) -> dict[str, Any] | None:
        if track == OPTIONAL_TRACK and arm == "autogen":
            return {
                "status": "failed", "returncode": 1, "timed_out": False,
                "stderr_tail": "synthetic self-test: provider error",
            }
        return None

    paid_records, paid_planned = _fixture_records(seed=2026, faults=paid_faults)
    paid_partial = _fixture_write_summary(
        paid_records,
        {**_fixture_provenance("1" * 40, _fixture_artifacts("4"), qa_digest), "planned_groups": dict(paid_planned)},
        paid_planned,
        seed=11,
    )

    v0_records, v0_planned = _fixture_records(seed=101, slowdown=1.6)
    v0_provenance = {
        **_fixture_provenance("2" * 40, _fixture_artifacts("8"), "7" * 64),
        "planned_groups": dict(v0_planned),
        "b4_context_transport": "persistent-ref",
    }
    baseline = _fixture_write_summary(v0_records, v0_provenance, v0_planned, seed=13)

    # The developer machine: same accepted commit, strict profile, Landlock ABI present.
    local = _fixture_qa(
        "6",
        "1" * 40,
        _fixture_artifacts("6"),
        host=_FIXTURE_LOCAL_HOST,
        kernel_release=_FIXTURE_LOCAL_KERNEL,
        os_release=_FIXTURE_LOCAL_OS,
        landlock=_FIXTURE_LANDLOCK_STRICT,
    )
    figures = {
        stem: {
            "sha256": hashlib.sha256(_FIXTURE_FIGURE_SVG.format(stem=stem).encode("utf-8")).hexdigest(),
            "bytes": len(_FIXTURE_FIGURE_SVG.format(stem=stem).encode("utf-8")),
        }
        for stem in REQUIRED_FIGURES
    }
    return {
        "summary": summary,
        "capped": capped,
        "spotty": spotty,
        "paid_partial": paid_partial,
        "qa": qa,
        "qa_digest": qa_digest,
        "baseline": baseline,
        "gates": _fixture_gates(_FIXTURE_LANDLOCK_UNSUPPORTED),
        "local": local,
        "local_gates": _fixture_gates(_FIXTURE_LANDLOCK_STRICT),
        "figures": figures,
        "qa_bytes": qa_bytes,
    }


def _expect_binding_error(label: str, action, needle: str) -> bool:
    try:
        action()
    except BindingError as exc:
        if needle not in str(exc):
            print(f"Self-test case {label!r} failed for the wrong reason: {exc}", file=sys.stderr)
            return False
        return True
    print(f"Self-test case {label!r} did not fail closed", file=sys.stderr)
    return False


def _copied(value: Any) -> Any:
    """A deep copy of the JSON-shaped parts; anything else (a Path) is kept as it is."""
    if isinstance(value, dict):
        return {key: _copied(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copied(item) for item in value]
    return value


def _mutated(payload: dict[str, Any], *path: Any, value: Any) -> dict[str, Any]:
    try:
        clone = json.loads(json.dumps(payload))
    except TypeError:
        clone = _copied(payload)  # an evidence package keeps its root Path beside its JSON files
    cursor = clone
    for key in path[:-1]:
        cursor = cursor[key]
    cursor[path[-1]] = value
    return clone


def _removed(payload: dict[str, Any], *path: Any) -> dict[str, Any]:
    """Return a deep copy of payload with the node at path deleted."""
    clone = json.loads(json.dumps(payload))
    cursor = clone
    for key in path[:-1]:
        cursor = cursor[key]
    del cursor[path[-1]]
    return clone


def _group_index(summary: dict[str, Any], track: str, comparator: str, **params: Any) -> int:
    for index, group in enumerate(summary["tracks"][track]["groups"]):
        if group["pair"] == ["aios", comparator] and all(group["parameters"].get(k) == v for k, v in params.items()):
            return index
    raise AssertionError(f"no {track} group for aios+{comparator} {params}")


_FIXTURE_FIGURE_SVG = '<svg xmlns="http://www.w3.org/2000/svg" data-selftest="{stem}"/>'


# ----------------------------------------------------------------------------------
# Evidence packages of the narrow rule, the diagnostic binding and the retest.
# The fixtures mirror tools/n3_web_stress.py, the R6.7 / WAL / SDK reports and the
# packaging of a diagnostic run. The self-test writes them to disk so that the
# loaders, the manifest check and the file-time check are exercised as well.
# ----------------------------------------------------------------------------------

_FIXTURE_DIAGNOSTIC_SCOPE = "Target diagnostic only. Manifest verifies file integrity; strict complete-sample seal was refused."
_FIXTURE_DIAGNOSTIC_CONTEXT = "Diagnostic retained build; N7 certification failed and this run is not official acceptance."
_FIXTURE_RETEST_SCOPE = "Independent target diagnostic smoke; not N7 certification and not the full ABBA benchmark."
# The diagnostic package is written with file times of 2026-01-01; the acceptance
# it is bound to started a day later.
_FIXTURE_ACCEPTANCE_STARTED = "2026-01-02T00:00:00Z"
_FIXTURE_PACKAGE_EPOCH = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc).timestamp()
_FIXTURE_LATE_EPOCH = datetime.datetime(2026, 1, 3, tzinfo=datetime.timezone.utc).timestamp()


def _fixture_json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")


def _fixture_digest(payload: Any) -> str:
    return hashlib.sha256(_fixture_json_bytes(payload)).hexdigest()


def _fixture_binary(doc: dict[str, Any], name: str) -> str:
    return next(row["sha256"] for row in doc["binaries"] if row["name"] == name)


def _fixture_read_batch(concurrency: int, p95_ms: float) -> dict[str, Any]:
    """One read batch of tools/n3_web_stress.py with every request answered."""
    return {
        "method": "GET",
        "route": "/api/status",
        "sample_count": concurrency,
        "concurrency_requested": concurrency,
        "http_200": concurrency,
        "error_count": 0,
        "timeout_count": 0,
        "latency_http_200_ms": {"p50": p95_ms * 0.9, "p95": p95_ms, "p99": p95_ms * 1.01},
        "client_timing_breakdown_ms": {
            "connect_through_write": {"p50": p95_ms * 0.3, "p95": p95_ms * 0.37, "p99": p95_ms * 0.38},
            "after_write_through_eof": {"p50": p95_ms * 0.6, "p95": p95_ms * 0.69, "p99": p95_ms * 0.7},
        },
    }


def _fixture_n3(*, passed: bool, p95_ms: float, aiosd_sha256: str, failing: tuple[str, ...] = ()) -> dict[str, Any]:
    """Mirrors tools/n3_web_stress.py: nine gates, two read batches, one submit batch."""
    gates = {gate: True for gate in N3_REQUIRED_GATES}
    for gate in failing:
        gates[gate] = False
    return {
        "target_requested": "aiosd",
        "scope": "native-candidate",
        "model_source": "loopback-synthetic-chat-completions",
        "paid_calls": 0,
        "read_p95_limit_ms": 5.0,
        "request_timeout_seconds": 10,
        "concurrency_observation": "synthetic self-test observation",
        "gates": gates,
        "passed": passed,
        "read_batches": [_fixture_read_batch(N3_STRESS_CONCURRENCY, p95_ms), _fixture_read_batch(1000, p95_ms * 16)],
        "submit_batch": {
            "status_counts": {"200": 1, "409": 9}, "http_200": 1, "sample_count": 10,
            "error_count": 0, "timeout_count": 0,
        },
        "profile_switches": [{"round": index, "turn_status": 200} for index in (1, 2, 3)],
        "artifact": {"zip_digest_verified": True, "source_digest_verified": True, "source_file_count": 3},
        "fixture_calls": 4,
        "fixture_rejected": 0,
        "synthetic_marker_leaks": {"responses": 0, "pages": 0, "artifacts": 0},
        "target_identity": {"target": "aiosd", "executable_sha256": aiosd_sha256},
    }


def _fixture_acceptance_package(doc: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The N3, R6.7, WAL, SDK and N0 files of one acceptance.

    The N7 fixture records placeholder digests; this returns the package together
    with a copy of the N7 whose recorded stage digests match its files.
    """
    aiosd, native = _fixture_binary(doc, "aiosd"), _fixture_binary(doc, "_aios_native")
    hardware = doc["hardware_fingerprint"]
    passed = doc["overall"] == "PASSED"
    cells = [
        {"entry": entry, "query": query, "status": "pass"}
        for entry in ("local", "callback", "http")
        for query in ("llm", "memory", "storage", "tool")
    ]
    files = {
        "n3": _fixture_n3(
            passed=passed, p95_ms=3.2 if passed else 7.5, aiosd_sha256=aiosd,
            failing=() if passed else (N3_LATENCY_GATE,),
        ),
        "r67": {"schema": R67_SCHEMA, "ok": True, "mcp": {"ok": True}},
        "wal": {
            "schema": WAL_SCHEMA, "passed": True,
            "points": [{"fault_point": f"after_round_{index}", "passed": True} for index in (1, 2, 3)],
        },
        "sdk": {
            "expected": 24,
            "passed": 24,
            "runs": [
                {"backend": "python", "exit_code": 0, "rows": cells},
                {"backend": "rust", "exit_code": 0, "extension_sha256": native, "rows": [dict(cell) for cell in cells]},
            ],
            "standalone": {
                "status": "pass", "exit_code": 0, "binary_sha256": aiosd,
                "rows": [{"entry": "aiosd", "query": query, "status": "pass"} for query in ("llm", "memory", "storage", "tool")],
            },
        },
        "n0": {
            "schema": FINGERPRINT_SCHEMA,
            "hostname": hardware["hostname"],
            "kernel": {"release": hardware["kernel_release"]},
            "os_release": {key: hardware["os_release"][key] for key in OS_RELEASE_KEYS},
            "git": {"git_commit": doc["git"]["git_commit"]},
            "generated_at_utc": _FIXTURE_ACCEPTANCE_STARTED,
        },
    }
    package: dict[str, Any] = {"root": Path("/synthetic-selftest-evidence")}
    for key, payload in files.items():
        package[key] = payload
        package[f"{key}_sha256"] = _fixture_digest(payload)
    bound = json.loads(json.dumps(doc))
    for key, stage in (("n3", "N3"), ("r67", "N5"), ("wal", "N6")):
        bound["evidence"][stage]["sha256"] = package[f"{key}_sha256"]
    bound["evidence"]["N6"]["related"] = [SDK_MATRIX_FILE]
    bound["evidence"]["N0"]["sha256"] = package["n0_sha256"]
    bound["hardware_fingerprint"]["sha256"] = package["n0_sha256"]
    return bound, package


def _fixture_latency_failed(doc: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The same acceptance stopped at the smoke step by the N3 read-latency gate only."""
    failed = json.loads(json.dumps(doc))
    failed["overall"] = "FAILED"
    failed["failed_step"] = N3_SMOKE_STEP
    failed["failed_reason"] = "N3 web stress failed; see N3/n3_web_stress.json"
    kept = (*N3_STEPS_BEFORE_SMOKE, N3_SMOKE_STEP)
    failed["steps"] = [step for step in failed["steps"] if step["id"] in kept]
    for step in failed["steps"]:
        if step["id"] == N3_SMOKE_STEP:
            step["status"], step["exit_code"] = "fail", 101
    failed["evidence"]["N4"] = {**failed["evidence"]["N4"], "status": NOT_PRODUCED, "sha256": None}
    return _fixture_acceptance_package(failed)


def _with_package_file(
    package: dict[str, Any], doc: dict[str, Any], key: str, payload: Any, *, restage: bool = True
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Replace one package file; with ``restage`` the N7 copy records its new digest.

    A test thereby reaches the rule behind the digest check; without ``restage``
    the N7 keeps the old digest and the file must be refused as foreign.
    """
    package = {**package, key: payload, f"{key}_sha256": _fixture_digest(payload)}
    doc = json.loads(json.dumps(doc))
    if restage:
        if key == "n0":
            doc["hardware_fingerprint"]["sha256"] = package["n0_sha256"]
            doc["evidence"]["N0"]["sha256"] = package["n0_sha256"]
        else:
            doc["evidence"][{"n3": "N3", "r67": "N5", "wal": "N6"}[key]]["sha256"] = package[f"{key}_sha256"]
    return doc, package


def _starved_competitors_faults(
    track: str, params: dict[str, Any], arm: str, repeat: int, position: int
) -> dict[str, Any] | None:
    """The shape of a target-host run.

    Ray runs out of memory (and partly of pids) from N=32, Docker hits pids.max at
    N=128, and the AIOS arm of an old build leaves the F5 healthy branches undone
    although every one of its samples ran.
    """
    if track == "B1" and arm == "ray" and params["agents"] >= 32:
        pids = params["agents"] == 32 or (params["agents"] == 64 and repeat < 6)
        return {
            "status": "failed", "returncode": 1, "timed_out": False,
            "stderr_tail": "synthetic self-test: worker killed by OOM killer",
            "cgroup_v2": {"pids_events": {"max": 2 if pids else 0}, "memory_events": {"oom_kill": 3}},
        }
    if track == "B1" and arm == "docker" and params["agents"] == 128:
        return _capped_competitor_faults(track, params, arm, repeat, position)
    if track == "B3" and arm == "aios" and params["fault"] == "F5":
        return {"healthy_branches_completed": 0, "duplicate_effects": 0, "recovery_exit_code": 1, "latency_ns": 20_000_000}
    return None


def _fixture_developer_provenance(planned: dict[str, int]) -> dict[str, Any]:
    """What run_all._provenance records without the target-evidence binding."""
    return {
        "source_commit": None,
        "source_manifest_sha256": "c" * 64,
        "artifacts_sha256": _fixture_artifacts("5"),
        "harness_sha256": {"analyze.py": "d" * 64, "run_all.py": "e" * 64},
        "platform": f"Linux-{_FIXTURE_KERNEL}-x86_64",
        "python": "3.12.0",
        "packages": {
            "langgraph": "0.0.0-selftest",
            "langgraph-checkpoint-sqlite": "0.0.0-selftest",
            "autogen-agentchat": "0.0.0-selftest",
            "ray": "0.0.0-selftest",
            "tiktoken": "0.0.0-selftest",
        },
        "docker_image": "python@sha256:" + "5" * 64,
        "docker_image_id": "sha256:" + "5" * 64,
        "hostname": _FIXTURE_HOST,
        "repeats_abba": 10,
        "warmup_abba": 2,
        "sample_memory_ceiling_bytes": 1536 * 2**20,
        "sample_pids_ceiling": 768,
        "b2_cpu_milli_ceiling": 2000,
        "b4_context_transport": "sealed-arena",
        "b4_reference_delivery": "process-payload",
        "platform_role": DEVELOPER_PLATFORM_ROLE,
        "scope_limits": {track: f"Synthetic self-test scope statement for {track}." for track in TRACKS if track != "B2"},
        "planned_groups": dict(planned),
    }


def _fixture_diagnostic_summary() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    records, planned = _fixture_records(seed=2026, with_paid=False, faults=_starved_competitors_faults)
    summary = _fixture_write_summary(
        records, _fixture_developer_provenance(planned), planned, seed=11,
        requested=tuple(track for track in TRACKS if track != OPTIONAL_TRACK),
    )
    return summary, records


def _fixture_diagnostic_files(summary: dict[str, Any], records: list[dict[str, Any]]) -> dict[str, bytes]:
    provenance = summary["provenance"]
    context = "\n".join(
        [
            _FIXTURE_DIAGNOSTIC_CONTEXT,
            "9" * 40,
            f"{provenance['source_manifest_sha256']}  /synthetic/source/FILES.sha256",
            *[f"{digest}  /synthetic/artifacts/{name}" for name, digest in provenance["artifacts_sha256"].items()],
        ]
    ) + "\n"
    return {
        "summary.json": _fixture_json_bytes(summary) + b"\n",
        "provenance.json": _fixture_json_bytes(provenance) + b"\n",
        "runs.jsonl": b"".join(_fixture_json_bytes(record) + b"\n" for record in records),
        DIAGNOSTIC_SCOPE_FILE: _FIXTURE_DIAGNOSTIC_SCOPE.encode(),
        DIAGNOSTIC_CONTEXT_FILE: context.encode(),
        DIAGNOSTIC_SEAL_LOG: b"Cannot seal synthetic: Collection includes missing or incomplete tracks\n",
        **{f"figures/{stem}.svg": _FIXTURE_FIGURE_SVG.format(stem=stem).encode() for stem in REQUIRED_FIGURES},
    }


def _fixture_retest(qa: dict[str, Any], provenance: dict[str, Any]) -> dict[str, bytes]:
    """A same-commit paired retest: three pairs, one ABBA round, no warm-up."""
    records: list[dict[str, Any]] = []
    for comparator in ("langgraph", "autogen", "ray"):
        for position, arm in enumerate(("aios", comparator, comparator, "aios")):
            native = arm == "aios"
            records.append(
                {
                    "run_id": f"b3-retest-{len(records):04x}", "track": RETEST_TRACK,
                    "parameters": {"fault": "F5", "healthy_branches": 8}, "pair": ["aios", comparator], "arm": arm,
                    "repeat": 0, "position": position, "warmup": False, "status": "measured", "returncode": 0,
                    "timed_out": False, "latency_ns": 160_000_000 if native else 2_000_000_000,
                    "healthy_branches_completed": 8, "healthy_branches_total": 8,
                    "duplicate_effects": 0 if native else 1, "recovery_exit_code": 0, "recovery_error": [],
                }
            )
    retest_provenance = {
        **{key: provenance[key] for key in (
            "platform", "python", "packages", "docker_image_id", "sample_memory_ceiling_bytes",
            "sample_pids_ceiling", "b2_cpu_milli_ceiling", "hostname",
        )},
        "source_commit": None,
        "source_manifest_sha256": qa["manifest"]["sha256"],
        "artifacts_sha256": {name: _fixture_binary(qa, name.removesuffix(".so")) for name in BENCHMARK_BINARIES},
        "repeats_abba": 1,
        "warmup_abba": 0,
        "scope": RETEST_SCOPE,
        "planned_groups": {RETEST_TRACK: 3},
    }
    summary = {
        "scope": RETEST_SCOPE, "records": len(records), "native_records": 6, "native_passed": True,
        "zero_orphan_samples": True, "comparison_arms": ["autogen", "langgraph", "ray"],
    }
    return {
        "summary.json": _fixture_json_bytes(summary),
        "provenance.json": _fixture_json_bytes(retest_provenance),
        "runs.jsonl": b"".join(_fixture_json_bytes(record) + b"\n" for record in records),
        "source_commit": (qa["git"]["git_commit"] + "\n").encode(),
        DIAGNOSTIC_SCOPE_FILE: _FIXTURE_RETEST_SCOPE.encode(),
        "smoke.log": b"synthetic self-test smoke log\n",
    }


def _fixture_developer_baseline(baseline: dict[str, Any]) -> dict[str, Any]:
    """Baseline v0 as it lies in the repository: a developer measurement of another host."""
    developer = json.loads(json.dumps(baseline))
    provenance = developer["provenance"]
    for key in ("target_platform", "hardware_fingerprint", "acceptance_summary_sha256", "capability_profile", "degraded_capabilities"):
        provenance.pop(key, None)
    provenance.update(
        platform_role=DEVELOPER_PLATFORM_ROLE,
        hostname=_FIXTURE_LOCAL_HOST,
        platform=f"Linux-{_FIXTURE_LOCAL_KERNEL}-x86_64",
    )
    return developer


def _write_package(root: Path, files: dict[str, bytes], *, epoch: float | None = None) -> None:
    """Lay files out under root and seal them with an EVIDENCE.sha256 carrying './' prefixes."""
    root.mkdir(parents=True)
    for name, data in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        if epoch is not None:
            os.utime(path, (epoch, epoch))
    entries = {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}
    (root / FIGURE_SEAL_NAME).write_text(
        "".join(f"{digest}  ./{name}\n" for name, digest in sorted(entries.items())), encoding="utf-8"
    )


def _acceptance_files(package: dict[str, Any]) -> dict[str, bytes]:
    """The files of an acceptance package as tools/FINAL_CHECK_RUST.sh lays them out."""
    return {
        N3_STRESS_FILE: _fixture_json_bytes(package["n3"]),
        R67_FEATURES_FILE: _fixture_json_bytes(package["r67"]),
        WAL_FILE: _fixture_json_bytes(package["wal"]),
        SDK_MATRIX_FILE: _fixture_json_bytes(package["sdk"]),
        N0_FINGERPRINT_FILE: _fixture_json_bytes(package["n0"]),
        # listed by N7 as related evidence of the summary and of stage N1
        "steps.jsonl": b"",
        "N1/verify_tree.json": b"{}\n",
    }


# What the real template must say, and must not say, in each final-binding mode.
# Every needle is template text; bound values are checked by the value cases above.
_DIAGNOSTIC_VARIANT: dict[str, list[str]] = {
    "must_contain": [
        "验收结论 `FAILED`",
        "唯一未过项为 N3 读时延门禁（第 4.2 节）",
        "本次基准是验收之前完成的一次诊断运行",
        "**未过项如实说明。**",
        "门禁上限未放宽，验收结论因此保持 `FAILED`，本报告不将其记为通过",
        "N4 原生冒烟因快速失败而未产出（`not_produced`）",
        "开发机上这同一轮验收的结论为 `FAILED`",
        "**同一主机上的配对复测。**",
        "结果原样保留，不被复测覆盖",
        "健康分支未完成，这一组的时延与配对差不构成性能结论，本报告不予给出",
        "图中 F5 一列 AIOS 的三个单元对应下文所述未完成的恢复",
        "本报告因此不做 v0 到当前版本的前后差值，也不在任何跨主机的读数之间求差",
        "N3 读时延门禁在目标机与开发机上都未达标，是已知的未达标项（第 4.2 节）",
    ],
    "must_not_contain": [
        "个步骤全部通过",
        "验收结论 `PASSED`",
        "协调者被 `SIGKILL` 后重启恢复，累计重复副作用",
        "F5 的恢复时延中位数（AIOS / LangGraph / AutoGen / Ray）为",
        "再以其 release 产物运行评测并出图",
        "两份证据在主机、内核、发行版、源码提交与四个产物摘要上逐一核对",
        "终版的降幅为",
        "前后对照以同一目标平台上封存的 Baseline v0 为锚，比较 AIOS 臂在改造前后的读数",
    ],
}
_LATENCY_VARIANT: dict[str, list[str]] = {
    "must_contain": [
        "验收结论 `FAILED`",
        "唯一未过项为 N3 读时延门禁（第 4.2 节）",
        "**未过项如实说明。**",
        "开发机上这同一轮验收的结论为 `FAILED`",
        "F5 的恢复时延中位数（AIOS / LangGraph / AutoGen / Ray）为",
        "两份证据在主机、内核、发行版、源码提交与四个产物摘要上逐一核对",
        "N3 读时延门禁在目标机与开发机上都未达标，是已知的未达标项（第 4.2 节）",
    ],
    "must_not_contain": [
        "个步骤全部通过",
        "验收结论 `PASSED`",
        "诊断运行",
        "**同一主机上的配对复测。**",
        "健康分支未完成，这一组的时延与配对差不构成性能结论",
    ],
}


def _self_test_packages(tmp: Path, fx: dict[str, Any], template_path: Path | None) -> tuple[list[str], dict[str, Any]]:
    """The narrow rule on both sites, the diagnostic binding, the retest and the final --check."""
    problems: list[str] = []
    counted: Counter = Counter()

    def render(text: str, **overrides: Any) -> tuple[str, dict[str, Any]]:
        options: dict[str, Any] = {"summary": fx["capped"], "gates": fx["gates"], "figures": fx["figures"]}
        options.update(overrides)
        rendered, _, identity = render_document(text, **options)
        return rendered, identity

    def expect(label: str, text: str, expected: str, **overrides: Any) -> None:
        counted["value"] += 1
        try:
            rendered = render(text, **overrides)[0]
        except BindingError as exc:
            problems.append(f"{label}: refused: {exc}")
            return
        if rendered != expected:
            problems.append(f"{label}: rendered {rendered!r}, expected {expected!r}")

    def refused(label: str, text: str, needle: str, **overrides: Any) -> None:
        counted["refused"] += 1
        try:
            rendered = render(text, **overrides)[0]
        except BindingError as exc:
            if needle not in str(exc):
                problems.append(f"{label}: refused for another reason: {exc}")
            return
        problems.append(f"{label}: did not fail closed and rendered {rendered!r}")

    # --- The narrow rule, in memory: the same acceptance failing on the N3 gate only ---
    qa_failed, acceptance = _fixture_latency_failed(fx["qa"])
    local_failed, local_acceptance = _fixture_latency_failed(fx["local"])
    qa_digest = _fixture_digest(qa_failed)
    summary = _mutated(
        _mutated(fx["capped"], "provenance", "acceptance_summary_sha256", value=qa_digest),
        "provenance", "hardware_fingerprint", "sha256", value=qa_failed["hardware_fingerprint"]["sha256"],
    )
    narrow = dict(
        summary=summary, qa=qa_failed, qa_digest=qa_digest, acceptance=acceptance,
        local=local_failed, local_gates=fx["local_gates"], local_acceptance=local_acceptance,
        allow_latency_only=True,
    )

    def narrow_with(**changes: Any) -> dict[str, Any]:
        return {**narrow, **changes}

    aiosd = _fixture_binary(qa_failed, "aiosd")
    recital = "、".join(
        f"`{step}` 为 {'fail' if step == N3_SMOKE_STEP else 'pass'}" for step in (*N3_STEPS_BEFORE_SMOKE, N3_SMOKE_STEP)
    )
    expect(
        "narrow: the verdict is the recorded failure, never a pass",
        "<!-- if verdict.status == latency_only_fail -->{{verdict.overall}} {{verdict.failed_step}} "
        "{{verdict.steps_passed | int}}/{{verdict.steps_total | int}} {{verdict.n4_status}}<!-- else -->passed<!-- /if -->",
        "FAILED 08_standalone_smoke 10/11 not_produced",
        **narrow,
    )
    expect(
        "narrow: the one failing gate with its real p95 and timing breakdown",
        "{{verdict.n3_gates_passed | int}}/{{verdict.n3_gates_total | int}} {{verdict.n3_limit_ms | fixed(1)}} "
        "{{verdict.n3_p95_ms | fixed(3)}} {{verdict.n3_connect_write_p95_ms | fixed(3)}} "
        "{{verdict.n3_after_write_p95_ms | fixed(3)}}",
        "8/9 5.0 7.500 2.775 5.175",
        **narrow,
    )
    expect("narrow: WAL and SDK tallies", "{{verdict.wal_points_passed | int}}/{{verdict.wal_points_total | int}} {{verdict.sdk_rows_passed | int}}/{{verdict.sdk_rows_total | int}}", "3/3 24/24", **narrow)
    expect("narrow: every step recited from N7", "{{verdict.step_results}}", recital, **narrow)
    expect("narrow: the developer machine carries the same verdict", "开发机（非验收证据）<!-- if local_verdict.status == latency_only_fail -->{{local_verdict.overall}} {{local_verdict.n3_p95_ms | fixed(3)}}<!-- /if -->", "开发机（非验收证据）FAILED 7.500", **narrow)
    expect("narrow: the N3 file itself", "<!-- if verdict.status == latency_only_fail -->{{n3.gates.rust_read_160_p95_at_most_5ms | json}} {{n3.read_batches[concurrency_requested=160].http_200 | int}} {{n3.submit_batch.status_counts.409 | int}}<!-- /if -->", "false 160 9", **narrow)
    expect(
        "narrow: N4 produced behind the smoke step is not a failure",
        "<!-- if verdict.status == latency_only_fail -->{{verdict.overall}} {{verdict.n4_status}}<!-- /if -->",
        "FAILED produced",
        **narrow_with(qa=_mutated(qa_failed, "evidence", "N4", "status", value="produced")),
    )

    passed_qa, passed_acceptance = _fixture_acceptance_package(fx["qa"])
    expect(
        "passed: a passing acceptance with its package",
        "<!-- if verdict.status == passed -->{{verdict.overall}} {{verdict.n3_gates_passed | int}}/{{verdict.n3_gates_total | int}}<!-- else -->failed<!-- /if -->",
        "PASSED 9/9",
        summary=None, qa=passed_qa, acceptance=passed_acceptance,
    )

    refused("narrow rule off: a FAILED acceptance is refused", "{{qa.overall}}", "qa.overall is 'FAILED'", **narrow_with(allow_latency_only=False))
    refused("narrow rule: no acceptance package was read", "{{qa.overall}}", "none was read", **narrow_with(acceptance=None))
    refused(
        "narrow rule: a second failing step", "{{qa.overall}}", "every step but",
        **narrow_with(qa=_mutated(qa_failed, "steps", 4, "status", value="fail")),
    )
    refused(
        "narrow rule: the failing step is not the smoke step", "{{qa.overall}}", "the only failing step the narrow rule admits",
        **narrow_with(qa=_mutated(qa_failed, "failed_step", value="07_delegated_validate")),
    )
    refused(
        "narrow rule: a step before the smoke step missing", "{{qa.overall}}", "the narrow rule checks every step before",
        **narrow_with(qa=_removed(qa_failed, "steps", 4)),
    )
    refused(
        "narrow rule: an evidence stage not produced", "{{qa.overall}}", "not produced",
        **narrow_with(qa=_mutated(qa_failed, "evidence", "N3", "status", value=NOT_PRODUCED)),
    )
    for label, key, payload, needle in (
        (
            "a second failing N3 gate", "n3",
            _fixture_n3(passed=False, p95_ms=7.5, aiosd_sha256=aiosd, failing=(N3_LATENCY_GATE, "zero_marker_leaks")),
            "the N3 gates failing are",
        ),
        (
            "the latency gate passing although the step failed", "n3",
            _fixture_n3(passed=False, p95_ms=7.5, aiosd_sha256=aiosd),
            "the N3 gates failing are none",
        ),
        (
            "a p95 inside the limit under a failed latency gate", "n3",
            _fixture_n3(passed=False, p95_ms=4.9, aiosd_sha256=aiosd, failing=(N3_LATENCY_GATE,)),
            "is not above its limit",
        ),
        (
            "N3 claiming an overall pass", "n3",
            _fixture_n3(passed=True, p95_ms=7.5, aiosd_sha256=aiosd, failing=(N3_LATENCY_GATE,)),
            "although step",
        ),
        (
            "N3 stressing another aiosd", "n3",
            _fixture_n3(passed=False, p95_ms=7.5, aiosd_sha256="0" * 64, failing=(N3_LATENCY_GATE,)),
            "not the accepted binary",
        ),
        ("the R6.7 verification failing", "r67", {"schema": R67_SCHEMA, "ok": False}, "R6.7 feature verification"),
        (
            "a WAL fault point not passing", "wal",
            {"schema": WAL_SCHEMA, "passed": True, "points": [{"fault_point": "a", "passed": True}, {"fault_point": "b", "passed": False}]},
            "WAL crash recovery",
        ),
    ):
        doc, package = _with_package_file(acceptance, qa_failed, key, payload)
        refused(f"narrow rule: {label}", "{{qa.overall}}", needle, **narrow_with(qa=doc, acceptance=package))
    for label, mutate_sdk, needle in (
        ("the SDK matrix one cell short", lambda sdk: {**sdk, "passed": 23}, "SDK contract matrix"),
        ("the SDK matrix running another aiosd", lambda sdk: {**sdk, "standalone": {**sdk["standalone"], "binary_sha256": "0" * 64}}, "not the accepted binary"),
        ("the SDK matrix without the accepted extension", lambda sdk: {**sdk, "runs": [sdk["runs"][0], {**sdk["runs"][1], "extension_sha256": "0" * 64}]}, "did not load the accepted _aios_native"),
    ):
        # N7 lists the matrix without a digest, so the file itself is what is checked.
        sdk = mutate_sdk(acceptance["sdk"])
        refused(
            f"narrow rule: {label}", "{{qa.overall}}", needle,
            **narrow_with(acceptance={**acceptance, "sdk": sdk, "sdk_sha256": _fixture_digest(sdk)}),
        )
    foreign = _fixture_n3(passed=False, p95_ms=9.9, aiosd_sha256=aiosd, failing=(N3_LATENCY_GATE,))
    refused(
        "an N3 file that is not the one N7 hashed", "{{qa.overall}}", "it is not the file this acceptance ran on",
        **narrow_with(acceptance={**acceptance, "n3": foreign, "n3_sha256": _fixture_digest(foreign)}),
    )
    doc, package = _with_package_file(acceptance, qa_failed, "n0", _mutated(acceptance["n0"], "hostname", value="other-selftest-host.invalid"))
    refused("an N0 fingerprint of another host", "{{qa.overall}}", "N0 fingerprint disagrees", **narrow_with(qa=doc, acceptance=package))
    refused(
        "the developer lane failed without the narrow rule", "{{local.capability_profile}}", "local.overall is 'FAILED'",
        summary=fx["capped"], qa=fx["qa"], qa_digest=fx["qa_digest"],
        local=local_failed, local_gates=fx["local_gates"], allow_latency_only=False,
    )
    refused(
        "the developer lane failing on the gate without its package", "{{local.capability_profile}}", "local: the narrow N3 rule is checked",
        **narrow_with(local_acceptance=None),
    )
    foreign_local = _fixture_n3(passed=False, p95_ms=9.9, aiosd_sha256=_fixture_binary(local_failed, "aiosd"), failing=(N3_LATENCY_GATE,))
    refused(
        "a developer-machine N3 file that is not the one its N7 hashed", "{{local.capability_profile}}",
        "it is not the file this acceptance ran on",
        **narrow_with(local_acceptance={**local_acceptance, "n3": foreign_local, "n3_sha256": _fixture_digest(foreign_local)}),
    )

    # --- A B3 group whose AIOS arm left healthy branches undone is no result ---
    f5 = next(
        index for index, group in enumerate(fx["capped"]["tracks"]["B3"]["groups"])
        if group["parameters"]["fault"] == "F5" and group["pair"] == ["aios", "langgraph"]
    )
    stale = _mutated(fx["capped"], "tracks", "B3", "groups", f5, "arms", "aios", "healthy_branch_rate", "median", value=0.0)
    passed_lane = dict(summary=stale, qa=fx["qa"], qa_digest=fx["qa_digest"])
    expect(
        "stale F5: the recovery status from the summary alone",
        "{{view.B3.recovery_status}} {{view.B3.aios.unfinished_work_groups | int}} {{view.B3.aios.unfinished_work_at | join}} {{view.B3.aios.complete_groups | int}}",
        "unverified 1 F5 15",
        **passed_lane,
    )
    expect(
        "stale F5: rates and duplicate counts stay readable",
        "{{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.healthy_branch_rate.median | pct(1)}} "
        "{{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.duplicate_effects | int}} "
        "{{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].arms.aios.latency_ns.median | ns_to_ms(2)}}",
        "0.0% 0 " + render("{{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].arms.aios.latency_ns.median | ns_to_ms(2)}}", **passed_lane)[0],
        **passed_lane,
    )
    f5_group = "summary.tracks.B3.groups[pair=aios+langgraph,fault=F5]"
    for label, citation in (
        ("the AIOS latency", f"{{{{{f5_group}.arms.aios.latency_ns.median | ns_to_ms(2)}}}}"),
        ("a comparator latency", f"{{{{{f5_group}.arms.langgraph.latency_ns.median | ns_to_ms(2)}}}}"),
        ("the paired statistics", f"{{{{{f5_group}.paired.wilcoxon_p | pval}}}}"),
        ("a ratio over the group", f"{{{{ratio({f5_group}.arms.langgraph.latency_ns.p95, {f5_group}.arms.aios.latency_ns.p95) | x(1)}}}}"),
    ):
        refused(f"stale F5: {label} is withheld", citation, "did not complete its healthy branches", **passed_lane)
    healthy_latency = render(
        f"{{{{{f5_group}.arms.aios.latency_ns.median | ns_to_ms(2)}}}}",
        summary=fx["capped"], qa=fx["qa"], qa_digest=fx["qa_digest"],
    )[0]
    expect(
        "verified recovery: the same citation is a result again",
        "{{view.B3.recovery_status}} " + f"{{{{{f5_group}.arms.aios.latency_ns.median | ns_to_ms(2)}}}}",
        "verified " + healthy_latency,
        summary=fx["capped"], qa=fx["qa"], qa_digest=fx["qa_digest"],
    )

    # --- Counters that do not cover every failed run prove nothing by themselves ---
    def split_faults(
        track: str, params: dict[str, Any], arm: str, repeat: int, position: int
    ) -> dict[str, Any] | None:
        failure = _starved_competitors_faults(track, params, arm, repeat, position)
        if failure and track == "B1" and params["agents"] == 64:
            # the pids events and the OOM kills fall on different runs
            failure["cgroup_v2"] = {
                "pids_events": {"max": 2 if repeat < 6 else 0},
                "memory_events": {"oom_kill": 0 if repeat < 6 else 3},
            }
        return failure

    split_records, split_planned = _fixture_records(seed=2026, with_paid=False, faults=split_faults)
    split = _fixture_write_summary(
        split_records, _fixture_developer_provenance(split_planned), split_planned, seed=11,
        requested=tuple(track for track in TRACKS if track != OPTIONAL_TRACK),
    )
    ray64 = next(
        group for group in split["tracks"]["B1"]["groups"]
        if group["pair"] == ["aios", "ray"] and group["parameters"]["agents"] == 64
    )
    if (ray64["failed_runs"], ray64["failed_with_pids_limit_events"], ray64["failed_with_oom_kill"]) != (20, 12, 8):
        problems.append(f"self-test: the split-ceiling fixture is not shaped as intended: {ray64['failed_runs']} {ray64['failed_with_pids_limit_events']} {ray64['failed_with_oom_kill']}")
    if build_track_view(split)["B1"]["ray"]["status"] != ARM_INCOMPLETE:
        problems.append("self-test: two partial counters were taken as proof of a resource ceiling")
    if build_track_view(split, replays=_replay_runs(split, split_records, strict=True))["B1"]["ray"]["status"] != ARM_CAPPED:
        problems.append("self-test: replayed raw samples did not settle the resource ceiling")

    # --- Packages on disk: the loaders, the manifest, the file times, the retest ---
    bench = tmp / "bench"
    diag_summary, diag_records = _fixture_diagnostic_summary()
    _write_package(bench, _fixture_diagnostic_files(diag_summary, diag_records), epoch=_FIXTURE_PACKAGE_EPOCH)
    retest_dir = tmp / "retest"
    _write_package(retest_dir, _fixture_retest(passed_qa, diag_summary["provenance"]))
    diagnostic = load_diagnostic_benchmark(bench / "summary.json")
    retest = load_f5_retest(retest_dir)
    dev_baseline = _fixture_developer_baseline(fx["baseline"])
    diag = dict(
        summary=diag_summary, qa=passed_qa, qa_digest=_fixture_digest(passed_qa), acceptance=passed_acceptance,
        baseline=dev_baseline, benchmark_mode=BENCHMARK_DIAGNOSTIC, diagnostic=diagnostic, retest=retest,
    )

    def diag_with(**changes: Any) -> dict[str, Any]:
        return {**diag, **changes}

    def diag_provenance(**changes: Any) -> dict[str, Any]:
        """The diagnostic summary and its provenance file changed together."""
        summary = diag_summary
        for key, value in changes.items():
            summary = _mutated(summary, "provenance", key, value=value)
        return diag_with(summary=summary, diagnostic={**diagnostic, "provenance": summary["provenance"]})

    groups = sum(diag_summary["provenance"]["planned_groups"].values())
    samples = groups * 12 * 4
    failed = 80  # Ray at N=32, 64 and 128, Docker at N=128: four groups of twenty measured runs
    measured = groups * 10 * 4 - failed
    expect(
        "diagnostic: identity from the package, the acceptance and N0",
        "<!-- if benchmark.status == diagnostic -->{{benchmark.role}} {{benchmark.build_commit | short_sha(12)}} "
        "{{benchmark.samples | comma_int}} {{benchmark.measured_samples | comma_int}} {{benchmark.failed_samples | int}} "
        "{{benchmark.warmup_samples | int}} {{benchmark.finished_at_utc}} {{benchmark.acceptance_started_at_utc}} "
        "{{benchmark.n0_fingerprint_sha256 | short_sha(12)}}<!-- else -->official<!-- /if -->",
        f"{DEVELOPER_PLATFORM_ROLE} {'9' * 12} {samples:,} {measured:,} {failed} {samples - measured - failed} "
        f"2026-01-01T00:00:00Z {_FIXTURE_ACCEPTANCE_STARTED} {passed_qa['hardware_fingerprint']['sha256'][:12]}",
        **diag,
    )
    expect(
        "diagnostic: failed warm-up runs counted from the raw samples",
        "<!-- if benchmark.status == diagnostic -->{{benchmark.warmup_samples | int}} {{benchmark.warmup_failed | int}}<!-- /if -->",
        f"{sum(bool(record['warmup']) for record in diag_records)} "
        f"{sum(bool(record['warmup']) and record['status'] != 'measured' for record in diag_records)}",
        **diag,
    )
    expect(
        "diagnostic: Ray starved of memory",
        "{{view.B1.ray.brief | str}}",
        "Ray 自 N≥32 起 3 个组（60 次失败运行）每次均记录到内存上限 OOM 击杀或 `pids.max` 触顶事件",
        **diag,
    )
    expect(
        "diagnostic: each of Ray's failed groups stated by itself",
        "{{view.B1.ray.note | str}}",
        "Ray 自 N≥32 起的 3 个组（N=32、64、128）共有 60 次失败运行："
        "N=32 的 20 次运行每次均记录到内存上限 OOM 击杀与进程数配额 `pids.max`（768）的触顶事件；"
        "N=64 的 20 次运行每次均记录到内存上限 OOM 击杀，其中 12 次同时记录到进程数配额 `pids.max`（768）的触顶事件；"
        "N=128 的 20 次运行每次均记录到内存上限 OOM 击杀，均未记录到进程数配额 `pids.max`（768）的触顶事件。"
        "这些组不给出 Ray 的读数；其最高的完整组为 N=16",
        **diag,
    )
    expect(
        "diagnostic: Docker stays a pure pids cap",
        "{{view.B1.docker.brief | str}}",
        "Docker 在 N=128 的 1 个组（20 次失败运行）记录到 `pids.max` 触顶",
        **diag,
    )
    expect("diagnostic: Ray compared at its highest complete density", "{{view.B1.ray.highest_complete | int}}", "16", **diag)
    expect(
        "diagnostic: Baseline v0 is named for where it came from",
        "<!-- if benchmark.status == diagnostic -->{{baseline.provenance.platform_role}} {{baseline.provenance.hostname}}<!-- /if -->",
        f"{DEVELOPER_PLATFORM_ROLE} {_FIXTURE_LOCAL_HOST}",
        **diag,
    )
    expect(
        "diagnostic: the retest stated beside the stale group",
        "<!-- if benchmark.status == diagnostic -->{{retest.records | int}} {{retest.pairs | int}} {{retest.repeats | int}} "
        "{{retest.warmup | int}} {{retest.arms.aios.runs | int}} {{retest.arms.aios.healthy_completed | int}}/{{retest.healthy_total | int}} "
        "{{retest.arms.aios.duplicate_effects | int}} {{retest.arms.ray.runs | int}} {{retest.arms.ray.duplicate_effects | int}} "
        "{{retest.comparison_arms | join}} {{retest.commit | short_sha(12)}}<!-- /if -->",
        "12 3 1 0 6 8/8 0 2 1 autogen, langgraph, ray " + "1" * 12,
        **diag,
    )
    expect(
        "diagnostic: the stale F5 group from its raw samples",
        "{{view.B3.recovery_status}} {{view.B3.aios.unfinished_work_groups | int}} {{view.B3.aios.unfinished_work_at | join}}",
        "unverified 3 F5",
        **diag,
    )

    refused("diagnostic: latency of the stale F5 group", f"{{{{{f5_group}.arms.aios.latency_ns.median | ns_to_ms(2)}}}}", "did not complete its healthy branches", **diag)
    refused(
        "diagnostic: a cross-host delta through a function",
        "{{reduction_pct(baseline.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median, summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median) | fixed(1)}}",
        "never for a before/after delta",
        **diag,
    )
    refused("diagnostic: a baseline reading", "{{baseline.tracks.B6.status}}", "never for a before/after delta", **diag)
    refused("diagnostic: an official summary passed off as diagnostic", "{{benchmark.status}}", "a diagnostic binding carries", **diag_provenance(platform_role=OFFICIAL_PLATFORM_ROLE))
    refused("diagnostic: the provenance file and the summary disagree", "{{benchmark.status}}", "provenance.json differs", **diag_with(summary=_mutated(diag_summary, "provenance", "hostname", value="other-selftest-host.invalid")))
    refused("diagnostic: measured on another host", "{{benchmark.status}}", "bound only to the acceptance host", **diag_provenance(hostname="other-selftest-host.invalid"))
    refused("diagnostic: measured on another kernel", "{{benchmark.status}}", "it must report the accepted kernel", **diag_provenance(platform="Linux-9.9.9-other-x86_64"))
    refused("diagnostic: a source commit on a diagnostic run", "{{benchmark.status}}", "source_commit is set", **diag_provenance(source_commit="1" * 40))
    refused("diagnostic: an official binding key on the provenance", "{{benchmark.status}}", "carries ['hardware_fingerprint']", **diag_provenance(hardware_fingerprint={"schema": FINGERPRINT_SCHEMA}))
    refused("diagnostic: without the package", "{{benchmark.status}}", "needs the package around summary.json", **diag_with(diagnostic=None))
    refused("diagnostic: without the acceptance N0 fingerprint", "{{benchmark.status}}", "the acceptance N0 fingerprint", **diag_with(acceptance=None))
    refused("diagnostic: a scope statement without the disclosure", "{{benchmark.status}}", "lacks the words", **diag_with(diagnostic={**diagnostic, "scope_statement": "Sealed run."}))
    refused("diagnostic: a context record not saying it is no acceptance", "{{benchmark.status}}", "does not state", **diag_with(diagnostic={**diagnostic, "context_statement": "Diagnostic retained build."}))
    refused("diagnostic: a seal log without the refusal", "{{benchmark.status}}", "does not record the refused strict seal", **diag_with(diagnostic={**diagnostic, "seal_refusal": "Sealed sample collection"}))
    refused(
        "diagnostic: a build equal to the accepted commit", "{{benchmark.status}}", "equals the accepted commit",
        **diag_with(diagnostic={**diagnostic, "context_lines": [line.replace("9" * 40, "1" * 40) for line in diagnostic["context_lines"]]}),
    )
    refused(
        "diagnostic: an artifact digest missing from the build record", "{{benchmark.status}}", "does not record artifact",
        **diag_with(diagnostic={**diagnostic, "context_lines": [line.replace("5" * 64, "6" * 64) if "/artifacts/" in line else line for line in diagnostic["context_lines"]]}),
    )
    refused(
        "diagnostic: raw samples short of the plan", "{{benchmark.status}}", "the plan schedules",
        **diag_with(diagnostic={**diagnostic, "records": diagnostic["records"][:-1]}),
    )
    first_failed = next(record for record in diagnostic["records"] if record["status"] != "measured")
    refused(
        "diagnostic: a summary that drifted from its raw samples", "{{benchmark.status}}", "runs.jsonl holds",
        **diag_with(diagnostic={**diagnostic, "records": [dict(record, status="measured") if record is first_failed else record for record in diagnostic["records"]]}),
    )
    refused(
        "diagnostic: Baseline v0 measured on the acceptance host", "{{benchmark.status}}", "equals the official target",
        **diag_with(baseline=_mutated(dev_baseline, "provenance", "hostname", value=_FIXTURE_HOST)),
    )
    refused("diagnostic: an official baseline beside a diagnostic run", "{{benchmark.status}}", "must be a", **diag_with(baseline=fx["baseline"]))
    refused("diagnostic: the retest bound in official mode", "{{benchmark.status}}", "bound only next to the diagnostic benchmark", summary=fx["capped"], qa=fx["qa"], qa_digest=fx["qa_digest"], retest=retest)
    for label, changed, needle in (
        ("another commit", {**retest, "commit": "3" * 40}, "not the accepted"),
        ("a scope statement without its disclaimer", {**retest, "scope_statement": "smoke"}, "lacks the words"),
        ("a source commit inside provenance.json", {**retest, "provenance": _mutated(retest["provenance"], "source_commit", value="1" * 40)}, "carries source_commit"),
        ("more than one paired round", {**retest, "provenance": _mutated(retest["provenance"], "repeats_abba", value=2)}, "single paired round"),
        ("a binary that is not the accepted one", {**retest, "provenance": _mutated(retest["provenance"], "artifacts_sha256", "aiosd", value="0" * 64)}, "is not the N7-accepted binary"),
        ("another bench environment", {**retest, "provenance": _mutated(retest["provenance"], "python", value="3.13.0")}, "differs from the diagnostic benchmark's"),
        ("records disagreeing with each other", {**retest, "records": [dict(record, duplicate_effects=2) if index == 0 else record for index, record in enumerate(retest["records"])]}, "disagree on"),
        ("a failed sample", {**retest, "records": [dict(record, status="failed") if record["arm"] == "ray" else record for record in retest["records"]]}, "has status 'failed'"),
        ("a summary disagreeing with its records", {**retest, "summary": {**retest["summary"], "native_passed": False}}, "disagrees with runs.jsonl"),
    ):
        refused(f"retest: {label}", "{{benchmark.status}}", needle, **diag_with(retest=changed))

    def loader_refused(label: str, action: Callable[[], Any], needle: str) -> None:
        counted["refused"] += 1
        try:
            action()
        except BindingError as exc:
            if needle not in str(exc):
                problems.append(f"{label}: refused for another reason: {exc}")
            return
        problems.append(f"{label}: did not fail closed")

    scope_file = bench / DIAGNOSTIC_SCOPE_FILE
    scope_file.write_text("Sealed run.\n", encoding="utf-8")
    loader_refused("a tampered package file", lambda: load_diagnostic_benchmark(bench / "summary.json"), "does not match its EVIDENCE.sha256 entry")
    scope_file.write_bytes(_FIXTURE_DIAGNOSTIC_SCOPE.encode())
    for name in ("runs.jsonl", "summary.json"):
        os.utime(bench / name, (_FIXTURE_LATE_EPOCH, _FIXTURE_LATE_EPOCH))
    loader_refused("a benchmark written after the acceptance started", lambda: render("{{benchmark.status}}", **diag)[0], "not before the acceptance started")
    # An export archive inside the package carries the file times of the machine
    # that produced the evidence and outranks the time of the copied files.
    export = tmp / "evidence-export.selftest.tar.gz"
    with tarfile.open(export, "w:gz") as tar:
        for name in ("runs.jsonl", "summary.json"):
            info = tar.gettarinfo(bench / name, arcname=f"./benchmark/{name}")
            info.mtime = int(_FIXTURE_PACKAGE_EPOCH)
            with (bench / name).open("rb") as source:
                tar.addfile(info, source)
    expect("diagnostic: file times read from the export archive", "{{benchmark.finished_at_utc}}", "2026-01-01T00:00:00Z", **diag)
    export.unlink()
    for name in ("runs.jsonl", "summary.json"):
        os.utime(bench / name, (_FIXTURE_PACKAGE_EPOCH, _FIXTURE_PACKAGE_EPOCH))
    sealed_log = (retest_dir / "smoke.log").read_bytes()
    (retest_dir / "smoke.log").write_bytes(b"replaced after sealing\n")
    loader_refused("a tampered retest file", lambda: load_f5_retest(retest_dir), "does not match its EVIDENCE.sha256 entry")
    (retest_dir / "smoke.log").write_bytes(sealed_log)
    retest_manifest = retest_dir / FIGURE_SEAL_NAME
    sealed_manifest = retest_manifest.read_text(encoding="utf-8")
    retest_manifest.write_text(
        "".join(line for line in sealed_manifest.splitlines(keepends=True) if "./source_commit" not in line),
        encoding="utf-8",
    )
    loader_refused("a retest manifest that does not cover the commit file", lambda: load_f5_retest(retest_dir), "does not cover")
    retest_manifest.write_text(sealed_manifest, encoding="utf-8")

    loader_refused("an N7 file outside an acceptance layout", lambda: acceptance_package_root(tmp / "N7.json"), "is not <evidence>/N7/final_summary.json")
    official_dir, developer_dir = tmp / "official", tmp / "developer"
    _write_package(official_dir, {"N7/final_summary.json": _fixture_json_bytes(qa_failed), **_acceptance_files(acceptance)})
    _write_package(developer_dir, {"N7/final_summary.json": _fixture_json_bytes(local_failed), **_acceptance_files(local_acceptance)})
    expect(
        "narrow: acceptance packages read from disk on both sites",
        "<!-- if verdict.status == latency_only_fail -->{{verdict.overall}} {{verdict.n3_p95_ms | fixed(3)}}<!-- /if -->|"
        "<!-- if local_verdict.status == latency_only_fail -->{{local_verdict.n3_p95_ms | fixed(3)}}<!-- /if -->",
        "FAILED 7.500|7.500",
        **narrow_with(
            acceptance=load_acceptance_package(official_dir, qa_failed),
            local_acceptance=load_acceptance_package(developer_dir, local_failed),
        ),
    )

    # --- The command line: the diagnostic binding end to end and --check as the final gate ---
    cli_ok = False
    variant: dict[str, Any] = {}
    if template_path is not None:
        out_doc, out_figs, out_root = tmp / "out" / "report.md", tmp / "out" / "figures", tmp / "out"

        def dump(name: str, payload: Any) -> Path:
            path = tmp / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(_fixture_json_bytes(payload) + b"\n")
            return path

        def run_cli(arguments: list[str]) -> tuple[Any, str, str]:
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                try:
                    code: Any = main(arguments)
                except SystemExit as exc:
                    code = exc.code
            return code, out.getvalue(), err.getvalue()

        cli = [
            "--template", str(template_path),
            "--summary", str(bench / "summary.json"),
            "--qa", str(official_dir / "N7" / "final_summary.json"),
            "--kernel-gates", str(dump("N2.json", fx["gates"])),
            "--local-qa", str(developer_dir / "N7" / "final_summary.json"),
            "--local-gates", str(dump("local_N2.json", fx["local_gates"])),
            "--baseline", str(dump("baseline.json", dev_baseline)),
            "--output", str(out_doc),
            "--figures-dest", str(out_figs),
            "--figures-dir", str(bench / "figures"),
        ]
        binding = ["--allow-n3-latency-only-fail", "--diagnostic-benchmark", "--f5-retest", str(retest_dir)]

        code, out, err = run_cli([*cli, "--diagnostic-benchmark", "--f5-retest", str(retest_dir), "--check"])
        if code != 1 or "qa.overall is 'FAILED'" not in err:
            problems.append(f"--diagnostic-benchmark without the narrow rule must refuse the FAILED acceptance (code {code}): {err[-300:]}")
        code, _, _ = run_cli([*cli, "--allow-n3-latency-only-fail", "--diagnostic-benchmark", "--check"])
        if code != 2:
            problems.append(f"--diagnostic-benchmark without --f5-retest was not refused (code {code})")
        code, _, _ = run_cli([*cli, "--allow-n3-latency-only-fail", "--f5-retest", str(retest_dir), "--check"])
        if code != 2:
            problems.append(f"--f5-retest without --diagnostic-benchmark was not refused (code {code})")
        if out_root.exists():
            problems.append("a refused or checking command line created its output directory")

        code, out, err = run_cli([*cli, *binding, "--check"])
        report: dict[str, Any] = json.loads(out) if code == 0 else {}
        if (
            code != 0
            or report.get("mode") != "check"
            or report.get("acceptance", {}).get("status") != VERDICT_LATENCY_ONLY
            or report.get("benchmark", {}).get("status") != BENCHMARK_DIAGNOSTIC
            or report.get("retest", {}).get("records") != 12
            or out_root.exists()
        ):
            problems.append(f"--check in diagnostic mode failed or wrote output (code {code}): {err[-400:]}")

        code, out, err = run_cli([*cli, *binding, "--write"])
        report = json.loads(out) if code == 0 else {}
        document = out_doc.read_text(encoding="utf-8") if out_doc.is_file() else ""
        if (
            code != 0
            or report.get("figures", {}).get("actions", {}).get("fig1_sandbox_density") != "installed"
            or "{{" in document
            or "<!--" in document
        ):
            problems.append(f"--write in diagnostic mode failed (code {code}): {err[-400:]}")
        for needle in _DIAGNOSTIC_VARIANT["must_contain"]:
            if needle not in document:
                problems.append(f"--write in diagnostic mode: the report lacks {needle!r}")
        for needle in _DIAGNOSTIC_VARIANT["must_not_contain"]:
            if needle in document:
                problems.append(f"--write in diagnostic mode: the report must not contain {needle!r}")
        broken = BROKEN_PLACEHOLDER_RE.search(blank_fenced(document))
        if broken is not None:
            problems.append(f"--write in diagnostic mode: placeholder-like text {broken.group(0)!r} reached the report")
        if not CJK_MIN_CHARS <= report.get("prose_cjk", 0) <= CJK_MAX_CHARS:
            problems.append(f"--write in diagnostic mode: prose count {report.get('prose_cjk')} is outside the band")
        variant = {
            "diagnostic_benchmark": {
                "placeholders_rendered": report.get("placeholders_bound"),
                "prose_cjk": report.get("prose_cjk"),
            }
        }

        # --check is the final gate: what was written must still be what renders now.
        code, out, err = run_cli([*cli, *binding, "--check"])
        report = json.loads(out) if code == 0 else {}
        if code != 0 or report.get("document", {}).get("matches") is not True or report.get("figures", {}).get("installed", {}).get("matches") is not True:
            problems.append(f"--check did not confirm the written report and figures (code {code}): {err[-300:]}")
        out_doc.write_text(document + "<!-- edited by hand -->\n", encoding="utf-8")
        code, _, err = run_cli([*cli, *binding, "--check"])
        if code != 1 or "differs from what" not in err:
            problems.append(f"--check accepted a document that differs from the evidence (code {code})")
        out_doc.write_text(document, encoding="utf-8")
        sealed = (out_figs / "fig3_fault_recovery.svg").read_bytes()
        (out_figs / "fig3_fault_recovery.svg").write_bytes(b"<svg>edited</svg>")
        code, _, err = run_cli([*cli, *binding, "--check"])
        if code != 1 or "are not the sealed ones" not in err:
            problems.append(f"--check accepted an installed figure that is not the sealed one (code {code})")
        (out_figs / "fig3_fault_recovery.svg").write_bytes(sealed)
        code, _, _ = run_cli([*cli, *binding, "--check"])
        if code != 0:
            problems.append("--check no longer passes after the installed figure was restored")

        # --- Verified v3 bundle loader: positive path + fail-closed checks ---
        v3_dir = Path(tmp) / "v3_bundle"
        v3_commit = qa_failed["git"]["git_commit"]
        v3_followup_commit = "b" * 40
        v3_loc_passed = _mutated(
            _mutated(_mutated(local_failed, "overall", value="PASSED"), "failed_step", value=None),
            "evidence", "N6", "related_sha256", value={SDK_MATRIX_FILE: "e" * 64},
        )
        v3_loc_p3 = {"passed": True, "peak_rss": {"max_mib": 3.68}, "cold_start": {"summary_ms": {"median": 1.46}}, "sigkill_recovery": {"summary_ms": {"median": 1.97}}}
        v3_loc_n3 = _fixture_n3(passed=True, p95_ms=4.196, aiosd_sha256=_fixture_binary(v3_loc_passed, "aiosd"))
        v3_tgt_n7 = _mutated(qa_failed, "evidence", "N6", "related_sha256", value={SDK_MATRIX_FILE: "f" * 64})
        v3_tgt_n3 = _fixture_n3(passed=False, p95_ms=26.648, aiosd_sha256=_fixture_binary(v3_tgt_n7, "aiosd"), failing=(N3_LATENCY_GATE,))
        v3_a6 = {
            "provenance": {"hostname": qa_failed["hardware_fingerprint"]["hostname"]},
            "vs_baseline_v0": {"B6": [{"arm": "aios", "baseline_ns": 5_000_000.0, "candidate_ns": 3_750_000.0, "relative_change": -0.25}]},
            "tracks": {"B6": {"groups": [{"arms": {"python": {"latency_ns": {"median": 33_000_000.0}}}, "paired": {"wilcoxon_p": 0.001953125, "paired_blocks": 10}}]}},
        }
        v3_v0_a6 = {"provenance": {"source_commit": "7" * 40}}
        v3_diag_runs = "\n".join([
            json.dumps({"track": "B1", "arm": "aios", "result": {"latency_ns": 10_000_000}}),
            json.dumps({"track": "B1", "arm": "python", "result": {"latency_ns": 50_000_000}}),
            json.dumps({"track": "B3", "arm": "aios", "result": {"latency_ns": 164_000_000, "duplicate_effects": 0}}),
            json.dumps({"track": "B3", "arm": "langgraph", "result": {"latency_ns": 2_480_000_000, "duplicate_effects": 1}}),
            json.dumps({"track": "B4", "arm": "aios", "result": {"pss_bytes": 60_000_000, "latency_ns": 295_000_000, "ipc_wire_bytes": 8960, "application_payload_argument_bytes": 0}}),
            json.dumps({"track": "B4", "arm": "langgraph", "result": {"pss_bytes": 600_000_000, "latency_ns": 888_000_000}}),
            json.dumps({"track": "B4", "arm": "autogen", "result": {"pss_bytes": 580_000_000, "latency_ns": 726_000_000}}),
            json.dumps({"track": "B5A", "arm": "aios", "result": {"fixture_prefix_hits": 101, "fixture_requests": 128, "prefix_cache_hit_rate": 101 / 128, "latency_ns": 101_000_000}}),
            json.dumps({"track": "B5A", "arm": "langgraph", "result": {"latency_ns": 667_000_000}}),
            json.dumps({"track": "B5A", "arm": "autogen", "result": {"latency_ns": 289_000_000}}),
        ]) + "\n"
        v3_f_runs = "\n".join([
            json.dumps({"track": "B2", "arm": "aios", "result": {"latency_ns": 3_000_000_000, "psi_trigger_events": 10, "psi_freeze_ack_timeouts": 10, "psi_freeze_events": 0, "group_commit": {"records_committed": 32, "fsync_calls": 25, "fsyncs_saved": 7, "max_batch_size": 8}}}),
            json.dumps({"track": "B2", "arm": "langgraph", "result": {"latency_ns": 5_500_000_000}}),
            json.dumps({"track": "B2", "arm": "autogen", "result": {"latency_ns": 5_700_000_000}}),
            json.dumps({"track": "B2", "arm": "asyncio", "result": {"latency_ns": 5_300_000_000}}),
            *[json.dumps({"track": "B6", "arm": a, "result": {"ipc_wire_bytes": 8388672 if a == "A1" else 2248, "prefix_cache_hit_rate": 0.4 if a == "A5" else 0.55, "psi_freeze_events": 1 if a == "A4" else 0}}) for a in ("A0", "A1", "A2", "A3", "A4", "A5")],
        ]) + "\n"
        v3_idx = {
            "local_gate": {"commit": v3_commit, "n3_160_p95_ms": 4.196, "n3_gate_ms": 5.0, "n6_matrix_sha256": "e" * 64},
            "tianhuoyun_gate": {"commit": v3_commit, "n3_160_p95_ms": 26.648, "n3_gate_ms": 5.0, "n6_matrix_sha256": "f" * 64},
            "freezer_followup_local_gates": [{"commit": v3_followup_commit, "n3_160_p95_ms": 6.820}, {"commit": v3_followup_commit, "n3_160_p95_ms": 7.281}],
        }
        v3_files = {
            "evidence-index.json": _fixture_json_bytes(v3_idx),
            "local-acceptance/N7/final_summary.json": _fixture_json_bytes(v3_loc_passed),
            "local-acceptance/N2/phase3_metrics.json": _fixture_json_bytes(v3_loc_p3),
            "local-acceptance/N2/phase2_kernel_gates.json": _fixture_json_bytes(fx["local_gates"]),
            "local-acceptance/N3/n3_web_stress.json": _fixture_json_bytes(v3_loc_n3),
            "tianhuoyun-acceptance/evidence/N7/final_summary.json": _fixture_json_bytes(v3_tgt_n7),
            "tianhuoyun-acceptance/evidence/N2/phase2_kernel_gates.json": _fixture_json_bytes(fx["gates"]),
            "tianhuoyun-acceptance/evidence/N3/n3_web_stress.json": _fixture_json_bytes(v3_tgt_n3),
            "tianhuoyun-diagnostic/control.log": ("{'200': 160} {'p50': 15.0, 'p95': 20.0, 'p99': 21.0} {'connect_through_write': {'p95': 10.0}}\n" * 5).encode("utf-8"),
            "tianhuoyun-diagnostic/probe/runs.jsonl": v3_diag_runs.encode("utf-8"),
            "tianhuoyun-freezer-followup/probe/runs.jsonl": v3_f_runs.encode("utf-8"),
            "local-freezer-followup-1/N7/final_summary.json": _fixture_json_bytes(_mutated(v3_loc_passed, "git", "git_commit", value=v3_followup_commit)),
            "local-freezer-followup-2/N7/final_summary.json": _fixture_json_bytes(_mutated(v3_loc_passed, "git", "git_commit", value=v3_followup_commit)),
            "same-host-a6/summary.json": _fixture_json_bytes(v3_a6),
            "tianhuoyun-v0-a6/results/summary.json": _fixture_json_bytes(v3_v0_a6),
        }
        v3_sums = "".join(f"{hashlib.sha256(b).hexdigest()}  ./{k}\n" for k, b in sorted(v3_files.items())).encode("utf-8")
        _write_package(v3_dir, {**v3_files, "SHA256SUMS": v3_sums})
        v3_loaded = load_v3_bundle(v3_dir, qa=qa_failed, local=local_failed)
        counted["value"] += 1
        if v3_loaded["a6"]["reduction_pct"] != 25.0 or v3_loaded["b2"]["wal_records"] != 32:
            problems.append(f"v3 bundle loaded unexpected values: {v3_loaded['a6']}")
        counted["refused"] += 2
        ctrl_orig = (v3_dir / "tianhuoyun-diagnostic/control.log").read_bytes()
        try:
            (v3_dir / "tianhuoyun-diagnostic/control.log").write_bytes(b"tampered\n")
            try:
                load_v3_bundle(v3_dir, qa=qa_failed, local=local_failed)
                problems.append("v3 tampered file was not refused")
            except BindingError as exc:
                if "does not match its SHA256SUMS entry" not in str(exc):
                    problems.append(f"v3 tampered error unexpected: {exc}")
        finally:
            (v3_dir / "tianhuoyun-diagnostic/control.log").write_bytes(ctrl_orig)
        try:
            load_v3_bundle(v3_dir, qa=_mutated(qa_failed, "hardware_fingerprint", "hostname", value="wrong.host"), local=local_failed)
            problems.append("v3 mismatched qa hostname was not refused")
        except BindingError as exc:
            if "hostname disagrees with --qa" not in str(exc):
                problems.append(f"v3 hostname error unexpected: {exc}")
        out_v3_doc = tmp / "out_v3" / "report.md"
        out_v3_figs = tmp / "out_v3" / "figures"
        cli_v3 = [
            *cli[: cli.index("--output")],
            "--output", str(out_v3_doc),
            "--figures-dest", str(out_v3_figs),
            "--figures-dir", str(bench / "figures"),
            *binding,
            "--v3-bundle", str(v3_dir),
        ]
        code, out, err = run_cli([*cli_v3, "--write"])
        v3_write_rep = json.loads(out) if code == 0 else {}
        v3_doc_text = out_v3_doc.read_text(encoding="utf-8") if out_v3_doc.is_file() else ""
        if (
            code != 0
            or v3_write_rep.get("v3", {}).get("status") != V3_BOUND
            or "{{" in v3_doc_text
            or "<!--" in v3_doc_text
            or "表 5" not in v3_doc_text
            or not CJK_MIN_CHARS <= v3_write_rep.get("prose_cjk", 0) <= CJK_MAX_CHARS
        ):
            problems.append(f"--write with --v3-bundle failed (code {code}): {err[-300:]}")
        code, out, err = run_cli([*cli_v3, "--check"])
        v3_rep = json.loads(out) if code == 0 else {}
        if code != 0 or v3_rep.get("v3", {}).get("status") != V3_BOUND or v3_rep.get("document", {}).get("matches") is not True:
            problems.append(f"--check with --v3-bundle failed (code {code}): {err[-300:]}")
        cli_ok = True
    return problems, {"counted": counted, "cli": cli_ok, "variant": variant}


def run_self_test(template_path: Path | None) -> int:
    fx = _build_self_test_fixtures()
    summary, capped, baseline = fx["summary"], fx["capped"], fx["baseline"]
    qa, qa_digest = fx["qa"], fx["qa_digest"]
    cli_ok = False
    gates, local, local_gates, figures = fx["gates"], fx["local"], fx["local_gates"], fx["figures"]
    if _FIXTURE_OS["id"] == LANDLOCK_ENOSYS_OS["id"] or _FIXTURE_OS["id"].casefold() != LANDLOCK_ENOSYS_OS["id"]:
        print("Self-test failed: fixture OS ID no longer exercises the case-insensitive match", file=sys.stderr)
        return 1

    def render(text: str, **overrides: Any) -> tuple[str, int, dict[str, Any]]:
        return render_document(
            text,
            summary=overrides.get("summary", summary),
            qa=overrides.get("qa", qa),
            baseline=overrides.get("baseline", baseline),
            gates=overrides.get("gates", gates),
            local=overrides.get("local", local),
            local_gates=overrides.get("local_gates", local_gates),
            figures=overrides.get("figures", figures),
            qa_digest=overrides.get("qa_digest", qa_digest),
            expected_target=overrides.get("expected_target", DEFAULT_TARGET_PLATFORM),
        )

    def cap(text: str) -> Callable[[], Any]:
        """Render against the quota-capped, no-paid-credential scenario."""
        return lambda: render(text, summary=capped)

    def path(track: str, selector: str, arm: str, metric: str) -> str:
        return f"summary.tracks.{track}.groups[{selector}].arms.{arm}.{metric}"

    ray16 = _group_index(capped, "B1", "ray", agents=16)
    ray32 = _group_index(capped, "B1", "ray", agents=32)
    docker128 = _group_index(capped, "B1", "docker", agents=128)
    docker8 = _group_index(summary, "B1", "docker", agents=8)
    ray_f5 = _group_index(capped, "B3", "ray", fault="F5")

    cases: list[tuple[str, Callable[[], Any], str]] = [
        ("missing key", lambda: render("{{summary.nonexistent.key}}"), "missing key 'nonexistent'"),
        ("null leaf", lambda: render("{{summary.vs_baseline_v0}}"), "resolved value is null"),
        (
            "track status disagreeing with its groups",
            lambda: render(
                "{{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.median | ns_to_ms(2)}}",
                summary=_mutated(summary, "tracks", "B1", "status", value="incomplete"),
            ),
            "disagrees with its groups",
        ),
        (
            "selector without match",
            lambda: render("{{summary.tracks.B1.groups[pair=aios+docker,agents=3].arms.aios.latency_ns.median}}"),
            "matched 0 entries",
        ),
        (
            "ambiguous selector",
            lambda: render("{{summary.tracks.B4.groups[consumers=32].arms.aios.latency_ns.median}}"),
            "is ambiguous",
        ),
        (
            "unknown filter",
            lambda: render("{{summary.tracks.B6.groups[ablation=A6].arms.aios.latency_ns.median | to_ms(2)}}"),
            "unknown filter 'to_ms'",
        ),
        (
            "unknown function",
            lambda: render("{{speedup(summary.tracks.B6.groups[ablation=A6].arms.aios.latency_ns.median, summary.tracks.B6.groups[ablation=A6].arms.aios.latency_ns.median)}}"),
            "unknown function 'speedup'",
        ),
        (
            "evidence precondition",
            lambda: render("{{summary.provenance.b4_context_transport | expect(persistent-ref)}}"),
            "evidence precondition failed",
        ),
        ("schema mismatch", lambda: render("{{summary.provenance.python}}", summary=_mutated(summary, "schema", value="wrong.schema.v0")), "schema mismatch"),
        ("unclosed brace", lambda: render("stray {{ unclosed"), "stray template brace"),
        (
            "placeholder in single braces",
            lambda: render("验收结论 `{{qa.overall | str}}`，另见 {verdict.n3_p95_ms}\n"),
            "placeholder-like text in single braces",
        ),
        (
            "developer measurement",
            lambda: render("{{summary.tracks.B6.status}}", summary=_mutated(summary, "provenance", "platform_role", value=DEVELOPER_PLATFORM_ROLE)),
            DEVELOPER_PLATFORM_ROLE,
        ),
        (
            "foreign target",
            lambda: render("{{summary.tracks.B6.status}}", summary=_mutated(summary, "provenance", "target_platform", value="other-lab-host")),
            "target_platform is 'other-lab-host'",
        ),
        (
            "host mismatch",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "hardware_fingerprint", "hostname", value="other-selftest-host.invalid")),
            "hostname differs",
        ),
        (
            "kernel mismatch",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "hardware_fingerprint", "kernel_release", value="9.9.9-other")),
            "kernel_release differs",
        ),
        (
            "N0 digest mismatch",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "hardware_fingerprint", "sha256", value="0" * 64)),
            "N0 fingerprint digest differs",
        ),
        (
            "foreign N7 file",
            lambda: render("{{summary.tracks.B6.status}}", qa_digest="0" * 64),
            "hashes to a different summary",
        ),
        (
            "dirty acceptance",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "git", "git_dirty", value=True)),
            "git_dirty is not false",
        ),
        (
            "failed acceptance",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "overall", value="FAILED")),
            "qa.overall is 'FAILED'",
        ),
        (
            "failing step",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "steps", 3, "status", value="fail")),
            "non-passing step",
        ),
        (
            "commit mismatch",
            lambda: render("{{summary.tracks.B6.status}}", qa=_mutated(qa, "git", "git_commit", value="3" * 40)),
            "differs from the N7 accepted",
        ),
        (
            "unaccepted binary",
            lambda: render("{{summary.tracks.B6.status}}", summary=_mutated(summary, "provenance", "artifacts_sha256", "aiosd", value="6" * 64)),
            "not the N7-accepted binary",
        ),
        (
            "cross-platform baseline",
            lambda: render("{{baseline.tracks.B6.status}}", baseline=_mutated(baseline, "provenance", "hardware_fingerprint", "hostname", value="developer-box.invalid")),
            "cross-platform before/after comparison refused",
        ),
        (
            "developer baseline",
            lambda: render("{{baseline.tracks.B6.status}}", baseline=_mutated(baseline, "provenance", "platform_role", value=DEVELOPER_PLATFORM_ROLE)),
            "baseline.provenance.platform_role",
        ),
        (
            "incomplete baseline track",
            lambda: render(
                "{{baseline.tracks.B1.groups[pair=aios+docker,agents=8].arms.docker.latency_ns.median}}",
                baseline=_mutated(baseline, "tracks", "B1", "status", value="incomplete"),
            ),
            "fail-closed requires 'measured'",
        ),
        (
            "baseline competitor number from an incomplete group",
            lambda: render(
                "{{baseline.tracks.B1.groups[pair=aios+docker,agents=8].arms.docker.latency_ns.median}}",
                baseline=_mutated(baseline, "tracks", "B1", "groups", docker8, "status", value="incomplete"),
            ),
            "is incomplete (status='incomplete'",
        ),
        (
            "malformed distribution",
            lambda: render("{{summary.tracks.B6.status}}", summary=_mutated(summary, "tracks", "B6", "groups", 0, "arms", "aios", "latency_ns", value={"n": 20})),
            "missing key(s)",
        ),
        (
            "sha prefix too long",
            lambda: render("{{summary.provenance.source_commit | short_sha(65)}}"),
            "out of range 1..64",
        ),
        (
            "null without none_as",
            lambda: render(
                "{{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.jain_index.median | fixed(3)}}"
            ),
            "resolved value is null",
        ),
        (
            "none_as outside contract",
            lambda: render("{{summary.tracks.B6.groups[ablation=A6].arms.aios.latency_ns | none_as(none)}}"),
            "none_as() is defined only for a contract-nullable metric",
        ),
        (
            "none_as on a leaf that is never null",
            lambda: render("{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].paired.paired_blocks | none_as(x) | int}}"),
            "none_as() is defined only for a contract-nullable",
        ),
        (
            "null p-value without a fallback",
            lambda: render(
                "{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].paired.wilcoxon_p | pval}}",
                summary=_mutated(summary, "tracks", "B6", "groups", 0, "paired", "wilcoxon_p", value=None),
            ),
            "resolved value is null",
        ),
        (
            "unset_as outside scope statements",
            lambda: render("{{summary.provenance.python | unset_as(none)}}"),
            "unset_as() is defined only for summary.provenance.scope_limits",
        ),
        (
            "unset_as on a view value that is always present",
            lambda: render("{{view.B1.ray.complete_groups | unset_as(none)}}"),
            "unset_as() is defined only for summary.provenance.scope_limits",
        ),
        (
            "withheld fallback on the AIOS arm",
            lambda: render("{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median | withheld_as(—)}}"),
            "withheld_as() is defined only for a comparator's reading",
        ),
        (
            "withheld fallback outside a group",
            lambda: render("{{summary.tracks.B6.status | withheld_as(—)}}"),
            "withheld_as() is defined only for a comparator's reading",
        ),
        (
            "withheld fallback after a formatting filter",
            lambda: render(
                "{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median | ns_to_ms(2) | withheld_as(—)}}"
            ),
            "must come first",
        ),
        (
            "withheld fallback carrying a digit",
            lambda: render("{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median | withheld_as(0)}}"),
            "must not carry digits",
        ),
        (
            "null fallback carrying a digit",
            lambda: render("{{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.jain_index.median | none_as(0)}}"),
            "must not carry digits",
        ),
        (
            "withheld fallback written inside a function argument",
            lambda: render(
                "{{ratio(summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median | withheld_as(—), "
                "summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median) | x(1)}}"
            ),
            "malformed path segment",
        ),
        (
            "withheld fallback on a function without a comparator reading",
            lambda: render(
                "{{ratio(summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median, "
                "summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.p95) | withheld_as(—) | x(1)}}"
            ),
            "needs a comparator's reading",
        ),
        (
            "withheld fallback after a function",
            lambda: render(
                "{{ratio(summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median, "
                "summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median) | x(1) | withheld_as(—)}}"
            ),
            "must come first",
        ),
        # --- Landlock dual-lane: the official host may only claim what its kernel proved ---
        (
            "Landlock counted under an approved degradation",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "landlock_abi", "passed", value=True)),
            "Landlock is listed as degraded but its gate reports passed",
        ),
        (
            "Landlock enforced flag flipped",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "landlock_abi", "enforced", value=True)),
            "enforced=false",
        ),
        (
            "Landlock status relabelled",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "landlock_abi", "status", value="passed")),
            f"must be recorded as {LANDLOCK_UNSUPPORTED!r}",
        ),
        (
            "degraded list widened",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "degraded_capabilities", value=[LANDLOCK_GATE, "sealed_memfd"])),
            "is an approved degradation",
        ),
        (
            "degradation claimed on another OS",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "hardware_fingerprint", "os_release", "id", value="selftest")),
            "is approved only for",
        ),
        (
            "strict profile with a failed Landlock gate",
            lambda: render(
                "{{qa.capability_profile}}",
                qa=_mutated(_mutated(qa, "capability_profile", value=STRICT_PROFILE), "degraded_capabilities", value=[]),
            ),
            "did not pass",
        ),
        (
            "unknown capability profile",
            lambda: render("{{qa.capability_profile}}", qa=_mutated(qa, "capability_profile", value="lenient")),
            "capability_profile is 'lenient'",
        ),
        (
            "acceptance that never reached the kernel gates",
            lambda: render(
                "{{qa.capability_profile}}",
                qa=_mutated(
                    _mutated(_mutated(qa, "capability_profile", value=None), "degraded_capabilities", value=None),
                    "landlock_abi",
                    value=None,
                ),
            ),
            "never produced a kernel gate report",
        ),
        (
            "degraded host without the audited sandbox probe",
            lambda: render("{{qa.zip_namespace_probe.zip_unpacked_test_passed | str}}", qa=_mutated(qa, "zip_namespace_probe", value=None)),
            "the audited sandbox probe was not recorded",
        ),
        (
            "sandbox probe with a failing flag",
            lambda: render(
                "{{qa.zip_namespace_probe.isolated_filesystem_and_tcp_probes_passed | str}}",
                qa=_mutated(qa, "zip_namespace_probe", "isolated_filesystem_and_tcp_probes_passed", value=False),
            ),
            "every probe flag must be true",
        ),
        (
            "equivalent isolation reported as Landlock",
            lambda: render(
                "{{qa.zip_namespace_probe.sandbox.landlock_enforced | json}}",
                qa=_mutated(qa, "zip_namespace_probe", "sandbox", "landlock_enforced", value=True),
            ),
            "must not be reported as enforced",
        ),
        (
            "equivalent isolation mislabelled",
            lambda: render(
                "{{qa.zip_namespace_probe.sandbox.landlock_degradation | str}}",
                qa=_mutated(qa, "zip_namespace_probe", "sandbox", "landlock_degradation", value="Landlock enforced"),
            ),
            "must start with 'ENOSYS: enforced audited'",
        ),
        (
            "sandbox probe without its namespaces",
            lambda: render(
                "{{qa.zip_namespace_probe.sandbox.namespaces_applied | join}}",
                qa=_mutated(qa, "zip_namespace_probe", "sandbox", "namespaces_applied", value=[]),
            ),
            "expected a non-empty array",
        ),
        (
            "json filter on a compound value",
            lambda: render("{{qa.zip_namespace_probe.sandbox | json}}"),
            "json() needs a JSON scalar or array",
        ),
        (
            "strict profile without Landlock evidence",
            lambda: render(
                "{{qa.capability_profile}}",
                qa=_mutated(
                    _mutated(_mutated(qa, "capability_profile", value=STRICT_PROFILE), "degraded_capabilities", value=[]),
                    "landlock_abi",
                    value={"passed": True},
                ),
            ),
            "qa.landlock_abi.evidence: expected a JSON object",
        ),
        (
            "capability profile drift between summary and N7",
            lambda: render("{{summary.tracks.B6.status}}", summary=_mutated(summary, "provenance", "capability_profile", value=STRICT_PROFILE)),
            "summary.provenance.capability_profile",
        ),
        (
            "gate report disagreeing with N7",
            lambda: render("{{gates.gates | count_passed}}", gates=_mutated(gates, "gates", LANDLOCK_GATE, value={**_FIXTURE_LANDLOCK_UNSUPPORTED, "errno": 5})),
            "differs from N7 landlock_abi",
        ),
        (
            "gate report not accepted",
            lambda: render("{{gates.accepted | str}}", gates=_mutated(gates, "accepted", value=False)),
            "accepted is False",
        ),
        (
            "gate report overall flag disagrees with rows",
            lambda: render("{{gates.gates | count}}", gates=_mutated(gates, "passed", value=True)),
            "disagrees with its own gate rows",
        ),
        (
            "gate report missing a gate",
            lambda: render("{{gates.gates | count}}", gates=_removed(gates, "gates", "scm_rights")),
            "expected exactly the gates",
        ),
        (
            "gate report without its N7",
            lambda: render("{{gates.accepted | str}}", qa=None, gates=gates),
            "provide --qa",
        ),
        (
            "compound value cited without a filter",
            lambda: render("{{gates.gates}}"),
            "resolves to a compound value",
        ),
        (
            "count_passed outside gate rows",
            lambda: render("{{qa.degraded_capabilities | count_passed}}"),
            "needs gate rows",
        ),
        (
            "join on an empty list",
            lambda: render("{{local.degraded_capabilities | join}}"),
            "received an empty array",
        ),
        # --- Developer machine: capability contrast only, never a second official lane ---
        (
            "developer lane on the official host",
            lambda: render("{{local.capability_profile}}", local=_mutated(local, "hardware_fingerprint", "hostname", value=_FIXTURE_HOST)),
            "equals the official target",
        ),
        (
            "developer lane degraded",
            lambda: render(
                "{{local.capability_profile}}",
                local=_fixture_qa(
                    "6", "1" * 40, _fixture_artifacts("6"),
                    host=_FIXTURE_LOCAL_HOST, kernel_release=_FIXTURE_LOCAL_KERNEL,
                    os_release=_FIXTURE_LOCAL_OS, landlock=_FIXTURE_LANDLOCK_UNSUPPORTED,
                ),
            ),
            "must be a strict full-capability acceptance",
        ),
        (
            "developer lane from another commit",
            lambda: render("{{local.capability_profile}}", local=_mutated(local, "git", "git_commit", value="3" * 40)),
            "differs from the official N7 commit",
        ),
        (
            "developer gate report without its N7",
            lambda: render("{{local.capability_profile}}", local_gates=None),
            "provide both or neither",
        ),
        (
            "developer lane without the official N7",
            lambda: render("{{local.capability_profile}}", qa=None, gates=None),
            "next to the official N7 acceptance",
        ),
        (
            "developer lane failed acceptance",
            lambda: render("{{local.capability_profile}}", local=_mutated(local, "overall", value="FAILED")),
            "local.overall is 'FAILED'",
        ),
        (
            "developer gate report disagreeing with its N7",
            lambda: render(
                "{{local_gates.gates.landlock_abi.evidence.kernel_abi | int}}",
                local_gates=_mutated(
                    local_gates, "gates", LANDLOCK_GATE,
                    value={"passed": True, "evidence": {"kernel_abi": 4, "scope": "capability_probe"}},
                ),
            ),
            "local_gates.gates.landlock_abi differs from N7 landlock_abi",
        ),
        # --- Track integrity: the AIOS arm is held to 100%, competitors are disclosed ---
        (
            "AIOS arm one run short",
            lambda: render(
                "{{view.B1.aios.complete_groups}}",
                summary=_mutated(
                    _mutated(summary, "tracks", "B1", "groups", docker8, "failed_runs", value=1),
                    "tracks", "B1", "groups", docker8, "arms", "aios", "measured_runs", value=19,
                ),
            ),
            "the AIOS arm is incomplete",
        ),
        (
            "AIOS arm with an extra run",
            lambda: render("{{view.B1.aios.complete_groups}}", summary=_mutated(summary, "tracks", "B1", "groups", docker8, "arms", "aios", "measured_runs", value=21)),
            "more measured runs than",
        ),
        (
            "missing run without a failure record",
            lambda: render(
                "{{view.B1.aios.complete_groups}}",
                summary=_mutated(summary, "tracks", "B1", "groups", docker8, "arms", "docker", "measured_runs", value=19),
            ),
            "does not account for",
        ),
        (
            "planned group never produced",
            lambda: render("{{view.B1.aios.complete_groups}}", summary=_removed(summary, "tracks", "B1", "groups", 17)),
            "were planned",
        ),
        (
            "required track absent from the plan",
            lambda: render("{{view.B1.aios.complete_groups}}", summary=_removed(summary, "provenance", "planned_groups", "B2")),
            "provenance.planned_groups has no entry",
        ),
        (
            "required track not run",
            lambda: render(
                "{{view.B2.status}}",
                summary=_mutated(summary, "tracks", "B2", "status", value="not_run"),
            ),
            "only B5B may stay unrun",
        ),
        (
            "paid track planned but not run",
            lambda: render("{{view.B5B.status}}", summary=_mutated(summary, "tracks", "B5B", "groups", value=[])),
            "no group was produced",
        ),
        (
            "paid track not run although requested",
            lambda: render("{{view.B5B.status}}", summary=_mutated(capped, "tracks", "B5B", "requested", value=True)),
            "was neither requested nor planned",
        ),
        (
            "paid track not run although planned",
            lambda: render("{{view.B5B.status}}", summary=_mutated(capped, "provenance", "planned_groups", "B5B", value=2)),
            "was neither requested nor planned",
        ),
        (
            "paid track not run for another reason",
            lambda: render("{{view.B5B.status}}", summary=_mutated(capped, "tracks", "B5B", "reason", value="provider rejected the key")),
            "was neither requested nor planned",
        ),
        (
            "paid track left incomplete",
            lambda: render("{{view.B5B.status}}", summary=_mutated(summary, "tracks", "B5B", "status", value="incomplete")),
            "disagrees with its groups",
        ),
        (
            "competitor numbers cited from an incomplete group",
            cap("{{summary.tracks.B1.groups[pair=aios+ray,agents=32].arms.ray.pss_bytes.median}}"),
            "come only from complete groups",
        ),
        (
            "paired statistics cited from an incomplete group",
            cap("{{summary.tracks.B1.groups[pair=aios+ray,agents=32].paired.paired_blocks}}"),
            "come only from complete groups",
        ),
        (
            "paid-track measurement cited from an unrun track",
            cap("{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median}}"),
            "no measurement may be cited from a track that was not run",
        ),
        (
            "status read from inside an unrun track's groups",
            cap("{{summary.tracks.B5B.groups | count}}"),
            "no measurement may be cited from a track that was not run",
        ),
        # --- Conditional blocks and derived-view paths ---
        (
            "condition on a path that is not a status",
            lambda: render("<!-- if view.B1.nope == x -->a<!-- /if -->"),
            "may only compare",
        ),
        (
            "condition with a value the status never takes",
            lambda: render("<!-- if view.B5B.status == capped -->a<!-- /if -->"),
            "is never 'capped'",
        ),
        (
            "condition comparing a number",
            lambda: render("<!-- if view.B1.groups == 18 -->a<!-- /if -->"),
            "may only compare",
        ),
        ("elif without if", lambda: render("<!-- elif view.B5B.status == measured -->a<!-- /if -->"), "'elif' without a matching 'if'"),
        ("else without if", lambda: render("a<!-- else -->b"), "'else' without a matching 'if'"),
        ("close without if", lambda: render("a<!-- /if -->"), "'/if' without a matching 'if'"),
        ("unclosed if", lambda: render("<!-- if view.B5B.status == measured -->a"), "without a closing '/if'"),
        ("elif after else", lambda: render("<!-- if view.B5B.status == measured -->a<!-- else -->b<!-- elif view.B5B.status == not_run -->c<!-- /if -->"), "'elif' after 'else'"),
        ("second else", lambda: render("<!-- if view.B5B.status == measured -->a<!-- else -->b<!-- else -->c<!-- /if -->"), "second 'else'"),
        ("unknown view path", lambda: render("{{view.B1.nope}}"), "unknown view path"),
        ("view arm path outside the schema", lambda: render("{{view.B1.ray.pss_median}}"), "unknown view path"),
        ("figure path outside the six", lambda: render("{{figures.fig7_extra.sha256}}"), "must name one of"),
        ("figure digest without figures", lambda: render("{{figures.fig1_sandbox_density.sha256 | short_sha(12)}}", figures=None), "namespace 'figures' was not provided"),
        ("view of an unrun track has no arm rows", cap("{{view.B5B.aios.complete_groups}}"), "missing key 'aios'"),
        ("status of an arm the track never paired", cap("{{view.B3.docker.status}}"), "missing key 'docker'"),
    ]
    for label, action, needle in cases:
        if not _expect_binding_error(label, action, needle):
            return 1

    # Inside a fenced block braces are literal text, not placeholders.
    fenced = render("```bash\necho '{qa.overall}'\n```\n")[0]
    if "{qa.overall}" not in fenced:
        print("Self-test failed: braces inside a fenced block were not kept as written", file=sys.stderr)
        return 1
    # The prose band of a final document is measured on the bound text. Of the
    # ten characters below, the table row, the image line and the fenced block
    # hold six that are not prose.
    counted = rendered_prose_cjk(
        "| 表 | 中文\n```bash\n中文中文\n```\n![图](figures/fig1_sandbox_density.svg) 中文\n正文中文\n"
    )
    if counted != (4, 10):
        print(f"Self-test failed: prose count of a mixed document was {counted}, expected (4, 10)", file=sys.stderr)
        return 1
    for size in (CJK_MIN_CHARS, CJK_MAX_CHARS):
        require_prose_band("中" * size)
    for size in (CJK_MIN_CHARS - 1, CJK_MAX_CHARS + 1):
        if not _expect_binding_error(
            f"prose band at {size}", lambda size=size: require_prose_band("中" * size), "outside the required band"
        ):
            return 1

    # Values that must render exactly.
    for label, text, expected in (
        ("sha prefix", "{{summary.provenance.source_commit | short_sha(12)}}", "1" * 12),
        (
            "jain undefined",
            "{{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.jain_index.median | none_as(无定义) | fixed(3)}}",
            "无定义",
        ),
        (
            "jain defined",
            "{{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.jain_index.median | none_as(无定义) | fixed(3)}}",
            "1.000",
        ),
        ("official profile", "{{qa.capability_profile}}", LANDLOCK_ENOSYS_PROFILE),
        ("official Landlock verdict", "{{qa.landlock_abi.passed | str}}", "FAIL"),
        ("official Landlock status", "{{qa.landlock_abi.status}}", LANDLOCK_UNSUPPORTED),
        ("official degraded list", "{{qa.degraded_capabilities | join}}", LANDLOCK_GATE),
        (
            "official gate tally",
            "{{gates.gates | count_passed}}/{{gates.gates | count}} gates; accepted={{gates.accepted | str}}",
            "5/6 gates; accepted=PASS",
        ),
        ("developer profile precondition", "{{local.capability_profile | expect(strict)}}", "strict"),
        ("developer Landlock ABI", "{{local_gates.gates.landlock_abi.evidence.kernel_abi | int}}", "3"),
        ("developer gate tally", "{{local_gates.gates | count_passed}}/{{local_gates.gates | count}}", "6/6"),
        ("literal false flag", "{{qa.zip_namespace_probe.sandbox.landlock_enforced | json}}", "false"),
        ("literal true flag", "{{gates.gates.sealed_memfd.evidence.write_denied | json}}", "true"),
        ("probe namespaces", "{{qa.zip_namespace_probe.sandbox.namespaces_applied | join}}", "user, mount, network, pivot_root_ro, pid_children, ipc"),
        ("memfd seal mask", "{{gates.gates.sealed_memfd.evidence.seals | int}}", "15"),
        ("figure digest", "{{figures.fig6_ablation_overhead.sha256 | short_sha(12)}}", figures["fig6_ablation_overhead"]["sha256"][:12]),
        ("scope statement rendered when declared", "{{summary.provenance.scope_limits.B1 | unset_as(评测器未声明) | str}}", "Synthetic self-test scope statement for B1."),
        ("scope statement absent", "{{summary.provenance.scope_limits.B2 | unset_as(评测器未声明)}}", "评测器未声明"),
    ):
        rendered_value = render(text)[0]
        if rendered_value != expected:
            print(f"Self-test case {label!r} rendered {rendered_value!r}, expected {expected!r}", file=sys.stderr)
            return 1

    # A measured pairing whose per-block differences are all zero carries a null
    # p-value: it renders as text with a fallback and is refused without one.
    null_p = _mutated(summary, "tracks", "B6", "groups", 0, "paired", "wilcoxon_p", value=None)
    rendered_value = render(
        "{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].paired.wilcoxon_p | none_as(未定义) | pval}}",
        summary=null_p,
    )[0]
    if rendered_value != "未定义":
        print(f"Self-test case 'null p-value rendered as text' rendered {rendered_value!r}", file=sys.stderr)
        return 1

    # The all-measured scenario: B5B is measured and every competitor is complete.
    for label, text, expected in (
        ("measured: paid track", "<!-- if view.B5B.status == measured -->已测<!-- else -->未执行<!-- /if -->", "已测"),
        ("measured: ray complete", "{{view.B1.ray.status | expect(complete)}}", "complete"),
        ("measured: aios completeness", "{{view.B1.aios.complete_groups | int}}/{{view.B1.groups | int}}", "18/18"),
        ("measured: no competitor gap", "{{view.B1.competitor_incomplete_groups | int}}", "0"),
        ("measured: B5B measurement inside the guard", "<!-- if view.B5B.status == measured -->{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median | ns_to_ms(0)}}<!-- /if -->", "4213 ms"),
    ):
        rendered_value = render(text)[0]
        if rendered_value != expected:
            print(f"Self-test case {label!r} rendered {rendered_value!r}, expected {expected!r}", file=sys.stderr)
            return 1

    # The quota-capped scenario: AIOS complete, competitors attributed and disclosed.
    ray_at_8 = render("{{summary.tracks.B1.groups[pair=aios+ray,agents=8].arms.ray.pss_bytes.median | bytes_to_mib(2)}}", summary=capped)[0]
    for label, text, expected in (
        ("capped: paid track", "<!-- if view.B5B.status == not_run -->未执行：模型 Token 口径留空<!-- else -->已测<!-- /if -->", "未执行：模型 Token 口径留空"),
        ("capped: paid status", "{{view.B5B.status}}", "not_run"),
        ("capped: paid plan", "{{view.B5B.planned_groups | int}}", "0"),
        ("capped: paid row", "{{summary.tracks.B5B.status | str}} {{summary.tracks.B5B.requested | json}}", "not_run false"),
        ("capped: B1 status", "{{summary.tracks.B1.status}}", "incomplete"),
        ("capped: aios completeness", "{{view.B1.aios.complete_groups | int}}/{{view.B1.groups | int}}", "18/18"),
        ("capped: aios arm readable in an incomplete group", "{{summary.tracks.B1.groups[pair=aios+ray,agents=32].arms.aios.pss_bytes.median | bytes_to_mib(2)}}", render("{{summary.tracks.B1.groups[pair=aios+ray,agents=32].arms.aios.pss_bytes.median | bytes_to_mib(2)}}")[0]),
        ("capped: group facts readable", "{{summary.tracks.B1.groups[pair=aios+ray,agents=32].failed_with_pids_limit_events | int}}", "20"),
        ("capped: load of an unfinished group readable", "{{summary.tracks.B1.groups[pair=aios+ray,agents=32].parameters.agents | int}}", "32"),
        ("capped: ray status", "{{view.B1.ray.status}}", "capped"),
        ("capped: ray densities", "{{view.B1.ray.incomplete_at | join}}", "16, 32, 64, 128"),
        ("capped: ray first density", "{{view.B1.ray.incomplete_at | first}}", "16"),
        ("capped: ray failures", "{{view.B1.ray.incomplete_groups | int}} 组 / {{view.B1.ray.failed_runs | int}} 次 / 配额 {{view.B1.ray.pids_limit_events | int}}", "4 组 / 80 次 / 配额 80"),
        ("capped: ray highest complete", "{{view.B1.ray.highest_complete | int}}", "8"),
        ("capped: ray threshold", "{{view.B1.ray.where}}", "N≥16"),
        ("capped: docker has no threshold", "{{view.B1.docker.where}}", "N=128"),
        ("capped: ray brief", "{{view.B1.ray.brief | str}}", "Ray 自 N≥16 起 4 个组（80 次失败运行）记录到 `pids.max` 触顶"),
        ("capped: docker brief", "{{view.B1.docker.brief | str}}", "Docker 在 N=128 的 1 个组（20 次失败运行）记录到 `pids.max` 触顶"),
        ("capped: docker highest complete", "{{view.B1.docker.highest_complete | int}}", "64"),
        ("capped: unset_as passes a present value", "{{view.B1.docker.highest_complete | unset_as(无)}}", "64"),
        ("capped: python untouched", "{{view.B1.python.status}}", "complete"),
        ("capped: track tally", "{{view.B1.competitor_incomplete_groups | int}}/{{view.B1.competitor_capped_groups | int}}", "5/5"),
        ("capped: unclassified ray failure", "{{view.B3.ray.status}}", "incomplete"),
        ("capped: unclassified ray note", "{{view.B3.ray.incomplete_at | join}} {{view.B3.ray.failed_runs | int}} {{view.B3.ray.pids_limit_events | int}} {{view.B3.ray.oom_kills | int}} {{view.B3.ray.timed_out_runs | int}}", "F5 1 0 0 0"),
        ("capped: ray at its highest complete density", "{{view.B1.ray.at_highest_complete.ray.pss_median | bytes_to_mib(2)}}", ray_at_8),
        ("capped: nested branches", "<!-- if view.B1.status != measured --><!-- if view.B1.ray.status == capped -->配额<!-- elif view.B1.ray.status == incomplete -->未归类<!-- else -->完整<!-- /if --><!-- /if -->", "配额"),
        ("capped: withheld reading of an unfinished group", "{{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.latency_ns.median | withheld_as(—) | ns_to_ms(2)}}", "—"),
        (
            "capped: reading of a finished group is still given",
            "{{summary.tracks.B3.groups[pair=aios+ray,fault=F1].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}",
            render("{{summary.tracks.B3.groups[pair=aios+ray,fault=F1].arms.ray.healthy_branch_rate.median | pct(1)}}")[0],
        ),
        ("capped: withheld paired statistics", "{{summary.tracks.B1.groups[pair=aios+ray,agents=32].paired.median_difference_ns.median | withheld_as(—) | ns_to_ms(2)}}", "—"),
        (
            "capped: paired statistics of a finished group",
            "{{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.median_difference_ns.median | withheld_as(—) | ns_to_ms(2)}}",
            render("{{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.median_difference_ns.median | ns_to_ms(2)}}")[0],
        ),
        (
            "capped: ratio over a finished group is still given",
            f"{{{{ratio({path('B1', 'pair=aios+docker,agents=32', 'docker', 'latency_ns.p95')}, "
            f"{path('B1', 'pair=aios+docker,agents=32', 'aios', 'latency_ns.p95')}) | withheld_as(—) | x(1)}}}}",
            render(
                f"{{{{ratio({path('B1', 'pair=aios+docker,agents=32', 'docker', 'latency_ns.p95')}, "
                f"{path('B1', 'pair=aios+docker,agents=32', 'aios', 'latency_ns.p95')}) | x(1)}}}}"
            )[0],
        ),
        (
            "capped: chained fallbacks on a finished group",
            f"{{{{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.wilcoxon_p | withheld_as(—) | none_as(未定义) | pval}}}}",
            render("{{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.wilcoxon_p | pval}}")[0],
        ),
        (
            "capped: chained fallbacks on an unfinished group",
            "{{summary.tracks.B1.groups[pair=aios+ray,agents=32].paired.wilcoxon_p | withheld_as(—) | none_as(未定义) | pval}}",
            "—",
        ),
        (
            "capped: ratio over an unfinished group is withheld",
            f"{{{{ratio({path('B1', 'pair=aios+ray,agents=32', 'ray', 'latency_ns.p95')}, "
            f"{path('B1', 'pair=aios+ray,agents=32', 'aios', 'latency_ns.p95')}) | withheld_as(—) | x(1)}}}}",
            "—",
        ),
    ):
        rendered_value = render(text, summary=capped)[0]
        if rendered_value != expected:
            print(f"Self-test case {label!r} rendered {rendered_value!r}, expected {expected!r}", file=sys.stderr)
            return 1

    # Failures that are not a clean threshold are listed group by group, never as 'N≥'.
    spotty = fx["spotty"]
    for label, text, expected in (
        ("spotty: ray status", "{{view.B1.ray.status}}", "capped"),
        ("spotty: ray failures", "{{view.B1.ray.incomplete_at | join}}", "16, 64"),
        ("spotty: no threshold phrase", "{{view.B1.ray.where}}", "N=16、64"),
        ("spotty: highest complete above the failures", "{{view.B1.ray.highest_complete | int}}", "128"),
        ("spotty: ray brief", "{{view.B1.ray.brief | str}}", "Ray 在 N=16、64 的 2 个组（40 次失败运行）记录到 `pids.max` 触顶"),
        ("spotty: docker never completed", "{{view.B1.docker.highest_complete | unset_as(无)}}", "无"),
        ("spotty: docker brief", "{{view.B1.docker.brief | str}}", "Docker 的全部 6 个组（120 次失败运行）记录到 `pids.max` 触顶"),
    ):
        rendered_value = render(text, summary=spotty)[0]
        if rendered_value != expected:
            print(f"Self-test case {label!r} rendered {rendered_value!r}, expected {expected!r}", file=sys.stderr)
            return 1
    for label, text, needle in (
        ("no reading for a competitor that never completed", "{{view.B1.docker.at_highest_complete.docker.pss_median}}", "the docker arm of B1 completed no group, so there is no complete group to compare at; cite view.B1.docker.note"),
    ):
        if not _expect_binding_error(label, lambda text=text, needle=needle: render(text, summary=spotty), needle):
            return 1

    # A quota hit without its pids event is an unclassified failure, never 'capped'.
    unclassified = _mutated(capped, "tracks", "B1", "groups", ray16, "failed_with_pids_limit_events", value=0)
    if render("{{view.B1.ray.status}}", summary=unclassified)[0] != "incomplete":
        print("Self-test failed: a failure without pids events was reported as capped", file=sys.stderr)
        return 1
    if "未完全归类" not in render("{{view.B1.ray.note}}", summary=unclassified)[0]:
        print("Self-test failed: unclassified failure note does not say so", file=sys.stderr)
        return 1

    # A table-cell filter chain written with escaped pipes renders like a bare one.
    row = "| {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median \\| ns_to_ms(2)}} |"
    cell = render(row)[0]
    if cell != f"| {render('{{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median | ns_to_ms(2)}}')[0]} |":
        print(f"Self-test failed: escaped-pipe filter mismatch: {cell!r}", file=sys.stderr)
        return 1

    # The template audit itself must fail closed on forbidden, unguarded or malformed content.
    def audit_errors(text: str) -> str:
        return "\n".join(audit_template(text)["errors"])

    audit_cases: list[tuple[str, str, str]] = [
        ("handwritten quantity", "# T\n\n## 摘要\n\n恢复只需 1.2 ms。\n", "handwritten quantity"),
        ("retired platform", "实测于 N" + "Nserver。\n", "retired acceptance platform"),
        (
            "unlabelled developer machine",
            "对照机：{{local.hardware_fingerprint.hostname}}",
            "developer-machine evidence is cited without labelling",
        ),
        (
            "paid measurement outside a measured branch",
            "{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median}}",
            "outside a branch guarded by 'view.B5B.status == measured'",
        ),
        (
            "paid measurement in a not_run branch",
            "<!-- if view.B5B.status == not_run -->{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median}}<!-- /if -->",
            "outside a branch guarded by 'view.B5B.status == measured'",
        ),
        (
            "no branch for an unrun paid track",
            "<!-- if view.B5B.status == measured -->{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median}}<!-- /if -->",
            "no branch for an unrun B5B",
        ),
        (
            "competitor cited without a disclosure branch",
            "{{summary.tracks.B1.groups[pair=aios+ray,agents=8].arms.ray.pss_bytes.median}}",
            "no branch disclosing an incomplete ray",
        ),
        (
            "disclosure branch naming another competitor",
            "<!-- if view.B1.ray.status != complete -->{{view.B1.ray.brief}}<!-- /if -->"
            "{{summary.tracks.B1.groups[pair=aios+docker,agents=8].arms.docker.pss_bytes.median}}",
            "no branch disclosing an incomplete docker",
        ),
        (
            "disclosed but unguarded competitor reading",
            "<!-- if view.B1.ray.status != complete -->{{view.B1.ray.note}}<!-- /if -->"
            "{{summary.tracks.B1.groups[pair=aios+ray,agents=8].arms.ray.pss_bytes.median}}",
            "cites a reading of ray neither inside a branch guarded",
        ),
        (
            "paired statistics without a withheld fallback",
            "<!-- if view.B1.ray.status != complete -->{{view.B1.ray.note}}<!-- /if -->"
            "{{summary.tracks.B1.groups[pair=aios+ray,agents=8].paired.wilcoxon_p | pval}}",
            "cites the paired statistics of ray neither inside a branch guarded",
        ),
        ("marker inside fenced code", "```bash\n# <!-- if view.B5B.status == measured -->\n```\n", "inside a fenced code block"),
        ("placeholder in single braces", "验收结论 {qa.overall}\n", "placeholder in single braces"),
        ("fallback filter after a formatting filter", "{{qa.git.git_branch | str | none_as(x)}}", "must come first"),
        ("unknown view path", "{{view.B1.nope}}", "unknown view path"),
        ("malformed chain", "<!-- if view.B5B.status == measured -->a<!-- else -->b<!-- else -->c<!-- /if -->", "second 'else'"),
        # --- The verdict, the narrow rule and the diagnostic binding ---
        (
            "N3 detail outside the latency-only branch",
            "{{verdict.n3_p95_ms | fixed(3)}}",
            "exists only under the narrow N3 rule",
        ),
        (
            "developer-machine N3 file outside its latency-only branch",
            "开发机（非验收证据）{{local_n3.read_p95_limit_ms}}",
            "exists only under the narrow N3 rule",
        ),
        (
            "N3 detail inside a branch of the other site",
            "<!-- if verdict.status == latency_only_fail -->{{local_verdict.n3_p95_ms}}<!-- /if -->",
            "exists only under the narrow N3 rule",
        ),
        (
            "diagnostic-only field outside the diagnostic branch",
            "{{benchmark.samples | comma_int}}",
            "exists only for a diagnostic benchmark",
        ),
        (
            "retest outside the diagnostic branch",
            "{{retest.records | int}}",
            "exists only for a diagnostic benchmark",
        ),
        (
            "a pass typed next to the bound verdict",
            "验收通过：`{{qa.overall | str}}`",
            "also claims a pass in prose",
        ),
        (
            "a pass typed next to the developer-machine verdict",
            "开发机（非验收证据）验收通过：`{{local.overall | str}}`",
            "also claims a pass in prose",
        ),
        (
            "verdict bound without a branch for a latency-only failure",
            "结论 `{{qa.overall | str}}`",
            "no branch for a run that failed on nothing but the N3 read-latency gate",
        ),
        (
            "B3 results cited without a branch for an unverified recovery",
            "{{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].arms.aios.healthy_branch_rate.median | pct(1)}}",
            "no branch for an AIOS arm that left healthy branches undone",
        ),
        ("condition on an unknown status root", "<!-- if summary.status == measured -->a<!-- /if -->", "may only compare"),
        ("condition giving the verdict a value it never takes", "<!-- if verdict.status == FAILED -->a<!-- /if -->", "is never 'FAILED'"),
        ("condition on a benchmark status it never takes", "<!-- if benchmark.status == official_target_measurement -->a<!-- /if -->", "is never"),
        (
            "developer-machine verdict cited without the label",
            "{{local_verdict.overall}}",
            "developer-machine evidence is cited without labelling",
        ),
        (
            "v3 field outside bound guard",
            "{{v3.local.n3_p95_ms | fixed(3)}}",
            "exists only when a verified v3 bundle is bound",
        ),
    ]
    for label, text, needle in audit_cases:
        if needle not in audit_errors(text):
            print(f"Self-test audit case {label!r} did not fail closed:\n{audit_errors(text)}", file=sys.stderr)
            return 1
    guarded_ok = (
        "<!-- if view.B5B.status == measured -->{{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median}}"
        "<!-- elif view.B5B.status == not_run -->未执行{{summary.tracks.B5B.status}}"
        "<!-- else -->部分执行{{summary.tracks.B5B.status}}<!-- /if -->\n"
        "<!-- if view.B1.ray.status != complete -->{{view.B1.ray.brief}}<!-- /if -->"
        "<!-- if view.B1.ray.status == complete -->{{summary.tracks.B1.groups[pair=aios+ray,agents=8].arms.ray.pss_bytes.median}}"
        "<!-- else -->{{view.B1.ray.at_highest_complete.ray.pss_median}}{{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.latency_ns.median | withheld_as(—)}}"
        "{{summary.tracks.B1.groups[pair=aios+ray,agents=8].paired.wilcoxon_p | withheld_as(—) | pval}}<!-- /if -->"
        "<!-- if view.B3.ray.status != complete -->{{view.B3.ray.note}}<!-- /if -->"
        "<!-- if view.B3.recovery_status == unverified -->AIOS 在 {{view.B3.aios.unfinished_work_at | join}} 未完成健康分支<!-- /if -->"
        "<!-- if verdict.status == latency_only_fail -->验收结论 {{qa.overall | str}}，p95 {{verdict.n3_p95_ms | fixed(3)}}<!-- /if -->"
        "<!-- if local_verdict.status == latency_only_fail -->开发机（非验收证据）{{local_verdict.overall}}<!-- /if -->"
        "<!-- if benchmark.status == diagnostic -->诊断运行 {{benchmark.samples | comma_int}} 条，复测 {{retest.records | int}} 条<!-- /if -->"
    )
    guarded_audit = audit_template(guarded_ok)
    if any("B5B" in error or "disclos" in error or "neither inside" in error for error in guarded_audit["errors"]):
        print(f"Self-test failed: audit rejected a correctly guarded template:\n{guarded_audit['errors']}", file=sys.stderr)
        return 1
    labelled = audit_template("开发机（非验收证据）：{{local.hardware_fingerprint.hostname}}")
    if any("developer-machine" in error for error in labelled["errors"]):
        print("Self-test failed: audit rejected a labelled developer-machine line", file=sys.stderr)
        return 1
    v3_guarded = audit_template("<!-- if v3.status == bound -->v3={{v3.commit | short_sha(7)}}<!-- /if -->")
    if any("v3.commit" in error for error in v3_guarded["errors"]):
        print(f"Self-test failed: audit rejected guarded v3 expression: {v3_guarded['errors']}", file=sys.stderr)
        return 1

    # Figures: collected, verified against the run's seal, installed and re-verified.
    with tempfile.TemporaryDirectory() as tmp:
        run_dir = Path(tmp) / "run"
        figures_dir = run_dir / "figures"
        dest_dir = Path(tmp) / "docs" / "figures"
        figures_dir.mkdir(parents=True)
        try:
            collect_figures(figures_dir)
            print("Self-test failed: missing figures were accepted", file=sys.stderr)
            return 1
        except BindingError as exc:
            if "is missing" not in str(exc):
                print(f"Self-test failed: missing-figure error was {exc}", file=sys.stderr)
                return 1
        for stem in REQUIRED_FIGURES:
            (figures_dir / f"{stem}.svg").write_text(_FIXTURE_FIGURE_SVG.format(stem=stem), encoding="utf-8")
        entries = collect_figures(figures_dir)
        try:
            verify_figure_seal(entries, figures_dir)
            print("Self-test failed: unsealed figures were accepted", file=sys.stderr)
            return 1
        except BindingError as exc:
            if "no sealed" not in str(exc):
                print(f"Self-test failed: unsealed-figure error was {exc}", file=sys.stderr)
                return 1
        manifest = run_dir / FIGURE_SEAL_NAME
        manifest.write_text(
            "".join(f"{entry['sha256']}  figures/{stem}.svg\n" for stem, entry in entries.items()),
            encoding="utf-8",
        )
        if verify_figure_seal(entries, figures_dir) != manifest:
            print("Self-test failed: sealed figures were not accepted", file=sys.stderr)
            return 1
        (figures_dir / "fig1_sandbox_density.svg").write_text("<svg>tampered</svg>", encoding="utf-8")
        try:
            verify_figure_seal(collect_figures(figures_dir), figures_dir)
            print("Self-test failed: a figure not covered by the seal was accepted", file=sys.stderr)
            return 1
        except BindingError as exc:
            if "not covered by the sealed manifest" not in str(exc):
                print(f"Self-test failed: tampered-figure error was {exc}", file=sys.stderr)
                return 1
        (figures_dir / "fig1_sandbox_density.svg").write_text(_FIXTURE_FIGURE_SVG.format(stem="fig1_sandbox_density"), encoding="utf-8")
        entries = collect_figures(figures_dir)
        verify_figure_seal(entries, figures_dir)
        actions = install_figures(entries, figures_dir, dest_dir)
        if set(actions.values()) != {"installed"}:
            print(f"Self-test failed: first install reported {actions}", file=sys.stderr)
            return 1
        if any(hashlib.sha256((dest_dir / f"{stem}.svg").read_bytes()).hexdigest() != entry["sha256"] for stem, entry in entries.items()):
            print("Self-test failed: an installed figure differs from its source", file=sys.stderr)
            return 1
        actions = install_figures(entries, figures_dir, dest_dir)
        if set(actions.values()) != {"unchanged"}:
            print(f"Self-test failed: second install reported {actions}", file=sys.stderr)
            return 1
        (dest_dir / "fig3_fault_recovery.svg").write_text("<svg>stale</svg>", encoding="utf-8")
        actions = install_figures(entries, figures_dir, dest_dir)
        if actions["fig3_fault_recovery"] != "replaced" or sorted(path.name for path in dest_dir.iterdir()) != sorted(f"{stem}.svg" for stem in REQUIRED_FIGURES):
            print(f"Self-test failed: replacing a stale figure reported {actions}", file=sys.stderr)
            return 1
        try:
            install_figures(entries, figures_dir, figures_dir / "nested")
            print("Self-test failed: figures were installed into the evidence directory", file=sys.stderr)
            return 1
        except BindingError as exc:
            if "must be separate from the evidence directory" not in str(exc):
                print(f"Self-test failed: nested-destination error was {exc}", file=sys.stderr)
                return 1

        # The command line itself, against the real template: nothing is written
        # without --write; with it the report and the six sealed figures are installed.
        if template_path is not None:
            out_doc = Path(tmp) / "out" / "report.rendered.md"
            out_figs = Path(tmp) / "out" / "figures"
            out_root = Path(tmp) / "out"
            problems: list[str] = []

            def dump(name: str, payload: Any) -> Path:
                path = Path(tmp) / name
                path.write_bytes(
                    payload
                    if isinstance(payload, bytes)
                    else json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8") + b"\n"
                )
                return path

            cli = [
                "--template", str(template_path),
                "--summary", str(dump("summary.json", capped)),
                "--qa", str(dump("N7.json", fx["qa_bytes"])),
                "--kernel-gates", str(dump("N2.json", gates)),
                "--baseline", str(dump("baseline.json", baseline)),
                "--local-qa", str(dump("local_N7.json", local)),
                "--local-gates", str(dump("local_N2.json", local_gates)),
                # --check compares an existing output and figure destination with
                # what renders now, so both point into the temporary directory.
                "--output", str(out_doc),
                "--figures-dest", str(out_figs),
                "--figures-dir", str(figures_dir),
            ]

            def run_cli(arguments: list[str]) -> tuple[Any, str, str]:
                out, err = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    try:
                        code: Any = main(arguments)
                    except SystemExit as exc:
                        code = exc.code
                return code, out.getvalue(), err.getvalue()

            def installed_digests() -> dict[str, str]:
                return {
                    path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                    for path in sorted(out_figs.iterdir())
                }

            def write_arguments() -> list[str]:
                return [*cli, "--write"]

            code, out, err = run_cli([*cli, "--check"])
            report: dict[str, Any] = json.loads(out) if code == 0 else {}
            if code != 0 or report.get("mode") != "check" or out_root.exists():
                problems.append(f"--check returned {code} in mode {report.get('mode')!r} or wrote output: {err[-300:]}")
            ray_gap = report.get("tracks", {}).get("B1", {}).get("competitor_gaps", {}).get("ray", {})
            if (
                report.get("tracks", {}).get("B5B", {}).get("status") != "not_run"
                or ray_gap.get("incomplete_at") != [16, 32, 64, 128]
                or ray_gap.get("highest_complete") != 8
            ):
                problems.append("--check does not report the capped arm with its densities and the unrun paid track")

            code, out, err = run_cli([*cli, "--output", str(out_doc)])
            if code != 0 or "{{" in out or "<!--" in out or out_root.exists():
                problems.append(f"without --write the report must go to stdout only (code {code}): {err[-300:]}")

            code, _, _ = run_cli([*cli, "--write", "--check"])
            if code != 2:
                problems.append(f"--write with --check was not refused (code {code})")
            code, _, _ = run_cli([*cli, "--write", "--allow-incomplete-tracks"])
            if code != 2:
                problems.append(f"--write on a preview was not refused (code {code})")
            without_figures = cli[: len(cli) - 2]  # drops --figures-dir and its value
            assert without_figures[-2:] == ["--figures-dest", str(out_figs)]
            code, _, _ = run_cli([*without_figures, "--write", "--output", str(out_doc), "--figures-dest", str(out_figs)])
            if code != 2:
                problems.append(f"--write without --figures-dir was not refused (code {code})")
            if out_root.exists():
                problems.append("a refused --write still created its output directory")

            code, out, err = run_cli(write_arguments())
            report = json.loads(out) if code == 0 else {}
            document = out_doc.read_text(encoding="utf-8") if out_doc.is_file() else ""
            if (
                code != 0
                or report.get("mode") != "write"
                or report.get("output") != str(out_doc)
                or report.get("figures", {}).get("destination") != str(out_figs)
                or set(report.get("figures", {}).get("actions", {}).values()) != {"installed"}
                or "{{" in document
                or "<!--" in document
                or installed_digests() != {f"{stem}.svg": entry["sha256"] for stem, entry in entries.items()}
            ):
                problems.append(f"--write did not install the report and the sealed figures (code {code}): {err[-300:]}")
            code, out, err = run_cli(write_arguments())
            report = json.loads(out) if code == 0 else {}
            if set(report.get("figures", {}).get("actions", {}).values()) != {"unchanged"}:
                problems.append(f"a repeated --write did not report every figure as unchanged: {err[-300:]}")

            # A figure that no longer matches the seal stops the run before anything is replaced.
            sealed_fig2 = (figures_dir / "fig2_fairness_psi.svg").read_bytes()
            before = installed_digests()
            try:
                (figures_dir / "fig2_fairness_psi.svg").write_bytes(b"<svg>tampered</svg>")
                code, _, err = run_cli([*cli, "--check"])
                if code != 1 or "not covered by the sealed manifest" not in err:
                    problems.append(f"--check accepted a figure outside the seal (code {code})")
                code, _, err = run_cli(write_arguments())
                if code != 1 or installed_digests() != before or out_doc.read_text(encoding="utf-8") != document:
                    problems.append(f"--write with an unsealed figure changed installed files (code {code})")
            finally:
                (figures_dir / "fig2_fairness_psi.svg").write_bytes(sealed_fig2)

            if problems:
                print("Self-test failed at stage command line:\n  - " + "\n  - ".join(problems), file=sys.stderr)
                return 1
            cli_ok = True

    # Evidence packages on disk: the narrow rule on both sites, the diagnostic
    # binding, the same-commit retest and --check as the final gate.
    with tempfile.TemporaryDirectory() as tmp:
        package_problems, packages = _self_test_packages(Path(tmp), fx, template_path)
    if package_problems:
        print("Self-test failed at stage evidence packages:\n  - " + "\n  - ".join(package_problems), file=sys.stderr)
        return 1

    # Positive path: audit the real template, then render it against every scenario.
    if template_path is None:
        print(
            json.dumps(
                {
                    "self_test": "PASS",
                    "template": None,
                    "fail_closed_cases": len(cases) + packages["counted"]["refused"],
                    "audit_cases": len(audit_cases),
                    "package_value_cases": packages["counted"]["value"],
                },
                ensure_ascii=False,
            )
        )
        return 0

    template_text = template_path.read_text(encoding="utf-8")
    audit = audit_template(template_text)
    if not audit["ok"]:
        print(json.dumps({"self_test": "FAIL", "stage": "audit_template", **audit}, ensure_ascii=False, indent=2))
        return 1
    paid_unrun = "真实付费模型配对 B5B 未执行，模型 Token 口径留空不表"
    variants: dict[str, tuple[dict[str, Any], dict[str, list[str], list[str]]]] = {
        "all_measured": (
            summary,
            {
                "must_contain": [
                    "真实模型配对（B5B）端到端中位时延",
                    "Ray 在同一密度下的 Tree PSS 中位数为",
                    "Docker 的冷就绪时延中位数为",
                    "全部对照臂均完成全部故障组",
                    "完整（AIOS 18/18）",
                ],
                "must_not_contain": [paid_unrun, "记录到 `pids.max` 触顶", "未执行", "Partial measurement", "原因未完全归类"],
            },
        ),
        "capped_no_paid_track": (
            capped,
            {
                "must_contain": [
                    paid_unrun,
                    "Ray 自 N≥16 起 4 个组（80 次失败运行）记录到 `pids.max` 触顶",
                    "Docker 在 N=128 的 1 个组（20 次失败运行）记录到 `pids.max` 触顶",
                    "在 Ray 最高的完整密度 N=8 下",
                    "冷就绪 P95 为 AIOS ",
                    "，比值 ",
                    "Docker 的冷就绪时延中位数为",
                    "Docker 在 N=128 的这个组有 20 次失败运行，每次均记录到进程数配额 `pids.max`（768）的触顶事件，该组不给出 Docker 的读数；其最高的完整组为 N=64",
                    "对照臂 5 组未完成",
                    "未执行（未请求、未规划）",
                    "Partial measurement",
                    "原因未完全归类",
                ],
                "must_not_contain": [
                    "真实模型配对（B5B）端到端中位时延",
                    "Ray 在同一密度下",
                    "全部对照臂均完成全部故障组",
                ],
            },
        ),
        "spotty_failures": (
            fx["spotty"],
            {
                "must_contain": [
                    "Ray 在 N=16、64 的 2 个组（40 次失败运行）记录到 `pids.max` 触顶",
                    "Docker 的全部 6 个组（120 次失败运行）记录到 `pids.max` 触顶",
                    "在 Ray 最高的完整密度 N=128 下",
                    "全部对照臂均完成全部故障组",
                    # a comparator that finished nothing: every reading of it is withheld, one by one
                    "Docker 的冷就绪时延中位数为 —（95% CI —），Tree PSS 中位数为 —，恢复时延 P95 为 —；"
                    "逐块配对差的中位数（AIOS 减 Docker）为 —，Wilcoxon 符号秩检验 p 值 —（— 个配对块）",
                    "冷就绪 P95 为 AIOS ",
                ],
                "must_not_contain": [
                    "N≥16",
                    "Ray 在同一密度下",
                    "Docker 在 N=32",
                ],
            },
        ),
        "paid_track_partial": (
            fx["paid_partial"],
            {
                "must_contain": [
                    "真实付费模型配对 B5B 未全部完成，本报告不给出其读数",
                    "对照臂 1 组未完成",
                    "原因未完全归类，该组不给出 AutoGen 的读数",
                ],
                "must_not_contain": [paid_unrun, "真实模型配对（B5B）端到端中位时延", "未执行（未请求、未规划）"],
            },
        ),
    }
    rendered_variants: dict[str, Any] = {}
    for name, (evidence, expectation) in variants.items():
        try:
            rendered, count, identity = render(template_text, summary=evidence)
        except BindingError as exc:
            print(f"Self-test FAIL at stage render ({name}): FAIL-CLOSED BINDING ERROR: {exc}", file=sys.stderr)
            return 1
        for needle in expectation["must_contain"]:
            if needle not in rendered:
                print(f"Self-test failed ({name}): rendered report lacks {needle!r}", file=sys.stderr)
                return 1
        for needle in expectation["must_not_contain"]:
            if needle in rendered:
                print(f"Self-test failed ({name}): rendered report must not contain {needle!r}", file=sys.stderr)
                return 1
        if "{{" in rendered or "}}" in rendered or "<!--" in rendered:
            print(f"Self-test failed ({name}): unresolved placeholder or marker remained after render", file=sys.stderr)
            return 1
        if "\n\n\n" in rendered:
            print(f"Self-test failed ({name}): blank-line run left by a dropped branch", file=sys.stderr)
            return 1
        rendered_cjk = len(CJK_RE.findall(PLACEHOLDER_RE.sub("", "\n".join(
            line for line in rendered.splitlines()
            if not (line.strip().startswith("|") or line.strip().startswith("!["))
        ))))
        rendered_variants[name] = {
            "placeholders_rendered": count,
            "prose_cjk": rendered_cjk,
            "tracks": {track: row["status"] for track, row in identity["track_view"].items()},
        }

    # The same template when both acceptances failed on the N3 read-latency gate and
    # on nothing else, as an official binding: FAILED and its numbers must be on the page.
    qa_failed, acceptance = _fixture_latency_failed(qa)
    local_failed, local_acceptance = _fixture_latency_failed(local)
    failed_digest = _fixture_digest(qa_failed)
    try:
        rendered, count, identity = render_document(
            template_text,
            summary=_mutated(
                _mutated(capped, "provenance", "acceptance_summary_sha256", value=failed_digest),
                "provenance", "hardware_fingerprint", "sha256", value=qa_failed["hardware_fingerprint"]["sha256"],
            ),
            qa=qa_failed,
            qa_digest=failed_digest,
            baseline=baseline,
            gates=gates,
            local=local_failed,
            local_gates=local_gates,
            figures=figures,
            acceptance=acceptance,
            local_acceptance=local_acceptance,
            allow_latency_only=True,
        )
    except BindingError as exc:
        print(f"Self-test FAIL at stage render (latency_only_failed): FAIL-CLOSED BINDING ERROR: {exc}", file=sys.stderr)
        return 1
    name = "latency_only_failed"
    for needle in _LATENCY_VARIANT["must_contain"]:
        if needle not in rendered:
            print(f"Self-test failed ({name}): rendered report lacks {needle!r}", file=sys.stderr)
            return 1
    # Code blocks may legitimately name a diagnostic run; the prose may not.
    for needle in _LATENCY_VARIANT["must_not_contain"]:
        if needle in blank_fenced(rendered):
            print(f"Self-test failed ({name}): rendered report must not contain {needle!r}", file=sys.stderr)
            return 1
    if "{{" in rendered or "}}" in rendered or "<!--" in rendered or "\n\n\n" in rendered:
        print(f"Self-test failed ({name}): unresolved placeholder, marker or blank-line run remained after render", file=sys.stderr)
        return 1
    rendered_variants[name] = {
        "placeholders_rendered": count,
        "prose_cjk": rendered_prose_cjk(rendered)[0],
        "tracks": {track: row["status"] for track, row in identity["track_view"].items()},
    }
    rendered_variants.update(packages["variant"])
    print(
        json.dumps(
            {
                "self_test": "PASS",
                "template": str(template_path),
                "fail_closed_cases": len(cases) + packages["counted"]["refused"],
                "audit_cases": len(audit_cases),
                "package_value_cases": packages["counted"]["value"],
                "roots_used": audit["roots_used"],
                "conditional_blocks": audit["conditional_blocks"],
                "prose_cjk_upper_bound": audit["prose_cjk"],
                "variants": rendered_variants,
                "mermaid_blocks": audit["mermaid_blocks"],
                "command_line": "PASS" if cli_ok and packages["cli"] else "NOT RUN",
                "evidence": "SYNTHETIC SELF-TEST FIXTURES (nothing written outside the temporary directory)",
                "warnings": audit["warnings"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def _load_json(path: Path) -> tuple[dict[str, Any], str]:
    """Return the parsed document and the SHA-256 of the exact bytes read."""
    try:
        raw = path.read_bytes()
        return json.loads(raw.decode("utf-8")), hashlib.sha256(raw).hexdigest()
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BindingError(f"Failed to read JSON {path}: {exc}") from exc


def _view_digest(view: dict[str, Any]) -> dict[str, Any]:
    """Compact per-track outcome for the JSON report: status plus competitor gaps."""
    digest: dict[str, Any] = {}
    for track, row in view.items():
        if row.get("status") == "not_run":
            digest[track] = {"status": "not_run", "reason": row.get("reason")}
            continue
        entry: dict[str, Any] = {
            "status": row["status"],
            "aios_complete_groups": f"{row['aios']['complete_groups']}/{row['groups']}",
            "competitor_incomplete_groups": row["competitor_incomplete_groups"],
        }
        gaps = {
            arm: {
                "status": arm_row["status"],
                "incomplete_at": arm_row["incomplete_at"],
                "failed_runs": arm_row["failed_runs"],
                "highest_complete": arm_row["highest_complete"],
            }
            for arm, arm_row in row.items()
            if isinstance(arm_row, dict) and arm_row.get("status") in (ARM_CAPPED, ARM_INCOMPLETE)
        }
        if gaps:
            entry["competitor_gaps"] = gaps
        digest[track] = entry
    return digest


def _write_atomic(dest: Path, text: str) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(dest)
    finally:
        if tmp.exists():
            tmp.unlink()


DEFAULT_TEMPLATE = Path("docs/TECHNICAL_REPORT.template.md")


def _default_output(template: Path) -> Path:
    """X.template.md renders into X.md; any other template into X.rendered.md beside it."""
    if template.stem.endswith(".template"):
        return template.with_name(f"{template.stem[: -len('.template')]}{template.suffix}")
    return template.with_name(f"{template.stem}.rendered{template.suffix}")


def _installed_figure_digests(dest_dir: Path, stems: tuple[str, ...]) -> dict[str, str | None]:
    """SHA-256 of each installed figure, or None where it is missing or not a regular file."""
    found: dict[str, str | None] = {}
    for stem in stems:
        path = dest_dir / f"{stem}.svg"
        found[stem] = _file_digest(path) if path.is_file() and not path.is_symlink() else None
    return found


def _acceptance_summary(verdict: dict[str, Any] | None) -> dict[str, Any] | None:
    """The verdict as the JSON report states it: the recital of every step would only bloat it."""
    if verdict is None:
        return None
    return {key: value for key, value in verdict.items() if key != "step_results"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--template", type=Path, default=DEFAULT_TEMPLATE, help="Report template (default: %(default)s)")
    parser.add_argument("--summary", type=Path, help="Path to the official target's benchmarks_v2 summary.json")
    parser.add_argument(
        "--qa",
        type=Path,
        help="Path to the official target's N7/final_summary.json (aios.final_check_rust.v1); N0..N6 are read next to it",
    )
    parser.add_argument("--baseline", type=Path, help="Optional path to a Baseline v0 summary.json measured on the same target")
    parser.add_argument(
        "--kernel-gates",
        type=Path,
        help="Path to the official target's N2/phase2_kernel_gates.json (aios.phase2.kernel_gates.v1) of the same N7 run",
    )
    parser.add_argument(
        "--local-qa",
        type=Path,
        help="Capability contrast only: N7/final_summary.json of the same acceptance run on the developer machine",
    )
    parser.add_argument(
        "--local-gates",
        type=Path,
        help="Capability contrast only: the developer machine's N2/phase2_kernel_gates.json (requires --local-qa)",
    )
    parser.add_argument(
        "--figures-dir",
        type=Path,
        help="Run directory holding fig1..fig6 .svg; its EVIDENCE.sha256 (here or in the parent) must cover every figure",
    )
    parser.add_argument(
        "--figures-dest",
        type=Path,
        help="Directory --write installs the figures into and --check compares them against (default: <template directory>/figures)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help=(
            "Rendered Markdown path used by --write and, when it exists, compared by --check "
            "(default: docs/TECHNICAL_REPORT.md for the default template, else <template name>.rendered.md beside it)"
        ),
    )
    parser.add_argument("--in-place", action="store_true", help="--write overwrites --template instead of writing the --output file")
    parser.add_argument(
        "--write",
        action="store_true",
        help="Final binding: render, then install fig1..fig6.svg (each copy re-verified by SHA-256) and write the document",
    )
    parser.add_argument("--check", action="store_true", help="Verify rendering without writing anything")
    parser.add_argument("--audit-template", action="store_true", help="Run static report-contract lint on --template")
    parser.add_argument(
        "--allow-incomplete-tracks",
        action="store_true",
        help="Preview only: bind non-measured tracks and watermark the output as a non-submittable preview",
    )
    parser.add_argument(
        "--allow-n3-latency-only-fail",
        action="store_true",
        help=(
            "Narrow disclosure rule: accept an N7 (official target and developer machine alike) whose only "
            "failure is the N3 read-latency gate; every other step, stage and gate is checked against the "
            "acceptance package next to N7, and the report renders the FAILED verdict with the real p95"
        ),
    )
    parser.add_argument(
        "--diagnostic-benchmark",
        action="store_true",
        help=(
            "Bind --summary as a diagnostic benchmark run on the acceptance host, before the accepted commit "
            "(requires --qa, --f5-retest and --baseline; never an official measurement and never a cross-host delta)"
        ),
    )
    parser.add_argument(
        "--f5-retest",
        type=Path,
        help="Same-commit paired F5 retest package, bound only beside --diagnostic-benchmark",
    )
    parser.add_argument(
        "--v3-bundle",
        type=Path,
        help="Optional verified AIOS v3 evidence directory containing SHA256SUMS and evidence-index.json",
    )
    parser.add_argument(
        "--expect-target-platform",
        default=DEFAULT_TARGET_PLATFORM,
        help="Platform label the evidence must declare in provenance.target_platform (default: %(default)s)",
    )
    parser.add_argument("--self-test", action="store_true", help="Run built-in fail-closed and end-to-end self-test")
    args = parser.parse_args(argv)

    if args.self_test:
        target = args.template if args.template.is_file() else None
        return run_self_test(target)

    if not args.template.is_file():
        print(f"ERROR: template file not found: {args.template}", file=sys.stderr)
        return 2

    template_text = args.template.read_text(encoding="utf-8")

    if args.audit_template:
        report = audit_template(template_text)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if report["ok"] else 1

    if args.summary is None and args.qa is None:
        parser.error("Provide --summary and/or --qa, or use --audit-template / --self-test")
    if args.diagnostic_benchmark:
        missing = [
            flag
            for flag, value in (
                ("--summary", args.summary),
                ("--qa", args.qa),
                ("--f5-retest", args.f5_retest),
                ("--baseline", args.baseline),
            )
            if value is None
        ]
        if missing:
            parser.error(
                f"--diagnostic-benchmark requires {', '.join(missing)}: the report names where Baseline v0 "
                f"came from, takes no delta, and binds the same-commit retest"
            )
    if args.f5_retest is not None and not args.diagnostic_benchmark:
        parser.error("--f5-retest is bound only together with --diagnostic-benchmark")
    if args.allow_n3_latency_only_fail and args.qa is None:
        parser.error("--allow-n3-latency-only-fail applies to the acceptance passed with --qa")
    if args.write:
        # A preview is never written, and a final binding always carries its figures.
        if args.check:
            parser.error("--check and --write are mutually exclusive")
        if args.allow_incomplete_tracks:
            parser.error("--write refuses a preview: output bound with --allow-incomplete-tracks is never written")
        if args.figures_dir is None:
            parser.error("--write requires --figures-dir")
    figures_dest = args.figures_dest if args.figures_dest is not None else args.template.parent / "figures"
    document_dest = (
        args.template
        if args.in_place
        else args.output
        if args.output is not None
        else _default_output(args.template)
    )
    if args.write and document_dest == args.template and not args.in_place:
        parser.error("--output is the template itself; pass --in-place to say that overwriting it is meant")

    try:
        summary, _ = _load_json(args.summary) if args.summary is not None else (None, "")
        qa, qa_digest = _load_json(args.qa) if args.qa is not None else (None, "")
        baseline, _ = _load_json(args.baseline) if args.baseline is not None else (None, "")
        gates, _ = _load_json(args.kernel_gates) if args.kernel_gates is not None else (None, "")
        local, _ = _load_json(args.local_qa) if args.local_qa is not None else (None, "")
        local_gates, _ = _load_json(args.local_gates) if args.local_gates is not None else (None, "")

        # The narrow rule and the diagnostic binding read the acceptance package
        # that holds the N7 file: N3, R6.7, WAL and N0 by the digests N7 recorded,
        # the SDK matrix by the binaries it names (N7 lists it without a digest).
        acceptance: dict[str, Any] | None = None
        local_acceptance: dict[str, Any] | None = None
        diagnostic: dict[str, Any] | None = None
        retest: dict[str, Any] | None = None
        v3_bundle: dict[str, Any] | None = None
        benchmark_mode = BENCHMARK_DIAGNOSTIC if args.diagnostic_benchmark else BENCHMARK_OFFICIAL
        if args.qa is not None and (args.allow_n3_latency_only_fail or args.diagnostic_benchmark):
            acceptance = load_acceptance_package(acceptance_package_root(args.qa), qa)
            if args.local_qa is not None:
                local_acceptance = load_acceptance_package(acceptance_package_root(args.local_qa), local)
        if args.diagnostic_benchmark:
            diagnostic = load_diagnostic_benchmark(args.summary)
            retest = load_f5_retest(args.f5_retest)
        if args.v3_bundle is not None:
            v3_bundle = load_v3_bundle(args.v3_bundle, qa=qa, local=local)

        figure_entries: dict[str, dict[str, Any]] = {}
        figure_seal: Path | None = None
        if args.figures_dir is not None:
            figure_entries = collect_figures(args.figures_dir)
            figure_seal = verify_figure_seal(figure_entries, args.figures_dir)

        rendered, count, identity = render_document(
            template_text,
            summary=summary,
            qa=qa,
            baseline=baseline,
            gates=gates,
            local=local,
            local_gates=local_gates,
            figures=figure_entries,
            allow_incomplete_tracks=args.allow_incomplete_tracks,
            expected_target=args.expect_target_platform,
            qa_digest=qa_digest or None,
            acceptance=acceptance,
            local_acceptance=local_acceptance,
            allow_latency_only=args.allow_n3_latency_only_fail,
            benchmark_mode=benchmark_mode,
            diagnostic=diagnostic,
            retest=retest,
            v3=v3_bundle,
        )

        # The band is measured on the bound text, where placeholder values have
        # become words; the template audit only ever sees the template.
        prose_cjk, total_cjk = rendered_prose_cjk(rendered)
        if (args.check or args.write) and not args.allow_incomplete_tracks:
            require_prose_band(rendered)

        # --check also answers whether what was written before is still what the
        # evidence renders, and whether the installed figures are the sealed ones.
        document_check: dict[str, Any] | None = None
        if args.check and document_dest.is_file():
            same = document_dest.read_text(encoding="utf-8") == rendered
            document_check = {"path": str(document_dest), "matches": same}
            if not same:
                raise BindingError(
                    f"{document_dest} differs from what {args.template} renders from this evidence now; "
                    f"rerun --write or restore the evidence the document was bound to"
                )
        figure_check: dict[str, Any] | None = None
        if args.check and args.figures_dir is not None and figures_dest.is_dir():
            installed = _installed_figure_digests(figures_dest, REQUIRED_FIGURES)
            same = all(installed[stem] == entry["sha256"] for stem, entry in figure_entries.items())
            figure_check = {"path": str(figures_dest), "matches": same, "sha256": installed}
            if not same:
                raise BindingError(
                    f"the figures installed under {figures_dest} are not the sealed ones from "
                    f"{args.figures_dir}; rerun --write"
                )

        # Everything above is verification; the first write happens only here.
        figure_actions: dict[str, str] | None = None
        if args.write:
            figure_actions = install_figures(figure_entries, args.figures_dir, figures_dest)
            _write_atomic(document_dest, rendered)
    except BindingError as exc:
        print(f"FAIL-CLOSED BINDING ERROR: {exc}", file=sys.stderr)
        return 1

    status = "PREVIEW" if args.allow_incomplete_tracks else "OK"
    if args.allow_incomplete_tracks:
        rendered = PREVIEW_BANNER + rendered
    bound = {
        "status": status,
        "mode": "write" if args.write else "check" if args.check else "stdout",
        "placeholders_bound": count,
        "target_platform": identity.get("target_platform"),
        "hostname": identity.get("hostname"),
        "kernel_release": identity.get("kernel_release"),
        "os_release": identity.get("os_release"),
        "source_commit": identity.get("source_commit"),
        "n7_summary_sha256": identity.get("n7_summary_sha256")
        or (identity.get("benchmark") or {}).get("n7_summary_sha256"),
        "prose_cjk": prose_cjk,
        "total_cjk": total_cjk,
        "capability_profile": identity.get("capability_profile"),
        "degraded_capabilities": identity.get("degraded_capabilities"),
        "landlock_abi": identity.get("landlock_abi"),
        "kernel_gates": identity.get("kernel_gates"),
        "acceptance": _acceptance_summary(identity.get("verdict")),
        "developer_machine_capability": identity.get("developer_machine_capability"),
        "developer_acceptance": _acceptance_summary(identity.get("developer_verdict")),
        "benchmark": identity.get("benchmark"),
        "retest": identity.get("retest"),
        "v3": (
            {
                "status": V3_BOUND,
                "commit": v3_bundle["commit"],
                "followup_commit": v3_bundle["followup_commit"],
                "manifest_entries": v3_bundle["manifest_entries"],
            }
            if v3_bundle is not None
            else {"status": V3_NONE}
        ),
        "tracks": _view_digest(identity["track_view"]),
        "figures": {
            "source": str(args.figures_dir) if args.figures_dir is not None else None,
            "seal": str(figure_seal) if figure_seal is not None else None,
            "sha256": {stem: entry["sha256"] for stem, entry in figure_entries.items()},
        },
    }
    if document_check is not None:
        bound["document"] = document_check
    if figure_check is not None:
        bound["figures"]["installed"] = figure_check
    if args.write:
        bound["output"] = str(document_dest)
        bound["figures"]["destination"] = str(figures_dest)
        bound["figures"]["actions"] = figure_actions

    if args.check or args.write:
        print(json.dumps(bound, ensure_ascii=False))
        return 0

    sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
