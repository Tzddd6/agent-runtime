#!/usr/bin/env bash
# =============================================================================
# AIOS Phase 3 / Stage N2 — delegated acceptance runner (openEuler 24.03 / NUC)
# =============================================================================
# Re-runs the Phase 3 exit gate inside one *delegated* systemd user unit so that
# real cgroup v2 enforcement (cpu/memory/pids) is available to the tests:
#
#   systemd-run --user --wait --pipe --collect -p Delegate=yes \
#     -p CPUQuota=200% -p MemoryMax=2G -p MemorySwapMax=0 -p TasksMax=320 \
#     /bin/bash tools/phase3_delegated_run.sh \
#       /tmp/aios-rust-venv/bin/python3 "$PWD" "/tmp/aios-rust-eval/artifacts"
#
# Positional arguments:
#   $1  venv python interpreter (must already have the _aios_native wheel)
#   $2  project root (the directory containing tests/ and tools/)
#   $3  artifacts directory (all logs and JSON evidence are written here)
#
# Optional environment:
#   AIOS_TEST_CGROUP_ROOT  delegated workers subtree. If unset it is derived as
#                          /sys/fs/cgroup<self-cgroup-rel>/workers (plan §7 N2).
#   AIOS_PHASE3_STRICT_METRICS=1  pass --strict to measure_phase3_metrics.py so a
#                          missed RSS/latency target fails the run (default soft).
#   AIOS_PHASE3_CHAOS_ROUNDS      chaos rounds for test_linux_hardening.py (60).
#
# Exit codes: 0 all gates passed, 1 one or more gates failed, 2 setup/misconfig.
# =============================================================================
set -euo pipefail

PY="${1:?usage: phase3_delegated_run.sh <venv-python> <project-root> <artifacts-dir>}"
PROJ="${2:?usage: phase3_delegated_run.sh <venv-python> <project-root> <artifacts-dir>}"
ART="${3:?usage: phase3_delegated_run.sh <venv-python> <project-root> <artifacts-dir>}"

say() { printf '%s\n' "$*"; }
fail_setup() {
    printf 'PHASE3_DELEGATED_SETUP_FAILED: %s\n' "$*" >&2
    exit 2
}

# -----------------------------------------------------------------------------
# 0. argument / host validation
# -----------------------------------------------------------------------------
if [ ! -d "$PROJ" ]; then
    fail_setup "project root does not exist: $PROJ"
fi
if [ ! -d "$PROJ/tests" ] || [ ! -d "$PROJ/tools" ]; then
    fail_setup "project root is missing tests/ or tools/: $PROJ"
fi
if ! command -v "$PY" >/dev/null 2>&1 && [ ! -x "$PY" ]; then
    fail_setup "python interpreter is not executable: $PY"
fi
if [ "$(uname -s)" != "Linux" ]; then
    fail_setup "this runner requires Linux (uname -s = $(uname -s))"
fi
if [ ! -d /sys/fs/cgroup ]; then
    fail_setup "/sys/fs/cgroup is not mounted (cgroup v2 required)"
fi

PROJ="$(cd "$PROJ" && pwd)"
mkdir -p "$ART"
ART="$(cd "$ART" && pwd)"

export PYTHONDONTWRITEBYTECODE=1
export LANG=C.UTF-8
export LC_ALL="${LC_ALL:-C.UTF-8}"
export AIOS_BACKEND=rust

# -----------------------------------------------------------------------------
# 1. derive / prepare the delegated cgroup v2 subtree
# -----------------------------------------------------------------------------
CG_REL="$(awk -F: '$1 == "0" { print $3 }' /proc/self/cgroup | head -n 1)"
if [ -z "$CG_REL" ]; then
    fail_setup "could not read the unified cgroup v2 path from /proc/self/cgroup"
fi
CG_ROOT="/sys/fs/cgroup${CG_REL}"

if [ -n "${AIOS_TEST_CGROUP_ROOT:-}" ]; then
    CG="$AIOS_TEST_CGROUP_ROOT"
else
    CG="$CG_ROOT/workers"
fi
export AIOS_TEST_CGROUP_ROOT="$CG"

say "PHASE3_DELEGATED_PROJECT=$PROJ"
say "PHASE3_DELEGATED_PYTHON=$PY"
say "PHASE3_DELEGATED_ARTIFACTS=$ART"
say "PHASE3_DELEGATED_CGROUP_ROOT=$CG"
say "PHASE3_DELEGATED_CGROUP_PARENT=$CG_ROOT"

prepare_cgroup() {
    mkdir -p "$CG_ROOT/aios_self" "$CG" 2>/dev/null \
        || fail_setup "cannot create delegated cgroups under $CG_ROOT (need Delegate=yes and a non-root user)"
    if [ ! -w "$CG_ROOT" ]; then
        fail_setup "$CG_ROOT is not writable by uid=$(id -u)"
    fi
    # cgroup v2 "no internal processes" rule: park this script in a sibling leaf
    # before enabling the controllers on the parent.
    if [ "$(tr -d '[:space:]' <"$CG_ROOT/aios_self/cgroup.procs" 2>/dev/null || true)" != "$$" ]; then
        printf '%s\n' "$$" >"$CG_ROOT/aios_self/cgroup.procs" 2>/dev/null \
            || fail_setup "cannot move pid $$ into $CG_ROOT/aios_self/cgroup.procs"
    fi
    if ! printf '+cpu +memory +pids\n' >"$CG_ROOT/cgroup.subtree_control" 2>/dev/null; then
        fail_setup "cannot enable cpu/memory/pids in $CG_ROOT/cgroup.subtree_control"
    fi
    if ! printf '+cpu +memory +pids\n' >"$CG/cgroup.subtree_control" 2>/dev/null; then
        fail_setup "cannot enable cpu/memory/pids in $CG/cgroup.subtree_control"
    fi
    for required in cgroup.controllers cgroup.subtree_control cgroup.procs cgroup.events; do
        [ -e "$CG/$required" ] || fail_setup "delegated subtree is missing $CG/$required"
    done
    if [ ! -e "$CG/cgroup.kill" ]; then
        fail_setup "delegated subtree is missing $CG/cgroup.kill (needs Linux >= 5.14)"
    fi
    local controls
    controls="$(cat "$CG/cgroup.controllers" 2>/dev/null || true)"
    for controller in cpu memory pids; do
        case " $controls " in
            *" $controller "*) : ;;
            *) fail_setup "controller '$controller' is not delegated to $CG (controllers: $controls)" ;;
        esac
    done
}

prepare_cgroup
cd "$PROJ"

# -----------------------------------------------------------------------------
# 2. step runner: every command is teed to $ART/<step>.log, failures are collected
# -----------------------------------------------------------------------------
FAILURES=0
FAILED_STEPS=()
STEP_NAMES=()
STEP_RESULTS=()

run_step() {
    local name="$1"
    shift
    local logfile="$ART/${name}.log"
    STEP_NAMES+=("$name")
    say ""
    say "=== STEP ${name} ===" | tee "$logfile"
    say "CMD: $*" | tee -a "$logfile"
    set +e
    "$@" 2>&1 | tee -a "$logfile"
    local rc="${PIPESTATUS[0]}"
    set -e
    STEP_RESULTS+=("$name:rc=$rc")
    if [ "$rc" -eq 0 ]; then
        say "STEP ${name} OK (rc=0)" | tee -a "$logfile"
    else
        say "STEP ${name} FAILED (rc=$rc)" | tee -a "$logfile"
        FAILURES=$((FAILURES + 1))
        FAILED_STEPS+=("$name rc=$rc (log: $logfile)")
    fi
    return 0
}

json_field() {
    # json_field <file> <key> -> prints the value or nothing (never fails the script)
    "$PY" -B -c 'import json,sys
try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        value = json.load(handle)
    print(value.get(sys.argv[2], ""))
except Exception:
    print("")' "$1" "$2" 2>/dev/null || true
}

# -----------------------------------------------------------------------------
# 3. gates
# -----------------------------------------------------------------------------
run_step 01_targeted "$PY" -B -m unittest \
    tests.test_architecture_gaps_closed \
    tests.test_order_service_guardrails \
    tests.test_r3_merge_fixes \
    tests.test_proj3_requirements -v

run_step 02_discover "$PY" -B -m unittest discover -s tests -v

CHAOS_ROUNDS="${AIOS_PHASE3_CHAOS_ROUNDS:-60}"
run_step 03_hardening "$PY" -B tools/test_linux_hardening.py \
    --cgroup-root "$CG" \
    --chaos-rounds "$CHAOS_ROUNDS" \
    --out "$ART/n2_linux_hardening.json"

WORKER_BIN="${AIOS_WORKER_BIN:-$PROJ/rust/target/release/aios-worker}"
METRICS_ARGS=("$PY" -B tools/measure_phase3_metrics.py --backend rust --out "$ART/metrics-linux.json")
if [ -x "$WORKER_BIN" ]; then
    METRICS_ARGS+=(--worker-bin "$WORKER_BIN")
else
    say "WARNING: native worker binary not found at $WORKER_BIN; metrics will report unavailable"
fi
if [ "${AIOS_PHASE3_STRICT_METRICS:-0}" = "1" ]; then
    METRICS_ARGS+=(--strict)
fi
run_step 04_metrics "${METRICS_ARGS[@]}"

# -----------------------------------------------------------------------------
# 4. hard zero-orphan assertions (plan §7 Stage N2)
# -----------------------------------------------------------------------------
ORPHAN_DIRS="$(find "$CG" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sort | head -n 20 | tr '\n' ' ' || true)"
CGROUP_PROCS="$(cat "$CG/cgroup.procs" 2>/dev/null | tr -d '[:space:]' || true)"

if [ -n "$ORPHAN_DIRS" ]; then
    say "HARD_ASSERT_FAILED zero_orphan_cgroups path=$CG dirs=$ORPHAN_DIRS"
    FAILURES=$((FAILURES + 1))
    FAILED_STEPS+=("zero_orphan_cgroups: $ORPHAN_DIRS")
else
    say "HARD_ASSERT_OK zero_orphan_cgroups path=$CG"
fi
if [ -n "$CGROUP_PROCS" ]; then
    say "HARD_ASSERT_FAILED cgroup_procs_empty path=$CG procs=$CGROUP_PROCS"
    FAILURES=$((FAILURES + 1))
    FAILED_STEPS+=("cgroup_procs_not_empty: $CGROUP_PROCS")
else
    say "HARD_ASSERT_OK cgroup_procs_empty path=$CG"
fi

# -----------------------------------------------------------------------------
# 5. evidence summary
# -----------------------------------------------------------------------------
TESTS_RAN="$(grep -oE 'Ran [0-9]+ tests?' "$ART/02_discover.log" 2>/dev/null | tail -n 1 | awk '{print $2}' || true)"
DISCOVER_OK="$(grep -cE '^OK( \(skipped=[0-9]+\))?$' "$ART/02_discover.log" 2>/dev/null || true)"
HARDENING_STATUS="$(json_field "$ART/n2_linux_hardening.json" status)"
METRICS_STATUS="$(json_field "$ART/metrics-linux.json" status)"
METRICS_PASSED="$(json_field "$ART/metrics-linux.json" passed)"
GIT_COMMIT="$(git -C "$PROJ" rev-parse HEAD 2>/dev/null || true)"
KERNEL="$(uname -r)"
PY_VERSION="$("$PY" -c 'import platform,sys;print(sys.version.split()[0])' 2>/dev/null || true)"

{
    printf '{\n'
    printf '  "schema": "aios.phase3_delegated_run.v1",\n'
    printf '  "generated_at": "%s",\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '  "status": "%s",\n' "$([ "$FAILURES" -eq 0 ] && echo passed || echo failed)"
    printf '  "platform": "%s",\n' "$(uname -s)"
    printf '  "kernel": "%s",\n' "$KERNEL"
    printf '  "python": "%s",\n' "$PY_VERSION"
    printf '  "interpreter": "%s",\n' "$PY"
    printf '  "project_root": "%s",\n' "$PROJ"
    printf '  "artifacts_dir": "%s",\n' "$ART"
    printf '  "backend_env": "rust",\n'
    printf '  "git_commit": "%s",\n' "$GIT_COMMIT"
    printf '  "cgroup_root": "%s",\n' "$CG"
    printf '  "tests_ran": "%s",\n' "$TESTS_RAN"
    printf '  "discover_ok_lines": "%s",\n' "$DISCOVER_OK"
    printf '  "hardening_status": "%s",\n' "$HARDENING_STATUS"
    printf '  "metrics_status": "%s",\n' "$METRICS_STATUS"
    printf '  "metrics_passed": "%s",\n' "$METRICS_PASSED"
    printf '  "chaos_rounds": "%s",\n' "$CHAOS_ROUNDS"
    printf '  "orphan_dirs": "%s",\n' "$ORPHAN_DIRS"
    printf '  "cgroup_procs": "%s",\n' "$CGROUP_PROCS"
    printf '  "failures": %s,\n' "$FAILURES"
    printf '  "steps": ['
    first=1
    for result in "${STEP_RESULTS[@]}"; do
        if [ "$first" -eq 1 ]; then first=0; else printf ', '; fi
        printf '"%s"' "$result"
    done
    printf '],\n'
    printf '  "failed_steps": ['
    first=1
    if [ "${#FAILED_STEPS[@]}" -gt 0 ]; then
        for failed in "${FAILED_STEPS[@]}"; do
            if [ "$first" -eq 1 ]; then first=0; else printf ', '; fi
            printf '"%s"' "$failed"
        done
    fi
    printf ']\n'
    printf '}\n'
} >"$ART/phase3_delegated_summary.json"

say ""
say "=== PHASE3 DELEGATED SUMMARY ($ART/phase3_delegated_summary.json) ==="
cat "$ART/phase3_delegated_summary.json"

if [ "$FAILURES" -ne 0 ]; then
    say ""
    say "PHASE3_DELEGATED_FAILED failures=$FAILURES"
    for failed in "${FAILED_STEPS[@]}"; do
        say "  - FAILED: $failed"
    done
    exit 1
fi

say ""
say "=== AIOS_PHASE3_DELEGATED_PASSED ==="
exit 0
