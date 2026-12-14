#!/usr/bin/env bash
# Stage N7 one-click offline acceptance of the Rust delivery tree (plan section 7, N7.2).
#
# Order: FILES.sha256 -> vendor-locked copy -> offline locked build/test -> ABI and binaries -> delegated
# cgroup v2 regression (116 tests, zero skipped) + test_linux_hardening.py -> a second fresh delegated unit
# running validate_linux.py -> a third fresh unit with native smoke, stress, and contract gates -> version-bound summary.
# No step can be skipped; "=== AIOS_PROJ3_RUST_ACCEPTANCE_PASSED ===" is printed only when every step passed.
#
# Exit 0 passed; 1 a step failed; 2 usage; 4 precondition failure (missing tool, dirty tree, no version binding).
set -u -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EVIDENCE=""
ROOT=""
REPO=""
PYTHON="${AIOS_PYTHON:-python3}"
MANIFEST=""
MANIFEST_SHA=""
ALLOW_DIRTY=0
ALLOW_LANDLOCK_ENOSYS=0
EXPECT_TESTS=116
STATIC_GATES=1
RELEASE_SOAK=0
N3_MODE=original
KEEP_WORKDIR=0
HARDENING_ROUNDS=""
HARDENING_ROUNDS_SET=0
REQUIRE_CARGO=()
ATTACH=()
WORK_DIR=""
CARGO_HOME_DIR=""
SEQ=0
STEP_RECORDED=1
STEPS_FILE=""
SCRUBBED=()
FAILED_STEP=""
FAILED_REASON=""
PASSED_MARKER="=== AIOS_PROJ3_RUST_ACCEPTANCE_PASSED ==="
FAILED_MARKER="=== AIOS_PROJ3_RUST_ACCEPTANCE_FAILED ==="

usage() {
  cat <<'USAGE'
Usage: FINAL_CHECK_RUST.sh --evidence-dir DIR [--root DIR] [--repo DIR] [--python BIN] [--manifest FILE]
                            [--manifest-sha256 HEX] [--allow-dirty] [--expect-tests N] [--static-gates]
                            [--allow-landlock-enosys] [--n3-sharded-v2]
                            [--hardening-rounds N | --release-soak] [--require-cargo-test REGEX]... [--evidence STAGE=FILE]...
                            [--keep-workdir]

  --evidence-dir DIR        where every log and JSON is written (required)
  --root DIR                delivery tree containing FILES.sha256 and tools/ (default: parent of this script)
  --repo DIR                git checkout providing the version binding when --root is not a git tree
  --python BIN              interpreter (default: $AIOS_PYTHON or python3)
  --manifest FILE           integrity manifest (default: <root>/FILES.sha256)
  --manifest-sha256 HEX     pin the expected manifest digest (published out of band)
  --allow-dirty             accept a dirty working tree (recorded in the summary)
  --allow-landlock-enosys   accept only openEuler 24.03 Landlock ENOSYS and record degradation
  --expect-tests N          minimum number of regression tests, all must pass with none skipped (default 116)
  --static-gates            run cargo fmt --check and locked offline cargo clippy -D warnings (default)
  --hardening-rounds N      development chaos rounds for test_linux_hardening.py (default 60)
  --release-soak            require 600 chaos rounds for release evidence
  --require-cargo-test RX   a cargo test whose name matches RX must be reported "... ok" (repeatable)
  --evidence STAGE=FILE     attach externally produced evidence for N3, N5, N6 or N7 (never replaces a step)
  --n3-sharded-v2          independent Linux 8-process epoll measurement (default: original asyncio)
  --keep-workdir            keep the temporary copy used for the build and tests
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --evidence-dir) [ $# -ge 2 ] || { usage >&2; exit 2; }; EVIDENCE="$2"; shift 2 ;;
    --root) [ $# -ge 2 ] || { usage >&2; exit 2; }; ROOT="$2"; shift 2 ;;
    --repo) [ $# -ge 2 ] || { usage >&2; exit 2; }; REPO="$2"; shift 2 ;;
    --python) [ $# -ge 2 ] || { usage >&2; exit 2; }; PYTHON="$2"; shift 2 ;;
    --manifest) [ $# -ge 2 ] || { usage >&2; exit 2; }; MANIFEST="$2"; shift 2 ;;
    --manifest-sha256) [ $# -ge 2 ] || { usage >&2; exit 2; }; MANIFEST_SHA="$2"; shift 2 ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    --allow-landlock-enosys) ALLOW_LANDLOCK_ENOSYS=1; shift ;;
    --expect-tests) [ $# -ge 2 ] || { usage >&2; exit 2; }; EXPECT_TESTS="$2"; shift 2 ;;
    --static-gates) STATIC_GATES=1; shift ;;
    --n3-sharded-v2) N3_MODE=sharded-epoll-v2; shift ;;
    --release-soak) RELEASE_SOAK=1; shift ;;
    --hardening-rounds) [ $# -ge 2 ] || { usage >&2; exit 2; }; HARDENING_ROUNDS="$2"; HARDENING_ROUNDS_SET=1; shift 2 ;;
    --require-cargo-test) [ $# -ge 2 ] || { usage >&2; exit 2; }; REQUIRE_CARGO+=("$2"); shift 2 ;;
    --evidence)
      [ $# -ge 2 ] || { usage >&2; exit 2; }
      case "$2" in N3=*|N5=*|N6=*|N7=*) ATTACH+=("$2") ;; *) echo "USAGE --evidence accepts N3, N5, N6 or N7 only: $2" >&2; exit 2 ;; esac
      shift 2 ;;
    --keep-workdir) KEEP_WORKDIR=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "USAGE unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done
[ -n "$EVIDENCE" ] || { echo "USAGE --evidence-dir is required" >&2; usage >&2; exit 2; }
printf '%s' "$EXPECT_TESTS" | grep -Eq '^[0-9]+$' || { echo "USAGE --expect-tests must be an integer" >&2; exit 2; }
[ "$HARDENING_ROUNDS_SET" -eq 0 ] || printf '%s' "$HARDENING_ROUNDS" | grep -Eq '^[0-9]+$' || { echo "USAGE --hardening-rounds must be an integer" >&2; exit 2; }
if [ "$RELEASE_SOAK" -eq 1 ]; then
  [ "$HARDENING_ROUNDS_SET" -eq 0 ] || [ "$HARDENING_ROUNDS" = 600 ] || { echo "USAGE --release-soak requires 600 chaos rounds" >&2; exit 2; }
  HARDENING_ROUNDS=600
fi
HARDENING_ROUNDS="${HARDENING_ROUNDS:-60}"

precondition_failed() { echo "PRECONDITION_FAILED $*" >&2; exit 4; }

cleanup() {
  if [ -n "$WORK_DIR" ] && [ "$KEEP_WORKDIR" -eq 0 ]; then rm -rf "$WORK_DIR" "$CARGO_HOME_DIR"; fi
}
trap cleanup EXIT

# --- credential hygiene: no child ever inherits a credential-looking variable (names only are recorded) -----------------
shopt -s nocasematch
while read -r name; do
  if [[ "$name" =~ (api[_-]?key|access[_-]?key|secret|passw(or)?d|credential|private[_-]?key|authorization|(^|_)token($|_)) ]]; then
    unset "$name"; SCRUBBED+=("$name")
  fi
done < <(compgen -e)
shopt -u nocasematch

# --- preconditions -------------------------------------------------------------------------------------------------------------
MISSING=()
for tool in git sha256sum tar awk sed find mktemp tee "$PYTHON" cargo rustc ldd systemd-run; do
  command -v "$tool" >/dev/null 2>&1 || MISSING+=("$tool")
done
if [ ${#MISSING[@]} -gt 0 ]; then
  for tool in "${MISSING[@]}"; do echo "MISSING_TOOL $tool" >&2; done
  echo "PRECONDITION_FAILED required tools missing: ${MISSING[*]}" >&2
  exit 4
fi
PYTHON="$("$PYTHON" -B -c 'import sys; print(sys.executable)')" || precondition_failed "cannot resolve Python interpreter"
export PYO3_PYTHON="$PYTHON"
[ -n "$ROOT" ] || ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
[ -d "$ROOT/tools" ] || precondition_failed "no tools/ directory under --root $ROOT"
[ -n "$MANIFEST" ] || MANIFEST="$ROOT/FILES.sha256"
[ -f "$MANIFEST" ] || precondition_failed "integrity manifest not found: $MANIFEST"
[ -n "$REPO" ] || REPO="$ROOT"
if git -C "$REPO" rev-parse HEAD 2>/dev/null | grep -Eq '^[0-9a-f]{40}$'; then
  GIT_COMMIT="$(git -C "$REPO" rev-parse HEAD | tr -d '\r')"
  GIT_BRANCH="$(git -C "$REPO" rev-parse --abbrev-ref HEAD 2>/dev/null | tr -d '\r')"
  GIT_DIRTY=false; [ -n "$(git -C "$REPO" status --porcelain 2>/dev/null)" ] && GIT_DIRTY=true
  BINDING_SOURCE="git"
  if [ "$GIT_DIRTY" = true ] && [ "$ALLOW_DIRTY" -eq 0 ]; then
    precondition_failed "DIRTY_WORKTREE git tree $REPO has uncommitted changes (commit first or pass --allow-dirty)"
  fi
elif [ -f "$ROOT/release_manifest.json" ]; then
  RELEASE_GIT="$("$PYTHON" -B - "$ROOT/release_manifest.json" 2>/dev/null <<'PY'
import json, re, sys
try:
    with open(sys.argv[1], encoding="utf-8") as handle:
        data = json.load(handle)
except Exception:
    sys.exit(1)
if not isinstance(data, dict):
    sys.exit(1)
git = data.get("git")
if not isinstance(git, dict):
    sys.exit(1)
commit = git.get("git_commit")
if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit):
    sys.exit(1)
branch = git.get("git_branch")
if not isinstance(branch, str):
    branch = ""
branch = branch.replace("\r", "").replace("\n", "")
print(commit)
print(branch)
PY
)" || precondition_failed "NO_VERSION_BINDING release_manifest.json carries no 40-hex git.git_commit"
  { IFS= read -r GIT_COMMIT; IFS= read -r GIT_BRANCH || true; } <<< "$RELEASE_GIT"
  GIT_COMMIT="${GIT_COMMIT%$'\r'}"
  GIT_BRANCH="${GIT_BRANCH%$'\r'}"
  GIT_DIRTY=false
  BINDING_SOURCE="release_manifest"
  printf '%s' "$GIT_COMMIT" | grep -Eq '^[0-9a-f]{40}$' || precondition_failed "NO_VERSION_BINDING release_manifest.json carries no 40-hex git.git_commit"
else
  precondition_failed "NO_VERSION_BINDING $ROOT is not a git checkout and has no release_manifest.json"
fi
if [ -d "$EVIDENCE" ] && [ -n "$(ls -A "$EVIDENCE" 2>/dev/null)" ]; then
  precondition_failed "EVIDENCE_DIR_NOT_EMPTY $EVIDENCE already holds files; the evidence of one run must never mix with another (choose a new directory)"
fi
mkdir -p "$EVIDENCE/logs" "$EVIDENCE/N0" "$EVIDENCE/N1" "$EVIDENCE/N2" "$EVIDENCE/N3" "$EVIDENCE/N4" "$EVIDENCE/N5" "$EVIDENCE/N6" "$EVIDENCE/N7" || precondition_failed "cannot create evidence dir $EVIDENCE"
EVIDENCE="$(cd "$EVIDENCE" && pwd)"
STEPS_FILE="$EVIDENCE/steps.jsonl"
: > "$STEPS_FILE"
printf '%s\n' "${SCRUBBED[@]+"${SCRUBBED[@]}"}" > "$EVIDENCE/_scrubbed.txt"
: > "$EVIDENCE/_attached.tsv"
for item in ${ATTACH[@]+"${ATTACH[@]}"}; do printf '%s\t%s\n' "${item%%=*}" "${item#*=}" >> "$EVIDENCE/_attached.tsv"; done
# Tools run inside a plain copy without .git: hand them the binding resolved above.
export AIOS_GIT_COMMIT="$GIT_COMMIT" AIOS_GIT_BRANCH="$GIT_BRANCH" AIOS_GIT_DIRTY="$GIT_DIRTY" AIOS_GIT_BINDING_SOURCE="$BINDING_SOURCE"
export PYTHONDONTWRITEBYTECODE=1

jget() {
  "$PYTHON" -B - "$1" "$2" 2>/dev/null <<'PY'
import json, sys
try:
    data = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    sys.exit(1)
for part in sys.argv[2].split("."):
    if isinstance(data, dict) and part in data:
        data = data[part]
    else:
        sys.exit(1)
print("true" if data is True else "false" if data is False else "null" if data is None else data)
PY
}

begin_step() {
  SEQ=$((SEQ + 1)); STEP_ID="$1"; STEP_START="$(date +%s)"
  STEP_LOG="$EVIDENCE/logs/$(printf '%02d' "$SEQ")_${STEP_ID}.log"
  : > "$STEP_LOG"
  STEP_RECORDED=0
  echo "=== [$SEQ] $STEP_ID"
}
end_step() {
  local status="$1" code="$2" now; now="$(date +%s)"
  printf '{"seq": %d, "id": "%s", "title": "%s", "status": "%s", "exit_code": %d, "seconds": %d, "log": "%s"}\n' \
    "$SEQ" "$STEP_ID" "$STEP_TITLE" "$status" "$code" "$((now - STEP_START))" "$STEP_LOG" >> "$STEPS_FILE"
  STEP_RECORDED=1
}
pass_step() {
  if [ "$STEP_RECORDED" -eq 0 ]; then end_step pass 0; fi
}
# run STEP_ID TITLE -- command...  (stdout+stderr -> step log); returns the command's exit code
# Exit 0 stays pending until the step's acceptance checks call pass_step (or fail_step records fail/1).
run() {
  local id="$1" title="$2"; shift 2; [ "$1" = -- ] && shift
  begin_step "$id"; STEP_TITLE="$title"
  "$@" >> "$STEP_LOG" 2>&1
  local code=$?
  if [ "$code" -ne 0 ]; then end_step fail "$code"; fi
  return "$code"
}
fail_step() {
  if [ "$STEP_RECORDED" -eq 0 ]; then end_step fail 1; fi
  FAILED_STEP="$STEP_ID"; FAILED_REASON="$1"; echo "STEP_FAILED $STEP_ID: $1" >&2; finish 1;
}

# every cargo call runs inside the verified copy with the empty CARGO_HOME, so no registry can be reached
cargo_run() { (cd "$WORK_DIR/rust" && CARGO_HOME="$CARGO_HOME_DIR" CARGO_TARGET_DIR="$WORK_DIR/rust/target" "$@"); }

write_summary() {
  "$PYTHON" -B - "$EVIDENCE" "$STEPS_FILE" \
    "git_commit=$GIT_COMMIT" "git_branch=$GIT_BRANCH" "git_dirty=$GIT_DIRTY" "binding_source=$BINDING_SOURCE" \
    "manifest=$MANIFEST" "expect_tests=$EXPECT_TESTS" "rustc=$(rustc --version 2>/dev/null)" "cargo=$(cargo --version 2>/dev/null)" \
    "n3_mode=$N3_MODE" "workdir=$WORK_DIR" "kept=$KEEP_WORKDIR" "failed_step=$FAILED_STEP" "failed_reason=$FAILED_REASON" "overall=$1" <<'PY'
import hashlib, json, sys
from pathlib import Path
evidence, steps_file, *pairs = sys.argv[1:]
fields = dict(pair.split("=", 1) for pair in pairs)
def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest() if Path(path).is_file() else None
def load(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
steps = [json.loads(line) for line in Path(steps_file).read_text(encoding="utf-8").splitlines() if line.strip()]
fp_path, fp = evidence + "/N0/nuc_env_fingerprint.json", load(evidence + "/N0/nuc_env_fingerprint.json")
verify = load(evidence + "/N1/verify_tree.json") or {}
build = load(evidence + "/N1/build_manifest.json") or {}
kernel_gates = load(evidence + "/N2/phase2_kernel_gates.json") or {}
attached = {}
for line in Path(evidence + "/_attached.tsv").read_text(encoding="utf-8").splitlines():
    if "\t" in line:
        stage, path = line.split("\t", 1)
        data = load(path)
        commit = (data.get("git_commit") or (data.get("git") or {}).get("git_commit")) if isinstance(data, dict) else None
        attached[stage] = {"path": path, "sha256": sha(path), "status": "attached",
                           "binding": "commit" if commit == fields["git_commit"] else "unbound"}
produced = {
    "N0": fp_path,
    "N1": evidence + "/N1/build_manifest.json",
    "N2": evidence + "/N2/n2_linux_hardening.json",
    "N3": evidence + "/N3/n3_web_stress.json",
    "N4": evidence + "/N4/native_smoke_summary.json",
    "N5": evidence + "/N5/r67_features.json",
    "N6": evidence + "/N6/wal_crash_recovery.json",
    "N7": evidence + "/N7/final_summary.json",
}
related = {
    "N1": ["N1/verify_tree.json"],
    "N2": ["N2/delegated_unittest.log", "N2/validate_linux.json",
           "N2/phase2_kernel_gates.json", "N2/phase3_metrics.json", "N2/zip_namespace_probe.json"],
    "N6": ["N6/sdk-contract/matrix.json"],
    "N7": ["steps.jsonl"],
}
stages = {}
for stage, path in produced.items():
    if stage in attached:
        stages[stage] = attached[stage]
    else:
        exists = stage == "N7" or Path(path).is_file()
        stages[stage] = {"path": path, "sha256": sha(path) if stage != "N7" and exists else None,
                         "status": "produced" if exists else "not_produced", "binding": fields["binding_source"],
                         "related": [item for item in related.get(stage, []) if (Path(evidence) / item).is_file()]}
    if stage == "N6":
        stages[stage]["related_sha256"] = {
            item: sha(Path(evidence) / item) for item in related[stage]
            if (Path(evidence) / item).is_file()
        }
summary = {
    "n3_measurement": fields["n3_mode"],
    "schema": "aios.final_check_rust.v1", "overall": fields["overall"], "failed_step": fields["failed_step"] or None,
    "failed_reason": fields["failed_reason"] or None,
    "capability_profile": kernel_gates.get("capability_profile"),
    "degraded_capabilities": kernel_gates.get("degraded_capabilities", []),
    "landlock_abi": kernel_gates.get("gates", {}).get("landlock_abi"),
    "zip_namespace_probe": load(evidence + "/N2/zip_namespace_probe.json"),
    "git": {"git_commit": fields["git_commit"], "git_branch": fields["git_branch"],
            "git_dirty": fields["git_dirty"] == "true", "binding_source": fields["binding_source"]},
    "hardware_fingerprint": {"path": fp_path, "sha256": sha(fp_path),
                             **{key: (fp or {}).get(key) for key in ("hostname", "user", "uid")},
                             "os_release": (fp or {}).get("os_release"),
                             "kernel_release": ((fp or {}).get("kernel") or {}).get("release"),
                             "cpu_model_name": ((fp or {}).get("cpu") or {}).get("model_name"),
                             "logical_cpus": ((fp or {}).get("cpu") or {}).get("logical_cpus"),
                             "memory_total_bytes": ((fp or {}).get("memory") or {}).get("total_bytes")},
    "manifest": {"path": fields["manifest"], "sha256": verify.get("manifest_sha256") or sha(fields["manifest"]),
                 "verified_files": verify.get("verified_files")},
    "toolchain": {"rustc": fields["rustc"], "cargo": fields["cargo"]},
    "binaries": build.get("artifacts") or [],
    "steps": steps, "evidence": stages,
    "expectations": {"tests": int(fields["expect_tests"]), "skipped_allowed": 0},
    "credentials": {"env_vars_scrubbed": Path(evidence + "/_scrubbed.txt").read_text(encoding="utf-8").split(),
                    "findings": 0},
    "workdir": {"path": fields["workdir"], "kept": fields["kept"] == "1"},
}
out = Path(evidence) / "N7" / "final_summary.json"
out.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print(out)
PY
}

finish() {
  local code="$1" overall="PASSED"
  [ "$code" -eq 0 ] || overall="FAILED"
  if ! write_summary "$overall" > "$EVIDENCE/_summary_path.txt" 2> "$EVIDENCE/_summary_error.txt"; then
    echo "SUMMARY_FAILED cannot write the version-bound summary:" >&2; cat "$EVIDENCE/_summary_error.txt" >&2
    [ "$code" -eq 0 ] && code=1
  fi
  if [ "$code" -eq 0 ]; then
    echo "$PASSED_MARKER"
  else
    [ -n "$FAILED_STEP" ] || FAILED_STEP="${STEP_ID:-preflight}"
    echo "$FAILED_MARKER step=$FAILED_STEP reason=$FAILED_REASON"
  fi
  exit "$code"
}

# === 00 preflight: N0 hardware / toolchain fingerprint, raw outputs re-hashed ================================================
begin_step 00_preflight; STEP_TITLE="Preflight tools and N0 hardware fingerprint"
FP_ARGS=(--out-dir "$EVIDENCE/N0" --require ldd --require rustc --require cargo)
git -C "$REPO" rev-parse HEAD >/dev/null 2>&1 && FP_ARGS+=(--repo "$REPO")
if bash "$ROOT/tools/nuc_preflight.sh" "${FP_ARGS[@]}" >> "$STEP_LOG" 2>&1 \
   && bash "$ROOT/tools/nuc_preflight.sh" --verify "$EVIDENCE/N0/nuc_env_fingerprint.json" >> "$STEP_LOG" 2>&1; then
  end_step pass 0
else
  end_step fail 1
  fail_step "nuc_preflight reported missing/unusable tools or its raw outputs do not verify: $(grep -E 'MISSING_REQUIRED_TOOL|TAMPERED|MISSING_RAW|ERROR' "$STEP_LOG" | tr '\n' ';')"
fi

# === 01 integrity of the delivery tree =====================================================================================
if ! run 01_verify_manifest "Verify FILES.sha256 against the delivery tree" -- \
     "$PYTHON" -B "$ROOT/tools/verify_tree.py" --root "$ROOT" --manifest "$MANIFEST" ${MANIFEST_SHA:+--manifest-sha256 "$MANIFEST_SHA"}; then
  tail -n 5 "$STEP_LOG" > "$EVIDENCE/N1/verify_tree.json"
  fail_step "FILES.sha256 verification failed (tampered, missing or untracked files); see $STEP_LOG"
fi
cp "$STEP_LOG" "$EVIDENCE/N1/verify_tree.json"
pass_step

# === 02 verified copy for every build and test; empty CARGO_HOME proves the vendor config ==================================
begin_step 02_copy_workdir; STEP_TITLE="Copy the verified tree and prepare an empty CARGO_HOME"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aios-rust-accept.XXXXXX")" && CARGO_HOME_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aios-rust-cargo-home.XXXXXX")" \
  && (cd "$ROOT" && tar cf - --exclude='./rust/target' .) | (cd "$WORK_DIR" && tar xf -) >> "$STEP_LOG" 2>&1
COPY_OK=$?
if [ "$COPY_OK" -ne 0 ]; then end_step fail "$COPY_OK"; fail_step "cannot copy the delivery tree into the work dir"; fi
if ! grep -q 'vendored-sources' "$WORK_DIR/rust/.cargo/config.toml" 2>> "$STEP_LOG" || [ ! -d "$WORK_DIR/rust/vendor" ]; then
  end_step fail 1
  fail_step "NOT_VENDOR_LOCKED rust/.cargo/config.toml must reference vendored-sources and rust/vendor must exist"
fi
end_step pass 0
SYSROOT="$(rustc --print sysroot 2>/dev/null || true)"
[ -n "$SYSROOT" ] && [ -x "$SYSROOT/bin/cargo" ] && export PATH="$SYSROOT/bin:$PATH"

if [ "$STATIC_GATES" -eq 1 ]; then
  run 02a_cargo_fmt "cargo fmt --all -- --check" -- cargo_run cargo fmt --all -- --check \
    || fail_step "cargo fmt --check failed"
  pass_step
  run 02b_cargo_clippy "cargo clippy --workspace --all-targets --all-features --offline --locked -- -D warnings" -- \
    cargo_run cargo clippy --workspace --all-targets --all-features --offline --locked -- -D warnings \
    || fail_step "cargo clippy failed"
  pass_step
fi

# === 03/04 offline locked build and tests ===================================================================================
# Build the Python cdylib as an extension so its POSIX symbols are resolved
# by the importing interpreter instead of requiring a system libpython.
run 03_offline_build "cargo build --workspace --release --offline --locked (empty CARGO_HOME)" -- \
  cargo_run env PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked \
  || fail_step "offline locked release build failed"
pass_step
if ! run 04_offline_test "cargo test --workspace --offline --locked (empty CARGO_HOME)" -- \
     cargo_run cargo test --workspace --offline --locked; then
  fail_step "offline locked cargo test failed"
fi
for pattern in ${REQUIRE_CARGO[@]+"${REQUIRE_CARGO[@]}"}; do
  grep -E "$pattern" "$STEP_LOG" 2>/dev/null | grep -Eq ' \.\.\. ok' \
    || fail_step "required cargo test matching '$pattern' was not reported ok"
done
pass_step

# === 05 ABI and binaries ====================================================================================================
begin_step 05_abi_binaries; STEP_TITLE="ldd ABI allowlist and binary hashes"
METADATA="$EVIDENCE/N1/cargo_metadata.json"
cargo_run cargo metadata --no-deps --format-version 1 --offline --locked > "$METADATA" 2>> "$STEP_LOG"
if [ $? -ne 0 ]; then end_step fail 1; fail_step "cargo metadata --offline --locked failed"; fi
if ! "$PYTHON" -B - "$WORK_DIR" "$METADATA" "$EVIDENCE/N1/build_manifest.json" <<'PYABI' >> "$STEP_LOG" 2>&1
import json, os, sys
from pathlib import Path
root, metadata, output = map(Path, sys.argv[1:])
sys.path.insert(0, str(root))
from tools.package_offline_release import describe_build_artifacts
artifacts, missing = describe_build_artifacts(json.loads(metadata.read_text()), root / "rust/target")
report = {"schema": "aios.build_manifest.v1", "git_commit": os.environ.get("AIOS_GIT_COMMIT"),
          "artifacts": artifacts, "missing_artifacts": missing}
output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
for entry in artifacts:
    print(entry["path"], entry["sha256"], "ABI_OK" if entry["abi_ok"] else entry["unexpected"])
print("Missing:", missing)
sys.exit(0 if artifacts and not missing and all(a["abi_ok"] for a in artifacts) else 1)
PYABI
then
  fail_step "ABI check failed; see $STEP_LOG and N1/build_manifest.json"
fi
GATE_VENV="$WORK_DIR/rust/target/release/aios-gate-venv"
env -u PYTHONPATH "$PYTHON" -B -m venv --without-pip "$GATE_VENV" >> "$STEP_LOG" 2>&1 \
  || fail_step "cannot create the private offline Python environment"
GATE_PYTHON="$GATE_VENV/bin/python"
GATE_SITE="$(env -u PYTHONPATH "$GATE_PYTHON" -B -c 'import sysconfig; print(sysconfig.get_path("platlib"))')" \
  || fail_step "cannot locate the private Python site-packages"
# Evaluator and SDK subprocesses scrub PYTHONPATH. Install the just-built
# extension privately so they load the same binary as the outer suite.
cp "$WORK_DIR/rust/target/release/lib_aios_native.so" "$GATE_SITE/_aios_native.so" \
  || fail_step "cannot install the built extension in the private environment"
if ! env -u PYTHONPATH "$GATE_PYTHON" -B -c 'import _aios_native; assert _aios_native.NATIVE_API_VERSION == 1; print(_aios_native.__file__)' >> "$STEP_LOG" 2>&1; then
  fail_step "the private interpreter cannot import the built extension"
fi
end_step pass 0

# === 06 delegated cgroup v2: regression (zero skipped) + Linux hardening ===================================================
cat > "$WORK_DIR/_run_delegated_rust.sh" <<'SCRIPT'
#!/usr/bin/env bash
set -uo pipefail
PY="$1"; PROJ="$2"; ART="$3"; shift 3
# Normally derived from the unit's own cgroup; a launcher that already knows the delegated root may pass it.
if [ -n "${AIOS_DELEGATED_CGROUP_ROOT:-}" ]; then CG_ROOT="$AIOS_DELEGATED_CGROUP_ROOT"
else CG_REL="$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"; CG_ROOT="/sys/fs/cgroup${CG_REL}"; fi
mkdir -p "${CG_ROOT}/aios_self" "${CG_ROOT}/workers" || { echo "DELEGATION_FAILED cannot create groups under $CG_ROOT"; exit 90; }
echo $$ > "${CG_ROOT}/aios_self/cgroup.procs" || { echo "DELEGATION_FAILED cannot join aios_self"; exit 91; }
echo "+cpu +memory +pids" > "${CG_ROOT}/cgroup.subtree_control" || true
echo "+cpu +memory +pids" > "${CG_ROOT}/workers/cgroup.subtree_control" || { echo "DELEGATION_FAILED cpu/memory/pids not delegated"; exit 92; }
unset PYTHONPATH
export AIOS_WORKER_BIN="$PROJ/rust/target/release/aios-worker"
export AIOS_MODEL_SERVICE_BIN="$PROJ/rust/target/release/aios-model-service"
export AIOS_BACKEND=rust
export AIOS_TEST_CGROUP_ROOT="${CG_ROOT}/workers"
cd "$PROJ" || exit 93
STATUS=0
"$PY" -B -m unittest discover -s tests -v 2>&1 | tee "$ART/delegated_unittest.log"
[ "${PIPESTATUS[0]}" -eq 0 ] || STATUS=1
"$PY" -B tools/test_linux_hardening.py --cgroup-root "${CG_ROOT}/workers" --out "$ART/n2_linux_hardening.json" "$@"
[ $? -eq 0 ] || STATUS=1
LEFT="$(find "${CG_ROOT}/workers" -mindepth 1 -maxdepth 1 -type d)"
[ -z "$LEFT" ] || { echo "ORPHAN_CGROUPS $LEFT"; STATUS=1; }
exit $STATUS
SCRIPT
UNIT_LOG="$EVIDENCE/N2/delegated_unit.log"
if ! run 06_delegated_regression "Delegated cgroup v2: regression suite + test_linux_hardening.py" -- \
     systemd-run --user --wait --pipe --collect -p Delegate=yes -p CPUQuota=200% -p MemoryMax=2G -p MemorySwapMax=0 -p TasksMax=320 \
     --setenv="AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=$ALLOW_LANDLOCK_ENOSYS" \
     /bin/bash "$WORK_DIR/_run_delegated_rust.sh" "$GATE_PYTHON" "$WORK_DIR" "$EVIDENCE/N2" ${HARDENING_ROUNDS:+--chaos-rounds "$HARDENING_ROUNDS"}; then
  fail_step "delegated unit failed: $(grep -E 'DELEGATION_FAILED|ORPHAN_CGROUPS|FAILED|Error|error:' "$STEP_LOG" | head -n 3 | tr '\n' ';')"
fi
UNIT_LOG="$STEP_LOG"
if ! VERDICT="$("$PYTHON" -B - "$WORK_DIR" "$EVIDENCE/N2/delegated_unittest.log" "$EXPECT_TESTS" <<'PY'
import json, sys
sys.path.insert(0, sys.argv[1])
from tools import acceptance_common as c
summary = c.parse_unittest_summary(open(sys.argv[2], encoding="utf-8", errors="replace").read())
ok, reasons = c.unittest_verdict(summary, min_tests=int(sys.argv[3]), allow_skipped=False)
print(json.dumps({"summary": summary, "reasons": reasons}))
sys.exit(0 if ok else 1)
PY
)"; then
  fail_step "regression suite not accepted (ran/failed/skipped): $VERDICT"
fi
HARD="$EVIDENCE/N2/n2_linux_hardening.json"
[ -f "$HARD" ] || fail_step "test_linux_hardening.py wrote no report"
[ "$(jget "$HARD" status)" = passed ] || fail_step "test_linux_hardening.py status=$(jget "$HARD" status) reason=$(jget "$HARD" precondition.detail)"
if ! "$PYTHON" -B - "$HARD" "$HARDENING_ROUNDS" <<'PYHARD' >> "$STEP_LOG" 2>&1
import json, sys
from pathlib import Path, PurePosixPath
report = json.loads(Path(sys.argv[1]).read_text())
required = {"fork_bomb", "concurrency_32", "chaos", "quarantine"}
root = PurePosixPath(report["cgroup_root"])
if required != set(report["sections"]) or PurePosixPath("/sys/fs/cgroup") not in root.parents:
    sys.exit("incomplete or non-delegated hardening report")
if report["sections"]["fork_bomb"]["slice"]["mode"] != "cgroup_v2_enforced":
    sys.exit("PID quota was not kernel-enforced")
if report["failures"] or not report["assertions"] or any(item["ok"] is not True for item in report["assertions"]):
    sys.exit("hardening assertions failed or are missing")
if report["sections"]["chaos"]["rounds"] != int(sys.argv[2]):
    sys.exit("hardening chaos evidence reports fewer rounds than requested")
PYHARD
then
  fail_step "hardening report is missing sections or has failed cgroup assertions"
fi
pass_step

# === 07 second fresh delegated unit: validate_linux.py =======================================================================
cat > "$WORK_DIR/_run_validate_rust.sh" <<'SCRIPT'
#!/usr/bin/env bash
set -uo pipefail
PY="$1"; PROJ="$2"
unset PYTHONPATH
export AIOS_WORKER_BIN="$PROJ/rust/target/release/aios-worker"
export AIOS_MODEL_SERVICE_BIN="$PROJ/rust/target/release/aios-model-service"
export AIOS_BACKEND=rust
cd "$PROJ" || exit 93
exec "$PY" -B tools/validate_linux.py
SCRIPT
if ! run 07_delegated_validate "Fresh delegated unit: tools/validate_linux.py" -- \
     systemd-run --user --wait --pipe --collect -p Delegate=yes \
     --setenv="AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=$ALLOW_LANDLOCK_ENOSYS" \
     /bin/bash "$WORK_DIR/_run_validate_rust.sh" "$GATE_PYTHON" "$WORK_DIR"; then
  fail_step "validate_linux.py failed in its delegated unit"
fi
LATEST="$WORK_DIR/reports/linux-validation-latest.json"
[ -f "$LATEST" ] || fail_step "validate_linux.py wrote no reports/linux-validation-latest.json"
cp "$LATEST" "$EVIDENCE/N2/validate_linux.json"
RATIO="$(jget "$EVIDENCE/N2/validate_linux.json" cpu_core_ratio)"; THR="$(jget "$EVIDENCE/N2/validate_linux.json" cpu_stat.nr_throttled)"
awk -v r="$RATIO" 'BEGIN { exit !(r > 0.15 && r < 0.30) }' || fail_step "validate_linux.py cpu_core_ratio=$RATIO is outside (0.15, 0.30)"
[ -n "$THR" ] && [ "$THR" -gt 0 ] 2>/dev/null || fail_step "validate_linux.py reports nr_throttled=$THR"
[ "$(jget "$EVIDENCE/N2/validate_linux.json" enforcement)" = cgroup_v2 ] || fail_step "validate_linux.py did not enforce cgroup_v2"
[ "$(jget "$EVIDENCE/N2/validate_linux.json" zero_orphan_cgroups)" = true ] || fail_step "validate_linux.py reports orphan cgroups"
[ "$(jget "$EVIDENCE/N2/validate_linux.json" proj3_e2e)" = passed ] || fail_step "validate_linux.py proj3_e2e did not pass"
pass_step

# === 08 third fresh delegated unit: standalone chat and engineering smoke =====================================================================
cat > "$WORK_DIR/_run_native_smoke.sh" <<'SCRIPT'
#!/usr/bin/env bash
set -uo pipefail
PY="$1"; PROJ="$2"; OUT="$3"
LANDLOCK_ARGS=()
if [ "$4" -eq 1 ]; then LANDLOCK_ARGS+=(--allow-landlock-enosys); fi
# Normally derived from the unit's own cgroup; a launcher that already knows the delegated root may pass it.
if [ -n "${AIOS_DELEGATED_CGROUP_ROOT:-}" ]; then CG_ROOT="$AIOS_DELEGATED_CGROUP_ROOT"
else CG_REL="$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"; CG_ROOT="/sys/fs/cgroup${CG_REL}"; fi
mkdir -p "${CG_ROOT}/aios_self" "${CG_ROOT}/workers" || { echo "DELEGATION_FAILED cannot create groups under $CG_ROOT"; exit 90; }
echo $$ > "${CG_ROOT}/aios_self/cgroup.procs" || { echo "DELEGATION_FAILED cannot join aios_self"; exit 91; }
echo "+cpu +memory +pids" > "${CG_ROOT}/cgroup.subtree_control" || true
echo "+cpu +memory +pids" > "${CG_ROOT}/workers/cgroup.subtree_control" || { echo "DELEGATION_FAILED cpu/memory/pids not delegated"; exit 92; }
unset PYTHONPATH
export AIOS_WORKER_BIN="$PROJ/rust/target/release/aios-worker"
export AIOS_MODEL_SERVICE_BIN="$PROJ/rust/target/release/aios-model-service"
cd "$PROJ" || exit 93
AIOS_D="$PROJ/rust/target/release/aiosd"
"$PY" -B tools/validate_native_chat.py "$AIOS_D" > "${OUT%/*}/delegate-native-chat.json" || exit 94
"$PY" -B tools/validate_native_engineering.py --binary "$AIOS_D" --python "$PY" \
    --cgroup-root "${CG_ROOT}/workers" > "${OUT%/*}/delegate-native-engineering.json" || exit 95
EVIDENCE="$(dirname "$(dirname "$OUT")")"
WORKER="$PROJ/rust/target/release/aios-worker"
MODEL="$PROJ/rust/target/release/aios-model-service"
ROOT_V2="${CG_ROOT}/workers"
"$PY" -B tools/measure_phase3_metrics.py --strict --backend rust --worker-bin "$WORKER" \
    --cgroup-root "$ROOT_V2" --out "$EVIDENCE/N2/phase3_metrics.json" || exit 97
"$PY" -B tools/verify_phase2_kernel_gates.py --cgroup-root "$ROOT_V2" \
    --out "$EVIDENCE/N2/phase2_kernel_gates.json" "${LANDLOCK_ARGS[@]}" || exit 98
"$PY" -B - "$EVIDENCE/N2" "$ROOT_V2" "$PROJ" <<'PYZIP' || exit 104
import json, os, subprocess, sys
from pathlib import Path

evidence, cgroup, source = map(Path, sys.argv[1:])
phase2 = json.loads((evidence / "phase2_kernel_gates.json").read_text())
if "landlock_abi" not in phase2["degraded_capabilities"]:
    raise SystemExit(0)
targets = [
    path for path in (source / "rust/target/debug/deps").glob("executor_native-*")
    if path.is_file() and os.access(path, os.X_OK)
]
if len(targets) != 1:
    raise SystemExit("expected exactly one offline-built ZIP sandbox probe test binary")
scope = cgroup / "zip_namespace_probe"
scope.mkdir()
try:
    (scope / "cgroup.subtree_control").write_text("+cpu +memory +pids\n")
    result = subprocess.run(
        [str(targets[0]), "audited_zip_sandbox_denies_host_files_and_tcp", "--exact", "--nocapture"],
        env={**os.environ, "AIOS_TEST_ZIP_SANDBOX_CGROUP_ROOT": str(scope),
             "AIOS_TEST_PYTHON": sys.executable},
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=60,
    )
    (evidence / "zip_namespace_probe.log").write_text(result.stdout)
    result.check_returncode()
    prefix = "AIOS_ZIP_SANDBOX_PROBE "
    rows = [json.loads(line.removeprefix(prefix)) for line in result.stdout.splitlines()
            if line.startswith(prefix)]
    if len(rows) != 1 or any(rows[0].get(name) is not True for name in (
        "zip_unpacked_test_passed", "isolated_filesystem_and_tcp_probes_passed", "worker_reclaimed"
    )):
        raise SystemExit("ZIP namespace probe did not produce enforcement evidence")
    (evidence / "zip_namespace_probe.json").write_text(json.dumps(rows[0], indent=2) + "\n")
finally:
    scope.rmdir()
PYZIP
"$PY" -B tools/verify_r67_all4_features.py --aiosd "$AIOS_D" --worker "$WORKER" \
    --source-root "$PROJ" --python "$PY" --cgroup-root "$ROOT_V2" \
    --output "$EVIDENCE/N5/r67_features.json" || exit 99
"$PY" -B tools/verify_wal_crash_recovery.py --source-root "$PROJ" --aiosd "$AIOS_D" \
    --worker "$WORKER" --model-service "$MODEL" --python "$PY" --cgroup-root "$ROOT_V2" \
    --out "$EVIDENCE/N6/wal_crash_recovery.json" || exit 100
"$PY" -B tools/phase8_sdk/verify_sdk_contract.py --require-final \
    --aiosd "$AIOS_D" --cgroup-root "$ROOT_V2" --out "$EVIDENCE/N6/sdk-contract" || exit 102
N3_EXIT=0
case "$5" in
  original) CLIENT=tools/n3_web_stress.py ;;
  sharded-epoll-v2)
    "$PY" -B tools/test_n3_sharded.py || exit 103
    CLIENT=tools/n3_sharded.py ;;
  *) exit 103 ;;
esac
echo "N3_MEASUREMENT=$5"
"$PY" -B "$CLIENT" --target aiosd --aiosd "$AIOS_D" \
    --cgroup-root "$ROOT_V2" --out "$EVIDENCE/N3" || N3_EXIT=$?
LEFT="$(find "${CG_ROOT}/workers" -mindepth 1 -maxdepth 1 -type d)"
[ -z "$LEFT" ] || { printf 'ORPHAN_CGROUPS %s\n' "$LEFT"; exit 96; }
[ "$N3_EXIT" -eq 0 ] || exit 101

"$PY" -B - "$EVIDENCE" "$5" <<'PYGATES' || exit 103
import json, sys
from pathlib import Path
evidence = Path(sys.argv[1])
for name, key, expected in (
    ("N2/phase3_metrics.json", "status", "passed"),
    ("N2/phase2_kernel_gates.json", "accepted", True),
    ("N5/r67_features.json", "ok", True),
    ("N6/wal_crash_recovery.json", "passed", True),
    ("N3/n3_web_stress.json", "passed", True),
):
    report = json.loads((evidence / name).read_text())
    if name.startswith("N3/") and report.get("measurement", "original") != sys.argv[2]:
        sys.exit("N3 measurement mismatch")
    if report.get(key) != expected:
        sys.exit(f"unverified release gate {name}: {report.get(key)!r}")
PYGATES
"$PY" -B - "$OUT" <<'PYSMOKE'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
chat = json.loads(out.with_name("delegate-native-chat.json").read_text())
engineering = json.loads(out.with_name("delegate-native-engineering.json").read_text())
receipts = engineering.get("worker_receipts", [])
if chat["status"] != "pass" or engineering["status"] != "passed" or not receipts:
    sys.exit("native smoke evidence is incomplete")
if any(r["enforcement"] != "cgroup_v2" for r in receipts):
    sys.exit("engineering worker receipts did not use cgroup v2")
report = {"status": "passed", "chat": chat, "engineering": engineering, "zero_orphan_cgroups": True}
out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
PYSMOKE
SCRIPT
if ! run 08_standalone_smoke "Fresh delegated unit: standalone chat and engineering recovery" -- \
     systemd-run --user --wait --pipe --collect -p Delegate=yes \
     --setenv="AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=$ALLOW_LANDLOCK_ENOSYS" \
     /bin/bash "$WORK_DIR/_run_native_smoke.sh" "$GATE_PYTHON" "$WORK_DIR" "$EVIDENCE/N4/native_smoke_summary.json" "$ALLOW_LANDLOCK_ENOSYS" "$N3_MODE"; then
  if [ -f "$EVIDENCE/N3/n3_web_stress.json" ] && [ "$(jget "$EVIDENCE/N3/n3_web_stress.json" passed)" = false ]; then
    fail_step "N3 web stress failed; see N3/n3_web_stress.json"
  fi
  fail_step "standalone chat or engineering recovery failed"
fi
[ "$(jget "$EVIDENCE/N4/native_smoke_summary.json" status)" = passed ] || fail_step "standalone smoke report missing or unsuccessful"
pass_step

# === 09 version-bound summary =================================================================================================
begin_step 09_summary; STEP_TITLE="Version-bound acceptance summary"
if write_summary PASSED > "$EVIDENCE/_summary_path.txt" 2> "$EVIDENCE/_summary_error.txt"; then
  end_step pass 0
else
  end_step fail 1
  FAILED_STEP=09_summary; FAILED_REASON="cannot write the summary: $(head -c 300 "$EVIDENCE/_summary_error.txt")"
  echo "$FAILED_MARKER step=$FAILED_STEP reason=$FAILED_REASON"
  exit 1
fi
echo "N3_MEASUREMENT=$N3_MODE"
echo "$PASSED_MARKER"
exit 0
