#!/usr/bin/env bash
# NUC Stage N0 fingerprint: bind every later report to an exact commit, the real hardware and the toolchain.
# Writes <out-dir>/nuc_env_fingerprint.json plus the raw probe outputs under <out-dir>/nuc_preflight_raw/.
# Missing tools are named, never guessed. No environment variable is ever recorded.
#
# Exit 0 = status ok; 4 = fingerprint written but required tools missing; 1 = fatal (no exact commit, cannot
# write); 2 = usage. The last stdout line is "FINGERPRINT <absolute path>" whenever a JSON was written.
set -u -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROBE_TIMEOUT=15
RAW_REL="nuc_preflight_raw"
OUT_DIR=""
REPO=""
VERIFY=""
USE_DEFAULT=1
REQUIRE=()
DEFAULT_REQUIRED=(git python3 cargo rustc sha256sum systemd-run)
TOOL_NAMES=(git python3 cargo rustc maturin sha256sum systemd-run lscpu nproc free ldd gcc bwrap perf strace node)

usage() {
  cat <<'USAGE'
Usage: nuc_preflight.sh --out-dir DIR [--repo DIR] [--require NAME]... [--no-default-requirements]
       nuc_preflight.sh --verify FINGERPRINT_JSON

  --out-dir DIR               evidence directory for nuc_env_fingerprint.json (required unless --verify)
  --repo DIR                  git checkout to bind (default: the git root containing this script)
  --require NAME              add a tool to the required set (repeatable)
  --no-default-requirements   only explicitly required tools are required
  --verify FILE               re-hash the raw outputs of an existing fingerprint (0 ok, 1 tampered)
Default required tools: git python3 cargo rustc sha256sum systemd-run
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --out-dir) [ $# -ge 2 ] || { usage >&2; exit 2; }; OUT_DIR="$2"; shift 2 ;;
    --repo) [ $# -ge 2 ] || { usage >&2; exit 2; }; REPO="$2"; shift 2 ;;
    --require) [ $# -ge 2 ] || { usage >&2; exit 2; }; REQUIRE+=("$2"); shift 2 ;;
    --no-default-requirements) USE_DEFAULT=0; shift ;;
    --verify) [ $# -ge 2 ] || { usage >&2; exit 2; }; VERIFY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "USAGE unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

json_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\t'/\\t}"
  s="${s//$'\r'/\\r}"
  s="${s//$'\n'/\\n}"
  printf '%s' "$s" | tr -d '\000-\010\013\014\016-\037\177'
}

jstr() {
  if [ $# -eq 0 ] || [ -z "$1" ]; then printf 'null'; else printf '"%s"' "$(json_escape "$1")"; fi
}

jnum() {
  if [ $# -eq 0 ] || [ -z "$1" ] || ! printf '%s' "$1" | grep -Eq '^-?[0-9]+(\.[0-9]+)?$'; then printf 'null'; else printf '%s' "$1"; fi
}

first_line() {
  [ -f "$1" ] || { printf ''; return; }
  head -n 1 "$1" | tr -d '\r' | sed -e 's/[[:space:]]*$//' | cut -c1-200
}

is_required() {
  local name="$1"
  if [ "$USE_DEFAULT" -eq 1 ]; then
    for item in "${DEFAULT_REQUIRED[@]}"; do [ "$item" = "$name" ] && return 0; done
  fi
  for item in ${REQUIRE[@]+"${REQUIRE[@]}"}; do [ "$item" = "$name" ] && return 0; done
  return 1
}

verify_fingerprint() {
  local file="$1" base rel digest count=0
  [ -f "$file" ] || { echo "INVALID not a file: $file" >&2; return 1; }
  base="$(cd "$(dirname "$file")" && pwd)"
  grep -q '"schema": "aios.nuc_env_fingerprint.v1"' "$file" || { echo "INVALID unknown schema: $file" >&2; return 1; }
  command -v sha256sum >/dev/null 2>&1 || { echo "INVALID sha256sum unavailable" >&2; return 1; }
  local entries status=0
  entries="$(sed -n 's/^    "[^"]*": {"file": "\([^"]*\)", "sha256": "\([^"]*\)".*/\1 \2/p' "$file")"
  while read -r rel digest; do
    [ -n "$rel" ] || continue
    count=$((count + 1))
    if [ ! -f "$base/$rel" ]; then echo "MISSING_RAW $rel" >&2; status=1; continue; fi
    if [ "$digest" != "$(sha256sum "$base/$rel" | cut -d' ' -f1)" ]; then echo "TAMPERED $rel" >&2; status=1; fi
  done <<< "$entries"
  if [ "$count" -eq 0 ]; then echo "INVALID no verifiable raw_outputs entries" >&2; return 1; fi
  return $status
}

if [ -n "$VERIFY" ]; then
  [ -z "$OUT_DIR" ] || { usage >&2; exit 2; }
  if verify_fingerprint "$VERIFY"; then echo "VERIFY_OK $VERIFY"; exit 0; fi
  exit 1
fi
[ -n "$OUT_DIR" ] || { usage >&2; exit 2; }
mkdir -p "$OUT_DIR/$RAW_REL" || { echo "ERROR cannot create output directory: $OUT_DIR" >&2; exit 1; }
OUT_ABS="$(cd "$OUT_DIR" && pwd)"
RAW_DIR="$OUT_ABS/$RAW_REL"
REPO_GIVEN=0; [ -n "$REPO" ] && REPO_GIVEN=1
if [ -z "$REPO" ]; then
  REPO="$(git -C "$SCRIPT_DIR/.." rev-parse --show-toplevel 2>/dev/null || printf '%s' "$SCRIPT_DIR/..")"
fi

# --- git binding: an exact 40-hex commit is mandatory -----------------------------------------------------------------------------
# A caller that already resolved the binding (FINAL_CHECK_RUST.sh on a non-git delivery copy) passes it through
# AIOS_GIT_COMMIT / AIOS_GIT_BRANCH / AIOS_GIT_DIRTY, exactly like acceptance_common.git_binding. An explicit --repo
# always wins and must be a real git checkout.
CALLER_COMMIT="${AIOS_GIT_COMMIT:-}"
if [ "$REPO_GIVEN" -eq 0 ] && printf '%s' "$CALLER_COMMIT" | grep -Eq '^[0-9a-f]{40}$'; then
  BINDING_SOURCE=caller
  GIT_COMMIT="$CALLER_COMMIT"; GIT_ROOT=""; GIT_BRANCH="${AIOS_GIT_BRANCH:-}"
  GIT_DIRTY=false; [ "$(printf '%s' "${AIOS_GIT_DIRTY:-}" | tr 'A-Z' 'a-z')" = true ] && GIT_DIRTY=true
  GIT_MODIFIED=null; GIT_UNTRACKED=null
else
BINDING_SOURCE=git
GIT_COMMIT="$(git -C "$REPO" rev-parse HEAD 2>/dev/null | tr -d '\r' || true)"
if ! printf '%s' "$GIT_COMMIT" | grep -Eq '^[0-9a-f]{40}$'; then
  reason="$(git -C "$REPO" rev-parse HEAD 2>&1 | head -n 1 | tr -d '\r')"
  echo "ERROR cannot bind to an exact commit: ${reason:-git rev-parse HEAD gave no 40-hex commit} ($REPO)" >&2
  exit 1
fi
GIT_ROOT="$(git -C "$REPO" rev-parse --show-toplevel 2>/dev/null | tr -d '\r' || true)"
GIT_BRANCH="$(git -C "$REPO" rev-parse --abbrev-ref HEAD 2>/dev/null | tr -d '\r' || true)"
GIT_STATUS="$(git -C "$REPO" status --porcelain 2>/dev/null | tr -d '\r' || true)"
GIT_MODIFIED=0; GIT_UNTRACKED=0; GIT_DIRTY=false
if [ -n "$GIT_STATUS" ]; then
  GIT_DIRTY=true
  GIT_MODIFIED="$(printf '%s\n' "$GIT_STATUS" | grep -cv '^??' || true)"
  GIT_UNTRACKED="$(printf '%s\n' "$GIT_STATUS" | grep -c '^??' || true)"
fi
fi

# --- raw probes (one bounded run per tool; absence or failure is recorded, never fatal) ------------------------------------
declare -A RC=() PATH_OF=()
probe() {
  local name="$1"; shift
  PATH_OF["$name"]="$(command -v "$name" 2>/dev/null || true)"
  if [ -z "${PATH_OF[$name]}" ]; then RC["$name"]="absent"; return 1; fi
  timeout "$PROBE_TIMEOUT" "$name" "$@" > "$RAW_DIR/$name.txt" 2>&1
  RC["$name"]=$?
  [ "${RC[$name]}" -eq 0 ]
}
probe lscpu
probe nproc
probe free -b
probe git --version
probe python3 --version
probe cargo --version
probe rustc --version
probe maturin --version
probe sha256sum --version
probe systemd-run --version
probe ldd --version
probe gcc --version
probe bwrap --version
probe perf --version
probe strace -V
probe node -v
# A --require name outside the built-in list is probed the same way so it can be reported missing or unusable.
EXTRA_NAMES=()
for item in ${REQUIRE[@]+"${REQUIRE[@]}"}; do
  known=false
  for name in "${TOOL_NAMES[@]}"; do [ "$item" = "$name" ] && known=true; done
  $known || EXTRA_NAMES+=("$item")
done
for name in ${EXTRA_NAMES[@]+"${EXTRA_NAMES[@]}"}; do probe "$name" --version; done
RUSTC_HOST=""
if [ "${RC[rustc]}" = 0 ] && timeout "$PROBE_TIMEOUT" rustc -vV > "$RAW_DIR/rustc_vV.txt" 2>&1; then
  RUSTC_HOST="$(sed -n 's/^host:[[:space:]]*//p' "$RAW_DIR/rustc_vV.txt" | tr -d '\r' | head -n 1)"
fi

# --- kernel, os, cpu, memory -----------------------------------------------------------------------------------------------------
KERNEL_A="$(uname -a 2>/dev/null || true)"
K_SYS="$(uname -s 2>/dev/null || true)"; K_NODE="$(uname -n 2>/dev/null || true)"; K_REL="$(uname -r 2>/dev/null || true)"
K_VER="$(uname -v 2>/dev/null || true)"; K_MACH="$(uname -m 2>/dev/null || true)"
OS_ID=""; OS_VERSION=""; OS_PRETTY=""; OS_RAW=""
if [ -f /etc/os-release ]; then
  OS_RAW="$(cat /etc/os-release)"
  os_field() { printf '%s\n' "$OS_RAW" | sed -n "s/^$1[[:space:]]*=[[:space:]]*\"\{0,1\}\([^\"]*\)\"\{0,1\}[[:space:]]*$/\1/p" | head -n 1; }
  OS_ID="$(os_field ID)"; OS_VERSION="$(os_field VERSION_ID)"; OS_PRETTY="$(os_field PRETTY_NAME)"
fi
lscpu_field() { [ "${RC[lscpu]}" = 0 ] && sed -n "s/^$1:[[:space:]]*//p" "$RAW_DIR/lscpu.txt" | tr -d '\r' | head -n 1; }
CPU_MODEL="$(lscpu_field 'Model name')"; CPU_SOCKETS="$(lscpu_field 'Socket(s)')"; CPU_CORES_PER="$(lscpu_field 'Core(s) per socket')"
CPU_THREADS_PER="$(lscpu_field 'Thread(s) per core')"; CPU_CPUS="$(lscpu_field 'CPU(s)')"; CPU_MHZ="$(lscpu_field 'CPU max MHz')"
if [ -z "$CPU_MODEL" ] && [ -r /proc/cpuinfo ]; then
  CPU_MODEL="$(sed -n 's/^model name[[:space:]]*:[[:space:]]*//p' /proc/cpuinfo | head -n 1 | tr -d '\r')"
fi
CPU_CORES=""; if [ -n "$CPU_SOCKETS" ] && [ -n "$CPU_CORES_PER" ]; then CPU_CORES=$((CPU_SOCKETS * CPU_CORES_PER)); fi
LOGICAL=""; [ "${RC[nproc]}" = 0 ] && LOGICAL="$(first_line "$RAW_DIR/nproc.txt")"
[ -n "$LOGICAL" ] || LOGICAL="$CPU_CPUS"
MEM_TOTAL=""; MEM_FREE=""; MEM_AVAILABLE=""; MEM_SOURCE=""
if [ "${RC[free]}" = 0 ] && grep -q '^Mem:' "$RAW_DIR/free.txt"; then
  read -r _ MEM_TOTAL _ MEM_FREE _ MEM_AVAILABLE _ < <(grep '^Mem:' "$RAW_DIR/free.txt" | head -n 1)
  MEM_SOURCE="free -b"
elif [ -r /proc/meminfo ]; then
  # values are KiB; a field Cygwin-style /proc lacks stays empty instead of breaking the arithmetic
  meminfo_bytes() { local kib; kib="$(sed -n "s/^$1:[[:space:]]*\([0-9]*\).*/\1/p" /proc/meminfo | head -n 1)"; [ -n "$kib" ] && printf '%s' $((kib * 1024)) || printf ''; }
  MEM_TOTAL="$(meminfo_bytes MemTotal)"; MEM_FREE="$(meminfo_bytes MemFree)"
  MEM_AVAILABLE="$(meminfo_bytes MemAvailable)"; MEM_SOURCE="/proc/meminfo"
fi

# --- tool table ----------------------------------------------------------------------------------------------------------------
TOOLS_JSON=""; RAW_JSON=""; PROBED=()
MISSING_REQUIRED=(); MISSING_OPTIONAL=(); UNUSABLE_REQUIRED=()
for name in "${TOOL_NAMES[@]}" ${EXTRA_NAMES[@]+"${EXTRA_NAMES[@]}"}; do
  path="${PATH_OF[$name]-}"; rc="${RC[$name]-absent}"; version=""
  if [ "$rc" = absent ]; then
    if is_required "$name"; then MISSING_REQUIRED+=("$name"); else MISSING_OPTIONAL+=("$name"); fi
    TOOLS_JSON+=",\"$name\":{\"required\":$(is_required "$name" && printf true || printf false),\"present\":false,\"path\":null,\"version\":null,\"exit_code\":null}"
    continue
  fi
  [ "$rc" = 0 ] && version="$(first_line "$RAW_DIR/$name.txt")"
  # A required tool that cannot run is as unavailable as a missing one.
  if [ "$rc" != 0 ] && is_required "$name"; then UNUSABLE_REQUIRED+=("$name:$rc"); fi
  PROBED+=("$name")
  TOOLS_JSON+=",\"$name\":{\"required\":$(is_required "$name" && printf true || printf false),\"present\":true,\"path\":$(jstr "$path"),\"version\":$(jstr "$version"),\"exit_code\":$rc}"
done
for name in "${PROBED[@]}"; do
  digest=""; command -v sha256sum >/dev/null 2>&1 && digest="$(sha256sum "$RAW_DIR/$name.txt" | cut -d' ' -f1)"
  RAW_JSON+="
    \"$name\": {\"file\": \"$RAW_REL/$name.txt\", \"sha256\": $(jstr "$digest")},"
done
RAW_JSON="${RAW_JSON%,}"
REQUIRED_JSON=""; for name in ${MISSING_REQUIRED[@]+"${MISSING_REQUIRED[@]}"}; do REQUIRED_JSON+="\"$name\","; done
OPTIONAL_JSON=""; for name in ${MISSING_OPTIONAL[@]+"${MISSING_OPTIONAL[@]}"}; do OPTIONAL_JSON+="\"$name\","; done
UNUSABLE_JSON=""; for item in ${UNUSABLE_REQUIRED[@]+"${UNUSABLE_REQUIRED[@]}"}; do UNUSABLE_JSON+="{\"name\": \"${item%%:*}\", \"exit_code\": ${item##*:}},"; done
STATUS=ok; { [ ${#MISSING_REQUIRED[@]} -gt 0 ] || [ ${#UNUSABLE_REQUIRED[@]} -gt 0 ]; } && STATUS=incomplete

JSON="{
  \"schema\": \"aios.nuc_env_fingerprint.v1\",
  \"generated_at_utc\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
  \"hostname\": $(jstr "${K_NODE:-$(hostname 2>/dev/null || true)}"),
  \"user\": $(jstr "$(id -un 2>/dev/null || true)"),
  \"uid\": $(jnum "$(id -u 2>/dev/null || true)"),
  \"kernel\": {\"sysname\": $(jstr "$K_SYS"), \"nodename\": $(jstr "$K_NODE"), \"release\": $(jstr "$K_REL"), \"version\": $(jstr "$K_VER"), \"machine\": $(jstr "$K_MACH"), \"uname_a\": $(jstr "$KERNEL_A")},
  \"os_release\": {\"id\": $(jstr "$OS_ID"), \"version_id\": $(jstr "$OS_VERSION"), \"pretty_name\": $(jstr "$OS_PRETTY"), \"raw\": $(jstr "$OS_RAW")},
  \"cpu\": {\"architecture\": $(jstr "$K_MACH"), \"model_name\": $(jstr "$CPU_MODEL"), \"sockets\": $(jnum "$CPU_SOCKETS"), \"cores_per_socket\": $(jnum "$CPU_CORES_PER"), \"threads_per_core\": $(jnum "$CPU_THREADS_PER"), \"cpu_cores\": $(jnum "$CPU_CORES"), \"logical_cpus\": $(jnum "$LOGICAL"), \"cpu_mhz\": $(jnum "$CPU_MHZ")},
  \"memory\": {\"total_bytes\": $(jnum "$MEM_TOTAL"), \"free_bytes\": $(jnum "$MEM_FREE"), \"available_bytes\": $(jnum "$MEM_AVAILABLE"), \"source\": $(jstr "$MEM_SOURCE")},
  \"compiler\": {\"gcc\": $(jstr "$(first_line "$RAW_DIR/gcc.txt")"), \"ld\": $(jstr "$(first_line "$RAW_DIR/ldd.txt")"), \"rustc\": $(jstr "$(first_line "$RAW_DIR/rustc.txt")"), \"cargo\": $(jstr "$(first_line "$RAW_DIR/cargo.txt")"), \"rustc_host\": $(jstr "$RUSTC_HOST"), \"maturin\": $(jstr "$(first_line "$RAW_DIR/maturin.txt")")},
  \"runtime\": {\"python3\": $(jstr "$(first_line "$RAW_DIR/python3.txt")"), \"python3_path\": $(jstr "${PATH_OF[python3]}"), \"node\": $(jstr "$(first_line "$RAW_DIR/node.txt")"), \"systemd_run\": $(jstr "$(first_line "$RAW_DIR/systemd-run.txt")")},
  \"probes\": {\"bwrap\": $(jstr "$(first_line "$RAW_DIR/bwrap.txt")"), \"perf\": $(jstr "$(first_line "$RAW_DIR/perf.txt")"), \"strace\": $(jstr "$(first_line "$RAW_DIR/strace.txt")")},
  \"git\": {\"repo_root\": $(jstr "$GIT_ROOT"), \"git_commit\": $(jstr "$GIT_COMMIT"), \"git_branch\": $(jstr "$GIT_BRANCH"), \"git_dirty\": $GIT_DIRTY, \"git_modified_count\": $GIT_MODIFIED, \"git_untracked_count\": $GIT_UNTRACKED, \"binding_source\": \"$BINDING_SOURCE\"},
  \"tools\": {${TOOLS_JSON#,}},
  \"missing_tools\": {\"required\": [${REQUIRED_JSON%,}], \"optional\": [${OPTIONAL_JSON%,}]},
  \"unusable_tools\": [${UNUSABLE_JSON%,}],
  \"status\": \"$STATUS\",
  \"raw_outputs\": {$RAW_JSON}
}"
TARGET="$OUT_ABS/nuc_env_fingerprint.json"
if ! printf '%s\n' "$JSON" > "$TARGET.tmp"; then
  echo "ERROR cannot write fingerprint: $TARGET" >&2
  exit 1
fi
mv "$TARGET.tmp" "$TARGET" || { echo "ERROR cannot write fingerprint: $TARGET" >&2; exit 1; }
echo "FINGERPRINT $TARGET"
if [ "$STATUS" != ok ]; then
  for name in ${MISSING_REQUIRED[@]+"${MISSING_REQUIRED[@]}"}; do echo "MISSING_REQUIRED_TOOL $name" >&2; done
  for item in ${UNUSABLE_REQUIRED[@]+"${UNUSABLE_REQUIRED[@]}"}; do echo "UNUSABLE_REQUIRED_TOOL ${item%%:*} (exit ${item##*:})" >&2; done
  exit 4
fi
exit 0
