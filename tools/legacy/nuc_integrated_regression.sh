#!/usr/bin/env bash
set -euo pipefail
PY="$1"
PROJ="$2"
LOG="$3"
CG="/sys/fs/cgroup$(awk -F: '$1 == 0 { print $3 }' /proc/self/cgroup)"
mkdir "$CG/control" "$CG/workers"
printf '%s\n' "$$" > "$CG/control/cgroup.procs"
printf '+cpu +memory +pids\n' > "$CG/cgroup.subtree_control"
printf '+cpu +memory +pids\n' > "$CG/workers/cgroup.subtree_control"
export AIOS_TEST_CGROUP_ROOT="$CG/workers" AIOS_BACKEND=rust PYTHONDONTWRITEBYTECODE=1 LANG=C.UTF-8
cd "$PROJ"
"$PY" -B -c 'from aios.backend import selected_backend, native_extension; assert selected_backend == "rust"; print(native_extension.build_info())'
set +e
"$PY" -B -m unittest discover -s tests -v 2>&1 | tee "$LOG/python-rust.log"
python_status=${PIPESTATUS[0]}
"$PY" -B tools/phase8_sdk/verify_sdk_contract.py --backends python,rust --require-final \
  --aiosd "$AIOS_RELEASE_BIN" --cgroup-root "$AIOS_TEST_CGROUP_ROOT" --out "$LOG/sdk"
sdk_status=$?
"$PY" -B tools/legacy/nuc_standalone_records.py "$AIOS_RELEASE_BIN" "$AIOS_TEST_CGROUP_ROOT" | tee "$LOG/standalone-records.json"
daemon_status=${PIPESTATUS[0]}
if test -z "$(find "$AIOS_TEST_CGROUP_ROOT" -mindepth 1 -maxdepth 1 -type d -print)"; then
  echo INTEGRATED_ZERO_ORPHAN_CGROUPS
  cleanup_status=0
else
  cleanup_status=1
fi
printf 'python=%s sdk=%s daemon=%s cleanup=%s\n' "$python_status" "$sdk_status" "$daemon_status" "$cleanup_status" | tee "$LOG/delegated-exit-status"
test "$python_status" = 0 && test "$sdk_status" = 0 && test "$daemon_status" = 0 && test "$cleanup_status" = 0
