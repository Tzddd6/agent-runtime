#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
probe=$(realpath "${1:?compiled probe}")
out=${2:?new output directory}
strategy=${3:-drf}
mkdir "$out"
status=0
for size in 100 1000 10000; do
    rc=0
    systemd-run --user --quiet --wait --collect --pipe -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 -p RuntimeMaxSec=185s --setenv=AIOS_NN_DISABLE="${AIOS_NN_DISABLE:-}" /usr/bin/timeout 180s "$probe" "$size" "$strategy" > "$out/$size.json" 2> "$out/$size.stderr" || rc=$?
    echo "$rc" > "$out/$size.exit"
    echo "$size rc=$rc"
    cat "$out/$size.json" "$out/$size.stderr"
    if [[ $rc -ne 0 ]]; then status=1; fi
done
(cd "$out"; sha256sum "$probe" "$dir/dag_scaling.rs" "$dir/build.sh" "$dir/run.sh" *.json *.stderr *.exit > SHA256SUMS)
exit "$status"
