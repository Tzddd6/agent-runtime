#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
bin=${1:?binary path}
out=${2:?new result dir}
mkdir "$out"
for history in 0 1000 10000; do
    systemd-run --user --quiet --wait --collect --pipe -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 --setenv=TMPDIR="$out" --setenv=AIOS_NN_DISABLE="${AIOS_NN_DISABLE:-}" "$bin" "$history" >"$out/$history.json"
done
(
    cd "$out"
    sha256sum "$bin" "$dir/job_scaling.rs" "$dir/build.sh" "$dir/run.sh" *.json > SHA256SUMS
)
