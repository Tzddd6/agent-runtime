#!/usr/bin/env bash
# Representative, fully isolated diagnostics. No official score from these runs.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
D=${D:-/var/tmp/nn-bcae}
label=${1:?candidate label}
[[ $label =~ ^[a-zA-Z0-9_-]+$ ]] || exit 64
h=$root/benchmarks_v2/nn
p="$D/diagnostic/paired-$label"
mkdir "$p"
for arm in baseline candidate; do
    id=$label
    if [[ $arm == baseline ]]; then id=baseline; fi
    for kind in jobs dag; do
        bash "$h/$kind/build.sh" "$D/build/$id" "$p/$arm-$kind"
    done
done
for arm in baseline candidate; do
    id=$label
    if [[ $arm == baseline ]]; then id=baseline; fi
    out=$p/$arm
    mkdir -p "$out/orders"
    src="$D/frozen/$id/src"
    for width in 16 32; do
        python -B "$h/order_ab.py" single --binary "$D/build/$id/release/aiosd" --source "$src" \
            --width "$width" --out "$out/orders/$width"
        python -B "$h/order_matrix.py" summarize --out "$out/orders/$width" > "$out/$width.log"
    done
    systemd-run --user --quiet --wait --pipe --collect -p Delegate=yes --setenv=RAY_USAGE_STATS_ENABLED=0 \
        --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" "$D/.bench-venv/bin/python" -B "$h/probe.py" \
        --root "$D" --label "$id" --out "$out/runs.jsonl" || echo "$?" > "$out/probe.exit"
    for kind in jobs dag; do
        bash "$h/$kind/run.sh" "$p/$arm-$kind" "$out/$kind"
    done
done
"$D/.bench-venv/bin/python" -B "$h/report.py" --root "$D" --label "$label"
