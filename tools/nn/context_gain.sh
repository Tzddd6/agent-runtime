#!/usr/bin/env bash
# After the normal candidate build, using the same checkout, CARGO_TARGET_DIR
# and offline configuration, build the two additional opt-in targets:
# PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked --bin aios-context-reader --example context_sdk
set -euo pipefail
label=${1:?frozen label}
phase=${2:?screen or load}
[[ $# == 2 && $label =~ ^[A-Za-z0-9_-]+$ && ( $phase == screen || $phase == load ) ]] || exit 64
host_hash=$(hostname | sha256sum)
test "${host_hash%% *}" = a1cb001bd2e442ee76d807f9bc45a34423c5e2e0e4283702ee5cc6964a48478e
test "$(id -un)" = aiosqa
D=${D:-/var/tmp/nn-bcae}
frozen=$D/frozen/$label
src=$frozen/src
release=${CARGO_TARGET_DIR:-$D/build/$label}/release
bench=${NN_BENCH_PYTHON:-$D/.bench-venv/bin/python}
if [[ ${NN_CONTEXT_LOCKED:-0} != 1 ]]; then
    exec 9>"$D/diagnostic/probe.lock"
    flock -n 9 || exit 75
fi
cmp "$0" "$src/tools/nn/context_gain.sh"
(cd "$src" && sha256sum -c --quiet ../source.sha256)
(cd "$frozen" && sha256sum -c --quiet binaries.sha256)
(cd "$frozen/artifacts" && sha256sum -c --quiet SHA256SUMS)
for file in aios-worker aios-worker-v3 lib_aios_native.so; do
    cmp "$frozen/bin/$file" "$release/$file"
done
test -x "$release/aios-context-reader"
test -s "$release/examples/libcontext_sdk.so"
out=$(mktemp -d "$D/diagnostic/context-gain-$label-$phase.XXXXXX")
echo "$out"
systemd-run --user --wait --pipe --collect -p Delegate=yes --working-directory="$src" \
    --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" --setenv=PYTHONDONTWRITEBYTECODE=1 \
    "$bench" -B "$src/tools/nn/context_gain.py" --root "$D" --label "$label" \
    --release "$release" --out "$out" --phase "$phase"
(cd "$out" && sha256sum plan.json runs.jsonl summary.json > RESULTS.sha256)
