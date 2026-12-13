#!/usr/bin/env bash
# NN offline comparison. Invoke inside the verified, locked aiosqa shell.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
base=${1:?frozen runtime root}
out=${2:?new evidence directory}
phase=${3:?queue, smoke, matrix or balance}
[[ "$phase" == balance || "$phase" == balance-queue || "$phase" == balance-smoke || "$phase" == queue || "$phase" == smoke || "$phase" == matrix ]] || exit 64
test "$(hostname)" = C202612042310037 && test "$(id -un)" = aiosqa || exit 1
test "$(cat "$base/commit")" = "$(git rev-parse HEAD)"
mkdir "$out"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$base/src"; sha256sum -c --quiet ../source.sha256)
cp "$base"/{commit,binaries.sha256,source.sha256} "$out/"
root=$base/src
cd "$root"
sha256sum tools/nn/{deadline_*,native_*} > "$out/driver.sha256"
py=$(command -v python3)
policies=(fifo drf edf fewest joint adaptive)
scenarios=(calls cpu memory)
seed=138100
if [[ $phase == balance || $phase == balance-* ]]; then
    policies=(joint adaptive balanced)
    seed=249300
fi
arm() {
    local idx=$1
    local policy=${policies[$(((idx+block)%${#policies[@]}))]}
    local name="$part-$scenario-$block-$pos-$policy"
    echo "$(date -Iseconds) $name"
    systemd-run --user --pipe --wait --collect --working-directory="$root" -p PrivateNetwork=yes \
        -p Delegate=yes -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 -p RuntimeMaxSec=120 \
        --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" "$py" -B tools/nn/native_experiment.py \
        --binary "$base/bin/aiosd" --source "$base/src" --out "$out/$name" \
        --policy "$policy" --seed "$((seed+block))" --scenario "$scenario"
    pos=$((pos+1))
}
if [[ $phase == balance ]]; then
    for block in {0..13}; do
        if ((block<2)); then part=warmup; else part=measure; fi
        for step in 0 1 2; do
            scenario=${scenarios[$(((block+step)%3))]}
            pos=0
            arm 0
            if (((block/3)%2)); then arm 2; arm 1; else arm 1; arm 2; fi
        done
    done
elif [[ $phase != matrix ]]; then
    part=$phase; block=90; pos=0; scenario=calls
    if [[ $phase == *queue ]]; then scenario=queue; fi
    if [[ $phase == balance-* ]]; then arm 0; arm 1; arm 2; else for i in 0 1 5 2 4 3; do arm "$i"; done; fi
else
    for block in {0..13}; do
        if ((block<2)); then part=warmup; else part=measure; fi
        for step in 0 1 2; do
            scenario=${scenarios[$(((block+step)%3))]}
            pos=0
            for i in 0 1 5 2 4 3; do arm "$i"; done
        done
    done
fi
sha256sum -c --quiet "$out/driver.sha256"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$out"; find . -type f ! -name RESULTS.sha256 -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > RESULTS.sha256)
