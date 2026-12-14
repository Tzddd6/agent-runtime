#!/usr/bin/env bash
# NN offline comparison. Invoke inside the verified, locked aiosqa shell.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
base=${1:?frozen runtime root}
out=${2:?new evidence directory}
phase=${3:?queue, smoke, matrix, balance, joint2 or joint2-all}
case "$phase" in
    queue|smoke|matrix|balance|balance-queue|balance-smoke|joint2|joint2-queue|joint2-smoke) ;;
    joint2-all|joint2-all-queue|joint2-all-smoke)
        # Keep this series disjoint from the three earlier native campaigns.
        seed=${4:-473200}
        [[ "$seed" =~ ^[1-9][0-9]{5}$ ]] && ((seed >= 473200 && seed <= 999909)) || exit 64 ;;
    *) exit 64 ;;
esac
host_hash=$(hostname | sha256sum)
test "${host_hash%% *}" = a1cb001bd2e442ee76d807f9bc45a34423c5e2e0e4283702ee5cc6964a48478e && test "$(id -un)" = aiosqa || exit 1
test "$(cat "$base/commit")" = "$(git rev-parse HEAD)"
mkdir "$out"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$base/src"; sha256sum -c --quiet ../source.sha256)
cp "$base"/{commit,binaries.sha256,source.sha256} "$out/"
root=$base/src
cd "$root"
sha256sum tools/nn/{deadline_*,native_*} > "$out/driver.sha256"
py=$(command -v python3)
scenarios=(calls cpu memory)
blocks=14
case "$phase" in
    joint2-all*)
        policies=(fifo drf edf fewest joint adaptive balanced joint2)
        # Eight rotations of this Williams square balance position and
        # ordered neighbours within each scenario. Two warmups precede them.
        order=(0 1 7 2 6 3 5 4)
        blocks=10 ;;
    joint2*)
        policies=(joint adaptive balanced joint2)
        seed=${4:-362100}
        [[ "$seed" =~ ^[1-9][0-9]{5}$ ]] || exit 64
        order=(0 1 3 2) ;;
    balance*)
        policies=(joint adaptive balanced)
        seed=249300
        order=(0 1 2) ;;
    *)
        policies=(fifo drf edf fewest joint adaptive)
        seed=138100
        order=(0 1 5 2 4 3) ;;
esac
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
if [[ $phase == *queue || $phase == *smoke ]]; then
    part=$phase; block=90; pos=0; scenario=calls
    if [[ $phase == *queue ]]; then scenario=queue; fi
    for i in "${order[@]}"; do arm "$i"; done
else
    for ((block=0; block<blocks; block++)); do
        if ((block<2)); then part=warmup; else part=measure; fi
        if [[ $phase == balance ]]; then
            if (((block/3)%2)); then order=(0 2 1); else order=(0 1 2); fi
        fi
        for step in 0 1 2; do
            scenario=${scenarios[$(((block+step)%3))]}
            pos=0
            for i in "${order[@]}"; do arm "$i"; done
        done
    done
fi
sha256sum -c --quiet "$out/driver.sha256"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$out"; find . -type f ! -name RESULTS.sha256 -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > RESULTS.sha256)
