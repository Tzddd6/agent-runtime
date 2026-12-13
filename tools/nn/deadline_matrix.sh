#!/usr/bin/env bash
# NN offline comparison. Invoke inside the verified, locked aiosqa shell.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
base=${1:?frozen runtime root}
out=${2:?new evidence directory}
phase=${3:?smoke, matrix or ablation}
[[ "$phase" == smoke || "$phase" == matrix || "$phase" == ablation ]] || exit 64
host_hash=$(hostname | sha256sum)
test "${host_hash%% *}" = a1cb001bd2e442ee76d807f9bc45a34423c5e2e0e4283702ee5cc6964a48478e && test "$(id -un)" = aiosqa || exit 1
test "$(cat "$base/commit")" = c9897c5fe4ac305e4c45c99704cb94ec33b75112
mkdir "$out"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$base/src"; sha256sum -c --quiet ../source.sha256)
for path in benchmarks_v2/nn/{order_ab,order_judge}.py benchmarks_v2/isolation.py tools/nn/publication_watch.py aios/tool/engineering.py; do
    cmp "$path" "$base/src/$path"
done
cp "$base"/{commit,binaries.sha256,source.sha256} "$out/"
sha256sum tools/nn/{deadline_*,test_deadline_policy.py} > "$out/driver.sha256"
py=$(command -v python3)
policies=(fifo drf edf joint)
arm() {
    local idx=$1
    local policy=${policies[$(((idx+block)%${#policies[@]}))]}
    local name="$part-$block-$pos-$policy"
    echo "$(date -Iseconds) $name"
    systemd-run --user --pipe --wait --collect --working-directory="$root" -p PrivateNetwork=yes \
        -p Delegate=yes -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 -p RuntimeMaxSec=120 \
        --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" "$py" -B tools/nn/deadline_experiment.py \
        --binary "$base/bin/aiosd" --source "$base/src" --out "$out/$name" \
        --policy "$policy" --seed "$((73400+block))" --scenario "$scenario"
    pos=$((pos+1))
}
if [[ $phase == ablation ]]; then
    policies=(fewest joint)
    scenario=mixed
    for block in {0..11}; do
        if ((block<2)); then part=warmup; else part=measure; fi
        pos=0
        for i in 0 1 1 0; do arm "$i"; done
    done
elif [[ $phase == smoke ]]; then
    part=smoke; block=90; pos=0; scenario=mixed
    for i in 0 1 2 3; do arm "$i"; done
else
    part=control; block=91; pos=0; scenario=loose
    for i in 0 1 2 3; do arm "$i"; done
    scenario=mixed
    for block in {0..11}; do
        if ((block<2)); then part=warmup; else part=measure; fi
        pos=0
        for i in 0 1 2 3 3 2 1 0; do arm "$i"; done
    done
fi
sha256sum -c --quiet "$out/driver.sha256"
(cd "$base"; sha256sum -c --quiet binaries.sha256)
(cd "$out"; find . -type f ! -name RESULTS.sha256 -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > RESULTS.sha256)
