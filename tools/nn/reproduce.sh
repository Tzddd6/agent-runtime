#!/usr/bin/env bash
# NN command entry point. Each label belongs to one immutable source and run.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
checkout="$root"
D=${D:-/var/tmp/nn-bcae}
export D PYTHONDONTWRITEBYTECODE=1 CARGO_NET_OFFLINE=true
base=db321b08f68e6c8061ca6d799e5be9fbdb3f6a41
mode=${1:-help}
label=${2:-candidate}
if [[ $mode == baseline ]]; then label=baseline; fi
[[ $label =~ ^[a-zA-Z0-9_-]+$ ]] || exit 64
mkdir -p "$D"/{build,logs,frozen,formal,diagnostic}
py=${NN_PYTHON:-$(command -v python3)}
bench=${NN_BENCH_PYTHON:-$D/.bench-venv/bin/python}
h="$root/benchmarks_v2/nn"
src="$D/frozen/$label/src"
target="$D/build/$label"
ab="$D/formal/orders-$label"
if [[ $mode != help && $mode != report && $mode != observer ]]; then
    exec 9>"$D/diagnostic/probe.lock"
    flock -n 9 || { echo 'NN experiment in progress' >&2; exit 75; }
fi
clean() {
    test -z "$(git status --porcelain)" || { echo 'A clean committed tree is required' >&2; exit 1; }
}
freeze() {
    local rev=$1 dest="$D/frozen/$label"
    if [[ -f "$dest/commit" ]]; then
        test "$(cat "$dest/commit")" = "$rev" || { echo 'Use a fresh label for a new revision' >&2; exit 1; }
        (cd "$src"; sha256sum -c --quiet ../source.sha256)
    else
        mkdir -p "$dest"
        mkdir "$src"
        git archive "$rev" | tar -x -C "$src"
        (cd "$src"; find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > ../source.sha256)
        echo "$rev" > "$dest/commit"
    fi
}
artifacts() {
    local release=$1 dest=$2
    mkdir -p "$dest"
    cp "$release"/{aiosd,aios-worker,aios-worker-v3,aios-psi-preempt,aios-model-service} "$dest/"
    cp "$release/lib_aios_native.so" "$dest/_aios_native.so"
    (cd "$dest"; sha256sum aios* _aios_native.so > SHA256SUMS)
}
verify() {
    local dest=$D/frozen/$label
    (cd "$src"; sha256sum --check --quiet ../source.sha256)
    (cd "$dest"; sha256sum -c --quiet binaries.sha256)
    (cd "$dest/artifacts"; sha256sum -c --quiet SHA256SUMS)
    for f in aiosd aios-worker aios-worker-v3 aios-psi-preempt aios-model-service lib_aios_native.so; do
        cmp "$dest/bin/$f" "$target/release/$f"
    done
}
# The harness, judges and helper modules are part of the frozen input.
if [[ $mode != baseline && $mode != candidate && $mode != help ]]; then
    test -s "$D/frozen/$label/commit"
    if [[ "$root" != "$src" ]]; then
        (cd "$src"; sha256sum -c --quiet ../source.sha256)
        for relative in benchmarks_v2/nn tools/nn; do
            diff -qr --exclude=__pycache__ "$root/$relative" "$src/$relative" || exit 1
        done
        if [[ $mode != accept ]]; then
            cd "$src"
            root="$src"
            h="$root/benchmarks_v2/nn"
        fi
    fi
fi
case "$mode" in
    baseline|candidate)
        if [[ $mode == baseline ]]; then
            test "$label" = baseline || { echo 'pass baseline baseline'; exit 64; }
            freeze "$base"
        else
            clean
            freeze "$(git rev-parse HEAD)"
            "$py" -B "$src/tools/verify_tree.py" --root "$src"
        fi
        export CARGO_TARGET_DIR="$target"
        if [[ -e "$D/frozen/$label/binaries.sha256" ]]; then
            verify
            exit 0
        fi
        (
            if [[ $mode == candidate ]]; then
                # Reuse this checkout's build cache only after byte-for-byte comparison.
                sha256sum -c --quiet "$D/frozen/$label/source.sha256"
                cd "$root/rust"
            else
                cd "$src/rust"
            fi
            if [[ $mode == candidate ]]; then
                cargo fmt --all -- --check
                cargo clippy --workspace --all-targets --all-features --offline --locked -- -D warnings
            fi
            PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked
            if [[ $mode == candidate ]]; then
                cargo test --workspace --offline --locked
            fi
        )
        mkdir -p "$D/frozen/$label/bin"
        cp "$target"/release/{aiosd,aios-worker,aios-worker-v3,aios-psi-preempt,aios-model-service,lib_aios_native.so} "$D/frozen/$label/bin/"
        artifacts "$target/release" "$D/frozen/$label/artifacts"
        (cd "$D/frozen/$label"; sha256sum bin/* > binaries.sha256)
        verify
        ;;
    demo|recovery)
        verify
        if [[ $mode == recovery ]]; then
            dest=$(mktemp -d "$D/diagnostic/recovery-$label.XXXXXX")
            echo "$dest"
            bash "$root/tools/nn/recovery.sh" "$src" "$D/frozen/$label/artifacts" "$dest"
        else
            (label=baseline; src="$D/frozen/baseline/src"; target="$D/build/baseline"; verify)
            dest=$(mktemp -d "$D/diagnostic/demo-$label.XXXXXX")
            bash "$src/benchmarks_v2/nn/demo.sh" "$dest/data" "$D/frozen/$label/artifacts" "$D/frozen/baseline/artifacts" "$D/frozen/baseline/src"
        fi
        ;;
    orders|resume)
        verify
        (label=baseline; src="$D/frozen/baseline/src"; target="$D/build/baseline"; verify)
        extra=()
        if [[ $mode == resume ]]; then extra+=(--resume); fi
        "$py" -B "$h/order_matrix.py" run --baseline "$D/build/baseline/release/aiosd" \
            --base-source "$D/frozen/baseline/src" --candidate "$target/release/aiosd" \
            --candidate-source "$src" --out "$ab" "${extra[@]}"
        ;;
    ablate|single)
        verify
        switch=${3:-}
        if [[ $mode == ablate ]]; then
            [[ $switch =~ ^(A[1-6]|B[1-8])$ ]] || exit 64
        else
            switch=""
        fi
        out=$(mktemp -d "$D/diagnostic/orders-$label-${switch:-all}.XXXXXX")
        for width in 16 32; do
            "$py" -B "$h/order_ab.py" single --binary "$target/release/aiosd" --source "$src" --width "$width" --disable "$switch" --out "$out/$width"
            "$py" -B "$h/order_matrix.py" summarize --out "$out/$width"
        done
        ;;
    diag)
        verify
        shift 2
        daemon=()
        tag=diag
        while [[ $# -gt 0 ]]; do
            case $1 in
                --daemon-env)
                    [[ $# -ge 2 && $2 =~ ^AIOS_(MAX_CONCURRENT_JOBS|ENGINEERING_TESTER_CPU_MILLI|ENGINEERING_QUEUE_PER_TENANT|NN_DISABLE|NN_ONESHOT)=[^[:space:]]+$ ]] || exit 64
                    daemon+=(--daemon-env "$2")
                    shift 2
                    ;;
                --tag)
                    [[ $# -ge 2 && $2 =~ ^[a-zA-Z0-9_-]+$ ]] || exit 64
                    tag=$2
                    shift 2
                    ;;
                *) exit 64 ;;
            esac
        done
        out=$(mktemp -d "$D/diagnostic/orders-$label-$tag.XXXXXX")
        for width in 16 32; do
            "$py" -B "$h/order_ab.py" single --binary "$target/release/aiosd" --source "$src" --width "$width" --disable "" --out "$out/$width" "${daemon[@]}"
            "$py" -B "$h/order_matrix.py" summarize --out "$out/$width"
        done
        ;;
    coldstart)
        verify
        shift 2
        rounds=30
        m2=""
        fork_increment=""
        archive=${NN_COLDSTART_ZIP:-}
        zip_sha=""
        while [[ $# -gt 0 ]]; do
            case $1 in
                --rounds)
                    [[ $# -ge 2 && $2 =~ ^[1-9][0-9]*$ ]] || exit 64
                    rounds=$2
                    shift 2
                    ;;
                --m2-json)
                    [[ $# -ge 2 && -s $2 ]] || exit 64
                    m2=$2
                    shift 2
                    ;;
                --fork-increment-us)
                    [[ $# -ge 2 && $2 =~ ^[0-9]+([.][0-9]+)?$ ]] || exit 64
                    fork_increment=$2
                    shift 2
                    ;;
                --order-zip)
                    [[ $# -ge 2 && -n $2 ]] || exit 64
                    archive=$2
                    shift 2
                    ;;
                --order-zip-sha256)
                    [[ $# -ge 2 && $2 =~ ^[0-9a-fA-F]{64}$ ]] || exit 64
                    zip_sha=$2
                    shift 2
                    ;;
                *) exit 64 ;;
            esac
        done
        extra=()
        if [[ -n $m2 ]]; then extra+=(--m2-json "$m2"); fi
        if [[ -n $fork_increment ]]; then
            extra+=(--fork-increment-us "$fork_increment")
        fi
        if [[ -n $archive ]]; then
            if [[ $archive != /* ]]; then archive="$D/$archive"; fi
            extra+=(--sealed-root "$D/formal" --order-zip "$archive")
        fi
        if [[ -n $zip_sha ]]; then
            extra+=(--order-zip-sha256 "$zip_sha")
        fi
        systemd-run --user --wait --pipe --collect -p Delegate=yes \
            -p PrivateNetwork=yes --working-directory="$src" \
            --setenv="PATH=$PATH" --setenv="LANG=${LANG:-C.UTF-8}" \
            --setenv=PYTHONDONTWRITEBYTECODE=1 \
            "$py" -I -B "$root/tools/nn/py_coldstart.py" \
            --root "$src" --out-root "$D/diagnostic" --python "$py" \
            --label "$label" --rounds "$rounds" "${extra[@]}"
        ;;
    zygote-probe)
        verify
        shift 2
        [[ $# -eq 0 ]] || exit 64
        dest=$(mktemp -d "$D/diagnostic/zygote-probe-$label.XXXXXX")
        zygote_python=/var/tmp/aiosqa-home/toolchain/python312
        systemd-run --user --wait --pipe --collect -p Delegate=yes \
            --working-directory="$src" \
            --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
            --setenv=PYTHONDONTWRITEBYTECODE=1 \
            "$py" -I -B "$root/tools/nn/zygote_python_probe.py" \
                --binary "$D/frozen/$label/bin/aios-worker" \
                --source-root "$src" \
                --libpython "$zygote_python/lib/libpython3.12.so" \
                --python "$zygote_python/bin/python3" \
                --diagnostic-root "$D/diagnostic" \
                --out "$dest"
        ;;
    oneshot)
        verify
        [[ $# == 3 && ( $3 == smoke || $3 == abba || $3 == recovery || $3 == capacity || $3 == capacity-smoke || $3 == summary || $3 == summary-smoke || $3 =~ ^cow-(freeze|prepare|both)(-smoke)?$ ) ]] || exit 64
        dest=$(mktemp -d "$D/diagnostic/oneshot-$label-$3.XXXXXX")
        echo "$dest"
        if [[ $3 == recovery ]]; then
            bash "$src/tools/nn/recovery.sh" "$src" "$D/frozen/$label/artifacts" "$dest" both
        else
            "$py" -B "$src/tools/nn/oneshot_diagnostic.py" --binary "$target/release/aiosd" --out "$dest/results" "$3"
        fi
        ;;
    context-timeline)
        verify
        [[ $# == 2 ]] || exit 64
        dest=$(mktemp -d "$D/diagnostic/context-timeline-$label.XXXXXX")
        echo "$dest"
        for mode in 0 1; do
            systemd-run --user --wait --pipe --collect -p MemoryMax=1536M -p MemorySwapMax=0 \
                --working-directory="$src" --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
                --setenv="AIOS_NN_SHARED_PUT=$mode" --setenv=PYTHONDONTWRITEBYTECODE=1 \
                "$bench" -I -B "$src/tools/nn/context_timeline.py" \
                --artifacts "$D/frozen/$label/artifacts" --out "$dest/$mode.jsonl"
        done
        ;;
    urgent-floor)
        verify
        shift 2
        [[ $# -eq 0 ]] || exit 64
        dest=$(mktemp -d "$D/diagnostic/urgent-floor-$label.XXXXXX")
        echo "$dest"
        systemd-run --user --wait --pipe --collect -p CPUQuota=200% -p CPUQuotaPeriodSec=100ms \
            -p MemoryMax=1536M -p MemorySwapMax=0 -p TasksMax=768 -p RuntimeMaxSec=240s \
            --working-directory="$src" --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
            --setenv=PYTHONDONTWRITEBYTECODE=1 "$bench" -I -B "$src/tools/nn/urgent_floor.py" \
            --source-root "$src" --artifacts "$D/frozen/$label/artifacts" --label "$label" --out "$dest"
        ;;
    template-soak)
        verify
        [[ $# == 5 || $# == 6 ]] || exit 64
        phase=$3
        archive=$(realpath -e "$4")
        digest=$5
        [[ $digest =~ ^[0-9a-f]{64}$ && "$(sha256sum "$archive" | cut -d' ' -f1)" == "$digest" ]] || exit 64
        extra=()
        case "$phase" in
            smoke|screen)
                [[ $# == 5 ]] || exit 64
                if [[ $phase == smoke ]]; then
                    rounds=2; modes=(base freeze prepare both)
                else
                    rounds=32; modes=(base freeze prepare both both prepare freeze base)
                fi
                ;;
            profile|load)
                [[ $# == 6 && $6 =~ ^(freeze|prepare|both)$ ]] || exit 64
                modes=(base "$6" "$6" base)
                if [[ $phase == profile ]]; then
                    rounds=48; extra+=(--smaps)
                else
                    rounds=256
                fi
                ;;
            *) exit 64 ;;
        esac
        # Build in the checkout only after comparison to the frozen source.
        (
            cd "$checkout"
            test "$(git rev-parse HEAD)" = "$(cat "$src/../commit")"
            clean
            sha256sum --check --quiet "$src/../source.sha256"
            cd rust
            CARGO_TARGET_DIR="$target" cargo build --offline --locked --release -p aios-worker --example template_soak
        )
        dest=$(mktemp -d "$D/diagnostic/template-$label-$phase.XXXXXX")
        echo "$dest"
        binary="$target/release/examples/template_soak"
        worker="$D/frozen/$label/bin/aios-worker"
        sha256sum "$binary" "$worker" "$archive" "$src/tools/nn/template_soak.py" > "$dest/inputs.sha256"
        for i in "${!modes[@]}"; do
            setting=${modes[$i]}
            systemd-run --user --pipe --wait --collect --working-directory="$src" \
                -p PrivateNetwork=yes -p Delegate=yes -p CPUQuota=200% -p MemoryMax=1G \
                -p MemorySwapMax=0 -p RuntimeMaxSec=300 --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
                "$py" -B "$src/tools/nn/template_soak.py" --binary "$binary" --worker "$worker" \
                --out "$dest/$i-$setting" --archive "$archive" --sha256 "$digest" \
                --mode "$setting" --rounds "$rounds" "${extra[@]}"
        done
        sha256sum -c --quiet "$dest/inputs.sha256"
        ;;
    zygote-test)
        verify
        shift 2
        [[ $# -eq 0 ]] || exit 64
        zygote_python=/var/tmp/aiosqa-home/toolchain/python312
        systemd-run --user --expand-environment=no --wait --pipe --collect -p Delegate=yes \
            --working-directory="$src/rust" \
            --setenv="PATH=$PATH" \
            --setenv="LANG=${LANG:-C.UTF-8}" \
            --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
            --setenv="LIBRARY_PATH=${LIBRARY_PATH:-}" \
            --setenv=PYTHONDONTWRITEBYTECODE=1 \
            --setenv="CARGO_TARGET_DIR=$target" \
            --setenv="AIOS_TEST_PYTHON_ZYGOTE=$zygote_python/lib/libpython3.12.so,$zygote_python/bin/python3,$src" \
            --setenv=AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED=1 \
            bash -c '
                set -euo pipefail
                cg_rel=$(awk -F: '\''$1 == "0" { print $3 }'\'' /proc/self/cgroup)
                cg_parent="/sys/fs/cgroup${cg_rel}"
                cg="$cg_parent/workers"
                mkdir -p "$cg_parent/aios_self" "$cg"
                printf "%s\n" "$$" >"$cg_parent/aios_self/cgroup.procs"
                printf "+cpu +memory +pids\n" >"$cg_parent/cgroup.subtree_control"
                printf "+cpu +memory +pids\n" >"$cg/cgroup.subtree_control"
                export AIOS_TEST_CGROUP_ROOT="$cg"
                cargo test --offline --locked -p aios-worker --lib zygote::tests
                cargo test --offline --locked -p aios-ipc unix_fd::tests
                cargo test --offline --locked -p aios-worker --test zygote_oneshot -- --test-threads=1 --nocapture
                cargo test --offline --locked -p aios-worker --test zygote_judge -- --test-threads=1 --nocapture
                AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1 cargo test --offline --locked -p aios-worker --test zygote_zip -- --test-threads=1 --nocapture
            '
        ;;
    probe)
        verify
        shift 2
        dest=$(mktemp -d "$D/diagnostic/probe-$label.XXXXXX")
        systemd-run --user --wait --pipe --collect -p Delegate=yes \
            --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" --setenv=RAY_USAGE_STATS_ENABLED=0 \
            "$bench" -B "$h/probe.py" --root "$D" --label "$label" --out "$dest/runs.jsonl" "$@"
        ;;
    paired)
        verify
        (label=baseline; src="$D/frozen/baseline/src"; target="$D/build/baseline"; verify)
        bash "$root/tools/nn/paired.sh" "$label"
        ;;
    scale)
        verify
        dest=$(mktemp -d "$D/diagnostic/scale-$label.XXXXXX")
        for probe in dag jobs; do
            bash "$h/$probe/build.sh" "$target" "$dest/$probe"
            bash "$h/$probe/run.sh" "$dest/$probe" "$dest/$probe-results"
        done
        ;;
    matrix)
        verify
        (label=baseline; src="$D/frozen/baseline/src"; target="$D/build/baseline"; verify)
        probe=${3:?dag or jobs}
        [[ $probe == dag || $probe == jobs ]] || exit 64
        dest="$D/formal/$probe-$label"
        bins="$D/frozen/$label/probes"
        mkdir -p "$bins"
        for id in baseline "$label"; do
            if [[ ! -x "$bins/$probe-$id" ]]; then
                bash "$h/$probe/build.sh" "$D/build/$id" "$bins/$probe-$id"
            fi
        done
        opts=()
        if [[ ${4:-} == --resume ]]; then opts+=(--resume); fi
        "$py" -B "$h/scaling_matrix.py" --probe "$probe" --baseline "$bins/$probe-baseline" \
            --candidate "$bins/$probe-$label" --out "$dest" "${opts[@]}"
        ;;
    accept)
        clean
        verify
        test "$(cat "$D/frozen/$label/commit")" = "$(git rev-parse HEAD)"
        export TMPDIR=${NN_TMPDIR:-/var/tmp}
        unset CARGO_TARGET_DIR AIOS_NN_DISABLE
        acc=$(mktemp -d "$D/formal/accept-$label.XXXXXX")
        echo "N0-N7 $acc"
        bash "$src/tools/FINAL_CHECK_RUST.sh" --root "$src" --repo "$root" --python "$py" \
            --manifest-sha256 "$(sha256sum "$src/FILES.sha256" | cut -d' ' -f1)" \
            --release-soak --allow-landlock-enosys --keep-workdir --evidence-dir "$acc/evidence"
        release=$("$py" -c 'import json,sys; from pathlib import Path; r=json.load(open(sys.argv[1])); assert r["overall"]=="PASSED" and r["workdir"]["kept"]; print(Path(r["workdir"]["path"])/"rust/target/release")' "$acc/evidence/N7/final_summary.json")
        artifacts "$release" "$acc/artifacts"
        printf '%s\n' "$acc" > "$D/formal/accepted-$label"
        ;;
    system|diagnostic-system)
        verify
        # Root's isolated Docker socket is needed for B1, no host network.
        image=python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
        test "$(docker image inspect --format '{{.Id}}' "$image")" = "${image#*@}"
        if [[ $mode == system ]]; then
            acc=$(cat "$D/formal/accepted-$label")
            output="$acc/system"; tag=final_v3
            args=(--tianhuoyun-evidence "$acc/evidence" --artifacts "$acc/artifacts")
        else
            output=$(mktemp -d "$D/diagnostic/system-$label.XXXXXX")
            tag=developer_measurement
            args=(--artifacts "$D/frozen/$label/artifacts")
        fi
        mkdir -p "$output/scratch"
        systemd-run --user --quiet --collect --wait --pipe -p Delegate=yes -p PrivateNetwork=yes --working-directory="$src" \
            --setenv="PATH=$PATH" --setenv="DOCKER_HOST=$DOCKER_HOST" --setenv=RAY_USAGE_STATS_ENABLED=0 \
            --setenv=PYTHONDONTWRITEBYTECODE=1 "$bench" -B "$src/benchmarks_v2/run_all.py" \
            --v3 --source "$src" --tag "$tag" --output-root "$output" --scratch "$output/scratch" \
            --tracks B1 B2 B3 B4 B5A B6 --warmup 2 --repeats 10 --docker-image "$image" \
            --context-transport sealed-arena --context-reference process-payload "${args[@]}"
        ;;
    micro)
        verify
        shift 2
        command=${1:?}
        dest=$(mktemp -d "$D/diagnostic/micro-$label.XXXXXX")
        systemd-run --user --wait --pipe --collect -p Delegate=yes \
            --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
            --setenv=PYTHONDONTWRITEBYTECODE=1 \
            --setenv="PYTHONPATH=$src/benchmarks_v2:$src/tools/nn" \
            "$bench" -B "$src/tools/nn/runtime_measure.py" "$command" "${@:2}" \
            --root "$D" --label "$label" --out "$dest/run"
        ;;
    selftest)
        verify
        systemd-run --user --wait --pipe --collect -p Delegate=yes \
            --setenv=PYTHONDONTWRITEBYTECODE=1 \
            --working-directory="$src" \
            "$bench" -B -m unittest discover \
            -s "$src/tools/nn" -p 'test_runtime_measure.py' -v
        ;;
    observer)
        verify
        shift 2
        command=${1:?}
        case "$command" in
            b4|order) ;;
            *) echo 'observer only accepts b4 or order' >&2; exit 64 ;;
        esac
        dest=$(mktemp -d "$D/diagnostic/observer-$label.XXXXXX")
        "$bench" -B "$src/tools/nn/runtime_measure.py" observer "$command" "${@:2}" \
            --root "$D" --label "$label" --out "$dest/run"
        ;;
    n3)
        verify
        blocks=${3:-6}
        workers=${4:-8}
        [[ $blocks =~ ^[1-9][0-9]*$ && $workers =~ ^[1-9][0-9]*$ ]] || exit 64
        out="$D/diagnostic/n3-$label-$(date -Iseconds)-$$"
        rc=0
        systemd-run --user --wait --pipe --collect \
            -p Delegate=yes -p PrivateNetwork=yes --working-directory="$src" \
            "$py" -I -B "$root/tools/nn/n3_cgroup_runner.py" \
                --bench "$bench" --source "$src" --label "$label" \
                --aiosd "$target/release/aiosd" --out "$out" \
                --diagnostic-root "$D/diagnostic" \
                --workers "$workers" --blocks "$blocks" || rc=$?
        verify
        [[ $rc -eq 0 ]] || exit $rc
        printf "%s\n" "$out"
        ;;
    readback)
        # 只读复核一次 accept 的证据目录（T1）；不改门禁、不改证据
        verify
        evidence=${3:?formal/accept-<标签>.<后缀>/evidence}
        [[ $evidence =~ ^formal/accept-[A-Za-z0-9._-]+/evidence$ ]] || exit 64
        out="$D/diagnostic/accept-readback-$label-$(date +%H%M%S).json"
        # 同秒重跑撞名时由工具以独占创建拒绝覆盖，不换名、不删旧文件
        "$py" -I -B "$root/tools/nn/accept_readback.py" \
            --evidence "$D/$evidence" \
            --label "$label" \
            --commit "$(cat "$D/frozen/$label/commit")" \
            --out "$out"
        ;;
    report)
        "$bench" -B "$h/report.py" --root "$D" --label "$label"
        ;;
    *)
        echo "source /var/tmp/nn-bcae/env, then $0 {baseline|candidate LABEL|paired LABEL|orders LABEL|resume LABEL|probe LABEL [--disable B7 --track B4]|single LABEL|ablate LABEL B1|diag LABEL [--daemon-env K=V] [--tag NAME]|scale LABEL|matrix LABEL jobs|matrix LABEL dag|accept LABEL|system LABEL|diagnostic-system LABEL|micro LABEL COMMAND [ARGS...]|selftest [LABEL]|observer LABEL {b4|order} [ARGS...]|coldstart LABEL [--rounds N] [--m2-json FILE] [--fork-increment-us N] [--order-zip FILE] [--order-zip-sha256 SHA256]|zygote-probe LABEL|zygote-test LABEL|context-timeline LABEL|urgent-floor LABEL|oneshot LABEL {smoke|abba|recovery|capacity|capacity-smoke|summary|summary-smoke|cow-{freeze,prepare,both}[-smoke]}|template-soak LABEL {smoke|screen|profile|load} ZIP SHA256 [freeze|prepare|both]|n3 LABEL [BLOCKS] [WORKERS]|readback LABEL formal/accept-<标签>.<后缀>/evidence|report LABEL|demo LABEL|recovery LABEL}"
        ;;
esac
