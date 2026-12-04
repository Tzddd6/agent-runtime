#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
source_files=$PWD
artifacts=${DZH_BUILD_ARTIFACTS:-$PWD}
mkdir -p -- "$artifacts"
artifacts=$(cd -- "$artifacts" && pwd)
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$artifacts/target}"
mkdir -p -- "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR=$(cd -- "$CARGO_TARGET_DIR" && pwd)

if [[ $# -gt 1 ]]; then
    printf 'Usage: %s [frozen DZH baseline directory]\n' "$0" >&2
    exit 2
fi
if [[ $# -eq 0 ]]; then
    (cd "$source_files/native" && cargo build -j 2 --locked --release --example swe_tool)
else
    baseline=$(cd -- "$1" && pwd)
    source_root="$baseline/source/rust"
    work="$artifacts/build-workspace"
    if [[ ! -d "$work" ]]; then
        cp -a --reflink=auto "$source_root" "$work"
    fi
    sha256sum "$source_root/Cargo.lock" "$work/Cargo.lock"
    for module in swe_tool segment_store segment_policy workflow_coordinator; do
        install -D -m 0644 "$source_files/$module.rs" "$work/crates/aios-scheduler/examples/$module.rs"
    done
    export PATH="$baseline/toolchain/bin:$PATH"
    export CARGO_HOME="${CARGO_HOME:-$artifacts/cargo-home}" CARGO_NET_OFFLINE=true
    (cd "$work" && cargo build -j 2 --offline --locked --release -p aios-scheduler --example swe_tool)
fi
sha256sum "$source_files"/{swe_tool,segment_store,segment_policy,workflow_coordinator}.rs \
    "$CARGO_TARGET_DIR/release/examples/swe_tool" dzh-docker
