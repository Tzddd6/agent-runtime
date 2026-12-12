#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
target=${1:?target dir}/release
out=${2:?output path}
args=(--extern "aios_storage=$target/libaios_storage.rlib")
for name in tempfile serde_json; do
    mapfile -t libs < <(find "$target/deps" -name "lib${name}-*.rlib")
    if [[ ${#libs[@]} -ne 1 ]]; then
        echo "expected exactly one $name dependency, found ${#libs[@]}" >&2
        exit 2
    fi
    args+=(--extern "$name=${libs[0]}")
done
rustc --edition=2021 -C opt-level=3 -C lto=thin -C codegen-units=1 -L "dependency=$target/deps" "${args[@]}" "$dir/job_scaling.rs" -o "$out"
sha256sum "$dir/job_scaling.rs" "$out"
