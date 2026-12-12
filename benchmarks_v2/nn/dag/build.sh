#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
target=${1:?target dir}/release
out=${2:?output path}
args=()
for name in aios_scheduler aios_workflow; do
    args+=(--extern "$name=$target/lib${name}.rlib")
done
for name in tokio serde_json; do
    mapfile -t libs < <(find "$target/deps" -name "lib${name}-*.rlib")
    if [[ ${#libs[@]} -ne 1 ]]; then
        echo "expected exactly one $name dependency, found ${#libs[@]}" >&2
        exit 2
    fi
    args+=(--extern "$name=${libs[0]}")
done
rustc --edition=2021 -C opt-level=3 -C lto=thin -C codegen-units=1 -L "dependency=$target/deps" "${args[@]}" "$dir/dag_scaling.rs" -o "$out"
sha256sum "$dir/dag_scaling.rs" "$out"
