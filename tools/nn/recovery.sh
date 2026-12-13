#!/usr/bin/env bash
# Runs in a new delegated, offline unit. Called under the campaign lock.
set -euo pipefail
src=$(realpath -e "$1")
bin=$(realpath -e "$2")
out=$(realpath -e "$3")
mode=${4:-cold}
[[ $mode == cold || $mode == both ]] || exit 64
cd "$src"
sha256sum "$bin"/{aiosd,aios-worker,aios-model-service} tools/verify_{r67_all4_features,wal_crash_recovery}.py tools/nn/publication_watch.py FILES.sha256 > "$out/input.sha256"
systemd-run --user --wait --pipe --collect -p PrivateNetwork=yes -p Delegate=yes \
    -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 -p RuntimeMaxSec=420 \
    --working-directory="$src" --setenv=AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1 \
    --setenv=AIOS_WORKER_BIN="$bin/aios-worker" --setenv=AIOS_MODEL_SERVICE_BIN="$bin/aios-model-service" \
    "$(command -v python)" -B - "$bin" "$out" "$mode" <<'PY'
from pathlib import Path
import sys, json, subprocess
sys.path.insert(0, "benchmarks_v2")
from isolation import prepare_delegation, counters
root = prepare_delegation()
scope = root / "workers"
scope.mkdir()
(scope / "cgroup.subtree_control").write_text("+cpu +memory +pids")
bin, out = map(Path, sys.argv[1:3])
base = ["--source-root", str(Path.cwd()), "--aiosd", str(bin/"aiosd"), "--worker", str(bin/"aios-worker"),
        "--python", sys.executable, "--cgroup-root", str(scope)]
results = []
for script, extra in [
    ("verify_r67_all4_features", ["--output", str(out/"r67_features.json")]),
    ("verify_wal_crash_recovery", ["--model-service", str(bin/"aios-model-service"),
                                  "--out", str(out/"wal_crash_recovery.json")])
]:
    if script == "verify_wal_crash_recovery" and sys.argv[3] == "both":
        extra.append("--nn-oneshot")
    cmd = [sys.executable, "-B", f"tools/{script}.py", *base, *extra]
    p = subprocess.run(cmd)
    left = [d.name for d in scope.iterdir() if d.is_dir()]
    results.append({"args": cmd, "returncode": p.returncode, "leftovers": left, "resources": counters(root),
                    "limits": {n:(root/n).read_text().strip() for n in ("memory.max","cpu.max","memory.swap.max")}})
    (out / "runs.json").write_text(json.dumps(results, indent=2))
    if left:
        break
sys.exit(int(any(r["returncode"] or r["leftovers"] for r in results)))
PY
sha256sum -c --quiet "$out/input.sha256"
(cd "$out"; sha256sum *.json input.sha256 > SHA256SUMS)
