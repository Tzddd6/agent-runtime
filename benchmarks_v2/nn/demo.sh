#!/usr/bin/env bash
# Run as the unprivileged benchmark user with the Python 3.12 environment activated.
# Usage: bash benchmarks_v2/nn/demo.sh NEW_OUTPUT CANDIDATE_ARTIFACT_DIR [BASELINE_ARTIFACT_DIR BASELINE_SOURCE]
set -euo pipefail
if [[ $# != 2 && $# != 4 ]]; then
    echo "Usage: $0 NEW_OUTPUT CANDIDATE_ARTIFACT_DIR [BASELINE_ARTIFACT_DIR BASELINE_SOURCE]" >&2
    exit 2
fi
root=$(cd "$(dirname "$0")/../.." && pwd -P)
artifacts=$(realpath -e "$2")
py=$(command -v python)
mkdir -- "$1"
out=$(realpath -e "$1")
if [[ $# == 4 ]]; then
    baseline=$(realpath -e "$3")
    source_a=$(realpath -e "$4")
fi
cd "$root"
nn=benchmarks_v2/nn
service=(systemd-run --user --pipe --wait --collect -p PrivateNetwork=yes -p Delegate=yes
         -p RuntimeMaxSec=180 --working-directory="$root")
echo '现场单轮演示，仅作诊断。所有服务位于独立网络命名空间内。'
run_orders() {
    local tag=$1 binaries=$2 sources=$3
    "$py" -B "$nn/order_ab.py" single --width 16 --binary "$binaries/aiosd" \
        --source "$sources" --out "$out/$tag"
    "$py" -B "$nn/order_matrix.py" summarize --out "$out/$tag" >"$out/$tag/metrics.log"
    "$py" -B - "$out/$tag/summary.json" "$tag" <<'PY'
import json,sys
r = json.load(open(sys.argv[1]))['summary']
tail = r['distributions']['e2e_ms']['p95']
latency = f"{tail:.2f} ms" if tail is not None else "无 ZIP"
print(f"{sys.argv[2]} 按时通过 {r['on_time']}/{r['attempts']}，"
      f"含判题按时 {r['strict']}，429 共 {r['http_429']} 次，下载 P95 {latency}。")
PY
}
echo '1 / 3   每秒 8 单，16 并发，4 秒截止，2 核、1 GiB，每份 ZIP 单独判题。'
if [[ $# == 4 ]]; then run_orders baseline "$baseline" "$source_a"; fi
run_orders candidate "$artifacts" "$root"

echo '2 / 3   两个后台负载与 16 个急件共享两核，观察 PSI 触发、确认与恢复。'
# Native SDK may be named either as a deployment artifact or Cargo's cdylib.
shim=$(mktemp -d "$out/sdk.XXXXXX")
trap 'unlink "$shim/_aios_native.so" 2>/dev/null || true; rmdir "$shim"' EXIT
native="$artifacts/_aios_native.so"
[[ -f "$native" ]] || native="$artifacts/lib_aios_native.so"
ln -s "$native" "$shim/_aios_native.so"
ln -s "$artifacts/aios-psi-preempt" "$shim/aios-psi-preempt"
trap 'unlink "$shim/aios-psi-preempt"; unlink "$shim/_aios_native.so"; rmdir "$shim"' EXIT
"${service[@]}" "$py" -B - "$shim" "$out" <<'PY'
import json, math, sys
from pathlib import Path
from types import SimpleNamespace
root = Path.cwd()
sys.path.insert(0, str(root / "benchmarks_v2"))
from run_all import prepare_delegation, sample
out = Path(sys.argv[2])
args = SimpleNamespace(source=root, artifacts=Path(sys.argv[1]), context_transport="sealed-arena",
                       v3=True, v0_compat=False, scratch=out, timeout=120,
                       memory_mib=1536, pids_max=768, docker_image="")
result = sample(prepare_delegation(), "demo-urgent", "B2",
                dict(urgent=16, background=2, slo_ms=200), "aios", args)
(out / "urgent.json").write_text(json.dumps(result, indent=2))
if result["status"] != "measured":
    raise RuntimeError("急件采集失败，详情见 urgent.json")
latencies = sorted(result["urgent_completion_ns"].values())
tail = latencies[math.ceil(.95 * len(latencies)) - 1] / 1e6
print(f"急件 200 ms 内完成 {result['urgent_slo_hits']}/{result['urgent_slo_jobs']}，"
      f"P95 {tail:.2f} ms，后台吞吐 {result['background_throughput']:.2f}/s。")
print(f"PSI 触发 {result['psi_trigger_events']}，已确认冻结 {result['psi_freeze_events']}，"
      f"确认超时 {result['psi_freeze_ack_timeouts']}，恢复 {result['psi_restore_events']}。")
if result["psi_freeze_events"] == 0:
    print("本轮没有已确认的抢占。")
PY

echo '3 / 3   在第二轮验证后注入中断，终止原服务，重新启动并复用检查点。'
"${service[@]}" -p CPUQuota=200% -p MemoryMax=1G -p MemorySwapMax=0 \
    --setenv=AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1 \
    "$py" -B "$nn/order_resume.py" "$artifacts" "$out/recovery"
echo "原始记录与最终订单 ZIP 保存在 $out"
