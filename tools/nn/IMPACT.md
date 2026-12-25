# 测试机专项基准

复核已归档的结果可直接运行[离线复核命令](../../experiments/README.md)，无需配置采集主机。

以下命令用于重新采集[调度、B4 和读者数实验](../../docs/IMPACT.md)。测试账号需具备 Python 3.12、离线依赖、用户级 systemd 和已委派的 cgroup v2 子树。[真实模型实验](../live/README.md)单独运行。

## 在干净检出上复跑

先将 `VIEG_DATA_DIR` 设为实验工作目录的绝对路径，其中须有原实验环境配置 `env`、基准解释器和 `diagnostic/`。从已提交且清单完整的仓库根目录执行整个 Bash 块。[candidate](reproduce.sh) 自行取得并释放 `diagnostic/probe.lock`。后续命令重新取同一把锁，竞争时退出 75。单独运行 [context_gain.sh](context_gain.sh) 时让它自行加锁，移除 `NN_CONTEXT_LOCKED=1`。

```bash
(
set -e
source "${VIEG_DATA_DIR:?请先指定实验工作目录}/env"
set -uo pipefail
export D="$VIEG_DATA_DIR" CARGO_NET_OFFLINE=true PYTHONDONTWRITEBYTECODE=1
label="impact-$(date -u +%Y%m%dT%H%M%S)-$$"
F="$D/frozen/$label"
export CARGO_TARGET_DIR="$D/build/$label"
bench=${NN_BENCH_PYTHON:-$D/.bench-venv/bin/python}
test -x "$bench" && test ! -e "$F" && test ! -e "$CARGO_TARGET_DIR" || exit 1
bash tools/nn/reproduce.sh candidate "$label"

exec 9>"$D/diagnostic/probe.lock"
flock -n 9 || exit 75
test "$(cat "$F/commit")" = "$(git rev-parse HEAD)"
sha256sum -c --quiet "$F/source.sha256"
out=$(mktemp -d "$D/diagnostic/$label.XXXXXX")
echo "$out"

python3 -B tools/nn/test_joint2_audit.py
bash tools/nn/native_matrix.sh "$F" "$out/matrix" joint2-all 473200
python3 -B tools/nn/joint2_audit.py "$out/matrix" --all-policies > "$out/analysis.json"
TMPDIR=/tmp python3 -B tools/nn/joint2_mechanism.py "$out/matrix" --all-policies > "$out/mechanism.json"

(cd rust && PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked \
  --bin aios-context-reader --example context_sdk)
(cd "$F/src" && sha256sum -c --quiet ../source.sha256)
(cd "$F" && sha256sum -c --quiet binaries.sha256)
(cd "$F/artifacts" && sha256sum -c --quiet SHA256SUMS)
sha256sum "$CARGO_TARGET_DIR/release/"{aios-context-reader,examples/libcontext_sdk.so} > "$out/context.sha256"
python3 -B tools/nn/test_context_gain.py
for phase in screen load; do
  NN_CONTEXT_LOCKED=1 bash tools/nn/context_gain.sh "$label" "$phase" | tee "$out/$phase.log"
  (cd "$(head -n 1 "$out/$phase.log")" && sha256sum -c --quiet RESULTS.sha256)
done
systemd-run --user --wait --pipe --collect -p Delegate=yes --working-directory="$F/src" \
  --setenv="LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" --setenv=PYTHONDONTWRITEBYTECODE=1 \
  "$bench" -I -B "$F/src/tools/nn/context_scale.py" --source "$F/src" \
  --artifacts "$F/artifacts" --out "$out/scale"
(cd "$out/scale" && sha256sum runs.jsonl plan.json summary.json summary.csv > RESULTS.sha256)
sha256sum -c --quiet "$out/context.sha256"
)
```

`matrix` 由驱动新建。筛选和负载目录各在 `$D/diagnostic` 下单独生成，路径见 `screen.log`、`load.log` 首行。中断保留原目录。复跑会从新标签构建全部工件，单独记录结果。

## 归档数据校验索引

<details>
<summary>2026-12-14 采集版本与 SHA-256</summary>

| 实验 | 冻结输入和核对位置 |
| --- | --- |
| [八策略](native_matrix.sh) | 采集驱动 `37238534cc`，复用 `48b114a9f8` 的引擎。矩阵 `binaries.sha256` 中 `bin/aiosd` 的 SHA-256 为 `f37ff68ef157f5ff1fa771517ebe428899aa3329f851d6627d8abc156f559825`。`RESULTS.sha256` 自身的 SHA-256 为 `e8a34c2e4aed2dbf765a0d96a766fb70e75e83a3866c44cab3be373fac886d9f`。 |
| [B4](context_gain.py) 和[读者数](context_scale.py) | 冻结版本 `89aeb7d7e5`。两份 `plan.json` 中的源码清单、完整 SDK 和 worker 摘要应一致。读者数脚本单独封存，SHA-256 为 `47fd2c3802beb6c9bbc94f4e4a28ae5c86938d96bd247f18621aeee6696fdb5d`。 |

</details>

### 调度计量

每种策略覆盖三档资源上限，每档 8 个计量种子，每个种子 24 个工作包。分母包含未启动和迟到的任务。效率按总量之比计算，字段定义见[统计脚本](joint2_audit.py)。

| 项目 | 计量范围 |
| --- | --- |
| 种子 | 473200–473201 用于预热，473202–473209 用于计量 |
| 模型额度 | 每组准备调用 1 次，计入同一身份的 121 次上限。三档包级额度依次为 12、32、32 次 |
| `spent`、`tokens` | 包含迟到任务，扣除准备阶段。`spent_with_prep` 包含准备调用 |
| `components` | 按时包内的订单数。迟到调用数为 `spent - components` |
| `cpu_ms` | 计量期 CPU 时间差。`cpu_through_post_ms` 还包含启动、准备和服务退出 |

### 机制回放

[九项消融](joint2_mechanism.py)逐事件核对原决策。固定已到达任务、预测耗时和在途释放时间，对候选不超过 6 个的竞争状态穷举后续安排，允许主动等待。不同状态的预测差额不能相加为实际交付量。

### 内存和传输

固定 8 MiB，每臂独立 cgroup，1,536 MiB、禁用交换、最多 768 个任务。读者全部校验后、释放前采集发布者与全部读者的 PSS。`ipc_wire_bytes` 含应用协议帧，排除内核附加开销。它与 PSS、cgroup 峰值分列。

- `screen` 每对 1 个 ABBA 块，仅查路径。`load` 每对 2 个预热、10 个计量 ABBA 块，每臂 20 次。只用 `summary.json` 的 `pairs.b4` 判断 20% 目标，按块重采样 5,000 次。两臂均用共享映射，组合臂启用直接写入、专用 SDK 和读者。撤掉专用入口与 `AIOS_NN_SHARED_PUT` 即回退。
- `pairs.transport` 和 `scale` 均用完整 SDK 与 worker，关闭直接写入，对比逐个复制和共享句柄。`scale` 自动遍历 1、2、4、8 名读者，每档 1 个预热、5 个计量 ABBA 块，每臂 10 次，共 96 条记录。按 `summary.csv` 查中位数，单独报告。
