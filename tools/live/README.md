# 在线实验驱动与复核

设计开发报告第 6 章的系统测量使用 Step，应用批量与架构对照使用 DeepSeek。以下保留早期发布工单的操作方法，正式实验数据见[论文图表索引](../../REPORT.md)。重跑在线实验可能产生费用。

用合成发布工单比较全量读取和按引用读取的产物、模型用量与耗时，并核对工作包从准入到交付的资源结算。Step 真实模型实验只在 NN 上运行：实验驱动和 `aiosd` 在 NN 上执行，通过 API 请求 Step 服务端推理；离线 80ms 回环赛道不用于模型实验。预检、配对、续跑、复测、服务数对照和在线准入共六次运行。

在仓库根目录运行 `python3 -B tools/check_results.py` 可复核[脱敏数据](../../docs/IMPACT.md#口径与复核)。下文的完整复算需原始回执。

## 工单与判定

1. **生成数据**　[任务与判定](release_workload.py)为 12 项服务、4 套策略各生成两个版本。打乱顺序前建立真值。发布者写入共享记忆，另一用户读取应返回 403。
2. **构造输入**　两组共用原生记忆存储。全量组读取 16 份记录。索引组由驱动按服务名取回两个版本及它们引用的所有可用策略，保留原顺序、旧版本和缺失引用。
3. **逐阶段执行**　模型提取最新构建和规则。校验类型和字段后，验证者用受限 worker 的 `math.calculate` 求和。审核者通过共享记忆接收证据，请模型判断 SHIP、HOLD 或 REVIEW。三阶段工单还由批准者复核。
4. **验收产物**　写入存储后逐字节回读，独立判定器要求字段和结果与真值完全匹配。单阶段工单交付提取记录，仍经过工具、跨智能体交接、存储和复验。提前退出单列，按共同通过的工单计算节省比例。

[长度对照](context_scale.py)固定问题、目标构建与策略，只改变无关服务数。每个种子的 3 份索引视图须有相同内容和请求摘要。单阶段提取与两阶段发布分开统计，各报有回执的输入用量、复验通过率和共同通过的配对成本。

## 执行与计量

- **模型请求**　[运行时入口](runtime_probe.py)启动独立 `aiosd`，通过同源 HTTP 和 CSRF 调用 `/query`。请求经原生预算检查和模型服务到达回环转发器。转发器用临时令牌，只接受精确匹配的一次性请求。固定模型、温度 0、输出上限 768、低推理强度。禁用重试、跳转和模型代码执行。
- **回执**　仅转发器进程读取真实凭据。上游 HTTP 原文不落盘，产物在隔离临时目录写入回读，长期保存计量、校验状态与摘要。核对内外层状态、非模拟模型名、终止原因、内容摘要和实际用量。调用预留与供应方 token 分开记账。
- **工作包准入**　[在线实验](live_matrix.py)启动[独立 Rust 进程](../../rust/crates/aios-web/examples/live_admission.rs)，复用守护进程的 [Ledger](../../rust/crates/aios-web/src/bin/aiosd/bundle_dispatch.rs)。私有 Unix 套接字仅供一个[驱动](live_admission.py)连接。驱动校验两端进程与逐事件账本，执行回调。仅实验工单走此入口，常规 `/query` 调度不变。按申报量预约 CPU 和内存，调用额度不退。父 cgroup 限制整批资源，工具由独立 worker 隔离。
- **配对统计**　[复核脚本](analyze_live.py)只读回执，分别统计完整分母与共同通过的配对。节省比例按总量之比计算，时延取逐对差值的中位数，按种子整体重采样 10,000 次。工单墙钟减去两次串行 LLM 系统调用的墙钟，余下为客户端编排、校验等非模型时间。请求字节只计 JSON 请求体。

## 复现

在 Linux 实验机上使用已获 systemd 用户级委派的测试账号。将同版 `aiosd`、`aios-model-service`、`aios-worker` 放在同一目录并核对哈希。准入实验另需 `live_admission`。

```bash
(cd rust && cargo build --release --locked --offline -p aios-web --example live_admission)
AIOS_LIVE_ADMISSION_BIN="${CARGO_TARGET_DIR:-$PWD/rust/target}/release/examples/live_admission" \
  python3 -B -m unittest discover -s tools/live -p 'test_live_admission.py'
python3 -B tools/live/test_live_probe.py
python3 -B tools/live/test_live_integrity.py
```

### 在线调用

- 标准输入接可信只读凭据管道。JSON 的 `host` 为已授权 HTTPS 主机名，`key` 为个人凭据。服务须支持指定的 Chat Completions 接口、用量查询和低推理强度选项。只用合成数据，禁止传入用户语料、真实项目或未授权地址。
- 环境变量仅存非敏感路径、模式和模型名。`$OUT` 每次指向验收源码树外尚不存在的路径。凭据管道、原始账户计量及含主机和路径的计划仅限本地。
- 各阶段调用上限为 `preflight` 4 次、`paired` 和 `replication` 各 40 次、`scale` 36 次、`online` 96 次。每阶段定期检查账户总费用增量，阈值 6 元。计费延迟和并行用量会影响读数，实际费用可能超过阈值。

```bash
systemd-run --user --pipe --wait --collect -p Delegate=yes -p CPUQuota=200% \
  -p MemoryMax=1G -p MemorySwapMax=0 -p LimitCORE=0 -p UMask=0077 \
  --working-directory="$PWD" /usr/bin/python3 -B -u tools/live/campaign.py \
  --credentials-fd 0 --model "$MODEL" --phase "$PHASE" --binary "$DAEMON" \
  --scheduler "$ADMISSION" --out "$OUT"
```

### 离线复核

两批正常完成时传两个目录。本轮首批曾中断，按下方第二条命令传三个目录。

```bash
# 正常两批
python3 -B tools/live/analyze_live.py "$PAIRED" "$REPLICATION"
# 本轮 20 对，依次传 paired-v1、paired-rest-v1 和 replication-v1
python3 -B tools/live/analyze_live.py "$INTERRUPTED" "$RESUMED" "$REPLICATION"
python3 -B tools/live/context_scale.py "$SCALE"
python3 -B tools/live/live_matrix.py "$ONLINE"
```

种子 8600 的全量组已发两次请求，第二次上游返回 503。首臂缺追踪检查和最终汇总，38 条系统调用未对账。保留原目录，用 `--resume-first` 指向首臂 JSON，跳过该臂，续跑其余 19 臂，最多 38 次。合并复核应显示 `unchecked = [[8600, "full"]]` 和 `incomplete_sessions = ["paired-v1"]`。其他中断先对账，禁止盲目重发。停用独立入口即可结束实验，生产配置和模型选择保持原样。
