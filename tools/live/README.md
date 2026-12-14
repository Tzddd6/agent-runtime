# 真实模型实验

研究问题有两个。第一，整份上下文和按引用读取是否得到相同的可复验产物，分别消耗多少模型输入与时间。第二，当工具、共享记忆、存储和模型组成一个工作包时，原生准入账本能否正确结算真实交付。真实调用与 NN 离线验收分开，全部使用合成发布工单。

只需查看本轮结果时，可在仓库根目录运行 `python3 -B tools/check_results.py`，读取[脱敏数据](../../docs/IMPACT.md#口径与复核)。下文的完整复算命令另需受控保存的原始回执。

## 数据与核验路径

- [任务与判定](release_workload.py)生成 12 项服务、4 套策略，每项两个版本，打乱顺序。发布者逐项写入共享记忆，另一用户尝试读取应收到 403。全量组取回 16 份记录。索引组按请求里的服务名取回两个版本，再取两个版本引用的所有策略，保留顺序、旧版本、缺失引用。索引存在驱动侧。两组使用同一份原生记忆存储实现。
- 提取者通过真实模型选择最新构建和规则。严格检查数据类型和字段后，验证者用受限 worker 的 `math.calculate` 求和。审核者经共享记忆收到证据，再请求模型判断 SHIP、HOLD 或 REVIEW。第三阶段按需让批准者重新检查判定。最终结果经存储写入后逐字节回读。独立判定器在打乱记录前建立真值，要求字段和结果完全匹配。不能把提前退出计为节省模型调用。单阶段工单仍需工具、跨智能体交接、存储和独立复验，交付物为提取记录。
- [运行时入口](runtime_probe.py)启动独立 `aiosd`，通过同源 HTTP 和 CSRF 调用 `/query`。模型请求经原生预算和独立模型服务发到受限回环转发器。转发器要求临时令牌、精确匹配且单次有效的请求，固定模型、温度 0、输出上限 768、低推理强度。真实凭据只由转发器所属进程读取。不会重试、跟随跳转或执行模型给出的代码。上游 HTTP 原文不落盘，项目产物在隔离的临时目录写入回读，长期证据保留计量、校验状态和摘要。回执核对上游及内层状态、非模拟模型名、终止原因、内容摘要和实际用量。调用预留和供应方 token 分开记账。
- [在线准入实验](live_matrix.py)启动独立 [Rust 入口](../../rust/crates/aios-web/examples/live_admission.rs)，其私有 Unix 套接字仅服务一个驱动，直接调用守护进程使用的 [Ledger](../../rust/crates/aios-web/src/bin/aiosd/bundle_dispatch.rs)。[驱动](live_admission.py)校验两端进程和逐事件账本，执行实际回调。结果不等价于把策略设成所有 `/query` 请求的默认调度器。CPU 和内存按工作包申报做并发预约，调用额度不退。父 cgroup 限制整批资源，工具由独立 worker 隔离。
- [复核脚本](analyze_live.py)只读回执，分开统计完整分母和共同成功配对。节省比例用总量之比。时延取逐对差值的中位数，用整个种子重采样 10,000 次。非模型时间等于工单墙钟减去两个串行 LLM 系统调用的墙钟，包含客户端编排、校验和其他系统调用。系统调用请求字节统计 JSON 请求体，不含 HTTP 首部、响应及网络封包。

[长度对照](context_scale.py)固定问题、目标构建和策略，只增减无关服务。每个种子的 3 份索引视图须有相同的内容和请求摘要。分别报告有回执的全部输入用量、独立复验通过率、共同通过的配对成本。单阶段只复核提取任务，不能与两阶段发布工单拼接计算成功率。

## 复现

使用可信 Linux x86_64 环境和 systemd 用户级委派。NN 上只允许离线构建、协议和回归测试。在线调用使用另一台主机。先从同一套离线发布产物取出相邻的 `aiosd`、`aios-model-service`、`aios-worker` 并校验哈希。仅准入研究还需要本次新增的示例程序。

```bash
(cd rust && cargo build --release --locked --offline -p aios-web --example live_admission)
AIOS_LIVE_ADMISSION_BIN="${CARGO_TARGET_DIR:-$PWD/rust/target}/release/examples/live_admission" \
  python3 -B -m unittest discover -s tools/live -p 'test_live_admission.py'
python3 -B tools/live/test_live_probe.py
python3 -B tools/live/test_live_integrity.py
```

在线阶段用只读文件描述符传入 JSON，字段 `host` 为获授权的 HTTPS 主机名，`key` 为个人凭据。仅用于同时兼容固定 Chat Completions、用量查询和低推理强度选项的服务。禁止传入用户语料、真实项目或未经授权的地址。下列命令假设标准输入已接入受信凭据管道，环境变量仅有非秘密的路径、模式和模型名称。每次将 `$OUT` 设为尚不存在的路径。不要在已验收的源码树内写入证据。凭据管道、原始账户计量及含主机和路径的实验计划仅限本地。预检最多 4 次，paired 和 replication 各最多 40 次，scale 最多 36 次，online 最多 96 次。每阶段另有账户总费用变化 6 元的周期检查，存在计费延迟和并行用量，不能作为强制货币上限。

```bash
systemd-run --user --pipe --wait --collect -p Delegate=yes -p CPUQuota=200% \
  -p MemoryMax=1G -p MemorySwapMax=0 -p LimitCORE=0 -p UMask=0077 \
  --working-directory="$PWD" /usr/bin/python3 -B -u tools/live/campaign.py \
  --credentials-fd 0 --model "$MODEL" --phase "$PHASE" --binary "$DAEMON" \
  --scheduler "$ADMISSION" --out "$OUT"
```

已完成的回执可离线复核。正常完成两个批次时，传入两个目录。本轮按下方三段命令复核。

```bash
# 正常两批
python3 -B tools/live/analyze_live.py "$PAIRED" "$REPLICATION"
# 本轮 20 对，依次传 paired-v1、paired-rest-v1 和 replication-v1
python3 -B tools/live/analyze_live.py "$INTERRUPTED" "$RESUMED" "$REPLICATION"
python3 -B tools/live/context_scale.py "$SCALE"
python3 -B tools/live/live_matrix.py "$ONLINE"
```

本轮首个种子 8600 的全量组已记录两次请求，第二次上游返回 503。首臂的追踪检查和最终汇总缺失，38 条系统调用未对账。保留原目录且未重试，使用 `--resume-first` 指向该臂的 JSON，续跑其余 19 臂，上限 38 次。合并复核时应看到 `unchecked = [[8600, "full"]]` 和 `incomplete_sessions = ["paired-v1"]`。遇到其他中断先对账，禁止盲目重发。撤销实验只需停用独立入口，生产配置、模型选择和线下验收值均不依赖这些工具。
