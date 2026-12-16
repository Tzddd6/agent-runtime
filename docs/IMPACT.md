# 调度、模型用量与共享内存实测

**固定模型时延时，Joint 2.0 按时交付最多。真实模型审核中，初版 Joint 交付最多。** NN 离线实验按工程工作包计数，本地工作站发起的 Step 调用按发布工单计数。上下文实验衡量按引用读取节省的 token 和多进程共享节省的物理内存。

## 1　NN 工程修复，八种调度策略

[八种策略](../tools/nn/native_matrix.sh)在同样的到达序列和资源上限下运行。每包串行执行 1–3 单，3 单为长包。每单下载 ZIP 并独立通过 3 个公开和 2 个隐藏用例，整包完成上下文校验和客户端回收，全部在截止前完成才计一包。

每策略共 576 包，含未准入和迟到的包。表中三个受限档各 192 包，列出各档按时数。实际调用含迟到消耗，扣除每轮 1 次准备调用。Jain 指数按三个客户的按时包数计算后取各轮均值，越接近 1 越均衡。

| 策略 | 按时 / 576 | 其中长包 | 迟到 | 调用受限 | CPU 受限 | 内存受限 | 实际调用 | Jain 指数 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Joint 2.0** | **217** | 45 | **2** | 58 | **61** | **98** | 375 | **0.938** |
| 最少调用优先 | 208 | 33 | 13 | **61** | 56 | 91 | 352 | 0.884 |
| 初版 Joint | 203 | 38 | 11 | 55 | 55 | 93 | 358 | 0.847 |
| Balanced | 194 | 54 | 5 | 56 | 53 | 85 | 359 | 0.920 |
| Adaptive | 193 | 51 | 14 | 54 | 57 | 82 | 366 | 0.904 |
| EDF | 189 | 42 | 21 | 53 | 49 | 87 | 383 | 0.884 |
| DRF | 181 | 56 | 5 | 48 | 51 | 82 | 364 | 0.924 |
| FIFO | 181 | **57** | 7 | 50 | 52 | 79 | 376 | 0.839 |

与按时数第二的最少调用优先相比，Joint 2.0 **多交付 9 包，多用 23 次调用**。按时率从 36.11% 升到 37.67%，每百次调用交付量从 59.09 降到 57.87 包。计量期 CPU 总耗时从 166.79 增至 169.32 秒，摊到每个按时包从 802 降至 780 毫秒。

- **资源差异**　CPU 和内存受限时分别多交付 5 包、7 包。调用受限时双方都用完 96 次调用，Joint 2.0 少交付 3 包。
- **交付去向**　Joint 2.0 启动 219 包，217 包按时、2 包迟到。另有 127 包受调用额度限制，230 包剩余时间不足。24 轮中有 2 轮长包按时数为零。
- **策略差异**　仅 Balanced 和 Joint 2.0 用[完成回执](JOINT2.md)修正估时和客户服务量。表中差值包含反馈机制的影响。

### 首批选择怎样影响后续安排

[决策回放](../tools/nn/joint2_mechanism.py)固定已到达任务、耗时预测和资源释放时间。在 555 次决策中，140 次有多个可启动候选，其中 65 次可对至多 6 个候选穷举安排。下图比较首次出现差异的两种首批选择。

![种子 473202 的首批选择及后续可达的预测交付量](IMPACT_DECISION.svg)

按预测计算，完整策略在 **61/65** 个状态达到可交付包数上限。只保留按紧迫度修正的成本排序为 47/65，取消按时数优先为 42/65，单独去掉长包补偿或资源定价均为 62/65。每次回放只评价当时的决策。

## 2　真实模型发布审核，四种调度策略

每策略处理 4 批合成工单，每批 6 单、最多调用 6 次。本地 Linux 工作站运行的[独立 Rust 进程](../rust/crates/aios-web/examples/live_admission.rs)分配额度，驱动经 `aiosd /query` 调用 `step-5`。工单含提取、审核、批准中的前 1–3 步，回读交付物后与预设真值比对。

**初版 Joint 按时交付 14/24 单，Joint 2.0 为 11/24 单**，双方各调用 22 次。初版多准入 1 单，Joint 2.0 另有 2 单复验失败。最少调用优先交付 10 单、调用 19 次，FIFO 交付 8 单、调用 23 次。

![第一批六个调用名额的分配与四批按时交付总数](IMPACT_JOINT.svg)

96 次提交中，45 次未准入、7 次复验失败、1 次迟到、43 次按时。86 次模型调用均有回执。按 51 次执行逐单累加，模型等待占 **288.86 / 290.83 秒（99.3%）**，并行时段按单重复计时。

缺失规则引用的工单有 6/11 次复验失败，规则齐全的有 1/40 次。缺失组只有 4 份不同语料，每批固定在 `r4`，各策略复用同一批工单。

## 3　上下文读取和共享

![左图按服务数量比较模型输入，右图按读者数量比较进程树内存](IMPACT_SCALE.svg)

**按引用读取**　 [工单驱动](../tools/live/release_workload.py)保留目标服务的全部版本及其引用的规则。图左的单阶段实验把服务数从 4 增到 36，全量读取的平均输入从 648 增至 3,189 token，按引用读取保持约 257 token。36 次调用中，两组分别通过 17/18 和 16/18 次复验。

**两阶段工单**　 各提交 20 单、调用 40 次。全量读取通过 19 单，按引用读取通过 20 单。全量组一次 HTTP 503 后停止，合计取得 79/80 张用量回执，该工单缺少 38 条系统调用的追踪快照。

共同通过的 19 对工单产物和第二阶段请求一致。输入从 26,419 降到 7,614 token，含输出的总用量从 27,689 降到 8,693 token，**减少 68.6%**（95% 区间 67.6%–69.7%），含供应方缓存输入。按引用读减全量读的端到端时延差中位数为 +404 毫秒（−321 至 +1,043 毫秒）。

**共享映射**　 图右使用完整 SDK。8 名读者持有同一份 8 MiB 数据时，从逐份复制改为传递只读句柄，整树 PSS 中位数从 166.93 降至 47.38 MiB，IPC 传输量中位数从 67,108,928 降至 2,248 字节。

**专用读写进程**　 另以已有共享映射为基线，同样使用 8 名读者和 8 MiB 数据。直接写入密封映射、精简 SDK 和专用读者同时启用后，整树 PSS 中位数从 50.93 降至 38.74 MiB，**下降 23.94%**（95% 区间 23.91%–23.98%）。两组 IPC 传输量中位数均为 2,248 字节。

## 口径与复核

在仓库根目录运行 [`python3 -B tools/check_results.py`](../tools/check_results.py) 复算七张表的计数、用量和比率。数据包括[调度矩阵](IMPACT_MEASUREMENTS.csv)、[机制回放](data/mechanism.csv)、[在线准入](data/online.csv)、[两阶段工单](data/paired.csv)、[服务数](data/services.csv)、[专用内存](data/memory.csv)和[读者数](data/readers.csv)。

- **NN 八策略配置**　[采集驱动](../tools/nn/IMPACT.md) `37238534cc`，引擎 `48b114a9f8`。每轮独立 cgroup，2 核、1 GiB、禁用交换，80 ms 回环模型，启用双预热、状态摘要与模板优化。共用一个身份，上限从默认 100 调到 121。按毫核、MiB、调用次数排列，三档包级上限依次为 2000/768/12、1000/768/32、2000/384/32。
- **配对方法**　每档每策略 2 个预热种子、8 个计量种子，每轮 24 包。按种子保持三档配对，重采样 10,000 次。相对预定对照初版 Joint，Joint 2.0 每轮多 0.583 包（95% 区间 0.292–0.917）。相对实测第二名多 0.375 包（0.083–0.625）。区间未校正多重比较。
- **运行开销**　2,933 个计量子订单中 429 为零。含准备的 3,125 次订单派发仅 3 次有多个候选，主要竞争发生在包级。Joint 2.0 与最少调用优先的包级 Rust 决策 P95 分别为 50.46 和 8.70 微秒，计时止于决策返回。
- **[真实模型](../tools/live/README.md)**　本地 Linux 工作站通过 API 调用 Step 服务。工作站上的实验进程限 2 核、1 GiB、禁用交换。温度 0，低推理强度，输出上限 768 token。独立准入程序来自 `89aeb7d7e5`，`aiosd` 与 NN 八策略使用同一二进制。准入实验每批预约 1,500 毫核、480 MiB、6 次调用。
- **NN 内存实验**　使用 `89aeb7d7e5` 的工件，每组限 1,536 MiB，禁用交换。读者全部校验完成、释放前统计发布者和所有读者的 PSS。[读者数对照](../tools/nn/context_scale.py)每档 1 个预热、5 个计量 ABBA 块。[专用部署](../tools/nn/context_gain.sh)使用 2 个预热、10 个计量 ABBA 块。

## 4　V1 回顾性同机双轮基线实测（NN，构建 `21b167f6`；非严格预注册）

> **口径纠正说明**：本节 v1 数据（`ff9d4835`）为同一实现团队、同一 NN 主机、同一构建的回顾性两次重复运行。因预注册与出数同提交合入、分臂成本依赖公式折算、缺少 `2 vCPU / 1 GiB` cgroup 包络、Suite 3 调用/Token 降幅与 Suite 4B 调度收益包含合成/模拟参数，完整审计与偏离清单见 [V1_CORRECTION_AND_LINEAGE.md](V1_CORRECTION_AND_LINEAGE.md)。以下数值按 **Tier 1（真实实测）/ Tier 2（公式折算）/ Tier 3（模拟/合成）** 诚实区分。

### 4.1 Suite 1：真实 `step-5` 增量执行图 + 6 Agent + IPC + 上下文（`run1` / `run2`）

每轮运行 128 个唯一任务（2 seeds × 2 batches × 32 tasks/batch）、3 阶段、6 个智能体、3 条并行分支、4,608 个动态图节点（含动态 `spawn_tasks` 与 `wire_into`）、10 个 AB/BA 块，以及 1,280 条持久 IPC 投递与重启断连恢复：

| 指标 | Run 1 实测 | Run 2 实测 |
| --- | --- | --- |
| 真实 `step-5` 连续运行总时长 | `3,604.03 s`（`14.7587 CNY`） | `3,373.23 s`（`15.0613 CNY`） |
| 基线 vs VIEG 准确率（全失败入分母） | `0.9974` vs `1.0000`（`+0.0026`） | `0.9922` vs `1.0000`（`+0.0078`） |
| `Step` 调用变化 | `2,697 → 1,299`（**`−51.84%`**，`95% CI: 0.4787–0.4848`） | `2,703 → 1,303`（**`−51.79%`**，`95% CI: 0.4791–0.4852`） |
| 总 Token 消耗变化 | `1,624,764 → 538,074`（**`−66.88%`**，`95% CI: 0.3308–0.3315`） | `1,625,711 → 538,348`（**`−66.89%`**，`95% CI: 0.3308–0.3316`） |
| 上下文 Token / 字节变化 | **`−66.92%`** / **`−68.35%`**（`5.09 MB → 1.61 MB`） | **`−66.94%`** / **`−68.21%`**（`5.12 MB → 1.63 MB`） |
| 可变单位成本比 / 费用降幅 | **`0.4378×`**（**`−56.22%`**；纯 API `0.3593×`） | **`0.4384×`**（**`−56.16%`**；纯 API `0.3602×`） |
| 阶段时延 `P95` 比 | **`0.8857×`**（`14,013.55 → 12,412.22 ms`） | **`0.8480×`**（`12,913.69 → 10,950.90 ms`） |
| VEC 命中 / 独立重校验 / 陈旧或重复 | `2,097` / `2,097 passed, 0 failed` / **`0`** | `2,097` / `2,097 passed, 0 failed` / **`0`** |
| IPC 消息投递 / 断连恢复 / `P95` 时延 | `1,280/1,280`（`100%`） / `100%` / **`1.984 ms`** | `1,280/1,280`（`100%`） / `100%` / **`1.857 ms`** |

### 4.2 Suite 2–4：`32` 读者零拷贝、`1,087` 次故障恢复、同信息 `8` 策略调度与隔离

- **Suite 2（`32` 读者 × 8 MiB × 10 ABBA 块，[context_scale_32.py](../tools/nn/context_scale_32.py)）**：`sealed` 零拷贝整树 PSS 为 **`52.521 MiB`**（`run1`）/ **`52.544 MiB`**（`run2`），均满足 `≤ 80–100 MiB`；对比原生 Rust 按值拷贝（`428.28 / 428.335 MiB`）与 JSON/base64 Python RPC 拷贝（`1,808.385 / 1,808.460 MiB`）分别节省 `87.7%` 与 **`97.10%` / `97.09%`**；ACL 与 SHA-256 完整性均 **100%**。
- **Suite 3（真实 `aiosd` 容错矩阵，[fault_recovery_1000.py](../tools/nn/fault_recovery_1000.py)）**：两轮均注入 **`1,087`** 次容错事件（全覆盖 `B1–B6` 与 `F1–F5`、需求变更、撤权、外部副作用、并发越权，实际观测 `AttachRunning = 20`、`RequireManual = 27`）：恢复率 **100%**（`1,087/1,087`）、已提交节点复用率 **100%**（`480/480`）、重复副作用/重复发布/陈旧结果/越权访问全 **`0`**，恢复 `P95 = 737.16 ms`（`run1`）/ `735.52 ms`（`run2`），崩溃后调用 **`−60.0%`**（Tier 3 模拟）、Token **`−61.85%`**（Tier 3 模拟）、CPU 时间 **`−40.57%` / `−42.40%`**（Tier 1 实测）。
- **Suite 4（同信息 8 策略 + 消融 + 安全探针，[schedule_and_isolation.py](../tools/nn/schedule_and_isolation.py)，`--time-scale 1.0`）**：
  - **Part A（3 档 × 8 seeds × 24 包）**：两轮中 `joint2` 均取得 **`220 / 576`** 按时交付（8 策略第 1：相对 FIFO **`+20.88%`**、相对 EDF **`+10.00%`**），迟到 **`2`**（相对 FIFO/EDF **`−75.00%`**），Jain **`0.9352`**，**`zero_long_batches = 0`**（无长包饥饿）。
  - **Part B（Tier 3 合成缓存参数）**：`full_vieg` 相比 `no_cache` 按时交付 **`+46.15%`**（`266` vs `182`）、成本 **`−47.31%`**；去掉 BudgetView 降至 `227`，去掉 Joint2 降至 `237`。
  - **Part C & Part D**：自编 `200 / 200` 负向安全/隔离探针 **100% 拒绝**（`0` 逃逸、`0` 跨租户泄漏）；默认沙箱路径在 NN 上未测得明显额外开销（`+0.32% / −0.08%`，CI 跨零）。

## 5　V2 正式预注册双轮反序实验与跨主机复现（`v2.3-prereg`）

所有 v2 实验严格在先于运行提交打标的 **`v2.3-prereg`**（`da5fe238`，[preregistration_v2.json](data/v2_formal/preregistration_v2.json)）下执行：核心 Suite 1A/1B/3A/3B/4 均运行于 `CPUQuota=200% MemoryMax=1G`（`env_meta.json` 实测 `cpu.max="200000 100000", memory.max=1073741824`）；`repeat1`（`baseline_first`）与 `repeat2`（`vieg_first`）在 NN（openEuler 24.03 LTS）执行，所有非 Step 套件并在第二台 Linux 主机（Ubuntu 7.0.0-48-generic, 20 vCPU）完成 **`host2_repro`** 跨主机复现。全部头条数字由 [`tools/verify_v2_evidence.py`](../tools/verify_v2_evidence.py) 从原始 `.jsonl` 流水重算核验。

### 5.1 Tier 1 实测：真实 `step-5`（Suite 1A / 1B / 3B）与真实 OS（Suite 2 / 3A / 4C–D）

| 套件 / 指标 | NN `repeat1`（`baseline_first`） | NN `repeat2`（`vieg_first`） | `host2_repro`（第二主机） |
| --- | --- | --- | --- |
| **Suite 1A** 128 规则任务 × 3 阶段总耗时 | `3,133.44 s`（52m 13s） | `3,215.08 s`（53m 35s） | N/A（禁止本地调 Step） |
| **Suite 1A** 真实分臂独立结算 CNY | `23.3406 → 3.4761 CNY`（**`−85.11%`**, `0.1489×`） | `22.9499 → 3.3338 CNY`（**`−85.47%`**, `0.1453×`） | N/A |
| **Suite 1A** Step 调用 / 总 Token 降幅 | **`−53.72%`** / **`−86.97%`** | **`−53.49%`** / **`−87.04%`** | N/A |
| **Suite 1A** 单次调用净压缩（Token / 字节） | **`−72.41%`** / **`−73.39%`** | **`−72.68%`** / **`−73.52%`** | N/A |
| **Suite 1A** 准确率 / `P95` 比 / `stale` | `1.0 → 1.0` / `0.7507×` / **`0`** | `0.9896 → 1.0` / `0.7234×` / **`0`** | N/A |
| **Suite 1A** 嵌入式 IPC 投递 / 断连恢复 / `P95` | `1,537/1,537` / `100%` / `2.948 ms` | `1,537/1,537` / `100%` / `3.286 ms` | N/A |
| **Suite 1B**（32 Python 代码修复 + 隔离单测） | 调用 `−27.78%`、结算 `0.3507×`、准确率 `1.0`、`8/8` epoch 失效 | 调用 `−27.93%`、结算 `0.3705×`、准确率 `1.0`、`8/8` epoch 失效 | N/A |
| **Suite 2**（32 读者 vs 原生 Rust 拷贝 PSS） | **`52.683 MiB`** vs `428.478 MiB`（**`−87.70%`**, `8.133×`） | **`52.642 MiB`** vs `428.438 MiB`（**`−87.71%`**, `8.139×`） | **`57.966 MiB`** vs `433.862 MiB`（**`−86.64%`**, `7.485×`） |
| **Suite 3A**（1,087 故障事件 / OS CPU 降幅） | `100%` 恢复、`480/480` 复用、`P95 725.6 ms`、CPU **`−41.31%`** | `100%` 恢复、`480/480` 复用、`P95 725.59 ms`、CPU **`−39.05%`** | `100%` 恢复、`480/480` 复用、`P95 728.81 ms`、CPU **`−48.78%`** |
| **Suite 3B**（24 组真实 `step-5` `SIGKILL`） | 崩溃后调用 `96→24`（**`−75.00%`**）、Token **`−87.36%`** | 崩溃后调用 `96→25`（**`−73.96%`**）、Token **`−87.71%`** | N/A |
| **Suite 4C / 4D**（300 探针 / 沙箱开销） | `300/300`（`200` 结构化+`100` 模糊）、开销 `−0.28%`（CI 跨 0） | `300/300` 拒绝、开销 `+0.24%`（CI 跨 0） | `300/300` 拒绝、开销 **`+6.65%`**（`≤10%`） |

### 5.2 Tier 2（冻结真实轨迹回放）与 Tier 3（合成到达模型）：Suite 4A / 4B 与审计记录

- **Suite 4B（Tier 2：基于冻结 Suite 1A 真实 `step-5` 轨迹 `trace.json` 的 `live_admission` 系统级消融）**：
  - NN `repeat1`：`full_vieg` 相对 `no_cache` 按时交付 **`+85.71%`**（`338` vs `182`；去掉 BudgetView 降至 `279`，去掉 Joint2 降至 `318`），成本 **`−74.58%`**；
  - NN `repeat2`：按时 **`+87.36%`**（`341` vs `182`），成本 **`−74.70%`**；
  - `host2_repro`：按时 **`+85.16%`**（`337` vs `182`），成本 **`−74.51%`**。
- **Suite 4A（Tier 3：同信息 8 策略合成模型）**：两轮 NN 与 `host2_repro` 中 `joint2` 均以 **`220 / 576`** 位居第 1（vs FIFO **`+20.88%`**、vs EDF **`+10.00%`**、迟到 **`−75.00%`**、Jain **`0.9352`**、`zero_long_batches = 0`）。
- **自动化原始流水审计诚实留痕**：`host2_repro` 全绿通过（[audit_report_host2.json](data/v2_formal/audit_report_host2.json)，`"passed": true`）；NN `repeat1` 全部 6 套件 0 失败；`repeat2/suite1a` 仅保留 1 项遥测计数复位告警（`vieg_first` 下中场 IPC WAL 重启 `aiosd` 重置了内存中的 `vec_revalidations_passed`，致重算仅读到重启后下半程 `1,172` 次，而实际 `1,179 + 1,172 = 2,351`、`revalidations_failed = 0`、`stale_or_duplicate = 0`，见 [audit_report_v2.json](data/v2_formal/audit_report_v2.json)）。

## 6　V3 能力补齐与 NN 控制环境 + 实时 DeepSeek 全量验证（`v3.0-prereg` → `v3.7-prereg`）

在先于实验冻结的预注册与同一套冻结二进制（[v3-final-build/SHA256SUMS](data/v3_formal/v3-final-build/SHA256SUMS)，NN `openEuler 24.03 LTS`，`CPUQuota=200% MemoryMax=1G`）下，已完成**两层互证**：

1. **Tier 2 控制后端全链路验证（`v3.0-prereg` `952194a0`，[preregistration_v3.json](data/v3_formal/preregistration_v3.json)）**：于 NN openEuler（`CPUQuota=200% MemoryMax=1G`）完成端到端 OS 与运行时路径实测，通过 [`tools/verify_v3_evidence.py`](../tools/verify_v3_evidence.py) 原始流水重算校验（[audit_report_v3_controlled.json](data/v3_formal/audit_report_v3_controlled.json)，`"passed": true`，证据级别 `tier2_controlled_mock_llm_real_os_nn_openeuler`）。
2. **Tier 1 实时 DeepSeek（`api.deepseek.com` / `deepseek-flash`，`/user/balance` CNY 实测扣费）NN 全量验证（[preregistration_v3_7.json](data/v3_formal/preregistration_v3_7.json)，[audit_report_v3.json](data/v3_formal/audit_report_v3.json) `"passed": true`）**：因 NN Step API Key 在服务端返回 `HTTP 403 ("API Key is disabled")`，经用户指令切换至 DeepSeek 官方 API 后在**不改任何冻结二进制、OS cgroup 包络与验收阈值**前提下完成 `nn_v3` 全部三大在线实测并经本地及 NN 全二进制重算审计通过：

- **端到端多文件多 Agent 软件工程应用 `repo_repair_app`（`v3.5-prereg` `605d14c5`，4 仓库 × 3 阶段全通过）**：`order_service`、`inventory_ledger`、`rate_gateway`、`invoice_engine` 共 `12/12` 阶段全部通过公开与隐藏 `unittest`（`aios-worker --sandbox-exec` 启用 openEuler `zip_namespace::restrict` 沙箱）及独立 ZIP 解包复验，期间 `order_service` 与 `invoice_engine` 各实测触发 `1` 次基于单测回溯的失败重试并修复；总调用 `79` 次（`HTTP 200 = 79/79`、`119,552` tokens）。Stage 1 由 `dynamic_planner` 在运行时动态派生 `3 × 4 = 12` 个补丁节点，主流程 `aios-ipc` `refs` 传递密封 `memfd` 句柄；Stage 2 局部变更命中复用未改动模块 **`12 / 12` 次（`revalidations_passed = 12`，`retries = 0`）**；Stage 3 `/api/v2/tenants/revoke-epoch` 后触发真实持久 `stale_rejected` 事件 **`20` 次**（`4` 次 `epoch_invalidated`）且无重复 `SideEffectLedger` 提交。
- **真实并发受限批量准入（`/api/v2/workflows/admit-batch`）**：`5` 个真实多文件修复工作流在 `cpu_milli=1000, memory_mib=512, calls=14` 硬约束下并发运行，`joint2` 按时交付 **`4 / 4`**（Jain **`0.8`**、`1` 个超预算拒绝、`6` 次调度推迟），同条件下 `fifo` 在 `v3.5` 曾记录为 `1 / 4`（另 `3` 个 `succeeded: false`）；后续在 Priority #1 排查中发现该 `3` 个 `fifo` `failed` 被旧版 `vieg_api.rs` 错计入 `late_count` 且受跨策略同租户共享影响，已在 `v4-arch-build` 修复 `failed_count` 分离并在 `v4.4-arch-prereg` 同刻竞争复测（`arrival_ms=0`）确认 **`joint2 = 4/4`（Jain `0.80`、`failed_count = 0`）vs `fifo = 2/4`（队头阻塞导致 `2 rejected_deadline`、Jain `0.40`、`failed_count = 0`）**。
- **经典架构定位与公平实证对照（`v4.4-arch-prereg`，`v4.2-arch-build`，`deepseek-flash` NN `CPUQuota=200% MemoryMax=1G`）**：完整对照实验、机制矩阵（`LangGraph-stock`、`LangGraph-hardened` 组合基线、`Temporal / Argo`、`K8s / Ray`、`VIEG`）、`C1–C4` 真实 `SIGKILL` 崩溃重复副作用（`C2` P95 恢复 **`1,283.29 ms`** vs `3,300.92 / 3,028.49 ms`、`0` 物理重复发布、`3/3` 运行时自治接管；`C1_uncertain` `3/3` 诚实升级 `RequireManual`）、双仓库（`order_service` + `inventory_ledger` × 3 阶段）零预热 E2E（VIEG **`6/6` 全通过且 `0` 次重试**、调用 **`22` vs `26/29`**、总 Token **`32,657` vs `36,353 / 44,119`**、实测扣费 **`0.08 vs 0.10 / 0.12 CNY`**、原生零预热 VEC 命中 **`4` 次**、`stale_rejections = 10`、`0` 沙箱违例与 `0` 胶水代码）及独立调度（含 `calls` 档 `fewest 62 > joint2 60` 负面结果）见 [CLASSIC_ARCH_COMPARISON.md](CLASSIC_ARCH_COMPARISON.md)（冻结审计脚本 [verify_v4_2_arch.py](../tools/verify_v4_2_arch.py) -> [audit_report_v4_4.json](data/v4_2_arch_comparison/audit_report_v4_4.json) **`"passed": true, "failures": []`**）。
- **在线自治恢复、默认沙箱阻断与动态撤权探针（NN openEuler 实测）**：真实 `aiosd` `SIGKILL` 后经 `AttachRunning`（`pid=3772316`）自治接纳 `.result.json` 到 `succeeded`（`attempts = 1`、`SideEffectLedger` 状态 `committed`、零人工介入）；`aios-worker --sandbox-exec` 阻断工作区外读写与 TCP 出网并放行工作区内正常测试；`/api/v2/context/revoke-lease` 回收 ACL 并立即 `SIGKILL` + 回收绑定读者 PID。
- **持久化 VEC 下的实时 DeepSeek Suite 1B（32 任务 × 3 阶段，`v3.5-prereg`，`180s` 异步结算轮询）**：调用 **`−27.78%`**（`288 → 208`）、总 Token **`−70.37%`**（`235,007 → 69,627`）、真实 CNY 扣费 **`0.25 → 0.11 CNY`（`0.44×`）**、准确率 **`1.0 vs 1.0`**、真实持久 `VecStore` **`vec_stale_rejections = 32`**（非兜底）、`stale_or_duplicate = 0`。
- **持久化 VEC 下的实时 DeepSeek Suite 1A（128 任务 × 3 阶段 × 中场 WAL 重启，`v3.7-prereg`）**：总耗时 `1,622.46s`（`27m 02s`；单臂 `200.63s vs 368.72s`）、真实 CNY 扣费 **`3.63 → 0.95 CNY`（`0.2617×`，`−73.83%`）**、调用 **`−53.69%`**（`3,088 → 1,430`）、总 Token **`−85.29%`**（`4,661,175 → 685,738`）、单次调用净压缩 Prompt Token **`−71.96%`** 与字节 **`−73.29%`**、`P95` 延迟 **`4,575.46 ms vs 5,292.77 ms`（`0.8645×`）**、准确率 **`1.0 vs 1.0`**、`stale_or_duplicate = 0`、**跨重启持久 `VecStore` 校验 `2,351 / 2,351`（`revalidations_failed = 0`，彻底修复 v2 `repeat2` 重启清零问题）**；IPC `1,537 / 1,537` 投递且断连恢复 `100%`（`P95 = 3.056 ms`）。
- **预注册演进透明留痕**：从 `v3.0-prereg` 至 `v3.7-prereg` 全部前置于实验提交并打 tag（[preregistration_v3.json](data/v3_formal/preregistration_v3.json) → [preregistration_v3_7.json](data/v3_formal/preregistration_v3_7.json)），先后记录了 Step key 禁用后切换 DeepSeek（`v3.1`）、修复 `repo_repair_app` 的 `max_tokens`→`max_new_tokens`（`v3.2`–`v3.3`）与 AST 多行签名提取（`v3.4`）、补全 `rate_gateway` 规格错误枚举（`v3.5`）及澄清 `Suite 1A` 节点中 `_context_ref` 句柄语义以消除 `deepseek-flash` 冗余思考（`v3.6`–`v3.7`），全过程所有 Rust 冻结二进制、cgroup 包络与定量验收阈值保持零修改；同时保留“受管外部副作用至多一次”“POSIX fd 绑定 PID 撤权”“自测/逃逸探针不等价全域认证”的能力边界声明。
