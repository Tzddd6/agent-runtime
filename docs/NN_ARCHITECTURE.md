# NN 架构优化路线

2026-12-13 复核，依据 `nn/takeover-20261212` 分支的 `1f6670f`。路径和命令按该分支书写。`main@db321b0` 是冻结对照的源码起点，缺少接手分支的驱动和改动。下文保留立项时的证据和方案。最新实现入口见下一节。

**下一个决策是模型调用预算的作用域。** 两项预热已接入真实订单，默认关闭。按现行单项目、单智能体、每单调用一次的协议，100 次调用包含 1 个准备单，最多只剩 99 次。即使 CPU 还有余量，110 个按时订单也已超过上限。先解决预算和验收目标的矛盾，再决定是否扩大实验。

### 2026-12-13 的实机诊断

`313516fe21` 与 `b62597e173` 的发布二进制哈希相同。后者为诊断增加了排空后的预算计数。各项仍以原门槛判定，单块结果不作正式成绩。

| 同版冷启动 → 组合预热 | 宽度 16 | 宽度 32 |
| --- | ---: | ---: |
| 每 120 单按时 | 72.5 → 99 | 72 → 99 |
| 每 120 单 429 | 47.5 → 2 | 48 → 0.5 |
| 每 120 单受理后预算失败 | 0 → 19 | 0 → 20.5 |
| 下载 P95，ms | 3,066 → 1,560 | 3,095 → 1,488 |
| 稳态整臂 CPU，ms/交付 | 476.65 → 278.66 | 480.19 → 277.68 |
| 整臂内存峰值，MiB | 114.25 → 137.27 | 115.31 → 138.91 |

每档 1 个 ABBA 块，396 个预热交付全部命中两个模板。预算失败共 79 个，不计入下载延迟但保留在分母。相对历史 R0 的 P95 描述性降幅为 48.84% / 50.40%。不可将这次对照外推到无预算拒绝的情况。每轮排空后有一个进程 PSS 不可读，订单树 PSS 未知。B4 全部 9 进程可读，51.017 → 43.057 MiB，下降 15.60%。完整记录在接手工作区 `notes/arch-20261213/analysis.md`，原始目录为 `evidence/takeover/arch-{313516fe21,b62597e173}/`。

`native_engineering.rs::plan` 把补丁任务固定给 `order_service_patcher_agent`。`sdk.rs::chat_model` 按该名称预留调用和 token。`aios-scheduler/src/drf.rs::get_or_create_agent_locked` 默认给每个智能体 100 次、200,000 token。`ModelReservation::settle` 校正 token，不退回已用的调用次数。新诊断将 `/core/status` 的代理计数、全局计数、回环服务请求、逐单终态与物理发布事件对账。无下载的失败不进入下载 P95，始终进入 120 单分母。

- 固定预算下应明确报未达标。若项目另行决定评测 120 单的纯容量，同一身份完整接收一批含准备单需至少 121 次调用。仅能另设明示配额的双臂诊断，沿用每单限额、全局上限、离线回环和相同租户。不得用新条件改写旧成绩。
- 工程改造应把预算归属、执行身份与排队身份分开。验证租户与项目边界，把调用和 token 的预留放在可持久化的准入阶段，用同一个请求键关联重试。确认未发起才回退预留，结果不明先对账。单列排队满、预算不足和已调用未完成，避免将失败后移。保留默认配额，单靠提前拒绝不会增加实际交付。
- B4 发布端直接写密封映射已省约 8 MiB。接下来量化 8 个读者的私有页及运行时依赖能否再省约 2.24 MiB。B2 的无后台校验 CPU 中位数为每批 7,530 ms，对应预算仅 400 CPU·ms，单靠调度无法覆盖。N3 原客户端 160/160 返回 200，P95 36.261 ms，仍失败。

## 当前接手分支的实验入口

在 NN 的接手仓内加载原有离线环境后，使用 `bash tools/nn/reproduce.sh <动作> <标签> [参数]`。先按第 4 节冻结干净的 `candidate`。同一标签下串行执行，每次保存新输出目录。所有实验开关缺省关闭。下表只列诊断，正式评测入口不变。

| 动作与参数 | 判断依据 |
| --- | --- |
| `zygote-test <标签>` | 真实委派必需。8 个控制协议单测、5 个 FD 单测、11 个一次性进程测试，加判题和 ZIP 冷热对照。检查实际运行数量、进程回收和命名空间，不能用无委派的跳过结果替代。 |
| `oneshot <标签> smoke` | 同一发布版依次运行冷、仅 ZIP、仅判题、组合四臂。准备单和每个验证通过订单均核对 worker 类型、判题模式、ZIP 解包、回收、命名空间和发布。准备单不计入命中数。 |
| `oneshot <标签> recovery` | 保留原功能回归。WAL 六点恢复单独启用组合模式，核对唯一发布、复用、下载、复判与 ZIP 执行身份。 |
| `oneshot <标签> abba` | 每档一次冷、组合、组合、冷。逐臂保留原始记录和 `audit.json`，整块汇总为 `diagnostic.json`，`scored=false`。分别报告稳态、包含启动和准备单的 CPU，以及排空后 PSS。 |
| `probe <标签> --track B4` 与追加 `--shared-put` | 同一 SDK 和数据，交叉检查未分段的整树 PSS。另跑 `context-timeline <标签>` 分解生成、写入、共享、释放原始字节、所有读者完成校验后的驻留。分段观测不计分。 |
| `urgent-floor <标签>` | 无后台和 PSI 的计算诊断。保留原工作、绑核与回调边界。另用 `probe <标签> --track B2` 记录有后台的同条件诊断。 |

`AIOS_NN_ONESHOT=zip|judge|both` 仅适用于有委派的工程任务。诊断驱动从当前 Python 解析可信的共享库路径，禁止通过驱动传入任意库。ZIP 仅支持 NN 已验证的命名空间策略，要求与冷路径相同的显式 Landlock ENOSYS 配置。自定义策略走冷路径。模板开闸前失败时清空并确认尝试组，回退会被诊断识别。关闭开关并重启自有实验进程即可恢复冷启动。`AIOS_NN_SHARED_PUT=1` 在创建原生上下文存储时读取，限 Linux 上至少 128 KiB 的精确 bytes 对象，每个存储最多暂存八个 FD。首次授权共享后沿用弱引用生命周期。

## 1. 从证据确定优先级

### 订单的两个比较对象

每档每臂 20 次计量，每次 120 单，另有一笔准备单不计分。表中取两次矩阵各自的候选 B 臂，按时与 429 按 120 单折算。

| 量 | R0 · 16 | R1 · 16 | R0 · 32 | R1 · 32 |
| --- | ---: | ---: | ---: | ---: |
| 按时数 | 71.55 | 77.00 | 72.10 | 76.60 |
| 429 数 | 48.45 | 43.00 | 47.90 | 43.40 |
| 下载 P95（ms） | 3,049.245 | 2,784.618 | 2,998.843 | 2,842.963 |
| 每个验证通过订单的整臂 CPU（ms） | 480.21 | 440.45 | 477.08 | 444.54 |
| 其中内部判题 worker（ms） | 180.02 | 141.77 | 178.54 | 142.88 |

- 接手目标以 R0 为参照。两档各自要达到 ≥110 按时、≤5 个 429，下载 P95 ≤R0 原始值 × 0.70，约 **2,134.47 / 2,099.19 ms**。R1 比 R0 多 5.45 / 4.50 单，P95 下降 8.68% / 5.20%，三项均未达标。按完整汇总计算，每单 CPU 降 8.28% / 6.82%。
- `benchmarks_v2/nn/order_stats.py::compare` 的 `goals.p95` 比较同一次 ABBA 的 A、B。两次 A 都是冻结 DeepOpt，R1 对自身 A 的 P95 降幅为 17.32% / 15.47%。报告时保留两列并写明各自的参照。
- NN 上两次 `plan.json` 的 A 臂二进制和独立判题器哈希相同，`order_ab.py` 哈希不同。`e5cebdb` 补了进程识别回退。两轮各自有配对，跨轮 B 对 B 是描述性差值。比如宽度 16 的 R1 配对区间 [10.80, 12.45] 属于相对 DeepOpt 多交付的单数，不能套在 5.45 上。要估计改动本身的效应，用同一驱动直接配对上一版和候选。
- `85c5a8e` 已让判题进程直接派生两套测试。O2 字节码缓存单轮开启为 72 / 72，关闭为 77 / 77，`1f6670f` 已撤回。保留为失败诊断。接手分支当前源码与 R1 标签不同，新提交要独立验证。

### 两核的时间花在哪

`order_ab.py::arm` 将客户端、回环模型、服务、worker 和外部判题器一起限在两核内。`order_stats.py` 用整臂 CPU 增量除以 `verified`，包含失败开销。以下取 R1，单位为每个验证通过订单的 CPU 毫秒。

| 成本 | 宽度 16 | 宽度 32 | 可以改变什么 |
| --- | ---: | ---: | --- |
| 外部独立判题子进程 | 142.59 | 144.05 | 原协议固定，保留两次独立解释器 |
| 内部补丁判题 worker | 141.77 | 142.88 | 复用可信初始化，每单独立执行 |
| 内部 ZIP 复验 worker | 103.16 | 104.30 | 避免每单冷启并重新导入验证环境 |
| 整臂减以上三项 | 52.94 | 53.30 | 其中 aiosd 约 42，驱动约 9，模型服务单列缺测 |

两档平均占用约 1.96 核。持续接满 8 单/秒的理想均摊预算是 `2 × 1000 / 8 = 250 ms`。若 15 秒窗口只处理 115 单，对应 `30,000 / 115 ≈ 260.87 ms`。这些是容量估算。有限批次允许尾部排空，客户端也会排队，独立复判结束晚于下载，故它们不能直接判定 120 单是否达标。

逐条读 R1 两档的 1,540 / 1,532 个通过订单，`performance.verify_evaluator` 中启动、引导和导入合计均值为 **90.64 / 91.40 ms**。计算与测试子进程另耗约 27.77 / 27.92 ms。`self_total_cpu_us` 已包含父进程各阶段，不再相加。ZIP 冷启动微测估算可省 77.52–79.38 ms。假设判题启动、引导与导入完全消除，ZIP 达到估算节省量，其他成本不变，整臂仍约 **270–276 ms/单**。实际还要付派生、隔离和控制器成本。接下来优先分解守护进程的 CPU 开销，再用双档实测判断目标是否可达。

## 2. 订单执行架构

```text
计划到达 → 持久准入 → 派发 → 回环模型
    ↓
补丁判题 → 公开与隐藏用例分进程执行 → 确认回收
    ↓
构建并暂存 ZIP → 在隔离环境解包测试 → 确认回收
    ↓
持久化发布意图 → 唯一发布与回读 → 下载最后一字节 → 外部独立 3+2 复判
```

### 先验证一次性进程的边界（旧订单 R2）

以下为整合前的历史起点。本地 `nn/takeover-r2@41bda02` 是从 `7ebb2bc` 分出的实验快照。`executor.rs` 仅给 `MathCalculate`、`TextStats` 选模板，`aiosd/sdk.rs` 的 `oneshot_zygote` 仍为 `None`。旧探针 20/20、首次工作 197.40 → 3.53 ms 只验证常驻模板的探测操作。原样跑订单无法验证 ZIP 或补丁预热。

1. 获得本次 NN 试验授权后，在当前接手代码上整合实验差异，保持默认关闭。先解决两个静态问题。快照没有更新 `FILES.sha256`，且 `zygote-test` 在源码根运行 Cargo，工作区位于 `rust/`。让测试从 `$src/rust` 启动，保留指向源码根的 Python 路径。确认当次驱动支持该动作，`zygote-probe` 与 `zygote-test` 分开记录。
2. 在 NN 做离线构建与委派 cgroup 测试。核实 `rust/crates/aios-worker/tests/zygote_oneshot.rs` 的 11 项确实执行，另查协议与 FD 单测。覆盖握手中断、只留标准描述符、身份与退出码、并发、超时、模板死亡、重复清理和零残留。跳过项记为未验证。
3. 每种角色独立使用单线程可信模板。模板只加载固定代码，直接在本次资源组内创建子进程，关闭无关 FD，应用本次隔离策略后开闸。开闸前失败须确认没有运行中的尝试才可冷启动。开闸后结果不明则回收并对账，禁止自动重放。保留模板自身的 CPU、PSS、启动时间和整个父组资源峰值。
4. 实验通过只证明已测条件下的派生和回收行为。若控制器串行等待拖住其他任务，先分开短握手和退出等待。若隔离或回收无法等价，保留原执行器，转向本节末尾不依赖预热的路线。

### 两条可单独验证的路径

| 设计项 | ZIP 复验（旧订单 R3，先做） | 补丁判题（旧订单 R4） |
| --- | --- | --- |
| 接入点 | `aios-web/src/bin/aiosd/native_engineering.rs::deliver` → `aios-worker/src/process_service.rs::verify_project_zip_measured` → `project_zip.rs::verify` | `aios-worker/src/executor.rs::PYTHON_RUNNER_SOURCE` → `aios/tool/engineering.py::run_multifile_check` → `_run_order_suites` |
| 可复用内容 | 只预载归档验证所需的可信 Python 模块。一次性子进程运行同一份 `PYTHON_VERIFY`。如果最后仍执行 `Command::new(interpreter)`，就仍在付冷启动成本。 | 预载固定引导与 `engineering` 模块。每单仍校验 AST、写独立工作区、前后比对用例哈希，公开与隐藏各进一个新子进程。 |
| 不可跨越的边界 | 只允许可信暂存归档，保留大小、成员、路径校验和真实解包测试。验证通过且已回收才记意图并发布。 | 保留冷路径的环境、资源限制、测试计数、源码摘要和错误语义。模板不得读候选文件、缓存通过结果或接触上一单状态。 |
| 如何证明命中 | 核对 `artifact.zip_worker_spawn`、`zip_worker_receipt`、实际执行模式和复验结果，统计回落原因。 | 核对 `performance.verify_worker.spawn_method`，补记判题进程执行模式，逐单核对公开、隐藏回执和 CPU。 |

下文和表中的 Rust crate 路径相对 `rust/crates/`。在 `aios-web/src/bin/aiosd/sdk.rs` 构造执行器时分别选择 ZIP、补丁判题的模板。两条路径只共享派生机制。ZIP 模板保持独立解释器的导入边界。NN 曾出现 Landlock ENOSYS，必须重新验证受支持的命名空间隔离和文件、网络探针。不能仅凭返回码认定隔离生效。

**如何判断是否继续。** 用相同输入对照全冷启动、仅预热 ZIP、仅预热判题、两者都预热。先测成功单、错误补丁、坏归档、超时、控制器死亡及发布中断。正常样本核对预期命中数、实测命中数与回落数。排除 PID、计时及机制元数据后，成功和失败的结果都要与冷路径等价。状态泄漏、重复副作用、重复发布、未确认回收立即否决该路径。目标 worker CPU 下降但整臂无改善时，查模板、重复执行、节流和锁等待，暂缓扩大样本。

**判题预载仍值得验证。** `tk-o-tools3` 的两次 G3 估算为 109.12 / 109.31 ms，超过旧计划 40 ms 筛选线，仍缺一次性派生验证。`engineering.py` 顶层已经导入 `unittest`，C6 与 C10 内容重叠，不能把 `G3_after_R1 ≈ 129 ms` 当作可兑现收益。优先用第 1 节真实订单的分段数据。

### 不依赖预热的第二条路线

- **缩小判题进程的职责。** 若预热不可用，先将判题必需的校验、可信夹具与测试执行从 `engineering.py` 的打包、演示、后端选择等依赖中拆出。保留同一份校验逻辑和公开接口，先测真实导入时间与整臂 CPU。重复订单只能复用可信静态输入，不能复用测试结论。这条路线可与冷启动直接配对。
- **把持久化和通知从逐单重复工作变成共享服务。** 先分解约 42 ms 的守护进程 CPU，按任务记录序列化字节、状态扫描次数、持久化次数、等待与通知。只有对应项占比足够才动手。若重复写占主导，按日志序号合并同一持久化域内的提交，确认同步完成再唤醒依赖，失败向整批传播。若重复读取占主导，由提交事件更新按版本索引，保留重启重建和校准。WAL 的等待毫秒不能折成 CPU 节省。
- **把订单占位与阶段执行分开。** 当前 `enqueue_with` 限总排队 32、每租户 8，`dispatch_one` 查活动槽，默认最多 4。R1 的准入排队 P95 约 1,831 / 1,881 ms。先记录各槽在等模型、占 CPU、等回收、等持久化的时间。只有出现空闲 CPU 和可运行任务并存，或足够容量下排队仍高，才试分阶段调度。保持总在途数与容量不变，分配模型、判题、发布的执行许可，等待 I/O 时归还执行许可，订单仍占原名额。按剩余截止预算、租户公平和等待年龄派发，禁止把队列转移到不可见的缓冲区。复测单租户及独立多租户防饥饿场景。

若仍未达标，交付当前成本、尚可削减的实测分量和达标缺口。不要用扩大队列、转移独立判题器、改配额或提早停止计时填补差距。

## 3. 其他三条路径

### 共享上下文 · 从发布端消除重复驻留

`paired-rc2` 的 8 读者 × 8 MiB 一次诊断为 51.951 → 51.747 MiB，降 0.393%。`system-rc3-final` 同格 40 个 AIOS 计量样本的中位数为 51.974 MiB。按前者基线估算，20% 要少 **10.39 MiB**。即使整份 8 MiB 堆拷贝都能释放，还需解释约 2.39 MiB。验收重新取配对基线。

1. **找出驻留在哪个进程。** `benchmarks_v2/arena_fanout.py::measure` 生成 Python `body`，`aios-py/src/context_store.rs::put` 接成 `Vec<u8>`，`aios-storage/src/context_store.rs::shared_arena` 把堆载荷转入密封映射并缓存弱引用。已有 memfd 共享。`del body` 和释放 Vec 不能证明对应物理页已归还内核。先用独立诊断在生成、put、share、释放、全部读者校验后分解发布者与读者的匿名、文件、共享 PSS。原采样点保持在读者校验完成且仍持有映射时。
2. **让大载荷只进入一次运行时存储。** 借用不可变 Python bytes，将数据一次写入待密封 memfd，密封后从只读映射计算摘要、去重、压缩或持久化，按原文件及目录同步、事务和 ACL 规则发布。缓存按容量、总字节及 FD 上限淘汰，读者仍校验密封位、摘要和权限。保留小对象、兼容输入和不支持 memfd 的回退实现。验证并发去重、撤权、读者晚退出、FD 耗尽、重启恢复和异常清理。
3. **按进程分解结果选择下一步。** 若逐读者私有页足够大，试精简原生消费入口，只载入接收、验证、只读映射所需依赖。若剩余主要属于基准创建载荷或解释器，单列这部分，报告实际可达降幅。禁止只给候选改分配器、强制清堆或剔除发布者。树 PSS、`memory.peak`、CPU、线上字节和延迟分开报，任一进程 PSS 不可读时标记证据不完整。

### 紧急批 · 先分离计算成本与调度延迟

B2 的 `benchmarks_v2/noise_neighbors.py` 使用独立进程池和 `aios-psi-preempt`。16 个任务从同一时刻释放，最近秩 P95 是第 16 个完成时间。`paired-rc2` 候选为 4,745.18 ms。`system-rc3-final` 中 AIOS 的 60 个 B2 计量批次，960 件无一命中，最快 580.90 ms，各批最慢件中位数 4,728.06 ms。这些数不能直接归因给 `aiosd` 调度器。

- 两个逻辑 CPU 在 200 ms 内最多提供 400 CPU·ms，16 件平均最多 **25 CPU·ms/件**，还没扣除派发和后台。诊断时保持相同校验算法、12,000 轮和绑核，记录单件及同批的进程 CPU、提交至首次运行、运行至完成和回调延迟。用同工作量、无后台的对照估计可消除的干扰。若同批必需计算量本身超预算，明确说明在此实现下单靠调度不能达标。换核、减少轮数、提前算好答案或改计时终点都不能计入原成绩。
- 在守护进程中，沿 `aiosd/sdk.rs`、`aios-scheduler/src/drf.rs` 和 `aios-cgroup/src/linux/cgroup_v2.rs` 检查优先级能否从可信策略传到实际 worker 组。可为前台预留执行许可，空闲时让后台借用，后台按等待年龄恢复。由实际积压和截止预算触发，让 PSI 只补充压力信息。记录冻结请求、内核确认、超时撤销、解冻和权重恢复，超时或控制器退出均要清理。B2 与守护进程各自验证，保留后台吞吐、Jain 指数和饥饿样本，全零命中时 Jain 未定义。
- **旧运行时 R4** 是冻结前升权。`tk-o-tools9` 的 V1、V2 分别确认 138/200、158/200，低于原计划 198/200。V3 只观察到 CPU 用量暂时不变。暂不采用这套升权策略。

### N3 · 定位客户端与服务端各自的等待

原 `tools/n3_web_stress.py` 在 rc3 的 160 读 P95 为 22.489 ms，N3、N7 仍失败。`tk-o-tools12` 在同一服务端二进制上分别测量旧 asyncio 客户端和多进程 epoll 客户端，各 12 个有效计量轮次，轮内 P95 的中位数为 34.84 / 2.98 ms。后者的 `gate_applied=false`、`scored=false`。旧客户端还执行额外检查。此对照支持继续查客户端开销，不能给 rc3 改判。

- `aios-web/src/fast_status.rs` 已从不可变快照发送预编码响应。诊断时保留原请求、并发、建连前至 EOF 和最近秩算法。对齐同一请求的客户端启动、连接、写完、收到 EOF 与服务器 accept、读完、写完时刻，记录快路径命中、回退和排队。校验采样开销，不做分位数相减。
- 若服务端写出时间很短、客户端收到 EOF 很晚，优先复核测量实现。若服务端确有长尾，按证据处理事件循环积压或部分写阻塞，验证分片请求、慢读、快照一致性及新鲜度。仅当后台刷新确实阻塞读路径时再动快照生成。禁止裁掉响应字段、改变连接语义或返回过期结果。
- 获准更换客户端后另立协议版本，同一二进制先跑双客户端，再以新协议重跑完整门禁并保留旧记录。只将同客户端、同协议下的变化归因给系统。

## 4. 在 NN 验证的顺序

1. 在本地从 `NN-takeover-20261212/` 用 `bin/nn-run status` 核对接手分支、后台任务、锁和磁盘。用 `bin/nn-ro` 只读检查。用 `ssh -o BatchMode=yes -o StrictHostKeyChecking=yes NN` 登录，核对预先固定的主机密钥与系统指纹。重装后重新核实。开发账户 `aiosqa`，`D=/var/tmp/nn-bcae`，工作目录 `$D/repo-takeover`，保护原仓 `$D/repo` 与 `$D/frozen` 中的已有标签。先核对台账和授权范围。
2. 新机制与测量改动分提交。检查分支差异、更新 `FILES.sha256`，干净提交后冻结新标签。`tools/nn/manifest.py` 从 Git 索引取文件列表，先暂存属于本次的文件，再生成清单并检查差异。实验使用同一驱动和同一判题器，冻结源码、依赖、机器、cgroup、开关及二进制哈希。
3. 获准的实验先做 `candidate` 构建与专用测试，再做 `single`、故障恢复和单项消融。`tools/nn/reproduce.sh` 现有 `ablate` 只认 A1–A6、B1–B8。新开关需先贯通启动配置、驱动、回执及测试。订单实验只在真实路径命中后开展。没有命中时，记录为接入失败。
4. 要做直接配对，使用 `benchmarks_v2/nn/order_matrix.py run` 显式指定 `--baseline`、`--base-source`、`--candidate`、`--candidate-source` 和全新 `--out`，并纳入同一串行锁和输入校验。现有 `reproduce.sh orders` 固定 A 为 DeepOpt。要直接估计相对接手版本的效果，将 A 设为已核验的 R0 源码和工件，另外保留 DeepOpt 对照。一个 ABBA 块仅作诊断，标准矩阵每档至少 10 个计量块，不能由单块替代。保留 `complete.json`、失败尝试、逐单记录、ZIP、发布观察和区间。
5. 最后串行检查独立复判、六个中断窗口、SDK、压力与长稳，干净树验收。`accept_readback.py` 的 `n3_only` 和诊断 `developer_measurement` 都不能代替 N7。正式 B1–B6 用同次通过的工件，包含真实 LangGraph、AutoGen、Ray、Docker 和 Direct asyncio 对照。回退用单项关闭或恢复上一可验证版本，保留对照与失败标签。

## 5. 证据索引

以下本地路径相对 `NN-takeover-20261212/evidence/`。除矩阵和门禁记录外，单轮、微测、并排客户端及历史系统运行均为诊断。表中内容不会自动更新。

| 问题 | 复核位置 |
| --- | --- |
| R0 / R1 | `takeover/tk-o-measure5/r0-summary.json`（`b416c1d`）和 `takeover/tk-o-p2/r1-summary.json`（`85c5a8e`）。已对照 NN 原文件 SHA-256。NN 原目录为 `$D/formal/orders-<标签>/`，查 `plan.json`、`summary.json` 和每块的 `attempt-*/complete.json`。 |
| O2、派生及冷启 | `takeover/tk-o-pycache10/{single,ablate-d5}/`、`takeover/tk-o-tools2/zygote/summary.json`、`takeover/tk-o-tools3/coldstart-{1,2}/results.json` 的 `formulas` |
| 急件和 PSS | `paired-rc2/{baseline,candidate}-runs.jsonl`，`system-rc3-final/runs.jsonl` 中 `warmup=false` 且 `arm=aios`，`takeover/tk-o-tools9/micro-freezer/run/result.json` |
| N3 与 N7 | `plan-orders-accept-rc3/N3/n3_web_stress.json`、`plan-orders-accept-rc3/N7/final_summary.json`、`takeover/tk-o-tools12/n3-side-by-side/summary.json` |
| 两种 R4 的历史筛选条件 | 工作区 `notes/plan-orders/plan.md` 的 M3、`notes/plan-runtime/plan.md` 的 M2，均相对 `NN-takeover-20261212/`。旧计划中的编号、阈值和命令只作溯源。 |

### 复算 R1 的启动成本

在有权只读访问 NN 证据的环境中运行。以下代码只读两档计量块的 B 臂，核对逐单文件哈希、完整请求数和通过数。它不启动服务，也不重跑判题。

```python
from hashlib import sha256
import json
from pathlib import Path
from statistics import fmean

root = Path("/var/tmp/nn-bcae/formal/orders-tk-o-p2")
summary = json.loads((root / "summary.json").read_bytes())
assert summary["all_blocks_complete"]
for width in ("16", "32"):
    result = summary["widths"][width]
    totals = []
    attempts = 0
    for i in range(result["measured_blocks"]):
        block = root / f"w{width}/measure-{i:02d}"
        seal, = block.glob("attempt-*/complete.json")
        hashes = json.loads(seal.read_bytes())
        for arm in ("1-B", "2-B"):
            key = f"{arm}/rows.jsonl"
            data = (seal.parent / key).read_bytes()
            assert sha256(data).hexdigest() == hashes[key]
            rows = [json.loads(line) for line in data.splitlines()]
            assert sorted(row["index"] for row in rows) == list(range(120))
            attempts += len(rows)
            for row in rows:
                if row["verified"]:
                    t = row["performance"]["verify_evaluator"]
                    totals.append(sum(t[k] for k in (
                        "launch_cpu_us", "bootstrap_cpu_us", "engine_import_cpu_us"
                    )) / 1000)
    assert attempts == result["arms"]["B"]["attempts"] == 2400
    assert len(totals) == result["arms"]["B"]["verified"]
    print(width, len(totals), round(fmean(totals), 2))
```
