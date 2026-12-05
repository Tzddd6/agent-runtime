# AIOS Agent Runtime：面向多智能体的操作系统级执行时

> **赛事**：2026 年全国大学生计算机系统能力大赛—操作系统设计赛—中西部与华南区域赛—功能挑战赛道｜A 级赛题：面向多智能体的操作系统级执行时（Agent Runtime）
>
> **证据绑定**：本报告的全部验收与性能数值由 `docs/render_report_metrics.py` 从官方目标平台的验收与基准证据自动绑定；占位符无法解析、证据不属于官方目标平台、或 AIOS 臂在任一计划组缺失，即拒绝渲染，对照臂未完成的组不给出其读数并如实披露原因；开发机证据只用于第 4.3 节的内核能力对照（非验收证据）。官方目标平台 `tianhuoyun`；基准为验收主机上的**诊断运行**（构建 `a7ebe9380d7a`，非验收提交 `79f803037ec8`，第 4.2 节）｜主机 `C202612042310037`｜内核 `6.6.0-28.0.0.34.oe2403.x86_64`｜发行版 `openEuler 24.03 (LTS)`｜验收结论 `FAILED`，唯一未过项为 N3 读时延门禁（第 4.2 节）｜内核能力门禁 `5` / `6` 项通过（Landlock `FAIL`，`unsupported_enosys`）。

## 摘要

现有的多智能体系统把 Agent 实现为应用框架里的协程、线程或对象。内核看不到“谁在持有资源”，统一调度、上下文复用、故障隔离与系统级控制便只能在应用层被模拟，而应用层给不出硬保证。我们把这一缺口定义为**身份问题**而非功能问题，并提出「AI OS 居民证」抽象：每个 Agent 拥有内核可寻址的身份（Agent 控制块绑定 cgroup v2 实体）、明确的权利（多维资源配额与调度优先级）和对应的义务（受限沙箱、可被暂停与回收）。其骨架由五个真实内核机制构成：以 `clone3(CLONE_INTO_CGROUP)` 原子入组的纵深沙箱执行体、基于 `cgroup.freeze` 并校验内核回执的真·暂停、PSI 压力闭环可抢占调度、密封 `memfd` 零拷贝共享上下文及其 `SCM_RIGHTS` 跨进程传递，以及以 WAL 租约核对实现确定性裁决的可恢复动态 DAG。系统由 12 个 Rust crate 组成，以 `aiosd` 加薄的原生 Python SDK（`_aios_native`）为唯一主路径，全程离线可复现构建。

我们在官方目标平台的验收主机上对标 LangGraph、AutoGen、Ray、Docker 与直接 `asyncio` 五类真实基线：每个样本独立子进程、独立 cgroup v2 叶子、事件推送计时，交叉 ABBA 配对重复，覆盖六条赛道。本次基准是验收之前完成的一次诊断运行（3,504 条原始样本），不是正式认证测量，身份与范围见第 4.2 节。核心成绩如下；比值一律定义为“对照臂 / AIOS”，大于 1 表示 AIOS 占优。

- **沙箱密度与启停（B1）**：32 个常驻隔离执行体下，冷就绪 P95 为 AIOS 46.28 ms、Docker 2196.42 ms，比值 47.5×；单参与者被 `SIGKILL` 后至替代者完成首个已验证工作的 P95 为 AIOS 2.53 ms、Docker 354.90 ms、裸 Python 子进程 32.39 ms。

- **对照臂未完成的如实披露（B1）**：AIOS 臂在 B1 的全部 18 个计划组完整计量；Docker 在 N=128 的 1 个组（20 次失败运行）记录到 `pids.max` 触顶；Ray 自 N≥32 起 3 个组（60 次失败运行）每次均记录到内存上限 OOM 击杀或 `pids.max` 触顶事件，对比取其最高的完整组。

- **噪声邻居公平性（B2）**：2 个后台负载挤占、SLO 阈值 200 ms 时，16 个急件的完成时延 P95 为 AIOS 399.23 ms、LangGraph 306.23 ms、AutoGen 300.40 ms、直接 `asyncio` 304.66 ms；AIOS 的四租户 SLO 公平指数（Jain）中位数 0.979。
- **故障隔离与零重放恢复（B3）**：本次评测所用构建在协调者被 `SIGKILL` 后未能完成恢复：故障类 F5 下 AIOS 恢复后的健康分支完成率中位数仅为 0.0%（该组不给出时延与配对统计）；同一故障下对照臂为 LangGraph 100.0%、AutoGen 100.0%、Ray 100.0%。同一主机上对验收提交 `79f803037ec8` 的 `F5` 配对复测（12 条样本，单轮、非完整 ABBA）中，AIOS 6 次运行全部恢复 8 / 8 条健康分支、重复副作用 0 次，LangGraph、AutoGen、Ray 恢复的健康分支数为 8 / 8 / 8（满额 8），重复副作用为 1 / 1 / 1（第 5.6 节）。
- **共享上下文（B4）**：32 个读者并发读取 8 MiB 上下文时，Tree PSS 为 AIOS 529.08 MiB、LangGraph 566.65 MiB、AutoGen 539.33 MiB；读者数放大 16×，AIOS 的 Tree PSS 仅放大 6.06×。
- **前缀路由流式推理（B5A）**：128 并发回环流式调用的 TTFT P95 为 AIOS 162.10 ms、LangGraph 864.99 ms、AutoGen 538.64 ms；真实付费模型配对 B5B 未执行，模型 Token 口径留空不表。
- **单任务裸开销（B6，A6）**：无竞争单任务的中位时延为 AIOS 4.92 ms、裸 Python 子进程 34.08 ms。隔离与可恢复能力的固定成本如实列出，不做隐藏。
- **离线交付验收**：`FINAL_CHECK_RUST.sh --release-soak` 结论 `FAILED`：10 / 11 个步骤通过，唯一未过项是 N3 的 160 并发读时延门禁（P95 37.711 ms，上限 5.0 ms，第 4.2 节）；交付清单校验 13,132 个文件；内核能力门禁 5 / 6 项通过，Landlock 因目标内核未提供（unsupported_enosys）如实记为不支持、不计入通过（第 4.3 节）。

- **AIOS v3 架构突破与双端演进（提交 `401d3db` / 跟进 `ce754b0`，详见第 4.2 与 5.9 节表 5）**：面向 v2 瓶颈落地五大内核级跃升——Linux 原生 `PSI POLLPRI` 触发加 `cpu.weight` 权重隔离与超时撤销、崩溃安全 Group-Commit WAL、按需 `exec` 解耦的原生 `aios-worker-v3` 封印只读 `memfd` 零拷贝消费者与 `clone3` CoW Zygote、`aiosd` 单 Tokio 收敛与 `SO_REUSEPORT`+`epoll` 零分配 HTTP 快速路径，以及 `aios-harmony` 实时反馈闭环。开发机（非验收证据，`lululu-TX-Gaming-FX608LM-FX608LM`）N7 正式 `PASSED`（N3 P95 4.196 ms ≤ 5.0 ms、常驻 RSS 3.680 MiB、Landlock ABI 8）；目标机 `tianhuoyun`（`openEuler 24.03`，Kernel `6.6.0-28.0.0.34.oe2403.x86_64`）同提交下唯一失败项仍为 N3（26.648 ms，同期极简 C loopback 对照 5/5 均超上限），同主机 A6 `R=10` 配对 ABBA 证明 `v0 → v3` 中位时延压降 25.81%（`p=0.0020`），诊断探针测得 B4 Tree PSS 较 LangGraph 压缩 10.41×、较 AutoGen 压缩 9.75×。

配对差、显著性检验与适用边界见第 5 节，字节节省与真实 Token 严格分述；两处目标内核适配均如实留痕（第 3.4 与 4.3 节）。

## 1 问题背景与赛题映射

### 1.1 应用层框架的四个结构性缺口

现有多智能体系统多停留在应用层框架，缺乏系统级统一执行时，形成四个相互放大的结构性缺口。

**执行体不可寻址。** LangGraph 图节点、AutoGen 进程内 Agent 与 `asyncio` 协程只是调度器上的库对象，内核资源记账粒度停留在进程或容器，无法按单次调用实施限额、暂停、回收与归责，Agent 状态与 OS 资源缺少显式对应（条款 4.3）。

**调度与应用目标脱节。** 应用层以事件循环、线程池或邮箱共享 CPU，既不感知截止时间与租户权重，也无内核压力信号可依，单个噪声邻居即可拖垮共租户尾延迟（条款 4.2）。

**上下文按值流动。** 图状态经检查点序列化，消息经广播深拷贝，内存与拷贝开销随消费者数线性膨胀（条款 4.5 与 4.7）。

**故障域等于进程域。** 单点 OOM 或异常会波及整个进程，而基于检查点重放的恢复又会触发重复副作用与模型重复计费（条款 4.4 与 4.6）。容器与进程池虽可缓解孤立性，却带来高启动开销与粗糙调度语义，因此亟需把 **Agent 作为内核一等资源持有者** 的执行时。

### 1.2 设计立场：不在应用层模拟 OS，而让 Agent 成为 OS 的居民

Agent 地位由内核原语直接兑现而非用户态模拟。「居民证」三要素——**身份**（ACB 绑定 cgroup v2 叶子）、**权利**（多维资源向量与优先级配额）、**义务**（纵深沙箱、真·暂停与崩溃确定性裁决）——贯穿第 3 节全机制。

### 1.3 赛题条款映射

条款 4.1 由第 4 节目标平台验收证据回应，4.2 至 4.5、4.7 落入第 3 节五大机制，4.6 对应第 5 节评测矩阵，逐条映射与证据编号见表 4。

## 2 系统总体架构

### 2.1 三层结构与冻结契约

系统分为三层加一层编译期契约（总体架构图）：

- **内核执行面**（`aios-cgroup`、`aios-worker`、`aios-scheduler`、`aios-workflow`、`aios-harmony`）：将 Linux 原语封装为 Agent 语义——`clone3`、cgroup v2、Landlock、PSI、`POLLPRI` 触发与 `cgroup.freeze`、Group-Commit WAL 与租约核对。v3 通过 `HarmonyFeedbackTick` 将实时 PSI/DRF 反馈接入 `aios-harmony` 闭环演化与退化回滚（当前已签名金丝雀生效范围覆盖任务 CPU 配额，PSI 阈值、权重与热池规模调参留作后续拓展）。
- **零拷贝数据面**（`aios-storage`、`aios-ipc`、`aios-memory`、`aios-model-service`）：密封 `memfd` 共享区、`SCM_RIGHTS`+`SO_PEERCRED` 零拷贝通道与上下文访问控制，以及密钥隔离子进程与前缀路由。
- **原生控制面与 SDK**（`aios-web`/`aiosd`、`aios-py`、Python 兼容层）：`aiosd` 为唯一常驻守护进程，v3 将 `aiosd` 与进程内 Python SDK 收敛到统一共享 Tokio 运行时；历史纯 Python 后端冻结为兼容层。
- **契约层**（`aios-proto`）：冻结 `ResourceVector`、`PsiMetrics`、`PsiTriggerConfig`、`CpuWeightPolicy`、`GroupCommitStats`、`HarmonyFeedbackTick`、`ZygotePoolStats`、`ContextVerifyReport` 与 `AgentQosHook` 等跨 crate 唯一边界。

```mermaid
flowchart TB
    subgraph SDK["控制面与 SDK"]
        direction LR
        PY["Python 应用<br/>_aios_native 薄 SDK"] --> DAEMON["aiosd<br/>原生守护进程"]
    end
    subgraph EXEC["内核执行面"]
        direction LR
        WF["aios-workflow<br/>动态 DAG<br/>WAL · 租约核对"] --> SCHED["aios-scheduler<br/>DRF 准入<br/>PSI 闭环"]
        SCHED --> WORKER["aios-worker<br/>常驻沙箱执行体"]
        SCHED -->|冻结钩子| CG["aios-cgroup<br/>clone3 · cgroup v2<br/>Landlock"]
        HARMONY["aios-harmony<br/>策略演化"] -.-> SCHED
    end
    subgraph DATA["零拷贝数据面"]
        direction LR
        STORE["aios-storage<br/>密封 memfd<br/>共享区"] ~~~ IPC["aios-ipc<br/>Mailbox<br/>SCM_RIGHTS"]
        IPC ~~~ MODEL["aios-model-service<br/>密钥隔离<br/>前缀路由"]
    end
    subgraph KERN["Linux 内核原语"]
        direction LR
        K1["cgroup v2 · PSI<br/>cgroup.freeze"] ~~~ K3["Landlock · NNP"]
        K3 ~~~ K4["memfd 密封<br/>SCM_RIGHTS"]
    end
    SDK --> EXEC
    EXEC --> DATA
    DATA --> KERN
    EXEC --> KERN
```

**总体架构图**：Landlock 在目标内核上不受支持（第 4.3 节）；契约层 `aios-proto` 冻结三层之间的全部跨 crate 类型，图中从略。

### 2.2 一次工具调用的生命周期

SDK 提交任务后，`aiosd` 把任务纳入动态 DAG。`DRFAdmissionController` 依据 ACB 的资源向量、优先级类别与当前压力决定是否准入；获准的尝试被派往**已经位于受控 cgroup 与沙箱之内**的常驻 `aios-worker`，经 NDJSON 常驻协议执行原生工具，响应附带 `SandboxReport`，如实说明内核实际施加了哪些约束、哪些发生了降级。模型调用不经过 Agent 进程：`aios-model-service` 以独立子进程持有密钥，并按前缀亲和、在途负载与冷却状态选择后端。预热缩短的因此只是启动路径，而不是约束的施加范围。

### 2.3 定位与能力对比

三类现有系统各占一端：应用层编排框架（LangGraph、AutoGen）有成熟的数据流与检查点语义，但执行体对内核不可见；通用 actor 运行时（Ray）有进程级隔离，资源额是逻辑预留而非内核强制；容器（Docker）隔离强，粒度却是容器而非 Agent，也不带调度语义。赛题参考方向中的 AIOS 把资源与 LLM 服务从智能体应用中隔离出来，交由统一的内核层承载；本系统与之一脉相承，以现有 Linux 内核机制直接为 Agent 的**执行体**赋予身份、隔离、可暂停与可恢复语义。表 1 按“默认核心路径”比较各运行时，可选拓展不计入，以免造成稻草人式对比。评测版本与镜像由证据绑定：LangGraph 0.2.74、AutoGen 0.4.9、Ray 2.43.0、Docker 镜像 python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016。

**表 1**　能力对比（✓ 原生具备；△ 部分具备或粒度不同；✗ 不具备）

| 能力（默认核心路径） | AIOS Runtime | LangGraph | AutoGen | Ray | Docker | 直接 asyncio |
|---|---|---|---|---|---|---|
| Agent 执行体可被内核寻址 | ✓ 每次尝试对应 cgroup v2 叶子 | ✗ 进程内图节点 | ✗ 进程内 Agent | △ Actor 为工作进程，资源为逻辑预留 | △ 容器粒度 | ✗ 线程或子进程 |
| 真·暂停与恢复 | ✓ `cgroup.freeze` 并校验内核回执 | ✗ | ✗ | ✗ | △ 容器级暂停 | ✗ |
| 压力闭环（PSI 驱动抢占） | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ |
| 故障隔离粒度 | 单次尝试 | 进程内异常 | 进程内异常 | worker 进程 | 容器 | 无 |
| 崩溃恢复语义 | WAL 租约核对，确定性裁决 | SQLite 检查点 | 无自动检查点 | Actor 重启后重建 | 无 | 无 |
| 共享上下文 | 密封 memfd 只读映射加访问控制 | 状态经检查点序列化 | 消息广播（按值） | Plasma 共享对象存储 | 需自备卷或共享内存 | 需 pickle 或管道 |
| Agent 间通信 | 有界 Mailbox 加 `SCM_RIGHTS` | 图边状态传递 | 发布/订阅 | Actor 方法调用 | — | 队列或管道 |
| 模型调用隔离 | 密钥隔离子进程加前缀感知路由 | 直接调用 SDK | 直接调用 SDK | 直接调用 SDK | — | 直接调用 SDK |

## 3 五大 OS 级核心机制

本节每个机制按“问题—原语与设计—不变量”展开，所引类型均为 `aios-proto` 中已冻结的契约。

### 3.1 内核原生沙箱执行体与温热隔离池

**问题。** 先 `fork` 再写入 `cgroup.procs` 存在“已在运行但尚未受限”的迁移窗口；每任务冷启动并各配定时器线程，使隔离成本随调用次数线性累积；父进程异常退出后子进程成为孤儿，残留的 cgroup 令下一次启动失败。

**原语与设计。** 执行体经 `clone3(CLONE_INTO_CGROUP)` 原子入叶组，诞生即受限；子进程先后执行 `PR_SET_PDEATHSIG`、`setsid` 与 `close_range(CLOSE_RANGE_CLOEXEC)`，失败经管道回传真实 errno 并立即回收。退出等待走 `pidfd` 与 cgroup inotify。v3 进一步引入双二进制解耦与 CoW Zygote（`aios-worker/src/zygote.rs`）：默认常驻 `aios-worker` 保持精简以守住 RSS 门槛，仅对 opt-in 扩展路径按需 `exec` 同目录 `aios-worker-v3`；温热执行体经 `clone3` 继承父页表与受控叶子。纵深沙箱按序施加 `PR_SET_NO_NEW_PRIVS`、原生 `setrlimit`、Landlock（或显式降级）与可选 namespace。

```mermaid
flowchart TB
    subgraph ENTER["进入约束"]
        direction LR
        A["1 DRF 准入<br/>聚合配额 · 单次配额"] --> B["2 clone3 入组<br/>CLONE_INTO_CGROUP"]
        B --> C["3 纵深收紧<br/>Landlock · rlimit · NS"]
    end
    subgraph RUN["受控执行"]
        direction LR
        D["4 受控就绪<br/>常驻 aios-worker"] --> E["5 执行工具<br/>回执 SandboxReport"]
        E --> F["6 回收叶子<br/>pidfd · inotify"]
    end
    ENTER --> RUN
```

**不变量。** 其一，执行体对用户代码可见的任何时刻都已处于全部约束之下。其二，内核未施加的约束不得被报告为已施加：`strict` 策略下缺失即 fail-closed，否则把真实原因写入 `SandboxReport` 的 `landlock_degradation` 或 `namespaces_degradation` 并随响应返回（目标内核未提供 Landlock，见第 4.3 节）。

### 3.2 真·暂停与恢复：`cgroup.freeze` 闭环

**问题。** 应用层的“暂停”只是不再派发新任务，已在运行的代码继续占用 CPU。处置噪声邻居必须能停住正在执行的指令。

**原语与设计。** `pause_agent` 先把 ACB 置为 `Paused` 阻断准入，再写入 `cgroup.freeze` 并经 inotify 等待内核回执 `FreezeState::Frozen`；不支持时返回 `Unsupported` 而非伪造成功，超时或失败则原子回滚到原状态。v3 为应对极端负载下冻结事件丢失风险，加入超时确认安全撤销（`FreezeTransition` 超时未确认即撤销挂起请求并恢复后台配额，避免永久僵死）。`resume_agent` 对称解冻并校验 `Thawed` 回执，自动解冻仅作用于压力反馈引发的暂停。

```mermaid
stateDiagram-v2
    [*] --> Created: register_agent
    Created --> Ready: 登记配额
    Ready --> Running: 准入并获取资源向量
    Running --> Ready: release 后无在途任务
    Ready --> Paused: pause_agent 或 PSI Critical
    Running --> Paused: pause_agent 或 PSI Critical
    Paused --> Ready: Thawed 且无在途，或 freeze 失败回滚
    Paused --> Running: Thawed 且有在途，或 freeze 失败回滚
    Paused --> Terminated: terminate_agent，任意非终态同理
    Terminated --> [*]
```

**不变量。** `Paused` 是内核确认的事实而非调度器的意愿：状态与内核回执不一致时，以回执为准并回滚。`Terminated` 不可逆，任何迁移都返回错误而不是静默接受。

### 3.3 PSI 压力闭环可抢占调度

**问题。** DRF 一类的“份额”式准入回答“谁多用了一点”，却不回答“主机此刻是否已经过载”。

**原语与设计。** 遥测模块原生监听 `cpu.pressure`、`memory.pressure` 与 `io.pressure`：v3 在 `aios-cgroup/src/linux/psi_trigger.rs` 实现 Linux `PSI POLLPRI` 零轮询事件触发器，并与 cgroup `cpu.weight` 前后台悬殊配比及 `cgroup.freeze` 联动，实现毫秒级后台遏制与连续三次 `Nominal` 滞回解冻（出现 `Elevated` 即重置计数）。准入侧结合衰减赤字 DRF（老化、截止时间、加权份额与创建时间），防止连续短脉冲饿死轻租户，并以 `Notify` 定向唤醒等待者。

```mermaid
flowchart TB
    subgraph SENSE["感知：压力分级"]
        direction LR
        PSI["PSI 采样<br/>cpu · memory · io"] --> CLS["PressureLevel<br/>Nominal · Elevated<br/>Critical"]
        CLS -->|Critical| FRZ["真·冻结 Background<br/>先置 Paused"]
        CLS --> THW["连续三次 Nominal 后<br/>只解冻压力暂停"]
        CLS -->|Elevated| RST["重置滞回计数"]
    end
    subgraph ACT["行动：准入与排序"]
        direction LR
        POOL["共享 work-conserving<br/>延迟池 · 定向唤醒"] --> KEY["调度键<br/>老化 · 截止时间 · 份额"]
        KEY --> ADM["原子准入<br/>Admitted 或 Wait"]
    end
    SENSE --> ACT
    ADM -.-> POOL
```

**不变量。** 压力反馈只动优先级类别为 `Background` 的 Agent，交互式与标准类别的 SLA 不因他人的过载而被牺牲；自动解冻只回收调度器自己拥有的暂停。遥测来源不可用时保持上一压力级别，而不是把“未知”当作“正常”。

### 3.4 密封 memfd 零拷贝共享上下文与跨进程 IPC

**问题。** 按值传递的上下文使内存与拷贝开销随消费者数量线性增长；改用共享内存又引入“谁都能改”的一致性风险。

**原语与设计。** 发布者经 `SharedArena` 建立带四重密封的 `memfd` 并做只读映射；遇目标内核对可写密封描述符返回 `EPERM` 时，先只读重开 `/proc/self/fd` 同 inode 并复核设备号、inode、密封位与长度，再行 `mmap(PROT_READ)`。句柄 `MemfdContextHandle` 经 `SO_PEERCRED` 鉴权与 `SCM_RIGHTS` 跨进程传递，ACL 属于上下文本身。v3 新增原生 Rust 消费者模式（`aios-worker/src/context_consumer.rs`），直接由轻量 worker 解析句柄并映射共享物理页，规避多份高级语言运行时常驻开销。

```mermaid
sequenceDiagram
    autonumber
    participant P as 发布者
    participant S as SharedArena
    participant K as Linux 内核
    participant R as 读者进程
    P->>S: put(bytes, readers)
    S->>K: memfd_create 并写入
    S->>K: F_ADD_SEALS 四重密封
    S->>K: mmap(PROT_READ)
    alt EPERM：写密封的可写 memfd
        S->>K: 只读重开同 inode，复核密封
    end
    S-->>P: MemfdContextHandle
    P->>S: share(ctx)，ACL 核验
    S->>R: SCM_RIGHTS 传只读 fd
    R->>K: fstat 核验密封位
    R->>K: mmap(PROT_READ)
    R-->>P: 映射同一物理页
```

**不变量。** 读者拿到的字节与发布者写入的字节逐位相同，且任何读者在物理上都无法修改；一个读者的崩溃或越权写不会污染其他读者。

### 3.5 可恢复动态 DAG：WAL 租约核对与确定性裁决

**问题。** 工作流引擎崩溃后，如果只凭检查点推断“哪些任务需要重跑”，就会把仍在运行的任务再跑一遍，或者把结果不确定的任务当作成功。

**原语与设计。** 动态 DAG 节点、尝试次数、租约（含 worker pid、cgroup 路径与幂等标记）及终态均持久化于 WAL；v3 在 `aios-workflow/src/checkpoint.rs` 实现崩溃安全的 Group-Commit 合批 `fsync` 刷盘，在保留持久性与零重放保证的前提下显著压低突发状态切换 I/O 停顿。重启后核对器直接观察内核状态（`cgroup.events`、`cgroup.procs` 与 `/proc`）作 `AttachRunning` / `RequireManual` / `Replay` / `FailTerminal` 裁决，并按 `memory.events` 精准识别 `OomKilled` 与单分支隔离。

```mermaid
flowchart TB
    START["崩溃后重启并重放 WAL<br/>取在途节点的 LeaseRecord"] --> OBS["observe 读取内核状态<br/>cgroup.events<br/>cgroup.procs"]
    OBS -->|仍存活| ATT["AttachRunning<br/>接管运行中的尝试"]
    OBS -->|无法确认| MAN["RequireManual<br/>移交人工裁决"]
    OBS -->|叶子已空| IDEM{idempotent}
    IDEM -->|是| REP["Replay<br/>重放幂等任务"]
    IDEM -->|否| FAIL["FailTerminal<br/>终止并归类 FailureClass"]
```

**不变量。** 未经核实的 pid 或不可读的归属记录，绝不构成二次运行的依据。恢复的判定来源是内核而不是应用自述，因此重复副作用与重复计费在机制上被排除，而不取决于应用是否恰好实现了幂等。

## 4 工程实现与目标平台适配

### 4.1 工程质量约束

**离线锁死构建。** 全部依赖均位于仓库内的 `rust/vendor/`，构建与测试在空的 `CARGO_HOME` 下以 `--offline --locked` 完成，任何无法离线复现的改动都会被验收脚本拒绝。除显式标注的底层 OS 隔离模块外，各 crate 以 `#![deny(unsafe_code)]` 编译；`cargo fmt --check` 与 `cargo clippy --all-targets -D warnings` 作为默认门禁并入验收脚本。

**热路径去税与 v3 收敛优化。** 常驻客户端以带缓冲的按行读取替代逐字节系统调用；执行器以单线程 `DeadlineWheel` 取代每任务定时器；PyO3 在阻塞解析与锁等待时释放 GIL 并以 `Notify` 定向唤醒。v3 进一步重构控制面：`aiosd` 与进程内 Python SDK 收敛至单一共享 Tokio 运行时（消除委托单元下线程累积问题），并在 `aios-web/src/fast_status.rs` 实现基于 `SO_REUSEPORT`、`TCP_DEFER_ACCEPT`、`epoll` 与 `ArcSwap<Bytes>` 预编码不可变 HTTP 响应帧的零分配状态快速路径（严格校验本地 `Host` 与同源边界，其余请求无缝回落 Axum）；`FINAL_CHECK_RUST.sh` 同时将 N6 `matrix.json` 的 SHA-256 绑定写入 N7 摘要。

**可扩展性与失败语义。** 原生工具以模块形式位于 `aios-worker` 的 `tools` 目录，其线操作名在冻结协议的 `Operation` 枚举中登记，是显式的扩展点。崩溃重启后的孤儿清理由 `OrphanPolicy` 约束：只清扫名称严格匹配 AIOS 自身命名模式的残留子树，其余按策略 fail-closed 或显式降级并记录原因。

### 4.2 目标平台验收链

官方测试与验收只在目标平台上进行，报告不引用任何其他平台的验收或性能证据。流程为：以干净导出同步源码并用 `tools/verify_tree.py` 校验交付清单；运行 `tools/FINAL_CHECK_RUST.sh --release-soak` 完成环境指纹、清单校验、静态门禁、离线构建与测试、委派 cgroup v2 回归与独立冒烟；最后为样本集生成校验清单 `EVIDENCE.sha256`。表 2 的每个取值均由验收摘要 `N7/final_summary.json`、N7 记录了摘要的阶段文件（SDK 契约矩阵除外：N7 未记其摘要，它以载明的二进制摘要锚定到验收产物）与基准 `summary.json` 动态绑定；本次基准是在验收之前完成的诊断运行，绑定时逐项核对：其主机与内核同 N7 验收及 N0 环境指纹一致；原始样本写于 `2026-12-04T19:05:35Z`，早于验收开始的 `2026-12-04T19:25:43Z`；`3,504` 条原始样本逐组重算并与汇总核对；包内 21 个文件逐一对照清单校验；包内自述为诊断、严格封存被拒（`Cannot seal final_v2_tianhuoyun_diagnostic: Collection includes missing or incomplete tracks`）。报告所用图件逐一经该清单核对 SHA-256 后才被安装。

**表 2**　官方目标平台离线验收证据链

| 证据项 | 绑定值 |
|---|---|
| 目标平台 · 平台角色 | `tianhuoyun` · 基准角色 `developer_measurement`（诊断运行，非正式认证） |
| 主机 · 内核 · 发行版 | `C202612042310037` · `6.6.0-28.0.0.34.oe2403.x86_64` · `openEuler 24.03 (LTS)` |
| N7 所记主机 · 内核 · 发行版 | `C202612042310037` · `6.6.0-28.0.0.34.oe2403.x86_64` · `openEuler 24.03 (LTS)` |
| 发行版标识 · 版本 | `openEuler` · `24.03` |
| CPU · 逻辑核 · 内存 | `Intel(R) Xeon(R) Platinum 8173M CPU @ 2.00GHz` · `8` · `7.5 GiB` |
| N0 环境指纹摘要 | `0656c247d24d`（N0 文件内容摘要，与 N7 所记一致；基准的主机名与内核同此指纹） |
| 源码绑定 | 分支 `phase2-delivery` · 提交 `79f803037ec8` · 工作树干净 |
| 交付清单 | 校验 `13,132` 个文件 · 清单 SHA-256 `d3f46e1a0bb3` |
| 工具链 | `rustc 1.95.0 (59807616e 2026-04-14)` · `cargo 1.95.0 (f2d3ce0bd 2026-03-21)` |
| 验收产物 SHA-256 | `aiosd` `866596cd400c` · `aios-worker` `ed48b0f9d89a` · `aios-model-service` `85566b5df7c9` · `_aios_native` `520dd70cc405` |
| N1 构建清单 | `produced` |
| N2 Linux 加固回归 | `produced` |
| N3 Web 压测 | `produced`；门禁 8 / 9 项通过，未过项 `rust_read_160_p95_at_most_5ms`：P95 37.711 ms 对上限 5.0 ms，其中建连至写出 P95 14.038 ms、写出至响应结束 P95 26.017 ms；160 / 160 个请求均返回 HTTP 200 |
| N4 原生冒烟 | `not_produced` |
| N5 特性验证 | `produced`；R6.7 特性验证 `PASS` |
| N6 WAL 崩溃恢复与 SDK 契约 | `produced`；WAL 崩溃恢复中断点 3 / 3 通过，SDK 契约矩阵 24 / 24 通过 |
| N7 版本绑定摘要 | `produced` · SHA-256 `0629edd3dec9` |
| 验收结论 | `FAILED`（如实记录：唯一未过项为 N3 读时延门禁） |
| 基准身份 | 诊断运行（`developer_measurement`，非正式认证）：构建提交 `a7ebe9380d7a`，验收提交 `79f803037ec8`；原始样本 3,504 条（计量 2,840、失败 80、预热 584，其中失败 16）；清单 21 条全部核对；自述「Target diagnostic only. Manifest verifies file integrity; strict complete-sample seal was refused.」 |
| 能力档 · 降级能力 | `openeuler-2403-landlock-enosys` · `landlock_abi` |
| 内核能力门禁（N2 实测） | `5` / `6` 项通过 · 门禁整体 `FAIL` · 受理 `PASS` |
| 其中 Landlock 门禁 | `FAIL` · `unsupported_enosys` · errno `38`（目标内核未提供，不计入通过） |
| 密封 `memfd` · `SCM_RIGHTS` 门禁证据 | 密封位 `15` · 写入被拒 `true` · `scm_rights` `PASS` |
| 交付校验沙箱探针（`ENOSYS` 等效路径） | 解包测试 `PASS` · 沙箱内文件系统与 TCP 负向探针 `PASS` · worker 回收 `PASS` |
| 等效隔离回执 | `landlock_enforced` `false` · `ENOSYS: enforced audited CLONE_NEWNET+CLONE_NEWNS+pivot_root_ro equivalent` · 命名空间 `user, mount, network, pivot_root_ro, pid_children, ipc` |
| 测试期望 | `116` 项 · 允许跳过 `0` 项 |
| 凭据卫生 | 扫描发现 `0` 项 |
| 报告图件 SHA-256（前 12 位，逐一经 `EVIDENCE.sha256` 核对） | 图 1 `a02792359a7f` · 图 2 `af73c68ca26d` · 图 3 `8cd9cd78a1d9` · 图 4 `8d0caf472afa` · 图 5 `943c0cf803ed` · 图 6 `f5b9c998d3a6` |

验收步骤（N7 逐条记录）：共 11 步，通过 10 步——`00_preflight` 为 pass、`01_verify_manifest` 为 pass、`02_copy_workdir` 为 pass、`02a_cargo_fmt` 为 pass、`02b_cargo_clippy` 为 pass、`03_offline_build` 为 pass、`04_offline_test` 为 pass、`05_abi_binaries` 为 pass、`06_delegated_regression` 为 pass、`07_delegated_validate` 为 pass、`08_standalone_smoke` 为 fail。验收止于 `08_standalone_smoke`，其后不再有步骤记录；N4 原生冒烟因快速失败而未产出（`not_produced`）。

**未过项如实说明。** N3 对 `aiosd` 的 Web 压测共 9 项门禁，8 项通过，未过的只有读时延门禁 `rust_read_160_p95_at_most_5ms`：在 160 并发读取下，自建连前至响应结束的时延 P95 为 37.711 ms（P50 35.437 ms，P99 37.920 ms），门禁上限为 5.0 ms；客户端侧分解为建连至写出 P95 14.038 ms、写出至响应结束 P95 26.017 ms。同一轮里 160 / 160 个请求均返回 HTTP 200，1000 并发批次的 P95 为 193.26 ms 且 1000 个请求全部返回 HTTP 200，并发提交为 1 个返回 200、9 个返回 409，合成标记泄漏 0 / 0 / 0，产物校验 `true`；评测器对该时延的记录口径为「Client-side GET/POST requests. HTTP attempts include connect; written-and-awaiting does not assert server execution concurrency.」。门禁上限未放宽，验收结论因此保持 `FAILED`，本报告不将其记为通过。

**AIOS v3（提交 `401d3db` / 跟进 `ce754b0`）双端验收与同机实测验证。** 为评估第 3 至 4.1 节所引入的 v3 架构级优化，在逐文件通过 `SHA256SUMS` 校验（275 个文件）的独立 v3 证据集上补充核验，结果按“开发机—官方目标机—同机演进—诊断探针”严格分域呈示于表 5（仍严守既有门禁阈值与跨主机隔离铁律）。开发机（非验收证据，`lululu-TX-Gaming-FX608LM-FX608LM`，内核 `7.0.0-44-generic`）运行完整门禁在原阈值下达成 `PASSED`；官方目标机（`C202612042310037`，内核 `6.6.0-28.0.0.34.oe2403.x86_64`）同一提交 N3 160 并发仍记为 `FAILED`，同期同机极简 C loopback 对照在 5 次运行中全部超过门限（P95 17.543–35.159 ms），从物理边界角度隔离了宿主机虚拟化建连与单客户端开销下限。

**表 5**　AIOS v3 双端门禁、同主机演进（`v0 → v3`）与目标机诊断探针实测汇览（严格按来源分域，不跨主机作差）

| 验证域 · 提交 | 口径与场景 | 核心实测读数 | 状态与说明 |
|---|---|---|---|
| 开发机门禁（非验收证据，`401d3db`） | `FINAL_CHECK_RUST.sh`（不改阈值，ABI 8） | N3 160 P95 4.196 ms（阈值 5.0 ms）· 160/1000 全 200 · RSS 3.680 MiB · 冷启 1.459 ms · 恢复 1.966 ms | `PASSED` · N6 SHA `033c24b16dc3` |
| 目标机门禁（`tianhuoyun`，同一提交 `401d3db`） | 600 轮 release soak（Python 116 · SDK 24 · 等效 ZIP） | 内核能力 5/6（Landlock ENOSYS 38）· N3 P95 26.648 ms（建连至写 10.935 ms）· C 对照 17.54–35.16 ms | `FAILED`（仅 N3 超限）· N6 SHA `d341ec54ef10` |
| 同主机演进对照（`tianhuoyun`，`74c2902` → `401d3db`） | B6 A6 同主机配对 ABBA（`R=10`） | AIOS 中位时延 4.885 ms → 3.624 ms（相对降幅 25.81%，`p=0.0020`）· 对照 Python 33.672 ms | 同物理机正式 ABBA，零跨机作差 |
| 目标机 B4 原生读者探针（`401d3db`） | `32` 读者 × 8 MiB 密封 `memfd`（`aios-worker-v3`） | AIOS Tree PSS 57.19 MiB vs LangGraph 595.60 MiB（10.41×）/ AutoGen 557.42 MiB（9.75×）· 线上 8.75 KiB · 载荷参数 0 B | 诊断探针（非完整 ABBA） |
| 目标机 B5A · B3 F5 · B1 探针（`401d3db`） | 前缀命中 · WAL 故障恢复 · N=8 启停 | B5A 命中 101/128（78.9%），时延 101.65 ms vs 667.64 ms / 289.19 ms；B3 F5 164.00 ms vs 2480.69 ms | 诊断探针 · B3 重复效应 0 vs 1 |
| 目标机 B2 与 B6 消融（跟进提交 `ce754b0`） | 20 样本诊断（6 轮 AIOS B2 + `A0–A5` 探针） | B2 耗时 2.99–3.35 s（中位 3.05 s）vs LangGraph 5.05–5.83 s / AutoGen 5.70–5.73 s / asyncio 5.28–5.43 s；WAL 32 记录 / 25 fsync（省 7 次，批上限 8） | 触发 60 次、超时撤销 59 次、确认冻结 0 次；B6 A1 关 `memfd` 线缆字节升 3731.6×、A5 关前缀命中降至 40.6% |
| 开发机跟进复测（非验收证据，`ce754b0`） | 两轮独立本地完整门禁复测 | N3 160 并发 P95 分别实测 6.820 ms 与 7.281 ms（超出 5.0 ms），其余步全部通过 | 诚实记为未达标，不掩盖波动 |

### 4.3 内核能力实测与优雅降级：宁可显式失败，不可伪造成功

内核能力以实测门禁为准，而不以文档或发行版说明为准。验收在同一委派 cgroup v2 根上直接探测六项原语。官方目标机的门禁记录为 5 / 6 项通过、门禁整体 FAIL、受理 PASS（受理只表示该降级已被显式记录，不表示 Landlock 通过），能力档 openeuler-2403-landlock-enosys，降级能力 landlock_abi。其中 Landlock 门禁为 FAIL（unsupported_enosys，errno 38）：该系统调用在目标内核上返回 ENOSYS，**Landlock 在官方目标平台上不受支持，本报告不主张其生效**。其余门禁逐项为 `freeze_thaw` PASS、`pidfd_exit` PASS、`cgroup_pressure` PASS、`sealed_memfd` PASS、`scm_rights` PASS，第 3 节的真·暂停、PSI 反馈与零拷贝共享所依赖的内核原语在目标平台上全部可用。

为区分“实现缺失”与“内核差异”，另在开发机（非验收证据，与官方验收同一提交 `79f803037ec8`）运行同一验收与同一门禁：主机 `lululu-TX-Gaming-FX608LM-FX608LM`，内核 `7.0.0-44-generic`，发行版 `Ubuntu 26.04.1 LTS`，能力档 `strict`，门禁 `6` / `6` 项通过，Landlock ABI 为 `8`。开发机上这同一轮验收的结论为 `FAILED`，同样只有 N3 读时延门禁未过（P95 15.417 ms 对上限 5.0 ms），其余 8 / 9 项门禁通过。该对照只说明沙箱代码路径在提供 Landlock 的内核上能通过门禁，不提供任何性能或验收结论。

落到通用 Agent 执行体上：目标平台的纵深防御缺少 Landlock 的文件系统路径与网络端口约束，实际生效的是 cgroup v2 配额、`PR_SET_NO_NEW_PRIVS`、`setrlimit` 与可选 namespace。非严格策略把 ENOSYS 原因写入 `SandboxReport.landlock_degradation` 并保持 `landlock_enforced` 为假；`strict` 策略下 `apply` 直接返回错误而不执行。其余能力同样以实测为准：`cgroup.freeze`、PSI 与 `memfd` 密封在缺失时返回 `Unsupported` 或记录降级原因，委派根不可用时 fail-closed。

交付校验沙箱则不降级，而是换一条同样由内核强制的路径。工程交付物的校验（`Operation::ProjectZipVerify`）运行在专用的一次性 worker 中，要求无端口例外的 `strict` Landlock 策略；仅当 ABI 查询精确返回 `ENOSYS` 时改走经审计的等效隔离：必要时先进入 user namespace，再以 mount、network、PID 与 IPC namespace 切断挂载、网络与进程视图；tmpfs 上只读绑定解释器与系统库，可写挂载只有 `workspace` 与 `/dev/null`，`pivot_root` 后把根重挂为只读；随后丢弃全部能力，并以 seccomp 封禁套接字、挂载类系统调用与 `ptrace`。任一步失败即终止，回执记 `landlock_enforced=false` 与降级原因。目标机验收在沙箱内实测了这条路径：工作区可写，宿主文件读写与宿主 TCP 连接、监听均被拒（探针 PASS，worker 回收 PASS，回执 `landlock_enforced` 为 false）。这是内核强制的边界，但不是 Landlock，本报告不把它计入 Landlock。

```mermaid
flowchart LR
    ABI{"apply 策略<br/>Landlock ABI 查询"}
    ABI -->|"abi ≥ 1"| LL["Landlock 规则集<br/>abi < 4 且 strict → Unsupported"]
    ABI -->|"ENOSYS · 通用执行体"| DEG["strict → 报错不执行<br/>否则记 landlock_degradation"]
    ABI -->|"ENOSYS · 交付校验"| NS["mount · net · pid · ipc namespace<br/>只读 pivot_root · 丢弃能力<br/>seccomp 过滤器<br/>沙箱内负向探针：<br/>宿主文件与 TCP 均被拒"]
    LL --> RP["回执 landlock_enforced=true"]
    DEG --> RP2["回执 landlock_enforced=false"]
    NS --> RP2
```

**沙箱施加决策图**：ABI 查询之后只有三条去向——Landlock 生效、通用执行体显式降级、交付校验沙箱的等效隔离；回执都如实反映内核实际施加了什么。

## 5 专业评测、消融分析与局限性

### 5.1 方法与统计口径

评测框架位于独立的 `benchmarks_v2/`，依赖装于独立虚拟环境，不污染交付树。每次 `(track, param, round, arm)` 运行在独立子进程与独立 cgroup v2 叶子内，经 stdin 门控在进入 cgroup 之后才开始计量；采集整棵进程树的 `memory.peak`、`cpu.stat`、`pids.peak`、PSI 增量与 `/proc/<pid>/smaps_rollup` 的 Tree PSS。Docker 臂的各容器拥有独立 cgroup scope，其峰值之和以 `merged_memory_peak_upper_bound_bytes` 记为上界，而不冒充同步峰值。时间戳取自单调时钟并以事件触发，不做轮询。每个配对做交叉 ABBA：预热 2 轮，计量 10 轮，逐块计算两臂中位数之差，报告 Median、P50、P95、P99 与 95% CI（对中位数做 Bootstrap），配对差以 Wilcoxon 符号秩检验给出 p 值。失败样本不计入任何分布，配对块不足的组记为未完成：AIOS 臂在任何计划组出现缺失或失败即拒绝渲染；对照臂未完成的组不给出读数与配对统计（以「—」标示），原因取自证据如实披露。单样本的资源上限为内存 1450 MiB、进程数 768；B2 另加 CPU 配额上限 2,000（千分之一核）。

### 5.2 内部字节与真实 Token 的口径分离

本报告把两类“节省”严格分开，既不换算也不相加。

- **操作系统层面的字节**（进程内与进程间数据面）：Tree PSS、`memory.peak`、按值投递的载荷参数字节、`SCM_RIGHTS` 通道的线上字节与接收端控制字节，度量的是拷贝与传输（来自 B4）。
- **真实模型 Token**：仅来自分词器计数与付费供应商的用量回执，仅产生于 B5B 的配对 ABBA（同提示、零温度、固定随机种子，并设 Token 预算硬顶）；B4 的任何字节节省都不得解读为 Token 节省。

本次评测的 B5B 未执行（评测器记录为未请求、未规划），模型 Token 口径留空不表。

### 5.3 评测设计与范围

**表 3**　六条赛道的设计、契约键与评测器自声明范围（范围原文取自 `provenance.scope_limits`）

| 赛道 | 对照臂 | 计划配对组 | 状态 | 主要契约键 | 评测器声明范围（原文） |
|---|---|---|---|---|---|
| B1 沙箱密度与启停 | Docker · Python 子进程 · Ray | `18` | AIOS 完整（18/18）；对照臂 4 组未完成 | `latency_ns` · `restart_to_verified_work_ns` · `pss_bytes` | `Resident worker protocol and external cgroup; this does not exercise the clone3 executor.` |
| B2 噪声邻居公平性 | LangGraph · AutoGen · 直接 asyncio | `3` | 完整（AIOS 3/3） | `urgent_completion_ns` · `jain_index` | `评测器未声明` |
| B3 故障隔离与恢复 | LangGraph · AutoGen · Ray | `15` | 完整（AIOS 15/15） | `healthy_branch_rate` · `duplicate_effects` | `F1–F4 are bounded harness-driven child faults. F5 tests a workflow host, not aiosd.` |
| B4 共享上下文与 IPC | LangGraph · AutoGen | `30` | 完整（AIOS 30/30） | `pss_bytes` · `ipc_wire_bytes` · `application_payload_argument_bytes` | `Payload argument bytes are distinct from measured IPC wire bytes.` |
| B5A 前缀路由流式推理 | LangGraph · AutoGen | `6` | 完整（AIOS 6/6） | `request_ttft_ns` | `Loopback provider measures streaming and fixture cache observations.` |
| B5B 真实模型配对 | LangGraph · AutoGen | `0` | 未执行（未请求、未规划） | `latency_ns` · `pss_bytes` | `Paid provider track is separate and has no implementation in this offline runner.` |
| B6 裸开销审计 | 裸 Python 子进程 | `1` | 完整（AIOS 1/1） | `latency_ns` · `pss_bytes` | `Only the v0 single-participant A6 path is implemented.` |

「完整」指 AIOS 臂在全部计划组完成全部计量运行且配对块齐备；「对照臂 N 组未完成」表示失败只在对照臂，这些组不给出其读数，原因见对应小节。

### 5.4 沙箱密度、Tree PSS 扩展与 SIGKILL 恢复

**设定。** 同时拉起 N 个隔离执行体并各执行一次相同的原生工具（`text.stats`），计量整批冷就绪时延、单次批量工作耗时与 Tree PSS；随后 `SIGKILL` 其中一个参与者，计量至替代者完成首个已验证工作的时延。AIOS 臂为常驻 `aios-worker`，对照臂为 Docker 容器、裸 Python 子进程与 Ray Actor。

![图 1 沙箱密度与冷就绪时延](figures/fig1_sandbox_density.svg)

**图 1**（`fig1_sandbox_density`，Track B1）：整批冷就绪时延 P95 随常驻执行体数的变化，对照 Docker、Python 与 Ray。图中标有「Partial measurement」，表示有对照臂未完成全部密度。

**读数。** 在 32 个执行体下，AIOS 的冷就绪时延中位数为 33.28 ms（95% CI [32.21, 37.66] ms），Tree PSS 中位数为 25.40 MiB，折算到单执行体为 0.79 MiB，cgroup 内存峰值为 18.0 MiB；恢复时延 P95 为 2.53 ms。Docker 的冷就绪时延中位数为 2123.84 ms（95% CI [2086.03, 2152.25] ms），Tree PSS 中位数为 592.10 MiB，恢复时延 P95 为 354.90 ms；逐块配对差的中位数（AIOS 减 Docker）为 -2087.22 ms，Wilcoxon 符号秩检验 p 值 0.0020（10 个配对块）。Docker 在 N=128 的这个组有 20 次失败运行，每次均记录到进程数配额 `pids.max`（768）的触顶事件，该组不给出 Docker 的读数；其最高的完整组为 N=64。裸 Python 子进程的恢复时延 P95 为 32.39 ms。

Ray 自 N≥32 起的 3 个组（N=32、64、128）共有 60 次失败运行：N=32 的 20 次运行每次均记录到内存上限 OOM 击杀与进程数配额 `pids.max`（768）的触顶事件；N=64 的 20 次运行每次均记录到内存上限 OOM 击杀，其中 13 次同时记录到进程数配额 `pids.max`（768）的触顶事件；N=128 的 20 次运行每次均记录到内存上限 OOM 击杀，均未记录到进程数配额 `pids.max`（768）的触顶事件。这些组不给出 Ray 的读数；其最高的完整组为 N=16。在 Ray 最高的完整密度 N=16 下，Tree PSS 中位数为 AIOS 21.68 MiB、Ray 1402.42 MiB，恢复时延 P95 为 AIOS 2.36 ms、Ray 765.48 ms。

这一差距反映的是“容器启动路径”与“常驻执行体就绪路径”之差，其前提是 AIOS 臂在启动前即已处于约束之内（第 3.1 节）。

### 5.5 噪声邻居下的公平性与尾延迟

**设定。** 两个后台负载持续占用 CPU 与内存，同时提交 16 个急件，SLO 阈值 200 ms。急件被划分为四个等需求租户，Jain 公平指数以各租户在 SLO 内完成的急件数为基。

![图 2 噪声邻居下的急件延迟累积分布与 SLO 阈值](figures/fig2_fairness_psi.svg)

**图 2**（`fig2_fairness_psi`，Track B2）：噪声邻居下急件完成时延的累积分布与 SLO 阈值线，对照 LangGraph、AutoGen 与直接 `asyncio`。

**读数。** 急件完成时延的 P95 为 AIOS 399.23 ms、LangGraph 306.23 ms、AutoGen 300.40 ms、直接 `asyncio` 304.66 ms；P99 依次为 527.71 ms、338.03 ms、328.95 ms、380.08 ms。Jain 公平指数中位数为 AIOS 0.979（95% CI [0.964, 0.983]）、LangGraph 0.970、AutoGen 0.980、直接 `asyncio` 0.978（“无定义”表示该臂在任何一轮都没有租户在 SLO 内完成）。AIOS 相对 LangGraph 的逐块配对差中位数为 -34.84 ms，Wilcoxon 符号秩检验 p 值 0.0195。

### 5.6 故障隔离矩阵与零重放恢复

**设定。** 一张含 8 个健康分支与一个故障分支的图在运行中注入五类故障：F1 叶子内存超限引发的 OOM 击杀，F2 进程数超限，F3 超时后的强制终止，F4 进程被 `SIGKILL`，F5 协调者在副作用落盘边界之后被 `SIGKILL` 并重启恢复。F1 至 F4 由评测器注入到一个有界的专属子 cgroup。

![图 3 F1 至 F5 故障隔离矩阵](figures/fig3_fault_recovery.svg)

**图 3**（`fig3_fault_recovery`，Track B3）：F1 至 F5 下各运行时健康分支完成率中位数的热图（F5 为协调者被 `SIGKILL` 后的恢复），单元取该臂已计量样本的中位数，对照 LangGraph、AutoGen 与 Ray。图中 F5 一列 AIOS 的三个单元对应下文所述未完成的恢复。

**读数。** F1 至 F4 下健康分支完成率的中位数（AIOS / LangGraph / AutoGen / Ray）依次为：F1 100.0% / 100.0% / 100.0% / 100.0%，F2 100.0% / 100.0% / 100.0% / 100.0%，F3 100.0% / 100.0% / 100.0% / 100.0%，F4 100.0% / 100.0% / 100.0% / 100.0%。F5 下 AIOS 恢复后的健康分支完成率中位数只有 0.0%，累计重复副作用 0 次；健康分支未完成，这一组的时延与配对差不构成性能结论，本报告不予给出。同一故障下对照臂的健康分支完成率中位数为 LangGraph 100.0%、AutoGen 100.0%、Ray 100.0%，累计重复副作用为 20 / 20 / 20 次。全部对照臂均完成全部故障组。

F1 至 F4 检验的是运行时对“同批任务中某一分支失败”的包容性；F5 检验的是恢复语义。

**同一主机上的配对复测。** 上述 `F5` 读数出自诊断运行的构建（提交 `a7ebe9380d7a`）。在验收提交 `79f803037ec8` 上，同一目标机以相同的资源上限（内存 1450 MiB、进程数 768）重跑了该故障类的 3 个配对，共 12 条样本，每个配对 1 轮 ABBA、预热 0 轮；评测器对它的定位是「Independent target diagnostic smoke; not N7 certification and not the full ABBA benchmark.」。AIOS 6 次运行全部恢复 8 / 8 条健康分支、重复副作用 0 次；LangGraph、AutoGen、Ray 的运行次数为 2 / 2 / 2，恢复的健康分支数为 8 / 8 / 8（满额 8），重复副作用为 1 / 1 / 1 次。复测只说明恢复与幂等的正确性，样本量不足以支撑时延统计；诊断运行中旧构建的 `F5` 结果原样保留，不被复测覆盖。

### 5.7 密封 memfd 共享上下文与跨进程 IPC

**设定。** 一个发布者共享一段上下文，N 个独立读者进程并发读取并校验内容哈希。AIOS 臂经 `sealed-arena` 传输（密封 `memfd` 经 `SCM_RIGHTS` 传至各读者进程）；对照臂以 `process-payload` 方式按值投递。

![图 4 共享上下文的 Tree PSS 随并发读者数的变化](figures/fig4_shared_context_ipc.svg)

**图 4**（`fig4_shared_context_ipc`，Track B4）：共享上下文的 Tree PSS 中位数随并发读者数的变化（图题注明上下文字节数），对照 LangGraph 与 AutoGen。

**读数。** 在 32 个读者、载荷 8 MiB 时，Tree PSS 中位数为 AIOS 529.08 MiB（95% CI [529.06, 529.09] MiB）、LangGraph 566.65 MiB、AutoGen 539.33 MiB。读者数由 2 增至 32 时，AIOS 的 Tree PSS 比为 6.06×，LangGraph 为 4.18×。跨进程传递的线上字节为 8.8 KiB，接收端控制字节为 8.8 KiB，AIOS 的载荷参数字节为 0.00 MiB；对照臂按值投递的载荷参数字节为 LangGraph 256.00 MiB、AutoGen 256.00 MiB。

### 5.8 前缀路由流式推理与真实模型配对

**设定。** B5A 让 128 个并发请求携带按租户共享的系统前缀调用流式模型服务，供应商为确定性回环夹具，计量首 Token 时延（TTFT）。

![图 5 前缀路由流式推理的 TTFT](figures/fig5_llm_prefix_and_e2e.svg)

**图 5**（`fig5_llm_prefix_and_e2e`，Track B5A）：并发前缀路由的 TTFT P95，对照 LangGraph 与 AutoGen。

**读数。** B5A 的 TTFT P95 为 AIOS 162.10 ms、LangGraph 864.99 ms、AutoGen 538.64 ms。真实付费模型配对 B5B 未执行，模型 Token 口径留空不表；本节因此不含真实供应商的端到端时延。

### 5.9 消融、单任务裸开销与前后对照

**设定。** 消融以完整系统为 A0，逐项关闭单个机制：A1 去掉 `memfd` 共享、A2 去掉 PSI 与 DRF、A3 去掉温热池、A4 改为 FIFO、A5 去掉前缀路由。A6 审计无竞争下单任务的裸开销：AIOS 臂由原生执行器在受控 cgroup 中一次性执行同一工具并等待已验证结果，对照臂为处理同一请求的裸 Python 子进程。前后对照原以同一目标平台上封存的 Baseline v0 为锚；本次 Baseline v0 产自开发机，跨主机求差没有意义，故不给出前后差值。

![图 6 单任务裸开销](figures/fig6_ablation_overhead.svg)

**图 6**（`fig6_ablation_overhead`，Track B6）：A6 单任务裸开销的中位时延，AIOS 与裸 Python 子进程。

**读数。** A6 的中位时延为 AIOS 4.92 ms（P95 11.24 ms）、裸 Python 子进程 34.08 ms（P95 36.62 ms），逐块配对差中位数为 -29.16 ms，Wilcoxon 符号秩检验 p 值 0.0020；Tree PSS 中位数为 AIOS 19.96 MiB、裸 Python 子进程 16.11 MiB。Baseline v0 的身份为 `developer_measurement`：产自开发机（主机 `lululu-TX-Gaming-FX608LM-FX608LM`，内核 `Linux-7.0.0-44-generic-x86_64-with-glibc2.43`，提交 `74c2902b1ca1`），与官方目标平台的主机、内核均不同。本报告因此不做 v0 到当前版本的前后差值，也不在任何跨主机的读数之间求差。

v3 阶段在同主机（`tianhuoyun`）补齐了 `v0`（`74c2902`）到 `v3`（`401d3db`）的配对 A6 演进及 `A0–A5` 全档探针（表 5）：开启全机制较早期基线下降 25.81%，关闭 `memfd` 共享（A1）令线缆传输激增 3731.6×，关闭前缀路由（A5）使命中率由 53.1% 跌至 40.6%。

### 5.10 局限性与有效性威胁

**构造效度。** 负载为有界合成负载，工具调用为纯计算任务，B5A 采用确定性回环夹具，TTFT 不含真实推理排队。本次主基准为验收前诊断运行，竞品限额失败与旧构建未完成的 `F5` 恢复均如实保留。真实付费模型配对 B5B 未执行，密封 `memfd` 共享不折算为模型 Token 节省。

**内部与外部效度。** 对照臂经统一批处理适配器驱动，多重比较未作校正故附 Wilcoxon p 值；全部结论限于单节点环境，不覆盖多机分布式 Ray。B1 对照臂高密度缺失反映共享配额约束而非无限制上限。N3 读时延门禁在目标机与开发机上都未达标，是已知的未达标项（第 4.2 节）。v3 在开发机（非验收证据，`401d3db`）通过该门禁后，目标机仍为 `26.648 ms`（同期极简 C loopback 对照亦全部超时延上限），且跟进提交 `ce754b0` 的开发机（非验收证据）复测亦出现延迟波动；除 A6 同机配对 ABBA 外，其余 v3 数据暂为诊断探针而非多轮全量 ABBA。

**安全边界。** 目标机因缺失 Landlock 由等效 namespace/`pivot_root`/seccomp 强隔离兜底，但未经形式化验证，不等同于按路径授权；模型服务隔离密钥暴露面，不防御提示注入，也不对真实任务成功率作断言。`aios-harmony` 闭环演化当前覆盖任务 CPU 配额与退化回滚，PSI 阈值、权重与热池规模调参尚待后续接入；B2 诊断样本触发冻结超时撤销 59 次而实际冻结 0 次（A4 探针观测到 1 次），持久重压下稳态抢占仍待长跑量化。

## 6 可复现附录与评审条款自查

### 6.1 复现步骤

以下命令在目标平台上自仓库根目录执行，尖括号处为本地路径或标签；验收须在空证据目录下运行。

```bash
# 1) 一键离线验收；--allow-landlock-enosys 只把 Landlock 如实记为降级（passed=false），不是放行
tools/FINAL_CHECK_RUST.sh --release-soak --keep-workdir --allow-landlock-enosys --evidence-dir <ACCEPTANCE_DIR>
# 2) 独立评测环境
uv venv --python 3.12 benchmarks_v2/.bench-venv
uv pip install --python benchmarks_v2/.bench-venv/bin/python -r benchmarks_v2/requirements.in
```

```bash
# 3) 运行评测：全量验收通过时以 --tianhuoyun-evidence 绑定同一份 N0 与 N7（正式测量）
P="$PWD/benchmarks_v2/.bench-venv/bin/python"
systemd-run --user --wait --pipe --collect -p Delegate=yes --working-directory="$PWD" \
  "$P" -B benchmarks_v2/run_all.py --source "$SRC" --artifacts "$ARTIFACTS" \
  --docker-image python@sha256:<IMAGE_DIGEST> --context-transport sealed-arena \
  --tianhuoyun-evidence <ACCEPTANCE_DIR> --tag <RUN_TAG>
# 4) 汇总、出图并封存；N7 未全部通过时去掉 --tianhuoyun-evidence 作诊断运行，含失败样本的集合会被如实拒绝封存
"$P" -B benchmarks_v2/analyze.py benchmarks_v2/results/<RUN_TAG>
"$P" -B benchmarks_v2/plot_report.py benchmarks_v2/results/<RUN_TAG>
"$P" -B benchmarks_v2/seal_results.py benchmarks_v2/results/<RUN_TAG>
```

```bash
# 5) 自检与绑定检查：N7 仅 N3 读时延门禁未过，基准为验收主机上的诊断运行；--check 同时核对已落盘终稿与图件
python3 docs/render_report_metrics.py --self-test
python3 docs/render_report_metrics.py --check \
  --allow-n3-latency-only-fail --diagnostic-benchmark \
  --summary benchmarks_v2/results/<DIAGNOSTIC_RUN>/benchmark/summary.json \
  --qa <ACCEPTANCE_DIR>/N7/final_summary.json --kernel-gates <ACCEPTANCE_DIR>/N2/phase2_kernel_gates.json \
  --local-qa <DEV_ACCEPTANCE_DIR>/N7/final_summary.json --local-gates <DEV_ACCEPTANCE_DIR>/N2/phase2_kernel_gates.json \
  --baseline <BASELINE_DIR>/summary.json --f5-retest <F5_RETEST_DIR> \
  --figures-dir benchmarks_v2/results/<DIAGNOSTIC_RUN>/benchmark/figures \
  --v3-bundle benchmarks_v2/results/v3-401d3db
```

```bash
# 6) 终版落盘：渲染报告，并把 fig1..fig6.svg 从经 EVIDENCE.sha256 核对的样本集安装到 docs/figures/（副本复核 SHA-256）
python3 docs/render_report_metrics.py --write \
  --allow-n3-latency-only-fail --diagnostic-benchmark \
  --summary benchmarks_v2/results/<DIAGNOSTIC_RUN>/benchmark/summary.json \
  --qa <ACCEPTANCE_DIR>/N7/final_summary.json --kernel-gates <ACCEPTANCE_DIR>/N2/phase2_kernel_gates.json \
  --local-qa <DEV_ACCEPTANCE_DIR>/N7/final_summary.json --local-gates <DEV_ACCEPTANCE_DIR>/N2/phase2_kernel_gates.json \
  --baseline <BASELINE_DIR>/summary.json --f5-retest <F5_RETEST_DIR> \
  --figures-dir benchmarks_v2/results/<DIAGNOSTIC_RUN>/benchmark/figures \
  --v3-bundle benchmarks_v2/results/v3-401d3db
```

### 6.2 评审条款自查

**表 4**　赛题条款 4.1 至 4.7 的实现落点与证据

| 条款 | 赛题要求 | 实现落点 | 报告证据位 |
|---|---|---|---|
| 4.1 | 基于 openEuler 等至少一个国内主流开源操作系统开发 | 目标平台 `tianhuoyun` 实测，发行版 `openEuler 24.03 (LTS)` | N0 指纹 `produced` · 验收 `FAILED` · 内核能力门禁 `5` / `6`，Landlock `FAIL`（第 4.3 节） |
| 4.2 | 任务依赖、动态生成任务、资源感知调度 | `aios-workflow` 动态 DAG；`aios-scheduler` 衰减赤字 DRF 与 PSI 闭环 | 图 2 · 图 5 · 第 3.3 节 |
| 4.3 | 统一 Agent 执行抽象：生命周期、状态转换、与 OS 资源的关系 | ACB 绑定 cgroup v2 叶子；`AgentState` 状态机；`cgroup.freeze` 回执 | 图 1 · 第 3.1 与 3.2 节 · N2 `produced` |
| 4.4 | Agent 执行容错，隔离单体 Agent 故障 | 纵深沙箱（`ENOSYS` 等效隔离见第 4.3 节）、OOM 精确归类、WAL 租约核对 | 图 3 · N6 `produced` |
| 4.5 | 高效上下文管理：复用、压缩、隔离 | 密封 `memfd` 共享区、`structural_budget_view`、上下文访问控制 | 图 4 |
| 4.6 | 复杂多智能体场景的可用性与稳定性 | 六条赛道真实基线评测与发布级 soak | 第 5 节 · `pass` |
| 4.7 | Agent 间高效通信 | `aios-ipc` 有界 Mailbox 与 `SCM_RIGHTS` 通道 | 第 5.7 节的线上字节 |

## 参考

- A. Ghodsi, M. Zaharia, B. Hindman, A. Konwinski, S. Shenker, I. Stoica. Dominant Resource Fairness: Fair Allocation of Multiple Resource Types. NSDI 2011.
- R. Jain, D. Chiu, W. Hawe. A Quantitative Measure of Fairness and Discrimination for Resource Allocation in Shared Computer Systems. DEC Technical Report TR-301, 1984.
- D. G. Thaler, C. V. Ravishankar. Using Name-Based Mappings to Increase Hit Rates. IEEE/ACM Transactions on Networking, 6(1), 1998.
- P. Moritz, R. Nishihara, et al. Ray: A Distributed Framework for Emerging AI Applications. OSDI 2018.
- Q. Wu, G. Bansal, et al. AutoGen: Enabling Next-Gen LLM Applications via Multi-Agent Conversation. arXiv:2308.08155, 2023.
- K. Mei, X. Zhu, W. Xu, W. Hua, M. Jin, et al. AIOS: LLM Agent Operating System. arXiv:2403.16971, 2024.
- Linux Kernel Documentation: Control Group v2, Pressure Stall Information, Landlock LSM, `memfd_create(2)`, `clone3(2)`.
- LangGraph 文档与开源实现（github.com/langchain-ai/langgraph）。
