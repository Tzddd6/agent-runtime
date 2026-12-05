# AIOS Agent Runtime：面向多智能体的操作系统级执行时

> **赛事**：2026 年全国大学生计算机系统能力大赛—操作系统设计赛—中西部与华南区域赛—功能挑战赛道｜A 级赛题：面向多智能体的操作系统级执行时（Agent Runtime）
>
> **证据绑定**：本报告的全部验收与性能数值由 `docs/render_report_metrics.py` 从官方目标平台的验收与基准证据自动绑定；占位符无法解析、证据不属于官方目标平台、或 AIOS 臂在任一计划组缺失，即拒绝渲染，对照臂未完成的组不给出其读数并如实披露原因；开发机证据只用于第 4.3 节的内核能力对照（非验收证据）。<!-- if benchmark.status == official -->目标平台 `{{summary.provenance.target_platform}}`（`{{summary.provenance.platform_role}}`）｜主机 `{{summary.provenance.hardware_fingerprint.hostname}}`｜内核 `{{summary.provenance.hardware_fingerprint.kernel_release}}`｜发行版 `{{summary.provenance.hardware_fingerprint.os_release.pretty_name}}`｜<!-- elif benchmark.status == diagnostic -->官方目标平台 `{{benchmark.target_platform}}`；基准为验收主机上的**诊断运行**（构建 `{{benchmark.build_commit | short_sha(12)}}`，非验收提交 `{{benchmark.accepted_commit | short_sha(12)}}`，第 4.2 节）｜主机 `{{benchmark.hostname}}`｜内核 `{{benchmark.kernel_release}}`｜发行版 `{{benchmark.os_release.pretty_name}}`｜<!-- /if -->验收结论 `{{qa.overall}}`<!-- if verdict.status == latency_only_fail -->，唯一未过项为 N3 读时延门禁（第 4.2 节）<!-- /if -->｜内核能力门禁 `{{gates.gates | count_passed}}` / `{{gates.gates | count}}` 项通过（Landlock `{{qa.landlock_abi.passed | str}}`，`{{qa.landlock_abi.status | str}}`）。

## 摘要

现有的多智能体系统把 Agent 实现为应用框架里的协程、线程或对象。内核看不到“谁在持有资源”，统一调度、上下文复用、故障隔离与系统级控制便只能在应用层被模拟，而应用层给不出硬保证。我们把这一缺口定义为**身份问题**而非功能问题，并提出「AI OS 居民证」抽象：每个 Agent 拥有内核可寻址的身份（Agent 控制块绑定 cgroup v2 实体）、明确的权利（多维资源配额与调度优先级）和对应的义务（受限沙箱、可被暂停与回收）。其骨架由五个真实内核机制构成：以 `clone3(CLONE_INTO_CGROUP)` 原子入组的纵深沙箱执行体、基于 `cgroup.freeze` 并校验内核回执的真·暂停、PSI 压力闭环可抢占调度、密封 `memfd` 零拷贝共享上下文及其 `SCM_RIGHTS` 跨进程传递，以及以 WAL 租约核对实现确定性裁决的可恢复动态 DAG。系统由 12 个 Rust crate 组成，以 `aiosd` 加薄的原生 Python SDK（`_aios_native`）为唯一主路径，全程离线可复现构建。

我们在官方目标平台的验收主机上对标 LangGraph、AutoGen、Ray、Docker 与直接 `asyncio` 五类真实基线：每个样本独立子进程、独立 cgroup v2 叶子、事件推送计时，交叉 ABBA 配对重复，覆盖六条赛道。<!-- if benchmark.status == diagnostic -->本次基准是验收之前完成的一次诊断运行（{{benchmark.samples | comma_int}} 条原始样本），不是正式认证测量，身份与范围见第 4.2 节。<!-- /if -->核心成绩如下；比值一律定义为“对照臂 / AIOS”，大于 1 表示 AIOS 占优。

- **沙箱密度与启停（B1）**：{{summary.tracks.B1.groups[pair=aios+docker,agents=32].parameters.agents | int}} 个常驻隔离执行体下，冷就绪 P95 为 AIOS {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.p95 | ns_to_ms(2)}}、Docker {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.latency_ns.p95 | withheld_as(—) | ns_to_ms(2)}}，比值 {{ratio(summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.latency_ns.p95, summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.p95) | withheld_as(—) | x(1)}}；单参与者被 `SIGKILL` 后至替代者完成首个已验证工作的 P95 为 AIOS {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.restart_to_verified_work_ns.p95 | ns_to_ms(2)}}、Docker {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.restart_to_verified_work_ns.p95 | withheld_as(—) | ns_to_ms(2)}}、裸 Python 子进程 {{summary.tracks.B1.groups[pair=aios+python,agents=32].arms.python.restart_to_verified_work_ns.p95 | withheld_as(—) | ns_to_ms(2)}}。
<!-- if view.B1.status != measured -->
- **对照臂未完成的如实披露（B1）**：AIOS 臂在 B1 的全部 {{view.B1.aios.complete_groups | int}} 个计划组完整计量<!-- if view.B1.python.status != complete -->；{{view.B1.python.brief | str}}<!-- /if --><!-- if view.B1.docker.status != complete -->；{{view.B1.docker.brief | str}}<!-- /if --><!-- if view.B1.ray.status != complete -->；{{view.B1.ray.brief | str}}，对比取其最高的完整组<!-- /if -->。
<!-- /if -->
- **噪声邻居公平性（B2）**：{{summary.tracks.B2.groups[pair=aios+langgraph].parameters.background | int}} 个后台负载挤占、SLO 阈值 {{summary.tracks.B2.groups[pair=aios+langgraph].parameters.slo_ms | int}} ms 时，{{summary.tracks.B2.groups[pair=aios+langgraph].parameters.urgent | int}} 个急件的完成时延 P95 为 AIOS {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.urgent_completion_ns.p95 | ns_to_ms(2)}}、LangGraph {{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.urgent_completion_ns.p95 | ns_to_ms(2)}}、AutoGen {{summary.tracks.B2.groups[pair=aios+autogen].arms.autogen.urgent_completion_ns.p95 | ns_to_ms(2)}}、直接 `asyncio` {{summary.tracks.B2.groups[pair=aios+asyncio].arms.asyncio.urgent_completion_ns.p95 | ns_to_ms(2)}}；AIOS 的四租户 SLO 公平指数（Jain）中位数 {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.jain_index.median | fixed(3)}}。
- **故障隔离与零重放恢复（B3）**：<!-- if view.B3.recovery_status == verified -->协调者被 `SIGKILL` 后重启恢复，累计重复副作用（AIOS / LangGraph / AutoGen / Ray）为 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.duplicate_effects | int}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.duplicate_effects | withheld_as(—) | int}} 次；AIOS 恢复后健康分支完成率中位数 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.healthy_branch_rate.median | pct(1)}}，恢复时延中位数 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.latency_ns.median | ns_to_ms(2)}}。<!-- else -->本次评测所用构建在协调者被 `SIGKILL` 后未能完成恢复：故障类 {{view.B3.aios.unfinished_work_at | join}} 下 AIOS 恢复后的健康分支完成率中位数仅为 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.healthy_branch_rate.median | pct(1)}}（该组不给出时延与配对统计）；同一故障下对照臂为 LangGraph {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}}、AutoGen {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}}、Ray {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}。<!-- /if --><!-- if benchmark.status == diagnostic -->同一主机上对验收提交 `{{retest.commit | short_sha(12)}}` 的 `{{retest.fault | str}}` 配对复测（{{retest.records | int}} 条样本，单轮、非完整 ABBA）中，AIOS {{retest.arms.aios.runs | int}} 次运行全部恢复 {{retest.arms.aios.healthy_completed | int}} / {{retest.healthy_total | int}} 条健康分支、重复副作用 {{retest.arms.aios.duplicate_effects | int}} 次，LangGraph、AutoGen、Ray 恢复的健康分支数为 {{retest.arms.langgraph.healthy_completed | int}} / {{retest.arms.autogen.healthy_completed | int}} / {{retest.arms.ray.healthy_completed | int}}（满额 {{retest.healthy_total | int}}），重复副作用为 {{retest.arms.langgraph.duplicate_effects | int}} / {{retest.arms.autogen.duplicate_effects | int}} / {{retest.arms.ray.duplicate_effects | int}}（第 5.6 节）。<!-- /if -->
- **共享上下文（B4）**：{{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.consumers | int}} 个读者并发读取 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.bytes | bytes_to_mib(0)}} 上下文时，Tree PSS 为 AIOS {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.pss_bytes.median | bytes_to_mib(2)}}、LangGraph {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.langgraph.pss_bytes.median | bytes_to_mib(2)}}、AutoGen {{summary.tracks.B4.groups[pair=aios+autogen,consumers=32,bytes=8388608].arms.autogen.pss_bytes.median | bytes_to_mib(2)}}；读者数放大 {{ratio(summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.consumers, summary.tracks.B4.groups[pair=aios+langgraph,consumers=2,bytes=8388608].parameters.consumers) | x(0)}}，AIOS 的 Tree PSS 仅放大 {{ratio(summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.pss_bytes.median, summary.tracks.B4.groups[pair=aios+langgraph,consumers=2,bytes=8388608].arms.aios.pss_bytes.median) | x(2)}}。
- **前缀路由流式推理（B5A）**：{{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].parameters.concurrency | int}} 并发回环流式调用的 TTFT P95 为 AIOS {{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].arms.aios.request_ttft_ns.p95 | ns_to_ms(2)}}、LangGraph {{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].arms.langgraph.request_ttft_ns.p95 | ns_to_ms(2)}}、AutoGen {{summary.tracks.B5A.groups[pair=aios+autogen,concurrency=128].arms.autogen.request_ttft_ns.p95 | ns_to_ms(2)}}<!-- if view.B5B.status == measured -->；真实模型配对（B5B）端到端中位时延 AIOS {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median | ns_to_ms(0)}}、LangGraph {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.langgraph.latency_ns.median | ns_to_ms(0)}}<!-- elif view.B5B.status == not_run -->；真实付费模型配对 B5B 未执行，模型 Token 口径留空不表<!-- else -->；真实付费模型配对 B5B 未全部完成，本报告不给出其读数<!-- /if -->。
- **单任务裸开销（B6，A6）**：无竞争单任务的中位时延为 AIOS {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median | ns_to_ms(2)}}、裸 Python 子进程 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median | ns_to_ms(2)}}。隔离与可恢复能力的固定成本如实列出，不做隐藏。
- **离线交付验收**：`FINAL_CHECK_RUST.sh --release-soak` 结论 `{{qa.overall | str}}`<!-- if verdict.status == passed -->，{{verdict.steps_passed | int}} 个步骤全部通过<!-- elif verdict.status == latency_only_fail -->：{{verdict.steps_passed | int}} / {{verdict.steps_total | int}} 个步骤通过，唯一未过项是 N3 的 {{n3.read_batches[concurrency_requested=160].concurrency_requested | int}} 并发读时延门禁（P95 {{verdict.n3_p95_ms | fixed(3)}} ms，上限 {{verdict.n3_limit_ms | fixed(1)}} ms，第 4.2 节）<!-- /if -->；交付清单校验 {{qa.manifest.verified_files | comma_int}} 个文件；内核能力门禁 {{gates.gates | count_passed}} / {{gates.gates | count}} 项通过，Landlock 因目标内核未提供（{{qa.landlock_abi.status | str}}）如实记为不支持、不计入通过（第 4.3 节）。

<!-- if v3.status == bound -->- **AIOS v3 架构突破与双端演进（提交 `{{v3.commit | short_sha(7)}}` / 跟进 `{{v3.followup_commit | short_sha(7)}}`，详见第 4.2 与 5.9 节表 5）**：面向 v2 瓶颈落地五大内核级跃升——Linux 原生 `PSI POLLPRI` 触发加 `cpu.weight` 权重隔离与超时撤销、崩溃安全 Group-Commit WAL、按需 `exec` 解耦的原生 `aios-worker-v3` 封印只读 `memfd` 零拷贝消费者与 `clone3` CoW Zygote、`aiosd` 单 Tokio 收敛与 `SO_REUSEPORT`+`epoll` 零分配 HTTP 快速路径，以及 `aios-harmony` 实时反馈闭环。开发机（非验收证据，`{{v3.local.hostname | str}}`）N7 正式 `{{v3.local.overall | str}}`（N3 P95 {{v3.local.n3_p95_ms | fixed(3)}} ms ≤ {{v3.local.n3_gate_ms | fixed(1)}} ms、常驻 RSS {{v3.local.rss_max_mib | fixed(3)}} MiB、Landlock ABI {{v3.local.landlock_abi | int}}）；目标机 `tianhuoyun`（`openEuler 24.03`，Kernel `{{v3.target.kernel | str}}`）同提交下唯一失败项仍为 N3（{{v3.target.n3_p95_ms | fixed(3)}} ms，同期极简 C loopback 对照 {{v3.c_loopback.over_limit | int}}/{{v3.c_loopback.runs | int}} 均超上限），同主机 A6 `R={{v3.a6.paired_blocks | int}}` 配对 ABBA 证明 `v0 → v3` 中位时延压降 {{v3.a6.reduction_pct | fixed(2)}}%（`p={{v3.a6.wilcoxon_p | pval}}`），诊断探针测得 B4 Tree PSS 较 LangGraph 压缩 {{v3.b4.langgraph_pss_ratio | x(2)}}、较 AutoGen 压缩 {{v3.b4.autogen_pss_ratio | x(2)}}。
<!-- /if -->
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

三类现有系统各占一端：应用层编排框架（LangGraph、AutoGen）有成熟的数据流与检查点语义，但执行体对内核不可见；通用 actor 运行时（Ray）有进程级隔离，资源额是逻辑预留而非内核强制；容器（Docker）隔离强，粒度却是容器而非 Agent，也不带调度语义。赛题参考方向中的 AIOS 把资源与 LLM 服务从智能体应用中隔离出来，交由统一的内核层承载；本系统与之一脉相承，以现有 Linux 内核机制直接为 Agent 的**执行体**赋予身份、隔离、可暂停与可恢复语义。表 1 按“默认核心路径”比较各运行时，可选拓展不计入，以免造成稻草人式对比。评测版本与镜像由证据绑定：LangGraph {{summary.provenance.packages.langgraph | str}}、AutoGen {{summary.provenance.packages.autogen-agentchat | str}}、Ray {{summary.provenance.packages.ray | str}}、Docker 镜像 {{summary.provenance.docker_image | str}}。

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

官方测试与验收只在目标平台上进行，报告不引用任何其他平台的验收或性能证据。流程为：以干净导出同步源码并用 `tools/verify_tree.py` 校验交付清单；运行 `tools/FINAL_CHECK_RUST.sh --release-soak` 完成环境指纹、清单校验、静态门禁、离线构建与测试、委派 cgroup v2 回归与独立冒烟；<!-- if benchmark.status == official -->再以其 release 产物运行评测并出图；<!-- /if -->最后为样本集生成校验清单 `EVIDENCE.sha256`。表 2 的每个取值均由验收摘要 `N7/final_summary.json`<!-- if verdict.status == latency_only_fail -->、N7 记录了摘要的阶段文件（SDK 契约矩阵除外：N7 未记其摘要，它以载明的二进制摘要锚定到验收产物）<!-- /if -->与基准 `summary.json` 动态绑定；<!-- if benchmark.status == official -->两份证据在主机、内核、发行版、源码提交与四个产物摘要上逐一核对；<!-- elif benchmark.status == diagnostic -->本次基准是在验收之前完成的诊断运行，绑定时逐项核对：其主机与内核同 N7 验收及 N0 环境指纹一致；原始样本写于 `{{benchmark.finished_at_utc}}`，早于验收开始的 `{{benchmark.acceptance_started_at_utc}}`；`{{benchmark.samples | comma_int}}` 条原始样本逐组重算并与汇总核对；包内 {{benchmark.manifest_entries | int}} 个文件逐一对照清单校验；包内自述为诊断、严格封存被拒（`{{benchmark.seal_refusal | str}}`）。<!-- /if -->报告所用图件逐一经该清单核对 SHA-256 后才被安装。

**表 2**　官方目标平台离线验收证据链

| 证据项 | 绑定值 |
|---|---|
| 目标平台 · 平台角色 | <!-- if benchmark.status == official -->`{{summary.provenance.target_platform \| str}}` · `{{summary.provenance.platform_role \| str}}`<!-- elif benchmark.status == diagnostic -->`{{benchmark.target_platform \| str}}` · 基准角色 `{{benchmark.role \| str}}`（诊断运行，非正式认证）<!-- /if --> |
| 主机 · 内核 · 发行版 | <!-- if benchmark.status == official -->`{{summary.provenance.hardware_fingerprint.hostname \| str}}` · `{{summary.provenance.hardware_fingerprint.kernel_release \| str}}` · `{{summary.provenance.hardware_fingerprint.os_release.pretty_name \| str}}`<!-- elif benchmark.status == diagnostic -->`{{benchmark.hostname \| str}}` · `{{benchmark.kernel_release \| str}}` · `{{benchmark.os_release.pretty_name \| str}}`<!-- /if --> |
| N7 所记主机 · 内核 · 发行版 | `{{qa.hardware_fingerprint.hostname \| str}}` · `{{qa.hardware_fingerprint.kernel_release \| str}}` · `{{qa.hardware_fingerprint.os_release.pretty_name \| str}}` |
| 发行版标识 · 版本 | <!-- if benchmark.status == official -->`{{summary.provenance.hardware_fingerprint.os_release.id \| str}}` · `{{summary.provenance.hardware_fingerprint.os_release.version_id \| str}}`<!-- elif benchmark.status == diagnostic -->`{{qa.hardware_fingerprint.os_release.id \| str}}` · `{{qa.hardware_fingerprint.os_release.version_id \| str}}`<!-- /if --> |
| CPU · 逻辑核 · 内存 | `{{qa.hardware_fingerprint.cpu_model_name \| str}}` · `{{qa.hardware_fingerprint.logical_cpus \| int}}` · `{{qa.hardware_fingerprint.memory_total_bytes \| bytes_to_gib(1)}}` |
| N0 环境指纹摘要 | <!-- if benchmark.status == official -->`{{summary.provenance.hardware_fingerprint.sha256 \| short_sha(12)}}`（与 N7 所记一致）<!-- elif benchmark.status == diagnostic -->`{{qa.hardware_fingerprint.sha256 | short_sha(12)}}`（N0 文件内容摘要，与 N7 所记一致；基准的主机名与内核同此指纹）<!-- /if --> |
| 源码绑定 | 分支 `{{qa.git.git_branch \| str}}` · 提交 `{{qa.git.git_commit \| short_sha(12)}}` · 工作树干净 |
| 交付清单 | 校验 `{{qa.manifest.verified_files \| comma_int}}` 个文件 · 清单 SHA-256 `{{qa.manifest.sha256 \| short_sha(12)}}` |
| 工具链 | `{{qa.toolchain.rustc \| str}}` · `{{qa.toolchain.cargo \| str}}` |
| 验收产物 SHA-256 | `aiosd` `{{qa.binaries[name=aiosd].sha256 \| short_sha(12)}}` · `aios-worker` `{{qa.binaries[name=aios-worker].sha256 \| short_sha(12)}}` · `aios-model-service` `{{qa.binaries[name=aios-model-service].sha256 \| short_sha(12)}}` · `_aios_native` `{{qa.binaries[name=_aios_native].sha256 \| short_sha(12)}}` |
| N1 构建清单 | `{{qa.evidence.N1.status \| str}}` |
| N2 Linux 加固回归 | `{{qa.evidence.N2.status \| str}}` |
| N3 Web 压测 | `{{qa.evidence.N3.status \| str}}`<!-- if verdict.status == latency_only_fail -->；门禁 {{verdict.n3_gates_passed \| int}} / {{verdict.n3_gates_total \| int}} 项通过，未过项 `{{verdict.n3_gate \| str}}`：P95 {{verdict.n3_p95_ms \| fixed(3)}} ms 对上限 {{verdict.n3_limit_ms \| fixed(1)}} ms，其中建连至写出 P95 {{verdict.n3_connect_write_p95_ms \| fixed(3)}} ms、写出至响应结束 P95 {{verdict.n3_after_write_p95_ms \| fixed(3)}} ms；{{verdict.n3_read_200 \| int}} / {{verdict.n3_read_total \| int}} 个请求均返回 HTTP 200<!-- /if --> |
| N4 原生冒烟 | `{{qa.evidence.N4.status \| str}}` |
| N5 特性验证 | `{{qa.evidence.N5.status \| str}}`<!-- if verdict.status == latency_only_fail -->；R6.7 特性验证 `{{verdict.r67_ok \| str}}`<!-- /if --> |
| N6 WAL 崩溃恢复与 SDK 契约 | `{{qa.evidence.N6.status \| str}}`<!-- if verdict.status == latency_only_fail -->；WAL 崩溃恢复中断点 {{verdict.wal_points_passed \| int}} / {{verdict.wal_points_total \| int}} 通过，SDK 契约矩阵 {{verdict.sdk_rows_passed \| int}} / {{verdict.sdk_rows_total \| int}} 通过<!-- /if --> |
| N7 版本绑定摘要 | `{{qa.evidence.N7.status \| str}}` · SHA-256 <!-- if benchmark.status == official -->`{{summary.provenance.acceptance_summary_sha256 \| short_sha(12)}}`<!-- elif benchmark.status == diagnostic -->`{{benchmark.n7_summary_sha256 \| short_sha(12)}}`<!-- /if --> |
| 验收结论 | `{{qa.overall \| str}}`<!-- if verdict.status == latency_only_fail -->（如实记录：唯一未过项为 N3 读时延门禁）<!-- /if --> |
| 基准身份 | <!-- if benchmark.status == official -->`{{summary.provenance.platform_role \| str}}`：与 N7 同主机、同提交、同四个产物摘要<!-- elif benchmark.status == diagnostic -->诊断运行（`{{benchmark.role \| str}}`，非正式认证）：构建提交 `{{benchmark.build_commit \| short_sha(12)}}`，验收提交 `{{benchmark.accepted_commit \| short_sha(12)}}`；原始样本 {{benchmark.samples \| comma_int}} 条（计量 {{benchmark.measured_samples \| comma_int}}、失败 {{benchmark.failed_samples \| int}}、预热 {{benchmark.warmup_samples \| int}}，其中失败 {{benchmark.warmup_failed \| int}}）；清单 {{benchmark.manifest_entries \| int}} 条全部核对；自述「{{benchmark.scope_statement \| str}}」<!-- /if --> |
| 能力档 · 降级能力 | `{{qa.capability_profile \| expect(openeuler-2403-landlock-enosys) \| str}}` · `{{qa.degraded_capabilities \| join}}` |
| 内核能力门禁（N2 实测） | `{{gates.gates \| count_passed}}` / `{{gates.gates \| count}}` 项通过 · 门禁整体 `{{gates.passed \| str}}` · 受理 `{{gates.accepted \| str}}` |
| 其中 Landlock 门禁 | `{{qa.landlock_abi.passed \| str}}` · `{{qa.landlock_abi.status \| str}}` · errno `{{qa.landlock_abi.errno \| int}}`（目标内核未提供，不计入通过） |
| 密封 `memfd` · `SCM_RIGHTS` 门禁证据 | 密封位 `{{gates.gates.sealed_memfd.evidence.seals \| int}}` · 写入被拒 `{{gates.gates.sealed_memfd.evidence.write_denied \| json}}` · `scm_rights` `{{gates.gates.scm_rights.passed \| str}}` |
| 交付校验沙箱探针（`ENOSYS` 等效路径） | 解包测试 `{{qa.zip_namespace_probe.zip_unpacked_test_passed \| str}}` · 沙箱内文件系统与 TCP 负向探针 `{{qa.zip_namespace_probe.isolated_filesystem_and_tcp_probes_passed \| str}}` · worker 回收 `{{qa.zip_namespace_probe.worker_reclaimed \| str}}` |
| 等效隔离回执 | `landlock_enforced` `{{qa.zip_namespace_probe.sandbox.landlock_enforced \| json}}` · `{{qa.zip_namespace_probe.sandbox.landlock_degradation \| str}}` · 命名空间 `{{qa.zip_namespace_probe.sandbox.namespaces_applied \| join}}` |
| 测试期望 | `{{qa.expectations.tests \| int}}` 项 · 允许跳过 `{{qa.expectations.skipped_allowed \| int}}` 项 |
| 凭据卫生 | 扫描发现 `{{qa.credentials.findings \| int}}` 项 |
| 报告图件 SHA-256（前 12 位，逐一经 `EVIDENCE.sha256` 核对） | 图 1 `{{figures.fig1_sandbox_density.sha256 \| short_sha(12)}}` · 图 2 `{{figures.fig2_fairness_psi.sha256 \| short_sha(12)}}` · 图 3 `{{figures.fig3_fault_recovery.sha256 \| short_sha(12)}}` · 图 4 `{{figures.fig4_shared_context_ipc.sha256 \| short_sha(12)}}` · 图 5 `{{figures.fig5_llm_prefix_and_e2e.sha256 \| short_sha(12)}}` · 图 6 `{{figures.fig6_ablation_overhead.sha256 \| short_sha(12)}}` |

验收步骤（N7 逐条记录）：共 {{verdict.steps_total | int}} 步，通过 {{verdict.steps_passed | int}} 步——{{verdict.step_results | str}}。<!-- if verdict.status == latency_only_fail -->验收止于 `{{verdict.failed_step | str}}`，其后不再有步骤记录；N4 原生冒烟因快速失败而未产出（`{{verdict.n4_status | str}}`）。

**未过项如实说明。** N3 对 `aiosd` 的 Web 压测共 {{verdict.n3_gates_total | int}} 项门禁，{{verdict.n3_gates_passed | int}} 项通过，未过的只有读时延门禁 `{{verdict.n3_gate | str}}`：在 {{n3.read_batches[concurrency_requested=160].concurrency_requested | int}} 并发读取下，自建连前至响应结束的时延 P95 为 {{verdict.n3_p95_ms | fixed(3)}} ms（P50 {{n3.read_batches[concurrency_requested=160].latency_http_200_ms.p50 | fixed(3)}} ms，P99 {{n3.read_batches[concurrency_requested=160].latency_http_200_ms.p99 | fixed(3)}} ms），门禁上限为 {{verdict.n3_limit_ms | fixed(1)}} ms；客户端侧分解为建连至写出 P95 {{verdict.n3_connect_write_p95_ms | fixed(3)}} ms、写出至响应结束 P95 {{verdict.n3_after_write_p95_ms | fixed(3)}} ms。同一轮里 {{verdict.n3_read_200 | int}} / {{verdict.n3_read_total | int}} 个请求均返回 HTTP 200，{{n3.read_batches[concurrency_requested=1000].concurrency_requested | int}} 并发批次的 P95 为 {{n3.read_batches[concurrency_requested=1000].latency_http_200_ms.p95 | fixed(2)}} ms 且 {{n3.read_batches[concurrency_requested=1000].http_200 | int}} 个请求全部返回 HTTP 200，并发提交为 {{n3.submit_batch.status_counts.200 | int}} 个返回 200、{{n3.submit_batch.status_counts.409 | int}} 个返回 409，合成标记泄漏 {{n3.synthetic_marker_leaks.responses | int}} / {{n3.synthetic_marker_leaks.pages | int}} / {{n3.synthetic_marker_leaks.artifacts | int}}，产物校验 `{{n3.artifact.zip_digest_verified | json}}`；评测器对该时延的记录口径为「{{n3.concurrency_observation | str}}」。门禁上限未放宽，验收结论因此保持 `{{qa.overall | str}}`，本报告不将其记为通过。<!-- /if -->

<!-- if v3.status == bound -->
**AIOS v3（提交 `{{v3.commit | short_sha(7)}}` / 跟进 `{{v3.followup_commit | short_sha(7)}}`）双端验收与同机实测验证。** 为评估第 3 至 4.1 节所引入的 v3 架构级优化，在逐文件通过 `SHA256SUMS` 校验（{{v3.manifest_entries | int}} 个文件）的独立 v3 证据集上补充核验，结果按“开发机—官方目标机—同机演进—诊断探针”严格分域呈示于表 5（仍严守既有门禁阈值与跨主机隔离铁律）。开发机（非验收证据，`{{v3.local.hostname | str}}`，内核 `{{v3.local.kernel | str}}`）运行完整门禁在原阈值下达成 `{{v3.local.overall | str}}`；官方目标机（`{{v3.target.hostname | str}}`，内核 `{{v3.target.kernel | str}}`）同一提交 N3 160 并发仍记为 `{{v3.target.overall | str}}`，同期同机极简 C loopback 对照在 {{v3.c_loopback.runs | int}} 次运行中全部超过门限（P95 {{v3.c_loopback.min_p95_ms | fixed(3)}}–{{v3.c_loopback.max_p95_ms | fixed(3)}} ms），从物理边界角度隔离了宿主机虚拟化建连与单客户端开销下限。

**表 5**　AIOS v3 双端门禁、同主机演进（`v0 → v3`）与目标机诊断探针实测汇览（严格按来源分域，不跨主机作差）

| 验证域 · 提交 | 口径与场景 | 核心实测读数 | 状态与说明 |
|---|---|---|---|
| 开发机门禁（非验收证据，`{{v3.commit \| short_sha(7)}}`） | `FINAL_CHECK_RUST.sh`（不改阈值，ABI {{v3.local.landlock_abi \| int}}） | N3 160 P95 {{v3.local.n3_p95_ms \| fixed(3)}} ms（阈值 {{v3.local.n3_gate_ms \| fixed(1)}} ms）· 160/1000 全 200 · RSS {{v3.local.rss_max_mib \| fixed(3)}} MiB · 冷启 {{v3.local.cold_start_ms \| fixed(3)}} ms · 恢复 {{v3.local.recovery_ms \| fixed(3)}} ms | `{{v3.local.overall \| str}}` · N6 SHA `{{v3.local.n6_matrix_sha256 \| short_sha(12)}}` |
| 目标机门禁（`tianhuoyun`，同一提交 `{{v3.commit \| short_sha(7)}}`） | 600 轮 release soak（Python 116 · SDK 24 · 等效 ZIP） | 内核能力 {{v3.target.gates_passed \| int}}/{{v3.target.gates_total \| int}}（Landlock ENOSYS {{v3.target.landlock_errno \| int}}）· N3 P95 {{v3.target.n3_p95_ms \| fixed(3)}} ms（建连至写 {{v3.target.n3_connect_write_p95_ms \| fixed(3)}} ms）· C 对照 {{v3.c_loopback.min_p95_ms \| fixed(2)}}–{{v3.c_loopback.max_p95_ms \| fixed(2)}} ms | `{{v3.target.overall \| str}}`（仅 N3 超限）· N6 SHA `{{v3.target.n6_matrix_sha256 \| short_sha(12)}}` |
| 同主机演进对照（`tianhuoyun`，`{{v3.a6.v0_commit \| short_sha(7)}}` → `{{v3.a6.v3_commit \| short_sha(7)}}`） | B6 A6 同主机配对 ABBA（`R={{v3.a6.paired_blocks \| int}}`） | AIOS 中位时延 {{v3.a6.v0_median_ms \| fixed(3)}} ms → {{v3.a6.v3_median_ms \| fixed(3)}} ms（相对降幅 {{v3.a6.reduction_pct \| fixed(2)}}%，`p={{v3.a6.wilcoxon_p \| pval}}`）· 对照 Python {{v3.a6.python_median_ms \| fixed(3)}} ms | 同物理机正式 ABBA，零跨机作差 |
| 目标机 B4 原生读者探针（`{{v3.commit \| short_sha(7)}}`） | `{{v3.b4.consumers \| int}}` 读者 × {{v3.b4.payload_mib \| int}} MiB 密封 `memfd`（`aios-worker-v3`） | AIOS Tree PSS {{v3.b4.aios_pss_bytes \| bytes_to_mib(2)}} vs LangGraph {{v3.b4.langgraph_pss_bytes \| bytes_to_mib(2)}}（{{v3.b4.langgraph_pss_ratio \| x(2)}}）/ AutoGen {{v3.b4.autogen_pss_bytes \| bytes_to_mib(2)}}（{{v3.b4.autogen_pss_ratio \| x(2)}}）· 线上 {{v3.b4.wire_bytes \| bytes_to_kib(2)}} · 载荷参数 {{v3.b4.payload_copy_bytes \| int}} B | 诊断探针（非完整 ABBA） |
| 目标机 B5A · B3 F5 · B1 探针（`{{v3.commit \| short_sha(7)}}`） | 前缀命中 · WAL 故障恢复 · N=8 启停 | B5A 命中 {{v3.b5a.aios_hits \| int}}/{{v3.b5a.aios_total \| int}}（{{v3.b5a.aios_hit_rate_pct \| fixed(1)}}%），时延 {{v3.b5a.aios_latency_ns \| ns_to_ms(2)}} vs {{v3.b5a.langgraph_latency_ns \| ns_to_ms(2)}} / {{v3.b5a.autogen_latency_ns \| ns_to_ms(2)}}；B3 F5 {{v3.b3_f5.aios_latency_ns \| ns_to_ms(2)}} vs {{v3.b3_f5.langgraph_latency_ns \| ns_to_ms(2)}} | 诊断探针 · B3 重复效应 {{v3.b3_f5.aios_dup \| int}} vs {{v3.b3_f5.langgraph_dup \| int}} |
| 目标机 B2 与 B6 消融（跟进提交 `{{v3.followup_commit \| short_sha(7)}}`） | 20 样本诊断（{{v3.b2.aios_runs \| int}} 轮 AIOS B2 + `A0–A5` 探针） | B2 耗时 {{v3.b2.aios_min_s \| fixed(2)}}–{{v3.b2.aios_max_s \| fixed(2)}} s（中位 {{v3.b2.aios_median_s \| fixed(2)}} s）vs LangGraph {{v3.b2.langgraph_min_s \| fixed(2)}}–{{v3.b2.langgraph_max_s \| fixed(2)}} s / AutoGen {{v3.b2.autogen_min_s \| fixed(2)}}–{{v3.b2.autogen_max_s \| fixed(2)}} s / asyncio {{v3.b2.asyncio_min_s \| fixed(2)}}–{{v3.b2.asyncio_max_s \| fixed(2)}} s；WAL {{v3.b2.wal_records \| int}} 记录 / {{v3.b2.wal_fsyncs \| int}} fsync（省 {{v3.b2.wal_fsyncs_saved \| int}} 次，批上限 {{v3.b2.wal_max_batch \| int}}） | 触发 {{v3.b2.psi_triggers \| int}} 次、超时撤销 {{v3.b2.psi_ack_timeouts \| int}} 次、确认冻结 {{v3.b2.psi_freezes \| int}} 次；B6 A1 关 `memfd` 线缆字节升 {{v3.b6.a1_wire_ratio \| x(1)}}、A5 关前缀命中降至 {{v3.b6.a5_hit_rate_pct \| fixed(1)}}% |
| 开发机跟进复测（非验收证据，`{{v3.followup_commit \| short_sha(7)}}`） | 两轮独立本地完整门禁复测 | N3 160 并发 P95 分别实测 {{v3.followup.local_n3_1_ms \| fixed(3)}} ms 与 {{v3.followup.local_n3_2_ms \| fixed(3)}} ms（超出 {{v3.local.n3_gate_ms \| fixed(1)}} ms），其余步全部通过 | 诚实记为未达标，不掩盖波动 |
<!-- /if -->
### 4.3 内核能力实测与优雅降级：宁可显式失败，不可伪造成功

内核能力以实测门禁为准，而不以文档或发行版说明为准。验收在同一委派 cgroup v2 根上直接探测六项原语。官方目标机的门禁记录为 {{gates.gates | count_passed}} / {{gates.gates | count}} 项通过、门禁整体 {{gates.passed | str}}、受理 {{gates.accepted | str}}（受理只表示该降级已被显式记录，不表示 Landlock 通过），能力档 {{qa.capability_profile | expect(openeuler-2403-landlock-enosys)}}，降级能力 {{qa.degraded_capabilities | join}}。其中 Landlock 门禁为 {{qa.landlock_abi.passed | str}}（{{qa.landlock_abi.status | str}}，errno {{qa.landlock_abi.errno | int}}）：该系统调用在目标内核上返回 ENOSYS，**Landlock 在官方目标平台上不受支持，本报告不主张其生效**。其余门禁逐项为 `freeze_thaw` {{gates.gates.freeze_thaw.passed | str}}、`pidfd_exit` {{gates.gates.pidfd_exit.passed | str}}、`cgroup_pressure` {{gates.gates.cgroup_pressure.passed | str}}、`sealed_memfd` {{gates.gates.sealed_memfd.passed | str}}、`scm_rights` {{gates.gates.scm_rights.passed | str}}，第 3 节的真·暂停、PSI 反馈与零拷贝共享所依赖的内核原语在目标平台上全部可用。

为区分“实现缺失”与“内核差异”，另在开发机（非验收证据，与官方验收同一提交 `{{local.git.git_commit | short_sha(12)}}`）运行同一验收与同一门禁：主机 `{{local.hardware_fingerprint.hostname}}`，内核 `{{local.hardware_fingerprint.kernel_release}}`，发行版 `{{local.hardware_fingerprint.os_release.pretty_name}}`，能力档 `{{local.capability_profile | expect(strict)}}`，门禁 `{{local_gates.gates | count_passed}}` / `{{local_gates.gates | count}}` 项通过，Landlock ABI 为 `{{local_gates.gates.landlock_abi.evidence.kernel_abi | int}}`。<!-- if local_verdict.status == latency_only_fail -->开发机上这同一轮验收的结论为 `{{local_verdict.overall | str}}`，同样只有 N3 读时延门禁未过（P95 {{local_verdict.n3_p95_ms | fixed(3)}} ms 对上限 {{local_verdict.n3_limit_ms | fixed(1)}} ms），其余 {{local_verdict.n3_gates_passed | int}} / {{local_verdict.n3_gates_total | int}} 项门禁通过。<!-- /if -->该对照只说明沙箱代码路径在提供 Landlock 的内核上能通过门禁，不提供任何性能或验收结论。

落到通用 Agent 执行体上：目标平台的纵深防御缺少 Landlock 的文件系统路径与网络端口约束，实际生效的是 cgroup v2 配额、`PR_SET_NO_NEW_PRIVS`、`setrlimit` 与可选 namespace。非严格策略把 ENOSYS 原因写入 `SandboxReport.landlock_degradation` 并保持 `landlock_enforced` 为假；`strict` 策略下 `apply` 直接返回错误而不执行。其余能力同样以实测为准：`cgroup.freeze`、PSI 与 `memfd` 密封在缺失时返回 `Unsupported` 或记录降级原因，委派根不可用时 fail-closed。

交付校验沙箱则不降级，而是换一条同样由内核强制的路径。工程交付物的校验（`Operation::ProjectZipVerify`）运行在专用的一次性 worker 中，要求无端口例外的 `strict` Landlock 策略；仅当 ABI 查询精确返回 `ENOSYS` 时改走经审计的等效隔离：必要时先进入 user namespace，再以 mount、network、PID 与 IPC namespace 切断挂载、网络与进程视图；tmpfs 上只读绑定解释器与系统库，可写挂载只有 `workspace` 与 `/dev/null`，`pivot_root` 后把根重挂为只读；随后丢弃全部能力，并以 seccomp 封禁套接字、挂载类系统调用与 `ptrace`。任一步失败即终止，回执记 `landlock_enforced=false` 与降级原因。目标机验收在沙箱内实测了这条路径：工作区可写，宿主文件读写与宿主 TCP 连接、监听均被拒（探针 {{qa.zip_namespace_probe.isolated_filesystem_and_tcp_probes_passed | str}}，worker 回收 {{qa.zip_namespace_probe.worker_reclaimed | str}}，回执 `landlock_enforced` 为 {{qa.zip_namespace_probe.sandbox.landlock_enforced | json}}）。这是内核强制的边界，但不是 Landlock，本报告不把它计入 Landlock。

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

评测框架位于独立的 `benchmarks_v2/`，依赖装于独立虚拟环境，不污染交付树。每次 `(track, param, round, arm)` 运行在独立子进程与独立 cgroup v2 叶子内，经 stdin 门控在进入 cgroup 之后才开始计量；采集整棵进程树的 `memory.peak`、`cpu.stat`、`pids.peak`、PSI 增量与 `/proc/<pid>/smaps_rollup` 的 Tree PSS。Docker 臂的各容器拥有独立 cgroup scope，其峰值之和以 `merged_memory_peak_upper_bound_bytes` 记为上界，而不冒充同步峰值。时间戳取自单调时钟并以事件触发，不做轮询。每个配对做交叉 ABBA：预热 {{summary.provenance.warmup_abba | int}} 轮，计量 {{summary.provenance.repeats_abba | int}} 轮，逐块计算两臂中位数之差，报告 Median、P50、P95、P99 与 95% CI（对中位数做 Bootstrap），配对差以 Wilcoxon 符号秩检验给出 p 值。失败样本不计入任何分布，配对块不足的组记为未完成：AIOS 臂在任何计划组出现缺失或失败即拒绝渲染；对照臂未完成的组不给出读数与配对统计（以「—」标示），原因取自证据如实披露。单样本的资源上限为内存 {{summary.provenance.sample_memory_ceiling_bytes | bytes_to_mib(0)}}、进程数 {{summary.provenance.sample_pids_ceiling | int}}；B2 另加 CPU 配额上限 {{summary.provenance.b2_cpu_milli_ceiling | comma_int}}（千分之一核）。

### 5.2 内部字节与真实 Token 的口径分离

本报告把两类“节省”严格分开，既不换算也不相加。

- **操作系统层面的字节**（进程内与进程间数据面）：Tree PSS、`memory.peak`、按值投递的载荷参数字节、`SCM_RIGHTS` 通道的线上字节与接收端控制字节，度量的是拷贝与传输（来自 B4）。
- **真实模型 Token**：仅来自分词器计数与付费供应商的用量回执，仅产生于 B5B 的配对 ABBA（同提示、零温度、固定随机种子，并设 Token 预算硬顶）；B4 的任何字节节省都不得解读为 Token 节省。

<!-- if view.B5B.status == measured -->本次评测的 B5B 已执行，真实 Token 口径取自该赛道的供应商用量回执。<!-- elif view.B5B.status == not_run -->本次评测的 B5B 未执行（评测器记录为未请求、未规划），模型 Token 口径留空不表。<!-- else -->本次评测的 B5B 未全部完成，本报告不给出其读数，真实模型 Token 口径留空不表。<!-- /if -->

### 5.3 评测设计与范围

**表 3**　六条赛道的设计、契约键与评测器自声明范围（范围原文取自 `provenance.scope_limits`）

| 赛道 | 对照臂 | 计划配对组 | 状态 | 主要契约键 | 评测器声明范围（原文） |
|---|---|---|---|---|---|
| B1 沙箱密度与启停 | Docker · Python 子进程 · Ray | `{{view.B1.planned_groups \| int}}` | <!-- if view.B1.status == measured -->完整（AIOS {{view.B1.aios.complete_groups \| int}}/{{view.B1.groups \| int}}）<!-- else -->AIOS 完整（{{view.B1.aios.complete_groups \| int}}/{{view.B1.groups \| int}}）；对照臂 {{view.B1.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `latency_ns` · `restart_to_verified_work_ns` · `pss_bytes` | `{{summary.provenance.scope_limits.B1 \| str}}` |
| B2 噪声邻居公平性 | LangGraph · AutoGen · 直接 asyncio | `{{view.B2.planned_groups \| int}}` | <!-- if view.B2.status == measured -->完整（AIOS {{view.B2.aios.complete_groups \| int}}/{{view.B2.groups \| int}}）<!-- else -->AIOS 完整（{{view.B2.aios.complete_groups \| int}}/{{view.B2.groups \| int}}）；对照臂 {{view.B2.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `urgent_completion_ns` · `jain_index` | `{{summary.provenance.scope_limits.B2 \| unset_as(评测器未声明) \| str}}` |
| B3 故障隔离与恢复 | LangGraph · AutoGen · Ray | `{{view.B3.planned_groups \| int}}` | <!-- if view.B3.status == measured -->完整（AIOS {{view.B3.aios.complete_groups \| int}}/{{view.B3.groups \| int}}）<!-- else -->AIOS 完整（{{view.B3.aios.complete_groups \| int}}/{{view.B3.groups \| int}}）；对照臂 {{view.B3.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `healthy_branch_rate` · `duplicate_effects` | `{{summary.provenance.scope_limits.B3 \| str}}` |
| B4 共享上下文与 IPC | LangGraph · AutoGen | `{{view.B4.planned_groups \| int}}` | <!-- if view.B4.status == measured -->完整（AIOS {{view.B4.aios.complete_groups \| int}}/{{view.B4.groups \| int}}）<!-- else -->AIOS 完整（{{view.B4.aios.complete_groups \| int}}/{{view.B4.groups \| int}}）；对照臂 {{view.B4.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `pss_bytes` · `ipc_wire_bytes` · `application_payload_argument_bytes` | `{{summary.provenance.scope_limits.B4 \| str}}` |
| B5A 前缀路由流式推理 | LangGraph · AutoGen | `{{view.B5A.planned_groups \| int}}` | <!-- if view.B5A.status == measured -->完整（AIOS {{view.B5A.aios.complete_groups \| int}}/{{view.B5A.groups \| int}}）<!-- else -->AIOS 完整（{{view.B5A.aios.complete_groups \| int}}/{{view.B5A.groups \| int}}）；对照臂 {{view.B5A.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `request_ttft_ns` | `{{summary.provenance.scope_limits.B5A \| str}}` |
| B5B 真实模型配对 | LangGraph · AutoGen | `{{view.B5B.planned_groups \| int}}` | <!-- if view.B5B.status == not_run -->未执行（未请求、未规划）<!-- elif view.B5B.status == measured -->完整（AIOS {{view.B5B.aios.complete_groups \| int}}/{{view.B5B.groups \| int}}）<!-- else -->AIOS 完整（{{view.B5B.aios.complete_groups \| int}}/{{view.B5B.groups \| int}}）；对照臂 {{view.B5B.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `latency_ns` · `pss_bytes` | `{{summary.provenance.scope_limits.B5B \| str}}` |
| B6 裸开销审计 | 裸 Python 子进程 | `{{view.B6.planned_groups \| int}}` | <!-- if view.B6.status == measured -->完整（AIOS {{view.B6.aios.complete_groups \| int}}/{{view.B6.groups \| int}}）<!-- else -->AIOS 完整（{{view.B6.aios.complete_groups \| int}}/{{view.B6.groups \| int}}）；对照臂 {{view.B6.competitor_incomplete_groups \| int}} 组未完成<!-- /if --> | `latency_ns` · `pss_bytes` | `{{summary.provenance.scope_limits.B6 \| str}}` |

「完整」指 AIOS 臂在全部计划组完成全部计量运行且配对块齐备；「对照臂 N 组未完成」表示失败只在对照臂，这些组不给出其读数，原因见对应小节。

### 5.4 沙箱密度、Tree PSS 扩展与 SIGKILL 恢复

**设定。** 同时拉起 N 个隔离执行体并各执行一次相同的原生工具（`text.stats`），计量整批冷就绪时延、单次批量工作耗时与 Tree PSS；随后 `SIGKILL` 其中一个参与者，计量至替代者完成首个已验证工作的时延。AIOS 臂为常驻 `aios-worker`，对照臂为 Docker 容器、裸 Python 子进程与 Ray Actor。

![图 1 沙箱密度与冷就绪时延](figures/fig1_sandbox_density.svg)

**图 1**（`fig1_sandbox_density`，Track B1）：整批冷就绪时延 P95 随常驻执行体数的变化，对照 Docker、Python 与 Ray。<!-- if view.B1.status != measured -->图中标有「Partial measurement」，表示有对照臂未完成全部密度。<!-- /if -->

**读数。** 在 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].parameters.agents | int}} 个执行体下，AIOS 的冷就绪时延中位数为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.median | ns_to_ms(2)}}（95% CI {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.bootstrap_median_ci95 | ci_ns_to_ms(2)}}），Tree PSS 中位数为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.pss_bytes.median | bytes_to_mib(2)}}，折算到单执行体为 {{ratio(summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.pss_bytes.median, summary.tracks.B1.groups[pair=aios+docker,agents=32].parameters.agents) | bytes_to_mib(2)}}，cgroup 内存峰值为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.cgroup_memory_peak_bytes.median | bytes_to_mib(1)}}；恢复时延 P95 为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.restart_to_verified_work_ns.p95 | ns_to_ms(2)}}。Docker 的冷就绪时延中位数为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.latency_ns.median | withheld_as(—) | ns_to_ms(2)}}（95% CI {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.latency_ns.bootstrap_median_ci95 | withheld_as(—) | ci_ns_to_ms(2)}}），Tree PSS 中位数为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.pss_bytes.median | withheld_as(—) | bytes_to_mib(2)}}，恢复时延 P95 为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.docker.restart_to_verified_work_ns.p95 | withheld_as(—) | ns_to_ms(2)}}；逐块配对差的中位数（AIOS 减 Docker）为 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.median_difference_ns.median | withheld_as(—) | ns_to_ms(2)}}，Wilcoxon 符号秩检验 p 值 {{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.wilcoxon_p | withheld_as(—) | none_as(未定义) | pval}}（{{summary.tracks.B1.groups[pair=aios+docker,agents=32].paired.paired_blocks | withheld_as(—) | int}} 个配对块）。<!-- if view.B1.docker.status != complete -->{{view.B1.docker.note | str}}。<!-- /if -->裸 Python 子进程的恢复时延 P95 为 {{summary.tracks.B1.groups[pair=aios+python,agents=32].arms.python.restart_to_verified_work_ns.p95 | withheld_as(—) | ns_to_ms(2)}}<!-- if view.B1.python.status != complete -->；{{view.B1.python.note | str}}<!-- /if -->。

<!-- if view.B1.ray.status == complete -->
Ray 在同一密度下的 Tree PSS 中位数为 {{summary.tracks.B1.groups[pair=aios+ray,agents=32].arms.ray.pss_bytes.median | bytes_to_mib(2)}}、恢复时延 P95 为 {{summary.tracks.B1.groups[pair=aios+ray,agents=32].arms.ray.restart_to_verified_work_ns.p95 | ns_to_ms(2)}}。
<!-- else -->
{{view.B1.ray.note | str}}。在 Ray 最高的完整密度 N={{view.B1.ray.highest_complete | int}} 下，Tree PSS 中位数为 AIOS {{view.B1.ray.at_highest_complete.aios.pss_median | bytes_to_mib(2)}}、Ray {{view.B1.ray.at_highest_complete.ray.pss_median | bytes_to_mib(2)}}，恢复时延 P95 为 AIOS {{view.B1.ray.at_highest_complete.aios.restart_p95 | ns_to_ms(2)}}、Ray {{view.B1.ray.at_highest_complete.ray.restart_p95 | ns_to_ms(2)}}。
<!-- /if -->

这一差距反映的是“容器启动路径”与“常驻执行体就绪路径”之差，其前提是 AIOS 臂在启动前即已处于约束之内（第 3.1 节）。

### 5.5 噪声邻居下的公平性与尾延迟

**设定。** 两个后台负载持续占用 CPU 与内存，同时提交 {{summary.tracks.B2.groups[pair=aios+langgraph].parameters.urgent | int}} 个急件，SLO 阈值 {{summary.tracks.B2.groups[pair=aios+langgraph].parameters.slo_ms | int}} ms。急件被划分为四个等需求租户，Jain 公平指数以各租户在 SLO 内完成的急件数为基。

![图 2 噪声邻居下的急件延迟累积分布与 SLO 阈值](figures/fig2_fairness_psi.svg)

**图 2**（`fig2_fairness_psi`，Track B2）：噪声邻居下急件完成时延的累积分布与 SLO 阈值线，对照 LangGraph、AutoGen 与直接 `asyncio`。

**读数。** 急件完成时延的 P95 为 AIOS {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.urgent_completion_ns.p95 | ns_to_ms(2)}}、LangGraph {{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.urgent_completion_ns.p95 | ns_to_ms(2)}}、AutoGen {{summary.tracks.B2.groups[pair=aios+autogen].arms.autogen.urgent_completion_ns.p95 | ns_to_ms(2)}}、直接 `asyncio` {{summary.tracks.B2.groups[pair=aios+asyncio].arms.asyncio.urgent_completion_ns.p95 | ns_to_ms(2)}}；P99 依次为 {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.urgent_completion_ns.p99 | ns_to_ms(2)}}、{{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.urgent_completion_ns.p99 | ns_to_ms(2)}}、{{summary.tracks.B2.groups[pair=aios+autogen].arms.autogen.urgent_completion_ns.p99 | ns_to_ms(2)}}、{{summary.tracks.B2.groups[pair=aios+asyncio].arms.asyncio.urgent_completion_ns.p99 | ns_to_ms(2)}}。Jain 公平指数中位数为 AIOS {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.jain_index.median | fixed(3)}}（95% CI {{summary.tracks.B2.groups[pair=aios+langgraph].arms.aios.jain_index.bootstrap_median_ci95 | ci_fixed(3)}}）、LangGraph {{summary.tracks.B2.groups[pair=aios+langgraph].arms.langgraph.jain_index.median | none_as(无定义) | fixed(3)}}、AutoGen {{summary.tracks.B2.groups[pair=aios+autogen].arms.autogen.jain_index.median | none_as(无定义) | fixed(3)}}、直接 `asyncio` {{summary.tracks.B2.groups[pair=aios+asyncio].arms.asyncio.jain_index.median | none_as(无定义) | fixed(3)}}（“无定义”表示该臂在任何一轮都没有租户在 SLO 内完成）。AIOS 相对 LangGraph 的逐块配对差中位数为 {{summary.tracks.B2.groups[pair=aios+langgraph].paired.median_difference_ns.median | ns_to_ms(2)}}，Wilcoxon 符号秩检验 p 值 {{summary.tracks.B2.groups[pair=aios+langgraph].paired.wilcoxon_p | none_as(未定义) | pval}}。

### 5.6 故障隔离矩阵与零重放恢复

**设定。** 一张含 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].parameters.healthy_branches | int}} 个健康分支与一个故障分支的图在运行中注入五类故障：F1 叶子内存超限引发的 OOM 击杀，F2 进程数超限，F3 超时后的强制终止，F4 进程被 `SIGKILL`，F5 协调者在副作用落盘边界之后被 `SIGKILL` 并重启恢复。F1 至 F4 由评测器注入到一个有界的专属子 cgroup。

![图 3 F1 至 F5 故障隔离矩阵](figures/fig3_fault_recovery.svg)

**图 3**（`fig3_fault_recovery`，Track B3）：F1 至 F5 下各运行时健康分支完成率中位数的热图（F5 为协调者被 `SIGKILL` 后的恢复），单元取该臂已计量样本的中位数，对照 LangGraph、AutoGen 与 Ray。<!-- if view.B3.status != measured -->图标注明「Partial measurement」；未完成组的读数以正文为准。<!-- /if --><!-- if view.B3.recovery_status == unverified -->图中 F5 一列 AIOS 的三个单元对应下文所述未完成的恢复。<!-- /if -->

**读数。** F1 至 F4 下健康分支完成率的中位数（AIOS / LangGraph / AutoGen / Ray）依次为：F1 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].arms.aios.healthy_branch_rate.median | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F1].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F1].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F1].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}，F2 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F2].arms.aios.healthy_branch_rate.median | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F2].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F2].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F2].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}，F3 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F3].arms.aios.healthy_branch_rate.median | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F3].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F3].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F3].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}，F4 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F4].arms.aios.healthy_branch_rate.median | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F4].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F4].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F4].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}。<!-- if view.B3.recovery_status == verified -->F5 的恢复时延中位数（AIOS / LangGraph / AutoGen / Ray）为 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.latency_ns.median | ns_to_ms(2)}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.latency_ns.median | withheld_as(—) | ns_to_ms(2)}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.latency_ns.median | withheld_as(—) | ns_to_ms(2)}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.latency_ns.median | withheld_as(—) | ns_to_ms(2)}}，累计重复副作用（AIOS / LangGraph / AutoGen / Ray）为 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.duplicate_effects | int}} / {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.duplicate_effects | withheld_as(—) | int}} 次。<!-- else -->F5 下 AIOS 恢复后的健康分支完成率中位数只有 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.healthy_branch_rate.median | pct(1)}}，累计重复副作用 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.aios.duplicate_effects | int}} 次；健康分支未完成，这一组的时延与配对差不构成性能结论，本报告不予给出。同一故障下对照臂的健康分支完成率中位数为 LangGraph {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.healthy_branch_rate.median | withheld_as(—) | pct(1)}}、AutoGen {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.healthy_branch_rate.median | withheld_as(—) | pct(1)}}、Ray {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.healthy_branch_rate.median | withheld_as(—) | pct(1)}}，累计重复副作用为 {{summary.tracks.B3.groups[pair=aios+langgraph,fault=F5].arms.langgraph.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+autogen,fault=F5].arms.autogen.duplicate_effects | withheld_as(—) | int}} / {{summary.tracks.B3.groups[pair=aios+ray,fault=F5].arms.ray.duplicate_effects | withheld_as(—) | int}} 次。<!-- /if --><!-- if view.B3.status != measured -->「—」表示该对照臂未完成该组，因而不给出读数：<!-- if view.B3.langgraph.status != complete -->{{view.B3.langgraph.note | str}}。<!-- /if --><!-- if view.B3.autogen.status != complete -->{{view.B3.autogen.note | str}}。<!-- /if --><!-- if view.B3.ray.status != complete -->{{view.B3.ray.note | str}}。<!-- /if --><!-- else -->全部对照臂均完成全部故障组。<!-- /if -->

F1 至 F4 检验的是运行时对“同批任务中某一分支失败”的包容性；F5 检验的是恢复语义。

<!-- if benchmark.status == diagnostic -->**同一主机上的配对复测。** 上述 `{{retest.fault | str}}` 读数出自诊断运行的构建（提交 `{{benchmark.build_commit | short_sha(12)}}`）。在验收提交 `{{retest.commit | short_sha(12)}}` 上，同一目标机以相同的资源上限（内存 {{summary.provenance.sample_memory_ceiling_bytes | bytes_to_mib(0)}}、进程数 {{summary.provenance.sample_pids_ceiling | int}}）重跑了该故障类的 {{retest.pairs | int}} 个配对，共 {{retest.records | int}} 条样本，每个配对 {{retest.repeats | int}} 轮 ABBA、预热 {{retest.warmup | int}} 轮；评测器对它的定位是「{{retest.scope_statement | str}}」。AIOS {{retest.arms.aios.runs | int}} 次运行全部恢复 {{retest.arms.aios.healthy_completed | int}} / {{retest.healthy_total | int}} 条健康分支、重复副作用 {{retest.arms.aios.duplicate_effects | int}} 次；LangGraph、AutoGen、Ray 的运行次数为 {{retest.arms.langgraph.runs | int}} / {{retest.arms.autogen.runs | int}} / {{retest.arms.ray.runs | int}}，恢复的健康分支数为 {{retest.arms.langgraph.healthy_completed | int}} / {{retest.arms.autogen.healthy_completed | int}} / {{retest.arms.ray.healthy_completed | int}}（满额 {{retest.healthy_total | int}}），重复副作用为 {{retest.arms.langgraph.duplicate_effects | int}} / {{retest.arms.autogen.duplicate_effects | int}} / {{retest.arms.ray.duplicate_effects | int}} 次。复测只说明恢复与幂等的正确性，样本量不足以支撑时延统计；诊断运行中旧构建的 `{{retest.fault | str}}` 结果原样保留，不被复测覆盖。<!-- /if -->

### 5.7 密封 memfd 共享上下文与跨进程 IPC

**设定。** 一个发布者共享一段上下文，N 个独立读者进程并发读取并校验内容哈希。AIOS 臂经 `{{summary.provenance.b4_context_transport | expect(sealed-arena)}}` 传输（密封 `memfd` 经 `SCM_RIGHTS` 传至各读者进程）；对照臂以 `{{summary.provenance.b4_reference_delivery | str}}` 方式按值投递。

![图 4 共享上下文的 Tree PSS 随并发读者数的变化](figures/fig4_shared_context_ipc.svg)

**图 4**（`fig4_shared_context_ipc`，Track B4）：共享上下文的 Tree PSS 中位数随并发读者数的变化（图题注明上下文字节数），对照 LangGraph 与 AutoGen。

**读数。** 在 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.consumers | int}} 个读者、载荷 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.bytes | bytes_to_mib(0)}} 时，Tree PSS 中位数为 AIOS {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.pss_bytes.median | bytes_to_mib(2)}}（95% CI {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.pss_bytes.bootstrap_median_ci95 | ci_bytes_to_mib(2)}}）、LangGraph {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.langgraph.pss_bytes.median | bytes_to_mib(2)}}、AutoGen {{summary.tracks.B4.groups[pair=aios+autogen,consumers=32,bytes=8388608].arms.autogen.pss_bytes.median | bytes_to_mib(2)}}。读者数由 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=2,bytes=8388608].parameters.consumers | int}} 增至 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].parameters.consumers | int}} 时，AIOS 的 Tree PSS 比为 {{ratio(summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.pss_bytes.median, summary.tracks.B4.groups[pair=aios+langgraph,consumers=2,bytes=8388608].arms.aios.pss_bytes.median) | x(2)}}，LangGraph 为 {{ratio(summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.langgraph.pss_bytes.median, summary.tracks.B4.groups[pair=aios+langgraph,consumers=2,bytes=8388608].arms.langgraph.pss_bytes.median) | x(2)}}。跨进程传递的线上字节为 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.ipc_wire_bytes.median | bytes_to_kib(1)}}，接收端控制字节为 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.ipc_receiver_control_bytes.median | bytes_to_kib(1)}}，AIOS 的载荷参数字节为 {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.aios.application_payload_argument_bytes.median | bytes_to_mib(2)}}；对照臂按值投递的载荷参数字节为 LangGraph {{summary.tracks.B4.groups[pair=aios+langgraph,consumers=32,bytes=8388608].arms.langgraph.application_payload_argument_bytes.median | bytes_to_mib(2)}}、AutoGen {{summary.tracks.B4.groups[pair=aios+autogen,consumers=32,bytes=8388608].arms.autogen.application_payload_argument_bytes.median | bytes_to_mib(2)}}。

### 5.8 前缀路由流式推理与真实模型配对

**设定。** B5A 让 {{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].parameters.concurrency | int}} 个并发请求携带按租户共享的系统前缀调用流式模型服务，供应商为确定性回环夹具，计量首 Token 时延（TTFT）。<!-- if view.B5B.status == measured -->B5B 在真实付费供应商上以同提示、零温度、固定随机种子做配对 ABBA，计量端到端时延与 Tree PSS。<!-- /if -->

![图 5 前缀路由流式推理的 TTFT](figures/fig5_llm_prefix_and_e2e.svg)

**图 5**（`fig5_llm_prefix_and_e2e`，Track B5A）：并发前缀路由的 TTFT P95，对照 LangGraph 与 AutoGen。

**读数。** B5A 的 TTFT P95 为 AIOS {{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].arms.aios.request_ttft_ns.p95 | ns_to_ms(2)}}、LangGraph {{summary.tracks.B5A.groups[pair=aios+langgraph,concurrency=128].arms.langgraph.request_ttft_ns.p95 | ns_to_ms(2)}}、AutoGen {{summary.tracks.B5A.groups[pair=aios+autogen,concurrency=128].arms.autogen.request_ttft_ns.p95 | ns_to_ms(2)}}。<!-- if view.B5B.status == measured -->B5B 的端到端中位时延为 AIOS {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.latency_ns.median | ns_to_ms(0)}}、LangGraph {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.langgraph.latency_ns.median | ns_to_ms(0)}}，Tree PSS 中位数为 AIOS {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.aios.pss_bytes.median | bytes_to_mib(1)}}、LangGraph {{summary.tracks.B5B.groups[pair=aios+langgraph].arms.langgraph.pss_bytes.median | bytes_to_mib(1)}}。<!-- elif view.B5B.status == not_run -->真实付费模型配对 B5B 未执行，模型 Token 口径留空不表；本节因此不含真实供应商的端到端时延。<!-- else -->真实付费模型配对 B5B 未全部完成，本报告不给出其读数：<!-- if view.B5B.langgraph.status != complete -->{{view.B5B.langgraph.note | str}}<!-- /if --><!-- if view.B5B.autogen.status != complete -->{{view.B5B.autogen.note | str}}<!-- /if -->。<!-- /if -->

### 5.9 消融、单任务裸开销与前后对照

**设定。** 消融以完整系统为 A0，逐项关闭单个机制：A1 去掉 `memfd` 共享、A2 去掉 PSI 与 DRF、A3 去掉温热池、A4 改为 FIFO、A5 去掉前缀路由。A6 审计无竞争下单任务的裸开销：AIOS 臂由原生执行器在受控 cgroup 中一次性执行同一工具并等待已验证结果，对照臂为处理同一请求的裸 Python 子进程。<!-- if benchmark.status == official -->前后对照以同一目标平台上封存的 Baseline v0 为锚，比较 AIOS 臂在改造前后的读数。<!-- elif benchmark.status == diagnostic -->前后对照原以同一目标平台上封存的 Baseline v0 为锚；本次 Baseline v0 产自开发机，跨主机求差没有意义，故不给出前后差值。<!-- /if -->

![图 6 单任务裸开销](figures/fig6_ablation_overhead.svg)

**图 6**（`fig6_ablation_overhead`，Track B6）：A6 单任务裸开销的中位时延，AIOS 与裸 Python 子进程。

**读数。** A6 的中位时延为 AIOS {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median | ns_to_ms(2)}}（P95 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.p95 | ns_to_ms(2)}}）、裸 Python 子进程 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.median | ns_to_ms(2)}}（P95 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.latency_ns.p95 | ns_to_ms(2)}}），逐块配对差中位数为 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].paired.median_difference_ns.median | ns_to_ms(2)}}，Wilcoxon 符号秩检验 p 值 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].paired.wilcoxon_p | none_as(未定义) | pval}}；Tree PSS 中位数为 AIOS {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.pss_bytes.median | bytes_to_mib(2)}}、裸 Python 子进程 {{summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.python.pss_bytes.median | bytes_to_mib(2)}}。<!-- if benchmark.status == official -->相对 Baseline v0，终版的降幅为：A6 中位时延 {{reduction_pct(baseline.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median, summary.tracks.B6.groups[pair=aios+python,ablation=A6].arms.aios.latency_ns.median) | fixed(1)}}%，B1 同密度冷就绪 P95 {{reduction_pct(baseline.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.p95, summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.latency_ns.p95) | fixed(1)}}%，B1 恢复 P95 {{reduction_pct(baseline.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.restart_to_verified_work_ns.p95, summary.tracks.B1.groups[pair=aios+docker,agents=32].arms.aios.restart_to_verified_work_ns.p95) | fixed(1)}}%（基线提交 `{{baseline.provenance.source_commit | short_sha(12)}}`，正值表示终版更低）。<!-- elif benchmark.status == diagnostic -->Baseline v0 的身份为 `{{baseline.provenance.platform_role | str}}`：产自开发机（主机 `{{baseline.provenance.hostname | str}}`，内核 `{{baseline.provenance.platform | str}}`，提交 `{{baseline.provenance.source_commit | short_sha(12)}}`），与官方目标平台的主机、内核均不同。本报告因此不做 v0 到当前版本的前后差值，也不在任何跨主机的读数之间求差。<!-- /if -->

<!-- if v3.status == bound -->v3 阶段在同主机（`tianhuoyun`）补齐了 `v0`（`{{v3.a6.v0_commit | short_sha(7)}}`）到 `v3`（`{{v3.a6.v3_commit | short_sha(7)}}`）的配对 A6 演进及 `A0–A5` 全档探针（表 5）：开启全机制较早期基线下降 {{v3.a6.reduction_pct | fixed(2)}}%，关闭 `memfd` 共享（A1）令线缆传输激增 {{v3.b6.a1_wire_ratio | x(1)}}，关闭前缀路由（A5）使命中率由 {{v3.b6.a0_hit_rate_pct | fixed(1)}}% 跌至 {{v3.b6.a5_hit_rate_pct | fixed(1)}}%。
<!-- /if -->
### 5.10 局限性与有效性威胁

**构造效度。** 负载为有界合成负载，工具调用为纯计算任务，B5A 采用确定性回环夹具，TTFT 不含真实推理排队。<!-- if benchmark.status == diagnostic -->本次主基准为验收前诊断运行，竞品限额失败与旧构建未完成的 `{{retest.fault | str}}` 恢复均如实保留。<!-- /if --><!-- if view.B5B.status == measured -->B5B 受预算约束，仅作保守陈述。<!-- elif view.B5B.status == not_run -->真实付费模型配对 B5B 未执行，密封 `memfd` 共享不折算为模型 Token 节省。<!-- else -->真实付费模型配对 B5B 未全部完成，其读数不构成结论。<!-- /if -->

**内部与外部效度。** 对照臂经统一批处理适配器驱动，多重比较未作校正故附 Wilcoxon p 值；全部结论限于单节点环境，不覆盖多机分布式 Ray。<!-- if view.B1.status != measured -->B1 对照臂高密度缺失反映共享配额约束而非无限制上限。<!-- /if --><!-- if view.B3.status != measured -->B3 未完成故障组不计入对照臂读数。<!-- /if --><!-- if verdict.status == latency_only_fail --><!-- if local_verdict.status == latency_only_fail -->N3 读时延门禁在目标机与开发机上都未达标，是已知的未达标项（第 4.2 节）。<!-- /if --><!-- /if --><!-- if v3.status == bound -->v3 在开发机（非验收证据，`{{v3.commit | short_sha(7)}}`）通过该门禁后，目标机仍为 `{{v3.target.n3_p95_ms | fixed(3)}} ms`（同期极简 C loopback 对照亦全部超时延上限），且跟进提交 `{{v3.followup_commit | short_sha(7)}}` 的开发机（非验收证据）复测亦出现延迟波动；除 A6 同机配对 ABBA 外，其余 v3 数据暂为诊断探针而非多轮全量 ABBA。<!-- /if -->

**安全边界。** 目标机因缺失 Landlock 由等效 namespace/`pivot_root`/seccomp 强隔离兜底，但未经形式化验证，不等同于按路径授权；模型服务隔离密钥暴露面，不防御提示注入，也不对真实任务成功率作断言。<!-- if v3.status == bound -->`aios-harmony` 闭环演化当前覆盖任务 CPU 配额与退化回滚，PSI 阈值、权重与热池规模调参尚待后续接入；B2 诊断样本触发冻结超时撤销 {{v3.b2.psi_ack_timeouts | int}} 次而实际冻结 {{v3.b2.psi_freezes | int}} 次（A4 探针观测到 {{v3.b6.a4_freezes | int}} 次），持久重压下稳态抢占仍待长跑量化。<!-- /if -->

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
| 4.1 | 基于 openEuler 等至少一个国内主流开源操作系统开发 | 目标平台 <!-- if benchmark.status == official -->`{{summary.provenance.target_platform \| str}}` 实测，发行版 `{{summary.provenance.hardware_fingerprint.os_release.pretty_name \| str}}`<!-- elif benchmark.status == diagnostic -->`{{benchmark.target_platform \| str}}` 实测，发行版 `{{benchmark.os_release.pretty_name \| str}}`<!-- /if --> | N0 指纹 `{{qa.evidence.N0.status \| str}}` · 验收 `{{qa.overall \| str}}` · 内核能力门禁 `{{gates.gates \| count_passed}}` / `{{gates.gates \| count}}`，Landlock `{{qa.landlock_abi.passed \| str}}`（第 4.3 节） |
| 4.2 | 任务依赖、动态生成任务、资源感知调度 | `aios-workflow` 动态 DAG；`aios-scheduler` 衰减赤字 DRF 与 PSI 闭环 | 图 2 · 图 5 · 第 3.3 节 |
| 4.3 | 统一 Agent 执行抽象：生命周期、状态转换、与 OS 资源的关系 | ACB 绑定 cgroup v2 叶子；`AgentState` 状态机；`cgroup.freeze` 回执 | 图 1 · 第 3.1 与 3.2 节 · N2 `{{qa.evidence.N2.status \| str}}` |
| 4.4 | Agent 执行容错，隔离单体 Agent 故障 | 纵深沙箱（`ENOSYS` 等效隔离见第 4.3 节）、OOM 精确归类、WAL 租约核对 | 图 3 · N6 `{{qa.evidence.N6.status \| str}}` |
| 4.5 | 高效上下文管理：复用、压缩、隔离 | 密封 `memfd` 共享区、`structural_budget_view`、上下文访问控制 | 图 4 |
| 4.6 | 复杂多智能体场景的可用性与稳定性 | 六条赛道真实基线评测与发布级 soak | 第 5 节 · `{{qa.steps[id=06_delegated_regression].status \| str}}` |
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
