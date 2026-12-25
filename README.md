<h1 align="center">VIEG Runtime</h1>

<h3 align="center">面向多智能体的操作系统级执行时</h3>

<p align="center">
  <a href="REPORT.md"><img src="https://img.shields.io/badge/Version-v1.0-315D93?style=flat-square&labelColor=374151" alt="v1.0"></a>
  <a href="docs/TECHNICAL_REPORT.md"><img src="https://img.shields.io/badge/Platform-openEuler_24.03_LTS-356B9E?style=flat-square&labelColor=374151" alt="openEuler"></a>
  <a href="rust/crates/"><img src="https://img.shields.io/badge/Core-Rust-46688A?style=flat-square&labelColor=374151" alt="Core: Rust"></a>
  <a href="README.md#参赛信息与开源许可"><img src="https://img.shields.io/badge/OS_Comp-proj3-385777?style=flat-square&labelColor=374151" alt="官方赛题 proj3"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/Code-MIT-526D82?style=flat-square&labelColor=374151" alt="Code: MIT"></a>
  <a href="README.md#开源许可"><img src="https://img.shields.io/badge/Docs-CC_BY--SA_4.0-46688A?style=flat-square&amp;labelColor=374151" alt="Docs: CC BY-SA 4.0"></a>
</p>

<p align="center">
  <a href="docs/VIEG-Runtime-设计开发报告.pdf"><strong>设计开发报告 PDF</strong></a> &nbsp;·&nbsp;
  <a href="README.md#问题与设计">问题与设计</a> &nbsp;·&nbsp;
  <a href="README.md#系统架构">系统架构</a> &nbsp;·&nbsp;
  <a href="README.md#性能评测">性能评测</a> &nbsp;·&nbsp;
  <a href="README.md#快速开始">快速开始</a> &nbsp;·&nbsp;
  <a href="README.md#实验复现">实验复现</a>
</p>

VIEG Runtime 是运行在 openEuler 24.03 LTS 用户态的多智能体执行时，位于应用编排框架与 Linux 内核之间。它以智能体为资源管理单元，统一管理任务依赖、资源配额、上下文共享与故障恢复。

<div align="center">
  <table>
    <thead>
      <tr>
        <th align="center" width="238">按时交付量</th>
        <th align="center" width="250">进程总 PSS</th>
        <th align="center" width="302">增量与撤销重验耗时</th>
        <th align="center" width="206">重复发布</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td align="center"><a href="docs/data/v2_formal/repeat1/suite4/part_a_same_info.json"><strong>+20.88%</strong></a></td>
        <td align="center"><a href="docs/data/v2_formal/repeat2/suite2/summary.json"><strong>−87.71%</strong></a></td>
        <td align="center"><a href="docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl"><strong>−52.3%</strong></a></td>
        <td align="center"><a href="docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_summary.json"><strong>0&nbsp;次</strong></a></td>
      </tr>
      <tr>
        <td align="center">Joint 对比 FIFO<br>576 个工作包</td>
        <td align="center">共享与复制<br>32 个读者，8&nbsp;MiB</td>
        <td align="center">对比 LangGraph 原生组<br>双仓库</td>
        <td align="center">写出后中断<br>3 轮</td>
      </tr>
    </tbody>
  </table>
</div>

**可验证增量执行图**（Verifiable Incremental Execution Graph，VIEG）记录每个任务节点的输入、依赖、授权代次和执行结果。运行时根据资源余量与截止时间决定哪些任务先执行，依赖发生变化时核验已有结果，只重算受影响的节点。中断恢复时，主控进程核对预写日志（WAL）、进程租约和发布回执，避免重复写入。

## 问题与设计

模型请求在等待外部响应时占用调用额度，本地编译和判题则消耗 CPU 与内存。计算资源可以归还，已消耗的调用额度无法退回。调度器需要同时考虑这两类约束和任务截止时间。

### 现有工作与设计取舍

LangGraph 1.3.3 提供工作流编排、检查点和节点缓存。AIOS 将智能体请求、上下文与模型调度组织为系统服务。Docker 可约束容器资源，Ray 可调度分布式任务。

把这些机制用于工程修复时，仍需在任务边界上回答两个问题。授权变更后，哪些结果可以继续使用？工作进程退出前，交付物是否已经写出？VIEG 用执行键核验前者，用租约和副作用账本核对后者。相关工作见[设计开发报告第 2.2 节](docs/VIEG-Runtime-设计开发报告.pdf)。

| 实际问题 | 已有机制及局限 | VIEG 的处理方式 |
| :--- | :--- | :--- |
| 局部需求变化 | 相同的节点名称可能对应不同输入或授权 | 核验 `ExecutionKey` 与授权代次，再由 `NodeVerifier` 复验候选结果 |
| 多任务资源竞争 | CPU、内存可回收，已消耗的模型调用额度不可回收 | Joint 推演资源释放时刻，兼顾截止时间与长任务等待 |
| 上下文冗余复制 | 多个进程重复读取同一份快照，模型反复接收相同日志 | 进程通过 `memfd` 共享只读快照，模型输入按 `BudgetView` 裁剪 |
| 中断后重复写入 | 外部写入和工作流状态提交存在时间差 | 用 WAL 和发布账本核对回执，状态不明时转人工确认 |
| 单个智能体执行异常 | 应用层捕获异常无法限制子进程的资源用量 | 用委派的 cgroup v2 限制资源，按执行路径应用命名空间和系统调用过滤 |

## 系统架构

<p align="center">
  <img src="docs/fig-3-1.png" alt="图 3-1 VIEG Runtime 总体架构" width="780">
</p>

<p align="center">
  <strong>图 3-1</strong>　VIEG Runtime 总体架构（对应设计开发报告第 3.2 节）。蓝色实线表示工作流执行路径，蓝色虚线表示验证通过后的缓存复用路径，橙色虚线表示主控重启后的恢复路径。
</p>

上层应用通过 Python SDK 或 HTTP 提交请求：单个工作流由 `run` 进入执行引擎，批量工作包经 `admit-batch` 由调度器准入。主控进程 [aiosd](rust/crates/aios-web/src/bin/aiosd.rs) 负责图编排、预算记账、缓存核验、权限撤销与 WAL 落盘；模型请求经 [aios-model-service](rust/crates/aios-model-service/src/server.rs) 统一路由、限流与计费；不可信补丁执行、单元测试和 ZIP 独立复验在受限子进程 [aios-worker](rust/crates/aios-worker/src/bin/aios-worker.rs) 中完成。

### 统一执行抽象与生命周期管理

**统一智能体执行对象**（Agent Execution Object，AEO）关联任务状态、资源配额、进程句柄和访问权限。任务失败或取消后，运行时据此定位需要回收的进程和共享资源。

- [dag.rs](rust/crates/aios-workflow/src/dag.rs) 定义了 `TaskState` 的 8 种状态：`Waiting`、`Running`、`Succeeded`、`Failed`、`IsolatedSkipped`、`Unschedulable`、`Interrupted`、`ManualReview`。当上游处于 `Failed`、`IsolatedSkipped`、`Unschedulable` 或 `ManualReview` 时，依赖它的节点进入 `IsolatedSkipped`，无关分支可继续执行。
- [aeo.rs](rust/crates/aios-workflow/src/aeo.rs) 用 `CapabilityHandle` 关联租户、策略代次、PID、资源组、共享内存与 IPC 令牌。撤销时先在锁内标记失效，解锁后再回收通信权限、租约和受管进程。
- 调度器与模型服务管理调用额度，`aios-cgroup` 与 `aios-worker` 落实 CPU、内存限制和工具沙箱策略。

[vieg_api.rs](rust/crates/aios-web/src/bin/aiosd/vieg_api.rs) 提供状态与审计查询。按[快速开始](#快速开始)启动 `aiosd` 后，可在 `http://127.0.0.1:18892/console/` 查看执行和复测记录。

<details>
<summary><strong>查看控制接口路径</strong></summary>

| 查询内容 | HTTP 路径 |
| :--- | :--- |
| 工作流状态 | `/api/v2/workflows/status` |
| 租户预算 | `/api/v2/tenants/budget` |
| 授权记录 | `/api/v2/capabilities` |
| 缓存统计与审计日志 | `/api/v2/vec/stats`、`/api/v2/vec/audit-log` |
| 副作用状态 | `/api/v2/side-effects` |

</details>

### 可验证增量执行

直接按节点名称复用历史结果存在两类风险：运行期动态插入规划节点会改变拓扑边，导致后续静态重跑命中失败；若仅忽略拓扑边而不校验输入摘要与授权代次，又可能误用过期补丁。

- **动态任务生成与拓扑校验**：[engine.rs](rust/crates/aios-workflow/src/engine.rs) 与 [dag.rs](rust/crates/aios-workflow/src/dag.rs) 支持规划节点在运行期返回 `spawn_tasks` 动态扩展工作流。运行时经 `WorkflowDag::spawn_batch` 校验节点格式、工具边界、单图 100 节点上限及无环性（`detect_cycle`）后合入执行图；主控重启后通过 `recover_spawn_tasks` 从检查点恢复已生成的子任务。
- **复用条件**　[执行键](rust/crates/aios-proto/src/contracts.rs)包含租户、策略代次、节点 ID、任务契约、上下文与输入摘要，以及模型、工具和验证器版本。`self_contained_key` 排除临时规划依赖边，让动态生成的节点与后续增量重跑使用同一判定依据。
- **缓存复验**　[执行缓存（VEC）](rust/crates/aios-storage/src/vec_store.rs)通过 SQLite WAL 保存提交记录、计数和审计信息。命中时检查撤销状态、最低有效代次与输出摘要，并由 `NodeVerifier` 复验结果。

在订单服务增量修复中，VIEG 复用 2 个节点的结果，仅重算 1 个节点，含独立 ZIP 复验耗时 **5.010&nbsp;秒**。[实验记录](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)

### 多资源联合调度

在主机 CPU、内存和外部模型调用额度同时受限时，FIFO 容易让大任务阻塞后续紧急任务，EDF 和最少调用优先（`fewest`）则容易在额度紧张时饿死需要多次模型调用的长任务。

[joint2.rs](rust/crates/aios-scheduler/src/joint2.rs) 实现了滚动时域多资源联合调度器 **Joint**（实验配置与日志中标识为 `joint2`）。调度器在每次任务到达或释放资源时，结合 [balanced.rs](rust/crates/aios-scheduler/src/balanced.rs) 的指数平滑耗时校准，从候选窗口（最多 32 项）按七种规则排序，每序取前三个可启动项，去重后保留至多八个候选，分别推演单项置顶和两项组合，在本地副本上按事件顺序推演 CPU 和内存的释放时刻（不补回已消耗的调用额度），以预计按时完成包数为主目标、以客户公平与长任务补偿为次目标，仅派发当前批次。设计细节见 [docs/JOINT.md](docs/JOINT.md)。

<p align="center">
  <img src="docs/fig-6-8.png" alt="图 6-8 并发准入执行时序" width="740">
</p>

<p align="center">
  <strong>图 6-8</strong>　5 个作业同刻到达时的并发准入时序（对应设计开发报告第 6.4.3 节）。两组策略均拒绝同一项超预算请求；FIFO 先执行重任务导致 U1、U2 错过截止时刻（按时完成 2/4），Joint 将重任务推迟至 4.444 s 启动，使 4 项预算内任务全部按期完成（4/4）。
</p>

### 上下文管理与进程通信

进程间共享和模型输入裁剪分别处理两种开销。前者减少同机复制，后者控制发送给模型的文本量。

- **密封共享内存与描述符传递**：[shared_arena.rs](rust/crates/aios-storage/src/shared_arena.rs) 使用 `memfd_create` 写入快照并施加 `F_ADD_SEALS` 四重不可变封印（禁止写入、截断、扩容及修改封印），经 [unix_fd.rs](rust/crates/aios-ipc/src/unix_fd.rs) 通过 `AF_UNIX` 套接字的 `SCM_RIGHTS` 传递只读文件描述符，并在收发前用 `SO_PEERCRED` 核验对端 PID、UID、GID。
- **提示词预算裁剪（BudgetView）**：[aios-proto/src/lib.rs](rust/crates/aios-proto/src/lib.rs) 中的 `BudgetView` 在构造模型输入时按预算保留任务目标、约束、摘要、错误信息等核心字段及原文引用 `_context_ref`，裁剪冗余中间文本。
- **持久化消息邮箱**：[aios-ipc/src/lib.rs](rust/crates/aios-ipc/src/lib.rs) 提供按租户隔离的持久化 `Mailboxes`，消息携带 `Envelope`、正文和 SHA-256 引用摘要，支持基于令牌的访问校验、确认应答（`/api/v2/ipc/ack`）及断连恢复投递。

[显式上下文接口](docs/NN_ARCHITECTURE.md#资源压力与共享上下文)传递租户与代次。工作流自动写入节点产物时，使用默认存储域和授权读者列表。增量缓存另行核验租户、代次及摘要。

### 资源隔离与故障恢复

- **资源隔离与进程管理**：[cgroup v2](rust/crates/aios-cgroup/src/linux/cgroup_v2.rs) 通过 `cpu.max`、`memory.max` 和 `pids.max` 限制每个执行组的资源。传入租户时，运行时在租户目录下为智能体和执行实例建组。[压力监测组件](rust/crates/aios-cgroup/src/bin/aios-psi-preempt.rs) 可根据 PSI 事件短暂冻结后台组。
- **进程入组**：[冷启动](rust/crates/aios-cgroup/src/linux/spawn.rs)与[预热执行](rust/crates/aios-worker/src/zygote.rs)均支持 `clone3(CLONE_INTO_CGROUP)`，子进程创建时即进入目标组。冷启动路径在内核不支持该方式时，由子进程在执行工具前写入 `cgroup.procs`，父进程回读核实归属。
- **沙箱与系统调用过滤**：本次 openEuler 测试中，Landlock 返回 `ENOSYS`。[补丁判题与 ZIP 复验](rust/crates/aios-cgroup/src/linux/sandbox/zip_namespace.rs)通过命名空间和 `pivot_root` 构建只读根目录，清理继承的文件描述符与进程能力，并用 seccomp-BPF 拦截联网、挂载等高危调用。未命中拦截规则的调用由过滤器放行。[常规 Worker](rust/crates/aios-cgroup/src/linux/sandbox.rs) 按执行策略降权和过滤系统调用，网络限制取决于工具权限。
- **增量 WAL 与确定性恢复**：[checkpoint.rs](rust/crates/aios-workflow/src/checkpoint.rs) 以追加写 JSONL 记录节点提交与图状态；[side_effect_ledger.rs](rust/crates/aios-storage/src/side_effect_ledger.rs) 用 SQLite 维护外部操作的 4 状态机（`Prepared`、`Committed`、`Aborted`、`Uncertain`）。主控进程重启后，[reconciler.rs](rust/crates/aios-workflow/src/reconciler.rs) 按以下规则处置，避免猜测式重放：

| 重启后核验到的状态 | 运行时处置方式 |
| :--- | :--- |
| 节点结果已提交且缓存与代次仍有效 | 直接复用已提交产物，继续推进后续依赖 |
| 工作进程仍在运行且 `cgroup.procs` 与租约匹配 | 使用 `pidfd_open` 等待原进程退出并核验回执，不重复派发 |
| 副作用账本已登记为 `Committed` | 复用既有交付回执，物理发布次数保持为 1 |
| 处于 `Prepared` 或 `Uncertain` 且缺少可信外部回执 | 暂停自动重试，状态置为 `ManualReview` 转交人工确认 |

## 性能评测

### 实验环境与对照方法

三批正式实验均在测量前登记脚本摘要与验收阈值，原始记录和审计脚本随仓库交付。

- **主机 A（主评测机）**：openEuler 24.03 LTS（Linux `6.6.0-28`，8 vCPU、7.5 GiB、Python 3.12.15），受测进程经 `systemd-run --user` 限用 **2 vCPU、1 GiB 内存**，运行全部三批正式测试。
- **主机 B（跨平台复现机）**：Ubuntu（Linux `7.0.0-48`，20 vCPU、14.98 GiB、Python 3.14.7），独立复现无需外部云模型的机制测试（共享内存、故障注入、调度消融与沙箱开销）。
- **负载**：合成工作包与轨迹回放用于比较调度策略，微基准测量共享内存与沙箱开销，真实云模型用于应用修复，故障注入用于检验接管与发布语义。不同批次的收益分别统计。

跨框架对照选取官方 **LangGraph 1.3.3**（配合 `langgraph-checkpoint-sqlite 3.2.0` 同步检查点），同时设置两条基线以区分原生框架与补齐外围防护后的差距：

- **LangGraph 原生组（Stock）**：使用 `StateGraph`、同步 SQLite 检查点与常规 Python 子进程执行测试，不含额外隔离与防重代码。
- **LangGraph 加固组（Hardened）**：在原生组基础上增加发布去重表，并复用与 VIEG 相同的 Worker 沙箱执行测试和 ZIP 复验。

### 核心指标

下表按实验批次列出结果。跨框架对照按 LangGraph 1.3.3 原生组、加固组的顺序列示（原始记录见 [REPORT.md](REPORT.md)）：

| 实验指标与负载 | 对照对象 | 对照结果 | VIEG | 变化 |
| :--- | :--- | ---: | ---: | ---: |
| 576 合成工作包按时交付数（`v2_formal`） | FIFO | 182 | **220** | +20.88% |
| 576 工作包轨迹回放按时交付数（`repeat1`） | 三项机制全部关闭 | 182 | **338** | +85.71% |
| 32 个进程读 8&nbsp;MiB 上下文总 PSS（openEuler） | 逐进程复制 | 428.44&nbsp;MiB | **52.64&nbsp;MiB** | −87.71% |
| 32 个进程读 8&nbsp;MiB 跨进程 IPC 传输量（openEuler） | 逐进程复制 | 268.44&nbsp;MB | **8,992&nbsp;B** | −99.997% |
| 32 个进程读 8&nbsp;MiB 上下文校验耗时（openEuler） | 逐进程复制 | 424.03&nbsp;ms | **310.85&nbsp;ms** | −26.69% |
| 默认沙箱中位耗时（openEuler 第 1/2 轮，ABBA） | 关闭沙箱同负载 | 56.065 / 55.898&nbsp;ms | **55.907 / 56.034&nbsp;ms** | −0.28% / +0.24% |
| 默认沙箱中位耗时（Ubuntu 复现，ABBA） | 关闭沙箱同负载 | 55.264&nbsp;ms | **58.938&nbsp;ms** | +6.65% |
| 双仓库增量修改与撤销重验总耗时（S2 + S3） | 原生组 / 加固组 | 69.354 / 43.634&nbsp;s | **33.112&nbsp;s** | −52.26% / −24.11% |
| 双仓库六阶段模型调用次数（含重试） | 原生组 / 加固组 | 29 / 26 | **22** | −24.14% / −15.38% |
| C1 执行中途 `SIGKILL` 恢复耗时 P95（`order_service`） | 原生组 / 加固组 | 5.954 / 5.696&nbsp;s | **1.132&nbsp;s** | −80.99% / −80.13% |
| 128 项六智能体规则任务实付费用（`deepseek-flash`） | 无缓存无裁剪全量执行 | 3.63&nbsp;元 | **0.95&nbsp;元** | −73.83% |
| 32 项代码修复批模型调用 / 总 Token（`deepseek-flash`） | 无缓存无裁剪全量执行 | 288&nbsp;次 / 235,007 | **208&nbsp;次 / 69,627** | −27.78% / −70.37% |

补充机制验收：

- **安全隔离探针**：openEuler 两轮与 Ubuntu 复现均实现 **300/300** 拦截（跨租户 80、撤权/沙箱/账本 95、HTTP 控制面 25、随机模糊 100）；双仓库默认路径隔离探测中，LangGraph 原生组存在 3/3 越权，加固组与 VIEG 均为 0。
- **综合故障注入**：openEuler 两轮与 Ubuntu 复现中每轮 **1,087** 次事件全部按预期处置（含 27 项无回执操作按设计转人工），480 个已提交节点全部复用，20 个存活进程由 `pidfd` 接管，重复副作用、陈旧命中与越权均为 0；openEuler 两轮崩后 CPU 时间分别降低 41.31% 与 39.05%。
- **跨智能体 IPC**：128 项任务中 1,537 条持久化消息 **100%** 送达且断连可恢复，中位延迟 2.185 ms，P95 延迟 **3.056 ms**（单条重启后恢复投递的最大延迟为 113.063 ms）。

### 真实多智能体工程修复

在 openEuler 24.03 LTS（2 vCPU、1 GiB、`deepseek-flash`）上，三组系统分别对订单服务 `order_service` 和库存账本 `inventory_ledger` 执行首次修复（S1）、局部需求变更（S2）与撤销旧授权后重验（S3），三组均不执行缓存预热，且共用同一语法反馈重试逻辑与独立 ZIP 判题规则。

<p align="center">
  <img src="docs/fig-6-1.png" alt="图 6-1 双仓库端到端开销" width="720">
</p>

<p align="center">
  <strong>图 6-1</strong>　双仓库六阶段端到端开销对比（对应设计开发报告第 6.2.1 节）。各项以 LangGraph 原生组为 100%；前三项覆盖 S1–S3 全部六阶段，耗时项仅累计 S2 增量修改与 S3 撤销重验。
</p>

| 双仓库六阶段指标 | LangGraph 原生组 | LangGraph 加固组 | VIEG |
| :--- | ---: | ---: | ---: |
| 单元测试与 ZIP 独立复验 | 6/6 | 6/6 | 6/6 |
| 模型调用总次数（其中重试） | 29（5） | 26（4） | **22（0）** |
| 总 Token 消耗 | 44,119 | 36,353 | **32,657** |
| 实付结算费用（元） | 0.12 | 0.10 | **0.08** |
| 订单服务 S1 首次修复耗时（s） | **12.001** | 13.886 | 15.632 |
| S2 增量修改 + S3 撤销重验合计耗时（s） | 69.354 | 43.634 | **33.112** |
| 默认路径探针越权次数 | 3 | 0 | 0 |

在 `order_service` 首次修复中另设 3 处 `SIGKILL` 故障注入点（每组每点 3 轮）。C4 检查授权代次撤销，表中接口情况仅指本次受测配置。

| 故障场景 | 指标 | LangGraph 原生组 | LangGraph 加固组 | VIEG |
| :--- | :--- | ---: | ---: | ---: |
| C1：节点运行中途终止 | 恢复耗时 P95（ms） | 5,954.27 | 5,696.28 | **1,131.79** |
| C2：写出后、提交前中断 | 物理重复发布次数 | 3 | 0 | **0** |
| C2：写出后、提交前中断 | 运行时恢复 | 3/3 | 3/3 | 3/3 |
| C2：写出后、提交前中断 | ZIP 独立复验 | 3/3 | 3/3 | 2/3 |
| C2：写出后、提交前中断 | 恢复耗时 P95（ms） | 3,300.92 | 3,028.49 | **1,283.29** |
| C3：上游审查已提交、发布前终止 | 恢复耗时 P95（ms） | 3,208.04 | 3,205.61 | **1,131.80** |
| C4：撤销旧代次后同输入重跑 | 每轮拦截陈旧缓存数 | 无此接口 | 无此接口 | **5** |

另一个[四仓库实验](REPORT.md)使用订单、库存、限流和发票四个工程。12 个阶段全部通过单测与 ZIP 复验，S2 各复用 3 个未变更模块，耗时 3.17–4.39 秒。S3 共撤销 87 条授权，拦截 20 次陈旧请求。这批实验在 S2 计时前准备了缓存，与[双仓库无预热对照](docs/CLASSIC_ARCH_COMPARISON.md)分开统计。

<details>
<summary><strong>实验分析与适用范围</strong></summary>

- 在[首轮 576 个合成工作包](docs/data/v2_formal/repeat1/suite4/part_a_same_info.json)中，Joint 按时交付 220 个，最少调用优先（`fewest`）交付 208 个。内存、CPU 受限时，Joint 分别多交付 12 个和 2 个。调用额度受限时，Joint 少交付 2 个（60 对 62）。合计 24 批，长任务按时交付量从 29 个增至 50 个，长任务无一按时完成的批次从 6 批降至 0 批。
- 在[另一组轨迹回放](docs/data/v2_formal/repeat1/suite4/part_b_system_ablation.json)中，保持缓存与裁剪开启，仅将 FIFO 换为 Joint，按时交付量从 318 个增至 338 个，估算成本上升 6.83%。
- 订单首次修复中，VIEG 比原生组多用 3.631 秒。双仓库后两阶段共复用 4 个节点，耗时比原生组缩短 52.26%。
- PSS 衡量本机物理内存占用。另两组实验测量模型输入裁剪和结果复用带来的 Token 变化，128 项规则任务与 32 项修复任务的总 Token 分别减少 85.29% 和 70.37%。
- C1 中，VIEG 通过 pidfd 接管原进程，恢复 P95 为 1.132 秒。另测的 3 次 `C1_uncertain` 均转人工确认，P95 为 4.89 ms。C2 三轮均恢复且没有重复发布，其中一轮的补丁在故障发生前就未通过单测，因此 ZIP 复验为 **2/3**。
- 系统在单机上运行，沙箱与宿主共用内核。周期读取 `/proc` 可能漏掉短进程的瞬时峰值。双仓库对照使用一种模型，每个仓库各跑一轮。

</details>

<a id="运行一次工程修复"></a>

## 快速开始

### 环境要求

| 使用场景 | 环境要求 |
| :--- | :--- |
| 文件清单核对与实验数据复算 | Python 3.11+（仅需标准库） |
| 离线编译与本地控制台演示 | Linux x86-64（正式测试于 openEuler 24.03 LTS `6.6.0-28`，构建与复测兼容 `24.03 LTS SP4`）、Rust/Cargo、C/C++ 工具链、Python 开发头文件；Rust 依赖全部随 `rust/vendor/` 提供 |
| 内核硬隔离与资源组验证 | 非特权账户、用户级 systemd 及已委派的 `cgroup v2` 子树（核对执行回执中的 `enforcement=cgroup_v2`） |
| 完整自动化回归 | 另需 [Python 测试依赖](baselines/langgraph/requirements.lock)、同次构建的 `_aios_native.so` 原生扩展及 `AIOS_TEST_CGROUP_ROOT`，见 [experiments/README.md](experiments/README.md#回归环境) |

### 编译和运行

请在**全新克隆的仓库根目录**先核对清单，再构建和测试。`verify_tree.py` 还会检查清单外文件，已有的 `rust/target/`、`__pycache__/` 或 `.pytest_cache/` 可能导致检查失败。离线演示使用固定补丁，无需网络、GPU 或云端模型密钥。

```bash
# 1. 核对文件清单与归档数据
sha256sum -c --quiet FILES.sha256 && python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py

# 2. 离线编译主控进程与执行器等 5 个核心二进制
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd \
  -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service \
  -p aios-cgroup --bin aios-psi-preempt)

# 3. 启动本地控制台（离线固定补丁模式）
AIOS_ENGINEERING_PYTHON="$(command -v python3)" \
AIOS_ENGINEERING_ROOT="$PWD" \
AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

启动后在浏览器打开 `http://127.0.0.1:18892/console/` 提交 `order_service`，可查看初始失败断言、三模块补丁与复测过程，并下载 `<job_id>_delivery.zip`。解压后在包含 `src/` 与 `tests/` 的目录下运行 `PYTHONPATH="$PWD/src" python3 -B -m unittest discover -s tests -v`，应通过全部 3 个公开测试用例。

> **验证内核硬隔离**：默认启动使用进程组。请先将 `AIOS_CGROUP_ROOT` 指向已委派的专用 cgroup v2 子树，再在上方启动命令末尾追加 `--cgroup-root "$AIOS_CGROUP_ROOT"`。确认回执包含 `enforcement=cgroup_v2` 和 `cgroup_path`。[发布恢复与并发复验](docs/native-engineering-demo.md#验证发布中断后的恢复)

<a id="复核与测试"></a>
<a id="实验复核"></a>

## 实验复现

### 赛题要求与实验证据

| 赛题条款 | 实验证据 | 复核入口 | 图号 |
| :--- | :--- | :--- | :--- |
| 4.1&nbsp;国产系统 | [首轮记录](docs/data/v2_formal/repeat1/suite4/ "首轮安全隔离与沙箱测量") · [安全探针](docs/data/v2_formal/repeat2/suite4/part_c_200_probes.json "第二轮 200 项结构化探针和 100 项随机探针")<br>[沙箱开销](docs/data/v2_formal/repeat2/suite4/part_d_overhead.json "第二轮 ABBA 沙箱开销") · [跨机复现](docs/data/v2_formal/host2_repro/suite4/ "Ubuntu 安全探针与开销复现") | [系统](tools/verify_v2_evidence.py) | 6-3 |
| 4.2&nbsp;联合调度 | [八策略对照](docs/data/v2_formal/repeat2/suite4/part_a_same_info.json "576 个工作包、8 种调度策略") · [机制消融](docs/data/v2_formal/repeat1/suite4/part_b_system_ablation.json "轨迹回放消融") · [五作业准入](docs/data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch.json "5 个作业同时到达") | [系统](tools/verify_v2_evidence.py) / [表格](tools/check_results.py) | 6-6、6-7<br>6-8、6-12 |
| 4.3&nbsp;执行抽象 | [四仓库修复](docs/data/v3_formal/nn_v3/repo_repair_app/summary.json "四仓库应用的 S3 撤权记录") · [授权撤销](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_summary.json "C4 授权代次撤销检查") | [应用](tools/verify_v3_evidence.py) / [架构](tools/verify_v4_2_arch.py) | 3-2、6-2 |
| 4.4&nbsp;故障隔离 | [崩溃恢复](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl "C1–C3 故障事件") · [故障注入](docs/data/v2_formal/repeat2/suite3a/summary.json "1,087 次综合故障注入") | [架构](tools/verify_v4_2_arch.py) / [系统](tools/verify_v2_evidence.py) | 6-4、6-5 |
| 4.5&nbsp;上下文 | [内存共享](docs/data/v2_formal/repeat2/suite2/summary.json "1–32 个读者共享 memfd") · [规则任务](docs/data/v3_formal/nn_v3/suite1a/summary.json "128 项规则任务") · [代码修复](docs/data/v3_formal/nn_v3/suite1b/summary.json "32 项代码修复任务") | [系统](tools/verify_v2_evidence.py) / [应用](tools/verify_v3_evidence.py) | 6-9、6-10 |
| 4.6&nbsp;复杂应用 | [双仓库对照](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl "双仓库共 6 个阶段") · [四仓库验证](docs/data/v3_formal/nn_v3/repo_repair_app/summary.json "四仓库共 12 个阶段") | [架构](tools/verify_v4_2_arch.py) / [应用](tools/verify_v3_evidence.py) | 6-1、6-2 |
| 4.7&nbsp;进程通信 | [消息流水](docs/data/v3_formal/nn_v3/suite1a/ipc.jsonl "1,537 条消息投递记录") · [描述符传递](docs/data/v2_formal/repeat2/suite2/summary.json "SCM_RIGHTS 传输量") | [应用](tools/verify_v3_evidence.py) / [表格](tools/check_results.py) | 6-9、6-11 |

### 数据复算

在仓库根目录运行以下命令，离线核对第二主机复现、应用批量、架构对照及七张补充表，无需模型密钥。

```bash
python3 -B experiments/verify.py
```

统一入口会检查预注册脚本摘要。单独运行 V2、V3 工具时，按[分项重算说明](experiments/README.md#分项重算的范围)指定材料范围和参数。第三轮架构对照与七张补充表可以分别复算。

```bash
d=docs/data/v4_2_arch_comparison
python3 -B tools/verify_v4_2_arch.py \
  --run-dir "$d"/nn_v4_4_arch \
  --prereg "$d"/preregistration_v4_4_arch.json \
  --skip-binary-files
python3 -B tools/check_results.py
```

`python3 -B experiments/verify.py --include-systems` 还会检查早期两轮系统测量。第二轮重启前的计数未落盘，[历史审计](docs/data/v2_formal/audit_report_v2.json)仅记录 1,172/2,351 次重校验，因此完整审计预期返回非零退出码。修复计数持久化后的[独立应用批次](docs/data/v3_formal/audit_report_v3.json)记录了全部 2,351 次重校验。

### 自动化验收

**论文验收结果**：738 项自动化测试全部通过，其中 Rust 440 项、Python 298 项。

<details>
<summary><strong>交付环境复测与跳过项</strong></summary>

在 openEuler 24.03 LTS SP4 交付环境按 [回归环境](experiments/README.md#回归环境) 复测时，Rust 440 项、Python 295 项通过（合计 735 项通过、0 项失败），另有 `tools/nn/test_accept_readback.py` 中 3 项依赖仓库外历史 RC2/RC3 验收目录的用例按规则跳过，未计入通过数。

</details>

Rust 离线回归：

```bash
(cd rust && cargo test --workspace --offline --locked)
```

注：在 Rust 1.100.1 上编译器会对调度器中的 `fetch_update` 产生弃用告警，若额外开启 `RUSTFLAGS="-D warnings"` 会导致编译中止；默认离线回归不受影响，完整 Python 回归步骤见 [experiments/README.md](experiments/README.md#回归环境)。

## 源码与文档导航

运行时核心位于 [rust/crates/](rust/crates/)。可从 [aiosd](rust/crates/aios-web/src/bin/aiosd.rs) 追踪请求如何进入调度器，再看 [aios-worker](rust/crates/aios-worker/src/bin/aios-worker.rs) 如何执行隔离任务。

```text
agent-runtime/
├── README.md              # 项目总览
├── REPORT.md              # 实验索引
├── FILES.sha256           # 文件校验清单
├── LICENSE                # 代码与文档许可
├── THIRD_PARTY_NOTICES.md # 第三方声明
├── rust/
│   ├── crates/            # 12 个核心模块
│   ├── vendor/            # 离线依赖
│   └── licenses/          # 许可原文
├── aios/                  # 应用与兼容层
├── runtime/               # 服务与控制台
├── cerebrum/              # Python SDK
├── baselines/             # LangGraph 对照
├── benchmarks_v2/         # 基准与判题
├── examples/              # SDK 接口示例
├── experiments/           # 实验复核
├── tests/                 # 回归测试
├── tools/                 # 驱动与审计
└── docs/                  # 报告与技术文档
    └── data/              # 原始实验数据
```

| 类别 | 文档 |
| :--- | :--- |
| 设计与实现 | [设计开发报告](docs/VIEG-Runtime-设计开发报告.pdf) · [系统架构](docs/TECHNICAL_REPORT.md) · [联合调度](docs/JOINT.md) · [源码导读](docs/README.md) |
| 实验与复现 | [实验索引](REPORT.md) · [架构对照](docs/CLASSIC_ARCH_COMPARISON.md) · [专项基准](docs/IMPACT.md) · [订单复验](docs/native-engineering-demo.md) |
| 开源与合规 | [AI 工具使用说明](docs/AI_USAGE.md) · [开源许可](LICENSE) · [第三方声明](THIRD_PARTY_NOTICES.md) |

## 研发历程

按[报告第 4 章](docs/VIEG-Runtime-设计开发报告.pdf#page=26)划分，项目经历四个阶段。三轮正式实验均先登记方案，再归档结果。

<table>
  <thead><tr><th width="145">2026 年</th><th width="110">阶段</th><th>主要工作与成果</th></tr></thead>
  <tbody>
    <tr><td>11.01–11.25</td><td>原型开发</td><td>用 Python 标准库实现任务编排、并发限制和超时终止。</td></tr>
    <tr><td>12.03–12.15</td><td>核心重写</td><td>用 Rust 重写核心，在 openEuler 上实现沙箱、共享内存、联合调度和崩溃恢复，归档<a href="docs/data/v2_formal/">首轮系统测量</a>。</td></tr>
    <tr><td>12.15–12.16</td><td>应用验证</td><td>接入 DeepSeek，运行 128 项批量任务。四个仓库的<a href="docs/data/v3_formal/nn_v3/repo_repair_app/summary.json">三阶段修复</a>共 12 个阶段，全部通过单元测试和 ZIP 复验。</td></tr>
    <tr><td>12.16 至交稿</td><td>对照与交付</td><td>改进缓存键与上下文摘要，在相同资源预算下对比 LangGraph 原生组与加固组，完成<a href="docs/data/v4_2_arch_comparison/audit_report_v4_4.json">第三轮离线复核</a>。</td></tr>
  </tbody>
</table>

因赛事平台关闭公开注册，团队在 [GitHub 开发仓库](https://github.com/Tzddd6/agent-runtime) 协作开发，由队伍账号同步至[赛事 GitLab](https://gitlab.eduxiji.net/T2026181239912994/project3328599-424673)。报告图 4-1 统计了 2026 年 11 月 1 日至 12 月 16 日 GitHub 主线的 151 次提交。

[报告第 7 章](docs/VIEG-Runtime-设计开发报告.pdf#page=39)记录了沙箱兼容、计数持久化和动态任务缓存键等问题的排查过程。

<a id="项目信息"></a>

## 参赛信息与开源许可

| 项目 | 内容 |
| :--- | :--- |
| 赛事与赛道 | 2026 年全国大学生计算机系统能力大赛 · 操作系统设计赛（中西部与华南区域赛）· OS 功能挑战赛道（A 级） |
| 官方赛题 | `proj3` — 面向多智能体的操作系统级执行时（Agent Runtime） |
| 参赛项目 | `proj3-VIEG`（VIEG Runtime） |
| 参赛高校与队伍 | 哈尔滨工业大学（深圳） · 不想变成男娘队（队伍编号：`T2026181239912994`） |
| 指导教师 | 夏文 |
| 技术报告 | [docs/VIEG-Runtime-设计开发报告.pdf](docs/VIEG-Runtime-设计开发报告.pdf) |

### 团队分工

| 成员 | 主要工作（报告表 8-1） |
| :--- | :--- |
| 戴子涵 | 总体架构、统一执行对象、增量执行图、共享上下文与联合调度算法设计 |
| 陈鹏 | cgroup 资源隔离、命名空间与 openEuler 备用沙箱实现，仓库与第三方许可整理，演示视频制作 |
| 卢宇翔 | 三轮正式实验的登记、执行及离线复核，设计开发报告撰写 |

**AI 工具使用**：OpenAI Codex 与 Google Antigravity 用于代码检索、改动起草、故障分析和文档核对。研发工具版本、交互实例及人工复核方式见 [AI 工具使用说明](docs/AI_USAGE.md)。

### 开源许可

- **源代码**：团队自研源代码采用 [MIT 许可证](LICENSE)。
- **文档**：团队原创的 README、设计开发报告、技术文档和原创图表采用 [知识共享署名—相同方式共享 4.0 国际许可协议（CC BY-SA 4.0）](https://creativecommons.org/licenses/by-sa/4.0/deed.zh-hans)。
- **第三方材料**：依赖、引用图文、外部基准与数据保留各自的版权与许可，详见[第三方来源说明](THIRD_PARTY_NOTICES.md)。
