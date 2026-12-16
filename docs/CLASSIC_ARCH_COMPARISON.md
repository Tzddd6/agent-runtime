# 经典架构定位对比与实证评估（`v4.1-arch-prereg`）

本文档对照评估 **VIEG** 与两类官方 **LangGraph** 基线（**LangGraph-stock**、**LangGraph-hardened 组合基线**），并补充与 **Temporal / Argo**、**Kubernetes / Ray** 及同信息 **FIFO / EDF / DRF / fewest / joint2** 调度策略的分层对比。全部在线实时大模型实验均在 NN（`openEuler 24.03 LTS`，`systemd-run --user` `CPUQuota=200% MemoryMax=1G`、`enforced_2vcpu_1gib = true`）上基于同一套冻结构建与 `deepseek-flash`（`temperature=0`、`reasoning_effort=low`、`max_tokens_cap=4096`）实测完成。

> [!IMPORTANT]
> **预注册演进与审计留痕（透明披露）**：
> - `v4.0-arch-prereg`（`91b4fc0a`）在 NN 实测 Stage 2 时因 `code_reviewer` 上限仅 `1024` tokens 且 `max_retries=0` 而触发 reasoning token 截断失败（`vieg_api.rs` 按 `finished=false` 判失败并跳过下游 `release_publisher`）。
> - 在不改任何 Rust 二进制（[v4-arch-build/SHA256SUMS](data/v4_arch_comparison/v4-arch-build/SHA256SUMS)）和 cgroup 包络的前提下，实验前重冻结为 `v4.1-arch-prereg`（`a7ae3c39`，[preregistration_v4_arch.json](data/v4_arch_comparison/preregistration_v4_arch.json)），仅将双方 `code_reviewer` 对称设为 `max_tokens=4096`、为 VIEG LLM 节点补充 `max_retries=2` 与 `context_byte_budget=4096` 并在 `repo_repair_app.py` 增设 fail-fast 状态检查。
> - 实验后发现冻结的初版审计脚本 [verify_arch_comparison.py](../tools/verify_arch_comparison.py) 存在一处字段名 bug（读取不存在的 `rec['res_model']` 而非网关日志的 `rec['model']`），且其硬性要求基线 `langgraph_stock` Exp2 `3/3` 全通过、`vieg C2` 将崩溃前 LLM 预生成单测通过与崩溃后运行时恢复合并计数。我们**原封不动保留** [preregistration_v4_arch.json](data/v4_arch_comparison/preregistration_v4_arch.json)、[verify_arch_comparison.py](../tools/verify_arch_comparison.py) 及其原始输出 [audit_report_v4_frozen_verifier.json](data/v4_arch_comparison/audit_report_v4_frozen_verifier.json)，另由 [audit_v4_arch_recompute.py](../tools/audit_v4_arch_recompute.py) 执行全原始流水重算并明确记录全部 5 项 `prereg_deviations`（[audit_report_v4.json](data/v4_arch_comparison/audit_report_v4.json)，`"passed": true, "failures": []`）。

---

## 1. 公平性控制与非对比边界

1. **严格同条件对照（LangGraph 两组 vs VIEG）**：
   - **模型与参数**：三方共用同一 `ViegGateV2` 环回审计网关与真实 DeepSeek API（`deepseek-flash`，`temperature=0`、`reasoning_effort="low"`、`max_tokens_cap=4096`；`exp1` `164/164`、`exp2` `43/43` 调用均为 `HTTP 200` 且 `model_match=true`）。
   - **官方持久化基线与版本锁定**：`langgraph==1.3.3`、`langgraph-checkpoint-sqlite==3.2.0`、`openai==3.69.1`（见 [requirements.lock](../baselines/langgraph/requirements.lock)），均使用官方 `langgraph.checkpoint.sqlite.SqliteSaver`；针对发现的 `langgraph==1.3.3` 默认 `durability="async"` 在立即 `SIGKILL` 下丢失上步 checkpoint 问题，两组均显式启用 **`durability="sync"`**，确保 `C3` 基线反映真正的同步持久 checkpoint 语义。
   - **共享任务域与资源限制**：同一 `order_service` 多文件仓库与 3 阶段修复/ZIP 交付流程、同构提示词模板、同一 `ExternalPublishSink` 外部发布接收器，运行于同一 `CPUQuota=200% MemoryMax=1G` cgroup 限制（`cpu_max = "200000 100000"`、`memory_max_bytes = 1073741824`）。
2. **明确的对比禁区**：
   - **不拿 LangGraph 比 `joint2` 调度**：LangGraph 作为应用层编排库本不规定集群多租户资源准入策略；资源感知调度仅单独与同信息 `FIFO / EDF / DRF / fewest` 等比较。
   - **不把差异归因于上下文压缩比**：未给 LangGraph 复刻 VIEG 的 VEC + 结构化 `BudgetView` 时，不能宣称“相对 LangGraph 节省 Token”。恰恰相反，Exp2 实测显示 **VIEG 消耗了更多总 Token（`32,670` vs `langgraph_hardened` `19,032`）**，原因在于 `repo_repair_app.py` 为 VIEG `code_reviewer` 开启了 `inject_upstream=True`（注入上游 3 个补丁模块内容），而 LangGraph `code_reviewer` 仅接收布尔测试结果摘要（如实披露，不做反向宣传）。

---

## 2. 经典架构机制对照表

客观承认各系统原生强项（例如 **LangGraph 原生支持持久 checkpoint、interrupt/resume 与动态 `Send` 分支**；差异不在“能不能恢复图”，而在于 **VIEG 将 epoch、验证器重校验、上下文视图、副作用账本、cgroup/沙箱隔离与 DRF/joint2 调度统一内建于 OS 执行时而非应用层拼装**）。

| 机制 / 维度 | `LangGraph-stock` (`langgraph==1.3.3`) | `LangGraph-hardened` (组合基线) | `Temporal / Argo` (定性定位) | `Kubernetes / Ray` (定性定位) | `VIEG` (`v4-arch-build`) |
| --- | --- | --- | --- | --- | --- |
| **执行图与动态分支** | 官方 `StateGraph` + `Send` 动态 fan-out（[graph_runner.py](../baselines/langgraph/graph_runner.py)） | 同左（官方图编排） | Workflow / DAG + child workflow | Pod/Task 启动原语，无统一语义 DAG | 运行时 `dynamic_plan` + WAL 状态机，静态与派生节点统一纳管 |
| **故障恢复持久化单位** | 图超步 state（`SqliteSaver`；实测需显式 `durability="sync"` 防 `SIGKILL` 丢步） | 同左 | 确定性事件历史重放（Activity 重试/心跳） | 进程/容器重启策略，无节点输出语义验证 | 节点执行对象（AEO）+ SQLite WAL + 租约状态 |
| **外部副作用去重 (`C2`)** | 无原生账本；外部工具完成但超步未提交前 `SIGKILL` 后**重放重复发布** | 需应用层自建 `AppIdempotencyStore`（[idempotency_store.py](../baselines/langgraph/idempotency_store.py)）包装外部发布 | Activity 心跳 + 应用侧幂等 key（Temporal 不替外部工具去重） | 无应用级副作用账本，仅靠幂等 Job/Controller | 运行时原生 `SideEffectLedger`（`Proceed` / `AlreadyCommitted` / `RequireManual`） |
| **跨崩溃孤儿进程接管 (`C1`)** | 崩溃后重新执行未提交节点（仅恢复图状态，无法接管仍在跑的子进程） | 同左 | 心跳超时后重建/重试 Activity | Pod 重建而非单调用细粒度结果接纳 | 持久化作业走 `AttachRunning` 自治接纳原子 `.result.json`；非持久化不确定态诚实升级 `RequireManual` |
| **版本 `epoch` 与增量复用 (`C4`)** | 无节点级版本/验证器绑定与主动失效拦截 | 需外部自研缓存/失效逻辑 | Replay 依赖代码确定性与版本补丁（Patching），非验证器重校验 | 镜像/标签版本替换，无节点输出级校验缓存 | 原生持久 `VecStore`：`epoch` 门禁 + `revoke-epoch` + 命中独立重校验并落库审计 |
| **代码执行 OS 隔离** | 默认无 OS 沙箱（子进程直接继承主机读写与回环网络能力） | 需外部调用 `aios-worker --sandbox-exec` 包装测试/ZIP 子进程 | Worker 容器/Pod 外部隔离 | 强进程/容器与集群资源放置、cgroup 隔离 | 原生绑定 `cgroup` + `namespace` / `seccomp` + `memfd` 租约与 `revoke-lease` 终止绑定 PID |
| **多租户模型预算与调度** | 无内建 LLM 调用配额 / token 预算 / DRF+期限联合调度 | 需外挂网关/限流器（[graph_hardened.py](../baselines/langgraph/graph_hardened.py)） | 队列限速 / Worker slot，非 CPU+内存+API 调用三向量联合调度 | CPU/Mem 资源放置最强，但不感知模型调用预算与 VEC 收益 | 原生 `CPUQuota`/Mem/API calls 联合准入（`joint2` / DRF / EDF / FIFO） |
| **额外应用层胶水代码开销** | 0 行幂等/隔离封装 | `idempotency_store.py` (`66` LOC) + `graph_hardened.py` (`14` LOC)（[code_overhead.json](data/v4_arch_comparison/nn_v4_arch/exp2_e2e_order_service/code_overhead.json)） | 需业务封装心跳、幂等 key 与外部沙箱 | 需业务封装状态恢复、DAG 契约与 LLM 语义缓存 | 0 行自拼幂等/沙箱胶水（均由 `aiosd` 原生提供） |

---

## 3. 实验一：真实 `SIGKILL` 崩溃恢复与重复副作用（NN 3 轮）

在 `order_service` Stage 1 等价语义点注入真实内核 `os.kill(..., SIGKILL)`（与 `aiosd` 跨崩溃恢复）：
- **`C1` / `C1_attach_running`**：节点执行中（未提交）被杀（VIEG 持久化 `subprocess` 触发 `AttachRunning` 自治接管）。
- **`C1_uncertain`**：VIEG 非持久化不可重放态在不确定窗口被杀（诚实暴露 `RequireManual` 人工升级后解决，不隐瞒能力边界）。
- **`C2`（核心）**：外部 `ExternalPublishSink` 物理写入已发生、工作流提交前被杀（VIEG 由 `aios-lease-worker` 子进程物理追加同一接收器文件后强杀 `aiosd`）。
- **`C3`**：上游 `code_reviewer` 已提交、`release_publisher` 启动前被杀（验证 `SqliteSaver durability="sync"` 与 VIEG 上游节点复用，`llm_reexec_after_resume = 0`）。
- **`C4_epoch`**：`/api/v2/tenants/revoke-epoch` 撤销旧 epoch 后对同输入重跑增量任务，验证陈旧缓存拦截率与陈旧结果泄露数。

> 注意同时报告**“物理重复发布数 / 运行时恢复率”**和**“端到端 `zip_retest_passed` 完整率”**：`vieg C2 rep 0` 与 `langgraph_stock C3 rep 2` 在 `SIGKILL` **前/之外**因 `deepseek-flash` 随机代码生成一次未通过单测导致 `zip_retest_passed=false`，两者的崩溃恢复机制本身均已成功执行（见 [exp1_summary.json](data/v4_arch_comparison/nn_v4_arch/exp1_crash_recovery/exp1_summary.json) 与 [audit_report_v4.json](data/v4_arch_comparison/audit_report_v4.json)）。

| 系统 | 注入点 | 试验数 | 运行时崩溃恢复成功 | `zip_retest_passed` (`recovered_ok`) | 物理重复发布数 (`duplicate_publishes`) | 陈旧命中 (`stale_results`) | 需人工 (`manual_required`) | 恢复 P95 耗时 (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `langgraph_stock` | `C1` | 3 | `3 / 3` | `3 / 3` | `0` | `0` | `0` | `4,850.94` |
| `langgraph_stock` | **`C2`** | 3 | `3 / 3` | `3 / 3` | **`3`**（每次均双写：`2, 2, 2` 次） | `0` | `0` | `3,046.01` |
| `langgraph_stock` | `C3` | 3 | `3 / 3`（`llm_reexec=0`） | `2 / 3`（rep 2 单测未过） | `0` | `0` | `0` | `3,277.60` |
| `langgraph_stock` | `C4_epoch` | 1 | 不支持 | `0 / 1` | N/A | N/A | `0` | `—` |
| `langgraph_hardened` | `C1` | 3 | `3 / 3` | `3 / 3` | `0` | `0` | `0` | `4,558.63` |
| `langgraph_hardened` | **`C2`** | 3 | `3 / 3`（应用层去重） | `3 / 3` | **`0`**（外部写入 `1, 1, 1` 次） | `0` | `0` | `2,823.20` |
| `langgraph_hardened` | `C3` | 3 | `3 / 3` | `3 / 3` | `0` | `0` | `0` | `3,036.35` |
| `langgraph_hardened` | `C4_epoch` | 1 | 不支持 | `0 / 1` | N/A | N/A | `0` | `—` |
| **`vieg`** | `C1_attach_running` | 3 | **`3 / 3`**（`autonomous_takeover`） | N/A | `0` | `0` | `0` | **`1,137.43`** |
| **`vieg`** | `C1_uncertain` | 3 | `3 / 3`（经人工裁决解决） | N/A | `0` | `0` | **`3 / 3`**（诚实升级） | `4.26`（检测延迟） |
| **`vieg`** | **`C2`** | 3 | **`3 / 3`**（`attempts=1`、`autonomous_takeover`） | `2 / 3`（rep 0 崩前单测未过） | **`0`**（物理发布 `1, 1, 1` 次） | `0` | `0` | **`1,284.07`** |
| **`vieg`** | `C3` | 3 | **`3 / 3`**（`upstream_reused`、`llm_reexec=0`） | N/A | `0` | `0` | `0` | **`1,134.29`** |
| **`vieg`** | `C4_epoch` | 3 | **`3 / 3`**（`stale_rejections=5/次`） | **`3 / 3`** | `0` | **`0`** | `0` | `—` |

```mermaid
xychart-beta
    title "Experiment 1 (C2): Physical Duplicate Publishes and P95 Recovery Latency (ms)"
    x-axis ["LangGraph-stock", "LangGraph-hardened", "VIEG"]
    y-axis "P95 Recovery (ms) / Duplicates x1000" 0 --> 3500
    bar [3046.01, 2823.20, 1284.07]
    bar [3000, 0, 0]
```

> 图注：左柱为 `C2` 恢复 P95 耗时（ms：`3,046.01` vs `2,823.20` vs `1,284.07`）；右柱为物理重复发布次数放大 `×1000` 展示（`LangGraph-stock = 3` 次重复、`LangGraph-hardened = 0` 次、`VIEG = 0` 次）。

---

## 4. 实验二：真实多文件端到端 `order_service` × 3 阶段（NN 实测）

三套系统执行完全一致的 `order_service` 3 阶段修复与 ZIP 验证流水（`Stage 1` 初修 → `Stage 2` 增修 `refunds.py` → `Stage 3` 失效后全重验；`vieg` 零隐藏预热、`baseline_files=s1.final_files`），并独立执行默认执行路径的 4 项沙箱逃逸/合法读写探针（见 [exp2_summary.json](data/v4_arch_comparison/nn_v4_arch/exp2_e2e_order_service/exp2_summary.json) 与 [exp2_probes.json](data/v4_arch_comparison/nn_v4_arch/exp2_e2e_order_service/exp2_probes.json)）：

| 指标 | `LangGraph-stock` | `LangGraph-hardened` (组合基线) | `VIEG` |
| --- | --- | --- | --- |
| 阶段单测通过数 | `2 / 3`（Stage 3 重试 2 次仍失败） | **`3 / 3`** | **`3 / 3`**（`retries_used = 0`） |
| 独立 ZIP 解包复验通过数 | `2 / 3` | **`3 / 3`** | **`3 / 3`** |
| LLM 调用数 (`calls`) | `16` | `14` | **`13`** |
| 总消耗 Token (`prompt / total`) | `8,329 / 26,144` | **`6,593 / 19,032`** | `15,190 / 32,670`（因 `code_reviewer` `inject_upstream=True`） |
| `/user/balance` 实测结算 (`CNY`) | `0.08` | `0.00`（`0.01 CNY` 账单粒度阈值内） | `0.05` |
| 阶段 `P95` 墙钟耗时 (`ms`) | `49,324.0` | `27,180.0` | **`17,252.0`** |
| 运行时动态派生 `patch_*` 节点 | `5` | `5` | `3` |
| 持久 `epoch` 失效拦截 (`stale_rejections`) | `0`（无机制） | `0`（无机制） | **`5`** |
| 默认路径沙箱越权违例 (`isolation_violations`) | **`3 / 3` 失守**（工作区外读写+TCP 全通） | **`0`**（外部 `aios-worker --sandbox-exec`） | **`0`**（原生 `aios-worker --sandbox-exec`） |
| 额外应用层幂等/隔离胶水行数 | `0`（不具备防重与隔离） | `66`（[idempotency_store.py](../baselines/langgraph/idempotency_store.py)） + `14`（[graph_hardened.py](../baselines/langgraph/graph_hardened.py)） LOC | `0` |

**Exp2 小结**：
1. 在功能正确性与 OS 隔离上，**`LangGraph-hardened` 与 `VIEG` 均达成 `3/3` 端到端阶段通过及 `0` 沙箱违例**，证明通过外部拼装幂等存储 + `aios-worker --sandbox-exec` 确实可以把 LangGraph 加固到同等功能安全水平；但代价是业务方必须自行维护跨组件语义一致性、`durability="sync"`、应用侧去重库及外部沙箱封装，且仍无运行时持久 `epoch` 验证缓存失效能力。
2. `VIEG` 在 `deepseek-flash` 上实现了最快阶段 `P95`（`17,252 ms` vs `27,180 ms` / `49,324 ms`）、`0` 次单测重试与 `5` 次 Stage-3 持久 `stale_rejected` 拦截；同时也诚实观察到：**在默认 `inject_upstream=True` 注入完整上游响应时，VIEG `code_reviewer` 使总 Token 高于仅传测试布尔状态的 LangGraph 审查节点**，证明上下文注入策略仍需按任务类型谨慎裁剪，不可笼统声称对所有编排都“必然更省 Token”。

---

## 5. 独立调度对比与 FIFO 问题修复说明

本节将调度对比与架构/恢复对比完全解耦：

### 5.1 Priority #1：`fifo` `succeeded=false` 错判 bug 修复与 NN 复测

- **根因排查（已查实历史证据 [batch_decisions.jsonl](data/v3_formal/nn_v3/repo_repair_app/batch_decisions.jsonl)）**：旧 `v3.5` 数据中 `fifo_batch_urgent_1/2/3` 在 `finished_at_ms <= deadline_ms` 时出现 `succeeded: false` 被归类为 `late_count`，原因有两处：(1) `joint2` 与 `fifo` 共享 `tenant_id` 与节点模板且未标 `cacheable: false`；(2) [vieg_api.rs](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs) 的 `handle_workflow_admit_batch` 将所有 `!(out.ok && finish_ms <= deadline)` 一律计入 `late_count`，未区分执行失败与超期。
- **修复与实时复测结果**：[vieg_api.rs](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs) 已新增 `failed_count` 与逐条 `"outcome": "on_time"|"late"|"failed"` 字段，[repo_repair_app.py](../aios/apps/repo_repair_app.py) 已启用 `{policy}_{tenant}` 隔离与 `cacheable: False`。在 `v4.1-arch-prereg` 冻结 `v4-arch-build` 的 NN 实时 DeepSeek 复测中（[fixed_batch.json](data/v4_arch_comparison/nn_v4_arch/fixed_batch.json)）：
  - **`joint2`**：`admitted = 4`、`on_time = 4`、`late = 0`、**`failed_count = 0`**、`rejected_budget = 1`、`deferred_events = 6`、`jain = 0.8`；
  - **`fifo`**：`admitted = 4`、`on_time = 4`、`late = 0`、**`failed_count = 0`**、`rejected_budget = 1`、`deferred_events = 4`、`jain = 0.8`（不再发生跨策略 `failed=3` 污染；当短急包更极端并发时可参见历史 V2/Suite 4A 队列抢占场景）。

### 5.2 同信息 8 策略与调用受限档 `fewest` 负面结果（V2 Suite 4A）

以下继续引用同信息严格受控的 NN `repeat1` Suite 4A 数据（[suite4/summary.json](data/v2_formal/repeat1/suite4/summary.json)，`576` 包 = `calls / cpu / memory` 三资源档各 `192` 包，全同输入估值与预算模型）：

| 资源档 (`192` 包/档) | 策略 | 按时交付 (`on_time / total`) | 迟到 (`late`) | 长包按时 (`long_on_time`) | 平均 Jain 公平性 |
| --- | --- | --- | --- | --- | --- |
| **`calls`（调用受限档，负面结果）** | **`fewest`（最少剩余调用优先）** | **`62 / 192`**（吞吐第 1） | `1` | **`6`**（严重饥饿） | `0.8998` |
| `calls` | `joint2` | `60 / 192` | **`0`** | `10` | **`0.9433`** |
| `calls` | `edf` | `54 / 192` | `0` | `12` | `0.8978` |
| `calls` | `drf` | `50 / 192` | `0` | `15` | `0.9285` |
| `calls` | `fifo` | `49 / 192` | `1` | `17` | `0.8450` |
| `cpu` 档 | `joint2` | **`62 / 192`** | `2` | `14` | `0.8852` |
| `cpu` 档 | `fewest` / `edf` / `drf` / `fifo` | `60` / `58` / `56` / `53` | `3 / 2 / 1 / 3` | `7 / 9 / 13 / 14` | `0.8585 / 0.9152 / 0.9282 / 0.8617` |
| `memory` 档 | `joint2` | **`98 / 192`** | **`0`** | `26` | **`0.9771`** |
| `memory` 档 | `edf` / `fewest` / `fifo` / `drf` | `88 / 86 / 80 / 76` | `6 / 4 / 4 / 5` | `21 / 16 / 28 / 27` | `0.8890 / 0.8810 / 0.9369 / 0.9577` |
| **全档位汇总 (`576` 包)** | **`joint2` vs `fewest` / `edf` / `drf` / `fifo`** | **`220 / 576` (#1)** vs `208 / 200 / 182 / 182` | **`2`** vs `8 / 8 / 6 / 8` | `50`（**`zero_long_batches = 0`**）vs `29 (6 零长包批次)` | **`0.9352`** vs `0.8798 / 0.9006 / 0.9381 / 0.8812` |

> **负面结果诚实总结**：在 `calls` 资源成为唯一紧瓶颈的场景下，纯短作业贪心策略 **`fewest` 在按时完成总量上超过了 `joint2`（`62` vs `60`）**；`joint2` 的优势不在于所有单资源维度都拿吞吐单项第一，而在于综合多维瓶颈与长短包饥饿约束时将全局 `zero_long_batches` 保持为 `0`（对比 `fewest` / `joint` 各自有 `6` 个批次出现长包零完成）并将多档总量维持在 `220/576` 第 1。
