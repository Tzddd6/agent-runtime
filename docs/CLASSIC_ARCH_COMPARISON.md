# 经典架构定位对比与实证评估（`v4.4-arch-prereg`）

本文档对照评估 **VIEG（`v4.2-arch-build`）** 与两类官方 **LangGraph** 基线（**LangGraph-stock**、**LangGraph-hardened 组合基线**），并补充与 **Temporal / Argo**、**Kubernetes / Ray** 及同信息 **FIFO / EDF / DRF / fewest / joint2** 调度策略的分层对比。全部在线实时大模型实验均在 NN（`C202612042310037`，`openEuler 24.03 LTS`，`systemd-run --user` `CPUQuota=200% MemoryMax=1G`、`cpu_max="200000 100000"`、`memory_max_bytes=1073741824`、`enforced_2vcpu_1gib = true`）上基于同一套冻结构建与真实 `deepseek-flash`（`temperature=0`、`reasoning_effort="low"`、`max_tokens_cap=4096`）实测完成，并由未修改的冻结审计脚本 [verify_v4_2_arch.py](../tools/verify_v4_2_arch.py) 一次性零勘误通过（[audit_report_v4_4.json](data/v4_2_arch_comparison/audit_report_v4_4.json)：`"passed": true, "failures": []`）。

> [!IMPORTANT]
> **预注册演进与零勘误闭环（透明留痕）**：
> 全部历史预注册冻结提交与标签（`v4.0-arch-prereg` → `v4.4-arch-prereg`）均完整保留在 git 历史中，工作区目录仅保留干净零勘误的 **`v4.4-arch-prereg`** 正式构建与实测证据集：
>
> | 阶段标签 | 冻结构建 / 审计状态 | 变更原因与唯一改动面（实验阈值从未放宽） |
> | --- | --- | --- |
> | `v4.0-arch-prereg`（`91b4fc0a`） | `v4-arch-build`（见 git 历史） | 初版 `code_reviewer` 上限 `1024` tokens 且 `max_retries=0`，Stage 2 触发 reasoning token 截断失败。 |
> | `v4.1-arch-prereg`（`a7ae3c39`） | `v4-arch-build`（已由 `v4.4` 替代） | 对称调整 `max_tokens=4096` 与 `max_retries=2`；Exp1/Exp2 首轮跑通，但因初版 [verify_arch_comparison.py](../tools/verify_arch_comparison.py) 字段名 bug、单仓库规模及尚无零预热 VEC 跨阶段统一键而保留 5 项勘误记录。 |
> | `v4.2-arch-prereg`（`ed754fa1`） | **`v4.2-arch-build`**（[SHA256SUMS](data/v4_2_arch_comparison/v4.2-arch-build/SHA256SUMS)，`bff454c0...`） | 在 Rust 运行时新增两项核心机制：(1) `DagNodeSpec.self_contained_key` 使 Stage 1 动态派生节点与 Stage 2 静态节点对齐同一稳定 `VecStore` 执行键，实现零预热原生 VEC 复用；(2) `render_upstream_context` 将上游 LLM 系统调用摘要压缩为紧凑 `BudgetView`（`code_reviewer` 上限 `1024 B`）。 |
> | `v4.3-arch-prereg`（`315f1546`） | `v4.2-arch-build`（已由 `v4.4` 替代） | Part 2 扩至双仓库（`order_service` + `inventory_ledger` × 3 阶段）且 Part 0 设为同刻 `arrival_ms=0` 资源竞争；运行中因 `deepseek-flash` 输出截断在 `langgraph_stock` Stage 1 重试路径触发未捕获 `SyntaxError` 中止。 |
> | **`v4.4-arch-prereg`**（`c01efd50`） | **`v4.2-arch-build`（未修改 Rust，零勘误通过）** | 在 `aios/apps/repo_fixtures.py` 新增 `apply_valid_module_updates` 并对称接入 LangGraph 与 VIEG 重试循环以将语法错误反馈给 LLM；修复 `inventory_ledger` `stage1_spec` `physical_drift` 参数签名笔误；由冻结 [preregistration_v4_4_arch.json](data/v4_2_arch_comparison/preregistration_v4_4_arch.json) 先行落盘打 tag 后一次跑完，NN 全二进制审计与本地审计均输出 **`"passed": true, "failures": []`**。 |

---

## 1. 公平性控制与非对比边界

1. **严格同条件对照（LangGraph 两组 vs VIEG）**：
   - **模型与参数**：三方共用同一 `ViegGateV2` 环回审计网关与真实 DeepSeek API（`deepseek-flash`，`temperature=0`、`reasoning_effort="low"`、`max_tokens_cap=4096`；`exp1` 实测 `141` 条、`exp2` 实测 `77` 条调用回执全部记录真实 `HTTP 200` 与 `model_match=true`）。
   - **官方持久化基线与版本锁定**：`langgraph==1.3.3`、`langgraph-checkpoint-sqlite==3.2.0`、`openai==3.69.1`（见 [requirements.lock](../baselines/langgraph/requirements.lock)），均使用官方 `langgraph.checkpoint.sqlite.SqliteSaver` 且显式启用 **`durability="sync"`**，确保 `C3` 基线反映真正的同步持久 checkpoint 语义；两组与 VIEG 在重试路径中对称使用同一个 `apply_valid_module_updates` 模块验证与语法错误反馈逻辑（[common.py](../baselines/langgraph/common.py)、[graph_runner.py](../baselines/langgraph/graph_runner.py)、[repo_repair_app.py](../aios/apps/repo_repair_app.py)）。
   - **共享任务域与零隐藏预热**：双仓库（`order_service` + `inventory_ledger`）× 3 阶段修复与独立 ZIP 复验（`Stage 2` 与 `Stage 3` 对三系统均以 `baseline_files=s1.final_files` 传入，**无任何隐藏缓存预热**），共享同一 `ExternalPublishSink` 外部发布接收器与同一 `CPUQuota=200% MemoryMax=1G` cgroup 包络。
2. **明确的对比禁区**：
   - **不拿 LangGraph 比 `joint2` 调度**：LangGraph 作为应用层图编排库并不规定集群资源准入策略；多策略资源感知调度单独通过 `fixed_batch` 并发实测（`joint2` vs `fifo`）与同信息 V2 Suite 4A（`joint2 / fewest / edf / drf / fifo`）评测。
   - **诚实说明端到端 Token 降幅来源**：V4.4 中 VIEG 在 `Exp2` 上同时实现比 `LangGraph-hardened` 与 `LangGraph-stock` 更少的总调用（`22` vs `26` / `29`）、更少 Prompt/Total Token（`13,679 / 32,657` vs `14,201 / 36,353` 与 `16,756 / 44,119`）与更低实测结算费用（`0.08 CNY` vs `0.10` / `0.12 CNY`）。该收益来自两部分协同：**4 次原生零预热 VEC 命中跳过未改动模块调用（0 次重试）** + **`BudgetView` 对上游 LLM 回执的 `1024 B` 结构化摘要视图**；对比 `v4.1`（未压缩 `BudgetView` 前 VIEG 曾耗 `32,670` tokens 高于 `LangGraph-hardened`），证明是可复现的架构升级而非刻意削弱基线。

---

## 2. 经典架构机制对照表

客观承认各系统原生强项（例如 **LangGraph 原生支持持久 checkpoint、interrupt/resume 与动态 `Send` 分支**；差异不在“能不能恢复图”，而在于 **VIEG 将节点语义键值与 VEC 增量重校验、紧凑上游 `BudgetView`、`epoch` 门禁、副作用账本、`cgroup`/沙箱隔离与 `joint2` 联合准入内建于 OS 执行时而非应用层拼装**）。

| 机制 / 维度 | `LangGraph-stock` (`langgraph==1.3.3`) | `LangGraph-hardened` (组合基线) | `Temporal / Argo` (定性定位) | `Kubernetes / Ray` (定性定位) | `VIEG` (`v4.2-arch-build`) |
| --- | --- | --- | --- | --- | --- |
| **执行图与动态分支** | 官方 `StateGraph` + `Send` 动态 fan-out（[graph_runner.py](../baselines/langgraph/graph_runner.py)） | 同左（官方图编排） | Workflow / DAG + child workflow | Pod/Task 启动原语，无统一语义 DAG | 运行时 `dynamic_plan` + WAL 状态机，静态与派生节点共享 `self_contained_key` |
| **故障恢复持久化单位** | 图超步 state（`SqliteSaver`；需显式 `durability="sync"` 防 `SIGKILL` 丢步） | 同左 | 确定性事件历史重放（Activity 重试/心跳） | 进程/容器重启策略，无节点输出语义验证 | 节点执行对象（AEO）+ SQLite WAL + 租约状态 |
| **外部副作用去重 (`C2`)** | 无原生账本；外部工具完成但超步未提交前 `SIGKILL` 后**重放重复发布** | 需应用层自建 `AppIdempotencyStore`（[idempotency_store.py](../baselines/langgraph/idempotency_store.py)）包装外部发布 | Activity 心跳 + 应用侧幂等 key（Temporal 不替外部工具去重） | 无应用级副作用账本，仅靠幂等 Job/Controller | 运行时原生 `SideEffectLedger`（`Proceed` / `AlreadyCommitted` / `RequireManual`） |
| **跨崩溃孤儿进程接管 (`C1`)** | 崩溃后重新执行未提交节点（仅恢复图状态，无法接管仍在跑的子进程） | 同左 | 心跳超时后重建/重试 Activity | Pod 重建而非单调用细粒度结果接纳 | 持久化作业走 `AttachRunning` 自治接纳原子 `.result.json`；非持久化不确定态诚实升级 `RequireManual` |
| **跨动态/静态 VEC 复用与 `epoch` 失效 (`C4`)** | 无节点级验证缓存与版本失效拦截 | 需外部自研缓存/失效逻辑 | Replay 依赖代码确定性与 Patching，非验证器重校验 | 镜像/标签版本替换，无节点输出级校验缓存 | 原生持久 `VecStore`：同构 `self_contained_key` 零预热跨阶段命中 + `revoke-epoch` 主动拦截 |
| **上下文预算视图 (`BudgetView`)** | 依赖应用手动裁剪 prompt state | 同左 | Payload 传输限制，无推理回执摘要原语 | 无模型上下文原语 | 运行时 `render_upstream_context` 自动摘要上游 LLM syscall 并硬裁剪 `context_byte_budget` |
| **代码执行 OS 隔离** | 默认无 OS 沙箱（子进程直接继承主机读写与回环网络能力） | 需外部调用 `aios-worker --sandbox-exec` 包装测试/ZIP 子进程 | Worker 容器/Pod 外部隔离 | 强进程/容器与集群资源放置、cgroup 隔离 | 原生绑定 `cgroup` + `namespace` / `seccomp` + `memfd` 租约与 `revoke-lease` 终止绑定 PID |
| **多租户模型预算与调度** | 无内建 LLM 调用配额 / token 预算 / DRF+期限联合调度 | 需外挂网关/限流器（[graph_hardened.py](../baselines/langgraph/graph_hardened.py)） | 队列限速 / Worker slot，非 CPU+内存+API 调用三向量联合调度 | CPU/Mem 资源放置最强，但不感知模型调用预算与 VEC 收益 | 原生 `CPUQuota`/Mem/API calls 联合准入（`joint2` / DRF / EDF / FIFO） |
| **额外应用层胶水代码开销** | 0 行幂等/隔离封装 | `idempotency_store.py` (`66` LOC) + `graph_hardened.py` (`14` LOC)（[code_overhead.json](data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/code_overhead.json)） | 需业务封装心跳、幂等 key 与外部沙箱 | 需业务封装状态恢复、DAG 契约与 LLM 语义缓存 | 0 行自拼幂等/沙箱胶水（均由 `aiosd` 原生提供） |

---

## 3. 实验一：真实 `SIGKILL` 崩溃恢复与重复副作用（`v4.4` NN 3 轮）

在 `order_service` Stage 1 等价语义点注入真实内核 `os.kill(..., SIGKILL)`（与 `aiosd` 跨崩溃恢复，共 `141` 条实测 API 回执，见 [exp1_events.jsonl](data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl) 与 [audit_report_v4_4.json](data/v4_2_arch_comparison/audit_report_v4_4.json)）：
- **`C1` / `C1_attach_running`**：节点执行中（未提交）被杀（VIEG 持久化 `subprocess` 触发 `AttachRunning` 自治接管）。
- **`C1_uncertain`**：VIEG 非持久化不可重放态在不确定窗口被杀（诚实暴露 `RequireManual` 人工升级后解决，不隐瞒能力边界）。
- **`C2`（核心）**：外部 `ExternalPublishSink` 物理写入已发生、工作流提交前被杀（VIEG 由 `aios-lease-worker` 子进程物理追加同一接收器文件后强杀 `aiosd`）。
- **`C3`**：上游 `code_reviewer` 已提交、`release_publisher` 启动前被杀（验证 `SqliteSaver durability="sync"` 与 VIEG 上游节点复用，`llm_reexec_after_resume = 0`）。
- **`C4_epoch`**：`/api/v2/tenants/revoke-epoch` 撤销旧 epoch 后对同输入重跑增量任务；工具显式分离记录**`runtime_recovered`（运行时/缓存机制恢复成功）**与 **`recovered_ok`（含崩前生成代码单测的完整 `zip_retest_passed`）**。

> 如实标注边界：`vieg C2 rep 1` 在注入 `SIGKILL` **之前**因上游 Stage 1 模型单测未全过导致 `zip_retest_passed=false`（故 `recovered_ok = 2/3`），但其 `C2` 运行时恢复本身 **`runtime_recovered = 3/3`**、物理发布严格 **`1, 1, 1` 次**、**`duplicate_publishes = 0`**、`attempts = 1` 且 `autonomous_takeover = true`。

| 系统 | 注入点 | 试验数 | 运行时恢复成功 (`runtime_recovered`) | 端到端完整通过 (`recovered_ok`) | 物理重复发布 (`duplicate_publishes`) | 陈旧命中 (`stale_results`) | 需人工 (`manual_required`) | 恢复 P95 耗时 (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `langgraph_stock` | `C1` | 3 | `3 / 3` | `3 / 3` | `0` | `0` | `0` | `5,954.27` |
| `langgraph_stock` | **`C2`** | 3 | `3 / 3` | `3 / 3` | **`3`**（每次均双写：`2, 2, 2` 次） | `0` | `0` | `3,300.92` |
| `langgraph_stock` | `C3` | 3 | `3 / 3`（`llm_reexec=0`） | `3 / 3` | `0` | `0` | `0` | `3,208.04` |
| `langgraph_stock` | `C4_epoch` | 1 | 不支持 (`0 / 1`) | `0 / 1` | `0` | `0` | `0` | `—` |
| `langgraph_hardened` | `C1` | 3 | `3 / 3` | `3 / 3` | `0` | `0` | `0` | `5,696.28` |
| `langgraph_hardened` | **`C2`** | 3 | `3 / 3`（应用层去重） | `3 / 3` | **`0`**（外部写入 `1, 1, 1` 次） | `0` | `0` | `3,028.49` |
| `langgraph_hardened` | `C3` | 3 | `3 / 3`（`llm_reexec=0`） | `3 / 3` | `0` | `0` | `0` | `3,205.61` |
| `langgraph_hardened` | `C4_epoch` | 1 | 不支持 (`0 / 1`) | `0 / 1` | `0` | `0` | `0` | `—` |
| **`vieg`** | `C1_attach_running` | 3 | **`3 / 3`**（`autonomous_takeover`） | `3 / 3` | `0` | `0` | `0` | **`1,131.79`**（快 **5.0×–5.3×**） |
| **`vieg`** | `C1_uncertain` | 3 | `3 / 3`（经人工裁决解决） | `3 / 3` | `0` | `0` | **`3 / 3`**（诚实升级） | `4.89`（检测延迟） |
| **`vieg`** | **`C2`** | 3 | **`3 / 3`**（`attempts=1`、`autonomous_takeover`） | `2 / 3`（rep 1 崩前单测未过） | **`0`**（物理发布 `1, 1, 1` 次） | `0` | `0` | **`1,283.29`**（快 **2.4×–2.6×**） |
| **`vieg`** | `C3` | 3 | **`3 / 3`**（`upstream_reused`、`llm_reexec=0`） | `3 / 3` | `0` | `0` | `0` | **`1,131.80`**（快 **2.8×**） |
| **`vieg`** | `C4_epoch` | 3 | **`3 / 3`**（`stale_rejections=5/次`） | `3 / 3` | `0` | **`0`** | `0` | `—` |

```mermaid
xychart-beta
    title "Experiment 1 (C2): Physical Duplicate Publishes vs P95 Recovery Latency (ms)"
    x-axis ["LangGraph-stock", "LangGraph-hardened", "VIEG"]
    y-axis "P95 Recovery (ms) / Duplicates x1000" 0 --> 3600
    bar [3300.92, 3028.49, 1283.29]
    bar [3000, 0, 0]
```

> 图注：左柱为 `C2` 恢复 P95 耗时（`3,300.92 ms` vs `3,028.49 ms` vs **`1,283.29 ms`**）；右柱为物理重复发布次数放大 `×1000` 展示（`LangGraph-stock = 3` 次重复、`LangGraph-hardened = 0` 次、`VIEG = 0` 次）。

---

## 4. 实验二：双仓库端到端修复与零预热 VEC 增量复用（NN 实测）

三套系统执行完全一致的 **`order_service` + `inventory_ledger`**（`2` 仓库 × `3` 阶段 = `6` 阶段）修复、ZIP 独立解包复验与默认执行路径 4 项沙箱隔离探针，共 `77` 条实测 API 回执（[exp2_stages.jsonl](data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)、[audit_report_v4_4.json](data/v4_2_arch_comparison/audit_report_v4_4.json)）。`Stage 2` 与 `Stage 3` 均从 `s1.final_files` 直接继承工作区（无隐藏缓存预热）。

### 4.1 全局汇总指标（`2` 仓库 × `3` 阶段 = `6` 阶段）

| 指标 | `LangGraph-stock` | `LangGraph-hardened` (组合基线) | **`VIEG` (`v4.2-arch-build`)** |
| --- | --- | --- | --- |
| 阶段单测通过数 / 独立 ZIP 复验 | `6 / 6`（含 `5` 次重试） | `6 / 6`（含 `4` 次重试） | **`6 / 6`（`0` 次重试！）** |
| LLM 调用数 (`calls`) | `29` | `26` | **`22`**（`−24.1%` vs Stock / `−15.4%` vs Hardened） |
| 总消耗 Token (`prompt / total`) | `16,756 / 44,119` | `14,201 / 36,353` | **`13,679 / 32,657`**（总 Token `−26.0%` vs Stock / `−10.2%` vs Hardened） |
| `/user/balance` 实测结算 (`CNY`) | `0.12` | `0.10` | **`0.08`**（`−33.3%` vs Stock / `−20.0%` vs Hardened） |
| 动态派生节点数 (`dynamic_spawns`) | `10` | `10` | `6`（仅 Stage 1 派生，Stage 2 稳定节点直接 VEC 命中） |
| 零预热增量 VEC 命中 (`vec_hits_total`) | `0` | `0` | **`4`**（`order_service` Stage 2 = `2`、`inventory_ledger` Stage 2 = `2`） |
| 持久 `epoch` 失效拦截 (`stale_rejections`) | `0`（无机制） | `0`（无机制） | **`10`**（两仓库 Stage 3 各精确拦截 `5` 次陈旧缓存） |
| 阶段 `P95` 墙钟耗时 (`ms`) | `56,362.0` | **`15,053.0`** | `15,632.0`（Stage 1 冷启动；Stage 2/3 详见下表） |
| 默认路径沙箱越权违例 (`isolation_violations`) | **`3 / 3` 失守**（越权读写+出网全通） | **`0`**（外部 `aios-worker --sandbox-exec`） | **`0`**（原生 `aios-worker --sandbox-exec`） |
| 额外应用层幂等/隔离胶水行数 | `0`（不具备防重与隔离） | `66`（[idempotency_store.py](../baselines/langgraph/idempotency_store.py)） + `14`（[graph_hardened.py](../baselines/langgraph/graph_hardened.py)） LOC | **`0`** |

```mermaid
xychart-beta
    title "Experiment 2 (6 Stages Across 2 Repos): Total LLM Calls and Total Tokens (k)"
    x-axis ["LangGraph-stock", "LangGraph-hardened", "VIEG"]
    y-axis "LLM Calls / Tokens (k)" 0 --> 48
    bar [29, 26, 22]
    bar [44.119, 36.353, 32.657]
```

> 图注：左柱为 `Exp2` 总模型调用数（`29` vs `26` vs **`22`**）；右柱为总消耗 Token 千数（`44.12k` vs `36.35k` vs **`32.66k`**），同时实测 `/user/balance` 结算费用由 `0.12 CNY`（Stock）/ `0.10 CNY`（Hardened）降至 **`0.08 CNY`（VIEG）**。

### 4.2 逐阶段实测拆解（呈现冷启动与增量阶段真实差异）

| 仓库 | 阶段 | `LangGraph-stock` (`wall_ms / retries`) | `LangGraph-hardened` (`wall_ms / retries`) | **`VIEG` (`wall_ms / retries / vec_hits / stale_rej`)** |
| --- | --- | --- | --- | --- |
| `order_service` | Stage 1（冷启动修复） | `12,001 ms` (`0` retry) | **`13,886 ms`** (`0` retry) | `15,632 ms` (`0` retry) |
| `order_service` | **Stage 2（增修增量）** | `10,885 ms` (`1` retry) | `6,389 ms` (`1` retry) | **`5,010 ms`**（`0` retry、**`vec_hits = 2`**） |
| `order_service` | Stage 3（`revoke-epoch` 全重验） | `15,826 ms` (`1` retry) | **`10,756 ms`** (`1` retry) | `15,431 ms`（`0` retry、**`stale_rej = 5`**） |
| `inventory_ledger` | Stage 1（冷启动修复） | `56,362 ms` (`1` retry) | **`15,053 ms`** (`0` retry) | `15,192 ms` (`0` retry) |
| `inventory_ledger` | **Stage 2（增修增量）** | `27,143 ms` (`1` retry) | `13,206 ms` (`1` retry) | **`7,474 ms`**（`0` retry、**`vec_hits = 2`**） |
| `inventory_ledger` | **Stage 3（`revoke-epoch` 全重验）** | `15,500 ms` (`1` retry) | `13,283 ms` (`1` retry) | **`5,197 ms`**（`0` retry、**`stale_rej = 5`**） |
| **合计（Stage 2 + Stage 3 四阶段）** | 增量与失效后阶段总耗时 | `69,354 ms` | `43,634 ms` | **`33,112 ms`**（快 **`24.1%` vs Hardened / `52.3%` vs Stock**） |

**Exp2 小结**：
1. 诚实指出全阶段 `P95` 与增量阶段的区别：`Stage 1` 冷启动阶段三套系统单步网络延迟接近，因此仅看单一最高阶段 `P95` 时 `VIEG`（`15,632 ms`）与 `LangGraph-hardened`（`15,053 ms`）持平；一旦进入多阶段演化与重新校验（`Stage 2 + Stage 3`），VIEG 依靠原生零预热 `self_contained_key` 命中（`vec_hits = 4`）、持久 `epoch` 拦截（`stale_rejections = 10`）与零重试收敛（`0` vs `4/5`），将 `Stage 2` 单阶段压缩到 **`5.01s` / `7.47s`**，四阶段合计耗时 **`33.11s`**，明显快于 `LangGraph-hardened`（`43.63s`）和 `LangGraph-stock`（`69.35s`）。
2. 在工程复杂度上，即使经过充分人工加固的 `LangGraph-hardened` 在同一测试中仍额外消耗 **`80` 行应用侧胶水代码**、无法阻断陈旧缓存（`0` vs **`10` 次 `stale_rejections`**），且不能自动跨阶段复用未修改模块计算（`0` vs **`4` 次原生 VEC 命中**）。

---

## 5. 独立调度对比：同刻资源竞争实测与负面结果披露

### 5.1 Part 0：`CPUQuota=200% MemoryMax=1G` 同刻竞争批量准入（`v4.4` NN 实时 DeepSeek）

在 `v4.4-arch-prereg` 中，`5` 个实时 DeepSeek 修复作业在 **`arrival_ms = 0`** 同时抵达受限准入控制器（[fixed_batch.json](data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch.json)、[fixed_batch_decisions.jsonl](data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch_decisions.jsonl)）：
- **`joint2`**：先按效用联合调度并发推进 `urgent_3`（`0→1977 ms`）、`urgent_2`（`0→2298 ms`）、`urgent_1`（`1977→4444 ms`），再排入 `heavy`（`4444→10943 ms`），同时依法拒掉超调用配额的 `excess_budget`（`effective_calls 9 > 8`）。结果：**`admitted = 4, on_time = 4, late = 0, failed_count = 0, rejected_deadline = 0, jain = 0.80`**。
- **`fifo`**：受队头阻塞影响率先放行 `batch_01_heavy`（`0→6317 ms`），占满 CPU 配额直至 `6317 ms` 释放时直接错过 `urgent_1`（`deadline = 5200 ms`）与 `urgent_2`（`deadline = 6000 ms`）的最迟可行期限导致二者被 `rejected_deadline`，仅剩 `heavy` 与 `urgent_3` 按时完成。结果：**`admitted = 2, on_time = 2, late = 0, failed_count = 0, rejected_deadline = 2, jain = 0.40`**。
- 两套策略的 **`failed_count` 均为 `0`**，说明 `v4-arch-build` 中修复的 `failed_count` 分离与 `{policy}_{tenant}` 隔离生效后，真实调度差异干净反映**`joint2` 消除队头阻塞将按时完成率从 `2/4` 翻倍至 `4/4`、Jain 公平性从 `0.40` 翻倍至 `0.80`**。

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

> **负面结果诚实总结**：在 `calls` 资源成为唯一紧瓶颈的场景下，纯短作业贪心策略 **`fewest` 在按时完成总量上超过了 `joint2`（`62` vs `60`）**；`joint2` 的优势不在于所有单资源维度都拿吞吐单项第一，而在于综合多维瓶颈与长短包饥饿约束时将全局 `zero_long_batches` 保持为 `0`（对比 `fewest` 出现 `6` 个长包零完成批次）并将多档总量维持在 `220/576` 第 1。
