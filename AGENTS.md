# Agent Runtime 开发规则

目标是让多个智能体在资源与模型预算受限时可靠交付：把 Agent 执行做成可验证、可撤销、可恢复、可复用的执行对象；故障后不重复工作、不重复副作用。优先消除重复启动、复制和持久化，缩短关键路径上的排队时间。主路径是 Rust `aiosd`、一次性隔离 worker 和薄 Python SDK `_aios_native`。保留 Python 兼容路径和真实判题能力。

## 实现目标

**定性**：面向多智能体的操作系统级执行时，以“可验证增量执行图”统一动态任务、资源/模型预算、上下文、通信和恢复。Agent 执行是可验证、可撤销、可恢复、可复用的对象；已验证提交节点不可变，需求变更只重算受影响节点。三条不变量：复用与当前 epoch 重算等价；外部副作用至多一次；崩溃后只复用已提交节点。真实外部大模型 API 作为唯一模型来源（v1/v2 使用 Step `step-5`，v3.1 起因 Step Key 服务端 `HTTP 403` 禁用且按用户指示切换为 DeepSeek 官方 API `deepseek-flash`），不要求本地模型/GPU；不追 GPU/KV、eBPF/KVM/Firecracker。

**架构落点**：节点绑定 tenant、generation、任务契约、上下文根、模型/工具/验证器版本、能力句柄和副作用账本；OS 能力由 cgroup/pidfd/memfd/namespace/seccomp 承载；动态 DAG、通信、调度、VEC、恢复共用同一执行对象。

### 量化目标

| 维度 | 目标线 | 对照/样本 |
| --- | --- | --- |
| 增量成本 | 可变单位成本 0.45–0.55× 全量重算；Step 调用 −50%～−65%、Token −60%～−75%、费用 −45%～−60% | 120+ 唯一任务、3 阶段、30%–50% 修订、2 seeds×2 批次、真实 Step 30–60 分钟；准确率不降、`stale/duplicate=0`、P95≤1.05×、独立验证不跳过 |
| 故障恢复 | 事件 ≥1,000；恢复 100%；重复副作用/发布/旧结果/越权=0；已提交节点复用 100%；崩溃后调用/Token −60%～−75%、CPU −25%～−35%；恢复 P95≤2s | 6 崩溃边界、F1–F5、需求变更、撤权、外部副作用、ACL；真实 aiosd；`AttachRunning`/`RequireManual` 实际发生 |
| 多 Agent / 动态 / 通信 / 上下文 | 5–6+ Agent、3+ 分支、≥100 动态节点、≥1,000 消息/交接；投递 100%、P95 50–100ms；上下文 Token −60%～−75%、字节 −50%～−70%；32 读者×8 MiB PSS ≤80–100 MiB（基线≥500） | 120+ 任务、3 阶段、真实 Step；10 ABBA 块；ACL/完整性 100%；断连恢复 100% |
| 调度 / 隔离 | 同信息调度 +5%～10%、迟到 −30%～−50%、Jain 0.90–0.93、长包无饥饿；完整系统 vs 无缓存 +15%～20%、成本 −30%～−40%；200 个负向探针 100% 拒绝、0 逃逸/跨租户、开销≤5%～10% | 3 资源档×8 seeds×24 包；所有策略同信息；默认路径 vs 关闭沙箱/隔离；真实 NN |
| 证据 | 500+ 测试、0 告警、2 次独立复跑；同一最终构建；预注册、95% CI、全失败进分母、Step 回执、Step 只用 NN 授权进程 | 原始证据、缓存命中重校验、节省来源分解、关键消融 |

**口径**：取消 NN 离线回环/80ms 赛道；只跑真实 `step-5`（温度 0、低推理、输出≤768），只能在 NN 上由授权进程发起，本地工作站/其他主机不调用。NN 主机 8 vCPU/7.5 GiB/无 swap；实验臂 2 vCPU/1 GiB；长稳为真实 Step 连续 30–60 分钟。

**NN v1 回顾基线与口径更正（`ff9d4835`）**：针对 v1 证据链的自查与纠正见 [V1_CORRECTION_AND_LINEAGE.md](docs/V1_CORRECTION_AND_LINEAGE.md)（v1 仅作为同机回顾原型基线保留，不主张“预注册全部通过 / 独立复跑 / 独立审计”）。

**V2 正式预注册双轮实验与跨主机复现（`v2.3-prereg` `da5fe238`，2026-12-15）**：预注册清单 [preregistration_v2.json](docs/data/v2_formal/preregistration_v2.json) 严格先于实验冻结提交并打 `v2.3-prereg` Tag（全部核心实验运行于 `CPUQuota=200% MemoryMax=1G` cgroup 包络内），由 [`tools/verify_v2_evidence.py`](tools/verify_v2_evidence.py) 直接从原始 `.jsonl` 流水重算指标并核验 `RAW_SHA256SUMS`。结果按 `repeat1`（`baseline_first`）/ `repeat2`（`vieg_first`）及第二台 Linux 主机 `host2_repro`：
- **Tier 1（真实 `step-5` 与 OS 实测）**：
  - **Suite 1A**（128 规则任务 × 3 阶段 × `52m / 54m`）：真实分臂独立结算 **`23.34 → 3.48 CNY`（`−85.11%`，`0.1489×`）/ `22.95 → 3.33 CNY`（`−85.47%`，`0.1453×`）**；调用 **`−53.72% / −53.49%`**；总 Token **`−86.97% / −87.04%`**；单次执行调用净压缩 Prompt Token **`−72.41% / −72.68%`**、字节 **`−73.39% / −73.52%`**；阶段 `P95` **`0.7507× / 0.7234×`**；准确率 **`1.0 vs 1.0`** / **`0.9896 → 1.0`**；`stale/duplicate = 0`；嵌入式 IPC `1,537/1,537`（`100%`，`P95 2.95 / 3.29 ms`，断连恢复 `100%`）。注：`repeat1` VEC 重校验 `2,351/2,351` 全通过；`repeat2`（`vieg_first`）因中场 IPC WAL 重启重置了内存重校验计数，仅计及重启后下半程 `1,172/1,172`（`failed = 0`、`stale = 0`），已在 [audit_report_v2.json](docs/data/v2_formal/audit_report_v2.json) 原样保留。
  - **Suite 1B**（32 组真实多模块 Python 代码修复 + 隔离单元测试子进程 + `epoch` 显式失效）：调用 **`−27.78% / −27.93%`**、Token **`−72.56% / −72.54%`**、真实分臂结算 **`0.3507× / 0.3705×`**、准确率 **`1.0 vs 1.0`**、`8/8` epoch 失效拦截验证、`stale/duplicate = 0`。
  - **Suite 2**（32 读者 × 8 MiB × 10 ABBA 块，原生 Rust 主基线）：NN 为 `52.68 / 52.64 MiB` vs 原生 Rust **`428.48 / 428.44 MiB`（`−87.70% / −87.71%`，`8.13× / 8.14×`）**；`host2_repro` 为 **`57.97 MiB` vs `433.86 MiB`（`−86.64%`，`7.49×`）**，ACL/SHA-256 100%。
  - **Suite 3A & 3B**：Suite 3A `1,087` 次真实 `aiosd` 故障恢复 **100%**（`480/480` 复用、`AttachRunning=20`、`RequireManual=27`、`P95 725.6 ms`、OS CPU **`−41.31% / −39.05%`**；`host2_repro` 100% 恢复、CPU **`−48.78%`**）；Suite 3B `24` 组真实 `step-5` 崩溃恢复：崩溃后调用 **`−75.00% / −73.96%`**、Token **`−87.36% / −87.71%`**、恢复 100%、`0` 重复副作用。
  - **Suite 4C / 4D**：`200` 结构化 + `100` 模糊自测安全探针 = **`300/300` 拒绝**（`0` 逃逸/泄漏）；NN 沙箱未测得明显额外开销（`−0.28% / +0.24%`，95% CI 均跨零），Ubuntu `host2_repro` 为 **`+6.65%`**（`≤10%`）。
- **Tier 2（冻结真实 `step-5` 轨迹回放模型） & Tier 3（合成到达模型）**：Suite 4B 回放冻结 Suite 1A 轨迹 `full_vieg` 相比 `no_cache` 按时 **`+85.71% / +87.36%`**（`host2_repro` `+85.16%`）、成本 **`−74.58% / −74.70%`**（`host2_repro` `−74.51%`）；Suite 4A 同信息 8 策略 `joint2` 按时 `220/576`（#1，vs FIFO `+20.88%`，vs EDF `+10.00%`，迟到 `−75.0%`，Jain `0.9352`，长包无饥饿）。跨主机 `host2_repro` 审计完全通过（[audit_report_host2.json](docs/data/v2_formal/audit_report_host2.json)，`"passed": true`）。

**V3.0 控制环境整体验证（`v3.0-prereg` `952194a0`，2026-12-15）与 V3.7 实时 DeepSeek 全量验证（`v3.5-prereg` → `v3.7-prereg`，2026-12-15）**：补齐端到端多文件多 Agent 仓库修复应用（`aios/apps/repo_fixtures.py` + `aios/apps/repo_repair_app.py` + `tools/live/run_repo_repair_app.py`，含 `order_service`、`inventory_ledger`、`rate_gateway`、`invoice_engine`）、LLM 输出驱动运行时 `dynamic_plan` 动态 DAG 生成、在线受限批量准入 `/api/v2/workflows/admit-batch`（`joint2`/DRF/EDF/FIFO）、`AttachRunning` 存活孤儿进程原子回执自治接管、`aios-worker --sandbox-exec` 默认代码执行沙箱、`memfd` 动态租约撤权终止绑定读者进程、`aios-ipc` `refs` 主流程句柄传递、SQLite 持久 `VecStore` 计数/审计日志/租户预算及真实 `stale_rejections > 0`。
- **Tier 2 控制后端实测（NN `nn_v3_controlled`）**：确定性本地模拟模型完成 NN `CPUQuota=200% MemoryMax=1G` 全路径验证，审计报告 [audit_report_v3_controlled.json](docs/data/v3_formal/audit_report_v3_controlled.json) `"passed": true`。
- **Tier 1 实时 DeepSeek（`api.deepseek.com` / `deepseek-flash`，`/user/balance` CNY 实测扣费）NN 全量验证（`nn_v3`，[preregistration_v3_7.json](docs/data/v3_formal/preregistration_v3_7.json)）**：冻结 `v3-final-build` 二进制与阈值零改动下在 NN（`openEuler 24.03 LTS`，`CPUQuota=200% MemoryMax=1G`）一次全绿通过：
  - **`repo_repair_app`**（`v3.5-prereg`，`79/79` `HTTP 200`、`119,552` tokens）：`4` 仓库 × `3` 阶段（`12/12`）公开+隐藏 `unittest`（`aios-worker --sandbox-exec`）与 ZIP 独立复测全部通过，`dynamic_spawn = 12`，Stage 2 复用命中 `12/12`（`revalidation_passed = 12`、`retries = 0`），Stage 3 真实持久 `stale_rejected = 20`（`4` 次 `epoch_invalidated`），受限批量 `joint2` `4/4` 按时（Jain `0.8`）vs `fifo`（`v3.5` 错将跨策略/执行失败计为 `3` 个迟到；经 [CLASSIC_ARCH_COMPARISON.md](docs/CLASSIC_ARCH_COMPARISON.md) 修复 `failed_count` 分离与租户隔离，并在 `v4.4-arch-prereg` 同刻 `arrival_ms=0` 竞争复测确认 `joint2 = 4/4`（Jain `0.80`）vs `fifo = 2/4`（`2 rejected_deadline`、Jain `0.40`），两者 `failed_count = 0`），`AttachRunning` 存活孤儿自治接管（`pid=3772316`）、`--sandbox-exec` 越权/出网阻断、`revoke-lease` 立即终止读者 PID 全通过。
  - **经典架构定位对比（`v4.4-arch-prereg`，`v4.2-arch-build`）**：NN `CPUQuota=200% MemoryMax=1G` 下与 `LangGraph-stock` / `LangGraph-hardened`（`langgraph==1.3.3` + `SqliteSaver durability="sync"`）的 `SIGKILL` 崩溃重复副作用（`C1–C4`，`C2` P95 `1,283.29 ms` vs `3,300.92 / 3,028.49 ms`、`0` 重复发布）、双仓库（`order_service` + `inventory_ledger`）零预热 E2E（VIEG `6/6`、`0` 重试、`calls 22 vs 26/29`、Token `32,657 vs 36,353/44,119`、扣费 `0.08 vs 0.10/0.12 CNY`、`vec_hits=4`、`stale_rejections=10`）及独立调度对照见 [CLASSIC_ARCH_COMPARISON.md](docs/CLASSIC_ARCH_COMPARISON.md)（冻结审计 [audit_report_v4_4.json](docs/data/v4_2_arch_comparison/audit_report_v4_4.json) **`"passed": true, "failures": []`**）。
  - **`Suite 1B`**（`v3.5-prereg`，32 任务，`180s` 结算轮询）：扣费 `0.11 vs 0.25 CNY`（**`0.44×`**）、调用 **`−27.78%`**、Token **`−70.37%`**、准确率 `1.0 vs 1.0`、真实持久 **`vec_stale_rejections = 32`**、`stale_or_duplicate = 0`。
  - **`Suite 1A`**（`v3.7-prereg`，128 任务 × 3 阶段 × 中场 WAL 重启）：耗时 `1,622.46s`（`200.63s vs 368.72s`），扣费 `0.95 vs 3.63 CNY`（**`0.2617×` / `−73.83%`**）、调用 **`−53.69%`**、Token **`−85.29%`**、单次 Prompt Token **`−71.96%`** / 字节 **`−73.29%`**、`P95` **`0.8645×`**、准确率 `1.0 vs 1.0`、`stale_or_duplicate = 0`、**跨重启持久 `VecStore` 校验 `2,351 / 2,351`（`failed = 0`）**、IPC `1,537 / 1,537`（`P95 = 3.056 ms`、断连恢复 `100%`）。
  - **全量审计**：[audit_report_v3.json](docs/data/v3_formal/audit_report_v3.json) **`"passed": true`, `"failures": []`**，并在 NN 以 `--skip-binary-files=false` 校验 `v3-final-build` 冻结二进制 SHA-256 全通过（能力边界同 [IMPACT.md](docs/IMPACT.md)）。
## 赛题对照（A 级：面向多智能体的操作系统级执行时）

| 条款 | 赛题要求 | 当前对应 |
| --- | --- | --- |
| 4.1 | 基于 openEuler、openKylin、OpenHarmony 等至少一种国内主流开源 OS | NN：openEuler 24.03 LTS；Landlock ENOSYS 走 namespace/seccomp |
| 4.2 | 多 Agent 任务依赖、动态生成、资源感知调度 | 动态 DAG + AEO/epoch；资源/模型预算租约与 VDS |
| 4.3 | 统一 Agent 执行抽象：生命周期、状态转换、与 OS 资源关系 | AEO 生命周期 + cgroup/pidfd/memfd 能力句柄 |
| 4.4 | 隔离单体 Agent 故障，避免级联，执行容错 | ≥1,000 事件；重复/旧结果/越权=0；已提交节点复用 |
| 4.5 | 上下文复用、压缩、隔离 | VEC/增量复用；Token/上下文字节下降；ACL 与 PSS |
| 4.6 | 复杂多 Agent 应用，验证可用性与稳定性 | 5–6+ Agent、3+ 分支、120+ 任务、30–60 分钟真实 Step |
| 4.7 | Agent 间高效通信 | ≥1,000 消息/交接；句柄传递；P95 50–100ms |

评分权重：系统设计与机制创新 30%、功能完整性与实现深度 25%、性能优化效果 20%、工程实现质量 15%、实验与分析质量 10%。赛题未要求本地模型/GPU；真实 Step API 符合要求。
