# Agent Runtime 技术报告

[运行与赛题映射](../README.md) · [运行时架构](NN_ARCHITECTURE.md) · [实验结果](IMPACT.md) · [N0–N7 验收](N3_SHARDED.md)

## 从失败断言到可复验的交付物

订单服务出现计价错误时，多个智能体需要共享诊断结果、修改代码、验证修复并交付同一份工程。`aiosd` 用任务依赖决定执行顺序，用独立进程检验产物，用持久化记录处理发布中断。

1. **定位错误。** [工程工作流](../rust/crates/aios-web/src/bin/aiosd/native_engineering.rs)先运行原工程的测试。诊断节点读取失败断言，核查节点并行记录测试文件摘要。
2. **修复并复验。** [离线演示](native-engineering-demo.md)用固定补丁修复价格、退款和运费。评审节点检查改动范围、测试文件摘要和公开、隐藏用例的结果。独立进程解包 ZIP 后再跑测试。
3. **发布和恢复。** 服务先记下发布意图，写出 ZIP 后回读核对摘要。[恢复测试](../tools/validate_native_engineering.py)在发布后中断进程，再用原任务 ID 恢复。核验器检查文件摘要、修改时间和发布次数，确认已有产物得到复用。

## 一批任务怎样分配资源

CPU 和内存在进程退出后可以再分配，模型调用一旦消耗便占用本期额度。默认每个新智能体有 100 次调用。固定一个身份，准备消耗 1 次，每单消耗 1 次，剩余额度最多支持 **99 单**。测量 120 单的执行容量时，实验将身份上限设为 121 次。

[Joint 2.0](JOINT2.md)把需要一起交付的订单组成工作包。每次有新包到达或执行结束，调度器预测不同启动顺序下的资源释放时间，优先选择预计按时交付包数最多的方案。服务只启动当前能运行的部分，下一轮用执行回执修正估计。

[八策略实验](IMPACT.md)中，Joint 2.0 在 CPU 和内存受限时交付最多，调用受限时最少调用优先交付最多。[真实模型实验](../tools/live/README.md)改用发布审核工单，初版 Joint 在相同调用上限下交付最多。两项实验分别衡量工程执行能力和模型参与下的交付表现。

## 共享信息的两种成本

| 成本 | 做法 | 衡量方式 |
| --- | --- | --- |
| 模型读取无关记录 | [工单驱动](../tools/live/release_workload.py)按服务名查找构建，再取各版本引用的规则 | 在产物一致的配对工单中比较 token 用量与时延 |
| 多进程持有同一份数据 | [上下文存储](../rust/crates/aios-storage/src/context_store.rs)校验读者权限，传递只读共享映射。专用进程进一步精简读写路径 | 在全部读者校验完成、释放前统计整棵进程树的 PSS，另计 IPC 字节 |

## 下一轮验证

- **调度。** 给初版 Joint、最少调用优先与 Joint 2.0 相同的耗时估计和完成反馈，比较按时数、每百次调用交付量和长包完成率。
- **持续负载。** 固定预算周期，分别测试默认和 121 次配置。按时间窗记录排队、拒绝、迟到、交付、CPU 和 PSS。真实模型改用新工单，随机分配缺失引用的位置。
- **故障恢复。** 对同名租户检查预算隔离。在模型请求、外部写入和发布确认时分别中断服务，按请求记录核对恢复后的重复执行与重复发布。

## V2 正式预注册双轮反序实验与跨主机复现（`v2.3-prereg`）

在先于实验冻结打标的 **`v2.3-prereg`**（`da5fe238`，[preregistration_v2.json](data/v2_formal/preregistration_v2.json)）下，于 NN（`openEuler 24.03 LTS`）完成 `repeat1`（`baseline_first`）与 `repeat2`（`vieg_first`）双轮运行，并于第二台 Linux 主机（`Ubuntu 7.0.0-48-generic`）完成全部非 Step 套件 **`host2_repro`** 复现，所有核心套件均在 `CPUQuota=200% MemoryMax=1G` cgroup 包络内实测并通过 [`tools/verify_v2_evidence.py`](../tools/verify_v2_evidence.py) 原始 `.jsonl` 流水重算检验：
- **Suite 1A（Tier 1 真实 `step-5` × 128 任务 × 3 阶段 × 嵌入式 IPC）**：真实分臂独立结算 **`23.34 → 3.48 CNY`（`−85.11%`，`0.1489×`）/ `22.95 → 3.33 CNY`（`−85.47%`，`0.1453×`）**；调用 **`−53.72% / −53.49%`**；总 Token **`−86.97% / −87.04%`**；单次执行调用净压缩 Prompt Token **`−72.41% / −72.68%`**、字节 **`−73.39% / −73.52%`**；准确率 `1.0 → 1.0` / `0.9896 → 1.0`、`P95` 比 `0.7507× / 0.7234×`、`stale/duplicate = 0`；IPC `1,537/1,537`（`P95 2.948 / 3.286 ms`，断连恢复 100%）。（`repeat2` 因 `vieg_first` 中场重启重置了内存中的 `vec_revalidations_passed`，只计及重启后 `1,172` 次、`failed = 0`，已在 [audit_report_v2.json](data/v2_formal/audit_report_v2.json) 原样保留。）
- **Suite 1B（Tier 1 第二类真实工作负载：32 多模块 Python 修复 + 隔离单测子进程 + `epoch` 失效）**：调用 **`−27.78% / −27.93%`**、Token **`−72.56% / −72.54%`**、真实分臂结算 **`0.3507× / 0.3705×`**、准确率 **`1.0 vs 1.0`**、`8/8` epoch 缓存失效拦截验证。
- **Suite 2 / 3A / 3B（Tier 1 跨主机 + 真实 `step-5` 崩溃恢复）**：32 读者 `sealed` 相对原生 Rust 拷贝在 NN 降 **`87.70% / 87.71%`**（`52.68 / 52.64 vs 428.48 / 428.44 MiB`），在 `host2_repro` 降 **`86.64%`**（`57.97 vs 433.86 MiB`）；`1,087` 次真实 `aiosd` 故障恢复 **100%**（OS CPU 在 NN `−41.31% / −39.05%`，在 `host2_repro` `−48.78%`）；Suite 3B `24` 组真实 `step-5` `SIGKILL` 后调用 **`−75.00% / −73.96%`**、Token **`−87.36% / −87.71%`**、恢复 `100%`、`0` 重复副作用。
- **Suite 4（Tier 2 冻结真实轨迹回放 + Tier 3 合成模型 + 自测与模糊探针）**：回放冻结 Suite 1A `trace.json` 的 `live_admission` 系统消融实现按时 **`+85.71% / +87.36%`**（`host2_repro` **`+85.16%`**）、成本 **`−74.58% / −74.70%`**（`host2_repro` **`−74.51%`**）；同信息 8 策略 `joint2` 按时 `220/576`（#1，Jain `0.9352`）；`200` 结构化 + `100` 随机模糊安全探针 = **`300/300` 拒绝**（`0` 逃逸/跨租户泄漏）；沙箱开销在 NN 为 `−0.28% / +0.24%`（CI 跨零），在 Ubuntu `host2_repro` 为 **`+6.65%`**。

## V3 运行时完整架构与 NN 实时 DeepSeek 端到端验证（`v3.0-prereg` → `v3.7-prereg`）

围绕多项系统与架构能力，在 [`vieg_api.rs`](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs)、[`vec_store.rs`](../rust/crates/aios-storage/src/vec_store.rs)、[`engine.rs`](../rust/crates/aios-workflow/src/engine.rs)、[`reconciler.rs`](../rust/crates/aios-workflow/src/reconciler.rs)、[`dag.rs`](../rust/crates/aios-workflow/src/dag.rs)、[`executor.rs`](../rust/crates/aios-worker/src/executor.rs)、[`aios-worker.rs`](../rust/crates/aios-worker/src/bin/aios-worker.rs) 与 [`aios/apps/`](../aios/apps/repo_repair_app.py) 完成全量实现与多平台验证（Ubuntu 本地 + NN openEuler + 跨主机验证，详见 [REPORT.md](../REPORT.md)、[CLASSIC_ARCH_COMPARISON.md](CLASSIC_ARCH_COMPARISON.md)、[NN_ARCHITECTURE.md](NN_ARCHITECTURE.md) 与 [IMPACT.md](IMPACT.md)）：

1. **端到端多文件多 Agent 软件工程应用与用户入口**：[`repo_fixtures.py`](../aios/apps/repo_fixtures.py)、[`repo_repair_app.py`](../aios/apps/repo_repair_app.py) 与 [`run_repo_repair_app.py`](../tools/live/run_repo_repair_app.py) 提供可运行的 CLI 与 `aiosd` 工作流编排，覆盖 4 个真实多文件仓库（`order_service`、`inventory_ledger`、`rate_gateway`、`invoice_engine`）、5 类协同角色（`repo_inspector` → `dynamic_planner` → 动态 `file_patcher_*` + 失败回溯重试 → `code_reviewer` → `release_publisher` SHA-256 ZIP 独立解包复验）。
2. **动态规划与在线受限调度**：`ViegTaskExecutor` 对 `dynamic_plan: true` 的模型 JSON 输出执行安全白名单校验并由 `engine.rs` 实时展开 DAG 并重连 Join 边；`/api/v2/workflows/admit-batch` 直接驱动 `aios-scheduler`（`joint2` / `drf` / `edf` / `fifo`）在受限 CPU/内存/调用预算下并发调度真实工作流并输出逐单准入决策日志。
3. **自治恢复、默认沙箱与共享句柄闭环**：`AttachRunning` 通过原子 `.result.json` 回执与 `process_group://` cmdline 身份核验在 `aiosd` 重启后自治提交存活孤儿产物；`aios-worker --sandbox-exec` 与默认 `sandbox_for` 对通用代码执行与多文件单测启用 Landlock / openEuler namespace+seccomp 隔离；主应用流经 `aios-ipc` `refs` 传递密封 `memfd` 句柄并在 `/api/v2/context/revoke-lease` 中立即回收 ACL 且终止绑定读者进程；明确文档化“受管外部副作用至多一次（Managed At-Most-Once）”。
4. **持久 VEC 审计与真实 Epoch 拒绝**：`VecStore` 所有计数器（`vec_meta`）、事件审计流（`vec_audit_log` / `/api/v2/vec/audit-log`）与租户预算（`tenant_budgets.sqlite3`）跨 `SIGKILL` 持久化；`invalidate_tenant_epoch` 采用软撤权（`revoked = 1`），`lookup_verified` 在真实失效命中时递增 `stale_rejections` 并强制干净重算。
5. **NN 实时 DeepSeek 全量与 LangGraph 对比双套全绿验收（`v3.7-prereg` + `v4.4-arch-prereg`）**：针对 Step API Key 禁用阻塞，统一采用 **DeepSeek 官方 API（`api.deepseek.com` / `deepseek-flash`，`/user/balance` CNY 结算）** 在 NN openEuler（`CPUQuota=200% MemoryMax=1G`）完成全量端到端实测：`v3.7-prereg` 下 `repo_repair_app` 4 仓库 × 3 阶段 `12/12` 通过、`Suite 1B` 扣费 `0.11 vs 0.25 CNY`（`0.44×`）、`Suite 1A` 扣费 `0.95 vs 3.63 CNY`（`0.2617×`、`−73.83%`）且跨中场重启持久 VEC 校验 **`2,351 / 2,351`**（`failed = 0`），经本地与 NN 全二进制校验全部通过（[audit_report_v3.json](data/v3_formal/audit_report_v3.json)，`"passed": true`）。在 **`v4.4-arch-prereg`（`v4.2-arch-build`）** 中新增 `DagNodeSpec.self_contained_key` 与 `BudgetView` 摘要后，与持久化 `LangGraph-stock` / `LangGraph-hardened` 同条件对比双仓库 6 阶段 E2E、`C1–C4` `SIGKILL` 崩溃恢复与同刻并发批量准入：VIEG 实现 `6/6`（`0` 重试）、调用 `22` vs `26/29`、Token `32,657` vs `36,353/44,119`、扣费 `0.08` vs `0.10/0.12 CNY`、原生零预热 VEC 命中 `4` 次、`stale_rejections=10`、`C2` 零重复发布且恢复 P95 `1,283.29 ms`（快 `2.4×–2.6×`），并通过未修改冻结审计器 [verify_v4_2_arch.py](../tools/verify_v4_2_arch.py) 零勘误检验（[audit_report_v4_4.json](data/v4_2_arch_comparison/audit_report_v4_4.json)，`"passed": true, "failures": []`）。

## 提交材料

[项目许可](../LICENSE) · [第三方来源](../THIRD_PARTY_NOTICES.md) · [工程演示步骤](native-engineering-demo.md)

开发中使用 OpenAI Codex 审阅代码、编写实验脚本、复算数据和交叉检查文档。本地 Linux 工作站发起 `step-5` API 请求，Step 服务端执行推理。提交前需核对成员贡献、引用授权和开发工具版本，补充同版演示视频链接。

本轮任务指令节选

> 围绕 CPU、内存、模型调用预算和截止时间的共同约束，探索并实现一套最大化按时有效完成量的调度算法
