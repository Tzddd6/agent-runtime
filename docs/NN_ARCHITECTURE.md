# NN 运行时架构

[aiosd](../rust/crates/aios-web/src/bin/aiosd.rs) 管理请求、预算和工作流，Linux 管理进程和资源。在线工程模式需设置 `AIOS_ENGINEERING_ONLINE=1`，用 `AIOS_ENGINEERING_PYTHON` 和 `AIOS_ENGINEERING_ROOT` 指定解释器与工程根目录，用 `--cgroup-root` 指定已委派的 cgroup v2 子树。

## 一笔订单怎样交付

1. **入队**　`queue=true` 时，[工程队列](../rust/crates/aios-web/src/bin/aiosd/native_engineering.rs)按租户和请求 ID 去重。写入时占位，持久化后派发。全局最多排队 32 单，每租户 8 单，队满返回 HTTP 429。
2. **派发**　队列先将剩余时间不超过 20 ms 的订单标为过期。默认优先换租户，再选截止最早的可启动订单。执行槽默认最多 4 个，受 CPU 配额约束。订单内按 DAG 依赖调度节点。通用请求另走 FIFO 或轮转队列。
3. **复验与发布**　判题器分进程运行公开和隐藏用例。[独立 worker](../rust/crates/aios-worker/src/project_zip.rs)对暂存 ZIP 解包测试。通过并回收 worker 后，服务记录发布意图，发布时禁止覆盖已有文件，再回读核对 SHA-256。
4. **下载与复判**　[订单基准](../benchmarks_v2/nn/order_ab.py)从计划到达时刻计时。按时交付要求 4 秒内下载完 ZIP，且通过独立复判的 3 个公开和 2 个隐藏用例。严格口径还要求 4 秒内完成复判。服务端 `deadline_met` 只计到发布。

## 租户与预算

[主导资源公平调度器（DRF）](../rust/crates/aios-scheduler/src/drf.rs)按 `agent_name` 建立进程内智能体控制块（ACB），记录并发、CPU、内存、进程数和模型预算。工程 DAG 和 [SDK 模型调用](../rust/crates/aios-web/src/bin/aiosd/sdk.rs)各用一个控制器。

[cgroup v2](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs) 按传入名称的哈希建组，每次执行另建子组。工程判题名称含槽号，实际路径未写回 ACB 的 `cgroup_slices`。租户标签不提供身份认证。ACB 和 cgroup 的键均缺少租户 ID，跨租户同名智能体可能共用账本或资源组。

SDK 在调用前预扣次数和 token，收到有效用量后只校正 token。账本随进程重建。分别统计队满返回的 429 和受理后因预算不足而失败的订单。

- **默认配置**　每智能体 100 次、200,000 token。订单基准固定用 `order_service_patcher_agent`，准备单用 1 次，按每单调用 1 次计算，最多再处理 99 单。
- **[单租户容量实验](../rust/crates/aios-web/src/bin/aiosd/order_budget.rs)**　`AIOS_NN_ORDER_MAX_CALLS=121` 将该身份的调用上限改为 121 次，仅限 `default` 租户。准备后剩 120 次，token 上限不变。

[工作包准入和实验性订单排序](JOINT2.md)默认关闭。包级预约与 SDK 的实际调用授权分别记账。

## 执行边界

| 路径 | 生效条件与限制 |
| --- | --- |
| 通用原生 worker | 默认策略启用 `no_new_privs` 和 rlimit，关闭 Landlock 和命名空间。 |
| Python 补丁判题 | 启动器尝试限制 CPU、文件大小和文件描述符数。分进程运行仍可能访问同一文件系统和网络。 |
| ZIP 复验 | 委派模式默认要求[严格 Landlock](../rust/crates/aios-cgroup/src/linux/sandbox.rs)。仅当 `AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1` 且 ABI 查询返回 `ENOSYS` 时，改用命名空间、只读根和 seccomp。 |
| 可信模板 | 默认冷启动。委派模式下，`AIOS_NN_LIBPYTHON` 指定共享库绝对路径，`AIOS_NN_ONESHOT` 可选 `judge`、`zip` 或 `both`。模板只预载可信代码，每次派生新进程。放行前启动失败须确认执行组已空，才可回退冷启动。 |

## 重启与恢复

- **工程服务**　启动时先检查委派根，发现未知组就停止清理。对识别出的遗留组执行 `cgroup.kill`，等组空后删除。队列从持久化记录重建。显式恢复按工程阶段对账，已发起但结果未知的在线补丁调用禁止自动重放。
- **工作流**　引擎将租约写入预写日志（WAL）。当前 `worker_pid` 和 `cgroup_path` 均为空，[对账器](../rust/crates/aios-workflow/src/reconciler.rs)据此判定上次执行已退出。租约标记幂等且恢复时仍允许重放才重试，否则记失败。发现存活进程时，`AttachRunning` 阻止恢复，尚未实现接管。

[F5](../benchmarks_v2/fault_matrix.py) 在首个节点追加文件并提交结果后终止 Python 工作流协调进程，核对 8 个可重放摘要分支和文件写入次数。[守护进程探针](../benchmarks_v2/verify_daemon_recovery.py)在第二次回环调用期间终止 `aiosd`，记录重启后的恢复响应。两项测试均未验证跨重启预算或任意外部操作去重。

## 资源压力与共享上下文

**压力反馈**　获得委派后，服务尝试监听 Linux 资源压力（PSI）事件。`AIOS_PSI_TRIGGER=0` 可禁用监听。冻结控制器只短时冻结后台权重组，等待内核确认，超时撤销。触发、确认和恢复分别计数。B2 使用独立进程池与控制器。两核在 200 ms 内最多提供 400 CPU·ms，同批 16 件平均每件 25 CPU·ms。

**共享上下文**　[上下文存储](../rust/crates/aios-storage/src/context_store.rs)每次共享前检查读者 ACL。Linux 通过 `SCM_RIGHTS` 传递密封 memfd。接收端校验密封位、长度和摘要后读取只读映射。撤权后已发出的描述符仍有效。

Python 发布端默认先复制到堆。Linux 上设置 `AIOS_NN_SHARED_PUT=1`，缓存有空间时可把至少 128 KiB 的原生 `bytes` 直接写入 memfd 后密封。精简 SDK 和专用读者需另行启用。[专项实验](IMPACT.md)分别报告整树 PSS、IPC 字节和模型 token。

## VIEG / AEO 统一执行图与租户隔离演进

在单一 `aiosd` 主路径与 [`vieg_api.rs`](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs) 下，工作流引擎、调度预算、上下文存储、安全沙箱与持久 IPC 已统一为以 `tenant_id` 与 `ExecutionKey` 强绑定的 AEO/VIEG 运行时：
- **租户作用域与预算继承**：`drf.rs` 通过 `scoped_agent_key`、`set_tenant_budget`（`/api/v2/tenants/budget`）严格隔离租户配额，且 `ViegTaskExecutor` 显式透传工作流 `tenant_id` 并对 `sdk.query` 内层 `429/502/504` fail-closed，防止异常结果污染 `VecStore`。
- **VEC、独立重校验与副作用账本**：[vec_store.rs](../rust/crates/aios-storage/src/vec_store.rs) 命中必须经过 `ViegVerifier` 校验当前 epoch 与上下文摘要；[side_effect_ledger.rs](../rust/crates/aios-storage/src/side_effect_ledger.rs) 记录 `Prepare → Committed / Uncertain`，配合 `reconciler.rs` 的 `pidfd` `AttachRunning` 与 `RequireManual` 协调防止崩溃重放产生重复副作用。
- **持久 IPC 与能力撤权**：[aios-ipc](../rust/crates/aios-ipc/src/lib.rs) 以 WAL 持久化邮箱消息、发布与撤权记录；[cgroup_v2.rs](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs) 在通用 VIEG 路径启用 `OrphanPolicy::PreserveLive` 保留存活孤儿进程组供接管。
- **NN 环境沙箱与跨主机对比**：openEuler 24.03 LTS 内核触发 Landlock `ENOSYS` 时自动回退 namespace + 只读根 + 严格 seccomp 策略（v2.3 `200 结构化 + 100 随机模糊 = 300/300` 自测探针全部拦截；NN 上默认沙箱对比纯进程内执行未测得明显额外开销，`−0.28%` 至 `+0.24%`，95% CI 跨零；第二台 Linux 主机 `host2_repro` 上实测沙箱开销 **`+6.65%`**，`≤ 10%`）。
