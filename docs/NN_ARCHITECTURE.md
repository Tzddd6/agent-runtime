# NN 运行时架构与边界

[aiosd](../rust/crates/aios-web/src/bin/aiosd.rs) 在用户态管理请求、预算和工作流。Linux 负责进程与资源控制。在线工程模式需要显式启用、配置判题器并委派 cgroup v2 子树。测量结果见[专项实验](IMPACT.md)，读延迟的客户端协议与验收范围见 [N3](N3_SHARDED.md)。

## 一笔订单怎样交付

1. [工程队列](../rust/crates/aios-web/src/bin/aiosd/native_engineering.rs)在 `queue=true` 时按租户和请求 ID 去重。写入时占位，持久化成功才派发。全局最多排队 32 单，每租户 8 单。执行槽默认最多 4 个，还受 CPU 配额约束。
2. 派发器先标记剩余时间不足的订单为过期。默认在可启动订单中优先换租户，再选截止最早者。订单内由工作流引擎调度就绪节点。[通用请求调度器](../rust/crates/aios-scheduler/src/scheduler.rs)另用 FIFO，可选轮转。
3. 模型给出补丁后，[判题器](../aios/tool/engineering.py)分进程运行公开和隐藏用例。服务暂存 ZIP，交给[独立 worker](../rust/crates/aios-worker/src/project_zip.rs)解包测试。确认通过并回收 worker 后，记录发布意图，以不覆盖已有文件的方式发布，回读核对 SHA-256。
4. [订单基准](../benchmarks_v2/nn/order_ab.py)下载后另做 3 个公开、2 个隐藏用例的复判。只有复判通过才计交付。按时口径计到下载完成，严格口径计到复判结束，两者均从计划到达时刻起算。

## 租户、智能体与预算

[主导资源公平调度器（DRF）](../rust/crates/aios-scheduler/src/drf.rs)按 `agent_name` 保存进程内的智能体控制块（ACB），记录并发、CPU、内存、进程数和模型预算。工程 DAG 与 [SDK 模型调用](../rust/crates/aios-web/src/bin/aiosd/sdk.rs)各用一个控制器。服务没有把实际 cgroup 写回 ACB 的 `cgroup_slices`。

[委派子树](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs)按传入名称的哈希建一级目录，每次执行另建子组。工程判题名称还带槽号。**租户 ID 未进入 ACB 和 cgroup 的键**，不同租户的同名智能体可能共用账本或资源组。队列标签不能提供租户认证。

SDK 在调用模型前预扣次数和 token，收到有效用量后校正 token，已用次数不退。默认每个智能体 100 次、200,000 token，重启后重建账本。订单基准固定使用 `order_service_patcher_agent`。准备单消耗一次，余下 99 次最多支持 99 单。[121 次容量配置](../rust/crates/aios-web/src/bin/aiosd/order_budget.rs)需显式设置 `AIOS_NN_ORDER_MAX_CALLS=121`，仅限单租户诊断。队满的 HTTP 429 与受理后预算不足分开统计。

[工作包准入](../rust/crates/aios-web/src/bin/aiosd/bundle_dispatch.rs)与[实验性队列排序](../rust/crates/aios-web/src/bin/aiosd/native_engineering/dispatch.rs)默认关闭。包级接口只给 Balanced 和 [Joint 2.0](JOINT2.md) 提供完成报告，用于更新耗时估计与交付反馈。与其他策略相比，结果也受这部分信息差异影响。

## 执行边界

| 路径 | 生效条件与限制 |
| --- | --- |
| 通用原生 worker | [默认策略](../rust/crates/aios-proto/src/contracts.rs)启用 `no_new_privs` 和 rlimit，关闭 Landlock 和命名空间。 |
| Python 补丁判题 | [启动器](../rust/crates/aios-worker/src/executor.rs)尝试设置 CPU、文件大小和文件描述符上限。分进程执行不保证文件系统或网络隔离。 |
| ZIP 复验 | 委派模式下默认要求[严格 Landlock](../rust/crates/aios-cgroup/src/linux/sandbox.rs)。仅当[显式允许](../rust/crates/aios-worker/src/bin/aios-worker.rs) `AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1` 且 ABI 查询返回 `ENOSYS` 时，改用[命名空间、只读根与 seccomp](../rust/crates/aios-cgroup/src/linux/sandbox/zip_namespace.rs)。 |
| 可信模板 | 默认冷启动。`AIOS_NN_ONESHOT` 可预载判题、ZIP 或两者，每次派生新进程。放行前启动失败须确认尝试组已空，才可回退冷启动。 |

## 重启后如何处理在途任务

- 启动时，[执行器](../rust/crates/aios-worker/src/executor.rs)在委派根检查遗留组，遇到未知组即拒绝清理。对识别出的智能体组执行 `cgroup.kill`，等组空后删除。工程队列从持久化记录重建待派发请求。显式恢复时先按工程阶段对账，在线补丁调用已开始却无确切结果时，阻止自动重放。
- [工作流引擎](../rust/crates/aios-workflow/src/engine.rs)将运行中任务的租约写入预写日志（WAL）。当前 `worker_pid` 和 `cgroup_path` 均为空，[对账器](../rust/crates/aios-workflow/src/reconciler.rs)将该尝试视为已退出。只有租约标记幂等且恢复时仍声明可重放才重试，否则记失败。即使提供存活证据，`AttachRunning` 分支也只阻止恢复，并未接管进程。
- [F5](../benchmarks_v2/fault_matrix.py) 通过 Python 绑定运行工作流。首个节点追加文件并提交结果后，基准用 SIGKILL 终止协调进程。恢复时允许 8 个摘要分支重放，核对分支结果和文件写入次数。这项测试未覆盖 `aiosd` 进程接管、跨重启预算和任意外部操作去重。另有[守护进程探针](../benchmarks_v2/verify_daemon_recovery.py)在第二次回环调用期间终止 `aiosd`，记录恢复响应。仅凭该探针不能认定已接管原进程。

## 压力反馈与内存共享

有委派时，服务尝试监听**资源压力（PSI）**事件，只对设为后台权重的组发起短时冻结。[冻结控制器](../rust/crates/aios-cgroup/src/linux/psi_trigger.rs)等待内核确认，超时撤销。触发、确认和恢复分别计数。[B2](../benchmarks_v2/noise_neighbors.py) 使用独立进程池与专用控制器。两核在 200 ms 内最多提供 400 CPU·ms，16 件同批平均仅 25 CPU·ms。触发次数无法证明急件按时完成。

[上下文存储](../rust/crates/aios-storage/src/context_store.rs)每次共享前检查读者 ACL。Linux 跨进程共享通过 [SCM_RIGHTS](../rust/crates/aios-ipc/src/unix_fd.rs) 传递密封 memfd，[接收端](../rust/crates/aios-storage/src/shared_arena.rs)校验密封位、长度和摘要后读取只读映射。撤权不能收回已发出的描述符。[Python 发布端](../rust/crates/aios-py/src/context_store.rs)默认先复制到堆，`AIOS_NN_SHARED_PUT=1` 可将至少 128 KiB 的原生 `bytes` 写入 memfd 后密封。精简 SDK 和专用读者需另行启用。整树 PSS、IPC 字节和模型 token 分别计量。
