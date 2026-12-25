# VIEG Runtime 运行路径与接口

[系统设计](TECHNICAL_REPORT.md) · [源码入口](README.md) · [命令行与控制台](native-engineering-demo.md)

[aiosd](../rust/crates/aios-web/src/bin/aiosd.rs) 管理请求、预算和工作流，Linux 管理进程和资源。在线工程模式需设置 `AIOS_ENGINEERING_ONLINE=1`，用 `AIOS_ENGINEERING_PYTHON` 和 `AIOS_ENGINEERING_ROOT` 指定解释器与工程根目录，用 `--cgroup-root` 指定已委派的 cgroup v2 子树。

## 一笔订单怎样交付

1. **入队**　`queue=true` 时，[工程队列](../rust/crates/aios-web/src/bin/aiosd/native_engineering.rs)按租户和请求 ID 去重。写入时占位，持久化后派发。全局最多排队 32 单，每租户 8 单，队满返回 HTTP 429。
2. **派发**　队列先将剩余时间不超过 20 ms 的订单标为过期。默认优先换租户，再选截止最早的可启动订单。执行槽默认最多 4 个，受 CPU 配额约束。订单内按 DAG 依赖调度节点。通用请求另走 FIFO 或轮转队列。
3. **复验与发布**　判题器分进程运行公开和隐藏用例。[独立 worker](../rust/crates/aios-worker/src/project_zip.rs)对暂存 ZIP 解包测试。通过并回收 worker 后，服务记录发布意图，发布时禁止覆盖已有文件，再回读核对 SHA-256。
4. **下载与复判**　[订单基准](../benchmarks_v2/nn/order_ab.py)从计划到达时刻计时。按时交付要求 4 秒内下载完 ZIP，且通过独立复判的 3 个公开和 2 个隐藏用例。严格口径还要求 4 秒内完成复判。服务端 `deadline_met` 只计到发布。

## 租户与预算

[DRF 调度器](../rust/crates/aios-scheduler/src/drf.rs)在进程内维护智能体控制块（ACB）。[SDK 的 `/query`](../rust/crates/aios-web/src/bin/aiosd/sdk.rs) 也调用 `scoped_agent_key`：非默认租户使用 `tenant_id::agent_name`，默认租户保留原名。

[Linux 资源组](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs)按调用路径建组。传入租户时，执行实例位于 `tenant_<hash>/agent_<hash>/<attempt>`；未传租户的兼容路径直接在委派根下建智能体组。实际资源组以执行回执中的 `cgroup_path` 为准。

[`/api/v2/tenants/budget`](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs) 将调用、Token 和资源上限写入 `tenant_budgets.sqlite3`，服务重启时从同一数据目录加载配置。SDK 在调用前预扣次数和 Token，收到有效用量后校正 Token。队列已满时返回 HTTP 429。受理后因预算不足而失败的订单单独统计。

- **默认配置**　每智能体 100 次、200,000 token。订单基准固定用 `order_service_patcher_agent`，准备单用 1 次，按每单调用 1 次计算，最多再处理 99 单。
- **[单租户容量实验](../rust/crates/aios-web/src/bin/aiosd/order_budget.rs)**　`AIOS_NN_ORDER_MAX_CALLS=121` 将该身份的调用上限改为 121 次，仅限 `default` 租户。准备后剩 120 次，token 上限不变。

[工作流批量准入](JOINT.md)默认选择 `joint2`。工程订单队列需单独设置 `AIOS_NN_DISPATCH=joint2` 才启用对应排序。包级预约与 SDK 的实际调用授权分别记账。

## 执行边界

| 路径 | 生效条件与限制 |
| --- | --- |
| 通用原生 worker | `sandbox_for` 在 Linux 默认启用工作区级 `SandboxPolicy`（`no_new_privs`、`rlimits`、工作区读写白名单、非 `web.fetch` 零出网、seccomp-BPF；`verify_zip` 保持 Landlock `strict=true`）。 |
| Python 补丁判题与多文件单测 | 通过 `aios-worker --sandbox-exec <workspace> <python>` 执行：Ubuntu 启用内核 Landlock（仅工作区可写、禁止非白名单宿主机读写与 TCP 出网），NN openEuler 触发 `ENOSYS` 时自动切换 `zip_namespace::restrict`（独立 netns/mntns/userns + 只读 `/` + 能力清空 + seccomp-BPF）；Python fallback 路径 (`worker.py` / `PYTHON_RUNNER_SOURCE`) 同步拦截非 `web.fetch` 的 `socket.socket`。 |
| ZIP 复验 | 委派模式默认要求[严格 Landlock](../rust/crates/aios-cgroup/src/linux/sandbox.rs)。`ENOSYS` 时自动应用命名空间、只读根与 seccomp 隔离。 |
| 可信模板 | 默认冷启动。委派模式下，`AIOS_NN_LIBPYTHON` 指定共享库绝对路径，`AIOS_NN_ONESHOT` 可选 `judge`、`zip` 或 `both`。模板只预载可信代码，每次派生新进程。放行前启动失败须确认执行组已空，才可回退冷启动。 |

## 重启与恢复

- **工程服务**　启动时先检查委派根，发现未知组就停止清理。对识别出的遗留组执行 `cgroup.kill`，等组空后删除。队列从持久化记录重建。显式恢复按工程阶段对账，已发起但结果未知的在线补丁调用禁止自动重放。
- **工作流接管**　[恢复器](../rust/crates/aios-workflow/src/reconciler.rs)依据租约检查进程。委派模式核对 `cgroup.events`、`cgroup.procs` 与进程存活状态，再通过 pidfd 等待并核验结果。归属不明时转人工确认。
- **缓存统计**　[执行缓存](../rust/crates/aios-storage/src/vec_store.rs)先更新进程内计数，再写 SQLite。写入或提交失败时，内存统计可能暂时偏高。重启后从 `vec_meta` 加载已提交的计数。
- **外部发布**　[副作用账本](../rust/crates/aios-storage/src/side_effect_ledger.rs)按 `side_effect_key` 跟踪 ZIP 发布等已登记操作。已提交的结果直接复用，缺少可靠回执时进入 `RequireManual`。

[F5](../benchmarks_v2/fault_matrix.py) 在首个节点追加文件并提交结果后终止 Python 工作流协调进程，核对 8 个可重放摘要分支和文件写入次数。[守护进程探针](../benchmarks_v2/verify_daemon_recovery.py)在第二次回环调用期间终止 `aiosd`，记录重启后的恢复响应。

## 资源压力与共享上下文

**存储域与复用范围**　[显式上下文写入](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs)传递租户和代次。工作流内部的 `ViegContextHook::put` 则使用默认存储域（`default`、代次 0），并传入授权读者列表。执行缓存另行检查租户、最低有效代次、契约和输出摘要等条件。

**压力反馈**　获得委派后，服务尝试监听 Linux 资源压力（PSI）事件。`AIOS_PSI_TRIGGER=0` 可禁用监听。冻结控制器只短时冻结后台权重组，等待内核确认，超时撤销。触发、确认和恢复分别计数。B2 使用独立进程池与控制器。两核在 200 ms 内最多提供 400 CPU·ms，同批 16 件平均每件 25 CPU·ms。

### 共享与撤权

[上下文存储](../rust/crates/aios-storage/src/context_store.rs)在共享前检查读者 ACL。在 Linux 上，`SharedArena` 密封 `memfd`，下游进程以只读方式映射快照。

1. 发送方在 `/api/v2/ipc/send` 的 `refs` 中传递上下文句柄。
2. 读者通过 `/api/v2/context/open-shared-lease` 打开租约。
3. `/api/v2/context/revoke-lease` 撤销访问权限，后续读取、查看及打开租约的请求返回 `403`。已交付的文件描述符无法直接收回，`ViegRevokeHook` 会终止并回收绑定该租约的存活读者进程。

Python 发布端默认先复制到堆。Linux 上设置 `AIOS_NN_SHARED_PUT=1`，缓存有空间时可把至少 128 KiB 的原生 `bytes` 直接写入 memfd 后密封。精简 SDK 和专用读者需另行启用。[专项实验](IMPACT.md)分别报告整树 PSS、IPC 字节和模型 token。

## 适用边界

| 机制 | 保证范围 |
| --- | --- |
| 租户标识与上下文 | 租户标签用于资源归属，身份认证由接入层负责。工作流自动写入采用默认域，隔离范围与显式租户接口不同。 |
| 配额恢复 | 重启时恢复配置上限，不能据此推断所有在途状态和累计用量也已恢复。 |
| 进程归属 | `process_group://` 路径检查 PID、命令行与租约标记，未核对启动时间，身份保证弱于 cgroup v2 委派模式。 |
| 防止重复写入 | 至多一次发布仅适用于已登记的受管操作。F5 与守护进程探针未覆盖跨重启预算或任意第三方写入去重。 |

执行对象、缓存和故障接管的关系见[第 3 章](TECHNICAL_REPORT.md)。
