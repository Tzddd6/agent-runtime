# VIEG Runtime 运行路径与接口

[系统设计](TECHNICAL_REPORT.md) · [源码入口](README.md) · [命令行与控制台](native-engineering-demo.md)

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

[工作包准入和实验性订单排序](JOINT.md)默认关闭。包级预约与 SDK 的实际调用授权分别记账。

## 执行边界

| 路径 | 生效条件与限制 |
| --- | --- |
| 通用原生 worker | `sandbox_for` 在 Linux 默认启用工作区级 `SandboxPolicy`（`no_new_privs`、`rlimits`、工作区读写白名单、非 `web.fetch` 零出网、seccomp-BPF；`verify_zip` 保持 Landlock `strict=true`）。 |
| Python 补丁判题与多文件单测 | 通过 `aios-worker --sandbox-exec <workspace> <python>` 执行：Ubuntu 启用内核 Landlock（仅工作区可写、禁止非白名单宿主机读写与 TCP 出网），NN openEuler 触发 `ENOSYS` 时自动切换 `zip_namespace::restrict`（独立 netns/mntns/userns + 只读 `/` + 能力清空 + seccomp-BPF）；Python fallback 路径 (`worker.py` / `PYTHON_RUNNER_SOURCE`) 同步拦截非 `web.fetch` 的 `socket.socket`。 |
| ZIP 复验 | 委派模式默认要求[严格 Landlock](../rust/crates/aios-cgroup/src/linux/sandbox.rs)。`ENOSYS` 时自动应用命名空间、只读根与 seccomp 隔离。 |
| 可信模板 | 默认冷启动。委派模式下，`AIOS_NN_LIBPYTHON` 指定共享库绝对路径，`AIOS_NN_ONESHOT` 可选 `judge`、`zip` 或 `both`。模板只预载可信代码，每次派生新进程。放行前启动失败须确认执行组已空，才可回退冷启动。 |

## 重启与恢复

- **工程服务**　启动时先检查委派根，发现未知组就停止清理。对识别出的遗留组执行 `cgroup.kill`，等组空后删除。队列从持久化记录重建。显式恢复按工程阶段对账，已发起但结果未知的在线补丁调用禁止自动重放。
- **工作流与孤儿进程自治接管**　引擎将租约（含 `worker_pid`、`cgroup_path` 与 `lease_result_path`）写入 WAL。`subprocess` 节点默认在退出前原子写入 `<checkpoint_dir>/lease_results/<lease_id>.result.json`（`pdeathsig=false`），重连期间 `reconcile_live`（`resume=true` 时默认开启）通过 `pidfd_open`（含 cgroup v2 与可验证 cmdline 标记的 `process_group://` 模式）`AttachRunning` 等待存活孤儿进程正常退出后，直接校验并接纳结果产物且原子提交受管 `SideEffectLedger` 到 `Succeeded`，无需重放或人工干预。`RequireManual` 严格保留给未写出有效回执的不确定崩溃场景。
- **受管副作用边界（Managed At-Most-Once）**　[side_effect_ledger.rs](../rust/crates/aios-storage/src/side_effect_ledger.rs) 仅对已登记 `side_effect_key` 的受管外部动作（如 ZIP 交付物发布）通过 `Prepare → Committed / Uncertain` 保证至多一次，未登记的第三方网络/状态调用超出账本覆盖范围，遇到不确定状态 fail-closed 进入 `RequireManual`。

[F5](../benchmarks_v2/fault_matrix.py) 在首个节点追加文件并提交结果后终止 Python 工作流协调进程，核对 8 个可重放摘要分支和文件写入次数。[守护进程探针](../benchmarks_v2/verify_daemon_recovery.py)在第二次回环调用期间终止 `aiosd`，记录重启后的恢复响应。两项测试均未验证跨重启预算或任意外部操作去重。

## 资源压力与共享上下文

**压力反馈**　获得委派后，服务尝试监听 Linux 资源压力（PSI）事件。`AIOS_PSI_TRIGGER=0` 可禁用监听。冻结控制器只短时冻结后台权重组，等待内核确认，超时撤销。触发、确认和恢复分别计数。B2 使用独立进程池与控制器。两核在 200 ms 内最多提供 400 CPU·ms，同批 16 件平均每件 25 CPU·ms。

**共享上下文与动态撤权**　[上下文存储](../rust/crates/aios-storage/src/context_store.rs)每次共享前检查读者 ACL，Linux 通过 `SharedArena` 密封 `memfd` 只读映射供下游读取，主应用流经 `/api/v2/ipc/send` `refs` 传递上下文句柄并经 `/api/v2/context/open-shared-lease` 打开租约。受限于 POSIX 文件描述符语义，撤权无法从内核层面单方面抽回未关闭的纯 fd 引用，但 `/api/v2/context/revoke-lease` 会同步回收 `ContextStore` ACL（后续 `get/view/open-shared-lease` 返回 `403`）并通过 `ViegRevokeHook` 立即终止并回收（`kill_pid` / `cgroup.kill` + `wait_pid`）绑定于该租约的存活读者进程，从而及时释放其打开的 `memfd` 描述符。

Python 发布端默认先复制到堆。Linux 上设置 `AIOS_NN_SHARED_PUT=1`，缓存有空间时可把至少 128 KiB 的原生 `bytes` 直接写入 memfd 后密封。精简 SDK 和专用读者需另行启用。[专项实验](IMPACT.md)分别报告整树 PSS、IPC 字节和模型 token。

执行对象、缓存和故障接管的关系见[第 3 章](TECHNICAL_REPORT.md)。
