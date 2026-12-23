# VIEG Runtime v1.0 运行时架构

VIEG Runtime 在 openEuler 上执行多智能体工作流。应用提交任务及其依赖，Rust 守护进程 `aiosd` 维护可验证增量执行图（VIEG），Linux 内核负责进程生命周期、资源限额和访问控制。任务的验证结果独立于执行进程保存，供后续修改和故障恢复使用。

## 一次任务如何执行

以[订单服务](../aios/apps/repo_fixtures.py)为例，定价、运费、退款三个模块可以并行修复，审查节点等候各分支完成，测试通过后再发布交付包。

1. **生成任务图**　应用通过 `POST /api/v2/workflows/run` 提交工作流。启用 `dynamic_plan` 时，[工作流接口](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs)检查模型给出的子任务数量、类型和参数，再把通过检查的节点加入图中。
2. **确定执行顺序**　[工作流引擎](../rust/crates/aios-workflow/src/engine.rs)等待前驱节点提交结果。依赖就绪后，运行时根据任务输入、上下文和模型、工具、验证器版本生成执行键。
3. **校验已有结果**　[增量缓存](../rust/crates/aios-storage/src/vec_store.rs)按租户和执行键查找候选结果，核对有效代次（epoch）与上下文摘要，再由验证器决定能否复用。输入自包含的节点可使用稳定执行键，跨阶段识别相同的计算。
4. **执行与交付**　运行时派发需要重算的节点，验证结果后提交。工程修复应用还会解包复测 ZIP。只修改包邮门槛时，定价和退款的修复结果可以复用，运费模块重新执行，交付包仍需独立复验。

## 资源与预算

同时提交多个工作包时，可调用 `POST /api/v2/workflows/admit-batch`。默认的 [Joint](JOINT.md) 策略比较不同启动顺序，估算资源释放时间和按时交付数量，选出当前可启动的一批。下一次到达或回收时，调度器根据实际余量重新决策。

| 资源 | 核算与执行 |
| --- | --- |
| CPU、内存 | 启动时占用，任务结束后归还。配置委派的 `--cgroup-root` 后，[cgroup v2 控制器](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs)在执行子组中落实限额。 |
| 模型调用、Token | 批量准入按工作包预约调用额度。模型接口在实际调用前检查预算，收到用量回执后校正 Token 计数。已消耗的额度随账本累计。 |

## 上下文与通信

[上下文存储](../rust/crates/aios-storage/src/context_store.rs)在读者打开数据前检查访问权限。多个进程可以通过密封的 `memfd` 只读映射共享同一份数据。[进程通信层](../rust/crates/aios-ipc/src/lib.rs)持久化邮箱消息，允许发送者通过 `refs` 传递上下文引用。模型调用使用 `BudgetView` 提取下游所需的摘要，减少重复输入。

读者通过 `/api/v2/context/open-shared-lease` 获取共享租约。撤销租约时，运行时更新访问控制表，阻止后续打开，并终止绑定该租约的读者进程，释放已打开的映射。

## 执行边界

工程判题通过 `aios-worker --sandbox-exec` 在独立进程中运行生成的代码。[沙箱](../rust/crates/aios-cgroup/src/linux/sandbox.rs)限制文件访问与网络连接。当内核返回 Landlock `ENOSYS` 时，运行时使用用户、挂载和网络命名空间，配合只读根目录与 seccomp 隔离执行。

[本地工程演示](native-engineering-demo.md)使用固定补丁。命令行输出执行者 PID 和判题结果。启用 cgroup 委派后可核对资源组路径。

## 重启与恢复

工作流将执行租约、进程身份和结果路径写入预写日志（WAL）。重启后，[恢复协调器](../rust/crates/aios-workflow/src/reconciler.rs)核对日志、进程和回执，再决定如何继续。

| 已核实的状态 | 恢复动作 |
| --- | --- |
| 节点已提交 | 校验并读取结果，继续下游任务。 |
| 租约对应的进程仍在执行 | 通过 `pidfd` 核验进程身份，执行 `AttachRunning`，等待并验证结果回执。 |
| 受管发布已经完成 | 按 `side_effect_key` 查询[副作用账本](../rust/crates/aios-storage/src/side_effect_ledger.rs)，复用已确认的发布结果。 |
| 外部操作缺少可核实的回执 | 标记为 `RequireManual`，暂停重放，等待人工核实。 |

按工作流 ID 调用 `GET /api/v2/workflows/status?workflow_id=<id>` 查看执行状态。恢复核对和人工处置分别由 `POST /api/v2/workflows/reconcile` 与 `POST /api/v2/workflows/resolve-manual` 提供。

[实验索引](../experiments/README.md) · [架构对照](../experiments/comparison/README.md) · [项目首页](../README.md)
