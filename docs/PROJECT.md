# proj03 · 面向多智能体的操作系统级执行时

哈尔滨工业大学（深圳） · 不想变成男娘队 · T2026181239912994

订单服务将包邮门槛从 50 元提高到 75 元，定价和退款规则保持原样。若三个智能体都重新生成代码，会多花两次模型调用。若直接沿用旧的运费结果，新规则又不会生效。VIEG 把复用的判断放在任务节点上，最后仍对整个工程独立判题。

[项目首页](../README.md) · [运行时架构](ARCHITECTURE.md) · [研发过程](DEVELOPMENT.md) · [复验手册](ACCEPTANCE.md)

## 实现与赛题要求

| 要求 | 关键实现 | 如何检验 |
|---|---|---|
| 国产操作系统 | openEuler 上的 [cgroup v2](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs) 为每次执行分配子组，内核限制 CPU、内存和进程数 | 在委派子树检查 PID、OOM 计数和回收状态。无 Landlock 时单列兼容路径 |
| 动态依赖与资源调度 | [工作流](../rust/crates/aios-workflow/src/engine.rs) 管理依赖和运行中派生的节点。[Joint](JOINT.md) 模拟资源释放，只提交当前批次 | [调度](../experiments/scheduling/)同时记录按时交付、超预算和截止时间拒绝 |
| 统一执行抽象 | [执行契约](../rust/crates/aios-proto/src/contracts.rs) 与[授权登记](../rust/crates/aios-workflow/src/aeo.rs)把任务身份、版本、能力与执行租约关联 | 在[服务 API](../rust/crates/aios-web/src/bin/aiosd/vieg_api.rs)核对租户、任务和权限撤销 |
| 单体故障隔离 | [恢复协调器](../rust/crates/aios-workflow/src/reconciler.rs)核对进程身份，[发布账本](../rust/crates/aios-storage/src/side_effect_ledger.rs)保存外部回执 | [恢复](../experiments/recovery/)分别检查存活进程、退出进程、已发布与状态不明的任务 |
| 上下文管理 | [执行缓存](../rust/crates/aios-storage/src/vec_store.rs)检查依赖摘要、验证器版本及撤销代次。预算视图限制注入的内容 | [增量执行](../experiments/incremental/)核对复用与撤销，[共享内存](../experiments/memory/)单独观察进程组 PSS |
| 复杂应用 | [工程修复](../aios/apps/repo_repair_app.py)组织多文件修改、审查、测试和产物交付 | [架构对照](../experiments/comparison/)独立解包判题。[隔离](../experiments/isolation/)同时检查合法访问与越界操作 |
| 智能体通信 | [消息邮箱](../rust/crates/aios-ipc/src/lib.rs)负责投递与确认，Linux [Unix socket](../rust/crates/aios-ipc/src/unix_fd.rs)可传递只读内存文件描述符 | [通信](../experiments/communication/)逐条核对发送、到达和断连恢复 |

## 哪些变化来自运行时

**调度。** CPU 和内存用完后可释放，发出的模型请求已占用调用预算。Joint 用两类不同的计账规则预测哪些组合赶得上期限。在[同一批合成作业](../experiments/data/systems/repeat1/suite4/part_a_same_info.json)上，每种策略处理 576 个工作包，Joint、EDF、FIFO 分别按时交付 220、200、182 个。该实验控制初始信息与负载，用于比较决策，不用于估算真实云端速度。

**共享。** 32 个读者同时访问 8 MiB 上下文，首轮进程组总 PSS 从 428.48 MiB 降至 52.68 MiB。第二台机器从 433.86 MiB 降至 57.97 MiB。共享页的收益随读者数变化。模型看到的文本长度由预算视图控制，不能用内存降幅推算 Token 降幅。[逐次测量](../experiments/memory/)

**交付。** 订单与库存两个工程各运行首次修复、增量修改和撤销后重验。在相同 2 vCPU、1 GiB、模型和输出上限下，三组都通过了 6 个阶段的独立 ZIP 复验。相对带持久化和发布去重的 LangGraph 加固组，VIEG 的请求从 26 次降到 22 次，Token 从 36,353 降到 32,657，阶段 P95 从 15.053 秒升到 15.632 秒。只测了一轮，不能由此推出所有工程的尾延迟都会下降。[原始分阶段记录](../experiments/comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)

**恢复。** 在单独的发布中断实验中，LangGraph 原生组出现 3 次重复发布，两个具备去重机制的实现均为 0 次。VIEG 三次都恢复运行，两次产物通过复验。另一次的补丁在注入中断前已未通过单测。外部写入结果无法确认时，系统暂停交给人工复核。[故障记录](../experiments/comparison/data/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl)

## 如何读这些结果

上述结果来自[分批冻结的实验](../experiments/README.md)。网页演示使用固定补丁，运行一次可检查工程交付路径。模型费用由相应批次的服务回执和结算记录给出。系统测量第二轮的缓存重校验记录不完整，完整审计返回非零，详见[计数问题](DEVELOPMENT.md#服务重启后的重校验计数)。
