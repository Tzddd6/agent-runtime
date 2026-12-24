# VIEG Runtime 实验结果

[项目首页](README.md) · [源码导读](docs/README.md) · [复核命令](experiments/README.md)

《VIEG Runtime 设计开发报告》第 6 章分别回答三个问题：交付是否正确、故障后能否继续、同样预算下能完成多少工作。下列图号与报告一致。

## 双仓库修复

订单和库存两个工程各执行首次修复、增量修改和撤销后重验。三组使用相同的 2 vCPU、1 GiB 内存、DeepSeek Flash、任务输入和重试上限，每个仓库各跑一轮。三组都通过了 6 个阶段的独立 ZIP 复验。

![图 6-1　以 LangGraph 原生组为 100%，比较调用、总 Token、费用和后两个阶段的合计时间](docs/fig-6-1.png)

*图 6-1　双仓库端到端开销。横轴越小越好，时间一行只统计第二、第三阶段。*

| 两仓库合计 | LangGraph 原生 | LangGraph 加固 | VIEG |
|---|---:|---:|---:|
| 模型调用（含重试） | 29 | 26 | 22 |
| 其中重试 | 5 | 4 | 0 |
| 总 Token | 44,119 | 36,353 | 32,657 |
| 结算费用（元） | 0.12 | 0.10 | 0.08 |
| 增量修改与撤销重验（秒） | 69.354 | 43.634 | 33.112 |

VIEG 在两次修改中复用 4 个节点，撤销后拦截 10 次失效结果。相对原生组，后两阶段合计耗时缩短 52.3%。首次修复的订单服务用时 15.632 秒，原生组为 12.001 秒。局部修改的收益不能直接套用到首次修复。

[逐阶段数据](docs/CLASSIC_ARCH_COMPARISON.md) · [费用流水](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_billing.jsonl) · [两组基线](baselines/langgraph/README.md)

## 调度顺序如何影响截止时间

![图 6-8　先到先服务先运行重任务，两个急件错过期限；Joint 延后重任务，四项均按时](docs/fig-6-8.png)

*图 6-8　并发准入的执行时序与截止时刻。横轴为秒，实条为运行时间，虚线为等待，竖线为截止时刻。*

五个作业同时到达。两种策略都拒绝了需要 9 次调用、超过 8 次预算的作业。对剩下四项，FIFO 先运行重任务，直到 6.317 秒才释放资源，两个急件已过期。Joint 让急件先行，把重任务推迟到 4.444 秒启动。四项均按时，代价是重任务等待更久。

[逐项准入与完成时刻](docs/data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch_decisions.jsonl) · [调度器设计](docs/JOINT.md)

## 论文图表与证据

| 报告位置 | 观察结果 | 数据与复核 |
|---|---|---|
| 图 6-1、附表 2 | 双仓库各三个阶段，三组均通过 6/6。增量修改与撤销后重验从 69.354 秒降至 33.112 秒，不含首次修复。 | [阶段记录](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl) |
| 图 6-2、附表 3 | 独立的四仓库应用批次，正式阶段 12/12。与双仓库的预热条件不同。 | [应用汇总](docs/data/v3_formal/nn_v3/repo_repair_app/summary.json) |
| 图 6-3、附表 4 | 沙箱中位耗时变化，openEuler 第二轮 +0.24%，Ubuntu +6.65%。 | [第二轮](docs/data/v2_formal/repeat2/suite4/part_d_overhead.json) · [跨机复测](docs/data/v2_formal/host2_repro/) |
| 图 6-4、6-5，附表 5、6 | C2 中断后运行时恢复 3/3，重复发布 0 次，ZIP 通过 2/3。综合故障按预期处理 1,087 个事件，包含转人工确认。 | [故障事件](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl) · [系统测量](docs/data/v2_formal/repeat2/suite3a/summary.json) |
| 图 6-6、6-8、6-12，附表 7、9 | 同信息下 Joint 按时交付 220/576，FIFO 为 182/576。另一组同时到达的五个作业中，两组各拒绝一个超预算请求。 | [八策略](docs/data/v2_formal/repeat2/suite4/part_a_same_info.json) · [五作业](docs/data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch.json) |
| 图 6-7、附表 8 | 首轮轨迹回放，三项机制全开与全关相比，按时交付从 182 增至 338，估算成本下降 74.58%。 | [消融原始记录](docs/data/v2_formal/repeat1/suite4/part_b_system_ablation.json) |
| 图 6-9、附表 10 | 32 个进程读取 8 MiB，合计 PSS 下降 87.71%。 | [内存测量](docs/data/v2_formal/repeat2/suite2/summary.json) |
| 图 6-10、附表 11 | 128 项规则任务的费用从 3.63 元降至 0.95 元；32 项代码修复的调用从 288 次降至 208 次。 | [规则任务](docs/data/v3_formal/nn_v3/suite1a/summary.json) · [代码修复](docs/data/v3_formal/nn_v3/suite1b/summary.json) |
| 图 6-11、附表 11 | 六个智能体产生 1,537 条消息，全部投递，P95 为 3.056 ms。 | [消息流水](docs/data/v3_formal/nn_v3/suite1a/ipc.jsonl) |

## 如何解释这些数字

**故障恢复。** C2 三轮均只写入一份文件。有一轮的补丁在强制中断之前就未通过单测，因而运行时恢复为 3/3，产物复验为 2/3。每个故障点每组只测试三轮，恢复耗时按故障点分别报告。

**消融。** 图 6-7 对比三项机制全部关闭与全部开启，按时交付数从 182 增至 338。单独保留缓存和摘要、只把 FIFO 换成 Joint，交付数从 318 增至 338，估算成本增加 6.83%。回放估算与实际费用分开计量。

**历史审计。** 系统测量第二轮在重启后只留下 1,172 / 2,351 次重校验记录，[原始完整审计未通过](docs/data/v2_formal/audit_report_v2.json)。下表来自独立的应用批量实验。

## 批量任务与应用验证

| 实验及数据 | 设计 | 结果 |
| --- | --- | --- |
| [规则任务与跨重启复用](docs/data/v3_formal/nn_v3/suite1a/summary.json) | 128 个任务各执行 3 个阶段，中途重启，比较全量执行与增量执行 | 两组准确率均为 100%。结算费用从 3.63 元降到 0.95 元，2,351 次缓存复验全部通过 |
| [多模块 Python 修复](docs/data/v3_formal/nn_v3/suite1b/summary.json) | 32 组修复各执行 3 个阶段，以单元测试判定结果 | 两组准确率均为 100%。模型调用从 288 次降到 208 次，VIEG 复用 136 次 |
| [四仓库应用验证](docs/data/v3_formal/nn_v3/repo_repair_app/summary.json) | 订单、库存、限流和发票服务各执行首次修复、增量修改、撤销后重验 | 正式阶段 12/12 通过测试。另有 4 次缓存预热，库存服务的 1 次预热未通过测试 |

## 复核入口

在仓库根目录执行 `python3 -B experiments/verify.py`。[复核说明](experiments/README.md)列出各批次脚本、已知差异和完整历史审计方法。

[系统测量](docs/data/v2_formal/) · [应用批量](docs/data/v3_formal/) · [架构对照](docs/data/v4_2_arch_comparison/) · [早期专项基准](docs/IMPACT.md)
