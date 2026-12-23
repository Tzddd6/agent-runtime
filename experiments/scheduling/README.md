# Joint 联合调度

多个作业同时争用 CPU、内存和模型调用额度时，哪种执行顺序能让更多作业按时交付？[Joint](../../docs/JOINT.md) 根据预计执行时间和资源释放顺序选择首批作业。

| 批次 | 方法 | 结果 |
| --- | --- | --- |
| [架构对照](../comparison/data/nn_v4_4_arch/fixed_batch_decisions.jsonl) | 5 个作业同时到达，两个策略都拒绝 1 个超预算作业 | 其余 4 个作业中，Joint 按时交付 4 个，FIFO 交付 2 个 |
| [系统测量](../data/systems/repeat2/suite4/part_a_same_info.json) | 8 种策略使用相同的合成负载和初始信息，每种策略测 3 档资源约束 × 8 个种子 × 24 个工作包 | 576 个工作包中，Joint 按时交付 220 个，EDF 200 个，FIFO 182 个 |

[原始策略记录](../data/systems/repeat2/suite4/part_a.jsonl)
