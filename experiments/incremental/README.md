# 增量执行与失效重验

需求只改变一个模块时，哪些结果可以复用？撤销缓存后，运行时还能识别输入相同的失效结果吗？

| 批次 | 方法 | 结果 |
| --- | --- | --- |
| [架构对照](../comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl) | 订单和库存服务分别从首次修复结果启动增量修改和撤销后重验 | 增量修改共复用 4 个节点，撤销后共拦截 10 次失效结果，6 次 ZIP 复验均通过 |
| [应用批量 · 四仓库](../data/applications/nn_v3/repo_repair_app/summary.json) | 对订单、库存、限流和发票服务执行三阶段修复 | 12 个正式阶段全部通过复验 |
| [应用批量 · 多模块修复](../data/applications/nn_v3/suite1b/summary.json) | 32 组 Python 修复，比较全量执行与增量执行 | 两组准确率均为 100%，模型调用减少 27.78% |
| [应用批量 · 重启](../data/applications/nn_v3/suite1a/summary.json) | 128 项规则任务执行期间重启服务，检查持久化结果 | 2,351 次重校验全部通过，实测费用从 3.63 元降至 0.95 元 |

## 缓存消融

系统测量回放固定的模型调用轨迹，分别运行完整系统和关闭缓存的配置。[首轮回放](../data/systems/repeat1/suite4/part_b_system_ablation.json)中，完整系统的按时交付数量增加 85.71%，回放估算成本降低 74.58%。[第二台测试主机回放](../data/systems/host2_repro/suite4/part_b_system_ablation.json)的相应变化为增加 85.16%、降低 74.51%。
