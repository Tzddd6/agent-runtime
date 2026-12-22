# 崩溃恢复与发布去重

守护进程退出后，哪些任务可以接管？已经写入外部系统的结果会不会再次发布？

**系统测量。** 在多个执行边界注入故障，逐条核对进程、提交记录和外部写入。[首轮 1,087 个事件](../data/systems/repeat1/suite3a/summary.json)全部达到预期恢复状态，480 个已提交节点全部复用。运行时接管了 20 个存活任务，另有 27 个操作因缺少确定回执转入人工确认。[第二台测试主机复测](../data/systems/host2_repro/suite3a/summary.json)

**架构对照。** 在外部发布已写入、工作流尚未提交时强杀进程。每组重复 3 次，LangGraph 原生组重复发布 3 次，加固组和 VIEG 均为 0 次。VIEG 运行时恢复 3/3，最终交付复验通过 2/3。另一次在注入故障前已有单测失败。

[故障事件](../comparison/data/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl) · [按故障位置比较恢复耗时](../comparison/README.md#进程崩溃与恢复)
