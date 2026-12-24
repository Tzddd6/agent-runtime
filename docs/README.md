# 设计开发报告阅读导航

| 章节 | 阅读入口 |
|---|---|
| 第 1、2 章　目标与赛题 | [订单服务示例](native-engineering-demo.md) · [任务定义](../aios/apps/repo_fixtures.py) |
| 第 3 章　系统框架设计 | [架构、执行与恢复](TECHNICAL_REPORT.md) · [接口细节](NN_ARCHITECTURE.md) · [联合调度](JOINT.md) |
| 第 6 章　系统测试 | [图表与证据](../REPORT.md) · [跨框架结果](CLASSIC_ARCH_COMPARISON.md) · [早期专项基准](IMPACT.md) |
| 第 7 章　复核问题 | [系统测量原始审计](data/v2_formal/audit_report_v2.json) · [后续应用批量](data/v3_formal/audit_report_v3.json) |
| 第 8 章　许可与工具 | [第三方来源](../THIRD_PARTY_NOTICES.md) · [AI 使用说明](AI_USAGE.md) |
| 第 9 章　仓库与演示 | [构建与启动](../README.md#运行一次工程修复) · [复核方法](../experiments/README.md) · [聊天](native-chat.md) |

![图 3-1　VIEG Runtime 总体架构](fig-3-1.png)

*图 3-1　从提交到发布。下表把图中的组件对应到源码。*

## 沿一次订单追踪源码

| 环节 | 需要回答的问题 | 入口 |
|---|---|---|
| 提交 | 哪些文件需要修复？工作流如何进入服务？ | [样例](../aios/apps/repo_fixtures.py) · [应用](../aios/apps/repo_repair_app.py) · [服务](../rust/crates/aios-web/src/bin/aiosd.rs) |
| 定义与复用 | 哪些输入和验证条件仍有效？ | [任务契约](../rust/crates/aios-proto/src/contracts.rs) · [执行图](../rust/crates/aios-workflow/src/engine.rs) · [缓存](../rust/crates/aios-storage/src/vec_store.rs) |
| 准入 | CPU 和内存何时可复用？调用额度还剩多少？ | [Joint](../rust/crates/aios-scheduler/src/joint2.rs) · [策略评估](../rust/crates/aios-harmony/src/lib.rs) |
| 执行 | 如何隔离工具和模型服务？ | [Worker](../rust/crates/aios-worker/src/executor.rs) · [资源组](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs) · [模型服务](../rust/crates/aios-model-service/src/lib.rs) |
| 共享 | 如何交接上下文并限制访问？ | [进程通信](../rust/crates/aios-ipc/src/unix_fd.rs) · [记忆管理](../rust/crates/aios-memory/src/lib.rs) · [Python 绑定](../rust/crates/aios-py/src/lib.rs) |
| 恢复 | 交付中断后如何核对结果？ | [检查点](../rust/crates/aios-workflow/src/checkpoint.rs) · [副作用账本](../rust/crates/aios-storage/src/side_effect_ledger.rs) · [验收脚本](../tools/validate_native_engineering.py) |

[AI 工具使用说明](AI_USAGE.md) · [调度设计](JOINT.md) · [架构实验](CLASSIC_ARCH_COMPARISON.md) · [工具分类](../experiments/README.md#工具分类)
