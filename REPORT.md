# Agent Runtime v1.0 实验索引

2026 年 12 月 16 日的实验分两组。第一组检验多智能体任务在持续修改、进程重启和预算竞争下的执行结果。第二组在相同资源限制下对比三种运行方案，并单独比较两种调度策略。

## 批量任务与应用验证

| 实验及数据 | 设计 | 结果 |
| --- | --- | --- |
| [规则任务与跨重启复用](docs/data/v3_formal/nn_v3/suite1a/summary.json) | 128 个任务各执行 3 个阶段，中途重启，比较全量执行与增量执行 | 两组准确率均为 100%。结算费用从 3.63 元降到 0.95 元，2,351 次缓存复验全部通过 |
| [多模块 Python 修复](docs/data/v3_formal/nn_v3/suite1b/summary.json) | 32 组修复各执行 3 个阶段，以单元测试判定结果 | 两组准确率均为 100%。模型调用从 288 次降到 208 次，VIEG 复用 136 次 |
| [四仓库应用验证](docs/data/v3_formal/nn_v3/repo_repair_app/summary.json) | 订单、库存、限流和发票服务各执行首次修复、增量修改、撤销后重验 | 正式阶段 12/12 通过测试。另有 4 次缓存预热，库存服务的 1 次预热未通过测试 |

## 架构与调度对照

[实验设计与完整对照表](docs/CLASSIC_ARCH_COMPARISON.md)记录了各组的模型参数、故障注入点、阶段耗时和统计口径。

| 实验及数据 | 核查内容 |
| --- | --- |
| [双仓库端到端修复](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_summary.json) | 在零预热条件下比较 LangGraph 原生配置、应用加固配置与 VIEG 的独立复验结果、调用量、费用和缓存行为 |
| [进程强杀与恢复](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl) | 区分进程恢复、受管发布去重和最终交付通过三项结果 |
| [进程隔离探针](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_probes.json) | 检查工作区外读写、TCP 连接和工作区内合法操作 |
| [同刻到达批次](docs/data/v4_2_arch_comparison/nn_v4_4_arch/fixed_batch.json) | 5 个作业同时到达，分别统计按时完成、预算拒绝和截止时间拒绝。Joint 按时完成 4 项，FIFO 按时完成 2 项 |

## 离线复核

在仓库根目录运行以下命令，依据预注册方案和原始记录重新计算指标。路径中的编号标识实验数据集。批量实验的三个应用与运行脚本已变更，第一条命令跳过脚本哈希比对，仅核验数据与指标。离线模式跳过实验主机上的二进制文件校验。

```bash
python3 -B tools/verify_v3_evidence.py \
  --root docs/data/v3_formal \
  --prereg docs/data/v3_formal/preregistration_v3_7.json \
  --skip-binary-files --skip-script-hash-check
python3 -B tools/verify_v4_2_arch.py \
  --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch \
  --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json \
  --skip-binary-files
```

[批量任务审计结果](docs/data/v3_formal/audit_report_v3.json) · [架构对照审计结果](docs/data/v4_2_arch_comparison/audit_report_v4_4.json) · [返回项目首页](README.md)
