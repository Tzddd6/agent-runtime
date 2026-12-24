# AI 工具使用说明

对应《VIEG Runtime 设计开发报告》第 8.4 节、表 8-3。团队负责系统架构、调度与隔离策略、测试方案和结果解释。

## 研发辅助

| 工具 | 用途 | 人工核查 |
|---|---|---|
| OpenAI Codex | 检索代码、起草实现改动、编写实验与复核脚本 | 团队限定修改范围，审查差异，通过构建、回归与记录复算检查改动 |
| Google Antigravity | 分析故障日志、汇总测量数据、辅助排版与绘图 | 队员根据原始报错和实验记录核对原因、数字、单位与统计范围 |

例如，排查重启后计数丢失时，团队先借助工具定位存储模块中读写计数的位置，再将计数持久化到 SQLite。早期运行的缺失记录没有补写，详见[原始审计](data/v2_formal/audit_report_v2.json)。后续批次的结果单独报告。

## 实验中的模型

运行时与基线调用外部模型生成补丁和审查结果。系统测量使用 Step 的 `step-5`，应用批量与架构对照使用 DeepSeek 的 `deepseek-flash`。具体模型参数及预算以各批次的预注册方案为准。

- [系统测量方案](data/v2_formal/preregistration_v2.json)
- [应用批量方案](data/v3_formal/preregistration_v3_7.json)
- [架构对照方案](data/v4_2_arch_comparison/preregistration_v4_4_arch.json)

模型生成的补丁须经测试与独立 ZIP 复验。模型调用、重试与费用来自对应批次的记录，固定补丁演示不产生云端调用。详见[实验索引](../REPORT.md)与[第三方来源](../THIRD_PARTY_NOTICES.md)。
