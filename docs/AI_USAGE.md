# AI 工具使用说明

本项目使用以下工具辅助研发，系统架构、实验条件、判题规则和结论由团队确定。详见《VIEG Runtime 设计开发报告》第 8.4 节。

## 研发工具与用途

| 工具 | 开发期间记录的版本 | 主要用途 |
|---|---|---|
| OpenAI Codex Desktop | CLI 0.177.4、0.179.0、0.180.0-alpha.5.1 | 定位源码、起草局部改动、编写实验与复核脚本 |
| Google Antigravity | 2.39.0、2.41.1、2.43.1 | 分析报错、核对实验数据、检查文档排版 |

## 交互实例

### 重启后计数缺失

团队提供了重启前后的计数差异，Codex 据此追踪存储模块的写入和恢复路径。队员审查改动后将计数持久化到 SQLite。[早期审计记录](data/v2_formal/audit_report_v2.json)保留原有缺失项，后续批次单独统计。

### 实验数据与图表

团队使用 Antigravity 将 README 中的指标逐项对应到实验记录，并在不同屏宽和明暗主题下预览页面。队员依据[实验索引](../REPORT.md)核对对照组、单位、样本范围及图表链接。

## 实验中的模型

运行时与基线调用外部模型生成补丁和审查结果。系统测量使用 Step 的 `step-5`，应用批量与架构对照使用 DeepSeek 的 `deepseek-flash`。具体模型参数及预算以各批次的预注册方案为准。

- [系统测量方案](data/v2_formal/preregistration_v2.json)
- [应用批量方案](data/v3_formal/preregistration_v3_7.json)
- [架构对照方案](data/v4_2_arch_comparison/preregistration_v4_4_arch.json)

模型生成的补丁须经测试与独立 ZIP 复验。模型调用、重试与费用来自对应批次的记录，固定补丁演示不产生云端调用。详见[实验索引](../REPORT.md)与[第三方来源](../THIRD_PARTY_NOTICES.md)。
