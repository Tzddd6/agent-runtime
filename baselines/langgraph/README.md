# LangGraph 对照实现

对应设计开发报告图 6-1、图 6-3、图 6-4。三组共用同一套工程输入、模型参数、重试上限和判题规则。每组限用 2 vCPU 和 1 GiB 内存。

| 方案 | 执行与恢复 |
|---|---|
| [LangGraph 原生组](graph_stock.py) | 使用 StateGraph、Send 和持久化 SQLite 检查点，测试在常规 Python 子进程中运行。 |
| [LangGraph 加固组](graph_hardened.py) | 在原生配置上增加[发布去重表](idempotency_store.py)，通过 AIOS Worker 沙箱运行单测与 ZIP 复测。 |
| [VIEG Runtime](../../docs/TECHNICAL_REPORT.md) | 主控进程管理执行图、缓存代次、进程接管和发布回执。 |

[共享图执行器](graph_runner.py) · [锁定依赖](requirements.lock) · [预注册方案](../../docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json) · [分阶段结果](../../docs/CLASSIC_ARCH_COMPARISON.md)
