# 在线实验工具

在线调用仅由测试主机上的授权进程发起。开发机可在仓库根目录运行 `python3 -B experiments/verify.py` 复算仓内记录。

| 入口 | 用途 |
| --- | --- |
| [run_arch_comparison.py](run_arch_comparison.py) | 调度、故障注入和双仓库架构对照 |
| [run_repo_repair_app.py](run_repo_repair_app.py) | 多仓库修复、测试与 ZIP 复验 |
| [runtime_probe.py](runtime_probe.py) | 进程接管、沙箱和租约撤销 |

[实验数据与构建信息](../../experiments/README.md)
