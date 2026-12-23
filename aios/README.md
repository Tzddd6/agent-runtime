# 工程应用与 Python 兼容层

从 [repo_repair_app.py](apps/repo_repair_app.py) 开始。它把仓库快照、任务依赖和修改要求提交给 `aiosd`，收集执行记录，再交给独立判题程序。

| 需要了解 | 源码 |
|---|---|
| 工程输入、修改规则与测试样例 | [repo_fixtures.py](apps/repo_fixtures.py) |
| 原生扩展和 Python 实现的选择 | [backend.py](backend.py) |
| 工程工具与交付约束 | [engineering.py](tool/engineering.py) |

[执行引擎](../rust/crates/aios-workflow/src/engine.rs) · [双仓库对照](../experiments/comparison/)
