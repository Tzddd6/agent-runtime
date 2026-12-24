# VIEG Runtime

**面向多智能体的操作系统级执行时** · openEuler 24.03 LTS · Rust · v1.0

哈尔滨工业大学（深圳） · 不想变成男娘队 · proj03 · T2026181239912994

[**设计开发报告（PDF）**](docs/VIEG-Runtime-设计开发报告.pdf) · [工程演示](#运行一次工程修复) · [设计与实现](docs/TECHNICAL_REPORT.md) · [实验结果](REPORT.md) · [源码导读](docs/README.md) · [离线复核](experiments/README.md)

订单服务把免基础运费的门槛从 50 元调到 75 元。定价和退款规则没有变化，还要让三个智能体各修一遍吗？

VIEG Runtime 用**可验证增量执行图**（Verifiable Incremental Execution Graph）记录任务依赖、输入和验证结果。运行时核对缓存代次和依赖摘要，复用定价与退款的补丁，只重修运费。三份结果合并后，交付包仍须独立解包复测。在[双仓库实验的订单服务阶段](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)，这次修改连同复测用时 **5.010 秒**。

## 系统架构

![图 3-1　单个工作流直接进入 VIEG，批量请求先经 Joint 准入，主控进程按依赖派发或复用结果](docs/fig-3-1.png)

*图 3-1　VIEG Runtime 总体架构，取自《VIEG Runtime 设计开发报告》第 3.2 节。*

沿图中的三条路径看一次执行：

- **蓝色实线 · 执行。** 单个工作流由 `run` 提交。批量请求走 `admit-batch`，由 [Joint](docs/JOINT.md) 综合 CPU、内存、模型调用预算和截止时间选择首批任务。Linux 调度线程并落实进程限额。
- **蓝色虚线 · 复用。** 就绪节点先核对执行键和验证记录。输入、依赖及授权仍然有效时，运行时直接提交已验证结果。
- **橙色虚线 · 恢复。** 主控进程重启后读取预写日志和副作用账本。已确认的交付不再写入，缺少可靠回执的操作暂停并转人工核实。

## 实测结果

| 问题 | 实验条件 | 结果 |
|---|---|---|
| 哪些工作包能按时完成？ | 同信息合成负载，八种策略各 576 包 | Joint 220 包，FIFO 182 包，增加 20.88% |
| 多个进程如何共享上下文？ | openEuler 第二轮，32 个读者共享 8 MiB | 进程树合计 PSS 从 428.44 降至 52.64 MiB |
| 修改需求后能节省多少时间？ | 双仓库，与 LangGraph 原生组对照，只计增量修改与撤销重验 | 69.354 秒降至 33.112 秒，缩短 52.3% |
| 发布中断后会重复交付吗？ | C2 场景，外部写入后、工作流提交前中断 | VIEG 三轮均恢复，重复发布 0 次，ZIP 复验通过 2 轮 |

各行对应独立实验。[查看论文图 6-1 至 6-12 的样本、条件和原始记录](REPORT.md)。

## 快速复核

解压或克隆后，在仓库根目录用 Python 3.11 或更新版本执行。请在构建前核对清单，全程无需网络或模型密钥。

~~~bash
python3 -B tools/verify_tree.py --root . && python3 -B experiments/verify.py
~~~

默认复核范围与早期系统第二轮的计数缺口见[复验说明](experiments/README.md)。

## 运行一次工程修复

在 Linux x86-64 上准备 Rust 稳定版、Cargo、C/C++ 编译工具链和 Python 3.11+。下载并解压源码，在仓库根目录执行以下命令。仓库随附 Rust 依赖，演示使用固定补丁，无需模型密钥。

```bash
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)
AIOS_ENGINEERING_PYTHON="$(command -v python3)" AIOS_ENGINEERING_ROOT="$PWD" \
  AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

打开[本地控制台](http://127.0.0.1:18892/console/)，提交 `order_service`。在任务页查看失败断言、修改的三个源文件和测试结果，然后下载 ZIP。在新目录解压交付包，执行 `PYTHONPATH="$PWD/src" python3 -B -m unittest discover -s tests -v`，应通过 3 个公开用例。

## 代码导航

| 目录 | 用途 |
|---|---|
| [rust/crates](rust/crates/) · [rust/vendor](rust/vendor/) | 12 个 Rust 模块和离线构建依赖 |
| [aios/apps](aios/apps/) · [examples](examples/) | 工程样例、修复任务与应用入口 |
| [runtime](runtime/) · [cerebrum](cerebrum/) | 本机控制台与 Python 客户端 |
| [baselines](baselines/langgraph/) · [benchmarks_v2](benchmarks_v2/) | 跨框架基线和离线负载 |
| [tests](tests/) · [tools](tools/) | 回归测试、验收入口与[历史脚本分类](experiments/README.md#工具分类) |
| [docs](docs/README.md) · [experiments](experiments/README.md) | 架构、实验数据、复核命令和环境要求 |

## 复核与测试

[第 9 章分步命令与回归环境](experiments/README.md) · [工程中断恢复](docs/native-engineering-demo.md) · [聊天与流式响应](docs/native-chat.md)

[AI 工具使用说明](docs/AI_USAGE.md) · [MIT 许可](LICENSE) · [第三方依赖与许可](THIRD_PARTY_NOTICES.md)
