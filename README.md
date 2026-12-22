# VIEG Runtime

**v1.0** · [下载源码](https://github.com/Tzddd6/agent-runtime/releases/tag/v1.0) · [工程修复演示](docs/native-engineering-demo.md) · [实验报告](REPORT.md) · [MIT 许可](LICENSE)

VIEG Runtime 是运行在 openEuler 上的多智能体运行时，使用 Rust 实现。它通过可验证增量执行图（Verifiable Incremental Execution Graph，VIEG）记录任务依赖、输入和验证结果。守护进程 `aiosd` 负责调度任务、分配资源预算、隔离进程和恢复中断的工作流。

以修复订单服务为例，多个智能体分别诊断失败用例、修改代码、审查补丁并交付 ZIP。需求变更后，运行时复用仍然有效的结果，重新执行受影响的节点。发布中断时，运行时查询发布记录，确定能否继续交付。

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

打开[本地控制台](http://127.0.0.1:18892/console/)，提交 `order_service`。在任务页查看失败断言、修改的三个源文件和测试结果，然后下载 ZIP。在新目录解压交付包，执行 `python3 -B -m unittest discover -s tests -v`，应通过 3 个公开用例。

## 运行机制

| 环节 | 运行时的处理方式 | 实现 |
| --- | --- | --- |
| 任务调度 | 按依赖关系确定可执行节点，结合资源配额、模型预算和截止时间安排执行 | [工作流引擎](rust/crates/aios-workflow/src/engine.rs) |
| 增量执行 | 通过稳定执行键查找已验证结果，校验依赖和撤销代次后复用 | [VEC 存储](rust/crates/aios-storage/src/vec_store.rs) |
| 上下文传递 | 用 BudgetView 提取下游需要的字段，通过 memfd 共享只读数据 | [上下文存储](rust/crates/aios-storage/src/context_store.rs) |
| 隔离与恢复 | 在独立进程中运行工具，重启后接管存活任务。受管发布通过账本去重，结果无法判定时转人工确认 | [执行与恢复](docs/NN_ARCHITECTURE.md) |

## 实验

实验在 openEuler 24.03 LTS 上运行，资源限额为 2 vCPU、1 GiB 内存。在线任务使用 DeepSeek Flash。以下结果按实验分别统计。

| 实验 | 方法 | 观测结果 |
| --- | --- | --- |
| 资源竞争 | 同一批任务同时到达，对比 [Joint](docs/JOINT.md) 与 FIFO | 按时完成 4 项和 2 项，Jain 公平性指数分别为 0.80 和 0.40 |
| 崩溃恢复 | 在执行、发布和提交等边界强制终止进程 | 外部写入后、工作流提交前强杀的 3 次试验中，运行时恢复 3 次，完整复验通过 2 次，重复发布 0 次 |
| 双仓库修复 | 订单与库存服务各执行首次修复、增量修改和失效重验，共 1 轮 | 三组均通过 6 次独立复验。VIEG 复用 4 次，拦截过期结果 10 次 |
| 沙箱隔离 | 测试越界读、越界写和 TCP 外连 | VIEG 拦截全部 3 项，工作区内的合法访问成功 |
| 批量任务与重启 | 四仓库修复、32 项多模块修复、128 项任务跨重启执行 | 四仓库复验通过 12/12，跨重启结果校验通过 2,351/2,351 |

双仓库修复使用相同的模型参数和任务输入。原生组使用 LangGraph 持久化检查点，加固组额外实现应用层发布去重和沙箱隔离。

| 系统 | 模型调用 | 总 Token | 实测费用 |
| --- | ---: | ---: | ---: |
| LangGraph 原生组 | 29 | 44,119 | ¥0.12 |
| LangGraph 加固组 | 26 | 36,353 | ¥0.10 |
| VIEG Runtime | 22 | 32,657 | ¥0.08 |

[实验设计与逐项结果](docs/CLASSIC_ARCH_COMPARISON.md) · [批量任务审计记录](docs/data/v3_formal/audit_report_v3.json)

## 复核与测试

在干净的源码目录中核对文件清单和架构对照实验记录。审计命令读取仓内数据，跳过实验主机上的二进制文件，成功时输出 `"passed": true`。

```bash
python3 -B tools/verify_tree.py --root .
python3 -B tools/verify_v4_2_arch.py \
  --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch \
  --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json \
  --skip-binary-files
```

运行 Rust 工作区测试和 Python 测试（需安装 pytest）。

```bash
(cd rust && cargo test --workspace --offline --locked)
python3 -m pytest tests tools/live tools/nn -q
```

## 代码导航

| 目录 | 内容 |
| --- | --- |
| [rust/crates](rust/crates/) | 守护进程、调度器、工作流、存储、进程通信和 Python 绑定 |
| [aios/apps](aios/apps/) · [examples](examples/) | 多智能体应用与示例 |
| [runtime](runtime/) · [cerebrum](cerebrum/) | 控制台、工程协议与 Python 客户端 |
| [baselines/langgraph](baselines/langgraph/) | 两组 LangGraph 对照实现 |
| [tests](tests/) · [tools](tools/) | 测试、实验脚本与审计工具 |
| [docs/data](docs/data/) | 实验方案、运行记录与审计结果。路径中的版本号标识实验协议 |

第三方依赖及其许可见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
