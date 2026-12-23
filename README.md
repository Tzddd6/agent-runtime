<h1 align="center">VIEG Runtime · proj03-NN</h1>

<p align="center"><strong>面向多智能体的增量执行与故障恢复运行时</strong></p>

<p align="center">
  <a href="docs/PROJECT.md">技术报告与赛题对照</a> ·
  <a href="#运行一次工程修复">快速开始</a> ·
  <a href="docs/ARCHITECTURE.md">架构</a> ·
  <a href="experiments/README.md">七组实验</a> ·
  <a href="docs/DEVELOPMENT.md">研发记录与 AI 工具说明</a> ·
  <a href="LICENSE">MIT 许可</a>
</p>

**2026 年全国大学生计算机系统能力大赛 · 操作系统设计赛 · 中西部与华南区域赛 · 功能挑战赛道**

| 赛题 | 参赛信息 |
| --- | --- |
| proj03 · 面向多智能体的操作系统级执行时（Agent Runtime） | 哈尔滨工业大学（深圳） · 不想变成男娘队 · `T2026181239912994` |
| 任务 | 在国产开源操作系统上统一管理智能体的执行、动态依赖、资源、上下文与通信，隔离单体故障，并以复杂应用验证效果。 |
| 目标平台 | openEuler 24.03 LTS · Linux x86-64 · cgroup v2 |
| 演示视频（百度网盘） | 录制中，分享链接尚未发布。[文字演示与复判步骤](docs/native-engineering-demo.md) |

**需求改了一处，哪些智能体需要重跑？** VIEG 把每个智能体的工作拆成可独立验证的任务。输入和依赖仍然有效时，运行时复用已验证的结果。发生变化的任务及其下游节点按依赖顺序重新执行。

在订单服务的[增量修复实验](aios/apps/repo_fixtures.py)中，包邮门槛从 5,000 分提高到 7,500 分。VIEG 重新执行运费模块的修复任务，复用定价和退款模块的结果，再对交付包独立运行测试。

![订单服务增量修复耗时 5.010 秒。定价和退款节点复用，运费节点重跑，ZIP 复验通过。](docs/incremental-repair.svg)

[查看本次执行记录](experiments/comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl) · [对比三个系统的分阶段耗时](experiments/comparison/README.md#双仓库修复)

## 工作原理

VIEG 是可验证增量执行图（Verifiable Incremental Execution Graph）的缩写。它用一张图记录任务之间的依赖、每个节点的输入和验证结果。Rust 守护进程 `aiosd` 在 openEuler 上执行这张图。

- **调度**　多个任务同时就绪时，[Joint](docs/JOINT.md) 根据 CPU、内存、模型调用额度和截止时间决定哪些任务可以并行启动。
- **复用**　[执行引擎](rust/crates/aios-workflow/src/engine.rs) 在复用前检查输入、依赖和版本。撤销一批缓存后，即使输入相同，运行时也会拒绝旧结果。
- **共享与隔离**　智能体通过 [memfd](rust/crates/aios-ipc/src/unix_fd.rs) 共享只读上下文。工具在独立进程中执行，沙箱限制文件访问和网络连接。
- **恢复**　服务重启后可以接管仍在运行的任务。若进程在发布后、提交状态前退出，运行时会查询[发布账本](docs/ARCHITECTURE.md#重启与恢复)。已确认的发布直接复用，状态未知的操作交给人工确认。

## 运行一次工程修复

命令行演示使用固定补丁，不需要模型密钥。脚本在本机回环接口临时启动服务，提交订单修复，核对中断恢复和测试结果，并保存下载的 ZIP。

**环境**　Linux x86-64、Rust 稳定版与 Cargo、C/C++ 编译工具链、Python 3.11+。源码内含 Rust 依赖。

**1. 获取源码并构建**

如果已从比赛 GitLab 下载或克隆，请直接进入包含 `FILES.sha256` 的仓库根目录，从第一条 Python 命令开始。先验清单再构建。下载源码后，演示的构建和执行无需访问网络。

```bash
git clone --depth 1 https://github.com/Tzddd6/agent-runtime.git proj03-NN
cd proj03-NN
python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)
```

**2. 运行订单修复并下载产物**

```bash
DEMO="$(mktemp -d)"
python3 -B tools/validate_native_engineering.py --binary "$CARGO_TARGET_DIR/release/aiosd" --save-zip "$DEMO/order.zip"
```

观察 `baseline_failures`、`independent_public`、`heldout` 和 `model_calls`。脚本在发布后注入中断，重启后核对同一份交付物，并检查第二次恢复请求被拒绝。

**3. 在新目录独立复判**

```bash
python3 -m zipfile -e "$DEMO/order.zip" "$DEMO/unpacked"
(cd "$DEMO/unpacked" && PYTHONPATH="$PWD/src" python3 -B -m unittest discover -s tests -v)
```

预期 3 个公开用例全部通过。2 个保留用例由受控判题环境执行，未放进交付物。[工程协议与恢复记录](docs/native-engineering-demo.md) · [聊天 API 与流式传输](docs/native-chat.md)

## 实验结果

[调度](experiments/scheduling/) · [增量执行](experiments/incremental/) · [共享内存](experiments/memory/) · [通信](experiments/communication/) · [恢复](experiments/recovery/) · [隔离](experiments/isolation/) · [架构对照](experiments/comparison/)

### 双仓库修复

在 openEuler 24.03 LTS 上，三组系统使用相同的 2 vCPU、1 GiB 内存和 `deepseek-flash` 模型参数。订单与库存服务各跑一轮，每轮包含首次修复、增量修改和缓存撤销后重验。加固组在 LangGraph 持久化检查点的基础上增加了发布去重与沙箱隔离。

| 系统 | ZIP 独立复验 | 模型调用 | 重试 | 总 Token | 结算费用 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| VIEG Runtime | 6/6 | **22** | **0** | **32,657** | **¥0.08** |
| LangGraph 加固组 | 6/6 | 26 | 4 | 36,353 | ¥0.10 |
| LangGraph 原生组 | 6/6 | 29 | 5 | 44,119 | ¥0.12 |

两次增量修改共复用 **4 个节点**。撤销缓存后，运行时拦截了 **10 次**过期结果。[完整对照表](experiments/comparison/README.md) · [原始审计结果](experiments/comparison/data/audit_report_v4_4.json)

### 调度、恢复与隔离

| 实验 | 观察结果 |
| --- | --- |
| [资源竞争](experiments/comparison/data/nn_v4_4_arch/fixed_batch.json) | 5 个作业同时到达，两种策略均拒绝 1 个超预算作业。其余 4 个作业中，Joint 按时完成 4 个，FIFO 完成 2 个。 |
| [发布中断](experiments/comparison/data/nn_v4_4_arch/exp1_crash_recovery/exp1_events.jsonl) | 外部写入后强杀进程，3 次均恢复运行，重复发布 0 次。完整复验通过 2 次，另一次在强杀前已有单测失败。 |
| [沙箱隔离](experiments/comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_probes.json) | 越界读、越界写和 TCP 外连均被拦截，工作区内的合法访问成功。 |
| [批量任务与重启](experiments/incremental/README.md) | 四仓库 12 个阶段全部通过复验。32 组多模块修复准确率为 100%。128 项任务跨重启执行，2,351 次缓存复验全部通过。 |

<details>
<summary><strong>复核实验记录与运行测试</strong></summary>

在干净的源码目录中核对文件清单，离线复算架构对照、应用批量和三个系统套件。各批次构建、输入和校验范围见[实验索引](experiments/README.md)。

```bash
python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py
```

历史系统实验中有一批缓存重校验记录不完整。详见[原审计与归档说明](experiments/README.md#历史审计限制)。

完整回归需使用 Linux 和独立的 Python 环境。先安装 [LangGraph 对照与 pytest 锁定依赖](baselines/langgraph/requirements.lock)，再按上文构建发布版。断网验收前可在相同架构与 Python 版本的联网机器准备 wheel，详见[复验手册](docs/ACCEPTANCE.md)。

```bash
(cd rust && cargo build --release --offline --locked -p aios-web --example live_admission)
(cd rust && cargo test --workspace --offline --locked)
python3 -B -m pytest -p no:cacheprovider tests tools/live tools/nn -q -rs
```

</details>

## 代码与复验导航

| 入口 | 内容 |
| --- | --- |
| [rust/crates](rust/crates/) | 12 个 Rust 模块。服务入口、调度、工作流、存储、进程及 IPC |
| [aios/apps](aios/apps/) · [runtime](runtime/) · [cerebrum](cerebrum/) | 工程应用、HTTP 协议、Python 兼容接口 |
| [tests](tests/) · [tools](tools/README.md) | 回归测试、复核工具、实机验收和专项诊断 |
| [experiments](experiments/) · [benchmarks_v2](benchmarks_v2/) · [baselines](baselines/langgraph/) | 七组实验、离线工作负载、两种 LangGraph 对照 |
| [复验手册](docs/ACCEPTANCE.md) | 安装依赖、检查源码、委派回归、断点恢复与结果核对 |

## 开发指南

- **了解一次任务的执行过程**　从[订单服务示例](docs/native-engineering-demo.md)读到[运行时架构](docs/ARCHITECTURE.md)，再查看[多仓库修复应用](aios/apps/repo_repair_app.py)。
- **修改运行时**　[rust/crates](rust/crates/) 包含调度器、工作流、存储、进程通信和 Python 绑定。[runtime](runtime/) 提供本地 API 与工程协议。
- **复查实验**　[实验索引](experiments/README.md) 列出数据与复核命令。[baselines/langgraph](baselines/langgraph/) 包含两组对照实现。

## 许可

项目采用 [MIT 许可](LICENSE)。第三方依赖及其许可见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
