<h1 align="center">VIEG Runtime</h1>

<h3 align="center">面向多智能体的操作系统级执行时</h3>

<p align="center">
  <a href="REPORT.md"><img src="https://img.shields.io/badge/Version-v1.0-315D93?style=flat-square&labelColor=374151" alt="v1.0"></a>
  <a href="docs/TECHNICAL_REPORT.md"><img src="https://img.shields.io/badge/Platform-openEuler_24.03_LTS-356B9E?style=flat-square&labelColor=374151" alt="openEuler"></a>
  <a href="rust/crates/"><img src="https://img.shields.io/badge/Rust-12_Crates_%7C_75.6K_LOC-46688A?style=flat-square&labelColor=374151" alt="Rust"></a>
  <a href="#项目信息"><img src="https://img.shields.io/badge/OS_Comp-proj3-385777?style=flat-square&labelColor=374151" alt="官方赛题 proj3"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-526D82?style=flat-square&labelColor=374151" alt="MIT"></a>
</p>

<p align="center">
  <a href="docs/VIEG-Runtime-设计开发报告.pdf"><strong>设计开发报告 PDF</strong></a> &nbsp;|&nbsp;
  <a href="#系统架构">系统架构</a> &nbsp;|&nbsp;
  <a href="#性能评测">性能评测</a> &nbsp;|&nbsp;
  <a href="#快速开始">快速开始</a> &nbsp;|&nbsp;
  <a href="#实验复核">实验复核</a>
</p>

VIEG Runtime 是运行在 openEuler 用户态的多智能体执行时。Rust 主控进程 [aiosd](rust/crates/aios-web/src/bin/aiosd.rs) 统一管理任务依赖、资源预算和故障恢复。

订单服务把免基础运费的门槛从 50 元调到 75 元。定价和退款规则没有变化，还要让三个智能体各修一遍吗？

VIEG Runtime 用**可验证增量执行图**（Verifiable Incremental Execution Graph）记录任务依赖、输入和验证结果。运行时核对缓存代次和依赖摘要，复用定价与退款的补丁，只重修运费。三份结果合并后，交付包仍须独立解包复测。在[双仓库实验的订单服务阶段](docs/data/v4_2_arch_comparison/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)，这次修改连同复测用时 **5.010 秒**。

| 独立实验 | 实测结果 |
| :--- | :--- |
| 调度 | 按时交付量提升 **20.88%**。576 个合成工作包中，Joint 按时完成 220 个，FIFO 为 182 个。 |
| 共享 | PSS 降低 **87.71%**。32 个进程读取同一份 8 MiB 数据，合计从 428.44 降至 52.64 MiB。 |
| 修复 | 耗时缩短 **52.3%**。双仓库修改与撤销重验合计从 LangGraph 原生组的 69.354 秒降至 33.112 秒。 |
| 恢复 | **0 次**重复发布。写出文件后中断，三轮均恢复运行，其中两轮通过 ZIP 复验。 |

[查看实验条件与原始证据](REPORT.md)

## 系统架构

<p align="center">
  <img src="docs/fig-3-1.png" alt="图 3-1 VIEG Runtime 总体架构" width="780">
</p>

<p align="center">
  <strong>图 3-1</strong>　VIEG Runtime 总体架构（设计开发报告第 3.2 节）
</p>

沿图中的三条路径看一次执行。

- **蓝色实线 · 执行**　单个工作流由 `run` 提交。批量请求走 `admit-batch`，由 [Joint](docs/JOINT.md) 综合 CPU、内存、模型调用预算和截止时间选择首批任务。Linux 调度线程并落实进程限额。
- **蓝色虚线 · 复用**　就绪节点先核对执行键和验证记录。输入、依赖及授权仍然有效时，运行时直接提交已验证结果。
- **橙色虚线 · 恢复**　主控进程重启后读取预写日志和副作用账本。已确认的交付不再写入，缺少可靠回执的操作暂停并转人工核实。

### 谁来决定哪些任务先启动？

CPU 和内存会在任务结束后释放，已经消耗的模型调用额度无法返还。[Joint](rust/crates/aios-scheduler/src/joint2.rs) 根据在途任务的预计释放时刻推演多种顺序，只派发当前批次。进程启动后，Linux 负责调度线程，cgroup v2 限制各执行组的资源用量。

<p align="center">
  <img src="docs/fig-6-8.png" alt="图 6-8 并发准入执行时序" width="740">
</p>

<p align="center">
  <strong>图 6-8</strong>　五个作业同时到达。两组各拒绝同一项超预算请求。Joint 延后重任务，使四项预算内任务全部按期完成（4/4 vs FIFO 2/4）。
</p>

### 旧补丁还能用吗？

[执行对象 AEO](rust/crates/aios-workflow/src/aeo.rs) 记录任务状态和资源授权。[执行缓存 VEC](rust/crates/aios-storage/src/vec_store.rs) 核对输入、依赖摘要和授权代次。即使输入完全相同，撤销旧代次后也不能继续复用旧补丁。

### 多个智能体如何共享上下文？

本机进程通过 [Unix socket](rust/crates/aios-ipc/src/unix_fd.rs) 传递文件描述符，只读映射同一份密封的 memfd 快照。模型输入则由 BudgetView 按预算保留关键字段、摘要和原文引用。[查看共享与隔离机制](docs/TECHNICAL_REPORT.md)

### 中断后会再发一份吗？

如果 ZIP 已写出，主控进程却在提交状态前退出，[恢复协调器](rust/crates/aios-workflow/src/reconciler.rs) 会核对[发布账本](rust/crates/aios-storage/src/side_effect_ledger.rs)。已确认的交付不再写入，外部状态不明时转人工核实。1,087 个故障事件中，27 个操作进入人工确认。

## 性能评测

三组均在 openEuler 24.03 LTS 上运行，限用 2 vCPU、1 GiB 内存，共用 DeepSeek Flash 和同一套判题规则。订单与库存两个工程各跑一轮，先完成首次修复（S1），再**分别从 S1 的结果出发**执行增量修改（S2）和撤销重验（S3），不额外预热。

<p align="center">
  <img src="docs/fig-6-1.png" alt="图 6-1 双仓库端到端开销" width="720">
</p>

<p align="center">
  <strong>图 6-1</strong>　双仓库六阶段端到端开销对比（以 LangGraph 原生组为 100%，耗时项仅统计 S2 增量修改与 S3 撤销重验阶段）。
</p>

| 两仓库合计 | 原生组 | 加固组 | VIEG |
| :--- | ---: | ---: | ---: |
| ZIP 复验 | 6/6 | 6/6 | 6/6 |
| 模型调用 | 29 | 26 | **22** |
| 其中重试 | 5 | 4 | **0** |
| 总 Token | 44,119 | 36,353 | **32,657** |
| 费用（元） | 0.12 | 0.10 | **0.08** |
| S2 + S3（秒） | 69.354 | 43.634 | **33.112** |

[LangGraph 加固组](baselines/langgraph/README.md)在原生组基础上加入隔离和发布去重。订单服务首次修复用时为 VIEG 15.632 秒、原生组 12.001 秒。上表耗时只计后两个阶段，费用和调用按全部六个阶段统计。

[逐阶段数据与故障样本](docs/CLASSIC_ARCH_COMPARISON.md) · [缓存消融与安全探针](REPORT.md) · [运行时架构](docs/TECHNICAL_REPORT.md)

<a id="运行一次工程修复"></a>

## 快速开始

### 复现环境

| 检查项目 | 所需环境 |
| :--- | :--- |
| 清单与数据复核 | Python 3.11+，只需标准库。请在构建前执行。 |
| 构建与控制台 | Linux x86-64，实测 openEuler 24.03 LTS SP4。准备稳定版 Rust、Cargo、C/C++ 工具链和 Python 开发包。Rust 依赖随仓库提供。 |
| 隔离与资源回收 | 使用非特权账户、用户级 systemd 和已委派的 cgroup v2 子树。核对回执中的 `enforcement=cgroup_v2`。 |
| 完整回归 | 另需 [Python 测试依赖](baselines/langgraph/requirements.lock)、同次构建的原生扩展和调度样例，见[回归环境](experiments/README.md#回归环境)。 |

离线演示使用固定补丁，无需联网、GPU 或模型密钥。默认启动采用进程组管理，适合体验订单修复和 ZIP 交付。

### 构建与启动

> **验证内核硬隔离**　先将 `AIOS_CGROUP_ROOT` 指向已委派给当前用户的专用 cgroup v2 子树，在下方 `aiosd` 启动命令末尾追加 `--cgroup-root "$AIOS_CGROUP_ROOT"`。提交订单后，检查执行回执中的 `enforcement=cgroup_v2` 和 `cgroup_path`。若显示 `process_group`，本次运行只验证了进程组模式。[查看独立复验步骤](docs/native-engineering-demo.md#验证发布中断后的恢复)

```bash
# 1. 离线核对清单并复算实验数据（在生成 rust/target 前执行）
sha256sum -c --quiet FILES.sha256 && python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py

# 2. 离线构建核心程序并启动 aiosd
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)

AIOS_ENGINEERING_PYTHON="$(command -v python3)" AIOS_ENGINEERING_ROOT="$PWD" \
  AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

打开 [`http://127.0.0.1:18892/console/`](http://127.0.0.1:18892/console/) 提交 `order_service`，查看失败断言与三模块补丁后下载 `<job_id>_delivery.zip`。解压至新目录运行 `PYTHONPATH="$PWD/src" python3 -B -m unittest discover -s tests -v`，应通过 3 个公开用例。中断恢复演示见 [`docs/native-engineering-demo.md`](docs/native-engineering-demo.md)。

<a id="复核与测试"></a>

## 实验复核

| 核对内容 | 入口 |
| :--- | :--- |
| 文件与实验数据 | 先运行 `python3 -B tools/verify_tree.py --root .`，再运行 `python3 -B experiments/verify.py`。无需模型密钥。 |
| 原生工程修复 | [aiosd 订单及 ZIP 复验](docs/native-engineering-demo.md)使用 `tools/validate_native_engineering.py`。`examples/` 演示 Python SDK 接口。 |
| 报告代码 9-2 第 4、5 步 | 先读[回归环境](experiments/README.md#回归环境)，准备 Python 依赖、原生扩展、调度样例及 cgroup 委派。 |

**报告验收结果**　论文记录的 738 项自动化测试全部通过，其中 Rust 440 项、Python 298 项。交付环境的复测结果见下方「查看实机测试通过状态与历史审计说明」。Rust 1.100.1 使用默认告警级别，详见[工具链说明](experiments/README.md#回归环境)。

分项复核与 Rust 测试命令如下。

```bash
d=docs/data/v4_2_arch_comparison
python3 -B tools/verify_v4_2_arch.py --run-dir "$d"/nn_v4_4_arch \
  --prereg "$d"/preregistration_v4_4_arch.json --skip-binary-files
python3 -B tools/check_results.py
(cd rust && cargo test --workspace --offline --locked)
```

<details>
<summary><strong>查看实机测试通过状态与历史审计说明</strong></summary>

- **交付环境复测**：openEuler 24.03 LTS SP4 上共 735 项通过（Rust 440 项、Python 295 项）。另有 3 项因缺少仓库外的 RC2、RC3 历史验收目录而跳过（`tools/nn/test_accept_readback.py`）。运行 Python 回归需先安装同次构建的 `_aios_native.so` 并配置委派 `AIOS_TEST_CGROUP_ROOT`。
- **历史审计**：早期系统测量第二轮（`v2_formal/repeat2`）因重启后内存计数未落盘，仅记录 `1,172 / 2,351` 次重校验，[`audit_report_v2.json`](docs/data/v2_formal/audit_report_v2.json) 如实保留未通过状态；修复持久化后的独立应用批次 [`audit_report_v3.json`](docs/data/v3_formal/audit_report_v3.json) 中 `2,351 / 2,351` 次重校验全部通过。

</details>

## 源码与文档导航

受控清单共 13,427 个文件，`rust/crates/` 下 12 个自研 Rust 模块共 75,556 行代码（不含第三方依赖）。

```text
agent-runtime/
├── FILES.sha256 · README.md · REPORT.md  # 哈希清单、项目首页与实验图表索引
├── rust/crates/ · rust/vendor/           # 12 个 Rust 核心模块与离线依赖
├── aios/ · runtime/ · cerebrum/          # 修复应用、本地控制台与 Python SDK
├── examples/                             # Python SDK 兼容示例，非 aiosd 验收入口
├── baselines/langgraph/ · benchmarks_v2/ # LangGraph 1.3.3 基线与离线基准
└── experiments/ · tests/ · tools/ · docs/ # 离线复核、回归测试、审计脚本与论文数据
```

扩展阅读：[按章节追踪源码](docs/README.md) · [聊天与流式响应](docs/native-chat.md) · [早期专项基准](docs/IMPACT.md)

## 代码托管与开发记录

赛事 GitLab 平台关闭公开注册后，部分队员无法使用个人账号参与仓库协作。团队主要在 GitHub 上协作开发和管理版本，再由队伍账号将阶段性成果同步至赛事指定的 GitLab 仓库。报告图 4-1 统计 GitHub 开发仓库主线的提交记录，赛事 GitLab 保存交付版本。

[GitHub 开发仓库](https://github.com/Tzddd6/agent-runtime) · [正式参赛 GitLab 仓库](https://gitlab.eduxiji.net/T2026181239912994/project3328599-424673)

## 项目信息

全国大学生计算机系统能力大赛操作系统设计赛（功能挑战赛道 A 级赛题） · 官方赛题编号 `proj3` · 参赛项目 `proj3-VIEG` · 面向多智能体的操作系统级执行时

**哈尔滨工业大学（深圳）** · 不想变成男娘队（`T2026181239912994`）

**队员**：戴子涵、陈鹏、卢宇翔<br>
**指导教师**：夏文。

自研代码采用 [MIT License](LICENSE)，第三方依赖与对比基线许可见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)，AI 工具使用说明见 [docs/AI_USAGE.md](docs/AI_USAGE.md)。
