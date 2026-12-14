# Agent Runtime · Joint 2.0

本分支发布 Rust 联合调度器 Joint 2.0。它按预计按时交付量选择任务组合，用实际交付反馈和动态资源成本处理同分方案。在 NN 同条件离线对照中，Joint 2.0 按时完成 300/864 个异构工作包，初版 joint 完成 285/864。实验开关默认关闭。

[设计、结果和复现方法](docs/JOINT2.md) · [逐臂计量数据](docs/JOINT2_MEASUREMENTS.csv) · [Rust 源码](rust/crates/aios-scheduler/src/joint2.rs)

## NN 验收 · 2026-12-14

[833a45c](https://github.com/Tzddd6/agent-runtime/commit/833a45ca2a232dcc317062601e59bfc5bdc59954) 在 **N3 v2 独立口径下通过 N0–N7**。正式验收使用离线回环模型，保留 openEuler 的 Landlock ENOSYS 兼容降级。

| N3 读压测 | HTTP 200 | 实际并发峰值 | 端到端 P95 | 判定 |
|---|---:|---:|---:|---|
| 新版正式 · 160 并发 | 160/160 | 160 | **3.115 ms** | 通过 ≤5 ms 门槛 |
| 新版附加 · 1,000 并发 | 1,000/1,000 | 1,000 | 23.164 ms | 记录延迟 |
| 原版 · 2a2b70b 两次正式复测 | 各 160/160 | 各 160 | 19.685 / 35.461 ms | 两次 N3、N7 均失败 |

**默认仍用原版单事件循环。** 显式传入 `--n3-sharded-v2` 才启用八进程 epoll 压测客户端。每次请求独立建连，从创建套接字前计时到读完 EOF，按全量成功请求取最近秩 P95。新版按实际请求区间复核并发峰值，使用更多客户端资源。两种口径分别报告，不能将差值归为 Rust 服务端提速。

[完整验收报告](docs/NN_ACCEPTANCE_20261214.md) · [新版测量与复现](docs/N3_SHARDED.md) · [正式 N3 数据](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-833a45c.json) · [N7 总结](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N7-833a45c.json) · [脱敏证据包](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/NN-evidence-833a45c.zip) · [校验清单](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/SHA256SUMS)

下文保留 2026-12-06 的 DeepOpt 历史说明、下载和验收记录。它们对应旧版交付包，Joint 2.0 的工作包实验与旧订单赛道分开报告。

---

## AIOS-Rust Proj3 最终完整提交包（2026-12-06 · 赛题要求逐项对齐终版）

> **答辩主线**：「在相同资源和截止时间下，DeepOpt 让更多订单工程按时通过独立判题；发生中断后，已完成的工作可以复用，并且只交付一次。」

本提交包严格对照 2026 全国大学生计算机系统能力大赛区域赛 A 级赛题《面向多智能体的操作系统级执行时（Agent Runtime）》全部 **7 项核心要求**与 **5 项评分细则**封板。以 **480 项同条件交错订单 A/B** 作为主性能实证，辅以 **openEuler 原生自带 Runtime vs 前代 Python R6.1 Runtime vs 当前 Rust DeepOpt Runtime** 三方历史汇总（各指标独立标注条件）、**Unix socket 控制面零拷贝 IPC 与 `SO_PEERCRED` 发布者 PID 校验直接实测**、**受控断点复用轨迹**以及 **两轮空目录离线复验（随包 `clean_room_repro.json` 20.47 s；最终 ZIP 解包按本页实跑 `zip_unpack_repro.log` 20.57 s）**。

[下载完整交付 ZIP](https://github.com/Tzddd6/agent-runtime/releases/download/aios-rust-v3-q2-deepopt-20261206/AIOS-Rust-Proj3-V3Q2-DeepOpt-20261206.zip) · [SHA-256 校验文件](https://github.com/Tzddd6/agent-runtime/releases/download/aios-rust-v3-q2-deepopt-20261206/AIOS-Rust-Proj3-V3Q2-DeepOpt-20261206.zip.sha256) · [发布说明](https://github.com/Tzddd6/agent-runtime/releases/tag/aios-rust-v3-q2-deepopt-20261206)

## 项目做什么

AIOS-Rust DeepOpt 是面向多智能体的操作系统级运行时。它把模型调用、工具执行、上下文和工作流纳入统一调度，在 openEuler 上为 Agent 分配 CPU、内存和进程数配额，并记录任务状态和可恢复的执行进度。

以订单工程修复为例，运行时组织诊断、审计、生成补丁、测试和复核。首轮验证失败时，工作流可派生下一轮修复和验证节点。产物通过隔离环境复测后发布为 ZIP，下载后可独立判题。

| 模块 | 作用 |
| --- | --- |
| `aiosd`、Web 控制台和 SDK | 接收任务，管理会话、模型配置、工作流状态和交付物 |
| `aios-scheduler` 与 `aios-workflow` | 编排任务依赖与动态节点，按资源配额准入，用 WAL 保留已提交的执行进度 |
| `aios-worker` 与 `aios-cgroup` | 隔离执行和独立测试，记录 cgroup v2 资源约束及清理结果 |
| `aios-storage`、`aios-memory` 与 `aios-ipc` | 持久化并授权访问上下文，通过本机 IPC 传递引用或只读共享句柄 |
| `aios-model-service` | 在独立进程管理模型配置和请求，支持本地固定响应与云端模型 |

### 运行流程

```mermaid
flowchart LR
    In["Web 控制台 / SDK"] --> Web["aiosd"]
    Web --> Workflow["工作流与资源调度"]
    Workflow --> Broker["独立模型服务"]
    Workflow --> Context["上下文存储与本机 IPC"]
    Workflow --> Worker["cgroup v2 隔离 Worker"]
    Workflow --> Wal["WAL 检查点"]
    Wal -->|重启后恢复已提交节点| Workflow
    Worker --> Judge["ZIP 解包与独立判题"]
```

## 实测结果

![订单工程 A/B 对照图，包含按时通过数、P95 和 ZIP 发布耗时](docs/figures/deepopt-order-ab.png)

- **同条件订单对照。** openEuler NUC 上，2 核、1 GiB、每秒 8 项、4 秒截止，480 项交错 A/B。与原 V3+Q2 相比，16/32 并发按时通过分别由 **78/120、80/120 提升至 86/120**，P95 分别下降约 **339 ms、204 ms**。两档各有 **34 次队列满 HTTP 429**。
- **受控中断恢复。** 第二轮补丁或验证结果可从已提交的记录复用。本地模型服务端请求计数 **2→2**，ZIP 只发布一次，独立复判 **3 项公开加 2 项隐藏测试**通过。
- **真实模型工程闭环。** DeepSeek 在四个受控项目上完成 30 次独立解包判题，**30/30 通过**。
- **离线复验。** 随包提供冻结源码、5 个 Linux ELF、原始 JSON 和命令。目标 NUC 的 Landlock 返回 `ENOSYS`，ZIP 复测使用随包说明的只读根命名空间隔离。不同负载下的历史 Runtime 数据在技术报告中单列测试条件。

<details>
<summary>查看 IPC 读回与真实模型判题数据</summary>

![Unix socket 传输字节、不同载荷读回延迟和真实工程独立判题结果](docs/figures/deepopt-ipc-and-engineering.png)

</details>

## 从 GitHub 源码构建

目标平台为 openEuler 24.03 SP4、Linux x86-64。需要 Rust/Cargo、C/C++ 工具链以及用于工程验收的 Python 3.11+。

```bash
sha256sum -c --quiet FILES.sha256
cd rust
cargo build --offline --locked --release -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt
./target/release/aiosd --help
```

## 版本和校验

- 基线提交 `3eb477419020cbb451584f55b2c85c9d2eeb34f7`。
- 完整交付 ZIP SHA-256 为 `596e2d947f66cd7eed6b2e64ab19dda8209484d1b3ea7302141af216805728b2`。
- 交付 ZIP 内冻结源码归档 SHA-256 为 `aa2351f72cff13a6a461024cfa0e304ff7b7f6241a6a89fbc8265f6dc5843b30`。
- 交付 ZIP 内 Linux 二进制归档 SHA-256 为 `c3143afa68f2c64f24d2a6d51396d03aaabcdbc2e2fbc83aa7d5dc61efe1ecb8`。
- 本分支导入冻结源码，更新本 README，并附两张随包实测图及其校验条目。归档内原始文件与校验清单可在 Release ZIP 中获取。
- 源码树中的 `release_manifest.json` 与 `build-state.txt` 随冻结源码保留，记录历史构建状态。本次验收见交付包的 `02_acceptance/STATUS.md`。
- 随包 20.57 秒 NUC 解包日志对应上一外层封板 `bda6e5de…`，其冻结源码和运行二进制与本次一致。

## 完整交付 ZIP 的目录与复验

以下命令在 Release 附件的解压根目录执行。论文、答辩 PPT、证据和 Linux ELF 均随完整交付 ZIP 发布。


- `01_source/`：`aios-v3-q2-deepopt-20261206-source.tar.gz`（13,157 项 + vendor）、`aios-v3-q2-deepopt-20261206-linux-bin.tar.gz`（5 个 Linux ELF）、`deep-opt.patch`、`冻结说明与源包SHA256.md`。
- `02_acceptance/`：`STATUS.md`、`OPEN_EULER_RUNBOOK.md`（含 7 项要求实际源码路径/证据/复现入口追踪表）、`verify_delivery.py`（哈希 + 凭据扫描双检）、`validation.json`、`BINS.sha256`、`opt-evidence.tar.gz`。
- `03_report/`：**`AIOS-Rust-Proj3-技术报告与论文.pdf`**（含 Markdown 源稿与 **3 张** 300-DPI 图：图 1 为 480 项同条件 A/B 主图、图 2 为三类历史 Runtime 补充对照、图 3 为 Unix 控制面零拷贝 IPC 与 30/30 真实判题）、openEuler EEVDF 调度对比报告。
- `04_presentation/`：**`AIOS-Rust-Proj3-答辩演示.pptx`**（**12 页** 16:9，逐项对应 7 条赛题要求与主线结论）。
- `05_demo/`：全新对齐当前提交包的 `演示流程与录屏脚本.md`、`答辩问答提纲.md`；**评委主复验可移植入口**（`run_clean_room.sh`、`run_p1_p3.sh`、`nuc_clean_room_verify.py`、`nuc_p1_p3_verify.py`）；以及历史采集脚本（`nuc_multidim_offline.py`、`nuc_live_10x.py`，不含密钥，需原 NUC 暂存目录与委派 cgroup 参数）。
- `06_evidence/`：`ab_summary.json`、`p1_p3_verified.json`、`clean_room_repro.json`（20.47 s）、`zip_unpack_repro.log`（20.57 s）、`multidim_offline.json`、`live_deepseek_10x.json`、`openeuler_vs_py_rust_sched.json`、`codex_q2_vs_workbench_order.json`、`研发过程与问题解决文档.md`。
- `07_compliance/`：`LICENSE`、`AI使用声明与原创说明.md`、`AI工具使用说明_赛制合规10分项.md`、`参赛合规与封板检查清单.md`。

## 一键核验与任意解压根目录离线复现

```bash
# 1. 核验全包 SHA-256 与零密钥泄露
python3 02_acceptance/verify_delivery.py

# 2. 在 openEuler 24.03 委派 cgroup v2 与无外网环境下从空目录一键复现（本次约 20.5 s）
systemd-run --user --wait --collect --pipe -p PrivateNetwork=yes -p Delegate=yes -p CPUQuota=200% -p MemoryMax=2G --   bash 05_demo/run_clean_room.sh     01_source/aios-v3-q2-deepopt-20261206-source.tar.gz     01_source/aios-v3-q2-deepopt-20261206-linux-bin.tar.gz     ./repro_out
```
