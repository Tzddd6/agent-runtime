# Agent Runtime

Agent Runtime 在 openEuler 上用 Rust 实现面向多智能体的**操作系统级执行时（VIEG）**：将依赖 DAG、预算联合调度（Joint 2.0）、持久化增量验证缓存（VEC）、紧凑上下文视图（`BudgetView`）与零拷贝 `memfd` 共享、外部副作用去重账本（`SideEffectLedger`）、崩溃自治接管（`AttachRunning`）及默认沙箱隔离原生下沉到 `aiosd` 执行时。

📖 **快速阅读入口**：[**人类可读项目总报告 (REPORT.md)**](REPORT.md) · [经典架构实证对比 (`VIEG` vs `LangGraph` `v4.4`)](docs/CLASSIC_ARCH_COMPARISON.md) · [详细实验数据](docs/IMPACT.md) · [技术报告](docs/TECHNICAL_REPORT.md) · [运行时架构](docs/NN_ARCHITECTURE.md)

## 当前版本核心实证摘要（`v4.4-arch-prereg`）

在 NN 主机（`openEuler 24.03 LTS`，`CPUQuota=200% MemoryMax=1G`）与真实 `deepseek-flash` API 上与官方持久化 `LangGraph`（`langgraph==1.3.3` + `SqliteSaver durability="sync"`）同条件对照并通过冻结审计器 [`tools/verify_v4_2_arch.py`](tools/verify_v4_2_arch.py)（`"passed": true, "failures": []`）：

- **端到端双仓库修复（`order_service` + `inventory_ledger` × 3 阶段）**：三系统均 `6/6` 通过；VIEG 唯一达成 **`0` 次重试**（vs `4/5`），总调用 **`22` vs `26/29`**，总 Token **`32,657` vs `36,353/44,119`**，实测结算 **`0.08` vs `0.10/0.12 CNY`**，零预热跨阶段 VEC 命中 **`4` 次**，`epoch` 陈旧缓存拦截 **`10` 次**，默认沙箱 **`0` 违例**（vs `LangGraph-stock` `3/3` 越权），应用胶水代码 **`0` 行**（vs `LangGraph-hardened` `80` 行）。
- **真实内核 `SIGKILL` 崩溃恢复**：`C2` 节点 `VIEG` **`3/3` 自治接管、`0` 物理重复发布**（vs `LangGraph-stock` `3/3` 双写），恢复 P95 **`1,283.29 ms`**（快 `2.4×–2.6×`；`C1_attach_running` 快 `5.0×–5.3×`），同刻竞争批量准入 `joint2 4/4` 按时（Jain `0.80`）vs `fifo 2/4`（Jain `0.40`）。
- **大规模与跨主机证据集**：128 任务跨重启省费 **`73.83%`**（`v3.7` [audit_report_v3.json](docs/data/v3_formal/audit_report_v3.json)）、32 读者 `sealed` 上下文省内存 **`87.7%`** 及 8 策略 `576` 包与 Ubuntu 跨主机复现（`v2.3` [audit_report_v2.json](docs/data/v2_formal/audit_report_v2.json)、[audit_report_host2.json](docs/data/v2_formal/audit_report_host2.json)）。

## 本地离线验真与演示

在 Linux x86-64 上准备 Rust、Cargo、C/C++ 工具链和 Python 3.11+。从干净检出的仓库根目录执行：

```bash
sha256sum -c --quiet FILES.sha256
python3 tools/verify_v4_2_arch.py \
  --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch \
  --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json \
  --skip-binary-files
python3 -B tools/check_results.py
(cd rust && RUSTFLAGS="-D warnings" cargo test --workspace --offline --locked)
pytest tests tools/live tools/nn -q
```

启动本地工程修复控制台离线演示（`AIOS_ENGINEERING_ONLINE=0` 使用内置固定补丁，零真实 API 消耗）：

```bash
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)
AIOS_ENGINEERING_PYTHON="$(command -v python3)" AIOS_ENGINEERING_ROOT="$PWD" \
  AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

打开 [控制台](http://127.0.0.1:18892/console/) 提交 `order_service` 查看诊断、补丁与独立 ZIP 复验（说明见 [离线演示](docs/native-engineering-demo.md)）。

## 赛题要求与实现

| 要求 | 核查入口 | 能验证的内容 |
| --- | --- | --- |
| 4.1 操作系统 | [平台验收](docs/N3_SHARDED.md) | openEuler 24.03，记录 Landlock 兼容条件 |
| 4.2 任务调度 | [工作流](rust/crates/aios-workflow/src/engine.rs) · [联合调度](docs/JOINT2.md) | 依赖、动态生成任务、资源感知准入 |
| 4.3 执行抽象 | [控制块](rust/crates/aios-scheduler/src/drf.rs) · [进程管理](rust/crates/aios-cgroup/src/manager.rs) | 用户态生命周期和预算，按实际 PID 与 cgroup 回执核对执行 |
| 4.4 故障处理 | [崩溃对照实证](docs/CLASSIC_ARCH_COMPARISON.md) · [恢复检查](tools/verify_wal_crash_recovery.py) | `SIGKILL` 跨崩溃恢复、副作用去重与陈旧拦截 |
| 4.5 上下文 | [上下文存储](rust/crates/aios-storage/src/context_store.rs) · [VEC 存储](rust/crates/aios-storage/src/vec_store.rs) | 内容去重、摘要视图、访问控制及共享映射 |
| 4.6 复杂应用 | [工程修复](docs/native-engineering-demo.md) · [多仓应用](aios/apps/repo_repair_app.py) | 工具执行、跨角色交接、产物回读与独立复验 |
| 4.7 通信 | [Unix 文件描述符传递](rust/crates/aios-ipc/src/unix_fd.rs) | 进程间传递共享句柄，分开核算传输字节与物理内存 |

## 复核与交付

[项目总报告](REPORT.md) · [架构对照](docs/CLASSIC_ARCH_COMPARISON.md) · [NN 实验](tools/nn/IMPACT.md) · [真实模型实验](tools/live/README.md) · [工程演示](docs/native-engineering-demo.md) · [聊天演示](docs/native-chat.md) · [提交材料](docs/TECHNICAL_REPORT.md#提交材料)
