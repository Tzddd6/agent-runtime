# Agent Runtime

Agent Runtime 在 openEuler 上编排多智能体任务。Rust 服务 `aiosd` 按依赖派发任务，管理进程和模型调用预算，复验通过后交付可下载的工程包。

[技术报告](docs/TECHNICAL_REPORT.md) · [实验结果](docs/IMPACT.md) · [运行时架构](docs/NN_ARCHITECTURE.md) · [Joint 2.0 调度](docs/JOINT2.md)

当前开发版待完成 N0–N7 验收。[已通过验收的版本](docs/N3_SHARDED.md)为 `833a45c`，采用 N3 v2 客户端。Joint 2.0 和专用上下文进程需另行启用。

## 运行一次工程修复

在 Linux x86-64 上准备 Rust、Cargo、C/C++ 工具链和 Python 3.11+。从干净检出的仓库根目录离线构建并启动服务。

```bash
git rev-parse HEAD
sha256sum -c --quiet FILES.sha256
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)
AIOS_ENGINEERING_PYTHON="$(command -v python3)" AIOS_ENGINEERING_ROOT="$PWD" \
  AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

打开[控制台](http://127.0.0.1:18892/console/)，提交 `order_service`。查看失败断言、补丁和复验结果，下载 ZIP。[离线演示](docs/native-engineering-demo.md)使用固定补丁，模型调用为零。验证资源限额需另配 cgroup v2 委派目录。

## 赛题要求与实现

| 要求 | 核查入口 | 能验证的内容 |
| --- | --- | --- |
| 4.1 操作系统 | [平台验收](docs/N3_SHARDED.md) | openEuler 24.03，记录 Landlock 兼容条件 |
| 4.2 任务调度 | [工作流](rust/crates/aios-workflow/src/engine.rs) · [联合调度](docs/JOINT2.md) | 依赖、动态生成任务、资源感知准入 |
| 4.3 执行抽象 | [控制块](rust/crates/aios-scheduler/src/drf.rs) · [进程管理](rust/crates/aios-cgroup/src/manager.rs) | 用户态生命周期和预算，按实际 PID 与 cgroup 回执核对执行 |
| 4.4 故障处理 | [恢复检查](tools/verify_wal_crash_recovery.py) | 受控故障点的发布恢复与重复检查 |
| 4.5 上下文 | [上下文存储](rust/crates/aios-storage/src/context_store.rs) | 内容去重、按需压缩、访问控制及共享映射 |
| 4.6 复杂应用 | [工程修复](docs/native-engineering-demo.md) · [发布审计](tools/live/README.md) | 工具执行、跨角色交接、产物回读与独立复验 |
| 4.7 通信 | [Unix 文件描述符传递](rust/crates/aios-ipc/src/unix_fd.rs) | 进程间传递共享句柄，分开核算传输字节与物理内存 |

## 复核与交付

运行 [`python3 -B tools/check_results.py`](tools/check_results.py) 可离线复算实验数据。实机流程见 [NN 实验](tools/nn/IMPACT.md)和[真实模型实验](tools/live/README.md)。

[工程演示](docs/native-engineering-demo.md) · [聊天演示](docs/native-chat.md) · [提交材料与 AI 工具说明](docs/TECHNICAL_REPORT.md#提交材料)
