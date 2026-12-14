# Agent Runtime

在 openEuler 上运行多智能体任务。Rust 服务 `aiosd` 管理任务依赖、执行进程和交付记录。项目用一个可以独立检查的结果衡量调度效果。工作包中的每个订单都通过复验并在截止前完成回收，才计一件。

[技术报告](docs/TECHNICAL_REPORT.md) · [性能与实验](docs/IMPACT.md) · [实现边界](docs/NN_ARCHITECTURE.md) · [Joint 2.0 算法](docs/JOINT2.md)

**当前是研究版，尚未完成本版本的 N0–N7 全套验收。** 最近通过的[独立验收](docs/N3_SHARDED.md)绑定 `833a45c` 和 N3 v2 客户端。工作包调度、真实模型和内存实验分别记录配置与样本。默认启动不会自动启用这些优化。

## 运行一次工程修复

在 Linux x86-64 干净检出中准备 Rust、Cargo、C/C++ 工具链和 Python 3.11+。离线构建从 `rust/` 读取仓内依赖。以下命令在仓库根目录执行。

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

打开[控制台](http://127.0.0.1:18892/console/)，提交 `order_service` 离线工程修复。查看原测试的失败断言、修复后的公开和保留测试、工作进程回执，最后下载 ZIP。演示使用固定参考补丁，不消耗模型额度。验证资源强制限制时还需配置委派的 cgroup v2 目录，详见[工程演示与恢复检查](docs/native-engineering-demo.md)。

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

- 运行 `python3 -B tools/check_results.py` 可离线复算[实验表](docs/IMPACT.md)的主要数字，无需模型密钥。实机流程见 [NN 实验说明](tools/nn/IMPACT.md)。
- [项目许可](LICENSE) · [第三方来源](THIRD_PARTY_NOTICES.md) · [AI 工具和提交材料](docs/TECHNICAL_REPORT.md#提交材料)
- **演示视频**尚未提供可核验的分享链接。当前可直接运行[工程演示](docs/native-engineering-demo.md)和[聊天演示](docs/native-chat.md)。
