# Agent Runtime · Joint 2.0

在 CPU、内存、模型调用额度和截止时间同时受限时，选择能按时交付的任务组合。完整工作包通过独立验证才记一件。CPU 和内存在回收后可重用，已经花掉的模型调用不会返还。

[性能与实验](docs/IMPACT.md) · [调度算法](docs/JOINT2.md) · [真实模型复现](tools/live/README.md) · [N3 v2 验收](docs/N3_SHARDED.md)

## 从任务到交付

1. `aiosd` 接收任务。`aios-workflow` 维护依赖和执行日志，允许在验证结果返回后生成后续节点。
2. `aios-scheduler` 结合剩余额度、可能释放的资源和交付记录选择一批任务。Joint 2.0 是可选策略，默认配置不变。
3. `aios-memory` 和 `aios-storage` 检查读取权限。需要共享大块上下文时，进程通过 `aios-ipc` 传递密封只读映射。
4. `aios-worker` 在隔离环境执行工具和判题。`aios-model-service` 在独立进程发起模型请求。交付回读和独立复验决定任务是否有效。

## 从 GitHub 源码构建

目标平台为 openEuler 24.03 SP4、Linux x86-64。需要 Rust/Cargo、C/C++ 工具链以及用于工程验收的 Python 3.11+。

```bash
sha256sum -c --quiet FILES.sha256
cd rust
cargo build --offline --locked --release -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt
./target/release/aiosd --help
```
