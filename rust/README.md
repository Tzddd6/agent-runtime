# Rust 运行时

[aiosd 入口](crates/aios-web/src/bin/aiosd.rs) · [执行路径](../docs/ARCHITECTURE.md) · [离线构建](../README.md#运行一次工程修复)

| 层次 | 模块 | 主要职责 |
|---|---|---|
| 接口 | [web](crates/aios-web/) · [py](crates/aios-py/) · [proto](crates/aios-proto/) | HTTP 服务、Python 绑定、执行契约 |
| 编排 | [workflow](crates/aios-workflow/) · [scheduler](crates/aios-scheduler/) · [harmony](crates/aios-harmony/) | 依赖图、预算调度、策略评估 |
| 执行 | [worker](crates/aios-worker/) · [cgroup](crates/aios-cgroup/) · [model-service](crates/aios-model-service/) | 工具进程、资源限制、模型请求 |
| 数据 | [storage](crates/aios-storage/) · [memory](crates/aios-memory/) · [ipc](crates/aios-ipc/) | 持久化、上下文和进程间通信 |

自研代码集中在 [crates](crates/)。[vendor](vendor/) 与 [Cargo.lock](Cargo.lock) 配套，用于断网构建。第三方许可见 [licenses](licenses/) 和 [许可清单](license_inventory.json)。
