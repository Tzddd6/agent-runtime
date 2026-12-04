# AIOS Rust R6.7 Q2

面向多智能体的操作系统级运行时，包含原生 Rust 内核、`aiosd` 控制台、独立 Worker、模型服务及 Python SDK 兼容层。

**[下载完整交付包](https://github.com/Tzddd6/agent-runtime/releases/download/aios-rust-r6.7-q2-20261204/AIOS-Rust-Proj3-6767.zip)** · [发布说明与校验值](https://github.com/Tzddd6/agent-runtime/releases/tag/aios-rust-r6.7-q2-20261204)

## 构建和启动

目标环境为 openEuler 24.03 SP4、Linux x86-64。构建需要 Rust/Cargo 和 C/C++ 工具链，工程验收使用 Python 3.11+。随源码附带已针对目标平台整理的 Cargo 依赖。

```bash
sha256sum -c FILES.sha256
cargo build --manifest-path rust/Cargo.toml --release --locked --offline
./rust/target/release/aiosd --help
```

安装、升级回退和 NUC 委派 `cgroup v2` 的复现步骤见完整交付包的 `02_acceptance/OPEN_EULER_RUNBOOK.md`。

## 源码来源

本分支源码来自发布附件中的 `aios-rust-v0.2.0-R6.7-Q2-FROZEN.zip`，内部冻结包 SHA-256 为 `4ec2ed930dad7c9c5b14a8b3c41032c243d198603c437501c55519c79ababc2d`。根目录的 `FILES.sha256` 校验冻结源码内容。附带的 `release_manifest.json` 是包内保留的历史构建记录，当前源码版本以冻结包哈希和这份校验清单为准。
