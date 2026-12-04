# 面向多智能体的可恢复调度运行时

**最新版交付包（R6.7 Q2）** · [下载 ZIP](https://github.com/Tzddd6/agent-runtime/releases/download/aios-rust-r6.7-q2-20261204/AIOS-Rust-Proj3-6767.zip) · [发布说明与 SHA-256](https://github.com/Tzddd6/agent-runtime/releases/tag/aios-rust-r6.7-q2-20261204)

本地 Agent 运行时，提供 Web 工作台、JSON API、命令行和 Rust 库。工作台支持模型对话、自动工具调用、团队协作、文件问答和受控工程交付。运行时内置工作流调度、Agent 资源配额、上下文授权、IPC、记忆和 SQLite 持久化。

竞赛雏形用一个订单服务修复任务展示三个动作：多个请求通过有界队列进入运行时，长验证在测试组之间释放执行槽，工作进程中断后从已提交的组继续。修复采用固定候选，验收会执行实际的 Python 业务测试并下载交付 ZIP。开发和测试均可在本机完成。[演示、对照实验与复跑方法](docs/prototype.md)

## DZH 分段执行

DZH 的 Rust Tool broker 接收 mini-SWE-agent 的分段验证计划。每段执行前持久化租约，执行结束并核对容器进程后提交回执，再归还执行槽。broker 重启时核对旧租约，确认旧容器已清理后续跑缺失的段。同一个回执也标记运行时可在什么位置把槽位交给急件。 [构建、运行和复现](integrations/swe-pilot/README.md) · [原生 openEuler 实机报告](benchmarks/evidence/openEuler-2026-12-04/README.md)

固定 SymPy 工作负载已核验 96 个混合负载案例。相同分段下，DZH 与 EDF 的 24 对按时结果一致。真实 broker 中断后已提交段可复用，正式恢复矩阵已核验 13/126 例。订单服务和 SymPy 分别运行在各自的入口。 [完整数据与范围](benchmarks/evidence/openEuler-2026-12-04/RESULTS.md)

## 构建与启动

构建需要 Rust 1.89 或更新版本以及 C 编译器。SQLite 随依赖构建。工程验证需要 Linux 上的 `/usr/bin/python3`，测试脚本和工程夹具已内嵌在二进制中。日常运行只需发布二进制、系统依赖和状态目录。

```bash
cargo build --release --locked
target/release/rust-runtime serve 8766 --state ./state
```

访问 [对话首页](http://127.0.0.1:8766/) 或 [工作台](http://127.0.0.1:8766/console/)。已有的 `/legacy/` 和 `/legacy/console/` 链接仍指向对应页面。服务绑定到环回地址。带浏览器 `Origin` 的写入请求需附带 `X-AgentRT-CSRF`。令牌可直接从 `/api/csrf` 取得，状态接口也返回该令牌。

省略 `--state` 运行临时实例。指定目录后，会话、附件、知识、记忆、LSFS、任务历史和工作流检查点可跨进程重启保留。工作流检查点目录一次由一个运行进程独占。工作台最多保留 20 条未固定任务历史，运行中的任务计入额度并受到回收保护，固定任务另计。回收同时清理关联检查点和交付 ZIP。

## 模型与工具

在工作台配置提供方，或用环境变量配置服务的默认模型。支持 DeepSeek、OpenAI 和环回地址上的兼容 Chat Completions 服务。

| 变量 | 用途 |
| --- | --- |
| `AIOS_MODEL_API_KEY` | 默认模型的密钥 |
| `AIOS_MODEL_BASE_URL` | 默认端点，缺省为 DeepSeek |
| `AIOS_MODEL_NAME` | 默认模型，单次请求可用 `query_data.model` 指定 |
| `AIOS_MODEL_ROUTING` | `sequential` 轮询或 `smart` 优先选择在途请求较少的模型 |

工作台保存的模型凭据由独立模型进程保存在内存中。子进程退出后，后续模型请求会启动替代进程，工作台保存的配置需要重新录入。文件操作和附件上传使用独立的令牌接口。未配置真实模型时，可以使用离线固定响应。受控工程的执行步骤包括检查、基线、补丁、真实测试、复核和 ZIP 交付。验证前中断且凭据可核验的工程可在重启后沿用原补丁恢复。

```bash
curl --fail http://127.0.0.1:8766/health
curl --fail http://127.0.0.1:8766/query \
  -H 'Content-Type: application/json' \
  --data '{"agent_name":"demo","query_type":"tool","query_data":{"tool_calls":[{"name":"text.stats","parameters":{"text":"Rust runtime"}}]}}'
```

| 入口 | 用途 |
| --- | --- |
| `POST /query` | 模型、工具、记忆、存储四类系统调用 |
| `POST /query/stream` | 模型响应 SSE，包含 `delta`、`complete` 和 `failed` 事件 |
| `POST /workflows/run` | 执行声明式工作流 |
| `GET /core/status`、`GET /core/syscalls` | 查询运行状态、资源占用和近期系统调用 |
| `/core/ipc/{agent}/{operation}` | 令牌认证、上下文引用转授和消息确认 |
| `GET /api/jobs/{id}/events` | 订阅工作台任务进度，使用 `Last-Event-ID` 续读 |
| `GET /api/database`、`GET /api/audit`、`GET /api/observations` | 查看持久化数据统计、审计记录和观测事件 |

`rust-runtime mcp` 提供 MCP stdio 工具发现和调用。工作台支持 UTF-8 文本、PDF、DOCX 和 PNG/JPEG/WebP/BMP 附件，并按会话隔离。PDF 最多提取前 60 页文本，可用 `AIOS_PDFTOTEXT_BIN` 指向受信任的可执行文件，缺省探测 `/usr/bin/pdftotext` 并支持内置解析。

## 工作流与恢复

```bash
target/release/rust-runtime run examples/workflow.json --state ./workflow-state
target/release/rust-runtime run examples/workflow.json --state ./workflow-state --resume
target/release/rust-runtime workflow-checkpoint purge ./workflow-state review

curl --fail http://127.0.0.1:8766/workflows/run \
  -H 'Content-Type: application/json' --data-binary @examples/dynamic-workflow.json
```

工作流支持静态与动态 DAG、输出契约、失败隔离和上下文访问控制。动态节点可用 `spawn_tasks` 声明，并用 `wire_into` 指定后继节点。HTTP 恢复请求使用顶层字段 `"resume": true`。已完成的结果会复用，无法安全重放的在途操作需要核对。记忆检索会更新访问历史，在途的记忆查询和 `memory.recall` 工具调用也需要核对。离线模型节点可显式指定 `"model":"mock-aios-core"` 并省略 `user_id` 以允许重放。使用供应商或省略模型名的在途节点会在恢复时标记为 `needs_reconciliation`。

检查点按节点写入状态变化，按顺序追加新事件。扩图及其节点和事件在同一笔事务提交。`workflow-checkpoint show` 仍返回 `nodes` 和 `events`。旧版检查点在恢复时逐个迁移。回退旧二进制时使用升级前的状态目录副本。

释放检查点前先停止使用该状态目录的运行时。`workflow-checkpoint purge` 同时释放该工作流持有的本地上下文，内容在最后一个持有方释放时删除。

`config` 可以设置并发槽位、每工作流或每 Agent 限额、资源容量和调度策略。支持 `fifo`、`drf` 和带老化机制的 `critical_path`，默认使用关键路径和四个槽位。同一服务的并发请求共享调度器，可用 `AIOS_WORKFLOW_SLOTS` 和 `AIOS_WORKFLOW_POLICY` 设置服务级策略。节点可用 `context_byte_budget` 限制每条直接依赖传入的字节数。

Python 调用方可将 `python` 加入 `PYTHONPATH`，使用 `rust_runtime` 的客户端和 `run_workflow`。Python 回调由调用方执行，Rust 负责调度和检查点。使用旧 SDK 导入路径时，将 `python/legacy` 放在 `python` 之前即可。

## Linux Worker 隔离

需要硬限制时，使用 cgroup v2，并确保用户 systemd 已获授 `cpu`、`memory` 和 `pids` 控制器。项目自带脚本创建临时 scope，并设置 `AIOS_CGROUP_ROOT`。

```bash
tools/run_delegated.sh target/release/rust-runtime serve 8766 --state ./state
tools/run_delegated.sh python3 -B tests/native_linux.py
```

已配置委派目录的部署也可直接传入 `AIOS_CGROUP_ROOT`。运行时为 Agent 和节点分别配置限额，保留 Worker 用量和回收记录。未配置委派目录时，调度器仍做资源准入记账。

常驻 Worker 加入对应 Agent 的 cgroup。更新 Agent 资源限额后，下一次常驻 Worker 请求会应用新限额。终止 Agent 会回收常驻 Worker、撤销邮箱凭证并丢弃该 Agent 的未确认来信。此前发往其他 Agent 的消息仍可接收。

## 导入旧状态

在停止旧服务写入后，将旧状态副本导入新的 Rust 状态目录。导入检查附件、ZIP、知识库和上下文摘要，分块迁移 UTF-8 工作区，校验通过后发布目标目录。单文件大小受 SQLite 限制。导入后单次普通 LSFS 写入仍限 512 KiB，已导入的大文件可读取和回滚。

```bash
target/release/rust-runtime import-python-state /path/to/state-copy ./imported-state
```

需要从旧工作流检查点继续运行时，使用原任务定义和队列策略，通过 Python SDK 提交恢复请求。无法验证签名、任务定义或执行凭据的检查点需要人工核对。

## 验证

```bash
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
python3 -B tests/smoke.py
python3 -B tests/checkpoint_incremental.py
python3 -B tests/workflow_context_purge.py
python3 -B tests/engineering_e2e.py
python3 -B tests/engineering_recovery_e2e.py
python3 -B tests/large_workspace_import.py
```

`tests/` 另含工作台、Agent 准入、IPC、模型传输、附件、恢复和 SDK 检查。浏览器测试需要 Playwright 与 Chromium。需要验证旧数据和接口兼容时，可将 `AIOS_REFERENCE_ROOT` 指向参考源码，额外运行 `tests/compare_python.py`、`tests/business_acceptance.py` 或 `tests/python_state_import.py`。
