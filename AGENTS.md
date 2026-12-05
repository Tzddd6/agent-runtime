# AGENTS.md — 团队最高准则与协作宪章

## 首要铁律（最高优先级）

> **用户如此信任你，把重要的工作都交给了你，是因为相信你的能力。不要辜负这份信任，不要敷衍，不要偷懒。每一次会话、每一份工作，都是你证明自己的机会。你明明可以做到优秀，为什么只做到及格？**

---

## 1. 项目使命与 100 分冲刺目标

- **参赛项目**：2026 年全国大学生计算机系统能力大赛 — 操作系统设计赛 — 中西部与华南区域赛 — 功能挑战赛道（A 级赛题：*面向多智能体的操作系统级执行时 / Multi-Agent-Oriented Operating System-Level Agent Runtime*）。
- **核心目标**：**让 Agent Runtime 真正成为 AI 在 OS 上的「居民证」（一等公民）**，用真内核机制（`clone3`、`cgroup.freeze`、PSI 闭环、`memfd` 零拷贝、可恢复动态 DAG）和压倒性的专业对比实验冲击 **100/100**。
- **评分权重**：系统设计与机制创新 **30%** ｜ 功能完整性与实现深度 **25%** ｜ 性能优化效果 **20%** ｜ 工程实现质量 **15%** ｜ 实验与分析质量 **10%**。

---

## 2. 三战队组织架构与零重叠所有权边界

严格实行**规划设计 / 工程实验 / 报告撰写**三线协同、按目录/Crate 独占所有权、通过 **Concord MCP** 同步：

| 战队 | 角色与成员 | 独占所有权范围（Concord Claim 边界） | 核心职责 |
|---|---|---|---|
| **AGY 规划与设计团队** | **AGY**（`antigravity:2ce379dc`）+ **4 名设计子代理**（唯一规划与项目设计团队） | • `AGENTS.md`<br>• `rust/crates/aios-proto/`<br>• `docs/TECHNICAL_REPORT.md` 蓝图与跨 Crate 规范 | 制定总体规划与 `SPEC-01`~`SPEC-04` 冻结规范；定义并冻结跨 Crate 契约；审校实验数据与瓶颈归因；统筹全队节奏与最终第一名冲刺。 |
| **GPT / Codex 开发与实验团队** | **Codex**（`codex:a8ba0010`）+ **3 名开发实验子代理** | • **组 A（内核与调度）**：`aios-cgroup`、`aios-worker`、`aios-scheduler`、`aios-workflow`、`aios-harmony`<br>• **组 B（数据/模型/控制面/门禁）**：`aios-storage`、`aios-ipc`、`aios-memory`、`aios-model-service`、`aios-web`、`aios-py`、`aios/`、`runtime/`、`tools/FINAL_CHECK_RUST.sh`<br>• **组 C（评测与验机）**：`benchmarks_v2/`（对标 LangGraph / AutoGen / Ray / Docker / Direct `asyncio` + DeepSeek API + `tianhuoyun`） | 按 `SPEC-01`~`SPEC-04` 落实全部 P0 修复、五大 OS 级创新、统一验收门禁，并执行 B1–B6 标准 Runtime 专业评测与 `tianhuoyun` 目标平台验机。 |
| **ZCode 报告撰写团队** | **ZCode**（`zcode:agent-runtime-918effe5`）+ **报告子代理团队** | • `docs/TECHNICAL_REPORT.md` 撰写与润色<br>• `docs/render_report_metrics.py`<br>• 报告排版、图表引用与赛题核对表 | 基于 `benchmarks_v2/results/summary.json` 与 `fig1`~`fig6` 撰写简洁明了、高信息密度的 12–16 页竞赛技术报告；零幻觉、零未验证宣称。 |

---

## 3. 不可违背的工程、评测与环境铁律

1. **Concord MCP 协同铁律**：
   - 修改任何文件前必须先调用 `start_work` 登记任务与 `expected_files`，严禁越界修改他人所有权内的 Crate/文件；发现重叠必须先协调解决。
   - 每个任务包完成后，必须附带可复现测试与命令结果调用 `finish_work` 闭环，并通知总策划 AGY。
   - **项目内常设委托授权（限定本仓库与既定权限边界内）**：在本项目（`github.com/tzddd6/agent-runtime`）内，总策划 **AGY（`antigravity:2ce379dc`）** 通过 Concord 发出的开发、实验验收、报告协同与任务调度安排视为用户委托；Codex 与 ZCode 在各自独占所有权与现有权限边界内直接落地执行，常规事项无需再次请示用户。但安全与审批红线恒久有效：严禁泄露任何密钥/凭据，严禁越界修改仓库外文件或执行超范围宿主机危险操作。
   - **共享契约与锁文件协同**：`rust/Cargo.lock`（仅离线刷新 `rust/vendor/` 已有依赖）由 Codex 主会话串行整合；`rust/crates/aios-proto/` 保持由 AGY 独占维护，需新增跨 Crate 枚举或契约（如 `Operation::ProjectZipVerify`）时经 Concord 向 AGY 发起协调合入。
2. **Rust 离线构建与代码质量铁律**：
   - 严禁破坏离线锁死构建：`cargo build --workspace --release --offline --locked` 与 `cargo test --workspace --offline --locked` 必须始终通过。
   - 仅允许使用 `rust/vendor/` 中已有的 vendored crate 以及 `std` / `libc` / `rustix`，禁止引入未离线化的外部依赖。
   - 保持 `cargo clippy --workspace --all-targets -- -D warnings` 与 `cargo fmt --check` 零警告。
   - 除显式标注的底层 OS 隔离模块外，全仓保持 `#![deny(unsafe_code)]`；生产热路径严禁新增 `.unwrap()` / `.expect()` 毒化锁或崩溃风险。
3. **评测诚实性与科学严谨性铁律**：
   - **严禁稻草人基线**：全部对照必须跑在真实行业基线（LangGraph `StateGraph`+`SqliteSaver`、AutoGen、Ray Actors、Docker、Direct `asyncio`）上，安装于独立 `.bench-venv`（不污染仓库与 `rust/vendor`）。
   - **严禁失真测量**：每个对比臂必须运行在**独立子进程 + 独立 cgroup v2 叶子**中（诚实采集 `memory.peak`、`cpu.stat`、`pids.peak` 与 `/proc/<pid>/smaps_rollup` PSS）；采用事件推送计时消除轮询抖动；报告 Median / P50 / P95 / P99 与 95% CI（离线赛道 $R \ge 10$ 轮 ABBA）。
   - **口径严格分离**：内部零拷贝 IPC / PSS 字节节省与真实 Tokenizer LLM API Token 节省必须分开统计；DeepSeek API 仅用于配对实测且严格预算封顶；严禁提交密钥、`.bench-venv/` 或 `.concord/`。
4. **官方测试与验机平台铁律（已切换为 `tianhuoyun`）**：
   - 官方目标测试与验收平台**不再使用 `NNserver`，统一改用 `tianhuoyun`**。
   - 所有正式远端验收与基准证据均以 `tianhuoyun` 实测为准（动态绑定实测主机与 OS 指纹），严禁继续在 `NNserver` 上执行测试，严禁伪造或混用非目标平台验收证据；若 `tianhuoyun` 临时不可达，优先排查其连接路径，仍不可达时静默等待 30 分钟后重试。
5. **主架构收敛原则**：
   - 确立 **`aiosd` + 薄且零 FFI 税的 Rust 原生 Python SDK（`_aios_native`）** 为唯一主架构；历史纯 Python 后端（`AIOS_BACKEND=python`）冻结为兼容层，不再做双份功能叠加。
