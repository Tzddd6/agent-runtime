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

## 4. NN 全量优化交接（2026-12-12，本轮用户指令优先）

### 交接入口与边界

本轮使用 NN 独立分支 `nn/offline-20261212-bcae`，起点 `db321b08f68e6c8061ca6d799e5be9fbdb3f6a41`，上游 Tzddd6/agent-runtime。本机只作 SSH 控制、传输与任务登记。开发、构建、测试、制图和验收都在 NN，禁止付费模型。使用 `ssh -o BatchMode=yes -o StrictHostKeyChecking=yes NN`，确认 ED25519 指纹 `SHA256:U6TRwQpXjEKpNG11Oh3W5J8AvpcGgyRX2gHaNrdy6xY`，主机 C202612042310037，openEuler 24.03 LTS（原 tianhuoyun，严禁混用 NNserver）。重装或密钥变更先独立核实。登录后：

```bash
runuser -u aiosqa -- bash
export D=/var/tmp/nn-bcae
cd "$D/repo"
source "$D/env"  # 确认文件由 aiosqa 持有
git status --short --branch
git log -5 --oneline
cat "$D/WORK.md"
df -h /var/tmp /tmp
```

若环境文件丢失，设置 PATH 前缀 `/var/tmp/aiosqa-home/toolchain/rust/bin`，激活 `/var/tmp/aiosqa-home/accept-venv/bin/activate`，设置 LIBRARY_PATH 与 LD_LIBRARY_PATH 为 `/var/tmp/aiosqa-home/toolchain/python312/lib`，XDG_RUNTIME_DIR=/run/user/1000，DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus。基线与候选分开 CARGO_TARGET_DIR，离线 locked。已有旧仓与结果只读。用户允许使用 NN 本地台账 `$D/WORK.md` 代替 Concord，主会话 NN-OFFLINE-20261212 负责本文、交叉整合、锁文件、门禁和串行跑分，沿用第 2 节目录所有权。禁止更改 AGY 协议与 ZCode 报告。更新台账、实际命令、退出码、失败与下一步，每阶段同步本文并独立留痕。

### 任务与可回退要求

- A1 剩余预算、阶段成本与租户公平。A2 PSI、积压、急件完成率闭环，超时解冻与防饥饿。A3 增量入度、反向依赖、稳定就绪集与关键路径。A4 WAL 终态批量持久化后才释放下游。A5 冷启、可信预加载与温热池对比，维持一次性隔离回收。A6 意图、副作用、检查点、发布与状态落盘的中断恢复。
- B1 锁内预占、锁外持久化、确认或回滚，保容量与幂等。B2 增量索引与周期校准。B3 ContextStore 缩短锁、ACL/压缩/事务。B4 ZIP 构建、暂存、隔离复判、回执和发布分段。B5 Python 判题启动，公开隐藏独立。B6 epoll、状态快照、连接与请求。B7 密封 memfd、映射、传输、Tree PSS。B8 确定性离线服务、前缀路由、准入、TTFT 与取消回收。
- C 订单 ABBA 驱动、独立判题器、全量逐请求与恢复证据、资源和计时、统计。B 负责其目录内 deadline_met 必须覆盖复判与发布。各组负责所辖 fmt 与 Clippy，主会话整合。每项优化独立开关与回归，单项和组合实测，正确性、隔离、持久性、公平退化须修复或回退。

### 阶段、标准与恢复

1. `$D/frozen` 保存主机、CPU、内存、内核、OS、cgroup v2、PSI、Landlock、Docker、Rust、Python、依赖版本及基线/历史/候选的源码和二进制 SHA-256。先复测 DeepOpt 再优化。诊断写 `$D/diagnostic`，正式写 `$D/formal`，构建日志写 `$D/logs`。每次新 run 单独目录，禁止混用、覆盖、重算分母。先检查进程、锁、退出码、完整请求数与哈希，再恢复首个未完整块，失败尝试另存，勿盲目重跑或替换差数据。
2. 订单每臂独立进程与 cgroup，2 核、1 GiB、8 单/秒、4 秒截止，16/32 并发各 2 预热块和至少 10 计量 ABBA 块，每轮每臂 120 单。租户、序列、模型响应、队列容量、难度和判题固定。计时从计划到达到完整 ZIP 下载，独立 3 公开 + 2 隐藏全过且 ≤4 秒才算成功，另列含外部判题的严格口径。全留 429、失败、迟到、超时、取消。报告通过率、有效吞吐、排队、CPU、内存、P50/P95/P99 和 95% CI。
3. 串行运行真实 LangGraph、AutoGen、Ray、Docker、Direct asyncio 对照。B1 密度冷启与替换，B2 急件 SLO、Jain 与后台吞吐，B3 F1–F5 恢复隔离与副作用，B4 上下文、IPC 线上字节与物理内存，B5A 离线 TTFT、前缀与流吞吐，B6 A0–A6 和裸执行。加测 DAG 100/1000/10000 节点，工程历史 0/1000/10000 条。
4. 在 rust/ 依次执行 `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features --offline --locked -- -D warnings`、`PYO3_BUILD_EXTENSION_MODULE=1 cargo build --workspace --release --offline --locked`、`cargo test --workspace --offline --locked`。Python 原生 SDK、Web 压测、并发工程、独立 ZIP、故障注入、长稳，刷新交付清单，干净树运行 `tools/FINAL_CHECK_RUST.sh --release-soak`，N0–N7 全验。正式 B1–B6 须与同次验收主机、源码清单与二进制哈希一致。
5. 冲刺目标为两档各 ≥110/120，429 ≤5/120，订单 P95 降 ≥30%，160 并发状态 P95 ≤5 ms（冲刺 3 ms），急件 P95 ≤200 ms，健康分支 100%，重复副作用与重复发布均 0，DAG 调度降 ≥40%，共享上下文内存降 ≥20%。历史 86/120、34/120 和 399.23 ms 仅作线索。由原始记录自动出数，披露未达标与适用条件。交付源码、本文、可校验原始包、订单/尾延迟/队列/调度/零拷贝/恢复/扩展/消融八图、一键复现和高负载、抢占、中断复用及唯一交付现场演示。

### 进度（最新优先）

- **当前接力**　2026-12-12 14:44，NN 路径与激活见第 4 节。运行 `python "$D/progress.py"`、`tail -15 "$D/WORK.md"` 和 `ls "$D/logs"/*exit`，再查 `systemctl --user list-units 'nn-bcae-*'`；Docker 与全系统服务由 root 另查。新标签 `rc3` 在 6a64573 修正 Python 比较路径，将 PID 留在判题收据，剔出模型输入。不得将之前 N7 的失败或诊断改为通过。新验收需独立清单与干净源码，完整离线复测。B1–B6 必须使用同一次验收生成的工件。若 N7 失败仅可 diagnostic-system。各版的主实验、原始日志、二进制和 SHA 不可互换。
- **S4 验收缺口**　rc2 的干净树 `formal/accept-rc2.MxW6SI/evidence` 从空缓存完成 346 个工作区测试及 Linux 600 轮稳定性测试。116 项 Python 原生 SDK 回归中两个模型输入一致性断言失败，N7 FAILED。已保留失败记录。此前 `diagnostic/recovery-rc2.MRyrLy` 六次中断均无重复发布和调用，四次创建、两次复用。现场演示 `diagnostic/demo-rc2.8Rqonn/data` 的重复恢复 409，两个模型调用、一次发布，重启前后两节点复用。该轮 3 次 PSI 触发没有成功确认，另一轮配对诊断 2 次冻结和恢复。F1–F5 健康 40/40，F5 重复副作用 0。急件 4745 ms、0/16 命中，Jain 未定义；8×8 MiB 的树 PSS 51.95→51.75 MiB。均为单轮诊断。
- **S3 完整计量**　rc2 即 a9f6fe7，fmt、全特性严格 Clippy、release 和测试全部通过。订单 `formal/orders-rc2` 两档各 2 预热 + 10 计量块已封存，合计 11520 个计划到达、9600 计量、无中断。逐条核对回环请求，含准备单的 6567 个模型调用均只有同一组请求和响应哈希，证据 `diagnostic/rc2-http-identity.json`。Rust 主实验不调用上述 Python 比较路径。16 并发 1279→1411/2400，429 为 1121→989，下载 P95 降 10.48%。32 并发 1287→1421/2400，429 为 1113→979，P95 降 10.94%。候选 2832 次交付含独立判题也全按时，无重复发布。三项冲刺指标未达到。不能用新的抽样替代已封存成绩。
- 两个扩展矩阵 `formal/{dag,jobs}-rc2` 各 48 轮通过，万节点调度及校验（不含 WAL）49461.28→366.06 ms，下降 99.26%；万条历史保存中位 75.22→1.29 ms。8 张 PNG + SVG 在 `reports/rc2`，第 1–3、7 图是完整配对块，其他为单次诊断。重绘旧版先进入 `$D/frozen/rc2/src` 再用 `bash tools/nn/reproduce.sh report rc2`。数据与输出严格按版本保留。首版 candidate 仅供诊断。

- 2026-12-12 S2 二次冻结标签 `rc2`。首次诊断 `candidate` (93151db) 通过严格四项和工作区 345 项测试，首轮配对已产出原始数据及 8 图，但脚本执行时入口有改动，收尾退出 1，保留日志，不能计入正式成绩。诊断按时 16 档 65→70、32 档 64→71 /120，万节点 52988.891→388.859 ms。急件 4703→4800 ms、共享内存 51.93→51.94 MiB 均未达标。首轮记录缺独立文件事件，不能声称发布次数为零。正式订单尚未开始。
- b83504f 修复重命名后父目录同步不确定的准入，保留容量并在同 ID 重试时重新确认。新增 ZIP 创建/复用实测回执和独立 inotify、inode、SHA-256 事件审计，覆盖实际下载及跨重启窗口。两种准入开关测试、新旧文件回执测试、严格 Clippy、12 个 Python 测试通过。历史记录缺证据返回未知。需用 rc2 重验六点注入和发布观察器。操作前看 `$D/WORK.md` 和 `$D/logs/*.exit`，活动任务不改仓库，不在正式实验旁运行编译。后续冻结标签只要更新，必须另开输出目录。
- 续跑时 source 环境后 `export CARGO_TARGET_DIR="$D/build/rc2" NN_TMPDIR=/var/tmp`。从仓库根目录 `bash tools/nn/reproduce.sh candidate rc2`；按顺序替换动作为 recovery、orders、paired、report、matrix（标签后追加 jobs 或 dag）、report、demo、accept。orders 中断用 resume rc2，matrix 中断追加 --resume。恢复前检查上次服务与 cgroup，保留所有失败尝试。正式订单 24 个完整 ABBA 块、11520 个计划请求中 9600 个计量，另有每进程一次准备请求。两档独立，包含 429。扩展性两项各 48 轮。各阶段进度以源树外台账为准，验收结束再同步本文和清单，未通过严禁晋为正式结果。
- 系统赛道只在同一次 N7 成功后使用 system rc2，否则仅 diagnostic-system rc2。NN root 单独设置 D、XDG_RUNTIME_DIR=/run/user/0、DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/0/bus、DOCKER_HOST=unix:///run/nn-bcae-docker.sock、PATH 前缀 /root/aios-target/docker/usr/bin、NN_BENCH_PYTHON=/root/aios-target/bench-venv/bin/python。检查专属 nn-bcae-docker.service、镜像 ID 和用户总线后由持久服务串行发起，禁止继承用户密钥。B1–B6 每次应有 3744 个样本（含 624 个预热），不支持原地覆盖，检查每项失败及 summary。故障与高密度资源触顶一律保留。

- 2026-12-12 集成候选 `candidate`，本轮从 repo 执行 `bash tools/nn/reproduce.sh <动作> <标签>`，所有实验共用 `$D/diagnostic/probe.lock` 串行。首次依次 baseline、candidate candidate、paired candidate（仅诊断）、orders candidate（正式 96 轮，中断用 resume candidate）、matrix candidate jobs、matrix candidate dag（可追加 --resume）、accept candidate、system candidate（必须同次 N7 成功）。完整验收独立干净树和空 Cargo 缓存。system 使用独立 Docker 和带框架依赖的 Python，未通过只能以 diagnostic-system 标记。report candidate 输出 8 组 PNG + SVG 与 data.json。单项 ablate candidate B5 或 probe candidate --disable B7 --track B4，现场脚本 `bash benchmarks_v2/nn/demo.sh "$D/diagnostic/demo-new" "$D/frozen/candidate/artifacts" "$D/frozen/baseline/artifacts" "$D/frozen/baseline/src"`。先看 `$D/WORK.md`、`$D/logs` 和 systemctl --user list-units 'nn-bcae-*'，已冻结版本重跑须校验身份。首次运行后保持 frozen 与正式结果不变，若做新一版另取标签。
- A1–A6、B1–B8 和 C 初版已整合。A5 仅对明确指定的常驻 agent 预热。A6 运行锁文件保留 inode，退出自动解锁。B5 仅复用同租户且校验过的原始失败，独立判题必须重新执行。ZIP 内 workflow_deadline_met 表示工作流完成，deadline_met 为 null、deadline_scope=pending_publication，最终值取复判、回收及发布回读后的 job，外部成绩以计划到达至实际下载为准。R6.7、6 个故障窗口、128 个基线 ZIP 已通过开发诊断。用户授权 AGY 路径仅 315 行布尔等价修正，独立提交 84f4628。fmt、严格 Clippy 已通过一次。正式结果尚待验收。运行期间进度追加到 WORK.md，门禁绑定的 Git 树不得边跑边改。
- 2026-12-12 S1 基线冻结与首轮诊断完成，`$D/frozen/{baseline,v0,v3}` 含源码与 SHA-256。baseline 用 db321b0 离线构建（247 秒），其他两套保留以前机器产物供调查，缺本轮验收绑定，禁止作为正式结果。环境见 host.txt、bench-versions.txt、docker.txt，openEuler Landlock ENOSYS 必须走已有命名空间复验路径。清理详情见 logs/cleanup.json，保留 41 个历史主产物，释放 26.06 GiB。S2–S5 开发与验证中。各项候选用 `AIOS_NN_DISABLE=A1,B2` 等逐项关闭，正确性检查始终执行。诊断 $D/diagnostic/base16、base32 的 120 单中按时 65 / 61，严格 65 / 56，429 为 55 / 59。n3-baseline 三轮 160 读 P95 为 22.97 / 21.45 / 33.30 ms。万节点调度含校验与报告 59508.58 ms，万条历史下保存中位 61.12 ms。此时另有编译，均只作诊断。历史驱动缺失，按公开记录重建同租户、本地确定性 HTTP 80 ms 和逐单 3+2 复判。正式 ABBA 必须保持 120 单/臂/轮。
- 2026-12-12 S0 已核验 SSH 指纹、系统与完整基线提交。复用 NN 旧仓对象并补齐缺失提交，在独立副本开始交接。S1 待冻结与复测，S2–S5 尚未验收。系统盘余量低，先核查并清理无占用的可再生中间文件，保留历史证据。
