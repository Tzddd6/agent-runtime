# Agent Runtime（VIEG）：面向多智能体的操作系统级执行时 — 项目报告

> **一句话看懂这个项目**：LangGraph、CrewAI 等主流多智能体框架只管**应用层的流程图怎么画**；而 **Agent Runtime（VIEG）** 用 Rust 在 openEuler 上把**任务依赖、进程沙箱、崩溃不重发、改代码不重跑全套、零拷贝共享上下文、预算调度**直接做成**操作系统级运行时原语**。业务代码不需要自己拼几十上百行锁、幂等表或外挂限流器，运行时一次兜底。

---

## 一、为什么多智能体需要“OS 级执行时”？

当多个智能体一起修代码、调用大模型、读写文件并对外发布成果时，纯应用层框架很快会遇到五个真实工程难题：

1. **进程被强杀（`SIGKILL`/断电）后外部动作重做**：工作流刚把 ZIP 写出或调完外部发布接口、状态还没来得及存盘就崩了，重启后图框架会把这一步再跑一遍，导致**物理双写 / 重复发布**。
2. **只改了一个模块，却重跑整套流程**：上游动态派生了多个修补节点，第二轮只改了其中 1 个文件，普通框架缺乏运行时“节点输入-代码-环境-版本契约”校验缓存，往往全部重叫一遍大模型。
3. **上下文越滚越大，多进程重复拷贝**：下游评审节点把上游所有冗长推理原文一股脑塞进 prompt；同时多读者进程各自拷贝大块上下文，物理内存成倍暴涨。
4. **“队头阻塞”挤死高价值任务**：在 `2 vCPU / 1 GiB` + 有限 API 调用额度下，FIFO 会把前面慢重任务先放行占满额度，导致后面的紧急任务直接超时淘汰。
5. **模型生成代码的沙箱默认不设防**：普通 Python `subprocess` 直接继承宿主文件系统与外网访问能力，一旦模型输出越权读写或联网代码就会失控。

---

## 二、Agent Runtime（VIEG）是怎么工作的？

```mermaid
flowchart LR
    App["多 Agent 应用 / DAG 请求"] --> Sched["Joint 2.0 联合准入调度器<br/>(CPU + 内存 + 调用额度 + 截止期)"]
    Sched --> Engine["VIEG 增量图引擎 (SQLite WAL)<br/>AEO: tenant / epoch / context_root / side_effect_key"]
    Engine -->|命中同构键 & epoch 有效| VEC["持久 VecStore + 独立重校验<br/>跳过 LLM 零预热复用"]
    Engine -->|需要执行| Budget["BudgetView 上下文视图 + memfd<br/>摘要上游回执 / 零拷贝 fd 传递"]
    Budget --> Worker["隔离执行 Worker<br/>(--sandbox-exec / namespace+seccomp / cgroup)"]
    Worker -->|外部发布前| Ledger["SideEffectLedger 副作用账本<br/>Proceed / AlreadyCommitted / RequireManual"]
    Worker -. 进程崩溃后重启 .-> Reconcile["AttachRunning 自治接管<br/>(.result.json 原子回执 + pidfd)"]
```

用人话总结这 5 个核心机制：

1. **断电强杀不重发（`SideEffectLedger` + `AttachRunning`）**：外部发布先在运行时账本登记，崩前正在跑的可持久化子进程由重启后的 `aiosd` 通过 `pidfd` 与原子 `.result.json` 自动接管收尾，物理外部写入严格单次；真正处于不可判定边界的情况诚实标注 `RequireManual` 交人工裁决，绝不赌运气重跑。
2. **改一处不重跑全家（`self_contained_key` + `VecStore` + `epoch`）**：Rust 引擎把动态派生的修复节点与静态任务统一映射到不依赖临时执行序号的稳定契约键上；没改过的模块在下一轮**零隐藏预热**直接命中 VEC 复用，只要策略/版本调用 `revoke-epoch` 升代，旧缓存会被持久账本严格拦截重算。
3. **只喂关键摘要 + 共享内存零拷贝（`BudgetView` + `memfd`）**：`render_upstream_context` 自动把上游 LLM 长回执压缩成结构化摘要并按字节预算（如 `1024 B`）截断；多进程读者通过 `aios-ipc` 传递密封 `memfd` 句柄共享同一份只读物理页，并在 `revoke-lease` 时立刻终止关联读者进程。
4. **防队头阻塞的联合调度（`Joint 2.0`）**：调度器同时看未来一段窗口里的 CPU、内存、模型调用次数与截止期，优先让短急且不饿死长包的组合先完成。
5. **默认关进 OS 沙箱（`aios-worker --sandbox-exec`）**：默认封堵工作区外读写与 TCP 出网，不靠应用开发者手动包裹每条子进程命令。

---

## 三、三大可独立复现的实测成绩单

以下所有成绩单均先提交预注册清单并打 git tag，运行于实机受限环境（NN 主机 `openEuler 24.03 LTS`，`CPUQuota=200% MemoryMax=1G`），原始日志与校验脚本均留在仓库中可一键离线复算。

### 成绩单 1：公平对照官方 LangGraph（`v4.4-arch-prereg`，真实 `deepseek-flash`）

三套系统（官方默认 **LangGraph-stock**、人工加固组合基线 **LangGraph-hardened**、**VIEG**）使用完全相同的模型参数（`deepseek-flash`, `temperature=0`, `reasoning_effort=low`）、同一持久化同步 checkpoint（`langgraph==1.3.3` + `SqliteSaver durability="sync"`）、同一双仓库任务流与同一 cgroup 包络。详情见 [CLASSIC_ARCH_COMPARISON.md](docs/CLASSIC_ARCH_COMPARISON.md)。

**A. 真实多文件双仓库端到端修复（`order_service` + `inventory_ledger` × 3 阶段 = 6 阶段，零隐藏预热）**：

| 实测指标 | LangGraph-stock | LangGraph-hardened（人工拼装基线） | **VIEG（原生运行时）** | 说明 |
| --- | --- | --- | --- | --- |
| 6 阶段单测 & ZIP 独立复验 | `6 / 6`（重试 `5` 次） | `6 / 6`（重试 `4` 次） | **`6 / 6`（`0` 次重试）** | 一次收敛 |
| 总大模型调用次数 | `29` 次 | `26` 次 | **`22` 次** | 比 Hardened 少 `15.4%`、比 Stock 少 `24.1%` |
| 总 Token（Prompt / Total） | `16,756 / 44,119` | `14,201 / 36,353` | **`13,679 / 32,657`** | 比 Hardened 省 `10.2%`、比 Stock 省 `26.0%` |
| `/user/balance` 实测结算费用 | `0.12 CNY` | `0.10 CNY` | **`0.08 CNY`** | 真金白银账单扣费低 `20%–33%` |
| 跨阶段零预热原生 VEC 复用 | `0`（无机制） | `0`（无机制） | **`4` 次命中** | Stage 2 单阶段缩至 **`5.01s / 7.47s`** |
| Stage 2 + Stage 3 演化总耗时 | `69.35 s` | `43.63 s` | **`33.11 s`** | 增量/重验快 `24.1%`（vs Hardened）/ `52.3%`（vs Stock） |
| 持久 `epoch` 陈旧缓存拦截 | `0`（无机制） | `0`（无机制） | **`10` 次拦截** | Stage 3 升代后旧结果 `0` 泄露 |
| 默认路径沙箱越权违例 | `3 / 3` 失守 | `0`（外挂 `aios-worker`） | **`0`（原生内置）** | Stock 可越权读写+外联 TCP |
| 额外应用层防重/隔离胶水代码 | `0` 行（不防重/不隔离） | `80` 行自拼代码 | **`0` 行** | 能力全部沉在运行时 |

**B. 真实内核 `SIGKILL` 崩溃恢复与同刻资源竞争实测**：
- **`C2` 关键断点（外部写入已完成、工作流未提交时被 `SIGKILL`）**：`LangGraph-stock` **`3/3` 全部双写重复发布**（`duplicate_publishes = 3`）；`VIEG` **`3/3` 自治接管、严格单写 `0` 重复**，且 `C2` 恢复 P95 为 **`1,283.29 ms`**（比 Stock `3,300.92 ms` 和 Hardened `3,028.49 ms` 快 **2.4×–2.6×**）；`C1_attach_running` 恢复 P95 为 **`1,131.79 ms`**（比基线 `5,954.27 / 5,696.28 ms` 快 **5.0×–5.3×**）。
- **同刻竞争批量准入（`arrival_ms = 0`）**：`joint2` 自动把高价值短急单优先推进、`heavy` 后置，实现 **`4 / 4` 按时交付（Jain `0.80`）**；`fifo` 因队头阻塞先放行 `heavy` 直接饿死 `2` 个紧急单（仅 **`2 / 4` 按时、Jain `0.40`**，两者异常失败均为 `0`）。
- **零勘误冻结审计**：运行未修改的 [verify_v4_2_arch.py](tools/verify_v4_2_arch.py) 对全部原始日志重算核验，输出 **`"passed": true, "failures": []`**（[audit_report_v4_4.json](docs/data/v4_2_arch_comparison/audit_report_v4_4.json)）。

---

### 成绩单 2：大规模端到端省本与跨重启验证（`v3.7-prereg`，真实 `deepseek-flash`）

在同样受限的 NN 环境中运行更大规模的真实多任务流水线，并通过 [verify_v3_evidence.py](tools/verify_v3_evidence.py) 重算审计（[audit_report_v3.json](docs/data/v3_formal/audit_report_v3.json)，`"passed": true`）：

- **4 仓库多角色自动修复（`repo_repair_app`）**：`order_service`、`inventory_ledger`、`rate_gateway`、`invoice_engine` 共 `12/12` 阶段全部通过公开/隐藏单测及 ZIP 解包复验（`79/79` `HTTP 200`）；动态派生 `12` 个修补节点，Stage 2 复用 **`12/12`**，Stage 3 真实持久拦截 **`20` 次**陈旧缓存。
- **128 任务 × 3 阶段跨中场重启长测（`Suite 1A`）**：中场真实重启 `aiosd` 后，实测费用 **`3.63 → 0.95 CNY`（`-73.83%`, `0.2617×`）**，调用降 **`53.69%`**，总 Token 降 **`85.29%`**，单次调用 Prompt 净压缩 **`71.96%`**，跨重启持久 VEC 重校验 **`2,351 / 2,351`（失败 `0`）**，嵌入式 IPC `1,537 / 1,537`（`P95 = 3.056 ms`）。
- **32 任务多模块代码修复（`Suite 1B`）**：实测费用 **`0.25 → 0.11 CNY`（`0.44×`）**，调用降 **`27.78%`**，总 Token 降 **`70.37%`**，真实触发持久 `vec_stale_rejections = 32`。

---

### 成绩单 3：底层 OS 极限压测与跨主机独立复现（`v2.3-prereg`，NN openEuler + Ubuntu `host2_repro`）

经过先于实验冻结的 `v2.3-prereg` 双轮反序对照（`repeat1` / `repeat2`）与第二台 Ubuntu 主机复现（[audit_report_v2.json](docs/data/v2_formal/audit_report_v2.json)、[audit_report_host2.json](docs/data/v2_formal/audit_report_host2.json)）：

- **32 读者共享上下文物理内存**：`sealed` 零拷贝整树 PSS 在 NN 上从原生 Rust 拷贝 **`428.48 / 428.44 MiB`** 降至 **`52.68 / 52.64 MiB`（`-87.7%`, `~8.1×`）**，在 Ubuntu 第二主机降至 **`57.97 vs 433.86 MiB`（`-86.64%`, `7.49×`）**。
- **千次真实崩溃恢复**：`1,087` 次真实故障注入恢复率 **100%**（`480/480` 已提交节点复用），OS CPU 降 **`39.05%–41.31%`**（Ubuntu **`-48.78%`**）；`24` 组真模型 `SIGKILL` 后调用减少 **`73.96%–75.00%`**、Token 减少 **`87.36%–87.71%`**。
- **8 策略同信息调度（`576` 包）**：`joint2` 总按时交付 **`220 / 576`（8 策略第 1）**、迟到 `-75%`、Jain **`0.9352`** 且 **`zero_long_batches = 0`**；冻结轨迹回放消融（`Suite 4B`）按时提高 **`+85.16%–+87.36%`**、成本降 **`74.51%–74.70%`**。
- **隔离安全探针**：`200` 结构化 + `100` 随机模糊探针 = **`300 / 300` 拒绝**、`0` 逃逸，沙箱开销 NN `CI` 跨零（`-0.28% / +0.24%`）、Ubuntu `+6.65%`。

---

## 四、诚实披露：已知边界与负面结果

为了保证结论可经受同行或评委核查，以下边界在文档与审计报告中全部原样保留，不做美化掩盖：

1. **单维度纯调用瓶颈的负面结果**：在 V2 Suite 4A 仅以 API 调用次数为唯一紧瓶颈时，纯短作业贪心策略 `fewest`（`62 / 192`）的按时包数高于 `joint2`（`60 / 192`），但代价是出现 `6` 个长包零完成饥饿批次，而 `joint2` 始终保持 `zero_long_batches = 0`。
2. **冷启动首轮阶段时延**：`Exp2` Stage 1 冷启动单一最高阶段 `P95` 上，VIEG（`15,632 ms`）与精简后的 `LangGraph-hardened`（`15,053 ms`）持平；VIEG 的显著延迟优势集中在**后续增量演化（Stage 2/3）与崩溃快速接管恢复**。
3. **非持久化模糊窗口需人工确认**：`Exp1 C1_uncertain` 中，非持久化调用若在外部可见前崩溃且无原子结果回执，`VIEG` 会保守升级 **`RequireManual`（`3/3`）**，防止“猜测重放”破坏至多一次语义。
4. **实验规模与统计边界**：`v4.4 Exp2` 双仓库 E2E 为 `reps = 1`（`6` 阶段），`Exp1 vieg C2 rep 1` 在注入 `SIGKILL` 前因模型单测未全过导致端到端 `recovered_ok = 2/3`（崩溃恢复本身 `runtime_recovered = 3/3` 且物理单写 `0` 重复）；外部安全探针属于自研探针集（`300/300` 拒绝），不等同于第三方红队全域渗透证明；受管外部副作用的去重保障覆盖已纳入 `SideEffectLedger` 注册的发布操作，而非任意不可观测的第三方远程服务。

---

## 五、5 分钟本地验真与快速上手

无需任何外部 API Key，在干净检出目录即可完成全部离线校验、单测和控制台演示：

```bash
# 1. 核验工作区文件指纹（确保零篡改）
sha256sum -c --quiet FILES.sha256

# 2. 运行未修改的 v4.4 零勘误冻结审计（重算所有 JSONL 原始回执与账单）
python3 tools/verify_v4_2_arch.py \
  --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch \
  --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json \
  --skip-binary-files

# 3. 离线复算 7 张调度/内存/共享基准 CSV 表
python3 -B tools/check_results.py

# 4. 运行全量 Rust 与 Python 门禁测试
(cd rust && RUSTFLAGS="-D warnings" cargo test --workspace --offline --locked)
pytest tests tools/live tools/nn -q

# 5. 启动本地工程修复控制台离线演示
export CARGO_TARGET_DIR="$PWD/rust/target"
(cd rust && cargo build --release --offline --locked \
  -p aios-web --bin aiosd -p aios-worker --bin aios-worker --bin aios-worker-v3 \
  -p aios-model-service --bin aios-model-service -p aios-cgroup --bin aios-psi-preempt)
AIOS_ENGINEERING_PYTHON="$(command -v python3)" AIOS_ENGINEERING_ROOT="$PWD" \
  AIOS_ENGINEERING_ONLINE=0 AIOS_OFFLINE_CHAT=1 \
  ./rust/target/release/aiosd --port 18892 --data-dir "$(mktemp -d)"
```

---

## 六、清理后的仓库结构一览

| 目录 / 文件 | 用途 |
| --- | --- |
| [rust/](rust) | 核心 Rust 运行时工作区：`aiosd`、`aios-workflow`（AEO/DAG/AttachRunning）、`aios-storage`（VecStore/SideEffectLedger/memfd）、`aios-scheduler`（Joint 2.0/DRF/EDF）、`aios-worker`（sandbox）、`aios-cgroup`、`aios-ipc` |
| [aios/apps/](aios/apps/repo_repair_app.py) | 多文件多智能体软件修复端到端应用与仓库夹具（`order_service` 等 4 仓库 × 3 阶段） |
| [baselines/langgraph/](baselines/langgraph/graph_runner.py) | 版本锁定的官方 `langgraph==1.3.3` + `SqliteSaver(durability="sync")` 对照基线（Stock & Hardened） |
| [tools/](tools) | 实验执行器、离线复算器（`check_results.py`）与冻结审计器（`verify_v4_2_arch.py` / `verify_v3_evidence.py` / `verify_v2_evidence.py`） |
| [docs/data/v4_2_arch_comparison/](docs/data/v4_2_arch_comparison/audit_report_v4_4.json) | `v4.4-arch-prereg` 预注册、原始回执、构建哈希与零勘误审计报告 |
| [docs/data/v3_formal/](docs/data/v3_formal/audit_report_v3.json) · [docs/data/v2_formal/](docs/data/v2_formal/audit_report_v2.json) | `v3.7` 实时全量验证与 `v2.3` 跨主机反序正式实验原始数据包 |
| [CLASSIC_ARCH_COMPARISON.md](docs/CLASSIC_ARCH_COMPARISON.md) · [IMPACT.md](docs/IMPACT.md) · [TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md) | 详尽对照评估、分项实验分析与技术实现细节 |
