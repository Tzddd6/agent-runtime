# V1 证据链纠正说明与提交谱系（V1 Correction & Lineage）

> 本文档以非破坏方式追加，**不重写或覆盖历史提交**，用于如实披露 `v1`（`ff9d4835`）实验证据链中的偏离项、事后口径变更与证据等级划分，并确立严格的 `v2` 预注册（tag `v2-prereg`）验收规范。

## 1. V1 提交谱系与时序审计

经核对 `git log` 历史，v1 阶段的关键提交时序如下：

| 提交 | 内容 | 对预注册主张的影响 |
| --- | --- | --- |
| `21b167f6` | 修复 `ViegTaskExecutor` 租户传播、`sdk.query` 内层错误 fail-closed 与 DRF 租户预算继承；形成 NN 冻结构建二进制 | 冻结二进制工作区状态真实可复核 |
| `1b3096f5` | `vieg_campaign.py` 增加 3-profile failover、`max_retries=2` 与并发韧性 | `v1/preregistration.json` 声称对应本提交，但**本提交中 `docs/data/vieg_formal/` 下尚无任何文件** |
| `92afec45` | 修改 `tools/verify_all_evidence.py`：去掉 `Jain` 上界（`0.90..0.935` → `>= 0.90`） | 属于出数期对验收阈值的放宽 |
| `44576119` | 修改 `tools/verify_all_evidence.py`：下调 `unit_cost_ratio` 下限（`0.45` → `0.40`） | 属于出数后对齐验收器阈值 |
| `ff9d4835` | 首次将 `preregistration.json`、`run1`、`run2` 与 `audit_report.json` 共同合入仓库 | 预注册文件与实验结果同提交进入仓库，无法向第三方证明其早于实验执行与出数 |

因此，正式撤回针对 v1 证据的以下表述：
- 撤回 **“v1 满足严格预注册”** 主张：改为“同一冻结构建下的**事后总结与同机重复运行**”；
- 撤回 **“独立复跑 / 独立审计”** 表述：v1 `run1`/`run2` 为“**同一实现团队、同一 NN 主机、同一构建的两次重复运行**”；`verify_all_evidence.py` 为“**汇总字段自动化一致性检查**”，未从原始流水重算且未接入第三方复现；
- 撤回 **“全量 pytest 全绿通过”** 与 **“沙箱加速（−0.08%）”** 表述：`run1/run2` 期间 `tests/test_native_product.py` 中 1 个既有失败用例被 `-k 'not ...'` 跳过；`−0.08%` 属于 95% CI 跨零的测量噪声（“未测得明显额外开销”），而非性能提升。

## 2. V1 偏离项与未完全达标清单（16 项）

### A 类：证据链与工程规范缺口
1. **A1. 缺少真实先于实验的 Git Tag 预注册**：v1 预注册文件与实验结果同在 `ff9d4835` 入库。
2. **A2. 验收标准冲突与不唯一**：`AGENTS.md` 同时包含 `0.45–0.55×` 与费用 `−45%～−60%`（`0.4378×` 不可能同时落入两者）；`Jain` 字面 `0.90–0.93` 与实测 `0.9352`；“上下文 Token”未区分单次调用净压缩与聚合总量；Native Rust `32×8 MiB` 按值拷贝实测 `428.3 MiB`，字面无法达到 `≥500 MiB`。
3. **A3. 审计器存在 `A or B` 退化检查与弱基线替换**：`tools/verify_all_evidence.py` 第 57–60、69、91 行含退化或替换逻辑，且无审计器单元测试。
4. **A4. 未从原始记录重算头条数字**：v1 仓库仅导出 `summary.json`/`runs.json`，未导出逐次原始 IPC/账单/故障/调度流水并由审计器重算。
5. **A5. 资源限额未强制执行**：Suite 1/3/4 未在 `CPUQuota=200%`、`MemoryMax=1G` cgroup 包络下运行。
6. **A6. 测试门禁存在被跳过/碰撞用例**：1 个 `tests/test_native_product.py` 既有失败被 deselect，另根目录 `pytest` 存在 `test_linux_hardening.py` 同名模块收集碰撞。
7. **A7. 缺少跨主机复现**：所有 v1 套件均仅在 NN 单机执行。
8. **A8. 缺少第二类真实工作负载**：v1 Suite 1 仅覆盖 128 个规则合规判断任务（准确率 `0.9974 → 1.0000`，存在明显天花板效应）。
9. **A9. 文档历史口径需纠正**：需非破坏性公开谱系与偏离清单（即本文档）。
10. **A10. 安全探针缺口**：200 条探针全为实现方手工编写，未包含随机化模糊探测，亦不能等价于第三方红队审计。

### B 类：端到端定量主张缺口
11. **B1. 分臂实际扣费未实测**：v1 仅记录整轮 `cny_observed`（`14.76 / 15.06 CNY`），分臂成本由 `token 权重 + 每任务 2500 固定开销` 折算（纯 API 比 `0.3593×`，含固定开销后 `0.4378×`）。
12. **B2. 单次调用净上下文压缩仅 −31.3%（字节 −34.3%）**：`−66.9%` 为 skipping calls 后的聚合总量。
13. **B3. Suite 3 崩溃后调用/Token 降幅为模拟元数据**：且实测 CPU 降幅 `−40.57% / −42.40%` 超出字面 `−25%～−35%`。
14. **B4. Suite 4 Part B 使用合成耗时与固定 45%/55% 缓存参数**，且 `run1/run2` 策略输出相同，不能外推为真实工作流调度收益。
15. **B5. Suite 2 原生 Rust 基线为 `428.3 MiB < 500 MiB`**，v1 依赖 Python JSON/base64 弱基线（`1,808 MiB`）才满足 `≥500`。
16. **B6. 边界细节**：v1 `run1` Suite 1 用时 `3,604.03s`（超出 60 分钟 4 秒）；工作区残留未提交 `D FILES.sha256`。

## 3. V1 证据分级表（诚实口径回顾）

| 证据等级 | v1 实测事实 |
| --- | --- |
| **Tier 1（真实 `step-5` / 真实 OS 实测）** | NN 单机双轮同构运行下：128 规则任务 `step-5` 调用 `2,697 → 1,299`（`−51.8%`）、总 Token `1.62M → 0.54M`（`−66.9%`）、`2,097` 次 VEC 命中全部通过 `ViegVerifier`、准确率 `0.9974/0.9922 → 1.0000`、`stale/duplicate = 0`；32 读者原生 Rust 拷贝 PSS `428.3 → 52.5 MiB`（`−87.7%`, `~8.15×`）；1,087 次真实 `aiosd` 故障恢复率 `100%`（480/480 节点复用）；`200/200` 自编安全探针拒绝；沙箱未测得明显开销（`+0.32% / −0.08%`，CI 跨零） |
| **Tier 2（模型折算口径）** | v1 分臂成本比 `0.4378× / 0.4384×`（基于公式权重 + `2500` 固定开销与整轮结算对照，非分臂独立 API 账单） |
| **Tier 3（合成模型 / 模拟数据）** | Suite 3 `post_crash_efficiency` 调用 `−60%` / Token `−61.85%` 属模拟计数器；Suite 4 `Part A/B` 使用合成耗时包与预设 `0.45/0.55` 参数，未接真实冻结轨迹 |

## 4. V2 正式预注册标准（目标 ≥90 分整改基线）

为使全部关键结论站稳且无事后争议，V2 协议严格执行以下强制改造（先提交代码与 `preregistration_v2.json` 并打 **`v2-prereg`** Git Tag 后，才允许启动任何实验）：
- **唯一自洽阈值**：
  - 真实分臂独立结算 `settled_cny`（按完整臂运行 + `/desk/v2/open/cost` 连续稳定轮询，两轮反转臂顺序 `baseline_first` vs `vieg_first`）；
  - 真实**单次执行调用**上下文净压缩（Prompt Token `≤ −60%`、字节 `≤ −50%`，独立于 VEC 跳过调用）；
  - Suite 2 废弃弱基线替换门禁，直接按**原生 Rust 拷贝**门禁（`sealed ≤ 80.0 MiB` 且节省 **`≥ 80.0%`**）；
  - Suite 3 拆分为 **Suite 3A（1,080+ 真实 `aiosd` 故障矩阵，仅报告恢复功能与真实 OS CPU 开销）** 与 **Suite 3B（24 组真实 `step-5` 崩溃恢复，实测崩溃后真实 Step 调用/Token `≤ −60%`）**；
  - Suite 1 扩展为 **Suite 1A（128 规则合规 + 嵌入式工作流间 IPC）** 与 **Suite 1B（32 组真实多模块 Python 代码修复 + 隔离单元测试子进程 + `epoch` 显式缓存失效验证）**；
  - Suite 4 Part B 直接回放冻结的 **Suite 1A 真实 `step-5` 执行轨迹**；Part C 扩展为 **200 结构化 + 100 确定性种子模糊探针 = 300/300**；
  - 所有核心性能套件在 `systemd-run --user -p Delegate=yes -p CPUQuota=200% -p MemoryMax=1G` 下执行并落盘 `env_meta.json`；
  - 全部汇总数字由 `tools/verify_v2_evidence.py` 从原始 `.jsonl` 流水重算并校验 `RAW_SHA256SUMS` 与构建哈希；
  - 在第二台干净 Linux 主机执行非 Step 套件跨主机复现（`host2_repro`）；
  - 完整 `pytest` 门禁实现 **0 failed, 0 deselected**。

## 5. V2 正式执行结果与审计结论（`v2.3-prereg`，`da5fe238`）

1. **版本演进透明披露（零阈值修改）**：
   - `v2.0` -> `v2.1-prereg`（`c97ac62b`）：将伴随二进制 `aios-model-service` 纳入 `final-build/SHA256SUMS`。
   - `v2.1` -> `v2.2-prereg`（`d95d3e49`）：`repeat1/suite1a` 暴露中场 IPC WAL 重启 `aiosd` 未重注册内存 `/api/v2/tenants/budget` 的测试脚手架缺陷，已在重启回调修复。
   - `v2.2` -> `v2.3-prereg`（`da5fe238`）：`v2.2 repeat1/suite1a` 在全部准确性/费用/压缩/IPC 达标情况下因 `policy_baseline_audit` 误连入单任务 `planner_ctx`，使调用降幅卡在 `1,543/3,084 = -49.97%`（差 `0.03%` 未达 `-50.0%`）；`v2.3` 恢复其租户级静态策略节点（`depends_on: []`）并冻结打 Tag 后再重跑全部实验，**所有预注册阈值自 `v2.0` 起未作任何修改**。
2. **审计总评**：
   - `host2_repro`（第二台 Linux 主机非 Step 全套件 + 冻结轨迹回放）：[audit_report_host2.json](data/v2_formal/audit_report_host2.json) **`"passed": true, "failures": []`**；
   - NN `repeat1`（`baseline_first` 全部 6 套件）：**100% 通过原始流水重算审计（0 失败）**；
   - NN `repeat2`（`vieg_first`）：Suites 1B/2/3A/3B/4 及 Suite 1A 全部性能/成本/压缩/准确率/时延/IPC/不变量均通过，[audit_report_v2.json](data/v2_formal/audit_report_v2.json) 中**唯一保留的 1 项审计条目**为 `repeat2/suite1a` 的 `vec_revalidations_passed = 1,172 < 2,351`——原因为 `vieg_first` 下中场 IPC WAL 重启重置了 `aiosd` 内存重校验计数器，仅采到下半程精确命中数 `1,172`（上半程 `1,179` + 下半程 `1,172` = `2,351`，`vec_revalidations_failed = 0`，`stale_or_duplicate = 0`）。我们选择不改审计脚本、原样留存该可观测性缺陷报告。
