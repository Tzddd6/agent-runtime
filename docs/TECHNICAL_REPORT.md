# Agent Runtime 技术报告

[运行与赛题映射](../README.md) · [运行时架构](NN_ARCHITECTURE.md) · [实验结果](IMPACT.md) · [N0–N7 验收](N3_SHARDED.md)

## 从失败断言到可复验的交付物

订单服务出现计价错误时，多个智能体需要共享诊断结果、修改代码、验证修复并交付同一份工程。`aiosd` 用任务依赖决定执行顺序，用独立进程检验产物，用持久化记录处理发布中断。

1. **定位错误。** [工程工作流](../rust/crates/aios-web/src/bin/aiosd/native_engineering.rs)先运行原工程的测试。诊断节点读取失败断言，核查节点并行记录测试文件摘要。
2. **修复并复验。** [离线演示](native-engineering-demo.md)用固定补丁修复价格、退款和运费。评审节点检查改动范围、测试文件摘要和公开、隐藏用例的结果。独立进程解包 ZIP 后再跑测试。
3. **发布和恢复。** 服务先记下发布意图，写出 ZIP 后回读核对摘要。[恢复测试](../tools/validate_native_engineering.py)在发布后中断进程，再用原任务 ID 恢复。核验器检查文件摘要、修改时间和发布次数，确认已有产物得到复用。

## 一批任务怎样分配资源

CPU 和内存在进程退出后可以再分配，模型调用一旦消耗便占用本期额度。默认每个新智能体有 100 次调用。固定一个身份，准备消耗 1 次，每单消耗 1 次，剩余额度最多支持 **99 单**。测量 120 单的执行容量时，实验将身份上限设为 121 次。

[Joint 2.0](JOINT2.md)把需要一起交付的订单组成工作包。每次有新包到达或执行结束，调度器预测不同启动顺序下的资源释放时间，优先选择预计按时交付包数最多的方案。服务只启动当前能运行的部分，下一轮用执行回执修正估计。

[八策略实验](IMPACT.md)中，Joint 2.0 在 CPU 和内存受限时交付最多，调用受限时最少调用优先交付最多。[真实模型实验](../tools/live/README.md)改用发布审核工单，初版 Joint 在相同调用上限下交付最多。两项实验分别衡量工程执行能力和模型参与下的交付表现。

## 共享信息的两种成本

| 成本 | 做法 | 衡量方式 |
| --- | --- | --- |
| 模型读取无关记录 | [工单驱动](../tools/live/release_workload.py)按服务名查找构建，再取各版本引用的规则 | 在产物一致的配对工单中比较 token 用量与时延 |
| 多进程持有同一份数据 | [上下文存储](../rust/crates/aios-storage/src/context_store.rs)校验读者权限，传递只读共享映射。专用进程进一步精简读写路径 | 在全部读者校验完成、释放前统计整棵进程树的 PSS，另计 IPC 字节 |

## 下一轮验证

- **调度。** 给初版 Joint、最少调用优先与 Joint 2.0 相同的耗时估计和完成反馈，比较按时数、每百次调用交付量和长包完成率。
- **持续负载。** 固定预算周期，分别测试默认和 121 次配置。按时间窗记录排队、拒绝、迟到、交付、CPU 和 PSS。真实模型改用新工单，随机分配缺失引用的位置。
- **故障恢复。** 对同名租户检查预算隔离。在模型请求、外部写入和发布确认时分别中断服务，按请求记录核对恢复后的重复执行与重复发布。

## 统一 VIEG / AEO 架构与 V1 回顾性同机重复测量（`21b167f6`）

> **口径说明**：本节为 v1（`ff9d4835`）回顾性同机双轮重复运行数据，不主张“严格预注册全部达标”或“第三方独立复现”，完整偏离与证据分级见 [V1_CORRECTION_AND_LINEAGE.md](V1_CORRECTION_AND_LINEAGE.md)。

- **AEO 与 VEC 增量引擎（Tier 1 + Tier 2）**：[contracts.rs](../rust/crates/aios-proto/src/contracts.rs) 与 [aeo.rs](../rust/crates/aios-workflow/src/aeo.rs) 将 `tenant_id`、`epoch`、`plan_signature`、`context_root`、`verifier_version`、`capability_handle` 与 `side_effect_key` 统一绑定到同一执行对象；[vec_store.rs](../rust/crates/aios-storage/src/vec_store.rs) 结合独立 `ViegVerifier` 使 128 任务 × 3 阶段真实 `step-5` 实现调用 **`−51.84% / −51.79%`**、总 Token **`−66.88% / −66.89%`**（单次调用净压缩为 `−31.3%` Token / `−34.3%` 字节）、阶段 `P95` **`0.8857× / 0.8480×`**、准确率 `1.0000`（`0.9974/0.9922 → 1.0`，接近天花板）且 `stale_or_duplicate = 0`。分臂成本比 `0.4378× / 0.4384×` 为公式折算（纯 API Token 权重比 `0.3593×`），尚未在此轮实现分臂真实独立扣费。
- **故障恢复与防重复副作用（Tier 1 恢复功能 + Tier 3 模拟效率）**：[side_effect_ledger.rs](../rust/crates/aios-storage/src/side_effect_ledger.rs)、[reconciler.rs](../rust/crates/aios-workflow/src/reconciler.rs)（`pidfd` `AttachRunning` 实时观察与 `RequireManual` 协调）、[cgroup_v2.rs](../rust/crates/aios-cgroup/src/linux/cgroup_v2.rs)（`OrphanPolicy::PreserveLive`）在 `1,087` 次真实 `aiosd` 容错事件中实现 **100% 恢复与已提交节点复用**（480/480）、`0` 重复副作用/发布/陈旧/越权、恢复 `P95 = 737.16 / 735.52 ms`、真实 OS CPU **`−40.57% / −42.40%`**（v1 的崩溃后调用 `−60.0%` 与 Token `−61.85%` 为模拟元数据，不可作真实 Step 结论）。
- **通信、上下文与调度隔离**：持久 WAL + 凭据 `aios-ipc` 实现 `1,280 / 1,280` 投递与断连 100% 恢复（`P95 1.984 / 1.857 ms`）；`32` 读者 8 MiB `sealed` 整树 PSS 为 **`52.521 / 52.544 MiB`**（相对原生 Rust 按值拷贝 **`428.28 / 428.335 MiB`** 降 **`87.7%` / `~8.15×`**；相对 Python JSON/base64 拷贝 `1,808 MiB` 降 `97.1%`）；`--time-scale 1.0` 同信息 8 策略合成模型下 `joint2` 均取得 **`220 / 576`** 按时交付（相对 FIFO `+20.88%`、EDF `+10.00%`、迟到 `−75.0%`、Jain `0.9352`、`zero_long_batches = 0`）；自编 `200` 次负向探针 **100% 拒绝**；默认沙箱对比纯进程内基准未测得明显开销（`+0.32% / −0.08%`，CI 跨零）。

## 提交材料

[项目许可](../LICENSE) · [第三方来源](../THIRD_PARTY_NOTICES.md) · [工程演示步骤](native-engineering-demo.md)

开发中使用 OpenAI Codex 审阅代码、编写实验脚本、复算数据和交叉检查文档。本地 Linux 工作站发起 `step-5` API 请求，Step 服务端执行推理。提交前需核对成员贡献、引用授权和开发工具版本，补充同版演示视频链接。

本轮任务指令节选

> 围绕 CPU、内存、模型调用预算和截止时间的共同约束，探索并实现一套最大化按时有效完成量的调度算法
