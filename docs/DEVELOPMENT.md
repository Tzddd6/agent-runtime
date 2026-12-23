# 设计过程与 AI 工具使用说明

[项目首页](../README.md) · [技术报告](PROJECT.md) · [实验索引](../experiments/README.md)

## 为什么把验证放到执行节点上

初版订单任务分别计算定价、运费和退款。改动一个模块后，整图重跑浪费调用额度，按文件名直接复用又可能误读旧结果。现在工作流在提交结果时绑定租户、输入、依赖、撤销代次和验证器版本。再次命中后先检查摘要和输出契约，再执行相应验证。

在订单服务里，包邮门槛从 50 元调到 75 元。记录中可以看到运费模块重新执行，定价与退款模块复用了通过验证的结果。撤销后重复相同输入，旧节点必须失效。[任务定义](../aios/apps/repo_fixtures.py) · [阶段记录](../experiments/comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_stages.jsonl)

## 发布完成后进程退出

曾经最难判断的状态是外部接收方已经完成写入，工作流却没来得及标记完成。只读检查点可能把发布节点再执行一次。运行时按幂等键查询发布账本，已完成的操作复用回执，缺少确证的写入暂停。对于仍存活的执行实例，先核对 PID 和资源组，再接管等待。[判断逻辑](../rust/crates/aios-workflow/src/reconciler.rs) · [受控中断实验](../experiments/recovery/)

## 服务重启后的重校验计数

系统测量首轮和第二轮调换了两个实现的执行顺序。测量程序在第一组执行到一半时重启服务，检查断连后的消息恢复。第二轮由 VIEG 先运行。其[分阶段流水](https://github.com/Tzddd6/agent-runtime/blob/b2d121f7fffdb37757e9f06bd0c21a31e95cefb0/experiments/data/systems/repeat2/suite1a/tasks.jsonl)中，前半程有 1,179 次命中，后半程有 1,172 次。[汇总](https://github.com/Tzddd6/agent-runtime/blob/b2d121f7fffdb37757e9f06bd0c21a31e95cefb0/experiments/data/systems/repeat2/suite1a/summary.json)只记录到 1,172 次重校验通过、0 次失败，缺口与前半程命中数相同。

早期实现启动时清零内存计数。现有 [VecStore](../rust/crates/aios-storage/src/vec_store.rs) 从 SQLite 重新加载统计，单测 `stats_and_audit_log_survive_reopen_and_recommit_after_revoke` 覆盖重开数据库和撤销后再提交。[应用批量实验](../experiments/data/applications/nn_v3/suite1a/summary.json)另行记录了 2,351 次重校验通过。两批记录分开归档，缺少的 1,179 次无法追补。

## 如何区分运行时收益和模型波动

应用实验记录请求、重试、输入输出用量和交付复判。相同模型配置也可能产生不同答案。比较调度选择时另用相同到达序列和任务描述，分别统计完成、拒绝和逾期。跨机器只对照同一个实验的读者数、数据量和测量口径。完整条件见[实验索引](../experiments/README.md)。

## AI 工具使用

| 工具与版本记录 | 使用环节 | 交互与核查 |
|---|---|---|
| OpenAI Codex，当前整理会话使用 GPT-6。早期会话的具体客户端构建号未逐次保存 | 阅读仓库、比较实现、辅助代码和测试编写、核查故障记录、整理复验步骤 | 指定提交和需保留的功能，要求列出引用后再改动。检查差异，执行清单核验、离线复算与回归 |
| Google Antigravity，Gemini 系列。早期会话未完整保留精确模型和客户端版本 | 前期原型、故障定位、自动化实验和材料编排 | 根据测试输出定位问题，再用独立脚本检查服务请求数、产物摘要和解包结果 |
| Step API 的 `step-5`、DeepSeek API 的 `deepseek-flash` | 运行时所调用的实验模型，分别对应系统与应用等不同批次 | 实验驱动提交任务，收集模型回执，以可执行测试、外部接收记录和计量文件判定。版本取自当次实验的请求与响应 |

代表性交互按实际任务概括如下。

- 给定一次只改运费规则的任务，检查哪些结果可以复用，说明撤销旧版本后如何防止误用。将判断写成可复验的测试。
- 在第二轮补丁、验证和交付之间注入中断。用模型服务自己的计数和独立观察到的文件发布记录，检查重启后是否重复请求或发包。
- 从干净检出检查历史脚本引用，保留七组实验、离线依赖、兼容接口和许可证。记录失败与跳过项，避免把无法验证的结果算作通过。

代码与依赖许可见 [LICENSE](../LICENSE) 和 [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md)。
