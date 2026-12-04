# DZH 分段验证实机证据

原生 openEuler 24.03 LTS SP4 上的 DZH 验证入口将每段交给 Rust broker。broker 在执行前持久登记租约，确认测试进程退出后提交回执并归还 Tool 槽。重启时，旧容器移除后才回收未完成的租约。已完成的段和唯一发布 ID 可从持久状态读取。此报告对应 [DZH 与 mini-SWE-agent 集成](../../../integrations/swe-pilot/agent/README.md)。仓库根目录的 Rust 工作台有独立的订单服务演示，其接口和评测见 [工作台原型](../../../docs/prototype.md)。

## 实测结果

| 验证项目 | 已核验证据 |
| --- | --- |
| 混合负载 | 96/96 例。两条实际 SymPy 长回归占两个槽，第三条紧急验证复查补丁。四种策略共用分段、配额、工作树和验收口径。 |
| 急件交付 | 在 DZH 上把回归从 5 段细分到 14 段，打印测试场景的急件中位耗时从 7.13 秒降至 4.22 秒，组合数学测试场景从 26.16 秒降至 4.91 秒。这两个场景均从 0/4 到 4/4 在 6 秒内交付。整批交付耗时约增加 8 秒。 |
| 调度策略 | DZH 相对工作流 FIFO 的急件 P95 降低 52.3%–94.8%。同样分段时，DZH 和 EDF 的 24 对按时结果一致，各场景急件配对中位差绝对值最多 0.10 秒。 |
| broker 崩溃恢复 | 段执行中、回执提交前、提交后均通过实际 `SIGKILL` 和重启验证。前两种只重做未提交段，提交后无需重做。重复发布和再次重启保留同一个发布 ID。 |
| 回归恢复耗时 | 第五段中断的一轮正式配对中，DZH 从第五段续跑后 5.95 秒交付，同后端全量重跑 63.02 秒。在全部回执已提交的独立试跑中，直接发布完整报告耗时约 0.16 秒，同后端全量重跑 63.17 秒。 |

正式恢复矩阵已取得并核验 **13/126 例**，独立恢复试跑为 **6/6 例**。长回归报告都核对原先的 **87 个测试文件**、每文件发现数和最终结果。恢复耗时是各案例的配对样本。 [详细结果](RESULTS.md) · [验收方法与复现](PLAN.md)

![同一测试覆盖下的急件延迟和整批交付耗时](scheduling-tradeoff.png)

## 证据索引

| 目录 | 内容 |
| --- | --- |
| `full-coarse/`、`full-fine/` | 每种粒度的 48 个案例，包含调度和执行事件、已发布报告、持久状态、采样与独立核验。 |
| `recovery-pilot/`、`recovery-full/` | 恢复试跑与已取得的正式样本，包含中断事件、段启动计数、发布报告和持久状态。 |
| `recovery-smoke/`、`entry-pilot/` | 三种 broker 故障窗口、正常 CLI 提交和发布。 |
| `fixtures/`、`prior/` | 可复现补丁、回归参考、基准来源，以及单题原版 Docker 与 DZH 判分、常驻客户端短命令汇总。 |

以下命令在仓库根目录验证归档数据，无需模型或运行容器。

```bash
evidence=benchmarks/evidence/openEuler-2026-12-04
pilot=integrations/swe-pilot
python3 -B "$pilot/verify_mixed.py" "$evidence/full-coarse"
python3 -B "$pilot/verify_mixed.py" "$evidence/full-fine"
python3 -B "$pilot/verify_managed_recovery.py" "$evidence/recovery-pilot"
python3 -B "$pilot/verify_managed_recovery.py" "$evidence/recovery-full" --partial
```
