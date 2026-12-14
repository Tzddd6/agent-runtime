# N0–N7 验收范围与 N3 v2 读延迟

NN 提交 [833a45c](https://github.com/Tzddd6/agent-runtime/commit/833a45ca2a232dcc317062601e59bfc5bdc59954) 的 N0–N7 采用 `sharded-epoll-v2`，汇总为 **PASSED**。下表使用同一次验收的逐请求记录。8 个进程分担客户端事件循环，服务端亲和性不变。成绩仅对应这个测量协议，无服务端提速归因。

[N7 判定记录](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N7-833a45c.json) · [N3 逐请求数据](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-reads-833a45c.csv) · [N3 判定记录](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-833a45c.json) · [文件校验值](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/SHA256SUMS)

## 这次验收覆盖了什么

| 阶段 | 核查项 |
| --- | --- |
| N0 环境 | openEuler 24.03 LTS，x86-64，8 个逻辑 CPU |
| N1 构建 | 干净源码、文件摘要、离线构建、Rust 测试及产物 ABI |
| N2 隔离 | 委派子树、超限与回收、ZIP 隔离探针。Landlock 返回 `ENOSYS`，按显式兼容配置受理，内核能力本身不可用 |
| N3 Web | 八进程 GET、并发提交、配置切换、下载和标记扫描 |
| N4 原生流程 | 聊天中断与恢复、工程测试和发布意图恢复 |
| N5 接口 | MCP、队列幂等、调度与上下文、执行回执和 SSE 续传 |
| N6 持久性 | 6 个 WAL 故障注入点各有一次唯一发布，另查 Python 与 Rust SDK 契约 |
| N7 汇总 | 绑定被测提交、文件清单、二进制与测量协议 |

N2 委派回归 117 项全部通过。随后独立 Linux 校验中 116 项通过，1 项因需要额外的委派子树而跳过。N6 只覆盖指定故障点，不能推断所有在途任务都能自动接管。此处没有评测当前研究版的默认性能。

## 读延迟

| 并发读 | HTTP 200 | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| 160 | 160/160 | 2.565 ms | **3.115 ms** | 3.308 ms |
| 1,000 | 1,000/1,000 | 15.171 ms | 23.164 ms | 24.532 ms |

160 路的第 152 个样本为 3.114892 ms，门槛为 5 ms。1,000 路只作压力观察。该次验收的 `FILES.sha256` 摘要为 `03d4961aed0adc7b3854aa1c6f41558c3a449010dbfbb854c185e4392c3d1d27`。

## 在干净检出中运行同一协议

在 Linux、至少 8 个可用逻辑 CPU、Python 3.11+、离线 Rust 依赖和可委托的 cgroup v2 环境下，按原交付清单准备干净 Git 检出。在仓库根目录使用新的空证据目录。要复现上述版本需检出该提交。在其他提交运行会生成独立结论。以下示例沿用 NN 的 openEuler 24.03 Landlock ENOSYS 兼容开关，其他平台按原验收要求选择。

```bash
bash tools/FINAL_CHECK_RUST.sh --release-soak --n3-sharded-v2 \
  --allow-landlock-enosys --root "$PWD" --repo "$PWD" \
  --manifest-sha256 "$(sha256sum FILES.sha256 | cut -d' ' -f1)" \
  --require-cargo-test 'joint2::tests::count_beats_first_coverage_and_long_debt' \
  --evidence-dir "$(mktemp -d)"
```

去掉 `--n3-sharded-v2` 即恢复默认。N7 的 `n3_measurement` 标明 original 或 sharded-epoll-v2。新版 N3 的 `measurement` 也必须匹配。两次使用独立目录。N3 单测可用 `python3 -B tools/test_n3_sharded.py`。

## 测量边界

- 每批启动 8 个 Python 子进程，各绑定至可用 CPU 列表中的一个不同 CPU，不改变服务端亲和性。每个进程仅运行一批，测前回收循环引用并关闭该进程的循环 GC。进程创建、任务就绪和同步放行前的开销不进入单请求时间。没有预建连接。多进程占用更多 CPU、内存和准备时间，本指标不衡量测试工具的资源效率。
- 每个进程用一个 epoll 队列批量分派就绪事件。原 GET 请求体与计时函数由测试逐行比对。每个请求单独建立 IPv4 TCP 连接，计时始于创建 socket 前，结束于读完 EOF。各进程发起本地连接后再会合，等待计入延迟。任务失败、超时、子进程退出异常均不能补样。
- 使用同机单调时钟合并起止时间。区间按左闭右开扫描，结束与开始同时时先计结束。真实峰值须分别为 160 和 1,000。将所有成功样本排序，第 152 个耗时须 ≤5 ms，且 160 个必须全部 HTTP 200。保留全量样本和分片编号，不取分片均值或最佳批次。
- POST 复用原版单循环。模型切换、受理与拒绝、标记扫描、ZIP 复核及成功判定沿用原要求。新版单测核对完整工作流、原评分函数、全局分位数、区间重叠、漏样、重复、取消回收及 EOF。
