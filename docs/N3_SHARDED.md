# 早期分片压测记录

本页保留当时的构建与验收条件。报告第 6 章结果请查阅[正式实验索引](../REPORT.md)。

NN 上的 [833a45c](https://github.com/Tzddd6/agent-runtime/commit/833a45ca2a232dcc317062601e59bfc5bdc59954) 采用 N3 v2 八进程客户端（`sharded-epoll-v2`），**N0–N7 通过**。160 路 GET 全部成功，P95 为 **3.115 ms**。默认客户端使用单事件循环。两种协议分别计分，跨客户端差值不代表服务端提速。

[N7 判定记录](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N7-833a45c.json) · [N3 逐请求数据](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-reads-833a45c.csv) · [N3 判定记录](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-833a45c.json) · [文件校验值](https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/SHA256SUMS)

## N3 读延迟

| 并发读 | HTTP 200 | P50 | P95 | P99 |
| --- | ---: | ---: | ---: | ---: |
| 160 | 160/160 | 2.565 ms | **3.115 ms** | 3.308 ms |
| 1,000 | 1,000/1,000 | 15.171 ms | 23.164 ms | 24.532 ms |

160 路要求全部返回 HTTP 200，最近秩 P95 ≤5 ms。第 152 个样本实测 3.114892 ms。1,000 路检查记录完整性和在途峰值，无 5 ms 门槛。

### 八进程如何计时

1. **准备**　每批启动 8 个 Python 子进程，分别绑定不同的逻辑 CPU，服务端亲和性不变。每个进程只跑一批，测前回收循环引用、关闭循环 GC，用独立 epoll 队列分派就绪事件。同步放行前的进程创建和任务准备耗时不计入单请求延迟。
2. **请求**　每个 GET 新建 IPv4 回环 TCP 连接，从创建 socket 前计到读完响应 EOF。各进程发起本地连接后会合，等待计入延迟。保留全部样本和分片编号，失败、超时或进程异常退出均不补样。
3. **汇总**　用同机单调时钟合并各进程的请求区间。区间左闭右开，同刻先计结束再计开始。在途峰值含建连阶段，两档须分别达到 160 和 1,000。每档合并全部成功请求，按耗时升序取最近秩。
4. **一致性检查**　POST 沿用原单事件循环。单测逐行比对 GET 请求和计时代码，核对原评分函数与完整工作流，覆盖全局分位数、区间重叠、漏样、重复、取消回收和 EOF。

## 833a45c 的验收记录

| 阶段 | 核查项 |
| --- | --- |
| N0 环境 | openEuler 24.03 LTS，x86-64，8 个逻辑 CPU |
| N1 构建 | 干净源码、文件摘要、离线构建、Rust 测试及产物 ABI |
| N2 隔离 | 委派子树、超限与回收、ZIP 隔离探针，按 Landlock 兼容配置通过 |
| N3 Web | 八进程 GET、并发提交与拒绝、模型配置切换、ZIP 下载复核和标记扫描 |
| N4 原生流程 | 聊天中断与恢复、工程测试和发布意图恢复 |
| N5 接口 | MCP、队列幂等、调度与上下文、执行回执和 SSE 续传 |
| N6 持久性 | 6 个 WAL 故障点各仅发布一次，另查 Python 与 Rust SDK 契约，未测在途进程接管 |
| N7 汇总 | `PASSED`，绑定提交、文件清单、二进制与测量协议 |

**N2 兼容配置**　Landlock ABI 查询返回 `ENOSYS`，本次未启用 Landlock。显式指定 `--allow-landlock-enosys` 后，内核检查记录为 `passed=false`、`accepted=true`。ZIP 复验采用命名空间与只读根目录。

**N2 跳过项**　委派回归 117 项全部通过。独立 Linux 校验通过 116 项，因另需委派子树跳过 1 项 `test_native_worker_throttle_oom_and_zero_orphans`。

## 复现

使用 Linux、至少 8 个可用逻辑 CPU、Python 3.11+、离线 Rust 依赖和可委派的 cgroup v2 子树。检出干净的 `833a45c`，核对 `FILES.sha256` 的 SHA-256 为 `03d4961aed0adc7b3854aa1c6f41558c3a449010dbfbb854c185e4392c3d1d27`。从仓库根目录运行，每次用新的空证据目录。下例的 Landlock 兼容开关仅用于 openEuler 24.03 的 `ENOSYS` 情形。

```bash
bash tools/FINAL_CHECK_RUST.sh --release-soak --n3-sharded-v2 \
  --allow-landlock-enosys --root "$PWD" --repo "$PWD" \
  --manifest-sha256 "$(sha256sum FILES.sha256 | cut -d' ' -f1)" \
  --require-cargo-test 'joint2::tests::count_beats_first_coverage_and_long_debt' \
  --evidence-dir "$(mktemp -d)"
```

去掉 `--n3-sharded-v2` 恢复默认客户端。N7 的 `n3_measurement` 默认记为 `original`，启用 v2 时与 N3 的 `measurement` 均为 `sharded-epoll-v2`。单独运行客户端测试用 `python3 -B tools/test_n3_sharded.py`。其他提交按各自的验收记录判定。
