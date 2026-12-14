# N3 v2 独立客户端验收

默认运行原单事件循环。使用 `--n3-sharded-v2` 才选择多进程测量。原脚本 SHA-256 为 `c05b9c5dc24911e00693d0f5a4283f542b982477725e145ffec708080e572d63`。原版在 2a2b70b 上的两次正式 P95 为 19.685 和 35.461 ms，均未通过。新口径不改变原结论，也不能把测量端提速归给 Rust 服务端。

## 正式结果

[833a45c 的完整 N0–N7 报告](NN_ACCEPTANCE_20261214.md)记录了 160/160 HTTP 200、实际峰值 160、P95 3.115 ms。1,000 档全部成功，P95 23.164 ms。该次正式验收通过，保留 Landlock ENOSYS 兼容降级。下文的 10 批预验收单独列出。

## 复现

在 Linux、至少 8 个可用逻辑 CPU、Python 3.11+、离线 Rust 依赖和可委托的 cgroup v2 环境下，按原交付清单准备干净 Git 检出。在仓库根目录使用新的空证据目录。以下示例沿用 NN 的 openEuler 24.03 Landlock ENOSYS 兼容开关，其他平台按原验收要求选择。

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

## NN 固定配置预验收

2026-12-14，冻结 aiosd、八进程共享 CPU，连续 10 批 N3 的 P95 依次为 3.306、3.306、3.834、3.306、3.161、3.646、3.784、2.929、3.948、4.259 ms。10 批全部通过，中位数 3.476 ms。早期八进程探索中也出现过 16.53 和 20.98 ms，不能保证未来每批均达标。正式 N0–N7 以对应提交的独立运行结果为准。
