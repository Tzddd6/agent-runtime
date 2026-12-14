# NN 正式验收报告 · N0–N7

2026 年 12 月 14 日，提交 [833a45c](https://github.com/Tzddd6/agent-runtime/commit/833a45ca2a232dcc317062601e59bfc5bdc59954) 在 **N3 v2 独立口径**下通过 N0–N7。160 并发读全部成功，P95 为 **3.115 ms**，低于 5 ms 门槛。原单事件循环口径仍未通过。新版改变了压测客户端的执行方式，两个口径的差额不能用来计算 Rust 服务端的加速比。

[下载脱敏证据包][zip] · [正式 N3 JSON][n3] · [逐请求 CSV][csv] · [N7 总结 JSON][n7] · [SHA-256 清单][sums]

## 正式 N3 成绩

| GET /api/status | 实际在途峰值 | 写完待回复峰值 | HTTP 200 | 错误 / 超时 | P50 | P95 | P99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 160 并发 | 160 | 159 | 160/160 | 0 / 0 | 2.565 ms | **3.115 ms** | 3.308 ms |
| 1,000 并发 | 1,000 | 893 | 1,000/1,000 | 0 / 0 | 15.171 ms | 23.164 ms | 24.532 ms |

每个请求单独建立 IPv4 回环 TCP 连接，创建套接字前开始计时，读至响应 EOF。计入在途峰值的请求包括正在建连的请求，因此这个峰值不能说明服务端同时执行了多少个请求。P95 按全部成功请求的耗时升序取最近秩。160 档要求全部 HTTP 200，第 152 个样本须 ≤5 ms，实测 3.1148920534 ms。1,000 档要求记录完整且达到目标并发，5 ms 门槛只用于 160 档。

160 档从开始到写完请求的 P95 为 1.348 ms，从写完到 EOF 的 P95 为 1.926 ms。二者按各自样本排序，不能相加推导端到端 P95。

### N3 九项判定

| 检查 | 实测 |
|---|---|
| 160 读全部成功 | 160 个 HTTP 200 |
| 1,000 读全量记录 | 1,000 条记录 |
| 两档并发真实重叠 | 峰值分别为 160 和 1,000 |
| 160 读 P95 ≤5 ms | 3.115 ms |
| 并发提交 | 10 个 POST 中 1 个返回 200、9 个返回 409，受理任务成功完成 |
| 模型配置切换 | 3 轮均在繁忙时拒绝、空闲时成功，状态可见 |
| 交付物核验 | 下载返回 200，ZIP 与源文件摘要通过 |
| 模型调用 | 离线回环夹具调用 4 次、拒绝 0 次，付费调用 0 次 |
| 合成标记泄漏 | 检查 1,217 个响应、2 个页面、32 个产物对象，均无泄漏 |

## N0–N7 各阶段结果

| 阶段 | 判定 | 关键证据 |
|---|---|---|
| N0 环境 | 通过 | openEuler 24.03 LTS，x86-64，8 个逻辑 CPU，Python 3.12.15，Rust/Cargo 1.95.0 |
| N1 交付与构建 | 通过 | 干净 Git 检出，清单核验 13,239 个文件。格式、Clippy、离线锁定构建和测试通过，6 项构建产物通过 ABI 检查 |
| N2 隔离与恢复 | 兼容模式通过 | 32 个并发隔离任务均成功，600 轮压力检查完成，32 项加固断言通过。Landlock 不可用，详见下文 |
| N3 Web | v2 通过 | 上表九项通过，多进程采样，提交仍使用原单事件循环 |
| N4 原生运行 | 通过 | 原生聊天、断连、重启、超时与恢复检查成功。工程任务通过 3 个公开和 2 个隐藏用例，交付意图恢复后未残留 cgroup |
| N5 功能 | 通过 | MCP、队列准入与幂等、调度与上下文、执行回执及 SSE 续传成功。入队、重放、冲突分别返回 202、200、409 |
| N6 持久性与 SDK | 通过 | 6 个 WAL 崩溃注入点各有 1 个唯一发布，4 个创建、2 个复用。Python 和 Rust 各 12 项 SDK 契约通过，另有 4 项独立服务检查通过 |
| N7 汇总 | **PASSED** | 测量标识为 `sharded-epoll-v2`，提交和文件清单均已绑定，12 步全部成功 |

### N2 的降级与跳过记录

本次 openEuler 环境返回 Landlock ABI ENOSYS（errno 38），未启用 Landlock。沿用显式参数 `--allow-landlock-enosys`。内核门禁记录为 `passed=false`、`accepted=true`。ZIP 复判使用网络与挂载命名空间、只读根目录等隔离措施，文件系统和 TCP 隔离探针、解包测试及工作进程回收均通过。该结论只适用于本次兼容配置。

- 委托回归运行 117 项，全部通过，零跳过。随后单独执行的 Linux 校验发现 117 项，116 项通过，1 项因需要委托子树而跳过，名称为 `test_native_worker_throttle_oom_and_zero_orphans`。该轮仍验证了 cgroup v2、工程端到端路径和零孤儿 cgroup。
- 600 轮由 150 个健康任务、150 次内存超限、150 次超时、150 次 SIGKILL 组成。健康任务全部完成，其余三类各 150 次均按预期处置，文件描述符净增量为 0，未残留僵尸进程或孤儿 cgroup。
- 另测 10 次原生 worker 冷启动，中位数 2.035 ms。10 次 SIGKILL 恢复中位数 2.737 ms。峰值 RSS 最大 3.273 MiB。以上是 worker 指标，与 N3 的 HTTP 延迟分开。

### 执行顺序与耗时

| 步骤 | 用时（秒） | 步骤 | 用时（秒） |
|---|---:|---|---:|
| 01 环境预检 | 1 | 07 Rust 离线测试 | 159 |
| 02 清单核验 | 3 | 08 ABI 与产物摘要 | 1 |
| 03 创建隔离工作目录 | 1 | 09 委托回归 | 42 |
| 04 Rust 格式 | 2 | 10 Linux 校验 | 13 |
| 05 Clippy | 120 | 11 原生冒烟及 N3 等门禁 | 69 |
| 06 离线构建 | 522 | 12 版本绑定总结 | 0 |

Rust 离线测试日志中 62 条测试汇总共计 412 项通过，失败与忽略均为 0。第 11 步还执行了 7 项新版客户端校验。N7 在第 12 步写入，写入结束后脚本才追加最后一条步骤记录。完整顺序和退出码见证据包内 `formal/steps.jsonl`。

## 口径变化和失败记录

| 批次 | 版本与测量方式 | 160 读 P95 | 结论 |
|---|---|---:|---|
| 原版正式第 1 次 | [2a2b70b][old]，单 asyncio 事件循环 | 19.685 ms | 160/160 成功，N3 延迟失败，N7 FAILED |
| 原版正式第 2 次 | [2a2b70b][old]，单 asyncio 事件循环 | 35.461 ms | 160/160 成功，N3 延迟失败，N7 FAILED |
| 新版首次完整尝试 | [757bc8b][ipc]，Rust 单测提前退出 | 未执行 | IPC 测试受并行文件描述符计数干扰，N7 FAILED |
| 新版正式 | [833a45c][commit]，八进程 epoll | 3.115 ms | N0–N7 通过，保留 Landlock 降级 |

原版依然是默认入口。上表原版失败属于各自的历史提交，本报告没有把它们改判或当作同一提交的配对对照。IPC 修正仅改动测试，分别验证 64 个传递端点是否关闭，随后从头复验。

**新版只改变读压测的运行时。** 八个进程各绑定一个不同的可用逻辑 CPU，服务端亲和性不变。每个进程用一个事件循环和一个 epoll 就绪队列，准备一批任务后同步放行。进程创建、测前垃圾回收和任务准备不计入单次请求耗时，放行后各进程发起连接的会合等待计入延迟。进程内循环垃圾回收在该批测量时关闭。新版使用更多客户端资源，不能把测量端变化写成服务端吞吐提升。

使用同机单调时钟合并各分片的真实请求起止区间，以左闭右开区间计算重叠峰值。全部请求统一排序，不相加各分片峰值，也不平均分片 P95。校验覆盖原请求代码与工作流一致性、重复和漏样、峰值不足、超时回收及 EOF。详见[被测客户端实现][client]和[独立测量说明][method]。

另有 10 批冻结服务端预验收全部通过，P95 最小 2.929 ms、中位 3.476 ms、最大 4.259 ms。探索阶段也出现过超过 16 ms 的批次。预验收与正式构建分列，不能用最快批次替代正式成绩，也不能保证以后每批都通过。

## 证据与复核

[发布页][release]提供经过脱敏的原始证据包、正式 N3 逐请求记录、N7 总结和校验清单。包内保留正式 N0–N7 的结构化记录、10 批预验收，以及两次原版失败的完整 N3 和 N7。公开副本移除主机、账号、私有路径、地址、进程和任务标识，不附原始运行日志或私有配置。样本时间保留原始精度。原件与公开副本的哈希分开记录。

| 校验对象 | SHA-256 |
|---|---|
| 被测提交 FILES.sha256 | `03d4961aed0adc7b3854aa1c6f41558c3a449010dbfbb854c185e4392c3d1d27` |
| 正式 aiosd | `a0a0c6eb9675617c06f6d66cc876cf2584b6efe5f6d00a5837ad4b4cb61bb581` |
| 脱敏证据 ZIP | `ca2679a92d34ed300216292d3429a75a20d899648345fab7fc46ebf0f58c8b7b` |

下载 [ZIP][zip] 和 [SHA256SUMS][sums] 后，在两份文件所在目录执行以下命令。校验脚本只读取本地文件，不启动测试或模型调用。

```bash
grep '  NN-evidence-833a45c.zip$' SHA256SUMS | sha256sum -c -
unzip NN-evidence-833a45c.zip
python3 -B NN-evidence-833a45c/check.py
```

### 重新运行

使用[被测提交][commit]的干净检出和独立证据目录。文档更新后的 main 有自己的清单，不是本次报告绑定的清单。复现需要 Linux、至少 8 个可用逻辑 CPU、Python 3.11+、离线 Rust 依赖和可委托的 cgroup v2 环境。以下为本次 NN 使用的兼容配置，其他环境需按实际内核能力选择。删除 `--n3-sharded-v2` 即可用新的空证据目录运行原版。

```bash
set -e
test "$(git rev-parse HEAD)" = 833a45ca2a232dcc317062601e59bfc5bdc59954
test -z "$(git status --porcelain)"
export CARGO_NET_OFFLINE=true CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
unset CARGO_TARGET_DIR
bash tools/FINAL_CHECK_RUST.sh --release-soak --n3-sharded-v2 \
  --allow-landlock-enosys --root "$PWD" --repo "$PWD" --python "$(command -v python3)" \
  --manifest-sha256 03d4961aed0adc7b3854aa1c6f41558c3a449010dbfbb854c185e4392c3d1d27 \
  --require-cargo-test 'joint2::tests::count_beats_first_coverage_and_long_debt' \
  --evidence-dir "$(mktemp -d)"
```

[release]: https://github.com/Tzddd6/agent-runtime/releases/tag/nn-n3-v2-20261214-833a45c
[zip]: https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/NN-evidence-833a45c.zip
[n3]: https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-833a45c.json
[csv]: https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N3-reads-833a45c.csv
[n7]: https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/N7-833a45c.json
[sums]: https://github.com/Tzddd6/agent-runtime/releases/download/nn-n3-v2-20261214-833a45c/SHA256SUMS
[commit]: https://github.com/Tzddd6/agent-runtime/commit/833a45ca2a232dcc317062601e59bfc5bdc59954
[old]: https://github.com/Tzddd6/agent-runtime/commit/2a2b70ba2d8f56a4de716bc84edfdcd02b7f33b1
[ipc]: https://github.com/Tzddd6/agent-runtime/commit/757bc8bb62fd09ddddb4ce6694498384f9df31bc
[client]: https://github.com/Tzddd6/agent-runtime/blob/833a45ca2a232dcc317062601e59bfc5bdc59954/tools/n3_sharded.py
[method]: https://github.com/Tzddd6/agent-runtime/blob/833a45ca2a232dcc317062601e59bfc5bdc59954/docs/N3_SHARDED.md
