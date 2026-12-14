# B1–B6 离线评测工具

这里说明每条赛道的测量对象。当前研究版的[专项实验](../docs/IMPACT.md)和[版本验收](../docs/N3_SHARDED.md)各自有独立入口。运行本目录的脚本不会自动产生这两个结论。

| 赛道 | 测量对象 | 解释限制 |
| --- | --- | --- |
| B1 | [常驻工具与并发密度](sandbox_density.py) | 常驻调用延迟不能当作首次创建进程的成本 |
| B2 | [后台负载下的急件](noise_neighbors.py) | 同时报急件 P95、后台吞吐和冻结确认次数。PSI 触发不代表抢占成功 |
| B3 | [故障矩阵](fault_matrix.py) | F5 终止工作流协调器。另有[服务进程中断探针](verify_daemon_recovery.py)，两类恢复分开验证 |
| B4 | [上下文传输](arena_fanout.py) | 固定读者实现与采样点，分别记录 PSS、cgroup 峰值和传输字节 |
| B5A | [回环流式请求](stream_latency.py) | 实验端点模拟前缀命中，不反映 GPU 推理或真实 KV 缓存 |
| B6 | [机制消融](ablation_suite.py) | 比较同一配置下单项机制的影响，单次执行开销另列 |

`run_all.py` 只执行离线任务，不实现 B5B 付费模型流程。另行开展的[发布审计](../tools/live/README.md)采用自己的工单和判定器。

## 运行条件

在有 cgroup v2 委派的 Linux 实验环境准备 Python 3.12、[评测依赖](requirements-py312-linux-x86_64.txt)及已按摘要锁定的容器镜像。`SOURCE` 指向含 `FILES.sha256` 的干净源码，`ARTIFACTS` 指向同版 `aiosd`、`aios-worker`、`aios-worker-v3`、`aios-model-service`、`aios-psi-preempt` 及重命名为 `_aios_native.so` 的 Python 扩展。设置 `BENCH_PYTHON` 为绝对路径，`OUT` 指向源码外的结果根目录。每轮用新的 `TAG`。

```bash
systemd-run --user --wait --pipe --collect -p Delegate=yes \
  --working-directory="$PWD" \
  "$BENCH_PYTHON" -B benchmarks_v2/run_all.py \
  --source "$SOURCE" --artifacts "$ARTIFACTS" --output-root "$OUT" \
  --docker-image "$IMAGE_DIGEST" --tag "$TAG" --v3 \
  --tracks B1 B2 B3 B4 B5A B6 --repeats 10 --warmup 2
"$BENCH_PYTHON" -B benchmarks_v2/analyze.py "$OUT/$TAG"
"$BENCH_PYTHON" -B benchmarks_v2/plot_report.py "$OUT/$TAG"
```

上述命令产生开发测量。作为正式配套结果还需传入 `--tianhuoyun-evidence` 指向同次验收目录，由[驱动](run_all.py)核对 N0、N7、主机、内核、提交、源码清单和二进制。不能用其他提交的门禁替代。封存前核对完整 ABBA 块、失败分母和实际隔离回执，使用 [seal_results.py](seal_results.py) 校验。
