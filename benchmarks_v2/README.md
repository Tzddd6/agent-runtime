# B1–B6 离线评测

本目录用于独立基准与判题。报告第 6 章的正式结果按[三轮实验](../REPORT.md)归档。要复核论文数据，可直接使用[离线复核入口](../experiments/README.md)。

`run_all.py` 运行下表六条离线赛道。B5B 付费模型流程未实现。[发布审计](../tools/live/README.md)、[专项实验](../docs/IMPACT.md)与[早期分片压测记录](../docs/N3_SHARDED.md)各有独立入口。

| 赛道 | 测量对象 | 统计口径 |
| --- | --- | --- |
| B1 | [常驻工具与并发密度](sandbox_density.py) | 常驻调用延迟与首次进程启动成本分开 |
| B2 | [后台负载下的急件](noise_neighbors.py) | 同报急件 P95、后台吞吐和冻结确认次数，区分 PSI 触发与实际冻结 |
| B3 | [故障矩阵](fault_matrix.py) | F5 终止工作流协调器，[服务进程中断探针](verify_daemon_recovery.py)单独终止 `aiosd` |
| B4 | [上下文传输](arena_fanout.py) | 固定读者实现和采样点，分别记录 PSS、cgroup 峰值和传输字节 |
| B5A | [回环流式请求](stream_latency.py) | 端点模拟前缀命中，未测 GPU 推理或真实 KV 缓存 |
| B6 | [机制消融](ablation_suite.py) | 在相同配置下逐项关闭机制，单次执行开销另列 |

## 运行条件

在已委派 cgroup v2 的 Linux 环境准备 Python 3.12 和[评测依赖](requirements-py312-linux-x86_64.txt)。

- `SOURCE` 指向含 `FILES.sha256` 的干净源码，`ARTIFACTS` 存放同版 `aiosd`、`aios-worker`、`aios-worker-v3`、`aios-model-service`、`aios-psi-preempt` 和重命名为 `_aios_native.so` 的 Python 扩展。
- `BENCH_PYTHON` 为解释器绝对路径，`IMAGE_DIGEST` 指定按摘要锁定的容器镜像。`OUT` 指向源码树外的结果根目录，每轮用新 `TAG`。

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

[run_all.py](run_all.py) 默认生成开发基准结果。生成配套验收结果时，使用 `--tianhuoyun-evidence` 指定同次验收目录。驱动核对环境与最终判定记录（N0、N7）、主机、内核、提交、源码清单及二进制。

封存前检查 ABBA 实验块是否完整、失败样本是否计入分母、隔离回执是否齐全，再运行 [seal_results.py](seal_results.py) 校验。
