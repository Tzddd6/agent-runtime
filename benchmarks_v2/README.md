# AIOS Runtime 基线评测

Baseline v0 使用 Git 提交 `74c2902` 的独立导出。构建目录位于磁盘时，可以把 `/tmp/aios_v0_src` 链接到导出目录，避免占满 tmpfs。运行前记录源树清单和四个二进制产物的 SHA-256。

```bash
uv venv --python 3.12 benchmarks_v2/.bench-venv
uv pip install --python benchmarks_v2/.bench-venv/bin/python -r benchmarks_v2/requirements.in
docker pull python:3.12-slim
```

在独立源树的 `rust/` 目录构建。在 `CARGO_TARGET_DIR` 指定目标目录时，准备包含 `aiosd`、`aios-worker`、`aios-model-service` 和 `_aios_native.so` 的独立产物目录。Python 扩展从构建产物中的 `lib_aios_native.so` 复制。

```bash
PYO3_PYTHON="$(uv python find 3.12)" cargo build --workspace --release --offline --locked -j1
```

从仓库根目录运行。使用 Docker 镜像的不可变 digest 来绑定容器对照。使用新的标签做 smoke，`baseline_v0` 标签要求 10 个以上计量 ABBA 块和 2 个以上预热块。

```bash
systemd-run --user --wait --pipe --collect -p Delegate=yes \
  --working-directory="$PWD" \
  "$PWD/benchmarks_v2/.bench-venv/bin/python" -B benchmarks_v2/run_all.py \
  --v0-compat --source /tmp/aios_v0_src --artifacts /path/to/v0-artifacts \
  --docker-image python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 \
  --tag baseline_v0 --tracks B1 B2 B3 B4 B5A B6 --repeats 10 --warmup 2
```

每次测量以独立进程和 cgroup 运行。结果目录记录 ABBA 顺序、真实运行状态、资源事件、原始时间戳差以及汇总。容器使用自己的 cgroup scope。独立 scope 的峰值之和记录为总峰值上界。无法读取 PSS 时记录可观察部分与缺失进程数。

当前测量覆盖常驻工具（B1）、双后台负载与急件批次（B2）、有界故障和 workflow host 的 SIGKILL（B3）、持久上下文扇出（B4）、本地 SSE 模型服务（B5A）以及单参与者 A6（B6）。生产 `aiosd` 故障恢复、其余消融和真实模型配对属于单独的验收证据。B5A 的缓存统计来自受控 fixture。B4 的 payload 字节和真实 IPC 线上字节分开记。

```bash
benchmarks_v2/.bench-venv/bin/python -B benchmarks_v2/analyze.py benchmarks_v2/results/baseline_v0
benchmarks_v2/.bench-venv/bin/python -B benchmarks_v2/plot_report.py benchmarks_v2/results/baseline_v0
benchmarks_v2/.bench-venv/bin/python -B benchmarks_v2/seal_results.py benchmarks_v2/results/baseline_v0
```

只有重复数达到要求、验收范围完整且原始数据可复核的基线才封存。

## tianhuoyun 正式验机

在核对 SSH 主机密钥后登录 `tianhuoyun`，从待验收的干净交付树运行 `tools/FINAL_CHECK_RUST.sh --release-soak --keep-workdir --evidence-dir /path/to/acceptance`。使用该次验收通过的 release 产物准备独立产物目录，将 `lib_aios_native.so` 复制为 `_aios_native.so`。使用新的结果标签运行评测，并追加 `--tianhuoyun-evidence /path/to/acceptance`。

评测入口校验 N7 记录的 N0 指纹 SHA-256，并从运行时读取主机名、内核和 OS release 进行核对。源树清单和四个候选产物的 SHA-256 也须与同一份成功的 N7 结果匹配。`summary.json` 记录实测身份及 N0、N7 的摘要。省略 `--tianhuoyun-evidence` 时，结果继续标记为 `developer_measurement`。

补充的生产路径 F5 验证通过 `verify_daemon_recovery.py` 在本地模型 fixture 的第二次请求期间终止真实 `aiosd`，记录同一委派 cgroup 根上的可恢复性。该探针与 workflow host 的 ABBA 数据分开存放。

B4 可另外使用 `--context-reference state-message`，对照 LangGraph 全载荷 SQLite checkpoint 和 AutoGen 主题广播。它使用单独的参数键，历史 process-payload 数据保持原有口径。候选产物提供 NativeContextStore share 和 NativeContextReceiver 入口后，可以用 `--context-transport sealed-arena` 实测进程间 sealed fd 传递及映射字节。

### V3 评测

为 V3 产物目录额外复制 `aios-psi-preempt` 和 `aios-worker-v3`，使用 `--v3 --tag final_v3 --tracks B1 B2 B3 B4 B5A B6`。正式评测还需提供同一提交的 `--tianhuoyun-evidence`。B2 各臂使用相同的急件和后台工作、预热步骤、两核亲和性与 cgroup 上限。AIOS 启用优先级权重和 PSI 抢占，结果记录内核触发窗口、实际冻结次数、SLO 命中率、后台吞吐、WAL 合批和整批确认时间。

B4 在原生 Rust 读者持有已验证映射时读取 Tree PSS。B5A 的四个 loopback fixture 各自维护前缀缓存，命中率来自实际请求计数。B6 A0–A5 使用同一套扇出、流式请求、原生执行和急件负载，每条 ABBA 只切换一个机制。A6 单独报告 cgroup v2 一次性执行开销。

同机演进对比使用 `analyze.py <final_v3> --compare <baseline_v0>/summary.json`。主机标识摘要、内核/OS、包版本和测量上限必须相同。只有参数与配对均一致且完成全部计量块的数据进入对比。历史 B2 和单 shard B5A 使用各自的测量口径。
