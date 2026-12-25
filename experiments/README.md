# 实验复核与工具目录

[图 6-1 至 6-12](../REPORT.md) · [第 3 章系统设计](../docs/TECHNICAL_REPORT.md) · [第 8.4 节 AI 使用说明](../docs/AI_USAGE.md)

在仓库根目录执行，先核对源码清单，再构建。演示页面位于 [本机控制台](http://127.0.0.1:18892/console/)，[启动命令](../README.md#运行一次工程修复)。

~~~bash
sha256sum -c --quiet FILES.sha256
python3 -B experiments/verify.py
~~~

[统一入口](verify.py)先检查预注册脚本摘要，再复算归档数据。实验机二进制未随仓库分发。

| 测量 | 原始材料 | 审计程序 |
|---|---|---|
| 系统测量与跨机验证 | [v2_formal](../docs/data/v2_formal/) | [系统审计](../tools/verify_v2_evidence.py) |
| 应用批量 | [v3_formal](../docs/data/v3_formal/) | [应用审计](../tools/verify_v3_evidence.py) |
| 架构对照 | [nn_v4_4_arch](../docs/data/v4_2_arch_comparison/nn_v4_4_arch/) | [架构审计](../tools/verify_v4_2_arch.py) |
| 七张补充表 | [原始表](../docs/data/) | [表格复算](../tools/check_results.py) |

系统测量默认只检查第二主机的复现数据。早期第二轮 `suite1a` 只记录了 1,172/2,351 次重校验，[该项未通过](../docs/data/v2_formal/audit_report_v2.json)。[应用批次](../docs/data/v3_formal/audit_report_v3.json)的 2,351 次重校验独立统计。

[论文与图表索引](../REPORT.md) · [完整测试和构建](../README.md#复核与测试)

## 分项重算的范围

统一入口允许四处已知脚本差异（系统测量 1 项、应用批量 3 项）。下列命令仅核对归档数据，跳过实验机二进制与脚本摘要检查。

~~~bash
d=docs/data/v2_formal
python3 -B tools/verify_v2_evidence.py --root "$d/host2_repro" --prereg "$d/preregistration_v2.json" --host2-only --skip-binary-files --skip-script-hash-check
d=docs/data/v3_formal
python3 -B tools/verify_v3_evidence.py --root "$d" --prereg "$d/preregistration_v3_7.json" --skip-binary-files --skip-script-hash-check
~~~

第一条命令仅覆盖第二主机。运行 `python3 -B experiments/verify.py --include-systems` 可查看两轮完整系统审计，因上述重校验缺口，预期返回非零退出码。

## 分步复核与测试

报告代码 9-2 的第 4、5 步需要先准备[回归环境](#回归环境)。

报告代码 9-2 的架构对照命令和补充表核对如下。架构对照应返回 `"passed": true`。

~~~bash
python3 -B tools/verify_v4_2_arch.py --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json --skip-binary-files
python3 -B tools/check_results.py
~~~

## 回归环境

交付版在 openEuler 24.03 LTS SP4 上复测，Rust 440 项、Python 295 项通过，合计 735 项通过、0 项失败。`tools/nn/test_accept_readback.py` 中 3 项测试依赖仓库外的历史验收目录（RC2、RC3），缺少目录时按规则跳过。论文原验收记录为 738 项通过。

只复算归档数据可跳过本节。完整回归使用 Linux x86-64、Bash、C 编译器、Rust、Python 3.11 或更高版本及对应开发头文件。先在干净副本中核验清单，再从仓库根目录构建和安装扩展。

默认安装从软件源获取 Python 依赖。离线安装时，先在 `$WHEEL_DIR` 备好匹配平台和解释器的 wheel 文件，将下面的 pip 安装命令替换为 `python3 -m pip install --no-index --find-links "$WHEEL_DIR" -r baselines/langgraph/requirements.lock`。

~~~bash
VIEG_VENV="$(mktemp -d)/venv"
python3 -m venv "$VIEG_VENV"
source "$VIEG_VENV/bin/activate"
python3 -m pip install -r baselines/langgraph/requirements.lock
export CARGO_TARGET_DIR="$PWD/rust/target"
export PYO3_PYTHON="$(command -v python3)"
(cd rust && cargo test --workspace --offline --locked)
(cd rust && cargo build --release --workspace --offline --locked)
(cd rust && cargo build --release --offline --locked -p aios-web --example live_admission)
site_dir="$(python3 -c 'import sysconfig; print(sysconfig.get_path("platlib"))')"
install -m 755 "$CARGO_TARGET_DIR/release/lib_aios_native.so" "$site_dir/_aios_native.so"
python3 -B -c 'import _aios_native, langgraph, openai, pytest'
~~~

工作区构建包含 `aios-py`。确认上面的导入成功，并将 `AIOS_TEST_CGROUP_ROOT` 设为测试账号可用的专用委派子树，再在同一个终端运行：

~~~bash
: "${AIOS_TEST_CGROUP_ROOT:?请先设置 cgroup v2 委派子树}" && python3 -B -m pytest tests tools/live tools/nn -p no:cacheprovider -q -rs
~~~

- Rust 1.100.1 会对调度器中的 `fetch_update` 给出弃用告警。额外的严格检查 `(cd rust && RUSTFLAGS="-D warnings" cargo test --workspace --frozen)` 在此版本上会停止编译。
- Python 测试必须使用同次构建的 `_aios_native.so`。上面的安装命令将它放入虚拟环境的 site-packages。Linux 资源限制与 Landlock 兼容条件见[执行边界](../docs/NN_ARCHITECTURE.md#执行边界)。

## 工具分类

下表按用途列出历史脚本。部分脚本依赖外部题集、模型服务或特定主机环境，默认离线复核不会执行。

| 入口 | 用途 |
|---|---|
| [tools](../tools/) | 交付清单、分项审计、订单复测、发布恢复和原有脚本依赖的入口 |
| [live](../tools/live/) · [nn](../tools/nn/) | 正式实验驱动及探针。保留预注册时的文件名与层级 |
| [benchmarks_v2](../benchmarks_v2/) | 独立离线基准和判题 |
| [tests](../tests/) · [工具自测](../tools/tests/) | 工程回归和验收程序自身的测试 |
| [benchmarks](../tools/benchmarks/) | 本机性能与策略对照 |
| [workloads](../tools/workloads/) | 历史外部题集与跨框架对照 |
| [model_runs](../tools/model_runs/) | 历史模型服务、修复与策略实验 |
| [browser](../tools/browser/) | 浏览器交互与下载复测 |
| [legacy](../tools/legacy/) | 早期阶段验证与 openEuler 实机回归 |

### 历史脚本索引

**本机性能与策略对照**

[bench_deadline_matrix.py](../tools/benchmarks/bench_deadline_matrix.py) · [benchmark_concurrency_segments.py](../tools/benchmarks/benchmark_concurrency_segments.py) · [benchmark_native_dag.py](../tools/benchmarks/benchmark_native_dag.py) · [benchmark_native_sdk_abba.py](../tools/benchmarks/benchmark_native_sdk_abba.py) · [benchmark_queue_and_baseline.py](../tools/benchmarks/benchmark_queue_and_baseline.py) · [benchmark_ablation_vs_app_framework.py](../tools/benchmarks/benchmark_ablation_vs_app_framework.py)

**历史外部题集与跨框架对照**

[benchmark_agentbench_os.py](../tools/workloads/benchmark_agentbench_os.py) · [benchmark_bare_vs_runtime_attribution.py](../tools/workloads/benchmark_bare_vs_runtime_attribution.py) · [benchmark_expanded_github_suite.py](../tools/workloads/benchmark_expanded_github_suite.py) · [benchmark_tau2_airline.py](../tools/workloads/benchmark_tau2_airline.py) · [benchmark_tau_native.py](../tools/workloads/benchmark_tau_native.py)

**历史模型服务、修复与策略实验**

[benchmark_engineering_deepseek.py](../tools/model_runs/benchmark_engineering_deepseek.py) · [benchmark_real_model_service.py](../tools/model_runs/benchmark_real_model_service.py) · [benchmark_repair_and_harmony_live.py](../tools/model_runs/benchmark_repair_and_harmony_live.py)

**浏览器交互与下载复测**

[playwright_e2e_runner.js](../tools/browser/playwright_e2e_runner.js) · [run_playwright_e2e_acceptance.py](../tools/browser/run_playwright_e2e_acceptance.py) · [validate_native_chat_browser.js](../tools/browser/validate_native_chat_browser.js) · [validate_native_engineering_browser.js](../tools/browser/validate_native_engineering_browser.js)

**早期阶段验证与 openEuler 实机回归**

[nuc_integrated_regression.sh](../tools/legacy/nuc_integrated_regression.sh) · [nuc_standalone_records.py](../tools/legacy/nuc_standalone_records.py) · [phase4_model_service_smoke.py](../tools/legacy/phase4_model_service_smoke.py) · [phase5_engineering_compat.py](../tools/legacy/phase5_engineering_compat.py) · [phase6_test_linux_hardening.py](../tools/legacy/phase6_test_linux_hardening.py)
