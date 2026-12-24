# 实验复核与工具目录

[图 6-1 至 6-12](../REPORT.md) · [第 3 章系统设计](../docs/TECHNICAL_REPORT.md) · [第 8.4 节 AI 使用说明](../docs/AI_USAGE.md)

在仓库根目录执行，先核对源码清单，再构建。演示页面位于 [本机控制台](http://127.0.0.1:18892/console/)，[启动命令](../README.md#运行一次工程修复)。

~~~bash
sha256sum -c --quiet FILES.sha256
python3 -B experiments/verify.py
~~~

[复核入口](verify.py)按第 9 章保留的路径查找材料。实验主机二进制不随源码分发。脚本会报告采集后已知的源码差异，不改变原始门槛。

| 测量 | 原始材料 | 审计程序 |
|---|---|---|
| 系统测量与跨机验证 | [v2_formal](../docs/data/v2_formal/) | [系统审计](../tools/verify_v2_evidence.py) |
| 应用批量 | [v3_formal](../docs/data/v3_formal/) | [应用审计](../tools/verify_v3_evidence.py) |
| 架构对照 | [nn_v4_4_arch](../docs/data/v4_2_arch_comparison/nn_v4_4_arch/) | [架构审计](../tools/verify_v4_2_arch.py) |
| 七张补充表 | [原始表](../docs/data/) | [表格复算](../tools/check_results.py) |

默认检查系统测量中的第二主机复现。加上 --include-systems 会检查早期两轮完整系统数据，预期非零退出。第二轮 suite1a 仅记录 1,172 / 2,351 次重校验，[历史审计未通过](../docs/data/v2_formal/audit_report_v2.json)。应用批量中的 2,351 次重校验属于另一批实验。

[论文与图表索引](../REPORT.md) · [完整测试和构建](../README.md#复核与测试)

## 分项重算的范围

推荐先运行 `python3 -B experiments/verify.py`。它先比对预注册脚本摘要，只放行已知差异（系统测量 1 项、应用批量 3 项），再调用分项工具。以下单跑命令仅核对归档数据，不核对未随仓分发的实验机二进制，也不执行统一入口的脚本差异检查。

~~~bash
d=docs/data/v2_formal
python3 -B tools/verify_v2_evidence.py --root "$d/host2_repro" --prereg "$d/preregistration_v2.json" --host2-only --skip-binary-files --skip-script-hash-check
d=docs/data/v3_formal
python3 -B tools/verify_v3_evidence.py --root "$d" --prereg "$d/preregistration_v3_7.json" --skip-binary-files --skip-script-hash-check
~~~

第一条仅覆盖第二主机。查看全量历史门槛用 `python3 -B experiments/verify.py --include-systems`，预期会报告上述重校验覆盖不足。

## 分步复核与测试

报告代码 9-2 第 4 步使用默认告警级别。完整回归前请先按[回归环境](#回归环境)准备依赖。

报告代码 9-2 的架构对照命令和补充表核对如下。架构对照应返回 `"passed": true`。

~~~bash
python3 -B tools/verify_v4_2_arch.py --run-dir docs/data/v4_2_arch_comparison/nn_v4_4_arch --prereg docs/data/v4_2_arch_comparison/preregistration_v4_4_arch.json --skip-binary-files
python3 -B tools/check_results.py
~~~

## 回归环境

**交付版复测记录**　论文原验收记录为 738 项全部通过。提交版在 openEuler 24.03 LTS SP4 上复测时，Rust 440 项、Python 295 项通过，合计 735 项通过、0 项失败。另有 3 项因缺少仓库外的 RC2、RC3 历史验收目录而跳过，未计入通过数。

以下对应代码 9-2 第 4、5 步。先核验清单，再在 Linux x86-64 的独立构建副本根目录操作。推荐 openEuler 24.03 LTS，准备 C 编译器、Rust、Python 3.11 以上及对应开发头文件。下列命令使用 Bash 和独立虚拟环境。安装 Python 依赖需要软件源；离线机器须预先准备匹配平台和解释器的 wheel 目录，并将 pip 参数换为 `--no-index --find-links "$WHEEL_DIR" -r baselines/langgraph/requirements.lock`。只复算归档数据可跳过本节。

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

- Rust 1.100.1 会对调度器中的 `fetch_update` 给出弃用告警。额外的严格检查 `(cd rust && RUSTFLAGS="-D warnings" cargo test --workspace --frozen)` 在此版本上会停止编译。默认回归通过不代表严格检查通过。
- Python 测试前把同一构建生成的 `rust/target/release/lib_aios_native.so` 以 `_aios_native.so` 为名放入专用虚拟环境的 site-packages。Linux 资源限制测试需要通过 `AIOS_TEST_CGROUP_ROOT` 指定已委派的 cgroup v2 子树。仅在确认内核不支持 Landlock 时，按[执行边界](../docs/NN_ARCHITECTURE.md#执行边界)配置兼容路径。
- `tools/nn/test_accept_readback.py` 的三项历史回读测试使用仓库外的 RC2、RC3 验收目录。缺少原始材料时按测试自身规则跳过，跳过项不计为通过。

## 工具分类

日常复核只需本页顶部的两条命令。下表中的历史脚本按原实验用途归档，部分需要外部题集、模型服务或指定主机环境，默认核查不会启动它们。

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
| [legacy](../tools/legacy/) | 早期阶段验证与 NUC 回归 |

### 历史脚本索引

**本机性能与策略对照**

[bench_deadline_matrix.py](../tools/benchmarks/bench_deadline_matrix.py) · [benchmark_concurrency_segments.py](../tools/benchmarks/benchmark_concurrency_segments.py) · [benchmark_native_dag.py](../tools/benchmarks/benchmark_native_dag.py) · [benchmark_native_sdk_abba.py](../tools/benchmarks/benchmark_native_sdk_abba.py) · [benchmark_queue_and_baseline.py](../tools/benchmarks/benchmark_queue_and_baseline.py) · [benchmark_ablation_vs_app_framework.py](../tools/benchmarks/benchmark_ablation_vs_app_framework.py)

**历史外部题集与跨框架对照**

[benchmark_agentbench_os.py](../tools/workloads/benchmark_agentbench_os.py) · [benchmark_bare_vs_runtime_attribution.py](../tools/workloads/benchmark_bare_vs_runtime_attribution.py) · [benchmark_expanded_github_suite.py](../tools/workloads/benchmark_expanded_github_suite.py) · [benchmark_tau2_airline.py](../tools/workloads/benchmark_tau2_airline.py) · [benchmark_tau_native.py](../tools/workloads/benchmark_tau_native.py)

**历史模型服务、修复与策略实验**

[benchmark_engineering_deepseek.py](../tools/model_runs/benchmark_engineering_deepseek.py) · [benchmark_real_model_service.py](../tools/model_runs/benchmark_real_model_service.py) · [benchmark_repair_and_harmony_live.py](../tools/model_runs/benchmark_repair_and_harmony_live.py)

**浏览器交互与下载复测**

[playwright_e2e_runner.js](../tools/browser/playwright_e2e_runner.js) · [run_playwright_e2e_acceptance.py](../tools/browser/run_playwright_e2e_acceptance.py) · [validate_native_chat_browser.js](../tools/browser/validate_native_chat_browser.js) · [validate_native_engineering_browser.js](../tools/browser/validate_native_engineering_browser.js)

**早期阶段验证与 NUC 回归**

[nuc_integrated_regression.sh](../tools/legacy/nuc_integrated_regression.sh) · [nuc_standalone_records.py](../tools/legacy/nuc_standalone_records.py) · [phase4_model_service_smoke.py](../tools/legacy/phase4_model_service_smoke.py) · [phase5_engineering_compat.py](../tools/legacy/phase5_engineering_compat.py) · [phase6_test_linux_hardening.py](../tools/legacy/phase6_test_linux_hardening.py)
