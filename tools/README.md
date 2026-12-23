# 构建、验收与诊断工具

[文件清单](verify_tree.py) · [离线验收](check_submission.sh) · [工程复判](validate_native_engineering.py) · [断点恢复](verify_wal_crash_recovery.py)

初次使用从[离线复验](../docs/ACCEPTANCE.md)开始。论文数据和各批次的脚本哈希由[实验索引](../experiments/README.md)管理。

| 使用场景 | 程序 | 输入或前提 |
|---|---|---|
| 核对源码 | [verify_tree.py](verify_tree.py) | 构建前的干净目录及 FILES.sha256 |
| 复算随附结果 | [experiments/verify.py](../experiments/verify.py) | 已保存的原始记录，无需联网 |
| 离线测试 | [check_submission.sh](check_submission.sh) | Linux 用户级 systemd、委派 cgroup v2、预装的测试环境 |
| 隔离与回收 | [test_linux_hardening.py](test_linux_hardening.py) | 进程数、32 路启动、混合故障、清理失败隔离四项 |
| 工程交付 | [validate_native_engineering.py](validate_native_engineering.py) | 订单修复、并发提交及下载复测 |
| 发布恢复 | [nn/recovery.sh](nn/recovery.sh) | 四项兼容校验和 [WAL 故障注入](verify_wal_crash_recovery.py) |
| 离线发行 | [package_offline_release.py](package_offline_release.py) · [生命周期验证](verify_offline_release_lifecycle.sh) | 后者接收已构建的发行目录和全新安装路径 |
| 专用测量 | [测试机](nn/IMPACT.md) · [在线实验](live/README.md) | 需要对应的测试环境。在线实验可能产生费用 |

## 专项诊断

- [DAG 协调](benchmark_native_dag.py)比较串行与四分支并行，使用固定等待任务。报告输出到运行目录的 `reports/`，请在测试副本执行。
- [SDK 交错对照](benchmark_native_sdk_abba.py)比较两个服务二进制，使用本地响应，输入为两份二进制路径与 `--out`。
- [到达速率矩阵](bench_deadline_matrix.py)调用[分段计时](benchmark_concurrency_segments.py)。这套固定工程压测与七组实验的样本分开。
- [原生验收](FINAL_CHECK_RUST.sh)包含早期测试机的专用性能门槛。脚本名中的阶段号对应测试协议。原生验收和恢复检查仍会调用 [R6.7 兼容检查](verify_r67_all4_features.py)。

旧版双层交付包校验器、独立外部题库驱动和另一套早期 Linux 加固脚本保留在精简前的 Git 历史中。当前的四项隔离检查统一使用 `test_linux_hardening.py`。

旧版 Phase 6 验收模拟器以 111 项和三臂冒烟为固定条件，已随旧版留在 Git 历史中。当前入口的命令行保护检查见 [test_check_submission.py](tests/test_check_submission.py)。清单、篡改、权限、资源组及失败退出另有独立测试。
