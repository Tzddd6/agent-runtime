# DZH 分段运行时验收方法

固定原生 openEuler 24.03 LTS SP4、SymPy 镜像、公开基准、[提交补丁](fixtures/submission.patch) 和 [原长回归日志](fixtures/regression-reference.log)。脚本记录镜像、内核、二进制和输入摘要，运行使用独立状态目录。在单机上串行占用同一实验锁，无模型请求。 [SWE-bench 评测来源](fixtures/swebench-source.json)

## 正常执行与混合负载

验证从 `run-pilot --backend dzh --mode validation` 提交。三个容器包含两个执行相同 87 文件长回归的工作流和一个真实补丁急件。先由两个长任务占满共享 cgroup 的两个执行槽，再等两个任务实际进入预先指定的测试段并提交急件。目标为达到 6 秒之内首次交付完整报告。实际父 cgroup 的限制为 2 CPU、8 GiB、1024 PID，单个容器限制 1 CPU、4 GiB、512 PID，禁网。

| 变量 | 取值 |
| --- | --- |
| 分段 | 五段粗粒度、按相同覆盖切分的十四段 |
| 到达 | 两个长任务开始首段、进入打印测试、进入组合数学测试 |
| 策略 | 工作流 FIFO、分段 FIFO、相同段边界的 EDF、DZH 剩余关键路径策略 |
| 重复 | 每个场景 4 个配对区组，四种策略在四个执行位置各出现一次 |

主指标包括急件从提交到报告的延迟与 6 秒按时率、首个可释放段边界、边界到实际派发、后台完成延迟、全体报告吞吐及父 cgroup CPU 时间。四轮 P95 用于描述本批样本。每例要求三份正确报告、真实并发峰值为 2、容器完成清理。试验门槛为急件 P95 降低至少 15%，后台 P95 与吞吐回退各至多 10%。各策略使用相同的零恢复成本，因为本试验每个工作流段间继续使用同一容器。

## 进程中断与报告恢复

对 DZH broker 注入真实 `SIGKILL`，并与原版 Docker 验证进程中断对照。三种模式为原版 Docker 全量重启、DZH 全量重启、DZH 回执续跑，共用输入和回归覆盖。DZH 两组共用原生 Tool 路径、段租约及回执机制。六种中断时刻为第二、第三、第五段执行中，第三段回执提交前和提交后，以及所有段回执已提交但尚未发布。另留无故障路径。正式设计为 7 个场景，每个 6 个匹配三元组，共 126 例。归档标明实际取得的数量，分别验收覆盖、起始顺序、已经提交段重做次数、从故障到完整报告的时间、旧容器移除和唯一发布。

## 复现

按 [集成说明](../../../integrations/swe-pilot/README.md) 安装 Python 依赖、准备 Docker 和编译 broker。混合负载需要 cgroup v2 与 systemd 用户服务的资源委派。实机数据使用 Docker 28.5.2 的镜像存储，固定镜像的配置 ID 为 `sha256:fcfe2aec281d3a1af6a71bedef4637a446bcb076e0acdec6fec03b9b25a346f2`。镜像清单摘要见 [SWE-bench 来源](fixtures/swebench-source.json)。各次运行前使用同一 Docker socket，如有必要设置 `DOCKER_HOST`。

以下从仓库根目录创建试验安装和新输出目录。每种分段和恢复矩阵使用独立的 `bundle`。

```bash
pilot="$PWD/integrations/swe-pilot"
fixtures="$PWD/benchmarks/evidence/openEuler-2026-12-04/fixtures"
root=$(mktemp -d /tmp/dzh-pilot.XXXXXXXX)
bundle=$(mktemp -d /tmp/dzh-measure.XXXXXXXX)
broker="$pilot/dzh/target/release/examples/swe_tool"
mkdir -p "$root/engine/bin" "$root/dzh" "$root/agent/settings"
ln -s "$(command -v docker)" "$root/engine/bin/docker"
ln -s "$pilot/agent/site" "$root/agent/site"
ln -s "$pilot/dzh/dzh-docker" "$root/dzh/dzh-docker"
cp "$pilot/agent/"{pilot.py,resident_dzh.py,task.json} "$root/agent/"
cp "$fixtures/"{submission.patch,regression-reference.log} "$bundle/"
```

```bash
flock -x "$root/agent/real-run.lock" \
  python3.11 -B "$pilot/measure_mixed.py" "$root" "$bundle" "$broker" \
  --rounds 4 --layout coarse --scenarios early busy long-segment \
  --policies fifo edf dzh segment-fifo
python3.11 -B "$pilot/verify_mixed.py" "$bundle"
```

细分段在另一新目录以 `--layout fine` 运行。恢复矩阵与独立核验使用以下命令。

```bash
flock -x "$root/agent/real-run.lock" \
  python3.11 -B "$pilot/measure_managed_recovery.py" "$root" "$bundle" \
  --broker "$broker" --reference "$bundle/regression-reference.log" --pairs 6
python3.11 -B "$pilot/verify_managed_recovery.py" "$bundle"
```
