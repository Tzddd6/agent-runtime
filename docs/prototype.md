# 竞赛雏形的运行与复测

从仓库根目录执行以下命令。需要 Linux、Rust 与 C 编译器、系统的 `/usr/bin/python3`。测试会在临时状态目录启动真实服务，使用环回网络。固定候选是仓库里的订单服务参考实现，三份源文件分别处理计价、运费和退款，四个验证组实际执行 3 条公开用例和 2 条留出用例。首次获取 Rust 依赖需要网络。

```bash
cargo build --locked --release
python3 -B tests/engineering_queue_e2e.py
python3 -B tests/segmented_verification.py
python3 -B benchmarks/http_delivery.py --segmented --jobs 8 --arrival-ms 25 --output /tmp/delivery.json
```

## 在工作台查看同一个任务

```bash
target/release/rust-runtime serve 8766 --state ./state
```

打开分组演示可以直接提交已选好的订单任务，在同一详情页查看队列等待和四组验证进度。通过命令行演示时，在另一终端运行下例，保存响应中的 `id`。通过 `GET /api/jobs/{id}` 查询状态和执行证据，通过 `GET /api/jobs/{id}/download` 取得完成的交付包。[本机分组演示](http://127.0.0.1:8766/console/?preset=engineering&demo=segments)

```bash
curl --fail-with-body -sS http://127.0.0.1:8766/api/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: orders-demo-1' \
  -d '{"preset":"engineering","project":"order_service","deterministic_stub":true,"segmented_verification":true,"deadline_ms":30000}'
```

工程作业默认为 2 个活动名额、16 个等待位，分别用 `AIOS_ENGINEERING_SLOTS` 和 `AIOS_ENGINEERING_QUEUE_LIMIT` 配置。节点层另受共享调度器 `AIOS_WORKFLOW_SLOTS` 约束。文档短任务和工程作业可以同时进入该调度器。任务详情提供进队原因、入队时的位置和实际等待毫秒数。相同幂等键和相同请求可取回原作业，键冲突返回 409，满载返回 429。作业历史回收后，重试原键返回 410。幂等键与请求摘要随该状态库保留，当前没有到期清理。对于尚未启动的作业，服务重启后从 SQLite 继续派发。已启动的外部操作按照检查点和回执核对重放条件。

## 看清让槽与恢复

在单槽争用测试中，短任务在两组长验证之间获得槽位。每个组都在受控的 Python 工作进程执行。事件能对应到运行的组、工作进程和每次尝试。分段验证目前用于受控多文件项目，通过 `segmented_verification` 开启。默认路径保留整段验证。

`tests/segmented_verification.py` 检查两种中断。其一，在第二组 verifier 已经启动时终止 CLI 协调进程，确认子进程退出，再用原状态恢复。四组预期尝试次数为 `[1,2,1,1]`。其二，通过正式工程 API 在第四组启动边界中断，重启服务并对原作业调用 `POST /api/jobs/{id}/resume`，核查前三组各执行一次，恢复阶段模型调用为零，独立校验最终 ZIP。回执只证明这里的受控本地操作。恢复成本与 Linux 压力参与调度的策略留待后续消融实验。[技术设计和验收目标](../TECHNICAL_INNOVATION_SDD.md)

## 两个可复现的对照

**交付实验。** `benchmarks/http_delivery.py` 按计划到达时刻独立提交请求。它对两版 CP 和 DZH 下载的 ZIP 使用同一套校验：逐文件比对 SHA-256、校验确定性源树、重新运行仓库的公开和留出订单用例。按时率以全部到达请求为分母，截止计时包含客户下载和独立验收。服务返回的 `deadline_met` 计到服务端完成。每个请求的调度误差、准入结果、时延和产物摘要写入 JSON。比较旧 CP 时保留默认的客户端截止时间。传 `--send-deadline` 可以单测支持服务端截止时间的版本。

```bash
python3 -B benchmarks/http_delivery.py --binary /path/to/frozen/rust-runtime --label cp-frozen --output /tmp/cp.json
python3 -B benchmarks/http_delivery.py --dzh-root /path/to/extracted-dzh --label dzh --output /tmp/dzh.json
python3 -B benchmarks/compare_http.py --cp-binary /path/to/frozen/rust-runtime --dzh-root /path/to/extracted-dzh --rounds 10 --output /tmp/comparison.json.gz
```

批量驱动轮换原 CP、DZH、雏形整段和雏形分段四种顺序，每轮分别启动新服务。固定两个逻辑 CPU 时，可用 `taskset -c` 选择本机允许的两个 CPU。DZH 入队要求显式服务端期限，旧 CP 工程入口不接受该字段。四路客户端统一以外部期限判断交付，P95 仅在通过独立验收的请求中统计。

**LangGraph 恢复参照。** 在可选 Python 环境中安装固定版本，在同一订单源代码和四个测试组上运行原生 StateGraph 和 SQLite checkpointer。第一进程在第二组入口收到 SIGKILL，第二进程使用原 thread ID 续跑。脚本记录每组实际启动次数和通过用例数。它测恢复正确性，输出的重启耗时含 Python 解释器和框架启动，不用于推导服务吞吐。

```bash
python3 -m venv /tmp/proj3-langgraph
/tmp/proj3-langgraph/bin/pip install langgraph==1.2.24 langgraph-checkpoint-sqlite==3.1.3
/tmp/proj3-langgraph/bin/python -B benchmarks/langgraph_recovery.py --output /tmp/langgraph-recovery.json
```

五路历史成绩来自团队的 WSL2 工作区，上游 AIOS 采用 FIFO 工具队列适配。历史驱动依赖归档时的相邻检出和外部适配脚本。独立 AOS-Bench 的完整任务流、实盘配对十轮的性能门槛仍是后续实验。[五路原始数据](../benchmarks/five-way-baseline-2026-12-03.json.gz) · [AOS-Bench](https://github.com/AOS-Bench/AOS-Bench)

## 在 openEuler 上检验内核限额

以拥有 cgroup v2 CPU、memory 和 pids 控制器委派的用户运行以下命令。测试核对实际 CPU 节流、内存与进程数事件，并检查运行时已回收每个 worker 的资源组。虚拟机应启动 unified cgroup v2 并提供可用的用户 systemd 会话。

```bash
tools/run_delegated.sh python3 -B tests/native_linux.py
```

归档标签 `archive/pre-prototype-20261203` 固定修改前的 Rust 源码，标签说明含原有分支和提交的完整映射。`archive/proj3-r6.2.1` 保留旧 Python 发布、答辩材料和当时的验收证据。

## 首轮实测 · 2026-12-03

被测代码为 `406e0d3`。每轮 8 个订单，每 25 ms 到达一个，客户端从计划到达到 ZIP 和业务测试全部通过计时，期限 30 秒。宿主机固定两个逻辑 CPU，轮换执行十轮。openEuler 24.03 LTS SP4 虚拟机分配 2 vCPU，另作一轮四路对照。两组四路对照均使用运行时资源记账，内核硬限额另作独立试验。

| 执行路径 | 宿主十轮按时交付 | openEuler 单轮按时交付 | openEuler 通过验收请求的 P95 |
| --- | ---: | ---: | ---: |
| 原 CP | 20/80 | 1/8 | 0.86 秒，仅 1 个样本 |
| DZH 冻结服务 | 80/80 | 8/8 | 1.12 秒 |
| 雏形，整段验证 | 80/80 | 8/8 | 5.18 秒 |
| 雏形，分组验证 | 80/80 | 8/8 | 5.34 秒 |

原 CP 其余请求均被入口拒绝。新队列让同一批请求全部进入并交付。DZH 在这轮 openEuler 工程负载上用时最短。宿主机按轮计算并取中位数，整段与分组的验收 P95 分别为 566 和 911 ms。下一轮可给各组分别记录工作进程启动与 SQLite 提交时间，分开衡量新增的恢复能力和对应的正常路径开销。[宿主 320 次请求](../benchmarks/results/2026-12-03/host-http.json.gz) · [openEuler 32 次请求](../benchmarks/results/2026-12-03/openeuler-http.json.gz)

启用 openEuler 的 cgroup v2 委派后，CPU 限额测试产生 11 次节流，内核记录了内存 OOM 终止和 PID 限额拒绝，回收后遗留子组为零。一次受限分组交付试验以 50 ms 间隔投放 8 个订单，全部按时验收，P95 为 18.16 秒。单槽中断试验恢复后的四组尝试次数为 `[1,2,1,1]`。同一订单和分组在宿主机 LangGraph 1.2.24 的原生 SqliteSaver 下也得到该次数。宿主和 openEuler 均通过 37 项常规 Rust 测试，另以历史 Python 参考实现通过 1 项可选兼容测试。[构建指纹、内核计数和恢复记录](../benchmarks/results/2026-12-03/verification.json)
