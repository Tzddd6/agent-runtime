# DZH 的 mini-SWE-agent 工具入口

本目录包含可独立构建的 DZH Tool broker。`native/` 收录实验使用的冻结版调度器及依赖锁。broker 调用 `NativeSchedulerEngine::submit_identified`、Tool 派发线程及 DRF 资源准入。 [源码出处与构建说明](native/README.md)

```bash
bash build.sh
install -d -m 700 run
export DZH_DOCKER="$(command -v docker)"
export DZH_SOCKET="$PWD/run/scheduler.sock" DZH_TRACE="$PWD/run/actions.jsonl"
export DZH_SLOTS=2
./target/release/examples/swe_tool
```

普通运行使用原版 mini 的 `DockerEnvironment` 和真实容器 CLI。`../agent/run-pilot --backend dzh` 从 mini-SWE-agent 进程通过 `DZH_SOCKET` 直接提交命令，使用固定的运行 ID 和每次动作独立的 ID。`--backend dzh-cli` 可复现每次启动本目录 `dzh-docker` 的旧入口。创建和销毁容器的命令直接交给工具链，每个 `exec` 动作经原生 Tool 调度，实际 Docker CLI 在资源分配后启动。容器内的启动器报告命名空间 PID，再以 `exec` 执行 mini 原始解释器和参数。启动标记在返回给 mini 前剥离。若上层放弃等待，执行器仍等实际 CLI 退出后才归还槽。工作进程在容器内自行创建的后台进程遵循该容器的清理语义。

`actions.jsonl` 中的每组事件共享运行 ID、动作 ID、命令摘要和 DZH syscall ID。可按顺序查看排队、资源分配、宿主容器 CLI PID、容器内 PID、命令退出、调度器完成回执及已占用资源向量。该向量用于执行槽的逻辑准入，实际容器的内核资源限制由两组共用的容器参数设置。

验证适配器时用 `DZH_SLOTS=1` 启动独立 broker，设置 `DZH_CONTAINER` 指向一个安装有 `sh` 和 `sleep`、且具有可写 `/tmp` 的无网络临时容器（极简镜像可使用 `--tmpfs /tmp`），运行 `python3 verify_transport.py`。它检查标准输出、标准错误、非零退出、mini 提交标记和两个并发调用的排队行为，不访问题目的测试或答案。

## 分段验证

启动 broker 时设置 `DZH_WORKFLOW_STATE` 指向当前用户独占的持久状态文件，设置 `DZH_WORKFLOW_POLICY` 为 `fifo`、`segment-fifo`、`edf` 或 `dzh`。mini-SWE-agent 入口支持 `--mode validation`，通过同一 socket 提交完整、有序、可重复执行的验证计划。普通工具调用仍使用原有协议。

broker 在执行前同步保存分段租约，校验执行结果和容器进程边界后提交回执，再归还原生 Tool 槽。broker 重启会识别未提交租约，拒绝新任务派发，直到监督方删除原容器并确认回收。监督方可用新容器重新注册相同输入和命令，下一段从已提交回执推进。只接受隔离、禁网且无挂载的容器。这个恢复协议适用于显式分段验证。

`workflow_choice` 记录调度时的候选集合、截止时间、耗时估计与选择理由。`workflow_lease`、`workflow_boundary`、`workflow_committed`、`workflow_published` 可关联同一组原生 Tool 事件。发布返回持久逻辑 ID，重复读取返回已有结果。原型状态文件由单 broker 持有，原子快照每次同步落盘。
