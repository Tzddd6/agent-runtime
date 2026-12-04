# SymPy 单题的 mini-SWE-agent 入口

`pilot.py` 使用固定的 mini-SWE-agent 2.4.6、上游 `benchmarks/swebench.yaml` 和 `DefaultAgent`。两边共享模型、提示词、容器镜像、工作目录与工具额度。`--backend direct` 由上游 `DockerEnvironment` 运行命令。`--backend dzh` 在 mini-SWE-agent 进程中调用 DZH 的 Unix socket，沿用上游的容器生命周期和提交协议。每条命令仍使用独立 socket 连接。`--backend dzh-cli` 保留逐条启动 Python CLI 的路径供对照。

`task.json` 只包含公开的题号、仓库、初始提交和题面。每次运行启动新的断网容器，在 `/testbed` 显式检出 `task.json` 中的公开基准提交，再将 Git 历史缩为这一条提交并删除未跟踪文件。官方镜像的默认 HEAD 可以是基准之上的构建提交。最终由单独的评分进程接收补丁，评分资料由实验管理员保管。

在原生 openEuler 的实验目录内，用 Python 3.11 安装依赖并加载相同的容器镜像。固定回放和分段验证使用下面的精简依赖锁。

```bash
python3.11 -m pip install --no-deps --target ./site -r requirements-validation.lock
export DZH_PYTHON=python3.11
chmod +x run-pilot
export DZH_DOCKER=/path/to/docker
export DZH_SOCKET=/path/to/dzh/run/scheduler.sock
image='swebench/sweb.eval.x86_64.sympy_1776_sympy-20590:latest'
./run-pilot --image "$image" --backend direct --mode replay --run-id direct-replay-1
./run-pilot --image "$image" --backend dzh --mode replay --run-id dzh-replay-1
```

真实模型路径需要完整的 `requirements.lock` 和已配置的回环转发。`MODEL_ID` 和 `SWE_MODEL_BASE_URL` 分别指定模型和服务地址。转发临时令牌由 shell 的 `SWE_MODEL_API_KEY` 或上一级私有文件 `.relay-token` 提供，任务容器不挂载主机目录，也不会接收该变量。

```bash
python3.11 -m pip install --upgrade --target ./site -r requirements.lock
./run-pilot --image "$image" --backend direct --mode agent --run-id direct-agent-1
./run-pilot --image "$image" --backend dzh --mode agent --run-id dzh-agent-1
```

每组上限为 30 次模型调用、30 个工具动作、每个模型响应最多 4096 token，容器配置为 2 CPU、4 GiB、512 个进程。运行 ID 唯一。结果存放在 `runs/<run-id>/`，包括容器与镜像 ID、初始源码树摘要、工具执行时刻、退出码、mini 原始轨迹和提交的补丁。固定操作序列不调用模型，用它核对两条执行路径的返回值和跨命令文件状态。原始轨迹适用于内部核验，向评委展示时可选用回执和官方判分。

## 分段验证

启动 DZH broker 时设置 `DZH_WORKFLOW_STATE` 为同一用户可写的持久文件路径。分段验证通过现有 mini 入口提交整份计划，由 broker 调度、保存回执并发布完整报告。每段应是能用相同初始工作树和补丁独立重跑的验证命令，例如一个测试文件或测试目录。各段必须由退出码报告成功或失败，并等待自己拉起的子进程退出。

计划 JSON 如下。可选的 `deadline_ms` 是 broker 从注册起算的调度截止时间。只有已测量切换成本时才设置 `restore_cost_ms`。

~~~json
{
  "segments": [
    {"command": "python bin/test sympy/core/tests/test_basic.py", "estimate_ms": 4000},
    {"command": "python bin/test sympy/core/tests/test_symbol.py", "estimate_ms": 3000}
  ]
}
~~~

~~~bash
./run-pilot --image "$image" --backend dzh --mode validation \
  --run-id sympy-verification-1 --validation-plan ./validation-plan.json \
  --validation-patch ./submission.patch --validation-timeout 600
~~~

省略补丁参数会验证公开基准。`--validation-timeout` 默认 600 秒，只限制客户端等待。验证走固定命令，无需模型中转。`validation-manifest.json` 记录稳定工作流 ID、输入摘要、补丁和实际工作树摘要以及完整命令身份。成功后 `validation-report.json` 保存 broker 已发布的各段回执和唯一发布 ID。

客户端遇到超时、传输中断或仍需回收的租约时退出，并在 `meta.json` 留下容器 ID、工作流 ID、输入摘要及 `container_preserved`。手工恢复沿用同一个 broker 持久文件和工作流 ID。先查 `status`，若旧 broker 已退出且租约仍在，应先移除该租约的旧容器再提交 `reclaim`。在新容器准备同一工作树后，用原输入摘要及同一计划注册并启动，由 broker 跳过已提交分段。若状态已完成，可直接用原输入摘要调用 `publish` 取回报告。
