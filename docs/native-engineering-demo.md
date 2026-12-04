# 独立 aiosd 的离线工程修复演示

`aiosd` 启动后由 Rust 原生工作流接收 `order_service` 任务。运行工程演示需要在启动时指定本地可信的 Python 解释器和项目源码目录。Python 在隔离测试 Worker 内运行已有 AST 规则及 `unittest`；浏览器、API、调度、记录和打包由 `aiosd` 提供。

```bash
AIOS_ENGINEERING_PYTHON=/usr/bin/python3 \
AIOS_ENGINEERING_ROOT="$(pwd -P)" \
    ./rust/target/debug/aiosd --port 18892 --data-dir /tmp/aios-native-engineering
```

运行前将同版 `aios-worker` 放在 `aiosd` 旁。控制台地址为 `http://127.0.0.1:18892/console/`。使用委派好的 Linux cgroup v2 目录时传入 `--cgroup-root <attempts>`，可在 Worker 回执中核对 PID、cgroup 和回收状态。

1. 工作流先执行原版公开与保留测试，要求观察到真实的公开断言失败。
2. 诊断与测试文件哈希审计各自执行。诊断结果交给固定补丁节点，审计结果留到汇合点复核。
3. 独立测试 Worker 对固定补丁运行公开与保留测试。评审节点检查两个结果、测试文件哈希、三个变更文件和运行过的源码树哈希。
4. Rust 以原子方式创建 ZIP，读回复核后更新下载状态。下载内容包含通过测试的三个源码文件和公开测试，可以解压至新目录复测。

固定补丁来自同一份受控公开演示的参考修复；离线运行没有供应商调用。恢复需显式提交同一工程的 `resume_job_id`。已经提交的检查点结果可复用，相同的 ZIP 只读回核验。保存为执行中且无法确认旧测试进程状态的节点会阻止自动恢复。

独立服务最多接收四个同时执行的工程。每个工程内部的 Worker 上限由表单选择，所有工程共享 DRF 容量。测试 Worker 保留各自的进程与 cgroup 回执。

```bash
python3 -B tools/validate_native_engineering.py \
    --binary rust/target/debug/aiosd \
    --cgroup-root "$AIOS_CGROUP_ROOT" \
    --concurrency-check
```

验收脚本用独立进程跑解包后的公开测试，并模拟 ZIP 已落盘、任务完成状态尚未落盘的状态来检验幂等恢复。该项模拟检验不覆盖测试进程正在执行时的突然退出。

## 受控真实模型模式与公平对照

真实模型节点的提示输入来自受控目录，包括业务约束、原始三个文件、公开测试及通过、失败和报错数量。当前提示与 Python `runtime/engineering_protocol.py` 的首轮结构有差异。对照实验需要让 Runtime 与直接编排共用同一份消息，避免把提示改动造成的质量、耗时和 token 变化混入框架对照。

候选模型节点只输出一个带 `files` 字段的 JSON 对象。限制响应为 128 KiB，并核对匹配三个允许编辑的文件名。路径规则、AST、公开及保留测试和 Worker 回收确认沿用现有执行者。参考补丁、保留测试源码、供应商密钥和底层进程详情需排除在模型请求之外。对照的每个工程可锁定供应商配置、温度、单次 4096 输出额度以及调用上限 1。真实用量直接取供应商回执并与框架预留预算分开保存。

WAL 在调用前记录模型节点已开始，工程账本预留一次调用和 4096 输出 token。完成时依供应商回执记录用量、提示签名和候选补丁。遇到超时、断网或进程退出造成调用结果不确定时停止自动重试。后续实验在 NUC 同时固定并观测在途并发、截止时间和判分器，分别衡量每批通过数量、供应商耗时、框架耗时、输入及输出 token。
