# 从测试失败到交付 ZIP

按[启动步骤](../README.md#运行一次工程修复)构建服务，使用新数据目录并保持 `AIOS_ENGINEERING_ONLINE=0`。演示使用仓内样例和固定参考补丁，模型调用为零。

## 查看一次修复

1. 运行 [命令行示例](../README.md#运行一次工程修复)。验证器向 `POST /api/jobs` 提交 `order_service`，从 `GET /api/jobs/{id}` 读取原工程的失败断言及诊断和核查分支状态。
2. 补丁修改价格、退款和运费三个源码文件。评审节点核对公开和保留测试结果、测试文件摘要及源码树摘要。
3. 查看两个执行者的 PID 和回收状态。配置 `--cgroup-root` 后，核对实际 `cgroup_path` 和 `enforcement=cgroup_v2`，确认限额生效。
4. 用 `--save-zip` 保存 `GET /api/jobs/{id}/download` 的结果，解包到新目录，在其中运行 `PYTHONPATH="$PWD/src" python3 -B -m unittest discover -s tests -v`。包内有 3 个公开用例，保留用例仅在判题环境执行。

## 验证发布中断后的恢复

[核验器](../tools/validate_native_engineering.py)启动临时服务，在发布 ZIP 后注入中断。重启后下载应返回 409。用原任务 ID 作为 `resume_job_id` 恢复后，ZIP 摘要和修改时间应保持不变，恢复期间的发布次数应为 0。此项验证已发布文件的复用，在途进程接管另测。

```bash
python3 -B tools/validate_native_engineering.py \
  --binary rust/target/release/aiosd --concurrency-check
```

有委派权限时追加 `--cgroup-root "$AIOS_CGROUP_ROOT"`，指定可创建子组的专用 cgroup v2 目录。通用 worker、Python 判题与 ZIP 复验的限制见[执行边界](ARCHITECTURE.md#执行边界)。

## 使用真实模型

在线修复需要配置模型服务、工程判题器和委派子树。模型只收到允许编辑的工程内容、任务约束和公开测试信息。调用结果未知时先对账，禁止直接重试。[架构对照](../experiments/comparison/)记录了订单与库存服务的真实模型修复和 ZIP 独立复判。[在线实验工具](../tools/live/README.md)中的调度工单与工程修复分开计量。
