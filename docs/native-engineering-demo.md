# 从测试失败到交付 ZIP

按[启动步骤](../README.md#运行一次工程修复)构建并启动本地服务。使用新的数据目录，保持 `AIOS_ENGINEERING_ONLINE=0`。本演示只执行仓内受控样例，补丁来自固定参考实现，模型调用为零。

## 演示时看什么

1. 打开[控制台](http://127.0.0.1:18892/console/)，提交 `order_service`。原工程会出现预期的测试断言失败。观察诊断和测试文件摘要核查两个分支。
2. 工作流使用参考补丁修复价格、退款和运费三个源码文件。评审节点核对修复后的公开和保留测试、测试文件摘要以及源码树摘要。
3. 查看两个执行者的 PID 与回收状态。若在启动命令中配置了 `--cgroup-root`，还要核对实际的 `cgroup_path` 与 `enforcement`。未委派时不能宣称 cgroup 限额生效。
4. 下载 ZIP，在新目录解包，运行 `python3 -B -m unittest discover -s tests -v`。下载包提供三个公开用例。保留用例仅由判题环境执行。

## 自动检查恢复

[核验器](../tools/validate_native_engineering.py)自行启动临时服务，在 ZIP 发布后注入中断。重启后先检查未完成任务的下载受阻，再用同一个 `resume_job_id` 恢复，核对 ZIP 摘要、文件修改时间和发布计数。已存在且通过核验的交付物应直接复用。这一检查针对发布窗口，不能验证在途进程接管。

```bash
python3 -B tools/validate_native_engineering.py \
  --binary rust/target/release/aiosd --concurrency-check
```

有委派权限时追加 `--cgroup-root "$AIOS_CGROUP_ROOT"`，指向本次专用、可创建子组的 cgroup v2 目录。通用 worker、Python 判题与 ZIP 复验的保护范围见[执行边界](NN_ARCHITECTURE.md#执行边界)。

## 接入真实模型时的差别

在线工程修复还需显式配置模型服务、工程判题器和委派子树。模型只收到允许编辑的工程内容、任务约束和公开测试信息。未能确认调用结果时不能盲目重试。本轮[真实模型实验](../tools/live/README.md)使用另一项发布审计工作负载，其数字不代表模型自动修复代码的成功率。
