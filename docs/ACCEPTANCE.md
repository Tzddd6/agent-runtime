# openEuler 复验手册

[项目首页](../README.md) · [七组实验](../experiments/README.md) · [工具索引](../tools/README.md)

## 选择入口

| 目的 | 条件 | 入口 |
|---|---|---|
| 核对文件并复算历史记录 | Python 3.11+，标准库 | 下方两条命令 |
| 命令行修复订单 | Linux x86-64，Rust 稳定版、Cargo、GCC、G++、Python 开发包 | [离线演示](../README.md#运行一次工程修复) |
| 重新构建、测试、注入故障 | 上述工具，用户级 systemd、cgroup v2 委派、私有网络命名空间、已准备的 Python 测试环境 | [离线检查脚本](../tools/check_submission.sh) |

从解压目录或 Git 仓库根目录执行。脚本检查所有文件，先核对干净源码，再开始构建。Git 元数据不计入清单。不要把虚拟环境、下载的依赖、录屏或测试日志放进交付目录。

```bash
python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py
```

第一条要求 `ok=true`。第二条复算架构、应用、本版保留的系统套件，列出当前源码与采集时的差异，未核验历史主机的二进制本体。按[历史归档说明](../experiments/README.md#历史审计限制)复核旧两轮记录时会因[历史记录缺口](DEVELOPMENT.md#服务重启后的重校验计数)返回非零。保留这次失败的完整记录。

## 准备完整回归环境

随源码提供 Cargo 依赖。Python 的第三方依赖用于完整回归和 LangGraph 对照，命令行固定补丁演示不依赖云端模型。先在相同 Python 小版本、处理器架构与兼容 Linux 环境中准备 wheel，带入测试机，放在仓库外。以下示例使用 Python 3.11。

```bash
# 联网准备阶段
python3 -m pip download --only-binary=:all: -r baselines/langgraph/requirements.lock -d ../wheels
# 测试机离线安装阶段
python3 -m venv ../nn-env
source ../nn-env/bin/activate
python3 -m pip install --no-index --find-links=../wheels -r baselines/langgraph/requirements.lock
python3 -m pip check
```

请使用普通用户。确认 `systemctl --user` 可用，CPU、memory 和 pids 控制器可委派。PDF 用例需可用的 `pdftotext` 或 PyMuPDF。测试机需留出构建空间。完整回归从同一构建目录加载 ABI3 扩展，检查共享内存和 IPC。默认工作目录为 `/var/tmp`，可用 `VIEG_TMPDIR` 选择仓库外的可写目录。

```bash
bash tools/check_submission.sh
```

如果已确认目标内核的 Landlock 返回 ENOSYS，可使用 `AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS=1 bash tools/check_submission.sh`，保留命名空间、资源限制与其余检查，并在报告中注明环境。其他错误应保留并排查。

## 检查结果

构建和动态回归使用仅含回环接口的网络命名空间。脚本在新的测试副本内从空 Cargo 缓存构建，打印证据目录。现场复验不发起云端付费请求。检查每阶段的退出状态及以下文件。

- `manifest.json` 与 `binaries.sha256` 绑定输入文件及产物。记录 Git 提交或源码归档的 SHA-256。
- `rust.log` 与 `python.log` 列出测试和跳过原因。Python 范围为 `tests`、`tools/live`、`tools/nn`，另有专项工具自测位于 `tools/tests`。缺少二进制导致的跳过不能记作通过。
- `chat.log` 检查流式传输、取消、断连和重启。`engineering.log` 记录受控工程修复、下载复测和并发提交，`order.zip` 是本次下载的产物。`hardening.json` 记录四项 cgroup 检查。60 轮为日常检查，历史长稳实验单列。
- `wal.json` 记录六个受控断点。逐点核对发布次数、恢复前后的服务请求及下载 ZIP 复验结果。它和[架构对照中的 SIGKILL 实验](../experiments/comparison/#进程崩溃与恢复)是不同实验。

需要重新测量实验数据时，按[实验索引](../experiments/README.md)选择对应负载和批次。在线模型、分臂费用和硬件条件不由这次离线回归替代。
