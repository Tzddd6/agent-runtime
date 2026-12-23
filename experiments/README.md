# 七组实验与复核记录

[复算命令](#复核范围) · [实验条件](#数据来源) · [历史审计限制](#历史审计限制)

从要验证的机制进入专题。每个专题给出实验条件、观测结果和原始记录。共享同一批输入的实验共用数据目录。

| 专题 | 验证问题 | 样本 |
| --- | --- | --- |
| [联合调度](scheduling/) | 不同资源瓶颈下，Joint 让多少任务按时完成？ | 同刻到达的 5 个作业、8 种策略各 576 个工作包 |
| [增量执行](incremental/) | 哪些结果可以复用，何时必须重算？ | 四仓库修复、32 组多模块修复、128 项规则任务 |
| [共享内存](memory/) | 多个进程读取同一上下文需要多少物理内存？ | 32 个读者共享 8 MiB 数据 |
| [进程通信](communication/) | 断连后消息能否送达？ | 1,537 条消息 |
| [崩溃恢复](recovery/) | 进程退出后能否接管任务并避免重复发布？ | 故障注入和 1,087 个系统恢复事件 |
| [安全隔离](isolation/) | 工作区、网络和共享上下文的权限是否生效？ | 应用探针、租约撤销和 300 项系统探针 |
| [架构对照](comparison/) | 相同任务下，三组系统各消耗多少调用和 Token？ | 两个仓库，各三个阶段 |

## 数据来源

产品名称与发布版本见[项目首页](../README.md)。以下各批实验使用各自冻结的构建。原始文件中的编号标识实验协议，测量值归属对应批次。

| 批次 | 运行条件 | 复核材料 |
| --- | --- | --- |
| 架构对照 | openEuler，2 vCPU、1 GiB，DeepSeek Flash，LangGraph 原生与加固两组基线 | [方案](comparison/data/preregistration_v4_4_arch.json) · [审计](comparison/data/audit_report_v4_4.json) |
| 应用批量 | openEuler，2 vCPU、1 GiB，DeepSeek Flash | [方案](data/applications/preregistration_v3_7.json) · [构建](data/applications/v3-final-build/SHA256SUMS) · [审计](data/applications/audit_report_v3.json) |
| 系统测量 | 测试主机运行 openEuler， 两轮，按实验分别采用 Step 在线调用、系统实测、合成负载或轨迹回放 | [方案](data/systems/preregistration_v2.json) · [构建](data/systems/final-build/SHA256SUMS) · [审计](data/systems/audit_report_v2.json) |

## 复核范围

每种负载保留最近一次可独立核验的记录，整组保留全部对照、失败样本和预注册条件。下列编号区分采集批次。最新源码的离线回归与历史实测分开报告。

- **架构对照 v4.4**　同刻到达的五个作业、发布故障与两工程分阶段修复。三个实现共用模型网关和判题规则。
- **应用批量 v3.7**　四工程修复、32 组模块修改、128 项重启场景和消息交接。保留逐条投递记录和计费流水。
- **系统测量 v2.3**　保留测试机第二轮的共享内存、进程恢复、调度和隔离三个独立套件（suite2、suite3a、suite4）。[原始校验行](data/systems/repeat2/RAW_SHA256SUMS)逐字取自该轮清单，覆盖保留的 19 份文件。跨机复测及其他旧批次可在[历史提交](https://github.com/Tzddd6/agent-runtime/tree/b2d121f7fffdb37757e9f06bd0c21a31e95cefb0/experiments/data/systems)查阅。

在仓库根目录执行以下命令。需要 Python 3.11+，不调用在线模型。

```bash
python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py
```

复核器调用原有分项审计函数，不改阈值，不校验原主机上的二进制本体。采集脚本和当前源码的已知差异会逐项打印。应用探针因服务启动地址变更兼容两种输出，单独还原这处匹配表达式后按预注册哈希核查。

## 历史审计限制

旧系统第二轮 suite1a 只有 1,172 / 2,351 次缓存重校验记录，[原审计未通过](data/systems/audit_report_v2.json)。该项的最新有效测量见[应用批量原始记录](data/applications/nn_v3/suite1a/summary.json)，本次核对不追补旧计数。若要复核原两轮全部系统套件，将历史提交的完整 `experiments/data/systems` 目录放到仓库外，执行 `python3 -B experiments/verify.py --include-systems --history-root /path/to/systems`。该历史核对预期返回非零。
