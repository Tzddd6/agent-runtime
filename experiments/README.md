# VIEG Runtime v1.0 实验索引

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
| 跨主机复验 | 第二台测试主机运行 Ubuntu，复测共享内存、故障处理、调度与隔离 | [构建](data/systems/host2_repro/build/SHA256SUMS) · [审计](data/systems/audit_report_host2.json) |

## 离线复核

从仓库根目录运行。需要 Python 3.11+，无需模型密钥。

```bash
python3 -B tools/verify_tree.py --root .
python3 -B experiments/verify.py
```

第一条命令核对干净源码目录。第二条命令复算架构对照、应用批量、跨主机数据和七份补充表。离线复核跳过测试主机的二进制本体。架构对照执行冻结脚本哈希校验。系统和应用批次分别有 1 个和 3 个源文件与冻结记录不同，复核程序列出差异并核对其余脚本。

### 系统测量完整审计

```bash
python3 -B experiments/verify.py --include-systems
```

**第二轮的缓存重校验覆盖检查未通过。** [第二轮记录](data/systems/repeat2/suite1a/summary.json)共有 2,351 次命中，记录了 1,172 次重校验，已记录的失败数为 0。完整审计会返回非零退出码。应用批量的[独立记录](data/applications/nn_v3/suite1a/summary.json)中 2,351 次重校验全部通过。
