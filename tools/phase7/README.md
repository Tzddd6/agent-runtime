# Phase 7 升级与回退验收

从解包目录执行。只使用合成工程、离线固定响应和独占目录。R6、当前 Python 和当前 Rust 由独立进程加载。

```sh
python -B handoff.py verify
python -B smoke.py
python -B aios-proj3/tools/phase7/verify_upgrade_rollback.py --help
python -B aios-proj3/tools/phase7/verify_upgrade_rollback.py \
  --r6-root reference-r6/aios-proj3 --current-root aios-proj3 \
  --work ../phase7-work --out ../phase7-evidence
```

`--work` 和 `--out` 使用两个新目录。重复运行时另选目录。Windows PowerShell 可把各命令写成一行。使用已安装 Pillow 的 Python 3.11 或更新版本。把本阶段源码构建的 wheel 安装到独立虚拟环境，从该环境的 Python 运行验收，再传入 `--wheel PATH` 核对实际导入的扩展哈希。Worker 会自行设置导入路径，运行时依赖应安装到同一个解释器环境。编译命令和许可约定见任务包 `START_HERE.md`。

每轮写出 `matrix.json`、`SUMMARY.md`、各次探针的真实退出码、导入入口/版本/进程号以及备份清单。 `pass` 表示该格已执行并通过，`fail` 表示执行异常或断言失败，`blocked` 记录缺失依赖或上游证据。普通模式允许未就绪的格保留为 `blocked`，有已执行的失败格时返回非零。 `--require-final` 要求全部格通过。

## 从一致性备份升级和回退

1. 停止应用写者，等业务作业结束并确认附件没有仍在提交。CLI 的 `--writer-state stopped` 是操作者对同一冻结窗口的确认。 `quiesced` 仅用于已确认静止、但仍打开 SQLite 连接的实验样本。工具会检查是否存在活跃 SQLite 写事务及复制窗口内的文件变动。
2. 使用 SQLite Online Backup 和内容哈希生成快照。 `backup/data/` 保存业务树，`backup/MANIFEST.json` 保存恢复点、文件哈希、SQLite 完整性及逻辑摘要。验证要求文件和目录集合一致，并检查数据库与文件/正文的关联。
3. 升级只在已验证备份的新克隆中进行。再备份升级后现状后做回退。直接回退前执行 `preflight`，出现 `allowed=false` 时保留现场和备份并按路径核查。对于未折叠的工作流 WAL，使用它原来的写入版本对账并折叠。
4. 备份回退恢复旧时间点到另一个新目录，再启动旧服务复验。升级后的新增记录仍在升级后备份中。工具先校验暂存目录，再发布到原先不存在的目标。故障后遗留的暂存目录只供诊断，新一轮可用同一个尚未发布的目标名。

```sh
python -B aios-proj3/tools/phase7/backup.py --help
```

## 最终集成门禁

对集成源码、所用 wheel 和独立二进制执行。目标主机提供空的专用 cgroup v2 子树，其中 `cpu`、`memory`、`pids` 已启用。

```sh
python -B aios-proj3/tools/phase7/verify_upgrade_rollback.py \
  --r6-root reference-r6/aios-proj3 --current-root aios-proj3 \
  --require-final --candidate-commit "$AIOS_CANDIDATE_COMMIT" \
  --wheel "$AIOS_RELEASE_WHEEL" --aiosd "$AIOS_RELEASE_BIN" \
  --cgroup-root "$AIOS_TEST_CGROUP_ROOT" \
  --work ../phase7-final-work --out ../phase7-final-evidence
```

最终门禁还会通过独立 `aiosd` 回环 HTTP 读取旧会话和交付 ZIP、写入测试标记、重启和验证回退。工作流门禁要求实际观察到运行中的未折叠 WAL 和旧程序预检拒绝，同时验证完成态可在 R6 中读回。Phase 1 包内仅有占位 Web crate，最终发布二进制与集成 WAL 由后续集成版本提供。
