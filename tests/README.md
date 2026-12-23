# 回归测试

在测试环境就绪后，从仓库根目录运行 `bash tools/check_submission.sh`。构建、依赖和 cgroup 委派条件见[复验手册](../docs/ACCEPTANCE.md)。

| 验证对象 | 代表用例 |
|---|---|
| 订单修复与测试完整性 | [防止修改测试绕过验收](test_order_service_guardrails.py) |
| 进程管理 | [CPU 限流、OOM 与回收](test_native_linux.py) |
| 共享上下文 | [只读句柄、权限和回收](test_native_shared_put.py) |
| 端到端工作流 | [多文件修复、持久化与接管](test_repo_repair_app.py) |
| 数据可信度 | [审计与篡改检测](test_verify_v4_2_arch.py) |

Rust 模块测试见 [rust/crates](../rust/crates/)，工具专项测试见 [tools/tests](../tools/tests/)。
