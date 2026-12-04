# DZH 分段验证

这个入口把 mini-SWE-agent 的验证计划交给 DZH Rust broker。broker 保存分段租约和回执，在安全边界派发下一段。支持工作流 FIFO、分段 FIFO、EDF 和 DZH 剩余关键路径策略。 [协议与源码出处](dzh/README.md)

## 运行验证

需要 Linux、Rust 1.89 或更新版本、Python 3.11、可用的 Docker 和 `sha256sum`。默认使用当前用户的 Docker 连接。rootless Docker 若使用非默认 socket，可自行设置 `DOCKER_HOST`。以下从仓库根目录运行。

```bash
pilot="$PWD/integrations/swe-pilot"
evidence="$PWD/benchmarks/evidence/openEuler-2026-12-04"
image='swebench/sweb.eval.x86_64.sympy_1776_sympy-20590:latest'
bash "$pilot/dzh/build.sh"
python3.11 -m pip install --no-deps --target "$pilot/agent/site" -r "$pilot/agent/requirements-validation.lock"
export DZH_PYTHON=python3.11
docker pull --platform linux/amd64 "$image"
docker image inspect "$image" --format '{{.Id}}'

state=$(mktemp -d /tmp/dzh-validation.XXXXXXXX)
export DZH_DOCKER="$(command -v docker)"
export DZH_SOCKET="$state/broker.sock"
export DZH_TRACE="$state/actions.jsonl"
export DZH_WORKFLOW_STATE="$state/workflows.json"
export DZH_WORKFLOW_POLICY=dzh
bash "$pilot/dzh/start-broker.sh"
```

示例先检查 Git 工作树，再核对补丁目标。证据目录中的 `fixtures/submission.patch` 是通过单题 SWE-bench 判分的固定补丁。验证模式无需模型。

```bash
cat > "$state/plan.json" <<'JSON'
{
  "segments": [
    {"command": "git diff --check", "estimate_ms": 300},
    {"command": "python -c 'import sympy; x = sympy.Symbol(\"x\"); assert not hasattr(x, \"__dict__\"); assert x+x == 2*x'", "estimate_ms": 1300}
  ]
}
JSON
"$pilot/agent/run-pilot" --backend dzh --mode validation --image "$image" \
  --run-id sympy-demo --validation-plan "$state/plan.json" \
  --validation-patch "$evidence/fixtures/submission.patch" --output "$state/runs"
```

完整报告位于 `$state/runs/sympy-demo/validation-report.json`。后续可用同一个工作流 ID 查询回执，按 [分段验证说明](agent/README.md#分段验证) 处理旧容器和租约。当前实现针对显式声明可独立重跑的验证段。

## 实机证据

离线核验可直接读取仓库中的原始记录，无需启动 Docker。需要重跑调度和恢复实验时，参照报告的目录结构和命令。

- [实机结果及其证据范围](../../benchmarks/evidence/openEuler-2026-12-04/README.md)
- [全量对照与故障复现](../../benchmarks/evidence/openEuler-2026-12-04/PLAN.md)
