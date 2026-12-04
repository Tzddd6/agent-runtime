"""Render the recorded DZH managed-workflow experiments as Chinese Markdown."""

import argparse
from itertools import product
import json
from math import isclose
from pathlib import Path
from statistics import median

from measure_managed_recovery import FAULTS, MODES
from measure_mixed import POLICIES, SCENARIOS, summarize


POLICY_NAMES = {
    "fifo": "工作流 FIFO",
    "segment-fifo": "分段 FIFO",
    "edf": "EDF",
    "dzh": "DZH",
}
SCENARIO_NAMES = {
    "early": "首段执行中",
    "busy": "打印测试执行中",
    "long-segment": "combinatorics 执行中",
}
FAULT_NAMES = {
    "none": "无故障",
    "active-2": "第 2 段执行中",
    "active-3": "第 3 段执行中",
    "active-5": "第 5 段执行中",
    "before-commit-3": "第 3 段提交前",
    "after-commit-3": "第 3 段提交后",
    "before-publish": "全部段已提交，报告发布前",
}


def load(path, default=None):
    if not path.is_file():
        return default
    return json.loads(path.read_text())


def table(header, rows):
    return ["| " + " | ".join(header) + " |", "| " + " | ".join("---" for _ in header) + " |",
            *("| " + " | ".join(row) + " |" for row in rows)]


def seconds(ms):
    return f"{ms / 1000:.3f}"


def paired_seconds(values, name, total):
    if not values:
        return f"{name} 无匹配样本"
    signed = f"{median(values) / 1000:+.3f}"
    low, high = min(values) / 1000, max(values) / 1000
    return f"{name} {signed} s（范围 {low:+.3f} 至 {high:+.3f} s，{len(values)}/{total} 对）"


def same_summary(recorded, calculated):
    if recorded.keys() != calculated.keys():
        return False
    for scenario, policies in recorded.items():
        if policies.keys() != calculated[scenario].keys():
            return False
        for policy, stats in policies.items():
            expected = calculated[scenario][policy]
            if stats.keys() != expected.keys():
                return False
            for key, value in stats.items():
                if key == "mean_reports_per_hour":
                    if not isclose(value, expected[key], rel_tol=1e-12):
                        return False
                elif value != expected[key]:
                    return False
    return True


def mixed_data(bundle):
    manifest = load(bundle / "manifest.json", {})
    raw = bundle / "samples.jsonl"
    samples = [json.loads(line) for line in raw.read_text().splitlines()] if raw.is_file() else []
    recorded = load(bundle / "summary.json")
    audited = load(bundle / "verified.json", {})
    calculated = summarize(samples)
    if recorded is not None and samples and not same_summary(recorded, calculated):
        raise ValueError(f"{bundle.name} 的原始样本与汇总不一致")
    design = set(product(manifest.get("scenarios", SCENARIOS), manifest.get("policies", POLICIES),
                         range(1, manifest.get("benchmark_rounds", 4) + 1)))
    observed = {(row["scenario"], row["policy"], row["pair"]) for row in samples}
    if len(observed) != len(samples) or not observed <= design:
        raise ValueError(f"{bundle.name} 有重复或计划外样本")
    return manifest, recorded if recorded is not None else calculated, audited, len(observed), len(design)


def mixed_report(root, bundle_name, layout, label):
    bundle = root / bundle_name
    manifest, summary, verified, observed, planned = mixed_data(bundle)
    rounds = manifest.get("benchmark_rounds", 4)
    refs = [f"[{title}]({bundle_name}/{name})" for title, name in (("样本", "samples.jsonl"), ("汇总", "summary.json"),
                                                                    ("逐事件校验", "verified.json"))
            if (bundle / name).is_file()]
    out = [f"### {label}", "", f"已取得 {observed}/{planned} 例，逐事件校验 {verified.get('cases_verified', 0)} 例。", ""]
    for scenario in SCENARIOS:
        available = summary.get(scenario, {})
        deadline = manifest.get("scenarios", {}).get(scenario, SCENARIOS[scenario])[-1]
        out.extend((f"#### {SCENARIO_NAMES[scenario]}", ""))
        cells = []
        for policy in POLICY_NAMES:
            row = available.get(policy)
            if row is None:
                cells.append((POLICY_NAMES[policy], "0", "待完成", "待完成", "待完成", "待完成", "待完成"))
                continue
            urgent = f"{seconds(row['urgent_p50_ms'])} / {seconds(row['urgent_p95_ms'])}"
            cells.append((POLICY_NAMES[policy], str(row["n"]), urgent, f"{row['urgent_ontime']}/{row['n']}",
                          seconds(row["long_p95_ms"]), f"{row['mean_reports_per_hour']:.1f}", seconds(row["cpu_p50_ms"])))
        out.extend(table(("策略", "n", "急件 P50 / P95（s）", f"按时 ≤{deadline / 1000:g} s", "后台 P95（s）",
                          "每小时报告数", "CPU P50（s）"), cells))
        raw_deltas = available.get("dzh", {}).get("paired_urgent_delta_ms", {})
        if raw_deltas:
            deltas = [paired_seconds(raw_deltas.get(policy, []), f"DZH 减 {POLICY_NAMES[policy]}", rounds)
                      for policy in ("fifo", "segment-fifo", "edf")]
            out.extend(("", "急件配对差的中位数为 " + "、".join(deltas) + "。"))
        event_rows = [row for row in verified.get("rows", []) if row["scenario"] == scenario]
        if event_rows:
            measures = []
            for policy in POLICY_NAMES:
                group = [row for row in event_rows if row["policy"] == policy]
                if group:
                    to_release = median(row["ready_to_first_slot_release_observed_ms"] for row in group)
                    to_exec = median(row["first_release_to_exec_ms"] for row in group)
                    measures.append(f"{POLICY_NAMES[policy]} {seconds(to_release)} / {seconds(to_exec)} s")
            out.extend(("", "就绪至首个已确认槽位释放、槽位释放至实际执行的中位数依次为 " + "、".join(measures) + "。"))
        pair = verified.get("comparisons", {}).get(f"{layout}/{scenario}", {}).get("edf")
        if pair:
            total = len(pair["urgent_ms"])
            band = verified["near_tie_reporting_band_ms"]
            out.extend(("", f"DZH 与 EDF 的按时结果相同 {pair['same_deadline_outcome_pairs']}/{total} 对，"
                        f"延迟差在 ±{band:g} ms 描述区间内 {pair['within_reporting_band_pairs']}/{total} 对。"))
        out.append("")
    if refs:
        out.extend((" · ".join(refs), ""))
    return out


def recovery_data(bundle):
    manifest = load(bundle / "manifest.json", {})
    summary = load(bundle / "summary.json", {})
    verified = load(bundle / "verified.json", {})
    if summary.get("cases") is not None:
        cases = summary["cases"]
    else:
        cases = [load(path) for path in sorted(bundle.glob("*/metrics.json"))]
    pairs = manifest.get("pairs", summary.get("pairs", 6))
    samples = {(row["fault"], row["mode"], row["pair"]): row for row in cases}
    design = set(product(manifest.get("faults", FAULTS), MODES, range(1, pairs + 1)))
    if len(samples) != len(cases) or not samples.keys() <= design:
        raise ValueError(f"{bundle.name} 有重复或计划外样本")
    return verified, samples, pairs, len(design)


def recovery_report(root):
    name = "recovery-full"
    bundle = root / name
    verified, samples, pairs, planned = recovery_data(bundle)
    rows = []
    for fault in FAULTS:
        metric = "case_elapsed_ms" if fault == "none" else "fault_to_report_ms"
        data = {mode: {number: row for (same, current, number), row in samples.items() if same == fault and current == mode}
                for mode in MODES}
        estimates = []
        for mode in MODES:
            cases = data[mode].values()
            if not cases:
                estimates.append(f"待完成（0/{pairs}）")
                continue
            runtimes = [row[metric] for row in cases]
            reworked = sorted({row["already_committed_restarts"] for row in cases})
            starts = sorted({len(row["segment_starts_after"]) for row in cases})
            estimates.append(f"{seconds(median(runtimes))}（{len(cases)}/{pairs}） · "
                             f"重跑 {','.join(map(str, reworked))} · 启动 {','.join(map(str, starts))}")
        controls = []
        for control, label in zip(MODES[:-1], ("对 Docker", "对 DZH 全量重启")):
            matched = data[control].keys() & data["dzh_resume"].keys()
            savings = [data[control][pair][metric] - data["dzh_resume"][pair][metric] for pair in sorted(matched)]
            controls.append(paired_seconds(savings, label, pairs))
        rows.append((FAULT_NAMES[fault], *estimates, " · ".join(controls)))
    refs = [f"[{title}]({name}/{filename})" for title, filename in (("恢复汇总", "summary.json"), ("逐例校验", "verified.json"))
            if (bundle / filename).is_file()]
    return ["## 故障恢复", "", f"已取得 {len(samples)}/{planned} 例，逐例核对 {verified.get('cases_verified', 0)} 例。", "",
            "各单元为秒数 P50（完成/计划样本） · 已提交段重跑数 · 故障后实际启动段数。无故障行从启动验证进程或 broker 计到完整报告，"
            "其余行从注入故障计到完整报告。配对节省为对照耗时减 DZH 续跑耗时。", "",
            *table(("故障点", "Docker 全量重启", "DZH 全量重启", "DZH 回执续跑", "配对节省"), rows), "",
            "故障行的 DZH 两组均通过同一个原生 Tool lane，并在真实 Rust broker 退出后重启。需回收的旧租约由监督程序确认旧容器已删除后再处理。"
            "Docker 对照中断的是验证执行进程。DZH 两组的配对差值用于评估回执复用。故障模型是受控进程退出和容器重建。", "",
            *((" · ".join(refs), "") if refs else ())]


def scheduling_acceptance(root):
    rows = []
    for name, label in (("full-coarse", "五段"), ("full-fine", "十四段")):
        manifest, result, audited, observed, expected = mixed_data(root / name)
        if observed != expected or audited.get("cases_verified") != expected:
            continue
        for scenario, policies in result.items():
            candidate = policies["dzh"]
            for policy in ("fifo", "segment-fifo", "edf"):
                control = policies[policy]
                short = 100 * (1 - candidate["urgent_p95_ms"] / control["urgent_p95_ms"])
                long = 100 * (candidate["long_p95_ms"] / control["long_p95_ms"] - 1)
                throughput = 100 * (1 - candidate["mean_reports_per_hour"] / control["mean_reports_per_hour"])
                passed = short >= 15 and long <= 10 and throughput <= 10
                rows.append((label, SCENARIO_NAMES[scenario], POLICY_NAMES[policy], f"{short:+.1f}%",
                             f"{long:+.1f}%", f"{throughput:+.1f}%", "达到" if passed else "未达到"))
    if not rows:
        return []
    return ["## 调度门槛", "", "急件 P95 降低至少 15%，后台 P95 增幅和吞吐降幅各不超过 10%。下表仅使用完成且逐事件核验的矩阵。", "",
            *table(("分段", "到达", "对照", "急件 P95 降幅", "后台 P95 增幅", "吞吐降幅", "门槛"), rows), ""]


def render(root):
    status = []
    for filename, label in (("sequence.status", "混合矩阵"), ("entry-pilot/job.status", "真实 CLI 入口"),
                            ("recovery-pilot/job.status", "恢复试跑"), ("recovery-full/job.status", "恢复矩阵")):
        path = root / filename
        if path.is_file():
            code = int(path.read_text().strip())
            status.append(f"{label}{'已结束' if code == 0 else f'退出码 {code}'}")
    published = load(root / "entry-pilot/runs/entry-pilot/meta.json", {})
    if published.get("status") == "ValidationOK" and not published.get("container_preserved"):
        status.append(f"入口正常交付 {published['validation_receipts']} 个回执并清理容器")
    if (root / "sequence.status").is_file() and not (root / "recovery-full/job.status").is_file():
        status.append("恢复全量状态以已同步的远端证据为准")
    lines = [
        "# DZH 托管分段验收结果", "",
        "测试使用 NNserver 的原生 openEuler、固定的 SymPy 镜像与补丁。验证由 Rust broker 持久登记段租约，"
        "调用原有 DZH Tool lane，核对容器进程边界后提交回执并归还槽位。三份完整报告中的两份覆盖相同的 87 个回归文件，"
        "急件报告来自真实补丁检查。 [验收计划](PLAN.md)", "",
        *( ("。".join(status) + "。", "") if status else ()),
        "## 混合负载", "",
        "两条后台验证与一条急件共同受实际 cgroup 父组约束，2 CPU、8 GiB、1024 PID。每个容器限 1 CPU、4 GiB、"
        "512 PID 且无网络。急件耗时从客户端提交计到完整报告返回。吞吐按每例三份报告除以全流程窗口计算。"
        "CPU 秒来自容器父组，宿主 broker 和驱动的 CPU 不计入。四轮下的 P95 描述本批样本。", "",
        "同一分段内的配对差比较排序策略。粗、细分段改变了可释放的时间点，也增加了启动与回执写入次数。"
        "可结合首个槽位的等待、槽位释放后的派发、后台 P95 与吞吐区分两种贡献。接近区间用于描述配对差值。", "",
        "第一轮五段 combinatorics 的工作流 FIFO 案例与约 6 秒独立容器的功能验证重叠，原值保留。"
        "这个同机背景活动可能影响该例，其他原始时间线可用于检查结论。 [功能验证](entry-pilot/entry-functional/native-validation-functional/meta.json)", "",
    ]
    lines.extend(mixed_report(root, "full-coarse", "coarse", "粗分段（5 段）"))
    lines.extend(mixed_report(root, "full-fine", "fine", "细分段（14 段）"))
    lines.extend(scheduling_acceptance(root))
    lines.extend(recovery_report(root))
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(render(args.root))


if __name__ == "__main__":
    main()
