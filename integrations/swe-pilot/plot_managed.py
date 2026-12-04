"""Plot audited paired measurements from the two complete DZH scheduling matrices."""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import NullFormatter


PLOT_POLICIES = {"fifo": "工作流 FIFO", "segment-fifo": "分段 FIFO", "edf": "EDF", "dzh": "DZH"}
SCENARIOS = {"early": "首段", "busy": "打印测试", "long-segment": "组合数学测试"}
COLORS = ("#787e88", "#459572", "#29718f", "#aa422e")


def load(root, name):
    main = root / name
    summary = json.loads((main / "summary.json").read_text())
    audited = json.loads((main / "verified.json").read_text())
    if not audited["complete"] or audited["cases_verified"] != 48:
        raise ValueError(f"No complete audited matrix in {main}")
    return summary


def plot(root, output):
    plt.rcParams.update({"font.family": "Noto Sans CJK SC", "font.size": 11, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.unicode_minus": False, "figure.facecolor": "white"})
    coarse, fine = (load(root, name) for name in ("full-coarse", "full-fine"))
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.3), gridspec_kw={"width_ratios": [1.85, 1]})
    urgent, capacity = axes
    for index, (scenario, label) in enumerate(SCENARIOS.items()):
        for position, ((policy, legend), color) in enumerate(zip(PLOT_POLICIES.items(), COLORS)):
            level = index + (position - 1.5) * .145
            before = coarse[scenario][policy]["urgent_p50_ms"] / 1000
            after = fine[scenario][policy]["urgent_p50_ms"] / 1000
            urgent.plot([before, after], [level, level], color=color, alpha=.7, linewidth=1.7)
            urgent.scatter(before, level, color="white", edgecolor=color, s=34, zorder=3)
            urgent.scatter(after, level, color=color, s=33, label=legend if index == 0 else None, zorder=3)
        stages = [coarse[scenario]["dzh"]["makespan_p50_ms"] / 1000, fine[scenario]["dzh"]["makespan_p50_ms"] / 1000]
        capacity.plot(stages, [index, index], color=COLORS[-1], alpha=.65, linewidth=2)
        capacity.scatter(stages[0], index, color="white", edgecolor=COLORS[-1], s=42, zorder=3)
        capacity.scatter(stages[1], index, color=COLORS[-1], s=42, zorder=3)
        for stage, offset in zip(stages, (-1.0, 1.0)):
            capacity.text(stage + offset, index, f"{stage:.1f}", ha="right" if offset < 0 else "left", va="center")
    urgent.axvline(6, color="#2a2a2a", linestyle="--", linewidth=1)
    urgent.set(xscale="log", xlim=(3, 88), xticks=[3, 6, 10, 30, 60],
               xticklabels=["3", "6", "10", "30", "60"], title="急件从提交到完整报告", xlabel="秒，对数横轴")
    urgent.xaxis.set_minor_formatter(NullFormatter())
    urgent.legend(loc="lower left", bbox_to_anchor=(0, -0.33), ncol=4, frameon=False, borderaxespad=0)
    capacity.set(xlim=(58, 76), xticks=[60, 65, 70, 75], title="DZH 三份报告全部交付", xlabel="秒")
    for axis in axes:
        axis.set_ylim(2.42, -.42)
        axis.set_yticks(range(3), list(SCENARIOS.values()))
        axis.grid(axis="x", color="#e4e8ee", linewidth=.8)
    fig.suptitle("更细的分段缩短急件等待，也延长整批交付", x=.13, ha="left", fontsize=17, fontweight="bold")
    fig.text(.13, .895, "NNserver · openEuler · 96 个核验案例 · 各点为 4 轮中位数 · 空心 5 段，实心 14 段，虚线为 6 秒目标", fontsize=10)
    fig.subplots_adjust(left=.14, right=.97, top=.79, bottom=.23, wspace=.35)
    fig.savefig(output, dpi=200, bbox_inches="tight")
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plot(args.root, args.output)


if __name__ == "__main__":
    main()
