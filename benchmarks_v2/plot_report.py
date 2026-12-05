"""Render available run evidence to the six fixed report figure names."""

from pathlib import Path
import argparse
import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy


NAMES = {
    "B1": "fig1_sandbox_density",
    "B2": "fig2_fairness_psi",
    "B3": "fig3_fault_recovery",
    "B4": "fig4_shared_context_ipc",
    "B5A": "fig5_llm_prefix_and_e2e",
    "B6": "fig6_ablation_overhead",
}


def _observations(row, x_key, metric, statistic, scale, *, selection=lambda _: True):
    series = {}
    for group in row["groups"]:
        if not selection(group["parameters"]):
            continue
        x = group["parameters"].get(x_key)
        if x is None:
            continue
        for arm, metrics in group["arms"].items():
            if values := metrics.get(metric):
                label = f"AIOS · vs {group['pair'][1]}" if arm == "aios" else arm
                series.setdefault(label, []).append((x, values[statistic] / scale))
    return series


def _line(ax, series):
    for label, observations in series.items():
        x, y = zip(*sorted(observations))
        ax.plot(x, y, marker="o", label=label, linewidth=1.6)
    if series:
        ax.legend(frameon=False, fontsize=8)
        ax.grid(alpha=0.2)
    return bool(series)


def _read_raw(path, track):
    if not path.exists():
        return
    with path.open() as stream:
        for line in stream:
            value = json.loads(line)
            if value["track"] == track and value["status"] == "measured" and not value["warmup"]:
                yield value


def _density(ax, row):
    ax.set(xlabel="Resident participants", ylabel="Cold readiness, P95 (ms)", yscale="log")
    return _line(ax, _observations(row, "agents", "latency_ns", "p95", 1e6))


def _fairness(ax, path):
    buckets = {}
    for run in _read_raw(path, "B2"):
        label = f"AIOS · vs {run['pair'][1]}" if run["arm"] == "aios" else run["arm"]
        buckets.setdefault(label, []).extend(run["urgent_completion_ns"].values())
    for label, latencies in buckets.items():
        xs = numpy.asarray(sorted(latencies)) / 1e6
        ys = numpy.arange(1, len(xs) + 1) / len(xs)
        ax.step(xs, ys, where="post", label=label)
    if buckets:
        ax.axvline(200, color="0.25", linestyle="--", label="200 ms SLO")
        ax.legend(frameon=False, fontsize=8)
    ax.set(xlabel="Urgent-task latency (ms)", ylabel="Cumulative fraction", ylim=(0, 1.02))
    return bool(buckets)


def _faults(fig, ax, row):
    values = {}
    faults = ["F1", "F2", "F3", "F4", "F5"]
    for group in row["groups"]:
        for arm, metrics in group["arms"].items():
            if rates := metrics.get("healthy_branch_rate"):
                label = f"AIOS · vs {group['pair'][1]}" if arm == "aios" else arm
                values.setdefault(label, {})[group["parameters"]["fault"]] = rates["median"]
    if not values:
        return False
    labels = list(values)
    matrix = numpy.array([[values[label].get(fault, numpy.nan) for fault in faults] for label in labels])
    image = ax.imshow(matrix, aspect="auto", cmap="viridis", vmin=0, vmax=1)
    ax.set_xticks(range(len(faults)), faults)
    ax.set_yticks(range(len(labels)), labels)
    fig.colorbar(image, ax=ax, label="Median healthy-branch fraction")
    return True


def _fanout(ax, row):
    sizes = sorted({group["parameters"]["bytes"] for group in row["groups"]}, reverse=True)
    for size in sizes:
        series = _observations(row, "consumers", "pss_bytes", "median", 2**20,
                               selection=lambda parameters: parameters["bytes"] == size)
        if _line(ax, series):
            ax.set(xlabel="Concurrent readers", ylabel="Tree PSS, median (MiB)",
                   title=f"{size:,}-byte context")
            return True
    return False


def _stream(ax, row):
    ax.set(xlabel="Requested concurrent calls", ylabel="Loopback stream TTFT, P95 (ms)")
    return _line(ax, _observations(row, "concurrency", "request_ttft_ns", "p95", 1e6))


def _overhead(ax, row):
    data = {}
    for group in row["groups"]:
        for arm, metrics in group["arms"].items():
            if values := metrics["latency_ns"]:
                data[f"{arm} · {group['parameters']['ablation']}"] = values["median"] / 1e6
    if not data:
        return False
    ax.barh(list(data), list(data.values()), color="#287a74")
    ax.set(xlabel="Median measured latency (ms)")
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    summary = json.loads((args.run_directory / "summary.json").read_text())
    raw = args.run_directory / "runs.jsonl"
    output = args.run_directory / "figures"
    output.mkdir(exist_ok=True)
    for track, name in NAMES.items():
        fig, ax = plt.subplots(figsize=(7.8, 4.3), layout="constrained")
        row = summary["tracks"][track]
        match track:
            case "B1":
                present = _density(ax, row)
            case "B2":
                present = _fairness(ax, raw)
            case "B3":
                present = _faults(fig, ax, row)
            case "B4":
                present = _fanout(ax, row)
            case "B5A":
                present = _stream(ax, row)
            case "B6":
                present = _overhead(ax, row)
        if present:
            if row["status"] != "measured":
                fig.suptitle("Partial measurement")
            for extension in ("svg", "png"):
                fig.savefig(output / f"{name}.{extension}", dpi=180)
        plt.close(fig)


if __name__ == "__main__":
    main()
