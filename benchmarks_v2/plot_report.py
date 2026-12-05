"""Render measured summary fields as the six fixed report figures."""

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
COLORS = ("#12607b", "#a05a12", "#4b7343", "#9c4056", "#68558f", "#405565", "#827227")
MARKERS = ("o", "s", "^", "D", "v", "P", "X")

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.spines.top": False,
    "axes.spines.right": False, "axes.edgecolor": "#9caab2", "axes.labelcolor": "#223544",
    "axes.titlecolor": "#223544", "text.color": "#223544", "axes.axisbelow": True,
    "svg.fonttype": "none", "svg.hashsalt": "aios-evidence", "figure.dpi": 150,
})


def _label(arm, group):
    return f"AIOS / {group['pair'][1]}" if arm == "aios" else arm


def _series(row, x_key, metric, statistic="median", scale=1, *, selection=lambda _: True):
    series = {}
    for group in row["groups"]:
        parameters = group["parameters"]
        if x_key not in parameters or not selection(parameters):
            continue
        for arm, metrics in group["arms"].items():
            values = metrics.get(metric)
            if values is None:
                continue
            observed = values[statistic] / scale
            spread = [v / scale for v in values["bootstrap_median_ci95"]] if statistic == "median" else None
            series.setdefault(_label(arm, group), []).append((parameters[x_key], observed, spread))
    return series


def _finish(ax, present):
    ax.grid(axis="y", alpha=0.25, linewidth=0.55)
    if not present:
        ax.set_xticks([])
        ax.set_yticks([])
        ax.text(0.5, 0.5, "No observations", transform=ax.transAxes,
                ha="center", va="center", color="#586974")
    return present


def _lines(ax, series):
    for index, (label, observations) in enumerate(series.items()):
        x, y, spread = zip(*sorted(observations), strict=True)
        color = COLORS[index % len(COLORS)]
        ax.plot(x, y, marker=MARKERS[index % len(MARKERS)], color=color, label=label, linewidth=1.35)
        if all(bounds is not None for bounds in spread):
            lower, upper = zip(*spread, strict=True)
            ax.fill_between(x, lower, upper, color=color, alpha=0.11, linewidth=0)
    if series:
        ax.legend(loc="best", frameon=False, fontsize=7.5)
    return _finish(ax, bool(series))


def _dots(ax, entries, *, color=COLORS[0]):
    if entries:
        labels, observed = zip(*entries, strict=True)
        ax.scatter(observed, range(len(labels)), color=color, s=26, zorder=3)
        ax.set_yticks(range(len(labels)), labels)
        ax.invert_yaxis()
    return _finish(ax, bool(entries))


def _density(fig, axes, row, _summary):
    left, right = axes
    left.set(title="(a) Cold readiness", xlabel="Resident participants", ylabel="Batch P95 (ms)", yscale="log")
    right.set(title="(b) Recovery after SIGKILL", xlabel="Resident participants",
              ylabel="Restart to verified work, median (ms)", yscale="log")
    return (_lines(left, _series(row, "agents", "latency_ns", "p95", 1e6))
            | _lines(right, _series(row, "agents", "restart_to_verified_work_ns", scale=1e6)))


def _fairness(fig, axes, row, _summary):
    ecdf, jain, psi = axes
    series = {}
    for group in row["groups"]:
        for arm, metrics in group["arms"].items():
            label = _label(arm, group)
            if values := metrics.get("urgent_ecdf_ns"):
                series[label] = values
    for index, (label, latencies) in enumerate(series.items()):
        samples = numpy.array(latencies) / 1e6
        ecdf.step(samples, numpy.arange(1, len(samples) + 1) / len(samples),
                  where="post", color=COLORS[index % len(COLORS)], label=label)
    if series:
        thresholds = {g["parameters"]["slo_ms"] for g in row["groups"] if "slo_ms" in g["parameters"]}
        if len(thresholds) == 1:
            slo = thresholds.pop()
            ecdf.axvline(slo, color="#657581", linestyle="--", linewidth=0.8, label=f"{slo} ms SLO")
        ecdf.legend(frameon=False, fontsize=7.5)
    ecdf.set(title="(a) Urgent-task completion", xlabel="Checksum callback latency (ms)",
             ylabel="Empirical cumulative probability", ylim=(0, 1.02))
    jain.set(title="(b) Tenant fairness", xlabel="Median Jain index", xlim=(0, 1.025))
    psi.set(title="(c) Kernel preemption", xlabel="Median verified freeze events")
    jain_rows, psi_rows = [], []
    for group in row["groups"]:
        for arm, metrics in group["arms"].items():
            label = _label(arm, group)
            if values := metrics.get("jain_index"):
                jain_rows.append((label, values["median"]))
            if values := metrics.get("psi_freeze_events"):
                psi_rows.append((label, values["median"]))
    return _finish(ecdf, bool(series)) | _dots(jain, jain_rows) | _dots(psi, psi_rows, color=COLORS[2])


def _faults(fig, axes, row, _summary):
    heat, duplicates = axes
    values, effects = {}, {}
    faults = sorted({g["parameters"]["fault"] for g in row["groups"]})
    for group in row["groups"]:
        fault = group["parameters"]["fault"]
        for arm, metrics in group["arms"].items():
            label = _label(arm, group)
            if rates := metrics.get("healthy_branch_rate"):
                values.setdefault(label, {})[fault] = rates["median"]
            if (count := metrics.get("duplicate_effects")) is not None:
                effects.setdefault(label, {})[fault] = count
    if values:
        labels = list(values)
        matrix = numpy.array([[values[label].get(fault, numpy.nan) for fault in faults] for label in labels])
        image = heat.imshow(matrix, aspect="auto", cmap="cividis", vmin=0, vmax=1)
        for y, values_row in enumerate(matrix):
            for x, value in enumerate(values_row):
                if numpy.isfinite(value):
                    heat.text(x, y, f"{value:.0%}", ha="center", va="center",
                              color="#102333" if value > 0.5 else "white", fontsize=7.5)
        heat.set_xticks(range(len(faults)), faults)
        heat.set_yticks(range(len(labels)), labels)
        fig.colorbar(image, ax=heat, label="Median fraction", shrink=0.86)
    for index, (arm, observed) in enumerate(effects.items()):
        xs, ys = zip(*sorted(observed.items()), strict=True)
        duplicates.scatter(xs, ys, marker=MARKERS[index % len(MARKERS)],
                           facecolors="none", edgecolors=COLORS[index % len(COLORS)], label=arm)
    if effects:
        duplicates.legend(frameon=False, fontsize=7.5)
    heat.set(title="(a) Healthy branches after fault")
    duplicates.set(title="(b) Duplicate side effects", xlabel="Fault", ylabel="Observed duplicate effects")
    duplicates.yaxis.set_major_locator(matplotlib.ticker.MaxNLocator(integer=True))
    return _finish(heat, bool(values)) | _finish(duplicates, bool(effects))


def _fanout(fig, axes, row, _summary):
    memory, ipc = axes
    sizes = [group["parameters"]["bytes"] for group in row["groups"]
             if any(metrics.get("pss_bytes") or metrics.get("ipc_wire_bytes") for metrics in group["arms"].values())]
    size = max(sizes, default=None)
    label = "" if size is None else f" · {size / 2**20:.2g} MiB context"
    memory.set(title=f"(a) Tree PSS{label}", xlabel="Concurrent readers", ylabel="Median Tree PSS (MiB)", yscale="log")
    ipc.set(title=f"(b) Transport bytes{label}", xlabel="Concurrent readers", ylabel="Median counted wire bytes",
            yscale="symlog", ylim=(0, None))
    chosen = lambda p: p["bytes"] == size
    return (_lines(memory, _series(row, "consumers", "pss_bytes", scale=2**20, selection=chosen))
            | _lines(ipc, _series(row, "consumers", "ipc_wire_bytes", selection=chosen)))


def _stream(fig, axes, row, _summary):
    latency, hits = axes
    latency.set(title="(a) First streamed token", xlabel="Requested concurrency", ylabel="TTFT, P95 (ms)")
    hits.set(title="(b) Fixture prefix reuse", xlabel="Requested concurrency", ylabel="Median cache hit rate (%)",
             ylim=(0, 102))
    return (_lines(latency, _series(row, "concurrency", "request_ttft_ns", "p95", 1e6))
            | _lines(hits, _series(row, "concurrency", "prefix_cache_hit_rate", scale=0.01)))


def _ablation(fig, axes, row, summary):
    latency, evolution = axes
    entries = []
    for group in row["groups"]:
        disabled = group["parameters"]["ablation"]
        for arm, metrics in group["arms"].items():
            if values := metrics.get("latency_ns"):
                label = f"A0 / {disabled}" if arm == "A0" else f"{disabled} / {arm}" if disabled == "A6" else arm
                entries.append((label, values["median"] / 1e6))
    latency.set(title="(a) V3 mechanism ablations", xlabel="Median elapsed time (ms)", xscale="log")
    comparisons = summary.get("vs_baseline_v0") or {}
    for index, (track, deltas) in enumerate(comparisons.items()):
        points = [(r["baseline_ns"] / 1e6, r["candidate_ns"] / 1e6)
                  for r in deltas if r["arm"] == "aios" and r["baseline_ns"] > 0 and r["candidate_ns"] > 0]
        if points:
            before, after = zip(*points, strict=True)
            evolution.scatter(before, after, color=COLORS[index % len(COLORS)],
                              marker=MARKERS[index % len(MARKERS)], s=22, label=track)
    evolution.set(title="(b) Same-host AIOS evolution", xlabel="V0 median (ms)", ylabel="V3 median (ms)",
                  xscale="log", yscale="log")
    present = bool(evolution.collections)
    if present:
        low = min(evolution.get_xlim()[0], evolution.get_ylim()[0])
        high = max(evolution.get_xlim()[1], evolution.get_ylim()[1])
        evolution.plot([low, high], [low, high], color="#81919d", linestyle="--", linewidth=0.8)
        evolution.set(xlim=(low, high), ylim=(low, high))
        evolution.legend(frameon=False, fontsize=7.5)
    return _dots(latency, entries) | _finish(evolution, present)


DRAW = {"B1": _density, "B2": _fairness, "B3": _faults, "B4": _fanout, "B5A": _stream, "B6": _ablation}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args()
    summary = json.loads((args.run_directory / "summary.json").read_text())
    output = args.run_directory / "figures"
    output.mkdir(exist_ok=True)
    for track, name in NAMES.items():
        fig, axes = plt.subplots(1, 3 if track == "B2" else 2, figsize=(10.8, 4.0), layout="constrained",
                                gridspec_kw={"width_ratios": [2.0, 1.1, 0.9]} if track == "B2" else None)
        row = summary["tracks"][track]
        if DRAW[track](fig, axes, row, summary):
            if row["status"] != "measured":
                fig.suptitle("Partial measurement", fontsize=10)
            fig.savefig(output / f"{name}.svg", metadata={"Date": None})
            fig.savefig(output / f"{name}.png", dpi=240)
        plt.close(fig)


if __name__ == "__main__":
    main()
