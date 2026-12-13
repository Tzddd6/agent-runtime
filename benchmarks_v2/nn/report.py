"""Draw directly from audited order summaries and isolated sample receipts."""
import argparse
import json
from pathlib import Path
from statistics import median
import math

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

INK, GRAY, TEAL, RED, BG = "#122a3a", "#677f94", "#00796f", "#bd482d", "#f8faf9"
ARMS = ("baseline", "candidate")
COLORS = (GRAY, TEAL)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 12, "text.color": INK,
                     "axes.labelcolor": INK, "axes.edgecolor": "#d7e1e4",
                     "xtick.color": INK, "ytick.color": INK,
                     "axes.spines.top": False, "axes.spines.right": False,
                     "axes.spines.left": False, "axes.axisbelow": True,
                     "svg.fonttype": "none", "pdf.fonttype": 42})


def read(p):
    return json.loads(p.read_text())


def q95(xs):
    return sorted(xs)[math.ceil(0.95 * len(xs)) - 1]


def canvas(index, title, subtitle, *, wide=False):
    fig = plt.figure(figsize=(12, 6.75), facecolor=BG)
    fig.text(.066, .913, f"AGENT RUNTIME    /    NN    /    {index:02d}", color=TEAL, weight="bold", size=11)
    fig.text(.937, .913, scope if index <= 3 else scale_scope if index == 7 else "ISOLATED DIAGNOSTIC", color=GRAY,
             ha="right", size=10, weight="bold")
    fig.text(.066, .806, title, size=24, weight="bold")
    fig.text(.066, .75, subtitle, size=12, color=GRAY)
    axes = [fig.add_axes(box, facecolor=BG) for box in (
        [[.115, .20, .81, .455]] if wide else [[.106, .20, .354, .455], [.571, .20, .354, .455]])]
    for ax in axes:
        ax.grid(axis="y", color="#dfe7e9", linewidth=.8)
        ax.tick_params(length=0, pad=8, labelsize=10)
    return fig, axes


def save(fig, name, note, legend=True):
    if legend:
        for i, (arm, color) in enumerate(zip(ARMS, COLORS)):
            fig.text(.385 + i * .132, .913, "■  " + arm.title(), color=color, weight="bold", size=11)
    fig.text(.066, .062, note, size=10, color=GRAY)
    for ext in ["svg", "png"]:
        fig.savefig(out / f"{name}.{ext}", dpi=160)
    plt.close(fig)


def grouped(ax, categories, series, title, *, target=None, integer=False):
    ax.set_title(title, loc="left", size=12, pad=13, weight="bold")
    ax.set_xticks(range(len(categories)), categories)
    all_values = [x for row in series for x in row if x is not None]
    upper = max([1, target or 0, *all_values])
    ax.set_ylim(0, upper * 1.23)
    for i, values in enumerate(series):
        for j, val in enumerate(values):
            x = j + (i - .5) * .35
            if val is not None:
                ax.bar(x, val, width=.30, color=COLORS[i])
            label = "n/a" if val is None else f"{val:.0f}" if integer else f"{val:.2f}"
            ax.text(x, (val or 0) + upper * .028, label, ha="center", size=9, color=COLORS[i], weight="bold")
    if target is not None:
        ax.axhline(target, color=RED, ls="--", lw=1.2, zorder=0)


def order_panels():
    widths = ("16", "32")
    categories = ["16 clients", "32 clients"]
    def series(key):
        return [[orders[w][a][key] for w in widths] for a in ARMS]
    def quantile(key, q):
        return [[orders[w][a]["distributions"][key][q] for w in widths] for a in ARMS]
    fig, axes = canvas(1, "How many orders met the deadline?",
                       "8 arrivals/s   ·   2 CPU cores   ·   1 GiB   ·   4 s deadline   ·   3 public and 2 hidden tests per ZIP")
    grouped(axes[0], categories, series("on_time_per_120"), "On time per 120 arrivals", target=110)
    grouped(axes[1], categories, series("goodput_per_s"), "Verified deliveries per second")
    save(fig, "01-delivery", "The dashed line marks 110/120. All rejections, timeouts and late deliveries stay in the denominator.")
    fig, axes = canvas(2, "Tail latency through the final ZIP byte",
                       "Elapsed time starts at the planned arrival. The second panel also includes independent judging.")
    grouped(axes[0], categories, quantile("e2e_ms", "p95"), "Download P95 (ms)", target=4000, integer=True)
    grouped(axes[1], categories, quantile("strict_ms", "p95"), "Through external judge, P95 (ms)", target=4000, integer=True)
    save(fig, "02-tail", "Only completed observations have a latency. The acceptance rate in figure 01 counts every scheduled arrival.")
    fig, axes = canvas(3, "Queue pressure under the same offered load",
                       "The capacity and arrival sequence are fixed. Queue wait is reported separately from client delay.")
    grouped(axes[0], categories, series("http_429_per_120"), "HTTP 429 per 120 arrivals", target=5)
    grouped(axes[1], categories, quantile("admission_queue_ms", "p95"), "Admission wait P95 (ms)", integer=True)
    save(fig, "03-queue", "The dashed line marks five rejections per 120. A missing queue measurement is shown as n/a.")


def isolated_panels():
    def sample(i, track):
        return next((r for r in runs[i] if r["track"] == track and r["status"] == "measured"), {})
    fig, axes = canvas(4, "Urgent work under two busy neighbours",
                       "16 urgent requests compete for two cores. Timing ends at the verified checksum callback.")
    for i, color in enumerate(COLORS):
        r = sample(i, "B2")
        y = sorted(x/1e6 for x in r.get("urgent_completion_ns", {}).values())
        if y:
            axes[0].plot(range(1, len(y)+1), y, color=color, marker="o", ms=4, lw=2)
            metrics[ARMS[i]]["urgent_p95_ms"] = q95(y)
            metrics[ARMS[i]]["jain"] = r["jain_index"]
    axes[0].axhline(200, color=RED, ls="--", lw=1.2)
    axes[0].set_title("Completion by rank (ms)", loc="left", size=12, weight="bold", pad=13)
    axes[0].set_xticks([1,4,8,12,16])
    grouped(axes[1], ["Background"], [[sample(i, "B2").get("background_throughput")] for i in range(2)],
            "Background throughput (jobs/s)")
    save(fig, "04-scheduler", "The 200 ms target is shown in red. A missing Jain index is undefined when all groups record zero SLO hits.")
    fig, axes = canvas(5, "Shared memory and transport cost",
                       "Sealed memfd over SCM_RIGHTS   ·   8 independent readers   ·   8 MiB each   ·   ACL and digests verified")
    def metric(key, divisor):
        return [[r[key] / divisor if r.get(key) is not None else None] for r in [sample(i, "B4") for i in range(2)]]
    grouped(axes[0], ["9 processes"], metric("pss_bytes", 2**20), "Tree PSS (MiB)")
    grouped(axes[1], ["8 deliveries"], metric("ipc_wire_bytes", 1), "IPC control + payload (bytes)", integer=True)
    save(fig, "05-shared-memory", "PSS is measured while mappings remain live. Control bytes are separated from the 64 MiB logical payload.")
    fig, axes = canvas(6, "Healthy branches after a fault",
                       "Each run has eight healthy branches. F5 also measures duplicate external effects after process loss.")
    faults = [f"F{i}" for i in range(1,6)]
    for ax, key, title in zip(axes, ["healthy_branches_completed","latency_ns"],
                              ["Healthy branches out of 8", "Fault trial duration (ms)"]):
        values = []
        for rows in runs:
            mapped = {r["parameters"]["fault"]: r[key] / (1e6 if key == "latency_ns" else 1)
                      for r in rows if r["track"]=="B3" and r["status"]=="measured"}
            values.append([mapped.get(f) for f in faults])
        grouped(ax, faults, values, title, integer=True)
    duplicates = [next((r["duplicate_effects"] for r in rows if r["track"]=="B3" and
                        r["parameters"]["fault"]=="F5" and "duplicate_effects" in r), "n/a") for rows in runs]
    save(fig, "06-recovery", f"F5 duplicate effects   /   baseline {duplicates[0]}   ·   candidate {duplicates[1]}.   ZIP publication is checked independently.")
    fig, axes = canvas(7, "Scheduling and storage at scale",
                       "Execution includes result validation. Storage measures 48 saves across 16 order lifecycles.")
    for ax, kind, sizes, title in [(axes[0], "dag", [100,1000,10000], "DAG elapsed time (ms)"),
                                    (axes[1], "jobs", [0,1000,10000], "Median save time (ms)")]:
        for i, arm in enumerate(ARMS):
            vals = []
            for size in sizes:
                if len(scales) == 2:
                    key = "elapsed_us" if kind == "dag" else "median_save_us"
                    vals.append(scales[kind][str(size)][key]["mean"][arm] / 1000)
                    continue
                p = paired/arm/kind/f"{size}.json"
                if not p.is_file():
                    vals.append(None)
                    continue
                r = read(p)
                if kind == "dag":
                    assert r["completed"] == size
                    vals.append(r["elapsed_us"]/1000)
                else:
                    assert r["verified_after_restart"] and len(r["samples"]) == 48
                    vals.append(median(t["save_us"] for t in r["samples"])/1000)
            metrics[arm][kind+"_ms"] = vals
            ax.plot(range(3), vals, lw=2.5, marker="o", color=COLORS[i])
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v,_: f"{v:g}"))
        ax.set_xticks(range(3), [f"{size:,}" for size in sizes])
        ax.set_title(title, loc="left", size=12, weight="bold", pad=13)
        ax.set_xlabel("Nodes" if kind=="dag" else "Historical records", size=10)
    save(fig, "07-scale", "Both vertical axes use a logarithmic scale. DAG timing excludes WAL writes. Storage validates records after reopening.")
    fig, (ax,) = canvas(8, "What changes when a mechanism is disabled?",
                         "B6 workload   ·   elapsed time with one mechanism disabled minus the full A0 time   ·   milliseconds",wide=True)
    values = []
    for i, rows in enumerate(runs):
        stages = {r["arm"]:r["latency_ns"] for r in rows if r["track"]=="B6" and r["status"]=="measured"}
        deltas = [(stages[f"A{k}"]-stages["A0"])/1e6 if "A0" in stages and f"A{k}" in stages else None for k in range(1,6)]
        values.append(deltas)
        metrics[ARMS[i]]["b6_delta_ms"] = deltas
    scale = max([1]+[abs(v) for series in values for v in series if v is not None])
    ax.set_ylim(-1.28*scale,1.28*scale)
    ax.axhline(0, lw=1, color=INK)
    for i, series in enumerate(values):
        for j, v in enumerate(series):
            x = j + (i-.5)*.36
            if v is not None:
                ax.bar(x,v,width=.31,color=COLORS[i])
            sign = -1 if v is not None and v<0 else 1
            ax.text(x,(v or 0)+sign*scale*.075,"n/a" if v is None else f"{v:+.1f}",ha="center",va="center",size=10,weight="bold",color=COLORS[i])
    ax.set_xticks(range(5), [f"A{i} off" for i in range(1,6)])
    save(fig, "08-ablation", "Positive values favour A0. Single samples are descriptive only. B6 identifiers are distinct from the NN change switches.")


def main():
    global out, paired, runs, orders, scope, metrics, scales, scale_scope
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", type=Path, required=True)
    ap.add_argument("--label", required=True)
    args = ap.parse_args()
    paired = args.root/"diagnostic"/("paired-"+args.label)
    matrix = args.root/"formal"/("orders-"+args.label)/"summary.json"
    out = args.root/"reports"/args.label
    out.mkdir(parents=True,exist_ok=True)
    metrics = {a: {} for a in ARMS}
    if matrix.exists() and read(matrix).get("all_blocks_complete"):
        summary = read(matrix)
        assert summary["kind"] == "order_abba"
        orders = {w: {a:summary["widths"][w]["arms"][key] for a,key in zip(ARMS, "AB")} for w in ("16","32")}
        scope = "ORDER ABBA    /    10+ BLOCKS"
    else:
        orders = {w:{a:read(paired/a/"orders"/w/"summary.json")["summary"] for a in ARMS} for w in ("16","32")}
        scope = "SINGLE RUN    /    DIAGNOSTIC"
    runs = [[json.loads(line) for line in (paired/a/"runs.jsonl").read_text().splitlines()] for a in ARMS]
    scales = {}
    for name in ("jobs", "dag"):
        path = args.root / "formal" / (name + "-" + args.label) / "summary.json"
        if path.is_file():
            data = read(path)
            if data["status"] == "measured" and data["measured_blocks"] >= 10:
                scales[name] = data["results"]
    scale_scope = "SCALE ABBA    /    10+ BLOCKS" if len(scales) == 2 else "ISOLATED DIAGNOSTIC"
    order_panels()
    isolated_panels()
    (out/"data.json").write_text(json.dumps({"order_scope":scope,"orders":orders,"scale_scope":scale_scope,"diagnostic":metrics},indent=2,allow_nan=False)+"\n")
    print(out)


if __name__ == "__main__":
    main()
