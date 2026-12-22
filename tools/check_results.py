"""Recount the seven published CSVs offline. Checks the design, not raw receipts or CIs."""
import csv
from collections import Counter, namedtuple
from itertools import product
from math import isfinite
from pathlib import Path
from statistics import mean, median

EXPERIMENTS = Path(__file__).resolve().parents[1] / "experiments"
SEEDS, LOADS = range(473202, 473210), ("calls", "cpu", "memory")
POLICIES = "fifo drf edf adaptive fewest joint balanced joint2".split()
DECIMALS = {"jain", "min_rate", "elapsed_ms", "cpu_ms", "wall_ms", "llm_ms", "latency_ns"}


def check(ok, detail):
    if not ok:
        raise SystemExit(f"核算失败，{detail}")


def table(name, columns, **axes):
    folder = {"nn": "scheduling", "mechanism": "scheduling",
              "memory": "memory", "readers": "memory"}.get(name, "comparison")
    path = EXPERIMENTS / folder / f"{name}.csv"
    row = namedtuple("Row", columns)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        check(next(reader, []) == list(row._fields), f"{name} 表头不符")
        rows = []
        for values in reader:
            where = f"{name} 第 {reader.line_num} 行"
            check(len(values) == len(row._fields), where)
            for i, (key, value) in enumerate(zip(row._fields, values)):
                if key in ("policy", "scenario", "job", "status", "failure_at", "mode", "side", "arm"):
                    continue
                if name == "online" and not value and key in ("start_ns", "end_ns", "wall_ms"):
                    values[i] = None
                    continue
                kind = float if key in DECIMALS else int
                try:
                    values[i] = kind(value)
                except ValueError:
                    raise SystemExit(f"{where}，{key} 缺失或格式有误") from None
                check(isfinite(values[i]) and values[i] >= 0, f"{where}，{key}")
            rows.append(row(*values))
    keys = Counter(tuple(getattr(r, k) for k in axes) for r in rows)
    check(keys == Counter(product(*axes.values())) and len(set(rows)) == len(rows),
          f"{name} 键缺失、重复或超出计划 {tuple(axes)}")
    return rows


def scheduling():
    nn = table("nn", "seed scenario position policy valid long late slack budget components spent jain min_rate elapsed_ms cpu_ms",
               seed=SEEDS, scenario=LOADS, policy=POLICIES)
    for attr, axis in (("seed", SEEDS), ("policy", POLICIES)):
        check(Counter((r.scenario, getattr(r, attr), r.position) for r in nn)
              == Counter(product(LOADS, axis, range(8))), f"nn {attr} 轮换不平衡")
    for r in nn:
        check(r.valid + r.late + r.budget + r.slack == 24 and r.long <= r.valid
              and r.valid + 2*r.long <= r.components <= 2*r.valid + r.long
              and r.late <= r.spent - r.components <= 3*r.late
              and 0 < r.spent <= (12 if r.scenario == "calls" else 32) and max(r.jain, r.min_rate) <= 1, r)
    totals = {}
    for p in POLICIES:
        group = [r for r in nn if r.policy == p]
        totals[p] = [sum(getattr(r, k) for r in group) for k in ("valid", "long", "late", "spent")]
        valid, long, late, spent = totals[p]
        cpu_ms = sum(r.cpu_ms for r in group)
        unit_cost = f"{cpu_ms/valid:.0f} ms" if valid else "无按时包"
        print(f"测试主机 {p:8} 按时 {valid}/{24*len(group)}，长包 {long}，迟到 {late}，调用 {spent}，"
              f"预算不足 {sum(r.budget for r in group)}，时间不足 {sum(r.slack for r in group)}，"
              f"计量 CPU {cpu_ms/1000:.2f} s，每按时包 {unit_cost}，"
              f"每百调用 {100*valid/spent:.2f} 包，Jain {mean(r.jain for r in group):.3f}")
    for p in ("fewest", "joint", "fifo"):
        diff = [a-b for a, b in zip(totals["joint2"], totals[p])]
        print(f"joint2 − {p}  按时 {diff[0]:+}，长包 {diff[1]:+}，迟到 {diff[2]:+}，调用 {diff[3]:+}")
    variants = "full no_risk no_credit no_long no_price single_order no_swaps no_count no_releases no_online"
    replay = table("mechanism", "seed scenario events contested exact_states " + variants, seed=SEEDS, scenario=LOADS)
    for r in replay:
        check(max(r[5:]) <= r.exact_states <= r.contested <= r.events, r)
    print("机制回放", "，".join(f"{k} {sum(getattr(r, k) for r in replay)}" for k in replay[0]._fields[2:]))


def online():
    policies = ("fifo", "fewest", "joint", "joint2")
    rows = table("online", "seed policy job deadline_ms stages status failure_at calls start_ns end_ns wall_ms llm_ms",
                 seed=range(9127, 9131), policy=policies, job=[f"r{i}" for i in range(6)])
    check(len({(r.seed, r.job, r.deadline_ms, r.stages) for r in rows}) == 24, "online 同批任务条件不一致")
    for r in rows:
        check(1 <= r.stages <= 3 and r.deadline_ms and (r.status == "failed") == bool(r.failure_at)
              and r.failure_at in ("", "extract", "check", "oracle"), r)
        if r.status == "not_admitted":
            check(r.calls == r.llm_ms == 0 and r.start_ns is r.end_ns is r.wall_ms is None, r)
            continue
        check(None not in (r.start_ns, r.end_ns, r.wall_ms) and r.end_ns > r.start_ns
              and 0 < r.llm_ms <= r.wall_ms and 0 < r.calls <= r.stages, r)
        outcome = "on_time" if r.end_ns <= r.deadline_ms * 10**6 else "late"
        check(r.status == "failed" or (r.status == outcome and r.calls == r.stages), r)
    print(f"真实模型共 {len(rows)} 单，调用 {sum(r.calls for r in rows)}", dict(Counter(r.status for r in rows)))
    admitted = [r for r in rows if r.status != "not_admitted"]
    check(admitted, "无准入记录")
    model_ms = sum(r.llm_ms for r in admitted)
    wall_ms = sum(r.wall_ms for r in admitted)
    print(f"按工单累计模型等待 {model_ms/1000:.2f} / {wall_ms/1000:.2f} 秒，占 {model_ms/wall_ms:.1%}")
    # The frozen live_matrix corpus uses 10*seed + job index and every fifth rule is missing.
    for missing in (True, False):
        group = [r for r in admitted if (((10*r.seed + int(r.job[1:])) % 5 == 4) == missing)]
        print("规则缺失" if missing else "有规则", f"验证失败 {sum(r.status == 'failed' for r in group)}/{len(group)}")
    for p in policies:
        group = [r for r in rows if r.policy == p]
        check(all(sum(r.calls for r in group if r.seed == s) <= 6 for s in range(9127, 9131)), p)
        print(f"真实模型 {p:8} 共 {len(group)} 单，调用 {sum(r.calls for r in group)}", dict(Counter(r.status for r in group)))


def tokens(name, seeds, sizes, requests):
    rows = table(name, "seed services mode verified requests receipts prompt_known total_known wall_ms tracker",
                 seed=seeds, services=sizes, mode=("full", "indexed"))
    for r in rows:
        missing = name == "paired" and r.seed == 8600 and r.mode == "full"  # Recorded upstream 503.
        check(r.requests == requests and r.receipts == requests - missing and r.tracker == int(not missing)
              and r.verified in (0, 1) and not (missing and r.verified) and 0 < r.prompt_known <= r.total_known and r.wall_ms, r)
    print(f"{name} 通过 {sum(r.verified for r in rows)}/{len(rows)}，回执 {sum(r.receipts for r in rows)}/{len(rows)*requests}，"
          f"缺追踪 {sum(1-r.tracker for r in rows)}")
    if name == "services":
        for n, mode in product(sizes, ("full", "indexed")):
            group = [r for r in rows if r.services == n and r.mode == mode]
            print(f"{n} 服务 {mode}，平均输入 {mean(r.prompt_known for r in group):.1f}，通过 {sum(r.verified for r in group)}/{len(group)}")
    if name == "paired":
        index = {(r.seed, r.mode): r for r in rows}
        pairs = [(index[s, "full"], index[s, "indexed"]) for s in seeds]
        good = [(a, b) for a, b in pairs if a.verified and b.verified]
        check(good, "无共同成功配对")
        print(f"全量通过 {sum(a.verified for a, b in pairs)}/{len(pairs)}，按引用通过 {sum(b.verified for a, b in pairs)}/{len(pairs)}")
        x, y = [sum(r.total_known for r in group) for group in zip(*good)]
        print(f"共同成功 {len(good)}/{len(pairs)} 对，总 token {x} → {y}，降幅 {1-y/x:.1%}，"
              f"耗时配对差中位数 {median(b.wall_ms-a.wall_ms for a, b in good):+.0f} ms")


def memory(name, readers, blocks, arms):
    rows = table(name, "readers block side arm pss_bytes ipc_wire_bytes cpu_us latency_ns",
                 readers=readers, block=blocks, side="ABBA")
    for n in readers:
        group = [r for r in rows if r.readers == n]
        check([(r.block, r.side, r.arm) for r in group] == [(b, s, arms[s == "B"]) for b in blocks for s in "ABBA"]
              and all(min(r[4:]) > 0 for r in group), f"{name} {n} 读者 ABBA 或读数有误")
        a, b = [median(r.pss_bytes for r in group if r.side == s) / 2**20 for s in "AB"]
        x, y = [median(r.ipc_wire_bytes for r in group if r.side == s) for s in "AB"]
        print(f"{name} {n} 读者，{len(blocks)} 块，PSS {a:.2f} → {b:.2f} MiB，降幅 {1-b/a:.2%}，IPC {x:,.0f} → {y:,.0f} B")


if __name__ == "__main__":
    scheduling()
    online()
    tokens("paired", range(8600, 8620), [12], 2)
    tokens("services", range(8800, 8806), [4, 12, 36], 1)
    memory("memory", [8], range(2, 12), ("default", "combined"))
    memory("readers", [1, 2, 4, 8], range(1, 6), ("copy", "sealed"))
