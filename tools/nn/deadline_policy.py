"""Online non-preemptive admissions for a single dispatch epoch.

CPU (millicores) and memory (MiB) are concurrent reservations. Calls are
nonrenewable for the whole run. The caller owns the ledger and must reserve
the returned batch atomically, releasing CPU and memory on completion only.
Service durations are estimates available at arrival, in milliseconds.
"""
from heapq import heappop, heappush

POLICIES = ("fifo", "drf", "edf", "joint")
_WINDOW = 32
_ZERO = (0, 0, 0)


def _fits(job, free):
    return job["cpu"] <= free[0] and job["memory"] <= free[1] and job["calls"] <= free[2]


def _reserve(job, free):
    return free[0] - job["cpu"], free[1] - job["memory"], free[2] - job["calls"]


def _charge(job, used):
    return used[0] + job["cpu"], used[1] + job["memory"], used[2] + job["calls"]


def _share(used, capacity):
    # No calls dimension when only zero-call jobs are permitted.
    return max(used[0] / capacity[0], used[1] / capacity[1],
               used[2] / max(1, capacity[2]))


def _fifo(job):
    return job["arrival"], job["id"]


def _edf(job):
    return job["deadline"], *_fifo(job)


def _drf(ready, free, capacity, usage):
    """Lowest current dominant share among tenants with a fitting job.

    CPU and memory shares use current reservations, call share uses cumulative
    reservations, all divided by the corresponding full capacity. Break ties
    by FIFO and recompute all shares after each individual admission.
    """
    ledger = dict(usage)
    batch = []
    while ready:
        job = min(ready, key=lambda j: (_share(ledger.get(j["tenant"], _ZERO), capacity),
                                       _fifo(j)))
        tenant = job["tenant"]
        ledger[tenant] = _charge(job, ledger.get(tenant, _ZERO))
        batch.append(job["id"])
        free = _reserve(job, free)
        ready = [j for j in ready if j["id"] != job["id"] and _fits(j, free)]
    return batch


def _prices(queue, free, now):
    """Price renewable demand by peak deadline-prefix utilization.

    For each distinct deadline D, compare the service units required through
    D to the free units times (D - now). Calls have one common horizon. A
    unit floor retains a cost even on an underloaded dimension.
    """
    cpu = memory = calls = 0
    pc = pm = 1.0
    for j in queue:  # sorted by deadline, cumulative demand peaks at the end of ties
        cpu += j["cpu"] * j["duration"]
        memory += j["memory"] * j["duration"]
        calls += j["calls"]
        span = j["deadline"] - now
        pc = max(pc, cpu / (span * free[0]))
        pm = max(pm, memory / (span * free[1]))
    budget = max(1, free[2])
    horizon = queue[-1]["deadline"] - now
    return pc / (horizon * free[0]), pm / (horizon * free[1]), max(1, calls / budget) / budget


def _project(order, free, now, capacity, usage):
    """Greedily simulate starts and releases using only currently free slots.

    Already running jobs have unknown finish times. Holding their reservations
    throughout the projection avoids assuming an early release. Replan at the
    next actual event. Only the first wave is binding.
    """
    clock = now
    events = []
    batch = []
    ledger = {}
    count = calls = 0
    cushion = 0.0
    while order:
        waiting = []
        for j in order:
            end = clock + j["duration"]
            if end > j["deadline"] or j["calls"] > free[2]:
                continue
            if not _fits(j, free):
                waiting.append(j)
                continue
            if clock == now:
                batch.append(j["id"])
                tenant = j["tenant"]
                ledger[tenant] = _charge(j, ledger.get(tenant, usage.get(tenant, _ZERO)))
            free = _reserve(j, free)
            heappush(events, (end, j["cpu"], j["memory"]))
            count += 1
            calls += j["calls"]
            # Saturating credit for headroom, measured in job durations.
            cushion += min(1.0, (j["deadline"] - end) / j["duration"])
        if not waiting or not events:
            break
        clock = events[0][0]
        while events and events[0][0] == clock:
            _, cpu, memory = heappop(events)
            free = free[0] + cpu, free[1] + memory, free[2]
        order = waiting
    peak = max(_share(u, capacity) for u in ledger.values())
    return (count, -calls, cushion, -peak), batch


def _joint(ready, free, capacity, usage, now):
    # Bound all projections. Keep both near deadlines and low call demand in
    # the window. The tail remains eligible to fill holes in the winning batch.
    deadlines = sorted(ready, key=_edf)
    cheap = sorted(ready, key=lambda j: (j["calls"], j["duration"], _edf(j)))
    focus = {j["id"] for j in deadlines[:_WINDOW // 2] + cheap[:_WINDOW // 2]}
    for j in deadlines:
        if len(focus) >= _WINDOW:
            break
        focus.add(j["id"])
    window = [j for j in deadlines if j["id"] in focus]
    pc, pm, pk = _prices(window, free, now)

    def cost(j):
        return (j["cpu"] * pc + j["memory"] * pm) * j["duration"] + j["calls"] * pk

    def urgency(j):
        slack = j["deadline"] - now - j["duration"]
        return cost(j) * (1 + slack / (slack + j["duration"]))

    def rank(metric):
        return sorted(window, key=lambda j: (metric(j), _share(usage.get(j["tenant"], _ZERO), capacity),
                                              _edf(j)))

    orders = (rank(urgency), rank(cost), window, [j for j in cheap if j["id"] in focus],
              rank(lambda j: j["deadline"] - j["duration"]))
    # Try an alternative first placement for each order. Different resource
    # shapes can fit together even when the top-ranked pair cannot.
    anchors = {q[0]["id"]: q[0] for q in orders}
    seen = set()
    best = None
    for q in orders:
        for anchor in anchors.values():
            trial = [anchor] + [j for j in q if j is not anchor]
            key = tuple(j["id"] for j in trial)
            if key in seen:
                continue
            seen.add(key)
            score, batch = _project(trial, free, now, capacity, usage)
            if best is None or score > best:
                best, chosen = score, batch
    return chosen


def choose(policy, now_ms, ready, free, capacity, usage) -> list[str]:
    """Return IDs in dispatch order. Inputs are left unchanged.

    Job keys: id, tenant, arrival, deadline (absolute), duration (estimate),
    cpu, memory and calls. Resources are integer triples in that order.
    usage[tenant] = (running CPU, running MiB, cumulative reserved calls).
    FIFO and EDF skip blocked jobs. All four reject starts predicted too late,
    including jobs individually beyond the remaining call budget.
    """
    if policy not in POLICIES and policy != "fewest":
        raise ValueError("unknown scheduling policy")
    if (len(free) != 3 or len(capacity) != 3 or min(capacity[:2]) <= 0
            or any(not 0 <= f <= c for f, c in zip(free, capacity))):
        raise ValueError("invalid resource snapshot")
    eligible = []
    ids = set()
    for job in ready:
        if job["arrival"] > now_ms:
            continue
        if (job["id"] in ids or min(job["cpu"], job["memory"], job["duration"]) <= 0
                or job["calls"] < 0):
            raise ValueError("duplicate job ID or invalid demand")
        ids.add(job["id"])
        if now_ms + job["duration"] <= job["deadline"] and _fits(job, free):
            eligible.append(job)
    if not eligible:
        return []
    if policy == "drf":
        return _drf(eligible, free, capacity, usage)
    batch = []
    if policy == "joint":
        batch = _joint(eligible, free, capacity, usage, now_ms)
        by_id = {j["id"]: j for j in eligible}
        for jid in batch:
            free = _reserve(by_id.pop(jid), free)
        eligible = by_id.values()
    key = _fifo if policy == "fifo" else _edf
    if policy == "fewest":
        # Ablation only. Ignore every cost but nonrenewable calls; tie by EDF.
        def key(job):
            return job["calls"], *_edf(job)

    for job in sorted(eligible, key=key):
        if _fits(job, free):
            batch.append(job["id"])
            free = _reserve(job, free)
    return batch
