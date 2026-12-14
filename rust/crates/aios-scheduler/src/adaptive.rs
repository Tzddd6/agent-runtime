//! Deadline-prefix resource prices and a deficit for long work packages.
//! Only the current dispatch is binding. Reprice at each real scheduling event.

use crate::dispatch::{fits, reserve, share, Job, Resources, Usage};

/// Metadata supplied by the admission ledger, never charged as a second tenant.
/// The third entry counts calls reserved for long packages since budget reset.
const LONG_LEDGER: &str = "\0long";

fn long(job: &Job) -> bool {
    job.calls >= 3
}

fn work(job: &Job) -> [f64; 3] {
    [
        job.cpu as f64 * job.duration as f64,
        job.memory as f64 * job.duration as f64,
        job.calls as f64,
    ]
}

/// Input is deadline ordered. A CPU or memory reservation can be reused after
/// completion, so each prefix has a distinct service horizon. Calls never
/// return. Include temporarily blocked jobs when estimating contention.
fn prices(queue: &[&Job], now: u64, capacity: Resources, balance: u64) -> [f64; 3] {
    let mut total = [0.0; 3];
    let mut load = [0.0_f64; 3];
    for job in queue {
        let demand = work(job);
        let span = (job.deadline - now) as f64;
        for k in 0..2 {
            total[k] += demand[k];
            load[k] = load[k].max(total[k] / (span * capacity[k] as f64));
        }
        total[2] += demand[2];
    }
    load[2] = total[2] / balance.max(1) as f64;
    // Each dimension distributes a squared congestion penalty among its users
    // in proportion to work, making costs comparable across different units.
    std::array::from_fn(|k| load[k].powi(2) / total[k].max(1.0))
}

fn cost(job: &Job, price: [f64; 3], now: u64, tenant_share: f64) -> f64 {
    let demand = work(job);
    let service = demand[0] * price[0] + demand[1] * price[1] + demand[2] * price[2];
    let slack = (job.deadline - now - job.duration) as f64;
    let waited = (now - job.arrival) as f64;
    let age = waited / (waited + slack).max(1.0);
    let urgency = job.duration as f64 / (job.duration as f64 + slack);
    // Waiting consumes the original start window. Increase priority as it
    // closes while keeping the cost of scarce resources visible.
    service * (1.0 + 0.25 * tenant_share) / (1.0 + age + 0.5 * urgency)
}

/// Once half the latest-start window has elapsed, protect the earliest
/// latest-start among long jobs owed service. Prefer backfill that can coexist
/// or finish before that point, preserving its calls either way. This is a
/// preference, not a guarantee: running jobs have unknown release times.
fn protection<'a>(queue: &[&'a Job], now: u64, balance: u64) -> Option<&'a Job> {
    queue
        .iter()
        .copied()
        .filter(|j| {
            long(j) && j.calls <= balance && now - j.arrival >= j.deadline - now - j.duration
        })
        .min_by_key(|j| j.deadline - j.duration)
}

fn priority(job: &Job, target: Option<&Job>, now: u64, room: Resources) -> u8 {
    let Some(owed) = target else {
        return if long(job) { 0 } else { 1 };
    };
    if job.id == owed.id {
        return 0;
    }
    if long(job) {
        return 1;
    }
    let after = reserve(job, room);
    if fits(owed, after)
        || (after[2] >= owed.calls && job.duration <= owed.deadline - now - owed.duration)
    {
        2
    } else {
        3
    }
}

/// Called with a validated snapshot. No future arrival or actual runtime is
/// needed. The deficit is in reserved calls, never in successful completions.
pub fn choose(
    now: u64,
    ready: &[Job],
    mut free: Resources,
    capacity: Resources,
    usage: &Usage,
) -> Vec<String> {
    let mut queue: Vec<_> = ready
        .iter()
        .filter(|j| {
            j.arrival <= now
                && j.deadline.saturating_sub(now) >= j.duration
                && fits(j, [capacity[0], capacity[1], free[2]])
        })
        .collect();
    queue.sort_unstable_by_key(|job| (job.deadline, job.arrival, &job.id));
    let price = prices(&queue, now, capacity, free[2]);
    let mut booked = usage.clone();
    let mut room = [capacity[0], capacity[1], free[2]];
    let mut long_calls = usage.get(LONG_LEDGER).map_or(0, |r| r[2]);
    let mut batch = Vec::new();
    loop {
        let spent = capacity[2] - free[2];
        // Give the first opportunity to long work. Subsequently grant priority
        // only below a quarter of all calls spent. If no such task fits, do
        // not hold capacity idle. Excess service carries over to future epochs.
        let due = spent == 0 || long_calls.saturating_mul(4) < spent;
        let target = protection(&queue, now, free[2]);
        let best = queue
            .iter()
            .enumerate()
            .filter(|(_, j)| fits(j, free))
            .map(|(i, j)| {
                let used = booked.get(&j.tenant).copied().unwrap_or_default();
                let score = cost(j, price, now, share(used, capacity));
                let tier = if due {
                    priority(j, target, now, room)
                } else {
                    0
                };
                (i, tier, score)
            })
            .min_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.total_cmp(&b.2)));
        let Some((index, _, _)) = best else {
            break;
        };
        // remove preserves deterministic EDF / arrival / id tiebreaks.
        let job = queue.remove(index);
        free = reserve(job, free);
        room = reserve(job, room);
        if long(job) {
            long_calls = long_calls.saturating_add(job.calls);
        }
        let entry = booked.entry(job.tenant.clone()).or_default();
        for (used, amount) in entry.iter_mut().zip([job.cpu, job.memory, job.calls]) {
            *used = used.saturating_add(amount);
        }
        batch.push(job.id.clone());
    }
    batch
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: &str, cpu: u64, memory: u64, calls: u64) -> Job {
        Job {
            id: id.into(),
            tenant: id.into(),
            arrival: 0,
            deadline: 200,
            duration: 100,
            cpu,
            memory,
            calls,
            vec_saved_calls: 0,
            vec_saved_duration_ms: 0,
        }
    }

    #[test]
    fn switches_resource_when_only_capacity_changes() {
        let ready = [
            job("cpu", 9, 2, 2),
            job("memory", 2, 9, 2),
            job("cheap", 8, 8, 1),
        ];
        for (cap, first) in [
            ([10, 100, 100], "memory"),
            ([100, 10, 100], "cpu"),
            ([100, 100, 2], "cheap"),
        ] {
            assert_eq!(choose(0, &ready, cap, cap, &Usage::new())[0], first);
        }
    }

    #[test]
    fn deficit_is_paid_once_and_survives_release() {
        let ready = [job("large", 1, 1, 3), job("small", 1, 1, 1)];
        let cap = [1, 1, 20];
        assert_eq!(choose(0, &ready, cap, cap, &Usage::new()), ["large"]);
        let usage = Usage::from([(LONG_LEDGER.into(), [0, 0, 3])]);
        assert_eq!(choose(0, &ready, [1, 1, 8], cap, &usage), ["small"]);
        assert_eq!(choose(0, &ready, [1, 1, 7], cap, &usage), ["large"]);
    }

    #[test]
    fn long_priority_never_blocks_backfill_or_bypasses_deadline() {
        let mut late = job("late", 1, 1, 3);
        late.deadline = 149;
        let mut future = job("future", 1, 1, 3);
        future.arrival = 51;
        let mut exact = job("exact", 1, 1, 0);
        exact.deadline = 150;
        let ready = [
            late,
            future,
            exact,
            job("blocked", 3, 3, 3),
            job("fit", 1, 1, 1),
        ];
        let chosen = choose(50, &ready, [2, 2, 3], [3, 3, 3], &Usage::new());
        assert_eq!(chosen, ["exact", "fit"]);
    }

    #[test]
    fn backfill_preserves_calls_and_room_when_possible() {
        let mut protected = job("owed", 3, 3, 3);
        protected.deadline = 180;
        let mut cheap = job("cheap", 2, 1, 1);
        cheap.duration = 40;
        let ready = [protected, cheap, job("compatible", 1, 1, 1)];
        assert_eq!(
            choose(50, &ready, [2, 2, 4], [4, 4, 6], &Usage::new()),
            ["compatible"]
        );
        let ready = [
            job("owed", 3, 3, 3),
            job("costly", 1, 1, 1),
            job("free", 1, 1, 0),
        ];
        assert_eq!(
            choose(50, &ready, [1, 1, 3], [4, 4, 6], &Usage::new()),
            ["free"]
        );
    }

    #[test]
    fn age_and_tenant_service_break_equal_work_ties() {
        let mut newest = job("a", 1, 1, 0);
        newest.arrival = 50;
        let ready = [newest, job("b", 1, 1, 0)];
        let cap = [1, 1, 0];
        assert_eq!(choose(50, &ready, cap, cap, &Usage::new()), ["b"]);
        let ready = [job("a", 1, 1, 0), job("b", 1, 1, 0)];
        let usage = Usage::from([("a".into(), [1, 1, 0])]);
        assert_eq!(choose(50, &ready, cap, [2, 2, 0], &usage), ["b"]);
    }
}
