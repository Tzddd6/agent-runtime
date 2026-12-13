//! Receding-horizon joint dispatch. Only the first batch is committed.
//! Projected releases restore CPU and memory, never model calls.
use crate::balanced::Plan;
use crate::dispatch::{fits, reserve, Job, Resources};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

const WINDOW: usize = 32;

struct Candidate<'a> {
    job: &'a Job,
    duration: u64,
    cost: f64,
    credit: f64,
}

impl Candidate<'_> {
    fn latest(&self) -> u64 {
        self.job.deadline.saturating_sub(self.duration)
    }
}

struct Forecast<'a> {
    window: Vec<Candidate<'a>>,
    free: Resources,
    now: u64,
    releases: BinaryHeap<Reverse<(u64, u64, u64)>>,
    long_due: bool,
}

// The first component always dominates. Secondary utility uses diminishing
// returns for repeated delivery and a bounded bonus for one overdue long
// package. Charge starts more than tentative future work: new arrivals may
// need the capacity and calls we commit now.
impl Forecast<'_> {
    fn project(&self, mut order: Vec<usize>) -> ((usize, f64), Vec<usize>) {
        let mut free = self.free;
        let mut clock = self.now;
        let mut events = self.releases.clone();
        let mut batch = Vec::new();
        let mut served: Vec<&str> = Vec::new();
        let mut due = self.long_due;
        let mut utility = 0.0;
        while !order.is_empty() {
            order.retain(|&i| {
                let c = &self.window[i];
                let j = c.job;
                let remaining = j.deadline.saturating_sub(clock);
                if c.duration > remaining || j.duration > remaining || j.calls > free[2] {
                    return false;
                }
                if !fits(j, free) {
                    return true;
                }
                free = reserve(j, free);
                events.push(Reverse((clock + c.duration, j.cpu, j.memory)));
                let launches = clock == self.now;
                if launches {
                    batch.push(i);
                }
                let prior = served.iter().filter(|&&t| t == j.tenant).count();
                served.push(&j.tenant);
                let coverage = 1.0 / (1.0 + c.credit + prior as f64);
                let long = if due && j.calls >= 3 {
                    due = false;
                    0.45
                } else {
                    0.0
                };
                // Penalize predicted completions inside a 15% error band.
                let slack = (remaining - c.duration) as f64 / c.duration as f64;
                let risk = (1.0 - slack / 0.15).max(0.0);
                let weight = if launches { 1.0 } else { 0.4 };
                utility += weight * (coverage + long - c.cost) - risk;
                false
            });
            let Some(&Reverse((next, _, _))) = events.peek() else {
                break;
            };
            clock = next;
            while let Some(&Reverse((end, cpu, mem))) = events.peek() {
                if end != clock {
                    break;
                }
                events.pop();
                free[0] += cpu;
                free[1] += mem;
            }
        }
        ((served.len(), utility), batch)
    }

    fn search(&self) -> Vec<usize> {
        let edf: Vec<_> = (0..self.window.len()).collect();
        let mut cheap = edf.clone();
        let mut latest = edf.clone();
        let mut cost = edf.clone();
        let mut urgent = edf.clone();
        let mut catch_up = edf.clone();
        let w = &self.window;
        cheap.sort_by_key(|&i| (w[i].job.calls, w[i].duration));
        latest.sort_by_key(|&i| w[i].latest());
        cost.sort_by(|&a, &b| w[a].cost.total_cmp(&w[b].cost));
        let urgency = |c: &Candidate| {
            let slack = c.latest().saturating_sub(self.now) as f64;
            c.cost * (1.0 + slack / (slack + c.duration as f64))
        };
        urgent.sort_by(|&a, &b| urgency(&w[a]).total_cmp(&urgency(&w[b])));
        catch_up.sort_by(|&a, &b| {
            let rank = |c: &Candidate| (c.credit >= 0.5, self.long_due && c.job.calls < 3);
            rank(&w[a])
                .cmp(&rank(&w[b]))
                .then_with(|| w[a].credit.total_cmp(&w[b].credit))
                .then_with(|| w[a].cost.total_cmp(&w[b].cost))
        });
        let orders = [urgent, cost, edf, cheap, latest, catch_up];
        let mut anchors = Vec::new();
        for order in &orders {
            if let Some(&i) = order.iter().find(|&&i| fits(w[i].job, self.free)) {
                if !anchors.contains(&i) {
                    anchors.push(i);
                }
            }
        }
        let mut best = None;
        let mut chosen = Vec::new();
        for (n, queue) in orders.iter().enumerate() {
            if orders[..n].contains(queue) {
                continue;
            }
            for &first in &anchors {
                let mut trial = Vec::with_capacity(queue.len());
                trial.push(first);
                trial.extend(queue.iter().copied().filter(|&i| i != first));
                let (score, batch) = self.project(trial);
                if best.is_none_or(|old| score > old) {
                    best = Some(score);
                    chosen = batch;
                }
            }
        }
        chosen
    }
}

pub(crate) fn select(
    now: u64,
    ready: &[Job],
    mut free: Resources,
    capacity: Resources,
    plan: &Plan,
    running: &[(u64, u64, u64)],
) -> Vec<String> {
    let mut jobs: Vec<_> = ready
        .iter()
        .filter(|j| {
            j.arrival <= now
                && j.duration > 0
                && j.duration <= j.deadline.saturating_sub(now)
                && fits(j, [capacity[0], capacity[1], free[2]])
        })
        .collect();
    if !jobs.iter().any(|j| fits(j, free)) {
        return Vec::new();
    }
    jobs.sort_by_key(|j| (j.deadline, j.arrival, &j.id));
    let estimate = |j: &Job| {
        plan.estimates
            .get(&j.id)
            .copied()
            .unwrap_or(j.duration)
            .max(1)
    };
    let mut window: Vec<_> = jobs
        .iter()
        .copied()
        .filter(|j| estimate(j) <= j.deadline - now)
        .collect();
    // Keep the earliest half, then fill with low-call, short work.
    if window.len() > WINDOW {
        window[WINDOW / 2..].sort_by_key(|j| (j.calls, estimate(j)));
        window.truncate(WINDOW);
        window.sort_by_key(|j| (j.deadline, j.arrival, &j.id));
    }
    let mut total = [0.0; 3];
    for j in &window {
        total[0] += j.cpu as f64 * estimate(j) as f64;
        total[1] += j.memory as f64 * estimate(j) as f64;
        total[2] += j.calls as f64;
    }
    // Normalize by mean priced work so the tie-break stays comparable
    // across queue sizes and resource bottlenecks.
    let norm = plan.pressure.iter().map(|p| p * p).sum::<f64>().max(1e-9);
    let mut price = plan.pressure;
    for (p, amount) in price.iter_mut().zip(total) {
        *p = p.powi(2) * window.len() as f64 / (norm * amount.max(1.0));
    }
    let forecast = Forecast {
        window: window
            .into_iter()
            .map(|j| {
                let duration = estimate(j);
                let work = duration as f64 * (j.cpu as f64 * price[0] + j.memory as f64 * price[1]);
                Candidate {
                    job: j,
                    duration,
                    cost: work + j.calls as f64 * price[2],
                    credit: plan.credit.get(&j.tenant).copied().unwrap_or_default(),
                }
            })
            .collect(),
        free,
        now,
        releases: running
            .iter()
            .map(|&(ms, cpu, mem)| Reverse((now.saturating_add(ms.max(1)), cpu, mem)))
            .collect(),
        long_due: plan.long_credit
            < plan.target * capacity[2].saturating_sub(free[2]).max(1) as f64,
    };
    let mut batch = Vec::new();
    for i in forecast.search() {
        let j = forecast.window[i].job;
        free = reserve(j, free);
        batch.push(j.id.clone());
    }
    // Preserve the original deadline gate even when calibration predicts
    // a miss. Fill spare slots outside the search window before risky jobs.
    let projected = batch.len();
    jobs.sort_by_key(|j| estimate(j) > j.deadline - now);
    for j in jobs {
        if fits(j, free) && !batch[..projected].contains(&j.id) {
            free = reserve(j, free);
            batch.push(j.id.clone());
        }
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
            deadline: 120,
            duration: 100,
            cpu,
            memory,
            calls,
        }
    }

    #[test]
    fn count_beats_first_coverage_and_long_debt() {
        let jobs = [job("a", 3, 3, 3), job("b", 3, 1, 1), job("c", 1, 3, 1)];
        let plan = Plan {
            target: 0.4,
            credit: [("b".into(), 4.0), ("c".into(), 3.0)].into(),
            ..Plan::default()
        };
        let cap = [4, 4, 3];
        assert_eq!(select(0, &jobs, cap, cap, &plan, &[]), ["b", "c"]);
    }

    #[test]
    fn running_release_changes_choice_but_cannot_fund_calls() {
        let mut jobs = [job("a", 1, 1, 1), job("b", 1, 1, 1), job("c", 2, 1, 1)];
        jobs[0].duration = 110;
        jobs[1].duration = 50;
        // After a 40 ms release, b would finish at 90 ms. Tighten its
        // deadline so only starting b immediately can also fit c.
        jobs[1].deadline = 80;
        jobs[2].deadline = 160;
        let cap = [2, 2, 3];
        let plan = Plan {
            credit: [("b".into(), 5.0)].into(),
            ..Plan::default()
        };
        let pick = |calls, running: &[(u64, u64, u64)]| {
            select(0, &jobs, [1, 1, calls], cap, &plan, running)
        };
        assert_eq!(pick(2, &[]), ["a"]);
        assert_eq!(pick(2, &[(40, 1, 1)]), ["b"]);
        assert_eq!(pick(1, &[(40, 1, 1)]), ["a"]);
    }

    #[test]
    fn tied_count_uses_feedback_and_prices() {
        let jobs = [job("a", 1, 1, 1), job("b", 1, 1, 3)];
        let cap = [1, 1, 3];
        let mut plan = Plan {
            target: 0.4,
            ..Plan::default()
        };
        let pick = |p: &Plan| select(0, &jobs, cap, cap, p, &[]);
        assert_eq!(pick(&plan), ["b"]);
        plan.long_credit = 3.0;
        assert_eq!(pick(&plan), ["a"]);
        plan.credit.insert("a".into(), 1.0);
        assert_eq!(pick(&plan), ["b"]);
        plan.pressure = [0.0, 0.0, 3.0];
        assert_eq!(pick(&plan), ["a"]);
    }

    #[test]
    fn estimates_are_soft_but_arrival_and_raw_deadline_are_hard() {
        let mut jobs = [job("a", 1, 1, 0), job("b", 1, 1, 0), job("c", 1, 1, 0)];
        jobs[0].arrival = 1;
        jobs[1].deadline = 99;
        let plan = Plan {
            estimates: [("b".into(), 10), ("c".into(), 130)].into(),
            ..Plan::default()
        };
        let cap = [3, 3, 0];
        assert_eq!(select(0, &jobs, cap, cap, &plan, &[]), ["c"]);
    }

    #[test]
    fn backfill_is_not_limited_by_search_width() {
        let jobs: Vec<_> = (0..40).map(|i| job(&format!("{i:02}"), 1, 1, 1)).collect();
        let cap = [40; 3];
        let chosen = select(0, &jobs, cap, cap, &Plan::default(), &[]);
        assert_eq!(
            chosen,
            jobs.iter().map(|j| j.id.clone()).collect::<Vec<_>>()
        );
    }
}
