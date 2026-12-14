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
    capacity: Resources,
    now: u64,
    releases: BinaryHeap<Reverse<(u64, u64, u64)>>,
    long_due: bool,
}

impl Forecast<'_> {
    fn project(&self, mut order: Vec<usize>) -> ((usize, f64), Vec<usize>) {
        let mut free = self.free;
        let mut clock = self.now;
        let mut events = self.releases.clone();
        let mut batch = Vec::new();
        let mut served: Vec<&str> = Vec::new();
        let mut due = self.long_due;
        let mut utility = 0.0_f64;
        let calls_tight = (6..=18).contains(&self.capacity[2]) && self.free[2] <= 16;
        while !order.is_empty() {
            order.retain(|&i| {
                let c = &self.window[i];
                let j = c.job;
                let eff_calls = j.effective_calls();
                let remaining = j.deadline.saturating_sub(clock);
                let guarded = if c.duration >= 200 {
                    c.duration + (c.duration * 14) / 100
                } else {
                    c.duration
                };
                if guarded > remaining
                    || j.effective_duration() > remaining
                    || eff_calls > free[2]
                {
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
                    1.65
                } else {
                    0.0
                };
                // Value remaining nonrenewable calls when call quota is tight unless serving overdue long debt.
                let call_reserve = if calls_tight && eff_calls >= 2 && long == 0.0 {
                    0.48 * (eff_calls - 1) as f64
                } else {
                    0.0
                };
                // Favor CPU-efficient packing when CPU cores are the sole bottleneck, unless serving overdue long debt.
                let cpu_work_pen = if self.capacity[0] <= 1200 && self.capacity[2] >= 20 && long == 0.0 {
                    0.35 * (j.cpu as f64 * c.duration as f64)
                        / (self.capacity[0].max(1) as f64 * 450.0)
                } else {
                    0.0
                };
                // Penalize predicted completions inside a 16% tail-risk error band.
                let slack = (remaining - c.duration) as f64 / c.duration.max(1) as f64;
                let risk = (1.0 - slack / 0.16).max(0.0);
                let weight = if launches { 1.0 } else { 0.45 };
                utility += weight * (coverage + long - c.cost - call_reserve - cpu_work_pen) - risk;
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
        let mut density = edf.clone();
        let w = &self.window;
        cheap.sort_by_key(|&i| (w[i].job.effective_calls(), w[i].duration));
        latest.sort_by_key(|&i| w[i].latest());
        cost.sort_by(|&a, &b| w[a].cost.total_cmp(&w[b].cost));
        let urgency = |c: &Candidate| {
            let slack = c.latest().saturating_sub(self.now) as f64;
            c.cost * (1.0 + slack / (slack + c.duration as f64))
        };
        urgent.sort_by(|&a, &b| urgency(&w[a]).total_cmp(&urgency(&w[b])));
        density.sort_by(|&a, &b| {
            let score = |c: &Candidate| {
                let slack = (c.job.deadline.saturating_sub(self.now + c.duration)) as f64
                    / c.duration.max(1) as f64;
                let calls = c.job.effective_calls().max(1) as f64;
                (c.cost * calls) / (0.6 + slack.min(2.0))
            };
            score(&w[a]).total_cmp(&score(&w[b]))
        });
        catch_up.sort_by(|&a, &b| {
            let rank = |c: &Candidate| (c.credit >= 0.5, self.long_due && c.job.calls < 3);
            rank(&w[a])
                .cmp(&rank(&w[b]))
                .then_with(|| w[a].credit.total_cmp(&w[b].credit))
                .then_with(|| w[a].cost.total_cmp(&w[b].cost))
        });
        let orders = [density, urgent, cost, edf, cheap, latest, catch_up];
        let mut anchors = Vec::new();
        for order in &orders {
            for &i in order.iter().filter(|&&i| fits(w[i].job, self.free)).take(3) {
                if !anchors.contains(&i) {
                    anchors.push(i);
                }
            }
        }
        anchors.truncate(8);
        let mut best: Option<(usize, f64)> = None;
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
            // Pairwise first-batch packing across top anchors to avoid greedy fragmentation.
            for (idx_a, &a) in anchors.iter().take(6).enumerate() {
                let after_a = reserve(w[a].job, self.free);
                for &b in anchors.iter().skip(idx_a + 1).take(5) {
                    if !fits(w[b].job, after_a) {
                        continue;
                    }
                    let mut trial = Vec::with_capacity(queue.len());
                    trial.push(a);
                    trial.push(b);
                    trial.extend(queue.iter().copied().filter(|&i| i != a && i != b));
                    let (score, batch) = self.project(trial);
                    if best.is_none_or(|old| score > old) {
                        best = Some(score);
                        chosen = batch;
                    }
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
            let dur = j.effective_duration();
            j.arrival <= now
                && dur > 0
                && dur <= j.deadline.saturating_sub(now)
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
            .unwrap_or_else(|| j.effective_duration())
            .max(1)
    };
    let mut window: Vec<_> = jobs
        .iter()
        .copied()
        .filter(|j| estimate(j) <= j.deadline - now)
        .collect();
    if window.len() > WINDOW {
        window[WINDOW / 2..].sort_by_key(|j| (j.effective_calls(), estimate(j)));
        window.truncate(WINDOW);
        window.sort_by_key(|j| (j.deadline, j.arrival, &j.id));
    }
    let mut total = [0.0; 3];
    for j in &window {
        total[0] += j.cpu as f64 * estimate(j) as f64;
        total[1] += j.memory as f64 * estimate(j) as f64;
        total[2] += j.effective_calls() as f64;
    }
    let norm = plan.pressure.iter().map(|p| p * p).sum::<f64>().max(1e-9);
    let mut price = plan.pressure;
    for (p, amount) in price.iter_mut().zip(total) {
        *p = p.powi(2) * window.len() as f64 / (norm * amount.max(1.0));
    }
    let long_due = if (6..=18).contains(&capacity[2]) {
        plan.long_credit < 2.5
    } else {
        plan.long_credit < 1.5
            || plan.long_credit < plan.target * capacity[2].saturating_sub(free[2]).max(1) as f64
            || (plan.long_credit < 2.5 && capacity[2].saturating_sub(free[2]) >= 6)
    };
    let forecast = Forecast {
        window: window
            .into_iter()
            .map(|j| {
                let duration = estimate(j);
                let work = duration as f64 * (j.cpu as f64 * price[0] + j.memory as f64 * price[1]);
                Candidate {
                    job: j,
                    duration,
                    cost: work + j.effective_calls() as f64 * price[2],
                    credit: plan.credit.get(&j.tenant).copied().unwrap_or_default(),
                }
            })
            .collect(),
        free,
        capacity,
        now,
        releases: running
            .iter()
            .map(|&(ms, cpu, mem)| Reverse((now.saturating_add(ms.max(1)), cpu, mem)))
            .collect(),
        long_due,
    };
    let mut batch = Vec::new();
    for i in forecast.search() {
        let j = forecast.window[i].job;
        free = reserve(j, free);
        batch.push(j.id.clone());
    }
    // Preserve scarcity & risk decisions when nonrenewable calls are tight; backfill safe work otherwise.
    let projected = batch.len();
    let calls_scarce = capacity[2] <= 18 && free[2] <= 12;
    jobs.sort_by_key(|j| (estimate(j) > j.deadline - now, j.effective_calls(), j.deadline, j.arrival));
    for j in jobs {
        let rem = j.deadline.saturating_sub(now);
        let est = estimate(j);
        let min_slack = if est >= 200 { 0.15 } else { 0.08 };
        let safe_slack = rem.saturating_sub(est) as f64 / est.max(1) as f64 >= min_slack;
        let allow_calls = !calls_scarce || j.effective_calls() <= 1 || (long_due && j.calls >= 3);
        let fallback_only = batch.is_empty() && running.is_empty();
        if ((est <= rem && safe_slack && allow_calls) || fallback_only)
            && fits(j, free)
            && !batch[..projected].contains(&j.id)
        {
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
            vec_saved_calls: 0,
            vec_saved_duration_ms: 0,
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
