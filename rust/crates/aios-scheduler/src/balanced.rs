//! Delivery-aware admission for a bounded experimental window.
//! Only settled on-time deliveries earn customer credit. Running work
//! provisionally occupies a turn, with less weight as its deadline slips.
use crate::dispatch::{fits, reserve, Job, Resources, Usage};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Default, Clone)]
pub struct Feedback {
    delivered: BTreeMap<String, u64>,
    long: u64,
    active: BTreeMap<String, Flight>,
    correction: [f64; 2],
    samples: [usize; 2],
}

#[derive(Clone)]
struct Flight {
    start: u64,
    cpu: u64,
    memory: u64,
    tenant: String,
    predicted: u64,
    prior: f64,
    crowded: usize,
    deadline: u64,
    calls: u64,
}

impl Flight {
    fn remaining(&self, now: u64) -> u64 {
        self.predicted
            .saturating_sub(now.saturating_sub(self.start))
            .max(self.predicted / 8)
            .max(1)
    }
}

#[derive(Serialize, Default)]
pub struct Plan {
    pub take: Vec<String>,
    pub estimates: BTreeMap<String, u64>,
    pub target: f64,
    pub pressure: [f64; 3],
    pub credit: BTreeMap<String, f64>,
    pub long_credit: f64,
    pub samples: [usize; 2],
}

// Cold start from the previous NN run. In particular fixed startup time
// does not shrink proportionally to CPU allocation on a one-call job.
fn prior(j: &Job) -> f64 {
    let fast = (j.cpu as f64 / 1000.0 - 0.7).clamp(0.0, 0.3);
    j.duration as f64 * (1.04 + 0.17 / (j.calls.max(1) as f64) + fast * 0.65)
}

impl Feedback {
    // Single-order queue lacks client receipts. Use its forecast ledger
    // only as an exposure proxy. No synthetic completion samples.
    pub(crate) fn from_usage(usage: &Usage) -> Self {
        let mut state = Self::default();
        for (name, r) in usage {
            if name == "\0long" {
                state.long = r[2];
            } else {
                state.delivered.insert(name.clone(), r[2]);
            }
        }
        state
    }
    pub fn started(&mut self, j: &Job, now: u64, predicted: u64, crowded: bool) {
        self.active.insert(
            j.id.clone(),
            Flight {
                start: now,
                cpu: j.cpu,
                memory: j.memory,
                tenant: j.tenant.clone(),
                predicted,
                prior: prior(j),
                crowded: usize::from(crowded),
                deadline: j.deadline,
                calls: j.calls,
            },
        );
    }
    pub fn settle(&mut self, id: &str, end_ns: u64, verified: bool) -> bool {
        let Some(f) = self.active.get(id) else {
            return false;
        };
        if end_ns < f.start.saturating_mul(1_000_000) {
            return false;
        }
        if verified {
            let slot = f.crowded;
            let elapsed = end_ns as f64 / 1e6 - f.start as f64;
            let residual = (elapsed / f.prior).clamp(0.7, 1.6) - 1.0;
            self.correction[slot] = self.correction[slot] * 0.75 + 0.25 * residual;
            self.samples[slot] += 1;
            if end_ns <= f.deadline.saturating_mul(1_000_000) {
                *self.delivered.entry(f.tenant.clone()).or_default() += 1;
                if f.calls >= 3 {
                    self.long += f.calls;
                }
            }
        }
        self.active.remove(id);
        true
    }

    /// Joint 2.0 shares the exact estimator and service ledger with balanced.
    /// Predicted releases affect only projections, never current reservations.
    pub fn joint2(&self, now: u64, ready: &[Job], free: Resources, cap: Resources) -> Plan {
        let (mut plan, _, _) = self.forecast(now, ready, free, cap);
        let running = self.running_releases(now);
        plan.take = crate::joint2::select(now, ready, free, cap, &plan, &running);
        plan
    }

    pub fn running_releases(&self, now: u64) -> Vec<(u64, u64, u64)> {
        self.active
            .values()
            .map(|f| (f.remaining(now), f.cpu, f.memory))
            .collect()
    }

    pub fn calibrated_plan(&self, now: u64, ready: &[Job], free: Resources, cap: Resources) -> Plan {
        self.forecast(now, ready, free, cap).0
    }

    fn forecast<'a>(
        &self,
        now: u64,
        ready: &'a [Job],
        free: Resources,
        cap: Resources,
    ) -> (Plan, Vec<&'a Job>, [f64; 3]) {
        let mut plan = Plan {
            samples: self.samples,
            ..Plan::default()
        };
        let mut credit: BTreeMap<_, _> = self
            .delivered
            .iter()
            .map(|(t, n)| (t.clone(), *n as f64))
            .collect();
        let mut long = self.long as f64;
        for f in self.active.values() {
            let remaining = f.remaining(now);
            let weight = (f.deadline.saturating_sub(now) as f64 / remaining as f64).min(1.0);
            *credit.entry(f.tenant.clone()).or_default() += weight;
            if f.calls >= 3 {
                long += weight * f.calls as f64;
            }
        }
        plan.credit = credit;
        plan.long_credit = long;
        let mut queue: Vec<_> = ready
            .iter()
            .filter(|j| {
                j.arrival <= now
                    && j.duration > 0
                    && j.duration <= j.deadline.saturating_sub(now)
                    && fits(j, [cap[0], cap[1], free[2]])
            })
            .collect();
        if queue.is_empty() {
            return (plan, queue, [0.0; 3]);
        }
        queue.sort_by_key(|j| (j.deadline, j.arrival, &j.id));
        let mut total = [0.0; 3];
        let mut long_demand = 0.0;
        for j in &queue {
            let crowded = !self.active.is_empty()
                || queue
                    .iter()
                    .any(|k| k.id != j.id && fits(j, free) && fits(k, reserve(j, free)));
            let d = (prior(j) * (1.0 + self.correction[usize::from(crowded)]))
                .ceil()
                .max(1.0);
            plan.estimates.insert(j.id.clone(), d as u64);
            for (i, amount) in [j.cpu, j.memory].iter().enumerate() {
                total[i] += *amount as f64 * d;
                plan.pressure[i] = plan.pressure[i]
                    .max(total[i] / ((j.deadline - now) as f64 * cap[i].max(1) as f64));
            }
            total[2] += j.calls as f64;
            if j.calls >= 3 {
                long_demand += j.calls as f64;
            }
        }
        plan.pressure[2] = total[2] / free[2].max(1) as f64;
        let [cpu, mem, calls] = plan.pressure;
        let peak = cpu.max(mem).max(0.01);
        let scarcity = calls / (peak + calls);
        plan.target = (long_demand / total[2].max(1.0) * (0.8 - 0.6 * scarcity)).clamp(0.0, 0.40);
        (plan, queue, total)
    }

    pub fn plan(&self, now: u64, ready: &[Job], mut free: Resources, cap: Resources) -> Plan {
        let (mut plan, mut queue, total) = self.forecast(now, ready, free, cap);
        let mut credit = plan.credit.clone();
        let mut long = plan.long_credit;
        let peak = plan.pressure[0].max(plan.pressure[1]).max(0.01);
        let mut price = plan.pressure;
        for (i, p) in price.iter_mut().enumerate() {
            *p = p.powi(2) / total[i].max(1.0);
        }
        loop {
            let spent = cap[2] - free[2];
            let due = long < plan.target * spent.max(1) as f64;
            let mut best = None;
            for (i, j) in queue.iter().enumerate().filter(|(_, j)| fits(j, free)) {
                let d = plan.estimates[&j.id] as f64;
                let slack = (j.deadline - now) as f64 / d;
                let served = credit.get(&j.tenant).copied().unwrap_or_default();
                // Prefer feasible service, then first coverage, then repay
                // long work. Bounded soft catch-up for later rounds.
                let tier = (slack < 1.0, served >= 0.5, due && j.calls < 3);
                let work = d * (j.cpu as f64 * price[0] + j.memory as f64 * price[1])
                    + j.calls as f64 * price[2];
                let time_cost = d * peak.powi(2) / queue.len() as f64 / 1000.0;
                let score = (work + time_cost)
                    * (1.0 + served * 0.65)
                    * (1.0 + (1.15 - slack).max(0.0) * 4.0);
                if best.is_none_or(|(t, s, _)| (tier, score) < (t, s)) {
                    best = Some((tier, score, i));
                }
            }
            let Some((_, _, i)) = best else { break };
            let j = queue.remove(i);
            plan.take.push(j.id.clone());
            free = reserve(j, free);
            *credit.entry(j.tenant.clone()).or_default() += 1.0;
            if j.calls >= 3 {
                long += j.calls as f64;
            }
        }
        plan
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn job(id: &str, tenant: &str, calls: u64) -> Job {
        Job {
            id: id.into(),
            tenant: tenant.into(),
            arrival: 0,
            deadline: 2000,
            duration: 300,
            cpu: 500,
            memory: 128,
            calls,
            vec_saved_calls: 0,
            vec_saved_duration_ms: 0,
        }
    }
    const CAP: Resources = [500, 256, 12];
    #[test]
    fn first_coverage_precedes_repeat_and_long_debt() {
        let mut f = Feedback::default();
        let a = job("a", "a", 1);
        f.started(&a, 0, 350, false);
        assert!(f.settle("a", 350_000_000, true));
        assert!(!f.settle("a", 350_000_000, true));
        let p = f.plan(
            400,
            &[job("b", "a", 3), job("c", "b", 2)],
            [500, 256, 11],
            CAP,
        );
        assert_eq!(p.take, ["c"]);
    }
    #[test]
    fn late_updates_duration_only_and_failures_do_not_train() {
        let mut f = Feedback::default();
        let j = job("a", "a", 3);
        f.started(&j, 100, 300, true);
        assert!(!f.settle("a", 1, true));
        assert!(f.settle("a", 2_000_000_001, true));
        assert_eq!(f.samples, [0, 1]);
        assert!(f.correction[1] > 0.0);
        assert_eq!(f.long, 0);
        assert!(f.delivered.is_empty());
        f.started(&job("b", "b", 1), 0, 350, false);
        assert!(f.settle("b", 300_000_000, false));
        assert_eq!(f.samples, [0, 1]);
    }
    #[test]
    fn call_scarcity_reduces_target_and_deadlines_override_debt() {
        let mut long = job("l", "a", 3);
        long.deadline = 301;
        let queue = [long, job("s", "b", 1)];
        let f = Feedback::default();
        let low = f.plan(0, &queue, [500, 256, 3], CAP);
        assert!(low.target < f.plan(0, &queue, CAP, CAP).target);
        assert_eq!(low.take, ["s"]);
    }
    #[test]
    fn projected_late_job_loses_provisional_turn() {
        let mut f = Feedback::default();
        let j = job("a", "a", 1);
        f.started(&j, 0, 300, false);
        assert_eq!(f.plan(25, &[], CAP, CAP).credit["a"], 1.0);
        assert_eq!(f.plan(2100, &[], CAP, CAP).credit["a"], 0.0);
    }
}
