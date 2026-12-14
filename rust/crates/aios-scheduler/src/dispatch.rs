//! Online deadline admissions. The caller owns the ledger and must commit the
//! batch atomically. Only CPU and memory reservations return on completion.
//! Baseline semantics follow tools/nn/deadline_policy.py.

use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

pub const POLICIES: [&str; 8] = [
    "fifo", "drf", "edf", "fewest", "joint", "adaptive", "balanced", "joint2",
];
const WINDOW: usize = 32;

/// Concurrent millicores, concurrent MiB, remaining or charged model calls.
pub type Resources = [u64; 3];
pub type Usage = BTreeMap<String, Resources>;

/// All times are milliseconds on a common clock. Duration is an estimate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub tenant: String,
    pub arrival: u64,
    pub deadline: u64,
    pub duration: u64,
    pub cpu: u64,
    pub memory: u64,
    pub calls: u64,
    #[serde(default)]
    pub vec_saved_calls: u64,
    #[serde(default)]
    pub vec_saved_duration_ms: u64,
}

impl Job {
    /// Effective model calls after subtracting VEC cache hits.
    #[must_use]
    pub fn effective_calls(&self) -> u64 {
        if self.calls == 0 {
            0
        } else {
            self.calls.saturating_sub(self.vec_saved_calls).max(1)
        }
    }

    /// Effective estimated duration after subtracting VEC-cached stage time.
    #[must_use]
    pub fn effective_duration(&self) -> u64 {
        self.duration
            .saturating_sub(self.vec_saved_duration_ms)
            .max(1)
    }
}

pub(crate) fn fits(job: &Job, free: Resources) -> bool {
    job.cpu <= free[0] && job.memory <= free[1] && job.effective_calls() <= free[2]
}

pub(crate) fn reserve(job: &Job, free: Resources) -> Resources {
    [
        free[0] - job.cpu,
        free[1] - job.memory,
        free[2] - job.effective_calls(),
    ]
}

pub(crate) fn share(used: Resources, capacity: Resources) -> f64 {
    (used[0] as f64 / capacity[0] as f64)
        .max(used[1] as f64 / capacity[1] as f64)
        .max(used[2] as f64 / capacity[2].max(1) as f64)
}

fn charge(used: &mut Resources, j: &Job) {
    used[0] = used[0].saturating_add(j.cpu);
    used[1] = used[1].saturating_add(j.memory);
    used[2] = used[2].saturating_add(j.effective_calls());
}

fn fifo(j: &Job) -> (u64, &str) {
    (j.arrival, &j.id)
}

fn edf(j: &Job) -> (u64, u64, &str) {
    (j.deadline, j.arrival, &j.id)
}

fn drf(
    mut jobs: Vec<&Job>,
    mut free: Resources,
    capacity: Resources,
    usage: &Usage,
) -> Vec<String> {
    let mut ledger = usage.clone();
    let mut batch = Vec::new();
    loop {
        let dominant =
            |j: &Job| share(ledger.get(&j.tenant).copied().unwrap_or_default(), capacity);
        let Some(&job) = jobs.iter().min_by(|a, b| {
            dominant(a)
                .total_cmp(&dominant(b))
                .then_with(|| fifo(a).cmp(&fifo(b)))
        }) else {
            return batch;
        };
        charge(ledger.entry(job.tenant.clone()).or_default(), job);
        batch.push(job.id.clone());
        free = reserve(job, free);
        jobs.retain(|j| j.id != job.id && fits(j, free));
    }
}

// Peak utilization over EDF prefixes for renewable resources, one common
// horizon for nonrenewable calls. All jobs here individually fit and are live.
fn prices(window: &[&Job], free: Resources, now: u64) -> [f64; 3] {
    let (mut cpu, mut memory, mut calls) = (0.0, 0.0, 0.0);
    let (mut pc, mut pm) = (1.0_f64, 1.0_f64);
    let mut span = 1.0;
    for j in window {
        let dur = j.effective_duration() as f64;
        cpu += j.cpu as f64 * dur;
        memory += j.memory as f64 * dur;
        calls += j.effective_calls() as f64;
        span = (j.deadline - now) as f64;
        pc = pc.max(cpu / (span * free[0] as f64));
        pm = pm.max(memory / (span * free[1] as f64));
    }
    let budget = free[2].max(1) as f64;
    [
        pc / (span * free[0] as f64),
        pm / (span * free[1] as f64),
        (calls / budget).max(1.0) / budget,
    ]
}

type Score = (usize, Reverse<u64>, f64, f64);

// Hold unknown or known running reservations throughout the forecast. Only
// starts at now affect the returned batch and its peak tenant share.
fn project<'a>(
    mut order: Vec<&'a Job>,
    mut free: Resources,
    now: u64,
    capacity: Resources,
    usage: &Usage,
    running: &[(u64, u64, u64)],
) -> (Score, Vec<&'a Job>) {
    let mut clock = now;
    let mut events = BinaryHeap::new();
    for &(ms, cpu, mem) in running {
        events.push(Reverse((now.saturating_add(ms.max(1)), cpu, mem)));
    }
    let mut batch = Vec::new();
    let mut ledger = BTreeMap::new();
    let (mut count, mut calls, mut cushion, mut peak) = (0, 0, 0.0, 0.0_f64);
    while !order.is_empty() {
        let mut waiting = Vec::new();
        for j in order {
            if j.duration > j.deadline.saturating_sub(clock) || j.calls > free[2] {
                continue;
            }
            if !fits(j, free) {
                waiting.push(j);
                continue;
            }
            if clock == now {
                batch.push(j);
                let used = ledger
                    .entry(j.tenant.as_str())
                    .or_insert_with(|| usage.get(&j.tenant).copied().unwrap_or_default());
                charge(used, j);
                peak = peak.max(share(*used, capacity));
            }
            free = reserve(j, free);
            let end = clock + j.duration;
            events.push(Reverse((end, j.cpu, j.memory)));
            count += 1;
            calls += j.calls;
            cushion += ((j.deadline - end) as f64 / j.duration as f64).min(1.0);
        }
        let Some(&Reverse((next, _, _))) = events.peek() else {
            break;
        };
        clock = next;
        while let Some(&Reverse((end, cpu, memory))) = events.peek() {
            if end != clock {
                break;
            }
            events.pop();
            free[0] += cpu;
            free[1] += memory;
        }
        order = waiting;
    }
    ((count, Reverse(calls), cushion, -peak), batch)
}

fn joint<'a>(
    deadlines: &[&'a Job],
    free: Resources,
    capacity: Resources,
    usage: &Usage,
    now: u64,
    running: &[(u64, u64, u64)],
) -> Vec<&'a Job> {
    let mut cheap = deadlines.to_vec();
    cheap.sort_by_key(|j| (j.calls, j.duration, edf(j)));
    let mut focus = BTreeSet::new();
    for queue in [deadlines, cheap.as_slice()] {
        focus.extend(queue.iter().take(WINDOW / 2).map(|j| j.id.as_str()));
    }
    for j in deadlines {
        if focus.len() >= WINDOW {
            break;
        }
        focus.insert(j.id.as_str());
    }
    let mut window = deadlines.to_vec();
    window.retain(|j| focus.contains(j.id.as_str()));
    cheap.retain(|j| focus.contains(j.id.as_str()));
    let [pc, pm, pk] = prices(&window, free, now);
    let cost = |j: &Job| {
        (j.cpu as f64 * pc + j.memory as f64 * pm) * j.duration as f64 + j.calls as f64 * pk
    };
    let urgency = |j: &Job| {
        let slack = j.deadline - now - j.duration;
        cost(j) * (1.0 + slack as f64 / (slack + j.duration) as f64)
    };
    let dominant = |j: &Job| share(usage.get(&j.tenant).copied().unwrap_or_default(), capacity);
    let tie = |a: &Job, b: &Job| {
        dominant(a)
            .total_cmp(&dominant(b))
            .then_with(|| edf(a).cmp(&edf(b)))
    };
    let rank = |metric: &dyn Fn(&Job) -> f64| {
        let mut queue = window.clone();
        queue.sort_by(|a, b| metric(a).total_cmp(&metric(b)).then_with(|| tie(a, b)));
        queue
    };
    let mut latest = window.clone();
    latest.sort_by(|a, b| {
        (a.deadline - a.duration)
            .cmp(&(b.deadline - b.duration))
            .then_with(|| tie(a, b))
    });
    let orders = [rank(&urgency), rank(&cost), window, cheap, latest];
    // Insertion order determines the winner on exact ties.
    let mut anchors = Vec::new();
    for &first in orders.iter().filter_map(|q| q.first()) {
        if !anchors.contains(&first) {
            anchors.push(first);
        }
    }
    let mut seen = BTreeSet::new();
    let mut best = None;
    let mut chosen = Vec::new();
    for queue in &orders {
        for &anchor in &anchors {
            let mut trial = vec![anchor];
            trial.extend(queue.iter().copied().filter(|j| j.id != anchor.id));
            if !seen.insert(trial.iter().map(|j| j.id.as_str()).collect::<Vec<_>>()) {
                continue;
            }
            let (score, batch) = project(trial, free, now, capacity, usage, running);
            if Some(score) > best {
                best = Some(score);
                chosen = batch;
            }
        }
    }
    chosen
}

/// Choose starts for a single epoch without mutating caller state. Invalid
/// snapshots, unknown policies and malformed arrived jobs fail closed.
pub fn choose(
    policy: &str,
    now: u64,
    ready: &[Job],
    mut free: Resources,
    capacity: Resources,
    usage: &Usage,
) -> Vec<String> {
    if !POLICIES.contains(&policy)
        || capacity[0] == 0
        || capacity[1] == 0
        || free.iter().zip(capacity).any(|(&f, c)| f > c)
    {
        return Vec::new();
    }
    let mut ids = BTreeSet::new();
    let mut jobs = Vec::new();
    for j in ready.iter().filter(|j| j.arrival <= now) {
        if !ids.insert(&j.id) || j.duration == 0 || j.cpu == 0 || j.memory == 0 {
            return Vec::new();
        }
        if j.duration <= j.deadline.saturating_sub(now) && fits(j, free) {
            jobs.push(j);
        }
    }
    if jobs.is_empty() {
        return Vec::new();
    }
    match policy {
        "joint2" => {
            return crate::balanced::Feedback::from_usage(usage)
                .joint2(now, ready, free, capacity)
                .take
        }
        "balanced" => {
            return crate::balanced::Feedback::from_usage(usage)
                .plan(now, ready, free, capacity)
                .take
        }
        "adaptive" => {
            if ids.len() == ready.len() {
                return crate::adaptive::choose(now, ready, free, capacity, usage);
            }
            let arrived: Vec<_> = ready.iter().filter(|j| j.arrival <= now).cloned().collect();
            return crate::adaptive::choose(now, &arrived, free, capacity, usage);
        }
        "drf" => return drf(jobs, free, capacity, usage),
        "fifo" => jobs.sort_by_key(|j| fifo(j)),
        "fewest" => jobs.sort_by_key(|j| (j.calls, edf(j))),
        _ => jobs.sort_by_key(|j| edf(j)),
    }
    let mut batch = Vec::new();
    if policy == "joint" {
        for j in joint(&jobs, free, capacity, usage, now, &[]) {
            free = reserve(j, free);
            ids.remove(&j.id);
            batch.push(j.id.clone());
        }
    }
    // EDF backfill includes every eligible job outside the projection window.
    for j in jobs {
        if ids.contains(&j.id) && fits(j, free) {
            batch.push(j.id.clone());
            free = reserve(j, free);
        }
    }
    batch
}

/// Same-information admission: ALL policies (`fifo`, `drf`, `edf`, `fewest`, `joint`,
/// `adaptive`, `balanced`, `joint2`) receive the exact same calibrated duration
/// estimates, VEC-adjusted calls/durations, customer credits, and running release
/// forecasts from `feedback`.
pub fn choose_same_info(
    policy: &str,
    now: u64,
    ready: &[Job],
    mut free: Resources,
    capacity: Resources,
    usage: &Usage,
    feedback: &crate::balanced::Feedback,
) -> (Vec<String>, crate::balanced::Plan) {
    if !POLICIES.contains(&policy)
        || capacity[0] == 0
        || capacity[1] == 0
        || free.iter().zip(capacity).any(|(&f, c)| f > c)
    {
        return (Vec::new(), crate::balanced::Plan::default());
    }
    let mut effective_ready = Vec::with_capacity(ready.len());
    let mut ids = BTreeSet::new();
    for j in ready.iter().filter(|j| j.arrival <= now) {
        if !ids.insert(&j.id) || j.duration == 0 || j.cpu == 0 || j.memory == 0 {
            return (Vec::new(), crate::balanced::Plan::default());
        }
        let mut eff = j.clone();
        eff.calls = j.effective_calls();
        eff.duration = j.effective_duration();
        eff.vec_saved_calls = 0;
        eff.vec_saved_duration_ms = 0;
        effective_ready.push(eff);
    }
    let mut plan = feedback.calibrated_plan(now, &effective_ready, free, capacity);
    if effective_ready.is_empty() {
        return (Vec::new(), plan);
    }
    if policy == "joint2" {
        let out = feedback.joint2(now, &effective_ready, free, capacity);
        return (out.take.clone(), out);
    }
    if policy == "balanced" {
        let out = feedback.plan(now, &effective_ready, free, capacity);
        return (out.take.clone(), out);
    }

    // Apply the exact same calibrated durations and running-release forecasts to
    // every baseline policy so no policy has an information advantage.
    let mut calibrated_ready = Vec::with_capacity(effective_ready.len());
    for mut j in effective_ready {
        if let Some(&est) = plan.estimates.get(&j.id) {
            j.duration = est;
        }
        calibrated_ready.push(j);
    }
    let mut jobs: Vec<&Job> = calibrated_ready
        .iter()
        .filter(|j| j.duration <= j.deadline.saturating_sub(now) && fits(j, free))
        .collect();
    if jobs.is_empty() {
        // Fallback to raw duration only if every job fails calibrated estimate (parity with joint2).
        jobs = calibrated_ready
            .iter()
            .filter(|j| {
                ready
                    .iter()
                    .find(|orig| orig.id == j.id)
                    .is_some_and(|orig| orig.effective_duration() <= j.deadline.saturating_sub(now))
                    && fits(j, free)
            })
            .collect();
    }
    if jobs.is_empty() {
        return (Vec::new(), plan);
    }
    let running = feedback.running_releases(now);
    let mut batch = match policy {
        "adaptive" => {
            let owned: Vec<Job> = jobs.iter().map(|&j| j.clone()).collect();
            crate::adaptive::choose(now, &owned, free, capacity, usage)
        }
        "drf" => drf(jobs, free, capacity, usage),
        "joint" => {
            jobs.sort_by_key(|j| edf(j));
            let mut chosen_ids = BTreeSet::new();
            let mut out = Vec::new();
            for j in joint(&jobs, free, capacity, usage, now, &running) {
                free = reserve(j, free);
                chosen_ids.insert(j.id.as_str());
                out.push(j.id.clone());
            }
            for j in &jobs {
                if !chosen_ids.contains(j.id.as_str()) && fits(j, free) {
                    out.push(j.id.clone());
                    free = reserve(j, free);
                }
            }
            out
        }
        _ => {
            match policy {
                "fifo" => jobs.sort_by_key(|j| fifo(j)),
                "fewest" => jobs.sort_by_key(|j| (j.calls, edf(j))),
                _ => jobs.sort_by_key(|j| edf(j)),
            }
            let mut out = Vec::new();
            for j in jobs {
                if fits(j, free) {
                    out.push(j.id.clone());
                    free = reserve(j, free);
                }
            }
            out
        }
    };
    plan.take = batch.clone();
    let _ = &mut batch;
    (batch, plan)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAP: Resources = [2000, 768, 24];

    fn job(id: &str) -> Job {
        Job {
            id: id.into(),
            tenant: "a".into(),
            arrival: 0,
            deadline: 2000,
            duration: 500,
            cpu: 500,
            memory: 128,
            calls: 1,
            vec_saved_calls: 0,
            vec_saved_duration_ms: 0,
        }
    }

    fn pick(policy: &str, jobs: &[Job], free: Resources) -> Vec<String> {
        choose(policy, 0, jobs, free, CAP, &Usage::new())
    }

    #[test]
    fn arrival_deadline_and_zero_call_boundary() {
        let mut jobs = [job("free"), job("late"), job("paid"), job("free")];
        jobs[0].deadline = 500;
        jobs[0].calls = 0;
        jobs[1].deadline = 499;
        jobs[1].calls = 0;
        jobs[3].arrival = 1;
        let cap = [500, 128, 0];
        for policy in ["fifo", "edf", "fewest", "joint", "drf"] {
            assert_eq!(choose(policy, 0, &jobs, cap, cap, &Usage::new()), ["free"]);
            assert!(pick(policy, &[job("x"), job("x")], CAP).is_empty());
            assert!(pick(policy, &[job("x")], [2001, 128, 1]).is_empty());
        }
    }

    #[test]
    fn fewest_ties_use_edf_then_fifo() {
        let mut jobs = [job("c"), job("b"), job("a")];
        jobs[2].calls = 2;
        jobs[2].deadline = 520;
        jobs[0].deadline = 650;
        assert_eq!(pick("fifo", &jobs, CAP), ["a", "b", "c"]);
        assert_eq!(pick("edf", &jobs, CAP), ["a", "c", "b"]);
        assert_eq!(pick("fewest", &jobs, CAP), ["c", "b", "a"]);
    }

    #[test]
    fn drf_recomputes_shares_and_respects_cumulative_usage() {
        let mut jobs = [job("1"), job("2"), job("3")];
        jobs[2].tenant = "b".into();
        assert_eq!(pick("drf", &jobs, [1000, 768, 24]), ["1", "3"]);
        let usage = Usage::from([("a".into(), [0, 0, 12]), ("b".into(), [500, 128, 0])]);
        let batch = choose("drf", 0, &jobs, [500, 128, 12], CAP, &usage);
        assert_eq!(batch, ["3"]);
    }

    #[test]
    fn projected_releases_never_refund_calls() {
        let mut jobs = [job("a"), job("b"), job("c")];
        jobs[0].deadline = 550;
        jobs[0].calls = 2;
        let free = [500, 128, 2];
        assert_eq!(pick("edf", &jobs, free), ["a"]);
        assert_eq!(pick("joint", &jobs, free), ["b"]);
    }

    #[test]
    fn complementary_shapes_beat_one_early_job() {
        let mut jobs = [job("heavy"), job("cpu"), job("mem")];
        jobs[0].cpu = 1500;
        jobs[0].memory = 640;
        jobs[0].deadline = 510;
        jobs[1].cpu = 1500;
        jobs[1].deadline = 550;
        jobs[2].memory = 640;
        jobs[2].deadline = 550;
        assert_eq!(pick("edf", &jobs, CAP), ["heavy"]);
        let mut batch = pick("joint", &jobs, CAP);
        batch.sort();
        assert_eq!(batch, ["cpu", "mem"]);
    }

    #[test]
    fn joint_backfills_outside_the_window() {
        let jobs: Vec<_> = (0..40).rev().map(|i| job(&format!("{i:02}"))).collect();
        let cap = [20000, 5120, 40];
        let batch = choose("joint", 0, &jobs, cap, cap, &Usage::new());
        let expected: Vec<_> = jobs.iter().rev().map(|j| j.id.clone()).collect();
        assert_eq!(batch, expected);
    }

    #[test]
    fn same_info_exposes_identical_calibrated_estimates_and_vec_savings() {
        let mut feedback = crate::balanced::Feedback::default();
        // Train calibration to ~1.4x duration on crowded runs.
        let sample = job("warm");
        feedback.started(&sample, 0, 500, false);
        assert!(feedback.settle("warm", 700_000_000, true));

        let mut j1 = job("tight");
        j1.deadline = 550; // passes raw 500, fails calibrated ~600+!
        let mut j2 = job("vec_cached");
        j2.calls = 3;
        j2.vec_saved_calls = 2; // effective calls = 1
        j2.vec_saved_duration_ms = 200; // effective duration = 300
        j2.deadline = 550;

        for policy in POLICIES {
            let (take, plan) = choose_same_info(
                policy,
                0,
                &[j1.clone(), j2.clone()],
                [500, 128, 1],
                CAP,
                &Usage::new(),
                &feedback,
            );
            assert!(plan.estimates["vec_cached"] < plan.estimates["tight"]);
            assert_eq!(take, ["vec_cached"], "policy {policy} diverged on same-info");
        }
    }
}
