//! Offline multi-order admissions over one private harness connection.
//! The harness reaps client cgroups. This ledger owns all reservations,
//! independently of the model service's per-identity hard limit.
use aios_scheduler::balanced::Feedback;
use aios_scheduler::dispatch::{choose, choose_same_info, Job, Resources, Usage, POLICIES};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Ledger {
    feedback: Feedback,
    now: u64,
    known: BTreeMap<String, Job>,
    active: BTreeSet<String>,
    booked: BTreeSet<String>,
}

impl Ledger {
    fn admit(&mut self, policy: &str, cap: Resources, input: Value) -> io::Result<Value> {
        let now = input["now"].as_u64().ok_or(io::ErrorKind::InvalidInput)?;
        let ready: Vec<Job> = serde_json::from_value(input["ready"].clone())?;
        let running: BTreeSet<String> = serde_json::from_value(input["running"].clone())?;
        if now < self.now || now > 600_000 || !running.is_subset(&self.active) || ready.len() > 32 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut seen = BTreeSet::new();
        for j in &ready {
            if j.id.is_empty()
                || j.tenant.is_empty()
                || j.tenant.contains('\0')
                || j.arrival > now
                || j.deadline > 600_000
                || j.duration == 0
                || j.duration > 600_000
                || j.cpu == 0
                || j.cpu > cap[0]
                || j.memory == 0
                || j.memory > cap[1]
                || j.calls == 0
                || j.effective_calls() > cap[2]
                || !seen.insert(&j.id)
                || self.booked.contains(&j.id)
                || self.known.get(&j.id).is_some_and(|old| old != j)
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
        }
        self.known
            .extend(ready.iter().map(|j| (j.id.clone(), j.clone())));
        if self.known.len() > 128 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut free = cap;
        let mut usage = Usage::new();
        let mut long_calls = 0;
        for id in &self.booked {
            let job = &self.known[id];
            let used = usage.entry(job.tenant.clone()).or_default();
            if running.contains(id) {
                used[0] += job.cpu;
                used[1] += job.memory;
                free[0] -= job.cpu;
                free[1] -= job.memory;
            }
            used[2] += job.effective_calls();
            free[2] -= job.effective_calls();
            if job.calls >= 3 {
                long_calls += job.calls;
            }
        }
        usage.insert("\0long".into(), [0, 0, long_calls]);
        let same_info = input["same_info"].as_bool().unwrap_or(false);
        let start = Instant::now();
        let mut feedback = self.feedback.clone();
        let mut trace = None;
        let take = if same_info || matches!(policy, "balanced" | "joint2") {
            let reports = input["reports"]
                .as_object()
                .ok_or(io::ErrorKind::InvalidInput)?;
            if reports.len() != self.active.len() - running.len() {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            for id in self.active.difference(&running) {
                let row = reports.get(id).ok_or(io::ErrorKind::InvalidInput)?;
                let end = row["end_ns"].as_u64().ok_or(io::ErrorKind::InvalidInput)?;
                let valid = row["verified"]
                    .as_bool()
                    .ok_or(io::ErrorKind::InvalidInput)?;
                if end >= (now + 1) * 1_000_000 || !feedback.settle(id, end, valid) {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
            }
            let (ids, plan) = if same_info {
                choose_same_info(policy, now, &ready, free, cap, &usage, &feedback)
            } else if policy == "joint2" {
                let p = feedback.joint2(now, &ready, free, cap);
                (p.take.clone(), p)
            } else {
                let p = feedback.plan(now, &ready, free, cap);
                (p.take.clone(), p)
            };
            for id in &ids {
                let est = plan
                    .estimates
                    .get(id)
                    .copied()
                    .unwrap_or_else(|| self.known[id].effective_duration());
                feedback.started(
                    &self.known[id],
                    now,
                    est,
                    running.len() + ids.len() > 1,
                );
            }
            trace = Some(plan);
            ids
        } else {
            choose(policy, now, &ready, free, cap, &usage)
        };
        let ns = start.elapsed().as_nanos();
        let mut remaining = free;
        let mut next = running;
        for id in &take {
            if !seen.contains(id) || !next.insert(id.clone()) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let job = &self.known[id];
            for (slot, demand) in remaining
                .iter_mut()
                .zip([job.cpu, job.memory, job.effective_calls()])
            {
                *slot = slot.checked_sub(demand).ok_or(io::ErrorKind::InvalidData)?;
            }
        }
        self.now = now;
        self.feedback = feedback;
        self.active = next;
        self.booked.extend(take.iter().cloned());
        Ok(
            json!({"plan":trace,"policy":policy,"pid":std::process::id(),"take":take,"free":free,"long_calls":long_calls,"ns":ns}),
        )
    }
}

pub(super) fn serve(mut socket: UnixStream, policy: String, cap: Resources) -> io::Result<()> {
    let mut ledger = Ledger::default();
    let mut reader = BufReader::new(socket.try_clone()?);
    loop {
        let mut frame = Vec::new();
        if reader.by_ref().take(65536).read_until(b'\n', &mut frame)? == 0 {
            return Ok(());
        }
        if frame.last() != Some(&b'\n') {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let reply = ledger.admit(&policy, cap, serde_json::from_slice(&frame)?)?;
        writeln!(socket, "{reply}")?;
    }
}

pub(super) fn start() -> io::Result<()> {
    let Some(path) = env::var_os("AIOS_NN_BUNDLE_SOCKET") else {
        return Ok(());
    };
    let policy = env::var("AIOS_NN_DISPATCH").unwrap_or_default();
    let cap: Resources =
        serde_json::from_str(&env::var("AIOS_NN_BUNDLE_LIMITS").unwrap_or_default())?;
    if !POLICIES.contains(&policy.as_str())
        || cap.contains(&0)
        || cap[0] > 2000
        || cap[1] > 768
        || cap[2] > 120
        || env::var("AIOS_NN_ORDER_MAX_CALLS").as_deref() != Ok("121")
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let socket = UnixStream::connect(path)?;
    socket.set_read_timeout(Some(Duration::from_secs(45)))?;
    socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    std::thread::Builder::new()
        .name("nn-bundles".into())
        .spawn(move || {
            if let Err(error) = serve(socket, policy, cap) {
                eprintln!("NN bundle dispatch failed: {error}");
            }
        })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_observed_completions_earn_credit() {
        let mut ledger = Ledger::default();
        let cap = [1000, 384, 4];
        let job = json!({"id":"x","tenant":"t","cpu":500,"memory":128,"calls":3,"arrival":0,"deadline":500,"duration":300});
        ledger
            .admit(
                "balanced",
                cap,
                json!({"now":0,"ready":[job],"running":[],"reports":{}}),
            )
            .unwrap();
        let mut event = json!({"now":310,"ready":[],"running":[],"reports":{}});
        assert!(ledger.admit("balanced", cap, event.clone()).is_err());
        event["reports"]["x"] = json!({"end_ns":320000000,"verified":true});
        assert!(ledger.admit("balanced", cap, event.clone()).is_err());
        event["now"] = json!(320);
        let result = ledger.admit("balanced", cap, event).unwrap();
        assert_eq!(result["free"], json!([1000, 384, 1]));
        assert_eq!(result["plan"]["credit"]["t"], 1.0);
    }

    #[test]
    fn reaping_returns_only_renewables() {
        let mut ledger = Ledger::default();
        let cap = [1000, 384, 4];
        let job = json!({"id":"x","tenant":"t","cpu":500,"memory":128,"calls":3,"arrival":0,"deadline":500,"duration":300});
        let first = json!({"now":0,"ready":[job],"running":[]});
        assert_eq!(
            ledger.admit("adaptive", cap, first.clone()).unwrap()["take"],
            json!(["x"])
        );
        assert!(ledger.admit("adaptive", cap, first).is_err());
        for (now, running, free) in [(1, vec!["x"], [500, 256, 1]), (2, vec![], [1000, 384, 1])] {
            let event = json!({"now":now,"ready":[],"running":running});
            let reply = ledger.admit("adaptive", cap, event).unwrap();
            assert_eq!(reply["free"], json!(free));
            assert_eq!(reply["long_calls"], 3);
        }
        assert!(ledger
            .admit("adaptive", cap, json!({"now":3,"ready":[],"running":["x"]}))
            .is_err());
    }
}
