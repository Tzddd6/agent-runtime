//! Experimental order of *already eligible* engineering jobs. This forecast
//! cannot reserve tokens, modify cgroups, or bypass submit_inner's checks.
use super::{ActiveJob, PendingJob};
use aios_scheduler::dispatch::{choose, Job, Resources, Usage, POLICIES};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

use super::super::order_budget::OrderBudget;

pub(super) struct Policy {
    name: String,
    cpu: u64,
    memory: u64,
    calls: Option<u64>,
    tester_cpu: u64,
    ledger: Mutex<Ledger>,
}

#[derive(Default)]
struct Ledger {
    charged: u64,
    usage: Usage,
}

pub(super) struct Running {
    tenant: String,
    cpu: u64,
    memory: u64,
}

pub(super) struct Snapshot<'a> {
    policy: &'a Policy,
    free: Resources,
    capacity: Resources,
    usage: Usage,
}

fn setting(key: &str) -> Result<Option<u64>, String> {
    std::env::var_os(key)
        .map(|raw| {
            raw.to_str()
                .and_then(|s| s.parse().ok())
                .filter(|n| (1..=1_000_000).contains(n))
                .ok_or_else(|| format!("invalid {key}"))
        })
        .transpose()
}

// Whitelist scalar fields before writing to the durable admission record.
// In particular a hint cannot choose an identity, deadline or model budget.
pub(super) fn validated(hints: &Value) -> Option<Value> {
    for (key, value) in hints.as_object()? {
        let range = match key.as_str() {
            "duration_ms" => 1..=600_000,
            "cpu_milli" => 1..=16_000,
            "memory_mib" => 1..=65_536,
            "calls" => 0..=121,
            _ => return None,
        };
        if !range.contains(&value.as_u64()?) {
            return None;
        }
    }
    Some(hints.clone())
}

impl Policy {
    pub(super) fn from_env(slots: usize) -> Result<Option<Self>, String> {
        let Some(raw) = std::env::var_os("AIOS_NN_DISPATCH") else {
            return Ok(None);
        };
        let name = raw
            .to_str()
            .filter(|s| POLICIES.contains(s))
            .ok_or("invalid AIOS_NN_DISPATCH")?;
        Ok(Some(Self {
            name: name.into(),
            cpu: setting("AIOS_NN_DISPATCH_CPU_MILLI")?.unwrap_or(slots as u64 * 500),
            memory: setting("AIOS_NN_DISPATCH_MEMORY_MIB")?.unwrap_or(slots as u64 * 160),
            calls: setting("AIOS_NN_DISPATCH_CALLS")?,
            tester_cpu: super::configured_tester_cpu_milli(
                None,
                std::env::var("AIOS_ENGINEERING_TESTER_CPU_MILLI")
                    .ok()
                    .as_deref(),
            ),
            ledger: Mutex::default(),
        }))
    }

    fn demand(&self, body: &Value) -> Resources {
        let hints = &body["nn_dispatch"];
        let calls = if body["deterministic_stub"] == false {
            body["model_budget"]["calls"]
                .as_u64()
                .unwrap_or(1)
                .clamp(1, 2)
        } else {
            0
        };
        [
            hints["cpu_milli"]
                .as_u64()
                .unwrap_or(self.tester_cpu)
                .clamp(1, 16_000),
            hints["memory_mib"].as_u64().unwrap_or(128).clamp(1, 65_536),
            hints["calls"]
                .as_u64()
                .unwrap_or(calls)
                .clamp(calls.min(1), 121),
        ]
    }

    // One forecast window per daemon. Calls are non-renewable and estimated
    // once at launch; actual authorizations and settlements stay in DRF.
    pub(super) fn started(&self, body: &Value, tenant: &str) -> Running {
        let [cpu, memory, calls] = self.demand(body);
        if calls != 0 {
            let mut ledger = self.ledger.lock();
            // Bound the tenant map even for a long-lived experimental daemon.
            if ledger.charged < self.calls.unwrap_or(121) {
                ledger.charged += calls;
                ledger.usage.entry(tenant.into()).or_default()[2] += calls;
                if calls >= 3 {
                    ledger.usage.entry("\0long".into()).or_default()[2] += calls;
                }
            }
        }
        Running {
            tenant: tenant.into(),
            cpu,
            memory,
        }
    }

    pub(super) fn snapshot(
        &self,
        active: &[Option<ActiveJob>],
        budget: OrderBudget,
    ) -> Snapshot<'_> {
        let calls = self.calls.unwrap_or(if budget == OrderBudget::Capacity121 {
            121
        } else {
            100
        });
        let capacity = [self.cpu, self.memory, calls];
        let mut free = capacity;
        let ledger = self.ledger.lock();
        free[2] = calls.saturating_sub(ledger.charged);
        let mut usage = ledger.usage.clone();
        drop(ledger);
        for slot in active
            .iter()
            .flatten()
            .filter(|job| !job.finished.load(Ordering::Acquire))
        {
            if let Some(r) = &slot.forecast {
                free[0] = free[0].saturating_sub(r.cpu);
                free[1] = free[1].saturating_sub(r.memory);
                let used = usage.entry(r.tenant.clone()).or_default();
                used[0] += r.cpu;
                used[1] += r.memory;
            }
        }
        Snapshot {
            policy: self,
            free,
            capacity,
            usage,
        }
    }
}

impl Snapshot<'_> {
    pub(super) fn pick<'a>(
        self,
        now: f64,
        eligible: impl Iterator<Item = (usize, &'a PendingJob)>,
        fallback: usize,
    ) -> (usize, Value) {
        let now = (now * 1000.0).round() as u64;
        let (indices, ready): (Vec<_>, Vec<_>) = eligible
            .map(|(index, j)| {
                let [cpu, memory, calls] = self.policy.demand(&j.request);
                let deadline = (j.deadline * 1000.0).round() as u64;
                let arrival = deadline
                    .saturating_sub(j.request["deadline_ms"].as_u64().unwrap_or_default())
                    .min(now);
                let duration = j.request["nn_dispatch"]["duration_ms"]
                    .as_u64()
                    .unwrap_or(250)
                    .clamp(1, 600_000);
                (
                    index,
                    Job {
                        id: j.id.clone(),
                        tenant: j.tenant.clone(),
                        arrival,
                        deadline,
                        duration,
                        cpu,
                        memory,
                        calls,
                        vec_saved_calls: 0,
                        vec_saved_duration_ms: 0,
                    },
                )
            })
            .unzip();
        let batch = choose(
            &self.policy.name,
            now,
            &ready,
            self.free,
            self.capacity,
            &self.usage,
        );
        // Submit one and re-plan after the real gate has acknowledged it.
        // A pessimistic hint must never strand an otherwise runnable request.
        let pos = batch
            .first()
            .and_then(|id| ready.iter().position(|job| job.id == *id));
        let selected = pos.map_or(fallback, |p| indices[p]);
        let trace = json!({
            "policy": self.policy.name,
            "job_id": indices.iter().position(|&idx| idx == selected).map(|p| &ready[p].id),
            "eligible": ready.len(),
            "predicted_free": self.free,
            "predicted_capacity": self.capacity,
            "fallback": pos.is_none().then_some("no_predicted_fit"),
        });
        (selected, trace)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_are_predictions_only() {
        assert!(validated(&json!({"calls":3, "duration_ms":100})).is_some());
        for invalid in [
            json!({"tenant_id":"x"}),
            json!({"model_budget":{"calls":1}}),
            json!({"deadline_ms":1000}),
            json!({"cpu_milli":-1}),
            json!({"memory_mib":0}),
            json!({"duration_ms":1.5}),
            json!({"calls":122}),
        ] {
            assert!(validated(&invalid).is_none());
        }
    }

    #[test]
    fn queue_selects_fewest_without_charging_unlaunched_requests() {
        let policy = Policy {
            name: "fewest".into(),
            cpu: 800,
            memory: 256,
            calls: None,
            tester_cpu: 400,
            ledger: Mutex::default(),
        };
        let pending = [3, 1].map(|calls| PendingJob {
            id: format!("job{calls}"),
            tenant: "t".into(),
            deadline: 4.0,
            request: json!({"deadline_ms":3000, "nn_dispatch":{"calls":calls}}),
            confirmed: true,
        });
        let view = || policy.snapshot(&[], OrderBudget::Capacity121);
        let (index, trace) = view().pick(1.1, pending.iter().enumerate(), 0);
        assert_eq!(index, 1);
        assert!(trace["fallback"].is_null());
        assert_eq!(view().free, [800, 256, 121]);
        let _ = policy.started(&pending[0].request, "t");
        assert_eq!(view().usage["\0long"], [0, 0, 3]);
        assert_eq!(view().usage["t"], [0, 0, 3]);
        assert_eq!(view().free, [800, 256, 118]);
        let (_, trace) = view().pick(3.9, pending.iter().enumerate(), 0);
        assert_eq!(trace["fallback"], "no_predicted_fit");
    }
}
