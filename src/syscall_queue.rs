use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct Lane {
    slots: Arc<Semaphore>,
    waiting: AtomicUsize,
    running: AtomicUsize,
}

impl Lane {
    fn new(slots: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(slots)),
            waiting: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
        }
    }
}

pub struct SyscallQueues {
    lanes: [Arc<Lane>; 4],
}

pub struct Queued {
    lane: Arc<Lane>,
    waiting: bool,
    pub enqueued: f64,
}

pub struct Active {
    lane: Arc<Lane>,
    _permit: OwnedSemaphorePermit,
}

impl Default for SyscallQueues {
    fn default() -> Self {
        Self {
            lanes: [Lane::new(16), Lane::new(16), Lane::new(1), Lane::new(1)].map(Arc::new),
        }
    }
}

impl SyscallQueues {
    pub fn enqueue(&self, kind: &str) -> Result<Option<Queued>, &'static str> {
        let index = match kind.to_ascii_lowercase().as_str() {
            "llm" => 0,
            "tool" => 1,
            "memory" => 2,
            "storage" => 3,
            _ => return Ok(None),
        };
        let lane = &self.lanes[index];
        let mut waiting = lane.waiting.load(Ordering::Acquire);
        loop {
            if waiting >= 128 {
                return Err("syscall queue is full");
            }
            match lane.waiting.compare_exchange_weak(
                waiting,
                waiting + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => waiting = current,
            }
        }
        Ok(Some(Queued {
            lane: lane.clone(),
            waiting: true,
            enqueued: now(),
        }))
    }

    pub fn snapshot(&self) -> (Value, Value) {
        let mut queues = json!({});
        let mut active = json!({});
        for (name, lane) in ["llm", "tool", "memory", "storage"]
            .into_iter()
            .zip(&self.lanes)
        {
            queues[name] = json!(lane.waiting.load(Ordering::Acquire));
            active[name] = json!(lane.running.load(Ordering::Acquire));
        }
        (queues, active)
    }
}

impl Queued {
    pub async fn enter(mut self) -> Result<Active, &'static str> {
        let permit = self
            .lane
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| "syscall queue unavailable")?;
        self.lane.running.fetch_add(1, Ordering::AcqRel);
        self.lane.waiting.fetch_sub(1, Ordering::AcqRel);
        self.waiting = false;
        Ok(Active {
            lane: self.lane.clone(),
            _permit: permit,
        })
    }
}

impl Drop for Queued {
    fn drop(&mut self) {
        if self.waiting {
            self.lane.waiting.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.lane.running.fetch_sub(1, Ordering::AcqRel);
    }
}

pub fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub fn include_wait(result: &mut Value, queued: f64) {
    let Some(start) = result["metrics"]["start_times"][0].as_f64() else {
        return;
    };
    let wait = (start - queued).max(0.0);
    let previous_wait = result["metrics"]["waiting_times"][0]
        .as_f64()
        .unwrap_or_default();
    result["metrics"]["waiting_times"][0] = json!(wait);
    if let Some(first) = result["metrics"]["turnaround_times"]
        .as_array_mut()
        .and_then(|times| times.first_mut())
    {
        *first = json!((first.as_f64().unwrap_or_default() + wait - previous_wait).max(0.0));
    }
    for key in [
        "start_times",
        "end_times",
        "waiting_times",
        "turnaround_times",
    ] {
        result[key] = result["metrics"][key].clone();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_llm_lane_does_not_block_memory() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let queues = SyscallQueues::default();
            let mut llm = Vec::new();
            for _ in 0..16 {
                llm.push(
                    queues
                        .enqueue("llm")
                        .unwrap()
                        .unwrap()
                        .enter()
                        .await
                        .unwrap(),
                );
            }
            let mut waiting = Box::pin(queues.enqueue("llm").unwrap().unwrap().enter());
            assert!(
                tokio::time::timeout(std::time::Duration::ZERO, &mut waiting)
                    .await
                    .is_err()
            );
            let memory = queues
                .enqueue("memory")
                .unwrap()
                .unwrap()
                .enter()
                .await
                .unwrap();
            assert_eq!(queues.snapshot().0["llm"], 1);
            assert_eq!(queues.snapshot().1["memory"], 1);
            drop(llm.pop());
            let admitted = waiting.await.unwrap();
            assert_eq!(queues.snapshot().0["llm"], 0);
            drop((memory, llm, admitted));
            assert_eq!(
                queues.snapshot().1,
                json!({"llm":0,"tool":0,"memory":0,"storage":0})
            );
        });
    }
}
