use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Default)]
struct Pending {
    seq: u64,
    users: HashMap<String, BTreeSet<u64>>,
}

pub struct MemoryBarrier {
    pending: Mutex<Pending>,
    changed: watch::Sender<()>,
    enabled: bool,
    timeout: Duration,
}

impl Default for MemoryBarrier {
    fn default() -> Self {
        Self {
            pending: Mutex::default(),
            changed: watch::Sender::default(),
            enabled: true,
            timeout: Duration::from_secs(5),
        }
    }
}

pub struct Write {
    barrier: Arc<MemoryBarrier>,
    user: String,
    seq: u64,
}

impl MemoryBarrier {
    pub fn configured() -> Self {
        let defaults = Self::default();
        let enabled = std::env::var("AIOS_MEMORY_WRITE_BARRIER").as_deref() != Ok("false");
        let timeout = std::env::var("AIOS_MEMORY_WRITE_TIMEOUT")
            .ok()
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|seconds| (0.0..=60.0).contains(seconds))
            .map_or(defaults.timeout, Duration::from_secs_f64);
        Self {
            enabled,
            timeout,
            ..defaults
        }
    }

    pub fn register(self: &Arc<Self>, user: String) -> Write {
        let mut pending = self.pending.lock().expect("memory barrier");
        pending.seq += 1;
        let seq = pending.seq;
        pending.users.entry(user.clone()).or_default().insert(seq);
        Write {
            barrier: self.clone(),
            user,
            seq,
        }
    }

    pub async fn wait(&self, user: &str) {
        if !self.enabled {
            return;
        }
        let mut changed = self.changed.subscribe();
        let seq = self.pending.lock().expect("memory barrier").seq;
        let _ = tokio::time::timeout(self.timeout, async {
            loop {
                let has_prior_write = self
                    .pending
                    .lock()
                    .expect("memory barrier")
                    .users
                    .get(user)
                    .and_then(BTreeSet::first)
                    .is_some_and(|first| *first <= seq);
                if !has_prior_write || changed.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        let mut pending = self.barrier.pending.lock().expect("memory barrier");
        if let Some(writes) = pending.users.get_mut(&self.user) {
            writes.remove(&self.seq);
            if writes.is_empty() {
                pending.users.remove(&self.user);
            }
        }
        self.barrier.changed.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_waits_for_prior_writes_for_its_user_only() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let barrier = Arc::new(MemoryBarrier::default());
            let earlier = barrier.register("owner".into());
            let unrelated = barrier.register("another".into());
            let mut read = Box::pin(barrier.wait("owner"));
            assert!(
                tokio::time::timeout(Duration::ZERO, &mut read)
                    .await
                    .is_err()
            );
            let later = barrier.register("owner".into());
            drop(earlier);
            tokio::time::timeout(Duration::from_secs(1), read)
                .await
                .unwrap();
            drop((later, unrelated));
        });
    }
}
