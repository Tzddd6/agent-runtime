use dashmap::DashMap;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[derive(Default)]
struct UserWrites {
    sequence: u64,
    by_token: HashMap<String, u64>,
    pending: BTreeSet<u64>,
}

#[derive(Default)]
struct UserBarrier {
    writes: Mutex<UserWrites>,
    completed: Condvar,
}

#[derive(Default)]
pub struct WriteBarrier {
    users: DashMap<String, Arc<UserBarrier>>,
}

impl WriteBarrier {
    fn user(&self, user: &str) -> Option<Arc<UserBarrier>> {
        self.users.get(user).map(|entry| entry.clone())
    }

    pub fn register(&self, user: &str, token: String) -> u64 {
        let entry = self.users.entry(user.to_owned()).or_default().clone();
        let mut writes = entry.writes.lock().unwrap();
        writes.sequence += 1;
        let seq = writes.sequence;
        writes.by_token.insert(token, seq);
        writes.pending.insert(seq);
        seq
    }

    pub fn complete(&self, user: &str, token: &str) {
        if let Some(entry) = self.user(user) {
            let mut writes = entry.writes.lock().unwrap();
            if let Some(seq) = writes.by_token.remove(token) {
                writes.pending.remove(&seq);
                entry.completed.notify_all();
            }
        }
    }

    pub fn sequence(&self, user: &str) -> u64 {
        self.user(user)
            .map_or(0, |entry| entry.writes.lock().unwrap().sequence)
    }

    pub fn wait(&self, user: &str, target: u64, timeout: Duration) -> bool {
        let Some(entry) = self.user(user) else {
            return true;
        };
        let (writes, _) = entry
            .completed
            .wait_timeout_while(entry.writes.lock().unwrap(), timeout, |state| {
                state.pending.first().is_some_and(|seq| *seq <= target)
            })
            .unwrap();
        writes.pending.first().is_none_or(|seq| *seq > target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_earlier_writes_for_the_same_user_block() {
        let barrier = WriteBarrier::default();
        let first = barrier.register("a", "first".into());
        barrier.register("a", "second".into());
        assert!(barrier.wait("b", first, Duration::ZERO));
        assert!(!barrier.wait("a", first, Duration::ZERO));
        barrier.complete("b", "first");
        assert!(!barrier.wait("a", first, Duration::ZERO));
        barrier.complete("a", "first");
        assert!(barrier.wait("a", first, Duration::ZERO));
        assert!(!barrier.wait("a", barrier.sequence("a"), Duration::ZERO));
    }
}
