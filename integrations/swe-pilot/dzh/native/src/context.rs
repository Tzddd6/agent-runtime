//! Per-PID context snapshot store for Round-Robin time-slice preemption.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// Advance an existing iterator through one RR slice, without peeking past the last consumed token.
/// The caller retains its iterator and owns the token delay and the accumulated output.
pub fn advance_slice<T, E>(
    tokens: &mut impl Iterator<Item = Result<T, E>>,
    time_limit_secs: Option<f64>,
    mut consume: impl FnMut(T) -> Result<(), E>,
) -> Result<bool, E> {
    let start = Instant::now();
    for token in tokens {
        consume(token?)?;
        if time_limit_secs.is_some_and(|limit| start.elapsed().as_secs_f64() >= limit) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Saved state of a preempted Round-Robin LLM generation slice.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextSnapshot {
    pub pid: u64,
    pub model_name: String,
    pub messages: Vec<serde_json::Value>,
    pub accumulated: Vec<String>,
    pub cursor: usize,
    pub updated_at: f64,
}

impl ContextSnapshot {
    /// Returns the concatenated accumulated text so far.
    pub fn accumulated_text(&self) -> String {
        self.accumulated.concat()
    }
}

/// Thread-safe context store mapping PID -> [`ContextSnapshot`] across RR slices.
#[derive(Clone, Default)]
pub struct SimpleContextStore {
    inner: Arc<Mutex<HashMap<u64, ContextSnapshot>>>,
}

impl SimpleContextStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn check_restoration(&self, pid: u64) -> bool {
        self.inner.lock().contains_key(&pid)
    }

    pub fn load_context(&self, pid: u64) -> Option<ContextSnapshot> {
        self.inner.lock().get(&pid).cloned()
    }

    pub fn clear_restoration(&self, pid: u64) -> Option<ContextSnapshot> {
        self.inner.lock().remove(&pid)
    }

    pub fn save_snapshot(&self, snapshot: ContextSnapshot) {
        self.inner.lock().insert(snapshot.pid, snapshot);
    }

    pub fn len(&self) -> usize {
        self.inner.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().is_empty()
    }

    pub fn pids(&self) -> Vec<u64> {
        self.inner.lock().keys().copied().collect()
    }

    /// Consumes tokens from `tokens` starting at any previously saved cursor for `pid`,
    /// stopping if `time_limit` expires.
    ///
    /// Returns `(accumulated_text, finished)`. When `!finished`, the cursor and accumulated
    /// prefix are saved under `pid`; when `finished`, any existing snapshot is cleared.
    pub fn save_slice(
        &self,
        pid: u64,
        model_name: impl Into<String>,
        messages: Vec<serde_json::Value>,
        tokens: &[String],
        time_limit: Option<Duration>,
        per_token_delay: Duration,
    ) -> (String, bool) {
        let model_name = model_name.into();
        let saved = self.load_context(pid);
        let (mut accumulated, mut cursor) = match saved {
            Some(ctx) => (ctx.accumulated, ctx.cursor),
            None => (Vec::new(), 0),
        };

        let mut stream = tokens
            .iter()
            .skip(cursor)
            .map(Ok::<_, std::convert::Infallible>);
        let finished = advance_slice(&mut stream, time_limit.map(|d| d.as_secs_f64()), |token| {
            if per_token_delay > Duration::ZERO {
                std::thread::sleep(per_token_delay);
            }
            accumulated.push(token.clone());
            cursor += 1;
            Ok(())
        })
        .expect("token slice has no fallible operations");

        let text = accumulated.concat();
        if !finished {
            let updated_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0);
            self.save_snapshot(ContextSnapshot {
                pid,
                model_name,
                messages,
                cursor,
                accumulated,
                updated_at,
            });
        } else {
            self.clear_restoration(pid);
        }

        (text, finished)
    }
}

#[cfg(test)]
mod tests {
    use super::advance_slice;
    use std::cell::Cell;
    use std::convert::Infallible;

    #[test]
    fn a_preempted_iterator_is_never_probed_past_its_last_consumed_token() {
        let pulls = Cell::new(0);
        let mut stream = ["a", "中", "🙂"]
            .into_iter()
            .inspect(|_| pulls.set(pulls.get() + 1))
            .map(Ok::<_, Infallible>);
        let mut output = String::new();
        for count in 1..=3 {
            let finished = advance_slice(&mut stream, Some(0.0), |token| {
                output.push_str(token);
                Ok(())
            })
            .unwrap();
            assert!(!finished);
            assert_eq!(pulls.get(), count);
        }
        assert!(advance_slice(&mut stream, Some(0.0), |_| Ok(())).unwrap());
        assert_eq!(output, "a中🙂");
    }
}
