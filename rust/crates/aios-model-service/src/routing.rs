//! Sequential and load-aware model routers with RAII in-flight tracking.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_ROUTE_STATES: usize = 64;
const MAX_LOAD_SKEW: usize = 1;
const DEFAULT_TTFT_MS: f64 = 100.0;

#[derive(Default)]
struct PrefixRouteState {
    in_flight: usize,
    ttft_ms: Option<f64>,
    cooldown_until: Option<Instant>,
    touched: u64,
}

#[derive(Default)]
struct PrefixRoutingState {
    profiles: HashMap<String, PrefixRouteState>,
    sequence: u64,
    // Only successful profile revisions are remembered. Keys are SHA-256
    // digests, never prompts or provider credentials.
    warm: HashMap<String, (String, u64)>,
}

#[derive(Default)]
pub(crate) struct PrefixLatencyRouter(Arc<Mutex<PrefixRoutingState>>);

pub(crate) struct PrefixLease {
    state: Arc<Mutex<PrefixRoutingState>>,
    pub(crate) profile: String,
    prefix: Option<String>,
}

impl PrefixLatencyRouter {
    pub(crate) fn reserve(&self, profiles: &[String], prefix: Option<&str>) -> Option<PrefixLease> {
        let now = Instant::now();
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let eligible = |name: &str| {
            state.profiles.get(name).is_none_or(|profile| {
                profile
                    .cooldown_until
                    .is_none_or(|deadline| deadline <= now)
            })
        };
        let load = |name: &str| {
            state
                .profiles
                .get(name)
                .map_or(0, |profile| profile.in_flight)
        };
        let score = |name: &str| {
            let ttft = state
                .profiles
                .get(name)
                .and_then(|profile| profile.ttft_ms)
                .unwrap_or(DEFAULT_TTFT_MS);
            ttft * (load(name) + 1) as f64
        };
        let fewest = profiles
            .iter()
            .filter(|name| eligible(name))
            .map(|name| load(name))
            .min()?;
        let available = || {
            profiles
                .iter()
                .filter(|name| eligible(name) && load(name) <= fewest.saturating_add(MAX_LOAD_SKEW))
        };
        let fastest = available().min_by(|a, b| score(a).total_cmp(&score(b)))?;
        let fast = crate::fast_routing();
        let profile = prefix
            .and_then(|prefix| {
                let warm = fast.then(|| state.warm.get(prefix)).flatten();
                // Keep the original eligibility, cooldown and one-request skew.
                // Prefer a proven hit inside the same latency window, otherwise
                // use deterministic rendezvous placement.
                let limit = score(fastest) * 1.25;
                let candidates = || available().filter(|name| score(name) <= limit);
                if let Some((known, _)) = warm {
                    if let Some(hit) = candidates().find(|name| *name == known) {
                        return Some(hit);
                    }
                }
                candidates().max_by_key(|name| affinity(prefix, name))
            })
            .unwrap_or(fastest)
            .clone();

        if !state.profiles.contains_key(&profile) && state.profiles.len() >= MAX_ROUTE_STATES {
            let victim = state
                .profiles
                .iter()
                .filter(|(_, value)| value.in_flight == 0)
                .min_by_key(|(_, value)| value.touched)
                .map(|(key, _)| key.clone())?;
            state.profiles.remove(&victim);
        }
        state.sequence = state.sequence.saturating_add(1);
        let sequence = state.sequence;
        let selected = state.profiles.entry(profile.clone()).or_default();
        selected.in_flight += 1;
        selected.touched = sequence;
        Some(PrefixLease {
            state: Arc::clone(&self.0),
            profile,
            prefix: prefix.filter(|_| fast).map(str::to_owned),
        })
    }
}

impl PrefixLease {
    pub(crate) fn observe(
        &self,
        first_token: Option<Duration>,
        status: u16,
        retry_after: Option<u64>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(prefix) = &self.prefix {
            if (200..300).contains(&status) && first_token.is_some() {
                const MAX_PREFIXES: usize = 256;
                if !state.warm.contains_key(prefix) && state.warm.len() >= MAX_PREFIXES {
                    if let Some(victim) = state
                        .warm
                        .iter()
                        .min_by_key(|(_, (_, tick))| *tick)
                        .map(|(key, _)| key.clone())
                    {
                        state.warm.remove(&victim);
                    }
                }
                let tick = state.sequence;
                state
                    .warm
                    .insert(prefix.clone(), (self.profile.clone(), tick));
            } else if state
                .warm
                .get(prefix)
                .is_some_and(|(name, _)| name == &self.profile)
            {
                state.warm.remove(prefix);
            }
        }
        if let Some(profile) = state.profiles.get_mut(&self.profile) {
            if let Some(first_token) = first_token {
                let sample = (first_token.as_secs_f64() * 1000.0).clamp(0.01, 120_000.0);
                profile.ttft_ms = Some(
                    profile
                        .ttft_ms
                        .map_or(sample, |old| old * 0.8 + sample * 0.2),
                );
            }
            if matches!(status, 429 | 503) {
                let seconds = retry_after.unwrap_or(2).clamp(1, 300);
                let next = Instant::now() + Duration::from_secs(seconds);
                profile.cooldown_until =
                    Some(profile.cooldown_until.map_or(next, |old| old.max(next)));
            }
        }
    }
}

impl Drop for PrefixLease {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(profile) = state.profiles.get_mut(&self.profile) {
            profile.in_flight = profile.in_flight.saturating_sub(1);
        }
    }
}

pub(crate) fn prefix_key(query: &Value) -> Option<String> {
    let messages = query.get("messages").and_then(Value::as_array);
    let prelude: Vec<_> = messages
        .into_iter()
        .flatten()
        .take_while(|message| matches!(message["role"].as_str(), Some("system" | "developer")))
        .collect();
    let repository = query.get("repository_prefix").and_then(Value::as_str);
    if prelude.is_empty() && repository.is_none() {
        return None;
    }
    let mut hash = Sha256::new();
    let encoded = serde_json::to_vec(&prelude).ok()?;
    hash.update((encoded.len() as u64).to_be_bytes());
    hash.update(encoded);
    if let Some(repository) = repository {
        hash.update(repository.as_bytes());
    }
    Some(format!("{:x}", hash.finalize()))
}

fn affinity(prefix: &str, profile: &str) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(prefix.as_bytes());
    hash.update(profile.as_bytes());
    hash.finalize().into()
}

pub struct SequentialRouting {
    models: Vec<Value>,
    idx: AtomicUsize,
}

impl SequentialRouting {
    pub fn new(models: Vec<Value>) -> Self {
        Self {
            models,
            idx: AtomicUsize::new(0),
        }
    }

    pub fn select(&self, requested_model: Option<&str>) -> Value {
        if self.models.is_empty() {
            return json!({
                "name": requested_model.unwrap_or("mock-aios-core"),
                "backend": "mock",
            });
        }
        if let Some(req) = requested_model {
            if let Some(found) = self
                .models
                .iter()
                .find(|m| m.get("name").and_then(Value::as_str) == Some(req))
            {
                return found.clone();
            }
        }
        let idx = self.idx.fetch_add(1, Ordering::Relaxed) % self.models.len();
        self.models[idx].clone()
    }
}

type InFlightMap = Arc<Mutex<HashMap<String, usize>>>;

pub struct RouteGuard {
    tracker: Option<(InFlightMap, String)>,
}

impl RouteGuard {
    fn noop() -> Self {
        Self { tracker: None }
    }

    fn new(in_flight: InFlightMap, model_name: String) -> Self {
        Self {
            tracker: Some((in_flight, model_name)),
        }
    }
}

impl Drop for RouteGuard {
    fn drop(&mut self) {
        if let Some((map, name)) = self.tracker.take() {
            if let Ok(mut guard) = map.lock() {
                if let Some(count) = guard.get_mut(&name) {
                    *count = count.saturating_sub(1);
                }
            }
        }
    }
}

pub struct SmartRouting {
    models: Vec<Value>,
    in_flight: InFlightMap,
}

impl SmartRouting {
    pub fn new(models: Vec<Value>) -> Self {
        let mut map = HashMap::with_capacity(models.len());
        for (i, m) in models.iter().enumerate() {
            let name = m
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("m_{i}"));
            map.insert(name, 0);
        }
        Self {
            models,
            in_flight: Arc::new(Mutex::new(map)),
        }
    }

    pub fn in_flight(&self, model_name: &str) -> usize {
        self.in_flight
            .lock()
            .expect("routing lock poisoned")
            .get(model_name)
            .copied()
            .unwrap_or(0)
    }

    pub fn select(&self, requested_model: Option<&str>) -> (Value, RouteGuard) {
        if self.models.is_empty() {
            return (
                json!({
                    "name": requested_model.unwrap_or("mock-aios-core"),
                    "backend": "mock",
                }),
                RouteGuard::noop(),
            );
        }

        let mut map = self.in_flight.lock().expect("routing lock poisoned");

        if let Some(req) = requested_model {
            if let Some((i, found)) = self
                .models
                .iter()
                .enumerate()
                .find(|(_, m)| m.get("name").and_then(Value::as_str) == Some(req))
            {
                let name = found
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("m_{i}"));
                let entry = map.entry(name.clone()).or_insert(0);
                *entry += 1;
                return (
                    found.clone(),
                    RouteGuard::new(Arc::clone(&self.in_flight), name),
                );
            }
        }

        let (best_idx, best) = self
            .models
            .iter()
            .enumerate()
            .min_by_key(|(i, m)| {
                let name = m
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("m_{i}"));
                map.get(&name).copied().unwrap_or(0)
            })
            .expect("models non-empty");

        let name = best
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("m_{best_idx}"));
        let entry = map.entry(name.clone()).or_insert(0);
        *entry += 1;
        (
            best.clone(),
            RouteGuard::new(Arc::clone(&self.in_flight), name),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_prefix_honors_inflight_bound_and_cooldown() {
        let router = PrefixLatencyRouter::default();
        let profiles = vec!["a".to_owned(), "b".to_owned()];
        let first = router.reserve(&profiles, Some("stable")).unwrap();
        let preferred = first.profile.clone();
        drop(first);
        let active = router.reserve(&profiles, Some("stable")).unwrap();
        assert_eq!(active.profile, preferred);
        let peer = router.reserve(&profiles, Some("stable")).unwrap();
        assert_ne!(peer.profile, preferred);
        active.observe(Some(Duration::from_millis(10)), 429, Some(60));
        drop(active);
        drop(peer);
        assert_ne!(
            router.reserve(&profiles, Some("stable")).unwrap().profile,
            preferred
        );
    }

    #[test]
    fn warm_routes_require_success_and_are_evicted_on_overload() {
        let router = PrefixLatencyRouter::default();
        let profiles = vec!["p:1".to_owned(), "q:1".to_owned()];
        let active = router.reserve(&profiles, Some("digest")).unwrap();
        assert!(router.0.lock().unwrap().warm.is_empty());
        active.observe(Some(Duration::from_millis(90)), 200, None);
        assert_eq!(
            router.0.lock().unwrap().warm.contains_key("digest"),
            crate::fast_routing()
        );
        active.observe(None, 503, None);
        assert!(router.0.lock().unwrap().warm.is_empty());
        let next = router.reserve(&profiles, Some("digest")).unwrap();
        assert_ne!(active.profile, next.profile);
        drop((active, next));
        assert!(router
            .0
            .lock()
            .unwrap()
            .profiles
            .values()
            .all(|entry| entry.in_flight == 0));
    }

    #[test]
    fn smart_routing_explicit_selection_tracks_and_releases_in_flight() {
        let router = SmartRouting::new(vec![
            json!({"name": "model-a", "backend": "vllm"}),
            json!({"name": "model-b", "backend": "vllm"}),
        ]);
        assert_eq!(router.in_flight("model-a"), 0);
        assert_eq!(router.in_flight("model-b"), 0);

        {
            let (selected, _guard1) = router.select(Some("model-b"));
            assert_eq!(selected["name"], "model-b");
            assert_eq!(router.in_flight("model-b"), 1);
            assert_eq!(router.in_flight("model-a"), 0);

            // Auto-selection should prefer model-a since model-b has in_flight == 1.
            let (auto_sel, _guard2) = router.select(None);
            assert_eq!(auto_sel["name"], "model-a");
            assert_eq!(router.in_flight("model-a"), 1);
            assert_eq!(router.in_flight("model-b"), 1);
        }

        assert_eq!(router.in_flight("model-a"), 0);
        assert_eq!(router.in_flight("model-b"), 0);
    }

    #[test]
    fn sequential_routing_round_robins_and_honors_explicit() {
        let router = SequentialRouting::new(vec![
            json!({"name": "m1", "backend": "mock"}),
            json!({"name": "m2", "backend": "mock"}),
        ]);
        assert_eq!(router.select(Some("m2"))["name"], "m2");
        assert_eq!(router.select(None)["name"], "m1");
        assert_eq!(router.select(None)["name"], "m2");
        assert_eq!(router.select(None)["name"], "m1");
    }
}
