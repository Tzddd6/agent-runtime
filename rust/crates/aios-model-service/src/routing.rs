//! Sequential and load-aware model routers with RAII in-flight tracking.

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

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
