//! Concurrent request dispatcher with per-request timeout, cancellation, and zero retries.

use crate::mock::run_mock;
use crate::profiles::{ActiveCallGuard, Broker, ResolvedModelConfig};
use crate::protocol::{ClientFrame, ServerFrame, DEFAULT_TIMEOUT_MS};
use crate::routing::{prefix_key, PrefixLatencyRouter, PrefixLease};
use crate::upstream::{StreamTiming, UpstreamClient};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Semaphore};

const MAX_CONCURRENT_COMPLETIONS: usize = 64;

pub type DeltaSink = mpsc::Sender<String>;

type Inflight = Arc<Mutex<HashMap<u64, Option<oneshot::Sender<()>>>>>;

struct InflightGuard {
    id: u64,
    inflight: Inflight,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.inflight.lock() {
            map.remove(&self.id);
        }
    }
}

enum CompletionTarget {
    Mock { model_name: String },
    Upstream(ResolvedModelConfig, PrefixLease),
}

pub(crate) struct Completion {
    frame: ClientFrame,
    target: CompletionTarget,
    cancel: oneshot::Receiver<()>,
    deadline: tokio::time::Instant,
    _inflight: InflightGuard,
    _active_call: ActiveCallGuard,
}

pub struct Engine {
    pub broker: Broker,
    upstream: UpstreamClient,
    semaphore: Arc<Semaphore>,
    inflight: Inflight,
    admission: Mutex<()>,
    routing: PrefixLatencyRouter,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    pub fn try_new() -> Result<Self, reqwest::Error> {
        Ok(Self {
            broker: Broker::default(),
            upstream: UpstreamClient::new()?,
            semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_COMPLETIONS)),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            admission: Mutex::new(()),
            routing: PrefixLatencyRouter::default(),
        })
    }

    pub fn new() -> Self {
        Self::try_new().expect("failed to initialize upstream HTTP client")
    }

    pub async fn dispatch(&self, frame: ClientFrame, sink: DeltaSink) -> ServerFrame {
        if frame.op == "complete" {
            return match self.admit(frame) {
                Ok(completion) => self.run(completion, sink).await,
                Err(response) => response,
            };
        }
        self.control(frame)
    }

    pub(crate) fn control(&self, frame: ClientFrame) -> ServerFrame {
        let _order = self.admission.lock().expect("admission lock poisoned");
        match frame.op.as_str() {
            "status" => ServerFrame::result(frame.id, self.broker.status()),
            "profiles" => ServerFrame::result(frame.id, self.broker.profiles_info()),
            "save" => match self.broker.save_profile(&frame.value) {
                Ok(res) => ServerFrame::result(frame.id, res),
                Err(err) => {
                    ServerFrame::error(frame.id, err.code, "Model service operation failed")
                }
            },
            "select" => {
                let Some(profile_id) = frame.value.get("id").and_then(Value::as_str) else {
                    return ServerFrame::error(
                        frame.id,
                        "INVALID_PROFILE",
                        "Model service operation failed",
                    );
                };
                match self.broker.select_profile(profile_id) {
                    Ok(res) => ServerFrame::result(frame.id, res),
                    Err(err) => {
                        ServerFrame::error(frame.id, err.code, "Model service operation failed")
                    }
                }
            }
            "remove" => {
                let Some(profile_id) = frame.value.get("id").and_then(Value::as_str) else {
                    return ServerFrame::error(
                        frame.id,
                        "INVALID_PROFILE",
                        "Model service operation failed",
                    );
                };
                match self.broker.remove_profile(profile_id) {
                    Ok(res) => ServerFrame::result(frame.id, res),
                    Err(err) => {
                        ServerFrame::error(frame.id, err.code, "Model service operation failed")
                    }
                }
            }
            "ping" => ServerFrame::result(frame.id, json!({ "ok": true })),
            "cancel" => {
                let Some(target_id) = frame.value.get("id").and_then(Value::as_u64) else {
                    return ServerFrame::error(
                        frame.id,
                        "INVALID_REQUEST",
                        "Model service operation failed",
                    );
                };
                let cancelled = self.cancel(target_id);
                ServerFrame::result(frame.id, json!({ "cancelled": cancelled, "id": target_id }))
            }
            _ => ServerFrame::error(frame.id, "UNSUPPORTED_OP", "Model service operation failed"),
        }
    }

    pub(crate) fn admit(&self, frame: ClientFrame) -> Result<Completion, ServerFrame> {
        let _order = self.admission.lock().expect("admission lock poisoned");
        let requested_model = frame.value.get("model").and_then(Value::as_str);
        let is_mock_requested = requested_model == Some("mock-aios-core");
        let prefix_affinity = match frame.value.get("prefix_affinity") {
            None | Some(Value::Bool(true)) => true,
            Some(Value::Bool(false)) => false,
            Some(_) => {
                return Err(ServerFrame::error(
                    frame.id,
                    "INVALID_PREFIX_AFFINITY",
                    "Prefix affinity must be a boolean",
                ))
            }
        };
        let allowed_profiles = match frame.value.get("routing_profiles") {
            Some(Value::Array(profiles))
                if (1..=8).contains(&profiles.len()) && profiles.iter().all(Value::is_string) =>
            {
                Some(profiles.as_slice())
            }
            Some(_) => {
                return Err(ServerFrame::error(
                    frame.id,
                    "INVALID_ROUTING_PROFILES",
                    "Invalid model routing profile list",
                ))
            }
            None => None,
        };
        // The status endpoint also builds provider, model and revision JSON.
        // A request with an explicit profile set never needs this snapshot.
        let configured = if crate::fast_routing() {
            is_mock_requested || allowed_profiles.is_some() || self.broker.selected_configured()
        } else {
            self.broker
                .status()
                .get("configured")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        };

        if !is_mock_requested && !configured && allowed_profiles.is_none() {
            return Err(ServerFrame::error(
                frame.id,
                "MODEL_NOT_CONFIGURED",
                "Model service operation failed",
            ));
        }

        let target = if is_mock_requested {
            CompletionTarget::Mock {
                model_name: "mock-aios-core".to_string(),
            }
        } else {
            let candidates = self
                .broker
                .routing_candidates(requested_model, allowed_profiles);
            if candidates.is_empty() {
                let fail_closed = std::env::var("AIOS_MODEL_FAIL_CLOSED").as_deref() == Ok("1")
                    || requested_model.is_some_and(|m| !m.is_empty() && m != "mock-aios-core");
                if allowed_profiles.is_some() || fail_closed {
                    return Err(ServerFrame::error(
                        frame.id,
                        "MODEL_ROUTE_NOT_CONFIGURED",
                        "No matching configured routing profile",
                    ));
                }
                CompletionTarget::Mock {
                    model_name: "mock-aios-core".to_owned(),
                }
            } else {
                let profiles = candidates
                    .iter()
                    .map(|(profile, _)| profile.clone())
                    .collect::<Vec<_>>();
                let prefix = (prefix_affinity && (profiles.len() > 1 || !crate::fast_routing()))
                    .then(|| prefix_key(&frame.value))
                    .flatten();
                let lease = self
                    .routing
                    .reserve(&profiles, prefix.as_deref())
                    .ok_or_else(|| {
                        ServerFrame::result(
                            frame.id,
                            json!({
                                "response_message": Value::Null,
                                "tool_calls": Value::Null,
                                "finished": true,
                                "error": "Model routing profiles are temporarily cooling down",
                                "status_code": 503,
                                "finish_reason": "error",
                                "metadata": {"routing_cooldown": true},
                                "usage": {},
                            }),
                        )
                    })?;
                let (_, config) = candidates
                    .into_iter()
                    .find(|(profile, _)| *profile == lease.profile)
                    .ok_or_else(|| {
                        ServerFrame::error(
                            frame.id,
                            "MODEL_ROUTE_NOT_CONFIGURED",
                            "Model service operation failed",
                        )
                    })?;
                CompletionTarget::Upstream(config, lease)
            }
        };

        let timeout_ms = frame
            .value
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_TIMEOUT_MS);
        let timeout = Duration::from_millis(timeout_ms);

        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                ServerFrame::error(
                    frame.id,
                    "INVALID_TIMEOUT",
                    "Model service operation failed",
                )
            })?;
        let (cancel_tx, cancel) = oneshot::channel();
        let mut map = self.inflight.lock().expect("inflight lock poisoned");
        if map.contains_key(&frame.id) {
            return Err(ServerFrame::error(
                frame.id,
                "DUPLICATE_ID",
                "Model service operation failed",
            ));
        }
        map.insert(frame.id, Some(cancel_tx));
        let pending = InflightGuard {
            id: frame.id,
            inflight: Arc::clone(&self.inflight),
        };
        Ok(Completion {
            frame,
            target,
            cancel,
            deadline,
            _inflight: pending,
            _active_call: self.broker.begin_call(),
        })
    }

    pub(crate) async fn run(&self, completion: Completion, sink: DeltaSink) -> ServerFrame {
        let Completion {
            frame,
            target,
            mut cancel,
            deadline,
            _inflight,
            _active_call,
        } = completion;
        let work = async {
            match target {
                CompletionTarget::Upstream(cfg, route) => {
                    let _permit = self
                        .semaphore
                        .acquire()
                        .await
                        .expect("engine semaphore closed");
                    let mut timing = StreamTiming::start();
                    let upstream = self
                        .upstream
                        .complete_measured(&cfg, &frame.value, sink, &mut timing)
                        .await;
                    let first_token_ms = timing.first_token.map(|ttft| ttft.as_secs_f64() * 1000.0);
                    match upstream {
                        Ok(outcome) => {
                            route.observe(timing.first_token, 200, None);
                            let meta = outcome
                                .receipt
                                .as_ref()
                                .map(|r| json!({ "receipt": r }))
                                .unwrap_or_else(|| json!({}));
                            if outcome.finish_reason != "stop"
                                && outcome.finish_reason != "tool_calls"
                            {
                                ServerFrame::result(
                                    frame.id,
                                    json!({
                                        "response_message": Value::Null,
                                        "tool_calls": Value::Null,
                                        "finished": true,
                                        "error": "Incomplete model output; no replay",
                                        "status_code": 502,
                                        "finish_reason": outcome.finish_reason,
                                        "model": outcome.model,
                                        "usage": outcome.usage,
                                        "first_token_ms": first_token_ms,
                                        "metadata": meta,
                                    }),
                                )
                            } else {
                                ServerFrame::result(
                                    frame.id,
                                    json!({
                                        "response_message": outcome.content,
                                        "tool_calls": outcome.tool_calls,
                                        "finished": true,
                                        "error": Value::Null,
                                        "status_code": 200,
                                        "finish_reason": outcome.finish_reason,
                                        "model": outcome.model,
                                        "usage": outcome.usage,
                                        "first_token_ms": first_token_ms,
                                        "metadata": meta,
                                    }),
                                )
                            }
                        }
                        Err(err) => {
                            route.observe(
                                timing.first_token,
                                err.status_code,
                                err.retry_after_seconds,
                            );
                            let mut result = json!({
                                "response_message": Value::Null,
                                "tool_calls": Value::Null,
                                "finished": true,
                                "error": err.message,
                                "status_code": err.status_code,
                                "finish_reason": "error",
                                "metadata": err.metadata,
                                "usage": {},
                            });
                            if let Some(seconds) = err.retry_after_seconds {
                                result["metadata"]["retry_after_seconds"] = json!(seconds);
                            }
                            ServerFrame::result(frame.id, result)
                        }
                    }
                }
                CompletionTarget::Mock { model_name } => {
                    let _permit = self
                        .semaphore
                        .acquire()
                        .await
                        .expect("engine semaphore closed");
                    let delay = frame
                        .value
                        .get("per_token_delay")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0);
                    let stream = frame.value["stream"].as_bool().unwrap_or(false);
                    let resp =
                        run_mock(&frame.value, &model_name, delay, stream.then_some(&sink)).await;
                    ServerFrame::result(frame.id, resp)
                }
            }
        };

        tokio::select! {
            biased;
            _ = &mut cancel => {
                ServerFrame::error(frame.id, "MODEL_CANCELLED", "Model service operation failed")
            }
            _ = tokio::time::sleep_until(deadline) => ServerFrame::result(
                frame.id,
                json!({
                    "response_message": Value::Null,
                    "tool_calls": Value::Null,
                    "finished": true,
                    "error": "Model request timed out; no replay",
                    "status_code": 504,
                    "finish_reason": "timeout",
                    "usage": {},
                }),
            ),
            response = work => response,
        }
    }

    pub fn cancel(&self, id: u64) -> bool {
        let tx = {
            let mut map = self.inflight.lock().expect("inflight lock poisoned");
            map.get_mut(&id).and_then(Option::take)
        };
        if let Some(tx) = tx {
            let _ = tx.send(());
            true
        } else {
            false
        }
    }

    pub fn clear(&self) {
        let txs: Vec<oneshot::Sender<()>> = {
            let mut map = self.inflight.lock().expect("inflight lock poisoned");
            map.drain().filter_map(|(_, tx)| tx).collect()
        };
        for tx in txs {
            let _ = tx.send(());
        }
        self.broker.clear();
    }
}
