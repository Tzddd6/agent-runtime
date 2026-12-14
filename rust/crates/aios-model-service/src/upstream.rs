//! HTTP/2 + rustls upstream client with no redirects and per-request streaming.

use crate::profiles::{provider_endpoint, ResolvedModelConfig};
use crate::streaming::{
    encode_responses_input, error_metadata, parse_chat_json_body, ChatStreamParser, ErrorMetadata,
    ResponsesStreamParser, StreamError, StreamOutcome, MAX_BYTES,
};
use reqwest::header::{HeaderValue, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use zeroize::Zeroizing;

const MAX_JSON_BODY_BYTES: usize = 8 * 1024 * 1024;
const MAX_RETRY_AFTER_SECONDS: u64 = 300;

fn thinking_parameter(
    cfg: &ResolvedModelConfig,
    query: &Value,
) -> Result<Option<Value>, UpstreamError> {
    let Some(requested) = query.get("thinking_mode") else {
        return Ok(None);
    };
    let value = requested.as_str();
    let supports_thinking = cfg.protocol != "responses"
        && (cfg.backend == "deepseek"
            || (matches!(cfg.backend.as_str(), "ollama" | "vllm")
                && cfg.name.starts_with("deepseek-")));
    if !supports_thinking || !matches!(value, Some("enabled" | "disabled")) {
        return Err(UpstreamError {
            status_code: 400,
            message:
                "Explicit thinking mode requires a compatible DeepSeek Chat Completions profile",
            metadata: ErrorMetadata::default(),
            retry_after_seconds: None,
        });
    }
    Ok(Some(json!({"type": value})))
}

pub struct UpstreamClient {
    client: reqwest::Client,
}

pub(crate) struct StreamTiming {
    started: Instant,
    pub(crate) first_token: Option<Duration>,
}

impl StreamTiming {
    pub(crate) fn start() -> Self {
        Self {
            started: Instant::now(),
            first_token: None,
        }
    }

    fn record_first_token(&mut self, pending: &[String]) {
        if self.first_token.is_none() && pending.iter().any(|delta| !delta.is_empty()) {
            self.first_token = Some(self.started.elapsed());
        }
    }
}

fn prompt_cache_key(query: &Value) -> Option<&str> {
    query
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .filter(|key| (1..=128).contains(&key.len()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamError {
    pub status_code: u16,
    pub message: &'static str,
    pub metadata: ErrorMetadata,
    pub retry_after_seconds: Option<u64>,
}

impl UpstreamError {
    pub fn internal() -> Self {
        Self {
            status_code: 500,
            message: "Model request could not be completed",
            metadata: ErrorMetadata::default(),
            retry_after_seconds: None,
        }
    }

    pub fn missing_credential() -> Self {
        Self {
            status_code: 503,
            message: "Model provider credential is missing",
            metadata: ErrorMetadata::default(),
            retry_after_seconds: None,
        }
    }

    pub fn stream_mismatch() -> Self {
        Self {
            status_code: 502,
            message: "MODEL_STREAM_MISMATCH: final text differs from stream; no replay",
            metadata: ErrorMetadata::default(),
            retry_after_seconds: None,
        }
    }

    fn from_stream_error(err: StreamError) -> Self {
        let mut result = if err.code == "MODEL_STREAM_MISMATCH" {
            Self::stream_mismatch()
        } else {
            Self::internal()
        };
        result.metadata = err.metadata;
        result
    }
}

fn sha256_hex_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn chat_request_payload(
    cfg: &ResolvedModelConfig,
    query: &Value,
    thinking: Option<Value>,
) -> Value {
    let query_stream = query
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut payload = json!({
        "model": cfg.name,
        "messages": query.get("messages").cloned().unwrap_or_else(|| json!([])),
        "temperature": query.get("temperature").and_then(Value::as_f64).unwrap_or(0.7),
        "max_tokens": query.get("max_new_tokens").and_then(Value::as_u64).unwrap_or(1024),
    });
    if let Some(obj) = payload.as_object_mut() {
        if let Some(key) = prompt_cache_key(query) {
            obj.insert("prompt_cache_key".to_owned(), json!(key));
        }
        if let Some(effort) = query
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .filter(|e| matches!(*e, "low" | "medium" | "high" | "minimal" | "none"))
        {
            obj.insert("reasoning_effort".to_owned(), json!(effort));
        }
        if let Some(thinking) = thinking {
            obj.insert("thinking".to_owned(), thinking);
        }
        if let Some(tools) = query
            .get("tools")
            .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
        {
            obj.insert("tools".to_string(), tools.clone());
        }
        if let Some(seed) = query.get("seed").filter(|v| !v.is_null()) {
            obj.insert("seed".to_string(), seed.clone());
        }
        if let Some(tc) = query.get("tool_choice").filter(|v| !v.is_null()) {
            obj.insert("tool_choice".to_string(), tc.clone());
        }
        if query_stream {
            obj.insert("stream".to_string(), Value::Bool(true));
            obj.insert("stream_options".to_string(), json!({"include_usage": true}));
        }
    }
    payload
}

impl UpstreamClient {
    pub fn new() -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .tcp_keepalive(Some(Duration::from_secs(60)))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(32)
            .http2_keep_alive_interval(Some(Duration::from_secs(30)))
            .http2_keep_alive_while_idle(true)
            .http2_adaptive_window(true)
            .build()?;
        Ok(Self { client })
    }

    fn request(
        &self,
        cfg: &ResolvedModelConfig,
        route: &str,
        payload: &Value,
    ) -> Result<reqwest::RequestBuilder, UpstreamError> {
        let is_loopback_provider = matches!(cfg.backend.as_str(), "vllm" | "ollama");
        let has_key = cfg.api_key.as_ref().is_some_and(|k| !k.is_empty());
        if !is_loopback_provider && !has_key {
            return Err(UpstreamError::missing_credential());
        }
        let base = provider_endpoint(&cfg.backend, &cfg.hostname)
            .map_err(|_| UpstreamError::internal())?;
        let bytes = serde_json::to_vec(payload).map_err(|_| UpstreamError::internal())?;
        let mut req = self
            .client
            .post(format!("{base}/{route}"))
            .header(CONTENT_TYPE, "application/json")
            .body(bytes);
        if let Some(key) = &cfg.api_key {
            if !key.is_empty() {
                let bearer = Zeroizing::new(format!("Bearer {}", key.as_str()));
                let mut val =
                    HeaderValue::from_str(&bearer).map_err(|_| UpstreamError::internal())?;
                val.set_sensitive(true);
                req = req.header(AUTHORIZATION, val);
            }
        }
        Ok(req)
    }

    /// Only fixed error categories, status codes and a bounded retry hint cross IPC.
    async fn send(req: reqwest::RequestBuilder) -> Result<reqwest::Response, UpstreamError> {
        let mut response = req.send().await.map_err(|_| UpstreamError::internal())?;
        if response.status().is_success() {
            return Ok(response);
        }
        let mut error = UpstreamError::internal();
        if matches!(
            response.status().as_u16(),
            400 | 401 | 403 | 429 | 502 | 503 | 504
        ) {
            error.status_code = response.status().as_u16();
        }
        error.retry_after_seconds = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(|seconds| seconds.min(MAX_RETRY_AFTER_SECONDS));
        if response.status().is_client_error() || response.status().is_server_error() {
            let mut bytes = Vec::new();
            while let Ok(Some(chunk)) = response.chunk().await {
                if bytes.len().saturating_add(chunk.len()) > MAX_BYTES {
                    return Err(error);
                }
                bytes.extend_from_slice(&chunk);
            }
            if let Ok(body) = serde_json::from_slice(&bytes) {
                error.metadata = error_metadata(&body);
            }
        }
        Err(error)
    }

    pub async fn complete(
        &self,
        cfg: &ResolvedModelConfig,
        query: &Value,
        sink: mpsc::Sender<String>,
    ) -> Result<StreamOutcome, UpstreamError> {
        self.complete_measured(cfg, query, sink, &mut StreamTiming::start())
            .await
    }

    pub(crate) async fn complete_measured(
        &self,
        cfg: &ResolvedModelConfig,
        query: &Value,
        sink: mpsc::Sender<String>,
        timing: &mut StreamTiming,
    ) -> Result<StreamOutcome, UpstreamError> {
        let thinking = thinking_parameter(cfg, query)?;
        if cfg.backend == "aizex" || cfg.protocol == "responses" {
            return self.complete_responses(cfg, query, sink, timing).await;
        }
        self.complete_chat(cfg, query, sink, thinking, timing).await
    }

    async fn complete_responses(
        &self,
        cfg: &ResolvedModelConfig,
        query: &Value,
        sink: mpsc::Sender<String>,
        timing: &mut StreamTiming,
    ) -> Result<StreamOutcome, UpstreamError> {
        if query.get("seed").is_some_and(|v| !v.is_null()) {
            return Err(UpstreamError::internal());
        }

        let messages = query
            .get("messages")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let tools = query
            .get("tools")
            .and_then(Value::as_array)
            .map(Vec::as_slice);

        let mut payload =
            encode_responses_input(messages, tools).map_err(|_| UpstreamError::internal())?;
        let obj = payload
            .as_object_mut()
            .ok_or_else(UpstreamError::internal)?;
        obj.insert("model".to_string(), Value::String(cfg.name.clone()));
        obj.insert(
            "max_output_tokens".to_string(),
            json!(query
                .get("max_new_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(1024)),
        );
        obj.insert("stream".to_string(), Value::Bool(true));
        obj.insert("store".to_string(), Value::Bool(false));
        if let Some(key) = prompt_cache_key(query) {
            obj.insert("prompt_cache_key".to_owned(), json!(key));
        }
        if let Some(tc) = query.get("tool_choice").filter(|v| !v.is_null()) {
            obj.insert("tool_choice".to_string(), tc.clone());
        }

        let mut resp = Self::send(self.request(cfg, "responses", &payload)?).await?;

        let mut parser = ResponsesStreamParser::new(&cfg.name, MAX_BYTES);
        while let Some(chunk) = resp.chunk().await.map_err(|_| UpstreamError::internal())? {
            let mut pending = Vec::new();
            let decoded = parser.feed(&chunk, &mut |delta| pending.push(delta.to_string()));
            timing.record_first_token(&pending);
            for delta in pending {
                let _ = sink.send(delta).await;
            }
            decoded.map_err(UpstreamError::from_stream_error)?;
            if parser.is_done() {
                break;
            }
        }
        parser.finish().map_err(UpstreamError::from_stream_error)
    }

    async fn complete_chat(
        &self,
        cfg: &ResolvedModelConfig,
        query: &Value,
        sink: mpsc::Sender<String>,
        thinking: Option<Value>,
        timing: &mut StreamTiming,
    ) -> Result<StreamOutcome, UpstreamError> {
        let query_stream = query
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let payload = chat_request_payload(cfg, query, thinking);
        let prompt_sha256 = sha256_hex_bytes(
            &serde_json::to_vec(&payload).map_err(|_| UpstreamError::internal())?,
        );

        let resp = Self::send(self.request(cfg, "chat/completions", &payload)?).await?;
        let http_status = resp.status().as_u16();
        let request_id = resp
            .headers()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);

        let is_sse = query_stream
            || resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));

        let mut resp = resp;
        let mut outcome = if is_sse {
            let mut parser = ChatStreamParser::new(&cfg.name, MAX_BYTES);
            while let Some(chunk) = resp.chunk().await.map_err(|_| UpstreamError::internal())? {
                let mut pending = Vec::new();
                let decoded = parser.feed(&chunk, &mut |delta| pending.push(delta.to_string()));
                timing.record_first_token(&pending);
                for delta in pending {
                    let _ = sink.send(delta).await;
                }
                decoded.map_err(UpstreamError::from_stream_error)?;
                if parser.is_done() {
                    break;
                }
            }
            parser.finish().map_err(UpstreamError::from_stream_error)?
        } else {
            let mut body_bytes = Vec::new();
            while let Some(chunk) = resp.chunk().await.map_err(|_| UpstreamError::internal())? {
                if body_bytes.len().saturating_add(chunk.len()) > MAX_JSON_BODY_BYTES {
                    return Err(UpstreamError::internal());
                }
                body_bytes.extend_from_slice(&chunk);
            }
            let body: Value =
                serde_json::from_slice(&body_bytes).map_err(|_| UpstreamError::internal())?;
            parse_chat_json_body(&body, &cfg.name).map_err(UpstreamError::from_stream_error)?
        };
        let latency_ms = (timing.started.elapsed().as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0;
        let response_sha256 = sha256_hex_bytes(outcome.content.as_bytes());
        outcome.receipt = Some(json!({
            "provider": cfg.backend,
            "model": outcome.model,
            "upstream_id": outcome.upstream_id,
            "request_id": request_id,
            "http_status": http_status,
            "prompt_sha256": prompt_sha256,
            "response_sha256": response_sha256,
            "latency_ms": latency_ms,
            "finish_reason": outcome.finish_reason,
            "usage": outcome.usage,
        }));
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thinking_parameter_is_an_explicit_capability() {
        let mut profile = ResolvedModelConfig {
            name: "deepseek-flash".to_owned(),
            backend: "deepseek".to_owned(),
            hostname: "https://api.deepseek.com/v1".to_owned(),
            api_key: None,
            protocol: "chat_completions".to_owned(),
        };
        assert_eq!(thinking_parameter(&profile, &json!({})), Ok(None));
        let off = json!({"thinking_mode": "disabled"});
        assert_eq!(
            thinking_parameter(&profile, &off),
            Ok(Some(json!({"type": "disabled"})))
        );
        assert_eq!(
            thinking_parameter(&profile, &json!({"thinking_mode": false}))
                .unwrap_err()
                .status_code,
            400
        );
        profile.backend = "ollama".to_owned();
        assert!(thinking_parameter(&profile, &off).is_ok());
        profile.name = "other-model".to_owned();
        assert!(thinking_parameter(&profile, &off).is_err());
        profile.backend = "deepseek".to_owned();
        profile.protocol = "responses".to_owned();
        assert!(thinking_parameter(&profile, &off).is_err());
    }

    #[test]
    fn chat_payload_forwards_reasoning_effort_for_step() {
        let profile = ResolvedModelConfig {
            name: "step-5".to_owned(),
            backend: "step".to_owned(),
            hostname: "https://co.air-outer.com/v1".to_owned(),
            api_key: None,
            protocol: "chat_completions".to_owned(),
        };
        let payload = chat_request_payload(
            &profile,
            &json!({
                "messages": [{"role": "user", "content": "hi"}],
                "temperature": 0.0,
                "max_new_tokens": 768,
                "reasoning_effort": "low",
                "prompt_cache_key": "k1"
            }),
            None,
        );
        assert_eq!(payload["model"], "step-5");
        assert_eq!(payload["reasoning_effort"], "low");
        assert_eq!(payload["max_tokens"], 768);
        assert_eq!(payload["prompt_cache_key"], "k1");
    }
}
