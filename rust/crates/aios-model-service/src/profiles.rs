//! RAM-only credential & provider profile broker with zeroized secrets and active-call tracking.

use serde_json::{json, Value};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use zeroize::{Zeroize, Zeroizing};

pub const VALID_PROVIDERS: &[&str] = &["deepseek", "openai", "aizex", "step", "ollama", "vllm"];

pub const PROVIDER_ENDPOINTS: &[(&str, &[&str])] = &[
    (
        "deepseek",
        &["https://api.deepseek.com/v1", "https://api.deepseek.com"],
    ),
    ("openai", &["https://api.openai.com/v1"]),
    (
        "aizex",
        &[
            "https://ca.memofun.net/v1",
            "https://codex-api.aizex.net/v1",
        ],
    ),
    ("step", &["https://co.air-outer.com/v1"]),
    ("ollama", &["http://127.0.0.1:11434/v1"]),
    ("vllm", &["http://127.0.0.1:8000/v1"]),
];

const MAX_CUSTOM_PROFILES: usize = 7;
const MAX_TOTAL_PROFILES: usize = 8;

#[derive(Clone)]
pub struct ResolvedModelConfig {
    pub name: String,
    pub backend: String,
    pub hostname: String,
    pub api_key: Option<Zeroizing<String>>,
    pub protocol: String,
}

impl fmt::Debug for ResolvedModelConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedModelConfig")
            .field("name", &self.name)
            .field("backend", &self.backend)
            .field("hostname", &self.hostname)
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("protocol", &self.protocol)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerError {
    pub code: &'static str,
    pub message: String,
}

impl BrokerError {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self {
            code: "INVALID_PROFILE",
            message: msg.into(),
        }
    }

    pub fn busy(msg: impl Into<String>) -> Self {
        Self {
            code: "MODEL_SERVICE_BUSY",
            message: msg.into(),
        }
    }
}

impl fmt::Display for BrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for BrokerError {}

pub fn allowed_endpoints(provider: &str) -> Option<&'static [&'static str]> {
    PROVIDER_ENDPOINTS
        .iter()
        .find(|(name, _)| *name == provider)
        .map(|(_, endpoints)| *endpoints)
}

fn is_valid_loopback_v1_endpoint(endpoint: &str) -> bool {
    let Some((scheme, rest)) = endpoint.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("http")
        || rest.contains('?')
        || rest.contains('#')
        || rest.contains('@')
    {
        return false;
    }
    let Some((authority, path)) = rest.split_once('/') else {
        return false;
    };
    if path != "v1" {
        return false;
    }
    let port_str = if let Some(port) = authority.strip_prefix("127.0.0.1:") {
        port
    } else if let Some(port) = authority.strip_prefix("[::1]:") {
        port
    } else {
        return false;
    };
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    matches!(port_str.parse::<u16>(), Ok(port) if port > 0)
}

pub fn provider_endpoint(provider: &str, value: &str) -> Result<String, BrokerError> {
    let allowed =
        allowed_endpoints(provider).ok_or_else(|| BrokerError::invalid("Invalid provider"))?;
    if value.chars().any(|c| c.is_whitespace() || (c as u32) < 32) {
        return Err(BrokerError::invalid("Invalid provider endpoint"));
    }
    let trimmed = value.trim_end_matches('/');
    let endpoint = if trimmed.is_empty() {
        allowed[0]
    } else {
        trimmed
    };
    if matches!(provider, "ollama" | "vllm") && is_valid_loopback_v1_endpoint(endpoint) {
        return Ok(endpoint.to_string());
    }
    if allowed.contains(&endpoint) {
        return Ok(endpoint.to_string());
    }
    Err(BrokerError::invalid(
        "Endpoint does not belong to the configured provider",
    ))
}

fn is_valid_profile_id(id: &str) -> bool {
    if id == "legacy" || id.is_empty() || id.len() > 32 {
        return false;
    }
    let bytes = id.as_bytes();
    bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

fn is_valid_label(label: &str) -> bool {
    let char_len = label.chars().count();
    (1..=60).contains(&char_len) && !label.chars().any(|c| (c as u32) < 32)
}

fn is_valid_model_name(model: &str) -> bool {
    if model.is_empty() || model.len() > 128 {
        return false;
    }
    let bytes = model.as_bytes();
    bytes[0].is_ascii_alphanumeric()
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'.' | b'_' | b':' | b'/' | b'-'))
}

pub struct ActiveCallGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for ActiveCallGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ProfileEntry {
    id: String,
    label: String,
    provider: String,
    model: String,
    key: Zeroizing<String>,
    base_url: String,
    revision: u64,
}

impl Drop for ProfileEntry {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

struct BrokerState {
    legacy_model: String,
    legacy_key: Zeroizing<String>,
    profiles: Vec<ProfileEntry>,
    selected: String,
}

fn metadata_contains_key(fields: &[&str], key: &str) -> bool {
    !key.is_empty() && fields.iter().any(|field| field.contains(key))
}

impl BrokerState {
    /// A newly configured key must also be absent from metadata saved before it.
    fn check_existing_metadata(
        &self,
        key: &str,
        replaced_id: Option<&str>,
    ) -> Result<(), BrokerError> {
        let collides = metadata_contains_key(&[&self.legacy_model], key)
            || self.profiles.iter().any(|p| {
                Some(p.id.as_str()) != replaced_id
                    && metadata_contains_key(&[&p.id, &p.label, &p.model, &p.base_url], key)
            });
        if collides {
            return Err(BrokerError::invalid(
                "Profile metadata cannot contain credentials",
            ));
        }
        Ok(())
    }
}

pub struct Broker {
    state: RwLock<BrokerState>,
    active_calls: Arc<AtomicUsize>,
}

impl Default for Broker {
    fn default() -> Self {
        Self::new("deepseek-chat")
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.clear();
    }
}

impl Broker {
    pub fn new(legacy_model: impl Into<String>) -> Self {
        Self {
            state: RwLock::new(BrokerState {
                legacy_model: legacy_model.into(),
                legacy_key: Zeroizing::new(String::new()),
                profiles: Vec::new(),
                selected: "legacy".to_string(),
            }),
            active_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn begin_call(&self) -> ActiveCallGuard {
        self.active_calls.fetch_add(1, Ordering::SeqCst);
        ActiveCallGuard {
            counter: Arc::clone(&self.active_calls),
        }
    }

    pub fn active_calls(&self) -> usize {
        self.active_calls.load(Ordering::SeqCst)
    }

    fn ensure_idle(&self) -> Result<(), BrokerError> {
        if self.active_calls.load(Ordering::SeqCst) > 0 {
            return Err(BrokerError::busy(
                "Wait for in-flight model calls to finish before changing profiles",
            ));
        }
        Ok(())
    }

    pub fn validate_key(key: &str) -> Result<(), BrokerError> {
        let char_len = key.chars().count();
        if !(16..=512).contains(&char_len) || key.chars().any(|c| c.is_whitespace()) {
            return Err(BrokerError::invalid("Invalid supplier key format"));
        }
        Ok(())
    }

    pub fn configure_legacy(&self, key: &str) -> Result<Value, BrokerError> {
        if !key.is_empty() {
            Self::validate_key(key)?;
        }
        let mut state = self.state.write().expect("broker lock poisoned");
        self.ensure_idle()?;
        state.check_existing_metadata(key, None)?;
        state.legacy_key.zeroize();
        state.legacy_key = Zeroizing::new(key.to_string());
        if !key.is_empty() {
            state.selected = "legacy".to_string();
        }
        Ok(json!({ "configured": !key.is_empty() }))
    }

    pub fn save_profile(&self, value: &Value) -> Result<Value, BrokerError> {
        let obj = value
            .as_object()
            .ok_or_else(|| BrokerError::invalid("Invalid profile fields"))?;
        for k in obj.keys() {
            if !matches!(
                k.as_str(),
                "id" | "label" | "provider" | "model" | "key" | "base_url"
            ) {
                return Err(BrokerError::invalid("Invalid profile fields"));
            }
        }

        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::invalid("Invalid profile metadata"))?;
        let label = obj
            .get("label")
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::invalid("Invalid profile metadata"))?;
        let provider = obj
            .get("provider")
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::invalid("Invalid profile metadata"))?;
        let model = obj
            .get("model")
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::invalid("Invalid profile metadata"))?;
        let base_url_raw = match obj.get("base_url") {
            None => "",
            Some(v) => v
                .as_str()
                .ok_or_else(|| BrokerError::invalid("Invalid provider endpoint"))?,
        };

        if !is_valid_profile_id(id)
            || id.starts_with("sk-")
            || !is_valid_label(label)
            || !VALID_PROVIDERS.contains(&provider)
            || !is_valid_model_name(model)
            || label.to_ascii_lowercase().contains("sk-")
            || model.to_ascii_lowercase().contains("sk-")
        {
            return Err(BrokerError::invalid("Invalid profile metadata"));
        }

        let base_url = provider_endpoint(provider, base_url_raw)?;

        let mut state = self.state.write().expect("broker lock poisoned");
        self.ensure_idle()?;

        let existing_idx = state.profiles.iter().position(|p| p.id == id);
        if let Some(idx) = existing_idx {
            if state.profiles[idx].provider != provider {
                return Err(BrokerError::invalid(
                    "Provider is immutable; create a separate profile with its own key",
                ));
            }
        } else if state.profiles.len() >= MAX_CUSTOM_PROFILES {
            return Err(BrokerError::invalid(
                "At most eight API profiles including legacy",
            ));
        }

        let key = match obj.get("key") {
            Some(v) => {
                let s = v
                    .as_str()
                    .ok_or_else(|| BrokerError::invalid("Invalid supplier key format"))?;
                Self::validate_key(s)?;
                Zeroizing::new(s.to_string())
            }
            None => {
                let idx = existing_idx
                    .ok_or_else(|| BrokerError::invalid("Invalid supplier key format"))?;
                let reused = state.profiles[idx].key.clone();
                Self::validate_key(&reused)?;
                reused
            }
        };

        state.check_existing_metadata(&key, Some(id))?;
        let fields = [id, label, model, base_url.as_str()];
        let contains_secret = std::iter::once(key.as_str())
            .chain(std::iter::once(state.legacy_key.as_str()))
            .chain(state.profiles.iter().map(|p| p.key.as_str()))
            .any(|secret| metadata_contains_key(&fields, secret));
        if contains_secret {
            return Err(BrokerError::invalid(
                "Profile metadata cannot contain credentials",
            ));
        }

        let revision = if let Some(idx) = existing_idx {
            let old = &mut state.profiles[idx];
            let changed = old.label != label
                || old.provider != provider
                || old.model != model
                || old.key.as_str() != key.as_str()
                || old.base_url != base_url;
            let next_rev = old.revision + u64::from(changed);
            old.label = label.to_string();
            old.model = model.to_string();
            old.key.zeroize();
            old.key = key;
            old.base_url = base_url;
            old.revision = next_rev;
            next_rev
        } else {
            state.profiles.push(ProfileEntry {
                id: id.to_string(),
                label: label.to_string(),
                provider: provider.to_string(),
                model: model.to_string(),
                key,
                base_url,
                revision: 1,
            });
            1
        };

        Ok(json!({
            "id": id,
            "configured": true,
            "selected": state.selected == id,
            "revision": revision,
        }))
    }

    pub fn select_profile(&self, profile_id: &str) -> Result<Value, BrokerError> {
        let mut state = self.state.write().expect("broker lock poisoned");
        self.ensure_idle()?;
        let ready = if profile_id == "legacy" {
            !state.legacy_key.is_empty()
        } else {
            state.profiles.iter().any(|p| p.id == profile_id)
        };
        if !ready {
            return Err(BrokerError::invalid("Select a configured API profile"));
        }
        state.selected = profile_id.to_string();
        Ok(self.status_from_state(&state))
    }

    pub fn remove_profile(&self, profile_id: &str) -> Result<Value, BrokerError> {
        if profile_id == "legacy" {
            return Err(BrokerError::invalid("Cannot remove legacy profile slot"));
        }
        let mut state = self.state.write().expect("broker lock poisoned");
        self.ensure_idle()?;
        let idx = state
            .profiles
            .iter()
            .position(|p| p.id == profile_id)
            .ok_or_else(|| BrokerError::invalid("Unknown profile"))?;
        state.profiles.remove(idx);
        if state.selected == profile_id {
            state.selected = if !state.legacy_key.is_empty() {
                "legacy".to_string()
            } else {
                String::new()
            };
        }
        Ok(json!({
            "removed": true,
            "selected": state.selected,
        }))
    }

    pub fn profiles_info(&self) -> Value {
        let state = self.state.read().expect("broker lock poisoned");
        let mut rows = Vec::with_capacity(1 + state.profiles.len());
        rows.push(json!({
            "id": "legacy",
            "label": "DeepSeek · 默认密钥服务",
            "provider": "deepseek",
            "model": state.legacy_model,
            "configured": !state.legacy_key.is_empty(),
            "legacy": true,
            "revision": Value::Null,
        }));
        for p in &state.profiles {
            rows.push(json!({
                "id": p.id,
                "label": p.label,
                "provider": p.provider,
                "model": p.model,
                "configured": !p.key.is_empty(),
                "legacy": false,
                "revision": p.revision,
            }));
        }
        json!({
            "selected": state.selected,
            "profiles": rows,
            "max_profiles": MAX_TOTAL_PROFILES,
            "key_storage": "memory",
            "automatic_failover": false,
        })
    }

    fn status_from_state(&self, state: &BrokerState) -> Value {
        if state.selected == "legacy" {
            return json!({
                "configured": !state.legacy_key.is_empty(),
                "model": state.legacy_model,
                "provider": "deepseek",
                "profile_id": "legacy",
                "profile_revision": Value::Null,
                "profiles_supported": true,
                "busy": self.active_calls(),
            });
        }
        if let Some(p) = state.profiles.iter().find(|p| p.id == state.selected) {
            return json!({
                "configured": !p.key.is_empty(),
                "model": p.model,
                "provider": p.provider,
                "profile_id": p.id,
                "profile_revision": p.revision,
                "profiles_supported": true,
                "busy": self.active_calls(),
            });
        }
        json!({
            "configured": false,
            "model": "unselected",
            "provider": Value::Null,
            "profile_id": state.selected,
            "profile_revision": Value::Null,
            "profiles_supported": true,
            "busy": self.active_calls(),
        })
    }

    pub(crate) fn selected_configured(&self) -> bool {
        let state = self.state.read().unwrap_or_else(|error| error.into_inner());
        if state.selected == "legacy" {
            !state.legacy_key.is_empty()
        } else {
            state
                .profiles
                .iter()
                .any(|p| p.id == state.selected && !p.key.is_empty())
        }
    }

    pub fn status(&self) -> Value {
        let state = self.state.read().expect("broker lock poisoned");
        self.status_from_state(&state)
    }

    pub fn resolve_selected(&self, requested_model: Option<&str>) -> Option<ResolvedModelConfig> {
        let state = self.state.read().expect("broker lock poisoned");
        Self::resolve_profile(&state, &state.selected, requested_model)
    }

    pub(crate) fn routing_candidates(
        &self,
        requested_model: Option<&str>,
        allowed: Option<&[Value]>,
    ) -> Vec<(String, ResolvedModelConfig)> {
        let state = self.state.read().unwrap_or_else(|error| error.into_inner());
        let mut candidates = Vec::new();
        let ids = allowed.map_or_else(
            || vec![state.selected.as_str()],
            |list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .take(MAX_TOTAL_PROFILES)
                    .collect()
            },
        );
        for id in ids {
            let Some(config) = Self::resolve_profile(&state, id, requested_model) else {
                continue;
            };
            let revision = state
                .profiles
                .iter()
                .find(|p| p.id == id)
                .map_or(0, |p| p.revision);
            let key = format!("{id}:{revision}");
            if !candidates.iter().any(|(known, _)| *known == key) {
                candidates.push((key, config));
            }
        }
        candidates
    }

    fn resolve_profile(
        state: &BrokerState,
        profile_id: &str,
        requested_model: Option<&str>,
    ) -> Option<ResolvedModelConfig> {
        if profile_id == "legacy" {
            if state.legacy_key.is_empty() {
                return None;
            }
            if requested_model.is_some_and(|m| m != state.legacy_model) {
                return None;
            }
            return Some(ResolvedModelConfig {
                name: state.legacy_model.clone(),
                backend: "deepseek".to_string(),
                hostname: "https://api.deepseek.com/v1".to_string(),
                api_key: Some(state.legacy_key.clone()),
                protocol: "chat_completions".to_string(),
            });
        }
        let prof = state.profiles.iter().find(|p| p.id == profile_id)?;
        if prof.key.is_empty() {
            return None;
        }
        if requested_model.is_some_and(|m| m != prof.model) {
            return None;
        }
        let protocol = if prof.provider == "aizex" {
            "responses"
        } else {
            "chat_completions"
        };
        Some(ResolvedModelConfig {
            name: prof.model.clone(),
            backend: prof.provider.clone(),
            hostname: prof.base_url.clone(),
            api_key: Some(prof.key.clone()),
            protocol: protocol.to_string(),
        })
    }

    pub fn clear(&self) {
        if let Ok(mut state) = self.state.write() {
            state.legacy_key.zeroize();
            for prof in &mut state.profiles {
                prof.key.zeroize();
            }
            state.profiles.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_validation_covers_whitelist_and_loopback() {
        assert_eq!(
            provider_endpoint("deepseek", "").unwrap(),
            "https://api.deepseek.com/v1"
        );
        assert_eq!(
            provider_endpoint("deepseek", "https://api.deepseek.com/").unwrap(),
            "https://api.deepseek.com"
        );
        assert_eq!(
            provider_endpoint("step", "").unwrap(),
            "https://co.air-outer.com/v1"
        );
        assert!(provider_endpoint("step", "https://evil.example/v1").is_err());
        assert!(provider_endpoint("openai", "https://evil.example/v1").is_err());
        assert!(provider_endpoint("openai", "https://api.openai.com/v1\n").is_err());

        assert_eq!(
            provider_endpoint("vllm", "http://127.0.0.1:43210/v1/").unwrap(),
            "http://127.0.0.1:43210/v1"
        );
        assert_eq!(
            provider_endpoint("ollama", "http://[::1]:11435/v1").unwrap(),
            "http://[::1]:11435/v1"
        );
        assert!(provider_endpoint("vllm", "http://127.0.0.1/v1").is_err());
        assert!(provider_endpoint("vllm", "http://127.0.0.1:0/v1").is_err());
        assert!(provider_endpoint("vllm", "http://user@127.0.0.1:8000/v1").is_err());
        assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v2").is_err());
        assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v1?x=1").is_err());
        assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v1#frag").is_err());
    }

    #[test]
    fn save_select_remove_and_cap_enforced() {
        let broker = Broker::default();
        let key = "synth-valid-key-1234567890";
        for i in 0..7 {
            let res = broker
                .save_profile(&json!({
                    "id": format!("p_{i}"),
                    "label": format!("Profile {i}"),
                    "provider": "vllm",
                    "model": "qwen2.5",
                    "key": key,
                    "base_url": format!("http://127.0.0.1:{}/v1", 8000 + i),
                }))
                .unwrap();
            assert_eq!(res["revision"], 1);
        }
        let cap_err = broker
            .save_profile(&json!({
                "id": "p_7",
                "label": "Overflow",
                "provider": "vllm",
                "model": "qwen2.5",
                "key": key,
            }))
            .unwrap_err();
        assert_eq!(cap_err.code, "INVALID_PROFILE");

        // Update without key reuses old key and bumps revision only if fields changed.
        let same = broker
            .save_profile(&json!({
                "id": "p_0",
                "label": "Profile 0",
                "provider": "vllm",
                "model": "qwen2.5",
                "base_url": "http://127.0.0.1:8000/v1",
            }))
            .unwrap();
        assert_eq!(same["revision"], 1);

        let updated = broker
            .save_profile(&json!({
                "id": "p_0",
                "label": "Profile Zero",
                "provider": "vllm",
                "model": "qwen2.5",
                "base_url": "http://127.0.0.1:8000/v1",
            }))
            .unwrap();
        assert_eq!(updated["revision"], 2);

        // Provider immutable
        assert!(broker
            .save_profile(&json!({
                "id": "p_0",
                "label": "Profile Zero",
                "provider": "ollama",
                "model": "qwen2.5",
            }))
            .is_err());

        // Select & remove fallback
        let sel = broker.select_profile("p_0").unwrap();
        assert_eq!(sel["configured"], true);
        assert_eq!(sel["profile_id"], "p_0");
        let rem = broker.remove_profile("p_0").unwrap();
        assert_eq!(rem["removed"], true);
        assert_eq!(rem["selected"], "");
    }
}
