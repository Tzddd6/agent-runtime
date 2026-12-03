use serde_json::{Value, json};
use std::{collections::BTreeMap, io::Read, sync::LazyLock, time::Duration};

#[derive(Clone, PartialEq)]
pub(crate) struct Profile {
    pub(crate) id: String,
    label: String,
    provider: String,
    pub model: String,
    pub endpoint: String,
    pub key: String,
    pub revision: Option<u64>,
}

#[derive(Clone, Default)]
pub(crate) struct Profiles {
    legacy: Option<Profile>,
    rows: BTreeMap<String, Profile>,
    selected: String,
    checks: BTreeMap<String, Value>,
    routing: Routing,
    next: usize,
    in_flight: BTreeMap<String, usize>,
}

#[derive(Clone, Copy, Default, PartialEq)]
enum Routing {
    #[default]
    Manual,
    Sequential,
    Smart,
}

impl Routing {
    fn from_environment() -> Self {
        match std::env::var("AIOS_MODEL_ROUTING").as_deref() {
            Ok("sequential") => Self::Sequential,
            Ok("smart") => Self::Smart,
            _ => Self::Manual,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Sequential => "sequential",
            Self::Smart => "smart",
        }
    }
}

pub(crate) fn routes_automatically() -> bool {
    Routing::from_environment() != Routing::Manual
}

impl Profiles {
    pub fn from_environment() -> Self {
        let endpoint = std::env::var("AIOS_MODEL_BASE_URL")
            .unwrap_or_else(|_| "https://api.deepseek.com/v1".into());
        let deepseek_key = matches!(
            endpoint.trim_end_matches('/'),
            "https://api.deepseek.com/v1" | "https://api.deepseek.com"
        )
        .then(|| {
            std::env::var("DEEPSEEK_API_KEY")
                .ok()
                .filter(|key| !key.is_empty())
        })
        .flatten();
        let model = std::env::var("AIOS_MODEL_NAME")
            .ok()
            .filter(|model| !model.is_empty())
            .or_else(|| deepseek_key.as_ref().map(|_| "deepseek-flash".to_owned()));
        let key = std::env::var("AIOS_MODEL_API_KEY")
            .ok()
            .filter(|key| !key.is_empty())
            .or(deepseek_key)
            .unwrap_or_default();
        let legacy = model.map(|model| Profile {
            id: "legacy".into(),
            label: "默认模型".into(),
            provider: if endpoint.starts_with("https://api.openai.com/") {
                "openai"
            } else if endpoint.starts_with("http://") {
                "local"
            } else {
                "deepseek"
            }
            .into(),
            model,
            endpoint,
            key,
            revision: None,
        });
        Self {
            legacy,
            selected: "legacy".into(),
            routing: Routing::from_environment(),
            ..Self::default()
        }
    }

    pub fn selected(&self) -> Option<&Profile> {
        self.get(&self.selected)
    }

    pub fn reserve(&mut self, data: &Value) -> Result<Option<Profile>, (u16, &'static str)> {
        let requested = data["model"].as_str();
        let pinned = !data["profile_revision"].is_null();
        let profile = if pinned || self.routing == Routing::Manual {
            let selected = self.selected();
            if pinned
                && !selected.is_some_and(|profile| {
                    data["profile_id"] == profile.id
                        && data["profile_revision"] == json!(profile.revision)
                })
            {
                return Err((409, "selected model profile changed during execution"));
            }
            if selected.is_some_and(|profile| {
                profile.revision.is_some() && requested != Some(&profile.model)
            }) {
                return Err((400, "requested model does not match the selected profile"));
            }
            selected.cloned()
        } else if let Some(requested) = requested {
            self.selected()
                .filter(|profile| profile.model == requested)
                .or_else(|| {
                    self.legacy
                        .iter()
                        .chain(self.rows.values())
                        .find(|profile| profile.model == requested)
                })
                .cloned()
                .ok_or((400, "requested model was not configured"))
                .map(Some)?
        } else {
            let candidates: Vec<_> = self.legacy.iter().chain(self.rows.values()).collect();
            match self.routing {
                Routing::Sequential if !candidates.is_empty() => {
                    let chosen = candidates[self.next % candidates.len()].clone();
                    self.next = self.next.wrapping_add(1);
                    Some(chosen)
                }
                Routing::Smart => candidates
                    .into_iter()
                    .min_by_key(|profile| {
                        self.in_flight.get(&profile.id).copied().unwrap_or_default()
                    })
                    .cloned(),
                _ => None,
            }
        };
        if self.routing == Routing::Smart
            && let Some(profile) = &profile
        {
            *self.in_flight.entry(profile.id.clone()).or_default() += 1;
        }
        Ok(profile)
    }

    pub fn release(&mut self, profile: Option<&Profile>) {
        if let Some(profile) = profile
            && let Some(count) = self.in_flight.get_mut(&profile.id)
        {
            *count = count.saturating_sub(1);
        }
    }

    fn get(&self, id: &str) -> Option<&Profile> {
        if id == "legacy" {
            self.legacy.as_ref()
        } else {
            self.rows.get(id)
        }
    }

    fn public(&self, profile: &Profile) -> Value {
        let suggestion = (profile.provider == "deepseek"
            && matches!(
                profile.model.as_str(),
                "deepseek-chat" | "deepseek-reasoner" | "deepseek_chat" | "deepseek_reasoner"
            ))
        .then_some("deepseek-flash");
        json!({"id":profile.id,"label":profile.label,"provider":profile.provider,"model":profile.model,
            "configured":true,"legacy":profile.id=="legacy","revision":profile.revision,"base_url":profile.endpoint,
            "suggested_model":suggestion,"connection":self.checks.get(&profile.id)})
    }

    pub fn listing(&self) -> Value {
        let mut profiles = vec![self.legacy.as_ref().map(|legacy| self.public(legacy)).unwrap_or_else(||
            json!({"id":"legacy","label":"DeepSeek 默认槽位","provider":"deepseek","model":"deepseek-flash",
                "base_url":"https://api.deepseek.com/v1","configured":false,"legacy":true,"revision":null}))];
        profiles.extend(self.rows.values().map(|profile| self.public(profile)));
        json!({"selected":self.selected,"profiles":profiles,"max_profiles":8,"key_storage":"memory","automatic_failover":false,
            "routing_strategy":self.routing.name()})
    }

    pub fn status(&self) -> Value {
        let profile = self
            .selected()
            .map(|profile| self.public(profile))
            .unwrap_or_default();
        json!({"configured":self.selected().is_some(),"model":profile["model"].as_str().unwrap_or("unselected"),
            "provider":profile["provider"],"profile_label":profile["label"],"endpoint":profile["base_url"],
            "connection":profile["connection"],"suggested_model":profile["suggested_model"],
            "profile_id":self.selected,"profile_revision":profile["revision"],"profiles_supported":true,"busy":0})
    }

    pub fn evaluation_ready(&self, model: &Value) -> bool {
        self.selected().is_some_and(|profile| {
            !profile.is_mock()
                && model == &profile.model
                && (local_endpoint(&profile.endpoint, false) || !profile.key.is_empty())
        })
    }

    pub fn update(&mut self, operation: &str, value: &Value) -> Result<Value, &'static str> {
        let id = value["id"].as_str().ok_or("invalid profile ID")?;
        match operation {
            "save" | "save-and-select" => {
                let revision = self.save(id, value)?;
                if operation == "save-and-select" {
                    self.selected = id.into();
                    return Ok(self.status());
                }
                Ok(
                    json!({"id":id,"configured":true,"selected":self.selected==id,"revision":revision}),
                )
            }
            "select" => {
                if self.get(id).is_none() {
                    return Err("select a configured model profile");
                }
                self.selected = id.into();
                Ok(self.status())
            }
            "remove" => {
                if self.rows.remove(id).is_none() {
                    return Err("model profile cannot be removed");
                }
                self.checks.remove(id);
                if self.selected == id {
                    self.selected = if self.legacy.is_some() {
                        "legacy".into()
                    } else {
                        String::new()
                    };
                }
                Ok(json!({"removed":true,"selected":self.selected}))
            }
            _ => Err("unsupported model profile operation"),
        }
    }

    fn save(&mut self, id: &str, value: &Value) -> Result<u64, &'static str> {
        static ID: LazyLock<regex::Regex> =
            LazyLock::new(|| regex::Regex::new(r"^[a-z][a-z0-9_-]{0,31}$").unwrap());
        static MODEL: LazyLock<regex::Regex> =
            LazyLock::new(|| regex::Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$").unwrap());
        let label = value["label"].as_str().ok_or("invalid profile label")?;
        let model = value["model"].as_str().ok_or("invalid model name")?;
        if id == "legacy"
            || !ID.is_match(id)
            || !MODEL.is_match(model)
            || !(1..=60).contains(&label.chars().count())
            || label.chars().any(|c| c < ' ')
            || label.to_lowercase().contains("sk-")
            || model.to_lowercase().contains("sk-")
            || value.as_object().is_none_or(|obj| {
                obj.keys().any(|key| {
                    !matches!(
                        key.as_str(),
                        "id" | "label" | "provider" | "model" | "key" | "base_url"
                    )
                })
            })
        {
            return Err("invalid model profile metadata");
        }
        let provider = value["provider"].as_str().ok_or("invalid provider")?;
        let endpoint = validate_endpoint(provider, value["base_url"].as_str().unwrap_or_default())?;
        let previous = self.rows.get(id);
        if previous.is_some_and(|row| row.provider != provider) {
            return Err("provider cannot be changed for an existing profile");
        }
        if previous.is_none() && self.rows.len() >= 7 {
            return Err("at most eight model profiles including legacy");
        }
        let key = match value.get("key") {
            Some(key) => key.as_str().ok_or("invalid provider key")?,
            None => previous
                .map(|row| row.key.as_str())
                .or_else(|| (provider == "mock" || local_endpoint(&endpoint, false)).then_some(""))
                .ok_or("provider key is required")?,
        };
        let optional_key = provider == "mock" || local_endpoint(&endpoint, false);
        if !(key.is_empty() && optional_key)
            && (!(16..=512).contains(&key.chars().count())
                || key.chars().any(|c| c.is_whitespace() || c.is_control()))
        {
            return Err("invalid provider key");
        }
        let secrets = std::iter::once(key).chain(
            self.rows
                .values()
                .chain(self.legacy.iter())
                .map(|row| row.key.as_str()),
        );
        if secrets
            .filter(|key| !key.is_empty())
            .any(|key| label.contains(key) || model.contains(key))
        {
            return Err("profile metadata contains credentials");
        }
        let mut profile = Profile {
            id: id.into(),
            label: label.into(),
            provider: provider.into(),
            model: model.into(),
            endpoint,
            key: key.into(),
            revision: previous.and_then(|previous| previous.revision),
        };
        if previous != Some(&profile) {
            profile.revision = Some(profile.revision.unwrap_or_default() + 1);
            self.checks.remove(id);
        }
        let revision = profile.revision.unwrap_or(1);
        self.rows.insert(id.into(), profile);
        Ok(revision)
    }

    pub fn test(&mut self, value: &Value) -> Value {
        let id = value["id"].as_str().unwrap_or(&self.selected);
        let profile = self.get(id);
        let issue = profile.map(check_model).unwrap_or("unconfigured");
        let result = json!({"ok":issue=="available","code":issue,
            "message":crate::model_diagnostics::message(issue),
            "model":profile.map(|profile| &profile.model),"profile_id":profile.map(|profile| &profile.id),
            "endpoint":profile.map(|profile| &profile.endpoint),"checked_at":crate::kernel::now()});
        if profile.is_some() {
            self.checks.insert(id.to_owned(), result.clone());
        }
        result
    }

    pub fn copy_check_from(&mut self, snapshot: &Self, result: &Value) {
        if let Some(id) = result["profile_id"].as_str()
            && self.get(id) == snapshot.get(id)
            && self.get(id).is_some()
        {
            self.checks.insert(id.to_owned(), result.clone());
        }
    }
}

impl Profile {
    pub(crate) fn is_mock(&self) -> bool {
        self.provider == "mock"
    }

    pub fn uses_responses(&self) -> bool {
        self.provider == "aizex"
    }
}

fn validate_endpoint(provider: &str, value: &str) -> Result<String, &'static str> {
    const INVALID: &str = "endpoint does not belong to the configured provider";
    if value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(INVALID);
    }
    let allowed: &[&str] = match provider {
        "mock" => &[""],
        "deepseek" => &["https://api.deepseek.com/v1", "https://api.deepseek.com"],
        "openai" => &["https://api.openai.com/v1"],
        "aizex" => &[
            "https://ca.memofun.net/v1",
            "https://codex-api.aizex.net/v1",
        ],
        "ollama" => &["http://127.0.0.1:11434/v1"],
        "vllm" => &["http://127.0.0.1:8000/v1"],
        _ => return Err("unsupported model provider"),
    };
    let endpoint = value.trim_end_matches('/');
    if endpoint.is_empty() {
        return Ok(allowed[0].to_owned());
    }
    if allowed.contains(&endpoint)
        || matches!(provider, "vllm" | "ollama") && local_endpoint(endpoint, true)
    {
        Ok(endpoint.into())
    } else {
        Err(INVALID)
    }
}

pub(crate) fn local_endpoint(endpoint: &str, strict: bool) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    let loopback = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "::1"));
    url.scheme() == "http"
        && loopback
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && (!strict || url.port().is_some() && url.path() == "/v1")
}

fn check_model(profile: &Profile) -> &'static str {
    if profile.is_mock() {
        return "available";
    }
    let endpoint = &profile.endpoint;
    if validate_endpoint(&profile.provider, endpoint).is_err() && !local_endpoint(endpoint, false) {
        return "request";
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(6))
        .redirect(reqwest::redirect::Policy::none())
        .build();
    let Ok(client) = client else {
        return "network";
    };
    let mut request = client.get(format!("{}/models", endpoint.trim_end_matches('/')));
    if !profile.key.is_empty() {
        request = request.bearer_auth(&profile.key);
    }
    let response = match request.send() {
        Ok(response) => response,
        Err(error) => return crate::model_diagnostics::transport(&error),
    };
    match response.status().as_u16() {
        200 => {}
        404 | 405 => return "catalog",
        status => return crate::model_diagnostics::http_status(status),
    }
    let mut bytes = Vec::new();
    if response
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > 1024 * 1024
    {
        return "catalog";
    }
    let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
        return "catalog";
    };
    let Some(models) = value["data"].as_array() else {
        return "catalog";
    };
    if models.iter().any(|item| item["id"] == profile.model) {
        "available"
    } else if value["has_more"] == true {
        "catalog"
    } else {
        "model"
    }
}
