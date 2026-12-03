use crate::kernel::{error, success};
use crate::model_diagnostics::{self, failure};
use reqwest::blocking::Client;
use serde_json::{Value, json};
use std::io::{BufReader, Read};
use std::sync::OnceLock;
use std::time::Duration;

fn completion_client() -> Result<&'static Client, reqwest::Error> {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client);
    }
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .pool_max_idle_per_host(8)
        .build()?;
    Ok(CLIENT.get_or_init(|| client))
}

pub(crate) fn complete_routed(
    mut data: Value,
    profile: Option<&crate::model_profiles::Profile>,
    observer: &mut dyn FnMut(Value),
) -> Value {
    if data["model"].is_null() {
        let Some(profile) = profile else {
            return crate::kernel::mock(&data);
        };
        data["model"] = json!(profile.model);
    }
    if profile.is_some_and(|profile| profile.is_mock()) {
        return crate::kernel::mock(&data);
    }
    complete_with_observer(&data, profile, observer)
}

pub fn complete_with_observer(
    data: &Value,
    profile: Option<&crate::model_profiles::Profile>,
    observer: &mut dyn FnMut(Value),
) -> Value {
    let endpoint = profile
        .map(|profile| profile.endpoint.clone())
        .unwrap_or_else(|| {
            std::env::var("AIOS_MODEL_BASE_URL")
                .unwrap_or_else(|_| "https://api.deepseek.com/v1".into())
        });
    let Ok(url) = reqwest::Url::parse(&endpoint) else {
        return error(400, "invalid model endpoint");
    };
    let local = crate::model_profiles::local_endpoint(&endpoint, false);
    let remote = matches!(
        endpoint.trim_end_matches('/'),
        "https://api.deepseek.com/v1"
            | "https://api.deepseek.com"
            | "https://api.openai.com/v1"
            | "https://ca.memofun.net/v1"
            | "https://codex-api.aizex.net/v1"
    );
    if !(local || remote)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return error(400, "model endpoint is not allowed");
    }
    let model = data["model"].as_str().unwrap_or("");
    let Some(messages) = data["messages"].as_array() else {
        return error(400, "model messages must be an array");
    };
    let stream = data["stream"].as_bool().unwrap_or(false);
    let responses = profile.is_some_and(|profile| profile.uses_responses());
    let payload = if responses {
        match responses_payload(data, messages) {
            Ok(payload) => payload,
            Err(detail) => return error(400, detail),
        }
    } else {
        chat_payload(data, &url, model, messages, stream)
    };
    let client = match completion_client() {
        Ok(client) => client,
        Err(_) => return error(503, "model client initialization failed"),
    };
    let mut request = client
        .post(format!(
            "{}/{}",
            endpoint.trim_end_matches('/'),
            if responses {
                "responses"
            } else {
                "chat/completions"
            }
        ))
        .json(&payload);
    let key = profile
        .map(|profile| profile.key.clone())
        .unwrap_or_else(|| std::env::var("AIOS_MODEL_API_KEY").unwrap_or_default());
    if !local && key.is_empty() {
        return failure(503, "unconfigured");
    }
    if !key.is_empty() {
        request = request.bearer_auth(key);
    }
    let response = match request.send() {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => return model_diagnostics::completion(response),
        Err(error) => return failure(503, model_diagnostics::transport(&error)),
    };
    let is_sse = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("text/event-stream"));
    if stream || responses || is_sse {
        let result = read_stream(response, responses, observer);
        return if result["error"].is_null() {
            result
        } else {
            failure(502, "stream")
        };
    }
    let mut bytes = Vec::new();
    if response
        .take(8 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() > 8 * 1024 * 1024
    {
        return failure(502, "upstream");
    }
    let Some(body) = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .filter(Value::is_object)
    else {
        return error(500, "Model request could not be completed");
    };
    let choice = &body["choices"][0];
    if !matches!(
        choice["finish_reason"].as_str(),
        Some("stop" | "tool_calls")
    ) {
        let mut result = error(502, "Incomplete model output; no replay");
        result["usage"] = body.get("usage").cloned().unwrap_or_else(|| json!({}));
        return result;
    }
    let mut result = success(json!(choice["message"]["content"].as_str().unwrap_or("")));
    result["tool_calls"] = choice["message"]["tool_calls"].clone();
    result["usage"] = body.get("usage").cloned().unwrap_or_else(|| json!({}));
    result
}

fn chat_payload(
    data: &Value,
    url: &reqwest::Url,
    model: &str,
    messages: &[Value],
    stream: bool,
) -> Value {
    let mut payload = json!({"model": model, "messages": messages, "stream": stream,
        "temperature": data["temperature"].as_f64().unwrap_or(0.7),
        "max_tokens": data["max_new_tokens"].as_u64().unwrap_or(1024)});
    for key in ["tools", "seed", "tool_choice", "response_format"] {
        if !data[key].is_null() {
            payload[key] = data[key].clone();
        }
    }
    if url.host_str() == Some("api.deepseek.com")
        && matches!(
            model,
            "deepseek-flash" | "deepseek-v4-flash" | "deepseek-v4-pro"
        )
        && let Some(thinking) = data["thinking"].as_bool()
    {
        payload["thinking"] = json!({"type": if thinking {"enabled"} else {"disabled"}});
    }
    if stream {
        payload["stream_options"] = json!({"include_usage": true});
    }
    payload
}

#[cfg(test)]
#[test]
fn chat_payload_encodes_explicit_thinking_for_deepseek() {
    let deepseek = reqwest::Url::parse("https://api.deepseek.com/v1").unwrap();
    for model in ["deepseek-flash", "deepseek-v4-flash", "deepseek-v4-pro"] {
        let disabled = chat_payload(&json!({"thinking":false}), &deepseek, model, &[], false);
        let enabled = chat_payload(&json!({"thinking":true}), &deepseek, model, &[], true);
        let default = chat_payload(&json!({}), &deepseek, model, &[], false);
        assert_eq!(disabled["thinking"]["type"], "disabled");
        assert_eq!(enabled["thinking"]["type"], "enabled");
        assert!(default.get("thinking").is_none());
    }
    let openai = reqwest::Url::parse("https://api.openai.com/v1").unwrap();
    let data = json!({"thinking":false});
    assert!(
        chat_payload(&data, &openai, "deepseek-flash", &[], false)
            .get("thinking")
            .is_none()
    );
    assert!(
        chat_payload(&data, &deepseek, "deepseek-chat", &[], false)
            .get("thinking")
            .is_none()
    );
}

fn responses_payload(data: &Value, messages: &[Value]) -> Result<Value, &'static str> {
    if !data["seed"].is_null() {
        return Err("Responses does not support seed");
    }
    let mut instructions = Vec::new();
    let mut input = Vec::new();
    for message in messages {
        let role = message["role"].as_str().unwrap_or("user");
        let content = &message["content"];
        if matches!(role, "system" | "developer") {
            instructions.push(content.as_str().ok_or("invalid system instructions")?);
        } else if role == "tool" {
            input.push(
                json!({"type":"function_call_output","call_id":message["tool_call_id"],
                "output":content.as_str().unwrap_or_default()}),
            );
        } else {
            let parts = if let Some(text) = content.as_str().filter(|text| !text.is_empty()) {
                vec![
                    json!({"type":if role=="assistant" {"output_text"} else {"input_text"},"text":text}),
                ]
            } else if let Some(parts) = content.as_array().filter(|_| role == "user") {
                parts
                    .iter()
                    .map(|part| match part["type"].as_str() {
                        Some("text") if part["text"].is_string() => {
                            Ok(json!({"type":"input_text","text":part["text"]}))
                        }
                        Some("image_url") if part["image_url"]["url"].is_string() => {
                            Ok(json!({"type":"input_image","image_url":part["image_url"]["url"]}))
                        }
                        _ => Err("invalid multimodal content"),
                    })
                    .collect::<Result<Vec<_>, _>>()?
            } else if content.is_null() || content.as_str() == Some("") {
                Vec::new()
            } else {
                return Err("invalid Responses message content");
            };
            if !parts.is_empty() {
                input.push(json!({"type":"message","role":role,"content":parts}));
            }
            if role == "assistant" {
                for call in message["tool_calls"].as_array().into_iter().flatten() {
                    input.push(json!({"type":"function_call","call_id":call["id"],
                        "name":call["function"]["name"],"arguments":call["function"]["arguments"]}));
                }
            }
        }
    }
    if input.is_empty() {
        return Err("missing Responses input");
    }
    let mut body = json!({"model":data["model"],"max_output_tokens":data["max_new_tokens"].as_u64().unwrap_or(1024),
        "input":input,"instructions":if instructions.is_empty() {"Follow the user request.".into()} else {instructions.join("\n\n")},
        "stream":true,"store":false});
    if let Some(tools) = data["tools"].as_array().filter(|tools| !tools.is_empty()) {
        let tools: Vec<_> = tools
            .iter()
            .filter_map(|tool| {
                let mut function = tool["function"].as_object()?.clone();
                function.insert("type".into(), json!("function"));
                Some(function)
            })
            .collect();
        body["tools"] = json!(tools);
    }
    if !data["tool_choice"].is_null() {
        body["tool_choice"] = data["tool_choice"].clone();
    }
    Ok(body)
}

fn read_stream(response: impl Read, responses: bool, observer: &mut dyn FnMut(Value)) -> Value {
    const EVENT_LIMIT: usize = 1024 * 1024;
    const WIRE_LIMIT: usize = 8 * EVENT_LIMIT;
    let mut line = Vec::new();
    let mut data = Vec::<String>::new();
    let mut state = StreamState::default();
    let mut wire_size = 0;
    let mut event_size = 0;
    let mut previous_cr = false;
    let mut first_line = true;
    for byte in BufReader::new(response).bytes() {
        let Ok(byte) = byte else {
            return error(502, "model stream could not be read");
        };
        wire_size += 1;
        if wire_size > WIRE_LIMIT {
            return error(502, "model response exceeds limit");
        }
        if byte == b'\n' && previous_cr {
            previous_cr = false;
            continue;
        }
        previous_cr = byte == b'\r';
        if byte != b'\r' && byte != b'\n' {
            line.push(byte);
            event_size += 1;
            if event_size > EVENT_LIMIT {
                return error(502, "model stream event exceeds limit");
            }
            continue;
        }
        let raw_line = std::mem::take(&mut line);
        let Ok(raw_line) = std::str::from_utf8(&raw_line) else {
            return error(502, "invalid model stream UTF-8");
        };
        let text = if first_line {
            raw_line.strip_prefix('\u{feff}').unwrap_or(raw_line)
        } else {
            raw_line
        };
        first_line = false;
        if text.is_empty() {
            event_size = 0;
            if data.is_empty() {
                continue;
            }
            let payload = data.join("\n");
            data.clear();
            if payload == "[DONE]" {
                return state.finish();
            }
            let Ok(event) = serde_json::from_str::<Value>(&payload) else {
                return error(502, "invalid model stream event");
            };
            if responses {
                match state.responses_event(&event, observer) {
                    Ok(Some(result)) => return result,
                    Ok(None) => {}
                    Err(message) => return error(502, message),
                }
            } else if let Err(message) = state.event(&event, observer) {
                return error(502, message);
            }
        } else if !text.starts_with(':') {
            let (field, value) = text.split_once(':').unwrap_or((text, ""));
            if field == "data" {
                data.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
            }
        }
    }
    error(502, "incomplete model stream")
}

#[derive(Default)]
struct StreamState {
    content: String,
    usage: Value,
    finish_reason: Option<String>,
    calls: std::collections::BTreeMap<usize, Value>,
}

impl StreamState {
    fn responses_event(
        &mut self,
        event: &Value,
        observer: &mut dyn FnMut(Value),
    ) -> Result<Option<Value>, &'static str> {
        match event["type"].as_str() {
            Some("response.output_text.delta") => {
                let delta = event["delta"].as_str().ok_or("invalid Responses delta")?;
                self.content.push_str(delta);
                if self.content.len() > 1024 * 1024 {
                    return Err("model content exceeds limit");
                }
                observer(
                    json!({"source":"provider_content_delta","delta":delta,"text":self.content}),
                );
            }
            Some("response.completed") if event["response"]["status"] == "completed" => {
                let response = &event["response"];
                let output = response["output"]
                    .as_array()
                    .ok_or("invalid Responses output")?;
                let mut final_text = String::new();
                let mut calls = Vec::new();
                for item in output {
                    if item["type"] == "message" && item["role"] == "assistant" {
                        for part in item["content"].as_array().into_iter().flatten() {
                            if part["type"] == "output_text" {
                                final_text.push_str(
                                    part["text"]
                                        .as_str()
                                        .ok_or("invalid Responses output text")?,
                                );
                            }
                        }
                    } else if item["type"] == "function_call" {
                        if !["call_id", "name", "arguments"]
                            .iter()
                            .all(|key| item[*key].as_str().is_some_and(|s| !s.is_empty()))
                        {
                            return Err("invalid Responses tool call");
                        }
                        calls.push(json!({"id":item["call_id"],"type":"function",
                            "function":{"name":item["name"],"arguments":item["arguments"]}}));
                    }
                }
                if !self.content.is_empty() && self.content != final_text {
                    return Err("Responses final text differs from stream");
                }
                if final_text.len() > 1024 * 1024
                    || calls.len() > 8
                    || final_text.trim().is_empty() && calls.is_empty()
                {
                    return Err("invalid Responses output size");
                }
                let usage = &response["usage"];
                let mut result = success(json!(final_text));
                result["tool_calls"] = if calls.is_empty() {
                    Value::Null
                } else {
                    json!(calls)
                };
                result["usage"] = json!({"prompt_tokens":usage["input_tokens"].as_u64().ok_or("missing Responses usage")?,
                    "completion_tokens":usage["output_tokens"].as_u64().ok_or("missing Responses usage")?,
                    "total_tokens":usage["total_tokens"].as_u64().ok_or("missing Responses usage")?});
                return Ok(Some(result));
            }
            Some("response.completed" | "response.incomplete") => {
                return Err("incomplete Responses output");
            }
            Some("response.failed" | "error") => return Err("Responses provider rejected request"),
            _ => {}
        }
        Ok(None)
    }
    fn event(
        &mut self,
        event: &Value,
        observer: &mut dyn FnMut(Value),
    ) -> Result<(), &'static str> {
        if event["usage"].is_object() {
            self.usage = event["usage"].clone();
        }
        let choices = match &event["choices"] {
            Value::Null => return Ok(()),
            Value::Array(choices) => choices,
            _ => return Err("invalid model choices"),
        };
        for choice in choices {
            let chunks = match &choice["delta"]["tool_calls"] {
                Value::Null => &[][..],
                Value::Array(chunks) => chunks.as_slice(),
                _ => return Err("invalid model tool calls"),
            };
            for chunk in chunks {
                let index = chunk["index"]
                    .as_u64()
                    .filter(|index| *index < 8)
                    .ok_or("invalid model tool call")?;
                let call = self.calls.entry(index as usize).or_insert_with(
                    || json!({"id":"", "type":"function", "function":{"name":"", "arguments":""}}),
                );
                for (key, part) in [
                    ("id", &chunk["id"]),
                    ("name", &chunk["function"]["name"]),
                    ("arguments", &chunk["function"]["arguments"]),
                ] {
                    if part.is_null() {
                        continue;
                    }
                    let part = part.as_str().ok_or("invalid model tool call fragment")?;
                    let target = if key == "id" {
                        &mut call[key]
                    } else {
                        &mut call["function"][key]
                    };
                    let mut value = target.as_str().unwrap_or("").to_owned();
                    value.push_str(part);
                    if value.len() > if key == "arguments" { 16000 } else { 256 } {
                        return Err("model tool call exceeds limit");
                    }
                    *target = json!(value);
                }
            }
            let delta = &choice["delta"]["content"];
            if !delta.is_null() {
                let delta = delta.as_str().ok_or("invalid model content delta")?;
                if !delta.is_empty() {
                    self.content.push_str(delta);
                    if self.content.len() > 1024 * 1024 {
                        return Err("model content exceeds limit");
                    }
                    observer(
                        json!({"source":"provider_content_delta", "delta":delta, "text":self.content}),
                    );
                }
            }
            if let Some(reason) = choice["finish_reason"].as_str() {
                self.finish_reason = Some(reason.to_owned());
            }
        }
        Ok(())
    }

    fn finish(self) -> Value {
        if !matches!(self.finish_reason.as_deref(), Some("stop" | "tool_calls")) {
            return error(502, "incomplete model stream");
        }
        if self.calls.values().any(|call| {
            call["id"].as_str().unwrap_or("").is_empty()
                || call["function"]["name"].as_str().unwrap_or("").is_empty()
                || call["function"]["arguments"]
                    .as_str()
                    .unwrap_or("")
                    .is_empty()
        }) || (self.content.trim().is_empty() && self.calls.is_empty())
        {
            return error(502, "incomplete model output");
        }
        let mut result = success(json!(self.content));
        result["usage"] = if self.usage.is_object() {
            self.usage
        } else {
            json!({})
        };
        result["tool_calls"] = if self.calls.is_empty() {
            Value::Null
        } else {
            json!(self.calls.into_values().collect::<Vec<_>>())
        };
        result
    }
}
