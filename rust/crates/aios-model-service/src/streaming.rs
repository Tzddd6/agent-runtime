//! Trusted SSE streaming & provider protocol parsers (Chat Completions & Responses API).

use crate::sse::SseDecoder;
use serde::Serialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::fmt;

pub const MAX_BYTES: usize = 1_048_576;

/// Fixed numeric error category tuple; never carries arbitrary upstream text or secrets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct ErrorMetadata {
    pub error_kind: u8,
    pub error_param: u8,
}

fn normalize_cache_usage(source: &Map<String, Value>, usage: &mut Map<String, Value>) {
    let cached_tokens = source
        .get("cached_tokens")
        .and_then(Value::as_u64)
        .or_else(|| {
            source
                .get("prompt_cache_hit_tokens")
                .and_then(Value::as_u64)
        })
        .or_else(|| source.get("input_tokens_details")?["cached_tokens"].as_u64())
        .or_else(|| source.get("prompt_tokens_details")?["cached_tokens"].as_u64());
    if let Some(tokens) = cached_tokens {
        usage.insert("cached_tokens".to_owned(), json!(tokens));
    }
    if let Some(tokens) = source
        .get("prompt_cache_hit_tokens")
        .and_then(Value::as_u64)
    {
        usage.insert("prompt_cache_hit_tokens".to_owned(), json!(tokens));
    }
}

fn normalize_chat_usage(source: &Map<String, Value>) -> Value {
    let mut usage = source.clone();
    normalize_cache_usage(source, &mut usage);
    Value::Object(usage)
}

/// Sanitized stream/protocol error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamError {
    pub code: &'static str,
    pub message: String,
    pub metadata: ErrorMetadata,
}

impl StreamError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            metadata: ErrorMetadata::default(),
        }
    }

    pub fn with_metadata(
        code: &'static str,
        message: impl Into<String>,
        metadata: ErrorMetadata,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            metadata,
        }
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for StreamError {}

/// Completed stream or JSON response outcome.
#[derive(Debug, Clone)]
pub struct StreamOutcome {
    pub content: String,
    pub tool_calls: Option<Value>,
    pub model: String,
    pub usage: Value,
    pub finish_reason: String,
    pub stream_deltas: u32,
    pub upstream_id: Option<String>,
    pub receipt: Option<Value>,
}

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i != 0
            } else if let Some(u) = n.as_u64() {
                u != 0
            } else if let Some(f) = n.as_f64() {
                f != 0.0
            } else {
                false
            }
        }
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// Map upstream error objects to fixed numeric categories `0..=10`.
pub fn error_metadata(value: &Value) -> ErrorMetadata {
    let Some(obj) = value.as_object() else {
        return ErrorMetadata::default();
    };
    let error = match obj.get("error") {
        Some(v) => match v.as_object() {
            Some(eo) => eo,
            None => return ErrorMetadata::default(),
        },
        None => obj,
    };

    let code_val = match error.get("code") {
        Some(v) if is_truthy(v) => Some(v),
        _ => error.get("type"),
    };
    let error_kind = match code_val.and_then(|v| v.as_str()) {
        Some("rate_limit_exceeded") => 1,
        Some("server_error") => 2,
        Some("timeout") => 3,
        Some("invalid_request_error") => 4,
        Some("insufficient_quota") => 5,
        Some("context_length_exceeded") => 6,
        Some("model_not_found") => 7,
        Some("unsupported_parameter") => 8,
        Some("invalid_value") => 9,
        Some("invalid_api_key") => 10,
        _ => 0,
    };

    let error_param = match error.get("param").and_then(|v| v.as_str()) {
        Some("input") => 1,
        Some("messages") => 2,
        Some("max_output_tokens") => 3,
        Some("reasoning") => 4,
        Some("reasoning.effort") => 5,
        Some("tools") => 6,
        Some("tool_choice") => 7,
        Some("model") => 8,
        Some("store") => 9,
        Some("stream") => 10,
        _ => 0,
    };

    ErrorMetadata {
        error_kind,
        error_param,
    }
}

pub fn encode_responses_input(
    messages: &[Value],
    tools: Option<&[Value]>,
) -> Result<Value, StreamError> {
    let mut instructions: Vec<String> = Vec::new();
    let mut items: Vec<Value> = Vec::new();

    for m in messages {
        let obj = m
            .as_object()
            .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid message object"))?;
        let role = match obj.get("role") {
            Some(v) => v
                .as_str()
                .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid message role"))?,
            None => "user",
        };
        let content = obj.get("content");

        if role == "system" || role == "developer" {
            let text = match content {
                None => "",
                Some(v) => v.as_str().ok_or_else(|| {
                    StreamError::new("MODEL_STREAM_ERROR", "Invalid system instructions")
                })?,
            };
            instructions.push(text.to_string());
            continue;
        }

        if role == "tool" {
            let call_id = obj
                .get("tool_call_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let output = match content {
                Some(v) if is_truthy(v) => v.clone(),
                _ => Value::String(String::new()),
            };
            items.push(json!({
                "type": "function_call_output",
                "call_id": call_id,
                "output": output,
            }));
            continue;
        }

        if let Some(c) = content {
            if is_truthy(c) {
                let parts = match c {
                    Value::String(s) => {
                        let part_type = if role == "assistant" {
                            "output_text"
                        } else {
                            "input_text"
                        };
                        vec![json!({ "type": part_type, "text": s })]
                    }
                    Value::Array(arr) if role == "user" => {
                        let mut parts = Vec::with_capacity(arr.len());
                        for part in arr {
                            let part_obj = part.as_object().ok_or_else(|| {
                                StreamError::new(
                                    "MODEL_STREAM_ERROR",
                                    "Unsupported multimodal part",
                                )
                            })?;
                            match part_obj.get("type").and_then(|v| v.as_str()) {
                                Some("text") => {
                                    let text = part_obj.get("text").ok_or_else(|| {
                                        StreamError::new(
                                            "MODEL_STREAM_ERROR",
                                            "Unsupported multimodal part",
                                        )
                                    })?;
                                    parts.push(json!({ "type": "input_text", "text": text }));
                                }
                                Some("image_url") => {
                                    let url = part_obj
                                        .get("image_url")
                                        .and_then(|v| v.get("url"))
                                        .ok_or_else(|| {
                                            StreamError::new(
                                                "MODEL_STREAM_ERROR",
                                                "Unsupported multimodal part",
                                            )
                                        })?;
                                    parts.push(json!({ "type": "input_image", "image_url": url }));
                                }
                                _ => {
                                    return Err(StreamError::new(
                                        "MODEL_STREAM_ERROR",
                                        "Unsupported multimodal part",
                                    ));
                                }
                            }
                        }
                        parts
                    }
                    _ => {
                        return Err(StreamError::new(
                            "MODEL_STREAM_ERROR",
                            "Unsupported message content",
                        ));
                    }
                };
                items.push(json!({
                    "type": "message",
                    "role": role,
                    "content": parts,
                }));
            }
        }

        if role == "assistant" {
            if let Some(calls) = obj.get("tool_calls").and_then(|v| v.as_array()) {
                for call in calls {
                    let call_obj = call.as_object().ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid assistant tool call")
                    })?;
                    let call_id = call_obj.get("id").ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid assistant tool call")
                    })?;
                    let func = call_obj
                        .get("function")
                        .and_then(|v| v.as_object())
                        .ok_or_else(|| {
                            StreamError::new("MODEL_STREAM_ERROR", "Invalid assistant tool call")
                        })?;
                    let name = func.get("name").ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid assistant tool call")
                    })?;
                    let arguments = func.get("arguments").ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid assistant tool call")
                    })?;
                    items.push(json!({
                        "type": "function_call",
                        "call_id": call_id,
                        "name": name,
                        "arguments": arguments,
                    }));
                }
            }
        }
    }

    if items.is_empty() {
        return Err(StreamError::new(
            "MODEL_STREAM_ERROR",
            "Missing Responses input",
        ));
    }

    let joined_instructions = instructions.join("\n\n");
    let final_instructions = if joined_instructions.is_empty() {
        "Follow the user request and use available tools when needed.".to_string()
    } else {
        joined_instructions
    };

    let mut result = Map::new();
    result.insert("input".to_string(), Value::Array(items));
    result.insert(
        "instructions".to_string(),
        Value::String(final_instructions),
    );

    if let Some(tools_slice) = tools {
        if !tools_slice.is_empty() {
            let mut encoded_tools = Vec::with_capacity(tools_slice.len());
            for t in tools_slice {
                if let Some(func) = t.get("function").and_then(|v| v.as_object()) {
                    let mut entry = Map::new();
                    entry.insert("type".to_string(), Value::String("function".to_string()));
                    for (k, v) in func {
                        entry.insert(k.clone(), v.clone());
                    }
                    encoded_tools.push(Value::Object(entry));
                }
            }
            result.insert("tools".to_string(), Value::Array(encoded_tools));
        }
    }

    Ok(Value::Object(result))
}

pub fn decode_responses_output(
    value: &Value,
    default_model: &str,
) -> Result<StreamOutcome, StreamError> {
    let obj = value.as_object().ok_or_else(|| {
        StreamError::new("MODEL_UPSTREAM_FAILED", "Relay Responses did not complete")
    })?;
    let status = obj.get("status").and_then(|v| v.as_str()).unwrap_or("");
    if status != "completed" && status != "incomplete" {
        return Err(StreamError::new(
            "MODEL_UPSTREAM_FAILED",
            "Relay Responses did not complete",
        ));
    }

    let mut body = String::new();
    let mut calls: Vec<Value> = Vec::new();

    if let Some(output_items) = obj.get("output").and_then(|v| v.as_array()) {
        for item in output_items {
            let Some(item_obj) = item.as_object() else {
                continue;
            };
            let item_type = item_obj.get("type").and_then(|v| v.as_str());
            if item_type == Some("message")
                && item_obj.get("role").and_then(|v| v.as_str()) == Some("assistant")
            {
                if let Some(content_parts) = item_obj.get("content").and_then(|v| v.as_array()) {
                    for part in content_parts {
                        if part.get("type").and_then(|v| v.as_str()) == Some("output_text") {
                            if let Some(text) = part.get("text").and_then(|v| v.as_str()) {
                                body.push_str(text);
                            }
                        }
                    }
                }
            } else if item_type == Some("function_call") {
                let call_id = item_obj
                    .get("call_id")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty());
                let name = item_obj
                    .get("name")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty());
                let arguments = item_obj
                    .get("arguments")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty());
                let (Some(call_id), Some(name), Some(arguments)) = (call_id, name, arguments)
                else {
                    return Err(StreamError::new(
                        "MODEL_STREAM_ERROR",
                        "Invalid Responses tool call",
                    ));
                };
                calls.push(json!({
                    "id": call_id,
                    "type": "function",
                    "function": {
                        "name": name,
                        "arguments": arguments,
                    }
                }));
            }
        }
    }

    if body.trim().is_empty() && calls.is_empty() {
        return Err(StreamError::new(
            "MODEL_STREAM_ERROR",
            "Relay returned no final assistant output",
        ));
    }

    let usage_obj = obj
        .get("usage")
        .and_then(|v| v.as_object())
        .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Missing Responses usage"))?;
    let mut norm_usage = Map::new();
    for (src, dst) in [
        ("input_tokens", "prompt_tokens"),
        ("output_tokens", "completion_tokens"),
        ("total_tokens", "total_tokens"),
    ] {
        let num = usage_obj
            .get(src)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Missing Responses usage"))?;
        norm_usage.insert(dst.to_string(), Value::Number(num.into()));
    }
    normalize_cache_usage(usage_obj, &mut norm_usage);

    let finish_reason = if status == "incomplete" {
        "length"
    } else if !calls.is_empty() {
        "tool_calls"
    } else {
        "stop"
    };

    let model = obj
        .get("model")
        .and_then(|v| v.as_str())
        .unwrap_or(default_model)
        .to_string();

    let upstream_id = obj.get("id").and_then(|v| v.as_str()).map(str::to_owned);
    Ok(StreamOutcome {
        content: body,
        tool_calls: if calls.is_empty() {
            None
        } else {
            Some(Value::Array(calls))
        },
        model,
        usage: Value::Object(norm_usage),
        finish_reason: finish_reason.to_string(),
        stream_deltas: 0,
        upstream_id,
        receipt: None,
    })
}

pub fn parse_chat_json_body(
    body: &Value,
    default_model: &str,
) -> Result<StreamOutcome, StreamError> {
    let body_obj = body
        .as_object()
        .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Chat response must be an object"))?;
    if let Some(error) = body_obj.get("error").filter(|v| is_truthy(v)) {
        return Err(StreamError::with_metadata(
            "MODEL_UPSTREAM_FAILED",
            "Chat provider rejected request",
            error_metadata(error),
        ));
    }

    let model = body_obj
        .get("model")
        .and_then(|v| v.as_str())
        .unwrap_or(default_model)
        .to_string();
    let usage = body_obj
        .get("usage")
        .and_then(Value::as_object)
        .map(normalize_chat_usage)
        .unwrap_or_else(|| json!({}));

    let choice = body_obj
        .get("choices")
        .and_then(|v| v.as_array())
        .and_then(|arr| arr.first())
        .and_then(|v| v.as_object());

    let finish_reason = choice
        .and_then(|c| c.get("finish_reason"))
        .and_then(|v| v.as_str());

    let message = choice
        .and_then(|c| c.get("message"))
        .and_then(|v| v.as_object());

    let content = message
        .and_then(|m| m.get("content"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let tool_calls = message
        .and_then(|m| m.get("tool_calls"))
        .filter(|v| !v.is_null())
        .and_then(|v| match v {
            Value::Array(arr) if arr.is_empty() => None,
            other => Some(other.clone()),
        });

    let upstream_id = body_obj
        .get("id")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    match finish_reason {
        Some("stop") | Some("tool_calls") | Some("length") => Ok(StreamOutcome {
            content,
            tool_calls,
            model,
            usage,
            finish_reason: finish_reason.unwrap_or_default().to_string(),
            stream_deltas: 0,
            upstream_id,
            receipt: None,
        }),
        _ => Err(StreamError::new(
            "MODEL_STREAM_INCOMPLETE",
            "Incomplete model output; no replay",
        )),
    }
}

#[derive(Debug, Default)]
struct ToolFragment {
    text: String,
    chars: usize,
}

impl ToolFragment {
    fn append(&mut self, value: &Value, limit: usize) -> Result<(), StreamError> {
        let part = value
            .as_str()
            .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid tool call fragment"))?;
        self.chars += part.chars().count();
        if self.chars > limit {
            return Err(StreamError::new(
                "MODEL_STREAM_ERROR",
                "Tool call exceeds limit",
            ));
        }
        self.text.push_str(part);
        Ok(())
    }
}

#[derive(Debug, Default)]
struct ToolCallBuilder {
    id: ToolFragment,
    name: ToolFragment,
    arguments: ToolFragment,
}

struct ChatStreamState {
    limit: usize,
    model: String,
    usage: Value,
    content_buf: String,
    output_bytes: usize,
    finish_reason: Option<String>,
    done: bool,
    stream_deltas: u32,
    tool_parts: [Option<ToolCallBuilder>; 8],
}

impl ChatStreamState {
    fn handle_event(
        &mut self,
        payload: &str,
        on_delta: &mut dyn FnMut(&str),
    ) -> Result<(), StreamError> {
        if self.done {
            return Ok(());
        }
        if payload == "[DONE]" {
            self.done = true;
            return Ok(());
        }

        let chunk: Value = serde_json::from_str(payload)
            .map_err(|_| StreamError::new("MODEL_STREAM_ERROR", "Invalid JSON in chat stream"))?;
        let chunk_obj = chunk.as_object().ok_or_else(|| {
            StreamError::new("MODEL_STREAM_ERROR", "Chat chunk must be an object")
        })?;
        if let Some(error) = chunk_obj.get("error").filter(|v| is_truthy(v)) {
            return Err(StreamError::with_metadata(
                "MODEL_UPSTREAM_FAILED",
                "Chat provider rejected request",
                error_metadata(error),
            ));
        }

        if let Some(m) = chunk_obj.get("model").and_then(|v| v.as_str()) {
            if self.model != m {
                self.model.clear();
                self.model.push_str(m);
            }
        }
        if let Some(u) = chunk_obj.get("usage").and_then(Value::as_object) {
            self.usage = normalize_chat_usage(u);
        }

        let choices = match chunk_obj.get("choices") {
            None | Some(Value::Null) => return Ok(()),
            Some(Value::Array(arr)) => arr,
            Some(_) => {
                return Err(StreamError::new(
                    "MODEL_STREAM_ERROR",
                    "Chat choices must be an array",
                ));
            }
        };

        for choice in choices {
            let choice_obj = choice.as_object().ok_or_else(|| {
                StreamError::new("MODEL_STREAM_ERROR", "Chat choice must be an object")
            })?;

            if let Some(delta_val) = choice_obj.get("delta").filter(|v| !v.is_null()) {
                let delta_obj = delta_val.as_object().ok_or_else(|| {
                    StreamError::new("MODEL_STREAM_ERROR", "Chat delta must be an object")
                })?;

                if let Some(calls_val) = delta_obj.get("tool_calls").filter(|v| !v.is_null()) {
                    let calls = calls_val.as_array().ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid tool_calls delta")
                    })?;
                    for call in calls {
                        self.merge_tool_call(call)?;
                    }
                }

                // Never emit reasoning_content to on_delta.
                if let Some(content_val) = delta_obj.get("content").filter(|v| !v.is_null()) {
                    let delta = content_val.as_str().ok_or_else(|| {
                        StreamError::new("MODEL_STREAM_ERROR", "Invalid text delta")
                    })?;
                    self.content_buf.push_str(delta);
                    self.output_bytes = self.output_bytes.saturating_add(delta.len());
                    if self.output_bytes > self.limit {
                        return Err(StreamError::new("MODEL_STREAM_ERROR", "Text exceeds limit"));
                    }
                    if !delta.is_empty() {
                        self.stream_deltas += 1;
                        on_delta(delta);
                    }
                }
            }

            if let Some(fr_val) = choice_obj.get("finish_reason").filter(|v| !v.is_null()) {
                let fr = fr_val.as_str().ok_or_else(|| {
                    StreamError::new("MODEL_STREAM_ERROR", "Invalid finish_reason")
                })?;
                self.finish_reason = Some(fr.to_string());
            }
        }

        Ok(())
    }

    fn merge_tool_call(&mut self, call: &Value) -> Result<(), StreamError> {
        let call_obj = call
            .as_object()
            .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid tool call fragment"))?;
        let index = call_obj
            .get("index")
            .and_then(|v| v.as_i64())
            .filter(|&i| (0..8).contains(&i))
            .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid tool call index"))?;

        let slot = self.tool_parts[index as usize].get_or_insert_with(ToolCallBuilder::default);

        if let Some(id_val) = call_obj.get("id").filter(|v| !v.is_null()) {
            slot.id.append(id_val, 256)?;
        }

        if let Some(func_val) = call_obj.get("function").filter(|v| !v.is_null()) {
            let func_obj = func_val.as_object().ok_or_else(|| {
                StreamError::new("MODEL_STREAM_ERROR", "Invalid tool call fragment")
            })?;
            if let Some(name_val) = func_obj.get("name").filter(|v| !v.is_null()) {
                slot.name.append(name_val, 256)?;
            }
            if let Some(args_val) = func_obj.get("arguments").filter(|v| !v.is_null()) {
                slot.arguments.append(args_val, 16_000)?;
            }
        }

        Ok(())
    }
}

pub struct ChatStreamParser {
    decoder: SseDecoder,
    state: ChatStreamState,
}

impl ChatStreamParser {
    pub fn new(default_model: impl Into<String>, limit: usize) -> Self {
        Self {
            decoder: SseDecoder::new(limit),
            state: ChatStreamState {
                limit,
                model: default_model.into(),
                usage: json!({}),
                content_buf: String::new(),
                output_bytes: 0,
                finish_reason: None,
                done: false,
                stream_deltas: 0,
                tool_parts: Default::default(),
            },
        }
    }

    pub fn feed(
        &mut self,
        bytes: &[u8],
        on_delta: &mut dyn FnMut(&str),
    ) -> Result<(), StreamError> {
        if self.state.done {
            return Ok(());
        }
        let state = &mut self.state;
        self.decoder.feed_until(bytes, &mut |payload| {
            state.handle_event(&payload, on_delta)?;
            Ok(state.done)
        })
    }

    pub(crate) fn is_done(&self) -> bool {
        self.state.done
    }

    pub fn finish(self) -> Result<StreamOutcome, StreamError> {
        self.decoder.finish()?;
        let state = self.state;

        let mut calls: Vec<Value> = Vec::new();
        for slot in state.tool_parts.into_iter().flatten() {
            if slot.id.text.is_empty()
                || slot.name.text.is_empty()
                || slot.arguments.text.is_empty()
            {
                return Err(StreamError::new(
                    "MODEL_STREAM_ERROR",
                    "Incomplete tool call",
                ));
            }
            calls.push(json!({
                "id": slot.id.text,
                "type": "function",
                "function": {
                    "name": slot.name.text,
                    "arguments": slot.arguments.text,
                }
            }));
        }

        if !state.done {
            return Err(StreamError::new(
                "MODEL_STREAM_INCOMPLETE",
                "Streaming output incomplete; no retry",
            ));
        }

        let finish_reason = state.finish_reason.ok_or_else(|| {
            StreamError::new(
                "MODEL_STREAM_INCOMPLETE",
                "Streaming output incomplete; no retry",
            )
        })?;

        match finish_reason.as_str() {
            "length" => {}
            "stop" | "tool_calls" => {
                if state.content_buf.trim().is_empty() && calls.is_empty() {
                    return Err(StreamError::new(
                        "MODEL_STREAM_INCOMPLETE",
                        "Streaming output incomplete; no retry",
                    ));
                }
            }
            _ => {
                return Err(StreamError::new(
                    "MODEL_STREAM_INCOMPLETE",
                    "Streaming output incomplete; no retry",
                ));
            }
        }

        Ok(StreamOutcome {
            content: state.content_buf,
            tool_calls: if calls.is_empty() {
                None
            } else {
                Some(Value::Array(calls))
            },
            model: state.model,
            usage: state.usage,
            finish_reason,
            stream_deltas: state.stream_deltas,
            upstream_id: None,
            receipt: None,
        })
    }
}

struct ResponsesStreamState {
    default_model: String,
    limit: usize,
    text_bytes: usize,
    hasher: Sha256,
    response_val: Option<Value>,
    done: bool,
    stream_deltas: u32,
}

impl ResponsesStreamState {
    fn handle_event(
        &mut self,
        payload: &str,
        on_delta: &mut dyn FnMut(&str),
    ) -> Result<(), StreamError> {
        if self.done || self.response_val.is_some() {
            return Ok(());
        }
        if payload == "[DONE]" {
            self.done = true;
            return Ok(());
        }

        let event: Value = serde_json::from_str(payload).map_err(|_| {
            StreamError::new("MODEL_STREAM_ERROR", "Invalid JSON in Responses stream")
        })?;
        let event_obj = event.as_object().ok_or_else(|| {
            StreamError::new("MODEL_STREAM_ERROR", "Responses event must be an object")
        })?;

        let kind = event_obj.get("type").and_then(|v| v.as_str());
        if kind == Some("response.output_text.delta") {
            let delta = event_obj
                .get("delta")
                .and_then(|v| v.as_str())
                .ok_or_else(|| StreamError::new("MODEL_STREAM_ERROR", "Invalid Responses delta"))?;
            self.text_bytes = self.text_bytes.saturating_add(delta.len());
            if self.text_bytes > self.limit {
                return Err(StreamError::new(
                    "MODEL_STREAM_ERROR",
                    "Responses text exceeds limit",
                ));
            }
            self.hasher.update(delta.as_bytes());
            self.stream_deltas += 1;
            on_delta(delta);
        } else if matches!(kind, Some("response.completed" | "response.incomplete")) {
            self.response_val = event_obj.get("response").filter(|v| !v.is_null()).cloned();
            self.done = true;
        } else if matches!(kind, Some("response.failed" | "error"))
            || event_obj.get("error").is_some_and(is_truthy)
        {
            let raw_err = event_obj
                .get("error")
                .filter(|v| is_truthy(v))
                .or_else(|| {
                    event_obj
                        .get("response")
                        .and_then(|r| r.as_object())
                        .and_then(|ro| ro.get("error"))
                        .filter(|v| is_truthy(v))
                })
                .unwrap_or(&event);
            return Err(StreamError::with_metadata(
                "MODEL_UPSTREAM_FAILED",
                "Responses provider rejected request",
                error_metadata(raw_err),
            ));
        }

        Ok(())
    }
}

pub struct ResponsesStreamParser {
    decoder: SseDecoder,
    state: ResponsesStreamState,
}

impl ResponsesStreamParser {
    pub fn new(default_model: impl Into<String>, limit: usize) -> Self {
        Self {
            decoder: SseDecoder::new(limit),
            state: ResponsesStreamState {
                default_model: default_model.into(),
                limit,
                text_bytes: 0,
                hasher: Sha256::new(),
                response_val: None,
                done: false,
                stream_deltas: 0,
            },
        }
    }

    pub fn feed(
        &mut self,
        bytes: &[u8],
        on_delta: &mut dyn FnMut(&str),
    ) -> Result<(), StreamError> {
        if self.state.done || self.state.response_val.is_some() {
            return Ok(());
        }
        let state = &mut self.state;
        self.decoder.feed_until(bytes, &mut |payload| {
            state.handle_event(&payload, on_delta)?;
            Ok(state.done)
        })
    }

    pub(crate) fn is_done(&self) -> bool {
        self.state.done
    }

    pub fn finish(self) -> Result<StreamOutcome, StreamError> {
        self.decoder.finish()?;
        let state = self.state;
        let response_val = state.response_val.ok_or_else(|| {
            StreamError::new(
                "MODEL_UPSTREAM_FAILED",
                "Responses stream incomplete; no retry",
            )
        })?;
        let mut outcome = decode_responses_output(&response_val, &state.default_model)?;
        if state.stream_deltas > 0 {
            let stream_digest = state.hasher.finalize();
            let final_digest = Sha256::digest(outcome.content.as_bytes());
            if stream_digest.as_slice() != final_digest.as_slice() {
                return Err(StreamError::new(
                    "MODEL_STREAM_MISMATCH",
                    "Responses final text differs from stream",
                ));
            }
        }
        outcome.stream_deltas = state.stream_deltas;
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_metadata_maps_all_kinds_and_params_and_redacts_secrets() {
        let sample = json!({
            "error": {
                "code": "rate_limit_exceeded",
                "param": "max_output_tokens",
                "message": "sk-secret123456"
            }
        });
        assert_eq!(
            error_metadata(&sample),
            ErrorMetadata {
                error_kind: 1,
                error_param: 3
            }
        );

        let kinds = [
            ("rate_limit_exceeded", 1),
            ("server_error", 2),
            ("timeout", 3),
            ("invalid_request_error", 4),
            ("insufficient_quota", 5),
            ("context_length_exceeded", 6),
            ("model_not_found", 7),
            ("unsupported_parameter", 8),
            ("invalid_value", 9),
            ("invalid_api_key", 10),
            ("unknown_code", 0),
        ];
        for (code, expected) in kinds {
            let v = json!({ "error": { "code": code } });
            assert_eq!(error_metadata(&v).error_kind, expected, "kind {code}");
            // Fallback via "type" when "code" is absent/null
            let v_type = json!({ "type": code });
            assert_eq!(error_metadata(&v_type).error_kind, expected, "type {code}");
        }

        let params = [
            ("input", 1),
            ("messages", 2),
            ("max_output_tokens", 3),
            ("reasoning", 4),
            ("reasoning.effort", 5),
            ("tools", 6),
            ("tool_choice", 7),
            ("model", 8),
            ("store", 9),
            ("stream", 10),
            ("other", 0),
        ];
        for (param, expected) in params {
            let v = json!({ "error": { "param": param } });
            assert_eq!(error_metadata(&v).error_param, expected, "param {param}");
        }

        assert_eq!(
            error_metadata(&json!("not-an-object")),
            ErrorMetadata::default()
        );
        assert_eq!(
            error_metadata(&json!({ "error": "not-an-object" })),
            ErrorMetadata::default()
        );
    }

    #[test]
    fn chat_stream_drops_reasoning_and_verifies_done() {
        let mut wire = Vec::new();
        wire.extend_from_slice(b"\xEF\xBB\xBF: keepalive\r\n\r\n");
        let reasoning =
            json!({"choices": [{"delta": {"reasoning_content": "PRIVATE_CHAIN_OF_THOUGHT"}}]});
        wire.extend_from_slice(format!("data: {reasoning}\r\n\r\n").as_bytes());
        let d1 = json!({"model": "deepseek-chat", "choices": [{"delta": {"content": "Hello, "}}]});
        let d2 = json!({"model": "deepseek-chat", "choices": [{"delta": {"content": "world!"}}]});
        let fin = json!({
            "model": "deepseek-chat",
            "choices": [{"delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}
        });
        wire.extend_from_slice(format!("data: {d1}\n\ndata: {d2}\n\ndata: {fin}\n\n").as_bytes());

        // Missing [DONE] must fail with MODEL_STREAM_INCOMPLETE
        let mut incomplete = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        let mut deltas = Vec::new();
        incomplete
            .feed(&wire, &mut |d| deltas.push(d.to_string()))
            .expect("feed");
        assert_eq!(deltas, vec!["Hello, ", "world!"]);
        let err = incomplete.finish().unwrap_err();
        assert_eq!(err.code, "MODEL_STREAM_INCOMPLETE");

        // With [DONE], succeeds and never leaks reasoning_content
        let mut full_wire = wire.clone();
        full_wire.extend_from_slice(b"data: [DONE]\n\n");
        let mut complete = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        let mut deltas2 = Vec::new();
        complete
            .feed(&full_wire, &mut |d| deltas2.push(d.to_string()))
            .expect("feed full");
        let outcome = complete.finish().expect("finish full");
        assert_eq!(outcome.content, "Hello, world!");
        assert_eq!(outcome.finish_reason, "stop");
        assert_eq!(outcome.stream_deltas, 2);
        assert_eq!(outcome.model, "deepseek-chat");
        assert!(!deltas2.join("").contains("PRIVATE_CHAIN_OF_THOUGHT"));
    }

    #[test]
    fn chat_stream_tool_calls_reassembly_eight_ok_ninth_rejected() {
        // Exact match with tests/test_native_tool_protocol.py
        let c1 = json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": "math_", "arguments": "{\"expression\""}}]}}]});
        let c2 = json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"name": "calculate", "arguments": ":\"6*7\"}"}}]}, "finish_reason": "tool_calls"}]});
        let raw = format!("data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n");

        let mut parser = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        parser.feed(raw.as_bytes(), &mut |_| {}).expect("feed");
        let outcome = parser.finish().expect("finish");
        assert_eq!(outcome.finish_reason, "tool_calls");
        assert_eq!(
            outcome.tool_calls,
            Some(json!([{
                "id": "call_1",
                "type": "function",
                "function": {
                    "name": "math_calculate",
                    "arguments": "{\"expression\":\"6*7\"}"
                }
            }]))
        );

        // 8 tool calls (index 0..=7) succeed
        let mut eight_wire = String::new();
        for idx in 0..8 {
            let chunk = json!({
                "choices": [{
                    "delta": {
                        "tool_calls": [{
                            "index": idx,
                            "id": format!("call_{idx}"),
                            "function": {"name": format!("fn_{idx}"), "arguments": "{}"}
                        }]
                    }
                }]
            });
            eight_wire.push_str(&format!("data: {chunk}\n\n"));
        }
        eight_wire.push_str("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n");
        let mut p8 = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        p8.feed(eight_wire.as_bytes(), &mut |_| {}).expect("8 ok");
        let o8 = p8.finish().expect("finish 8");
        assert_eq!(o8.tool_calls.as_ref().unwrap().as_array().unwrap().len(), 8);

        // Index 8 rejected
        let bad_idx = json!({"choices": [{"delta": {"tool_calls": [{"index": 8, "id": "call_8", "function": {"name": "fn_8", "arguments": "{}"}}]}}]});
        let mut p9 = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        let err = p9
            .feed(format!("data: {bad_idx}\n\n").as_bytes(), &mut |_| {})
            .unwrap_err();
        assert_eq!(err.code, "MODEL_STREAM_ERROR");
    }

    #[test]
    fn chat_stream_and_json_length_finish_reason() {
        let wire = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"length\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let mut parser = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        parser.feed(wire.as_bytes(), &mut |_| {}).expect("feed");
        let outcome = parser.finish().expect("length with [DONE] returns Ok");
        assert_eq!(outcome.finish_reason, "length");
        assert_eq!(outcome.content, "partial");

        let body = json!({
            "model": "gpt-4o",
            "choices": [{
                "finish_reason": "length",
                "message": {"content": "truncated"}
            }],
            "usage": {"total_tokens": 50}
        });
        let json_outcome = parse_chat_json_body(&body, "fallback").expect("json length Ok");
        assert_eq!(json_outcome.finish_reason, "length");
        assert_eq!(json_outcome.content, "truncated");
        assert_eq!(json_outcome.model, "gpt-4o");
    }

    #[test]
    fn responses_stream_sha256_verification_mismatch_and_failed_metadata() {
        let target = "Expected exact output 公式😀";
        let ev1 = json!({"type": "response.output_text.delta", "delta": "Expected exact "});
        let ev2 = json!({"type": "response.output_text.delta", "delta": "output 公式😀"});
        let completed = json!({
            "type": "response.completed",
            "response": {
                "model": "gpt-6-luna",
                "status": "completed",
                "output": [{
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": target}]
                }],
                "usage": {"input_tokens": 12, "output_tokens": 8, "total_tokens": 20}
            }
        });
        let wire = format!("data: {ev1}\n\ndata: {ev2}\n\ndata: {completed}\n\ndata: [DONE]\n\n");
        let mut parser = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
        let mut streamed = String::new();
        parser
            .feed(wire.as_bytes(), &mut |d| streamed.push_str(d))
            .expect("feed");
        let outcome = parser.finish().expect("finish");
        assert_eq!(streamed, target);
        assert_eq!(outcome.content, target);
        assert_eq!(outcome.stream_deltas, 2);
        assert_eq!(outcome.finish_reason, "stop");

        // Tampered final text -> MODEL_STREAM_MISMATCH
        let tampered_wire = wire.replace("Expected exact output 公式😀", "Tampered final output");
        let mut bad_parser = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
        bad_parser
            .feed(tampered_wire.as_bytes(), &mut |_| {})
            .expect("feed tampered");
        let mismatch = bad_parser.finish().unwrap_err();
        assert_eq!(mismatch.code, "MODEL_STREAM_MISMATCH");

        // response.failed -> MODEL_UPSTREAM_FAILED with sanitized metadata (no secret leak)
        let failed = json!({
            "type": "response.failed",
            "response": {
                "error": {
                    "code": "rate_limit_exceeded",
                    "param": "max_output_tokens",
                    "message": "sk-secret-do-not-leak"
                }
            }
        });
        let mut fail_parser = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
        let err = fail_parser
            .feed(format!("data: {failed}\n\n").as_bytes(), &mut |_| {})
            .unwrap_err();
        assert_eq!(err.code, "MODEL_UPSTREAM_FAILED");
        assert_eq!(
            err.metadata,
            ErrorMetadata {
                error_kind: 1,
                error_param: 3
            }
        );
        assert!(!err.message.contains("sk-secret-do-not-leak"));
    }

    #[test]
    fn encode_responses_input_preserves_image_and_function_history() {
        let messages = vec![
            json!({"role": "system", "content": "Be concise."}),
            json!({"role": "user", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA="}}]}),
            json!({"role": "assistant", "content": "", "tool_calls": [{"id": "call_1", "function": {"name": "math_calculate", "arguments": "{\"expression\":\"6*7\"}"}}]}),
            json!({"role": "tool", "tool_call_id": "call_1", "content": "42"}),
        ];
        let tools = vec![json!({
            "type": "function",
            "function": {"name": "math_calculate", "parameters": {"type": "object"}}
        })];
        let encoded = encode_responses_input(&messages, Some(&tools)).expect("encode");
        assert_eq!(encoded["instructions"], "Be concise.");
        let input = encoded["input"].as_array().unwrap();
        assert_eq!(input[0]["type"], "message");
        assert_eq!(input[0]["content"][0]["type"], "input_image");
        assert_eq!(input[1]["type"], "function_call");
        assert_eq!(input[2]["type"], "function_call_output");
        assert_eq!(encoded["tools"][0]["type"], "function");
        assert_eq!(encoded["tools"][0]["name"], "math_calculate");
    }

    #[test]
    fn chat_and_responses_validate_four_format_cases_and_limits() {
        let cases = [
            "**流式测试**\n\n| 项目 | 结果 |\n| --- | --- |\n| A | 1 |\n\n$$x^2$$\n\n```python\nprint(1)\n```",
            "## 公式\n\n\\[F(s)=\\int_0^{\\infty}f(t)e^{-st}\\,dt\\]\n\n\\(x=\\frac{1}{2}\\), $a^2+b^2=c^2$.",
            "## 代码\n\n```python\ndef greet(name):\n    return f\"你好，{name}\\n\"\n```",
            "## 长表格\n\n| 1 | 1 |\n| 2 | 4 |\n\n**完成。**",
        ];

        for target in cases {
            // Chat Completions with 1-byte chunks
            let mut chat_wire = Vec::from(b"\xEF\xBB\xBF: keepalive\r\n\r\n".as_slice());
            let chars: Vec<char> = target.chars().collect();
            for group in chars.chunks(5) {
                let piece: String = group.iter().collect();
                let ev =
                    json!({"model": "deepseek-chat", "choices": [{"delta": {"content": piece}}]});
                chat_wire.extend_from_slice(format!("data: {ev}\r\n\r\n").as_bytes());
            }
            chat_wire.extend_from_slice(
                b"data: {\"model\":\"deepseek-chat\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n",
            );
            let mut cp = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
            let mut c_streamed = String::new();
            for b in chat_wire.chunks(1) {
                cp.feed(b, &mut |d| c_streamed.push_str(d))
                    .expect("chat feed");
            }
            let c_out = cp.finish().expect("chat finish");
            assert_eq!(c_streamed, target);
            assert_eq!(c_out.content, target);

            // Responses API
            let mut resp_wire = Vec::from(b": responses-start\n\n".as_slice());
            for group in chars.chunks(6) {
                let piece: String = group.iter().collect();
                let ev = json!({"type": "response.output_text.delta", "delta": piece});
                resp_wire.extend_from_slice(format!("data: {ev}\n\n").as_bytes());
            }
            let completed = json!({
                "type": "response.completed",
                "response": {
                    "model": "gpt-6-luna",
                    "status": "completed",
                    "output": [{
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": target}]
                    }],
                    "usage": {"input_tokens": 10, "output_tokens": 20, "total_tokens": 30}
                }
            });
            resp_wire
                .extend_from_slice(format!("data: {completed}\n\ndata: [DONE]\n\n").as_bytes());
            let mut rp = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
            let mut r_streamed = String::new();
            rp.feed(&resp_wire, &mut |d| r_streamed.push_str(d))
                .expect("resp feed");
            let r_out = rp.finish().expect("resp finish");
            assert_eq!(r_streamed, target);
            assert_eq!(r_out.content, target);
        }

        // Incomplete tool call rejected with MODEL_STREAM_ERROR
        let bad_tc = concat!(
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"fn\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let mut tc_parser = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        tc_parser
            .feed(bad_tc.as_bytes(), &mut |_| {})
            .expect("feed");
        assert_eq!(tc_parser.finish().unwrap_err().code, "MODEL_STREAM_ERROR");

        // Tool call arguments > 16000 rejected
        let huge_args = "a".repeat(16001);
        let huge_ev = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"fn","arguments":huge_args}}]}}]});
        let mut huge_parser = ChatStreamParser::new("deepseek-chat", MAX_BYTES);
        let err = huge_parser
            .feed(format!("data: {huge_ev}\n\n").as_bytes(), &mut |_| {})
            .unwrap_err();
        assert_eq!(err.code, "MODEL_STREAM_ERROR");

        // Missing Responses completed event -> MODEL_UPSTREAM_FAILED
        let mut r_inc = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
        r_inc
            .feed(
                b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
                &mut |_| {},
            )
            .expect("feed");
        assert_eq!(r_inc.finish().unwrap_err().code, "MODEL_UPSTREAM_FAILED");
    }
}
