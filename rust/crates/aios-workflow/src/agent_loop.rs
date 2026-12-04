//! Local tool schema validation, read-only batch planning, and history compaction for agent loops.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Character threshold above which tool outputs are offloaded to ContextStore.
pub const LARGE_TOOL_RESULT_CHARS: usize = 1800;

const MAX_TOOL_BATCH: usize = 4;
const MAX_ARGUMENTS_LEN: usize = 16_000;
const COMPACT_CONTENT_THRESHOLD_CHARS: usize = 600;
const COMPACT_PREVIEW_CHARS: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParamKind {
    String,
    Integer,
}

struct ToolDef {
    name: &'static str,
    canonical_name: &'static str,
    read_only: bool,
    timeout_secs: u64,
    params: &'static [(&'static str, ParamKind)],
}

const TOOLS: &[ToolDef] = &[
    ToolDef {
        name: "text_stats",
        canonical_name: "text.stats",
        read_only: true,
        timeout_secs: 10,
        params: &[("text", ParamKind::String)],
    },
    ToolDef {
        name: "math_calculate",
        canonical_name: "math.calculate",
        read_only: true,
        timeout_secs: 10,
        params: &[("expression", ParamKind::String)],
    },
    ToolDef {
        name: "web_fetch",
        canonical_name: "web.fetch",
        read_only: true,
        timeout_secs: 40,
        params: &[("url", ParamKind::String)],
    },
    ToolDef {
        name: "library_search",
        canonical_name: "library.search",
        read_only: true,
        timeout_secs: 10,
        params: &[("query", ParamKind::String)],
    },
    ToolDef {
        name: "file_read",
        canonical_name: "file.read",
        read_only: true,
        timeout_secs: 10,
        params: &[("path", ParamKind::String)],
    },
    ToolDef {
        name: "file_write",
        canonical_name: "file.write",
        read_only: false,
        timeout_secs: 10,
        params: &[("path", ParamKind::String), ("content", ParamKind::String)],
    },
    ToolDef {
        name: "memory_remember",
        canonical_name: "memory.remember",
        read_only: false,
        timeout_secs: 10,
        params: &[("content", ParamKind::String)],
    },
    ToolDef {
        name: "memory_recall",
        canonical_name: "memory.recall",
        read_only: true,
        timeout_secs: 10,
        params: &[("query", ParamKind::String)],
    },
    ToolDef {
        name: "context_read_page",
        canonical_name: "context.read_page",
        read_only: true,
        timeout_secs: 10,
        params: &[
            ("ctx_id", ParamKind::String),
            ("offset", ParamKind::Integer),
            ("limit", ParamKind::Integer),
        ],
    },
];

fn lookup_tool(name: &str) -> Option<&'static ToolDef> {
    TOOLS.iter().find(|t| t.name == name)
}

fn requires_non_empty(key: &str) -> bool {
    matches!(key, "path" | "url" | "expression" | "ctx_id")
}

/// Validates tool call parameters locally against the built-in tool schema.
///
/// Matches Python `runtime.agent_loop.validate_tool_params` error messages.
pub fn validate_tool_params(name: &str, params: &Value) -> Result<(), String> {
    let Some(tool) = lookup_tool(name) else {
        return Err(format!("Unknown tool: {name}"));
    };
    let Some(obj) = params.as_object() else {
        return Err("Tool requires object parameters".to_string());
    };

    let has_missing = tool.params.iter().any(|(k, _)| !obj.contains_key(*k));
    let has_extra = obj
        .keys()
        .any(|k| !tool.params.iter().any(|(expected, _)| expected == k));
    if has_missing || has_extra {
        return Err(format!("Invalid parameters for {name}"));
    }

    for (key, kind) in tool.params {
        let val = &obj[*key];
        match kind {
            ParamKind::Integer => {
                if val.is_boolean() {
                    return Err(format!("Parameter {key} must be integer"));
                }
                if val.as_i64().is_none() && val.as_u64().is_none() {
                    return Err(format!("Parameter {key} has invalid type"));
                }
            }
            ParamKind::String => {
                let Some(s) = val.as_str() else {
                    return Err(format!("Parameter {key} has invalid type"));
                };
                if requires_non_empty(key) && s.trim().is_empty() {
                    return Err(format!("Parameter {key} must be non-empty"));
                }
            }
        }
    }

    Ok(())
}

/// Returns whether a tool is side-effect-free and safe to parallelize in a read-only batch.
pub fn is_read_only_tool(name: &str) -> bool {
    lookup_tool(name).is_some_and(|t| t.read_only)
}

/// Returns whether a non-empty list of tool names consists exclusively of read-only tools.
pub fn is_read_only_batch(names: &[&str]) -> bool {
    !names.is_empty() && names.iter().all(|name| is_read_only_tool(name))
}

/// Preserves all system/user messages and the most recent `keep_recent_tools` tool outputs,
/// compacting older tool payloads exceeding 600 characters.
pub fn compact_history_for_model(history: &[Value], keep_recent_tools: usize) -> Vec<Value> {
    let tool_indices: Vec<usize> = history
        .iter()
        .enumerate()
        .filter_map(|(i, msg)| {
            if msg.get("role").and_then(Value::as_str) == Some("tool") {
                Some(i)
            } else {
                None
            }
        })
        .collect();

    if tool_indices.len() <= keep_recent_tools {
        return history.to_vec();
    }

    let cutoff = tool_indices.len() - keep_recent_tools;
    let old_tool_indices = &tool_indices[..cutoff];

    let mut compacted = Vec::with_capacity(history.len());
    for (idx, msg) in history.iter().enumerate() {
        if old_tool_indices.binary_search(&idx).is_ok() {
            let raw = match msg.get("content") {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Null) | None => String::new(),
                Some(other) => other.to_string(),
            };
            if raw.chars().count() > COMPACT_CONTENT_THRESHOLD_CHARS {
                let summary = match serde_json::from_str::<Value>(&raw) {
                    Ok(Value::Object(ref map)) if map.contains_key("context_ref") => {
                        let mut compact_obj = Map::new();
                        compact_obj.insert(
                            "ok".to_string(),
                            map.get("ok").cloned().unwrap_or(Value::Bool(true)),
                        );
                        compact_obj.insert("context_ref".to_string(), map["context_ref"].clone());
                        compact_obj.insert(
                            "total_chars".to_string(),
                            map.get("total_chars").cloned().unwrap_or(Value::Null),
                        );
                        compact_obj.insert("compacted".to_string(), Value::Bool(true));
                        Value::Object(compact_obj).to_string()
                    }
                    _ => {
                        let prefix: String = raw.chars().take(COMPACT_PREVIEW_CHARS).collect();
                        format!("{prefix}...[compacted_older_tool_result]")
                    }
                };

                let mut updated = msg.clone();
                if let Some(obj) = updated.as_object_mut() {
                    obj.insert("content".to_string(), Value::String(summary));
                }
                compacted.push(updated);
                continue;
            }
        }
        compacted.push(msg.clone());
    }
    compacted
}

/// Validated tool call ready for kernel execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValidatedToolCall {
    pub id: String,
    pub name: String,
    pub canonical_name: String,
    pub params: Value,
    pub read_only: bool,
    pub execution_timeout_secs: u64,
}

/// Execution plan for a single model tool-call batch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolBatchPlan {
    pub parallel_readonly: bool,
    pub calls: Vec<ValidatedToolCall>,
}

/// Validates a model tool-call batch (up to 4 calls) and determines whether it can run in
/// parallel as a multi-call read-only batch.
pub fn plan_tool_batch(calls: &[Value]) -> Result<ToolBatchPlan, String> {
    if calls.len() > MAX_TOOL_BATCH {
        return Err("Tool batch exceeds limit".to_string());
    }

    let mut validated = Vec::with_capacity(calls.len());
    for (idx, call) in calls.iter().enumerate() {
        let id = call
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("call_{idx}"));

        let (name, params) = extract_name_and_params(call)?;
        validate_tool_params(&name, &params)?;

        let tool = lookup_tool(&name).ok_or_else(|| format!("Unknown tool: {name}"))?;
        validated.push(ValidatedToolCall {
            id,
            name,
            canonical_name: tool.canonical_name.to_string(),
            params,
            read_only: tool.read_only,
            execution_timeout_secs: tool.timeout_secs,
        });
    }

    let parallel_readonly = validated.len() > 1 && validated.iter().all(|c| c.read_only);
    Ok(ToolBatchPlan {
        parallel_readonly,
        calls: validated,
    })
}

fn extract_name_and_params(call: &Value) -> Result<(String, Value), String> {
    if let Some(func) = call.get("function").and_then(Value::as_object) {
        let name = func
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| "Invalid tool parameters".to_string())?
            .to_string();
        let params = match func.get("arguments") {
            Some(Value::String(raw_args)) => {
                if raw_args.len() > MAX_ARGUMENTS_LEN {
                    return Err("Invalid tool parameters".to_string());
                }
                serde_json::from_str::<Value>(raw_args)
                    .map_err(|_| "Invalid tool parameters".to_string())?
            }
            Some(other) if other.is_object() => other.clone(),
            _ => return Err("Invalid tool parameters".to_string()),
        };
        return Ok((name, params));
    }

    let name = call
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| "Invalid tool parameters".to_string())?
        .to_string();
    let params = call
        .get("parameters")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    Ok((name, params))
}
