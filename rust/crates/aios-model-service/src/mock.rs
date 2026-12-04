//! Deterministic `mock-aios-core` execution path.

use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static TOOL_CALL_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_tool_call_id() -> String {
    let seq = TOOL_CALL_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mixed = (nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15)) & 0xFFFF_FFFF_FFFF;
    format!("call_{mixed:012x}")
}

fn stringify_content(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

pub async fn run_mock(query: &Value, model_name: &str, per_token_delay_secs: f64,
                      sink: Option<&tokio::sync::mpsc::Sender<String>>) -> Value {
    let action_type = query
        .get("action_type")
        .and_then(Value::as_str)
        .unwrap_or("chat");
    let tools = query.get("tools").and_then(Value::as_array);

    if action_type == "tool_use" {
        if let Some(tools_arr) = tools.filter(|arr| !arr.is_empty()) {
            let first = &tools_arr[0];
            let tc_name = first
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .or_else(|| first.get("name").and_then(Value::as_str))
                .unwrap_or("unknown_tool");
            return json!({
                "response_message": "",
                "tool_calls": [{
                    "id": next_tool_call_id(),
                    "name": tc_name,
                    "parameters": {},
                }],
                "finished": true,
                "error": Value::Null,
                "status_code": 200,
                "usage": {},
            });
        }
    }

    let mut last_user = String::new();
    let mut sys_count = 0usize;
    if let Some(messages) = query.get("messages").and_then(Value::as_array) {
        for msg in messages {
            match msg.get("role").and_then(Value::as_str) {
                Some("user") => last_user = stringify_content(msg.get("content")),
                Some("system") => sys_count += 1,
                _ => {}
            }
        }
    }

    let context_tag = if sys_count > 0 {
        format!(" [ctx:{sys_count}]")
    } else {
        String::new()
    };
    let reply = format!("[{model_name}]{context_tag} Processed: {last_user}");

    let max_new_tokens = query
        .get("max_new_tokens")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(1024);

    let mut tokens: Vec<String> = match query.get("mock_fixture_reply").and_then(Value::as_str) {
        Some(text) => vec![text.to_owned()],
        None => reply.split_inclusive(' ').map(str::to_owned).collect(),
    };
    if query.get("mock_fixture_reply").is_none() && reply.ends_with(' ') {
        // Keep the final empty token from the Python mock's split(" ").
        tokens.push(String::new());
    }
    tokens.truncate(max_new_tokens);

    let delay = (per_token_delay_secs > 0.0 && per_token_delay_secs.is_finite())
        .then(|| Duration::from_secs_f64(per_token_delay_secs.min(60.0)));
    for token in &tokens {
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(sink) = sink {
            if !token.is_empty() && sink.send(token.clone()).await.is_err() {
                break;
            }
        }
    }

    let total_tokens = tokens.len();
    let joined = tokens.concat();
    json!({
        "response_message": joined,
        "tool_calls": Value::Null,
        "finished": true,
        "error": Value::Null,
        "status_code": 200,
        "usage": { "total_tokens": total_tokens },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_generates_context_and_truncates_tokens() {
        let q = json!({
            "messages": [
                {"role": "system", "content": "sys1"},
                {"role": "system", "content": "sys2"},
                {"role": "user", "content": "hello world"}
            ],
            "max_new_tokens": 3,
        });
        let resp = run_mock(&q, "mock-aios-core", 0.0, None).await;
        assert_eq!(resp["status_code"], 200);
        assert_eq!(resp["finished"], true);
        assert_eq!(resp["usage"]["total_tokens"], 3);
        assert_eq!(
            resp["response_message"],
            "[mock-aios-core] [ctx:2] Processed: "
        );
    }

    #[tokio::test]
    async fn mock_tool_use_returns_synthetic_tool_call() {
        let q = json!({
            "action_type": "tool_use",
            "tools": [{"type": "function", "function": {"name": "math.calculate"}}],
            "messages": [{"role": "user", "content": "6*7"}],
        });
        let resp = run_mock(&q, "mock-aios-core", 0.0, None).await;
        assert_eq!(resp["status_code"], 200);
        assert_eq!(resp["response_message"], "");
        assert_eq!(resp["tool_calls"][0]["name"], "math.calculate");
        assert!(resp["tool_calls"][0]["id"]
            .as_str()
            .unwrap()
            .starts_with("call_"));
    }
}
