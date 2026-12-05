//! Zero-dependency MCP (2025-11-25) stdio JSON-RPC 2.0 server for `aiosd --mcp`.

use crate::sdk::Sdk;
use aios_web::Reply;
use serde_json::{json, Map, Value};
use std::io::{self, BufRead, Read, Write};

pub const PROTOCOL_VERSION: &str = "2025-11-25";
const MAX_FRAME_BYTES: u64 = 1024 * 1024;
const MAX_LOCAL_TEXT_BYTES: usize = 256 * 1024;

struct ToolDef {
    name: &'static str,
    description: &'static str,
    fields: &'static [(&'static str, &'static str, bool)],
}

const TOOLS: &[ToolDef] = &[
    ToolDef {
        name: "math.calculate",
        description: "Evaluate a bounded arithmetic expression in an isolated AIOS worker",
        fields: &[("expression", "string", true)],
    },
    ToolDef {
        name: "text.stats",
        description: "Count UTF-8 characters, words, and lines in an isolated AIOS worker",
        fields: &[("text", "string", true)],
    },
    ToolDef {
        name: "text.search",
        description: "Find lines matching a literal query string (bounded in-memory scan)",
        fields: &[("text", "string", true), ("query", "string", true)],
    },
    ToolDef {
        name: "json.validate",
        description: "Validate JSON syntax and report top-level type",
        fields: &[("text", "string", true)],
    },
    ToolDef {
        name: "python.syntax",
        description: "Check Python delimiter/string syntax structurally without executing code",
        fields: &[("source", "string", true)],
    },
];

impl ToolDef {
    fn schema(&self) -> Value {
        let mut props = Map::new();
        let mut required = Vec::new();
        for &(field, kind, req) in self.fields {
            props.insert(field.to_owned(), json!({ "type": kind }));
            if req {
                required.push(field);
            }
        }
        json!({
            "name": self.name,
            "description": self.description,
            "inputSchema": {
                "type": "object",
                "properties": props,
                "required": required,
                "additionalProperties": false,
            }
        })
    }

    fn arguments_valid(&self, args: &Value) -> bool {
        let Some(map) = args.as_object() else {
            return false;
        };
        if map
            .keys()
            .any(|k| !self.fields.iter().any(|(name, _, _)| name == k))
        {
            return false;
        }
        self.fields
            .iter()
            .all(|&(name, _, req)| match map.get(name) {
                None => !req,
                Some(v) => v.is_string(),
            })
    }
}

fn rpc_error(id: &Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

fn tool_result(payload: &Value, is_error: bool) -> Value {
    let text = payload
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": is_error,
    })
}

fn eval_text_search(args: &Value) -> Value {
    let text = args["text"].as_str().unwrap_or("");
    let query = args["query"].as_str().unwrap_or("");
    if text.len() > MAX_LOCAL_TEXT_BYTES || query.is_empty() || query.len() > 1024 {
        return tool_result(
            &json!("Invalid text.search input size or empty query"),
            true,
        );
    }
    let matches: Vec<Value> = text
        .lines()
        .enumerate()
        .filter(|(_, line)| line.contains(query))
        .take(200)
        .map(|(idx, line)| json!({ "line": idx + 1, "text": line }))
        .collect();
    let count = matches.len();
    tool_result(&json!({ "matches": matches, "count": count }), false)
}

fn eval_json_validate(args: &Value) -> Value {
    let text = args["text"].as_str().unwrap_or("");
    if text.len() > MAX_LOCAL_TEXT_BYTES {
        return tool_result(&json!("JSON input exceeds 256 KiB limit"), true);
    }
    match serde_json::from_str::<Value>(text) {
        Ok(val) => {
            let kind = match &val {
                Value::Null => "null",
                Value::Bool(_) => "boolean",
                Value::Number(_) => "number",
                Value::String(_) => "string",
                Value::Array(_) => "array",
                Value::Object(_) => "object",
            };
            tool_result(&json!({ "valid": true, "kind": kind }), false)
        }
        Err(err) => tool_result(&json!({ "valid": false, "error": err.to_string() }), true),
    }
}

fn eval_python_syntax(args: &Value) -> Value {
    let source = args["source"].as_str().unwrap_or("");
    if source.len() > MAX_LOCAL_TEXT_BYTES || source.trim().is_empty() {
        return tool_result(&json!("Python source empty or exceeds 256 KiB limit"), true);
    }
    let mut stack: Vec<char> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for ch in source.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_single {
            if ch == '\\' {
                escaped = true;
            } else if ch == '\'' || ch == '\n' {
                if ch == '\n' {
                    errors.push("unterminated single-quoted string".to_owned());
                }
                in_single = false;
            }
            continue;
        }
        if in_double {
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' || ch == '\n' {
                if ch == '\n' {
                    errors.push("unterminated double-quoted string".to_owned());
                }
                in_double = false;
            }
            continue;
        }
        match ch {
            '\'' => in_single = true,
            '"' => in_double = true,
            '(' | '[' | '{' => stack.push(ch),
            ')' | ']' | '}' => {
                let expected = match stack.pop() {
                    Some('(') => ')',
                    Some('[') => ']',
                    Some('{') => '}',
                    _ => {
                        errors.push(format!("unexpected closing delimiter '{ch}'"));
                        continue;
                    }
                };
                if expected != ch {
                    errors.push(format!("mismatched closing delimiter '{ch}'"));
                }
            }
            _ => {}
        }
    }
    if in_single || in_double {
        errors.push("unterminated string literal at EOF".to_owned());
    }
    if !stack.is_empty() {
        errors.push("unclosed delimiter at EOF".to_owned());
    }
    let valid = errors.is_empty();
    let lines = source.lines().count();
    tool_result(
        &json!({ "valid": valid, "lines": lines, "errors": errors }),
        !valid,
    )
}

fn dispatch_request<F>(request: &Value, mut query_sdk: F) -> Option<Value>
where
    F: FnMut(Value) -> Reply,
{
    let method = request["method"].as_str();
    if request["jsonrpc"] != "2.0" || method.is_none() {
        return Some(rpc_error(&Value::Null, -32600, "Invalid Request"));
    }
    let id = request.get("id")?;
    let params = &request["params"];
    let result = match method {
        Some("initialize") => {
            let negotiated = params["protocolVersion"]
                .as_str()
                .filter(|v| {
                    matches!(
                        *v,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | PROTOCOL_VERSION
                    )
                })
                .unwrap_or(PROTOCOL_VERSION);
            json!({
                "protocolVersion": negotiated,
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "aiosd-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                }
            })
        }
        Some("ping") => json!({}),
        Some("tools/list") => json!({
            "tools": TOOLS.iter().map(ToolDef::schema).collect::<Vec<_>>()
        }),
        Some("tools/call") => {
            let Some(tool) = TOOLS.iter().find(|t| params["name"] == t.name) else {
                return Some(rpc_error(id, -32602, "Unknown tool"));
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !tool.arguments_valid(&args) {
                tool_result(&json!("Invalid tool arguments"), true)
            } else {
                match tool.name {
                    "text.search" => eval_text_search(&args),
                    "json.validate" => eval_json_validate(&args),
                    "python.syntax" => eval_python_syntax(&args),
                    "math.calculate" | "text.stats" => {
                        let reply = query_sdk(json!({
                            "agent_name": "mcp_client",
                            "query_type": "tool",
                            "query_data": {
                                "tool_calls": [{ "name": tool.name, "parameters": args }]
                            }
                        }));
                        let parsed = serde_json::from_slice::<Value>(reply.body_bytes())
                            .unwrap_or_else(|_| json!({ "error": "Invalid SDK reply" }));
                        if reply.status_code() == 200 && parsed["response"]["error"].is_null() {
                            tool_result(&parsed["response"]["response_message"], false)
                        } else {
                            let err = parsed["response"]["error"]
                                .as_str()
                                .or_else(|| parsed["error"].as_str())
                                .unwrap_or("Tool call failed");
                            tool_result(&json!(err), true)
                        }
                    }
                    _ => tool_result(&json!("Unsupported tool"), true),
                }
            }
        }
        _ => return Some(rpc_error(id, -32601, "Method not found")),
    };
    Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

pub fn serve_io<R: BufRead, W: Write, F>(
    mut reader: R,
    mut writer: W,
    mut query_sdk: F,
) -> io::Result<()>
where
    F: FnMut(Value) -> Reply,
{
    loop {
        let mut frame = Vec::new();
        if reader
            .by_ref()
            .take(MAX_FRAME_BYTES + 1)
            .read_until(b'\n', &mut frame)?
            == 0
        {
            break;
        }
        if frame.len() as u64 > MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "MCP JSON-RPC frame exceeds 1 MiB limit",
            ));
        }
        if frame.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let response = match serde_json::from_slice::<Value>(&frame) {
            Ok(req) => dispatch_request(&req, &mut query_sdk),
            Err(_) => Some(rpc_error(&Value::Null, -32700, "Parse error")),
        };
        if let Some(resp) = response {
            writeln!(writer, "{resp}")?;
            writer.flush()?;
        }
    }
    Ok(())
}

pub fn serve_stdio(sdk: &Sdk) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    serve_io(stdin.lock(), stdout.lock(), |query| sdk.query(query))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn run_lines(input: &str) -> Vec<Value> {
        let mut output = Vec::new();
        serve_io(Cursor::new(input.as_bytes()), &mut output, |req| {
            let name = req["query_data"]["tool_calls"][0]["name"]
                .as_str()
                .unwrap_or_default();
            if name == "math.calculate" {
                Reply::json(
                    200,
                    json!({ "response": { "response_message": { "result": 42 }, "error": Value::Null } }),
                )
            } else {
                Reply::json(
                    200,
                    json!({ "response": { "response_message": { "chars": 5 }, "error": Value::Null } }),
                )
            }
        })
        .unwrap();
        String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn mcp_stdio_lifecycle_tools_and_errors() {
        let script = [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"ping"}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/list"}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"math.calculate","arguments":{"expression":"6*7"}}}),
            json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"json.validate","arguments":{"text":"{\"a\":1}"}}}),
            json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"python.syntax","arguments":{"source":"def f(x):\n    return x\n"}}}),
            json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"text.search","arguments":{"text":"alpha\nbeta\n","query":"beta"}}}),
            json!({"jsonrpc":"2.0","id":8,"method":"unknown/method"}),
        ]
        .into_iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("\n")
            + "\n";

        let resps = run_lines(&script);
        // notifications/initialized must emit no frame -> 8 responses
        assert_eq!(resps.len(), 8);
        assert_eq!(resps[0]["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(resps[1]["result"], json!({}));
        assert_eq!(resps[2]["result"]["tools"].as_array().unwrap().len(), 5);
        assert_eq!(resps[3]["result"]["isError"], false);
        assert!(resps[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("42"));
        assert_eq!(resps[4]["result"]["isError"], false);
        assert!(resps[4]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\"valid\":true"));
        assert_eq!(resps[5]["result"]["isError"], false);
        assert_eq!(resps[6]["result"]["isError"], false);
        assert!(resps[6]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("\"count\":1"));
        assert_eq!(resps[7]["error"]["code"], -32601);
    }
}
