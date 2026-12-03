use rust_runtime::{KernelServices, QueryRequest, Result};
use serde_json::{Map, Value, json};
use std::io::{BufRead, Read, Write};

const PROTOCOL: &str = "2025-11-25";
const MAX_FRAME: u64 = 1024 * 1024;
const TOOLS: &[Tool] = &[
    Tool {
        name: "math.calculate",
        description: "Evaluate an arithmetic expression",
        fields: &[("expression", "string", true)],
    },
    Tool {
        name: "text.stats",
        description: "Count characters, words, and lines",
        fields: &[("text", "string", true)],
    },
    Tool {
        name: "text.search",
        description: "Find lines containing a literal string",
        fields: &[("text", "string", true), ("query", "string", true)],
    },
    Tool {
        name: "json.validate",
        description: "Validate JSON syntax",
        fields: &[("text", "string", true)],
    },
    Tool {
        name: "csv.profile",
        description: "Count CSV rows, columns, and missing cells",
        fields: &[("text", "string", true)],
    },
    Tool {
        name: "csv.aggregate",
        description: "Sum a CSV column using decimal arithmetic",
        fields: &[("text", "string", true), ("column", "string", true)],
    },
    Tool {
        name: "python.syntax",
        description: "Analyze Python syntax without execution",
        fields: &[("source", "string", true)],
    },
    Tool {
        name: "library.search",
        description: "Search local technical references",
        fields: &[("query", "string", true), ("limit", "integer", false)],
    },
    Tool {
        name: "library.read",
        description: "Read a local technical reference",
        fields: &[("id", "string", true)],
    },
    Tool {
        name: "clock/now",
        description: "Read the current UTC time",
        fields: &[],
    },
    Tool {
        name: "system/info",
        description: "Read basic runtime metadata",
        fields: &[],
    },
    Tool {
        name: "litecua/observe",
        description: "Read the simulated desktop state",
        fields: &[],
    },
    Tool {
        name: "litecua/click",
        description: "Focus a simulated desktop element",
        fields: &[
            ("element_id", "string", false),
            ("x", "integer", false),
            ("y", "integer", false),
            ("button", "string", false),
        ],
    },
    Tool {
        name: "litecua/type",
        description: "Type text into the simulated desktop",
        fields: &[
            ("text", "string", true),
            ("element_id", "string", false),
            ("append", "boolean", false),
        ],
    },
    Tool {
        name: "litecua/hotkey",
        description: "Record a simulated desktop key combination",
        fields: &[("keys", "array", true)],
    },
    Tool {
        name: "litecua/snapshot",
        description: "Save or restore a simulated desktop state",
        fields: &[("action", "string", false), ("name", "string", false)],
    },
];

struct Tool {
    name: &'static str,
    description: &'static str,
    fields: &'static [(&'static str, &'static str, bool)],
}

impl Tool {
    fn exposed_name(&self) -> String {
        self.name.replace('/', ".")
    }

    fn schema(&self) -> Value {
        let properties: Map<_, _> = self
            .fields
            .iter()
            .map(|(name, kind, _)| {
                let mut schema = json!({"type":kind});
                if *kind == "array" {
                    schema["items"] = json!({"type":"string"});
                }
                (name.to_string(), schema)
            })
            .collect();
        let required: Vec<_> = self
            .fields
            .iter()
            .filter_map(|(name, _, required)| required.then_some(*name))
            .collect();
        json!({"name":self.exposed_name(),"description":self.description,"inputSchema":{
            "type":"object","properties":properties,"required":required,"additionalProperties":false}})
    }

    fn arguments_valid(&self, arguments: &Value) -> bool {
        let Some(arguments) = arguments.as_object() else {
            return false;
        };
        if arguments
            .keys()
            .any(|key| !self.fields.iter().any(|(name, _, _)| name == key))
        {
            return false;
        }
        self.fields
            .iter()
            .all(|(name, kind, required)| match arguments.get(*name) {
                None => !required,
                Some(value) => match *kind {
                    "integer" => value.as_i64().is_some(),
                    "boolean" => value.is_boolean(),
                    "array" => value
                        .as_array()
                        .is_some_and(|items| items.iter().all(Value::is_string)),
                    _ => value.is_string(),
                },
            })
    }
}

fn failure(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn tool_result(result: &Value, is_error: bool) -> Value {
    json!({"content":[{"type":"text","text":result.as_str().map(str::to_owned).unwrap_or_else(|| result.to_string())}],
        "isError":is_error})
}

fn dispatch(kernel: &mut KernelServices, request: &Value) -> Option<Value> {
    let id = &request["id"];
    let method = request["method"].as_str();
    if request.is_object() && request.get("jsonrpc").is_none() {
        return (method == Some("ping")).then(|| json!({"status":"ok","server":"aios-mcp"}));
    }
    if request["jsonrpc"] != "2.0" || method.is_none() {
        return Some(failure(&Value::Null, -32600, "Invalid Request"));
    }
    request.get("id")?;
    let params = &request["params"];
    let result = match method {
        Some("initialize") => {
            let version = params["protocolVersion"]
                .as_str()
                .filter(|version| {
                    matches!(
                        *version,
                        "2024-11-05" | "2025-03-26" | "2025-06-18" | PROTOCOL
                    )
                })
                .unwrap_or(PROTOCOL);
            json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"aios-mcp","version":env!("CARGO_PKG_VERSION")}})
        }
        Some("ping") => json!({}),
        Some("tools/list") => json!({"tools":TOOLS.iter().map(Tool::schema).collect::<Vec<_>>()}),
        Some("tools/call") => {
            let Some(tool) = TOOLS
                .iter()
                .find(|tool| params["name"] == tool.exposed_name())
            else {
                return Some(failure(id, -32602, "Unknown tool"));
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !tool.arguments_valid(&args) {
                tool_result(&json!("Invalid tool arguments"), true)
            } else {
                let result = kernel.query(QueryRequest {
                    agent_name: Some("mcp".into()),
                    query_type: "tool".into(),
                    user_id: None,
                    query_data: json!({"tool_calls":[{"name":tool.name,"parameters":args}]}),
                });
                let response = &result["response"];
                if response["error"].is_null() {
                    tool_result(&response["response_message"], false)
                } else {
                    tool_result(&response["error"], true)
                }
            }
        }
        _ => return Some(failure(id, -32601, "Method not found")),
    };
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

pub fn serve() -> Result<()> {
    let mut kernel = KernelServices::open(None)?;
    let mut input = std::io::stdin().lock();
    let mut output = std::io::stdout().lock();
    loop {
        let mut frame = Vec::new();
        if input
            .by_ref()
            .take(MAX_FRAME + 1)
            .read_until(b'\n', &mut frame)?
            == 0
        {
            break;
        }
        if frame.len() as u64 > MAX_FRAME {
            return Err("MCP frame exceeds limit".into());
        }
        if frame.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let response = match serde_json::from_slice::<Value>(&frame) {
            Ok(request) => dispatch(&mut kernel, &request),
            Err(_) => Some(failure(&Value::Null, -32700, "Parse error")),
        };
        if let Some(response) = response {
            writeln!(output, "{response}")?;
            output.flush()?;
        }
    }
    Ok(())
}
