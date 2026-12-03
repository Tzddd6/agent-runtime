pub mod agent_hub;
mod agents;
mod budgets;
pub mod cerebrum;
mod checkpoint;
mod context;
pub mod delivery;
mod desktop;
pub mod engineering;
mod kernel;
pub mod library;
mod math;
mod model;
pub mod model_diagnostics;
pub mod model_host;
mod model_profiles;
pub mod process_lifetime;
mod public_network;
mod python_syntax;
pub mod runtime_database;
mod scheduler;
mod storage;
pub mod tau;

pub use agents::{AgentLease, AgentRegistry, AgentState, AgentStatus};
pub use checkpoint::Store;
pub use context::{ContextStats, ContextStore, MailRequest, Mailbox, Message};
pub use kernel::{KernelServices, PreparedModel, QueryRequest, is_isolated_tool};
pub use scheduler::{
    AdmissionTimeout, BatchReport, Execution, NodeReport, State, TaskAttempt, TaskError,
    WorkflowContexts, WorkflowOptions, WorkflowReport, execute, execute_controlled,
    execute_with_attempts, execute_with_contexts, execute_with_options,
};
pub use scheduler::{
    DispatchPool, SharedDispatch, SharedExecution, execute_shared, execute_shared_with_attempts,
    execute_shared_with_options,
};

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    pub pids: u64,
}

impl Resources {
    pub fn min(self, other: Self) -> Self {
        Self {
            cpu_milli: self.cpu_milli.min(other.cpu_milli),
            memory_bytes: self.memory_bytes.min(other.memory_bytes),
            pids: self.pids.min(other.pids),
        }
    }
    pub const CAPACITY: Self = Self {
        cpu_milli: 4000,
        memory_bytes: 1024 * 1024 * 1024,
        pids: 128,
    };
    pub const NODE: Self = Self {
        cpu_milli: 250,
        memory_bytes: 64 * 1024 * 1024,
        pids: 4,
    };

    pub fn fits(self, capacity: Self) -> bool {
        self.cpu_milli <= capacity.cpu_milli
            && self.memory_bytes <= capacity.memory_bytes
            && self.pids <= capacity.pids
    }

    fn fits_with_allocation(self, allocated: Self, capacity: Self) -> bool {
        allocated.fits(capacity) && self.fits(capacity.subtract(allocated))
    }

    fn add(self, rhs: Self) -> Self {
        Self {
            cpu_milli: self.cpu_milli + rhs.cpu_milli,
            memory_bytes: self.memory_bytes + rhs.memory_bytes,
            pids: self.pids + rhs.pids,
        }
    }

    fn subtract(self, rhs: Self) -> Self {
        Self {
            cpu_milli: self.cpu_milli - rhs.cpu_milli,
            memory_bytes: self.memory_bytes - rhs.memory_bytes,
            pids: self.pids - rhs.pids,
        }
    }

    fn share(self, capacity: Self) -> f64 {
        (self.cpu_milli as f64 / capacity.cpu_milli.max(1) as f64)
            .max(self.memory_bytes as f64 / capacity.memory_bytes.max(1) as f64)
            .max(self.pids as f64 / capacity.pids.max(1) as f64)
    }
}

fn default_resources() -> Resources {
    Resources::NODE
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    Fifo,
    Drf,
    #[default]
    CriticalPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Mock {
        response: Value,
    },
    TextStats {
        text: String,
    },
    Collect,
    Sleep {
        milliseconds: u64,
    },
    Fail {
        message: String,
    },
    Syscall {
        query_type: String,
        query_data: Value,
    },
    Callback {
        handler: String,
    },
    Task {
        operation: Box<Operation>,
        options: TaskOptions,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskOptions {
    pub spawn_tasks: Vec<Value>,
    pub authorize_agents: Vec<String>,
    pub evidence: Option<Value>,
    pub recover_after_interrupt: bool,
    pub explicit_query: bool,
    pub declarative: bool,
    pub callback_data: Option<Value>,
}

impl Operation {
    pub fn base(&self) -> &Self {
        match self {
            Self::Task { operation, .. } => operation.base(),
            _ => self,
        }
    }

    fn options(&self) -> Option<&TaskOptions> {
        match self {
            Self::Task { options, .. } => Some(options),
            _ => None,
        }
    }

    fn pre_declarative_operation(&self) -> &Self {
        if let Self::Task { operation, options } = self
            && *options
                == (TaskOptions {
                    declarative: true,
                    ..TaskOptions::default()
                })
        {
            return operation;
        }
        self
    }

    /// Stateful tools need the parent kernel's persistent store.
    pub fn requires_kernel_tool(&self) -> bool {
        matches!(self.base(), Self::Syscall { query_type, query_data } if query_type.eq_ignore_ascii_case("tool") && query_data["tool_calls"].as_array().is_some_and(|calls| calls.iter().any(|call| {
            call["name"].as_str().is_some_and(crate::kernel::is_bound_tool)
        })))
    }

    pub fn run(
        &self,
        dependencies: &BTreeMap<String, Value>,
    ) -> std::result::Result<Value, String> {
        match self {
            Self::Mock { response } => Ok(response.clone()),
            Self::TextStats { text } => Ok(json!({
                "chars": text.chars().count(),
                "words": text.split(|ch: char| ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch)).filter(|word| !word.is_empty()).count(),
                "lines": line_count(text),
            })),
            Self::Collect => Ok(json!(dependencies)),
            Self::Sleep { milliseconds } => {
                std::thread::sleep(Duration::from_millis(*milliseconds));
                Ok(Value::Null)
            }
            Self::Fail { message } => Err(message.clone()),
            Self::Syscall { .. } => Err("syscall requires a kernel service".into()),
            Self::Callback { .. } => {
                Err("callback requires the local Python workflow client".into())
            }
            Self::Task { operation, .. } => operation.run(dependencies),
        }
    }
}

fn line_count(text: &str) -> usize {
    let mut chars = text.chars().peekable();
    let mut lines = 0;
    let mut trailing_text = false;
    while let Some(ch) = chars.next() {
        let separator = matches!(
            ch,
            '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'
                ..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
        );
        if ch == '\r' && chars.peek() == Some(&'\n') {
            chars.next();
        }
        lines += usize::from(separator);
        trailing_text = !separator;
    }
    lines + usize::from(trailing_text)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Contract {
    pub non_empty: bool,
    #[serde(rename = "type")]
    pub kind: Option<ContractType>,
    pub required_keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractType {
    Dict,
}

impl Contract {
    fn validate(&self, output: &Value) -> std::result::Result<(), String> {
        let empty = output.is_null()
            || output.as_str().is_some_and(str::is_empty)
            || output.as_array().is_some_and(Vec::is_empty)
            || output.as_object().is_some_and(serde_json::Map::is_empty);
        if self.non_empty && empty {
            return Err("contract violation: result must be nonempty".into());
        }
        if self.kind.is_some() || !self.required_keys.is_empty() {
            let parsed;
            let output = if let Some(text) = output.as_str() {
                parsed = serde_json::from_str(text)
                    .map_err(|_| "contract violation: expected a JSON object")?;
                &parsed
            } else {
                output
            };
            let object = output
                .as_object()
                .ok_or("contract violation: expected a JSON object")?;
            for key in &self.required_keys {
                if object
                    .get(key)
                    .is_none_or(|value| value.is_null() || value.as_str() == Some(""))
                {
                    return Err(format!("contract violation: missing or empty key '{key}'"));
                }
            }
        }
        Ok(())
    }
}

fn replay_safe() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: String,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub estimate_ms: u64,
    #[serde(default = "default_resources")]
    pub resources: Resources,
    #[serde(default)]
    pub retries: u16,
    pub operation: Operation,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub contract: Contract,
    #[serde(default)]
    pub wire_into: Vec<String>,
    #[serde(default = "replay_safe")]
    pub replay_safe: bool,
    #[serde(default)]
    pub context_byte_budget: Option<usize>,
}

impl Node {
    fn from_submission(mut value: Value) -> Result<Self> {
        let Some(task) = value.as_object_mut() else {
            return Err("workflow task must be an object".into());
        };
        let mut option_fields = serde_json::Map::new();
        for name in [
            "spawn_tasks",
            "authorize_agents",
            "evidence",
            "recover_after_interrupt",
            "callback_data",
        ] {
            if let Some(value) = task.remove(name).filter(|value| !value.is_null()) {
                option_fields.insert(name.into(), value);
            }
        }
        if !task.contains_key("operation") {
            option_fields.insert("declarative".into(), json!(true));
            let explicit = task.remove("query").filter(|query| !query.is_null());
            let mut query_type = task.remove("query_type").unwrap_or_else(|| json!("llm"));
            let mut query_data = task
                .remove("query_data")
                .filter(|data| !data.is_null())
                .unwrap_or_else(|| json!({}));
            if let Some(Value::Object(mut query)) = explicit {
                query_type = query
                    .remove("query_class")
                    .ok_or("explicit query is missing query_class")?;
                query_data = Value::Object(query);
                option_fields.insert("explicit_query".into(), json!(true));
            } else if explicit.is_some() {
                return Err("explicit workflow query must be an object".into());
            }
            if !query_type.as_str().is_some_and(|kind| {
                ["llm", "tool", "memory", "storage"]
                    .iter()
                    .any(|name| kind.eq_ignore_ascii_case(name))
            }) {
                return Err("invalid workflow task query type".into());
            }
            if !query_data.is_object() {
                return Err("workflow task query data must be an object".into());
            }
            if task.contains_key("estimate_ms") || task.contains_key("retries") {
                return Err("use estimate_seconds and max_retries for a syscall task".into());
            }
            let estimate = task
                .remove("estimate_seconds")
                .map_or(Some(0.050), |value| value.as_f64())
                .filter(|value| (0.0..=300.0).contains(value))
                .ok_or("invalid workflow task estimate")?;
            task.insert(
                "estimate_ms".into(),
                json!((estimate * 1000.0).round() as u64),
            );
            if let Some(retries) = task.remove("max_retries") {
                task.insert("retries".into(), retries);
            }
            if let Some(id) = task.get("id").cloned() {
                task.entry("agent").or_insert(id);
            }
            if let Some(resources) = task
                .get_mut("resources")
                .filter(|resources| !resources.is_null())
            {
                let fields = resources
                    .as_object_mut()
                    .ok_or("workflow task resources must be an object")?;
                for (key, value) in [
                    ("cpu_milli", Resources::NODE.cpu_milli),
                    ("memory_bytes", Resources::NODE.memory_bytes),
                    ("pids", Resources::NODE.pids),
                ] {
                    fields.entry(key).or_insert_with(|| json!(value));
                }
            } else {
                task.remove("resources");
            }
            let operation =
                if let Some(handler) = task.remove("handler").filter(|value| !value.is_null()) {
                    if !handler
                        .as_str()
                        .is_some_and(|name| !name.is_empty() && name.len() <= 128)
                    {
                        return Err("invalid local callback identifier".into());
                    }
                    json!({"type":"callback","handler":handler})
                } else {
                    json!({"type":"syscall","query_type":query_type,"query_data":query_data})
                };
            task.insert("operation".into(), operation);
        }
        if !option_fields.is_empty() {
            let operation = task.remove("operation").expect("normalized task operation");
            let options: TaskOptions = serde_json::from_value(Value::Object(option_fields))?;
            task.insert(
                "operation".into(),
                json!({"type":"task","operation":operation,"options":options}),
            );
        }
        Ok(serde_json::from_value(value)?)
    }

    pub fn can_replay(&self) -> bool {
        self.replay_safe
            && !self.may_call_model_provider()
            && match self.operation.base() {
                Operation::Syscall {
                    query_type,
                    query_data,
                } => match query_type.to_ascii_lowercase().as_str() {
                    // A local model can still update access history when loading a user's memory.
                    "llm" => query_data["user_id"].as_str().is_none_or(str::is_empty),
                    "tool" => !query_data["tool_calls"].as_array().is_some_and(|calls| {
                        calls.iter().any(|call| {
                            matches!(
                                call["name"].as_str(),
                                Some(
                                    "file.write"
                                        | "artifact.write"
                                        | "memory.remember"
                                        | "memory.recall"
                                        | "memory.forget"
                                        | "litecua/click"
                                        | "litecua/type"
                                        | "litecua/hotkey"
                                        | "litecua/snapshot"
                                )
                            )
                        })
                    }),
                    "storage" => matches!(
                        query_data["operation_type"].as_str(),
                        None | Some("read" | "list" | "retrieve")
                    ),
                    // Memory lookups update access history used for ranking and eviction.
                    "memory" => false,
                    _ => false,
                },
                _ => true,
            }
    }

    pub(crate) fn may_call_model_provider(&self) -> bool {
        // An omitted model can resolve to a provider through automatic routing.
        // A resume can also run under a different routing policy.
        matches!(self.operation.base(), Operation::Syscall { query_type, query_data }
            if query_type.eq_ignore_ascii_case("llm")
                && query_data["model"].as_str() != Some("mock-aios-core"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    #[serde(alias = "workflow_id")]
    pub id: String,
    #[serde(default)]
    pub arrival_ms: u64,
    pub deadline_ms: Option<u64>,
    #[serde(alias = "tasks", deserialize_with = "deserialize_nodes")]
    pub nodes: Vec<Node>,
}

fn deserialize_nodes<'de, D: Deserializer<'de>>(
    input: D,
) -> std::result::Result<Vec<Node>, D::Error> {
    Vec::<Value>::deserialize(input)?
        .into_iter()
        .map(|node| Node::from_submission(node).map_err(de::Error::custom))
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub slots: usize,
    pub per_workflow: usize,
    pub resources: Resources,
    pub policy: Policy,
    pub aging_ms: u64,
    pub per_agent: usize,
    pub agent_resources: BTreeMap<String, Resources>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            slots: 4,
            per_workflow: 2,
            resources: Resources::CAPACITY,
            policy: Policy::CriticalPath,
            aging_ms: 350,
            per_agent: 4,
            agent_resources: BTreeMap::new(),
        }
    }
}

impl Config {
    pub fn resource_limit(&self, agent: Option<&str>) -> Resources {
        agent
            .and_then(|agent| self.agent_resources.get(agent))
            .copied()
            .unwrap_or(self.resources)
    }
}
