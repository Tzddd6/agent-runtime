use crate::{AgentLease, AgentRegistry, ContextStore, Mailbox, Node, Operation, Resources, Result};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Deserialize, Serialize)]
pub struct QueryRequest {
    #[serde(default)]
    pub agent_name: Option<String>,
    pub query_type: String,
    #[serde(default)]
    pub query_data: Value,
    #[serde(default)]
    pub user_id: Option<String>,
}

impl QueryRequest {
    pub fn explicit_user(&self) -> Option<&str> {
        self.query_data["user_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .or_else(|| self.user_id.as_deref().filter(|id| !id.is_empty()))
    }

    pub fn effective_user(&self) -> &str {
        self.explicit_user()
            .or_else(|| {
                self.query_type
                    .eq_ignore_ascii_case("memory")
                    .then(|| text(&self.query_data["params"], &["user_id"]))
                    .filter(|id| !id.is_empty())
            })
            .unwrap_or("default")
    }
}

pub struct KernelServices {
    db: Connection,
    syscall_id: u64,
    history: VecDeque<Value>,
    agents: Option<AgentRegistry>,
    memory_limit: usize,
    eviction_k: usize,
    desktop: crate::desktop::Desktop,
    profiles: crate::model_profiles::Profiles,
    model_host: Option<Arc<crate::model_host::ModelHost>>,
    active_models: Arc<AtomicUsize>,
    contexts: Option<Arc<Mutex<ContextStore>>>,
    workflow_contexts: Option<Arc<Mutex<ContextStore>>>,
    mailbox: Option<Arc<Mutex<Mailbox>>>,
    budgets: crate::budgets::ModelBudgets,
}

pub struct PreparedModel {
    id: u64,
    started: f64,
    agent: String,
    data: Value,
    profile: Option<crate::model_profiles::Profile>,
    host: Option<Arc<crate::model_host::ModelHost>>,
    active: Arc<AtomicUsize>,
    _lease: Option<AgentLease>,
}

impl PreparedModel {
    pub fn execute(&self, observer: &mut dyn FnMut(Value)) -> Value {
        match &self.host {
            Some(host) => host.complete(&self.data, observer),
            None => {
                crate::model::complete_with_observer(&self.data, self.profile.as_ref(), observer)
            }
        }
    }

    pub fn finish(self, kernel: &mut KernelServices, response: Value) -> Value {
        kernel.record_model_usage(&self.agent, &self.data, &response);
        kernel.record_syscall(self.id, &self.agent, "llm", self.started, response)
    }
}

impl Drop for PreparedModel {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

const TOOLS: &[&str] = &[
    "text.stats",
    "text.search",
    "json.validate",
    "csv.profile",
    "csv.aggregate",
    "project.inspect",
    "library.search",
    "library.read",
    "clock.now",
    "tools.discover",
    "math.calculate",
    "math/calculate",
    "text.diff",
    "python.syntax",
    "project.test",
    "project.patch_check",
    "project.verify_group",
    "project.apply_edits",
    "file.read",
    "file.write",
    "file.list",
    "artifact.write",
    "memory.remember",
    "memory.recall",
    "memory.forget",
    "litecua/observe",
    "litecua/click",
    "litecua/type",
    "litecua/hotkey",
    "litecua/snapshot",
    "runtime.load",
    "web.fetch",
    "context.read",
    "runtime.observe",
    "clock/now",
    "text/stats",
    "system/info",
];

fn tool_descriptions() -> &'static [Value] {
    static DESCRIPTIONS: std::sync::LazyLock<Vec<Value>> = std::sync::LazyLock::new(|| {
        serde_json::from_str(include_str!("../assets/tool-descriptions.json"))
            .expect("embedded tool descriptions are valid JSON")
    });
    &DESCRIPTIONS
}

pub(crate) fn error(status: u16, message: &str) -> Value {
    json!({"status_code": status, "error": message, "response_message": null,
           "finished": true, "metadata": {}})
}

pub(crate) fn success(result: Value) -> Value {
    json!({"status_code": 200, "error": null, "response_message": result,
           "finished": true, "metadata": {}})
}

pub(crate) fn text<'a>(data: &'a Value, keys: &[&str]) -> &'a str {
    keys.iter()
        .filter_map(|key| data.get(key).and_then(Value::as_str))
        .find(|value| !value.is_empty())
        .unwrap_or("")
}

pub(crate) fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

impl KernelServices {
    pub fn capabilities() -> Value {
        let plugins = tool_descriptions()
            .iter()
            .filter_map(|item| {
                let id = item["id"]
                    .as_str()
                    .filter(|id| *id != "project.apply_edits" && TOOLS.contains(id))?;
                let permission = match id {
                    "file.write" | "artifact.write" | "project.patch_check" => "workspace_write",
                    "web.fetch" => "public_network",
                    _ => "bounded_read_or_compute",
                };
                Some(json!({"id":id,"description":item["description"],"permissions":[permission]}))
            })
            .collect::<Vec<_>>();
        let skills: Value = serde_json::from_str(include_str!("../assets/runtime-skills.json"))
            .expect("embedded runtime skills are valid JSON");
        json!({"plugins":plugins,"skills":skills})
    }
    pub fn take_syscall_record(&mut self, id: u64) -> Option<Value> {
        let index = self
            .history
            .iter()
            .position(|record| record["syscall_id"] == id)?;
        self.history.remove(index)
    }

    pub fn append_syscall_record(&mut self, record: Value) {
        if self.history.len() >= 500 {
            self.history.pop_front();
        }
        self.history.push_back(record);
    }

    pub fn open(directory: Option<&Path>) -> Result<Self> {
        Self::open_impl(directory, None)
    }

    pub fn import_workspace(&mut self, source: &Path) -> Result<(usize, u64)> {
        crate::storage::workspace(&mut self.db, source)
    }

    pub fn open_with_model_host(
        directory: Option<&Path>,
        host: Arc<crate::model_host::ModelHost>,
    ) -> Result<Self> {
        Self::open_impl(directory, Some(host))
    }

    fn open_impl(
        directory: Option<&Path>,
        model_host: Option<Arc<crate::model_host::ModelHost>>,
    ) -> Result<Self> {
        let db = if let Some(directory) = directory {
            std::fs::create_dir_all(directory)?;
            Connection::open(directory.join("kernel.sqlite3"))?
        } else {
            Connection::open_in_memory()?
        };
        db.execute_batch(
            "PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS notes(
                 id INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT, agent TEXT,
                 content TEXT, metadata TEXT, keywords TEXT, tags TEXT, shared INTEGER
             );
             CREATE TABLE IF NOT EXISTS files(
                 path TEXT, revision INTEGER, content TEXT, PRIMARY KEY(path, revision)
             );
             CREATE TABLE IF NOT EXISTS memory_users(user_id TEXT PRIMARY KEY, seen_at REAL NOT NULL);
             INSERT OR IGNORE INTO memory_users SELECT user_id, MAX(id) FROM notes
                WHERE user_id IS NOT NULL GROUP BY user_id;
             CREATE TABLE IF NOT EXISTS directories(path TEXT PRIMARY KEY);
             CREATE TABLE IF NOT EXISTS shares(token TEXT PRIMARY KEY, path TEXT NOT NULL, metadata TEXT NOT NULL);
             CREATE INDEX IF NOT EXISTS shares_path ON shares(path);",
        )?;
        for (column, declaration) in [
            ("links", "TEXT NOT NULL DEFAULT '[]'"),
            ("context_summary", "TEXT NOT NULL DEFAULT ''"),
            ("evolution_count", "INTEGER NOT NULL DEFAULT 0"),
            ("created_at", "REAL NOT NULL DEFAULT 0"),
            ("updated_at", "REAL NOT NULL DEFAULT 0"),
            ("access_history", "TEXT NOT NULL DEFAULT '[]'"),
        ] {
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('notes') WHERE name=?)",
                [column],
                |r| r.get(0),
            )?;
            if !exists {
                db.execute_batch(&format!(
                    "ALTER TABLE notes ADD COLUMN {column} {declaration}"
                ))?;
            }
        }
        Ok(Self {
            db,
            syscall_id: 0,
            history: VecDeque::new(),
            agents: None,
            memory_limit: std::env::var("AIOS_MEMORY_LIMIT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(104_857_600),
            eviction_k: std::env::var("AIOS_MEMORY_EVICTION_K")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(2)
                .max(1),
            desktop: crate::desktop::Desktop::default(),
            profiles: if model_host.is_some() {
                crate::model_profiles::Profiles::default()
            } else {
                crate::model_profiles::Profiles::from_environment()
            },
            model_host,
            active_models: Arc::default(),
            contexts: None,
            workflow_contexts: None,
            mailbox: None,
            budgets: crate::budgets::ModelBudgets::default(),
        })
    }

    pub fn set_agent_registry(&mut self, agents: AgentRegistry) {
        self.agents = Some(agents);
    }

    pub fn set_context_store(
        &mut self,
        contexts: Arc<Mutex<ContextStore>>,
        mailbox: Arc<Mutex<Mailbox>>,
    ) {
        self.contexts = Some(contexts);
        self.mailbox = Some(mailbox);
    }

    pub fn set_workflow_context_store(&mut self, contexts: Arc<Mutex<ContextStore>>) {
        self.workflow_contexts = Some(contexts);
    }

    pub fn begin_agent(&self, name: &str) -> std::result::Result<Option<AgentLease>, &'static str> {
        self.begin_agent_with_resources(name, Resources::default())
    }

    pub fn begin_query_agent(
        &self,
        name: &str,
        data: &Value,
    ) -> std::result::Result<Option<AgentLease>, &'static str> {
        let mut resources = Resources::default();
        if self.agents.as_ref().and_then(|agents| agents.app_resource_limit(name)).is_some() {
            resources = Resources::NODE;
            if let Some(size) = data.get("resources").filter(|size| !size.is_null()) {
                let mut fields = json!(resources);
                fields.as_object_mut().expect("resource fields").extend(
                    size.as_object().ok_or("invalid Agent resources")?.clone(),
                );
                resources = serde_json::from_value(fields).map_err(|_| "invalid Agent resources")?;
            }
        }
        self.begin_agent_with_resources(name, resources)
    }

    fn begin_agent_with_resources(
        &self,
        name: &str,
        resources: Resources,
    ) -> std::result::Result<Option<AgentLease>, &'static str> {
        if name.is_empty() || name.len() > 128 {
            return Err("invalid agent name");
        }
        match &self.agents {
            Some(agents) => {
                agents.register(name);
                agents
                    .try_start_with_resources(name, resources)
                    .map(Some)
                    .ok_or("agent is paused, terminated, or over its resource quota")
            }
            None => Ok(None),
        }
    }

    pub fn status(&self) -> Value {
        let cgroup = std::env::var_os("AIOS_CGROUP_ROOT")
            .and_then(|root| {
                std::fs::read_to_string(Path::new(&root).join("cgroup.subtree_control")).ok()
            })
            .is_some_and(|controls| {
                ["cpu", "memory", "pids"]
                    .iter()
                    .all(|name| controls.split_whitespace().any(|control| control == *name))
            });
        json!({"kernel": "AIOS-Rust", "active": true, "total_syscalls": self.syscall_id,"model_budget":self.budgets.snapshot(),
        "model_service":self.model_host.as_ref().map(|host| json!({"pid":host.pid(),"transport":"private_pipes","credential_storage":"child_memory"})),
        "components": {
            "llm": ["mock-aios-core"], "memory_provider": "sqlite", "memory_limit_bytes":self.memory_limit,
            "storage_filesystem": "versioned_sqlite", "tools": TOOLS, "cgroup_v2_enabled": cgroup
        }})
    }

    pub fn desktop_state(&self) -> Value {
        self.desktop.observe()
    }

    pub fn discard_idle_job_agent(&mut self, agent: &str) {
        if self.agents.as_ref().is_some_and(|agents| agents.discard_idle(agent)) {
            self.budgets.discard_agent(agent);
        }
    }

    pub fn register_model_budget(&mut self, agent: &str, calls: u64, tokens: u64) {
        self.budgets.register(agent, calls, tokens);
    }

    pub fn register_agent_app(
        &mut self,
        app: &str,
        quota: &crate::agent_hub::ResourceQuota,
    ) -> std::result::Result<(), &'static str> {
        if app.is_empty() || app.len() > 128 || quota.max_concurrent == 0 {
            return Err("invalid Agent app limits");
        }
        let agents = self.agents.get_or_insert_with(AgentRegistry::default);
        agents.register(app);
        agents.set_app_limits(app, quota.resources.min(Resources::CAPACITY), quota.max_concurrent)?;
        self.budgets.restrict(app, quota.max_model_calls, quota.max_tokens);
        Ok(())
    }

    pub fn agent_status(&self, name: &str) -> Option<Value> {
        let mut status = json!(self.agents.as_ref()?.snapshot().remove(name)?);
        if let Some(budget) = self.budgets.snapshot()["agents"][name].as_object() {
            status.as_object_mut()?.extend(budget.clone());
        }
        Some(status)
    }

    fn reserve_model(&mut self, agent: &str, data: &Value) -> std::result::Result<(), Value> {
        let tokens = data
            .get("max_new_tokens")
            .map_or(Some(1024), Value::as_u64)
            .filter(|tokens| *tokens > 0)
            .ok_or_else(|| error(400, "max_new_tokens must be a positive integer"))?;
        self.budgets.reserve(agent, tokens).map_err(|scope| {
            let mut response = error(429, "model budget exhausted");
            response["error_code"] = json!(scope);
            response
        })
    }

    fn record_model_usage(&mut self, agent: &str, data: &Value, response: &Value) {
        let usage = &response["usage"];
        let input = usage["prompt_tokens"]
            .as_u64()
            .or_else(|| usage["input_tokens"].as_u64())
            .unwrap_or_else(|| (data["messages"].to_string().chars().count() as u64 / 4).max(1));
        let output = usage["completion_tokens"]
            .as_u64()
            .or_else(|| usage["output_tokens"].as_u64())
            .or_else(|| usage["total_tokens"].as_u64())
            .unwrap_or_else(|| {
                (response["response_message"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .count() as u64
                    / 4)
                .max(1)
            });
        self.budgets.update_actual(agent, input, output);
    }

    pub fn chat_model_name(&self) -> Option<String> {
        if self.model_host.is_some() {
            let status = self.model_profile_status();
            return (status["configured"] == true)
                .then(|| status["model"].as_str().map(str::to_owned))
                .flatten();
        }
        self.profiles
            .selected()
            .map(|profile| profile.model.clone())
    }

    pub fn model_profile_status(&self) -> Value {
        if let Some(host) = &self.model_host {
            return host.request("status",&Value::Null,&mut |_| {})
                .unwrap_or_else(|_| json!({"configured":false,"model":"unavailable","profiles_supported":true,"service_available":false}));
        }
        let mut status = self.profiles.status();
        status["busy"] = json!(self.active_models.load(Ordering::Relaxed));
        status
    }

    pub fn model_profiles(&self) -> Value {
        if let Some(host) = &self.model_host {
            return host
                .request("listing", &Value::Null, &mut |_| {})
                .unwrap_or_else(|_| json!({"profiles":[],"service_available":false}));
        }
        self.profiles.listing()
    }

    pub fn memory_count(&self, user: &str) -> Result<usize> {
        Ok(self
            .db
            .query_row("SELECT count(*) FROM notes WHERE user_id=?", [user], |r| {
                r.get(0)
            })?)
    }

    pub fn memory_notes(&self, user: &str) -> Result<Vec<Value>> {
        let mut statement = self.db.prepare(&format!(
            "{NOTE_SELECT} WHERE user_id=? ORDER BY updated_at DESC,id"
        ))?;
        let notes = statement.query_map([user], note_row)?;
        notes
            .map(|note| {
                let mut note = note?;
                note.as_object_mut()
                    .expect("note object")
                    .remove("access_history");
                Ok(note)
            })
            .collect()
    }

    pub fn sdk_memory(&mut self, request: &Value) -> Result<Value> {
        let action = request["operation"].as_str().unwrap_or_default();
        let user = request["user_id"].as_str();
        match action {
            "users" => {
                let mut statement = self.db.prepare(
                    "SELECT user_id FROM memory_users ORDER BY seen_at DESC, user_id",
                )?;
                let users = statement.query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(json!(users))
            }
            "list" => {
                let mut statement = self.db.prepare(&format!(
                    "{NOTE_SELECT} WHERE (?1 IS NULL OR user_id=?1) ORDER BY updated_at DESC, id"
                ))?;
                let notes = statement.query_map([user], note_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(json!(notes))
            }
            "search" => {
                let db = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let notes = search_notes(
                    &db, user, request["agent_id"].as_str(), request, self.eviction_k,
                )?;
                db.commit()?;
                Ok(json!(notes))
            }
            "inspect" | "get_memory" | "update_memory" | "remove_memory" => {
                let id = request["memory_id"].as_str().unwrap_or_default();
                let numeric = parse_memory_id(id);
                let sql = format!("{NOTE_SELECT} WHERE id=?");
                let note = self.db.query_row(&sql, [numeric], note_row).optional()?;
                let Some(note) = note else {
                    return Ok(Value::Null);
                };
                if action == "inspect" {
                    return Ok(note);
                }
                let user = note["user_id"].as_str().ok_or("invalid note owner")?;
                let agent = note["agent_id"].as_str().ok_or("invalid note agent")?;
                let response = self.memory(&json!({"operation_type":action, "params":{
                    "memory_id":id, "content":request["content"],
                }}), user, agent)?;
                if let Some(detail) = response["error"].as_str() {
                    return Err(detail.to_owned().into());
                }
                if action == "remove_memory" {
                    return Ok(json!(true));
                }
                Ok(self.db.query_row(&sql, [numeric], note_row)?)
            }
            _ => Err("unknown memory operation".into()),
        }
    }

    pub fn model_profile_operation(
        &mut self,
        operation: &str,
        value: &Value,
    ) -> std::result::Result<Value, String> {
        self.try_model_profile_operation(operation, value)
            .map_err(|error| error.to_string())
    }

    pub fn try_model_profile_operation(
        &mut self,
        operation: &str,
        value: &Value,
    ) -> std::result::Result<Value, crate::model_host::RequestError> {
        if operation != "test" && self.active_models.load(Ordering::Relaxed) > 0 {
            return Err(crate::model_host::RequestError::Busy);
        }
        if let Some(host) = &self.model_host {
            return host.request_checked(operation, value, &mut |_| {});
        }
        if operation == "test" {
            Ok(self.profiles.test(value))
        } else {
            self.profiles
                .update(operation, value)
                .map_err(|error| crate::model_host::RequestError::Rejected(error.to_owned()))
        }
    }

    pub fn history(&self) -> &VecDeque<Value> {
        &self.history
    }

    pub fn record_isolated_tool(&mut self, agent: Option<&str>, succeeded: bool, start: f64) {
        self.syscall_id += 1;
        let end = now().max(start);
        if self.history.len() >= 500 {
            self.history.pop_front();
        }
        self.history.push_back(json!({"syscall_id": self.syscall_id,
            "agent_name": agent.unwrap_or("anonymous_agent"), "target": "tool",
            "status": if succeeded { "done" } else { "failed" }, "start_time": start,
            "end_time": end, "waiting_time": 0.0, "turnaround_time": end - start}));
    }

    pub fn worker_tool_response(output: std::result::Result<(Value, Value), String>) -> Value {
        match output {
            Ok((output, receipt)) => {
                let mut response = success(output);
                response["metadata"]["worker"] = receipt;
                response
            }
            Err(detail) if detail == "worker execution timed out" => error(504, &detail),
            Err(detail) => error(500, &detail),
        }
    }

    pub fn execute_tool_call(&mut self, agent: &str, user: &str, call: Value) -> Value {
        tool(self, &json!({"tool_calls":[call]}), user, agent)
    }

    pub fn tool_batch_response(results: Vec<Value>) -> Value {
        success(json!(results))
    }

    pub fn finish_worker_query(
        &mut self,
        agent: &str,
        start: f64,
        output: std::result::Result<(Value, Value), String>,
    ) -> Value {
        self.finish_tool_query(agent, start, Self::worker_tool_response(output))
    }

    pub fn finish_tool_query(&mut self, agent: &str, start: f64, response: Value) -> Value {
        self.syscall_id += 1;
        self.record_syscall(self.syscall_id, agent, "tool", start, response)
    }

    pub fn execute_node(
        &mut self,
        node: &Node,
        dependencies: &BTreeMap<String, Value>,
    ) -> std::result::Result<Value, String> {
        if let Some(request) = Self::node_query(node, dependencies)? {
            let response = self.query_admitted(request, &mut |_| {});
            if let Some(message) = response["response"]["error"].as_str() {
                return Err(message.into());
            }
            return Ok(response["response"]["response_message"].clone());
        }
        node.operation.run(dependencies)
    }

    pub fn node_query(
        node: &Node,
        dependencies: &BTreeMap<String, Value>,
    ) -> std::result::Result<Option<QueryRequest>, String> {
        if let Operation::Syscall {
            query_type,
            query_data,
        } = node.operation.base()
        {
            let mut query_data = query_data.clone();
            if query_type.eq_ignore_ascii_case("llm")
                && !dependencies.is_empty()
                && !node
                    .operation
                    .options()
                    .is_some_and(|options| options.explicit_query)
            {
                if query_data.is_null() {
                    query_data = json!({});
                }
                let data = query_data.as_object_mut().ok_or("invalid LLM query data")?;
                let messages = data.entry("messages").or_insert_with(|| json!([]));
                if messages.is_null() {
                    *messages = json!([]);
                }
                messages
                    .as_array_mut()
                    .ok_or("LLM messages must be an array")?
                    .push(json!({"role": "system", "content": format!(
                        "[Upstream Context]: {}", json!(dependencies)
                    )}));
            }
            return Ok(Some(QueryRequest {
                agent_name: node.agent.clone(),
                query_type: query_type.clone(),
                query_data,
                user_id: None,
            }));
        }
        Ok(None)
    }

    pub fn query(&mut self, request: QueryRequest) -> Value {
        self.query_with_observer(request, &mut |_| {})
    }

    pub fn prepare_provider(
        &mut self,
        request: QueryRequest,
    ) -> std::result::Result<PreparedModel, Value> {
        self.prepare_model(request, false)
    }

    pub fn prepare_model(
        &mut self,
        mut request: QueryRequest,
        admitted: bool,
    ) -> std::result::Result<PreparedModel, Value> {
        let agent = request
            .agent_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or("anonymous_agent")
            .to_owned();
        let lease = if admitted {
            None
        } else {
            self.begin_query_agent(&agent, &request.query_data).map_err(
                |message| json!({"agent_name":agent,"query_type":"llm","response":error(409,message)}),
            )?
        };
        self.syscall_id += 1;
        let id = self.syscall_id;
        let started = now();
        if agent.len() > 128
            || request.effective_user().len() > 128
            || !request.query_data.is_object()
        {
            return Err(self.record_syscall(
                id,
                &agent,
                "llm",
                started,
                error(400, "invalid query data or identity"),
            ));
        }
        if let Err(response) = self.reserve_model(&agent, &request.query_data) {
            return Err(self.record_syscall(id, &agent, "llm", started, response));
        }
        let profile = self.profiles.selected().cloned();
        if profile.as_ref().is_some_and(|profile| {
            profile.revision.is_some() && request.query_data["model"] != profile.model
        }) {
            return Err(self.record_syscall(
                id,
                &agent,
                "llm",
                started,
                error(400, "requested model does not match the selected profile"),
            ));
        }
        if let Some(user) = request.explicit_user().map(str::to_owned) {
            self.inject_memory(&mut request.query_data, &user, &agent);
        }
        self.active_models.fetch_add(1, Ordering::Relaxed);
        Ok(PreparedModel {
            id,
            started,
            agent,
            data: request.query_data,
            profile,
            host: self.model_host.clone(),
            active: self.active_models.clone(),
            _lease: lease,
        })
    }

    pub fn query_with_observer(
        &mut self,
        request: QueryRequest,
        observer: &mut dyn FnMut(Value),
    ) -> Value {
        let name = request
            .agent_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or("anonymous_agent");
        let _lease = match self.begin_query_agent(name, &request.query_data) {
            Ok(lease) => lease,
            Err(message) => {
                return json!({"agent_name":name,"query_type":request.query_type,"response":error(409,message)});
            }
        };
        self.query_admitted(request, observer)
    }

    pub fn query_admitted(
        &mut self,
        request: QueryRequest,
        observer: &mut dyn FnMut(Value),
    ) -> Value {
        let agent = request
            .agent_name
            .as_deref()
            .filter(|id| !id.is_empty())
            .unwrap_or("anonymous_agent");
        let data = &request.query_data;
        let kind = request.query_type.to_ascii_lowercase();
        let explicit_user = request.explicit_user();
        let user = request.effective_user();
        self.syscall_id += 1;
        let start = now();
        let response =
            if agent.len() > 128 || user.len() > 128 || !(data.is_null() || data.is_object()) {
                error(400, "invalid query data or identity")
            } else {
                match kind.as_str() {
                    "llm" => {
                        if let Err(response) = self.reserve_model(agent, data) {
                            response
                        } else {
                            let mut data = data.clone();
                            if let Some(user) = explicit_user {
                                self.inject_memory(&mut data, user, agent);
                            }
                            let response = if !crate::model_host::ModelHost::handles_request(&data)
                            {
                                mock(&data)
                            } else if let Some(host) = &self.model_host {
                                host.complete(&data, observer)
                            } else {
                                match self.profiles.reserve(&data) {
                                    Ok(profile) => {
                                        let result = crate::model::complete_routed(
                                            data.clone(),
                                            profile.as_ref(),
                                            observer,
                                        );
                                        self.profiles.release(profile.as_ref());
                                        result
                                    }
                                    Err((status, message)) => error(status, message),
                                }
                            };
                            self.record_model_usage(agent, &data, &response);
                            response
                        }
                    }
                    "tool" => tool(self, data, user, agent),
                    "memory" => self
                        .memory(data, user, agent)
                        .unwrap_or_else(|_| error(500, "memory operation failed")),
                    "storage" => crate::storage::query(&mut self.db, data)
                        .unwrap_or_else(|_| error(500, "storage operation failed")),
                    _ => error(400, "unsupported query type"),
                }
            };
        self.record_syscall(self.syscall_id, agent, &kind, start, response)
    }

    fn record_syscall(
        &mut self,
        id: u64,
        agent: &str,
        kind: &str,
        start: f64,
        response: Value,
    ) -> Value {
        let end = now().max(start);
        if self.history.len() >= 500 {
            self.history.pop_front();
        }
        self.history.push_back(json!({"syscall_id": id, "agent_name": agent, "target": kind,
            "status": if response["error"].is_null() { "done" } else { "failed" },
            "start_time": start, "end_time": end, "waiting_time": 0.0, "turnaround_time": end - start}));
        json!({"syscall_id": id, "agent_name": agent, "query_type": kind, "response": response,
               "metrics": {"start_times": [start], "end_times": [end], "waiting_times": [0.0],
                           "turnaround_times": [end-start], "slices": 1}})
    }

    fn inject_memory(&mut self, data: &mut Value, user: &str, agent: &str) {
        let Some(messages) = data["messages"].as_array_mut() else {
            return;
        };
        let query = messages
            .iter()
            .rev()
            .find(|msg| msg["role"] == "user")
            .map(|msg| {
                msg["content"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| msg["content"].to_string())
            })
            .unwrap_or_default();
        // The kernel holds its service mutex through the read and any preceding write commit.
        let lookup = json!({"operation_type":"retrieve_memory","params":{"query":query,"k":3}});
        let Ok(result) = self.memory(&lookup, user, agent) else {
            return;
        };
        let Some(notes) = result["search_results"]
            .as_array()
            .filter(|notes| !notes.is_empty())
        else {
            return;
        };
        let lines = notes
            .iter()
            .filter_map(|note| note["content"].as_str())
            .map(|content| format!("- {content}"))
            .collect::<Vec<_>>()
            .join("\n");
        messages.insert(0, json!({"role":"system","content":format!("[AIOS Memory Context for user '{user}']:\n{lines}")}));
    }

    fn memory(&mut self, data: &Value, user: &str, agent: &str) -> Result<Value> {
        let db = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let k = self.eviction_k;
        let args = &data["params"];
        let op = data["operation_type"].as_str().unwrap_or("retrieve_memory");
        let content = text(args, &["content", "text"]);
        let mut result = match op {
            "add_memory" => {
                if content.len() > self.memory_limit {
                    return Ok(error(
                        500,
                        &format!(
                            "Memory note size ({}B) exceeds kernel memory_limit ({}B)",
                            content.len(),
                            self.memory_limit
                        ),
                    ));
                }
                evict_notes(&db, self.memory_limit, content.len(), k, None)?;
                let metadata = args["metadata"].as_object().cloned().unwrap_or_default();
                let mut keywords = args["keywords"].as_array().cloned().unwrap_or_default();
                if keywords.is_empty() {
                    keywords = salient_terms(content, 6)
                        .into_iter()
                        .map(Value::String)
                        .collect();
                }
                let mut tags = args["tags"].as_array().cloned().unwrap_or_default();
                if tags.is_empty() {
                    tags = keywords.iter().take(3).cloned().collect();
                }
                let shared = args["metadata"]["policy"] == "shared";
                let timestamp = now();
                let summary = format!(
                    "[{}] {}",
                    string_list(&json!(tags)).join(", "),
                    content.chars().take(120).collect::<String>()
                );
                db.execute(
                    "INSERT INTO notes(user_id, agent, content, metadata, keywords, tags, shared,context_summary,created_at,updated_at,access_history) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    params![user, agent, content, serde_json::to_string(&metadata)?, serde_json::to_string(&keywords)?,
                            serde_json::to_string(&tags)?, shared,summary,timestamp,timestamp,json!([timestamp]).to_string()],
                )?;
                let numeric_id = db.last_insert_rowid();
                db.execute(
                    "INSERT INTO memory_users(user_id,seen_at) VALUES (?,?)
                     ON CONFLICT(user_id) DO UPDATE SET seen_at=excluded.seen_at",
                    params![user, timestamp],
                )?;
                let id = memory_id(numeric_id);
                let mut new_note =
                    json!({"id":id,"content":content,"keywords":keywords,"tags":tags});
                let mut statement = db.prepare(&format!("{NOTE_SELECT} WHERE user_id=? AND id<>? AND (agent=? OR (shared=1 AND ?=1)) ORDER BY id"))?;
                let candidates = statement
                    .query_map(params![user, numeric_id, agent, shared], note_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                drop(statement);
                let mut scored: Vec<_> = candidates
                    .into_iter()
                    .map(|n| (similarity(&new_note, &n), n))
                    .filter(|(s, _)| *s >= 0.15)
                    .collect();
                scored.sort_by(|a, b| b.0.total_cmp(&a.0));
                let mut links = Vec::new();
                for (_, mut neighbor) in scored.into_iter().take(4) {
                    let neighbor_id = neighbor["id"].as_str().unwrap_or("").to_owned();
                    links.push(neighbor_id.clone());
                    let mut neighbor_links = string_list(&neighbor["links"]);
                    if !neighbor_links.contains(&id) {
                        neighbor_links.push(id.clone());
                    }
                    let mut merged_tags = string_list(&neighbor["tags"]);
                    for t in string_list(&new_note["tags"]) {
                        if !merged_tags.contains(&t) {
                            merged_tags.push(t);
                        }
                    }
                    merged_tags.truncate(6);
                    let mut merged_keywords = string_list(&neighbor["keywords"]);
                    for k in string_list(&new_note["keywords"]) {
                        if !merged_keywords.contains(&k) {
                            merged_keywords.push(k);
                        }
                    }
                    merged_keywords.truncate(8);
                    let count = neighbor["evolution_count"].as_i64().unwrap_or(0) + 1;
                    let old_content = neighbor["content"]
                        .as_str()
                        .unwrap_or("")
                        .chars()
                        .take(100)
                        .collect::<String>();
                    let summary = format!(
                        "[{}] {} (evolved#{count} <- {id})",
                        merged_tags.join(", "),
                        old_content
                    );
                    let numeric_neighbor =
                        i64::from_str_radix(neighbor_id.trim_start_matches("mem_"), 16)?;
                    db.execute("UPDATE notes SET links=?,tags=?,keywords=?,context_summary=?,evolution_count=?,updated_at=? WHERE id=?",params![serde_json::to_string(&neighbor_links)?,serde_json::to_string(&merged_tags)?,serde_json::to_string(&merged_keywords)?,summary,count,now(),numeric_neighbor])?;
                    neighbor["links"] = json!(neighbor_links);
                }
                new_note["links"] = json!(links);
                db.execute(
                    "UPDATE notes SET links=? WHERE id=?",
                    params![serde_json::to_string(&new_note["links"])?, numeric_id],
                )?;
                let mut result = success(json!(format!("Memory added: {id}")));
                result["memory_id"] = json!(id);
                result
            }
            "get_memory" | "update_memory" | "remove_memory" => {
                let id = text(args, &["memory_id", "id"]);
                let numeric = parse_memory_id(id);
                let note = db
                    .query_row(
                        &format!("{NOTE_SELECT} WHERE id=? AND user_id=?"),
                        params![numeric, user],
                        note_row,
                    )
                    .optional()?;
                let Some(mut note) = note.filter(|note| {
                    note["agent_id"] == agent || op == "get_memory" && note["shared"] == true
                }) else {
                    return Ok(error(403, "Memory access denied"));
                };
                let mut result = match op {
                    "get_memory" => {
                        touch_note(&db, &note, k)?;
                        note.as_object_mut()
                            .expect("note object")
                            .remove("access_history");
                        let mut result = success(note["content"].clone());
                        result["search_results"] = json!([note]);
                        result
                    }
                    "update_memory" => {
                        if content.len() > self.memory_limit {
                            return Ok(error(500, "Memory note exceeds kernel memory_limit"));
                        }
                        let old_size = note["content"].as_str().unwrap_or("").len();
                        if content.len() > old_size {
                            evict_notes(
                                &db,
                                self.memory_limit,
                                content.len() - old_size,
                                k,
                                Some(numeric),
                            )?;
                        }
                        touch_note(&db, &note, k)?;
                        db.execute(
                            "UPDATE notes SET content=?,updated_at=? WHERE id=?",
                            params![content, now(), numeric],
                        )?;
                        success(json!(format!("Memory updated: {id}")))
                    }
                    _ => {
                        db.execute("DELETE FROM notes WHERE id=?", [numeric])?;
                        success(json!("Memory removed"))
                    }
                };
                result["memory_id"] = json!(id);
                result
            }
            "retrieve_memory" | "retrieve_memory_raw" => {
                let notes = search_notes(&db, Some(user), Some(agent), args, k)?;
                let mut result = success(json!(notes));
                result["search_results"] = json!(notes);
                result
            }
            "clear_memories" => {
                let removed = db.execute(
                    "DELETE FROM notes WHERE user_id=? AND agent=?",
                    params![user, agent],
                )?;
                success(json!(format!(
                    "Cleared {removed} memories for user '{user}'"
                )))
            }
            _ => error(400, "unsupported memory operation"),
        };
        let obj = result.as_object_mut().expect("response object");
        obj.entry("memory_id").or_insert(Value::Null);
        obj.entry("search_results").or_insert(Value::Null);
        db.commit()?;
        Ok(result)
    }
}

fn parse_memory_id(id: &str) -> i64 {
    id.strip_prefix("mem_")
        .and_then(|digits| i64::from_str_radix(digits, 16).ok())
        .or_else(|| id.parse().ok())
        .unwrap_or(0)
}

fn search_notes(
    db: &Connection,
    user: Option<&str>,
    agent: Option<&str>,
    args: &Value,
    k: usize,
) -> Result<Vec<Value>> {
    let query = text(args, &["query", "content"]).to_lowercase();
    let words: Vec<_> = query.split_whitespace().collect();
    let limit = args["k"]
        .as_i64()
        .or_else(|| args["k"].as_str()?.parse().ok())
        .unwrap_or(5)
        .max(1) as usize;
    let sql = format!(
        "{NOTE_SELECT} WHERE (?1 IS NULL OR user_id=?1) AND (?2 IS NULL OR agent=?2 OR shared=1) ORDER BY id"
    );
    let mut statement = db.prepare(&sql)?;
    let rows = statement.query_map(params![user, agent], note_row)?;
    let mut matches = Vec::new();
    for note in rows {
        let note = note?;
        let hay = format!(
            "{} {} {}",
            note["content"].as_str().unwrap_or(""),
            string_list(&note["keywords"]).join(" "),
            string_list(&note["tags"]).join(" ")
        )
        .to_lowercase();
        let score = words.iter().filter(|word| hay.contains(**word)).count();
        matches.push((score, note));
    }
    matches.sort_by(|a, b| {
        if words.is_empty() {
            b.1["updated_at"]
                .as_f64()
                .unwrap_or(0.0)
                .total_cmp(&a.1["updated_at"].as_f64().unwrap_or(0.0))
        } else {
            b.0.cmp(&a.0)
                .then_with(|| lru_score(&b.1, k).total_cmp(&lru_score(&a.1, k)))
        }
    });
    let lookup: HashMap<_, _> = matches
        .iter()
        .filter_map(|(_, note)| Some((note["id"].as_str()?, note)))
        .collect();
    let mut notes = Vec::new();
    let mut seen = HashSet::new();
    for (_, note) in &matches {
        let id = note["id"].as_str().unwrap_or("").to_owned();
        if seen.insert(id) {
            notes.push(note.clone());
        }
        for id in string_list(&note["links"]) {
            if notes.len() >= limit {
                break;
            }
            if let Some(linked) = lookup.get(id.as_str())
                && seen.insert(id)
            {
                notes.push((*linked).clone());
            }
        }
        if notes.len() >= limit {
            break;
        }
    }
    notes.truncate(limit);
    for note in &mut notes {
        touch_note(db, note, k)?;
        note.as_object_mut()
            .expect("note object")
            .remove("access_history");
    }
    Ok(notes)
}

fn salient_terms(content: &str, limit: usize) -> Vec<String> {
    static TOKENS: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let regex = TOKENS.get_or_init(|| {
        regex::Regex::new(r"[A-Za-z0-9_.-]{2,}|[\u4e00-\u9fff]{2,}").expect("valid token pattern")
    });
    let lowercase = content.to_lowercase();
    let mut terms = Vec::new();
    for found in regex.find_iter(&lowercase) {
        let word = found.as_str();
        if !matches!(
            word,
            "the"
                | "and"
                | "for"
                | "with"
                | "this"
                | "that"
                | "from"
                | "into"
                | "用户"
                | "可以"
                | "一个"
                | "我们"
        ) && !terms.iter().any(|old| old == word)
        {
            terms.push(word.to_owned());
            if terms.len() >= limit {
                break;
            }
        }
    }
    terms
}

fn memory_id(row: i64) -> String {
    format!("mem_{row:012x}")
}

const NOTE_SELECT: &str = "SELECT id,content,metadata,keywords,tags,agent,shared,user_id,links,context_summary,evolution_count,created_at,updated_at,access_history FROM notes";

fn history_score(history: &[f64], k: usize) -> f64 {
    history
        .len()
        .checked_sub(k)
        .map(|index| history[index])
        .unwrap_or_else(|| history.first().copied().unwrap_or_default() * 0.5)
}

fn lru_score(note: &Value, k: usize) -> f64 {
    let history = note["access_history"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    history_score(
        &history.iter().filter_map(Value::as_f64).collect::<Vec<_>>(),
        k,
    )
}

fn touch_note(db: &Connection, note: &Value, k: usize) -> Result<()> {
    let mut history = note["access_history"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    history.push(json!(now()));
    let excess = history.len().saturating_sub(k.saturating_mul(2));
    history.drain(..excess);
    let id = i64::from_str_radix(
        note["id"].as_str().unwrap_or("").trim_start_matches("mem_"),
        16,
    )?;
    db.execute(
        "UPDATE notes SET access_history=? WHERE id=?",
        params![json!(history).to_string(), id],
    )?;
    Ok(())
}

fn evict_notes(
    db: &Connection,
    limit: usize,
    incoming: usize,
    k: usize,
    protected: Option<i64>,
) -> Result<()> {
    let used: usize = db.query_row(
        "SELECT coalesce(sum(length(CAST(content AS BLOB))),0) FROM notes",
        [],
        |row| row.get(0),
    )?;
    let mut excess = used.saturating_add(incoming).saturating_sub(limit);
    if excess == 0 {
        return Ok(());
    }
    let mut stmt = db
        .prepare("SELECT id,length(CAST(content AS BLOB)),access_history FROM notes ORDER BY id")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, usize>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    let mut victims = Vec::new();
    for row in rows {
        let (id, size, history) = row?;
        if Some(id) != protected {
            let history = serde_json::from_str::<Vec<f64>>(&history)?;
            victims.push((id, size, history_score(&history, k)));
        }
    }
    victims.sort_by(|a, b| a.2.total_cmp(&b.2));
    for (id, size, _) in victims {
        db.execute("DELETE FROM notes WHERE id=?", [id])?;
        excess = excess.saturating_sub(size);
        if excess == 0 {
            break;
        }
    }
    Ok(())
}

fn string_list(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn similarity(a: &Value, b: &Value) -> f64 {
    let terms = |note: &Value| -> (HashSet<String>, HashSet<String>) {
        let keys: HashSet<_> = string_list(&note["keywords"])
            .into_iter()
            .chain(string_list(&note["tags"]))
            .map(|v| v.to_lowercase())
            .collect();
        let all = keys
            .iter()
            .cloned()
            .chain(salient_terms(note["content"].as_str().unwrap_or(""), 12))
            .collect();
        (keys, all)
    };
    let (ak, at) = terms(a);
    let (bk, bt) = terms(b);
    let jaccard = |x: &HashSet<String>, y: &HashSet<String>| -> f64 {
        if x.is_empty() || y.is_empty() {
            0.0
        } else {
            x.intersection(y).count() as f64 / x.union(y).count() as f64
        }
    };
    jaccard(&ak, &bk).max(jaccard(&at, &bt))
}

fn note_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    let read_json = |index| -> rusqlite::Result<Value> {
        let data: String = row.get(index)?;
        serde_json::from_str(&data).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    };
    Ok(
        json!({"id": memory_id(row.get(0)?), "content": row.get::<_, String>(1)?,
        "metadata": read_json(2)?, "keywords": read_json(3)?, "tags": read_json(4)?,
        "agent_id": row.get::<_, String>(5)?, "shared": row.get::<_, bool>(6)?,
        "user_id": row.get::<_, String>(7)?, "links": read_json(8)?, "context_summary": row.get::<_,String>(9)?,
        "evolution_count": row.get::<_,i64>(10)?, "created_at":row.get::<_,f64>(11)?, "updated_at":row.get::<_,f64>(12)?, "access_history":read_json(13)?}),
    )
}

pub(crate) fn mock(data: &Value) -> Value {
    let model = data["model"].as_str().unwrap_or("mock-aios-core");
    if data["action_type"] == "tool_use"
        && let Some(tools) = data["tools"].as_array().filter(|tools| !tools.is_empty())
    {
        let name = tools[0]["function"]["name"]
            .as_str()
            .unwrap_or("unknown_tool");
        let mut bytes = [0u8; 8];
        if getrandom::fill(&mut bytes).is_err() {
            return error(500, "could not allocate tool call ID");
        }
        let id: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut result = success(json!(""));
        result["tool_calls"] = json!([{"id":format!("call_{id}"),"name":name,"parameters":{}}]);
        result["usage"] = json!({});
        return result;
    }
    let mut last = "";
    let mut systems = 0;
    for message in data["messages"].as_array().into_iter().flatten() {
        match message["role"].as_str() {
            Some("user") => {
                let content = &message["content"];
                last = content
                    .as_str()
                    .or_else(|| {
                        content
                            .as_array()?
                            .iter()
                            .find(|part| part["type"] == "text")?["text"]
                            .as_str()
                    })
                    .unwrap_or("");
            }
            Some("system") => systems += 1,
            _ => {}
        }
    }
    for prefix in [
        "根据需求与基线失败信息修复下面项目：",
        "上一轮验证失败，请根据反馈生成第二轮修复源码：",
    ] {
        if let Some((_, payload)) = last.split_once(prefix)
            && let Ok(request) = serde_json::from_str::<Value>(payload.trim())
        {
            let project = request["project"].as_str().unwrap_or("pricing");
            let references: Value =
                serde_json::from_str(include_str!("../assets/engineering-reference.json"))
                    .expect("valid reference fixtures");
            if let Some(reference) = references.get(project) {
                let limit = data["max_new_tokens"].as_u64().unwrap_or(1024);
                let answer = if limit == 0 {
                    String::new()
                } else {
                    reference.to_string()
                };
                let mut result = success(json!(answer));
                result["usage"] = json!({"total_tokens": usize::from(limit != 0)});
                return result;
            }
        }
    }
    let context = if systems == 0 {
        String::new()
    } else {
        format!(" [ctx:{systems}]")
    };
    let reply = format!("[{model}]{context} Processed: {last}");
    let limit = data["max_new_tokens"].as_u64().unwrap_or(1024).min(65536) as usize;
    let tokens: Vec<_> = reply.split(' ').take(limit).collect();
    let mut answer = tokens.join(" ");
    if !tokens.is_empty() && tokens.len() < reply.split(' ').count() {
        answer.push(' ');
    }
    let mut result = success(json!(answer));
    result["usage"] = json!({"total_tokens": tokens.len()});
    result
}

// The csv crate skips empty records, while Python's csv.reader returns them.
fn preserve_empty_csv_records(input: &str) -> (Vec<u8>, String) {
    let mut marker = "__aios_empty_csv_record__".to_owned();
    while input.contains(&marker) {
        marker.push('_');
    }
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    let mut quoted = false;
    let mut field_start = true;
    let mut line_start = true;
    while index < bytes.len() {
        let byte = bytes[index];
        if line_start && !quoted && (byte == b'\r' || byte == b'\n') {
            output.extend_from_slice(marker.as_bytes());
        }
        if byte == b'"' && quoted && bytes.get(index + 1) == Some(&b'"') {
            output.extend_from_slice(b"\"\"");
            index += 2;
            line_start = false;
            continue;
        }
        if byte == b'"' && (quoted || field_start) {
            quoted = !quoted;
        }
        output.push(byte);
        field_start = !quoted && matches!(byte, b',' | b'\r' | b'\n');
        if byte == b'\r' && bytes.get(index + 1) == Some(&b'\n') {
            output.push(b'\n');
            index += 1;
        }
        line_start = byte == b'\r' || byte == b'\n';
        index += 1;
    }
    (output, marker)
}

fn decimal_ascii(input: &str) -> Option<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;

    if input.is_ascii() {
        return Some(Cow::Borrowed(input));
    }
    // Starts of the non-ASCII decimal digit blocks in Python 3.11's Unicode 14 data.
    const ZEROES: &[u32] = &[
        0x660, 0x6f0, 0x7c0, 0x966, 0x9e6, 0xa66, 0xae6, 0xb66, 0xbe6, 0xc66, 0xce6, 0xd66, 0xde6,
        0xe50, 0xed0, 0xf20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90,
        0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50, 0xabf0,
        0xff10, 0x104a0, 0x10d30, 0x11066, 0x110f0, 0x11136, 0x111d0, 0x112f0, 0x11450, 0x114d0,
        0x11650, 0x116c0, 0x11730, 0x118e0, 0x11950, 0x11c50, 0x11d50, 0x11da0, 0x16a60, 0x16ac0,
        0x16b50, 0x1d7ce, 0x1d7d8, 0x1d7e2, 0x1d7ec, 0x1d7f6, 0x1e140, 0x1e2f0, 0x1e950, 0x1fbf0,
    ];
    input
        .chars()
        .map(|ch| {
            if ch.is_ascii() {
                return Some(ch);
            }
            let code = u32::from(ch);
            let index = ZEROES
                .partition_point(|&zero| zero <= code)
                .checked_sub(1)?;
            let digit = code - ZEROES[index];
            char::from_digit(digit, 10)
        })
        .collect::<Option<String>>()
        .map(Cow::Owned)
}

pub(crate) fn split_lines_with_endings(text: &str) -> Vec<&str> {
    let mut result = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((index, ch)) = chars.next() {
        if matches!(
            ch,
            '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'
                ..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
        ) {
            let mut end = index + ch.len_utf8();
            if ch == '\r' && chars.peek().is_some_and(|(_, next)| *next == '\n') {
                let (next_index, next) = chars.next().expect("peeked character");
                end = next_index + next.len_utf8();
            }
            result.push(&text[start..end]);
            start = end;
        }
    }
    if start < text.len() {
        result.push(&text[start..]);
    }
    result
}

pub fn is_isolated_tool(name: &str) -> bool {
    matches!(
        name,
        "text.stats"
            | "math.calculate"
            | "project.test"
            | "project.patch_check"
            | "project.verify_group"
            | "runtime.load"
            | "web.fetch"
    )
}

pub(crate) fn is_bound_tool(name: &str) -> bool {
    name.starts_with("litecua/")
        || matches!(
            name,
            "file.read"
                | "file.write"
                | "file.list"
                | "artifact.write"
                | "memory.remember"
                | "memory.recall"
                | "memory.forget"
                | "context.read"
                | "runtime.observe"
        )
}

fn tool(kernel: &mut KernelServices, data: &Value, user: &str, agent: &str) -> Value {
    let Some(calls) = data["tool_calls"]
        .as_array()
        .filter(|calls| (1..=32).contains(&calls.len()))
    else {
        return error(400, "tool_calls must contain 1–32 tools");
    };
    if calls
        .iter()
        .any(|call| call["name"].as_str().is_some_and(is_bound_tool))
        && calls
            .iter()
            .any(|call| call["name"].as_str().is_some_and(is_isolated_tool))
    {
        return error(
            400,
            "stateful and isolated tools must be requested separately",
        );
    }
    let mut results = Vec::new();
    for call in calls {
        let name = call["name"].as_str().unwrap_or("");
        let args = &call["parameters"];
        let output = match name {
            "memory.remember" | "memory.recall" | "memory.forget" => {
                let operation = match name {
                    "memory.remember" => "add_memory",
                    "memory.forget" => "remove_memory",
                    _ => "retrieve_memory",
                };
                let query = json!({"operation_type":operation, "agent_id":agent, "params":args});
                let response = match kernel.memory(&query, user, agent) {
                    Ok(response) => response,
                    Err(_) => return error(500, "memory operation failed"),
                };
                if !response["error"].is_null() {
                    return error(500, "kernel subsystem rejected operation");
                }
                response["response_message"].clone()
            }
            "file.read" | "file.write" | "file.list" | "artifact.write" => {
                let operation = match name {
                    "file.read" => "read",
                    "file.list" => "list",
                    _ => "write",
                };
                let query = json!({"operation_type":operation, "params":args});
                let response = match crate::storage::query(&mut kernel.db, &query) {
                    Ok(response) => response,
                    Err(_) => return error(500, "storage operation failed"),
                };
                if !response["error"].is_null() {
                    return error(500, "kernel subsystem rejected operation");
                }
                response["response_message"].clone()
            }
            name if name.starts_with("litecua/") => match kernel.desktop.execute(name, args) {
                Ok(result) => result,
                Err(message) => return error(400, message),
            },
            "runtime.load" => match load_test(args) {
                Ok(result) => result,
                Err(message) => return error(400, message),
            },
            "web.fetch" => {
                match crate::public_network::fetch(args["url"].as_str().unwrap_or_default()) {
                    Ok(result) => result,
                    Err(_) => return error(400, "public HTTPS read failed or URL is not allowed"),
                }
            }
            "context.read" => {
                let Some(store) = &kernel.contexts else {
                    return error(503, "context store is unavailable");
                };
                let Some(mailbox) = &kernel.mailbox else {
                    return error(503, "context store is unavailable");
                };
                let Ok(mailbox) = mailbox.lock() else {
                    return error(503, "context store is unavailable");
                };
                let token = args["token"].as_str().unwrap_or_default();
                if mailbox.authenticate(agent, token).is_err() {
                    return error(403, "context access denied");
                }
                let id = args["id"].as_str().unwrap_or_default();
                let offset = args["offset"].as_u64().unwrap_or(0) as usize;
                let limit = args["limit"].as_u64().unwrap_or(2048).min(8192) as usize;
                let page = (|| {
                    let contexts = store.lock().map_err(|_| "context store unavailable")?;
                    if contexts.can_read(id, agent) {
                        return contexts.read_page(id, agent, offset, limit);
                    }
                    drop(contexts);
                    kernel
                        .workflow_contexts
                        .as_ref()
                        .ok_or("context access denied")?
                        .lock()
                        .map_err(|_| "workflow context store unavailable")?
                        .read_page(id, agent, offset, limit)
                })();
                match page {
                    Ok(page) => page,
                    Err(_) => return error(403, "context access denied"),
                }
            }
            "runtime.observe" => {
                let mut status = kernel.status();
                if let Some(registry) = &kernel.agents {
                    status["agents"] = json!(registry.snapshot());
                }
                status
            }
            "clock/now" => {
                json!({"utc_iso":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros,false)})
            }
            "system/info" => {
                let python = std::process::Command::new("/usr/bin/python3")
                    .arg("--version")
                    .env_clear()
                    .output()
                    .ok()
                    .filter(|value| value.status.success())
                    .and_then(|value| String::from_utf8(value.stdout).ok())
                    .and_then(|version| version.trim().strip_prefix("Python ").map(str::to_owned));
                json!({"os":if cfg!(target_os="linux") {"Linux"} else {std::env::consts::OS},
                    "python_version":python,"kernel":"AIOS-Formal-Kernel"})
            }
            "text.stats" | "text/stats" => Operation::TextStats {
                text: text(args, &["text"]).into(),
            }
            .run(&BTreeMap::new())
            .expect("text stats has no failure branch"),
            "text.search" => {
                let input = args["text"].as_str().unwrap_or("").replace("\r\n", "\n");
                let query = args["query"].as_str().unwrap_or("");
                let mut matches = Vec::new();
                let mut count = 0;
                let lines = input.split(|ch| {
                    matches!(
                        ch,
                        '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'
                            ..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
                    )
                });
                let mut line = 0;
                for content in lines {
                    line += 1;
                    if !query.is_empty() && content.contains(query) {
                        count += 1;
                        if matches.len() < 50 {
                            matches.push(json!({"line": line, "content": content}));
                        }
                    }
                }
                json!({"query": query, "count": count, "matches": matches})
            }
            "text.diff" => {
                let before = args["before"].as_str().unwrap_or("");
                let after = args["after"].as_str().unwrap_or("");
                let first = split_lines_with_endings(before);
                let second = split_lines_with_endings(after);
                let mut lines =
                    difflib::unified_diff(&first, &second, "before", "after", "", "", 3);
                if !lines.is_empty() {
                    lines[0] = "--- before\n".into();
                    lines[1] = "+++ after\n".into();
                }
                let diff: String = lines.concat().chars().take(4000).collect();
                json!({"diff":diff,"changed":first != second})
            }
            "json.validate" => {
                let input = args["text"].as_str().unwrap_or("{}");
                let Ok(value) = serde_json::from_str::<Value>(input) else {
                    return error(500, "invalid JSON");
                };
                let kind = match value {
                    Value::Null => "NoneType",
                    Value::Bool(_) => "bool",
                    Value::Number(ref number) if number.is_f64() => "float",
                    Value::Number(_) => "int",
                    Value::String(_) => "str",
                    Value::Array(_) => "list",
                    Value::Object(_) => "dict",
                };
                json!({"valid": true, "type": kind})
            }
            "csv.profile" => {
                let input = args["text"].as_str().unwrap_or("");
                let (normalized, empty_marker) = preserve_empty_csv_records(input);
                let mut reader = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .flexible(true)
                    .from_reader(normalized.as_slice());
                let mut records = reader.records();
                let headers = match records.next() {
                    Some(Ok(row))
                        if row.len() == 1 && row.get(0) == Some(empty_marker.as_str()) =>
                    {
                        Vec::new()
                    }
                    Some(Ok(row)) => row.iter().map(str::to_owned).collect::<Vec<_>>(),
                    Some(Err(_)) => return error(500, "invalid CSV"),
                    None => Vec::new(),
                };
                let mut rows = 0;
                let mut missing = 0;
                for record in records {
                    let Ok(record) = record else {
                        return error(500, "invalid CSV");
                    };
                    rows += 1;
                    if record.len() == 1 && record.get(0) == Some(empty_marker.as_str()) {
                        continue;
                    }
                    missing += record.iter().filter(|cell| cell.trim().is_empty()).count();
                }
                json!({"rows": rows, "columns": headers.len(), "headers": headers, "missing_cells": missing})
            }
            "csv.aggregate" => {
                let input = args["text"].as_str().unwrap_or("");
                let column = args["column"].as_str().unwrap_or("");
                if input.starts_with(['\r', '\n']) {
                    return error(500, "CSV column not found");
                }
                // csv strips a leading BOM; Python's StringIO leaves it in the header.
                let input = if input.starts_with('\u{feff}') {
                    std::borrow::Cow::Owned(format!("\u{feff}{input}"))
                } else {
                    std::borrow::Cow::Borrowed(input)
                };
                let mut reader = csv::ReaderBuilder::new()
                    .flexible(true)
                    .from_reader(input.as_bytes());
                let index = match reader.headers() {
                    Ok(headers) => headers
                        .iter()
                        .enumerate()
                        .filter(|(_, name)| *name == column)
                        .map(|(index, _)| index)
                        .last(),
                    Err(_) => return error(500, "invalid CSV"),
                };
                let Some(index) = index else {
                    return error(500, "CSV column not found");
                };
                let mut sum = bigdecimal::BigDecimal::from(0);
                let mut rows = 0;
                for record in reader.records() {
                    let Ok(record) = record else {
                        return error(500, "invalid CSV");
                    };
                    let raw = record.get(index).unwrap_or("").trim_matches(|ch: char| {
                        ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch)
                    });
                    let Some(raw) = decimal_ascii(raw) else {
                        return error(500, "invalid decimal value");
                    };
                    let unsigned = raw.strip_prefix(['+', '-']).unwrap_or(&raw);
                    let mut parts = unsigned.split('.');
                    let integer = parts.next().unwrap_or("");
                    let fraction = parts.next();
                    if integer.is_empty()
                        || integer.len() > 30
                        || !integer.bytes().all(|b| b.is_ascii_digit())
                        || fraction.is_some_and(|value| {
                            value.is_empty()
                                || value.len() > 20
                                || !value.bytes().all(|b| b.is_ascii_digit())
                        })
                        || parts.next().is_some()
                    {
                        return error(500, "invalid decimal value");
                    }
                    let Ok(value) = raw.parse::<bigdecimal::BigDecimal>() else {
                        return error(500, "invalid decimal value");
                    };
                    sum += value;
                    rows += 1;
                }
                json!({"plugin":"csv.aggregate","executed":true,"rows":rows,"sum_decimal":sum.to_plain_string(),"column":column})
            }
            "project.inspect" => {
                let project = args["project"].as_str().unwrap_or("pricing");
                let project = match project {
                    "integer-pricing" => "pricing",
                    "time-intervals" => "intervals",
                    "text-normalization" => "text_normalization",
                    "order-service" => "order_service",
                    other => other,
                };
                let projects: Value =
                    serde_json::from_str(include_str!("../assets/engineering-projects.json"))
                        .expect("embedded project manifests are valid JSON");
                let Some(project) = projects.get(project) else {
                    return error(500, "unknown controlled project");
                };
                project.clone()
            }
            "library.read" => {
                let id = args["id"].as_str().unwrap_or("python-testing");
                let Some(document) = crate::library::read(id) else {
                    return error(500, "invalid library ID");
                };
                document
            }
            "library.search" => {
                let query = args["query"].as_str().unwrap_or("python");
                let limit = args["limit"].as_u64().unwrap_or(4) as usize;
                let Some(result) = crate::library::search(query, limit) else {
                    return error(500, "invalid library search parameters");
                };
                result
            }
            "clock.now" => {
                let zone = args["timezone"].as_str().unwrap_or("Asia/Shanghai");
                let Ok(timezone) = zone.parse::<chrono_tz::Tz>() else {
                    return error(500, "invalid timezone");
                };
                let now = chrono::Utc::now()
                    .with_timezone(&timezone)
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, false);
                json!({"iso8601":now,"timezone":zone,"source":"aios_kernel_system_clock","executed":true})
            }
            "tools.discover" => {
                let query = args["query"].as_str().unwrap_or("").to_lowercase();
                let matches: Vec<_> = tool_descriptions()
                    .iter()
                    .filter(|item| {
                        let id = item["id"].as_str().unwrap_or("");
                        let description = item["description"].as_str().unwrap_or("");
                        format!("{id} {description}")
                            .to_lowercase()
                            .contains(&query)
                    })
                    .collect();
                json!({"matches":matches})
            }
            "math.calculate" | "math/calculate" => {
                let expression = args["expression"].as_str().unwrap_or("0");
                match crate::math::evaluate(expression) {
                    Ok(result) => json!({"result": result}),
                    Err(_) => return error(500, "invalid arithmetic expression"),
                }
            }
            "python.syntax" => {
                let source = args["source"].as_str().unwrap_or("");
                match crate::python_syntax::inspect(source) {
                    Ok(result) => result,
                    Err(()) => return error(500, "invalid Python syntax"),
                }
            }
            "project.verify_group" => {
                let (Some(project), Some(index), Some(version)) = (
                    args["project"].as_str(),
                    args["group"].as_u64().and_then(|v| usize::try_from(v).ok()),
                    args["input_version"].as_str(),
                ) else {
                    return error(400, "project, group and input_version are required");
                };
                match crate::engineering::run_verify_group(project, &args["files"], index, version)
                {
                    Ok(result) => result,
                    Err(detail) => return error(400, &detail),
                }
            }
            "project.test" | "project.patch_check" | "project.apply_edits" => {
                let requested = args["project"].as_str().unwrap_or("pricing");
                let project = match requested {
                    "integer-pricing" => "pricing",
                    "time-intervals" => "intervals",
                    "text-normalization" => "text_normalization",
                    "order-service" => "order_service",
                    name => name,
                };
                let candidate = if name == "project.test" {
                    let projects: Value =
                        serde_json::from_str(include_str!("../assets/engineering-projects.json"))
                            .expect("valid project manifests");
                    json!({"source": projects[project]["source"]})
                } else {
                    json!({"source": args.get("files").unwrap_or(&args["source"])})
                };
                match crate::engineering::run_check(project, &candidate) {
                    Ok(result) => result,
                    Err(_) => return error(500, "controlled project check failed"),
                }
            }
            _ if tool_descriptions().iter().any(|item| item["id"] == name) => {
                let detail = format!("Tool is not bound to a runtime service: {name}");
                let mut response = error(500, &detail);
                response["response_message"] = json!(format!("Tool calling error: {detail}"));
                return response;
            }
            _ => return error(400, "unsupported tool"),
        };
        results.push(json!({"tool": name, "result": output}));
    }
    if results.len() == 1 {
        success(results.pop().expect("one tool")["result"].clone())
    } else {
        KernelServices::tool_batch_response(results)
    }
}

fn load_test(args: &Value) -> std::result::Result<Value, &'static str> {
    let seconds = args
        .get("seconds")
        .map_or(Some(1.0), Value::as_f64)
        .filter(|seconds| *seconds > 0.0 && *seconds <= 3.0);
    let memory = args
        .get("memory_mib")
        .map_or(Some(0), Value::as_u64)
        .filter(|mib| *mib <= 64);
    let (Some(seconds), Some(memory)) = (seconds, memory) else {
        return Err("load exceeds bounded experiment limits");
    };
    let mut block = vec![0u8; memory as usize * 1024 * 1024];
    for byte in block.iter_mut().step_by(4096) {
        *byte = 1;
    }
    std::hint::black_box(&block);
    let cpu_time = || {
        let mut elapsed = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // The thread clock excludes CPU used by unrelated requests.
        let ok = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut elapsed) } == 0;
        if ok {
            elapsed.tv_sec as f64 + elapsed.tv_nsec as f64 * 1e-9
        } else {
            0.0
        }
    };
    let started = std::time::Instant::now();
    let cpu = cpu_time();
    while started.elapsed().as_secs_f64() < seconds {
        std::hint::spin_loop();
    }
    let wall = started.elapsed().as_secs_f64();
    let cpu = (cpu_time() - cpu).max(0.0);
    drop(block);
    Ok(json!({"wall_seconds":wall,"cpu_seconds":cpu}))
}
