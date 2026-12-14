//! Cerebrum RPC served by the scheduler and native subsystems.

use aios_memory::{MemoryStore, Note};
use aios_model_service::client::{CancelHandle, ClientOptions, ServiceClient};
use aios_proto::{Operation, ResourceLimits};
use aios_scheduler::{
    drf::DRFAdmissionController,
    resource::ResourceVector,
    scheduler::{
        NativeSchedulerEngine, SchedulerPolicy, SyscallExecInfo, SyscallOutcome, SyscallTarget,
    },
};
use aios_storage::lsfs::Lsfs;
use aios_web::Reply;
use aios_worker::{ExecutorConfig, ProcessService, ProcessServiceConfig};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env,
    error::Error,
    io,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const CONTROL_DEADLINE: Duration = Duration::from_secs(8);
const DEFAULT_LLM_DEADLINE_MS: u64 = 60_000;
const MIN_LLM_DEADLINE_MS: u64 = 1_000;
const MAX_LLM_DEADLINE_MS: u64 = 120_000;
const MAX_OUTPUT_TOKENS_CAP: u64 = 8_192;
const MAX_PENDING: usize = 64;

fn llm_deadline_ms(data: &Value) -> u64 {
    if let Some(ms) = data.get("timeout_ms").and_then(Value::as_u64) {
        return ms.clamp(MIN_LLM_DEADLINE_MS, MAX_LLM_DEADLINE_MS);
    }
    if let Some(secs) = data.get("timeout_s").and_then(Value::as_f64) {
        if secs.is_finite() && secs > 0.0 {
            let ms = (secs * 1000.0).round();
            if ms.is_finite() && ms >= 0.0 {
                return (ms as u64).clamp(MIN_LLM_DEADLINE_MS, MAX_LLM_DEADLINE_MS);
            }
        }
    }
    DEFAULT_LLM_DEADLINE_MS
}
type Quarantine = Box<dyn Fn(&str) + Send + Sync>;
type SubsystemResult = Result<Value, (u16, &'static str)>;

struct Services {
    storage: Lsfs,
    memory: Mutex<MemoryStore>,
    worker: Option<ProcessService>,
    model: Option<ServiceClient>,
    budgets: DRFAdmissionController,
    pending: Mutex<HashMap<u64, Value>>,
    quarantine: OnceLock<Quarantine>,
}

pub struct Sdk {
    scheduler: NativeSchedulerEngine,
    services: Arc<Services>,
    engineering_enabled: bool,
    pub(super) order_budget: super::order_budget::OrderBudget,
}

fn companion(var: &str, name: &str) -> Option<PathBuf> {
    let mut filename = name.to_owned();
    if cfg!(windows) {
        filename.push_str(".exe");
    }
    env::var_os(var)
        .map(PathBuf::from)
        .or_else(|| Some(env::current_exe().ok()?.parent()?.join(filename)))
        .filter(|path| path.is_file())
}

impl Sdk {
    pub fn start(
        data: &Path,
        cgroup: Option<PathBuf>,
        rr: bool,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Self, Box<dyn Error>> {
        let evaluator = match (
            env::var_os("AIOS_ENGINEERING_PYTHON"),
            env::var_os("AIOS_ENGINEERING_ROOT"),
        ) {
            (None, None) => None,
            (Some(python), Some(root)) => {
                let python = PathBuf::from(python);
                let root = PathBuf::from(root);
                if !python.is_absolute()
                    || !root.is_absolute()
                    || !python.is_file()
                    || !root.join("aios/tool/engineering.py").is_file()
                {
                    return Err(
                        "engineering evaluator requires absolute Python and fixture root paths"
                            .into(),
                    );
                }
                // Keep the configured interpreter path to retain its virtual environment.
                Some((python, root.canonicalize()?))
            }
            _ => return Err(
                "engineering evaluator requires AIOS_ENGINEERING_PYTHON and AIOS_ENGINEERING_ROOT"
                    .into(),
            ),
        };
        let engineering_enabled = evaluator.is_some();
        let order_budget = super::order_budget::OrderBudget::parse(
            env::var_os("AIOS_NN_ORDER_MAX_CALLS").as_deref(),
            engineering_enabled
                && cgroup.is_some()
                && env::var("AIOS_ENGINEERING_ONLINE").as_deref() == Ok("1"),
        )?;
        let binary = companion("AIOS_WORKER_BIN", "aios-worker");
        if engineering_enabled && binary.is_none() {
            return Err("engineering evaluator requires the aios-worker companion".into());
        }
        let (python, project_root) = evaluator.unwrap_or_else(|| (PathBuf::new(), data.to_owned()));
        let oneshot_zygote =
            match env::var("AIOS_NN_ONESHOT") {
                Err(env::VarError::NotPresent) => None,
                Ok(mode)
                    if engineering_enabled
                        && cgroup.is_some()
                        && matches!(mode.as_str(), "zip" | "judge" | "both") =>
                {
                    let library = PathBuf::from(
                        env::var_os("AIOS_NN_LIBPYTHON").ok_or("missing AIOS_NN_LIBPYTHON")?,
                    );
                    if !library.is_absolute() || !library.is_file() {
                        return Err("AIOS_NN_LIBPYTHON must name an absolute shared library".into());
                    }
                    Some(aios_worker::oneshot::OneShotZygoteConfig {
                        library: library.canonicalize()?,
                        executable: python.clone(),
                        project: project_root.clone(),
                        zip: mode != "judge",
                        judge: mode != "zip",
                    })
                }
                _ => return Err(
                    "AIOS_NN_ONESHOT requires zip, judge or both and delegated engineering workers"
                        .into(),
                ),
            };
        if let Some(mode) = env::var_os("AIOS_NN_TEMPLATE_COW") {
            if !matches!(mode.to_str(), Some("freeze" | "prepare" | "both"))
                || !oneshot_zygote
                    .as_ref()
                    .is_some_and(|cfg| cfg.zip && cfg.judge)
                || order_budget != super::order_budget::OrderBudget::Capacity121
            {
                return Err("AIOS_NN_TEMPLATE_COW needs an explicit 121-call dual-template diagnostic and freeze, prepare or both".into());
            }
        }
        let worker = binary
            .map(|worker_binary| {
                ProcessService::with_python_fixture(
                    ProcessServiceConfig::new(
                        data.join("rpc-attempts"),
                        ExecutorConfig {
                            cgroup_root: cgroup,
                            python,
                            project_root,
                            worker_binary,
                            backend: "rust".into(),
                            env_path: "/usr/bin:/bin".into(),
                            oneshot_zygote,
                        },
                    ),
                    engineering_enabled,
                )
            })
            .transpose()?;
        let model = companion("AIOS_MODEL_SERVICE_BIN", "aios-model-service")
            .map(|binary| ServiceClient::spawn(&binary, ClientOptions::default()))
            .transpose()?;
        let budgets =
            DRFAdmissionController::new(2000, 512 * 1024 * 1024, 32, 1.0, 1000, 1_000_000);
        order_budget.register(&budgets);
        if let Some(worker) = &worker {
            let manager = worker.cgroup_manager();
            if manager.root().is_some() {
                budgets.set_freeze_hook(manager.clone());
                budgets.set_qos_hook(manager);
            }
        }
        let services = Arc::new(Services {
            storage: Lsfs::open(&data.join("storage"))?,
            memory: Mutex::new(MemoryStore::new(2 * 1024 * 1024, 2)),
            worker,
            model,
            budgets: budgets.clone(),
            pending: Mutex::new(HashMap::new()),
            quarantine: OnceLock::new(),
        });
        let policy = if rr {
            SchedulerPolicy::Rr {
                time_slice: Duration::from_millis(50),
            }
        } else {
            SchedulerPolicy::default()
        };
        let service = services.clone();
        let scheduler = NativeSchedulerEngine::with_sync_executor_on(
            policy,
            budgets,
            runtime.clone(),
            move |info| service.execute(info),
        );
        services
            .quarantine
            .set(Box::new(scheduler.quarantine_reporter()))
            .map_err(|_| "quarantine reporter already installed")?;
        scheduler.start();
        Ok(Self {
            scheduler,
            services,
            engineering_enabled,
            order_budget,
        })
    }

    pub fn engineering_worker(&self) -> Option<ProcessService> {
        self.services
            .worker
            .clone()
            .filter(|_| self.engineering_enabled)
    }

    pub fn budgets(&self) -> DRFAdmissionController {
        self.services.budgets.clone()
    }

    pub fn cgroup_manager(&self) -> Option<Arc<aios_cgroup::CgroupManager>> {
        self.services
            .worker
            .as_ref()
            .map(ProcessService::cgroup_manager)
    }

    pub fn query(&self, body: Value) -> Reply {
        let raw_name = body["agent_name"]
            .as_str()
            .unwrap_or("anonymous_agent")
            .to_owned();
        let tenant = body["tenant_id"]
            .as_str()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .unwrap_or("default")
            .to_owned();
        let kind = body["query_type"].as_str().unwrap_or("").to_owned();
        let target = match kind.as_str() {
            "tool" => SyscallTarget::Tool,
            "storage" => SyscallTarget::Storage,
            "memory" => SyscallTarget::Memory,
            "llm" => SyscallTarget::Llm,
            _ => return Reply::json(400, json!({"error":"Unsupported query type"})),
        };
        if !valid_name(&raw_name)
            || (tenant != "default" && !valid_name(&tenant))
            || self.order_budget.reserved(&raw_name)
            || !body["query_data"].is_object()
        {
            return Reply::json(400, json!({"error":"Invalid agent or query data"}));
        }
        let name = aios_scheduler::drf::scoped_agent_key(&tenant, &raw_name);
        if let Some(raw) = body.get("priority_class") {
            let Ok(class) = serde_json::from_value::<aios_proto::PriorityClass>(raw.clone()) else {
                return Reply::json(400, json!({"error":"Unsupported priority class"}));
            };
            if let Err(error) = self.services.budgets.set_agent_priority(&name, class, 1.0) {
                return Reply::json(503, json!({"error":error.to_string()}));
            }
        }
        let id = self.scheduler.tracker().next_id();
        let began = now();
        let resources = matches!(target, SyscallTarget::Tool)
            .then(|| ResourceVector::new(250, 64 * 1024 * 1024, 4));
        let cloud = target == SyscallTarget::Llm && body["query_data"]["model"] != "mock-aios-core";
        let deadline = if target == SyscallTarget::Llm {
            Duration::from_millis(llm_deadline_ms(&body["query_data"]))
        } else {
            CONTROL_DEADLINE
        };
        {
            let mut pending = self.services.pending.lock();
            if pending.len() >= MAX_PENDING {
                return Reply::json(503, json!({"error":"Syscall queue is full"}));
            }
            pending.insert(id, body);
        }
        let outcome = self
            .scheduler
            .submit_identified(id, &name, target, cloud, resources, Some(deadline))
            .ok()
            .and_then(|rx| rx.blocking_recv().ok());
        self.services.pending.lock().remove(&id);
        let Some(outcome) = outcome else {
            return Reply::json(503, json!({"error":"Scheduler is unavailable"}));
        };
        let response = if outcome.payload.is_object() {
            outcome.payload
        } else {
            json!({"response_message":null,"status_code":outcome.status_code,
                   "finished":outcome.finished,"error":outcome.error,"metadata":{}})
        };
        Reply::json(
            200,
            json!({"syscall_id":id,"agent_name":raw_name,"tenant_id":tenant,"query_type":kind,"response":response,
            "metrics":{"start_times":[began+outcome.waiting_time_s],"end_times":[began+outcome.turnaround_time_s],
                       "waiting_times":[outcome.waiting_time_s],"turnaround_times":[outcome.turnaround_time_s],"slices":1}}),
        )
    }

    pub fn history(&self) -> Value {
        json!({"syscalls":self.scheduler.tracker().history(100)})
    }

    pub fn set_psi_trigger_active(&self, active: bool) {
        self.services.budgets.set_psi_trigger_active(active);
    }

    pub fn drf_snapshot(&self) -> Value {
        self.services.budgets.snapshot()
    }

    pub fn control_agent(&self, name: &str, op: &str) -> Reply {
        if !valid_name(name)
            || self.order_budget.reserved(name)
            || self.services.budgets.get_agent(name).is_none()
        {
            return Reply::json(404, json!({"error": "Agent 不存在"}));
        }
        match op {
            "pause" | "resume" => match self
                .services
                .budgets
                .set_existing_agent_paused(name, op == "pause")
            {
                Ok(state) => Reply::json(
                    200,
                    json!({"state": state, "in_flight_policy": "drain_before_release"}),
                ),
                Err(_) => Reply::json(400, json!({"error": "控制操作无效"})),
            },
            "terminate" => {
                if let Some(worker) = &self.services.worker {
                    worker.terminate(name);
                }
                match self.services.budgets.terminate_agent(name) {
                    Ok((acb, _)) => Reply::json(
                        200,
                        json!({
                            "state": acb.state.as_str(),
                            "in_flight_policy": "drain_before_release"
                        }),
                    ),
                    Err(_) => Reply::json(400, json!({"error": "控制操作无效"})),
                }
            }
            _ => Reply::json(400, json!({"error": "控制操作无效"})),
        }
    }

    pub fn model_call(&self, method: &str, body: Value) -> Reply {
        use aios_model_service::client::ClientError;

        let Some(client) = self.services.model.as_ref() else {
            return Reply::json(503, json!({"error": "Model service unavailable"}));
        };
        if !self.order_budget.allows_profile(method, &body) {
            return Reply::json(
                400,
                json!({"error": "NN capacity requires the loopback fixture"}),
            );
        }
        match client.request(method, body, &mut |_| {}, CONTROL_DEADLINE) {
            Ok(value) => Reply::json(200, value),
            Err(ClientError::Remote { code, .. }) if code == "MODEL_SERVICE_BUSY" => {
                Reply::json(400, json!({"error": "Model service has active requests"}))
            }
            Err(ClientError::Remote { code, .. }) if code == "INVALID_PROFILE" => {
                Reply::json(400, json!({"error": "Invalid model profile"}))
            }
            Err(_) => Reply::json(503, json!({"error": "Model service unavailable"})),
        }
    }

    pub fn model_status(&self) -> Option<Value> {
        self.services.model.as_ref().and_then(|client| {
            client
                .request("status", json!({}), &mut |_| {}, Duration::from_secs(2))
                .ok()
        })
    }

    pub fn storage_execute(&self, op: &str, params: &Value) -> io::Result<Value> {
        self.services.storage.execute(op, params)
    }

    pub fn memory_save(&self, body: &Value) -> Result<Value, (u16, &'static str)> {
        let user = body["user_id"].as_str().unwrap_or("default");
        let agent = body["agent_id"]
            .as_str()
            .or_else(|| body["agent"].as_str())
            .unwrap_or("console_agent");
        if !valid_name(user) || !valid_name(agent) {
            return Err((400, "Invalid memory owner or agent"));
        }
        let content = body["content"].as_str().unwrap_or("").trim();
        if content.is_empty() || content.len() > 16 * 1024 {
            return Err((400, "Invalid memory content"));
        }
        let shared = body["shared"].as_bool().unwrap_or(false) || body["policy"] == "shared";
        let keywords: Vec<String> = body["keywords"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .take(12)
                    .collect()
            })
            .unwrap_or_default();
        let tags: Vec<String> = body["tags"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .take(12)
                    .collect()
            })
            .unwrap_or_default();
        let mut memory = self.services.memory.lock();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let note = Note::new(
            id.clone(),
            content.to_owned(),
            user.to_owned(),
            agent.to_owned(),
            shared,
            keywords,
            tags,
            now(),
            mono_ns(),
        );
        let changes = memory
            .add(note, 0.35, 3)
            .map_err(|_| (400, "Memory capacity exceeded"))?;
        Ok(json!({
            "memory_id": id,
            "user_id": user,
            "agent_id": agent,
            "shared": shared,
            "evolved_links": changes.changed.len().saturating_sub(1),
            "evicted": changes.removed,
            "used_bytes": memory.used_bytes(),
        }))
    }

    pub fn memory_summary(&self) -> Value {
        let memory = self.services.memory.lock();
        json!({
            "used_bytes": memory.used_bytes(),
            "users": memory.users(),
            "latest_user": memory.latest_user(),
        })
    }

    pub fn chat_model(
        &self,
        agent: &str,
        query: Value,
        delta: &mut dyn FnMut(&str),
        timeout: Duration,
        cancelled: &CancelHandle,
    ) -> Result<Value, &'static str> {
        use aios_model_service::client::ClientError;
        let model = self.services.model.as_ref().ok_or("模型服务不可用")?;
        let reserved = query["messages"].to_string().len() as u64
            + query["max_new_tokens"].as_u64().unwrap_or(1024);
        let reservation = self
            .services
            .budgets
            .reserve_model_call(agent, reserved)
            .map_err(|_| "会话模型预算耗尽")?;
        let result = model
            .complete_cancellable(query, delta, timeout, cancelled)
            .map_err(|err| match err {
                ClientError::Timeout => "模型响应超时",
                ClientError::Remote { ref code, .. } if code.contains("TIMEOUT") => "模型响应超时",
                ClientError::Unavailable(_) => "模型服务传输中断",
                ClientError::Protocol(_) => "模型服务协议错误",
                _ => "模型请求未完成",
            });
        if let Ok(value) = &result {
            if let Some((input, output)) = confirmed_model_usage(value) {
                reservation.settle(input, output);
            }
        }
        result
    }

    pub fn chat_model_name(&self) -> String {
        self.services
            .model
            .as_ref()
            .and_then(|client| {
                client
                    .request("status", json!({}), &mut |_| {}, Duration::from_secs(2))
                    .ok()
            })
            .and_then(|value| value["model"].as_str().map(str::to_owned))
            .unwrap_or_else(|| "模型服务不可用".into())
    }

    pub fn stop(&self) -> Result<(), Box<dyn Error>> {
        self.scheduler.stop();
        if let Some(client) = &self.services.model {
            client.close(Duration::from_secs(2));
        }
        if let Some(worker) = &self.services.worker {
            worker.close()?;
        }
        Ok(())
    }
}

fn confirmed_model_usage(reply: &Value) -> Option<(u64, u64)> {
    if reply["status_code"] != 200 {
        return None;
    }
    let usage = &reply["usage"];
    let consistent = |primary: &str, compatible: &str| match (
        usage[primary].as_u64(),
        usage[compatible].as_u64(),
    ) {
        (Some(a), Some(b)) if a != b => None,
        (a, b) => a.or(b),
    };
    let input = consistent("input_tokens", "prompt_tokens")?;
    let output = consistent("output_tokens", "completion_tokens")?;
    let total = usage["total_tokens"].as_u64()?;
    (total > 0 && input.checked_add(output) == Some(total)).then_some((input, output))
}

#[cfg(test)]
#[test]
fn confirmed_usage_accepts_chat_completions_counts_and_rejects_conflicts() {
    let reply = json!({
        "status_code": 200,
        "usage": {
            "prompt_tokens": 180,
            "completion_tokens": 85,
            "total_tokens": 265,
        }
    });
    assert_eq!(confirmed_model_usage(&reply), Some((180, 85)));
    let mut malformed = reply.clone();
    malformed["usage"]["input_tokens"] = json!(181);
    assert_eq!(confirmed_model_usage(&malformed), None);
    let mut bad_status = reply;
    bad_status["status_code"] = json!(504);
    assert_eq!(confirmed_model_usage(&bad_status), None);
}

impl Services {
    fn execute(&self, info: SyscallExecInfo) -> SyscallOutcome {
        let body = self.pending.lock().remove(&info.id);
        let Some(body) = body else {
            return SyscallOutcome::error(503, "Request unavailable");
        };
        let data = &body["query_data"];
        let result = match info.target {
            SyscallTarget::Storage => self
                .storage
                .execute(
                    data["operation_type"].as_str().unwrap_or(""),
                    &data["params"],
                )
                .map(response)
                .map_err(|_| (400, "Storage request failed")),
            SyscallTarget::Memory => self.memory(&info.agent_name, &body, data),
            SyscallTarget::Tool => self.tool(&info, data),
            SyscallTarget::Llm => self.llm(&info.agent_name, data, info.time_limit),
        };
        match result {
            Ok(value) => {
                let code = value["status_code"].as_u64().unwrap_or(500) as u16;
                let mut outcome = SyscallOutcome::ok(value);
                outcome.status_code = code;
                outcome.finished = code == 200;
                outcome
            }
            Err((status, error)) => SyscallOutcome::error(status, error),
        }
    }

    fn memory(&self, agent: &str, body: &Value, data: &Value) -> SubsystemResult {
        let user = data["user_id"]
            .as_str()
            .or_else(|| body["user_id"].as_str())
            .unwrap_or("default");
        if !valid_name(user) {
            return Err((400, "Invalid memory owner"));
        }
        let mut memory = self.memory.lock();
        let params = &data["params"];
        match data["operation_type"].as_str() {
            Some("add_memory") => {
                let Some(text) = params["content"]
                    .as_str()
                    .filter(|text| !text.is_empty() && text.len() <= 16 * 1024)
                else {
                    return Err((400, "Invalid memory content"));
                };
                let id = uuid::Uuid::new_v4().simple().to_string();
                let shared = params["metadata"]["policy"] == "shared";
                let note = Note::new(
                    id.clone(),
                    text.to_owned(),
                    user.into(),
                    agent.into(),
                    shared,
                    vec![],
                    vec![],
                    now(),
                    mono_ns(),
                );
                memory
                    .add(note, 0.5, 3)
                    .map_err(|_| (400, "Memory capacity exceeded"))?;
                let mut saved = response(json!("Memory stored"));
                saved["memory_id"] = json!(id);
                Ok(saved)
            }
            Some("get_memory") => {
                let id = params["id"].as_str().unwrap_or("");
                let note = memory.note(id).ok_or((404, "Memory not found"))?;
                if note.user != user || note.agent != agent && !note.shared {
                    return Err((403, "Memory access denied"));
                }
                let value = response(json!({"id":note.id,"content":note.content}));
                memory.touch(id, mono_ns());
                Ok(value)
            }
            _ => Err((400, "Unsupported memory operation")),
        }
    }

    fn tool(&self, info: &SyscallExecInfo, data: &Value) -> SubsystemResult {
        let worker = self.worker.as_ref().ok_or((503, "Worker is unavailable"))?;
        let calls = data["tool_calls"]
            .as_array()
            .filter(|calls| calls.len() == 1)
            .ok_or((400, "Expected one tool call"))?;
        let operation = match calls[0]["name"].as_str() {
            Some("math.calculate" | "math/calculate") => Operation::MathCalculate,
            Some("text.stats" | "text/stats") => Operation::TextStats,
            _ => return Err((400, "Tool is not available through standalone RPC")),
        };
        let limits = ResourceLimits {
            cpu_milli: info.resources.cpu_milli as u32,
            memory_bytes: info.resources.memory_bytes,
            pids: info.resources.pids as u32,
        };
        match worker.run(
            &info.agent_name,
            operation,
            &calls[0]["parameters"],
            Some(limits),
            info.time_limit
                .map_or(3.0, |limit| limit.as_secs_f64().min(3.0)),
            None,
        ) {
            Ok(value) => Ok(response(value)),
            Err(aios_worker::ProcessServiceError::CleanupUnconfirmed { .. }) => {
                if let Some(mark) = self.quarantine.get() {
                    mark(&info.agent_name);
                }
                Err((503, "Worker cleanup unconfirmed; admission closed"))
            }
            Err(aios_worker::ProcessServiceError::DeadlineExceeded) => {
                Err((504, "Worker deadline exceeded"))
            }
            Err(_) => Err((400, "Worker failed")),
        }
    }

    fn llm(&self, agent: &str, data: &Value, remaining: Option<Duration>) -> SubsystemResult {
        use aios_model_service::client::ClientError;
        let model = self
            .model
            .as_ref()
            .ok_or((503, "Model service is unavailable"))?;
        let mut query = data.clone();
        let input_bytes = query["messages"].to_string().len() as u64;
        let output = query["max_new_tokens"]
            .as_u64()
            .unwrap_or(1024)
            .clamp(1, MAX_OUTPUT_TOKENS_CAP);
        let requested = llm_deadline_ms(data);
        let timeout_ms = remaining.map_or(requested, |limit| {
            limit.as_millis().min(u128::from(requested)) as u64
        });
        if timeout_ms == 0 {
            return Err((504, "Model request expired before dispatch"));
        }
        query["max_new_tokens"] = json!(output);
        query["timeout_ms"] = json!(timeout_ms);
        query.as_object_mut().unwrap().retain(|name, _| {
            matches!(
                name.as_str(),
                "messages"
                    | "model"
                    | "tools"
                    | "action_type"
                    | "temperature"
                    | "max_new_tokens"
                    | "reasoning_effort"
                    | "prompt_cache_key"
                    | "thinking_mode"
                    | "routing_profiles"
                    | "seed"
                    | "tool_choice"
                    | "stream"
                    | "timeout_ms"
            )
        });
        let estimated_input = (input_bytes / 4).max(1);
        let reservation = self
            .budgets
            .reserve_model_call(agent, estimated_input + output)
            .map_err(|_| (429, "Model budget exhausted"))?;
        let ipc_deadline = if timeout_ms < requested {
            Duration::from_millis(timeout_ms)
        } else {
            Duration::from_millis(timeout_ms).saturating_add(Duration::from_secs(2))
        };
        let mut value = model
            .request("complete", query, &mut |_| {}, ipc_deadline)
            .map_err(|err| match err {
                ClientError::Timeout => (504, "Model request timed out; no replay"),
                ClientError::Remote { ref code, .. } if code.contains("TIMEOUT") => {
                    (504, "Model request timed out; no replay")
                }
                _ => (502, "Model service failed"),
            })?;
        if let Some((input_tok, output_tok)) = confirmed_model_usage(&value) {
            reservation.settle(input_tok, output_tok);
        }
        let reply = value
            .as_object_mut()
            .ok_or((502, "Invalid model response"))?;
        reply.entry("metadata").or_insert_with(|| json!({}));
        Ok(value)
    }
}

fn response(message: Value) -> Value {
    json!({"response_message":message,"status_code":200,"finished":true,"error":null,"metadata":{}})
}

fn valid_name(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn mono_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}
