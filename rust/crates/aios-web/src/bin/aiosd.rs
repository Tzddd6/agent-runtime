// Crate dependencies include axum, tokio, tower. See THIRD_PARTY_NOTICES.md.
//! Standalone loopback web service for native RPC and durable console records.
#![deny(unsafe_code)]

use aios_harmony::{AdminSafetyCeiling, HarmonyHarnessManager};
use aios_model_service::client::CancelHandle;
use aios_web::{Backend, EventSink, Mode, Reply, Server};
use serde_json::{json, Value};
use std::{env, error::Error, fs, io, path::PathBuf, sync::Arc};
use uuid::Uuid;

#[cfg(target_os = "linux")]
#[path = "aiosd/bundle_dispatch.rs"]
mod bundle_dispatch;
#[path = "aiosd/chat.rs"]
mod chat;
#[path = "aiosd/litecua.rs"]
mod litecua;
#[path = "aiosd/mcp.rs"]
mod mcp;
#[path = "aiosd/native_engineering.rs"]
mod native_engineering;
#[path = "aiosd/order_budget.rs"]
mod order_budget;
#[path = "aiosd/records.rs"]
mod records;
#[path = "aiosd/sdk.rs"]
mod sdk;
#[path = "aiosd/vieg_api.rs"]
mod vieg_api;

struct Options {
    port: u16,
    data_dir: PathBuf,
    policy: String,
    cgroup_root: Option<PathBuf>,
    vieg_cgroup_root: Option<PathBuf>,
    mcp: bool,
}

impl Options {
    fn parse() -> Result<Option<Self>, Box<dyn Error>> {
        let mut options = Self {
            port: 18892,
            data_dir: PathBuf::from("native-web-data"),
            policy: "fifo".into(),
            cgroup_root: None,
            vieg_cgroup_root: None,
            mcp: false,
        };
        let mut args = env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--help" || flag == "-h" {
                println!(
                    "aiosd [--port PORT] [--data-dir DIR] [--policy fifo|rr] [--cgroup-root DIR] [--mcp]"
                );
                return Ok(None);
            }
            if flag == "--mcp" {
                options.mcp = true;
                continue;
            }
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {flag}"))?;
            match flag.as_str() {
                "--port" => options.port = value.parse()?,
                "--data-dir" => options.data_dir = PathBuf::from(value),
                "--policy" if matches!(value.as_str(), "fifo" | "rr") => options.policy = value,
                "--policy" => return Err("policy must be fifo or rr".into()),
                "--cgroup-root" => options.cgroup_root = Some(PathBuf::from(value)),
                "--vieg-cgroup-root" => options.vieg_cgroup_root = Some(PathBuf::from(value)),
                _ => return Err(format!("unknown argument {flag}").into()),
            }
        }
        Ok(Some(options))
    }
}

struct ConsoleRuntime {
    csrf: String,
    policy: String,
    controller: Arc<aios_cgroup::CgroupManager>,
    records: records::Records,
    sdk: Arc<sdk::Sdk>,
    vieg: Arc<vieg_api::ViegRuntime>,
    chat: chat::Chat,
    litecua: litecua::LiteCuaSandbox,
    engineering: Option<Arc<native_engineering::NativeEngineering>>,
    engineering_online: bool,
    harmony: Arc<HarmonyHarnessManager>,
    runtime_psi: Arc<RuntimePsi>,
}

#[cfg(target_os = "linux")]
struct RuntimePsiEvents {
    receiver: std::sync::mpsc::Receiver<aios_proto::PsiTriggerEvent>,
    latest: Option<aios_proto::PsiTriggerEvent>,
}

struct RuntimePsi {
    #[cfg(target_os = "linux")]
    watcher: Option<aios_cgroup::PsiTriggerWatcher>,
    #[cfg(target_os = "linux")]
    events: parking_lot::Mutex<RuntimePsiEvents>,
    error: Option<String>,
}

impl RuntimePsi {
    fn start(controller: &Arc<aios_cgroup::CgroupManager>) -> Self {
        #[cfg(target_os = "linux")]
        {
            let (sender, receiver) = std::sync::mpsc::sync_channel(16);
            let events = parking_lot::Mutex::new(RuntimePsiEvents {
                receiver,
                latest: None,
            });
            let result = if env::var("AIOS_PSI_TRIGGER").as_deref() == Ok("0") {
                Err("disabled by AIOS_PSI_TRIGGER".to_owned())
            } else if let Some(root) = controller.root() {
                let config = aios_proto::PsiTriggerConfig {
                    // Delegated, non-privileged trigger windows are 2 s multiples.
                    window_us: 2_000_000,
                    ..Default::default()
                };
                aios_cgroup::PsiTriggerWatcher::start_with_events(
                    root,
                    config,
                    controller.clone(),
                    std::time::Duration::from_millis(15),
                    sender,
                )
                .map_err(|err| err.to_string())
            } else {
                Err("a delegated cgroup v2 root is required".to_owned())
            };
            match result {
                Ok(watcher) => Self {
                    watcher: Some(watcher),
                    events,
                    error: None,
                },
                Err(error) => Self {
                    watcher: None,
                    events,
                    error: Some(error),
                },
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = controller;
            Self {
                error: Some("PSI triggers require Linux".to_owned()),
            }
        }
    }

    fn active(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Some(watcher) = &self.watcher {
            return watcher.stats().last_error.is_none();
        }
        false
    }

    #[cfg(target_os = "linux")]
    fn last_event(&self) -> Option<aios_proto::PsiTriggerEvent> {
        let mut events = self.events.lock();
        if let Some(observed) = events.receiver.try_iter().last() {
            events.latest = Some(observed);
        }
        events.latest.clone()
    }

    fn recent_level(&self) -> aios_proto::PressureLevel {
        #[cfg(target_os = "linux")]
        if self.active() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_secs_f64());
            if let Some(event) = self.last_event() {
                if (0.0..=(event.window_us as f64 / 1_000_000.0))
                    .contains(&(now - event.triggered_at))
                {
                    return event.level;
                }
            }
        }
        aios_proto::PressureLevel::Nominal
    }

    fn freeze_events(&self) -> Option<u64> {
        #[cfg(target_os = "linux")]
        if let Some(watcher) = &self.watcher {
            let stats = watcher.stats();
            return stats
                .last_error
                .is_none()
                .then_some(stats.psi_freeze_events);
        }
        None
    }

    fn snapshot(&self) -> Value {
        #[cfg(target_os = "linux")]
        if let Some(watcher) = &self.watcher {
            let stats = watcher.stats();
            let active = stats.last_error.is_none();
            return json!({"active": active, "mode": "pollpri", "error": stats.last_error, "stats": stats,
                          "last_event": self.last_event()});
        }
        json!({"active": false, "mode": "unavailable", "error": self.error, "stats": null})
    }
}

pub fn query_param(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

impl Backend for ConsoleRuntime {
    fn subscribe_job_changes(&self) -> Option<tokio::sync::broadcast::Receiver<String>> {
        self.engineering.as_ref().map(|engine| engine.job_changes())
    }

    fn dispatch(&self, method: &str, target: &str, body: Value) -> Reply {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        if let Some(engineering) = &self.engineering {
            if method == "POST" && path == "/api/jobs" {
                return engineering.submit(&body);
            }
            if method == "GET" {
                if let Some(job) = path
                    .strip_prefix("/api/jobs/")
                    .and_then(|id| engineering.status(id))
                {
                    return Reply::json(200, job);
                }
            }
        }
        if let Some(reply) = self.records.dispatch(method, path, query, &body) {
            return reply;
        }
        match (method, path) {
            (method, p) if p.starts_with("/api/v2/") => {
                return self.vieg.dispatch(method, p, query, &body)
            }
            ("POST", "/query") => return self.sdk.query(body),
            ("GET", "/api/chat/status") => {
                return self.chat.status(&self.csrf, &self.records, &self.sdk)
            }
            ("POST", "/api/chat/cancel") => {
                return self
                    .chat
                    .cancel(&body)
                    .map_or_else(chat::ChatError::reply, |turn| Reply::json(200, turn))
            }
            ("POST", "/api/chat/turns") => {
                let quiet: EventSink = Arc::new(|_, _| {});
                return self
                    .chat
                    .turn(
                        &self.records,
                        &self.sdk,
                        &body,
                        &quiet,
                        &CancelHandle::default(),
                    )
                    .map_or_else(chat::ChatError::reply, |turn| Reply::json(200, turn));
            }
            ("GET", "/core/syscalls") => return Reply::json(200, self.sdk.history()),
            ("GET", "/api/model-profiles") => return self.sdk.model_call("profiles", body),
            (
                "POST",
                "/api/model-profiles/save"
                | "/api/model-profiles/select"
                | "/api/model-profiles/remove",
            ) => {
                return self
                    .sdk
                    .model_call(path.rsplit('/').next().unwrap_or_default(), body);
            }
            ("GET", "/api/aios/harmony/status") => {
                let task_type = query_param(query, "task_type")
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "order_service".to_owned());
                if self.harmony.ensure_seed(&task_type).is_err() {
                    return Reply::json(500, json!({"error": "Harmony seed failed"}));
                }
                return match self.harmony.snapshot(&task_type) {
                    Ok(snap) => Reply::json(200, snap),
                    Err(_) => Reply::json(500, json!({"error": "Harmony snapshot unavailable"})),
                };
            }
            ("POST", "/api/aios/harmony/compose") => {
                let task_type = body["task_type"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("order_service");
                let preference = body["preference"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("balanced");
                let allow_canary = body["allow_canary"].as_bool().unwrap_or(false);
                return match self
                    .harmony
                    .select_for_execution(task_type, preference, allow_canary)
                {
                    Ok(policy) => Reply::json(200, policy.to_value()),
                    Err(_) => Reply::json(500, json!({"error": "Harmony compose failed"})),
                };
            }
            ("POST", "/api/aios/harmony/evolve") => {
                let task_type = body["task_type"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("order_service");
                let preference = body["preference"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("balanced");
                let telemetry = if body["telemetry"].is_object() {
                    body["telemetry"].clone()
                } else {
                    json!({})
                };
                let succeeded = body["succeeded"].as_bool().unwrap_or(true);
                let security_ok = body["security_ok"].as_bool().unwrap_or(true);
                let run_id = body["run_id"].as_str();
                let tenant_id = body["tenant_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default");
                let auto_promote_canary = body["auto_promote_canary"].as_bool().unwrap_or(true);
                let Ok(policy) = self.harmony.compose(task_type, preference) else {
                    return Reply::json(500, json!({"error": "Harmony compose failed"}));
                };
                return match self.harmony.evolve_from_runtime_feedback(
                    task_type,
                    &policy,
                    &telemetry,
                    succeeded,
                    security_ok,
                    run_id,
                    tenant_id,
                    auto_promote_canary,
                ) {
                    Ok(res) => Reply::json(200, res),
                    Err(_) => Reply::json(400, json!({"error": "Harmony evolution rejected"})),
                };
            }
            ("POST", "/api/aios/harmony/promote") => {
                let task_type = body["task_type"].as_str().unwrap_or("");
                let candidate_id = body["candidate_id"].as_str().unwrap_or("");
                let run_id = body["run_id"].as_str().unwrap_or("");
                let tenant_id = body["tenant_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("default");
                let policy_sig = body["policy_signature"].as_str();
                let reason = body["reason"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("attested_canary_promotion");
                return match self.harmony.promote_from_attested_run(
                    task_type,
                    candidate_id,
                    run_id,
                    tenant_id,
                    policy_sig,
                    reason,
                ) {
                    Ok((true, cand, msg)) => {
                        let last_promotion = self
                            .harmony
                            .snapshot(task_type)
                            .ok()
                            .and_then(|s| s.get("last_promotion").cloned())
                            .unwrap_or(Value::Null);
                        Reply::json(
                            200,
                            json!({
                                "promoted": true,
                                "reason": msg,
                                "candidate": cand,
                                "last_promotion": last_promotion,
                            }),
                        )
                    }
                    Ok((false, cand, msg)) => Reply::json(
                        409,
                        json!({"promoted": false, "reason": msg, "candidate": cand}),
                    ),
                    Err(_) => Reply::json(500, json!({"error": "Harmony promotion failed"})),
                };
            }
            ("POST", "/api/aios/harmony/rollback") => {
                let task_type = body["task_type"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("order_service");
                let target_generation = body["target_generation"].as_u64().unwrap_or(0);
                return match self.harmony.rollback_to(task_type, target_generation) {
                    Ok(deactivated) => Reply::json(
                        200,
                        json!({
                            "task_type": task_type,
                            "target_generation": target_generation,
                            "deactivated": deactivated,
                        }),
                    ),
                    Err(_) => Reply::json(500, json!({"error": "Harmony rollback failed"})),
                };
            }
            ("POST", "/api/memory/save") => {
                return match self.sdk.memory_save(&body) {
                    Ok(saved) => Reply::json(200, saved),
                    Err((status, msg)) => Reply::json(status, json!({"error": msg})),
                };
            }
            ("GET", "/api/memory") => return Reply::json(200, self.sdk.memory_summary()),
            ("POST", "/api/aios/intent") => {
                let Some(prompt) = body["prompt"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && s.len() <= 4096)
                else {
                    return Reply::json(400, json!({"error": "Invalid intent prompt"}));
                };
                let (op, params) = aios_storage::intent_router::route(prompt);
                return match self.sdk.storage_execute(op, &params) {
                    Ok(res) => {
                        Reply::json(200, json!({"intent": op, "params": params, "result": res}))
                    }
                    Err(err) => Reply::json(400, json!({"error": err.to_string()})),
                };
            }
            ("POST", "/api/aios/litecua") => {
                return match self.litecua.execute(&body) {
                    Ok(res) => Reply::json(200, res),
                    Err(msg) => Reply::json(400, json!({"error": msg})),
                };
            }
            ("GET", "/api/aios/ecosystem") => {
                let ipc = self
                    .engineering
                    .as_ref()
                    .map(|engineering| engineering.ipc_metrics());
                return Reply::json(
                    200,
                    json!({
                        "runtime": concat!("AIOS-Rust-v", env!("CARGO_PKG_VERSION")),
                        "mcp_stdio": mcp::PROTOCOL_VERSION,
                        "subsystems": [
                            {"name": "aios-scheduler", "status": "native_active", "policy": self.policy},
                            {"name": "aios-cgroup", "status": "native_active", "enforcement": self.controller.mode().enforcement()},
                            {"name": "aios-storage", "status": "native_active", "engine": "lsfs_wal_sqlite"},
                            {"name": "aios-memory", "status": "native_active", "engine": "a_mem_lru_k"},
                            {"name": "aios-ipc", "status": if ipc.is_some() { "native_active" } else { "unavailable" }, "acl": ipc.is_some(), "metrics": ipc},
                            {"name": "aios-worker", "status": "native_active"},
                            {"name": "aios-model-service", "status": "native_active", "tls": "rustls"},
                            {"name": "aios-workflow", "status": "native_active", "checkpoint": "wal"},
                            {"name": "aios-harmony", "status": "native_active", "endure_gate": true},
                            {"name": "aios-web", "status": "native_active", "transport": "axum_loopback_csrf"},
                        ],
                        "supported_engineering_projects": native_engineering::SUPPORTED_PROJECTS,
                    }),
                );
            }
            _ => {}
        }
        match (method, path) {
            ("GET", "/core/status") => {
                let mut status = json!({
                    "runtime_available": true,
                    "rpc_available": true,
                    "harmony_available": true,
                    "policy": self.policy,
                    "enforcement": self.controller.mode().enforcement(),
                    "supported_projects": native_engineering::SUPPORTED_PROJECTS,
                    "drf": self.sdk.drf_snapshot(),
                    "psi_preemption": self.runtime_psi.snapshot(),
                });
                if let Some(stats) = self.records.summary_stats() {
                    status["console_summary"] = stats;
                }
                Reply::json(200, status)
            }
            ("GET", "/api/status") => {
                let jobs = self
                    .records
                    .status_jobs()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|job| {
                        let live = if job["status"] == "interrupted" && job["finished"].is_null() {
                            job["id"]
                                .as_str()
                                .and_then(|id| self.engineering.as_ref()?.status(id))
                        } else {
                            None
                        };
                        let selected = live.as_ref().unwrap_or(&job);
                        json!({"id": selected["id"], "preset": selected["preset"],
                               "project": selected["project"],
                               "status": selected["status"], "policy": selected["policy"]})
                    })
                    .collect::<Vec<_>>();
                let model_info = self.sdk.model_status();
                let cpus = std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1);
                Reply::json(
                    200,
                    json!({
                        "csrf": self.csrf,
                        "enforcement": self.controller.mode().enforcement(),
                        "model": model_info,
                        "jobs": jobs,
                        "native_engineering_offline": self.engineering.is_some(),
                        "native_engineering_online": self.engineering_online,
                        "supported_projects": native_engineering::SUPPORTED_PROJECTS,
                        "harmony_available": true,
                        "syscalls": self.sdk.history()["syscalls"],
                        "machine": {
                            "os": env::consts::OS,
                            "arch": env::consts::ARCH,
                            "cpus": cpus,
                        },
                        "kernel_status": {
                            "runtime_available": true,
                            "harmony_available": true,
                            "policy": self.policy,
                        }
                    }),
                )
            }
            ("GET", path) if path.starts_with("/api/jobs/") => {
                Reply::json(404, json!({"error": "工程任务不存在"}))
            }
            ("GET", path) if path.starts_with("/api/chat/conversations/") => {
                Reply::json(404, json!({"error": "对话不存在"}))
            }
            ("POST", "/api/jobs") => Reply::json(503, json!({"error": "此功能尚未接入独立服务"})),
            ("POST", path) if path.starts_with("/api/aios/agents/") => {
                let segs: Vec<&str> = path
                    .trim_start_matches("/api/aios/agents/")
                    .split('/')
                    .collect();
                if segs.len() == 2 && !segs[0].is_empty() && !segs[1].is_empty() {
                    self.sdk.control_agent(segs[0], segs[1])
                } else {
                    Reply::json(404, json!({"error": "此功能尚未接通"}))
                }
            }
            _ => Reply::json(404, json!({"error": "此功能尚未接通"})),
        }
    }

    fn stream(&self, body: Value, emit: EventSink) -> Result<Value, ()> {
        self.stream_with_cancel(body, emit, &CancelHandle::default())
    }

    fn stream_with_cancel(
        &self,
        body: Value,
        emit: EventSink,
        closed: &CancelHandle,
    ) -> Result<Value, ()> {
        match self
            .chat
            .turn(&self.records, &self.sdk, &body, &emit, closed)
        {
            Ok(turn) => Ok(turn),
            Err(err) => {
                emit("rejected", err.event());
                Err(())
            }
        }
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    let _data_lease = data_lease(&options.data_dir)?;
    let data_dir = options.data_dir.canonicalize()?;
    let runtime = Server::runtime()?;
    if options.mcp {
        let sdk = Arc::new(sdk::Sdk::start(
            &data_dir,
            options.cgroup_root,
            options.policy == "rr",
            runtime.handle(),
        )?);
        let mcp_res = mcp::serve_stdio(&sdk);
        let stop_res = sdk.stop();
        mcp_res?;
        stop_res?;
        return Ok(());
    }
    let records = records::Records::open(&data_dir)?;
    let engineering_online = env::var("AIOS_ENGINEERING_ONLINE").as_deref() == Ok("1");
    if engineering_online && options.cgroup_root.is_none() {
        return Err("online engineering requires a delegated cgroup root".into());
    }
    let harmony = Arc::new(HarmonyHarnessManager::open(
        data_dir.join("harmony"),
        AdminSafetyCeiling::default(),
    )?);
    let sdk = Arc::new(sdk::Sdk::start(
        &data_dir,
        options.cgroup_root.clone(),
        options.policy == "rr",
        runtime.handle(),
    )?);
    let controller = match sdk.cgroup_manager() {
        Some(manager) => manager,
        None => Arc::new(aios_cgroup::CgroupManager::new(
            options.cgroup_root.clone(),
            options.cgroup_root.is_some(),
        )?),
    };
    let runtime_psi = Arc::new(RuntimePsi::start(&controller));
    sdk.set_psi_trigger_active(runtime_psi.active());
    let mut engineering = sdk
        .engineering_worker()
        .map(|worker| {
            native_engineering::NativeEngineering::open(
                &data_dir,
                worker,
                records.jobs(),
                runtime.handle().clone(),
            )
        })
        .transpose()?
        .map(|engine| {
            engine
                .with_harmony(Arc::clone(&harmony))
                .with_runtime_psi(Arc::clone(&runtime_psi))
                .with_order_budget(sdk.order_budget)
        });
    if engineering_online {
        let Some(engine) = engineering.take() else {
            return Err("online engineering requires the configured engineering evaluator".into());
        };
        let proposer = Arc::clone(&sdk);
        let ready_sdk = Arc::clone(&sdk);
        engineering = Some(engine.with_model(
            Arc::new(move |agent, query| {
                let seconds = query["timeout_s"]
                    .as_f64()
                    .unwrap_or(90.0)
                    .clamp(0.01, 90.0);
                proposer.chat_model(
                    agent,
                    query,
                    &mut |_| {},
                    std::time::Duration::from_secs_f64(seconds),
                    &CancelHandle::default(),
                )
            }),
            Arc::new(move || {
                ready_sdk
                    .model_status()
                    .is_some_and(|v| v["configured"] == true)
            }),
        ));
    }
    let engineering = engineering.map(Arc::new);
    if let Some(ref eng) = engineering {
        eng.start_dispatcher()?;
        #[cfg(target_os = "linux")]
        bundle_dispatch::start()?;
    }
    let vieg_controller = if let Some(vieg_cg) = options.vieg_cgroup_root {
        Arc::new(aios_cgroup::CgroupManager::new_with_policy(
            Some(vieg_cg),
            true,
            aios_cgroup::OrphanPolicy::PreserveLive,
        )?)
    } else {
        Arc::clone(&controller)
    };
    let vieg = Arc::new(vieg_api::ViegRuntime::open(
        &data_dir,
        runtime.handle().clone(),
        Arc::clone(&sdk),
        vieg_controller,
    )?);
    let csrf = Uuid::new_v4().simple().to_string();
    let backend = Arc::new(ConsoleRuntime {
        csrf: csrf.clone(),
        policy: options.policy,
        controller,
        records,
        sdk,
        vieg,
        chat: chat::Chat::new(),
        litecua: litecua::LiteCuaSandbox::new(),
        engineering,
        engineering_online,
        harmony,
        runtime_psi,
    });
    let server = Server::start_on(
        runtime.handle(),
        options.port,
        Mode::Console,
        csrf,
        backend.clone(),
    )?;
    println!("http://127.0.0.1:{}/console/", server.port());
    io::Write::flush(&mut io::stdout())?;
    let result = runtime.block_on(shutdown_signal());
    backend.chat.shutdown();
    server.shutdown();
    server.wait();
    if let Some(engineering) = &backend.engineering {
        engineering.stop();
    }
    backend.sdk.stop()?;
    result?;
    Ok(())
}

fn data_lease(root: &std::path::Path) -> io::Result<fs::File> {
    let mut directory = fs::DirBuilder::new();
    directory.recursive(true);
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        directory.mode(0o700);
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(0x00200000); // FILE_FLAG_OPEN_REPARSE_POINT
    }
    directory.create(root)?;
    let lease = options.open(root.join(".aiosd.lock"))?;
    let metadata = lease.metadata()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(io::Error::other("invalid data directory lock"));
        }
    }
    if !metadata.is_file() {
        return Err(io::Error::other("invalid data directory lock"));
    }
    lease
        .try_lock()
        .map_err(|err| io::Error::other(format!("cannot acquire data directory lock: {err}")))?;
    Ok(lease)
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("aiosd: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}
