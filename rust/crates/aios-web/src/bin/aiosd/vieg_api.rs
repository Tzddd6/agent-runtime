//! Verifiable Incremental Execution Graph (VIEG) & Agent Execution Object (AEO)
//! `/api/v2/*` runtime surface for `aiosd`.
#![allow(dead_code)]

use aios_cgroup::{AttemptGroup, CgroupManager, SpawnSpec};
use aios_ipc::{Envelope, Mailboxes, Message};
use aios_proto::{sha256_hex, BudgetView, CapabilityHandle, ResourceLimits};
use aios_scheduler::balanced::Feedback;
use aios_scheduler::dispatch::{choose_same_info, Job as SchedulerJob, Resources as SchedResources, Usage as SchedUsage};
use aios_scheduler::resource::ResourceVector;
use aios_storage::context_store::{ContextStore, Error as StorageError};
use aios_storage::side_effect_ledger::SideEffectLedger;
use aios_storage::vec_store::VecStore;
use aios_web::Reply;
use aios_workflow::aeo::{CapabilityRegistry, CapabilityRevokeHook};
use aios_workflow::dag::{DagNodeSpec, TaskState};
use aios_workflow::engine::{
    LeaseBinder, NativeWorkflowEngine, NodeVerifier, SchedulingStrategy, TaskFuture,
    WorkflowContextHook, WorkflowRunOptions, WorkflowTaskExecutor,
};
use bytes::Bytes;
use parking_lot::Mutex;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn validate_identifier(label: &str, value: &str) -> Result<(), Reply> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 128
        || !bytes[0].is_ascii_alphanumeric()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-' || *b == b'.')
        || value.contains("..")
    {
        return Err(Reply::json(
            400,
            json!({"error": format!("Invalid {label} identifier")}),
        ));
    }
    Ok(())
}

fn optional_tenant(body: &Value) -> Result<&str, Reply> {
    let tenant = body["tenant_id"].as_str().unwrap_or("default");
    validate_identifier("tenant_id", tenant)?;
    Ok(tenant)
}

fn storage_reply(err: StorageError) -> Reply {
    match err {
        StorageError::Denied(msg) => Reply::json(403, json!({"error": msg})),
        StorageError::Missing(msg) => Reply::json(404, json!({"error": msg})),
        StorageError::Invalid(msg) => Reply::json(400, json!({"error": msg})),
        StorageError::Io(e) => Reply::json(500, json!({"error": e.to_string()})),
        StorageError::Sqlite(e) => Reply::json(500, json!({"error": e.to_string()})),
        StorageError::Hook(e) => Reply::json(500, json!({"error": e.to_string()})),
    }
}

fn parse_strategy(raw: Option<&str>) -> Result<SchedulingStrategy, Reply> {
    match raw.unwrap_or("drf") {
        "drf" => Ok(SchedulingStrategy::Drf),
        "fifo" => Ok(SchedulingStrategy::Fifo),
        "critical_path" => Ok(SchedulingStrategy::CriticalPath),
        other => Err(Reply::json(
            400,
            json!({"error": format!("Unsupported strategy '{other}'")}),
        )),
    }
}

fn parse_task_state(raw: &str) -> Result<TaskState, Reply> {
    TaskState::from_str(raw).map_err(|msg| Reply::json(400, json!({"error": msg})))
}

fn budget_view_json(view: &BudgetView) -> Value {
    json!({
        "content": view.content,
        "raw_bytes": view.raw_bytes,
        "truncated": view.truncated,
    })
}

struct ViegContextHook {
    store: Arc<Mutex<ContextStore>>,
}

impl WorkflowContextHook for ViegContextHook {
    fn put(
        &self,
        owner_agent: &str,
        data: &Value,
        authorized_agents: &[String],
    ) -> Result<String, String> {
        let raw = serde_json::to_vec(data)
            .map_err(|e| format!("Context serialization failed: {e}"))?;
        let mut guard = self.store.lock();
        #[cfg(target_os = "linux")]
        let res = guard.put_shared(owner_agent, &raw, authorized_agents, &[], None);
        #[cfg(not(target_os = "linux"))]
        let res = guard.put(owner_agent, raw, authorized_agents, &[], None);
        res.map_err(|e| format!("Context put failed: {e:?}"))
    }

    fn build_budget_view(
        &self,
        ctx_id: &str,
        reader_agent: &str,
        byte_budget: usize,
    ) -> Result<Value, String> {
        let view = self
            .store
            .lock()
            .structural_view(ctx_id, reader_agent, byte_budget, None)
            .map_err(|e| format!("Context view failed: {e:?}"))?;
        Ok(budget_view_json(&view))
    }

    fn grant_access(
        &self,
        ctx_id: &str,
        owner_agent: &str,
        target_agent: &str,
    ) -> Result<(), String> {
        self.store
            .lock()
            .grant(&[ctx_id.to_owned()], owner_agent, target_agent, false, None)
            .map_err(|e| format!("Context grant failed: {e:?}"))
    }

    fn grant_inherited_access(
        &self,
        ctx_id: &str,
        grantor: &str,
        target: &str,
    ) -> Result<(), String> {
        self.store
            .lock()
            .grant(&[ctx_id.to_owned()], grantor, target, true, None)
            .map_err(|e| format!("Context inherited grant failed: {e:?}"))
    }
}

struct ViegVerifier;

impl NodeVerifier for ViegVerifier {
    fn version(&self) -> &str {
        "vieg-verifier-v1"
    }

    fn verify(&self, spec: &DagNodeSpec, output: &Value) -> Result<String, String> {
        if output.is_null() {
            return Err(format!("Verifier rejected null output for '{}'", spec.id));
        }
        if output.get("verifier_reject").and_then(Value::as_bool) == Some(true)
            || output.get("ok").and_then(Value::as_bool) == Some(false)
        {
            return Err(format!(
                "Verifier rejected invalid result payload for '{}'",
                spec.id
            ));
        }
        let canonical = serde_json::to_vec(output)
            .map_err(|e| format!("Verifier canonicalization failed for '{}': {e}", spec.id))?;
        Ok(sha256_hex(&canonical))
    }
}

struct ViegRevokeHook {
    mailboxes: Arc<Mailboxes>,
    active_pids: Mutex<HashMap<u32, Option<String>>>,
    terminated_pids: Mutex<Vec<u32>>,
}

impl ViegRevokeHook {
    fn track_pid(&self, pid: u32) {
        self.active_pids.lock().entry(pid).or_insert(None);
    }

    fn track_pid_cgroup(&self, pid: u32, cgroup_path: Option<String>) {
        self.active_pids.lock().insert(pid, cgroup_path);
    }

    fn untrack_pid(&self, pid: u32) {
        self.active_pids.lock().remove(&pid);
    }

    fn take_terminated(&self, since_len: usize) -> Vec<u32> {
        let guard = self.terminated_pids.lock();
        guard.iter().skip(since_len).copied().collect()
    }

    fn terminated_len(&self) -> usize {
        self.terminated_pids.lock().len()
    }
}

impl CapabilityRevokeHook for ViegRevokeHook {
    fn on_revoke(&self, handle: &CapabilityHandle) -> Result<(), String> {
        if handle.ipc_token_id.is_some() {
            self.mailboxes
                .revoke_scoped(&handle.tenant_id, &handle.agent);
        }
        if let Some(pid) = handle.pid {
            let entry = self.active_pids.lock().remove(&pid);
            if entry.is_some() {
                if let Some(Some(cg)) = entry {
                    let kill_file = Path::new(&cg).join("cgroup.kill");
                    if kill_file.exists() {
                        let _ = std::fs::write(kill_file, "1");
                    }
                }
                let _ = aios_cgroup::kill_pid(pid);
                let _ = aios_cgroup::wait_pid(pid, Some(Duration::from_millis(500)));
                self.terminated_pids.lock().push(pid);
            }
        }
        Ok(())
    }
}

/// Shared VIEG/AEO runtime mounted inside `aiosd`.
pub struct ViegRuntime {
    runtime: tokio::runtime::Handle,
    sdk: Arc<super::sdk::Sdk>,
    controller: Arc<CgroupManager>,
    context_store: Arc<Mutex<ContextStore>>,
    vec_store: Arc<VecStore>,
    side_effect_ledger: Arc<SideEffectLedger>,
    mailboxes: Arc<Mailboxes>,
    capability_registry: CapabilityRegistry,
    revoke_hook: Arc<ViegRevokeHook>,
    engine: NativeWorkflowEngine,
    budget_conn: Mutex<Connection>,
    shared_lease_contexts: Mutex<HashMap<String, (String, String, String)>>,
    data_dir: PathBuf,
}

impl ViegRuntime {
    pub fn open(
        data_dir: &Path,
        runtime: tokio::runtime::Handle,
        sdk: Arc<super::sdk::Sdk>,
        controller: Arc<CgroupManager>,
    ) -> Result<Self, Box<dyn Error>> {
        let root = data_dir.join("vieg");
        std::fs::create_dir_all(&root)?;
        let context_store = Arc::new(Mutex::new(
            ContextStore::open(&root.join("context"), 4096, 256, true)
                .map_err(|e| format!("ContextStore open failed: {e:?}"))?,
        ));
        let vec_store = Arc::new(
            VecStore::open(&root.join("vec.sqlite3"))
                .map_err(|e| format!("VecStore open failed: {e:?}"))?,
        );
        let side_effect_ledger = Arc::new(
            SideEffectLedger::open(&root.join("side_effects.sqlite3"))
                .map_err(|e| format!("SideEffectLedger open failed: {e:?}"))?,
        );
        let mailboxes = Arc::new(Mailboxes::open_durable(root.join("ipc.wal.jsonl"), true)?);
        let revoke_hook = Arc::new(ViegRevokeHook {
            mailboxes: Arc::clone(&mailboxes),
            active_pids: Mutex::new(HashMap::new()),
            terminated_pids: Mutex::new(Vec::new()),
        });
        let capability_registry =
            CapabilityRegistry::new().with_hook(Arc::clone(&revoke_hook) as Arc<dyn CapabilityRevokeHook>);
        let engine = NativeWorkflowEngine::new(
            sdk.budgets(),
            Arc::new(AtomicBool::new(true)),
            Some(root.join("checkpoints")),
        )
        .map_err(|e| format!("WorkflowEngine init failed: {e}"))?
        .with_context_hook(Arc::new(ViegContextHook {
            store: Arc::clone(&context_store),
        }))
        .with_vec_store(Arc::clone(&vec_store))
        .with_side_effect_ledger(Arc::clone(&side_effect_ledger))
        .with_capability_registry(capability_registry.clone())
        .with_verifier(Arc::new(ViegVerifier));

        let budget_conn = Connection::open(root.join("tenant_budgets.sqlite3"))?;
        budget_conn.busy_timeout(Duration::from_secs(5))?;
        budget_conn.pragma_update(None, "journal_mode", "WAL")?;
        budget_conn.pragma_update(None, "synchronous", "FULL")?;
        budget_conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tenant_budgets (
                tenant_id TEXT PRIMARY KEY,
                max_calls INTEGER NOT NULL,
                max_tokens INTEGER NOT NULL,
                cpu_milli INTEGER,
                memory_bytes INTEGER,
                pids INTEGER,
                updated_at REAL NOT NULL
            );",
        )?;
        {
            let mut stmt = budget_conn.prepare(
                "SELECT tenant_id, max_calls, max_tokens, cpu_milli, memory_bytes, pids
                 FROM tenant_budgets",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                ))
            })?;
            for item in rows {
                let (tid, max_calls, max_tokens, cpu_opt, mem_opt, pids_opt) = item?;
                let resources = match (cpu_opt, mem_opt, pids_opt) {
                    (Some(c), Some(m), Some(p)) => Some(ResourceVector::new(
                        c.max(1) as u64,
                        m.max(1) as u64,
                        p.max(1) as u64,
                    )),
                    _ => None,
                };
                sdk.budgets().set_tenant_budget(
                    &tid,
                    max_calls.max(0) as u64,
                    max_tokens.max(0) as u64,
                    resources,
                );
            }
        }

        Ok(Self {
            runtime,
            sdk,
            controller,
            context_store,
            vec_store,
            side_effect_ledger,
            mailboxes,
            capability_registry,
            revoke_hook,
            engine,
            budget_conn: Mutex::new(budget_conn),
            shared_lease_contexts: Mutex::new(HashMap::new()),
            data_dir: root,
        })
    }

    pub fn dispatch(self: &Arc<Self>, method: &str, path: &str, query: &str, body: &Value) -> Reply {
        match (method, path) {
            ("POST", "/api/v2/workflows/run") => self.handle_workflow_run(body),
            ("POST", "/api/v2/workflows/admit-batch") => self.handle_workflow_admit_batch(body),
            ("POST", "/api/v2/workflows/reconcile") => self.handle_workflow_reconcile(body),
            ("POST", "/api/v2/workflows/resolve-manual") => self.handle_resolve_manual(body),
            ("GET", "/api/v2/workflows/status") => self.handle_workflow_status(query),
            ("GET", "/api/v2/capabilities") => self.handle_capabilities_list(query),
            ("POST", "/api/v2/capabilities/revoke") => self.handle_capability_revoke(body),
            ("POST", "/api/v2/capabilities/revoke-epoch") => self.handle_revoke_epoch(body, false),
            ("GET", "/api/v2/tenants/budget") => self.handle_tenant_budget_get(query),
            ("POST", "/api/v2/tenants/budget") => self.handle_tenant_budget_set(body),
            ("POST", "/api/v2/tenants/revoke-epoch") => self.handle_revoke_epoch(body, true),
            ("POST", "/api/v2/context/put") => self.handle_context_put(body),
            ("POST", "/api/v2/context/get") => self.handle_context_get(body),
            ("POST", "/api/v2/context/view") => self.handle_context_view(body),
            ("POST", "/api/v2/context/grant") => self.handle_context_grant(body),
            ("POST", "/api/v2/context/revoke") => self.handle_context_revoke(body),
            ("POST", "/api/v2/context/revoke-epoch") => self.handle_context_revoke_epoch(body),
            ("POST", "/api/v2/context/open-shared-lease") => self.handle_context_open_shared_lease(body),
            ("POST", "/api/v2/context/revoke-lease") => self.handle_context_revoke_lease(body),
            ("POST", "/api/v2/ipc/issue-token") => self.handle_ipc_issue_token(body),
            ("POST", "/api/v2/ipc/revoke-token") => self.handle_ipc_revoke_token(body),
            ("POST", "/api/v2/ipc/send") => self.handle_ipc_send(body),
            ("POST", "/api/v2/ipc/receive") => self.handle_ipc_receive(body),
            ("POST", "/api/v2/ipc/ack") => self.handle_ipc_ack(body),
            ("GET", "/api/v2/vec/stats") => self.handle_vec_stats(),
            ("GET", "/api/v2/vec/audit-log") => self.handle_vec_audit_log_query(query),
            ("POST", "/api/v2/vec/audit-log") => self.handle_vec_audit_log_body(body),
            ("POST", "/api/v2/vec/invalidate") => self.handle_vec_invalidate(body),
            ("GET", "/api/v2/side-effects") => self.handle_side_effect_get(query),
            _ => Reply::json(404, json!({"error": "Unknown /api/v2 route"})),
        }
    }

    fn handle_workflow_run(self: &Arc<Self>, body: &Value) -> Reply {
        let workflow_id = body["workflow_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("wf_{}", &Uuid::new_v4().simple().to_string()[..12]));
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t.to_owned(),
            Err(reply) => return reply,
        };
        let tasks: Vec<DagNodeSpec> = match serde_json::from_value(body["tasks"].clone()) {
            Ok(list) => list,
            Err(err) => {
                return Reply::json(400, json!({"error": format!("Invalid workflow tasks: {err}")}))
            }
        };
        if tasks.is_empty() {
            return Reply::json(400, json!({"error": "Workflow tasks must be non-empty"}));
        }
        let strategy = match parse_strategy(body["strategy"].as_str()) {
            Ok(s) => s,
            Err(reply) => return reply,
        };
        let max_workers = body["max_workers"].as_u64().unwrap_or(4).clamp(1, 32) as usize;
        let byte_budget_per_dep = body["byte_budget_per_dep"]
            .as_u64()
            .unwrap_or(512)
            .clamp(32, 65_536) as usize;
        let replayable: HashSet<String> = body["replayable_tasks"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();

        let resume = body["resume"].as_bool().unwrap_or(false);
        let options = WorkflowRunOptions {
            resume,
            plan_signature: body["plan_signature"].as_str().map(str::to_owned),
            byte_budget_per_dep,
            max_workers,
            admission_timeout: Duration::from_millis(
                body["admission_timeout_ms"]
                    .as_u64()
                    .unwrap_or(30_000)
                    .clamp(10, 300_000),
            ),
            strategy,
            deadline: body["deadline_ms"].as_u64().map(Duration::from_millis),
            submitted_at: None,
            replayable_tasks: &[],
            tenant_id,
            epoch: body["epoch"].as_u64().unwrap_or(0),
            min_valid_epoch: body["min_valid_epoch"].as_u64().unwrap_or(0),
            incremental_revision: body["incremental_revision"].as_bool().unwrap_or(false),
            reconcile_live: body["reconcile_live"].as_bool().unwrap_or(resume),
            attach_timeout: Duration::from_millis(
                body["attach_timeout_ms"]
                    .as_u64()
                    .unwrap_or(5_000)
                    .clamp(10, 60_000),
            ),
        };

        let executor = Arc::new(ViegTaskExecutor::new(
            workflow_id.clone(),
            options.tenant_id.clone(),
            Arc::clone(self),
        ));
        let res = self.runtime.block_on(
            self.engine
                .run_workflow_with_replayable_tasks(&workflow_id, tasks, options, executor, replayable),
        );
        match res {
            Ok(report) => {
                let vec_stats = self.vec_store_stats_json();
                Reply::json(
                    200,
                    json!({
                        "workflow_id": report.workflow_id,
                        "states": report.states,
                        "graph": report.graph,
                        "attempts": report.attempts,
                        "results": report.results,
                        "context_refs": report.context_refs,
                        "events": report.events,
                        "strategy": report.strategy,
                        "latency_ms": report.latency_ms,
                        "submission_delay_ms": report.submission_delay_ms,
                        "deadline_met": report.deadline_met,
                        "vec_hits": report.vec_hits,
                        "execution_keys": report.execution_keys,
                        "reconcile_decisions": report.reconcile_decisions,
                        "capability_handles": report.capability_handles,
                        "vec_stats": vec_stats,
                    }),
                )
            }
            Err(err) => {
                let code = if err.contains("already running") {
                    409
                } else if err.contains("Invalid") || err.contains("Cycle") {
                    400
                } else {
                    500
                };
                Reply::json(code, json!({"error": err}))
            }
        }
    }

    fn handle_workflow_reconcile(self: &Arc<Self>, body: &Value) -> Reply {
        let Some(workflow_id) = body["workflow_id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing workflow_id"}));
        };
        let tasks: Vec<DagNodeSpec> = match serde_json::from_value(body["tasks"].clone()) {
            Ok(list) => list,
            Err(err) => {
                return Reply::json(400, json!({"error": format!("Invalid workflow tasks: {err}")}))
            }
        };
        let replayable: HashSet<String> = body["replayable_tasks"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let timeout = Duration::from_millis(
            body["attach_timeout_ms"]
                .as_u64()
                .unwrap_or(5_000)
                .clamp(10, 60_000),
        );
        match self
            .runtime
            .block_on(self.engine.reconcile_workflow(workflow_id, &tasks, &replayable, timeout))
        {
            Ok(report) => Reply::json(200, json!(report)),
            Err(err) => Reply::json(400, json!({"error": err})),
        }
    }

    fn handle_resolve_manual(self: &Arc<Self>, body: &Value) -> Reply {
        let Some(workflow_id) = body["workflow_id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing workflow_id"}));
        };
        let Some(task_id) = body["task_id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing task_id"}));
        };
        let state_str = body["target_state"].as_str().unwrap_or("succeeded");
        let target_state = match parse_task_state(state_str) {
            Ok(s) => s,
            Err(reply) => return reply,
        };
        let result_override = body.get("result_override").filter(|v| !v.is_null()).cloned();
        let side_effect_key = body["side_effect_key"].as_str();
        match self.runtime.block_on(self.engine.resolve_manual_task(
            workflow_id,
            task_id,
            target_state,
            result_override,
            side_effect_key,
        )) {
            Ok(_snapshot) => Reply::json(
                200,
                json!({
                    "resolved": true,
                    "workflow_id": workflow_id,
                    "task_id": task_id,
                    "target_state": target_state.as_str(),
                }),
            ),
            Err(err) => Reply::json(400, json!({"error": err})),
        }
    }

    fn handle_workflow_status(self: &Arc<Self>, query: &str) -> Reply {
        let Some(workflow_id) = super::query_param(query, "workflow_id").filter(|s| !s.is_empty())
        else {
            return Reply::json(400, json!({"error": "Missing workflow_id query param"}));
        };
        if let Some(snapshot) = self.engine.graph(&workflow_id) {
            return Reply::json(200, json!({"source": "live", "graph": *snapshot}));
        }
        match self.engine.checkpoint_store().load_checkpoint(&workflow_id) {
            Ok(Some(cp)) => Reply::json(
                200,
                json!({
                    "source": "checkpoint",
                    "workflow_id": workflow_id,
                    "plan_signature": cp.plan_signature,
                    "states": cp.states,
                    "attempts": cp.attempts,
                    "results": cp.results,
                    "context_refs": cp.context_refs,
                    "leases": cp.leases,
                }),
            ),
            Ok(None) => Reply::json(404, json!({"error": "Workflow not found"})),
            Err(err) => Reply::json(500, json!({"error": err})),
        }
    }

    fn handle_capabilities_list(&self, query: &str) -> Reply {
        let tenant =
            super::query_param(query, "tenant_id").unwrap_or_else(|| "default".to_owned());
        if let Err(reply) = validate_identifier("tenant_id", &tenant) {
            return reply;
        }
        let handles = self.capability_registry.list_for_tenant(&tenant);
        Reply::json(200, json!({"tenant_id": tenant, "handles": handles}))
    }

    fn handle_capability_revoke(&self, body: &Value) -> Reply {
        let Some(handle_id) = body["handle_id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing handle_id"}));
        };
        if let Some(expected_tenant) = body["tenant_id"].as_str() {
            if let Err(reply) = validate_identifier("tenant_id", expected_tenant) {
                return reply;
            }
            if let Some(existing) = self.capability_registry.get(handle_id) {
                if existing.tenant_id != expected_tenant {
                    return Reply::json(
                        403,
                        json!({"error": "Cross-tenant capability revocation denied"}),
                    );
                }
            }
        }
        match self.capability_registry.revoke(handle_id) {
            Ok(Some(handle)) => Reply::json(200, json!({"revoked": true, "handle": handle})),
            Ok(None) => Reply::json(404, json!({"error": "Capability handle not found"})),
            Err(err) => Reply::json(500, json!({"error": err})),
        }
    }

    fn handle_revoke_epoch(&self, body: &Value, include_vec_and_context: bool) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let max_epoch = body["max_epoch"].as_u64().unwrap_or(0);
        let revoked_handles = match self
            .capability_registry
            .revoke_tenant_epoch(tenant_id, max_epoch)
        {
            Ok(handles) => handles,
            Err(err) => return Reply::json(500, json!({"error": err})),
        };
        let (vec_invalidated, context_revoked) = if include_vec_and_context {
            let v = match self.vec_store.invalidate_tenant_epoch(tenant_id, max_epoch) {
                Ok(n) => n,
                Err(err) => return storage_reply(err),
            };
            let c = match self.context_store.lock().revoke_epoch(tenant_id, max_epoch) {
                Ok(n) => n,
                Err(err) => return storage_reply(err),
            };
            (v, c)
        } else {
            (0, 0)
        };
        Reply::json(
            200,
            json!({
                "tenant_id": tenant_id,
                "max_epoch": max_epoch,
                "revoked_capabilities": revoked_handles.len(),
                "vec_invalidated": vec_invalidated,
                "context_revoked": context_revoked,
                "handles": revoked_handles,
            }),
        )
    }

    fn handle_tenant_budget_get(&self, query: &str) -> Reply {
        let tenant_id =
            super::query_param(query, "tenant_id").unwrap_or_else(|| "default".to_owned());
        if let Err(reply) = validate_identifier("tenant_id", &tenant_id) {
            return reply;
        }
        match self.sdk.budgets().get_tenant_budget(&tenant_id) {
            Some(budget) => Reply::json(
                200,
                json!({
                    "configured": true,
                    "tenant_id": tenant_id,
                    "max_calls": budget.max_model_calls,
                    "calls_used": budget.model_calls_used,
                    "max_tokens": budget.max_tokens,
                    "tokens_used": budget.tokens_used,
                }),
            ),
            None => Reply::json(
                200,
                json!({"configured": false, "tenant_id": tenant_id}),
            ),
        }
    }

    fn handle_tenant_budget_set(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let max_calls = body["max_calls"].as_u64().unwrap_or(1_000);
        let max_tokens = body["max_tokens"].as_u64().unwrap_or(1_000_000);
        let resources = if body.get("cpu_milli").is_some()
            || body.get("memory_bytes").is_some()
            || body.get("pids").is_some()
        {
            Some(ResourceVector::new(
                body["cpu_milli"].as_u64().unwrap_or(2000),
                body["memory_bytes"]
                    .as_u64()
                    .unwrap_or(512 * 1024 * 1024),
                body["pids"].as_u64().unwrap_or(32),
            ))
        } else {
            None
        };
        let budget = self
            .sdk
            .budgets()
            .set_tenant_budget(tenant_id, max_calls, max_tokens, resources);
        if let Some(conn) = self.budget_conn.try_lock() {
            let _ = conn.execute(
                "INSERT INTO tenant_budgets(tenant_id, max_calls, max_tokens, cpu_milli, memory_bytes, pids, updated_at)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(tenant_id) DO UPDATE SET
                   max_calls = excluded.max_calls,
                   max_tokens = excluded.max_tokens,
                   cpu_milli = excluded.cpu_milli,
                   memory_bytes = excluded.memory_bytes,
                   pids = excluded.pids,
                   updated_at = excluded.updated_at",
                params![
                    tenant_id,
                    max_calls as i64,
                    max_tokens as i64,
                    resources.map(|r| r.cpu_milli as i64),
                    resources.map(|r| r.memory_bytes as i64),
                    resources.map(|r| r.pids as i64),
                    now_unix_secs(),
                ],
            );
        } else {
            let conn = self.budget_conn.lock();
            let _ = conn.execute(
                "INSERT INTO tenant_budgets(tenant_id, max_calls, max_tokens, cpu_milli, memory_bytes, pids, updated_at)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(tenant_id) DO UPDATE SET
                   max_calls = excluded.max_calls,
                   max_tokens = excluded.max_tokens,
                   cpu_milli = excluded.cpu_milli,
                   memory_bytes = excluded.memory_bytes,
                   pids = excluded.pids,
                   updated_at = excluded.updated_at",
                params![
                    tenant_id,
                    max_calls as i64,
                    max_tokens as i64,
                    resources.map(|r| r.cpu_milli as i64),
                    resources.map(|r| r.memory_bytes as i64),
                    resources.map(|r| r.pids as i64),
                    now_unix_secs(),
                ],
            );
        }
        Reply::json(
            200,
            json!({
                "tenant_id": tenant_id,
                "max_calls": budget.max_model_calls,
                "calls_used": budget.model_calls_used,
                "max_tokens": budget.max_tokens,
                "tokens_used": budget.tokens_used,
            }),
        )
    }

    fn handle_workflow_admit_batch(self: &Arc<Self>, body: &Value) -> Reply {
        let policy = body["policy"].as_str().unwrap_or("joint2");
        if !aios_scheduler::dispatch::POLICIES.contains(&policy) {
            return Reply::json(
                400,
                json!({"error": format!("Unsupported admission policy '{policy}'")}),
            );
        }
        let cap_cpu = body["capacity"]["cpu_milli"].as_u64().unwrap_or(2000).max(1);
        let cap_mem = body["capacity"]["memory_mib"].as_u64().unwrap_or(1024).max(1);
        let cap_calls = body["capacity"]["calls"].as_u64().unwrap_or(32).max(1);
        let capacity: SchedResources = [cap_cpu, cap_mem, cap_calls];
        let execute_live = body["execute_live"].as_bool().unwrap_or(true);
        let Some(jobs_arr) = body["jobs"].as_array() else {
            return Reply::json(400, json!({"error": "Missing jobs array"}));
        };
        if jobs_arr.is_empty() || jobs_arr.len() > 128 {
            return Reply::json(400, json!({"error": "jobs length must be between 1 and 128"}));
        }

        struct BatchJobSpec {
            sched: SchedulerJob,
            workflow_body: Option<Value>,
            deferred_rounds: u64,
            defer_reasons: Vec<String>,
            arrival_instant_ms: u64,
        }

        let mut pending: Vec<BatchJobSpec> = Vec::with_capacity(jobs_arr.len());
        let mut seen_ids = HashSet::new();
        for raw in jobs_arr {
            let Some(id) = raw["id"].as_str().filter(|s| !s.is_empty()) else {
                return Reply::json(400, json!({"error": "Each batch job requires a non-empty id"}));
            };
            if let Err(reply) = validate_identifier("job.id", id) {
                return reply;
            }
            if !seen_ids.insert(id.to_owned()) {
                return Reply::json(400, json!({"error": format!("Duplicate job id '{id}'")}));
            }
            let tenant = raw["tenant_id"].as_str().unwrap_or("default");
            if let Err(reply) = validate_identifier("tenant_id", tenant) {
                return reply;
            }
            let arrival = raw["arrival_ms"].as_u64().unwrap_or(0);
            let duration = raw["estimated_duration_ms"].as_u64().unwrap_or(200).max(1);
            let deadline = raw["deadline_ms"].as_u64().unwrap_or(arrival + duration * 10);
            let cpu = raw["cpu_milli"].as_u64().unwrap_or(250).max(1);
            let memory = raw["memory_mib"].as_u64().unwrap_or(64).max(1);
            let calls = raw["estimated_calls"].as_u64().unwrap_or(1);
            let vec_saved_calls = raw["vec_saved_calls"].as_u64().unwrap_or(0);
            let vec_saved_duration_ms = raw["vec_saved_duration_ms"].as_u64().unwrap_or(0);
            let workflow_body = raw.get("workflow").filter(|v| v.is_object()).cloned();
            if let Some(ref wf) = workflow_body {
                if serde_json::from_value::<Vec<DagNodeSpec>>(wf["tasks"].clone()).is_err() {
                    return Reply::json(
                        400,
                        json!({"error": format!("Job '{id}' workflow.tasks is invalid")}),
                    );
                }
            }
            pending.push(BatchJobSpec {
                sched: SchedulerJob {
                    id: id.to_owned(),
                    tenant: tenant.to_owned(),
                    arrival,
                    deadline,
                    duration,
                    cpu,
                    memory,
                    calls,
                    vec_saved_calls,
                    vec_saved_duration_ms,
                },
                workflow_body,
                deferred_rounds: 0,
                defer_reasons: Vec::new(),
                arrival_instant_ms: arrival,
            });
        }

        struct LiveOutcome {
            id: String,
            tenant: String,
            cpu: u64,
            memory: u64,
            deadline: u64,
            ok: bool,
            payload: Value,
        }

        let rt_self = Arc::clone(self);
        let policy_owned = policy.to_owned();
        let summary = self.runtime.block_on(async move {
            let origin = Instant::now();
            let mut free: SchedResources = capacity;
            let mut usage: SchedUsage = BTreeMap::new();
            let mut feedback = Feedback::default();
            let mut in_flight: tokio::task::JoinSet<LiveOutcome> = tokio::task::JoinSet::new();
            let mut dispatch_seq = 0usize;
            let mut decisions: Vec<Value> = Vec::with_capacity(pending.len());
            let mut workflow_results: serde_json::Map<String, Value> = serde_json::Map::new();
            let mut admitted_count = 0u64;
            let mut on_time_count = 0u64;
            let mut late_count = 0u64;
            let mut failed_count = 0u64;
            let mut rejected_budget_count = 0u64;
            let mut rejected_deadline_count = 0u64;
            let mut deferred_events_count = 0u64;
            let mut tenant_on_time: BTreeMap<String, u64> = BTreeMap::new();
            let mut tenant_total: BTreeMap<String, u64> = BTreeMap::new();
            let mut in_flight_meta: HashMap<String, (usize, u64, u64, u64, Vec<String>)> =
                HashMap::new();

            for item in &pending {
                *tenant_total.entry(item.sched.tenant.clone()).or_default() += 1;
                tenant_on_time.entry(item.sched.tenant.clone()).or_default();
            }

            while !pending.is_empty() || !in_flight.is_empty() {
                let now_ms = origin.elapsed().as_millis() as u64;

                // Reject arrived jobs whose nonrenewable calls exceed remaining call quota
                // or whose effective duration can no longer meet their deadline.
                let mut keep = Vec::with_capacity(pending.len());
                for item in pending {
                    if item.sched.arrival <= now_ms {
                        let eff_calls = item.sched.effective_calls();
                        let eff_dur = item.sched.effective_duration();
                        if eff_calls > free[2] {
                            rejected_budget_count += 1;
                            decisions.push(json!({
                                "id": item.sched.id,
                                "tenant_id": item.sched.tenant,
                                "policy": policy_owned,
                                "status": "rejected_budget",
                                "reason": format!("effective_calls ({eff_calls}) > remaining_call_quota ({})", free[2]),
                                "arrival_ms": item.arrival_instant_ms,
                                "deadline_ms": item.sched.deadline,
                                "deferred_rounds": item.deferred_rounds,
                                "defer_reasons": item.defer_reasons,
                            }));
                            continue;
                        }
                        if item.sched.cpu > capacity[0]
                            || item.sched.memory > capacity[1]
                            || eff_dur > item.sched.deadline.saturating_sub(now_ms)
                        {
                            rejected_deadline_count += 1;
                            decisions.push(json!({
                                "id": item.sched.id,
                                "tenant_id": item.sched.tenant,
                                "policy": policy_owned,
                                "status": "rejected_deadline",
                                "reason": "deadline_or_capacity_unachievable",
                                "arrival_ms": item.arrival_instant_ms,
                                "deadline_ms": item.sched.deadline,
                                "at_ms": now_ms,
                                "deferred_rounds": item.deferred_rounds,
                                "defer_reasons": item.defer_reasons,
                            }));
                            continue;
                        }
                    }
                    keep.push(item);
                }
                pending = keep;

                let ready_sched: Vec<SchedulerJob> = pending
                    .iter()
                    .filter(|p| p.sched.arrival <= now_ms)
                    .map(|p| p.sched.clone())
                    .collect();

                if !ready_sched.is_empty() {
                    let (chosen_ids, plan) = choose_same_info(
                        &policy_owned,
                        now_ms,
                        &ready_sched,
                        free,
                        capacity,
                        &usage,
                        &feedback,
                    );
                    let chosen_set: HashSet<String> = chosen_ids.iter().cloned().collect();
                    if !chosen_set.is_empty() {
                        for item in &mut pending {
                            if item.sched.arrival <= now_ms && !chosen_set.contains(&item.sched.id) {
                                item.deferred_rounds += 1;
                                deferred_events_count += 1;
                                let why = if item.sched.cpu > free[0] || item.sched.memory > free[1] {
                                    "queued_insufficient_cpu_or_memory".to_owned()
                                } else {
                                    format!("deferred_by_{policy_owned}_for_higher_utility_batch")
                                };
                                if item.defer_reasons.len() < 8 {
                                    item.defer_reasons.push(why);
                                }
                            }
                        }
                        let mut launched_now = Vec::new();
                        let mut remaining = Vec::with_capacity(pending.len());
                        for item in pending {
                            if chosen_set.contains(&item.sched.id) {
                                launched_now.push(item);
                            } else {
                                remaining.push(item);
                            }
                        }
                        pending = remaining;
                        launched_now.sort_by_key(|item| {
                            chosen_ids
                                .iter()
                                .position(|cid| cid == &item.sched.id)
                                .unwrap_or(usize::MAX)
                        });
                        for item in launched_now {
                            let j = &item.sched;
                            let eff_calls = j.effective_calls();
                            free[0] = free[0].saturating_sub(j.cpu);
                            free[1] = free[1].saturating_sub(j.memory);
                            free[2] = free[2].saturating_sub(eff_calls);
                            let t_used = usage.entry(j.tenant.clone()).or_default();
                            t_used[0] = t_used[0].saturating_add(j.cpu);
                            t_used[1] = t_used[1].saturating_add(j.memory);
                            t_used[2] = t_used[2].saturating_add(eff_calls);

                            let pred = plan.estimates.get(&j.id).copied().unwrap_or(j.effective_duration());
                            let crowded = free[0] < capacity[0] / 2 || free[1] < capacity[1] / 2;
                            feedback.started(j, now_ms, pred, crowded);
                            dispatch_seq += 1;
                            let seq = dispatch_seq;
                            let queue_wait = now_ms.saturating_sub(item.arrival_instant_ms);
                            in_flight_meta.insert(
                                j.id.clone(),
                                (seq, now_ms, queue_wait, item.deferred_rounds, item.defer_reasons.clone()),
                            );

                            let job_id = j.id.clone();
                            let tenant_id = j.tenant.clone();
                            let cpu = j.cpu;
                            let memory = j.memory;
                            let deadline = j.deadline;
                            let sim_dur = j.effective_duration();
                            let wf_body = item.workflow_body;
                            let rt_clone = Arc::clone(&rt_self);
                            in_flight.spawn(async move {
                                if execute_live {
                                    if let Some(wf) = wf_body {
                                        let wf_id = wf["workflow_id"]
                                            .as_str()
                                            .filter(|s| !s.is_empty())
                                            .map(str::to_owned)
                                            .unwrap_or_else(|| format!("admit_{job_id}_{seq}"));
                                        let tasks: Vec<DagNodeSpec> =
                                            serde_json::from_value(wf["tasks"].clone())
                                                .unwrap_or_default();
                                        let options = WorkflowRunOptions {
                                            resume: wf["resume"].as_bool().unwrap_or(false),
                                            tenant_id: tenant_id.clone(),
                                            epoch: wf["epoch"].as_u64().unwrap_or(0),
                                            min_valid_epoch: wf["min_valid_epoch"].as_u64().unwrap_or(0),
                                            incremental_revision: wf["incremental_revision"]
                                                .as_bool()
                                                .unwrap_or(false),
                                            max_workers: wf["max_workers"].as_u64().unwrap_or(4).clamp(1, 32)
                                                as usize,
                                            ..Default::default()
                                        };
                                        let executor = Arc::new(ViegTaskExecutor::new(
                                            wf_id.clone(),
                                            tenant_id.clone(),
                                            Arc::clone(&rt_clone),
                                        ));
                                        match rt_clone
                                            .engine
                                            .run_workflow(&wf_id, tasks, options, executor)
                                            .await
                                        {
                                            Ok(rep) => {
                                                let ok = !rep.states.values().any(|s| {
                                                    matches!(
                                                        s.as_str(),
                                                        "failed"
                                                            | "manual_review"
                                                            | "unschedulable"
                                                            | "isolated_skipped"
                                                    )
                                                });
                                                return LiveOutcome {
                                                    id: job_id,
                                                    tenant: tenant_id,
                                                    cpu,
                                                    memory,
                                                    deadline,
                                                    ok,
                                                    payload: json!({
                                                        "workflow_id": rep.workflow_id,
                                                        "states": rep.states,
                                                        "results": rep.results,
                                                        "vec_hits": rep.vec_hits,
                                                        "latency_ms": rep.latency_ms,
                                                    }),
                                                };
                                            }
                                            Err(err) => {
                                                return LiveOutcome {
                                                    id: job_id,
                                                    tenant: tenant_id,
                                                    cpu,
                                                    memory,
                                                    deadline,
                                                    ok: false,
                                                    payload: json!({"error": err}),
                                                };
                                            }
                                        }
                                    }
                                }
                                tokio::time::sleep(Duration::from_millis(sim_dur.min(5000))).await;
                                LiveOutcome {
                                    id: job_id,
                                    tenant: tenant_id,
                                    cpu,
                                    memory,
                                    deadline,
                                    ok: true,
                                    payload: json!({"simulated": true, "duration_ms": sim_dur}),
                                }
                            });
                        }
                        continue;
                    }
                }

                if let Some(joined) = in_flight.join_next().await {
                    if let Ok(out) = joined {
                        let finish_ms = origin.elapsed().as_millis() as u64;
                        free[0] = (free[0] + out.cpu).min(capacity[0]);
                        free[1] = (free[1] + out.memory).min(capacity[1]);
                        feedback.settle(&out.id, finish_ms.saturating_mul(1_000_000), out.ok);
                        let on_time = out.ok && finish_ms <= out.deadline;
                        admitted_count += 1;
                        let outcome = if !out.ok {
                            failed_count += 1;
                            "failed"
                        } else if on_time {
                            on_time_count += 1;
                            *tenant_on_time.entry(out.tenant.clone()).or_default() += 1;
                            "on_time"
                        } else {
                            late_count += 1;
                            "late"
                        };
                        let (seq, admitted_at, wait_ms, def_rounds, def_reasons) =
                            in_flight_meta.remove(&out.id).unwrap_or((0, 0, 0, 0, Vec::new()));
                        let status = if wait_ms > 0 || def_rounds > 0 {
                            "queued_then_admitted"
                        } else {
                            "admitted"
                        };
                        workflow_results.insert(out.id.clone(), out.payload);
                        decisions.push(json!({
                            "id": out.id,
                            "tenant_id": out.tenant,
                            "policy": policy_owned,
                            "status": status,
                            "dispatch_order": seq,
                            "admitted_at_ms": admitted_at,
                            "finished_at_ms": finish_ms,
                            "deadline_ms": out.deadline,
                            "queue_wait_ms": wait_ms,
                            "deferred_rounds": def_rounds,
                            "defer_reasons": def_reasons,
                            "succeeded": out.ok,
                            "on_time": on_time,
                            "outcome": outcome,
                        }));
                    }
                } else if !pending.is_empty() {
                    let has_arrived = pending.iter().any(|p| p.sched.arrival <= now_ms);
                    if has_arrived && free == capacity {
                        let mut rem_pending = Vec::new();
                        for item in pending {
                            if item.sched.arrival <= now_ms {
                                rejected_deadline_count += 1;
                                decisions.push(json!({
                                    "id": item.sched.id,
                                    "tenant_id": item.sched.tenant,
                                    "policy": policy_owned,
                                    "status": "rejected_deadline",
                                    "reason": "calibrated_estimate_exceeds_deadline",
                                    "arrival_ms": item.arrival_instant_ms,
                                    "deadline_ms": item.sched.deadline,
                                    "at_ms": now_ms,
                                    "deferred_rounds": item.deferred_rounds,
                                    "defer_reasons": item.defer_reasons,
                                }));
                            } else {
                                rem_pending.push(item);
                            }
                        }
                        pending = rem_pending;
                        continue;
                    }
                    let next_arrival = pending.iter().map(|p| p.sched.arrival).min().unwrap_or(now_ms + 1);
                    let wait = next_arrival.saturating_sub(now_ms).max(1);
                    tokio::time::sleep(Duration::from_millis(wait.min(100))).await;
                }
            }

            let rates: Vec<f64> = tenant_total
                .iter()
                .map(|(t, &tot)| {
                    if tot == 0 {
                        0.0
                    } else {
                        *tenant_on_time.get(t).unwrap_or(&0) as f64 / tot as f64
                    }
                })
                .collect();
            let sum: f64 = rates.iter().sum();
            let sq: f64 = rates.iter().map(|x| x * x).sum();
            let jain = if rates.is_empty() || sq == 0.0 {
                1.0
            } else {
                (sum * sum) / (rates.len() as f64 * sq)
            };

            json!({
                "policy": policy_owned,
                "execute_live": execute_live,
                "capacity": { "cpu_milli": capacity[0], "memory_mib": capacity[1], "calls": capacity[2] },
                "remaining_calls": free[2],
                "total_jobs": decisions.len(),
                "admitted_count": admitted_count,
                "on_time_count": on_time_count,
                "late_count": late_count,
                "failed_count": failed_count,
                "rejected_budget_count": rejected_budget_count,
                "rejected_deadline_count": rejected_deadline_count,
                "deferred_events_count": deferred_events_count,
                "jain_fairness": (jain * 10_000.0).round() / 10_000.0,
                "decisions": decisions,
                "workflow_results": workflow_results,
            })
        });
        Reply::json(200, summary)
    }

    fn handle_context_put(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(owner) = body["owner"].as_str() else {
            return Reply::json(400, json!({"error": "Missing owner"}));
        };
        if let Err(reply) = validate_identifier("owner", owner) {
            return reply;
        }
        let epoch = body["epoch"].as_u64().unwrap_or(0);
        let authorized: Vec<String> = body["authorized"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        for agent in &authorized {
            if let Err(reply) = validate_identifier("authorized", agent) {
                return reply;
            }
        }
        let tags: Vec<String> = body["tags"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let raw = if let Some(text) = body["text"].as_str() {
            text.as_bytes().to_vec()
        } else if !body["data"].is_null() {
            match serde_json::to_vec(&body["data"]) {
                Ok(bytes) => bytes,
                Err(err) => return Reply::json(400, json!({"error": err.to_string()})),
            }
        } else {
            return Reply::json(400, json!({"error": "Missing context data or text"}));
        };
        let shared = body["shared"].as_bool().unwrap_or(false);
        let mut store = self.context_store.lock();
        let res = if shared {
            #[cfg(target_os = "linux")]
            {
                store.put_shared_scoped(tenant_id, epoch, owner, &raw, &authorized, &tags, None)
            }
            #[cfg(not(target_os = "linux"))]
            {
                store.put_scoped(tenant_id, epoch, owner, raw, &authorized, &tags, None)
            }
        } else {
            store.put_scoped(tenant_id, epoch, owner, raw, &authorized, &tags, None)
        };
        match res {
            Ok(id) => Reply::json(
                200,
                json!({
                    "id": id,
                    "tenant_id": tenant_id,
                    "epoch": epoch,
                    "owner": owner,
                }),
            ),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_get(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let min_epoch = body["min_epoch"].as_u64().unwrap_or(0);
        let Some(id) = body["id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing context id"}));
        };
        let Some(reader) = body["reader"].as_str() else {
            return Reply::json(400, json!({"error": "Missing reader"}));
        };
        if let Err(reply) = validate_identifier("reader", reader) {
            return reply;
        }
        let mut store = self.context_store.lock();
        match store.get_scoped(tenant_id, min_epoch, id, reader) {
            Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(data) => Reply::json(
                    200,
                    json!({"id": id, "tenant_id": tenant_id, "bytes": bytes.len(), "data": data}),
                ),
                Err(_) => {
                    let text = String::from_utf8_lossy(&bytes).into_owned();
                    Reply::json(
                        200,
                        json!({"id": id, "tenant_id": tenant_id, "bytes": bytes.len(), "text": text}),
                    )
                }
            },
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_view(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let min_epoch = body["min_epoch"].as_u64().unwrap_or(0);
        let Some(id) = body["id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing context id"}));
        };
        let Some(reader) = body["reader"].as_str() else {
            return Reply::json(400, json!({"error": "Missing reader"}));
        };
        if let Err(reply) = validate_identifier("reader", reader) {
            return reply;
        }
        let byte_budget = body["byte_budget"].as_u64().unwrap_or(512).clamp(32, 1_048_576) as usize;
        let token_budget = body["token_budget"].as_u64().map(|n| n as usize);
        let mut store = self.context_store.lock();
        if let Err(err) = store.get_scoped(tenant_id, min_epoch, id, reader) {
            return storage_reply(err);
        }
        match store.structural_view(id, reader, byte_budget, token_budget) {
            Ok(view) => Reply::json(200, budget_view_json(&view)),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_grant(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let min_epoch = body["min_epoch"].as_u64().unwrap_or(0);
        let Some(grantor) = body["grantor"].as_str() else {
            return Reply::json(400, json!({"error": "Missing grantor"}));
        };
        let Some(target) = body["target"].as_str() else {
            return Reply::json(400, json!({"error": "Missing target"}));
        };
        if let Err(reply) = validate_identifier("grantor", grantor) {
            return reply;
        }
        if let Err(reply) = validate_identifier("target", target) {
            return reply;
        }
        let ids: Vec<String> = body["ids"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        if ids.is_empty() {
            return Reply::json(400, json!({"error": "Missing ids"}));
        }
        let retain = body["retain"].as_bool().unwrap_or(false);
        let mut store = self.context_store.lock();
        for id in &ids {
            if let Err(err) = store.get_scoped(tenant_id, min_epoch, id, grantor) {
                return storage_reply(err);
            }
        }
        match store.grant(&ids, grantor, target, retain, None) {
            Ok(()) => Reply::json(200, json!({"granted": true, "ids": ids, "target": target})),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_revoke(&self, body: &Value) -> Reply {
        let Some(id) = body["id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing context id"}));
        };
        let Some(owner) = body["owner"].as_str() else {
            return Reply::json(400, json!({"error": "Missing owner"}));
        };
        let Some(target) = body["target"].as_str() else {
            return Reply::json(400, json!({"error": "Missing target"}));
        };
        if let Err(reply) = validate_identifier("owner", owner) {
            return reply;
        }
        if let Err(reply) = validate_identifier("target", target) {
            return reply;
        }
        match self.context_store.lock().revoke(id, owner, target) {
            Ok(revoked) => Reply::json(200, json!({"revoked": revoked, "id": id, "target": target})),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_revoke_epoch(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let max_epoch = body["max_epoch"].as_u64().unwrap_or(0);
        match self.context_store.lock().revoke_epoch(tenant_id, max_epoch) {
            Ok(count) => Reply::json(
                200,
                json!({"tenant_id": tenant_id, "max_epoch": max_epoch, "revoked": count}),
            ),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_context_open_shared_lease(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let min_epoch = body["min_epoch"].as_u64().unwrap_or(0);
        let Some(id) = body["id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing context id"}));
        };
        let Some(reader) = body["reader"].as_str() else {
            return Reply::json(400, json!({"error": "Missing reader"}));
        };
        if let Err(reply) = validate_identifier("reader", reader) {
            return reply;
        }
        let mut store = self.context_store.lock();
        let raw = match store.get_scoped(tenant_id, min_epoch, id, reader) {
            Ok(bytes) => bytes,
            Err(err) => return storage_reply(err),
        };
        #[cfg(target_os = "linux")]
        let (shared_memfd, arena_fd, sha256_hex_str, byte_len) = {
            use std::os::fd::AsRawFd;
            let arena = match store.shared_arena_scoped(tenant_id, min_epoch, id, reader) {
                Ok(a) => a,
                Err(err) => return storage_reply(err),
            };
            let h = arena.handle();
            let fd_opt = arena.sealed_offer(4096).ok().map(|(fd, _)| fd.as_raw_fd());
            (
                h.sealed,
                fd_opt,
                h.sha256.clone(),
                h.byte_len,
            )
        };
        #[cfg(not(target_os = "linux"))]
        let (shared_memfd, arena_fd, sha256_hex_str, byte_len) = (
            false,
            None::<i32>,
            sha256_hex(&raw),
            raw.len() as u64,
        );
        let (owner, _) = store
            .owner_and_tenant(id)
            .unwrap_or_else(|_| (reader.to_owned(), tenant_id.to_owned()));
        drop(store);

        let lease_id = format!("shm_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let bind_live_reader = body["bind_live_reader"].as_bool().unwrap_or(false);
        let mut reader_pid: Option<u32> = None;
        let mut cgroup_path: Option<String> = None;
        if bind_live_reader {
            let limits = ResourceLimits {
                cpu_milli: 250,
                memory_bytes: 32 * 1024 * 1024,
                pids: 4,
            };
            match self.controller.create_attempt_for_tenant(
                Some(tenant_id),
                reader,
                &format!("shmlease_{lease_id}"),
                limits,
            ) {
                Ok(group) => {
                    cgroup_path = Some(group.path().display().to_string());
                    let spec = SpawnSpec {
                        program: PathBuf::from("/bin/sleep"),
                        args: vec!["30".into()],
                        env: BTreeMap::new(),
                        cwd: None,
                        stdin_pipe: false,
                        pdeathsig: true,
                        stdout_log: None,
                        stderr_log: None,
                    };
                    if let Ok(mut spawned) = group.spawn(&spec) {
                        // Detach handle from Child Drop without killing; CapabilityRevokeHook owns lifecycle.
                        if let Some(child) = spawned.child.take() {
                            std::mem::forget(child);
                        }
                        reader_pid = Some(spawned.pid);
                        self.revoke_hook
                            .track_pid_cgroup(spawned.pid, cgroup_path.clone());
                    }
                }
                Err(err) => {
                    return Reply::json(
                        500,
                        json!({"error": format!("Failed to bind live reader cgroup: {err}")}),
                    );
                }
            }
        }
        let epoch = body["epoch"].as_u64().unwrap_or(min_epoch);
        let handle = self.capability_registry.issue(
            &lease_id,
            tenant_id,
            epoch,
            reader,
            cgroup_path.clone(),
            reader_pid,
            vec![id.to_owned()],
            None,
        );
        self.shared_lease_contexts
            .lock()
            .insert(lease_id.clone(), (id.to_owned(), owner, reader.to_owned()));

        let data_json = serde_json::from_slice::<Value>(&raw)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into_owned()));
        Reply::json(
            200,
            json!({
                "lease_id": handle.handle_id,
                "ctx_id": id,
                "tenant_id": tenant_id,
                "reader": reader,
                "shared_memfd": shared_memfd,
                "memfd_raw_fd": arena_fd,
                "sha256": sha256_hex_str,
                "bytes": byte_len,
                "reader_pid": reader_pid,
                "cgroup_path": cgroup_path,
                "data": data_json,
            }),
        )
    }

    fn handle_context_revoke_lease(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let lease_id = body["lease_id"].as_str().filter(|s| !s.is_empty());
        let ctx_id = body["ctx_id"].as_str().filter(|s| !s.is_empty());
        let reader_arg = body["reader"].as_str().filter(|s| !s.is_empty());

        let mut target_handles: Vec<String> = Vec::new();
        if let Some(lid) = lease_id {
            if let Some(h) = self.capability_registry.get(lid) {
                if h.tenant_id != tenant_id {
                    return Reply::json(
                        403,
                        json!({"error": "Cross-tenant shared lease revocation denied"}),
                    );
                }
                target_handles.push(lid.to_owned());
            } else {
                return Reply::json(404, json!({"error": "Shared lease not found"}));
            }
        } else if let (Some(cid), Some(reader)) = (ctx_id, reader_arg) {
            for h in self.capability_registry.list_for_tenant(tenant_id) {
                if h.agent == reader && h.memfd_ids.iter().any(|m| m == cid) && !h.revoked {
                    target_handles.push(h.handle_id);
                }
            }
        } else {
            return Reply::json(
                400,
                json!({"error": "Provide lease_id or (ctx_id and reader)"}),
            );
        }

        let before = self.revoke_hook.terminated_len();
        let mut revoked_handles = Vec::new();
        let mut acl_revoked = false;
        let mut ctx_targets: Vec<(String, String, String)> = Vec::new();

        for hid in target_handles {
            match self.capability_registry.revoke(&hid) {
                Ok(Some(h)) => {
                    revoked_handles.push(h);
                    if let Some(tuple) = self.shared_lease_contexts.lock().remove(&hid) {
                        ctx_targets.push(tuple);
                    }
                }
                Ok(None) => {}
                Err(err) => return Reply::json(500, json!({"error": err})),
            }
        }
        if let (Some(cid), Some(reader)) = (ctx_id, reader_arg) {
            if let Ok((owner, _)) = self.context_store.lock().owner_and_tenant(cid) {
                ctx_targets.push((cid.to_owned(), owner, reader.to_owned()));
            }
        }
        for (cid, owner, reader) in ctx_targets {
            if owner != reader {
                if let Ok(true) = self.context_store.lock().revoke(&cid, &owner, &reader) {
                    acl_revoked = true;
                }
            }
        }
        let pids_terminated = self.revoke_hook.take_terminated(before);
        Reply::json(
            200,
            json!({
                "revoked": !revoked_handles.is_empty() || acl_revoked,
                "tenant_id": tenant_id,
                "acl_revoked": acl_revoked,
                "handles_revoked": revoked_handles,
                "pids_terminated": pids_terminated,
            }),
        )
    }

    fn handle_ipc_issue_token(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(agent) = body["agent"].as_str() else {
            return Reply::json(400, json!({"error": "Missing agent"}));
        };
        if let Err(reply) = validate_identifier("agent", agent) {
            return reply;
        }
        let token = body["token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
        self.mailboxes.issue_scoped(tenant_id, agent, token.clone());
        Reply::json(
            200,
            json!({"tenant_id": tenant_id, "agent": agent, "token": token}),
        )
    }

    fn handle_ipc_revoke_token(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(agent) = body["agent"].as_str() else {
            return Reply::json(400, json!({"error": "Missing agent"}));
        };
        if let Err(reply) = validate_identifier("agent", agent) {
            return reply;
        }
        self.mailboxes.revoke_scoped(tenant_id, agent);
        Reply::json(
            200,
            json!({"tenant_id": tenant_id, "agent": agent, "revoked": true}),
        )
    }

    fn handle_ipc_send(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(sender) = body["sender"].as_str() else {
            return Reply::json(400, json!({"error": "Missing sender"}));
        };
        let Some(recipient) = body["recipient"].as_str() else {
            return Reply::json(400, json!({"error": "Missing recipient"}));
        };
        if let Err(reply) = validate_identifier("sender", sender) {
            return reply;
        }
        if let Err(reply) = validate_identifier("recipient", recipient) {
            return reply;
        }
        let token = body["token"].as_str();
        let request_id = body["request_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("req_{}", &Uuid::new_v4().simple().to_string()[..12]));
        let refs: Vec<String> = body["refs"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let payload_bytes = match serde_json::to_vec(&body["payload"]) {
            Ok(bytes) => Bytes::from(bytes),
            Err(err) => return Reply::json(400, json!({"error": err.to_string()})),
        };
        let capacity = body["capacity"].as_u64().unwrap_or(1024).clamp(1, 65_536) as usize;
        let envelope = Envelope {
            sender: sender.to_owned(),
            recipient: recipient.to_owned(),
            payload: payload_bytes,
            payload_layout: Bytes::new(),
            request_id,
            refs,
        };
        match self
            .mailboxes
            .send_scoped(tenant_id, envelope, token, capacity, || Ok::<_, ()>(()))
        {
            Ok(msg) => Reply::json(200, message_to_json(&msg)),
            Err(err) => ipc_error_reply(err),
        }
    }

    fn handle_ipc_receive(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(recipient) = body["recipient"].as_str() else {
            return Reply::json(400, json!({"error": "Missing recipient"}));
        };
        if let Err(reply) = validate_identifier("recipient", recipient) {
            return reply;
        }
        let token = body["token"].as_str();
        let limit = body["limit"].as_u64().unwrap_or(64).clamp(1, 1024) as usize;
        let include_unacked = body["include_unacked"].as_bool().unwrap_or(true);
        match self
            .mailboxes
            .receive_scoped(tenant_id, recipient, limit, include_unacked, token)
        {
            Ok(messages) => Reply::json(
                200,
                json!({
                    "tenant_id": tenant_id,
                    "recipient": recipient,
                    "messages": messages.iter().map(message_to_json).collect::<Vec<_>>(),
                }),
            ),
            Err(err) => Reply::json(403, json!({"error": err})),
        }
    }

    fn handle_ipc_ack(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let Some(recipient) = body["recipient"].as_str() else {
            return Reply::json(400, json!({"error": "Missing recipient"}));
        };
        let Some(message_id) = body["message_id"].as_str().filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing message_id"}));
        };
        if let Err(reply) = validate_identifier("recipient", recipient) {
            return reply;
        }
        let token = body["token"].as_str();
        match self
            .mailboxes
            .ack_scoped(tenant_id, recipient, message_id, token)
        {
            Ok(acked) => Reply::json(
                200,
                json!({"tenant_id": tenant_id, "recipient": recipient, "message_id": message_id, "acked": acked}),
            ),
            Err(err) => Reply::json(403, json!({"error": err})),
        }
    }

    fn vec_store_stats_json(&self) -> Value {
        match self.vec_store.stats() {
            Ok(stats) => json!({
                "commits": stats.commits,
                "hits": stats.hits,
                "misses": stats.misses,
                "revalidations_passed": stats.revalidations_passed,
                "revalidations_failed": stats.revalidations_failed,
                "stale_rejections": stats.stale_rejections,
                "conflict_rejections": stats.conflict_rejections,
                "stored_entries": stats.stored_entries,
            }),
            Err(err) => json!({"error": format!("{err:?}")}),
        }
    }

    fn handle_vec_stats(&self) -> Reply {
        Reply::json(200, self.vec_store_stats_json())
    }

    fn handle_vec_audit_log_query(&self, query: &str) -> Reply {
        let tenant = super::query_param(query, "tenant_id");
        if let Some(ref tid) = tenant {
            if let Err(reply) = validate_identifier("tenant_id", tid) {
                return reply;
            }
        }
        let limit = super::query_param(query, "limit")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(200)
            .clamp(1, 5000);
        match self.vec_store.audit_log(tenant.as_deref(), limit) {
            Ok(events) => Reply::json(
                200,
                json!({
                    "stats": self.vec_store_stats_json(),
                    "events": events,
                }),
            ),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_vec_audit_log_body(&self, body: &Value) -> Reply {
        let tenant = body["tenant_id"].as_str().filter(|s| !s.is_empty());
        if let Some(tid) = tenant {
            if let Err(reply) = validate_identifier("tenant_id", tid) {
                return reply;
            }
        }
        let limit = body["limit"].as_u64().unwrap_or(200).clamp(1, 5000) as usize;
        match self.vec_store.audit_log(tenant, limit) {
            Ok(events) => Reply::json(
                200,
                json!({
                    "stats": self.vec_store_stats_json(),
                    "events": events,
                }),
            ),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_vec_invalidate(&self, body: &Value) -> Reply {
        let tenant_id = match optional_tenant(body) {
            Ok(t) => t,
            Err(reply) => return reply,
        };
        let max_epoch = body["max_epoch"].as_u64().unwrap_or(0);
        match self.vec_store.invalidate_tenant_epoch(tenant_id, max_epoch) {
            Ok(removed) => Reply::json(
                200,
                json!({"tenant_id": tenant_id, "max_epoch": max_epoch, "removed": removed}),
            ),
            Err(err) => storage_reply(err),
        }
    }

    fn handle_side_effect_get(&self, query: &str) -> Reply {
        let Some(key) = super::query_param(query, "key").filter(|s| !s.is_empty()) else {
            return Reply::json(400, json!({"error": "Missing key query param"}));
        };
        match self.side_effect_ledger.get(&key) {
            Ok(Some(rec)) => Reply::json(200, json!(rec)),
            Ok(None) => Reply::json(404, json!({"error": "Side effect record not found"})),
            Err(err) => storage_reply(err),
        }
    }
}

fn message_to_json(msg: &Message) -> Value {
    let payload = serde_json::from_slice::<Value>(&msg.payload)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&msg.payload).into_owned()));
    json!({
        "message_id": msg.receipt.message_id,
        "request_id": msg.receipt.request_id,
        "sender": msg.receipt.sender,
        "recipient": msg.receipt.recipient,
        "refs": msg.receipt.refs,
        "created_at": msg.receipt.created_at,
        "acked": msg.acked,
        "deliveries": msg.deliveries,
        "payload": payload,
    })
}

fn ipc_error_reply<E: std::fmt::Debug>(err: aios_ipc::Error<E>) -> Reply {
    match err {
        aios_ipc::Error::Permission(msg) => Reply::json(403, json!({"error": msg})),
        aios_ipc::Error::Full(msg) => Reply::json(429, json!({"error": msg})),
        aios_ipc::Error::Conflict(msg) => Reply::json(409, json!({"error": msg})),
        aios_ipc::Error::Delegate(e) => Reply::json(500, json!({"error": format!("{e:?}")})),
    }
}

struct ViegTaskExecutor {
    workflow_id: String,
    tenant_id: String,
    runtime: Arc<ViegRuntime>,
    binders: Mutex<HashMap<String, LeaseBinder>>,
    subprocess_seq: AtomicUsize,
}

impl ViegTaskExecutor {
    fn new(workflow_id: String, tenant_id: String, runtime: Arc<ViegRuntime>) -> Self {
        Self {
            workflow_id,
            tenant_id,
            runtime,
            binders: Mutex::new(HashMap::new()),
            subprocess_seq: AtomicUsize::new(0),
        }
    }
}

fn render_upstream_context(
    upstream: &BTreeMap<String, Value>,
    budget_bytes: Option<usize>,
) -> String {
    if upstream.is_empty() {
        return String::new();
    }
    let mut parts = Vec::with_capacity(upstream.len());
    for (dep_id, val) in upstream {
        let summary = if let Some(msg) = val
            .get("response")
            .and_then(|r| r.get("response_message"))
            .and_then(Value::as_str)
        {
            let ok = val
                .get("response")
                .and_then(|r| r.get("finished"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let digest = &sha256_hex(msg.as_bytes())[..12];
            let collapsed = msg.split_whitespace().collect::<Vec<_>>().join(" ");
            let preview: String = collapsed.chars().take(160).collect();
            format!("ok={ok} chars={} sha256={digest} preview={preview}", msg.chars().count())
        } else if let Some(content) = val.get("content").and_then(Value::as_str) {
            content.to_owned()
        } else {
            serde_json::to_string(val).unwrap_or_default()
        };
        parts.push(format!("[{dep_id}] {summary}"));
    }
    let rendered = parts.join("\n");
    if let Some(limit) = budget_bytes {
        if rendered.len() > limit {
            let mut end = limit;
            while end > 0 && !rendered.is_char_boundary(end) {
                end -= 1;
            }
            return format!("{}...[truncated]", &rendered[..end]);
        }
    }
    rendered
}

fn extract_json_object_text(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let stripped = if let Some(rest) = trimmed.strip_prefix("```json") {
        rest.trim().strip_suffix("```").unwrap_or(rest).trim()
    } else if let Some(rest) = trimmed.strip_prefix("```") {
        rest.trim().strip_suffix("```").unwrap_or(rest).trim()
    } else {
        trimmed
    };
    let start = stripped.find('{')?;
    let end = stripped.rfind('}')?;
    (start <= end).then_some(&stripped[start..=end])
}

fn parse_and_validate_dynamic_plan(
    parsed_llm: &mut Value,
    query_data: &Value,
    default_tenant: &str,
) -> Result<(), String> {
    if query_data.get("dynamic_plan").and_then(Value::as_bool) != Some(true) {
        return Ok(());
    }
    let response_msg = parsed_llm["response"]["response_message"]
        .as_str()
        .ok_or_else(|| "dynamic_plan enabled but LLM returned no response_message".to_owned())?;
    let json_slice = extract_json_object_text(response_msg)
        .ok_or_else(|| "dynamic_plan LLM response does not contain a JSON object".to_owned())?;
    let plan_obj: Value = serde_json::from_str(json_slice)
        .map_err(|e| format!("Invalid dynamic_plan JSON from LLM: {e}"))?;
    let raw_tasks = plan_obj["spawn_tasks"]
        .as_array()
        .ok_or_else(|| "dynamic_plan JSON missing spawn_tasks array".to_owned())?;
    if raw_tasks.len() > 16 {
        return Err(format!(
            "dynamic_plan emitted {} tasks (max 16 allowed)",
            raw_tasks.len()
        ));
    }
    let allowed_wire_into: Option<HashSet<&str>> = query_data["allowed_wire_into"]
        .as_array()
        .map(|arr| arr.iter().filter_map(Value::as_str).collect());

    let mut validated: Vec<Value> = Vec::with_capacity(raw_tasks.len());
    let mut seen_ids = HashSet::new();
    for item in raw_tasks {
        let mut spec: DagNodeSpec = serde_json::from_value(item.clone())
            .map_err(|e| format!("Invalid dynamic_plan task spec: {e}"))?;
        if validate_identifier("spawn_task.id", &spec.id).is_err() {
            return Err(format!("Invalid dynamic_plan task id '{}'", spec.id));
        }
        if !seen_ids.insert(spec.id.clone()) {
            return Err(format!("Duplicate dynamic_plan task id '{}'", spec.id));
        }
        let agent = spec.agent.clone().unwrap_or_else(|| spec.id.clone());
        if validate_identifier("spawn_task.agent", &agent).is_err() {
            return Err(format!("Invalid dynamic_plan agent '{agent}'"));
        }
        spec.agent = Some(agent);
        let qtype = spec.query_type.as_deref().unwrap_or("pure");
        if !matches!(qtype, "llm" | "pure" | "echo" | "ipc") {
            return Err(format!(
                "Disallowed dynamic_plan query_type '{qtype}' for '{}'",
                spec.id
            ));
        }
        if let Some(ref allow) = allowed_wire_into {
            for target in &spec.wire_into {
                if !allow.contains(target.as_str()) {
                    return Err(format!(
                        "dynamic_plan task '{}' wire_into '{}' outside allowed_wire_into",
                        spec.id, target
                    ));
                }
            }
        }
        if spec.tenant_id.is_none() {
            spec.tenant_id = Some(default_tenant.to_owned());
        }
        validated.push(serde_json::to_value(spec).map_err(|e| e.to_string())?);
    }
    if let Some(obj) = parsed_llm.as_object_mut() {
        obj.insert("dynamic_plan_parsed".to_owned(), json!(true));
        obj.insert("dynamic_spawn_count".to_owned(), json!(validated.len()));
        obj.insert("spawn_tasks".to_owned(), Value::Array(validated));
    }
    Ok(())
}

fn inject_upstream_budget_view(
    query_data: &mut Value,
    upstream: &BTreeMap<String, Value>,
    budget_bytes: Option<usize>,
) {
    let Some(obj) = query_data.as_object_mut() else {
        return;
    };
    let should_inject = obj
        .remove("inject_upstream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let rendered = render_upstream_context(upstream, budget_bytes);
    let mut replaced = false;
    if let Some(messages) = obj.get_mut("messages").and_then(Value::as_array_mut) {
        for msg in messages.iter_mut() {
            if let Some(content) = msg.get("content").and_then(Value::as_str) {
                if content.contains("{{UPSTREAM_CONTEXT}}") {
                    let updated = content.replace("{{UPSTREAM_CONTEXT}}", &rendered);
                    if let Some(msg_obj) = msg.as_object_mut() {
                        msg_obj.insert("content".to_owned(), Value::String(updated));
                        replaced = true;
                    }
                }
            }
        }
        if !replaced && should_inject && !rendered.is_empty() {
            if let Some(last_user) = messages
                .iter_mut()
                .rev()
                .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
            {
                if let Some(content) = last_user.get("content").and_then(Value::as_str) {
                    let updated = format!("{content}\n\nUpstream context:\n{rendered}");
                    if let Some(msg_obj) = last_user.as_object_mut() {
                        msg_obj.insert("content".to_owned(), Value::String(updated));
                    }
                }
            }
        }
    }
}

impl WorkflowTaskExecutor for ViegTaskExecutor {
    fn delegates_admission(&self, task: &DagNodeSpec) -> Result<bool, String> {
        Ok(matches!(task.query_type.as_deref(), Some("llm" | "tool")))
    }

    fn bind_lease(&self, _workflow_id: &str, task_id: &str, binder: LeaseBinder) {
        self.binders.lock().insert(task_id.to_owned(), binder);
    }

    fn execute(
        &self,
        task: DagNodeSpec,
        upstream: BTreeMap<String, Value>,
        attempt: u32,
    ) -> TaskFuture {
        let rt = Arc::clone(&self.runtime);
        let binder = self.binders.lock().get(&task.id).cloned();
        let workflow_id = self.workflow_id.clone();
        let default_tenant = self.tenant_id.clone();
        let seq = self.subprocess_seq.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let query_type = task.query_type.as_deref().unwrap_or("pure");
            let data = task.query_data.clone().unwrap_or_else(|| json!({}));
            let agent = task
                .agent
                .clone()
                .unwrap_or_else(|| format!("wf_{}", task.id));
            let tenant = task.tenant_id.clone().unwrap_or(default_tenant);

            if let Some(fail_until) = data["fail_until_attempt"].as_u64() {
                if u64::from(attempt) <= fail_until {
                    return Err(format!(
                        "Configured failure for '{}' on attempt {}",
                        task.id, attempt
                    ));
                }
            }
            if data["fail"].as_bool() == Some(true) {
                return Err(format!("Node '{}' configured to fail", task.id));
            }

            match query_type {
                "llm" | "tool" => {
                    let mut query_data = data.clone();
                    query_data.as_object_mut().map(|m| m.remove("dynamic_plan"));
                    query_data.as_object_mut().map(|m| m.remove("allowed_wire_into"));
                    if query_type == "llm" {
                        inject_upstream_budget_view(&mut query_data, &upstream, task.context_byte_budget);
                    }
                    let req = json!({
                        "query_type": query_type,
                        "agent_name": agent,
                        "tenant_id": tenant,
                        "query_data": query_data,
                    });
                    let sdk = Arc::clone(&rt.sdk);
                    let reply = tokio::task::spawn_blocking(move || sdk.query(req))
                        .await
                        .map_err(|e| format!("Executor task panicked: {e}"))?;
                    let mut parsed: Value = serde_json::from_slice(reply.body_bytes())
                        .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(reply.body_bytes()).into_owned()}));
                    let inner_status = parsed["response"]["status_code"].as_u64().unwrap_or(200);
                    let inner_finished = parsed["response"]["finished"].as_bool().unwrap_or(true);
                    if reply.status_code() >= 400 || inner_status >= 400 || !inner_finished {
                        let msg = parsed["response"]["error"]
                            .as_str()
                            .or_else(|| parsed["error"].as_str())
                            .map(str::to_owned)
                            .unwrap_or_else(|| {
                                format!(
                                    "Query failed (http={}, response_status={})",
                                    reply.status_code(),
                                    inner_status
                                )
                            });
                        Err(msg)
                    } else {
                        if query_type == "llm" {
                            parse_and_validate_dynamic_plan(&mut parsed, &data, &tenant)?;
                        }
                        Ok(parsed)
                    }
                }
                "storage" => {
                    let op = data["op"]
                        .as_str()
                        .unwrap_or("read")
                        .to_owned();
                    let params = data.get("params").cloned().unwrap_or_else(|| json!({}));
                    let sdk = Arc::clone(&rt.sdk);
                    tokio::task::spawn_blocking(move || sdk.storage_execute(&op, &params))
                        .await
                        .map_err(|e| format!("Storage task panicked: {e}"))?
                        .map_err(|e| format!("Storage query failed: {e}"))
                }
                "memory" => {
                    let mut body = data;
                    if let Some(obj) = body.as_object_mut() {
                        obj.entry("agent_id").or_insert_with(|| json!(agent));
                    }
                    let sdk = Arc::clone(&rt.sdk);
                    tokio::task::spawn_blocking(move || sdk.memory_save(&body))
                        .await
                        .map_err(|e| format!("Memory task panicked: {e}"))?
                        .map_err(|(code, msg)| format!("Memory failed ({code}): {msg}"))
                }
                "ipc" => {
                    let recipient = data["recipient"]
                        .as_str()
                        .ok_or_else(|| "IPC node requires query_data.recipient".to_owned())?;
                    let payload = data.get("payload").cloned().unwrap_or_else(|| json!({"upstream": upstream}));
                    let request_id = data["request_id"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("{workflow_id}:{}:{attempt}", task.id));
                    let token = data["token"].as_str().map(str::to_owned);
                    let refs: Vec<String> = data["refs"]
                        .as_array()
                        .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect())
                        .unwrap_or_default();
                    let envelope = Envelope {
                        sender: agent,
                        recipient: recipient.to_owned(),
                        payload: Bytes::from(
                            serde_json::to_vec(&payload)
                                .map_err(|e| format!("IPC payload encode failed: {e}"))?,
                        ),
                        payload_layout: Bytes::new(),
                        request_id,
                        refs,
                    };
                    let msg = rt
                        .mailboxes
                        .send_scoped(&tenant, envelope, token.as_deref(), 1024, || Ok::<_, ()>(()))
                        .map_err(|e| format!("IPC send failed: {e:?}"))?;
                    Ok(message_to_json(&msg))
                }
                "subprocess" => {
                    execute_subprocess(
                        &rt,
                        &workflow_id,
                        &tenant,
                        &agent,
                        &task,
                        &data,
                        attempt,
                        seq,
                        binder,
                    )
                    .await
                }
                "pure" | "echo" => {
                    if let Some(ms) = data["sleep_ms"].as_u64() {
                        tokio::time::sleep(Duration::from_millis(ms.min(10_000))).await;
                    }
                    let mut work_digest = String::new();
                    if let Some(iters) = data["work_iters"].as_u64() {
                        let mut acc = task.id.clone();
                        for _ in 0..iters.min(50_000) {
                            acc = sha256_hex(acc.as_bytes());
                        }
                        work_digest = acc;
                    }
                    let upstream_digest = sha256_hex(
                        serde_json::to_vec(&upstream)
                            .unwrap_or_default()
                            .as_slice(),
                    );
                    Ok(json!({
                        "task_id": task.id,
                        "agent": agent,
                        "tenant_id": tenant,
                        "attempt": attempt,
                        "value": data.get("value").cloned().unwrap_or_else(|| data.clone()),
                        "upstream_keys": upstream.keys().cloned().collect::<Vec<_>>(),
                        "upstream_digest": upstream_digest,
                        "work_digest": work_digest,
                    }))
                }
                other => Err(format!("Unsupported workflow query_type '{other}'")),
            }
        })
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_subprocess(
    rt: &Arc<ViegRuntime>,
    workflow_id: &str,
    tenant: &str,
    agent: &str,
    task: &DagNodeSpec,
    data: &Value,
    attempt: u32,
    seq: usize,
    binder: Option<LeaseBinder>,
) -> Result<Value, String> {
    let sleep_ms = data["sleep_ms"].as_u64().unwrap_or(20).clamp(1, 30_000);
    let secs = format!("{:.3}", sleep_ms as f64 / 1000.0);
    let attempt_label = format!(
        "{workflow_id}_{}_{attempt}_{seq}_{}",
        task.id,
        std::process::id()
    );
    let limits = ResourceLimits {
        cpu_milli: task.resources.cpu_milli.clamp(50, 2000) as u32,
        memory_bytes: task.resources.memory_bytes.max(16 * 1024 * 1024),
        pids: task.resources.pids.clamp(1, 64) as u32,
    };
    let group = rt
        .controller
        .create_attempt_for_tenant(Some(tenant), agent, &attempt_label, limits)
        .map_err(|e| format!("Failed to create tenant attempt group: {e}"))?;
    let cgroup_path = Some(group.path().display().to_string());
    let result_path = binder.as_ref().and_then(|b| b.result_path());
    let durable_payload = json!({
        "task_id": task.id,
        "agent": agent,
        "tenant_id": tenant,
        "attempt": attempt,
        "status": "completed",
        "ok": true,
        "payload": data.get("result_payload").cloned().unwrap_or(Value::Null),
    });
    let sink_path = data["sink_path"].as_str().filter(|s| !s.is_empty());
    let sink_line = data["sink_line"].as_str().filter(|s| !s.is_empty());
    let spec = if let Some(ref rpath) = result_path {
        if let Some(parent) = rpath.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let (Some(sp), Some(sl)) = (sink_path, sink_line) {
            if let Some(sp_parent) = Path::new(sp).parent() {
                let _ = std::fs::create_dir_all(sp_parent);
            }
            SpawnSpec {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".into(),
                    "printf '%s\\n' \"$4\" >> \"$5\"; sleep \"$1\"; tmp=\"$2.tmp\"; printf '%s' \"$3\" > \"$tmp\" && mv \"$tmp\" \"$2\""
                        .into(),
                    "aios-lease-worker".into(),
                    secs.into(),
                    rpath.as_os_str().to_os_string(),
                    durable_payload.to_string().into(),
                    sl.into(),
                    sp.into(),
                ],
                env: BTreeMap::new(),
                cwd: None,
                stdin_pipe: false,
                pdeathsig: false,
                stdout_log: None,
                stderr_log: None,
            }
        } else {
            SpawnSpec {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".into(),
                    "sleep \"$1\"; tmp=\"$2.tmp\"; printf '%s' \"$3\" > \"$tmp\" && mv \"$tmp\" \"$2\""
                        .into(),
                    "aios-lease-worker".into(),
                    secs.into(),
                    rpath.as_os_str().to_os_string(),
                    durable_payload.to_string().into(),
                ],
                env: BTreeMap::new(),
                cwd: None,
                stdin_pipe: false,
                pdeathsig: false,
                stdout_log: None,
                stderr_log: None,
            }
        }
    } else {
        SpawnSpec {
            program: PathBuf::from("/bin/sleep"),
            args: vec![secs.into()],
            env: BTreeMap::new(),
            cwd: None,
            stdin_pipe: false,
            pdeathsig: false,
            stdout_log: None,
            stderr_log: None,
        }
    };
    let mut spawned = tokio::task::spawn_blocking({
        let group_ref = group.clone();
        move || group_ref.spawn(&spec)
    })
    .await
    .map_err(|e| format!("Subprocess spawn task panicked: {e}"))?
    .map_err(|e| format!("Subprocess spawn failed: {e}"))?;

    let pid = spawned.pid;
    rt.revoke_hook.track_pid_cgroup(pid, cgroup_path.clone());
    if let Some(ref b) = binder {
        b.record_live(pid, cgroup_path.clone())?;
    }
    let exit_ok = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let ok = if let Some(mut child) = spawned.child.take() {
            child
                .wait()
                .map(|status| status.success())
                .map_err(|e| format!("Subprocess wait failed: {e}"))?
        } else {
            aios_cgroup::wait_pid(pid, None)
                .map(|code| code == Some(0))
                .map_err(|e| format!("Subprocess wait_pid failed: {e}"))?
        };
        Ok(ok)
    })
    .await
    .map_err(|e| format!("Subprocess wait panicked: {e}"))?;
    rt.revoke_hook.untrack_pid(pid);
    let _ = AttemptGroup::remove(&group);
    match exit_ok {
        Ok(true) => {
            let mut out = result_path
                .as_ref()
                .and_then(|p| std::fs::read_to_string(p).ok())
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                .unwrap_or_else(|| json!({"task_id": task.id}));
            if let Some(obj) = out.as_object_mut() {
                obj.insert("pid".to_owned(), json!(pid));
                obj.insert("cgroup_path".to_owned(), json!(cgroup_path));
                obj.insert("status".to_owned(), json!(0));
            }
            Ok(out)
        }
        Ok(false) => Err(format!("Subprocess PID {pid} exited non-zero")),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aios_proto::SideEffectStatus;
    use aios_web::{Backend, EventSink, Mode, Server};
    use std::io::{Read, Write};
    use std::net::TcpStream;

    struct TestViegBackend {
        vieg: Arc<ViegRuntime>,
    }

    impl Backend for TestViegBackend {
        fn dispatch(&self, method: &str, target: &str, body: Value) -> Reply {
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            self.vieg.dispatch(method, path, query, &body)
        }

        fn stream(&self, _body: Value, _emit: EventSink) -> Result<Value, ()> {
            Err(())
        }
    }

    struct HttpHarness {
        _dir: tempfile::TempDir,
        sdk: Arc<super::super::sdk::Sdk>,
        vieg: Arc<ViegRuntime>,
        server: Server,
        _runtime: tokio::runtime::Runtime,
        host: String,
    }

    impl HttpHarness {
        fn start() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let runtime = Server::runtime().unwrap();
            let sdk = Arc::new(
                super::super::sdk::Sdk::start(dir.path(), None, false, runtime.handle()).unwrap(),
            );
            let controller =
                Arc::new(CgroupManager::new(None, false).unwrap());
            let vieg = Arc::new(
                ViegRuntime::open(
                    dir.path(),
                    runtime.handle().clone(),
                    Arc::clone(&sdk),
                    controller,
                )
                .unwrap(),
            );
            let backend = Arc::new(TestViegBackend {
                vieg: Arc::clone(&vieg),
            });
            let server = Server::start_on(
                runtime.handle(),
                0,
                Mode::Console,
                "vieg-test-token".into(),
                backend,
            )
            .unwrap();
            let host = format!("127.0.0.1:{}", server.port());
            Self {
                _dir: dir,
                sdk,
                vieg,
                server,
                _runtime: runtime,
                host,
            }
        }

        fn request(&self, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
            let mut stream = TcpStream::connect(("127.0.0.1", self.server.port())).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let body_str = body.map(|v| v.to_string()).unwrap_or_default();
            let req = format!(
                "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nX-AgentRT-CSRF: vieg-test-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                self.host,
                body_str.len(),
                body_str
            );
            stream.write_all(req.as_bytes()).unwrap();
            let mut raw = String::new();
            stream.read_to_string(&mut raw).unwrap();
            let (head, payload) = raw.split_once("\r\n\r\n").unwrap();
            let status: u16 = head
                .lines()
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            let parsed = serde_json::from_str(payload).unwrap_or_else(|_| json!({"raw": payload}));
            (status, parsed)
        }
    }

    impl Drop for HttpHarness {
        fn drop(&mut self) {
            self.server.shutdown();
            self.server.wait();
            let _ = self.sdk.stop();
        }
    }

    #[test]
    fn http_v2_incremental_vec_reuse_and_epoch_revocation() {
        let h = HttpHarness::start();
        let (code, r1) = h.request(
            "POST",
            "/api/v2/workflows/run",
            Some(&json!({
                "workflow_id": "wf_inc_1",
                "tenant_id": "tenant_a",
                "epoch": 1,
                "min_valid_epoch": 1,
                "incremental_revision": true,
                "tasks": [
                    {"id": "a", "agent": "planner", "query_type": "pure", "query_data": {"value": 1}},
                    {"id": "b", "agent": "coder", "depends_on": ["a"], "query_type": "pure", "query_data": {"value": 2}},
                    {"id": "c", "agent": "reviewer", "depends_on": ["b"], "query_type": "pure", "query_data": {"value": 3}}
                ]
            })),
        );
        assert_eq!(code, 200, "r1={r1}");
        assert_eq!(r1["vec_hits"].as_array().unwrap().len(), 0);
        assert_eq!(r1["states"]["c"], "succeeded");

        let (code, r2) = h.request(
            "POST",
            "/api/v2/workflows/run",
            Some(&json!({
                "workflow_id": "wf_inc_2",
                "tenant_id": "tenant_a",
                "epoch": 2,
                "min_valid_epoch": 1,
                "incremental_revision": true,
                "tasks": [
                    {"id": "a", "agent": "planner", "query_type": "pure", "query_data": {"value": 1}},
                    {"id": "b", "agent": "coder", "depends_on": ["a"], "query_type": "pure", "query_data": {"value": 99}},
                    {"id": "c", "agent": "reviewer", "depends_on": ["b"], "query_type": "pure", "query_data": {"value": 3}}
                ]
            })),
        );
        assert_eq!(code, 200, "r2={r2}");
        let hits = r2["vec_hits"].as_array().unwrap();
        assert!(hits.iter().any(|v| v == "a"), "expected a reused: {r2}");
        assert!(!hits.iter().any(|v| v == "b"), "b must recompute: {r2}");
        assert!(
            r2["vec_stats"]["revalidations_passed"].as_u64().unwrap() >= 1,
            "expected revalidation counter: {r2}"
        );

        let (code, inv) = h.request(
            "POST",
            "/api/v2/tenants/revoke-epoch",
            Some(&json!({"tenant_id": "tenant_a", "max_epoch": 2})),
        );
        assert_eq!(code, 200, "inv={inv}");
        assert!(inv["vec_invalidated"].as_u64().unwrap() >= 3);

        let (code, r3) = h.request(
            "POST",
            "/api/v2/workflows/run",
            Some(&json!({
                "workflow_id": "wf_inc_3",
                "tenant_id": "tenant_a",
                "epoch": 3,
                "min_valid_epoch": 3,
                "incremental_revision": true,
                "tasks": [
                    {"id": "a", "agent": "planner", "query_type": "pure", "query_data": {"value": 1}}
                ]
            })),
        );
        assert_eq!(code, 200);
        assert_eq!(r3["vec_hits"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn http_v2_cross_tenant_context_acl_and_capability_isolation() {
        let h = HttpHarness::start();
        let (code, put_res) = h.request(
            "POST",
            "/api/v2/context/put",
            Some(&json!({
                "tenant_id": "tenant_a",
                "epoch": 2,
                "owner": "alice",
                "authorized": ["bob"],
                "data": {"secret": "alpha", "notes": "abcdefghijklmnopqrstuvwxyz".repeat(8)},
            })),
        );
        assert_eq!(code, 200, "put={put_res}");
        let ctx_id = put_res["id"].as_str().unwrap().to_owned();

        let (code, ok_get) = h.request(
            "POST",
            "/api/v2/context/get",
            Some(&json!({"tenant_id": "tenant_a", "min_epoch": 2, "id": ctx_id, "reader": "bob"})),
        );
        assert_eq!(code, 200);
        assert_eq!(ok_get["data"]["secret"], "alpha");

        let (code, cross_tenant) = h.request(
            "POST",
            "/api/v2/context/get",
            Some(&json!({"tenant_id": "tenant_b", "min_epoch": 0, "id": ctx_id, "reader": "alice"})),
        );
        assert_eq!(code, 403, "cross-tenant must 403: {cross_tenant}");

        let (code, unauth) = h.request(
            "POST",
            "/api/v2/context/get",
            Some(&json!({"tenant_id": "tenant_a", "id": ctx_id, "reader": "charlie"})),
        );
        assert_eq!(code, 403, "unauthorized reader must 403: {unauth}");

        let (code, view) = h.request(
            "POST",
            "/api/v2/context/view",
            Some(&json!({"tenant_id": "tenant_a", "id": ctx_id, "reader": "bob", "byte_budget": 64})),
        );
        assert_eq!(code, 200, "view={view}");
        assert_eq!(view["truncated"], true);

        let (code, rev) = h.request(
            "POST",
            "/api/v2/context/revoke",
            Some(&json!({"id": ctx_id, "owner": "alice", "target": "bob"})),
        );
        assert_eq!(code, 200);
        assert_eq!(rev["revoked"], true);

        let (code, after_rev) = h.request(
            "POST",
            "/api/v2/context/get",
            Some(&json!({"tenant_id": "tenant_a", "id": ctx_id, "reader": "bob"})),
        );
        assert_eq!(code, 403, "revoked reader must 403: {after_rev}");

        let cap = h.vieg.capability_registry.issue(
            "cap_iso_1",
            "tenant_a",
            1,
            "alice",
            None,
            None,
            Vec::new(),
            None,
        );
        let (code, wrong_tenant_rev) = h.request(
            "POST",
            "/api/v2/capabilities/revoke",
            Some(&json!({"tenant_id": "tenant_b", "handle_id": cap.handle_id})),
        );
        assert_eq!(code, 403, "wrong_tenant_rev={wrong_tenant_rev}");
        let (code, cap_rev) = h.request(
            "POST",
            "/api/v2/capabilities/revoke",
            Some(&json!({"tenant_id": "tenant_a", "handle_id": cap.handle_id})),
        );
        assert_eq!(code, 200);
        assert_eq!(cap_rev["handle"]["revoked"], true);
    }

    #[test]
    fn http_v2_tenant_budgets_and_scoped_ipc() {
        let h = HttpHarness::start();
        let (code, set_b) = h.request(
            "POST",
            "/api/v2/tenants/budget",
            Some(&json!({"tenant_id": "acme", "max_calls": 42, "max_tokens": 9000})),
        );
        assert_eq!(code, 200, "set_b={set_b}");
        assert_eq!(set_b["max_calls"], 42);

        let (code, get_b) = h.request("GET", "/api/v2/tenants/budget?tenant_id=acme", None);
        assert_eq!(code, 200);
        assert_eq!(get_b["configured"], true);
        assert_eq!(get_b["max_tokens"], 9000);

        let (code, t_a) = h.request(
            "POST",
            "/api/v2/ipc/issue-token",
            Some(&json!({"tenant_id": "acme", "agent": "alice"})),
        );
        assert_eq!(code, 200);
        let (code, t_b) = h.request(
            "POST",
            "/api/v2/ipc/issue-token",
            Some(&json!({"tenant_id": "acme", "agent": "bob"})),
        );
        assert_eq!(code, 200);
        let tok_a = t_a["token"].as_str().unwrap();
        let tok_b = t_b["token"].as_str().unwrap();

        let (code, sent) = h.request(
            "POST",
            "/api/v2/ipc/send",
            Some(&json!({
                "tenant_id": "acme",
                "sender": "alice",
                "recipient": "bob",
                "token": tok_a,
                "payload": {"msg": "handoff"},
                "request_id": "req_1"
            })),
        );
        assert_eq!(code, 200, "sent={sent}");
        let msg_id = sent["message_id"].as_str().unwrap();

        let (code, cross) = h.request(
            "POST",
            "/api/v2/ipc/receive",
            Some(&json!({"tenant_id": "other", "recipient": "bob", "token": tok_b})),
        );
        assert_eq!(code, 403, "cross-tenant receive must fail closed: {cross}");

        let (code, recv) = h.request(
            "POST",
            "/api/v2/ipc/receive",
            Some(&json!({"tenant_id": "acme", "recipient": "bob", "token": tok_b})),
        );
        assert_eq!(code, 200);
        assert_eq!(recv["messages"].as_array().unwrap().len(), 1);
        assert_eq!(recv["messages"][0]["payload"]["msg"], "handoff");

        let (code, acked) = h.request(
            "POST",
            "/api/v2/ipc/ack",
            Some(&json!({"tenant_id": "acme", "recipient": "bob", "message_id": msg_id, "token": tok_b})),
        );
        assert_eq!(code, 200);
        assert_eq!(acked["acked"], true);

        let (code, _) = h.request(
            "POST",
            "/api/v2/ipc/revoke-token",
            Some(&json!({"tenant_id": "acme", "agent": "alice"})),
        );
        assert_eq!(code, 200);
        let (code, revoked_send) = h.request(
            "POST",
            "/api/v2/ipc/send",
            Some(&json!({
                "tenant_id": "acme",
                "sender": "alice",
                "recipient": "bob",
                "token": tok_a,
                "payload": {"msg": "denied"},
            })),
        );
        assert_eq!(code, 403, "revoked sender must 403: {revoked_send}");
    }

    #[test]
    fn http_v2_subprocess_side_effect_reconcile_and_manual_resolve() {
        let h = HttpHarness::start();
        let (code, run) = h.request(
            "POST",
            "/api/v2/workflows/run",
            Some(&json!({
                "workflow_id": "wf_sub_1",
                "tenant_id": "tenant_sub",
                "tasks": [{
                    "id": "step1",
                    "agent": "runner",
                    "query_type": "subprocess",
                    "side_effect_key": "se_http_1",
                    "query_data": {"sleep_ms": 15}
                }]
            })),
        );
        assert_eq!(code, 200, "run={run}");
        assert_eq!(run["states"]["step1"], "succeeded");
        assert!(run["results"]["step1"]["pid"].as_u64().unwrap() > 0);

        let (code, se) = h.request("GET", "/api/v2/side-effects?key=se_http_1", None);
        assert_eq!(code, 200, "se={se}");
        assert_eq!(se["status"], "committed");

        let (code, st) = h.request("GET", "/api/v2/workflows/status?workflow_id=wf_sub_1", None);
        assert_eq!(code, 200, "st={st}");

        // Prepare an uncertain non-idempotent side-effect checkpoint for reconcile + manual resolution.
        h.vieg
            .side_effect_ledger
            .prepare("se_manual_1", "t_man", "wf_man_1", "publish", 1, "publish")
            .unwrap();
        let man_tasks: Vec<DagNodeSpec> = serde_json::from_value(json!([
            {"id": "publish", "agent": "publisher", "side_effect_key": "se_manual_1", "idempotent": false}
        ]))
        .unwrap();
        let man_sig = aios_workflow::engine::compute_plan_signature(&man_tasks).unwrap();
        let mut snap = aios_workflow::checkpoint::CheckpointSnapshot::new("wf_man_1", Some(man_sig));
        snap.states.insert("publish".to_owned(), "running".to_owned());
        snap.attempts.insert("publish".to_owned(), 1);
        snap.leases.insert(
            "publish".to_owned(),
            aios_proto::LeaseRecord {
                lease_id: "wf_man_1:publish:1".to_owned(),
                workflow_id: "wf_man_1".to_owned(),
                task_id: "publish".to_owned(),
                agent: "publisher".to_owned(),
                attempt: 1,
                worker_pid: None,
                cgroup_path: None,
                started_at: 1.0,
                ttl_secs: 60.0,
                idempotent: false,
                tenant_id: "t_man".to_owned(),
                epoch: 1,
                side_effect_key: Some("se_manual_1".to_owned()),
                capability_id: None,
            },
        );
        h.vieg
            .engine
            .checkpoint_store()
            .save_full_snapshot(&snap)
            .unwrap();
        let (code, rec) = h.request(
            "POST",
            "/api/v2/workflows/reconcile",
            Some(&json!({
                "workflow_id": "wf_man_1",
                "tasks": [{"id": "publish", "agent": "publisher", "side_effect_key": "se_manual_1", "idempotent": false}]
            })),
        );
        assert_eq!(code, 200, "rec={rec}");
        let rec_arr = rec["reconciled"].as_array().unwrap();
        assert_eq!(rec_arr.len(), 1);
        assert_eq!(rec_arr[0][0], "publish");
        assert_eq!(rec_arr[0][1]["decision"], "require_manual");

        let (code, res) = h.request(
            "POST",
            "/api/v2/workflows/resolve-manual",
            Some(&json!({
                "workflow_id": "wf_man_1",
                "task_id": "publish",
                "target_state": "succeeded",
                "result_override": {"manual": true},
                "side_effect_key": "se_manual_1"
            })),
        );
        assert_eq!(code, 200, "res={res}");
        let se_after = h.vieg.side_effect_ledger.get("se_manual_1").unwrap().unwrap();
        assert_eq!(se_after.status, SideEffectStatus::Committed);
    }

    #[test]
    fn budget_view_placeholder_injects_context_and_strips_helper_keys() {
        let mut upstream = BTreeMap::new();
        upstream.insert(
            "dep_a".to_owned(),
            json!({"content": "{\"summary\":\"ok\"}", "raw_bytes": 4096, "truncated": true}),
        );
        let mut q1 = json!({
            "inject_upstream": true,
            "messages": [{"role": "user", "content": "Review:\n{{UPSTREAM_CONTEXT}}"}]
        });
        inject_upstream_budget_view(&mut q1, &upstream, None);
        assert!(q1.get("inject_upstream").is_none());
        let text = q1["messages"][0]["content"].as_str().unwrap();
        assert!(text.contains("[dep_a] {\"summary\":\"ok\"}"));
        assert!(!text.contains("{{UPSTREAM_CONTEXT}}"));

        let mut q2 = json!({
            "inject_upstream": true,
            "messages": [{"role": "user", "content": "Finalize"}]
        });
        inject_upstream_budget_view(&mut q2, &upstream, None);
        assert!(q2.get("inject_upstream").is_none());
        assert!(q2["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Upstream context:\n[dep_a]"));
    }

    #[test]
    fn http_v2_vec_audit_log_stale_rejection_and_persistent_budgets() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Server::runtime().unwrap();
        {
            let sdk = Arc::new(
                super::super::sdk::Sdk::start(dir.path(), None, false, runtime.handle()).unwrap(),
            );
            let ctrl = Arc::new(CgroupManager::new(None, false).unwrap());
            let vieg = Arc::new(
                ViegRuntime::open(dir.path(), runtime.handle().clone(), Arc::clone(&sdk), ctrl)
                    .unwrap(),
            );
            let r_budget = vieg.dispatch(
                "POST",
                "/api/v2/tenants/budget",
                "",
                &json!({"tenant_id": "t_persist", "max_calls": 17, "max_tokens": 4200}),
            );
            assert_eq!(r_budget.status_code(), 200);

            let r1 = vieg.dispatch(
                "POST",
                "/api/v2/workflows/run",
                "",
                &json!({
                    "workflow_id": "wf_vp_1",
                    "tenant_id": "t_persist",
                    "epoch": 1,
                    "min_valid_epoch": 1,
                    "incremental_revision": true,
                    "tasks": [
                        {"id": "step_a", "agent": "planner", "query_type": "pure", "query_data": {"value": 10}}
                    ]
                }),
            );
            assert_eq!(r1.status_code(), 200);

            let rev = vieg.dispatch(
                "POST",
                "/api/v2/tenants/revoke-epoch",
                "",
                &json!({"tenant_id": "t_persist", "max_epoch": 1}),
            );
            assert_eq!(rev.status_code(), 200);

            let r2 = vieg.dispatch(
                "POST",
                "/api/v2/workflows/run",
                "",
                &json!({
                    "workflow_id": "wf_vp_2",
                    "tenant_id": "t_persist",
                    "epoch": 2,
                    "min_valid_epoch": 2,
                    "incremental_revision": true,
                    "tasks": [
                        {"id": "step_a", "agent": "planner", "query_type": "pure", "query_data": {"value": 10}}
                    ]
                }),
            );
            assert_eq!(r2.status_code(), 200);
            let r2_json: Value = serde_json::from_slice(r2.body_bytes()).unwrap();
            assert!(
                r2_json["vec_stats"]["stale_rejections"].as_u64().unwrap() >= 1,
                "expected stale_rejections >= 1 after revoke-epoch: {r2_json}"
            );
            let _ = sdk.stop();
        }

        // Reopen ViegRuntime from the same directory: tenant budgets & vec audit log must persist.
        let sdk2 = Arc::new(
            super::super::sdk::Sdk::start(dir.path(), None, false, runtime.handle()).unwrap(),
        );
        let ctrl2 = Arc::new(CgroupManager::new(None, false).unwrap());
        let vieg2 = Arc::new(
            ViegRuntime::open(dir.path(), runtime.handle().clone(), Arc::clone(&sdk2), ctrl2)
                .unwrap(),
        );
        let gb = vieg2.dispatch("GET", "/api/v2/tenants/budget", "tenant_id=t_persist", &Value::Null);
        assert_eq!(gb.status_code(), 200);
        let gb_json: Value = serde_json::from_slice(gb.body_bytes()).unwrap();
        assert_eq!(gb_json["configured"], true);
        assert_eq!(gb_json["max_calls"], 17);
        assert_eq!(gb_json["max_tokens"], 4200);

        let log_rep = vieg2.dispatch("GET", "/api/v2/vec/audit-log", "tenant_id=t_persist&limit=50", &Value::Null);
        assert_eq!(log_rep.status_code(), 200);
        let log_json: Value = serde_json::from_slice(log_rep.body_bytes()).unwrap();
        assert!(log_json["stats"]["stale_rejections"].as_u64().unwrap() >= 1);
        let evs = log_json["events"].as_array().unwrap();
        assert!(evs.iter().any(|e| e["event"] == "stale_rejected"), "events={evs:?}");
        let _ = sdk2.stop();
    }

    #[test]
    fn dynamic_plan_validator_extracts_safe_spawn_tasks_and_rejects_unsafe() {
        let mut parsed = json!({
            "response": {
                "response_message": "```json\n{\"spawn_tasks\": [{\"id\": \"patch_shipping\", \"agent\": \"patcher\", \"query_type\": \"pure\", \"query_data\": {\"file\": \"shipping.py\"}, \"wire_into\": [\"review\"]}]}\n```"
            }
        });
        let query_data = json!({"dynamic_plan": true, "allowed_wire_into": ["review"]});
        parse_and_validate_dynamic_plan(&mut parsed, &query_data, "t_app").unwrap();
        assert_eq!(parsed["dynamic_plan_parsed"], true);
        assert_eq!(parsed["dynamic_spawn_count"], 1);
        assert_eq!(parsed["spawn_tasks"][0]["id"], "patch_shipping");
        assert_eq!(parsed["spawn_tasks"][0]["tenant_id"], "t_app");

        let mut bad_wire = json!({
            "response": {
                "response_message": "{\"spawn_tasks\": [{\"id\": \"p1\", \"query_type\": \"pure\", \"wire_into\": [\"unauthorized_node\"]}]}"
            }
        });
        assert!(parse_and_validate_dynamic_plan(&mut bad_wire, &query_data, "t_app").is_err());

        let mut bad_qtype = json!({
            "response": {
                "response_message": "{\"spawn_tasks\": [{\"id\": \"p1\", \"query_type\": \"subprocess\"}]}"
            }
        });
        assert!(parse_and_validate_dynamic_plan(&mut bad_qtype, &query_data, "t_app").is_err());
    }

    #[test]
    fn http_v2_admit_batch_executes_live_workflows_under_resource_caps() {
        let h = HttpHarness::start();
        let (code, rep) = h.request(
            "POST",
            "/api/v2/workflows/admit-batch",
            Some(&json!({
                "policy": "joint2",
                "capacity": {"cpu_milli": 500, "memory_mib": 256, "calls": 3},
                "execute_live": true,
                "jobs": [
                    {
                        "id": "job_heavy",
                        "tenant_id": "tenant_a",
                        "arrival_ms": 0,
                        "deadline_ms": 5000,
                        "estimated_duration_ms": 30,
                        "cpu_milli": 500,
                        "memory_mib": 256,
                        "estimated_calls": 2,
                        "workflow": {
                            "workflow_id": "wf_admit_heavy",
                            "tasks": [{"id": "n1", "agent": "w1", "query_type": "pure", "query_data": {"value": 1}}]
                        }
                    },
                    {
                        "id": "job_small",
                        "tenant_id": "tenant_b",
                        "arrival_ms": 0,
                        "deadline_ms": 5000,
                        "estimated_duration_ms": 20,
                        "cpu_milli": 500,
                        "memory_mib": 256,
                        "estimated_calls": 1,
                        "workflow": {
                            "workflow_id": "wf_admit_small",
                            "tasks": [{"id": "n1", "agent": "w2", "query_type": "pure", "query_data": {"value": 2}}]
                        }
                    },
                    {
                        "id": "job_over_budget",
                        "tenant_id": "tenant_c",
                        "arrival_ms": 0,
                        "deadline_ms": 5000,
                        "estimated_duration_ms": 20,
                        "cpu_milli": 250,
                        "memory_mib": 128,
                        "estimated_calls": 10
                    }
                ]
            })),
        );
        assert_eq!(code, 200, "admit-batch={rep}");
        assert_eq!(rep["policy"], "joint2");
        assert_eq!(rep["admitted_count"], 2);
        assert_eq!(rep["on_time_count"], 2);
        assert_eq!(rep["late_count"], 0);
        assert_eq!(rep["failed_count"], 0);
        assert_eq!(rep["rejected_budget_count"], 1);
        assert!(rep["workflow_results"]["wf_admit_small"].is_null());
        assert_eq!(rep["workflow_results"]["job_small"]["states"]["n1"], "succeeded");
        assert_eq!(rep["workflow_results"]["job_heavy"]["states"]["n1"], "succeeded");
    }

    #[test]
    fn http_v2_admit_batch_separates_failed_from_late() {
        let h = HttpHarness::start();
        let (code, rep) = h.request(
            "POST",
            "/api/v2/workflows/admit-batch",
            Some(&json!({
                "policy": "fifo",
                "capacity": {"cpu_milli": 500, "memory_mib": 256, "calls": 4},
                "execute_live": true,
                "jobs": [
                    {
                        "id": "job_fail",
                        "tenant_id": "tenant_fail",
                        "arrival_ms": 0,
                        "deadline_ms": 20_000,
                        "estimated_duration_ms": 30,
                        "cpu_milli": 500,
                        "memory_mib": 256,
                        "estimated_calls": 1,
                        "workflow": {
                            "workflow_id": "wf_admit_fail",
                            "tasks": [{
                                "id": "n1",
                                "agent": "w1",
                                "query_type": "pure",
                                "query_data": {"fail": true}
                            }]
                        }
                    }
                ]
            })),
        );
        assert_eq!(code, 200, "admit-batch-fail={rep}");
        assert_eq!(rep["admitted_count"], 1);
        assert_eq!(rep["failed_count"], 1);
        assert_eq!(rep["late_count"], 0);
        assert_eq!(rep["on_time_count"], 0);
        assert_eq!(rep["decisions"][0]["succeeded"], false);
        assert_eq!(rep["decisions"][0]["outcome"], "failed");
    }

    #[test]
    fn http_v2_shared_lease_ipc_refs_and_active_revocation_kills_bound_reader() {
        let h = HttpHarness::start();
        let (code, put_res) = h.request(
            "POST",
            "/api/v2/context/put",
            Some(&json!({
                "tenant_id": "t_shm",
                "epoch": 1,
                "owner": "inspector",
                "authorized": ["patcher"],
                "shared": true,
                "data": {"repo": "order_service", "files": {"pricing.py": "def f(): return 1\n"}}
            })),
        );
        assert_eq!(code, 200, "put={put_res}");
        let ctx_id = put_res["id"].as_str().unwrap().to_owned();

        let (code, t_insp) = h.request(
            "POST",
            "/api/v2/ipc/issue-token",
            Some(&json!({"tenant_id": "t_shm", "agent": "inspector"})),
        );
        assert_eq!(code, 200);
        let (code, t_patch) = h.request(
            "POST",
            "/api/v2/ipc/issue-token",
            Some(&json!({"tenant_id": "t_shm", "agent": "patcher"})),
        );
        assert_eq!(code, 200);

        let (code, sent) = h.request(
            "POST",
            "/api/v2/ipc/send",
            Some(&json!({
                "tenant_id": "t_shm",
                "sender": "inspector",
                "recipient": "patcher",
                "token": t_insp["token"],
                "refs": [ctx_id],
                "payload": {"stage": "inspect_complete"}
            })),
        );
        assert_eq!(code, 200, "sent={sent}");
        assert_eq!(sent["refs"][0], ctx_id);

        let (code, recv) = h.request(
            "POST",
            "/api/v2/ipc/receive",
            Some(&json!({"tenant_id": "t_shm", "recipient": "patcher", "token": t_patch["token"]})),
        );
        assert_eq!(code, 200);
        let received_ctx = recv["messages"][0]["refs"][0].as_str().unwrap();
        assert_eq!(received_ctx, ctx_id);

        let (code, lease) = h.request(
            "POST",
            "/api/v2/context/open-shared-lease",
            Some(&json!({
                "tenant_id": "t_shm",
                "id": received_ctx,
                "reader": "patcher",
                "min_epoch": 1,
                "bind_live_reader": true
            })),
        );
        assert_eq!(code, 200, "lease={lease}");
        let lease_id = lease["lease_id"].as_str().unwrap().to_owned();
        let reader_pid = lease["reader_pid"].as_u64().unwrap() as u32;
        assert!(Path::new(&format!("/proc/{reader_pid}")).exists());
        #[cfg(target_os = "linux")]
        assert_eq!(lease["shared_memfd"], true);

        let (code, rev) = h.request(
            "POST",
            "/api/v2/context/revoke-lease",
            Some(&json!({"tenant_id": "t_shm", "lease_id": lease_id})),
        );
        assert_eq!(code, 200, "rev={rev}");
        assert_eq!(rev["revoked"], true);
        assert_eq!(rev["acl_revoked"], true);
        assert!(
            rev["pids_terminated"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p.as_u64() == Some(u64::from(reader_pid))),
            "expected bound reader PID terminated: {rev}"
        );

        let (code, denied) = h.request(
            "POST",
            "/api/v2/context/open-shared-lease",
            Some(&json!({"tenant_id": "t_shm", "id": ctx_id, "reader": "patcher"})),
        );
        assert_eq!(code, 403, "revoked reader must be denied: {denied}");
    }

    #[test]
    fn http_v2_subprocess_writes_external_sink_and_result() {
        let h = HttpHarness::start();
        let sink_dir = tempfile::tempdir().unwrap();
        let sink_file = sink_dir.path().join("external_sink.jsonl");
        let sink_line = serde_json::json!({"publish_key": "se_sub_1", "ok": true}).to_string();
        let (code, rep) = h.request(
            "POST",
            "/api/v2/workflows/run",
            Some(&json!({
                "workflow_id": "wf_sub_sink",
                "tenant_id": "t_sub_sink",
                "tasks": [{
                    "id": "pub",
                    "agent": "publisher",
                    "query_type": "subprocess",
                    "idempotent": false,
                    "side_effect_key": "se_sub_1",
                    "query_data": {
                        "sleep_ms": 20,
                        "sink_path": sink_file.to_string_lossy(),
                        "sink_line": sink_line,
                        "result_payload": {"published": true}
                    }
                }]
            })),
        );
        assert_eq!(code, 200, "wf_sub_sink={rep}");
        assert_eq!(rep["states"]["pub"], "succeeded");
        let lines: Vec<String> = std::fs::read_to_string(&sink_file)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 1, "expected 1 sink line, got {lines:?}");
        assert_eq!(lines[0], sink_line);
    }

    #[test]
    fn budget_view_summarizes_llm_syscalls_and_enforces_byte_budget() {
        let mut upstream = BTreeMap::new();
        upstream.insert(
            "patch_pricing".to_owned(),
            json!({
                "syscall_id": "s1",
                "response": {
                    "finished": true,
                    "response_message": "def f():\n    return 42\n".repeat(40),
                    "metadata": {"usage": {"total_tokens": 500}}
                }
            }),
        );
        upstream.insert(
            "patch_shipping".to_owned(),
            json!({
                "syscall_id": "s2",
                "response": {
                    "finished": true,
                    "response_message": "def g():\n    return 99\n".repeat(40),
                }
            }),
        );
        let full = render_upstream_context(&upstream, None);
        assert!(full.contains("ok=true chars="), "full={full}");
        assert!(!full.contains("metadata"), "must strip noisy syscall envelope: {full}");
        let capped = render_upstream_context(&upstream, Some(120));
        assert!(capped.ends_with("...[truncated]"), "capped={capped}");
        assert!(capped.len() <= 120 + "...[truncated]".len());
    }
}
