//! Verifiable Incremental Execution Graph (VIEG) & Agent Execution Object (AEO)
//! `/api/v2/*` runtime surface for `aiosd`.
#![allow(dead_code)]

use aios_cgroup::{AttemptGroup, CgroupManager, SpawnSpec};
use aios_ipc::{Envelope, Mailboxes, Message};
use aios_proto::{sha256_hex, BudgetView, CapabilityHandle, ResourceLimits};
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
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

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
    active_pids: Mutex<HashSet<u32>>,
}

impl ViegRevokeHook {
    fn track_pid(&self, pid: u32) {
        self.active_pids.lock().insert(pid);
    }

    fn untrack_pid(&self, pid: u32) {
        self.active_pids.lock().remove(&pid);
    }
}

impl CapabilityRevokeHook for ViegRevokeHook {
    fn on_revoke(&self, handle: &CapabilityHandle) -> Result<(), String> {
        if handle.ipc_token_id.is_some() {
            self.mailboxes
                .revoke_scoped(&handle.tenant_id, &handle.agent);
        }
        if let Some(pid) = handle.pid {
            if self.active_pids.lock().remove(&pid) {
                let _ = aios_cgroup::kill_pid(pid);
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
            active_pids: Mutex::new(HashSet::new()),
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
            data_dir: root,
        })
    }

    pub fn dispatch(self: &Arc<Self>, method: &str, path: &str, query: &str, body: &Value) -> Reply {
        match (method, path) {
            ("POST", "/api/v2/workflows/run") => self.handle_workflow_run(body),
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
            ("POST", "/api/v2/ipc/issue-token") => self.handle_ipc_issue_token(body),
            ("POST", "/api/v2/ipc/revoke-token") => self.handle_ipc_revoke_token(body),
            ("POST", "/api/v2/ipc/send") => self.handle_ipc_send(body),
            ("POST", "/api/v2/ipc/receive") => self.handle_ipc_receive(body),
            ("POST", "/api/v2/ipc/ack") => self.handle_ipc_ack(body),
            ("GET", "/api/v2/vec/stats") => self.handle_vec_stats(),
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

        let options = WorkflowRunOptions {
            resume: body["resume"].as_bool().unwrap_or(false),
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
            reconcile_live: body["reconcile_live"].as_bool().unwrap_or(false),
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

fn render_upstream_context(upstream: &BTreeMap<String, Value>) -> String {
    if upstream.is_empty() {
        return String::new();
    }
    let mut parts = Vec::with_capacity(upstream.len());
    for (dep_id, val) in upstream {
        let summary = if let Some(content) = val.get("content").and_then(Value::as_str) {
            content.to_owned()
        } else {
            serde_json::to_string(val).unwrap_or_default()
        };
        parts.push(format!("[{dep_id}] {summary}"));
    }
    parts.join("\n")
}

fn inject_upstream_budget_view(query_data: &mut Value, upstream: &BTreeMap<String, Value>) {
    let Some(obj) = query_data.as_object_mut() else {
        return;
    };
    let should_inject = obj
        .remove("inject_upstream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let rendered = render_upstream_context(upstream);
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
                    let mut query_data = data;
                    if query_type == "llm" {
                        inject_upstream_budget_view(&mut query_data, &upstream);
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
                    let parsed: Value = serde_json::from_slice(reply.body_bytes())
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
    let spec = SpawnSpec {
        program: PathBuf::from("/bin/sleep"),
        args: vec![secs.into()],
        env: BTreeMap::new(),
        cwd: None,
        stdin_pipe: false,
        pdeathsig: false,
        stdout_log: None,
        stderr_log: None,
    };
    let mut spawned = tokio::task::spawn_blocking({
        let group_ref = group.clone();
        move || group_ref.spawn(&spec)
    })
    .await
    .map_err(|e| format!("Subprocess spawn task panicked: {e}"))?
    .map_err(|e| format!("Subprocess spawn failed: {e}"))?;

    let pid = spawned.pid;
    rt.revoke_hook.track_pid(pid);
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
        Ok(true) => Ok(json!({
            "task_id": task.id,
            "pid": pid,
            "cgroup_path": cgroup_path,
            "status": 0,
        })),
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
        inject_upstream_budget_view(&mut q1, &upstream);
        assert!(q1.get("inject_upstream").is_none());
        let text = q1["messages"][0]["content"].as_str().unwrap();
        assert!(text.contains("[dep_a] {\"summary\":\"ok\"}"));
        assert!(!text.contains("{{UPSTREAM_CONTEXT}}"));

        let mut q2 = json!({
            "inject_upstream": true,
            "messages": [{"role": "user", "content": "Finalize"}]
        });
        inject_upstream_budget_view(&mut q2, &upstream);
        assert!(q2.get("inject_upstream").is_none());
        assert!(q2["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Upstream context:\n[dep_a]"));
    }
}
