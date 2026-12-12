//! Async DAG workflow engine backed by DRF admission, incremental WAL checkpoints, and JoinSet.

use crate::checkpoint::{
    now_unix_secs, transition_record, CheckpointRecord, CheckpointSnapshot, CheckpointStore,
};
use crate::contract::validate_contract;
use crate::dag::{
    validate_workflow_id, DagNodeSpec, TaskState, WorkflowDag, WorkflowGraphSnapshot,
};
use crate::frontier::Frontier;
use aios_proto::{LeaseRecord, ReconcileDecision};
use aios_scheduler::drf::{AdmitOutcome, DRFAdmissionController};
use aios_scheduler::error::SchedulerError;
use aios_scheduler::resource::ResourceVector;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::{Id, JoinSet};

const MAX_RECENT_GRAPHS: usize = 20;
const MAX_WORKERS_LIMIT: usize = 32;
const MAX_ADMISSION_TIMEOUT_SECS: f64 = 300.0;
const RETRY_BASE_DELAY: Duration = Duration::from_millis(50);
const RETRY_MAX_DELAY: Duration = Duration::from_secs(2);

/// Boxed future returned by task executors.
pub type TaskFuture = Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>;

/// Abstraction for executing an individual DAG task node.
pub trait WorkflowTaskExecutor: Send + Sync {
    /// A nested kernel syscall owns its own reservation, including process cleanup.
    fn delegates_admission(&self, _task: &DagNodeSpec) -> Result<bool, String> {
        Ok(false)
    }

    fn execute(
        &self,
        task: DagNodeSpec,
        upstream: BTreeMap<String, Value>,
        attempt: u32,
    ) -> TaskFuture;
}

impl<F> WorkflowTaskExecutor for F
where
    F: Fn(DagNodeSpec, BTreeMap<String, Value>, u32) -> TaskFuture + Send + Sync,
{
    fn execute(
        &self,
        task: DagNodeSpec,
        upstream: BTreeMap<String, Value>,
        attempt: u32,
    ) -> TaskFuture {
        self(task, upstream, attempt)
    }
}

/// Optional context-store integration hook for ACL-checked upstream context views.
pub trait WorkflowContextHook: Send + Sync {
    fn put(
        &self,
        owner_agent: &str,
        data: &Value,
        authorized_agents: &[String],
    ) -> Result<String, String>;

    fn build_budget_view(
        &self,
        ctx_id: &str,
        reader_agent: &str,
        byte_budget: usize,
    ) -> Result<Value, String>;

    fn grant_access(
        &self,
        ctx_id: &str,
        owner_agent: &str,
        target_agent: &str,
    ) -> Result<(), String>;

    fn grant_inherited_access(
        &self,
        ctx_id: &str,
        grantor: &str,
        target: &str,
    ) -> Result<(), String> {
        self.grant_access(ctx_id, grantor, target)
    }
}

#[derive(Debug, Default)]
struct GraphStoreState {
    active_workflows: HashSet<String>,
    recent_order: VecDeque<String>,
    graphs: BTreeMap<String, Arc<WorkflowGraphSnapshot>>,
}

/// Thread-safe, zero-copy store of active workflows and recent graph snapshots (capped at 20).
#[derive(Debug, Clone, Default)]
pub struct GraphStore {
    inner: Arc<Mutex<GraphStoreState>>,
}

impl GraphStore {
    /// Creates an empty `GraphStore`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks `workflow_id` as active or returns `"Workflow is already running"`.
    pub fn try_start(&self, workflow_id: &str) -> Result<(), String> {
        let mut guard = self.inner.lock();
        if guard.active_workflows.contains(workflow_id) {
            return Err("Workflow is already running".to_string());
        }
        guard.active_workflows.insert(workflow_id.to_string());
        Ok(())
    }

    /// Publishes a graph snapshot for `workflow_id`, moving it to most-recent and capping at 20.
    pub fn publish(&self, snapshot: WorkflowGraphSnapshot) -> Arc<WorkflowGraphSnapshot> {
        let arc_snap = Arc::new(snapshot);
        let wf_id = arc_snap.id.clone();
        let mut guard = self.inner.lock();
        guard.graphs.insert(wf_id.clone(), Arc::clone(&arc_snap));
        guard.recent_order.retain(|id| id != &wf_id);
        guard.recent_order.push_back(wf_id);
        while guard.recent_order.len() > MAX_RECENT_GRAPHS {
            if let Some(oldest) = guard.recent_order.pop_front() {
                guard.graphs.remove(&oldest);
            }
        }
        arc_snap
    }

    /// Marks any `waiting` or `running` nodes in the stored graph as `interrupted`.
    pub fn mark_interrupted(&self, workflow_id: &str) {
        let mut guard = self.inner.lock();
        let Some(existing) = guard.graphs.get(workflow_id) else {
            return;
        };
        let mut updated = (**existing).clone();
        let mut changed = false;
        for node in &mut updated.nodes {
            if matches!(node.state, TaskState::Waiting | TaskState::Running) {
                node.state = TaskState::Interrupted;
                changed = true;
            }
        }
        if changed {
            guard
                .graphs
                .insert(workflow_id.to_string(), Arc::new(updated));
        }
    }

    /// Removes `workflow_id` from the active workflow set.
    pub fn finish_active(&self, workflow_id: &str) {
        let mut guard = self.inner.lock();
        guard.active_workflows.remove(workflow_id);
    }

    /// Returns whether `workflow_id` is currently running.
    pub fn is_active(&self, workflow_id: &str) -> bool {
        self.inner.lock().active_workflows.contains(workflow_id)
    }

    fn get(&self, workflow_id: &str) -> Option<Arc<WorkflowGraphSnapshot>> {
        self.inner.lock().graphs.get(workflow_id).cloned()
    }

    /// Returns recent graph snapshots in most-recent-first order using zero-copy `Arc` clones.
    pub fn recent_graphs(&self) -> Vec<Arc<WorkflowGraphSnapshot>> {
        let guard = self.inner.lock();
        guard
            .recent_order
            .iter()
            .rev()
            .filter_map(|id| guard.graphs.get(id).cloned())
            .collect()
    }
}

/// Ready-task dispatch ordering inside a workflow DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SchedulingStrategy {
    #[default]
    Drf,
    Fifo,
    CriticalPath,
}

/// Configuration for running a workflow DAG.
#[derive(Debug, Clone)]
pub struct WorkflowRunOptions {
    pub resume: bool,
    pub plan_signature: Option<String>,
    pub byte_budget_per_dep: usize,
    pub max_workers: usize,
    pub admission_timeout: Duration,
    /// Scheduling strategy for ready DAG tasks (DRF by default; CriticalPath prioritizes deepest chains).
    pub strategy: SchedulingStrategy,
    /// Optional end-to-end SLA deadline from `submitted_at` (or workflow start).
    pub deadline: Option<Duration>,
    /// Optional timestamp when the request entered the admission queue.
    pub submitted_at: Option<Instant>,
    /// Only static, deterministic nodes without external side effects may be listed.
    /// Their terminal results are still durable. An interrupted node can be recomputed.
    pub replayable_tasks: &'static [&'static str],
}

impl Default for WorkflowRunOptions {
    fn default() -> Self {
        Self {
            resume: false,
            plan_signature: None,
            byte_budget_per_dep: 512,
            max_workers: 4,
            admission_timeout: Duration::from_secs(30),
            strategy: SchedulingStrategy::Drf,
            deadline: None,
            submitted_at: None,
            replayable_tasks: &[],
        }
    }
}

/// Final structured report produced by `NativeWorkflowEngine::run_workflow`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowReport {
    pub workflow_id: String,
    pub states: BTreeMap<String, String>,
    pub graph: WorkflowGraphSnapshot,
    pub attempts: BTreeMap<String, u32>,
    pub results: BTreeMap<String, Value>,
    pub context_refs: BTreeMap<String, String>,
    pub events: Vec<Value>,
    #[serde(default)]
    pub strategy: SchedulingStrategy,
    #[serde(default)]
    pub latency_ms: f64,
    #[serde(default)]
    pub submission_delay_ms: f64,
    #[serde(default)]
    pub deadline_met: Option<bool>,
}

/// Computes a deterministic SHA-256 plan signature for a list of task specs.
pub fn compute_plan_signature(tasks: &[DagNodeSpec]) -> Result<String, String> {
    let canonical = serde_json::to_vec(tasks)
        .map_err(|e| format!("Failed to serialize task plan for signature: {e}"))?;
    let digest = Sha256::digest(&canonical);
    Ok(hex_encode(&digest))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn enabled(feature: &str) -> bool {
    !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|s| s.trim() == feature))
}

/// Pure-Rust async DAG workflow engine built on `tokio::task::JoinSet`, DRF admission,
/// incremental WAL checkpoints, dynamic task spawning, and branch fault isolation.
#[derive(Clone)]
pub struct NativeWorkflowEngine {
    drf: DRFAdmissionController,
    is_active: Arc<AtomicBool>,
    checkpoint_store: CheckpointStore,
    graph_store: GraphStore,
    context_hook: Option<Arc<dyn WorkflowContextHook>>,
    fifo: bool,
    indexed: bool,
    batch_completions: bool,
    remaining_budget: bool,
}

impl NativeWorkflowEngine {
    /// Creates a new `NativeWorkflowEngine`.
    pub fn new(
        drf: DRFAdmissionController,
        is_active: Arc<AtomicBool>,
        checkpoint_dir: Option<PathBuf>,
    ) -> Result<Self, String> {
        Ok(Self {
            drf,
            is_active,
            checkpoint_store: CheckpointStore::new(checkpoint_dir)?,
            graph_store: GraphStore::new(),
            context_hook: None,
            indexed: enabled("A3"),
            batch_completions: enabled("A4"),
            remaining_budget: enabled("A1"),
            fifo: std::env::var_os("AIOS_WORKFLOW_SCHEDULER").is_some_and(|mode| mode == "fifo"),
        })
    }

    /// Attaches an optional `WorkflowContextHook` for ACL-checked context propagation.
    pub fn with_context_hook(mut self, hook: Arc<dyn WorkflowContextHook>) -> Self {
        self.context_hook = Some(hook);
        self
    }

    /// Returns a reference to the underlying `CheckpointStore`.
    pub fn checkpoint_store(&self) -> &CheckpointStore {
        &self.checkpoint_store
    }

    /// Returns a reference to the underlying `GraphStore`.
    pub fn graph_store(&self) -> &GraphStore {
        &self.graph_store
    }

    /// Returns recent graph snapshots (zero-copy `Arc`, most-recent-first, capped at 20).
    pub fn recent_graphs(&self) -> Vec<Arc<WorkflowGraphSnapshot>> {
        self.graph_store.recent_graphs()
    }

    /// Get the latest graph for one workflow.
    pub fn graph(&self, workflow_id: &str) -> Option<Arc<WorkflowGraphSnapshot>> {
        self.graph_store.get(workflow_id)
    }

    /// Runs a workflow DAG asynchronously to completion or failure.
    pub async fn run_workflow(
        &self,
        workflow_id: &str,
        tasks: Vec<DagNodeSpec>,
        options: WorkflowRunOptions,
        executor: Arc<dyn WorkflowTaskExecutor>,
    ) -> Result<WorkflowReport, String> {
        self.run_workflow_with_replayable_tasks(
            workflow_id,
            tasks,
            options,
            executor,
            HashSet::new(),
        )
        .await
    }

    /// Run while permitting recovery of caller-classified, side-effect-free
    /// tasks whose IDs are supplied at runtime.
    pub async fn run_workflow_with_replayable_tasks(
        &self,
        workflow_id: &str,
        tasks: Vec<DagNodeSpec>,
        mut options: WorkflowRunOptions,
        executor: Arc<dyn WorkflowTaskExecutor>,
        mut replayable_tasks: HashSet<String>,
    ) -> Result<WorkflowReport, String> {
        if self.fifo {
            options.strategy = SchedulingStrategy::Fifo;
        }
        replayable_tasks.extend(options.replayable_tasks.iter().map(|id| (*id).to_owned()));
        validate_workflow_id(workflow_id)?;
        if options.max_workers == 0 || options.max_workers > MAX_WORKERS_LIMIT {
            return Err("max_workers must be between 1 and 32".to_string());
        }
        let timeout_secs = options.admission_timeout.as_secs_f64();
        if timeout_secs <= 0.0 || timeout_secs > MAX_ADMISSION_TIMEOUT_SECS {
            return Err("admission_timeout must be between 0 and 300".to_string());
        }

        let started = Instant::now();
        if self.remaining_budget && options.deadline.is_some() {
            options.submitted_at.get_or_insert(started);
        }
        let submission_delay_ms = options
            .submitted_at
            .map(|t| started.saturating_duration_since(t).as_secs_f64() * 1000.0)
            .unwrap_or(0.0);

        let plan_sig = match options.plan_signature.clone() {
            Some(sig) => sig,
            None => compute_plan_signature(&tasks)?,
        };

        self.graph_store.try_start(workflow_id)?;
        let mut active_guard = ActiveWorkflowGuard {
            graph_store: self.graph_store.clone(),
            workflow_id: workflow_id.to_string(),
            completed: false,
        };

        let _run_lock = if enabled("A6") {
            self.checkpoint_store.try_lock_run(workflow_id)?
        } else {
            None
        };
        let mut dag = WorkflowDag::new(workflow_id, tasks)?;
        let mut events: Vec<Value> = Vec::new();

        if options.resume {
            if let Some(mut saved) = self.checkpoint_store.load_async(workflow_id).await? {
                recover_spawn_tasks(&mut dag, &saved)?;
                let known_ids: HashSet<String> = dag.node_ids().iter().cloned().collect();
                self.reconcile_saved_leases(
                    workflow_id,
                    &plan_sig,
                    &dag,
                    &known_ids,
                    &replayable_tasks,
                    &mut saved,
                )
                .await?;
                CheckpointStore::validate_resume(&saved, &plan_sig, &known_ids)?;
                for (tid, state) in &saved.states {
                    if let Some(node) = dag.get_mut(tid) {
                        let state = TaskState::from_str(state)?;
                        if state != TaskState::Interrupted {
                            node.state = state;
                        }
                        node.attempts = saved.attempts.get(tid).copied().unwrap_or_default();
                        node.result = saved.results.get(tid).cloned();
                        node.context_ref = saved.context_refs.get(tid).cloned();
                    }
                }
                events.extend(saved.events);
            }
        } else {
            self.checkpoint_store
                .start_run_async(workflow_id, &plan_sig)
                .await?;
        }

        self.graph_store.publish(dag.graph_snapshot());

        let mut join_set = InFlightTasks::default();
        if let Err(error) = self
            .run_ready_tasks(
                workflow_id,
                &plan_sig,
                &options,
                &executor,
                &mut dag,
                &mut events,
                &mut join_set,
                &replayable_tasks,
            )
            .await
        {
            // Python callbacks may already be performing observable work. Keep the
            // workflow active and their reservations held until those calls return.
            while join_set.join_next().await.is_some() {}
            return Err(error);
        }

        let graph = dag.full_graph();
        let states = dag.states_map();
        let attempts = dag.attempts_map();
        let results = dag.results_map();
        let context_refs = dag.context_refs_map();

        let final_snapshot = CheckpointSnapshot {
            workflow_id: workflow_id.to_string(),
            plan_signature: Some(plan_sig),
            updated_at: now_unix_secs(),
            states: states.clone(),
            attempts: attempts.clone(),
            spawned: dag.spawned_batches().to_vec(),
            leases: BTreeMap::new(),
            results: results.clone(),
            context_refs: context_refs.clone(),
            events: events.clone(),
        };
        self.checkpoint_store.compact_async(final_snapshot).await?;
        self.graph_store.publish(dag.graph_snapshot());
        active_guard.completed = true;

        let exec_elapsed = started.elapsed();
        let total_elapsed = options
            .submitted_at
            .map(|t| t.elapsed())
            .unwrap_or(exec_elapsed);
        let latency_ms = (exec_elapsed.as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0;
        let submission_delay_ms = (submission_delay_ms * 1000.0).round() / 1000.0;
        let all_terminal_ok = !states
            .values()
            .any(|st| matches!(st.as_str(), "failed" | "isolated_skipped" | "unschedulable"));
        let deadline_met = options
            .deadline
            .map(|limit| all_terminal_ok && total_elapsed <= limit);

        Ok(WorkflowReport {
            workflow_id: workflow_id.to_string(),
            states,
            graph,
            attempts,
            results,
            context_refs,
            events,
            strategy: options.strategy,
            latency_ms,
            submission_delay_ms,
            deadline_met,
        })
    }

    async fn reconcile_saved_leases(
        &self,
        workflow_id: &str,
        plan_sig: &str,
        dag: &WorkflowDag,
        known_ids: &HashSet<String>,
        replayable_tasks: &HashSet<String>,
        saved: &mut CheckpointSnapshot,
    ) -> Result<(), String> {
        if saved.plan_signature.as_deref() != Some(plan_sig)
            || saved.states.keys().any(|id| !known_ids.contains(id))
        {
            return CheckpointStore::validate_resume(saved, plan_sig, known_ids).map(|_| ());
        }

        // Decide every active lease before recording any transitions, so an
        // ambiguous live worker cannot leave a partially reconciled snapshot.
        let mut decisions = Vec::new();
        for (task_id, state) in &saved.states {
            if state != "running" {
                continue;
            }
            let lease = saved
                .leases
                .get(task_id)
                .ok_or("Recovery blocked: in-flight operations require reconciliation")?;
            let node = dag
                .get(task_id)
                .ok_or_else(|| format!("Recovery blocked: no definition for task '{task_id}'"))?;
            if lease.workflow_id != workflow_id
                || lease.task_id != *task_id
                || lease.agent != node.spec.agent_name()
                || saved.attempts.get(task_id).copied() != Some(lease.attempt)
            {
                return Err(format!(
                    "Recovery blocked: lease identity mismatch for '{task_id}'"
                ));
            }
            let decision = crate::reconciler::decide(lease, replayable_tasks.contains(task_id));
            match &decision {
                ReconcileDecision::RequireManual { reason } => {
                    return Err(format!("Recovery blocked for '{task_id}': {reason}"));
                }
                ReconcileDecision::AttachRunning { pid } => {
                    return Err(format!(
                        "Recovery blocked for '{task_id}': recorded worker pid {pid} remains active"
                    ));
                }
                _ => decisions.push((task_id.clone(), lease.attempt, decision)),
            }
        }
        let mut batch_records = Vec::new();
        let mut batch_updates = Vec::new();
        for (task_id, attempt, decision) in decisions {
            let (state, failure) = match &decision {
                ReconcileDecision::Replay { .. } => (TaskState::Waiting, None),
                ReconcileDecision::FailTerminal { reason, class } => (
                    TaskState::Failed,
                    Some(json!({"error": reason, "failure_class": class})),
                ),
                _ => continue,
            };
            let event = json!({
                "workflow_id": workflow_id,
                "task_id": task_id,
                "attempt": attempt,
                "state": state.as_str(),
                "reconciliation": decision,
                "time": now_unix_secs(),
            });
            batch_records.push(crate::checkpoint::transition_record(
                workflow_id,
                Some(plan_sig),
                &task_id,
                state,
                failure.as_ref(),
                None,
                &event,
                &[],
                &[],
                None,
            ));
            batch_updates.push((task_id, state, failure, event));
        }
        if !batch_records.is_empty() {
            self.checkpoint_store
                .append_batch_async(workflow_id, batch_records)
                .await?;
            for (task_id, state, failure, event) in batch_updates {
                saved.leases.remove(&task_id);
                saved
                    .states
                    .insert(task_id.clone(), state.as_str().to_owned());
                if let Some(failure) = failure {
                    saved.results.insert(task_id, failure);
                }
                saved.events.push(event);
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_ready_tasks(
        &self,
        workflow_id: &str,
        plan_sig: &str,
        options: &WorkflowRunOptions,
        executor: &Arc<dyn WorkflowTaskExecutor>,
        dag: &mut WorkflowDag,
        events: &mut Vec<Value>,
        join_set: &mut InFlightTasks,
        replayable_tasks: &HashSet<String>,
    ) -> Result<(), String> {
        let mut blocked_since: Option<Instant> = None;
        let mut retry_deadlines = restore_retry_deadlines(dag, events);

        let mut frontier = self
            .indexed
            .then(|| Frontier::new(dag, options.strategy == SchedulingStrategy::CriticalPath));
        loop {
            let skipped = match frontier.as_mut() {
                Some(index) => index.isolate(dag),
                None => dag.propagate_fault_isolation(),
            };
            if !skipped.is_empty() {
                let mut skipped_records = Vec::with_capacity(skipped.len());
                for tid in skipped {
                    let agent_name = dag
                        .get(&tid)
                        .map(|n| n.spec.agent_name().to_string())
                        .unwrap_or_else(|| tid.clone());
                    let ev = json!({
                        "workflow_id": workflow_id,
                        "task_id": tid,
                        "agent": agent_name,
                        "state": "isolated_skipped",
                        "reason": "upstream_dependency_failed",
                        "time": now_unix_secs(),
                    });
                    skipped_records.push(crate::checkpoint::transition_record(
                        workflow_id,
                        Some(plan_sig),
                        &tid,
                        TaskState::IsolatedSkipped,
                        None,
                        None,
                        &ev,
                        &[],
                        &[],
                        None,
                    ));
                    events.push(ev);
                }
                self.checkpoint_store
                    .append_batch_async(workflow_id, skipped_records)
                    .await?;
                self.graph_store.publish(dag.graph_snapshot());
                continue;
            }

            let now = Instant::now();
            retry_deadlines.retain(|_, deadline| *deadline > now);
            let mut ready_ids = match frontier.as_ref() {
                Some(_) if join_set.len() == options.max_workers => Vec::new(),
                Some(index) => index.ready_ids(dag),
                None => dag.ready_ids(),
            };
            ready_ids.retain(|id| !retry_deadlines.contains_key(id));
            let next_retry = retry_deadlines.values().copied().min();
            if ready_ids.is_empty() && join_set.is_empty() && next_retry.is_none() {
                break;
            }

            // Fill available worker slots ordered by the configured SchedulingStrategy.
            let mut dispatched_any = false;
            let mut terminated_or_unschedulable = false;
            if !ready_ids.is_empty() && join_set.len() < options.max_workers {
                let cp_depths = (frontier.is_none()
                    && options.strategy == SchedulingStrategy::CriticalPath)
                    .then(|| dag.critical_path_depths());
                let order_pos: Option<std::collections::HashMap<&str, usize>> =
                    frontier.is_none().then(|| {
                        dag.node_ids()
                            .iter()
                            .enumerate()
                            .map(|(i, id)| (id.as_str(), i))
                            .collect()
                    });
                let mut candidates: Vec<(usize, f64, usize, String)> = ready_ids
                    .iter()
                    .enumerate()
                    .filter_map(|(rank, tid)| {
                        dag.get(tid).map(|n| {
                            let share = if options.strategy == SchedulingStrategy::Fifo {
                                0.0
                            } else {
                                self.drf.scheduling_score(n.spec.agent_name())
                            };
                            let depth = cp_depths
                                .as_ref()
                                .and_then(|m| m.get(tid).copied())
                                .or_else(|| frontier.as_ref().map(|index| index.depth(tid)))
                                .unwrap_or(0);
                            let idx = order_pos
                                .as_ref()
                                .and_then(|m| m.get(tid.as_str()))
                                .copied()
                                .unwrap_or(rank);
                            (depth, share, idx, tid.clone())
                        })
                    })
                    .collect();
                match options.strategy {
                    SchedulingStrategy::CriticalPath => {
                        candidates.sort_by(|a, b| {
                            b.0.cmp(&a.0)
                                .then_with(|| a.1.total_cmp(&b.1))
                                .then_with(|| a.2.cmp(&b.2))
                        });
                    }
                    SchedulingStrategy::Drf => {
                        candidates.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
                    }
                    SchedulingStrategy::Fifo => {
                        candidates.sort_by_key(|candidate| candidate.2);
                    }
                }

                let mut batch = DispatchBatch::default();
                for (_, _, _, chosen_id) in candidates {
                    if join_set.len() + batch.tasks.len() >= options.max_workers {
                        break;
                    }
                    let Some(node_spec) = dag.get(&chosen_id).map(|n| n.spec.clone()) else {
                        continue;
                    };
                    let agent_name = node_spec.agent_name().to_string();
                    let req_vec = ResourceVector::new(
                        node_spec.resources.cpu_milli,
                        node_spec.resources.memory_bytes,
                        node_spec.resources.pids,
                    );

                    match self.drf.try_admit_and_acquire(&agent_name, Some(req_vec)) {
                        AdmitOutcome::Admitted(held_vec) => {
                            blocked_since = None;
                            if self.prepare_task_dispatch(
                                workflow_id,
                                plan_sig,
                                &chosen_id,
                                held_vec,
                                replayable_tasks.contains(&chosen_id),
                                options,
                                dag,
                                events,
                                &mut batch,
                            )? {
                                dispatched_any = true;
                            } else {
                                terminated_or_unschedulable = true;
                            }
                        }
                        AdmitOutcome::RejectedTerminated => {
                            if let Some(node) = dag.get_mut(&chosen_id) {
                                node.state = TaskState::Failed;
                            }
                            let ev = json!({
                                "workflow_id": workflow_id,
                                "task_id": chosen_id,
                                "agent": agent_name,
                                "state": "failed",
                                "reason": "agent_terminated",
                                "time": now_unix_secs(),
                            });
                            events.push(ev.clone());
                            batch.records.push(transition_record(
                                workflow_id,
                                Some(plan_sig),
                                &chosen_id,
                                TaskState::Failed,
                                None,
                                None,
                                &ev,
                                &[],
                                &[],
                                None,
                            ));
                            terminated_or_unschedulable = true;
                        }
                        AdmitOutcome::RejectedExceedsCapacity => {
                            if let Some(node) = dag.get_mut(&chosen_id) {
                                node.state = TaskState::Unschedulable;
                            }
                            let ev = json!({
                                "workflow_id": workflow_id,
                                "task_id": chosen_id,
                                "agent": agent_name,
                                "state": "unschedulable",
                                "reason": "exceeds_kernel_capacity",
                                "time": now_unix_secs(),
                            });
                            events.push(ev.clone());
                            batch.records.push(transition_record(
                                workflow_id,
                                Some(plan_sig),
                                &chosen_id,
                                TaskState::Unschedulable,
                                None,
                                None,
                                &ev,
                                &[],
                                &[],
                                None,
                            ));
                            terminated_or_unschedulable = true;
                        }
                        AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity => {
                            if self.fifo {
                                ready_ids.clear();
                                ready_ids.push(chosen_id);
                                break;
                            }
                        }
                    }
                }
                self.flush_dispatch_batch(
                    workflow_id,
                    batch,
                    join_set,
                    executor,
                    dag,
                    frontier.as_mut(),
                )
                .await?;
            }

            if dispatched_any || terminated_or_unschedulable {
                continue;
            }

            // A different agent may resume first. Only the future that wins this
            // poll acquires a reservation; dropping the others removes their waiters.
            let wait_for_admission = !ready_ids.is_empty() && join_set.len() < options.max_workers;
            let mut waiters = Vec::new();
            if wait_for_admission {
                let elapsed = blocked_since.get_or_insert_with(Instant::now).elapsed();
                let remaining = options
                    .admission_timeout
                    .checked_sub(elapsed)
                    .ok_or("Workflow resource admission timed out")?;
                let remaining = if self.remaining_budget {
                    deadline_remaining(options).map_or(remaining, |left| left.min(remaining))
                } else {
                    remaining
                };
                if remaining.is_zero() {
                    return Err("Workflow resource admission timed out".into());
                }
                waiters.extend(ready_ids.iter().filter_map(|id| {
                    let spec = &dag.get(id)?.spec;
                    let agent = spec.agent_name().to_owned();
                    let req = ResourceVector::new(
                        spec.resources.cpu_milli,
                        spec.resources.memory_bytes,
                        spec.resources.pids,
                    );
                    Some(Box::pin(async move {
                        (
                            id,
                            self.drf
                                .wait_for_admit_async(&agent, Some(req), remaining, &self.is_active)
                                .await,
                        )
                    }))
                }));
            } else {
                blocked_since = None;
            }
            let admission = std::future::poll_fn(|cx| {
                for waiter in &mut waiters {
                    if let std::task::Poll::Ready(outcome) = waiter.as_mut().poll(cx) {
                        return std::task::Poll::Ready(outcome);
                    }
                }
                std::task::Poll::Pending
            });
            let retry = async {
                if let Some(deadline) = next_retry {
                    tokio::time::sleep_until(deadline.into()).await;
                }
            };
            let (id, outcome) = tokio::select! {
                joined = join_set.join_next(), if !join_set.is_empty() => {
                    if let Some(joined) = joined {
                        blocked_since = None;
                        self.flush_completions(joined, join_set, CompletionState {
                            workflow_id, plan_sig, dag, events,
                            retry_deadlines: &mut retry_deadlines,
                            frontier: &mut frontier,
                        }).await?;
                    }
                    continue;
                }
                _ = retry, if next_retry.is_some() => continue,
                result = admission, if wait_for_admission => result,
            };
            match outcome {
                Ok(AdmitOutcome::Admitted(held)) => {
                    blocked_since = None;
                    let mut batch = DispatchBatch::default();
                    self.prepare_task_dispatch(
                        workflow_id,
                        plan_sig,
                        id,
                        held,
                        replayable_tasks.contains(id),
                        options,
                        dag,
                        events,
                        &mut batch,
                    )?;
                    self.flush_dispatch_batch(
                        workflow_id,
                        batch,
                        join_set,
                        executor,
                        dag,
                        frontier.as_mut(),
                    )
                    .await?;
                }
                Ok(_) => continue,
                Err(SchedulerError::SchedulerStopped) => {
                    return Err("Kernel stopped while workflow waited for admission".to_string());
                }
                Err(SchedulerError::AdmissionTimeout) => {
                    return Err("Workflow resource admission timed out".to_string());
                }
                Err(other) => return Err(other.to_string()),
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_task_dispatch(
        &self,
        workflow_id: &str,
        plan_sig: &str,
        chosen_id: &str,
        held_vec: ResourceVector,
        replayable: bool,
        options: &WorkflowRunOptions,
        dag: &mut WorkflowDag,
        events: &mut Vec<Value>,
        batch: &mut DispatchBatch,
    ) -> Result<bool, String> {
        let release_guard = DrfReleaseGuard {
            drf: self.drf.clone(),
            agent_name: dag
                .get(chosen_id)
                .map(|n| n.spec.agent_name().to_string())
                .unwrap_or_else(|| chosen_id.to_string()),
            held_vec: Some(held_vec),
        };

        let Some(spec) = dag.get(chosen_id).map(|n| n.spec.clone()) else {
            return Ok(false);
        };
        let agent_name = spec.agent_name().to_string();

        let attempt_no = {
            let node = dag
                .get_mut(chosen_id)
                .ok_or_else(|| format!("Missing node '{chosen_id}'"))?;
            node.attempts += 1;
            node.attempts
        };

        // Resolve upstream context views before launching task.
        let mut upstream_views = BTreeMap::new();
        let mut acl_error: Option<String> = None;
        let dep_budget = spec
            .context_byte_budget
            .unwrap_or(options.byte_budget_per_dep);
        for dep_id in &spec.depends_on {
            if let Some(dep_node) = dag.get(dep_id) {
                if let (Some(hook), Some(ctx_id)) =
                    (self.context_hook.as_ref(), dep_node.context_ref.as_ref())
                {
                    match hook.build_budget_view(ctx_id, &agent_name, dep_budget) {
                        Ok(view) => {
                            let content = view.get("content").cloned().unwrap_or(view);
                            upstream_views.insert(dep_id.clone(), content);
                        }
                        Err(err) => {
                            acl_error = Some(err);
                            break;
                        }
                    }
                } else if let Some(ref res) = dep_node.result {
                    upstream_views.insert(dep_id.clone(), res.clone());
                }
            }
        }

        if let Some(err) = acl_error {
            drop(release_guard);
            let err_val = json!({ "error": err });
            if let Some(node) = dag.get_mut(chosen_id) {
                node.state = TaskState::Failed;
                node.result = Some(err_val.clone());
            }
            let ev = json!({
                "workflow_id": workflow_id,
                "task_id": chosen_id,
                "agent": agent_name,
                "attempt": attempt_no,
                "state": "failed",
                "reason": err,
                "time": now_unix_secs(),
            });
            events.push(ev.clone());
            batch.records.push(transition_record(
                workflow_id,
                Some(plan_sig),
                chosen_id,
                TaskState::Failed,
                Some(&err_val),
                None,
                &ev,
                &[],
                &[],
                None,
            ));
            return Ok(false);
        }

        if let Some(node) = dag.get_mut(chosen_id) {
            node.state = TaskState::Running;
        }

        let running_ev = json!({
            "workflow_id": workflow_id,
            "task_id": chosen_id,
            "agent": agent_name,
            "attempt": attempt_no,
            "state": "running",
            "cgroup_mode": "admission_only",
            "time": now_unix_secs(),
        });
        events.push(running_ev.clone());
        let lease = LeaseRecord {
            lease_id: format!("{workflow_id}:{chosen_id}:{attempt_no}"),
            workflow_id: workflow_id.to_owned(),
            task_id: chosen_id.to_owned(),
            agent: agent_name,
            attempt: attempt_no,
            worker_pid: None,
            cgroup_path: None,
            started_at: now_unix_secs(),
            ttl_secs: if self.remaining_budget {
                deadline_remaining(options)
            } else {
                options.deadline
            }
            .unwrap_or(Duration::from_secs(300))
            .as_secs_f64(),
            idempotent: replayable,
        };
        batch.records.push(transition_record(
            workflow_id,
            Some(plan_sig),
            chosen_id,
            TaskState::Running,
            None,
            None,
            &running_ev,
            &[],
            &[],
            Some(&lease),
        ));
        batch.tasks.push(PendingDispatch {
            spec,
            upstream_views,
            attempt_no,
            release_guard,
        });
        Ok(true)
    }

    async fn flush_dispatch_batch(
        &self,
        workflow_id: &str,
        batch: DispatchBatch,
        join_set: &mut InFlightTasks,
        executor: &Arc<dyn WorkflowTaskExecutor>,
        dag: &WorkflowDag,
        frontier: Option<&mut Frontier>,
    ) -> Result<(), String> {
        // Validate admission delegation for every task before durably writing Running records.
        let mut delegated_flags = Vec::with_capacity(batch.tasks.len());
        for task in &batch.tasks {
            delegated_flags.push(executor.delegates_admission(&task.spec)?);
        }
        // Any error during this barrier drops all prepared reservations and
        // launches no side effect from this batch.
        let changed: Vec<_> = batch
            .records
            .iter()
            .filter_map(|r| match r {
                CheckpointRecord::State { task_id, .. } => Some(task_id.clone()),
                _ => None,
            })
            .collect();
        self.checkpoint_store
            .append_batch_async(workflow_id, batch.records)
            .await?;
        if let Some(index) = frontier {
            index.committed(dag, &changed);
        }
        if !changed.is_empty() {
            self.graph_store.publish(dag.graph_snapshot());
        }
        for (task, delegates) in batch.tasks.into_iter().zip(delegated_flags) {
            let PendingDispatch {
                spec,
                upstream_views,
                attempt_no,
                release_guard,
            } = task;
            let task_id = spec.id.clone();
            let exec = Arc::clone(executor);
            let guard_for_task = if delegates {
                // A nested syscall owns its reservation until process cleanup is confirmed.
                drop(release_guard);
                None
            } else {
                Some(release_guard)
            };

            join_set.spawn(task_id, attempt_no, async move {
                let _held = guard_for_task;
                let contract = spec.contract.clone();
                let val = exec.execute(spec, upstream_views, attempt_no).await?;
                validate_contract(&val, contract.as_ref())?;
                Ok(val)
            });
        }
        Ok(())
    }

    async fn flush_completions(
        &self,
        joined: Result<TaskOutcome, String>,
        join_set: &mut InFlightTasks,
        mut state: CompletionState<'_>,
    ) -> Result<(), String> {
        let workflow_id = state.workflow_id;
        // Drain only tasks already complete, never wait for a slow
        // sibling. The frontier is invisible until sync_data succeeds.
        let mut next = Some(joined);
        let mut records = Vec::new();
        let mut changed = Vec::new();
        let initial_len = state.dag.node_ids().len();
        while let Some(result) = next.take() {
            let outcome = match result {
                Ok(outcome) => outcome,
                Err(error) => {
                    self.checkpoint_store
                        .append_batch_async(workflow_id, records)
                        .await?;
                    return Err(error);
                }
            };
            let id = outcome.task_id.clone();
            match self.prepare_completion(outcome, &mut state) {
                Ok(record) => {
                    if let Some(record) = record {
                        records.push(record);
                    }
                    changed.push(id);
                }
                Err(error) => {
                    // A malformed later spawn must not discard an earlier
                    // successful side effect awaiting its acknowledgement.
                    self.checkpoint_store
                        .append_batch_async(workflow_id, records)
                        .await?;
                    return Err(error);
                }
            }
            // Rewiring must be durable before using it for another
            // child's inherited context permissions.
            if !self.batch_completions || state.dag.node_ids().len() != initial_len {
                break;
            }
            next = join_set.try_join_next();
        }
        self.checkpoint_store
            .append_batch_async(workflow_id, records)
            .await?;
        if let Some(index) = state.frontier.as_mut() {
            index.committed(state.dag, &changed);
        }
        self.graph_store.publish(state.dag.graph_snapshot());
        Ok(())
    }

    fn prepare_completion(
        &self,
        outcome: TaskOutcome,
        state: &mut CompletionState<'_>,
    ) -> Result<Option<CheckpointRecord>, String> {
        let workflow_id = state.workflow_id;
        let plan_sig = state.plan_sig;
        let dag = &mut *state.dag;
        let events = &mut *state.events;
        let frontier = state.frontier.as_ref();
        let retry_deadlines = &mut *state.retry_deadlines;
        let durable = self.checkpoint_store.checkpoint_dir().is_some();

        let task_id = outcome.task_id;
        let attempt_no = outcome.attempt_no;
        let Some(spec) = dag.get(&task_id).map(|n| n.spec.clone()) else {
            return Err(format!("Missing completed node '{task_id}'"));
        };
        let agent_name = spec.agent_name().to_string();

        match outcome.result {
            Err(task_error) => {
                if !outcome.join_failed && attempt_no <= spec.max_retries {
                    let backoff = retry_delay(attempt_no);
                    let deadline = Instant::now() + backoff;
                    let time = now_unix_secs();
                    if let Some(node) = dag.get_mut(&task_id) {
                        node.state = TaskState::Waiting;
                    }
                    let ev = json!({
                        "workflow_id": workflow_id,
                        "task_id": task_id,
                        "agent": agent_name,
                        "attempt": attempt_no,
                        "state": "retrying",
                        "error": task_error,
                        "time": time,
                        "retry_not_before": time + backoff.as_secs_f64(),
                    });
                    events.push(ev.clone());
                    let record = durable.then(|| {
                        transition_record(
                            workflow_id,
                            Some(plan_sig),
                            &task_id,
                            TaskState::Waiting,
                            None,
                            None,
                            &ev,
                            &[],
                            &[],
                            None,
                        )
                    });
                    retry_deadlines.insert(task_id, deadline);
                    Ok(record)
                } else {
                    let err_val = json!({ "error": task_error });
                    if let Some(node) = dag.get_mut(&task_id) {
                        node.state = TaskState::Failed;
                        node.result = Some(err_val.clone());
                    }
                    let ev = json!({
                        "workflow_id": workflow_id,
                        "task_id": task_id,
                        "agent": agent_name,
                        "attempt": attempt_no,
                        "state": "failed",
                        "error": task_error,
                        "time": now_unix_secs(),
                    });
                    events.push(ev.clone());
                    Ok(durable.then(|| {
                        transition_record(
                            workflow_id,
                            Some(plan_sig),
                            &task_id,
                            TaskState::Failed,
                            Some(&err_val),
                            None,
                            &ev,
                            &[],
                            &[],
                            None,
                        )
                    }))
                }
            }
            Ok(output_value) => {
                if let Some(node) = dag.get_mut(&task_id) {
                    node.state = TaskState::Succeeded;
                    node.result = Some(output_value.clone());
                }

                let spawn_list = extract_spawn_list(&output_value, &spec)?;
                let mut ctx_ref: Option<String> = None;
                if let Some(hook) = self.context_hook.as_ref() {
                    let mut authorized = match frontier {
                        Some(index) => index.downstream_agents(dag, &task_id),
                        None => dag.downstream_agents_for(&task_id),
                    };
                    for sp in &spawn_list {
                        authorized.push(sp.agent_name().to_string());
                    }
                    authorized.sort();
                    authorized.dedup();
                    let cid = hook.put(&agent_name, &output_value, &authorized)?;
                    if let Some(node) = dag.get_mut(&task_id) {
                        node.context_ref = Some(cid.clone());
                    }
                    ctx_ref = Some(cid);
                }

                let spawned_ids = dag.spawn_batch(&task_id, spawn_list.clone())?;
                if let Some(hook) = self.context_hook.as_ref() {
                    for sp in &spawn_list {
                        let target_ag = sp.agent_name();
                        if let Some(cid) = ctx_ref.as_deref() {
                            hook.grant_access(cid, &agent_name, target_ag)?;
                        }
                        if let Some(sp_node) = dag.get(&sp.id) {
                            let deps = sp_node.spec.depends_on.clone();
                            for dep_id in deps {
                                if let Some(dep_cid) =
                                    dag.get(&dep_id).and_then(|d| d.context_ref.as_deref())
                                {
                                    hook.grant_inherited_access(dep_cid, &agent_name, target_ag)?;
                                }
                            }
                        }
                    }
                }

                let mut ev = json!({
                    "workflow_id": workflow_id,
                    "task_id": task_id,
                    "agent": agent_name,
                    "attempt": attempt_no,
                    "state": "succeeded",
                    "context_ref": ctx_ref,
                    "spawned": spawned_ids,
                    "time": now_unix_secs(),
                });
                if output_value.is_null() {
                    ev["result_is_null"] = Value::Bool(true);
                }
                events.push(ev.clone());
                let persisted_specs = dag
                    .spawned_batches()
                    .last()
                    .filter(|batch| batch.parent == task_id)
                    .map_or(&[][..], |batch| batch.tasks.as_slice());
                Ok(durable.then(|| {
                    transition_record(
                        workflow_id,
                        Some(plan_sig),
                        &task_id,
                        TaskState::Succeeded,
                        Some(&output_value),
                        ctx_ref.as_deref(),
                        &ev,
                        &spawned_ids,
                        persisted_specs,
                        None,
                    )
                }))
            }
        }
    }
}

fn deadline_remaining(options: &WorkflowRunOptions) -> Option<Duration> {
    options.deadline.map(|limit| {
        limit.saturating_sub(options.submitted_at.map_or(Duration::ZERO, |t| t.elapsed()))
    })
}

fn retry_delay(attempt: u32) -> Duration {
    RETRY_BASE_DELAY
        .saturating_mul(2_u32.saturating_pow(attempt.saturating_sub(1)))
        .min(RETRY_MAX_DELAY)
}

fn restore_retry_deadlines(dag: &WorkflowDag, events: &[Value]) -> HashMap<String, Instant> {
    let now = Instant::now();
    let wall_time = now_unix_secs();
    events
        .iter()
        .filter_map(|event| {
            let retry_not_before = event["retry_not_before"].as_f64()?;
            let task_id = event["task_id"].as_str()?;
            let node = dag.get(task_id)?;
            if node.state != TaskState::Waiting
                || event["state"].as_str() != Some("retrying")
                || event["attempt"].as_u64() != Some(u64::from(node.attempts))
                || retry_not_before <= wall_time
            {
                return None;
            }
            // Bound the remaining delay even if the wall clock moved backwards.
            let remaining =
                (retry_not_before - wall_time).min(retry_delay(node.attempts).as_secs_f64());
            Some((task_id.to_owned(), now + Duration::from_secs_f64(remaining)))
        })
        .collect()
}

fn extract_spawn_list(
    output_value: &Value,
    spec: &DagNodeSpec,
) -> Result<Vec<DagNodeSpec>, String> {
    if let Some(spawn_val) = output_value.get("spawn_tasks") {
        if let Some(arr) = spawn_val.as_array() {
            let parsed: Vec<DagNodeSpec> = serde_json::from_value(Value::Array(arr.clone()))
                .map_err(|e| format!("Invalid dynamic spawn_tasks payload: {e}"))?;
            return Ok(parsed);
        }
    }
    Ok(spec.spawn_tasks.clone())
}

fn recover_spawn_tasks(dag: &mut WorkflowDag, saved: &CheckpointSnapshot) -> Result<(), String> {
    for batch in &saved.spawned {
        if !dag.contains(&batch.parent) {
            return Err(format!("Missing persisted spawn parent '{}'", batch.parent));
        }
        dag.spawn_batch(&batch.parent, batch.tasks.clone())?;
    }

    // Legacy snapshots and WAL records retained child IDs without definitions.
    // Their successful outputs or parent specification can supply definitions.
    let saved_ids: HashSet<&str> = saved.states.keys().map(String::as_str).collect();
    let mut idx = 0usize;
    while let Some(parent_id) = dag.node_ids().get(idx).cloned() {
        idx += 1;
        let Some(parent) = dag.get(&parent_id) else {
            continue;
        };
        let children = match saved.results.get(&parent_id) {
            Some(value) => extract_spawn_list(value, &parent.spec)?,
            None => parent.spec.spawn_tasks.clone(),
        };
        let to_recover: Vec<_> = children
            .into_iter()
            .filter(|child| saved_ids.contains(child.id.as_str()) && !dag.contains(&child.id))
            .collect();
        dag.spawn_batch(&parent_id, to_recover)?;
    }
    Ok(())
}

#[derive(Default)]
struct DispatchBatch {
    records: Vec<CheckpointRecord>,
    tasks: Vec<PendingDispatch>,
}

struct PendingDispatch {
    spec: DagNodeSpec,
    upstream_views: BTreeMap<String, Value>,
    attempt_no: u32,
    release_guard: DrfReleaseGuard,
}

#[derive(Default)]
struct InFlightTasks {
    tasks: JoinSet<Result<Value, String>>,
    metadata: HashMap<Id, (String, u32)>,
}

impl InFlightTasks {
    fn len(&self) -> usize {
        self.tasks.len()
    }

    fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    fn spawn(
        &mut self,
        task_id: String,
        attempt: u32,
        future: impl Future<Output = Result<Value, String>> + Send + 'static,
    ) {
        let handle = self.tasks.spawn(future);
        self.metadata.insert(handle.id(), (task_id, attempt));
    }

    async fn join_next(&mut self) -> Option<Result<TaskOutcome, String>> {
        let result = self.tasks.join_next_with_id().await?;
        Some(self.remove(result))
    }

    fn try_join_next(&mut self) -> Option<Result<TaskOutcome, String>> {
        let result = self.tasks.try_join_next_with_id()?;
        Some(self.remove(result))
    }

    fn remove(
        &mut self,
        joined: Result<(Id, Result<Value, String>), tokio::task::JoinError>,
    ) -> Result<TaskOutcome, String> {
        let (id, result, join_failed) = match joined {
            Ok((id, result)) => (id, result, false),
            Err(error) => {
                let reason = if error.is_panic() {
                    "workflow task panicked"
                } else {
                    "workflow task was cancelled"
                };
                (error.id(), Err(reason.to_owned()), true)
            }
        };

        self.metadata
            .remove(&id)
            .map(|(task_id, attempt_no)| TaskOutcome {
                task_id,
                attempt_no,
                result,
                join_failed,
            })
            .ok_or_else(|| format!("Missing workflow metadata for Tokio task {id}"))
    }
}

struct CompletionState<'a> {
    workflow_id: &'a str,
    plan_sig: &'a str,
    dag: &'a mut WorkflowDag,
    events: &'a mut Vec<Value>,
    retry_deadlines: &'a mut HashMap<String, Instant>,
    frontier: &'a mut Option<Frontier>,
}

struct TaskOutcome {
    task_id: String,
    attempt_no: u32,
    result: Result<Value, String>,
    join_failed: bool,
}

struct DrfReleaseGuard {
    drf: DRFAdmissionController,
    agent_name: String,
    held_vec: Option<ResourceVector>,
}

impl Drop for DrfReleaseGuard {
    fn drop(&mut self) {
        if let Some(vec) = self.held_vec.take() {
            self.drf.release(&self.agent_name, vec);
        }
    }
}

struct ActiveWorkflowGuard {
    graph_store: GraphStore,
    workflow_id: String,
    completed: bool,
}

impl Drop for ActiveWorkflowGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.graph_store.mark_interrupted(&self.workflow_id);
        }
        self.graph_store.finish_active(&self.workflow_id);
    }
}
