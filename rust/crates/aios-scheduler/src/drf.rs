//! Dominant Resource Fairness (DRF), Aging & Agent Lifecycle Controller.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use aios_proto::{
    AgentFreezeHook, AgentQosHook, CpuWeightPolicy, FreezeState, GroupCommitStats,
    HarmonyFeedbackTick, PressureLevel, PriorityClass, PsiMetrics,
};
use parking_lot::{Condvar, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::SchedulerError;
use crate::resource::ResourceVector;

const STATE_HISTORY_CAPACITY: usize = 64;

static MONO_EPOCH: OnceLock<Instant> = OnceLock::new();

pub fn monotonic_now_secs() -> f64 {
    let epoch = MONO_EPOCH.get_or_init(Instant::now);
    Instant::now()
        .saturating_duration_since(*epoch)
        .as_secs_f64()
}

/// Lifecycle state of an Agent Control Block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentState {
    Created,
    Ready,
    Running,
    Paused,
    Terminated,
}

impl AgentState {
    /// Returns the lowercase string representation matching the Python runtime.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Terminated => "terminated",
        }
    }
}

impl fmt::Display for AgentState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn default_tenant() -> String {
    "default".to_owned()
}

/// Composite key isolating ACBs per tenant while preserving legacy `"default"` names.
#[must_use]
pub fn scoped_agent_key(tenant_id: &str, agent_name: &str) -> String {
    let tenant = tenant_id.trim();
    if tenant.is_empty() || tenant == "default" {
        agent_name.to_owned()
    } else {
        format!("{tenant}::{agent_name}")
    }
}

fn tenant_from_scoped_key(key: &str) -> &str {
    key.split_once("::").map_or("default", |(t, _)| t)
}

/// OS-level Agent Control Block (ACB).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentControlBlock {
    #[serde(default = "default_tenant")]
    pub tenant_id: String,
    pub agent_name: String,
    pub state: AgentState,
    pub allocated: ResourceVector,
    pub active_tasks: usize,
    pub resource_limit: ResourceVector,
    pub max_concurrent: usize,
    pub total_syscalls: u64,
    pub model_calls_used: u64,
    pub max_model_calls: u64,
    pub tokens_used: u64,
    pub input_tokens_used: u64,
    pub output_tokens_used: u64,
    pub max_tokens: u64,
    pub dominant_share: f64,
    pub cgroup_slices: Vec<serde_json::Value>,
    pub state_history: VecDeque<String>,
    pub last_scheduled_at: f64,
}

impl AgentControlBlock {
    /// Transitions the agent state, enforcing that `Terminated` is irreversible.
    pub fn transition_to(&mut self, new_state: AgentState) -> Result<(), SchedulerError> {
        if self.state == AgentState::Terminated && new_state != AgentState::Terminated {
            return Err(SchedulerError::TerminatedTransition {
                agent: self.agent_name.clone(),
                target: new_state.as_str().to_string(),
            });
        }
        if self.state != new_state {
            self.state = new_state;
            if self.state_history.len() >= STATE_HISTORY_CAPACITY {
                self.state_history.pop_front();
            }
            self.state_history.push_back(new_state.as_str().to_owned());
        }
        Ok(())
    }
}

/// Outcome of an atomic admission-and-acquire attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitOutcome {
    Admitted(ResourceVector),
    WaitPaused,
    WaitCapacity,
    RejectedTerminated,
    RejectedExceedsCapacity,
}

/// Total-ordered `f64` wrapper for priority queues.
#[derive(Debug, Clone, Copy)]
pub struct TotalF64(pub f64);

impl PartialEq for TotalF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0).is_eq()
    }
}

impl Eq for TotalF64 {}

impl PartialOrd for TotalF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TotalF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

struct HeapEntry<T> {
    aged: bool,
    deadline_ns: u128,
    dominant_share: TotalF64,
    created_ns: u128,
    seq: u64,
    item: T,
}

impl<T> PartialEq for HeapEntry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.aged == other.aged
            && self.deadline_ns == other.deadline_ns
            && self.dominant_share == other.dominant_share
            && self.created_ns == other.created_ns
            && self.seq == other.seq
    }
}

impl<T> Eq for HeapEntry<T> {}

impl<T> PartialOrd for HeapEntry<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for HeapEntry<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap: aged requests win first, then the earliest deadline and
        // the smallest weighted share/debt. Creation time breaks ties.
        self.aged
            .cmp(&other.aged)
            .then_with(|| other.deadline_ns.cmp(&self.deadline_ns))
            .then_with(|| other.dominant_share.cmp(&self.dominant_share))
            .then_with(|| other.created_ns.cmp(&self.created_ns))
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

/// O(log N) DRF + aging priority heap ordered by
/// `(aged_flag, TotalF64(dominant_share), created_ns, seq)`.
pub struct DrfFairHeap<T> {
    heap: BinaryHeap<HeapEntry<T>>,
    next_seq: u64,
}

impl<T> Default for DrfFairHeap<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> DrfFairHeap<T> {
    pub fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            next_seq: 0,
        }
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            heap: BinaryHeap::with_capacity(capacity),
            next_seq: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.heap.len()
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub fn clear(&mut self) {
        self.heap.clear();
    }

    pub fn push(&mut self, item: T, dominant_share: f64, created_ns: u128, aged: bool) {
        self.push_with_deadline(item, dominant_share, created_ns, aged, u128::MAX);
    }

    pub(crate) fn push_with_deadline(
        &mut self,
        item: T,
        dominant_share: f64,
        created_ns: u128,
        aged: bool,
        deadline_ns: u128,
    ) {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.heap.push(HeapEntry {
            aged,
            deadline_ns,
            dominant_share: TotalF64(dominant_share),
            created_ns,
            seq,
            item,
        });
    }

    pub fn pop(&mut self) -> Option<T> {
        self.heap.pop().map(|entry| entry.item)
    }

    pub fn pop_with_meta(&mut self) -> Option<(T, f64, u128, bool)> {
        self.heap.pop().map(|entry| {
            (
                entry.item,
                entry.dominant_share.0,
                entry.created_ns,
                entry.aged,
            )
        })
    }

    pub fn peek(&self) -> Option<&T> {
        self.heap.peek().map(|entry| &entry.item)
    }
}

struct PriorityAccount {
    class: PriorityClass,
    weight: f64,
    deficit: f64,
    updated_at: Instant,
}

impl PriorityAccount {
    fn decayed_deficit(&self) -> f64 {
        self.deficit * (-self.updated_at.elapsed().as_secs_f64() / 5.0).exp2()
    }
}

#[derive(Debug, Clone)]
pub struct TenantBudget {
    pub tenant_id: String,
    pub max_model_calls: u64,
    pub model_calls_used: u64,
    pub max_tokens: u64,
    pub tokens_used: u64,
    pub resource_limit: ResourceVector,
    pub allocated: ResourceVector,
}

struct DrfState {
    retained: HashMap<String, (ResourceVector, usize)>,
    capacity: ResourceVector,
    used: ResourceVector,
    aging_threshold_sec: f64,
    global_max_model_calls: u64,
    global_model_calls_used: u64,
    global_max_tokens: u64,
    global_tokens_used: u64,
    agents: HashMap<String, AgentControlBlock>,
    tenant_budgets: HashMap<String, TenantBudget>,
    priorities: HashMap<String, PriorityAccount>,
    pressure: PressureLevel,
    nominal_streak: u8,
    pressure_paused: HashSet<String>,
}

impl DrfState {
    fn update_dominant_share(acb: &mut AgentControlBlock, capacity: &ResourceVector) -> f64 {
        let cpu_s = acb.allocated.cpu_milli as f64 / capacity.cpu_milli as f64;
        let mem_s = acb.allocated.memory_bytes as f64 / capacity.memory_bytes as f64;
        let pid_s = acb.allocated.pids as f64 / capacity.pids as f64;
        acb.dominant_share = cpu_s.max(mem_s).max(pid_s);
        acb.dominant_share
    }

    fn register_agent_locked(
        &mut self,
        agent_name: &str,
        max_concurrent: usize,
        max_model_calls: u64,
        max_tokens: u64,
        resource_limit: Option<ResourceVector>,
    ) -> &mut AgentControlBlock {
        let capacity = self.capacity;
        let tenant_id = tenant_from_scoped_key(agent_name).to_owned();
        self.agents
            .entry(agent_name.to_string())
            .or_insert_with(|| AgentControlBlock {
                tenant_id,
                agent_name: agent_name.to_string(),
                state: AgentState::Ready,
                allocated: ResourceVector::zero(),
                active_tasks: 0,
                resource_limit: resource_limit.unwrap_or(capacity),
                max_concurrent,
                total_syscalls: 0,
                model_calls_used: 0,
                max_model_calls,
                tokens_used: 0,
                input_tokens_used: 0,
                output_tokens_used: 0,
                max_tokens,
                dominant_share: 0.0,
                cgroup_slices: Vec::new(),
                state_history: VecDeque::from(["created".to_owned(), "ready".to_owned()]),
                last_scheduled_at: monotonic_now_secs(),
            })
    }

    fn get_or_create_agent_locked(&mut self, agent_name: &str) -> &mut AgentControlBlock {
        let tid = tenant_from_scoped_key(agent_name);
        if let Some(tb) = self.tenant_budgets.get(tid).cloned() {
            self.register_agent_locked(
                agent_name,
                8,
                tb.max_model_calls,
                tb.max_tokens,
                Some(tb.resource_limit),
            )
        } else {
            self.register_agent_locked(agent_name, 4, 100, 200_000, None)
        }
    }

    fn admission_capacity(&self, agent: Option<&str>) -> ResourceVector {
        let interactive = agent
            .and_then(|name| self.priorities.get(name))
            .is_some_and(|priority| priority.class == PriorityClass::Interactive);
        if interactive || self.pressure != PressureLevel::Critical {
            return self.capacity;
        }
        ResourceVector::new(
            self.capacity
                .cpu_milli
                .saturating_sub(self.capacity.cpu_milli / 4),
            self.capacity
                .memory_bytes
                .saturating_sub(self.capacity.memory_bytes / 4),
            self.capacity.pids.saturating_sub(self.capacity.pids / 4),
        )
    }

    fn scheduling_score(&mut self, agent: &str) -> f64 {
        let capacity = self.capacity;
        let raw = Self::update_dominant_share(self.get_or_create_agent_locked(agent), &capacity);
        self.priorities.get(agent).map_or(raw, |priority| {
            let bias = match priority.class {
                PriorityClass::Interactive => -1.0,
                PriorityClass::Standard => 0.0,
                PriorityClass::Background => 1.0,
            };
            bias + (raw + priority.decayed_deficit()) / priority.weight
        })
    }

    fn can_admit_locked(&mut self, r: &ResourceVector, agent_name: Option<&str>) -> bool {
        if !r.fits_within(&self.capacity) {
            return false;
        }
        if let Some(name) = agent_name {
            let tenant_id = {
                let acb = self.get_or_create_agent_locked(name);
                if matches!(acb.state, AgentState::Paused | AgentState::Terminated) {
                    return false;
                }
                if acb.active_tasks >= acb.max_concurrent {
                    return false;
                }
                let Some(next_alloc) = acb.allocated.checked_add(r) else {
                    return false;
                };
                if !next_alloc.fits_within(&acb.resource_limit) {
                    return false;
                }
                acb.tenant_id.clone()
            };
            if let Some(tb) = self.tenant_budgets.get(&tenant_id) {
                if !tb
                    .allocated
                    .checked_add(r)
                    .is_some_and(|next| next.fits_within(&tb.resource_limit))
                {
                    return false;
                }
            }
        }
        self.used
            .checked_add(r)
            .is_some_and(|next_used| next_used.fits_within(&self.admission_capacity(agent_name)))
    }

    fn apply_acquire_locked(&mut self, agent_name: &str, r: ResourceVector) {
        let capacity = self.capacity;
        let used_next = self.used.checked_add(&r);
        let tenant_id = {
            let acb = self.get_or_create_agent_locked(agent_name);
            let _ = acb.transition_to(AgentState::Running);
            acb.active_tasks += 1;
            acb.allocated = acb.allocated.checked_add(&r).unwrap_or(acb.allocated);
            acb.total_syscalls += 1;
            acb.last_scheduled_at = monotonic_now_secs();
            Self::update_dominant_share(acb, &capacity);
            acb.tenant_id.clone()
        };
        if let Some(tb) = self.tenant_budgets.get_mut(&tenant_id) {
            tb.allocated = tb.allocated.checked_add(&r).unwrap_or(tb.allocated);
        }
        if let Some(next_used) = used_next {
            self.used = next_used;
        }
        if let Some(priority) = self.priorities.get_mut(agent_name) {
            let charged = (r.cpu_milli as f64 / capacity.cpu_milli as f64)
                .max(r.memory_bytes as f64 / capacity.memory_bytes as f64)
                .max(r.pids as f64 / capacity.pids as f64);
            priority.deficit = priority.decayed_deficit() + charged;
            priority.updated_at = Instant::now();
        }
    }

    fn release_locked(&mut self, agent: &str, resources: ResourceVector, slots: usize) {
        let capacity = self.capacity;
        self.used = self.used.saturating_sub(&resources);
        let tenant_id = {
            let acb = self.get_or_create_agent_locked(agent);
            acb.active_tasks = acb.active_tasks.saturating_sub(slots);
            if acb.active_tasks == 0 && acb.state == AgentState::Running {
                let _ = acb.transition_to(AgentState::Ready);
            }
            acb.allocated = acb.allocated.saturating_sub(&resources);
            Self::update_dominant_share(acb, &capacity);
            acb.tenant_id.clone()
        };
        if let Some(tb) = self.tenant_budgets.get_mut(&tenant_id) {
            tb.allocated = tb.allocated.saturating_sub(&resources);
        }
    }

    fn admission_status_locked(
        &mut self,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> AdmitOutcome {
        let r = req.unwrap_or_default();
        let capacity = self.capacity;
        let tenant_id = {
            let acb = self.get_or_create_agent_locked(agent_name);

            if acb.state == AgentState::Terminated {
                return AdmitOutcome::RejectedTerminated;
            }
            if !r.fits_within(&capacity)
                || !r.fits_within(&acb.resource_limit)
                || acb.max_concurrent == 0
            {
                return AdmitOutcome::RejectedExceedsCapacity;
            }
            if acb.state == AgentState::Paused {
                return AdmitOutcome::WaitPaused;
            }
            if acb.active_tasks >= acb.max_concurrent {
                return AdmitOutcome::WaitCapacity;
            }
            let Some(next_alloc) = acb.allocated.checked_add(&r) else {
                return AdmitOutcome::WaitCapacity;
            };
            if !next_alloc.fits_within(&acb.resource_limit) {
                return AdmitOutcome::WaitCapacity;
            }
            acb.tenant_id.clone()
        };
        if let Some(tb) = self.tenant_budgets.get(&tenant_id) {
            if !r.fits_within(&tb.resource_limit) {
                return AdmitOutcome::RejectedExceedsCapacity;
            }
            if !tb
                .allocated
                .checked_add(&r)
                .is_some_and(|next| next.fits_within(&tb.resource_limit))
            {
                return AdmitOutcome::WaitCapacity;
            }
        }
        let Some(next_used) = self.used.checked_add(&r) else {
            return AdmitOutcome::WaitCapacity;
        };
        if !next_used.fits_within(&self.admission_capacity(Some(agent_name))) {
            return AdmitOutcome::WaitCapacity;
        }

        AdmitOutcome::Admitted(r)
    }

    fn try_admit_and_acquire_locked(
        &mut self,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> AdmitOutcome {
        let outcome = self.admission_status_locked(agent_name, req);
        if let AdmitOutcome::Admitted(r) = outcome {
            self.apply_acquire_locked(agent_name, r);
        }
        outcome
    }
}

struct AdmissionWaiter {
    agent: String,
    resources: Option<ResourceVector>,
    blocking: Condvar,
    asynchronous: Notify,
}

impl AdmissionWaiter {
    fn wake(&self) {
        self.blocking.notify_one();
        self.asynchronous.notify_one();
    }
}

/// Removing a cancelled or completed future deregisters its waiter.
struct RegisteredWaiter<'a> {
    inner: &'a DrfInner,
    id: u64,
    waiter: Arc<AdmissionWaiter>,
}

impl Drop for RegisteredWaiter<'_> {
    fn drop(&mut self) {
        self.inner.waiters.lock().remove(&self.id);
    }
}

const FEEDBACK_WINDOW: usize = 32;
const FEEDBACK_TASK_TYPES: usize = 128;

/// A completed, deadline-bearing workflow observed by the runtime.
pub struct RuntimeFeedbackObservation<'a> {
    pub task_type: &'a str,
    pub latency: Duration,
    pub deadline: Duration,
    pub psi: &'a PsiMetrics,
    pub psi_freeze_events: u64,
    pub oom_kills: u64,
    pub group_commit: &'a GroupCommitStats,
}

struct DrfInner {
    state: Mutex<DrfState>,
    waiters: Mutex<HashMap<u64, Arc<AdmissionWaiter>>>,
    next_waiter: AtomicU64,
    freeze: RwLock<Option<Arc<dyn AgentFreezeHook>>>,
    qos: RwLock<Option<Arc<dyn AgentQosHook>>>,
    psi_trigger_active: AtomicBool,
    freeze_transition: Mutex<()>,
    pressure_feedback: Mutex<()>,
    completion_feedback: Mutex<HashMap<String, VecDeque<(Duration, bool)>>>,
    mutation_seq: AtomicU64,
}

/// Thread-safe, event-driven Dominant Resource Fairness (DRF) admission controller.
#[derive(Clone)]
pub struct DRFAdmissionController {
    inner: Arc<DrfInner>,
}

impl Default for DRFAdmissionController {
    fn default() -> Self {
        Self::new(4000, 1024 * 1024 * 1024, 128, 2.0, 1000, 2_000_000)
    }
}

impl DRFAdmissionController {
    /// Creates a new [`DRFAdmissionController`], clamping resource budgets to at least `1`.
    pub fn new(
        cpu_milli_budget: u64,
        memory_bytes_budget: u64,
        pids_budget: u64,
        aging_threshold_sec: f64,
        global_max_model_calls: u64,
        global_max_tokens: u64,
    ) -> Self {
        let capacity = ResourceVector::new(
            cpu_milli_budget.max(1),
            memory_bytes_budget.max(1),
            pids_budget.max(1),
        );
        Self {
            inner: Arc::new(DrfInner {
                state: Mutex::new(DrfState {
                    retained: HashMap::new(),
                    capacity,
                    used: ResourceVector::zero(),
                    aging_threshold_sec,
                    global_max_model_calls,
                    global_model_calls_used: 0,
                    global_max_tokens,
                    global_tokens_used: 0,
                    agents: HashMap::new(),
                    tenant_budgets: HashMap::new(),
                    priorities: HashMap::new(),
                    pressure: PressureLevel::Nominal,
                    nominal_streak: 0,
                    pressure_paused: HashSet::new(),
                }),
                waiters: Mutex::new(HashMap::new()),
                next_waiter: AtomicU64::new(0),
                freeze: RwLock::new(None),
                qos: RwLock::new(None),
                psi_trigger_active: AtomicBool::new(false),
                freeze_transition: Mutex::new(()),
                pressure_feedback: Mutex::new(()),
                completion_feedback: Mutex::new(HashMap::new()),
                mutation_seq: AtomicU64::new(0),
            }),
        }
    }

    /// Configures an aggregate resource, call, and token budget for `tenant_id`.
    pub fn set_tenant_budget(
        &self,
        tenant_id: &str,
        max_model_calls: u64,
        max_tokens: u64,
        resource_limit: Option<ResourceVector>,
    ) -> TenantBudget {
        let mut guard = self.inner.state.lock();
        let cap = resource_limit.unwrap_or(guard.capacity);
        let existing = guard.tenant_budgets.get(tenant_id).cloned();
        let budget = TenantBudget {
            tenant_id: tenant_id.to_owned(),
            max_model_calls,
            model_calls_used: existing.as_ref().map_or(0, |b| b.model_calls_used),
            max_tokens,
            tokens_used: existing.as_ref().map_or(0, |b| b.tokens_used),
            resource_limit: cap,
            allocated: existing.map_or_else(ResourceVector::zero, |b| b.allocated),
        };
        guard
            .tenant_budgets
            .insert(tenant_id.to_owned(), budget.clone());
        for acb in guard.agents.values_mut() {
            if acb.tenant_id == tenant_id {
                acb.max_model_calls = acb.max_model_calls.max(max_model_calls);
                acb.max_tokens = acb.max_tokens.max(max_tokens);
                acb.max_concurrent = acb.max_concurrent.max(8);
            }
        }
        let mut sum_calls = 0_u64;
        let mut sum_tokens = 0_u64;
        for tb in guard.tenant_budgets.values() {
            sum_calls = sum_calls.saturating_add(tb.max_model_calls);
            sum_tokens = sum_tokens.saturating_add(tb.max_tokens);
        }
        guard.global_max_model_calls = guard.global_max_model_calls.max(sum_calls);
        guard.global_max_tokens = guard.global_max_tokens.max(sum_tokens);
        budget
    }

    pub fn get_tenant_budget(&self, tenant_id: &str) -> Option<TenantBudget> {
        self.inner.state.lock().tenant_budgets.get(tenant_id).cloned()
    }

    pub fn register_agent_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
        max_concurrent: usize,
        max_model_calls: u64,
        max_tokens: u64,
        resource_limit: Option<ResourceVector>,
    ) -> AgentControlBlock {
        let key = scoped_agent_key(tenant_id, agent_name);
        self.register_agent(
            &key,
            max_concurrent,
            max_model_calls,
            max_tokens,
            resource_limit,
        )
    }

    pub fn get_agent_scoped(&self, tenant_id: &str, agent_name: &str) -> Option<AgentControlBlock> {
        self.get_agent(&scoped_agent_key(tenant_id, agent_name))
    }

    pub fn try_admit_and_acquire_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> AdmitOutcome {
        self.try_admit_and_acquire(&scoped_agent_key(tenant_id, agent_name), req)
    }

    pub fn release_scoped(&self, tenant_id: &str, agent_name: &str, req: ResourceVector) {
        self.release(&scoped_agent_key(tenant_id, agent_name), req);
    }

    pub fn pause_agent_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
    ) -> Result<AgentControlBlock, SchedulerError> {
        self.pause_agent(&scoped_agent_key(tenant_id, agent_name))
    }

    pub fn resume_agent_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
    ) -> Result<AgentControlBlock, SchedulerError> {
        self.resume_agent(&scoped_agent_key(tenant_id, agent_name))
    }

    pub fn terminate_agent_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
    ) -> Result<(AgentControlBlock, Vec<serde_json::Value>), SchedulerError> {
        self.terminate_agent(&scoped_agent_key(tenant_id, agent_name))
    }

    pub fn consume_model_budget_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
        calls: u64,
        tokens: u64,
    ) -> Result<(), SchedulerError> {
        self.consume_model_budget(&scoped_agent_key(tenant_id, agent_name), calls, tokens)
    }

    pub fn reserve_model_call_scoped(
        &self,
        tenant_id: &str,
        agent_name: &str,
        tokens: u64,
    ) -> Result<ModelReservation, SchedulerError> {
        self.reserve_model_call(&scoped_agent_key(tenant_id, agent_name), tokens)
    }

    /// Registers an agent idempotently, returning its [`AgentControlBlock`].
    pub fn register_agent(
        &self,
        agent_name: &str,
        max_concurrent: usize,
        max_model_calls: u64,
        max_tokens: u64,
        resource_limit: Option<ResourceVector>,
    ) -> AgentControlBlock {
        let mut guard = self.inner.state.lock();
        guard
            .register_agent_locked(
                agent_name,
                max_concurrent,
                max_model_calls,
                max_tokens,
                resource_limit,
            )
            .clone()
    }

    /// Gets or creates an agent with default limits (`max_concurrent=4, max_model_calls=100, max_tokens=200_000`).
    pub fn get_or_create_agent(&self, agent_name: &str) -> AgentControlBlock {
        let mut guard = self.inner.state.lock();
        guard.get_or_create_agent_locked(agent_name).clone()
    }

    /// Returns a snapshot of the agent's ACB if registered.
    pub fn get_agent(&self, agent_name: &str) -> Option<AgentControlBlock> {
        let guard = self.inner.state.lock();
        guard.agents.get(agent_name).cloned()
    }

    /// Returns all registered agent names.
    pub fn agent_names(&self) -> Vec<String> {
        let guard = self.inner.state.lock();
        guard.agents.keys().cloned().collect()
    }

    /// Attaches cgroup slice metadata to an agent.
    pub fn set_agent_cgroup_slices(&self, agent_name: &str, slices: Vec<serde_json::Value>) {
        let mut guard = self.inner.state.lock();
        let acb = guard.get_or_create_agent_locked(agent_name);
        acb.cgroup_slices = slices;
    }

    /// Install an optional real cgroup freezer before admitting worker tasks.
    pub fn set_freeze_hook(&self, hook: Arc<dyn AgentFreezeHook>) {
        let _transition = self.inner.freeze_transition.lock();
        *self.inner.freeze.write() = Some(hook);
    }

    /// Apply relative CPU weights to delegated agent cgroups when priorities change.
    pub fn set_qos_hook(&self, hook: Arc<dyn AgentQosHook>) {
        *self.inner.qos.write() = Some(hook);
    }

    /// A POLLPRI watcher owns the kernel freezer pulses when active. Sampled PSI
    /// still updates admission capacity and telemetry.
    pub fn set_psi_trigger_active(&self, active: bool) {
        self.inner
            .psi_trigger_active
            .store(active, AtomicOrdering::Release);
    }

    /// Pause admission and, for a delegated worker, verify that the OS froze its group.
    pub fn pause_agent(&self, agent_name: &str) -> Result<AgentControlBlock, SchedulerError> {
        self.change_pause(agent_name, true, false, false)
    }

    /// Verify an agent's group thaw, then resume admission and wake its waiters.
    pub fn resume_agent(&self, agent_name: &str) -> Result<AgentControlBlock, SchedulerError> {
        self.change_pause(agent_name, false, false, false)
    }

    /// Pauses or unpauses an existing agent, returning the Python-compatible state string.
    pub fn set_existing_agent_paused(
        &self,
        agent_name: &str,
        paused: bool,
    ) -> Result<String, SchedulerError> {
        self.change_pause(agent_name, paused, true, false)
            .map(|agent| agent.state.as_str().to_owned())
    }

    fn change_pause(
        &self,
        agent_name: &str,
        paused: bool,
        existing_only: bool,
        from_pressure: bool,
    ) -> Result<AgentControlBlock, SchedulerError> {
        const FREEZE_TIMEOUT_MS: u64 = 2_000;
        let _transition = self.inner.freeze_transition.lock();
        let hook = self.inner.freeze.read().clone();
        {
            let mut state = self.inner.state.lock();
            if from_pressure && !paused && !state.pressure_paused.contains(agent_name) {
                if let Some(agent) = state.agents.get(agent_name) {
                    return Ok(agent.clone());
                }
            }
            if !from_pressure {
                state.pressure_paused.remove(agent_name);
            }
            let agent = if existing_only {
                let agent = state
                    .agents
                    .get_mut(agent_name)
                    .ok_or_else(|| SchedulerError::AgentNotFound(agent_name.to_owned()))?;
                if agent.state == AgentState::Terminated {
                    return Err(SchedulerError::AgentTerminatedZh);
                }
                agent
            } else {
                state.get_or_create_agent_locked(agent_name)
            };
            if (agent.state == AgentState::Paused) == paused {
                if agent.state == AgentState::Terminated {
                    return Err(SchedulerError::TerminatedTransition {
                        agent: agent_name.to_owned(),
                        target: if agent.active_tasks == 0 {
                            "ready"
                        } else {
                            "running"
                        }
                        .to_owned(),
                    });
                }
                return Ok(agent.clone());
            }
            if paused {
                // Prevent new work before requesting the asynchronous kernel freeze.
                agent.transition_to(AgentState::Paused)?;
            }
        }

        if let Some(hook) = &hook {
            let result = if paused {
                hook.freeze_agent(agent_name, FREEZE_TIMEOUT_MS)
            } else {
                hook.thaw_agent(agent_name, FREEZE_TIMEOUT_MS)
            };
            let expected = if paused {
                FreezeState::Frozen
            } else {
                FreezeState::Thawed
            };
            let failure = match result {
                Ok(receipt) if receipt.state == expected => None,
                Ok(receipt) => Some(format!("kernel reported {:?}", receipt.state)),
                Err(error) => Some(error),
            };
            if let Some(reason) = failure {
                if paused {
                    self.restore_runnable_agent(agent_name)?;
                    self.wake_agent_waiters(agent_name);
                }
                return Err(SchedulerError::FreezeTransitionFailed {
                    agent: agent_name.to_owned(),
                    action: if paused { "freeze" } else { "thaw" }.to_owned(),
                    reason,
                });
            }
        }

        if paused {
            let mut state = self.inner.state.lock();
            if from_pressure && hook.is_some() {
                state.pressure_paused.insert(agent_name.to_owned());
            }
            Ok(state.get_or_create_agent_locked(agent_name).clone())
        } else {
            self.inner.state.lock().pressure_paused.remove(agent_name);
            let result = self.restore_runnable_agent(agent_name)?;
            self.wake_agent_waiters(agent_name);
            Ok(result)
        }
    }

    fn restore_runnable_agent(
        &self,
        agent_name: &str,
    ) -> Result<AgentControlBlock, SchedulerError> {
        let mut state = self.inner.state.lock();
        let agent = state.get_or_create_agent_locked(agent_name);
        let target = if agent.active_tasks == 0 {
            AgentState::Ready
        } else {
            AgentState::Running
        };
        agent.transition_to(target)?;
        Ok(agent.clone())
    }

    /// Assign scheduling precedence and a positive tenant share weight.
    pub fn set_agent_priority(
        &self,
        agent: &str,
        class: PriorityClass,
        tenant_weight: f64,
    ) -> Result<(), SchedulerError> {
        if !tenant_weight.is_finite() || tenant_weight <= 0.0 {
            return Err(SchedulerError::InvalidTenantWeight);
        }
        let _transition = self.inner.freeze_transition.lock();
        if let Some(hook) = self.inner.qos.read().as_ref() {
            hook.set_cpu_weight(agent, CpuWeightPolicy::default().weight_for(class))
                .map_err(|reason| SchedulerError::CpuWeightUpdateFailed {
                    agent: agent.to_owned(),
                    reason,
                })?;
        }
        let mut state = self.inner.state.lock();
        state.get_or_create_agent_locked(agent);
        let previous = state
            .priorities
            .get(agent)
            .map_or(0.0, PriorityAccount::decayed_deficit);
        state.priorities.insert(
            agent.to_owned(),
            PriorityAccount {
                class,
                weight: tenant_weight,
                deficit: previous,
                updated_at: Instant::now(),
            },
        );
        drop(state);
        self.inner
            .mutation_seq
            .fetch_add(1, AtomicOrdering::Release);
        self.wake_eligible_waiters();
        Ok(())
    }

    /// Apply a real PSI sample, freezing configured background agents at
    /// Critical pressure and thawing only pressure-owned pauses after three
    /// consecutive Nominal samples.
    pub fn apply_psi_feedback(&self, sample: &PsiMetrics) -> Result<PressureLevel, SchedulerError> {
        let _feedback = self.inner.pressure_feedback.lock();
        if sample.source == "unavailable"
            || (sample.cpu.is_none() && sample.memory.is_none() && sample.io.is_none())
        {
            return Ok(self.inner.state.lock().pressure);
        }
        let has_freezer = self.inner.freeze.read().is_some()
            && !self.inner.psi_trigger_active.load(AtomicOrdering::Acquire);
        let (level, freeze, thaw) = {
            let mut state = self.inner.state.lock();
            let before = state.pressure;
            match sample.pressure_level {
                PressureLevel::Nominal if before == PressureLevel::Critical => {
                    state.nominal_streak = state.nominal_streak.saturating_add(1);
                    if state.nominal_streak >= 3 {
                        state.pressure = PressureLevel::Nominal;
                    }
                }
                PressureLevel::Elevated if before == PressureLevel::Critical => {
                    state.nominal_streak = 0;
                }
                level => {
                    state.pressure = level;
                    state.nominal_streak = 0;
                }
            }
            let freeze: Vec<_> = if state.pressure == PressureLevel::Critical && has_freezer {
                state
                    .priorities
                    .iter()
                    .filter(|&(name, priority)| {
                        priority.class == PriorityClass::Background
                            && state.agents.get(name).is_some_and(|agent| {
                                matches!(agent.state, AgentState::Ready | AgentState::Running)
                            })
                    })
                    .map(|(name, _)| name.clone())
                    .collect()
            } else {
                Vec::new()
            };
            let thaw: Vec<_> = if state.pressure != PressureLevel::Critical {
                state.pressure_paused.iter().cloned().collect()
            } else {
                Vec::new()
            };
            (state.pressure, freeze, thaw)
        };
        self.inner
            .mutation_seq
            .fetch_add(1, AtomicOrdering::Release);
        let mut first_error = None;
        for (agent, paused) in freeze
            .into_iter()
            .map(|agent| (agent, true))
            .chain(thaw.into_iter().map(|agent| (agent, false)))
        {
            if let Err(error) = self.change_pause(&agent, paused, false, true) {
                first_error.get_or_insert(error);
            }
        }
        self.wake_eligible_waiters();
        first_error.map_or(Ok(level), Err)
    }

    /// Combine observed deadline outcomes and real kernel pressure for Harmony.
    /// Return no tick when the runtime cannot supply a pressure measurement.
    pub fn record_runtime_feedback(
        &self,
        observation: RuntimeFeedbackObservation<'_>,
    ) -> Option<HarmonyFeedbackTick> {
        let RuntimeFeedbackObservation {
            task_type,
            latency,
            deadline,
            psi,
            psi_freeze_events,
            oom_kills,
            group_commit,
        } = observation;
        if task_type.is_empty()
            || deadline.is_zero()
            || !matches!(psi.source.as_str(), "cgroup_v2" | "proc_pressure")
            || (psi.cpu.is_none() && psi.memory.is_none() && psi.io.is_none())
            || !psi.sampled_at.is_finite()
        {
            return None;
        }

        let mut feedback = self.inner.completion_feedback.lock();
        if feedback.len() == FEEDBACK_TASK_TYPES && !feedback.contains_key(task_type) {
            return None;
        }
        let window = feedback.entry(task_type.to_owned()).or_default();
        if window.len() == FEEDBACK_WINDOW {
            window.pop_front();
        }
        window.push_back((latency, latency <= deadline));
        let mut completed: Vec<_> = window.iter().map(|(elapsed, _)| *elapsed).collect();
        completed.sort_unstable();
        let p95_rank = (completed.len() * 95).div_ceil(100);
        let slo_hits = window.iter().filter(|(_, hit)| *hit).count();
        Some(HarmonyFeedbackTick {
            task_type: task_type.to_owned(),
            pressure_level: psi.pressure_level,
            urgent_p95_ms: completed[p95_rank - 1].as_secs_f64() * 1_000.0,
            slo_hit_rate: slo_hits as f64 / window.len() as f64,
            psi_freeze_events,
            oom_kills,
            group_commit_avg_batch: if group_commit.batches > 0 {
                group_commit.records_committed as f64 / group_commit.batches as f64
            } else {
                0.0
            },
            observed_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_secs_f64()),
        })
    }

    /// DRF priority, tenant deficit and resource share for ready DAG tasks.
    pub fn scheduling_score(&self, agent: &str) -> f64 {
        self.inner.state.lock().scheduling_score(agent)
    }

    pub(crate) fn fill_scheduling_scores<'a>(
        &self,
        agents: impl IntoIterator<Item = &'a str>,
        scores: &mut Vec<f64>,
    ) {
        scores.clear();
        let mut state = self.inner.state.lock();
        scores.extend(
            agents
                .into_iter()
                .map(|agent| state.scheduling_score(agent)),
        );
    }

    /// Irreversibly terminates an agent, clears and returns its cgroup slices, and notifies waiters.
    /// Existing `used` and `allocated` reservations remain intact until in-flight tasks release.
    pub fn terminate_agent(
        &self,
        agent_name: &str,
    ) -> Result<(AgentControlBlock, Vec<serde_json::Value>), SchedulerError> {
        let _transition = self.inner.freeze_transition.lock();
        let (acb_clone, old_slices) = {
            let mut guard = self.inner.state.lock();
            let acb = guard.get_or_create_agent_locked(agent_name);
            acb.transition_to(AgentState::Terminated)?;
            let old_slices = std::mem::take(&mut acb.cgroup_slices);
            let snapshot = acb.clone();
            guard.pressure_paused.remove(agent_name);
            (snapshot, old_slices)
        };
        self.wake_agent_waiters(agent_name);
        Ok((acb_clone, old_slices))
    }

    /// Atomically checks and pre-deducts global and per-agent model call and token budgets.
    pub fn consume_model_budget(
        &self,
        agent_name: &str,
        calls: u64,
        tokens: u64,
    ) -> Result<(), SchedulerError> {
        let mut guard = self.inner.state.lock();
        let _ = guard.get_or_create_agent_locked(agent_name);

        let (tenant_id, state, agent_calls_used, max_calls, agent_tokens_used, max_tokens) = {
            let acb = guard
                .agents
                .get(agent_name)
                .expect("agent was just created");
            (
                acb.tenant_id.clone(),
                acb.state,
                acb.model_calls_used,
                acb.max_model_calls,
                acb.tokens_used,
                acb.max_tokens,
            )
        };

        if matches!(state, AgentState::Paused | AgentState::Terminated) {
            return Err(SchedulerError::AgentInactive(state.as_str().to_string()));
        }

        let next_global_calls = guard
            .global_model_calls_used
            .checked_add(calls)
            .filter(|&v| v <= guard.global_max_model_calls)
            .ok_or(SchedulerError::GlobalModelCallsExceeded)?;

        let next_global_tokens = guard
            .global_tokens_used
            .checked_add(tokens)
            .filter(|&v| v <= guard.global_max_tokens)
            .ok_or(SchedulerError::GlobalTokensExceeded)?;

        let next_tenant_budget = if let Some(tb) = guard.tenant_budgets.get(&tenant_id) {
            let next_calls = tb
                .model_calls_used
                .checked_add(calls)
                .filter(|&v| v <= tb.max_model_calls)
                .ok_or_else(|| SchedulerError::TenantModelCallsExceeded {
                    tenant: tenant_id.clone(),
                    limit: tb.max_model_calls,
                })?;
            let next_tokens = tb
                .tokens_used
                .checked_add(tokens)
                .filter(|&v| v <= tb.max_tokens)
                .ok_or_else(|| SchedulerError::TenantTokensExceeded {
                    tenant: tenant_id.clone(),
                    limit: tb.max_tokens,
                })?;
            Some((next_calls, next_tokens))
        } else {
            None
        };

        let next_agent_calls = agent_calls_used
            .checked_add(calls)
            .filter(|&v| v <= max_calls)
            .ok_or_else(|| SchedulerError::AgentModelCallsExceeded {
                agent: agent_name.to_string(),
                limit: max_calls,
            })?;

        let next_agent_tokens = agent_tokens_used
            .checked_add(tokens)
            .filter(|&v| v <= max_tokens)
            .ok_or_else(|| SchedulerError::AgentTokensExceeded {
                agent: agent_name.to_string(),
                limit: max_tokens,
            })?;

        guard.global_model_calls_used = next_global_calls;
        guard.global_tokens_used = next_global_tokens;
        if let (Some((tc, tt)), Some(tb)) = (next_tenant_budget, guard.tenant_budgets.get_mut(&tenant_id)) {
            tb.model_calls_used = tc;
            tb.tokens_used = tt;
        }
        let acb = guard
            .agents
            .get_mut(agent_name)
            .expect("agent exists under lock");
        acb.model_calls_used = next_agent_calls;
        acb.tokens_used = next_agent_tokens;
        Ok(())
    }

    /// Reserve one model call and its estimated token cost under the same global lock.
    pub fn reserve_model_call(
        &self,
        agent: &str,
        tokens: u64,
    ) -> Result<ModelReservation, SchedulerError> {
        self.consume_model_budget(agent, 1, tokens)?;
        Ok(ModelReservation {
            controller: self.clone(),
            agent: agent.to_owned(),
            tokens,
        })
    }

    /// Records observed input and output token counts for an agent.
    pub fn record_token_usage(&self, agent_name: &str, input_tokens: u64, output_tokens: u64) {
        let mut guard = self.inner.state.lock();
        let acb = guard.get_or_create_agent_locked(agent_name);
        acb.input_tokens_used = acb.input_tokens_used.saturating_add(input_tokens);
        acb.output_tokens_used = acb.output_tokens_used.saturating_add(output_tokens);
    }

    /// Checks whether a resource request can currently be admitted.
    pub fn can_admit(&self, req: Option<ResourceVector>, agent_name: Option<&str>) -> bool {
        let r = req.unwrap_or_default();
        let mut guard = self.inner.state.lock();
        guard.can_admit_locked(&r, agent_name)
    }

    /// Non-blocking admission and resource acquisition, matching Python `acquire()`.
    pub fn acquire(
        &self,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> Result<ResourceVector, SchedulerError> {
        let r = req.unwrap_or_default();
        let mut guard = self.inner.state.lock();
        let state = guard.get_or_create_agent_locked(agent_name).state;
        if matches!(state, AgentState::Paused | AgentState::Terminated) {
            return Err(SchedulerError::AgentCannotExecute {
                agent: agent_name.to_string(),
                state: state.as_str().to_string(),
            });
        }
        if !guard.can_admit_locked(&r, Some(agent_name)) {
            return Err(SchedulerError::ReservationExceedsCapacity);
        }
        guard.apply_acquire_locked(agent_name, r);
        self.inner
            .mutation_seq
            .fetch_add(1, AtomicOrdering::Release);
        Ok(r)
    }

    /// Atomically checks admission and acquires resources in a single critical section.
    pub fn try_admit_and_acquire(
        &self,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> AdmitOutcome {
        let mut guard = self.inner.state.lock();
        let outcome = guard.try_admit_and_acquire_locked(agent_name, req);
        if matches!(outcome, AdmitOutcome::Admitted(_)) {
            self.inner
                .mutation_seq
                .fetch_add(1, AtomicOrdering::Release);
        }
        outcome
    }

    /// Blocks using a condvar until admission succeeds, is rejected, scheduler stops, or timeout elapses.
    pub fn wait_for_admit_blocking(
        &self,
        agent_name: &str,
        req: Option<ResourceVector>,
        timeout: Duration,
        is_active: &AtomicBool,
    ) -> Result<AdmitOutcome, SchedulerError> {
        let start = Instant::now();
        let registered = self.register_waiter(agent_name, req);
        let mut guard = self.inner.state.lock();
        loop {
            if !is_active.load(AtomicOrdering::Acquire) {
                return Err(SchedulerError::SchedulerStopped);
            }
            match guard.try_admit_and_acquire_locked(agent_name, req) {
                outcome @ AdmitOutcome::Admitted(_) => {
                    self.inner
                        .mutation_seq
                        .fetch_add(1, AtomicOrdering::Release);
                    return Ok(outcome);
                }
                outcome @ (AdmitOutcome::RejectedTerminated
                | AdmitOutcome::RejectedExceedsCapacity) => return Ok(outcome),
                AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity => {
                    let elapsed = start.elapsed();
                    if elapsed >= timeout {
                        return Err(SchedulerError::AdmissionTimeout);
                    }
                    let remaining = timeout - elapsed;
                    registered.waiter.blocking.wait_for(&mut guard, remaining);
                }
            }
        }
    }

    /// Asynchronously waits on a `tokio::sync::Notify` until admission succeeds, is rejected,
    /// scheduler stops, or timeout elapses.
    pub async fn wait_for_admit_async(
        &self,
        agent_name: &str,
        req: Option<ResourceVector>,
        timeout: Duration,
        is_active: &AtomicBool,
    ) -> Result<AdmitOutcome, SchedulerError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let registered = self.register_waiter(agent_name, req);
        loop {
            let notified = registered.waiter.asynchronous.notified();
            tokio::pin!(notified);
            {
                let mut guard = self.inner.state.lock();
                if !is_active.load(AtomicOrdering::Acquire) {
                    return Err(SchedulerError::SchedulerStopped);
                }
                match guard.try_admit_and_acquire_locked(agent_name, req) {
                    outcome @ AdmitOutcome::Admitted(_) => {
                        self.inner
                            .mutation_seq
                            .fetch_add(1, AtomicOrdering::Release);
                        return Ok(outcome);
                    }
                    outcome @ (AdmitOutcome::RejectedTerminated
                    | AdmitOutcome::RejectedExceedsCapacity) => return Ok(outcome),
                    AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity => {
                        notified.as_mut().enable();
                    }
                }
            }

            if tokio::time::Instant::now() >= deadline {
                return Err(SchedulerError::AdmissionTimeout);
            }

            tokio::select! {
                biased;
                _ = &mut notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    if !is_active.load(AtomicOrdering::Acquire) {
                        return Err(SchedulerError::SchedulerStopped);
                    }
                    return Err(SchedulerError::AdmissionTimeout);
                }
            }
        }
    }

    /// Releases previously acquired resources, transitioning `Running -> Ready` when `active_tasks == 0`,
    /// and notifies blocked/async admission waiters.
    pub fn release(&self, agent_name: &str, req: ResourceVector) {
        {
            let mut state = self.inner.state.lock();
            if let Some((resources, count)) = state.retained.get_mut(agent_name) {
                *resources = resources.saturating_sub(&req);
                *count = count.saturating_sub(1);
                if *count == 0 && *resources == ResourceVector::zero() {
                    state.retained.remove(agent_name);
                }
            }
            state.release_locked(agent_name, req, 1);
        }
        self.inner
            .mutation_seq
            .fetch_add(1, AtomicOrdering::Release);
        self.wake_eligible_waiters();
    }

    pub(crate) fn complete_syscall(
        &self,
        agent: &str,
        resources: ResourceVector,
        quarantined: bool,
    ) {
        if quarantined {
            let mut state = self.inner.state.lock();
            let retained = state
                .retained
                .entry(agent.to_owned())
                .or_insert((ResourceVector::zero(), 0));
            retained.0 = retained
                .0
                .checked_add(&resources)
                .expect("retained resources were admitted");
            retained.1 += 1;
            return;
        }
        self.inner.state.lock().release_locked(agent, resources, 1);
        self.inner
            .mutation_seq
            .fetch_add(1, AtomicOrdering::Release);
        self.wake_eligible_waiters();
    }

    pub(crate) fn reconcile_completed(
        &self,
        still_quarantined: &std::collections::HashSet<String>,
    ) {
        let mut state = self.inner.state.lock();
        for (agent, (resources, count)) in std::mem::take(&mut state.retained) {
            if still_quarantined.contains(&agent) {
                state.retained.insert(agent, (resources, count));
            } else {
                state.release_locked(&agent, resources, count);
                self.inner
                    .mutation_seq
                    .fetch_add(1, AtomicOrdering::Release);
            }
        }
    }

    /// Selects the next candidate index according to DRF + aging rules.
    pub fn select_next_index(
        &self,
        candidates: &[(&str, f64)],
        now_secs: f64,
    ) -> Result<usize, SchedulerError> {
        if candidates.is_empty() {
            return Err(SchedulerError::EmptyCandidates);
        }
        if candidates.len() == 1 {
            return Ok(0);
        }

        let mut guard = self.inner.state.lock();
        let aging_threshold = guard.aging_threshold_sec;
        let capacity = guard.capacity;

        let any_aged = candidates
            .iter()
            .any(|&(_, created)| (now_secs - created) >= aging_threshold);

        let mut best_idx: Option<usize> = None;
        let mut best_key: (f64, f64) = (f64::INFINITY, f64::INFINITY);

        for (idx, &(agent_name, created)) in candidates.iter().enumerate() {
            if any_aged && (now_secs - created) < aging_threshold {
                continue;
            }
            let acb = guard.get_or_create_agent_locked(agent_name);
            let share = DrfState::update_dominant_share(acb, &capacity);
            let key = (share, created);
            let is_better = match best_idx {
                None => true,
                Some(_) => match key.0.total_cmp(&best_key.0) {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => key.1.total_cmp(&best_key.1) == Ordering::Less,
                },
            };
            if is_better {
                best_idx = Some(idx);
                best_key = key;
            }
        }

        best_idx.ok_or(SchedulerError::EmptyCandidates)
    }

    /// Returns the agent's current dominant share (creating the ACB if absent).
    pub fn dominant_share_of(&self, agent_name: &str) -> f64 {
        let mut guard = self.inner.state.lock();
        let capacity = guard.capacity;
        let acb = guard.get_or_create_agent_locked(agent_name);
        DrfState::update_dominant_share(acb, &capacity)
    }

    /// Computes dominant shares for a batch of agent names under a single lock acquisition.
    pub fn fill_dominant_shares<'a, I>(&self, agents: I, out: &mut Vec<f64>)
    where
        I: IntoIterator<Item = &'a str>,
    {
        out.clear();
        let mut guard = self.inner.state.lock();
        let capacity = guard.capacity;
        for agent_name in agents {
            let acb = guard.get_or_create_agent_locked(agent_name);
            out.push(DrfState::update_dominant_share(acb, &capacity));
        }
    }

    /// Monotonically increasing sequence incremented on every resource acquire/release.
    pub fn mutation_seq(&self) -> u64 {
        self.inner.mutation_seq.load(AtomicOrdering::Acquire)
    }

    pub fn capacity(&self) -> ResourceVector {
        self.inner.state.lock().capacity
    }

    pub fn used(&self) -> ResourceVector {
        self.inner.state.lock().used
    }

    pub fn reset_used(&self) {
        self.inner.state.lock().used = ResourceVector::zero();
        self.wake_eligible_waiters();
    }

    /// Wait for eligibility only. The serial dispatcher takes the reservation when it can run the callback.
    pub async fn wait_until_admissible(
        &self,
        agent: &str,
        request: Option<ResourceVector>,
        deadline: Instant,
        active: &AtomicBool,
    ) {
        let registered = self.register_waiter(agent, request);
        loop {
            let notified = registered.waiter.asynchronous.notified();
            tokio::pin!(notified);
            {
                let mut state = self.inner.state.lock();
                notified.as_mut().enable();
                if !active.load(AtomicOrdering::Acquire)
                    || Instant::now() >= deadline
                    || !matches!(
                        state.admission_status_locked(agent, request),
                        AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity
                    )
                {
                    return;
                }
            }
            if tokio::time::timeout_at(deadline.into(), notified)
                .await
                .is_err()
            {
                return;
            }
        }
    }

    pub fn notify_waiters(&self) {
        let _state = self.inner.state.lock();
        for waiter in self.inner.waiters.lock().values() {
            waiter.wake();
        }
    }

    fn register_waiter(
        &self,
        agent: &str,
        resources: Option<ResourceVector>,
    ) -> RegisteredWaiter<'_> {
        let id = self.inner.next_waiter.fetch_add(1, AtomicOrdering::Relaxed);
        let waiter = Arc::new(AdmissionWaiter {
            agent: agent.to_owned(),
            resources,
            blocking: Condvar::new(),
            asynchronous: Notify::new(),
        });
        self.inner.waiters.lock().insert(id, Arc::clone(&waiter));
        RegisteredWaiter {
            inner: &self.inner,
            id,
            waiter,
        }
    }

    fn wake_agent_waiters(&self, agent: &str) {
        let _state = self.inner.state.lock();
        for waiter in self.inner.waiters.lock().values() {
            if waiter.agent == agent {
                waiter.wake();
            }
        }
    }

    fn wake_eligible_waiters(&self) {
        let mut state = self.inner.state.lock();
        for waiter in self.inner.waiters.lock().values() {
            if !matches!(
                state.admission_status_locked(&waiter.agent, waiter.resources),
                AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity
            ) {
                waiter.wake();
            }
        }
    }

    pub fn aging_threshold_sec(&self) -> f64 {
        self.inner.state.lock().aging_threshold_sec
    }

    pub fn set_aging_threshold_sec(&self, val: f64) {
        self.inner.state.lock().aging_threshold_sec = val;
    }

    pub fn global_max_model_calls(&self) -> u64 {
        self.inner.state.lock().global_max_model_calls
    }

    pub fn set_global_max_model_calls(&self, val: u64) {
        self.inner.state.lock().global_max_model_calls = val;
    }

    pub fn global_model_calls_used(&self) -> u64 {
        self.inner.state.lock().global_model_calls_used
    }

    pub fn set_global_model_calls_used(&self, val: u64) {
        self.inner.state.lock().global_model_calls_used = val;
    }

    pub fn global_max_tokens(&self) -> u64 {
        self.inner.state.lock().global_max_tokens
    }

    pub fn set_global_max_tokens(&self, val: u64) {
        self.inner.state.lock().global_max_tokens = val;
    }

    pub fn global_tokens_used(&self) -> u64 {
        self.inner.state.lock().global_tokens_used
    }

    pub fn set_global_tokens_used(&self, val: u64) {
        self.inner.state.lock().global_tokens_used = val;
    }

    /// Returns a JSON snapshot matching `DRFAdmissionController.snapshot()` in Python.
    pub fn snapshot(&self) -> serde_json::Value {
        let guard = self.inner.state.lock();
        let mut agents_map = serde_json::Map::with_capacity(guard.agents.len());
        for (name, acb) in &guard.agents {
            // Decimal formatting rounds the original binary float just as Python round(value, 4).
            let rounded_share = format!("{:.4}", acb.dominant_share).parse::<f64>().unwrap();
            agents_map.insert(
                name.clone(),
                serde_json::json!({
                    "state": acb.state.as_str(),
                    "state_history": acb.state_history,
                    "active_tasks": acb.active_tasks,
                    "allocated": acb.allocated,
                    "resource_limit": acb.resource_limit,
                    "dominant_share": rounded_share,
                    "total_syscalls": acb.total_syscalls,
                    "model_calls_used": acb.model_calls_used,
                    "max_model_calls": acb.max_model_calls,
                    "tokens_used": acb.tokens_used,
                    "input_tokens_used": acb.input_tokens_used,
                    "output_tokens_used": acb.output_tokens_used,
                    "max_tokens": acb.max_tokens,
                }),
            );
        }

        serde_json::json!({
            "capacity": guard.capacity,
            "used": guard.used,
            "global_model_calls": {
                "used": guard.global_model_calls_used,
                "limit": guard.global_max_model_calls,
            },
            "global_output_tokens": {
                "used": guard.global_tokens_used,
                "limit": guard.global_max_tokens,
                "accounting": "reserved_ceiling",
            },
            "agents": serde_json::Value::Object(agents_map),
        })
    }
}

/// A model reservation may be reconciled only once. Dropping it retains the
/// conservative reservation when provider usage is unknown.
pub struct ModelReservation {
    controller: DRFAdmissionController,
    agent: String,
    tokens: u64,
}

impl ModelReservation {
    pub fn settle(self, input: u64, output: u64) {
        let Some(actual) = input.checked_add(output) else {
            return;
        };
        let mut state = self.controller.inner.state.lock();
        state.global_tokens_used = state
            .global_tokens_used
            .saturating_sub(self.tokens)
            .saturating_add(actual);
        let mut tenant_id = None;
        if let Some(agent) = state.agents.get_mut(&self.agent) {
            agent.tokens_used = agent
                .tokens_used
                .saturating_sub(self.tokens)
                .saturating_add(actual);
            agent.input_tokens_used = agent.input_tokens_used.saturating_add(input);
            agent.output_tokens_used = agent.output_tokens_used.saturating_add(output);
            tenant_id = Some(agent.tenant_id.clone());
        }
        if let Some(tid) = tenant_id {
            if let Some(tb) = state.tenant_budgets.get_mut(&tid) {
                tb.tokens_used = tb
                    .tokens_used
                    .saturating_sub(self.tokens)
                    .saturating_add(actual);
            }
        }
    }
}

#[cfg(test)]
#[test]
fn observed_budget_reconciliation_keeps_uncertain_reservations() {
    let controller = DRFAdmissionController::new(1000, 1 << 20, 16, 1.0, 100, 10_000);
    let a = controller.reserve_model_call("alpha", 150).unwrap();
    let b = controller.reserve_model_call("beta", 180).unwrap();
    assert_eq!(controller.global_tokens_used(), 330);
    drop(b);
    a.settle(20, 30);
    assert_eq!(controller.global_tokens_used(), 230);
}

#[cfg(test)]
#[test]
fn tenant_scoped_acbs_isolate_same_agent_name_and_enforce_tenant_budgets() {
    let controller = DRFAdmissionController::new(4000, 1 << 30, 32, 1.0, 100, 100_000);
    controller.set_tenant_budget("tenant_a", 2, 500, Some(ResourceVector::new(1000, 1 << 28, 4)));
    controller.set_tenant_budget("tenant_b", 5, 5000, Some(ResourceVector::new(2000, 1 << 28, 8)));

    // Same agent name across two tenants must not share ACB or pause/budget state.
    controller.pause_agent_scoped("tenant_a", "worker").unwrap();
    assert_eq!(
        controller.try_admit_and_acquire_scoped("tenant_a", "worker", None),
        AdmitOutcome::WaitPaused
    );
    let held_b = controller.try_admit_and_acquire_scoped("tenant_b", "worker", None);
    assert!(matches!(held_b, AdmitOutcome::Admitted(_)));

    // Tenant A call budget stops at 2 without affecting Tenant B.
    controller.resume_agent_scoped("tenant_a", "worker").unwrap();
    controller.consume_model_budget_scoped("tenant_a", "worker", 2, 100).unwrap();
    assert!(matches!(
        controller.consume_model_budget_scoped("tenant_a", "worker", 1, 50),
        Err(SchedulerError::TenantModelCallsExceeded { .. })
    ));
    assert!(controller
        .consume_model_budget_scoped("tenant_b", "worker", 3, 200)
        .is_ok());
}
