//! Dominant Resource Fairness (DRF), Aging & Agent Lifecycle Controller.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::SchedulerError;
use crate::resource::ResourceVector;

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

/// OS-level Agent Control Block (ACB).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentControlBlock {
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
    pub state_history: Vec<String>,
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
            self.state_history.push(new_state.as_str().to_string());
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
    dominant_share: TotalF64,
    created_ns: u128,
    seq: u64,
    item: T,
}

impl<T> PartialEq for HeapEntry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.aged == other.aged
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
        // Max-heap: aged=true wins; smaller dominant_share, smaller created_ns, smaller seq win.
        self.aged
            .cmp(&other.aged)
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
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.heap.push(HeapEntry {
            aged,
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
        self.agents
            .entry(agent_name.to_string())
            .or_insert_with(|| AgentControlBlock {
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
                state_history: vec!["created".to_string(), "ready".to_string()],
                last_scheduled_at: monotonic_now_secs(),
            })
    }

    fn get_or_create_agent_locked(&mut self, agent_name: &str) -> &mut AgentControlBlock {
        self.register_agent_locked(agent_name, 4, 100, 200_000, None)
    }

    fn can_admit_locked(&mut self, r: &ResourceVector, agent_name: Option<&str>) -> bool {
        if !r.fits_within(&self.capacity) {
            return false;
        }
        if let Some(name) = agent_name {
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
        }
        self.used
            .checked_add(r)
            .is_some_and(|next_used| next_used.fits_within(&self.capacity))
    }

    fn apply_acquire_locked(&mut self, agent_name: &str, r: ResourceVector) {
        let capacity = self.capacity;
        let used_next = self.used.checked_add(&r);
        let acb = self.get_or_create_agent_locked(agent_name);
        let _ = acb.transition_to(AgentState::Running);
        acb.active_tasks += 1;
        acb.allocated = acb.allocated.checked_add(&r).unwrap_or(acb.allocated);
        acb.total_syscalls += 1;
        acb.last_scheduled_at = monotonic_now_secs();
        Self::update_dominant_share(acb, &capacity);
        if let Some(next_used) = used_next {
            self.used = next_used;
        }
    }

    fn release_locked(&mut self, agent: &str, resources: ResourceVector, slots: usize) {
        let capacity = self.capacity;
        self.used = self.used.saturating_sub(&resources);
        let acb = self.get_or_create_agent_locked(agent);
        acb.active_tasks = acb.active_tasks.saturating_sub(slots);
        if acb.active_tasks == 0 && acb.state == AgentState::Running {
            let _ = acb.transition_to(AgentState::Ready);
        }
        acb.allocated = acb.allocated.saturating_sub(&resources);
        Self::update_dominant_share(acb, &capacity);
    }

    fn admission_status_locked(
        &mut self,
        agent_name: &str,
        req: Option<ResourceVector>,
    ) -> AdmitOutcome {
        let r = req.unwrap_or_default();
        let capacity = self.capacity;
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
        let Some(next_used) = self.used.checked_add(&r) else {
            return AdmitOutcome::WaitCapacity;
        };
        if !next_used.fits_within(&capacity) {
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

struct DrfInner {
    state: Mutex<DrfState>,
    cv: Condvar,
    notify: Notify,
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
                }),
                cv: Condvar::new(),
                notify: Notify::new(),
                mutation_seq: AtomicU64::new(0),
            }),
        }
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

    /// Transitions an agent to `Paused` (creating it first if absent).
    pub fn pause_agent(&self, agent_name: &str) -> Result<AgentControlBlock, SchedulerError> {
        let mut guard = self.inner.state.lock();
        let acb = guard.get_or_create_agent_locked(agent_name);
        acb.transition_to(AgentState::Paused)?;
        Ok(acb.clone())
    }

    /// Transitions an agent back to `Ready` (or `Running` if it has active tasks) and notifies waiters.
    pub fn resume_agent(&self, agent_name: &str) -> Result<AgentControlBlock, SchedulerError> {
        let res = {
            let mut guard = self.inner.state.lock();
            let acb = guard.get_or_create_agent_locked(agent_name);
            let target = if acb.active_tasks == 0 {
                AgentState::Ready
            } else {
                AgentState::Running
            };
            acb.transition_to(target)?;
            acb.clone()
        };
        self.signal_admission_change();
        Ok(res)
    }

    /// Pauses or unpauses an existing agent, returning `AgentNotFound` or `AgentTerminatedZh` on invalid targets.
    pub fn set_existing_agent_paused(
        &self,
        agent_name: &str,
        paused: bool,
    ) -> Result<String, SchedulerError> {
        let state_str = {
            let mut guard = self.inner.state.lock();
            let agent = guard
                .agents
                .get_mut(agent_name)
                .ok_or_else(|| SchedulerError::AgentNotFound(agent_name.to_string()))?;
            if agent.state == AgentState::Terminated {
                return Err(SchedulerError::AgentTerminatedZh);
            }
            let target = if paused {
                AgentState::Paused
            } else if agent.active_tasks > 0 {
                AgentState::Running
            } else {
                AgentState::Ready
            };
            agent.transition_to(target)?;
            agent.state.as_str().to_string()
        };
        if !paused {
            self.signal_admission_change();
        }
        Ok(state_str)
    }

    /// Irreversibly terminates an agent, clears and returns its cgroup slices, and notifies waiters.
    /// Existing `used` and `allocated` reservations remain intact until in-flight tasks release.
    pub fn terminate_agent(
        &self,
        agent_name: &str,
    ) -> Result<(AgentControlBlock, Vec<serde_json::Value>), SchedulerError> {
        let (acb_clone, old_slices) = {
            let mut guard = self.inner.state.lock();
            let acb = guard.get_or_create_agent_locked(agent_name);
            acb.transition_to(AgentState::Terminated)?;
            let old_slices = std::mem::take(&mut acb.cgroup_slices);
            (acb.clone(), old_slices)
        };
        self.signal_admission_change();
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

        let (state, agent_calls_used, max_calls, agent_tokens_used, max_tokens) = {
            let acb = guard
                .agents
                .get(agent_name)
                .expect("agent was just created");
            (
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
        let acb = guard
            .agents
            .get_mut(agent_name)
            .expect("agent exists under lock");
        acb.model_calls_used = next_agent_calls;
        acb.tokens_used = next_agent_tokens;
        Ok(())
    }

    /// Reserve one model call and its estimated token cost under the same global lock.
    pub fn reserve_model_call(&self, agent: &str, tokens: u64) -> Result<ModelReservation, SchedulerError> {
        self.consume_model_budget(agent, 1, tokens)?;
        Ok(ModelReservation { controller: self.clone(), agent: agent.to_owned(), tokens })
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
                    self.inner.cv.wait_for(&mut guard, remaining);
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
        loop {
            let notified = self.inner.notify.notified();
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
        self.signal_admission_change();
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
        self.signal_admission_change();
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
    }

    /// Wait for eligibility only. The serial dispatcher takes the reservation when it can run the callback.
    pub async fn wait_until_admissible(
        &self,
        agent: &str,
        request: Option<ResourceVector>,
        deadline: Instant,
        active: &AtomicBool,
    ) {
        loop {
            let notified = self.inner.notify.notified();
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
        {
            let _guard = self.inner.state.lock();
        }
        self.signal_admission_change();
    }

    fn signal_admission_change(&self) {
        self.inner.cv.notify_all();
        self.inner.notify.notify_waiters();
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
        let Some(actual) = input.checked_add(output) else { return; };
        let mut state = self.controller.inner.state.lock();
        state.global_tokens_used = state.global_tokens_used.saturating_sub(self.tokens).saturating_add(actual);
        if let Some(agent) = state.agents.get_mut(&self.agent) {
            agent.tokens_used = agent.tokens_used.saturating_sub(self.tokens).saturating_add(actual);
            agent.input_tokens_used = agent.input_tokens_used.saturating_add(input);
            agent.output_tokens_used = agent.output_tokens_used.saturating_add(output);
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
