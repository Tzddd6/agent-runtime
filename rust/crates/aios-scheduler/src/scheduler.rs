//! Event-driven 4-way native syscall scheduler engine, cloud concurrency gate, and syscall tracker.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{oneshot, Notify, Semaphore};

use crate::context::SimpleContextStore;
use crate::drf::{AdmitOutcome, DRFAdmissionController, DrfFairHeap};
use crate::error::SchedulerError;
use crate::resource::ResourceVector;

const DEFAULT_ADMISSION_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_TRACKER_CAPACITY: usize = 8192;
const MAX_WORKER_THREADS: usize = 32;
const MAX_PERSISTENT_CLOUD_WORKERS: usize = 64;

/// Target subsystem for a kernel syscall.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SyscallTarget {
    Llm,
    Memory,
    Storage,
    Tool,
}

impl SyscallTarget {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Llm => "LLM",
            Self::Memory => "Memory",
            Self::Storage => "Storage",
            Self::Tool => "Tool",
        }
    }
}

/// Scheduling policy for [`NativeSchedulerEngine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerPolicy {
    Fifo {
        batch_interval: Duration,
        cloud_concurrency: usize,
    },
    Rr {
        time_slice: Duration,
    },
}

impl Default for SchedulerPolicy {
    fn default() -> Self {
        Self::Fifo {
            batch_interval: Duration::ZERO,
            cloud_concurrency: 8,
        }
    }
}

/// Result returned to the syscall submitter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyscallOutcome {
    pub status_code: u16,
    pub payload: serde_json::Value,
    pub error: Option<String>,
    pub finished: bool,
    pub waiting_time_s: f64,
    pub turnaround_time_s: f64,
}

impl SyscallOutcome {
    /// Creates a successful `200` outcome with `finished = true`.
    pub fn ok(payload: serde_json::Value) -> Self {
        Self {
            status_code: 200,
            payload,
            error: None,
            finished: true,
            waiting_time_s: 0.0,
            turnaround_time_s: 0.0,
        }
    }

    /// Request a cooperative requeue under RR. The executor keeps the
    /// continuation in its context store and receives the same syscall ID.
    pub fn yield_slice() -> Self {
        Self {
            status_code: 202,
            payload: serde_json::Value::Null,
            error: None,
            finished: false,
            waiting_time_s: 0.0,
            turnaround_time_s: 0.0,
        }
    }

    /// Creates an error outcome with `finished = false`.
    pub fn error(status_code: u16, msg: impl Into<String>) -> Self {
        Self {
            status_code,
            payload: serde_json::Value::Null,
            error: Some(msg.into()),
            finished: false,
            waiting_time_s: 0.0,
            turnaround_time_s: 0.0,
        }
    }
}

/// Internal queued syscall envelope.
pub struct SyscallEnvelope {
    pub id: u64,
    pub agent_name: String,
    pub target: SyscallTarget,
    pub is_cloud: bool,
    pub resources: Option<ResourceVector>,
    pub created_at: Instant,
    pub time_limit: Option<Duration>,
    pub reply: oneshot::Sender<SyscallOutcome>,
}

/// Metadata passed to custom syscall executors.
#[derive(Debug, Clone)]
pub struct SyscallExecInfo {
    pub id: u64,
    pub agent_name: String,
    pub target: SyscallTarget,
    pub is_cloud: bool,
    pub resources: ResourceVector,
    pub time_limit: Option<Duration>,
}

pub type SyncExecutorFn = Arc<dyn Fn(SyscallExecInfo) -> SyscallOutcome + Send + Sync>;
pub type AsyncExecutorFn = Arc<
    dyn Fn(SyscallExecInfo) -> Pin<Box<dyn Future<Output = SyscallOutcome> + Send>> + Send + Sync,
>;

#[derive(Clone, Default)]
enum ExecutorKind {
    #[default]
    Noop,
    Sync(SyncExecutorFn),
    Async(AsyncExecutorFn),
}

/// Blocking cloud concurrency gate backed by `parking_lot::Mutex` and `Condvar`.
#[derive(Clone)]
pub struct NativeCloudGate {
    inner: Arc<CloudGateInner>,
}

struct CloudGateInner {
    in_flight: Mutex<usize>,
    cv: Condvar,
    active: AtomicBool,
    max_concurrency: usize,
}

impl NativeCloudGate {
    pub fn new(max_concurrency: usize) -> Self {
        Self {
            inner: Arc::new(CloudGateInner {
                in_flight: Mutex::new(0),
                cv: Condvar::new(),
                active: AtomicBool::new(true),
                max_concurrency: max_concurrency.max(1),
            }),
        }
    }

    /// Blocks until a concurrency slot is acquired or the gate is stopped.
    pub fn acquire_slot(&self) -> bool {
        let mut guard = self.inner.in_flight.lock();
        while *guard >= self.inner.max_concurrency {
            if !self.inner.active.load(Ordering::Acquire) {
                return false;
            }
            self.inner.cv.wait(&mut guard);
        }
        if !self.inner.active.load(Ordering::Acquire) {
            return false;
        }
        *guard += 1;
        true
    }

    /// Releases a previously acquired slot and wakes one waiter.
    pub fn release_slot(&self) {
        {
            let mut guard = self.inner.in_flight.lock();
            *guard = guard.saturating_sub(1);
        }
        self.inner.cv.notify_one();
    }

    /// Marks the gate inactive and wakes all blocked callers.
    pub fn stop(&self) {
        self.inner.active.store(false, Ordering::Release);
        {
            let _guard = self.inner.in_flight.lock();
        }
        self.inner.cv.notify_all();
    }

    /// Resets the active flag and wakes any waiters.
    pub fn reset_active(&self, active: bool) {
        self.inner.active.store(active, Ordering::Release);
        {
            let _guard = self.inner.in_flight.lock();
        }
        self.inner.cv.notify_all();
    }

    pub fn in_flight(&self) -> usize {
        *self.inner.in_flight.lock()
    }

    pub fn max_concurrency(&self) -> usize {
        self.inner.max_concurrency
    }
}

/// Lock-free ID generator + bounded ring-buffer syscall history tracker.
#[derive(Clone)]
pub struct NativeSyscallTracker {
    inner: Arc<TrackerInner>,
}

enum TrackerEntry {
    Compact {
        id: u64,
        agent_name: String,
        target: &'static str,
        status_code: u16,
        finished: bool,
    },
    Raw(serde_json::Value),
}

impl TrackerEntry {
    fn to_value(&self) -> serde_json::Value {
        match self {
            Self::Compact {
                id,
                agent_name,
                target,
                status_code,
                finished,
            } => serde_json::json!({
                "id": id,
                "agent_name": agent_name,
                "target": target,
                "status_code": status_code,
                "finished": finished,
            }),
            Self::Raw(v) => v.clone(),
        }
    }
}

struct TrackerInner {
    counter: AtomicU64,
    records: Mutex<VecDeque<TrackerEntry>>,
    max_records: usize,
}

impl Default for NativeSyscallTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl NativeSyscallTracker {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_TRACKER_CAPACITY)
    }

    pub fn with_capacity(max_records: usize) -> Self {
        Self {
            inner: Arc::new(TrackerInner {
                counter: AtomicU64::new(0),
                records: Mutex::new(VecDeque::with_capacity(max_records.min(1024))),
                max_records: max_records.max(1),
            }),
        }
    }

    /// Atomically allocates and returns the next 1-based syscall ID.
    pub fn next_id(&self) -> u64 {
        self.inner.counter.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Returns the most recently allocated syscall ID (`0` if none yet).
    pub fn current_id(&self) -> u64 {
        self.inner.counter.load(Ordering::Relaxed)
    }

    /// Appends a syscall record to the bounded history buffer.
    pub fn record(&self, value: serde_json::Value) {
        self.push_entry(TrackerEntry::Raw(value));
    }

    fn record_compact(
        &self,
        id: u64,
        agent_name: String,
        target: &'static str,
        status_code: u16,
        finished: bool,
    ) {
        self.push_entry(TrackerEntry::Compact {
            id,
            agent_name,
            target,
            status_code,
            finished,
        });
    }

    fn push_entry(&self, entry: TrackerEntry) {
        let mut guard = self.inner.records.lock();
        if guard.len() >= self.inner.max_records {
            guard.pop_front();
        }
        guard.push_back(entry);
    }

    /// Returns up to the most recent `limit` recorded syscall entries in chronological order.
    pub fn history(&self, limit: usize) -> Vec<serde_json::Value> {
        if limit == 0 {
            return Vec::new();
        }
        let guard = self.inner.records.lock();
        let n = limit.min(guard.len());
        guard
            .iter()
            .skip(guard.len() - n)
            .map(TrackerEntry::to_value)
            .collect()
    }

    pub fn len(&self) -> usize {
        self.inner.records.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.records.lock().is_empty()
    }

    pub fn clear(&self) {
        self.inner.records.lock().clear();
    }
}

struct WorkerGuard {
    counter: Arc<AtomicUsize>,
    stop_mu: Arc<Mutex<()>>,
    stop_cv: Arc<Condvar>,
}

impl WorkerGuard {
    fn new(counter: &Arc<AtomicUsize>, stop_mu: &Arc<Mutex<()>>, stop_cv: &Arc<Condvar>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self {
            counter: Arc::clone(counter),
            stop_mu: Arc::clone(stop_mu),
            stop_cv: Arc::clone(stop_cv),
        }
    }
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let prev = self.counter.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            let _guard = self.stop_mu.lock();
            self.stop_cv.notify_all();
        }
    }
}

struct EngineInner {
    policy: SchedulerPolicy,
    drf: DRFAdmissionController,
    tracker: NativeSyscallTracker,
    cloud_gate: NativeCloudGate,
    context_store: SimpleContextStore,
    executor: ExecutorKind,
    admission_timeout: Duration,
    epoch: Instant,
    budgeted: bool,
    llm_cost_us: [AtomicU64; 2],

    active: AtomicBool,
    lifecycle_lock: Mutex<()>,
    shutdown_notify: Notify,
    cloud_slot_notify: Notify,
    deferred: SharedDeferredPool,
    tool_max_parallel: usize,

    active_workers: Arc<AtomicUsize>,
    in_flight_tasks: Arc<AtomicUsize>,
    stop_mu: Arc<Mutex<()>>,
    stop_cv: Arc<Condvar>,

    llm_tx: flume::Sender<SyscallEnvelope>,
    llm_rx: flume::Receiver<SyscallEnvelope>,
    memory_tx: flume::Sender<SyscallEnvelope>,
    memory_rx: flume::Receiver<SyscallEnvelope>,
    storage_tx: flume::Sender<SyscallEnvelope>,
    storage_rx: flume::Receiver<SyscallEnvelope>,
    tool_tx: flume::Sender<SyscallEnvelope>,
    tool_rx: flume::Receiver<SyscallEnvelope>,
    cloud_ready_tx: flume::Sender<SyscallEnvelope>,
    cloud_ready_rx: flume::Receiver<SyscallEnvelope>,

    cloud_sem: Arc<Semaphore>,
    use_cloud_pool: bool,

    quarantined_count: AtomicUsize,
    quarantined_agents: RwLock<HashSet<String>>,

    runtime: Option<Runtime>,
    runtime_handle: Handle,
}

impl EngineInner {
    // Observed per-lane service time. Bound the influence of an outlier to a
    // quarter of this request's budget. Keep the DRF and aging keys intact.
    fn estimated_cost(&self, sc: &SyscallEnvelope, limit: Duration) -> Duration {
        let cost = self.llm_cost_us[usize::from(sc.is_cloud)].load(Ordering::Relaxed);
        Duration::from_micros(cost).min(limit / 4)
    }

    fn latest_batch_start(&self, sc: &SyscallEnvelope, interval: Duration) -> tokio::time::Instant {
        let delay = match sc.time_limit {
            Some(limit) if self.budgeted => interval.min(limit / 2),
            _ => interval,
        };
        tokio::time::Instant::from_std(sc.created_at + delay)
    }

    fn deadline_key(&self, sc: &SyscallEnvelope) -> u128 {
        sc.time_limit
            .and_then(|limit| {
                let lead = if self.budgeted {
                    self.estimated_cost(sc, limit)
                } else {
                    Duration::ZERO
                };
                sc.created_at.checked_add(limit - lead)
            })
            .map_or(u128::MAX, |deadline| {
                deadline.saturating_duration_since(self.epoch).as_nanos()
            })
    }

    fn record_llm_cost(&self, cloud: bool, elapsed: Duration) {
        let us = elapsed.as_micros().clamp(1, 300_000_000) as u64;
        let _ = self.llm_cost_us[usize::from(cloud)].fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |previous| {
                Some(if previous == 0 {
                    us
                } else {
                    (previous * 7 + us) / 8
                })
            },
        );
    }

    fn sender(&self, target: SyscallTarget) -> &flume::Sender<SyscallEnvelope> {
        match target {
            SyscallTarget::Llm => &self.llm_tx,
            SyscallTarget::Memory => &self.memory_tx,
            SyscallTarget::Storage => &self.storage_tx,
            SyscallTarget::Tool => &self.tool_tx,
        }
    }
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
        self.cloud_gate.stop();
        self.drf.notify_waiters();
        self.shutdown_notify.notify_waiters();
        if let Some(rt) = self.runtime.take() {
            if tokio::runtime::Handle::try_current().is_ok() {
                rt.shutdown_background();
            } else {
                drop(rt);
            }
        }
    }
}

/// High-throughput, event-driven 4-way syscall scheduler engine.
#[derive(Clone)]
pub struct NativeSchedulerEngine {
    inner: Arc<EngineInner>,
}

impl NativeSchedulerEngine {
    /// Creates a new [`NativeSchedulerEngine`] with a zero-overhead default noop executor.
    pub fn new(policy: SchedulerPolicy, drf: DRFAdmissionController) -> Self {
        Self::build(
            policy,
            drf,
            ExecutorKind::Noop,
            DEFAULT_ADMISSION_TIMEOUT,
            None,
        )
    }

    /// Creates a new [`NativeSchedulerEngine`] with a custom synchronous syscall executor.
    pub fn with_sync_executor<F>(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        executor: F,
    ) -> Self
    where
        F: Fn(SyscallExecInfo) -> SyscallOutcome + Send + Sync + 'static,
    {
        Self::build(
            policy,
            drf,
            ExecutorKind::Sync(Arc::new(executor)),
            DEFAULT_ADMISSION_TIMEOUT,
            None,
        )
    }

    /// Starts the scheduler's dispatchers on the caller-owned Tokio runtime.
    pub fn with_sync_executor_on<F>(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        runtime: Handle,
        executor: F,
    ) -> Self
    where
        F: Fn(SyscallExecInfo) -> SyscallOutcome + Send + Sync + 'static,
    {
        Self::build(
            policy,
            drf,
            ExecutorKind::Sync(Arc::new(executor)),
            DEFAULT_ADMISSION_TIMEOUT,
            Some(runtime),
        )
    }

    /// Creates a new [`NativeSchedulerEngine`] with a custom asynchronous syscall executor.
    pub fn with_async_executor<F, Fut>(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        executor: F,
    ) -> Self
    where
        F: Fn(SyscallExecInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SyscallOutcome> + Send + 'static,
    {
        Self::with_async_executor_runtime(policy, drf, None, executor)
    }

    /// Runs asynchronous dispatchers on the caller's Tokio runtime.
    pub fn with_async_executor_on<F, Fut>(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        runtime: Handle,
        executor: F,
    ) -> Self
    where
        F: Fn(SyscallExecInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SyscallOutcome> + Send + 'static,
    {
        Self::with_async_executor_runtime(policy, drf, Some(runtime), executor)
    }

    fn with_async_executor_runtime<F, Fut>(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        runtime: Option<Handle>,
        executor: F,
    ) -> Self
    where
        F: Fn(SyscallExecInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SyscallOutcome> + Send + 'static,
    {
        let wrapped: AsyncExecutorFn = Arc::new(move |info| Box::pin(executor(info)));
        Self::build(
            policy,
            drf,
            ExecutorKind::Async(wrapped),
            DEFAULT_ADMISSION_TIMEOUT,
            runtime,
        )
    }

    /// Returns a clone of the engine with a custom admission wait timeout.
    pub fn with_admission_timeout(mut self, timeout: Duration) -> Self {
        let old = &self.inner;
        let shared = old.runtime.is_none().then(|| old.runtime_handle.clone());
        self = Self::build(
            old.policy,
            old.drf.clone(),
            old.executor.clone(),
            timeout,
            shared,
        );
        self
    }

    fn build(
        policy: SchedulerPolicy,
        drf: DRFAdmissionController,
        executor: ExecutorKind,
        admission_timeout: Duration,
        shared_runtime: Option<Handle>,
    ) -> Self {
        let (llm_tx, llm_rx) = flume::unbounded();
        let (memory_tx, memory_rx) = flume::unbounded();
        let (storage_tx, storage_rx) = flume::unbounded();
        let (tool_tx, tool_rx) = flume::unbounded();

        let cloud_concurrency = match policy {
            SchedulerPolicy::Fifo {
                cloud_concurrency, ..
            } => cloud_concurrency.max(1),
            SchedulerPolicy::Rr { .. } => 8,
        };
        let use_cloud_pool = matches!(policy, SchedulerPolicy::Fifo { .. })
            && cloud_concurrency <= MAX_PERSISTENT_CLOUD_WORKERS;
        let (cloud_ready_tx, cloud_ready_rx) = flume::bounded(cloud_concurrency);

        let worker_threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(MAX_WORKER_THREADS);

        let (runtime, runtime_handle) = match shared_runtime {
            Some(handle) => (None, handle),
            None => {
                let runtime = Builder::new_multi_thread()
                    .worker_threads(worker_threads)
                    .thread_name("aios-sched")
                    .enable_all()
                    .build()
                    .expect("failed to build scheduler tokio runtime");
                let handle = runtime.handle().clone();
                (Some(runtime), handle)
            }
        };

        Self {
            inner: Arc::new(EngineInner {
                policy,
                drf,
                tracker: NativeSyscallTracker::new(),
                cloud_gate: NativeCloudGate::new(cloud_concurrency),
                context_store: SimpleContextStore::new(),
                executor,
                admission_timeout,
                epoch: Instant::now(),
                budgeted: !std::env::var("AIOS_NN_DISABLE")
                    .is_ok_and(|v| v.split(',').any(|s| s.trim() == "A1")),
                llm_cost_us: Default::default(),
                active: AtomicBool::new(false),
                lifecycle_lock: Mutex::new(()),
                shutdown_notify: Notify::new(),
                cloud_slot_notify: Notify::new(),
                deferred: SharedDeferredPool::default(),
                tool_max_parallel: worker_threads,
                active_workers: Arc::new(AtomicUsize::new(0)),
                in_flight_tasks: Arc::new(AtomicUsize::new(0)),
                stop_mu: Arc::new(Mutex::new(())),
                stop_cv: Arc::new(Condvar::new()),
                llm_tx,
                llm_rx,
                memory_tx,
                memory_rx,
                storage_tx,
                storage_rx,
                tool_tx,
                tool_rx,
                cloud_ready_tx,
                cloud_ready_rx,
                cloud_sem: Arc::new(Semaphore::new(cloud_concurrency)),
                use_cloud_pool,
                quarantined_count: AtomicUsize::new(0),
                quarantined_agents: RwLock::new(HashSet::new()),
                runtime,
                runtime_handle,
            }),
        }
    }

    /// Starts the 4 concurrent dispatcher tasks (`LLM`, `Memory`, `Storage`, `Tool`).
    pub fn start(&self) {
        let _lifecycle = self.inner.lifecycle_lock.lock();
        if self.inner.active.load(Ordering::Acquire) {
            return;
        }

        self.inner.cloud_gate.reset_active(true);
        self.inner.active.store(true, Ordering::Release);

        let handle = &self.inner.runtime_handle;

        let llm_inner = Arc::clone(&self.inner);
        let llm_guard = WorkerGuard::new(
            &llm_inner.active_workers,
            &llm_inner.stop_mu,
            &llm_inner.stop_cv,
        );
        handle.spawn(async move {
            let _guard = llm_guard;
            run_llm_dispatcher(llm_inner).await;
        });

        let mem_inner = Arc::clone(&self.inner);
        let mem_guard = WorkerGuard::new(
            &mem_inner.active_workers,
            &mem_inner.stop_mu,
            &mem_inner.stop_cv,
        );
        handle.spawn(async move {
            let _guard = mem_guard;
            run_serial_dispatcher(mem_inner.clone(), mem_inner.memory_rx.clone()).await;
        });

        let sto_inner = Arc::clone(&self.inner);
        let sto_guard = WorkerGuard::new(
            &sto_inner.active_workers,
            &sto_inner.stop_mu,
            &sto_inner.stop_cv,
        );
        handle.spawn(async move {
            let _guard = sto_guard;
            run_serial_dispatcher(sto_inner.clone(), sto_inner.storage_rx.clone()).await;
        });

        for _ in 0..self.inner.tool_max_parallel {
            let tool_inner = Arc::clone(&self.inner);
            let tool_guard = WorkerGuard::new(
                &tool_inner.active_workers,
                &tool_inner.stop_mu,
                &tool_inner.stop_cv,
            );
            handle.spawn(async move {
                let _guard = tool_guard;
                run_serial_dispatcher(tool_inner.clone(), tool_inner.tool_rx.clone()).await;
            });
        }

        if self.inner.use_cloud_pool {
            if let SchedulerPolicy::Fifo {
                cloud_concurrency, ..
            } = self.inner.policy
            {
                for _ in 0..cloud_concurrency.max(1) {
                    let cloud_inner = Arc::clone(&self.inner);
                    let cloud_guard = WorkerGuard::new(
                        &cloud_inner.active_workers,
                        &cloud_inner.stop_mu,
                        &cloud_inner.stop_cv,
                    );
                    handle.spawn(async move {
                        let _guard = cloud_guard;
                        run_cloud_pool_worker(cloud_inner).await;
                    });
                }
            }
        }
    }

    /// Stops all dispatchers, cancels all queued syscalls with `503`,
    /// and notifies all admission waiters.
    pub fn stop(&self) {
        let _lifecycle = self.inner.lifecycle_lock.lock();
        self.inner.active.store(false, Ordering::Release);
        self.inner.cloud_gate.stop();
        self.inner.drf.notify_waiters();
        self.inner.shutdown_notify.notify_waiters();
        self.inner.deferred.cancel_all();

        drain_all_channels(&self.inner);
        // Wait for dispatchers and in-flight spawned tasks to wind down cleanly.
        let start = Instant::now();
        {
            let mut guard = self.inner.stop_mu.lock();
            while (self.inner.active_workers.load(Ordering::Acquire) > 0
                || self.inner.in_flight_tasks.load(Ordering::Acquire) > 0)
                && start.elapsed() < DEFAULT_STOP_WAIT_TIMEOUT
            {
                let remaining = DEFAULT_STOP_WAIT_TIMEOUT.saturating_sub(start.elapsed());
                self.inner.stop_cv.wait_for(&mut guard, remaining);
            }
        }

        drain_all_channels(&self.inner);
        self.inner
            .drf
            .reconcile_completed(&self.inner.quarantined_agents.read());
        self.inner.drf.notify_waiters();
    }

    /// Submits a syscall asynchronously without blocking and returns the outcome receiver.
    pub fn submit_async(
        &self,
        agent_name: impl Into<String>,
        target: SyscallTarget,
        is_cloud: bool,
        resources: Option<ResourceVector>,
        time_limit: Option<Duration>,
    ) -> Result<oneshot::Receiver<SyscallOutcome>, SchedulerError> {
        let id = self.inner.tracker.next_id();
        self.submit_identified(id, agent_name, target, is_cloud, resources, time_limit)
    }

    /// Submit after the caller has registered a callback for its reserved tracker ID.
    pub fn submit_identified(
        &self,
        id: u64,
        agent_name: impl Into<String>,
        target: SyscallTarget,
        is_cloud: bool,
        resources: Option<ResourceVector>,
        time_limit: Option<Duration>,
    ) -> Result<oneshot::Receiver<SyscallOutcome>, SchedulerError> {
        if !self.inner.active.load(Ordering::Acquire) {
            return Err(SchedulerError::SchedulerStopped);
        }

        let (tx, rx) = oneshot::channel();
        let envelope = SyscallEnvelope {
            id,
            agent_name: agent_name.into(),
            target,
            is_cloud,
            resources,
            created_at: Instant::now(),
            time_limit,
            reply: tx,
        };

        let sender = self.inner.sender(target);

        sender
            .send(envelope)
            .map_err(|_| SchedulerError::SchedulerStopped)?;

        // Guard against a concurrent stop() that finished draining right before send().
        if !self.inner.active.load(Ordering::Acquire) {
            drain_all_channels(&self.inner);
        }

        Ok(rx)
    }

    pub fn runtime_handle(&self) -> &tokio::runtime::Handle {
        &self.inner.runtime_handle
    }

    pub fn cloud_backlog(&self) -> usize {
        self.inner.cloud_ready_rx.len()
    }

    pub fn queue_depth(&self, target: SyscallTarget) -> usize {
        match target {
            SyscallTarget::Llm => self.inner.llm_rx.len(),
            SyscallTarget::Memory => self.inner.memory_rx.len(),
            SyscallTarget::Storage => self.inner.storage_rx.len(),
            SyscallTarget::Tool => self.inner.tool_rx.len(),
        }
    }

    /// Submits a syscall and blocks the calling OS thread until completion.
    pub fn submit_and_wait(
        &self,
        agent_name: impl Into<String>,
        target: SyscallTarget,
        is_cloud: bool,
        resources: Option<ResourceVector>,
        time_limit: Option<Duration>,
    ) -> Result<SyscallOutcome, SchedulerError> {
        let rx = self.submit_async(agent_name, target, is_cloud, resources, time_limit)?;
        rx.blocking_recv()
            .map_err(|_| SchedulerError::SchedulerStopped)
    }

    /// Submits a syscall and awaits its completion asynchronously.
    pub async fn submit_and_wait_async(
        &self,
        agent_name: impl Into<String>,
        target: SyscallTarget,
        is_cloud: bool,
        resources: Option<ResourceVector>,
        time_limit: Option<Duration>,
    ) -> Result<SyscallOutcome, SchedulerError> {
        let rx = self.submit_async(agent_name, target, is_cloud, resources, time_limit)?;
        rx.await.map_err(|_| SchedulerError::SchedulerStopped)
    }

    pub fn is_active(&self) -> bool {
        self.inner.active.load(Ordering::Acquire)
    }

    pub fn policy(&self) -> SchedulerPolicy {
        self.inner.policy
    }

    pub fn drf(&self) -> &DRFAdmissionController {
        &self.inner.drf
    }

    pub fn tracker(&self) -> &NativeSyscallTracker {
        &self.inner.tracker
    }

    pub fn cloud_gate(&self) -> &NativeCloudGate {
        &self.inner.cloud_gate
    }

    pub fn context_store(&self) -> &SimpleContextStore {
        &self.inner.context_store
    }

    /// Marks an agent as quarantined so its acquired DRF resources are retained upon completion.
    pub fn quarantine_agent(&self, agent_name: &str) {
        let mut guard = self.inner.quarantined_agents.write();
        if guard.insert(agent_name.to_string()) {
            self.inner.quarantined_count.fetch_add(1, Ordering::Release);
        }
    }

    /// Removes an agent from quarantine.
    pub fn unquarantine_agent(&self, agent_name: &str) {
        let mut guard = self.inner.quarantined_agents.write();
        if guard.remove(agent_name) {
            self.inner.quarantined_count.fetch_sub(1, Ordering::Release);
        }
    }

    pub fn is_quarantined(&self, agent_name: &str) -> bool {
        is_agent_quarantined(&self.inner, agent_name)
    }

    /// A worker may retain its reservation before reporting an unconfirmed cleanup.
    pub fn quarantine_reporter(&self) -> impl Fn(&str) + Send + Sync + 'static {
        let inner = Arc::downgrade(&self.inner);
        move |agent| {
            if let Some(inner) = inner.upgrade() {
                Self { inner }.quarantine_agent(agent);
            }
        }
    }
}

fn is_agent_quarantined(inner: &EngineInner, agent_name: &str) -> bool {
    if inner.quarantined_count.load(Ordering::Acquire) == 0 {
        return false;
    }
    inner.quarantined_agents.read().contains(agent_name)
}

fn finish_unexecuted(sc: SyscallEnvelope, code: u16, message: impl Into<String>) {
    let elapsed = sc.created_at.elapsed().as_secs_f64();
    let mut outcome = SyscallOutcome::error(code, message);
    outcome.waiting_time_s = elapsed;
    outcome.turnaround_time_s = elapsed;
    let _ = sc.reply.send(outcome);
}

fn cancel_envelope(sc: SyscallEnvelope) {
    finish_unexecuted(sc, 503, "Scheduler stopped");
}

fn drain_channel(rx: &flume::Receiver<SyscallEnvelope>) {
    while let Ok(sc) = rx.try_recv() {
        cancel_envelope(sc);
    }
}

fn drain_all_channels(inner: &EngineInner) {
    drain_channel(&inner.llm_rx);
    drain_channel(&inner.cloud_ready_rx);
    drain_channel(&inner.memory_rx);
    drain_channel(&inner.storage_rx);
    drain_channel(&inner.tool_rx);
}

async fn recv_or_shutdown(
    inner: &EngineInner,
    rx: &flume::Receiver<SyscallEnvelope>,
) -> Option<SyscallEnvelope> {
    loop {
        if !inner.active.load(Ordering::Acquire) {
            return None;
        }
        let notified = inner.shutdown_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !inner.active.load(Ordering::Acquire) {
            return None;
        }
        tokio::select! {
            biased;
            _ = &mut notified => {
                if !inner.active.load(Ordering::Acquire) {
                    return None;
                }
            }
            res = rx.recv_async() => {
                return res.ok();
            }
        }
    }
}

async fn run_llm_dispatcher(inner: Arc<EngineInner>) {
    match inner.policy {
        SchedulerPolicy::Fifo { batch_interval, .. } => {
            let mut batch: Vec<SyscallEnvelope> = Vec::with_capacity(64);
            let mut heap: DrfFairHeap<SyscallEnvelope> = DrfFairHeap::with_capacity(64);
            let mut shares: Vec<f64> = Vec::with_capacity(64);

            let mut next_local = None;
            loop {
                let first = match next_local.take() {
                    Some(sc) => sc,
                    None => match recv_or_shutdown(&inner, &inner.llm_rx).await {
                        Some(sc) => sc,
                        None => break,
                    },
                };
                let first_is_cloud = first.is_cloud;
                batch.push(first);

                if first_is_cloud || batch_interval.is_zero() {
                    while let Ok(nxt) = inner.llm_rx.try_recv() {
                        if !batch_interval.is_zero() && !nxt.is_cloud {
                            next_local = Some(nxt);
                            break;
                        }
                        batch.push(nxt);
                    }
                } else {
                    let mut deadline = inner.latest_batch_start(&batch[0], batch_interval);
                    loop {
                        if !inner.active.load(Ordering::Acquire)
                            || tokio::time::Instant::now() >= deadline
                        {
                            break;
                        }
                        let notified = inner.shutdown_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if !inner.active.load(Ordering::Acquire) {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = &mut notified => break,
                            _ = tokio::time::sleep_until(deadline) => break,
                            arrival = recv_or_shutdown(&inner, &inner.llm_rx) => {
                                match arrival {
                                    Some(sc) if sc.is_cloud => dispatch_fifo_llm_item(&inner, sc).await,
                                    Some(sc) => {
                                        deadline = deadline.min(inner.latest_batch_start(&sc, batch_interval));
                                        batch.push(sc);
                                    },
                                    None => break,
                                }
                            }
                        }
                    }
                }

                if !inner.active.load(Ordering::Acquire) {
                    for sc in batch.drain(..).chain(next_local.take()) {
                        cancel_envelope(sc);
                    }
                    break;
                }

                execute_llm_batch(&inner, &mut batch, &mut heap, &mut shares).await;
            }
        }
        SchedulerPolicy::Rr { .. } => {
            run_serial_dispatcher(inner.clone(), inner.llm_rx.clone()).await;
        }
    }
}

async fn execute_llm_batch(
    inner: &Arc<EngineInner>,
    batch: &mut Vec<SyscallEnvelope>,
    heap: &mut DrfFairHeap<SyscallEnvelope>,
    shares: &mut Vec<f64>,
) {
    if batch.len() == 1 {
        let sc = batch.pop().expect("len == 1");
        dispatch_fifo_llm_item(inner, sc).await;
        return;
    }

    let aging_secs = inner.drf.aging_threshold_sec().max(0.0);
    let aging_dur = Duration::from_secs_f64(aging_secs);
    let mut seq_before = inner.drf.mutation_seq();
    inner
        .drf
        .fill_scheduling_scores(batch.iter().map(|sc| sc.agent_name.as_str()), shares);
    let now = Instant::now();

    for (sc, share) in batch.drain(..).zip(shares.iter().copied()) {
        let aged = now.saturating_duration_since(sc.created_at) >= aging_dur;
        let created_ns = sc
            .created_at
            .saturating_duration_since(inner.epoch)
            .as_nanos();
        let deadline_ns = inner.deadline_key(&sc);
        heap.push_with_deadline(sc, share, created_ns, aged, deadline_ns);
    }

    let mut rekeys = 0usize;
    let max_rekeys = heap.len().saturating_mul(2);

    while let Some((sc, pushed_share, created_ns, pushed_aged)) = heap.pop_with_meta() {
        if !inner.active.load(Ordering::Acquire) {
            cancel_envelope(sc);
            while let Some(rest) = heap.pop() {
                cancel_envelope(rest);
            }
            break;
        }

        let cur_seq = inner.drf.mutation_seq();
        if !heap.is_empty() && rekeys < max_rekeys && cur_seq != seq_before {
            seq_before = cur_seq;
            let cur_share = inner.drf.scheduling_score(&sc.agent_name);
            let cur_aged = Instant::now().saturating_duration_since(sc.created_at) >= aging_dur;
            if (cur_share - pushed_share).abs() > 1e-12 || cur_aged != pushed_aged {
                let deadline_ns = inner.deadline_key(&sc);
                heap.push_with_deadline(sc, cur_share, created_ns, cur_aged, deadline_ns);
                rekeys += 1;
                continue;
            }
        }

        dispatch_fifo_llm_item(inner, sc).await;
    }
}

async fn dispatch_fifo_llm_item(inner: &Arc<EngineInner>, sc: SyscallEnvelope) {
    if !sc.is_cloud {
        if let Some((sc, held)) = inner.deferred.admit(inner, sc) {
            execute_admitted(inner, sc, held).await;
        }
        return;
    }

    if inner.use_cloud_pool {
        let mut sc = sc;
        loop {
            match inner.cloud_ready_tx.try_send(sc) {
                Ok(()) => return,
                Err(flume::TrySendError::Disconnected(ret_sc)) => {
                    cancel_envelope(ret_sc);
                    return;
                }
                Err(flume::TrySendError::Full(ret_sc)) => {
                    sc = ret_sc;
                }
            }
            let shut = inner.shutdown_notify.notified();
            let slot = inner.cloud_slot_notify.notified();
            tokio::pin!(shut);
            tokio::pin!(slot);
            shut.as_mut().enable();
            slot.as_mut().enable();
            if !inner.active.load(Ordering::Acquire) {
                cancel_envelope(sc);
                return;
            }
            match inner.cloud_ready_tx.try_send(sc) {
                Ok(()) => return,
                Err(flume::TrySendError::Disconnected(ret_sc)) => {
                    cancel_envelope(ret_sc);
                    return;
                }
                Err(flume::TrySendError::Full(ret_sc)) => {
                    sc = ret_sc;
                }
            }
            tokio::select! {
                biased;
                _ = &mut shut => {
                    cancel_envelope(sc);
                    return;
                }
                _ = &mut slot => {}
            }
        }
    }

    let permit = match inner.cloud_sem.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            let notified = inner.shutdown_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !inner.active.load(Ordering::Acquire) {
                cancel_envelope(sc);
                return;
            }
            tokio::select! {
                biased;
                _ = &mut notified => {
                    cancel_envelope(sc);
                    return;
                }
                res = inner.cloud_sem.clone().acquire_owned() => {
                    match res {
                        Ok(p) => p,
                        Err(_) => {
                            cancel_envelope(sc);
                            return;
                        }
                    }
                }
            }
        }
    };

    if !inner.active.load(Ordering::Acquire) {
        drop(permit);
        cancel_envelope(sc);
        return;
    }

    let Some((sc, held)) = inner.deferred.admit(inner, sc) else {
        return;
    };
    let task_inner = Arc::clone(inner);
    let guard = WorkerGuard::new(
        &task_inner.in_flight_tasks,
        &task_inner.stop_mu,
        &task_inner.stop_cv,
    );
    tokio::spawn(async move {
        let _permit = permit;
        let _guard = guard;
        execute_admitted(&task_inner, sc, held).await;
    });
}

/// Scheduler-owned pending requests. Once a request can be reconsidered,
/// it goes back to its target queue so any available dispatcher can run it.
#[derive(Default)]
struct SharedDeferredPool {
    tickets: AtomicU64,
    parked: Mutex<HashMap<u64, SyscallEnvelope>>,
}

impl SharedDeferredPool {
    /// A paused request owns neither DRF resources nor an execution slot while it waits.
    fn admit(
        &self,
        inner: &Arc<EngineInner>,
        sc: SyscallEnvelope,
    ) -> Option<(SyscallEnvelope, ResourceVector)> {
        if !inner.active.load(Ordering::Acquire) {
            cancel_envelope(sc);
            return None;
        }
        let budget = sc.time_limit.filter(|_| inner.budgeted);
        if budget.is_some_and(|limit| sc.created_at.elapsed() >= limit) {
            finish_unexecuted(sc, 504, SchedulerError::AdmissionTimeout.to_string());
            return None;
        }
        match inner
            .drf
            .try_admit_and_acquire(&sc.agent_name, sc.resources)
        {
            AdmitOutcome::Admitted(held) => return Some((sc, held)),
            AdmitOutcome::RejectedTerminated => {
                let error = SchedulerError::AgentCannotExecute {
                    agent: sc.agent_name.clone(),
                    state: "terminated".into(),
                };
                finish_unexecuted(sc, 403, error.to_string());
                return None;
            }
            AdmitOutcome::RejectedExceedsCapacity => {
                finish_unexecuted(
                    sc,
                    400,
                    SchedulerError::ReservationExceedsCapacity.to_string(),
                );
                return None;
            }
            AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity => {}
        }
        let deadline = sc.created_at
            + budget.map_or(inner.admission_timeout, |limit| {
                limit.min(inner.admission_timeout)
            });
        if Instant::now() >= deadline {
            finish_unexecuted(sc, 504, SchedulerError::AdmissionTimeout.to_string());
            return None;
        }
        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);
        let agent = sc.agent_name.clone();
        let resources = sc.resources;
        let guard = {
            let mut pending = self.parked.lock();
            if !inner.active.load(Ordering::Acquire) {
                cancel_envelope(sc);
                return None;
            }
            pending.insert(ticket, sc);
            WorkerGuard::new(&inner.in_flight_tasks, &inner.stop_mu, &inner.stop_cv)
        };
        let waiter = Arc::clone(inner);
        tokio::spawn(async move {
            let _guard = guard;
            waiter
                .drf
                .wait_until_admissible(&agent, resources, deadline, &waiter.active)
                .await;
            let mut pending = waiter.deferred.parked.lock();
            if let Some(sc) = pending.remove(&ticket) {
                if !waiter.active.load(Ordering::Acquire) {
                    cancel_envelope(sc);
                } else if Instant::now() >= deadline {
                    finish_unexecuted(sc, 504, SchedulerError::AdmissionTimeout.to_string());
                } else if let Err(error) = waiter.sender(sc.target).send(sc) {
                    cancel_envelope(error.0);
                }
            }
        });
        None
    }

    fn cancel_all(&self) {
        for (_, envelope) in self.parked.lock().drain() {
            cancel_envelope(envelope);
        }
    }
}

async fn run_serial_dispatcher(inner: Arc<EngineInner>, rx: flume::Receiver<SyscallEnvelope>) {
    while let Some(sc) = recv_or_shutdown(&inner, &rx).await {
        if sc.target == SyscallTarget::Llm
            && sc.is_cloud
            && matches!(inner.policy, SchedulerPolicy::Fifo { .. })
        {
            inner.cloud_slot_notify.notify_one();
        }
        if let Some((sc, held)) = inner.deferred.admit(&inner, sc) {
            execute_admitted(&inner, sc, held).await;
        }
    }
}

async fn run_cloud_pool_worker(inner: Arc<EngineInner>) {
    run_serial_dispatcher(inner.clone(), inner.cloud_ready_rx.clone()).await;
}

async fn execute_admitted(inner: &EngineInner, sc: SyscallEnvelope, req_vec: ResourceVector) {
    let exec_start = Instant::now();
    let waiting_time_s = exec_start
        .saturating_duration_since(sc.created_at)
        .as_secs_f64();

    // A default RR quantum is a per-slice allowance, not a caller deadline.
    let time_limit = match (sc.time_limit, inner.policy, sc.target) {
        (None, SchedulerPolicy::Rr { time_slice }, SyscallTarget::Llm) => Some(time_slice),
        (Some(limit), _, _) if inner.budgeted => {
            Some(limit.saturating_sub(exec_start.saturating_duration_since(sc.created_at)))
        }
        _ => sc.time_limit,
    };
    let mut outcome = if inner.budgeted
        && sc.time_limit.is_some()
        && time_limit.is_some_and(|limit| limit.is_zero())
    {
        SyscallOutcome::error(504, SchedulerError::AdmissionTimeout.to_string())
    } else {
        match &inner.executor {
            ExecutorKind::Noop => SyscallOutcome {
                status_code: 200,
                payload: serde_json::Value::Null,
                error: None,
                finished: true,
                waiting_time_s,
                turnaround_time_s: waiting_time_s,
            },
            ExecutorKind::Sync(f) => {
                let info = SyscallExecInfo {
                    id: sc.id,
                    agent_name: sc.agent_name.clone(),
                    target: sc.target,
                    is_cloud: sc.is_cloud,
                    resources: req_vec,
                    time_limit,
                };
                if sc.is_cloud || sc.target != SyscallTarget::Llm {
                    // Blocking subsystem calls must not stall the async dispatchers.
                    let f = Arc::clone(f);
                    // The blocking lane has its own queue. Charge that delay
                    // as well before beginning an externally visible operation.
                    let charge_queue = inner.budgeted && sc.time_limit.is_some();
                    match tokio::task::spawn_blocking(move || {
                        let mut info = info;
                        if charge_queue {
                            if let Some(limit) = info.time_limit.as_mut() {
                                *limit = limit.saturating_sub(exec_start.elapsed());
                                if limit.is_zero() {
                                    return SyscallOutcome::error(
                                        504,
                                        SchedulerError::AdmissionTimeout.to_string(),
                                    );
                                }
                            }
                        }
                        f(info)
                    })
                    .await
                    {
                        Ok(out) => out,
                        Err(_) => SyscallOutcome {
                            status_code: 500,
                            payload: serde_json::Value::Null,
                            error: Some("Scheduler blocking executor panicked".to_string()),
                            finished: true,
                            waiting_time_s,
                            turnaround_time_s: waiting_time_s,
                        },
                    }
                } else {
                    f(info)
                }
            }
            ExecutorKind::Async(f) => {
                f(SyscallExecInfo {
                    id: sc.id,
                    agent_name: sc.agent_name.clone(),
                    target: sc.target,
                    is_cloud: sc.is_cloud,
                    resources: req_vec,
                    time_limit,
                })
                .await
            }
        }
    };
    if inner.budgeted
        && sc.target == SyscallTarget::Llm
        && outcome.status_code == 200
        && outcome.finished
    {
        inner.record_llm_cost(sc.is_cloud, exec_start.elapsed());
    }

    let turnaround_time_s = sc.created_at.elapsed().as_secs_f64();
    outcome.waiting_time_s = waiting_time_s;
    outcome.turnaround_time_s = turnaround_time_s;

    inner.drf.complete_syscall(
        &sc.agent_name,
        req_vec,
        is_agent_quarantined(inner, &sc.agent_name),
    );

    if matches!(inner.policy, SchedulerPolicy::Rr { .. })
        && sc.target == SyscallTarget::Llm
        && !sc.is_cloud
        && outcome.status_code == 202
        && !outcome.finished
        && outcome.error.is_none()
    {
        // The reservation was released above. Use the tail of the same
        // queue so a resumable call cannot monopolize the dispatcher.
        if !inner.active.load(Ordering::Acquire) {
            cancel_envelope(sc);
        } else if sc.created_at.elapsed() >= inner.admission_timeout {
            finish_unexecuted(sc, 504, SchedulerError::AdmissionTimeout.to_string());
        } else if let Err(error) = inner.llm_tx.send(sc) {
            cancel_envelope(error.0);
        } else if !inner.active.load(Ordering::Acquire) {
            drain_channel(&inner.llm_rx);
        }
        return;
    }

    let status_code = outcome.status_code;
    let finished = outcome.finished;
    let _ = sc.reply.send(outcome);

    inner.tracker.record_compact(
        sc.id,
        sc.agent_name,
        sc.target.as_str(),
        status_code,
        finished,
    );
}
