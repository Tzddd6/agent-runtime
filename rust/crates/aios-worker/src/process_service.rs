//! `ProcessService` orchestration on top of [`NativeExecutor`].
//!
//! This is the native counterpart of `aios/os_kernel/process_service.py`:
//!
//! * one attempt directory per call (`<root>/<identity>/attempt-1`),
//! * the six-operation isolated allowlist and the 512 KiB parameter / 1 MiB
//!   result / 16 MiB ticket limits,
//! * a bounded recent-receipt ring ([`RECEIPT_RING_CAPACITY`]) that is fully
//!   decoupled from [`ProcessService::capture_receipts`] guards,
//! * quarantine when reclamation cannot be confirmed (the caller keeps its DRF
//!   reservation; this service never releases resources itself),
//! * per-agent termination that only signals the agent's live attempts.
//!
//! The Python facade keeps its own bookkeeping mirrors for the test seams
//! (`receipts[:]`, `_receipt_captures`, `active`, `executor.cleanup`), so this
//! type is the standalone/native path and the authoritative Rust API.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aios_proto::{OomEvent, Operation, Receipt, ResourceLimits, Ticket, RECEIPT_RING_CAPACITY};
use parking_lot::Mutex;
use serde_json::{json, Value};

use crate::executor::{ExecutorConfig, ExecutorError, LaunchHandle, LaunchRequest, NativeExecutor};

/// Extra seconds granted to a worker after its own deadline before the
/// supervisor declares the wait failed (mirrors `timeout + 6` in Python).
const WAIT_GRACE_SECONDS: f64 = 6.0;

/// Durations of an isolated Worker attempt, in microseconds.
#[derive(Debug, Default, Clone, serde::Serialize)]
pub struct WorkerTiming {
    pub launch_us: u64,
    pub spawn_us: u64,
    pub execution_us: u64,
    pub cleanup_us: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spawn_method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_errno: Option<i32>,
    #[serde(skip)]
    pub evaluator: Option<Value>,
}

/// Configuration for one [`ProcessService`].
#[derive(Debug, Clone)]
pub struct ProcessServiceConfig {
    /// Directory that owns `<identity>/attempt-1` attempt workspaces.
    pub root: PathBuf,
    /// Native launch/cleanup engine configuration.
    pub executor: ExecutorConfig,
}

impl ProcessServiceConfig {
    /// Build a configuration from an attempt root and an executor configuration.
    pub fn new(root: impl Into<PathBuf>, executor: ExecutorConfig) -> Self {
        Self {
            root: root.into(),
            executor,
        }
    }
}

/// A quarantined agent together with the attempt that could not be reclaimed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineEntry {
    /// Agent whose attempt cleanup was unconfirmed.
    pub agent: String,
    /// Attempt identity that failed reclamation.
    pub identity: String,
    /// Human readable reason (the underlying cleanup error).
    pub reason: String,
}

/// Errors raised by [`ProcessService`].
#[derive(Debug, thiserror::Error)]
pub enum ProcessServiceError {
    /// The native executor failed.
    #[error(transparent)]
    Executor(#[from] ExecutorError),
    /// Admission is closed, the agent was terminated or it is quarantined.
    #[error("Worker admission is closed")]
    AdmissionClosed,
    /// Cleanup could not be confirmed; the caller must keep the reservation.
    #[error("Worker cleanup unconfirmed; Agent resources remain reserved")]
    CleanupUnconfirmed {
        /// Underlying cleanup failure.
        #[source]
        source: ExecutorError,
    },
    /// The parameters are not a valid ticket document.
    #[error("invalid operation parameters: {0}")]
    InvalidParameters(String),
    /// The attempt's own kernel cgroup reports an OOM kill.
    #[error("Worker was killed by its cgroup memory limit")]
    OomKilled { event: Box<OomEvent> },
    /// The worker did not finish inside its deadline.
    #[error("Worker deadline exceeded")]
    DeadlineExceeded,
    /// The service still owns active attempts and must not close yet.
    #[error("Workers must drain before closing process service")]
    DrainRequired,
}

struct Inner {
    config: ProcessServiceConfig,
    executor: NativeExecutor,
    active: Mutex<HashMap<String, (String, Arc<LaunchHandle>)>>,
    receipts: Mutex<VecDeque<Receipt>>,
    captures: Mutex<HashMap<String, Arc<Mutex<Vec<Receipt>>>>>,
    quarantine: Mutex<HashMap<String, QuarantineEntry>>,
    terminated: Mutex<HashSet<String>>,
    closed: AtomicBool,
    sequence: AtomicU64,
}

impl Inner {
    fn next_identity(&self) -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        format!("{nanos:016x}{sequence:016x}")
    }

    fn push_receipt(&self, receipt: Receipt) {
        for capture in self.captures.lock().values() {
            capture.lock().push(receipt.clone());
        }
        let mut ring = self.receipts.lock();
        if ring.len() >= RECEIPT_RING_CAPACITY {
            ring.pop_front();
        }
        ring.push_back(receipt);
    }
}

/// Kernel-owned isolated worker execution with verified cleanup.
#[derive(Clone)]
pub struct ProcessService {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ProcessService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProcessService")
            .field("root", &self.inner.config.root)
            .field("active", &self.inner.active.lock().len())
            .field("closed", &self.inner.closed.load(Ordering::SeqCst))
            .finish()
    }
}

impl ProcessService {
    /// Create the service, its attempt root and the native executor.
    ///
    /// # Errors
    /// Propagates [`ExecutorError`] when the delegated cgroup root is invalid
    /// (fail-closed) or the attempt root cannot be created.
    pub fn new(config: ProcessServiceConfig) -> Result<Self, ProcessServiceError> {
        Self::with_python_fixture(config, false)
    }

    /// Use a standard Python evaluator for delegated fixture operations.
    /// Native operations still launch the compiled worker.
    pub fn with_python_fixture(
        config: ProcessServiceConfig,
        python_fixture_only: bool,
    ) -> Result<Self, ProcessServiceError> {
        std::fs::create_dir_all(&config.root).map_err(ExecutorError::Io)?;
        let executor =
            NativeExecutor::with_python_fixture(config.executor.clone(), python_fixture_only)?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                executor,
                active: Mutex::new(HashMap::new()),
                receipts: Mutex::new(VecDeque::with_capacity(RECEIPT_RING_CAPACITY)),
                captures: Mutex::new(HashMap::new()),
                quarantine: Mutex::new(HashMap::new()),
                terminated: Mutex::new(HashSet::new()),
                closed: AtomicBool::new(false),
                sequence: AtomicU64::new(0),
            }),
        })
    }

    /// The underlying native executor.
    #[must_use]
    pub fn executor(&self) -> &NativeExecutor {
        &self.inner.executor
    }

    /// The same isolation manager used for every attempted worker.
    pub fn cgroup_manager(&self) -> Arc<aios_cgroup::CgroupManager> {
        self.inner.executor.cgroup_manager()
    }

    /// Run one isolated operation and return its result document.
    ///
    /// # Errors
    /// Returns [`ProcessServiceError::AdmissionClosed`] for closed/terminated/
    /// quarantined agents, [`ProcessServiceError::InvalidParameters`] for
    /// malformed tickets, [`ProcessServiceError::DeadlineExceeded`] on timeout
    /// and [`ProcessServiceError::CleanupUnconfirmed`] when the attempt tree
    /// could not be proven reclaimed (the agent is quarantined in that case).
    pub fn run(
        &self,
        agent: &str,
        operation: Operation,
        parameters: &Value,
        resources: Option<ResourceLimits>,
        timeout: f64,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
    ) -> Result<Value, ProcessServiceError> {
        self.run_measured(
            agent,
            operation,
            parameters,
            resources,
            timeout,
            observer,
            &mut WorkerTiming::default(),
        )
    }

    /// Run an isolated operation with launch, execution and cleanup measurements.
    #[allow(clippy::too_many_arguments)]
    pub fn run_measured(
        &self,
        agent: &str,
        operation: Operation,
        parameters: &Value,
        resources: Option<ResourceLimits>,
        timeout: f64,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
        timing: &mut WorkerTiming,
    ) -> Result<Value, ProcessServiceError> {
        if operation.as_str() == aios_proto::OP_PROJECT_ZIP_VERIFY {
            return Err(ProcessServiceError::InvalidParameters(
                "project.zip_verify requires a trusted staged archive".to_owned(),
            ));
        }
        self.run_attempt(
            agent, operation, parameters, resources, timeout, observer, timing, None,
        )
    }

    /// Verify an archive staged by the trusted delivery service. The archive
    /// path is never accepted from an ordinary worker request or ticket.
    pub fn verify_project_zip(
        &self,
        agent: &str,
        zip_path: &std::path::Path,
        resources: Option<ResourceLimits>,
        timeout: f64,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
    ) -> Result<Value, ProcessServiceError> {
        Operation::parse(aios_proto::OP_PROJECT_ZIP_VERIFY).ok_or_else(|| {
            ProcessServiceError::InvalidParameters(
                "project.zip_verify is not in the worker protocol allowlist".to_owned(),
            )
        })?;
        self.verify_project_zip_measured(
            agent,
            zip_path,
            resources,
            timeout,
            observer,
            &mut WorkerTiming::default(),
        )
    }

    /// Measured variant of [`Self::verify_project_zip`] used by delivery receipts.
    pub fn verify_project_zip_measured(
        &self,
        agent: &str,
        zip_path: &std::path::Path,
        resources: Option<ResourceLimits>,
        timeout: f64,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
        timing: &mut WorkerTiming,
    ) -> Result<Value, ProcessServiceError> {
        let operation = Operation::parse(aios_proto::OP_PROJECT_ZIP_VERIFY).ok_or_else(|| {
            ProcessServiceError::InvalidParameters(
                "project.zip_verify is not in the worker protocol allowlist".to_owned(),
            )
        })?;
        self.run_attempt(
            agent,
            operation,
            &serde_json::json!({}),
            resources,
            timeout,
            observer,
            timing,
            Some(zip_path),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn run_attempt(
        &self,
        agent: &str,
        operation: Operation,
        parameters: &Value,
        resources: Option<ResourceLimits>,
        timeout: f64,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
        timing: &mut WorkerTiming,
        archive: Option<&std::path::Path>,
    ) -> Result<Value, ProcessServiceError> {
        let launch_started = Instant::now();
        if self.inner.closed.load(Ordering::SeqCst)
            || self.inner.terminated.lock().contains(agent)
            || self.inner.quarantine.lock().contains_key(agent)
        {
            return Err(ProcessServiceError::AdmissionClosed);
        }
        let limits = resources.unwrap_or_default();
        limits
            .validate()
            .map_err(|error| ProcessServiceError::InvalidParameters(error.to_string()))?;
        let identity = self.inner.next_identity();
        let directory = self.inner.config.root.join(&identity).join("attempt-1");
        let ticket = Ticket {
            id: identity.clone(),
            agent: agent.to_owned(),
            operation,
            parameters: parameters.clone(),
            timeout,
            resources: Some(limits),
            workspace: Some(directory.display().to_string()),
        };
        ticket
            .validate()
            .map_err(|error| ProcessServiceError::InvalidParameters(error.to_string()))?;

        let staged = archive
            .map(|source| crate::project_zip::StagedArchive::new(&directory, source))
            .transpose()
            .map_err(ExecutorError::Io)?;
        let request = LaunchRequest {
            id: identity.clone(),
            agent: agent.to_owned(),
            operation,
            parameters: parameters.clone(),
            timeout,
            directory,
        };
        let launched = self.inner.executor.launch(request, limits);
        timing.launch_us = launch_started.elapsed().as_micros() as u64;
        let handle = launched?;
        timing.spawn_us = handle.spawn_us;
        timing.spawn_method = serde_json::to_value(handle.spawn_method())
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned));
        timing.fallback_errno = handle.fallback_errno();
        self.inner
            .active
            .lock()
            .insert(identity.clone(), (agent.to_owned(), Arc::clone(&handle)));

        let outcome = self.finish(
            agent, &identity, operation, &handle, timeout, limits, observer, timing, staged,
        );
        self.inner.active.lock().remove(&identity);
        let _ = std::fs::remove_dir(self.inner.config.root.join(identity));
        outcome
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        &self,
        agent: &str,
        identity: &str,
        operation: Operation,
        handle: &Arc<LaunchHandle>,
        timeout: f64,
        limits: ResourceLimits,
        observer: Option<&(dyn Fn(&Receipt) + Send + Sync)>,
        timing: &mut WorkerTiming,
        staged: Option<crate::project_zip::StagedArchive>,
    ) -> Result<Value, ProcessServiceError> {
        let execution_started = Instant::now();
        let wait_timeout = Duration::from_secs_f64((timeout + WAIT_GRACE_SECONDS).max(0.1));
        let wait = self.inner.executor.wait(handle, wait_timeout);
        let outcome = if self.inner.executor.expired(handle) || wait.is_err() {
            Err(ProcessServiceError::DeadlineExceeded)
        } else {
            self.inner
                .executor
                .read_profiled_outcome(handle)
                .map_err(ProcessServiceError::Executor)
                .and_then(|(outcome, evaluator)| {
                    timing.evaluator = evaluator;
                    match outcome {
                        aios_proto::WorkerOutcome::Success { result, .. } => Ok(result),
                        aios_proto::WorkerOutcome::Failure { error, .. } => Err(
                            ProcessServiceError::Executor(ExecutorError::WorkerFailure(error)),
                        ),
                    }
                })
        };

        timing.execution_us = execution_started.elapsed().as_micros() as u64;
        let cleanup_started = Instant::now();
        drop(staged);
        let cleanup = self.inner.executor.cleanup(handle);
        timing.cleanup_us = cleanup_started.elapsed().as_micros() as u64;
        match cleanup {
            Ok(report) => {
                let classified_at = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_secs_f64())
                    .unwrap_or(0.0);
                let oom_kill_count = report
                    .usage
                    .get("memory.events")
                    .and_then(|events| {
                        events.lines().find_map(|line| {
                            let (name, count) = line.split_once(' ')?;
                            (name == "oom_kill")
                                .then(|| count.trim().parse::<u64>().ok())
                                .flatten()
                        })
                    })
                    .unwrap_or(0);
                let memory_peak_bytes = report
                    .usage
                    .get("memory.peak")
                    .and_then(|value| value.trim().parse().ok());
                let receipt = Receipt {
                    id: identity.to_owned(),
                    agent: agent.to_owned(),
                    pid: handle.pid,
                    operation: operation.as_str().to_owned(),
                    reclaimed: true,
                    cgroup_path: handle.group_label.clone(),
                    enforcement: handle.enforcement.to_owned(),
                    usage: report.usage,
                    finished: classified_at,
                };
                self.inner.push_receipt(receipt.clone());
                if let Some(observer) = observer {
                    observer(&receipt);
                }
                if oom_kill_count > 0 {
                    Err(ProcessServiceError::OomKilled {
                        event: Box::new(OomEvent {
                            agent: agent.to_owned(),
                            attempt_id: identity.to_owned(),
                            pid: handle.pid,
                            cgroup_path: handle.group_label.clone(),
                            oom_kill_count,
                            memory_peak_bytes,
                            memory_limit_bytes: limits.memory_bytes,
                            classified_at,
                        }),
                    })
                } else {
                    outcome
                }
            }
            Err(error) => {
                self.inner.quarantine.lock().insert(
                    agent.to_owned(),
                    QuarantineEntry {
                        agent: agent.to_owned(),
                        identity: identity.to_owned(),
                        reason: error.to_string(),
                    },
                );
                Err(ProcessServiceError::CleanupUnconfirmed { source: error })
            }
        }
    }

    /// Terminate an agent: reject future admissions and signal its live attempts.
    pub fn terminate(&self, agent: &str) {
        self.inner.terminated.lock().insert(agent.to_owned());
        for (owner, handle) in self.inner.active.lock().values() {
            if owner == agent {
                self.inner.executor.kill(handle);
            }
        }
    }

    /// Quarantine an agent explicitly (mirrors the Python failure path).
    pub fn quarantine(&self, agent: &str, identity: &str, reason: impl Into<String>) {
        self.inner.quarantine.lock().insert(
            agent.to_owned(),
            QuarantineEntry {
                agent: agent.to_owned(),
                identity: identity.to_owned(),
                reason: reason.into(),
            },
        );
    }

    /// Snapshot of the service, mirroring the Python dictionary.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        let receipts: Vec<Receipt> = self.inner.receipts.lock().iter().cloned().collect();
        let mut quarantined: Vec<String> = self.inner.quarantine.lock().keys().cloned().collect();
        quarantined.sort();
        json!({
            "active": self.inner.active.lock().len(),
            "quarantined_agents": quarantined,
            "receipts": receipts,
        })
    }

    /// Recent receipts, oldest first.
    #[must_use]
    pub fn receipts(&self) -> Vec<Receipt> {
        self.inner.receipts.lock().iter().cloned().collect()
    }

    /// Quarantined agents, sorted.
    #[must_use]
    pub fn quarantined_agents(&self) -> Vec<String> {
        let mut agents: Vec<String> = self.inner.quarantine.lock().keys().cloned().collect();
        agents.sort();
        agents
    }

    /// Quarantine entries with their reasons.
    #[must_use]
    pub fn quarantine_entries(&self) -> Vec<QuarantineEntry> {
        self.inner.quarantine.lock().values().cloned().collect()
    }

    /// Number of live attempts.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.inner.active.lock().len()
    }

    /// Subscribe to receipts for the lifetime of the returned guard.
    ///
    /// The guard unsubscribes on `Drop`, including during unwinding, which is
    /// what `test_r3_merge_fixes::test_receipt_capture_unsubscribes_after_exception`
    /// checks on the Python side.
    #[must_use]
    pub fn capture_receipts(&self) -> ReceiptCapture {
        let id = self.inner.next_identity();
        let capture = Arc::new(Mutex::new(Vec::new()));
        self.inner
            .captures
            .lock()
            .insert(id.clone(), Arc::clone(&capture));
        ReceiptCapture {
            inner: Arc::clone(&self.inner),
            id,
            capture,
        }
    }

    /// Close the service; all attempts must have drained first.
    ///
    /// # Errors
    /// Returns [`ProcessServiceError::DrainRequired`] while attempts are live
    /// and propagates the executor shutdown error otherwise.
    pub fn close(&self) -> Result<(), ProcessServiceError> {
        self.inner.closed.store(true, Ordering::SeqCst);
        if !self.inner.active.lock().is_empty() {
            return Err(ProcessServiceError::DrainRequired);
        }
        self.inner.executor.close()?;
        Ok(())
    }
}

/// RAII receipt subscription returned by [`ProcessService::capture_receipts`].
pub struct ReceiptCapture {
    inner: Arc<Inner>,
    id: String,
    capture: Arc<Mutex<Vec<Receipt>>>,
}

impl std::fmt::Debug for ReceiptCapture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReceiptCapture")
            .field("id", &self.id)
            .field("receipts", &self.capture.lock().len())
            .finish()
    }
}

impl ReceiptCapture {
    /// Receipts captured so far.
    #[must_use]
    pub fn receipts(&self) -> Vec<Receipt> {
        self.capture.lock().clone()
    }
}

impl Drop for ReceiptCapture {
    fn drop(&mut self) {
        self.inner.captures.lock().remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn dummy_service() -> ProcessService {
        let root = std::env::temp_dir().join(format!(
            "aios-process-service-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        let config = ProcessServiceConfig::new(
            root.join("attempts"),
            ExecutorConfig {
                cgroup_root: None,
                python: PathBuf::from("python"),
                project_root: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
                worker_binary: root.join("aios-worker"),
                backend: "rust".to_owned(),
                env_path: ".".to_owned(),
                python_pycache_prefix: None,
            },
        );
        ProcessService::new(config).expect("process service")
    }

    #[test]
    fn identities_are_unique_and_32_hex_chars() {
        let service = dummy_service();
        let mut seen = HashSet::new();
        for _ in 0..1000 {
            let identity = service.inner.next_identity();
            assert_eq!(identity.len(), 32);
            assert!(identity.chars().all(|c| c.is_ascii_hexdigit()));
            assert!(seen.insert(identity));
        }
    }

    #[test]
    fn receipt_ring_capture_guard_unsubscribes_on_drop() {
        let service = dummy_service();
        let capture = service.capture_receipts();
        assert_eq!(service.inner.captures.lock().len(), 1);
        drop(capture);
        assert!(service.inner.captures.lock().is_empty());
    }

    #[test]
    fn receipt_ring_is_bounded() {
        let service = dummy_service();
        for index in 0..(RECEIPT_RING_CAPACITY + 5) {
            service.inner.push_receipt(Receipt {
                id: format!("id-{index}"),
                agent: "agent".to_owned(),
                pid: 1,
                operation: "text.stats".to_owned(),
                reclaimed: true,
                cgroup_path: "process_group://test".to_owned(),
                enforcement: "process_group".to_owned(),
                usage: aios_proto::ResourceUsage::new(),
                finished: 0.0,
            });
        }
        assert_eq!(service.receipts().len(), RECEIPT_RING_CAPACITY);
        assert_eq!(service.receipts()[0].id, format!("id-{}", 5));
    }

    #[test]
    fn quarantine_blocks_admission_and_keeps_reservation_visible() {
        let service = dummy_service();
        service.quarantine("uncertain", "identity", "synthetic cleanup uncertainty");
        assert_eq!(service.quarantined_agents(), vec!["uncertain".to_owned()]);
        assert_eq!(
            service
                .quarantine_entries()
                .first()
                .map(|entry| entry.reason.as_str()),
            Some("synthetic cleanup uncertainty")
        );
        let error = service
            .run(
                "uncertain",
                Operation::TextStats,
                &json!({"text": "hello"}),
                None,
                1.0,
                None,
            )
            .expect_err("quarantined agent must be rejected");
        assert!(matches!(error, ProcessServiceError::AdmissionClosed));
    }

    #[test]
    fn close_rejects_new_work_and_reports_drain() {
        let service = dummy_service();
        let counter = AtomicUsize::new(0);
        counter.fetch_add(1, Ordering::SeqCst);
        assert!(service.close().is_ok());
        let error = service
            .run(
                "agent",
                Operation::TextStats,
                &json!({"text": "hello"}),
                None,
                1.0,
                None,
            )
            .expect_err("closed service must reject work");
        assert!(matches!(error, ProcessServiceError::AdmissionClosed));
    }
}
