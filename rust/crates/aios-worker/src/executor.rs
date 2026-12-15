//! Native launch/cleanup primitives for the Python `Executor` backend.
//! OWNER: process-launcher
//!
//! This module is the Rust counterpart of `aios/os_kernel/executor.py`. The
//! observable behaviour is kept line-for-line compatible with the Python
//! R6.2.1 implementation:
//!
//! * a private `0o600` ticket file (`<attempt>/.payload.json`) holding
//!   `{...payload, "_workspace": <attempt directory>}`, created with
//!   `O_EXCL`, never larger than [`aios_proto::TICKET_FILE_MAX_BYTES`];
//! * one attempt group per launch (Linux cgroup v2 / Windows Job Object /
//!   degraded process group) with the requested limits written before spawn;
//! * an allow-listed environment (never the coordinator's ambient secrets);
//! * `stdout`/`stderr` collected into `<attempt>/worker.log`;
//! * grouping verified by the cgroup layer, then the Go-gate byte `'G'`
//!   written to the child's stdin before it is closed;
//! * a deadline timer that flips [`LaunchHandle`] into the expired state and
//!   kills the attempt tree;
//! * idempotent `cleanup()` that kills, reaps, waits for an empty group,
//!   captures usage counters, removes the group, unlinks the ticket and
//!   returns the last 64 KiB of `worker.log`.
//!
//! Failures during cleanup are reported as [`ExecutorError::CleanupFailed`]
//! whose `Display` text starts with `CLEANUP_FAILED: ` (the Python facade maps
//! that to `RuntimeError`). A requested cgroup root on a non-Linux host is
//! rejected by [`NativeExecutor::new`] (fail-closed, Python raises
//! `RuntimeError`).

use crate::oneshot;
use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use aios_cgroup::{
    AttemptGroup, CgroupError, CgroupManager, OrphanPolicy, SpawnMethod, SpawnSpec, SpawnedProcess,
    SpawnedStdin,
};
use aios_proto::{
    IsolationMode, Operation, ResourceLimits, ResourceUsage, Ticket, WorkerOutcome,
    OP_PROJECT_ZIP_VERIFY, RESULT_MAX_BYTES, TICKET_FILE_MAX_BYTES,
};
use parking_lot::{Condvar, Mutex};
use serde_json::Value;

/// Name of the private one-shot ticket file inside an attempt directory.
pub const PAYLOAD_FILE: &str = ".payload.json";
/// Name of the result document written by the worker.
pub const RESULT_FILE: &str = "result.json";
/// Name of the combined stdout/stderr log file.
pub const LOG_FILE: &str = "worker.log";
/// Maximum number of log bytes returned by [`NativeExecutor::cleanup`].
pub const LOG_TAIL_BYTES: usize = 64 * 1024;
/// Grace period used while reaping a worker and its attempt group.
pub const CLEANUP_GRACE: Duration = Duration::from_secs(5);

/// Python source used for `project.test` / `project.patch_check`.
///
/// This replaces `<python> -m aios.tool.worker` for the delegated operations so
/// that no intermediate worker layer is involved: the embedded runner reads the
/// private ticket, calls `aios.tool.engineering.run_check` directly (the exact
/// call sequence of `aios/tool/worker.py::execute`) and writes the same
/// `{"task_id","result"}` / `{"task_id","error"}` documents.
pub const PYTHON_RUNNER_SOURCE: &str = r#"import time
_python_entry = time.monotonic_ns()
_python_cpu_entry = time.process_time_ns()
import json
import os
import sys
from pathlib import Path
_bootstrap_end = time.monotonic_ns()
_bootstrap_cpu_end = time.process_time_ns()


def _apply_sandbox_rlimits():
    if sys.platform != 'linux':
        return
    try:
        import resource
        for kind, soft, hard in (
            (resource.RLIMIT_CPU, 20, 25),
            (resource.RLIMIT_FSIZE, 8 * 1024 * 1024, 8 * 1024 * 1024),
            (resource.RLIMIT_NOFILE, 64, 64),
            (resource.RLIMIT_CORE, 0, 0),
        ):
            try:
                cur_s, cur_h = resource.getrlimit(kind)
                if cur_h == resource.RLIM_INFINITY or hard < cur_h:
                    resource.setrlimit(kind, (min(soft, hard), hard))
            except (ValueError, OSError):
                pass
    except Exception:
        pass


def _enforce_default_network_block(operation):
    if operation == 'web.fetch':
        return
    import socket

    def _blocked_socket(*_args, **_kwargs):
        raise PermissionError('Network access blocked by AIOS default code-execution sandbox')

    socket.socket = _blocked_socket
    if hasattr(socket, 'create_connection'):
        socket.create_connection = _blocked_socket


def execute(engineering, operation, parameters, stats=None):
    _enforce_default_network_block(operation)
    if operation == 'project.test':
        project = parameters.get('project', 'pricing')
        spec = engineering.manifest(project)
        raw_src = spec.get('files') if spec.get('multi_file') else spec['source']
        return engineering.run_check(raw_src, project, stats=stats)
    if operation == 'project.patch_check':
        raw_src = parameters.get('files') if 'files' in parameters else parameters['source']
        return engineering.run_check(raw_src, parameters.get('project', 'pricing'), stats=stats)
    raise ValueError('Unsupported isolated operation')


def _children_cpu_us():
    try:
        import resource
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return int((usage.ru_utime + usage.ru_stime) * 1_000_000)
    except ImportError:
        times = os.times()
        return int((times.user + times.system) * 1_000_000)


def main():
    _apply_sandbox_rlimits()
    if sys.stdin.read(1) != 'G':
        return 2
    result_path, source = Path(sys.argv[1]), Path(sys.argv[2])
    try:
        with source.open('rb') as stream:
            raw = stream.read(1024 * 1024 + 1)
        if len(raw) > 1024 * 1024:
            raise ValueError('Payload exceeds limit')
        payload = json.loads(raw)
    finally:
        source.unlink(missing_ok=True)
    try:
        import_start = time.monotonic_ns()
        import_cpu_start = time.process_time_ns()
        from aios.tool import engineering
        judge_start = time.monotonic_ns()
        judge_cpu_start = time.process_time_ns()
        stats = {}
        result = execute(engineering, payload['operation'], payload['parameters'], stats=stats)
        evaluator_timing = {
            'launch_mode': globals().get('_AIOS_JUDGE_MODE', 'cold_exec'),
            'bootstrap_wall_us': (_bootstrap_end - _python_entry) // 1000,
            'bootstrap_cpu_us': (_bootstrap_cpu_end - _python_cpu_entry) // 1000,
            'engine_import_wall_us': (judge_start - import_start) // 1000,
            'engine_import_cpu_us': (judge_cpu_start - import_cpu_start) // 1000,
            'judge_wall_us': (time.monotonic_ns() - judge_start) // 1000,
            'judge_cpu_us': (time.process_time_ns() - judge_cpu_start) // 1000,
            'launch_cpu_us': _python_cpu_entry // 1000,
            'children_cpu_us': _children_cpu_us(),
            'self_total_cpu_us': time.process_time_ns() // 1000,
            'suites': stats,
        }
        if '_AIOS_TEMPLATE_COW' in globals():
            evaluator_timing['template_cow'] = _AIOS_TEMPLATE_COW
        response = {'task_id': payload['id'], 'result': result, 'evaluator_timing': evaluator_timing}
        result_path.write_text(json.dumps(response, ensure_ascii=False), encoding='utf-8')
        return 0
    except Exception:
        result_path.write_text(json.dumps({'task_id': payload['id'], 'error': 'Isolated operation failed'}), encoding='utf-8')
        return 1


raise SystemExit(main())
"#;

/// Everything the native executor needs to launch an isolated attempt.
///
/// Mirrors the Python `Executor(cgroup_root=...)` constructor arguments plus
/// the resolved interpreter, project root and worker binary that
/// `runtime/launch.py` and the PyO3 facade pass in.
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    /// Delegated cgroup v2 root (`Some` = strict Linux delegation required).
    pub cgroup_root: Option<PathBuf>,
    /// Python interpreter used for `project.*` operations.
    pub python: PathBuf,
    /// Repository root (aios-proj3) used as the worker's working directory.
    pub project_root: PathBuf,
    /// Path to the compiled `aios-worker` binary used for native operations.
    pub worker_binary: PathBuf,
    /// Value of `AIOS_BACKEND` propagated to workers.
    pub backend: String,
    /// Value of `PATH` propagated to workers (`os.defpath` in Python).
    pub env_path: String,
    /// Experimental Python zygote one-shot template. `None` keeps the existing
    /// cold launch path and is the default for every current caller.
    pub oneshot_zygote: Option<oneshot::OneShotZygoteConfig>,
}

/// One launch request, matching the Python `Executor.launch(payload, dir, limits)`.
#[derive(Debug, Clone)]
pub struct LaunchRequest {
    /// Attempt identity (uuid hex); echoed by the worker result.
    pub id: String,
    /// Owning agent name.
    pub agent: String,
    /// Requested operation.
    pub operation: Operation,
    /// Operation parameters.
    pub parameters: Value,
    /// Deadline in seconds.
    pub timeout: f64,
    /// Attempt directory (`<root>/<id>/attempt-1`).
    pub directory: PathBuf,
}

impl LaunchRequest {
    /// Build a request from the Python payload dictionary passed to
    /// `NativeExecutor.launch(payload, directory, limits)`.
    ///
    /// The `agent` key falls back to the attempt `id`, exactly like the Python
    /// `executor.py` grouping lookup does.
    ///
    /// # Errors
    /// Returns [`ExecutorError::InvalidRequest`] when the payload does not
    /// describe a known operation or is missing an identity.
    pub fn from_payload(
        payload: &Value,
        directory: impl Into<PathBuf>,
    ) -> Result<Self, ExecutorError> {
        let object = payload.as_object().ok_or_else(|| {
            ExecutorError::InvalidRequest("payload must be a JSON object".to_owned())
        })?;
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                ExecutorError::InvalidRequest("payload requires a non-empty id".to_owned())
            })?
            .to_owned();
        let agent = object
            .get("agent")
            .and_then(Value::as_str)
            .filter(|agent| !agent.is_empty())
            .unwrap_or(&id)
            .to_owned();
        let operation = object
            .get("operation")
            .and_then(Value::as_str)
            .and_then(Operation::parse)
            .ok_or_else(|| {
                ExecutorError::InvalidRequest(
                    "Operation is not in the isolated allowlist".to_owned(),
                )
            })?;
        let parameters = object
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| Value::Object(serde_json::Map::new()));
        let timeout = object
            .get("timeout")
            .and_then(Value::as_f64)
            .unwrap_or(10.0);
        Ok(Self {
            id,
            agent,
            operation,
            parameters,
            timeout,
            directory: directory.into(),
        })
    }
}

/// The result of one idempotent [`NativeExecutor::cleanup`].
#[derive(Debug, Clone)]
pub struct CleanupReport {
    /// Worker exit code (`returncode` semantics: negative when signalled).
    pub exit_code: i32,
    /// Last [`LOG_TAIL_BYTES`] of `worker.log` (UTF-8, lossily decoded) plus
    /// any cleanup diagnostics.
    pub log_tail: String,
    /// Usage counters captured before the attempt group was removed.
    pub usage: ResourceUsage,
    /// How the attempt tree was actually spawned/grouped.
    pub method: SpawnMethod,
}

#[derive(Debug, Clone)]
enum CleanupOutcome {
    Completed(CleanupReport),
    Unconfirmed(String),
}

/// Errors raised by the native executor.
#[derive(Debug, thiserror::Error)]
pub enum ExecutorError {
    /// A delegated cgroup root was supplied but cannot be honoured.
    #[error("{0}")]
    DelegationInvalid(String),
    /// An error reported by the cgroup/Job-Object layer.
    #[error(transparent)]
    Cgroup(#[from] CgroupError),
    /// The request itself is invalid (parameters, identity, limits).
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// The private ticket would exceed [`TICKET_FILE_MAX_BYTES`].
    #[error("Worker payload 超过 16 MiB")]
    PayloadTooLarge,
    /// The child process could not be spawned or grouped.
    #[error("{0}")]
    LaunchFailed(String),
    /// `wait()` exceeded its timeout.
    #[error("worker process did not exit within the wait timeout")]
    WaitTimeout,
    /// Cleanup could not prove the attempt tree reclaimed. `Display` always
    /// starts with `CLEANUP_FAILED: ` for the Python facade.
    #[error("CLEANUP_FAILED: {0}")]
    CleanupFailed(String),
    /// The process exited but its owner could no longer provide an exit code.
    #[error("CLEANUP_FAILED: unconfirmed worker exit: {0}")]
    CleanupUnconfirmed(String),
    /// No valid result document was produced.
    #[error("Worker did not return a valid result")]
    InvalidResult,
    /// The result document belongs to another attempt.
    #[error("Worker result identity mismatch")]
    ResultIdentityMismatch,
    /// The result document is larger than [`RESULT_MAX_BYTES`].
    #[error("worker result exceeds {limit} bytes")]
    ResultTooLarge {
        /// The limit that was exceeded.
        limit: usize,
    },
    /// The worker reported an isolated operation failure.
    #[error("{0}")]
    WorkerFailure(String),
    /// Filesystem failure around the attempt directory.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// JSON (de)serialisation failure.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Launch/cleanup counters, mirroring the Python `Executor.stats` dictionary.
#[derive(Debug, Clone)]
pub struct ExecutorStats {
    /// Backend name propagated to workers (`AIOS_BACKEND`).
    pub backend: String,
    /// Number of successful launches.
    pub launches: u64,
    /// Cumulative time spent inside `launch()`.
    pub launch_seconds: f64,
    /// Kept for Python parity; always `0` in the native backend.
    pub preloader_startup_seconds: f64,
}

impl Default for ExecutorStats {
    fn default() -> Self {
        Self {
            backend: "python".to_owned(),
            launches: 0,
            launch_seconds: 0.0,
            preloader_startup_seconds: 0.0,
        }
    }
}

/// One live launch handle handed back to the process service / PyO3 facade.
///
/// Public fields mirror the Python handle dictionary keys that Facade code may
/// observe (`id`, `agent`, `pid`, `directory`, cgroup label, enforcement).
pub struct LaunchHandle {
    /// Attempt identity (uuid hex).
    pub id: String,
    /// Owning agent name.
    pub agent: String,
    /// Root pid of the attempt.
    pub pid: u32,
    /// Time spent creating the isolated OS process, in microseconds.
    pub spawn_us: u64,
    /// Attempt directory.
    pub directory: PathBuf,
    /// Label of the attempt group (`cgroup_path` in receipts).
    pub group_label: String,
    /// `IsolationMode::enforcement()` value (`cgroup_v2` / `job_object` / ...).
    pub enforcement: &'static str,
    inner: Arc<HandleInner>,
}

impl std::fmt::Debug for LaunchHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LaunchHandle")
            .field("id", &self.id)
            .field("agent", &self.agent)
            .field("pid", &self.pid)
            .field("directory", &self.directory)
            .field("group_label", &self.group_label)
            .field("enforcement", &self.enforcement)
            .finish()
    }
}

impl LaunchHandle {
    /// Path of the attempt group (`process_group://...` for degraded modes).
    #[must_use]
    pub fn group_path(&self) -> &Path {
        self.inner.group.path()
    }

    /// Isolation mode actually provided by the attempt group.
    #[must_use]
    pub fn mode(&self) -> IsolationMode {
        self.inner.group.mode()
    }

    /// How the child was spawned and grouped.
    #[must_use]
    pub fn spawn_method(&self) -> SpawnMethod {
        self.inner.method
    }

    /// Path of the private ticket file.
    #[must_use]
    pub fn payload_path(&self) -> &Path {
        &self.inner.payload_path
    }

    /// Path of the result document the worker writes.
    #[must_use]
    pub fn result_path(&self) -> &Path {
        &self.inner.result_path
    }

    /// Path of the combined worker log.
    #[must_use]
    pub fn log_path(&self) -> &Path {
        &self.inner.log_path
    }

    /// Whether the deadline timer already fired for this attempt.
    #[must_use]
    pub fn expired(&self) -> bool {
        self.inner.expired.load(Ordering::SeqCst)
    }

    /// Whether cleanup already proved the attempt tree reclaimed.
    #[must_use]
    pub fn reclaimed(&self) -> bool {
        self.inner.reclaimed.load(Ordering::SeqCst)
    }

    /// Clone3 `CLONE_INTO_CGROUP` fallback errno, when the cgroup layer had to
    /// fall back to `cgroup.procs` grouping for this attempt.
    #[must_use]
    pub fn fallback_errno(&self) -> Option<i32> {
        self.inner.fallback_errno
    }
}

#[cfg(target_os = "linux")]
use crate::zygote::{Controller, OneShotProfile, ZygoteObservation};

/// Process ownership shape. Zygote children are not children of aiosd, so their
/// exit must be observed with a pidfd and their code fetched from the zygote.
enum HandleShape {
    /// Cold clone3/Command launch. `child` is `None` for raw clone3 handles.
    Spawned { child: Mutex<Option<Child>> },
    /// Experimental one-shot child owned by the Python zygote.
    #[cfg(target_os = "linux")]
    Zygote {
        controller: Controller,
        starttime: u64,
    },
}

/// Internal shared state of one launch. Kept behind an `Arc` so the deadline
/// timer can hold only a [`Weak`] reference (no reference cycle).
struct HandleInner {
    pid: u32,
    payload_path: PathBuf,
    result_path: PathBuf,
    log_path: PathBuf,
    group: AttemptGroup,
    method: SpawnMethod,
    shape: HandleShape,
    gate: Mutex<Option<SpawnedStdin>>,
    gate_opened: AtomicBool,
    exit_code: Mutex<Option<i32>>,
    expired: AtomicBool,
    reclaimed: AtomicBool,
    fallback_errno: Option<i32>,
    deadline_cancelled: AtomicBool,
    deadline_signal: Mutex<()>,
    cleanup_result: Mutex<Option<CleanupOutcome>>,
}

impl HandleInner {
    /// Non-blocking reap. Returns the cached/observed exit code, if any.
    ///
    /// The code is cached in `exit_code`, so repeated `poll`/`wait`/`cleanup`
    /// calls observe the same value and never reap twice.
    fn try_reap(&self) -> Option<i32> {
        if let Some(code) = *self.exit_code.lock() {
            return Some(code);
        }
        match &self.shape {
            HandleShape::Spawned { child } => {
                let mut guard = child.lock();
                if let Some(child) = guard.as_mut() {
                    return match child.try_wait() {
                        Ok(Some(status)) => {
                            let code = exit_code_of(&status);
                            *self.exit_code.lock() = Some(code);
                            Some(code)
                        }
                        Ok(None) => None,
                        Err(error) => {
                            tracing::warn!(pid = self.pid, %error, "try_wait failed for worker pid");
                            None
                        }
                    };
                }
                // Raw clone3 handles have no `std::process::Child`; poll them
                // with a zero-timeout waitpid.
                match aios_cgroup::wait_pid(self.pid, Some(Duration::ZERO)) {
                    Ok(Some(code)) => {
                        *self.exit_code.lock() = Some(code);
                        Some(code)
                    }
                    Ok(None) => None,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "waitpid failed for worker pid");
                        None
                    }
                }
            }
            #[cfg(target_os = "linux")]
            HandleShape::Zygote {
                controller,
                starttime,
            } => {
                let observation = match controller.poll_or_open_pidfd(self.pid, *starttime) {
                    Ok(observation) => observation,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "zygote Poll failed for one-shot worker");
                        return None;
                    }
                };
                let pidfd = match observation {
                    ZygoteObservation::Exited(code) => {
                        *self.exit_code.lock() = Some(code);
                        return Some(code);
                    }
                    ZygoteObservation::Running(pidfd) => pidfd,
                };
                let exited = match pidfd.wait(Some(Duration::ZERO)) {
                    Ok(exited) => exited,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "pidfd poll failed for one-shot worker");
                        return None;
                    }
                };
                if !exited {
                    return None;
                }
                match controller.poll_with_start_time(self.pid, Some(*starttime)) {
                    Ok(Some(code)) => {
                        *self.exit_code.lock() = Some(code);
                        Some(code)
                    }
                    Ok(None) => None,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "zygote Poll failed for one-shot worker");
                        None
                    }
                }
            }
        }
    }

    /// Poll for exit up to `timeout` (matching `subprocess.Popen.wait(timeout)`).
    ///
    /// `None` means "block indefinitely", which the Python facade uses for
    /// `proc.wait(timeout=None)`.
    fn wait_for_exit(&self, timeout: Option<Duration>) -> Option<i32> {
        if let Some(code) = *self.exit_code.lock() {
            return Some(code);
        }
        match &self.shape {
            HandleShape::Spawned { child } => {
                let has_child = child.lock().is_some();
                if !has_child {
                    return match aios_cgroup::wait_pid(self.pid, timeout) {
                        Ok(Some(code)) => {
                            *self.exit_code.lock() = Some(code);
                            Some(code)
                        }
                        Ok(None) => None,
                        Err(error) => {
                            tracing::warn!(pid = self.pid, %error, "waitpid failed for worker pid");
                            None
                        }
                    };
                }
                let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
                loop {
                    if let Some(code) = self.try_reap() {
                        return Some(code);
                    }
                    if let Some(deadline) = deadline {
                        let now = Instant::now();
                        if now >= deadline {
                            return None;
                        }
                        std::thread::sleep((deadline - now).min(Duration::from_millis(2)));
                    } else {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                }
            }
            #[cfg(target_os = "linux")]
            HandleShape::Zygote {
                controller,
                starttime,
            } => {
                let observation = match controller.poll_or_open_pidfd(self.pid, *starttime) {
                    Ok(observation) => observation,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "zygote Poll failed for one-shot worker");
                        return None;
                    }
                };
                let pidfd = match observation {
                    ZygoteObservation::Exited(code) => {
                        *self.exit_code.lock() = Some(code);
                        return Some(code);
                    }
                    ZygoteObservation::Running(pidfd) => pidfd,
                };
                let exited = match pidfd.wait(timeout) {
                    Ok(exited) => exited,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "pidfd wait failed for one-shot worker");
                        return None;
                    }
                };
                if !exited {
                    return None;
                }
                match controller.poll_with_start_time(self.pid, Some(*starttime)) {
                    Ok(Some(code)) => {
                        *self.exit_code.lock() = Some(code);
                        Some(code)
                    }
                    Ok(None) => None,
                    Err(error) => {
                        tracing::warn!(pid = self.pid, %error, "zygote Poll failed for one-shot worker");
                        None
                    }
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn exited_but_unconfirmed(&self) -> bool {
        let HandleShape::Zygote {
            controller,
            starttime,
        } = &self.shape
        else {
            return false;
        };
        match controller.poll_or_open_pidfd(self.pid, *starttime) {
            Ok(ZygoteObservation::Exited(code)) => {
                *self.exit_code.lock() = Some(code);
                false
            }
            Ok(ZygoteObservation::Running(pidfd)) => {
                if !matches!(pidfd.wait(Some(Duration::ZERO)), Ok(true)) {
                    return false;
                }
                match controller.poll_with_start_time(self.pid, Some(*starttime)) {
                    Ok(Some(code)) => {
                        *self.exit_code.lock() = Some(code);
                        false
                    }
                    Ok(None) => true,
                    Err(_) => true,
                }
            }
            Err(_) => controller.is_stopped(),
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn exited_but_unconfirmed(&self) -> bool {
        false
    }

    /// Kill the attempt tree (group first, then the root process). Best effort:
    /// errors are returned as human-readable diagnostics, never raised here
    /// (the Python `_signal` behaves the same way and cleanup treats them as
    /// diagnostics).
    fn signal(&self) -> Vec<String> {
        let mut diagnostics = Vec::new();
        if let Err(error) = self.group.kill() {
            diagnostics.push(error.to_string());
        }
        if let HandleShape::Spawned { child } = &self.shape {
            let mut guard = child.lock();
            if let Some(child) = guard.as_mut() {
                match child.try_wait() {
                    Ok(Some(_)) => {}
                    _ => {
                        if let Err(error) = child.kill() {
                            if error.kind() != std::io::ErrorKind::NotFound {
                                diagnostics.push(error.to_string());
                            }
                        }
                    }
                }
            }
        }
        diagnostics
    }
}

/// One entry ordered by its absolute deadline, then by insertion sequence.
struct DeadlineEntry {
    deadline: Instant,
    sequence: u64,
    handle: Weak<HandleInner>,
}

impl PartialEq for DeadlineEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == CmpOrdering::Equal
    }
}

impl Eq for DeadlineEntry {}

impl PartialOrd for DeadlineEntry {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for DeadlineEntry {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        (self.deadline, self.sequence).cmp(&(other.deadline, other.sequence))
    }
}

impl DeadlineEntry {
    fn is_pending(&self) -> bool {
        self.handle
            .upgrade()
            .is_some_and(|handle| !handle.deadline_cancelled.load(Ordering::Acquire))
    }
}

#[derive(Default)]
struct DeadlineQueue {
    entries: BinaryHeap<Reverse<DeadlineEntry>>,
    next_sequence: u64,
    cancelled: usize,
    closed: bool,
}

#[derive(Default)]
struct DeadlineSignal {
    queue: Mutex<DeadlineQueue>,
    changed: Condvar,
}

/// One sleeping deadline thread shared by all attempts of an executor.
struct DeadlineWheel {
    signal: Arc<DeadlineSignal>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl DeadlineWheel {
    fn new() -> std::io::Result<Self> {
        let signal = Arc::new(DeadlineSignal::default());
        let worker_signal = Arc::clone(&signal);
        let thread = std::thread::Builder::new()
            .name("aios-worker-deadlines".to_owned())
            .spawn(move || worker_signal.run())?;
        Ok(Self {
            signal,
            thread: Some(thread),
        })
    }

    fn schedule(&self, handle: &Arc<HandleInner>, deadline: Instant) {
        let mut queue = self.signal.queue.lock();
        let sequence = queue.next_sequence;
        queue.next_sequence = queue.next_sequence.wrapping_add(1);
        queue.entries.push(Reverse(DeadlineEntry {
            deadline,
            sequence,
            handle: Arc::downgrade(handle),
        }));
        self.signal.changed.notify_one();
    }

    fn cancel(&self, handle: &HandleInner) {
        {
            let _signal = handle.deadline_signal.lock();
            if handle.deadline_cancelled.swap(true, Ordering::AcqRel) {
                return;
            }
        }
        let mut queue = self.signal.queue.lock();
        queue.cancelled += 1;
        if queue.cancelled >= 64 && queue.cancelled >= queue.entries.len() / 2 {
            queue.entries.retain(|Reverse(entry)| entry.is_pending());
            queue.cancelled = 0;
        }
        self.signal.changed.notify_one();
    }
}

impl Drop for DeadlineWheel {
    fn drop(&mut self) {
        {
            let mut queue = self.signal.queue.lock();
            queue.closed = true;
            self.signal.changed.notify_one();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl DeadlineSignal {
    fn run(&self) {
        let mut queue = self.queue.lock();
        while !queue.closed {
            let Some(Reverse(first)) = queue.entries.peek() else {
                self.changed.wait(&mut queue);
                continue;
            };
            if !first.is_pending() {
                queue.entries.pop();
                queue.cancelled = queue.cancelled.saturating_sub(1);
                continue;
            }
            let delay = first.deadline.saturating_duration_since(Instant::now());
            if !delay.is_zero() {
                self.changed.wait_for(&mut queue, delay);
                continue;
            }
            let entry = queue.entries.pop();
            drop(queue);
            if let Some(handle) = entry.and_then(|Reverse(entry)| entry.handle.upgrade()) {
                let _signal = handle.deadline_signal.lock();
                if !handle.deadline_cancelled.load(Ordering::Acquire) {
                    handle.expired.store(true, Ordering::SeqCst);
                    tracing::warn!(
                        pid = handle.pid,
                        "worker deadline exceeded; killing attempt tree"
                    );
                    let _ = handle.signal();
                }
            }
            queue = self.queue.lock();
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct Templates {
    probe: Option<Controller>,
    zip: Option<Controller>,
    judge: Option<Controller>,
}

#[cfg(target_os = "linux")]
impl Templates {
    fn iter(&self) -> impl Iterator<Item = &Controller> {
        [&self.probe, &self.zip, &self.judge].into_iter().flatten()
    }
    fn close(&self) {
        for controller in self.iter() {
            controller.close();
        }
    }
}

/// A launched attempt backed by a native attempt group.
pub struct NativeExecutor {
    manager: Arc<CgroupManager>,
    config: ExecutorConfig,
    deadlines: DeadlineWheel,
    retain_attempt_dirs: bool,
    sandbox_policy: Option<aios_proto::SandboxPolicy>,
    stats: Mutex<ExecutorStats>,
    python_fixture_only: bool,
    #[cfg(target_os = "linux")]
    oneshot_zygote: Templates,
}

impl std::fmt::Debug for NativeExecutor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NativeExecutor")
            .field("root", &self.manager.root())
            .field("mode", &self.manager.mode())
            .field("config", &self.config)
            .finish()
    }
}

impl Drop for NativeExecutor {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        self.oneshot_zygote.close();
    }
}

impl NativeExecutor {
    /// Build the native executor.
    ///
    /// * `cgroup_root = Some(root)` — strict Linux delegation: the prefixed
    ///   `/sys/fs/cgroup` root, `subtree_control`, `cgroup.kill` and the
    ///   absence of residual children are validated by [`CgroupManager`]. On a
    ///   non-Linux host this is rejected outright (fail-closed) so the Python
    ///   facade can raise `RuntimeError` exactly like `Executor(cgroup_root=...)`.
    /// * `cgroup_root = None` — best available isolation (Windows Job Object,
    ///   Linux process group).
    ///
    /// # Errors
    /// Returns [`ExecutorError::DelegationInvalid`] for an unusable explicit
    /// cgroup root and [`ExecutorError::Cgroup`] for platform failures.
    pub fn new(config: ExecutorConfig) -> Result<Self, ExecutorError> {
        Self::with_python_fixture(config, false)
    }

    pub(crate) fn with_python_fixture(
        config: ExecutorConfig,
        python_fixture_only: bool,
    ) -> Result<Self, ExecutorError> {
        let manager = match config.cgroup_root.as_ref() {
            Some(root) => {
                if !cfg!(target_os = "linux") {
                    return Err(ExecutorError::DelegationInvalid(format!(
                        "严格模式需要 /sys/fs/cgroup 下的 Linux 委派子树（当前平台 {}）",
                        std::env::consts::OS
                    )));
                }
                let resolved = std::fs::canonicalize(root).unwrap_or_else(|_| root.clone());
                CgroupManager::new_with_policy(Some(resolved), true, OrphanPolicy::ReapAiosOrphans)?
            }
            None => CgroupManager::new(None, false)?,
        };
        let backend = if config.backend.is_empty() {
            "python".to_owned()
        } else {
            config.backend.clone()
        };
        #[cfg(target_os = "linux")]
        let oneshot_zygote = if let Some(paths) = &config.oneshot_zygote {
            let root = manager.root().ok_or_else(|| {
                ExecutorError::DelegationInvalid(
                    "experimental one-shot zygote requires a delegated cgroup root".to_owned(),
                )
            })?;
            let start = |role| {
                Controller::start_oneshot(
                    &config.worker_binary,
                    root,
                    crate::zygote::PythonPaths {
                        library: &paths.library,
                        executable: &paths.executable,
                        project: &paths.project,
                    },
                    &backend,
                    &config.env_path,
                    role,
                )
            };
            Templates {
                probe: (!paths.judge && !paths.zip)
                    .then(|| start(None))
                    .transpose()?,
                zip: paths
                    .zip
                    .then(|| start(Some(OneShotProfile::Zip)))
                    .transpose()?,
                judge: paths
                    .judge
                    .then(|| start(Some(OneShotProfile::Judge)))
                    .transpose()?,
            }
        } else {
            Templates::default()
        };
        #[cfg(not(target_os = "linux"))]
        if config.oneshot_zygote.is_some() {
            return Err(ExecutorError::DelegationInvalid(
                "experimental one-shot zygote requires Linux".to_owned(),
            ));
        }
        Ok(Self {
            manager: Arc::new(manager),
            config,
            python_fixture_only,
            deadlines: DeadlineWheel::new()?,
            retain_attempt_dirs: false,
            sandbox_policy: None,
            #[cfg(target_os = "linux")]
            oneshot_zygote,
            stats: Mutex::new(ExecutorStats {
                backend,
                ..ExecutorStats::default()
            }),
        })
    }

    /// Keep the completed attempt's result and worker log on disk.
    #[must_use]
    pub fn with_retained_attempt_dirs(mut self, retain: bool) -> Self {
        self.retain_attempt_dirs = retain;
        self
    }

    /// Override the worker's default OS sandbox policy.
    #[must_use]
    pub fn with_sandbox_policy(mut self, policy: aios_proto::SandboxPolicy) -> Self {
        self.sandbox_policy = Some(policy);
        self
    }

    /// The delegated cgroup root, when one was configured.
    #[must_use]
    pub fn root(&self) -> Option<&Path> {
        self.manager.root()
    }

    /// Share the manager with admission control and resident workers so both
    /// paths observe the same real agent cgroup.
    pub fn cgroup_manager(&self) -> Arc<CgroupManager> {
        Arc::clone(&self.manager)
    }

    /// The isolation mode provided by the underlying platform manager.
    #[must_use]
    pub fn mode(&self) -> IsolationMode {
        self.manager.mode()
    }

    /// Paths of the agent-level groups currently known to the manager.
    #[must_use]
    pub fn agent_roots(&self) -> Vec<String> {
        self.manager
            .agent_roots()
            .iter()
            .map(|path| path.display().to_string())
            .collect()
    }

    /// Immutable launch configuration.
    #[must_use]
    pub fn config(&self) -> &ExecutorConfig {
        &self.config
    }

    /// Launch/cleanup counters as a JSON object with the same keys as the
    /// Python `Executor.stats` dictionary.
    #[must_use]
    pub fn stats(&self) -> Value {
        let stats = self.stats.lock();
        serde_json::json!({
            "backend": stats.backend,
            "launches": stats.launches,
            "preloader_startup_seconds": stats.preloader_startup_seconds,
            "launch_seconds": stats.launch_seconds,
        })
    }

    /// Launch one isolated attempt.
    ///
    /// Order of operations (identical to `executor.py::launch`):
    /// create directory → private ticket → attempt group with limits → spawn
    /// with allow-listed env and `worker.log` redirection → grouping check →
    /// Go-gate `'G'` → deadline timer.
    ///
    /// # Errors
    /// Returns [`ExecutorError`] when the ticket is too large, the attempt
    /// group cannot be created, the child cannot be spawned/grouped, or the
    /// Go-gate cannot be written. A partially created attempt is always cleaned
    /// up before returning.
    pub fn launch(
        &self,
        request: LaunchRequest,
        limits: ResourceLimits,
    ) -> Result<Arc<LaunchHandle>, ExecutorError> {
        self.launch_inner(request, limits, None, true)
    }

    /// Experimental test entry point. It may defer opening the Go gate or use a
    /// bounded test probe; production callers must continue to use `launch`.
    #[cfg(target_os = "linux")]
    pub fn launch_experimental(
        &self,
        request: LaunchRequest,
        limits: ResourceLimits,
        probe: Option<oneshot::OneShotProbe>,
        open_gate: bool,
    ) -> Result<Arc<LaunchHandle>, ExecutorError> {
        self.launch_inner(request, limits, probe, open_gate)
    }

    fn launch_inner(
        &self,
        request: LaunchRequest,
        limits: ResourceLimits,
        _probe: Option<oneshot::OneShotProbe>,
        open_gate: bool,
    ) -> Result<Arc<LaunchHandle>, ExecutorError> {
        let started = Instant::now();
        let delay = if request.timeout.is_finite() && request.timeout > 0.0 {
            Duration::try_from_secs_f64(request.timeout)
                .map_err(|error| ExecutorError::InvalidRequest(error.to_string()))?
        } else {
            Duration::ZERO
        };
        let deadline = started
            .checked_add(delay)
            .ok_or_else(|| ExecutorError::InvalidRequest("deadline is out of range".to_owned()))?;
        limits
            .validate()
            .map_err(|error| ExecutorError::InvalidRequest(error.to_string()))?;

        let directory = request.directory.clone();
        std::fs::create_dir_all(&directory)?;
        let payload_path = directory.join(PAYLOAD_FILE);
        let result_path = directory.join(RESULT_FILE);
        let log_path = directory.join(LOG_FILE);
        // Python truncates `worker.log` before spawning; do the same so a reused
        // attempt directory never leaks a previous run's tail.
        File::create(&log_path)?;

        let payload_bytes = encode_ticket_payload(&request)?;
        write_private_file(&payload_path, &payload_bytes)?;

        let group = match self
            .manager
            .create_attempt(&request.agent, &request.id, limits)
        {
            Ok(group) => group,
            Err(error) => {
                let _ = std::fs::remove_file(&payload_path);
                return Err(error.into());
            }
        };
        let enforcement = group.mode().enforcement();
        let spec = match self.spawn_spec(&request, &payload_path, &result_path, &log_path) {
            Ok(spec) => spec,
            Err(error) => {
                let _ = group.remove();
                let _ = std::fs::remove_file(&payload_path);
                return Err(error);
            }
        };
        let spawn_started = Instant::now();
        #[cfg(target_os = "linux")]
        let mut zygote: Option<(Controller, u64)> = None;
        let spawned = {
            #[cfg(target_os = "linux")]
            {
                // Select by the actual cold launch contract. A custom policy
                // must never disappear just because a template is available.
                let env = |key: &str| {
                    spec.env
                        .get(std::ffi::OsStr::new(key))
                        .and_then(|value| value.to_str())
                };
                let templates = &self.oneshot_zygote;
                let project = &self.config.project_root;
                let launch = match request.operation {
                    _ if self.sandbox_policy.is_some() => None,
                    Operation::MathCalculate | Operation::TextStats => templates
                        .probe
                        .as_ref()
                        .map(|c| (c, OneShotProfile::Zip, project, None)),
                    Operation::ProjectTest | Operation::ProjectPatchCheck
                        if env("AIOS_BACKEND") == Some("python") =>
                    {
                        templates
                            .judge
                            .as_ref()
                            .map(|c| (c, OneShotProfile::Judge, project, None))
                    }
                    op if op.as_str() == OP_PROJECT_ZIP_VERIFY
                        && request.directory.is_absolute()
                        && env(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV) == Some("1") =>
                    {
                        templates.zip.as_ref().and_then(|c| {
                            let policy = serde_json::from_str::<aios_proto::SandboxPolicy>(env(
                                crate::SANDBOX_POLICY_ENV,
                            )?)
                            .ok()?;
                            Some((c, OneShotProfile::Zip, &request.directory, Some(policy)))
                        })
                    }
                    _ => None,
                };
                if let Some((controller, profile, cwd, policy)) = launch {
                    let (gate_rx, gate_tx) =
                        std::os::unix::net::UnixStream::pair().inspect_err(|_| {
                            let _ = group.remove();
                            let _ = std::fs::remove_file(&payload_path);
                        })?;
                    match controller.spawn_oneshot(
                        profile,
                        group.path(),
                        cwd,
                        &log_path,
                        &payload_path,
                        &result_path,
                        _probe,
                        policy.as_ref(),
                        &gate_rx,
                    ) {
                        Ok((pid, starttime)) => {
                            drop(gate_rx);
                            zygote = Some((controller.clone(), starttime));
                            SpawnedProcess {
                                pid,
                                child: None,
                                stdin: Some(SpawnedStdin::Socket(gate_tx)),
                                method: SpawnMethod::ZygoteOneShot,
                                fallback_errno: None,
                            }
                        }
                        Err(error) => {
                            drop(gate_rx);
                            drop(gate_tx);
                            tracing::warn!(
                                id = %request.id,
                                %error,
                                "one-shot zygote launch failed before the Go gate; verifying an empty attempt before cold fallback"
                            );
                            // A lost response can occur after fork. Never run a
                            // cold worker beside an unconfirmed zygote child.
                            group.kill()?;
                            group.wait_empty(CLEANUP_GRACE)?;
                            match group.spawn(&spec) {
                                Ok(spawned) => spawned,
                                Err(error) => {
                                    let _ = group.remove();
                                    let _ = std::fs::remove_file(&payload_path);
                                    return Err(error.into());
                                }
                            }
                        }
                    }
                } else {
                    match group.spawn(&spec) {
                        Ok(spawned) => spawned,
                        Err(error) => {
                            let _ = group.remove();
                            let _ = std::fs::remove_file(&payload_path);
                            return Err(error.into());
                        }
                    }
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = _probe;
                match group.spawn(&spec) {
                    Ok(spawned) => spawned,
                    Err(error) => {
                        let _ = group.remove();
                        let _ = std::fs::remove_file(&payload_path);
                        return Err(error.into());
                    }
                }
            }
        };

        let SpawnedProcess {
            pid,
            child,
            stdin,
            method,
            fallback_errno,
        } = spawned;
        if let Some(errno) = fallback_errno {
            tracing::warn!(
                id = %request.id,
                errno,
                "clone3(CLONE_INTO_CGROUP) failed; attempt fell back to cgroup.procs grouping"
            );
        }
        let gate = stdin;

        let inner = Arc::new(HandleInner {
            pid,
            payload_path,
            result_path,
            log_path,
            group,
            method,
            #[cfg(target_os = "linux")]
            shape: match zygote {
                Some((controller, starttime)) => HandleShape::Zygote {
                    controller,
                    starttime,
                },
                None => HandleShape::Spawned {
                    child: Mutex::new(child),
                },
            },
            #[cfg(not(target_os = "linux"))]
            shape: HandleShape::Spawned {
                child: Mutex::new(child),
            },
            gate: Mutex::new(gate),
            gate_opened: AtomicBool::new(false),
            exit_code: Mutex::new(None),
            expired: AtomicBool::new(false),
            reclaimed: AtomicBool::new(false),
            fallback_errno,
            deadline_cancelled: AtomicBool::new(false),
            deadline_signal: Mutex::new(()),
            cleanup_result: Mutex::new(None),
        });
        let handle = Arc::new(LaunchHandle {
            id: request.id.clone(),
            agent: request.agent.clone(),
            pid,
            spawn_us: spawn_started.elapsed().as_micros() as u64,
            directory,
            group_label: inner.group.label(),
            enforcement,
            inner: Arc::clone(&inner),
        });

        // Register before opening the Go-gate so launch time counts toward
        // the same absolute deadline as execution.
        self.deadlines.schedule(&inner, deadline);

        if open_gate {
            if let Err(error) = self.open_gate_experimental(&handle) {
                if !inner.expired.load(Ordering::SeqCst) {
                    let _ = self.cleanup(&handle);
                    return Err(error);
                }
            }
        }

        {
            let mut stats = self.stats.lock();
            stats.launches += 1;
            stats.launch_seconds += started.elapsed().as_secs_f64();
        }
        Ok(handle)
    }

    /// Release a deferred experimental launch's Go gate. Idempotent.
    ///
    /// This is intentionally separate from `launch`; production callers keep
    /// using `launch`, which opens the gate before returning.
    pub fn open_gate_experimental(&self, handle: &Arc<LaunchHandle>) -> Result<(), ExecutorError> {
        let inner = &handle.inner;
        if inner.gate_opened.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut slot = inner.gate.lock();
        if inner.gate_opened.load(Ordering::SeqCst) {
            return Ok(());
        }
        let Some(mut gate) = slot.take() else {
            return Err(ExecutorError::LaunchFailed(
                "worker Go-gate is unavailable".to_owned(),
            ));
        };
        let result = gate.write_all(b"G").and_then(|()| gate.flush());
        drop(gate);
        match result {
            Ok(()) => {
                inner.gate_opened.store(true, Ordering::SeqCst);
                Ok(())
            }
            Err(_) if inner.expired.load(Ordering::SeqCst) => Ok(()),
            Err(error) => Err(ExecutorError::Io(error)),
        }
    }

    /// Close a deferred experimental launch's gate without sending `G`.
    pub fn close_gate_experimental(&self, handle: &Arc<LaunchHandle>) {
        let mut slot = handle.inner.gate.lock();
        let _ = slot.take();
    }

    /// Block until the worker exits or `timeout` elapses.
    ///
    /// # Errors
    /// Returns [`ExecutorError::WaitTimeout`] when the process is still running
    /// after `timeout` (Python raises `subprocess.TimeoutExpired`).
    pub fn wait(
        &self,
        handle: &Arc<LaunchHandle>,
        timeout: Duration,
    ) -> Result<i32, ExecutorError> {
        handle
            .inner
            .wait_for_exit(Some(timeout))
            .ok_or(ExecutorError::WaitTimeout)
    }

    /// Block until the worker exits (Python `Popen.wait(timeout=None)`).
    ///
    /// # Errors
    /// Only reclamation errors are returned; the call itself never times out.
    pub fn wait_forever(&self, handle: &Arc<LaunchHandle>) -> Result<i32, ExecutorError> {
        handle
            .inner
            .wait_for_exit(None)
            .ok_or(ExecutorError::WaitTimeout)
    }

    /// Whether the deadline timer already fired for this attempt.
    #[must_use]
    pub fn expired(&self, handle: &Arc<LaunchHandle>) -> bool {
        handle.inner.expired.load(Ordering::SeqCst)
    }

    /// Non-blocking exit-code probe (`Popen.poll()`).
    #[must_use]
    pub fn poll(&self, handle: &Arc<LaunchHandle>) -> Option<i32> {
        handle.inner.try_reap()
    }

    /// Root pid of the attempt.
    #[must_use]
    pub fn pid(&self, handle: &Arc<LaunchHandle>) -> u32 {
        handle.pid
    }

    /// Kill the attempt tree. Best effort only; cleanup performs the verified
    /// reclamation and reports failures.
    pub fn kill(&self, handle: &Arc<LaunchHandle>) {
        let diagnostics = handle.inner.signal();
        if !diagnostics.is_empty() {
            tracing::warn!(id = %handle.id, diagnostics = ?diagnostics, "best-effort kill reported diagnostics");
        }
    }

    /// Verify and reclaim one attempt. Idempotent: the first successful report
    /// or terminal `CleanupUnconfirmed` outcome is cached and returned again.
    ///
    /// # Errors
    /// Returns [`ExecutorError::CleanupFailed`] (message prefixed
    /// `CLEANUP_FAILED: `) when the child cannot be reaped, the attempt group
    /// stays populated or the group cannot be removed.
    pub fn cleanup(&self, handle: &Arc<LaunchHandle>) -> Result<CleanupReport, ExecutorError> {
        let inner = &handle.inner;
        let mut cached = inner.cleanup_result.lock();
        if let Some(outcome) = cached.as_ref() {
            return match outcome {
                CleanupOutcome::Completed(report) => Ok(report.clone()),
                CleanupOutcome::Unconfirmed(message) => {
                    Err(ExecutorError::CleanupUnconfirmed(message.clone()))
                }
            };
        }

        self.deadlines.cancel(inner);
        let mut diagnostics = Vec::new();
        let mut usage = ResourceUsage::new();
        let mut failure: Option<String> = None;
        let mut unconfirmed = false;
        let mut child_exited = inner.exit_code.lock().is_some();

        if !inner.reclaimed.load(Ordering::SeqCst) {
            diagnostics.extend(inner.signal());
            if inner.wait_for_exit(Some(CLEANUP_GRACE)).is_some() {
                child_exited = true;
            } else if inner.exited_but_unconfirmed() {
                child_exited = true;
                unconfirmed = true;
                failure = Some("zygote exit code is unavailable".to_owned());
            } else if inner.exit_code.lock().is_some() {
                child_exited = true;
            } else {
                failure = Some("worker process did not exit within 5s".to_owned());
            }
            if failure.is_none() || unconfirmed {
                match inner.group.remove() {
                    Ok(captured_usage) => {
                        usage = captured_usage;
                        inner.reclaimed.store(true, Ordering::SeqCst);
                    }
                    Err(error) => {
                        // A failed remove is retryable cleanup failure, not a
                        // terminal unconfirmed exit. Do not cache it as such.
                        unconfirmed = false;
                        failure = Some(error.to_string());
                    }
                }
            }
        }

        if !child_exited {
            // The worker log is written directly by the child (dup2), so a live
            // child still holds it; the tail below is simply partial.
            tracing::warn!(id = %handle.id, "reading worker log while the attempt may still be alive");
        }

        // Python deletes the ticket inside the `finally` block, so it happens
        // even when reclamation failed. The next cleanup retries the reclaim.
        if let Err(error) = std::fs::remove_file(&inner.payload_path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                diagnostics.push(format!("临时payload清理失败: {error}"));
            }
        }

        let mut log_tail = match read_log_tail(&inner.log_path) {
            Ok(text) => text,
            Err(error) => {
                diagnostics.push(format!("日志不可读（进程已回收）: {error}"));
                String::new()
            }
        };
        if let Some(message) = failure {
            if unconfirmed {
                *cached = Some(CleanupOutcome::Unconfirmed(message.clone()));
                return Err(ExecutorError::CleanupUnconfirmed(message));
            }
            return Err(ExecutorError::CleanupFailed(message));
        }

        if !self.retain_attempt_dirs {
            for file in [&inner.result_path, &inner.log_path] {
                if let Err(error) = std::fs::remove_file(file) {
                    if error.kind() != std::io::ErrorKind::NotFound {
                        diagnostics.push(format!("could not remove {}: {error}", file.display()));
                    }
                }
            }
            // Only remove the launch's empty attempt directory. Preserve
            // unrelated caller-owned contents and never traverse subtrees.
            if handle
                .directory
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("attempt-"))
            {
                if let Err(error) = std::fs::remove_dir(&handle.directory) {
                    if error.kind() != std::io::ErrorKind::NotFound {
                        diagnostics.push(format!(
                            "could not remove {}: {error}",
                            handle.directory.display()
                        ));
                    }
                }
            }
        }
        if !diagnostics.is_empty() {
            log_tail.push('\n');
            log_tail.push_str(&diagnostics.join("\n"));
        }

        let exit_code = inner.exit_code.lock().ok_or_else(|| {
            ExecutorError::CleanupFailed("worker exit code was not recorded".to_owned())
        })?;
        let report = CleanupReport {
            exit_code,
            log_tail,
            usage,
            method: inner.method,
        };
        *cached = Some(CleanupOutcome::Completed(report.clone()));
        Ok(report)
    }

    /// Read and validate the worker outcome document written by the worker.
    ///
    /// # Errors
    /// Returns [`ExecutorError::InvalidResult`] for a missing/invalid document,
    /// [`ExecutorError::ResultTooLarge`] above [`RESULT_MAX_BYTES`] and
    /// [`ExecutorError::ResultIdentityMismatch`] when the document belongs to
    /// another attempt.
    pub fn read_outcome(&self, handle: &Arc<LaunchHandle>) -> Result<WorkerOutcome, ExecutorError> {
        self.read_profiled_outcome(handle)
            .map(|(outcome, _)| outcome)
    }

    pub fn read_profiled_outcome(
        &self,
        handle: &Arc<LaunchHandle>,
    ) -> Result<(WorkerOutcome, Option<Value>), ExecutorError> {
        let path = &handle.inner.result_path;
        let file = std::fs::File::open(path).map_err(|_| ExecutorError::InvalidResult)?;
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut file.take(RESULT_MAX_BYTES as u64 + 1), &mut bytes)
            .map_err(|_| ExecutorError::InvalidResult)?;
        if bytes.len() > RESULT_MAX_BYTES {
            return Err(ExecutorError::ResultTooLarge {
                limit: RESULT_MAX_BYTES,
            });
        }
        let mut document: Value =
            serde_json::from_slice(&bytes).map_err(|_| ExecutorError::InvalidResult)?;
        let evaluator_timing = document
            .as_object_mut()
            .and_then(|fields| fields.remove("evaluator_timing"));
        let outcome: WorkerOutcome =
            serde_json::from_value(document).map_err(|_| ExecutorError::InvalidResult)?;
        if outcome.task_id() != handle.id {
            return Err(ExecutorError::ResultIdentityMismatch);
        }
        Ok((outcome, evaluator_timing))
    }

    /// Read the operation result from the worker document.
    ///
    /// This is the native counterpart of
    /// `json.loads(result.json)['result']` in `process_service.py`, with the
    /// identity and size checks the Rust side owns.
    ///
    /// # Errors
    /// Propagates [`ExecutorError::InvalidResult`] / identity / size failures
    /// and returns [`ExecutorError::WorkerFailure`] for a worker error document.
    pub fn read_result(&self, handle: &Arc<LaunchHandle>) -> Result<Value, ExecutorError> {
        match self.read_outcome(handle)? {
            WorkerOutcome::Success { result, .. } => Ok(result),
            WorkerOutcome::Failure { error, .. } => Err(ExecutorError::WorkerFailure(error)),
        }
    }

    /// Close the platform manager (drops agent groups and validates the
    /// delegated root has no residual children on Linux).
    ///
    /// # Errors
    /// Propagates [`CgroupError`] when residual state could not be reclaimed.
    pub fn close(&self) -> Result<(), ExecutorError> {
        #[cfg(target_os = "linux")]
        self.oneshot_zygote.close();
        self.manager.close()?;
        Ok(())
    }

    /// PID of the experimental zygote, for fault-injection tests only.
    #[cfg(target_os = "linux")]
    pub fn oneshot_zygote_pid(&self) -> Option<u32> {
        self.oneshot_zygote.iter().find_map(Controller::pid)
    }

    /// Stop only the experimental zygote so the next launch exercises the
    /// pre-gate cold fallback. The cgroup manager remains usable.
    #[cfg(target_os = "linux")]
    pub fn stop_oneshot_zygote_experimental(&self) {
        self.oneshot_zygote.close();
    }

    /// Build the spawn specification for one request.
    ///
    /// Native operations run the compiled `aios-worker --once` binary; the two
    /// Python-delegated operations run the embedded [`PYTHON_RUNNER_SOURCE`]
    /// directly, so no `aios.tool.worker` hop is involved.
    fn spawn_spec(
        &self,
        request: &LaunchRequest,
        payload_path: &Path,
        result_path: &Path,
        log_path: &Path,
    ) -> Result<SpawnSpec, ExecutorError> {
        let mut environment: BTreeMap<OsString, OsString> = BTreeMap::new();
        // Allow-list only: the worker never inherits provider keys, proxy
        // settings or SSH agent sockets from the coordinator.
        environment.insert(
            OsString::from("PATH"),
            OsString::from(self.config.env_path.clone()),
        );
        environment.insert(OsString::from("LANG"), OsString::from("C.UTF-8"));
        environment.insert(
            OsString::from("PYTHONDONTWRITEBYTECODE"),
            OsString::from("1"),
        );
        let backend = if self.python_fixture_only && !request.operation.is_native() {
            // The delegated AST and unittest evaluator is usable with a
            // standard interpreter even when no PyO3 extension is installed.
            "python".to_owned()
        } else {
            self.stats.lock().backend.clone()
        };
        environment.insert(OsString::from("AIOS_BACKEND"), OsString::from(backend));
        if cfg!(windows) {
            // Winsock name resolution needs SystemRoot even for loopback RPC.
            if let Some(system_root) = std::env::var_os("SystemRoot") {
                environment.insert(OsString::from("SystemRoot"), system_root);
            }
        }

        let verify_zip = request.operation.as_str() == OP_PROJECT_ZIP_VERIFY;
        if let Some(policy) = self.sandbox_for(request, verify_zip)? {
            if verify_zip
                && self.manager.root().is_some()
                && policy.landlock.enabled
                && policy.landlock.strict
                && std::env::var_os(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref()
                    == Some(std::ffi::OsStr::new("1"))
            {
                environment.insert(
                    OsString::from(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV),
                    OsString::from("1"),
                );
            }
            let document = serde_json::to_string(&policy)
                .map_err(|error| ExecutorError::InvalidRequest(error.to_string()))?;
            environment.insert(OsString::from(crate::SANDBOX_POLICY_ENV), document.into());
        }
        if verify_zip {
            environment.insert(
                OsString::from(crate::project_zip::PYTHON_ENV),
                self.config.python.as_os_str().to_owned(),
            );
        }
        let (program, args) = if request.operation.is_native() || verify_zip {
            let args = vec![
                OsString::from("--once"),
                OsString::from("--ticket"),
                payload_path.as_os_str().to_owned(),
                OsString::from("--result"),
                result_path.as_os_str().to_owned(),
                OsString::from("--workspace"),
                request.directory.as_os_str().to_owned(),
            ];
            (self.config.worker_binary.clone(), args)
        } else {
            // Only the fixed ablation token may cross the worker boundary,
            // never arbitrary contents of the coordinator's environment.
            if std::env::var("AIOS_NN_DISABLE")
                .is_ok_and(|v| v.split(',').any(|s| s.trim() == "B5"))
            {
                environment.insert(OsString::from("AIOS_NN_DISABLE"), OsString::from("B5"));
            }
            let mut args = Vec::new();
            if self.python_fixture_only {
                // The standalone judge uses only the standard library and checkout modules.
                // Skip site initialization without dropping PYTHONPATH or the cgroup Go-gate.
                args.push(OsString::from("-S"));
            }
            args.extend([
                OsString::from("-B"),
                OsString::from("-X"),
                OsString::from("utf8"),
                OsString::from("-c"),
                OsString::from(PYTHON_RUNNER_SOURCE),
                result_path.as_os_str().to_owned(),
                payload_path.as_os_str().to_owned(),
            ]);
            (self.config.python.clone(), args)
        };

        Ok(SpawnSpec {
            program,
            args,
            env: environment,
            cwd: Some(self.config.project_root.clone()),
            stdin_pipe: true,
            pdeathsig: false,
            // Python merges stderr into the same log file descriptor; the cgroup
            // layer opens both with O_APPEND (and shares one handle when the
            // paths are equal), so no pump thread is needed here.
            stdout_log: Some(log_path.to_path_buf()),
            stderr_log: Some(log_path.to_path_buf()),
        })
    }

    fn sandbox_for(
        &self,
        request: &LaunchRequest,
        verify_zip: bool,
    ) -> Result<Option<aios_proto::SandboxPolicy>, ExecutorError> {
        if let Some(policy) = &self.sandbox_policy {
            return Ok(Some(policy.clone()));
        }
        if verify_zip && self.manager.root().is_none() {
            return Ok(None);
        }
        if !cfg!(target_os = "linux") && !verify_zip {
            return Ok(None);
        }
        // Apply workspace-scoped Landlock + strict seccomp/capability policy by
        // default across Linux worker paths (strict Landlock on ZIP verification;
        // fail-closed seccomp/rlimit fallback when kernel lacks Landlock).
        let is_web_fetch = request.operation == Operation::WebFetch;
        let mut policy = aios_proto::SandboxPolicy {
            no_new_privs: true,
            rlimits: aios_proto::RlimitPolicy {
                core_bytes: Some(0),
                nofile: Some(128),
                fsize_bytes: Some(64 * 1024 * 1024),
                ..Default::default()
            },
            landlock: aios_proto::LandlockPolicy {
                enabled: true,
                strict: verify_zip,
                allow_net_connect_ports: if is_web_fetch { vec![80, 443] } else { Vec::new() },
                ..Default::default()
            },
            namespaces: aios_proto::NamespacePolicy {
                strict: !is_web_fetch,
                ..Default::default()
            },
        };
        let workspace = if verify_zip {
            request.directory.canonicalize()?
        } else {
            request
                .directory
                .canonicalize()
                .unwrap_or_else(|_| request.directory.clone())
        };
        let interpreter = if verify_zip {
            self.config.python.canonicalize()?
        } else {
            self.config
                .python
                .canonicalize()
                .unwrap_or_else(|_| self.config.python.clone())
        };
        if workspace.exists() {
            policy
                .landlock
                .read_write_paths
                .push(workspace.display().to_string());
        }
        if Path::new("/dev/null").exists() {
            policy
                .landlock
                .read_write_paths
                .push("/dev/null".to_owned());
        }
        if Path::new("/dev/urandom").exists() {
            policy
                .landlock
                .read_only_paths
                .push("/dev/urandom".to_owned());
        }
        for path in ["/usr", "/lib", "/lib64"] {
            if Path::new(path).is_dir() {
                policy.landlock.exec_paths.push(path.to_owned());
            }
        }
        if Path::new("/etc/ld.so.cache").is_file() {
            policy
                .landlock
                .read_only_paths
                .push("/etc/ld.so.cache".to_owned());
        }
        if !verify_zip {
            if let Ok(proj) = self.config.project_root.canonicalize() {
                let text = proj.display().to_string();
                if !policy.landlock.read_only_paths.contains(&text) {
                    policy.landlock.read_only_paths.push(text);
                }
            }
            if let Some(worker_dir) = self.config.worker_binary.parent() {
                if worker_dir.is_dir() {
                    let text = worker_dir.display().to_string();
                    if !policy.landlock.exec_paths.contains(&text) {
                        policy.landlock.exec_paths.push(text);
                    }
                }
            }
        }
        if let Some(prefix) = interpreter.parent().and_then(Path::parent) {
            if prefix == Path::new("/") {
                if verify_zip {
                    return Err(ExecutorError::InvalidRequest(
                        "delivery verification python prefix cannot be filesystem root".to_owned(),
                    ));
                }
            } else {
                let text = prefix.display().to_string();
                if !policy.landlock.exec_paths.contains(&text) {
                    policy.landlock.exec_paths.push(text);
                }
            }
        }
        if let Some(prefix) = self.config.python.parent().and_then(Path::parent) {
            if prefix == Path::new("/") {
                if verify_zip {
                    return Err(ExecutorError::InvalidRequest(
                        "delivery verification python prefix cannot be filesystem root".to_owned(),
                    ));
                }
            } else if prefix.is_dir() {
                let text = prefix.display().to_string();
                if !policy.landlock.exec_paths.contains(&text)
                    && !policy.landlock.read_only_paths.contains(&text)
                {
                    policy.landlock.read_only_paths.push(text);
                }
            }
        }
        Ok(Some(policy))
    }
}

/// Encode the private ticket document written next to the attempt directory.
///
/// The ticket is exactly the launch payload with `_workspace` appended, matching
/// `{**payload, '_workspace': str(directory)}` in `executor.py`.
///
/// # Errors
/// Returns [`ExecutorError::PayloadTooLarge`] above
/// [`TICKET_FILE_MAX_BYTES`] and [`ExecutorError::Json`] on serialisation errors.
pub fn encode_ticket_payload(request: &LaunchRequest) -> Result<Vec<u8>, ExecutorError> {
    let mut document = serde_json::Map::new();
    document.insert("id".to_owned(), Value::String(request.id.clone()));
    document.insert("agent".to_owned(), Value::String(request.agent.clone()));
    document.insert(
        "operation".to_owned(),
        Value::String(request.operation.as_str().to_owned()),
    );
    document.insert("parameters".to_owned(), request.parameters.clone());
    document.insert(
        "timeout".to_owned(),
        serde_json::Number::from_f64(request.timeout)
            .map(Value::Number)
            .unwrap_or_else(|| serde_json::json!(10.0)),
    );
    document.insert(
        "_workspace".to_owned(),
        Value::String(request.directory.display().to_string()),
    );
    let encoded = serde_json::to_vec(&Value::Object(document))?;
    if encoded.len() > TICKET_FILE_MAX_BYTES {
        return Err(ExecutorError::PayloadTooLarge);
    }
    Ok(encoded)
}

/// Decode a resource-limit dictionary coming from the Python facade.
///
/// Missing keys keep the [`ResourceLimits::default`] value, matching
/// `ProcessService.run`'s `limits.update(resources or {})`.
#[must_use]
pub fn limits_from_payload(value: &Value) -> ResourceLimits {
    let mut limits = ResourceLimits::default();
    if let Some(object) = value.as_object() {
        if let Some(cpu) = object.get("cpu_milli").and_then(Value::as_u64) {
            limits.cpu_milli = u32::try_from(cpu).unwrap_or(limits.cpu_milli);
        }
        if let Some(memory) = object.get("memory_bytes").and_then(Value::as_u64) {
            limits.memory_bytes = memory;
        }
        if let Some(pids) = object.get("pids").and_then(Value::as_u64) {
            limits.pids = u32::try_from(pids).unwrap_or(limits.pids);
        }
    }
    limits
}

/// Write a private `0o600` ticket with `O_EXCL` semantics (never overwrite).
fn write_private_file(path: &Path, bytes: &[u8]) -> Result<(), ExecutorError> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.flush()?;
    Ok(())
}

/// Read at most [`LOG_TAIL_BYTES`] from the end of `worker.log`.
fn read_log_tail(path: &Path) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let length = file.metadata()?.len();
    let offset = length.saturating_sub(LOG_TAIL_BYTES as u64);
    if offset > 0 {
        file.seek(SeekFrom::Start(offset))?;
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// Python `Popen.returncode` semantics: the code, or `-signal` on POSIX.
fn exit_code_of(status: &ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        -status.signal().unwrap_or(0)
    }
    #[cfg(not(unix))]
    {
        -1
    }
}

/// Whether a launch would be routed through the compiled native worker binary.
///
/// Exposed for tests and for the process service so routing decisions can be
/// asserted without duplicating the [`Operation::is_native`] logic.
#[must_use]
pub fn uses_native_worker(operation: Operation) -> bool {
    operation.is_native()
}

/// Validate that a ticket document has the shape the Python worker expects.
///
/// The one-shot worker parses its private ticket itself; this helper exists so
/// the executor tests (and the `aios-py` facade) can prove the document is a
/// valid [`Ticket`] before launching.
///
/// # Errors
/// Propagates [`aios_proto::ProtocolError`] from [`Ticket::validate`].
pub fn validate_ticket_document(bytes: &[u8]) -> Result<Ticket, ExecutorError> {
    let ticket: Ticket = serde_json::from_slice(bytes)?;
    ticket
        .validate()
        .map_err(|error| ExecutorError::InvalidRequest(error.to_string()))?;
    Ok(ticket)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> LaunchRequest {
        LaunchRequest {
            id: "0123456789abcdef".to_owned(),
            agent: "agent_x".to_owned(),
            operation: Operation::MathCalculate,
            parameters: serde_json::json!({"expression": "6*7"}),
            timeout: 5.0,
            directory: PathBuf::from("/tmp/attempts/0123456789abcdef/attempt-1"),
        }
    }

    #[test]
    fn ticket_document_is_payload_plus_workspace() {
        let encoded = encode_ticket_payload(&request()).expect("encode");
        let document: Value = serde_json::from_slice(&encoded).expect("json");
        assert_eq!(document["id"], "0123456789abcdef");
        assert_eq!(document["agent"], "agent_x");
        assert_eq!(document["operation"], "math.calculate");
        assert_eq!(document["parameters"]["expression"], "6*7");
        assert_eq!(document["timeout"], 5.0);
        assert_eq!(
            document["_workspace"],
            "/tmp/attempts/0123456789abcdef/attempt-1"
        );
    }

    #[test]
    fn ticket_document_is_a_valid_worker_ticket() {
        let encoded = encode_ticket_payload(&request()).expect("encode");
        let ticket = validate_ticket_document(&encoded).expect("valid ticket");
        assert_eq!(ticket.operation, Operation::MathCalculate);
        assert_eq!(ticket.id, "0123456789abcdef");
    }

    #[test]
    fn oversized_payload_is_rejected_before_writing() {
        let mut oversized = request();
        oversized.parameters = Value::String("x".repeat(TICKET_FILE_MAX_BYTES));
        assert!(matches!(
            encode_ticket_payload(&oversized),
            Err(ExecutorError::PayloadTooLarge)
        ));
    }

    #[test]
    fn cleanup_failure_display_keeps_python_prefix() {
        let error = ExecutorError::CleanupFailed("cgroup still populated".to_owned());
        assert_eq!(error.to_string(), "CLEANUP_FAILED: cgroup still populated");
    }

    #[test]
    fn limits_from_payload_keeps_defaults_for_missing_keys() {
        let limits = limits_from_payload(&serde_json::json!({"cpu_milli": 500}));
        assert_eq!(limits.cpu_milli, 500);
        assert_eq!(limits.memory_bytes, ResourceLimits::default().memory_bytes);
        assert_eq!(limits.pids, ResourceLimits::default().pids);
    }

    #[test]
    fn launch_request_parses_python_payload() {
        let payload = serde_json::json!({
            "id": "abc",
            "agent": "agent_a",
            "operation": "project.test",
            "parameters": {"project": "pricing"},
            "timeout": 12,
        });
        let request = LaunchRequest::from_payload(&payload, "/tmp/abc/attempt-1").expect("parsed");
        assert_eq!(request.id, "abc");
        assert_eq!(request.agent, "agent_a");
        assert_eq!(request.operation, Operation::ProjectTest);
        assert_eq!(request.timeout, 12.0);
        assert!(!uses_native_worker(request.operation));
        assert!(uses_native_worker(Operation::RuntimeLoad));
    }

    #[test]
    fn launch_request_rejects_unknown_operation() {
        let payload = serde_json::json!({"id": "abc", "operation": "shell.exec"});
        assert!(matches!(
            LaunchRequest::from_payload(&payload, "/tmp/abc"),
            Err(ExecutorError::InvalidRequest(_))
        ));
    }

    #[test]
    fn python_runner_source_mentions_only_delegated_operations() {
        assert!(PYTHON_RUNNER_SOURCE.contains("project.test"));
        assert!(PYTHON_RUNNER_SOURCE.contains("project.patch_check"));
        assert!(PYTHON_RUNNER_SOURCE.contains("engineering.run_check"));
        assert!(!PYTHON_RUNNER_SOURCE.contains("aios.tool.worker"));
        assert!(PYTHON_RUNNER_SOURCE.contains("Isolated operation failed"));
    }
}
