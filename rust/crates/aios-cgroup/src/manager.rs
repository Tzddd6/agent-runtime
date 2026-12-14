//! Platform-neutral manager facade. OWNER: cgroup-linux
//!
//! [`CgroupManager`] is the only public entry point for resource isolation:
//!
//! * **Linux + explicit delegated root** -> real `cgroup v2` hierarchy
//!   (`linux::cgroup_v2`), strict fail-closed validation, `clone3` spawning
//!   (`linux::clone3`) and inotify reclamation (`linux::inotify`).
//! * **Windows + no root** -> Win32 Job Object per attempt
//!   (`windows::job::JobObject`, kill-on-close + memory/pid caps).
//! * **Everything else / invalid root with `strict=false`** -> explicit
//!   [`crate::fallback::FallbackIsolation`] process-group or admission-only
//!   degradation. The degradation is always visible through [`CgroupManager::mode`]
//!   and [`CgroupManager::degradation_reason`]; it is never silently presented as
//!   kernel enforcement.
//!
//! An explicit cgroup root on a non-Linux host is a hard error: Python callers
//! rely on that to raise `RuntimeError` instead of silently losing isolation.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use aios_proto::{IsolationMode, ResourceLimits, ResourceUsage};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::error::{CgroupError, CgroupResult};

#[cfg(target_os = "linux")]
use crate::linux::cgroup_v2::{LinuxAttempt, LinuxManager};
#[cfg(windows)]
use crate::windows::job::JobObject;

/// The kernel delegated-root prefix required by the Python R6.2.1 executor.
#[cfg(target_os = "linux")]
pub const LINUX_CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// One process launch request.
///
/// `stdout_log`/`stderr_log` replace the old `capture_output` flag: the
/// supervisor passes the concrete `worker.log` path, so no pump thread is
/// needed and both the `clone3` and the `Command` paths can redirect directly.
#[derive(Debug, Clone)]
pub struct SpawnSpec {
    /// Executable to run.
    pub program: PathBuf,
    /// Arguments (no shell involved).
    pub args: Vec<OsString>,
    /// Full environment; the parent environment is never inherited.
    pub env: BTreeMap<OsString, OsString>,
    /// Working directory.
    pub cwd: Option<PathBuf>,
    /// Whether stdin is piped back to the caller (the `Go`-gate byte).
    pub stdin_pipe: bool,
    /// Kill the worker when the Linux launching thread exits. Enable only
    /// when that thread is guaranteed to outlive the worker.
    pub pdeathsig: bool,
    /// Append stdout to this log file (`None` = inherit).
    pub stdout_log: Option<PathBuf>,
    /// Append stderr to this log file (`None` with a stdout log = merged).
    pub stderr_log: Option<PathBuf>,
}

/// How a launch was actually kept inside its boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum SpawnMethod {
    /// `clone3(CLONE_INTO_CGROUP)`: born inside the attempt cgroup.
    CloneInto,
    /// `cgroup.procs` write + read-back verification (`Command::spawn`).
    ProcsWrite,
    /// Windows Job Object assignment.
    JobObject,
    /// Degraded process-group spawn (no kernel cap).
    ProcessGroup,
    /// Experimental Python zygote `clone3(CLONE_INTO_CGROUP)` one-shot child.
    ZygoteOneShot,
}

/// Piped stdin owned by the caller after a spawn.
///
/// The `Go`-gate write (`'G'`) must work for every spawn path, so the low-level
/// `clone3` pipe, the `std::process::ChildStdin` of the `Command` fallback, and
/// the experimental one-shot socket are represented here.
#[derive(Debug)]
pub enum SpawnedStdin {
    /// Raw pipe write end created for the `clone3` path.
    Pipe(std::fs::File),
    /// `Command::spawn` piped stdin.
    Child(std::process::ChildStdin),
    /// Experimental one-shot Go-gate socket write end.
    #[cfg(unix)]
    Socket(UnixStream),
}

impl Write for SpawnedStdin {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match self {
            SpawnedStdin::Pipe(file) => file.write(buffer),
            SpawnedStdin::Child(stdin) => stdin.write(buffer),
            #[cfg(unix)]
            SpawnedStdin::Socket(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            SpawnedStdin::Pipe(file) => file.flush(),
            SpawnedStdin::Child(stdin) => stdin.flush(),
            #[cfg(unix)]
            SpawnedStdin::Socket(stream) => stream.flush(),
        }
    }
}

impl SpawnedStdin {
    /// Explicitly drop the handle (closing stdin), consuming it.
    pub fn close(self) -> std::io::Result<()> {
        drop(self);
        Ok(())
    }
}

/// One spawned worker process.
///
/// `child` is `None` for the `clone3` path (the kernel-created process has no
/// `std::process::Child`); callers then wait through [`wait_pid`]. The `Command`
/// fallback always provides `child = Some`.
#[derive(Debug)]
pub struct SpawnedProcess {
    /// Process id of the worker.
    pub pid: u32,
    /// `Some` for the `Command` fallback, `None` for `clone3`.
    pub child: Option<std::process::Child>,
    /// Piped stdin for the `Go`-gate.
    pub stdin: Option<SpawnedStdin>,
    /// Which spawning mechanism succeeded.
    pub method: SpawnMethod,
    /// Real `errno` of a failed `clone3` attempt (only on the fallback path).
    pub fallback_errno: Option<i32>,
}

/// Platform manager state.
#[derive(Debug)]
enum ManagerInner {
    /// Linux cgroup v2 (`target_os = "linux"` only).
    #[cfg(target_os = "linux")]
    Linux(LinuxManager),
    /// Windows Job Object attempts.
    #[cfg(windows)]
    Windows(WindowsManager),
    /// Explicit degraded mode (`process_group` / `admission_only`).
    ///
    /// Unreachable on Windows (Job Objects are always available there) but
    /// still part of the shared dispatch code.
    #[cfg_attr(windows, allow(dead_code))]
    Degraded(DegradedManager),
}

/// Startup policy for residual cgroups under a dedicated delegated root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OrphanPolicy {
    /// Reject any pre-existing child cgroup.
    #[default]
    FailClosed,
    /// Reap only child subtrees named `agent_<24 lowercase hexadecimal digits>`.
    ReapAiosOrphans,
    /// Preserve existing live workflow tenant/agent subtrees for post-crash `AttachRunning` recovery.
    PreserveLive,
}

/// Unified agent/attempt resource-isolation manager.
#[derive(Debug)]
pub struct CgroupManager {
    /// Platform-specific or degraded state.
    inner: ManagerInner,
    /// Whether the caller requested fail-closed validation.
    strict: bool,
}

impl CgroupManager {
    /// Build the manager for `root`.
    ///
    /// Linux: an explicit root is canonicalised and strictly validated
    /// (`/sys/fs/cgroup/` prefix, `cpu`+`memory`+`pids` in
    /// `cgroup.subtree_control`, `cgroup.kill` present, no residual child
    /// cgroups). `strict=false` downgrades an invalid root to
    /// `process_group` and records the reason. Non-Linux hosts reject an
    /// explicit root outright (Python must raise `RuntimeError`).
    ///
    /// # Errors
    /// [`CgroupError::DelegationInvalid`] when strict validation fails or an
    /// explicit root is passed on a non-Linux host.
    pub fn new(root: Option<PathBuf>, strict: bool) -> CgroupResult<Self> {
        Self::new_with_policy(root, strict, OrphanPolicy::FailClosed)
    }

    /// Build a manager, optionally reaping AIOS-owned Linux cgroup subtrees.
    ///
    /// # Errors
    /// See [`Self::new`]. A failed orphan cleanup is a validation failure.
    pub fn new_with_policy(
        root: Option<PathBuf>,
        strict: bool,
        orphan_policy: OrphanPolicy,
    ) -> CgroupResult<Self> {
        #[cfg(not(target_os = "linux"))]
        let _ = orphan_policy;
        #[cfg(target_os = "linux")]
        {
            match root {
                Some(root) => {
                    let prefix = Path::new(LINUX_CGROUP_ROOT);
                    let validation = match orphan_policy {
                        OrphanPolicy::FailClosed => {
                            validate_delegated_root(&root, prefix).map_err(CgroupError::delegation)
                        }
                        OrphanPolicy::ReapAiosOrphans => {
                            let canonical = validate_root_controls(&root, prefix)
                                .map_err(CgroupError::delegation)?;
                            crate::linux::cgroup_v2::reap_aios_orphans(&canonical)?;
                            validate_delegated_root(&canonical, prefix)
                                .map_err(CgroupError::delegation)
                        }
                        OrphanPolicy::PreserveLive => {
                            validate_root_controls(&root, prefix).map_err(CgroupError::delegation)
                        }
                    };
                    match validation {
                        Ok(canonical) => Ok(Self {
                            inner: ManagerInner::Linux(LinuxManager::new(canonical)),
                            strict,
                        }),
                        Err(error) if !strict => {
                            tracing::warn!(%error, "delegated cgroup root rejected, degrading to process_group");
                            Ok(Self {
                                inner: ManagerInner::Degraded(DegradedManager::new(
                                    IsolationMode::ProcessGroup,
                                    Some(error.to_string()),
                                )),
                                strict,
                            })
                        }
                        Err(error) => Err(error),
                    }
                }
                None if strict => Err(CgroupError::delegation(
                    "strict mode requires an explicit delegated cgroup root",
                )),
                None => Ok(Self {
                    inner: ManagerInner::Degraded(DegradedManager::new(
                        IsolationMode::ProcessGroup,
                        None,
                    )),
                    strict,
                }),
            }
        }

        #[cfg(windows)]
        {
            if let Some(root) = root {
                return Err(CgroupError::delegation(format!(
                    "explicit cgroup root {} is only supported on Linux; Windows uses Job Objects",
                    root.display()
                )));
            }
            // Windows: Job Objects are the native kernel enforcement and need no
            // delegated root, so `strict` only governs explicit roots.
            Ok(Self {
                inner: ManagerInner::Windows(WindowsManager::new()),
                strict,
            })
        }

        #[cfg(not(any(target_os = "linux", windows)))]
        {
            if let Some(root) = root {
                return Err(CgroupError::delegation(format!(
                    "explicit cgroup root {} is only supported on Linux cgroup v2",
                    root.display()
                )));
            }
            if strict {
                return Err(CgroupError::delegation(
                    "strict mode requires an explicit delegated cgroup root on Linux",
                ));
            }
            Ok(Self {
                inner: ManagerInner::Degraded(DegradedManager::new(
                    IsolationMode::AdmissionOnly,
                    None,
                )),
                strict,
            })
        }
    }

    /// The isolation actually provided by this manager.
    #[must_use]
    pub fn mode(&self) -> IsolationMode {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(_) => IsolationMode::CgroupV2,
            #[cfg(windows)]
            ManagerInner::Windows(_) => IsolationMode::JobObject,
            ManagerInner::Degraded(degraded) => degraded.mode,
        }
    }

    /// Real delegated cgroup root, or `None` for Job Object / degraded modes.
    ///
    /// A Linux root that failed validation with `strict=false` reports `None`
    /// here even when the caller passed it: the caller must never treat it as
    /// usable enforcement.
    #[must_use]
    pub fn root(&self) -> Option<&Path> {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => Some(manager.root()),
            #[cfg(windows)]
            ManagerInner::Windows(_) => None,
            ManagerInner::Degraded(_) => None,
        }
    }

    /// Whether fail-closed validation was requested.
    #[must_use]
    pub fn strict(&self) -> bool {
        self.strict
    }

    /// Why the manager degraded, when it did (for logging and Python `.enabled`).
    #[must_use]
    pub fn degradation_reason(&self) -> Option<&str> {
        match &self.inner {
            ManagerInner::Degraded(degraded) => degraded.reason.as_deref(),
            _ => None,
        }
    }

    /// Create or reuse the first-level agent group and write its caps.
    ///
    /// # Errors
    /// Propagates cgroup I/O failures (Linux) or Job Object creation failures
    /// (Windows attempt path creates the job in [`Self::create_attempt`]).
    pub fn ensure_agent(&self, agent: &str, limits: ResourceLimits) -> CgroupResult<PathBuf> {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => manager.ensure_agent(agent, limits),
            #[cfg(windows)]
            ManagerInner::Windows(manager) => manager.ensure_agent(agent, limits),
            ManagerInner::Degraded(degraded) => degraded.ensure_agent(agent),
        }
    }

    /// Known first-level agent roots (sorted, deterministic).
    pub fn agent_roots(&self) -> Vec<PathBuf> {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => manager.agent_roots(),
            #[cfg(windows)]
            ManagerInner::Windows(manager) => manager.agent_roots(),
            ManagerInner::Degraded(degraded) => degraded.agent_roots(),
        }
    }

    /// Create the second-level attempt group.
    ///
    /// # Errors
    /// Propagates cgroup/Job Object creation failures.
    pub fn create_attempt(
        &self,
        agent: &str,
        attempt: &str,
        limits: ResourceLimits,
    ) -> CgroupResult<AttemptGroup> {
        self.create_attempt_for_tenant(None, agent, attempt, limits)
    }

    /// Create a tenant-scoped attempt group (`tenant_<hash>/agent_<hash>/<attempt>`)
    /// when `tenant` is `Some(t)` (`t != "" && t != "default"`), or the legacy
    /// two-level `agent_<hash>/<attempt>` group otherwise.
    pub fn create_attempt_for_tenant(
        &self,
        tenant: Option<&str>,
        agent: &str,
        attempt: &str,
        limits: ResourceLimits,
    ) -> CgroupResult<AttemptGroup> {
        limits
            .validate()
            .map_err(|error| CgroupError::InvalidLimits(error.to_string()))?;
        let tenant = tenant.map(str::trim).filter(|t| !t.is_empty() && *t != "default");
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => {
                let linux = manager.create_attempt_for_tenant(tenant, agent, attempt, limits)?;
                let path = linux.path().to_path_buf();
                let label = path.display().to_string();
                Ok(AttemptGroup::new(
                    AttemptCore::Linux(linux),
                    path,
                    label,
                    IsolationMode::CgroupV2,
                ))
            }
            #[cfg(windows)]
            ManagerInner::Windows(manager) => manager.create_attempt(agent, attempt, limits),
            ManagerInner::Degraded(degraded) => {
                let scoped = match tenant {
                    Some(t) => format!("{t}::{agent}"),
                    None => agent.to_owned(),
                };
                degraded.create_attempt(&scoped, attempt)
            }
        }
    }

    /// Kills and reaps all cgroups belonging to `tenant` (Linux cgroup v2).
    pub fn kill_tenant(&self, tenant: &str) -> CgroupResult<()> {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => manager.kill_tenant(tenant),
            _ => Ok(()),
        }
    }

    /// Validate that the manager is quiescent before shutting down.
    ///
    /// Linux: every tracked agent group is killed, then the delegated root must
    /// have no child cgroup and an empty `cgroup.procs`. Windows: no attempt
    /// Job Object may still be alive. Degraded: nothing to validate.
    ///
    /// # Errors
    /// [`CgroupError::DelegationInvalid`] when residue remains.
    pub fn close(&self) -> CgroupResult<()> {
        match &self.inner {
            #[cfg(target_os = "linux")]
            ManagerInner::Linux(manager) => manager.close(),
            #[cfg(windows)]
            ManagerInner::Windows(manager) => manager.close(),
            ManagerInner::Degraded(_) => Ok(()),
        }
    }
}

/// One attempt group handle; cheap to clone (shared `Arc` state).
#[derive(Debug, Clone)]
pub struct AttemptGroup {
    /// Shared attempt state.
    inner: Arc<AttemptInner>,
}

/// Platform attempt backends.
#[derive(Debug)]
enum AttemptCore {
    /// Linux cgroup v2 attempt directory.
    #[cfg(target_os = "linux")]
    Linux(LinuxAttempt),
    /// Windows Job Object attempt.
    #[cfg(windows)]
    Windows(WindowsAttempt),
    /// Degraded process-group / admission-only attempt.
    Fallback(FallbackAttempt),
}

/// State shared with clones of one attempt handle.
#[derive(Debug)]
struct AttemptInner {
    /// Platform backend.
    core: AttemptCore,
    /// Real cgroup path (`cgroup_v2`) or synthetic marker (`job_object://`, `process_group://`).
    path: PathBuf,
    /// Receipt `cgroup_path` value.
    label: String,
    /// Honest enforcement mode.
    mode: IsolationMode,
}

/// Windows attempt state: a Job Object that must be consumed exactly once.
#[cfg(windows)]
#[derive(Debug)]
struct WindowsAttempt {
    /// The job handle, taken on (idempotent) removal.
    job: Arc<Mutex<Option<JobObject>>>,
    /// Shared active-attempt counter for [`CgroupManager::close`].
    active: Arc<AtomicUsize>,
}

/// Degraded attempt state backed by [`crate::fallback::FallbackIsolation`].
#[derive(Debug, Clone)]
struct FallbackAttempt {
    /// Process-group / admission-only isolation scope.
    isolation: crate::fallback::FallbackIsolation,
}

impl AttemptGroup {
    fn new(core: AttemptCore, path: PathBuf, label: String, mode: IsolationMode) -> Self {
        Self {
            inner: Arc::new(AttemptInner {
                core,
                path,
                label,
                mode,
            }),
        }
    }

    /// Real cgroup directory, Job Object marker or synthetic fallback marker.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// The isolation enforced for this attempt.
    #[must_use]
    pub fn mode(&self) -> IsolationMode {
        self.inner.mode
    }

    /// Value published as the receipt's `cgroup_path`.
    #[must_use]
    pub fn label(&self) -> String {
        self.inner.label.clone()
    }

    /// Whether the attempt group still exists.
    #[must_use]
    pub fn exists(&self) -> bool {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.exists(),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => attempt.job.lock().is_some(),
            AttemptCore::Fallback(_) => true,
        }
    }

    /// Whether the attempt tree has no live members.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.is_empty(),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => attempt
                .job
                .lock()
                .as_ref()
                .is_none_or(|job| job.is_empty().unwrap_or(false)),
            AttemptCore::Fallback(attempt) => attempt.isolation.is_empty(),
        }
    }

    /// Kill every member of the attempt tree. Idempotent.
    ///
    /// # Errors
    /// Propagates backend kill failures (never silently swallowed).
    pub fn kill(&self) -> CgroupResult<()> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.kill(),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => match attempt.job.lock().as_ref() {
                Some(job) => job.kill(),
                None => Ok(()),
            },
            AttemptCore::Fallback(attempt) => attempt.isolation.kill_tree(),
        }
    }

    /// Move `pid` into the attempt group and verify it landed there.
    ///
    /// Linux: writes `cgroup.procs` and reads it back. Windows: assigns the
    /// process to the Job Object. Degraded: registers the pid for tree kill.
    pub fn write_procs_and_verify(&self, pid: u32) -> CgroupResult<()> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.write_procs_and_verify(pid),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => match attempt.job.lock().as_ref() {
                Some(job) => job.assign(pid),
                None => Err(CgroupError::delegation(
                    "attempt job object was already removed",
                )),
            },
            AttemptCore::Fallback(attempt) => {
                attempt.isolation.track(pid);
                Ok(())
            }
        }
    }

    /// Event-driven wait until no member remains (`populated 0` on Linux).
    ///
    /// # Errors
    /// [`CgroupError::ReclaimTimeout`] when the deadline expires first.
    pub fn wait_empty(&self, timeout: Duration) -> CgroupResult<()> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.wait_empty(timeout),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => match attempt.job.lock().as_ref() {
                Some(job) => job.wait_empty(timeout),
                None => Ok(()),
            },
            AttemptCore::Fallback(attempt) => attempt.isolation.wait_empty(timeout),
        }
    }

    /// Capture the raw counters before removal (missing files are skipped).
    #[must_use]
    pub fn capture_usage(&self) -> ResourceUsage {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.capture_usage(),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => match attempt.job.lock().as_ref() {
                Some(job) => job.capture_usage(),
                None => ResourceUsage::new(),
            },
            AttemptCore::Fallback(attempt) => attempt.isolation.usage(),
        }
    }

    /// `kill` -> `wait_empty` -> `capture_usage` -> `rmdir`/close, idempotent.
    ///
    /// # Errors
    /// Propagates reclamation and cleanup failures: a failed removal must never
    /// look like a successful one (the caller quarantines the agent instead).
    pub fn remove(&self) -> CgroupResult<ResourceUsage> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.remove(),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => {
                let taken = attempt.job.lock().take();
                match taken {
                    Some(job) => {
                        let usage = job.remove();
                        attempt.active.fetch_sub(1, Ordering::SeqCst);
                        Ok(usage)
                    }
                    None => Ok(ResourceUsage::new()),
                }
            }
            AttemptCore::Fallback(attempt) => attempt.isolation.remove(),
        }
    }

    /// Spawn one worker inside this attempt.
    ///
    /// Linux tries `clone3(CLONE_INTO_CGROUP)` first (worker is born inside the
    /// cgroup) and falls back to `Command::spawn` + `cgroup.procs` write +
    /// read-back with the real `errno` recorded in
    /// [`SpawnedProcess::fallback_errno`].
    ///
    /// # Errors
    /// [`CgroupError::Spawn`] when both spawn paths fail (no live child is left
    /// behind in that case).
    pub fn spawn(&self, spec: &SpawnSpec) -> CgroupResult<SpawnedProcess> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => attempt.spawn(spec),
            #[cfg(windows)]
            AttemptCore::Windows(attempt) => {
                let guard = attempt.job.lock();
                let Some(job) = guard.as_ref() else {
                    return Err(CgroupError::delegation(
                        "attempt job object was already removed",
                    ));
                };
                let (pid, child, stdin) = job.spawn(
                    &spec.program,
                    &spec.args,
                    &spec.env,
                    spec.cwd.as_deref(),
                    spec.stdin_pipe,
                    spec.stdout_log.as_deref(),
                    spec.stderr_log.as_deref(),
                )?;
                Ok(SpawnedProcess {
                    pid,
                    child: Some(child),
                    stdin: stdin.map(SpawnedStdin::Child),
                    method: SpawnMethod::JobObject,
                    fallback_errno: None,
                })
            }
            AttemptCore::Fallback(attempt) => {
                let fallback_spec = crate::fallback::FallbackSpawnSpec {
                    program: spec.program.clone(),
                    args: spec.args.clone(),
                    env: spec.env.clone(),
                    cwd: spec.cwd.clone(),
                    stdin_pipe: spec.stdin_pipe,
                    stdout_log: spec.stdout_log.clone(),
                    stderr_log: spec.stderr_log.clone(),
                };
                let spawned = attempt.isolation.spawn(&fallback_spec)?;
                Ok(SpawnedProcess {
                    pid: spawned.pid,
                    child: Some(spawned.child),
                    stdin: spawned.stdin.map(SpawnedStdin::Child),
                    method: SpawnMethod::ProcessGroup,
                    fallback_errno: None,
                })
            }
        }
    }

    /// Spawn one worker with `clone3(CLONE_INTO_CGROUP)` only (no fallback).
    ///
    /// This is the low-level entry point used by tests and by callers that own
    /// the pipes themselves; [`Self::spawn`] is the general purpose path.
    ///
    /// # Errors
    /// [`CgroupError::Unsupported`] when `CLONE_INTO_CGROUP` is unavailable,
    /// or the real syscall error.
    pub fn spawn_into_cgroup(&self, spec: &SpawnSpec) -> CgroupResult<SpawnedProcess> {
        match &self.inner.core {
            #[cfg(target_os = "linux")]
            AttemptCore::Linux(attempt) => {
                match crate::linux::clone3::spawn_into_cgroup(attempt.path(), spec)? {
                    crate::linux::clone3::Clone3Attempt::Spawned(spawned) => Ok(spawned),
                    crate::linux::clone3::Clone3Attempt::Unsupported { errno, message } => {
                        Err(CgroupError::Unsupported(format!(
                            "clone3(CLONE_INTO_CGROUP) failed with errno {errno}: {message}"
                        )))
                    }
                }
            }
            _ => {
                let _ = spec;
                Err(CgroupError::Unsupported(
                    "clone3(CLONE_INTO_CGROUP) requires a Linux cgroup v2 attempt group".to_owned(),
                ))
            }
        }
    }
}

/// Windows manager state.
#[cfg(windows)]
#[derive(Debug)]
struct WindowsManager {
    /// Agent name -> synthetic `job_object://agent/<agent>` marker.
    agents: Mutex<BTreeMap<String, PathBuf>>,
    /// Attempts that have not been removed yet.
    active: Arc<AtomicUsize>,
}

#[cfg(windows)]
impl WindowsManager {
    fn new() -> Self {
        Self {
            agents: Mutex::new(BTreeMap::new()),
            active: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn ensure_agent(&self, agent: &str, _limits: ResourceLimits) -> CgroupResult<PathBuf> {
        let path = PathBuf::from(format!("job_object://agent/{agent}"));
        self.agents.lock().insert(agent.to_owned(), path.clone());
        Ok(path)
    }

    fn agent_roots(&self) -> Vec<PathBuf> {
        self.agents.lock().values().cloned().collect()
    }

    fn create_attempt(
        &self,
        agent: &str,
        attempt: &str,
        limits: ResourceLimits,
    ) -> CgroupResult<AttemptGroup> {
        let job = JobObject::create(&limits)?;
        let label = job.label(agent, attempt);
        let path = job.path().to_path_buf();
        self.ensure_agent(agent, limits)?;
        self.active.fetch_add(1, Ordering::SeqCst);
        Ok(AttemptGroup::new(
            AttemptCore::Windows(WindowsAttempt {
                job: Arc::new(Mutex::new(Some(job))),
                active: Arc::clone(&self.active),
            }),
            path,
            label,
            IsolationMode::JobObject,
        ))
    }

    fn close(&self) -> CgroupResult<()> {
        let active = self.active.load(Ordering::SeqCst);
        if active == 0 {
            Ok(())
        } else {
            Err(CgroupError::delegation(format!(
                "{active} Job Object attempts are still active; clean them up before closing"
            )))
        }
    }
}

/// Explicit degraded manager (`process_group` / `admission_only`).
#[derive(Debug)]
struct DegradedManager {
    /// Enforced (well, reported) mode.
    mode: IsolationMode,
    /// Why validation failed, if it did.
    reason: Option<String>,
    /// Agent name -> synthetic marker path.
    agents: Mutex<BTreeMap<String, PathBuf>>,
}

impl DegradedManager {
    #[cfg_attr(windows, allow(dead_code))]
    fn new(mode: IsolationMode, reason: Option<String>) -> Self {
        Self {
            mode,
            reason,
            agents: Mutex::new(BTreeMap::new()),
        }
    }

    fn ensure_agent(&self, agent: &str) -> CgroupResult<PathBuf> {
        let path = PathBuf::from(format!("{}://agent/{agent}", self.mode.enforcement()));
        self.agents.lock().insert(agent.to_owned(), path.clone());
        Ok(path)
    }

    fn agent_roots(&self) -> Vec<PathBuf> {
        self.agents.lock().values().cloned().collect()
    }

    fn create_attempt(&self, agent: &str, attempt: &str) -> CgroupResult<AttemptGroup> {
        let isolation = crate::fallback::FallbackIsolation::new(self.mode);
        let label = isolation.label(agent, attempt);
        let marker = PathBuf::from(&label);
        self.ensure_agent(agent)?;
        Ok(AttemptGroup::new(
            AttemptCore::Fallback(FallbackAttempt { isolation }),
            marker,
            label,
            self.mode,
        ))
    }
}

impl aios_proto::AgentQosHook for CgroupManager {
    fn set_cpu_weight(&self, agent: &str, weight: u32) -> Result<(), String> {
        #[cfg(target_os = "linux")]
        if let ManagerInner::Linux(manager) = &self.inner {
            return manager
                .set_cpu_weight(agent, weight)
                .map_err(|error| error.to_string());
        }
        let _ = (agent, weight);
        Err("cpu.weight requires delegated cgroup v2".to_owned())
    }

    fn preempt_background(&self, _reason: &str) -> Result<u64, String> {
        #[cfg(target_os = "linux")]
        if let ManagerInner::Linux(manager) = &self.inner {
            return manager
                .preempt_background()
                .map_err(|error| error.to_string());
        }
        Err("PSI preemption requires delegated cgroup v2".to_owned())
    }

    fn restore_background(&self) -> Result<u64, String> {
        #[cfg(target_os = "linux")]
        if let ManagerInner::Linux(manager) = &self.inner {
            return manager
                .restore_background()
                .map_err(|error| error.to_string());
        }
        Err("PSI preemption requires delegated cgroup v2".to_owned())
    }
}

impl aios_proto::AgentFreezeHook for CgroupManager {
    fn freeze_agent(
        &self,
        agent: &str,
        timeout_ms: u64,
    ) -> Result<aios_proto::FreezeTransition, String> {
        self.set_agent_frozen(agent, true, timeout_ms)
            .map_err(|error| error.to_string())
    }

    fn thaw_agent(
        &self,
        agent: &str,
        timeout_ms: u64,
    ) -> Result<aios_proto::FreezeTransition, String> {
        self.set_agent_frozen(agent, false, timeout_ms)
            .map_err(|error| error.to_string())
    }

    fn freeze_state(&self, agent: &str) -> aios_proto::FreezeState {
        #[cfg(target_os = "linux")]
        if let ManagerInner::Linux(manager) = &self.inner {
            return manager.freeze_state(agent).unwrap_or_else(|error| {
                aios_proto::FreezeState::Unsupported {
                    reason: error.to_string(),
                }
            });
        }
        let _ = agent;
        aios_proto::FreezeState::Unsupported {
            reason: "no delegated cgroup v2 freezer is configured".to_owned(),
        }
    }
}

impl CgroupManager {
    fn set_agent_frozen(
        &self,
        agent: &str,
        frozen: bool,
        timeout_ms: u64,
    ) -> CgroupResult<aios_proto::FreezeTransition> {
        #[cfg(target_os = "linux")]
        if let ManagerInner::Linux(manager) = &self.inner {
            return manager.set_frozen(agent, frozen, Duration::from_millis(timeout_ms));
        }
        let _ = (agent, frozen, timeout_ms);
        Err(CgroupError::Unsupported(
            "no delegated cgroup v2 freezer is configured".to_owned(),
        ))
    }
}

/// Validate a delegated cgroup v2 root (fail-closed) and return its canonical form.
///
/// Checks, in order:
/// 1. the path exists and can be canonicalised,
/// 2. the canonical path is strictly *below* `required_prefix` (never the
///    delegated root itself),
/// 3. `cgroup.subtree_control` enables `cpu`, `memory` and `pids`,
/// 4. `cgroup.kill` exists (Linux >= 5.14),
/// 5. there is no residual child cgroup directory (a crashed previous run).
///
/// `required_prefix` is a parameter (instead of a constant) so the file-system
/// rules can be tested on a host without a real `/sys/fs/cgroup` tree.
///
/// # Errors
/// Returns the human readable reason when the root is unusable.
#[doc(hidden)]
pub fn validate_delegated_root(root: &Path, required_prefix: &Path) -> Result<PathBuf, String> {
    let canonical = validate_root_controls(root, required_prefix)?;
    let mut residual: Vec<_> = child_cgroups(&canonical)
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter_map(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
        .collect();
    if !residual.is_empty() {
        residual.sort();
        return Err(format!(
            "{} has residual child cgroups from a previous run: {}",
            canonical.display(),
            residual.join(",")
        ));
    }
    Ok(canonical)
}

fn validate_root_controls(root: &Path, required_prefix: &Path) -> Result<PathBuf, String> {
    let canonical = std::fs::canonicalize(root)
        .map_err(|error| format!("{} cannot be resolved: {error}", root.display()))?;
    let canonical_prefix = std::fs::canonicalize(required_prefix).map_err(|error| {
        format!(
            "required cgroup prefix {} cannot be resolved: {error}",
            required_prefix.display()
        )
    })?;
    if canonical == canonical_prefix {
        return Err(format!(
            "{} is the delegated root itself; a dedicated sub-cgroup below it is required",
            canonical.display()
        ));
    }
    if !canonical.starts_with(&canonical_prefix) {
        return Err(format!(
            "{} is not below {}/",
            canonical.display(),
            canonical_prefix.display()
        ));
    }

    let controls_path = canonical.join("cgroup.subtree_control");
    let controls = std::fs::read_to_string(&controls_path).map_err(|error| {
        format!(
            "{} is not a cgroup v2 directory ({}): {error}",
            canonical.display(),
            controls_path.display()
        )
    })?;
    let enabled: Vec<&str> = controls
        .split_whitespace()
        .filter(|token| !token.starts_with('-'))
        .map(|token| token.trim_start_matches('+'))
        .collect();
    for controller in ["cpu", "memory", "pids"] {
        if !enabled.contains(&controller) {
            return Err(format!(
                "{} does not enable the {controller} controller in cgroup.subtree_control ({controls:?})",
                canonical.display()
            ));
        }
    }

    let kill = canonical.join("cgroup.kill");
    if !kill.exists() {
        return Err(format!(
            "{} has no cgroup.kill (Linux >= 5.14 required)",
            canonical.display()
        ));
    }

    Ok(canonical)
}

pub(crate) fn child_cgroups(parent: &Path) -> CgroupResult<Vec<PathBuf>> {
    let entries = std::fs::read_dir(parent).map_err(|error| CgroupError::io(parent, error))?;
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| CgroupError::io(parent, error))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|error| CgroupError::io(&path, error))?;
        if kind.is_dir() {
            paths.push(path);
        }
    }
    Ok(paths)
}

/// First-level agent directory name: `agent_<sha256(agent)[:24]>`.
#[must_use]
pub fn agent_dir_name(agent: &str) -> String {
    let digest = Sha256::digest(agent.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        // Writing into a String cannot fail.
        let _ = write!(hex, "{byte:02x}");
    }
    format!("agent_{}", &hex[..24])
}

/// Optional top-level tenant directory name: `tenant_<sha256(tenant)[:16]>`.
#[must_use]
pub fn tenant_dir_name(tenant: &str) -> String {
    let digest = Sha256::digest(tenant.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    format!("tenant_{}", &hex[..16])
}

/// Sanitise one path component exactly like Python
/// `re.sub(r"[^a-zA-Z0-9_.-]", "_", name or "default")[:64]`.
#[must_use]
pub fn sanitize_component(name: &str) -> String {
    let source = if name.is_empty() { "default" } else { name };
    source
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '_' | '.' | '-') {
                character
            } else {
                '_'
            }
        })
        .take(64)
        .collect()
}

/// Open an existing control file and write `content` at offset 0 (Python `r+`).
///
/// The file must already exist: cgroup control files are created by the kernel,
/// never by us. This is also what the Python `CgroupV2Manager` fixture expects.
pub(crate) fn write_control(path: &Path, content: &str) -> CgroupResult<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|error| CgroupError::io(path, error))?;
    file.write_all(content.as_bytes())
        .map_err(|error| CgroupError::io(path, error))
}

/// Write `cpu.max`, `memory.max`, `memory.swap.max` and `pids.max`.
///
/// `memory.swap.max` is optional: some test/fixture trees do not create it and
/// real kernels without swap still expose it. The mandatory files are always
/// written and their absence is an error (never silently skipped).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn apply_limits(
    directory: &Path,
    limits: &ResourceLimits,
    strict_swap: bool,
) -> CgroupResult<()> {
    write_control(
        &directory.join("cpu.max"),
        &format!("{}\n", limits.cpu_max_text()),
    )?;
    write_control(
        &directory.join("memory.max"),
        &format!("{}\n", limits.memory_bytes),
    )?;
    let swap = directory.join("memory.swap.max");
    if swap.exists() {
        write_control(&swap, "0\n")?;
    } else if strict_swap {
        tracing::warn!(
            path = %swap.display(),
            "memory.swap.max is missing; continuing without a swap cap"
        );
    }
    write_control(&directory.join("pids.max"), &format!("{}\n", limits.pids))?;
    Ok(())
}

/// Verify `pid` appears in a `cgroup.procs` document.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn verify_member(procs: &Path, pid: u32) -> CgroupResult<()> {
    let members = std::fs::read_to_string(procs).map_err(|error| CgroupError::io(procs, error))?;
    let wanted = pid.to_string();
    if members.split_whitespace().any(|member| member == wanted) {
        Ok(())
    } else {
        Err(CgroupError::Spawn(format!(
            "worker pid {pid} is not a member of {} after cgroup.procs write",
            procs.display()
        )))
    }
}

/// Wait for a pid spawned by [`AttemptGroup::spawn`] (clone3 path) to exit.
///
/// Returns `Ok(Some(code))` once the process exited, `Ok(None)` when `timeout`
/// elapsed first, and `None` as the timeout argument means "wait forever".
///
/// # Errors
/// [`CgroupError::Unsupported`] on non-Linux hosts and I/O errors otherwise.
pub fn wait_pid(pid: u32, timeout: Option<Duration>) -> CgroupResult<Option<i32>> {
    #[cfg(target_os = "linux")]
    {
        crate::linux::spawn::wait_pid(pid, timeout)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, timeout);
        Err(CgroupError::Unsupported(
            "wait_pid is only implemented on Linux (pidfd/waitpid); use the Child handle from spawn()".to_owned(),
        ))
    }
}

/// Convenience wrapper around [`wait_pid`] that fails on timeout with
/// [`CgroupError::ReclaimTimeout`] instead of returning `Ok(None)`.
///
/// # Errors
/// [`CgroupError::ReclaimTimeout`] when the timeout expires first.
pub fn wait_pid_or_timeout(pid: u32, timeout: Duration) -> CgroupResult<i32> {
    match wait_pid(pid, Some(timeout))? {
        Some(code) => Ok(code),
        None => Err(CgroupError::ReclaimTimeout {
            path: PathBuf::from(format!("pid:{pid}")),
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        }),
    }
}

/// Kill one pid (best effort idempotent; a dead pid is success).
///
/// # Errors
/// I/O errors on Linux, [`CgroupError::Unsupported`] elsewhere.
pub fn kill_pid(pid: u32) -> CgroupResult<()> {
    #[cfg(target_os = "linux")]
    {
        crate::linux::spawn::kill_pid(pid)
    }
    #[cfg(windows)]
    {
        // The fallback module owns the platform kill helper (taskkill /T /F).
        crate::fallback::kill_tree(pid);
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = pid;
        Err(CgroupError::Unsupported(
            "kill_pid is not implemented on this platform".to_owned(),
        ))
    }
}

// ---------------------------------------------------------------------------
// Python `CgroupV2Manager` compatibility helpers (work on Windows fake trees).
// ---------------------------------------------------------------------------

/// `{"mode": "admission_only", ...}` document returned when nothing was written.
fn admission_document(
    agent: &str,
    syscall_id: u64,
    cpu_milli: u32,
    memory_bytes: u64,
    pids_max: u32,
) -> serde_json::Value {
    serde_json::json!({
        "mode": "admission_only",
        "agent": agent,
        "syscall_id": syscall_id,
        "limits": {
            "cpu_milli": cpu_milli,
            "memory_bytes": memory_bytes,
            "pids_max": pids_max,
        },
    })
}

/// Fallible variant of [`classic_create_syscall_slice`] (PyO3 maps it to
/// `OSError`/`RuntimeError`, exactly like the Python implementation).
///
/// Mirrors `aios/os_kernel/cgroup_v2.py::create_syscall_slice`:
/// `root/agent_<sanitized>/syscall_<id>/` with `cpu.max` written as
/// `"<cpu_milli*100> 100000"`; every control file is opened with Python `r+`
/// semantics (must already exist, offset 0).
///
/// # Errors
/// [`CgroupError::Io`] when a control file cannot be written; the half-created
/// slice directory is removed first (Python does the same).
pub fn classic_create_syscall_slice_checked(
    root: &Path,
    enabled: bool,
    agent: &str,
    syscall_id: u64,
    cpu_milli: u32,
    memory_bytes: u64,
    pids_max: u32,
) -> CgroupResult<serde_json::Value> {
    if !enabled {
        return Ok(admission_document(
            agent,
            syscall_id,
            cpu_milli,
            memory_bytes,
            pids_max,
        ));
    }
    let agent_dir = root.join(format!("agent_{}", sanitize_component(agent)));
    let slice_dir = agent_dir.join(format!("syscall_{syscall_id}"));
    std::fs::create_dir_all(&agent_dir).map_err(|error| CgroupError::io(&agent_dir, error))?;
    write_control(
        &agent_dir.join("cgroup.subtree_control"),
        "+cpu +memory +pids\n",
    )?;
    std::fs::create_dir_all(&slice_dir).map_err(|error| CgroupError::io(&slice_dir, error))?;

    let period: u64 = 100_000;
    let quota = std::cmp::max(1_000, u64::from(cpu_milli) * period / 1_000);
    let write_result = (|| -> CgroupResult<()> {
        write_control(&slice_dir.join("cpu.max"), &format!("{quota} {period}\n"))?;
        write_control(&slice_dir.join("memory.max"), &format!("{memory_bytes}\n"))?;
        write_control(&slice_dir.join("memory.swap.max"), "0\n")?;
        write_control(&slice_dir.join("pids.max"), &format!("{pids_max}\n"))?;
        Ok(())
    })();
    if let Err(error) = write_result {
        // Python removes the slice directory before re-raising.
        let _ = std::fs::remove_dir(&slice_dir);
        return Err(error);
    }
    Ok(serde_json::json!({
        "mode": "cgroup_v2_enforced",
        "path": slice_dir.display().to_string(),
        "agent": agent,
        "syscall_id": syscall_id,
        "limits": {
            "cpu_milli": cpu_milli,
            "memory_bytes": memory_bytes,
            "pids_max": pids_max,
        },
    }))
}

/// Python-compatible `CgroupV2Manager.create_syscall_slice` (infallible shape).
///
/// This is the contract signature consumed by the PyO3 facade. On a write
/// failure the returned document keeps the admission-only shape but gains an
/// `error` field, so a broken fixture is never reported as enforced. Callers
/// that must raise should use [`classic_create_syscall_slice_checked`].
#[must_use]
pub fn classic_create_syscall_slice(
    root: &Path,
    enabled: bool,
    agent: &str,
    syscall_id: u64,
    cpu_milli: u32,
    memory_bytes: u64,
    pids_max: u32,
) -> serde_json::Value {
    match classic_create_syscall_slice_checked(
        root,
        enabled,
        agent,
        syscall_id,
        cpu_milli,
        memory_bytes,
        pids_max,
    ) {
        Ok(document) => document,
        Err(error) => {
            let mut document =
                admission_document(agent, syscall_id, cpu_milli, memory_bytes, pids_max);
            if let serde_json::Value::Object(map) = &mut document {
                map.insert(
                    "error".to_owned(),
                    serde_json::Value::String(error.to_string()),
                );
            }
            document
        }
    }
}

/// Python-compatible `CgroupV2Manager.destroy_syscall_slice`.
///
/// Best effort exactly like Python: writes `1` to `cgroup.kill` when present,
/// then removes the slice directory. Missing paths are a no-op.
///
/// On synthetic fixture trees the control files are regular files, which block
/// `rmdir` (in a real cgroup they are virtual and do not). For those trees the
/// regular entries are removed and `rmdir` is retried once so a fixture slice
/// really disappears; errors are still ignored like Python does.
pub fn classic_destroy_syscall_slice(path: &Path) {
    if !path.exists() {
        return;
    }
    let kill = path.join("cgroup.kill");
    if kill.exists() {
        let _ = std::fs::write(&kill, "1\n");
    }
    if std::fs::remove_dir(path).is_ok() {
        return;
    }
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            if entry
                .file_type()
                .map(|kind| kind.is_file())
                .unwrap_or(false)
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    let _ = std::fs::remove_dir(path);
}
