//! Admission-only / process-group degradation. OWNER: cgroup-win-telemetry
//!
//! When no kernel resource enforcement is available — Linux without a delegated
//! `cgroup v2` root, or Windows where the Job Object could not be created — an
//! attempt still has to run *somewhere*. [`FallbackIsolation`] provides the two
//! honest degradation levels of [`IsolationMode`]:
//!
//! * [`IsolationMode::ProcessGroup`] — the child is spawned in its own process
//!   group (Unix `setpgid`/`killpg`) or an opportunistic kill-on-close Job
//!   Object (Windows, when one can still be created) so a whole tree can be
//!   reaped; Windows otherwise falls back to `taskkill /PID <pid> /T /F`.
//! * [`IsolationMode::AdmissionOnly`] — bookkeeping only; kill is best effort.
//!
//! [`FallbackIsolation::mode`] is the honest capability report: callers must put
//! it into the receipt instead of pretending kernel enforcement happened.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aios_proto::{IsolationMode, ResourceUsage};
use parking_lot::Mutex;

use crate::error::{CgroupError, CgroupResult};

#[cfg(windows)]
use std::os::windows::process::CommandExt;
#[cfg(windows)]
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

/// How long the fallback polls a killed tree before giving up on reclamation.
const DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
/// Poll interval while draining a killed tree.
const DRAIN_POLL: Duration = Duration::from_millis(10);

/// One process launch request for [`FallbackIsolation::spawn`].
///
/// Field-for-field the same shape as the manager's `SpawnSpec`, so the degraded
/// path can build it with a straight copy.
#[derive(Debug, Clone)]
pub struct FallbackSpawnSpec {
    /// Executable to run.
    pub program: PathBuf,
    /// Arguments (already `OsString`, no shell involved).
    pub args: Vec<OsString>,
    /// Full environment; the parent environment is never inherited.
    pub env: BTreeMap<OsString, OsString>,
    /// Working directory.
    pub cwd: Option<PathBuf>,
    /// Whether stdin is piped back to the caller (`Go`-gate) or `/dev/null`.
    pub stdin_pipe: bool,
    /// Redirect stdout to this append-only log file (`None` = inherit).
    pub stdout_log: Option<PathBuf>,
    /// Redirect stderr to this append-only log file (`None` with a
    /// `stdout_log` merges into stdout).
    pub stderr_log: Option<PathBuf>,
}

impl FallbackSpawnSpec {
    /// Build a spec for `program` with an empty environment and no redirection.
    #[must_use]
    pub fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            stdin_pipe: false,
            stdout_log: None,
            stderr_log: None,
        }
    }
}

/// A spawned fallback process: the caller owns the child, the isolation layer
/// only keeps the pid for tree reclamation.
#[derive(Debug)]
pub struct FallbackChild {
    /// Process id (Unix: also the process-group id).
    pub pid: u32,
    /// The spawned child handle.
    pub child: Child,
    /// Piped stdin when [`FallbackSpawnSpec::stdin_pipe`] was set.
    pub stdin: Option<ChildStdin>,
}

/// Shared fallback state (`Clone` gives every handle the same tracked tree).
#[derive(Debug)]
struct FallbackState {
    /// Pids whose trees belong to this isolation scope.
    tracked: Mutex<Vec<u32>>,
    /// Opportunistic kill-on-close job (Windows `ProcessGroup` mode only).
    #[cfg(windows)]
    job: Mutex<Option<crate::windows::job::JobObject>>,
}

/// Process-group / admission-only isolation used when no cgroup is available.
#[derive(Debug, Clone)]
pub struct FallbackIsolation {
    /// Honest capability report (`process_group` or `admission_only`).
    mode: IsolationMode,
    /// Shared tracked-pid state.
    state: Arc<FallbackState>,
}

impl FallbackIsolation {
    /// Create a fallback isolation scope, coercing kernel-enforced modes down
    /// to [`IsolationMode::AdmissionOnly`] (a fallback must never claim more
    /// enforcement than it has).
    #[must_use]
    pub fn new(mode: IsolationMode) -> Self {
        let mode = match mode {
            IsolationMode::ProcessGroup => IsolationMode::ProcessGroup,
            IsolationMode::AdmissionOnly => IsolationMode::AdmissionOnly,
            IsolationMode::CgroupV2 | IsolationMode::JobObject => IsolationMode::AdmissionOnly,
        };
        #[cfg(windows)]
        let job = if mode == IsolationMode::ProcessGroup {
            // Best effort: if a kill-on-close job can still be created, the tree
            // reap is atomic; otherwise `taskkill /T /F` is the documented path.
            crate::windows::job::JobObject::create_kill_on_close().ok()
        } else {
            None
        };
        Self {
            mode,
            state: Arc::new(FallbackState {
                tracked: Mutex::new(Vec::new()),
                #[cfg(windows)]
                job: Mutex::new(job),
            }),
        }
    }

    /// The isolation actually provided (`process_group` / `admission_only`).
    #[must_use]
    pub fn mode(&self) -> IsolationMode {
        self.mode
    }

    /// Synthetic receipt marker for one attempt, e.g.
    /// `process_group://agent/<agent>/attempt/<attempt>`.
    #[must_use]
    pub fn label(&self, agent: &str, attempt: &str) -> String {
        format!(
            "{}://agent/{agent}/attempt/{attempt}",
            self.mode.enforcement()
        )
    }

    /// Synthetic marker used in reclamation errors.
    fn marker(&self) -> PathBuf {
        PathBuf::from(format!("{}://fallback", self.mode.enforcement()))
    }

    /// Spawn a child and register its pid with this isolation scope.
    ///
    /// On Unix the child becomes its own process-group leader
    /// (`process_group(0)`), which makes `killpg` reap the whole tree. There is
    /// deliberately no resource cap here: the caller must report
    /// [`FallbackIsolation::mode`] honestly.
    ///
    /// # Errors
    /// Returns [`CgroupError::Spawn`] when the OS refuses the spawn,
    /// [`CgroupError::Io`] when a log file cannot be opened.
    pub fn spawn(&self, spec: &FallbackSpawnSpec) -> CgroupResult<FallbackChild> {
        let mut command = Command::new(&spec.program);
        command.args(&spec.args);
        command.env_clear();
        command.envs(&spec.env);
        if let Some(cwd) = spec.cwd.as_deref() {
            command.current_dir(cwd);
        }
        command.stdin(if spec.stdin_pipe {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        redirect_streams(
            &mut command,
            spec.stdout_log.as_deref(),
            spec.stderr_log.as_deref(),
        )?;
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(windows)]
        command.creation_flags(CREATE_NO_WINDOW);
        let mut child = command
            .spawn()
            .map_err(|error| CgroupError::Spawn(error.to_string()))?;
        let pid = child.id();
        #[cfg(windows)]
        {
            let job = self.state.job.lock();
            if let Some(job) = job.as_ref() {
                // Best effort: the fallback still owns the pid for taskkill.
                if let Err(error) = job.assign(pid) {
                    tracing::warn!(%error, pid, "fallback job assignment failed");
                }
            }
        }
        self.track(pid);
        let stdin = child.stdin.take();
        Ok(FallbackChild { pid, child, stdin })
    }

    /// Register a pid that was spawned by someone else (e.g. a shell wrapper).
    pub fn track(&self, pid: u32) {
        let mut tracked = self.state.tracked.lock();
        if !tracked.contains(&pid) {
            tracked.push(pid);
        }
    }

    /// Kill every tracked process tree (best effort per tree).
    ///
    /// # Errors
    /// Returns the first [`CgroupError`] raised by a platform kill helper.
    pub fn kill_tree(&self) -> CgroupResult<()> {
        #[cfg(windows)]
        {
            let job = self.state.job.lock();
            if let Some(job) = job.as_ref() {
                if job.kill().is_ok() {
                    return Ok(());
                }
            }
        }
        let pids = self.state.tracked.lock().clone();
        let mut first_error = None;
        for pid in pids {
            if let Err(error) = kill_pid_tree_platform(pid) {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Whether every tracked process has terminated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.state.tracked.lock().iter().all(|pid| terminated(*pid))
    }

    /// Block (bounded) until every tracked process terminated.
    ///
    /// # Errors
    /// Returns [`CgroupError::ReclaimTimeout`] when the deadline expires.
    pub fn wait_empty(&self, timeout: Duration) -> CgroupResult<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.is_empty() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(CgroupError::ReclaimTimeout {
                    path: self.marker(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                });
            }
            std::thread::sleep(DRAIN_POLL);
        }
    }

    /// Resource counters for a degraded attempt: empty, exactly like Python
    /// receipts run without a cgroup (`usage` stays `{}`).
    #[must_use]
    pub fn usage(&self) -> ResourceUsage {
        ResourceUsage::new()
    }

    /// Kill, drain and report usage. Idempotent: a second call re-kills nothing
    /// and still returns an empty usage document.
    ///
    /// # Errors
    /// Propagates [`FallbackIsolation::kill_tree`] failures.
    pub fn remove(&self) -> CgroupResult<ResourceUsage> {
        self.kill_tree()?;
        let _ = self.wait_empty(DRAIN_TIMEOUT);
        Ok(self.usage())
    }
}

/// Open an append-only log file for one spawned stream.
fn open_log(path: &Path) -> CgroupResult<File> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| CgroupError::io(path, error))
}

/// Redirect `stdout`/`stderr` to append-only logs, merging stderr into stdout
/// when only a stdout log was given (`stderr=STDOUT` Python semantics).
pub(crate) fn redirect_streams(
    command: &mut Command,
    stdout_log: Option<&Path>,
    stderr_log: Option<&Path>,
) -> CgroupResult<()> {
    match (stdout_log, stderr_log) {
        (Some(stdout_path), None) => {
            let file = open_log(stdout_path)?;
            let merged = file
                .try_clone()
                .map_err(|error| CgroupError::io(stdout_path, error))?;
            command.stdout(Stdio::from(file));
            command.stderr(Stdio::from(merged));
        }
        (Some(stdout_path), Some(stderr_path)) => {
            command.stdout(Stdio::from(open_log(stdout_path)?));
            command.stderr(Stdio::from(open_log(stderr_path)?));
        }
        (None, Some(stderr_path)) => {
            command.stdout(Stdio::inherit());
            command.stderr(Stdio::from(open_log(stderr_path)?));
        }
        (None, None) => {
            command.stdout(Stdio::inherit());
            command.stderr(Stdio::inherit());
        }
    }
    Ok(())
}

/// Kill one pid tree, ignoring platform errors (manager degradation helper).
#[cfg(windows)]
pub(crate) fn kill_tree(pid: u32) {
    let _ = kill_pid_tree_platform(pid);
}

/// Whether `pid` has terminated (manager degradation helper).
#[must_use]
pub(crate) fn terminated(pid: u32) -> bool {
    !process_alive_platform(pid)
}

/// Platform liveness probe.
#[cfg(windows)]
fn process_alive_platform(pid: u32) -> bool {
    crate::windows::process_alive(pid)
}

/// Platform liveness probe (`kill(pid, 0)`; `EPERM` means alive but not ours).
#[cfg(unix)]
fn process_alive_platform(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    match nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None) {
        Ok(()) => true,
        Err(nix::errno::Errno::ESRCH) => false,
        Err(_) => true,
    }
}

/// Platform liveness probe for unsupported targets.
#[cfg(not(any(windows, unix)))]
fn process_alive_platform(_pid: u32) -> bool {
    false
}

/// Windows: `taskkill /PID <pid> /T /F` (Job Objects were unavailable).
#[cfg(windows)]
fn kill_pid_tree_platform(pid: u32) -> CgroupResult<()> {
    let mut command = Command::new("taskkill");
    command.args(["/PID", &pid.to_string(), "/T", "/F"]);
    command.stdout(Stdio::null());
    command.stderr(Stdio::null());
    command.creation_flags(CREATE_NO_WINDOW);
    command
        .status()
        .map(|_status| ())
        .map_err(|error| CgroupError::Spawn(format!("taskkill /PID {pid} failed: {error}")))
}

/// Unix: kill the process group (children spawned with `process_group(0)`),
/// then the pid itself when it never became a group leader.
#[cfg(unix)]
fn kill_pid_tree_platform(pid: u32) -> CgroupResult<()> {
    use nix::errno::Errno;
    use nix::sys::signal::{kill, killpg, Signal};
    use nix::unistd::Pid;

    let Ok(raw) = i32::try_from(pid) else {
        return Ok(());
    };
    let process = Pid::from_raw(raw);
    match killpg(process, Signal::SIGKILL) {
        Ok(()) => Ok(()),
        Err(Errno::ESRCH) => match kill(process, Signal::SIGKILL) {
            Ok(()) | Err(Errno::ESRCH) => Ok(()),
            Err(error) => Err(CgroupError::Spawn(format!("kill({pid}) failed: {error}"))),
        },
        Err(error) => Err(CgroupError::Spawn(format!("killpg({pid}) failed: {error}"))),
    }
}

/// Unsupported target: nothing can be killed.
#[cfg(not(any(windows, unix)))]
fn kill_pid_tree_platform(_pid: u32) -> CgroupResult<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_never_claims_kernel_enforcement() {
        assert_eq!(
            FallbackIsolation::new(IsolationMode::CgroupV2).mode(),
            IsolationMode::AdmissionOnly
        );
        assert_eq!(
            FallbackIsolation::new(IsolationMode::JobObject).mode(),
            IsolationMode::AdmissionOnly
        );
        let group = FallbackIsolation::new(IsolationMode::ProcessGroup);
        assert_eq!(group.mode(), IsolationMode::ProcessGroup);
        assert_eq!(
            group.label("agent_a", "id-1"),
            "process_group://agent/agent_a/attempt/id-1"
        );
        assert!(group.usage().is_empty());
    }

    #[cfg(windows)]
    #[test]
    fn fallback_kills_a_real_child_tree() {
        let isolation = FallbackIsolation::new(IsolationMode::ProcessGroup);
        let mut spec = FallbackSpawnSpec::new("cmd");
        spec.args = vec![
            OsString::from("/c"),
            OsString::from("ping -n 20 127.0.0.1 > NUL"),
        ];
        let mut child = isolation.spawn(&spec).expect("spawn fallback child");
        assert!(!terminated(child.pid));
        isolation.kill_tree().expect("kill fallback tree");
        isolation
            .wait_empty(Duration::from_secs(5))
            .expect("fallback tree drains");
        let _ = child.child.wait();
        assert!(isolation.is_empty());
        assert!(isolation.usage().is_empty());
    }

    #[test]
    fn removal_is_idempotent() {
        let isolation = FallbackIsolation::new(IsolationMode::AdmissionOnly);
        isolation.track(4_000_000); // never a live pid; probe must not hang
        assert!(isolation.is_empty());
        let first = isolation.remove().expect("first remove");
        let second = isolation.remove().expect("second remove");
        assert!(first.is_empty());
        assert!(second.is_empty());
    }
}
