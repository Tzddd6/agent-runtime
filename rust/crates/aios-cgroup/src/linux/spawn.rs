//! Linux spawn paths: clone3(CLONE_INTO_CGROUP) first, `cgroup.procs` fallback.
//! OWNER: cgroup-linux
//!
//! [`spawn_attempt`] is the single entry point used by
//! [`super::cgroup_v2::LinuxAttempt::spawn`]:
//!
//! 1. try `clone3(CLONE_INTO_CGROUP)` so the worker is *born* inside the
//!    attempt cgroup (no migration race, no extra process);
//! 2. on syscall-level unavailability, log the real `errno` and fall back to
//!    `Command::spawn` where the child writes `0` into `cgroup.procs` from
//!    `pre_exec` (before `execve`, so it can never run outside the group), and
//!    the parent verifies membership by reading `cgroup.procs` back.
//!
//! `pre_exec` only performs async-signal-safe calls (`setsid`, `open`, `write`,
//! `close`): no allocation, no locks, as required inside a multi-threaded Tokio
//! coordinator.

use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::error::{CgroupError, CgroupResult};
use crate::manager::{SpawnMethod, SpawnSpec, SpawnedProcess, SpawnedStdin};

/// Poll interval used only by the legacy `waitpid(WNOHANG)` fallback path
/// (kernels without `pidfd_open`, i.e. < 5.3; the NUC kernel is 6.6).
const WAITPID_FALLBACK_SLICE: Duration = Duration::from_millis(5);

/// Spawn `spec` inside `cgroup_dir`, preferring `clone3(CLONE_INTO_CGROUP)`.
///
/// # Errors
/// Propagates fatal spawn errors (program/log path problems, failing
/// `cgroup.procs` write). A failed `clone3` alone is *not* an error: it is
/// logged and retried through the `Command` path with the real `errno` kept in
/// [`SpawnedProcess::fallback_errno`].
pub fn spawn_attempt(cgroup_dir: &Path, spec: &SpawnSpec) -> CgroupResult<SpawnedProcess> {
    match crate::linux::clone3::spawn_into_cgroup(cgroup_dir, spec) {
        Ok(crate::linux::clone3::Clone3Attempt::Spawned(spawned)) => {
            tracing::debug!(
                pid = spawned.pid,
                cgroup = %cgroup_dir.display(),
                "worker spawned with clone3(CLONE_INTO_CGROUP)"
            );
            Ok(spawned)
        }
        Ok(crate::linux::clone3::Clone3Attempt::Unsupported { errno, message }) => {
            tracing::warn!(
                errno,
                error = %message,
                cgroup = %cgroup_dir.display(),
                "clone3(CLONE_INTO_CGROUP) unavailable, falling back to cgroup.procs write"
            );
            spawn_with_command(cgroup_dir, spec, Some(errno))
        }
        Err(error) => Err(error),
    }
}

/// Fallback: `Command::spawn` + child-side `cgroup.procs` write + parent
/// read-back verification.
fn spawn_with_command(
    cgroup_dir: &Path,
    spec: &SpawnSpec,
    fallback_errno: Option<i32>,
) -> CgroupResult<SpawnedProcess> {
    let procs = cgroup_dir.join("cgroup.procs");
    let procs_path = CString::new(procs.as_os_str().as_bytes()).map_err(|_| {
        CgroupError::Spawn(format!(
            "cgroup.procs path contains NUL: {}",
            procs.display()
        ))
    })?;

    let mut command = Command::new(&spec.program);
    command.args(&spec.args);
    command.env_clear();
    for (key, value) in &spec.env {
        command.env(key, value);
    }
    if let Some(cwd) = &spec.cwd {
        command.current_dir(cwd);
    }
    command.stdin(if spec.stdin_pipe {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    crate::fallback::redirect_streams(
        &mut command,
        spec.stdout_log.as_deref(),
        spec.stderr_log.as_deref(),
    )?;

    // SAFETY: getpid takes no arguments and has no side effects.
    let parent_pid = spec.pdeathsig.then(|| unsafe { libc::getpid() });
    let fd_limit = super::clone3::fd_limit();
    // SAFETY: the pre_exec closure only calls async-signal-safe libc functions
    // (`setsid`, `open`, `write`, `close`) and returns a pre-built io::Error on
    // failure (no allocation); it never takes a lock or touches the heap.
    unsafe {
        command.pre_exec(move || {
            if let Some(parent_pid) = parent_pid {
                super::clone3::set_parent_death_signal(parent_pid)?;
            }
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            super::clone3::mark_inherited_fds_cloexec(fd_limit)?;
            let fd = libc::open(procs_path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
            if fd < 0 {
                return Err(io::Error::from_raw_os_error(*libc::__errno_location()));
            }
            // Writing "0" moves *this* process into the attempt cgroup; it
            // happens before execve, so the worker can never run outside it.
            let written = libc::write(fd, b"0".as_ptr().cast::<libc::c_void>(), 1);
            let write_errno = if written == 1 {
                None
            } else {
                Some(*libc::__errno_location())
            };
            libc::close(fd);
            match write_errno {
                Some(errno) => Err(io::Error::from_raw_os_error(errno)),
                None => Ok(()),
            }
        });
    }

    let mut child = command.spawn().map_err(|error| {
        CgroupError::Spawn(format!(
            "failed to spawn {}: {error}",
            spec.program.display()
        ))
    })?;
    let pid = child.id();
    if let Err(error) = crate::manager::verify_member(&procs, pid) {
        // Never leave an ungrouped live worker behind.
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    let stdin = if spec.stdin_pipe {
        child.stdin.take().map(SpawnedStdin::Child)
    } else {
        None
    };
    Ok(SpawnedProcess {
        pid,
        child: Some(child),
        stdin,
        method: SpawnMethod::ProcsWrite,
        fallback_errno,
    })
}

/// Wait for a `clone3`-spawned pid.
///
/// Uses `pidfd_open(2)` + `poll(2)` where available and only degrades to a
/// `waitpid(WNOHANG)` + 5 ms loop on kernels without pidfds. Returns
/// `Ok(Some(code))` when the process exited (`128 + signal` for signal deaths,
/// matching `subprocess` semantics), `Ok(None)` on timeout; `timeout = None`
/// means "wait forever".
///
/// # Errors
/// I/O failures, or [`CgroupError::Spawn`] when the pid is not our child and a
/// pidfd cannot be used (exit status would be unknowable).
pub fn wait_pid(pid: u32, timeout: Option<Duration>) -> CgroupResult<Option<i32>> {
    if pid == 0 {
        return Err(CgroupError::Spawn("cannot wait for pid 0".to_owned()));
    }
    let pid_raw =
        i32::try_from(pid).map_err(|_| CgroupError::Spawn(format!("invalid pid {pid}")))?;

    // SAFETY: plain syscall with integer arguments.
    let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid_raw, 0u32) };
    if pidfd >= 0 {
        let fd = i32::try_from(pidfd)
            .map_err(|_| CgroupError::Spawn("pidfd_open returned an invalid fd".to_owned()))?;
        let result = wait_via_pidfd(fd, pid, timeout);
        // SAFETY: `fd` is owned by this function.
        unsafe { libc::close(fd) };
        return result;
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ENOSYS) | Some(libc::EPERM) | Some(libc::EINVAL) => {
            wait_via_waitpid(pid, timeout)
        }
        Some(libc::ESRCH) => Err(CgroupError::Spawn(format!("pid {pid} does not exist"))),
        _ => Err(CgroupError::io(format!("pidfd_open({pid})"), error)),
    }
}

fn poll_timeout_millis(timeout: Option<Duration>) -> i32 {
    match timeout {
        None => -1,
        Some(duration) => {
            let fraction = u128::from(!duration.subsec_nanos().is_multiple_of(1_000_000));
            i32::try_from(duration.as_millis().saturating_add(fraction)).unwrap_or(i32::MAX)
        }
    }
}

fn wait_via_pidfd(fd: i32, pid: u32, timeout: Option<Duration>) -> CgroupResult<Option<i32>> {
    if poll_pidfd(fd, pid, timeout)? {
        if let Some(status) = reap(pid)? {
            return Ok(Some(status));
        }
    }
    Ok(None)
}

/// An owned pidfd for a process that is not necessarily our child.
///
/// Opening the pidfd is separate from waiting so a controller can open it
/// under the same lock that performs the owner's eager-reaping `Poll`.
#[derive(Debug)]
pub struct Pidfd {
    fd: OwnedFd,
    pid: u32,
}

impl Pidfd {
    /// Open a pidfd without waiting for process exit.
    ///
    /// # Errors
    /// Returns an error for an invalid PID, a vanished process, or a kernel
    /// without usable `pidfd_open`.
    pub fn open(pid: u32) -> CgroupResult<Self> {
        if pid == 0 {
            return Err(CgroupError::Spawn("cannot wait for pid 0".to_owned()));
        }
        let pid_raw =
            i32::try_from(pid).map_err(|_| CgroupError::Spawn(format!("invalid pid {pid}")))?;
        // SAFETY: plain syscall with integer arguments.
        let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid_raw, 0u32) };
        if pidfd < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                return Err(CgroupError::Spawn(format!("pid {pid} does not exist")));
            }
            return Err(CgroupError::io(format!("pidfd_open({pid})"), error));
        }
        let fd = i32::try_from(pidfd)
            .map_err(|_| CgroupError::Spawn("pidfd_open returned an invalid fd".to_owned()))?;
        // SAFETY: `fd` is a fresh descriptor returned by pidfd_open.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok(Self { fd, pid })
    }

    /// Wait for exit without calling `waitpid`.
    ///
    /// Returns `Ok(true)` when the pidfd became readable and `Ok(false)` on
    /// timeout. The caller obtains the exit code from the process owner.
    ///
    /// # Errors
    /// Poll failures are returned; there is deliberately no `waitpid`
    /// fallback because a non-child has no waitable status.
    pub fn wait(&self, timeout: Option<Duration>) -> CgroupResult<bool> {
        poll_pidfd(self.fd.as_raw_fd(), self.pid, timeout)
    }
}

/// Wait for a non-child process to exit through a pidfd, without calling
/// `waitpid`. The caller obtains the exit code from the process owner (the
/// zygote controller for one-shot workers).
///
/// Returns `Ok(true)` when the pidfd became readable, `Ok(false)` on timeout,
/// and an error when pidfds are unavailable or the poll fails.
///
/// # Errors
/// I/O failures, an invalid PID, or a kernel without usable `pidfd_open`.
pub fn wait_pidfd(pid: u32, timeout: Option<Duration>) -> CgroupResult<bool> {
    Pidfd::open(pid)?.wait(timeout)
}

fn poll_pidfd(fd: i32, pid: u32, timeout: Option<Duration>) -> CgroupResult<bool> {
    let mut pollfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
    loop {
        let remaining = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let timeout_ms = poll_timeout_millis(remaining);
        // SAFETY: one valid pollfd, timeout is a plain integer.
        let ready = unsafe { libc::poll(&mut pollfd, 1, timeout_ms) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(CgroupError::io(format!("poll(pidfd {pid})"), error));
            }
        } else if ready > 0 {
            if pollfd.revents & libc::POLLIN != 0 {
                return Ok(true);
            }
            return Err(CgroupError::io(
                format!("poll(pidfd {pid})"),
                io::Error::other("pidfd poll returned no POLLIN event"),
            ));
        }
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return Ok(false);
        }
    }
}

/// Reap `pid` with `WNOHANG`; `Ok(None)` when it is still running.
fn reap(pid: u32) -> CgroupResult<Option<i32>> {
    let pid_raw =
        i32::try_from(pid).map_err(|_| CgroupError::Spawn(format!("invalid pid {pid}")))?;
    let mut status: libc::c_int = 0;
    // SAFETY: `status` is a valid out pointer for waitpid.
    let reaped = unsafe { libc::waitpid(pid_raw, &mut status, libc::WNOHANG) };
    if reaped == pid_raw {
        return Ok(Some(decode_status(status)));
    }
    if reaped == 0 {
        return Ok(None);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ECHILD) {
        return Err(CgroupError::Spawn(format!(
            "pid {pid} is not a child of this process; exit status is unavailable"
        )));
    }
    Err(CgroupError::io(format!("waitpid({pid})"), error))
}

fn decode_status(status: libc::c_int) -> i32 {
    if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        -1
    }
}

/// Legacy path for kernels without `pidfd_open`: bounded `waitpid` polling.
fn wait_via_waitpid(pid: u32, timeout: Option<Duration>) -> CgroupResult<Option<i32>> {
    let deadline = timeout.map(|value| Instant::now() + value);
    loop {
        if let Some(status) = reap(pid)? {
            return Ok(Some(status));
        }
        if let Some(deadline) = deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            std::thread::sleep(remaining.min(WAITPID_FALLBACK_SLICE));
        } else {
            std::thread::sleep(WAITPID_FALLBACK_SLICE);
        }
    }
}

/// Kill one pid (idempotent: a vanished process is success).
///
/// # Errors
/// I/O errors other than a missing process.
pub fn kill_pid(pid: u32) -> CgroupResult<()> {
    let pid_raw =
        i32::try_from(pid).map_err(|_| CgroupError::Spawn(format!("invalid pid {pid}")))?;
    // SAFETY: plain kill(2) with integer arguments.
    let rc = unsafe { libc::kill(pid_raw, libc::SIGKILL) };
    if rc == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(CgroupError::io(format!("kill({pid})"), error))
}
