//! clone3(CLONE_INTO_CGROUP) launcher with explicit errno. OWNER: cgroup-linux
//!
//! The worker is born directly inside its attempt cgroup: the kernel places the
//! new task in the target cgroup before it ever executes user code, so there is
//! no migrate-after-fork race. The child only performs async-signal-safe work
//! (`prctl`, `setsid`, `dup2`, `fcntl`, `chdir`, `execve`, `write`, `_exit`), which makes this
//! safe inside a multi-threaded Tokio process: no heap allocation, no locks and
//! no destructors run in the child.
//!
//! When the kernel rejects `CLONE_INTO_CGROUP` (pre-5.7 kernel, restricted
//! container, missing permission, ...) the real `errno` is returned so
//! [`super::spawn`] can log it and fall back to the `cgroup.procs` write +
//! read-back path.

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use crate::error::{CgroupError, CgroupResult};
use crate::manager::{SpawnMethod, SpawnSpec, SpawnedProcess, SpawnedStdin};

/// `CLONE_INTO_CGROUP` from `linux/sched.h` (`0x200000000`).
const CLONE_INTO_CGROUP: u64 = 1 << 33;

/// The `clone_args` structure consumed by the clone3 syscall (Linux 5.7+).
#[repr(C)]
#[derive(Default)]
struct CloneArgs {
    flags: u64,
    pidfd: u64,
    child_tid: u64,
    parent_tid: u64,
    exit_signal: u64,
    stack: u64,
    stack_size: u64,
    tls: u64,
    set_tid: u64,
    set_tid_size: u64,
    cgroup: u64,
}

/// Result of one `clone3(CLONE_INTO_CGROUP)` attempt.
#[derive(Debug)]
pub enum Clone3Attempt {
    /// The worker was created directly inside the attempt cgroup.
    Spawned(SpawnedProcess),
    /// This kernel/machine cannot use `CLONE_INTO_CGROUP`; fall back.
    Unsupported {
        /// Real `errno` returned by the syscall.
        errno: i32,
        /// Human readable form of the same error.
        message: String,
    },
}

/// Everything the forked child needs, prepared *before* the syscall so the
/// child never allocates.
struct ChildPlan {
    program: *const libc::c_char,
    argv: *const *const libc::c_char,
    envp: *const *const libc::c_char,
    cwd: *const libc::c_char,
    stdin_fd: RawFd,
    stdout_fd: RawFd,
    stderr_fd: RawFd,
    error_fd: RawFd,
    parent_pid: Option<libc::pid_t>,
    fd_limit: RawFd,
}

/// Spawn `spec` directly into `cgroup_dir` using clone3.
///
/// Fatal errors (unreadable program/log path, NUL in an argument, ...) are
/// returned as `Err`; only syscall-level unavailability produces
/// [`Clone3Attempt::Unsupported`].
pub fn spawn_into_cgroup(cgroup_dir: &Path, spec: &SpawnSpec) -> CgroupResult<Clone3Attempt> {
    let program = CString::new(spec.program.as_os_str().as_bytes()).map_err(|_| {
        CgroupError::Spawn(format!(
            "program path contains NUL: {}",
            spec.program.display()
        ))
    })?;
    let cwd = match &spec.cwd {
        Some(path) => Some(
            CString::new(path.as_os_str().as_bytes())
                .map_err(|_| CgroupError::Spawn("cwd contains NUL".to_owned()))?,
        ),
        None => None,
    };
    let mut argv = Vec::with_capacity(spec.args.len() + 1);
    argv.push(program.clone());
    for arg in &spec.args {
        argv.push(
            CString::new(arg.as_os_str().as_bytes())
                .map_err(|_| CgroupError::Spawn("argument contains NUL".to_owned()))?,
        );
    }
    let mut envp = Vec::with_capacity(spec.env.len());
    for (key, value) in &spec.env {
        let mut entry = Vec::with_capacity(key.len() + value.len() + 1);
        entry.extend_from_slice(key.as_bytes());
        entry.push(b'=');
        entry.extend_from_slice(value.as_bytes());
        envp.push(
            CString::new(entry).map_err(|_| CgroupError::Spawn("env contains NUL".to_owned()))?,
        );
    }
    let mut argv_ptrs: Vec<*const libc::c_char> = argv.iter().map(|arg| arg.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());
    let mut envp_ptrs: Vec<*const libc::c_char> = envp.iter().map(|entry| entry.as_ptr()).collect();
    envp_ptrs.push(std::ptr::null());

    // cgroup directory fd: O_RDONLY is accepted by CLONE_INTO_CGROUP.
    let cgroup = File::open(cgroup_dir).map_err(|error| CgroupError::io(cgroup_dir, error))?;

    // stdin: parent-owned pipe (Go-gate) or /dev/null. Both wrappers stay alive
    // until after the clone so the raw fds remain valid.
    let mut stdin_keep: Option<File> = None;
    let stdin_child = if spec.stdin_pipe {
        let (read_end, write_end) = pipe_cloexec()?;
        // SAFETY: `read_end`/`write_end` are freshly created owned descriptors.
        stdin_keep = Some(unsafe { File::from_raw_fd(write_end) });
        unsafe { File::from_raw_fd(read_end) }
    } else {
        File::open("/dev/null").map_err(|error| CgroupError::io("/dev/null", error))?
    };
    let stdin_fd = stdin_child.as_raw_fd();

    // stdout / stderr: append to the caller-provided logs (same path or
    // stderr=None merges into stdout), otherwise inherit.
    let stdout_file = match &spec.stdout_log {
        Some(path) => Some(open_log(path)?),
        None => None,
    };
    let stderr_file = match (&spec.stderr_log, &stdout_file) {
        (Some(path), Some(stdout)) if Some(path) == spec.stdout_log.as_ref() => Some(
            stdout
                .try_clone()
                .map_err(|error| CgroupError::io(path, error))?,
        ),
        (Some(path), _) => Some(open_log(path)?),
        (None, Some(stdout)) => Some(
            stdout
                .try_clone()
                .map_err(|error| CgroupError::io(cgroup_dir, error))?,
        ),
        (None, None) => None,
    };
    let stdout_fd = stdout_file.as_ref().map_or(-1, File::as_raw_fd);
    let stderr_fd = stderr_file.as_ref().map_or(-1, |file| file.as_raw_fd());

    // CLOEXEC error pipe: a successful execve closes the write end (parent
    // reads EOF); an execve failure writes the real errno first.
    let (error_read_raw, error_write_raw) = pipe_cloexec()?;

    let plan = ChildPlan {
        program: program.as_ptr(),
        argv: argv_ptrs.as_ptr(),
        envp: envp_ptrs.as_ptr(),
        cwd: cwd.as_ref().map_or(std::ptr::null(), |cwd| cwd.as_ptr()),
        stdin_fd,
        stdout_fd,
        stderr_fd,
        error_fd: error_write_raw,
        // SAFETY: getpid takes no arguments and has no side effects.
        parent_pid: spec.pdeathsig.then(|| unsafe { libc::getpid() }),
        fd_limit: fd_limit(),
    };
    let args = CloneArgs {
        flags: CLONE_INTO_CGROUP,
        exit_signal: libc::SIGCHLD as u64,
        cgroup: cgroup.as_raw_fd() as u64,
        ..Default::default()
    };

    // SAFETY: `args` points at a fully initialised clone_args and the size is
    // exactly its size. The child only runs `child_exec` and never returns, so
    // no destructor or allocator runs in the child.
    let pid_raw = loop {
        // SAFETY: `args` points to a valid `CloneArgs` struct of the exact passed size.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_clone3,
                std::ptr::addr_of!(args),
                std::mem::size_of::<CloneArgs>(),
            )
        };
        if rc < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        break rc;
    };

    if pid_raw == 0 {
        // SAFETY: forked child context; only async-signal-safe operations.
        unsafe { child_exec(&plan) }
    }

    // Capture clone3's errno before any close changes the thread's errno.
    let clone_error = (pid_raw < 0).then(std::io::Error::last_os_error);
    // Parent: close the child-side descriptors before observing the exec pipe.
    drop(stdin_child);
    let error_read = unsafe { File::from_raw_fd(error_read_raw) };
    close_raw(error_write_raw);
    if let Some(error) = clone_error {
        let errno = error.raw_os_error().unwrap_or(0);
        drop(error_read);
        drop(cgroup);
        if matches!(
            errno,
            libc::ENOSYS | libc::EINVAL | libc::EPERM | libc::EACCES | libc::EOPNOTSUPP
        ) {
            return Ok(Clone3Attempt::Unsupported {
                errno,
                message: error.to_string(),
            });
        }
        return Err(CgroupError::Spawn(format!("clone3 failed: {error}")));
    }
    let pid = u32::try_from(pid_raw)
        .map_err(|_| CgroupError::Spawn("clone3 returned an invalid pid".to_owned()))?;
    drop(cgroup);

    // EOF on the CLOEXEC pipe means execve succeeded.
    match read_exec_error(error_read) {
        Ok(None) => {}
        Ok(Some(error)) => {
            reap_failed_spawn(pid);
            return Err(CgroupError::Spawn(format!(
                "execve {} failed: {error}",
                spec.program.display()
            )));
        }
        Err(error) => {
            reap_failed_spawn(pid);
            return Err(error);
        }
    }

    Ok(Clone3Attempt::Spawned(SpawnedProcess {
        pid,
        child: None,
        stdin: stdin_keep.map(SpawnedStdin::Pipe),
        method: SpawnMethod::CloneInto,
        fallback_errno: None,
    }))
}

/// Async-signal-safe child tail: redirect fds, `setsid`, `chdir`, `execve`,
/// reporting the real errno through the CLOEXEC pipe on failure.
///
/// # Safety
/// Must only be called in the forked child of `clone3`; never returns.
unsafe fn child_exec(plan: &ChildPlan) -> ! {
    if let Some(parent_pid) = plan.parent_pid {
        if set_parent_death_signal(parent_pid).is_err() {
            fail(plan.error_fd, 126);
        }
    }
    if libc::setsid() < 0 {
        fail(plan.error_fd, 126);
    }
    if plan.stdin_fd >= 0 && libc::dup2(plan.stdin_fd, libc::STDIN_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if plan.stdout_fd >= 0 && libc::dup2(plan.stdout_fd, libc::STDOUT_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if plan.stderr_fd >= 0 && libc::dup2(plan.stderr_fd, libc::STDERR_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if mark_inherited_fds_cloexec(plan.fd_limit).is_err() {
        fail(plan.error_fd, 126);
    }
    if !plan.cwd.is_null() && libc::chdir(plan.cwd) != 0 {
        fail(plan.error_fd, 126);
    }
    libc::execve(plan.program, plan.argv, plan.envp);
    fail(plan.error_fd, 127)
}

/// Install SIGKILL on parent death and check whether the parent already vanished.
///
/// SAFETY: called only in a forked child before exec.
pub(super) unsafe fn set_parent_death_signal(parent_pid: libc::pid_t) -> std::io::Result<()> {
    if libc::prctl(
        libc::PR_SET_PDEATHSIG,
        libc::SIGKILL as libc::c_ulong,
        0 as libc::c_ulong,
        0 as libc::c_ulong,
        0 as libc::c_ulong,
    ) < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    if libc::getppid() != parent_pid {
        *libc::__errno_location() = libc::ESRCH;
        return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
    }
    Ok(())
}

pub(super) fn fd_limit() -> RawFd {
    static LIMIT: std::sync::OnceLock<RawFd> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::fs::read_to_string("/proc/sys/fs/nr_open")
            .ok()
            .and_then(|text| text.trim().parse().ok())
            .filter(|limit| *limit >= 3)
            .unwrap_or(1_048_576)
    })
}

/// Mark everything above stderr CLOEXEC, preserving the exec-error pipe
/// until exec succeeds. Older kernels use only fcntl in the child.
///
/// SAFETY: called only in a forked child before exec.
pub(super) unsafe fn mark_inherited_fds_cloexec(fd_limit: RawFd) -> std::io::Result<()> {
    const CLOSE_RANGE_CLOEXEC: libc::c_uint = 1 << 2;
    if libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, CLOSE_RANGE_CLOEXEC) == 0 {
        return Ok(());
    }
    for fd in 3..fd_limit {
        if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(error);
            }
        }
    }
    Ok(())
}

fn reap_failed_spawn(pid: u32) {
    let _ = crate::linux::spawn::kill_pid(pid);
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return;
    };
    loop {
        // SAFETY: pid identifies the child just created by clone3. We only
        // need to reap it, so no status storage is required.
        if unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) } >= 0
            || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
        {
            break;
        }
    }
}

/// Write the current `errno` to the CLOEXEC error pipe then `_exit`.
///
/// # Safety
/// Forked-child only; `error_fd` must be a valid writable descriptor.
unsafe fn fail(error_fd: RawFd, code: i32) -> ! {
    let errno = *libc::__errno_location();
    let _ = libc::write(
        error_fd,
        std::ptr::addr_of!(errno).cast::<libc::c_void>(),
        std::mem::size_of_val(&errno),
    );
    libc::_exit(code)
}

fn pipe_cloexec() -> CgroupResult<(RawFd, RawFd)> {
    let mut fds = [0i32; 2];
    // SAFETY: `fds` is a valid two-element array for pipe2(2).
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc < 0 {
        return Err(CgroupError::io(
            std::path::PathBuf::from("pipe2"),
            std::io::Error::last_os_error(),
        ));
    }
    Ok((fds[0], fds[1]))
}

fn open_log(path: &Path) -> CgroupResult<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| CgroupError::io(path, error))
}

fn close_raw(fd: RawFd) {
    if fd >= 0 {
        // SAFETY: owned descriptor created in this module.
        unsafe { libc::close(fd) };
    }
}

/// Read the exec error from the CLOEXEC pipe: `None` means execve succeeded.
fn read_exec_error(mut file: File) -> CgroupResult<Option<std::io::Error>> {
    let mut buffer = [0u8; 4];
    let mut filled = 0usize;
    loop {
        match file.read(&mut buffer[filled..]) {
            Ok(0) if filled == 0 => return Ok(None),
            Ok(0) => {
                return Err(CgroupError::io(
                    "clone3 exec-error pipe",
                    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated exec error"),
                ));
            }
            Ok(read) => {
                filled += read;
                if filled == 4 {
                    let errno = i32::from_ne_bytes(buffer);
                    return Ok(Some(std::io::Error::from_raw_os_error(errno)));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(CgroupError::io("clone3 exec-error pipe", error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CloneArgs;

    #[test]
    fn clone_args_match_linux_version_two_abi() {
        assert_eq!(std::mem::size_of::<CloneArgs>(), 88);
        assert_eq!(std::mem::offset_of!(CloneArgs, exit_signal), 32);
        assert_eq!(std::mem::offset_of!(CloneArgs, cgroup), 80);
    }
}
