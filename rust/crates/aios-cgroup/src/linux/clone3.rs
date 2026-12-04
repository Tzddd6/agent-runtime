//! clone3(CLONE_INTO_CGROUP) launcher with explicit errno. OWNER: cgroup-linux
//!
//! The worker is born directly inside its attempt cgroup: the kernel places the
//! new task in the target cgroup before it ever executes user code, so there is
//! no migrate-after-fork race. The child only performs async-signal-safe work
//! (`setsid`, `dup2`, `chdir`, `execve`, `write`, `_exit`), which makes this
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
    };
    let args = CloneArgs {
        flags: CLONE_INTO_CGROUP,
        exit_signal: libc::SIGCHLD as u64,
        stack: 0,
        stack_size: 0,
        tls: 0,
        set_tid: 0,
        set_tid_size: 0,
        cgroup: cgroup.as_raw_fd() as u64,
    };

    // SAFETY: `args` points at a fully initialised clone_args and the size is
    // exactly its size. The child only runs `child_exec` and never returns, so
    // no destructor or allocator runs in the child.
    let pid_raw = unsafe {
        libc::syscall(
            libc::SYS_clone3,
            std::ptr::addr_of!(args),
            std::mem::size_of::<CloneArgs>(),
        )
    };

    if pid_raw == 0 {
        // SAFETY: forked child context; only async-signal-safe operations.
        unsafe { child_exec(&plan) }
    }

    // Parent: close the child-side descriptors before observing the exec pipe.
    drop(stdin_child);
    let error_read = unsafe { File::from_raw_fd(error_read_raw) };
    close_raw(error_write_raw);
    if pid_raw < 0 {
        let error = std::io::Error::last_os_error();
        let errno = error.raw_os_error().unwrap_or(0);
        drop(error_read);
        drop(cgroup);
        return Ok(Clone3Attempt::Unsupported {
            errno,
            message: error.to_string(),
        });
    }
    let pid = u32::try_from(pid_raw)
        .map_err(|_| CgroupError::Spawn("clone3 returned an invalid pid".to_owned()))?;
    drop(cgroup);

    // EOF on the CLOEXEC pipe means execve succeeded.
    let exec_error = read_exec_error(error_read)?;
    if let Some(error) = exec_error {
        let _ = crate::linux::spawn::kill_pid(pid);
        return Err(CgroupError::Spawn(format!(
            "execve {} failed: {error}",
            spec.program.display()
        )));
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
    let _ = libc::setsid();
    if plan.stdin_fd >= 0 && libc::dup2(plan.stdin_fd, libc::STDIN_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if plan.stdout_fd >= 0 && libc::dup2(plan.stdout_fd, libc::STDOUT_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if plan.stderr_fd >= 0 && libc::dup2(plan.stderr_fd, libc::STDERR_FILENO) < 0 {
        fail(plan.error_fd, 126);
    }
    if !plan.cwd.is_null() && libc::chdir(plan.cwd) != 0 {
        fail(plan.error_fd, 126);
    }
    libc::execve(plan.program, plan.argv, plan.envp);
    fail(plan.error_fd, 127)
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
            Ok(0) => return Ok(None),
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
