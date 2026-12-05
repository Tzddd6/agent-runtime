//! Linux single-threaded, copy-on-write resident worker launcher.
//!
//! The zygote is a dedicated trusted controller process. It loads worker code
//! before handing any request to children. A child is born in its delegated
//! cgroup, closes the inherited control channel, and applies the same sandbox
//! policy as a cold resident before accepting the public protocol.

#![allow(unsafe_code)]

use aios_proto::{SandboxPolicy, SandboxReport, ZygotePoolStats};
use nix::fcntl::OFlag;
use nix::sys::prctl::set_pdeathsig;
use nix::sys::signal::{kill, Signal};
use nix::sys::statfs::{fstatfs, CGROUP2_SUPER_MAGIC};
use nix::sys::wait::{waitpid, WaitPidFlag, WaitStatus};
use nix::unistd::{dup2, getpid, getppid, Pid};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

mod controller;
pub(crate) use controller::Controller;
mod python;
pub use python::PythonPaths;

const MAX_CONTROL_BYTES: u64 = 8192;
const MAX_CHILDREN: usize = 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(5);
const CLONE_INTO_CGROUP: u64 = 1 << 33;

/// The Linux UAPI layout through CLONE_ARGS_SIZE_VER2.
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

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Spawn { cgroup: PathBuf, socket: PathBuf },
    Poll { pid: i32 },
    Stats,
    Shutdown,
}

#[derive(Serialize)]
struct Ready<'a> {
    ready: u32,
    mechanism: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sandbox: Option<&'a SandboxReport>,
}

struct Pool {
    root: PathBuf,
    policy: SandboxPolicy,
    null: File,
    python: Option<python::Interpreter>,
    children: BTreeSet<Pid>,
    exited: VecDeque<(Pid, i32)>,
    stats: ZygotePoolStats,
}

pub fn serve(root: &Path, policy: SandboxPolicy, paths: Option<PythonPaths<'_>>) -> io::Result<()> {
    let root = root.canonicalize()?;
    open_cgroup(&root)?;
    let mut pool = Pool {
        root,
        policy,
        null: OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/null")?,
        python: paths.map(python::Interpreter::load).transpose()?,
        children: BTreeSet::new(),
        exited: VecDeque::new(),
        stats: ZygotePoolStats::default(),
    };
    // Warm the native dispatch, parser and response serializer using only a
    // built-in request. Never execute a tenant request in the template.
    if pool.python.is_none() {
        crate::daemon::warm_resident()?;
    }
    let mechanism = pool.mechanism();
    let mut reader = io::BufReader::new(io::stdin());
    let mut writer = io::stdout();
    write_event(
        &mut writer,
        &Ready {
            ready: std::process::id(),
            mechanism,
            sandbox: None,
        },
    )?;
    loop {
        let mut line = Vec::new();
        let read = (&mut reader)
            .take(MAX_CONTROL_BYTES + 1)
            .read_until(b'\n', &mut line)?;
        if read == 0 {
            return Ok(());
        }
        if read as u64 > MAX_CONTROL_BYTES || line.last() != Some(&b'\n') {
            return Err(invalid(
                "Zygote control frame exceeds its bound or is incomplete",
            ));
        }
        pool.reap()?;
        let response = match serde_json::from_slice(&line) {
            Ok(Command::Spawn { cgroup, socket }) => match pool.spawn(&cgroup, &socket) {
                Ok(pid) => serde_json::json!({
                    "ok": true, "pid": pid.as_raw(), "mechanism": mechanism,
                }),
                Err(error) => serde_json::json!({
                    "ok": false, "error": error.to_string(), "errno": error.raw_os_error(),
                }),
            },
            Ok(Command::Poll { pid }) => {
                let pid = Pid::from_raw(pid);
                if pool.children.contains(&pid) {
                    serde_json::json!({"ok": true, "exit": null})
                } else if let Some((_, code)) = pool.exited.iter().find(|(child, _)| *child == pid)
                {
                    serde_json::json!({"ok": true, "exit": code})
                } else {
                    serde_json::json!({"ok": false, "error": "Unknown zygote child"})
                }
            }
            Ok(Command::Stats) => serde_json::json!({"ok": true, "stats": pool.stats}),
            Ok(Command::Shutdown) => {
                pool.stop_all();
                write_event(
                    &mut writer,
                    &serde_json::json!({"ok": true, "stats": pool.stats}),
                )?;
                return Ok(());
            }
            Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
        };
        write_event(&mut writer, &response)?;
    }
}

impl Pool {
    fn mechanism(&self) -> &'static str {
        if self.python.is_some() {
            "python_cow_clone3"
        } else {
            "native_cow_clone3"
        }
    }

    fn spawn(&mut self, target: &Path, socket: &Path) -> io::Result<Pid> {
        if self.children.len() >= MAX_CHILDREN {
            return Err(io::Error::other("Zygote worker limit exhausted"));
        }
        let target = delegated_target(&self.root, target)?;
        let group = open_cgroup(&target)?;
        let parent = getpid();
        let (mut ready_rx, mut ready_tx) = UnixStream::pair()?;
        ready_rx.set_read_timeout(Some(READY_TIMEOUT))?;
        ensure_single_thread()?;
        let args = CloneArgs {
            flags: CLONE_INTO_CGROUP,
            exit_signal: libc::SIGCHLD as u64,
            cgroup: group.as_raw_fd() as u64,
            ..CloneArgs::default()
        };
        if let Some(python) = &self.python {
            python.before_fork();
        }
        // SAFETY: Linux uses the caller's stack with fork semantics, because no
        // VM-sharing flags are set and stack is zero. This executable has one
        // thread, none of its standard I/O locks is held, and other processes
        // cannot call this private function from an arbitrary Rust runtime.
        let raw = unsafe {
            libc::syscall(
                libc::SYS_clone3,
                std::ptr::addr_of!(args),
                std::mem::size_of::<CloneArgs>(),
            )
        };
        let clone_error = (raw < 0).then(io::Error::last_os_error);
        if raw != 0 {
            if let Some(python) = &self.python {
                python.after_fork_parent();
            }
        }
        if let Some(error) = clone_error {
            return Err(error);
        }
        drop(group);
        if raw == 0 {
            drop(ready_rx);
            let result = self.serve_child(parent, socket, &mut ready_tx);
            if let Err(error) = &result {
                eprintln!("aios-worker zygote child: {error}");
            }
            // SAFETY: the child must never unwind or run the parent's pool drop.
            unsafe { libc::_exit(if result.is_ok() { 0 } else { 2 }) };
        }
        drop(ready_tx);
        let pid = Pid::from_raw(raw as i32);
        self.stats.cow_forks_total = self.stats.cow_forks_total.saturating_add(1);
        let mut marker = [0; 1];
        if let Err(error) = ready_rx.read_exact(&mut marker) {
            let _ = kill(pid, Signal::SIGKILL);
            let status = wait_reaped(pid)?;
            self.remember_exit(pid, status);
            return Err(io::Error::new(
                error.kind(),
                format!("Zygote child never became ready: {error}"),
            ));
        }
        if marker != [b'R'] {
            let _ = kill(pid, Signal::SIGKILL);
            let status = wait_reaped(pid)?;
            self.remember_exit(pid, status);
            return Err(invalid("Invalid zygote readiness marker"));
        }
        self.exited.retain(|(child, _)| *child != pid);
        self.children.insert(pid);
        self.stats.ready_workers = self.children.len() as u32;
        Ok(pid)
    }

    fn serve_child(&self, parent: Pid, socket: &Path, ready: &mut UnixStream) -> io::Result<()> {
        set_pdeathsig(Signal::SIGKILL)?;
        if getppid() != parent {
            return Err(io::Error::other(
                "Zygote controller exited during worker startup",
            ));
        }
        // This worker must never read the template's control requests or write
        // to its reply stream. stderr remains a separate diagnostic stream.
        dup2(self.null.as_raw_fd(), libc::STDIN_FILENO)?;
        dup2(self.null.as_raw_fd(), libc::STDOUT_FILENO)?;
        let sandbox = sandbox(&self.policy)?;
        // Linux can clear parent-death notification after credential changes.
        set_pdeathsig(Signal::SIGKILL)?;
        if getppid() != parent {
            return Err(io::Error::other(
                "Zygote controller exited during sandbox setup",
            ));
        }
        if let Some(python) = &self.python {
            python.after_fork_child();
            python.serve(socket, &sandbox, || ready.write_all(b"R"))
        } else {
            crate::daemon::serve_fresh_unix(socket, &sandbox, || ready.write_all(b"R"))
        }
    }

    fn reap(&mut self) -> io::Result<()> {
        let mut exited = Vec::new();
        for &pid in &self.children {
            match waitpid(pid, Some(WaitPidFlag::WNOHANG))? {
                WaitStatus::Exited(_, status) => exited.push((pid, status)),
                WaitStatus::Signaled(_, signal, _) => exited.push((pid, -(signal as i32))),
                _ => {}
            }
        }
        for (pid, code) in exited {
            self.children.remove(&pid);
            self.remember_exit(pid, code);
        }
        self.stats.ready_workers = self.children.len() as u32;
        Ok(())
    }

    fn remember_exit(&mut self, pid: Pid, code: i32) {
        self.stats.reclaimed_total = self.stats.reclaimed_total.saturating_add(1);
        if self.exited.len() == MAX_CHILDREN {
            self.exited.pop_front();
        }
        self.exited.push_back((pid, code));
    }

    fn stop_all(&mut self) {
        let children = std::mem::take(&mut self.children);
        for &pid in &children {
            let _ = kill(pid, Signal::SIGKILL);
        }
        for pid in children {
            if let Ok(status) = wait_reaped(pid) {
                self.remember_exit(pid, status);
            }
        }
        self.stats.ready_workers = 0;
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop_all();
    }
}

pub fn cold_resident(
    root: &Path,
    target: &Path,
    socket: &Path,
    policy: &SandboxPolicy,
    paths: Option<PythonPaths<'_>>,
) -> io::Result<()> {
    let target = delegated_target(&root.canonicalize()?, target)?;
    let cgroup = open_cgroup(&target)?;
    // Access the authenticated cgroup inode rather than following the original
    // path again if a controller concurrently renames it.
    let members = PathBuf::from(format!("/proc/self/fd/{}/cgroup.procs", cgroup.as_raw_fd()));
    let pid = std::process::id().to_string();
    fs::write(&members, &pid)?;
    if !fs::read_to_string(&members)?
        .lines()
        .any(|line| line == pid)
    {
        return Err(io::Error::other(
            "Cold worker cgroup enrollment did not verify",
        ));
    }
    drop(cgroup);
    let sandbox = sandbox(policy)?;
    let ready = || {
        write_event(
            &mut io::stdout(),
            &Ready {
                ready: std::process::id(),
                mechanism: if paths.is_some() {
                    "python_cold_exec_cgroup_migration"
                } else {
                    "native_cold_exec_cgroup_migration"
                },
                sandbox: Some(&sandbox),
            },
        )
    };
    if let Some(paths) = paths {
        python::Interpreter::load(paths)?.serve(socket, &sandbox, ready)
    } else {
        crate::daemon::serve_fresh_unix(socket, &sandbox, ready)
    }
}

fn delegated_target(root: &Path, path: &Path) -> io::Result<PathBuf> {
    let target = path.canonicalize()?;
    if target == root || !target.starts_with(root) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Zygote worker must use a delegated descendant cgroup",
        ));
    }
    Ok(target)
}

fn open_cgroup(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW).bits())
        .open(path)?;
    if fstatfs(&file)?.filesystem_type() != CGROUP2_SUPER_MAGIC {
        return Err(invalid("Zygote requires cgroup v2"));
    }
    Ok(file)
}

fn ensure_single_thread() -> io::Result<()> {
    if fs::read_dir("/proc/self/task")?.count() != 1 {
        return Err(io::Error::other(
            "Cannot clone from a multi-threaded zygote",
        ));
    }
    Ok(())
}

fn wait_reaped(pid: Pid) -> io::Result<i32> {
    loop {
        match waitpid(pid, None) {
            Ok(WaitStatus::Exited(_, status)) => return Ok(status),
            Ok(WaitStatus::Signaled(_, signal, _)) => return Ok(-(signal as i32)),
            Ok(_) | Err(nix::errno::Errno::EINTR) => {}
            Err(error) => return Err(error.into()),
        }
    }
}

fn sandbox(policy: &SandboxPolicy) -> io::Result<SandboxReport> {
    aios_cgroup::apply_sandbox(policy).map_err(io::Error::other)
}

fn write_event(writer: &mut impl Write, event: &impl Serialize) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, event)?;
    writeln!(writer)?;
    writer.flush()
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clone_args_matches_kernel_uapi() {
        assert_eq!(std::mem::size_of::<CloneArgs>(), 88);
        assert_eq!(std::mem::offset_of!(CloneArgs, exit_signal), 32);
        assert_eq!(std::mem::offset_of!(CloneArgs, cgroup), 80);
    }

    #[test]
    fn foreign_paths_and_non_cgroup_directories_are_rejected() {
        let temporary = tempfile::tempdir().unwrap();
        assert!(open_cgroup(temporary.path()).is_err());
        assert!(delegated_target(temporary.path(), Path::new("/")).is_err());
        assert!(delegated_target(temporary.path(), temporary.path()).is_err());
    }
}
