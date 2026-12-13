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
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

mod controller;
pub(crate) use controller::{Controller, ZygoteObservation};
mod python;
mod zip;
pub use crate::oneshot::OneShotProbe;
pub use python::PythonPaths;

const MAX_CONTROL_BYTES: u64 = 8192;
const MAX_CHILDREN: usize = 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(5);
const FD_RECEIVE_TIMEOUT: Duration = Duration::from_secs(5);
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

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OneShotProfile {
    Zip,
    Judge,
}

impl OneShotProfile {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Zip => "zip",
            Self::Judge => "judge",
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Spawn {
        cgroup: PathBuf,
        socket: PathBuf,
    },
    SpawnOneshot {
        profile: OneShotProfile,
        cgroup: PathBuf,
        cwd: PathBuf,
        log: PathBuf,
        ticket: PathBuf,
        result: PathBuf,
        #[serde(default)]
        probe: Option<OneShotProbe>,
        #[serde(default)]
        zip_policy: Option<Box<SandboxPolicy>>,
    },
    Poll {
        pid: i32,
        starttime: Option<u64>,
    },
    Stats,
    Shutdown,
}

#[derive(Debug, PartialEq, Eq)]
enum PollResult {
    Running,
    Exited(i32),
    Unknown,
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
    child_starttimes: BTreeMap<Pid, u64>,
    exited: VecDeque<(Pid, i32, u64)>,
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
        child_starttimes: BTreeMap::new(),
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
        let response = match parse_command(&line) {
            Ok(Command::Spawn { cgroup, socket }) => match pool.spawn(&cgroup, &socket) {
                Ok(pid) => serde_json::json!({
                    "ok": true, "pid": pid.as_raw(), "mechanism": mechanism,
                }),
                Err(error) => serde_json::json!({
                    "ok": false, "error": error.to_string(), "errno": error.raw_os_error(),
                }),
            },
            Ok(Command::SpawnOneshot {
                profile,
                cgroup,
                cwd,
                log,
                ticket,
                result,
                probe,
                zip_policy,
            }) => {
                if pool.python.is_none() {
                    serde_json::json!({
                        "ok": false, "error": "spawn_oneshot requires a Python zygote template",
                    })
                } else {
                    if !reader.buffer().is_empty() {
                        return Err(invalid(
                            "Zygote control stream prefetched bytes before the descriptor handshake",
                        ));
                    }
                    write_event(
                        &mut writer,
                        &serde_json::json!({"ok": true, "awaiting_fd": true}),
                    )?;
                    match receive_control_fd() {
                        Ok(gate) => match pool.spawn_oneshot(
                            profile, &cgroup, &cwd, &log, &ticket, &result, probe, zip_policy, gate,
                        ) {
                            Ok((pid, starttime)) => serde_json::json!({
                                "ok": true, "pid": pid.as_raw(), "starttime": starttime,
                                "mechanism": mechanism, "mode": "zygote_oneshot",
                            }),
                            Err(error) => serde_json::json!({
                                "ok": false, "error": error.to_string(),
                                "errno": error.raw_os_error(),
                            }),
                        },
                        Err(error) => serde_json::json!({
                            "ok": false, "error": error.to_string(),
                            "errno": error.raw_os_error(),
                        }),
                    }
                }
            }
            Ok(Command::Poll { pid, starttime }) => {
                match pool.poll_child(Pid::from_raw(pid), starttime) {
                    PollResult::Running => serde_json::json!({"ok": true, "exit": null}),
                    PollResult::Exited(code) => serde_json::json!({"ok": true, "exit": code}),
                    PollResult::Unknown => {
                        serde_json::json!({"ok": false, "error": "Unknown zygote child"})
                    }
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
        if self
            .python
            .as_ref()
            .is_some_and(|python| python.role.is_some())
        {
            return Err(invalid("One-shot template cannot serve resident workers"));
        }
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
            self.remember_exit(pid, status, 0);
            return Err(io::Error::new(
                error.kind(),
                format!("Zygote child never became ready: {error}"),
            ));
        }
        if marker != [b'R'] {
            let _ = kill(pid, Signal::SIGKILL);
            let status = wait_reaped(pid)?;
            self.remember_exit(pid, status, 0);
            return Err(invalid("Invalid zygote readiness marker"));
        }
        let starttime = match process_start_time(pid) {
            Ok(starttime) => starttime,
            Err(error) => {
                let _ = kill(pid, Signal::SIGKILL);
                let status = wait_reaped(pid)?;
                self.remember_exit(pid, status, 0);
                return Err(error);
            }
        };
        self.exited.retain(|(child, _, _)| *child != pid);
        self.children.insert(pid);
        self.child_starttimes.insert(pid, starttime);
        self.stats.ready_workers = self.children.len() as u32;
        Ok(pid)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_oneshot(
        &mut self,
        profile: OneShotProfile,
        target: &Path,
        cwd: &Path,
        log_path: &Path,
        ticket: &Path,
        result: &Path,
        probe: Option<OneShotProbe>,
        zip_policy: Option<Box<SandboxPolicy>>,
        gate: OwnedFd,
    ) -> io::Result<(Pid, u64)> {
        let python = self
            .python
            .as_ref()
            .ok_or_else(|| invalid("spawn_oneshot requires a Python zygote template"))?;
        if python
            .role
            .is_some_and(|role| role != profile || probe.is_some())
            || (python.role == Some(OneShotProfile::Zip)) != zip_policy.is_some()
        {
            return Err(invalid(
                "One-shot profile or ZIP policy does not match template",
            ));
        }
        if zip_policy.is_some()
            && std::env::var_os(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref()
                != Some(std::ffi::OsStr::new("1"))
        {
            return Err(invalid("ZIP template requires namespace sandbox opt-in"));
        }
        if self.children.len() >= MAX_CHILDREN {
            return Err(io::Error::other("Zygote worker limit exhausted"));
        }
        let target = delegated_target(&self.root, target)?;
        let group = open_cgroup(&target)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)?;
        let parent = getpid();
        let (mut ready_rx, ready_tx) = UnixStream::pair()?;
        ready_rx.set_read_timeout(Some(READY_TIMEOUT))?;
        ensure_single_thread()?;
        let args = CloneArgs {
            flags: CLONE_INTO_CGROUP,
            exit_signal: libc::SIGCHLD as u64,
            cgroup: group.as_raw_fd() as u64,
            ..CloneArgs::default()
        };
        python.before_fork();
        // SAFETY: the dedicated zygote is single-threaded and uses fork
        // semantics with the caller's stack; no VM-sharing flags are set.
        let raw = unsafe {
            libc::syscall(
                libc::SYS_clone3,
                std::ptr::addr_of!(args),
                std::mem::size_of::<CloneArgs>(),
            )
        };
        let clone_error = (raw < 0).then(io::Error::last_os_error);
        if raw != 0 {
            python.after_fork_parent();
        }
        if let Some(error) = clone_error {
            return Err(error);
        }
        drop(group);
        if raw == 0 {
            drop(ready_rx);
            python.after_fork_child();
            let result = self.serve_oneshot_child(
                parent, profile, cwd, ticket, result, probe, zip_policy, gate, log, ready_tx,
            );
            if let Err(error) = &result {
                eprintln!("aios-worker zygote one-shot child: {error}");
            }
            // SAFETY: the child must never unwind or run the parent's pool drop.
            unsafe { libc::_exit(result.unwrap_or(2)) };
        }
        drop(gate);
        drop(log);
        drop(ready_tx);
        let pid = Pid::from_raw(raw as i32);
        self.stats.cow_forks_total = self.stats.cow_forks_total.saturating_add(1);
        let mut marker = [0; 1];
        if let Err(error) = ready_rx.read_exact(&mut marker) {
            let _ = kill(pid, Signal::SIGKILL);
            let status = wait_reaped(pid)?;
            self.remember_exit(pid, status, 0);
            return Err(io::Error::new(
                error.kind(),
                format!("Zygote one-shot child never became ready: {error}"),
            ));
        }
        if marker != [b'R'] {
            let _ = kill(pid, Signal::SIGKILL);
            let status = wait_reaped(pid)?;
            self.remember_exit(pid, status, 0);
            return Err(invalid("Invalid zygote one-shot readiness marker"));
        }
        let starttime = match process_start_time(pid) {
            Ok(starttime) => starttime,
            Err(error) => {
                let _ = kill(pid, Signal::SIGKILL);
                let status = wait_reaped(pid)?;
                self.remember_exit(pid, status, 0);
                return Err(error);
            }
        };
        self.exited.retain(|(child, _, _)| *child != pid);
        self.children.insert(pid);
        self.child_starttimes.insert(pid, starttime);
        self.stats.ready_workers = self.children.len() as u32;
        Ok((pid, starttime))
    }

    #[allow(clippy::too_many_arguments)]
    fn serve_oneshot_child(
        &self,
        parent: Pid,
        profile: OneShotProfile,
        cwd: &Path,
        ticket: &Path,
        result: &Path,
        probe: Option<OneShotProbe>,
        zip_policy: Option<Box<SandboxPolicy>>,
        gate: OwnedFd,
        mut log: File,
        mut ready: UnixStream,
    ) -> io::Result<i32> {
        set_pdeathsig(Signal::SIGKILL)?;
        if getppid() != parent {
            return Err(io::Error::other(
                "Zygote controller exited during one-shot startup",
            ));
        }
        dup2(gate.as_raw_fd(), libc::STDIN_FILENO)?;
        dup2(log.as_raw_fd(), libc::STDOUT_FILENO)?;
        dup2(log.as_raw_fd(), libc::STDERR_FILENO)?;
        if probe == Some(OneShotProbe::HangBeforeReady) {
            log.write_all(b"oneshot-stalled-before-ready\n")?;
            log.flush()?;
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
        ready.write_all(b"R")?;
        ready.flush()?;
        drop(ready);
        drop(gate);
        drop(log);
        close_fds_above_stderr()?;
        std::env::set_current_dir(cwd)?;
        let python = self
            .python
            .as_ref()
            .ok_or_else(|| invalid("Python one-shot template is unavailable"))?;
        if let Some(policy) = zip_policy {
            return Ok(zip::run(python, parent, cwd, ticket, result, *policy));
        }
        let sandbox = sandbox(&self.policy)?;
        set_pdeathsig(Signal::SIGKILL)?;
        if getppid() != parent {
            return Err(io::Error::other(
                "Zygote controller exited during one-shot sandbox setup",
            ));
        }
        python.serve_oneshot(ticket, result, profile.as_str(), probe, &sandbox)?;
        Ok(0)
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

    fn poll_child(&self, pid: Pid, starttime: Option<u64>) -> PollResult {
        if self.children.contains(&pid)
            && starttime
                .is_none_or(|expected| self.child_starttimes.get(&pid).copied() == Some(expected))
        {
            return PollResult::Running;
        }
        if let Some((_, code, _)) = self.exited.iter().find(|(child, _, observed)| {
            *child == pid && starttime.is_none_or(|expected| *observed == expected)
        }) {
            return PollResult::Exited(*code);
        }
        PollResult::Unknown
    }

    fn reap(&mut self) -> io::Result<()> {
        let mut exited = Vec::new();
        for &pid in &self.children {
            match waitpid(pid, Some(WaitPidFlag::WNOHANG))? {
                WaitStatus::Exited(_, status) => {
                    exited.push((pid, status, self.child_starttimes.remove(&pid).unwrap_or(0)));
                }
                WaitStatus::Signaled(_, signal, _) => {
                    exited.push((
                        pid,
                        -(signal as i32),
                        self.child_starttimes.remove(&pid).unwrap_or(0),
                    ));
                }
                _ => {}
            }
        }
        for (pid, code, starttime) in exited {
            self.children.remove(&pid);
            self.remember_exit(pid, code, starttime);
        }
        self.stats.ready_workers = self.children.len() as u32;
        Ok(())
    }

    fn remember_exit(&mut self, pid: Pid, code: i32, starttime: u64) {
        self.stats.reclaimed_total = self.stats.reclaimed_total.saturating_add(1);
        if self.exited.len() == MAX_CHILDREN {
            self.exited.pop_front();
        }
        self.exited.push_back((pid, code, starttime));
    }

    fn stop_all(&mut self) {
        let children = std::mem::take(&mut self.children);
        let starttimes = std::mem::take(&mut self.child_starttimes);
        for &pid in &children {
            let _ = kill(pid, Signal::SIGKILL);
        }
        for pid in children {
            if let Ok(status) = wait_reaped(pid) {
                self.remember_exit(pid, status, starttimes.get(&pid).copied().unwrap_or(0));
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

fn receive_control_fd() -> io::Result<OwnedFd> {
    // SAFETY: stdin is the UnixStream control socket installed by Controller.
    // The wrapper is deliberately forgotten so it never closes descriptor 0.
    let control = unsafe { UnixStream::from_raw_fd(libc::STDIN_FILENO) };
    let result = (|| {
        control.set_read_timeout(Some(FD_RECEIVE_TIMEOUT))?;
        let received = (|| {
            let peer = aios_ipc::unix_fd::peer_credentials(&control)?;
            aios_ipc::unix_fd::receive_fd(&control, peer)
        })();
        let _ = control.set_read_timeout(None);
        received
    })();
    std::mem::forget(control);
    result
}

fn close_fds_above_stderr() -> io::Result<()> {
    // SAFETY: close_range only affects this forked child and takes plain integers.
    let result = unsafe { libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn process_start_time(pid: Pid) -> io::Result<u64> {
    let path = format!("/proc/{pid}/stat");
    let stat = fs::read_to_string(path)?;
    parse_start_time(&stat)
}

fn parse_start_time(stat: &str) -> io::Result<u64> {
    let (_, fields) = stat
        .rsplit_once(')')
        .ok_or_else(|| invalid("Malformed worker stat document"))?;
    fields
        .split_whitespace()
        .nth(19)
        .ok_or_else(|| invalid("Worker stat document lacks starttime"))?
        .parse()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn parse_command(line: &[u8]) -> io::Result<Command> {
    if line.len() as u64 > MAX_CONTROL_BYTES || line.last() != Some(&b'\n') {
        return Err(invalid(
            "Zygote control frame exceeds its bound or is incomplete",
        ));
    }
    serde_json::from_slice(line).map_err(Into::into)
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

    fn test_pool() -> Pool {
        Pool {
            root: PathBuf::from("/unused"),
            policy: SandboxPolicy::default(),
            null: OpenOptions::new()
                .read(true)
                .write(true)
                .open("/dev/null")
                .unwrap(),
            python: None,
            children: BTreeSet::new(),
            child_starttimes: BTreeMap::new(),
            exited: VecDeque::new(),
            stats: ZygotePoolStats::default(),
        }
    }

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

    #[test]
    fn parses_strict_spawn_oneshot_frame() {
        let frame = br#"{"op":"spawn_oneshot","profile":"judge","cgroup":"/cg","cwd":"/work","log":"/worker.log","ticket":"/ticket","result":"/result","probe":"ping"}
"#;
        match parse_command(frame).unwrap() {
            Command::SpawnOneshot {
                profile,
                cgroup,
                cwd,
                log,
                ticket,
                result,
                probe,
                zip_policy,
            } => {
                assert_eq!(profile, OneShotProfile::Judge);
                assert_eq!(cgroup, PathBuf::from("/cg"));
                assert_eq!(cwd, PathBuf::from("/work"));
                assert_eq!(log, PathBuf::from("/worker.log"));
                assert_eq!(ticket, PathBuf::from("/ticket"));
                assert_eq!(result, PathBuf::from("/result"));
                assert_eq!(probe, Some(OneShotProbe::Ping));
                assert!(zip_policy.is_none());
            }
            _ => panic!("spawn_oneshot frame parsed as another command"),
        }
    }

    #[test]
    fn rejects_unknown_oneshot_fields_and_profiles() {
        let unknown = br#"{"op":"spawn_oneshot","profile":"zip","cgroup":"/cg","cwd":"/work","log":"/log","ticket":"/ticket","result":"/result","extra":1}
"#;
        assert!(parse_command(unknown).is_err());
        let profile = br#"{"op":"spawn_oneshot","profile":"other","cgroup":"/cg","cwd":"/work","log":"/log","ticket":"/ticket","result":"/result"}
"#;
        assert!(parse_command(profile).is_err());
    }

    #[test]
    fn rejects_incomplete_and_oversized_control_frames() {
        assert!(parse_command(br#"{"op":"stats"}"#).is_err());
        let mut oversized = vec![b' '; MAX_CONTROL_BYTES as usize + 1];
        oversized.push(b'\n');
        assert!(parse_command(&oversized).is_err());
    }

    #[test]
    fn poll_rejects_a_reused_pid_with_a_different_starttime() {
        let mut pool = test_pool();
        let pid = Pid::from_raw(42);
        pool.children.insert(pid);
        pool.child_starttimes.insert(pid, 100);
        assert_eq!(pool.poll_child(pid, Some(99)), PollResult::Unknown);
        assert_eq!(pool.poll_child(pid, Some(100)), PollResult::Running);
        pool.children.remove(&pid);
        pool.exited.push_back((pid, 7, 100));
        assert_eq!(pool.poll_child(pid, Some(99)), PollResult::Unknown);
        assert_eq!(pool.poll_child(pid, Some(100)), PollResult::Exited(7));
    }

    #[test]
    fn starttime_parser_handles_spaces_and_parentheses_in_comm() {
        let mut fields = vec!["0"; 20];
        fields[0] = "S";
        fields[19] = "12345";
        let stat = format!("42 (worker ) name) {}", fields.join(" "));
        assert_eq!(parse_start_time(&stat).unwrap(), 12_345);
    }

    #[test]
    fn legacy_poll_frame_keeps_optional_starttime() {
        match parse_command(
            br#"{"op":"poll","pid":42}
"#,
        )
        .unwrap()
        {
            Command::Poll { pid, starttime } => {
                assert_eq!(pid, 42);
                assert_eq!(starttime, None);
            }
            _ => panic!("poll frame parsed as another command"),
        }
        match parse_command(
            br#"{"op":"poll","pid":42,"starttime":99}
"#,
        )
        .unwrap()
        {
            Command::Poll { pid, starttime } => {
                assert_eq!(pid, 42);
                assert_eq!(starttime, Some(99));
            }
            _ => panic!("poll frame parsed as another command"),
        }
    }
}
