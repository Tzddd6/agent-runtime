//! Private control channel owned by the resident worker supervisor.

use aios_proto::SandboxPolicy;
use parking_lot::Mutex;
use serde::Deserialize;
use std::io::{self, BufRead, BufReader, Read};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use super::{invalid, write_event, OneShotProbe, OneShotProfile, PythonPaths, MAX_CONTROL_BYTES};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(8);

struct Process {
    child: Child,
    wire: BufReader<UnixStream>,
}

#[derive(Clone)]
pub(crate) struct Controller {
    process: Arc<Mutex<Option<Process>>>,
}

#[derive(Deserialize)]
struct Ready {
    ready: u32,
    mechanism: String,
}

#[derive(Deserialize)]
struct Reply {
    ok: bool,
    pid: Option<u32>,
    starttime: Option<u64>,
    exit: Option<i32>,
    awaiting_fd: Option<bool>,
    error: Option<String>,
    errno: Option<i32>,
}

pub(crate) enum ZygoteObservation {
    Exited(i32),
    Running(aios_cgroup::Pidfd),
}

impl Controller {
    pub(crate) fn start(
        binary: &Path,
        root: &Path,
        backend: &str,
        sandbox: Option<&SandboxPolicy>,
    ) -> io::Result<Self> {
        let (local, remote) = UnixStream::pair()?;
        local.set_read_timeout(Some(CONTROL_TIMEOUT))?;
        local.set_write_timeout(Some(CONTROL_TIMEOUT))?;
        let mut launch = Command::new(binary);
        launch
            .args(["--zygote".as_ref(), root.as_os_str()])
            .env_clear()
            .env("AIOS_BACKEND", backend)
            .stdin(Stdio::from(OwnedFd::from(remote.try_clone()?)))
            .stdout(Stdio::from(OwnedFd::from(remote)));
        if !crate::prewarm_enabled() {
            launch.env("AIOS_NN_DISABLE", "A5");
        }
        if let Some(path) = std::env::var_os("PATH") {
            launch.env("PATH", path);
        }
        if let Some(policy) = sandbox {
            launch.env(crate::SANDBOX_POLICY_ENV, serde_json::to_string(policy)?);
        }
        let child = launch.spawn()?;
        let mut process = Process {
            child,
            wire: BufReader::new(local),
        };
        let ready: Ready = read_reply(&mut process.wire)?;
        if ready.ready != process.child.id() || ready.mechanism != "native_cow_clone3" {
            return Err(invalid("Unexpected native zygote readiness event"));
        }
        Ok(Self {
            process: Arc::new(Mutex::new(Some(process))),
        })
    }

    /// Role-specific templates inherit only the corresponding cold worker's
    /// allow-listed settings, never a request's policy or workspace.
    pub(crate) fn start_oneshot(
        binary: &Path,
        root: &Path,
        paths: PythonPaths<'_>,
        backend: &str,
        env_path: &str,
        role: Option<OneShotProfile>,
    ) -> io::Result<Self> {
        let (local, remote) = UnixStream::pair()?;
        local.set_read_timeout(Some(CONTROL_TIMEOUT))?;
        local.set_write_timeout(Some(CONTROL_TIMEOUT))?;
        let mut launch = Command::new(binary);
        launch
            .arg("--zygote-python")
            .arg(root)
            .arg(paths.library)
            .arg(paths.executable)
            .arg(paths.project)
            .env_clear()
            .env("PATH", env_path)
            .env("LANG", "C.UTF-8")
            .env("PYTHONDONTWRITEBYTECODE", "1")
            // The Python probe imports aios.tool.worker in an isolated
            // interpreter with no site packages, just like the judge.
            .env(
                "AIOS_BACKEND",
                if role.is_none() { "python" } else { backend },
            );
        if let Some(role) = role {
            launch.env("AIOS_ONESHOT_ROLE", role.as_str());
            if let Some(mode) = super::python::template_cow_mode()? {
                launch.env(super::python::TEMPLATE_COW_ENV, mode);
            }
            match role {
                OneShotProfile::Judge => {
                    launch.env("AIOS_BACKEND", "python");
                    if std::env::var("AIOS_NN_DISABLE")
                        .is_ok_and(|v| v.split(',').any(|s| s.trim() == "B5"))
                    {
                        launch.env("AIOS_NN_DISABLE", "B5");
                    }
                }
                OneShotProfile::Zip => {
                    if std::env::var_os(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref()
                        != Some(std::ffi::OsStr::new("1"))
                    {
                        return Err(invalid("ZIP template requires the NN namespace sandbox"));
                    }
                    launch.env(crate::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV, "1");
                }
            }
        }
        let child = launch
            .stdin(Stdio::from(OwnedFd::from(remote.try_clone()?)))
            .stdout(Stdio::from(OwnedFd::from(remote)))
            .spawn()?;
        drop(launch);
        let mut process = Process {
            child,
            wire: BufReader::new(local),
        };
        let ready: Ready = read_reply(&mut process.wire)?;
        if ready.ready != process.child.id() || ready.mechanism != "python_cow_clone3" {
            return Err(invalid("Unexpected Python zygote readiness event"));
        }
        Ok(Self {
            process: Arc::new(Mutex::new(Some(process))),
        })
    }

    pub(crate) fn spawn(&self, cgroup: &Path, socket: &Path) -> io::Result<u32> {
        let mut process = self.process.lock();
        let reply =
            process
                .as_mut()
                .ok_or_else(controller_stopped)?
                .request(serde_json::json!({
                    "op": "spawn", "cgroup": cgroup, "socket": socket,
                }))?;
        reply
            .pid
            .filter(|pid| *pid > 0)
            .ok_or_else(|| invalid("Missing native zygote child PID"))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_oneshot(
        &self,
        profile: OneShotProfile,
        cgroup: &Path,
        cwd: &Path,
        log: &Path,
        ticket: &Path,
        result: &Path,
        probe: Option<OneShotProbe>,
        zip_policy: Option<&aios_proto::SandboxPolicy>,
        gate: &UnixStream,
    ) -> io::Result<(u32, u64)> {
        let mut guard = self.process.lock();
        let result = (|| {
            let process = guard.as_mut().ok_or_else(controller_stopped)?;
            let peer = aios_ipc::unix_fd::peer_credentials(process.wire.get_mut())?;
            let awaiting = process.request(serde_json::json!({
                "op": "spawn_oneshot", "profile": profile.as_str(),
                "cgroup": cgroup, "cwd": cwd, "log": log,
                "ticket": ticket, "result": result, "probe": probe, "zip_policy":zip_policy,
            }))?;
            if awaiting.awaiting_fd != Some(true) {
                return Err(invalid("Zygote did not request the Go-gate descriptor"));
            }
            // The request/reply handshake guarantees the zygote's BufReader
            // holds no descriptor bytes: it waits for this SCM_RIGHTS message.
            aios_ipc::unix_fd::send_fd(process.wire.get_mut(), gate.as_fd(), peer)?;
            let reply = process.read_reply()?.into_result()?;
            let pid = reply
                .pid
                .filter(|pid| *pid > 0)
                .ok_or_else(|| invalid("Missing one-shot zygote child PID"))?;
            let starttime = reply
                .starttime
                .ok_or_else(|| invalid("Missing one-shot zygote child starttime"))?;
            Ok((pid, starttime))
        })();
        if result.is_err() {
            // The request may already be on the wire even if reading or
            // parsing awaiting_fd failed. Drop the channel and wait for the
            // controller process so no later request can cross this exchange.
            let failed = guard.take();
            drop(guard);
            drop(failed);
        }
        result
    }

    pub(crate) fn poll(&self, pid: u32) -> io::Result<Option<i32>> {
        self.poll_with_start_time(pid, None)
    }

    pub(crate) fn poll_with_start_time(
        &self,
        pid: u32,
        starttime: Option<u64>,
    ) -> io::Result<Option<i32>> {
        self.process
            .lock()
            .as_mut()
            .ok_or_else(controller_stopped)?
            .request(serde_json::json!({"op":"poll","pid":pid,"starttime":starttime}))
            .map(|reply| reply.exit)
    }

    /// Eager-reap Poll and pidfd_open are one critical section. If another
    /// control request reaps the child first, Poll returns its cached code; if
    /// it is still running, the pidfd is opened before the lock is released.
    pub(crate) fn poll_or_open_pidfd(
        &self,
        pid: u32,
        starttime: u64,
    ) -> io::Result<ZygoteObservation> {
        let mut process = self.process.lock();
        let process = process.as_mut().ok_or_else(controller_stopped)?;
        let reply = process.request(serde_json::json!({
            "op":"poll","pid":pid,"starttime":starttime,
        }))?;
        if let Some(code) = reply.exit {
            return Ok(ZygoteObservation::Exited(code));
        }
        let pidfd = aios_cgroup::Pidfd::open(pid).map_err(io::Error::other)?;
        Ok(ZygoteObservation::Running(pidfd))
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        self.process
            .lock()
            .as_ref()
            .map(|process| process.child.id())
    }

    pub(crate) fn is_stopped(&self) -> bool {
        let mut process = self.process.lock();
        match process.as_mut() {
            None => true,
            Some(process) => matches!(process.child.try_wait(), Ok(Some(_))),
        }
    }

    pub(crate) fn close(&self) {
        let process = self.process.lock().take();
        drop(process);
    }
}

fn controller_stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "Zygote controller is stopped")
}

impl Process {
    fn request(&mut self, request: serde_json::Value) -> io::Result<Reply> {
        write_event(self.wire.get_mut(), &request)?;
        self.read_reply()?.into_result()
    }

    fn read_reply(&mut self) -> io::Result<Reply> {
        read_reply(&mut self.wire)
    }
}

impl Reply {
    fn into_result(self) -> io::Result<Self> {
        if self.ok {
            Ok(self)
        } else if let Some(errno) = self.errno {
            Err(io::Error::from_raw_os_error(errno))
        } else {
            Err(io::Error::other(
                self.error.unwrap_or_else(|| "Zygote request failed".into()),
            ))
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.request(serde_json::json!({"op":"shutdown"}));
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_reply<T: for<'de> Deserialize<'de>>(wire: &mut impl BufRead) -> io::Result<T> {
    let mut line = Vec::new();
    wire.take(MAX_CONTROL_BYTES + 1)
        .read_until(b'\n', &mut line)?;
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Zygote channel closed",
        ));
    }
    if line.len() as u64 > MAX_CONTROL_BYTES || line.last() != Some(&b'\n') {
        return Err(invalid("Invalid zygote response frame"));
    }
    serde_json::from_slice(&line).map_err(Into::into)
}
