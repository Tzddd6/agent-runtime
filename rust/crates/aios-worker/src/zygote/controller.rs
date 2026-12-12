//! Private control channel owned by the resident worker supervisor.

use aios_proto::SandboxPolicy;
use parking_lot::Mutex;
use serde::Deserialize;
use std::io::{self, BufRead, BufReader, Read};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use super::{invalid, write_event, MAX_CONTROL_BYTES};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(8);

struct Process {
    child: Child,
    wire: BufReader<UnixStream>,
}

pub(crate) struct Controller {
    process: Mutex<Option<Process>>,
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
    exit: Option<i32>,
    error: Option<String>,
    errno: Option<i32>,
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
            process: Mutex::new(Some(process)),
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

    pub(crate) fn poll(&self, pid: u32) -> io::Result<Option<i32>> {
        self.process
            .lock()
            .as_mut()
            .ok_or_else(controller_stopped)?
            .request(serde_json::json!({"op":"poll","pid":pid}))
            .map(|reply| reply.exit)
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
        let reply: Reply = read_reply(&mut self.wire)?;
        if reply.ok {
            Ok(reply)
        } else if let Some(errno) = reply.errno {
            Err(io::Error::from_raw_os_error(errno))
        } else {
            Err(io::Error::other(
                reply
                    .error
                    .unwrap_or_else(|| "Zygote request failed".into()),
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
