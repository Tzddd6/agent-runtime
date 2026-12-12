//! Resident worker supervisor (native replacement for
//! `aios/os_kernel/worker_supervisor.py`).
//!
//! One [`ResidentWorker`] owns exactly one resident `aios-worker` process and
//! one [`ResidentClient`] connection. Every worker gets its own `tokio` task
//! for heartbeats, so a slow worker can never head-of-line block the
//! supervision of its siblings (the defect of the single Python monitor
//! thread).
//!
//! Hard rules mirrored from the Python reference implementation:
//!
//! * a failed heartbeat or a dead process is restarted on demand and the
//!   restart counter is incremented (`check_health` reports `restarted`);
//! * more than [`SupervisorConfig::max_restarts`] restarts put the worker into
//!   `failed` and every later call fails;
//! * an in-flight `exec` that loses its connection returns an error to the
//!   caller and **is never replayed**; the worker is only rebuilt for later
//!   requests.
//!
//! Transports: on unix the supervisor starts `aios-worker --listen <socket>`
//! and connects with AF_UNIX; on Windows it starts `aios-worker --stdio` and
//! talks over the child's stdin/stdout pipes.

use std::collections::HashMap;
use std::ffi::OsString;
use std::io;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(windows)]
use std::os::windows::process::CommandExt;

use aios_cgroup::{AttemptGroup, CgroupManager};
use aios_proto::{AgentFreezeHook, FreezeState, ResidentResponse, SandboxPolicy};
use parking_lot::Mutex;
use serde_json::Value;

use crate::client::ResidentClient;
#[cfg(target_os = "linux")]
use crate::zygote::Controller as ZygoteController;

/// Default heartbeat period; matches `WorkerSupervisor(heartbeat_interval=2.0)`.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
/// Default restart budget before a worker becomes `failed`.
pub const DEFAULT_MAX_RESTARTS: u32 = 3;

/// Timeout of one heartbeat / health-check ping.
const PING_TIMEOUT: Duration = Duration::from_secs(3);
/// Timeout of the readiness ping performed right after spawning a worker.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the unix transport waits for the worker to accept the socket.
#[cfg(unix)]
const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
/// Grace period for a gracefully shutting down worker before it is killed.
const SHUTDOWN_GRACE: Duration = Duration::from_millis(1500);
/// Wait after `kill()` for the process to be reaped.
const KILL_GRACE: Duration = Duration::from_secs(2);
/// Poll interval while blocking waits watch a child.
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(5);
/// How long a heartbeat waits for the worker state lock before skipping a tick.
const HEARTBEAT_LOCK_TIMEOUT: Duration = Duration::from_millis(50);
/// Do not flash a console window for every resident worker on Windows.
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Configuration of one [`WorkerSupervisor`].
#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    /// Directory that receives the per-worker AF_UNIX sockets.
    pub work_dir: PathBuf,
    /// Heartbeat period per worker.
    pub heartbeat_interval: Duration,
    /// Restart budget; beyond it the worker becomes `failed`.
    pub max_restarts: u32,
    /// Absolute path of the `aios-worker` binary.
    pub worker_binary: PathBuf,
    /// Value exported to the worker as `AIOS_BACKEND`.
    pub backend: String,
}

impl SupervisorConfig {
    /// Build a configuration with the Python-compatible defaults.
    #[must_use]
    pub fn new(work_dir: impl Into<PathBuf>) -> Self {
        Self {
            work_dir: work_dir.into(),
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            max_restarts: DEFAULT_MAX_RESTARTS,
            worker_binary: PathBuf::from("aios-worker"),
            backend: "rust".to_owned(),
        }
    }

    /// Set the `aios-worker` binary path.
    #[must_use]
    pub fn with_worker_binary(mut self, worker_binary: impl Into<PathBuf>) -> Self {
        self.worker_binary = worker_binary.into();
        self
    }

    /// Set the `AIOS_BACKEND` value exported to workers.
    #[must_use]
    pub fn with_backend(mut self, backend: impl Into<String>) -> Self {
        self.backend = backend.into();
        self
    }

    /// Set the heartbeat period.
    #[must_use]
    pub fn with_heartbeat_interval(mut self, heartbeat_interval: Duration) -> Self {
        self.heartbeat_interval = heartbeat_interval;
        self
    }

    /// Set the restart budget.
    #[must_use]
    pub fn with_max_restarts(mut self, max_restarts: u32) -> Self {
        self.max_restarts = max_restarts;
        self
    }
}

/// Errors raised by the resident worker supervisor.
#[derive(Debug, thiserror::Error)]
pub enum SupervisorError {
    /// The configured worker binary does not exist.
    #[error(
        "worker binary not found: {0} (build it with `cargo build -p aios-worker --bin aios-worker`)"
    )]
    WorkerBinaryMissing(PathBuf),
    /// The per-worker work directory could not be created.
    #[error("failed to create worker work dir {path}: {source}")]
    WorkDir {
        /// Directory that failed.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: io::Error,
    },
    /// The worker process could not be spawned or did not become ready.
    #[error("failed to spawn worker '{agent}': {source}")]
    Spawn {
        /// Owning agent.
        agent: String,
        /// Underlying process or protocol error.
        #[source]
        source: io::Error,
    },
    /// The unix listener socket of the worker did not become reachable.
    #[error("worker '{agent}' did not connect within {timeout_ms} ms: {source}")]
    Connect {
        /// Owning agent.
        agent: String,
        /// Waited duration.
        timeout_ms: u64,
        /// Last connection error.
        #[source]
        source: io::Error,
    },
    /// The restart budget was exhausted.
    #[error("Worker '{agent}' exceeded max_restarts ({max_restarts})")]
    RestartLimit {
        /// Owning agent.
        agent: String,
        /// Configured restart budget.
        max_restarts: u32,
    },
    /// An in-flight execution lost its worker; it is never replayed.
    #[error("Worker '{agent}' crashed during execution and was restarted")]
    CrashedDuringExecution {
        /// Owning agent.
        agent: String,
    },
    /// The worker answered with `ok: false`; the message is the worker error.
    #[error("{message}")]
    Execution {
        /// Remote error message.
        message: String,
    },
    /// A successful answer carried no result document.
    #[error("worker '{agent}' returned no result document")]
    MissingResult {
        /// Owning agent.
        agent: String,
    },
    /// The supervisor was already shut down.
    #[error("worker supervisor is shut down")]
    ShutDown,
    /// Plain I/O failure.
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

/// Lifecycle string published by [`ResidentWorker::info`], matching Python.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lifecycle {
    Created,
    Running,
    Stopped,
    Failed,
}

impl Lifecycle {
    const fn as_str(self) -> &'static str {
        match self {
            Lifecycle::Created => "created",
            Lifecycle::Running => "running",
            Lifecycle::Stopped => "stopped",
            Lifecycle::Failed => "failed",
        }
    }
}

/// Mutable connection state of one resident worker.
///
/// The process handle lives in its own mutex so that `kill`/`wait`/`poll` can
/// run while an in-flight `execute` owns this state lock (that is exactly what
/// the Python crash-injection test does with `worker.proc.kill()`).
struct WorkerState {
    lifecycle: Lifecycle,
    restarts: u32,
    heartbeats: u64,
    last_rss_bytes: Option<u64>,
    client: Option<ResidentClient>,
    socket_path: Option<PathBuf>,
}

/// One heartbeat task handle.
struct HeartbeatTask {
    stop: Arc<AtomicBool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

/// Handle for one supervised resident worker process.
pub struct ResidentWorker {
    agent: String,
    work_dir: PathBuf,
    worker_binary: PathBuf,
    backend: String,
    transport: &'static str,
    max_restarts: u32,
    state: Mutex<WorkerState>,
    /// The child process handle, independently locked so kill/wait/poll never
    /// block behind an in-flight execution.
    process: Mutex<Option<ResidentProcess>>,
    manager: Option<Arc<CgroupManager>>,
    sandbox_policy: Option<SandboxPolicy>,
    #[cfg(target_os = "linux")]
    zygote: Option<Arc<ZygoteController>>,
    heartbeat: Mutex<Option<HeartbeatTask>>,
    initialized: AtomicBool,
}

impl std::fmt::Debug for ResidentWorker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResidentWorker")
            .field("agent", &self.agent)
            .field("transport", &self.transport)
            .field("max_restarts", &self.max_restarts)
            .finish_non_exhaustive()
    }
}

impl ResidentWorker {
    /// Build a (not yet started) worker handle.
    fn new(
        agent: &str,
        config: &SupervisorConfig,
        manager: Option<Arc<CgroupManager>>,
        sandbox_policy: Option<SandboxPolicy>,
    ) -> Self {
        Self {
            agent: agent.to_owned(),
            work_dir: config.work_dir.clone(),
            worker_binary: config.worker_binary.clone(),
            backend: config.backend.clone(),
            transport: if cfg!(unix) { "unix" } else { "pipe" },
            max_restarts: config.max_restarts,
            state: Mutex::new(WorkerState {
                lifecycle: Lifecycle::Created,
                restarts: 0,
                heartbeats: 0,
                last_rss_bytes: None,
                client: None,
                socket_path: None,
            }),
            process: Mutex::new(None),
            manager,
            sandbox_policy,
            #[cfg(target_os = "linux")]
            zygote: None,
            heartbeat: Mutex::new(None),
            initialized: AtomicBool::new(false),
        }
    }

    /// The agent this worker belongs to.
    #[must_use]
    pub fn agent_name(&self) -> &str {
        &self.agent
    }

    /// `"unix"` on unix hosts, `"pipe"` everywhere else.
    #[must_use]
    pub fn transport(&self) -> &'static str {
        self.transport
    }

    /// `created` / `running` / `stopped` / `failed`.
    #[must_use]
    pub fn state(&self) -> String {
        self.state.lock().lifecycle.as_str().to_owned()
    }

    /// Pid of the process handle, if the worker currently owns one.
    ///
    /// Stays `Some` after a crash or `kill()` until [`ResidentWorker::stop`].
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.process.lock().as_ref().map(|process| process.pid)
    }

    /// Force-terminate the worker process (best effort, idempotent).
    ///
    /// The process handle is kept so [`ResidentWorker::wait`] and
    /// [`ResidentWorker::poll`] can still observe the exit status; a later
    /// health check/execute rebuilds the worker for subsequent requests.
    /// Never blocks behind an in-flight `execute`.
    pub fn kill(&self) {
        if let Some(child) = self.process.lock().as_mut() {
            let _ = child.kill();
        }
    }

    /// Non-destructive exit-status poll (repeat calls return the same code).
    #[must_use]
    pub fn poll(&self) -> Option<i32> {
        let mut process = self.process.lock();
        process
            .as_mut()
            .and_then(|child| child.try_wait().ok().flatten())
    }

    /// Wait for the process to exit.
    ///
    /// `None` waits forever; `Some(timeout)` returns `None` when the deadline
    /// expires. The process lock is released between polls so heartbeats,
    /// snapshots and in-flight executions keep working while a caller waits.
    pub fn wait(&self, timeout: Option<Duration>) -> Option<i32> {
        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        loop {
            let exited = {
                let mut process = self.process.lock();
                let child = process.as_mut()?;
                match child.try_wait() {
                    Ok(Some(status)) => Some(status),
                    Ok(None) | Err(_) => None,
                }
            };
            if let Some(code) = exited {
                return Some(code);
            }
            if let Some(deadline) = deadline {
                if Instant::now() >= deadline {
                    return None;
                }
            }
            std::thread::sleep(WAIT_POLL_INTERVAL);
        }
    }

    /// Execute one operation on the resident worker.
    ///
    /// # Errors
    /// * [`SupervisorError::CrashedDuringExecution`] when the connection dies
    ///   in flight 鈥?the worker is restarted for later requests and this call
    ///   is **not** replayed;
    /// * [`SupervisorError::Execution`] when the worker reports an operation
    ///   error (`ok: false`) without crashing;
    /// * [`SupervisorError::RestartLimit`] when a restart is needed but the
    ///   budget is exhausted.
    /// * [`SupervisorError::Io`] with `WouldBlock` while the cgroup is frozen.
    pub fn execute(
        &self,
        operation: &str,
        params: &Value,
        timeout: Duration,
    ) -> Result<Value, SupervisorError> {
        let mut state = self.state.lock();
        self.ensure_thawed()?;
        if state.client.is_none() || !self.process_alive() {
            self.recover_locked(&mut state)?;
        }
        let response =
            {
                let client = state.client.as_mut().ok_or_else(|| {
                    SupervisorError::CrashedDuringExecution {
                        agent: self.agent.clone(),
                    }
                })?;
                client.execute(operation, params, timeout)
            };
        match response {
            Ok(response) => {
                if response.ok {
                    response
                        .result
                        .ok_or_else(|| SupervisorError::MissingResult {
                            agent: self.agent.clone(),
                        })
                } else {
                    Err(SupervisorError::Execution {
                        message: response
                            .error
                            .unwrap_or_else(|| "Worker execution failed".to_owned()),
                    })
                }
            }
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                Err(SupervisorError::Execution {
                    message: error.to_string(),
                })
            }
            Err(_) => {
                // In-flight crash: rebuild the worker for the *next* request
                // and surface an error for this one. Never replay.
                self.recover_locked(&mut state)?;
                Err(SupervisorError::CrashedDuringExecution {
                    agent: self.agent.clone(),
                })
            }
        }
    }

    /// Ping the worker; on a dead process or broken connection the worker is
    /// restarted and a [`ResidentResponse::restarted`] answer is returned.
    ///
    /// # Errors
    /// Propagates spawn/restart-limit failures and reports `WouldBlock` while frozen.
    pub fn ping(&self) -> Result<ResidentResponse, SupervisorError> {
        let mut state = self.state.lock();
        self.ping_locked(&mut state)
    }

    /// Python-compatible `info()` document used by `snapshot()`.
    ///
    /// `pid` is `null` unless the process is still running, exactly like
    /// Python's `info()` (`self.proc.pid if self.proc and self.proc.poll() is
    /// None else None`).
    #[must_use]
    pub fn info(&self) -> Value {
        let state = self.state.lock();
        let pid = {
            let mut process = self.process.lock();
            let running = process
                .as_mut()
                .and_then(|child| child.try_wait().ok().flatten());
            match (running, process.as_ref()) {
                (None, Some(child)) => Some(child.pid),
                _ => None,
            }
        };
        serde_json::json!({
            "agent": self.agent,
            "pid": pid,
            "transport": self.transport,
            "state": state.lifecycle.as_str(),
            "heartbeats": state.heartbeats,
            "restarts": state.restarts,
            "last_rss_bytes": state.last_rss_bytes,
        })
    }

    /// Stop heartbeats, gracefully shut the worker down and reap it.
    ///
    /// Idempotent; safe to call concurrently with heartbeats.
    pub fn stop(&self) {
        self.stop_heartbeat();
        let mut state = self.state.lock();
        if let Err(error) = self.close_locked(&mut state) {
            tracing::warn!(agent = %self.agent, %error, "resident worker reclamation failed");
        }
    }

    // -- internals ---------------------------------------------------------

    /// Spawn the resident worker for the first time.
    fn start(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
        heartbeat_interval: Duration,
    ) -> Result<(), SupervisorError> {
        if self.initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut state = self.state.lock();
        if !self.initialized.load(Ordering::Relaxed) {
            self.spawn_locked(&mut state)?;
            self.start_heartbeat(runtime.clone(), heartbeat_interval);
            self.initialized.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Environment of the resident worker: a minimal whitelist only.
    ///
    /// Secrets (API keys, tokens) are deliberately **not** inherited.
    fn worker_environment(&self) -> Vec<(OsString, OsString)> {
        let mut environment = Vec::with_capacity(2);
        if let Some(path) = std::env::var_os("PATH") {
            environment.push((OsString::from("PATH"), path));
        }
        if !crate::prewarm_enabled() {
            environment.push((OsString::from("AIOS_NN_DISABLE"), OsString::from("A5")));
        }
        environment.push((
            OsString::from("AIOS_BACKEND"),
            OsString::from(&self.backend),
        ));
        environment
    }

    /// Base `Command` for the resident worker binary.
    fn worker_command(&self) -> Result<Command, SupervisorError> {
        let mut command = Command::new(&self.worker_binary);
        command.env_clear().envs(self.worker_environment());
        if let Some(policy) = &self.sandbox_policy {
            let document = serde_json::to_string(policy)
                .map_err(|error| self.spawn_error(io::Error::other(error)))?;
            command.env(crate::SANDBOX_POLICY_ENV, document);
        }
        Ok(command)
    }

    fn spawn_error(&self, source: io::Error) -> SupervisorError {
        SupervisorError::Spawn {
            agent: self.agent.clone(),
            source,
        }
    }

    /// The spawn arguments differ per transport.
    #[cfg(unix)]
    fn spawn_process(
        &self,
    ) -> Result<(ResidentProcess, ResidentClient, Option<PathBuf>), SupervisorError> {
        let hashed = aios_cgroup::agent_dir_name(&self.agent);
        let socket_path =
            self.work_dir
                .join(format!("{}_{}.sock", &hashed[6..22], std::process::id()));
        let _ = std::fs::remove_file(&socket_path);
        let mut child = self.spawn_listener_process(&socket_path)?;
        let pid = child.pid;
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let mut backoff = Duration::from_micros(200);
        loop {
            match ResidentClient::connect_unix(&socket_path) {
                Ok(mut client) => {
                    client.set_pid(pid);
                    if let Err(error) = self.verify_startup(&mut client) {
                        child.terminate().map_err(|error| self.spawn_error(error))?;
                        let _ = std::fs::remove_file(&socket_path);
                        return Err(error);
                    }
                    return Ok((child, client, Some(socket_path)));
                }
                Err(error) => {
                    if let Ok(Some(status)) = child.try_wait() {
                        child.terminate().map_err(|error| self.spawn_error(error))?;
                        let _ = std::fs::remove_file(&socket_path);
                        return Err(SupervisorError::Spawn {
                            agent: self.agent.clone(),
                            source: io::Error::other(format!(
                                "aios-worker exited before accepting a connection ({status})"
                            )),
                        });
                    }
                    if Instant::now() >= deadline {
                        child.terminate().map_err(|error| self.spawn_error(error))?;
                        let _ = std::fs::remove_file(&socket_path);
                        return Err(SupervisorError::Connect {
                            agent: self.agent.clone(),
                            timeout_ms: u64::try_from(CONNECT_TIMEOUT.as_millis())
                                .unwrap_or(u64::MAX),
                            source: error,
                        });
                    }
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_millis(10));
                }
            }
        }
    }

    #[cfg(unix)]
    fn spawn_listener_process(
        &self,
        socket_path: &Path,
    ) -> Result<ResidentProcess, SupervisorError> {
        if let Some(manager) = self
            .manager
            .as_ref()
            .filter(|manager| manager.root().is_some())
        {
            let mut limits = aios_proto::ResourceLimits::default();
            limits.pids = limits.pids.max(8);
            let mut environment: std::collections::BTreeMap<_, _> =
                self.worker_environment().into_iter().collect();
            if let Some(policy) = &self.sandbox_policy {
                let document = serde_json::to_string(policy)
                    .map_err(|error| self.spawn_error(io::Error::other(error)))?;
                environment.insert(crate::SANDBOX_POLICY_ENV.into(), document.into());
            }
            let group = manager
                .create_attempt(&self.agent, "resident", limits)
                .map_err(|error| self.spawn_error(io::Error::other(error)))?;
            #[cfg(target_os = "linux")]
            if let Some(zygote) = &self.zygote {
                return match zygote.spawn(group.path(), socket_path) {
                    Ok(pid) => Ok(ResidentProcess {
                        pid,
                        child: None,
                        group: Some(group),
                        exit: None,
                        zygote: Some(Arc::clone(zygote)),
                    }),
                    Err(error) => {
                        let _ = group.kill();
                        let _ = group.remove();
                        let _ = std::fs::remove_file(socket_path);
                        Err(self.spawn_error(error))
                    }
                };
            }
            let specification = aios_cgroup::SpawnSpec {
                program: self.worker_binary.clone(),
                args: vec!["--listen".into(), socket_path.as_os_str().to_owned()],
                env: environment,
                cwd: None,
                stdin_pipe: false,
                pdeathsig: false,
                stdout_log: Some(PathBuf::from("/dev/null")),
                stderr_log: None,
            };
            let spawned = match group.spawn(&specification) {
                Ok(spawned) => spawned,
                Err(error) => {
                    let _ = group.remove();
                    return Err(self.spawn_error(io::Error::other(error)));
                }
            };
            return Ok(ResidentProcess {
                pid: spawned.pid,
                child: spawned.child,
                group: Some(group),
                exit: None,
                #[cfg(target_os = "linux")]
                zygote: None,
            });
        }

        let mut command = self.worker_command()?;
        command
            .arg("--listen")
            .arg(socket_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command
            .spawn()
            .map(ResidentProcess::from_child)
            .map_err(|error| self.spawn_error(error))
    }

    /// Windows/other hosts: bidirectional stdio pipes (`aios-worker --stdio`).
    #[cfg(not(unix))]
    fn spawn_process(
        &self,
    ) -> Result<(ResidentProcess, ResidentClient, Option<PathBuf>), SupervisorError> {
        let mut command = self.worker_command()?;
        command
            .arg("--stdio")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            command.creation_flags(CREATE_NO_WINDOW);
        }
        let mut child = command.spawn().map_err(|source| SupervisorError::Spawn {
            agent: self.agent.clone(),
            source,
        })?;
        let pid = child.id();
        let Some(stdin) = child.stdin.take() else {
            terminate_child(child);
            return Err(SupervisorError::Spawn {
                agent: self.agent.clone(),
                source: io::Error::other("worker stdin was not piped"),
            });
        };
        let Some(stdout) = child.stdout.take() else {
            terminate_child(child);
            return Err(SupervisorError::Spawn {
                agent: self.agent.clone(),
                source: io::Error::other("worker stdout was not piped"),
            });
        };
        let mut client = ResidentClient::from_stdio(stdout, stdin, pid);
        if let Err(error) = self.verify_startup(&mut client) {
            terminate_child(child);
            return Err(error);
        }
        Ok((ResidentProcess::from_child(child), client, None))
    }

    /// Prove the freshly spawned worker answers the resident protocol.
    fn verify_startup(&self, client: &mut ResidentClient) -> Result<(), SupervisorError> {
        match client.ping(STARTUP_TIMEOUT) {
            Ok(response) if response.ok => Ok(()),
            Ok(response) => Err(SupervisorError::Spawn {
                agent: self.agent.clone(),
                source: io::Error::other(response.error.unwrap_or_else(|| {
                    "worker answered the startup ping with ok=false".to_owned()
                })),
            }),
            Err(source) => Err(SupervisorError::Spawn {
                agent: self.agent.clone(),
                source,
            }),
        }
    }

    /// Spawn a fresh worker after closing the previous one.
    fn spawn_locked(&self, state: &mut WorkerState) -> Result<u32, SupervisorError> {
        self.close_locked(state)?;
        std::fs::create_dir_all(&self.work_dir).map_err(|source| SupervisorError::WorkDir {
            path: self.work_dir.clone(),
            source,
        })?;
        let (child, client, socket_path) = self.spawn_process()?;
        let pid = child.pid;
        *self.process.lock() = Some(child);
        state.client = Some(client);
        state.socket_path = socket_path;
        state.lifecycle = Lifecycle::Running;
        Ok(pid)
    }

    /// One normal ping, falling back to a restart exactly like Python.
    fn ping_locked(&self, state: &mut WorkerState) -> Result<ResidentResponse, SupervisorError> {
        self.ensure_thawed()?;
        if self.process_alive() {
            if let Some(client) = state.client.as_mut() {
                if let Ok(response) = client.ping(PING_TIMEOUT) {
                    if response.ok {
                        state.heartbeats = state.heartbeats.saturating_add(1);
                        state.last_rss_bytes = response.rss_bytes;
                        state.lifecycle = Lifecycle::Running;
                        return Ok(response);
                    }
                }
            }
        }
        self.recover_locked(state)
    }

    /// Bounded restart: +1 counter, then respawn; `failed` beyond the budget.
    fn recover_locked(&self, state: &mut WorkerState) -> Result<ResidentResponse, SupervisorError> {
        // The cgroup may have frozen while a protocol call was pending.
        self.ensure_thawed()?;
        if state.restarts >= self.max_restarts {
            state.lifecycle = Lifecycle::Failed;
            return Err(SupervisorError::RestartLimit {
                agent: self.agent.clone(),
                max_restarts: self.max_restarts,
            });
        }
        state.restarts = state.restarts.saturating_add(1);
        let pid = self.spawn_locked(state)?;
        Ok(ResidentResponse::restarted(pid, state.restarts))
    }

    fn ensure_thawed(&self) -> Result<(), SupervisorError> {
        if self.manager.as_ref().is_some_and(|manager| {
            matches!(
                manager.freeze_state(&self.agent),
                FreezeState::Freezing | FreezeState::Frozen
            )
        }) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "resident worker cgroup is frozen",
            )
            .into());
        }
        Ok(())
    }

    /// Whether the child process is still running.
    fn process_alive(&self) -> bool {
        let mut process = self.process.lock();
        match process.as_mut() {
            Some(child) => matches!(child.try_wait(), Ok(None)),
            None => false,
        }
    }

    /// Gracefully close the worker: shutdown frame, reap, unlink socket.
    fn close_locked(&self, state: &mut WorkerState) -> Result<(), SupervisorError> {
        if self.process_alive() {
            if let Some(client) = state.client.as_mut() {
                let _ = client.shutdown();
            }
        }
        drop(state.client.take());
        {
            let mut process = self.process.lock();
            if let Some(child) = process.as_mut() {
                if let Err(error) = child.reclaim() {
                    state.lifecycle = Lifecycle::Failed;
                    return Err(self.spawn_error(error));
                }
            }
            *process = None;
        }
        if let Some(socket_path) = state.socket_path.take() {
            let _ = std::fs::remove_file(socket_path);
        }
        state.lifecycle = Lifecycle::Stopped;
        Ok(())
    }

    /// Start the independent heartbeat task for this worker.
    fn start_heartbeat(self: &Arc<Self>, runtime: tokio::runtime::Handle, interval: Duration) {
        self.stop_heartbeat();
        let interval = if interval.is_zero() {
            DEFAULT_HEARTBEAT_INTERVAL
        } else {
            interval
        };
        let stop = Arc::new(AtomicBool::new(false));
        let stop_for_task = Arc::clone(&stop);
        let worker = Arc::clone(self);
        let task = runtime.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The first `tick()` resolves immediately; skip it so a worker is
            // never pinged twice during its creation.
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if stop_for_task.load(Ordering::Acquire) {
                    break;
                }
                let worker = Arc::clone(&worker);
                let stop = Arc::clone(&stop_for_task);
                // Blocking pings run on the blocking pool so they can never
                // stall the async runtime workers.
                let _ = tokio::task::spawn_blocking(move || {
                    if !stop.load(Ordering::Acquire) {
                        worker.heartbeat_tick(&stop);
                    }
                })
                .await;
            }
        });
        *self.heartbeat.lock() = Some(HeartbeatTask {
            stop,
            task: Some(task),
        });
    }

    /// One heartbeat tick: never restart when a stop was requested.
    fn heartbeat_tick(&self, stop: &AtomicBool) {
        let Some(mut state) = self.state.try_lock_for(HEARTBEAT_LOCK_TIMEOUT) else {
            // A long execution owns the connection; skip this tick instead of
            // queueing behind it.
            return;
        };
        if stop.load(Ordering::Acquire)
            || matches!(state.lifecycle, Lifecycle::Stopped | Lifecycle::Failed)
        {
            return;
        }
        let _ = self.ping_locked(&mut state);
    }

    /// Stop and detach the heartbeat task (idempotent).
    fn stop_heartbeat(&self) {
        if let Some(mut heartbeat) = self.heartbeat.lock().take() {
            heartbeat.stop.store(true, Ordering::Release);
            if let Some(task) = heartbeat.task.take() {
                task.abort();
            }
        }
    }
}

impl Drop for ResidentWorker {
    fn drop(&mut self) {
        self.stop_heartbeat();
        let mut state = self.state.lock();
        if let Err(error) = self.close_locked(&mut state) {
            tracing::warn!(agent = %self.agent, %error, "resident worker drop could not reclaim");
        }
    }
}

/// Manages one resident worker per agent with independent heartbeats.
pub struct WorkerSupervisor {
    config: SupervisorConfig,
    manager: Option<Arc<CgroupManager>>,
    sandbox_policy: Option<SandboxPolicy>,
    runtime: tokio::runtime::Runtime,
    #[cfg(target_os = "linux")]
    zygote: Option<Arc<ZygoteController>>,
    #[cfg(target_os = "linux")]
    owns_zygote_manager: bool,
    workers: parking_lot::RwLock<HashMap<String, Arc<ResidentWorker>>>,
}

impl std::fmt::Debug for WorkerSupervisor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkerSupervisor")
            .field("work_dir", &self.config.work_dir)
            .field("heartbeat_interval", &self.config.heartbeat_interval)
            .field("max_restarts", &self.config.max_restarts)
            .field("workers", &self.workers.read().keys().collect::<Vec<_>>())
            .finish()
    }
}

impl WorkerSupervisor {
    /// Validate the configuration and build the supervision runtime.
    ///
    /// # Errors
    /// Returns [`SupervisorError::WorkerBinaryMissing`] (with a build hint)
    /// when the configured binary does not exist, or [`SupervisorError::Io`]
    /// when the tokio runtime cannot be created.
    pub fn new(config: SupervisorConfig) -> Result<Self, SupervisorError> {
        #[cfg(target_os = "linux")]
        if zygote_enabled() {
            let root = std::env::var_os("AIOS_ZYGOTE_CGROUP_ROOT").ok_or_else(|| {
                io::Error::other("AIOS_ZYGOTE=1 requires AIOS_ZYGOTE_CGROUP_ROOT")
            })?;
            let manager = CgroupManager::new(Some(root.into()), true).map_err(io::Error::other)?;
            let mut supervisor = Self::build(
                config,
                Some(Arc::new(manager)),
                Some(SandboxPolicy::default()),
            )?;
            supervisor.owns_zygote_manager = true;
            return Ok(supervisor);
        }
        Self::build(config, None, None)
    }

    /// Keep one warm worker per agent in the same kernel hierarchy as
    /// one-shot workers and apply the supplied sandbox before accepting work.
    pub fn with_isolation(
        config: SupervisorConfig,
        manager: Arc<CgroupManager>,
        policy: SandboxPolicy,
    ) -> Result<Self, SupervisorError> {
        Self::build(config, Some(manager), Some(policy))
    }

    fn build(
        config: SupervisorConfig,
        manager: Option<Arc<CgroupManager>>,
        sandbox_policy: Option<SandboxPolicy>,
    ) -> Result<Self, SupervisorError> {
        if !config.worker_binary.is_file() {
            return Err(SupervisorError::WorkerBinaryMissing(
                config.worker_binary.clone(),
            ));
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("aios-worker-supervisor")
            .enable_time()
            .build()?;
        #[cfg(target_os = "linux")]
        let zygote = if zygote_enabled() {
            let root = manager
                .as_ref()
                .and_then(|manager| manager.root())
                .ok_or_else(|| {
                    io::Error::other("AIOS_ZYGOTE=1 requires a delegated cgroup v2 root")
                })?;
            Some(Arc::new(ZygoteController::start(
                &config.worker_binary,
                root,
                &config.backend,
                sandbox_policy.as_ref(),
            )?))
        } else {
            None
        };
        Ok(Self {
            config,
            manager,
            sandbox_policy,
            runtime,
            #[cfg(target_os = "linux")]
            zygote,
            #[cfg(target_os = "linux")]
            owns_zygote_manager: false,
            workers: parking_lot::RwLock::new(HashMap::new()),
        })
    }

    /// Prestart a bounded set of explicitly named residents. Each keeps its
    /// own launch policy, cgroup, socket and heartbeat. A failed prewarm rolls
    /// back only new residents, never an agent already serving work. One-shot
    /// jobs, Python project tests and ZIP delivery never enter this pool.
    pub fn prewarm_agents(&mut self, agents: &[&str]) -> Result<usize, SupervisorError> {
        if !crate::prewarm_enabled() {
            return Ok(0);
        }
        if agents.len() > 32
            || agents
                .iter()
                .any(|agent| agent.is_empty() || agent.len() > 128)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected at most 32 bounded agent names",
            )
            .into());
        }
        let mut added = Vec::new();
        for &agent in agents {
            if self.workers.read().contains_key(agent) {
                continue;
            }
            if let Err(error) = self.ensure_worker(agent) {
                for name in added {
                    if let Some(worker) = self.workers.get_mut().remove(name) {
                        worker.stop();
                    }
                }
                return Err(error);
            }
            added.push(agent);
        }
        Ok(added.len())
    }

    /// Ensure one resident worker exists for `agent` and return its handle.
    ///
    /// # Errors
    /// Propagates spawn/startup failures (clear
    /// [`SupervisorError::WorkerBinaryMissing`] when the binary is gone).
    pub fn ensure_worker(&self, agent: &str) -> Result<Arc<ResidentWorker>, SupervisorError> {
        let registered = self.workers.read().get(agent).cloned();
        let worker = registered.unwrap_or_else(|| {
            let mut workers = self.workers.write();
            Arc::clone(workers.entry(agent.to_owned()).or_insert_with(|| {
                let worker = ResidentWorker::new(
                    agent,
                    &self.config,
                    self.manager.clone(),
                    self.sandbox_policy.clone(),
                );
                #[cfg(target_os = "linux")]
                let worker = {
                    let mut worker = worker;
                    worker.zygote = self.zygote.clone();
                    worker
                };
                Arc::new(worker)
            }))
        });
        if let Err(error) = worker.start(self.runtime.handle(), self.config.heartbeat_interval) {
            let mut workers = self.workers.write();
            // A concurrent caller already using this handle can retry startup.
            // Only remove a failed entry when this is the last such caller.
            if Arc::strong_count(&worker) == 2 {
                workers.remove(agent);
            }
            return Err(error);
        }
        Ok(worker)
    }

    /// Execute one operation on the agent's resident worker.
    ///
    /// # Errors
    /// Propagates [`ResidentWorker::execute`] failures.
    pub fn execute(
        &self,
        agent: &str,
        operation: &str,
        params: &Value,
        timeout: Duration,
    ) -> Result<Value, SupervisorError> {
        let worker = self.ensure_worker(agent)?;
        worker.execute(operation, params, timeout)
    }

    /// Probe the agent's worker, restarting it when it died.
    ///
    /// Returns [`ResidentResponse::restarted`] (with the new pid and restart
    /// counter) when a crash was recovered, otherwise the ping answer.
    ///
    /// # Errors
    /// Propagates spawn/restart-limit failures.
    pub fn check_health(&self, agent: &str) -> Result<ResidentResponse, SupervisorError> {
        let worker = self.ensure_worker(agent)?;
        worker.ping()
    }

    /// Python-compatible snapshot: `{agent: info()}` for every live worker.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        let workers: Vec<(String, Arc<ResidentWorker>)> = self
            .workers
            .read()
            .iter()
            .map(|(name, worker)| (name.clone(), Arc::clone(worker)))
            .collect();
        let mut snapshot = serde_json::Map::with_capacity(workers.len());
        for (name, worker) in workers {
            snapshot.insert(name, worker.info());
        }
        Value::Object(snapshot)
    }

    /// Stop every worker and its heartbeat. Idempotent; workers can be
    /// created again afterwards (mirrors the Python implementation).
    pub fn shutdown(&mut self) {
        self.stop_all();
    }

    /// Drain and stop all workers.
    fn stop_all(&mut self) {
        let workers: Vec<Arc<ResidentWorker>> = {
            let mut guard = self.workers.write();
            guard.drain().map(|(_, worker)| worker).collect()
        };
        for worker in workers {
            worker.stop();
        }
    }
}

#[cfg(target_os = "linux")]
fn zygote_enabled() -> bool {
    std::env::var_os("AIOS_ZYGOTE").as_deref() == Some(std::ffi::OsStr::new("1"))
}

impl Drop for WorkerSupervisor {
    fn drop(&mut self) {
        self.stop_all();
        #[cfg(target_os = "linux")]
        {
            if let Some(zygote) = self.zygote.take() {
                zygote.close();
            }
            if self.owns_zygote_manager {
                if let Some(Err(error)) = self.manager.as_ref().map(|manager| manager.close()) {
                    tracing::warn!(%error, "zygote supervisor cgroup cleanup failed");
                }
            }
        }
    }
}

/// Kill and reap a child without blocking protocols.
struct ResidentProcess {
    pid: u32,
    child: Option<Child>,
    group: Option<AttemptGroup>,
    exit: Option<i32>,
    #[cfg(target_os = "linux")]
    zygote: Option<Arc<ZygoteController>>,
}

impl ResidentProcess {
    fn from_child(child: Child) -> Self {
        Self {
            pid: child.id(),
            child: Some(child),
            group: None,
            exit: None,
            #[cfg(target_os = "linux")]
            zygote: None,
        }
    }

    fn try_wait(&mut self) -> io::Result<Option<i32>> {
        if self.exit.is_none() {
            #[cfg(target_os = "linux")]
            if let Some(zygote) = &self.zygote {
                self.exit = zygote.poll(self.pid)?;
                return Ok(self.exit);
            }
            self.exit = if let Some(child) = self.child.as_mut() {
                child.try_wait()?.map(exit_code)
            } else {
                aios_cgroup::wait_pid(self.pid, Some(Duration::ZERO)).map_err(io::Error::other)?
            };
        }
        Ok(self.exit)
    }

    fn kill(&mut self) -> io::Result<()> {
        if let Some(group) = &self.group {
            group.kill().map_err(io::Error::other)
        } else if let Some(child) = &mut self.child {
            child.kill()
        } else {
            Ok(())
        }
    }

    fn wait(&mut self, timeout: Duration) -> io::Result<Option<i32>> {
        let start = Instant::now();
        loop {
            let status = self.try_wait()?;
            if status.is_some() || start.elapsed() >= timeout {
                return Ok(status);
            }
            std::thread::sleep(WAIT_POLL_INTERVAL.min(timeout.saturating_sub(start.elapsed())));
        }
    }

    fn terminate(&mut self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if self.zygote.is_some() {
            // The template owns waitpid. If its control channel is interrupted,
            // the worker's kernel cgroup is still authoritative for cleanup.
            if let Some(group) = &self.group {
                group.remove().map_err(io::Error::other)?;
                self.group = None;
            }
            let _ = self.try_wait();
            return Ok(());
        }
        if self.try_wait()?.is_none() {
            self.kill()?;
            if self.wait(KILL_GRACE)?.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "resident worker did not exit",
                ));
            }
        }
        if let Some(group) = &self.group {
            group.remove().map_err(io::Error::other)?;
            self.group = None;
        }
        Ok(())
    }

    fn reclaim(&mut self) -> io::Result<()> {
        let waited = self.wait(SHUTDOWN_GRACE);
        #[cfg(target_os = "linux")]
        if self.zygote.is_some() {
            return self.terminate();
        }
        waited?;
        self.terminate()
    }
}

#[cfg(not(unix))]
fn terminate_child(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(code) = status.code() {
            return code;
        }
        if let Some(signal) = status.signal() {
            return -signal;
        }
        -1
    }
    #[cfg(not(unix))]
    {
        status.code().unwrap_or(-1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> SupervisorConfig {
        SupervisorConfig::new(std::env::temp_dir()).with_backend("rust")
    }

    #[test]
    fn config_defaults_match_the_python_constructor() {
        let config = SupervisorConfig::new("work");
        assert_eq!(config.heartbeat_interval, Duration::from_secs(2));
        assert_eq!(config.max_restarts, 3);
    }

    #[test]
    fn worker_environment_is_a_minimal_non_secret_whitelist() {
        std::env::set_var("AIOS_SUPERVISOR_TEST_API_KEY", "sk-super-secret");
        std::env::set_var("AIOS_SUPERVISOR_TEST_SENTINEL", "should-not-be-inherited");
        let worker = ResidentWorker::new("agent_env", &config(), None, None);
        let environment = worker.worker_environment();
        assert!(environment
            .iter()
            .any(|(key, value)| key == "AIOS_BACKEND" && value == "rust"));
        for (key, _) in &environment {
            let name = key.to_string_lossy();
            assert!(
                !name.contains("API_KEY"),
                "secret variable {name} leaked into the worker environment"
            );
            assert_ne!(
                name, "AIOS_SUPERVISOR_TEST_SENTINEL",
                "the worker environment must not inherit the parent process"
            );
        }
        std::env::remove_var("AIOS_SUPERVISOR_TEST_API_KEY");
        std::env::remove_var("AIOS_SUPERVISOR_TEST_SENTINEL");
    }

    #[test]
    fn missing_worker_binary_is_reported_clearly() {
        let config =
            config().with_worker_binary(std::env::temp_dir().join("does-not-exist-aios-worker"));
        match WorkerSupervisor::new(config) {
            Ok(_) => panic!("a missing worker binary must not build a supervisor"),
            Err(error) => assert!(error.to_string().contains("worker binary not found")),
        }
    }
}
