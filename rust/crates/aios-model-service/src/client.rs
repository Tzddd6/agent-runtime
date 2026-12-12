//! Blocking multiplexed IPC client for `aios-model-service` (std threads only, no tokio).

use crate::protocol::{read_frame, write_frame, ClientFrame, HelloPayload, ServerFrame};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
#[cfg(not(target_os = "linux"))]
use std::process::{ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const MAX_PENDING_REQUESTS: usize = 256;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CAPTURED_STDERR_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Default)]
pub struct ClientOptions {
    pub capture_stderr: bool,
}

#[derive(Debug, Clone)]
pub enum ClientError {
    Remote { code: String, message: String },
    Timeout,
    Unavailable(String),
    Closed,
    Protocol(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Remote { code, message } => write!(f, "remote error {code}: {message}"),
            Self::Timeout => write!(
                f,
                "Model service deadline exceeded; request was not replayed"
            ),
            Self::Unavailable(msg) => write!(f, "Model service unavailable: {msg}"),
            Self::Closed => write!(f, "Model service closed"),
            Self::Protocol(msg) => write!(f, "Model service protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ClientError {}

enum ClientReader {
    #[cfg(target_os = "linux")]
    Unix(BufReader<std::os::unix::net::UnixStream>),
    #[cfg(not(target_os = "linux"))]
    Pipe(BufReader<ChildStdout>),
}

impl Read for ClientReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.read(buf),
            #[cfg(not(target_os = "linux"))]
            Self::Pipe(inner) => inner.read(buf),
        }
    }
}

enum ClientWriter {
    #[cfg(target_os = "linux")]
    Unix(std::os::unix::net::UnixStream),
    #[cfg(not(target_os = "linux"))]
    Pipe(ChildStdin),
}

impl ClientWriter {
    fn shutdown_write(&mut self) {
        let _ = self.flush();
        #[cfg(target_os = "linux")]
        {
            let Self::Unix(inner) = self;
            let _ = inner.shutdown(std::net::Shutdown::Write);
        }
    }
}

impl Write for ClientWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.write(buf),
            #[cfg(not(target_os = "linux"))]
            Self::Pipe(inner) => inner.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            #[cfg(target_os = "linux")]
            Self::Unix(inner) => inner.flush(),
            #[cfg(not(target_os = "linux"))]
            Self::Pipe(inner) => inner.flush(),
        }
    }
}

enum Incoming {
    Deltas,
    Frame(ServerFrame),
    Cancelled,
}

#[derive(Default)]
struct CancelState {
    cancelled: bool,
    next: usize,
    watchers: HashMap<usize, mpsc::Sender<Incoming>>,
}

/// Wakes in-flight IPC requests as soon as cancellation is requested.
#[derive(Clone, Default)]
pub struct CancelHandle(Arc<Mutex<CancelState>>);

impl CancelHandle {
    pub fn cancel(&self) {
        let mut state = self.0.lock().unwrap_or_else(|err| err.into_inner());
        state.cancelled = true;
        for (_, watcher) in state.watchers.drain() {
            let _ = watcher.send(Incoming::Cancelled);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .cancelled
    }

    fn listen(&self, sender: &mpsc::Sender<Incoming>) -> Option<CancelWatch<'_>> {
        let mut state = self.0.lock().unwrap_or_else(|err| err.into_inner());
        if state.cancelled {
            return None;
        }
        let id = state.next;
        state.next = state.next.wrapping_add(1);
        state.watchers.insert(id, sender.clone());
        Some(CancelWatch { handle: self, id })
    }
}

struct CancelWatch<'a> {
    handle: &'a CancelHandle,
    id: usize,
}

impl Drop for CancelWatch<'_> {
    fn drop(&mut self) {
        self.handle
            .0
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .watchers
            .remove(&self.id);
    }
}

struct PendingResponse {
    sender: mpsc::Sender<Incoming>,
    deltas: Arc<Mutex<Vec<String>>>,
}

impl PendingResponse {
    fn forward(&self, mut frame: ServerFrame) {
        if frame.kind != "delta" {
            let _ = self.sender.send(Incoming::Frame(frame));
            return;
        }
        let Some(serde_json::Value::String(delta)) = frame.payload.get_mut("delta") else {
            return;
        };
        let mut deltas = self.deltas.lock().expect("delta queue poisoned");
        let notify = deltas.is_empty();
        if deltas.len() < 256 {
            deltas.push(std::mem::take(delta));
        } else if let Some(tail) = deltas.last_mut() {
            // Preserve every byte while a slow observer is running. The service
            // bounds each response stream; at most one batch notification waits.
            tail.push_str(delta);
        }
        if notify {
            let _ = self.sender.send(Incoming::Deltas);
        }
    }
}

struct SharedState {
    alive: bool,
    closed: bool,
    pending: HashMap<u64, PendingResponse>,
}

struct ChildProcessState {
    child: Option<Child>,
    status: Option<ExitStatus>,
    reader_thread: Option<JoinHandle<()>>,
    stderr_thread: Option<JoinHandle<()>>,
}

struct PendingGuard<'a> {
    state: &'a Mutex<SharedState>,
    id: u64,
    armed: bool,
}

impl<'a> PendingGuard<'a> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            if let Ok(mut guard) = self.state.lock() {
                guard.pending.remove(&self.id);
            }
        }
    }
}

pub struct ServiceClient {
    pid: u32,
    hello: HelloPayload,
    next_id: AtomicU64,
    state: Arc<Mutex<SharedState>>,
    writer: Mutex<Option<ClientWriter>>,
    child_state: Mutex<ChildProcessState>,
    stderr_buf: Arc<Mutex<Vec<u8>>>,
}

impl ServiceClient {
    pub fn spawn(binary: &Path, opts: ClientOptions) -> io::Result<Self> {
        let mut cmd = Command::new(binary);
        cmd.env_clear();
        cmd.envs(Self::child_env());
        if !crate::fast_routing() {
            cmd.env("AIOS_NN_DISABLE", "B8");
        }
        cmd.stderr(if opts.capture_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        });

        #[cfg(target_os = "linux")]
        let (mut child, reader, writer) = {
            use std::os::fd::OwnedFd;
            use std::os::unix::net::UnixStream;

            let (parent_sock, child_sock) = UnixStream::pair()?;
            let child_fd: OwnedFd = child_sock.into();
            cmd.stdin(Stdio::from(child_fd));
            cmd.stdout(Stdio::null());
            cmd.arg("--transport").arg("unix-stdin");

            let child = cmd.spawn()?;
            let writer_sock = parent_sock.try_clone()?;
            (
                child,
                ClientReader::Unix(BufReader::new(parent_sock)),
                ClientWriter::Unix(writer_sock),
            )
        };

        #[cfg(not(target_os = "linux"))]
        let (mut child, reader, writer) = {
            cmd.stdin(Stdio::piped());
            cmd.stdout(Stdio::piped());
            cmd.arg("--transport").arg("stdio-pipe");

            let mut child = cmd.spawn()?;
            let child_stdin = child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("missing child stdin pipe"))?;
            let child_stdout = child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("missing child stdout pipe"))?;
            (
                child,
                ClientReader::Pipe(BufReader::new(child_stdout)),
                ClientWriter::Pipe(child_stdin),
            )
        };

        let pid = child.id();
        let stderr_buf = Arc::new(Mutex::new(Vec::new()));
        let stderr_thread = child.stderr.take().map(|mut stderr| {
            let buf_ref = Arc::clone(&stderr_buf);
            std::thread::Builder::new()
                .name("aios-ms-stderr".to_string())
                .spawn(move || {
                    let mut chunk = [0u8; 4096];
                    loop {
                        match stderr.read(&mut chunk) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if let Ok(mut buf) = buf_ref.lock() {
                                    if buf.len() < MAX_CAPTURED_STDERR_BYTES {
                                        let remaining = MAX_CAPTURED_STDERR_BYTES - buf.len();
                                        buf.extend_from_slice(&chunk[..n.min(remaining)]);
                                    }
                                }
                            }
                        }
                    }
                })
                .ok()
        });
        let stderr_thread = stderr_thread.flatten();

        let state = Arc::new(Mutex::new(SharedState {
            alive: true,
            closed: false,
            pending: HashMap::new(),
        }));

        let (hello_tx, hello_rx) = mpsc::sync_channel::<io::Result<HelloPayload>>(1);
        let reader_state = Arc::clone(&state);
        let reader_thread = std::thread::Builder::new()
            .name("aios-ms-reader".to_string())
            .spawn(move || reader_loop(reader, pid, hello_tx, reader_state))?;

        let writer_mutex = Mutex::new(Some(writer));
        let hello = match hello_rx.recv_timeout(HANDSHAKE_TIMEOUT) {
            Ok(Ok(hello)) => hello,
            Ok(Err(err)) => {
                cleanup_failed_spawn(
                    &mut child,
                    &writer_mutex,
                    reader_thread,
                    stderr_thread,
                    &state,
                );
                return Err(err);
            }
            Err(_) => {
                cleanup_failed_spawn(
                    &mut child,
                    &writer_mutex,
                    reader_thread,
                    stderr_thread,
                    &state,
                );
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out waiting for model service hello frame",
                ));
            }
        };

        Ok(Self {
            pid,
            hello,
            next_id: AtomicU64::new(1),
            state,
            writer: writer_mutex,
            child_state: Mutex::new(ChildProcessState {
                child: Some(child),
                status: None,
                reader_thread: Some(reader_thread),
                stderr_thread,
            }),
            stderr_buf,
        })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn hello(&self) -> &HelloPayload {
        &self.hello
    }

    pub fn stderr_output(&self) -> String {
        self.stderr_buf
            .lock()
            .map(|buf| String::from_utf8_lossy(&buf).into_owned())
            .unwrap_or_default()
    }

    pub fn request(
        &self,
        op: &str,
        value: Value,
        on_delta: &mut dyn FnMut(&str),
        timeout: Duration,
    ) -> Result<Value, ClientError> {
        self.request_inner(op, value, on_delta, timeout, None)
    }

    pub fn complete_cancellable(
        &self,
        value: Value,
        on_delta: &mut dyn FnMut(&str),
        timeout: Duration,
        cancelled: &CancelHandle,
    ) -> Result<Value, ClientError> {
        self.request_inner("complete", value, on_delta, timeout, Some(cancelled))
    }

    fn request_inner(
        &self,
        op: &str,
        value: Value,
        on_delta: &mut dyn FnMut(&str),
        timeout: Duration,
        cancelled: Option<&CancelHandle>,
    ) -> Result<Value, ClientError> {
        let stopped = || ClientError::Remote {
            code: "CANCELLED".into(),
            message: "Request cancelled".into(),
        };
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut frame = ClientFrame {
            id: req_id,
            op: op.to_string(),
            value,
        };
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| ClientError::Protocol("invalid request deadline".into()))?;
        if op == "complete" {
            if let Some(args) = frame.value.as_object_mut() {
                // The engine must stop at this caller's deadline even if the
                // application's observer has not yet returned to receive its result.
                let caller_ms = u64::try_from(timeout.as_millis().max(1)).unwrap_or(u64::MAX);
                let server_ms = args
                    .get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(crate::protocol::DEFAULT_TIMEOUT_MS);
                args.insert("timeout_ms".into(), Value::from(caller_ms.min(server_ms)));
            }
        }
        let (sender, rx) = mpsc::channel();
        let _cancel_watch = match cancelled {
            Some(handle) => Some(handle.listen(&sender).ok_or_else(stopped)?),
            None => None,
        };
        let deltas = Arc::new(Mutex::new(Vec::new()));

        {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| ClientError::Unavailable("client state lock poisoned".to_string()))?;
            if guard.closed {
                return Err(ClientError::Unavailable("service is closed".to_string()));
            }
            if !guard.alive {
                return Err(ClientError::Unavailable("service is not alive".to_string()));
            }
            if guard.pending.len() >= MAX_PENDING_REQUESTS {
                return Err(ClientError::Unavailable(
                    "too many concurrent pending requests".to_string(),
                ));
            }
            guard.pending.insert(
                req_id,
                PendingResponse {
                    sender,
                    deltas: Arc::clone(&deltas),
                },
            );
        }

        let mut pending_guard = PendingGuard {
            state: &self.state,
            id: req_id,
            armed: true,
        };

        if cancelled.is_some_and(CancelHandle::is_cancelled) {
            return Err(stopped());
        }
        self.send_frame(&frame)?;
        drop(frame);
        loop {
            if cancelled.is_some_and(CancelHandle::is_cancelled) {
                drop(pending_guard);
                let _ = self.cancel(req_id);
                return Err(stopped());
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                drop(pending_guard);
                let _ = self.cancel(req_id);
                return Err(ClientError::Timeout);
            };

            match rx.recv_timeout(remaining) {
                Ok(Incoming::Cancelled) => {
                    drop(pending_guard);
                    let _ = self.cancel(req_id);
                    return Err(stopped());
                }
                Ok(Incoming::Deltas) => {
                    let batch = std::mem::take(&mut *deltas.lock().expect("delta queue poisoned"));
                    for delta in batch {
                        if cancelled.is_some_and(CancelHandle::is_cancelled) {
                            drop(pending_guard);
                            let _ = self.cancel(req_id);
                            return Err(stopped());
                        }
                        if Instant::now() >= deadline {
                            drop(pending_guard);
                            let _ = self.cancel(req_id);
                            return Err(ClientError::Timeout);
                        }
                        on_delta(&delta);
                    }
                }
                Ok(Incoming::Frame(frame)) => match frame.kind.as_str() {
                    "result" => {
                        self.remove_pending(req_id);
                        pending_guard.disarm();
                        return Ok(frame.payload);
                    }
                    "error" => {
                        self.remove_pending(req_id);
                        pending_guard.disarm();
                        let code = frame
                            .payload
                            .get("code")
                            .and_then(|v| v.as_str())
                            .unwrap_or("REMOTE_ERROR")
                            .to_string();
                        let message = frame
                            .payload
                            .get("message")
                            .and_then(|v| v.as_str())
                            .unwrap_or("remote error")
                            .to_string();
                        return Err(ClientError::Remote { code, message });
                    }
                    other => {
                        self.remove_pending(req_id);
                        pending_guard.disarm();
                        return Err(ClientError::Protocol(format!(
                            "unexpected frame kind: {other}"
                        )));
                    }
                },
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    drop(pending_guard);
                    let _ = self.cancel(req_id);
                    return Err(ClientError::Timeout);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.remove_pending(req_id);
                    pending_guard.disarm();
                    return Err(ClientError::Unavailable(
                        "service connection closed".to_string(),
                    ));
                }
            }
        }
    }

    pub fn cancel(&self, id: u64) -> Result<(), ClientError> {
        {
            let guard = self
                .state
                .lock()
                .map_err(|_| ClientError::Unavailable("client state lock poisoned".to_string()))?;
            if guard.closed || !guard.alive {
                return Err(ClientError::Unavailable(
                    "service is unavailable".to_string(),
                ));
            }
        }
        let cancel_req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let frame = ClientFrame {
            id: cancel_req_id,
            op: "cancel".to_string(),
            value: serde_json::json!({ "id": id }),
        };
        self.send_frame(&frame)
    }

    pub fn is_alive(&self) -> bool {
        self.state
            .lock()
            .map(|guard| guard.alive && !guard.closed)
            .unwrap_or(false)
    }

    pub fn close(&self, grace: Duration) -> Option<ExitStatus> {
        self.finish(Some(grace))
    }

    /// Force the actual child to exit and reap it, including any in-flight requests.
    pub fn kill(&self) -> Option<ExitStatus> {
        self.finish(None)
    }

    fn finish(&self, grace: Option<Duration>) -> Option<ExitStatus> {
        let mut child_guard = match self.child_state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        let Some(mut child) = child_guard.child.take() else {
            return child_guard.status;
        };

        if let Ok(mut guard) = self.state.lock() {
            guard.closed = true;
        }

        if grace.is_some() {
            let close_id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let _ = self.send_frame(&ClientFrame {
                id: close_id,
                op: "close".to_string(),
                value: serde_json::Value::Null,
            });
        } else {
            // Interrupt a blocked peer before waiting for the shared writer.
            let _ = child.kill();
        }

        if let Ok(mut writer_guard) = self.writer.lock() {
            if let Some(mut writer) = writer_guard.take() {
                writer.shutdown_write();
            }
        }

        let deadline = Instant::now() + grace.unwrap_or_default();
        let mut status = None;
        loop {
            match child.try_wait() {
                Ok(Some(s)) => {
                    status = Some(s);
                    break;
                }
                Ok(None) => {
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    let sleep_for =
                        Duration::from_millis(10).min(deadline.saturating_duration_since(now));
                    std::thread::sleep(sleep_for);
                }
                Err(_) => break,
            }
        }

        if status.is_none() {
            let _ = child.kill();
            status = child.wait().ok();
        }

        if let Ok(mut guard) = self.state.lock() {
            guard.alive = false;
            guard.pending.clear();
        }

        if let Some(handle) = child_guard.reader_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = child_guard.stderr_thread.take() {
            let _ = handle.join();
        }

        child_guard.status = status;
        status
    }

    pub fn child_env() -> Vec<(String, String)> {
        #[cfg(windows)]
        const ALLOWLIST: &[&str] = &["SystemRoot", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP"];
        #[cfg(not(windows))]
        const ALLOWLIST: &[&str] = &["SSL_CERT_FILE", "SSL_CERT_DIR"];

        let mut env = Vec::new();
        for &key in ALLOWLIST {
            if let Ok(val) = std::env::var(key) {
                env.push((key.to_string(), val));
            }
        }
        env
    }

    fn send_frame(&self, frame: &ClientFrame) -> Result<(), ClientError> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|_| ClientError::Unavailable("writer lock poisoned".to_string()))?;
        let Some(writer) = guard.as_mut() else {
            return Err(ClientError::Unavailable("writer closed".to_string()));
        };
        write_frame(writer, frame).map_err(|err| ClientError::Unavailable(err.to_string()))
    }

    fn remove_pending(&self, id: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.pending.remove(&id);
        }
    }
}

impl Drop for ServiceClient {
    fn drop(&mut self) {
        let _ = self.close(Duration::from_secs(2));
    }
}

fn cleanup_failed_spawn(
    child: &mut Child,
    writer_mutex: &Mutex<Option<ClientWriter>>,
    reader_thread: JoinHandle<()>,
    stderr_thread: Option<JoinHandle<()>>,
    state: &Mutex<SharedState>,
) {
    if let Ok(mut guard) = state.lock() {
        guard.alive = false;
        guard.closed = true;
        guard.pending.clear();
    }
    if let Ok(mut writer_guard) = writer_mutex.lock() {
        if let Some(mut writer) = writer_guard.take() {
            writer.shutdown_write();
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    let _ = reader_thread.join();
    if let Some(handle) = stderr_thread {
        let _ = handle.join();
    }
}

fn reader_loop(
    mut reader: ClientReader,
    pid: u32,
    hello_tx: mpsc::SyncSender<io::Result<HelloPayload>>,
    state: Arc<Mutex<SharedState>>,
) {
    match read_frame::<_, ServerFrame>(&mut reader) {
        Ok(Some(frame)) => {
            if frame.id != 0 || frame.kind != "hello" {
                let _ = hello_tx.send(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected initial hello frame",
                )));
                mark_dead_and_drain(&state);
                return;
            }
            match serde_json::from_value::<HelloPayload>(frame.payload) {
                Ok(hello)
                    if hello.protocol == 1 && hello.pid == pid && {
                        #[cfg(target_os = "linux")]
                        {
                            hello.dumpable == Some(0) && hello.transport == "unix-socketpair"
                        }
                        #[cfg(not(target_os = "linux"))]
                        {
                            hello.transport == "anon-pipe"
                        }
                    } =>
                {
                    if hello_tx.send(Ok(hello)).is_err() {
                        mark_dead_and_drain(&state);
                        return;
                    }
                }
                Ok(_) => {
                    let _ = hello_tx.send(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "child identity, hardening, or transport did not match the requested service",
                    )));
                    mark_dead_and_drain(&state);
                    return;
                }
                Err(err) => {
                    let _ = hello_tx.send(Err(io::Error::new(io::ErrorKind::InvalidData, err)));
                    mark_dead_and_drain(&state);
                    return;
                }
            }
        }
        Ok(None) => {
            let _ = hello_tx.send(Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "model service closed before handshake",
            )));
            mark_dead_and_drain(&state);
            return;
        }
        Err(err) => {
            let _ = hello_tx.send(Err(err));
            mark_dead_and_drain(&state);
            return;
        }
    }

    while let Ok(Some(frame)) = read_frame::<_, ServerFrame>(&mut reader) {
        let is_terminal = frame.kind == "result" || frame.kind == "error";
        let Ok(mut guard) = state.lock() else {
            break;
        };
        if is_terminal {
            if let Some(target) = guard.pending.remove(&frame.id) {
                target.forward(frame);
            }
        } else if let Some(target) = guard.pending.get(&frame.id) {
            target.forward(frame);
        }
    }

    mark_dead_and_drain(&state);
}

fn mark_dead_and_drain(state: &Mutex<SharedState>) {
    let drained = {
        let Ok(mut guard) = state.lock() else {
            return;
        };
        guard.alive = false;
        std::mem::take(&mut guard.pending)
    };
    drop(drained);
}

#[cfg(test)]
mod tests {
    use super::ServiceClient;

    #[test]
    fn child_env_contains_only_allowlisted_keys() {
        #[cfg(windows)]
        const ALLOWLIST: &[&str] = &["SystemRoot", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP"];
        #[cfg(not(windows))]
        const ALLOWLIST: &[&str] = &["SSL_CERT_FILE", "SSL_CERT_DIR"];

        let env = ServiceClient::child_env();
        for (key, _val) in &env {
            assert!(
                ALLOWLIST.contains(&key.as_str()),
                "unexpected env key in child_env: {key}"
            );
        }
    }
}
