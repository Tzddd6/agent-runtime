//! The server keeps provider profiles in a private child reached over inherited pipes.
use crate::{Result, kernel::error, model, model_diagnostics, model_profiles::Profiles};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

const FRAME_LIMIT: u64 = 24 * 1024 * 1024;
const MAX_CALLS: usize = 16;

#[derive(Debug)]
pub enum RequestError {
    Unavailable,
    Timeout,
    Busy,
    Rejected(String),
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(match self {
            Self::Unavailable => model_diagnostics::message("service_unavailable"),
            Self::Timeout => model_diagnostics::message("request_timeout"),
            Self::Busy => "请等待当前请求结束后再修改模型配置",
            Self::Rejected(detail) => detail,
        })
    }
}

impl std::error::Error for RequestError {}

#[derive(Serialize, Deserialize)]
struct Request {
    id: u64,
    operation: String,
    data: Value,
}

#[derive(Serialize, Deserialize)]
struct Frame {
    id: u64,
    #[serde(flatten)]
    body: Reply,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
enum Reply {
    Delta(Value),
    Result(Value),
    Busy,
    Error(String),
}

#[derive(Default)]
struct Pending {
    closed: bool,
    requests: HashMap<u64, mpsc::Sender<Reply>>,
}

struct Connection {
    generation: u64,
    child: Mutex<Child>,
    writer: Mutex<ChildStdin>,
    pending: Arc<Mutex<Pending>>,
}

#[derive(Default)]
struct Supervisor {
    generation: u64,
    connection: Option<Arc<Connection>>,
}

type Launch = (
    u64,
    mpsc::SyncSender<std::result::Result<Connection, String>>,
);

pub struct ModelHost {
    supervisor: Mutex<Supervisor>,
    launcher: mpsc::Sender<Launch>,
    next_id: AtomicU64,
}

impl ModelHost {
    pub fn start(executable: &Path) -> Result<Self> {
        let (launcher, launches) = mpsc::channel::<Launch>();
        let executable = executable.to_owned();
        // Linux delivers the parent-death signal when the spawning thread exits.
        // Use one launcher for the lifetime of the host, including replacements.
        std::thread::Builder::new()
            .name("model-host-launcher".into())
            .spawn(move || {
                while let Ok((generation, reply)) = launches.recv() {
                    let result = Connection::start(&executable, generation)
                        .map_err(|cause| cause.to_string());
                    let _ = reply.send(result);
                }
            })?;
        let host = Self {
            supervisor: Mutex::default(),
            launcher,
            next_id: AtomicU64::new(1),
        };
        let connection = host.connection()?;
        connection.request(0, "status", &Value::Null, &mut |_| {})?;
        Ok(host)
    }

    fn connection(&self) -> Result<Arc<Connection>> {
        let mut supervisor = self
            .supervisor
            .lock()
            .map_err(|_| RequestError::Unavailable)?;
        if let Some(connection) = &supervisor.connection
            && connection.pid().is_some()
        {
            return Ok(connection.clone());
        }
        if let Some(connection) = supervisor.connection.take() {
            connection.stop();
        }
        let generation = supervisor.generation + 1;
        let (reply, result) = mpsc::sync_channel(1);
        self.launcher
            .send((generation, reply))
            .map_err(|_| RequestError::Unavailable)?;
        let connection = Arc::new(result.recv()??);
        supervisor.generation = generation;
        supervisor.connection = Some(connection.clone());
        Ok(connection)
    }

    pub fn pid(&self) -> Option<u32> {
        self.supervisor.lock().ok()?.connection.as_ref()?.pid()
    }

    pub fn handles_request(data: &Value) -> bool {
        match data["model"].as_str() {
            Some(model) => model != "mock-aios-core",
            None => crate::model_profiles::routes_automatically(),
        }
    }

    pub fn complete(&self, data: &Value, observer: &mut dyn FnMut(Value)) -> Value {
        self.request_checked("complete", data, observer)
            .unwrap_or_else(|error| match error {
                RequestError::Timeout => model_diagnostics::failure(504, "request_timeout"),
                _ => model_diagnostics::failure(503, "service_unavailable"),
            })
    }

    pub fn request(
        &self,
        operation: &str,
        data: &Value,
        observer: &mut dyn FnMut(Value),
    ) -> std::result::Result<Value, String> {
        self.request_checked(operation, data, observer)
            .map_err(|error| error.to_string())
    }

    pub fn request_checked(
        &self,
        operation: &str,
        data: &Value,
        observer: &mut dyn FnMut(Value),
    ) -> std::result::Result<Value, RequestError> {
        let connection = self.connection().map_err(|_| RequestError::Unavailable)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // Requests attached to an old connection fail there. Only later requests
        // may use a replacement, since a lost reply can still represent paid work.
        let mut result = connection.request(id, operation, data, observer)?;
        if matches!(operation, "status" | "listing") {
            result["model_service_generation"] = json!(connection.generation);
        }
        Ok(result)
    }
}

impl Connection {
    fn start(executable: &Path, generation: u64) -> Result<Self> {
        let mut command = Command::new(executable);
        command
            .arg("__model_host")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        // Preserve provider and TLS/proxy configuration without giving this process
        // unrelated application credentials or passing any credential via argv.
        for key in [
            "AIOS_MODEL_NAME",
            "AIOS_MODEL_API_KEY",
            "AIOS_MODEL_BASE_URL",
            "AIOS_MODEL_ROUTING",
            "DEEPSEEK_API_KEY",
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
            "NO_PROXY",
            "no_proxy",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
        ] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        crate::process_lifetime::terminate_with_parent(&mut command);
        let mut child = command.spawn()?;
        let writer = child.stdin.take().expect("piped model service stdin");
        let output = child.stdout.take().expect("piped model service stdout");
        let pending = Arc::new(Mutex::new(Pending::default()));
        let reader_pending = pending.clone();
        let connection = Self {
            generation,
            child: Mutex::new(child),
            writer: Mutex::new(writer),
            pending,
        };
        std::thread::Builder::new()
            .name("model-host-reader".into())
            .spawn(move || {
                let mut reader = BufReader::new(output);
                while let Ok(Some(frame)) = read_frame::<Frame>(&mut reader) {
                    let mut pending = reader_pending.lock().expect("model reply registry");
                    let sender = if matches!(&frame.body, Reply::Delta(_)) {
                        pending.requests.get(&frame.id).cloned()
                    } else {
                        pending.requests.remove(&frame.id)
                    };
                    if let Some(sender) = sender {
                        let _ = sender.send(frame.body);
                    }
                }
                let mut pending = reader_pending.lock().expect("model reply registry");
                pending.closed = true;
                pending.requests.clear();
            })?;
        Ok(connection)
    }

    fn pid(&self) -> Option<u32> {
        if self.pending.lock().ok()?.closed {
            return None;
        }
        let mut child = self.child.lock().ok()?;
        child.try_wait().ok()?.is_none().then(|| child.id())
    }

    fn stop(&self) {
        if let Ok(mut child) = self.child.lock() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn request(
        &self,
        id: u64,
        operation: &str,
        data: &Value,
        observer: &mut dyn FnMut(Value),
    ) -> std::result::Result<Value, RequestError> {
        let (send, recv) = mpsc::channel();
        {
            let mut pending = self.pending.lock().map_err(|_| RequestError::Unavailable)?;
            if pending.closed {
                return Err(RequestError::Unavailable);
            }
            if pending.requests.len() >= MAX_CALLS * 2 {
                return Err(RequestError::Busy);
            }
            pending.requests.insert(id, send);
        }
        let result = (|| {
            let request = Request {
                id,
                operation: operation.into(),
                data: data.clone(),
            };
            write_frame(
                &mut *self.writer.lock().map_err(|_| RequestError::Unavailable)?,
                &request,
            )
            .map_err(|_| RequestError::Unavailable)?;
            let deadline = Instant::now() + Duration::from_secs(45);
            let mut text = String::new();
            loop {
                match recv
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .map_err(|error| match error {
                        mpsc::RecvTimeoutError::Timeout => RequestError::Timeout,
                        mpsc::RecvTimeoutError::Disconnected => RequestError::Unavailable,
                    })? {
                    Reply::Delta(mut delta) => {
                        if let Some(content) = delta["delta"].as_str() {
                            text.push_str(content);
                            delta["text"] = json!(text);
                        }
                        observer(delta);
                    }
                    Reply::Result(result) => return Ok(result),
                    Reply::Busy => return Err(RequestError::Busy),
                    Reply::Error(message) => return Err(RequestError::Rejected(message)),
                }
            }
        })();
        self.pending
            .lock()
            .map_err(|_| RequestError::Unavailable)?
            .requests
            .remove(&id);
        result
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.stop();
    }
}

fn read_frame<T: serde::de::DeserializeOwned>(input: &mut impl BufRead) -> Result<Option<T>> {
    let mut bytes = Vec::new();
    if input.take(FRAME_LIMIT + 1).read_until(b'\n', &mut bytes)? == 0 {
        return Ok(None);
    }
    if bytes.len() as u64 > FRAME_LIMIT || bytes.last() != Some(&b'\n') {
        return Err("invalid model service frame size".into());
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}

fn write_frame(output: &mut impl Write, value: &impl Serialize) -> Result<()> {
    let frame = serde_json::to_vec(value)?;
    if frame.len() as u64 >= FRAME_LIMIT {
        return Err("model service frame exceeds limit".into());
    }
    output.write_all(&frame)?;
    output.write_all(b"\n")?;
    output.flush()?;
    Ok(())
}

fn send(output: &Mutex<std::io::Stdout>, id: u64, body: Reply) {
    // A broken pipe means the kernel is gone. Exit instead of doing paid work
    // whose result cannot be delivered.
    if write_frame(
        &mut *output.lock().expect("model host stdout"),
        &Frame { id, body },
    )
    .is_err()
    {
        std::process::exit(1);
    }
}

pub fn serve() -> Result<()> {
    let mut input = std::io::stdin().lock();
    let output = Arc::new(Mutex::new(std::io::stdout()));
    let profiles = Arc::new(Mutex::new(Profiles::from_environment()));
    let active = Arc::new(AtomicU64::new(0));
    while let Some(request) = read_frame::<Request>(&mut input)? {
        if request.operation == "complete" || request.operation == "test" {
            if active.load(Ordering::Acquire) >= MAX_CALLS as u64 {
                send(&output, request.id, Reply::Busy);
                continue;
            }
            active.fetch_add(1, Ordering::AcqRel);
            let selection = if request.operation == "complete" {
                profiles
                    .lock()
                    .expect("model profiles")
                    .reserve(&request.data)
            } else {
                Ok(None)
            };
            let output = output.clone();
            let active = active.clone();
            let profiles = profiles.clone();
            std::thread::spawn(move || {
                let result = if request.operation == "test" {
                    let mut snapshot = profiles.lock().expect("model profiles").clone();
                    let result = snapshot.test(&request.data);
                    profiles
                        .lock()
                        .expect("model profiles")
                        .copy_check_from(&snapshot, &result);
                    result
                } else {
                    match selection {
                        Ok(profile) => {
                            let result = model::complete_routed(
                                request.data,
                                profile.as_ref(),
                                &mut |mut delta| {
                                    if let Some(fields) = delta.as_object_mut() {
                                        fields.remove("text");
                                    }
                                    send(&output, request.id, Reply::Delta(delta));
                                },
                            );
                            profiles
                                .lock()
                                .expect("model profiles")
                                .release(profile.as_ref());
                            result
                        }
                        Err((status, message)) => error(status, message),
                    }
                };
                active.fetch_sub(1, Ordering::AcqRel);
                send(&output, request.id, Reply::Result(result));
            });
        } else {
            let mut profiles = profiles.lock().expect("model profiles");
            let busy = active.load(Ordering::Acquire);
            let body = match request.operation.as_str() {
                "status" => {
                    let mut status = profiles.status();
                    status["busy"] = json!(busy);
                    Reply::Result(status)
                }
                "listing" => Reply::Result(profiles.listing()),
                "evaluation_ready" => {
                    Reply::Result(json!({"ready":profiles.evaluation_ready(&request.data)}))
                }
                _ if busy > 0 => Reply::Busy,
                operation => match profiles.update(operation, &request.data) {
                    Ok(result) => Reply::Result(result),
                    Err(message) => Reply::Error(message.into()),
                },
            };
            send(&output, request.id, body);
        }
    }
    Ok(())
}
