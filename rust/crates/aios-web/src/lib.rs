// Dependencies include axum, tokio, tower. See THIRD_PARTY_NOTICES.md.
//! Loopback HTTP transport shared by the Python Facade and the standalone daemon.
#![deny(unsafe_code)]

mod assets;
pub mod engineering;
mod fast_status;

use aios_model_service::client::CancelHandle;
use arc_swap::ArcSwap;
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri},
    response::{sse::Event, Response, Sse},
    Router,
};
use parking_lot::{Condvar, Mutex};
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    future::IntoFuture,
    io,
    sync::Arc,
    thread::{self, JoinHandle},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::sync::{broadcast, mpsc, watch, Notify};
use tokio_stream::wrappers::ReceiverStream;

const JSON: &str = "application/json; charset=utf-8";
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_INTERVAL: Duration = Duration::from_millis(250);
const JOB_EVENTS_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Mode {
    Console,
    Rpc,
}

#[derive(Clone)]
pub struct Reply {
    status: u16,
    content_type: &'static str,
    body: Bytes,
    pub download_name: Option<String>,
}

impl Reply {
    pub fn json(status: u16, value: Value) -> Self {
        Self::bytes(status, JSON, value.to_string().into_bytes())
    }

    pub fn bytes(status: u16, content_type: &'static str, bytes: Vec<u8>) -> Self {
        Self {
            status,
            content_type,
            body: Bytes::from(bytes),
            download_name: None,
        }
    }

    pub fn status_code(&self) -> u16 {
        self.status
    }

    pub fn body_bytes(&self) -> &[u8] {
        &self.body
    }

    fn response(self) -> Response {
        let mut response = Response::new(Body::from(self.body));
        *response.status_mut() =
            StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(self.content_type),
        );
        if let Some(name) = self.download_name {
            if let Ok(value) = HeaderValue::from_str(&format!("attachment; filename=\"{name}\"")) {
                headers.insert(header::CONTENT_DISPOSITION, value);
            }
        }
        response
    }
}

pub type EventSink = Arc<dyn Fn(&str, Value) + Send + Sync>;

pub trait Backend: Send + Sync + 'static {
    fn dispatch(&self, method: &str, target: &str, body: Value) -> Reply;

    /// Subscribe to job IDs whose persisted state has changed.
    fn subscribe_job_changes(&self) -> Option<broadcast::Receiver<String>> {
        None
    }

    #[allow(clippy::result_unit_err)]
    fn stream(&self, body: Value, emit: EventSink) -> Result<Value, ()>;

    #[allow(clippy::result_unit_err)]
    fn stream_cancellable(
        &self,
        body: Value,
        emit: EventSink,
        _closed: &dyn Fn() -> bool,
    ) -> Result<Value, ()> {
        self.stream(body, emit)
    }

    #[allow(clippy::result_unit_err)]
    fn stream_with_cancel(
        &self,
        body: Value,
        emit: EventSink,
        closed: &CancelHandle,
    ) -> Result<Value, ()> {
        self.stream_cancellable(body, emit, &|| closed.is_cancelled())
    }
}

struct Snapshots {
    console: Option<Reply>,
    kernel: Reply,
    fast: fast_status::FastStatusFrame,
}

impl Snapshots {
    fn collect(backend: &dyn Backend, mode: Mode) -> Self {
        let kernel = backend.dispatch("GET", "/core/status", Value::Null);
        let console =
            (mode == Mode::Console).then(|| backend.dispatch("GET", "/api/status", Value::Null));
        let fast = fast_status::FastStatusFrame::encode(console.as_ref(), &kernel);
        Self {
            console,
            kernel,
            fast,
        }
    }
}

struct HttpState {
    port_text: String,
    mode: Mode,
    csrf: String,
    backend: Arc<dyn Backend>,
    snapshots: ArcSwap<Snapshots>,
    refresh: Notify,
}

pub struct Server {
    port: u16,
    stop: watch::Sender<bool>,
    thread: Mutex<Option<JoinHandle<()>>>,
    completion: Arc<(Mutex<bool>, Condvar)>,
}

impl Server {
    /// Create the web runtime. Daemons can share its handle with other services.
    pub fn runtime() -> io::Result<tokio::runtime::Runtime> {
        let default_workers = thread::available_parallelism()
            .map(|n| n.get().clamp(4, 16))
            .unwrap_or(4);
        let workers = std::env::var("AIOS_WEB_WORKERS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .map(|n| n.clamp(1, 32))
            .unwrap_or(default_workers);
        tokio::runtime::Builder::new_multi_thread()
            .thread_name("aios-runtime")
            .worker_threads(workers)
            .enable_all()
            .build()
    }

    /// Start a standalone server for callers such as the Python facade.
    pub fn start(
        port: u16,
        mode: Mode,
        csrf: String,
        backend: Arc<dyn Backend>,
    ) -> io::Result<Self> {
        let runtime = Self::runtime()?;
        let mut server = Self::start_on(runtime.handle(), port, mode, csrf, backend)?;
        let completion = server.completion.clone();
        let thread = thread::Builder::new()
            .name("aios-axum-owner".into())
            .spawn(move || {
                let (lock, ready) = &*completion;
                {
                    let mut done = lock.lock();
                    while !*done {
                        ready.wait(&mut done);
                    }
                }
                runtime.shutdown_timeout(HTTP_TIMEOUT);
            })?;
        *server.thread.get_mut() = Some(thread);
        Ok(server)
    }

    /// Start listeners and snapshot refresh on a caller-owned Tokio runtime.
    pub fn start_on(
        runtime: &tokio::runtime::Handle,
        port: u16,
        mode: Mode,
        csrf: String,
        backend: Arc<dyn Backend>,
    ) -> io::Result<Self> {
        let shards = thread::available_parallelism().map_or(1, |n| n.get().min(16));
        let listeners = fast_status::bind(port, shards)?;
        let port = listeners
            .first()
            .ok_or_else(|| io::Error::other("no HTTP listener"))?
            .local_addr()?
            .port();
        let snapshots = ArcSwap::from_pointee(Snapshots::collect(backend.as_ref(), mode));
        if mode == Mode::Console {
            assets::preload();
        }
        let state = Arc::new(HttpState {
            port_text: port.to_string(),
            mode,
            csrf,
            backend,
            snapshots,
            refresh: Notify::new(),
        });
        let listener = {
            let _runtime = runtime.enter();
            fast_status::FastListener::start(listeners, state.clone())?
        };
        let (stop, mut stopped) = watch::channel(false);
        let completion = Arc::new((Mutex::new(false), Condvar::new()));
        let finished = SignalFinished(completion.clone());
        runtime.spawn(async move {
            let _finished = finished;
            let refresh = tokio::spawn(update_snapshots(state.clone(), stopped.clone()));
            let router = Router::new().fallback(handle).with_state(state.clone());
            let mut shutdown = stopped.clone();
            let serving = axum::serve(listener, router).with_graceful_shutdown(async move {
                let _ = shutdown.wait_for(|stop| *stop).await;
            });
            let mut serving = std::pin::pin!(serving.into_future());
            tokio::select! {
                _ = &mut serving => {},
                _ = async { let _ = stopped.wait_for(|stop| *stop).await; } => {
                    let _ = tokio::time::timeout(HTTP_TIMEOUT, &mut serving).await;
                }
            }
            refresh.abort();
        });
        Ok(Self {
            port,
            stop,
            thread: Mutex::new(None),
            completion,
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn shutdown(&self) {
        self.stop.send_replace(true);
    }

    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        let (lock, ready) = &*self.completion;
        let mut done = lock.lock();
        ready.wait_while_for(&mut done, |done| !*done, timeout);
        *done
    }

    pub fn wait(&self) {
        let thread = self.thread.lock().take();
        if let Some(thread) = thread {
            let _ = thread.join();
        } else {
            let (lock, ready) = &*self.completion;
            let mut done = lock.lock();
            while !*done {
                ready.wait(&mut done);
            }
        }
    }
}

struct SignalFinished(Arc<(Mutex<bool>, Condvar)>);

impl Drop for SignalFinished {
    fn drop(&mut self) {
        let (lock, ready) = &*self.0;
        *lock.lock() = true;
        ready.notify_all();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn update_snapshots(state: Arc<HttpState>, mut stop: watch::Receiver<bool>) {
    let mut interval = tokio::time::interval(SNAPSHOT_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    let mut last_refresh = std::time::Instant::now() - Duration::from_secs(1);
    loop {
        let from_notify = tokio::select! {
            _ = stop.wait_for(|value| *value) => return,
            _ = interval.tick() => false,
            _ = state.refresh.notified() => true,
        };
        if from_notify {
            let elapsed = last_refresh.elapsed();
            if elapsed < Duration::from_millis(50) {
                tokio::select! {
                    _ = stop.wait_for(|value| *value) => return,
                    _ = tokio::time::sleep(Duration::from_millis(50) - elapsed) => {},
                }
            }
        }
        last_refresh = std::time::Instant::now();
        let backend = state.backend.clone();
        let mode = state.mode;
        if let Ok(snapshots) =
            tokio::task::spawn_blocking(move || Snapshots::collect(backend.as_ref(), mode)).await
        {
            state.snapshots.store(Arc::new(snapshots));
        }
    }
}

fn error(status: u16, message: impl Into<String>) -> Response {
    Reply::json(status, json!({"error":message.into()})).response()
}

async fn handle(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let mut response = route(state, request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

fn is_local_host(host: &str, port: &str) -> bool {
    host.rsplit_once(':').is_some_and(|(addr, value)| {
        (addr == "127.0.0.1" || addr.eq_ignore_ascii_case("localhost")) && value == port
    })
}

fn is_same_origin(origin: &str, host: &str) -> bool {
    origin
        .strip_prefix("http://")
        .is_some_and(|value| value.eq_ignore_ascii_case(host))
}

async fn route(state: Arc<HttpState>, request: Request) -> Response {
    let route_started = std::time::Instant::now();
    let Some(host) = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|host| is_local_host(host, &state.port_text))
    else {
        return error(403, "仅接受本机地址");
    };
    let origin = request.headers().get(header::ORIGIN);
    if origin.is_some_and(|origin| !origin.to_str().is_ok_and(|v| is_same_origin(v, host))) {
        return error(403, "请求校验失败");
    }
    if request.method() == Method::GET {
        let last_event_id = request
            .headers()
            .get("last-event-id")
            .and_then(|value| value.to_str().ok())
            .and_then(|raw| raw.trim().parse::<usize>().ok());
        return get(&state, request.uri(), last_event_id).await;
    }
    if request.method() != Method::POST {
        return error(404, "此功能尚未接通");
    }

    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    let exact_query = parts
        .uri
        .path_and_query()
        .is_some_and(|value| value.as_str() == "/query");
    if !(exact_query && origin_is_absent(&parts.headers)) {
        let supplied = parts
            .headers
            .get("x-agentrt-csrf")
            .map_or(&[][..], HeaderValue::as_bytes);
        if state.csrf.is_empty() || !bool::from(state.csrf.as_bytes().ct_eq(supplied)) {
            return error(403, "请求校验失败");
        }
    }

    let limit = if state.mode == Mode::Console && path == "/api/attachments" {
        12
    } else {
        1
    } * 1024
        * 1024;
    if let Some(declared) = parts.headers.get(header::CONTENT_LENGTH) {
        let size = declared
            .to_str()
            .ok()
            .and_then(|value| value.parse::<usize>().ok());
        if size.is_none_or(|size| size > limit) {
            return invalid_input(state.mode);
        }
    }
    let Ok(Ok(raw)) = tokio::time::timeout(HTTP_TIMEOUT, to_bytes(body, limit)).await else {
        return invalid_input(state.mode);
    };
    let mut value = if raw.is_empty() && state.mode == Mode::Rpc {
        json!({})
    } else {
        match serde_json::from_slice::<Value>(&raw) {
            Ok(value) if value.is_object() => value,
            Err(err) if state.mode == Mode::Rpc => {
                return error(400, format!("Invalid JSON: {err}"))
            }
            _ => return invalid_input(state.mode),
        }
    };
    if state.mode == Mode::Console && path == "/api/chat/turns" {
        let stream = value.as_object_mut().unwrap().remove("stream");
        if stream.as_ref().is_some_and(truthy) {
            return streaming(state, value);
        }
    }
    let backend = state.backend.clone();
    let target = parts.uri.to_string();
    let http_admission_ms = route_started.elapsed().as_secs_f64() * 1000.0;
    let queue_started = std::time::Instant::now();
    if path == "/api/jobs" {
        if let Some(map) = value.as_object_mut() {
            map.insert(
                "_server_timings".to_owned(),
                json!({
                    "http_admission_ms": http_admission_ms,
                }),
            );
        }
    }
    let result = tokio::task::spawn_blocking(move || {
        let blocking_queue_ms = queue_started.elapsed().as_secs_f64() * 1000.0;
        if let Some(timings) = value
            .as_object_mut()
            .and_then(|map| map.get_mut("_server_timings"))
            .and_then(Value::as_object_mut)
        {
            timings.insert("blocking_queue_ms".to_owned(), json!(blocking_queue_ms));
        }
        (backend.dispatch("POST", &target, value), blocking_queue_ms)
    })
    .await;
    state.refresh.notify_one();
    match result {
        Ok((reply, blocking_queue_ms)) => {
            let mut resp = reply.response();
            let headers = resp.headers_mut();
            if let Ok(v) = HeaderValue::from_str(&format!("{http_admission_ms:.3}")) {
                headers.insert(
                    header::HeaderName::from_static("x-aios-http-admission-ms"),
                    v,
                );
            }
            if let Ok(v) = HeaderValue::from_str(&format!("{blocking_queue_ms:.3}")) {
                headers.insert(
                    header::HeaderName::from_static("x-aios-blocking-queue-ms"),
                    v,
                );
            }
            resp
        }
        Err(_) => error(500, "请求未完成，未自动重试"),
    }
}

fn origin_is_absent(headers: &HeaderMap) -> bool {
    !headers.contains_key(header::ORIGIN)
}

fn invalid_input(mode: Mode) -> Response {
    if mode == Mode::Rpc {
        error(400, "Invalid JSON or request size")
    } else {
        error(400, "输入无效或场景尚未接通")
    }
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64() != Some(0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

async fn get(state: &Arc<HttpState>, uri: &Uri, last_event_id: Option<usize>) -> Response {
    let path = uri.path();
    if state.mode == Mode::Console {
        if path == "/favicon.ico" {
            return Reply::bytes(204, "image/x-icon", vec![]).response();
        }
        if let Some(asset) = assets::asset(path) {
            return asset.response();
        }
        if path.starts_with("/static/") {
            return error(404, "资源不存在");
        }
        if path == "/api/status" {
            return state.snapshots.load().console.clone().unwrap().response();
        }
        if let Some(job_id) = path
            .strip_prefix("/api/jobs/")
            .and_then(|rest| rest.strip_suffix("/events"))
        {
            if !valid_job_id(job_id) {
                return error(404, "工程任务不存在");
            }
            return job_events_sse(Arc::clone(state), job_id.to_owned(), last_event_id).await;
        }
    }
    let kernel_status = match state.mode {
        Mode::Console => path == "/core/status",
        Mode::Rpc => matches!(
            uri.path_and_query().map(|part| part.as_str()),
            Some("/" | "/status" | "/core/status")
        ),
    };
    if kernel_status {
        return state.snapshots.load().kernel.clone().response();
    }
    let backend = state.backend.clone();
    let target = uri.to_string();
    match tokio::task::spawn_blocking(move || backend.dispatch("GET", &target, Value::Null)).await {
        Ok(reply) => reply.response(),
        Err(_) => error(500, "请求未完成，未自动重试"),
    }
}

fn valid_job_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

fn is_terminal_job_status(status: Option<&str>) -> bool {
    matches!(
        status,
        Some("succeeded" | "failed" | "expired" | "interrupted")
    )
}

async fn wait_for_job_update(
    changes: Option<&mut broadcast::Receiver<String>>,
    job_id: &str,
) -> bool {
    let Some(changes) = changes else {
        tokio::time::sleep(Duration::from_millis(50)).await;
        return true;
    };
    loop {
        match changes.recv().await {
            Ok(changed_id) if changed_id == job_id => return true,
            Ok(_) => {}
            // Each snapshot contains the full event history, including missed updates.
            Err(broadcast::error::RecvError::Lagged(_)) => return true,
            Err(broadcast::error::RecvError::Closed) => return false,
        }
    }
}

async fn job_events_sse(
    state: Arc<HttpState>,
    job_id: String,
    last_event_id: Option<usize>,
) -> Response {
    let target = format!("/api/jobs/{job_id}");
    let backend = state.backend.clone();
    // Subscribe before loading the snapshot so a concurrent save cannot be missed.
    let mut changes = backend.subscribe_job_changes();
    let initial_target = target.clone();
    let Ok(initial_reply) =
        tokio::task::spawn_blocking(move || backend.dispatch("GET", &initial_target, Value::Null))
            .await
    else {
        return error(500, "请求未完成，未自动重试");
    };
    if initial_reply.status_code() != 200 {
        return initial_reply.response();
    }
    let initial_job =
        serde_json::from_slice::<Value>(initial_reply.body_bytes()).unwrap_or_else(|_| json!({}));

    let (emit, events) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let mut sent = last_event_id.unwrap_or(0);
        let mut current = initial_job;
        let deadline = tokio::time::Instant::now() + JOB_EVENTS_TIMEOUT;
        loop {
            if emit.is_closed() {
                return;
            }
            if let Some(arr) = current.get("events").and_then(Value::as_array) {
                for (idx, ev) in arr.iter().enumerate() {
                    let seq = idx + 1;
                    if seq <= sent {
                        continue;
                    }
                    let frame = Event::default()
                        .id(seq.to_string())
                        .event("job_event")
                        .data(ev.to_string());
                    if emit.send(Ok(frame)).await.is_err() {
                        return;
                    }
                    sent = seq;
                }
            }
            if is_terminal_job_status(current["status"].as_str()) {
                let complete = json!({
                    "id": job_id,
                    "status": current["status"],
                    "deadline_met": current["deadline_met"],
                    "results": current["results"],
                    "events_total": sent,
                });
                let _ = emit
                    .send(Ok(Event::default()
                        .id((sent + 1).to_string())
                        .event("complete")
                        .data(complete.to_string())))
                    .await;
                return;
            }
            let refresh = tokio::select! {
                _ = emit.closed() => false,
                _ = tokio::time::sleep_until(deadline) => false,
                updated = wait_for_job_update(changes.as_mut(), &job_id) => updated,
            };
            if !refresh {
                return;
            }
            let backend = state.backend.clone();
            let update_target = target.clone();
            match tokio::task::spawn_blocking(move || {
                backend.dispatch("GET", &update_target, Value::Null)
            })
            .await
            {
                Ok(reply) if reply.status_code() == 200 => {
                    if let Ok(parsed) = serde_json::from_slice::<Value>(reply.body_bytes()) {
                        current = parsed;
                    }
                }
                _ => return,
            }
        }
    });

    let mut response =
        axum::response::IntoResponse::into_response(Sse::new(ReceiverStream::new(events)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response
}

fn streaming(state: Arc<HttpState>, value: Value) -> Response {
    let (emit, events) = mpsc::channel::<Result<Event, Infallible>>(32);
    let closed = CancelHandle::default();
    let disconnect = tokio::spawn({
        let emit = emit.clone();
        let closed = closed.clone();
        async move {
            emit.closed().await;
            closed.cancel();
        }
    });
    tokio::task::spawn_blocking(move || {
        let producer = Arc::new(Mutex::new(Some(emit.clone())));
        let observer_channel = producer.clone();
        let observer: EventSink = Arc::new(move |event, value| {
            if matches!(event, "delta" | "snapshot" | "started" | "rejected") {
                let channel = observer_channel.lock().clone();
                if let Some(channel) = channel {
                    let name = match event {
                        "started" => "started",
                        "rejected" => "rejected",
                        _ => "delta",
                    };
                    let frame = Ok(Event::default().event(name).data(value.to_string()));
                    if event == "snapshot" {
                        let _ = channel.try_send(frame);
                    } else {
                        let _ = channel.blocking_send(frame);
                    }
                }
            }
        });
        let (kind, data) = match state.backend.stream_with_cancel(value, observer, &closed) {
            Ok(result) => ("complete", result),
            Err(()) => ("failed", json!({"error":"请求未完成，未自动重试"})),
        };
        producer.lock().take();
        let _ = emit.blocking_send(Ok(Event::default().event(kind).data(data.to_string())));
        disconnect.abort();
        state.refresh.notify_one();
    });
    let mut response =
        axum::response::IntoResponse::into_response(Sse::new(ReceiverStream::new(events)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct StubBackend;

    impl Backend for StubBackend {
        fn dispatch(&self, method: &str, target: &str, _body: Value) -> Reply {
            if method == "GET" && target == "/api/jobs/job_test_1" {
                return Reply::json(
                    200,
                    json!({
                        "id": "job_test_1",
                        "status": "succeeded",
                        "deadline_met": true,
                        "events": [
                            {"task_id": "baseline", "state": "succeeded"},
                            {"task_id": "verify", "state": "succeeded"},
                        ],
                        "results": {"public": {"success": true}},
                    }),
                );
            }
            Reply::json(200, json!({"ok": true}))
        }

        fn stream(&self, _body: Value, _emit: EventSink) -> Result<Value, ()> {
            Ok(json!({}))
        }
    }

    struct BroadcastBackend {
        changes: broadcast::Sender<String>,
        snapshot_read: AtomicBool,
    }

    impl Backend for BroadcastBackend {
        fn dispatch(&self, _method: &str, target: &str, _body: Value) -> Reply {
            if target != "/api/jobs/job_push" {
                return Reply::json(200, json!({"ok": true}));
            }
            if !self.snapshot_read.swap(true, Ordering::Relaxed) {
                self.changes.send("job_other".to_owned()).unwrap();
                self.changes.send("job_push".to_owned()).unwrap();
                return Reply::json(200, json!({"status": "running", "events": ["queued"]}));
            }
            Reply::json(
                200,
                json!({"status": "succeeded", "events": ["queued", "verified"]}),
            )
        }

        fn subscribe_job_changes(&self) -> Option<broadcast::Receiver<String>> {
            Some(self.changes.subscribe())
        }

        fn stream(&self, _body: Value, _emit: EventSink) -> Result<Value, ()> {
            Ok(json!({}))
        }
    }

    #[test]
    fn job_events_sse_keeps_notification_sent_during_initial_snapshot() {
        let backend = BroadcastBackend {
            changes: broadcast::Sender::new(16),
            snapshot_read: AtomicBool::new(false),
        };
        let server = Server::start(0, Mode::Console, "csrf123".into(), Arc::new(backend)).unwrap();
        let addr = format!("127.0.0.1:{}", server.port());
        let mut socket = TcpStream::connect(&addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            socket,
            "GET /api/jobs/job_push/events HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();

        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        assert!(response.contains("200 OK"), "{response}");
        assert_eq!(
            response.matches("data: \"queued\"").count(),
            1,
            "{response}"
        );
        assert_eq!(
            response.matches("data: \"verified\"").count(),
            1,
            "{response}"
        );
        assert_eq!(response.matches("event: complete").count(), 1, "{response}");

        server.shutdown();
        server.wait();
    }

    #[test]
    fn job_events_sse_supports_last_event_id_resume() {
        let server =
            Server::start(0, Mode::Console, "csrf123".into(), Arc::new(StubBackend)).unwrap();
        let addr = format!("127.0.0.1:{}", server.port());

        let mut stream1 = TcpStream::connect(&addr).unwrap();
        stream1
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            stream1,
            "GET /api/jobs/job_test_1/events HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut raw1 = String::new();
        stream1.read_to_string(&mut raw1).unwrap();
        assert!(raw1.contains("200 OK"), "raw1={raw1}");
        assert!(raw1.contains("id: 1\n") || raw1.contains("id: 1\r\n"));
        assert!(raw1.contains("id: 2\n") || raw1.contains("id: 2\r\n"));
        assert!(raw1.contains("event: complete"));

        let mut stream2 = TcpStream::connect(&addr).unwrap();
        stream2
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(
            stream2,
            "GET /api/jobs/job_test_1/events HTTP/1.1\r\nHost: {addr}\r\nLast-Event-ID: 1\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut raw2 = String::new();
        stream2.read_to_string(&mut raw2).unwrap();
        assert!(raw2.contains("200 OK"), "raw2={raw2}");
        assert!(
            !raw2.contains("\"baseline\""),
            "should skip already acked event 1: {raw2}"
        );
        assert!(raw2.contains("\"verify\""));
        assert!(raw2.contains("id: 2"));
        assert!(raw2.contains("event: complete"));

        server.shutdown();
        server.wait();
    }
}
