use aios_web::{Backend, EventSink, Mode, Reply, Server};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct TestBackend {
    requests: AtomicUsize,
    profile: Mutex<String>,
    observer: Mutex<Option<EventSink>>,
}

impl Backend for TestBackend {
    fn dispatch(&self, method: &str, target: &str, body: Value) -> Reply {
        match (method, target) {
            ("GET", "/api/status" | "/core/status") => {
                self.requests.fetch_add(1, Ordering::Relaxed);
                Reply::json(200, json!({"profile":*self.profile.lock().unwrap()}))
            }
            ("POST", "/api/model-profiles/select") => {
                *self.profile.lock().unwrap() = body["id"].as_str().unwrap().into();
                Reply::json(200, body)
            }
            ("POST", "/query") => Reply::json(200, body),
            _ => Reply::json(404, json!({"error":"missing route"})),
        }
    }

    fn stream(&self, body: Value, emit: EventSink) -> Result<Value, ()> {
        assert!(body.get("stream").is_none());
        if body["fail"] == true {
            return Err(());
        }
        emit("delta", json!({"text":"流"}));
        *self.observer.lock().unwrap() = Some(emit);
        Ok(json!({"message":"done"}))
    }
}

fn server(mode: Mode) -> (Server, Arc<TestBackend>) {
    let backend = Arc::new(TestBackend::default());
    let server = Server::start(0, mode, "test-token".into(), backend.clone()).unwrap();
    (server, backend)
}

fn response(
    server: &Server,
    method: &str,
    path: &str,
    host: &str,
    headers: &str,
    body: &str,
) -> String {
    let mut connection = TcpStream::connect(("127.0.0.1", server.port())).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(connection, "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}", body.len()).unwrap();
    let mut result = Vec::new();
    connection.read_to_end(&mut result).unwrap();
    String::from_utf8_lossy(&result).into_owned()
}

const CSRF: &str = "X-AgentRT-CSRF: test-token\r\n";

#[test]
fn guards_assets_and_rpc_contract() {
    let (server, _) = server(Mode::Console);
    let host = format!("127.0.0.1:{}", server.port());
    let get = |path: &str| response(&server, "GET", path, &host, "", "");
    let post = |path: &str, headers: &str, body: &str| {
        response(&server, "POST", path, &host, headers, body)
    };
    let chat = get("/");
    assert!(chat.contains("/static/native-chat.js") && chat.contains("katex.min.js"));
    assert!(get("/console/").contains("/static/native-console.js"));
    assert!(get("/static/vendor/katex/fonts/KaTeX_Main-Regular.woff2").contains("font/woff2"));
    assert!(get("/static/unknown.css").starts_with("HTTP/1.1 404"));
    assert!(get("/missing").starts_with("HTTP/1.1 404"));
    assert!(
        chat.contains("cache-control: no-store")
            && chat.contains("x-content-type-options: nosniff")
    );
    assert!(response(&server, "GET", "/", "example.invalid", "", "").starts_with("HTTP/1.1 403"));
    assert!(post("/api/jobs", "", "{}").starts_with("HTTP/1.1 403"));
    assert!(post("/api/jobs", "X-AgentRT-CSRF: bad\r\n", "{}").starts_with("HTTP/1.1 403"));
    assert!(post("/api/jobs", CSRF, "{").starts_with("HTTP/1.1 400"));
    let mut oversized = TcpStream::connect(("127.0.0.1", server.port())).unwrap();
    oversized
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(oversized, "POST /api/jobs HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Length: 1048577\r\n{CSRF}\r\n").unwrap();
    let mut rejected = String::new();
    oversized.read_to_string(&mut rejected).unwrap();
    assert!(rejected.starts_with("HTTP/1.1 400"));
    assert!(post("/query", "", "{}").starts_with("HTTP/1.1 200"));
    assert!(post("/query", "Origin: http://example.invalid\r\n", "{}").starts_with("HTTP/1.1 403"));
    let origin = format!("Origin: http://{host}\r\n");
    assert!(post("/query", &origin, "{}").starts_with("HTTP/1.1 403"));
    assert!(post("/query", &format!("{origin}{CSRF}"), "{}").starts_with("HTTP/1.1 200"));
    server.shutdown();
    server.wait();
    assert!(TcpStream::connect(("127.0.0.1", server.port())).is_err());

    let (rpc, _) = self::server(Mode::Rpc);
    let host = format!("127.0.0.1:{}", rpc.port());
    for alias in ["/", "/status", "/core/status"] {
        assert!(response(&rpc, "GET", alias, &host, "", "").contains("application/json"));
    }
    rpc.shutdown();
    rpc.wait();
}

#[test]
fn event_terminal_is_unique_and_stream_closes() {
    let (server, backend) = server(Mode::Console);
    let host = format!("127.0.0.1:{}", server.port());
    let events = response(
        &server,
        "POST",
        "/api/chat/turns",
        &host,
        CSRF,
        r#"{"stream":true}"#,
    );
    assert!(events.contains("text/event-stream; charset=utf-8"));
    assert_eq!(events.matches("event: delta").count(), 1);
    assert_eq!(events.matches("event: complete").count(), 1);
    let observer = backend.observer.lock().unwrap().take().unwrap();
    observer("delta", json!("late"));
    let failed = response(
        &server,
        "POST",
        "/api/chat/turns",
        &host,
        CSRF,
        r#"{"stream":true,"fail":true}"#,
    );
    assert_eq!(failed.matches("event: failed").count(), 1);
    assert!(!failed.contains("event: complete"));
    server.shutdown();
    server.wait();
}

#[test]
fn reads_use_snapshot_and_mutations_become_visible() {
    let (server, backend) = server(Mode::Console);
    let host = format!("127.0.0.1:{}", server.port());
    for _ in 0..20 {
        assert!(response(&server, "GET", "/api/status", &host, "", "").starts_with("HTTP/1.1 200"));
    }
    assert!(backend.requests.load(Ordering::Relaxed) < 20);
    assert!(response(
        &server,
        "POST",
        "/api/model-profiles/select",
        &host,
        CSRF,
        r#"{"id":"new-profile"}"#
    )
    .starts_with("HTTP/1.1 200"));
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        if response(&server, "GET", "/api/status", &host, "", "").contains("new-profile") {
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    server.shutdown();
    server.wait();
}

#[test]
fn partial_request_is_replayed_and_an_existing_port_cannot_be_rebound() {
    let (server, _) = server(Mode::Console);
    assert!(Server::start(
        server.port(),
        Mode::Console,
        "other-token".into(),
        Arc::new(TestBackend::default())
    )
    .is_err());
    let mut connection = TcpStream::connect(("127.0.0.1", server.port())).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    connection.write_all(b"GET /api/sta").unwrap();
    std::thread::sleep(Duration::from_millis(10));
    write!(connection, "tus HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://example.invalid\r\nConnection: close\r\n\r\n", server.port()).unwrap();
    let mut raw = String::new();
    connection.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 403"));
    server.shutdown();
    server.wait();
}
