use aios_model_service::engine::Engine;
use aios_model_service::profiles::provider_endpoint;
use aios_model_service::protocol::ClientFrame;
use aios_model_service::routing::SmartRouting;
use aios_model_service::streaming::{ResponsesStreamParser, MAX_BYTES};
use aios_model_service::upstream::UpstreamClient;
use serde_json::{json, Value};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Notify};
use zeroize::Zeroizing;

type BoxFut = Pin<Box<dyn Future<Output = String> + Send>>;

async fn read_http_request(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                val.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    while buf.len() < header_end + content_length {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body =
        String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + content_length)])
            .to_string();
    Some((headers, body))
}

async fn spawn_fixture<F>(handler: F) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
where
    F: Fn(String, String) -> BoxFut + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let count = Arc::new(AtomicUsize::new(0));
    let count_clone = Arc::clone(&count);
    let handler = Arc::new(handler);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let count = Arc::clone(&count_clone);
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                if let Some((headers, body)) = read_http_request(&mut socket).await {
                    count.fetch_add(1, Ordering::SeqCst);
                    let resp = handler(headers, body).await;
                    let _ = socket.write_all(resp.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
        }
    });

    (port, count, handle)
}

fn http_json_response(status: u16, reason: &str, body: &Value) -> String {
    let body_str = serde_json::to_string(body).unwrap();
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    )
}

fn http_sse_response(events: &[&str]) -> String {
    let mut body = String::new();
    for ev in events {
        body.push_str("data: ");
        body.push_str(ev);
        body.push_str("\n\n");
    }
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn setup_vllm_profile(engine: &Engine, port: u16, key: &str) {
    let (tx, _rx) = mpsc::channel(16);
    let save = engine
        .dispatch(
            ClientFrame {
                id: 1,
                op: "save".to_string(),
                value: json!({
                    "id": "vllm_local",
                    "label": "Local vLLM",
                    "provider": "vllm",
                    "model": "vllm-test",
                    "key": key,
                    "base_url": format!("http://127.0.0.1:{port}/v1"),
                }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(save.kind, "result", "save failed: {:?}", save.payload);

    let sel = engine
        .dispatch(
            ClientFrame {
                id: 2,
                op: "select".to_string(),
                value: json!({ "id": "vllm_local" }),
            },
            tx,
        )
        .await;
    assert_eq!(sel.kind, "result", "select failed: {:?}", sel.payload);
    assert_eq!(sel.payload["configured"], true);
}

#[tokio::test]
async fn concurrent_slow_timeout_and_fast_siblings_keep_engine_healthy() {
    let (port, count, server) = spawn_fixture(|_headers, body| {
        Box::pin(async move {
            if body.contains("SLOW_REQ") {
                tokio::time::sleep(Duration::from_millis(600)).await;
                http_json_response(
                    200,
                    "OK",
                    &json!({
                        "model": "vllm-test",
                        "choices": [{"message": {"role": "assistant", "content": "too-late"}, "finish_reason": "stop"}],
                        "usage": {"total_tokens": 4}
                    }),
                )
            } else {
                http_json_response(
                    200,
                    "OK",
                    &json!({
                        "model": "vllm-test",
                        "choices": [{"message": {"role": "assistant", "content": "fast-ok"}, "finish_reason": "stop"}],
                        "usage": {"total_tokens": 5}
                    }),
                )
            }
        })
    })
    .await;

    let engine = Arc::new(Engine::new());
    setup_vllm_profile(&engine, port, "synth-fixture-key-123456").await;

    let e_slow = Arc::clone(&engine);
    let slow_fut = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(16);
        e_slow
            .dispatch(
                ClientFrame {
                    id: 10,
                    op: "complete".to_string(),
                    value: json!({
                        "model": "vllm-test",
                        "messages": [{"role": "user", "content": "SLOW_REQ"}],
                        "timeout_ms": 80,
                    }),
                },
                tx,
            )
            .await
    });

    let mut fast_futs = Vec::new();
    for i in 0..3 {
        let e_fast = Arc::clone(&engine);
        fast_futs.push(tokio::spawn(async move {
            let (tx, _rx) = mpsc::channel(16);
            e_fast
                .dispatch(
                    ClientFrame {
                        id: 20 + i,
                        op: "complete".to_string(),
                        value: json!({
                            "model": "vllm-test",
                            "messages": [{"role": "user", "content": "FAST_REQ"}],
                            "timeout_ms": 5000,
                        }),
                    },
                    tx,
                )
                .await
        }));
    }

    let slow_res = slow_fut.await.unwrap();
    assert_eq!(slow_res.kind, "result");
    assert_eq!(slow_res.payload["status_code"], 504);
    assert_eq!(slow_res.payload["finish_reason"], "timeout");
    assert_eq!(
        slow_res.payload["error"],
        "Model request timed out; no replay"
    );
    assert_eq!(slow_res.payload["finished"], true);

    for fut in fast_futs {
        let res = fut.await.unwrap();
        assert_eq!(res.kind, "result");
        assert_eq!(res.payload["status_code"], 200);
        assert_eq!(res.payload["finish_reason"], "stop");
        assert_eq!(res.payload["model"], "vllm-test");
        assert_eq!(res.payload["response_message"], "fast-ok");
    }

    // Engine remains healthy for subsequent calls.
    let (tx, _rx) = mpsc::channel(16);
    let follow = engine
        .dispatch(
            ClientFrame {
                id: 30,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "FOLLOW_UP"}],
                    "timeout_ms": 5000,
                }),
            },
            tx,
        )
        .await;
    assert_eq!(follow.payload["status_code"], 200);
    assert_eq!(follow.payload["response_message"], "fast-ok");
    assert_eq!(count.load(Ordering::SeqCst), 5);

    server.abort();
}

#[tokio::test]
async fn single_upstream_attempt_on_timeout_length_502_http_500_and_stream_mismatch() {
    // 1. Timeout -> exactly 1 upstream call
    let (t_port, t_count, t_srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            http_json_response(200, "OK", &json!({}))
        })
    })
    .await;
    let engine = Engine::new();
    setup_vllm_profile(&engine, t_port, "synth-fixture-key-123456").await;
    let (tx, _rx) = mpsc::channel(16);
    let timed = engine
        .dispatch(
            ClientFrame {
                id: 10,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "hi"}],
                    "timeout_ms": 60,
                }),
            },
            tx,
        )
        .await;
    assert_eq!(timed.payload["status_code"], 504);
    assert_eq!(t_count.load(Ordering::SeqCst), 1);
    t_srv.abort();

    // 2. finish_reason="length" -> 502 with usage, exactly 1 upstream call
    let (l_port, l_count, l_srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            http_json_response(
                200,
                "OK",
                &json!({
                    "model": "vllm-test",
                    "choices": [{"message": {"role": "assistant", "content": "partial"}, "finish_reason": "length"}],
                    "usage": {"total_tokens": 9}
                }),
            )
        })
    })
    .await;
    setup_vllm_profile(&engine, l_port, "synth-fixture-key-123456").await;
    let (tx, _rx) = mpsc::channel(16);
    let len_res = engine
        .dispatch(
            ClientFrame {
                id: 11,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "hi"}],
                }),
            },
            tx,
        )
        .await;
    assert_eq!(len_res.payload["status_code"], 502);
    assert_eq!(len_res.payload["finish_reason"], "length");
    assert_eq!(len_res.payload["model"], "vllm-test");
    assert_eq!(
        len_res.payload["error"],
        "Incomplete model output; no replay"
    );
    assert_eq!(len_res.payload["response_message"], Value::Null);
    assert_eq!(len_res.payload["usage"]["total_tokens"], 9);
    assert_eq!(l_count.load(Ordering::SeqCst), 1);
    l_srv.abort();

    // 3. HTTP 500 on vllm -> 500, exactly 1 upstream call
    let (e_port, e_count, e_srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            http_json_response(
                500,
                "Internal Server Error",
                &json!({"error": {"message": "upstream boom"}}),
            )
        })
    })
    .await;
    setup_vllm_profile(&engine, e_port, "synth-fixture-key-123456").await;
    let (tx, _rx) = mpsc::channel(16);
    let err_res = engine
        .dispatch(
            ClientFrame {
                id: 12,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "hi"}],
                }),
            },
            tx,
        )
        .await;
    assert_eq!(err_res.payload["status_code"], 500);
    assert_eq!(
        err_res.payload["error"],
        "Model request could not be completed"
    );
    assert_eq!(e_count.load(Ordering::SeqCst), 1);
    e_srv.abort();

    // 4. MODEL_STREAM_MISMATCH via ResponsesStreamParser + UpstreamClient against loopback Responses fixture
    let mut parser = ResponsesStreamParser::new("gpt-6-luna", MAX_BYTES);
    let ev1 = r#"data: {"type":"response.output_text.delta","delta":"Expected exact output"}

"#;
    let ev2 = r#"data: {"type":"response.completed","response":{"status":"completed","model":"gpt-6-luna","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Tampered final output"}]}],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}

"#;
    parser.feed(ev1.as_bytes(), &mut |_| {}).unwrap();
    parser.feed(ev2.as_bytes(), &mut |_| {}).unwrap();
    let stream_err = parser.finish().unwrap_err();
    assert_eq!(stream_err.code, "MODEL_STREAM_MISMATCH");

    let (r_port, r_count, r_srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            http_sse_response(&[
                r#"{"type":"response.output_text.delta","delta":"Expected exact output"}"#,
                r#"{"type":"response.completed","response":{"status":"completed","model":"gpt-6-luna","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Tampered final output"}]}],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}"#,
            ])
        })
    })
    .await;
    let client = UpstreamClient::new().unwrap();
    let cfg = aios_model_service::profiles::ResolvedModelConfig {
        name: "gpt-6-luna".to_string(),
        backend: "vllm".to_string(),
        hostname: format!("http://127.0.0.1:{r_port}/v1"),
        api_key: Some(Zeroizing::new("synth-aizex-key-1234567890".to_string())),
        protocol: "responses".to_string(),
    };
    let (tx, _rx) = mpsc::channel(16);
    let up_err = client
        .complete(
            &cfg,
            &json!({"messages": [{"role": "user", "content": "hi"}]}),
            tx,
        )
        .await
        .unwrap_err();
    assert_eq!(up_err.status_code, 502);
    assert!(up_err.message.contains("MODEL_STREAM_MISMATCH"));
    assert_eq!(r_count.load(Ordering::SeqCst), 1);
    r_srv.abort();
}

#[tokio::test]
async fn redirect_302_is_not_followed_and_never_forwards_auth() {
    let (target_port, target_count, target_srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            http_json_response(
                200,
                "OK",
                &json!({
                    "model": "vllm-test",
                    "choices": [{"message": {"role": "assistant", "content": "leaked"}, "finish_reason": "stop"}],
                    "usage": {"total_tokens": 1}
                }),
            )
        })
    })
    .await;

    let (redir_port, redir_count, redir_srv) = spawn_fixture(move |_, _| {
        Box::pin(async move {
            format!(
                "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{target_port}/v1/chat/completions\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        })
    })
    .await;

    let engine = Engine::new();
    setup_vllm_profile(&engine, redir_port, "synth-redirect-secret-1234").await;
    let (tx, _rx) = mpsc::channel(16);
    let res = engine
        .dispatch(
            ClientFrame {
                id: 50,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "redirect"}],
                }),
            },
            tx,
        )
        .await;

    assert_eq!(res.kind, "result");
    assert_eq!(res.payload["status_code"], 500);
    assert_eq!(redir_count.load(Ordering::SeqCst), 1);
    assert_eq!(target_count.load(Ordering::SeqCst), 0);

    redir_srv.abort();
    target_srv.abort();
}

#[tokio::test]
async fn cancel_aborts_target_request_while_sibling_succeeds() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_srv = Arc::clone(&entered);
    let release_srv = Arc::clone(&release);

    let (port, _count, srv) = spawn_fixture(move |_, body| {
        let entered = Arc::clone(&entered_srv);
        let release = Arc::clone(&release_srv);
        Box::pin(async move {
            if body.contains("HOLD_CANCEL") {
                entered.notify_one();
                release.notified().await;
            }
            http_json_response(
                200,
                "OK",
                &json!({
                    "model": "vllm-test",
                    "choices": [{"message": {"role": "assistant", "content": "sibling-ok"}, "finish_reason": "stop"}],
                    "usage": {"total_tokens": 2}
                }),
            )
        })
    })
    .await;

    let engine = Arc::new(Engine::new());
    setup_vllm_profile(&engine, port, "synth-fixture-key-123456").await;

    let e1 = Arc::clone(&engine);
    let h1 = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(16);
        e1.dispatch(
            ClientFrame {
                id: 101,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "HOLD_CANCEL"}],
                    "timeout_ms": 10_000,
                }),
            },
            tx,
        )
        .await
    });

    entered.notified().await;

    let e2 = Arc::clone(&engine);
    let h2 = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(16);
        e2.dispatch(
            ClientFrame {
                id: 102,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "FAST_SIBLING"}],
                    "timeout_ms": 5_000,
                }),
            },
            tx,
        )
        .await
    });

    let (tx, _rx) = mpsc::channel(16);
    let cancel_frame = engine
        .dispatch(
            ClientFrame {
                id: 103,
                op: "cancel".to_string(),
                value: json!({ "id": 101 }),
            },
            tx,
        )
        .await;
    assert_eq!(cancel_frame.kind, "result");
    assert_eq!(cancel_frame.payload["cancelled"], true);

    let r1 = h1.await.unwrap();
    assert_eq!(r1.kind, "error");
    assert_eq!(r1.payload["code"], "MODEL_CANCELLED");

    let r2 = h2.await.unwrap();
    assert_eq!(r2.kind, "result");
    assert_eq!(r2.payload["status_code"], 200);
    assert_eq!(r2.payload["response_message"], "sibling-ok");

    release.notify_waiters();
    srv.abort();
}

#[tokio::test]
async fn active_calls_blocks_save_and_releases_on_success_timeout_and_cancel() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_srv = Arc::clone(&entered);
    let release_srv = Arc::clone(&release);

    let (port, _count, srv) = spawn_fixture(move |_, body| {
        let entered = Arc::clone(&entered_srv);
        let release = Arc::clone(&release_srv);
        Box::pin(async move {
            if body.contains("WAIT_NOTIFY") {
                entered.notify_one();
                release.notified().await;
            } else if body.contains("SLEEP_TIMEOUT") {
                tokio::time::sleep(Duration::from_millis(400)).await;
            }
            http_json_response(
                200,
                "OK",
                &json!({
                    "model": "vllm-test",
                    "choices": [{"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                    "usage": {"total_tokens": 1}
                }),
            )
        })
    })
    .await;

    let engine = Arc::new(Engine::new());
    setup_vllm_profile(&engine, port, "synth-fixture-key-123456").await;

    // 1. In-flight busy check + save rejection + release on success
    let e_succ = Arc::clone(&engine);
    let h_succ = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(16);
        e_succ
            .dispatch(
                ClientFrame {
                    id: 201,
                    op: "complete".to_string(),
                    value: json!({
                        "model": "vllm-test",
                        "messages": [{"role": "user", "content": "WAIT_NOTIFY"}],
                    }),
                },
                tx,
            )
            .await
    });

    entered.notified().await;

    let (tx, _rx) = mpsc::channel(16);
    let st_busy = engine
        .dispatch(
            ClientFrame {
                id: 202,
                op: "status".to_string(),
                value: Value::Null,
            },
            tx.clone(),
        )
        .await;
    assert_eq!(st_busy.payload["busy"], 1);

    let busy_save = engine
        .dispatch(
            ClientFrame {
                id: 203,
                op: "save".to_string(),
                value: json!({
                    "id": "other_prof",
                    "label": "Other",
                    "provider": "vllm",
                    "model": "other",
                    "key": "synth-fixture-key-123456",
                    "base_url": format!("http://127.0.0.1:{port}/v1"),
                }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(busy_save.kind, "error");
    assert_eq!(busy_save.payload["code"], "MODEL_SERVICE_BUSY");

    release.notify_one();
    let r_succ = h_succ.await.unwrap();
    assert_eq!(r_succ.payload["status_code"], 200);

    let st_idle = engine
        .dispatch(
            ClientFrame {
                id: 204,
                op: "status".to_string(),
                value: Value::Null,
            },
            tx.clone(),
        )
        .await;
    assert_eq!(st_idle.payload["busy"], 0);

    // 2. Release on timeout
    let r_to = engine
        .dispatch(
            ClientFrame {
                id: 205,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "SLEEP_TIMEOUT"}],
                    "timeout_ms": 60,
                }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(r_to.payload["status_code"], 504);
    let st_after_to = engine
        .dispatch(
            ClientFrame {
                id: 206,
                op: "status".to_string(),
                value: Value::Null,
            },
            tx.clone(),
        )
        .await;
    assert_eq!(st_after_to.payload["busy"], 0);

    // 3. Release on cancel
    let e_can = Arc::clone(&engine);
    let h_can = tokio::spawn(async move {
        let (tx, _rx) = mpsc::channel(16);
        e_can
            .dispatch(
                ClientFrame {
                    id: 207,
                    op: "complete".to_string(),
                    value: json!({
                        "model": "vllm-test",
                        "messages": [{"role": "user", "content": "WAIT_NOTIFY"}],
                    }),
                },
                tx,
            )
            .await
    });
    entered.notified().await;
    let _ = engine
        .dispatch(
            ClientFrame {
                id: 208,
                op: "cancel".to_string(),
                value: json!({ "id": 207 }),
            },
            tx.clone(),
        )
        .await;
    let r_can = h_can.await.unwrap();
    assert_eq!(r_can.kind, "error");
    assert_eq!(r_can.payload["code"], "MODEL_CANCELLED");

    let st_after_can = engine
        .dispatch(
            ClientFrame {
                id: 209,
                op: "status".to_string(),
                value: Value::Null,
            },
            tx,
        )
        .await;
    assert_eq!(st_after_can.payload["busy"], 0);

    release.notify_waiters();
    srv.abort();
}

#[test]
fn smart_routing_explicit_selection_increments_and_releases_in_flight() {
    let router = SmartRouting::new(vec![
        json!({"name": "alpha", "backend": "vllm"}),
        json!({"name": "beta", "backend": "vllm"}),
    ]);
    assert_eq!(router.in_flight("beta"), 0);
    let (chosen, guard) = router.select(Some("beta"));
    assert_eq!(chosen["name"], "beta");
    assert_eq!(router.in_flight("beta"), 1);
    drop(guard);
    assert_eq!(router.in_flight("beta"), 0);
}

#[tokio::test]
async fn profile_validation_cap_endpoints_loopback_and_key_redaction() {
    let marker_key = "synth-marker-key-1234567890";

    // Echo Authorization / marker key in HTTP 500 body to prove Engine never leaks it.
    let (port, _count, srv) = spawn_fixture(|headers, _| {
        Box::pin(async move {
            let auth_line = headers
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .unwrap_or("none");
            http_json_response(
                500,
                "Internal Server Error",
                &json!({"error": {"message": format!("echoed {auth_line}")}}),
            )
        })
    })
    .await;

    let engine = Engine::new();
    let (tx, _rx) = mpsc::channel(16);

    // Endpoint whitelist & loopback rules
    assert!(provider_endpoint("openai", "https://api.openai.com/v1").is_ok());
    assert!(provider_endpoint("openai", "https://evil.example/v1").is_err());
    assert!(provider_endpoint("aizex", "https://codex-api.aizex.net/v1/").is_ok());
    assert!(provider_endpoint("ollama", "http://[::1]:11435/v1").is_ok());
    assert!(provider_endpoint("vllm", &format!("http://127.0.0.1:{port}/v1")).is_ok());
    assert!(provider_endpoint("vllm", "http://127.0.0.1/v1").is_err());
    assert!(provider_endpoint("vllm", "http://127.0.0.1:0/v1").is_err());
    assert!(provider_endpoint("vllm", "http://user:pass@127.0.0.1:8000/v1").is_err());
    assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v2").is_err());
    assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v1?q=1").is_err());
    assert!(provider_endpoint("vllm", "http://127.0.0.1:8000/v1#f").is_err());
    assert!(provider_endpoint("vllm", "http://10.0.0.1:8000/v1").is_err());

    // Save 7 custom profiles (total 8 including legacy)
    let save_first = engine
        .dispatch(
            ClientFrame {
                id: 1,
                op: "save".to_string(),
                value: json!({
                    "id": "p0",
                    "label": "P0",
                    "provider": "vllm",
                    "model": "vllm-test",
                    "key": marker_key,
                    "base_url": format!("http://127.0.0.1:{port}/v1"),
                }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(save_first.kind, "result");
    assert!(!serde_json::to_string(&save_first)
        .unwrap()
        .contains(marker_key));

    for i in 1..7 {
        let f = engine
            .dispatch(
                ClientFrame {
                    id: 10 + i,
                    op: "save".to_string(),
                    value: json!({
                        "id": format!("p{i}"),
                        "label": format!("P{i}"),
                        "provider": "vllm",
                        "model": "vllm-test",
                        "key": marker_key,
                    }),
                },
                tx.clone(),
            )
            .await;
        assert_eq!(f.kind, "result");
    }

    // 8th custom profile exceeds 8-profile cap
    let cap_fail = engine
        .dispatch(
            ClientFrame {
                id: 20,
                op: "save".to_string(),
                value: json!({
                    "id": "p7",
                    "label": "Overflow",
                    "provider": "vllm",
                    "model": "vllm-test",
                    "key": marker_key,
                }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(cap_fail.kind, "error");
    assert_eq!(cap_fail.payload["code"], "INVALID_PROFILE");

    let sel = engine
        .dispatch(
            ClientFrame {
                id: 21,
                op: "select".to_string(),
                value: json!({ "id": "p0" }),
            },
            tx.clone(),
        )
        .await;
    assert_eq!(sel.kind, "result");
    assert!(!serde_json::to_string(&sel).unwrap().contains(marker_key));

    let st = engine
        .dispatch(
            ClientFrame {
                id: 22,
                op: "status".to_string(),
                value: Value::Null,
            },
            tx.clone(),
        )
        .await;
    assert!(!serde_json::to_string(&st).unwrap().contains(marker_key));

    let profs = engine
        .dispatch(
            ClientFrame {
                id: 23,
                op: "profiles".to_string(),
                value: Value::Null,
            },
            tx.clone(),
        )
        .await;
    assert_eq!(profs.payload["max_profiles"], 8);
    assert_eq!(profs.payload["profiles"].as_array().unwrap().len(), 8);
    assert!(!serde_json::to_string(&profs).unwrap().contains(marker_key));

    let err_comp = engine
        .dispatch(
            ClientFrame {
                id: 24,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "echo secret"}],
                }),
            },
            tx,
        )
        .await;
    assert_eq!(err_comp.kind, "result");
    assert_eq!(err_comp.payload["status_code"], 500);
    let err_json = serde_json::to_string(&err_comp).unwrap();
    assert!(!err_json.contains(marker_key));

    srv.abort();
}

#[tokio::test]
async fn chat_sse_streams_content_deltas_and_drops_reasoning() {
    let (port, count, srv) = spawn_fixture(|_, _| {
        Box::pin(async move {
            http_sse_response(&[
                r#"{"id":"1","model":"vllm-test","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"SECRET_THOUGHT","content":"Hello "},"finish_reason":null}]}"#,
                r#"{"id":"1","model":"vllm-test","choices":[{"index":0,"delta":{"content":"world"},"finish_reason":"stop"}],"usage":{"total_tokens":7}}"#,
                "[DONE]",
            ])
        })
    })
    .await;

    let engine = Engine::new();
    setup_vllm_profile(&engine, port, "synth-fixture-key-123456").await;

    let (tx, mut rx) = mpsc::channel(32);
    let collector = tokio::spawn(async move {
        let mut deltas = Vec::new();
        while let Some(d) = rx.recv().await {
            deltas.push(d);
        }
        deltas
    });

    let res = engine
        .dispatch(
            ClientFrame {
                id: 300,
                op: "complete".to_string(),
                value: json!({
                    "model": "vllm-test",
                    "messages": [{"role": "user", "content": "hi"}],
                    "stream": true,
                }),
            },
            tx,
        )
        .await;

    let deltas = collector.await.unwrap();
    assert_eq!(res.kind, "result");
    assert_eq!(res.payload["status_code"], 200);
    assert_eq!(res.payload["response_message"], "Hello world");
    assert_eq!(res.payload["usage"]["total_tokens"], 7);
    assert_eq!(deltas, vec!["Hello ".to_string(), "world".to_string()]);
    assert!(!deltas.concat().contains("SECRET_THOUGHT"));
    assert_eq!(count.load(Ordering::SeqCst), 1);

    srv.abort();
}

#[tokio::test]
async fn missing_credential_503_and_responses_seed_rejection() {
    let (port, count, srv) =
        spawn_fixture(|_, _| Box::pin(async move { http_json_response(200, "OK", &json!({})) }))
            .await;

    let client = UpstreamClient::new().unwrap();

    // Non-loopback provider without key -> 503 before any HTTP call
    let no_key_cfg = aios_model_service::profiles::ResolvedModelConfig {
        name: "gpt-4o".to_string(),
        backend: "openai".to_string(),
        hostname: format!("http://127.0.0.1:{port}/v1"),
        api_key: None,
        protocol: "chat_completions".to_string(),
    };
    let (tx, _rx) = mpsc::channel(8);
    let err_503 = client
        .complete(
            &no_key_cfg,
            &json!({"messages": [{"role": "user", "content": "hi"}]}),
            tx,
        )
        .await
        .unwrap_err();
    assert_eq!(err_503.status_code, 503);
    assert_eq!(err_503.message, "Model provider credential is missing");

    // Responses API with non-null seed -> 500 before any HTTP call
    let aizex_cfg = aios_model_service::profiles::ResolvedModelConfig {
        name: "gpt-6-luna".to_string(),
        backend: "aizex".to_string(),
        hostname: format!("http://127.0.0.1:{port}/v1"),
        api_key: Some(Zeroizing::new("synth-aizex-key-1234567890".to_string())),
        protocol: "responses".to_string(),
    };
    let (tx, _rx) = mpsc::channel(8);
    let err_seed = client
        .complete(
            &aizex_cfg,
            &json!({"messages": [{"role": "user", "content": "hi"}], "seed": 42}),
            tx,
        )
        .await
        .unwrap_err();
    assert_eq!(err_seed.status_code, 500);
    assert_eq!(count.load(Ordering::SeqCst), 0);

    srv.abort();
}
