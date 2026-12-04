use aios_model_service::profiles::ResolvedModelConfig;
use aios_model_service::streaming::{
    ChatStreamParser, ErrorMetadata, ResponsesStreamParser, MAX_BYTES,
};
use aios_model_service::upstream::UpstreamClient;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

fn event(value: Value) -> String {
    format!("data: {}\n\n", value)
}

#[test]
fn fragmented_unicode_tool_limits_count_codepoints() {
    let mut parser = ChatStreamParser::new("model", MAX_BYTES);
    let id = "工".repeat(256);
    let name = "字".repeat(256);
    let fragment = "🙂".repeat(8_000);
    for frame in [
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":id,"function":{"name":name,"arguments":fragment}}]}}]}),
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":fragment}}]},"finish_reason":"tool_calls"}]}),
    ] {
        parser.feed(event(frame).as_bytes(), &mut |_| {}).unwrap();
    }
    parser.feed(b"data: [DONE]\n\n", &mut |_| {}).unwrap();
    let calls = parser.finish().unwrap().tool_calls.unwrap();
    assert_eq!(calls[0]["id"], id);
    assert_eq!(calls[0]["function"]["arguments"], fragment.repeat(2));
    let mut parser = ChatStreamParser::new("model", MAX_BYTES);
    let frame = json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"工".repeat(257)}}]}}]});
    assert!(parser.feed(event(frame).as_bytes(), &mut |_| {}).is_err());
}

fn fixture_config(port: u16, protocol: &str) -> ResolvedModelConfig {
    ResolvedModelConfig {
        name: "fixture".into(),
        hostname: format!("http://127.0.0.1:{port}/v1"),
        backend: "vllm".into(),
        api_key: None,
        protocol: protocol.into(),
    }
}

#[test]
fn responses_final_only_and_empty_delta_are_distinct() {
    let final_event = event(
        json!({"type":"response.completed","response":{"status":"completed",
        "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"visible"}]}],
        "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}),
    );
    let mut final_only = ResponsesStreamParser::new("model", MAX_BYTES);
    final_only
        .feed(final_event.as_bytes(), &mut |_| {})
        .unwrap();
    assert_eq!(final_only.finish().unwrap().content, "visible");
    let mut streamed = ResponsesStreamParser::new("model", MAX_BYTES);
    streamed
        .feed(
            event(json!({"type":"response.output_text.delta","delta":""})).as_bytes(),
            &mut |_| {},
        )
        .unwrap();
    streamed.feed(final_event.as_bytes(), &mut |_| {}).unwrap();
    assert_eq!(streamed.finish().unwrap_err().code, "MODEL_STREAM_MISMATCH");
}

#[tokio::test]
async fn conflicting_provider_and_endpoint_are_rejected_before_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = fixture_config(listener.local_addr().unwrap().port(), "chat_completions");
    cfg.backend = "openai".into();
    cfg.api_key = Some(zeroize::Zeroizing::new("synthetic-fixture".into()));
    let (tx, _rx) = mpsc::channel(2);
    let client = UpstreamClient::new().unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        client.complete(&cfg, &json!({}), tx),
    )
    .await
    .expect("reject before sending")
    .unwrap_err();
    assert_eq!(err.status_code, 500);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

async fn serve(status: &str, body: String, content_type: &str) -> (u16, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let keep_body_open = content_type == "text/event-stream";
    let headers = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\n\r\n"
    );
    let (release, wait) = oneshot::channel();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                break;
            }
        }
        let socket = reader.get_mut();
        socket.write_all(headers.as_bytes()).await.unwrap();
        socket
            .write_all(format!("{:x}\r\n{body}\r\n", body.len()).as_bytes())
            .await
            .unwrap();
        if !keep_body_open {
            socket.write_all(b"0\r\n\r\n").await.unwrap();
        }
        socket.flush().await.unwrap();
        let _ = wait.await;
    });
    (port, release)
}

#[tokio::test]
async fn both_protocols_finish_while_the_http_body_is_still_open() {
    let delta = "中🙂";
    let chat = event(
        json!({"choices":[{"delta":{"content":delta, "reasoning_content":"PRIVATE"},"finish_reason":"stop"}]}),
    ) + "data: [DONE]\n\n";
    let responses = event(json!({"type":"response.output_text.delta", "delta":delta}))
        + &event(
            json!({"type":"response.completed","response":{"status":"completed",
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":delta}]}],
            "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}),
        );
    let client = UpstreamClient::new().unwrap();
    for (protocol, wire) in [("chat_completions", chat), ("responses", responses)] {
        let (port, release) = serve("200 OK", wire, "text/event-stream").await;
        let (tx, mut rx) = mpsc::channel(8);
        let out = tokio::time::timeout(
            Duration::from_secs(3),
            client.complete(
                &fixture_config(port, protocol),
                &json!({"messages":[{"role":"user","content":"fixture"}],"stream":true}),
                tx,
            ),
        )
        .await
        .expect("terminal event must complete without waiting for HTTP EOF")
        .unwrap();
        assert_eq!(out.content, delta);
        assert_eq!(rx.recv().await.unwrap(), delta);
        assert!(rx.recv().await.is_none());
        let _ = release.send(());
    }
}

#[tokio::test]
async fn http_and_stream_errors_only_report_numeric_whitelisted_metadata() {
    let client = UpstreamClient::new().unwrap();
    let error =
        json!({"code":"rate_limit_exceeded","param":"model","message":"PRIVATE-fixture-message"});
    for (protocol, status, content_type, body) in [
        (
            "chat_completions",
            "429 Too Many Requests",
            "application/json",
            json!({"error":error}).to_string(),
        ),
        (
            "chat_completions",
            "200 OK",
            "text/event-stream",
            event(json!({"error":error})),
        ),
        (
            "responses",
            "200 OK",
            "text/event-stream",
            event(json!({"type":"response.failed", "response":{"error":error}})),
        ),
    ] {
        let (port, release) = serve(status, body, content_type).await;
        let (tx, mut rx) = mpsc::channel(8);
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            client.complete(
                &fixture_config(port, protocol),
                &json!({"messages":[{"role":"user","content":"fixture"}],"stream":true}),
                tx,
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            err.metadata,
            ErrorMetadata {
                error_kind: 1,
                error_param: 8
            }
        );
        assert!(!format!("{err:?}").contains("PRIVATE"));
        assert!(rx.recv().await.is_none());
        let _ = release.send(());
    }
}
