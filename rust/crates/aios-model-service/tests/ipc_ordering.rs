use aios_model_service::client::{ClientOptions, ServiceClient};
use aios_model_service::protocol::{read_frame, write_frame, ClientFrame, ServerFrame};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

const BINARY: &str = env!("CARGO_BIN_EXE_aios-model-service");
const WAIT: Duration = Duration::from_secs(5);

fn frame(id: u64, op: &str, value: Value) -> ClientFrame {
    ClientFrame {
        id,
        op: op.into(),
        value,
    }
}

#[test]
fn controls_and_cancellation_follow_wire_order_before_any_request_is_awaited() {
    let mut child = Command::new(BINARY)
        .args(["--transport", "stdio-pipe"])
        .env_clear()
        .envs(ServiceClient::child_env())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = child.stdout.take().unwrap();
    assert_eq!(
        read_frame::<_, ServerFrame>(&mut output)
            .unwrap()
            .unwrap()
            .kind,
        "hello"
    );

    let save = frame(
        1,
        "save",
        json!({
            "id": "local", "label": "Local", "model": "local-model", "provider": "vllm",
            "key": "synthetic-key-for-test",
        }),
    );
    assert!(!format!("{save:?}").contains("synthetic-key-for-test"));
    let mut wire = Vec::new();
    for request in [
        save,
        frame(2, "select", json!({"id":"local"})),
        frame(3, "status", Value::Null),
        frame(
            4,
            "complete",
            json!({"model": "mock-aios-core", "per_token_delay": 1, "timeout_ms": 4000}),
        ),
        frame(5, "cancel", json!({"id":4})),
        frame(6, "complete", json!({"model":"mock-aios-core"})),
    ] {
        write_frame(&mut wire, &request).unwrap();
    }
    input.write_all(&wire).unwrap();
    let mut results = HashMap::new();
    for _ in 0..6 {
        let reply = read_frame::<_, ServerFrame>(&mut output).unwrap().unwrap();
        results.insert(reply.id, reply);
    }
    assert_eq!(results[&1].kind, "result");
    assert_eq!(results[&2].payload["configured"], true);
    assert_eq!(results[&3].payload["profile_id"], "local");
    assert_eq!(results[&4].payload["code"], "MODEL_CANCELLED");
    assert_eq!(results[&5].payload["cancelled"], true);
    assert_eq!(results[&6].payload["status_code"], 200);
    drop(input);
    assert!(child.wait().unwrap().success());
}

#[test]
fn a_paused_observer_preserves_its_stream_and_does_not_block_siblings() {
    const PIECES: usize = 900;
    let fixture = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = fixture.local_addr().unwrap().port();
    let serve = thread::spawn(move || {
        let (mut connection, _) = fixture.accept().unwrap();
        let mut reader = BufReader::new(&mut connection);
        let mut length = 0;
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some((key, val)) = line.split_once(':') {
                if key.eq_ignore_ascii_case("content-length") {
                    length = val.trim().parse().unwrap();
                }
            }
        }
        reader.read_exact(&mut vec![0; length]).unwrap();
        let delta =
            "data: {\"model\":\"fixture\",\"choices\":[{\"delta\":{\"content\":\"中\"}}]}\n\n";
        let body = delta.repeat(PIECES) + "data: {\"model\":\"fixture\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        write!(connection, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    let client =
        Arc::new(ServiceClient::spawn(Path::new(BINARY), ClientOptions::default()).unwrap());
    client.request("save", json!({"id":"local","provider":"vllm","model":"fixture","label":"Local","key":"synthetic-key-for-test","base_url":format!("http://127.0.0.1:{port}/v1")}), &mut |_|{}, WAIT).unwrap();
    client
        .request("select", json!({"id":"local"}), &mut |_| {}, WAIT)
        .unwrap();
    let (entered, paused) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let slow_client = Arc::clone(&client);
    let slow = thread::spawn(move || {
        let mut observed = String::new();
        let result = slow_client.request("complete", json!({"model":"fixture","stream":true,"messages":[{"role":"user","content":"local"}]}), &mut |delta| {
            if observed.is_empty() {
                entered.send(()).unwrap();
                released.recv_timeout(WAIT * 2).unwrap();
            }
            observed.push_str(delta);
        }, WAIT * 3).unwrap();
        (result, observed)
    });
    paused.recv_timeout(WAIT).unwrap();
    serve.join().unwrap();
    // Wait until the upstream future has finished consuming its 900 events,
    // while its observer is still deliberately paused.
    let until = std::time::Instant::now() + WAIT;
    loop {
        let status = client
            .request("status", Value::Null, &mut |_| {}, WAIT)
            .unwrap();
        if status["busy"] == 0 {
            break;
        }
        assert!(std::time::Instant::now() < until);
        thread::yield_now();
    }
    let sibling = client
        .request(
            "complete",
            json!({"model":"mock-aios-core"}),
            &mut |_| {},
            WAIT,
        )
        .unwrap();
    assert_eq!(sibling["status_code"], 200);
    release.send(()).unwrap();
    let (result, observed) = slow.join().unwrap();
    assert_eq!(observed, "中".repeat(PIECES));
    assert_eq!(result["response_message"], observed);
    assert!(client.close(WAIT).unwrap().success());
}
#[test]
fn killing_the_process_reaps_it_and_wakes_pending_callers() {
    let client =
        Arc::new(ServiceClient::spawn(Path::new(BINARY), ClientOptions::default()).unwrap());
    let call = Arc::clone(&client);
    let running = thread::spawn(move || {
        call.request(
            "complete",
            json!({"model": "mock-aios-core", "per_token_delay": 1.0}),
            &mut |_| {},
            WAIT * 3,
        )
    });
    let until = std::time::Instant::now() + WAIT;
    loop {
        let status = client
            .request("status", Value::Null, &mut |_| {}, WAIT)
            .unwrap();
        if status["busy"] == 1 {
            break;
        }
        assert!(std::time::Instant::now() < until);
        thread::yield_now();
    }
    assert!(!client.kill().unwrap().success());
    assert!(running.join().unwrap().is_err());
    assert!(!client.is_alive());
    assert!(!client.close(WAIT).unwrap().success());
}
