//! Resident client protocol tests that run without the `aios-worker` binary.
//!
//! A scripted in-memory daemon (over a loopback socket pair) speaks the exact
//! resident protocol so the framing, timeout and poisoning behaviour can be
//! verified independently of the real worker/daemon implementation.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use aios_proto::{ResidentResponse, RESIDENT_FRAME_MAX_BYTES};
use aios_worker::client::ResidentClient;
use serde_json::Value;

/// A connected loopback socket pair: `(client, server)`.
fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let address = listener.local_addr().expect("local addr");
    let client = TcpStream::connect(address).expect("connect loopback");
    let (server, _) = listener.accept().expect("accept loopback");
    client.set_nodelay(true).expect("nodelay client");
    server.set_nodelay(true).expect("nodelay server");
    (client, server)
}

/// Build a client over the loopback pair (the `from_stdio` generic transport).
fn client_from(stream: &TcpStream) -> ResidentClient {
    ResidentClient::from_stdio(
        stream.try_clone().expect("clone reader"),
        stream.try_clone().expect("clone writer"),
        std::process::id(),
    )
}

/// Decode one request frame exactly as the daemon sees it.
fn decode_request(frame: &[u8]) -> (String, Option<String>, Option<Value>) {
    let value: Value = serde_json::from_slice(frame).expect("request is JSON");
    (
        value["op"].as_str().expect("op field").to_owned(),
        value["operation"].as_str().map(ToOwned::to_owned),
        value.get("params").cloned(),
    )
}

/// Serialise one response as NDJSON, optionally with a u32 BE length prefix.
fn response_frame(response: &ResidentResponse, length_prefixed: bool) -> Vec<u8> {
    let payload = serde_json::to_vec(response).expect("response is JSON");
    if !length_prefixed {
        let mut frame = payload;
        frame.push(b'\n');
        return frame;
    }
    let mut frame = Vec::with_capacity(payload.len() + 4);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

/// Read one request line from the scripted daemon side.
fn read_request_line<R: Read>(reader: &mut BufReader<R>) -> Vec<u8> {
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line).expect("read request");
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    line
}

#[test]
fn ndjson_ping_exec_and_length_prefixed_response_round_trip() {
    let (client_stream, server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let mut writer = server_stream;
        for index in 0..3 {
            let line = read_request_line(&mut reader);
            let (op, operation, params) = decode_request(&line);
            let response = match op.as_str() {
                "ping" => ResidentResponse::pong(4242, Some(7 * 1024 * 1024), 12.5),
                "exec" => {
                    assert_eq!(operation.as_deref(), Some("math.calculate"));
                    assert_eq!(params.expect("params")["expression"], "(10+5)*2");
                    ResidentResponse::executed(4242, serde_json::json!({"result": 30}))
                }
                "shutdown" => ResidentResponse::goodbye(),
                other => panic!("unexpected op {other}"),
            };
            // Exercise both framings: the ping is NDJSON, the exec carries the
            // optional 4-byte big-endian length prefix.
            writer
                .write_all(&response_frame(&response, index == 1))
                .expect("write response");
        }
    });

    let mut client = client_from(&client_stream);
    let pong = client.ping(Duration::from_secs(2)).expect("ping");
    assert!(pong.ok);
    assert_eq!(pong.pid, Some(4242));
    assert_eq!(pong.rss_bytes, Some(7 * 1024 * 1024));
    assert_eq!(client.pid(), 4242);

    let response = client
        .execute(
            "math.calculate",
            &serde_json::json!({"expression": "(10+5)*2"}),
            Duration::from_secs(2),
        )
        .expect("exec");
    assert_eq!(response.result, Some(serde_json::json!({"result": 30})));

    client.shutdown().expect("shutdown");
    server.join().expect("scripted daemon");
}

#[test]
fn eof_before_response_is_an_io_error() {
    let (client_stream, server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream);
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "ping");
        // Return without answering: the client must see EOF, not hang.
    });
    let mut client = client_from(&client_stream);
    let error = client
        .ping(Duration::from_secs(2))
        .expect_err("EOF must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    server.join().expect("scripted daemon");
}

#[test]
fn timeout_is_reported_and_poisons_the_client() {
    let (client_stream, server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream);
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "ping");
        std::thread::sleep(Duration::from_millis(250));
    });
    let mut client = client_from(&client_stream);
    let error = client
        .ping(Duration::from_millis(40))
        .expect_err("timeout must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    // The stream may be desynchronised by the late frame: later calls must
    // fail fast instead of consuming a stale answer.
    let started = Instant::now();
    let poisoned = client.ping(Duration::from_secs(2)).expect_err("poisoned");
    assert_eq!(poisoned.kind(), std::io::ErrorKind::BrokenPipe);
    assert!(started.elapsed() < Duration::from_millis(100));
    server.join().expect("scripted daemon");
}

#[test]
fn oversized_frame_is_rejected_before_reading_the_body() {
    let (client_stream, mut server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        server_stream
            .write_all(&(3u32 * 1024 * 1024).to_be_bytes())
            .expect("write oversized prefix");
        std::thread::sleep(Duration::from_millis(100));
    });
    let mut client = client_from(&client_stream);
    let error = client
        .ping(Duration::from_secs(2))
        .expect_err("oversized frame must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(error
        .to_string()
        .contains(&RESIDENT_FRAME_MAX_BYTES.to_string()));
    server.join().expect("scripted daemon");
}

#[test]
fn parameters_above_contract_cap_never_reach_the_worker() {
    let (client_stream, server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let mut writer = server_stream;
        // Only the later ping may arrive; the oversized execute is rejected
        // client-side before anything is written.
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "ping");
        writer
            .write_all(&response_frame(
                &ResidentResponse::pong(1, None, 0.0),
                false,
            ))
            .expect("write pong");
    });
    let mut client = client_from(&client_stream);
    let error = client
        .execute(
            "text.stats",
            &serde_json::json!({"text": "x".repeat(600 * 1024)}),
            Duration::from_secs(2),
        )
        .expect_err("oversized params must be rejected");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    // Nothing was written, so the connection is still usable.
    assert!(client.ping(Duration::from_secs(2)).expect("ping").ok);
    server.join().expect("scripted daemon");
}

#[test]
fn worker_side_error_is_returned_as_failed_response() {
    let (client_stream, mut server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "exec");
        server_stream
            .write_all(&response_frame(
                &ResidentResponse::failed("Unsupported isolated operation"),
                false,
            ))
            .expect("write failed response");
    });
    let mut client = client_from(&client_stream);
    let response = client
        .execute("bogus.op", &serde_json::json!({}), Duration::from_secs(2))
        .expect("transport is healthy");
    assert!(!response.ok);
    assert_eq!(
        response.error.as_deref(),
        Some("Unsupported isolated operation")
    );
    server.join().expect("scripted daemon");
}

#[test]
fn malformed_response_poisons_the_client() {
    let (client_stream, mut server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "ping");
        server_stream
            .write_all(b"{not valid json}\n")
            .expect("write garbage");
    });
    let mut client = client_from(&client_stream);
    let error = client
        .ping(Duration::from_secs(2))
        .expect_err("invalid JSON must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    let poisoned = client
        .ping(Duration::from_secs(2))
        .expect_err("poisoned after bad frame");
    assert_eq!(poisoned.kind(), std::io::ErrorKind::BrokenPipe);
    server.join().expect("scripted daemon");
}

#[test]
fn shutdown_is_idempotent_and_closes_the_client() {
    let (client_stream, server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let mut writer = server_stream;
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "shutdown");
        writer
            .write_all(&response_frame(&ResidentResponse::goodbye(), false))
            .expect("write goodbye");
    });
    let mut client = client_from(&client_stream);
    client.shutdown().expect("first shutdown");
    client.shutdown().expect("shutdown is idempotent");
    let error = client.ping(Duration::from_secs(1)).expect_err("closed");
    assert_eq!(error.kind(), std::io::ErrorKind::NotConnected);
    server.join().expect("scripted daemon");
}

#[test]
fn blank_keepalive_lines_are_ignored() {
    let (client_stream, mut server_stream) = socket_pair();
    let server = std::thread::spawn(move || {
        let mut reader = BufReader::new(server_stream.try_clone().expect("clone"));
        let line = read_request_line(&mut reader);
        assert_eq!(decode_request(&line).0, "ping");
        server_stream.write_all(b"\n\r\n").expect("blank lines");
        server_stream
            .write_all(&response_frame(
                &ResidentResponse::pong(5, None, 1.0),
                false,
            ))
            .expect("write pong");
    });
    let mut client = client_from(&client_stream);
    let pong = client
        .ping(Duration::from_secs(2))
        .expect("ping after keep-alive lines");
    assert_eq!(pong.pid, Some(5));
    server.join().expect("scripted daemon");
}

#[cfg(unix)]
mod unix_transport {
    use super::*;
    use std::os::unix::net::UnixListener;
    use std::path::Path;

    fn temp_socket_dir(label: &str) -> std::path::PathBuf {
        let directory = std::env::temp_dir().join(format!(
            "aios-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        directory
    }

    #[test]
    fn unix_socket_client_round_trip() {
        let directory = temp_socket_dir("client-unix");
        let socket_path = directory.join("worker.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind unix socket");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let mut reader = BufReader::new(stream.try_clone().expect("clone"));
            let mut writer = stream;
            for _ in 0..2 {
                let line = read_request_line(&mut reader);
                assert_eq!(decode_request(&line).0, "ping");
                writer
                    .write_all(&response_frame(
                        &ResidentResponse::pong(99, Some(2048), 3.0),
                        false,
                    ))
                    .expect("write pong");
            }
        });
        let mut client = ResidentClient::connect_unix(&socket_path).expect("connect");
        let response = client
            .ping(Duration::from_millis(200))
            .expect("ping over af_unix");
        assert_eq!(response.pid, Some(99));
        // The pid is learned from the ping answer.
        assert_eq!(client.pid(), 99);
        // The cloned socket's idle read must outlive the first request timeout.
        std::thread::sleep(Duration::from_millis(300));
        client
            .ping(Duration::from_secs(2))
            .expect("ping after the previous request timeout elapsed");
        server.join().expect("scripted daemon");
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[test]
    fn unix_connect_failure_is_an_io_error() {
        let error = ResidentClient::connect_unix(Path::new("/nonexistent/aios-worker.sock"))
            .expect_err("connect must fail");
        assert!(matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
        ));
    }

    #[test]
    fn unix_client_reports_eof_as_io_error() {
        let directory = temp_socket_dir("client-unix-eof");
        let socket_path = directory.join("worker.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind unix socket");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let mut reader = BufReader::new(stream);
            let line = read_request_line(&mut reader);
            assert_eq!(decode_request(&line).0, "ping");
        });
        let mut client = ResidentClient::connect_unix(&socket_path).expect("connect");
        let error = client.ping(Duration::from_secs(2)).expect_err("EOF");
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        server.join().expect("scripted daemon");
        let _ = std::fs::remove_dir_all(&directory);
    }
}

// Silence a potential unused-import warning on platforms where the unix
// module is compiled out.
#[allow(dead_code)]
fn _assert_read_is_used<R: Read>(_: R) {}
