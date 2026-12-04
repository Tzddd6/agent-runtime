//! End-to-end tests for the resident worker protocol over stdio. OWNER: worker-tools

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

fn worker_binary() -> &'static str {
    env!("CARGO_BIN_EXE_aios-worker")
}

#[test]
fn stdio_session_ping_exec_and_shutdown() {
    let mut child = Command::new(worker_binary())
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn aios-worker --stdio");
    let mut stdin = child.stdin.take().expect("child stdin");
    let stdout = child.stdout.take().expect("child stdout");
    let mut reader = BufReader::new(stdout);

    // Every stdout line must be a protocol frame (nothing else is allowed).
    let mut read_frame = || -> Value {
        let mut line = String::new();
        reader.read_line(&mut line).expect("read frame");
        assert!(
            line.trim_start().starts_with('{'),
            "stdout line is not a protocol frame: {line:?}"
        );
        serde_json::from_str(&line).expect("frame is valid JSON")
    };

    writeln!(stdin, r#"{{"op":"ping"}}"#).unwrap();
    stdin.flush().unwrap();
    let ping = read_frame();
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["pid"].as_u64().unwrap(), u64::from(child.id()));
    assert!(ping["ts"].as_f64().unwrap() > 0.0);

    writeln!(
        stdin,
        "{}",
        json!({
            "op": "exec",
            "operation": "math.calculate",
            "params": {"expression": "(10+5)*2"}
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let exec = read_frame();
    assert_eq!(exec["ok"], true);
    assert_eq!(exec["result"]["result"], 30);
    assert_eq!(exec["pid"].as_u64().unwrap(), u64::from(child.id()));

    writeln!(
        stdin,
        "{}",
        json!({
            "op": "exec",
            "operation": "text.stats",
            "params": {"text": "hello resident worker"}
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let stats = read_frame();
    assert_eq!(stats["result"]["words"], 3);
    assert_eq!(stats["result"]["chars"], 21);

    // Unknown ops answer like the Python worker.
    writeln!(stdin, r#"{{"op":"explode"}}"#).unwrap();
    stdin.flush().unwrap();
    let unknown = read_frame();
    assert_eq!(unknown["ok"], false);
    assert_eq!(unknown["error"], "Unknown worker op: explode");

    // A tool failure is a clean error frame, not a crash.
    writeln!(
        stdin,
        "{}",
        json!({
            "op": "exec",
            "operation": "math.calculate",
            "params": {"expression": "2**64"}
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let failed = read_frame();
    assert_eq!(failed["ok"], false);
    assert!(failed["error"].as_str().unwrap().starts_with("ValueError:"));

    writeln!(stdin, r#"{{"op":"shutdown"}}"#).unwrap();
    stdin.flush().unwrap();
    let bye = read_frame();
    assert_eq!(bye["ok"], true);
    assert_eq!(bye["bye"], true);

    drop(stdin);
    let status = child.wait().expect("worker exits after shutdown");
    assert!(status.success(), "worker exit status {status}");
}

#[test]
fn version_flag_prints_the_binary_version() {
    let output = Command::new(worker_binary())
        .arg("--version")
        .output()
        .expect("run --version");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.trim_start().starts_with("aios-worker "),
        "unexpected --version output: {stdout:?}"
    );
}

#[test]
fn invalid_invocations_fail_with_a_non_zero_exit_code() {
    let output = Command::new(worker_binary())
        .output()
        .expect("run without arguments");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).is_empty());
    assert!(!String::from_utf8_lossy(&output.stderr).is_empty());

    // Missing --ticket / --result must be reported.
    let output = Command::new(worker_binary())
        .arg("--once")
        .output()
        .expect("run --once without paths");
    assert!(!output.status.success());
}
