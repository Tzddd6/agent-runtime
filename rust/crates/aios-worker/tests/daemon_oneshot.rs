//! End-to-end tests for the one-shot Go-gate worker. OWNER: worker-tools

use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::{json, Value};

fn worker_binary() -> &'static str {
    env!("CARGO_BIN_EXE_aios-worker")
}

fn ticket(id: &str, operation: &str, parameters: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "id": id,
        "agent": "agent-1",
        "operation": operation,
        "parameters": parameters,
        "timeout": 10.0,
    }))
    .unwrap()
}

fn run_once(
    ticket_bytes: &[u8],
    gate: &[u8],
) -> (std::process::Output, std::path::PathBuf, std::path::PathBuf) {
    let directory = tempfile::tempdir().unwrap().keep();
    let ticket_path = directory.join("payload.json");
    let result_path = directory.join("result.json");
    fs::write(&ticket_path, ticket_bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&ticket_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut child = Command::new(worker_binary())
        .args([
            "--once",
            "--ticket",
            ticket_path.to_str().unwrap(),
            "--result",
            result_path.to_str().unwrap(),
            "--workspace",
            directory.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn --once worker");
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(gate).unwrap();
        stdin.flush().unwrap();
    }
    let output = child.wait_with_output().unwrap();
    (output, ticket_path, result_path)
}

#[test]
fn successful_operation_writes_result_and_unlinks_ticket() {
    let (output, ticket_path, result_path) = run_once(
        &ticket("task-1", "math.calculate", json!({"expression":"6*7"})),
        b"G",
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!ticket_path.exists(), "the private ticket must be unlinked");
    let raw = fs::read(&result_path).unwrap();
    let result: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(result["task_id"], "task-1");
    assert_eq!(result["result"]["result"], 42);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&result_path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "result file must be 0o600");
    }
}

#[test]
fn wrong_gate_byte_exits_2_before_touching_the_ticket() {
    let (output, ticket_path, result_path) = run_once(
        &ticket("task-2", "math.calculate", json!({"expression":"1+1"})),
        b"X",
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(
        ticket_path.exists(),
        "gate failure must not consume the ticket"
    );
    assert!(
        !result_path.exists(),
        "gate failure must not write a result"
    );
}

#[test]
fn failed_operation_writes_the_generic_error_document() {
    let (output, ticket_path, result_path) = run_once(
        &ticket("task-3", "math.calculate", json!({"expression":"2**64"})),
        b"G",
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(!ticket_path.exists(), "the private ticket must be unlinked");
    let result: Value = serde_json::from_slice(&fs::read(&result_path).unwrap()).unwrap();
    assert_eq!(result["task_id"], "task-3");
    assert_eq!(result["error"], "Isolated operation failed");
    assert!(result.get("result").is_none());
}

#[test]
fn python_only_operations_fail_with_the_generic_message() {
    let (output, ticket_path, result_path) = run_once(
        &ticket("task-4", "project.test", json!({"project":"pricing"})),
        b"G",
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(!ticket_path.exists());
    let result: Value = serde_json::from_slice(&fs::read(&result_path).unwrap()).unwrap();
    assert_eq!(result["task_id"], "task-4");
    assert_eq!(result["error"], "Isolated operation failed");
    assert!(String::from_utf8_lossy(&output.stderr).contains("Python engineering runner"));
}

#[test]
fn invalid_tickets_fail_without_running_anything() {
    let (output, ticket_path, _result_path) = run_once(b"not json at all", b"G");
    assert_eq!(output.status.code(), Some(1));
    assert!(!ticket_path.exists(), "even invalid tickets are unlinked");
}
