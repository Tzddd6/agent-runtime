//! One-shot Go-gate execution used by the native executor. OWNER: worker-tools
//!
//! The one-shot worker is spawned inside an already isolated attempt group. It
//! blocks until the parent writes the single byte `G` on stdin, reads the
//! private `0o600` ticket, unlinks it immediately (the payload never outlives
//! the read), executes a native operation and writes the bounded result
//! document with `0o600` permissions.
//!
//! * success: `{"task_id": <id>, "result": <json>}` and exit code `0`
//! * failure: `{"task_id": <id>, "error": "Isolated operation failed"}` and exit
//!   code `1`
//! * gate closed (stdin did not start with `G`): exit code `2`, nothing runs

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use aios_proto::{SandboxPolicy, SandboxReport, Ticket, OP_PROJECT_ZIP_VERIFY, RESULT_MAX_BYTES};
use serde_json::{json, Value};

use crate::tools;

/// Maximum accepted size of the private ticket document (Python's one-shot
/// worker caps the payload file at 1 MiB).
pub const ONESHOT_TICKET_MAX_BYTES: usize = 1024 * 1024;
/// Exit code returned when the Go gate byte was not `'G'`.
pub const EXIT_GATE_CLOSED: i32 = 2;
/// Exit code returned when the isolated operation failed.
pub const EXIT_OPERATION_FAILED: i32 = 1;

/// Generic failure message the Python worker writes; intentionally opaque so
/// no parameter content can leak into a log or receipt.
pub const FAILURE_MESSAGE: &str = "Isolated operation failed";

/// Test-only one-shot behaviour overrides. Normal launches leave this unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OneShotProbe {
    Ping,
    Fail,
    Hang,
    /// Stall before readiness so tests can kill the zygote mid-launch.
    HangBeforeReady,
}

/// Experimental Python zygote template configuration.
///
/// This is opt-in only. The default executor
/// configuration leaves it unset and keeps the cold launch path unchanged.
#[derive(Debug, Clone)]
pub struct OneShotZygoteConfig {
    /// Trusted shared library exporting the CPython C API.
    pub library: PathBuf,
    /// Trusted Python executable used to retain its virtual-environment path.
    pub executable: PathBuf,
    /// Trusted project root containing `aios/tool/worker.py`.
    pub project: PathBuf,
    /// Use a dedicated template for isolated archive verification.
    pub zip: bool,
    /// Use a separate template for Python fixture evaluation.
    pub judge: bool,
}

/// Configuration of a one-shot worker invocation.
#[derive(Debug, Clone)]
pub struct OneShotConfig {
    /// Private ticket file written by the executor (`0o600`).
    pub ticket: PathBuf,
    /// Bounded result document to write.
    pub result: PathBuf,
    /// Optional workspace to enter before executing.
    pub workspace: Option<PathBuf>,
    /// Observed sandbox enforcement from startup, if configured by the binary.
    pub sandbox: Option<SandboxReport>,
    /// Pending trusted ZIP policy. It applies only to a validated ZIP ticket.
    pub zip_sandbox_policy: Option<SandboxPolicy>,
}

impl OneShotConfig {
    /// Build a config for the required ticket/result pair.
    #[must_use]
    pub fn new(ticket: impl Into<PathBuf>, result: impl Into<PathBuf>) -> Self {
        Self {
            ticket: ticket.into(),
            result: result.into(),
            workspace: None,
            sandbox: None,
            zip_sandbox_policy: None,
        }
    }
}

/// Run one one-shot worker invocation, returning the process exit code.
#[must_use]
pub fn run(config: &OneShotConfig) -> i32 {
    run_with_verifier(config, verify_delivery)
}

/// Cold and preloaded ZIP attempts share the gate, ticket validation, unlink
/// order, error handling and bounded private result writer.
pub(crate) fn run_with_verifier(
    config: &OneShotConfig,
    verifier: impl FnOnce(&OneShotConfig) -> Result<Value, tools::ToolError>,
) -> i32 {
    if !wait_for_go_gate() {
        return EXIT_GATE_CLOSED;
    }
    if let Some(workspace) = &config.workspace {
        if let Err(error) = std::env::set_current_dir(workspace) {
            eprintln!(
                "aios-worker: cannot enter workspace {}: {error}",
                workspace.display()
            );
            let _ = std::fs::remove_file(&config.ticket);
            return finish(&config.result, &failure_document(""), EXIT_OPERATION_FAILED);
        }
    }

    let raw = match read_ticket(&config.ticket) {
        Ok(raw) => raw,
        Err(error) => {
            eprintln!("aios-worker: cannot read ticket: {error}");
            let _ = std::fs::remove_file(&config.ticket);
            return finish(&config.result, &failure_document(""), EXIT_OPERATION_FAILED);
        }
    };
    // The payload is private: unlink it before any parsing work happens so the
    // on-disk ticket never survives the read (Python's `finally: unlink`).
    if let Err(error) = std::fs::remove_file(&config.ticket) {
        eprintln!("aios-worker: cannot unlink ticket: {error}");
        return finish(&config.result, &failure_document(""), EXIT_OPERATION_FAILED);
    }

    let document: Value = match serde_json::from_slice(&raw) {
        Ok(document) => document,
        Err(error) => {
            eprintln!("aios-worker: invalid ticket JSON: {error}");
            return finish(&config.result, &failure_document(""), EXIT_OPERATION_FAILED);
        }
    };
    let task_id = document
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let ticket: Ticket = match serde_json::from_value(document) {
        Ok(ticket) => ticket,
        Err(error) => {
            eprintln!("aios-worker: invalid ticket: {error}");
            return finish(
                &config.result,
                &failure_document(&task_id),
                EXIT_OPERATION_FAILED,
            );
        }
    };
    if let Err(error) = ticket.validate() {
        eprintln!("aios-worker: rejected ticket: {error}");
        return finish(
            &config.result,
            &failure_document(&task_id),
            EXIT_OPERATION_FAILED,
        );
    }
    let verify_zip = ticket.operation.as_str() == OP_PROJECT_ZIP_VERIFY;
    if config.zip_sandbox_policy.is_some() && !verify_zip {
        eprintln!("aios-worker: ZIP sandbox opt-in requires a delivery ZIP ticket");
        return finish(
            &config.result,
            &failure_document(&task_id),
            EXIT_OPERATION_FAILED,
        );
    }
    if !ticket.operation.is_native() && !verify_zip {
        // `project.test` / `project.patch_check` belong to the Python
        // engineering runner; the native one-shot binary must never pretend to
        // run them.
        eprintln!(
            "aios-worker: {} must be handled by the Python engineering runner",
            ticket.operation
        );
        return finish(
            &config.result,
            &failure_document(&task_id),
            EXIT_OPERATION_FAILED,
        );
    }

    let outcome = if verify_zip {
        verifier(config)
    } else {
        tools::execute(ticket.operation, &ticket.parameters)
    };
    match outcome {
        Ok(result) => {
            let mut output = success_document(&ticket.id, result);
            if let Some(sandbox) = &config.sandbox {
                output["sandbox"] = json!(sandbox);
            }
            finish(&config.result, &output, 0)
        }
        Err(error) => {
            eprintln!("aios-worker: {} failed: {error}", ticket.operation);
            finish(
                &config.result,
                &failure_document(&ticket.id),
                EXIT_OPERATION_FAILED,
            )
        }
    }
}

fn verify_delivery(config: &OneShotConfig) -> Result<Value, tools::ToolError> {
    if config.workspace.is_none() {
        return Err(tools::invalid(
            "delivery verification requires an attempt workspace",
        ));
    }
    let interpreter = std::env::var_os(crate::project_zip::PYTHON_ENV)
        .map(PathBuf::from)
        .ok_or_else(|| tools::invalid("delivery verification interpreter is not configured"))?;
    let Some(policy) = config.zip_sandbox_policy.as_ref() else {
        return crate::project_zip::verify(&interpreter);
    };
    let (interpreter, report) = apply_zip_policy(policy, &interpreter)?;
    let mut result = crate::project_zip::verify(&interpreter)?;
    result["sandbox"] = json!(report);
    Ok(result)
}

pub(crate) fn apply_zip_policy(
    policy: &SandboxPolicy,
    interpreter: &Path,
) -> Result<(PathBuf, SandboxReport), tools::ToolError> {
    let workspace = std::env::current_dir()
        .map_err(|error| tools::invalid(format!("resolve trusted ZIP workspace: {error}")))?;
    let interpreter = interpreter
        .canonicalize()
        .map_err(|error| tools::invalid(format!("resolve trusted ZIP interpreter: {error}")))?;
    let report = aios_cgroup::apply_zip_sandbox(policy, &workspace, &interpreter)
        .map_err(|error| tools::invalid(format!("required ZIP sandbox failed: {error}")))?;
    Ok((interpreter, report))
}

/// Block until the parent writes the Go byte; `true` only for a single `G`.
fn wait_for_go_gate() -> bool {
    let mut gate = [0u8; 1];
    match io::stdin().read(&mut gate) {
        Ok(1) => gate[0] == b'G',
        _ => false,
    }
}

/// Read the private ticket, capped at [`ONESHOT_TICKET_MAX_BYTES`].
fn read_ticket(path: &Path) -> io::Result<Vec<u8>> {
    let file = File::open(path)?;
    let mut raw = Vec::new();
    file.take((ONESHOT_TICKET_MAX_BYTES + 1) as u64)
        .read_to_end(&mut raw)?;
    if raw.len() > ONESHOT_TICKET_MAX_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ticket payload exceeds 1 MiB",
        ));
    }
    Ok(raw)
}

fn success_document(task_id: &str, result: Value) -> Value {
    json!({ "task_id": task_id, "result": result })
}

fn failure_document(task_id: &str) -> Value {
    json!({ "task_id": task_id, "error": FAILURE_MESSAGE })
}

/// Serialise, bound and write the result document, returning an exit code.
fn finish(result_path: &Path, document: &Value, exit_code: i32) -> i32 {
    let bytes = match serde_json::to_vec(document) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("aios-worker: cannot encode result: {error}");
            return write_failure_result(result_path);
        }
    };
    if bytes.len() > RESULT_MAX_BYTES {
        eprintln!(
            "aios-worker: result document exceeds {RESULT_MAX_BYTES} bytes; reporting failure"
        );
        return write_failure_result(result_path);
    }
    match write_result_file(result_path, &bytes) {
        Ok(()) => exit_code,
        Err(error) => {
            eprintln!(
                "aios-worker: cannot write {}: {error}",
                result_path.display()
            );
            EXIT_OPERATION_FAILED
        }
    }
}

fn write_failure_result(result_path: &Path) -> i32 {
    let fallback = encode_fallback_failure();
    match write_result_file(result_path, &fallback) {
        Ok(()) => EXIT_OPERATION_FAILED,
        Err(error) => {
            eprintln!(
                "aios-worker: cannot write {}: {error}",
                result_path.display()
            );
            EXIT_OPERATION_FAILED
        }
    }
}

fn encode_fallback_failure() -> Vec<u8> {
    // Hard-coded so this path can never fail on serialisation.
    let document = json!({ "task_id": "", "error": FAILURE_MESSAGE });
    serde_json::to_vec(&document).unwrap_or_else(|_| {
        format!("{{\"task_id\":\"\",\"error\":\"{FAILURE_MESSAGE}\"}}").into_bytes()
    })
}

/// Write the result document with `0o600` permissions.
fn write_result_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_documents_match_the_python_shapes() {
        let success = success_document("abc", json!({ "result": 30 }));
        assert_eq!(success["task_id"], "abc");
        assert_eq!(success["result"]["result"], 30);
        let failure = failure_document("abc");
        assert_eq!(failure["task_id"], "abc");
        assert_eq!(failure["error"], FAILURE_MESSAGE);
        assert!(failure.get("result").is_none());
    }

    #[test]
    fn oversized_results_are_bounded() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("result.json");
        let huge = json!({ "task_id": "x", "result": "y".repeat(RESULT_MAX_BYTES + 1) });
        assert_eq!(finish(&path, &huge, 0), EXIT_OPERATION_FAILED);
        let written = std::fs::read(&path).unwrap();
        assert!(written.len() <= RESULT_MAX_BYTES);
        let document: Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(document["error"], FAILURE_MESSAGE);
    }
}
