//! Shared protocol, ticket, receipt and resource-limit types for the AIOS
//! native Phase 3 stack (`aios-cgroup` + `aios-worker` + `aios-py`).
//!
//! This crate is the single source of truth for the bytes that cross the
//! Python/Rust boundary, the `aios-worker` process boundary and the receipt
//! records that the Python facade publishes. It is deliberately dependency
//! light, `unsafe` free and platform neutral.
//!
//! Contract notes (must stay in sync with `aios/os_kernel/*.py`):
//! * Parameter JSON is capped at [`PARAMETERS_MAX_BYTES`] (512 KiB).
//! * A worker result file is capped at [`RESULT_MAX_BYTES`] (1 MiB).
//! * A private ticket file is capped at [`TICKET_FILE_MAX_BYTES`] (16 MiB).
//! * The recent-receipt ring keeps [`RECEIPT_RING_CAPACITY`] entries.
//! * Default isolation limits are 250 milli-CPU, 64 MiB and 4 pids.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum serialised size of an operation parameter object (512 KiB).
pub const PARAMETERS_MAX_BYTES: usize = 512 * 1024;
/// Maximum size of the result document a worker may write (1 MiB).
pub const RESULT_MAX_BYTES: usize = 1024 * 1024;
/// Maximum size of a private one-shot ticket file (16 MiB).
pub const TICKET_FILE_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Maximum number of receipts retained by [`ReceiptRing`] style callers.
pub const RECEIPT_RING_CAPACITY: usize = 100;
/// Default CPU quota in milli-cores.
pub const DEFAULT_CPU_MILLI: u32 = 250;
/// Default memory limit in bytes (64 MiB).
pub const DEFAULT_MEMORY_BYTES: u64 = 64 * 1024 * 1024;
/// Default pid limit for one attempt.
pub const DEFAULT_PIDS: u32 = 4;
/// Maximum accepted operation timeout in seconds.
pub const MAX_TIMEOUT_SECONDS: f64 = 60.0;
/// Hard cap for one resident worker protocol frame (2 MiB).
pub const RESIDENT_FRAME_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Errors raised while validating or framing protocol records.
#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    /// A parameter object serialised to more than [`PARAMETERS_MAX_BYTES`].
    #[error("ticket parameters exceed {limit} bytes")]
    ParametersTooLarge {
        /// The limit that was exceeded.
        limit: usize,
    },
    /// A ticket file was larger than [`TICKET_FILE_MAX_BYTES`].
    #[error("ticket file exceeds {limit} bytes")]
    TicketTooLarge {
        /// The limit that was exceeded.
        limit: usize,
    },
    /// A worker result was larger than [`RESULT_MAX_BYTES`].
    #[error("worker result exceeds {limit} bytes")]
    ResultTooLarge {
        /// The limit that was exceeded.
        limit: usize,
    },
    /// A resident frame was larger than [`RESIDENT_FRAME_MAX_BYTES`].
    #[error("resident frame exceeds {limit} bytes")]
    FrameTooLarge {
        /// The limit that was exceeded.
        limit: usize,
    },
    /// The ticket itself is structurally invalid.
    #[error("invalid ticket: {0}")]
    InvalidTicket(String),
    /// The operation name is not in the isolated allowlist.
    #[error("unknown isolated operation: {0}")]
    UnknownOperation(String),
    /// The frame did not contain valid JSON for the expected type.
    #[error("invalid protocol JSON: {0}")]
    Json(#[from] serde_json::Error),
}

/// The closed allowlist of operations that may run inside an isolated worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Operation {
    /// Native UTF-8 text statistics (`text.stats`).
    #[serde(rename = "text.stats")]
    TextStats,
    /// Native bounded arithmetic evaluator (`math.calculate`).
    #[serde(rename = "math.calculate")]
    MathCalculate,
    /// Run the real Python `unittest` fixture for a curated project
    /// (`project.test`).
    #[serde(rename = "project.test")]
    ProjectTest,
    /// Validate a proposed multi-file patch with the real Python AST checker
    /// (`project.patch_check`).
    #[serde(rename = "project.patch_check")]
    ProjectPatchCheck,
    /// Verify an unpacked delivery ZIP inside an isolated worker (`project.zip_verify`).
    #[serde(rename = "project.zip_verify")]
    ProjectZipVerify,
    /// Deterministic CPU/memory load generator (`runtime.load`).
    #[serde(rename = "runtime.load")]
    RuntimeLoad,
    /// Public HTTPS-only text reader (`web.fetch`).
    #[serde(rename = "web.fetch")]
    WebFetch,
}

impl Operation {
    /// Every allowed operation, in stable reporting order.
    pub const ALL: [Operation; 7] = [
        Operation::TextStats,
        Operation::MathCalculate,
        Operation::ProjectTest,
        Operation::ProjectPatchCheck,
        Operation::ProjectZipVerify,
        Operation::RuntimeLoad,
        Operation::WebFetch,
    ];

    /// The dotted wire name of the operation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Operation::TextStats => "text.stats",
            Operation::MathCalculate => "math.calculate",
            Operation::ProjectTest => "project.test",
            Operation::ProjectPatchCheck => "project.patch_check",
            Operation::ProjectZipVerify => crate::OP_PROJECT_ZIP_VERIFY,
            Operation::RuntimeLoad => "runtime.load",
            Operation::WebFetch => "web.fetch",
        }
    }

    /// Parse a dotted operation name, returning `None` when it is not allowed.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "text.stats" => Operation::TextStats,
            "math.calculate" => Operation::MathCalculate,
            "project.test" => Operation::ProjectTest,
            "project.patch_check" => Operation::ProjectPatchCheck,
            "project.zip_verify" => Operation::ProjectZipVerify,
            "runtime.load" => Operation::RuntimeLoad,
            "web.fetch" => Operation::WebFetch,
            _ => return None,
        })
    }

    /// Whether this operation is executed by the native worker binary itself
    /// (as opposed to being delegated to a real Python `unittest` runner).
    #[must_use]
    pub const fn is_native(self) -> bool {
        matches!(
            self,
            Operation::TextStats
                | Operation::MathCalculate
                | Operation::RuntimeLoad
                | Operation::WebFetch
        )
    }
}

impl fmt::Display for Operation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl std::str::FromStr for Operation {
    type Err = ProtocolError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Operation::parse(name).ok_or_else(|| ProtocolError::UnknownOperation(name.to_owned()))
    }
}

/// Resource limits requested for one isolated attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLimits {
    /// CPU quota in milli-cores (1000 = one core).
    pub cpu_milli: u32,
    /// Hard memory limit in bytes.
    pub memory_bytes: u64,
    /// Maximum number of processes/threads in the attempt tree.
    pub pids: u32,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            cpu_milli: DEFAULT_CPU_MILLI,
            memory_bytes: DEFAULT_MEMORY_BYTES,
            pids: DEFAULT_PIDS,
        }
    }
}

impl ResourceLimits {
    /// Minimum accepted CPU quota, in milli-cores.
    pub const MIN_CPU_MILLI: u32 = 1;
    /// Maximum accepted CPU quota, in milli-cores.
    pub const MAX_CPU_MILLI: u32 = 64_000;
    /// Minimum accepted memory limit (1 MiB).
    pub const MIN_MEMORY_BYTES: u64 = 1024 * 1024;
    /// Maximum accepted memory limit (64 GiB).
    pub const MAX_MEMORY_BYTES: u64 = 64 * 1024 * 1024 * 1024;
    /// Minimum accepted pid limit.
    pub const MIN_PIDS: u32 = 1;
    /// Maximum accepted pid limit.
    pub const MAX_PIDS: u32 = 1024;

    /// Validate that the limits are inside the accepted planning envelope.
    ///
    /// # Errors
    /// Returns [`ProtocolError::InvalidTicket`] when a field is out of range.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !(Self::MIN_CPU_MILLI..=Self::MAX_CPU_MILLI).contains(&self.cpu_milli) {
            return Err(ProtocolError::InvalidTicket(format!(
                "cpu_milli {} outside {}..={}",
                self.cpu_milli,
                Self::MIN_CPU_MILLI,
                Self::MAX_CPU_MILLI
            )));
        }
        if !(Self::MIN_MEMORY_BYTES..=Self::MAX_MEMORY_BYTES).contains(&self.memory_bytes) {
            return Err(ProtocolError::InvalidTicket(format!(
                "memory_bytes {} outside {}..={}",
                self.memory_bytes,
                Self::MIN_MEMORY_BYTES,
                Self::MAX_MEMORY_BYTES
            )));
        }
        if !(Self::MIN_PIDS..=Self::MAX_PIDS).contains(&self.pids) {
            return Err(ProtocolError::InvalidTicket(format!(
                "pids {} outside {}..={}",
                self.pids,
                Self::MIN_PIDS,
                Self::MAX_PIDS
            )));
        }
        Ok(())
    }

    /// The `cpu.max` text (`quota period`) for a 100 ms period.
    #[must_use]
    pub fn cpu_max_text(&self) -> String {
        let period = 100_000u64;
        let quota = u64::from(self.cpu_milli) * period / 1000;
        format!("{} {}", quota.max(1000), period)
    }
}

/// How a launch was actually kept inside its resource boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IsolationMode {
    /// Linux cgroup v2 attempt group, enforced by the kernel.
    CgroupV2,
    /// Windows Job Object with kill-on-close and memory accounting.
    JobObject,
    /// Process group plus admission accounting only (no kernel resource cap).
    ProcessGroup,
    /// Admission-only bookkeeping (no OS enforcement available).
    AdmissionOnly,
}

impl IsolationMode {
    /// The value published in a receipt's `enforcement` field, matching the
    /// Python R6.2.1 vocabulary (`cgroup_v2` / `process_group`).
    #[must_use]
    pub const fn enforcement(self) -> &'static str {
        match self {
            IsolationMode::CgroupV2 => "cgroup_v2",
            IsolationMode::JobObject => "job_object",
            IsolationMode::ProcessGroup => "process_group",
            IsolationMode::AdmissionOnly => "admission_only",
        }
    }

    /// Whether this mode provides kernel-enforced CPU/memory/pid caps.
    #[must_use]
    pub const fn is_kernel_enforced(self) -> bool {
        matches!(self, IsolationMode::CgroupV2 | IsolationMode::JobObject)
    }
}

impl fmt::Display for IsolationMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.enforcement())
    }
}

/// Raw cgroup/Job-Object counters captured before an attempt group is removed.
///
/// Keys are the on-disk file names the Python R6.2.1 receipts already publish:
/// `memory.peak`, `memory.events`, `cpu.stat`, `pids.peak`, `pids.events` on
/// Linux, and the `job.*` counter names on Windows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ResourceUsage {
    entries: BTreeMap<String, String>,
}

impl ResourceUsage {
    /// An empty usage record.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert one raw counter document.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.insert(key.into(), value.into());
    }

    /// Read one raw counter document.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    /// Iterate over `(file name, raw text)` pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    /// Number of captured counter documents.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no counters were captured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Parse a `key value` text document into a map (used by tests and by
    /// receipt consumers that want structured fields).
    #[must_use]
    pub fn parse_pairs(document: &str) -> BTreeMap<String, String> {
        document
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace();
                let key = fields.next()?;
                let value = fields.next().unwrap_or_default();
                Some((key.to_owned(), value.to_owned()))
            })
            .collect()
    }
}

/// A verified launch/cleanup receipt published to Python.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    /// Attempt identity (uuid hex).
    pub id: String,
    /// Owning agent name.
    pub agent: String,
    /// Root pid of the attempt.
    pub pid: u32,
    /// Operation that ran.
    pub operation: String,
    /// True only after the attempt tree was proven empty.
    pub reclaimed: bool,
    /// Real attempt group path (`cgroup_v2`/`job_object`) or a synthetic
    /// `process_group://...` marker when no kernel isolation was available.
    pub cgroup_path: String,
    /// `IsolationMode::enforcement()` value.
    pub enforcement: String,
    /// Counters captured before removal.
    pub usage: ResourceUsage,
    /// Wall-clock completion time (`time.time()` semantics).
    pub finished: f64,
}

/// One private one-shot work ticket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ticket {
    /// Attempt identity, echoed back by the worker result.
    pub id: String,
    /// Owning agent name.
    pub agent: String,
    /// Requested operation.
    pub operation: Operation,
    /// Operation parameters.
    #[serde(default)]
    pub parameters: Value,
    /// Deadline in seconds.
    pub timeout: f64,
    /// Explicit limits when the caller overrides the defaults.
    #[serde(default)]
    pub resources: Option<ResourceLimits>,
    /// Private attempt workspace the worker may use.
    #[serde(default)]
    pub workspace: Option<String>,
}

impl Ticket {
    /// Validate identity, timeout and parameter size.
    ///
    /// # Errors
    /// Returns [`ProtocolError`] variants describing the rejected field.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.id.is_empty() {
            return Err(ProtocolError::InvalidTicket("empty task id".to_owned()));
        }
        if self.agent.is_empty() {
            return Err(ProtocolError::InvalidTicket("empty agent".to_owned()));
        }
        if !(self.timeout > 0.0 && self.timeout <= MAX_TIMEOUT_SECONDS) {
            return Err(ProtocolError::InvalidTicket(format!(
                "timeout {} outside (0, {}]",
                self.timeout, MAX_TIMEOUT_SECONDS
            )));
        }
        let encoded = serde_json::to_vec(&self.parameters)?;
        if encoded.len() > PARAMETERS_MAX_BYTES {
            return Err(ProtocolError::ParametersTooLarge {
                limit: PARAMETERS_MAX_BYTES,
            });
        }
        if let Some(limits) = self.resources {
            limits.validate()?;
        }
        Ok(())
    }

    /// Serialised size of the parameter object in bytes.
    ///
    /// # Errors
    /// Propagates JSON serialisation failures.
    pub fn parameters_len(&self) -> Result<usize, ProtocolError> {
        Ok(serde_json::to_vec(&self.parameters)?.len())
    }
}

/// The document a one-shot worker writes to `result.json`.
///
/// Python R6.2.1 writes either `{"task_id", "result"}` or
/// `{"task_id", "error"}`; both shapes are accepted here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WorkerOutcome {
    /// Successful execution.
    Success {
        /// Echoed attempt identity.
        task_id: String,
        /// Operation result document.
        result: Value,
    },
    /// Failed execution with an intentionally generic message.
    Failure {
        /// Echoed attempt identity.
        task_id: String,
        /// Failure message.
        error: String,
    },
}

impl WorkerOutcome {
    /// The echoed attempt identity.
    #[must_use]
    pub fn task_id(&self) -> &str {
        match self {
            WorkerOutcome::Success { task_id, .. } | WorkerOutcome::Failure { task_id, .. } => {
                task_id
            }
        }
    }

    /// Convert into a result, or the failure message.
    ///
    /// # Errors
    /// Returns the recorded failure message for [`WorkerOutcome::Failure`].
    pub fn into_result(self) -> Result<Value, String> {
        match self {
            WorkerOutcome::Success { result, .. } => Ok(result),
            WorkerOutcome::Failure { error, .. } => Err(error),
        }
    }
}

/// One request on the resident worker protocol (NDJSON or length-prefixed).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ResidentRequest {
    /// Liveness probe; the worker answers with pid and RSS.
    Ping,
    /// Graceful shutdown; the worker answers then exits.
    Shutdown,
    /// Execute one native operation.
    Exec {
        /// Dotted operation name.
        operation: String,
        /// Operation parameters.
        #[serde(default)]
        params: Value,
    },
}

/// One response on the resident worker protocol.
///
/// Field presence mirrors the Python `worker_supervisor` JSON exactly so the
/// two implementations can be swapped without touching callers.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ResidentResponse {
    /// Whether the request succeeded.
    pub ok: bool,
    /// Worker pid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// Worker RSS from `/proc/self/status` (`VmRSS`), when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    /// Wall-clock response timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<f64>,
    /// Operation result document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Failure message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Set on the shutdown acknowledgement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bye: Option<bool>,
    /// Set when a supervisor restart happened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarted: Option<bool>,
    /// Restart counter after the restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarts: Option<u32>,
    /// Honest kernel sandbox enforcement report when returned by a worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::SandboxReport>,
}

impl ResidentResponse {
    /// Successful ping acknowledgement.
    #[must_use]
    pub fn pong(pid: u32, rss_bytes: Option<u64>, ts: f64) -> Self {
        Self {
            ok: true,
            pid: Some(pid),
            rss_bytes,
            ts: Some(ts),
            ..Self::default()
        }
    }

    /// Successful execution acknowledgement.
    #[must_use]
    pub fn executed(pid: u32, result: Value) -> Self {
        Self {
            ok: true,
            pid: Some(pid),
            result: Some(result),
            ..Self::default()
        }
    }

    /// Generic failure acknowledgement.
    #[must_use]
    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            error: Some(message.into()),
            ..Self::default()
        }
    }

    /// Shutdown acknowledgement.
    #[must_use]
    pub fn goodbye() -> Self {
        Self {
            ok: true,
            bye: Some(true),
            ..Self::default()
        }
    }

    /// Attach a sandbox enforcement report to this response.
    #[must_use]
    pub fn with_sandbox(mut self, sandbox: Option<crate::SandboxReport>) -> Self {
        self.sandbox = sandbox;
        self
    }

    /// Restart acknowledgement used by the supervisor.
    #[must_use]
    pub fn restarted(pid: u32, restarts: u32) -> Self {
        Self {
            ok: true,
            pid: Some(pid),
            restarted: Some(true),
            restarts: Some(restarts),
            ..Self::default()
        }
    }
}

/// Encode one value as a single NDJSON frame including the trailing newline.
///
/// # Errors
/// Returns [`ProtocolError::Json`] if the value cannot be serialised.
pub fn encode_ndjson<T: Serialize>(value: &T) -> Result<Vec<u8>, ProtocolError> {
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    Ok(encoded)
}

/// Decode one JSON frame, rejecting frames above [`RESIDENT_FRAME_MAX_BYTES`].
///
/// # Errors
/// Returns [`ProtocolError::FrameTooLarge`] or [`ProtocolError::Json`].
pub fn decode_frame<T: DeserializeOwned>(frame: &[u8]) -> Result<T, ProtocolError> {
    if frame.len() > RESIDENT_FRAME_MAX_BYTES {
        return Err(ProtocolError::FrameTooLarge {
            limit: RESIDENT_FRAME_MAX_BYTES,
        });
    }
    Ok(serde_json::from_slice(frame)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_names_round_trip() {
        for operation in Operation::ALL {
            assert_eq!(Operation::parse(operation.as_str()), Some(operation));
            assert_eq!(operation.to_string(), operation.as_str());
        }
        assert_eq!(Operation::parse("rm -rf"), None);
        assert!(Operation::MathCalculate.is_native());
        assert!(!Operation::ProjectTest.is_native());
        assert!(!Operation::ProjectZipVerify.is_native());
        assert_eq!(
            Operation::parse(crate::OP_PROJECT_ZIP_VERIFY),
            Some(Operation::ProjectZipVerify)
        );
        assert_eq!(
            serde_json::to_string(&Operation::ProjectZipVerify).unwrap(),
            "\"project.zip_verify\""
        );
    }

    #[test]
    fn default_limits_match_python_contract() {
        let limits = ResourceLimits::default();
        assert_eq!(limits.cpu_milli, 250);
        assert_eq!(limits.memory_bytes, 64 * 1024 * 1024);
        assert_eq!(limits.pids, 4);
        assert_eq!(limits.cpu_max_text(), "25000 100000");
        assert!(limits.validate().is_ok());
    }

    #[test]
    fn ticket_validation_rejects_oversized_parameters() {
        let mut ticket = Ticket {
            id: "id".to_owned(),
            agent: "agent".to_owned(),
            operation: Operation::TextStats,
            parameters: Value::Null,
            timeout: 5.0,
            resources: None,
            workspace: None,
        };
        assert!(ticket.validate().is_ok());
        ticket.parameters = Value::String("x".repeat(PARAMETERS_MAX_BYTES + 1));
        assert!(matches!(
            ticket.validate(),
            Err(ProtocolError::ParametersTooLarge { .. })
        ));
    }

    #[test]
    fn worker_outcome_accepts_python_shapes() {
        let success: WorkerOutcome =
            serde_json::from_str(r#"{"task_id":"a","result":42}"#).unwrap();
        assert_eq!(success.task_id(), "a");
        assert_eq!(success.clone().into_result().unwrap(), Value::from(42));
        let failure: WorkerOutcome =
            serde_json::from_str(r#"{"task_id":"b","error":"boom"}"#).unwrap();
        assert_eq!(failure.into_result().unwrap_err(), "boom");
    }

    #[test]
    fn resident_protocol_matches_python_field_names() {
        let request: ResidentRequest = serde_json::from_str(
            r#"{"op":"exec","operation":"text.stats","params":{"text":"hi"}}"#,
        )
        .unwrap();
        assert!(matches!(request, ResidentRequest::Exec { .. }));
        let ping: ResidentRequest = serde_json::from_str(r#"{"op":"ping"}"#).unwrap();
        assert_eq!(ping, ResidentRequest::Ping);
        let shutdown: ResidentRequest = serde_json::from_str(r#"{"op":"shutdown"}"#).unwrap();
        assert_eq!(shutdown, ResidentRequest::Shutdown);
        let pong = ResidentResponse::pong(7, Some(2048), 1.5);
        let encoded = serde_json::to_string(&pong).unwrap();
        assert!(encoded.contains(r#""ok":true"#));
        assert!(encoded.contains(r#""rss_bytes":2048"#));
        assert!(!encoded.contains("result"));
    }

    #[test]
    fn usage_documents_parse_pairs() {
        let pairs = ResourceUsage::parse_pairs("usage_usec 42\nnr_throttled 3\n");
        assert_eq!(pairs.get("usage_usec").map(String::as_str), Some("42"));
        assert_eq!(pairs.get("nr_throttled").map(String::as_str), Some("3"));
    }
}
