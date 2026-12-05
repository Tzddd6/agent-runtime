//! Frozen cross-crate contracts for the AIOS "OS Resident" architecture.
//!
//! These types form the shared compile-time boundary between the kernel/execution
//! crates (`aios-cgroup`, `aios-worker`, `aios-scheduler`, `aios-workflow`,
//! `aios-harmony`) and the data/control-plane crates (`aios-storage`, `aios-ipc`,
//! `aios-memory`, `aios-model-service`, `aios-web`, `aios-py`).

use serde::{Deserialize, Serialize};

use crate::{ProtocolError, ResourceLimits};

/// Wire operation name for sandboxed unpacked ZIP verification.
pub const OP_PROJECT_ZIP_VERIFY: &str = "project.zip_verify";

/// Canonical multi-dimensional OS resource vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceVector {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    pub pids: u64,
}

impl Default for ResourceVector {
    fn default() -> Self {
        Self {
            cpu_milli: 250,
            memory_bytes: 64 * 1024 * 1024,
            pids: 4,
        }
    }
}

impl ResourceVector {
    #[must_use]
    pub const fn new(cpu_milli: u64, memory_bytes: u64, pids: u64) -> Self {
        Self {
            cpu_milli,
            memory_bytes,
            pids,
        }
    }

    #[must_use]
    pub const fn zero() -> Self {
        Self {
            cpu_milli: 0,
            memory_bytes: 0,
            pids: 0,
        }
    }

    #[must_use]
    pub const fn fits_within(&self, limit: &Self) -> bool {
        self.cpu_milli <= limit.cpu_milli
            && self.memory_bytes <= limit.memory_bytes
            && self.pids <= limit.pids
    }

    #[must_use]
    pub fn checked_add(&self, rhs: &Self) -> Option<Self> {
        Some(Self {
            cpu_milli: self.cpu_milli.checked_add(rhs.cpu_milli)?,
            memory_bytes: self.memory_bytes.checked_add(rhs.memory_bytes)?,
            pids: self.pids.checked_add(rhs.pids)?,
        })
    }

    #[must_use]
    pub const fn saturating_sub(&self, rhs: &Self) -> Self {
        Self {
            cpu_milli: self.cpu_milli.saturating_sub(rhs.cpu_milli),
            memory_bytes: self.memory_bytes.saturating_sub(rhs.memory_bytes),
            pids: self.pids.saturating_sub(rhs.pids),
        }
    }
}

impl From<ResourceLimits> for ResourceVector {
    fn from(limits: ResourceLimits) -> Self {
        Self {
            cpu_milli: u64::from(limits.cpu_milli),
            memory_bytes: limits.memory_bytes,
            pids: u64::from(limits.pids),
        }
    }
}

impl TryFrom<ResourceVector> for ResourceLimits {
    type Error = ProtocolError;

    fn try_from(vec: ResourceVector) -> Result<Self, Self::Error> {
        let limits = Self {
            cpu_milli: u32::try_from(vec.cpu_milli)
                .map_err(|_| ProtocolError::InvalidTicket("cpu_milli overflow".to_owned()))?,
            memory_bytes: vec.memory_bytes,
            pids: u32::try_from(vec.pids)
                .map_err(|_| ProtocolError::InvalidTicket("pids overflow".to_owned()))?,
        };
        limits.validate()?;
        Ok(limits)
    }
}

/// Separate Level-1 Agent aggregate quota vs Level-2 per-attempt [`ResourceLimits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentQuota {
    pub aggregate_limits: ResourceLimits,
    pub max_concurrent_attempts: u32,
}

/// Linux PSI stall averages (`avg10`, `avg60`, `avg300`) and cumulative microseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct PsiStall {
    pub avg10: f64,
    pub avg60: f64,
    pub avg300: f64,
    pub total_usec: u64,
}

/// Per-resource PSI sample (`some` and optional `full`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct PsiResource {
    pub some: PsiStall,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full: Option<PsiStall>,
}

/// Closed-loop host/cgroup pressure classification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PressureLevel {
    #[default]
    Nominal,
    Elevated,
    Critical,
}

/// Thresholds controlling [`PressureLevel`] transitions.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PsiThresholds {
    pub cpu_some_elevated: f64,
    pub cpu_some_critical: f64,
    pub mem_some_elevated: f64,
    pub mem_full_critical: f64,
    pub io_full_critical: f64,
}

impl Default for PsiThresholds {
    fn default() -> Self {
        Self {
            cpu_some_elevated: 10.0,
            cpu_some_critical: 25.0,
            mem_some_elevated: 10.0,
            mem_full_critical: 15.0,
            io_full_critical: 20.0,
        }
    }
}

/// Combined PSI telemetry sample.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PsiMetrics {
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<PsiResource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<PsiResource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io: Option<PsiResource>,
    pub pressure_level: PressureLevel,
    pub sampled_at: f64,
}

/// Kernel `cgroup.freeze` state observed via `cgroup.events`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum FreezeState {
    #[default]
    Thawed,
    Freezing,
    Frozen,
    Unsupported {
        reason: String,
    },
}

/// Receipt emitted by `CgroupManager::freeze_agent` / `thaw_agent`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FreezeTransition {
    pub agent: String,
    pub state: FreezeState,
    pub latency_us: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_path: Option<String>,
}

/// Priority class used by PSI-driven preemption and background freezing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriorityClass {
    Interactive,
    #[default]
    Standard,
    Background,
}

/// POSIX rlimit policy applied inside non-root worker sandboxes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RlimitPolicy {
    pub cpu_secs: Option<u64>,
    pub fsize_bytes: Option<u64>,
    pub nofile: Option<u64>,
    pub core_bytes: Option<u64>,
    pub address_space_bytes: Option<u64>,
}

impl Default for RlimitPolicy {
    fn default() -> Self {
        Self {
            cpu_secs: Some(20),
            fsize_bytes: Some(16 * 1024 * 1024),
            nofile: Some(128),
            core_bytes: Some(0),
            address_space_bytes: None,
        }
    }
}

/// Landlock LSM filesystem and optional TCP-port confinement policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LandlockPolicy {
    pub enabled: bool,
    pub strict: bool,
    pub read_only_paths: Vec<String>,
    pub read_write_paths: Vec<String>,
    pub exec_paths: Vec<String>,
    pub allow_net_connect_ports: Vec<u16>,
}

/// Optional unprivileged Linux namespace isolation policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespacePolicy {
    pub unprivileged_user: bool,
    pub mount_ns: bool,
    pub net_ns: bool,
    pub strict: bool,
}

/// Full defense-in-depth sandbox configuration for a worker process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxPolicy {
    pub no_new_privs: bool,
    pub rlimits: RlimitPolicy,
    pub landlock: LandlockPolicy,
    pub namespaces: NamespacePolicy,
}

impl Default for SandboxPolicy {
    fn default() -> Self {
        Self {
            no_new_privs: true,
            rlimits: RlimitPolicy::default(),
            landlock: LandlockPolicy::default(),
            namespaces: NamespacePolicy::default(),
        }
    }
}

/// Honest kernel enforcement and degradation report returned by a sandboxed worker.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxReport {
    pub no_new_privs_applied: bool,
    pub rlimits_applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landlock_abi: Option<u32>,
    pub landlock_enforced: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landlock_degradation: Option<String>,
    pub namespaces_applied: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespaces_degradation: Option<String>,
}

/// Kernel OOM event extracted from `memory.events`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OomEvent {
    pub agent: String,
    pub attempt_id: String,
    pub pid: u32,
    pub cgroup_path: String,
    pub oom_kill_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_peak_bytes: Option<u64>,
    pub memory_limit_bytes: u64,
    pub classified_at: f64,
}

/// Structured task/worker failure taxonomy for retry and crash reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FailureClass {
    OomKilled,
    DeadlineExceeded,
    ProcessCrashed { exit_code: i32 },
    SandboxViolation,
    TransientIo,
    ContractViolation,
    TaskPanicked,
    Unknown,
}

/// Zero-copy sealed `memfd` / RO `mmap` context metadata shared across crates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemfdContextHandle {
    pub ctx_id: String,
    pub sha256: String,
    pub byte_len: u64,
    pub sealed: bool,
    pub owner_agent: String,
    pub fd_passing_supported: bool,
    pub created_at: f64,
}

/// Durable lease recorded in WAL before launching an in-flight workflow node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaseRecord {
    pub lease_id: String,
    pub workflow_id: String,
    pub task_id: String,
    pub agent: String,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_path: Option<String>,
    pub started_at: f64,
    pub ttl_secs: f64,
    pub idempotent: bool,
}

/// Per-task crash reconciliation verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum ReconcileDecision {
    Replay { reason: String },
    FailTerminal { reason: String, class: FailureClass },
    AttachRunning { pid: u32 },
    RequireManual { reason: String },
}

/// Summary report emitted by deterministic WAL crash reconciliation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub workflow_id: String,
    pub reconciled: Vec<(String, ReconcileDecision)>,
}

/// Decoupled OS freeze/thaw hook implemented by `aios-cgroup` and injected into `aios-scheduler`.
pub trait AgentFreezeHook: Send + Sync {
    fn freeze_agent(&self, agent: &str, timeout_ms: u64) -> Result<FreezeTransition, String>;
    fn thaw_agent(&self, agent: &str, timeout_ms: u64) -> Result<FreezeTransition, String>;
    fn freeze_state(&self, agent: &str) -> FreezeState;
}
