//! Frozen cross-crate contracts for the AIOS "OS Resident" architecture.
//!
//! These types form the shared compile-time boundary between the kernel/execution
//! crates (`aios-cgroup`, `aios-worker`, `aios-scheduler`, `aios-workflow`,
//! `aios-harmony`) and the data/control-plane crates (`aios-storage`, `aios-ipc`,
//! `aios-memory`, `aios-model-service`, `aios-web`, `aios-py`).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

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
    #[serde(default)]
    pub seccomp_enforced: bool,
    #[serde(default)]
    pub caps_dropped: bool,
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
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side_effect_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_id: Option<String>,
}

/// Version triplet bound to every verifiable execution node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionVersions {
    #[serde(default = "default_version")]
    pub model_version: String,
    #[serde(default = "default_version")]
    pub tool_version: String,
    #[serde(default = "default_version")]
    pub verifier_version: String,
}

fn default_version() -> String {
    "v1".to_owned()
}

impl Default for ExecutionVersions {
    fn default() -> Self {
        Self {
            model_version: default_version(),
            tool_version: default_version(),
            verifier_version: default_version(),
        }
    }
}

/// Canonical execution key binding tenant, epoch, node, contract, context, input, and versions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionKey {
    pub tenant_id: String,
    pub epoch: u64,
    pub node_id: String,
    pub contract_digest: String,
    pub context_root: String,
    pub input_digest: String,
    #[serde(default)]
    pub versions: ExecutionVersions,
}

impl ExecutionKey {
    /// Returns a length-prefixed SHA-256 hex digest covering every bound field.
    #[must_use]
    pub fn canonical_hash(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.epoch.to_be_bytes());
        let mut push_str = |s: &str| {
            hasher.update((s.len() as u64).to_be_bytes());
            hasher.update(s.as_bytes());
        };
        push_str(&self.tenant_id);
        push_str(&self.node_id);
        push_str(&self.contract_digest);
        push_str(&self.context_root);
        push_str(&self.input_digest);
        push_str(&self.versions.model_version);
        push_str(&self.versions.tool_version);
        push_str(&self.versions.verifier_version);
        format!("{:x}", hasher.finalize())
    }

    /// Returns a content-addressed cache key covering tenant, node, contract,
    /// context root, input, and versions, independent of epoch so unaffected
    /// nodes can be reused across requirement revisions while checking `min_epoch`.
    #[must_use]
    pub fn content_hash(&self) -> String {
        let mut hasher = Sha256::new();
        let mut push_str = |s: &str| {
            hasher.update((s.len() as u64).to_be_bytes());
            hasher.update(s.as_bytes());
        };
        push_str(&self.tenant_id);
        push_str(&self.node_id);
        push_str(&self.contract_digest);
        push_str(&self.context_root);
        push_str(&self.input_digest);
        push_str(&self.versions.model_version);
        push_str(&self.versions.tool_version);
        push_str(&self.versions.verifier_version);
        format!("{:x}", hasher.finalize())
    }
}

/// Revocable OS/IPC/Context capability handle bound to an execution node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CapabilityHandle {
    pub handle_id: String,
    pub tenant_id: String,
    pub epoch: u64,
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default)]
    pub memfd_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ipc_token_id: Option<String>,
    #[serde(default)]
    pub revoked: bool,
    pub created_at: f64,
}

/// Lifecycle state of an at-most-once external side-effect ledger record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffectStatus {
    Prepared,
    Committed,
    Aborted,
    Uncertain,
}

/// Durable ledger record guaranteeing at-most-once external side effects across crashes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SideEffectRecord {
    pub idempotency_key: String,
    pub tenant_id: String,
    pub workflow_id: String,
    pub node_id: String,
    pub epoch: u64,
    pub effect_kind: String,
    pub status: SideEffectStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_digest: Option<String>,
    pub updated_at: f64,
}

/// Immutable committed result record stored in the Verifiable Execution Cache (VEC).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VecCommitRecord {
    pub cache_key: String,
    pub tenant_id: String,
    pub epoch: u64,
    pub node_id: String,
    pub contract_digest: String,
    pub context_root: String,
    #[serde(default)]
    pub versions: ExecutionVersions,
    pub output: serde_json::Value,
    pub output_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_ref: Option<String>,
    pub verifier_receipt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side_effect_key: Option<String>,
    pub committed_at: f64,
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

/// Kernel PSI `POLLPRI` trigger configuration written to `<pressure>` trigger fds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PsiTriggerConfig {
    pub some_stall_us: u64,
    pub window_us: u64,
    #[serde(default = "default_true")]
    pub monitor_cpu: bool,
    #[serde(default = "default_true")]
    pub monitor_memory: bool,
    #[serde(default)]
    pub monitor_io: bool,
}

const fn default_true() -> bool {
    true
}

impl Default for PsiTriggerConfig {
    fn default() -> Self {
        Self {
            some_stall_us: 25_000,
            window_us: 500_000,
            monitor_cpu: true,
            monitor_memory: true,
            monitor_io: false,
        }
    }
}

/// Kernel PSI `POLLPRI` wakeup event delivered without busy polling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PsiTriggerEvent {
    pub resource: String,
    pub stall_us: u64,
    pub window_us: u64,
    pub level: PressureLevel,
    pub triggered_at: f64,
}

/// Cgroup v2 `cpu.weight` mapping per [`PriorityClass`] (kernel range 1..=10000).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuWeightPolicy {
    pub interactive_weight: u32,
    pub standard_weight: u32,
    pub background_weight: u32,
}

impl Default for CpuWeightPolicy {
    fn default() -> Self {
        Self {
            interactive_weight: 10_000,
            standard_weight: 1_000,
            background_weight: 1,
        }
    }
}

impl CpuWeightPolicy {
    /// Returns the cgroup v2 `cpu.weight` value for the given priority class.
    #[must_use]
    pub const fn weight_for(self, class: PriorityClass) -> u32 {
        match class {
            PriorityClass::Interactive => self.interactive_weight,
            PriorityClass::Standard => self.standard_weight,
            PriorityClass::Background => self.background_weight,
        }
    }
}

/// Telemetry emitted by Group-Commit WAL batching in `aios-workflow`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GroupCommitStats {
    pub batches: u64,
    pub records_committed: u64,
    pub fsync_calls: u64,
    pub max_batch_size: u64,
    pub fsyncs_saved: u64,
}

/// Live OS scheduler telemetry tick fed from `aios-scheduler` into `aios-harmony`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarmonyFeedbackTick {
    pub task_type: String,
    pub pressure_level: PressureLevel,
    pub urgent_p95_ms: f64,
    pub slo_hit_rate: f64,
    pub psi_freeze_events: u64,
    pub oom_kills: u64,
    pub group_commit_avg_batch: f64,
    pub observed_at: f64,
}

/// CoW Zygote pool telemetry reported by `aios-worker`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZygotePoolStats {
    pub ready_workers: u32,
    pub busy_workers: u32,
    pub cow_forks_total: u64,
    pub cold_spawns_total: u64,
    pub reclaimed_total: u64,
}

/// Native sealed `memfd` consumer verification receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextVerifyReport {
    pub ctx_id: String,
    pub sha256: String,
    pub byte_len: u64,
    pub sealed_flags: u32,
    pub write_denied: bool,
    pub reopened_ro_inode: bool,
}

/// Decoupled OS QoS hook allowing `aios-scheduler` to apply live `cpu.weight` and preemption.
pub trait AgentQosHook: Send + Sync {
    fn set_cpu_weight(&self, agent: &str, weight: u32) -> Result<(), String>;
    fn preempt_background(&self, reason: &str) -> Result<u64, String>;
    fn restore_background(&self) -> Result<u64, String>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v3_contract_defaults_and_roundtrip() {
        let psi = PsiTriggerConfig::default();
        assert_eq!(psi.some_stall_us, 25_000);
        assert_eq!(psi.window_us, 500_000);

        let weights = CpuWeightPolicy::default();
        assert_eq!(weights.weight_for(PriorityClass::Interactive), 10_000);
        assert_eq!(weights.weight_for(PriorityClass::Standard), 1_000);
        assert_eq!(weights.weight_for(PriorityClass::Background), 1);

        let tick = HarmonyFeedbackTick {
            task_type: "urgent-qos".to_owned(),
            pressure_level: PressureLevel::Elevated,
            urgent_p95_ms: 18.5,
            slo_hit_rate: 1.0,
            psi_freeze_events: 2,
            oom_kills: 0,
            group_commit_avg_batch: 8.0,
            observed_at: 1_700_000_000.0,
        };
        let encoded = serde_json::to_string(&tick).expect("serialize tick");
        let decoded: HarmonyFeedbackTick =
            serde_json::from_str(&encoded).expect("deserialize tick");
        assert_eq!(decoded, tick);
    }

    #[test]
    fn execution_key_hash_binds_every_field_and_lease_is_backward_compatible() {
        let base = ExecutionKey {
            tenant_id: "tenant_a".to_owned(),
            epoch: 1,
            node_id: "extract".to_owned(),
            contract_digest: "c1".to_owned(),
            context_root: "r1".to_owned(),
            input_digest: "i1".to_owned(),
            versions: ExecutionVersions::default(),
        };
        let base_hash = base.canonical_hash();
        assert_eq!(base_hash.len(), 64);

        let variants = [
            ExecutionKey {
                tenant_id: "tenant_b".to_owned(),
                ..base.clone()
            },
            ExecutionKey {
                epoch: 2,
                ..base.clone()
            },
            ExecutionKey {
                node_id: "review".to_owned(),
                ..base.clone()
            },
            ExecutionKey {
                contract_digest: "c2".to_owned(),
                ..base.clone()
            },
            ExecutionKey {
                context_root: "r2".to_owned(),
                ..base.clone()
            },
            ExecutionKey {
                input_digest: "i2".to_owned(),
                ..base.clone()
            },
            ExecutionKey {
                versions: ExecutionVersions {
                    model_version: "step-5-v2".to_owned(),
                    ..ExecutionVersions::default()
                },
                ..base.clone()
            },
            ExecutionKey {
                versions: ExecutionVersions {
                    tool_version: "v2".to_owned(),
                    ..ExecutionVersions::default()
                },
                ..base.clone()
            },
            ExecutionKey {
                versions: ExecutionVersions {
                    verifier_version: "v2".to_owned(),
                    ..ExecutionVersions::default()
                },
                ..base.clone()
            },
        ];
        for (idx, variant) in variants.iter().enumerate() {
            assert_ne!(
                variant.canonical_hash(),
                base_hash,
                "variant {idx} collided with base ExecutionKey hash"
            );
        }

        // Legacy LeaseRecord JSON without tenant_id, epoch, side_effect_key, or capability_id.
        let legacy_json = r#"{
            "lease_id":"wf:t:1",
            "workflow_id":"wf",
            "task_id":"t",
            "agent":"a",
            "attempt":1,
            "started_at":100.0,
            "ttl_secs":30.0,
            "idempotent":true
        }"#;
        let lease: LeaseRecord = serde_json::from_str(legacy_json).expect("legacy lease");
        assert_eq!(lease.tenant_id, "");
        assert_eq!(lease.epoch, 0);
        assert_eq!(lease.side_effect_key, None);
        assert_eq!(lease.capability_id, None);
    }
}
