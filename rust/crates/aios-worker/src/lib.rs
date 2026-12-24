// Dependencies include rustls, tokio, tracing. See THIRD_PARTY_NOTICES.md.
//! Isolated tool execution, resident worker supervision and process service.
//! Module map (one owner per module during Phase 3):
//!
//! * [`tools`] — native tool implementations (`math.calculate`, `text.stats`,
//!   `runtime.load`, `web.fetch`) executed inside `aios-worker`.
//! * [`daemon`] — AF_UNIX resident server (NDJSON plus optional u32
//!   length-prefix frames, `ping`/`exec`/`shutdown`).
//! * [`client`] — blocking resident worker client used by the process service
//!   and the supervisor.
//! * [`oneshot`] — one-shot Go-gate execution path (stdin `'G'`, private
//!   `0o600` ticket file unlinked before the operation starts).
//! * [`process_service`] — launch/cleanup engine with per-agent locks,
//!   bounded results, receipts and quarantine semantics.
//! * [`supervisor`] — resident worker supervisor with independent heartbeats,
//!   bounded restarts and no silent replay of in-flight work.
#![deny(unsafe_code)]

/// Trusted JSON sandbox configuration inherited by a launched worker.
pub const SANDBOX_POLICY_ENV: &str = "AIOS_SANDBOX_POLICY";

/// Trusted launch opt-in scoped to the strict cgroup delivery ZIP verifier.
pub const ZIP_ALLOW_LANDLOCK_ENOSYS_ENV: &str = "AIOS_PROJECT_ZIP_ALLOW_LANDLOCK_ENOSYS";

/// Read the trusted launch policy shared by native worker entry points.
pub fn trusted_sandbox_policy() -> Result<aios_proto::SandboxPolicy, String> {
    match std::env::var(SANDBOX_POLICY_ENV) {
        Ok(raw) => serde_json::from_str(&raw)
            .map_err(|error| format!("invalid trusted sandbox policy: {error}")),
        Err(std::env::VarError::NotPresent) => Ok(aios_proto::SandboxPolicy::default()),
        Err(error) => Err(format!("invalid sandbox environment: {error}")),
    }
}

pub mod client;
#[cfg(target_os = "linux")]
pub mod context_consumer;
pub mod daemon;
pub mod executor;
pub mod oneshot;
pub mod process_service;
mod project_zip;
pub mod supervisor;
pub mod tools;
#[cfg(target_os = "linux")]
pub mod zygote;

pub use client::ResidentClient;
pub use executor::{
    CleanupReport, ExecutorConfig, ExecutorError, LaunchHandle, LaunchRequest, NativeExecutor,
};
pub use process_service::{
    ProcessService, ProcessServiceConfig, ProcessServiceError, QuarantineEntry,
};
pub use supervisor::{ResidentWorker, SupervisorConfig, WorkerSupervisor};

pub(crate) fn prewarm_enabled() -> bool {
    !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|s| s.trim() == "A5"))
}
