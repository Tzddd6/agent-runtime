//! Error types for the AIOS scheduler and DRF admission controller.

use thiserror::Error;

/// Errors returned by [`crate::drf::DRFAdmissionController`] and [`crate::scheduler::NativeSchedulerEngine`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SchedulerError {
    #[error("Budget charges must be nonnegative integers")]
    InvalidBudgetCharge,

    #[error("Tenant scheduling weight must be positive and finite")]
    InvalidTenantWeight,

    #[error("Could not set cpu.weight for agent '{agent}': {reason}")]
    CpuWeightUpdateFailed { agent: String, reason: String },

    #[error("Agent is {0}")]
    AgentInactive(String),

    #[error("Agent '{agent}' is {state} and cannot execute syscalls")]
    AgentCannotExecute { agent: String, state: String },

    #[error("Terminated agent '{agent}' cannot transition to '{target}'")]
    TerminatedTransition { agent: String, target: String },

    #[error("Could not {action} agent '{agent}' in the kernel: {reason}")]
    FreezeTransitionFailed {
        agent: String,
        action: String,
        reason: String,
    },

    #[error("Agent '{0}' not found")]
    AgentNotFound(String),

    #[error("Agent 已终止")]
    AgentTerminatedZh,

    #[error("Global kernel model call budget exceeded")]
    GlobalModelCallsExceeded,

    #[error("Global kernel output token budget exceeded")]
    GlobalTokensExceeded,

    #[error("Agent '{agent}' model call budget ({limit}) exceeded")]
    AgentModelCallsExceeded { agent: String, limit: u64 },

    #[error("Agent '{agent}' token budget ({limit}) exceeded")]
    AgentTokensExceeded { agent: String, limit: u64 },

    #[error("Tenant '{tenant}' model call budget ({limit}) exceeded")]
    TenantModelCallsExceeded { tenant: String, limit: u64 },

    #[error("Tenant '{tenant}' token budget ({limit}) exceeded")]
    TenantTokensExceeded { tenant: String, limit: u64 },

    #[error("Resource reservation exceeds available capacity or Agent concurrency")]
    ReservationExceedsCapacity,

    #[error("Cannot select from empty candidate list")]
    EmptyCandidates,

    #[error("Scheduler stopped")]
    SchedulerStopped,

    #[error("Workflow resource admission timed out")]
    AdmissionTimeout,
}
