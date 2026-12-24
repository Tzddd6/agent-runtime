// Dependencies include arc-swap, serde, sha2. See THIRD_PARTY_NOTICES.md.
//! Operating system resource isolation and telemetry for AIOS.
//! One unified two-level hierarchy is owned by this crate:
//!
//! * level 1 - `agent_<sha256(agent)[:24]>` (one per agent),
//! * level 2 - `<attempt-id>-attempt-<n>` (one per launch).
//!
//! The public facade is [`CgroupManager`] with [`AttemptGroup`] handles returned
//! from [`CgroupManager::create_attempt`]. Platform specifics live behind
//! `linux::*` (real cgroup v2 through `clone3(CLONE_INTO_CGROUP)`,
//! `cgroup.procs` read-back verification and `inotify`-driven reclamation) and
//! `windows::*` (Win32 Job Objects with kill-on-close). `fallback` provides the
//! admission-only / process-group degradation used when no kernel enforcement is
//! available, and `telemetry` provides the [`MachineSampler`] / [`CgroupSampler`]
//! caches.
//!
//! Every degradation is explicit: a caller that requested Linux delegation and
//! received something weaker observes [`CgroupError::DelegationInvalid`] in
//! strict mode, or [`CgroupManager::degradation_reason`] in lenient mode. It is
//! never silently presented as kernel enforcement.
//!
//! The only modules allowed to contain `unsafe` code are `linux/*` (raw
//! `clone3`/`inotify` syscalls) and `windows/*` (Win32 handles); both are
//! explicitly whitelisted below.
#![deny(unsafe_code)]

mod error;
mod fallback;
mod manager;
mod telemetry;

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod linux;
#[cfg(windows)]
#[allow(unsafe_code)]
mod windows;

pub use error::{CgroupError, CgroupResult};
#[cfg(target_os = "linux")]
pub use linux::psi_trigger::{CgroupQosPair, PsiPreemptionStats, PsiTriggerWatcher};

pub use fallback::FallbackIsolation;
#[cfg(windows)]
pub use windows::job::JobObject;

#[cfg(target_os = "linux")]
pub use linux::spawn::{wait_pidfd, Pidfd};
pub use manager::{
    agent_dir_name, classic_create_syscall_slice, classic_create_syscall_slice_checked,
    classic_destroy_syscall_slice, kill_pid, sanitize_component, tenant_dir_name,
    validate_delegated_root, wait_pid, wait_pid_or_timeout, AttemptGroup, CgroupManager,
    OrphanPolicy, SpawnMethod, SpawnSpec, SpawnedProcess, SpawnedStdin,
};

pub use telemetry::{
    sample_cgroup_pressure, sample_host_pressure, CgroupSampler, MachineSampler, ResourceSnapshot,
};

/// Apply the worker's Linux sandbox policy and report what the OS enforced.
pub fn apply_sandbox(
    policy: &aios_proto::SandboxPolicy,
) -> CgroupResult<aios_proto::SandboxReport> {
    #[cfg(target_os = "linux")]
    {
        linux::sandbox::apply(policy)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let reason = "Linux sandbox features are unavailable on this platform";
        if (policy.landlock.enabled && policy.landlock.strict) || policy.namespaces.strict {
            return Err(CgroupError::Unsupported(reason.into()));
        }
        Ok(aios_proto::SandboxReport {
            landlock_degradation: policy.landlock.enabled.then(|| reason.to_owned()),
            namespaces_degradation: (policy.namespaces.unprivileged_user
                || policy.namespaces.mount_ns
                || policy.namespaces.net_ns)
                .then(|| reason.to_owned()),
            ..Default::default()
        })
    }
}

/// Apply the strict ZIP worker policy, allowing a kernel-enforced namespace
/// boundary only when the Landlock version syscall returns ENOSYS.
///
/// Call only from the dedicated, single-threaded one-shot worker before
/// launching the verification interpreter. Paths are trusted, canonical launch
/// paths. Any error is terminal for the worker.
pub fn apply_zip_sandbox(
    policy: &aios_proto::SandboxPolicy,
    workspace: &std::path::Path,
    interpreter: &std::path::Path,
) -> CgroupResult<aios_proto::SandboxReport> {
    #[cfg(target_os = "linux")]
    {
        linux::sandbox::apply_zip(policy, workspace, interpreter)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (policy, workspace, interpreter);
        Err(CgroupError::Unsupported(
            "strict ZIP sandbox requires Linux".into(),
        ))
    }
}
