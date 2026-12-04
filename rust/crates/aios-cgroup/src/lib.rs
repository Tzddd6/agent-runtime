//! Operating system resource isolation and telemetry for AIOS.
//!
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

pub use fallback::FallbackIsolation;
#[cfg(windows)]
pub use windows::job::JobObject;

pub use manager::{
    agent_dir_name, classic_create_syscall_slice, classic_create_syscall_slice_checked,
    classic_destroy_syscall_slice, kill_pid, sanitize_component, validate_delegated_root, wait_pid,
    wait_pid_or_timeout, AttemptGroup, CgroupManager, SpawnMethod, SpawnSpec, SpawnedProcess,
    SpawnedStdin,
};

pub use telemetry::{CgroupSampler, MachineSampler, ResourceSnapshot};
