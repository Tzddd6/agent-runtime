//! Deterministic recovery decisions for durable workflow leases.

use std::io;
use std::path::{Component, Path};
use std::time::Duration;

use aios_proto::{FailureClass, LeaseRecord, ReconcileDecision, SideEffectStatus};
use aios_storage::side_effect_ledger::SideEffectLedger;

/// Result of attaching to an active recorded worker process via pidfd/cgroup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachOutcome {
    ExitedClean { oom_killed: bool },
    TimedOut,
    WaitFailed(String),
}

/// Inspect a recorded Linux pid/cgroup pair before allowing a replay. An
/// unverified pid or unreadable ownership record never justifies a second run.
pub fn decide(lease: &LeaseRecord, replayable: bool) -> ReconcileDecision {
    decide_with_ledger(lease, replayable, None)
}

/// Inspects a lease together with an optional durable `SideEffectLedger`.
pub fn decide_with_ledger(
    lease: &LeaseRecord,
    replayable: bool,
    ledger: Option<&SideEffectLedger>,
) -> ReconcileDecision {
    match observe(lease) {
        Ok(Observation::Live(pid)) => ReconcileDecision::AttachRunning { pid },
        Ok(Observation::Unknown) => ReconcileDecision::RequireManual {
            reason: "lease may still own live processes".to_owned(),
        },
        Err(error) => ReconcileDecision::RequireManual {
            reason: format!("could not verify the recorded worker lease: {error}"),
        },
        Ok(Observation::Gone) => {
            if let (Some(key), Some(ledger)) = (lease.side_effect_key.as_deref(), ledger) {
                match ledger.get(key) {
                    Ok(Some(rec)) => match rec.status {
                        SideEffectStatus::Committed => {
                            return ReconcileDecision::Replay {
                                reason: "external side-effect already committed; adopt receipt"
                                    .to_owned(),
                            };
                        }
                        SideEffectStatus::Prepared | SideEffectStatus::Uncertain => {
                            let _ = ledger.mark_uncertain(key);
                            return ReconcileDecision::RequireManual {
                                reason: "external side-effect status uncertain after crash"
                                    .to_owned(),
                            };
                        }
                        SideEffectStatus::Aborted => {}
                    },
                    Err(error) => {
                        return ReconcileDecision::RequireManual {
                            reason: format!("failed to inspect side-effect ledger: {error:?}"),
                        };
                    }
                    Ok(None) => {}
                }
            }
            if lease.idempotent && replayable {
                ReconcileDecision::Replay {
                    reason: "the last attempt is gone and the task is declared replayable"
                        .to_owned(),
                }
            } else {
                ReconcileDecision::FailTerminal {
                    reason: "the previous attempt stopped without a confirmed terminal result"
                        .to_owned(),
                    class: FailureClass::Unknown,
                }
            }
        }
    }
}

/// Attaches to a recorded live worker PID using `pidfd_open` + `poll` without
/// duplicating execution, and inspects cgroup `memory.events` for OOM.
pub fn attach_running(pid: u32, cgroup_path: Option<&str>, timeout: Duration) -> AttachOutcome {
    match aios_cgroup::wait_pidfd(pid, Some(timeout)) {
        Ok(true) => {
            let oom_killed = cgroup_path
                .and_then(|cg| std::fs::read_to_string(Path::new(cg).join("memory.events")).ok())
                .is_some_and(|events| {
                    events.lines().any(|line| {
                        let Some((k, v)) = line.split_once(' ') else {
                            return false;
                        };
                        k == "oom_kill" && v.trim().parse::<u64>().unwrap_or(0) > 0
                    })
                });
            AttachOutcome::ExitedClean { oom_killed }
        }
        Ok(false) => AttachOutcome::TimedOut,
        Err(err) => {
            // If the process already disappeared right as we opened pidfd, verify procfs.
            if matches!(proc_exists(pid), Ok(false)) {
                AttachOutcome::ExitedClean { oom_killed: false }
            } else {
                AttachOutcome::WaitFailed(err.to_string())
            }
        }
    }
}

enum Observation {
    Live(u32),
    Gone,
    Unknown,
}

fn sanitized_lease_marker(lease_id: &str) -> String {
    lease_id
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' => c,
            _ => '_',
        })
        .collect()
}

fn proc_matches_lease(pid: u32, lease: &LeaseRecord) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(raw) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
            return false;
        };
        let text = String::from_utf8_lossy(&raw);
        let marker = sanitized_lease_marker(&lease.lease_id);
        text.contains("aios-lease-worker") && text.contains(&marker)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, lease);
        false
    }
}

fn observe(lease: &LeaseRecord) -> io::Result<Observation> {
    let Some(group_raw) = lease.cgroup_path.as_deref() else {
        return match lease.worker_pid {
            Some(pid) if proc_exists(pid)? => Ok(Observation::Unknown),
            _ => Ok(Observation::Gone),
        };
    };
    if group_raw.starts_with("process_group://") {
        return match lease.worker_pid {
            Some(pid) if proc_exists(pid)? => {
                if proc_matches_lease(pid, lease) {
                    Ok(Observation::Live(pid))
                } else {
                    Ok(Observation::Unknown)
                }
            }
            _ => Ok(Observation::Gone),
        };
    }
    let group = Path::new(group_raw);
    if !group.starts_with("/sys/fs/cgroup")
        || group == Path::new("/sys/fs/cgroup")
        || group.components().any(|part| part == Component::ParentDir)
    {
        return Ok(Observation::Unknown);
    }
    let events = match std::fs::read_to_string(group.join("cgroup.events")) {
        Ok(events) => events,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return match lease.worker_pid {
                Some(pid) if proc_exists(pid)? => Ok(Observation::Unknown),
                _ => Ok(Observation::Gone),
            }
        }
        Err(error) => return Err(error),
    };
    let populated = events.lines().find_map(|line| {
        let (name, value) = line.split_once(' ')?;
        (name == "populated").then_some(value)
    });
    if populated == Some("0") {
        return Ok(Observation::Gone);
    }
    if populated == Some("1") {
        if let Some(pid) = lease.worker_pid {
            let members = std::fs::read_to_string(group.join("cgroup.procs"))?;
            if members
                .split_whitespace()
                .any(|member| member == pid.to_string())
                && proc_exists(pid)?
            {
                return Ok(Observation::Live(pid));
            }
        }
    }
    Ok(Observation::Unknown)
}

fn proc_exists(pid: u32) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        match std::fs::metadata(format!("/proc/{pid}")) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "worker pid observation requires procfs",
        ))
    }
}
