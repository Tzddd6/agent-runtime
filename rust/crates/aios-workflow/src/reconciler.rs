//! Deterministic recovery decisions for durable workflow leases.

use std::io;
use std::path::{Component, Path};

use aios_proto::{FailureClass, LeaseRecord, ReconcileDecision};

/// Inspect a recorded Linux pid/cgroup pair before allowing a replay. An
/// unverified pid or unreadable ownership record never justifies a second run.
pub fn decide(lease: &LeaseRecord, replayable: bool) -> ReconcileDecision {
    match observe(lease) {
        Ok(Observation::Live(pid)) => ReconcileDecision::AttachRunning { pid },
        Ok(Observation::Unknown) => ReconcileDecision::RequireManual {
            reason: "lease may still own live processes".to_owned(),
        },
        Err(error) => ReconcileDecision::RequireManual {
            reason: format!("could not verify the recorded worker lease: {error}"),
        },
        Ok(Observation::Gone) if lease.idempotent && replayable => ReconcileDecision::Replay {
            reason: "the last attempt is gone and the task is declared replayable".to_owned(),
        },
        Ok(Observation::Gone) => ReconcileDecision::FailTerminal {
            reason: "the previous attempt stopped without a confirmed terminal result".to_owned(),
            class: FailureClass::Unknown,
        },
    }
}

enum Observation {
    Live(u32),
    Gone,
    Unknown,
}

fn observe(lease: &LeaseRecord) -> io::Result<Observation> {
    let Some(group) = lease.cgroup_path.as_deref() else {
        return match lease.worker_pid {
            Some(pid) if proc_exists(pid)? => Ok(Observation::Unknown),
            _ => Ok(Observation::Gone),
        };
    };
    let group = Path::new(group);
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
