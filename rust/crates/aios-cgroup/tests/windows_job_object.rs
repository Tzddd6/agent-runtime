//! Windows Job Object integration tests (public `aios_cgroup::JobObject` API).
//! OWNER: cgroup-win-telemetry
//!
//! These tests exercise the *real* Win32 kernel object: a `cmd /c ping` child is
//! spawned, assigned, observed with non-zero peak memory, killed and reaped.
#![cfg(windows)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;

use aios_cgroup::JobObject;
use aios_proto::ResourceLimits;

/// Minimal real environment for the child (never the parent's API keys).
fn child_env() -> BTreeMap<OsString, OsString> {
    let mut env = BTreeMap::new();
    for key in [
        "SystemRoot",
        "windir",
        "PATH",
        "TEMP",
        "TMP",
        "ComSpec",
        "PATHEXT",
    ] {
        if let Some(value) = std::env::var_os(key) {
            env.insert(OsString::from(key), value);
        }
    }
    env
}

fn spawn_ping(job: &JobObject, count: &str) -> (u32, std::process::Child, bool) {
    let args = [
        OsString::from("/c"),
        OsString::from(format!("ping -n {count} 127.0.0.1 > NUL")),
    ];
    let (pid, child, stdin) = job
        .spawn(
            Path::new("cmd"),
            &args,
            &child_env(),
            None,
            true,
            None,
            None,
        )
        .expect("spawn into job object");
    (pid, child, stdin.is_some())
}

#[test]
fn job_object_lifecycle_is_real() {
    let limits = ResourceLimits::default();
    let job = JobObject::create(&limits).expect("create job object");
    assert!(job.path().to_string_lossy().starts_with("job_object://"));
    assert_eq!(
        job.label("agent_it", "attempt-7"),
        "job_object://agent/agent_it/attempt/attempt-7"
    );
    assert!(job.is_empty().expect("new job is empty"));

    let (_pid, mut child, has_stdin) = spawn_ping(&job, "10");
    assert!(has_stdin, "stdin must be piped");
    assert!(!job.is_empty().expect("spawned job is not empty"));
    println!(
        "[job] path={} pid={} active_after_spawn={}",
        job.path().display(),
        _pid,
        !job.is_empty().expect("job accounting")
    );

    // Peak memory becomes non-zero once the child committed memory.
    let mut usage = job.capture_usage();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let peak = usage
            .get("job.peak_process_memory_bytes")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        if peak > 0 || std::time::Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        usage = job.capture_usage();
    }
    assert!(
        usage
            .get("job.peak_process_memory_bytes")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
            > 0,
        "capture_usage = {usage:?}"
    );
    assert!(
        usage
            .get("job.total_processes")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
            >= 1,
        "capture_usage = {usage:?}"
    );

    job.kill().expect("TerminateJobObject");
    job.wait_empty(std::time::Duration::from_secs(5))
        .expect("job drains after kill");
    assert!(job.is_empty().expect("job empty after kill"));
    let status = child.wait().expect("reap killed child");
    assert!(!status.success(), "killed child must not exit successfully");
    println!(
        "[job] pid={} killed, exit={status} is_empty_after_kill={}",
        _pid,
        job.is_empty().expect("job accounting")
    );

    let final_usage = job.remove();
    assert_eq!(final_usage.get("job.active_processes"), Some("0"));
    assert!(final_usage.get("job.peak_process_memory_bytes").is_some());
    assert!(final_usage.get("job.peak_job_memory_bytes").is_some());
    println!("[job] final_usage={final_usage:?}");
}

#[test]
fn dropping_the_last_handle_kills_the_tree() {
    let job = JobObject::create(&ResourceLimits::default()).expect("create job object");
    let (pid, mut child, _) = spawn_ping(&job, "30");
    drop(job); // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE fires here
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if child.try_wait().expect("poll child").is_some() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            panic!("KILL_ON_JOB_CLOSE did not reap child {pid}");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    println!("[job] last handle closed -> pid={pid} reaped by KILL_ON_JOB_CLOSE");
}
