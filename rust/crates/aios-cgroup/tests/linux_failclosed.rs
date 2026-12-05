//! Cross-platform fail-closed and Python-compatibility tests for `aios-cgroup`.
//! OWNER: cgroup-linux
//!
//! Everything in this file runs on **Windows and Linux**: the strict delegated
//! root validator is parameterised by the required prefix, so its fail-closed
//! rules can be exercised against a synthetic tree on any host. The truly
//! Linux-only kernel tests live at the bottom behind `cfg(target_os = "linux")`
//! and skip themselves unless `AIOS_TEST_CGROUP_ROOT` points at a delegated
//! subtree (the NUC hardening run).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use aios_cgroup::{
    agent_dir_name, classic_create_syscall_slice, classic_create_syscall_slice_checked,
    classic_destroy_syscall_slice, sanitize_component, validate_delegated_root, CgroupManager,
    SpawnSpec,
};
use aios_proto::{IsolationMode, ResourceLimits};

/// Build a synthetic cgroup v2 tree below `base` and return the delegated root.
fn fake_delegated_tree(base: &Path, subtree_control: &str, with_kill: bool) -> PathBuf {
    let root = base.join("delegated");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("cgroup.subtree_control"), subtree_control).unwrap();
    if with_kill {
        std::fs::write(root.join("cgroup.kill"), "").unwrap();
    }
    std::fs::write(root.join("cgroup.procs"), "").unwrap();
    root
}

#[test]
fn agent_dir_name_matches_sha256_prefix_contract() {
    assert_eq!(agent_dir_name("coder"), "agent_c84a9e3ad144b43da73995a5");
    assert_eq!(agent_dir_name("agent_w1"), "agent_39754ebcbb9a9d1c74e45cbc");
    // Stable, collision-free and exactly `agent_` + 24 hex characters.
    assert_eq!(agent_dir_name("coder"), agent_dir_name("coder"));
    assert_ne!(agent_dir_name("coder"), agent_dir_name("coder2"));
    assert_eq!(agent_dir_name("coder").len(), 6 + 24);
}

#[test]
fn sanitize_component_matches_python_regex() {
    // Python: re.sub(r"[^a-zA-Z0-9_.-]", "_", name or "default")[:64]
    assert_eq!(sanitize_component("coder"), "coder");
    assert_eq!(sanitize_component("co der/1"), "co_der_1");
    assert_eq!(sanitize_component(""), "default");
    assert_eq!(sanitize_component("a..b-_c"), "a..b-_c");
    let long = "x".repeat(100);
    assert_eq!(sanitize_component(&long).len(), 64);
    assert_eq!(sanitize_component("代理/1"), "___1");
}

#[test]
fn validate_accepts_a_valid_delegated_root() {
    let temp = tempfile::tempdir().unwrap();
    let root = fake_delegated_tree(temp.path(), "+cpu +memory +pids", true);
    let canonical = validate_delegated_root(&root, temp.path()).unwrap();
    assert_eq!(canonical, std::fs::canonicalize(&root).unwrap());
}

#[test]
fn validate_rejects_missing_subtree_control() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("delegated");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("cgroup.kill"), "").unwrap();
    let error = validate_delegated_root(&root, temp.path()).unwrap_err();
    assert!(error.contains("cgroup.subtree_control"), "{error}");
}

#[test]
fn validate_rejects_missing_controller() {
    let temp = tempfile::tempdir().unwrap();
    // `memory` is missing: a worker could exceed its memory cap unchecked.
    let root = fake_delegated_tree(temp.path(), "+cpu +pids", true);
    let error = validate_delegated_root(&root, temp.path()).unwrap_err();
    assert!(error.contains("memory"), "{error}");
}

#[test]
fn validate_rejects_missing_cgroup_kill() {
    let temp = tempfile::tempdir().unwrap();
    let root = fake_delegated_tree(temp.path(), "+cpu +memory +pids", false);
    let error = validate_delegated_root(&root, temp.path()).unwrap_err();
    assert!(error.contains("cgroup.kill"), "{error}");
}

#[test]
fn validate_rejects_residual_child_cgroups() {
    let temp = tempfile::tempdir().unwrap();
    let root = fake_delegated_tree(temp.path(), "+cpu +memory +pids", true);
    std::fs::create_dir_all(root.join("agent_stale")).unwrap();
    let error = validate_delegated_root(&root, temp.path()).unwrap_err();
    assert!(error.contains("residual"), "{error}");
    assert!(error.contains("agent_stale"), "{error}");
}

#[test]
fn validate_rejects_outside_paths() {
    let temp = tempfile::tempdir().unwrap();
    let prefix = temp.path().join("delegated");
    std::fs::create_dir_all(&prefix).unwrap();
    let outside = temp.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let error = validate_delegated_root(temp.path(), temp.path()).unwrap_err();
    assert!(error.contains("delegated root itself"), "{error}");

    let error = validate_delegated_root(&outside, &prefix).unwrap_err();
    assert!(error.contains("not below"), "{error}");
}

#[test]
fn validate_rejects_missing_path() {
    let temp = tempfile::tempdir().unwrap();
    let error = validate_delegated_root(&temp.path().join("nope"), temp.path()).unwrap_err();
    assert!(error.contains("cannot be resolved"), "{error}");
}

#[test]
fn manager_and_attempt_group_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CgroupManager>();
    assert_send_sync::<aios_cgroup::AttemptGroup>();
    assert_send_sync::<SpawnSpec>();
    assert_send_sync::<aios_cgroup::SpawnedProcess>();
    assert_send_sync::<aios_cgroup::SpawnedStdin>();
}

#[cfg(not(target_os = "linux"))]
#[test]
fn explicit_root_fails_closed_on_non_linux() {
    let temp = tempfile::tempdir().unwrap();
    for strict in [true, false] {
        let error = CgroupManager::new(Some(temp.path().to_path_buf()), strict)
            .expect_err("explicit cgroup root must be rejected on non-Linux hosts");
        assert!(error.is_delegation_invalid(), "{error}");
        assert!(error.to_string().contains("Linux"), "{error}");
    }
}

#[cfg(windows)]
#[test]
fn windows_manager_uses_job_objects_and_runs_a_real_attempt() {
    use aios_cgroup::SpawnMethod;

    let manager = CgroupManager::new(None, false).expect("windows manager");
    assert_eq!(manager.mode(), IsolationMode::JobObject);
    assert!(manager.root().is_none());
    assert!(!manager.strict());

    let log_dir = tempfile::tempdir().unwrap();
    let log = log_dir.path().join("worker.log");
    std::fs::write(&log, b"").unwrap();
    let group = manager
        .create_attempt("agent_w1", "attempt-1", ResourceLimits::default())
        .expect("job object attempt");
    assert_eq!(group.mode(), IsolationMode::JobObject);
    assert!(group.label().starts_with("job_object://"));

    let spec = SpawnSpec {
        program: PathBuf::from("cmd"),
        args: vec![OsString::from("/c"), OsString::from("exit 0")],
        env: BTreeMap::new(),
        cwd: None,
        stdin_pipe: false,
        pdeathsig: false,
        stdout_log: Some(log.clone()),
        stderr_log: Some(log),
    };
    let mut spawned = group.spawn(&spec).expect("job object spawn");
    assert_eq!(spawned.method, SpawnMethod::JobObject);
    assert!(spawned.child.is_some());
    assert!(spawned.fallback_errno.is_none());
    let status = spawned.child.take().unwrap().wait().unwrap();
    assert_eq!(status.code(), Some(0));

    let usage = group.remove().expect("remove job object attempt");
    // Job Object counters use the contract `job.*` keys.
    assert!(
        usage.get("job.peak_process_memory_bytes").is_some()
            || usage.get("job.peak_job_memory_bytes").is_some(),
        "job usage keys missing: {usage:?}"
    );
    assert!(group.remove().is_ok(), "remove must be idempotent");
    assert!(
        group.capture_usage().is_empty(),
        "a removed job object has no counters"
    );
    manager.close().expect("close windows manager");
}

#[cfg(not(any(target_os = "linux", windows)))]
#[test]
fn unsupported_host_degrades_to_admission_only() {
    let manager = CgroupManager::new(None, false).expect("degraded manager");
    assert_eq!(manager.mode(), IsolationMode::AdmissionOnly);
    let group = manager
        .create_attempt("agent", "attempt-1", ResourceLimits::default())
        .unwrap();
    assert_eq!(group.mode(), IsolationMode::AdmissionOnly);
    assert!(group.label().starts_with("admission_only://"));
}

#[test]
fn degraded_manager_labels_are_honest() {
    // On Linux this exercises the no-root process-group degradation; on
    // Windows the Job Object path is tested above.
    #[cfg(target_os = "linux")]
    {
        let manager = CgroupManager::new(None, false).expect("degraded manager");
        assert_eq!(manager.mode(), IsolationMode::ProcessGroup);
        assert!(manager.root().is_none());
        let group = manager
            .create_attempt("agent", "attempt-1", ResourceLimits::default())
            .unwrap();
        assert_eq!(group.mode(), IsolationMode::ProcessGroup);
        assert!(group.label().starts_with("process_group://"));
    }
    #[cfg(not(target_os = "linux"))]
    {
        let manager = CgroupManager::new(None, false).expect("degraded manager");
        assert!(manager.root().is_none());
        assert!(manager.degradation_reason().is_none());
    }
}

#[test]
fn classic_fixture_matches_python_requirements() {
    // Mirrors tests/test_proj3_requirements.py::test_4_1:
    //   cpu.max == "80000 100000", pids.max == "24".
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("sys_fs_cgroup");
    let slice_dir = root.join("agent_coder").join("syscall_1");
    std::fs::create_dir_all(&slice_dir).unwrap();
    std::fs::write(root.join("agent_coder").join("cgroup.subtree_control"), "").unwrap();
    for control in [
        "cpu.max",
        "memory.max",
        "memory.swap.max",
        "pids.max",
        "cgroup.kill",
    ] {
        std::fs::write(slice_dir.join(control), "").unwrap();
    }

    let info = classic_create_syscall_slice(&root, true, "coder", 1, 800, 268_435_456, 24);
    assert_eq!(info["mode"], "cgroup_v2_enforced");
    assert_eq!(info["agent"], "coder");
    assert_eq!(info["syscall_id"], 1);
    assert_eq!(
        std::fs::read_to_string(slice_dir.join("cpu.max"))
            .unwrap()
            .trim(),
        "80000 100000"
    );
    assert_eq!(
        std::fs::read_to_string(slice_dir.join("pids.max"))
            .unwrap()
            .trim(),
        "24"
    );
    assert_eq!(
        std::fs::read_to_string(slice_dir.join("memory.max"))
            .unwrap()
            .trim(),
        "268435456"
    );
    assert_eq!(
        std::fs::read_to_string(slice_dir.join("memory.swap.max"))
            .unwrap()
            .trim(),
        "0"
    );

    classic_destroy_syscall_slice(&slice_dir);
    assert!(!slice_dir.exists());
}

#[test]
fn classic_create_is_admission_only_when_disabled() {
    let temp = tempfile::tempdir().unwrap();
    let info = classic_create_syscall_slice(temp.path(), false, "coder", 7, 500, 1024, 8);
    assert_eq!(info["mode"], "admission_only");
    assert_eq!(info["agent"], "coder");
    assert_eq!(info["syscall_id"], 7);
    assert_eq!(info["limits"]["cpu_milli"], 500);
    assert!(info.get("path").is_none());
}

#[test]
fn classic_create_requires_existing_control_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("fake");
    std::fs::create_dir_all(&root).unwrap();
    // Missing agent_<x>/cgroup.subtree_control: Python's `r+` open raises.
    let error = classic_create_syscall_slice_checked(&root, true, "coder", 1, 800, 1024, 4)
        .expect_err("missing control files must fail");
    assert!(!error.is_delegation_invalid());
    // Infallible variant must not claim enforcement after a failure.
    let info = classic_create_syscall_slice(&root, true, "coder", 1, 800, 1024, 4);
    assert_eq!(info["mode"], "admission_only");
    assert!(info.get("error").is_some());
}

#[test]
fn classic_destroy_is_idempotent_and_writes_kill() {
    let temp = tempfile::tempdir().unwrap();
    let slice = temp.path().join("agent_x").join("syscall_9");
    std::fs::create_dir_all(&slice).unwrap();
    std::fs::write(slice.join("cgroup.kill"), "").unwrap();
    classic_destroy_syscall_slice(&slice);
    assert!(!slice.exists());
    classic_destroy_syscall_slice(&slice); // second call is a no-op
    classic_destroy_syscall_slice(&temp.path().join("missing"));
}

#[test]
fn wait_pid_and_kill_pid_reject_invalid_arguments_consistently() {
    // pid 0 and unknown pids must not panic; exact error text is platform
    // specific but the result must be an error (never a fake success).
    #[cfg(target_os = "linux")]
    {
        assert!(aios_cgroup::wait_pid(0, Some(std::time::Duration::from_millis(10))).is_err());
        // A pid that certainly does not exist: pidfd_open returns ESRCH.
        assert!(
            aios_cgroup::wait_pid(4_000_000, Some(std::time::Duration::from_millis(10))).is_err()
        );
        assert!(
            aios_cgroup::kill_pid(4_000_000).is_ok(),
            "ESRCH means already dead"
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(aios_cgroup::wait_pid(0, None).is_err());
    }
}

#[cfg(target_os = "linux")]
mod linux_kernel {
    use super::*;
    use std::io::Write as _;

    /// Real delegated cgroup v2 round trip; run on the NUC only.
    ///
    /// Skipped (returns early) unless `AIOS_TEST_CGROUP_ROOT` names a delegated
    /// subtree, mirroring `tests/test_native_linux.py`.
    #[test]
    fn delegated_cgroup_spawn_and_reclaim() {
        let Some(root) = std::env::var_os("AIOS_TEST_CGROUP_ROOT") else {
            eprintln!("skipped: AIOS_TEST_CGROUP_ROOT is not set");
            return;
        };
        let manager = CgroupManager::new(Some(PathBuf::from(&root)), true)
            .expect("delegated root must be valid");
        assert_eq!(manager.mode(), IsolationMode::CgroupV2);
        let limits = ResourceLimits {
            cpu_milli: 200,
            memory_bytes: 64 * 1024 * 1024,
            pids: 4,
        };
        let agent_root = manager.ensure_agent("agent-linux-test", limits).unwrap();
        assert!(agent_root.starts_with(PathBuf::from(&root)));

        let group = manager
            .create_attempt("agent-linux-test", "attempt", limits)
            .unwrap();
        assert_eq!(group.mode(), IsolationMode::CgroupV2);
        assert!(group.path().starts_with(PathBuf::from(&root)));

        let temp = tempfile::tempdir().unwrap();
        let log = temp.path().join("worker.log");
        std::fs::write(&log, b"").unwrap();
        let spec = SpawnSpec {
            program: PathBuf::from("/bin/sh"),
            args: vec![OsString::from("-c"), OsString::from("sleep 0.05; exit 0")],
            env: BTreeMap::new(),
            cwd: None,
            stdin_pipe: true,
            pdeathsig: true,
            stdout_log: Some(log.clone()),
            stderr_log: Some(log),
        };
        let mut spawned = group.spawn(&spec).expect("spawn inside cgroup");
        // Go-gate: the worker blocks until we release it.
        spawned
            .stdin
            .take()
            .expect("piped stdin")
            .write_all(b"G")
            .unwrap();
        let code = match spawned.child.take() {
            Some(mut child) => child.wait().unwrap().code().unwrap_or(-1),
            None => aios_cgroup::wait_pid(spawned.pid, Some(std::time::Duration::from_secs(10)))
                .unwrap()
                .expect("worker must exit"),
        };
        assert_eq!(code, 0);
        group
            .wait_empty(std::time::Duration::from_secs(5))
            .expect("cgroup must drain");
        let usage = group.remove().expect("remove attempt");
        assert!(usage.get("cpu.stat").is_some());
        manager.close().expect("clean delegated root");
    }
}
