//! Experimental R2 one-shot zygote integration tests.
//!
//! Requires a delegated cgroup v2 root in `AIOS_TEST_CGROUP_ROOT` and
//! `AIOS_TEST_PYTHON_ZYGOTE=libpython,python,project`. Missing prerequisites
//! print a reason and skip; no NN connection is made by this test binary.

#![cfg(target_os = "linux")]

use aios_cgroup::{kill_pid, SpawnMethod};
use aios_proto::{Operation, ResourceLimits};
use aios_worker::oneshot::{OneShotProbe, OneShotZygoteConfig};
use aios_worker::{ExecutorConfig, ExecutorError, LaunchRequest, NativeExecutor};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

static TEST_LOCK: Mutex<()> = Mutex::new(());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

fn test_environment(name: &str) -> Option<std::ffi::OsString> {
    match std::env::var_os(name) {
        Some(value) => Some(value),
        None => {
            if std::env::var_os("AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED").is_some() {
                panic!("formal zygote test requires {name}");
            }
            eprintln!("skipped: {name} is not set");
            None
        }
    }
}

struct TestEnv {
    _temporary: tempfile::TempDir,
    executor: Arc<NativeExecutor>,
    cgroup_root: PathBuf,
}

impl TestEnv {
    fn new() -> Option<Self> {
        Self::with_worker_binary(PathBuf::from(env!("CARGO_BIN_EXE_aios-worker")))
    }

    fn with_worker_binary(worker_binary: PathBuf) -> Option<Self> {
        let cgroup_root = test_environment("AIOS_TEST_CGROUP_ROOT")?;
        let configured = test_environment("AIOS_TEST_PYTHON_ZYGOTE")?;
        let configured = configured.to_string_lossy();
        let mut fields = configured.splitn(3, ',');
        let library = PathBuf::from(fields.next().unwrap_or_default());
        let executable = PathBuf::from(fields.next().unwrap_or_default());
        let project = PathBuf::from(fields.next().unwrap_or_default());
        assert!(
            library.is_file(),
            "invalid libpython: {}",
            library.display()
        );
        assert!(
            executable.is_file(),
            "invalid python: {}",
            executable.display()
        );
        assert!(
            project.join("aios/tool/worker.py").is_file(),
            "invalid project root: {}",
            project.display()
        );
        let project = project.canonicalize().expect("canonical project root");
        let temporary = tempfile::tempdir().expect("temporary attempt root");
        let executor = NativeExecutor::new(ExecutorConfig {
            cgroup_root: Some(PathBuf::from(&cgroup_root)),
            python: executable.clone(),
            project_root: project.clone(),
            worker_binary,
            backend: "rust".into(),
            env_path: std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
            oneshot_zygote: Some(OneShotZygoteConfig {
                library,
                executable,
                project,
                zip: false,
                judge: false,
            }),
        })
        .expect("experimental one-shot executor");
        Some(Self {
            _temporary: temporary,
            executor: Arc::new(executor),
            cgroup_root: PathBuf::from(cgroup_root),
        })
    }

    fn request(&self, label: &str, operation: Operation, timeout: f64) -> LaunchRequest {
        let id = format!("{:032x}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
        LaunchRequest {
            directory: self._temporary.path().join(label).join("attempt-1"),
            id: id.clone(),
            agent: "zygote-oneshot-test".to_owned(),
            operation,
            parameters: json!({"expression": "2+2"}),
            timeout,
        }
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = self.executor.close();
    }
}

fn serialized() -> std::sync::MutexGuard<'static, ()> {
    TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[test]
fn delegated_attempt_serials_survive_collisions_and_reclamation() {
    let _lock = serialized();
    let Some(root) = test_environment("AIOS_TEST_CGROUP_ROOT") else {
        return;
    };
    let manager = aios_cgroup::CgroupManager::new(Some(PathBuf::from(root)), true).unwrap();
    let allocate = |agent: &str, id: &str| {
        let group = manager.create_attempt(agent, id, limits()).unwrap();
        let label = group.label();
        group.remove().unwrap();
        assert!(!Path::new(&label).exists());
        label
    };
    let mut serials = thread::scope(|scope| {
        let workers = ["same/id", "same id", "same/id", "distinct"]
            .map(|id| scope.spawn(move || allocate("slot", id)));
        workers.map(|worker| {
            let label = worker.join().unwrap();
            let (_, suffix) = label.rsplit_once("-attempt-").unwrap();
            suffix.parse::<u64>().unwrap()
        })
    });
    serials.sort_unstable();
    assert_eq!(serials, [1, 2, 3, 4]);
    assert!(allocate("slot", "same/id").ends_with("/same_id-attempt-5"));
    assert!(allocate("peer", "same/id").ends_with("/same_id-attempt-1"));
    manager.close().unwrap();
}

fn math_request(env: &TestEnv, label: &str, timeout: f64) -> LaunchRequest {
    env.request(label, Operation::MathCalculate, timeout)
}

fn limits() -> ResourceLimits {
    ResourceLimits {
        cpu_milli: 400,
        memory_bytes: 128 * 1024 * 1024,
        pids: 8,
    }
}

fn assert_math_result(env: &TestEnv, handle: &Arc<aios_worker::LaunchHandle>) {
    let result = env.executor.read_result(handle).expect("math result");
    assert_eq!(result["result"], 4);
}

fn wait_for_marker(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(contents) = std::fs::read_to_string(path) {
            if contents.contains("oneshot-stalled-before-ready") {
                return;
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!(
        "timed out waiting for pre-ready stall marker at {}",
        path.display()
    );
}

fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

fn fake_zygote_binary(directory: &Path, real_worker: &Path, mode: &str) -> PathBuf {
    let path = directory.join(format!("fake-zygote-{mode}"));
    let response = match mode {
        "withhold" => "exec 0<&-; exec 1>&-; exec sleep 30".to_owned(),
        "corrupt" => "printf '%s\\n' '{\"ok\":true,\"awaiting_fd\":\"yes\"}'; exec 0<&-; exec 1>&-; exec sleep 30".to_owned(),
        _ => panic!("unknown fake zygote mode"),
    };
    let script = format!(
        "#!/bin/sh\n\
         if [ \"$1\" = \"--zygote-python\" ]; then\n\
             printf '%s\\n' '{{\"ready\":'\"$$\"',\"mechanism\":\"python_cow_clone3\"}}'\n\
             IFS= read -r request\n\
             {response}\n\
         fi\n\
         exec {} \"$@\"\n",
        shell_quote(real_worker)
    );
    std::fs::write(&path, script).expect("write fake zygote");
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
        .expect("chmod fake zygote");
    path
}

#[test]
fn awaiting_fd_failure_invalidates_controller_and_cold_fallback_has_one_worker() {
    let _serial = serialized();
    let fake_directory = tempfile::tempdir().expect("fake zygote directory");
    let real_worker = PathBuf::from(env!("CARGO_BIN_EXE_aios-worker"));
    for mode in ["withhold", "corrupt"] {
        let binary = fake_zygote_binary(fake_directory.path(), &real_worker, mode);
        let Some(env) = TestEnv::with_worker_binary(binary) else {
            return;
        };
        let controller_pid = env
            .executor
            .oneshot_zygote_pid()
            .expect("fake controller pid");
        let handle = env
            .executor
            .launch(
                math_request(&env, &format!("awaiting-{mode}"), 5.0),
                limits(),
            )
            .expect("cold fallback after awaiting_fd failure");
        assert!(env.executor.oneshot_zygote_pid().is_none());
        assert!(
            !Path::new(&format!("/proc/{controller_pid}")).exists(),
            "controller close must wait for process exit"
        );
        assert!(matches!(
            handle.spawn_method(),
            SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
        ));
        let members = std::fs::read_to_string(handle.group_path().join("cgroup.procs"))
            .expect("attempt cgroup members");
        let pids: Vec<u32> = members
            .split_whitespace()
            .filter_map(|value| value.parse().ok())
            .collect();
        assert_eq!(
            pids,
            vec![handle.pid],
            "fallback must not coexist with a second worker"
        );
        assert_eq!(
            env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
            0
        );
        assert_math_result(&env, &handle);
        env.executor
            .cleanup(&handle)
            .expect("awaiting_fd fallback cleanup");

        let later = env
            .executor
            .launch(
                math_request(&env, &format!("awaiting-later-{mode}"), 5.0),
                limits(),
            )
            .expect("later cold launch");
        assert!(env.executor.oneshot_zygote_pid().is_none());
        assert!(matches!(
            later.spawn_method(),
            SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
        ));
        assert_eq!(
            env.executor.wait(&later, Duration::from_secs(5)).unwrap(),
            0
        );
        assert_math_result(&env, &later);
        env.executor.cleanup(&later).expect("later cold cleanup");
    }
}

#[test]
fn roundtrip_reports_only_standard_descriptors() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch_experimental(
            math_request(&env, "roundtrip", 5.0),
            limits(),
            Some(OneShotProbe::Ping),
            false,
        )
        .expect("one-shot launch");
    assert_eq!(handle.spawn_method(), SpawnMethod::ZygoteOneShot);
    env.executor
        .open_gate_experimental(&handle)
        .expect("open gate");
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
        0
    );
    let result = env.executor.read_result(&handle).expect("ping result");
    assert_eq!(result["fds"], json!([0, 1, 2]));
    assert_eq!(result["profile"], "zip");
    let cgroup = result["cgroup"].as_str().expect("cgroup document");
    let relative = cgroup.strip_prefix("0::/").expect("unified hierarchy");
    assert_eq!(
        Path::new("/sys/fs/cgroup").join(relative),
        handle.group_path()
    );
    let log = std::fs::read_to_string(handle.log_path()).expect("worker log");
    assert!(log.contains("oneshot-stdout"), "stdout was not redirected");
    assert!(log.contains("oneshot-stderr"), "stderr was not redirected");
    assert!(
        !handle.payload_path().exists(),
        "ticket must be unlinked after Go"
    );
    let report = env.executor.cleanup(&handle).expect("cleanup");
    assert_eq!(report.method, SpawnMethod::ZygoteOneShot);
    assert_eq!(report.exit_code, 0);
    assert!(!handle.group_path().exists());
}

#[test]
fn gate_not_opened_exits_two_and_preserves_ticket() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch_experimental(
            math_request(&env, "gate-closed", 5.0),
            limits(),
            None,
            false,
        )
        .expect("deferred one-shot launch");
    assert!(handle.payload_path().exists());
    env.executor.close_gate_experimental(&handle);
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
        2
    );
    assert!(
        handle.payload_path().exists(),
        "closed gate must not read the ticket"
    );
    let report = env.executor.cleanup(&handle).expect("cleanup");
    assert_eq!(report.exit_code, 2);
}

#[test]
fn eager_reap_by_another_control_request_preserves_exit_code() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let exited = env
        .executor
        .launch_experimental(
            math_request(&env, "eager-exited", 5.0),
            limits(),
            None,
            false,
        )
        .expect("exiting one-shot launch");
    let running = env
        .executor
        .launch_experimental(
            math_request(&env, "eager-running", 5.0),
            limits(),
            None,
            false,
        )
        .expect("running one-shot launch");

    env.executor
        .open_gate_experimental(&exited)
        .expect("open exiting gate");
    assert!(aios_cgroup::wait_pidfd(exited.pid, Some(Duration::from_secs(5))).unwrap());
    // This Poll enters the zygote, whose reap() collects every exited child,
    // including `exited`, before the original handle performs its own wait.
    assert!(env.executor.poll(&running).is_none());
    assert_eq!(env.executor.poll(&exited), Some(0));
    assert_eq!(env.executor.wait(&exited, Duration::ZERO).unwrap(), 0);
    env.executor.cleanup(&exited).expect("eager-reaped cleanup");
    assert!(!exited.group_path().exists());

    env.executor.close_gate_experimental(&running);
    assert_eq!(
        env.executor.wait(&running, Duration::from_secs(5)).unwrap(),
        2
    );
    env.executor.cleanup(&running).expect("running cleanup");
}

#[test]
fn hang_is_reclaimed_at_the_deadline() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch_experimental(
            env.request("hang", Operation::MathCalculate, 0.3),
            limits(),
            Some(OneShotProbe::Hang),
            true,
        )
        .expect("hanging one-shot launch");
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(3)).unwrap(),
        -9
    );
    assert!(env.executor.expired(&handle));
    env.executor.cleanup(&handle).expect("deadline cleanup");
    assert!(!handle.group_path().exists());
}

#[test]
fn fail_probe_writes_the_failure_document() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch_experimental(
            math_request(&env, "fail", 5.0),
            limits(),
            Some(OneShotProbe::Fail),
            true,
        )
        .expect("failing one-shot launch");
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
        1
    );
    let error = env
        .executor
        .read_result(&handle)
        .expect_err("failure result");
    assert!(matches!(error, ExecutorError::WorkerFailure(ref message)
        if message == "Isolated operation failed"));
    assert!(!handle.payload_path().exists());
    env.executor.cleanup(&handle).expect("failure cleanup");
}

#[test]
fn stopped_controller_falls_back_to_cold_launch() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    env.executor.stop_oneshot_zygote_experimental();
    let handle = env
        .executor
        .launch(math_request(&env, "cold-fallback", 5.0), limits())
        .expect("cold fallback launch");
    assert!(matches!(
        handle.spawn_method(),
        SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
    ));
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
        0
    );
    assert_math_result(&env, &handle);
    env.executor
        .cleanup(&handle)
        .expect("cold fallback cleanup");
}

#[test]
fn zygote_death_gives_one_fallback_one_fail_closed_then_cold() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };

    let running = env
        .executor
        .launch_experimental(
            env.request("post-gate-hang", Operation::MathCalculate, 10.0),
            limits(),
            Some(OneShotProbe::Hang),
            true,
        )
        .expect("post-gate hanging attempt");

    // The launch thread owns the control lock until it receives a reply.
    let zygote_pid = env.executor.oneshot_zygote_pid().expect("zygote pid");
    let stalled_request = math_request(&env, "pre-ready-fallback", 5.0);
    let marker = stalled_request
        .directory
        .join(aios_worker::executor::LOG_FILE);
    let executor = Arc::clone(&env.executor);
    let stalled = thread::spawn(move || {
        executor.launch_experimental(
            stalled_request,
            limits(),
            Some(OneShotProbe::HangBeforeReady),
            false,
        )
    });
    wait_for_marker(&marker, Duration::from_secs(5));
    kill_pid(zygote_pid).expect("kill zygote");

    let fallback = stalled
        .join()
        .expect("launch thread")
        .expect("cold fallback");
    assert!(
        env.executor.oneshot_zygote_pid().is_none(),
        "handshake failure must invalidate the controller"
    );
    assert!(matches!(
        fallback.spawn_method(),
        SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
    ));
    env.executor
        .open_gate_experimental(&fallback)
        .expect("open fallback gate");
    assert_eq!(
        env.executor
            .wait(&fallback, Duration::from_secs(5))
            .unwrap(),
        0
    );
    assert_math_result(&env, &fallback);
    env.executor.cleanup(&fallback).expect("fallback cleanup");

    assert!(env.executor.wait(&running, Duration::from_secs(5)).is_err());
    let cleanup = env.executor.cleanup(&running);
    let first_message = match &cleanup {
        Err(ExecutorError::CleanupUnconfirmed(message)) => message.as_str(),
        other => panic!("expected CleanupUnconfirmed, got {other:?}"),
    };
    assert!(
        !running.group_path().exists(),
        "dead process group must still be removed"
    );
    std::fs::write(running.result_path(), b"terminal-result").expect("write result sentinel");
    std::fs::write(running.log_path(), b"terminal-log").expect("write log sentinel");
    let second = env.executor.cleanup(&running);
    match second {
        Err(ExecutorError::CleanupUnconfirmed(message)) => assert_eq!(message, first_message),
        other => panic!("second cleanup changed terminal outcome: {other:?}"),
    }
    assert_eq!(
        std::fs::read(running.result_path()).unwrap(),
        b"terminal-result".as_slice()
    );
    assert_eq!(
        std::fs::read(running.log_path()).unwrap(),
        b"terminal-log".as_slice()
    );

    let later = env
        .executor
        .launch(math_request(&env, "later-cold", 5.0), limits())
        .expect("later cold fallback");
    assert!(matches!(
        later.spawn_method(),
        SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
    ));
    assert_eq!(
        env.executor.wait(&later, Duration::from_secs(5)).unwrap(),
        0
    );
    assert_math_result(&env, &later);
    env.executor.cleanup(&later).expect("later cold cleanup");
}

#[test]
fn cleanup_remove_failure_is_retryable_and_not_cached_as_unconfirmed() {
    use std::os::unix::fs::PermissionsExt;

    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch_experimental(
            env.request("remove-failure", Operation::MathCalculate, 10.0),
            limits(),
            Some(OneShotProbe::Hang),
            true,
        )
        .expect("hanging one-shot launch");
    let zygote_pid = env.executor.oneshot_zygote_pid().expect("zygote pid");
    kill_pid(zygote_pid).expect("kill zygote");
    assert!(env.executor.wait(&handle, Duration::from_secs(5)).is_err());

    let parent = handle
        .group_path()
        .parent()
        .expect("attempt cgroup parent")
        .to_path_buf();
    let original = std::fs::metadata(&parent)
        .expect("cgroup parent metadata")
        .permissions();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o555))
        .expect("make cgroup parent non-writable");
    let first = env.executor.cleanup(&handle);
    std::fs::set_permissions(&parent, original).expect("restore cgroup parent permissions");
    assert!(
        matches!(first, Err(ExecutorError::CleanupFailed(_))),
        "remove failure must remain retryable CleanupFailed"
    );
    assert!(
        handle.group_path().exists(),
        "failed remove must leave the group for retry"
    );

    let second = env.executor.cleanup(&handle);
    assert!(
        matches!(second, Err(ExecutorError::CleanupUnconfirmed(_))),
        "successful retry remove must restore terminal CleanupUnconfirmed"
    );
    assert!(!handle.group_path().exists());
}

#[test]
fn sixteen_concurrent_launches_do_not_deadlock() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let mut threads = Vec::new();
    for index in 0..16 {
        let executor = Arc::clone(&env.executor);
        let request = math_request(&env, &format!("concurrent-{index}"), 10.0);
        threads.push(thread::spawn(move || {
            let handle = executor
                .launch(request, limits())
                .expect("concurrent one-shot launch");
            assert_eq!(handle.spawn_method(), SpawnMethod::ZygoteOneShot);
            assert_eq!(executor.wait(&handle, Duration::from_secs(10)).unwrap(), 0);
            let result = executor.read_result(&handle).expect("concurrent result");
            assert_eq!(result["result"], json!(4));
            executor.cleanup(&handle).expect("concurrent cleanup");
            handle.pid
        }));
    }
    let mut pids = Vec::new();
    for thread in threads {
        pids.push(thread.join().expect("concurrent worker thread"));
    }
    pids.sort_unstable();
    pids.dedup();
    assert_eq!(pids.len(), 16);
}

#[test]
fn close_leaves_no_delegated_cgroup_leftovers() {
    let _serial = serialized();
    let Some(env) = TestEnv::new() else { return };
    let handle = env
        .executor
        .launch(math_request(&env, "close", 5.0), limits())
        .expect("launch before close");
    assert_eq!(
        env.executor.wait(&handle, Duration::from_secs(5)).unwrap(),
        0
    );
    env.executor.cleanup(&handle).expect("cleanup before close");
    env.executor.close().expect("close executor");
    assert!(env.executor.oneshot_zygote_pid().is_none());
    let leftovers: Vec<PathBuf> = std::fs::read_dir(&env.cgroup_root)
        .expect("read delegated root")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| path.metadata().expect("cgroup entry").is_dir())
        .collect();
    assert!(
        std::fs::read_to_string(env.cgroup_root.join("cgroup.events"))
            .expect("delegated events")
            .lines()
            .any(|s| s == "populated 0")
    );
    assert!(
        leftovers.is_empty(),
        "delegated root leftovers: {leftovers:?}"
    );
}
