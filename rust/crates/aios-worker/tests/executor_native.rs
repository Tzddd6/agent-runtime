//! Real-process tests for the native executor (OWNER: process-launcher).
//!
//! These tests exercise the same observable behaviour as the Python
//! `tests/test_native_*.py` suite, but through the Rust `NativeExecutor`:
//!
//! * `NativeExecutor::new(None)` on Windows = Job Object isolation; on Linux
//!   (no delegated root) = process-group degradation.
//! * a native `math.calculate` attempt: launch -> wait -> result -> cleanup
//!   (reclaimed, ticket deleted, log readable, idempotent).
//! * `runtime.load` with a short deadline: the timer must flip the handle into
//!   the expired state and kill the worker.
//! * an explicit cgroup root must fail closed on Windows.
//! * `project.test` / `project.patch_check` must run the real embedded Python
//!   runner against `aios.tool.engineering`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use aios_proto::{Operation, ResourceLimits};
use aios_worker::executor::{
    CleanupReport, ExecutorConfig, ExecutorError, LaunchHandle, LaunchRequest, NativeExecutor,
};
use serde_json::{json, Value};

/// Reference fix of the `pricing` fixture (`aios/tool/engineering.py`). Used by
/// the `project.patch_check` test to prove the Python runner really executes the
/// AST checker and both test suites.
const PRICING_REFERENCE_FIX: &str = "\
def line_total_cents(unit_cents, quantity, discount_pct):
    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:
        raise ValueError(\"invalid\")
    return (unit_cents * quantity * (100 - discount_pct)) // 100

def shipping_cents(subtotal_cents):
    if subtotal_cents < 0:
        raise ValueError(\"invalid\")
    if subtotal_cents >= 5000:
        return 0
    return 599

def refund_cents(paid_cents, returned_qty, total_qty):
    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:
        raise ValueError(\"invalid\")
    return (paid_cents * returned_qty) // total_qty
";

/// `aios-proj3` (the Python worker's `cwd` and the `aios` package root).
fn project_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .canonicalize()
        .expect("aios-proj3 project root must exist")
}

/// The compiled one-shot worker binary built by cargo for this test run.
fn worker_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_aios-worker"))
}

fn python_executable() -> Option<PathBuf> {
    if let Ok(configured) = std::env::var("AIOS_TEST_PYTHON") {
        let candidate = PathBuf::from(configured);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    let path = std::env::var_os("PATH")?;
    for directory in std::env::split_paths(&path) {
        for name in ["python.exe", "python3.exe", "python3", "python"] {
            let candidate = directory.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn python_or_placeholder() -> PathBuf {
    python_executable().unwrap_or_else(|| PathBuf::from("python"))
}

fn config(python: PathBuf, backend: &str) -> ExecutorConfig {
    let project_root = project_root();
    assert!(
        project_root.join("aios/tool/engineering.py").is_file(),
        "project root must contain aios/tool/engineering.py: {}",
        project_root.display()
    );
    ExecutorConfig {
        cgroup_root: None,
        python,
        project_root,
        worker_binary: worker_binary(),
        backend: backend.to_owned(),
        env_path: std::env::var("PATH").unwrap_or_default(),
        oneshot_zygote: None,
    }
}

fn executor() -> NativeExecutor {
    NativeExecutor::new(config(python_or_placeholder(), "rust"))
        .expect("native executor without cgroup root")
}

fn attempt_directory(root: &tempfile::TempDir, identity: &str) -> PathBuf {
    root.path().join(identity).join("attempt-1")
}

fn request(
    identity: &str,
    agent: &str,
    operation: Operation,
    parameters: Value,
    timeout: f64,
    directory: PathBuf,
) -> LaunchRequest {
    LaunchRequest {
        id: identity.to_owned(),
        agent: agent.to_owned(),
        operation,
        parameters,
        timeout,
        directory,
    }
}

fn log_text(directory: &Path) -> String {
    std::fs::read_to_string(directory.join("worker.log")).unwrap_or_default()
}

#[test]
fn native_executor_types_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NativeExecutor>();
    assert_send_sync::<LaunchHandle>();
    assert_send_sync::<ExecutorConfig>();
    assert_send_sync::<CleanupReport>();
    assert_send_sync::<ExecutorError>();
}

#[test]
fn explicit_cgroup_root_fails_closed() {
    let temp = tempfile::tempdir().expect("tempdir");
    let mut configuration = config(python_or_placeholder(), "rust");
    configuration.cgroup_root = Some(temp.path().to_path_buf());

    let error =
        NativeExecutor::new(configuration).expect_err("explicit cgroup root must be rejected");
    let message = error.to_string();
    assert!(!message.is_empty(), "delegation error must carry a message");
    if cfg!(windows) {
        assert!(
            message.contains("严格模式") || message.contains("Linux"),
            "unexpected Windows fail-closed message: {message}"
        );
    }
}

#[test]
fn oversized_worker_payload_is_rejected_before_spawn() {
    let executor = executor();
    let temp = tempfile::tempdir().expect("tempdir");
    let directory = attempt_directory(&temp, "payload");
    let launch = request(
        "payload",
        "agent_payload",
        Operation::TextStats,
        json!({"text": "x".repeat(17 * 1024 * 1024)}),
        10.0,
        directory.clone(),
    );

    let error = executor
        .launch(launch, ResourceLimits::default())
        .expect_err("17 MiB payload must be rejected");
    assert!(
        matches!(error, ExecutorError::PayloadTooLarge),
        "unexpected error: {error}"
    );
    assert!(
        !directory.join(".payload.json").exists(),
        "rejected payload must not leave a ticket behind"
    );
}

#[test]
fn math_calculate_roundtrip_with_idempotent_cleanup() {
    let executor = executor();
    let temp = tempfile::tempdir().expect("tempdir");
    let directory = attempt_directory(&temp, "roundtrip");
    let launch = request(
        "roundtrip",
        "agent_math",
        Operation::MathCalculate,
        json!({"expression": "6*7"}),
        10.0,
        directory.clone(),
    );

    let handle = executor
        .launch(launch, ResourceLimits::default())
        .expect("launch math.calculate");
    assert!(handle.pid > 0, "launched worker must expose a pid");
    assert!(
        !handle.group_label.is_empty(),
        "attempt group must have a label"
    );
    if cfg!(windows) {
        assert_eq!(handle.enforcement, "job_object");
        assert_eq!(handle.spawn_method(), aios_cgroup::SpawnMethod::JobObject);
    }
    assert_eq!(executor.pid(&handle), handle.pid);
    assert!(!executor.expired(&handle), "10 s deadline must not fire");

    let exit_code = executor
        .wait(&handle, Duration::from_secs(30))
        .expect("worker must exit before the 30 s wait timeout");
    assert_eq!(
        exit_code,
        0,
        "math.calculate exit code; log={:?}",
        log_text(&directory)
    );
    assert_eq!(
        executor.poll(&handle),
        Some(0),
        "poll must be idempotent after wait"
    );
    assert_eq!(
        executor.poll(&handle),
        Some(0),
        "poll exit code must stay stable"
    );

    let result = executor.read_result(&handle).expect("valid worker result");
    assert_eq!(result, json!({"result": 42}));

    // read_result validates the identity of the result document.
    std::fs::write(
        directory.join("result.json"),
        r#"{"task_id":"someone-else","result":{}}"#,
    )
    .expect("rewrite result document");
    assert!(
        matches!(
            executor.read_result(&handle),
            Err(ExecutorError::ResultIdentityMismatch)
        ),
        "result identity mismatch must be rejected"
    );

    let report = executor
        .cleanup(&handle)
        .expect("cleanup must reclaim the attempt");
    assert_eq!(
        report.exit_code, 0,
        "cleanup must report the worker exit code"
    );
    let usage_keys: Vec<&str> = report.usage.iter().map(|(key, _)| key).collect();
    eprintln!(
        "[evidence] math.calculate id={} pid={} enforcement={} method={:?} exit={} reclaimed={} \
         usage_keys={usage_keys:?} log_bytes={} ticket_exists={} log_exists={}",
        handle.id,
        handle.pid,
        handle.enforcement,
        report.method,
        report.exit_code,
        handle.reclaimed(),
        report.log_tail.len(),
        directory.join(".payload.json").exists(),
        directory.join("worker.log").exists(),
    );
    assert!(
        handle.reclaimed(),
        "cleanup must prove the attempt tree was reclaimed"
    );
    assert!(
        !directory.join(".payload.json").exists(),
        "private ticket must be deleted by cleanup"
    );
    assert!(
        !directory.join("worker.log").exists(),
        "cleanup removes the worker log after preserving its tail"
    );
    assert!(
        !directory.exists(),
        "cleanup removes the empty attempt directory"
    );

    // Idempotent cleanup: same report, no second kill.
    let original = report.clone();
    let again = executor
        .cleanup(&handle)
        .expect("second cleanup must succeed");
    assert_eq!(again.exit_code, original.exit_code);
    assert_eq!(again.log_tail, original.log_tail);
    assert_eq!(again.usage, original.usage);

    let stats = executor.stats();
    assert_eq!(stats["launches"], 1);
    assert_eq!(stats["backend"], "rust");

    executor
        .close()
        .expect("close must succeed without residual groups");
}

#[test]
fn deadline_expiry_marks_handle_expired_and_kills_worker() {
    let executor = executor();
    let temp = tempfile::tempdir().expect("tempdir");
    let directory = attempt_directory(&temp, "expiry");
    let launch = request(
        "expiry",
        "agent_load",
        Operation::RuntimeLoad,
        json!({"seconds": 1, "memory_mib": 4}),
        // 0.4 s: the load generator is still spinning when the deadline fires.
        0.4,
        directory.clone(),
    );

    let handle = executor
        .launch(launch, ResourceLimits::default())
        .expect("launch runtime.load");
    if executor.poll(&handle).is_some() {
        panic!(
            "runtime.load finished before the deadline; worker log={:?}",
            log_text(&directory)
        );
    }

    let mut expired = false;
    for _ in 0..120 {
        if executor.expired(&handle) {
            expired = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(expired, "deadline timer must mark the handle expired");

    let exit_code = executor
        .wait(&handle, Duration::from_secs(10))
        .expect("killed worker must still be reaped");
    assert_ne!(exit_code, 0, "an expired attempt must not report success");

    let report = executor
        .cleanup(&handle)
        .expect("cleanup must reclaim an expired attempt");
    assert_ne!(
        report.exit_code, 0,
        "expired attempt keeps a non-zero exit code"
    );
    eprintln!(
        "[evidence] runtime.load id={} pid={} enforcement={} expired={} wait_exit={} \
         cleanup_exit={} log_bytes={}",
        handle.id,
        handle.pid,
        handle.enforcement,
        executor.expired(&handle),
        exit_code,
        report.exit_code,
        report.log_tail.len(),
    );

    executor.close().expect("close must succeed");
}

#[test]
fn project_test_runs_the_real_python_runner() {
    let Some(python) = python_executable() else {
        eprintln!("no python interpreter on PATH; skipping the real Python runner test");
        return;
    };
    // The delegated Python runner imports `aios`, which resolves
    // `AIOS_BACKEND`. The Rust test process has no `_aios_native` extension
    // installed, so the delegated interpreter must run with the Python backend
    // (the production facade passes "rust" once the wheel is installed).
    let executor = NativeExecutor::new(config(python, "python")).expect("native executor");
    let temp = tempfile::tempdir().expect("tempdir");

    // 1) project.test with the curated (intentionally buggy) pricing fixture.
    let directory = attempt_directory(&temp, "projecttest");
    let launch = request(
        "projecttest",
        "agent_project",
        Operation::ProjectTest,
        json!({"project": "pricing"}),
        30.0,
        directory.clone(),
    );
    let handle = executor
        .launch(launch, ResourceLimits::default())
        .expect("launch project.test");
    let exit_code = executor
        .wait(&handle, Duration::from_secs(60))
        .expect("python runner must finish");
    assert_eq!(
        exit_code,
        0,
        "python runner exit code; log={:?}",
        log_text(&directory)
    );
    let result = executor.read_result(&handle).expect("project.test result");
    assert_eq!(result["project"], "pricing");
    assert_eq!(result["public"]["total"], 3);
    assert_eq!(result["heldout"]["total"], 3);
    assert_eq!(
        result["success"], false,
        "the curated pricing fixture is intentionally buggy"
    );
    assert!(
        result["source_sha256"]
            .as_str()
            .is_some_and(|digest| digest.len() == 64),
        "engineering.run_check must return a sha256 digest"
    );
    let report = executor.cleanup(&handle).expect("cleanup project.test");
    assert_eq!(report.exit_code, 0);

    // 2) project.patch_check with the reference fix: the AST checker and both
    //    suites must accept it (success=true, failing_count=0).
    let directory = attempt_directory(&temp, "patchcheck");
    let launch = request(
        "patchcheck",
        "agent_project",
        Operation::ProjectPatchCheck,
        json!({"project": "pricing", "source": PRICING_REFERENCE_FIX}),
        30.0,
        directory.clone(),
    );
    let handle = executor
        .launch(launch, ResourceLimits::default())
        .expect("launch project.patch_check");
    let exit_code = executor
        .wait(&handle, Duration::from_secs(60))
        .expect("python runner must finish");
    assert_eq!(
        exit_code,
        0,
        "python runner exit code; log={:?}",
        log_text(&directory)
    );
    let result = executor.read_result(&handle).expect("patch_check result");
    assert_eq!(result["project"], "pricing");
    assert_eq!(result["success"], true, "reference fix must pass: {result}");
    assert_eq!(result["failing_count"], 0);
    assert_eq!(result["public"]["passed"], 3);
    assert_eq!(result["heldout"]["passed"], 3);
    let report = executor.cleanup(&handle).expect("cleanup patch_check");
    assert_eq!(report.exit_code, 0);

    executor.close().expect("close must succeed");
}

#[test]
fn trusted_delivery_archive_is_verified_before_reclamation() {
    use aios_worker::process_service::{
        ProcessService, ProcessServiceConfig, ProcessServiceError, WorkerTiming,
    };

    let Some(python) = python_executable() else {
        eprintln!("skipping delivery verification: Python not available");
        return;
    };
    let temp = tempfile::tempdir().expect("tempdir");
    let archive = temp.path().join("delivery.zip");
    let success = std::process::Command::new(&python)
        .args(["-I", "-S", "-c"])
        .arg(
            r#"
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as archive:
    archive.writestr("src/fixture.py", "def total(): return 42\n")
    archive.writestr("tests/test_public.py", "from fixture import total\nassert total() == 42\n")
"#,
        )
        .arg(&archive)
        .status()
        .expect("create archive fixture");
    assert!(success.success());

    let service = ProcessService::new(ProcessServiceConfig::new(
        temp.path().join("attempts"),
        config(python, "rust"),
    ))
    .expect("process service");
    assert!(matches!(
        service.run(
            "verify",
            Operation::ProjectZipVerify,
            &json!({}),
            None,
            10.0,
            None
        ),
        Err(ProcessServiceError::InvalidParameters(_))
    ));
    let reclaimed = std::sync::atomic::AtomicBool::new(false);
    let observe = |receipt: &aios_proto::Receipt| {
        reclaimed.store(receipt.reclaimed, std::sync::atomic::Ordering::Release);
    };
    let mut timing = WorkerTiming::default();
    let result = service
        .verify_project_zip_measured("verify", &archive, None, 10.0, Some(&observe), &mut timing)
        .expect("the staged archive's real tests pass");
    assert_eq!(result, json!({"zip_unpacked_test_passed": true}));
    assert!(
        timing.spawn_method.is_some(),
        "spawn method must be receipt-visible"
    );
    assert!(reclaimed.load(std::sync::atomic::Ordering::Acquire));
    assert!(
        archive.is_file(),
        "the trusted input archive remains caller owned"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn audited_zip_sandbox_denies_host_files_and_tcp() {
    use std::net::{TcpListener, TcpStream};

    use aios_worker::process_service::{ProcessService, ProcessServiceConfig};
    use aios_worker::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV;

    let Some(root) = std::env::var_os("AIOS_TEST_ZIP_SANDBOX_CGROUP_ROOT") else {
        return;
    };
    assert_eq!(
        std::env::var(ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref(),
        Ok("1"),
        "the target sandbox probe requires explicit opt-in",
    );
    let python = python_executable().expect("trusted Python for sandbox probe");
    let temp = tempfile::tempdir().expect("probe fixture directory");
    let archive = temp.path().join("probe.zip");
    let host_read = temp.path().join("host-read.txt");
    let host_write = temp.path().join("host-write.txt");
    std::fs::write(&host_read, b"host-only marker").expect("host read marker");
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("host TCP control");
    let address = listener.local_addr().expect("host TCP address");
    let control = TcpStream::connect(address).expect("reachable host TCP control before isolation");
    let _ = listener.accept().expect("host accepts positive control");
    drop(control);
    listener
        .set_nonblocking(true)
        .expect("nonblocking host TCP control");

    let status = std::process::Command::new(&python)
        .args(["-I", "-S", "-c"])
        .arg(
            r#"
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as archive:
    archive.writestr("src/fixture.py", "def total(): return 42\n")
    archive.writestr("tests/test_public.py", f"""
import errno
from pathlib import Path
import socket
from fixture import total

def must_fail(operation, allowed_errors):
    try:
        operation()
    except OSError as error:
        assert error.errno in allowed_errors, (operation, error)
    else:
        raise AssertionError(f"unexpected access outside sandbox: {{operation}}")

def host_connect():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as stream:
        stream.settimeout(1)
        stream.connect(("127.0.0.1", {int(sys.argv[4])}))

def host_bind():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as stream:
        stream.bind(("127.0.0.1", 0))

assert total() == 42
Path("workspace-write.txt").write_text("allowed", encoding="utf-8")
must_fail(lambda: Path({sys.argv[2]!r}).read_bytes(),
          {{errno.ENOENT, errno.EACCES, errno.EPERM}})
must_fail(lambda: Path({sys.argv[3]!r}).write_text("blocked", encoding="utf-8"),
          {{errno.ENOENT, errno.EROFS, errno.EACCES, errno.EPERM}})
must_fail(host_connect, {{errno.EACCES, errno.EPERM, errno.ENETUNREACH, errno.ECONNREFUSED}})
must_fail(host_bind, {{errno.EACCES, errno.EPERM, errno.EADDRNOTAVAIL}})
""")
"#,
        )
        .arg(&archive)
        .arg(&host_read)
        .arg(&host_write)
        .arg(address.port().to_string())
        .status()
        .expect("create controlled ZIP probe");
    assert!(status.success());

    let mut executor = config(python, "rust");
    executor.cgroup_root = Some(PathBuf::from(root));
    let service = ProcessService::new(ProcessServiceConfig::new(
        temp.path().join("attempts"),
        executor,
    ))
    .expect("strict cgroup ZIP service");
    let reclaimed = std::sync::atomic::AtomicBool::new(false);
    let observe = |receipt: &aios_proto::Receipt| {
        assert_eq!(receipt.enforcement, "cgroup_v2");
        reclaimed.store(receipt.reclaimed, std::sync::atomic::Ordering::Release);
    };
    let result = service
        .verify_project_zip("namespace-probe", &archive, None, 15.0, Some(&observe))
        .expect("legitimate ZIP verification and in-sandbox negative probes passed");
    assert_eq!(result["zip_unpacked_test_passed"], true);
    assert!(reclaimed.load(std::sync::atomic::Ordering::Acquire));
    let report = &result["sandbox"];
    assert_eq!(report["landlock_enforced"], false);
    assert!(report["landlock_abi"].is_null());
    assert_eq!(report["no_new_privs_applied"], true);
    assert_eq!(report["rlimits_applied"], true);
    assert!(report["landlock_degradation"]
        .as_str()
        .is_some_and(|reason| reason.starts_with("ENOSYS: enforced audited")));
    let namespaces = report["namespaces_applied"].as_array().expect("namespaces");
    for name in ["mount", "network", "pivot_root_ro"] {
        assert!(namespaces.iter().any(|applied| applied == name), "{name}");
    }
    assert_eq!(
        std::fs::read(&host_read).expect("host marker"),
        b"host-only marker"
    );
    assert!(!host_write.exists());
    assert_eq!(
        listener
            .accept()
            .expect_err("no connections may reach the host listener")
            .kind(),
        std::io::ErrorKind::WouldBlock,
    );
    service
        .close()
        .expect("no orphan cgroups after ZIP verification");
    println!(
        "AIOS_ZIP_SANDBOX_PROBE {}",
        json!({
            "sandbox": report,
            "zip_unpacked_test_passed": true,
            "isolated_filesystem_and_tcp_probes_passed": true,
            "worker_reclaimed": true,
        })
    );
}

#[test]
fn default_executor_config_keeps_oneshot_zygote_disabled() {
    assert!(config(python_or_placeholder(), "rust")
        .oneshot_zygote
        .is_none());
}

#[test]
fn default_launch_uses_cold_path_without_starting_a_zygote() {
    let executor = executor();
    #[cfg(target_os = "linux")]
    assert!(executor.oneshot_zygote_pid().is_none());
    let temp = tempfile::tempdir().expect("tempdir");
    let directory = attempt_directory(&temp, "default-cold");
    let handle = executor
        .launch(
            request(
                "default-cold",
                "agent_default",
                Operation::MathCalculate,
                json!({"expression": "2+2"}),
                10.0,
                directory,
            ),
            ResourceLimits::default(),
        )
        .expect("default cold launch");
    assert_ne!(
        handle.spawn_method(),
        aios_cgroup::SpawnMethod::ZygoteOneShot
    );
    assert_eq!(executor.wait(&handle, Duration::from_secs(30)).unwrap(), 0);
    assert_eq!(executor.read_result(&handle).unwrap(), json!({"result": 4}));
    executor.cleanup(&handle).expect("default cold cleanup");
}
