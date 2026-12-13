//! Verify the real ZIP operation, including the isolated grandchild. This is
//! separate from the existing cold-only acceptance probe and its output.

#![cfg(target_os = "linux")]

use aios_worker::oneshot::OneShotZygoteConfig;
use aios_worker::process_service::WorkerTiming;
use aios_worker::{
    ExecutorConfig, ExecutorError, ProcessService, ProcessServiceConfig, ProcessServiceError,
    ZIP_ALLOW_LANDLOCK_ENOSYS_ENV,
};
use serde_json::{json, Value};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const REJECT: [&str; 11] = [
    "traversal",
    "absolute",
    "symlink",
    "entries",
    "expanded",
    "missing",
    "failed",
    "exception",
    "empty",
    "duplicate",
    "timeout",
];

// Build fixtures outside the template. Structural negative cases include the
// same passing public test whenever the archive structure allows it.
const FIXTURES: &str = r#"
from pathlib import Path
import stat, sys, zipfile

root = Path(sys.argv[1])
public = f'''
import errno, gc, os, socket, sys
from pathlib import Path
from fixture import total
assert total() == 42
assert sys.flags.isolated and sys.flags.no_site and sys.flags.dont_write_bytecode
assert sys.flags.utf8_mode
assert gc.isenabled()
assert "AIOS_NN_TEMPLATE_COW" not in os.environ
for fd in range(3, 64):
    try:
        os.fstat(fd)
    except OSError as error:
        assert error.errno == errno.EBADF
    else:
        raise AssertionError("unexpected verifier file descriptor")
assert (os.getpid(), os.getppid()) == (1, 0)
assert not hasattr(sys, "_zip_probe")
sys._zip_probe = True
assert not Path("/proc").exists()
assert not (Path.cwd().parent / ".payload.json").exists()
Path("workspace").write_text("permitted")

def denied(operation, *errors):
    try:
        operation()
    except OSError as error:
        assert error.errno in errors
    else:
        raise AssertionError("unexpected access outside sandbox")

def tcp(connect):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as stream:
        stream.settimeout(1)
        if connect:
            stream.connect(("127.0.0.1", {int(sys.argv[2])}))
        else:
            stream.bind(("127.0.0.1", 0))

denied(lambda: os.kill({int(sys.argv[3])}, 0), errno.ESRCH)
denied(lambda: Path({str(root / "host-read")!r}).read_bytes(),
       errno.ENOENT, errno.EPERM, errno.EACCES)
denied(lambda: Path({str(root / "host-write")!r}).write_bytes(b"x"),
       errno.ENOENT, errno.EROFS, errno.EPERM, errno.EACCES)
denied(lambda: tcp(True), errno.EACCES, errno.EPERM, errno.ENETUNREACH, errno.ECONNREFUSED)
denied(lambda: tcp(False), errno.EACCES, errno.EPERM, errno.EADDRNOTAVAIL)
'''
for case in sys.argv[4:]:
    with zipfile.ZipFile(root / case, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        if case == "empty":
            continue
        archive.writestr("src/fixture.py", "def total(): return 42\n")
        if case == "missing":
            continue
        code = {
            "failed": "raise SystemExit(1)",
            "exception": "raise RuntimeError('expected rejection')",
            "timeout": "import time; time.sleep(20)",
        }.get(case, public)
        archive.writestr("tests/test_public.py", code)
        if case == "traversal":
            archive.writestr("../bad", "bad")
        elif case == "absolute":
            archive.writestr("/bad", "bad")
        elif case == "symlink":
            link = zipfile.ZipInfo("link")
            link.create_system = 3
            link.external_attr = (stat.S_IFLNK | 0o777) << 16
            archive.writestr(link, "src/fixture.py")
        elif case == "entries":
            for index in range(1023):
                archive.writestr(str(index), "")
        elif case == "expanded":
            with archive.open("large", "w") as large:
                block = bytes(65536)
                for _ in range(1024):
                    large.write(block)
                large.write(b"x")
        elif case == "duplicate":
            archive.writestr("duplicate", "")
            archive.writestr("duplicate", "")
"#;

fn attempt(
    service: &ProcessService,
    root: &Path,
    case: &str,
    hot: bool,
) -> Result<Value, ProcessServiceError> {
    let reclaimed = AtomicBool::new(false);
    let observe = |receipt: &aios_proto::Receipt| {
        assert_eq!(receipt.enforcement, "cgroup_v2");
        reclaimed.store(receipt.reclaimed, Ordering::Release);
    };
    let mut timing = WorkerTiming::default();
    let result = service.verify_project_zip_measured(
        "zip-probe",
        &root.join(case),
        None,
        if case == "timeout" { 0.5 } else { 15.0 },
        Some(&observe),
        &mut timing,
    );
    assert!(
        reclaimed.load(Ordering::Acquire),
        "{case}, hot={hot}, {result:?}"
    );
    assert!(root.join(case).is_file(), "the source remains caller-owned");
    if hot {
        assert_eq!(
            timing.spawn_method.as_deref(),
            Some("ZygoteOneShot"),
            "{case}"
        );
    } else {
        assert!(matches!(
            timing.spawn_method.as_deref(),
            Some("CloneInto" | "ProcsWrite")
        ));
    }
    result
}

fn assert_isolated(value: &Value, hot: bool) {
    assert_eq!(value["zip_unpacked_test_passed"], true);
    let cow = std::env::var("AIOS_NN_TEMPLATE_COW").ok().filter(|_| hot);
    assert_eq!(
        value.get("template_cow"),
        cow.as_ref().map(|v| json!(v)).as_ref()
    );
    let report = &value["sandbox"];
    assert_eq!(report["no_new_privs_applied"], true);
    assert_eq!(report["rlimits_applied"], true);
    assert_eq!(report["landlock_enforced"], false);
    assert!(report["landlock_abi"].is_null());
    assert!(report["landlock_degradation"]
        .as_str()
        .is_some_and(|reason| reason.starts_with("ENOSYS: enforced audited")));
    let applied = report["namespaces_applied"].as_array().expect("namespaces");
    for name in ["mount", "network", "pivot_root_ro", "pid_children", "ipc"] {
        assert!(applied.iter().any(|item| item == name), "{name}");
    }
    if !nix::unistd::geteuid().is_root() {
        assert!(applied.iter().any(|item| item == "user"));
    }
    if hot {
        assert_eq!(value["executor"], json!({"pid": 1, "ppid": 0}));
        assert_eq!(value["memory_scope"], "post_fork");
    } else {
        assert!(value.get("executor").is_none());
    }
}

#[test]
fn zip_preload_rechecks_files_network_pid_and_failure_matrix() {
    let (Some(cgroup_root), Ok(paths), Ok("1")) = (
        std::env::var_os("AIOS_TEST_CGROUP_ROOT"),
        std::env::var("AIOS_TEST_PYTHON_ZYGOTE"),
        std::env::var(ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref(),
    ) else {
        assert!(
            std::env::var_os("AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED").is_none(),
            "formal ZIP test requires a delegated cgroup, CPython paths and namespace opt-in"
        );
        eprintln!("skipped: no delegated ZIP namespace test configuration");
        return;
    };
    let mut paths = paths.splitn(3, ',').map(PathBuf::from);
    let library = paths.next().expect("library");
    let executable = paths.next().expect("executable");
    let project = paths.next().expect("project");
    let temp = tempfile::tempdir().expect("controlled ZIP fixture directory");
    let root = temp.path();
    std::fs::write(root.join("host-read"), b"host-only").expect("host marker");
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("host listener");
    let address = listener.local_addr().expect("listener address");
    let control = TcpStream::connect(address).expect("host TCP positive control");
    drop(listener.accept().expect("host accepts positive control"));
    drop(control);
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let status = std::process::Command::new(&executable)
        .args(["-I", "-S", "-c", FIXTURES])
        .arg(root)
        .arg(address.port().to_string())
        .arg(std::process::id().to_string())
        .arg("good")
        .args(REJECT)
        .status()
        .expect("create ZIP fixtures");
    assert!(status.success());
    for hot in [false, true] {
        let service = ProcessService::new(ProcessServiceConfig::new(
            root.join(if hot { "warm" } else { "cold" }),
            ExecutorConfig {
                cgroup_root: Some(PathBuf::from(&cgroup_root)),
                python: executable.clone(),
                project_root: project.clone(),
                worker_binary: PathBuf::from(env!("CARGO_BIN_EXE_aios-worker")),
                backend: "rust".into(),
                env_path: std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
                oneshot_zygote: hot.then(|| OneShotZygoteConfig {
                    library: library.clone(),
                    executable: executable.clone(),
                    project: project.clone(),
                    zip: true,
                    judge: false,
                }),
            },
        ))
        .expect("strict ZIP process service");
        let valid = attempt(&service, root, "good", hot).expect("valid ZIP and isolation probes");
        assert_isolated(&valid, hot);
        for case in REJECT {
            let outcome = attempt(&service, root, case, hot);
            if case == "timeout" {
                assert!(
                    matches!(outcome, Err(ProcessServiceError::DeadlineExceeded)),
                    "{case}, hot={hot}, {outcome:?}"
                );
            } else {
                assert!(
                    matches!(
                        outcome,
                        Err(ProcessServiceError::Executor(ExecutorError::WorkerFailure(
                            _
                        )))
                    ),
                    "{case}, hot={hot}, {outcome:?}"
                );
            }
            let control = attempt(&service, root, "good", hot)
                .unwrap_or_else(|error| panic!("control after {case}, hot={hot}: {error}"));
            assert_isolated(&control, hot);
        }
        service.close().expect("no orphan cgroups");
        assert_eq!(
            std::fs::read(root.join("host-read")).expect("host marker"),
            b"host-only"
        );
        assert!(!root.join("host-write").exists());
        assert_eq!(
            listener.accept().expect_err("no TCP access").kind(),
            std::io::ErrorKind::WouldBlock
        );
        println!(
            "AIOS_ZIP_MATRIX hot={hot} rejected={} valid={valid}",
            REJECT.len()
        );
    }
    // Reuse the full cold/hot failure matrix with fresh, process-local settings.
    if std::env::var_os("AIOS_NN_TEMPLATE_COW").is_none() {
        for mode in ["freeze", "prepare", "both"] {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--test-threads=1", "--nocapture"])
                .env("AIOS_NN_TEMPLATE_COW", mode)
                .env("AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED", "1")
                .status()
                .expect("delegated ZIP comparison");
            assert!(status.success(), "ZIP comparison failed for {mode}");
        }
    }
}
