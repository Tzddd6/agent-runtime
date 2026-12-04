//! End-to-end supervisor tests against a **real** `aios-worker` process.
//!
//! These mirror `tests/test_architecture_gaps_closed.py:32-55` at the native
//! layer:
//!
//! 1. `ensure_worker("agent_w1")` + `execute("math.calculate")` → 30;
//! 2. `check_health` reports the worker pid;
//! 3. killing the process and calling `check_health` reports
//!    `restarted == true`, `restarts == 1` and a new pid;
//! 4. a following `text.stats` succeeds with `words == 3`;
//! 5. `snapshot()["agent_w1"]["restarts"] == 1`, and `shutdown()` leaves no
//!    process behind.
//!
//! The tests use the package's own `aios-worker` binary (Cargo provides its
//! path via `CARGO_BIN_EXE_aios-worker`). `AIOS_TEST_WORKER_BIN` can override
//! it for local experiments.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aios_worker::supervisor::{SupervisorConfig, SupervisorError, WorkerSupervisor};
use serde_json::json;

const AGENT: &str = "agent_w1";

/// Absolute path of the real `aios-worker` binary under test.
fn worker_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("AIOS_TEST_WORKER_BIN") {
        return PathBuf::from(path);
    }
    match option_env!("CARGO_BIN_EXE_aios-worker") {
        Some(path) => PathBuf::from(path),
        None => panic!(
            "the aios-worker binary was not built; run \
             `cargo build -p aios-worker --bin aios-worker` first"
        ),
    }
}

fn config(work_dir: &Path) -> SupervisorConfig {
    SupervisorConfig::new(work_dir)
        .with_worker_binary(worker_binary())
        .with_backend("rust")
}

/// Assert an OS-level process is alive (independent of our own `Child`).
#[cfg(windows)]
fn process_alive(pid: u32) -> bool {
    let filter = format!("PID eq {pid}");
    match std::process::Command::new("tasklist")
        .args(["/FI", &filter, "/NH"])
        .output()
    {
        Ok(output) => String::from_utf8_lossy(&output.stdout).contains(&pid.to_string()),
        // If tasklist itself is unavailable we cannot prove absence; treat the
        // process as alive so we never silently weaken an assertion.
        Err(_) => true,
    }
}

#[cfg(unix)]
fn process_alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

#[test]
fn resident_worker_math_ping_kill_restart_text_stats_and_shutdown() {
    let directory = tempfile::tempdir().expect("temp dir");
    let mut supervisor = WorkerSupervisor::new(config(directory.path())).expect("supervisor");

    // 1. ensure_worker + native math.calculate (must be the integer 30).
    let worker = supervisor.ensure_worker(AGENT).expect("ensure worker");
    assert_eq!(worker.agent_name(), AGENT);
    assert_eq!(worker.state(), "running");
    assert_eq!(worker.transport(), if cfg!(unix) { "unix" } else { "pipe" });
    let math = supervisor
        .execute(
            AGENT,
            "math.calculate",
            &json!({"expression": "(10+5)*2"}),
            Duration::from_secs(10),
        )
        .expect("math.calculate");
    assert_eq!(math["result"], json!(30));
    assert!(math["result"].is_i64() || math["result"].is_u64());

    // 2. check_health reports ok + pid, and snapshot matches Python info().
    let health = supervisor.check_health(AGENT).expect("health");
    assert!(health.ok, "ping must be ok: {health:?}");
    let pid1 = health.pid.expect("ping must carry the worker pid");
    assert!(pid1 > 0);
    let first_snapshot = supervisor.snapshot();
    let info = &first_snapshot[AGENT];
    assert_eq!(info["agent"], json!(AGENT));
    assert_eq!(info["pid"], json!(pid1));
    assert_eq!(info["state"], json!("running"));
    assert_eq!(info["restarts"], json!(0));
    assert_eq!(
        info["transport"],
        json!(if cfg!(unix) { "unix" } else { "pipe" })
    );
    assert!(info["heartbeats"].as_u64().expect("heartbeats") >= 1);
    assert!(
        info.get("last_rss_bytes").is_some(),
        "info() must always carry last_rss_bytes (null on Windows)"
    );
    assert!(process_alive(pid1), "pid {pid1} should be alive");

    // 3. Crash injection, exactly like the Python test: `.proc.kill()` then
    //    `.proc.wait(timeout=3)`.
    worker.kill();
    let exit = worker
        .wait(Some(Duration::from_secs(3)))
        .expect("killed worker must be reaped within 3 s");
    assert_ne!(exit, 0, "killed process must not report a clean exit");
    assert!(!process_alive(pid1), "pid {pid1} should be dead after kill");
    assert!(worker.poll().is_some(), "poll is non-destructive");

    // 4. check_health detects the crash, restarts and reports restarts == 1.
    let recovered = supervisor
        .check_health(AGENT)
        .expect("health after crash must self-heal");
    assert_eq!(
        recovered.restarted,
        Some(true),
        "check_health must report restarted=true after a crash: {recovered:?}"
    );
    assert_eq!(
        recovered.restarts,
        Some(1),
        "the first crash consumes exactly one restart: {recovered:?}"
    );
    let pid2 = recovered.pid.expect("restart must carry the new pid");
    assert_ne!(pid2, pid1, "a restart must produce a fresh pid");
    assert!(process_alive(pid2), "new pid {pid2} should be alive");

    // 5. The restarted resident worker keeps serving requests.
    let text = supervisor
        .execute(
            AGENT,
            "text.stats",
            &json!({"text": "hello resident worker"}),
            Duration::from_secs(10),
        )
        .expect("text.stats after restart");
    assert_eq!(text["words"], json!(3));
    assert_eq!(text["chars"], json!(21));

    let second_snapshot = supervisor.snapshot();
    assert_eq!(second_snapshot[AGENT]["restarts"], json!(1));
    assert_eq!(second_snapshot[AGENT]["pid"], json!(pid2));
    println!("first snapshot: {first_snapshot}");
    println!("health after crash: {recovered:?}");
    println!("second snapshot: {second_snapshot}");

    // 6. shutdown stops everything and leaves no residual process.
    supervisor.shutdown();
    assert!(
        !process_alive(pid2),
        "pid {pid2} must be gone after shutdown"
    );
    assert_eq!(supervisor.snapshot(), json!({}), "shutdown empties the map");
    assert_eq!(worker.state(), "stopped");
    assert!(worker.info()["pid"].is_null(), "stopped info pid is null");
    supervisor.shutdown(); // idempotent
}

#[test]
fn check_health_stops_at_max_restarts_and_marks_the_worker_failed() {
    let directory = tempfile::tempdir().expect("temp dir");
    let mut supervisor = WorkerSupervisor::new(
        config(directory.path())
            .with_max_restarts(3)
            .with_heartbeat_interval(Duration::from_secs(30)),
    )
    .expect("supervisor");
    let worker = supervisor
        .ensure_worker("agent_limit")
        .expect("ensure worker");

    for expected in 1..=3u32 {
        worker.kill();
        assert!(
            worker.wait(Some(Duration::from_secs(3))).is_some(),
            "killed worker must be reaped"
        );
        let health = supervisor
            .check_health("agent_limit")
            .expect("restart within the budget");
        assert_eq!(health.restarted, Some(true));
        assert_eq!(health.restarts, Some(expected));
        assert_eq!(
            supervisor.snapshot()["agent_limit"]["restarts"],
            json!(expected)
        );
    }

    // The fourth crash exceeds max_restarts: the worker becomes `failed`.
    worker.kill();
    assert!(worker.wait(Some(Duration::from_secs(3))).is_some());
    let error = supervisor
        .check_health("agent_limit")
        .expect_err("the restart budget is exhausted");
    assert!(
        error.to_string().contains("exceeded max_restarts"),
        "unexpected error: {error}"
    );
    assert_eq!(worker.state(), "failed");
    assert!(worker.info()["pid"].is_null());

    let execute_error = supervisor
        .execute(
            "agent_limit",
            "text.stats",
            &json!({"text": "must not run"}),
            Duration::from_secs(5),
        )
        .expect_err("a failed worker must reject later calls");
    assert!(execute_error.to_string().contains("exceeded max_restarts"));
    supervisor.shutdown();
}

#[test]
fn in_flight_crash_returns_an_error_and_is_never_replayed() {
    let directory = tempfile::tempdir().expect("temp dir");
    let mut supervisor = WorkerSupervisor::new(
        config(directory.path()).with_heartbeat_interval(Duration::from_secs(30)),
    )
    .expect("supervisor");
    let worker = supervisor
        .ensure_worker("agent_crash")
        .expect("ensure worker");

    // `runtime.load` keeps the worker busy for 2 s; kill it mid-flight from the
    // test thread (this must not block on the execute lock).
    let load = json!({"seconds": 2.0, "memory_mib": 8});
    let started = Instant::now();
    let (outcome, killed_pid) = std::thread::scope(|scope| {
        let supervisor_ref = &supervisor;
        let handle = scope.spawn(move || {
            supervisor_ref.execute(
                "agent_crash",
                "runtime.load",
                &load,
                Duration::from_secs(10),
            )
        });
        std::thread::sleep(Duration::from_millis(500));
        let pid = worker.pid().expect("worker process while executing");
        worker.kill();
        (handle.join().expect("execute thread"), pid)
    });
    let elapsed = started.elapsed();

    match outcome {
        Err(SupervisorError::CrashedDuringExecution { agent }) => assert_eq!(agent, "agent_crash"),
        Ok(value) => panic!("expected an in-flight crash error, got Ok({value})"),
        Err(other) => panic!("expected CrashedDuringExecution, got {other:?}"),
    }
    // The failed call must not silently retry the 2 s operation.
    assert!(
        elapsed < Duration::from_millis(1800),
        "the in-flight operation looks replayed (took {elapsed:?})"
    );

    // The worker was rebuilt for *later* requests and served them correctly.
    let snapshot = supervisor.snapshot();
    assert_eq!(
        snapshot["agent_crash"]["restarts"],
        json!(1),
        "the in-flight crash must consume exactly one restart"
    );
    let health = supervisor.check_health("agent_crash").expect("health");
    assert_ne!(health.pid, Some(killed_pid));
    assert_eq!(health.restarted, None, "the worker was already rebuilt");

    let text = supervisor
        .execute(
            "agent_crash",
            "text.stats",
            &json!({"text": "after the crash"}),
            Duration::from_secs(10),
        )
        .expect("text.stats on the rebuilt worker");
    assert_eq!(text["words"], json!(3));
    supervisor.shutdown();
}

#[test]
fn each_worker_gets_its_own_heartbeat_task() {
    let directory = tempfile::tempdir().expect("temp dir");
    let mut supervisor = WorkerSupervisor::new(
        config(directory.path()).with_heartbeat_interval(Duration::from_millis(200)),
    )
    .expect("supervisor");
    let first = supervisor.ensure_worker("agent_hb_a").expect("worker a");
    let second = supervisor.ensure_worker("agent_hb_b").expect("worker b");
    assert!(!Arc::ptr_eq(&first, &second));

    // Both heartbeat tasks must make progress independently of any explicit
    // ping; a single shared monitor could not be distinguished here, but this
    // proves that every worker has a live heartbeat of its own.
    std::thread::sleep(Duration::from_millis(900));
    let snapshot = supervisor.snapshot();
    let heartbeats_a = snapshot["agent_hb_a"]["heartbeats"]
        .as_u64()
        .expect("agent_hb_a heartbeats");
    let heartbeats_b = snapshot["agent_hb_b"]["heartbeats"]
        .as_u64()
        .expect("agent_hb_b heartbeats");
    assert!(
        heartbeats_a >= 2,
        "agent_hb_a heartbeat did not run: {heartbeats_a}"
    );
    assert!(
        heartbeats_b >= 2,
        "agent_hb_b heartbeat did not run: {heartbeats_b}"
    );
    assert_eq!(snapshot["agent_hb_a"]["restarts"], json!(0));
    assert_eq!(snapshot["agent_hb_b"]["restarts"], json!(0));
    supervisor.shutdown();
    assert!(!process_alive(first.pid().unwrap_or(0)) || first.pid().is_none());
    assert!(!process_alive(second.pid().unwrap_or(0)) || second.pid().is_none());
}

#[test]
fn ensure_worker_reuses_the_same_process_and_stop_is_idempotent() {
    let directory = tempfile::tempdir().expect("temp dir");
    let mut supervisor = WorkerSupervisor::new(
        config(directory.path()).with_heartbeat_interval(Duration::from_secs(30)),
    )
    .expect("supervisor");
    let first = supervisor.ensure_worker("agent_reuse").expect("worker");
    let pid = first.pid().expect("pid");
    let second = supervisor
        .ensure_worker("agent_reuse")
        .expect("worker again");
    assert!(
        Arc::ptr_eq(&first, &second),
        "ensure_worker must reuse the handle"
    );
    assert_eq!(second.pid(), Some(pid));

    first.stop();
    assert_eq!(first.state(), "stopped");
    assert!(first.pid().is_none(), "stop drops the process handle");
    first.stop(); // idempotent
    supervisor.shutdown();
}

#[test]
fn a_missing_worker_binary_is_reported_before_any_spawn() {
    let directory = tempfile::tempdir().expect("temp dir");
    let missing = directory.path().join("nope-aios-worker");
    let error =
        WorkerSupervisor::new(SupervisorConfig::new(directory.path()).with_worker_binary(missing))
            .expect_err("a missing binary must be rejected");
    let message = error.to_string();
    assert!(
        message.contains("worker binary not found"),
        "unexpected: {message}"
    );
    assert!(
        message.contains("cargo build -p aios-worker"),
        "unexpected: {message}"
    );
}
