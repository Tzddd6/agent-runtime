use aios_worker::supervisor::{SupervisorConfig, WorkerSupervisor};
use serde_json::json;
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

#[test]
fn named_residents_are_private_bounded_and_reclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let mut supervisor = WorkerSupervisor::new(
        SupervisorConfig::new(dir.path()).with_worker_binary(env!("CARGO_BIN_EXE_aios-worker")),
    )
    .unwrap();
    let enabled =
        !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|s| s.trim() == "A5"));
    if enabled {
        assert!(supervisor.prewarm_agents(&["too-many"; 33]).is_err());
        assert!(supervisor.prewarm_agents(&["one", ""]).is_err());
        assert_eq!(supervisor.snapshot(), json!({}));
    }
    let agents = ["agent-1", "agent-2", "agent-3", "agent-4"];
    let start = Instant::now();
    let added = supervisor.prewarm_agents(&agents).unwrap();
    let warmup = start.elapsed();
    assert_eq!(added, if enabled { 4 } else { 0 });
    assert_eq!(supervisor.prewarm_agents(&agents).unwrap(), 0);
    let started = Instant::now();
    let mut pids = HashSet::new();
    for agent in &agents {
        let result = supervisor
            .execute(
                agent,
                "math.calculate",
                &json!({"expression":"6*7"}),
                Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(result["result"], 42);
        let worker = supervisor.ensure_worker(agent).unwrap();
        assert!(pids.insert(worker.pid().unwrap()));
    }
    let work = started.elapsed();
    supervisor.shutdown();
    assert_eq!(supervisor.snapshot(), json!({}));
    #[cfg(target_os = "linux")]
    for pid in &pids {
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }
    println!(
        "{}",
        json!({"prewarm":enabled,"workers":pids.len(),"warmup_us":warmup.as_micros(),"first_work_us":work.as_micros(),"total_us":(warmup+work).as_micros()})
    );
}
