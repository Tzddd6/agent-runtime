use aios_scheduler::drf::DRFAdmissionController;
use aios_workflow::dag::DagNodeSpec;
use aios_workflow::engine::{NativeWorkflowEngine, TaskFuture, WorkflowRunOptions};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::Notify;

fn engine(dir: &std::path::Path) -> NativeWorkflowEngine {
    NativeWorkflowEngine::new(
        DRFAdmissionController::default(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.to_owned()),
    )
    .unwrap()
}

#[tokio::test]
async fn committed_wave_is_durable_before_join_and_null_survives_replay() {
    let dir = tempfile::tempdir().unwrap();
    let worker = engine(dir.path());
    let store = worker.checkpoint_store().clone();
    let mut join = DagNodeSpec::new("join");
    join.depends_on = vec!["a".into(), "b".into(), "c".into()];
    let check = store.clone();
    let exec = Arc::new(
        move |task: DagNodeSpec, upstream: BTreeMap<String, Value>, _: u32| -> TaskFuture {
            let check = check.clone();
            Box::pin(async move {
                if task.id == "join" {
                    let saved = check.load_checkpoint("wave")?.unwrap();
                    for id in ["a", "b", "c"] {
                        assert_eq!(saved.states[id], "succeeded");
                        assert_eq!(saved.results[id], Value::Null);
                        assert_eq!(upstream[id], Value::Null);
                    }
                }
                Ok(Value::Null)
            })
        },
    );
    let report = worker
        .run_workflow(
            "wave",
            vec![
                DagNodeSpec::new("a"),
                DagNodeSpec::new("b"),
                DagNodeSpec::new("c"),
                join,
            ],
            Default::default(),
            exec,
        )
        .await
        .unwrap();
    assert!(report.states.values().all(|s| s == "succeeded"));
    let stats = store.group_commit_stats();
    assert_eq!(stats.records_committed, 8);
    let disabled =
        std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|id| id.trim() == "A4"));
    assert_eq!(stats.fsync_calls, if disabled { 6 } else { 4 });
}

#[tokio::test]
async fn independent_engine_cannot_replay_active_identity_and_orphan_effect_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let worker = engine(dir.path());
    let second = engine(dir.path());
    let mut dependent = DagNodeSpec::new("after");
    dependent.depends_on.push("effect".into());
    let tasks = vec![
        DagNodeSpec::new("effect"),
        dependent,
        DagNodeSpec::new("healthy"),
    ];
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let task = {
        let calls = calls.clone();
        let entered = entered.clone();
        let tasks = tasks.clone();
        tokio::spawn(async move {
            let exec = Arc::new(
                move |task: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
                    let calls = calls.clone();
                    let entered = entered.clone();
                    Box::pin(async move {
                        assert_eq!(task.id, "effect");
                        calls.fetch_add(1, Ordering::SeqCst);
                        entered.notify_one();
                        std::future::pending().await
                    })
                },
            );
            worker
                .run_workflow(
                    "resume",
                    tasks,
                    WorkflowRunOptions {
                        max_workers: 1,
                        ..Default::default()
                    },
                    exec,
                )
                .await
        })
    };
    entered.notified().await;
    let exec = Arc::new(
        move |task: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
            Box::pin(async move {
                assert_eq!(task.id, "healthy");
                Ok(json!("verified"))
            })
        },
    );
    let opts = WorkflowRunOptions {
        resume: true,
        ..Default::default()
    };
    if !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|id| id.trim() == "A6")) {
        let err = second
            .run_workflow("resume", tasks.clone(), opts.clone(), exec.clone())
            .await
            .unwrap_err();
        assert_eq!(err, "Workflow is already running");
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let report = second
        .run_workflow("resume", tasks, opts, exec)
        .await
        .unwrap();
    assert_eq!(report.states["effect"], "failed");
    assert_eq!(report.states["after"], "isolated_skipped");
    assert_eq!(report.states["healthy"], "succeeded");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_terminal_commit_never_releases_descendants_or_publishes_success() {
    let dir = tempfile::tempdir().unwrap();
    let worker = engine(dir.path());
    let mut leaf = DagNodeSpec::new("downstream");
    leaf.depends_on.push("effect".into());
    let calls = Arc::new(AtomicUsize::new(0));
    let executed = calls.clone();
    let parent = dir.path().to_owned();
    let exec = Arc::new(
        move |task: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
            let executed = executed.clone();
            let parent = parent.clone();
            Box::pin(async move {
                executed.fetch_add(1, Ordering::SeqCst);
                assert_eq!(task.id, "effect");
                // Replace just this temporary test WAL with a directory after the
                // execution intent was committed, simulating a failed append.
                let wal = parent.join("iofailure_checkpoint.wal");
                std::fs::rename(&wal, parent.join("durable-prefix.wal")).unwrap();
                std::fs::create_dir(wal).unwrap();
                Ok(json!({"external":"done"}))
            })
        },
    );
    let result = worker
        .run_workflow(
            "iofailure",
            vec![DagNodeSpec::new("effect"), leaf],
            Default::default(),
            exec,
        )
        .await;
    assert!(result.unwrap_err().contains("checkpoint WAL"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(worker
        .graph("iofailure")
        .unwrap()
        .nodes
        .iter()
        .all(|node| node.state == aios_workflow::dag::TaskState::Interrupted));
    let wal = dir.path().join("iofailure_checkpoint.wal");
    std::fs::remove_dir(&wal).unwrap();
    std::fs::rename(dir.path().join("durable-prefix.wal"), wal).unwrap();
    let saved = worker
        .checkpoint_store()
        .load_checkpoint("iofailure")
        .unwrap()
        .unwrap();
    assert_eq!(saved.states["effect"], "running");
    assert!(!saved.states.contains_key("downstream"));
}

#[test]
fn reject_snapshot_or_journal_from_another_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let worker = engine(dir.path());
    let store = worker.checkpoint_store();
    store.begin_new_run("source", "sig").unwrap();
    std::fs::copy(
        dir.path().join("source_checkpoint.wal"),
        dir.path().join("other_checkpoint.wal"),
    )
    .unwrap();
    assert!(store
        .load_checkpoint("other")
        .unwrap_err()
        .contains("workflow mismatch"));
    let snapshot = aios_workflow::checkpoint::CheckpointSnapshot::new("source", Some("sig".into()));
    std::fs::write(
        dir.path().join("dest_checkpoint.json"),
        serde_json::to_vec(&snapshot).unwrap(),
    )
    .unwrap();
    assert!(store
        .load_checkpoint("dest")
        .unwrap_err()
        .contains("workflow mismatch"));
}
