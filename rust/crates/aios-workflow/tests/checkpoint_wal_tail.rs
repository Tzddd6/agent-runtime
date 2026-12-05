use aios_scheduler::drf::DRFAdmissionController;
use aios_workflow::checkpoint::CheckpointStore;
use aios_workflow::dag::{DagNodeSpec, TaskState};
use aios_workflow::engine::{NativeWorkflowEngine, TaskFuture, WorkflowRunOptions};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tempfile::tempdir;

fn append_bytes(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn recovery_preserves_the_committed_prefix_and_allows_a_later_append() {
    let tail = b"{\"record_type\":\"state\",\"task_id\":\"\xe6\xb1\x89";
    for cut in [3, tail.len() - 2, tail.len() - 1] {
        let dir = tempdir().unwrap();
        let store = CheckpointStore::new(Some(dir.path().into())).unwrap();
        store.begin_new_run("wf", "plan").unwrap();
        store
            .append_terminal(
                "wf",
                Some("plan"),
                "first",
                TaskState::Succeeded,
                Some(&json!("已确认")),
                None,
                &json!({"task":"first"}),
            )
            .unwrap();
        let path = dir.path().join("wf_checkpoint.wal");
        let committed = fs::read(&path).unwrap();
        append_bytes(&path, &tail[..cut]);

        let reopened = CheckpointStore::new(Some(dir.path().into())).unwrap();
        let saved = reopened.load_checkpoint("wf").unwrap().unwrap();
        assert_eq!(saved.results["first"], json!("已确认"));
        reopened
            .append_running("wf", Some("plan"), "second", &json!({"task":"second"}))
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        assert!(bytes.starts_with(&committed));
        let saved = store.load_checkpoint("wf").unwrap().unwrap();
        assert_eq!(
            saved.events,
            [json!({"task":"first"}), json!({"task":"second"})]
        );
        assert_eq!(saved.states["second"], "running");
    }
}

#[test]
fn a_complete_unterminated_running_record_survives_the_next_append() {
    let dir = tempdir().unwrap();
    let store = CheckpointStore::new(Some(dir.path().into())).unwrap();
    store
        .append_running("wf", Some("plan"), "first", &json!(null))
        .unwrap();
    let path = dir.path().join("wf_checkpoint.wal");
    let mut bytes = fs::read(&path).unwrap();
    assert_eq!(bytes.pop(), Some(b'\n'));
    fs::write(&path, &bytes).unwrap();
    assert_eq!(
        store.load_checkpoint("wf").unwrap().unwrap().states["first"],
        "running"
    );
    store
        .append_running("wf", Some("plan"), "second", &json!(null))
        .unwrap();
    let states = store.load_checkpoint("wf").unwrap().unwrap().states;
    assert_eq!(states["first"], "running");
    assert_eq!(states["second"], "running");
}

#[test]
fn independent_writers_repair_once_and_keep_each_others_records() {
    let dir = tempdir().unwrap();
    let store = CheckpointStore::new(Some(dir.path().into())).unwrap();
    store.begin_new_run("wf", "plan").unwrap();
    append_bytes(&dir.path().join("wf_checkpoint.wal"), b"{\"result\":\"\xe6");
    let start = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for i in 0..4 {
            let start = &start;
            let writer = CheckpointStore::new(Some(dir.path().into())).unwrap();
            scope.spawn(move || {
                start.wait();
                writer
                    .append_running("wf", Some("plan"), &i.to_string(), &json!(i))
                    .unwrap();
            });
        }
    });
    let saved = store.load_checkpoint("wf").unwrap().unwrap();
    for i in 0..4 {
        assert_eq!(saved.states[&i.to_string()], "running");
    }
    assert_eq!(saved.events.len(), 4);
}

#[test]
fn a_corrupt_newline_terminated_record_is_never_repaired_away() {
    for invalid in [b"not JSON\n".as_slice(), b"{\"bad\":\"\xff\"}\n"] {
        let dir = tempdir().unwrap();
        let store = CheckpointStore::new(Some(dir.path().into())).unwrap();
        store.begin_new_run("wf", "plan").unwrap();
        let path = dir.path().join("wf_checkpoint.wal");
        append_bytes(&path, invalid);
        assert!(store.load_checkpoint("wf").is_err());
        append_bytes(&path, b"{\"partial");
        let evidence = fs::read(&path).unwrap();
        assert!(store.load_checkpoint("wf").is_err());
        assert!(store
            .append_running("wf", Some("plan"), "next", &json!(null))
            .is_err());
        assert_eq!(fs::read(path).unwrap(), evidence);
    }
}

#[tokio::test]
async fn torn_completion_does_not_replay_a_dispatched_handler() {
    let dir = tempdir().unwrap();
    let store = CheckpointStore::new(Some(dir.path().into())).unwrap();
    store
        .append_running("wf", Some("plan"), "effect", &json!(null))
        .unwrap();
    append_bytes(&dir.path().join("wf_checkpoint.wal"),
        b"{\"record_type\":\"state\",\"workflow_id\":\"wf\",\"task_id\":\"effect\",\"state\":\"succeeded\",\"result\":\"\xe6\xb1");
    let engine = NativeWorkflowEngine::new(
        DRFAdmissionController::new(4000, 1024 * 1024 * 1024, 128, 2.0, 1000, 2_000_000),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().into()),
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let error = engine
        .run_workflow(
            "wf",
            vec![DagNodeSpec::new("effect")],
            WorkflowRunOptions {
                resume: true,
                plan_signature: Some("plan".to_owned()),
                ..Default::default()
            },
            Arc::new(
                move |_: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(Value::Null) })
                },
            ),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("in-flight operations require reconciliation"),
        "{error}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn interrupted_replayable_node_reuses_committed_predecessor() {
    let dir = tempdir().unwrap();
    let make_engine = || {
        NativeWorkflowEngine::new(
            DRFAdmissionController::new(4000, 1024 * 1024 * 1024, 128, 2.0, 1000, 2_000_000),
            Arc::new(AtomicBool::new(true)),
            Some(dir.path().into()),
        )
        .unwrap()
    };
    let effect = DagNodeSpec::new("effect");
    let mut pure = DagNodeSpec::new("pure");
    pure.depends_on.push("effect".to_owned());
    let plan = vec![effect, pure];

    let active = Arc::new(tokio::sync::Notify::new());
    let interrupted = {
        let engine = make_engine();
        let plan = plan.clone();
        let active = Arc::clone(&active);
        tokio::spawn(async move {
            engine
                .run_workflow(
                    "wf",
                    plan,
                    WorkflowRunOptions {
                        replayable_tasks: &["pure"],
                        ..Default::default()
                    },
                    Arc::new(
                        move |task: DagNodeSpec,
                              _: BTreeMap<String, Value>,
                              _: u32|
                              -> TaskFuture {
                            let active = Arc::clone(&active);
                            Box::pin(async move {
                                if task.id == "pure" {
                                    active.notify_one();
                                    std::future::pending::<()>().await;
                                }
                                Ok(json!("committed"))
                            })
                        },
                    ),
                )
                .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), active.notified())
        .await
        .unwrap();
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());

    let engine = make_engine();
    let snapshot = engine
        .checkpoint_store()
        .load_checkpoint("wf")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.states["effect"], "succeeded");
    assert_eq!(snapshot.states["pure"], "running");
    assert!(snapshot.leases["pure"].idempotent);
    assert_eq!(snapshot.attempts["pure"], 1);
    let report = engine
        .run_workflow(
            "wf",
            plan,
            WorkflowRunOptions {
                resume: true,
                replayable_tasks: &["pure"],
                ..Default::default()
            },
            Arc::new(
                |task: DagNodeSpec, upstream: BTreeMap<String, Value>, _: u32| -> TaskFuture {
                    Box::pin(async move {
                        assert_eq!(task.id, "pure");
                        assert_eq!(upstream["effect"], json!("committed"));
                        Ok(json!("recomputed"))
                    })
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(report.results["effect"], json!("committed"));
    assert_eq!(report.results["pure"], json!("recomputed"));
}

#[tokio::test]
async fn ready_wave_shares_one_sync_and_enters_handlers_with_durable_leases() {
    let dir = tempdir().unwrap();
    let engine = NativeWorkflowEngine::new(
        DRFAdmissionController::default(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().into()),
    )
    .unwrap();
    let workflow = "durable_wave";
    let records = 4;
    let tasks: Vec<_> = (0..records)
        .map(|i| DagNodeSpec::new(format!("task_{i}")))
        .collect();
    let checkpoint = engine.checkpoint_store().clone();
    let reached = Arc::new(tokio::sync::Barrier::new(records));
    let report = engine
        .run_workflow(
            workflow,
            tasks,
            WorkflowRunOptions::default(),
            Arc::new({
                let reached = Arc::clone(&reached);
                move |_: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
                    let reached = Arc::clone(&reached);
                    let checkpoint = checkpoint.clone();
                    Box::pin(async move {
                        let snapshot = checkpoint.load_checkpoint(workflow)?.unwrap();
                        assert_eq!(
                            snapshot.states.values().filter(|s| *s == "running").count(),
                            records
                        );
                        reached.wait().await;
                        Ok(Value::Null)
                    })
                }
            }),
        )
        .await
        .unwrap();
    assert!(report.states.values().all(|state| state == "succeeded"));
    let stats = engine.checkpoint_store().group_commit_stats();
    assert_eq!(stats.records_committed, 2 * records as u64);
    assert!(stats.max_batch_size >= records as u64);
    assert!(stats.fsyncs_saved >= (records - 1) as u64);
}
