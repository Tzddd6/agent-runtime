use aios_scheduler::drf::DRFAdmissionController;
use aios_workflow::agent_loop::{
    compact_history_for_model, is_read_only_batch, is_read_only_tool, plan_tool_batch,
    validate_tool_params, LARGE_TOOL_RESULT_CHARS,
};
use aios_workflow::checkpoint::{CheckpointSnapshot, CheckpointStore};
use aios_workflow::contract::validate_contract;
use aios_workflow::dag::{
    validate_workflow_id, DagNodeSpec, TaskResourceSpec, TaskState, WorkflowDag,
};
use aios_workflow::engine::{
    compute_plan_signature, GraphStore, NativeWorkflowEngine, SchedulingStrategy, TaskFuture,
    WorkflowContextHook, WorkflowRunOptions, WorkflowTaskExecutor,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Barrier;

fn make_drf() -> DRFAdmissionController {
    DRFAdmissionController::new(4000, 1024 * 1024 * 1024, 128, 2.0, 1000, 2_000_000)
}

fn fn_exec<F>(f: F) -> Arc<dyn WorkflowTaskExecutor>
where
    F: Fn(DagNodeSpec, BTreeMap<String, Value>, u32) -> TaskFuture + Send + Sync + 'static,
{
    Arc::new(f)
}

#[test]
fn contract_validation_matches_python_errors() {
    assert!(validate_contract(&json!(null), None).is_ok());
    assert!(validate_contract(&json!({}), Some(&json!({}))).is_ok());

    assert_eq!(
        validate_contract(&json!(""), Some(&json!({"non_empty": true}))).unwrap_err(),
        "Contract violation: result must be non-empty"
    );
    assert_eq!(
        validate_contract(&json!({}), Some(&json!({"non_empty": true}))).unwrap_err(),
        "Contract violation: result must be non-empty"
    );
    assert_eq!(
        validate_contract(&json!([]), Some(&json!({"non_empty": true}))).unwrap_err(),
        "Contract violation: result must be non-empty"
    );
    assert_eq!(
        validate_contract(&json!(null), Some(&json!({"non_empty": true}))).unwrap_err(),
        "Contract violation: result must be non-empty"
    );

    assert_eq!(
        validate_contract(&json!("not-json"), Some(&json!({"type": "dict"}))).unwrap_err(),
        "Contract violation: output is not valid JSON object"
    );
    assert_eq!(
        validate_contract(&json!([1, 2]), Some(&json!({"type": "dict"}))).unwrap_err(),
        "Contract violation: output must be a dictionary/JSON object"
    );
    assert_eq!(
        validate_contract(
            &json!({"status": ""}),
            Some(&json!({"required_keys": ["status"]}))
        )
        .unwrap_err(),
        "Contract violation: missing or empty required key 'status'"
    );
    assert_eq!(
        validate_contract(
            &json!({"other": 1}),
            Some(&json!({"required_keys": ["status"]}))
        )
        .unwrap_err(),
        "Contract violation: missing or empty required key 'status'"
    );

    assert!(validate_contract(
        &json!("{\"status\": \"ok\", \"count\": 0}"),
        Some(&json!({"non_empty": true, "required_keys": ["status", "count"]}))
    )
    .is_ok());
}

#[test]
fn dag_validation_cycle_detection_and_spawn_rollback() {
    assert!(validate_workflow_id("wf_1-A").is_ok());
    assert_eq!(
        validate_workflow_id("-bad").unwrap_err(),
        "Invalid workflow identifier"
    );
    assert_eq!(
        validate_workflow_id("").unwrap_err(),
        "Invalid workflow identifier"
    );
    assert_eq!(
        validate_workflow_id(&"a".repeat(97)).unwrap_err(),
        "Invalid workflow identifier"
    );

    assert_eq!(
        TaskState::from_str("isolated_skipped").unwrap(),
        TaskState::IsolatedSkipped
    );
    assert_eq!(TaskState::IsolatedSkipped.as_str(), "isolated_skipped");

    let dup = WorkflowDag::new("wf-dup", vec![DagNodeSpec::new("a"), DagNodeSpec::new("a")]);
    assert_eq!(dup.unwrap_err(), "Duplicate task id: 'a'");

    let mut missing = DagNodeSpec::new("a");
    missing.depends_on = vec!["ghost".to_string()];
    assert_eq!(
        WorkflowDag::new("wf-missing", vec![missing]).unwrap_err(),
        "Task 'a' depends on non-existent task 'ghost'"
    );

    let mut n1 = DagNodeSpec::new("a");
    n1.depends_on = vec!["b".to_string()];
    let mut n2 = DagNodeSpec::new("b");
    n2.depends_on = vec!["a".to_string()];
    let cyc_err = WorkflowDag::new("wf-cyc", vec![n1, n2]).unwrap_err();
    assert!(cyc_err.starts_with("Cyclic dependency detected in workflow 'wf-cyc': "));

    // Dynamic spawn_batch + wire_into rollback on cycle
    let plan = DagNodeSpec::new("plan");
    let mut join = DagNodeSpec::new("join");
    join.depends_on = vec!["plan".to_string()];
    let mut dag = WorkflowDag::new("wf-dyn", vec![plan, join]).unwrap();

    // Duplicate spawn fails and rolls back
    let mut good_child = DagNodeSpec::new("child_ok");
    good_child.wire_into = vec!["join".to_string()];
    let dup_child = DagNodeSpec::new("plan");
    let dup_err = dag
        .spawn_batch("plan", vec![good_child.clone(), dup_child])
        .unwrap_err();
    assert_eq!(dup_err, "Dynamic spawn duplicate task id: 'plan'");
    assert!(!dag.contains("child_ok"));
    assert_eq!(dag.get("join").unwrap().spec.depends_on, vec!["plan"]);

    // Cycle introduced by spawned child depending on join (which good_child wires into)
    // must roll back BOTH child_ok, bad_child, and wire_into on join.
    let mut cyc_child = DagNodeSpec::new("child_cyc");
    cyc_child.depends_on = vec!["join".to_string()];
    cyc_child.wire_into = vec!["join".to_string()];
    let sp_err = dag
        .spawn_batch("plan", vec![good_child, cyc_child])
        .unwrap_err();
    assert!(sp_err.contains("introduced a cycle"));
    assert!(!dag.contains("child_ok"));
    assert!(!dag.contains("child_cyc"));
    assert_eq!(dag.get("join").unwrap().spec.depends_on, vec!["plan"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_dag_fan_out_fan_in_overlaps_and_releases_drf() {
    let drf = make_drf();
    let is_active = Arc::new(AtomicBool::new(true));
    let dir = TempDir::new().unwrap();
    let engine =
        NativeWorkflowEngine::new(drf.clone(), is_active, Some(dir.path().to_path_buf())).unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let exec = fn_exec(move |task, upstream, _attempt| {
        let barrier = Arc::clone(&barrier);
        Box::pin(async move {
            match task.id.as_str() {
                "left" | "right" => {
                    tokio::time::timeout(Duration::from_secs(2), barrier.wait())
                        .await
                        .map_err(|_| "branches did not overlap".to_string())?;
                    Ok(json!({ "value": 21 }))
                }
                "join" => {
                    let sum: i64 = upstream
                        .values()
                        .filter_map(|v| v.get("value").and_then(Value::as_i64))
                        .sum();
                    Ok(json!({ "sum": sum }))
                }
                _ => Ok(json!({})),
            }
        })
    });

    let mut join = DagNodeSpec::new("join");
    join.depends_on = vec!["left".to_string(), "right".to_string()];
    let report = engine
        .run_workflow(
            "parallel-test",
            vec![DagNodeSpec::new("left"), DagNodeSpec::new("right"), join],
            WorkflowRunOptions::default(),
            exec,
        )
        .await
        .unwrap();

    assert_eq!(report.results.get("join"), Some(&json!({ "sum": 42 })));
    assert!(report.states.values().all(|s| s == "succeeded"));
    assert_eq!(drf.get_or_create_agent("left").allocated.cpu_milli, 0);
    assert_eq!(drf.get_or_create_agent("right").allocated.cpu_milli, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dynamic_spawn_tasks_and_wire_into_join() {
    let drf = make_drf();
    let is_active = Arc::new(AtomicBool::new(true));
    let engine = NativeWorkflowEngine::new(drf, is_active, None).unwrap();

    let exec = fn_exec(|task, upstream, _attempt| {
        Box::pin(async move {
            match task.id.as_str() {
                "plan" => Ok(json!({
                    "plan": "split",
                    "spawn_tasks": [
                        {"id": "dyn_a", "agent": "worker_a", "wire_into": ["aggregate"]},
                        {"id": "dyn_b", "agent": "worker_b", "wire_into": ["aggregate"]}
                    ]
                })),
                "dyn_a" => Ok(json!({ "result": 30 })),
                "dyn_b" => Ok(json!({ "result": 70 })),
                "aggregate" => {
                    let total: i64 = upstream
                        .values()
                        .filter_map(|v| v.get("result").and_then(Value::as_i64))
                        .sum();
                    let mut keys: Vec<String> = upstream.keys().cloned().collect();
                    keys.sort();
                    Ok(json!({ "total": total, "upstream_keys": keys }))
                }
                _ => Ok(json!({})),
            }
        })
    });

    let mut agg = DagNodeSpec::new("aggregate");
    agg.depends_on = vec!["plan".to_string()];
    let report = engine
        .run_workflow(
            "wf_4_2",
            vec![DagNodeSpec::new("plan"), agg],
            WorkflowRunOptions::default(),
            exec,
        )
        .await
        .unwrap();

    assert_eq!(
        report.states.get("plan").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.states.get("dyn_a").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.states.get("dyn_b").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.states.get("aggregate").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.results.get("aggregate"),
        Some(&json!({
            "total": 100,
            "upstream_keys": ["dyn_a", "dyn_b", "plan"]
        }))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fault_isolation_retries_and_audit_branch_isolation() {
    let drf = make_drf();
    let is_active = Arc::new(AtomicBool::new(true));
    let dir = TempDir::new().unwrap();
    let engine = NativeWorkflowEngine::new(drf, is_active, Some(dir.path().to_path_buf())).unwrap();

    let flaky_runs = Arc::new(AtomicUsize::new(0));
    let flaky_runs_exec = Arc::clone(&flaky_runs);

    let exec = fn_exec(move |task, upstream, attempt| {
        let flaky_runs_exec = Arc::clone(&flaky_runs_exec);
        Box::pin(async move {
            match task.id.as_str() {
                "faulty_root" => Err("Monolithic agent crash".to_string()),
                "faulty_mid" | "faulty_leaf" => {
                    Err("should never execute isolated downstream".to_string())
                }
                "resilient_branch" => {
                    flaky_runs_exec.fetch_add(1, Ordering::SeqCst);
                    if attempt == 1 {
                        Err("Transient glitch".to_string())
                    } else {
                        Ok(json!({ "status": "recovered_on_retry", "attempt": attempt }))
                    }
                }
                "healthy_downstream" => {
                    let st = upstream
                        .get("resilient_branch")
                        .and_then(|v| v.get("status"))
                        .cloned()
                        .unwrap_or(Value::Null);
                    Ok(json!({ "verified": st }))
                }
                _ => Ok(json!({})),
            }
        })
    });

    let mut faulty_root = DagNodeSpec::new("faulty_root");
    faulty_root.max_retries = 1;
    let mut faulty_mid = DagNodeSpec::new("faulty_mid");
    faulty_mid.depends_on = vec!["faulty_root".to_string()];
    let mut faulty_leaf = DagNodeSpec::new("faulty_leaf");
    faulty_leaf.depends_on = vec!["faulty_mid".to_string()];

    let mut resilient = DagNodeSpec::new("resilient_branch");
    resilient.max_retries = 1;
    resilient.contract = Some(json!({ "non_empty": true, "required_keys": ["status"] }));
    let mut healthy = DagNodeSpec::new("healthy_downstream");
    healthy.depends_on = vec!["resilient_branch".to_string()];

    let tasks = vec![faulty_root, faulty_mid, faulty_leaf, resilient, healthy];
    let report = engine
        .run_workflow(
            "wf_4_4",
            tasks.clone(),
            WorkflowRunOptions::default(),
            Arc::clone(&exec),
        )
        .await
        .unwrap();

    assert_eq!(
        report.states.get("faulty_root").map(String::as_str),
        Some("failed")
    );
    assert_eq!(
        report.states.get("faulty_mid").map(String::as_str),
        Some("isolated_skipped")
    );
    assert_eq!(
        report.states.get("faulty_leaf").map(String::as_str),
        Some("isolated_skipped")
    );
    assert_eq!(
        report.states.get("resilient_branch").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(report.attempts.get("resilient_branch"), Some(&2));
    assert_eq!(
        report.states.get("healthy_downstream").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.results.get("healthy_downstream"),
        Some(&json!({ "verified": "recovered_on_retry" }))
    );

    // Compacted checkpoint exists and WAL was removed.
    assert!(dir.path().join("wf_4_4_checkpoint.json").exists());
    assert!(!dir.path().join("wf_4_4_checkpoint.wal").exists());

    // Resume reuses confirmed succeeded tasks without re-running resilient_branch.
    let before = flaky_runs.load(Ordering::SeqCst);
    let resumed = engine
        .run_workflow(
            "wf_4_4",
            tasks,
            WorkflowRunOptions {
                resume: true,
                ..WorkflowRunOptions::default()
            },
            exec,
        )
        .await
        .unwrap();
    assert_eq!(
        resumed.states.get("healthy_downstream").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(flaky_runs.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn retry_backoff_leaves_the_workflow_slot_free_for_a_sibling() {
    let engine =
        NativeWorkflowEngine::new(make_drf(), Arc::new(AtomicBool::new(true)), None).unwrap();
    let mut flaky = DagNodeSpec::new("flaky");
    flaky.max_retries = 2;
    let report = engine
        .run_workflow(
            "wf_retry_backoff",
            vec![flaky, DagNodeSpec::new("healthy")],
            WorkflowRunOptions {
                max_workers: 1,
                strategy: SchedulingStrategy::Fifo,
                ..WorkflowRunOptions::default()
            },
            fn_exec(|task, _, attempt| {
                Box::pin(async move {
                    if task.id == "flaky" && attempt <= 2 {
                        Err("retryable error".to_owned())
                    } else {
                        Ok(json!({}))
                    }
                })
            }),
        )
        .await
        .unwrap();

    let order: Vec<_> = report
        .events
        .iter()
        .filter(|event| event["state"] == "running")
        .map(|event| {
            (
                event["task_id"].as_str().unwrap(),
                event["attempt"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        order,
        [("flaky", 1), ("healthy", 1), ("flaky", 2), ("flaky", 3)]
    );
    let backoffs: Vec<_> = report
        .events
        .iter()
        .filter(|event| event["state"] == "retrying")
        .map(|event| {
            let delay =
                event["retry_not_before"].as_f64().unwrap() - event["time"].as_f64().unwrap();
            (delay * 1000.0).round() as u64
        })
        .collect();
    assert_eq!(backoffs, [50, 100]);
}

#[test]
fn wal_checkpoint_recovery_torn_tail_reconciliation_and_legacy_json() {
    let dir = TempDir::new().unwrap();
    let store = CheckpointStore::new(Some(dir.path().to_path_buf())).unwrap();

    // 1. Incremental WAL write + torn incomplete last line without trailing '\n'
    store
        .append_running("wf-wal", Some("sig1"), "t1", &json!({"state": "running"}))
        .unwrap();
    store
        .append_terminal(
            "wf-wal",
            Some("sig1"),
            "t1",
            TaskState::Succeeded,
            Some(&json!({"ans": 42})),
            Some("ctx-1"),
            &json!({"state": "succeeded"}),
        )
        .unwrap();

    let wal_path = dir.path().join("wf-wal_checkpoint.wal");
    assert!(wal_path.exists());
    {
        let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
        // Simulate crash mid-line without trailing newline
        f.write_all(br#"{"record_type":"state","workflow_id":"wf-wal","task_id":"t2"#)
            .unwrap();
    }

    let loaded = store.load_checkpoint("wf-wal").unwrap().unwrap();
    assert_eq!(
        loaded.states.get("t1").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(loaded.results.get("t1"), Some(&json!({"ans": 42})));
    assert_eq!(
        loaded.context_refs.get("t1").map(String::as_str),
        Some("ctx-1")
    );
    assert!(!loaded.states.contains_key("t2"));

    let mut known: HashSet<String> = HashSet::from(["t1".to_string(), "t2".to_string()]);
    let confirmed = CheckpointStore::validate_resume(&loaded, "sig1", &known).unwrap();
    assert_eq!(confirmed, vec!["t1".to_string()]);

    // 2. Plan changed check
    assert_eq!(
        CheckpointStore::validate_resume(&loaded, "sig2", &known).unwrap_err(),
        "Recovery blocked: task plan changed or lacks a verifiable signature"
    );

    // 3. Missing dynamic task definition check
    known.remove("t1");
    assert_eq!(
        CheckpointStore::validate_resume(&loaded, "sig1", &known).unwrap_err(),
        "Recovery blocked: dynamic task definitions are unavailable"
    );

    // 4. Running task blocks recovery with reconciliation message
    store
        .append_running(
            "wf-run",
            Some("sig1"),
            "inflight",
            &json!({"state": "running"}),
        )
        .unwrap();
    let inflight_loaded = store.load_checkpoint("wf-run").unwrap().unwrap();
    let inflight_known = HashSet::from(["inflight".to_string()]);
    assert_eq!(
        CheckpointStore::validate_resume(&inflight_loaded, "sig1", &inflight_known).unwrap_err(),
        "Recovery blocked: in-flight operations require reconciliation"
    );

    // 5. Compaction removes WAL and writes durable JSON
    store.compact_on_finish(&loaded).unwrap();
    assert!(dir.path().join("wf-wal_checkpoint.json").exists());
    assert!(!wal_path.exists());

    // 6. Legacy Python checkpoint JSON compatibility
    let legacy_json = json!({
        "workflow_id": "legacy-wf",
        "plan_signature": "legacy-sig",
        "updated_at": 1700000000.0,
        "states": { "step1": "succeeded" },
        "results": { "step1": { "ok": true } },
        "context_refs": {},
        "events": []
    });
    fs::write(
        dir.path().join("legacy-wf_checkpoint.json"),
        serde_json::to_vec(&legacy_json).unwrap(),
    )
    .unwrap();
    let legacy_loaded = store.load_checkpoint("legacy-wf").unwrap().unwrap();
    assert_eq!(
        legacy_loaded.states.get("step1").map(String::as_str),
        Some("succeeded")
    );
    let legacy_ok = CheckpointStore::validate_resume(
        &legacy_loaded,
        "legacy-sig",
        &HashSet::from(["step1".to_string()]),
    )
    .unwrap();
    assert_eq!(legacy_ok, vec!["step1".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_blocks_running_and_changed_plan_via_engine() {
    let drf = make_drf();
    let is_active = Arc::new(AtomicBool::new(true));
    let dir = TempDir::new().unwrap();
    let engine = NativeWorkflowEngine::new(drf, is_active, Some(dir.path().to_path_buf())).unwrap();

    let mut snap = CheckpointSnapshot::new("uncertain", Some("sig".to_string()));
    snap.states
        .insert("effect".to_string(), "running".to_string());
    engine.checkpoint_store().save_full_snapshot(&snap).unwrap();

    let ran = Arc::new(AtomicBool::new(false));
    let ran_flag = Arc::clone(&ran);
    let exec = fn_exec(move |_, _, _| {
        let ran_flag = Arc::clone(&ran_flag);
        Box::pin(async move {
            ran_flag.store(true, Ordering::SeqCst);
            Ok(json!({ "ok": true }))
        })
    });

    let err = engine
        .run_workflow(
            "uncertain",
            vec![DagNodeSpec::new("effect")],
            WorkflowRunOptions {
                resume: true,
                plan_signature: Some("sig".to_string()),
                ..WorkflowRunOptions::default()
            },
            Arc::clone(&exec),
        )
        .await
        .unwrap_err();
    assert!(err.contains("reconciliation"), "unexpected error: {err}");
    assert!(!ran.load(Ordering::SeqCst));

    // Plan changed test
    let t1 = vec![DagNodeSpec::new("node")];
    engine
        .run_workflow(
            "plan-test",
            t1,
            WorkflowRunOptions::default(),
            Arc::clone(&exec),
        )
        .await
        .unwrap();

    let mut modified = DagNodeSpec::new("node");
    modified.max_retries = 3;
    let plan_err = engine
        .run_workflow(
            "plan-test",
            vec![modified],
            WorkflowRunOptions {
                resume: true,
                ..WorkflowRunOptions::default()
            },
            exec,
        )
        .await
        .unwrap_err();
    assert!(
        plan_err.contains("plan changed"),
        "unexpected error: {plan_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unschedulable_and_stopped_kernel_behavior() {
    let drf = make_drf();
    let is_active = Arc::new(AtomicBool::new(true));
    let engine = NativeWorkflowEngine::new(drf, Arc::clone(&is_active), None).unwrap();

    let mut huge = DagNodeSpec::new("huge");
    huge.resources = TaskResourceSpec {
        cpu_milli: 99_999,
        memory_bytes: 64 * 1024 * 1024,
        pids: 4,
    };
    let mut downstream = DagNodeSpec::new("after_huge");
    downstream.depends_on = vec!["huge".to_string()];

    let exec = fn_exec(|_, _, _| Box::pin(async move { Ok(json!({ "ok": true })) }));
    let report = engine
        .run_workflow(
            "cap-test",
            vec![huge, downstream],
            WorkflowRunOptions::default(),
            Arc::clone(&exec),
        )
        .await
        .unwrap();
    assert_eq!(
        report.states.get("huge").map(String::as_str),
        Some("unschedulable")
    );
    assert_eq!(
        report.states.get("after_huge").map(String::as_str),
        Some("isolated_skipped")
    );

    // Stopped kernel raises during admission wait
    let drf2 = DRFAdmissionController::new(250, 64 * 1024 * 1024, 4, 2.0, 100, 1000);
    let stopped_flag = Arc::new(AtomicBool::new(false));
    let engine2 = NativeWorkflowEngine::new(drf2.clone(), stopped_flag, None).unwrap();
    let held = drf2.try_admit_and_acquire("blocker", None);
    assert!(matches!(
        held,
        aios_scheduler::drf::AdmitOutcome::Admitted(_)
    ));
    let err = engine2
        .run_workflow(
            "stopped-test",
            vec![DagNodeSpec::new("waiting_task")],
            WorkflowRunOptions {
                admission_timeout: Duration::from_secs(2),
                ..WorkflowRunOptions::default()
            },
            Arc::clone(&exec),
        )
        .await
        .unwrap_err();
    assert!(err.contains("Kernel stopped"), "unexpected error: {err}");
    assert_ne!(
        compute_plan_signature(&[DagNodeSpec::new("a")]).unwrap(),
        ""
    );

    // Terminated agent marks task failed and isolates downstream
    let drf3 = make_drf();
    drf3.terminate_agent("dead_agent").unwrap();
    let engine3 = NativeWorkflowEngine::new(drf3, Arc::new(AtomicBool::new(true)), None).unwrap();
    let mut dead = DagNodeSpec::new("dead_task");
    dead.agent = Some("dead_agent".to_string());
    let mut after_dead = DagNodeSpec::new("after_dead");
    after_dead.depends_on = vec!["dead_task".to_string()];
    let term_report = engine3
        .run_workflow(
            "term-test",
            vec![dead, after_dead],
            WorkflowRunOptions::default(),
            Arc::clone(&exec),
        )
        .await
        .unwrap();
    assert_eq!(
        term_report.states.get("dead_task").map(String::as_str),
        Some("failed")
    );
    assert_eq!(
        term_report.states.get("after_dead").map(String::as_str),
        Some("isolated_skipped")
    );

    // Paused agent resumes on notify and times out when remaining paused
    let drf4 = make_drf();
    drf4.pause_agent("paused_agent").unwrap();
    let engine4 =
        NativeWorkflowEngine::new(drf4.clone(), Arc::new(AtomicBool::new(true)), None).unwrap();
    let mut paused_task = DagNodeSpec::new("p1");
    paused_task.agent = Some("paused_agent".to_string());

    let drf4_resume = drf4.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = drf4_resume.resume_agent("paused_agent");
    });
    let resumed_report = engine4
        .run_workflow(
            "resume-agent-test",
            vec![paused_task.clone()],
            WorkflowRunOptions {
                admission_timeout: Duration::from_secs(2),
                ..WorkflowRunOptions::default()
            },
            Arc::clone(&exec),
        )
        .await
        .unwrap();
    assert_eq!(
        resumed_report.states.get("p1").map(String::as_str),
        Some("succeeded")
    );

    drf4.pause_agent("paused_agent").unwrap();
    let timeout_err = engine4
        .run_workflow(
            "timeout-agent-test",
            vec![paused_task],
            WorkflowRunOptions {
                admission_timeout: Duration::from_millis(30),
                ..WorkflowRunOptions::default()
            },
            exec,
        )
        .await
        .unwrap_err();
    assert!(
        timeout_err.contains("timed out"),
        "unexpected timeout error: {timeout_err}"
    );
}

#[test]
fn graph_store_caps_at_20_guards_duplicates_and_truncates_at_100_nodes() {
    let store = GraphStore::new();
    store.try_start("wf-1").unwrap();
    assert_eq!(
        store.try_start("wf-1").unwrap_err(),
        "Workflow is already running"
    );

    let many_specs: Vec<DagNodeSpec> = (0..105)
        .map(|i| DagNodeSpec::new(format!("n{i}")))
        .collect();
    let dag = WorkflowDag::new("wf-1", many_specs).unwrap();
    let snap = dag.graph_snapshot();
    assert_eq!(snap.nodes.len(), 100);
    assert!(snap.truncated);

    store.publish(snap);
    store.mark_interrupted("wf-1");
    let recent = store.recent_graphs();
    assert_eq!(recent.len(), 1);
    assert!(recent[0]
        .nodes
        .iter()
        .all(|n| n.state == TaskState::Interrupted));
    store.finish_active("wf-1");
    assert!(!store.is_active("wf-1"));

    for i in 0..25 {
        let wf = format!("wf-cap-{i}");
        let d = WorkflowDag::new(&wf, vec![DagNodeSpec::new("only")]).unwrap();
        store.publish(d.graph_snapshot());
    }
    let capped = store.recent_graphs();
    assert_eq!(capped.len(), 20);
    assert_eq!(capped[0].id, "wf-cap-24");
    assert_eq!(capped[19].id, "wf-cap-5");
}

#[test]
fn agent_loop_validation_compaction_and_readonly_batch_planning() {
    assert_eq!(LARGE_TOOL_RESULT_CHARS, 1800);

    // Unknown tool & non-object
    assert_eq!(
        validate_tool_params("nope", &json!({})).unwrap_err(),
        "Unknown tool: nope"
    );
    assert_eq!(
        validate_tool_params("text_stats", &json!([])).unwrap_err(),
        "Tool requires object parameters"
    );
    assert_eq!(
        validate_tool_params("math_calculate", &json!({"wrong": 1})).unwrap_err(),
        "Invalid parameters for math_calculate"
    );

    // All 9 tools valid cases
    assert!(validate_tool_params("text_stats", &json!({"text": ""})).is_ok());
    assert!(validate_tool_params("math_calculate", &json!({"expression": "6*7"})).is_ok());
    assert!(validate_tool_params("web_fetch", &json!({"url": "https://example.com"})).is_ok());
    assert!(validate_tool_params("library_search", &json!({"query": ""})).is_ok());
    assert!(validate_tool_params("file_read", &json!({"path": "a.txt"})).is_ok());
    assert!(validate_tool_params("file_write", &json!({"path": "a.txt", "content": ""})).is_ok());
    assert!(validate_tool_params("memory_remember", &json!({"content": ""})).is_ok());
    assert!(validate_tool_params("memory_recall", &json!({"query": ""})).is_ok());
    assert!(validate_tool_params(
        "context_read_page",
        &json!({"ctx_id": "c1", "offset": 0, "limit": 100})
    )
    .is_ok());

    // Bool rejected for integer, non-empty string checks
    assert_eq!(
        validate_tool_params(
            "context_read_page",
            &json!({"ctx_id": "c1", "offset": true, "limit": 10})
        )
        .unwrap_err(),
        "Parameter offset has invalid type".replace("has invalid type", "must be integer")
    );
    assert_eq!(
        validate_tool_params(
            "context_read_page",
            &json!({"ctx_id": "c1", "offset": 1.5, "limit": 10})
        )
        .unwrap_err(),
        "Parameter offset has invalid type"
    );
    assert_eq!(
        validate_tool_params("file_read", &json!({"path": "   "})).unwrap_err(),
        "Parameter path must be non-empty"
    );
    assert_eq!(
        validate_tool_params("web_fetch", &json!({"url": ""})).unwrap_err(),
        "Parameter url must be non-empty"
    );
    assert_eq!(
        validate_tool_params("math_calculate", &json!({"expression": " "})).unwrap_err(),
        "Parameter expression must be non-empty"
    );
    assert_eq!(
        validate_tool_params(
            "context_read_page",
            &json!({"ctx_id": "", "offset": 0, "limit": 10})
        )
        .unwrap_err(),
        "Parameter ctx_id must be non-empty"
    );

    // Read-only classification
    assert!(is_read_only_tool("file_read"));
    assert!(!is_read_only_tool("file_write"));
    assert!(!is_read_only_tool("memory_remember"));
    assert!(is_read_only_batch(&["math_calculate", "file_read"]));
    assert!(!is_read_only_batch(&["file_read", "file_write"]));
    assert!(!is_read_only_batch(&[]));

    // Batch planning
    let ro_plan = plan_tool_batch(&[
        json!({"id": "c1", "function": {"name": "math_calculate", "arguments": "{\"expression\":\"2+3\"}"}}),
        json!({"id": "c2", "function": {"name": "math_calculate", "arguments": "{\"expression\":\"6*7\"}"}}),
    ])
    .unwrap();
    assert!(ro_plan.parallel_readonly);
    assert_eq!(ro_plan.calls.len(), 2);
    assert_eq!(ro_plan.calls[0].canonical_name, "math.calculate");

    let mixed_plan = plan_tool_batch(&[
        json!({"id": "c1", "function": {"name": "file_read", "arguments": "{\"path\":\"a.txt\"}"}}),
        json!({"id": "c2", "function": {"name": "file_write", "arguments": "{\"path\":\"b.txt\",\"content\":\"hi\"}"}}),
    ])
    .unwrap();
    assert!(!mixed_plan.parallel_readonly);

    let single_plan = plan_tool_batch(&[
        json!({"id": "c1", "function": {"name": "file_read", "arguments": "{\"path\":\"a.txt\"}"}}),
    ])
    .unwrap();
    assert!(!single_plan.parallel_readonly);

    let too_many =
        vec![json!({"id": "1", "name": "math_calculate", "parameters": {"expression": "1+1"}}); 5];
    assert_eq!(
        plan_tool_batch(&too_many).unwrap_err(),
        "Tool batch exceeds limit"
    );

    // History compaction preserves system/user & recent 2 tool results, compacts older large ones
    let large_ctx = json!({
        "ok": true,
        "context_ref": "ctx-99",
        "total_chars": 4000,
        "preview": "X".repeat(700),
    })
    .to_string();
    let large_plain = "Y".repeat(750);
    let history = vec![
        json!({"role": "system", "content": "MUST_KEEP_CONSTRAINT"}),
        json!({"role": "tool", "tool_call_id": "t1", "content": large_ctx}),
        json!({"role": "tool", "tool_call_id": "t2", "content": large_plain}),
        json!({"role": "tool", "tool_call_id": "t3", "content": "small_keep"}),
        json!({"role": "tool", "tool_call_id": "t4", "content": "Z".repeat(700)}),
    ];
    let compacted = compact_history_for_model(&history, 2);
    assert_eq!(compacted[0]["content"], "MUST_KEEP_CONSTRAINT");
    let t1_parsed: Value = serde_json::from_str(compacted[1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(t1_parsed["compacted"], json!(true));
    assert_eq!(t1_parsed["context_ref"], json!("ctx-99"));
    assert!(compacted[2]["content"]
        .as_str()
        .unwrap()
        .ends_with("...[compacted_older_tool_result]"));
    assert_eq!(compacted[3]["content"], "small_keep");
    assert_eq!(compacted[4]["content"].as_str().unwrap().len(), 700);
}

struct MockContextHook {
    deny_agent: String,
}

impl WorkflowContextHook for MockContextHook {
    fn put(
        &self,
        owner_agent: &str,
        data: &Value,
        authorized_agents: &[String],
    ) -> Result<String, String> {
        Ok(format!(
            "ctx:{owner_agent}:{}:{}",
            authorized_agents.len(),
            data
        ))
    }

    fn build_budget_view(
        &self,
        ctx_id: &str,
        reader_agent: &str,
        byte_budget: usize,
    ) -> Result<Value, String> {
        if reader_agent == self.deny_agent {
            return Err(format!("ACL denied for '{reader_agent}' on '{ctx_id}'"));
        }
        Ok(json!({ "content": { "from_ctx": ctx_id, "budget": byte_budget } }))
    }

    fn grant_access(
        &self,
        _ctx_id: &str,
        _owner_agent: &str,
        _target_agent: &str,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_hook_acl_and_option_bounds_validation() {
    let drf = make_drf();
    let engine = NativeWorkflowEngine::new(drf, Arc::new(AtomicBool::new(true)), None)
        .unwrap()
        .with_context_hook(Arc::new(MockContextHook {
            deny_agent: "blocked_reader".to_string(),
        }));

    let exec = fn_exec(|task, upstream, _| {
        Box::pin(async move {
            if task.id == "allowed_reader" {
                Ok(json!({ "saw": upstream.get("root").cloned().unwrap_or(Value::Null) }))
            } else {
                Ok(json!({ "ok": true }))
            }
        })
    });

    assert_eq!(
        engine
            .run_workflow(
                "bad-workers",
                vec![DagNodeSpec::new("a")],
                WorkflowRunOptions {
                    max_workers: 0,
                    ..WorkflowRunOptions::default()
                },
                Arc::clone(&exec),
            )
            .await
            .unwrap_err(),
        "max_workers must be between 1 and 32"
    );
    assert_eq!(
        engine
            .run_workflow(
                "bad-timeout",
                vec![DagNodeSpec::new("a")],
                WorkflowRunOptions {
                    admission_timeout: Duration::from_secs(301),
                    ..WorkflowRunOptions::default()
                },
                Arc::clone(&exec),
            )
            .await
            .unwrap_err(),
        "admission_timeout must be between 0 and 300"
    );

    let root = DagNodeSpec::new("root");
    let mut allowed = DagNodeSpec::new("allowed_reader");
    allowed.depends_on = vec!["root".to_string()];
    allowed.context_byte_budget = Some(256);
    let mut blocked = DagNodeSpec::new("blocked_reader");
    blocked.depends_on = vec!["root".to_string()];

    let report = engine
        .run_workflow(
            "ctx-acl-wf",
            vec![root, allowed, blocked],
            WorkflowRunOptions::default(),
            exec,
        )
        .await
        .unwrap();

    assert_eq!(
        report.states.get("root").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.states.get("allowed_reader").map(String::as_str),
        Some("succeeded")
    );
    assert_eq!(
        report.states.get("blocked_reader").map(String::as_str),
        Some("failed")
    );
    assert_eq!(
        report.results["allowed_reader"]["saw"]["budget"],
        json!(256)
    );
}

#[test]
fn fresh_wal_supersedes_both_previous_snapshot_and_incomplete_run() {
    let dir = TempDir::new().unwrap();
    let store = CheckpointStore::new(Some(dir.path().to_owned())).unwrap();
    let mut previous = CheckpointSnapshot::new("same-id", Some("old".into()));
    previous.states.insert("B".into(), "succeeded".into());
    previous.results.insert("B".into(), json!("old result"));
    store.save_full_snapshot(&previous).unwrap();
    store
        .append_running("same-id", Some("old"), "A", &json!({}))
        .unwrap();

    store.begin_new_run("same-id", "new").unwrap();
    store
        .append_running("same-id", Some("new"), "A", &json!({}))
        .unwrap();
    let reopened = CheckpointStore::new(Some(dir.path().to_owned())).unwrap();
    let saved = reopened.load_checkpoint("same-id").unwrap().unwrap();
    assert!(saved.results.is_empty());
    assert_eq!(
        saved.states,
        BTreeMap::from([("A".into(), "running".into())])
    );
    assert_eq!(saved.plan_signature.as_deref(), Some("new"));
    let ids = HashSet::from(["A".into(), "B".into()]);
    assert!(CheckpointStore::validate_resume(&saved, "new", &ids)
        .unwrap_err()
        .contains("reconciliation"));

    reopened
        .append_terminal(
            "same-id",
            Some("new"),
            "A",
            TaskState::Succeeded,
            Some(&json!("new A")),
            None,
            &json!({}),
        )
        .unwrap();
    let saved = reopened.load_checkpoint("same-id").unwrap().unwrap();
    assert_eq!(
        CheckpointStore::validate_resume(&saved, "new", &ids).unwrap(),
        ["A"]
    );
    assert!(CheckpointStore::validate_resume(&saved, "old", &ids)
        .unwrap_err()
        .contains("plan changed"));
}

#[tokio::test]
async fn resume_after_parent_commit_recovers_child_and_join_dependency() {
    let dir = TempDir::new().unwrap();
    let store = CheckpointStore::new(Some(dir.path().to_owned())).unwrap();
    store.begin_new_run("spawn", "plan").unwrap();
    store
        .append_terminal(
            "spawn",
            Some("plan"),
            "parent",
            TaskState::Succeeded,
            Some(&json!("already finished")),
            None,
            &json!({"spawned": ["child"]}),
        )
        .unwrap();

    let saved = store.load_checkpoint("spawn").unwrap().unwrap();
    let known = HashSet::from(["parent".into(), "join".into()]);
    assert_eq!(saved.states["child"], "waiting");
    assert!(CheckpointStore::validate_resume(&saved, "plan", &known)
        .unwrap_err()
        .contains("dynamic task definitions are unavailable"));

    let mut child = DagNodeSpec::new("child");
    child.wire_into = vec!["join".into()];
    let mut parent = DagNodeSpec::new("parent");
    parent.spawn_tasks.push(child);
    let mut join = DagNodeSpec::new("join");
    join.depends_on.push("parent".into());
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().to_owned()),
    )
    .unwrap();
    let exec = fn_exec(|task, _, _| {
        Box::pin(async move {
            assert_ne!(task.id, "parent", "confirmed work must never be replayed");
            Ok(json!(task.id))
        })
    });
    let report = engine
        .run_workflow(
            "spawn",
            vec![parent, join],
            WorkflowRunOptions {
                resume: true,
                plan_signature: Some("plan".into()),
                ..Default::default()
            },
            exec,
        )
        .await
        .unwrap();
    assert_eq!(report.attempts["parent"], 0);
    assert_eq!(report.attempts["child"], 1);
    let join = report.graph.nodes.iter().find(|n| n.id == "join").unwrap();
    assert!(join.depends_on.contains(&"child".into()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graph_error_drains_started_handlers_before_releasing_workflow_id() {
    use tokio::sync::Notify;
    let drf = make_drf();
    let engine =
        NativeWorkflowEngine::new(drf.clone(), Arc::new(AtomicBool::new(true)), None).unwrap();
    let holding = Arc::new(Notify::new());
    let emitted = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let exec = fn_exec({
        let emitted = emitted.clone();
        let release = release.clone();
        move |task, _, _| {
            let (holding, emitted, release) = (holding.clone(), emitted.clone(), release.clone());
            Box::pin(async move {
                if task.id == "hold" {
                    holding.notify_one();
                    release.notified().await;
                    Ok(json!(true))
                } else {
                    holding.notified().await;
                    emitted.notify_one();
                    Ok(json!({"spawn_tasks":[{"id":"hold"}]}))
                }
            })
        }
    });
    let mut worker = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .run_workflow(
                    "drain",
                    vec![DagNodeSpec::new("hold"), DagNodeSpec::new("invalid")],
                    WorkflowRunOptions::default(),
                    exec,
                )
                .await
        }
    });
    emitted.notified().await;
    assert!(tokio::time::timeout(Duration::from_millis(80), &mut worker)
        .await
        .is_err());
    assert!(engine.graph_store().is_active("drain"));
    assert!(drf.get_or_create_agent("hold").allocated.cpu_milli > 0);
    release.notify_one();
    assert_eq!(
        worker.await.unwrap().unwrap_err(),
        "Dynamic spawn duplicate task id: 'hold'"
    );
    assert!(!engine.graph_store().is_active("drain"));
    assert_eq!(drf.get_or_create_agent("hold").allocated.cpu_milli, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_sibling_can_unblock_the_first_paused_agent() {
    let drf = make_drf();
    for id in ["first", "second"] {
        drf.pause_agent(id).unwrap();
    }
    let engine =
        NativeWorkflowEngine::new(drf.clone(), Arc::new(AtomicBool::new(true)), None).unwrap();
    let exec = fn_exec({
        let drf = drf.clone();
        move |task, _, _| {
            let drf = drf.clone();
            Box::pin(async move {
                if task.id == "second" {
                    drf.resume_agent("first").unwrap();
                }
                Ok(json!(true))
            })
        }
    });
    let run = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .run_workflow(
                    "resume-order",
                    vec![DagNodeSpec::new("first"), DagNodeSpec::new("second")],
                    WorkflowRunOptions {
                        admission_timeout: Duration::from_secs(2),
                        ..Default::default()
                    },
                    exec,
                )
                .await
        }
    });
    while engine.recent_graphs().is_empty() {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!run.is_finished());
    drf.resume_agent("second").unwrap();
    let report = run.await.unwrap().unwrap();
    assert_eq!(report.states["first"], "succeeded");
    assert_eq!(report.states["second"], "succeeded");
    assert_eq!(drf.used().cpu_milli, 0);
}

#[tokio::test]
async fn critical_path_prioritizes_longest_chain_and_tracks_deadline_met() {
    use aios_workflow::engine::SchedulingStrategy;

    let tmp = TempDir::new().unwrap();
    let drf = DRFAdmissionController::new(2000, 1024 * 1024 * 1024, 64, 1.0, 100, 100_000);
    let active = Arc::new(AtomicBool::new(true));
    let engine = NativeWorkflowEngine::new(drf, active, Some(tmp.path().to_path_buf())).unwrap();

    let with_dep = |id: &str, dep: &str| {
        let mut n = DagNodeSpec::new(id);
        n.depends_on = vec![dep.to_owned()];
        n
    };
    // Chain: long_a -> long_b -> long_c (depth 3 at long_a) vs short_leaf (depth 1)
    let tasks = vec![
        DagNodeSpec::new("short_leaf"),
        DagNodeSpec::new("long_a"),
        with_dep("long_b", "long_a"),
        with_dep("long_c", "long_b"),
    ];
    let order = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let exec = Arc::new({
        let order = Arc::clone(&order);
        move |task: DagNodeSpec, _up, _att| -> TaskFuture {
            let order = Arc::clone(&order);
            Box::pin(async move {
                order.lock().push(task.id.clone());
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok(json!(true))
            })
        }
    });
    let report = engine
        .run_workflow(
            "cp-order",
            tasks,
            WorkflowRunOptions {
                max_workers: 1,
                strategy: SchedulingStrategy::CriticalPath,
                deadline: Some(Duration::from_secs(5)),
                submitted_at: Some(std::time::Instant::now()),
                ..Default::default()
            },
            exec,
        )
        .await
        .unwrap();

    assert_eq!(order.lock()[0], "long_a");
    assert_eq!(report.strategy, SchedulingStrategy::CriticalPath);
    assert_eq!(report.deadline_met, Some(true));
    assert!(report.latency_ms >= 0.0);

    // Tight expired deadline flips deadline_met to Some(false)
    let tasks_late = vec![DagNodeSpec::new("only")];
    let late_exec = Arc::new(|_t: DagNodeSpec, _u, _a| -> TaskFuture {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            Ok(json!(true))
        })
    });
    let late_report = engine
        .run_workflow(
            "cp-late",
            tasks_late,
            WorkflowRunOptions {
                strategy: SchedulingStrategy::CriticalPath,
                deadline: Some(Duration::from_millis(5)),
                submitted_at: Some(std::time::Instant::now()),
                ..Default::default()
            },
            late_exec,
        )
        .await
        .unwrap();
    assert_eq!(late_report.deadline_met, Some(false));
}

#[tokio::test]
async fn workflow_context_refs_populated_and_purge_cleans_checkpoint() {
    use aios_workflow::engine::WorkflowContextHook;
    use parking_lot::Mutex;
    use std::collections::HashMap;

    struct MemHook(Mutex<HashMap<String, Value>>);
    impl WorkflowContextHook for MemHook {
        fn put(&self, _owner: &str, data: &Value, _auth: &[String]) -> Result<String, String> {
            let id = format!("ctx_{}", self.0.lock().len() + 1);
            self.0.lock().insert(id.clone(), data.clone());
            Ok(id)
        }
        fn build_budget_view(
            &self,
            id: &str,
            _reader: &str,
            _budget: usize,
        ) -> Result<Value, String> {
            Ok(json!({"ctx_id": id, "data": self.0.lock().get(id).cloned().unwrap_or(Value::Null)}))
        }
        fn grant_access(&self, _id: &str, _owner: &str, _target: &str) -> Result<(), String> {
            Ok(())
        }
    }

    let tmp = TempDir::new().unwrap();
    let drf = DRFAdmissionController::new(2000, 1024 * 1024 * 1024, 64, 1.0, 100, 100_000);
    let active = Arc::new(AtomicBool::new(true));
    let engine = NativeWorkflowEngine::new(drf, active, Some(tmp.path().to_path_buf()))
        .unwrap()
        .with_context_hook(Arc::new(MemHook(Mutex::new(HashMap::new()))));

    let mut leaf = DagNodeSpec::new("leaf");
    leaf.depends_on = vec!["root".to_owned()];
    let tasks = vec![DagNodeSpec::new("root"), leaf];
    let exec = Arc::new(
        |task: DagNodeSpec, up: std::collections::BTreeMap<String, Value>, _att| -> TaskFuture {
            Box::pin(async move {
                if task.id == "leaf" {
                    assert!(up.get("root").and_then(|v| v.get("ctx_id")).is_some());
                }
                Ok(json!({"ok": true}))
            })
        },
    );
    let report = engine
        .run_workflow("ctx-purge", tasks, WorkflowRunOptions::default(), exec)
        .await
        .unwrap();
    assert_eq!(report.context_refs.len(), 2);
    assert!(tmp.path().join("ctx-purge_checkpoint.json").is_file());
    assert!(engine
        .checkpoint_store()
        .purge_workflow("ctx-purge")
        .unwrap());
    assert!(!tmp.path().join("ctx-purge_checkpoint.json").exists());
}
