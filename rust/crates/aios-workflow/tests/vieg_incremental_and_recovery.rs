use aios_proto::{
    CapabilityHandle, ExecutionVersions, LeaseRecord, ReconcileDecision, SideEffectStatus,
};
use aios_scheduler::drf::DRFAdmissionController;
use aios_storage::side_effect_ledger::SideEffectLedger;
use aios_storage::vec_store::VecStore;
use aios_workflow::aeo::{CapabilityRegistry, CapabilityRevokeHook};
use aios_workflow::checkpoint::CheckpointSnapshot;
use aios_workflow::dag::{DagNodeSpec, TaskState};
use aios_workflow::engine::{
    LeaseBinder, NativeWorkflowEngine, NodeVerifier, TaskFuture, WorkflowRunOptions,
    WorkflowTaskExecutor,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

fn make_drf() -> DRFAdmissionController {
    DRFAdmissionController::new(8000, 2 * 1024 * 1024 * 1024, 128, 2.0, 1000, 5_000_000)
}

fn node(id: &str, agent: &str, deps: &[&str], payload: Value) -> DagNodeSpec {
    let mut spec = DagNodeSpec::new(id);
    spec.agent = Some(agent.to_owned());
    spec.depends_on = deps.iter().map(|d| (*d).to_owned()).collect();
    spec.query_data = Some(payload);
    spec.versions = Some(ExecutionVersions::default());
    spec
}

struct CountingVerifier {
    calls: AtomicUsize,
}

impl NodeVerifier for CountingVerifier {
    fn version(&self) -> &str {
        "v1"
    }

    fn verify(&self, spec: &DagNodeSpec, output: &Value) -> Result<String, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if output.get("node").and_then(Value::as_str) == Some(spec.id.as_str()) {
            Ok(format!("verified:{}", spec.id))
        } else {
            Err("verifier mismatch".to_owned())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_revision_reuses_unaffected_nodes_and_revalidates_every_hit() {
    let dir = tempdir().unwrap();
    let vec_store = Arc::new(VecStore::open(&dir.path().join("vec.sqlite3")).unwrap());
    let verifier = Arc::new(CountingVerifier {
        calls: AtomicUsize::new(0),
    });
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().join("cp")),
    )
    .unwrap()
    .with_vec_store(Arc::clone(&vec_store))
    .with_verifier(verifier.clone());

    // 3 branches x 3 stages = 9 nodes
    let make_plan = |b1_rev: i64| {
        vec![
            node("b1_s1", "a1", &[], json!({"rev": b1_rev})),
            node("b1_s2", "a2", &["b1_s1"], json!({"stage": 2})),
            node("b1_s3", "a3", &["b1_s2"], json!({"stage": 3})),
            node("b2_s1", "b1", &[], json!({"rev": 1})),
            node("b2_s2", "b2", &["b2_s1"], json!({"stage": 2})),
            node("b2_s3", "b3", &["b2_s2"], json!({"stage": 3})),
            node("b3_s1", "c1", &[], json!({"rev": 1})),
            node("b3_s2", "c2", &["b3_s1"], json!({"stage": 2})),
            node("b3_s3", "c3", &["b3_s2"], json!({"stage": 3})),
        ]
    };

    let exec_counts = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let exec_counts_clone = Arc::clone(&exec_counts);
    let executor = Arc::new(
        move |spec: DagNodeSpec, upstream: BTreeMap<String, Value>, _: u32| -> TaskFuture {
            let counts = Arc::clone(&exec_counts_clone);
            Box::pin(async move {
                *counts.lock().entry(spec.id.clone()).or_default() += 1;
                Ok(json!({
                    "node": spec.id,
                    "query": spec.query_data,
                    "upstream": upstream,
                }))
            })
        },
    );

    let r1 = engine
        .run_workflow(
            "wf-inc",
            make_plan(1),
            WorkflowRunOptions {
                tenant_id: "tenant_a".to_owned(),
                epoch: 1,
                min_valid_epoch: 1,
                incremental_revision: true,
                ..Default::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
    assert!(r1.vec_hits.is_empty());
    assert_eq!(exec_counts.lock().values().sum::<usize>(), 9);
    assert_eq!(verifier.calls.load(Ordering::SeqCst), 9);

    // Revise branch 1 (33% of graph); branches 2 & 3 must be 100% reused and revalidated!
    exec_counts.lock().clear();
    let r2 = engine
        .run_workflow(
            "wf-inc",
            make_plan(2),
            WorkflowRunOptions {
                resume: true,
                tenant_id: "tenant_a".to_owned(),
                epoch: 2,
                min_valid_epoch: 1,
                incremental_revision: true,
                ..Default::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

    assert_eq!(r2.vec_hits.len(), 6);
    for id in ["b2_s1", "b2_s2", "b2_s3", "b3_s1", "b3_s2", "b3_s3"] {
        assert!(r2.vec_hits.contains(&id.to_owned()), "missing vec hit {id}");
        assert!(!exec_counts.lock().contains_key(id), "re-executed {id}");
    }
    assert_eq!(exec_counts.lock().values().sum::<usize>(), 3);
    for id in ["b1_s1", "b1_s2", "b1_s3"] {
        assert_eq!(exec_counts.lock().get(id).copied(), Some(1));
    }
    // 9 from epoch 1 + 6 revalidations + 3 fresh runs in epoch 2 = 18
    assert_eq!(verifier.calls.load(Ordering::SeqCst), 18);

    // Tenant B must NOT hit Tenant A's VEC entries.
    exec_counts.lock().clear();
    let rb = engine
        .run_workflow(
            "wf-inc-b",
            make_plan(1),
            WorkflowRunOptions {
                tenant_id: "tenant_b".to_owned(),
                epoch: 1,
                min_valid_epoch: 1,
                incremental_revision: true,
                ..Default::default()
            },
            executor,
        )
        .await
        .unwrap();
    assert!(rb.vec_hits.is_empty());
    assert_eq!(exec_counts.lock().values().sum::<usize>(), 9);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn side_effect_ledger_and_require_manual_prevent_duplicate_side_effects() {
    let dir = tempdir().unwrap();
    let ledger = Arc::new(SideEffectLedger::open(&dir.path().join("se.sqlite3")).unwrap());
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().join("cp")),
    )
    .unwrap()
    .with_side_effect_ledger(Arc::clone(&ledger));

    let mut se_node = node("publish", "publisher", &[], json!({"artifact": "zip-1"}));
    se_node.side_effect_key = Some("pub-key-1".to_owned());
    let mut downstream = node("notify", "notifier", &["publish"], json!({}));
    downstream.idempotent = true;
    let sibling = node("audit", "auditor", &[], json!({}));
    let tasks = vec![se_node.clone(), downstream.clone(), sibling.clone()];

    // Simulate a crash right after side-effect prepare (before commit) with a running lease.
    ledger
        .prepare("pub-key-1", "t1", "wf-se", "publish", 1, "publish_zip")
        .unwrap();
    let mut snap = CheckpointSnapshot::new(
        "wf-se",
        Some(aios_workflow::engine::compute_plan_signature(&tasks).unwrap()),
    );
    snap.states.insert("publish".to_owned(), "running".to_owned());
    snap.states.insert("notify".to_owned(), "waiting".to_owned());
    snap.states.insert("audit".to_owned(), "waiting".to_owned());
    snap.attempts.insert("publish".to_owned(), 1);
    snap.leases.insert(
        "publish".to_owned(),
        LeaseRecord {
            lease_id: "wf-se:publish:1".to_owned(),
            workflow_id: "wf-se".to_owned(),
            task_id: "publish".to_owned(),
            agent: "publisher".to_owned(),
            attempt: 1,
            worker_pid: None,
            cgroup_path: None,
            started_at: 1.0,
            ttl_secs: 30.0,
            idempotent: false,
            tenant_id: "t1".to_owned(),
            epoch: 1,
            side_effect_key: Some("pub-key-1".to_owned()),
            capability_id: None,
        },
    );
    engine.checkpoint_store().save_full_snapshot(&snap).unwrap();

    // Live reconciliation must produce RequireManual for `publish` (NOT duplicate-run!),
    // isolate `notify`, and still execute unaffected sibling `audit`!
    let publish_runs = Arc::new(AtomicUsize::new(0));
    let publish_runs_c = Arc::clone(&publish_runs);
    let report = engine
        .run_workflow(
            "wf-se",
            tasks.clone(),
            WorkflowRunOptions {
                resume: true,
                reconcile_live: true,
                tenant_id: "t1".to_owned(),
                epoch: 1,
                ..Default::default()
            },
            Arc::new(move |spec: DagNodeSpec, _, _| -> TaskFuture {
                let runs = Arc::clone(&publish_runs_c);
                Box::pin(async move {
                    if spec.id == "publish" {
                        runs.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(json!({"ok": spec.id}))
                })
            }),
        )
        .await
        .unwrap();

    assert_eq!(publish_runs.load(Ordering::SeqCst), 0);
    assert_eq!(report.states["publish"], "manual_review");
    assert_eq!(report.states["notify"], "isolated_skipped");
    assert_eq!(report.states["audit"], "succeeded");
    assert!(matches!(
        report.reconcile_decisions.as_slice(),
        [(id, ReconcileDecision::RequireManual { .. })] if id == "publish"
    ));

    // Resolve manual review as Succeeded (committed externally) and verify side-effect ledger.
    engine
        .resolve_manual_task(
            "wf-se",
            "publish",
            TaskState::Succeeded,
            Some(json!({"zip": "sha-final"})),
            Some("pub-key-1"),
        )
        .await
        .unwrap();
    let rec = ledger.get("pub-key-1").unwrap().unwrap();
    assert_eq!(rec.status, SideEffectStatus::Committed);
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attach_running_observes_real_pid_and_cgroup_via_pidfd() {
    let Ok(cg_raw) = std::fs::read_to_string("/proc/self/cgroup") else {
        return;
    };
    let Some(rel_cg) = cg_raw
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "/")
    else {
        return;
    };
    let cg_dir = format!("/sys/fs/cgroup{rel_cg}");
    if !std::path::Path::new(&cg_dir).join("cgroup.events").exists() {
        return;
    }

    let dir = tempdir().unwrap();
    let ledger = Arc::new(SideEffectLedger::open(&dir.path().join("se.sqlite3")).unwrap());
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().join("cp")),
    )
    .unwrap()
    .with_side_effect_ledger(Arc::clone(&ledger));

    let mut task = node("worker", "runner", &[], json!({}));
    task.side_effect_key = Some("live-effect-1".to_owned());
    let tasks = vec![task];

    // Spawn a real short-lived subprocess in our readable cgroup and bind its PID to the WAL lease.
    let mut child = Command::new("/bin/sleep").arg("0.15").spawn().unwrap();
    let pid = child.id();
    let plan_sig = aios_workflow::engine::compute_plan_signature(&tasks).unwrap();
    let base_lease = LeaseRecord {
        lease_id: "wf-attach:worker:1".to_owned(),
        workflow_id: "wf-attach".to_owned(),
        task_id: "worker".to_owned(),
        agent: "runner".to_owned(),
        attempt: 1,
        worker_pid: None,
        cgroup_path: None,
        started_at: 1.0,
        ttl_secs: 10.0,
        idempotent: false,
        tenant_id: "t1".to_owned(),
        epoch: 1,
        side_effect_key: Some("live-effect-1".to_owned()),
        capability_id: None,
    };
    let mut snap = CheckpointSnapshot::new("wf-attach", Some(plan_sig));
    snap.states.insert("worker".to_owned(), "running".to_owned());
    snap.attempts.insert("worker".to_owned(), 1);
    let mut live_lease = base_lease;
    live_lease.worker_pid = Some(pid);
    live_lease.cgroup_path = Some(cg_dir);
    snap.leases.insert("worker".to_owned(), live_lease);
    engine.checkpoint_store().save_full_snapshot(&snap).unwrap();
    ledger
        .prepare("live-effect-1", "t1", "wf-attach", "worker", 1, "side")
        .unwrap();
    ledger.commit("live-effect-1", "digest-from-live-worker").unwrap();

    // Reconcile while the child PID is still running -> AttachRunning fires and adopts commit!
    let report = engine
        .reconcile_workflow("wf-attach", &tasks, &HashSet::new(), Duration::from_secs(3))
        .await
        .unwrap();
    let _ = child.wait();
    assert!(matches!(
        report.reconciled.as_slice(),
        [(id, ReconcileDecision::AttachRunning { pid: observed_pid })]
        if id == "worker" && *observed_pid == pid
    ));
    let loaded = engine
        .checkpoint_store()
        .load_checkpoint("wf-attach")
        .unwrap()
        .unwrap();
    assert_eq!(loaded.states["worker"], "succeeded");
}

struct TestRevokeHook {
    revoked_ids: Mutex<Vec<String>>,
}

impl CapabilityRevokeHook for TestRevokeHook {
    fn on_revoke(&self, handle: &CapabilityHandle) -> Result<(), String> {
        self.revoked_ids.lock().push(handle.handle_id.clone());
        Ok(())
    }
}

struct BinderExec {
    seen_pid: AtomicBool,
}

impl WorkflowTaskExecutor for BinderExec {
    fn bind_lease(&self, _workflow_id: &str, _task_id: &str, binder: LeaseBinder) {
        if binder.record_live(std::process::id(), None).is_ok() {
            self.seen_pid.store(true, Ordering::SeqCst);
        }
    }

    fn execute(&self, spec: DagNodeSpec, _: BTreeMap<String, Value>, _: u32) -> TaskFuture {
        Box::pin(async move { Ok(json!({"ok": spec.id})) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_registry_issues_binds_and_revokes_tenant_epoch() {
    let dir = tempdir().unwrap();
    let hook = Arc::new(TestRevokeHook {
        revoked_ids: Mutex::new(Vec::new()),
    });
    let registry = CapabilityRegistry::new().with_hook(hook.clone());
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().join("cp")),
    )
    .unwrap()
    .with_capability_registry(registry.clone());

    let exec = Arc::new(BinderExec {
        seen_pid: AtomicBool::new(false),
    });
    let report = engine
        .run_workflow(
            "wf-cap",
            vec![node("t1", "agent1", &[], json!({}))],
            WorkflowRunOptions {
                tenant_id: "tenant_x".to_owned(),
                epoch: 2,
                ..Default::default()
            },
            exec.clone(),
        )
        .await
        .unwrap();
    assert!(exec.seen_pid.load(Ordering::SeqCst));
    assert_eq!(report.capability_handles.len(), 1);
    assert_eq!(report.capability_handles[0].pid, Some(std::process::id()));

    let revoked = registry.revoke_tenant_epoch("tenant_x", 2).unwrap();
    assert_eq!(revoked.len(), 1);
    assert!(!registry.is_active(&revoked[0].handle_id));
    assert_eq!(hook.revoked_ids.lock().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_spawn_self_contained_node_reuses_vec_in_incremental_revision() {
    let dir = tempdir().unwrap();
    let vec_store = Arc::new(VecStore::open(&dir.path().join("vec.sqlite3")).unwrap());
    let engine = NativeWorkflowEngine::new(
        make_drf(),
        Arc::new(AtomicBool::new(true)),
        Some(dir.path().join("cp")),
    )
    .unwrap()
    .with_vec_store(Arc::clone(&vec_store));

    let exec_counts = Arc::new(Mutex::new(HashMap::<String, usize>::new()));
    let exec_counts_c = Arc::clone(&exec_counts);
    let executor = Arc::new(
        move |spec: DagNodeSpec, _: BTreeMap<String, Value>, _: u32| -> TaskFuture {
            let counts = Arc::clone(&exec_counts_c);
            Box::pin(async move {
                *counts.lock().entry(spec.id.clone()).or_default() += 1;
                if spec.id == "planner" {
                    let mut child = node("patch_pricing", "file_patcher", &[], json!({"file": "pricing.py"}));
                    child.self_contained_key = true;
                    child.wire_into = vec!["join".to_owned()];
                    return Ok(json!({
                        "planned": true,
                        "spawn_tasks": [child],
                    }));
                }
                Ok(json!({"node": spec.id, "ok": true}))
            })
        },
    );

    let stage1 = vec![
        node("planner", "planner", &[], json!({"stage": 1})),
        node("join", "reviewer", &["planner"], json!({"stage": 1})),
    ];
    let rep1 = engine
        .run_workflow(
            "wf_dyn_sc_1",
            stage1,
            WorkflowRunOptions {
                tenant_id: "t_dyn_sc".to_owned(),
                epoch: 1,
                min_valid_epoch: 1,
                ..Default::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
    assert_eq!(rep1.states.get("patch_pricing").map(String::as_str), Some("succeeded"));
    assert_eq!(exec_counts.lock().get("patch_pricing").copied(), Some(1));

    // Stage 2: static node under a DIFFERENT parent ("inspector") with identical self-contained payload hits VEC!
    let mut static_child = node("patch_pricing", "file_patcher", &["inspector"], json!({"file": "pricing.py"}));
    static_child.self_contained_key = true;
    let stage2 = vec![
        node("inspector", "inspector", &[], json!({"stage": 2})),
        static_child.clone(),
        node("join", "reviewer", &["patch_pricing"], json!({"stage": 2})),
    ];
    let rep2 = engine
        .run_workflow(
            "wf_dyn_sc_2",
            stage2,
            WorkflowRunOptions {
                tenant_id: "t_dyn_sc".to_owned(),
                epoch: 2,
                min_valid_epoch: 1,
                incremental_revision: true,
                ..Default::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
    assert!(rep2.vec_hits.contains(&"patch_pricing".to_owned()), "vec_hits={:?}", rep2.vec_hits);
    assert_eq!(exec_counts.lock().get("patch_pricing").copied(), Some(1));

    // Stage 3: min_valid_epoch=3 rejects stale epoch-1 entry cleanly!
    let rep3 = engine
        .run_workflow(
            "wf_dyn_sc_3",
            vec![
                node("inspector", "inspector", &[], json!({"stage": 3})),
                static_child,
            ],
            WorkflowRunOptions {
                tenant_id: "t_dyn_sc".to_owned(),
                epoch: 3,
                min_valid_epoch: 3,
                incremental_revision: true,
                ..Default::default()
            },
            executor,
        )
        .await
        .unwrap();
    assert!(!rep3.vec_hits.contains(&"patch_pricing".to_owned()));
    assert_eq!(exec_counts.lock().get("patch_pricing").copied(), Some(2));
    assert!(vec_store.audit_log(Some("t_dyn_sc"), 20).unwrap().iter().any(|e| e["event"] == "stale_rejected"));
}
