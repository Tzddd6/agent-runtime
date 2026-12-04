use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aios_scheduler::context::SimpleContextStore;
use aios_scheduler::drf::{AdmitOutcome, AgentState, DRFAdmissionController, DrfFairHeap};
use aios_scheduler::error::SchedulerError;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{
    NativeCloudGate, NativeSchedulerEngine, NativeSyscallTracker, SchedulerPolicy, SyscallOutcome,
    SyscallTarget,
};

#[test]
fn test_error_messages_match_python() {
    assert_eq!(
        SchedulerError::InvalidBudgetCharge.to_string(),
        "Budget charges must be nonnegative integers"
    );
    assert_eq!(
        SchedulerError::AgentInactive("paused".into()).to_string(),
        "Agent is paused"
    );
    assert_eq!(
        SchedulerError::AgentCannotExecute {
            agent: "a1".into(),
            state: "terminated".into()
        }
        .to_string(),
        "Agent 'a1' is terminated and cannot execute syscalls"
    );
    assert_eq!(
        SchedulerError::TerminatedTransition {
            agent: "a1".into(),
            target: "ready".into()
        }
        .to_string(),
        "Terminated agent 'a1' cannot transition to 'ready'"
    );
    assert_eq!(
        SchedulerError::AgentNotFound("missing".into()).to_string(),
        "Agent 'missing' not found"
    );
    assert_eq!(
        SchedulerError::AgentTerminatedZh.to_string(),
        "Agent 已终止"
    );
    assert_eq!(
        SchedulerError::GlobalModelCallsExceeded.to_string(),
        "Global kernel model call budget exceeded"
    );
    assert_eq!(
        SchedulerError::GlobalTokensExceeded.to_string(),
        "Global kernel output token budget exceeded"
    );
    assert_eq!(
        SchedulerError::AgentModelCallsExceeded {
            agent: "a1".into(),
            limit: 10
        }
        .to_string(),
        "Agent 'a1' model call budget (10) exceeded"
    );
    assert_eq!(
        SchedulerError::AgentTokensExceeded {
            agent: "a1".into(),
            limit: 500
        }
        .to_string(),
        "Agent 'a1' token budget (500) exceeded"
    );
    assert_eq!(
        SchedulerError::ReservationExceedsCapacity.to_string(),
        "Resource reservation exceeds available capacity or Agent concurrency"
    );
    assert_eq!(
        SchedulerError::EmptyCandidates.to_string(),
        "Cannot select from empty candidate list"
    );
    assert_eq!(
        SchedulerError::SchedulerStopped.to_string(),
        "Scheduler stopped"
    );
    assert_eq!(
        SchedulerError::AdmissionTimeout.to_string(),
        "Workflow resource admission timed out"
    );
}

#[test]
fn test_resource_vector_ops() {
    let def = ResourceVector::default();
    assert_eq!(def.cpu_milli, 250);
    assert_eq!(def.memory_bytes, 64 * 1024 * 1024);
    assert_eq!(def.pids, 4);

    let zero = ResourceVector::zero();
    assert!(zero.fits_within(&def));
    assert!(!def.fits_within(&zero));

    let a = ResourceVector::new(100, 200, 2);
    let b = ResourceVector::new(150, 100, 1);
    assert_eq!(a.checked_add(&b), Some(ResourceVector::new(250, 300, 3)));
    assert_eq!(a.saturating_sub(&b), ResourceVector::new(0, 100, 1));

    let max = ResourceVector::new(u64::MAX, 1, 1);
    assert_eq!(max.checked_add(&ResourceVector::new(1, 0, 0)), None);
}

#[test]
fn test_drf_dominant_share_fair_selection_and_snapshot() {
    let drf = DRFAdmissionController::new(4000, 1024, 100, 2.0, 1000, 2_000_000);
    // Clamp check on zero budgets
    let clamped = DRFAdmissionController::new(0, 0, 0, 1.0, 10, 100);
    assert_eq!(clamped.capacity(), ResourceVector::new(1, 1, 1));

    // heavy_cpu: 2000 / 4000 = 0.50
    drf.acquire("heavy", Some(ResourceVector::new(2000, 128, 5)))
        .unwrap();
    // light_mem: 256 / 1024 = 0.25
    drf.acquire("light", Some(ResourceVector::new(100, 256, 5)))
        .unwrap();

    let idx = drf
        .select_next_index(&[("heavy", 10.0), ("light", 10.0)], 10.5)
        .unwrap();
    assert_eq!(idx, 1);

    // Same share, earlier created_at wins
    let idx_tie = drf
        .select_next_index(&[("fresh_a", 10.0), ("fresh_b", 5.0)], 10.5)
        .unwrap();
    assert_eq!(idx_tie, 1);

    // Empty candidates error
    assert_eq!(
        drf.select_next_index(&[], 10.0),
        Err(SchedulerError::EmptyCandidates)
    );

    // DrfFairHeap ordering
    let mut heap = DrfFairHeap::new();
    heap.push("heavy_fresh", 0.5, 100, false);
    heap.push("light_fresh", 0.1, 200, false);
    heap.push("heavy_aged", 0.9, 50, true);
    heap.push("tie_second", 0.1, 200, false);
    assert_eq!(heap.pop(), Some("heavy_aged"));
    assert_eq!(heap.pop(), Some("light_fresh"));
    assert_eq!(heap.pop(), Some("tie_second"));
    assert_eq!(heap.pop(), Some("heavy_fresh"));
    assert_eq!(heap.pop(), None);

    // Snapshot schema & 4-decimal rounding
    drf.acquire("round_agent", Some(ResourceVector::new(1, 0, 0)))
        .unwrap();
    // 1 / 4000 = 0.00025 -> rounded to 4 decimals = 0.0003 (or 0.0002 depending on half-even/half-up)
    let drf3 = DRFAdmissionController::new(3000, 1000, 100, 2.0, 100, 10_000);
    drf3.acquire("r", Some(ResourceVector::new(1000, 0, 0)))
        .unwrap();
    let snap = drf3.snapshot();
    assert_eq!(snap["capacity"]["cpu_milli"], 3000);
    assert_eq!(snap["used"]["cpu_milli"], 1000);
    assert_eq!(
        snap["global_output_tokens"]["accounting"],
        "reserved_ceiling"
    );
    assert_eq!(snap["agents"]["r"]["dominant_share"], 0.3333);
    assert_eq!(snap["agents"]["r"]["state"], "running");
}

#[test]
fn test_drf_aging_starvation_prevention() {
    let drf = DRFAdmissionController::new(4000, 1024, 100, 2.0, 1000, 2_000_000);
    drf.acquire("starved_heavy", Some(ResourceVector::new(3000, 0, 0)))
        .unwrap();

    // Not aged yet: light agent (0.0 share) wins
    let idx_before = drf
        .select_next_index(&[("starved_heavy", 9.0), ("fresh_light", 10.0)], 10.5)
        .unwrap();
    assert_eq!(idx_before, 1);

    // Aged (12.0 - 9.0 = 3.0 >= 2.0): starved_heavy wins over fresh_light
    let idx_after = drf
        .select_next_index(&[("starved_heavy", 9.0), ("fresh_light", 11.5)], 12.0)
        .unwrap();
    assert_eq!(idx_after, 0);
}

#[test]
fn test_atomic_admission_and_concurrency() {
    let drf = DRFAdmissionController::new(500, 1024 * 1024, 10, 2.0, 100, 10_000);
    drf.register_agent(
        "worker",
        4,
        100,
        10_000,
        Some(ResourceVector::new(500, 1024 * 1024, 10)),
    );

    // Oversized request rejected immediately
    let huge = ResourceVector::new(501, 100, 1);
    assert_eq!(
        drf.try_admit_and_acquire("worker", Some(huge)),
        AdmitOutcome::RejectedExceedsCapacity
    );

    // 16 threads racing for 2 slots of 250 cpu_milli each (capacity 500)
    let req = ResourceVector::new(250, 1024, 1);
    let admitted = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..16 {
        let drf_c = drf.clone();
        let adm_c = Arc::clone(&admitted);
        handles.push(std::thread::spawn(move || {
            if let AdmitOutcome::Admitted(_) = drf_c.try_admit_and_acquire("worker", Some(req)) {
                adm_c.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(admitted.load(Ordering::Relaxed), 2);
    assert_eq!(drf.used(), ResourceVector::new(500, 2048, 2));
    assert_eq!(
        drf.try_admit_and_acquire("worker", Some(req)),
        AdmitOutcome::WaitCapacity
    );

    drf.release("worker", req);
    drf.release("worker", req);
    assert_eq!(drf.used(), ResourceVector::zero());
    assert_eq!(drf.get_agent("worker").unwrap().state, AgentState::Ready);
}

#[test]
fn test_429_budget_enforcement_and_atomicity() {
    let drf = DRFAdmissionController::new(4000, 1024 * 1024, 128, 2.0, 3, 500);
    drf.register_agent("a1", 4, 2, 300, None);
    drf.register_agent("a2", 4, 5, 500, None);

    drf.consume_model_budget("a1", 1, 150).unwrap();
    // Fails on agent token limit (150 + 200 = 350 > 300); global must NOT be mutated!
    let err = drf.consume_model_budget("a1", 1, 200).unwrap_err();
    assert_eq!(
        err,
        SchedulerError::AgentTokensExceeded {
            agent: "a1".into(),
            limit: 300
        }
    );
    assert_eq!(drf.global_model_calls_used(), 1);
    assert_eq!(drf.global_tokens_used(), 150);

    // Exhaust a1 calls (max 2)
    drf.consume_model_budget("a1", 1, 50).unwrap();
    assert_eq!(
        drf.consume_model_budget("a1", 1, 0),
        Err(SchedulerError::AgentModelCallsExceeded {
            agent: "a1".into(),
            limit: 2
        })
    );

    // Global calls limit (3)
    drf.consume_model_budget("a2", 1, 100).unwrap();
    assert_eq!(
        drf.consume_model_budget("a2", 1, 0),
        Err(SchedulerError::GlobalModelCallsExceeded)
    );

    // Global tokens limit (500) with calls=0
    assert_eq!(
        drf.consume_model_budget("a2", 0, 250),
        Err(SchedulerError::GlobalTokensExceeded)
    );

    // Token usage recording
    drf.record_token_usage("a1", 42, 99);
    let a1 = drf.get_agent("a1").unwrap();
    assert_eq!(a1.input_tokens_used, 42);
    assert_eq!(a1.output_tokens_used, 99);

    // Budget enforcement in engine (429 status mapping)
    let drf_eng = drf.clone();
    let engine = NativeSchedulerEngine::with_sync_executor(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::ZERO,
            cloud_concurrency: 4,
        },
        drf_eng.clone(),
        move |info| match drf_eng.consume_model_budget(&info.agent_name, 1, 100) {
            Ok(()) => SyscallOutcome::ok(serde_json::json!({"ok": true})),
            Err(e) => SyscallOutcome::error(429, e.to_string()),
        },
    );
    engine.start();
    let out = engine
        .submit_and_wait(
            "a2",
            SyscallTarget::Llm,
            false,
            Some(ResourceVector::new(100, 1024, 1)),
            None,
        )
        .unwrap();
    assert_eq!(out.status_code, 429);
    assert!(out
        .error
        .unwrap()
        .contains("Global kernel model call budget exceeded"));
    engine.stop();
}

#[tokio::test]
async fn test_pause_resume_and_admission_timeout() {
    let drf = DRFAdmissionController::default();
    assert_eq!(
        drf.set_existing_agent_paused("ghost", true),
        Err(SchedulerError::AgentNotFound("ghost".into()))
    );

    drf.pause_agent("p1").unwrap();
    assert_eq!(
        drf.try_admit_and_acquire("p1", None),
        AdmitOutcome::WaitPaused
    );
    assert_eq!(
        drf.consume_model_budget("p1", 1, 10),
        Err(SchedulerError::AgentInactive("paused".into()))
    );

    let active = Arc::new(AtomicBool::new(true));

    // Timeout while paused (blocking)
    let res_to = drf.wait_for_admit_blocking("p1", None, Duration::from_millis(20), &active);
    assert_eq!(res_to, Err(SchedulerError::AdmissionTimeout));

    // Timeout while paused (async)
    let res_to_async = drf
        .wait_for_admit_async("p1", None, Duration::from_millis(20), &active)
        .await;
    assert_eq!(res_to_async, Err(SchedulerError::AdmissionTimeout));

    // Wake immediately on resume (async)
    let drf_res = drf.clone();
    let active_c = Arc::clone(&active);
    let waiter = tokio::spawn(async move {
        drf_res
            .wait_for_admit_async("p1", None, Duration::from_secs(2), &active_c)
            .await
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(
        drf.set_existing_agent_paused("p1", false),
        Ok("ready".into())
    );
    let outcome = waiter.await.unwrap().unwrap();
    assert!(matches!(outcome, AdmitOutcome::Admitted(_)));
    if let AdmitOutcome::Admitted(v) = outcome {
        drf.release("p1", v);
    }

    // Wake with SchedulerStopped when active becomes false
    drf.pause_agent("p1").unwrap();
    let drf_stop = drf.clone();
    let active_stop = Arc::new(AtomicBool::new(true));
    let active_stop_c = Arc::clone(&active_stop);
    let handle = std::thread::spawn(move || {
        drf_stop.wait_for_admit_blocking("p1", None, Duration::from_secs(5), &active_stop_c)
    });
    std::thread::sleep(Duration::from_millis(15));
    active_stop.store(false, Ordering::Release);
    drf.notify_waiters();
    assert_eq!(
        handle.join().unwrap(),
        Err(SchedulerError::SchedulerStopped)
    );
}

#[test]
fn test_irreversible_terminate_and_in_flight_retention() {
    let drf = DRFAdmissionController::default();
    let req = ResourceVector::new(500, 1024, 2);
    drf.acquire("t1", Some(req)).unwrap();
    drf.set_agent_cgroup_slices(
        "t1",
        vec![
            serde_json::json!({"slice": "s1"}),
            serde_json::json!({"slice": "s2"}),
        ],
    );

    let (acb, old_slices) = drf.terminate_agent("t1").unwrap();
    assert_eq!(acb.state, AgentState::Terminated);
    assert_eq!(old_slices.len(), 2);
    assert!(acb.cgroup_slices.is_empty());
    // Used & allocated retained until in-flight task calls release()
    assert_eq!(drf.used(), req);
    assert_eq!(drf.get_agent("t1").unwrap().allocated, req);

    // Idempotent terminate does not duplicate state_history
    let (acb2, slices2) = drf.terminate_agent("t1").unwrap();
    assert!(slices2.is_empty());
    assert_eq!(
        acb2.state_history
            .iter()
            .filter(|s| s.as_str() == "terminated")
            .count(),
        1
    );

    // Irreversible checks
    assert_eq!(
        drf.resume_agent("t1").unwrap_err(),
        SchedulerError::TerminatedTransition {
            agent: "t1".into(),
            target: "running".into()
        }
    );
    assert_eq!(
        drf.set_existing_agent_paused("t1", false),
        Err(SchedulerError::AgentTerminatedZh)
    );
    assert_eq!(
        drf.acquire("t1", None),
        Err(SchedulerError::AgentCannotExecute {
            agent: "t1".into(),
            state: "terminated".into()
        })
    );
    assert_eq!(
        drf.try_admit_and_acquire("t1", None),
        AdmitOutcome::RejectedTerminated
    );

    // Release in-flight task
    drf.release("t1", req);
    assert_eq!(drf.used(), ResourceVector::zero());
    assert_eq!(drf.get_agent("t1").unwrap().state, AgentState::Terminated);
}

#[test]
fn test_quarantine_retention() {
    let drf = DRFAdmissionController::default();
    let engine = NativeSchedulerEngine::new(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::ZERO,
            cloud_concurrency: 4,
        },
        drf.clone(),
    );
    engine.start();
    engine.quarantine_agent("suspect");

    let req = ResourceVector::new(300, 4096, 2);
    let out = engine
        .submit_and_wait("suspect", SyscallTarget::Tool, false, Some(req), None)
        .unwrap();
    assert_eq!(out.status_code, 200);
    // Quarantined agent retains resources after syscall exits
    assert_eq!(drf.used(), req);
    assert_eq!(drf.get_agent("suspect").unwrap().allocated, req);

    engine.unquarantine_agent("suspect");
    let out2 = engine
        .submit_and_wait("clean", SyscallTarget::Tool, false, Some(req), None)
        .unwrap();
    assert_eq!(out2.status_code, 200);
    // Clean agent released its req, suspect's req remains retained
    assert_eq!(drf.used(), req);

    engine.stop();
    // stop() resets drf.used
    assert_eq!(drf.used(), ResourceVector::zero());
}

#[tokio::test]
async fn test_cloud_zero_wait_and_8_concurrency() {
    let drf = DRFAdmissionController::new(100_000, 1024 * 1024 * 1024, 1024, 2.0, 1000, 2_000_000);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let in_flight_c = Arc::clone(&in_flight);
    let max_seen_c = Arc::clone(&max_seen);

    // Huge batch_interval (500ms) proves cloud path does ZERO batch wait!
    let engine = NativeSchedulerEngine::with_async_executor(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::from_millis(500),
            cloud_concurrency: 8,
        },
        drf,
        move |_| {
            let in_f = Arc::clone(&in_flight_c);
            let max_s = Arc::clone(&max_seen_c);
            async move {
                let cur = in_f.fetch_add(1, Ordering::SeqCst) + 1;
                max_s.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                in_f.fetch_sub(1, Ordering::SeqCst);
                SyscallOutcome::ok(serde_json::json!({"cloud": true}))
            }
        },
    );
    engine.start();

    let start = Instant::now();
    let mut rxs = Vec::with_capacity(16);
    for i in 0..16 {
        let rx = engine
            .submit_async(
                format!("agent_{i}"),
                SyscallTarget::Llm,
                true,
                Some(ResourceVector::new(10, 10, 1)),
                None,
            )
            .unwrap();
        rxs.push(rx);
    }
    for rx in rxs {
        let out = rx.await.unwrap();
        assert_eq!(out.status_code, 200);
    }
    let elapsed = start.elapsed();
    assert_eq!(max_seen.load(Ordering::SeqCst), 8);
    assert!(
        elapsed < Duration::from_millis(350),
        "cloud requests waited on batch_interval: {elapsed:?}"
    );
    engine.stop();

    // Also test NativeCloudGate directly
    let gate = NativeCloudGate::new(2);
    assert_eq!(gate.max_concurrency(), 2);
    assert!(gate.acquire_slot());
    assert!(gate.acquire_slot());
    assert_eq!(gate.in_flight(), 2);

    let gate_w = gate.clone();
    let waiter = std::thread::spawn(move || gate_w.acquire_slot());
    std::thread::sleep(Duration::from_millis(15));
    gate.stop();
    assert!(!waiter.join().unwrap());
    gate.release_slot();
    gate.release_slot();
    gate.reset_active(true);
    assert!(gate.acquire_slot());
    gate.release_slot();
}

#[tokio::test]
async fn test_local_batching_with_drf_ordering() {
    let drf = DRFAdmissionController::new(4000, 1024 * 1024, 128, 2.0, 1000, 2_000_000);
    // Give heavy_agent a high dominant_share before submitting batch
    drf.acquire("heavy", Some(ResourceVector::new(2000, 0, 0)))
        .unwrap();

    let order = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let order_c = Arc::clone(&order);

    let engine = NativeSchedulerEngine::with_sync_executor(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::from_millis(30),
            cloud_concurrency: 8,
        },
        drf.clone(),
        move |info| {
            order_c.lock().push(info.agent_name);
            SyscallOutcome::ok(serde_json::Value::Null)
        },
    );
    engine.start();

    let rx1 = engine
        .submit_async(
            "heavy",
            SyscallTarget::Llm,
            false,
            Some(ResourceVector::new(100, 0, 0)),
            None,
        )
        .unwrap();
    let rx2 = engine
        .submit_async(
            "light",
            SyscallTarget::Llm,
            false,
            Some(ResourceVector::new(100, 0, 0)),
            None,
        )
        .unwrap();

    assert_eq!(rx1.await.unwrap().status_code, 200);
    assert_eq!(rx2.await.unwrap().status_code, 200);
    // "light" (dominant_share 0.0) must execute before "heavy" (0.5)
    assert_eq!(
        *order.lock(),
        vec!["light".to_string(), "heavy".to_string()]
    );

    engine.stop();
}

#[test]
fn test_rr_preemption_and_restart_without_stale_sentinel() {
    // 1. Direct SimpleContextStore slice preemption & restoration
    let store = SimpleContextStore::new();
    let tokens: Vec<String> = vec!["A", "B", "C", "D", "E"]
        .into_iter()
        .map(String::from)
        .collect();
    let (partial, fin1) = store.save_slice(
        7,
        "mock",
        vec![],
        &tokens,
        Some(Duration::from_millis(8)),
        Duration::from_millis(5),
    );
    assert!(!fin1);
    assert!(!partial.is_empty());
    assert!(store.check_restoration(7));
    assert!(store.load_context(7).unwrap().cursor < tokens.len());

    let (full, fin2) = store.save_slice(7, "mock", vec![], &tokens, None, Duration::ZERO);
    assert!(fin2);
    assert_eq!(full, "ABCDE");
    assert!(!store.check_restoration(7));

    // 2. NativeSchedulerEngine RR policy + stop() -> start() restart without stale sentinel
    let drf = DRFAdmissionController::default();
    let ctx_store = SimpleContextStore::new();
    let ctx_exec = ctx_store.clone();
    let engine = NativeSchedulerEngine::with_sync_executor(
        SchedulerPolicy::Rr {
            time_slice: Duration::from_millis(8),
        },
        drf,
        move |info| {
            let tokens: Vec<String> = vec!["hello ", "world", "!"]
                .into_iter()
                .map(String::from)
                .collect();
            let (text, finished) = ctx_exec.save_slice(
                100,
                "rr-model",
                vec![],
                &tokens,
                info.time_limit,
                Duration::from_millis(6),
            );
            SyscallOutcome {
                status_code: 200,
                payload: serde_json::json!({"text": text}),
                error: None,
                finished,
                waiting_time_s: 0.0,
                turnaround_time_s: 0.0,
            }
        },
    );

    engine.start();
    let s1 = engine
        .submit_and_wait("rr_agent", SyscallTarget::Llm, false, None, None)
        .unwrap();
    assert!(!s1.finished);

    // Stop and restart twice to prove zero stale sentinels remain
    engine.stop();
    engine.start();
    engine.stop();
    engine.start();

    let s2 = engine
        .submit_and_wait(
            "rr_agent",
            SyscallTarget::Llm,
            false,
            None,
            Some(Duration::from_secs(1)),
        )
        .unwrap();
    assert!(s2.finished);
    assert_eq!(s2.payload["text"], "hello world!");
    engine.stop();
}

#[tokio::test]
async fn test_stop_drains_with_503_and_resets_used() {
    let drf = DRFAdmissionController::default();
    let gate = Arc::new(AtomicBool::new(false));
    let gate_c = Arc::clone(&gate);

    let engine = NativeSchedulerEngine::with_async_executor(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::ZERO,
            cloud_concurrency: 1,
        },
        drf.clone(),
        move |_| {
            let g = Arc::clone(&gate_c);
            async move {
                while !g.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                SyscallOutcome::ok(serde_json::Value::Null)
            }
        },
    );
    engine.start();

    // First request blocks the serial Memory worker
    let rx_first = engine
        .submit_async("a1", SyscallTarget::Memory, false, None, None)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Subsequent requests sit queued in the Memory flume channel
    let rx_q1 = engine
        .submit_async("a1", SyscallTarget::Memory, false, None, None)
        .unwrap();
    let rx_q2 = engine
        .submit_async("a1", SyscallTarget::Storage, false, None, None)
        .unwrap();

    // Let first complete right as stop() runs
    gate.store(true, Ordering::Release);
    engine.stop();

    let _ = rx_first.await.unwrap();
    let o1 = rx_q1.await.unwrap();
    assert_eq!(o1.status_code, 503);
    assert_eq!(o1.error.as_deref(), Some("Scheduler stopped"));
    let _ = rx_q2.await.unwrap();

    assert_eq!(drf.used(), ResourceVector::zero());
    assert_eq!(
        engine
            .submit_async("a1", SyscallTarget::Memory, false, None, None)
            .unwrap_err(),
        SchedulerError::SchedulerStopped
    );
}

#[test]
fn test_multi_kernel_isolation() {
    let drf_a = DRFAdmissionController::default();
    let drf_b = DRFAdmissionController::default();

    let eng_a = NativeSchedulerEngine::new(SchedulerPolicy::default(), drf_a.clone());
    let eng_b = NativeSchedulerEngine::new(SchedulerPolicy::default(), drf_b.clone());
    eng_a.start();
    eng_b.start();

    eng_a.quarantine_agent("shared_name");
    drf_a.pause_agent("paused_in_a").unwrap();
    eng_a
        .submit_and_wait("shared_name", SyscallTarget::Tool, false, None, None)
        .unwrap();
    assert_ne!(drf_a.used(), ResourceVector::zero());

    // Kernel B is completely isolated
    assert_eq!(drf_b.used(), ResourceVector::zero());
    assert!(drf_b.get_agent("paused_in_a").is_none());
    let out_b = eng_b
        .submit_and_wait("paused_in_a", SyscallTarget::Tool, false, None, None)
        .unwrap();
    assert_eq!(out_b.status_code, 200);
    assert_eq!(drf_b.used(), ResourceVector::zero());
    assert_eq!(eng_b.tracker().current_id(), 1);
    assert_eq!(eng_a.tracker().current_id(), 1);

    eng_a.stop();
    eng_b.stop();
}

#[test]
fn test_tracker_history_limits() {
    let tracker = NativeSyscallTracker::with_capacity(3);
    assert_eq!(tracker.current_id(), 0);
    assert_eq!(tracker.next_id(), 1);
    assert_eq!(tracker.next_id(), 2);
    assert_eq!(tracker.current_id(), 2);

    tracker.record(serde_json::json!({"id": 1}));
    tracker.record(serde_json::json!({"id": 2}));
    tracker.record(serde_json::json!({"id": 3}));
    tracker.record(serde_json::json!({"id": 4}));

    assert_eq!(tracker.len(), 3);
    assert_eq!(tracker.history(0).len(), 0);
    let h2 = tracker.history(2);
    assert_eq!(h2.len(), 2);
    assert_eq!(h2[0]["id"], 3);
    assert_eq!(h2[1]["id"], 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_1000_concurrent_requests_fast_dispatch() {
    let drf = DRFAdmissionController::new(
        100_000,
        10 * 1024 * 1024 * 1024,
        10_000,
        2.0,
        100_000,
        100_000_000,
    );
    let engine = NativeSchedulerEngine::new(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::ZERO,
            cloud_concurrency: 16,
        },
        drf,
    );
    engine.start();

    let start = Instant::now();
    let mut rxs = Vec::with_capacity(1000);
    for i in 0..1000 {
        let rx = engine
            .submit_async(
                format!("agent_{}", i % 16),
                SyscallTarget::Llm,
                true,
                Some(ResourceVector::new(10, 1024, 1)),
                None,
            )
            .unwrap();
        rxs.push(rx);
    }

    let mut latencies_ms = Vec::with_capacity(1000);
    for rx in rxs {
        let out = rx.await.unwrap();
        assert_eq!(out.status_code, 200);
        latencies_ms.push(out.turnaround_time_s * 1000.0);
    }
    let total = start.elapsed();
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let p99 = latencies_ms[989];
    let rps = 1000.0 / total.as_secs_f64();
    eprintln!("1000 concurrent requests: total={total:?}, rps={rps:.1}, p99={p99:.3}ms");
    assert_eq!(engine.tracker().current_id(), 1000);

    engine.stop();
}
