use std::time::Duration;

use aios_scheduler::drf::DRFAdmissionController;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{NativeSchedulerEngine, SchedulerPolicy, SyscallTarget};

fn submit(
    engine: &NativeSchedulerEngine,
    agent: &str,
    target: SyscallTarget,
) -> tokio::sync::oneshot::Receiver<aios_scheduler::scheduler::SyscallOutcome> {
    engine
        .submit_async(agent, target, false, None, None)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_head_cannot_hold_a_serial_subsystem_hostage() {
    for policy in [
        SchedulerPolicy::default(),
        SchedulerPolicy::Rr {
            time_slice: Duration::from_millis(8),
        },
    ] {
        for target in [SyscallTarget::Memory, SyscallTarget::Storage] {
            let drf = DRFAdmissionController::default();
            drf.pause_agent("paused").unwrap();
            let engine = NativeSchedulerEngine::new(policy, drf.clone());
            engine.start();
            let mut paused = submit(&engine, "paused", target);
            let healthy = submit(&engine, "healthy", target);
            let result = tokio::time::timeout(Duration::from_secs(1), healthy).await;
            assert!(matches!(
                paused.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            drf.resume_agent("paused").unwrap();
            assert_eq!(paused.await.unwrap().status_code, 200);
            engine.stop();
            assert_eq!(
                result
                    .expect("healthy call waited for unrelated resume")
                    .unwrap()
                    .status_code,
                200
            );
            assert_eq!(drf.used(), ResourceVector::zero());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_waits_do_not_block_other_agents_and_stop_returns_503() {
    let drf = DRFAdmissionController::default();
    drf.register_agent("full", 1, 100, 1000, None);
    let held = drf.acquire("full", None).unwrap();
    let engine = NativeSchedulerEngine::new(SchedulerPolicy::default(), drf.clone());
    engine.start();
    let blocked = submit(&engine, "full", SyscallTarget::Memory);
    let healthy = submit(&engine, "free", SyscallTarget::Memory);
    let result = tokio::time::timeout(Duration::from_secs(1), healthy).await;
    engine.stop();
    assert_eq!(blocked.await.unwrap().status_code, 503);
    assert_eq!(drf.used(), held);
    drf.release("full", held);
    assert_eq!(
        result
            .expect("healthy waited for unrelated quota")
            .unwrap()
            .status_code,
        200
    );
    engine.start();
    assert_eq!(
        submit(&engine, "full", SyscallTarget::Memory)
            .await
            .unwrap()
            .status_code,
        200
    );
    engine.stop();
    assert_eq!(drf.used(), ResourceVector::zero());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quarantine_remains_charged_across_stop_until_explicit_reconciliation() {
    let drf = DRFAdmissionController::default();
    let engine = NativeSchedulerEngine::new(SchedulerPolicy::default(), drf.clone());
    engine.start();
    engine.quarantine_agent("uncertain");
    assert_eq!(
        submit(&engine, "uncertain", SyscallTarget::Memory)
            .await
            .unwrap()
            .status_code,
        200
    );
    let held = drf.used();
    assert_ne!(held, ResourceVector::zero());
    engine.stop();
    assert_eq!(drf.used(), held);
    engine.unquarantine_agent("uncertain");
    drf.release("uncertain", held);
    assert_eq!(drf.used(), ResourceVector::zero());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_calls_still_time_out_without_external_activity() {
    let drf = DRFAdmissionController::default();
    drf.pause_agent("paused").unwrap();
    let engine = NativeSchedulerEngine::new(SchedulerPolicy::default(), drf.clone())
        .with_admission_timeout(Duration::from_millis(100));
    engine.start();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        submit(&engine, "paused", SyscallTarget::Memory),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.status_code, 504);
    engine.stop();
    assert_eq!(drf.used(), ResourceVector::zero());
}
