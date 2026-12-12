use aios_scheduler::drf::DRFAdmissionController;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{
    NativeSchedulerEngine, SchedulerPolicy, SyscallOutcome, SyscallTarget,
};
use std::time::Duration;

fn enabled() -> bool {
    !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|s| s.trim() == "A1"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_explicit_limit_covers_queue_and_leaves_no_reservation() {
    let drf = DRFAdmissionController::default();
    drf.pause_agent("parked").unwrap();
    let engine = NativeSchedulerEngine::new(Default::default(), drf.clone())
        .with_admission_timeout(Duration::from_secs(2));
    engine.start();
    let rx = engine
        .submit_async(
            "parked",
            SyscallTarget::Storage,
            false,
            None,
            Some(Duration::from_millis(60)),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    drf.resume_agent("parked").unwrap();
    let reply = rx.await.unwrap();
    assert_eq!(reply.status_code, if enabled() { 504 } else { 200 });
    assert_eq!(drf.used(), ResourceVector::zero());
    engine.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executor_receives_only_residual_budget_after_queueing() {
    let drf = DRFAdmissionController::default();
    drf.pause_agent("queued").unwrap();
    let engine = NativeSchedulerEngine::with_sync_executor(
        SchedulerPolicy::default(),
        drf.clone(),
        |info| SyscallOutcome::ok(serde_json::json!(info.time_limit.unwrap().as_millis())),
    );
    engine.start();
    let rx = engine
        .submit_async(
            "queued",
            SyscallTarget::Tool,
            false,
            None,
            Some(Duration::from_secs(2)),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drf.resume_agent("queued").unwrap();
    let left = rx.await.unwrap().payload.as_u64().unwrap();
    if enabled() {
        assert!(left > 0 && left < 1970)
    } else {
        assert_eq!(left, 2000)
    }
    assert_eq!(drf.used(), ResourceVector::zero());
    engine.stop();
}
