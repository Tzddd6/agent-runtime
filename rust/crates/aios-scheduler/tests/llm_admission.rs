use aios_scheduler::drf::DRFAdmissionController;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{
    NativeSchedulerEngine, SchedulerPolicy, SyscallOutcome, SyscallTarget,
};
use std::time::Duration;
use tokio::sync::oneshot::{error::TryRecvError, Receiver};

const SECOND: Duration = Duration::from_secs(1);

fn lanes() -> [(SchedulerPolicy, bool); 4] {
    let fifo = |n| SchedulerPolicy::Fifo {
        batch_interval: Duration::ZERO,
        cloud_concurrency: n,
    };
    [
        (fifo(1), false),
        (
            SchedulerPolicy::Rr {
                time_slice: Duration::from_millis(23),
            },
            false,
        ),
        (fifo(1), true),
        (fifo(65), true),
    ]
}

fn submit(engine: &NativeSchedulerEngine, name: &str, cloud: bool) -> Receiver<SyscallOutcome> {
    engine
        .submit_async(name, SyscallTarget::Llm, cloud, None, None)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_and_quota_full_llms_leave_the_lane_available() {
    for (policy, cloud) in lanes() {
        let drf = DRFAdmissionController::default();
        drf.pause_agent("paused").unwrap();
        drf.register_agent("quota", 1, 100, 1000, None);
        let held = drf.acquire("quota", None).unwrap();
        let engine = NativeSchedulerEngine::with_sync_executor(policy, drf.clone(), |info| {
            SyscallOutcome::ok(serde_json::json!(info.time_limit.map(|d| d.as_millis())))
        });
        engine.start();
        let mut paused = submit(&engine, "paused", cloud);
        let mut blocked = submit(&engine, "quota", cloud);
        let healthy = tokio::time::timeout(SECOND, submit(&engine, "healthy", cloud)).await;
        assert!(matches!(paused.try_recv(), Err(TryRecvError::Empty)));
        assert!(matches!(blocked.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(drf.used(), held);
        drf.resume_agent("paused").unwrap();
        drf.release("quota", held);
        for response in [paused, blocked] {
            assert_eq!(
                tokio::time::timeout(SECOND, response)
                    .await
                    .unwrap()
                    .unwrap()
                    .status_code,
                200
            );
        }
        engine.stop();
        let outcome = healthy
            .expect("healthy LLM lost its lane to an inadmissible agent")
            .unwrap();
        assert_eq!(outcome.status_code, 200);
        if matches!(policy, SchedulerPolicy::Rr { .. }) {
            assert_eq!(outcome.payload, serde_json::json!(23));
        }
        assert_eq!(drf.used(), ResourceVector::zero());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_arrival_bypasses_an_open_local_batch_window() {
    let engine = NativeSchedulerEngine::new(
        SchedulerPolicy::Fifo {
            batch_interval: Duration::from_secs(4),
            cloud_concurrency: 1,
        },
        DRFAdmissionController::default(),
    );
    engine.start();
    let mut local = submit(&engine, "local", false);
    tokio::time::timeout(SECOND, async {
        while engine.queue_depth(SyscallTarget::Llm) > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let cloud = tokio::time::timeout(SECOND, submit(&engine, "cloud", true)).await;
    let local_still_waiting = matches!(local.try_recv(), Err(TryRecvError::Empty));
    engine.stop();
    assert!(
        local_still_waiting,
        "cloud arrival shortened the local batch deadline"
    );
    assert_eq!(
        cloud
            .expect("cloud waited for local batching")
            .unwrap()
            .status_code,
        200
    );
    assert_eq!(local.await.unwrap().status_code, 503);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn llm_admission_uses_original_deadline_and_preserves_terminal_codes() {
    for (policy, cloud) in lanes() {
        let drf = DRFAdmissionController::default();
        drf.pause_agent("paused").unwrap();
        drf.terminate_agent("ended").unwrap();
        let engine = NativeSchedulerEngine::new(policy, drf.clone())
            .with_admission_timeout(Duration::from_millis(70));
        engine.start();
        let expired = tokio::time::timeout(SECOND, submit(&engine, "paused", cloud))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expired.status_code, 504);
        assert!(expired.waiting_time_s >= 0.06);
        assert_eq!(
            submit(&engine, "ended", cloud).await.unwrap().status_code,
            403
        );
        let impossible = engine
            .submit_async(
                "large",
                SyscallTarget::Llm,
                cloud,
                Some(ResourceVector::new(u64::MAX, 0, 0)),
                None,
            )
            .unwrap();
        assert_eq!(impossible.await.unwrap().status_code, 400);
        let stopped = submit(&engine, "paused", cloud);
        engine.stop();
        assert_eq!(stopped.await.unwrap().status_code, 503);
        assert_eq!(drf.used(), ResourceVector::zero());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_sync_executor_runs_8_concurrent_blocking_calls_without_starving_runtime() {
    let policy = SchedulerPolicy::Fifo {
        batch_interval: Duration::ZERO,
        cloud_concurrency: 8,
    };
    let drf = DRFAdmissionController::default();
    let engine = NativeSchedulerEngine::with_sync_executor(policy, drf, |info| {
        std::thread::sleep(Duration::from_millis(150));
        SyscallOutcome::ok(serde_json::json!(info.id))
    });
    engine.start();

    let start = std::time::Instant::now();
    let receivers: Vec<_> = (0..8)
        .map(|i| submit(&engine, &format!("a{i}"), true))
        .collect();

    let mut outcomes = Vec::with_capacity(8);
    for rx in receivers {
        let out = tokio::time::timeout(SECOND, rx).await.unwrap().unwrap();
        outcomes.push(out);
    }
    let elapsed = start.elapsed();
    engine.stop();

    for out in &outcomes {
        assert_eq!(out.status_code, 200);
        assert!(
            out.waiting_time_s < 0.10,
            "unexpected scheduler queue wait: {}s",
            out.waiting_time_s
        );
    }
    assert!(
        elapsed < Duration::from_millis(450),
        "8 concurrent blocking cloud calls took {:?} (>= 450ms), runtime likely starved",
        elapsed
    );
}
