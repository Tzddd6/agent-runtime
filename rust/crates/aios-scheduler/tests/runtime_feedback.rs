use aios_proto::{GroupCommitStats, PressureLevel, PsiMetrics, PsiResource};
use aios_scheduler::drf::{DRFAdmissionController, RuntimeFeedbackObservation};
use std::time::Duration;

#[test]
fn feedback_counts_only_deadline_completions_with_actual_psi() {
    let controller = DRFAdmissionController::default();
    let mut psi = PsiMetrics {
        source: "unavailable".to_owned(),
        ..Default::default()
    };
    let stats = GroupCommitStats {
        batches: 4,
        records_committed: 10,
        ..Default::default()
    };

    let observe = |latency, psi: &PsiMetrics| {
        controller.record_runtime_feedback(RuntimeFeedbackObservation {
            task_type: "urgent",
            latency: Duration::from_millis(latency),
            deadline: Duration::from_millis(8),
            psi,
            psi_freeze_events: 3,
            oom_kills: 0,
            group_commit: &stats,
        })
    };
    assert!(observe(80, &psi).is_none());
    psi.source = "cgroup_v2".to_owned();
    psi.cpu = Some(PsiResource::default());
    psi.pressure_level = PressureLevel::Elevated;
    psi.sampled_at = 100.0;
    let first = observe(7, &psi).unwrap();
    assert_eq!(first.slo_hit_rate, 1.0);
    let second = observe(12, &psi).unwrap();
    assert_eq!(second.slo_hit_rate, 0.5);
    assert_eq!(second.urgent_p95_ms, 12.0);
    assert_eq!(second.psi_freeze_events, 3);
    assert_eq!(second.group_commit_avg_batch, 2.5);
}
