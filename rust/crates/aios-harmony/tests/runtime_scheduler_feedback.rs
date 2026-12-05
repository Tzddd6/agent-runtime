use aios_harmony::{AdminSafetyCeiling, HarmonyHarnessManager, ParetoArchive};
use aios_proto::{HarmonyFeedbackTick, PressureLevel};
use serde_json::json;

fn tick(time: f64, hit_rate: f64) -> HarmonyFeedbackTick {
    HarmonyFeedbackTick {
        task_type: "verified".to_owned(),
        pressure_level: PressureLevel::Elevated,
        urgent_p95_ms: 3.5,
        slo_hit_rate: hit_rate,
        psi_freeze_events: 9,
        oom_kills: 0,
        group_commit_avg_batch: 2.5,
        observed_at: time,
    }
}

#[test]
fn scheduler_tick_attested_promotion_and_persistent_slo_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = HarmonyHarnessManager::open(dir.path(), AdminSafetyCeiling::default()).unwrap();
    let seed = mgr.compose("verified", "balanced").unwrap();
    let telemetry = json!({"elapsed_s": 0.5});

    let proposed = mgr
        .evolve_from_scheduler_feedback(
            &seed,
            &telemetry,
            &tick(100.0, 1.0),
            true,
            true,
            "baseline",
            "default",
            true,
        )
        .unwrap();
    assert_eq!(proposed["action"], "proposed_pending_canary");
    let canary = mgr
        .select_for_execution("verified", "balanced", true)
        .unwrap();
    assert!(canary.is_canary);
    assert!(canary.env.cpu_milli < seed.env.cpu_milli);
    assert!(canary.env.cpu_milli >= mgr.ceiling.min_cpu_milli);

    let missing = mgr
        .evolve_from_scheduler_feedback(
            &canary,
            &telemetry,
            &tick(101.0, 1.0),
            true,
            true,
            "not-attested",
            "default",
            true,
        )
        .unwrap();
    assert_eq!(missing["action"], "canary_missing_attested_execution");

    let policy_sig = canary.policy_signature();
    let (started, _) = mgr
        .begin_canary_run(
            "attested",
            "verified",
            &canary.candidate_id,
            &policy_sig,
            &ParetoArchive::expected_effective_policy(&canary.general, &canary.env),
            "default",
        )
        .unwrap();
    assert!(started);
    let promoted = mgr
        .evolve_from_scheduler_feedback(
            &canary,
            &telemetry,
            &tick(102.0, 1.0),
            true,
            true,
            "attested",
            "default",
            true,
        )
        .unwrap();
    assert_eq!(promoted["executed_canary_promoted"], true);
    assert!(
        promoted["hypervolume_after"].as_f64().unwrap()
            > promoted["hypervolume_before"].as_f64().unwrap()
    );

    let selected = mgr.compose("verified", "balanced").unwrap();
    assert_eq!(selected.candidate_id, canary.candidate_id);
    let rollback = mgr
        .evolve_from_scheduler_feedback(
            &selected,
            &telemetry,
            &tick(103.0, 0.8),
            true,
            true,
            "slow",
            "default",
            true,
        )
        .unwrap();
    assert_eq!(rollback["reason"], "runtime_slo_degradation");
    assert_eq!(rollback["rolled_back"], true);
    assert_eq!(
        mgr.snapshot("verified").unwrap()["runtime_feedback"]["tick"]["psi_freeze_events"],
        9
    );

    drop(mgr);
    let reopened = HarmonyHarnessManager::open(dir.path(), AdminSafetyCeiling::default()).unwrap();
    assert_eq!(
        reopened
            .compose("verified", "balanced")
            .unwrap()
            .candidate_id,
        seed.candidate_id
    );
    let audit = reopened.archive.audit_log(10).unwrap();
    assert!(audit
        .iter()
        .any(|entry| entry["reason"] == "runtime_slo_degradation"));
}
