// Dependencies include rusqlite, serde. See THIRD_PARTY_NOTICES.md.
//! Harmony Harness: Multi-Objective Self-Evolution of Agent Harnesses
//! with Fail-Closed Endure Safety Gate, Monotonic State Transitions,
//! 7-Field Canonical Effective Policy Verification, and Server-Attested
//! Canary Promotion (`canary_runs`).
#![deny(unsafe_code)]

mod canary;
mod pareto;
mod policy;
mod store;

pub use canary::HarmonyHarnessManager;
pub use pareto::{FactorizedEvolver, ParetoCandidate};
pub use policy::{
    preference_weights_for, AdminSafetyCeiling, ComposedHarnessPolicy, EnvAdaptation,
    GeneralHarness, ObjectiveVector, EFFECTIVE_POLICY_INT_FIELDS, EFFECTIVE_POLICY_REQUIRED_FIELDS,
    MOEAD_WEIGHT_VECTORS, PREFERENCE_WEIGHTS,
};
pub use store::{HarmonyError, HarmonyResult, ParetoArchive};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::now_secs;
    use serde_json::json;

    #[test]
    fn canary_promotion_records_before_after_effective_and_hypervolume_gain() {
        let dir = tempfile::tempdir().expect("create tempdir");
        let mgr = HarmonyHarnessManager::open(dir.path(), AdminSafetyCeiling::default())
            .expect("open manager");
        let task = "order_service";

        let mut cold_seed = ParetoCandidate {
            candidate_id: format!("{task}_gen0_cold_seed"),
            task_type: task.to_owned(),
            generation: 0,
            general: GeneralHarness {
                max_output_tokens: 256,
                cloud_concurrency: 2,
                ..GeneralHarness::default()
            },
            env: EnvAdaptation::with_task_type(task),
            objectives: ObjectiveVector {
                correctness: 0.5,
                security_compliance: 1.0,
                efficiency: 0.5,
            },
            parent_ids: Vec::new(),
            operator: "seed".to_owned(),
            created_at: now_secs(),
            active: true,
            status: "measured".to_owned(),
        };
        let (seed_ok, _) = mgr
            .archive
            .register_candidate(&mut cold_seed)
            .expect("register cold seed");
        assert!(seed_ok);

        let seed_policy = mgr.compose(task, "balanced").expect("compose seed");
        assert_eq!(seed_policy.candidate_id, cold_seed.candidate_id);
        assert_eq!(seed_policy.general.max_output_tokens, 256);
        assert_eq!(seed_policy.general.cloud_concurrency, 2);

        let telemetry = json!({
            "truncation_502_count": 1,
            "avg_queue_wait_ms": 42.0,
            "peak_memory_bytes": 67108864_u64,
            "nr_throttled": 0,
            "oom_kill_count": 0,
            "elapsed_s": 2.5,
        });
        let evo = mgr
            .evolve_from_runtime_feedback(
                task,
                &seed_policy,
                &telemetry,
                false,
                true,
                None,
                "default",
                false,
            )
            .expect("propose canary");
        assert_eq!(evo["action"], "proposed_pending_canary");
        let cid = evo["candidate_id"]
            .as_str()
            .expect("candidate_id")
            .to_owned();

        let canary = mgr
            .select_for_execution(task, "balanced", true)
            .expect("select canary");
        assert!(canary.is_canary);
        assert_eq!(canary.candidate_id, cid);
        assert!(canary.general.max_output_tokens > 256);
        assert_eq!(canary.general.cloud_concurrency, 4);

        let canary_ep = ParetoArchive::expected_effective_policy(&canary.general, &canary.env);
        let run_id = "canary_run_real_gain_1";
        let (begin_ok, begin_msg) = mgr
            .begin_canary_run(
                run_id,
                task,
                &cid,
                &canary.policy_signature(),
                &canary_ep,
                "default",
            )
            .expect("begin canary run");
        assert!(begin_ok, "begin_canary_run failed: {begin_msg}");

        let improved_telemetry = json!({
            "truncation_502_count": 0,
            "avg_queue_wait_ms": 10.0,
            "peak_memory_bytes": 67108864_u64,
            "nr_throttled": 0,
            "oom_kill_count": 0,
            "elapsed_s": 1.0,
        });
        let (complete_ok, _, complete_msg) = mgr
            .complete_canary_run(run_id, true, true, &improved_telemetry, None)
            .expect("complete canary run");
        assert!(complete_ok, "complete_canary_run failed: {complete_msg}");

        let (promote_ok, promoted_opt, promote_msg) = mgr
            .promote_from_attested_run(
                task,
                &cid,
                run_id,
                "default",
                Some(&canary.policy_signature()),
                "attested_canary_promotion",
            )
            .expect("promote canary");
        assert!(promote_ok, "promote failed: {promote_msg}");
        let promoted = promoted_opt.expect("promoted candidate");
        assert!(promoted.general.max_output_tokens > 256);
        assert_eq!(promoted.general.cloud_concurrency, 4);

        let snap = mgr.snapshot(task).expect("snapshot");
        let last_promo = &snap["last_promotion"];
        assert!(last_promo.is_object(), "expected last_promotion object");
        assert_eq!(last_promo["candidate_id"], cid);
        assert_eq!(last_promo["run_id"], run_id);

        let before_effective = &last_promo["before_effective"];
        let after_effective = &last_promo["after_effective"];
        assert_ne!(before_effective, after_effective);
        assert_eq!(before_effective["max_output_tokens"], 256);
        assert!(after_effective["max_output_tokens"].as_u64().unwrap() > 256);
        assert_eq!(after_effective, &canary_ep);

        let hv_before = last_promo["hypervolume_before"].as_f64().unwrap();
        let hv_after = last_promo["hypervolume_after"].as_f64().unwrap();
        assert!(hv_after >= hv_before);
        assert!(hv_after > hv_before);
    }
}
