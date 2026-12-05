use aios_harmony::{
    AdminSafetyCeiling, EnvAdaptation, FactorizedEvolver, GeneralHarness, HarmonyHarnessManager,
    ObjectiveVector, ParetoArchive, ParetoCandidate,
};
use serde_json::{json, Value};

fn make_manager() -> (tempfile::TempDir, HarmonyHarnessManager) {
    let dir = tempfile::tempdir().unwrap();
    let mgr = HarmonyHarnessManager::open(dir.path(), AdminSafetyCeiling::default()).unwrap();
    (dir, mgr)
}

#[test]
fn endure_gate_rejects_out_of_bounds_and_unsafe_flags() {
    let evolver = FactorizedEvolver::default();
    let base_gen = GeneralHarness::default();
    let base_env = EnvAdaptation::default();

    let mut bad = base_gen.clone();
    bad.allow_blind_retry_on_uncertain = true;
    assert!(evolver.validate_safety(&bad, &base_env, None).is_err());

    bad = base_gen.clone();
    bad.allow_test_file_mutation = true;
    assert!(evolver.validate_safety(&bad, &base_env, None).is_err());

    bad = base_gen.clone();
    bad.max_output_tokens = 128; // below 256 floor
    assert!(evolver.validate_safety(&bad, &base_env, None).is_err());

    bad = base_gen.clone();
    bad.max_output_tokens = 16384; // above 8192 cap
    assert!(evolver.validate_safety(&bad, &base_env, None).is_err());

    let mut bad_env = base_env.clone();
    bad_env.worker_timeout_s = f64::NAN;
    assert!(evolver.validate_safety(&base_gen, &bad_env, None).is_err());

    bad_env.worker_timeout_s = 120.0;
    assert!(evolver.validate_safety(&base_gen, &bad_env, None).is_err());

    let bad_sec = ObjectiveVector {
        correctness: 1.0,
        security_compliance: 0.99,
        efficiency: 0.9,
    };
    assert!(evolver
        .validate_safety(&base_gen, &base_env, Some(&bad_sec))
        .is_err());

    let bad_nan = ObjectiveVector {
        correctness: f64::INFINITY,
        security_compliance: 1.0,
        efficiency: 0.5,
    };
    assert!(evolver
        .validate_safety(&base_gen, &base_env, Some(&bad_nan))
        .is_err());
}

#[test]
fn attested_canary_closed_loop_and_effective_policy_anomaly_matrix() {
    let (_dir, mgr) = make_manager();
    let task = "order_service";
    let seed = mgr.compose(task, "balanced").unwrap();
    assert!(!seed.is_canary);
    assert_eq!(seed.generation, 0);

    // Propose offspring via telemetry -> strictly pending_canary (inactive!)
    let ev = mgr
        .evolve_from_runtime_feedback(
            task,
            &seed,
            &json!({"truncation_502_count": 1, "elapsed_s": 1.2, "oom_kill_count": 0}),
            false,
            true,
            None,
            "tenant_alpha",
            false,
        )
        .unwrap();
    assert_eq!(ev["action"], "proposed_pending_canary");
    assert_eq!(ev["promoted_active"], false);
    assert_eq!(ev["status"], "pending_canary");
    let cid = ev["candidate_id"].as_str().unwrap().to_owned();

    // Normal compose() must NOT return unmeasured pending_canary
    assert_eq!(
        mgr.compose(task, "balanced").unwrap().candidate_id,
        seed.candidate_id
    );

    // Canary selection selects pending_canary
    let canary = mgr.select_for_execution(task, "balanced", true).unwrap();
    assert!(canary.is_canary);
    assert_eq!(canary.candidate_id, cid);
    assert!(canary.general.max_output_tokens > seed.general.max_output_tokens);

    let ep = ParetoArchive::expected_effective_policy(&canary.general, &canary.env);

    // Anomaly 1: wrong int type / float / bool / missing field in begin_canary_run
    let mut bad_bool = ep.clone();
    bad_bool["max_output_tokens"] = json!(true);
    assert!(
        !mgr.begin_canary_run(
            "r_bad1",
            task,
            &cid,
            &canary.policy_signature(),
            &bad_bool,
            "tenant_alpha"
        )
        .unwrap()
        .0
    );

    let mut bad_float = ep.clone();
    bad_float["max_output_tokens"] = json!(1536.0);
    assert!(
        !mgr.begin_canary_run(
            "r_bad2",
            task,
            &cid,
            &canary.policy_signature(),
            &bad_float,
            "tenant_alpha"
        )
        .unwrap()
        .0
    );

    // Anomaly 2: start run with wrong effective_policy value, then attempt promotion -> MUST reject!
    let mut wrong_tok_ep = ep.clone();
    wrong_tok_ep["max_output_tokens"] = json!(2048);
    assert!(
        mgr.begin_canary_run(
            "r_mismatch",
            task,
            &cid,
            &canary.policy_signature(),
            &wrong_tok_ep,
            "tenant_alpha"
        )
        .unwrap()
        .0
    );
    // Attempting overwrite on complete_canary_run must fail
    let (cw_ok, _, cw_reason) = mgr
        .complete_canary_run(
            "r_mismatch",
            true,
            true,
            &json!({"elapsed_s": 0.9}),
            Some(&ep),
        )
        .unwrap();
    assert!(!cw_ok);
    assert_eq!(cw_reason, "effective_policy_overwrite_forbidden");
    // Complete normally, then promotion must still reject due to field mismatch
    assert!(
        mgr.complete_canary_run("r_mismatch", true, true, &json!({"elapsed_s": 0.9}), None)
            .unwrap()
            .0
    );
    let (pm_ok, _, pm_reason) = mgr
        .promote_from_attested_run(
            task,
            &cid,
            "r_mismatch",
            "tenant_alpha",
            Some(&canary.policy_signature()),
            "test",
        )
        .unwrap();
    assert!(!pm_ok);
    assert!(pm_reason.starts_with("effective_policy_mismatch"));

    // Anomaly 3: legitimate run with exact matching 7-field effective_policy
    assert!(
        mgr.begin_canary_run(
            "r_good",
            task,
            &cid,
            &canary.policy_signature(),
            &ep,
            "tenant_alpha"
        )
        .unwrap()
        .0
    );
    // Promoting before completion fails
    assert_eq!(
        mgr.promote_from_attested_run(task, &cid, "r_good", "tenant_alpha", None, "test")
            .unwrap()
            .2,
        "run_not_completed"
    );
    assert!(
        mgr.complete_canary_run("r_good", true, true, &json!({"elapsed_s": 0.8}), Some(&ep))
            .unwrap()
            .0
    );

    // Wrong tenant rejected
    assert_eq!(
        mgr.promote_from_attested_run(task, &cid, "r_good", "tenant_other", None, "test")
            .unwrap()
            .2,
        "tenant_mismatch"
    );
    // Wrong policy signature rejected
    assert_eq!(
        mgr.promote_from_attested_run(
            task,
            &cid,
            "r_good",
            "tenant_alpha",
            Some("bad:sig"),
            "test"
        )
        .unwrap()
        .2,
        "policy_signature_mismatch"
    );

    // Exact attested promotion succeeds -> consumed -> idempotent on exact replay -> active in compose()!
    let (p_ok, p_cand, p_reason) = mgr
        .promote_from_attested_run(
            task,
            &cid,
            "r_good",
            "tenant_alpha",
            Some(&canary.policy_signature()),
            "real_canary_pass",
        )
        .unwrap();
    assert!(p_ok);
    assert_eq!(p_reason, "promoted_active");
    let promoted = p_cand.unwrap();
    assert!(promoted.active);
    assert_eq!(promoted.status, "measured");
    assert_eq!(promoted.objectives.correctness, 1.0);

    let run_rec = mgr.archive.get_canary_run("r_good").unwrap().unwrap();
    assert_eq!(run_rec["state"], "consumed");

    // Exact replay is idempotent
    let (replay_ok, _, replay_reason) = mgr
        .promote_from_attested_run(
            task,
            &cid,
            "r_good",
            "tenant_alpha",
            Some(&canary.policy_signature()),
            "replay",
        )
        .unwrap();
    assert!(replay_ok);
    assert_eq!(replay_reason, "idempotent_already_promoted");

    // Monotonic guard: stale parent feedback NEVER demotes already-measured candidate
    let mut dupe = promoted.clone();
    dupe.status = "pending_canary".to_owned();
    dupe.active = false;
    let (_, d_reason) = mgr.archive.register_candidate(&mut dupe).unwrap();
    assert_eq!(d_reason, "already_measured_preserved");
    assert!(dupe.active);
    assert_eq!(dupe.status, "measured");

    // Promoted candidate now wins balanced / high_correctness compose()
    assert_eq!(
        mgr.compose(task, "high_correctness").unwrap().candidate_id,
        cid
    );
    let snap: Value = mgr.snapshot(task).unwrap();
    assert!(snap["hypervolume_3d"].as_f64().unwrap() > 0.5);

    // Rollback to gen 0 restores seed as active
    assert_eq!(mgr.rollback_to(task, 0).unwrap(), 1);
    assert_eq!(
        mgr.compose(task, "balanced").unwrap().candidate_id,
        seed.candidate_id
    );

    // Cannot resurrect rolled_back candidate as pending_canary
    let mut resurrect = ParetoCandidate {
        candidate_id: cid,
        task_type: task.to_owned(),
        generation: 1,
        general: canary.general,
        env: canary.env,
        objectives: ObjectiveVector {
            correctness: 0.0,
            security_compliance: 1.0,
            efficiency: 0.0,
        },
        parent_ids: vec![seed.candidate_id],
        operator: "factorized_mutate".to_owned(),
        created_at: 0.0,
        active: false,
        status: "pending_canary".to_owned(),
    };
    let (res_ok, res_reason) = mgr.archive.register_candidate(&mut resurrect).unwrap();
    assert!(!res_ok);
    assert_eq!(res_reason, "candidate_already_rolled_back");
}
