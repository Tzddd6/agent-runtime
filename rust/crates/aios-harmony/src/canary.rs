//! Attested canary admission, promotion and runtime-feedback orchestration.

use aios_proto::{HarmonyFeedbackTick, PressureLevel};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};

use crate::pareto::{FactorizedEvolver, ParetoCandidate};
use crate::policy::{
    now_micros, now_secs, preference_weights_for, AdminSafetyCeiling, ComposedHarnessPolicy,
    EnvAdaptation, GeneralHarness, ObjectiveVector,
};
use crate::store::{canonical_json_string, HarmonyResult, ParetoArchive};

type CanaryRunRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    i64,
    f64,
    Option<f64>,
    Option<f64>,
);

type AttestedRunRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    i64,
);

type PromotionEventRow = (String, String, String, String, String, f64, f64, f64);

impl ParetoArchive {
    pub fn begin_canary_run(
        &self,
        run_id: &str,
        task_type: &str,
        candidate_id: &str,
        policy_signature: &str,
        effective_policy: &Value,
        tenant_id: &str,
    ) -> HarmonyResult<(bool, String)> {
        if run_id.is_empty()
            || task_type.is_empty()
            || candidate_id.is_empty()
            || policy_signature.is_empty()
        {
            return Ok((false, "missing_required_canary_run_fields".to_owned()));
        }
        if let Err(reason) = Self::validate_effective_policy_schema(effective_policy) {
            return Ok((false, reason));
        }
        let mut db = self.db.lock();
        let row: Option<(String, i64)> = db
            .query_row(
                "SELECT payload, active FROM candidates WHERE task_type=?1 AND candidate_id=?2",
                params![task_type, candidate_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((payload_raw, active_flag)) = row else {
            return Ok((false, "candidate_not_found".to_owned()));
        };
        let cand: ParetoCandidate = serde_json::from_str(&payload_raw)?;
        if cand.status != "pending_canary" || active_flag != 0 {
            return Ok((
                false,
                format!("candidate_not_pending_canary:{}", cand.status),
            ));
        }
        if cand.policy_signature() != policy_signature {
            return Ok((false, "policy_signature_mismatch".to_owned()));
        }
        let dup: Option<i64> = db
            .query_row("SELECT 1 FROM canary_runs WHERE run_id=?1", [run_id], |r| {
                r.get(0)
            })
            .optional()?;
        if dup.is_some() {
            return Ok((false, "duplicate_run_id".to_owned()));
        }

        let canonical_ep = canonical_json_string(effective_policy)?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO canary_runs(
                run_id, task_type, tenant_id, candidate_id, policy_signature,
                effective_policy, state, security_ok, started_at
            ) VALUES(?1,?2,?3,?4,?5,?6,'started',0,?7)",
            params![
                run_id,
                task_type,
                tenant_id,
                candidate_id,
                policy_signature,
                canonical_ep,
                now_secs()
            ],
        )?;
        Self::audit(
            &tx,
            task_type,
            candidate_id,
            "canary_run_started",
            &format!("run_id={run_id}|tenant={tenant_id}|sig={policy_signature}"),
        )?;
        tx.commit()?;
        Ok((true, "started".to_owned()))
    }

    pub fn complete_canary_run(
        &self,
        run_id: &str,
        succeeded: bool,
        security_ok: bool,
        telemetry: &Value,
        effective_policy: Option<&Value>,
    ) -> HarmonyResult<(bool, Option<ObjectiveVector>, String)> {
        let mut db = self.db.lock();
        let row: Option<(String, String, String, String, String, String)> = db
            .query_row(
                "SELECT task_type, tenant_id, candidate_id, policy_signature, state, effective_policy FROM canary_runs WHERE run_id=?1",
                [run_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()?;
        let Some((task_type, tenant_id, candidate_id, policy_sig, state, stored_ep_raw)) = row
        else {
            return Ok((false, None, "unknown_run_id".to_owned()));
        };
        if state != "started" {
            return Ok((false, None, format!("invalid_run_state:{state}")));
        }
        if let Some(ep) = effective_policy {
            if let Err(reason) = Self::validate_effective_policy_schema(ep) {
                return Ok((false, None, reason));
            }
            let stored_ep: Value = serde_json::from_str(&stored_ep_raw).unwrap_or(Value::Null);
            if *ep != stored_ep {
                return Ok((
                    false,
                    None,
                    "effective_policy_overwrite_forbidden".to_owned(),
                ));
            }
        }
        let crow: Option<String> = db
            .query_row(
                "SELECT payload FROM candidates WHERE task_type=?1 AND candidate_id=?2",
                params![task_type, candidate_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(cand_raw) = crow else {
            return Ok((false, None, "candidate_not_found".to_owned()));
        };
        let cand: ParetoCandidate = serde_json::from_str(&cand_raw)?;
        let measured =
            Self::compute_objectives_from_run(&cand.env, telemetry, succeeded, security_ok);
        let new_state = if succeeded && security_ok {
            "completed_pass"
        } else {
            "completed_fail"
        };
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE canary_runs
             SET state=?1, measured_objectives=?2, telemetry=?3, security_ok=?4, finished_at=?5
             WHERE run_id=?6 AND state='started'",
            params![
                new_state,
                serde_json::to_string(&measured)?,
                serde_json::to_string(telemetry)?,
                i64::from(security_ok),
                now_secs(),
                run_id
            ],
        )?;
        Self::audit(
            &tx,
            &task_type,
            &candidate_id,
            &format!("canary_run_{new_state}"),
            &format!("run_id={run_id}|tenant={tenant_id}|sig={policy_sig}"),
        )?;
        tx.commit()?;
        Ok((true, Some(measured), new_state.to_owned()))
    }

    pub fn get_canary_run(&self, run_id: &str) -> HarmonyResult<Option<Value>> {
        let db = self.db.lock();
        let row: Option<CanaryRunRow> = db
            .query_row(
                "SELECT run_id, task_type, tenant_id, candidate_id, policy_signature,
                        effective_policy, state, measured_objectives, telemetry,
                        security_ok, started_at, finished_at, consumed_at
                 FROM canary_runs WHERE run_id=?1",
                [run_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                        r.get(10)?,
                        r.get(11)?,
                        r.get(12)?,
                    ))
                },
            )
            .optional()?;
        let Some(r) = row else {
            return Ok(None);
        };
        Ok(Some(json!({
            "run_id": r.0,
            "task_type": r.1,
            "tenant_id": r.2,
            "candidate_id": r.3,
            "policy_signature": r.4,
            "effective_policy": serde_json::from_str::<Value>(&r.5).unwrap_or_else(|_| json!({})),
            "state": r.6,
            "measured_objectives": r.7.and_then(|s| serde_json::from_str::<Value>(&s).ok()),
            "telemetry": r.8.and_then(|s| serde_json::from_str::<Value>(&s).ok()),
            "security_ok": r.9 != 0,
            "started_at": r.10,
            "finished_at": r.11,
            "consumed_at": r.12,
        })))
    }

    pub fn promote_from_attested_run(
        &self,
        task_type: &str,
        candidate_id: &str,
        run_id: &str,
        tenant_id: &str,
        policy_signature: Option<&str>,
        reason: &str,
    ) -> HarmonyResult<(bool, Option<ParetoCandidate>, String)> {
        if run_id.is_empty() || task_type.is_empty() || candidate_id.is_empty() {
            return Ok((false, None, "missing_required_promotion_fields".to_owned()));
        }
        let mut db = self.db.lock();
        let run_row: Option<AttestedRunRow> = db
            .query_row(
                "SELECT task_type, tenant_id, candidate_id, policy_signature,
                        effective_policy, state, measured_objectives, security_ok
                 FROM canary_runs WHERE run_id=?1",
                [run_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                },
            )
            .optional()?;
        let Some((r_task, r_tenant, r_cand, r_sig, r_ep_raw, r_state, r_obj_raw, r_sec_ok)) =
            run_row
        else {
            return Ok((false, None, "unknown_run_id".to_owned()));
        };
        if r_task != task_type {
            return Ok((false, None, "task_type_mismatch".to_owned()));
        }
        if r_tenant != tenant_id {
            return Ok((false, None, "tenant_mismatch".to_owned()));
        }
        if r_cand != candidate_id {
            return Ok((false, None, "candidate_mismatch".to_owned()));
        }
        if let Some(sig) = policy_signature {
            if r_sig != sig {
                return Ok((false, None, "policy_signature_mismatch".to_owned()));
            }
        }

        let crow: Option<(String, i64)> = db
            .query_row(
                "SELECT payload, active FROM candidates WHERE task_type=?1 AND candidate_id=?2",
                params![task_type, candidate_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((cand_raw, active_flag)) = crow else {
            return Ok((false, None, "candidate_not_found".to_owned()));
        };
        let mut cand: ParetoCandidate = serde_json::from_str(&cand_raw)?;

        let stored_ep: Value = serde_json::from_str(&r_ep_raw).unwrap_or(Value::Null);
        if let Err(ep_reason) = Self::validate_effective_policy_match(&cand, &stored_ep) {
            return Ok((false, Some(cand), ep_reason));
        }

        if r_state == "consumed" {
            if cand.status == "measured" && active_flag != 0 {
                return Ok((true, Some(cand), "idempotent_already_promoted".to_owned()));
            }
            return Ok((false, Some(cand), "run_already_consumed".to_owned()));
        }
        if r_state == "started" {
            return Ok((false, Some(cand), "run_not_completed".to_owned()));
        }
        if r_state != "completed_pass" {
            return Ok((false, Some(cand), format!("run_failed:{r_state}")));
        }
        if r_sec_ok == 0 {
            return Ok((false, Some(cand), "security_attestation_failed".to_owned()));
        }
        if cand.status != "pending_canary" || active_flag != 0 {
            let reason = format!("invalid_state_transition_from_{}", cand.status);
            return Ok((false, Some(cand), reason));
        }
        if cand.policy_signature() != r_sig {
            return Ok((false, Some(cand), "candidate_signature_mismatch".to_owned()));
        }
        let Some(obj_raw) = r_obj_raw else {
            return Ok((
                false,
                Some(cand),
                "missing_server_measured_objectives".to_owned(),
            ));
        };
        let measured: ObjectiveVector = serde_json::from_str(&obj_raw)?;
        let safety = self
            .evolver
            .validate_safety(&cand.general, &cand.env, Some(&measured));
        let audit_meta = format!(
            "run_id={run_id}|tenant={tenant_id}|sig={}",
            cand.policy_signature()
        );

        let tx = db.transaction()?;
        if let Err(v_reason) = safety {
            cand.active = false;
            cand.status = "rejected".to_owned();
            tx.execute(
                "UPDATE candidates SET payload=?1, active=0 WHERE task_type=?2 AND candidate_id=?3",
                params![serde_json::to_string(&cand)?, task_type, candidate_id],
            )?;
            tx.execute(
                "UPDATE canary_runs SET state='consumed', consumed_at=?1 WHERE run_id=?2 AND state='completed_pass'",
                params![now_secs(), run_id],
            )?;
            Self::audit(
                &tx,
                task_type,
                candidate_id,
                "canary_rejected",
                &format!("{v_reason}|{audit_meta}"),
            )?;
            tx.commit()?;
            return Ok((false, Some(cand), v_reason));
        }

        let frontier_before = Self::pareto_frontier_conn(&tx, task_type)?;
        let hypervolume_before = Self::compute_hypervolume_3d(&frontier_before);
        let telemetry_raw: Option<String> = tx.query_row(
            "SELECT telemetry FROM canary_runs WHERE run_id=?1",
            [run_id],
            |row| row.get(0),
        )?;
        let runtime_feedback = telemetry_raw
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|mut value| value.as_object_mut()?.remove("runtime_feedback"));
        if cand.operator == "runtime_feedback_mutate" && runtime_feedback.is_none() {
            return Ok((
                false,
                Some(cand),
                "missing_attested_runtime_feedback".to_owned(),
            ));
        }
        if let Some(feedback) = runtime_feedback {
            let mut proposed = frontier_before.clone();
            let mut measured_candidate = cand.clone();
            measured_candidate.objectives = measured;
            measured_candidate.active = true;
            measured_candidate.status = "measured".to_owned();
            proposed.push(measured_candidate);
            let invalid_feedback = serde_json::from_value::<HarmonyFeedbackTick>(feedback)
                .ok()
                .is_none_or(|tick| {
                    tick.task_type != task_type
                        || !valid_scheduler_tick(&tick)
                        || feedback_violation(&tick, true).is_some()
                });
            let rejection = if invalid_feedback {
                Some("runtime_canary_slo_or_security_violation")
            } else if Self::compute_hypervolume_3d(&proposed) <= hypervolume_before {
                Some("runtime_canary_no_hypervolume_gain")
            } else {
                None
            };
            if let Some(rejection) = rejection {
                cand.active = false;
                cand.status = "rejected".to_owned();
                tx.execute(
                    "UPDATE candidates SET payload=?1, active=0 WHERE task_type=?2 AND candidate_id=?3",
                    params![serde_json::to_string(&cand)?, task_type, candidate_id],
                )?;
                tx.execute(
                    "UPDATE canary_runs SET state='consumed', consumed_at=?1 WHERE run_id=?2 AND state='completed_pass'",
                    params![now_secs(), run_id],
                )?;
                Self::audit(&tx, task_type, candidate_id, "canary_rejected", rejection)?;
                tx.commit()?;
                return Ok((false, Some(cand), rejection.to_owned()));
            }
        }
        let weights = preference_weights_for("balanced");
        let before_effective = frontier_before
            .iter()
            .min_by(|a, b| {
                a.objectives
                    .tchebycheff_distance(weights)
                    .total_cmp(&b.objectives.tchebycheff_distance(weights))
                    .then_with(|| b.generation.cmp(&a.generation))
            })
            .map(|c| Self::expected_effective_policy(&c.general, &c.env))
            .unwrap_or(Value::Null);

        let promoted_at = now_secs();
        let updated = tx.execute(
            "UPDATE canary_runs SET state='consumed', consumed_at=?1 WHERE run_id=?2 AND state='completed_pass'",
            params![promoted_at, run_id],
        )?;
        if updated != 1 {
            return Ok((
                false,
                Some(cand),
                "concurrent_run_consumption_conflict".to_owned(),
            ));
        }
        cand.objectives = measured;
        cand.status = "measured".to_owned();
        cand.active = true;
        tx.execute(
            "UPDATE candidates SET payload=?1, active=1 WHERE task_type=?2 AND candidate_id=?3",
            params![serde_json::to_string(&cand)?, task_type, candidate_id],
        )?;

        let frontier_after = Self::pareto_frontier_conn(&tx, task_type)?;
        let hypervolume_after = Self::compute_hypervolume_3d(&frontier_after);
        let after_effective = Self::expected_effective_policy(&cand.general, &cand.env);

        tx.execute(
            "INSERT INTO promotion_events(
                task_type, candidate_id, run_id, reason,
                before_effective_json, after_effective_json,
                hypervolume_before, hypervolume_after, promoted_at
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                task_type,
                candidate_id,
                run_id,
                reason,
                serde_json::to_string(&before_effective)?,
                serde_json::to_string(&after_effective)?,
                hypervolume_before,
                hypervolume_after,
                promoted_at,
            ],
        )?;

        let audit_detail = json!({
            "reason": reason,
            "run_id": run_id,
            "tenant_id": tenant_id,
            "policy_signature": cand.policy_signature(),
            "before_effective": before_effective,
            "after_effective": after_effective,
            "hypervolume_before": hypervolume_before,
            "hypervolume_after": hypervolume_after,
            "promoted_at": promoted_at,
            "meta": audit_meta,
        });
        Self::audit(
            &tx,
            task_type,
            candidate_id,
            "promoted_active",
            &serde_json::to_string(&audit_detail)?,
        )?;
        tx.commit()?;
        Ok((true, Some(cand), "promoted_active".to_owned()))
    }

    pub fn reject_canary(
        &self,
        task_type: &str,
        candidate_id: &str,
        reason: &str,
        run_id: Option<&str>,
    ) -> HarmonyResult<(bool, Option<ParetoCandidate>, String)> {
        let mut db = self.db.lock();
        let row: Option<(String, i64)> = db
            .query_row(
                "SELECT payload, active FROM candidates WHERE task_type=?1 AND candidate_id=?2",
                params![task_type, candidate_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((cand_raw, active_flag)) = row else {
            return Ok((false, None, "candidate_not_found".to_owned()));
        };
        let mut cand: ParetoCandidate = serde_json::from_str(&cand_raw)?;
        if cand.status != "pending_canary" || active_flag != 0 {
            let reason = format!("invalid_state_transition_from_{}", cand.status);
            return Ok((false, Some(cand), reason));
        }
        cand.active = false;
        cand.status = "rejected".to_owned();
        let sig = cand.policy_signature();
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE candidates SET payload=?1, active=0 WHERE task_type=?2 AND candidate_id=?3",
            params![serde_json::to_string(&cand)?, task_type, candidate_id],
        )?;
        Self::audit(
            &tx,
            task_type,
            candidate_id,
            "canary_rejected",
            &format!(
                "{reason}|run_id={}|sig={sig}",
                run_id.unwrap_or("unspecified")
            ),
        )?;
        tx.commit()?;
        Ok((true, Some(cand), "canary_rejected".to_owned()))
    }

    pub fn latest_promotion(&self, task_type: &str) -> HarmonyResult<Option<Value>> {
        let db = self.db.lock();
        let row: Option<PromotionEventRow> = db
            .query_row(
                "SELECT candidate_id, run_id, reason, before_effective_json, after_effective_json,
                        hypervolume_before, hypervolume_after, promoted_at
                 FROM promotion_events
                 WHERE task_type=?1
                 ORDER BY id DESC LIMIT 1",
                [task_type],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                },
            )
            .optional()?;
        let Some((
            candidate_id,
            run_id,
            reason,
            before_raw,
            after_raw,
            hypervolume_before,
            hypervolume_after,
            promoted_at,
        )) = row
        else {
            return Ok(None);
        };
        let before_effective: Value = serde_json::from_str(&before_raw).unwrap_or(Value::Null);
        let after_effective: Value = serde_json::from_str(&after_raw).unwrap_or(Value::Null);
        Ok(Some(json!({
            "candidate_id": candidate_id,
            "run_id": run_id,
            "reason": reason,
            "before_effective": before_effective,
            "after_effective": after_effective,
            "hypervolume_before": hypervolume_before,
            "hypervolume_after": hypervolume_after,
            "promoted_at": promoted_at,
        })))
    }
}

pub struct HarmonyHarnessManager {
    storage_dir: PathBuf,
    pub ceiling: AdminSafetyCeiling,
    pub archive: ParetoArchive,
    pub evolver: FactorizedEvolver,
    canary_failures: Mutex<BTreeMap<String, usize>>,
    live_feedback: Mutex<BTreeMap<String, (HarmonyFeedbackTick, Value)>>,
}

impl HarmonyHarnessManager {
    pub fn open(storage_dir: impl AsRef<Path>, ceiling: AdminSafetyCeiling) -> HarmonyResult<Self> {
        let storage_dir = storage_dir.as_ref().to_path_buf();
        let archive = ParetoArchive::open(storage_dir.join("harmony_pareto.sqlite3"), ceiling)?;
        let evolver = archive.evolver;
        Ok(Self {
            storage_dir,
            ceiling,
            archive,
            evolver,
            canary_failures: Mutex::new(BTreeMap::new()),
            live_feedback: Mutex::new(BTreeMap::new()),
        })
    }

    #[must_use]
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    pub fn ensure_seed(&self, task_type: &str) -> HarmonyResult<ParetoCandidate> {
        let existing = self.archive.list_candidates(Some(task_type), true)?;
        if let Some(first) = existing.into_iter().next() {
            return Ok(first);
        }
        let mut general = GeneralHarness::default();
        if let Some(seed_tok) = std::env::var("AIOS_HARMONY_SEED_MAX_TOKENS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
        {
            general.max_output_tokens = seed_tok.clamp(
                self.evolver.ceiling.min_output_tokens_floor,
                self.evolver.ceiling.max_output_tokens_cap,
            );
        }
        let mut seed = ParetoCandidate {
            candidate_id: format!("{task_type}_gen0_seed"),
            task_type: task_type.to_owned(),
            generation: 0,
            general,
            env: EnvAdaptation::with_task_type(task_type),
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
        self.archive.register_candidate(&mut seed)?;
        Ok(seed)
    }

    pub fn compose(
        &self,
        task_type: &str,
        preference: &str,
    ) -> HarmonyResult<ComposedHarnessPolicy> {
        let seed = self.ensure_seed(task_type)?;
        let weights = preference_weights_for(preference);
        let chosen = self
            .archive
            .select_by_preference(task_type, preference)?
            .unwrap_or(seed);
        Ok(ComposedHarnessPolicy {
            candidate_id: chosen.candidate_id,
            preference_name: preference.to_owned(),
            preference_weights: weights,
            general: chosen.general,
            env: chosen.env,
            objectives: chosen.objectives,
            generation: chosen.generation,
            is_canary: false,
        })
    }

    pub fn select_for_execution(
        &self,
        task_type: &str,
        preference: &str,
        allow_canary: bool,
    ) -> HarmonyResult<ComposedHarnessPolicy> {
        self.ensure_seed(task_type)?;
        let weights = preference_weights_for(preference);
        if allow_canary {
            let pending = self.archive.list_pending_candidates(Some(task_type))?;
            if let Some(canary) = pending.into_iter().next() {
                return Ok(ComposedHarnessPolicy {
                    candidate_id: canary.candidate_id,
                    preference_name: preference.to_owned(),
                    preference_weights: weights,
                    general: canary.general,
                    env: canary.env,
                    objectives: canary.objectives,
                    generation: canary.generation,
                    is_canary: true,
                });
            }
        }
        self.compose(task_type, preference)
    }

    /// Server-generated request keys keep runtime feedback canaries on a
    /// deterministic 1/16 share of consenting traffic.
    pub fn select_for_runtime_execution(
        &self,
        task_type: &str,
        preference: &str,
        allow_canary: bool,
        request_id: &str,
    ) -> HarmonyResult<ComposedHarnessPolicy> {
        let selector = Sha256::digest(request_id.as_bytes())[0];
        self.select_for_execution(task_type, preference, allow_canary && selector & 15 == 0)
    }

    pub fn record_live_outcome_and_guard(
        &self,
        task_type: &str,
        candidate_id: &str,
        succeeded: bool,
        security_ok: bool,
        failure_threshold: usize,
    ) -> HarmonyResult<Value> {
        if !security_ok {
            let rolled = self.archive.deactivate_candidate(
                task_type,
                candidate_id,
                "canary_security_violation",
            )?;
            self.canary_failures.lock().remove(candidate_id);
            return Ok(json!({
                "rolled_back": rolled,
                "reason": "canary_security_violation",
            }));
        }
        if succeeded {
            self.canary_failures
                .lock()
                .insert(candidate_id.to_owned(), 0);
            return Ok(json!({"rolled_back": false, "reason": "ok"}));
        }
        let mut counts = self.canary_failures.lock();
        let next = counts.get(candidate_id).copied().unwrap_or(0) + 1;
        counts.insert(candidate_id.to_owned(), next);
        if next >= failure_threshold.max(1) {
            counts.remove(candidate_id);
            drop(counts);
            let reason = format!("canary_consecutive_failures_{next}");
            let rolled = self
                .archive
                .deactivate_candidate(task_type, candidate_id, &reason)?;
            return Ok(json!({"rolled_back": rolled, "reason": reason}));
        }
        Ok(json!({"rolled_back": false, "consecutive_failures": next}))
    }

    pub fn begin_canary_run(
        &self,
        run_id: &str,
        task_type: &str,
        candidate_id: &str,
        policy_signature: &str,
        effective_policy: &Value,
        tenant_id: &str,
    ) -> HarmonyResult<(bool, String)> {
        self.archive.begin_canary_run(
            run_id,
            task_type,
            candidate_id,
            policy_signature,
            effective_policy,
            tenant_id,
        )
    }

    pub fn complete_canary_run(
        &self,
        run_id: &str,
        succeeded: bool,
        security_ok: bool,
        telemetry: &Value,
        effective_policy: Option<&Value>,
    ) -> HarmonyResult<(bool, Option<ObjectiveVector>, String)> {
        self.archive.complete_canary_run(
            run_id,
            succeeded,
            security_ok,
            telemetry,
            effective_policy,
        )
    }

    pub fn promote_from_attested_run(
        &self,
        task_type: &str,
        candidate_id: &str,
        run_id: &str,
        tenant_id: &str,
        policy_signature: Option<&str>,
        reason: &str,
    ) -> HarmonyResult<(bool, Option<ParetoCandidate>, String)> {
        self.archive.promote_from_attested_run(
            task_type,
            candidate_id,
            run_id,
            tenant_id,
            policy_signature,
            reason,
        )
    }

    /// Consume an in-process scheduler observation measured against its job
    /// deadline. A failed SLO cannot enter the active Pareto archive.
    #[allow(clippy::too_many_arguments)]
    pub fn evolve_from_scheduler_feedback(
        &self,
        policy: &ComposedHarnessPolicy,
        telemetry: &Value,
        tick: &HarmonyFeedbackTick,
        succeeded: bool,
        security_ok: bool,
        run_id: &str,
        tenant_id: &str,
        auto_promote_canary: bool,
    ) -> HarmonyResult<Value> {
        let task_type = &tick.task_type;
        if task_type != &policy.env.task_type || !valid_scheduler_tick(tick) {
            return Ok(json!({"action": "invalid_runtime_feedback"}));
        }

        let mut latest = self.live_feedback.lock();
        if latest
            .get(task_type)
            .is_some_and(|(last, _)| last.observed_at >= tick.observed_at)
        {
            return Ok(json!({"action": "ignored_stale_runtime_feedback"}));
        }
        if latest.len() >= 128 && !latest.contains_key(task_type) {
            return Ok(json!({"action": "runtime_feedback_capacity_reached"}));
        }
        let reason = feedback_violation(tick, security_ok);
        let action = if !policy.is_canary && policy.generation > 0 && reason.is_some() {
            let reason = reason.unwrap_or_default();
            let rolled =
                self.archive
                    .deactivate_candidate(task_type, &policy.candidate_id, reason)?;
            json!({"action": "auto_rollback", "reason": reason, "rolled_back": rolled})
        } else if !policy.is_canary
            && tick.pressure_level == PressureLevel::Nominal
            && reason.is_none()
        {
            json!({"action": "runtime_feedback_observed"})
        } else if policy.is_canary
            && !self.archive.get_canary_run(run_id)?.is_some_and(|run| {
                run["task_type"] == *task_type
                    && run["candidate_id"] == policy.candidate_id
                    && run["tenant_id"] == tenant_id
                    && run["policy_signature"] == policy.policy_signature()
            })
        {
            json!({"action": "canary_missing_attested_execution"})
        } else {
            let mut measured = match telemetry.as_object() {
                Some(object) => Value::Object(object.clone()),
                None => json!({}),
            };
            measured["runtime_feedback"] = serde_json::to_value(tick)?;
            self.evolve_from_runtime_feedback(
                task_type,
                policy,
                &measured,
                succeeded && (!policy.is_canary || reason.is_none()),
                security_ok,
                Some(run_id),
                tenant_id,
                auto_promote_canary,
            )?
        };
        latest.insert(task_type.clone(), (tick.clone(), action.clone()));
        Ok(action)
    }

    // Preserve the existing policy-feedback API used by aiosd.
    #[allow(clippy::too_many_arguments)]
    pub fn evolve_from_runtime_feedback(
        &self,
        task_type: &str,
        policy: &ComposedHarnessPolicy,
        telemetry: &Value,
        succeeded: bool,
        security_ok: bool,
        run_id: Option<&str>,
        tenant_id: &str,
        auto_promote_canary: bool,
    ) -> HarmonyResult<Value> {
        let measured_obj = ParetoArchive::compute_objectives_from_run(
            &policy.env,
            telemetry,
            succeeded,
            security_ok,
        );
        let pending_ids: Vec<String> = self
            .archive
            .list_pending_candidates(Some(task_type))?
            .into_iter()
            .map(|c| c.candidate_id)
            .collect();
        let executed_was_canary =
            policy.is_canary || pending_ids.iter().any(|id| id == &policy.candidate_id);
        let mut promoted_executed = false;
        let mut canary_decision: Option<String> = None;

        if executed_was_canary {
            let effective_run_id = run_id
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("canary_{task_type}_{}", now_micros()));
            let existing_run = self.archive.get_canary_run(&effective_run_id)?;
            if existing_run.is_none() {
                let (b_ok, b_reason) = self.archive.begin_canary_run(
                    &effective_run_id,
                    task_type,
                    &policy.candidate_id,
                    &policy.policy_signature(),
                    &ParetoArchive::expected_effective_policy(&policy.general, &policy.env),
                    tenant_id,
                )?;
                if !b_ok {
                    return Ok(json!({
                        "action": "canary_begin_rejected",
                        "accepted": false,
                        "promoted_active": false,
                        "executed_canary_promoted": false,
                        "reason": b_reason,
                        "run_id": effective_run_id,
                        "candidate_id": policy.candidate_id,
                    }));
                }
            }
            let is_started = existing_run
                .as_ref()
                .is_none_or(|r| r["state"] == "started");
            if is_started {
                let (c_ok, _, c_reason) = self.archive.complete_canary_run(
                    &effective_run_id,
                    succeeded,
                    security_ok,
                    telemetry,
                    None,
                )?;
                if !c_ok {
                    return Ok(json!({
                        "action": "canary_complete_rejected",
                        "accepted": false,
                        "promoted_active": false,
                        "executed_canary_promoted": false,
                        "reason": c_reason,
                        "run_id": effective_run_id,
                        "candidate_id": policy.candidate_id,
                    }));
                }
            }
            if succeeded && security_ok {
                if auto_promote_canary {
                    let (p_ok, _, p_reason) = self.archive.promote_from_attested_run(
                        task_type,
                        &policy.candidate_id,
                        &effective_run_id,
                        tenant_id,
                        Some(&policy.policy_signature()),
                        "live_canary_measured_pass",
                    )?;
                    promoted_executed = p_ok;
                    canary_decision = Some(p_reason);
                } else {
                    return Ok(json!({
                        "action": "canary_completed_awaiting_promote",
                        "accepted": true,
                        "promoted_active": false,
                        "executed_canary_promoted": false,
                        "canary_decision": "completed_pass_awaiting_manual_promote",
                        "status": "pending_canary",
                        "candidate_id": policy.candidate_id,
                        "generation": policy.generation,
                        "reason": "completed_pass_awaiting_manual_promote",
                        "run_id": effective_run_id,
                        "tenant_id": tenant_id,
                        "policy_signature": policy.policy_signature(),
                        "evaluated_parent_id": policy.candidate_id,
                        "parent_measured_objectives": measured_obj,
                    }));
                }
            } else {
                let fail_reason = if !security_ok {
                    "live_canary_security_violation"
                } else {
                    "live_canary_execution_failed"
                };
                let (_, _, r_reason) = self.archive.reject_canary(
                    task_type,
                    &policy.candidate_id,
                    fail_reason,
                    Some(&effective_run_id),
                )?;
                return Ok(json!({
                    "action": "canary_rejected",
                    "accepted": false,
                    "promoted_active": false,
                    "executed_canary_promoted": false,
                    "canary_decision": r_reason,
                    "status": "rejected",
                    "candidate_id": policy.candidate_id,
                    "generation": policy.generation,
                    "reason": fail_reason,
                    "run_id": effective_run_id,
                    "tenant_id": tenant_id,
                    "policy_signature": policy.policy_signature(),
                    "evaluated_parent_id": policy.candidate_id,
                    "parent_measured_objectives": measured_obj,
                }));
            }
        } else {
            let guard = self.record_live_outcome_and_guard(
                task_type,
                &policy.candidate_id,
                succeeded,
                security_ok,
                2,
            )?;
            if guard["rolled_back"] == true {
                return Ok(json!({
                    "action": "auto_rollback",
                    "promoted_active": false,
                    "rolled_back": true,
                    "reason": guard["reason"],
                }));
            }
        }

        let seed = self.ensure_seed(task_type)?;
        let active = self.archive.list_candidates(Some(task_type), true)?;
        let parent = active
            .into_iter()
            .find(|c| c.candidate_id == policy.candidate_id)
            .unwrap_or(seed);

        let new_gen = self.evolver.mutate_general(&parent.general, telemetry);
        let new_env = self.evolver.mutate_env(&parent.env, telemetry);
        let next_gen = parent.generation + 1;
        let cid = format!(
            "{task_type}_gen{next_gen}_{}_{}",
            &new_gen.signature()[..6],
            &new_env.signature()[..6]
        );
        let mut proposal = ParetoCandidate {
            candidate_id: cid,
            task_type: task_type.to_owned(),
            generation: next_gen,
            general: new_gen.clone(),
            env: new_env.clone(),
            objectives: ObjectiveVector {
                correctness: 0.0,
                security_compliance: 1.0,
                efficiency: 0.0,
            },
            parent_ids: vec![parent.candidate_id],
            operator: if telemetry["runtime_feedback"].is_object() {
                "runtime_feedback_mutate".to_owned()
            } else {
                "factorized_mutate".to_owned()
            },
            created_at: now_secs(),
            active: false,
            status: "pending_canary".to_owned(),
        };
        let (accepted, reason) = self.archive.register_candidate(&mut proposal)?;
        let mut response = json!({
            "action": if accepted { "proposed_pending_canary" } else { "rejected" },
            "accepted": accepted,
            "promoted_active": proposal.active && proposal.status == "measured",
            "executed_canary_promoted": promoted_executed,
            "canary_decision": canary_decision,
            "status": if accepted { proposal.status } else { "rejected".to_owned() },
            "candidate_id": proposal.candidate_id,
            "generation": proposal.generation,
            "reason": reason,
            "run_id": run_id,
            "tenant_id": tenant_id,
            "evaluated_parent_id": policy.candidate_id,
            "parent_measured_objectives": measured_obj,
            "proposed_general": new_gen,
            "proposed_env": new_env,
        });
        if promoted_executed {
            if let Some(promo) = self.archive.latest_promotion(task_type)? {
                if let Some(obj) = response.as_object_mut() {
                    obj.insert(
                        "promoted_candidate_id".to_owned(),
                        promo["candidate_id"].clone(),
                    );
                    obj.insert(
                        "before_effective".to_owned(),
                        promo["before_effective"].clone(),
                    );
                    obj.insert(
                        "after_effective".to_owned(),
                        promo["after_effective"].clone(),
                    );
                    obj.insert(
                        "hypervolume_before".to_owned(),
                        promo["hypervolume_before"].clone(),
                    );
                    obj.insert(
                        "hypervolume_after".to_owned(),
                        promo["hypervolume_after"].clone(),
                    );
                }
            }
        }
        Ok(response)
    }

    pub fn snapshot(&self, task_type: &str) -> HarmonyResult<Value> {
        let frontier = self.archive.pareto_frontier(task_type)?;
        let pending = self.archive.list_pending_candidates(Some(task_type))?;
        let active_count = self.archive.list_candidates(Some(task_type), true)?.len();
        let hv3d = ParetoArchive::compute_hypervolume_3d(&frontier);
        let winners = self.archive.moead_subproblem_winners(task_type)?;
        let recent_audit = self.archive.audit_log(10)?;
        let last_promotion = self
            .archive
            .latest_promotion(task_type)?
            .unwrap_or(Value::Null);
        let runtime_feedback = self
            .live_feedback
            .lock()
            .get(task_type)
            .map(|(tick, action)| json!({"tick": tick, "decision": action}));
        Ok(json!({
            "task_type": task_type,
            "runtime_feedback": runtime_feedback,
            "total_active_candidates": active_count,
            "pending_canary_count": pending.len(),
            "pending_candidates": pending,
            "pareto_frontier_size": frontier.len(),
            "hypervolume_3d": hv3d,
            "pareto_frontier": frontier,
            "moead_winners": winners,
            "recent_audit": recent_audit,
            "last_promotion": last_promotion,
        }))
    }

    pub fn rollback_to(&self, task_type: &str, target_generation: u64) -> HarmonyResult<usize> {
        self.archive.rollback_to(task_type, target_generation)
    }
}

const MIN_RUNTIME_SLO_HIT_RATE: f64 = 0.95;

fn valid_scheduler_tick(tick: &HarmonyFeedbackTick) -> bool {
    !tick.task_type.is_empty()
        && tick.urgent_p95_ms.is_finite()
        && tick.urgent_p95_ms >= 0.0
        && (0.0..=1.0).contains(&tick.slo_hit_rate)
        && tick.group_commit_avg_batch.is_finite()
        && tick.group_commit_avg_batch >= 0.0
        && tick.observed_at.is_finite()
        && tick.observed_at > 0.0
}

fn feedback_violation(tick: &HarmonyFeedbackTick, security_ok: bool) -> Option<&'static str> {
    if !security_ok {
        Some("runtime_security_violation")
    } else if tick.oom_kills > 0 {
        Some("runtime_oom_kill")
    } else if tick.slo_hit_rate < MIN_RUNTIME_SLO_HIT_RATE {
        Some("runtime_slo_degradation")
    } else {
        None
    }
}
