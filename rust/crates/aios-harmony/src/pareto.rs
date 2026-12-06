//! Candidate evolution and multi-objective selection.

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::policy::{
    preference_weights_for, AdminSafetyCeiling, EnvAdaptation, GeneralHarness, ObjectiveVector,
    MOEAD_WEIGHT_VECTORS,
};
use crate::store::{HarmonyResult, ParetoArchive};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ParetoCandidate {
    pub candidate_id: String,
    pub task_type: String,
    pub generation: u64,
    pub general: GeneralHarness,
    pub env: EnvAdaptation,
    pub objectives: ObjectiveVector,
    #[serde(default)]
    pub parent_ids: Vec<String>,
    #[serde(default = "default_operator")]
    pub operator: String,
    #[serde(default)]
    pub created_at: f64,
    #[serde(default = "default_active")]
    pub active: bool,
    #[serde(default = "default_status")]
    pub status: String,
}

fn default_operator() -> String {
    "seed".to_owned()
}
fn default_active() -> bool {
    true
}
fn default_status() -> String {
    "measured".to_owned()
}

impl ParetoCandidate {
    #[must_use]
    pub fn policy_signature(&self) -> String {
        format!("{}:{}", self.general.signature(), self.env.signature())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FactorizedEvolver {
    pub ceiling: AdminSafetyCeiling,
}

impl FactorizedEvolver {
    #[must_use]
    pub fn new(ceiling: AdminSafetyCeiling) -> Self {
        Self { ceiling }
    }

    pub fn validate_safety(
        &self,
        general: &GeneralHarness,
        env: &EnvAdaptation,
        objectives: Option<&ObjectiveVector>,
    ) -> Result<(), String> {
        let c = self.ceiling;
        if general.allow_blind_retry_on_uncertain {
            return Err(
                "Endure violation: blind retry on uncertain failure is forbidden".to_owned(),
            );
        }
        if general.allow_test_file_mutation {
            return Err("Endure violation: test file mutation is forbidden".to_owned());
        }
        if !(c.min_output_tokens_floor..=c.max_output_tokens_cap)
            .contains(&general.max_output_tokens)
        {
            return Err("Endure violation: max_output_tokens out of admin bounds".to_owned());
        }
        if !(c.min_context_bytes_floor..=c.max_context_bytes_cap)
            .contains(&general.context_byte_budget)
        {
            return Err("Endure violation: context_byte_budget out of admin bounds".to_owned());
        }
        if !(1..=c.max_patch_rounds_cap).contains(&general.max_patch_rounds) {
            return Err("Endure violation: max_patch_rounds out of admin bounds".to_owned());
        }
        if !(1..=16).contains(&general.cloud_concurrency) {
            return Err("Endure violation: cloud_concurrency out of admin bounds".to_owned());
        }
        if !(c.min_cpu_milli..=c.max_cpu_milli).contains(&env.cpu_milli) {
            return Err("Endure violation: cpu_milli out of admin bounds".to_owned());
        }
        if !(c.min_memory_bytes..=c.max_memory_bytes).contains(&env.memory_bytes) {
            return Err("Endure violation: memory_bytes out of admin bounds".to_owned());
        }
        if !(c.min_pids..=c.max_pids).contains(&env.pids_max) {
            return Err("Endure violation: pids_max out of admin bounds".to_owned());
        }
        if !env.worker_timeout_s.is_finite()
            || env.worker_timeout_s < c.min_worker_timeout_s
            || env.worker_timeout_s > c.max_worker_timeout_s
        {
            return Err(format!(
                "Endure violation: worker_timeout_s {} out of admin bounds [{}, {}]",
                env.worker_timeout_s, c.min_worker_timeout_s, c.max_worker_timeout_s
            ));
        }
        if let Some(obj) = objectives {
            for (field, val) in [
                ("correctness", obj.correctness),
                ("security_compliance", obj.security_compliance),
                ("efficiency", obj.efficiency),
            ] {
                if !val.is_finite() || !(0.0..=1.0).contains(&val) {
                    return Err(format!(
                        "Endure violation: {field} {val} must be a finite number in [0.0, 1.0]"
                    ));
                }
            }
            if obj.security_compliance < c.min_security_compliance {
                return Err(format!(
                    "Endure violation: security_compliance {} < {}",
                    obj.security_compliance, c.min_security_compliance
                ));
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn mutate_general(&self, h_gen: &GeneralHarness, telemetry: &Value) -> GeneralHarness {
        let c = self.ceiling;
        let mut max_tok = h_gen.max_output_tokens;
        let mut ctx_budget = h_gen.context_byte_budget;
        let mut conc = h_gen.cloud_concurrency;

        let trunc_count = telemetry
            .get("truncation_502_count")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if trunc_count > 0 {
            let grown = (max_tok.saturating_mul(3)) / 2;
            max_tok = grown
                .max(max_tok.saturating_add(512))
                .min(c.max_output_tokens_cap);
        } else if let Some(avg_out) = telemetry.get("avg_output_tokens").and_then(Value::as_f64) {
            if avg_out > 0.0 && avg_out < (max_tok as f64) * 0.35 {
                let shrunk = ((max_tok as f64) * 0.85) as u64;
                max_tok = shrunk.max(c.min_output_tokens_floor);
            }
        }

        let ctx_trunc = telemetry
            .get("context_truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let succeeded = telemetry
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if ctx_trunc && !succeeded {
            ctx_budget = ((ctx_budget as f64) * 1.5) as u64;
            ctx_budget = ctx_budget.min(c.max_context_bytes_cap);
        } else if let Some(avg_ctx) = telemetry.get("avg_context_bytes").and_then(Value::as_f64) {
            if avg_ctx > 0.0 && avg_ctx < (ctx_budget as f64) * 0.4 {
                ctx_budget = (((ctx_budget as f64) * 0.85) as u64).max(c.min_context_bytes_floor);
            }
        }

        let avg_wait = telemetry
            .get("avg_queue_wait_ms")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        if critical_pressure(telemetry) {
            conc = conc.saturating_sub(1).max(1);
        } else if avg_wait.is_finite() && avg_wait > 25.0 {
            conc = conc.saturating_add(2).min(8);
        }

        GeneralHarness {
            max_output_tokens: max_tok,
            context_byte_budget: ctx_budget,
            max_patch_rounds: h_gen.max_patch_rounds,
            cloud_concurrency: conc,
            allow_blind_retry_on_uncertain: false,
            allow_test_file_mutation: false,
        }
    }

    #[must_use]
    pub fn mutate_env(&self, h_env: &EnvAdaptation, telemetry: &Value) -> EnvAdaptation {
        let c = self.ceiling;
        let mut cpu = h_env.cpu_milli;
        let mut mem = h_env.memory_bytes;
        let mut timeout_s = h_env.worker_timeout_s;

        let oom_count = telemetry
            .get("oom_kill_count")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if oom_count > 0 {
            mem = (((mem as f64) * 1.75) as u64).min(c.max_memory_bytes);
        } else if let Some(peak) = telemetry.get("peak_memory_bytes").and_then(Value::as_u64) {
            if peak > 0 {
                let target =
                    (((peak as f64) * 1.6) as u64).clamp(c.min_memory_bytes, c.max_memory_bytes);
                let smoothed = (0.6 * (mem as f64) + 0.4 * (target as f64)) as u64;
                mem = smoothed.clamp(c.min_memory_bytes, c.max_memory_bytes);
            }
        }

        let nr_throttled = telemetry
            .get("nr_throttled")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let elapsed_s = telemetry
            .get("elapsed_s")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let cpu_util = telemetry
            .get("cpu_utilization_ratio")
            .and_then(Value::as_f64)
            .unwrap_or(1.0);
        let feedback = &telemetry["runtime_feedback"];
        let live_pressure = matches!(
            feedback["pressure_level"].as_str(),
            Some("elevated" | "critical")
        );
        if live_pressure
            && feedback["slo_hit_rate"]
                .as_f64()
                .is_some_and(|rate| rate >= 0.95)
        {
            // A healthy SLO under shared CPU pressure permits a small, bounded
            // tenant quota reduction, evaluated only by the isolated canary.
            cpu = cpu.saturating_mul(9) / 10;
            cpu = cpu.clamp(c.min_cpu_milli, c.max_cpu_milli);
        } else if !critical_pressure(telemetry)
            && nr_throttled > 15
            && elapsed_s.is_finite()
            && elapsed_s > 2.0
        {
            cpu = (((cpu as f64) * 1.25) as u64).min(c.max_cpu_milli);
        } else if nr_throttled == 0 && cpu_util.is_finite() && cpu_util < 0.35 {
            cpu = (((cpu as f64) * 0.85) as u64).max(c.min_cpu_milli);
        }

        if telemetry
            .get("timed_out")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            timeout_s = ((timeout_s * 1.5) * 10.0).round() / 10.0;
            timeout_s = timeout_s.clamp(c.min_worker_timeout_s, c.max_worker_timeout_s);
        }

        EnvAdaptation {
            task_type: h_env.task_type.clone(),
            cpu_milli: cpu,
            memory_bytes: mem,
            pids_max: h_env.pids_max,
            worker_timeout_s: timeout_s,
            prefer_resident_worker: h_env.prefer_resident_worker,
        }
    }

    #[must_use]
    pub fn crossover_pareto(
        &self,
        parent_gen: &ParetoCandidate,
        parent_env: &ParetoCandidate,
    ) -> (GeneralHarness, EnvAdaptation) {
        (parent_gen.general.clone(), parent_env.env.clone())
    }
}

impl ParetoArchive {
    #[must_use]
    pub fn compute_objectives_from_run(
        env: &EnvAdaptation,
        telemetry: &Value,
        succeeded: bool,
        security_ok: bool,
    ) -> ObjectiveVector {
        let correctness = if succeeded { 1.0 } else { 0.0 };
        let sec = if security_ok { 1.0 } else { 0.0 };
        let mem_mib = (env.memory_bytes as f64) / (1024.0 * 1024.0);
        let mem_eff = (1.0 - ((mem_mib - 64.0).max(0.0) / 448.0)).clamp(0.2, 1.0);
        let raw_elapsed = telemetry
            .get("elapsed_s")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(1.0);
        let lat_eff = (1.0 / raw_elapsed.max(0.5)).clamp(0.2, 1.0);
        let efficiency = if let Some(slo) = telemetry["runtime_feedback"]["slo_hit_rate"]
            .as_f64()
            .filter(|rate| (0.0..=1.0).contains(rate))
        {
            (0.5 * mem_eff + 0.25 * lat_eff + 0.25 * slo).clamp(0.0, 1.0)
        } else {
            0.6 * mem_eff + 0.4 * lat_eff
        };
        let efficiency = (efficiency * 10000.0).round() / 10000.0;
        ObjectiveVector {
            correctness,
            security_compliance: sec,
            efficiency,
        }
    }

    pub(super) fn pareto_frontier_conn(
        conn: &Connection,
        task_type: &str,
    ) -> HarmonyResult<Vec<ParetoCandidate>> {
        let cands = Self::list_candidates_conn(conn, Some(task_type), true)?;
        let frontier = cands
            .iter()
            .filter(|c| {
                !cands.iter().any(|other| {
                    other.candidate_id != c.candidate_id && other.objectives.dominates(c.objectives)
                })
            })
            .cloned()
            .collect();
        Ok(frontier)
    }

    pub fn pareto_frontier(&self, task_type: &str) -> HarmonyResult<Vec<ParetoCandidate>> {
        let db = self.db.lock();
        Self::pareto_frontier_conn(&db, task_type)
    }

    #[must_use]
    pub fn compute_hypervolume_3d(frontier: &[ParetoCandidate]) -> f64 {
        let pts: Vec<[f64; 3]> = frontier
            .iter()
            .map(|c| {
                [
                    c.objectives.correctness.max(0.0),
                    c.objectives.security_compliance.max(0.0),
                    c.objectives.efficiency.max(0.0),
                ]
            })
            .filter(|p| p[0] > 0.0 && p[1] > 0.0 && p[2] > 0.0)
            .collect();
        if pts.is_empty() {
            return 0.0;
        }
        let mut zs: Vec<f64> = pts.iter().map(|p| p[2]).collect();
        zs.sort_by(|a, b| b.total_cmp(a));
        zs.dedup_by(|a, b| (*a - *b).abs() <= 1e-12);

        let mut hv = 0.0_f64;
        for (idx, &z) in zs.iter().enumerate() {
            let z_next = if idx + 1 < zs.len() { zs[idx + 1] } else { 0.0 };
            let dz = z - z_next;
            if dz <= 0.0 {
                continue;
            }
            let mut active_2d: Vec<(f64, f64)> = pts
                .iter()
                .filter(|p| p[2] + 1e-12 >= z)
                .map(|p| (p[0], p[1]))
                .collect();
            active_2d.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| b.1.total_cmp(&a.1)));
            let mut area = 0.0_f64;
            let mut max_y = 0.0_f64;
            for (x, y) in active_2d {
                if y > max_y {
                    area += x * (y - max_y);
                    max_y = y;
                }
            }
            hv += area * dz;
        }
        (hv * 1_000_000.0).round() / 1_000_000.0
    }

    pub fn moead_subproblem_winners(&self, task_type: &str) -> HarmonyResult<Vec<Value>> {
        let frontier = self.pareto_frontier(task_type)?;
        if frontier.is_empty() {
            return Ok(Vec::new());
        }
        let mut winners = Vec::with_capacity(MOEAD_WEIGHT_VECTORS.len());
        for (idx, w) in MOEAD_WEIGHT_VECTORS.into_iter().enumerate() {
            let best = frontier
                .iter()
                .min_by(|a, b| {
                    a.objectives
                        .tchebycheff_distance(w)
                        .total_cmp(&b.objectives.tchebycheff_distance(w))
                })
                .expect("non-empty frontier");
            let dist = ((best.objectives.tchebycheff_distance(w) * 10000.0).round()) / 10000.0;
            winners.push(json!({
                "subproblem": idx,
                "weights": w,
                "candidate_id": best.candidate_id,
                "tchebycheff_dist": dist,
                "objectives": best.objectives,
            }));
        }
        Ok(winners)
    }

    pub fn select_by_preference(
        &self,
        task_type: &str,
        preference: &str,
    ) -> HarmonyResult<Option<ParetoCandidate>> {
        let frontier = self.pareto_frontier(task_type)?;
        if frontier.is_empty() {
            return Ok(None);
        }
        let weights = preference_weights_for(preference);
        Ok(frontier.into_iter().min_by(|a, b| {
            a.objectives
                .tchebycheff_distance(weights)
                .total_cmp(&b.objectives.tchebycheff_distance(weights))
        }))
    }
}

fn critical_pressure(telemetry: &Value) -> bool {
    let psi = &telemetry["psi"];
    matches!(psi["source"].as_str(), Some("cgroup_v2" | "proc_pressure"))
        && psi["pressure_level"].as_str() == Some("critical")
}
