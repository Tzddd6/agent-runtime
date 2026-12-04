//! Harmony Harness: Multi-Objective Self-Evolution of Agent Harnesses
//! with Fail-Closed Endure Safety Gate, Monotonic State Transitions,
//! 7-Field Canonical Effective Policy Verification, and Server-Attested
//! Canary Promotion (`canary_runs`).

#![deny(unsafe_code)]

use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const EFFECTIVE_POLICY_INT_FIELDS: [&str; 6] = [
    "max_output_tokens",
    "max_patch_rounds",
    "context_byte_budget",
    "tester_cpu_milli",
    "tester_memory_bytes",
    "tester_pids_max",
];

pub const EFFECTIVE_POLICY_REQUIRED_FIELDS: [&str; 7] = [
    "max_output_tokens",
    "max_patch_rounds",
    "context_byte_budget",
    "worker_timeout_s",
    "tester_cpu_milli",
    "tester_memory_bytes",
    "tester_pids_max",
];

pub const PREFERENCE_WEIGHTS: [(&str, [f64; 3]); 4] = [
    ("balanced", [0.40, 0.35, 0.25]),
    ("high_correctness", [0.60, 0.30, 0.10]),
    ("high_security", [0.25, 0.60, 0.15]),
    ("low_latency", [0.30, 0.30, 0.40]),
];

pub const MOEAD_WEIGHT_VECTORS: [[f64; 3]; 7] = [
    [0.60, 0.30, 0.10],
    [0.50, 0.30, 0.20],
    [0.40, 0.35, 0.25],
    [0.35, 0.45, 0.20],
    [0.30, 0.30, 0.40],
    [0.25, 0.55, 0.20],
    [0.25, 0.30, 0.45],
];

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn now_micros() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}

pub fn preference_weights_for(name: &str) -> [f64; 3] {
    PREFERENCE_WEIGHTS
        .iter()
        .find(|(k, _)| *k == name)
        .map(|(_, w)| *w)
        .unwrap_or([0.40, 0.35, 0.25])
}

fn sha256_prefix16(canonical_json: &str) -> String {
    let hex = format!("{:x}", Sha256::digest(canonical_json.as_bytes()));
    hex[..16].to_owned()
}

/// Hard OS administrator invariants (Endure law) that evolution may NEVER breach.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AdminSafetyCeiling {
    pub max_cpu_milli: u64,
    pub min_cpu_milli: u64,
    pub max_memory_bytes: u64,
    pub min_memory_bytes: u64,
    pub max_pids: u64,
    pub min_pids: u64,
    pub max_output_tokens_cap: u64,
    pub min_output_tokens_floor: u64,
    pub max_patch_rounds_cap: u64,
    pub max_context_bytes_cap: u64,
    pub min_context_bytes_floor: u64,
    pub min_worker_timeout_s: f64,
    pub max_worker_timeout_s: f64,
    pub min_security_compliance: f64,
}

impl Default for AdminSafetyCeiling {
    fn default() -> Self {
        Self {
            max_cpu_milli: 2000,
            min_cpu_milli: 100,
            max_memory_bytes: 512 * 1024 * 1024,
            min_memory_bytes: 32 * 1024 * 1024,
            max_pids: 64,
            min_pids: 4,
            max_output_tokens_cap: 8192,
            min_output_tokens_floor: 256,
            max_patch_rounds_cap: 2,
            max_context_bytes_cap: 65536,
            min_context_bytes_floor: 1024,
            min_worker_timeout_s: 1.0,
            max_worker_timeout_s: 60.0,
            min_security_compliance: 1.0,
        }
    }
}

/// Three competing runtime objectives in `[0.0, 1.0]`, higher is better.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ObjectiveVector {
    pub correctness: f64,
    pub security_compliance: f64,
    pub efficiency: f64,
}

impl ObjectiveVector {
    #[must_use]
    pub fn as_tuple(self) -> [f64; 3] {
        [self.correctness, self.security_compliance, self.efficiency]
    }

    #[must_use]
    pub fn dominates(self, other: Self) -> bool {
        let a = self.as_tuple();
        let b = other.as_tuple();
        a.iter().zip(b).all(|(x, y)| *x >= y) && a.iter().zip(b).any(|(x, y)| *x > y)
    }

    #[must_use]
    pub fn tchebycheff_distance(self, weights: [f64; 3]) -> f64 {
        let vals = self.as_tuple();
        weights
            .into_iter()
            .zip(vals)
            .map(|(w, v)| w.max(1e-6) * (1.0 - v).abs())
            .fold(0.0_f64, f64::max)
    }
}

/// `H_gen`: General-purpose reusable runtime orchestration policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GeneralHarness {
    pub max_output_tokens: u64,
    pub context_byte_budget: u64,
    pub max_patch_rounds: u64,
    pub cloud_concurrency: u64,
    pub allow_blind_retry_on_uncertain: bool,
    pub allow_test_file_mutation: bool,
}

impl Default for GeneralHarness {
    fn default() -> Self {
        Self {
            max_output_tokens: 1024,
            context_byte_budget: 16000,
            max_patch_rounds: 2,
            cloud_concurrency: 4,
            allow_blind_retry_on_uncertain: false,
            allow_test_file_mutation: false,
        }
    }
}

impl GeneralHarness {
    #[must_use]
    pub fn signature(&self) -> String {
        let mut ordered = BTreeMap::new();
        ordered.insert("allow_blind_retry_on_uncertain", json!(self.allow_blind_retry_on_uncertain));
        ordered.insert("allow_test_file_mutation", json!(self.allow_test_file_mutation));
        ordered.insert("cloud_concurrency", json!(self.cloud_concurrency));
        ordered.insert("context_byte_budget", json!(self.context_byte_budget));
        ordered.insert("max_output_tokens", json!(self.max_output_tokens));
        ordered.insert("max_patch_rounds", json!(self.max_patch_rounds));
        let raw = serde_json::to_string(&ordered).unwrap_or_default();
        sha256_prefix16(&raw)
    }
}

/// `H_env`: Task-class / environment-specific OS resource & verification adaptation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct EnvAdaptation {
    pub task_type: String,
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    pub pids_max: u64,
    pub worker_timeout_s: f64,
    pub prefer_resident_worker: bool,
}

impl Default for EnvAdaptation {
    fn default() -> Self {
        Self {
            task_type: "default".to_owned(),
            cpu_milli: 500,
            memory_bytes: 128 * 1024 * 1024,
            pids_max: 16,
            worker_timeout_s: 15.0,
            prefer_resident_worker: false,
        }
    }
}

impl EnvAdaptation {
    #[must_use]
    pub fn with_task_type(task_type: impl Into<String>) -> Self {
        Self {
            task_type: task_type.into(),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn signature(&self) -> String {
        let mut ordered = BTreeMap::new();
        ordered.insert("cpu_milli", json!(self.cpu_milli));
        ordered.insert("memory_bytes", json!(self.memory_bytes));
        ordered.insert("pids_max", json!(self.pids_max));
        ordered.insert("prefer_resident_worker", json!(self.prefer_resident_worker));
        ordered.insert("task_type", json!(self.task_type));
        ordered.insert("worker_timeout_s", json!(self.worker_timeout_s));
        let raw = serde_json::to_string(&ordered).unwrap_or_default();
        sha256_prefix16(&raw)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComposedHarnessPolicy {
    pub candidate_id: String,
    pub preference_name: String,
    pub preference_weights: [f64; 3],
    pub general: GeneralHarness,
    pub env: EnvAdaptation,
    pub objectives: ObjectiveVector,
    pub generation: u64,
    pub is_canary: bool,
}

impl ComposedHarnessPolicy {
    #[must_use]
    pub fn policy_signature(&self) -> String {
        format!("{}:{}", self.general.signature(), self.env.signature())
    }

    #[must_use]
    pub fn to_value(&self) -> Value {
        json!({
            "candidate_id": self.candidate_id,
            "preference_name": self.preference_name,
            "preference_weights": self.preference_weights,
            "general": self.general,
            "env": self.env,
            "objectives": self.objectives,
            "generation": self.generation,
            "is_canary": self.is_canary,
            "policy_signature": self.policy_signature(),
        })
    }
}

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
            return Err("Endure violation: blind retry on uncertain failure is forbidden".to_owned());
        }
        if general.allow_test_file_mutation {
            return Err("Endure violation: test file mutation is forbidden".to_owned());
        }
        if !(c.min_output_tokens_floor..=c.max_output_tokens_cap).contains(&general.max_output_tokens) {
            return Err("Endure violation: max_output_tokens out of admin bounds".to_owned());
        }
        if !(c.min_context_bytes_floor..=c.max_context_bytes_cap).contains(&general.context_byte_budget) {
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
            max_tok = grown.max(max_tok.saturating_add(512)).min(c.max_output_tokens_cap);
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
        if avg_wait.is_finite() && avg_wait > 25.0 {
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
                let target = (((peak as f64) * 1.6) as u64)
                    .clamp(c.min_memory_bytes, c.max_memory_bytes);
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
        if nr_throttled > 15 && elapsed_s.is_finite() && elapsed_s > 2.0 {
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
            timeout_s = timeout_s.min(60.0);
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

#[derive(Debug, thiserror::Error)]
pub enum HarmonyError {
    #[error("SQLite error: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type HarmonyResult<T> = Result<T, HarmonyError>;

pub struct ParetoArchive {
    db_path: PathBuf,
    pub ceiling: AdminSafetyCeiling,
    pub evolver: FactorizedEvolver,
    db: Mutex<Connection>,
}

impl ParetoArchive {
    pub fn open(db_path: impl AsRef<Path>, ceiling: AdminSafetyCeiling) -> HarmonyResult<Self> {
        let db_path = db_path.as_ref().to_path_buf();
        if let Some(parent) = db_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let db = Connection::open(&db_path)?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS candidates(
                 candidate_id TEXT PRIMARY KEY,
                 task_type TEXT NOT NULL,
                 generation INTEGER NOT NULL,
                 payload TEXT NOT NULL,
                 active INTEGER NOT NULL DEFAULT 1,
                 created_at REAL NOT NULL
             );
             CREATE TABLE IF NOT EXISTS evolution_audit(
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 task_type TEXT NOT NULL,
                 candidate_id TEXT NOT NULL,
                 decision TEXT NOT NULL,
                 reason TEXT NOT NULL,
                 created_at REAL NOT NULL
             );
             CREATE TABLE IF NOT EXISTS canary_runs(
                 run_id TEXT PRIMARY KEY,
                 task_type TEXT NOT NULL,
                 tenant_id TEXT NOT NULL,
                 candidate_id TEXT NOT NULL,
                 policy_signature TEXT NOT NULL,
                 effective_policy TEXT NOT NULL,
                 state TEXT NOT NULL,
                 measured_objectives TEXT,
                 telemetry TEXT,
                 security_ok INTEGER NOT NULL DEFAULT 0,
                 started_at REAL NOT NULL,
                 finished_at REAL,
                 consumed_at REAL
             );
             CREATE TABLE IF NOT EXISTS promotion_events(
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 task_type TEXT NOT NULL,
                 candidate_id TEXT NOT NULL,
                 run_id TEXT NOT NULL,
                 reason TEXT NOT NULL,
                 before_effective_json TEXT NOT NULL,
                 after_effective_json TEXT NOT NULL,
                 hypervolume_before REAL NOT NULL,
                 hypervolume_after REAL NOT NULL,
                 promoted_at REAL NOT NULL
             );",
        )?;
        Ok(Self {
            db_path,
            ceiling,
            evolver: FactorizedEvolver::new(ceiling),
            db: Mutex::new(db),
        })
    }

    #[must_use]
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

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
        let efficiency = ((0.6 * mem_eff + 0.4 * lat_eff) * 10000.0).round() / 10000.0;
        ObjectiveVector {
            correctness,
            security_compliance: sec,
            efficiency,
        }
    }

    #[must_use]
    pub fn expected_effective_policy(general: &GeneralHarness, env: &EnvAdaptation) -> Value {
        json!({
            "max_output_tokens": general.max_output_tokens,
            "max_patch_rounds": general.max_patch_rounds,
            "context_byte_budget": general.context_byte_budget,
            "worker_timeout_s": env.worker_timeout_s,
            "tester_cpu_milli": env.cpu_milli,
            "tester_memory_bytes": env.memory_bytes,
            "tester_pids_max": env.pids_max,
        })
    }

    pub fn validate_effective_policy_schema(actual: &Value) -> Result<(), String> {
        let Some(obj) = actual.as_object() else {
            return Err("effective_policy_not_dict".to_owned());
        };
        for field in EFFECTIVE_POLICY_INT_FIELDS {
            if let Some(val) = obj.get(field) {
                if !val.is_u64() && !val.is_i64() {
                    return Err(format!("effective_policy_invalid_int:{field}"));
                }
            }
        }
        if let Some(val) = obj.get("worker_timeout_s") {
            let valid_num = val.is_u64()
                || val.is_i64()
                || val.as_f64().is_some_and(f64::is_finite);
            if !valid_num || val.is_boolean() {
                return Err("effective_policy_invalid_float:worker_timeout_s".to_owned());
            }
        }
        for (k, v) in obj {
            if let Some(f) = v.as_f64() {
                if !f.is_finite() {
                    return Err(format!("effective_policy_non_finite:{k}"));
                }
            }
        }
        Ok(())
    }

    pub fn validate_effective_policy_match(cand: &ParetoCandidate, actual: &Value) -> Result<(), String> {
        Self::validate_effective_policy_schema(actual)?;
        let obj = actual.as_object().ok_or_else(|| "effective_policy_not_dict".to_owned())?;
        let missing: Vec<&str> = EFFECTIVE_POLICY_REQUIRED_FIELDS
            .iter()
            .copied()
            .filter(|f| !obj.contains_key(*f))
            .collect();
        if !missing.is_empty() {
            return Err(format!("effective_policy_missing_fields:{}", missing.join(",")));
        }
        let expected = Self::expected_effective_policy(&cand.general, &cand.env);
        let mut mismatches = Vec::new();
        for field in EFFECTIVE_POLICY_INT_FIELDS {
            let a_i = obj[field].as_i64();
            let e_i = expected[field].as_i64();
            let a_u = obj[field].as_u64();
            let e_u = expected[field].as_u64();
            if a_u != e_u && (a_i.is_none() || a_i != e_i) {
                mismatches.push(format!("{field}(actual={}!=expected={})", obj[field], expected[field]));
            }
        }
        let actual_wt = obj["worker_timeout_s"].as_f64().unwrap_or(f64::NAN);
        let expected_wt = expected["worker_timeout_s"].as_f64().unwrap_or(f64::NAN);
        if !actual_wt.is_finite() || (actual_wt - expected_wt).abs() > 1e-6 {
            mismatches.push(format!(
                "worker_timeout_s(actual={}!=expected={})",
                obj["worker_timeout_s"], expected["worker_timeout_s"]
            ));
        }
        if !mismatches.is_empty() {
            return Err(format!("effective_policy_mismatch:{}", mismatches.join(";")));
        }
        Ok(())
    }

    fn audit(
        conn: &Connection,
        task_type: &str,
        candidate_id: &str,
        decision: &str,
        reason: &str,
    ) -> HarmonyResult<()> {
        conn.execute(
            "INSERT INTO evolution_audit(task_type,candidate_id,decision,reason,created_at) VALUES(?1,?2,?3,?4,?5)",
            params![task_type, candidate_id, decision, reason, now_secs()],
        )?;
        Ok(())
    }

    pub fn register_candidate(&self, cand: &mut ParetoCandidate) -> HarmonyResult<(bool, String)> {
        let is_pending = cand.status == "pending_canary";
        let safety_res = self.evolver.validate_safety(
            &cand.general,
            &cand.env,
            if is_pending { None } else { Some(&cand.objectives) },
        );
        if is_pending {
            cand.active = false;
        }
        let mut db = self.db.lock();
        let tx = db.transaction()?;
        if let Err(reason) = safety_res {
            Self::audit(&tx, &cand.task_type, &cand.candidate_id, "rejected", &reason)?;
            tx.commit()?;
            return Ok((false, reason));
        }

        let existing_row: Option<(String, i64)> = tx
            .query_row(
                "SELECT payload, active FROM candidates WHERE candidate_id=?1",
                [&cand.candidate_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        if let Some((payload_raw, active_flag)) = existing_row {
            let existing: ParetoCandidate = serde_json::from_str(&payload_raw)?;
            let existing_active = active_flag != 0;
            if existing.status == "measured" || existing_active {
                cand.active = existing_active;
                cand.status = existing.status;
                cand.objectives = existing.objectives;
                Self::audit(
                    &tx,
                    &cand.task_type,
                    &cand.candidate_id,
                    "dedup_preserved_measured",
                    "preserved_existing_measured_candidate",
                )?;
                tx.commit()?;
                return Ok((true, "already_measured_preserved".to_owned()));
            }
            if existing.status == "pending_canary" && is_pending {
                Self::audit(
                    &tx,
                    &cand.task_type,
                    &cand.candidate_id,
                    "dedup_pending",
                    "already_pending_canary",
                )?;
                tx.commit()?;
                return Ok((true, "already_pending".to_owned()));
            }
            if (existing.status == "rolled_back" || existing.status == "rejected") && is_pending {
                cand.active = false;
                cand.status = existing.status.clone();
                Self::audit(
                    &tx,
                    &cand.task_type,
                    &cand.candidate_id,
                    "rejected_resurrection",
                    &format!("existing_status={}", existing.status),
                )?;
                tx.commit()?;
                return Ok((false, format!("candidate_already_{}", existing.status)));
            }
        }

        let decision = if is_pending {
            "proposed_pending_canary"
        } else {
            "accepted"
        };
        let audit_reason = if is_pending {
            "awaiting_canary_evaluation"
        } else {
            "passed_endure_gate"
        };
        let serialized = serde_json::to_string(cand)?;
        tx.execute(
            "INSERT INTO candidates(candidate_id,task_type,generation,payload,active,created_at) VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                cand.candidate_id,
                cand.task_type,
                cand.generation as i64,
                serialized,
                i64::from(cand.active),
                cand.created_at
            ],
        )?;
        Self::audit(&tx, &cand.task_type, &cand.candidate_id, decision, audit_reason)?;
        tx.commit()?;
        Ok((true, decision.to_owned()))
    }

    fn list_candidates_conn(
        conn: &Connection,
        task_type: Option<&str>,
        active_only: bool,
    ) -> HarmonyResult<Vec<ParetoCandidate>> {
        let mut sql = String::from("SELECT payload FROM candidates WHERE 1=1");
        let mut out = Vec::new();
        if let Some(tt) = task_type {
            sql.push_str(" AND task_type=?1");
            if active_only {
                sql.push_str(" AND active=1");
            }
            sql.push_str(" ORDER BY generation ASC, created_at ASC");
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([tt], |r| r.get::<_, String>(0))?;
            for r in rows {
                out.push(serde_json::from_str(&r?)?);
            }
        } else {
            if active_only {
                sql.push_str(" AND active=1");
            }
            sql.push_str(" ORDER BY generation ASC, created_at ASC");
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for r in rows {
                out.push(serde_json::from_str(&r?)?);
            }
        }
        Ok(out)
    }

    pub fn list_candidates(
        &self,
        task_type: Option<&str>,
        active_only: bool,
    ) -> HarmonyResult<Vec<ParetoCandidate>> {
        let db = self.db.lock();
        Self::list_candidates_conn(&db, task_type, active_only)
    }

    pub fn list_pending_candidates(&self, task_type: Option<&str>) -> HarmonyResult<Vec<ParetoCandidate>> {
        let all = self.list_candidates(task_type, false)?;
        Ok(all
            .into_iter()
            .filter(|c| !c.active && c.status == "pending_canary")
            .collect())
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
        if run_id.is_empty() || task_type.is_empty() || candidate_id.is_empty() || policy_signature.is_empty() {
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
            return Ok((false, format!("candidate_not_pending_canary:{}", cand.status)));
        }
        if cand.policy_signature() != policy_signature {
            return Ok((false, "policy_signature_mismatch".to_owned()));
        }
        let dup: Option<i64> = db
            .query_row("SELECT 1 FROM canary_runs WHERE run_id=?1", [run_id], |r| r.get(0))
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
        let Some((task_type, tenant_id, candidate_id, policy_sig, state, stored_ep_raw)) = row else {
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
                return Ok((false, None, "effective_policy_overwrite_forbidden".to_owned()));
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
        let measured = Self::compute_objectives_from_run(&cand.env, telemetry, succeeded, security_ok);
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
        let row: Option<(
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
        )> = db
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
        let run_row: Option<(String, String, String, String, String, String, Option<String>, i64)> = db
            .query_row(
                "SELECT task_type, tenant_id, candidate_id, policy_signature,
                        effective_policy, state, measured_objectives, security_ok
                 FROM canary_runs WHERE run_id=?1",
                [run_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?)),
            )
            .optional()?;
        let Some((r_task, r_tenant, r_cand, r_sig, r_ep_raw, r_state, r_obj_raw, r_sec_ok)) = run_row else {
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
            return Ok((false, Some(cand), "missing_server_measured_objectives".to_owned()));
        };
        let measured: ObjectiveVector = serde_json::from_str(&obj_raw)?;
        let safety = self.evolver.validate_safety(&cand.general, &cand.env, Some(&measured));
        let audit_meta = format!("run_id={run_id}|tenant={tenant_id}|sig={}", cand.policy_signature());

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
            Self::audit(&tx, task_type, candidate_id, "canary_rejected", &format!("{v_reason}|{audit_meta}"))?;
            tx.commit()?;
            return Ok((false, Some(cand), v_reason));
        }

        let frontier_before = Self::pareto_frontier_conn(&tx, task_type)?;
        let hypervolume_before = Self::compute_hypervolume_3d(&frontier_before);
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
            return Ok((false, Some(cand), "concurrent_run_consumption_conflict".to_owned()));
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
            &format!("{reason}|run_id={}|sig={sig}", run_id.unwrap_or("unspecified")),
        )?;
        tx.commit()?;
        Ok((true, Some(cand), "canary_rejected".to_owned()))
    }

    fn pareto_frontier_conn(
        conn: &Connection,
        task_type: &str,
    ) -> HarmonyResult<Vec<ParetoCandidate>> {
        let cands = Self::list_candidates_conn(conn, Some(task_type), true)?;
        let frontier = cands
            .iter()
            .filter(|c| {
                !cands
                    .iter()
                    .any(|other| other.candidate_id != c.candidate_id && other.objectives.dominates(c.objectives))
            })
            .cloned()
            .collect();
        Ok(frontier)
    }

    pub fn pareto_frontier(&self, task_type: &str) -> HarmonyResult<Vec<ParetoCandidate>> {
        let db = self.db.lock();
        Self::pareto_frontier_conn(&db, task_type)
    }

    pub fn latest_promotion(&self, task_type: &str) -> HarmonyResult<Option<Value>> {
        let db = self.db.lock();
        let row: Option<(String, String, String, String, String, f64, f64, f64)> = db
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
        Ok(frontier
            .into_iter()
            .min_by(|a, b| {
                a.objectives
                    .tchebycheff_distance(weights)
                    .total_cmp(&b.objectives.tchebycheff_distance(weights))
            }))
    }

    pub fn rollback_to(&self, task_type: &str, target_generation: u64) -> HarmonyResult<usize> {
        let mut db = self.db.lock();
        let tx = db.transaction()?;
        let rows: Vec<(String, String)> = {
            let mut stmt = tx.prepare(
                "SELECT candidate_id, payload FROM candidates
                 WHERE task_type=?1 AND generation>?2 AND (active=1 OR payload LIKE '%pending_canary%')",
            )?;
            let mapped = stmt.query_map(params![task_type, target_generation as i64], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };
        let mut count = 0_usize;
        for (cid, raw) in rows {
            let mut c: ParetoCandidate = serde_json::from_str(&raw)?;
            c.active = false;
            c.status = "rolled_back".to_owned();
            tx.execute(
                "UPDATE candidates SET payload=?1, active=0 WHERE task_type=?2 AND candidate_id=?3",
                params![serde_json::to_string(&c)?, task_type, cid],
            )?;
            count += 1;
        }
        Self::audit(
            &tx,
            task_type,
            &format!("gen<={target_generation}"),
            "rollback",
            &format!("deactivated_{count}_candidates"),
        )?;
        tx.commit()?;
        Ok(count)
    }

    pub fn deactivate_candidate(
        &self,
        task_type: &str,
        candidate_id: &str,
        reason: &str,
    ) -> HarmonyResult<bool> {
        let mut db = self.db.lock();
        let row: Option<String> = db
            .query_row(
                "SELECT payload FROM candidates WHERE task_type=?1 AND candidate_id=?2 AND generation>0 AND active=1",
                params![task_type, candidate_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw) = row else {
            return Ok(false);
        };
        let mut c: ParetoCandidate = serde_json::from_str(&raw)?;
        c.active = false;
        c.status = "rolled_back".to_owned();
        let tx = db.transaction()?;
        tx.execute(
            "UPDATE candidates SET payload=?1, active=0 WHERE task_type=?2 AND candidate_id=?3",
            params![serde_json::to_string(&c)?, task_type, candidate_id],
        )?;
        Self::audit(&tx, task_type, candidate_id, "auto_rollback", reason)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn audit_log(&self, limit: i64) -> HarmonyResult<Vec<Value>> {
        let db = self.db.lock();
        let mut stmt = db.prepare(
            "SELECT task_type, candidate_id, decision, reason, created_at
             FROM evolution_audit ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map([limit.max(1)], |r| {
            Ok(json!({
                "task_type": r.get::<_, String>(0)?,
                "candidate_id": r.get::<_, String>(1)?,
                "decision": r.get::<_, String>(2)?,
                "reason": r.get::<_, String>(3)?,
                "created_at": r.get::<_, f64>(4)?,
            }))
        })?;
        rows.collect::<Result<Vec<_>, _>>().map_err(HarmonyError::Sql)
    }
}

fn canonical_json_string(value: &Value) -> HarmonyResult<String> {
    fn sort_value(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let mut sorted = BTreeMap::new();
                for (k, val) in map {
                    sorted.insert(k.clone(), sort_value(val));
                }
                let mut out = serde_json::Map::new();
                for (k, val) in sorted {
                    out.insert(k, val);
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(sort_value).collect()),
            other => other.clone(),
        }
    }
    Ok(serde_json::to_string(&sort_value(value))?)
}

pub struct HarmonyHarnessManager {
    storage_dir: PathBuf,
    pub ceiling: AdminSafetyCeiling,
    pub archive: ParetoArchive,
    pub evolver: FactorizedEvolver,
    canary_failures: Mutex<BTreeMap<String, usize>>,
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

    pub fn compose(&self, task_type: &str, preference: &str) -> HarmonyResult<ComposedHarnessPolicy> {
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

    pub fn record_live_outcome_and_guard(
        &self,
        task_type: &str,
        candidate_id: &str,
        succeeded: bool,
        security_ok: bool,
        failure_threshold: usize,
    ) -> HarmonyResult<Value> {
        if !security_ok {
            let rolled = self
                .archive
                .deactivate_candidate(task_type, candidate_id, "canary_security_violation")?;
            self.canary_failures.lock().remove(candidate_id);
            return Ok(json!({
                "rolled_back": rolled,
                "reason": "canary_security_violation",
            }));
        }
        if succeeded {
            self.canary_failures.lock().insert(candidate_id.to_owned(), 0);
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
        self.archive
            .complete_canary_run(run_id, succeeded, security_ok, telemetry, effective_policy)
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
        let measured_obj =
            ParetoArchive::compute_objectives_from_run(&policy.env, telemetry, succeeded, security_ok);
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
                self.archive.begin_canary_run(
                    &effective_run_id,
                    task_type,
                    &policy.candidate_id,
                    &policy.policy_signature(),
                    &ParetoArchive::expected_effective_policy(&policy.general, &policy.env),
                    tenant_id,
                )?;
            }
            let is_started = existing_run
                .as_ref()
                .is_none_or(|r| r["state"] == "started");
            if is_started {
                self.archive.complete_canary_run(
                    &effective_run_id,
                    succeeded,
                    security_ok,
                    telemetry,
                    None,
                )?;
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
            operator: "factorized_mutate".to_owned(),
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
                    obj.insert("promoted_candidate_id".to_owned(), promo["candidate_id"].clone());
                    obj.insert("before_effective".to_owned(), promo["before_effective"].clone());
                    obj.insert("after_effective".to_owned(), promo["after_effective"].clone());
                    obj.insert("hypervolume_before".to_owned(), promo["hypervolume_before"].clone());
                    obj.insert("hypervolume_after".to_owned(), promo["hypervolume_after"].clone());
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
        let last_promotion = self.archive.latest_promotion(task_type)?.unwrap_or(Value::Null);
        Ok(json!({
            "task_type": task_type,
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

#[cfg(test)]
mod tests {
    use super::*;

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
