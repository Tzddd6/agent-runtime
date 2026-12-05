//! Policy limits, wire shapes and effective-policy validation.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::pareto::ParetoCandidate;
use crate::store::ParetoArchive;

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

pub(super) fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub(super) fn now_micros() -> u128 {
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
        ordered.insert(
            "allow_blind_retry_on_uncertain",
            json!(self.allow_blind_retry_on_uncertain),
        );
        ordered.insert(
            "allow_test_file_mutation",
            json!(self.allow_test_file_mutation),
        );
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

impl ParetoArchive {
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
            let valid_num =
                val.is_u64() || val.is_i64() || val.as_f64().is_some_and(f64::is_finite);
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

    pub fn validate_effective_policy_match(
        cand: &ParetoCandidate,
        actual: &Value,
    ) -> Result<(), String> {
        Self::validate_effective_policy_schema(actual)?;
        let obj = actual
            .as_object()
            .ok_or_else(|| "effective_policy_not_dict".to_owned())?;
        let missing: Vec<&str> = EFFECTIVE_POLICY_REQUIRED_FIELDS
            .iter()
            .copied()
            .filter(|f| !obj.contains_key(*f))
            .collect();
        if !missing.is_empty() {
            return Err(format!(
                "effective_policy_missing_fields:{}",
                missing.join(",")
            ));
        }
        let expected = Self::expected_effective_policy(&cand.general, &cand.env);
        let mut mismatches = Vec::new();
        for field in EFFECTIVE_POLICY_INT_FIELDS {
            let a_i = obj[field].as_i64();
            let e_i = expected[field].as_i64();
            let a_u = obj[field].as_u64();
            let e_u = expected[field].as_u64();
            if a_u != e_u && (a_i.is_none() || a_i != e_i) {
                mismatches.push(format!(
                    "{field}(actual={}!=expected={})",
                    obj[field], expected[field]
                ));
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
            return Err(format!(
                "effective_policy_mismatch:{}",
                mismatches.join(";")
            ));
        }
        Ok(())
    }
}
