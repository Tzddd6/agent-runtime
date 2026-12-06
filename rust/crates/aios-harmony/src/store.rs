//! SQLite transactions and persisted Harmony candidate state.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

use crate::pareto::{FactorizedEvolver, ParetoCandidate};
use crate::policy::{now_secs, AdminSafetyCeiling};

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
    pub(super) db: Mutex<Connection>,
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
             );
             CREATE INDEX IF NOT EXISTS idx_candidates_task_active
                 ON candidates(task_type, active, generation, created_at);
             CREATE INDEX IF NOT EXISTS idx_promotion_events_task_id
                 ON promotion_events(task_type, id DESC);",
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

    pub(super) fn audit(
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
            if is_pending {
                None
            } else {
                Some(&cand.objectives)
            },
        );
        if is_pending {
            cand.active = false;
        }
        let mut db = self.db.lock();
        let tx = db.transaction()?;
        if let Err(reason) = safety_res {
            Self::audit(
                &tx,
                &cand.task_type,
                &cand.candidate_id,
                "rejected",
                &reason,
            )?;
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
        Self::audit(
            &tx,
            &cand.task_type,
            &cand.candidate_id,
            decision,
            audit_reason,
        )?;
        tx.commit()?;
        Ok((true, decision.to_owned()))
    }

    pub(super) fn list_candidates_conn(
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

    pub fn list_pending_candidates(
        &self,
        task_type: Option<&str>,
    ) -> HarmonyResult<Vec<ParetoCandidate>> {
        let all = self.list_candidates(task_type, false)?;
        Ok(all
            .into_iter()
            .filter(|c| !c.active && c.status == "pending_canary")
            .collect())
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
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<String> = tx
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
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(HarmonyError::Sql)
    }
}

pub(super) fn canonical_json_string(value: &Value) -> HarmonyResult<String> {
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
