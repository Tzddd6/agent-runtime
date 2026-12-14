//! Durable at-most-once side-effect ledger backed by SQLite WAL.
//!
//! Before executing an external side effect (publish, API write, billing commit),
//! the runtime calls `prepare()`. If a crash occurs while `Prepared`, a subsequent
//! recovery observes `Uncertain` and transitions to `RequireManual` rather than
//! blindly replaying and causing duplicate external side effects.

use crate::context_store::{Error, Result};
use aios_proto::{SideEffectRecord, SideEffectStatus};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq)]
pub enum PrepareOutcome {
    Proceed,
    AlreadyCommitted(SideEffectRecord),
    RequireManual(SideEffectRecord),
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn status_str(status: SideEffectStatus) -> &'static str {
    match status {
        SideEffectStatus::Prepared => "prepared",
        SideEffectStatus::Committed => "committed",
        SideEffectStatus::Aborted => "aborted",
        SideEffectStatus::Uncertain => "uncertain",
    }
}

fn parse_status(raw: &str) -> Result<SideEffectStatus> {
    match raw {
        "prepared" => Ok(SideEffectStatus::Prepared),
        "committed" => Ok(SideEffectStatus::Committed),
        "aborted" => Ok(SideEffectStatus::Aborted),
        "uncertain" => Ok(SideEffectStatus::Uncertain),
        other => Err(Error::Invalid(format!(
            "Invalid side-effect status '{other}'"
        ))),
    }
}

pub struct SideEffectLedger {
    conn: Mutex<Connection>,
}

impl SideEffectLedger {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS side_effects (
                idempotency_key TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                workflow_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                effect_kind TEXT NOT NULL,
                status TEXT NOT NULL,
                receipt_digest TEXT,
                updated_at REAL NOT NULL
            );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn read_tx(tx: &rusqlite::Transaction<'_>, key: &str) -> Result<Option<SideEffectRecord>> {
        let row = tx
            .query_row(
                "SELECT idempotency_key, tenant_id, workflow_id, node_id, epoch, effect_kind, status, receipt_digest, updated_at
                 FROM side_effects WHERE idempotency_key = ?1",
                params![key],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, f64>(8)?,
                    ))
                },
            )
            .optional()?;
        match row {
            None => Ok(None),
            Some((
                idempotency_key,
                tenant_id,
                workflow_id,
                node_id,
                epoch,
                effect_kind,
                status_raw,
                receipt_digest,
                updated_at,
            )) => Ok(Some(SideEffectRecord {
                idempotency_key,
                tenant_id,
                workflow_id,
                node_id,
                epoch: epoch.max(0) as u64,
                effect_kind,
                status: parse_status(&status_raw)?,
                receipt_digest,
                updated_at,
            })),
        }
    }

    /// Prepares an external side-effect execution. Guarantees at-most-once execution.
    pub fn prepare(
        &self,
        idempotency_key: &str,
        tenant_id: &str,
        workflow_id: &str,
        node_id: &str,
        epoch: u64,
        effect_kind: &str,
    ) -> Result<PrepareOutcome> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        let now = now_secs();
        let outcome = match Self::read_tx(&tx, idempotency_key)? {
            None => {
                tx.execute(
                    "INSERT INTO side_effects(
                        idempotency_key, tenant_id, workflow_id, node_id, epoch, effect_kind, status, receipt_digest, updated_at
                     ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, 'prepared', NULL, ?7)",
                    params![
                        idempotency_key,
                        tenant_id,
                        workflow_id,
                        node_id,
                        epoch as i64,
                        effect_kind,
                        now,
                    ],
                )?;
                PrepareOutcome::Proceed
            }
            Some(rec) if rec.status == SideEffectStatus::Committed => {
                PrepareOutcome::AlreadyCommitted(rec)
            }
            Some(mut rec)
                if matches!(
                    rec.status,
                    SideEffectStatus::Prepared | SideEffectStatus::Uncertain
                ) =>
            {
                if rec.status == SideEffectStatus::Prepared {
                    tx.execute(
                        "UPDATE side_effects SET status = 'uncertain', updated_at = ?2 WHERE idempotency_key = ?1",
                        params![idempotency_key, now],
                    )?;
                    rec.status = SideEffectStatus::Uncertain;
                    rec.updated_at = now;
                }
                PrepareOutcome::RequireManual(rec)
            }
            Some(_) => {
                tx.execute(
                    "UPDATE side_effects SET tenant_id = ?2, workflow_id = ?3, node_id = ?4, epoch = ?5, effect_kind = ?6, status = 'prepared', receipt_digest = NULL, updated_at = ?7
                     WHERE idempotency_key = ?1",
                    params![
                        idempotency_key,
                        tenant_id,
                        workflow_id,
                        node_id,
                        epoch as i64,
                        effect_kind,
                        now,
                    ],
                )?;
                PrepareOutcome::Proceed
            }
        };
        tx.commit()?;
        Ok(outcome)
    }

    pub fn commit(&self, idempotency_key: &str, receipt_digest: &str) -> Result<SideEffectRecord> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        let Some(mut rec) = Self::read_tx(&tx, idempotency_key)? else {
            return Err(Error::Missing(format!(
                "Side-effect '{idempotency_key}' was not prepared"
            )));
        };
        if rec.status == SideEffectStatus::Committed {
            if rec.receipt_digest.as_deref() == Some(receipt_digest) {
                return Ok(rec);
            }
            return Err(Error::Invalid(format!(
                "Conflicting commit digest for side-effect '{idempotency_key}'"
            )));
        }
        if !matches!(
            rec.status,
            SideEffectStatus::Prepared | SideEffectStatus::Uncertain
        ) {
            return Err(Error::Invalid(format!(
                "Cannot commit aborted side-effect '{idempotency_key}'"
            )));
        }
        let now = now_secs();
        tx.execute(
            "UPDATE side_effects SET status = 'committed', receipt_digest = ?2, updated_at = ?3 WHERE idempotency_key = ?1",
            params![idempotency_key, receipt_digest, now],
        )?;
        tx.commit()?;
        rec.status = SideEffectStatus::Committed;
        rec.receipt_digest = Some(receipt_digest.to_owned());
        rec.updated_at = now;
        Ok(rec)
    }

    pub fn mark_uncertain(&self, idempotency_key: &str) -> Result<Option<SideEffectRecord>> {
        self.transition_non_committed(idempotency_key, SideEffectStatus::Uncertain)
    }

    pub fn abort(&self, idempotency_key: &str) -> Result<Option<SideEffectRecord>> {
        self.transition_non_committed(idempotency_key, SideEffectStatus::Aborted)
    }

    fn transition_non_committed(
        &self,
        idempotency_key: &str,
        target: SideEffectStatus,
    ) -> Result<Option<SideEffectRecord>> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        let Some(mut rec) = Self::read_tx(&tx, idempotency_key)? else {
            return Ok(None);
        };
        if rec.status == SideEffectStatus::Committed {
            return Err(Error::Invalid(format!(
                "Committed side-effect '{idempotency_key}' is immutable"
            )));
        }
        let now = now_secs();
        tx.execute(
            "UPDATE side_effects SET status = ?2, updated_at = ?3 WHERE idempotency_key = ?1",
            params![idempotency_key, status_str(target), now],
        )?;
        tx.commit()?;
        rec.status = target;
        rec.updated_at = now;
        Ok(Some(rec))
    }

    pub fn resolve_manual(
        &self,
        idempotency_key: &str,
        status: SideEffectStatus,
        receipt_digest: Option<&str>,
    ) -> Result<SideEffectRecord> {
        if !matches!(
            status,
            SideEffectStatus::Committed | SideEffectStatus::Aborted
        ) {
            return Err(Error::Invalid(
                "Manual resolution must transition to Committed or Aborted".into(),
            ));
        }
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        let Some(mut rec) = Self::read_tx(&tx, idempotency_key)? else {
            return Err(Error::Missing(format!(
                "Side-effect '{idempotency_key}' not found"
            )));
        };
        if rec.status == SideEffectStatus::Committed {
            return Err(Error::Invalid(format!(
                "Committed side-effect '{idempotency_key}' cannot be re-resolved"
            )));
        }
        let now = now_secs();
        tx.execute(
            "UPDATE side_effects SET status = ?2, receipt_digest = ?3, updated_at = ?4 WHERE idempotency_key = ?1",
            params![idempotency_key, status_str(status), receipt_digest, now],
        )?;
        tx.commit()?;
        rec.status = status;
        rec.receipt_digest = receipt_digest.map(str::to_owned);
        rec.updated_at = now;
        Ok(rec)
    }

    pub fn get(&self, idempotency_key: &str) -> Result<Option<SideEffectRecord>> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        Self::read_tx(&tx, idempotency_key)
    }

    pub fn committed_count(&self) -> Result<u64> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("SideEffectLedger mutex poisoned".into()))?;
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM side_effects WHERE status = 'committed'",
            [],
            |r| r.get(0),
        )?;
        Ok(count.max(0) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_effect_ledger_enforces_at_most_once_across_crashes() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("effects.sqlite3");
        let ledger = SideEffectLedger::open(&db).unwrap();

        // 1. Fresh prepare -> Proceed -> Commit -> Re-prepare returns AlreadyCommitted.
        assert_eq!(
            ledger
                .prepare("eff-1", "t1", "wf1", "publish", 1, "publish_zip")
                .unwrap(),
            PrepareOutcome::Proceed
        );
        let committed = ledger.commit("eff-1", "sha-zip-1").unwrap();
        assert_eq!(committed.status, SideEffectStatus::Committed);

        // Conflicting commit digest fails.
        assert!(ledger.commit("eff-1", "sha-zip-2").is_err());

        // 2. Prepare before crash without commit -> reopen -> prepare returns RequireManual!
        assert_eq!(
            ledger
                .prepare("eff-2", "t1", "wf1", "publish2", 1, "publish_zip")
                .unwrap(),
            PrepareOutcome::Proceed
        );
        drop(ledger);

        let reopened = SideEffectLedger::open(&db).unwrap();
        assert!(matches!(
            reopened.prepare("eff-1", "t1", "wf1", "publish", 1, "publish_zip").unwrap(),
            PrepareOutcome::AlreadyCommitted(r) if r.receipt_digest.as_deref() == Some("sha-zip-1")
        ));
        assert!(matches!(
            reopened.prepare("eff-2", "t1", "wf1", "publish2", 1, "publish_zip").unwrap(),
            PrepareOutcome::RequireManual(r) if r.status == SideEffectStatus::Uncertain
        ));

        // Explicit manual resolution to Aborted allows one clean retry; Committed prevents replay.
        reopened
            .resolve_manual("eff-2", SideEffectStatus::Aborted, None)
            .unwrap();
        assert_eq!(
            reopened
                .prepare("eff-2", "t1", "wf1", "publish2", 2, "publish_zip")
                .unwrap(),
            PrepareOutcome::Proceed
        );
        reopened.commit("eff-2", "sha-zip-2").unwrap();
        assert_eq!(reopened.committed_count().unwrap(), 2);
    }
}
