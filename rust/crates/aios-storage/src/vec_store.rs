//! Verifiable Execution Cache (VEC) backed by durable SQLite WAL.
//!
//! Committed nodes are immutable for their canonical `ExecutionKey` (binding
//! tenant, epoch, node, contract, context root, input, and model/tool/verifier
//! versions). Every cache hit must pass metadata + integrity checks and
//! independent revalidation before reuse.

use crate::context_store::{Error, Result};
use aios_proto::{sha256_hex, ExecutionKey, VecCommitRecord};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Compute a deterministic SHA-256 hex digest of a JSON value.
pub fn canonical_value_digest(value: &Value) -> String {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    sha256_hex(&bytes)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VecStats {
    pub commits: u64,
    pub hits: u64,
    pub misses: u64,
    pub revalidations_passed: u64,
    pub revalidations_failed: u64,
    pub stale_rejections: u64,
    pub conflict_rejections: u64,
    pub stored_entries: u64,
}

pub struct VecStore {
    conn: Mutex<Connection>,
    commits: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    revalidations_passed: AtomicU64,
    revalidations_failed: AtomicU64,
    stale_rejections: AtomicU64,
    conflict_rejections: AtomicU64,
}

fn load_persisted_stat(conn: &Connection, key: &str) -> Result<u64> {
    let val: Option<i64> = conn
        .query_row(
            "SELECT value FROM vec_meta WHERE key = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()?;
    Ok(val.unwrap_or(0).max(0) as u64)
}

fn persist_stat(conn: &Connection, key: &str, atomic: &AtomicU64) -> Result<()> {
    atomic.fetch_add(1, Ordering::Relaxed);
    conn.execute(
        "INSERT INTO vec_meta(key, value) VALUES(?1, 1)
         ON CONFLICT(key) DO UPDATE SET value = value + 1",
        params![key],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_audit_event(
    conn: &Connection,
    event: &str,
    tenant_id: &str,
    node_id: &str,
    cache_key: &str,
    epoch: u64,
    min_epoch: u64,
    detail: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO vec_audit_log(ts, event, tenant_id, node_id, cache_key, epoch, min_epoch, detail)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            now_unix_secs(),
            event,
            tenant_id,
            node_id,
            cache_key,
            epoch as i64,
            min_epoch as i64,
            detail,
        ],
    )?;
    Ok(())
}

impl VecStore {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS vec_commits (
                cache_key TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                node_id TEXT NOT NULL,
                verifier_version TEXT NOT NULL,
                output_digest TEXT NOT NULL,
                record_json TEXT NOT NULL,
                committed_at REAL NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_vec_tenant_epoch ON vec_commits(tenant_id, epoch);
            CREATE TABLE IF NOT EXISTS vec_meta (
                key TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS vec_audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL NOT NULL,
                event TEXT NOT NULL,
                tenant_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                cache_key TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                min_epoch INTEGER NOT NULL,
                detail TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_vec_audit_tenant ON vec_audit_log(tenant_id, id DESC);",
        )?;
        let mut has_revoked = false;
        {
            let mut stmt = conn.prepare("PRAGMA table_info(vec_commits)")?;
            let cols = stmt.query_map([], |row| row.get::<_, String>(1))?;
            for name in cols {
                if name? == "revoked" {
                    has_revoked = true;
                    break;
                }
            }
        }
        if !has_revoked {
            conn.execute(
                "ALTER TABLE vec_commits ADD COLUMN revoked INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        let commits = AtomicU64::new(load_persisted_stat(&conn, "commits")?);
        let hits = AtomicU64::new(load_persisted_stat(&conn, "hits")?);
        let misses = AtomicU64::new(load_persisted_stat(&conn, "misses")?);
        let revalidations_passed =
            AtomicU64::new(load_persisted_stat(&conn, "revalidations_passed")?);
        let revalidations_failed =
            AtomicU64::new(load_persisted_stat(&conn, "revalidations_failed")?);
        let stale_rejections = AtomicU64::new(load_persisted_stat(&conn, "stale_rejections")?);
        let conflict_rejections =
            AtomicU64::new(load_persisted_stat(&conn, "conflict_rejections")?);
        Ok(Self {
            conn: Mutex::new(conn),
            commits,
            hits,
            misses,
            revalidations_passed,
            revalidations_failed,
            stale_rejections,
            conflict_rejections,
        })
    }

    /// Commits a verified node result immutably. Rejects conflicting mutations
    /// under an active (unrevoked) `cache_key`; identical re-commits are idempotent (`Ok(false)`).
    /// Entries previously soft-revoked (`revoked = 1`) are cleanly superseded by the new epoch.
    pub fn commit_immutable(&self, record: &VecCommitRecord) -> Result<bool> {
        let computed = canonical_value_digest(&record.output);
        if computed != record.output_digest {
            return Err(Error::Invalid(format!(
                "VEC output digest mismatch for '{}'",
                record.node_id
            )));
        }
        let encoded = serde_json::to_string(record)?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let tx = conn.transaction()?;
        let existing: Option<(String, i64)> = tx
            .query_row(
                "SELECT output_digest, revoked FROM vec_commits WHERE cache_key = ?1",
                params![record.cache_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((existing_digest, revoked)) = existing {
            if revoked == 0 {
                if existing_digest == record.output_digest {
                    return Ok(false);
                }
                tx.rollback()?;
                persist_stat(&conn, "conflict_rejections", &self.conflict_rejections)?;
                append_audit_event(
                    &conn,
                    "conflict_rejected",
                    &record.tenant_id,
                    &record.node_id,
                    &record.cache_key,
                    record.epoch,
                    record.epoch,
                    "digest_conflict",
                )?;
                return Err(Error::Invalid(format!(
                    "Immutable VEC node conflict for key '{}'",
                    record.cache_key
                )));
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO vec_commits(
                cache_key, tenant_id, epoch, node_id, verifier_version,
                output_digest, record_json, committed_at, revoked
             ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0)",
            params![
                record.cache_key,
                record.tenant_id,
                record.epoch as i64,
                record.node_id,
                record.versions.verifier_version,
                record.output_digest,
                encoded,
                record.committed_at,
            ],
        )?;
        persist_stat(&tx, "commits", &self.commits)?;
        append_audit_event(
            &tx,
            "commit",
            &record.tenant_id,
            &record.node_id,
            &record.cache_key,
            record.epoch,
            record.epoch,
            &record.output_digest,
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Looks up a committed VEC entry and verifies all bound key invariants and digests.
    /// Soft-revoked entries and entries below `min_epoch` trigger durable `stale_rejections`
    /// and are logged to `vec_audit_log` before returning `Ok(None)`.
    pub fn lookup_verified(
        &self,
        key: &ExecutionKey,
        min_epoch: u64,
        expected_verifier: &str,
    ) -> Result<Option<VecCommitRecord>> {
        let cache_key = key.content_hash();
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let row: Option<(String, i64)> = conn
            .query_row(
                "SELECT record_json, revoked FROM vec_commits WHERE cache_key = ?1",
                params![cache_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((json_str, revoked)) = row else {
            persist_stat(&conn, "misses", &self.misses)?;
            return Ok(None);
        };
        let record: VecCommitRecord = match serde_json::from_str(&json_str) {
            Ok(rec) => rec,
            Err(_) => {
                persist_stat(&conn, "stale_rejections", &self.stale_rejections)?;
                append_audit_event(
                    &conn,
                    "stale_rejected",
                    &key.tenant_id,
                    &key.node_id,
                    &cache_key,
                    key.epoch,
                    min_epoch,
                    "corrupt_record_json",
                )?;
                return Ok(None);
            }
        };
        if revoked != 0 {
            persist_stat(&conn, "stale_rejections", &self.stale_rejections)?;
            append_audit_event(
                &conn,
                "stale_rejected",
                &key.tenant_id,
                &key.node_id,
                &cache_key,
                record.epoch,
                min_epoch,
                "revoked_epoch",
            )?;
            return Ok(None);
        }
        let valid = record.cache_key == cache_key
            && record.tenant_id == key.tenant_id
            && record.epoch >= min_epoch
            && record.node_id == key.node_id
            && record.contract_digest == key.contract_digest
            && record.context_root == key.context_root
            && record.versions == key.versions
            && record.versions.verifier_version == expected_verifier
            && canonical_value_digest(&record.output) == record.output_digest;
        if !valid {
            let reason = if record.epoch < min_epoch {
                "epoch_below_min"
            } else {
                "invariant_mismatch"
            };
            persist_stat(&conn, "stale_rejections", &self.stale_rejections)?;
            append_audit_event(
                &conn,
                "stale_rejected",
                &key.tenant_id,
                &key.node_id,
                &cache_key,
                record.epoch,
                min_epoch,
                reason,
            )?;
            return Ok(None);
        }
        persist_stat(&conn, "hits", &self.hits)?;
        append_audit_event(
            &conn,
            "hit",
            &record.tenant_id,
            &record.node_id,
            &record.cache_key,
            record.epoch,
            min_epoch,
            &record.output_digest,
        )?;
        Ok(Some(record))
    }

    /// Independently revalidates a cached record using `verifier`. Cache hits
    /// never bypass independent verification, and every check is logged to SQLite.
    pub fn revalidate_with<F>(&self, record: &VecCommitRecord, verifier: F) -> Result<bool>
    where
        F: FnOnce(&VecCommitRecord) -> std::result::Result<String, String>,
    {
        if canonical_value_digest(&record.output) != record.output_digest {
            let conn = self
                .conn
                .lock()
                .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
            persist_stat(&conn, "revalidations_failed", &self.revalidations_failed)?;
            append_audit_event(
                &conn,
                "revalidation_failed",
                &record.tenant_id,
                &record.node_id,
                &record.cache_key,
                record.epoch,
                record.epoch,
                "output_digest_mismatch",
            )?;
            return Ok(false);
        }
        let res = verifier(record);
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        match res {
            Ok(receipt) if !receipt.trim().is_empty() => {
                persist_stat(&conn, "revalidations_passed", &self.revalidations_passed)?;
                append_audit_event(
                    &conn,
                    "revalidation_passed",
                    &record.tenant_id,
                    &record.node_id,
                    &record.cache_key,
                    record.epoch,
                    record.epoch,
                    &receipt,
                )?;
                Ok(true)
            }
            Ok(_) => {
                persist_stat(&conn, "revalidations_failed", &self.revalidations_failed)?;
                append_audit_event(
                    &conn,
                    "revalidation_failed",
                    &record.tenant_id,
                    &record.node_id,
                    &record.cache_key,
                    record.epoch,
                    record.epoch,
                    "empty_receipt",
                )?;
                Ok(false)
            }
            Err(err) => {
                persist_stat(&conn, "revalidations_failed", &self.revalidations_failed)?;
                append_audit_event(
                    &conn,
                    "revalidation_failed",
                    &record.tenant_id,
                    &record.node_id,
                    &record.cache_key,
                    record.epoch,
                    record.epoch,
                    &err,
                )?;
                Ok(false)
            }
        }
    }

    /// Soft-revokes entries for `tenant_id` whose `epoch <= max_epoch` so
    /// subsequent lookups exercise explicit stale rejection before recomputation.
    pub fn invalidate_tenant_epoch(&self, tenant_id: &str, max_epoch: u64) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let updated = conn.execute(
            "UPDATE vec_commits SET revoked = 1
             WHERE tenant_id = ?1 AND epoch <= ?2 AND revoked = 0",
            params![tenant_id, max_epoch as i64],
        )?;
        append_audit_event(
            &conn,
            "epoch_invalidated",
            tenant_id,
            "*",
            "*",
            max_epoch,
            max_epoch.saturating_add(1),
            &format!("revoked_count={updated}"),
        )?;
        Ok(updated)
    }

    /// Returns durable per-event audit records from `vec_audit_log`, ordered newest first.
    pub fn audit_log(&self, tenant_id: Option<&str>, limit: usize) -> Result<Vec<Value>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let cap = limit.clamp(1, 5000) as i64;
        let mut events = Vec::new();
        if let Some(tid) = tenant_id {
            let mut stmt = conn.prepare(
                "SELECT id, ts, event, tenant_id, node_id, cache_key, epoch, min_epoch, detail
                 FROM vec_audit_log
                 WHERE tenant_id = ?1
                 ORDER BY id DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![tid, cap], |row| {
                Ok(json!({
                    "id": row.get::<_, i64>(0)?,
                    "ts": row.get::<_, f64>(1)?,
                    "event": row.get::<_, String>(2)?,
                    "tenant_id": row.get::<_, String>(3)?,
                    "node_id": row.get::<_, String>(4)?,
                    "cache_key": row.get::<_, String>(5)?,
                    "epoch": row.get::<_, i64>(6)?,
                    "min_epoch": row.get::<_, i64>(7)?,
                    "detail": row.get::<_, String>(8)?,
                }))
            })?;
            for item in rows {
                events.push(item?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, ts, event, tenant_id, node_id, cache_key, epoch, min_epoch, detail
                 FROM vec_audit_log
                 ORDER BY id DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![cap], |row| {
                Ok(json!({
                    "id": row.get::<_, i64>(0)?,
                    "ts": row.get::<_, f64>(1)?,
                    "event": row.get::<_, String>(2)?,
                    "tenant_id": row.get::<_, String>(3)?,
                    "node_id": row.get::<_, String>(4)?,
                    "cache_key": row.get::<_, String>(5)?,
                    "epoch": row.get::<_, i64>(6)?,
                    "min_epoch": row.get::<_, i64>(7)?,
                    "detail": row.get::<_, String>(8)?,
                }))
            })?;
            for item in rows {
                events.push(item?);
            }
        }
        Ok(events)
    }

    pub fn stats(&self) -> Result<VecStats> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM vec_commits WHERE revoked = 0",
            [],
            |row| row.get(0),
        )?;
        Ok(VecStats {
            commits: self.commits.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            revalidations_passed: self.revalidations_passed.load(Ordering::Relaxed),
            revalidations_failed: self.revalidations_failed.load(Ordering::Relaxed),
            stale_rejections: self.stale_rejections.load(Ordering::Relaxed),
            conflict_rejections: self.conflict_rejections.load(Ordering::Relaxed),
            stored_entries: count.max(0) as u64,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aios_proto::ExecutionVersions;
    use serde_json::json;

    fn sample_key(tenant: &str, epoch: u64) -> ExecutionKey {
        ExecutionKey {
            tenant_id: tenant.to_owned(),
            epoch,
            node_id: "review".to_owned(),
            contract_digest: "c1".to_owned(),
            context_root: "root1".to_owned(),
            input_digest: "in1".to_owned(),
            versions: ExecutionVersions::default(),
        }
    }

    #[test]
    fn vec_enforces_immutability_tenant_isolation_and_revalidation() {
        let dir = tempfile::tempdir().unwrap();
        let store = VecStore::open(&dir.path().join("vec.sqlite3")).unwrap();
        let key = sample_key("tenant_a", 1);
        let out = json!({"decision": "SHIP", "errors": 3});
        let rec = VecCommitRecord {
            cache_key: key.content_hash(),
            tenant_id: "tenant_a".to_owned(),
            epoch: 1,
            node_id: "review".to_owned(),
            contract_digest: "c1".to_owned(),
            context_root: "root1".to_owned(),
            versions: ExecutionVersions::default(),
            output_digest: canonical_value_digest(&out),
            output: out,
            context_ref: Some("ctx_abc".to_owned()),
            verifier_receipt: "ok-v1".to_owned(),
            side_effect_key: None,
            committed_at: 100.0,
        };
        assert!(store.commit_immutable(&rec).unwrap());
        // Idempotent repeat commit succeeds with false.
        assert!(!store.commit_immutable(&rec).unwrap());

        // Mutating output under the same key is rejected as an immutability conflict.
        let mut mutated = rec.clone();
        mutated.output = json!({"decision": "HOLD", "errors": 99});
        mutated.output_digest = canonical_value_digest(&mutated.output);
        assert!(store.commit_immutable(&mutated).is_err());

        // Cross-tenant & stale-epoch & changed-verifier lookups fail cleanly.
        assert!(store
            .lookup_verified(&sample_key("tenant_b", 1), 1, "v1")
            .unwrap()
            .is_none());
        assert!(store.lookup_verified(&key, 2, "v1").unwrap().is_none());
        assert!(store.lookup_verified(&key, 1, "v2").unwrap().is_none());

        // Unaffected node from epoch 1 hits VEC when queried at epoch 2 with min_epoch=1.
        let epoch2_key = sample_key("tenant_a", 2);
        let hit = store.lookup_verified(&epoch2_key, 1, "v1").unwrap().unwrap();
        assert!(store
            .revalidate_with(&hit, |r| Ok(format!("reverified:{}", r.output_digest)))
            .unwrap());
        assert!(!store
            .revalidate_with(&hit, |_| Err("mismatch".to_owned()))
            .unwrap());

        let stats = store.stats().unwrap();
        assert_eq!(stats.commits, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.conflict_rejections, 1);
        assert_eq!(stats.revalidations_passed, 1);
        assert_eq!(stats.revalidations_failed, 1);

        // Epoch invalidation soft-revokes stale entries so subsequent lookups trigger stale_rejection.
        assert_eq!(store.invalidate_tenant_epoch("tenant_a", 1).unwrap(), 1);
        assert!(store.lookup_verified(&epoch2_key, 1, "v1").unwrap().is_none());
        let after_rev = store.stats().unwrap();
        assert_eq!(after_rev.stale_rejections, 3);
        assert_eq!(after_rev.stored_entries, 0);
    }

    #[test]
    fn stats_and_audit_log_survive_reopen_and_recommit_after_revoke() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("vec.sqlite3");
        let key1 = sample_key("tenant_persist", 1);
        let out1 = json!({"decision": "PATCH_V1", "score": 1});
        let rec1 = VecCommitRecord {
            cache_key: key1.content_hash(),
            tenant_id: "tenant_persist".to_owned(),
            epoch: 1,
            node_id: "review".to_owned(),
            contract_digest: "c1".to_owned(),
            context_root: "root1".to_owned(),
            versions: ExecutionVersions::default(),
            output_digest: canonical_value_digest(&out1),
            output: out1,
            context_ref: None,
            verifier_receipt: "ok-v1".to_owned(),
            side_effect_key: Some("se-persist-1".to_owned()),
            committed_at: 200.0,
        };
        {
            let store = VecStore::open(&db_path).unwrap();
            assert!(store.commit_immutable(&rec1).unwrap());
            let hit = store.lookup_verified(&key1, 1, "v1").unwrap().unwrap();
            assert!(store.revalidate_with(&hit, |_| Ok("pass".to_owned())).unwrap());
            assert_eq!(store.invalidate_tenant_epoch("tenant_persist", 1).unwrap(), 1);
            // Revoked lookup exercises true stale_rejection.
            let key2 = sample_key("tenant_persist", 2);
            assert!(store.lookup_verified(&key2, 2, "v1").unwrap().is_none());
        }

        // Reopen across simulated restart and confirm stats + audit log persisted cleanly.
        let reopened = VecStore::open(&db_path).unwrap();
        let stats = reopened.stats().unwrap();
        assert_eq!(stats.commits, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.revalidations_passed, 1);
        assert_eq!(stats.stale_rejections, 1);
        assert_eq!(stats.stored_entries, 0);

        let log = reopened.audit_log(Some("tenant_persist"), 20).unwrap();
        let events: Vec<&str> = log
            .iter()
            .filter_map(|e| e["event"].as_str())
            .collect();
        assert!(events.contains(&"stale_rejected"), "log={log:?}");
        assert!(events.contains(&"epoch_invalidated"), "log={log:?}");
        assert!(events.contains(&"revalidation_passed"), "log={log:?}");
        assert!(events.contains(&"commit"), "log={log:?}");

        // Recomputation at epoch 2 supersedes the soft-revoked epoch 1 entry cleanly.
        let mut rec2 = rec1;
        rec2.epoch = 2;
        assert!(reopened.commit_immutable(&rec2).unwrap());
        let hit2 = reopened
            .lookup_verified(&sample_key("tenant_persist", 2), 2, "v1")
            .unwrap()
            .unwrap();
        assert_eq!(hit2.epoch, 2);
        assert_eq!(reopened.stats().unwrap().stored_entries, 1);
    }
}
