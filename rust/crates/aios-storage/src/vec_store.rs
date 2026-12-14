//! Verifiable Execution Cache (VEC) backed by durable SQLite WAL.
//!
//! Committed nodes are immutable for their canonical `ExecutionKey` (binding
//! tenant, epoch, node, contract, context root, input, and model/tool/verifier
//! versions). Every cache hit must pass metadata + integrity checks and
//! independent revalidation before reuse.

use crate::context_store::{Error, Result};
use aios_proto::{sha256_hex, ExecutionKey, VecCommitRecord};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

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
                committed_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_vec_tenant_epoch ON vec_commits(tenant_id, epoch);",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
            commits: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            revalidations_passed: AtomicU64::new(0),
            revalidations_failed: AtomicU64::new(0),
            stale_rejections: AtomicU64::new(0),
            conflict_rejections: AtomicU64::new(0),
        })
    }

    /// Commits a verified node result immutably. Rejects conflicting mutations
    /// under the same `cache_key`; identical re-commits are idempotent (`Ok(false)`).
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
        let existing: Option<(String, String)> = tx
            .query_row(
                "SELECT output_digest, record_json FROM vec_commits WHERE cache_key = ?1",
                params![record.cache_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((existing_digest, _)) = existing {
            if existing_digest == record.output_digest {
                return Ok(false);
            }
            self.conflict_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(Error::Invalid(format!(
                "Immutable VEC node conflict for key '{}'",
                record.cache_key
            )));
        }
        tx.execute(
            "INSERT INTO vec_commits(
                cache_key, tenant_id, epoch, node_id, verifier_version,
                output_digest, record_json, committed_at
             ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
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
        tx.commit()?;
        self.commits.fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    /// Looks up a committed VEC entry and verifies all bound key invariants and digests.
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
        let raw: Option<String> = conn
            .query_row(
                "SELECT record_json FROM vec_commits WHERE cache_key = ?1",
                params![cache_key],
                |row| row.get(0),
            )
            .optional()?;
        drop(conn);
        let Some(json_str) = raw else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let record: VecCommitRecord = match serde_json::from_str(&json_str) {
            Ok(rec) => rec,
            Err(_) => {
                self.stale_rejections.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
        };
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
            self.stale_rejections.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(Some(record))
    }

    /// Independently revalidates a cached record using `verifier`. Cache hits
    /// never bypass independent verification.
    pub fn revalidate_with<F>(&self, record: &VecCommitRecord, verifier: F) -> Result<bool>
    where
        F: FnOnce(&VecCommitRecord) -> std::result::Result<String, String>,
    {
        if canonical_value_digest(&record.output) != record.output_digest {
            self.revalidations_failed.fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }
        match verifier(record) {
            Ok(receipt) if !receipt.trim().is_empty() => {
                self.revalidations_passed.fetch_add(1, Ordering::Relaxed);
                Ok(true)
            }
            _ => {
                self.revalidations_failed.fetch_add(1, Ordering::Relaxed);
                Ok(false)
            }
        }
    }

    /// Removes entries for `tenant_id` whose `epoch <= max_epoch`.
    pub fn invalidate_tenant_epoch(&self, tenant_id: &str, max_epoch: u64) -> Result<usize> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let deleted = conn.execute(
            "DELETE FROM vec_commits WHERE tenant_id = ?1 AND epoch <= ?2",
            params![tenant_id, max_epoch as i64],
        )?;
        Ok(deleted)
    }

    pub fn stats(&self) -> Result<VecStats> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| Error::Invalid("VEC mutex poisoned".into()))?;
        let count: i64 =
            conn.query_row("SELECT COUNT(*) FROM vec_commits", [], |row| row.get(0))?;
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

        // Cross-tenant & stale-epoch & changed-verifier lookups miss cleanly.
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

        // Epoch invalidation purges stale entries so subsequent lookups miss.
        assert_eq!(store.invalidate_tenant_epoch("tenant_a", 1).unwrap(), 1);
        assert!(store.lookup_verified(&epoch2_key, 1, "v1").unwrap().is_none());
    }
}
