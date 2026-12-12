//! Content-addressed JSON objects, ACLs and holder leases.

#[cfg(target_os = "linux")]
use crate::shared_arena::SharedArena;
use aios_proto::{budget_view, display_json, sha256_hex, structural_budget_view, BudgetView};
use bytes::Bytes;
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::NamedTempFile;

const LIMIT: usize = 16 * 1024 * 1024;
const MAX_CACHE_ENTRIES: usize = 1024;
const MAX_CACHE_BYTES: usize = 24 * 1024 * 1024;
const UPSERT: &str = "INSERT OR REPLACE INTO objects(id, metadata, acl) VALUES(?,?,?)";

#[derive(Debug)]
pub enum Error {
    Missing(String),
    Denied(String),
    Invalid(String),
    Io(io::Error),
    Sqlite(rusqlite::Error),
    Hook(Box<dyn std::error::Error + Send + Sync>),
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Invalid(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
pub type IndexChange = (String, Option<(String, String)>);
pub type Writer<'a> = Option<&'a mut dyn FnMut(&[IndexChange]) -> Result<()>>;
pub type Unlink<'a> = Option<&'a mut dyn FnMut(&Path) -> Result<()>>;

#[derive(Clone)]
struct Record {
    metadata: Value,
    acl: BTreeSet<String>,
    holders: BTreeSet<String>,
}

impl Record {
    fn upsert(&self, id: &str) -> IndexChange {
        (
            id.to_owned(),
            Some((self.metadata.to_string(), json!(self.acl).to_string())),
        )
    }

    fn sync_holders(&mut self) {
        self.metadata["holders"] = json!(self.holders);
    }

    fn path(&self) -> &Path {
        Path::new(
            self.metadata["file_path"]
                .as_str()
                .expect("validated file path"),
        )
    }
}

enum CachedPayload {
    Heap(Arc<Bytes>),
    #[cfg(target_os = "linux")]
    Shared(std::sync::Weak<SharedArena>),
}

#[cfg(target_os = "linux")]
struct ArenaBytes(Arc<SharedArena>);

#[cfg(target_os = "linux")]
impl AsRef<[u8]> for ArenaBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

struct CachedObject {
    payload: CachedPayload,
    len: usize,
    latest: u64,
    previous: Option<u64>,
}

#[derive(Default)]
struct Cache {
    entries: HashMap<String, CachedObject>,
    bytes: usize,
    sequence: u64,
}

impl Cache {
    fn touch(&mut self, id: &str) -> Option<&CachedPayload> {
        let entry = self.entries.get_mut(id)?;
        self.sequence += 1;
        entry.previous = Some(entry.latest);
        entry.latest = self.sequence;
        Some(&entry.payload)
    }

    fn get(&mut self, id: &str) -> Option<Arc<Bytes>> {
        match self.touch(id)? {
            CachedPayload::Heap(bytes) => Some(bytes.clone()),
            #[cfg(target_os = "linux")]
            CachedPayload::Shared(arena) => arena
                .upgrade()
                .map(|arena| Arc::new(Bytes::from_owner(ArenaBytes(arena)))),
        }
    }

    fn insert(&mut self, id: &str, data: Arc<Bytes>, capacity: usize) {
        let capacity = capacity.min(MAX_CACHE_ENTRIES);
        if capacity == 0 || data.len() > MAX_CACHE_BYTES || self.get(id).is_some() {
            return;
        }
        self.remove(id);
        while self.entries.len() >= capacity || self.bytes > MAX_CACHE_BYTES - data.len() {
            // Pages seen only once precede pages with two accesses. Among warm
            // pages, evict the one whose second-most-recent access is oldest.
            let Some(victim) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| (entry.previous, entry.latest))
                .map(|(key, _)| key.clone())
            else {
                return;
            };
            self.remove(&victim);
        }
        self.sequence += 1;
        self.bytes += data.len();
        self.entries.insert(
            id.to_owned(),
            CachedObject {
                len: data.len(),
                payload: CachedPayload::Heap(data),
                latest: self.sequence,
                previous: None,
            },
        );
    }

    fn remove(&mut self, id: &str) {
        if let Some(entry) = self.entries.remove(id) {
            self.bytes -= entry.len;
        }
    }
}

/// Content identity and optional compression may be calculated before the
/// store mutex is taken. Publication and ACL changes remain transactional.
/// Private fields bind the digest to its exact input bytes.
pub struct PreparedContext {
    raw: Vec<u8>,
    digest: String,
    compressed: Option<Vec<u8>>,
}

impl PreparedContext {
    pub fn new(raw: Vec<u8>, gzip_threshold: usize) -> Result<Self> {
        if raw.len() > LIMIT {
            return Err(Error::Invalid("Context object exceeds limit".into()));
        }
        let digest = sha256_hex(&raw);
        let compressed = compress_if_useful(&raw, gzip_threshold)?;
        Ok(Self {
            raw,
            digest,
            compressed,
        })
    }
}

fn compress_if_useful(raw: &[u8], threshold: usize) -> Result<Option<Vec<u8>>> {
    if raw.len() < threshold {
        return Ok(None);
    }
    let mut gzip = GzEncoder::new(Vec::new(), Compression::new(6));
    gzip.write_all(raw)?;
    Ok(Some(gzip.finish()?).filter(|v| v.len() < raw.len()))
}

pub struct ContextStore {
    root: PathBuf,
    index: PathBuf,
    gzip_threshold: usize,
    capacity: usize,
    connection: Option<Connection>,
    records: HashMap<String, Record>,
    cache: Cache,
    logical_bytes: u64,
    physical_bytes: u64,
    dedup_hits: u64,
    cache_hits: u64,
}

fn valid_hex(text: &str) -> bool {
    text.bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn reject_symlink(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(Error::Invalid(format!(
            "Context store rejects symlink {}",
            path.display()
        ))),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn connection(index: &Path) -> Result<Connection> {
    reject_symlink(index)?;
    for sibling in [
        "context-index.sqlite3-wal",
        "context-index.sqlite3-shm",
        "context-index.sqlite3-journal",
    ] {
        reject_symlink(&index.with_file_name(sibling))?;
    }
    let db = Connection::open(index)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "synchronous", "FULL")?;
    Ok(db)
}

fn decode_file(path: &Path, compressed: bool) -> Result<Vec<u8>> {
    reject_symlink(path)?;
    let file = File::open(path)?;
    let mut raw = Vec::new();
    if compressed {
        GzDecoder::new(file)
            .take(LIMIT as u64 + 1)
            .read_to_end(&mut raw)?;
    } else {
        file.take(LIMIT as u64 + 1).read_to_end(&mut raw)?;
    }
    if raw.len() > LIMIT {
        return Err(Error::Invalid("Context object exceeds limit".into()));
    }
    Ok(raw)
}

impl ContextStore {
    pub fn open(
        root: &Path,
        gzip_threshold: usize,
        capacity: usize,
        persistent: bool,
    ) -> Result<Self> {
        let root = std::path::absolute(root)?;
        reject_symlink(&root)?;
        fs::create_dir_all(&root)?;
        let index = root.join("context-index.sqlite3");
        let db = connection(&index)?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS objects(id TEXT PRIMARY KEY, metadata TEXT NOT NULL, acl TEXT NOT NULL)")?;
        let mut records = HashMap::new();
        let mut physical_bytes = 0;
        let mut logical_bytes = 0;
        {
            let mut statement = db.prepare("SELECT id, metadata, acl FROM objects")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let mut metadata: Value =
                    serde_json::from_str(row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?)?;
                let acl =
                    serde_json::from_str(row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?)?;
                let invalid = || Error::Invalid("Invalid context index".into());
                let suffix = id.strip_prefix("ctx_").ok_or_else(invalid)?;
                let digest = metadata["sha256"].as_str().ok_or_else(invalid)?;
                if !(16..=64).contains(&suffix.len())
                    || !valid_hex(suffix)
                    || digest.len() != 64
                    || !valid_hex(digest)
                {
                    return Err(invalid());
                }
                let compressed = metadata["compressed"].as_bool().ok_or_else(invalid)?;
                let path = root.join(format!(
                    "{id}{}",
                    if compressed { ".json.gz" } else { ".json" }
                ));
                reject_symlink(&path)?;
                if !path.is_file() {
                    return Err(Error::Invalid(
                        "Context index references an unavailable object".into(),
                    ));
                }
                let stored = metadata["stored_bytes"].as_u64().ok_or_else(invalid)?;
                let raw = metadata["raw_bytes"].as_u64().ok_or_else(invalid)?;
                if raw > LIMIT as u64 || stored > raw {
                    return Err(invalid());
                }
                physical_bytes += stored;
                logical_bytes += raw;
                let owner = metadata["owner_agent"].as_str().ok_or_else(invalid)?;
                let holders = if metadata["holders"].as_array().is_none_or(Vec::is_empty) {
                    BTreeSet::from([owner.to_owned()])
                } else {
                    serde_json::from_value(metadata["holders"].clone())?
                };
                metadata["file_path"] = json!(path);
                records.insert(
                    id,
                    Record {
                        metadata,
                        acl,
                        holders,
                    },
                );
            }
        }
        Ok(Self {
            root,
            index,
            gzip_threshold,
            capacity,
            connection: persistent.then_some(db),
            records,
            cache: Cache::default(),
            logical_bytes,
            physical_bytes,
            dedup_hits: 0,
            cache_hits: 0,
        })
    }

    pub fn close(&mut self) {
        self.connection.take();
    }

    fn write(&self, changes: &[IndexChange], hook: &mut Writer<'_>) -> Result<()> {
        if let Some(write) = hook {
            return write(changes);
        }
        let transient;
        let db = match &self.connection {
            Some(db) => db,
            None => {
                transient = connection(&self.index)?;
                &transient
            }
        };
        let tx = db.unchecked_transaction()?;
        for (id, update) in changes {
            match update {
                Some((meta, acl)) if crate::optimization_enabled("B3") => {
                    tx.prepare_cached(UPSERT)?.execute(params![id, meta, acl])?;
                }
                Some((meta, acl)) => {
                    tx.execute(UPSERT, params![id, meta, acl])?;
                }
                None => {
                    tx.execute("DELETE FROM objects WHERE id=?", [id])?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn put(
        &mut self,
        owner: &str,
        raw: Vec<u8>,
        authorized: &[String],
        tags: &[String],
        hook: Writer<'_>,
    ) -> Result<String> {
        if raw.len() > LIMIT {
            return Err(Error::Invalid("Context object exceeds limit".into()));
        }
        let digest = sha256_hex(&raw);
        let compressed = if self.records.contains_key(&format!("ctx_{digest}")) {
            None
        } else {
            compress_if_useful(&raw, self.gzip_threshold)?
        };
        self.put_prepared(
            owner,
            PreparedContext {
                raw,
                digest,
                compressed,
            },
            authorized,
            tags,
            hook,
        )
    }

    pub fn put_prepared(
        &mut self,
        owner: &str,
        payload: PreparedContext,
        authorized: &[String],
        tags: &[String],
        mut hook: Writer<'_>,
    ) -> Result<String> {
        let PreparedContext {
            raw,
            digest,
            compressed,
        } = payload;
        let raw_len = raw.len() as u64;
        let id = format!("ctx_{digest}");
        if let Some(record) = self.records.get(&id) {
            // A caller-provided writer must still observe each operation.
            let unchanged = hook.is_none()
                && crate::optimization_enabled("B3")
                && record.holders.contains(owner)
                && record.acl.contains(owner)
                && authorized.iter().all(|reader| record.acl.contains(reader));
            if !unchanged {
                let mut next = record.clone();
                next.acl.insert(owner.into());
                next.acl.extend(authorized.iter().cloned());
                next.holders.insert(owner.into());
                next.sync_holders();
                self.write(&[next.upsert(&id)], &mut hook)?;
                self.records.insert(id.clone(), next);
            }
            self.dedup_hits += 1;
        } else {
            let disk_bytes = compressed.as_deref().unwrap_or(&raw);
            let path = self.root.join(format!(
                "{id}{}",
                if compressed.is_some() {
                    ".json.gz"
                } else {
                    ".json"
                }
            ));
            reject_symlink(&path)?;
            let mut tmp = NamedTempFile::new_in(&self.root)?;
            tmp.write_all(disk_bytes)?;
            tmp.as_file().sync_all()?;
            let created = match tmp.persist_noclobber(&path) {
                Ok(_) => true,
                Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                    if sha256_hex(&decode_file(&path, compressed.is_some())?) != digest {
                        return Err(Error::Invalid(format!(
                            "Integrity check failed for context '{id}'"
                        )));
                    }
                    false
                }
                Err(e) => return Err(e.error.into()),
            };
            let stored_bytes = if created {
                // Make the directory entry durable before publishing its WAL row.
                #[cfg(unix)]
                if let Err(error) = File::open(&self.root).and_then(|dir| dir.sync_all()) {
                    fs::remove_file(&path)?;
                    return Err(error.into());
                }
                disk_bytes.len() as u64
            } else {
                fs::metadata(&path)?.len()
            };
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64();
            let record = Record {
                metadata: json!({"ctx_id":id,"sha256":digest,"owner_agent":owner,"holders":[owner],
                    "raw_bytes":raw_len,"stored_bytes":stored_bytes,"compressed":compressed.is_some(),
                    "file_path":path,"tags":tags,"created_at":timestamp}),
                acl: authorized
                    .iter()
                    .cloned()
                    .chain(std::iter::once(owner.to_owned()))
                    .collect(),
                holders: BTreeSet::from([owner.to_owned()]),
            };
            if let Err(error) = self.write(&[record.upsert(&id)], &mut hook) {
                if created {
                    fs::remove_file(path)?;
                }
                return Err(error);
            }
            self.records.insert(id.clone(), record);
            self.physical_bytes += stored_bytes;
        }
        self.logical_bytes += raw_len;
        self.cache
            .insert(&id, Arc::new(Bytes::from(raw)), self.capacity);
        Ok(id)
    }

    fn record(&self, id: &str) -> Result<&Record> {
        self.records
            .get(id)
            .ok_or_else(|| Error::Missing(format!("Context object '{id}' not found")))
    }

    fn entitled_record(&self, id: &str, reader: &str) -> Result<&Record> {
        let record = self.record(id)?;
        if !record.acl.contains(reader) {
            return Err(Error::Denied(format!(
                "Context ACL isolation blocked agent '{reader}' from reading '{id}'"
            )));
        }
        Ok(record)
    }

    pub fn get(&mut self, id: &str, reader: &str) -> Result<Arc<Bytes>> {
        self.entitled_record(id, reader)?;
        if let Some(raw) = self.cache.get(id) {
            self.cache_hits += 1;
            return Ok(raw);
        }
        let record = self.record(id)?;
        let data = decode_file(record.path(), record.metadata["compressed"] == true)?;
        if record.metadata["sha256"] != sha256_hex(&data) {
            return Err(Error::Invalid(format!(
                "Integrity check failed for context '{id}'"
            )));
        }
        let raw = Arc::new(Bytes::from(data));
        self.cache.insert(id, raw.clone(), self.capacity);
        Ok(raw)
    }

    /// Resolve a content-addressed context through its ACL and share one live
    /// mapping among readers without retaining a second permanent copy.
    #[cfg(target_os = "linux")]
    pub fn shared_arena(&mut self, id: &str, reader: &str) -> Result<Arc<SharedArena>> {
        self.entitled_record(id, reader)?;
        if let Some(arena) = self
            .cache
            .entries
            .get(id)
            .and_then(|entry| match &entry.payload {
                CachedPayload::Shared(arena) => arena.upgrade(),
                CachedPayload::Heap(_) => None,
            })
        {
            let _ = self.cache.touch(id);
            self.cache_hits += 1;
            return Ok(arena);
        }
        let raw = self.get(id, reader)?;
        let owner = self.record(id)?.metadata["owner_agent"]
            .as_str()
            .ok_or_else(|| Error::Invalid("Missing context owner".into()))?;
        let arena = Arc::new(SharedArena::new(owner, &raw)?);
        if let Some(entry) = self.cache.entries.get_mut(id) {
            entry.payload = CachedPayload::Shared(Arc::downgrade(&arena));
        }
        Ok(arena)
    }

    pub fn budget_view(&mut self, id: &str, reader: &str, budget: usize) -> Result<BudgetView> {
        let raw = self.get(id, reader)?;
        let text = std::str::from_utf8(&raw).map_err(|e| Error::Invalid(e.to_string()))?;
        budget_view(id, text, budget).map_err(|e| Error::Invalid(e.into()))
    }

    pub fn structural_view(
        &mut self,
        id: &str,
        reader: &str,
        byte_budget: usize,
        token_budget: Option<usize>,
    ) -> Result<BudgetView> {
        let raw = self.get(id, reader)?;
        let text = std::str::from_utf8(&raw).map_err(|e| Error::Invalid(e.to_string()))?;
        structural_budget_view(id, text, byte_budget, token_budget)
            .map_err(|error| Error::Invalid(error.into()))
    }

    pub fn read_page(
        &mut self,
        id: &str,
        reader: &str,
        start: usize,
        limit: usize,
    ) -> Result<(String, usize, bool)> {
        let raw = self.get(id, reader)?;
        let compact = std::str::from_utf8(&raw).map_err(|e| Error::Invalid(e.to_string()))?;
        let text = display_json(compact);
        let end = start.saturating_add(limit.max(1));
        let mut page = String::new();
        let mut count = 0;
        for ch in text.chars() {
            if (start..end).contains(&count) {
                page.push(ch);
            }
            count += 1;
        }
        Ok((page, count, end < count))
    }

    pub fn grant(
        &mut self,
        ids: &[String],
        grantor: &str,
        target: &str,
        retain: bool,
        mut hook: Writer<'_>,
    ) -> Result<()> {
        let mut next = HashMap::new();
        for id in ids {
            if next.contains_key(id) {
                continue;
            }
            let current = self.record(id)?;
            if !current.acl.contains(grantor) {
                return Err(Error::Denied(format!(
                    "Agent '{grantor}' cannot grant access to '{id}'"
                )));
            }
            // Validate the grantor even if the target already has access.
            if hook.is_none()
                && crate::optimization_enabled("B3")
                && current.acl.contains(target)
                && (!retain || current.holders.contains(target))
            {
                continue;
            }
            let mut record = current.clone();
            record.acl.insert(target.into());
            if retain {
                record.holders.insert(target.into());
            }
            record.sync_holders();
            next.insert(id.clone(), record);
        }
        if !next.is_empty() {
            let changes: Vec<_> = next.iter().map(|(id, record)| record.upsert(id)).collect();
            self.write(&changes, &mut hook)?;
            self.records.extend(next);
        }
        Ok(())
    }

    pub fn held(&self, agent: &str) -> Vec<String> {
        self.records
            .iter()
            .filter(|(_, r)| r.holders.contains(agent))
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn delete(
        &mut self,
        id: &str,
        agent: Option<&str>,
        mut hook: Writer<'_>,
        unlink: Unlink<'_>,
    ) -> Result<bool> {
        let Some(record) = self.records.get(id) else {
            return Ok(false);
        };
        if let Some(agent) = agent {
            if !record.holders.contains(agent) && record.metadata["owner_agent"] != agent {
                return Err(Error::Denied(format!(
                    "Agent '{agent}' cannot delete context '{id}'"
                )));
            }
            let mut next = record.clone();
            next.holders.remove(agent);
            if !next.holders.is_empty() {
                next.acl.remove(agent);
                next.sync_holders();
                self.write(&[next.upsert(id)], &mut hook)?;
                self.records.insert(id.into(), next);
                return Ok(false);
            }
        }
        let path = record.path();
        reject_symlink(path)?;
        self.write(&[(id.to_owned(), None)], &mut hook)?;
        let removed = match unlink {
            Some(unlink) => unlink(path),
            None => match fs::remove_file(path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                result => result.map_err(Error::Io),
            },
        };
        if let Err(error) = removed {
            self.write(&[record.upsert(id)], &mut hook)?;
            return Err(error);
        }
        self.physical_bytes -= record.metadata["stored_bytes"].as_u64().unwrap_or(0);
        self.records.remove(id);
        self.cache.remove(id);
        Ok(true)
    }

    pub fn metadata(&self) -> Value {
        Value::Object(
            self.records
                .iter()
                .map(|(id, r)| (id.clone(), r.metadata.clone()))
                .collect(),
        )
    }

    pub fn stats(&self) -> Result<Value> {
        let index_bytes = fs::metadata(&self.index)?.len();
        let saving = if self.logical_bytes == 0 {
            0.0
        } else {
            ((1.0 - self.physical_bytes as f64 / self.logical_bytes as f64) * 10000.0)
                .round_ties_even()
                / 10000.0
        };
        Ok(
            json!({"logical_bytes_written":self.logical_bytes,"physical_bytes_stored":self.physical_bytes,
            "index_bytes":index_bytes,"total_disk_bytes":self.physical_bytes+index_bytes,"storage_saving_ratio":saving,
            "unique_objects":self.records.len(),"dedup_hits":self.dedup_hits,"cache_hits":self.cache_hits}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_context_preserves_acl_and_writer_contract_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), 1, 1, true).unwrap();
        let raw = vec![b'x'; 4096];
        let payload = PreparedContext::new(raw.clone(), 1).unwrap();
        assert!(payload.compressed.is_some());
        let id = store
            .put_prepared("owner", payload, &["reader".into()], &[], None)
            .unwrap();
        let ids = std::slice::from_ref(&id);
        assert!(matches!(
            store.grant(ids, "unknown", "reader", false, None),
            Err(Error::Denied(_))
        ));
        store.grant(ids, "owner", "reader", false, None).unwrap();
        store.grant(ids, "owner", "reader", true, None).unwrap();
        let mut writes = 0;
        store
            .grant(
                ids,
                "owner",
                "reader",
                true,
                Some(&mut |_| {
                    writes += 1;
                    Ok(())
                }),
            )
            .unwrap();
        assert_eq!(writes, 1);
        assert_eq!(
            store
                .put("owner", raw.clone(), &["reader".into()], &[], None)
                .unwrap(),
            id
        );
        drop(store);
        let mut reopened = ContextStore::open(dir.path(), 1, 1, true).unwrap();
        assert_eq!(reopened.held("reader"), ids);
        assert_eq!(&reopened.get(&id, "reader").unwrap()[..], raw.as_slice());
        assert!(matches!(
            reopened.get(&id, "unknown"),
            Err(Error::Denied(_))
        ));
    }

    #[test]
    fn warm_cache_shares_bytes_and_evicts_by_second_most_recent_access() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), 32, 2, true).unwrap();
        let a = store.put("owner", b"1".to_vec(), &[], &[], None).unwrap();
        let b = store.put("owner", b"2".to_vec(), &[], &[], None).unwrap();
        let before = store.get(&b, "owner").unwrap();
        store.get(&a, "owner").unwrap();
        // a was touched last, but its penultimate touch preceded b's.
        store.put("owner", b"3".to_vec(), &[], &[], None).unwrap();
        assert!(!store.cache.entries.contains_key(&a));
        assert!(Arc::ptr_eq(&before, &store.get(&b, "owner").unwrap()));
        assert_eq!(store.stats().unwrap()["cache_hits"], 3);
    }

    #[test]
    fn canonical_payload_limit_includes_exactly_sixteen_mib() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), usize::MAX, 0, true).unwrap();
        let mut payload = vec![b'x'; LIMIT];
        payload[0] = b'"';
        payload[LIMIT - 1] = b'"';
        let id = store.put("owner", payload, &[], &[], None).unwrap();
        assert!(matches!(
            store.put("owner", vec![b'x'; LIMIT + 1], &[], &[], None),
            Err(Error::Invalid(_))
        ));
        assert_eq!(store.stats().unwrap()["logical_bytes_written"], LIMIT);
        drop(store);
        let mut reopened = ContextStore::open(dir.path(), 256, 0, false).unwrap();
        assert_eq!(reopened.get(&id, "owner").unwrap().len(), LIMIT);
        assert_eq!(reopened.stats().unwrap()["unique_objects"], 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn shared_arena_replaces_the_raw_cache_and_remains_acl_checked() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), usize::MAX, 1, true).unwrap();
        let data = b"shared context";
        let id = store.put("owner", data.to_vec(), &[], &[], None).unwrap();
        let arena = store.shared_arena(&id, "owner").unwrap();
        assert!(matches!(
            store.cache.entries[&id].payload,
            CachedPayload::Shared(_)
        ));
        assert!(matches!(
            store.shared_arena(&id, "stranger"),
            Err(Error::Denied(_))
        ));
        let read = store.get(&id, "owner").unwrap();
        assert_eq!(read.as_ptr(), arena.as_bytes().as_ptr());
        assert!(Arc::ptr_eq(
            &arena,
            &store.shared_arena(&id, "owner").unwrap()
        ));
        drop(arena);
        assert_eq!(&read[..], data);
        drop(read);
        assert_eq!(&store.get(&id, "owner").unwrap()[..], data);
        assert_eq!(store.cache.bytes, data.len());
    }

    #[test]
    fn deferred_commit_failure_rolls_back_whole_batch_before_next_write() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), 64, 2, true).unwrap();
        let a = store.put("owner", b"1".to_vec(), &[], &[], None).unwrap();
        let b = store.put("owner", b"2".to_vec(), &[], &[], None).unwrap();
        let db = store.connection.as_ref().unwrap();
        db.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE parent(id INTEGER PRIMARY KEY);
            CREATE TABLE child(parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_at_commit AFTER INSERT ON objects WHEN NEW.acl LIKE '%intruder%'
            BEGIN INSERT INTO child VALUES(42); END;").unwrap();
        let ids = [a, b];
        assert!(matches!(store.grant(&ids, "owner", "intruder", true, None),
            Err(Error::Sqlite(rusqlite::Error::SqliteFailure(failure, _)))
                if failure.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY));
        assert!(store.held("intruder").is_empty());
        store.put("owner", b"3".to_vec(), &[], &[], None).unwrap();
        drop(store);
        let mut reopened = ContextStore::open(dir.path(), 64, 2, true).unwrap();
        for id in &ids {
            assert!(matches!(
                reopened.get(id, "intruder"),
                Err(Error::Denied(_))
            ));
        }
        assert!(reopened.held("intruder").is_empty());
        assert_eq!(reopened.stats().unwrap()["unique_objects"], 3);
    }

    #[test]
    fn sqlite_write_failure_leaves_no_published_file_or_acl() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), 64, 2, true).unwrap();
        let id = store.put("owner", b"42".to_vec(), &[], &[], None).unwrap();
        let db = Connection::open(&store.index).unwrap();
        db.execute_batch("CREATE TRIGGER inject_failure BEFORE INSERT ON objects BEGIN SELECT RAISE(ABORT, 'injected'); END;").unwrap();
        assert!(matches!(
            store.grant(std::slice::from_ref(&id), "owner", "reader", true, None),
            Err(Error::Sqlite(_))
        ));
        assert!(matches!(
            store.put("owner", b"43".to_vec(), &[], &[], None),
            Err(Error::Sqlite(_))
        ));
        assert!(!dir
            .path()
            .join(format!("ctx_{}.json", sha256_hex(b"43")))
            .exists());
        assert!(matches!(store.get(&id, "reader"), Err(Error::Denied(_))));
        assert_eq!(store.stats().unwrap()["unique_objects"], 1);
        drop(store);
        let mut reopened = ContextStore::open(dir.path(), 64, 2, false).unwrap();
        assert!(matches!(reopened.get(&id, "reader"), Err(Error::Denied(_))));
    }

    #[test]
    fn failed_unlink_restores_index_and_holder() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ContextStore::open(dir.path(), 1, 1, true).unwrap();
        let id = store
            .put("owner", vec![b'x'; 300], &["reviewer".into()], &[], None)
            .unwrap();
        let mut fail = |_: &Path| Err(Error::Io(io::ErrorKind::PermissionDenied.into()));
        assert!(matches!(
            store.delete(&id, Some("owner"), None, Some(&mut fail)),
            Err(Error::Io(_))
        ));
        drop(store);
        let mut reopened = ContextStore::open(dir.path(), 1, 1, false).unwrap();
        assert_eq!(reopened.held("owner").as_slice(), std::slice::from_ref(&id));
        assert_eq!(reopened.get(&id, "reviewer").unwrap().len(), 300);
        assert_eq!(reopened.get(&id, "owner").unwrap().len(), 300);
        assert!(reopened.delete(&id, Some("owner"), None, None).unwrap());
    }
}
