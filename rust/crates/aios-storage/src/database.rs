//! The shared runtime metadata database. Each instance owns one WAL writer and two readers.
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OpenFlags, Params, TransactionBehavior};
use serde_json::{json, Map, Value};
use std::error::Error;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
pub(crate) fn now() -> Result<f64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64())
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS attachments(
 id TEXT PRIMARY KEY, conversation TEXT NOT NULL, name TEXT NOT NULL, media TEXT NOT NULL,
 size INTEGER NOT NULL, sha256 TEXT NOT NULL, width INTEGER, height INTEGER, created REAL NOT NULL);
CREATE INDEX IF NOT EXISTS attachments_owner ON attachments(conversation);
CREATE TABLE IF NOT EXISTS attachment_text(id TEXT PRIMARY KEY, text TEXT NOT NULL, sha256 TEXT NOT NULL, note TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS observations(id INTEGER PRIMARY KEY, job TEXT NOT NULL, created REAL NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY, job TEXT NOT NULL, action TEXT NOT NULL, decision TEXT NOT NULL, created REAL NOT NULL);";

const PRUNE_TELEMETRY: &str = "
DELETE FROM observations WHERE id <= (SELECT max(id)-5000 FROM observations);
DELETE FROM audit WHERE id <= (SELECT max(id)-5000 FROM audit);";

pub struct RuntimeDatabase {
    writer: Mutex<Connection>,
    readers: Vec<Mutex<Connection>>,
    next_reader: AtomicUsize,
    telemetry_writes: AtomicUsize,
}

pub(crate) fn rows(db: &Connection, sql: &str, args: impl Params) -> Result<Vec<Value>> {
    let mut stmt = db.prepare_cached(sql)?;
    let names: Vec<String> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let mut cursor = stmt.query(args)?;
    let mut result = Vec::new();
    while let Some(row) = cursor.next()? {
        let mut obj = Map::new();
        for (i, name) in names.iter().enumerate() {
            let value = match row.get_ref(i)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(v) => json!(v),
                ValueRef::Real(v) => json!(v),
                ValueRef::Text(bytes) => json!(std::str::from_utf8(bytes)?),
                ValueRef::Blob(_) => return Err("unexpected BLOB in runtime metadata".into()),
            };
            obj.insert(name.clone(), value);
        }
        result.push(Value::Object(obj));
    }
    Ok(result)
}

impl RuntimeDatabase {
    pub fn open(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root)?;
        let path = root.join("aios_runtime.sqlite3");
        if path.is_symlink() {
            return Err("数据库不能是符号链接".into());
        }
        let writer = Connection::open(&path)?;
        writer.busy_timeout(Duration::from_secs(3))?;
        writer.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-16000;",
        )?;
        writer.execute_batch(SCHEMA)?;
        writer.execute_batch(PRUNE_TELEMETRY)?;
        let mut readers = Vec::new();
        for _ in 0..4 {
            let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            db.busy_timeout(Duration::from_secs(3))?;
            readers.push(Mutex::new(db));
        }
        Ok(Self {
            writer: Mutex::new(writer),
            readers,
            next_reader: AtomicUsize::new(0),
            telemetry_writes: AtomicUsize::new(0),
        })
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        for offset in 0..self.readers.len() {
            let idx = (start + offset) % self.readers.len();
            if let Ok(db) = self.readers[idx].try_lock() {
                return f(&db);
            }
        }
        let db = self.readers[start]
            .lock()
            .map_err(|_| "runtime database reader unavailable")?;
        f(&db)
    }

    pub(crate) fn write<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let mut db = self
            .writer
            .lock()
            .map_err(|_| "runtime database writer unavailable")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = f(&tx)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn attachment(&self, key: &str, owner: &str) -> Result<Value> {
        self.read(|db| rows(db, "SELECT a.*,t.text AS extracted_text,t.sha256 AS extracted_sha256,t.note AS extraction_note FROM attachments a LEFT JOIN attachment_text t ON t.id=a.id WHERE a.id=? AND a.conversation=?", params![key, owner])?.pop().ok_or_else(|| "附件不存在或不属于当前会话".into()))
    }
    pub fn attachments_for(&self, owner: &str) -> Result<Vec<Value>> {
        self.read(|db| {
            rows(
                db,
                "SELECT id,name,media,size,width,height FROM attachments WHERE conversation=?",
                [owner],
            )
        })
    }
    pub fn save_attachment(&self, row: &Value) -> Result<()> {
        self.write(|db| Self::insert_attachment(db, row))
    }

    pub(crate) fn insert_attachment(db: &Connection, row: &Value) -> Result<()> {
        let bytes = row["size"].as_u64().ok_or("invalid attachment size")?;
        let (count, total): (u64, u64) = db
            .prepare_cached("SELECT count(*),coalesce(sum(size),0) FROM attachments")?
            .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        if count >= 100 || bytes > (128 * 1024 * 1024u64).saturating_sub(total) {
            return Err("附件存储达到100个或128MiB上限，请先归档".into());
        }
        db.prepare_cached("INSERT INTO attachments VALUES(?,?,?,?,?,?,?,?,?)")?
            .execute(params![
                row["id"].as_str(),
                row["conversation"].as_str(),
                row["name"].as_str(),
                row["media"].as_str(),
                bytes,
                row["sha256"].as_str(),
                row["width"].as_u64(),
                row["height"].as_u64(),
                row["created"].as_f64()
            ])?;
        if let Some(text) = row.get("extracted_text") {
            db.prepare_cached("INSERT INTO attachment_text VALUES(?,?,?,?)")?
                .execute(params![
                    row["id"].as_str(),
                    text.as_str(),
                    row["extracted_sha256"].as_str(),
                    row["extraction_note"].as_str()
                ])?;
        }
        Ok(())
    }

    pub fn observe(&self, job: &str, data: &str) -> Result<()> {
        // Reuse the oldest row beyond the retention window and advance its id.
        // This keeps exactly the newest 5000 rows even between maintenance runs.
        self.write(|db| {
            db.prepare_cached("INSERT INTO observations(id,job,created,data)
                VALUES ((SELECT min(id) FROM observations WHERE id <= (SELECT max(id)-4999 FROM observations)),?1,?2,?3)
                ON CONFLICT(id) DO UPDATE SET id=(SELECT max(id)+1 FROM observations),job=excluded.job,created=excluded.created,data=excluded.data")?
                .execute(params![job, now()?, data])?;
            self.prune_periodically(db)
        })
    }
    pub fn audit(&self, job: &str, action: &str, decision: &str) -> Result<()> {
        if action.chars().count() > 64 || decision.chars().count() > 32 {
            return Err("审计字段超过限制".into());
        }
        self.write(|db| {
            db.prepare_cached("INSERT INTO audit(id,job,action,decision,created)
                VALUES ((SELECT min(id) FROM audit WHERE id <= (SELECT max(id)-4999 FROM audit)),?1,?2,?3,?4)
                ON CONFLICT(id) DO UPDATE SET id=(SELECT max(id)+1 FROM audit),job=excluded.job,action=excluded.action,decision=excluded.decision,created=excluded.created")?
                .execute(params![job,action,decision,now()?])?;
            self.prune_periodically(db)
        })
    }
    fn prune_periodically(&self, db: &Connection) -> Result<()> {
        // Databases are shared with the Python reference and may contain gaps.
        if self.telemetry_writes.fetch_add(1, Ordering::Relaxed) % 128 == 127 {
            db.execute_batch(PRUNE_TELEMETRY)?;
        }
        Ok(())
    }
    pub fn recent_audits(&self, limit: i64) -> Result<Vec<Value>> {
        self.read(|db| {
            rows(
                db,
                "SELECT job,action,decision,created FROM audit ORDER BY id DESC LIMIT ?",
                [limit],
            )
        })
    }
    pub fn status(&self) -> Result<Value> {
        self.read(|db| {
            let mut stats = rows(db,"SELECT 'sqlite_wal' AS engine,(SELECT count(*) FROM attachments) AS attachments,(SELECT count(*) FROM observations) AS observations,(SELECT count(*) FROM audit) AS audit_events",[])?;
            Ok(stats.remove(0))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_rolls_over_without_losing_the_latest_rows() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let db = RuntimeDatabase::open(folder.path())?;
        db.write(|conn| {
            conn.execute_batch("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<5000)
                INSERT INTO audit(id,job,action,decision,created) SELECT x,'job','old','ok',0 FROM n;
                INSERT INTO observations(id,job,created,data) SELECT id,'job',0,'{}' FROM audit;")?;
            Ok(())
        })?;
        db.audit("job", "new", "ok")?;
        db.observe("job", "{}")?;
        assert_eq!(db.status()?["audit_events"], 5000);
        assert_eq!(db.status()?["observations"], 5000);
        assert_eq!(db.recent_audits(1)?[0]["action"], "new");
        db.read(|conn| {
            let range: (i64, i64) =
                conn.query_row("SELECT min(id),max(id) FROM observations", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
            assert_eq!(range, (2, 5001));
            Ok(())
        })
    }
}
