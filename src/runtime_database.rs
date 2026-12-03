use crate::Result;
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const HISTORY: usize = 5_000;

pub struct RuntimeDatabase(Connection);

impl RuntimeDatabase {
    pub fn open(directory: Option<&Path>) -> Result<Self> {
        let db = if let Some(directory) = directory {
            std::fs::create_dir_all(directory)?;
            Connection::open_with_flags(
                directory.join("runtime.sqlite3"),
                OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?
        } else {
            Connection::open_in_memory()?
        };
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS observations(
                id INTEGER PRIMARY KEY, job TEXT NOT NULL, created REAL NOT NULL, data TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS audit(
                id INTEGER PRIMARY KEY, job TEXT NOT NULL, action TEXT NOT NULL,
                decision TEXT NOT NULL, created REAL NOT NULL
             );",
        )?;
        Ok(Self(db))
    }

    pub fn observe(&self, job: &str, sample: &Value) -> Result<()> {
        let tx = self.0.unchecked_transaction()?;
        Self::write_sample(&tx, job, sample, now())?;
        tx.commit()?;
        Ok(())
    }

    pub fn audit(&self, job: &str, action: &str, decision: &str) -> Result<()> {
        let tx = self.0.unchecked_transaction()?;
        Self::write_audit(&tx, job, action, decision, now())?;
        tx.commit()?;
        Ok(())
    }

    pub fn record_job(&self, job: &str, decision: &str, sample: &Value) -> Result<()> {
        let tx = self.0.unchecked_transaction()?;
        let created = now();
        Self::write_sample(&tx, job, sample, created)?;
        Self::write_audit(&tx, job, "job.finish", decision, created)?;
        tx.commit()?;
        Ok(())
    }

    fn write_sample(db: &Connection, job: &str, sample: &Value, created: f64) -> Result<()> {
        db.execute(
            "INSERT INTO observations(job,created,data) VALUES(?,?,?)",
            params![job, created, serde_json::to_string(sample)?],
        )?;
        db.execute(
            "DELETE FROM observations WHERE id <= (SELECT coalesce(max(id),0)-? FROM observations)",
            [HISTORY],
        )?;
        Ok(())
    }

    fn write_audit(
        db: &Connection,
        job: &str,
        action: &str,
        decision: &str,
        created: f64,
    ) -> Result<()> {
        validate_audit(action, decision)?;
        db.execute(
            "INSERT INTO audit(job,action,decision,created) VALUES(?,?,?,?)",
            params![job, action, decision, created],
        )?;
        db.execute(
            "DELETE FROM audit WHERE id <= (SELECT coalesce(max(id),0)-? FROM audit)",
            [HISTORY],
        )?;
        Ok(())
    }

    pub fn recent_audits(&self, limit: usize) -> Result<Vec<Value>> {
        let mut query = self
            .0
            .prepare("SELECT job,action,decision,created FROM audit ORDER BY id DESC LIMIT ?")?;
        let rows = query.query_map([limit.min(HISTORY)], |row| {
            Ok(
                json!({"job": row.get::<_, String>(0)?, "action": row.get::<_, String>(1)?,
                "decision": row.get::<_, String>(2)?, "created": row.get::<_, f64>(3)?}),
            )
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn observations(&self, job: Option<&str>, limit: usize) -> Result<Vec<Value>> {
        let mut query = self.0.prepare(
            "SELECT job,created,data FROM observations WHERE (?1 IS NULL OR job=?1)
             ORDER BY id DESC LIMIT ?2",
        )?;
        let mut rows = query.query(params![job, limit.min(HISTORY)])?;
        let mut observations = Vec::new();
        while let Some(row) = rows.next()? {
            let sample: Value = serde_json::from_str(row.get_ref(2)?.as_str()?)?;
            observations.push(json!({"job":row.get::<_, String>(0)?,
                "created":row.get::<_, f64>(1)?, "data":sample}));
        }
        Ok(observations)
    }

    pub fn status(&self, attachments: usize) -> Result<Value> {
        Ok(self.0.query_row(
            "SELECT (SELECT count(*) FROM observations), (SELECT count(*) FROM audit),
                (SELECT journal_mode FROM pragma_journal_mode)",
            [],
            |row| {
                Ok(json!({"engine":format!("sqlite_{}", row.get::<_, String>(2)?), "attachments":attachments,
                    "observations":row.get::<_, usize>(0)?,"audit_events":row.get::<_, usize>(1)?}))
            },
        )?)
    }

    pub fn import_python_history(&self, source: &mut Connection) -> Result<(usize, usize)> {
        let source = source.transaction()?;
        let target = self.0.unchecked_transaction()?;
        let mut observations = 0;
        let mut audits = 0;
        if has_table(&source, "observations")? {
            let mut query = source
                .prepare("SELECT id,job,created,data FROM observations ORDER BY id DESC LIMIT ?")?;
            let mut rows = query.query([HISTORY])?;
            while let Some(row) = rows.next()? {
                let data = row.get_ref(3)?.as_str()?;
                let _: Value = serde_json::from_str(data)?;
                target.execute(
                    "INSERT INTO observations(id,job,created,data) VALUES(?,?,?,?)",
                    params![
                        row.get::<_, i64>(0)?,
                        row.get_ref(1)?.as_str()?,
                        row.get::<_, f64>(2)?,
                        data
                    ],
                )?;
                observations += 1;
            }
        }
        if has_table(&source, "audit")? {
            let mut query = source.prepare(
                "SELECT id,job,action,decision,created FROM audit ORDER BY id DESC LIMIT ?",
            )?;
            let mut rows = query.query([HISTORY])?;
            while let Some(row) = rows.next()? {
                let action = row.get_ref(2)?.as_str()?;
                let decision = row.get_ref(3)?.as_str()?;
                validate_audit(action, decision)?;
                target.execute(
                    "INSERT INTO audit(id,job,action,decision,created) VALUES(?,?,?,?,?)",
                    params![
                        row.get::<_, i64>(0)?,
                        row.get_ref(1)?.as_str()?,
                        action,
                        decision,
                        row.get::<_, f64>(4)?
                    ],
                )?;
                audits += 1;
            }
        }
        source.commit()?;
        target.commit()?;
        Ok((observations, audits))
    }
}

fn has_table(db: &Connection, name: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?)",
        [name],
        |row| row.get(0),
    )
}

fn validate_audit(action: &str, decision: &str) -> Result<()> {
    if action.chars().count() > 64 || decision.chars().count() > 32 {
        return Err("审计字段超过限制".into());
    }
    Ok(())
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_keeps_latest_records_and_rejects_oversized_audits() -> Result<()> {
        let database = RuntimeDatabase::open(None)?;
        database.record_job("first", "succeeded", &json!({"value":0}))?;
        for index in 1..=HISTORY {
            database.record_job("recent", "succeeded", &json!({"value":index}))?;
        }
        let error = database.audit("recent", &"审".repeat(65), "succeeded");
        assert!(error.is_err());
        assert!(database.observations(Some("first"), 1)?.is_empty());
        assert_eq!(
            database.recent_audits(HISTORY)?.last().unwrap()["job"],
            "recent"
        );
        assert_eq!(database.observations(None, 1)?[0]["data"]["value"], HISTORY);
        assert_eq!(
            database.status(2)?,
            json!({"engine":"sqlite_memory","attachments":2,"observations":HISTORY,"audit_events":HISTORY})
        );
        Ok(())
    }
}
