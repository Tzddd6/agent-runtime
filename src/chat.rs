use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::path::Path;

pub struct ChatStore {
    db: Connection,
    _lock: Option<std::fs::File>,
}
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

impl ChatStore {
    pub fn open(directory: Option<&Path>) -> Result<Self> {
        let lock = if let Some(path) = directory {
            std::fs::create_dir_all(path)?;
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path.join("chat.lock"))?;
            lock.try_lock()?;
            Some(lock)
        } else {
            None
        };
        let mut db = match directory {
            Some(path) => Connection::open(path.join("chat.sqlite3"))?,
            None => Connection::open_in_memory()?,
        };
        db.execute_batch("CREATE TABLE IF NOT EXISTS turns(conversation_id TEXT NOT NULL,request_id TEXT NOT NULL,signature TEXT NOT NULL,status TEXT NOT NULL,result TEXT,PRIMARY KEY(conversation_id,request_id)); CREATE TABLE IF NOT EXISTS deliveries(job_id TEXT PRIMARY KEY,conversation_id TEXT NOT NULL,request_id TEXT NOT NULL,archive BLOB NOT NULL,archive_sha256 TEXT NOT NULL,source_sha256 TEXT NOT NULL,multi_file INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS engineering_checkpoints(job_id TEXT PRIMARY KEY,conversation_id TEXT NOT NULL,request_id TEXT NOT NULL,checkpoint TEXT NOT NULL,phase TEXT NOT NULL); CREATE TABLE IF NOT EXISTS imported_conversations(id TEXT PRIMARY KEY,title TEXT NOT NULL,updated REAL NOT NULL);")?;
        let created: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('turns') WHERE name='created')",
            [],
            |row| row.get(0),
        )?;
        if !created {
            db.execute(
                "ALTER TABLE turns ADD COLUMN created REAL NOT NULL DEFAULT 0",
                [],
            )?;
        }
        let has_queue_flag: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('turns') WHERE name='queue_owned')",
            [],
            |row| row.get(0),
        )?;
        if !has_queue_flag {
            db.execute(
                "ALTER TABLE turns ADD COLUMN queue_owned INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        Self::mark_unfinished(&mut db)?;
        Ok(Self { db, _lock: lock })
    }

    fn mark_unfinished(db: &mut Connection) -> Result<()> {
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut statement = tx.prepare(
            "SELECT t.conversation_id,t.request_id,t.signature,t.created,c.job_id,c.phase,t.result
             FROM turns t LEFT JOIN engineering_checkpoints c
             ON c.conversation_id=t.conversation_id AND c.request_id=t.request_id
             WHERE t.status='running' OR (t.status='interrupted' AND t.result IS NULL)",
        )?;
        let unfinished = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, f64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        for (conversation, request, signature, created, job, phase, previous) in unfinished {
            if phase.as_deref() == Some("claimed")
                && let Some(job) = job.as_deref()
                && previous
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|previous| {
                        previous["status"] == "interrupted"
                            && previous["job_id"] == job
                            && previous["recovery_supported"] == true
                    })
            {
                Self::restore_resume_claim(&tx, job)?;
                continue;
            }
            let input: Value = serde_json::from_str(&signature)?;
            let status = if matches!(phase.as_deref(), Some("verifying" | "claimed")) {
                "needs_reconciliation"
            } else {
                "interrupted"
            };
            let answer = "服务曾中断，请在控制台核对原运行。此请求不会自动重试。";
            let mut result = json!({"conversation_id":conversation,"request_id":request,
                "prompt":input["prompt"],"mode":input["mode"],"status":status,"created":created,
                "answer":answer,"recovery_supported":false});
            if let Some(job) = job {
                result["job_id"] = json!(job);
            }
            tx.execute(
                "UPDATE turns SET status=?,result=? WHERE conversation_id=? AND request_id=?",
                params![status, result.to_string(), conversation, request],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn begin(&mut self, value: &Value, isolated_job: bool) -> Result<Option<Value>> {
        let (conversation, request, signature) = Self::intent(value)?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if let Some(previous) = Self::matching_turn(&tx, conversation, request, &signature)? {
            return Ok(Some(previous));
        }
        // Queued engineering jobs have private, server-assigned conversation IDs.
        // Never overlap turns in the same conversation.
        let active: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE status='running' AND (?=0 OR conversation_id=?))",
            params![isolated_job,conversation],
            |row| row.get(0),
        )?;
        if active {
            return Err("another conversation is running".into());
        }
        let count: i64 = tx.query_row(
            "SELECT count(*) FROM turns WHERE conversation_id=?",
            [conversation],
            |row| row.get(0),
        )?;
        if count >= 100 {
            return Err("conversation turn limit reached".into());
        }
        if count == 0 && !isolated_job {
            let conversations: i64 = tx.query_row(
                "SELECT count(DISTINCT conversation_id) FROM turns WHERE queue_owned=0",
                [],
                |row| row.get(0),
            )?;
            if conversations >= 100 {
                return Err("conversation limit reached".into());
            }
        }
        tx.execute(
            "INSERT INTO turns(conversation_id,request_id,signature,status,created,queue_owned) VALUES(?,?,?,'running',?,?)",
            params![conversation, request, signature, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs_f64(),isolated_job],
        )?;
        tx.commit()?;
        Ok(None)
    }

    pub fn existing(&self, value: &Value) -> Result<Option<Value>> {
        let (conversation, request, signature) = Self::intent(value)?;
        Self::matching_turn(&self.db, conversation, request, &signature)
    }

    fn intent(value: &Value) -> Result<(&str, &str, String)> {
        let conversation = identity(&value["conversation_id"])?;
        let request = identity(&value["request_id"])?;
        let prompt = value["prompt"].as_str().ok_or("prompt is required")?;
        if prompt.is_empty() || prompt.chars().count() > 20000 {
            return Err("invalid prompt length".into());
        }
        if !matches!(
            value["mode"].as_str(),
            Some("llm" | "engineering" | "lsfs" | "team" | "auto")
        ) {
            return Err("unsupported conversation mode".into());
        }
        let signature = serde_json::to_string(&canonical_intent(value.clone()))?;
        Ok((conversation, request, signature))
    }

    fn matching_turn(
        db: &Connection,
        conversation: &str,
        request: &str,
        signature: &str,
    ) -> Result<Option<Value>> {
        let previous: Option<(String,String,Option<String>)> = db.query_row("SELECT signature,status,result FROM turns WHERE conversation_id=? AND request_id=?",params![conversation,request],|row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        if let Some((saved, status, result)) = previous {
            if saved != signature
                && canonical_intent(serde_json::from_str(&saved)?)
                    != serde_json::from_str::<Value>(signature)?
                && !same_imported_intent(&saved, signature, result.as_deref())?
            {
                return Err("request ID already used with different content".into());
            }
            if status == "running" {
                return Err("request outcome requires reconciliation".into());
            }
            return Ok(Some(serde_json::from_str(
                &result.ok_or("missing response")?,
            )?));
        }
        Ok(None)
    }

    pub fn committed_job_result(&self, id: &str, preset: &str) -> Result<Option<Value>> {
        // Imported console jobs use a distinct conversation ID. Native jobs use either
        // the console ID or the direct chat job ID in the committed result.
        let archived: Option<String> = self.db.query_row(
            "SELECT result FROM turns
             WHERE status IN ('succeeded','completed_with_failures','failed','interrupted','needs_reconciliation')
             AND json_extract(result,'$.request_id') IS NOT NULL
             AND json_extract(result,'$.mode')=?2
             AND (json_extract(result,'$.job_id')=?1 OR
                 (request_id=?1 AND conversation_id IN (?1, 'job_' || ?1)))
             ORDER BY (json_extract(result,'$.job_id')=?1) DESC LIMIT 1",
            params![id,preset], |row| row.get(0),
        ).optional()?;
        archived
            .map(|raw| serde_json::from_str(&raw).map_err(Into::into))
            .transpose()
    }

    pub fn finish(&mut self, value: &Value, result: &Value) -> Result<()> {
        let changed = self.db.execute("UPDATE turns SET status=?,result=? WHERE conversation_id=? AND request_id=? AND status='running'",params![result["status"].as_str().unwrap_or("failed"),serde_json::to_string(result)?,identity(&value["conversation_id"])?,identity(&value["request_id"])?])?;
        if changed != 1 {
            return Err("conversation state changed".into());
        }
        Ok(())
    }

    pub fn created(&self, value: &Value) -> Result<f64> {
        Ok(self.db.query_row(
            "SELECT created FROM turns WHERE conversation_id=? AND request_id=?",
            params![
                identity(&value["conversation_id"])?,
                identity(&value["request_id"])?
            ],
            |row| row.get(0),
        )?)
    }

    pub fn finish_delivery(
        &mut self,
        value: &Value,
        result: &Value,
        archive: &[u8],
        metadata: &Value,
        multi: bool,
    ) -> Result<()> {
        let conversation = identity(&value["conversation_id"])?;
        let request = identity(&value["request_id"])?;
        let job = identity(&result["job_id"])?;
        let zip_sha = metadata["zip_sha256"]
            .as_str()
            .ok_or("missing archive digest")?;
        let source_sha = metadata["source_tree_sha256"]
            .as_str()
            .ok_or("missing source digest")?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let status = result["status"]
            .as_str()
            .filter(|status| matches!(*status, "succeeded" | "completed_with_failures"))
            .ok_or("invalid delivery status")?;
        let changed = tx.execute("UPDATE turns SET status=?,result=? WHERE conversation_id=? AND request_id=? AND status='running'",
            params![status,serde_json::to_string(result)?,conversation,request])?;
        if changed != 1 {
            return Err("conversation state changed".into());
        }
        tx.execute(
            "INSERT INTO deliveries VALUES(?,?,?,?,?,?,?)",
            params![
                job,
                conversation,
                request,
                archive,
                zip_sha,
                source_sha,
                multi
            ],
        )?;
        tx.execute("DELETE FROM engineering_checkpoints WHERE job_id=?", [job])?;
        tx.commit()?;
        Ok(())
    }

    pub fn save_interruption(
        &mut self,
        value: &Value,
        result: &Value,
        checkpoint: &Value,
    ) -> Result<()> {
        let conversation = identity(&value["conversation_id"])?;
        let request = identity(&value["request_id"])?;
        let job = identity(&result["job_id"])?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let changed = tx.execute("UPDATE turns SET status='interrupted',result=? WHERE conversation_id=? AND request_id=? AND status='running'",
            params![serde_json::to_string(result)?,conversation,request])?;
        if changed != 1 {
            return Err("conversation state changed".into());
        }
        tx.execute(
            "INSERT INTO engineering_checkpoints VALUES(?,?,?,?,'pending')",
            params![
                job,
                conversation,
                request,
                serde_json::to_string(checkpoint)?
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn claim_resume(&mut self, job: &str) -> Result<(Value, Value, f64)> {
        identity(&json!(job))?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let active: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE status='running')",
            [],
            |row| row.get(0),
        )?;
        if active {
            return Err("another conversation is running".into());
        }
        let row: Option<(String,String,String,String,f64)> = tx.query_row(
            "SELECT c.conversation_id,c.request_id,c.checkpoint,t.signature,t.created FROM engineering_checkpoints c JOIN turns t ON t.conversation_id=c.conversation_id AND t.request_id=c.request_id WHERE c.job_id=? AND c.phase='pending' AND t.status='interrupted'",
            [job], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))).optional()?;
        let (conversation, request, checkpoint, signature, created) =
            row.ok_or("resume requires reconciliation or checkpoint is unavailable")?;
        let checkpoint: Value = serde_json::from_str(&checkpoint)?;
        let signature: Value = serde_json::from_str(&signature)?;
        tx.execute(
            "UPDATE engineering_checkpoints SET phase='claimed' WHERE job_id=?",
            [job],
        )?;
        tx.execute(
            "UPDATE turns SET status='running' WHERE conversation_id=? AND request_id=?",
            params![conversation, request],
        )?;
        tx.commit()?;
        Ok((signature, checkpoint, created))
    }

    fn restore_resume_claim(db: &Connection, job: &str) -> Result<()> {
        let restored = db.execute(
            "UPDATE turns SET status='interrupted' WHERE status='running'
             AND (conversation_id,request_id) IN (
                SELECT conversation_id,request_id FROM engineering_checkpoints WHERE job_id=? AND phase='claimed'
             )",
            [job],
        )?;
        if restored != 1 {
            return Err("engineering resume claim is no longer active".into());
        }
        db.execute(
            "UPDATE engineering_checkpoints SET phase='pending' WHERE job_id=?",
            [job],
        )?;
        Ok(())
    }

    pub fn rollback_resume(&mut self, job: &str) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        Self::restore_resume_claim(&tx, job)?;
        tx.commit()?;
        Ok(())
    }

    pub fn begin_resume_execution(&self, job: &str) -> Result<()> {
        if self.db.execute(
            "UPDATE engineering_checkpoints SET phase='verifying' WHERE job_id=? AND phase='claimed'
             AND EXISTS(SELECT 1 FROM turns WHERE turns.conversation_id=engineering_checkpoints.conversation_id
                 AND turns.request_id=engineering_checkpoints.request_id AND turns.status='running')",
            [job],
        )? != 1 {
            return Err("engineering resume claim is no longer active".into());
        }
        Ok(())
    }

    pub fn retire_job(&mut self, id: &str) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        for sql in [
            "DELETE FROM engineering_checkpoints WHERE job_id=?1 OR (request_id=?1 AND conversation_id IN (?1,'job_'||?1))",
            "DELETE FROM deliveries WHERE job_id=?1 OR (request_id=?1 AND conversation_id IN (?1,'job_'||?1))",
        ] {
            tx.execute(sql, [id])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn download(&self, job_id: &str) -> Result<Option<Vec<u8>>> {
        use sha2::{Digest, Sha256};
        identity(&json!(job_id))?;
        let item: Option<(Vec<u8>,String,String,bool,String)> = self.db.query_row(
            "SELECT d.archive,d.archive_sha256,d.source_sha256,d.multi_file,t.result FROM deliveries d JOIN turns t ON t.conversation_id=d.conversation_id AND t.request_id=d.request_id WHERE d.job_id=? AND t.status IN ('succeeded','completed_with_failures')",
            [job_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))
        ).optional()?;
        let Some((archive, archive_sha, source_sha, multi, result)) = item else {
            return Ok(None);
        };
        if format!("{:x}", Sha256::digest(&archive)) != archive_sha {
            return Err("delivery archive digest mismatch".into());
        }
        let verified = rust_runtime::delivery::verify(&archive, &source_sha, multi)
            .map_err(|error| format!("delivery verification failed: {error}"))?;
        let result: Value = serde_json::from_str(&result)?;
        if !result["execution_evidence"].is_null()
            && result["execution_evidence"] != verified["execution_evidence"]
        {
            return Err("delivery evidence differs from the recorded result".into());
        }
        Ok(Some(archive))
    }

    pub fn listing(&self) -> Result<Value> {
        let mut stmt = self.db.prepare(
            "SELECT t.conversation_id,count(*),max(max(t.created),coalesce(m.updated,0)) AS updated,
             coalesce(m.title,(SELECT substr(json_extract(signature,'$.prompt'),1,32)
                 FROM turns AS first WHERE first.conversation_id=t.conversation_id ORDER BY rowid LIMIT 1),'')
             FROM turns t LEFT JOIN imported_conversations m ON m.id=t.conversation_id
             GROUP BY t.conversation_id ORDER BY updated DESC,t.conversation_id LIMIT 100",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(
                    json!({"id":row.get::<_,String>(0)?,"turns":row.get::<_,i64>(1)?,
                    "updated":row.get::<_,f64>(2)?,"title":row.get::<_,String>(3)?}),
                )
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"conversations":rows}))
    }

    pub fn prior_messages(&self, conversation: &str, request: &str) -> Result<Vec<Value>> {
        let mut statement = self.db.prepare("SELECT signature,result,status FROM turns WHERE conversation_id=? AND rowid < (SELECT rowid FROM turns WHERE conversation_id=? AND request_id=?) ORDER BY rowid DESC LIMIT 8")?;
        let rows = statement
            .query_map(params![conversation, conversation, request], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut messages = Vec::new();
        for (signature, result, status) in rows.into_iter().rev() {
            if status != "succeeded" {
                continue;
            }
            let signature: Value = serde_json::from_str(&signature)?;
            let result: Value =
                serde_json::from_str(&result.ok_or("missing conversation result")?)?;
            messages.push(json!({"role":"user","content":signature["prompt"]}));
            messages.push(json!({"role":"assistant","content":result["answer"]}));
        }
        Ok(messages)
    }

    pub fn read(&self, conversation: &str) -> Result<Option<Value>> {
        identity(&json!(conversation))?;
        let mut statement = self.db.prepare("SELECT signature,status,result,created FROM turns WHERE conversation_id=? ORDER BY rowid")?;
        let rows = statement
            .query_map([conversation], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, f64>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if rows.is_empty() {
            return Ok(None);
        }
        let mut turns = Vec::new();
        let mut updated = 0.0;
        for (signature, status, result, created) in rows {
            let mut turn: Value = serde_json::from_str(&signature)?;
            if status != "running"
                && let Some(result) = result
            {
                let result: Value = serde_json::from_str(&result)?;
                if let Some(fields) = result.as_object() {
                    turn.as_object_mut()
                        .ok_or("invalid turn")?
                        .extend(fields.clone());
                }
            }
            turn["status"] = json!(status);
            turn["created"] = json!(created);
            if let Some(fields) = turn.as_object_mut() {
                fields.remove("_python_imported");
            }
            updated = created;
            turns.push(turn);
        }
        let title: String = turns[0]["prompt"]
            .as_str()
            .unwrap_or("")
            .chars()
            .take(32)
            .collect();
        let metadata: Option<(String, f64)> = self
            .db
            .query_row(
                "SELECT title,updated FROM imported_conversations WHERE id=?",
                [conversation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let (title, updated) = metadata.map_or((title, updated), |(title, imported)| {
            (title, updated.max(imported))
        });
        Ok(Some(
            json!({"id":conversation,"title":title,"updated":updated,"turns":turns}),
        ))
    }
}

fn canonical_intent(mut value: Value) -> Value {
    if let Some(fields) = value.as_object_mut() {
        fields.remove("stream");
        if fields.get("segmented_verification") == Some(&Value::Bool(false)) {
            fields.remove("segmented_verification");
        }
        for (name, default) in [
            ("mode", json!("auto")),
            ("project", json!("pricing")),
            ("attachments", json!([])),
            ("model_budget", Value::Null),
            ("use_knowledge", json!(true)),
            ("use_memory", json!(true)),
            ("deterministic_stub", json!(false)),
            ("allow_repair_round_2", json!(true)),
            ("include_audit_branch", json!(false)),
            ("simulate_audit_failure", json!(false)),
            ("interrupt_verification", json!(false)),
        ] {
            fields.entry(name).or_insert(default);
        }
    }
    value
}

fn same_imported_intent(saved: &str, signature: &str, result: Option<&str>) -> Result<bool> {
    let saved: Value = serde_json::from_str(saved)?;
    if saved["_python_imported"] != true {
        return Ok(false);
    }
    let request: Value = serde_json::from_str(signature)?;
    let prior: Value = result
        .map(serde_json::from_str)
        .transpose()?
        .unwrap_or_default();
    Ok(request["segmented_verification"] != true
        && saved["prompt"] == request["prompt"]
        && saved["mode"] == request["mode"]
        && saved["project"] == request["project"].as_str().unwrap_or("pricing")
        && saved["attachments"]
            == request
                .get("attachments")
                .cloned()
                .unwrap_or_else(|| json!([]))
        && saved["use_knowledge"] == request["use_knowledge"].as_bool().unwrap_or(true)
        && (request["model_budget"].is_null() || request["model_budget"] == prior["model_budget"]))
}

fn identity(value: &Value) -> Result<&str> {
    let value = value
        .as_str()
        .ok_or("conversation_id and request_id are required")?;
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        return Err("invalid conversation identity".into());
    }
    Ok(value)
}
