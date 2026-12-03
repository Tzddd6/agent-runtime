use rusqlite::{Connection, OptionalExtension, params};
use rust_runtime::Result;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;

pub struct Jobs(Connection);
const JOB_HISTORY_LIMIT: u32 = 20;

pub struct RetiringJob {
    pub id: String,
    pub agents: Vec<String>,
}

impl Jobs {
    pub fn open(state: Option<&Path>) -> Result<Self> {
        let db = if let Some(path) = state {
            std::fs::create_dir_all(path)?;
            Connection::open(path.join("jobs.sqlite3"))?
        } else {
            Connection::open_in_memory()?
        };
        db.execute_batch(
            "PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS jobs(
            id TEXT PRIMARY KEY, preset TEXT NOT NULL, policy TEXT NOT NULL,
            status TEXT NOT NULL, created REAL NOT NULL, pinned INTEGER NOT NULL DEFAULT 0,
            detail TEXT NOT NULL, retiring INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS job_events(
            sequence INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL REFERENCES jobs(id)
            ON DELETE CASCADE, payload TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS job_events_by_job ON job_events(job_id,sequence);",
        )?;
        let retiring: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name='retiring')",
            [],
            |row| row.get(0),
        )?;
        if !retiring {
            db.execute(
                "ALTER TABLE jobs ADD COLUMN retiring INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        db.execute_batch(
            "BEGIN IMMEDIATE;
            INSERT INTO job_events(job_id,payload)
                SELECT id,json_object('kind','job','state','interrupted','time',CAST(strftime('%s','now') AS REAL))
                FROM jobs WHERE status='running' AND retiring=0;
            UPDATE jobs SET status='interrupted',detail=json_patch(detail,
                json_object('error','运行在中断时的结果未确认，请核对后处理。',
                'recovery_available',json('false'))) WHERE status='running' AND retiring=0;
            COMMIT;",
        )?;
        Ok(Self(db))
    }

    pub fn create(&self, preset: &str, policy: &str, deadline: Option<u64>) -> Result<String> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes)?;
        let id: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        self.create_with_id(&id, preset, policy, deadline, now())?;
        Ok(id)
    }

    pub fn create_with_id(
        &self,
        id: &str,
        preset: &str,
        policy: &str,
        deadline: Option<u64>,
        created: f64,
    ) -> Result<()> {
        let mut detail = json!({"states":{},"attempts":{},"events":[]});
        if let Some(deadline) = deadline {
            detail["deadline_ms"] = json!(deadline);
        }
        let transaction = self.0.unchecked_transaction()?;
        transaction.execute(
            "INSERT INTO jobs(id,preset,policy,status,created,detail) VALUES(?,?,?,'running',?,?)",
            params![id, preset, policy, created, detail.to_string()],
        )?;
        transaction.execute(
            "INSERT INTO job_events(job_id,payload) VALUES(?,?)",
            params![
                id,
                json!({"kind":"job","state":"running","time":created}).to_string()
            ],
        )?;
        Self::mark_excess(&transaction)?;
        transaction.commit()?;
        Ok(())
    }

    pub fn list(&self) -> Result<Value> {
        let mut query = self
            .0
            .prepare("SELECT id,preset,policy,status,pinned FROM jobs WHERE retiring=0 ORDER BY created DESC,id")?;
        let rows = query.query_map([], |r| Ok(json!({"id":r.get::<_,String>(0)?,"preset":r.get::<_,String>(1)?,
            "policy":r.get::<_,String>(2)?,"status":r.get::<_,String>(3)?,"pinned":r.get::<_,bool>(4)?})))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!(rows))
    }

    pub fn detail(&self, id: &str) -> Result<Option<Value>> {
        let Some((preset, policy, status, created, pinned, raw)) = self
            .0
            .query_row(
                "SELECT preset,policy,status,created,pinned,detail FROM jobs WHERE id=? AND retiring=0",
                [id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, f64>(3)?,
                        r.get::<_, bool>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                },
            )
            .optional()?
        else {
            return Ok(None);
        };
        let mut value: Value = serde_json::from_str(&raw)?;
        value["id"] = json!(id);
        value["preset"] = json!(preset);
        value["policy"] = json!(policy);
        value["status"] = json!(status);
        value["created"] = json!(created);
        value["pinned"] = json!(pinned);
        let events = self.events(id, 0, -1)?;
        let mut graph = Vec::<Value>::new();
        let mut indexes = std::collections::HashMap::new();
        for event in events.iter().filter(|event| event["kind"] == "task") {
            if let Some(name) = event["task_id"].as_str() {
                value["states"][name] = event["state"].clone();
                if event["attempt"].is_u64() {
                    value["attempts"][name] = event["attempt"].clone();
                }
                if event["context_ref"].is_string() {
                    value["context_refs"][name] = event["context_ref"].clone();
                }
                let index = *indexes.entry(name).or_insert_with(|| {
                    let index = graph.len();
                    graph.push(json!({"id":name,"depends_on":[],"attempts":0}));
                    index
                });
                graph[index]["state"] = event["state"].clone();
                for (source, target) in [
                    ("agent", "agent"),
                    ("depends_on", "depends_on"),
                    ("attempt", "attempts"),
                ] {
                    if let Some(field) = event.get(source) {
                        graph[index][target] = field.clone();
                    }
                }
            }
        }
        if !graph.is_empty() {
            value["workflow_id"] = json!(id);
            value["graph"] = json!(graph);
        }
        if !events.is_empty() {
            value["events"] = json!(events);
        }
        Ok(Some(value))
    }

    pub fn status(&self, id: &str) -> Result<Option<String>> {
        Ok(self
            .0
            .query_row(
                "SELECT status FROM jobs WHERE id=? AND retiring=0",
                [id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn has_running(&self) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE status='running' AND retiring=0)",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn record(&self, id: &str, mut payload: Value) -> Result<()> {
        payload["time"] = json!(now());
        self.0.execute(
            "INSERT INTO job_events(job_id,payload) SELECT id,? FROM jobs WHERE id=? AND status='running' AND retiring=0",
            params![payload.to_string(), id],
        )?;
        Ok(())
    }

    pub fn mark_resuming(&self, id: &str) -> Result<()> {
        let transaction = self.0.unchecked_transaction()?;
        if transaction.execute("UPDATE jobs SET status='running',detail=json_set(json_remove(detail,'$.finished','$.resume_url','$.error'),'$.recovery_available',json('false')) WHERE id=? AND status='interrupted' AND retiring=0", [id])? != 1 {
            return Err("console job is not interrupted".into());
        }
        transaction.execute(
            "INSERT INTO job_events(job_id,payload) VALUES(?,?)",
            params![
                id,
                json!({"kind":"job","state":"running","resumed":true,"time":now()}).to_string()
            ],
        )?;
        transaction.commit()?;
        Ok(())
    }

    pub fn events(&self, id: &str, after: i64, limit: i64) -> Result<Vec<Value>> {
        let mut statement = self.0.prepare(
            "SELECT sequence,payload FROM job_events WHERE job_id=? AND sequence>? ORDER BY sequence LIMIT ?",
        )?;
        let rows = statement.query_map(params![id, after, limit], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        rows.map(|row| {
            let (sequence, payload) = row?;
            let mut payload: Value = serde_json::from_str(&payload)?;
            payload["sequence"] = json!(sequence);
            Ok(payload)
        })
        .collect()
    }

    pub fn finish(&self, id: &str, mut detail: Value, deadline_met: Option<bool>) -> Result<()> {
        self.finish_from(id, &mut detail, deadline_met, "running")
    }

    pub fn interrupted(&self) -> Result<Vec<(String, String, bool)>> {
        let mut statement = self.0.prepare(
            "SELECT id,preset,json_extract(detail,'$.finished') IS NULL
             FROM jobs WHERE status='interrupted' AND retiring=0",
        )?;
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn reconcile(&self, id: &str, mut detail: Value) -> Result<()> {
        if detail.get("error").is_none() {
            detail["error"] = Value::Null;
        }
        self.finish_from(id, &mut detail, None, "interrupted")
    }

    fn finish_from(
        &self,
        id: &str,
        detail: &mut Value,
        deadline_met: Option<bool>,
        expected: &str,
    ) -> Result<()> {
        let status = detail["status"].as_str().unwrap_or("failed").to_owned();
        detail["finished"] = json!(now());
        let recoverable = status == "interrupted" && detail["resume_url"].is_string();
        detail["recovery_available"] = json!(recoverable);
        if !recoverable {
            detail["resume_url"] = Value::Null;
        }
        if let Some(deadline_met) = deadline_met {
            detail["deadline_met"] = json!(deadline_met);
        }
        let transaction = self.0.unchecked_transaction()?;
        let changed = transaction.execute(
            "UPDATE jobs SET status=?,detail=json_patch(detail,?) WHERE id=? AND status=? AND retiring=0",
            params![status, detail.to_string(), id, expected],
        )?;
        if changed != 1 {
            return Err("job is no longer running".into());
        }
        let observed_tasks: bool = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM job_events WHERE job_id=? AND json_extract(payload,'$.kind')='task')",
            [id], |row| row.get(0),
        )?;
        if !observed_tasks {
            for event in detail["events"].as_array().into_iter().flatten() {
                transaction.execute(
                    "INSERT INTO job_events(job_id,payload) VALUES(?,?)",
                    params![id, event.to_string()],
                )?;
            }
        }
        transaction.execute(
            "INSERT INTO job_events(job_id,payload)
             SELECT ?1,?2 WHERE ?3 IS NOT (
                 SELECT json_extract(payload,'$.state') FROM job_events
                 WHERE job_id=?1 AND json_extract(payload,'$.kind')='job' ORDER BY sequence DESC LIMIT 1
             )",
            params![
                id,
                json!({"kind":"job","state":status,"time":detail["finished"]}).to_string(),
                status
            ],
        )?;
        if expected == "running" {
            Self::mark_excess(&transaction)?;
        }
        transaction.commit()?;
        Ok(())
    }

    pub fn pin(&self, id: &str, pinned: bool) -> Result<()> {
        let transaction = self.0.unchecked_transaction()?;
        if transaction.execute(
            "UPDATE jobs SET pinned=? WHERE id=? AND status<>'running' AND retiring=0",
            params![pinned, id],
        )? != 1
        {
            return Err("job retention was not updated".into());
        }
        Self::mark_excess(&transaction)?;
        transaction.commit()?;
        Ok(())
    }

    pub fn reconcile_retention(&self) -> Result<()> {
        Self::mark_excess(&self.0)
    }

    fn mark_excess(db: &Connection) -> Result<()> {
        db.execute(
            "UPDATE jobs SET retiring=1 WHERE id IN (
              SELECT id FROM jobs WHERE retiring=0 AND pinned=0 AND status<>'running'
              ORDER BY created ASC,id DESC
              LIMIT MAX(0, (SELECT COUNT(*) FROM jobs WHERE retiring=0 AND pinned=0) - ?1)
            )",
            [JOB_HISTORY_LIMIT],
        )?;
        Ok(())
    }

    pub fn retiring(&self) -> Result<Vec<RetiringJob>> {
        let mut statement = self
            .0
            .prepare("SELECT id,preset,detail FROM jobs WHERE retiring=1 ORDER BY created,id")?;
        let jobs = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut event_agents = self.0.prepare(
            "SELECT DISTINCT json_extract(payload,'$.agent') FROM job_events WHERE job_id=?
             AND json_type(payload,'$.agent')='text'",
        )?;
        jobs.map(|job| {
            let (id, preset, detail) = job?;
            let detail: Value = serde_json::from_str(&detail)?;
            let engineering = (preset == "engineering" && id.len() == 32)
                .then(|| format!("{:x}", Sha256::digest(format!("{id}\0{id}"))));
            let owned_by_job = |agent: &str| {
                [Some(id.as_str()), engineering.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|prefix| {
                        agent
                            .strip_prefix(prefix)
                            .is_some_and(|suffix| suffix.starts_with('-'))
                    })
            };
            let mut agents = detail["owned_agents"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .chain(
                    detail["graph"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|node| node["agent"].as_str()),
                )
                .filter(|name| owned_by_job(name))
                .map(str::to_owned)
                .collect::<std::collections::BTreeSet<_>>();
            for agent in event_agents.query_map([&id], |row| row.get::<_, String>(0))? {
                let agent = agent?;
                if owned_by_job(&agent) {
                    agents.insert(agent);
                }
            }
            Ok(RetiringJob {
                id,
                agents: agents.into_iter().collect(),
            })
        })
        .collect()
    }

    pub fn is_retiring(&self, id: &str) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE retiring=1 AND (id=?1 OR json_extract(detail,'$.engineering_job_id')=?1))",
            [id], |row| row.get(0),
        )?)
    }

    pub fn engineering_owner(&self, alias: &str) -> Result<Option<String>> {
        Ok(self.0.query_row(
            "SELECT id FROM jobs WHERE retiring=0 AND json_extract(detail,'$.engineering_job_id')=?",
            [alias], |row| row.get(0),
        ).optional()?)
    }

    pub fn remove_retired(&self, id: &str) -> Result<()> {
        self.0
            .execute("DELETE FROM jobs WHERE id=? AND retiring=1", [id])?;
        Ok(())
    }
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
