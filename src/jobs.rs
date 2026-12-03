use rusqlite::{Connection, OptionalExtension, params};
use rust_runtime::Result;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;

pub struct Jobs(Connection);
const JOB_HISTORY_LIMIT: u32 = 20;

pub enum Admission {
    Accepted(String),
    Full,
    Conflict,
    Retired,
}

struct AdmissionLoad {
    queued: usize,
    engineering: usize,
    offline: usize,
    exclusive: usize,
}

impl AdmissionLoad {
    fn read(db: &Connection) -> Result<Self> {
        Ok(db.query_row(
            "SELECT COUNT(*) FILTER (WHERE j.status='queued'),
                    COUNT(*) FILTER (WHERE j.status='running' AND q.job_id IS NOT NULL),
                    COUNT(*) FILTER (WHERE j.status='running' AND j.preset IN ('document','resources')),
                    COUNT(*) FILTER (WHERE j.status='running' AND q.job_id IS NULL AND j.preset NOT IN ('document','resources'))
             FROM jobs j LEFT JOIN engineering_queue q ON q.job_id=j.id
             WHERE j.retiring=0 AND j.status IN ('queued','running')",
            [], |r| Ok(Self {queued:r.get(0)?, engineering:r.get(1)?, offline:r.get(2)?, exclusive:r.get(3)?}))?)
    }
}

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
            CREATE INDEX IF NOT EXISTS job_events_by_job ON job_events(job_id,sequence);
            CREATE TABLE IF NOT EXISTS engineering_queue(
                job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE, input TEXT);
            CREATE TABLE IF NOT EXISTS engineering_request_keys(
                request_key TEXT PRIMARY KEY, signature TEXT NOT NULL, job_id TEXT NOT NULL);",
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
        let id = new_id()?;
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
        let tx = self.0.unchecked_transaction()?;
        Self::insert(&tx, id, preset, policy, deadline, created, "running")?;
        Self::mark_excess(&tx)?;
        tx.commit()?;
        Ok(())
    }

    fn insert(
        db: &Connection,
        id: &str,
        preset: &str,
        policy: &str,
        deadline: Option<u64>,
        created: f64,
        state: &str,
    ) -> Result<()> {
        let mut detail = json!({"states":{},"attempts":{},"events":[]});
        if let Some(deadline) = deadline {
            detail["deadline_ms"] = json!(deadline);
            if preset == "engineering" {
                detail["deadline_at"] = json!(created + deadline as f64 / 1000.0);
            }
        }
        db.execute(
            "INSERT INTO jobs(id,preset,policy,status,created,detail) VALUES(?,?,?,?,?,?)",
            params![id, preset, policy, state, created, detail.to_string()],
        )?;
        db.execute(
            "INSERT INTO job_events(job_id,payload) VALUES(?,?)",
            params![
                id,
                json!({"kind":"job","state":state,"time":created}).to_string()
            ],
        )?;
        Ok(())
    }

    pub fn previous_engineering(&self, input: &Value, key: &str) -> Result<Option<Admission>> {
        let signature = format!("{:x}", Sha256::digest(serde_json::to_vec(input)?));
        Self::lookup_key(&self.0, key, &signature)
    }

    fn lookup_key(db: &Connection, key: &str, signature: &str) -> Result<Option<Admission>> {
        let previous: Option<(String,String,bool)> = db.query_row(
            "SELECT k.signature,k.job_id,EXISTS(SELECT 1 FROM jobs j WHERE j.id=k.job_id AND retiring=0)
             FROM engineering_request_keys k WHERE request_key=?",
            [key], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        Ok(previous.map(|(stored, id, live)| {
            if stored != signature {
                Admission::Conflict
            } else if live {
                Admission::Accepted(id)
            } else {
                Admission::Retired
            }
        }))
    }

    // ChatStore already holds an exclusive filesystem lock on persistent runtime state.
    // The runtime also serializes job state changes through its Jobs mutex.
    pub fn admit_engineering(
        &self,
        input: &Value,
        key: Option<&str>,
        slots: usize,
        waiting: usize,
    ) -> Result<Admission> {
        let body = serde_json::to_string(input)?;
        let signature = format!("{:x}", Sha256::digest(body.as_bytes()));
        let tx = self.0.unchecked_transaction()?;
        if let Some(key) = key
            && let Some(previous) = Self::lookup_key(&tx, key, &signature)?
        {
            return Ok(previous);
        }
        let load = AdmissionLoad::read(&tx)?;
        let available = if load.exclusive > 0 {
            0
        } else {
            slots.saturating_sub(load.engineering)
        };
        if load.queued >= waiting + available {
            return Ok(Admission::Full);
        }
        let id = new_id()?;
        let deadline = input["deadline_ms"].as_u64();
        let policy = if deadline.is_some() {
            "critical_path"
        } else {
            "native_drf"
        };
        Self::insert(&tx, &id, "engineering", policy, deadline, now(), "queued")?;
        let reason = if load.exclusive > 0 {
            "exclusive_console_job"
        } else if available == 0 {
            "engineering_slots_busy"
        } else if load.queued > 0 {
            "fifo_predecessor"
        } else {
            "slot_available"
        };
        tx.execute("UPDATE jobs SET detail=json_set(detail,'$.admission_reason',?,'$.fifo_position_at_admission',?) WHERE id=?",params![reason,load.queued+1,id])?;
        tx.execute(
            "INSERT INTO engineering_queue(job_id,input) VALUES(?,?)",
            params![id, body],
        )?;
        if let Some(key) = key {
            tx.execute(
                "INSERT INTO engineering_request_keys(request_key,signature,job_id) VALUES(?,?,?)",
                params![key, signature, id],
            )?;
        }
        Self::mark_excess(&tx)?;
        tx.commit()?;
        Ok(Admission::Accepted(id))
    }

    pub fn claim_engineering(&self, slots: usize) -> Result<Option<(String, Value)>> {
        let tx = self.0.unchecked_transaction()?;
        let load = AdmissionLoad::read(&tx)?;
        if load.exclusive > 0 || load.engineering >= slots {
            return Ok(None);
        }
        let next: Option<(String,String,f64)> = tx.query_row(
            "SELECT j.id,q.input,j.created FROM engineering_queue q JOIN jobs j ON j.id=q.job_id
             WHERE j.status='queued' AND j.retiring=0 ORDER BY q.rowid LIMIT 1",
            [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((id, body, created)) = next else {
            return Ok(None);
        };
        let input = serde_json::from_str(&body)?;
        let started = now();
        let queue_ms = ((started - created) * 1000.0).max(0.0);
        tx.execute("UPDATE jobs SET status='running', detail=json_set(detail,'$.started',?,'$.admission_queue_ms',?) WHERE id=?", params![started,queue_ms,id])?;
        tx.execute(
            "UPDATE engineering_queue SET input=NULL WHERE job_id=?",
            [&id],
        )?;
        tx.execute("INSERT INTO job_events(job_id,payload) VALUES(?,?)", params![id,json!({"kind":"job","state":"running","time":started,"admission_queue_ms":queue_ms}).to_string()])?;
        tx.commit()?;
        Ok(Some((id, input)))
    }

    // Only the two offline presets are safe to overlap with engineering.
    // Both run under the same resource-bounded SharedDispatch, with at most
    // two active offline jobs, in addition to the engineering admission slots.
    pub fn can_start_console(&self, concurrent: bool) -> Result<bool> {
        let load = AdmissionLoad::read(&self.0)?;
        Ok(load.exclusive == 0
            && if concurrent {
                load.offline < 2
            } else {
                load.offline == 0 && load.queued == 0 && load.engineering == 0
            })
    }

    fn deadline_epoch(&self, id: &str) -> Result<Option<f64>> {
        Ok(self.0.query_row(
            "SELECT json_extract(detail,'$.deadline_at') FROM jobs WHERE id=? AND preset='engineering'",
            [id], |row| row.get(0)).optional()?.flatten())
    }

    pub fn scheduling_deadline(&self, id: &str) -> Result<Option<std::time::Instant>> {
        use std::time::{Duration, Instant};
        let Some(target) = self.deadline_epoch(id)? else {
            return Ok(None);
        };
        // Reconstruct from the durable arrival wall clock after a daemon restart.
        // Once dispatched the scheduler compares only monotonic timestamps.
        let current = Instant::now();
        let remaining = target - now();
        let delta = Duration::try_from_secs_f64(remaining.abs())?;
        Ok(Some(
            if remaining >= 0.0 {
                current.checked_add(delta)
            } else {
                current.checked_sub(delta)
            }
            .unwrap_or(current),
        ))
    }

    pub fn unfinished_console_jobs(&self) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE retiring=0 AND status IN ('running','queued'))",
            [],
            |r| r.get(0),
        )?)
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
        // Engineering deadlines start at admission, including time spent in the FIFO.
        let deadline_met = match deadline_met {
            Some(met) => Some(met),
            None => self.deadline_epoch(id)?.map(|target| {
                status == "succeeded" && detail["finished"].as_f64().is_some_and(|t| t <= target)
            }),
        };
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
            "UPDATE jobs SET pinned=? WHERE id=? AND status NOT IN ('running','queued') AND retiring=0",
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
              SELECT id FROM jobs WHERE retiring=0 AND pinned=0 AND status NOT IN ('running','queued')
              ORDER BY created ASC,id DESC
              LIMIT MAX(0, (SELECT COUNT(*) FROM jobs WHERE retiring=0 AND pinned=0 AND status<>'queued') - ?1)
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

fn new_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    fn accepted(outcome: Admission) -> String {
        match outcome {
            Admission::Accepted(id) => id,
            _ => panic!("expected acceptance"),
        }
    }

    #[test]
    fn engineering_queue_survives_restart_without_replaying_started_work() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let input = json!({"preset":"engineering","project":"order_service"});
        let jobs = Jobs::open(Some(temp.path()))?;
        let first = accepted(jobs.admit_engineering(&input, Some("first"), 1, 1)?);
        let second = accepted(jobs.admit_engineering(&input, Some("second"), 1, 1)?);
        assert!(matches!(
            jobs.admit_engineering(&input, None, 1, 1)?,
            Admission::Full
        ));
        assert_eq!(
            jobs.claim_engineering(1)?,
            Some((first.clone(), input.clone()))
        );
        assert!(jobs.claim_engineering(1)?.is_none());
        assert_eq!(
            accepted(jobs.admit_engineering(&input, Some("second"), 1, 1)?),
            second
        );
        assert!(matches!(
            jobs.admit_engineering(&json!({}), Some("second"), 1, 1)?,
            Admission::Conflict
        ));
        drop(jobs);

        let jobs = Jobs::open(Some(temp.path()))?;
        assert_eq!(jobs.status(&first)?.as_deref(), Some("interrupted"));
        assert_eq!(jobs.status(&second)?.as_deref(), Some("queued"));
        assert_eq!(
            jobs.claim_engineering(1)?,
            Some((second.clone(), input.clone()))
        );
        jobs.finish(&second, json!({"status":"succeeded"}), None)?;
        assert!(!jobs.unfinished_console_jobs()?);
        let states: Vec<_> = jobs
            .events(&second, 0, -1)?
            .into_iter()
            .map(|e| e["state"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(states, ["queued", "running", "succeeded"]);
        assert_eq!(
            accepted(jobs.admit_engineering(&input, Some("second"), 1, 1)?),
            second
        );
        for _ in 0..JOB_HISTORY_LIMIT {
            let id = jobs.create("document", "fifo", None)?;
            jobs.finish(&id, json!({"status":"succeeded"}), None)?;
        }
        assert!(matches!(
            jobs.admit_engineering(&input, Some("second"), 1, 1)?,
            Admission::Retired
        ));
        Ok(())
    }

    #[test]
    fn queued_time_counts_against_the_same_deadline_used_by_dispatch() -> Result<()> {
        let jobs = Jobs::open(None)?;
        let started = jobs.create("kernel", "native_drf", None)?;
        let request = json!({"preset":"engineering","deadline_ms":50});
        let id = accepted(jobs.admit_engineering(&request, None, 1, 1)?);
        let job = jobs.detail(&id)?.unwrap();
        assert!(
            (job["deadline_at"].as_f64().unwrap() - job["created"].as_f64().unwrap() - 0.050).abs()
                < 0.00001
        );
        std::thread::sleep(std::time::Duration::from_millis(60));
        jobs.finish(&started, json!({"status":"succeeded"}), None)?;
        assert_eq!(jobs.claim_engineering(1)?.unwrap().0, id);
        assert!(jobs.scheduling_deadline(&id)?.unwrap() <= std::time::Instant::now());
        jobs.finish(&id, json!({"status":"succeeded"}), None)?;
        let job = jobs.detail(&id)?.unwrap();
        assert_eq!(job["deadline_met"], false);
        assert!(job["admission_queue_ms"].as_f64().unwrap() >= 50.0);
        Ok(())
    }

    #[test]
    fn offline_jobs_share_dispatch_without_taking_engineering_admission_slots() -> Result<()> {
        let jobs = Jobs::open(None)?;
        let request = json!({"preset":"engineering"});
        let first = accepted(jobs.admit_engineering(&request, None, 1, 1)?);
        assert!(jobs.claim_engineering(1)?.is_some());
        assert!(jobs.can_start_console(true)?);
        assert!(!jobs.can_start_console(false)?);
        jobs.create("document", "critical_path", None)?;
        assert!(jobs.can_start_console(true)?);
        jobs.create("resources", "critical_path", None)?;
        assert!(!jobs.can_start_console(true)?);
        let next = accepted(jobs.admit_engineering(&request, None, 1, 1)?);
        assert_eq!(
            jobs.detail(&next)?.unwrap()["admission_reason"],
            "engineering_slots_busy"
        );
        jobs.finish(&first, json!({"status":"succeeded"}), None)?;
        assert_eq!(jobs.claim_engineering(1)?.unwrap().0, next);
        Ok(())
    }

    #[test]
    fn exclusive_work_and_slot_limit_apply_before_dispatch() -> Result<()> {
        let jobs = Jobs::open(None)?;
        let busy = jobs.create("kernel", "native_drf", None)?;
        let request = json!({"preset":"engineering"});
        let first = accepted(jobs.admit_engineering(&request, None, 2, 1)?);
        assert!(matches!(
            jobs.admit_engineering(&request, None, 2, 1)?,
            Admission::Full
        ));
        assert!(jobs.claim_engineering(2)?.is_none());
        jobs.finish(&busy, json!({"status":"succeeded"}), None)?;
        let second = accepted(jobs.admit_engineering(&request, None, 2, 1)?);
        assert_eq!(jobs.claim_engineering(2)?.unwrap().0, first);
        assert_eq!(jobs.claim_engineering(2)?.unwrap().0, second);
        let waiting = accepted(jobs.admit_engineering(&request, None, 2, 1)?);
        assert!(jobs.claim_engineering(2)?.is_none());
        assert!(matches!(
            jobs.admit_engineering(&request, None, 2, 1)?,
            Admission::Full
        ));
        jobs.finish(&first, json!({"status":"failed"}), None)?;
        assert_eq!(jobs.claim_engineering(2)?.unwrap().0, waiting);
        Ok(())
    }
}
