use crate::context::{workflow_holder, workflow_identities};
use crate::{ContextStore, Node, NodeReport, Result, State, Workflow};
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashSet};
use std::fs::{File, OpenOptions};
use std::path::Path;

const READ_REPORTS: &str =
    "SELECT ordinal, report FROM workflow_nodes WHERE workflow_id=? ORDER BY ordinal";
const READ_EVENTS: &str =
    "SELECT sequence, event FROM workflow_events WHERE workflow_id=? ORDER BY sequence";

pub struct Store {
    db: Connection,
    _lock: File,
    pub(crate) directory: std::path::PathBuf,
}

pub(crate) struct SavedWorkflow {
    pub expanded_plan: Option<Workflow>,
    pub reports: Vec<NodeReport>,
    pub events: Vec<Value>,
    pub legacy: bool,
}

impl Store {
    fn has_column(db: &Connection, column: &str) -> rusqlite::Result<bool> {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('workflows') WHERE name=?)",
            [column],
            |row| row.get(0),
        )
    }

    fn read_items<T: DeserializeOwned>(db: &Connection, id: &str, sql: &str) -> Result<Vec<T>> {
        let mut query = db.prepare(sql)?;
        let mut rows = query.query([id])?;
        let mut items = Vec::new();
        while let Some(row) = rows.next()? {
            if row.get::<_, usize>(0)? != items.len() {
                return Err(format!("checkpoint for {id} has a missing entry").into());
            }
            items.push(serde_json::from_str(&row.get::<_, String>(1)?)?);
        }
        Ok(items)
    }

    pub fn read_snapshot(directory: &Path, id: &str) -> Result<Option<Value>> {
        let db = Connection::open_with_flags(
            directory.join("workflows.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let tx = db.unchecked_transaction()?;
        let events = if Self::has_column(&tx, "events")? {
            "events"
        } else {
            "'[]'"
        };
        let incremental = if Self::has_column(&tx, "incremental")? {
            "incremental"
        } else {
            "0"
        };
        let query = format!("SELECT nodes, {events}, {incremental} FROM workflows WHERE id = ?");
        let row = tx
            .query_row(&query, [id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })
            .optional()?;
        let snapshot = match row {
            Some((_, _, true)) => Some(json!({
                "nodes": Self::read_items::<Value>(&tx, id, READ_REPORTS)?,
                "events": Self::read_items::<Value>(&tx, id, READ_EVENTS)?,
            })),
            Some((nodes, events, false)) => Some(json!({
                "nodes": serde_json::from_str::<Value>(&nodes)?,
                "events": serde_json::from_str::<Value>(&events)?,
            })),
            None => None,
        };
        tx.commit()?;
        Ok(snapshot)
    }

    pub fn purge(&self, id: &str) -> Result<()> {
        self.db
            .execute("DELETE FROM workflows WHERE id = ?", [id])?;
        Ok(())
    }

    pub fn purge_local_workflow(&self, id: &str) -> Result<()> {
        let kind = self
            .db
            .query_row(
                "SELECT sdk_policy IS NOT NULL FROM workflows WHERE id=?",
                [id],
                |row| row.get::<_, bool>(0),
            )
            .optional()?;
        if let Some(sdk_workflow) = kind
            && self.directory.join("contexts.sqlite3").is_file()
        {
            let mut contexts = ContextStore::open(&self.directory)?;
            let mut identities = self.workflow_identities(id)?;
            if sdk_workflow {
                identities.insert(format!("sdk:{}", workflow_holder(id)));
            }
            return contexts.purge_checkpoint(
                &self.directory.join("workflows.sqlite3"),
                id,
                &identities,
            );
        }
        self.purge(id)
    }

    pub fn release_workflow_contexts(
        &self,
        id: &str,
        contexts: &mut ContextStore,
    ) -> Result<usize> {
        contexts.release_identities(&self.workflow_identities(id)?)
    }

    fn workflow_identities(&self, id: &str) -> Result<BTreeSet<String>> {
        let mut identities = workflow_identities(id);
        // Older budgeted views used [workflow_id, node_id]. If the workflow
        // ID was "workflow", this can also be another workflow's holder.
        let aliases = self.legacy_budget_nodes("workflow")?;
        if id == "workflow" {
            for alias in aliases {
                let in_use: bool = self.db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM workflows WHERE id=?)",
                    [&alias],
                    |row| row.get(0),
                )?;
                if !in_use {
                    identities.insert(workflow_holder(&alias));
                }
            }
        } else {
            identities.extend(
                self.legacy_budget_nodes(id)?
                    .into_iter()
                    .map(|node| serde_json::json!([id, node]).to_string()),
            );
            if aliases.contains(id) {
                identities.remove(&workflow_holder(id));
            }
        }
        Ok(identities)
    }

    fn legacy_budget_nodes(&self, id: &str) -> Result<BTreeSet<String>> {
        let plan = self.db.query_row(
            "SELECT COALESCE(expanded_plan, plan) FROM workflows WHERE id=? AND context_lease_version=0",
            [id],
            |row| row.get::<_, String>(0),
        ).optional()?;
        let plan = plan
            .as_deref()
            .map(serde_json::from_str::<Workflow>)
            .transpose()?;
        Ok(plan
            .iter()
            .flat_map(|plan| &plan.nodes)
            .filter(|node| node.context_byte_budget.is_some())
            .flat_map(|node| std::iter::once(&node.id).chain(&node.depends_on))
            .cloned()
            .collect())
    }

    pub fn open(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        std::fs::create_dir_all(directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join("runtime.lock"))?;
        lock.try_lock()?;
        let db = Connection::open(directory.join("workflows.sqlite3"))?;
        db.execute_batch(
            "PRAGMA synchronous=FULL;
             PRAGMA foreign_keys=ON;
             CREATE TABLE IF NOT EXISTS workflows (
                 id TEXT PRIMARY KEY, plan TEXT NOT NULL, nodes TEXT NOT NULL, expanded_plan TEXT,
                 events TEXT NOT NULL DEFAULT '[]', sdk_policy TEXT,
                 context_lease_version INTEGER NOT NULL DEFAULT 0,
                 incremental INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS workflow_nodes (
                 workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
                 ordinal INTEGER NOT NULL, report TEXT NOT NULL,
                 PRIMARY KEY (workflow_id, ordinal)
             ) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS workflow_events (
                 workflow_id TEXT NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
                 sequence INTEGER NOT NULL, event TEXT NOT NULL,
                 PRIMARY KEY (workflow_id, sequence)
             ) WITHOUT ROWID;",
        )?;
        for (column, definition) in [
            ("expanded_plan", "TEXT"),
            ("events", "TEXT NOT NULL DEFAULT '[]'"),
            ("sdk_policy", "TEXT"),
            ("context_lease_version", "INTEGER NOT NULL DEFAULT 0"),
            ("incremental", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            if !Self::has_column(&db, column)? {
                db.execute(
                    &format!("ALTER TABLE workflows ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        Ok(Self {
            db,
            _lock: lock,
            directory: directory.to_owned(),
        })
    }

    pub(crate) fn restore(
        &self,
        plan: &Workflow,
        sdk_policy: Option<&str>,
    ) -> Result<SavedWorkflow> {
        let row = self
            .db
            .query_row(
                "SELECT plan, nodes, expanded_plan, events, sdk_policy, incremental FROM workflows WHERE id = ?",
                [&plan.id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, bool>(5)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| format!("no checkpoint for {}", plan.id))?;
        if row
            .4
            .as_deref()
            .is_some_and(|saved| Some(saved) != sdk_policy)
        {
            return Err(format!(
                "workflow {} differs from its saved dispatch policy",
                plan.id
            )
            .into());
        }
        let original: Workflow = serde_json::from_str(&row.0)?;
        if original != *plan {
            let mut previous_form = plan.clone();
            for node in &mut previous_form.nodes {
                node.operation = node.operation.pre_declarative_operation().clone();
            }
            if original != previous_form {
                return Err(format!("workflow {} differs from its saved plan", plan.id).into());
            }
        }
        let expanded_plan = row
            .2
            .as_deref()
            .map(serde_json::from_str::<Workflow>)
            .transpose()?
            .map(|mut expanded| {
                for node in &mut expanded.nodes {
                    if let Some(normalized) =
                        plan.nodes.iter().find(|original| original.id == node.id)
                        && node.operation == *normalized.operation.pre_declarative_operation()
                    {
                        node.operation = normalized.operation.clone();
                    }
                }
                expanded
            });
        let (reports, events) = if row.5 {
            (
                Self::read_items(&self.db, &plan.id, READ_REPORTS)?,
                Self::read_items(&self.db, &plan.id, READ_EVENTS)?,
            )
        } else {
            (serde_json::from_str(&row.1)?, serde_json::from_str(&row.3)?)
        };
        Ok(SavedWorkflow {
            expanded_plan,
            reports,
            events,
            legacy: !row.5,
        })
    }

    /// Adopt a Python snapshot after its original task signature has been checked by the local client.
    pub fn adopt_python_snapshot(&self, plan: &Workflow, snapshot: &Value) -> Result<()> {
        let contexts = ContextStore::open(&self.directory)?;
        self.adopt_python_snapshot_with_contexts(plan, snapshot, &contexts, None)
    }

    pub fn adopt_python_snapshot_with_contexts(
        &self,
        plan: &Workflow,
        snapshot: &Value,
        contexts: &ContextStore,
        sdk_policy: Option<&str>,
    ) -> Result<()> {
        if self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM workflows WHERE id=?)",
            [&plan.id],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let states = snapshot["states"]
            .as_object()
            .ok_or("invalid Python snapshot states")?;
        let events = snapshot["events"]
            .as_array()
            .ok_or("invalid Python snapshot events")?;
        let expanded = expand_python_plan(plan, snapshot, events, contexts)?;
        if snapshot["workflow_id"] != plan.id || states.len() != expanded.nodes.len() {
            return Err("Python snapshot task set differs from the supplied plan".into());
        }
        let mut reports = Vec::with_capacity(expanded.nodes.len());
        for node in &expanded.nodes {
            let id = node.id.as_str();
            let agent = node.agent.as_deref().unwrap_or(&plan.id);
            let state = match states.get(id).and_then(Value::as_str) {
                Some("waiting") => State::Waiting,
                Some("succeeded") => State::Succeeded,
                Some("failed") => State::Failed,
                Some("unschedulable") => State::Unschedulable,
                Some("isolated_skipped") => State::Blocked,
                Some("interrupted") => State::Interrupted,
                _ => return Err("Python snapshot contains an unconfirmed task".into()),
            };
            let recent = events
                .iter()
                .rev()
                .find(|event| event["task_id"] == id)
                .unwrap_or(&Value::Null);
            let attempts = recent["attempt"].as_u64().unwrap_or(0).try_into()?;
            let mut report = NodeReport {
                id: id.into(),
                state,
                attempts,
                result: None,
                error: None,
                queue_wait_ms: None,
                execution_ms: None,
                context_ref: None,
                input_refs: Default::default(),
                spawned: Vec::new(),
                interruption_receipt: None,
            };
            if state == State::Succeeded {
                let (value, reference) = verified_result(snapshot, recent, id, agent, contexts)?;
                report.result = Some(value.clone());
                report.context_ref = Some(reference.to_owned());
                report.spawned = spawned_ids(recent).map(str::to_owned).collect();
            } else if state == State::Interrupted {
                let receipt = &recent["worker"];
                if recent["state"] != "interrupted"
                    || recent["agent"] != agent
                    || !node
                        .operation
                        .options()
                        .is_some_and(|option| option.recover_after_interrupt)
                    || receipt["interrupted_before_start"] != true
                    || receipt["reclaimed"] != true
                    || receipt["returncode"].as_i64().is_none_or(|code| code == 0)
                {
                    return Err("Python snapshot has an unconfirmed interruption".into());
                }
                report.interruption_receipt = Some(receipt.clone());
            } else {
                report.error = recent["error"].as_str().map(str::to_owned);
            }
            reports.push(report);
        }
        self.create_checkpoint(
            plan,
            (expanded != *plan).then_some(&expanded),
            &reports,
            events,
            sdk_policy,
        )
    }

    pub(crate) fn create(
        &self,
        plan: &Workflow,
        reports: &[NodeReport],
        sdk_policy: Option<&str>,
    ) -> Result<()> {
        self.create_checkpoint(plan, None, reports, &[], sdk_policy)
    }

    fn create_checkpoint(
        &self,
        plan: &Workflow,
        expanded: Option<&Workflow>,
        reports: &[NodeReport],
        events: &[Value],
        sdk_policy: Option<&str>,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        let inserted = tx.execute(
            "INSERT INTO workflows (id, plan, nodes, expanded_plan, sdk_policy, context_lease_version, incremental)
             VALUES (?, ?, '[]', ?, ?, 1, 1) ON CONFLICT(id) DO NOTHING",
            params![
                plan.id,
                serde_json::to_string(plan)?,
                expanded.map(serde_json::to_string).transpose()?,
                sdk_policy,
            ],
        )?;
        if inserted != 1 {
            return Err(format!("workflow {} already exists; use --resume", plan.id).into());
        }
        Self::write_items(&tx, &plan.id, reports.iter().enumerate(), 0, events)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn convert_legacy(
        &self,
        id: &str,
        reports: &[NodeReport],
        events: &[Value],
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        let updated = tx.execute(
            "UPDATE workflows SET incremental=1, nodes='[]', events='[]' WHERE id=? AND incremental=0",
            [id],
        )?;
        if updated != 1 {
            return Err(format!("legacy checkpoint for {id} disappeared").into());
        }
        Self::write_items(&tx, id, reports.iter().enumerate(), 0, events)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn save(
        &self,
        id: &str,
        reports: &[NodeReport],
        dirty: &BTreeSet<usize>,
        expanded: Option<&Workflow>,
        first_event: usize,
        events: &[Value],
    ) -> Result<()> {
        if dirty.is_empty() && events.is_empty() && expanded.is_none() {
            return Ok(());
        }
        let tx = self.db.unchecked_transaction()?;
        if let Some(expanded) = expanded {
            tx.execute(
                "UPDATE workflows SET expanded_plan=? WHERE id=?",
                params![serde_json::to_string(expanded)?, id],
            )?;
        }
        Self::write_items(
            &tx,
            id,
            dirty.iter().map(|&index| (index, &reports[index])),
            first_event,
            events,
        )?;
        tx.commit()?;
        Ok(())
    }

    fn write_items<'a>(
        tx: &rusqlite::Transaction<'_>,
        id: &str,
        reports: impl Iterator<Item = (usize, &'a NodeReport)>,
        first_event: usize,
        events: &[Value],
    ) -> Result<()> {
        let mut upsert = tx.prepare_cached(
            "INSERT INTO workflow_nodes (workflow_id, ordinal, report) VALUES (?, ?, ?)
             ON CONFLICT(workflow_id, ordinal) DO UPDATE SET report=excluded.report",
        )?;
        for (index, report) in reports {
            upsert.execute(params![id, index, serde_json::to_string(report)?])?;
        }
        if !events.is_empty() {
            let mut insert = tx.prepare_cached(
                "INSERT INTO workflow_events (workflow_id, sequence, event) VALUES (?, ?, ?)",
            )?;
            for (offset, event) in events.iter().enumerate() {
                insert.execute(params![
                    id,
                    first_event + offset,
                    serde_json::to_string(event)?
                ])?;
            }
        }
        Ok(())
    }
}

fn verified_result<'a>(
    snapshot: &'a Value,
    event: &Value,
    id: &str,
    agent: &str,
    contexts: &ContextStore,
) -> Result<(&'a Value, &'a str)> {
    let value = snapshot["results"]
        .get(id)
        .ok_or("missing Python task result")?;
    let reference = snapshot["context_refs"][id]
        .as_str()
        .ok_or("missing Python result context")?;
    if event["state"] != "succeeded"
        || event["agent"] != agent
        || event["context_ref"] != reference
        || event["result_sha256"]
            .as_str()
            .is_some_and(|digest| Some(digest) != reference.strip_prefix("ctx_"))
        || contexts.get(reference, agent)? != *value
    {
        return Err("Python task result evidence differs from its context".into());
    }
    Ok((value, reference))
}

fn spawned_ids(event: &Value) -> impl Iterator<Item = &str> {
    event["spawned"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn has_unavailable_task_code(spec: &Value) -> bool {
    spec.get("handler")
        .is_some_and(|handler| !handler.is_null())
        || spec.get("operation").is_some()
        || spec["spawn_tasks"]
            .as_array()
            .is_some_and(|children| children.iter().any(has_unavailable_task_code))
}

fn expand_python_plan(
    plan: &Workflow,
    snapshot: &Value,
    events: &[Value],
    contexts: &ContextStore,
) -> Result<Workflow> {
    let mut expanded = plan.clone();
    let mut nonwaiting = HashSet::new();
    for event in events {
        let Some(parent) = event["task_id"].as_str() else {
            continue;
        };
        match event["state"].as_str() {
            Some("retrying" | "resumed") => {
                nonwaiting.remove(parent);
            }
            Some(
                "running" | "succeeded" | "failed" | "unschedulable" | "interrupted"
                | "isolated_skipped",
            ) => {
                nonwaiting.insert(parent);
            }
            _ => (),
        }
        if event["state"] != "succeeded" {
            continue;
        }
        let Some(spawned) = event["spawned"].as_array() else {
            continue;
        };
        let parent_node = expanded
            .nodes
            .iter()
            .find(|node| node.id == parent)
            .ok_or("unknown Python parent task")?;
        let specs = if let Some(specs) = snapshot["results"][parent]["spawn_tasks"].as_array() {
            // Python omits functions from the stored context and stringifies them in the checkpoint.
            if specs.iter().any(has_unavailable_task_code) {
                return Err("Python runtime-generated task callback cannot be recovered".into());
            }
            let agent = parent_node.agent.as_deref().unwrap_or(&plan.id);
            verified_result(snapshot, event, parent, agent, contexts)?;
            specs.clone()
        } else {
            parent_node
                .operation
                .options()
                .map_or_else(Vec::new, |options| options.spawn_tasks.clone())
        };
        if specs.len() != spawned.len()
            || spawned
                .iter()
                .zip(&specs)
                .any(|(id, spec)| !id.is_string() || *id != spec["id"])
        {
            return Err("Python spawned task evidence differs from its definitions".into());
        }
        if expanded.nodes.len().saturating_add(specs.len()) > 1024 {
            return Err("a workflow can contain at most 1024 nodes".into());
        }
        for spec in specs {
            let mut child = Node::from_submission(spec)?;
            if expanded.nodes.iter().any(|node| node.id == child.id) {
                return Err("duplicate spawned Python task".into());
            }
            if !child.depends_on.iter().any(|id| id == parent) {
                child.depends_on.push(parent.into());
            }
            for join in &child.wire_into {
                if let Some(join) = expanded
                    .nodes
                    .iter_mut()
                    .find(|node| node.id == *join && !nonwaiting.contains(node.id.as_str()))
                    && !join.depends_on.contains(&child.id)
                {
                    join.depends_on.push(child.id.clone());
                }
            }
            expanded.nodes.push(child);
        }
    }
    Ok(expanded)
}
