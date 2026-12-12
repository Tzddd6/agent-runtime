//! Incremental JSONL WAL checkpointing, compaction, and crash-safe resume validation.

use crate::dag::{validate_workflow_id, DagNodeSpec, SpawnedTaskBatch, TaskState};
use aios_proto::{GroupCommitStats, LeaseRecord};
use parking_lot::{Condvar, Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Incremental JSONL WAL record types.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)] // Preserve the inline layout of WAL records.
pub enum CheckpointRecord {
    /// Starts an explicit fresh run and supersedes every state from previous runs.
    Reset {
        workflow_id: String,
        plan_signature: String,
        updated_at: f64,
    },
    Init {
        workflow_id: String,
        plan_signature: Option<String>,
        updated_at: f64,
    },
    State {
        workflow_id: String,
        #[serde(default)]
        plan_signature: Option<String>,
        task_id: String,
        state: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        spawned_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        spawned_specs: Vec<DagNodeSpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempt: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease: Option<LeaseRecord>,
        #[serde(default)]
        result: Option<Value>,
        #[serde(default)]
        context_ref: Option<String>,
        #[serde(default)]
        event: Option<Value>,
        updated_at: f64,
    },
    Complete {
        workflow_id: String,
        #[serde(default)]
        plan_signature: Option<String>,
        updated_at: f64,
    },
}

/// Full persisted workflow checkpoint snapshot compatible with legacy `<wf_id>_checkpoint.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CheckpointSnapshot {
    pub workflow_id: String,
    #[serde(default)]
    pub plan_signature: Option<String>,
    #[serde(default)]
    pub updated_at: f64,
    #[serde(default)]
    pub states: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attempts: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spawned: Vec<SpawnedTaskBatch>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub leases: BTreeMap<String, LeaseRecord>,
    #[serde(default)]
    pub results: BTreeMap<String, Value>,
    #[serde(default)]
    pub context_refs: BTreeMap<String, String>,
    #[serde(default)]
    pub events: Vec<Value>,
}

impl CheckpointSnapshot {
    /// Creates an empty snapshot for a workflow.
    pub fn new(workflow_id: impl Into<String>, plan_signature: Option<String>) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            plan_signature,
            updated_at: now_unix_secs(),
            states: BTreeMap::new(),
            attempts: BTreeMap::new(),
            spawned: Vec::new(),
            leases: BTreeMap::new(),
            results: BTreeMap::new(),
            context_refs: BTreeMap::new(),
            events: Vec::new(),
        }
    }

    fn apply_record(&mut self, rec: CheckpointRecord) {
        match rec {
            CheckpointRecord::Reset {
                workflow_id,
                plan_signature,
                updated_at,
            } => {
                *self = Self::new(workflow_id, Some(plan_signature));
                self.updated_at = updated_at;
            }
            CheckpointRecord::Init {
                workflow_id,
                plan_signature,
                updated_at,
            } => {
                self.workflow_id = workflow_id;
                if plan_signature.is_some() {
                    self.plan_signature = plan_signature;
                }
                self.updated_at = updated_at;
            }
            CheckpointRecord::State {
                workflow_id,
                plan_signature,
                task_id,
                state,
                spawned_ids,
                spawned_specs,
                attempt,
                lease,
                result,
                context_ref,
                event,
                updated_at,
            } => {
                self.workflow_id = workflow_id;
                if plan_signature.is_some() {
                    self.plan_signature = plan_signature;
                }
                self.updated_at = updated_at;
                self.states.insert(task_id.clone(), state.clone());
                if let Some(lease) = lease {
                    self.leases.insert(task_id.clone(), lease);
                } else if state != "running" {
                    self.leases.remove(&task_id);
                }
                if let Some(attempt) = attempt.or_else(|| event.as_ref().and_then(event_attempt)) {
                    self.attempts.insert(task_id.clone(), attempt);
                }
                if !spawned_specs.is_empty() {
                    self.spawned.push(SpawnedTaskBatch {
                        parent: task_id.clone(),
                        tasks: spawned_specs,
                    });
                }
                if let Some(res) = result {
                    self.results.insert(task_id.clone(), res);
                } else if state == "succeeded"
                    && event
                        .as_ref()
                        .is_some_and(|ev| ev["result_is_null"] == true)
                {
                    // Option<Value> maps a JSON null to None on deserialization.
                    self.results.insert(task_id.clone(), Value::Null);
                } else if state == "running" || state == "waiting" {
                    self.results.remove(&task_id);
                }
                if let Some(cref) = context_ref {
                    self.context_refs.insert(task_id, cref);
                }
                // Older WAL records kept child identities only in the public success event.
                let mut children = spawned_ids;
                if children.is_empty() && state == "succeeded" {
                    if let Some(ids) = event
                        .as_ref()
                        .and_then(|ev| ev.get("spawned"))
                        .and_then(Value::as_array)
                    {
                        children.extend(ids.iter().filter_map(Value::as_str).map(str::to_owned));
                    }
                }
                for child in children {
                    self.states
                        .entry(child)
                        .or_insert_with(|| "waiting".to_owned());
                }
                if let Some(ev) = event {
                    if !ev.is_null() {
                        self.events.push(ev);
                    }
                }
            }
            CheckpointRecord::Complete {
                workflow_id,
                plan_signature,
                updated_at,
            } => {
                self.workflow_id = workflow_id;
                if plan_signature.is_some() {
                    self.plan_signature = plan_signature;
                }
                self.updated_at = updated_at;
            }
        }
    }
}

/// Timing of successful and failed checkpoint sync operations in one workflow.
#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct CheckpointSyncTiming {
    pub count: u32,
    pub elapsed_us: u64,
}

tokio::task_local! {
    static SYNC_TIMING: std::cell::Cell<CheckpointSyncTiming>;
}

/// Collect checkpoint sync time while polling the given workflow future.
pub async fn measure_syncs<F: std::future::Future>(
    workflow: F,
) -> (F::Output, CheckpointSyncTiming) {
    SYNC_TIMING
        .scope(std::cell::Cell::default(), async {
            let result = workflow.await;
            (result, SYNC_TIMING.with(std::cell::Cell::get))
        })
        .await
}

fn sync_with_timing<T>(sync: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    if SYNC_TIMING.try_with(|_| ()).is_err() {
        return sync();
    }
    let start = std::time::Instant::now();
    let result = sync();
    let _ = SYNC_TIMING.try_with(|timing| {
        let mut value = timing.get();
        value.count += 1;
        value.elapsed_us += start.elapsed().as_micros() as u64;
        timing.set(value);
    });
    result
}

#[derive(Debug, Default)]
struct WalSlot {
    lifecycle: RwLock<()>,
    file: Mutex<Option<File>>,
    queue: Mutex<CommitQueue>,
    progress: Condvar,
}

#[derive(Debug, Default)]
struct CommitQueue {
    flushing: bool,
    pending: Vec<CommitRequest>,
}

#[derive(Debug)]
struct CommitRequest {
    records: Vec<CheckpointRecord>,
    receipt: Arc<Mutex<Option<Result<(), String>>>>,
}

/// Manages durable workflow checkpoints using an incremental JSONL WAL and atomic JSON snapshots.
#[derive(Debug, Clone)]
pub struct CheckpointStore {
    checkpoint_dir: Option<PathBuf>,
    wal_files: Arc<Mutex<HashMap<PathBuf, Arc<WalSlot>>>>,
    group_commit: Arc<Mutex<GroupCommitStats>>,
}

impl CheckpointStore {
    /// Creates a new store. When `checkpoint_dir` is `Some`, creates the directory if missing.
    pub fn new(checkpoint_dir: Option<PathBuf>) -> Result<Self, String> {
        if let Some(ref dir) = checkpoint_dir {
            fs::create_dir_all(dir)
                .map_err(|e| format!("Failed to create checkpoint directory: {e}"))?;
        }
        Ok(Self {
            checkpoint_dir,
            wal_files: Arc::new(Mutex::new(HashMap::new())),
            group_commit: Arc::new(Mutex::new(GroupCommitStats::default())),
        })
    }

    /// Returns the configured checkpoint directory, if any.
    pub fn checkpoint_dir(&self) -> Option<&Path> {
        self.checkpoint_dir.as_deref()
    }

    /// Hold the workflow identity across resume, execution and compaction.
    /// Never unlink this inode during ordinary cleanup: a contender may
    /// already have opened it. The OS releases ownership on process exit.
    pub(crate) fn try_lock_run(&self, workflow_id: &str) -> Result<Option<File>, String> {
        validate_workflow_id(workflow_id)?;
        let Some(dir) = self.checkpoint_dir() else {
            return Ok(None);
        };
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(format!(".{workflow_id}.run.lock")))
            .map_err(|e| format!("Failed to open workflow lock: {e}"))?;
        file.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => "Workflow is already running".to_owned(),
            std::fs::TryLockError::Error(error) => format!("Failed to lock workflow: {error}"),
        })?;
        Ok(Some(file))
    }

    fn json_path(&self, workflow_id: &str) -> Option<PathBuf> {
        self.checkpoint_dir
            .as_ref()
            .map(|dir| dir.join(format!("{workflow_id}_checkpoint.json")))
    }

    fn wal_path(&self, workflow_id: &str) -> Option<PathBuf> {
        self.checkpoint_dir
            .as_ref()
            .map(|dir| dir.join(format!("{workflow_id}_checkpoint.wal")))
    }

    fn wal_slot(&self, path: &Path) -> Arc<WalSlot> {
        let mut slots = self.wal_files.lock();
        Arc::clone(slots.entry(path.to_path_buf()).or_default())
    }

    fn forget_wal_slot(&self, path: &Path, slot: &Arc<WalSlot>) {
        let mut slots = self.wal_files.lock();
        if Arc::strong_count(slot) == 2 {
            slots.remove(path);
        }
    }

    async fn offload<R: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<R, String> + Send + 'static,
    ) -> Result<R, String> {
        let store = self.clone();
        let measure = SYNC_TIMING.try_with(|_| ()).is_ok();
        let (result, measurement) = tokio::task::spawn_blocking(move || {
            if measure {
                SYNC_TIMING.sync_scope(std::cell::Cell::default(), || {
                    let result = operation(&store);
                    (result, SYNC_TIMING.with(std::cell::Cell::get))
                })
            } else {
                (operation(&store), CheckpointSyncTiming::default())
            }
        })
        .await
        .map_err(|error| format!("Checkpoint I/O task failed: {error}"))?;
        if measure {
            let _ = SYNC_TIMING.try_with(|timing| {
                let mut accumulated = timing.get();
                accumulated.count = accumulated.count.saturating_add(measurement.count);
                accumulated.elapsed_us = accumulated
                    .elapsed_us
                    .saturating_add(measurement.elapsed_us);
                timing.set(accumulated);
            });
        }
        result
    }

    pub(crate) async fn start_run_async(
        &self,
        workflow_id: &str,
        plan_sig: &str,
    ) -> Result<(), String> {
        if self.checkpoint_dir.is_none() {
            return Ok(());
        }
        let workflow_id = workflow_id.to_owned();
        let plan_sig = plan_sig.to_owned();
        self.offload(move |store| store.begin_new_run(&workflow_id, &plan_sig))
            .await
    }

    pub(crate) async fn load_async(
        &self,
        workflow_id: &str,
    ) -> Result<Option<CheckpointSnapshot>, String> {
        if self.checkpoint_dir.is_none() {
            return Ok(None);
        }
        let workflow_id = workflow_id.to_owned();
        self.offload(move |store| store.load_checkpoint(&workflow_id))
            .await
    }

    pub(crate) async fn compact_async(
        &self,
        snapshot: CheckpointSnapshot,
    ) -> Result<Option<PathBuf>, String> {
        if self.checkpoint_dir.is_none() {
            return Ok(None);
        }
        self.offload(move |store| store.compact_on_finish(&snapshot))
            .await
    }

    /// Durably starts an explicit new run without inheriting the previous snapshot or WAL.
    pub fn begin_new_run(&self, workflow_id: &str, plan_sig: &str) -> Result<(), String> {
        validate_workflow_id(workflow_id)?;
        let Some(wal) = self.wal_path(workflow_id) else {
            return Ok(());
        };
        let slot = self.wal_slot(&wal);
        let _lifecycle = slot.lifecycle.write();
        let mut cached = slot.file.lock();
        *cached = None;
        let temporary = wal.with_extension("wal.tmp");
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)
            .map_err(|error| {
                format!(
                    "Failed to create fresh WAL '{}': {error}",
                    temporary.display()
                )
            })?;
        write_jsonl_line(
            &mut file,
            &CheckpointRecord::Reset {
                workflow_id: workflow_id.to_owned(),
                plan_signature: plan_sig.to_owned(),
                updated_at: now_unix_secs(),
            },
        )?;
        sync_with_timing(|| file.sync_all())
            .map_err(|error| format!("Failed to sync fresh WAL: {error}"))?;
        fs::rename(&temporary, &wal).map_err(|error| {
            format!(
                "Failed to replace checkpoint WAL '{}': {error}",
                wal.display()
            )
        })?;
        self.sync_directory()?;
        // This fd already refers to the synced, published WAL inode.
        *cached = Some(file);
        Ok(())
    }

    fn sync_directory(&self) -> Result<(), String> {
        #[cfg(unix)]
        if let Some(dir) = self.checkpoint_dir.as_deref() {
            File::open(dir)
                .and_then(|f| sync_with_timing(|| f.sync_all()))
                .map_err(|e| {
                    format!(
                        "Failed to sync checkpoint directory '{}': {e}",
                        dir.display()
                    )
                })?;
        }
        Ok(())
    }

    /// Appends a `running` WAL record and flushes data to disk (`sync_data`) before task execution.
    pub fn append_running(
        &self,
        workflow_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        event: &Value,
    ) -> Result<(), String> {
        self.append_state_record(
            workflow_id,
            plan_sig,
            task_id,
            TaskState::Running,
            None,
            None,
            event,
            &[],
        )
    }

    /// Appends a terminal (or retry-reset) WAL record and flushes data to disk (`sync_data`).
    #[allow(clippy::too_many_arguments)]
    pub fn append_terminal(
        &self,
        workflow_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        state: TaskState,
        result: Option<&Value>,
        context_ref: Option<&str>,
        event: &Value,
    ) -> Result<(), String> {
        self.append_state_record(
            workflow_id,
            plan_sig,
            task_id,
            state,
            result,
            context_ref,
            event,
            &[],
        )
    }

    pub(crate) async fn append_batch_async(
        &self,
        workflow_id: &str,
        records: Vec<CheckpointRecord>,
    ) -> Result<(), String> {
        if self.checkpoint_dir.is_none() || records.is_empty() {
            return Ok(());
        }
        let workflow_id = workflow_id.to_owned();
        self.offload(move |store| store.commit_records(&workflow_id, records))
            .await
    }

    /// Counts durable transition batches, records and data syncs from this store.
    #[must_use]
    pub fn group_commit_stats(&self) -> GroupCommitStats {
        self.group_commit.lock().clone()
    }

    /// Appends a state transition and any children created by it as a single durable record.
    #[allow(clippy::too_many_arguments)]
    pub fn append_state_record(
        &self,
        workflow_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        state: TaskState,
        result: Option<&Value>,
        context_ref: Option<&str>,
        event: &Value,
        spawned_ids: &[String],
    ) -> Result<(), String> {
        self.append_transition(
            workflow_id,
            plan_sig,
            task_id,
            state,
            result,
            context_ref,
            event,
            spawned_ids,
            &[],
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_transition(
        &self,
        workflow_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        state: TaskState,
        result: Option<&Value>,
        context_ref: Option<&str>,
        event: &Value,
        spawned_ids: &[String],
        spawned_specs: &[DagNodeSpec],
        lease: Option<&LeaseRecord>,
    ) -> Result<(), String> {
        if self.checkpoint_dir.is_none() {
            return validate_workflow_id(workflow_id);
        }
        self.commit_records(
            workflow_id,
            vec![transition_record(
                workflow_id,
                plan_sig,
                task_id,
                state,
                result,
                context_ref,
                event,
                spawned_ids,
                spawned_specs,
                lease,
            )],
        )
    }

    fn commit_records(
        &self,
        workflow_id: &str,
        records: Vec<CheckpointRecord>,
    ) -> Result<(), String> {
        validate_workflow_id(workflow_id)?;
        let Some(wal_path) = self.wal_path(workflow_id) else {
            return Ok(());
        };
        let slot = self.wal_slot(&wal_path);
        // Snapshot replacement and explicit reset must wait for every admitted
        // writer, including followers waiting for an in-progress group commit.
        let _lifecycle = slot.lifecycle.read();
        let receipt = Arc::new(Mutex::new(None));
        let mut queue = slot.queue.lock();
        queue.pending.push(CommitRequest {
            records,
            receipt: Arc::clone(&receipt),
        });
        loop {
            if let Some(result) = receipt.lock().take() {
                return result;
            }
            if queue.flushing {
                slot.progress.wait(&mut queue);
                continue;
            }

            queue.flushing = true;
            let batch = std::mem::take(&mut queue.pending);
            drop(queue);
            let result = self.write_batch(&slot, &wal_path, &batch);
            queue = slot.queue.lock();
            for request in batch {
                *request.receipt.lock() = Some(result.clone());
            }
            queue.flushing = false;
            slot.progress.notify_all();
        }
    }

    fn write_batch(
        &self,
        slot: &WalSlot,
        wal_path: &Path,
        batch: &[CommitRequest],
    ) -> Result<(), String> {
        let mut cached = slot.file.lock();
        let result = (|| {
            if cached
                .as_ref()
                .is_some_and(|file| !file_is_current(file, wal_path))
            {
                *cached = None;
            }
            if cached.is_none() {
                if let Some(parent) = wal_path.parent() {
                    fs::create_dir_all(parent).map_err(|error| {
                        format!("Failed to create checkpoint directory: {error}")
                    })?;
                }
                *cached = Some(
                    OpenOptions::new()
                        .create(true)
                        .truncate(false)
                        .read(true)
                        .write(true)
                        .open(wal_path)
                        .map_err(|error| {
                            format!(
                                "Failed to open checkpoint WAL '{}': {error}",
                                wal_path.display()
                            )
                        })?,
                );
                // Persist the directory entry before allowing an acknowledged
                // write, including after a failed or interrupted earlier open.
                self.sync_directory()?;
            }
            let file = cached.as_mut().ok_or("Checkpoint WAL was not opened")?;
            file.lock().map_err(|error| {
                format!(
                    "Failed to lock checkpoint WAL '{}': {error}",
                    wal_path.display()
                )
            })?;
            let append = self.write_batch_locked(file, wal_path, batch);
            let unlock = file.unlock().map_err(|error| {
                format!(
                    "Failed to unlock checkpoint WAL '{}': {error}",
                    wal_path.display()
                )
            });
            append.and(unlock)
        })();
        if result.is_err() {
            *cached = None;
        }
        result
    }

    fn write_batch_locked(
        &self,
        file: &mut File,
        wal_path: &Path,
        batch: &[CommitRequest],
    ) -> Result<(), String> {
        let need_init = prepare_wal_append(file).map_err(|error| {
            format!(
                "Failed to prepare checkpoint WAL '{}': {error}",
                wal_path.display()
            )
        })? == 0;
        let mut records = batch.iter().flat_map(|request| &request.records);
        let mut bytes = Vec::new();
        if need_init {
            if let Some(CheckpointRecord::State {
                workflow_id,
                plan_signature,
                updated_at,
                ..
            }) = records.clone().next()
            {
                encode_jsonl(
                    &mut bytes,
                    &CheckpointRecord::Init {
                        workflow_id: workflow_id.clone(),
                        plan_signature: plan_signature.clone(),
                        updated_at: *updated_at,
                    },
                )?;
            }
        }

        let mut count = 0u64;
        for record in &mut records {
            encode_jsonl(&mut bytes, record)?;
            count += 1;
        }
        file.write_all(&bytes).map_err(|error| {
            format!(
                "Failed to append checkpoint WAL '{}': {error}",
                wal_path.display()
            )
        })?;
        self.group_commit.lock().fsync_calls += 1;
        sync_with_timing(|| file.sync_data()).map_err(|error| {
            format!(
                "Failed to sync checkpoint WAL '{}': {error}",
                wal_path.display()
            )
        })?;

        let mut stats = self.group_commit.lock();
        stats.batches += 1;
        stats.records_committed += count;
        stats.max_batch_size = stats.max_batch_size.max(count);
        stats.fsyncs_saved += count.saturating_sub(1);
        Ok(())
    }

    /// Atomically writes `<wf_id>_checkpoint.json` via `.json.tmp` + `sync_all()` + rename and
    /// removes any stale `.wal` file.
    pub fn save_full_snapshot(
        &self,
        snapshot: &CheckpointSnapshot,
    ) -> Result<Option<PathBuf>, String> {
        validate_workflow_id(&snapshot.workflow_id)?;
        let Some(cp_path) = self.json_path(&snapshot.workflow_id) else {
            return Ok(None);
        };
        if let Some(parent) = cp_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create checkpoint directory: {e}"))?;
        }

        let wal_path = self.wal_path(&snapshot.workflow_id);
        let slot = wal_path.as_ref().map(|path| self.wal_slot(path));
        let _lifecycle = slot.as_ref().map(|slot| slot.lifecycle.write());
        let mut cached = slot.as_ref().map(|slot| slot.file.lock());
        if let Some(cached) = &mut cached {
            **cached = None;
        }
        let tmp_path = PathBuf::from(format!("{}.tmp", cp_path.display()));
        let serialized = serde_json::to_vec(snapshot)
            .map_err(|e| format!("Failed to serialize checkpoint snapshot: {e}"))?;

        {
            let mut file = File::create(&tmp_path).map_err(|e| {
                format!(
                    "Failed to create temp checkpoint '{}': {e}",
                    tmp_path.display()
                )
            })?;
            file.write_all(&serialized).map_err(|e| {
                format!(
                    "Failed to write temp checkpoint '{}': {e}",
                    tmp_path.display()
                )
            })?;
            sync_with_timing(|| file.sync_all()).map_err(|e| {
                format!(
                    "Failed to sync temp checkpoint '{}': {e}",
                    tmp_path.display()
                )
            })?;
        }

        fs::rename(&tmp_path, &cp_path).map_err(|e| {
            format!(
                "Failed to replace checkpoint '{}' with '{}': {e}",
                cp_path.display(),
                tmp_path.display()
            )
        })?;

        self.sync_directory()?;
        if let Some(wal_path) = self.wal_path(&snapshot.workflow_id) {
            if let Err(e) = fs::remove_file(&wal_path) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    return Err(format!(
                        "Failed to remove compacted WAL '{}': {e}",
                        wal_path.display()
                    ));
                }
            }
        }

        self.sync_directory()?;
        if let (Some(wal_path), Some(slot)) = (wal_path.as_ref(), slot.as_ref()) {
            self.forget_wal_slot(wal_path, slot);
        }
        Ok(Some(cp_path))
    }

    /// Compacts the WAL into a durable `<wf_id>_checkpoint.json` file on workflow completion.
    pub fn compact_on_finish(
        &self,
        snapshot: &CheckpointSnapshot,
    ) -> Result<Option<PathBuf>, String> {
        self.save_full_snapshot(snapshot)
    }

    /// Loads `<wf_id>_checkpoint.json` (if present) and replays any complete lines from
    /// `<wf_id>_checkpoint.wal`, tolerating an incomplete torn last line without trailing `\n`.
    pub fn load_checkpoint(&self, workflow_id: &str) -> Result<Option<CheckpointSnapshot>, String> {
        validate_workflow_id(workflow_id)?;
        let (Some(cp_path), Some(wal_path)) =
            (self.json_path(workflow_id), self.wal_path(workflow_id))
        else {
            return Ok(None);
        };

        let has_json = cp_path.exists();
        let has_wal = wal_path.exists();
        if !has_json && !has_wal {
            return Ok(None);
        }

        let mut snapshot = if has_json {
            let raw = fs::read_to_string(&cp_path)
                .map_err(|e| format!("Failed to read checkpoint '{}': {e}", cp_path.display()))?;
            serde_json::from_str::<CheckpointSnapshot>(&raw)
                .map_err(|e| format!("Failed to parse checkpoint '{}': {e}", cp_path.display()))?
        } else {
            CheckpointSnapshot::new(workflow_id, None)
        };

        if snapshot.workflow_id != workflow_id {
            return Err("Checkpoint workflow mismatch".to_owned());
        }
        if has_wal {
            File::open(&wal_path)
                .and_then(|mut file| {
                    file.lock_shared()?;
                    let mut mismatch = false;
                    replay_wal(&mut file, |rec| {
                        let record_id = match &rec {
                            CheckpointRecord::Init { workflow_id, .. }
                            | CheckpointRecord::Reset { workflow_id, .. }
                            | CheckpointRecord::State { workflow_id, .. }
                            | CheckpointRecord::Complete { workflow_id, .. } => workflow_id,
                        };
                        if record_id != workflow_id {
                            mismatch = true;
                        }
                        snapshot.apply_record(rec);
                    })?;
                    if mismatch {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "checkpoint WAL workflow mismatch",
                        ));
                    }
                    Ok(())
                })
                .map_err(|e| {
                    format!(
                        "Failed to read checkpoint WAL '{}': {e}",
                        wal_path.display()
                    )
                })?;
        }

        Ok(Some(snapshot))
    }

    /// Validates that a saved checkpoint can safely be resumed against `current_sig` and
    /// `known_task_ids`, returning the list of confirmed `"succeeded"` task IDs.
    pub fn validate_resume(
        saved: &CheckpointSnapshot,
        current_sig: &str,
        known_task_ids: &HashSet<String>,
    ) -> Result<Vec<String>, String> {
        if saved.states.values().any(|st| st == "running") {
            return Err(
                "Recovery blocked: in-flight operations require reconciliation".to_string(),
            );
        }
        if saved.plan_signature.as_deref() != Some(current_sig) {
            return Err(
                "Recovery blocked: task plan changed or lacks a verifiable signature".to_string(),
            );
        }
        if saved.states.keys().any(|tid| !known_task_ids.contains(tid)) {
            return Err("Recovery blocked: dynamic task definitions are unavailable".to_string());
        }
        let succeeded = saved
            .states
            .iter()
            .filter_map(|(tid, st)| {
                if st == "succeeded" {
                    Some(tid.clone())
                } else {
                    None
                }
            })
            .collect();
        Ok(succeeded)
    }

    /// Removes durable checkpoint snapshot and WAL files for a completed/retired workflow.
    pub fn purge_workflow(&self, workflow_id: &str) -> Result<bool, String> {
        validate_workflow_id(workflow_id)?;
        let wal_path = self.wal_path(workflow_id);
        let slot = wal_path.as_ref().map(|path| self.wal_slot(path));
        let _lifecycle = slot.as_ref().map(|slot| slot.lifecycle.write());
        let mut cached = slot.as_ref().map(|slot| slot.file.lock());
        if let Some(cached) = &mut cached {
            **cached = None;
        }
        let mut removed_any = false;
        for path in [
            self.json_path(workflow_id),
            self.wal_path(workflow_id),
            self.wal_path(workflow_id)
                .map(|p| p.with_extension("wal.tmp")),
        ]
        .into_iter()
        .flatten()
        {
            if path.exists() {
                fs::remove_file(&path).map_err(|e| {
                    format!(
                        "Failed to purge workflow checkpoint '{}': {e}",
                        path.display()
                    )
                })?;
                removed_any = true;
            }
        }
        if removed_any {
            self.sync_directory()?;
        }
        if let (Some(wal_path), Some(slot)) = (wal_path.as_ref(), slot.as_ref()) {
            self.forget_wal_slot(wal_path, slot);
        }
        Ok(removed_any)
    }
}

#[cfg(unix)]
fn file_is_current(file: &File, path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    file.metadata()
        .ok()
        .zip(fs::metadata(path).ok())
        .is_some_and(|(open, path)| open.dev() == path.dev() && open.ino() == path.ino())
}

#[cfg(not(unix))]
fn file_is_current(_file: &File, path: &Path) -> bool {
    path.is_file()
}

fn event_attempt(event: &Value) -> Option<u32> {
    u32::try_from(event.get("attempt")?.as_u64()?).ok()
}

/// Returns the byte offset after the last recoverable line. An unterminated line
/// still counts when its entire record parses, including a complete running marker.
fn replay_wal(file: &mut File, mut apply: impl FnMut(CheckpointRecord)) -> io::Result<u64> {
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut offset = 0;
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(offset);
        }
        if !line.iter().all(u8::is_ascii_whitespace) {
            match serde_json::from_slice(&line) {
                Ok(record) => apply(record),
                Err(_) if !line.ends_with(b"\n") => return Ok(offset),
                Err(error) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Failed to parse checkpoint WAL record at byte {offset}: {error}"),
                    ));
                }
            }
        }
        offset += line.len() as u64;
    }
}

/// Called while holding the exclusive file lock. A healthy append reads just
/// the last byte; only a missing delimiter requires checking the preceding records.
fn prepare_wal_append(file: &mut File) -> io::Result<u64> {
    let end = file.seek(SeekFrom::End(0))?;
    if end == 0 {
        return Ok(0);
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0];
    file.read_exact(&mut last)?;
    if last == *b"\n" {
        return Ok(end);
    }

    file.rewind()?;
    let valid = replay_wal(file, |_| {})?;
    if valid == end {
        file.write_all(b"\n")?;
    } else {
        file.set_len(valid)?;
        sync_with_timing(|| file.sync_data())?;
        file.seek(SeekFrom::Start(valid))?;
    }
    Ok(valid)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn transition_record(
    workflow_id: &str,
    plan_sig: Option<&str>,
    task_id: &str,
    state: TaskState,
    result: Option<&Value>,
    context_ref: Option<&str>,
    event: &Value,
    spawned_ids: &[String],
    spawned_specs: &[DagNodeSpec],
    lease: Option<&LeaseRecord>,
) -> CheckpointRecord {
    CheckpointRecord::State {
        workflow_id: workflow_id.to_string(),
        plan_signature: plan_sig.map(str::to_string),
        task_id: task_id.to_string(),
        state: state.as_str().to_string(),
        spawned_ids: spawned_ids.to_vec(),
        spawned_specs: spawned_specs.to_vec(),
        attempt: event_attempt(event),
        lease: lease.cloned(),
        result: result.cloned(),
        context_ref: context_ref.map(str::to_string),
        event: (!event.is_null()).then(|| event.clone()),
        updated_at: now_unix_secs(),
    }
}

fn encode_jsonl(bytes: &mut Vec<u8>, record: &CheckpointRecord) -> Result<(), String> {
    serde_json::to_writer(&mut *bytes, record)
        .map_err(|error| format!("Failed to serialize WAL record: {error}"))?;
    bytes.push(b'\n');
    Ok(())
}

fn write_jsonl_line(file: &mut File, rec: &CheckpointRecord) -> Result<(), String> {
    let mut bytes = Vec::new();
    encode_jsonl(&mut bytes, rec)?;
    file.write_all(&bytes)
        .map_err(|error| format!("Failed to write WAL record: {error}"))
}

pub(crate) fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_retry_keeps_committed_prefix_and_does_not_acknowledge_corruption() {
        let directory = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(Some(directory.path().into())).unwrap();
        let workflow = "wave";
        store.begin_new_run(workflow, "plan").unwrap();
        store
            .append_running(workflow, Some("plan"), "first", &Value::Null)
            .unwrap();
        let path = directory.path().join("wave_checkpoint.wal");
        let prefix = fs::read(&path).unwrap();
        let make_records = || {
            ["second", "third"]
                .into_iter()
                .map(|id| {
                    transition_record(
                        workflow,
                        Some("plan"),
                        id,
                        TaskState::Running,
                        None,
                        None,
                        &Value::Null,
                        &[],
                        &[],
                        None,
                    )
                })
                .collect()
        };

        let bad = [prefix.as_slice(), b"corrupt-record\n{\"torn"].concat();
        fs::write(&path, &bad).unwrap();
        assert!(store.commit_records(workflow, make_records()).is_err());
        assert_eq!(store.group_commit_stats().records_committed, 1);
        assert_eq!(fs::read(&path).unwrap(), bad);

        let partial = [prefix.as_slice(), b"{\"record_type\":\"state"].concat();
        fs::write(&path, partial).unwrap();
        store.commit_records(workflow, make_records()).unwrap();
        assert!(fs::read(&path).unwrap().starts_with(&prefix));
        let recovered = store.load_checkpoint(workflow).unwrap().unwrap();
        assert_eq!(recovered.states.len(), 3);
        assert!(recovered.states.values().all(|state| state == "running"));
        let stats = store.group_commit_stats();
        assert_eq!(stats.records_committed, 3);
        assert_eq!(stats.batches, 2);
        assert_eq!(stats.fsyncs_saved, 1);
    }
}
