use rusqlite::{Connection, OpenFlags, params};
use rust_runtime::runtime_database::RuntimeDatabase;
use rust_runtime::{ContextStore, KernelServices, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};

const MIB: usize = 1024 * 1024;

#[derive(Default, serde::Serialize)]
pub struct Imported {
    conversations: usize,
    turns: usize,
    jobs: usize,
    archives: usize,
    attachments: usize,
    observations: usize,
    audit_events: usize,
    knowledge_documents: usize,
    contexts: usize,
    checkpoints: usize,
    recoverable: usize,
    files: usize,
    workspace_bytes: u64,
}

pub fn import(source: &Path, destination: &Path) -> Result<Imported> {
    let source = source.canonicalize()?;
    let name = destination
        .file_name()
        .ok_or("expected a new state directory")?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    let destination = parent.join(name);
    if destination.starts_with(&source) || fs::symlink_metadata(&destination).is_ok() {
        return Err("destination must be a new directory outside the Python state".into());
    }
    if ![
        "conversations",
        "jobs",
        "storage",
        "storage_contexts",
        "storage_checkpoints",
    ]
    .iter()
    .any(|name| source.join(name).is_dir())
    {
        return Err("source is not an AIOS Python state directory".into());
    }

    // Separate Rust databases become visible together after validation succeeds.
    let staging = tempfile::Builder::new()
        .prefix(".aios-import-")
        .tempdir_in(parent)?;
    let state = staging.path();
    crate::chat::ChatStore::open(Some(state)).map_err(|error| error.to_string())?;
    crate::jobs::Jobs::open(Some(state))?;
    crate::attachments::AttachmentStore::open(Some(state)).map_err(|error| error.to_string())?;
    ContextStore::open(state)?;

    let mut report = Imported::default();
    import_chat(&source.join("conversations"), state, &mut report)?;
    import_jobs(&source.join("jobs"), state, &mut report)?;
    import_attachments(&source.join("jobs"), state, &mut report)?;
    import_knowledge(&source.join("jobs/database"), state, &mut report)?;
    if let Some(mut source_db) = read_db(&source.join("jobs/database/aios_runtime.sqlite3"))? {
        (report.observations, report.audit_events) =
            RuntimeDatabase::open(Some(state))?.import_python_history(&mut source_db)?;
    }
    import_contexts(&source.join("storage_contexts"), state, &mut report)?;
    import_checkpoints(&source.join("storage_checkpoints"), state, &mut report)?;
    import_recoverable_engineering(state, &mut report)?;
    (report.files, report.workspace_bytes) =
        KernelServices::open(Some(state))?.import_workspace(&source.join("storage"))?;
    sync_tree(state)?;
    publish(state, &destination)?;
    File::open(destination.parent().ok_or("missing destination parent")?)?.sync_all()?;
    Ok(report)
}

fn import_knowledge(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    let Some(source_db) = read_db(&source.join("aios_runtime.sqlite3"))? else {
        return Ok(());
    };
    let present: bool = source_db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='knowledge_docs')",
        [],
        |row| row.get(0),
    )?;
    if !present {
        return Ok(());
    }
    let mut knowledge =
        crate::knowledge::KnowledgeStore::open(Some(state)).map_err(|error| error.to_string())?;
    let target = Connection::open(state.join("knowledge.sqlite3"))?;
    let mut rows = source_db.prepare(
        "SELECT id,title,body,sha256,size,revision,updated FROM knowledge_docs ORDER BY id",
    )?;
    let mut rows = rows.query([])?;
    while let Some(row) = rows.next()? {
        let (id, title, body): (String, String, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
        let sha: String = row.get(3)?;
        let size: usize = row.get(4)?;
        let revision: u64 = row.get(5)?;
        let updated: f64 = row.get(6)?;
        if size != body.len()
            || revision == 0
            || !updated.is_finite()
            || sha != digest(format!("{title}\0{body}").as_bytes())
        {
            return Err("Python knowledge document metadata does not match its content".into());
        }
        let saved = knowledge
            .save(&json!({"id":id,"title":title,"body":body}))
            .map_err(|error| error.to_string())?;
        if saved["sha256"] != sha {
            return Err("Python knowledge document was normalized differently by Rust".into());
        }
        target.execute(
            "UPDATE knowledge_docs SET revision=?,updated=? WHERE id=?",
            params![revision, updated, id],
        )?;
        report.knowledge_documents += 1;
    }
    Ok(())
}

fn sync_tree(path: &Path) -> Result<()> {
    if path.is_dir() {
        for file in fs::read_dir(path)? {
            sync_tree(&file?.path())?;
        }
    }
    File::open(path)?.sync_all()?;
    Ok(())
}

fn publish(source: &Path, destination: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let source = std::ffi::CString::new(source.as_os_str().as_bytes())?;
        let destination = std::ffi::CString::new(destination.as_os_str().as_bytes())?;
        // RENAME_NOREPLACE also protects a destination created during the import.
        if unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                source.as_ptr(),
                libc::AT_FDCWD,
                destination.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (source, destination);
        return Err("publishing a Python import requires Linux".into());
    }
    Ok(())
}

fn children(path: &Path) -> Result<Vec<PathBuf>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_dir() => {
            return Err("Python state section must be a real directory".into());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
        Ok(_) => (),
    }
    let mut paths: Vec<_> = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<_>>()?;
    paths.sort();
    Ok(paths)
}

fn read(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err("Python state entry must be a regular file".into());
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("Python state entry exceeds its import limit".into());
    }
    Ok(bytes)
}

fn read_db(path: &Path) -> Result<Option<Connection>> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
        Ok(meta) if !meta.is_file() => {
            return Err("Python state database must be a regular file".into());
        }
        Ok(_) => (),
    }
    Ok(Some(Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?))
}

fn identifier(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|value| {
            (1..=96).contains(&value.len())
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
        .ok_or_else(|| "invalid Python state identifier".into())
}

fn required<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value[field]
        .as_str()
        .ok_or_else(|| format!("missing Python state field {field}").into())
}

pub fn read_snapshot(state: &Path, id: &str) -> Result<Value> {
    identifier(&json!(id))?;
    Ok(serde_json::from_slice(&read(
        &state.join("python-checkpoints").join(format!("{id}.json")),
        16 * MIB,
    )?)?)
}

pub fn remove_snapshot(state: &Path, id: &str) -> Result<()> {
    identifier(&json!(id))?;
    let directory = state.join("python-checkpoints");
    let filename = format!("{id}.json");
    #[cfg(unix)]
    let removed = (|| -> std::io::Result<()> {
        use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(directory)?;
        let filename = std::ffi::CString::new(filename).expect("validated checkpoint filename");
        // Anchor the deletion to the opened directory even if its path is replaced.
        if unsafe { libc::unlinkat(directory.as_raw_fd(), filename.as_ptr(), 0) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        directory.sync_all()
    })();
    #[cfg(not(unix))]
    let removed = fs::symlink_metadata(&directory).and_then(|metadata| {
        if !metadata.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid checkpoint directory",
            ));
        }
        fs::remove_file(directory.join(filename))
    });
    match removed {
        Ok(()) => Ok(()),
        // A retired job can be retried after part of its state was already removed.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn import_chat(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    let mut db = Connection::open(state.join("chat.sqlite3"))?;
    let tx = db.transaction()?;
    for path in children(source)?
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
    {
        let chat: Value = serde_json::from_slice(&read(&path, 8 * MIB)?)?;
        let conversation = identifier(&chat["id"])?;
        if path.file_stem().and_then(|name| name.to_str()) != Some(conversation) {
            return Err("Python conversation ID differs from its filename".into());
        }
        if let Some((title, updated)) = chat["title"].as_str().zip(chat["updated"].as_f64()) {
            tx.execute("INSERT INTO imported_conversations VALUES(?,?,?)",
                params![conversation,title,updated])?;
        }
        let turns = chat["turns"]
            .as_array()
            .filter(|turns| turns.len() <= 100)
            .ok_or("invalid Python conversation turns")?;
        for original in turns {
            let mut turn = original.clone();
            let request = identifier(&turn["request_id"])?.to_owned();
            let status = imported_status(&turn)?.to_owned();
            let created = turn["created"]
                .as_f64()
                .ok_or("missing Python turn creation time")?;
            let signature = json!({"conversation_id":conversation,"request_id":request,
                "prompt":required(&turn, "prompt")?,"mode":required(&turn,"mode")?,
                "project":turn["project"].as_str().unwrap_or("pricing"),
                "attachments":turn.get("attachments").cloned().unwrap_or_else(|| json!([])),
                "use_knowledge":turn["use_knowledge"].as_bool().unwrap_or(true),
                "_python_imported":true});
            turn["conversation_id"] = json!(conversation);
            turn["status"] = json!(status);
            if status == "needs_reconciliation" {
                turn["recovery_supported"] = json!(false);
                turn.as_object_mut()
                    .ok_or("invalid Python turn entry")?
                    .remove("resume_url");
            }
            tx.execute("INSERT INTO turns(conversation_id,request_id,signature,status,result,created) VALUES(?,?,?,?,?,?)",
                params![conversation,request,signature.to_string(),status,turn.to_string(),created])?;
            report.turns += 1;
        }
        report.conversations += 1;
    }
    tx.commit()?;
    Ok(())
}

fn imported_status(value: &Value) -> Result<&str> {
    Ok(match required(value, "status")? {
        "running" | "interrupted" => "needs_reconciliation",
        status => status,
    })
}

fn import_jobs(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    let mut jobs = Connection::open(state.join("jobs.sqlite3"))?;
    let mut chat = Connection::open(state.join("chat.sqlite3"))?;
    let tx = jobs.transaction()?;
    let chat = chat.transaction()?;
    for path in children(source)?
        .into_iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
    {
        let mut job: Value = serde_json::from_slice(&read(&path, MIB)?)?;
        let id = identifier(&job["id"])?.to_owned();
        if path.file_stem().and_then(|name| name.to_str()) != Some(id.as_str()) {
            return Err("Python job ID differs from its filename".into());
        }
        let status = imported_status(&job)?.to_owned();
        let created = job["created"]
            .as_f64()
            .ok_or("missing Python job creation time")?;
        job["status"] = json!(status);
        if status == "needs_reconciliation" {
            job["recovery_available"] = json!(false);
            job.as_object_mut()
                .ok_or("invalid Python job entry")?
                .remove("resume_url");
        }
        let zip = source.join(format!("{id}_delivery.zip"));
        let retiring = job["retiring"] == true;
        if !retiring && matches!(status.as_str(), "succeeded" | "completed_with_failures")
            && job["engineering"]["accepted"] == true
        {
            let archive = read(&zip, 16 * MIB)?;
            let eng = &job["engineering"];
            let source_sha = required(eng, "source_sha256")?;
            let multi = eng["multi_file"] == true;
            let zip_sha = digest(&archive);
            if eng["artifact"]["zip_sha256"] != zip_sha {
                return Err("Python engineering ZIP digest mismatch".into());
            }
            let decoded = rust_runtime::delivery::verify(&archive, source_sha, multi)?;
            if !eng["execution_evidence"].is_null()
                && decoded["execution_evidence"] != eng["execution_evidence"]
            {
                return Err("Python engineering ZIP evidence mismatch".into());
            }
            // Match the actual conversation by the job embedded in the historical turn.
            let owner: (String, String, String) = chat.query_row(
                "SELECT conversation_id,request_id,result FROM turns WHERE json_extract(result,'$.job_id')=?1", [&id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            let mut turn: Value = serde_json::from_str(&owner.2)?;
            turn["download_url"] = json!(format!("/api/jobs/{id}/download"));
            turn["execution_evidence"] = decoded["execution_evidence"].clone();
            chat.execute(
                "UPDATE turns SET result=? WHERE conversation_id=? AND request_id=?",
                params![turn.to_string(), owner.0, owner.1],
            )?;
            chat.execute(
                "INSERT INTO deliveries VALUES(?,?,?,?,?,?,?)",
                params![id, owner.0, owner.1, archive, zip_sha, source_sha, multi],
            )?;
            job["download_url"] = turn["download_url"].clone();
            report.archives += 1;
        }
        tx.execute(
            "INSERT INTO jobs(id,preset,policy,status,created,pinned,detail,retiring) VALUES(?,?,?,?,?,?,?,?)",
            params![
                id,
                required(&job, "preset")?,
                required(&job, "policy")?,
                status,
                created,
                job["pinned"] == true,
                job.to_string(),
                retiring
            ],
        )?;
        for event in job["events"].as_array().into_iter().flatten() {
            let mut event = event.clone();
            if event["kind"].is_null() && event["task_id"].is_string() {
                event["kind"] = json!("task");
            }
            if let Some(task) = event["task_id"].as_str()
                && event["depends_on"].is_null()
                && let Some(node) = job["graph"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|node| node["id"] == task)
            {
                event["depends_on"] = node["depends_on"].clone();
            }
            if let Some(fields) = event.as_object_mut() {
                fields.remove("sequence");
                tx.execute(
                    "INSERT INTO job_events(job_id,payload) VALUES(?,?)",
                    params![id, event.to_string()],
                )?;
            }
        }
        report.jobs += 1;
    }
    chat.commit()?;
    tx.commit()?;
    Ok(())
}

fn import_attachments(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    if source.exists() {
        for child in ["database", "attachments"] {
            let path = source.join(child);
            if fs::symlink_metadata(path).is_ok_and(|meta| !meta.is_dir()) {
                return Err("Python attachment source must be a directory".into());
            }
        }
    }
    let Some(source_db) = read_db(&source.join("database/aios_runtime.sqlite3"))? else {
        return Ok(());
    };
    let mut target = Connection::open(state.join("attachments.sqlite3"))?;
    let tx = target.transaction()?;
    let mut rows = source_db.prepare("SELECT a.id,a.conversation,a.name,a.media,a.size,a.sha256,a.width,a.height,
        t.text,t.sha256,t.note FROM attachments a LEFT JOIN attachment_text t ON t.id=a.id ORDER BY a.id")?;
    let mut rows = rows.query([])?;
    let mut bytes = 0;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        identifier(&json!(id))?;
        let conversation: String = row.get(1)?;
        identifier(&json!(conversation))?;
        let name: String = row.get(2)?;
        let media: String = row.get(3)?;
        let size: usize = row.get(4)?;
        let sha: String = row.get(5)?;
        let (width, height): (Option<u32>, Option<u32>) = (row.get(6)?, row.get(7)?);
        let (text, extracted_sha, note): (Option<String>, Option<String>, Option<String>) =
            (row.get(8)?, row.get(9)?, row.get(10)?);
        let content = read(
            &source.join("attachments").join(format!("{id}.bin")),
            8 * MIB,
        )?;
        bytes += content.len();
        if size != content.len()
            || size == 0
            || digest(&content) != sha
            || bytes > 128 * MIB
            || report.attachments >= 100
            || text.as_ref().map(|text| digest(text.as_bytes())) != extracted_sha
        {
            return Err("Python attachment size or digest mismatch".into());
        }
        tx.execute("INSERT INTO attachments(id,conversation,name,media,data,sha256,width,height,extracted_text,extracted_sha256,extraction_note)
            VALUES(?,?,?,?,?,?,?,?,?,?,?)", params![id,conversation,name,media,content,sha,width,height,text,extracted_sha,note])?;
        report.attachments += 1;
    }
    tx.commit()?;
    Ok(())
}

fn import_contexts(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    if fs::symlink_metadata(source).is_ok_and(|meta| !meta.is_dir()) {
        return Err("Python context source must be a directory".into());
    }
    let Some(source_db) = read_db(&source.join("context-index.sqlite3"))? else {
        return Ok(());
    };
    let mut target = Connection::open(state.join("contexts.sqlite3"))?;
    let tx = target.transaction()?;
    let mut rows = source_db.prepare("SELECT id, metadata, acl FROM objects ORDER BY id")?;
    let mut rows = rows.query([])?;
    let mut total = 0;
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        if !id.strip_prefix("ctx_").is_some_and(|hash| {
            hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            return Err("invalid Python context reference".into());
        }
        let metadata: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let readers: Vec<String> = serde_json::from_str(&row.get::<_, String>(2)?)?;
        let gzip = metadata["compressed"] == true;
        let name = format!("{id}.json{}", if gzip { ".gz" } else { "" });
        let stored = read(&source.join(name), 16 * MIB)?;
        total += stored.len();
        if total > 128 * MIB {
            return Err("Python context store exceeds Rust capacity".into());
        }
        let mut decoded = Vec::new();
        let raw = if gzip {
            flate2::read::GzDecoder::new(stored.as_slice())
                .take(16 * MIB as u64 + 1)
                .read_to_end(&mut decoded)?;
            decoded.as_slice()
        } else {
            stored.as_slice()
        };
        let sha = digest(raw);
        if raw.len() > 16 * MIB || id != format!("ctx_{sha}") || metadata["sha256"] != sha {
            return Err("Python context digest mismatch".into());
        }
        serde_json::from_slice::<Value>(raw)?;
        tx.execute(
            "INSERT INTO contexts VALUES (?,?,?)",
            params![id, stored, gzip],
        )?;
        for reader in readers {
            tx.execute(
                "INSERT OR IGNORE INTO readers VALUES (?,?)",
                params![id, reader],
            )?;
        }
        if let Some(holders) = metadata["holders"]
            .as_array()
            .filter(|holders| !holders.is_empty())
        {
            for holder in holders {
                let holder = holder.as_str().ok_or("invalid Python context lease")?;
                tx.execute(
                    "INSERT OR IGNORE INTO context_holders VALUES (?,?)",
                    params![id, holder],
                )?;
            }
        } else {
            tx.execute(
                "INSERT INTO context_holders VALUES(?,?)",
                params![id, required(&metadata, "owner_agent")?],
            )?;
        }
        report.contexts += 1;
    }
    tx.commit()?;
    Ok(())
}

fn import_checkpoints(source: &Path, state: &Path, report: &mut Imported) -> Result<()> {
    let snapshots = state.join("python-checkpoints");
    fs::create_dir(&snapshots)?;
    let paths = children(source)?;
    for path in &paths {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        let value = if let Some(id) = name.strip_suffix("_checkpoint.sqlite3") {
            identifier(&json!(id))?;
            let mut db = read_db(path)?.ok_or("Python checkpoint disappeared")?;
            let tx = db.transaction()?;
            let present: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='snapshot')",
                [],
                |row| row.get(0),
            )?;
            if !present {
                let legacy = path.with_extension("json");
                if fs::symlink_metadata(&legacy).is_ok() {
                    let saved: Value = serde_json::from_slice(&read(&legacy, 16 * MIB)?)?;
                    if saved["workflow_id"] != id {
                        return Err("Python checkpoint ID mismatch".into());
                    }
                    serde_json::to_writer(
                        File::create(snapshots.join(format!("{id}.json")))?,
                        &saved,
                    )?;
                    report.checkpoints += 1;
                }
                continue;
            }
            let payload: String =
                tx.query_row("SELECT payload FROM snapshot WHERE id=1", [], |row| {
                    row.get(0)
                })?;
            let mut saved: Value = serde_json::from_str(&payload)?;
            {
                let mut deltas = tx.prepare("SELECT payload FROM deltas ORDER BY id")?;
                let mut rows = deltas.query([])?;
                while let Some(row) = rows.next()? {
                    let delta: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                    for name in ["states", "results", "context_refs"] {
                        let fields = delta[name]
                            .as_object()
                            .ok_or("invalid Python checkpoint delta")?;
                        saved[name]
                            .as_object_mut()
                            .ok_or("invalid Python checkpoint snapshot")?
                            .extend(fields.clone());
                    }
                    saved["events"]
                        .as_array_mut()
                        .ok_or("invalid Python checkpoint events")?
                        .extend(
                            delta["events"]
                                .as_array()
                                .ok_or("invalid Python checkpoint delta events")?
                                .iter()
                                .cloned(),
                        );
                    saved["updated_at"] = delta["updated_at"].clone();
                }
            }
            tx.commit()?;
            Some((id, saved))
        } else if let Some(id) = name.strip_suffix("_checkpoint.json") {
            identifier(&json!(id))?;
            if snapshots.join(format!("{id}.json")).exists()
                || paths.iter().any(|path| {
                    path.file_name().and_then(|name| name.to_str())
                        == Some(&format!("{id}_checkpoint.sqlite3"))
                })
            {
                continue;
            }
            Some((id, serde_json::from_slice(&read(path, 16 * MIB)?)?))
        } else {
            None
        };
        if let Some((id, saved)) = value {
            if saved["workflow_id"] != id {
                return Err("Python checkpoint ID mismatch".into());
            }
            serde_json::to_writer(File::create(snapshots.join(format!("{id}.json")))?, &saved)?;
            report.checkpoints += 1;
        }
    }
    Ok(())
}

fn import_recoverable_engineering(state: &Path, report: &mut Imported) -> Result<()> {
    let mut jobs = Connection::open(state.join("jobs.sqlite3"))?;
    let mut chat = Connection::open(state.join("chat.sqlite3"))?;
    let attachments = crate::attachments::AttachmentStore::open(Some(state))
        .map_err(|error| error.to_string())?;
    let contexts = ContextStore::open(state)?;
    let tx = jobs.transaction()?;
    let chat = chat.transaction()?;
    for path in children(&state.join("python-checkpoints"))? {
        let saved: Value = serde_json::from_slice(&read(&path, 16 * MIB)?)?;
        let id = identifier(&saved["workflow_id"])?;
        let Some(worker) = rust_runtime::engineering::interrupted_worker(&saved, id) else {
            continue;
        };
        use rusqlite::OptionalExtension;
        let Some(detail) = tx.query_row(
            "SELECT detail FROM jobs WHERE id=? AND preset='engineering' AND status='needs_reconciliation' AND retiring=0", [id], |row| row.get::<_,String>(0),
        ).optional()? else {
            continue;
        };
        let mut job: Value = serde_json::from_str(&detail)?;
        let mut intent = job["resume_request"].clone();
        let Some(intent_fields) = intent.as_object_mut() else {
            continue;
        };
        let conversation = format!("job_{id}");
        if intent_fields.get("mode") != Some(&json!("engineering"))
            || intent_fields.get("request_id") != Some(&json!(id))
            || intent_fields.get("conversation_id") != Some(&json!(conversation))
        {
            continue;
        }
        let Some(outcome) = chat.query_row(
            "SELECT result FROM turns WHERE conversation_id=? AND request_id=? AND status='needs_reconciliation'", params![conversation,id],
            |row| row.get::<_,String>(0),
        ).optional()? else {
            continue;
        };
        let mut outcome: Value = serde_json::from_str(&outcome)?;
        let receipt = &saved["results"]["patch"]["model_receipt"];
        if outcome["job_id"] != id || receipt["model"].as_str().is_none() {
            continue;
        }
        let mut integrity = true;
        for (task, status) in saved["states"]
            .as_object()
            .ok_or("invalid Python checkpoint states")?
        {
            if status == "succeeded" {
                let latest = saved["events"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .rev()
                    .find(|event| event["task_id"] == *task && event["state"] == "succeeded");
                let reference = saved["context_refs"][task].as_str();
                integrity &= latest
                    .and_then(|event| event["agent"].as_str().zip(event["result_sha256"].as_str()))
                    .zip(reference)
                    .is_some_and(|((agent, hash), reference)| {
                        reference.strip_prefix("ctx_") == Some(hash)
                            && contexts
                                .get(reference, agent)
                                .is_ok_and(|content| content == saved["results"][task])
                    });
            }
        }
        if !integrity {
            continue;
        }
        let attachment_ids = outcome
            .get("attachments")
            .cloned()
            .unwrap_or_else(|| json!([]));
        let attached = attachments
            .context(&attachment_ids, &json!(conversation))
            .map_err(|error| error.to_string())?;
        let project = match intent_fields
            .get("project")
            .and_then(Value::as_str)
            .unwrap_or("pricing")
        {
            "integer-pricing" => "pricing",
            "time-intervals" => "intervals",
            "text-normalization" => "text_normalization",
            "order-service" => "order_service",
            name => name,
        }
        .to_owned();
        intent_fields.insert("attachments".into(), attachment_ids);
        intent_fields.insert("_python_imported".into(), json!(true));
        if let Some(limits) = outcome["budget_used"].get("limits") {
            intent_fields.insert("model_budget".into(), limits.clone());
        }
        let checkpoint = json!({"state_format":"python","project":project,"saved":saved,"worker":worker,
            "input_version":receipt["input_version"],"model":receipt["model"],"attachment_sha256":attached.fingerprint()});
        let url = json!(format!("/api/jobs/{id}/resume"));
        outcome["status"] = json!("interrupted");
        outcome["resume_url"] = url.clone();
        outcome["recovery_supported"] = json!(true);
        job["status"] = json!("interrupted");
        job["resume_url"] = url;
        job["recovery_available"] = json!(true);
        tx.execute(
            "UPDATE jobs SET status='interrupted',detail=? WHERE id=?",
            params![job.to_string(), id],
        )?;
        chat.execute("UPDATE turns SET status='interrupted',signature=?,result=? WHERE conversation_id=? AND request_id=?",
            params![intent.to_string(),outcome.to_string(),conversation,id])?;
        chat.execute(
            "INSERT INTO engineering_checkpoints VALUES(?,?,?,?,'pending')",
            params![id, conversation, id, checkpoint.to_string()],
        )?;
        report.recoverable += 1;
    }
    chat.commit()?;
    tx.commit()?;
    Ok(())
}
