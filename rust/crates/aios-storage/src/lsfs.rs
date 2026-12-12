use crate::records::{invalid, now, reject_link, replace};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

const METADATA: &str = ".lsfs_versions";

pub struct Lsfs {
    root: PathBuf,
}

fn sql(err: rusqlite::Error) -> io::Error {
    io::Error::other(err)
}

impl Lsfs {
    pub fn open(root: &Path) -> io::Result<Self> {
        reject_link(root)?;
        fs::create_dir_all(root)?;
        Ok(Self {
            root: root.canonicalize()?,
        })
    }

    pub fn resolve(&self, path: &str) -> io::Result<PathBuf> {
        let mut full = self.root.clone();
        for part in Path::new(path.trim_start_matches(['/', '\\'])).components() {
            match part {
                Component::CurDir => (),
                Component::Normal(name)
                    if !name.to_string_lossy().eq_ignore_ascii_case(METADATA) =>
                {
                    full.push(name);
                    reject_link(&full)?;
                }
                Component::ParentDir if full != self.root => {
                    full.pop();
                }
                _ => {
                    return Err(invalid(format!(
                        "Path traversal outside storage root refused: {path}"
                    )))
                }
            }
        }
        Ok(full)
    }

    fn name(&self, path: &Path) -> String {
        let rel = path.strip_prefix(&self.root).unwrap();
        if rel.as_os_str().is_empty() {
            ".".into()
        } else {
            rel.to_string_lossy().into_owned()
        }
    }

    // A process-wide handle would keep Windows temp directories in use after a kernel stops.
    // Only mutations open the database and take this cross-process file lock.
    fn journal(&self) -> io::Result<(File, Connection)> {
        let dir = self.root.join(METADATA);
        reject_link(&dir)?;
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        directory.recursive(true).create(&dir)?;
        let lock_path = dir.join("writer.lock");
        reject_link(&lock_path)?;
        let guard = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        guard.lock()?;
        let index = dir.join("history.sqlite3");
        for suffix in [
            "history.sqlite3",
            "history.sqlite3-wal",
            "history.sqlite3-shm",
            "history.sqlite3-journal",
        ] {
            reject_link(&dir.join(suffix))?;
        }
        let db = Connection::open(index).map_err(sql)?;
        db.busy_timeout(std::time::Duration::from_secs(3))
            .map_err(sql)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS versions(path TEXT, rev INTEGER, content TEXT NOT NULL, PRIMARY KEY(path,rev));
            CREATE TABLE IF NOT EXISTS pending(path TEXT PRIMARY KEY, rev INTEGER NOT NULL, content TEXT NOT NULL);").map_err(sql)?;
        Ok((guard, db))
    }

    fn finish(
        db: &mut Connection,
        key: &str,
        rev: i64,
        content: &str,
        installed: bool,
    ) -> io::Result<()> {
        let tx = db.transaction().map_err(sql)?;
        if installed {
            tx.execute(
                "DELETE FROM versions WHERE path=?1 AND rev>=?2",
                params![key, rev],
            )
            .map_err(sql)?;
            tx.execute(
                "INSERT INTO versions(path,rev,content) VALUES(?1,?2,?3)",
                params![key, rev, content],
            )
            .map_err(sql)?;
        }
        tx.execute("DELETE FROM pending WHERE path=?1", [key])
            .map_err(sql)?;
        tx.commit().map_err(sql)
    }

    fn undo_prepared(
        db: &mut Connection,
        path: &Path,
        key: &str,
        rev: i64,
        proposed: &str,
        previous: Option<&str>,
    ) -> io::Result<()> {
        // Only compensate a publication when SQLite can still prove this exact
        // revision is pending. A missing or unreadable row may indicate a commit.
        let pending: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pending WHERE path=?1 AND rev=?2 AND content=?3)",
                params![key, rev, proposed],
                |row| row.get(0),
            )
            .map_err(sql)?;
        if !pending {
            return Err(io::Error::other("cannot confirm the pending revision"));
        }
        let actual = match fs::read(path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if actual.as_deref() != previous.map(str::as_bytes) {
            if actual.as_deref() != Some(proposed.as_bytes()) {
                return Err(io::Error::other("file changed after preparation"));
            }
            if let Some(old) = previous {
                replace(path, old.as_bytes())?;
            } else {
                fs::remove_file(path)?;
                #[cfg(unix)]
                File::open(path.parent().unwrap())?.sync_all()?;
            }
        }
        Self::finish(db, key, rev, proposed, false)
    }

    fn change(
        &self,
        path: &Path,
        new: Option<&str>,
        steps: i64,
        only_new: bool,
    ) -> io::Result<String> {
        if path == self.root {
            return Err(invalid("A file path is required"));
        }
        if new.is_none() && steps < 1 {
            return Err(invalid("rollback steps must be at least 1"));
        }
        let key = self.name(path).replace('\\', "/");
        let (_guard, mut db) = self.journal()?;
        let pending: Option<(i64, String)> = db
            .query_row(
                "SELECT rev,content FROM pending WHERE path=?1",
                [&key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(sql)?;
        if only_new && pending.is_none() && path.try_exists()? {
            return Ok(String::new());
        }
        // Python can edit a file without updating the Rust journal. Adopt the
        // actual UTF-8 bytes as the latest revision before replacing that file.
        let disk = match fs::read_to_string(path) {
            Ok(text) => Some(text),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if let Some((rev, data)) = pending {
            Self::finish(&mut db, &key, rev, &data, disk.as_ref() == Some(&data))?;
        }
        if only_new && disk.is_some() {
            return Ok(String::new());
        }
        let tx = db.transaction().map_err(sql)?;
        let (mut latest, matches): (i64, bool) = tx
            .query_row(
                "SELECT rev, content IS ?2 FROM versions WHERE path=?1 ORDER BY rev DESC LIMIT 1",
                params![&key, disk.as_deref()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(sql)?
            .unwrap_or((0, false));
        if let Some(actual) = disk.as_deref().filter(|_| !matches) {
            latest += 1;
            tx.execute(
                "INSERT INTO versions(path,rev,content) VALUES(?1,?2,?3)",
                params![&key, latest, actual],
            )
            .map_err(sql)?;
        }
        let (rev, content) = match new {
            Some(s) => (latest + 1, s.to_owned()),
            None => {
                let rev = latest - steps;
                let content: Option<String> = tx
                    .query_row(
                        "SELECT content FROM versions WHERE path=?1 AND rev=?2",
                        params![&key, rev],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql)?;
                (
                    rev,
                    content.ok_or_else(|| {
                        invalid(format!(
                            "Not enough version history to rollback {steps} step(s)"
                        ))
                    })?,
                )
            }
        };
        fs::create_dir_all(path.parent().unwrap())?;
        tx.execute(
            "INSERT INTO pending(path,rev,content) VALUES(?1,?2,?3)",
            params![&key, rev, &content],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)?;
        // Publishing the new file is atomic. On error or a crash, the next writer
        // reconciles the journal against the bytes on disk without replaying an operation.
        if let Err(error) = replace(path, content.as_bytes())
            .and_then(|()| Self::finish(&mut db, &key, rev, &content, true))
        {
            return match Self::undo_prepared(&mut db, path, &key, rev, &content, disk.as_deref()) {
                Ok(()) => Err(error),
                Err(recovery) => Err(io::Error::new(
                    error.kind(),
                    format!("{error} (LSFS reconciliation required: {recovery})"),
                )),
            };
        }
        Ok(content)
    }

    fn retrieve(&self, params: &Value) -> io::Result<Value> {
        let keywords = params["keywords"].as_str().unwrap_or("").to_lowercase();
        let query = params["query_text"]
            .as_str()
            .or_else(|| params["query"].as_str())
            .unwrap_or("")
            .to_lowercase();
        let terms: Vec<_> = query
            .split_whitespace()
            .chain(keywords.split_whitespace())
            .collect();
        let mut results = Vec::new();
        let mut dirs = vec![self.root.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in fs::read_dir(dir)?.filter_map(Result::ok) {
                if entry
                    .file_name()
                    .to_string_lossy()
                    .eq_ignore_ascii_case(METADATA)
                {
                    continue;
                }
                let kind = entry.file_type()?;
                let path = entry.path();
                if kind.is_dir() {
                    dirs.push(path);
                    continue;
                }
                if !kind.is_file() {
                    continue;
                }
                let Ok(text) = fs::read_to_string(&path) else {
                    continue;
                };
                let rel = self.name(&path).replace('\\', "/");
                let haystack = format!("{rel}\n{text}").to_lowercase();
                if !keywords.split_whitespace().all(|k| haystack.contains(k)) {
                    continue;
                }
                let score = if terms.is_empty() {
                    1
                } else {
                    terms.iter().map(|t| haystack.matches(t).count()).sum()
                };
                if score > 0 {
                    results.push((score,json!({"file_path":rel,"score":score,"snippet":text.chars().take(200).collect::<String>()})));
                }
            }
        }
        results.sort_by_key(|r| std::cmp::Reverse(r.0));
        results.truncate(params["k"].as_i64().unwrap_or(3).max(1) as usize);
        Ok(Value::Array(results.into_iter().map(|r| r.1).collect()))
    }

    pub fn execute(&self, op: &str, params: &Value) -> io::Result<Value> {
        if op == "retrieve" {
            return self.retrieve(params);
        }
        let key = if matches!(op, "create_dir" | "delete_dir" | "list") {
            "dir_path"
        } else {
            "file_path"
        };
        let input = params[key]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| params["path"].as_str())
            .unwrap_or("");
        let path = self.resolve(input)?;
        let name = self.name(&path);
        let value = match op {
            "create_dir" => {
                fs::create_dir_all(&path)?;
                json!(format!("Directory created: {name}"))
            }
            "create_file" => {
                self.change(&path, Some(""), 0, true)?;
                json!(format!("File created: {name}"))
            }
            "write" => {
                let data = params["content"].as_str().unwrap_or("");
                self.change(&path, Some(data), 0, false)?;
                json!(format!("Written {} chars to {name}", data.chars().count()))
            }
            "read" => json!(fs::read_to_string(&path)?),
            "rollback" => {
                let steps = match params.get("n") {
                    None => 1,
                    Some(v) => v.as_i64().ok_or_else(|| {
                        invalid("Not enough version history for the requested rollback")
                    })?,
                };
                json!(self.change(&path, None, steps, false)?)
            }
            "list" => {
                let mut names = Vec::new();
                if path.try_exists()? {
                    for entry in fs::read_dir(path)? {
                        let name = entry?.file_name().to_string_lossy().into_owned();
                        if !name.eq_ignore_ascii_case(METADATA) {
                            names.push(name);
                        }
                    }
                }
                names.sort();
                json!(names)
            }
            "delete_file" => {
                if path.try_exists()? {
                    fs::remove_file(path)?;
                    json!(format!("Deleted file: {name}"))
                } else {
                    json!("File does not exist")
                }
            }
            "delete_dir" => {
                if path == self.root {
                    return Err(invalid("Cannot delete storage root directory"));
                }
                if path.try_exists()? {
                    fs::remove_dir_all(path)?;
                    json!(format!("Deleted directory: {name}"))
                } else {
                    json!("Directory does not exist")
                }
            }
            "share" => {
                let hash = format!("{:x}", Sha256::digest(fs::read(&path)?));
                let token = format!(
                    "share_{}_{}",
                    &Uuid::new_v4().simple().to_string()[..10],
                    &hash[..16]
                );
                json!({"share_link":format!("lsfs://share/{token}"), "token":token, "file_path":name.replace('\\',"/"),
                    "sha256_prefix":&hash[..16], "shared_with":params.get("target_agent").cloned().unwrap_or(json!("public")),
                    "expires_at":now()+params["ttl_seconds"].as_f64().unwrap_or(3600.0)})
            }
            _ => return Err(invalid(format!("Unsupported storage operation: {op}"))),
        };
        Ok(value)
    }
}
