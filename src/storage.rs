use crate::Result;
use crate::kernel::{error, now, success, text};
use rusqlite::types::{Type, ValueRef};
use rusqlite::{Connection, MAIN_DB, Row, TransactionBehavior, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::io::Read;

mod import;
pub(crate) use import::workspace;

pub(crate) fn query(db: &mut Connection, data: &Value) -> Result<Value> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let result = query_inner(&tx, data)?;
    if result["error"].is_null() {
        tx.commit()?;
    }
    Ok(result)
}

fn valid_path(path: &str, allow_root: bool) -> bool {
    path.is_empty() && allow_root
        || !path.is_empty()
            && path.len() <= 512
            && !path.contains(['\\', ':', '\0'])
            && path
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn create_parents(db: &Connection, path: &str) -> Result<bool> {
    for (index, _) in path.match_indices('/') {
        let parent = &path[..index];
        if file_exists(db, parent)? {
            return Ok(false);
        }
        db.execute("INSERT OR IGNORE INTO directories VALUES (?)", [parent])?;
    }
    Ok(true)
}

fn file_exists(db: &Connection, path: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM files WHERE path=?)",
        [path],
        |row| row.get(0),
    )?)
}

fn descendant_bounds(path: &str) -> (String, String) {
    // In SQLite's binary ordering, '0' immediately follows '/'.
    (format!("{path}/"), format!("{path}0"))
}

fn dir_exists(db: &Connection, path: &str) -> Result<bool> {
    let (start, end) = descendant_bounds(path);
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM directories WHERE path=?
         UNION ALL SELECT 1 FROM files WHERE path>=? AND path<?)",
        params![path, start, end],
        |row| row.get(0),
    )?)
}

fn read_content(row: &Row<'_>, column: usize) -> rusqlite::Result<String> {
    match row.get_ref(column)? {
        ValueRef::Blob(bytes) => std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|cause| {
                rusqlite::Error::FromSqlConversionFailure(column, Type::Blob, Box::new(cause))
            }),
        _ => row.get(column),
    }
}

fn content(db: &Connection, path: &str, revision: i64) -> Result<String> {
    Ok(db.query_row(
        "SELECT content FROM files WHERE path=? AND revision=?",
        params![path, revision],
        |row| read_content(row, 0),
    )?)
}

fn digest(db: &Connection, path: &str, revision: i64) -> Result<String> {
    let (row, imported): (i64, bool) = db.query_row(
        "SELECT rowid, typeof(content) = 'blob' FROM files WHERE path=? AND revision=?",
        params![path, revision],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if !imported {
        let text = content(db, path, revision)?;
        return Ok(format!("{:x}", Sha256::digest(text.as_bytes())));
    }
    let mut data = db.blob_open(MAIN_DB, "files", "content", row, true)?;
    Ok(format!("{:x}", hash_reader(&mut data)?))
}

fn hash_reader(reader: &mut impl Read) -> Result<sha2::digest::Output<Sha256>> {
    let mut hash = Sha256::new();
    let mut bytes = [0; 64 * 1024];
    loop {
        let count = reader.read(&mut bytes)?;
        if count == 0 {
            return Ok(hash.finalize());
        }
        hash.update(&bytes[..count]);
    }
}

fn query_inner(db: &Connection, data: &Value) -> Result<Value> {
    let args = &data["params"];
    let op = data["operation_type"].as_str().unwrap_or("read");
    if op == "retrieve" {
        return retrieve(db, args);
    }
    let path = text(args, &["file_path", "dir_path", "path"]);
    let path = if op == "list" && path == "." {
        ""
    } else {
        path
    };
    if !valid_path(path, op == "list") {
        return Ok(error(400, "invalid relative storage path"));
    }

    match op {
        "list" => return list(db, path),
        "create_dir" => {
            if file_exists(db, path)? || !create_parents(db, path)? {
                return Ok(error(409, "a file occupies this directory path"));
            }
            db.execute("INSERT OR IGNORE INTO directories VALUES (?)", [path])?;
            return Ok(success(json!(format!("Directory created: {path}"))));
        }
        "delete_dir" => {
            if !dir_exists(db, path)? {
                return Ok(success(json!("Directory does not exist")));
            }
            let (start, end) = descendant_bounds(path);
            db.execute(
                "DELETE FROM files WHERE path>=? AND path<?",
                params![start, end],
            )?;
            db.execute(
                "DELETE FROM shares WHERE path>=? AND path<?",
                params![start, end],
            )?;
            db.execute(
                "DELETE FROM directories WHERE path=? OR (path>=? AND path<?)",
                params![path, start, end],
            )?;
            return Ok(success(json!(format!("Deleted directory: {path}"))));
        }
        _ => {}
    }

    let head: Option<i64> = db.query_row(
        "SELECT MAX(revision) FROM files WHERE path=?",
        [path],
        |row| row.get(0),
    )?;
    match op {
        "create_file" | "write" => {
            if dir_exists(db, path)? || !create_parents(db, path)? {
                return Ok(error(
                    409,
                    "file path conflicts with an existing directory or file",
                ));
            }
            let content = if op == "write" {
                args["content"].as_str().unwrap_or("")
            } else {
                ""
            };
            if content.len() > 512 * 1024 {
                return Ok(error(400, "content exceeds 512 KiB"));
            }
            if head.is_none() || op == "write" {
                let revision = head.map_or(1, |number| number + 1);
                db.execute(
                    "INSERT INTO files VALUES (?, ?, ?)",
                    params![path, revision, content],
                )?;
            }
            Ok(success(json!(if op == "create_file" {
                format!("File created: {path}")
            } else {
                format!("Written {} chars to {path}", content.chars().count())
            })))
        }
        "read" => match head {
            Some(revision) => Ok(success(Value::String(content(db, path, revision)?))),
            None => Ok(error(404, "file not found")),
        },
        "delete_file" => {
            db.execute("DELETE FROM files WHERE path=?", [path])?;
            db.execute("DELETE FROM shares WHERE path=?", [path])?;
            Ok(success(json!(if head.is_some() {
                format!("Deleted file: {path}")
            } else {
                "File does not exist".into()
            })))
        }
        "rollback" => {
            let steps = args["n"].as_u64().unwrap_or(1);
            let Some(target) = head
                .and_then(|head| head.checked_sub(i64::try_from(steps).ok()?))
                .filter(|target| *target > 0 && steps > 0)
            else {
                return Ok(error(
                    400,
                    "not enough file history or invalid rollback count",
                ));
            };
            let saved = content(db, path, target)?;
            db.execute(
                "DELETE FROM files WHERE path=? AND revision>?",
                params![path, target],
            )?;
            Ok(success(Value::String(saved)))
        }
        "share" => {
            let Some(revision) = head else {
                return Ok(error(404, "file not found"));
            };
            let ttl = args["ttl_seconds"].as_f64().unwrap_or(3600.0);
            if !ttl.is_finite() || ttl <= 0.0 || ttl > 86400.0 * 30.0 {
                return Ok(error(400, "invalid sharing expiration"));
            }
            let digest = digest(db, path, revision)?;
            let mut random = [0; 16];
            getrandom::fill(&mut random)?;
            let nonce = format!("{:032x}", u128::from_be_bytes(random));
            let token = format!("share_{nonce}_{}", &digest[..16]);
            let meta = json!({"share_link": format!("lsfs://share/{token}"), "token": token,
                              "file_path": path, "sha256_prefix": &digest[..16],
                              "shared_with": args["target_agent"].as_str().unwrap_or("public"),
                              "expires_at": now() + ttl});
            db.execute(
                "INSERT INTO shares VALUES (?, ?, ?)",
                params![token, path, meta.to_string()],
            )?;
            Ok(success(json!(meta.to_string())))
        }
        _ => Ok(error(400, "unsupported storage operation")),
    }
}

fn list(db: &Connection, path: &str) -> Result<Value> {
    let (prefix_len, sql, bounds) = if path.is_empty() {
        (
            0,
            "SELECT path FROM files GROUP BY path UNION ALL SELECT path FROM directories",
            Vec::new(),
        )
    } else {
        let (start, end) = descendant_bounds(path);
        (
            start.len(),
            "SELECT path FROM files WHERE path>=?1 AND path<?2 GROUP BY path
             UNION ALL SELECT path FROM directories WHERE path>=?1 AND path<?2",
            vec![start, end],
        )
    };
    let mut stmt = db.prepare(sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(bounds), |row| {
        row.get::<_, String>(0)
    })?;
    let mut names = BTreeSet::new();
    for row in rows {
        if let Some(name) = row?[prefix_len..].split('/').next() {
            names.insert(name.to_owned());
        }
    }
    Ok(success(json!(if names.is_empty() {
        "No documents found".into()
    } else {
        serde_json::to_string(&names)?
    })))
}

fn retrieve(db: &Connection, args: &Value) -> Result<Value> {
    let query = text(args, &["query_text", "query"]).to_lowercase();
    let keywords = text(args, &["keywords"]).to_lowercase();
    let terms: Vec<_> = query
        .split_whitespace()
        .chain(keywords.split_whitespace())
        .collect();
    let required: Vec<_> = keywords.split_whitespace().collect();
    let count = args["k"].as_u64().unwrap_or(3).clamp(1, 100) as usize;
    let mut stmt = db.prepare(
        "SELECT path, content FROM files AS f WHERE revision=
            (SELECT MAX(revision) FROM files WHERE path=f.path)
         ORDER BY path",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, read_content(row, 1)?))
    })?;
    let mut matches = Vec::new();
    for row in rows {
        let (path, content) = row?;
        let search = format!("{path}\n{content}").to_lowercase();
        if !required.iter().all(|term| search.contains(term)) {
            continue;
        }
        let score = if terms.is_empty() {
            1
        } else {
            terms.iter().map(|term| search.matches(term).count()).sum()
        };
        if score > 0 {
            let snippet: String = content.chars().take(200).collect();
            matches.push((
                score,
                json!({"file_path": path, "score": score, "snippet": snippet}),
            ));
        }
    }
    matches.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
    let hits: Vec<_> = matches
        .into_iter()
        .take(count)
        .map(|(_, item)| item)
        .collect();
    Ok(success(json!(if hits.is_empty() {
        "No documents found".into()
    } else {
        serde_json::to_string(&hits)?
    })))
}
