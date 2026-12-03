use rusqlite::{Connection, OptionalExtension, params};
use rust_runtime::library::tokens;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct KnowledgeStore {
    db: Connection,
}
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

impl KnowledgeStore {
    pub fn open(directory: Option<&Path>) -> Result<Self> {
        let db = match directory {
            Some(path) => {
                std::fs::create_dir_all(path)?;
                Connection::open(path.join("knowledge.sqlite3"))?
            }
            None => Connection::open_in_memory()?,
        };
        db.execute_batch("CREATE TABLE IF NOT EXISTS knowledge_docs(id TEXT PRIMARY KEY,title TEXT NOT NULL,body TEXT NOT NULL,sha256 TEXT NOT NULL,size INTEGER NOT NULL,revision INTEGER NOT NULL,updated REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS knowledge_chunks(id INTEGER PRIMARY KEY,document TEXT NOT NULL,ordinal INTEGER NOT NULL,line_start INTEGER NOT NULL,line_end INTEGER NOT NULL,body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS knowledge_chunk_doc ON knowledge_chunks(document);
            CREATE VIRTUAL TABLE IF NOT EXISTS knowledge_fts USING fts5(title,tokens);")?;
        Ok(Self { db })
    }

    pub fn listing(&self) -> Result<Value> {
        let mut statement = self.db.prepare("SELECT id,title,sha256,size,revision,updated FROM knowledge_docs ORDER BY updated DESC,id")?;
        let docs = statement.query_map([], |r| Ok(json!({"id":r.get::<_,String>(0)?,"title":r.get::<_,String>(1)?,"sha256":r.get::<_,String>(2)?,"size":r.get::<_,i64>(3)?,"revision":r.get::<_,i64>(4)?,"updated":r.get::<_,f64>(5)?})))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let count: i64 = self
            .db
            .query_row("SELECT count(*) FROM knowledge_chunks", [], |r| r.get(0))?;
        Ok(
            json!({"documents":docs,"chunks":count,"engine":"sqlite_fts5_bilingual","limits":{"documents":100,"document_bytes":262144,"total_bytes":16777216},"shared":true}),
        )
    }

    pub fn save(&mut self, value: &Value) -> Result<Value> {
        let title = value["title"].as_str().ok_or("invalid title")?.trim();
        let body = value["body"].as_str().ok_or("invalid document")?;
        if title.is_empty()
            || title.chars().count() > 120
            || body.trim().is_empty()
            || body.len() > 262144
        {
            return Err("invalid document size or title".into());
        }
        let combined = format!("{title}\n{body}");
        let credential = regex::Regex::new(
            r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----|\bsk-[a-zA-Z0-9_-]{20,}",
        )?;
        if credential.is_match(&combined) {
            return Err("document contains credential pattern".into());
        }
        let id = match value["id"].as_str().filter(|s| !s.is_empty()) {
            Some(id) => id.to_owned(),
            None => {
                let mut bytes = [0u8; 8];
                getrandom::fill(&mut bytes)?;
                bytes.iter().map(|b| format!("{b:02x}")).collect()
            }
        };
        let digest = format!(
            "{:x}",
            Sha256::digest(format!("{title}\0{body}").as_bytes())
        );
        let chars: Vec<char> = body.chars().collect();
        let mut chunks = Vec::new();
        let mut start = 0;
        while start < chars.len() {
            let mut end = (start + 1200).min(chars.len());
            if end < chars.len()
                && let Some(pos) = chars[start + 650..end].iter().rposition(|c| *c == '\n')
            {
                end = start + 650 + pos + 1;
            }
            let first = chars[..start].iter().filter(|c| **c == '\n').count() + 1;
            let last = chars[..end - 1].iter().filter(|c| **c == '\n').count() + 1;
            chunks.push((first, last, chars[start..end].iter().collect::<String>()));
            if chunks.len() > 256 {
                return Err("too many document chunks".into());
            }
            if end == chars.len() {
                break;
            }
            start = end - 120;
        }
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let old: Option<(String, i64)> = tx
            .query_row(
                "SELECT sha256,revision FROM knowledge_docs WHERE id=?",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((hash, revision)) = &old {
            if hash == &digest {
                return Ok(json!({"id":id,"sha256":digest,"revision":revision,"reused":true}));
            }
            if value
                .get("expected_sha256")
                .is_some_and(|v| v.as_str() != Some(hash))
            {
                return Err("document changed".into());
            }
        }
        let (count, size): (i64, i64) = tx.query_row(
            "SELECT count(*),coalesce(sum(size),0) FROM knowledge_docs WHERE id!=?",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if count >= 100 || size + body.len() as i64 > 16 * 1024 * 1024 {
            return Err("knowledge store capacity exceeded".into());
        }
        tx.execute("DELETE FROM knowledge_fts WHERE rowid IN (SELECT id FROM knowledge_chunks WHERE document=?)", [&id])?;
        tx.execute("DELETE FROM knowledge_chunks WHERE document=?", [&id])?;
        tx.execute("DELETE FROM knowledge_docs WHERE id=?", [&id])?;
        let revision = old.map_or(1, |(_, r)| r + 1);
        let updated = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        tx.execute(
            "INSERT INTO knowledge_docs VALUES(?,?,?,?,?,?,?)",
            params![id, title, body, digest, body.len(), revision, updated],
        )?;
        let title_tokens = tokens(title).join(" ");
        for (index, (first, last, text)) in chunks.iter().enumerate() {
            tx.execute("INSERT INTO knowledge_chunks(document,ordinal,line_start,line_end,body) VALUES(?,?,?,?,?)",params![id,index+1,first,last,text])?;
            tx.execute(
                "INSERT INTO knowledge_fts(rowid,title,tokens) VALUES(?,?,?)",
                params![tx.last_insert_rowid(), title_tokens, tokens(text).join(" ")],
            )?;
        }
        tx.commit()?;
        Ok(
            json!({"id":id,"sha256":digest,"revision":revision,"chunks":chunks.len(),"reused":false}),
        )
    }

    pub fn remove(&mut self, value: &Value) -> Result<Value> {
        let id = value["id"].as_str().unwrap_or("");
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let old: Option<String> = tx
            .query_row("SELECT sha256 FROM knowledge_docs WHERE id=?", [id], |r| {
                r.get(0)
            })
            .optional()?;
        let Some(hash) = old else {
            return Ok(json!({"removed":false}));
        };
        if value
            .get("expected_sha256")
            .is_some_and(|v| v.as_str() != Some(&hash))
        {
            return Err("document changed".into());
        }
        tx.execute("DELETE FROM knowledge_fts WHERE rowid IN (SELECT id FROM knowledge_chunks WHERE document=?)", [id])?;
        tx.execute("DELETE FROM knowledge_chunks WHERE document=?", [id])?;
        tx.execute("DELETE FROM knowledge_docs WHERE id=?", [id])?;
        tx.commit()?;
        Ok(json!({"removed":true}))
    }

    pub fn search(&self, query: &str) -> Result<Value> {
        let terms = tokens(&query.chars().take(2000).collect::<String>());
        if terms.is_empty() {
            return Ok(json!([]));
        }
        let matched = terms
            .iter()
            .take(64)
            .map(|t| format!("\"{t}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        let mut statement = self.db.prepare("SELECT d.id,d.title,d.sha256,d.revision,c.ordinal,c.line_start,c.line_end,c.body,bm25(knowledge_fts,2.0,1.0) AS rank FROM knowledge_fts JOIN knowledge_chunks c ON c.id=knowledge_fts.rowid JOIN knowledge_docs d ON d.id=c.document WHERE knowledge_fts MATCH ? ORDER BY rank,d.id,c.ordinal LIMIT 24")?;
        let rows = statement.query_map([matched], |r| Ok(json!({"document_id":r.get::<_,String>(0)?,"title":r.get::<_,String>(1)?,"sha256":r.get::<_,String>(2)?,"revision":r.get::<_,i64>(3)?,"ordinal":r.get::<_,i64>(4)?,"line_start":r.get::<_,i64>(5)?,"line_end":r.get::<_,i64>(6)?,"body":r.get::<_,String>(7)?})))?;
        let mut result = Vec::new();
        let mut per_doc = HashMap::<String, usize>::new();
        for row in rows {
            let mut row = row?;
            let count = per_doc
                .entry(row["document_id"].as_str().unwrap_or("").to_owned())
                .or_default();
            if *count >= 2 {
                continue;
            }
            *count += 1;
            row["citation"] = json!(format!("K{}", result.len() + 1));
            result.push(row);
            if result.len() == 4 {
                break;
            }
        }
        Ok(json!(result))
    }
}
