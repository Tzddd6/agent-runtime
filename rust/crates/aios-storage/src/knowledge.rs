//! Bilingual FTS5 index using the same tables and search ordering as the Python client.
use crate::database::{now, rows, Result, RuntimeDatabase};
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

pub const MAX_DOCUMENT: usize = 256 * 1024;
const TOTAL: usize = 16 * 1024 * 1024;
static TOKEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[a-z0-9_]{2,64}|[\u{3400}-\u{9fff}]+").unwrap());
static PRIVATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----|\bsk-[A-Za-z0-9_-]{20,}")
        .unwrap()
});

pub(crate) fn contains_secret(input: &str) -> bool {
    PRIVATE.is_match(input)
}

pub fn terms(text: &str) -> Vec<String> {
    const STOP: &[&str] = &[
        "the", "and", "for", "with", "this", "that", "from", "have", "what", "how", "is", "of",
        "to", "a", "an", "in", "on", "it", "be", "are", "please",
    ];
    let mut seen = HashSet::new();
    let mut words = Vec::new();
    let mut add = |word: &str| {
        if seen.insert(word.to_owned()) {
            words.push(word.to_owned());
        }
    };
    let lower = text.to_lowercase();
    for item in TOKEN.find_iter(&lower).map(|m| m.as_str()) {
        if item.is_ascii() {
            if !STOP.contains(&item) {
                add(item);
            }
        } else {
            let chars: Vec<_> = item
                .char_indices()
                .map(|(i, _)| i)
                .chain([item.len()])
                .collect();
            if chars.len() == 2 {
                add(item);
            }
            for pair in chars.windows(3) {
                add(&item[pair[0]..pair[2]]);
            }
        }
    }
    words
}

fn chunks(text: &str) -> Result<Vec<(usize, usize, &str)>> {
    let mut offsets = Vec::new();
    let mut lines = Vec::new();
    let mut line = 1;
    for (i, c) in text.char_indices() {
        offsets.push(i);
        lines.push(line);
        line += usize::from(c == '\n');
    }
    let n = offsets.len();
    offsets.push(text.len());
    let mut start = 0;
    let mut result = Vec::new();
    while start < n {
        let mut end = (start + 1200).min(n);
        if end < n {
            if let Some(last) = (start + 650..end)
                .rev()
                .find(|&i| text.as_bytes()[offsets[i]] == b'\n')
            {
                end = last + 1;
            }
        }
        result.push((
            lines[start],
            lines[end - 1],
            &text[offsets[start]..offsets[end]],
        ));
        if result.len() > 256 {
            return Err("文档分块超过256个，请拆分文档".into());
        }
        if end == n {
            break;
        }
        start = end - 120;
    }
    Ok(result)
}

fn remove(db: &Connection, key: &str) -> Result<()> {
    db.prepare_cached("DELETE FROM knowledge_fts WHERE rowid IN (SELECT id FROM knowledge_chunks WHERE document=?)")?.execute([key])?;
    db.prepare_cached("DELETE FROM knowledge_chunks WHERE document=?")?
        .execute([key])?;
    db.prepare_cached("DELETE FROM knowledge_docs WHERE id=?")?
        .execute([key])?;
    Ok(())
}

impl RuntimeDatabase {
    pub fn init_knowledge(&self) -> Result<()> {
        self.write(|db| {
            db.execute_batch("CREATE TABLE IF NOT EXISTS knowledge_docs(
            id TEXT PRIMARY KEY,title TEXT NOT NULL,body TEXT NOT NULL,sha256 TEXT NOT NULL,size INTEGER NOT NULL,revision INTEGER NOT NULL,updated REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS knowledge_chunks(id INTEGER PRIMARY KEY,document TEXT NOT NULL,ordinal INTEGER NOT NULL,line_start INTEGER NOT NULL,line_end INTEGER NOT NULL,body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS knowledge_chunk_doc ON knowledge_chunks(document);
            CREATE VIRTUAL TABLE IF NOT EXISTS knowledge_fts USING fts5(title,tokens);")?;
            Ok(())
        })
    }
    pub fn list_knowledge(&self) -> Result<Value> {
        self.read(|db| {
            let docs = rows(db,"SELECT id,title,sha256,size,revision,updated FROM knowledge_docs ORDER BY updated DESC,id",[])?;
            let count: i64 = db.prepare_cached("SELECT count(*) FROM knowledge_chunks")?.query_row([],|r|r.get(0))?;
            Ok(json!({"documents":docs,"chunks":count,"engine":"sqlite_fts5_bilingual","limits":{"documents":100,"document_bytes":MAX_DOCUMENT,"total_bytes":TOTAL},"shared":true}))
        })
    }
    pub fn read_knowledge(&self, key: &str) -> Result<Value> {
        self.read(|db| {
            rows(db, "SELECT * FROM knowledge_docs WHERE id=?", [key])?
                .pop()
                .ok_or_else(|| "知识文档不存在或已移除".into())
        })
    }
    pub fn save_knowledge(&self, key: &str, value: &Value) -> Result<Value> {
        let title = value["title"].as_str().unwrap_or("").trim();
        if !(1..=120).contains(&title.chars().count()) {
            return Err("标题需为1—120字".into());
        }
        let body = value["body"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or("文档需为非空UTF-8文本")?;
        if body.len() > MAX_DOCUMENT {
            return Err("文档超过256KiB上限".into());
        }
        if contains_secret(title) || contains_secret(body) {
            return Err("拒绝含私钥或API密钥模式的资料".into());
        }
        let digest = format!(
            "{:x}",
            Sha256::new()
                .chain_update(title)
                .chain_update([0])
                .chain_update(body)
                .finalize()
        );
        let parts = chunks(body)?;
        let title_tokens = terms(title).join(" ");
        let chunk_tokens: Vec<String> = parts
            .iter()
            .map(|(_, _, text)| terms(text).join(" "))
            .collect();
        self.write(|db| {
            let old: Option<(String,i64)> = db.prepare_cached("SELECT sha256,revision FROM knowledge_docs WHERE id=?")?
                .query_row([key],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            let mut revision=1;
            if let Some((sha,rev))=old {
                if !value["expected_sha256"].is_null() && value["expected_sha256"].as_str() != Some(&sha) {
                    return Err("文档已更新，请重新读取后再保存".into());
                }
                if sha==digest {return Ok(json!({"id":key,"sha256":digest,"revision":rev,"reused":true}));}
                revision=rev+1;
            }
            let (count,total):(usize,usize)=db.prepare_cached("SELECT count(*),coalesce(sum(size),0) FROM knowledge_docs WHERE id<>?")?.query_row([key],|r|Ok((r.get(0)?,r.get(1)?)))?;
            if count>=100 || body.len()>TOTAL.saturating_sub(total) { return Err("知识库达到100个文档或16MiB上限".into()); }
            remove(db,key)?;
            db.prepare_cached("INSERT INTO knowledge_docs VALUES(?,?,?,?,?,?,?)")?.execute(params![key,title,body,digest,body.len(),revision,now()?])?;
            for (idx,(first,last,text)) in parts.iter().enumerate() {
                db.prepare_cached("INSERT INTO knowledge_chunks(document,ordinal,line_start,line_end,body) VALUES(?,?,?,?,?)")?.execute(params![key,idx+1,first,last,text])?;
                db.prepare_cached("INSERT INTO knowledge_fts(rowid,title,tokens) VALUES(?,?,?)")?.execute(params![db.last_insert_rowid(),title_tokens,chunk_tokens[idx]])?;
            }
            Ok(json!({"id":key,"sha256":digest,"revision":revision,"chunks":parts.len(),"reused":false}))
        })
    }
    pub fn remove_knowledge(&self, key: &str, value: &Value) -> Result<Value> {
        self.write(|db| {
            let digest: Option<String> = db
                .prepare_cached("SELECT sha256 FROM knowledge_docs WHERE id=?")?
                .query_row([key], |r| r.get(0))
                .optional()?;
            let Some(digest) = digest else {
                return Ok(json!({"removed":false}));
            };
            if value
                .get("expected_sha256")
                .is_some_and(|expected| expected.as_str() != Some(&digest))
            {
                return Err("文档已更新，请重新读取后再移除".into());
            }
            remove(db, key)?;
            Ok(json!({"removed":true}))
        })
    }
    pub fn search_knowledge(&self, query: &str, limit: usize) -> Result<Vec<Value>> {
        let tokens = terms(&query.chars().take(2000).collect::<String>())
            .into_iter()
            .take(64)
            .map(|s| format!("\"{s}\""))
            .collect::<Vec<_>>();
        if tokens.is_empty() {
            return Ok(vec![]);
        }
        let matched=self.read(|db| rows(db,"SELECT d.id AS document_id,d.title,d.sha256,d.revision,c.ordinal,c.line_start,c.line_end,c.body
            FROM knowledge_fts JOIN knowledge_chunks c ON c.id=knowledge_fts.rowid JOIN knowledge_docs d ON d.id=c.document
            WHERE knowledge_fts MATCH ? ORDER BY bm25(knowledge_fts,2.0,1.0),d.id,c.ordinal LIMIT 24",[tokens.join(" OR ")]))?;
        let mut result = Vec::new();
        let mut counts = HashMap::new();
        for mut doc in matched {
            let count = counts
                .entry(doc["document_id"].as_str().unwrap_or_default().to_owned())
                .or_insert(0);
            if *count == 2 {
                continue;
            }
            *count += 1;
            doc["citation"] = json!(format!("K{}", result.len() + 1));
            result.push(doc);
            if result.len() >= limit {
                break;
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_at_capacity_is_atomic_and_retains_searchable_chinese() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = RuntimeDatabase::open(dir.path())?;
        db.init_knowledge()?;
        let first = db.save_knowledge("first", &json!({"title":"中文材料","body":"速率限制"}))?;
        db.write(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<99)
                INSERT INTO knowledge_docs SELECT 'f'||x,'title','body','sha',4,1,0 FROM n;",
            )?;
            Ok(())
        })?;
        let body =
            json!({"title":"中文材料","body":"新的速率限制","expected_sha256":first["sha256"]});
        assert!(db.save_knowledge("additional", &body).is_err());
        assert!(db
            .save_knowledge(
                "first",
                &json!({"title":"t","body":"x","expected_sha256":"outdated"})
            )
            .is_err());
        assert_eq!(db.read_knowledge("first")?["body"], "速率限制");
        assert_eq!(db.save_knowledge("first", &body)?["revision"], 2);
        let results = db.search_knowledge("速率限制", 4)?;
        assert_eq!(results[0]["citation"], "K1");
        assert_eq!(results[0]["body"], "新的速率限制");
        Ok(())
    }
}
