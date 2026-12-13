//! Native handlers for the R6 durable records used by the console.

use aios_storage::{
    chat_store::ChatStore,
    database::RuntimeDatabase,
    job_store::{JobLayout, JobStore},
};
use aios_web::{engineering::verify_delivery_zip_bytes, Reply};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions},
    io::{self, Read},
    path::{Path, PathBuf},
};

const ZIP_LIMIT: u64 = 16 * 1024 * 1024;
const MAX_BASE64_UPLOAD_BYTES: usize = 12 * 1024 * 1024;

pub struct Records {
    pub conversations: ChatStore,
    jobs: JobStore,
    summary_enabled: bool,
    jobs_root: PathBuf,
    attachments_root: PathBuf,
    pub database: RuntimeDatabase,
}

impl Records {
    pub fn jobs(&self) -> JobStore {
        self.jobs.clone()
    }

    // /api/status is the sole consumer of the projection. /api/jobs, SSE,
    // delivery and recovery continue to read the full records.
    pub fn status_jobs(&self) -> io::Result<Vec<Value>> {
        if self.summary_enabled {
            self.jobs.load_console_summaries()
        } else {
            self.jobs.load(30)
        }
    }

    pub fn summary_stats(&self) -> Option<Value> {
        self.summary_enabled
            .then(|| self.jobs.console_summary_stats())
    }

    pub fn open(root: &Path) -> io::Result<Self> {
        let summary_enabled = match std::env::var_os("AIOS_NN_STATUS_SUMMARY") {
            None => false,
            Some(s) if s == "1" => true,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "AIOS_NN_STATUS_SUMMARY must be 1 or unset",
                ))
            }
        };
        let jobs_root = root.join("jobs");
        let attachments_root = root.join("attachments");
        fs::create_dir_all(&attachments_root)?;
        let conversations = ChatStore::open(&root.join("conversations"))?;
        let jobs = JobStore::open(&jobs_root, JobLayout::Console)?;
        let database =
            RuntimeDatabase::open(&jobs_root.join("database")).map_err(io::Error::other)?;
        database.init_knowledge().map_err(io::Error::other)?;
        database
            .recover_uploads(&attachments_root)
            .map_err(io::Error::other)?;
        Ok(Self {
            conversations,
            summary_enabled,
            jobs,
            jobs_root,
            attachments_root,
            database,
        })
    }

    pub fn dispatch(&self, method: &str, path: &str, query: &str, body: &Value) -> Option<Reply> {
        let reply = match (method, path) {
            ("GET", "/api/chat/conversations") => self.conversations.listing().map_or_else(
                |_| failure(500),
                |rows| Reply::json(200, json!({"conversations":rows})),
            ),
            ("GET", "/api/jobs") => self.jobs.load(30).map_or_else(
                |_| failure(500),
                |rows| Reply::json(200, json!({"jobs":rows})),
            ),
            ("GET", "/api/knowledge") => self
                .database
                .list_knowledge()
                .map_or_else(|_| failure(500), |value| Reply::json(200, value)),
            ("GET", "/api/knowledge/search") => {
                let q = form_urlencoded::parse(query.as_bytes())
                    .find(|(k, _)| k == "q")
                    .map(|(_, value)| value.into_owned())
                    .unwrap_or_default();
                self.database.search_knowledge(&q, 12).map_or_else(
                    |_| failure(400),
                    |rows| Reply::json(200, json!({"sources":rows})),
                )
            }
            ("POST", "/api/knowledge/save") => {
                let id = match body.get("id") {
                    None | Some(Value::Null) => uuid::Uuid::new_v4().simple().to_string(),
                    Some(Value::String(id)) if valid_id(id, true) => id.clone(),
                    _ => return Some(failure(400)),
                };
                self.database
                    .save_knowledge(&id, body)
                    .map_or_else(|_| failure(400), |value| Reply::json(200, value))
            }
            ("POST", "/api/knowledge/remove") => {
                let Some(id) = body
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| valid_id(id, true))
                else {
                    return Some(failure(400));
                };
                self.database
                    .remove_knowledge(id, body)
                    .map_or_else(|_| failure(400), |value| Reply::json(200, value))
            }
            ("POST", "/api/attachments") => self.upload_attachment(body),
            ("GET", path) if path.starts_with("/api/chat/conversations/") => {
                let id = path.trim_start_matches("/api/chat/conversations/");
                if !valid_id(id, true) {
                    return Some(failure(404));
                }
                self.conversations
                    .read(id)
                    .map_or_else(|_| failure(404), |value| Reply::json(200, value))
            }
            ("GET", path) if path.starts_with("/api/jobs/") => {
                let prefix = path.trim_start_matches("/api/jobs/");
                let (id, download) = prefix
                    .strip_suffix("/download")
                    .map_or((prefix, false), |id| (id, true));
                if !valid_id(id, !download) {
                    return Some(failure(404));
                }
                let Ok(job) = self.jobs.read_console_job(id) else {
                    return Some(failure(404));
                };
                if download {
                    self.download(id, &job)
                } else {
                    Reply::json(200, job)
                }
            }
            _ => return None,
        };
        Some(reply)
    }

    fn download(&self, id: &str, job: &Value) -> Reply {
        let engineering = &job["engineering"];
        let artifact = &engineering["artifact"];
        if engineering["accepted"] != true
            || !matches!(
                job["status"].as_str(),
                Some("succeeded" | "completed_with_failures")
            )
        {
            return failure(409);
        }
        let Some(zip_hash) = artifact["zip_sha256"].as_str() else {
            return failure(409);
        };
        let Some(source_hash) = engineering["source_sha256"]
            .as_str()
            .or(artifact["sha256"].as_str())
        else {
            return failure(409);
        };
        let Ok(bytes) = read_delivery(&self.jobs_root.join(format!("{id}_delivery.zip"))) else {
            return failure(404);
        };
        let multi_file = engineering["multi_file"].as_bool().unwrap_or(false);
        if format!("{:x}", Sha256::digest(&bytes)) != zip_hash
            || verify_delivery_zip_bytes(&bytes, source_hash, multi_file).is_err()
        {
            return failure(409);
        }
        let mut reply = Reply::bytes(200, "application/zip", bytes);
        reply.download_name = Some(format!("aios_delivery_{}.zip", &id[..id.len().min(10)]));
        reply
    }

    fn upload_attachment(&self, body: &Value) -> Reply {
        let Some(conversation) = body.get("conversation_id").and_then(Value::as_str) else {
            return Reply::json(400, json!({"error": "会话 ID 无效"}));
        };
        let Some(name) = body.get("name").and_then(Value::as_str) else {
            return Reply::json(400, json!({"error": "附件名称或大小无效"}));
        };
        let Some(encoded) = body.get("data").and_then(Value::as_str) else {
            return Reply::json(400, json!({"error": "附件编码无效"}));
        };
        let Ok(raw) = decode_base64_strict(encoded) else {
            return Reply::json(400, json!({"error": "附件编码无效"}));
        };
        match self
            .database
            .upload(&self.attachments_root, conversation, name, raw, None)
        {
            Ok(row) => Reply::json(201, row),
            Err(err) => Reply::json(400, json!({"error": err.to_string()})),
        }
    }
}

fn decode_base64_strict(input: &str) -> Result<Vec<u8>, ()> {
    if input.len() > MAX_BASE64_UPLOAD_BYTES || !input.len().is_multiple_of(4) || input.is_empty() {
        return Err(());
    }
    let bytes = input.as_bytes();
    let pad = if bytes.ends_with(b"==") {
        2
    } else if bytes.ends_with(b"=") {
        1
    } else {
        0
    };
    let val = |b: u8| -> Result<u8, ()> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(()),
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3 - pad);
    let chunks = bytes.chunks_exact(4);
    let total_chunks = bytes.len() / 4;
    for (idx, chunk) in chunks.enumerate() {
        let is_last = idx + 1 == total_chunks;
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if is_last && pad == 2 {
            if chunk[2] != b'=' || chunk[3] != b'=' || (b & 0x0f) != 0 {
                return Err(());
            }
            out.push((a << 2) | (b >> 4));
        } else if is_last && pad == 1 {
            let c = val(chunk[2])?;
            if chunk[3] != b'=' || (c & 0x03) != 0 {
                return Err(());
            }
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

fn read_delivery(path: &Path) -> io::Result<Vec<u8>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.custom_flags(0x00200000); // FILE_FLAG_OPEN_REPARSE_POINT
    }
    let file = opts.open(path)?;
    let metadata = file.metadata()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(io::Error::other("Delivery is a reparse point"));
        }
    }
    if !metadata.is_file() || metadata.len() > ZIP_LIMIT {
        return Err(io::Error::other("Delivery must be a bounded regular file"));
    }
    let mut bytes = Vec::new();
    file.take(ZIP_LIMIT + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > ZIP_LIMIT {
        return Err(io::Error::other("Delivery exceeded the read limit"));
    }
    Ok(bytes)
}

fn valid_id(id: &str, separators: bool) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || separators && matches!(c, b'-' | b'_'))
}

fn failure(status: u16) -> Reply {
    Reply::json(status, json!({"error":"持久记录不可用"}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_summary_preserves_status_fields_without_narrowing_job_reads() {
        let dir = tempfile::tempdir().unwrap();
        let mut records = Records::open(dir.path()).unwrap();
        records.summary_enabled = false;
        let jobs = records.jobs();
        let mut job = json!({"id":"native07","status":"running","policy":"native_drf",
            "project":"order_service","preset":"engineering","results":{"payload":"detail"}});
        for finished in [Value::Null, json!(1234)] {
            job["finished"] = finished;
            jobs.save(&job).unwrap();
            records.summary_enabled = false;
            let full = records.status_jobs().unwrap();
            assert!(records.summary_stats().is_none());
            records.summary_enabled = true;
            let compact = records.status_jobs().unwrap();
            assert_eq!(compact, records.status_jobs().unwrap());
            assert_eq!(compact.len(), 1);
            for key in ["id", "status", "policy", "project", "preset", "finished"] {
                assert_eq!(compact[0][key], full[0][key]);
            }
            assert_eq!(compact[0]["status"], "interrupted");
            assert!(compact[0].get("results").is_none());
            assert_eq!(jobs.load(30).unwrap()[0]["results"], job["results"]);
            assert_eq!(
                jobs.read_console_job("native07").unwrap()["results"],
                job["results"]
            );
        }
        assert_eq!(records.summary_stats().unwrap()["hits"], 2);
    }

    #[test]
    fn attachments_upload_and_secret_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let records = Records::open(dir.path()).unwrap();
        let decoded = decode_base64_strict("aGVsbG8gQUlPUw==").unwrap();
        assert_eq!(decoded, b"hello AIOS");
        let saved = records
            .database
            .upload(
                &records.attachments_root,
                "conv_0001",
                "note.txt",
                decoded,
                None,
            )
            .unwrap();
        assert_eq!(saved["name"], "note.txt");
        assert_eq!(saved["size"], 10);

        let err = records
            .database
            .upload(
                &records.attachments_root,
                "conv_0001",
                "leak.txt",
                b"sk-1234567890abcdefghijklmno".to_vec(),
                None,
            )
            .unwrap_err();
        assert!(err.to_string().contains("私钥或疑似API密钥"));
        assert!(decode_base64_strict("not!base64").is_err());
    }
}
