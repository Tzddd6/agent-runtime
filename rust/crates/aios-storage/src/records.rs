//! Private JSON records shared by the conversation and job stores.

use serde_json::Value;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::NamedTempFile;

pub(crate) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(crate) fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub(crate) fn identity(id: &str, minimum: usize) -> bool {
    (minimum..=64).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

pub(crate) fn reject_link(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            Err(invalid("Symbolic links are not allowed in storage paths"))
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub(crate) fn read_json(path: &Path, limit: usize) -> io::Result<Value> {
    let bytes = read_record_bytes(path, limit)?;
    serde_json::from_slice(&bytes).map_err(|e| invalid(e.to_string()))
}

pub(crate) fn read_record_bytes(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(invalid("A regular record file is required"));
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(invalid("Stored record exceeds size limit"));
    }
    Ok(bytes)
}

pub(crate) fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    reject_link(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| invalid("Missing storage directory"))?;
    let mut temporary = NamedTempFile::new_in(parent)?;
    temporary.write_all(bytes)?;
    temporary.as_file().sync_all()?;
    temporary.persist(path)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub(crate) fn write_json(path: &Path, value: &Value, limit: usize) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|e| invalid(e.to_string()))?;
    if bytes.len() > limit {
        return Err(invalid("Stored record exceeds size limit"));
    }
    replace(path, &bytes)
}
