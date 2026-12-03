use super::{MAIN_DB, hash_reader, valid_path};
use crate::Result;
use rusqlite::{Connection, TransactionBehavior, blob::ZeroBlob, params};
use sha2::{Digest, Sha256};
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const CHUNK: usize = 64 * 1024;
const MAX_DEPTH: usize = 64;

#[derive(Default)]
struct Workspace {
    files: usize,
    bytes: u64,
}

pub(crate) fn workspace(db: &mut Connection, path: &Path) -> Result<(usize, u64)> {
    let root = match open_entry(path) {
        Ok(root) => root,
        Err(cause) if cause.kind() == std::io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(cause) => return Err(cause.into()),
    };
    let metadata = root.metadata()?;
    if !metadata.is_dir() {
        return Err("Python storage must be a real directory".into());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let populated: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM files UNION ALL SELECT 1 FROM directories)",
        [],
        |row| row.get(0),
    )?;
    if populated {
        return Err("workspace import requires an empty LSFS destination".into());
    }
    let mut workspace = Workspace::default();
    import_directory(&tx, &root, Path::new(""), 0, &mut workspace)?;
    check_unchanged(&metadata, &root.metadata()?)?;
    tx.commit()?;
    Ok((workspace.files, workspace.bytes))
}

fn open_entry(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    options.open(path)
}

#[cfg(target_os = "linux")]
fn entries(directory: &File) -> Result<Vec<PathBuf>> {
    use std::os::fd::AsRawFd;
    // Resolve child names relative to the already opened directory, including
    // when an entry from the source tree is replaced during import.
    let path = format!("/proc/self/fd/{}", directory.as_raw_fd());
    let mut entries = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_unstable();
    Ok(entries)
}

#[cfg(not(target_os = "linux"))]
fn entries(_directory: &File) -> Result<Vec<PathBuf>> {
    Err("importing a Python workspace requires Linux".into())
}

fn import_directory(
    db: &Connection,
    directory: &File,
    relative: &Path,
    depth: usize,
    workspace: &mut Workspace,
) -> Result<()> {
    for entry in entries(directory)? {
        let relative = relative.join(entry.file_name().ok_or("invalid workspace entry")?);
        import_entry(db, &entry, &relative, depth, workspace)
            .map_err(|cause| format!("could not import workspace entry {relative:?}: {cause}"))?;
    }
    Ok(())
}

fn import_entry(
    db: &Connection,
    entry: &Path,
    relative: &Path,
    depth: usize,
    workspace: &mut Workspace,
) -> Result<()> {
    let path = relative
        .to_str()
        .filter(|path| valid_path(path, false))
        .ok_or("invalid relative storage path")?;
    let mut source = open_entry(entry)?;
    let metadata = source.metadata()?;
    if metadata.is_dir() {
        if depth + 1 >= MAX_DEPTH {
            return Err("Python storage directory exceeds the import depth".into());
        }
        db.execute("INSERT INTO directories(path) VALUES(?)", [path])?;
        import_directory(db, &source, relative, depth + 1, workspace)?;
    } else if metadata.is_file() {
        import_file(db, path, &mut source, metadata.len())?;
        workspace.files += 1;
        workspace.bytes += metadata.len();
    } else {
        return Err("Python storage entry must be a regular file or directory".into());
    }
    check_unchanged(&metadata, &source.metadata()?)
}

fn check_unchanged(before: &Metadata, after: &Metadata) -> Result<()> {
    if before.len() != after.len() || before.modified()? != after.modified()? {
        return Err("Python storage changed during import; use a stable copy".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec()) {
            return Err("Python storage changed during import; use a stable copy".into());
        }
    }
    Ok(())
}

fn import_file(db: &Connection, path: &str, source: &mut File, length: u64) -> Result<()> {
    let size = i32::try_from(length).map_err(|_| "file exceeds SQLite's single-value limit")?;
    db.execute(
        "INSERT INTO files(path, revision, content) VALUES (?, 1, ?)",
        params![path, ZeroBlob(size)],
    )?;
    let row = db.last_insert_rowid();
    let mut blob = db.blob_open(MAIN_DB, "files", "content", row, false)?;
    let mut source_hash = Sha256::new();
    let mut copied = 0;
    let mut carry = 0;
    let mut bytes = [0; CHUNK + 3];
    loop {
        let count = source.read(&mut bytes[carry..carry + CHUNK])?;
        if count == 0 {
            break;
        }
        copied += count as u64;
        if copied > length {
            return Err("Python storage file grew during import".into());
        }
        let end = carry + count;
        let incomplete = match std::str::from_utf8(&bytes[..end]) {
            Ok(_) => 0,
            Err(cause) if cause.error_len().is_none() => end - cause.valid_up_to(),
            Err(_) => return Err("workspace file is not valid UTF-8".into()),
        };
        blob.write_all(&bytes[carry..end])?;
        source_hash.update(&bytes[carry..end]);
        bytes.copy_within(end - incomplete..end, 0);
        carry = incomplete;
    }
    if copied != length {
        return Err("Python storage file shrank during import".into());
    }
    if carry != 0 {
        return Err("workspace file ends with incomplete UTF-8".into());
    }
    blob.seek(SeekFrom::Start(0))?;
    if hash_reader(&mut blob)? != source_hash.finalize() {
        return Err("imported workspace file failed SHA-256 verification".into());
    }
    blob.close()?;
    Ok(())
}
