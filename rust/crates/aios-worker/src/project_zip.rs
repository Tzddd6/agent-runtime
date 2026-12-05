//! One-shot verification of a trusted delivery archive assembled by the daemon.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use crate::tools::{invalid, ToolError};

pub(crate) const PYTHON_ENV: &str = "AIOS_ZIP_VERIFY_PYTHON";
const ARCHIVE_NAME: &str = ".delivery.zip";
const MAX_ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;

/// The archive is copied by the trusted process service. Ticket parameters
/// can never select a host path.
pub(crate) struct StagedArchive(PathBuf);

impl StagedArchive {
    pub(crate) fn new(directory: &Path, source: &Path) -> io::Result<Self> {
        let file = File::open(source)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() > MAX_ARCHIVE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "delivery archive must be a regular file of at most 16 MiB",
            ));
        }
        fs::create_dir_all(directory)?;
        let destination = directory.join(ARCHIVE_NAME);
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;

            options.mode(0o600);
        }
        let mut output = options.open(&destination)?;
        let guard = Self(destination);
        let size = io::copy(&mut file.take(MAX_ARCHIVE_BYTES + 1), &mut output);
        drop(output);
        if size? > MAX_ARCHIVE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "delivery archive grew beyond 16 MiB",
            ));
        }
        Ok(guard)
    }
}

impl Drop for StagedArchive {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Called only by the isolated one-shot worker.
pub(crate) fn verify(interpreter: &Path) -> Result<Value, ToolError> {
    let status = Command::new(interpreter)
        .args([
            "-I",
            "-S",
            "-B",
            "-X",
            "utf8",
            "-c",
            PYTHON_VERIFY,
            ARCHIVE_NAME,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|error| invalid(format!("could not start delivery verification: {error}")))?;
    if !status.success() {
        return Err(invalid(format!("delivery verification failed: {status}")));
    }
    Ok(json!({"zip_unpacked_test_passed": true}))
}

// Fixed command, no shell or model-supplied arguments. Do not call
// extractall: validate entry types and paths and bound expanded data first.
const PYTHON_VERIFY: &str = r#"
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile

with tempfile.TemporaryDirectory(prefix="verify-", dir=".") as temporary:
    workspace = Path(temporary).resolve()
    seen = set()
    remaining = 64 * 1024 * 1024
    with zipfile.ZipFile(sys.argv[1]) as archive:
        entries = archive.infolist()
        if not 0 < len(entries) <= 1024:
            raise ValueError("unexpected delivery archive entry count")
        for entry in entries:
            name = entry.orig_filename
            parts = name.rstrip("/").split("/")
            if any(part in ("", ".", "..") for part in parts) or any(
                separator in name for separator in ("\\", ":", "\0")
            ):
                raise ValueError("invalid delivery archive path")
            kind = stat.S_IFMT(entry.external_attr >> 16)
            if kind not in (0, stat.S_IFDIR if entry.is_dir() else stat.S_IFREG):
                raise ValueError("unsupported delivery archive entry type")
            filename = workspace.joinpath(*parts)
            if filename in seen:
                raise ValueError("duplicate delivery archive entry")
            seen.add(filename)
            if entry.is_dir():
                filename.mkdir(parents=True, exist_ok=True)
                continue
            if entry.file_size > remaining:
                raise ValueError("delivery archive expanded beyond 64 MiB")
            remaining -= entry.file_size
            filename.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(entry) as source, filename.open("xb") as destination:
                shutil.copyfileobj(source, destination)

    src = workspace / "src"
    tests = workspace / "tests"
    public_test = tests / "test_public.py"
    if not src.is_dir() or not tests.is_dir():
        raise ValueError("delivery archive is missing source or tests")
    arguments = [sys.executable, "-S", "-B", "-X", "utf8"]
    if public_test.is_file():
        arguments.extend([str(public_test), "-v"])
    else:
        if not any(tests.glob("test*.py")):
            raise ValueError("delivery archive contains no public tests")
        arguments.extend(["-m", "unittest", "discover", "-s", str(tests), "-v"])
    environment = {
        "PYTHONPATH": str(src),
        "PYTHONDONTWRITEBYTECODE": "1",
        "LANG": "C.UTF-8",
    }
    if "SystemRoot" in os.environ:
        environment["SystemRoot"] = os.environ["SystemRoot"]
    subprocess.run(arguments, cwd=workspace, env=environment, check=True)
"#;
