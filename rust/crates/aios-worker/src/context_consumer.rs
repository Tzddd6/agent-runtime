//! Verify a context received over a peer-authenticated Linux Unix stream.

use aios_ipc::unix_fd::{accept_with_timeout, peer_credentials, receive_fd, PeerCredentials};
use aios_proto::{contracts::ContextVerifyReport, sha256_hex, MemfdContextHandle};
use aios_storage::shared_arena::SharedArena;
use nix::fcntl::{fcntl, FcntlArg, OFlag, SealFlag};
use nix::time::ClockId;
use serde::Serialize;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(25);
const MAX_HANDLE_BYTES: usize = 4096;
const MAX_PAYLOAD_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Serialize)]
struct Receipt {
    #[serde(flatten)]
    verification: ContextVerifyReport,
    received_control_bytes: usize,
    received_payload_bytes: u64,
    finish_ns: i128,
}

pub fn run(
    path: &Path,
    source: PeerCredentials,
    copy: bool,
    mut release: impl Read,
    mut report: impl Write,
) -> io::Result<()> {
    let listener = UnixListener::bind(path)?;
    write_event(
        &mut report,
        &serde_json::json!({"ready": std::process::id()}),
    )?;
    let mut stream = accept_with_timeout(&listener, TIMEOUT)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    if peer_credentials(&stream)? != source {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Unexpected context publisher",
        ));
    }
    if copy {
        let (payload, verification) = receive_copy(&mut stream)?;
        finish(
            &mut report,
            &mut release,
            verification,
            8,
            payload.len() as u64,
        )?;
        drop(payload);
    } else {
        let (arena, verification, control_bytes) = receive_sealed(&mut stream, source)?;
        finish(&mut report, &mut release, verification, control_bytes, 0)?;
        drop(arena);
    }
    Ok(())
}

pub use aios_ipc::unix_fd::PeerCredentials as ContextPublisher;

fn receive_sealed(
    stream: &mut UnixStream,
    source: PeerCredentials,
) -> io::Result<(SharedArena, ContextVerifyReport, usize)> {
    let mut length = [0; 4];
    stream.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if !(1..=MAX_HANDLE_BYTES).contains(&length) {
        return Err(invalid("Invalid context handle size"));
    }
    let mut metadata = [0; MAX_HANDLE_BYTES];
    stream.read_exact(&mut metadata[..length])?;
    let handle: MemfdContextHandle = serde_json::from_slice(&metadata[..length])?;
    let offered = File::from(receive_fd(stream, source)?);
    let seals = full_seals(&offered)?;

    // openEuler 6.6 can return EPERM for MAP_SHARED on a sealed O_RDWR fd
    // even with PROT_READ. Reopen only a writable descriptor, verifying both
    // descriptor identity and the effective mode before passing it to mmap.
    let (read_only, reopened_ro_inode) = if read_only(&offered)? {
        (offered, false)
    } else {
        let original = offered.metadata()?;
        let reopened = File::open(format!("/proc/self/fd/{}", offered.as_raw_fd()))?;
        let identity = reopened.metadata()?;
        if (identity.dev(), identity.ino()) != (original.dev(), original.ino())
            || full_seals(&reopened)? != seals
            || !read_only(&reopened)?
        {
            return Err(invalid("Invalid read-only reopen of sealed context"));
        }
        (reopened, true)
    };

    // This validates the exact length, metadata and SHA-256 over mapped pages.
    let arena = SharedArena::from_sealed_fd(read_only.into(), handle)?;
    let handle = arena.handle();
    let verification = ContextVerifyReport {
        ctx_id: handle.ctx_id.clone(),
        sha256: handle.sha256.clone(),
        byte_len: handle.byte_len,
        sealed_flags: seals as u32,
        write_denied: true,
        reopened_ro_inode,
    };
    Ok((arena, verification, length + 5))
}

fn full_seals(file: &File) -> io::Result<i32> {
    let seals = fcntl(file.as_raw_fd(), FcntlArg::F_GET_SEALS)?;
    let required = SealFlag::F_SEAL_WRITE
        | SealFlag::F_SEAL_GROW
        | SealFlag::F_SEAL_SHRINK
        | SealFlag::F_SEAL_SEAL;
    if seals & required.bits() != required.bits() {
        return Err(invalid("Context descriptor is not fully sealed"));
    }
    Ok(seals)
}

fn read_only(file: &File) -> io::Result<bool> {
    let flags = fcntl(file.as_raw_fd(), FcntlArg::F_GETFL)?;
    Ok(flags & OFlag::O_ACCMODE.bits() == OFlag::O_RDONLY.bits())
}

fn receive_copy(stream: &mut UnixStream) -> io::Result<(Vec<u8>, ContextVerifyReport)> {
    let mut size = [0; 8];
    stream.read_exact(&mut size)?;
    let bytes = u64::from_le_bytes(size);
    if !(1..=MAX_PAYLOAD_BYTES).contains(&bytes) {
        return Err(invalid("Invalid by-value context length"));
    }
    let mut payload = vec![0; bytes as usize];
    stream.read_exact(&mut payload)?;
    if stream.read(&mut [0; 1])? != 0 {
        return Err(invalid("Unexpected bytes after by-value context"));
    }
    let digest = sha256_hex(&payload);
    let verification = ContextVerifyReport {
        ctx_id: format!("ctx_{digest}"),
        sha256: digest,
        byte_len: bytes,
        sealed_flags: 0,
        write_denied: false,
        reopened_ro_inode: false,
    };
    Ok((payload, verification))
}

fn finish(
    report: &mut impl Write,
    release: &mut impl Read,
    verification: ContextVerifyReport,
    received_control_bytes: usize,
    received_payload_bytes: u64,
) -> io::Result<()> {
    let monotonic = ClockId::CLOCK_MONOTONIC.now()?;
    let finish_ns =
        i128::from(monotonic.tv_sec()) * 1_000_000_000 + i128::from(monotonic.tv_nsec());
    write_event(
        report,
        &Receipt {
            verification,
            received_control_bytes,
            received_payload_bytes,
            finish_ns,
        },
    )?;
    let mut command = [0];
    if release.read(&mut command)? != 0 && command[0] != b'G' {
        return Err(invalid("Expected context release byte G"));
    }
    Ok(())
}

fn write_event(report: &mut impl Write, event: &impl Serialize) -> io::Result<()> {
    serde_json::to_writer(&mut *report, event)?;
    writeln!(report)?;
    report.flush()
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aios_ipc::unix_fd::send_fd;
    use std::net::Shutdown;
    use std::os::fd::AsFd;

    #[test]
    fn sealed_fd_receipt_attests_digest_mode_and_control_bytes() {
        let payload = b"mapped test context";
        let arena = SharedArena::new("publisher", payload).unwrap();
        let (mut tx, mut rx) = UnixStream::pair().unwrap();
        let peer = peer_credentials(&tx).unwrap();
        let handle = serde_json::to_vec(arena.handle()).unwrap();
        let sent = arena.try_clone_fd().unwrap();
        let reopen_expected = !read_only(&File::from(sent.try_clone().unwrap())).unwrap();
        tx.write_all(&(handle.len() as u32).to_be_bytes()).unwrap();
        tx.write_all(&handle).unwrap();
        send_fd(&tx, sent.as_fd(), peer).unwrap();
        let (received, receipt, control_bytes) = receive_sealed(&mut rx, peer).unwrap();
        assert_eq!(received.as_bytes(), payload);
        assert_eq!(receipt.sha256, sha256_hex(payload));
        assert_eq!(control_bytes, handle.len() + 5);
        assert!(receipt.write_denied);
        assert_eq!(receipt.reopened_ro_inode, reopen_expected);
        assert_eq!(receipt.sealed_flags & 15, 15);
    }

    #[test]
    fn copy_frame_rejects_unaccounted_bytes() {
        let (mut tx, mut rx) = UnixStream::pair().unwrap();
        tx.write_all(&1u64.to_le_bytes()).unwrap();
        tx.write_all(b"unexpected tail").unwrap();
        tx.shutdown(Shutdown::Write).unwrap();
        assert_eq!(
            receive_copy(&mut rx).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
