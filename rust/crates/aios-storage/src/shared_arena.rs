//! Bounded, read-only Linux mappings for shared context payloads.

#![allow(unsafe_code)]

use aios_proto::{sha256_hex, MemfdContextHandle};
use std::fs::{File, Metadata, OpenOptions, Permissions};
use std::io::{self, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::ptr::{self, NonNull};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_CONTEXT_BYTES: usize = 16 * 1024 * 1024;
const REQUIRED_SEALS: libc::c_int =
    libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;

pub struct SharedArena {
    file: File,
    mapped: NonNull<u8>,
    len: usize,
    handle: MemfdContextHandle,
    frame: OnceLock<Vec<u8>>,
}

// The mapping is read-only and its backing file is either sealed or an
// unlinked file whose only remaining descriptor was opened read-only.
unsafe impl Send for SharedArena {}
unsafe impl Sync for SharedArena {}

impl SharedArena {
    pub fn new(owner: &str, bytes: &[u8]) -> io::Result<Self> {
        validate_len(bytes.len() as u64)?;
        let (file, sealed) = match sealed_file(bytes) {
            Ok(file) => (file, true),
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::ENOSYS | libc::EINVAL | libc::EPERM | libc::EACCES)
                ) =>
            {
                (unlinked_file(bytes)?, false)
            }
            Err(error) => return Err(error),
        };
        Self::map(
            file,
            Self::local_handle(owner, bytes.len(), sealed, sha256_hex(bytes)),
        )
    }

    /// Stage directly into a memfd. A store can fall back to its in-memory
    /// representation when this optional transport isn't available.
    pub(crate) fn stage(owner: &str, bytes: &[u8]) -> io::Result<Self> {
        validate_len(bytes.len() as u64)?;
        let file = sealed_file(bytes)?;
        let handle = Self::local_handle(owner, bytes.len(), true, String::new());
        let mut arena = Self::map(file, handle)?;
        // Hash the actual read-only mapping once, after checking inode and seals.
        // Keep the handle private until both fields are finalized.
        let digest = sha256_hex(arena.as_bytes());
        arena.handle.ctx_id = format!("ctx_{digest}");
        arena.handle.sha256 = digest;
        Ok(arena)
    }

    fn local_handle(owner: &str, len: usize, sealed: bool, sha256: String) -> MemfdContextHandle {
        MemfdContextHandle {
            ctx_id: format!("ctx_{sha256}"),
            sha256,
            byte_len: len as u64,
            sealed,
            owner_agent: owner.to_owned(),
            fd_passing_supported: sealed,
            created_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64(),
        }
    }

    /// Adopt a peer's descriptor only when the kernel proves it is immutable.
    pub fn from_sealed_fd(fd: OwnedFd, handle: MemfdContextHandle) -> io::Result<Self> {
        if !handle.sealed
            || !handle.fd_passing_supported
            || handle.ctx_id != format!("ctx_{}", handle.sha256)
        {
            return Err(invalid("Invalid sealed context handle"));
        }
        let arena = Self::map(File::from(fd), handle)?;
        if sha256_hex(arena.as_bytes()) != arena.handle.sha256 {
            return Err(invalid("Shared context digest mismatch"));
        }
        Ok(arena)
    }

    pub fn handle(&self) -> &MemfdContextHandle {
        &self.handle
    }

    pub fn as_bytes(&self) -> &[u8] {
        // SAFETY: map established this readable region, and Drop unmaps it
        // only after all borrows of self have ended.
        unsafe { std::slice::from_raw_parts(self.mapped.as_ptr(), self.len) }
    }

    /// The handle is immutable. Share a single length-prefixed encoding across
    /// authorized sends, but always check the caller's frame limit.
    pub fn sealed_offer(&self, limit: usize) -> io::Result<(BorrowedFd<'_>, &[u8])> {
        if !self.handle.sealed {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Unsealed context",
            ));
        }
        if self.frame.get().is_none() {
            let mut bytes = vec![0; 4];
            serde_json::to_writer(&mut bytes, &self.handle)?;
            let len =
                u32::try_from(bytes.len() - 4).map_err(|_| invalid("Oversize context handle"))?;
            if len as usize > limit {
                return Err(invalid("Oversize context handle"));
            }
            bytes[..4].copy_from_slice(&len.to_be_bytes());
            // A concurrent first sender may already have installed identical bytes.
            let _ = self.frame.set(bytes);
        }
        let bytes = self
            .frame
            .get()
            .ok_or_else(|| invalid("Missing context handle"))?;
        if bytes.len() - 4 > limit {
            return Err(invalid("Oversize context handle"));
        }
        Ok((self.file.as_fd(), bytes))
    }

    pub fn try_clone_fd(&self) -> io::Result<OwnedFd> {
        if !self.handle.sealed {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Only a sealed context can be shared with another process",
            ));
        }
        self.file.try_clone().map(OwnedFd::from)
    }

    fn map(file: File, handle: MemfdContextHandle) -> io::Result<Self> {
        let len = validate_len(handle.byte_len)?;
        let info = validate_mapping_file(&file, &handle)?;
        let (file, mapped) = match map_read_only(&file, len) {
            Ok(mapped) => (file, mapped),
            Err(error) if handle.sealed && error.raw_os_error() == Some(libc::EPERM) => {
                // Some kernels reject MAP_SHARED on a sealed writable descriptor
                // even with PROT_READ. Reopen the same sealed inode read-only.
                let read_only = File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
                let reopened = validate_mapping_file(&read_only, &handle)?;
                if (reopened.dev(), reopened.ino()) != (info.dev(), info.ino()) {
                    return Err(invalid(
                        "Reopened shared context descriptor changed identity",
                    ));
                }
                let mapped = map_read_only(&read_only, len)?;
                (read_only, mapped)
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            file,
            mapped,
            len,
            handle,
            frame: OnceLock::new(),
        })
    }
}

fn validate_mapping_file(file: &File, handle: &MemfdContextHandle) -> io::Result<Metadata> {
    // A fully sealed inode cannot resize between size validation and mapping.
    if handle.sealed {
        // SAFETY: file owns a live descriptor and fcntl reads its seal bits.
        let seals = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) };
        if seals < 0 || seals & REQUIRED_SEALS != REQUIRED_SEALS {
            return Err(invalid("Shared context descriptor is not fully sealed"));
        }
    }
    let info = file.metadata()?;
    if !info.is_file() || info.len() != handle.byte_len {
        return Err(invalid(
            "Shared context descriptor has an invalid size or type",
        ));
    }
    Ok(info)
}

fn map_read_only(file: &File, len: usize) -> io::Result<NonNull<u8>> {
    // SAFETY: the caller validated that the file covers the read-only mapping.
    let address = unsafe {
        libc::mmap(
            ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    if address == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    NonNull::new(address.cast()).ok_or_else(|| {
        // SAFETY: mmap returned a mapping at this address; release it before failing.
        unsafe { libc::munmap(address, len) };
        invalid("Shared context mapping has a null address")
    })
}

impl Drop for SharedArena {
    fn drop(&mut self) {
        // SAFETY: map owns this exact mapping and Drop releases it once.
        unsafe { libc::munmap(self.mapped.as_ptr().cast(), self.len) };
    }
}

fn sealed_file(bytes: &[u8]) -> io::Result<File> {
    // SAFETY: the name is a terminated C string; the kernel returns an owned descriptor.
    let fd = unsafe {
        libc::memfd_create(
            c"aios-context".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful memfd_create transferred sole ownership of this descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };
    file.write_all(bytes)?;
    // SAFETY: file keeps fd live and F_ADD_SEALS consumes an integer mask.
    if unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, REQUIRED_SEALS) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

fn unlinked_file(bytes: &[u8]) -> io::Result<File> {
    let mut temporary = tempfile::NamedTempFile::new()?;
    temporary.write_all(bytes)?;
    temporary
        .as_file()
        .set_permissions(Permissions::from_mode(0o400))?;
    let file = OpenOptions::new().read(true).open(temporary.path())?;
    temporary.close()?;
    Ok(file)
}

fn validate_len(len: u64) -> io::Result<usize> {
    if (1..=MAX_CONTEXT_BYTES as u64).contains(&len) {
        Ok(len as usize)
    } else {
        Err(invalid("Shared context exceeds the size limit or is empty"))
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_offer_reuses_the_sealed_descriptor_and_identical_frame() {
        let arena = SharedArena::new("reader", b"sample").unwrap();
        if !arena.handle().sealed {
            assert!(arena.sealed_offer(4096).is_err());
            return;
        }
        assert!(arena.sealed_offer(1).is_err());
        let (fd, encoded) = arena.sealed_offer(4096).unwrap();
        let (again, second) = arena.sealed_offer(4096).unwrap();
        assert_eq!(fd.as_raw_fd(), again.as_raw_fd());
        assert!(std::ptr::eq(encoded, second));
        assert_eq!(encoded[4..], serde_json::to_vec(arena.handle()).unwrap());
        assert_eq!(encoded[..4], ((encoded.len() - 4) as u32).to_be_bytes());
        assert!(arena.sealed_offer(1).is_err());
    }

    #[test]
    fn sealed_fd_round_trip_validates_size_and_hash() {
        let arena = SharedArena::new("owner", br#"{"ok":true}"#).unwrap();
        assert_eq!(arena.as_bytes(), br#"{"ok":true}"#);
        if !arena.handle().sealed {
            assert!(arena.try_clone_fd().is_err());
            return;
        }
        let again =
            SharedArena::from_sealed_fd(arena.try_clone_fd().unwrap(), arena.handle().clone())
                .unwrap();
        assert_eq!(again.as_bytes(), arena.as_bytes());
        let mut false_handle = arena.handle().clone();
        false_handle.byte_len += 1;
        assert!(SharedArena::from_sealed_fd(arena.try_clone_fd().unwrap(), false_handle).is_err());
    }
}
