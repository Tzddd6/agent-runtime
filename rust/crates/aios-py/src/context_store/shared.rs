//! Scoped transfer of sealed context descriptors to Linux Python processes.

use aios_ipc::unix_fd::{
    accept_with_timeout, peer_credentials, receive_fd, send_fd, PeerCredentials,
};
use aios_proto::MemfdContextHandle;
use aios_storage::shared_arena::SharedArena;
use pyo3::{exceptions::PyValueError, prelude::*};
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, IntoRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const MAX_HANDLE_BYTES: usize = 4096;
const CONTROL_OVERHEAD_BYTES: usize = 5; // u32 length plus the SCM_RIGHTS marker byte.

type ExpectedPeer = (u32, u32, u32);

fn credentials((pid, uid, gid): ExpectedPeer) -> PeerCredentials {
    PeerCredentials { pid, uid, gid }
}

fn check_peer(stream: &UnixStream, expected: PeerCredentials) -> io::Result<()> {
    if peer_credentials(stream)? != expected {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Unexpected context IPC peer",
        ));
    }
    Ok(())
}

fn deadline(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .ok()
        .filter(|duration| !duration.is_zero() && *duration <= Duration::from_secs(120))
        .ok_or_else(|| {
            PyValueError::new_err("Context IPC timeout must be positive and at most 120s")
        })
}

#[pyclass(frozen, module = "_aios_native")]
pub(super) struct NativeSharedContext {
    arena: Arc<SharedArena>,
    ipc_bytes: usize,
}

impl NativeSharedContext {
    pub(super) fn local(arena: Arc<SharedArena>) -> Self {
        Self {
            arena,
            ipc_bytes: 0,
        }
    }
}

#[pymethods]
impl NativeSharedContext {
    #[getter]
    fn sealed(&self) -> bool {
        self.arena.handle().sealed
    }

    #[getter]
    fn byte_len(&self) -> u64 {
        self.arena.handle().byte_len
    }

    #[getter]
    fn ipc_bytes(&self) -> usize {
        self.ipc_bytes
    }

    #[getter]
    fn sha256(&self) -> String {
        self.arena.handle().sha256.clone()
    }

    /// The caller owns this descriptor and must close it after creating a mapping.
    fn dup_fd(&self) -> PyResult<RawFd> {
        self.arena
            .try_clone_fd()
            .map(IntoRawFd::into_raw_fd)
            .map_err(Into::into)
    }

    #[pyo3(signature = (socket_path, peer, timeout_s=10.0))]
    fn send_to(
        &self,
        py: Python<'_>,
        socket_path: PathBuf,
        peer: ExpectedPeer,
        timeout_s: f64,
    ) -> PyResult<usize> {
        let timeout = deadline(timeout_s)?;
        py.detach(|| -> io::Result<usize> {
            let expected = credentials(peer);
            let mut stream = UnixStream::connect(socket_path)?;
            stream.set_write_timeout(Some(timeout))?;
            check_peer(&stream, expected)?;
            if aios_storage::optimization_enabled("B7") {
                let (fd, frame) = self.arena.sealed_offer(MAX_HANDLE_BYTES)?;
                stream.write_all(frame)?;
                send_fd(&stream, fd, expected)?;
                return Ok(frame.len() + 1);
            }
            let fd = self.arena.try_clone_fd()?;
            let metadata = serde_json::to_vec(self.arena.handle())?;
            if metadata.len() > MAX_HANDLE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Context handle exceeds its size limit",
                ));
            }
            stream.write_all(&(metadata.len() as u32).to_be_bytes())?;
            stream.write_all(&metadata)?;
            send_fd(&stream, fd.as_fd(), expected)?;
            Ok(metadata.len() + CONTROL_OVERHEAD_BYTES)
        })
        .map_err(Into::into)
    }
}

#[pyclass(frozen, module = "_aios_native")]
pub(super) struct NativeContextReceiver {
    listener: UnixListener,
}

#[pymethods]
impl NativeContextReceiver {
    /// Bind a new socket. The caller owns the socket pathname and its cleanup.
    #[new]
    fn new(socket_path: PathBuf) -> PyResult<Self> {
        UnixListener::bind(socket_path)
            .map(|listener| Self { listener })
            .map_err(Into::into)
    }

    #[pyo3(signature = (peer, timeout_s=10.0))]
    fn accept(
        &self,
        py: Python<'_>,
        peer: ExpectedPeer,
        timeout_s: f64,
    ) -> PyResult<NativeSharedContext> {
        let timeout = deadline(timeout_s)?;
        py.detach(|| -> io::Result<NativeSharedContext> {
            let mut stream = accept_with_timeout(&self.listener, timeout)?;
            stream.set_read_timeout(Some(timeout))?;
            let expected = credentials(peer);
            check_peer(&stream, expected)?;
            let mut length = [0; 4];
            stream.read_exact(&mut length)?;
            let len = u32::from_be_bytes(length) as usize;
            if !(1..=MAX_HANDLE_BYTES).contains(&len) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Invalid context handle size",
                ));
            }
            let mut metadata = vec![0; len];
            stream.read_exact(&mut metadata)?;
            let handle: MemfdContextHandle = serde_json::from_slice(&metadata)?;
            let fd = receive_fd(&stream, expected)?;
            let arena = Arc::new(SharedArena::from_sealed_fd(fd, handle)?);
            Ok(NativeSharedContext {
                arena,
                ipc_bytes: len + CONTROL_OVERHEAD_BYTES,
            })
        })
        .map_err(Into::into)
    }
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<NativeSharedContext>()?;
    module.add_class::<NativeContextReceiver>()?;
    Ok(())
}
