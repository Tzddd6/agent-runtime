//! Blocking resident worker client (AF_UNIX on unix, stdio pipes on Windows).
//!
//! The wire protocol is the one implemented by the resident `aios-worker`
//! daemon and by the Python `_worker_main` reference implementation:
//!
//! * one frame per line (`NDJSON`), UTF-8, terminated by `\n`;
//! * the client writes plain NDJSON frames;
//! * the reader *additionally* accepts the optional 4-byte big-endian length
//!   prefixed framing documented in [`crate::daemon`] (a length prefix is
//!   recognisable because a JSON frame always starts with `{`, while any
//!   frame below 16 MiB starts its prefix with a `0x00` byte);
//! * every frame is capped at [`RESIDENT_FRAME_MAX_BYTES`].
//!
//! Timeouts are enforced by the caller: `ping`/`execute` take an explicit
//! timeout. Socket writes are bounded and the background reader has no idle timeout.
//! Any EOF, timeout or framing failure is surfaced as an [`std::io::Error`];
//! the supervisor uses that to decide that a resident worker crashed.
//!
//! A failed exchange poisons the client: the request/response stream may have
//! desynchronised, so every later call fails fast and the supervisor must
//! rebuild the worker instead of silently replaying work.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

#[cfg(unix)]
use std::path::Path;

use aios_proto::{
    decode_frame, encode_ndjson, ResidentRequest, ResidentResponse, PARAMETERS_MAX_BYTES,
    RESIDENT_FRAME_MAX_BYTES,
};
use serde_json::Value;

/// How long [`ResidentClient::shutdown`] waits for the daemon's goodbye frame.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Lifecycle of one client stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientState {
    /// Ready to send and receive.
    Open,
    /// A transport error desynchronised the stream; the client must be rebuilt.
    Poisoned,
    /// [`ResidentClient::shutdown`] completed (or the transport was already gone).
    Closed,
}

/// The transport backing one resident connection.
enum ClientIo {
    /// A connected AF_UNIX stream (the supervisor is the client; the resident
    /// worker is the listener when started with `--listen <socket>`).
    #[cfg(unix)]
    Unix {
        /// Writing side of the socket, with a per-request write timeout.
        stream: std::os::unix::net::UnixStream,
        /// Background frame reader sharing the socket.
        frames: FrameReader,
    },
    /// A child process stdin/stdout pipe pair (`aios-worker --stdio`).
    Pipe {
        /// Child stdin.
        writer: Box<dyn Write + Send>,
        /// Background frame reader for child stdout.
        frames: FrameReader,
    },
}

impl std::fmt::Debug for ClientIo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(unix)]
            ClientIo::Unix { .. } => formatter.write_str("ClientIo::Unix"),
            ClientIo::Pipe { .. } => formatter.write_str("ClientIo::Pipe"),
        }
    }
}

/// A blocking resident worker connection.
pub struct ResidentClient {
    pid: u32,
    state: ClientState,
    io: ClientIo,
}

impl std::fmt::Debug for ResidentClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResidentClient")
            .field("pid", &self.pid)
            .field("state", &self.state)
            .field("io", &self.io)
            .finish()
    }
}

impl ResidentClient {
    /// Connect to an AF_UNIX resident worker socket.
    ///
    /// Read timeouts are enforced at the request boundary. Idle connections
    /// remain usable regardless of the last request's timeout.
    ///
    /// # Errors
    /// Propagates the `connect`/`try_clone` failure.
    #[cfg(unix)]
    pub fn connect_unix(path: &Path) -> io::Result<Self> {
        let stream = std::os::unix::net::UnixStream::connect(path)?;
        let reader = stream.try_clone()?;
        Ok(Self {
            pid: 0,
            state: ClientState::Open,
            io: ClientIo::Unix {
                stream,
                frames: FrameReader::spawn(Box::new(reader)),
            },
        })
    }

    /// Build a client over an already-connected stdio pipe pair.
    ///
    /// `reader` is normally the child process stdout and `writer` its stdin
    /// (`aios-worker --stdio`).
    pub fn from_stdio<R, W>(reader: R, writer: W, pid: u32) -> Self
    where
        R: Read + Send + 'static,
        W: Write + Send + 'static,
    {
        Self {
            pid,
            state: ClientState::Open,
            io: ClientIo::Pipe {
                writer: Box::new(writer),
                frames: FrameReader::spawn(Box::new(reader)),
            },
        }
    }

    /// Record the real process id (used for AF_UNIX clients where the
    /// connection itself carries no pid).
    #[cfg(unix)]
    pub(crate) fn set_pid(&mut self, pid: u32) {
        self.pid = pid;
    }

    /// The resident worker pid this client talks to (0 when unknown).
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Ask the worker for liveness, pid, RSS and timestamp.
    ///
    /// # Errors
    /// Returns an [`std::io::Error`] on timeout, EOF, framing failure or an
    /// invalid response document.
    pub fn ping(&mut self, timeout: Duration) -> io::Result<ResidentResponse> {
        self.exchange(&ResidentRequest::Ping, timeout)
    }

    /// Execute one operation on the resident worker.
    ///
    /// # Errors
    /// Returns an [`std::io::Error`] on timeout, EOF, framing failure, an
    /// invalid response document, or parameters above the 512 KiB contract
    /// limit.
    pub fn execute(
        &mut self,
        operation: &str,
        params: &Value,
        timeout: Duration,
    ) -> io::Result<ResidentResponse> {
        let parameters = serde_json::to_vec(params)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        if parameters.len() > PARAMETERS_MAX_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("ticket parameters exceed {PARAMETERS_MAX_BYTES} bytes"),
            ));
        }
        self.exchange(
            &ResidentRequest::Exec {
                operation: operation.to_owned(),
                params: params.clone(),
            },
            timeout,
        )
    }

    /// Ask the daemon to shut down and wait (bounded) for its acknowledgement.
    ///
    /// Idempotent: a second call is a no-op, and a worker that is already gone
    /// is treated as stopped.
    ///
    /// # Errors
    /// Returns the write failure only when it does not look like a closed peer.
    pub fn shutdown(&mut self) -> io::Result<()> {
        match self.state {
            ClientState::Closed => return Ok(()),
            ClientState::Poisoned => {
                self.state = ClientState::Closed;
                return Ok(());
            }
            ClientState::Open => {}
        }
        let frame = match encode_ndjson(&ResidentRequest::Shutdown) {
            Ok(frame) => frame,
            Err(error) => {
                self.state = ClientState::Poisoned;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    error.to_string(),
                ));
            }
        };
        match self.write_frame(&frame, SHUTDOWN_TIMEOUT) {
            Ok(()) => {
                // The daemon answers before exiting; a timeout or EOF still
                // means the worker is going away, which is what we asked for.
                let _ = self.read_response(SHUTDOWN_TIMEOUT);
            }
            Err(error) if is_peer_gone(&error) => {}
            Err(error) => {
                self.state = ClientState::Poisoned;
                return Err(error);
            }
        }
        self.state = ClientState::Closed;
        Ok(())
    }

    /// Send one request and decode the next response frame.
    fn exchange(
        &mut self,
        request: &ResidentRequest,
        timeout: Duration,
    ) -> io::Result<ResidentResponse> {
        self.ensure_open()?;
        let frame = encode_ndjson(request)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        if frame.len() > RESIDENT_FRAME_MAX_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("resident frame exceeds {RESIDENT_FRAME_MAX_BYTES} bytes"),
            ));
        }
        if let Err(error) = self.write_frame(&frame, timeout) {
            self.state = ClientState::Poisoned;
            return Err(error);
        }
        let response = match self.read_response(timeout) {
            Ok(response) => response,
            Err(error) => {
                self.state = ClientState::Poisoned;
                return Err(error);
            }
        };
        if let Some(pid) = response.pid {
            self.pid = pid;
        }
        Ok(response)
    }

    /// Write one complete frame, flushing it to the peer.
    #[cfg_attr(not(unix), allow(unused_variables))]
    fn write_frame(&mut self, frame: &[u8], timeout: Duration) -> io::Result<()> {
        match &mut self.io {
            #[cfg(unix)]
            ClientIo::Unix { stream, .. } => {
                stream.set_write_timeout(Some(timeout))?;
                stream.write_all(frame)?;
                stream.flush()
            }
            ClientIo::Pipe { writer, .. } => {
                writer.write_all(frame)?;
                writer.flush()
            }
        }
    }

    /// Read and decode one response frame with a timeout.
    fn read_response(&self, timeout: Duration) -> io::Result<ResidentResponse> {
        let frame = match &self.io {
            #[cfg(unix)]
            ClientIo::Unix { frames, .. } => frames.recv(timeout)?,
            ClientIo::Pipe { frames, .. } => frames.recv(timeout)?,
        };
        decode_frame::<ResidentResponse>(&frame).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid resident response: {error}"),
            )
        })
    }

    /// Validate that the stream may still be used.
    fn ensure_open(&self) -> io::Result<()> {
        match self.state {
            ClientState::Open => Ok(()),
            ClientState::Poisoned => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "resident client is unusable after a transport failure",
            )),
            ClientState::Closed => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "resident client is closed",
            )),
        }
    }
}

impl Drop for ResidentClient {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let ClientIo::Unix { stream, .. } = &self.io {
            // The reader holds a cloned socket; dropping only this handle
            // cannot interrupt its blocking read.
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }
}

/// Whether an I/O error means the peer has already gone away.
fn is_peer_gone(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
            | io::ErrorKind::UnexpectedEof
    )
}

/// Background frame reader: blocking reads are decoupled from the caller's
/// timeout so the same timeout policy works for pipes and sockets.
struct FrameReader {
    receiver: Receiver<io::Result<Vec<u8>>>,
}

impl std::fmt::Debug for FrameReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("FrameReader")
    }
}

impl FrameReader {
    /// Spawn the detached reader thread.
    fn spawn(reader: Box<dyn Read + Send>) -> Self {
        let (sender, receiver) = mpsc::sync_channel(1);
        let mut reader = BufReader::with_capacity(16 * 1024, reader);
        let spawn_result = std::thread::Builder::new()
            .name("aios-resident-frames".to_owned())
            .spawn(move || loop {
                match read_protocol_frame(&mut reader) {
                    Ok(Some(frame)) => {
                        if sender.send(Ok(frame)).is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        let _ = sender.send(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "resident worker closed the connection",
                        )));
                        return;
                    }
                    Err(error) => {
                        let _ = sender.send(Err(error));
                        return;
                    }
                }
            });
        if let Err(error) = spawn_result {
            // The receiver stays connected to nothing, so every read reports
            // the spawn failure clearly instead of blocking forever.
            let (sender, receiver) = mpsc::channel();
            let _ = sender.send(Err(io::Error::other(format!(
                "failed to start resident frame reader: {error}"
            ))));
            return Self { receiver };
        }
        Self { receiver }
    }

    /// Wait at most `timeout` for the next frame.
    fn recv(&self, timeout: Duration) -> io::Result<Vec<u8>> {
        match self.receiver.recv_timeout(timeout) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "resident worker did not answer within {} ms",
                    timeout.as_millis()
                ),
            )),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "resident worker closed the connection",
            )),
        }
    }
}

/// Read one frame from the transport, accepting both NDJSON and the optional
/// 4-byte big-endian length prefix framing.
///
/// Returns `Ok(None)` only for a clean EOF at a frame boundary.
fn read_protocol_frame(reader: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    loop {
        let first = match reader.fill_buf() {
            Ok([]) => return Ok(None),
            Ok(buffer) => buffer[0],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if first == 0 {
            reader.consume(1);
            // Length-prefixed frame: first byte of the u32 is always 0 for a
            // legal frame (the cap is far below 16 MiB).
            let mut length = [0u8; 4];
            reader.read_exact(&mut length[1..])?;
            let length = u32::from_be_bytes(length) as usize;
            if length == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "resident frame length is zero",
                ));
            }
            if length > RESIDENT_FRAME_MAX_BYTES {
                return Err(frame_too_large());
            }
            let mut frame = vec![0u8; length];
            reader.read_exact(&mut frame)?;
            return Ok(Some(frame));
        }
        let mut frame = Vec::new();
        loop {
            let buffer = match reader.fill_buf() {
                Ok([]) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "resident frame ended without a newline",
                    ))
                }
                Ok(buffer) => buffer,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            let newline = buffer.iter().position(|&byte| byte == b'\n');
            let length = newline.unwrap_or(buffer.len());
            if frame.len() + length > RESIDENT_FRAME_MAX_BYTES {
                return Err(frame_too_large());
            }
            frame.extend_from_slice(&buffer[..length]);
            reader.consume(length + usize::from(newline.is_some()));
            if newline.is_some() {
                break;
            }
        }
        if frame.last() == Some(&b'\r') {
            frame.pop();
        }
        if frame.is_empty() {
            // Tolerate blank keep-alive lines.
            continue;
        }
        return Ok(Some(frame));
    }
}

fn frame_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("resident frame exceeds {RESIDENT_FRAME_MAX_BYTES} bytes"),
    )
}
