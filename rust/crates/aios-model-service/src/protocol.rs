//! Wire protocol types and bounded length-prefixed framing for `aios-model-service`.

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::{self, Read, Write};
use zeroize::{Zeroize, Zeroizing};

/// Maximum wire frame payload size (16 MiB).
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

/// Default request timeout in milliseconds (120 seconds).
pub const DEFAULT_TIMEOUT_MS: u64 = 120_000;

/// Request frame sent from client to model service.
#[derive(Serialize, Deserialize)]
pub struct ClientFrame {
    pub id: u64,
    pub op: String,
    #[serde(default)]
    pub value: serde_json::Value,
}

impl std::fmt::Debug for ClientFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientFrame")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Drop for ClientFrame {
    fn drop(&mut self) {
        if self.op == "save" {
            wipe_value(&mut self.value);
        }
    }
}

fn wipe_value(value: &mut serde_json::Value) {
    use serde_json::Value;
    match value {
        Value::String(text) => text.zeroize(),
        Value::Array(items) => items.iter_mut().for_each(wipe_value),
        Value::Object(items) => {
            for (mut name, mut value) in std::mem::take(items) {
                name.zeroize();
                wipe_value(&mut value);
            }
        }
        _ => {}
    }
}

/// Response / stream frame sent from model service to client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerFrame {
    pub id: u64,
    pub kind: String,
    pub payload: serde_json::Value,
}

impl ServerFrame {
    pub fn hello(payload: &HelloPayload) -> Self {
        Self {
            id: 0,
            kind: "hello".to_string(),
            payload: serde_json::to_value(payload).unwrap_or(serde_json::Value::Null),
        }
    }

    pub fn delta(id: u64, delta: &str) -> Self {
        Self {
            id,
            kind: "delta".to_string(),
            payload: serde_json::json!({ "delta": delta }),
        }
    }

    pub fn result(id: u64, payload: serde_json::Value) -> Self {
        Self {
            id,
            kind: "result".to_string(),
            payload,
        }
    }

    pub fn error(id: u64, code: &str, message: &str) -> Self {
        Self {
            id,
            kind: "error".to_string(),
            payload: serde_json::json!({
                "code": code,
                "message": message,
            }),
        }
    }
}

/// Initial handshake payload sent by the service on startup (frame id 0).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloPayload {
    pub protocol: u32,
    pub pid: u32,
    pub dumpable: Option<i32>,
    pub transport: String,
}

/// Read one u32-BE length-prefixed JSON frame. Returns `Ok(None)` on clean EOF at boundary.
pub fn read_frame<R: Read, T: DeserializeOwned>(reader: &mut R) -> io::Result<Option<T>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf[..1]) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    reader.read_exact(&mut len_buf[1..])?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame length out of bounds: {len}"),
        ));
    }
    let mut buf = Zeroizing::new(vec![0u8; len]);
    reader.read_exact(&mut buf)?;
    let frame = serde_json::from_slice::<T>(&buf)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid model-service frame"))?;
    Ok(Some(frame))
}

/// Write one u32-BE length-prefixed JSON frame and flush.
pub fn write_frame<W: Write, T: Serialize>(writer: &mut W, frame: &T) -> io::Result<()> {
    // Count without storing bytes first. Growing an ordinary Vec would abandon
    // previous allocations containing parts of an authorization frame.
    struct FrameLength(usize);
    impl Write for FrameLength {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            if self.0 > MAX_FRAME {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "frame too large",
                ));
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut length = FrameLength(0);
    serde_json::to_writer(&mut length, frame)?;
    let len = length.0 as u32;
    let mut payload = Zeroizing::new(vec![0; length.0]);
    serde_json::to_writer(&mut payload[..], frame)?;
    writer.write_all(&len.to_be_bytes())?;
    writer.write_all(&payload)?;
    writer.flush()
}
