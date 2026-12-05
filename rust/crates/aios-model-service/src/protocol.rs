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
    let mut buf = Zeroizing::new(vec![0u8; frame_length(len_buf)?]);
    reader.read_exact(&mut buf)?;
    decode_frame(&buf).map(Some)
}

pub(crate) fn frame_length(header: [u8; 4]) -> io::Result<usize> {
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame length out of bounds: {len}"),
        ));
    }
    Ok(len)
}

pub(crate) fn decode_frame<T: DeserializeOwned>(payload: &[u8]) -> io::Result<T> {
    serde_json::from_slice(payload)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid model-service frame"))
}

// Wipe previous allocations when a frame grows; save requests can contain credentials.
struct ZeroizingBuffer(Zeroizing<Vec<u8>>);

impl Write for ZeroizingBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let limit = MAX_FRAME + 4;
        let required = self.0.len().saturating_add(bytes.len());
        if required > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "frame too large",
            ));
        }
        if required > self.0.capacity() {
            let capacity = required.max(self.0.capacity().saturating_mul(2)).min(limit);
            let mut replacement = Zeroizing::new(Vec::with_capacity(capacity));
            replacement.extend_from_slice(&self.0);
            self.0 = replacement;
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode_frame<T: Serialize>(frame: &T) -> io::Result<Zeroizing<Vec<u8>>> {
    let mut output = ZeroizingBuffer(Zeroizing::new(Vec::with_capacity(256)));
    output.0.extend_from_slice(&[0; 4]);
    serde_json::to_writer(&mut output, frame)?;
    let len = (output.0.len() - 4) as u32;
    output.0[..4].copy_from_slice(&len.to_be_bytes());
    Ok(output.0)
}

/// Write one u32-BE length-prefixed JSON frame and flush.
pub fn write_frame<W: Write, T: Serialize>(writer: &mut W, frame: &T) -> io::Result<()> {
    writer.write_all(&encode_frame(frame)?)?;
    writer.flush()
}
