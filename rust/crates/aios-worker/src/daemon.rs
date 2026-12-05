//! Resident worker protocol server (`aios-worker --stdio` / `--listen`).
//! OWNER: worker-tools
//!
//! One frame per line of NDJSON, exactly like the Python
//! `aios.os_kernel.worker_supervisor._worker_main` process, with an optional
//! four-byte big-endian length prefix on the request side (a frame whose first
//! byte is not `{` is read as a prefixed frame). Responses are always plain
//! NDJSON. Requests are processed sequentially; `shutdown` answers with
//! `{"ok":true,"bye":true}` and then terminates the server.

use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
#[cfg(unix)]
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use aios_proto::{encode_ndjson, Operation, ResidentResponse, RESIDENT_FRAME_MAX_BYTES};
use serde_json::Value;

use crate::tools;

/// First byte of an NDJSON frame (`{`); anything else means length-prefixed.
const JSON_OBJECT_OPEN: u8 = b'{';

/// Current wall-clock time in seconds since the Unix epoch (`time.time()`).
fn now_ts() -> f64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_secs_f64(),
        Err(_) => 0.0,
    }
}

/// Resident set size of this process in bytes, when the platform exposes it.
fn self_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        for line in status.lines() {
            if let Some(value) = line.strip_prefix("VmRSS:") {
                let kib = value.split_whitespace().next()?.parse::<u64>().ok()?;
                return Some(kib * 1024);
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        // Windows can fall back to `null`; the supervisor treats it as unknown.
        None
    }
}

fn encode_response(response: &ResidentResponse) -> Vec<u8> {
    match encode_ndjson(response) {
        Ok(mut bytes) => {
            if bytes.len() > RESIDENT_FRAME_MAX_BYTES {
                bytes = b"{\"ok\":false,\"error\":\"ValueError: response exceeds the resident frame limit\"}\n"
                    .to_vec();
            }
            bytes
        }
        Err(_) => b"{\"ok\":false,\"error\":\"ValueError: response encoding failed\"}\n".to_vec(),
    }
}

/// What the server should do after handling one request frame.
enum Step {
    /// Keep serving; the payload is the encoded response frame.
    Continue(Vec<u8>),
    /// Write the payload and terminate the server.
    Shutdown(Vec<u8>),
}

/// Execute one request frame and produce the wire response.
///
/// The accepted requests and responses mirror the Python resident worker:
/// `ping`, `exec`, `shutdown`, unknown ops and malformed JSON all answer with
/// the same field names and (for the error paths) the same message vocabulary.
fn handle_frame(frame: &[u8], sandbox: Option<&aios_proto::SandboxReport>) -> Step {
    let encode = |mut response: ResidentResponse| {
        response.sandbox = sandbox.cloned();
        encode_response(&response)
    };
    let text = match std::str::from_utf8(frame) {
        Ok(text) => text,
        Err(_) => {
            return Step::Continue(encode(ResidentResponse::failed(
                "JSONDecodeError: request frame is not valid UTF-8",
            )))
        }
    };
    let value: Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(error) => {
            return Step::Continue(encode(ResidentResponse::failed(format!(
                "JSONDecodeError: {error}"
            ))))
        }
    };
    let op = value
        .get("op")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    match op.as_str() {
        "ping" => Step::Continue(encode(ResidentResponse::pong(
            std::process::id(),
            self_rss_bytes(),
            now_ts(),
        ))),
        "shutdown" => Step::Shutdown(encode(ResidentResponse::goodbye())),
        "exec" => Step::Continue(encode(execute_request(&value))),
        other => Step::Continue(encode(ResidentResponse::failed(format!(
            "Unknown worker op: {other}"
        )))),
    }
}

/// `{"op":"exec","operation":...,"params":...}`.
fn execute_request(value: &Value) -> ResidentResponse {
    let Some(operation_name) = value.get("operation").and_then(Value::as_str) else {
        return ResidentResponse::failed("KeyError: 'operation'");
    };
    // Python uses `req.get("params") or {}`, so a missing/null parameter
    // object behaves like `{}`.
    let params = value.get("params").cloned().unwrap_or(Value::Null);
    let operation = match Operation::parse(operation_name) {
        Some(operation) if operation.is_native() => operation,
        _ => return ResidentResponse::failed("ValueError: Unsupported isolated operation"),
    };
    match tools::execute(operation, &params) {
        Ok(result) => ResidentResponse::executed(std::process::id(), result),
        Err(error) => ResidentResponse::failed(error.python_message()),
    }
}

fn frame_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("resident frame exceeds {RESIDENT_FRAME_MAX_BYTES} bytes"),
    )
}

/// Read one frame of the resident protocol from a blocking reader.
///
/// Returns `Ok(None)` on a clean end of stream. Leading whitespace/blank lines
/// are skipped, and the frame kind is decided from the first meaningful byte:
/// printable ASCII (including malformed JSON such as `not json`) is a text
/// line so the caller can answer with a `JSONDecodeError` frame, while a
/// non-printable first byte can only be a four-byte big-endian length (every
/// accepted length is below 2 MiB, so its first byte is `0x00`).
fn read_frame<R: BufRead>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    loop {
        let peek = reader.fill_buf()?;
        if peek.is_empty() {
            return Ok(None);
        }
        let first = peek[0];
        if matches!(first, b'\n' | b'\r' | b' ' | b'\t') {
            reader.consume(1);
            continue;
        }
        let text_frame = first == JSON_OBJECT_OPEN || (0x20..=0x7e).contains(&first);
        let frame = if text_frame {
            read_line_frame(reader)?
        } else {
            Some(read_length_prefixed_frame(reader)?)
        };
        match frame {
            None => return Ok(None),
            Some(frame) if frame.is_empty() => continue,
            Some(frame) => return Ok(Some(frame)),
        }
    }
}

/// Read one newline-terminated NDJSON frame.
fn read_line_frame<R: BufRead>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return if frame.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trim_carriage_return(frame)))
            };
        }
        if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
            frame.extend_from_slice(&available[..position]);
            let consumed = position + 1;
            reader.consume(consumed);
            if frame.len() > RESIDENT_FRAME_MAX_BYTES {
                return Err(frame_too_large());
            }
            return Ok(Some(trim_carriage_return(frame)));
        }
        let consumed = available.len();
        frame.extend_from_slice(available);
        reader.consume(consumed);
        if frame.len() > RESIDENT_FRAME_MAX_BYTES {
            return Err(frame_too_large());
        }
    }
}

fn trim_carriage_return(mut frame: Vec<u8>) -> Vec<u8> {
    if frame.last() == Some(&b'\r') {
        frame.pop();
    }
    frame
}

/// Read one four-byte big-endian length-prefixed frame.
fn read_length_prefixed_frame<R: Read>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut header = [0u8; 4];
    reader.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header) as usize;
    if length > RESIDENT_FRAME_MAX_BYTES {
        return Err(frame_too_large());
    }
    let mut frame = vec![0u8; length];
    reader.read_exact(&mut frame)?;
    Ok(frame)
}

/// Serve one blocking NDJSON connection until EOF or `shutdown`.
///
/// # Errors
/// Propagates I/O failures from the underlying reader/writer.
pub fn serve<R: BufRead, W: Write>(reader: &mut R, writer: &mut W) -> io::Result<()> {
    serve_with_sandbox(reader, writer, None)
}

fn serve_with_sandbox<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    sandbox: Option<&aios_proto::SandboxReport>,
) -> io::Result<()> {
    loop {
        let Some(frame) = read_frame(reader)? else {
            return Ok(());
        };
        match handle_frame(&frame, sandbox) {
            Step::Continue(response) => {
                writer.write_all(&response)?;
                writer.flush()?;
            }
            Step::Shutdown(response) => {
                writer.write_all(&response)?;
                writer.flush()?;
                return Ok(());
            }
        }
    }
}

/// Resident worker over stdin/stdout (`aios-worker --stdio`).
///
/// Nothing besides protocol frames is ever written to stdout.
///
/// # Errors
/// Propagates I/O failures from stdin/stdout.
pub fn serve_stdio() -> io::Result<()> {
    serve_stdio_with_sandbox(None)
}

pub fn serve_stdio_with_sandbox(sandbox: Option<&aios_proto::SandboxReport>) -> io::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = BufWriter::new(stdout.lock());
    serve_with_sandbox(&mut reader, &mut writer, sandbox)
}

/// Resident worker over an AF_UNIX socket (`aios-worker --listen <path>`).
///
/// The worker is the server: it unlinks a stale socket, binds, accepts exactly
/// one connection (the Python supervisor's `listen(1)` behaviour), serves it
/// and always removes the socket path again on exit.
///
/// # Errors
/// Propagates socket binding/accept/transport failures.
#[cfg(unix)]
pub fn serve_unix(path: &Path) -> io::Result<()> {
    serve_unix_with_sandbox(path, None)
}

#[cfg(unix)]
pub fn serve_unix_with_sandbox(
    path: &Path,
    sandbox: Option<&aios_proto::SandboxReport>,
) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve_unix_async(path, sandbox, || Ok(())));
    let _ = std::fs::remove_file(path);
    result
}

#[cfg(target_os = "linux")]
pub(crate) fn warm_resident() -> io::Result<()> {
    match handle_frame(
        br#"{"op":"exec","operation":"math.calculate","params":{"expression":"2+2"}}"#,
        None,
    ) {
        Step::Continue(response) if serde_json::from_slice::<ResidentResponse>(&response)?.ok => {
            Ok(())
        }
        _ => Err(io::Error::other("Native worker prewarm failed")),
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn serve_fresh_unix(
    path: &Path,
    sandbox: &aios_proto::SandboxReport,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut bound = false;
    let result = runtime.block_on(serve_unix_async(path, Some(sandbox), || {
        bound = true;
        ready()
    }));
    if bound {
        let _ = std::fs::remove_file(path);
    }
    result
}

#[cfg(unix)]
async fn serve_unix_async(
    path: &Path,
    sandbox: Option<&aios_proto::SandboxReport>,
    ready: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt};

    async fn read_line_frame_async<R: AsyncBufRead + Unpin>(
        reader: &mut R,
    ) -> io::Result<Option<Vec<u8>>> {
        let mut frame = Vec::new();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return if frame.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trim_carriage_return(frame)))
                };
            }
            if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
                frame.extend_from_slice(&available[..position]);
                let consumed = position + 1;
                reader.consume(consumed);
                if frame.len() > RESIDENT_FRAME_MAX_BYTES {
                    return Err(frame_too_large());
                }
                return Ok(Some(trim_carriage_return(frame)));
            }
            let consumed = available.len();
            frame.extend_from_slice(available);
            reader.consume(consumed);
            if frame.len() > RESIDENT_FRAME_MAX_BYTES {
                return Err(frame_too_large());
            }
        }
    }

    async fn read_length_prefixed_frame_async<R: AsyncRead + Unpin>(
        reader: &mut R,
    ) -> io::Result<Vec<u8>> {
        let mut header = [0u8; 4];
        reader.read_exact(&mut header).await?;
        let length = u32::from_be_bytes(header) as usize;
        if length > RESIDENT_FRAME_MAX_BYTES {
            return Err(frame_too_large());
        }
        let mut frame = vec![0u8; length];
        reader.read_exact(&mut frame).await?;
        Ok(frame)
    }

    async fn read_frame_async<R: AsyncBufRead + Unpin>(
        reader: &mut R,
    ) -> io::Result<Option<Vec<u8>>> {
        loop {
            let peek = reader.fill_buf().await?;
            if peek.is_empty() {
                return Ok(None);
            }
            let first = peek[0];
            if matches!(first, b'\n' | b'\r' | b' ' | b'\t') {
                reader.consume(1);
                continue;
            }
            let text_frame = first == JSON_OBJECT_OPEN || (0x20..=0x7e).contains(&first);
            let frame = if text_frame {
                read_line_frame_async(reader).await?
            } else {
                Some(read_length_prefixed_frame_async(reader).await?)
            };
            match frame {
                None => return Ok(None),
                Some(frame) if frame.is_empty() => continue,
                Some(frame) => return Ok(Some(frame)),
            }
        }
    }

    let listener = tokio::net::UnixListener::bind(path)?;
    ready()?;
    let (stream, _address) = listener.accept().await?;
    drop(listener);
    let (read_half, write_half) = stream.into_split();
    let mut reader = tokio::io::BufReader::new(read_half);
    let mut writer = tokio::io::BufWriter::new(write_half);
    loop {
        let Some(frame) = read_frame_async(&mut reader).await? else {
            return Ok(());
        };
        match handle_frame(&frame, sandbox) {
            Step::Continue(response) => {
                writer.write_all(&response).await?;
                writer.flush().await?;
            }
            Step::Shutdown(response) => {
                writer.write_all(&response).await?;
                writer.flush().await?;
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn run_session(input: &[u8]) -> String {
        let mut reader = BufReader::new(Cursor::new(input.to_vec()));
        let mut output = Vec::new();
        serve(&mut reader, &mut output).unwrap();
        String::from_utf8(output).unwrap()
    }

    #[test]
    fn ping_exec_and_shutdown_round_trip() {
        let output = run_session(
            b"{\"op\":\"ping\"}\n{\"op\":\"exec\",\"operation\":\"math.calculate\",\"params\":{\"expression\":\"(10+5)*2\"}}\n{\"op\":\"shutdown\"}\n",
        );
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 3);
        let ping: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(ping["ok"], true);
        assert_eq!(ping["pid"], std::process::id());
        assert!(ping["ts"].as_f64().unwrap() > 0.0);
        let exec: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(exec["ok"], true);
        assert_eq!(exec["result"]["result"], 30);
        assert_eq!(exec["pid"], std::process::id());
        let shutdown: Value = serde_json::from_str(lines[2]).unwrap();
        assert_eq!(shutdown["ok"], true);
        assert_eq!(shutdown["bye"], true);
    }

    #[test]
    fn unknown_op_and_bad_json_report_python_style_errors() {
        let output = run_session(b"{\"op\":\"explode\"}\nnot json\n{\"op\":\"shutdown\"}\n");
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 3);
        let unknown: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(unknown["ok"], false);
        assert_eq!(unknown["error"], "Unknown worker op: explode");
        let bad: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(bad["ok"], false);
        assert!(bad["error"]
            .as_str()
            .unwrap()
            .starts_with("JSONDecodeError:"));
    }

    #[test]
    fn failed_tool_execution_is_an_error_frame() {
        let output = run_session(
            b"{\"op\":\"exec\",\"operation\":\"math.calculate\",\"params\":{\"expression\":\"2**64\"}}\n{\"op\":\"shutdown\"}\n",
        );
        let lines: Vec<&str> = output.lines().collect();
        let response: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(response["ok"], false);
        assert!(response["error"]
            .as_str()
            .unwrap()
            .starts_with("ValueError:"));
    }

    #[test]
    fn length_prefixed_frames_are_accepted() {
        let mut input = Vec::new();
        for payload in [
            br#"{"op":"ping"}"#.as_slice(),
            br#"{"op":"exec","operation":"text.stats","params":{"text":"one two"}}"#.as_slice(),
            br#"{"op":"shutdown"}"#.as_slice(),
        ] {
            input.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            input.extend_from_slice(payload);
        }
        let output = run_session(&input);
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 3);
        let stats: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(stats["result"]["words"], 2);
    }

    #[test]
    fn blank_lines_are_ignored_and_eof_terminates() {
        let output = run_session(b"\n{\"op\":\"ping\"}\n\n");
        assert_eq!(output.lines().count(), 1);
    }
}
