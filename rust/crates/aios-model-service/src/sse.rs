//! Byte-level incremental UTF-8 SSE framing decoder.

use crate::streaming::StreamError;

const UTF8_BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];

#[derive(Debug, Clone, Copy)]
enum BomState {
    Checking { buf: [u8; 3], len: usize },
    Done,
}

/// Incremental SSE event decoder with per-event and total-wire byte caps.
pub struct SseDecoder {
    event_limit: usize,
    wire_bytes: usize,
    event_size: usize,
    bom: BomState,
    pending_cr: bool,
    line_buf: Vec<u8>,
    validated_up_to: usize,
    data: Vec<String>,
}

impl SseDecoder {
    pub fn new(event_limit: usize) -> Self {
        Self {
            event_limit,
            wire_bytes: 0,
            event_size: 0,
            bom: BomState::Checking {
                buf: [0; 3],
                len: 0,
            },
            pending_cr: false,
            line_buf: Vec::new(),
            validated_up_to: 0,
            data: Vec::new(),
        }
    }

    pub fn feed(
        &mut self,
        chunk: &[u8],
        on_event: &mut dyn FnMut(String) -> Result<(), StreamError>,
    ) -> Result<(), StreamError> {
        self.feed_until(chunk, &mut |data| on_event(data).map(|()| false))
    }

    /// Stop decoding at the protocol's terminal event, even in a buffered HTTP chunk.
    pub(crate) fn feed_until(
        &mut self,
        chunk: &[u8],
        on_event: &mut dyn FnMut(String) -> Result<bool, StreamError>,
    ) -> Result<(), StreamError> {
        let wire_cap = self.event_limit.saturating_mul(8);
        self.wire_bytes = self.wire_bytes.saturating_add(chunk.len());
        if self.wire_bytes > wire_cap {
            return Err(StreamError::new("SSE_LIMIT", "SSE wire limit exceeded"));
        }

        if chunk.is_empty() {
            return Ok(());
        }

        let mut offset = 0;
        if let BomState::Checking { mut buf, mut len } = self.bom {
            while offset < chunk.len() {
                let b = chunk[offset];
                if b == UTF8_BOM[len] {
                    buf[len] = b;
                    len += 1;
                    offset += 1;
                    if len == 3 {
                        self.bom = BomState::Done;
                        break;
                    }
                    self.bom = BomState::Checking { buf, len };
                } else {
                    self.bom = BomState::Done;
                    if len > 0 {
                        self.process_bytes(&buf[..len], on_event)?;
                    }
                    break;
                }
            }
        }

        if offset < chunk.len() {
            self.process_bytes(&chunk[offset..], on_event)?;
        }

        Ok(())
    }

    pub fn finish(self) -> Result<(), StreamError> {
        if let BomState::Checking { len, .. } = self.bom {
            if len > 0 {
                return Err(StreamError::new("SSE_UTF8", "Invalid UTF-8 in SSE stream"));
            }
        }
        if self.validated_up_to != self.line_buf.len() {
            return Err(StreamError::new("SSE_UTF8", "Invalid UTF-8 in SSE stream"));
        }
        Ok(())
    }

    fn process_bytes(
        &mut self,
        bytes: &[u8],
        on_event: &mut dyn FnMut(String) -> Result<bool, StreamError>,
    ) -> Result<(), StreamError> {
        let mut i = 0;
        while i < bytes.len() {
            let rel_nl = bytes[i..].iter().position(|&b| b == b'\r' || b == b'\n');
            let seg_end = match rel_nl {
                Some(pos) => i + pos,
                None => bytes.len(),
            };

            if seg_end > i {
                self.pending_cr = false;
                let seg = &bytes[i..seg_end];
                let remaining = self.event_limit.saturating_sub(self.event_size);
                if seg.len() > remaining {
                    if remaining > 0 {
                        self.push_and_validate_utf8(&seg[..remaining])?;
                        self.event_size += remaining;
                    }
                    return Err(StreamError::new("SSE_LIMIT", "SSE event limit exceeded"));
                }
                self.push_and_validate_utf8(seg)?;
                self.event_size += seg.len();
            }

            if let Some(pos) = rel_nl {
                let nl = bytes[i + pos];
                let skip_lf = nl == b'\n' && self.pending_cr;
                self.pending_cr = nl == b'\r';
                if !skip_lf {
                    if let Some(payload) = self.flush_line()? {
                        if on_event(payload)? {
                            break;
                        }
                    }
                }
                i = i + pos + 1;
            } else {
                break;
            }
        }
        Ok(())
    }

    fn push_and_validate_utf8(&mut self, bytes: &[u8]) -> Result<(), StreamError> {
        self.line_buf.extend_from_slice(bytes);
        match std::str::from_utf8(&self.line_buf[self.validated_up_to..]) {
            Ok(_) => {
                self.validated_up_to = self.line_buf.len();
                Ok(())
            }
            Err(e) => {
                if e.error_len().is_some() {
                    Err(StreamError::new("SSE_UTF8", "Invalid UTF-8 in SSE stream"))
                } else {
                    self.validated_up_to += e.valid_up_to();
                    Ok(())
                }
            }
        }
    }

    fn flush_line(&mut self) -> Result<Option<String>, StreamError> {
        if self.validated_up_to != self.line_buf.len() {
            return Err(StreamError::new("SSE_UTF8", "Invalid UTF-8 in SSE stream"));
        }

        let line = std::str::from_utf8(&self.line_buf)
            .map_err(|_| StreamError::new("SSE_UTF8", "Invalid UTF-8 in SSE stream"))?;

        if line.is_empty() {
            let payload = if self.data.len() <= 1 {
                self.data.pop()
            } else {
                let joined = self.data.join("\n");
                self.data.clear();
                Some(joined)
            };
            self.event_size = 0;
            self.line_buf.clear();
            self.validated_up_to = 0;
            return Ok(payload);
        }

        if !line.starts_with(':') {
            let (field, fval) = match line.split_once(':') {
                Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
                None => (line, ""),
            };
            if field == "data" {
                self.data.push(fval.to_string());
            }
        }

        self.line_buf.clear();
        self.validated_up_to = 0;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_chunks(limit: usize, chunks: &[&[u8]]) -> Result<Vec<String>, StreamError> {
        let mut decoder = SseDecoder::new(limit);
        let mut out = Vec::new();
        for chunk in chunks {
            decoder.feed(chunk, &mut |ev| {
                out.push(ev);
                Ok(())
            })?;
        }
        decoder.finish()?;
        Ok(out)
    }

    #[test]
    fn one_byte_chunks_with_split_bom_cjk_emoji_comments_and_multiline() {
        let raw = "\u{feff}: heartbeat\r\nevent: message\r\ndata: {\"type\":\r\ndata: \"fixture\", \"text\":\"公式\\n代码中文😀\"}\r\n\r\n";
        let bytes = raw.as_bytes();
        let mut decoder = SseDecoder::new(4096);
        let mut events = Vec::new();
        for b in bytes.chunks(1) {
            decoder
                .feed(b, &mut |ev| {
                    events.push(ev);
                    Ok(())
                })
                .expect("1-byte feed");
        }
        decoder.finish().expect("finish");
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0],
            "{\"type\":\n\"fixture\", \"text\":\"公式\\n代码中文😀\"}"
        );
    }

    #[test]
    fn bom_stripped_only_at_start_and_non_bom_ef_prefix_preserved() {
        // BOM inside payload must be kept
        let inside = b"data: \xEF\xBB\xBFhello\n\n";
        let events = decode_chunks(1024, &[inside]).expect("inside BOM");
        assert_eq!(events, vec!["\u{feff}hello"]);

        // 3-byte UTF-8 starting with 0xEF ('！' = \xEF\xBC\x81) at very start, split 1 byte at a time
        let fullwidth_bang = "\u{ff01}ok\n\n".as_bytes();
        // Wait: first line doesn't start with "data:", let's test `data: ` after checking non-BOM line or comment?
        // Better: test a field starting with '！' doesn't emit, or test `！` as field name vs inside line.
        // Actually if first line is `data:\n\n`, first byte isn't 0xEF. To test 0xEF at start:
        // `:！\n\ndata: ok\n\n` has 0xEF at byte 1 (`:` is 0x3A).
        // Put 0xEF 0xBC 0x81 directly at byte 0 (`！: ignored\n\ndata: ok\n\n`)!
        let non_bom_start = "！: comment-like-field\n\ndata: ok\n\n".as_bytes();
        let mut decoder = SseDecoder::new(1024);
        let mut out = Vec::new();
        for b in non_bom_start.chunks(1) {
            decoder
                .feed(b, &mut |ev| {
                    out.push(ev);
                    Ok(())
                })
                .expect("non-bom 0xEF start");
        }
        decoder.finish().expect("finish");
        assert_eq!(out, vec!["ok"]);
        let _ = fullwidth_bang;
    }

    #[test]
    fn cr_only_lf_and_split_crlf_line_endings() {
        // CR-only and LF
        let events = decode_chunks(128, &[b"data: one\r\rdata: two\n\n"]).expect("cr/lf");
        assert_eq!(events, vec!["one", "two"]);

        // \r at end of chunk + \n at start of next chunk must NOT emit an extra blank line
        let split_crlf = decode_chunks(
            128,
            &[
                b"data: line1\r",
                b"\ndata: line2\r",
                b"\n\r",
                b"\ndata: next\r\n\r\n",
            ],
        )
        .expect("split crlf");
        assert_eq!(split_crlf, vec!["line1\nline2", "next"]);
    }

    #[test]
    fn comments_leading_space_stripping_and_unterminated_trailing_dropped() {
        let wire = concat!(
            ": keepalive\n",
            "event: custom\n",
            "data:  two_spaces\n",
            "data: single\n",
            "data\n",
            "ignored_no_colon\n",
            "\n",
            "data: {\"status\":\"completed\"}\n"
        );
        let events = decode_chunks(512, &[wire.as_bytes()]).expect("decode");
        assert_eq!(events, vec![" two_spaces\nsingle\n"]);
    }

    #[test]
    fn invalid_utf8_rejected_including_incomplete_eof_and_bom_eof() {
        let err = decode_chunks(128, &[b"data: \xff\n\n"]).unwrap_err();
        assert_eq!(err.code, "SSE_UTF8");

        // Incomplete 4-byte emoji at EOF
        let err_eof = decode_chunks(128, &[b"data: ", &[0xF0, 0x9F, 0x98]]).unwrap_err();
        assert_eq!(err_eof.code, "SSE_UTF8");

        // Incomplete 4-byte emoji cut off by newline
        let err_nl = decode_chunks(128, &[b"data: ", &[0xF0, 0x9F], b"\n\n"]).unwrap_err();
        assert_eq!(err_nl.code, "SSE_UTF8");

        // Incomplete BOM prefix at EOF
        let err_bom = decode_chunks(128, &[&[0xEF, 0xBB]]).unwrap_err();
        assert_eq!(err_bom.code, "SSE_UTF8");
    }

    #[test]
    fn event_cap_and_wire_cap_exact_boundaries() {
        // Exact event_limit passes: "data: " (6) + 122 'a' = 128
        let mut exact_ok = b"data: ".to_vec();
        exact_ok.extend(std::iter::repeat_n(b'a', 122));
        exact_ok.extend_from_slice(b"\n\n");
        let events = decode_chunks(128, &[&exact_ok]).expect("exact event limit");
        assert_eq!(events[0].len(), 122);

        // event_limit + 1 fails with SSE_LIMIT
        let mut over_event = b"data: ".to_vec();
        over_event.extend(std::iter::repeat_n(b'a', 123));
        over_event.extend_from_slice(b"\n\n");
        let err = decode_chunks(128, &[&over_event]).unwrap_err();
        assert_eq!(err.code, "SSE_LIMIT");

        // Exact wire_limit = 8 * 16 = 128 bytes passes (each ":\n\n" is 3 bytes; 42 * 3 + 2 = 128)
        let mut exact_wire = Vec::new();
        for _ in 0..42 {
            exact_wire.extend_from_slice(b":\n\n");
        }
        exact_wire.extend_from_slice(b"\n\n");
        assert_eq!(exact_wire.len(), 128);
        assert!(decode_chunks(16, &[&exact_wire]).is_ok());

        // wire_limit + 1 = 129 fails with SSE_LIMIT
        let mut over_wire = exact_wire;
        over_wire.push(b'\n');
        assert_eq!(over_wire.len(), 129);
        let err_wire = decode_chunks(16, &[&over_wire]).unwrap_err();
        assert_eq!(err_wire.code, "SSE_LIMIT");

        // 1 MiB (1_048_576) exact event boundary
        let one_mib = 1_048_576usize;
        let mut exact_mib = b"data: ".to_vec();
        exact_mib.extend(std::iter::repeat_n(b'x', one_mib - 6));
        exact_mib.extend_from_slice(b"\n\n");
        let res_mib = decode_chunks(one_mib, &[&exact_mib]).expect("exact 1 MiB passes");
        assert_eq!(res_mib[0].len(), one_mib - 6);

        let mut over_mib = b"data: ".to_vec();
        over_mib.extend(std::iter::repeat_n(b'x', one_mib - 5));
        over_mib.extend_from_slice(b"\n\n");
        let err_mib = decode_chunks(one_mib, &[&over_mib]).unwrap_err();
        assert_eq!(err_mib.code, "SSE_LIMIT");
    }
}
