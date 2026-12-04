//! `web.fetch`: strict public HTTPS-only text reader. OWNER: worker-tools
//!
//! Security contract (plan §8):
//! * `https` only, no userinfo, port absent or `443`, URL at most 2048 chars;
//! * DNS is resolved once per hop and **every** A/AAAA answer must be a
//!   globally routable address (loopback/private/link-local/multicast/
//!   unspecified/reserved/documentation ranges are rejected);
//! * the TLS connection goes to the already validated IP with the hostname
//!   pinned as SNI (rustls + the operating system trust store), which defeats
//!   DNS rebinding;
//! * at most 3 redirects, each hop fully re-validated;
//! * 8 s connect/read timeout, textual content types only, identity encoding
//!   only, at most 256 KiB of body, charset whitelist, HTML tags stripped, and
//!   `text` truncated to 16000 characters.
//!
//! DNS resolution and the TLS transport are behind [`WebTransport`] so the
//! whole policy can be unit-tested offline with fixtures.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::{json, Value};

use crate::tools::{invalid, parameters_object, ToolError};

/// Maximum URL length in Unicode scalar values (Python `len`).
pub const MAX_URL_CHARS: usize = 2048;
/// Maximum number of body bytes read from the network.
pub const MAX_BODY_BYTES: usize = 262_144;
/// Maximum number of characters returned in `text`.
pub const MAX_TEXT_CHARS: usize = 16_000;
/// Maximum number of followed redirects.
pub const REDIRECT_LIMIT: usize = 3;
/// Connect/read timeout for every hop.
pub const NETWORK_TIMEOUT: Duration = Duration::from_secs(8);
/// Upper bound for one response header block.
pub const MAX_HEADER_BYTES: usize = 64 * 1024;
/// Upper bound for one response header/status line.
pub const MAX_HEADER_LINE_BYTES: usize = 8 * 1024;

const ALLOWED_CONTENT_TYPES: [&str; 5] = [
    "text/html",
    "text/plain",
    "application/json",
    "application/xml",
    "text/xml",
];
const ALLOWED_CHARSETS: [&str; 5] = ["utf-8", "utf8", "gb18030", "gbk", "iso-8859-1"];
const USER_AGENT: &str = "AgentRuntime/0.13 (+bounded-public-reader)";
const INVALID_ENDPOINT: &str = "只允许无凭据的公网HTTPS标准端口";

/// A bidirectional byte stream returned by a [`WebTransport`].
pub trait WebStream: Read + Write {}
impl<T: Read + Write> WebStream for T {}

/// Injectable DNS resolver plus TLS connector.
///
/// The production implementation ([`DefaultTransport`]) resolves through the
/// operating system and wraps the validated socket in rustls; tests provide a
/// fixture implementation so the whole fetch policy runs without a network.
pub trait WebTransport: Send + Sync {
    /// Resolve a hostname once and return every address (A and AAAA).
    fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, ToolError>;
    /// Open a TLS stream to an already validated address, pinning `hostname`
    /// as the TLS server name.
    fn connect(
        &self,
        address: SocketAddr,
        hostname: &str,
        timeout: Duration,
    ) -> Result<Box<dyn WebStream>, ToolError>;
}

/// Production transport: OS resolver plus rustls over the system trust store.
#[derive(Debug, Default, Clone, Copy)]
pub struct DefaultTransport;

impl WebTransport for DefaultTransport {
    fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, ToolError> {
        let resolved = (host, 443u16).to_socket_addrs().map_err(|error| {
            ToolError::Network(format!("DNS resolution failed for {host}: {error}"))
        })?;
        let mut addresses: Vec<IpAddr> = Vec::new();
        for socket in resolved {
            if !addresses.contains(&socket.ip()) {
                addresses.push(socket.ip());
            }
        }
        Ok(addresses)
    }

    fn connect(
        &self,
        address: SocketAddr,
        hostname: &str,
        timeout: Duration,
    ) -> Result<Box<dyn WebStream>, ToolError> {
        let tcp = TcpStream::connect_timeout(&address, timeout)
            .map_err(|error| ToolError::Network(format!("connect to {address} failed: {error}")))?;
        tcp.set_read_timeout(Some(timeout))
            .and_then(|()| tcp.set_write_timeout(Some(timeout)))
            .map_err(|error| ToolError::Network(format!("socket timeout setup failed: {error}")))?;
        let _ = tcp.set_nodelay(true);
        let config = tls_config()?;
        let server_name = rustls::pki_types::ServerName::try_from(hostname.to_owned())
            .map_err(|error| ToolError::Network(format!("invalid TLS server name: {error}")))?;
        let connection = rustls::ClientConnection::new(config, server_name)
            .map_err(|error| ToolError::Network(format!("TLS setup failed: {error}")))?;
        Ok(Box::new(rustls::StreamOwned::new(connection, tcp)))
    }
}

static TLS_CONFIG: OnceLock<Result<Arc<rustls::ClientConfig>, String>> = OnceLock::new();

fn build_tls_config() -> Result<Arc<rustls::ClientConfig>, String> {
    let loaded = rustls_native_certs::load_native_certs();
    if loaded.certs.is_empty() {
        return Err("no system trust anchors".to_owned());
    }
    let mut roots = rustls::RootCertStore::empty();
    let mut accepted = 0usize;
    for certificate in loaded.certs {
        if roots.add(certificate).is_ok() {
            accepted += 1;
        }
    }
    if accepted == 0 {
        return Err("no system trust anchors".to_owned());
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("TLS protocol setup failed: {error}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn tls_config() -> Result<Arc<rustls::ClientConfig>, ToolError> {
    TLS_CONFIG
        .get_or_init(build_tls_config)
        .clone()
        .map_err(ToolError::Network)
}

/// Whether an IP address is globally routable (Python `ipaddress.is_global`).
#[must_use]
pub fn is_global_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_global_ipv4(address),
        IpAddr::V6(address) => is_global_ipv6(address),
    }
}

/// IPv4 `is_global`: reject unspecified, private, shared, loopback, link-local,
/// documentation, benchmarking, multicast and reserved space.
#[must_use]
pub fn is_global_ipv4(address: Ipv4Addr) -> bool {
    let [first, second, third, _fourth] = address.octets();
    if first == 0 || first == 10 || first == 127 {
        // "this network", private and loopback.
        return false;
    }
    if first == 100 && (64..=127).contains(&second) {
        // 100.64.0.0/10 carrier-grade NAT.
        return false;
    }
    if first == 169 && second == 254 {
        // Link-local.
        return false;
    }
    if first == 172 && (16..=31).contains(&second) {
        // 172.16.0.0/12 private.
        return false;
    }
    if first == 192 && second == 0 && (third == 0 || third == 2) {
        // 192.0.0.0/24 IETF protocol assignments and 192.0.2.0/24 TEST-NET-1.
        return false;
    }
    if first == 192 && second == 88 && third == 99 {
        // 192.88.99.0/24 deprecated 6to4 relay anycast.
        return false;
    }
    if first == 192 && second == 168 {
        // 192.168.0.0/16 private.
        return false;
    }
    if first == 198 && (second == 18 || second == 19) {
        // 198.18.0.0/15 benchmarking.
        return false;
    }
    if first == 198 && second == 51 && third == 100 {
        // 198.51.100.0/24 TEST-NET-2.
        return false;
    }
    if first == 203 && second == 0 && third == 113 {
        // 203.0.113.0/24 TEST-NET-3.
        return false;
    }
    if first >= 224 {
        // Multicast (224.0.0.0/4), reserved (240.0.0.0/4) and broadcast.
        return false;
    }
    true
}

/// IPv6 `is_global`: reject unspecified, loopback, IPv4-mapped/compatible,
/// unique-local, link-local, site-local, multicast, documentation and discard
/// ranges.
#[must_use]
pub fn is_global_ipv6(address: Ipv6Addr) -> bool {
    if address.is_unspecified() || address.is_loopback() {
        return false;
    }
    if let Some(mapped) = address.to_ipv4_mapped() {
        return is_global_ipv4(mapped);
    }
    let segments = address.segments();
    if (segments[0] & 0xfe00) == 0xfc00 {
        // fc00::/7 unique local.
        return false;
    }
    if (segments[0] & 0xffc0) == 0xfe80 {
        // fe80::/10 link-local.
        return false;
    }
    if (segments[0] & 0xffc0) == 0xfec0 {
        // fec0::/10 deprecated site-local.
        return false;
    }
    if (segments[0] & 0xff00) == 0xff00 {
        // ff00::/8 multicast.
        return false;
    }
    if segments[0] == 0x2001 && segments[1] == 0x0db8 {
        // 2001:db8::/32 documentation.
        return false;
    }
    if segments[0] == 0x0100 && segments[1] == 0 && segments[2] == 0 && segments[3] == 0 {
        // 100::/64 discard-only.
        return false;
    }
    if segments[0] == 0x0064 && segments[1] == 0xff9b {
        // 64:ff9b::/96 NAT64 well-known prefix (not a public unicast target).
        return false;
    }
    // Any other ::/96 address is the deprecated IPv4-compatible space.
    if segments[0] == 0
        && segments[1] == 0
        && segments[2] == 0
        && segments[3] == 0
        && segments[4] == 0
        && segments[5] == 0
    {
        return false;
    }
    true
}

/// A validated absolute HTTPS URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedUrl {
    /// Raw authority (`host`, `host:443` or `[v6]:443`) used to rebuild origins
    /// during redirect resolution.
    pub authority: String,
    /// Lowercase hostname / IP literal without brackets.
    pub host: String,
    /// Request path, always starting with `/`.
    pub path: String,
    /// Request query without the leading `?`; empty queries become `None`.
    pub query: Option<String>,
}

impl ParsedUrl {
    /// The HTTP request target (`/path?query`).
    #[must_use]
    pub fn request_target(&self) -> String {
        match &self.query {
            Some(query) => format!("{}?{query}", self.path),
            None => self.path.clone(),
        }
    }

    /// The `Host` request header (the canonical port 443 is implicit).
    #[must_use]
    pub fn host_header(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        }
    }
}

fn split_authority(authority: &str) -> Result<(String, Option<u16>), ToolError> {
    if let Some(bracketed) = authority.strip_prefix('[') {
        let Some(close) = bracketed.find(']') else {
            return Err(invalid(INVALID_ENDPOINT));
        };
        let host = &bracketed[..close];
        let remainder = &bracketed[close + 1..];
        if remainder.is_empty() {
            return Ok((host.to_owned(), None));
        }
        let Some(port) = remainder.strip_prefix(':') else {
            return Err(invalid(INVALID_ENDPOINT));
        };
        let port = port.parse::<u16>().map_err(|_| invalid(INVALID_ENDPOINT))?;
        return Ok((host.to_owned(), Some(port)));
    }
    match authority.rfind(':') {
        Some(colon) => {
            let host = &authority[..colon];
            let port = authority[colon + 1..]
                .parse::<u16>()
                .map_err(|_| invalid(INVALID_ENDPOINT))?;
            Ok((host.to_owned(), Some(port)))
        }
        None => Ok((authority.to_owned(), None)),
    }
}

/// Parse and validate an absolute public HTTPS URL.
///
/// # Errors
/// Returns [`ToolError::Invalid`] for non-HTTPS schemes, userinfo, non-443
/// ports, empty/control-character hosts and malformed URLs.
pub fn parse_https_url(url: &str) -> Result<ParsedUrl, ToolError> {
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(invalid(INVALID_ENDPOINT));
    };
    if !scheme.eq_ignore_ascii_case("https") {
        return Err(invalid(INVALID_ENDPOINT));
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() || authority.contains('@') {
        // Empty authority, or userinfo (including an empty username).
        return Err(invalid(INVALID_ENDPOINT));
    }
    if authority
        .chars()
        .any(|character| character.is_ascii_control() || character.is_ascii_whitespace())
    {
        return Err(invalid(INVALID_ENDPOINT));
    }
    let (host, port) = split_authority(authority)?;
    if host.is_empty() || !host.is_ascii() {
        return Err(invalid(INVALID_ENDPOINT));
    }
    if let Some(port) = port {
        if port != 443 {
            return Err(invalid(INVALID_ENDPOINT));
        }
    }

    let remainder = &rest[authority_end..];
    let remainder = match remainder.find('#') {
        Some(fragment_start) => &remainder[..fragment_start],
        None => remainder,
    };
    let (path, query) = match remainder.find('?') {
        Some(question) => (&remainder[..question], Some(&remainder[question + 1..])),
        None => (remainder, None),
    };
    let path = if path.is_empty() { "/" } else { path };
    let query = query.filter(|query| !query.is_empty());
    for value in [path, query.unwrap_or("")] {
        if value.chars().any(|character| character.is_ascii_control()) {
            return Err(invalid(INVALID_ENDPOINT));
        }
    }
    Ok(ParsedUrl {
        authority: authority.to_owned(),
        host: host.to_ascii_lowercase(),
        path: path.to_owned(),
        query: query.map(str::to_owned),
    })
}

/// Resolve a `Location` header against the current URL (RFC 3986 §5.2 subset
/// sufficient for HTTP redirects).
///
/// # Errors
/// Returns [`ToolError::Invalid`] for an empty `Location` or an unparsable base.
pub fn resolve_redirect(base: &str, location: &str) -> Result<String, ToolError> {
    let location = location.trim();
    if location.is_empty() {
        return Err(invalid("重定向缺少地址"));
    }
    let lowercase = location.to_ascii_lowercase();
    if lowercase.starts_with("https://") || lowercase.starts_with("http://") {
        // Absolute reference; the next hop validates the scheme strictly.
        return Ok(location.to_owned());
    }
    if let Some(scheme_relative) = location.strip_prefix("//") {
        return Ok(format!("https://{scheme_relative}"));
    }
    let parsed = parse_https_url(base)?;
    let origin = format!("https://{}", parsed.authority);
    if let Some(fragment) = location.strip_prefix('#') {
        let base_without_fragment = match base.find('#') {
            Some(index) => &base[..index],
            None => base,
        };
        return Ok(format!("{base_without_fragment}#{fragment}"));
    }
    if location.starts_with('?') {
        return Ok(format!("{origin}{}{location}", parsed.path));
    }
    if location.starts_with('/') {
        let normalized = normalize_path(location);
        return Ok(format!("{origin}{normalized}"));
    }
    if location.to_ascii_lowercase().starts_with("https:") {
        // `https:relative` form: treat the remainder as a relative reference.
        let stripped = &location["https:".len()..];
        return resolve_redirect(base, stripped);
    }
    let directory_end = parsed.path.rfind('/').map_or(0, |index| index + 1);
    let merged = format!("{}{location}", &parsed.path[..directory_end]);
    Ok(format!("{origin}{}", normalize_path(&merged)))
}

/// RFC 3986 `remove_dot_segments` for absolute or relative paths.
fn normalize_path(path: &str) -> String {
    let absolute = path.starts_with('/');
    let trailing_slash = path.ends_with('/') || path.ends_with("/.") || path.ends_with("/..");
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            other => segments.push(other),
        }
    }
    let mut normalized = String::new();
    if absolute {
        normalized.push('/');
    }
    normalized.push_str(&segments.join("/"));
    if trailing_slash && !normalized.ends_with('/') {
        normalized.push('/');
    }
    if normalized.is_empty() {
        normalized.push('/');
    }
    normalized
}

struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _value)| key.eq_ignore_ascii_case(name))
            .map(|(_key, value)| value.as_str())
    }
}

fn transport_error(detail: impl std::fmt::Display) -> ToolError {
    ToolError::Network(detail.to_string())
}

/// Read one CRLF-terminated line with a hard byte cap.
fn read_line_capped<R: BufRead>(
    reader: &mut R,
    limit: usize,
) -> Result<Option<Vec<u8>>, ToolError> {
    let mut line: Vec<u8> = Vec::new();
    loop {
        let available = reader.fill_buf().map_err(transport_error)?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Ok(Some(line))
            };
        }
        if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
            line.extend_from_slice(&available[..position]);
            reader.consume(position + 1);
            if line.len() > limit {
                return Err(transport_error("response header line too long"));
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            return Ok(Some(line));
        }
        let consumed = available.len();
        line.extend_from_slice(available);
        reader.consume(consumed);
        if line.len() > limit {
            return Err(transport_error("response header line too long"));
        }
    }
}

fn read_exact_capped<R: Read>(reader: &mut R, target: usize) -> Result<Vec<u8>, ToolError> {
    let mut body = Vec::with_capacity(target.min(8192));
    let mut buffer = [0u8; 8192];
    while body.len() < target {
        let wanted = (target - body.len()).min(buffer.len());
        let read = reader
            .read(&mut buffer[..wanted])
            .map_err(transport_error)?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&buffer[..read]);
    }
    Ok(body)
}

fn read_body_to_eof<R: Read>(reader: &mut R, cap: usize) -> Result<Vec<u8>, ToolError> {
    let mut body = Vec::new();
    let mut buffer = [0u8; 8192];
    while body.len() < cap {
        let wanted = (cap - body.len()).min(buffer.len());
        let read = reader
            .read(&mut buffer[..wanted])
            .map_err(transport_error)?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&buffer[..read]);
    }
    Ok(body)
}

fn read_chunked_body<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, ToolError> {
    let cap = MAX_BODY_BYTES + 1;
    let mut body = Vec::new();
    while let Some(line) = read_line_capped(reader, 1024)? {
        if line.is_empty() {
            continue;
        }
        let line = String::from_utf8_lossy(&line);
        let size_token = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_token, 16)
            .map_err(|_| transport_error("invalid chunk size"))?;
        if size == 0 {
            break;
        }
        let remaining = cap.saturating_sub(body.len());
        let to_read = size.min(remaining);
        body.extend_from_slice(&read_exact_capped(reader, to_read)?);
        if body.len() >= cap {
            break;
        }
        // Consume the CRLF that terminates the chunk payload.
        let mut trailer = [0u8; 2];
        reader.read_exact(&mut trailer).map_err(transport_error)?;
    }
    Ok(body)
}

fn http_get(stream: &mut dyn WebStream, parsed: &ParsedUrl) -> Result<HttpResponse, ToolError> {
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: {}\r\nAccept: text/html,text/plain,application/json\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n",
        parsed.request_target(),
        parsed.host_header(),
        USER_AGENT
    );
    stream
        .write_all(request.as_bytes())
        .and_then(|()| stream.flush())
        .map_err(transport_error)?;

    let mut reader = BufReader::new(stream);
    let status_line = read_line_capped(&mut reader, MAX_HEADER_LINE_BYTES)?
        .ok_or_else(|| transport_error("empty HTTP response"))?;
    let status_text = String::from_utf8_lossy(&status_line).into_owned();
    let mut parts = status_text.split_whitespace();
    let version = parts.next().unwrap_or_default();
    if !version.to_ascii_uppercase().starts_with("HTTP/") {
        return Err(transport_error("malformed HTTP status line"));
    }
    let status = parts
        .next()
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| transport_error("malformed HTTP status code"))?;

    let mut headers: Vec<(String, String)> = Vec::new();
    let mut header_bytes = 0usize;
    while let Some(line) = read_line_capped(&mut reader, MAX_HEADER_LINE_BYTES)? {
        if line.is_empty() {
            break;
        }
        header_bytes += line.len();
        if header_bytes > MAX_HEADER_BYTES {
            return Err(transport_error("response headers too large"));
        }
        let text = String::from_utf8_lossy(&line);
        if let Some((name, value)) = text.split_once(':') {
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
        }
    }

    let chunked = headers
        .iter()
        .find(|(name, _value)| name == "transfer-encoding")
        .map(|(_name, value)| value.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);
    let content_length = headers
        .iter()
        .find(|(name, _value)| name == "content-length")
        .and_then(|(_name, value)| value.parse::<usize>().ok());
    let body = if chunked {
        read_chunked_body(&mut reader)?
    } else {
        match content_length {
            Some(length) => read_exact_capped(&mut reader, length.min(MAX_BODY_BYTES + 1))?,
            None => read_body_to_eof(&mut reader, MAX_BODY_BYTES + 1)?,
        }
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

fn charset_from_content_type(header: Option<&str>) -> String {
    let Some(header) = header else {
        return "utf-8".to_owned();
    };
    for parameter in header.split(';').skip(1) {
        let Some((name, value)) = parameter.split_once('=') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("charset") {
            let value = value.trim();
            let value = value.trim_matches('"').trim_matches('\'').trim();
            if !value.is_empty() {
                return value.to_ascii_lowercase();
            }
        }
    }
    "utf-8".to_owned()
}

fn decode_body(raw: &[u8], charset: &str) -> String {
    match charset {
        "iso-8859-1" => raw.iter().map(|byte| char::from(*byte)).collect(),
        "gb18030" | "gbk" => {
            let (decoded, _encoding, _had_errors) = encoding_rs::GB18030.decode(raw);
            decoded.into_owned()
        }
        _ => String::from_utf8_lossy(raw).into_owned(),
    }
}

/// `html.parser.HTMLParser`-style text extraction: ignore comments/doctypes,
/// hide `script`/`style`/`noscript` content and join the stripped data runs
/// with newlines, exactly like the Python `TextOnly` parser.
#[must_use]
pub fn strip_html(input: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut hidden = 0usize;
    let mut position = 0usize;
    let mut data_start = 0usize;
    while position < input.len() {
        let Some(relative) = input[position..].find('<') else {
            break;
        };
        let tag_start = position + relative;
        push_text(&input[data_start..tag_start], hidden, &mut parts);
        let Some(relative_end) = input[tag_start..].find('>') else {
            // Unterminated tag: the rest is data for the parser.
            data_start = tag_start;
            break;
        };
        let tag_end = tag_start + relative_end + 1;
        let tag_body = input[tag_start + 1..tag_end - 1].trim();
        update_hidden(tag_body, &mut hidden);
        data_start = tag_end;
        position = tag_end;
    }
    push_text(&input[data_start..], hidden, &mut parts);
    parts.join("\n")
}

fn update_hidden(tag_body: &str, hidden: &mut usize) {
    let closing = tag_body.starts_with('/');
    let self_closing = tag_body.ends_with('/');
    let name_start = if closing { 1 } else { 0 };
    let rest = &tag_body[name_start..];
    let name_end = rest
        .find(|character: char| !character.is_ascii_alphanumeric())
        .unwrap_or(rest.len());
    let name = rest[..name_end].to_ascii_lowercase();
    if !matches!(name.as_str(), "script" | "style" | "noscript") {
        return;
    }
    if closing {
        *hidden = hidden.saturating_sub(1);
    } else if !self_closing {
        *hidden += 1;
    }
}

fn push_text(data: &str, hidden: usize, parts: &mut Vec<String>) {
    if hidden > 0 {
        return;
    }
    let decoded = decode_html_entities(data);
    let trimmed = decoded.trim();
    if !trimmed.is_empty() {
        parts.push(trimmed.to_owned());
    }
}

fn decode_html_entities(data: &str) -> String {
    let mut output = String::with_capacity(data.len());
    let mut rest = data;
    while let Some(ampersand) = rest.find('&') {
        output.push_str(&rest[..ampersand]);
        let candidate = &rest[ampersand..];
        let Some(semicolon) = candidate.find(';') else {
            output.push_str(candidate);
            return output;
        };
        let entity = &candidate[1..semicolon];
        let decoded = if let Some(numeric) = entity.strip_prefix('#') {
            let codepoint = if let Some(hex) = numeric
                .strip_prefix('x')
                .or_else(|| numeric.strip_prefix('X'))
            {
                u32::from_str_radix(hex, 16).ok()
            } else {
                numeric.parse::<u32>().ok()
            };
            codepoint.and_then(char::from_u32)
        } else {
            named_entity(entity)
        };
        match decoded {
            Some(character) => {
                output.push(character);
                rest = &candidate[semicolon + 1..];
            }
            None => {
                // Unknown reference: keep the literal text, like Python's parser.
                output.push('&');
                rest = &candidate[1..];
            }
        }
    }
    output.push_str(rest);
    output
}

fn named_entity(name: &str) -> Option<char> {
    Some(match name {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        "nbsp" => '\u{00A0}',
        "copy" => '\u{00A9}',
        "reg" => '\u{00AE}',
        "trade" => '\u{2122}',
        "hellip" => '\u{2026}',
        "mdash" => '\u{2014}',
        "ndash" => '\u{2013}',
        "lsquo" => '\u{2018}',
        "rsquo" => '\u{2019}',
        "ldquo" => '\u{201C}',
        "rdquo" => '\u{201D}',
        "laquo" => '\u{00AB}',
        "raquo" => '\u{00BB}',
        "times" => '\u{00D7}',
        "divide" => '\u{00F7}',
        "plusmn" => '\u{00B1}',
        "deg" => '\u{00B0}',
        "middot" => '\u{00B7}',
        "bull" => '\u{2022}',
        "sect" => '\u{00A7}',
        "para" => '\u{00B6}',
        "euro" => '\u{20AC}',
        "pound" => '\u{00A3}',
        "yen" => '\u{00A5}',
        "cent" => '\u{00A2}',
        "rarr" => '\u{2192}',
        "larr" => '\u{2190}',
        "uarr" => '\u{2191}',
        "darr" => '\u{2193}',
        "harr" => '\u{2194}',
        _ => return None,
    })
}

/// Fetch one public HTTPS URL with the full security policy applied.
///
/// # Errors
/// Returns [`ToolError::Invalid`] for policy violations (scheme/port/userinfo,
/// non-global DNS answers, disallowed content, too many redirects) and
/// [`ToolError::Network`] for transport/TLS failures.
pub fn fetch_public(url: &str, transport: &dyn WebTransport) -> Result<Value, ToolError> {
    if url.chars().count() > MAX_URL_CHARS {
        return Err(invalid("URL大小无效"));
    }
    let mut current = url.to_owned();
    for _attempt in 0..=REDIRECT_LIMIT {
        let parsed = parse_https_url(&current)?;
        let addresses = transport.resolve(&parsed.host)?;
        if addresses.is_empty() {
            return Err(invalid("DNS未返回地址"));
        }
        for address in &addresses {
            if !is_global_ip(*address) {
                return Err(invalid("网页工具禁止访问内网、回环或保留地址"));
            }
        }
        let address = addresses[0];
        let mut stream =
            transport.connect(SocketAddr::new(address, 443), &parsed.host, NETWORK_TIMEOUT)?;
        let response = http_get(stream.as_mut(), &parsed)?;

        if matches!(response.status, 301 | 302 | 303 | 307 | 308) {
            let Some(location) = response.header("location").map(str::to_owned) else {
                return Err(invalid("重定向缺少地址"));
            };
            current = resolve_redirect(&current, &location)?;
            continue;
        }

        let content_type_header = response.header("content-type").map(str::to_owned);
        let content_type = content_type_header
            .as_deref()
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !ALLOWED_CONTENT_TYPES.contains(&content_type.as_str()) {
            return Err(invalid("网页类型不在文本白名单"));
        }
        let content_encoding = response
            .header("content-encoding")
            .unwrap_or("identity")
            .trim()
            .to_ascii_lowercase();
        if !content_encoding.is_empty() && content_encoding != "identity" {
            return Err(invalid("网页压缩编码不受支持"));
        }

        let limited = response.body.len() > MAX_BODY_BYTES;
        let raw = &response.body[..response.body.len().min(MAX_BODY_BYTES)];
        let mut charset = charset_from_content_type(content_type_header.as_deref());
        if !ALLOWED_CHARSETS.contains(&charset.as_str()) {
            charset = "utf-8".to_owned();
        }
        let mut text = decode_body(raw, &charset);
        if content_type == "text/html" {
            text = strip_html(&text);
        }
        let truncated = limited || text.chars().count() > MAX_TEXT_CHARS;
        let text: String = text.chars().take(MAX_TEXT_CHARS).collect();
        return Ok(json!({
            "url": current,
            "http_status": response.status,
            "content_type": content_type,
            "text": text,
            "truncated": truncated,
            "source_untrusted": true,
            "executed": true,
        }));
    }
    Err(invalid("重定向超过 3 次"))
}

/// `web.fetch`: `{"url","http_status","content_type","text","truncated",
/// "source_untrusted":true,"executed":true}`.
///
/// # Errors
/// Propagates [`fetch_public`]'s validation and transport failures.
pub fn web_fetch(parameters: &Value) -> Result<Value, ToolError> {
    let url = match parameters_object(parameters)?.and_then(|map| map.get("url")) {
        Some(Value::String(url)) => url.as_str(),
        Some(_) | None => return Err(invalid("URL大小无效")),
    };
    fetch_public(url, &DefaultTransport)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_address_classification_matches_python() {
        for address in [
            "127.0.0.1",
            "10.1.2.3",
            "172.20.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "0.0.0.0",
            "100.64.0.1",
            "192.0.2.10",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            let address: IpAddr = address.parse().unwrap();
            assert!(!is_global_ip(address), "{address} should be non-global");
        }
        for address in ["93.184.216.34", "1.1.1.1", "8.8.8.8"] {
            let address: IpAddr = address.parse().unwrap();
            assert!(is_global_ip(address), "{address} should be global");
        }
        for address in [
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "fd12:3456::1",
            "ff02::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "100::1",
        ] {
            let address: IpAddr = address.parse().unwrap();
            assert!(!is_global_ip(address), "{address} should be non-global");
        }
        for address in ["2606:4700:4700::1111", "2001:4860:4860::8888"] {
            let address: IpAddr = address.parse().unwrap();
            assert!(is_global_ip(address), "{address} should be global");
        }
    }

    #[test]
    fn url_validation_is_strict() {
        assert!(parse_https_url("https://example.com/path?q=1").is_ok());
        assert!(parse_https_url("HTTPS://Example.COM/").is_ok());
        assert!(parse_https_url("http://example.com/").is_err());
        assert!(parse_https_url("https://user:pass@example.com/").is_err());
        assert!(parse_https_url("https://example.com:8443/").is_err());
        assert!(parse_https_url("https://example.com:443/").is_ok());
        assert!(parse_https_url("https:///path").is_err());
        assert!(parse_https_url("https://[2606:4700:4700::1111]/").is_ok());
        let long = format!("https://example.com/{}", "a".repeat(MAX_URL_CHARS));
        assert!(fetch_public(&long, &DefaultTransport).is_err());
    }

    #[test]
    fn redirect_resolution_handles_common_forms() {
        assert_eq!(
            resolve_redirect("https://example.com/a/b", "/c").unwrap(),
            "https://example.com/c"
        );
        assert_eq!(
            resolve_redirect("https://example.com/a/b", "c").unwrap(),
            "https://example.com/a/c"
        );
        assert_eq!(
            resolve_redirect("https://example.com/a/b", "https://other.test/x").unwrap(),
            "https://other.test/x"
        );
        assert_eq!(
            resolve_redirect("https://example.com/a/b", "//other.test/x").unwrap(),
            "https://other.test/x"
        );
        assert_eq!(
            resolve_redirect("https://example.com/a/b?a=1", "?b=2").unwrap(),
            "https://example.com/a/b?b=2"
        );
        assert!(resolve_redirect("https://example.com/a", "").is_err());
    }

    #[test]
    fn html_is_stripped_like_the_python_text_only_parser() {
        assert_eq!(strip_html("<p>Hello &amp; world</p>"), "Hello & world");
        assert_eq!(strip_html("<p>one</p><p>two</p>"), "one\ntwo");
        assert_eq!(
            strip_html(
                "<script>alert('x')</script><style>p{}</style><noscript>no</noscript><b>keep</b>"
            ),
            "keep"
        );
        assert_eq!(strip_html("&#65;&#x42;"), "AB");
        assert_eq!(strip_html("   "), "");
    }

    #[test]
    fn charset_parsing_is_normalised() {
        assert_eq!(charset_from_content_type(None), "utf-8");
        assert_eq!(
            charset_from_content_type(Some("text/html; charset=UTF-8")),
            "utf-8"
        );
        assert_eq!(
            charset_from_content_type(Some("text/html; charset=\"gbk\"")),
            "gbk"
        );
    }

    #[test]
    fn utf8_and_latin1_decode() {
        assert_eq!(decode_body("héllo".as_bytes(), "utf-8"), "héllo");
        assert_eq!(decode_body(&[0xE9], "iso-8859-1"), "é");
    }
}
