//! Offline policy tests for `web.fetch` using an injected resolver/transport.
//! OWNER: worker-tools
//!
//! No test touches the network: DNS answers, TLS streams and HTTP responses
//! are fixtures, so the full CONTRACTS §8 policy is exercised deterministically.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::Duration;

use aios_worker::tools::web::{fetch_public, is_global_ip, WebStream, WebTransport};
use aios_worker::tools::{web_fetch, ToolError};
use serde_json::json;

const GLOBAL_IP: &str = "93.184.216.34";

struct FixtureStream {
    input: io::Cursor<Vec<u8>>,
    written: Vec<u8>,
}

impl Read for FixtureStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.input.read(buffer)
    }
}

impl Write for FixtureStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.written.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct MockTransport {
    addresses: Mutex<HashMap<String, Vec<IpAddr>>>,
    responses: Mutex<HashMap<String, VecDeque<Vec<u8>>>>,
    resolved: Mutex<Vec<String>>,
    connected: Mutex<Vec<(SocketAddr, String)>>,
}

impl MockTransport {
    fn new() -> Self {
        Self::default()
    }

    fn host(mut self, host: &str, response: Vec<u8>) -> Self {
        self.responses
            .get_mut()
            .unwrap()
            .entry(host.to_owned())
            .or_default()
            .push_back(response);
        self.addresses
            .get_mut()
            .unwrap()
            .entry(host.to_owned())
            .or_default()
            .push(GLOBAL_IP.parse().unwrap());
        self
    }

    fn host_with_ip(mut self, host: &str, ip: &str, response: Vec<u8>) -> Self {
        self.responses
            .get_mut()
            .unwrap()
            .entry(host.to_owned())
            .or_default()
            .push_back(response);
        self.addresses
            .get_mut()
            .unwrap()
            .entry(host.to_owned())
            .or_default()
            .push(ip.parse().unwrap());
        self
    }

    fn addresses_for(mut self, host: &str, addresses: &[&str]) -> Self {
        self.addresses.get_mut().unwrap().insert(
            host.to_owned(),
            addresses
                .iter()
                .map(|address| address.parse().unwrap())
                .collect(),
        );
        self
    }
}

impl WebTransport for MockTransport {
    fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, ToolError> {
        self.resolved.lock().unwrap().push(host.to_owned());
        Ok(self
            .addresses
            .lock()
            .unwrap()
            .get(host)
            .cloned()
            .unwrap_or_else(|| vec![GLOBAL_IP.parse().unwrap()]))
    }

    fn connect(
        &self,
        address: SocketAddr,
        hostname: &str,
        _timeout: Duration,
    ) -> Result<Box<dyn WebStream>, ToolError> {
        self.connected
            .lock()
            .unwrap()
            .push((address, hostname.to_owned()));
        let mut responses = self.responses.lock().unwrap();
        let queue = responses
            .get_mut(hostname)
            .ok_or_else(|| ToolError::Network(format!("fixture has no response for {hostname}")))?;
        let response = queue.pop_front().ok_or_else(|| {
            ToolError::Network(format!("fixture response queue exhausted for {hostname}"))
        })?;
        Ok(Box::new(FixtureStream {
            input: io::Cursor::new(response),
            written: Vec::new(),
        }))
    }
}

fn response(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut raw = format!("HTTP/1.1 {status} OK\r\n");
    for (name, value) in headers {
        raw.push_str(&format!("{name}: {value}\r\n"));
    }
    if !headers.iter().any(|(name, _value)| {
        name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("transfer-encoding")
    }) {
        raw.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    raw.push_str("Connection: close\r\n\r\n");
    let mut bytes = raw.into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

fn text_response(body: &str) -> Vec<u8> {
    response(
        200,
        &[("Content-Type", "text/plain; charset=utf-8")],
        body.as_bytes(),
    )
}

fn redirect_response(location: &str) -> Vec<u8> {
    response(302, &[("Location", location)], b"")
}

#[test]
fn returns_the_python_result_document() {
    let transport = MockTransport::new().host("example.com", text_response("hello world"));
    let document = fetch_public("https://example.com/page?q=1", &transport).unwrap();
    assert_eq!(document["url"], "https://example.com/page?q=1");
    assert_eq!(document["http_status"], 200);
    assert_eq!(document["content_type"], "text/plain");
    assert_eq!(document["text"], "hello world");
    assert_eq!(document["truncated"], false);
    assert_eq!(document["source_untrusted"], true);
    assert_eq!(document["executed"], true);

    // DNS was resolved exactly once and the connection went to the validated
    // address with the hostname pinned as the TLS server name.
    assert_eq!(
        transport.resolved.lock().unwrap().as_slice(),
        ["example.com"]
    );
    let connected = transport.connected.lock().unwrap();
    assert_eq!(connected.len(), 1);
    assert_eq!(connected[0].0.ip().to_string(), GLOBAL_IP);
    assert_eq!(connected[0].0.port(), 443);
    assert_eq!(connected[0].1, "example.com");
}

#[test]
fn rejects_non_https_credentials_and_ports() {
    let transport = MockTransport::new().host("example.com", text_response("x"));
    for url in [
        "http://example.com/",
        "ftp://example.com/",
        "https://user:pass@example.com/",
        "https://example.com:8443/",
        "https://example.com:80/",
        "https:///missing-host",
        "not a url",
    ] {
        let error = fetch_public(url, &transport).unwrap_err();
        assert!(
            matches!(error, ToolError::Invalid(_)),
            "{url} should be a policy violation, got {error:?}"
        );
    }
    // Oversized URL.
    let long = format!("https://example.com/{}", "a".repeat(4096));
    assert!(fetch_public(&long, &transport).is_err());
}

#[test]
fn rejects_non_global_dns_answers() {
    let transport = MockTransport::new()
        .addresses_for("internal.test", &["127.0.0.1"])
        .host_with_ip("mixed.test", GLOBAL_IP, text_response("x"));
    // A host whose first answer is private is rejected before connecting.
    let error = fetch_public("https://internal.test/", &transport).unwrap_err();
    assert!(error
        .to_string()
        .contains("网页工具禁止访问内网、回环或保留地址"));
    assert!(transport.connected.lock().unwrap().is_empty());

    // Every answer is validated, even when the first one is global.
    let transport = MockTransport::new().addresses_for("mixed.test", &[GLOBAL_IP, "10.0.0.7"]);
    let error = fetch_public("https://mixed.test/", &transport).unwrap_err();
    assert!(error.to_string().contains("内网"));
    assert!(transport.connected.lock().unwrap().is_empty());

    assert!(is_global_ip("93.184.216.34".parse().unwrap()));
    assert!(!is_global_ip("192.168.0.10".parse().unwrap()));
}

#[test]
fn rejects_disallowed_content_types_and_encodings() {
    let transport = MockTransport::new().host(
        "binary.test",
        response(
            200,
            &[("Content-Type", "application/octet-stream")],
            b"\x00\x01",
        ),
    );
    let error = fetch_public("https://binary.test/", &transport).unwrap_err();
    assert!(error.to_string().contains("网页类型不在文本白名单"));

    let transport = MockTransport::new().host(
        "gzip.test",
        response(
            200,
            &[("Content-Type", "text/html"), ("Content-Encoding", "gzip")],
            b"compressed",
        ),
    );
    let error = fetch_public("https://gzip.test/", &transport).unwrap_err();
    assert!(error.to_string().contains("网页压缩编码不受支持"));
}

#[test]
fn html_is_stripped_and_entities_decoded() {
    let body = "<html><head><style>p{color:red}</style><script>alert(1)</script></head>\
                <body><p>Hello &amp; welcome</p><noscript>hidden</noscript><p>second</p></body></html>";
    let transport = MockTransport::new().host(
        "html.test",
        response(
            200,
            &[("Content-Type", "text/html; charset=utf-8")],
            body.as_bytes(),
        ),
    );
    let document = fetch_public("https://html.test/", &transport).unwrap();
    assert_eq!(document["text"], "Hello & welcome\nsecond");
    assert_eq!(document["content_type"], "text/html");
}

#[test]
fn follows_three_redirects_and_rejects_the_fourth() {
    let transport = MockTransport::new()
        .host("example.com", redirect_response("https://a.test/step1"))
        .host("a.test", redirect_response("/step2"))
        .host("a.test", redirect_response("https://b.test/final"))
        .host("b.test", text_response("final body"));
    let document = fetch_public("https://example.com/start", &transport).unwrap();
    assert_eq!(document["url"], "https://b.test/final");
    assert_eq!(document["text"], "final body");
    // example.com, a.test (step1), a.test (step2), b.test -> four fetches.
    assert_eq!(transport.resolved.lock().unwrap().len(), 4);

    let mut transport = MockTransport::new().host("loop.test", redirect_response("/1"));
    for path in ["/1", "/2", "/3", "/4"] {
        transport = transport.host("loop.test", redirect_response(path));
    }
    let error = fetch_public("https://loop.test/0", &transport).unwrap_err();
    assert!(error.to_string().contains("重定向超过 3 次"));
}

#[test]
fn redirect_targets_are_revalidated() {
    // A redirect to plain HTTP must never be followed.
    let transport =
        MockTransport::new().host("example.com", redirect_response("http://insecure.test/"));
    let error = fetch_public("https://example.com/", &transport).unwrap_err();
    assert!(error
        .to_string()
        .contains("只允许无凭据的公网HTTPS标准端口"));

    // A redirect to a host that resolves to a private address is revalidated.
    let transport = MockTransport::new()
        .host("example.com", redirect_response("https://private.test/"))
        .addresses_for("private.test", &["10.1.2.3"]);
    let error = fetch_public("https://example.com/", &transport).unwrap_err();
    assert!(error.to_string().contains("内网"));

    // A redirect without Location fails like Python.
    let transport = MockTransport::new().host("example.com", response(302, &[], b""));
    let error = fetch_public("https://example.com/", &transport).unwrap_err();
    assert!(error.to_string().contains("重定向缺少地址"));
}

#[test]
fn body_and_text_are_truncated() {
    let body = "a".repeat(300_000);
    let transport = MockTransport::new().host(
        "big.test",
        response(
            200,
            &[("Content-Type", "text/plain; charset=utf-8")],
            body.as_bytes(),
        ),
    );
    let document = fetch_public("https://big.test/", &transport).unwrap();
    assert_eq!(document["truncated"], true);
    assert_eq!(document["text"].as_str().unwrap().chars().count(), 16_000);
}

#[test]
fn chunked_and_latin1_bodies_are_decoded() {
    let chunked =
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n\
                    5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
            .to_vec();
    let transport = MockTransport::new().host("chunked.test", chunked);
    let document = fetch_public("https://chunked.test/", &transport).unwrap();
    assert_eq!(document["text"], "hello world");

    let latin1 = response(
        200,
        &[("Content-Type", "text/plain; charset=iso-8859-1")],
        b"caf\xe9",
    );
    let transport = MockTransport::new().host("latin.test", latin1);
    let document = fetch_public("https://latin.test/", &transport).unwrap();
    assert_eq!(document["text"], "café");
}

#[test]
fn web_fetch_entry_point_and_parameter_validation() {
    assert!(web_fetch(&json!({})).is_err());
    assert!(web_fetch(&json!({ "url": 42 })).is_err());
    // An unparsable/insecure URL is rejected without any network access.
    assert!(web_fetch(&json!({ "url": "http://example.com/" })).is_err());
}
