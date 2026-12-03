use crate::Result;
use reqwest::{Url, blocking::Client, header};
use serde_json::{Value, json};
use std::{
    io::Read,
    net::{IpAddr, ToSocketAddrs},
    time::Duration,
};

const MAX_BODY: usize = 256 * 1024;
const MAX_TEXT: usize = 16_000;

pub(crate) fn fetch(input: &str) -> Result<Value> {
    if input.len() > 2048 {
        return Err("URL大小无效".into());
    }
    let mut url = Url::parse(input)?;
    for _ in 0..4 {
        let host = url.host_str().ok_or("URL 缺少主机")?;
        if url.scheme() != "https"
            || url.port_or_known_default() != Some(443)
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err("只允许无凭据的公网HTTPS标准端口".into());
        }
        let dns_host = host.trim_matches(['[', ']']);
        let addresses = (dns_host, 443).to_socket_addrs()?.collect::<Vec<_>>();
        if addresses.is_empty() || addresses.iter().any(|address| !public(address.ip())) {
            return Err("网页工具禁止访问内网、回环或保留地址".into());
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve(host, addresses[0])
            .timeout(Duration::from_secs(8))
            .build()?;
        let response = client
            .get(url.clone())
            .header(
                header::USER_AGENT,
                "AgentRuntime/0.13 (+bounded-public-reader)",
            )
            .header(header::ACCEPT, "text/html,text/plain,application/json")
            .header(header::ACCEPT_ENCODING, "identity")
            .send()?;
        let status = response.status().as_u16();
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            let target = response
                .headers()
                .get(header::LOCATION)
                .ok_or("重定向缺少地址")?
                .to_str()?;
            if target.len() > 2048 {
                return Err("URL大小无效".into());
            }
            url = url.join(target)?;
            continue;
        }
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let mut parameters = content_type.split(';');
        let kind = parameters
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if !matches!(
            kind.as_str(),
            "text/html" | "text/plain" | "application/json" | "application/xml" | "text/xml"
        ) {
            return Err("网页类型不在文本白名单".into());
        }
        if response
            .headers()
            .get(header::CONTENT_ENCODING)
            .is_some_and(|v| {
                !v.as_bytes().is_empty() && !v.as_bytes().eq_ignore_ascii_case(b"identity")
            })
        {
            return Err("网页压缩编码不受支持".into());
        }
        let charset = parameters
            .find_map(|part| {
                let (key, value) = part.split_once('=')?;
                key.trim()
                    .eq_ignore_ascii_case("charset")
                    .then(|| value.trim().trim_matches(['"', '\'']).to_ascii_lowercase())
            })
            .unwrap_or_default();
        let mut bytes = Vec::new();
        response
            .take((MAX_BODY + 1) as u64)
            .read_to_end(&mut bytes)?;
        let limited = bytes.len() > MAX_BODY;
        bytes.truncate(MAX_BODY);
        let text = match charset.as_str() {
            "gbk" | "gb18030" => encoding_rs::GB18030.decode(&bytes).0.into_owned(),
            "iso-8859-1" => bytes.iter().map(|&byte| char::from(byte)).collect(),
            _ => String::from_utf8_lossy(&bytes).into_owned(),
        };
        let text = if kind == "text/html" {
            html_text(&text)
        } else {
            text
        };
        let truncated = limited || text.chars().count() > MAX_TEXT;
        return Ok(
            json!({"url":url.as_str(),"http_status":status,"content_type":kind,
            "text":text.chars().take(MAX_TEXT).collect::<String>(),"truncated":truncated,
            "source_untrusted":true,"executed":true}),
        );
    }
    Err("重定向超过3次".into())
}

fn html_text(text: &str) -> String {
    let document = scraper::Html::parse_document(text);
    let mut parts = Vec::new();
    for node in document.tree.nodes() {
        let Some(text) = node
            .value()
            .as_text()
            .map(|text| text.trim())
            .filter(|text| !text.is_empty())
        else {
            continue;
        };
        if !node
            .ancestors()
            .filter_map(|ancestor| ancestor.value().as_element())
            .any(|tag| matches!(tag.name(), "script" | "style" | "noscript"))
        {
            parts.push(text);
        }
    }
    parts.join("\n")
}

fn public(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 192 && ((b == 0 && (c == 0 || c == 2)) || (b == 88 && c == 99)))
                || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                || (a == 203 && b == 0 && c == 113))
        }
        IpAddr::V6(ip) => {
            let [a, b, _, _, _, _, _, _] = ip.segments();
            // Require globally routed unicast and exclude protocol, 6to4 and documentation blocks.
            (0x2000..=0x3fff).contains(&a)
                && a != 0x2002
                && !(a == 0x2001 && (b < 0x0200 || b == 0x0db8))
                && !(a == 0x3fff && b < 0x1000)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blocks_private_addresses_and_ignores_hidden_html() {
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "100.64.1.2",
            "169.254.169.254",
            "203.0.113.1",
            "::1",
            "::ffff:127.0.0.1",
            "2001:db8::2",
        ] {
            assert!(!public(ip.parse().unwrap()), "{ip}");
        }
        assert!(public("1.1.1.1".parse().unwrap()));
        assert!(public("2606:4700:4700::1111".parse().unwrap()));
        assert_eq!(
            html_text("<p>one</p><script>hidden</script><p>two &amp; three</p>"),
            "one\ntwo & three"
        );
    }
}
