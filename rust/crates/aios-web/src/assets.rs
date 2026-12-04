use crate::{Bytes, Reply};
use std::{collections::HashMap, sync::OnceLock};

static CACHE: OnceLock<HashMap<&'static str, Reply>> = OnceLock::new();
static STATIC: &[(&str, &str, &[u8])] = include!(concat!(env!("OUT_DIR"), "/static_assets.rs"));
const HTML: &str = "text/html; charset=utf-8";

fn assets() -> &'static HashMap<&'static str, Reply> {
    CACHE.get_or_init(|| {
        let mut map: HashMap<_, _> = STATIC.iter()
            .map(|&(path, media, contents)| (path, Reply {
                status: 200,
                content_type: media,
                body: Bytes::from_static(contents),
                download_name: None,
            }))
            .collect();
        let chat = include_str!("../../../../runtime/static/chat.html")
            .replace("/static/chat.js", "/static/native-chat.js")
            .replace("</head>", r#"<script src="/static/vendor/katex/katex.min.js" defer></script><script src="/static/markdown.js" defer></script><link rel="stylesheet" href="/static/vendor/katex/katex.min.css"></head>"#);
        let console = include_str!("../../../../runtime/static/console.html")
            .replace("</body>", r#"<script src="/static/native-console.js"></script></body>"#);
        map.insert("/", Reply::bytes(200, HTML, chat.into_bytes()));
        let console = Reply::bytes(200, HTML, console.into_bytes());
        map.insert("/console", console.clone());
        map.insert("/console/", console);
        map
    })
}

pub fn preload() {
    assets();
}

pub fn asset(path: &str) -> Option<Reply> {
    assets().get(path).cloned()
}
