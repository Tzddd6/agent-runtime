use regex::Regex;
use serde_json::{json, Value};
use std::sync::LazyLock;

static PATH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)").unwrap());
static STEPS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b(\d+)\b").unwrap());
static AGENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:with|to|给)\s+([A-Za-z0-9_-]+)").unwrap());
static WRITE_TO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:to|into|到)\s+([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)").unwrap());
static QUOTED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"['"]([^'"]+)['"]"#).unwrap());
static WRITE_WITH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:file\s+)?([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)\s+(?:with|content)\s+(.+)$")
        .unwrap()
});
static SEARCH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:retrieve|find|search|files|about|查找|检索|搜索|关于)\s*").unwrap()
});

fn first<'a>(regex: &Regex, text: &'a str) -> Option<&'a str> {
    Some(regex.captures(text)?.get(1)?.as_str())
}

pub fn route(prompt: &str) -> (&'static str, Value) {
    let text = prompt.trim();
    let low = text.to_lowercase();
    if ["rollback", "回滚", "恢复版本"]
        .iter()
        .any(|s| low.contains(s))
    {
        let steps = first(&STEPS, text).map_or_else(
            || json!(1),
            |digits| {
                digits
                    .parse::<u64>()
                    .map_or_else(|_| json!(digits), Value::from)
            },
        );
        return (
            "rollback",
            json!({"file_path":first(&PATH,text).unwrap_or("unknown.txt"),"n":steps}),
        );
    }
    if ["share", "分享", "共享"].iter().any(|s| low.contains(s)) {
        return (
            "share",
            json!({"file_path":first(&PATH,text).unwrap_or("unknown.txt"),
            "target_agent":first(&AGENT,text).unwrap_or("public")}),
        );
    }
    if low.starts_with("write ") || low.contains("写入") || low.contains("保存") {
        if let (Some(path), Some(value)) = (first(&WRITE_TO, text), first(&QUOTED, text)) {
            return ("write", json!({"file_path":path,"content":value}));
        }
        if let Some(m) = WRITE_WITH.captures(text) {
            return (
                "write",
                json!({"file_path":&m[1],"content":m[2].trim().trim_matches(['\'','"'])}),
            );
        }
    }
    if low.starts_with("read ")
        || low.starts_with("cat ")
        || low.contains("读取")
        || low.contains("查看文件")
    {
        if let Some(path) = first(&PATH, text) {
            return ("read", json!({"file_path":path}));
        }
    }
    let clean = SEARCH.replace(text, "");
    let query = if clean.trim().is_empty() {
        text
    } else {
        clean.trim()
    };
    ("retrieve", json!({"query_text":query,"k":3}))
}
