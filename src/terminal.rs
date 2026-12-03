use regex::Regex;
use rust_runtime::QueryRequest;
use serde_json::{Value, json};
use std::sync::LazyLock;

pub fn request(prompt: &str, agent: String) -> QueryRequest {
    let (operation, params) = route(prompt);
    QueryRequest {
        agent_name: Some(agent),
        query_type: "storage".into(),
        user_id: None,
        query_data: json!({"operation_type":operation,"params":params}),
    }
}

pub fn response(prompt: &str, query: &Value, result: Value) -> Value {
    json!({"prompt":prompt,"mapped_syscall":query["operation_type"],
        "params":query["params"],"response":result["response"]})
}

pub fn route(prompt: &str) -> (&'static str, Value) {
    static PATH: LazyLock<Regex> = LazyLock::new(|| pattern(r"([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)"));
    static STEP: LazyLock<Regex> = LazyLock::new(|| pattern(r"\b([0-9]+)\b"));
    static TARGET: LazyLock<Regex> =
        LazyLock::new(|| pattern(r"(?i)(?:with|to|给)\s+([A-Za-z0-9_-]+)"));
    static DESTINATION: LazyLock<Regex> =
        LazyLock::new(|| pattern(r"(?i)(?:to|into|到)\s+([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)"));
    static QUOTED: LazyLock<Regex> = LazyLock::new(|| pattern(r#"['"]([^'"]+)['"]"#));
    static WRITE: LazyLock<Regex> = LazyLock::new(|| {
        pattern(r"(?i)(?:file\s+)?([A-Za-z0-9_./-]+\.[A-Za-z0-9]+)\s+(?:with|content)\s+(.+)$")
    });
    static SEARCH: LazyLock<Regex> = LazyLock::new(|| {
        pattern(r"(?i)^(?:retrieve|find|search|files|about|查找|检索|搜索|关于)\s*")
    });
    let text = prompt.trim();
    let lower = text.to_lowercase();
    let contains = |words: &[&str]| words.iter().any(|word| lower.contains(word));
    let path = capture(&PATH, text, 1);
    if contains(&["rollback", "回滚", "恢复版本"]) {
        let steps = capture(&STEP, text, 1)
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(1);
        (
            "rollback",
            json!({"file_path":path.unwrap_or("unknown.txt"),"n":steps}),
        )
    } else if contains(&["share", "分享", "共享"]) {
        let target = capture(&TARGET, text, 1).unwrap_or("public");
        (
            "share",
            json!({"file_path":path.unwrap_or("unknown.txt"),"target_agent":target}),
        )
    } else {
        if lower.starts_with("write ") || contains(&["写入", "保存"]) {
            if let (Some(path), Some(content)) =
                (capture(&DESTINATION, text, 1), capture(&QUOTED, text, 1))
            {
                return ("write", json!({"file_path":path,"content":content}));
            }
            if let Some(groups) = WRITE.captures(text) {
                return (
                    "write",
                    json!({"file_path":&groups[1],"content":groups[2].trim().trim_matches(['\'', '"'])}),
                );
            }
        }
        if let Some(path) = path
            && (lower.starts_with("read ")
                || lower.starts_with("cat ")
                || contains(&["读取", "查看文件"]))
        {
            return ("read", json!({"file_path":path}));
        }
        let query = SEARCH.replace(text, "");
        let query = query.trim();
        (
            "retrieve",
            json!({"query_text":if query.is_empty() {text} else {query},"k":3}),
        )
    }
}

fn pattern(source: &str) -> Regex {
    Regex::new(source).expect("valid intent pattern")
}

fn capture<'a>(pattern: &Regex, text: &'a str, index: usize) -> Option<&'a str> {
    Some(pattern.captures(text)?.get(index)?.as_str())
}
