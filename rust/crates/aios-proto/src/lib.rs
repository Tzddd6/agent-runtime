// Dependencies include serde, sha2. See THIRD_PARTY_NOTICES.md.
//! Shared content addressing and JSON wire representation for context payloads.
#![deny(unsafe_code)]

pub mod contracts;
mod worker_protocol;
pub use contracts::*;
pub use worker_protocol::*;

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// A Python `json.dumps(..., ensure_ascii=False)` view of compact JSON. Copy the
/// numeric tokens verbatim, including Python's arbitrary-precision integers.
pub fn display_json(compact: &str) -> String {
    let mut output = String::with_capacity(compact.len());
    let mut quoted = false;
    let mut escaped = false;
    for ch in compact.chars() {
        output.push(ch);
        if quoted {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                quoted = false;
            }
        } else if ch == '"' {
            quoted = true;
        } else if ch == ':' || ch == ',' {
            output.push(' ');
        }
    }
    output
}

const PRIORITY_KEYS: [&str; 5] = ["goal", "constraints", "claims", "summary", "status"];

/// Locate complete top-level members in display JSON without parsing numbers or
/// re-encoding their values. Priority keys have a unique compact ASCII spelling.
fn priority_fields(text: &str) -> [Option<&str>; 5] {
    let mut fields = [None; 5];
    if !text.starts_with('{') {
        return fields;
    }
    let mut depth = 0;
    let mut start = 1;
    let mut colon = None;
    let mut quoted = false;
    let mut escaped = false;
    for (i, byte) in text.bytes().enumerate() {
        if quoted {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
            }
            continue;
        }
        if depth == 1 && (byte == b',' || byte == b'}') {
            if let Some(split) = colon.take() {
                let key = text[start..split].trim().trim_matches('"');
                if let Some(index) = PRIORITY_KEYS.iter().position(|&k| k == key) {
                    fields[index] = Some(text[split + 1..i].trim_start());
                }
            }
            start = i + 1;
        }
        match byte {
            b'"' => quoted = true,
            b'{' | b'[' => depth += 1,
            b'}' | b']' => depth -= 1,
            b':' if depth == 1 => colon = Some(i),
            _ => {}
        }
    }
    fields
}

pub struct BudgetView {
    pub content: String,
    pub raw_bytes: usize,
    pub truncated: bool,
}

fn member_prefix(object: &str, key: &str) -> String {
    let separator = if object.len() == 1 { "" } else { ", " };
    format!("{separator}\"{key}\": ")
}

fn append_member(object: &mut String, key: &str, value: &str, budget: usize) {
    let prefix = member_prefix(object, key);
    if object.len() + prefix.len() + value.len() < budget {
        object.push_str(&prefix);
        object.push_str(value);
    }
}

/// Bound the UTF-8 bytes of the displayed JSON content (excluding the envelope).
pub fn budget_view(id: &str, compact: &str, budget: usize) -> Result<BudgetView, &'static str> {
    if budget < 2 {
        return Err("Context byte budget must be at least two bytes");
    }
    let text = display_json(compact);
    let raw_bytes = text.len();
    if raw_bytes <= budget {
        return Ok(BudgetView {
            content: text,
            raw_bytes,
            truncated: false,
        });
    }
    let mut object = String::from("{");
    append_member(
        &mut object,
        "_context_ref",
        &serde_json::to_string(id).unwrap(),
        budget,
    );
    for (key, field) in PRIORITY_KEYS.into_iter().zip(priority_fields(&text)) {
        if let Some(value) = field {
            append_member(&mut object, key, value, budget);
        }
    }
    let prefix = member_prefix(&object, "_truncated_preview");
    // Reserve two quotation marks and the closing brace. Walk scalar boundaries
    // once, charging the bytes each character occupies inside a JSON string.
    if let Some(mut available) = budget.checked_sub(object.len() + prefix.len() + 3) {
        let mut end = 0;
        for ch in text.chars() {
            let escaped = match ch {
                '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
                '\0'..='\u{1f}' => 6,
                _ => ch.len_utf8(),
            };
            if escaped > available {
                break;
            }
            available -= escaped;
            end += ch.len_utf8();
        }
        object.push_str(&prefix);
        object.push_str(&serde_json::to_string(&text[..end]).unwrap());
    }
    object.push('}');
    Ok(BudgetView {
        content: object,
        raw_bytes,
        truncated: true,
    })
}

const STRUCTURAL_PRIORITY_KEYS: [&str; 10] = [
    "goal",
    "constraints",
    "claims",
    "summary",
    "status",
    "error",
    "failure_class",
    "success",
    "public",
    "heldout",
];

/// Fast bilingual token estimator (`ceil(ascii/4) + ceil(non_ascii_chars*1.5)`).
#[must_use]
pub fn estimate_tokens_fast(text: &str) -> usize {
    let mut ascii_bytes = 0usize;
    let mut non_ascii_chars = 0usize;
    for ch in text.chars() {
        if ch.is_ascii() {
            ascii_bytes += 1;
        } else {
            non_ascii_chars += 1;
        }
    }
    ascii_bytes.div_ceil(4) + (non_ascii_chars * 3).div_ceil(2)
}

fn compact_json_value(value: &Value, max_str_bytes: usize, max_array_items: usize) -> Value {
    match value {
        Value::String(s) if s.len() > max_str_bytes => {
            let keep_head = (max_str_bytes / 2).max(16);
            let keep_tail = (max_str_bytes / 4).max(8);
            if s.len() <= keep_head + keep_tail + 32 {
                return Value::String(s.clone());
            }
            let head_end = floor_char_boundary(s, keep_head);
            let tail_start = ceil_char_boundary(s, s.len().saturating_sub(keep_tail));
            let omitted = tail_start.saturating_sub(head_end);
            Value::String(format!(
                "{}...[truncated {omitted} bytes]...{}",
                &s[..head_end],
                &s[tail_start..]
            ))
        }
        Value::Array(items) if items.len() > max_array_items => {
            let head_n = (max_array_items / 2).max(1);
            let tail_n = (max_array_items - head_n).max(1);
            let omitted = items.len().saturating_sub(head_n + tail_n);
            let mut out = Vec::with_capacity(head_n + tail_n + 1);
            for item in items.iter().take(head_n) {
                out.push(compact_json_value(item, max_str_bytes, max_array_items));
            }
            out.push(serde_json::json!({ "_omitted_items": omitted }));
            for item in items.iter().skip(items.len() - tail_n) {
                out.push(compact_json_value(item, max_str_bytes, max_array_items));
            }
            Value::Array(out)
        }
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(
                    k.clone(),
                    compact_json_value(v, max_str_bytes, max_array_items),
                );
            }
            Value::Object(out)
        }
        _ => value.clone(),
    }
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Structural byte- and token-budget-aware compaction for JSON context objects.
///
/// Guarantees `view.content.len() <= byte_budget` and honors `token_budget` when supplied.
pub fn structural_budget_view(
    id: &str,
    compact: &str,
    byte_budget: usize,
    token_budget: Option<usize>,
) -> Result<BudgetView, &'static str> {
    if byte_budget < 2 {
        return Err("Context byte budget must be at least two bytes");
    }
    let effective_budget = match token_budget {
        Some(tokens) => byte_budget.min(tokens.saturating_mul(4).max(2)),
        None => byte_budget,
    };
    let text = display_json(compact);
    let raw_bytes = text.len();
    if raw_bytes <= effective_budget
        && token_budget.is_none_or(|t| estimate_tokens_fast(&text) <= t)
    {
        return Ok(BudgetView {
            content: text,
            raw_bytes,
            truncated: false,
        });
    }
    let Ok(Value::Object(source_map)) = serde_json::from_str::<Value>(compact) else {
        return budget_view(id, compact, effective_budget);
    };

    let mut out = Map::new();
    out.insert("_context_ref".to_owned(), Value::String(id.to_owned()));
    let mut omitted_keys: Vec<String> = Vec::new();

    let mut ordered_keys: Vec<&String> = Vec::with_capacity(source_map.len());
    for prio in STRUCTURAL_PRIORITY_KEYS {
        if let Some((k, _)) = source_map.get_key_value(prio) {
            ordered_keys.push(k);
        }
    }
    for k in source_map.keys() {
        if !STRUCTURAL_PRIORITY_KEYS.contains(&k.as_str()) {
            ordered_keys.push(k);
        }
    }

    for key in ordered_keys {
        let raw_val = &source_map[key];
        let compacted = compact_json_value(raw_val, (effective_budget / 3).max(64), 4);
        out.insert(key.clone(), compacted);
        let candidate = display_json(&Value::Object(out.clone()).to_string());
        let within_tokens = token_budget.is_none_or(|t| estimate_tokens_fast(&candidate) <= t);
        if candidate.len() > effective_budget || !within_tokens {
            out.remove(key);
            omitted_keys.push(key.clone());
        }
    }

    if !omitted_keys.is_empty() {
        out.insert(
            "_compacted_keys".to_owned(),
            Value::Array(omitted_keys.iter().cloned().map(Value::String).collect()),
        );
        let candidate = display_json(&Value::Object(out.clone()).to_string());
        if candidate.len() > effective_budget
            || token_budget.is_some_and(|t| estimate_tokens_fast(&candidate) > t)
        {
            out.remove("_compacted_keys");
        }
    }

    let rendered = display_json(&Value::Object(out).to_string());
    if rendered.len() <= effective_budget
        && token_budget.is_none_or(|t| estimate_tokens_fast(&rendered) <= t)
    {
        return Ok(BudgetView {
            content: rendered,
            raw_bytes,
            truncated: true,
        });
    }
    budget_view(id, compact, effective_budget)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::{json, Value};

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1024))]
        #[test]
        fn utf8_budget_counts_serialized_bytes(
            chars in prop::collection::vec(any::<char>(), 0..128),
            budget in 2_usize..=1024,
        ) {
            let value = json!({"status": "好", "detail": chars.into_iter().collect::<String>(), "goal": "🔎"});
            let compact = value.to_string();
            let view = budget_view("ctx_test", &compact, budget).unwrap();
            let displayed: Value = serde_json::from_str(&view.content).unwrap();
            prop_assert!(view.content.len() <= budget);
            prop_assert_eq!(view.raw_bytes, display_json(&compact).len());
            if !view.truncated {
                prop_assert_eq!(displayed, value);
            } else if let Some(preview) = displayed.get("_truncated_preview") {
                prop_assert!(display_json(&compact).starts_with(preview.as_str().unwrap()));
            }
        }
    }

    #[test]
    fn priority_fields_keep_nested_values_complete() {
        let compact = r#"{"claims":["a, b",{"summary":"s"}],"goal":"ok","long":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}"#;
        let view = budget_view("ctx_0", compact, 105).unwrap();
        let v: Value = serde_json::from_str(&view.content).unwrap();
        assert_eq!(v["claims"], json!(["a, b", {"summary":"s"}]));
        assert_eq!(v["goal"], "ok");
        assert!(budget_view("ctx_0", compact, 1).is_err());
        assert_eq!(budget_view("ctx_0", compact, 2).unwrap().content, "{}");
    }

    #[test]
    fn structural_budget_view_honors_byte_and_token_budgets() {
        let compact = json!({
            "goal": "Fix OOM leak",
            "status": "failed",
            "error": "OomKilled",
            "huge_trace": "line_0123456789 ".repeat(200),
            "items": (0..20).map(|i| format!("entry_{i}")).collect::<Vec<_>>()
        })
        .to_string();
        let view = structural_budget_view("ctx_s1", &compact, 480, Some(100)).unwrap();
        assert!(view.truncated);
        assert!(view.content.len() <= 480);
        assert!(estimate_tokens_fast(&view.content) <= 100);
        let parsed: Value = serde_json::from_str(&view.content).unwrap();
        assert_eq!(parsed["goal"], "Fix OOM leak");
        assert_eq!(parsed["error"], "OomKilled");
    }

    #[test]
    fn contracts_resource_vector_and_psi_roundtrip() {
        let limits = ResourceLimits::default();
        let vec: ResourceVector = limits.into();
        assert_eq!(vec, ResourceVector::new(250, 64 * 1024 * 1024, 4));
        assert_eq!(ResourceLimits::try_from(vec).unwrap(), limits);

        let psi = PsiMetrics {
            source: "cgroup_v2".to_owned(),
            pressure_level: PressureLevel::Critical,
            sampled_at: 1.5,
            ..PsiMetrics::default()
        };
        let encoded = serde_json::to_string(&psi).unwrap();
        let decoded: PsiMetrics = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, psi);
    }
}
