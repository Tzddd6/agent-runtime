//! Shared content addressing and JSON wire representation for context payloads.

#![deny(unsafe_code)]

mod worker_protocol;
pub use worker_protocol::*;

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
}
