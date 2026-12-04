//! `text.stats`: native `len`, `str.split()` and `str.splitlines()` semantics.
//!
//! Python counts Unicode scalar values (code points) for `len(str)`, splits
//! words on every character for which `str.isspace()` is true, and splits
//! lines on the Unicode line-boundary set used by `str.splitlines()`:
//! `\n`, `\r`, `\r\n`, `\v`, `\f`, `\x1c`, `\x1d`, `\x1e`, `\x85`, `\u2028`
//! and `\u2029`.

use serde_json::{json, Value};

use crate::tools::{invalid, parameters_object, ToolError};

/// Python's `text.split()` whitespace set (Unicode White_Space plus the ASCII
/// information separators `\x1c`..`\x1f`, exactly like CPython).
fn is_python_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{001C}'..='\u{001F}'
            | '\u{0020}'
            | '\u{0085}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
    )
}

/// `len(text.split())`.
fn word_count(text: &str) -> usize {
    text.split(is_python_whitespace)
        .filter(|word| !word.is_empty())
        .count()
}

/// `len(text.splitlines())`.
fn line_count(text: &str) -> usize {
    if text.is_empty() {
        return 0;
    }
    let mut characters = text.chars().peekable();
    let mut lines = 0usize;
    let mut last_was_break = false;
    while let Some(character) = characters.next() {
        let is_break = match character {
            '\r' => {
                // `\r\n` is one line boundary, not two.
                if characters.peek() == Some(&'\n') {
                    characters.next();
                }
                true
            }
            '\n' | '\u{000B}' | '\u{000C}' | '\u{001C}' | '\u{001D}' | '\u{001E}' | '\u{0085}'
            | '\u{2028}' | '\u{2029}' => true,
            _ => false,
        };
        if is_break {
            lines += 1;
        }
        last_was_break = is_break;
    }
    if !last_was_break {
        // The final, unterminated line.
        lines += 1;
    }
    lines
}

/// `text.stats`: `{"chars": ..., "words": ..., "lines": ...}`.
///
/// # Errors
/// Returns [`ToolError::Invalid`] when `text` is present but is not a string.
pub fn text_stats(parameters: &Value) -> Result<Value, ToolError> {
    let text = match parameters_object(parameters)?.and_then(|map| map.get("text")) {
        None => "",
        Some(Value::String(text)) => text.as_str(),
        Some(_) => return Err(invalid("text must be a string")),
    };
    Ok(json!({
        "chars": text.chars().count(),
        "words": word_count(text),
        "lines": line_count(text),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_fixture_matches_python() {
        assert_eq!(word_count("hello resident worker"), 3);
        assert_eq!(line_count("one\ntwo\n"), 2);
        assert_eq!(word_count("  \t\n "), 0);
        assert_eq!(line_count(""), 0);
        assert_eq!(line_count("a\n\nb"), 3);
        assert_eq!(line_count("\r\n"), 1);
    }

    #[test]
    fn unicode_fixture_matches_python() {
        assert_eq!("中文 测试".chars().count(), 5);
        assert_eq!(word_count("中文 测试"), 2);
        assert_eq!(word_count("a\u{00a0}b"), 2);
        assert_eq!(line_count("a\u{2028}b"), 2);
        assert_eq!(line_count("a\u{0085}b"), 2);
    }
}
