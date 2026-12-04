//! Contract tests for the native `text.stats` tool. OWNER: worker-tools

use aios_worker::tools::{execute_named, text_stats};
use serde_json::json;

fn stats(text: &str) -> serde_json::Value {
    text_stats(&json!({ "text": text })).unwrap()
}

#[test]
fn ascii_fixture_matches_python_semantics() {
    let document = stats("hello resident worker");
    assert_eq!(document["chars"], 21);
    assert_eq!(document["words"], 3);
    assert_eq!(document["lines"], 1);

    // Python: 'one\n\nthree\n'.splitlines() == ['one', '', 'three']
    let document = stats("one\n\nthree\n");
    assert_eq!(document["chars"], 11);
    assert_eq!(document["words"], 2);
    assert_eq!(document["lines"], 3);
}

#[test]
fn empty_and_whitespace_only_documents() {
    assert_eq!(stats(""), json!({ "chars": 0, "words": 0, "lines": 0 }));
    let document = stats("   \t\r\n  ");
    assert_eq!(document["chars"], 8);
    assert_eq!(document["words"], 0);
    assert_eq!(document["lines"], 2);
}

#[test]
fn unicode_fixture_matches_python_semantics() {
    // "中文 测试\n第二行" -> 9 scalar values, 3 words, 2 lines.
    let document = stats("中文 测试\n第二行");
    assert_eq!(document["chars"], 9);
    assert_eq!(document["words"], 3);
    assert_eq!(document["lines"], 2);

    // Python treats NBSP and U+2028 as whitespace / line boundaries.
    assert_eq!(stats("a\u{00a0}b")["words"], 2);
    assert_eq!(stats("a\u{2028}b")["lines"], 2);
    // Four-byte scalars count as one character each, like Python.
    assert_eq!(stats("\u{1F600}\u{1F600}")["chars"], 2);
}

#[test]
fn splitlines_boundaries_match_python() {
    assert_eq!(stats("\n")["lines"], 1);
    assert_eq!(stats("\n\n")["lines"], 2);
    assert_eq!(stats("a\r\nb")["lines"], 2);
    assert_eq!(stats("a\rb")["lines"], 2);
    assert_eq!(stats("a\u{0085}b\u{000b}c")["lines"], 3);
    assert_eq!(stats("no trailing newline")["lines"], 1);
}

#[test]
fn missing_or_invalid_text() {
    assert_eq!(
        text_stats(&json!({})).unwrap(),
        json!({ "chars": 0, "words": 0, "lines": 0 })
    );
    assert!(text_stats(&json!({ "text": 42 })).is_err());
    assert!(execute_named("text.stats", &json!({ "text": "one two" })).is_ok());
    assert_eq!(
        execute_named("text.stats", &json!({ "text": "one two" })).unwrap()["words"],
        2
    );
}
