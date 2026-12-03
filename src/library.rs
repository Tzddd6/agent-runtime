use serde_json::{Value, json};
use std::collections::BTreeSet;

pub fn tokens(text: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut seen = BTreeSet::new();
    let mut word = String::new();
    let mut chinese = Vec::new();
    let mut groups = Vec::new();
    for ch in text.to_lowercase().chars().chain(std::iter::once(' ')) {
        if ('\u{3400}'..='\u{9fff}').contains(&ch) {
            if !word.is_empty() {
                groups.push(std::mem::take(&mut word));
            }
            chinese.push(ch);
        } else {
            if !chinese.is_empty() {
                if chinese.len() == 1 {
                    groups.push(chinese[0].to_string());
                } else {
                    groups.extend(chinese.windows(2).map(|pair| pair.iter().collect()));
                }
                chinese.clear();
            }
            if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' {
                word.push(ch);
                if word.len() == 64 {
                    groups.push(std::mem::take(&mut word));
                }
            } else if !word.is_empty() {
                groups.push(std::mem::take(&mut word));
            }
        }
    }
    for token in groups {
        let chinese = token
            .chars()
            .next()
            .is_some_and(|c| ('\u{3400}'..='\u{9fff}').contains(&c));
        if (chinese || token.len() >= 2) && !" the and for with this that from have what how is of to a an in on it be are please ".contains(&format!(" {token} ")) && seen.insert(token.clone()) {
            result.push(token);
        }
    }
    result
}

pub fn read(id: &str) -> Option<Value> {
    let docs: Value = serde_json::from_str(include_str!("../assets/library.json"))
        .expect("embedded library is valid JSON");
    docs.get(id).cloned()
}

pub fn search(query: &str, limit: usize) -> Option<Value> {
    if query.is_empty() || query.chars().count() > 1000 || !(1..=6).contains(&limit) {
        return None;
    }
    let docs: Value = serde_json::from_str(include_str!("../assets/library.json"))
        .expect("embedded library is valid JSON");
    let wanted: BTreeSet<_> = tokens(query).into_iter().collect();
    let mut results = Vec::new();
    for (id, doc) in docs.as_object().expect("library object") {
        let text = format!(
            "{id} {} {}",
            doc["title"].as_str().unwrap_or(""),
            doc["text"].as_str().unwrap_or("")
        );
        let score = tokens(&text)
            .iter()
            .filter(|token| wanted.contains(*token))
            .count();
        if score > 0 {
            results.push((score, id, doc));
        }
    }
    results.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(right.1)));
    Some(
        json!({"results":results.into_iter().take(limit).map(|(_,_,doc)| doc).collect::<Vec<_>>()}),
    )
}
