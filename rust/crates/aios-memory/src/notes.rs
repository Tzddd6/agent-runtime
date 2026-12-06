use crate::eviction::EvictionHeap;
use crate::search_index::SearchIndex;
use std::collections::{HashMap, HashSet, VecDeque};

/// The two alternatives of the Python ASCII/CJK tokenizer are separate runs.
pub fn salient_terms(content: &str, limit: usize) -> Vec<String> {
    let mut result = Vec::new();
    let mut chars = content.chars().flat_map(char::to_lowercase).peekable();
    fn category(c: char) -> u8 {
        if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
            1
        } else if ('\u{4e00}'..='\u{9fff}').contains(&c) {
            2
        } else {
            0
        }
    }
    while let Some(ch) = chars.next() {
        let kind = category(ch);
        if kind == 0 {
            continue;
        }
        let mut word = String::from(ch);
        while let Some(c) = chars.next_if(|c| category(*c) == kind) {
            word.push(c);
        }
        if word.chars().count() >= 2
            && !matches!(
                word.as_str(),
                "the"
                    | "and"
                    | "for"
                    | "with"
                    | "this"
                    | "that"
                    | "from"
                    | "into"
                    | "用户"
                    | "可以"
                    | "一个"
                    | "我们"
            )
            && !result.contains(&word)
        {
            result.push(word);
            if result.len() >= limit {
                break;
            }
        }
    }
    result
}

#[derive(Clone)]
pub struct Note {
    pub id: String,
    pub content: String,
    pub user: String,
    pub agent: String,
    pub shared: bool,
    pub keywords: Vec<String>,
    pub tags: Vec<String>,
    pub summary: String,
    pub links: Vec<String>,
    pub evolution: usize,
    pub updated: f64,
    pub history: VecDeque<u64>,
    content_terms: Vec<String>,
    labels: HashSet<String>,
    terms: HashSet<String>,
    order: u64,
}

impl Note {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: String,
        content: String,
        user: String,
        agent: String,
        shared: bool,
        mut keywords: Vec<String>,
        mut tags: Vec<String>,
        wall: f64,
        access: u64,
    ) -> Self {
        let content_terms = salient_terms(&content, 12);
        if keywords.is_empty() {
            keywords.extend(content_terms.iter().take(6).cloned());
        }
        if tags.is_empty() {
            tags.extend(keywords.iter().take(3).cloned());
        }
        let title: String = content.chars().take(120).collect();
        let summary = format!("[{}] {title}", tags.join(", "));
        let mut note = Self {
            id,
            content,
            user,
            agent,
            shared,
            keywords,
            tags,
            summary,
            links: Vec::new(),
            evolution: 0,
            updated: wall,
            history: VecDeque::from([access]),
            content_terms,
            labels: HashSet::new(),
            terms: HashSet::new(),
            order: 0,
        };
        note.index_labels();
        note
    }

    fn index_labels(&mut self) {
        self.labels = self
            .keywords
            .iter()
            .chain(&self.tags)
            .map(|s| s.to_lowercase())
            .collect();
        self.terms = self
            .labels
            .iter()
            .chain(&self.content_terms)
            .cloned()
            .collect();
    }

    pub fn similarity(&self, other: &Self) -> f64 {
        fn jaccard(a: &HashSet<String>, b: &HashSet<String>) -> f64 {
            if a.is_empty() || b.is_empty() {
                return 0.0;
            }
            let both = a.intersection(b).count();
            both as f64 / (a.len() + b.len() - both) as f64
        }
        jaccard(&self.labels, &other.labels).max(jaccard(&self.terms, &other.terms))
    }

    fn score(&self, k: usize) -> u64 {
        if self.history.len() < k {
            self.history[0] / 2
        } else {
            self.history[self.history.len() - k]
        }
    }

    fn search_text(&self) -> String {
        format!(
            "{} {} {}",
            self.content,
            self.keywords.join(" "),
            self.tags.join(" ")
        )
        .to_lowercase()
    }

    fn visible(&self, user: Option<&str>, agent: Option<&str>) -> bool {
        user.is_none_or(|u| self.user == u) && agent.is_none_or(|a| self.agent == a || self.shared)
    }

    fn evolve(&mut self, other: &Note, wall: f64) {
        fn merge(items: &mut Vec<String>, new_items: &[String], limit: usize) {
            let mut seen = HashSet::new();
            *items = items
                .iter()
                .chain(new_items)
                .filter(|s| seen.insert(s.as_str()))
                .take(limit)
                .cloned()
                .collect();
        }
        self.links.push(other.id.clone());
        merge(&mut self.tags, &other.tags, 6);
        merge(&mut self.keywords, &other.keywords, 8);
        self.evolution += 1;
        self.updated = wall;
        let prefix: String = self.content.chars().take(100).collect();
        self.summary = format!(
            "[{}] {prefix} (evolved#{} <- {})",
            self.tags.join(", "),
            self.evolution,
            other.id
        );
        self.index_labels();
    }
}

#[derive(Default)]
pub struct Changes {
    pub removed: Vec<String>,
    pub changed: HashSet<String>,
}

/// Writable fields of an SDK note retained by its caller.
pub struct NoteEdit {
    pub user: String,
    pub agent: String,
    pub shared: bool,
    pub content: String,
    pub keywords: Vec<String>,
    pub tags: Vec<String>,
    pub summary: String,
    pub updated: f64,
    pub accesses: VecDeque<u64>,
    pub links: Vec<String>,
    pub evolution: usize,
}

pub struct MemoryStore {
    notes: HashMap<String, Note>,
    ids_by_order: HashMap<u64, String>,
    search_index: SearchIndex,
    eviction: EvictionHeap,
    users: HashSet<String>,
    latest_user: Option<String>,
    next_order: u64,
    used_bytes: usize,
    limit: usize,
    k: usize,
}

impl MemoryStore {
    pub fn new(limit: usize, k: usize) -> Self {
        Self {
            notes: HashMap::new(),
            ids_by_order: HashMap::new(),
            search_index: SearchIndex::default(),
            eviction: EvictionHeap::default(),
            users: HashSet::new(),
            latest_user: None,
            next_order: 0,
            used_bytes: 0,
            limit,
            k: k.max(1),
        }
    }
    pub fn note(&self, id: &str) -> Option<&Note> {
        self.notes.get(id)
    }
    pub fn edit_handle(&mut self, id: &str, mut edit: NoteEdit) -> Result<Changes, String> {
        let mut changes = Changes::default();
        let Some(current) = self.notes.get(id) else {
            return Ok(changes);
        };
        if edit.accesses.is_empty() {
            return Err("Memory access history must be nonempty".into());
        }
        let text_changed = edit.content != current.content;
        if text_changed {
            self.validate_size(edit.content.len())?;
            self.used_bytes -= current.content.len();
            self.eviction.remove(id);
            self.evict(edit.content.len(), &mut changes);
            self.used_bytes += edit.content.len();
        }
        edit.links.retain(|link| self.notes.contains_key(link));
        let note = self.notes.get_mut(id).unwrap();
        let reindex = text_changed || edit.keywords != note.keywords || edit.tags != note.tags;
        if text_changed {
            note.content = edit.content;
            note.content_terms = salient_terms(&note.content, 12);
        }
        note.agent = edit.agent;
        note.user = edit.user;
        note.shared = edit.shared;
        note.keywords = edit.keywords;
        note.tags = edit.tags;
        if reindex {
            note.index_labels();
            self.search_index.update(note.order, &note.search_text());
        }
        note.summary = edit.summary;
        note.updated = edit.updated;
        note.history = edit.accesses;
        note.links = edit.links;
        note.evolution = edit.evolution;
        self.eviction.set(id, note.score(self.k), note.order);
        changes.changed.insert(id.into());
        Ok(changes)
    }
    pub fn users(&self) -> &HashSet<String> {
        &self.users
    }
    pub fn latest_user(&self) -> Option<&str> {
        self.latest_user.as_deref()
    }
    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    fn remove_inner(&mut self, id: &str, changes: &mut Changes) {
        if let Some(note) = self.notes.remove(id) {
            self.ids_by_order.remove(&note.order);
            self.search_index.remove(note.order);
            self.eviction.remove(id);
            self.used_bytes -= note.content.len();
            for linked in &note.links {
                if let Some(other) = self.notes.get_mut(linked) {
                    other.links.retain(|neighbor| neighbor != id);
                    changes.changed.insert(linked.clone());
                }
            }
            changes.changed.remove(id);
            changes.removed.push(note.id);
        }
    }

    fn evict(&mut self, incoming: usize, changes: &mut Changes) {
        while self.used_bytes > self.limit - incoming {
            let victim = self
                .eviction
                .first()
                .expect("accounted bytes must have a resident owner")
                .to_owned();
            self.remove_inner(&victim, changes);
        }
    }

    fn validate_size(&self, bytes: usize) -> Result<(), String> {
        if bytes > self.limit {
            Err(format!(
                "Memory note size ({bytes}B) exceeds kernel memory_limit ({}B)",
                self.limit
            ))
        } else {
            Ok(())
        }
    }

    pub fn add(
        &mut self,
        mut note: Note,
        threshold: f64,
        max_links: usize,
    ) -> Result<Changes, String> {
        self.validate_size(note.content.len())?;
        if self.notes.contains_key(&note.id) {
            return Err("Duplicate memory ID".into());
        }
        let mut changes = Changes::default();
        self.evict(note.content.len(), &mut changes);
        let mut scored: Vec<_> = self
            .notes
            .values()
            .filter(|n| n.user == note.user && (n.agent == note.agent || n.shared && note.shared))
            .filter_map(|n| {
                let similarity = n.similarity(&note);
                (similarity >= threshold).then(|| (similarity, n.order, n.id.clone()))
            })
            .collect();
        scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        for (_, _, linked) in scored.into_iter().take(max_links) {
            if let Some(neighbor) = self.notes.get_mut(&linked) {
                neighbor.evolve(&note, note.updated);
                self.search_index
                    .update(neighbor.order, &neighbor.search_text());
            }
            changes.changed.insert(linked.clone());
            note.links.push(linked);
        }
        self.users.insert(note.user.clone());
        self.latest_user = Some(note.user.clone());
        note.order = self.next_order;
        self.next_order += 1;
        self.eviction.set(&note.id, note.score(self.k), note.order);
        self.used_bytes += note.content.len();
        changes.changed.insert(note.id.clone());
        self.search_index.update(note.order, &note.search_text());
        self.ids_by_order.insert(note.order, note.id.clone());
        self.notes.insert(note.id.clone(), note);
        Ok(changes)
    }

    pub fn touch(&mut self, id: &str, access: u64) -> bool {
        let Some(note) = self.notes.get_mut(id) else {
            return false;
        };
        note.history.push_back(access);
        if note.history.len() > self.k.saturating_mul(2) {
            note.history.pop_front();
        }
        self.eviction.set(id, note.score(self.k), note.order);
        true
    }

    pub fn update(
        &mut self,
        id: &str,
        content: String,
        wall: f64,
        access: u64,
    ) -> Result<Changes, String> {
        let mut changes = Changes::default();
        let Some(current) = self.notes.get(id) else {
            return Ok(changes);
        };
        self.validate_size(content.len())?;
        self.used_bytes -= current.content.len();
        self.eviction.remove(id);
        self.evict(content.len(), &mut changes);
        self.used_bytes += content.len();
        let note = self.notes.get_mut(id).unwrap();
        note.content = content;
        note.content_terms = salient_terms(&note.content, 12);
        note.keywords = note.content_terms.iter().take(6).cloned().collect();
        note.index_labels();
        self.search_index.update(note.order, &note.search_text());
        note.updated = wall;
        note.summary = format!(
            "[{}] {}",
            note.tags.join(", "),
            note.content.chars().take(120).collect::<String>()
        );
        self.touch(id, access);
        changes.changed.insert(id.to_owned());
        Ok(changes)
    }

    pub fn remove(&mut self, id: &str) -> Changes {
        let mut changes = Changes::default();
        self.remove_inner(id, &mut changes);
        changes
    }

    pub fn clear(&mut self, user: &str, agent: &str) -> Changes {
        let ids: Vec<_> = self
            .notes
            .values()
            .filter(|n| n.user == user && n.agent == agent)
            .map(|n| n.id.clone())
            .collect();
        let mut changes = Changes::default();
        for id in ids {
            self.remove_inner(&id, &mut changes);
        }
        changes
    }

    pub fn list(&self, user: Option<&str>) -> Vec<String> {
        let mut notes: Vec<_> = self
            .notes
            .values()
            .filter(|n| n.visible(user, None))
            .collect();
        notes.sort_unstable_by(|a, b| b.updated.total_cmp(&a.updated).then(a.order.cmp(&b.order)));
        notes.into_iter().map(|n| n.id.clone()).collect()
    }

    pub fn search(
        &mut self,
        query: &str,
        user: Option<&str>,
        agent: Option<&str>,
        k: usize,
        access: u64,
    ) -> Vec<String> {
        let k = k.max(1);
        let terms: Vec<_> = query.split_whitespace().map(str::to_lowercase).collect();
        let score = |note: &Note| {
            if terms.is_empty() {
                return Some(note.updated);
            }
            let text = note.search_text();
            let hits = terms
                .iter()
                .filter(|term| text.contains(term.as_str()))
                .count();
            (hits != 0).then(|| hits as f64 * 1000.0 + note.score(self.k) as f64 * 1e-15)
        };
        let mut ranked = Vec::new();
        let mut consider = |note: &Note| {
            if note.visible(user, agent) {
                if let Some(score) = score(note) {
                    ranked.push((score, note.order, note.id.clone()));
                }
            }
        };
        if let Some(candidates) = self.search_index.candidates(&terms) {
            for id in candidates
                .iter()
                .filter_map(|order| self.ids_by_order.get(order))
            {
                if let Some(note) = self.notes.get(id) {
                    consider(note);
                }
            }
        } else {
            self.notes.values().for_each(consider);
        }
        ranked.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let mut ids = Vec::new();
        let mut seen = HashSet::new();
        for (_, _, id) in ranked.into_iter().take(k) {
            if ids.len() >= k {
                break;
            }
            if seen.insert(id.clone()) {
                ids.push(id.clone());
            }
            let Some(note) = self.notes.get(&id) else {
                continue;
            };
            for linked in &note.links {
                if ids.len() >= k {
                    break;
                }
                if self
                    .notes
                    .get(linked)
                    .is_some_and(|neighbor| neighbor.visible(user, agent))
                    && seen.insert(linked.clone())
                {
                    ids.push(linked.clone());
                }
            }
        }
        for (offset, id) in ids.iter().enumerate() {
            self.touch(id, access.saturating_add(offset as u64));
        }
        ids.truncate(k);
        ids
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(id: &str, content: &str, access: u64) -> Note {
        Note::new(
            id.into(),
            content.into(),
            "user".into(),
            "agent".into(),
            false,
            vec!["systems".into()],
            vec![],
            access as f64,
            access,
        )
    }

    #[test]
    fn eviction_and_resize_remove_links_without_evicting_the_updated_note() {
        let mut store = MemoryStore::new(14, 2);
        store.add(note("first", "kernel", 100), 0.15, 4).unwrap();
        store.add(note("second", "kernel", 150), 0.15, 4).unwrap();
        assert_eq!(store.note("first").unwrap().links, ["second"]);
        let growth = store
            .update("first", "three words".into(), 2.0, 160)
            .unwrap();
        assert_eq!(growth.removed, ["second"]);
        let first = store.note("first").unwrap();
        assert_eq!(first.keywords, ["three", "words"]);
        assert!(first.links.is_empty());
        assert!(store
            .update("first", "more than the budget".into(), 3.0, 170)
            .is_err());
        assert_eq!(store.used_bytes(), 11);
        assert_eq!(store.note("first").unwrap().content, "three words");
    }

    #[test]
    fn hot_notes_survive_lru_k_pressure_and_private_notes_do_not_cross_agents() {
        let mut store = MemoryStore::new(12, 2);
        store.add(note("hot", "same", 100), 0.15, 4).unwrap();
        store.add(note("cold", "same", 110), 0.15, 4).unwrap();
        store.touch("hot", 120);
        let mut other = note("private", "private", 130);
        other.agent = "another".into();
        store.add(other, 0.15, 4).unwrap();
        assert!(store.note("cold").is_none());
        assert!(store.note("hot").unwrap().links.is_empty());
        assert!(store
            .search("private", Some("user"), Some("agent"), 3, 200)
            .is_empty());
        assert_eq!(
            store.search("ame", Some("user"), Some("agent"), 3, 201),
            ["hot"]
        );
        assert_eq!(store.clear("user", "agent").removed, ["hot"]);
        assert_eq!(store.list(None), ["private"]);
    }
}
