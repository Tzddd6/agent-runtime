//! Inverted index for existing case-insensitive substring matching.

use std::collections::{HashMap, HashSet};

type Gram = [u8; 3];
const MAX_GRAMS_PER_NOTE: usize = 4096;

#[derive(Default)]
pub(crate) struct SearchIndex {
    postings: HashMap<Gram, HashSet<u64>>,
    by_note: HashMap<u64, HashSet<Gram>>,
    large_notes: HashSet<u64>,
}

impl SearchIndex {
    pub(crate) fn update(&mut self, note: u64, text: &str) {
        self.remove(note);
        let mut grams = HashSet::new();
        for gram in trigrams(text) {
            grams.insert(gram);
            if grams.len() > MAX_GRAMS_PER_NOTE {
                // An exact check still examines this note, without a large postings list.
                self.large_notes.insert(note);
                return;
            }
        }
        for gram in &grams {
            self.postings.entry(*gram).or_default().insert(note);
        }
        self.by_note.insert(note, grams);
    }

    pub(crate) fn remove(&mut self, note: u64) {
        self.large_notes.remove(&note);
        if let Some(grams) = self.by_note.remove(&note) {
            for gram in grams {
                if let Some(posting) = self.postings.get_mut(&gram) {
                    posting.remove(&note);
                    if posting.is_empty() {
                        self.postings.remove(&gram);
                    }
                }
            }
        }
    }

    pub(crate) fn candidates(&self, terms: &[String]) -> Option<HashSet<u64>> {
        if terms.is_empty() || terms.iter().any(|term| term.len() < 3) {
            return None;
        }
        let mut candidates = self.large_notes.clone();
        for term in terms {
            let mut postings = trigrams(term).map(|gram| self.postings.get(&gram));
            // Every hit contains every gram. The least common posting is
            // enough to cheaply select a superset for exact substring scoring.
            let least_common = postings.try_fold(None::<&HashSet<u64>>, |current, posting| {
                let posting = posting?;
                Some(Some(match current {
                    Some(old) if old.len() <= posting.len() => old,
                    _ => posting,
                }))
            });
            if let Some(Some(posting)) = least_common {
                candidates.extend(posting);
            }
        }
        Some(candidates)
    }
}

fn trigrams(text: &str) -> impl Iterator<Item = Gram> + '_ {
    text.as_bytes()
        .windows(3)
        .map(|bytes| [bytes[0], bytes[1], bytes[2]])
}
