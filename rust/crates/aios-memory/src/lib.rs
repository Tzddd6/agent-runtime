// Dependencies include dashmap, parking_lot. See THIRD_PARTY_NOTICES.md.
//! Agent memory and context injection.
#![deny(unsafe_code)]

mod barrier;
mod eviction;
mod notes;
mod search_index;
pub use barrier::WriteBarrier;
pub use notes::{salient_terms, Changes, MemoryStore, Note, NoteEdit};

pub fn format_context(user: &str, notes: &[String]) -> String {
    let mut text = format!("[AIOS Memory Context for user '{user}']:");
    for note in notes {
        text.push_str("\n- ");
        text.push_str(note);
    }
    text
}
