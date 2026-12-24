// Dependencies include rusqlite, quick-xml, zip. See THIRD_PARTY_NOTICES.md.
//! Persistent context, database, and file storage.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
pub mod shared_arena;

pub mod attachments;
pub mod chat_store;
pub mod context_store;
pub mod database;
pub mod document_parser;
pub mod intent_router;
pub mod job_store;
pub mod knowledge;
pub mod lsfs;
mod records;
pub mod side_effect_ledger;
pub mod vec_store;

/// Ablations are fixed for the lifetime of one isolated trial process.
pub fn optimization_enabled(name: &str) -> bool {
    static DISABLED: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    !DISABLED
        .get_or_init(|| std::env::var("AIOS_NN_DISABLE").unwrap_or_default())
        .split(',')
        .any(|item| item.trim() == name)
}
