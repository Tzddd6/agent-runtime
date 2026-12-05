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
