// Dependencies include serde, sha2, tokio. See THIRD_PARTY_NOTICES.md.
//! Workflow scheduling, DAG orchestration, WAL checkpoint recovery, and agent tool loop planning.
#![deny(unsafe_code)]

pub mod aeo;
pub mod agent_loop;
pub mod checkpoint;
pub mod contract;
pub mod dag;
pub mod engine;
mod frontier;
pub mod reconciler;
