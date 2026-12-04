//! Windows Job Object implementation. OWNER: cgroup-win-telemetry
//!
//! `manager.rs` keeps its `cfg(windows)` attempt state behind
//! `crate::windows::job::JobObject` (re-exported by `lib.rs`);
//! `fallback.rs` uses [`process_alive`] for its process-group drain check.
pub mod job;

pub use job::process_alive;
