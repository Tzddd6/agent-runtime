//! Syscall scheduling and resource admission.

#![deny(unsafe_code)]

pub mod adaptive;
pub mod balanced;
pub mod context;
pub mod dispatch;
pub mod drf;
pub mod error;
mod joint2;
pub mod resource;
pub mod scheduler;
