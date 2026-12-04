//! Model service process and client.

#![deny(unsafe_code)]

#[cfg(feature = "client")]
pub mod client;
#[cfg(feature = "client")]
pub mod protocol;

#[cfg(feature = "service")]
pub mod engine;
#[cfg(feature = "service")]
pub mod hardening;
#[cfg(feature = "service")]
pub mod mock;
#[cfg(feature = "service")]
pub mod profiles;
#[cfg(feature = "service")]
pub mod routing;
#[cfg(feature = "service")]
pub mod server;
#[cfg(feature = "service")]
pub mod sse;
#[cfg(feature = "service")]
pub mod streaming;
#[cfg(feature = "service")]
pub mod upstream;
