// Dependencies include reqwest, tokio, zeroize. See THIRD_PARTY_NOTICES.md.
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

/// This switch is read once per process. Never pass arbitrary environment
/// values through the service's clean spawn boundary.
pub(crate) fn fast_routing() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|item| item == "B8"))
    })
}
