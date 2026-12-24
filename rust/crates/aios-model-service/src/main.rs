// Crate dependencies include reqwest, tokio, zeroize. See THIRD_PARTY_NOTICES.md.
//! Standalone RAM-only key-holding model service binary.
#![deny(unsafe_code)]

fn main() {
    if aios_model_service::hardening::enforce_non_dumpable().is_err() {
        eprintln!("aios-model-service: process hardening failed");
        std::process::exit(70);
    }
    aios_model_service::server::run_cli();
}
