//! Minimal extension for processes that exclusively publish or receive contexts.
//! Install as _aios_native.so in a private import directory for that process.
//! It shares the full SDK's classes and storage implementation, but intentionally
//! omits scheduler, model, executor, web and workflow bindings.
#![deny(unsafe_code)]

mod context_store;

use pyo3::prelude::*;

#[allow(unsafe_code)]
#[pymodule]
fn _aios_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("CONTEXT_ONLY", true)?;
    module.add_class::<context_store::NativeContextStore>()?;
    #[cfg(target_os = "linux")]
    context_store::register_shared(module)?;
    Ok(())
}
