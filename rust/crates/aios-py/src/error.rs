//! Exception mapping for the native extension.
//!
//! Contract (CONTRACTS.md §6/§7):
//!
//! * invalid arguments / oversized payloads → [`pyo3::exceptions::PyValueError`],
//! * infrastructure failures (cgroup, spawn, cleanup, worker crash) →
//!   [`pyo3::exceptions::PyRuntimeError`] and the original `Display` text is
//!   preserved so `CLEANUP_FAILED:` style prefixes survive the boundary,
//! * a wait deadline that expires → the extended
//!   [`crate::TimeoutExpired`] exception (a `TimeoutError` subclass) so the
//!   Python facade can translate it into `subprocess.TimeoutExpired`.

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::PyErr;

/// Map an infrastructure failure onto `RuntimeError` keeping the native text.
///
/// The `Display` implementation of every native error type already carries the
/// machine-readable prefixes the Python facade relies on (`CLEANUP_FAILED:`,
/// `delegated cgroup root is invalid`, ...), so the message is forwarded as is.
pub(crate) fn runtime_error(message: impl Into<String>) -> PyErr {
    PyRuntimeError::new_err(message.into())
}

/// Map a rejected argument onto `ValueError`.
pub(crate) fn value_error(message: impl Into<String>) -> PyErr {
    PyValueError::new_err(message.into())
}

/// Raise the extended `TimeoutExpired` (`TimeoutError` subclass).
pub(crate) fn timeout_expired(message: impl Into<String>) -> PyErr {
    PyErr::new::<crate::TimeoutExpired, _>(message.into())
}

/// Map an [`aios_worker::executor::ExecutorError`] onto the Python exception
/// taxonomy agreed with the process-launcher owner.
pub(crate) fn executor_error(error: aios_worker::executor::ExecutorError) -> PyErr {
    use aios_worker::executor::ExecutorError;

    match &error {
        ExecutorError::WaitTimeout => timeout_expired(error.to_string()),
        ExecutorError::InvalidRequest(_)
        | ExecutorError::PayloadTooLarge
        | ExecutorError::ResultTooLarge { .. } => value_error(error.to_string()),
        _ => runtime_error(error.to_string()),
    }
}
