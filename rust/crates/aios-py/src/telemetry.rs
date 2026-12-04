//! Machine telemetry binding (`aios.os_kernel.telemetry.MachineSampler`).
//!
//! The native sampler keeps the same 0.5 s TTL cache and the same JSON keys as
//! the Python reference implementation (`host`/`service`/`time`), so the console
//! and the benchmark tools observe identical documents on both backends.

use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use serde_json::Value;

use aios_cgroup::MachineSampler;

use crate::convert::json_to_py;

/// Sampling facade over [`aios_cgroup::MachineSampler`].
#[pyclass(name = "TelemetrySampler", module = "_aios_native")]
pub(crate) struct TelemetrySampler {
    sampler: Arc<Mutex<MachineSampler>>,
}

#[pymethods]
impl TelemetrySampler {
    #[new]
    #[pyo3(signature = (attempts=None))]
    fn new(attempts: Option<String>) -> PyResult<Self> {
        let path = attempts
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from);
        Ok(Self {
            sampler: Arc::new(Mutex::new(MachineSampler::new(path))),
        })
    }

    /// One `{"host": {...}, "service": {...}, "time": <f64>}` document.
    fn sample(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let sampler = Arc::clone(&self.sampler);
        let value: Value = py.detach(move || match sampler.lock() {
            Ok(guard) => guard.sample(),
            Err(poisoned) => poisoned.into_inner().sample(),
        });
        json_to_py(py, &value)
    }

    fn __repr__(&self) -> &'static str {
        "TelemetrySampler(MachineSampler)"
    }
}
