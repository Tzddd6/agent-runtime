use aios_model_service::client::{ClientError, ClientOptions, ServiceClient};
use pyo3::exceptions::{PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// PyO3 binding for the multiplexed `aios-model-service` IPC client.
#[pyclass]
pub struct ModelServiceClient {
    inner: Arc<ServiceClient>,
}

#[pymethods]
impl ModelServiceClient {
    #[new]
    fn new(py: Python<'_>, binary: PathBuf) -> PyResult<Self> {
        let client = py
            .detach(|| ServiceClient::spawn(&binary, ClientOptions::default()))
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
        Ok(Self {
            inner: Arc::new(client),
        })
    }

    #[getter]
    fn pid(&self) -> u32 {
        self.inner.pid()
    }

    fn hello(&self) -> PyResult<String> {
        serde_json::to_string(self.inner.hello())
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }

    #[pyo3(signature = (op, value_json="null", on_delta=None, timeout_s=120.0))]
    fn request(
        &self,
        py: Python<'_>,
        op: &str,
        value_json: &str,
        on_delta: Option<Py<PyAny>>,
        timeout_s: f64,
    ) -> PyResult<String> {
        let value: Value = py
            .detach(|| serde_json::from_str(value_json))
            .map_err(|_| PyValueError::new_err("Invalid JSON payload"))?;
        self.dispatch(py, op, value, on_delta, timeout_s)
    }

    fn save_profile(&self, py: Python<'_>, profile: &Bound<'_, PyDict>) -> PyResult<String> {
        let invalid = || PyValueError::new_err("模型服务未确认操作，未自动重试");
        let allowed = ["id", "label", "provider", "model", "key", "base_url"];
        let mut fields = Vec::with_capacity(allowed.len());
        for (name, value) in profile {
            let name = name.cast::<PyString>().map_err(|_| invalid())?.to_str()?;
            let field = allowed
                .iter()
                .copied()
                .find(|field| *field == name)
                .ok_or_else(invalid)?;
            let text = value.cast_into::<PyString>().map_err(|_| invalid())?;
            fields.push((field, text));
        }
        let texts = fields
            .iter()
            .map(|(field, text)| text.to_str().map(|value| (*field, value)))
            .collect::<PyResult<Vec<_>>>()?;
        let payload = Value::Object(
            texts
                .into_iter()
                .map(|(name, value)| (name.to_owned(), Value::String(value.to_owned())))
                .collect(),
        );
        self.dispatch(py, "save", payload, None, 120.0)
    }

    fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }

    fn close(&self, py: Python<'_>) {
        py.detach(|| {
            let _ = self.inner.close(Duration::from_secs(3));
        });
    }

    fn kill(&self, py: Python<'_>) {
        py.detach(|| {
            let _ = self.inner.kill();
        });
    }
}

impl ModelServiceClient {
    fn dispatch(
        &self,
        py: Python<'_>,
        op: &str,
        value: Value,
        on_delta: Option<Py<PyAny>>,
        timeout_s: f64,
    ) -> PyResult<String> {
        let timeout = Duration::from_secs_f64(if timeout_s.is_finite() {
            timeout_s.clamp(0.001, 86_400.0)
        } else {
            120.0
        });

        let result = py.detach(|| {
            let mut on_delta_cb = |delta: &str| {
                if let Some(ref cb) = on_delta {
                    Python::attach(|py| {
                        let _ = cb.call1(py, (delta,));
                    });
                }
            };
            self.inner.request(op, value, &mut on_delta_cb, timeout)
        });

        let result_val = result.map_err(|err| match err {
            ClientError::Remote { .. } => PyValueError::new_err("模型服务未确认操作，未自动重试"),
            ClientError::Timeout => {
                PyTimeoutError::new_err("Model service deadline exceeded; request was not replayed")
            }
            ClientError::Closed => PyRuntimeError::new_err("Model service closed"),
            ClientError::Unavailable(_) | ClientError::Protocol(_) => {
                PyRuntimeError::new_err("Model service unavailable")
            }
        })?;

        py.detach(|| serde_json::to_string(&result_val))
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))
    }
}
