use aios_scheduler::context::advance_slice;
use pyo3::exceptions::PyOverflowError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A live Python generator cannot be serialized. Each manager owns its Python snapshot
/// dictionary and the exact iterator objects while the Rust RR loop controls advancement.
#[pyclass(
    frozen,
    name = "NativeRoundRobinContext",
    module = "_aios_native.scheduler"
)]
pub(super) struct NativeRoundRobinContext {
    snapshots: Py<PyDict>,
}

#[pymethods]
impl NativeRoundRobinContext {
    #[new]
    fn new(py: Python<'_>) -> Self {
        Self {
            snapshots: PyDict::new(py).unbind(),
        }
    }

    #[getter]
    fn snapshots(&self, py: Python<'_>) -> Py<PyDict> {
        self.snapshots.clone_ref(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature=(pid, model_name, messages, token_stream, time_limit=None, per_token_delay=0.0))]
    fn save_context<'py>(
        &self,
        py: Python<'py>,
        pid: &Bound<'py, PyAny>,
        model_name: &Bound<'py, PyAny>,
        messages: &Bound<'py, PyAny>,
        token_stream: &Bound<'py, PyAny>,
        time_limit: Option<f64>,
        per_token_delay: f64,
    ) -> PyResult<(Bound<'py, PyString>, bool)> {
        let snapshots = self.snapshots.bind(py);
        let (accumulated, iterator) = match snapshots.get_item(pid)? {
            Some(saved) => {
                let prefix = saved.call_method1("get", ("accumulated", PyList::empty(py)))?;
                let accumulated = py
                    .get_type::<PyList>()
                    .call1((prefix,))?
                    .cast_into::<PyList>()?;
                (accumulated, saved.call_method1("get", ("iterator",))?)
            }
            None => (PyList::empty(py), token_stream.try_iter()?.into_any()),
        };
        let mut stream = iterator.try_iter()?;
        let finished = advance_slice(&mut stream, time_limit, |token| {
            if per_token_delay > 0.0 {
                let duration = Duration::try_from_secs_f64(per_token_delay)
                    .map_err(|_| PyOverflowError::new_err("token delay is out of range"))?;
                py.detach(|| std::thread::sleep(duration));
            }
            accumulated.append(token)
        })?;
        let text = PyString::new(py, "")
            .call_method1("join", (&accumulated,))?
            .cast_into::<PyString>()?;
        if finished {
            snapshots.call_method1("pop", (pid, py.None()))?;
        } else {
            let state = PyDict::new(py);
            state.set_item("model_name", model_name)?;
            state.set_item("messages", messages)?;
            state.set_item("accumulated", accumulated)?;
            state.set_item("iterator", iterator)?;
            state.set_item(
                "updated_at",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64(),
            )?;
            snapshots.set_item(pid, state)?;
        }
        Ok((text, finished))
    }
}
