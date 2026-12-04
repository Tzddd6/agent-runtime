use aios_web::{Backend, EventSink, Mode, Reply, Server};
use pyo3::{
    exceptions::{PyOSError, PyTypeError, PyValueError},
    prelude::*,
    types::PyBytes,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

const JSON: &str = "application/json; charset=utf-8";

fn unavailable() -> Reply {
    Reply::json(500, json!({"error": "请求未完成，未自动重试"}))
}

struct PythonBackend {
    dispatcher: Py<PyAny>,
}

impl Backend for PythonBackend {
    fn dispatch(&self, method: &str, target: &str, body: Value) -> Reply {
        Python::attach(|py| {
            let response = self
                .dispatcher
                .bind(py)
                .call_method1("dispatch", (method, target, body.to_string()));
            let Ok((status, media, raw, download_name)) = response
                .and_then(|result| result.extract::<(u16, String, Py<PyBytes>, Option<String>)>())
            else {
                return unavailable();
            };
            let media = match media.as_str() {
                JSON => JSON,
                "application/zip" => "application/zip",
                _ => return unavailable(),
            };
            let mut reply = Reply::bytes(status, media, raw.bind(py).as_bytes().to_vec());
            reply.download_name = download_name;
            reply
        })
    }

    fn stream(&self, body: Value, emit: EventSink) -> Result<Value, ()> {
        Python::attach(|py| {
            let observer = Py::new(py, PythonObserver(emit)).map_err(|_| ())?;
            let result = self
                .dispatcher
                .bind(py)
                .call_method1("stream", (body.to_string(), observer))
                .and_then(|value| value.extract::<String>())
                .map_err(|_| ())?;
            serde_json::from_str(&result).map_err(|_| ())
        })
    }
}

#[pyclass]
struct PythonObserver(EventSink);

#[pymethods]
impl PythonObserver {
    fn __call__(&self, py: Python<'_>, event_json: &str) -> PyResult<()> {
        let event = serde_json::from_str(event_json)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        py.detach(|| (self.0)("delta", event));
        Ok(())
    }
}

#[pyclass]
pub struct AxumServerHandle(Server);

#[pymethods]
impl AxumServerHandle {
    #[new]
    fn new(
        py: Python<'_>,
        port: u16,
        mode: &str,
        csrf: String,
        dispatcher: Py<PyAny>,
    ) -> PyResult<Self> {
        let mode = match mode {
            "console" => Mode::Console,
            "rpc" => Mode::Rpc,
            _ => return Err(PyValueError::new_err("Unknown web server mode")),
        };
        let bound = dispatcher.bind(py);
        if !bound.getattr("dispatch")?.is_callable() || !bound.getattr("stream")?.is_callable() {
            return Err(PyTypeError::new_err("Invalid Web dispatcher"));
        }
        py.detach(|| Server::start(port, mode, csrf, Arc::new(PythonBackend { dispatcher })))
            .map(Self)
            .map_err(|error| PyOSError::new_err(error.to_string()))
    }

    #[getter]
    fn server_port(&self) -> u16 {
        self.0.port()
    }

    fn serve_forever(&self, py: Python<'_>) -> PyResult<()> {
        self.wait_for_server(py)
    }

    fn shutdown(&self, py: Python<'_>) {
        py.detach(|| {
            self.0.shutdown();
            self.0.wait();
        });
    }

    fn server_close(&self, py: Python<'_>) {
        self.shutdown(py);
    }

    fn __enter__(this: PyRef<'_, Self>) -> PyRef<'_, Self> {
        this
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exception_type: &Bound<'_, PyAny>,
        _exception: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) {
        self.server_close(py);
    }
}

impl AxumServerHandle {
    fn wait_for_server(&self, py: Python<'_>) -> PyResult<()> {
        while !py.detach(|| self.0.wait_timeout(Duration::from_millis(100))) {
            py.check_signals()?;
        }
        Ok(())
    }
}
