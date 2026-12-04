//! Resident worker supervisor bindings
//! (`aios.os_kernel.worker_supervisor.WorkerSupervisor`).
//!
//! The Rust supervisor owns one long-lived `aios-worker` process per agent,
//! one independent heartbeat task per worker and the bounded restart counter;
//! the Python facade keeps its historical attribute surface and swaps only the
//! blocking calls. `test_architecture_gaps_closed.py` pokes at
//! `worker.proc.kill()` / `.proc.wait(timeout=3)` and then expects
//! `check_health` to observe a restart, so `NativeProcHandle` exposes exactly
//! the `subprocess.Popen` subset the test uses.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use pyo3::prelude::*;
use serde_json::Value;

use aios_worker::supervisor::{
    ResidentWorker, SupervisorConfig, WorkerSupervisor as RustSupervisor,
};

use crate::convert::{json_to_py, py_to_json};
use crate::error::{runtime_error, timeout_expired, value_error};

/// Validated `Duration` from a Python float of seconds.
fn duration_from_secs(seconds: f64, what: &str) -> PyResult<Duration> {
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(value_error(format!(
            "{what} must be a finite, non-negative number"
        )));
    }
    Ok(Duration::from_secs_f64(seconds))
}

/// Everything needed to lazily build the Rust supervisor.
struct SupervisorSettings {
    work_dir: PathBuf,
    heartbeat_interval: Duration,
    max_restarts: u32,
    worker_binary: PathBuf,
    backend: String,
}

impl SupervisorSettings {
    fn config(&self) -> SupervisorConfig {
        SupervisorConfig {
            work_dir: self.work_dir.clone(),
            heartbeat_interval: self.heartbeat_interval,
            max_restarts: self.max_restarts,
            worker_binary: self.worker_binary.clone(),
            backend: self.backend.clone(),
        }
    }
}

/// Native resident worker supervisor.
///
/// Construction never fails (the Python facade creates it from
/// `native.worker_binary()` which may legitimately be empty when the binary has
/// not been built yet); the first `ensure_worker` reports the missing binary.
#[pyclass(name = "WorkerSupervisor", module = "_aios_native")]
pub(crate) struct WorkerSupervisor {
    settings: SupervisorSettings,
    inner: Arc<RwLock<Option<RustSupervisor>>>,
}

impl WorkerSupervisor {
    /// Build the Rust supervisor on first use (concurrent-safe, two-phase lock).
    fn ensure_started(&self) -> PyResult<()> {
        {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.is_some() {
                return Ok(());
            }
        }
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.is_none() {
            let supervisor = RustSupervisor::new(self.settings.config())
                .map_err(|error| runtime_error(error.to_string()))?;
            *guard = Some(supervisor);
        }
        Ok(())
    }

    /// Run `work` against the started supervisor with the GIL released.
    fn with_supervisor<T, F>(&self, py: Python<'_>, work: F) -> PyResult<T>
    where
        F: FnOnce(&RustSupervisor) -> Result<T, String> + Send,
        T: Send,
    {
        self.ensure_started()?;
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            let guard = inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match guard.as_ref() {
                Some(supervisor) => work(supervisor),
                None => Err("native worker supervisor is not initialised".to_owned()),
            }
        })
        .map_err(runtime_error)
    }
}

#[pymethods]
impl WorkerSupervisor {
    #[new]
    #[pyo3(signature = (work_dir, heartbeat_interval=2.0, max_restarts=3, worker_binary=None, backend=None))]
    fn new(
        work_dir: String,
        heartbeat_interval: f64,
        max_restarts: u32,
        worker_binary: Option<String>,
        backend: Option<String>,
    ) -> PyResult<Self> {
        let worker_binary = worker_binary.unwrap_or_default();
        let backend = backend.unwrap_or_else(|| "rust".to_owned());
        let explicit = worker_binary.trim();
        let binary = if explicit.is_empty() {
            crate::resolve_worker_binary(None)
                .unwrap_or_else(|| crate::worker_binary_name().to_owned())
        } else {
            explicit.to_owned()
        };
        let heartbeat_interval = if heartbeat_interval.is_finite() && heartbeat_interval > 0.0 {
            Duration::from_secs_f64(heartbeat_interval)
        } else {
            Duration::from_secs_f64(2.0)
        };
        Ok(Self {
            settings: SupervisorSettings {
                work_dir: PathBuf::from(work_dir),
                heartbeat_interval,
                max_restarts,
                worker_binary: PathBuf::from(binary),
                backend,
            },
            inner: Arc::new(RwLock::new(None)),
        })
    }

    /// The directory holding worker sockets/state.
    #[getter]
    fn work_dir(&self) -> String {
        self.settings.work_dir.to_string_lossy().into_owned()
    }

    /// Heartbeat interval in seconds.
    #[getter]
    fn heartbeat_interval(&self) -> f64 {
        self.settings.heartbeat_interval.as_secs_f64()
    }

    /// Start (or reuse) the resident worker for `agent`.
    fn ensure_worker(&self, py: Python<'_>, agent: &str) -> PyResult<ResidentWorkerFacade> {
        let agent = agent.to_owned();
        let worker = self.with_supervisor(py, move |supervisor| {
            supervisor
                .ensure_worker(&agent)
                .map_err(|error| error.to_string())
        })?;
        Ok(ResidentWorkerFacade { inner: worker })
    }

    /// Execute one operation on the agent's resident worker.
    fn execute(
        &self,
        py: Python<'_>,
        agent: &str,
        operation: &str,
        params: &Bound<'_, PyAny>,
        timeout: f64,
    ) -> PyResult<Py<PyAny>> {
        let agent = agent.to_owned();
        let operation = operation.to_owned();
        let params = py_to_json(params)?;
        let duration = duration_from_secs(timeout, "timeout")?;
        let result = self.with_supervisor(py, move |supervisor| {
            supervisor
                .execute(&agent, &operation, &params, duration)
                .map_err(|error| error.to_string())
        })?;
        json_to_py(py, &result)
    }

    /// Liveness probe; restarts a crashed worker and reports `restarted`.
    fn check_health(&self, py: Python<'_>, agent: &str) -> PyResult<Py<PyAny>> {
        let agent = agent.to_owned();
        let value = self.with_supervisor(py, move |supervisor| {
            let response = supervisor
                .check_health(&agent)
                .map_err(|error| error.to_string())?;
            serde_json::to_value(response).map_err(|error| error.to_string())
        })?;
        json_to_py(py, &value)
    }

    /// `{agent: {agent, pid, transport, state, heartbeats, restarts, ...}}`.
    fn snapshot(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let inner = Arc::clone(&self.inner);
        let value: Value = py.detach(move || {
            let guard = inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            match guard.as_ref() {
                Some(supervisor) => supervisor.snapshot(),
                None => Value::Object(serde_json::Map::new()),
            }
        });
        json_to_py(py, &value)
    }

    /// Stop every heartbeat task and every resident worker (idempotent).
    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            let mut guard = inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(mut supervisor) = guard.take() {
                supervisor.shutdown();
            }
        });
        Ok(())
    }

    fn __repr__(&self) -> String {
        format!(
            "WorkerSupervisor(work_dir={:?}, heartbeat_interval={})",
            self.settings.work_dir,
            self.settings.heartbeat_interval.as_secs_f64()
        )
    }
}

/// Python view of one resident worker handle.
#[pyclass(name = "ResidentWorkerFacade", module = "_aios_native")]
pub(crate) struct ResidentWorkerFacade {
    inner: Arc<ResidentWorker>,
}

#[pymethods]
impl ResidentWorkerFacade {
    #[getter]
    fn agent_name(&self) -> String {
        self.inner.agent_name().to_owned()
    }

    #[getter]
    fn transport(&self) -> String {
        self.inner.transport().to_owned()
    }

    #[getter]
    fn state(&self) -> String {
        self.inner.state()
    }

    #[getter]
    fn pid(&self) -> Option<u32> {
        self.inner.pid()
    }

    /// `subprocess.Popen`-compatible view of the worker process.
    #[getter]
    fn proc(&self) -> NativeProcHandle {
        NativeProcHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    fn execute(
        &self,
        py: Python<'_>,
        operation: &str,
        params: &Bound<'_, PyAny>,
        timeout: f64,
    ) -> PyResult<Py<PyAny>> {
        let params = py_to_json(params)?;
        let operation = operation.to_owned();
        let duration = duration_from_secs(timeout, "timeout")?;
        let inner = Arc::clone(&self.inner);
        let result = py
            .detach(move || inner.execute(&operation, &params, duration))
            .map_err(|error| runtime_error(error.to_string()))?;
        json_to_py(py, &result)
    }

    fn ping(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let inner = Arc::clone(&self.inner);
        let value = py
            .detach(move || {
                let response = inner.ping().map_err(|error| error.to_string())?;
                serde_json::to_value(response).map_err(|error| error.to_string())
            })
            .map_err(runtime_error)?;
        json_to_py(py, &value)
    }

    fn info(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let inner = Arc::clone(&self.inner);
        let value: Value = py.detach(move || inner.info());
        json_to_py(py, &value)
    }

    fn stop(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.stop());
    }

    fn __repr__(&self) -> String {
        format!(
            "ResidentWorkerFacade(agent={:?}, state={:?}, pid={:?})",
            self.inner.agent_name(),
            self.inner.state(),
            self.inner.pid()
        )
    }
}

/// `subprocess.Popen` subset over one resident worker process.
#[pyclass(name = "NativeProcHandle", module = "_aios_native")]
pub(crate) struct NativeProcHandle {
    inner: Arc<ResidentWorker>,
}

#[pymethods]
impl NativeProcHandle {
    #[getter]
    fn pid(&self) -> Option<u32> {
        self.inner.pid()
    }

    /// Best-effort, idempotent terminate (never raises).
    fn kill(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.kill());
    }

    /// Non-blocking exit status (repeat calls return the same code).
    fn poll(&self) -> Option<i32> {
        self.inner.poll()
    }

    /// Wait for exit; raises `TimeoutExpired` when `timeout` elapses first.
    #[pyo3(signature = (timeout=None))]
    fn wait(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<i32> {
        let inner = Arc::clone(&self.inner);
        match timeout {
            None => py
                .detach(move || inner.wait(None))
                .ok_or_else(|| runtime_error("worker process did not exit")),
            Some(seconds) => {
                let duration = duration_from_secs(seconds, "timeout")?;
                py.detach(move || inner.wait(Some(duration)))
                    .ok_or_else(|| {
                        timeout_expired(format!(
                            "worker process did not exit within {seconds} seconds"
                        ))
                    })
            }
        }
    }

    fn __repr__(&self) -> String {
        format!("NativeProcHandle(pid={:?})", self.inner.pid())
    }
}
