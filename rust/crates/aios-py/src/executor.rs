//! Native launch/cleanup bindings (`aios.os_kernel.executor.Executor`).
//!
//! `NativeExecutor` owns the Rust [`aios_worker::executor::NativeExecutor`]
//! (ok, that *is* the type); it is shared through an `Arc` so `NativeHandle`
//! objects can outlive the Python object that produced them. Every blocking
//! entry point (`launch`, `wait`, `cleanup`, `close`, `stats`) releases the GIL.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::PyDict;
use serde_json::Value;

use aios_proto::ResourceLimits;
use aios_worker::executor::{
    CleanupReport, LaunchHandle, LaunchRequest, NativeExecutor as RustExecutor,
};

use crate::convert::{json_to_py, json_u64, py_to_json};
use crate::error::{executor_error, timeout_expired, value_error};

/// Shared state behind `NativeExecutor` and every `NativeHandle` it produced.
pub(crate) struct ExecutorShared {
    executor: RustExecutor,
}

/// Parse the Python `limits` dictionary (`{"cpu_milli", "memory_bytes", "pids"}`).
fn limits_from_json(value: &Value) -> PyResult<ResourceLimits> {
    let defaults = ResourceLimits::default();
    let object = match value {
        Value::Null => return Ok(defaults),
        Value::Object(object) => object,
        _ => return Err(value_error("limits must be a dict")),
    };
    let cpu_milli = match object.get("cpu_milli") {
        None => defaults.cpu_milli,
        Some(raw) => u32::try_from(json_u64(raw, "cpu_milli")?)
            .map_err(|_| value_error("cpu_milli is out of range"))?,
    };
    let memory_bytes = match object.get("memory_bytes") {
        None => defaults.memory_bytes,
        Some(raw) => json_u64(raw, "memory_bytes")?,
    };
    let pids = match object.get("pids") {
        None => defaults.pids,
        Some(raw) => u32::try_from(json_u64(raw, "pids")?)
            .map_err(|_| value_error("pids is out of range"))?,
    };
    Ok(ResourceLimits {
        cpu_milli,
        memory_bytes,
        pids,
    })
}

/// One isolated attempt launcher (Python `Executor` native backend).
#[pyclass(name = "NativeExecutor", module = "_aios_native")]
pub(crate) struct NativeExecutor {
    shared: Arc<ExecutorShared>,
}

#[pymethods]
impl NativeExecutor {
    #[new]
    #[pyo3(signature = (cgroup_root, python, project_root, worker_binary, backend, env_path))]
    fn new(
        cgroup_root: Option<String>,
        python: String,
        project_root: String,
        worker_binary: String,
        backend: String,
        env_path: String,
    ) -> PyResult<Self> {
        let config = aios_worker::executor::ExecutorConfig {
            cgroup_root: cgroup_root.map(PathBuf::from),
            python: PathBuf::from(python),
            project_root: PathBuf::from(project_root),
            worker_binary: PathBuf::from(worker_binary),
            backend,
            env_path,
            python_pycache_prefix: None,
        };
        let executor = RustExecutor::new(config).map_err(executor_error)?;
        Ok(Self {
            shared: Arc::new(ExecutorShared { executor }),
        })
    }

    /// The delegated cgroup root, or `None` when no kernel hierarchy is used.
    #[getter]
    fn root(&self) -> Option<String> {
        self.shared
            .executor
            .root()
            .map(|path| path.to_string_lossy().into_owned())
    }

    /// The isolation mode actually enforced for new attempts.
    #[getter]
    fn enforcement(&self) -> &'static str {
        self.shared.executor.mode().enforcement()
    }

    /// Create the first-level group and apply the aggregate admission quota.
    fn ensure_agent(
        &self,
        py: Python<'_>,
        agent: &str,
        cpu_milli: u32,
        memory_bytes: u64,
        pids: u32,
    ) -> PyResult<PathBuf> {
        let limits = ResourceLimits {
            cpu_milli,
            memory_bytes,
            pids,
        };
        let manager = self.shared.executor.cgroup_manager();
        py.detach(move || manager.ensure_agent(agent, limits))
            .map_err(|error| crate::error::runtime_error(error.to_string()))
    }

    /// Start one isolated attempt and return its handle.
    fn launch(
        &self,
        py: Python<'_>,
        payload: &Bound<'_, PyDict>,
        directory: &str,
        limits: &Bound<'_, PyDict>,
    ) -> PyResult<NativeHandle> {
        let payload_value = py_to_json(payload.as_any())?;
        let limits_value = py_to_json(limits.as_any())?;
        let request = LaunchRequest::from_payload(&payload_value, PathBuf::from(directory))
            .map_err(executor_error)?;
        let resource_limits = limits_from_json(&limits_value)?;
        resource_limits
            .validate()
            .map_err(|error| value_error(error.to_string()))?;
        let shared = Arc::clone(&self.shared);
        let handle = py
            .detach(move || shared.executor.launch(request, resource_limits))
            .map_err(executor_error)?;
        Ok(NativeHandle {
            shared: Arc::clone(&self.shared),
            handle,
        })
    }

    /// Reclaim one attempt: `(exit_code, log_tail, usage)` (idempotent).
    fn cleanup(
        &self,
        py: Python<'_>,
        handle: PyRef<'_, NativeHandle>,
    ) -> PyResult<(i32, String, Py<PyAny>)> {
        let shared = Arc::clone(&handle.shared);
        let target = Arc::clone(&handle.handle);
        drop(handle);
        let report: CleanupReport = py
            .detach(move || shared.executor.cleanup(&target))
            .map_err(executor_error)?;
        let usage = serde_json::to_value(&report.usage)
            .map_err(|error| crate::error::runtime_error(error.to_string()))?;
        let usage = json_to_py(py, &usage)?;
        Ok((report.exit_code, report.log_tail, usage))
    }

    /// Best-effort kill of the attempt tree (never raises).
    fn signal(&self, py: Python<'_>, handle: PyRef<'_, NativeHandle>) {
        let shared = Arc::clone(&handle.shared);
        let target = Arc::clone(&handle.handle);
        drop(handle);
        py.detach(move || shared.executor.kill(&target));
    }

    /// Release every agent group; the executor object stays alive.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let shared = Arc::clone(&self.shared);
        py.detach(move || shared.executor.close())
            .map_err(executor_error)
    }

    /// Launch statistics (`backend`, `launches`, `launch_seconds`, ...).
    fn stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let shared = Arc::clone(&self.shared);
        let value: Value = py.detach(move || shared.executor.stats());
        json_to_py(py, &value)
    }

    fn __repr__(&self) -> String {
        format!(
            "NativeExecutor(root={:?}, enforcement={})",
            self.root(),
            self.enforcement()
        )
    }
}

/// Handle for one launched attempt (`subprocess.Popen`-compatible subset).
#[pyclass(name = "NativeHandle", module = "_aios_native")]
pub(crate) struct NativeHandle {
    shared: Arc<ExecutorShared>,
    handle: Arc<LaunchHandle>,
}

#[pymethods]
impl NativeHandle {
    #[getter]
    fn pid(&self) -> u32 {
        self.handle.pid
    }

    /// Real attempt group path / synthetic marker recorded on the receipt.
    #[getter]
    fn group_label(&self) -> String {
        self.handle.group_label.clone()
    }

    /// `cgroup_v2` / `job_object` / `process_group` / `admission_only`.
    #[getter]
    fn enforcement(&self) -> String {
        self.handle.enforcement.to_owned()
    }

    /// Whether the launch deadline fired.
    #[getter]
    fn expired(&self) -> bool {
        self.shared.executor.expired(&self.handle)
    }

    /// The attempt identity (`uuid4().hex`).
    #[getter]
    fn id(&self) -> String {
        self.handle.id.clone()
    }

    /// Non-blocking exit status check.
    fn poll(&self) -> Option<i32> {
        self.shared.executor.poll(&self.handle)
    }

    /// Block until the attempt exits, raising `TimeoutExpired` after `timeout`.
    #[pyo3(signature = (timeout=None))]
    fn wait(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<i32> {
        let shared = Arc::clone(&self.shared);
        let target = Arc::clone(&self.handle);
        match timeout {
            None => py
                .detach(move || shared.executor.wait_forever(&target))
                .map_err(executor_error),
            Some(seconds) => {
                if !seconds.is_finite() || seconds < 0.0 {
                    return Err(value_error("timeout must be a finite, non-negative number"));
                }
                let duration = Duration::from_secs_f64(seconds);
                py.detach(move || shared.executor.wait(&target, duration))
                    .map_err(|error| match &error {
                        aios_worker::executor::ExecutorError::WaitTimeout => timeout_expired(
                            format!("worker process did not exit within {seconds} seconds"),
                        ),
                        _ => executor_error(error),
                    })
            }
        }
    }

    /// Best-effort kill of the whole attempt tree (idempotent, never raises).
    fn kill(&self, py: Python<'_>) {
        let shared = Arc::clone(&self.shared);
        let target = Arc::clone(&self.handle);
        py.detach(move || shared.executor.kill(&target));
    }

    /// Reclaim this attempt (same as `NativeExecutor.cleanup(handle)`).
    fn cleanup(&self, py: Python<'_>) -> PyResult<(i32, String, Py<PyAny>)> {
        let shared = Arc::clone(&self.shared);
        let target = Arc::clone(&self.handle);
        let report: CleanupReport = py
            .detach(move || shared.executor.cleanup(&target))
            .map_err(executor_error)?;
        let usage = serde_json::to_value(&report.usage)
            .map_err(|error| crate::error::runtime_error(error.to_string()))?;
        let usage = json_to_py(py, &usage)?;
        Ok((report.exit_code, report.log_tail, usage))
    }

    fn __repr__(&self) -> String {
        format!(
            "NativeHandle(pid={}, id={}, enforcement={})",
            self.handle.pid, self.handle.id, self.handle.enforcement
        )
    }
}
