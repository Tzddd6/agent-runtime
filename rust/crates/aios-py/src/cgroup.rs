//! cgroup v2 / Job Object bindings.
//!
//! * the two `classic_*` module functions are the byte-compatible control-file
//!   writers used by `aios.os_kernel.cgroup_v2.CgroupV2Manager` (they work on
//!   any platform so the R6.2.1 fixture tests keep describing real file
//!   formatting),
//! * the `CgroupManager` class is the strict two-level attempt hierarchy used
//!   on Linux. Requiring an explicit root on a platform that cannot enforce it
//!   fails closed (`RuntimeError`) instead of silently degrading.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::prelude::*;
use pyo3::types::PyDict;
use serde_json::{json, Value};

use aios_cgroup::CgroupManager as RustCgroupManager;

use crate::convert::{dict_str, json_to_py};
use crate::error::runtime_error;

/// Build the `admission_only` result document (`enabled == false`).
fn admission_only_value(
    agent: &str,
    syscall_id: u64,
    cpu_milli: u32,
    memory_bytes: u64,
    pids_max: u32,
) -> Value {
    json!({
        "mode": "admission_only",
        "agent": agent,
        "syscall_id": syscall_id,
        "limits": {
            "cpu_milli": cpu_milli,
            "memory_bytes": memory_bytes,
            "pids_max": pids_max,
        },
    })
}

/// Python-compatible control-file writer for one `agent_*/syscall_*` slice.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
pub(crate) fn classic_create_syscall_slice(
    py: Python<'_>,
    root: &str,
    enabled: bool,
    agent: &str,
    syscall_id: u64,
    cpu_milli: u32,
    memory_bytes: u64,
    pids_max: u32,
) -> PyResult<Py<PyAny>> {
    let root = PathBuf::from(root);
    let agent = agent.to_owned();
    let value = py.detach(move || {
        aios_cgroup::classic_create_syscall_slice(
            &root,
            enabled,
            &agent,
            syscall_id,
            cpu_milli,
            memory_bytes,
            pids_max,
        )
    });
    json_to_py(py, &value)
}

/// Remove one slice previously created by
/// [`classic_create_syscall_slice`] (idempotent, never raises).
#[pyfunction]
pub(crate) fn classic_destroy_syscall_slice(py: Python<'_>, path: &str) {
    let path = PathBuf::from(path);
    py.detach(move || aios_cgroup::classic_destroy_syscall_slice(&path));
}

/// Strict cgroup v2 (Linux) / Job Object (Windows) attempt manager.
#[pyclass(name = "CgroupManager", module = "_aios_native")]
pub(crate) struct CgroupManager {
    manager: RustCgroupManager,
    root: Option<PathBuf>,
    enabled: AtomicBool,
}

#[pymethods]
impl CgroupManager {
    #[new]
    #[pyo3(signature = (root=None, strict=false))]
    fn new(root: Option<String>, strict: bool) -> PyResult<Self> {
        if !cfg!(target_os = "linux") && root.is_some() {
            // Fail closed: an explicit delegated cgroup root can only be
            // honoured by a Linux kernel with a real cgroup v2 hierarchy.
            return Err(runtime_error(format!(
                "严格模式需要 /sys/fs/cgroup 下的 Linux 委派子树（当前平台 {}）",
                std::env::consts::OS
            )));
        }
        let path = root.map(PathBuf::from);
        let manager = RustCgroupManager::new(path.clone(), strict)
            .map_err(|error| runtime_error(error.to_string()))?;
        let enabled = manager.mode().is_kernel_enforced();
        Ok(Self {
            manager,
            root: path,
            enabled: AtomicBool::new(enabled),
        })
    }

    /// Whether kernel enforcement is currently active (writable so the facade
    /// can flip it exactly like the reference implementation does).
    #[getter]
    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }

    #[setter]
    fn set_enabled(&self, value: bool) {
        self.enabled.store(value, Ordering::SeqCst);
    }

    /// Whether this extension was built for Linux (compile-target based; the
    /// Python facade keeps its own `platform.system()` view for the fixtures).
    #[getter]
    fn is_linux(&self) -> bool {
        cfg!(target_os = "linux")
    }

    /// The delegated cgroup root, exactly as supplied by the caller.
    #[getter]
    fn cgroup_root(&self) -> Option<String> {
        self.root
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned())
    }

    /// The isolation mode this manager really provides.
    #[getter]
    fn mode(&self) -> &'static str {
        self.manager.mode().enforcement()
    }

    #[pyo3(signature = (agent, syscall_id, cpu_milli=1000, memory_bytes=268435456, pids_max=32))]
    fn create_syscall_slice(
        &self,
        py: Python<'_>,
        agent: &str,
        syscall_id: u64,
        cpu_milli: u32,
        memory_bytes: u64,
        pids_max: u32,
    ) -> PyResult<Py<PyAny>> {
        let enabled = self.enabled.load(Ordering::SeqCst);
        let value = match (enabled, self.root.clone()) {
            (true, Some(root)) => {
                let agent = agent.to_owned();
                py.detach(move || {
                    aios_cgroup::classic_create_syscall_slice(
                        &root,
                        true,
                        &agent,
                        syscall_id,
                        cpu_milli,
                        memory_bytes,
                        pids_max,
                    )
                })
            }
            _ => admission_only_value(agent, syscall_id, cpu_milli, memory_bytes, pids_max),
        };
        json_to_py(py, &value)
    }

    /// Destroy a slice described by a `create_syscall_slice` result document.
    fn destroy_syscall_slice(
        &self,
        py: Python<'_>,
        slice_info: &Bound<'_, PyDict>,
    ) -> PyResult<()> {
        let mode = dict_str(slice_info, "mode")?.unwrap_or_default();
        if mode != "cgroup_v2_enforced" {
            return Ok(());
        }
        let Some(path) = dict_str(slice_info, "path")? else {
            return Ok(());
        };
        let path = PathBuf::from(path);
        if !path.exists() {
            return Ok(());
        }
        py.detach(move || aios_cgroup::classic_destroy_syscall_slice(&path));
        Ok(())
    }

    /// Close the manager: Linux requires an empty delegated subtree.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.manager.close())
            .map_err(|error| runtime_error(error.to_string()))
    }

    fn __repr__(&self) -> String {
        format!(
            "CgroupManager(root={:?}, mode={}, enabled={})",
            self.cgroup_root(),
            self.mode(),
            if self.enabled() { "True" } else { "False" }
        )
    }
}
