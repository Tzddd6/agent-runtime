#![deny(unsafe_code)]
// Dependencies include pyo3, flume, tokio. See THIRD_PARTY_NOTICES.md.
mod cgroup;
mod context_store;
mod convert;
mod documents;
mod engineering;
mod error;
mod executor;
mod ipc;
mod memory;
mod model_service;
mod records;
mod scheduler;
mod supervisor;
mod telemetry;
mod web;
mod workflow;

use std::path::PathBuf;

use pyo3::prelude::*;
use pyo3::types::PyDict;

/// Native module version published as `_aios_native.__version__`.
pub(crate) const VERSION: &str = "0.3.0";

/// Share the SDK's I/O executor across the process's scheduler and workflow
/// facades. Retained Python objects must not keep separate thread pools alive.
fn sdk_runtime() -> std::io::Result<tokio::runtime::Handle> {
    static RUNTIME: parking_lot::Mutex<Option<tokio::runtime::Runtime>> =
        parking_lot::Mutex::new(None);
    let mut runtime = RUNTIME.lock();
    if let Some(runtime) = runtime.as_ref() {
        return Ok(runtime.handle().clone());
    }
    let threads = std::thread::available_parallelism().map_or(1, |cpus| cpus.get().min(4));
    let created = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name("aios-sdk")
        .enable_all()
        .build()?;
    let handle = created.handle().clone();
    *runtime = Some(created);
    Ok(handle)
}

pyo3::create_exception!(
    _aios_native,
    TimeoutExpired,
    pyo3::exceptions::PyTimeoutError,
    "Raised when a native process or worker wait deadline expires."
);

/// File name of the native worker binary on the current target.
pub(crate) const fn worker_binary_name() -> &'static str {
    if cfg!(windows) {
        "aios-worker.exe"
    } else {
        "aios-worker"
    }
}

/// Resolve the native `aios-worker` binary path.
///
/// Resolution order (mirrors `aios/os_kernel/native.py::worker_binary`):
/// 1. the `AIOS_WORKER_BIN` environment override,
/// 2. the cargo target directory (`CARGO_TARGET_DIR`, then the workspace
///    `target/` derived from the compiled-in manifest path) `release` then
///    `debug`,
/// 3. the installed environment (`sys.prefix/Scripts`, `sys.prefix/bin`, next
///    to `sys.executable`).
pub(crate) fn resolve_worker_binary(py: Option<Python<'_>>) -> Option<String> {
    if let Some(explicit) = std::env::var_os("AIOS_WORKER_BIN") {
        let text = explicit.to_string_lossy().trim().to_owned();
        if !text.is_empty() {
            return Some(text);
        }
    }

    let name = worker_binary_name();
    let mut roots: Vec<PathBuf> = Vec::new();
    if let Some(target_dir) = std::env::var_os("CARGO_TARGET_DIR") {
        if !target_dir.is_empty() {
            roots.push(PathBuf::from(target_dir));
        }
    }
    if let Some(manifest) = option_env!("CARGO_MANIFEST_DIR") {
        let manifest = PathBuf::from(manifest);
        if let Some(rust_dir) = manifest.parent().and_then(|crates| crates.parent()) {
            roots.push(rust_dir.join("target"));
        }
    }
    for root in &roots {
        for profile in ["release", "debug"] {
            let candidate = root.join(profile).join(name);
            if candidate.is_file() {
                return Some(candidate.to_string_lossy().into_owned());
            }
        }
    }

    if let Some(py) = py {
        if let Ok(sys) = py.import("sys") {
            let mut candidates: Vec<PathBuf> = Vec::new();
            if let Ok(prefix) = sys
                .getattr("prefix")
                .and_then(|value| value.extract::<String>())
            {
                let prefix = PathBuf::from(prefix);
                candidates.push(prefix.join("Scripts").join(name));
                candidates.push(prefix.join("bin").join(name));
            }
            if let Ok(executable) = sys
                .getattr("executable")
                .and_then(|value| value.extract::<String>())
            {
                if let Some(directory) = PathBuf::from(executable).parent() {
                    candidates.push(directory.join(name));
                }
            }
            for candidate in candidates {
                if candidate.is_file() {
                    return Some(candidate.to_string_lossy().into_owned());
                }
            }
        }
    }
    None
}

/// Build the `build_info()` dictionary: crate version, platform and the
/// isolation capabilities compiled into this extension.
pub(crate) fn build_info(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("version", VERSION)?;
    dict.set_item("crate_version", env!("CARGO_PKG_VERSION"))?;
    dict.set_item("module", "_aios_native")?;
    dict.set_item("platform", std::env::consts::OS)?;
    dict.set_item("arch", std::env::consts::ARCH)?;
    dict.set_item(
        "build_profile",
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
    )?;
    dict.set_item("is_linux", cfg!(target_os = "linux"))?;
    dict.set_item("cgroup_v2", cfg!(target_os = "linux"))?;
    dict.set_item("job_object", cfg!(windows))?;
    dict.set_item(
        "process_group",
        !cfg!(target_os = "linux") && !cfg!(windows),
    )?;
    dict.set_item("isolation", isolation_hint())?;
    dict.set_item("worker_binary", resolve_worker_binary(Some(py)))?;
    Ok(dict.into_any().unbind())
}

/// The strongest isolation the current target can enforce.
pub(crate) const fn isolation_hint() -> &'static str {
    if cfg!(target_os = "linux") {
        "cgroup_v2"
    } else if cfg!(windows) {
        "job_object"
    } else {
        "process_group"
    }
}

#[allow(unsafe_code)]
#[pyo3::pymodule]
mod _aios_native {
    use pyo3::prelude::*;

    #[pymodule_export]
    use super::{
        context_store::NativeContextStore, model_service::ModelServiceClient, web::AxumServerHandle,
    };

    #[pymodule_export]
    use super::cgroup::{
        classic_create_syscall_slice, classic_destroy_syscall_slice, CgroupManager,
    };
    #[pymodule_export]
    use super::executor::{NativeExecutor, NativeHandle};
    #[pymodule_export]
    use super::supervisor::{NativeProcHandle, ResidentWorkerFacade, WorkerSupervisor};
    #[pymodule_export]
    use super::telemetry::TelemetrySampler;

    #[pymodule_export]
    #[allow(non_upper_case_globals)]
    const __version__: &str = super::VERSION;

    #[pymodule_init]
    fn initialise(module: &Bound<'_, PyModule>) -> PyResult<()> {
        module.add(
            "TimeoutExpired",
            module.py().get_type::<super::TimeoutExpired>(),
        )?;
        module.add("NATIVE_API_VERSION", 1)?;
        #[cfg(target_os = "linux")]
        super::context_store::register_shared(module)?;
        super::records::register(module)?;
        super::documents::register(module)?;
        super::engineering::register(module)?;
        super::memory::register(module)?;
        super::ipc::register(module)?;
        let m = module;
        let py = m.py();
        let sys_modules = py.import("sys")?.getattr("modules")?;

        let scheduler_mod = PyModule::new(py, "scheduler")?;
        super::scheduler::register(&scheduler_mod)?;
        m.add_submodule(&scheduler_mod)?;
        sys_modules.set_item("_aios_native.scheduler", &scheduler_mod)?;

        let workflow_mod = PyModule::new(py, "workflow")?;
        super::workflow::register(&workflow_mod)?;
        m.add_submodule(&workflow_mod)?;
        sys_modules.set_item("_aios_native.workflow", &workflow_mod)?;

        Ok(())
    }

    /// Absolute path of the native `aios-worker` binary, or `None`.
    #[pyfunction]
    fn worker_binary_path(py: Python<'_>) -> Option<String> {
        super::resolve_worker_binary(Some(py))
    }

    /// Native build metadata (`version`/`platform`/isolation capabilities/...).
    #[pyfunction]
    fn build_info(py: Python<'_>) -> PyResult<Py<PyAny>> {
        super::build_info(py)
    }
}
