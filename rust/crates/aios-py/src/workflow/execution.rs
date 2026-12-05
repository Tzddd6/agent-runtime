use super::{PyCheckpointStore, PyGraphStore};
use crate::scheduler::PyDRFController;
use aios_workflow::dag::DagNodeSpec;
use aios_workflow::engine::{
    NativeWorkflowEngine, TaskFuture, WorkflowContextHook, WorkflowRunOptions, WorkflowTaskExecutor,
};
use parking_lot::Mutex;
use pyo3::exceptions::{PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::runtime::{Builder, Runtime};

/// Python owns opaque handlers, SDK query objects and the public context-store facade.
struct Callbacks {
    adapter: Py<PyAny>,
    context_error: Mutex<Option<(String, PyErr)>>,
}

fn message(py: Python<'_>, err: &PyErr) -> String {
    err.value(py)
        .str()
        .map(|s| s.to_string())
        .unwrap_or_else(|_| err.to_string())
}

impl Callbacks {
    fn context_call<T>(
        &self,
        f: impl FnOnce(&Bound<'_, PyAny>) -> PyResult<T>,
    ) -> Result<T, String> {
        Python::attach(|py| {
            f(self.adapter.bind(py)).map_err(|err| {
                let msg = message(py, &err);
                *self.context_error.lock() = Some((msg.clone(), err));
                msg
            })
        })
    }
}

impl WorkflowContextHook for Callbacks {
    fn put(&self, owner: &str, data: &Value, authorized: &[String]) -> Result<String, String> {
        self.context_call(|cb| {
            cb.call_method1(
                "store_output",
                (owner, data.to_string(), authorized.to_vec()),
            )?
            .extract()
        })
    }
    fn build_budget_view(&self, id: &str, reader: &str, budget: usize) -> Result<Value, String> {
        let raw: String = self.context_call(|cb| {
            cb.call_method1("budget_view", (id, reader, budget))?
                .extract()
        })?;
        serde_json::from_str(&raw).map_err(|e| e.to_string())
    }
    fn grant_access(&self, id: &str, grantor: &str, target: &str) -> Result<(), String> {
        self.context_call(|cb| cb.call_method1("grant", (id, grantor, target)).map(|_| ()))
    }

    fn grant_inherited_access(&self, id: &str, grantor: &str, target: &str) -> Result<(), String> {
        self.context_call(|cb| {
            cb.call_method1("grant_inherited", (id, grantor, target))
                .map(|_| ())
        })
    }
}

struct PythonExecutor(Arc<Callbacks>);

impl WorkflowTaskExecutor for PythonExecutor {
    fn delegates_admission(&self, task: &DagNodeSpec) -> Result<bool, String> {
        Python::attach(|py| {
            self.0
                .adapter
                .bind(py)
                .call_method1("uses_syscall", (&task.id,))
                .and_then(|v| v.extract())
                .map_err(|e| message(py, &e))
        })
    }
    fn execute(
        &self,
        task: DagNodeSpec,
        upstream: BTreeMap<String, Value>,
        attempt: u32,
    ) -> TaskFuture {
        let callbacks = self.0.clone();
        Box::pin(async move {
            let input = serde_json::to_string(&upstream).map_err(|e| e.to_string())?;
            // Waiting on Python Events or a nested syscall must leave Tokio free to dispatch siblings.
            let raw: String = tokio::task::block_in_place(|| {
                Python::attach(|py| {
                    callbacks
                        .adapter
                        .bind(py)
                        .call_method1("execute", (task.id, task.depends_on, input, attempt))
                        .and_then(|v| v.extract())
                        .map_err(|e| message(py, &e))
                })
            })?;
            serde_json::from_str(&raw).map_err(|e| e.to_string())
        })
    }
}

fn workflow_error(msg: String) -> PyErr {
    if msg == "Workflow resource admission timed out" {
        return PyTimeoutError::new_err(msg);
    }
    if msg == "Invalid workflow identifier"
        || msg == "Workflow is already running"
        || [
            "Duplicate task",
            "Task '",
            "Dynamic ",
            "Cyclic dependency",
            "Invalid dynamic spawn",
            "max_workers",
            "admission_timeout",
        ]
        .iter()
        .any(|p| msg.starts_with(p))
    {
        return PyValueError::new_err(msg);
    }
    PyRuntimeError::new_err(msg)
}

#[pyclass(name = "NativeWorkflowEngine", module = "_aios_native.workflow")]
pub(super) struct PyNativeWorkflowEngine {
    inner: NativeWorkflowEngine,
    runtime: Runtime,
}

#[pymethods]
impl PyNativeWorkflowEngine {
    #[new]
    #[pyo3(signature=(controller, checkpoint_dir=None))]
    fn new(controller: &PyDRFController, checkpoint_dir: Option<PathBuf>) -> PyResult<Self> {
        let inner = NativeWorkflowEngine::new(
            controller.inner.clone(),
            controller.active.clone(),
            checkpoint_dir,
        )
        .map_err(workflow_error)?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("aios-workflow")
            .enable_all()
            .build()?;
        Ok(Self { inner, runtime })
    }
    fn graph_store(&self) -> PyGraphStore {
        PyGraphStore {
            inner: self.inner.graph_store().clone(),
        }
    }
    fn checkpoint_store(&self) -> PyCheckpointStore {
        PyCheckpointStore {
            inner: self.inner.checkpoint_store().clone(),
        }
    }

    /// Only pass IDs of deterministic tasks without external side effects.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        workflow_id, specs, plan_signature, resume, byte_budget_per_dep,
        max_workers, admission_timeout, adapter, with_context, replayable_tasks=None
    ))]
    fn run(
        &self,
        py: Python<'_>,
        workflow_id: &str,
        specs: &str,
        plan_signature: String,
        resume: bool,
        byte_budget_per_dep: usize,
        max_workers: usize,
        admission_timeout: f64,
        adapter: Py<PyAny>,
        with_context: bool,
        replayable_tasks: Option<Vec<String>>,
    ) -> PyResult<String> {
        let tasks: Vec<DagNodeSpec> =
            serde_json::from_str(specs).map_err(|e| PyValueError::new_err(e.to_string()))?;
        let timeout = Duration::try_from_secs_f64(admission_timeout)
            .map_err(|_| PyValueError::new_err("Invalid admission timeout"))?;
        let opts = WorkflowRunOptions {
            resume,
            plan_signature: Some(plan_signature),
            byte_budget_per_dep,
            max_workers,
            admission_timeout: timeout,
            ..WorkflowRunOptions::default()
        };
        let callbacks = Arc::new(Callbacks {
            adapter,
            context_error: Mutex::new(None),
        });
        let mut engine = self.inner.clone();
        if with_context {
            engine = engine.with_context_hook(callbacks.clone());
        }
        let exec = Arc::new(PythonExecutor(callbacks.clone()));
        let replayable_tasks = replayable_tasks.unwrap_or_default().into_iter().collect();
        py.detach(|| {
            self.runtime
                .block_on(engine.run_workflow_with_replayable_tasks(
                    workflow_id,
                    tasks,
                    opts,
                    exec,
                    replayable_tasks,
                ))
                .and_then(|report| serde_json::to_string(&report).map_err(|e| e.to_string()))
        })
        .map_err(|msg| {
            if let Some((stored, exc)) = callbacks.context_error.lock().take() {
                if stored == msg {
                    return exc;
                }
            }
            workflow_error(msg)
        })
    }
}
