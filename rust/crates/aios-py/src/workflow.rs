//! PyO3 bindings for `aios-workflow` (validation, compaction, GraphStore, CheckpointStore, DAG).

mod execution;

use std::collections::HashSet;
use std::path::PathBuf;

use aios_workflow::agent_loop::{
    compact_history_for_model, is_read_only_tool as rust_is_read_only_tool,
    plan_tool_batch as rust_plan_tool_batch, validate_tool_params as rust_validate_tool_params,
};
use aios_workflow::checkpoint::{CheckpointSnapshot, CheckpointStore};
use aios_workflow::contract::validate_contract as rust_validate_contract;
use aios_workflow::dag::{
    validate_workflow_id as rust_validate_workflow_id, DagNodeSpec, TaskState, WorkflowDag,
    WorkflowGraphSnapshot,
};
use aios_workflow::engine::GraphStore;
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;

fn map_checkpoint_err(err: String) -> PyErr {
    if err == "Invalid workflow identifier" {
        PyValueError::new_err(err)
    } else {
        PyRuntimeError::new_err(err)
    }
}

#[pyfunction]
#[pyo3(signature = (output_json, contract_json = None))]
fn validate_contract(
    py: Python<'_>,
    output_json: &str,
    contract_json: Option<&str>,
) -> PyResult<(bool, Option<String>)> {
    let output_val: serde_json::Value = py
        .detach(|| serde_json::from_str(output_json))
        .map_err(|e| PyValueError::new_err(format!("Invalid output JSON: {e}")))?;
    let contract_val: Option<serde_json::Value> = match contract_json {
        Some(raw) => Some(
            py.detach(|| serde_json::from_str(raw))
                .map_err(|e| PyValueError::new_err(format!("Invalid contract JSON: {e}")))?,
        ),
        None => None,
    };
    match rust_validate_contract(&output_val, contract_val.as_ref()) {
        Ok(()) => Ok((true, None)),
        Err(msg) => Ok((false, Some(msg))),
    }
}

#[pyfunction]
fn validate_workflow_id(workflow_id: &str) -> PyResult<()> {
    rust_validate_workflow_id(workflow_id).map_err(PyValueError::new_err)
}

#[pyfunction]
fn validate_tool_params(py: Python<'_>, name: &str, params_json: &str) -> PyResult<()> {
    let params_val: serde_json::Value = py
        .detach(|| serde_json::from_str(params_json))
        .map_err(|_| PyValueError::new_err("Invalid tool parameters"))?;
    rust_validate_tool_params(name, &params_val).map_err(PyValueError::new_err)
}

#[pyfunction]
fn is_read_only_tool(name: &str) -> bool {
    rust_is_read_only_tool(name)
}

#[pyfunction]
fn plan_tool_batch(py: Python<'_>, calls_json: &str) -> PyResult<String> {
    let calls: Vec<serde_json::Value> = py
        .detach(|| serde_json::from_str(calls_json))
        .map_err(|_| PyValueError::new_err("Invalid tool parameters"))?;
    let plan = rust_plan_tool_batch(&calls).map_err(PyValueError::new_err)?;
    serde_json::to_string(&plan).map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

#[pyfunction]
#[pyo3(signature = (history_json, keep_recent_tools = 2))]
fn compact_history_json(
    py: Python<'_>,
    history_json: &str,
    keep_recent_tools: usize,
) -> PyResult<String> {
    let history: Vec<serde_json::Value> = py
        .detach(|| serde_json::from_str(history_json))
        .map_err(|e| PyValueError::new_err(format!("Invalid history JSON: {e}")))?;
    let compacted = compact_history_for_model(&history, keep_recent_tools);
    serde_json::to_string(&compacted).map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

/// Thread-safe, bounded store of active workflows and recent graph snapshots.
#[pyclass(name = "PyGraphStore", module = "_aios_native.workflow")]
pub struct PyGraphStore {
    inner: GraphStore,
}

#[pymethods]
impl PyGraphStore {
    #[new]
    fn new() -> Self {
        Self {
            inner: GraphStore::new(),
        }
    }

    fn try_start(&self, wf_id: &str) -> PyResult<()> {
        self.inner.try_start(wf_id).map_err(PyValueError::new_err)
    }

    fn finish_active(&self, wf_id: &str) {
        self.inner.finish_active(wf_id);
    }

    fn publish_json(&self, py: Python<'_>, snapshot_json: &str) -> PyResult<()> {
        let snap: WorkflowGraphSnapshot = py
            .detach(|| serde_json::from_str(snapshot_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid graph snapshot JSON: {e}")))?;
        self.inner.publish(snap);
        Ok(())
    }

    fn mark_interrupted(&self, wf_id: &str) {
        self.inner.mark_interrupted(wf_id);
    }

    fn recent_graphs_json(&self) -> PyResult<String> {
        let graphs = self.inner.recent_graphs();
        let refs: Vec<&WorkflowGraphSnapshot> = graphs.iter().map(|g| g.as_ref()).collect();
        serde_json::to_string(&refs).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

/// Durable WAL + JSON snapshot checkpoint store releasing the GIL during file I/O.
#[pyclass(name = "PyCheckpointStore", module = "_aios_native.workflow")]
pub struct PyCheckpointStore {
    inner: CheckpointStore,
}

#[pymethods]
impl PyCheckpointStore {
    #[new]
    #[pyo3(signature = (checkpoint_dir = None))]
    fn new(checkpoint_dir: Option<String>) -> PyResult<Self> {
        let dir = checkpoint_dir.map(PathBuf::from);
        let store = CheckpointStore::new(dir).map_err(PyRuntimeError::new_err)?;
        Ok(Self { inner: store })
    }

    fn group_commit_stats(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.group_commit_stats())
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))
    }

    fn begin_new_run(&self, py: Python<'_>, wf_id: &str, plan_sig: &str) -> PyResult<()> {
        py.detach(|| self.inner.begin_new_run(wf_id, plan_sig))
            .map_err(map_checkpoint_err)
    }

    #[pyo3(signature = (wf_id, plan_sig, task_id, event_json = "{}"))]
    fn append_running(
        &self,
        py: Python<'_>,
        wf_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        event_json: &str,
    ) -> PyResult<()> {
        let event_val: serde_json::Value = py
            .detach(|| serde_json::from_str(event_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid event JSON: {e}")))?;
        py.detach(|| {
            self.inner
                .append_running(wf_id, plan_sig, task_id, &event_val)
        })
        .map_err(map_checkpoint_err)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        wf_id,
        plan_sig,
        task_id,
        state,
        result_json = None,
        context_ref = None,
        event_json = "{}",
        spawned_ids = None,
    ))]
    fn append_terminal(
        &self,
        py: Python<'_>,
        wf_id: &str,
        plan_sig: Option<&str>,
        task_id: &str,
        state: &str,
        result_json: Option<&str>,
        context_ref: Option<&str>,
        event_json: &str,
        spawned_ids: Option<Vec<String>>,
    ) -> PyResult<()> {
        let task_state = TaskState::from_str(state).map_err(PyValueError::new_err)?;
        let result_val: Option<serde_json::Value> = match result_json {
            Some(raw) => Some(
                py.detach(|| serde_json::from_str(raw))
                    .map_err(|e| PyValueError::new_err(format!("Invalid result JSON: {e}")))?,
            ),
            None => None,
        };
        let event_val: serde_json::Value = py
            .detach(|| serde_json::from_str(event_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid event JSON: {e}")))?;
        py.detach(|| {
            self.inner.append_state_record(
                wf_id,
                plan_sig,
                task_id,
                task_state,
                result_val.as_ref(),
                context_ref,
                &event_val,
                spawned_ids.as_deref().unwrap_or_default(),
            )
        })
        .map_err(map_checkpoint_err)
    }

    fn save_full_snapshot_json(
        &self,
        py: Python<'_>,
        snapshot_json: &str,
    ) -> PyResult<Option<String>> {
        let snapshot: CheckpointSnapshot = py
            .detach(|| serde_json::from_str(snapshot_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid snapshot JSON: {e}")))?;
        let path = py
            .detach(|| self.inner.save_full_snapshot(&snapshot))
            .map_err(map_checkpoint_err)?;
        Ok(path.map(|p| p.to_string_lossy().into_owned()))
    }

    fn compact_on_finish_json(
        &self,
        py: Python<'_>,
        snapshot_json: &str,
    ) -> PyResult<Option<String>> {
        let snapshot: CheckpointSnapshot = py
            .detach(|| serde_json::from_str(snapshot_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid snapshot JSON: {e}")))?;
        let path = py
            .detach(|| self.inner.compact_on_finish(&snapshot))
            .map_err(map_checkpoint_err)?;
        Ok(path.map(|p| p.to_string_lossy().into_owned()))
    }

    fn load_checkpoint_json(&self, py: Python<'_>, wf_id: &str) -> PyResult<Option<String>> {
        let maybe_snap = py
            .detach(|| self.inner.load_checkpoint(wf_id))
            .map_err(map_checkpoint_err)?;
        match maybe_snap {
            Some(snap) => serde_json::to_string(&snap)
                .map(Some)
                .map_err(|e| PyRuntimeError::new_err(e.to_string())),
            None => Ok(None),
        }
    }

    fn validate_resume(
        &self,
        py: Python<'_>,
        wf_id: &str,
        current_sig: &str,
        known_ids: Vec<String>,
    ) -> PyResult<Vec<String>> {
        let maybe_snap = py
            .detach(|| self.inner.load_checkpoint(wf_id))
            .map_err(map_checkpoint_err)?;
        let Some(saved) = maybe_snap else {
            return Ok(Vec::new());
        };
        let known: HashSet<String> = known_ids.into_iter().collect();
        CheckpointStore::validate_resume(&saved, current_sig, &known)
            .map_err(PyRuntimeError::new_err)
    }
}

/// Mutable workflow DAG state machine supporting cycle detection, dynamic spawn, and fault isolation.
#[pyclass(name = "PyDag", module = "_aios_native.workflow")]
pub struct PyDag {
    inner: WorkflowDag,
}

#[pymethods]
impl PyDag {
    #[new]
    fn new(py: Python<'_>, wf_id: &str, nodes_json: &str) -> PyResult<Self> {
        let specs: Vec<DagNodeSpec> = py
            .detach(|| serde_json::from_str(nodes_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid DAG node specs JSON: {e}")))?;
        let dag = WorkflowDag::new(wf_id, specs).map_err(PyValueError::new_err)?;
        Ok(Self { inner: dag })
    }

    fn detect_cycle(&self) -> PyResult<Option<Vec<String>>> {
        self.inner.detect_cycle().map_err(PyValueError::new_err)
    }

    fn spawn_batch(
        &mut self,
        py: Python<'_>,
        parent_id: &str,
        spawned_json: &str,
    ) -> PyResult<Vec<String>> {
        let spawned: Vec<DagNodeSpec> = py
            .detach(|| serde_json::from_str(spawned_json))
            .map_err(|e| PyValueError::new_err(format!("Invalid spawned tasks JSON: {e}")))?;
        self.inner
            .spawn_batch(parent_id, spawned)
            .map_err(PyValueError::new_err)
    }

    fn propagate_fault_isolation(&mut self) -> Vec<String> {
        self.inner.propagate_fault_isolation()
    }

    fn ready_ids(&self) -> Vec<String> {
        self.inner.ready_ids()
    }

    fn mark_state(&mut self, id: &str, state: &str) -> PyResult<()> {
        let parsed = TaskState::from_str(state).map_err(PyValueError::new_err)?;
        let node = self
            .inner
            .get_mut(id)
            .ok_or_else(|| PyKeyError::new_err(format!("Task '{id}' not found")))?;
        node.state = parsed;
        Ok(())
    }

    fn increment_attempts(&mut self, id: &str) -> PyResult<u32> {
        let node = self
            .inner
            .get_mut(id)
            .ok_or_else(|| PyKeyError::new_err(format!("Task '{id}' not found")))?;
        node.attempts += 1;
        Ok(node.attempts)
    }

    fn depends_on(&self, id: &str) -> PyResult<Vec<String>> {
        let node = self
            .inner
            .get(id)
            .ok_or_else(|| PyKeyError::new_err(format!("Task '{id}' not found")))?;
        Ok(node.spec.depends_on.clone())
    }

    fn graph_snapshot_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.graph_snapshot())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn states_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.states_map())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn attempts_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.attempts_map())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<execution::PyNativeWorkflowEngine>()?;
    m.add_function(wrap_pyfunction!(validate_contract, m)?)?;
    m.add_function(wrap_pyfunction!(validate_workflow_id, m)?)?;
    m.add_function(wrap_pyfunction!(validate_tool_params, m)?)?;
    m.add_function(wrap_pyfunction!(is_read_only_tool, m)?)?;
    m.add_function(wrap_pyfunction!(plan_tool_batch, m)?)?;
    m.add_function(wrap_pyfunction!(compact_history_json, m)?)?;
    m.add_class::<PyGraphStore>()?;
    m.add_class::<PyCheckpointStore>()?;
    m.add_class::<PyDag>()?;
    Ok(())
}
