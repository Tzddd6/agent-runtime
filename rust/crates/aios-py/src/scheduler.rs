//! PyO3 bindings for `aios-scheduler` (`PyDRFController`, `PyCloudGate`, `PyNativeQueue`, `PySyscallTracker`).

mod dispatch;
mod round_robin;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aios_scheduler::drf::{AdmitOutcome, AgentControlBlock, DRFAdmissionController};
use aios_scheduler::error::SchedulerError;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{NativeCloudGate, NativeSyscallTracker};
use parking_lot::Mutex;
use pyo3::exceptions::{PyKeyError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyList, PyType};
use std::collections::HashMap;

fn map_scheduler_err(err: SchedulerError) -> PyErr {
    let msg = err.to_string();
    match err {
        SchedulerError::AgentNotFound(_) => PyKeyError::new_err(msg),
        SchedulerError::InvalidBudgetCharge
        | SchedulerError::AgentTerminatedZh
        | SchedulerError::EmptyCandidates => PyValueError::new_err(msg),
        _ => PyRuntimeError::new_err(msg),
    }
}

fn vec_from_tuple(cpu_milli: i64, memory_bytes: i64, pids: i64) -> Option<ResourceVector> {
    if cpu_milli < 0 || memory_bytes < 0 || pids < 0 {
        return None;
    }
    Some(ResourceVector::new(
        cpu_milli as u64,
        memory_bytes as u64,
        pids as u64,
    ))
}

fn resolve_req_vec(
    cpu_milli: Option<i64>,
    memory_bytes: Option<i64>,
    pids: Option<i64>,
) -> Option<ResourceVector> {
    let def = ResourceVector::default();
    let c = cpu_milli.unwrap_or(def.cpu_milli as i64);
    let m = memory_bytes.unwrap_or(def.memory_bytes as i64);
    let p = pids.unwrap_or(def.pids as i64);
    vec_from_tuple(c, m, p)
}

type AdmitOutcomePy = (&'static str, Option<(u64, u64, u64)>);

fn outcome_to_py(outcome: AdmitOutcome) -> AdmitOutcomePy {
    match outcome {
        AdmitOutcome::Admitted(v) => ("admitted", Some((v.cpu_milli, v.memory_bytes, v.pids))),
        AdmitOutcome::WaitPaused => ("wait_paused", None),
        AdmitOutcome::WaitCapacity => ("wait_capacity", None),
        AdmitOutcome::RejectedTerminated => ("rejected_terminated", None),
        AdmitOutcome::RejectedExceedsCapacity => ("rejected_exceeds_capacity", None),
    }
}

fn queue_empty_err(py: Python<'_>) -> PyErr {
    match py
        .import("queue")
        .and_then(|m| m.getattr("Empty"))
        .and_then(|cls| cls.cast_into::<PyType>().map_err(PyErr::from))
    {
        Ok(empty_ty) => PyErr::from_type(empty_ty, ()),
        Err(err) => err,
    }
}

fn parse_duration_secs(secs: f64) -> PyResult<Duration> {
    if secs.is_nan() || secs < 0.0 {
        return Err(PyValueError::new_err(
            "timeout must be a non-negative number",
        ));
    }
    Duration::try_from_secs_f64(secs)
        .map_err(|_| PyValueError::new_err("timeout duration out of range"))
}

#[pyclass(frozen, get_all, module = "_aios_native.scheduler")]
struct AgentSnapshot {
    state: String,
    allocated: (u64, u64, u64),
    resource_limit: (u64, u64, u64),
    active_tasks: usize,
    max_concurrent: usize,
    total_syscalls: u64,
    model_calls_used: u64,
    max_model_calls: u64,
    tokens_used: u64,
    input_tokens_used: u64,
    output_tokens_used: u64,
    max_tokens: u64,
    dominant_share: f64,
    state_history: Vec<String>,
    last_scheduled_at: f64,
}

impl From<AgentControlBlock> for AgentSnapshot {
    fn from(agent: AgentControlBlock) -> Self {
        let resource_tuple =
            |resource: ResourceVector| (resource.cpu_milli, resource.memory_bytes, resource.pids);
        Self {
            state: agent.state.as_str().to_owned(),
            allocated: resource_tuple(agent.allocated),
            resource_limit: resource_tuple(agent.resource_limit),
            active_tasks: agent.active_tasks,
            max_concurrent: agent.max_concurrent,
            total_syscalls: agent.total_syscalls,
            model_calls_used: agent.model_calls_used,
            max_model_calls: agent.max_model_calls,
            tokens_used: agent.tokens_used,
            input_tokens_used: agent.input_tokens_used,
            output_tokens_used: agent.output_tokens_used,
            max_tokens: agent.max_tokens,
            dominant_share: agent.dominant_share,
            state_history: agent.state_history.into_iter().collect(),
            last_scheduled_at: agent.last_scheduled_at,
        }
    }
}

/// Python-facing wrapper around `aios_scheduler::drf::DRFAdmissionController`.
#[pyclass(name = "PyDRFController", module = "_aios_native.scheduler")]
pub struct PyDRFController {
    pub(crate) inner: DRFAdmissionController,
    pub(crate) active: Arc<AtomicBool>,
    cgroup_handles: Mutex<HashMap<String, Py<PyList>>>,
}

#[pymethods]
impl PyDRFController {
    #[new]
    #[pyo3(signature = (
        cpu_milli_budget = 4000,
        memory_bytes_budget = 1024 * 1024 * 1024,
        pids_budget = 128,
        aging_threshold_sec = 2.0,
        global_max_model_calls = 1000,
        global_max_tokens = 2_000_000,
    ))]
    fn new(
        cpu_milli_budget: i64,
        memory_bytes_budget: i64,
        pids_budget: i64,
        aging_threshold_sec: f64,
        global_max_model_calls: u64,
        global_max_tokens: u64,
    ) -> Self {
        Self {
            inner: DRFAdmissionController::new(
                cpu_milli_budget.max(1) as u64,
                memory_bytes_budget.max(1) as u64,
                pids_budget.max(1) as u64,
                aging_threshold_sec,
                global_max_model_calls,
                global_max_tokens,
            ),
            active: Arc::new(AtomicBool::new(true)),
            cgroup_handles: Mutex::default(),
        }
    }

    #[pyo3(signature = (
        agent_name,
        max_concurrent = 4,
        max_model_calls = 100,
        max_tokens = 200_000,
        resource_limit = None,
    ))]
    fn register_agent(
        &self,
        agent_name: &str,
        max_concurrent: usize,
        max_model_calls: u64,
        max_tokens: u64,
        resource_limit: Option<(i64, i64, i64)>,
    ) -> PyResult<String> {
        let limit = resource_limit.map(|(c, m, p)| {
            ResourceVector::new(c.max(0) as u64, m.max(0) as u64, p.max(0) as u64)
        });
        let acb = self.inner.register_agent(
            agent_name,
            max_concurrent,
            max_model_calls,
            max_tokens,
            limit,
        );
        serde_json::to_string(&acb).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn get_or_create_agent(&self, agent_name: &str) -> PyResult<String> {
        let acb = self.inner.get_or_create_agent(agent_name);
        serde_json::to_string(&acb).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn agent_snapshot(&self, py: Python<'_>, agent_name: &str) -> Option<AgentSnapshot> {
        py.detach(|| self.inner.get_agent(agent_name).map(AgentSnapshot::from))
    }

    fn has_agent(&self, agent_name: &str) -> bool {
        self.inner.get_agent(agent_name).is_some()
    }

    fn get_agent_state(&self, agent_name: &str) -> PyResult<Option<String>> {
        match self.inner.get_agent(agent_name) {
            Some(acb) => serde_json::to_string(&acb)
                .map(Some)
                .map_err(|e| PyRuntimeError::new_err(e.to_string())),
            None => Ok(None),
        }
    }

    fn pause_agent(&self, agent_name: &str) -> PyResult<String> {
        let acb = self
            .inner
            .pause_agent(agent_name)
            .map_err(map_scheduler_err)?;
        serde_json::to_string(&acb).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn resume_agent(&self, agent_name: &str) -> PyResult<String> {
        let acb = self
            .inner
            .resume_agent(agent_name)
            .map_err(map_scheduler_err)?;
        serde_json::to_string(&acb).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn set_existing_agent_paused(&self, agent_name: &str, paused: bool) -> PyResult<String> {
        self.inner
            .set_existing_agent_paused(agent_name, paused)
            .map_err(map_scheduler_err)
    }

    fn terminate_agent(&self, agent_name: &str) -> PyResult<(String, Vec<String>)> {
        let (acb, slices) = self
            .inner
            .terminate_agent(agent_name)
            .map_err(map_scheduler_err)?;
        let acb_json =
            serde_json::to_string(&acb).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let mut slice_strs = Vec::with_capacity(slices.len());
        for s in slices {
            let s_json =
                serde_json::to_string(&s).map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
            slice_strs.push(s_json);
        }
        Ok((acb_json, slice_strs))
    }

    #[pyo3(signature = (agent_name, calls = 1, tokens = 0))]
    fn consume_model_budget(&self, agent_name: &str, calls: i64, tokens: i64) -> PyResult<()> {
        if calls < 0 || tokens < 0 {
            return Err(map_scheduler_err(SchedulerError::InvalidBudgetCharge));
        }
        self.inner
            .consume_model_budget(agent_name, calls as u64, tokens as u64)
            .map_err(map_scheduler_err)
    }

    #[pyo3(signature = (agent_name, input_tokens = 0, output_tokens = 0))]
    fn record_token_usage(&self, agent_name: &str, input_tokens: i64, output_tokens: i64) {
        self.inner.record_token_usage(
            agent_name,
            input_tokens.max(0) as u64,
            output_tokens.max(0) as u64,
        );
    }

    #[pyo3(signature = (cpu_milli = None, memory_bytes = None, pids = None, agent_name = None))]
    fn can_admit(
        &self,
        cpu_milli: Option<i64>,
        memory_bytes: Option<i64>,
        pids: Option<i64>,
        agent_name: Option<&str>,
    ) -> bool {
        let Some(req) = resolve_req_vec(cpu_milli, memory_bytes, pids) else {
            return false;
        };
        self.inner.can_admit(Some(req), agent_name)
    }

    #[pyo3(signature = (agent_name, cpu_milli = None, memory_bytes = None, pids = None))]
    fn acquire(
        &self,
        agent_name: &str,
        cpu_milli: Option<i64>,
        memory_bytes: Option<i64>,
        pids: Option<i64>,
    ) -> PyResult<(u64, u64, u64)> {
        let req = resolve_req_vec(cpu_milli, memory_bytes, pids)
            .ok_or_else(|| map_scheduler_err(SchedulerError::ReservationExceedsCapacity))?;
        let acquired = self
            .inner
            .acquire(agent_name, Some(req))
            .map_err(map_scheduler_err)?;
        Ok((acquired.cpu_milli, acquired.memory_bytes, acquired.pids))
    }

    #[pyo3(signature = (agent_name, cpu_milli = None, memory_bytes = None, pids = None))]
    fn try_admit_and_acquire(
        &self,
        agent_name: &str,
        cpu_milli: Option<i64>,
        memory_bytes: Option<i64>,
        pids: Option<i64>,
    ) -> AdmitOutcomePy {
        let Some(req) = resolve_req_vec(cpu_milli, memory_bytes, pids) else {
            return ("rejected_exceeds_capacity", None);
        };
        outcome_to_py(self.inner.try_admit_and_acquire(agent_name, Some(req)))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        agent_name,
        cpu_milli = None,
        memory_bytes = None,
        pids = None,
        timeout_secs = 30.0,
        is_active_fn_or_bool = None,
    ))]
    fn wait_for_admit(
        &self,
        py: Python<'_>,
        agent_name: &str,
        cpu_milli: Option<i64>,
        memory_bytes: Option<i64>,
        pids: Option<i64>,
        timeout_secs: f64,
        is_active_fn_or_bool: Option<Bound<'_, PyAny>>,
    ) -> PyResult<AdmitOutcomePy> {
        let timeout = parse_duration_secs(timeout_secs)?;
        let Some(req) = resolve_req_vec(cpu_milli, memory_bytes, pids) else {
            return Ok(("rejected_exceeds_capacity", None));
        };

        let callable_active: Option<Py<PyAny>> = match is_active_fn_or_bool {
            None => None,
            Some(obj) => {
                if obj.is_instance_of::<PyBool>() {
                    let b: bool = obj.extract()?;
                    if !b {
                        return Err(map_scheduler_err(SchedulerError::SchedulerStopped));
                    }
                    None
                } else if obj.is_callable() {
                    Some(obj.unbind())
                } else {
                    let b = obj.is_truthy()?;
                    if !b {
                        return Err(map_scheduler_err(SchedulerError::SchedulerStopped));
                    }
                    None
                }
            }
        };

        if let Some(fn_obj) = callable_active {
            let deadline = Instant::now() + timeout;
            loop {
                let is_active = fn_obj.bind(py).call0()?.is_truthy()?;
                if !is_active {
                    return Err(map_scheduler_err(SchedulerError::SchedulerStopped));
                }

                match self.inner.try_admit_and_acquire(agent_name, Some(req)) {
                    outcome @ (AdmitOutcome::Admitted(_)
                    | AdmitOutcome::RejectedTerminated
                    | AdmitOutcome::RejectedExceedsCapacity) => {
                        return Ok(outcome_to_py(outcome));
                    }
                    AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity => {}
                }

                let now = Instant::now();
                if now >= deadline {
                    return Err(map_scheduler_err(SchedulerError::AdmissionTimeout));
                }
                let step = (deadline - now).min(Duration::from_millis(50));
                let res = py.detach(|| {
                    self.inner
                        .wait_for_admit_blocking(agent_name, Some(req), step, &self.active)
                });
                match res {
                    Ok(
                        outcome @ (AdmitOutcome::Admitted(_)
                        | AdmitOutcome::RejectedTerminated
                        | AdmitOutcome::RejectedExceedsCapacity),
                    ) => return Ok(outcome_to_py(outcome)),
                    Ok(AdmitOutcome::WaitPaused | AdmitOutcome::WaitCapacity) => {}
                    Err(SchedulerError::AdmissionTimeout) => {
                        if Instant::now() >= deadline {
                            return Err(map_scheduler_err(SchedulerError::AdmissionTimeout));
                        }
                    }
                    Err(other) => return Err(map_scheduler_err(other)),
                }
            }
        } else {
            let res = py.detach(|| {
                self.inner
                    .wait_for_admit_blocking(agent_name, Some(req), timeout, &self.active)
            });
            res.map(outcome_to_py).map_err(map_scheduler_err)
        }
    }

    #[pyo3(signature = (agent_name, cpu_milli = 250, memory_bytes = 64 * 1024 * 1024, pids = 4))]
    fn release(&self, agent_name: &str, cpu_milli: i64, memory_bytes: i64, pids: i64) {
        let req = ResourceVector::new(
            cpu_milli.max(0) as u64,
            memory_bytes.max(0) as u64,
            pids.max(0) as u64,
        );
        self.inner.release(agent_name, req);
    }

    #[pyo3(signature = (candidates, now_secs = None))]
    fn select_next_index(
        &self,
        candidates: Vec<(String, f64)>,
        now_secs: Option<f64>,
    ) -> PyResult<usize> {
        let now = now_secs.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0)
        });
        let refs: Vec<(&str, f64)> = candidates
            .iter()
            .map(|(name, ts)| (name.as_str(), *ts))
            .collect();
        self.inner
            .select_next_index(&refs, now)
            .map_err(map_scheduler_err)
    }

    fn dominant_share_of(&self, agent_name: &str) -> f64 {
        self.inner.dominant_share_of(agent_name)
    }

    fn snapshot_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.snapshot())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn used_tuple(&self) -> (u64, u64, u64) {
        let u = self.inner.used();
        (u.cpu_milli, u.memory_bytes, u.pids)
    }

    fn capacity_tuple(&self) -> (u64, u64, u64) {
        let c = self.inner.capacity();
        (c.cpu_milli, c.memory_bytes, c.pids)
    }

    fn agent_names(&self) -> Vec<String> {
        self.inner.agent_names()
    }

    fn set_agent_cgroup_slices(
        &self,
        py: Python<'_>,
        agent_name: &str,
        slices_json: Vec<String>,
    ) -> PyResult<()> {
        py.detach(|| {
            let parsed = slices_json
                .iter()
                .map(|raw| serde_json::from_str(raw))
                .collect::<Result<Vec<_>, _>>()?;
            self.inner.set_agent_cgroup_slices(agent_name, parsed);
            Ok::<(), serde_json::Error>(())
        })
        .map_err(|e| PyValueError::new_err(format!("Invalid cgroup slice JSON: {e}")))
    }

    fn cgroup_handles(&self, py: Python<'_>, agent: &str) -> Py<PyList> {
        self.cgroup_handles
            .lock()
            .entry(agent.to_owned())
            .or_insert_with(|| PyList::empty(py).unbind())
            .clone_ref(py)
    }

    #[staticmethod]
    fn clock_now() -> f64 {
        aios_scheduler::drf::monotonic_now_secs()
    }

    fn set_active(&self, active: bool) {
        self.active.store(active, Ordering::Release);
        self.inner.notify_waiters();
    }

    fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    fn notify_waiters(&self) {
        self.inner.notify_waiters();
    }

    fn reset_used(&self) {
        self.inner.reset_used();
    }

    #[getter]
    fn global_max_model_calls(&self) -> u64 {
        self.inner.global_max_model_calls()
    }

    #[setter]
    fn set_global_max_model_calls(&self, val: u64) {
        self.inner.set_global_max_model_calls(val);
    }

    #[getter]
    fn global_max_tokens(&self) -> u64 {
        self.inner.global_max_tokens()
    }

    #[setter]
    fn set_global_max_tokens(&self, val: u64) {
        self.inner.set_global_max_tokens(val);
    }

    #[getter]
    fn global_model_calls_used(&self) -> u64 {
        self.inner.global_model_calls_used()
    }

    #[setter]
    fn set_global_model_calls_used(&self, val: u64) {
        self.inner.set_global_model_calls_used(val);
    }

    #[getter]
    fn global_tokens_used(&self) -> u64 {
        self.inner.global_tokens_used()
    }

    #[setter]
    fn set_global_tokens_used(&self, val: u64) {
        self.inner.set_global_tokens_used(val);
    }

    #[getter]
    fn aging_threshold_sec(&self) -> f64 {
        self.inner.aging_threshold_sec()
    }

    #[setter]
    fn set_aging_threshold_sec(&self, val: f64) {
        self.inner.set_aging_threshold_sec(val);
    }
}

/// Python-facing wrapper around `NativeCloudGate` for bounded cloud LLM dispatch.
#[pyclass(name = "PyCloudGate", module = "_aios_native.scheduler")]
pub struct PyCloudGate {
    inner: NativeCloudGate,
}

#[pymethods]
impl PyCloudGate {
    #[new]
    fn new(max_concurrency: usize) -> Self {
        Self {
            inner: NativeCloudGate::new(max_concurrency),
        }
    }

    fn acquire_slot(&self, py: Python<'_>) -> bool {
        py.detach(|| self.inner.acquire_slot())
    }

    fn release_slot(&self) {
        self.inner.release_slot();
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn reset_active(&self, active: bool) {
        self.inner.reset_active(active);
    }

    fn in_flight(&self) -> usize {
        self.inner.in_flight()
    }

    fn max_concurrency(&self) -> usize {
        self.inner.max_concurrency()
    }
}

/// Lock-free MPMC queue backed by `flume::unbounded` holding Python objects.
#[pyclass(name = "PyNativeQueue", module = "_aios_native.scheduler")]
pub struct PyNativeQueue {
    tx: flume::Sender<Py<PyAny>>,
    rx: flume::Receiver<Py<PyAny>>,
}

#[pymethods]
impl PyNativeQueue {
    #[new]
    fn new() -> Self {
        let (tx, rx) = flume::unbounded();
        Self { tx, rx }
    }

    fn put(&self, item: Py<PyAny>) -> PyResult<()> {
        self.tx
            .send(item)
            .map_err(|_| PyRuntimeError::new_err("Queue channel closed"))
    }

    #[pyo3(signature = (block = true, timeout = None))]
    fn get(&self, py: Python<'_>, block: bool, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        if !block {
            return self.rx.try_recv().map_err(|_| queue_empty_err(py));
        }
        if let Some(secs) = timeout {
            if secs.is_nan() || secs < 0.0 {
                return Err(PyValueError::new_err(
                    "'timeout' must be a non-negative number",
                ));
            }
            if secs == 0.0 {
                return self.rx.try_recv().map_err(|_| queue_empty_err(py));
            }
            if secs.is_infinite() || secs >= 1e9 {
                return py
                    .detach(|| self.rx.recv())
                    .map_err(|_| queue_empty_err(py));
            }
            let dur = Duration::try_from_secs_f64(secs)
                .map_err(|_| PyValueError::new_err("timeout duration out of range"))?;
            return py
                .detach(|| self.rx.recv_timeout(dur))
                .map_err(|_| queue_empty_err(py));
        }
        py.detach(|| self.rx.recv())
            .map_err(|_| queue_empty_err(py))
    }

    fn get_nowait(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.rx.try_recv().map_err(|_| queue_empty_err(py))
    }

    fn empty(&self) -> bool {
        self.rx.is_empty()
    }

    fn qsize(&self) -> usize {
        self.rx.len()
    }

    fn drain_all(&self) -> Vec<Py<PyAny>> {
        let mut drained = Vec::with_capacity(self.rx.len());
        while let Ok(item) = self.rx.try_recv() {
            drained.push(item);
        }
        drained
    }
}

/// Python-facing wrapper around `NativeSyscallTracker` for isolated IDs & bounded history.
#[pyclass(name = "PySyscallTracker", module = "_aios_native.scheduler")]
pub struct PySyscallTracker {
    inner: NativeSyscallTracker,
}

#[pymethods]
impl PySyscallTracker {
    #[new]
    #[pyo3(signature = (max_records = 8192))]
    fn new(max_records: usize) -> Self {
        Self {
            inner: NativeSyscallTracker::with_capacity(max_records),
        }
    }

    fn next_id(&self) -> u64 {
        self.inner.next_id()
    }

    fn current_id(&self) -> u64 {
        self.inner.current_id()
    }

    fn record_json(&self, py: Python<'_>, json_str: &str) -> PyResult<()> {
        py.detach(|| {
            let val = serde_json::from_str(json_str)?;
            self.inner.record(val);
            Ok::<(), serde_json::Error>(())
        })
        .map_err(|e| PyValueError::new_err(format!("Invalid syscall record JSON: {e}")))
    }

    #[pyo3(signature = (limit = 100))]
    fn history_json(&self, limit: usize) -> PyResult<String> {
        let items = self.inner.history(limit);
        serde_json::to_string(&items).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<round_robin::NativeRoundRobinContext>()?;
    m.add_class::<dispatch::PySchedulerEngine>()?;
    m.add_class::<PyDRFController>()?;
    m.add_class::<AgentSnapshot>()?;
    m.add_class::<PyCloudGate>()?;
    m.add_class::<PyNativeQueue>()?;
    m.add_class::<PySyscallTracker>()?;
    Ok(())
}
