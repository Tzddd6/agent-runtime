use super::{map_scheduler_err, parse_duration_secs, PyDRFController};
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{
    NativeSchedulerEngine, SchedulerPolicy, SyscallOutcome, SyscallTarget,
};
use parking_lot::{Condvar, Mutex};
use pyo3::{exceptions::PyValueError, prelude::*};
use std::{collections::HashMap, sync::Arc};

struct PythonRequest {
    syscall: Py<PyAny>,
    execute: Py<PyAny>,
}

type Requests = Arc<Mutex<HashMap<u64, PythonRequest>>>;

fn syscall_target(target: &str) -> PyResult<SyscallTarget> {
    match target {
        "llm" => Ok(SyscallTarget::Llm),
        "memory" => Ok(SyscallTarget::Memory),
        "storage" => Ok(SyscallTarget::Storage),
        "tool" => Ok(SyscallTarget::Tool),
        _ => Err(PyValueError::new_err("Unknown syscall target")),
    }
}

#[pyclass(module = "_aios_native.scheduler")]
pub(super) struct PySchedulerEngine {
    engine: NativeSchedulerEngine,
    requests: Requests,
    completions: Arc<(Mutex<usize>, Condvar)>,
}

#[pymethods]
impl PySchedulerEngine {
    #[new]
    fn new(
        controller: &PyDRFController,
        policy: &str,
        interval: f64,
        cloud_slots: usize,
    ) -> PyResult<Self> {
        let interval = parse_duration_secs(interval)?;
        let policy = match policy {
            "fifo" => SchedulerPolicy::Fifo {
                batch_interval: interval,
                cloud_concurrency: cloud_slots.max(1),
            },
            "rr" => SchedulerPolicy::Rr {
                time_slice: interval,
            },
            _ => return Err(PyValueError::new_err("Unknown scheduler policy")),
        };
        let requests: Requests = Default::default();
        let registry = requests.clone();
        let engine = NativeSchedulerEngine::with_async_executor_on(
            policy,
            controller.inner.clone(),
            crate::sdk_runtime()?,
            move |info| {
                let request = registry.lock().remove(&info.id);
                async move {
                    let Some(request) = request else {
                        return SyscallOutcome::error(503, "Scheduler stopped");
                    };
                    let execution = tokio::task::spawn_blocking(move || {
                        Python::attach(|py| -> PyResult<(u16, bool)> {
                            request
                                .execute
                                .call1(
                                    py,
                                    (request.syscall, info.time_limit.map(|v| v.as_secs_f64())),
                                )?
                                .extract(py)
                        })
                    })
                    .await;
                    match execution {
                        Ok(Ok((status, finished))) => {
                            let mut outcome = SyscallOutcome::ok(serde_json::Value::Null);
                            outcome.status_code = status;
                            outcome.finished = finished;
                            outcome
                        }
                        _ => SyscallOutcome::error(500, "System call execution failed"),
                    }
                }
            },
        );
        Ok(Self {
            engine,
            requests,
            completions: Default::default(),
        })
    }

    fn start(&self) {
        self.engine.start();
    }

    fn stop(&self, py: Python<'_>) {
        py.detach(|| {
            self.engine.stop();
            let (lock, wake) = &*self.completions;
            let mut count = lock.lock();
            while *count != 0 {
                wake.wait(&mut count);
            }
        });
    }

    fn quarantine_agent(&self, agent: &str) {
        self.engine.quarantine_agent(agent);
    }

    fn cloud_backlog(&self) -> usize {
        self.engine.cloud_backlog()
    }

    fn queue_depth(&self, target: &str) -> PyResult<usize> {
        Ok(self.engine.queue_depth(syscall_target(target)?))
    }

    #[allow(clippy::too_many_arguments)]
    fn submit(
        &self,
        py: Python<'_>,
        agent: &str,
        target: &str,
        cloud: bool,
        resources: (u64, u64, u64),
        syscall: Py<PyAny>,
        execute: Py<PyAny>,
        finish: Py<PyAny>,
    ) -> PyResult<()> {
        let target = syscall_target(target)?;
        let id = self.engine.tracker().next_id();
        let req = ResourceVector::new(resources.0, resources.1, resources.2);
        self.requests.lock().insert(
            id,
            PythonRequest {
                syscall: syscall.clone_ref(py),
                execute,
            },
        );
        let completions = self.completions.clone();
        *completions.0.lock() += 1;
        let reply = match self
            .engine
            .submit_identified(id, agent, target, cloud, Some(req), None)
        {
            Ok(reply) => reply,
            Err(e) => {
                self.requests.lock().remove(&id);
                *completions.0.lock() -= 1;
                completions.1.notify_all();
                return Err(map_scheduler_err(e));
            }
        };
        let requests = self.requests.clone();
        self.engine.runtime_handle().spawn(async move {
            let outcome = reply
                .await
                .unwrap_or_else(|_| SyscallOutcome::error(503, "Scheduler stopped"));
            requests.lock().remove(&id);
            let _ = tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    if let Err(error) =
                        finish.call1(py, (syscall, outcome.status_code, outcome.error))
                    {
                        error.write_unraisable(py, Some(finish.bind(py)));
                    }
                });
            })
            .await;
            *completions.0.lock() -= 1;
            completions.1.notify_all();
        });
        Ok(())
    }
}
