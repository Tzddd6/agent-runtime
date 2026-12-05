use aios_storage::{
    chat_store::ChatStore,
    intent_router,
    job_store::{JobLayout, JobStore},
    lsfs::Lsfs,
};
use pyo3::{exceptions::PyValueError, prelude::*};
use serde_json::Value;
use std::{io, path::PathBuf};

fn parse(text: &str) -> PyResult<Value> {
    serde_json::from_str(text).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn error(e: io::Error) -> PyErr {
    if e.kind() == io::ErrorKind::InvalidData {
        PyValueError::new_err(e.to_string())
    } else {
        e.into()
    }
}

#[pyclass(module = "_aios_native")]
struct NativeChatStore(ChatStore);

#[pymethods]
impl NativeChatStore {
    #[new]
    fn new(py: Python<'_>, root: PathBuf) -> PyResult<Self> {
        py.detach(|| ChatStore::open(&root))
            .map(Self)
            .map_err(error)
    }
    fn read(&self, py: Python<'_>, key: &str) -> PyResult<String> {
        py.detach(|| self.0.read(key).map(|v| v.to_string()))
            .map_err(error)
    }
    fn save(&self, py: Python<'_>, raw: &str) -> PyResult<()> {
        let chat = py.detach(|| parse(raw))?;
        py.detach(|| self.0.save(&chat)).map_err(error)
    }
    fn listing(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| self.0.listing().map(|v| Value::Array(v).to_string()))
            .map_err(error)
    }
    fn intent(
        &self,
        py: Python<'_>,
        key: &str,
        request: &str,
        raw: &str,
        job: &str,
    ) -> PyResult<(String, String, bool)> {
        let signature = py.detach(|| parse(raw))?;
        let job_id = py.detach(|| parse(job))?;
        py.detach(|| {
            self.0
                .intent(key, request, &signature, &job_id)
                .map(|(chat, turn, duplicate)| (chat.to_string(), turn.to_string(), duplicate))
        })
        .map_err(error)
    }
    fn update(&self, py: Python<'_>, key: &str, request: &str, raw: &str) -> PyResult<String> {
        let changes = py.detach(|| parse(raw))?;
        py.detach(|| self.0.update(key, request, &changes).map(|v| v.to_string()))
            .map_err(error)
    }
}

#[pyclass(module = "_aios_native")]
struct NativeJobStore(JobStore);

#[pymethods]
impl NativeJobStore {
    #[new]
    fn new(root: PathBuf, flat: bool) -> PyResult<Self> {
        let layout = if flat {
            JobLayout::Console
        } else {
            JobLayout::Index
        };
        JobStore::open(&root, layout).map(Self).map_err(error)
    }
    fn load(&self, py: Python<'_>, limit: usize) -> PyResult<String> {
        py.detach(|| self.0.load(limit).map(|v| Value::Array(v).to_string()))
            .map_err(error)
    }
    fn save(&self, py: Python<'_>, raw: &str) -> PyResult<()> {
        let job = py.detach(|| parse(raw))?;
        py.detach(|| self.0.save(&job)).map_err(error)
    }
}

#[pyclass(module = "_aios_native")]
struct NativeLsfs(Lsfs);

#[pymethods]
impl NativeLsfs {
    #[new]
    fn new(root: PathBuf) -> PyResult<Self> {
        Lsfs::open(&root).map(Self).map_err(error)
    }
    fn resolve(&self, path: &str) -> PyResult<PathBuf> {
        self.0.resolve(path).map_err(error)
    }
    fn execute(&self, py: Python<'_>, op: &str, raw: &str) -> PyResult<String> {
        let params = py.detach(|| parse(raw))?;
        py.detach(|| self.0.execute(op, &params).map(|v| v.to_string()))
            .map_err(error)
    }
}

#[pyfunction]
fn route_storage_prompt(text: &str) -> (String, String) {
    let (op, params) = intent_router::route(text);
    (op.to_owned(), params.to_string())
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<NativeChatStore>()?;
    module.add_class::<NativeJobStore>()?;
    module.add_class::<NativeLsfs>()?;
    module.add_function(wrap_pyfunction!(route_storage_prompt, module)?)
}
