use aios_storage::context_store::{ContextStore, Error, IndexChange, Result, Writer};
use pyo3::exceptions::{PyKeyError, PyPermissionError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[cfg(target_os = "linux")]
mod shared;

#[cfg(target_os = "linux")]
pub fn register_shared(module: &Bound<'_, PyModule>) -> PyResult<()> {
    shared::register(module)
}

fn python_error(py: Python<'_>, e: Error) -> PyErr {
    match e {
        Error::Missing(s) => PyKeyError::new_err(s),
        Error::Denied(s) => PyPermissionError::new_err(s),
        Error::Invalid(s) => PyValueError::new_err(s),
        Error::Io(e) => e.into(),
        Error::Sqlite(e) => match py
            .import("sqlite3")
            .and_then(|m| m.getattr("OperationalError")?.call1((e.to_string(),)))
        {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        },
        Error::Hook(e) => match e.downcast::<PyErr>() {
            Ok(original) => *original,
            Err(other) => PyRuntimeError::new_err(other.to_string()),
        },
    }
}

fn write_with<T>(
    callback: Option<Py<PyAny>>,
    op: impl FnOnce(Writer<'_>) -> Result<T>,
) -> Result<T> {
    if let Some(callback) = callback {
        op(Some(&mut |changes: &[IndexChange]| {
            Python::attach(|py| {
                callback
                    .call1(py, (changes.to_vec(),))
                    .map(|_| ())
                    .map_err(|e| Error::Hook(Box::new(e)))
            })
        }))
    } else {
        op(None)
    }
}

/// Content-addressed context storage. Python supplies canonical bytes and optional
/// transaction/unlink adapters when an application overrides the persistence seam.
#[pyclass(frozen)]
pub struct NativeContextStore {
    store: Mutex<ContextStore>,
    #[cfg(target_os = "linux")]
    shared_put: bool,
}

impl NativeContextStore {
    fn run<T: Send>(
        &self,
        py: Python<'_>,
        op: impl FnOnce(&mut ContextStore) -> Result<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let mut store = self
                .store
                .lock()
                .map_err(|_| Error::Invalid("Context store lock poisoned".into()))?;
            op(&mut store)
        })
        .map_err(|e| python_error(py, e))
    }
}

#[pymethods]
impl NativeContextStore {
    #[new]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        gzip_threshold: usize,
        capacity: usize,
        persistent: bool,
    ) -> PyResult<Self> {
        let store = py
            .detach(|| ContextStore::open(&path, gzip_threshold, capacity, persistent))
            .map_err(|e| python_error(py, e))?;
        Ok(Self {
            store: Mutex::new(store),
            #[cfg(target_os = "linux")]
            shared_put: std::env::var_os("AIOS_NN_SHARED_PUT").is_some_and(|v| v == "1"),
        })
    }

    #[pyo3(signature=(owner, raw, authorized, tags, writer=None))]
    fn put(
        &self,
        py: Python<'_>,
        owner: String,
        raw: &Bound<'_, PyAny>,
        authorized: Vec<String>,
        tags: Vec<String>,
        writer: Option<Py<PyAny>>,
    ) -> PyResult<String> {
        // Keep the exact immutable bytes object alive while the detached
        // operation borrows its contents. Other sequences retain Vec extraction.
        #[cfg(target_os = "linux")]
        if self.shared_put {
            if let Ok(bytes) = raw.cast_exact::<PyBytes>() {
                let data = bytes.as_bytes();
                return self.run(py, |store| {
                    write_with(writer, |hook| {
                        store.put_shared(&owner, data, &authorized, &tags, hook)
                    })
                });
            }
        }
        let raw = raw.extract::<Vec<u8>>()?;
        self.run(py, |store| {
            write_with(writer, |hook| {
                store.put(&owner, raw, &authorized, &tags, hook)
            })
        })
    }

    fn get<'py>(
        &self,
        py: Python<'py>,
        id: String,
        reader: String,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let raw = self.run(py, |store| store.get(&id, &reader))?;
        Ok(PyBytes::new(py, &raw))
    }

    #[cfg(target_os = "linux")]
    fn share(
        &self,
        py: Python<'_>,
        id: String,
        reader: String,
    ) -> PyResult<shared::NativeSharedContext> {
        self.run(py, |store| store.shared_arena(&id, &reader))
            .map(shared::NativeSharedContext::local)
    }

    fn budget_view(
        &self,
        py: Python<'_>,
        id: String,
        reader: String,
        budget: usize,
    ) -> PyResult<(String, usize, usize, bool)> {
        let view = self.run(py, |store| store.budget_view(&id, &reader, budget))?;
        let view_bytes = view.content.len();
        Ok((view.content, view.raw_bytes, view_bytes, view.truncated))
    }

    fn read_page(
        &self,
        py: Python<'_>,
        id: String,
        reader: String,
        start: usize,
        limit: usize,
    ) -> PyResult<(String, usize, bool)> {
        self.run(py, |store| store.read_page(&id, &reader, start, limit))
    }

    #[pyo3(signature=(ids, grantor, target, retain, writer=None))]
    fn grant(
        &self,
        py: Python<'_>,
        ids: Vec<String>,
        grantor: String,
        target: String,
        retain: bool,
        writer: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        self.run(py, |store| {
            write_with(writer, |hook| {
                store.grant(&ids, &grantor, &target, retain, hook)
            })
        })
    }

    fn held(&self, py: Python<'_>, agent: String) -> PyResult<Vec<String>> {
        self.run(py, |store| Ok(store.held(&agent)))
    }

    #[pyo3(signature=(id, agent=None, writer=None, unlink=None))]
    fn delete(
        &self,
        py: Python<'_>,
        id: String,
        agent: Option<String>,
        writer: Option<Py<PyAny>>,
        unlink: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        self.run(py, |store| {
            write_with(writer, |hook| {
                if let Some(callback) = unlink {
                    let mut remove = |path: &Path| {
                        Python::attach(|py| {
                            callback
                                .call1(py, (path.to_path_buf(),))
                                .map(|_| ())
                                .map_err(|e| Error::Hook(Box::new(e)))
                        })
                    };
                    store.delete(&id, agent.as_deref(), hook, Some(&mut remove))
                } else {
                    store.delete(&id, agent.as_deref(), hook, None)
                }
            })
        })
    }

    fn metadata(&self, py: Python<'_>) -> PyResult<String> {
        self.run(py, |store| Ok(store.metadata().to_string()))
    }

    fn stats(&self, py: Python<'_>) -> PyResult<String> {
        self.run(py, |store| Ok(store.stats()?.to_string()))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |store| {
            store.close();
            Ok(())
        })
    }
}
