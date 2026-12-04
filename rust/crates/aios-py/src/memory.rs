use aios_memory::{Changes, MemoryStore, Note, NoteEdit, WriteBarrier};
use pyo3::{exceptions::PyValueError, prelude::*, types::PyDict};
use std::time::Duration;

type UpdatedNotes = (Vec<String>, Vec<String>);
fn changes(c: Changes) -> UpdatedNotes {
    (c.removed, c.changed.into_iter().collect())
}

#[pyclass]
struct MemoryIndex(MemoryStore);

#[pymethods]
impl MemoryIndex {
    #[new]
    fn new(limit: usize, k: usize) -> Self {
        Self(MemoryStore::new(limit, k))
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        id: String,
        content: String,
        user: String,
        agent: String,
        shared: bool,
        keywords: Vec<String>,
        tags: Vec<String>,
        wall: f64,
        access: u64,
        threshold: f64,
        max_links: usize,
    ) -> PyResult<UpdatedNotes> {
        let n = Note::new(
            id, content, user, agent, shared, keywords, tags, wall, access,
        );
        self.0
            .add(n, threshold, max_links)
            .map(changes)
            .map_err(PyValueError::new_err)
    }

    fn update(
        &mut self,
        id: &str,
        content: String,
        wall: f64,
        access: u64,
    ) -> PyResult<UpdatedNotes> {
        self.0
            .update(id, content, wall, access)
            .map(changes)
            .map_err(PyValueError::new_err)
    }
    fn remove(&mut self, id: &str) -> UpdatedNotes {
        changes(self.0.remove(id))
    }
    fn clear(&mut self, user: &str, agent: &str) -> UpdatedNotes {
        changes(self.0.clear(user, agent))
    }
    fn touch(&mut self, id: &str, access: u64) -> bool {
        self.0.touch(id, access)
    }
    fn edit_handle(
        &mut self,
        id: &str,
        scope: (String, String, bool),
        text: (String, Vec<String>, Vec<String>, String),
        activity: (f64, Vec<f64>, Vec<String>, usize),
    ) -> PyResult<UpdatedNotes> {
        let (user, agent, shared) = scope;
        let (content, keywords, tags, summary) = text;
        let (updated, times, links, evolution) = activity;
        let accesses = times
            .into_iter()
            .map(|seconds| (seconds * 1e9).round() as u64)
            .collect();
        self.0
            .edit_handle(
                id,
                NoteEdit {
                    user,
                    agent,
                    shared,
                    content,
                    keywords,
                    tags,
                    summary,
                    updated,
                    accesses,
                    links,
                    evolution,
                },
            )
            .map(changes)
            .map_err(PyValueError::new_err)
    }
    fn list(&self, user: Option<&str>) -> Vec<String> {
        self.0.list(user)
    }
    #[pyo3(signature = (query, user, agent, k, access))]
    fn search(
        &mut self,
        query: &str,
        user: Option<&str>,
        agent: Option<&str>,
        k: usize,
        access: u64,
    ) -> Vec<String> {
        self.0.search(query, user, agent, k, access)
    }
    fn used_bytes(&self) -> usize {
        self.0.used_bytes()
    }
    fn users(&self) -> Vec<String> {
        self.0.users().iter().cloned().collect()
    }
    fn latest_user(&self) -> Option<String> {
        self.0.latest_user().map(str::to_owned)
    }
    fn history(&self, id: &str) -> PyResult<Vec<f64>> {
        let n = self
            .0
            .note(id)
            .ok_or_else(|| PyValueError::new_err("Memory not found"))?;
        Ok(n.history.iter().map(|&t| t as f64 * 1e-9).collect())
    }
    fn state<'py>(&self, py: Python<'py>, id: &str) -> PyResult<Bound<'py, PyDict>> {
        let n = self
            .0
            .note(id)
            .ok_or_else(|| PyValueError::new_err("Memory not found"))?;
        let d = PyDict::new(py);
        d.set_item("content", &n.content)?;
        d.set_item("keywords", &n.keywords)?;
        d.set_item("tags", &n.tags)?;
        d.set_item("context_summary", &n.summary)?;
        d.set_item("links", &n.links)?;
        d.set_item("evolution_count", n.evolution)?;
        d.set_item("updated_at", n.updated)?;
        d.set_item("access_history", self.history(id)?)?;
        Ok(d)
    }
}

#[pyclass]
struct UserWriteBarrier(WriteBarrier);
#[pymethods]
impl UserWriteBarrier {
    #[new]
    fn new() -> Self {
        Self(WriteBarrier::default())
    }
    fn register(&self, user: &str, token: String) -> u64 {
        self.0.register(user, token)
    }
    fn complete(&self, user: &str, token: &str) {
        self.0.complete(user, token);
    }
    fn sequence(&self, user: &str) -> u64 {
        self.0.sequence(user)
    }
    fn wait(&self, py: Python<'_>, user: String, target: u64, timeout: f64) -> PyResult<bool> {
        let duration = Duration::try_from_secs_f64(timeout.max(0.0))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(py.detach(|| self.0.wait(&user, target, duration)))
    }
}

#[pyfunction]
fn memory_terms(content: &str, limit: usize) -> Vec<String> {
    aios_memory::salient_terms(content, limit)
}

#[pyfunction]
fn memory_context(user: &str, notes: Vec<String>) -> String {
    aios_memory::format_context(user, &notes)
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<MemoryIndex>()?;
    module.add_class::<UserWriteBarrier>()?;
    module.add_function(wrap_pyfunction!(memory_terms, module)?)?;
    module.add_function(wrap_pyfunction!(memory_context, module)?)?;
    Ok(())
}
