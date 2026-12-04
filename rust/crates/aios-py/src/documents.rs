use aios_storage::database::{Result, RuntimeDatabase};
use aios_storage::document_parser;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::Value;
use std::path::PathBuf;

fn invalid(err: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(err.to_string())
}
fn json<T: Into<Value>>(result: Result<T>) -> PyResult<String> {
    Ok(result.map_err(invalid)?.into().to_string())
}

#[pyclass(name = "RuntimeDatabase")]
struct Database(RuntimeDatabase);

#[pymethods]
impl Database {
    fn recover_uploads(&self, py: Python<'_>, root: PathBuf) -> PyResult<()> {
        py.detach(|| self.0.recover_uploads(&root).map_err(invalid))
    }
    #[new]
    fn new(py: Python<'_>, root: PathBuf) -> PyResult<Self> {
        py.detach(|| RuntimeDatabase::open(&root).map(Self).map_err(invalid))
    }
    fn status(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| json(self.0.status()))
    }
    fn attachment(&self, py: Python<'_>, key: &str, owner: &str) -> PyResult<String> {
        py.detach(|| json(self.0.attachment(key, owner)))
    }
    fn attachments_for(&self, py: Python<'_>, owner: &str) -> PyResult<String> {
        py.detach(|| json(self.0.attachments_for(owner)))
    }
    fn save_attachment(&self, py: Python<'_>, row: &str) -> PyResult<()> {
        py.detach(|| {
            self.0
                .save_attachment(&serde_json::from_str(row).map_err(invalid)?)
                .map_err(invalid)
        })
    }
    fn observe(&self, py: Python<'_>, job: &str, data: &str) -> PyResult<()> {
        py.detach(|| self.0.observe(job, data).map_err(invalid))
    }
    fn audit(&self, py: Python<'_>, job: &str, action: &str, decision: &str) -> PyResult<()> {
        py.detach(|| self.0.audit(job, action, decision).map_err(invalid))
    }
    fn recent_audits(&self, py: Python<'_>, limit: i64) -> PyResult<String> {
        py.detach(|| json(self.0.recent_audits(limit)))
    }
    fn init_knowledge(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.0.init_knowledge().map_err(invalid))
    }
    fn list_knowledge(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| json(self.0.list_knowledge()))
    }
    fn read_knowledge(&self, py: Python<'_>, key: &str) -> PyResult<String> {
        py.detach(|| json(self.0.read_knowledge(key)))
    }
    fn save_knowledge(&self, py: Python<'_>, key: &str, value: &str) -> PyResult<String> {
        py.detach(|| {
            json(
                self.0
                    .save_knowledge(key, &serde_json::from_str(value).map_err(invalid)?),
            )
        })
    }
    fn remove_knowledge(&self, py: Python<'_>, key: &str, value: &str) -> PyResult<String> {
        py.detach(|| {
            json(
                self.0
                    .remove_knowledge(key, &serde_json::from_str(value).map_err(invalid)?),
            )
        })
    }
    fn search_knowledge(&self, py: Python<'_>, query: &str, limit: usize) -> PyResult<String> {
        py.detach(|| json(self.0.search_knowledge(query, limit)))
    }
    #[pyo3(signature=(root,owner,name,data,pdf=None))]
    fn upload(
        &self,
        py: Python<'_>,
        root: PathBuf,
        owner: &str,
        name: &str,
        data: &[u8],
        pdf: Option<&str>,
    ) -> PyResult<String> {
        py.detach(|| {
            json(self.0.upload(
                &root,
                owner,
                name,
                data.to_vec(),
                pdf.map(serde_json::from_str).transpose().map_err(invalid)?,
            ))
        })
    }
    fn read_file<'py>(
        &self,
        py: Python<'py>,
        root: PathBuf,
        key: &str,
        owner: &str,
    ) -> PyResult<(String, Bound<'py, PyBytes>)> {
        let (row, bytes) =
            py.detach(|| self.0.read_attachment(&root, key, owner).map_err(invalid))?;
        Ok((row.to_string(), PyBytes::new(py, &bytes)))
    }
}

#[pyfunction]
fn parse_docx(py: Python<'_>, data: &[u8]) -> PyResult<(String, bool)> {
    py.detach(|| document_parser::docx_text(data).map_err(invalid))
}
#[pyfunction]
fn pdf_text(py: Python<'_>, path: PathBuf) -> PyResult<Option<String>> {
    py.detach(|| document_parser::pdf_text(&path).map_err(invalid))
}
#[pyfunction]
fn document_result(py: Python<'_>, text: &str, truncated: bool, pdf: bool) -> PyResult<String> {
    py.detach(|| json(document_parser::document_result(text, truncated, pdf)))
}
pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Database>()?;
    module.add_function(wrap_pyfunction!(parse_docx, module)?)?;
    module.add_function(wrap_pyfunction!(pdf_text, module)?)?;
    module.add_function(wrap_pyfunction!(document_result, module)?)?;
    Ok(())
}
