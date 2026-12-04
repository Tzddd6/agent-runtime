use aios_web::engineering::{self, DeliveryInput, SourceTree};
use pyo3::{exceptions::PyValueError, prelude::*, types::PyBytes};
use serde_json::Value;

fn invalid(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyfunction]
fn compute_tree_sha256(py: Python<'_>, files: SourceTree) -> String {
    py.detach(|| engineering::compute_tree_sha256(&files))
}

#[pyfunction]
fn sanitize_context_for_model(py: Python<'_>, raw: &str) -> PyResult<String> {
    py.detach(|| {
        let value = serde_json::from_str(raw).map_err(invalid)?;
        Ok(engineering::sanitize_context_for_model(&value).to_string())
    })
}

#[pyfunction]
fn build_delivery_zip_bytes<'py>(
    py: Python<'py>,
    workflow_id: &str,
    project: &str,
    source_sha256: &str,
    files: SourceTree,
    report_json: &str,
) -> PyResult<(Bound<'py, PyBytes>, String)> {
    let (bytes, metadata) = py.detach(|| {
        let report: Value = serde_json::from_str(report_json).map_err(invalid)?;
        let unified_diff = report["unified_diff"]
            .as_str()
            .ok_or_else(|| invalid("Missing unified diff string"))?;
        let tests_intact = report["tests_intact"]
            .as_bool()
            .ok_or_else(|| invalid("Missing tests_intact flag"))?;
        let public_test = match &report["public_test"] {
            Value::Null => None,
            Value::String(source) => Some(source.as_str()),
            _ => return Err(invalid("Public test must be a string or null")),
        };
        let input = DeliveryInput {
            workflow_id,
            project,
            source_sha256,
            files: &files,
            public_test,
            unified_diff,
            public: &report["public"],
            heldout: &report["heldout"],
            tests_intact,
        };
        engineering::build_delivery_zip_bytes(&input).map_err(invalid)
    })?;
    Ok((PyBytes::new(py, &bytes), metadata.to_string()))
}

#[pyfunction]
fn verify_delivery_zip_bytes(
    py: Python<'_>,
    raw: &[u8],
    expected_source_sha256: &str,
    multi_file: bool,
) -> PyResult<String> {
    py.detach(|| {
        engineering::verify_delivery_zip_bytes(raw, expected_source_sha256, multi_file)
            .map(|report| report.to_string())
            .map_err(invalid)
    })
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(compute_tree_sha256, module)?)?;
    module.add_function(wrap_pyfunction!(sanitize_context_for_model, module)?)?;
    module.add_function(wrap_pyfunction!(build_delivery_zip_bytes, module)?)?;
    module.add_function(wrap_pyfunction!(verify_delivery_zip_bytes, module)?)
}
