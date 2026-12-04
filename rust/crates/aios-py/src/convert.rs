//! Minimal `serde_json::Value` <-> Python object conversions.
//!
//! The workspace `pyo3` dependency is built with `default-features = false`, so
//! the optional `serde` integration is not available. Every document that
//! crosses the boundary here is small (limits, telemetry, receipts, worker
//! protocol responses), so a direct conversion is both cheap and dependency
//! free.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use pyo3::IntoPyObjectExt;
use serde_json::{Map, Value};

/// Convert a Python object into a JSON value using Python's own type rules.
///
/// Tuples become JSON arrays (the worker protocol never sends tuples, but the
/// facade occasionally hands over one for receipts).
pub(crate) fn py_to_json(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    if value.is_none() {
        return Ok(Value::Null);
    }
    if value.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(value.extract::<bool>()?));
    }
    if value.is_instance_of::<PyInt>() {
        if let Ok(signed) = value.extract::<i64>() {
            return Ok(Value::from(signed));
        }
        if let Ok(unsigned) = value.extract::<u64>() {
            return Ok(Value::from(unsigned));
        }
        return Ok(Value::String(value.str()?.to_string_lossy().into_owned()));
    }
    if value.is_instance_of::<PyFloat>() {
        return Ok(Value::from(value.extract::<f64>()?));
    }
    if value.is_instance_of::<PyString>() {
        return Ok(Value::String(value.str()?.to_string_lossy().into_owned()));
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        let mut object = Map::with_capacity(dict.len());
        for (key, item) in dict.iter() {
            // JSON object keys are strings; non-string Python keys are
            // normalised through `str()` exactly like `json.dumps` does.
            let key = key.str()?.to_string_lossy().into_owned();
            object.insert(key, py_to_json(&item)?);
        }
        return Ok(Value::Object(object));
    }
    if let Ok(list) = value.cast::<PyList>() {
        let mut items = Vec::with_capacity(list.len());
        for item in list.iter() {
            items.push(py_to_json(&item)?);
        }
        return Ok(Value::Array(items));
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        let mut items = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            items.push(py_to_json(&item)?);
        }
        return Ok(Value::Array(items));
    }
    Err(PyValueError::new_err(format!(
        "unsupported native boundary value: {}",
        value
            .get_type()
            .name()
            .map(|name| name.to_string())
            .unwrap_or_else(|_| "<unknown>".to_owned())
    )))
}

/// Convert a JSON value into a regular Python object graph.
pub(crate) fn json_to_py(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(flag) => flag.into_py_any(py)?,
        Value::Number(number) => {
            if let Some(signed) = number.as_i64() {
                signed.into_py_any(py)?
            } else if let Some(unsigned) = number.as_u64() {
                unsigned.into_py_any(py)?
            } else {
                number.as_f64().unwrap_or(f64::NAN).into_py_any(py)?
            }
        }
        Value::String(text) => text.as_str().into_py_any(py)?,
        Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(json_to_py(py, item)?)?;
            }
            list.into_py_any(py)?
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (key, item) in map {
                dict.set_item(key.as_str(), json_to_py(py, item)?)?;
            }
            dict.into_py_any(py)?
        }
    })
}

/// Read a required string-ish field (`str` only, `missing` 鈫?`None`).
pub(crate) fn dict_str(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<String>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(value) if value.is_none() => Ok(None),
        Some(value) => Ok(Some(value.extract::<String>()?)),
    }
}

/// Read an unsigned integer from a JSON document.
pub(crate) fn json_u64(value: &Value, field: &str) -> PyResult<u64> {
    match value {
        Value::Number(number) => {
            if let Some(unsigned) = number.as_u64() {
                Ok(unsigned)
            } else if let Some(signed) = number.as_i64() {
                u64::try_from(signed).map_err(|_| {
                    PyValueError::new_err(format!("{field} must be a non-negative integer"))
                })
            } else {
                Err(PyValueError::new_err(format!(
                    "{field} must be a non-negative integer"
                )))
            }
        }
        _ => Err(PyValueError::new_err(format!(
            "{field} must be a non-negative integer"
        ))),
    }
}
