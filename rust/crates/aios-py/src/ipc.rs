use aios_ipc::{Envelope, Error, Mailboxes, Message};
use pyo3::{
    exceptions::{PyPermissionError, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyBytes, PyDict},
};
use std::collections::HashMap;

#[pyclass]
struct NativeMailbox(Mailboxes);

fn as_dict<'py>(py: Python<'py>, msg: Message) -> PyResult<Bound<'py, PyDict>> {
    let item = PyDict::new(py);
    let receipt = &msg.receipt;
    item.set_item("request_id", &receipt.request_id)?;
    item.set_item("message_id", &receipt.message_id)?;
    item.set_item("sender", &receipt.sender)?;
    item.set_item("recipient", &receipt.recipient)?;
    item.set_item("context_refs", &receipt.refs)?;
    item.set_item("created_at", receipt.created_at)?;
    item.set_item("payload", PyBytes::new(py, &msg.payload))?;
    if !receipt.payload_layout.is_empty() {
        item.set_item("_layout", PyBytes::new(py, &receipt.payload_layout))?;
    }
    item.set_item("acked", msg.acked)?;
    item.set_item("delivery_count", msg.deliveries)?;
    Ok(item)
}

#[pymethods]
impl NativeMailbox {
    #[new]
    fn new() -> Self {
        Self(Mailboxes::default())
    }
    fn issue(&self, user: &str, token: String) {
        self.0.issue(user, token);
    }
    fn revoke(&self, user: &str) {
        self.0.revoke(user);
    }
    fn verify(&self, user: &str, token: Option<&str>) -> PyResult<()> {
        self.0
            .verify(user, token)
            .map_err(PyPermissionError::new_err)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (sender, recipient, payload, request_id, refs, token, capacity, grant, layout))]
    fn send<'py>(
        &self,
        py: Python<'py>,
        sender: String,
        recipient: String,
        payload: Vec<u8>,
        request_id: String,
        refs: Vec<String>,
        token: Option<String>,
        capacity: usize,
        grant: Option<Py<PyAny>>,
        layout: Vec<u8>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let input = Envelope {
            sender,
            recipient,
            payload: payload.into(),
            payload_layout: layout.into(),
            request_id,
            refs,
        };
        let msg = py
            .detach(|| {
                self.0.send(input, token.as_deref(), capacity, || {
                    if let Some(callback) = grant {
                        Python::attach(|py| callback.call0(py).map(|_| ()))?;
                    }
                    Ok(())
                })
            })
            .map_err(|e| match e {
                Error::Delegate(err) => err,
                Error::Permission(message) => PyPermissionError::new_err(message),
                Error::Conflict(message) => PyValueError::new_err(message),
                Error::Full(message) => PyRuntimeError::new_err(message),
            })?;
        as_dict(py, msg)
    }
    fn receive<'py>(
        &self,
        py: Python<'py>,
        recipient: &str,
        limit: usize,
        include_unacked: bool,
        token: Option<&str>,
    ) -> PyResult<Vec<Bound<'py, PyDict>>> {
        py.detach(|| self.0.receive(recipient, limit, include_unacked, token))
            .map_err(PyPermissionError::new_err)?
            .into_iter()
            .map(|msg| as_dict(py, msg))
            .collect()
    }
    fn ack(
        &self,
        py: Python<'_>,
        recipient: &str,
        id: &str,
        token: Option<&str>,
    ) -> PyResult<bool> {
        py.detach(|| self.0.ack(recipient, id, token))
            .map_err(PyPermissionError::new_err)
    }
    fn snapshot(&self, py: Python<'_>) -> HashMap<String, (usize, usize)> {
        py.detach(|| self.0.snapshot())
    }
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<NativeMailbox>()
}
