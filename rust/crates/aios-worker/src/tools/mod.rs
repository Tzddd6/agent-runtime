//! Native tool implementations executed inside `aios-worker`. OWNER: worker-tools
//!
//! The four native operations mirror `aios/tool/worker.py` byte for byte on the
//! result documents they emit, while closing the Python implementation's
//! unbounded-power denial of service hole (`ast.Pow`) and keeping `web.fetch`
//! strictly on validated public HTTPS endpoints (see `docs` contract §8).

pub mod arith;
pub mod load;
pub mod text;
pub mod web;

use aios_proto::Operation;
use serde_json::{Map, Value};

pub use arith::math_calculate;
pub use load::runtime_load;
pub use text::text_stats;
pub use web::web_fetch;

/// Errors a native tool may raise.
///
/// The variant names are part of the crate contract; the resident protocol
/// rewrites them into the Python exception vocabulary via
/// [`ToolError::python_message`].
#[derive(Debug, thiserror::Error)]
pub enum ToolError {
    /// A parameter was missing, malformed or outside its bounded envelope.
    #[error("invalid parameters: {0}")]
    Invalid(String),
    /// The operation is not implemented by the native worker.
    #[error("unsupported operation: {0}")]
    Unsupported(String),
    /// A DNS, transport or TLS failure while performing a public read.
    #[error("network failure: {0}")]
    Network(String),
    /// A request or response document exceeded its hard byte cap.
    #[error("payload too large")]
    TooLarge,
}

impl ToolError {
    /// Render the error the way Python's `_worker_main` renders an exception
    /// (`f"{type(exc).__name__}: {exc}"`) so both backends emit one vocabulary.
    #[must_use]
    pub fn python_message(&self) -> String {
        match self {
            ToolError::Invalid(message) | ToolError::Unsupported(message) => {
                format!("ValueError: {message}")
            }
            ToolError::Network(message) => format!("ValueError: {message}"),
            ToolError::TooLarge => "ValueError: payload too large".to_owned(),
        }
    }
}

/// Execute one operation that the native worker owns.
///
/// # Errors
/// Returns [`ToolError::Unsupported`] for `project.test` / `project.patch_check`
/// (those run through the Python engineering runner, never through this crate)
/// and propagates the tool-specific validation failures.
pub fn execute(operation: Operation, parameters: &Value) -> Result<Value, ToolError> {
    match operation {
        Operation::MathCalculate => math_calculate(parameters),
        Operation::TextStats => text_stats(parameters),
        Operation::RuntimeLoad => runtime_load(parameters),
        Operation::WebFetch => web_fetch(parameters),
        Operation::ProjectTest | Operation::ProjectPatchCheck => {
            Err(ToolError::Unsupported(format!(
                "{} is executed by the Python engineering runner, not the native worker",
                operation.as_str()
            )))
        }
    }
}

/// Execute one operation addressed by its dotted wire name.
///
/// # Errors
/// Returns [`ToolError::Unsupported`] when the name is not in the allowlist and
/// propagates [`execute`]'s errors otherwise.
pub fn execute_named(name: &str, parameters: &Value) -> Result<Value, ToolError> {
    let operation = Operation::parse(name)
        .ok_or_else(|| ToolError::Unsupported(format!("unknown isolated operation: {name}")))?;
    execute(operation, parameters)
}

/// Borrow the parameters as a JSON object.
///
/// `Value::Null` is treated as an empty object because the resident protocol
/// defaults `params` to `{}`; every other non-object payload is rejected the
/// way Python's `dict.get` would fail on a non-mapping.
pub(crate) fn parameters_object(
    parameters: &Value,
) -> Result<Option<&Map<String, Value>>, ToolError> {
    match parameters {
        Value::Object(map) => Ok(Some(map)),
        Value::Null => Ok(None),
        _ => Err(ToolError::Invalid(
            "parameters must be a JSON object".to_owned(),
        )),
    }
}

/// Build the Python-compatible "invalid parameters" tool error.
pub(crate) fn invalid(message: impl Into<String>) -> ToolError {
    ToolError::Invalid(message.into())
}
