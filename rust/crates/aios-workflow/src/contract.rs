//! Declarative result contract validation for workflow tasks.

use serde_json::Value;

/// Returns whether a JSON value is truthy under Python semantics.
fn is_truthy(val: &Value) -> bool {
    match val {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i != 0
            } else if let Some(u) = n.as_u64() {
                u != 0
            } else {
                n.as_f64().is_some_and(|f| f != 0.0)
            }
        }
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
    }
}

/// Validates task output against an optional declarative result contract.
///
/// Matches Python `aios.scheduler.workflow_engine.validate_contract` error strings.
pub fn validate_contract(output: &Value, contract: Option<&Value>) -> Result<(), String> {
    let Some(contract_val) = contract else {
        return Ok(());
    };
    if !is_truthy(contract_val) {
        return Ok(());
    }
    let Some(contract_obj) = contract_val.as_object() else {
        return Ok(());
    };

    if contract_obj.get("non_empty").is_some_and(is_truthy) {
        let empty = match output {
            Value::Null => true,
            Value::String(s) => s.is_empty(),
            Value::Object(m) => m.is_empty(),
            Value::Array(a) => a.is_empty(),
            Value::Bool(_) | Value::Number(_) => false,
        };
        if empty {
            return Err("Contract violation: result must be non-empty".to_string());
        }
    }

    let check_dict = contract_obj.get("type").and_then(Value::as_str) == Some("dict")
        || contract_obj.get("required_keys").is_some_and(is_truthy);

    if check_dict {
        let owned_parsed: Option<Value>;
        let target: &Value = if let Some(raw) = output.as_str() {
            let parsed: Value = serde_json::from_str(raw)
                .map_err(|_| "Contract violation: output is not valid JSON object".to_string())?;
            owned_parsed = Some(parsed);
            owned_parsed.as_ref().unwrap_or(output)
        } else {
            output
        };

        let Some(obj) = target.as_object() else {
            return Err("Contract violation: output must be a dictionary/JSON object".to_string());
        };

        if let Some(req_keys) = contract_obj.get("required_keys").and_then(Value::as_array) {
            for key_val in req_keys {
                let req_key = match key_val.as_str() {
                    Some(s) => s.to_string(),
                    None => key_val.to_string(),
                };
                let missing_or_empty = match obj.get(&req_key) {
                    None => true,
                    Some(Value::Null) => true,
                    Some(Value::String(s)) => s.is_empty(),
                    Some(_) => false,
                };
                if missing_or_empty {
                    return Err(format!(
                        "Contract violation: missing or empty required key '{req_key}'"
                    ));
                }
            }
        }
    }

    Ok(())
}
