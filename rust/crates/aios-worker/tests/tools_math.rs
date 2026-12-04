//! Contract tests for the native `math.calculate` tool. OWNER: worker-tools

use aios_proto::Operation;
use aios_worker::tools::{execute, execute_named, math_calculate};
use serde_json::json;

#[test]
fn contract_examples_return_json_integers() {
    assert_eq!(
        math_calculate(&json!({ "expression": "(10+5)*2" })).unwrap(),
        json!({ "result": 30 })
    );
    assert_eq!(
        execute(Operation::MathCalculate, &json!({ "expression": "6*7" })).unwrap(),
        json!({ "result": 42 })
    );
    let document = execute_named("math.calculate", &json!({ "expression": "6*7" })).unwrap();
    assert_eq!(document["result"], 42);
    // The result must be a JSON integer, not `42.0`.
    assert!(document["result"].is_i64());
    assert_eq!(
        serde_json::to_string(&document).unwrap(),
        r#"{"result":42}"#
    );
}

#[test]
fn decimals_parentheses_and_unary_minus_work() {
    assert_eq!(
        math_calculate(&json!({ "expression": "-(3+4)*2" })).unwrap(),
        json!({ "result": -14 })
    );
    assert_eq!(
        math_calculate(&json!({ "expression": "2**-1" })).unwrap(),
        json!({ "result": 0.5 })
    );
    assert_eq!(
        math_calculate(&json!({ "expression": "10/2" })).unwrap(),
        json!({ "result": 5.0 })
    );
    let third = math_calculate(&json!({ "expression": "1/3" })).unwrap();
    let value = third["result"].as_f64().unwrap();
    assert!((value - 1.0 / 3.0).abs() < 1e-15);
    assert_eq!(
        math_calculate(&json!({ "expression": "2**10" })).unwrap(),
        json!({ "result": 1024 })
    );
    assert_eq!(
        math_calculate(&json!({ "expression": "-2**2" })).unwrap(),
        json!({ "result": -4 })
    );
}

#[test]
fn unbounded_power_dos_is_rejected() {
    for expression in ["2**64", "2**65", "2**1024", "9**99", "10**400"] {
        let error = math_calculate(&json!({ "expression": expression })).unwrap_err();
        assert!(
            error.to_string().contains("invalid parameters"),
            "{expression}"
        );
    }
    // A float result above the finite cap is rejected as well.
    assert!(math_calculate(&json!({ "expression": "1e308*10" })).is_err());
}

#[test]
fn invalid_expressions_are_rejected() {
    for expression in [
        "abc",
        "__import__('os')",
        "() => 1",
        "1+",
        "(1+2",
        "1/0",
        "1%0",
        "7--",
        "import os",
        "0x10",
        "1e",
    ] {
        assert!(
            math_calculate(&json!({ "expression": expression })).is_err(),
            "{expression} should be rejected"
        );
    }
}

#[test]
fn expression_length_and_type_are_bounded() {
    let too_long = "1+".repeat(129) + "1";
    assert!(math_calculate(&json!({ "expression": too_long })).is_err());
    assert!(math_calculate(&json!({ "expression": 42 })).is_err());
    // Missing expression follows Python's `parameters.get("expression", "0")`.
    assert_eq!(math_calculate(&json!({})).unwrap(), json!({ "result": 0 }));
}

#[test]
fn unknown_and_python_only_operations_are_rejected() {
    assert!(execute_named("math.eval", &json!({})).is_err());
    assert!(execute(Operation::ProjectTest, &json!({})).is_err());
    assert!(execute(Operation::ProjectPatchCheck, &json!({})).is_err());
}
