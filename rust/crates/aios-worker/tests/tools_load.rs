//! Contract tests for the native `runtime.load` tool. OWNER: worker-tools

use std::time::Instant;

use aios_worker::tools::{execute_named, runtime_load};
use serde_json::json;

#[test]
fn produces_python_shaped_float_document() {
    let started = Instant::now();
    let document = runtime_load(&json!({ "seconds": 0.05 })).unwrap();
    let elapsed = started.elapsed().as_secs_f64();

    let wall = document["wall_seconds"].as_f64().unwrap();
    let cpu = document["cpu_seconds"].as_f64().unwrap();
    assert!(document["wall_seconds"].is_f64());
    assert!(document["cpu_seconds"].is_f64());
    assert!(
        wall >= 0.05,
        "wall_seconds {wall} must cover the requested load"
    );
    assert!(cpu >= 0.0, "cpu_seconds {cpu} must be non-negative");
    assert!(
        wall <= elapsed + 1.0,
        "wall_seconds {wall} vs elapsed {elapsed}"
    );
}

#[test]
fn memory_allocation_is_touched_and_bounded() {
    let document = runtime_load(&json!({ "seconds": 0.01, "memory_mib": 8 })).unwrap();
    assert!(document["wall_seconds"].as_f64().unwrap() >= 0.01);

    // The default is a zero-MiB allocation (matching Python's `memory_mib=0`).
    assert!(runtime_load(&json!({ "seconds": 0.01 })).is_ok());
    assert!(runtime_load(&json!({ "seconds": 0.01, "memory_mib": 0 })).is_ok());
}

#[test]
fn bounds_reject_out_of_envelope_parameters() {
    for parameters in [
        json!({ "seconds": 0 }),
        json!({ "seconds": -1 }),
        json!({ "seconds": 3.5 }),
        json!({ "seconds": "1" }),
        json!({ "seconds": true }),
        json!({ "seconds": 1, "memory_mib": 65 }),
        json!({ "seconds": 1, "memory_mib": -1 }),
        json!({ "seconds": 1, "memory_mib": 8.0 }),
        json!({ "seconds": 1, "memory_mib": "8" }),
        json!({ "seconds": 1, "memory_mib": true }),
    ] {
        assert!(
            runtime_load(&parameters).is_err(),
            "{parameters} must be rejected"
        );
    }
}

#[test]
fn operation_name_is_dispatched() {
    let document = execute_named("runtime.load", &json!({ "seconds": 0.02 })).unwrap();
    assert!(document["wall_seconds"].as_f64().unwrap() >= 0.02);
}
