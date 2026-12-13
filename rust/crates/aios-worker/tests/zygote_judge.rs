//! Compare the opt-in judge with the cold runner on a delegated Linux host.
//! Uses the same environment and mandatory-test switch as zygote_oneshot.

#![cfg(target_os = "linux")]

use aios_cgroup::SpawnMethod;
use aios_proto::{Operation, ResourceLimits};
use aios_worker::oneshot::OneShotZygoteConfig;
use aios_worker::{ExecutorConfig, LaunchRequest, NativeExecutor};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

fn environment(name: &str) -> Option<std::ffi::OsString> {
    let value = std::env::var_os(name);
    if value.is_none() {
        assert!(
            std::env::var_os("AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED").is_none(),
            "formal judge test requires {name}"
        );
        eprintln!("skipped: {name} is not set");
    }
    value
}

fn config() -> Option<ExecutorConfig> {
    let root = environment("AIOS_TEST_CGROUP_ROOT")?;
    let configured = environment("AIOS_TEST_PYTHON_ZYGOTE")?;
    let configured = configured.to_string_lossy();
    let mut fields = configured.splitn(3, ',');
    let library = PathBuf::from(fields.next().expect("library"));
    let executable = PathBuf::from(fields.next().expect("executable"));
    let project = PathBuf::from(fields.next().expect("project"))
        .canonicalize()
        .expect("project directory");
    assert!(library.is_file() && executable.is_file());
    assert!(project.join("aios/tool/engineering.py").is_file());
    Some(ExecutorConfig {
        cgroup_root: Some(root.into()),
        python: executable.clone(),
        project_root: project.clone(),
        worker_binary: PathBuf::from(env!("CARGO_BIN_EXE_aios-worker")),
        backend: "python".into(),
        env_path: "/usr/bin:/bin".into(),
        oneshot_zygote: Some(OneShotZygoteConfig {
            library,
            executable,
            project,
            judge: true,
            zip: false,
        }),
    })
}

fn reference_fix(config: &ExecutorConfig) -> Value {
    // Load the checkout's own fixture in the test driver only.
    let output = Command::new(&config.python)
        .current_dir(&config.project_root)
        .env_clear()
        .env("AIOS_BACKEND", "python")
        .args(["-B", "-S", "-X", "utf8", "-c"])
        .arg("import json; from aios.tool.engineering import ORDER_SERVICE_REFERENCE_FIX as fix; print(json.dumps(fix))")
        .output()
        .expect("load order fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("reference fix JSON")
}

fn check_suites(result: &mut Value, files: &Value, pass: bool) {
    assert_eq!(result["success"], pass);
    assert_eq!(result["public"]["passed"], 3);
    assert_eq!(result["heldout"]["passed"], if pass { 2 } else { 1 });
    assert_eq!(result["heldout"]["failures"], if pass { 0 } else { 1 });
    assert!(result["heldout"].get("details").is_none());
    assert!(result["heldout"].get("log").is_none());
    assert_eq!(result["workspace_written"], true);
    assert_eq!(result["tests_intact"], true);
    assert_eq!(&result["files"], files);
    assert_eq!(result["source_sha256"].as_str().unwrap().len(), 64);
    assert_eq!(result["source_sha256"], result["tree_sha256"]);
    assert_eq!(result["file_hashes"].as_object().unwrap().len(), 3);
    assert_eq!(result["test_hashes"].as_object().unwrap().len(), 2);

    // Keep all deterministic receipt fields for the cold/warm comparison.
    let public = result["public"].as_object_mut().unwrap();
    public.remove("log"); // unittest wall time
    let public_pid = public.remove("evaluator_pid").unwrap().as_u64().unwrap();
    let heldout = result["heldout"].as_object_mut().unwrap();
    let hidden_pid = heldout.remove("evaluator_pid").unwrap().as_u64().unwrap();
    assert!(public_pid > 0 && hidden_pid > 0);
    assert_ne!(public_pid, hidden_pid);
}

fn exercise(config: ExecutorConfig, fix: &Value, broken: &Value) -> Vec<Value> {
    let warm = config.oneshot_zygote.is_some();
    let cow = std::env::var("AIOS_NN_TEMPLATE_COW").ok().filter(|_| warm);
    let executor = NativeExecutor::new(config).expect("judge executor");
    let attempts = tempfile::tempdir().unwrap();
    let limits = ResourceLimits {
        cpu_milli: 400,
        memory_bytes: 128 * 1024 * 1024,
        pids: 8,
    };
    let mut forbidden = fix.clone();
    forbidden["tests/test_public.py"] = json!("pass");
    let request = |id: usize, files: &Value| LaunchRequest {
        id: format!("{id:032x}"),
        agent: "judge-test".into(),
        operation: Operation::ProjectPatchCheck,
        parameters: json!({"project": "order_service", "files": files}),
        timeout: 15.0,
        directory: attempts.path().join(format!("attempt-{id}")),
    };
    let wait = Duration::from_secs(20);
    if warm {
        let handle = executor
            .launch_experimental(request(1, fix), limits, None, false)
            .expect("deferred judge");
        executor.close_gate_experimental(&handle);
        let exit = executor.wait(&handle, wait);
        let untouched = handle.payload_path().is_file() && !handle.result_path().exists();
        let report = executor.cleanup(&handle).expect("deferred cleanup");
        assert_eq!(report.method, SpawnMethod::ZygoteOneShot);
        assert_eq!(exit.unwrap(), 2, "{}", report.log_tail);
        assert!(untouched);
        assert!(!handle.group_path().exists());
    }
    let mut receipts = Vec::new();
    for (i, (files, expected)) in [
        (fix, Some(true)),
        (broken, Some(false)),
        (&forbidden, None),
        (fix, Some(true)),
    ]
    .into_iter()
    .enumerate()
    {
        let handle = executor
            .launch(request(i + 2, files), limits)
            .expect("launch patch check");
        let exit = executor.wait(&handle, wait);
        let consumed = !handle.payload_path().exists();
        let response = executor.read_profiled_outcome(&handle);
        let report = executor.cleanup(&handle).expect("judge cleanup");
        assert_eq!(
            exit.unwrap(),
            if expected.is_some() { 0 } else { 1 },
            "{}",
            report.log_tail
        );
        assert!(consumed && !handle.group_path().exists());
        if warm {
            assert_eq!(report.method, SpawnMethod::ZygoteOneShot);
        } else {
            assert!(matches!(
                report.method,
                SpawnMethod::CloneInto | SpawnMethod::ProcsWrite
            ));
        }
        let (outcome, timing) = response.expect("identity-checked worker receipt");
        let Some(pass) = expected else {
            assert_eq!(
                outcome.into_result().unwrap_err(),
                "Isolated operation failed"
            );
            assert!(timing.is_none());
            continue;
        };
        let timing = timing.expect("evaluator timing");
        assert_eq!(
            timing["launch_mode"],
            if warm { "zygote_oneshot" } else { "cold_exec" }
        );
        assert_eq!(
            timing.get("template_cow"),
            cow.as_ref().map(|v| json!(v)).as_ref()
        );
        assert_eq!(
            timing["suites"]
                .get("prepared_runner")
                .is_some_and(|value| value == true),
            matches!(cow.as_deref(), Some("prepare" | "both"))
        );
        for key in [
            "launch_cpu_us",
            "judge_cpu_us",
            "children_cpu_us",
            "self_total_cpu_us",
        ] {
            assert!(timing[key].is_u64(), "{key} missing");
        }
        assert_eq!(timing["suites"]["suite_us"].as_array().unwrap().len(), 2);
        let mut result = outcome.into_result().expect("judge result");
        check_suites(&mut result, files, pass);
        receipts.push(result);
    }
    // Preserve executor_native's intentionally buggy single-file project.test.
    let handle = executor
        .launch(
            LaunchRequest {
                operation: Operation::ProjectTest,
                parameters: json!({"project": "pricing"}),
                ..request(6, fix)
            },
            limits,
        )
        .expect("launch pricing project.test");
    let exit = executor.wait(&handle, wait);
    let response = executor.read_profiled_outcome(&handle);
    let report = executor.cleanup(&handle).expect("project.test cleanup");
    assert_eq!(exit.unwrap(), 0, "{}", report.log_tail);
    assert_eq!(report.method == SpawnMethod::ZygoteOneShot, warm);
    assert!(!handle.group_path().exists());
    let (outcome, timing) = response.expect("project.test receipt");
    assert_eq!(
        timing.unwrap()["launch_mode"],
        if warm { "zygote_oneshot" } else { "cold_exec" }
    );
    let pricing = outcome.into_result().expect("project.test result");
    assert_eq!(pricing["project"], "pricing");
    assert_eq!(pricing["success"], false);
    assert_eq!(pricing["public"]["total"], 3);
    assert_eq!(pricing["heldout"]["total"], 3);
    assert_eq!(pricing["source_sha256"].as_str().unwrap().len(), 64);
    receipts.push(pricing);
    executor.close().expect("close judge executor");
    assert_eq!(
        receipts[0], receipts[2],
        "repeat after failure changed the receipt"
    );
    receipts
}

#[test]
fn judge_preserves_cold_receipts_isolation_and_gate() {
    let Some(warm) = config() else { return };
    let fix = reference_fix(&warm);
    let mut broken = fix.clone();
    // A realistic defect invisible to the public tests.
    broken["pricing.py"] = Value::String(fix["pricing.py"].as_str().unwrap().replace(
        "max(0, after_tier - coupon_cents)",
        "after_tier - coupon_cents",
    ));
    assert_ne!(broken, fix);
    let mut cold = warm.clone();
    cold.oneshot_zygote = None;
    let baseline = exercise(cold, &fix, &broken);
    assert_eq!(exercise(warm, &fix, &broken), baseline);
    // Isolate each controller configuration without mutating the test process.
    if std::env::var_os("AIOS_NN_TEMPLATE_COW").is_none() {
        for mode in ["freeze", "prepare", "both"] {
            let status = Command::new(std::env::current_exe().unwrap())
                .args(["--test-threads=1", "--nocapture"])
                .env("AIOS_NN_TEMPLATE_COW", mode)
                .env("AIOS_ZYGOTE_TEST_REQUIRE_DELEGATED", "1")
                .status()
                .expect("delegated judge comparison");
            assert!(status.success(), "judge comparison failed for {mode}");
        }
    }
}
