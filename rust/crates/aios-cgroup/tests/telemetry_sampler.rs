//! Telemetry sampler contract tests (Python `aios/os_kernel/telemetry.py` parity).
//! OWNER: cgroup-win-telemetry

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aios_cgroup::{CgroupSampler, MachineSampler, ResourceSnapshot};
use serde_json::Value;
use tempfile::TempDir;

/// Write the four cgroup files a real attempt group would contain.
fn write_cgroup_fixture(root: &Path, usage_usec: u64, throttled: u64) {
    fs::create_dir_all(root).expect("create fixture cgroup dir");
    fs::write(
        root.join("cpu.stat"),
        format!("usage_usec {usage_usec}\nnr_throttled {throttled}\n"),
    )
    .expect("write cpu.stat");
    fs::write(root.join("memory.current"), "1234567\n").expect("write memory.current");
    fs::write(root.join("memory.peak"), "max\n").expect("write memory.peak");
    fs::write(root.join("pids.current"), "2\n").expect("write pids.current");
}

/// Rewrite only `cpu.stat` (the differential input).
fn write_usage(root: &Path, usage_usec: u64) {
    fs::write(
        root.join("cpu.stat"),
        format!("usage_usec {usage_usec}\nnr_throttled 0\n"),
    )
    .expect("rewrite cpu.stat");
}

/// Sorted JSON object keys, for exact key-set assertions.
fn object_keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .expect("JSON object")
        .keys()
        .cloned()
        .collect();
    keys.sort_unstable();
    keys
}

fn numeric(value: &Value) -> f64 {
    value.as_f64().expect("JSON number")
}

#[test]
fn service_document_has_the_python_key_set() {
    let sampler = CgroupSampler::new();
    let document = sampler.sample(None);
    assert_eq!(
        object_keys(&document),
        [
            "cpu_cores",
            "cpu_total_seconds",
            "memory_bytes",
            "memory_peak_bytes",
            "pids",
            "source",
            "throttled_periods",
        ]
    );
    assert_eq!(document["source"], Value::String("unavailable".to_owned()));
    for key in [
        "cpu_cores",
        "cpu_total_seconds",
        "memory_bytes",
        "memory_peak_bytes",
        "pids",
        "throttled_periods",
    ] {
        assert!(document[key].is_null(), "service.{key} must be null");
    }
}

#[test]
fn host_document_has_the_python_key_set_and_degrades_on_windows() {
    let sampler = MachineSampler::new(None);
    let document = sampler.sample();
    let host = &document["host"];
    assert_eq!(
        object_keys(host),
        [
            "cpu_percent",
            "logical_cpus",
            "memory_total_bytes",
            "memory_used_bytes",
            "source",
        ]
    );
    let expected_cpus = std::thread::available_parallelism()
        .map(|count| count.get() as u64)
        .unwrap_or(4);
    assert_eq!(host["logical_cpus"], Value::from(expected_cpus));
    #[cfg(windows)]
    {
        // Windows has no /proc: exactly like Python, source is unavailable and
        // every counter is null (logical_cpus is still reported).
        assert_eq!(host["source"], Value::String("unavailable".to_owned()));
        assert!(host["cpu_percent"].is_null());
        assert!(host["memory_total_bytes"].is_null());
        assert!(host["memory_used_bytes"].is_null());
    }
    #[cfg(target_os = "linux")]
    {
        assert_eq!(host["source"], Value::String("procfs".to_owned()));
        assert!(numeric(&host["memory_total_bytes"]) > 0.0);
    }
    // The service view without an attempts path always degrades.
    assert_eq!(
        document["service"]["source"],
        Value::String("unavailable".to_owned())
    );
    assert!(document["time"].is_f64() || document["time"].is_u64());
    assert!(document["time"].as_f64().unwrap_or(0.0) > 1_600_000_000.0);
}

#[test]
fn cgroup_sampler_reads_fixture_files_and_differentials_cpu() {
    let temp = TempDir::new().expect("tempdir");
    let root = temp.path().join("attempt-1");
    write_cgroup_fixture(&root, 1_000_000, 3);

    let sampler = CgroupSampler::new();
    let first = sampler.sample(Some(&root));
    assert_eq!(first["source"], Value::String("cgroup_v2".to_owned()));
    assert!(
        first["cpu_cores"].is_null(),
        "first observation has no previous sample"
    );
    assert!((numeric(&first["cpu_total_seconds"]) - 1.0).abs() < 1e-9);
    assert_eq!(first["memory_bytes"], Value::from(1_234_567_u64));
    assert!(first["memory_peak_bytes"].is_null(), "\"max\" means null");
    assert_eq!(first["pids"], Value::from(2_u64));
    assert_eq!(first["throttled_periods"], Value::from(3_u64));

    // 0.6 CPU-seconds more over a >= 0.1 s window => a positive core estimate.
    std::thread::sleep(Duration::from_millis(150));
    write_usage(&root, 1_600_000);
    let second = sampler.sample(Some(&root));
    assert!((numeric(&second["cpu_total_seconds"]) - 1.6).abs() < 1e-9);
    let cores = numeric(&second["cpu_cores"]);
    assert!(
        (0.5..=10.0).contains(&cores),
        "cpu_cores {cores} outside a plausible 150 ms window"
    );

    // A second poll inside the 0.1 s window must keep the previous estimate.
    std::thread::sleep(Duration::from_millis(10));
    write_usage(&root, 2_000_000);
    let third = sampler.sample(Some(&root));
    assert!(
        third["cpu_cores"].is_f64(),
        "sub-window poll keeps the last differential: {third:?}"
    );

    // A counter reset re-seeds the slot without inventing a negative estimate.
    std::thread::sleep(Duration::from_millis(150));
    write_usage(&root, 10_000);
    let reset = sampler.sample(Some(&root));
    assert!(
        reset["cpu_cores"].is_null(),
        "counter reset must clear cpu_cores: {reset:?}"
    );
    assert!((numeric(&reset["cpu_total_seconds"]) - 0.01).abs() < 1e-9);
}

#[test]
fn cgroup_sampler_degrades_on_missing_or_malformed_roots() {
    let temp = TempDir::new().expect("tempdir");
    let sampler = CgroupSampler::new();

    let missing = temp.path().join("does-not-exist");
    assert_eq!(
        sampler.sample(Some(&missing))["source"],
        Value::String("unavailable".to_owned())
    );

    let malformed = temp.path().join("malformed");
    fs::create_dir_all(&malformed).expect("create malformed dir");
    fs::write(malformed.join("cpu.stat"), "usage_usec 1 2 3\n").expect("write cpu.stat");
    assert_eq!(
        sampler.sample(Some(&malformed))["source"],
        Value::String("unavailable".to_owned())
    );

    let no_usage = temp.path().join("no-usage");
    fs::create_dir_all(&no_usage).expect("create no-usage dir");
    fs::write(no_usage.join("cpu.stat"), "nr_throttled 1\n").expect("write cpu.stat");
    assert_eq!(
        sampler.sample(Some(&no_usage))["source"],
        Value::String("unavailable".to_owned())
    );
}

#[test]
fn machine_sampler_ttl_caches_and_then_refreshes_the_service_view() {
    let temp = TempDir::new().expect("tempdir");
    let attempts = temp.path().join("attempts");
    let attempt_dir = attempts.join("attempt-abc");
    fs::create_dir_all(&attempt_dir).expect("create attempts dir");
    write_cgroup_fixture(&attempts, 1_000_000, 0);

    let sampler = MachineSampler::new(Some(attempt_dir));
    assert_eq!(
        sampler.service_root(),
        Some(attempts.as_path()),
        "service root is the parent of the attempts path"
    );

    let first = sampler.sample();
    let first_time = numeric(&first["time"]);
    assert_eq!(
        first["service"]["source"],
        Value::String("cgroup_v2".to_owned())
    );
    assert!(first["service"]["cpu_cores"].is_null());

    // Within the 0.5 s TTL the document is served from the cache unchanged.
    write_usage(&attempts, 10_000_000);
    let second = sampler.sample();
    assert_eq!(numeric(&second["time"]), first_time, "TTL must cache time");
    assert!(
        second["service"]["cpu_cores"].is_null(),
        "TTL cache must not observe the rewritten cpu.stat"
    );

    // After the TTL the sampler refreshes and now sees the differential.
    std::thread::sleep(Duration::from_millis(650));
    let third = sampler.sample();
    assert!(
        numeric(&third["time"]) > first_time,
        "refresh must produce a new timestamp"
    );
    let cores = numeric(&third["service"]["cpu_cores"]);
    assert!(
        (0.1..=100.0).contains(&cores),
        "refreshed cpu_cores {cores} implausible"
    );
    assert!(
        (numeric(&third["service"]["cpu_total_seconds"]) - 10.0).abs() < 1e-9,
        "cpu_total_seconds must track usage_usec"
    );
    // Python adds the three limit placeholders on top of the sampler document.
    assert!(third["service"]["cpu_limit_cores"].is_null());
    assert!(third["service"]["memory_limit_bytes"].is_null());
    assert!(third["service"]["pids_limit"].is_null());
}

#[test]
fn snapshot_matches_sample_document_and_round_trips() {
    let sampler = MachineSampler::new(None);
    let document = sampler.sample();
    let snapshot = sampler.snapshot();
    assert_eq!(snapshot.to_json(), document);
    assert_eq!(snapshot.host, document["host"]);
    assert_eq!(snapshot.service, document["service"]);

    let encoded = serde_json::to_string(&snapshot).expect("serialise snapshot");
    let decoded: ResourceSnapshot = serde_json::from_str(&encoded).expect("deserialise snapshot");
    // `serde_json`'s default float parser is not guaranteed to be correctly
    // rounded (the `float_roundtrip` feature is off), so a JSON *string*
    // round-trip of `time: f64` may differ by one ULP. Compare structurally
    // and allow a sub-microsecond wall-clock difference.
    let round_tripped = decoded.to_json();
    assert_eq!(round_tripped["host"], document["host"]);
    assert_eq!(round_tripped["service"], document["service"]);
    let drift = (round_tripped["time"].as_f64().expect("time number") - snapshot.time).abs();
    assert!(
        drift < 1e-6,
        "JSON round-trip drifted by {drift}s (encoded = {encoded})"
    );

    // The wall clock is a real Unix timestamp with sub-second resolution.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs_f64();
    assert!((now - snapshot.time).abs() < 5.0);
}

#[test]
fn machine_sampler_is_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MachineSampler>();
    assert_send_sync::<CgroupSampler>();
}
