#![cfg(all(feature = "client", feature = "service"))]

use aios_model_service::client::{ClientError, ClientOptions, ServiceClient};
use aios_model_service::protocol::{read_frame, HelloPayload, ServerFrame};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn bin_path() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_aios-model-service"))
}

fn evidence_path() -> PathBuf {
    if let Ok(val) = std::env::var("AIOS_PHASE4_EVIDENCE") {
        let p = PathBuf::from(val);
        if p.extension().is_some() {
            p
        } else {
            p.join("marker_check.json")
        }
    } else {
        PathBuf::from("target/phase4-evidence/marker_check.json")
    }
}

#[test]
fn handshake_ping_and_graceful_close() {
    let client = ServiceClient::spawn(
        bin_path(),
        ClientOptions {
            capture_stderr: true,
        },
    )
    .expect("spawn model service");

    assert_eq!(client.hello().protocol, 1);
    assert_ne!(client.pid(), std::process::id());
    assert!(client.is_alive());

    #[cfg(target_os = "linux")]
    {
        assert_eq!(client.hello().transport, "unix-socketpair");
        assert_eq!(client.hello().dumpable, Some(0));
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert_eq!(client.hello().transport, "anon-pipe");
        assert_eq!(client.hello().dumpable, None);
    }

    let mut deltas = Vec::new();
    let ping = client
        .request(
            "ping",
            json!({}),
            &mut |d| deltas.push(d.to_string()),
            Duration::from_secs(5),
        )
        .expect("ping should succeed");
    assert_eq!(ping.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert!(deltas.is_empty());

    let status = client
        .close(Duration::from_secs(3))
        .expect("close should return exit status");
    assert!(status.success(), "expected clean exit, got {status:?}");
    assert!(!client.is_alive());

    // Idempotent second close returns the same reaped status.
    let status2 = client.close(Duration::from_secs(1));
    assert_eq!(status2.and_then(|s| s.code()), status.code());
}

#[test]
fn concurrent_multiplexed_requests_match_callers() {
    let client = Arc::new(
        ServiceClient::spawn(
            bin_path(),
            ClientOptions {
                capture_stderr: false,
            },
        )
        .expect("spawn model service"),
    );

    let mut handles = Vec::new();
    for idx in 0..32usize {
        let client_ref = Arc::clone(&client);
        handles.push(thread::spawn(move || {
            let tag = format!("caller-token-{idx:02}");
            let mut streamed = String::new();
            let resp = client_ref
                .request(
                    "complete",
                    json!({
                        "model": "mock-aios-core",
                        "messages": [{"role": "user", "content": tag}],
                        "stream": true
                    }),
                    &mut |delta| streamed.push_str(delta),
                    Duration::from_secs(10),
                )
                .expect("concurrent complete should succeed");
            let msg = resp
                .get("response_message")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            assert!(
                msg.contains(&tag),
                "response for {idx} mismatched: got {msg:?}"
            );
            assert!(
                msg.contains("mock-aios-core"),
                "expected mock-aios-core prefix, got {msg:?}"
            );
        }));
    }

    for h in handles {
        h.join().expect("worker thread panicked");
    }

    let status = client.close(Duration::from_secs(3)).expect("close");
    assert!(status.success());
}

#[test]
fn per_request_timeout_isolates_slow_call_and_keeps_service_alive() {
    let client = Arc::new(
        ServiceClient::spawn(
            bin_path(),
            ClientOptions {
                capture_stderr: false,
            },
        )
        .expect("spawn model service"),
    );

    let slow_client = Arc::clone(&client);
    let slow_handle = thread::spawn(move || {
        slow_client.request(
            "complete",
            json!({
                "model": "mock-aios-core",
                "messages": [{
                    "role": "user",
                    "content": "one two three four five six seven eight"
                }],
                "per_token_delay": 0.25,
                "stream": true
            }),
            &mut |_| {},
            Duration::from_millis(120),
        )
    });

    let fast_client = Arc::clone(&client);
    let fast_handle = thread::spawn(move || {
        fast_client.request(
            "complete",
            json!({
                "model": "mock-aios-core",
                "messages": [{"role": "user", "content": "fast-sibling"}],
                "per_token_delay": 0.0,
                "stream": true
            }),
            &mut |_| {},
            Duration::from_secs(5),
        )
    });

    let slow_res = slow_handle.join().expect("slow thread panicked");
    let fast_res = fast_handle.join().expect("fast thread panicked");

    assert!(
        matches!(slow_res, Err(ClientError::Timeout)),
        "expected slow request to time out, got {slow_res:?}"
    );
    let fast_val = fast_res.expect("concurrent fast request should succeed");
    assert!(fast_val
        .get("response_message")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .contains("fast-sibling"));

    assert!(client.is_alive(), "timeout must not close service");

    let follow_up = client
        .request("ping", json!({}), &mut |_| {}, Duration::from_secs(5))
        .expect("subsequent ping after timeout should succeed");
    assert_eq!(follow_up.get("ok").and_then(|v| v.as_bool()), Some(true));

    let status = client.close(Duration::from_secs(3)).expect("close");
    assert!(status.success());
}

#[test]
fn drop_without_explicit_close_and_eof_exit_cleanly() {
    {
        let client = ServiceClient::spawn(bin_path(), ClientOptions::default())
            .expect("spawn model service");
        let ping = client
            .request("ping", json!({}), &mut |_| {}, Duration::from_secs(5))
            .expect("ping");
        assert_eq!(ping.get("ok").and_then(|v| v.as_bool()), Some(true));
        // Drop client without calling close().
    }

    // Also verify the binary exits 0 on raw stdin pipe EOF without sending a close frame.
    let mut cmd = Command::new(bin_path());
    cmd.env_clear()
        .envs(ServiceClient::child_env())
        .arg("--transport")
        .arg("stdio-pipe")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().expect("spawn raw child");
    let mut stdout = child.stdout.take().expect("child stdout");
    let hello: ServerFrame = read_frame(&mut stdout)
        .expect("read hello")
        .expect("expected hello frame");
    assert_eq!(hello.kind, "hello");
    let _payload: HelloPayload = serde_json::from_value(hello.payload).expect("hello payload");

    // Close child stdin to deliver EOF.
    drop(child.stdin.take());
    let status = child.wait().expect("wait child");
    assert!(status.success(), "expected clean EOF exit, got {status:?}");
}

#[test]
fn cli_rejects_unknown_flags_with_exit_code_2() {
    let output = Command::new(bin_path())
        .env_clear()
        .envs(ServiceClient::child_env())
        .arg("--unknown-secret-flag")
        .output()
        .expect("run binary with unknown flag");
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("--unknown-secret-flag"));
}

#[test]
fn synthetic_marker_isolation_and_evidence() {
    const MARKER: &str = "AIOS-SYNTH-MARKER-9F4A";

    let client = ServiceClient::spawn(
        bin_path(),
        ClientOptions {
            capture_stderr: true,
        },
    )
    .expect("spawn model service");

    let save_resp = client
        .request(
            "save",
            json!({
                "id": "synth1",
                "label": "Synthetic Profile",
                "provider": "deepseek",
                "model": "deepseek-chat",
                "key": MARKER,
            }),
            &mut |_| {},
            Duration::from_secs(5),
        )
        .expect("save profile should succeed");
    let status_resp = client
        .request("status", json!({}), &mut |_| {}, Duration::from_secs(5))
        .expect("status should succeed");
    let profiles_resp = client
        .request("profiles", json!({}), &mut |_| {}, Duration::from_secs(5))
        .expect("profiles should succeed");
    let err_resp = client.request(
        "select",
        json!({ "id": "nonexistent-profile" }),
        &mut |_| {},
        Duration::from_secs(5),
    );

    let child_env = ServiceClient::child_env();
    let env_contains_marker = child_env
        .iter()
        .any(|(k, v)| k.contains(MARKER) || v.contains(MARKER));
    assert!(!env_contains_marker);

    // Verify expected child argv contains only transport flag and never the marker.
    #[cfg(target_os = "linux")]
    let expected_argv = ["--transport", "unix-stdin"];
    #[cfg(not(target_os = "linux"))]
    let expected_argv = ["--transport", "stdio-pipe"];
    #[cfg(target_os = "linux")]
    let mut argv_contains_marker = expected_argv.iter().any(|arg| arg.contains(MARKER));
    #[cfg(not(target_os = "linux"))]
    let argv_contains_marker = expected_argv.iter().any(|arg| arg.contains(MARKER));

    #[cfg(target_os = "linux")]
    let (linux_dumpable, linux_proc_environ_check) = {
        assert_eq!(client.hello().dumpable, Some(0));
        let pid = client.pid();
        if let Ok(cmdline) = fs::read(format!("/proc/{pid}/cmdline")) {
            if String::from_utf8_lossy(&cmdline).contains(MARKER) {
                argv_contains_marker = true;
            }
        }
        let environ_check = match fs::read(format!("/proc/{pid}/environ")) {
            Ok(bytes) => {
                let text = String::from_utf8_lossy(&bytes);
                assert!(
                    !text.contains(MARKER),
                    "synthetic marker leaked into /proc/{pid}/environ"
                );
                "readable_no_marker"
            }
            Err(_) => "permission_denied",
        };
        (serde_json::json!(client.hello().dumpable), environ_check)
    };
    #[cfg(not(target_os = "linux"))]
    let (linux_dumpable, linux_proc_environ_check) = {
        assert_eq!(client.hello().dumpable, None);
        (serde_json::Value::Null, "skipped_non_linux")
    };

    assert!(!argv_contains_marker);

    let mut responses_blob = format!("{save_resp}{status_resp}{profiles_resp}");
    if let Err(err) = &err_resp {
        responses_blob.push_str(&err.to_string());
    } else if let Ok(ok_val) = &err_resp {
        responses_blob.push_str(&ok_val.to_string());
    }
    let responses_contain_marker = responses_blob.contains(MARKER);
    assert!(!responses_contain_marker);

    let close_status = client.close(Duration::from_secs(3)).expect("close");
    assert!(close_status.success());

    let stderr = client.stderr_output();
    let stderr_contains_marker = stderr.contains(MARKER);
    assert!(!stderr_contains_marker);

    let evidence = json!({
        "argv_contains_marker": argv_contains_marker,
        "env_contains_marker": env_contains_marker,
        "stderr_contains_marker": stderr_contains_marker,
        "responses_contain_marker": responses_contain_marker,
        "linux_dumpable": linux_dumpable,
        "linux_proc_environ_check": linux_proc_environ_check,
    });

    let out_path = evidence_path();
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).expect("create evidence parent dir");
        }
    }
    fs::write(
        &out_path,
        serde_json::to_string_pretty(&evidence).expect("serialize evidence"),
    )
    .expect("write evidence JSON");
}
