#![cfg(all(feature = "client", feature = "service"))]

use aios_model_service::client::{ClientOptions, ServiceClient};
use aios_model_service::profiles::{provider_endpoint, Broker};
use serde_json::{json, Value};
use std::path::Path;
use std::time::Duration;

const TOKEN: &str = "ordinarytoken012345";
const OTHER: &str = "other-fixture-credential-2";

fn profile(id: &str, key: &str) -> Value {
    json!({"id":id, "label":"演示模型", "provider":"vllm", "model":"model-a", "key":key})
}

#[test]
fn profiles_and_status_match_python_defaults_selection_and_revisions() {
    let b = Broker::default();
    let legacy_row = json!({"id":"legacy","label":"DeepSeek · 默认密钥服务","provider":"deepseek","model":"deepseek-chat","configured":false,"legacy":true,"revision":null});
    let empty = json!({"selected":"legacy","profiles":[legacy_row],"max_profiles":8,"key_storage":"memory","automatic_failover":false});
    assert_eq!(b.profiles_info(), empty);
    assert_eq!(
        b.status(),
        json!({"configured":false,"model":"deepseek-chat","provider":"deepseek","profile_id":"legacy","profile_revision":null,"profiles_supported":true,"busy":0})
    );
    assert!(b.select_profile("legacy").is_err());
    let mut a = profile("task-default", TOKEN);
    assert_eq!(
        b.save_profile(&a).unwrap(),
        json!({"id":"task-default","configured":true,"selected":false,"revision":1})
    );
    b.save_profile(&profile("profile_b", OTHER)).unwrap();
    assert_eq!(
        b.select_profile("task-default").unwrap(),
        json!({"configured":true,"model":"model-a","provider":"vllm","profile_id":"task-default","profile_revision":1,"profiles_supported":true,"busy":0})
    );
    a.as_object_mut().unwrap().remove("key");
    a["base_url"] = json!("http://127.0.0.1:8000/v1/");
    assert_eq!(
        b.save_profile(&a).unwrap(),
        json!({"id":"task-default","configured":true,"selected":true,"revision":1})
    );
    a["label"] = json!("已修改");
    assert_eq!(b.save_profile(&a).unwrap()["revision"], 2);
    assert_eq!(b.status()["profile_revision"], 2);
    assert_eq!(
        b.profiles_info()["profiles"][1],
        json!({"id":"task-default","label":"已修改","provider":"vllm","model":"model-a","configured":true,"legacy":false,"revision":2})
    );
    assert_eq!(
        b.remove_profile("task-default").unwrap(),
        json!({"removed":true,"selected":""})
    );
    assert_eq!(b.status()["model"], "unselected");
    b.configure_legacy(TOKEN).unwrap();
    b.select_profile("profile_b").unwrap();
    assert_eq!(
        b.remove_profile("profile_b").unwrap(),
        json!({"removed":true,"selected":"legacy"})
    );
    assert_eq!(b.configure_legacy("").unwrap(), json!({"configured":false}));
    assert_eq!(b.profiles_info(), empty);
    assert_eq!(
        provider_endpoint("ollama", "HTTP://[::1]:11435/v1/").unwrap(),
        "HTTP://[::1]:11435/v1"
    );
}

#[test]
fn configuring_a_new_key_cannot_turn_existing_metadata_into_a_secret_echo() {
    for field in ["id", "label", "model"] {
        let b = Broker::default();
        let mut visible = profile("first", OTHER);
        visible[field] = json!(format!("prefix-{TOKEN}"));
        b.save_profile(&visible).unwrap();
        b.select_profile(visible["id"].as_str().unwrap()).unwrap();
        let before = (b.status(), b.profiles_info());
        for err in [
            b.configure_legacy(TOKEN).unwrap_err(),
            b.save_profile(&profile("second", TOKEN)).unwrap_err(),
        ] {
            assert!(!format!("{err:?}").contains(TOKEN));
        }
        assert_eq!((b.status(), b.profiles_info()), before);
    }
    let b = Broker::new(TOKEN);
    assert!(b.configure_legacy(TOKEN).is_err());
    assert!(b.save_profile(&profile("second", TOKEN)).is_err());
    let b = Broker::default();
    b.configure_legacy(TOKEN).unwrap();
    assert!(b.save_profile(&profile(TOKEN, OTHER)).is_err());
    assert!(b
        .save_profile(&profile("sk-synthetic-fixture", OTHER))
        .is_err());
    assert_eq!(b.profiles_info()["profiles"].as_array().unwrap().len(), 1);
}

#[test]
fn subprocess_rejects_own_or_another_key_in_profile_id_without_echo() {
    let client = ServiceClient::spawn(
        Path::new(env!("CARGO_BIN_EXE_aios-model-service")),
        ClientOptions {
            capture_stderr: true,
        },
    )
    .unwrap();
    let request = |op: &str, value| client.request(op, value, &mut |_| {}, Duration::from_secs(5));
    let secret_id = format!("entry-{TOKEN}");
    let err = request("save", profile(&secret_id, TOKEN)).unwrap_err();
    assert!(!format!("{err:?}").contains(TOKEN));
    let saved = request("save", profile("real_profile", TOKEN)).unwrap();
    assert_eq!(saved["revision"], 1);
    let err = request("save", profile(&secret_id, OTHER)).unwrap_err();
    assert!(!format!("{err:?}").contains(TOKEN));
    let selected = request("select", json!({"id":"real_profile"})).unwrap();
    let status = request("status", json!({})).unwrap();
    let profiles = request("profiles", json!({})).unwrap();
    assert_eq!(profiles["profiles"].as_array().unwrap().len(), 2);
    assert_eq!(selected, status);
    for response in [saved, selected, status, profiles] {
        assert!(!response.to_string().contains(TOKEN));
    }
    assert!(client.close(Duration::from_secs(3)).unwrap().success());
}
