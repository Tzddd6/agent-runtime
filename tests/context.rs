use rust_runtime::{ContextStore, MailRequest, Mailbox};
use serde_json::json;

#[test]
fn persistent_contexts_preserve_acl_and_contents() {
    let path = std::env::temp_dir().join(format!(
        "rust-context-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let reference;
    {
        let mut store = ContextStore::open(&path).unwrap();
        assert!(ContextStore::open(&path).is_err());
        reference = store.put("owner", &json!({"data": "value"})).unwrap();
        store
            .grant_refs(std::slice::from_ref(&reference), "owner", "reader")
            .unwrap();
    }
    {
        let mut store = ContextStore::open(&path).unwrap();
        assert_eq!(
            store.get(&reference, "reader").unwrap(),
            json!({"data": "value"})
        );
        assert!(store.get(&reference, "other").is_err());
        assert!(
            store
                .grant_refs(&[reference.clone(), "missing".into()], "owner", "other")
                .is_err()
        );
    }
    {
        let store = ContextStore::open(&path).unwrap();
        assert!(store.get(&reference, "other").is_err());
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn context_acl_and_mailbox_delivery_are_consistent() {
    let mut store = ContextStore::default();
    let mut mailbox = Mailbox::default();
    let producer = mailbox.issue_token("producer").unwrap();
    let consumer = mailbox.issue_token("consumer").unwrap();
    let item = json!({"goal": "中文", "details": "xyz".repeat(3000)});
    let reference = store.put("producer", &item).unwrap();
    assert_eq!(store.put("producer", &item).unwrap(), reference);
    assert_eq!(store.stats().dedup_hits, 1);
    assert!(store.stats().physical_bytes_stored < 512);
    assert!(store.get(&reference, "consumer").is_err());
    let request = MailRequest {
        request_id: "id-1".into(),
        recipient: "consumer".into(),
        payload: json!({"action": "review"}),
        context_refs: vec![reference.clone()],
    };
    let mut broken = request.clone();
    broken.context_refs.push("missing".into());
    assert!(
        mailbox
            .send(&mut store, "producer", &producer, broken)
            .is_err()
    );
    assert!(store.get(&reference, "consumer").is_err());
    let sent = mailbox
        .send(&mut store, "producer", &producer, request.clone())
        .unwrap();
    assert_eq!(
        mailbox
            .send(&mut store, "producer", &producer, request.clone())
            .unwrap()
            .id,
        sent.id
    );
    let conflict = MailRequest {
        payload: json!("changed"),
        ..request
    };
    assert!(
        mailbox
            .send(&mut store, "producer", &producer, conflict)
            .is_err()
    );
    let first = mailbox.receive("consumer", &consumer, 10).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].delivery_count, 1);
    assert_eq!(
        mailbox.receive("consumer", &consumer, 10).unwrap()[0].delivery_count,
        2
    );
    assert_eq!(store.get(&reference, "consumer").unwrap(), item);
    let view = store.budget_view(&reference, "consumer", 128).unwrap();
    assert_eq!(view["content"]["goal"], "中文");
    assert!(view["view_bytes"].as_u64().unwrap() <= 128);
    assert_eq!(
        store.read_page(&reference, "consumer", 0, 8).unwrap()["slice"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        8
    );
    assert!(mailbox.ack("consumer", &consumer, &sent.id).unwrap());
    assert!(
        mailbox
            .receive("consumer", &consumer, 10)
            .unwrap()
            .is_empty()
    );
    mailbox.revoke_token("consumer");
    assert!(mailbox.receive("consumer", &consumer, 10).is_err());
}

#[test]
fn old_ipc_contexts_merge_once_without_restoring_released_access() {
    let state = tempfile::tempdir().unwrap();
    let value = json!({"text": "shared context"});
    let mut workflow = ContextStore::open(state.path()).unwrap();
    let mut ipc = ContextStore::open(state.path().join("ipc")).unwrap();
    let shared = workflow.put_held("planner", "workflow", &value).unwrap();
    assert_eq!(ipc.put("sender", &value).unwrap(), shared);
    let ipc_only = ipc.put("sender", &json!("IPC only")).unwrap();
    drop((workflow, ipc));

    let mut merged = ContextStore::open_runtime(state.path()).unwrap();
    assert_eq!(merged.get(&shared, "sender").unwrap(), value);
    assert_eq!(merged.get(&shared, "planner").unwrap(), value);
    assert_eq!(merged.stats().unique_objects, 2);
    assert_eq!(merged.release_agent("sender").unwrap(), 1);
    drop(merged);

    let merged = ContextStore::open_runtime(state.path()).unwrap();
    assert_eq!(merged.get(&shared, "planner").unwrap(), value);
    assert!(!merged.can_read(&shared, "sender"));
    assert!(!merged.can_read(&ipc_only, "sender"));
}

#[test]
fn acknowledged_messages_do_not_exhaust_the_pending_mailbox() {
    let mut store = ContextStore::default();
    let mut mailbox = Mailbox::default();
    let sender = mailbox.issue_token("sender").unwrap();
    let recipient = mailbox.issue_token("recipient").unwrap();
    let mut request = MailRequest {
        request_id: String::new(),
        recipient: "recipient".into(),
        payload: json!("work completed"),
        context_refs: vec![],
    };
    for index in 0..5000 {
        request.request_id = format!("message-{index}");
        let sent = mailbox
            .send(&mut store, "sender", &sender, request.clone())
            .unwrap();
        assert!(mailbox.ack("recipient", &recipient, &sent.id).unwrap());
    }
    assert_eq!(mailbox.snapshot()["request_ledger_size"], 4096);
    assert!(
        mailbox
            .receive("recipient", &recipient, 10)
            .unwrap()
            .is_empty()
    );
    let duplicate = mailbox
        .send(&mut store, "sender", &sender, request)
        .unwrap();
    assert!(duplicate.acked);
    assert!(mailbox.ack("recipient", &recipient, &duplicate.id).unwrap());
}
