use aios_storage::{
    chat_store::ChatStore,
    job_store::{JobLayout, JobStore},
    lsfs::Lsfs,
};
use serde_json::{json, Value};
use std::{fs, path::Path, sync::Barrier, thread};
use tempfile::tempdir;

fn write_version(store: &Lsfs, content: &str) {
    store
        .execute("write", &json!({"file_path":"notes.txt","content":content}))
        .unwrap();
}

fn json_file(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn lsfs_reopens_history_and_keeps_private_versions_out_of_file_operations() {
    let root = tempdir().unwrap();
    {
        let store = Lsfs::open(root.path()).unwrap();
        for text in ["旧版本", "second", "third"] {
            write_version(&store, text);
        }
    }
    let store = Lsfs::open(root.path()).unwrap();
    let rollback = |n| store.execute("rollback", &json!({"file_path":"notes.txt","n":n}));
    for invalid in [-1, 0, 3] {
        assert!(rollback(invalid).is_err());
    }
    assert_eq!(
        fs::read_to_string(root.path().join("notes.txt")).unwrap(),
        "third"
    );
    assert_eq!(rollback(2).unwrap(), "旧版本");
    assert!(rollback(1).is_err());
    write_version(&store, "new branch");
    assert_eq!(rollback(1).unwrap(), "旧版本");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = fs::metadata(root.path().join(".lsfs_versions")).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o077, 0);
        let content = fs::metadata(root.path().join("notes.txt")).unwrap();
        assert_eq!(content.permissions().mode() & 0o077, 0);
    }

    let private = ".lsfs_versions/marker.txt";
    fs::write(root.path().join(private), "journal-only marker").unwrap();
    for op in ["read", "write", "delete_file", "share"] {
        assert!(
            store.execute(op, &json!({"file_path":private})).is_err(),
            "{op}"
        );
    }
    assert!(store
        .execute("list", &json!({"dir_path":".lsfs_versions"}))
        .is_err());
    assert_eq!(
        store.execute("list", &json!({})).unwrap(),
        json!(["notes.txt"])
    );
    assert_eq!(
        store
            .execute("retrieve", &json!({"query_text":"journal-only"}))
            .unwrap(),
        json!([])
    );
}

#[test]
fn failed_lsfs_file_replacement_leaves_no_committed_version() {
    let root = tempdir().unwrap();
    let file = root.path().join("notes.txt");
    let backup = root.path().join("original");
    {
        let store = Lsfs::open(root.path()).unwrap();
        write_version(&store, "first");
        write_version(&store, "second");
        // A target that became a directory must not consume a file revision.
        fs::rename(&file, &backup).unwrap();
        fs::create_dir(&file).unwrap();
        let marker = file.join("must-survive");
        fs::write(&marker, "test fixture").unwrap();
        assert!(store
            .execute(
                "write",
                &json!({"file_path":"notes.txt","content":"uncommitted"})
            )
            .is_err());
        assert!(marker.is_file());
        fs::remove_file(marker).unwrap();
        fs::remove_dir(&file).unwrap();
        fs::rename(&backup, &file).unwrap();
    }
    let reopened = Lsfs::open(root.path()).unwrap();
    assert_eq!(
        reopened
            .execute("read", &json!({"file_path":"notes.txt"}))
            .unwrap(),
        "second"
    );
    assert_eq!(
        reopened
            .execute("rollback", &json!({"file_path":"notes.txt","n":1}))
            .unwrap(),
        "first"
    );
}

#[test]
fn lsfs_adopts_existing_utf8_bytes_and_rejects_lossy_replacements() {
    let root = tempdir().unwrap();
    let path = root.path().join("notes.txt");
    let legacy = "\u{feff}旧记录\r\nsecond line\r\n";
    fs::write(&path, legacy).unwrap();
    let store = Lsfs::open(root.path()).unwrap();
    write_version(&store, "first native edit");
    let rollback = || store.execute("rollback", &json!({"file_path":"notes.txt","n":1}));
    assert_eq!(rollback().unwrap(), legacy);
    assert_eq!(fs::read(&path).unwrap(), legacy.as_bytes());
    fs::write(&path, [0xff, 0xfe, 0x80]).unwrap();
    assert!(store
        .execute(
            "write",
            &json!({"file_path":"notes.txt","content":"replacement"})
        )
        .is_err());
    assert!(rollback().is_err());
    assert_eq!(fs::read(&path).unwrap(), [0xff, 0xfe, 0x80]);
}

#[test]
fn lsfs_adopts_external_edits_atomically_before_rollback() {
    let root = tempdir().unwrap();
    let path = root.path().join("notes.txt");
    let store = Lsfs::open(root.path()).unwrap();
    write_version(&store, "first");
    write_version(&store, "second");
    fs::write(&path, "Python revision").unwrap();

    let db =
        rusqlite::Connection::open(root.path().join(".lsfs_versions/history.sqlite3")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_preparation BEFORE INSERT ON pending
        BEGIN SELECT RAISE(ABORT,'injected failure before file replacement'); END;",
    )
    .unwrap();
    let rollback = || store.execute("rollback", &json!({"file_path":"notes.txt","n":1}));
    assert!(rollback().is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), "Python revision");
    let count: i64 = db
        .query_row("SELECT count(*) FROM versions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        count, 2,
        "failed preparation must roll back its adopted revision"
    );
    db.execute_batch("DROP TRIGGER reject_preparation").unwrap();
    assert_eq!(rollback().unwrap(), "second");
    assert_eq!(rollback().unwrap(), "first");
}

#[test]
fn failed_finalization_restores_the_prior_file_without_publishing_a_revision() {
    let root = tempdir().unwrap();
    let store = Lsfs::open(root.path()).unwrap();
    write_version(&store, "first");
    write_version(&store, "second");
    let db =
        rusqlite::Connection::open(root.path().join(".lsfs_versions/history.sqlite3")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_finish BEFORE INSERT ON versions
        BEGIN SELECT RAISE(ABORT,'injected failure after file replacement'); END;",
    )
    .unwrap();
    assert!(store
        .execute("rollback", &json!({"file_path":"notes.txt","n":1}))
        .is_err());
    assert_eq!(
        fs::read_to_string(root.path().join("notes.txt")).unwrap(),
        "second"
    );
    assert!(store
        .execute(
            "write",
            &json!({"file_path":"new.txt","content":"first publication"})
        )
        .is_err());
    assert!(!root.path().join("new.txt").exists());
    let counts: (i64, i64) = db
        .query_row(
            "SELECT (SELECT COUNT(*) FROM pending),(SELECT COUNT(*) FROM versions)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 2));
    db.execute_batch("DROP TRIGGER fail_finish").unwrap();
    assert_eq!(
        store
            .execute("rollback", &json!({"file_path":"notes.txt","n":1}))
            .unwrap(),
        "first"
    );
}

fn signature() -> Value {
    json!({"prompt":"读取报告", "mode":"engineering","project":"pricing",
        "model_budget":{"calls":32,"output_tokens":16384},"response_tokens":4096,
        "deep_thinking":false,"attachments":["a"],"use_knowledge":true,"context_mode":"balanced"})
}

#[test]
fn chat_replay_preserves_persisted_timestamp_bits() {
    let root = tempdir().unwrap();
    let store = ChatStore::open(root.path()).unwrap();
    let expected = f64::from_bits(0x41da_c3ee_5321_8ab8);
    let signature = signature();
    let (mut chat, _, _) = store
        .intent("thread", "request", &signature, &json!("job"))
        .unwrap();
    chat["turns"][0]["created"] = json!(expected);
    store.save(&chat).unwrap();

    let (_, turn, replayed) = store
        .intent("thread", "request", &signature, &json!("ignored"))
        .unwrap();
    assert!(replayed);
    assert_eq!(
        turn["created"].as_f64().unwrap().to_bits(),
        expected.to_bits()
    );
}

#[test]
fn simultaneous_chat_intents_create_one_turn_and_preserve_its_original_signature() {
    let root = tempdir().unwrap();
    let chat = ChatStore::open(root.path()).unwrap();
    let start = Barrier::new(12);
    let signature = signature();
    let fresh = thread::scope(|scope| {
        let calls: Vec<_> = (0..12)
            .map(|i| {
                scope.spawn({
                    let (chat, start, sig) = (&chat, &start, &signature);
                    move || {
                        start.wait();
                        chat.intent("thread", "request", sig, &json!(i)).unwrap()
                    }
                })
            })
            .collect();
        let replies: Vec<_> = calls.into_iter().map(|c| c.join().unwrap()).collect();
        assert!(replies.iter().all(|(_, turn, _)| *turn == replies[0].1));
        replies
            .into_iter()
            .filter(|(_, _, duplicate)| !duplicate)
            .count()
    });
    assert_eq!(fresh, 1);
    let persisted = json_file(&root.path().join("thread.json"));
    assert_eq!(persisted["turns"].as_array().unwrap().len(), 1);
    let mut changed = signature.clone();
    changed["attachments"] = json!(["b"]);
    assert!(chat
        .intent("thread", "request", &changed, &Value::Null)
        .is_err());
    assert_eq!(chat.read("thread").unwrap(), persisted);
}

#[test]
fn python_conversation_json_recovers_inflight_turns_once_and_preserves_extensions() {
    let root = tempdir().unwrap();
    let path = root.path().join("legacy_chat.json");
    let mut active = signature();
    active["request_id"] = json!("old_request");
    active["job_id"] = json!("original_job");
    active["status"] = json!("running");
    let complete =
        json!({"request_id":"done_request","status":"succeeded","answer":"保留","custom":42});
    let legacy = json!({"id":"legacy_chat","title":"原始会话","updated":7.0,"extension":{"field":true},
        "turns":[active,{"request_id":"cancelling_request","status":"cancelling"},complete]});
    fs::write(&path, serde_json::to_vec_pretty(&legacy).unwrap()).unwrap();
    let store = ChatStore::open(root.path()).unwrap();
    let (restored, turn, duplicate) = store
        .intent(
            "legacy_chat",
            "old_request",
            &signature(),
            &json!("new_job"),
        )
        .unwrap();
    assert!(duplicate);
    assert_eq!(turn["job_id"], "original_job");
    assert_eq!(turn["status"], "interrupted");
    assert_eq!(restored["turns"][1]["status"], "interrupted");
    assert_eq!(restored["turns"][2], complete);
    assert_eq!(restored["extension"], legacy["extension"]);
    assert_eq!(json_file(&path), restored);
    assert_eq!(
        ChatStore::open(root.path())
            .unwrap()
            .read("legacy_chat")
            .unwrap(),
        restored
    );
}

#[test]
fn job_store_reads_both_python_layouts_and_writes_their_original_shapes() {
    let root = tempdir().unwrap();
    let job = json!({"id":"legacy_1","created":12.5,"status":"running","extra":"flat only","events":["ready"]});
    let path = root.path().join("legacy_1.json");
    fs::write(&path, serde_json::to_vec_pretty(&job).unwrap()).unwrap();
    let dir = root.path().join("legacy_1");
    fs::create_dir(&dir).unwrap();
    let mut index = job.clone();
    index["schema"] = json!(1);
    fs::write(
        dir.join("job.json"),
        serde_json::to_vec_pretty(&index).unwrap(),
    )
    .unwrap();
    let flat = JobStore::open(root.path(), JobLayout::Console).unwrap();
    let by_id = JobStore::open(root.path(), JobLayout::Index).unwrap();
    let first = &flat.load(10).unwrap()[0];
    let second = &by_id.load(10).unwrap()[0];
    assert_eq!(first["status"], "interrupted");
    assert_eq!(second["status"], "interrupted");
    assert_eq!(first["extra"], "flat only");
    assert!(second.get("extra").is_none() && second.get("schema").is_none());
    let replacement =
        json!({"id":"legacy_1","created":12.5,"status":"succeeded","extra":"retained","events":[]});
    flat.save(&replacement).unwrap();
    by_id.save(&replacement).unwrap();
    assert_eq!(json_file(&path), replacement);
    let index = json_file(&dir.join("job.json"));
    assert_eq!(index["schema"], 1);
    assert_eq!(index["status"], "succeeded");
    assert!(index.get("extra").is_none());
    let minimal = json!({"id":"minimal","created":20});
    by_id.save(&minimal).unwrap();
    assert_eq!(by_id.load(1).unwrap(), [minimal]);
    assert!(flat.load(0).unwrap().is_empty());
}

#[test]
fn console_restores_only_jobs_inside_the_newest_filename_window() {
    use std::time::{Duration, UNIX_EPOCH};
    let root = tempdir().unwrap();
    let store = JobStore::open(root.path(), JobLayout::Console).unwrap();
    for (i, name) in ["old_job", "good_job", "bad_job"].iter().enumerate() {
        let path = root.path().join(format!("{name}.json"));
        let job = json!({"id": name, "status": "running"});
        fs::write(&path, if i == 2 { "{".into() } else { job.to_string() }).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000 + i as u64))
            .unwrap();
    }
    assert_eq!(
        store.load(2).unwrap(),
        [json!({"id":"good_job","status":"interrupted"})]
    );
}
