use rust_runtime::delivery;
use rust_runtime::engineering::{
    candidate_sha256, input_version, interrupted_worker, validate_candidate,
};
use serde_json::{Value, json};

#[test]
fn controlled_project_candidates_match_expected_hashes() {
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json")).unwrap();
    let hashes = [
        (
            "pricing",
            "0b8e9291a053496db7c1baba7ce0157802545e177596b042e9803baddb7ddddc",
        ),
        (
            "intervals",
            "d614dfc40abd0655efdb68785991c22fd267a2887728fa394e6b4d5a746e0d0d",
        ),
        (
            "text_normalization",
            "d25e889df8aafec8e89fd50c9d5e7183bb83a2f1b50fb4dda466735fd9985436",
        ),
        (
            "order_service",
            "bb7696a92c4a8d4f1be5360a429c3617799da12a7660390190af01227b8f92de",
        ),
        (
            "json_pointer",
            "ef2528b49a6138676b53728519352bcd50b846dffe5e53002e1bd128e4ab0d31",
        ),
    ];
    for (project, expected) in hashes {
        let manifest = &manifests[project];
        let candidate = if manifest["multi_file"] == true {
            json!({"files": manifest["files"]})
        } else {
            json!({"source":manifest["source"]})
        };
        assert_eq!(
            candidate_sha256(project, &candidate).unwrap(),
            expected,
            "{project}"
        );
    }
}

#[test]
fn input_versions_and_interruption_receipts_match_contract() {
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json")).unwrap();
    for (project, expected) in [
        (
            "pricing",
            "1280ceab754572071c3d17015ff10b76778406ceef814c6481d5d87f3546ed11",
        ),
        (
            "intervals",
            "9e0042ab39656d45bcf8336c86f881f242f768627007354ae23ec31160b22660",
        ),
        (
            "text_normalization",
            "30817200fb64290b419a1f0f08e44e509859d1819725635a7b0988dedd573fce",
        ),
        (
            "order_service",
            "32fb9ef445bd2ed2a00005dd57bc35f6b2904a463bd1c79da06175d122fbc320",
        ),
        (
            "json_pointer",
            "eb726b3376665d0f36b89d42588ec9875edd977602e4dc751e89eacefa77ad7c",
        ),
    ] {
        assert_eq!(
            input_version(project, &manifests[project]).unwrap(),
            expected,
            "{project}"
        );
    }
    let worker = json!({"operation":"project.patch_check","agent":"run-tester_agent", "reclaimed":true,"interrupted_before_start":true,"returncode":-9});
    let mut saved = json!({"states":{"patch":"succeeded","verify":"interrupted","review":"waiting","answer":"waiting"},
        "events":[{"task_id":"verify","state":"interrupted","worker":worker}]});
    assert_eq!(interrupted_worker(&saved, "run"), Some(worker));
    saved["events"][0]["worker"]["reclaimed"] = json!(false);
    assert!(interrupted_worker(&saved, "run").is_none());
}

#[test]
fn candidate_validation_rejects_unsafe_or_unexpected_changes() {
    let manifest: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json")).unwrap();
    let source = manifest["pricing"]["source"].as_str().unwrap();
    for addition in [
        "\nimport os\n",
        "\nclass Hidden: pass\n",
        "\nwhile True: pass\n",
        "\ndef _private(): pass\n",
    ] {
        assert!(
            validate_candidate("pricing", &json!({"source":format!("{source}{addition}")}))
                .is_err()
        );
    }
    assert!(
        validate_candidate(
            "order_service",
            &json!({"files":{"tests/test_public.py":"pass"}})
        )
        .is_err()
    );
    assert!(validate_candidate("order_service", &json!({"files":{"pricing.py":""}})).is_err());
    assert!(validate_candidate("unknown", &json!({"source":source})).is_err());
}

#[test]
fn delivery_archives_are_verified() {
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json")).unwrap();
    for project in ["pricing", "json_pointer"] {
        let manifest = &manifests[project];
        let candidate = if manifest["multi_file"] == true {
            json!({"files":manifest["files"]})
        } else {
            json!({"source":manifest["source"]})
        };
        let checked = rust_runtime::engineering::run_check(project, &candidate).unwrap();
        let hash = checked["source_sha256"].as_str().unwrap();
        let evidence = json!({"schema_version":1,"verified_source_sha256":hash,"model":{"patch":{"candidate_sha256":hash}},"resumed":false});
        let (bytes, metadata) =
            delivery::build(&checked, "workflow-test", Some(&evidence)).unwrap();
        let verified = delivery::verify(&bytes, hash, manifest["multi_file"] == true).unwrap();
        assert_eq!(verified["verified"], true);
        assert_eq!(metadata["source_tree_sha256"], hash);
        let zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        assert!(!zip.file_names().any(|name| name == "tests/test_hidden.py"));
        let mut bad = checked.clone();
        bad["source_sha256"] = json!("0".repeat(64));
        assert!(delivery::build(&bad, "workflow-test", None).is_err());
    }
}

#[test]
#[ignore = "requires the optional reference checkout in AIOS_REFERENCE_ROOT"]
fn rust_verifies_python_delivery_archive() {
    let python_project = std::env::var_os("AIOS_REFERENCE_ROOT").expect("AIOS_REFERENCE_ROOT");
    let file = tempfile::NamedTempFile::new().unwrap();
    let code = "import sys; from aios.tool.engineering import PROJECTS,run_check,build_delivery_zip_bytes; r=run_check(PROJECTS['json_pointer']['reference_fix_files'],'json_pointer'); assert r['success']; data,meta=build_delivery_zip_bytes(r,'python-workflow'); open(sys.argv[1],'wb').write(data); print(meta['source_tree_sha256'])";
    let result = std::process::Command::new("python3")
        .args(["-B", "-c", code])
        .arg(file.path())
        .current_dir(&python_project)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let hash = String::from_utf8(result.stdout).unwrap();
    let verified =
        delivery::verify(&std::fs::read(file.path()).unwrap(), hash.trim(), true).unwrap();
    assert_eq!(verified["verified"], true);
}
