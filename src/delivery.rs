use crate::engineering::tree_sha256;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read, Write};
use zip::{CompressionMethod, ZipArchive, ZipWriter, write::SimpleFileOptions};

type Result<T> = std::result::Result<T, String>;

fn sha(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

fn add_file(
    writer: &mut ZipWriter<Cursor<Vec<u8>>>,
    name: &str,
    bytes: &[u8],
    sums: &mut Vec<String>,
) -> Result<()> {
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
    writer
        .start_file(name, options)
        .map_err(|_| "cannot create ZIP entry")?;
    writer
        .write_all(bytes)
        .map_err(|_| "cannot write ZIP entry")?;
    sums.push(format!("{}  {name}", sha(bytes)));
    Ok(())
}

fn verify_evidence(evidence: &Value, expected: &str) -> Result<()> {
    if evidence["schema_version"] != 1 || evidence["verified_source_sha256"] != expected {
        return Err("execution evidence source hash mismatch".into());
    }
    let selected = evidence["model"]
        .get("patch_round_2")
        .filter(|item| !item.is_null())
        .unwrap_or(&evidence["model"]["patch"]);
    if selected["candidate_sha256"] != expected {
        return Err("execution evidence candidate mismatch".into());
    }
    let resumed = evidence["resumed"]
        .as_bool()
        .ok_or("invalid recovery evidence")?;
    if resumed {
        let workers = evidence["verification_workers"]
            .as_array()
            .ok_or("invalid recovery workers")?
            .iter()
            .filter(|worker| worker["operation"] == "project.patch_check")
            .collect::<Vec<_>>();
        let nodes = evidence["nodes"]
            .as_array()
            .ok_or("invalid recovery nodes")?;
        let starts = nodes
            .iter()
            .filter(|node| node["task_id"] == "verify" && node["state"] == "running")
            .collect::<Vec<_>>();
        let patch_starts = nodes
            .iter()
            .filter(|node| {
                matches!(node["task_id"].as_str(), Some("patch" | "patch_round_2"))
                    && node["state"] == "running"
            })
            .count();
        let completed = nodes
            .iter()
            .find(|node| node["task_id"] == "verify" && node["state"] == "succeeded")
            .ok_or("missing completed verification")?;
        if workers.len() != 2
            || starts.len() != 2
            || patch_starts != 1
            || evidence["model_calls_during_resume"] != 0
        {
            return Err("invalid recovery sequence".into());
        }
        let first = workers[0];
        let second = workers[1];
        if starts[0].get("input_refs").is_none()
            || starts[0]["input_refs"] != starts[1]["input_refs"]
            || first.get("id").is_none()
            || second.get("id").is_none()
            || first["id"] == second["id"]
            || first["returncode"].as_i64().is_none_or(|code| code == 0)
            || first["interrupted_before_start"] != true
            || first["reclaimed"] != true
            || second["returncode"] != 0
            || second["reclaimed"] != true
            || first.get("parameters_sha256").is_none()
            || first["parameters_sha256"] != second["parameters_sha256"]
            || completed.get("result_sha256").is_none()
            || completed["result_sha256"] != second["result_sha256"]
        {
            return Err("recovery evidence mismatch".into());
        }
    }
    Ok(())
}

/// Create a ZIP from test results and re-check that the source matches the verified digest.
pub fn build(
    checked: &Value,
    workflow: &str,
    evidence: Option<&Value>,
) -> Result<(Vec<u8>, Value)> {
    let project = checked["project"].as_str().ok_or("missing project")?;
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json"))
            .expect("valid project manifests");
    let manifest = manifests.get(project).ok_or("unknown controlled project")?;
    let multi = manifest["multi_file"] == true;
    let expected = checked["source_sha256"]
        .as_str()
        .ok_or("missing source digest")?;
    let files: BTreeMap<String, String> = if multi {
        serde_json::from_value(checked["files"].clone()).map_err(|_| "invalid source files")?
    } else {
        BTreeMap::from([(
            manifest["file"]
                .as_str()
                .ok_or("invalid filename")?
                .to_owned(),
            checked["source"]
                .as_str()
                .ok_or("missing source")?
                .to_owned(),
        )])
    };
    if files.is_empty()
        || files.keys().any(|name| {
            let mut components = std::path::Path::new(name).components();
            !matches!(components.next(), Some(std::path::Component::Normal(_)))
                || components.next().is_some()
                || name.contains('\\')
        })
    {
        return Err("invalid source path".into());
    }
    let actual = if multi {
        tree_sha256(&files)
    } else {
        sha(files.values().next().ok_or("missing source")?.as_bytes())
    };
    if actual != expected {
        return Err("candidate source digest mismatch".into());
    }
    if let Some(evidence) = evidence {
        verify_evidence(evidence, expected)?;
    }
    let mut diff = checked["unified_diff"].as_str().unwrap_or("").to_owned();
    if diff.is_empty() && !multi {
        let name = files.keys().next().ok_or("missing source")?;
        let before = crate::kernel::split_lines_with_endings(
            manifest["source"].as_str().ok_or("missing baseline")?,
        );
        let after = crate::kernel::split_lines_with_endings(files[name].as_str());
        let mut lines = difflib::unified_diff(
            &before,
            &after,
            &format!("a/{name}"),
            &format!("b/{name}"),
            "",
            "",
            3,
        );
        if !lines.is_empty() {
            lines[0] = format!("--- a/{name}\n");
            lines[1] = format!("+++ b/{name}\n");
        }
        diff = lines.concat();
    }
    let mut report = json!({"workflow_id":workflow,"project":project,"verified_source_sha256":expected,
        "public":checked["public"],"heldout":checked["heldout"],"tests_intact":checked.get("tests_intact").cloned().unwrap_or(json!(true))});
    if !manifest["provenance"].is_null() {
        report["provenance"] = manifest["provenance"].clone();
    }
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    let mut sums = Vec::new();
    for (path, content) in &files {
        add_file(
            &mut writer,
            &format!("src/{path}"),
            content.as_bytes(),
            &mut sums,
        )?;
    }
    if multi {
        let specs: Value =
            serde_json::from_str(include_str!("../assets/engineering-test-specs.json"))
                .expect("valid test specifications");
        let public = specs[project]["tests/test_public.py"]
            .as_str()
            .ok_or("missing public tests")?;
        add_file(
            &mut writer,
            "tests/test_public.py",
            public.as_bytes(),
            &mut sums,
        )?;
    }
    if !manifest["provenance"].is_null() {
        let source = format!(
            "{}\n",
            serde_json::to_string_pretty(&manifest["provenance"])
                .map_err(|_| "invalid provenance")?
        );
        add_file(&mut writer, "UPSTREAM.json", source.as_bytes(), &mut sums)?;
        add_file(
            &mut writer,
            "LICENSE.upstream.txt",
            include_bytes!("../assets/json-pointer-license.txt"),
            &mut sums,
        )?;
    }
    let readme = if multi {
        "# Verified controlled project\n\nSource files are under src/. Public tests are under tests/ for the multi-file fixture.\nHidden evaluator tests are not distributed.\n\nLinux/macOS: PYTHONPATH=src python3 -m unittest discover -s tests -v\nPowerShell: $env:PYTHONPATH='src'; python -m unittest discover -s tests -v\n"
    } else {
        "# Verified single-file fixture\nSee test_verification_log.json for evaluator results.\n"
    };
    add_file(&mut writer, "README.md", readme.as_bytes(), &mut sums)?;
    add_file(&mut writer, "patch.diff", diff.as_bytes(), &mut sums)?;
    let log = format!(
        "{}\n",
        serde_json::to_string_pretty(&report).map_err(|_| "invalid test report")?
    );
    add_file(
        &mut writer,
        "test_verification_log.json",
        log.as_bytes(),
        &mut sums,
    )?;
    if let Some(evidence) = evidence {
        let encoded = format!(
            "{}\n",
            serde_json::to_string_pretty(evidence).map_err(|_| "invalid evidence")?
        );
        add_file(
            &mut writer,
            "execution_evidence.json",
            encoded.as_bytes(),
            &mut sums,
        )?;
    }
    sums.push(format!("{expected}  __SOURCE_TREE_SHA256__"));
    writer
        .start_file(
            "SHA256SUMS.txt",
            SimpleFileOptions::default().compression_method(CompressionMethod::Deflated),
        )
        .map_err(|_| "cannot create checksums")?;
    writer
        .write_all(format!("{}\n", sums.join("\n")).as_bytes())
        .map_err(|_| "cannot write checksums")?;
    let bytes = writer
        .finish()
        .map_err(|_| "cannot finish ZIP")?
        .into_inner();
    let meta = json!({"workflow_id":workflow,"project":project,"zip_sha256":sha(&bytes),"source_tree_sha256":expected,
        "files_included":files.keys().collect::<Vec<_>>(),"size_bytes":bytes.len()});
    Ok((bytes, meta))
}

/// Verify source, checksums and optional recovery evidence without extracting to disk.
pub fn verify(bytes: &[u8], expected: &str, multi_file: bool) -> Result<Value> {
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|_| "invalid ZIP")?;
    let mut entries = BTreeMap::<String, Vec<u8>>::new();
    let mut total = 0u64;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).map_err(|_| "invalid ZIP entry")?;
        if entry.enclosed_name().is_none() || entry.is_dir() {
            return Err("invalid ZIP entry path".into());
        }
        total = total.checked_add(entry.size()).ok_or("ZIP size overflow")?;
        if total > 64 * 1024 * 1024 {
            return Err("ZIP exceeds size limit".into());
        }
        let name = entry.name().to_owned();
        let mut content = Vec::new();
        entry
            .read_to_end(&mut content)
            .map_err(|_| "cannot read ZIP entry")?;
        if entries.insert(name, content).is_some() {
            return Err("duplicate ZIP entry".into());
        }
    }
    for required in ["SHA256SUMS.txt", "patch.diff", "test_verification_log.json"] {
        if !entries.contains_key(required) {
            return Err("missing ZIP verification file".into());
        }
    }
    let mut files = BTreeMap::<String, String>::new();
    for (name, content) in &entries {
        if let Some(path) = name.strip_prefix("src/") {
            files.insert(
                path.to_owned(),
                String::from_utf8(content.clone()).map_err(|_| "invalid source UTF-8")?,
            );
        }
    }
    if files.is_empty() || (!multi_file && files.len() != 1) {
        return Err("invalid source files".into());
    }
    let actual = if multi_file {
        tree_sha256(&files)
    } else {
        sha(files.values().next().ok_or("missing source")?.as_bytes())
    };
    if actual != expected {
        return Err("source digest mismatch".into());
    }
    let sums =
        std::str::from_utf8(&entries["SHA256SUMS.txt"]).map_err(|_| "invalid checksum encoding")?;
    let mut checked = BTreeSet::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").ok_or("invalid checksum line")?;
        if !checked.insert(name.to_owned()) {
            return Err("duplicate checksum".into());
        }
        if name == "__SOURCE_TREE_SHA256__" {
            if digest != expected {
                return Err("tree checksum mismatch".into());
            }
        } else {
            let entry = entries.get(name).ok_or("checksum entry missing")?;
            if sha(entry) != digest {
                return Err("entry checksum mismatch".into());
            }
        }
    }
    if !checked.contains("__SOURCE_TREE_SHA256__")
        || entries
            .keys()
            .any(|name| name != "SHA256SUMS.txt" && !checked.contains(name))
    {
        return Err("ZIP entry is not checksummed".into());
    }
    let mut result =
        json!({"verified":true,"source_tree_sha256":actual,"files":files,"sha256sums":sums});
    if let Some(content) = entries.get("execution_evidence.json") {
        let evidence: Value =
            serde_json::from_slice(content).map_err(|_| "invalid execution evidence")?;
        verify_evidence(&evidence, expected)?;
        result["execution_evidence"] = evidence;
    }
    Ok(result)
}
