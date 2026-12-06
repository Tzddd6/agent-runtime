//! Content-addressed engineering deliveries. The coordinator supplies only
//! source files that have already passed the controlled evaluator.

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    error::Error,
    fmt::{self, Write as _},
    io::{self, Cursor, Read, Write},
};
use zip::{result::ZipError, write::SimpleFileOptions, CompressionMethod, ZipArchive, ZipWriter};

const SUMS: &str = "SHA256SUMS.txt";
const TREE_SUM: &str = "__SOURCE_TREE_SHA256__";
const TEST_LOG: &str = "test_verification_log.json";
const PATCH: &str = "patch.diff";
const PUBLIC_TEST: &str = "tests/test_public.py";
const EVIDENCE: &str = "execution_evidence.json";

const MULTI_FILE_README: &str = "# Verified controlled project\n\n\
Source files are under src/. Public tests are under tests/ for the multi-file fixture.\n\
Hidden evaluator tests are not distributed.\n\
\n\
Linux/macOS: PYTHONPATH=src python3 -m unittest discover -s tests -v\n\
PowerShell: $env:PYTHONPATH='src'; python -m unittest discover -s tests -v\n";
const SINGLE_FILE_README: &str =
    "# Verified single-file fixture\nSee test_verification_log.json for evaluator results.\n";

pub type SourceTree = BTreeMap<String, String>;

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Match the Python tree-hash framing, including normalized path separators
/// and the source length in UTF-8 bytes.
pub fn compute_tree_sha256(files: &SourceTree) -> String {
    let mut hash = Sha256::new();
    for (path, text) in files {
        let normalized = path.replace('\\', "/");
        hash.update(format!(
            "{}:{}\n",
            normalized.trim_start_matches('/'),
            text.len()
        ));
        hash.update(text.as_bytes());
        hash.update(b"\n");
    }
    format!("{:x}", hash.finalize())
}

/// Preserve public values while recursively suppressing evaluator context.
pub fn sanitize_context_for_model(payload: &Value) -> Value {
    match payload {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "reference_fix" | "reference_fix_files" | "heldout"
                    ) && !key.contains("test_hidden")
                })
                .map(|(key, value)| (key.clone(), sanitize_context_for_model(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(sanitize_context_for_model).collect()),
        value => value.clone(),
    }
}

/// The caller supplies the exact evaluated source, public fixture when
/// applicable, and the evaluator's unified diff. The Python compatibility
/// layer may continue using its existing diff generator for single files.
pub struct DeliveryInput<'a> {
    pub workflow_id: &'a str,
    pub project: &'a str,
    pub source_sha256: &'a str,
    pub files: &'a SourceTree,
    pub public_test: Option<&'a str>,
    pub unified_diff: &'a str,
    pub public: &'a Value,
    pub heldout: &'a Value,
    pub tests_intact: bool,
}

#[derive(Debug)]
pub enum DeliveryError {
    Invalid(String),
    Io(io::Error),
    Zip(ZipError),
    Json(serde_json::Error),
}

impl fmt::Display for DeliveryError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => out.write_str(message),
            Self::Io(error) => write!(out, "Delivery ZIP I/O: {error}"),
            Self::Zip(error) => write!(out, "Delivery ZIP format: {error}"),
            Self::Json(error) => write!(out, "Delivery report JSON: {error}"),
        }
    }
}

impl Error for DeliveryError {}

impl From<io::Error> for DeliveryError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<ZipError> for DeliveryError {
    fn from(error: ZipError) -> Self {
        Self::Zip(error)
    }
}

impl From<serde_json::Error> for DeliveryError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

fn invalid(message: impl Into<String>) -> DeliveryError {
    DeliveryError::Invalid(message.into())
}

fn portable_file_name(path: &str) -> bool {
    !path.contains(['\\', ':', '\0', '\r', '\n'])
        && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn verified_source_hash(
    files: &SourceTree,
    expected: &str,
    multi_file: bool,
) -> Result<String, DeliveryError> {
    let Some((_, first)) = files.first_key_value() else {
        return Err(invalid("Delivery ZIP contains no source files under src/"));
    };
    let actual = if multi_file {
        compute_tree_sha256(files)
    } else {
        if files.len() != 1 {
            return Err(invalid(
                "Single-file delivery requires exactly one source file",
            ));
        }
        sha256(first.as_bytes())
    };
    if actual != expected {
        return Err(invalid(format!(
            "Guardrail #5 mismatch: ZIP source SHA-256 ({actual}) != verified workspace SHA-256 ({expected})"
        )));
    }
    Ok(actual)
}

fn write_entry(
    archive: &mut ZipWriter<Cursor<Vec<u8>>>,
    name: &str,
    bytes: &[u8],
) -> Result<(), DeliveryError> {
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Deflated)
        .last_modified_time(zip::DateTime::default());
    archive.start_file(name, options)?;
    archive.write_all(bytes)?;
    Ok(())
}

fn write_verified_entry(
    archive: &mut ZipWriter<Cursor<Vec<u8>>>,
    sums: &mut String,
    name: &str,
    bytes: &[u8],
) -> Result<(), DeliveryError> {
    write_entry(archive, name, bytes)?;
    // Writing a String cannot fail.
    writeln!(sums, "{}  {name}", sha256(bytes)).expect("format into String");
    Ok(())
}

/// Build the same member and manifest layout as the Python writer. ZIP
/// compression bytes and report object member order may differ.
pub fn build_delivery_zip_bytes(
    input: &DeliveryInput<'_>,
) -> Result<(Vec<u8>, Value), DeliveryError> {
    build_delivery_zip_bytes_with_hash_mode(input, input.public_test.is_some())
}

/// Build a delivery archive while explicitly choosing single-file vs tree SHA-256
/// source hashing so single-file fixtures can also ship `tests/test_public.py`.
pub fn build_delivery_zip_bytes_with_hash_mode(
    input: &DeliveryInput<'_>,
    multi_file_hash: bool,
) -> Result<(Vec<u8>, Value), DeliveryError> {
    build_delivery_zip_bytes_with_evidence(input, multi_file_hash, None)
}

/// Build a delivery archive with optional `execution_evidence.json` cross-check metadata.
pub fn build_delivery_zip_bytes_with_evidence(
    input: &DeliveryInput<'_>,
    multi_file_hash: bool,
    evidence: Option<&Value>,
) -> Result<(Vec<u8>, Value), DeliveryError> {
    let source_hash = verified_source_hash(input.files, input.source_sha256, multi_file_hash)?;
    if let Some(ev) = evidence {
        verify_execution_evidence(ev, &source_hash)?;
    }

    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    let mut sums = String::new();
    for (name, source) in input.files {
        if !portable_file_name(name) {
            return Err(invalid("Invalid source path in delivery"));
        }
        write_verified_entry(
            &mut archive,
            &mut sums,
            &format!("src/{name}"),
            source.as_bytes(),
        )?;
    }

    let readme = if let Some(public_test) = input.public_test {
        write_verified_entry(&mut archive, &mut sums, PUBLIC_TEST, public_test.as_bytes())?;
        MULTI_FILE_README
    } else {
        SINGLE_FILE_README
    };
    write_verified_entry(&mut archive, &mut sums, "README.md", readme.as_bytes())?;
    write_verified_entry(
        &mut archive,
        &mut sums,
        PATCH,
        input.unified_diff.as_bytes(),
    )?;

    let report = json!({
        "workflow_id": input.workflow_id,
        "project": input.project,
        "verified_source_sha256": source_hash,
        "public": input.public,
        "heldout": input.heldout,
        "tests_intact": input.tests_intact,
    });
    let mut report_bytes = serde_json::to_vec_pretty(&report)?;
    report_bytes.push(b'\n');
    write_verified_entry(&mut archive, &mut sums, TEST_LOG, &report_bytes)?;
    if let Some(ev) = evidence {
        let mut ev_bytes = serde_json::to_vec_pretty(ev)?;
        ev_bytes.push(b'\n');
        write_verified_entry(&mut archive, &mut sums, EVIDENCE, &ev_bytes)?;
    }
    writeln!(sums, "{source_hash}  {TREE_SUM}").expect("format into String");
    write_entry(&mut archive, SUMS, sums.as_bytes())?;

    let bytes = archive.finish()?.into_inner();
    let metadata = json!({
        "workflow_id": input.workflow_id,
        "project": input.project,
        "zip_sha256": sha256(&bytes),
        "source_tree_sha256": source_hash,
        "files_included": input.files.keys().collect::<Vec<_>>(),
        "size_bytes": bytes.len(),
        "evidence_verified": evidence.is_some(),
    });
    Ok((bytes, metadata))
}

fn verify_execution_evidence(
    evidence: &Value,
    expected_source_sha256: &str,
) -> Result<(), DeliveryError> {
    if evidence["schema_version"] != 1
        || evidence["verified_source_sha256"].as_str() != Some(expected_source_sha256)
    {
        return Err(invalid("Execution evidence source hash mismatch"));
    }
    let cand_sha = evidence
        .get("candidate_sha256")
        .and_then(Value::as_str)
        .or_else(|| {
            evidence["model"]
                .get("patch_round_2")
                .filter(|v| !v.is_null())
                .unwrap_or(&evidence["model"]["patch"])
                .get("candidate_sha256")
                .and_then(Value::as_str)
        });
    if cand_sha != Some(expected_source_sha256) {
        return Err(invalid("Execution evidence candidate hash mismatch"));
    }
    let Some(resumed) = evidence["resumed"].as_bool() else {
        return Err(invalid("Invalid recovery evidence flag"));
    };
    if resumed {
        let workers = evidence["verification_workers"]
            .as_array()
            .ok_or_else(|| invalid("Resumed delivery requires verification worker receipts"))?;
        if !workers
            .iter()
            .any(|w| w["operation"].as_str() == Some("project.patch_check"))
        {
            return Err(invalid(
                "Resumed delivery missing project.patch_check worker receipt",
            ));
        }
    }
    Ok(())
}

fn check_central_directory(raw: &[u8], start: u64, file_count: usize) -> Result<(), DeliveryError> {
    // The ZIP reader indexes its central entries by name. Compare its
    // count with the stored directory so a discarded duplicate is rejected.
    let mut offset = usize::try_from(start).map_err(|_| invalid("Invalid ZIP directory offset"))?;
    for _ in 0..file_count {
        let header = raw
            .get(offset..offset.saturating_add(46))
            .filter(|header| header.starts_with(b"PK\x01\x02"))
            .ok_or_else(|| invalid("Invalid delivery ZIP directory"))?;
        let field_bytes = [28, 30, 32]
            .iter()
            .map(|&idx| u16::from_le_bytes([header[idx], header[idx + 1]]) as usize)
            .sum::<usize>();
        offset += 46 + field_bytes;
    }
    let end = raw
        .get(offset..)
        .ok_or_else(|| invalid("Invalid ZIP directory length"))?;
    if end.starts_with(b"PK\x01\x02") {
        return Err(invalid("Duplicate delivery ZIP entry"));
    }
    Ok(())
}

/// Check the workspace source hash and every archive entry named by the
/// manifest, reject ambiguous members, and return the decoded source tree.
pub fn verify_delivery_zip_bytes(
    zip_bytes: &[u8],
    expected_source_sha256: &str,
    multi_file: bool,
) -> Result<Value, DeliveryError> {
    let mut archive = ZipArchive::new(Cursor::new(zip_bytes))?;
    check_central_directory(zip_bytes, archive.central_directory_start(), archive.len())?;
    let mut files = SourceTree::new();
    let mut digests = BTreeMap::new();
    let mut sums = None;
    let mut evidence: Option<Value> = None;

    let mut remaining_expanded: u64 = 64 * 1024 * 1024;
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name().to_owned();
        let directory = entry.is_dir();
        if !portable_file_name(name.trim_end_matches('/'))
            || (!directory && !portable_file_name(&name))
            || entry
                .unix_mode()
                .is_some_and(|mode| mode & 0o170000 == 0o120000)
        {
            return Err(invalid("Unsafe delivery ZIP entry"));
        }
        if directory {
            continue;
        }
        let mut raw = Vec::new();
        let read_bytes = io::Read::read_to_end(
            &mut (&mut entry).take(remaining_expanded + 1),
            &mut raw,
        )? as u64;
        if read_bytes > remaining_expanded {
            return Err(invalid("Delivery ZIP expanded size exceeds 64 MiB limit"));
        }
        remaining_expanded -= read_bytes;
        if name == SUMS {
            let text = String::from_utf8(raw)
                .map_err(|_| invalid("Delivery ZIP SHA256SUMS is not valid UTF-8"))?;
            sums = Some(text);
        } else if name == EVIDENCE {
            digests.insert(name, sha256(&raw));
            evidence = Some(serde_json::from_slice(&raw)?);
        } else if let Some(relative) = name.strip_prefix("src/") {
            let source = String::from_utf8(raw)
                .map_err(|_| invalid("Delivery ZIP source file is not valid UTF-8"))?;
            digests.insert(name.clone(), sha256(source.as_bytes()));
            files.insert(relative.to_owned(), source);
        } else {
            digests.insert(name, sha256(&raw));
        }
    }

    let sums = sums
        .filter(|_| {
            digests.contains_key(PATCH)
                && digests.contains_key(TEST_LOG)
                && (!multi_file || digests.contains_key(PUBLIC_TEST))
        })
        .ok_or_else(|| invalid("Delivery ZIP is missing required verification files"))?;
    let recomputed = verified_source_hash(&files, expected_source_sha256, multi_file)?;

    let mut tree_sum_verified = false;
    for line in sums.trim_end_matches(['\r', '\n']).lines() {
        let (digest, name) = line
            .split_once("  ")
            .ok_or_else(|| invalid("Malformed SHA256SUMS.txt entry"))?;
        if name == TREE_SUM {
            if tree_sum_verified || digest != expected_source_sha256 {
                return Err(invalid(
                    "SHA256SUMS.txt tree hash does not match expected_source_sha256",
                ));
            }
            tree_sum_verified = true;
        } else if digests.remove(name).as_deref() != Some(digest) {
            return Err(invalid(format!("SHA256SUMS.txt entry mismatch for {name}")));
        }
    }
    if !tree_sum_verified || !digests.is_empty() {
        return Err(invalid("SHA256SUMS.txt does not cover every delivery file"));
    }
    if let Some(ev) = evidence.as_ref() {
        verify_execution_evidence(ev, &recomputed)?;
    }

    Ok(json!({
        "verified": true,
        "source_tree_sha256": recomputed,
        "files": files,
        "sha256sums": sums,
        "evidence_verified": evidence.is_some(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_hash_matches_python_utf8_framing() {
        let sources = SourceTree::from([
            ("nested/中.py".into(), "print('中')\n".into()),
            ("a.py".into(), "é\r\n".into()),
            ("\\z.py".into(), "🐍\n".into()),
        ]);
        assert_eq!(
            compute_tree_sha256(&sources),
            "c87a0996aca89f9342223cf80122721d0ca6df10de6edad291be8d319ee4d947"
        );
    }

    #[test]
    fn removes_forbidden_keys_recursively_without_modifying_source_strings() {
        let original = json!({
            "source": "# test_hidden",
            "reference_fix": "secret",
            "items": [{"tests/test_hidden.py": "secret", "heldout": "secret", "public": {"n": 1}}],
            "details": {"reference_fix_files": {}, "prefix_test_hidden_suffix": 2}
        });
        assert_eq!(
            sanitize_context_for_model(&original),
            json!({"source": "# test_hidden", "items": [{"public": {"n": 1}}], "details": {}})
        );
    }

    #[test]
    fn writes_deterministic_deliveries_and_rejects_tampered_source() {
        let sources = SourceTree::from([("a.py".into(), "a = 42\n".into())]);
        for public_test in [None, Some("import unittest\n")] {
            let source_hash = if public_test.is_some() {
                compute_tree_sha256(&sources)
            } else {
                sha256(sources["a.py"].as_bytes())
            };
            let input = DeliveryInput {
                workflow_id: "test",
                project: "pricing",
                source_sha256: &source_hash,
                files: &sources,
                public_test,
                unified_diff: "test diff\n",
                public: &Value::Null,
                heldout: &Value::Null,
                tests_intact: true,
            };
            let (blob, metadata) = build_delivery_zip_bytes(&input).unwrap();
            assert_eq!(build_delivery_zip_bytes(&input).unwrap().0, blob);
            assert_eq!(metadata["zip_sha256"], sha256(&blob));
            let replay =
                verify_delivery_zip_bytes(&blob, &source_hash, public_test.is_some()).unwrap();
            assert_eq!(replay["files"]["a.py"], "a = 42\n");
            assert!(
                verify_delivery_zip_bytes(&blob, &"0".repeat(64), public_test.is_some()).is_err()
            );
            assert!(verify_delivery_zip_bytes(
                &blob[..blob.len() / 2],
                &source_hash,
                public_test.is_some()
            )
            .is_err());
        }
    }

    #[test]
    fn rejects_unverified_paths_and_missing_sum_entries() {
        let source = "a = 42\n";
        let digest = sha256(source.as_bytes());
        let sources = SourceTree::from([("../a.py".into(), source.into())]);
        let input = DeliveryInput {
            workflow_id: "test",
            project: "pricing",
            source_sha256: &digest,
            files: &sources,
            public_test: None,
            unified_diff: "",
            public: &Value::Null,
            heldout: &Value::Null,
            tests_intact: true,
        };
        assert!(build_delivery_zip_bytes(&input).is_err());

        let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
        write_entry(&mut archive, "src/a.py", source.as_bytes()).unwrap();
        write_entry(&mut archive, PATCH, b"").unwrap();
        write_entry(&mut archive, TEST_LOG, b"{}").unwrap();
        let manifest = format!("{digest}  src/a.py\n{digest}  {TREE_SUM}\n");
        write_entry(&mut archive, SUMS, manifest.as_bytes()).unwrap();
        let bytes = archive.finish().unwrap().into_inner();
        assert!(verify_delivery_zip_bytes(&bytes, &digest, false).is_err());
    }

    #[test]
    fn single_file_delivery_with_public_test_verifies_unpacked_hash() {
        let source = "def add(a, b):\n    return a + b\n";
        let digest = sha256(source.as_bytes());
        let sources = SourceTree::from([("pricing.py".into(), source.into())]);
        let input = DeliveryInput {
            workflow_id: "wf1",
            project: "pricing",
            source_sha256: &digest,
            files: &sources,
            public_test: Some("import unittest\n"),
            unified_diff: "",
            public: &Value::Null,
            heldout: &Value::Null,
            tests_intact: true,
        };
        let (blob, meta) = build_delivery_zip_bytes_with_hash_mode(&input, false).unwrap();
        assert_eq!(meta["source_tree_sha256"], digest);
        let replay = verify_delivery_zip_bytes(&blob, &digest, false).unwrap();
        assert_eq!(replay["files"]["pricing.py"], source);
        let mut archive = ZipArchive::new(Cursor::new(blob)).unwrap();
        assert!(archive.by_name(PUBLIC_TEST).is_ok());
    }

    #[test]
    fn delivery_zip_rejects_tampered_execution_evidence() {
        let source = "def add(a, b):\n    return a + b\n";
        let digest = sha256(source.as_bytes());
        let sources = SourceTree::from([("pricing.py".into(), source.into())]);
        let input = DeliveryInput {
            workflow_id: "wf_ev",
            project: "pricing",
            source_sha256: &digest,
            files: &sources,
            public_test: Some("import unittest\n"),
            unified_diff: "",
            public: &Value::Null,
            heldout: &Value::Null,
            tests_intact: true,
        };
        let valid_ev = json!({
            "schema_version": 1,
            "verified_source_sha256": digest,
            "candidate_sha256": digest,
            "resumed": true,
            "verification_workers": [{"operation": "project.patch_check", "reclaimed": true}],
        });
        let (blob, meta) =
            build_delivery_zip_bytes_with_evidence(&input, false, Some(&valid_ev)).unwrap();
        assert_eq!(meta["evidence_verified"], true);
        let replay = verify_delivery_zip_bytes(&blob, &digest, false).unwrap();
        assert_eq!(replay["evidence_verified"], true);

        let bad_ev = json!({
            "schema_version": 1,
            "verified_source_sha256": digest,
            "candidate_sha256": "0".repeat(64),
            "resumed": false,
        });
        assert!(build_delivery_zip_bytes_with_evidence(&input, false, Some(&bad_ev)).is_err());

        let missing_worker_ev = json!({
            "schema_version": 1,
            "verified_source_sha256": digest,
            "candidate_sha256": digest,
            "resumed": true,
            "verification_workers": [],
        });
        assert!(
            build_delivery_zip_bytes_with_evidence(&input, false, Some(&missing_worker_ev))
                .is_err()
        );
    }
}
