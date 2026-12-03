use rustpython_ast::{self as ast, Visitor};
use rustpython_parser::Parse;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const METHODS: &[&str] = &[
    "strip",
    "split",
    "lower",
    "startswith",
    "join",
    "replace",
    "casefold",
    "endswith",
];

struct Guard {
    allowed_calls: BTreeSet<String>,
    top_level_imports: BTreeSet<u32>,
    valid: bool,
}

impl Visitor for Guard {
    fn visit_stmt(&mut self, node: ast::Stmt) {
        match &node {
            ast::Stmt::ClassDef(_)
            | ast::Stmt::Global(_)
            | ast::Stmt::Nonlocal(_)
            | ast::Stmt::AsyncFunctionDef(_)
            | ast::Stmt::Import(_)
            | ast::Stmt::While(_)
            | ast::Stmt::For(_)
            | ast::Stmt::Try(_)
            | ast::Stmt::With(_) => self.valid = false,
            ast::Stmt::ImportFrom(item)
                if !self
                    .top_level_imports
                    .contains(&u32::from(item.range.start())) =>
            {
                self.valid = false
            }
            _ => {}
        }
        if self.valid {
            self.generic_visit_stmt(node);
        }
    }

    fn visit_expr(&mut self, node: ast::Expr) {
        match &node {
            ast::Expr::Name(item) if item.id.as_str().starts_with('_') => self.valid = false,
            ast::Expr::Attribute(item) if !METHODS.contains(&item.attr.as_str()) => {
                self.valid = false
            }
            ast::Expr::Lambda(_) => self.valid = false,
            ast::Expr::Call(item) => match item.func.as_ref() {
                ast::Expr::Name(name) if self.allowed_calls.contains(name.id.as_str()) => {}
                ast::Expr::Attribute(attribute) if METHODS.contains(&attribute.attr.as_str()) => {}
                _ => self.valid = false,
            },
            _ => {}
        }
        if self.valid {
            self.generic_visit_expr(node);
        }
    }
}

fn canonical(project: &str) -> &str {
    match project {
        "integer-pricing" => "pricing",
        "time-intervals" => "intervals",
        "text-normalization" => "text_normalization",
        "order-service" => "order_service",
        name => name,
    }
}

fn validate_source(source: &str, signatures: &Value, imports: &[String]) -> Result<String, String> {
    let source = format!("{}\n", source.trim());
    let program = ast::Suite::parse(&source, "<patch>").map_err(|_| "invalid Python syntax")?;
    let signatures = signatures.as_object().ok_or("invalid project signatures")?;
    let mut names = BTreeSet::new();
    let mut imported = BTreeSet::new();
    let mut top_level_imports = BTreeSet::new();
    for node in &program {
        match node {
            ast::Stmt::FunctionDef(function) => {
                let Some(expected) = signatures
                    .get(function.name.as_str())
                    .and_then(Value::as_array)
                else {
                    return Err("function signature mismatch".into());
                };
                let args = &function.args;
                if function.returns.is_some()
                    || !function.decorator_list.is_empty()
                    || !args.kwonlyargs.is_empty()
                    || args
                        .posonlyargs
                        .iter()
                        .chain(args.args.iter())
                        .any(|arg| arg.default.is_some())
                    || args.args.len() != expected.len()
                    || args
                        .args
                        .iter()
                        .zip(expected)
                        .any(|(arg, expected)| Some(arg.def.arg.as_str()) != expected.as_str())
                {
                    return Err("function signature mismatch".into());
                }
                names.insert(function.name.to_string());
            }
            ast::Stmt::ImportFrom(import) => {
                if import
                    .level
                    .as_ref()
                    .is_some_and(|level| level.to_u32() != 0)
                    || !import
                        .module
                        .as_ref()
                        .is_some_and(|module| imports.iter().any(|name| name == module.as_str()))
                {
                    return Err("disallowed import".into());
                }
                for alias in &import.names {
                    if alias.asname.is_some() || alias.name.as_str().starts_with('_') {
                        return Err("disallowed import".into());
                    }
                    imported.insert(alias.name.to_string());
                }
                top_level_imports.insert(u32::from(import.range.start()));
            }
            _ => return Err("invalid top-level statement".into()),
        }
    }
    if names != signatures.keys().cloned().collect() {
        return Err("missing required functions".into());
    }
    let mut allowed_calls: BTreeSet<_> = signatures.keys().cloned().collect();
    allowed_calls.extend(imported);
    allowed_calls.extend(
        ["ValueError", "min", "max", "len", "abs", "bool", "int"]
            .iter()
            .map(|s| s.to_string()),
    );
    let mut guard = Guard {
        allowed_calls,
        top_level_imports,
        valid: true,
    };
    for statement in program {
        guard.visit_stmt(statement);
    }
    if !guard.valid {
        return Err("disallowed Python construct".into());
    }
    Ok(source)
}

/// Validate a controlled engineering candidate against the embedded project specification.
/// A multi-file result is returned as an object of normalized, validated sources.
pub fn validate_candidate(project: &str, raw: &Value) -> Result<Value, String> {
    let project = canonical(project);
    let specs: Value = serde_json::from_str(include_str!("../assets/engineering-specs.json"))
        .expect("valid project specifications");
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json"))
            .expect("valid project manifests");
    let spec = specs.get(project).ok_or("unknown controlled project")?;
    let parsed = if let Some(text) = raw.as_str() {
        serde_json::from_str::<Value>(text).unwrap_or_else(|_| raw.clone())
    } else {
        raw.clone()
    };
    if spec["multi_file"] != true {
        let source = parsed
            .get("source")
            .and_then(Value::as_str)
            .or_else(|| raw.as_str())
            .ok_or("source is required")?;
        return Ok(Value::String(validate_source(
            source,
            &spec["signatures"],
            &[],
        )?));
    }
    let input = if parsed["files"].is_object() {
        parsed["files"].clone()
    } else if !parsed["source"].is_null() {
        if let Some(text) = parsed["source"].as_str() {
            serde_json::from_str(text).map_err(|_| "invalid files")?
        } else {
            parsed["source"].clone()
        }
    } else {
        parsed
    };
    let input = input
        .as_object()
        .filter(|input| !input.is_empty())
        .ok_or("files are required")?;
    let editable = spec["editable_files"]
        .as_array()
        .ok_or("invalid project specification")?;
    let mut files: Map<String, Value> = manifests[project]["files"]
        .as_object()
        .cloned()
        .ok_or("missing project files")?;
    for (path, content) in input {
        let path = path.replace('\\', "/").trim_start_matches('/').to_owned();
        if path.starts_with("tests/")
            || path.contains("test_")
            || !editable.iter().any(|item| item.as_str() == Some(&path))
            || content.as_str().is_none_or(|text| text.trim().is_empty())
        {
            return Err("invalid editable file".into());
        }
        files.insert(path, content.clone());
    }
    let mut output = Map::new();
    for item in editable {
        let path = item.as_str().ok_or("invalid editable file")?;
        let imports: Vec<String> = spec["allowed_imports"][path]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let source = files[path].as_str().ok_or("missing editable source")?;
        output.insert(
            path.to_owned(),
            Value::String(validate_source(
                source,
                &spec["signatures"][path],
                &imports,
            )?),
        );
    }
    Ok(Value::Object(output))
}

/// Compute the same sorted path/content digest used by the Python engineering tools.
pub fn tree_sha256(files: &BTreeMap<String, String>) -> String {
    let mut hasher = Sha256::new();
    for (path, content) in files {
        let path = path.replace('\\', "/");
        hasher.update(format!(
            "{}:{}\n",
            path.trim_start_matches('/'),
            content.len()
        ));
        hasher.update(content.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

pub fn candidate_sha256(project: &str, raw: &Value) -> Result<String, String> {
    let candidate = validate_candidate(project, raw)?;
    if let Some(source) = candidate.as_str() {
        return Ok(format!("{:x}", Sha256::digest(source.as_bytes())));
    }
    let files: BTreeMap<String, String> =
        serde_json::from_value(candidate).map_err(|_| "invalid candidate")?;
    Ok(tree_sha256(&files))
}

/// Bind the manifest and fixed test set to an immutable input version.
pub fn input_version(project: &str, manifest: &Value) -> Result<String, String> {
    let specs: Value = serde_json::from_str(include_str!("../assets/engineering-test-specs.json"))
        .expect("valid engineering test specifications");
    let tests = specs
        .get(canonical(project))
        .ok_or("unknown controlled project")?;
    let value = serde_json::json!({"manifest": manifest, "tests": tests});
    let bytes = serde_json::to_vec(&value).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

/// Return a verified receipt for the controlled pre-start Worker interruption.
pub fn interrupted_worker(saved: &Value, workflow: &str) -> Option<Value> {
    let states = saved["states"].as_object()?;
    if states.get("patch")?.as_str()? != "succeeded"
        || states.get("verify")?.as_str()? != "interrupted"
        || states.get("review")?.as_str()? != "waiting"
        || states.get("answer")?.as_str()? != "waiting"
        || states
            .iter()
            .any(|(task, state)| state == "running" || (state == "interrupted" && task != "verify"))
    {
        return None;
    }
    let event = saved["events"]
        .as_array()?
        .iter()
        .rev()
        .find(|event| event["task_id"] == "verify")?;
    let worker = &event["worker"];
    if event["state"] != "interrupted"
        || !matches!(
            worker["operation"].as_str(),
            Some("project.patch_check" | "project.verify_group")
        )
        || worker["agent"].as_str()? != format!("{workflow}-tester_agent")
        || worker["reclaimed"] != true
        || worker["interrupted_before_start"] != true
        || worker["returncode"].as_i64().is_none_or(|code| code == 0)
    {
        return None;
    }
    Some(worker.clone())
}

pub fn delivery_evidence(
    saved: &Value,
    version: &str,
    source_sha: &str,
    model: &Value,
    workers: &Value,
    resume_calls: Option<u64>,
) -> Result<Value, String> {
    let events = saved["events"]
        .as_array()
        .ok_or("missing workflow events")?;
    let mut nodes = Vec::with_capacity(events.len());
    for event in events {
        let mut node = Map::new();
        for key in [
            "task_id",
            "agent",
            "attempt",
            "state",
            "input_refs",
            "input_version",
            "result_sha256",
            "context_ref",
            "time",
        ] {
            if let Some(value) = event.get(key) {
                node.insert(key.to_owned(), value.clone());
            }
        }
        nodes.push(Value::Object(node));
    }
    Ok(
        serde_json::json!({"schema_version":1,"workflow_id":saved["workflow_id"],"input_version":version,
        "nodes":nodes,"model":model,"verification_workers":workers,"verified_source_sha256":source_sha,
        "resumed":resume_calls.is_some(),"model_calls_during_resume":resume_calls}),
    )
}

fn run_worker(payload: &Value) -> Result<Value, String> {
    let mut output = tempfile::tempfile().map_err(|_| "cannot create worker output")?;
    let stdout = output
        .try_clone()
        .map_err(|_| "cannot open worker output")?;
    let mut command = Command::new("/usr/bin/python3");
    command
        .args(["-I", "-B", "-c", include_str!("engineering_worker.py")])
        .env_clear()
        .env("LANG", "C.UTF-8")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::null());
    crate::process_lifetime::terminate_with_parent(&mut command);
    let mut child = command
        .spawn()
        .map_err(|_| "cannot start Python test worker")?;
    let write_result = child
        .stdin
        .take()
        .ok_or("worker input unavailable")
        .and_then(|mut input| {
            serde_json::to_writer(&mut input, payload).map_err(|_| "cannot send worker input")
        });
    if let Err(message) = write_result {
        let _ = child.kill();
        let _ = child.wait();
        return Err(message.into());
    }
    let start = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if start.elapsed() < Duration::from_secs(6) => {
                std::thread::sleep(Duration::from_millis(10))
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("test worker timed out".into());
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("cannot wait for test worker".into());
            }
        }
    };
    if !status.success() {
        return Err("test worker failed".into());
    }
    output.rewind().map_err(|_| "cannot read worker output")?;
    let mut bytes = Vec::new();
    output
        .take(1_048_577)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read worker output")?;
    if bytes.len() > 1_048_576 {
        return Err("worker output exceeds limit".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid worker output".into())
}

/// Validate and execute the fixed test suites for a single-file controlled project.
pub fn run_single_file_check(project: &str, raw: &Value) -> Result<Value, String> {
    let project = canonical(project);
    let source = validate_candidate(project, raw)?;
    let source = source
        .as_str()
        .ok_or("multi-file execution is not available")?;
    let specs: Value = serde_json::from_str(include_str!("../assets/engineering-test-specs.json"))
        .expect("valid engineering test specifications");
    let tests = specs[project]
        .as_array()
        .ok_or("single-file tests unavailable")?;
    let payload = serde_json::json!({"source":source,"public":tests[0],"heldout":tests[1]});
    let mut result = run_worker(&payload)?;
    result["project"] = serde_json::json!(project);
    result["source"] = serde_json::json!(source);
    result["source_sha256"] = serde_json::json!(format!("{:x}", Sha256::digest(source.as_bytes())));
    Ok(result)
}

fn test_hashes(root: &std::path::Path) -> Result<BTreeMap<String, String>, String> {
    fn collect(
        root: &std::path::Path,
        directory: &std::path::Path,
        result: &mut BTreeMap<String, String>,
    ) -> Result<(), String> {
        for entry in std::fs::read_dir(directory).map_err(|_| "cannot read test directory")? {
            let entry = entry.map_err(|_| "cannot read test directory")?;
            let kind = entry.file_type().map_err(|_| "cannot inspect test file")?;
            if kind.is_symlink() {
                return Err("test directory contains a symlink".into());
            }
            if kind.is_dir() {
                collect(root, &entry.path(), result)?;
            } else if entry.path().extension().is_some_and(|ext| ext == "py") {
                let path = entry.path();
                let relative = path
                    .strip_prefix(root)
                    .map_err(|_| "invalid test path")?
                    .to_str()
                    .ok_or("invalid test path")?
                    .replace('\\', "/");
                let bytes = std::fs::read(path).map_err(|_| "cannot read test file")?;
                result.insert(relative, format!("{:x}", Sha256::digest(bytes)));
            }
        }
        Ok(())
    }
    let mut hashes = BTreeMap::new();
    collect(root, &root.join("tests"), &mut hashes)?;
    Ok(hashes)
}

pub const VERIFY_GROUP_IDS: [&str; 4] = [
    "verify_public_0",
    "verify_public_1",
    "verify_heldout_0",
    "verify_heldout_1",
];

/// Canonical parameters used both for worker dispatch and independent receipt validation.
pub fn group_parameters(
    project: &str,
    normalized_files: &Value,
    index: usize,
    version: &str,
) -> Value {
    serde_json::json!({"project":project,"files":normalized_files,"group":index,"input_version":version})
}

enum MultiCheck<'a> {
    Whole,
    Group(usize),
    Assemble(&'a [&'a Value]),
}

/// Run one deterministic subset of the embedded tests in a fresh controlled workspace.
pub fn run_verify_group(
    project: &str,
    raw: &Value,
    index: usize,
    version: &str,
) -> Result<Value, String> {
    if index >= VERIFY_GROUP_IDS.len() {
        return Err("invalid engineering verification group".into());
    }
    run_multi_check(project, raw, MultiCheck::Group(index), Some(version))
}

/// Only the role graph calls this with internally produced, previously committed group results.
pub fn assemble_verify_groups(
    project: &str,
    raw: &Value,
    groups: &[&Value],
    version: &str,
) -> Result<Value, String> {
    let mut checked = run_multi_check(project, raw, MultiCheck::Assemble(groups), Some(version))?;
    let hashes = groups
        .iter()
        .map(|group| serde_json::to_vec(group).map(|bytes| format!("{:x}", Sha256::digest(bytes))))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    checked["verification_groups"] = serde_json::json!(hashes);
    Ok(checked)
}

pub fn run_multi_file_check(project: &str, raw: &Value) -> Result<Value, String> {
    run_multi_check(project, raw, MultiCheck::Whole, None)
}

fn combined_suite(groups: &[&Value]) -> Result<Value, String> {
    let mut result = serde_json::json!({"success":true,"timed_out":false,"exit_code":0});
    for key in [
        "total",
        "tests_run",
        "passed",
        "skipped",
        "failed",
        "failures",
        "errors",
    ] {
        let mut sum = 0u64;
        for group in groups {
            sum = sum
                .checked_add(
                    group["tests"][key]
                        .as_u64()
                        .ok_or("invalid verification counts")?,
                )
                .ok_or("invalid verification counts")?;
        }
        result[key] = serde_json::json!(sum);
    }
    result["success"] = serde_json::json!(groups.iter().all(|g| g["tests"]["success"] == true));
    if groups[0]["tests"]["log"].is_string() {
        result["log"] = serde_json::json!(
            groups
                .iter()
                .filter_map(|g| g["tests"]["log"].as_str())
                .collect::<Vec<_>>()
                .join("\n")
        );
        result["details"] = Value::Array(
            groups
                .iter()
                .filter_map(|g| g["tests"]["details"].as_array())
                .flatten()
                .cloned()
                .collect(),
        );
    }
    Ok(result)
}

fn run_multi_check(
    project: &str,
    raw: &Value,
    mode: MultiCheck<'_>,
    version: Option<&str>,
) -> Result<Value, String> {
    let project = canonical(project);
    let validated: BTreeMap<String, String> =
        serde_json::from_value(validate_candidate(project, raw)?)
            .map_err(|_| "multi-file candidate required")?;
    let manifests: Value =
        serde_json::from_str(include_str!("../assets/engineering-projects.json"))
            .expect("valid project manifests");
    let specs: Value = serde_json::from_str(include_str!("../assets/engineering-specs.json"))
        .expect("valid project specifications");
    let test_specs: Value =
        serde_json::from_str(include_str!("../assets/engineering-test-specs.json"))
            .expect("valid test specifications");
    let test_specs = test_specs[project]
        .as_object()
        .ok_or("missing multi-file tests")?;
    if test_specs.len() != 2
        || !test_specs.contains_key("tests/test_public.py")
        || !test_specs.contains_key("tests/test_hidden.py")
    {
        return Err("invalid fixed test specification".into());
    }
    let workspace = tempfile::tempdir().map_err(|_| "cannot create test workspace")?;
    let root = workspace.path();
    std::fs::create_dir(root.join("tests")).map_err(|_| "cannot create test directory")?;
    let mut expected_hashes = BTreeMap::new();
    for (path, content) in test_specs {
        let content = content.as_str().ok_or("invalid fixed test")?;
        std::fs::write(root.join(path), content).map_err(|_| "cannot write fixed test")?;
        expected_hashes.insert(
            path.clone(),
            format!("{:x}", Sha256::digest(content.as_bytes())),
        );
    }
    if test_hashes(root)? != expected_hashes {
        return Err("test integrity check failed".into());
    }
    for (path, source) in &validated {
        if std::path::Path::new(path).components().count() != 1 {
            return Err("invalid source path".into());
        }
        std::fs::write(root.join(path), source).map_err(|_| "cannot write candidate source")?;
    }
    let root_str = root.to_str().ok_or("invalid workspace path")?;
    let source_hash = tree_sha256(&validated);
    let verifier_sha = format!(
        "{:x}",
        Sha256::digest(include_bytes!("engineering_worker.py"))
    );
    if let Some(expected) = version
        && input_version(project, &manifests[project])? != expected
    {
        return Err("verification input version changed".into());
    }
    let (public, heldout) = match mode {
        MultiCheck::Whole => (
            run_worker(
                &serde_json::json!({"mode":"unittest","workspace":root_str,"test":"test_public.py"}),
            )?,
            run_worker(
                &serde_json::json!({"mode":"unittest","workspace":root_str,"test":"test_hidden.py"}),
            )?,
        ),
        MultiCheck::Group(index) => {
            let test = if index < 2 {
                "test_public.py"
            } else {
                "test_hidden.py"
            };
            let mut tests = run_worker(
                &serde_json::json!({"mode":"unittest","workspace":root_str,"test":test,"shard":index % 2}),
            )?;
            if tests["tests_run"].as_u64().unwrap_or(0) == 0
                || test_hashes(root)? != expected_hashes
            {
                return Err("empty group or changed test inputs".into());
            }
            for (path, source) in &validated {
                if std::fs::read(root.join(path)).map_err(|_| "cannot read candidate source")?
                    != source.as_bytes()
                {
                    return Err("candidate source changed during tests".into());
                }
            }
            if index >= 2 {
                let fields = tests.as_object_mut().ok_or("invalid test output")?;
                fields.remove("details");
                fields.remove("log");
            }
            return Ok(
                serde_json::json!({"schema":1,"project":project,"group":index,"source_sha256":source_hash,
                "input_version":version,"verifier_sha256":verifier_sha,"tests":tests}),
            );
        }
        MultiCheck::Assemble(groups) => {
            if groups.len() != VERIFY_GROUP_IDS.len()
                || groups.iter().enumerate().any(|(index, group)| {
                    group["schema"] != 1
                        || group["project"] != project
                        || group["group"].as_u64() != Some(index as u64)
                        || group["source_sha256"] != source_hash
                        || group["input_version"].as_str() != version
                        || group["verifier_sha256"] != verifier_sha
                })
            {
                return Err("verification group identity mismatch".into());
            }
            (combined_suite(&groups[..2])?, combined_suite(&groups[2..])?)
        }
    };
    let after_hashes = test_hashes(root)?;
    if after_hashes != expected_hashes {
        return Err("test integrity check failed".into());
    }
    let editable = specs[project]["editable_files"]
        .as_array()
        .ok_or("invalid editable files")?;
    let mut disk_files = BTreeMap::new();
    let mut file_hashes = BTreeMap::new();
    let mut diffs = Vec::new();
    let mut source_entries = Vec::new();
    for name in editable {
        let path = name.as_str().ok_or("invalid editable file")?;
        let source =
            std::fs::read_to_string(root.join(path)).map_err(|_| "cannot read candidate source")?;
        if validated.get(path) != Some(&source) {
            return Err("candidate source changed during tests".into());
        }
        let original = manifests[project]["files"][path]
            .as_str()
            .ok_or("missing original source")?;
        let before = crate::kernel::split_lines_with_endings(original);
        let after = crate::kernel::split_lines_with_endings(&source);
        let mut diff = difflib::unified_diff(
            &before,
            &after,
            &format!("a/{path}"),
            &format!("b/{path}"),
            "",
            "",
            3,
        );
        if !diff.is_empty() {
            diff[0] = format!("--- a/{path}\n");
            diff[1] = format!("+++ b/{path}\n");
            diffs.push(diff.concat());
        }
        source_entries.push(format!(
            "  {}: {}",
            serde_json::to_string(path).map_err(|_| "invalid path")?,
            serde_json::to_string(&source).map_err(|_| "invalid source")?
        ));
        file_hashes.insert(
            path.to_owned(),
            format!("{:x}", Sha256::digest(source.as_bytes())),
        );
        disk_files.insert(path.to_owned(), source);
    }
    let hash = tree_sha256(&disk_files);
    let source = format!("{{\n{}\n}}", source_entries.join(",\n"));
    let mut safe_heldout = Map::new();
    for key in [
        "total",
        "tests_run",
        "passed",
        "skipped",
        "failed",
        "failures",
        "errors",
        "timed_out",
        "exit_code",
        "success",
    ] {
        safe_heldout.insert(key.to_owned(), heldout[key].clone());
    }
    let failing_count = public["failed"].as_u64().unwrap_or(0)
        + public["errors"].as_u64().unwrap_or(0)
        + heldout["failed"].as_u64().unwrap_or(0)
        + heldout["errors"].as_u64().unwrap_or(0);
    Ok(
        serde_json::json!({"project":project,"multi_file":true,"success":public["success"] == true && heldout["success"] == true,
        "files":disk_files,"file_hashes":file_hashes,"test_hashes":after_hashes,"tests_intact":true,"unified_diff":diffs.join("\n"),
        "source":source,"source_sha256":hash,"tree_sha256":hash,"workspace_written":true,"public":public,
        "heldout":safe_heldout,"failing_count":failing_count}),
    )
}

pub fn run_check(project: &str, raw: &Value) -> Result<Value, String> {
    let project = canonical(project);
    let specs: Value = serde_json::from_str(include_str!("../assets/engineering-specs.json"))
        .expect("valid project specifications");
    if specs.get(project).is_none() {
        return Err("unknown controlled project".into());
    }
    if specs[project]["multi_file"] == true {
        run_multi_file_check(project, raw)
    } else {
        run_single_file_check(project, raw)
    }
}
