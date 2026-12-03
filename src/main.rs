mod attachments;
mod callbacks;
mod chat;
mod conversation;
mod document_parser;
mod engineering_chat;
mod jobs;
mod knowledge;
mod legacy_web;
mod mcp_server;
mod memory_barrier;
mod python_import;
mod resident_worker;
mod role_graph;
mod round_robin;
mod scenarios;
mod scheduling_comparison;
mod server;
mod syscall_queue;
mod telemetry;
mod terminal;
mod worker;

use rust_runtime::{
    AdmissionTimeout, Config, ContextStore, Execution, KernelServices, Operation, Result, Store,
    TaskError, Workflow, WorkflowContexts, execute_with_options,
};
use serde::Deserialize;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(default)]
    config: Config,
    workflows: Vec<Workflow>,
    #[serde(default)]
    resume: bool,
    #[serde(default)]
    adopt_python_snapshot: bool,
    #[serde(default)]
    callback_options: Option<callbacks::LegacyOptions>,
    #[serde(default)]
    python_plan_signature: Option<String>,
}

const USAGE: &str = "Usage: rust-runtime run INPUT.json [--state DIR] [--resume]
       rust-runtime benchmark INPUT.json FIXTURE.py [--state DIR]
       rust-runtime tau-session MODEL LEDGER.json LIMIT_CNY MAX_CALLS
       rust-runtime workflow-checkpoint show|purge|discard-imported STATE_DIR WORKFLOW_ID
       rust-runtime import-python-state PYTHON_DIR RUST_DIR
       rust-runtime serve PORT [--state DIR]
       rust-runtime mcp";

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next();
    if mode.as_deref().is_some_and(|value| value == "__model_host") {
        return rust_runtime::model_host::serve();
    }
    if mode.as_deref().is_some_and(|value| value == "__worker") {
        return worker::child_main();
    }
    if mode
        .as_deref()
        .is_some_and(|value| value == "__resident_worker")
    {
        return resident_worker::child_main();
    }
    if mode.as_deref().is_some_and(|value| value == "mcp") {
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        return mcp_server::serve();
    }
    if mode
        .as_deref()
        .is_some_and(|value| value == "import-python-state")
    {
        let source = PathBuf::from(args.next().ok_or(USAGE)?);
        let destination = PathBuf::from(args.next().ok_or(USAGE)?);
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        let report = python_import::import(&source, &destination)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    if mode
        .as_deref()
        .is_some_and(|value| value == "workflow-checkpoint")
    {
        let operation = args.next().ok_or(USAGE)?;
        let directory = PathBuf::from(args.next().ok_or(USAGE)?);
        let id = args.next().ok_or(USAGE)?;
        let id = id.to_str().ok_or(USAGE)?;
        if args.next().is_some()
            || !matches!(
                operation.to_str(),
                Some("show" | "purge" | "discard-imported")
            )
        {
            return Err(USAGE.into());
        }
        if operation == "discard-imported" {
            return python_import::remove_snapshot(&directory, id);
        }
        if !directory.join("workflows.sqlite3").is_file() {
            println!("null");
            return Ok(());
        }
        if operation == "purge" {
            Store::open(directory)?.purge_local_workflow(id)?;
        } else {
            println!(
                "{}",
                serde_json::to_string(&Store::read_snapshot(&directory, id)?)?
            );
        }
        return Ok(());
    }
    if mode
        .as_deref()
        .is_some_and(|value| value == "--help" || value == "-h")
    {
        println!("{USAGE}");
        return Ok(());
    }
    if mode.as_deref().is_some_and(|value| value == "serve") {
        let port = args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?;
        let state = match args.next() {
            None => None,
            Some(flag) if flag == "--state" => Some(PathBuf::from(args.next().ok_or(USAGE)?)),
            _ => return Err(USAGE.into()),
        };
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        return server::serve(port, state);
    }
    if mode.as_deref().is_some_and(|value| value == "tau-session") {
        let model = args.next().ok_or(USAGE)?;
        let ledger = PathBuf::from(args.next().ok_or(USAGE)?);
        let limit = args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?;
        let calls = args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?;
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        return rust_runtime::tau::serve_session(
            model.to_str().ok_or(USAGE)?,
            ledger,
            limit,
            calls,
        );
    }
    let callback_mode = mode
        .as_deref()
        .is_some_and(|value| value == "workflow-callbacks");
    let fixture = match mode.as_deref().and_then(|value| value.to_str()) {
        Some("run" | "workflow-callbacks") => false,
        Some("benchmark") => true,
        _ => return Err(USAGE.into()),
    };
    let input = PathBuf::from(args.next().ok_or(USAGE)?);
    let fixture = fixture
        .then(|| args.next().map(PathBuf::from).ok_or(USAGE))
        .transpose()?;
    let mut state = None;
    let mut resume = false;
    let mut kernel_port = None;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--state") if state.is_none() => {
                state = Some(PathBuf::from(args.next().ok_or(USAGE)?))
            }
            Some("--resume") if !resume && fixture.is_none() => resume = true,
            Some("--kernel-port") if callback_mode && kernel_port.is_none() => {
                let port: u16 = args.next().ok_or(USAGE)?.to_str().ok_or(USAGE)?.parse()?;
                if port == 0 {
                    return Err(USAGE.into());
                }
                kernel_port = Some(port);
            }
            _ => return Err(USAGE.into()),
        }
    }
    let mut request: Request = serde_json::from_reader(std::fs::File::open(input)?)?;
    if !callback_mode
        && (request.callback_options.is_some() || request.python_plan_signature.is_some())
    {
        return Err("workflow callback options require the local Python SDK".into());
    }
    let options = request.callback_options.take().unwrap_or_default();
    let mut settings = options.settings()?;
    let policy = options.shared_policy.map(|policy| {
        request.config.policy = policy;
        format!("shared:{}", callbacks::policy_name(policy))
    });
    settings.sdk_policy = policy.as_deref();
    let _worker_root = worker::recover_root()?;
    let _worker_scratch = worker::setup_scratch(state.as_deref())?;
    let store = state.as_ref().map(Store::open).transpose()?;
    if request.adopt_python_snapshot {
        if !callback_mode || !request.resume || request.workflows.len() != 1 {
            return Err(
                "Python snapshot adoption requires a local callback workflow resume".into(),
            );
        }
        let store = store
            .as_ref()
            .ok_or("Python snapshot adoption requires imported state")?;
        let workflow = &request.workflows[0];
        let snapshot = python_import::read_snapshot(
            state.as_deref().ok_or("missing Rust state")?,
            &workflow.id,
        )?;
        let adoption = (|| -> Result<()> {
            if let Some(signature) = &request.python_plan_signature
                && snapshot["plan_signature"] != *signature
            {
                return Err("Python task plan or dispatch policy changed".into());
            }
            let contexts = ContextStore::open(state.as_ref().expect("imported state"))?;
            store.adopt_python_snapshot_with_contexts(
                workflow,
                &snapshot,
                &contexts,
                settings.sdk_policy,
            )
        })();
        if let Err(error) = adoption {
            return callbacks::write_frame(&serde_json::json!({
                "kind": "needs_reconciliation", "error": error.to_string()
            }));
        }
    }
    let callback_host = callback_mode
        .then(callbacks::Callbacks::start)
        .transpose()?;
    let kernel_http = kernel_port
        .map(|port| {
            reqwest::blocking::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(60))
                .build()
                .map(|client| (client, format!("http://127.0.0.1:{port}/query")))
        })
        .transpose()?;
    // Checkpoints written by the older embedded SDK still refer to their own context store.
    let legacy_contexts = state
        .as_ref()
        .is_some_and(|directory| directory.join("contexts.sqlite3").is_file());
    let mut kernel_contexts =
        kernel_http
            .as_ref()
            .filter(|_| !legacy_contexts)
            .and_then(|(client, _)| {
                let token = std::env::var("AIOS_LOCAL_SDK_TOKEN").ok()?;
                Some(callbacks::KernelContexts {
                    client: client.clone(),
                    endpoint: format!("http://127.0.0.1:{}/core/sdk/context", kernel_port?),
                    token,
                })
            });
    let services = Mutex::new(None::<KernelServices>);
    settings.contexts = kernel_contexts
        .as_mut()
        .map(|store| store as &mut dyn WorkflowContexts);
    let report = execute_with_options(
        request.workflows,
        &request.config,
        Execution {
            store: store.as_ref(),
            resume: resume || (fixture.is_none() && request.resume),
        },
        settings,
        |attempt| {
            let node = attempt.node;
            let dependencies = attempt.dependencies;
            if let Operation::Callback { handler } = node.operation.base() {
                return match &callback_host {
                    Some(host) => host.invoke(handler, attempt),
                    None => Err(TaskError::Failed(
                        "Python callbacks require the local workflow client".into(),
                    )),
                };
            }
            (|| {
            if let Some(path) = fixture.as_ref().filter(|_| node.id == "verify") {
                return verify(path);
            }
            if let Some((client, endpoint)) = &kernel_http
                && let Some(query) = KernelServices::node_query(node, dependencies)?
            {
                let reply: Value = client.post(endpoint).json(&query).send()
                    .and_then(|response| response.error_for_status()?.json())
                    .map_err(|error| error.to_string())?;
                if let Some(error) = reply["response"]["error"].as_str() {
                    return Err(error.into());
                }
                if reply["response"]["status_code"].as_u64().is_none_or(|code| code >= 400) {
                    return Err("Rust kernel syscall did not succeed".into());
                }
                return Ok(reply["response"]["response_message"].clone());
            }
            if std::env::var_os("AIOS_CGROUP_ROOT").is_some()
                && matches!(node.operation.base(), Operation::Syscall { query_type, .. } if query_type.eq_ignore_ascii_case("tool"))
                && !node.operation.requires_kernel_tool()
            {
                let started = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                let result = worker::run(
                    node,
                    dependencies,
                    request.config.resource_limit(node.agent.as_deref()),
                );
                with_kernel(&services, state.as_deref(), |kernel| {
                    kernel.record_isolated_tool(node.agent.as_deref(), result.is_ok(), started);
                })?;
                return result;
            }
            if let Operation::Syscall { query_type, query_data } = node.operation.base()
                && query_type.eq_ignore_ascii_case("tool") && node.operation.requires_kernel_tool()
                && let Some(calls) = query_data["tool_calls"].as_array().filter(|calls| {
                    (1..=32).contains(&calls.len()) &&
                    calls.iter().any(|call| call["name"].as_str().is_some_and(rust_runtime::is_isolated_tool))
                })
            {
                let agent = node.agent.as_deref().unwrap_or("anonymous_agent");
                let user = query_data["user_id"].as_str().filter(|user| !user.is_empty()).unwrap_or("default");
                if user.len() > 128 {
                    return Err("invalid query identity".into());
                }
                let started = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                let response = worker::run_tool_query(
                    agent, calls.clone(), node.resources, request.config.resource_limit(node.agent.as_deref()),
                    worker::tool_timeout(query_data)?,
                    |call| with_kernel(&services, state.as_deref(), |kernel| kernel.execute_tool_call(agent, user, call)),
                )?;
                let mut record = with_kernel(&services, state.as_deref(), |kernel| {
                    kernel.finish_tool_query(agent, started, response)
                })?;
                if let Some(detail) = record["response"]["error"].as_str() {
                    return Err(detail.to_owned());
                }
                return Ok(record["response"]["response_message"].take());
            }
            if matches!(node.operation.base(), Operation::Syscall { .. }) {
                return with_kernel(&services, state.as_deref(), |kernel| {
                    kernel.execute_node(node, dependencies)
                })?;
            }
            if std::env::var_os("AIOS_CGROUP_ROOT").is_some() {
                return worker::run(
                    node,
                    dependencies,
                    request.config.resource_limit(node.agent.as_deref()),
                );
            }
            node.operation.run(dependencies)
            })().map_err(TaskError::Failed)
        },
    );
    let report = match report {
        Err(cause) if callback_mode && cause.is::<AdmissionTimeout>() => {
            return callbacks::write_frame(
                &serde_json::json!({"kind":"admission_timeout","error":cause.to_string()}),
            );
        }
        report => report?,
    };
    if callback_mode {
        return callbacks::write_frame(&serde_json::json!({"kind":"result","result":report}));
    }
    let failed = report.workflows.iter().any(|workflow| !workflow.successful);
    println!("{}", serde_json::to_string_pretty(&report)?);
    if failed {
        return Err("one or more workflows failed; see JSON results".into());
    }
    Ok(())
}

fn with_kernel<T>(
    services: &Mutex<Option<KernelServices>>,
    state: Option<&Path>,
    execute: impl FnOnce(&mut KernelServices) -> T,
) -> std::result::Result<T, String> {
    let mut services = services.lock().map_err(|_| "kernel unavailable")?;
    if services.is_none() {
        *services = Some(KernelServices::open(state).map_err(|error| error.to_string())?);
    }
    Ok(execute(services.as_mut().expect("kernel initialized")))
}

fn verify(path: &Path) -> std::result::Result<Value, String> {
    let output = Command::new("/usr/bin/python3")
        .arg("-B")
        .arg(path)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())
}
