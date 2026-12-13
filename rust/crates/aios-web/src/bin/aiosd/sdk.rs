//! Cerebrum RPC served by the scheduler and native subsystems.

use aios_memory::{MemoryStore, Note};
use aios_model_service::client::{CancelHandle, ClientOptions, ServiceClient};
use aios_proto::{Operation, ResourceLimits};
use aios_scheduler::{
    drf::DRFAdmissionController,
    resource::ResourceVector,
    scheduler::{
        NativeSchedulerEngine, SchedulerPolicy, SyscallExecInfo, SyscallOutcome, SyscallTarget,
    },
};
use aios_storage::lsfs::Lsfs;
use aios_web::Reply;
use aios_worker::{ExecutorConfig, ProcessService, ProcessServiceConfig};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env,
    error::Error,
    ffi::OsString,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, OnceLock},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const CONTROL_DEADLINE: Duration = Duration::from_secs(8);
const DEFAULT_LLM_DEADLINE_MS: u64 = 60_000;
const MIN_LLM_DEADLINE_MS: u64 = 1_000;
const MAX_LLM_DEADLINE_MS: u64 = 120_000;
const MAX_OUTPUT_TOKENS_CAP: u64 = 8_192;
const MAX_PENDING: usize = 64;
const PYCACHE_DIR_NAME: &str = "python-pycache";
const PYCACHE_STATUS_NAME: &str = "python-pycache-status.json";
const PYCACHE_MAX_FILES: u64 = 4_096;
const PYCACHE_MAX_BYTES: u64 = 64 * 1024 * 1024;
const PYCACHE_TIMEOUT: Duration = Duration::from_secs(30);

/// Executed with `-S -B`, not `-I`: `compileall` must honor
/// `PYTHONPYCACHEPREFIX`, while `-B` prevents incidental stdlib writes.
const PYCACHE_PRECOMPILE_SOURCE: &str = r#"import compileall
import importlib._bootstrap_external
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import sys
import sysconfig


def fail(message):
    print(message, file=sys.stderr)
    raise SystemExit(1)


def planned_pyc(path):
    data = path.read_bytes()
    try:
        code = compile(data, str(path), "exec", dont_inherit=True, optimize=0)
    except (SyntaxError, ValueError) as error:
        fail("source compilation failed for {}: {}".format(path, error))
    return importlib._bootstrap_external._code_to_hash_pyc(
        code, importlib.util.source_hash(data), checked=True)


source_root = Path(sys.argv[1]).resolve(strict=True)
cache_dir = Path(sys.argv[2]).resolve(strict=True)
max_files = int(sys.argv[3])
max_bytes = int(sys.argv[4])
if (cache_dir == source_root or source_root in cache_dir.parents
        or cache_dir in source_root.parents):
    fail("bytecode cache must be outside the trusted source tree")
fixture_root = source_root / "aios"
if not fixture_root.is_dir():
    fail("trusted fixture source_root/aios is missing")

sources = []
source_bytes = 0
for current, directories, filenames in os.walk(fixture_root, followlinks=False):
    current = Path(current)
    for name in directories:
        if (current / name).is_symlink():
            fail("trusted fixture contains a symlink directory: {}".format(current / name))
    directories.sort()
    for name in sorted(filenames):
        path = current / name
        if path.suffix != ".py":
            continue
        if path.is_symlink() or not path.is_file():
            fail("trusted fixture contains a non-regular Python source")
        size = path.stat().st_size
        sources.append(path)
        source_bytes += size
        if len(sources) > max_files or source_bytes > max_bytes:
            fail("trusted fixture exceeds bytecode cache bounds")
if not sources:
    fail("trusted fixture contains no Python sources")

# PYTHONPYCACHEPREFIX applies to the standard library too. Precompile the
# judge's actual trusted import closure, otherwise unittest/ast/re are
# recompiled on every order and the cache becomes a large regression.
saved_prefix = os.environ.pop("PYTHONPYCACHEPREFIX", None)
try:
    sys.path.insert(0, str(source_root))
    try:
        import aios.tool.engineering
    except Exception as error:
        fail("trusted import closure import failed: {}".format(error))
    stdlib_root = Path(sysconfig.get_path("stdlib")).resolve()
    closure = set()
    for module in list(sys.modules.values()):
        filename = getattr(module, "__file__", None)
        if not filename or not filename.endswith(".py"):
            continue
        module_path = Path(filename).resolve()
        if module_path.is_relative_to(fixture_root) or module_path.is_relative_to(stdlib_root):
            closure.add(module_path)
finally:
    if saved_prefix is not None:
        os.environ["PYTHONPYCACHEPREFIX"] = saved_prefix
sources = sorted(set(sources) | closure)
source_bytes = sum(path.stat().st_size for path in sources)
if len(sources) > max_files or source_bytes > max_bytes:
    fail("trusted import closure exceeds bytecode cache bounds")

planned = []
planned_bytes = 0
for path in sources:
    try:
        pyc = planned_pyc(path)
    except OSError as error:
        fail("could not preflight {}: {}".format(path, error))
    planned_bytes += len(pyc)
    if planned_bytes > max_bytes:
        fail("planned bytecode output exceeds bytecode cache bounds")
    planned.append((path, len(pyc)))

written_bytes = 0
peak_written_bytes = 0
for path, expected_size in planned:
    try:
        ok = compileall.compile_file(
            str(path), force=True, quiet=2, legacy=False, optimize=0,
            invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH)
    except (py_compile.PyCompileError, OSError, UnicodeError) as error:
        fail("compileall failed for {}: {}".format(path, error))
    if not ok:
        fail("compileall failed for {}".format(path))
    cfile = Path(importlib.util.cache_from_source(str(path)))
    try:
        actual_size = cfile.stat().st_size
    except OSError as error:
        fail("compiled bytecode is missing for {}: {}".format(path, error))
    if actual_size != expected_size:
        fail("compiled bytecode size changed after quota preflight")
    written_bytes += actual_size
    peak_written_bytes = max(peak_written_bytes, written_bytes)
    if written_bytes > max_bytes:
        fail("compiled bytecode cache exceeds bounds")

pycs = [path for path in cache_dir.rglob("*.pyc") if path.is_file()]
pyc_bytes = sum(path.stat().st_size for path in pycs)
if len(pycs) != len(sources) or pyc_bytes != written_bytes:
    fail("compiled bytecode cache does not match the preflight plan")
print(json.dumps({
    "source_files": len(sources),
    "source_bytes": source_bytes,
    "pyc_files": len(pycs),
    "pyc_bytes": pyc_bytes,
    "peak_written_bytes": peak_written_bytes,
    "force_rebuild": True,
}, sort_keys=True))
"#;

fn llm_deadline_ms(data: &Value) -> u64 {
    if let Some(ms) = data.get("timeout_ms").and_then(Value::as_u64) {
        return ms.clamp(MIN_LLM_DEADLINE_MS, MAX_LLM_DEADLINE_MS);
    }
    if let Some(secs) = data.get("timeout_s").and_then(Value::as_f64) {
        if secs.is_finite() && secs > 0.0 {
            let ms = (secs * 1000.0).round();
            if ms.is_finite() && ms >= 0.0 {
                return (ms as u64).clamp(MIN_LLM_DEADLINE_MS, MAX_LLM_DEADLINE_MS);
            }
        }
    }
    DEFAULT_LLM_DEADLINE_MS
}
type Quarantine = Box<dyn Fn(&str) + Send + Sync>;
type SubsystemResult = Result<Value, (u16, &'static str)>;

struct Services {
    storage: Lsfs,
    memory: Mutex<MemoryStore>,
    worker: Option<ProcessService>,
    model: Option<ServiceClient>,
    budgets: DRFAdmissionController,
    pending: Mutex<HashMap<u64, Value>>,
    quarantine: OnceLock<Quarantine>,
}

pub struct Sdk {
    scheduler: NativeSchedulerEngine,
    services: Arc<Services>,
    engineering_enabled: bool,
}

fn companion(var: &str, name: &str) -> Option<PathBuf> {
    let mut filename = name.to_owned();
    if cfg!(windows) {
        filename.push_str(".exe");
    }
    env::var_os(var)
        .map(PathBuf::from)
        .or_else(|| Some(env::current_exe().ok()?.parent()?.join(filename)))
        .filter(|path| path.is_file())
}

fn nn_disabled(token: &str) -> bool {
    env::var("AIOS_NN_DISABLE").is_ok_and(|value| value.split(',').any(|item| item.trim() == token))
}

fn write_pycache_status(data: &Path, status: &Value) {
    if let Err(error) = fs::create_dir_all(data) {
        eprintln!("could not create Python bytecode cache status directory: {error}");
        return;
    }
    let destination = data.join(PYCACHE_STATUS_NAME);
    let temporary = data.join(format!("{PYCACHE_STATUS_NAME}.tmp"));
    let result = serde_json::to_vec_pretty(status)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        .and_then(|encoded| fs::write(&temporary, encoded))
        .and_then(|()| fs::rename(&temporary, &destination));
    if let Err(error) = result {
        eprintln!("could not record Python bytecode cache status: {error}");
    }
}

fn pycache_directory(data: &Path, source_root: &Path) -> io::Result<PathBuf> {
    fs::create_dir_all(data)?;
    let data = data.canonicalize()?;
    let source_root = source_root.canonicalize()?;
    let cache_dir = data.join(PYCACHE_DIR_NAME);
    if cache_dir.starts_with(&source_root) || source_root.starts_with(&cache_dir) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Python bytecode cache must be outside the trusted source tree",
        ));
    }
    Ok(cache_dir)
}

fn reset_private_pycache(cache_dir: &Path) -> io::Result<()> {
    match fs::symlink_metadata(cache_dir) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Python bytecode cache must not be a symlink",
                ));
            }
            if !metadata.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Python bytecode cache path is not a directory",
                ));
            }
            fs::remove_dir_all(cache_dir)?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    fs::create_dir(cache_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(cache_dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn precompile_command(python: &Path, source_root: &Path, cache_dir: &Path) -> Command {
    let mut command = Command::new(python);
    command
        .args(["-S", "-B", "-c", PYCACHE_PRECOMPILE_SOURCE])
        .arg(source_root)
        .arg(cache_dir)
        .arg(PYCACHE_MAX_FILES.to_string())
        .arg(PYCACHE_MAX_BYTES.to_string())
        .current_dir(source_root)
        .env_clear()
        .env(
            "PATH",
            env::var_os("PATH").unwrap_or_else(|| OsString::from("/usr/bin:/bin")),
        )
        .env("LANG", "C.UTF-8")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("PYTHONPYCACHEPREFIX", cache_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    if let Some(system_root) = env::var_os("SystemRoot") {
        command.env("SystemRoot", system_root);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    command
}

fn terminate_precompile_child(child: &mut Child) {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{kill_process_group, Pid, Signal};
        if let Err(error) = kill_process_group(Pid::from_child(child), Signal::KILL) {
            eprintln!("could not kill Python precompile process group: {error}");
            if let Err(error) = child.kill() {
                eprintln!("could not kill Python precompile child: {error}");
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    if let Err(error) = child.kill() {
        eprintln!("could not kill Python precompile child: {error}");
    }
}

fn run_command_with_timeout(
    mut command: Command,
    timeout: Duration,
) -> Result<Output, Box<dyn Error>> {
    let mut child = command.spawn()?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Python precompile stdout pipe is missing"))?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("Python precompile stderr pipe is missing"))?;
    let stdout_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).map(|_| bytes)
    });
    let stderr_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).map(|_| bytes)
    });
    let began = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(error) => {
                terminate_precompile_child(&mut child);
                let _ = child.wait();
                let _ = stdout_reader.join();
                let _ = stderr_reader.join();
                return Err(error.into());
            }
        }
        if began.elapsed() >= timeout {
            terminate_precompile_child(&mut child);
            let _ = child.wait();
            let _ = stdout_reader.join();
            let _ = stderr_reader.join();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "trusted Python precompile timed out after {} ms",
                    timeout.as_millis()
                ),
            )
            .into());
        }
        thread::sleep(Duration::from_millis(10).min(timeout.saturating_sub(began.elapsed())));
    };
    let stdout = stdout_reader
        .join()
        .map_err(|_| io::Error::other("Python precompile stdout reader failed"))??;
    let stderr = stderr_reader
        .join()
        .map_err(|_| io::Error::other("Python precompile stderr reader failed"))??;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn precompile_error(message: impl Into<String>) -> Box<dyn Error> {
    io::Error::new(io::ErrorKind::InvalidData, message.into()).into()
}

fn precompile_u64(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<u64, Box<dyn Error>> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| precompile_error(format!("precompile JSON field {key} must be a u64")))
}

fn validate_precompile_stdout(stdout: &[u8]) -> Result<Value, Box<dyn Error>> {
    if stdout.len() > 64 * 1024 {
        return Err(precompile_error("precompile JSON output is too large"));
    }
    let value: Value = serde_json::from_slice(stdout)?;
    let object = value
        .as_object()
        .ok_or_else(|| precompile_error("precompile stdout must be a JSON object"))?;
    let source_files = precompile_u64(object, "source_files")?;
    let source_bytes = precompile_u64(object, "source_bytes")?;
    let pyc_files = precompile_u64(object, "pyc_files")?;
    let pyc_bytes = precompile_u64(object, "pyc_bytes")?;
    let peak_written_bytes = precompile_u64(object, "peak_written_bytes")?;
    let force_rebuild = object
        .get("force_rebuild")
        .and_then(Value::as_bool)
        .ok_or_else(|| precompile_error("precompile JSON field force_rebuild must be a bool"))?;
    if source_files == 0
        || pyc_files == 0
        || source_files != pyc_files
        || source_files > PYCACHE_MAX_FILES
        || source_bytes > PYCACHE_MAX_BYTES
        || pyc_files > PYCACHE_MAX_FILES
        || pyc_bytes > PYCACHE_MAX_BYTES
        || peak_written_bytes != pyc_bytes
        || peak_written_bytes > PYCACHE_MAX_BYTES
        || !force_rebuild
    {
        return Err(precompile_error(
            "precompile JSON fields violate cache bounds or invariants",
        ));
    }
    Ok(value)
}

fn precompile_python_sources(
    python: &Path,
    source_root: &Path,
    cache_dir: &Path,
) -> Result<Value, Box<dyn Error>> {
    let output = run_command_with_timeout(
        precompile_command(python, source_root, cache_dir),
        PYCACHE_TIMEOUT,
    )?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "trusted Python precompile exited {}: {}",
            output.status,
            stderr.trim()
        )
        .into());
    }
    validate_precompile_stdout(&output.stdout)
}

fn prepare_python_pycache(data: &Path, python: &Path, source_root: &Path) -> Option<PathBuf> {
    prepare_python_pycache_inner(data, python, source_root, nn_disabled("D5"))
}

fn prepare_python_pycache_inner(
    data: &Path,
    python: &Path,
    source_root: &Path,
    disabled: bool,
) -> Option<PathBuf> {
    let mut status = json!({
        "optimization": "O2-python-pycache",
        "requested": true,
        "enabled": false,
    });
    if disabled {
        status["reason"] = json!("D5");
        write_pycache_status(data, &status);
        return None;
    }
    let began = Instant::now();
    let outcome = (|| -> Result<(PathBuf, Value), Box<dyn Error>> {
        let cache_dir = pycache_directory(data, source_root)?;
        reset_private_pycache(&cache_dir)?;
        let stats = precompile_python_sources(python, source_root, &cache_dir)?;
        Ok((cache_dir, stats))
    })();
    match outcome {
        Ok((cache_dir, mut stats)) => {
            stats["elapsed_ms"] = json!(began.elapsed().as_millis());
            stats["cache_dir"] = json!(cache_dir);
            status["enabled"] = json!(true);
            status["reason"] = json!("ready");
            status["cache"] = stats;
            write_pycache_status(data, &status);
            Some(cache_dir)
        }
        Err(error) => {
            if let Ok(cache_dir) = pycache_directory(data, source_root) {
                let _ = fs::remove_dir_all(cache_dir);
            }
            status["reason"] = json!("precompile_failed");
            status["error"] = json!(error.to_string());
            status["elapsed_ms"] = json!(began.elapsed().as_millis());
            write_pycache_status(data, &status);
            eprintln!("Python bytecode precompile failed; continuing without O2: {error}");
            None
        }
    }
}

impl Sdk {
    pub fn start(
        data: &Path,
        cgroup: Option<PathBuf>,
        rr: bool,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Self, Box<dyn Error>> {
        let evaluator = match (
            env::var_os("AIOS_ENGINEERING_PYTHON"),
            env::var_os("AIOS_ENGINEERING_ROOT"),
        ) {
            (None, None) => None,
            (Some(python), Some(root)) => {
                let python = PathBuf::from(python);
                let root = PathBuf::from(root);
                if !python.is_absolute()
                    || !root.is_absolute()
                    || !python.is_file()
                    || !root.join("aios/tool/engineering.py").is_file()
                {
                    return Err(
                        "engineering evaluator requires absolute Python and fixture root paths"
                            .into(),
                    );
                }
                // Keep the configured interpreter path to retain its virtual environment.
                Some((python, root.canonicalize()?))
            }
            _ => return Err(
                "engineering evaluator requires AIOS_ENGINEERING_PYTHON and AIOS_ENGINEERING_ROOT"
                    .into(),
            ),
        };
        let engineering_enabled = evaluator.is_some();
        let binary = companion("AIOS_WORKER_BIN", "aios-worker");
        if engineering_enabled && binary.is_none() {
            return Err("engineering evaluator requires the aios-worker companion".into());
        }
        let (python, project_root) = evaluator.unwrap_or_else(|| (PathBuf::new(), data.to_owned()));
        let python_pycache_prefix = if engineering_enabled {
            prepare_python_pycache(data, &python, &project_root)
        } else {
            None
        };
        let worker = binary
            .map(|worker_binary| {
                ProcessService::with_python_fixture(
                    ProcessServiceConfig::new(
                        data.join("rpc-attempts"),
                        ExecutorConfig {
                            cgroup_root: cgroup,
                            python,
                            project_root,
                            worker_binary,
                            backend: "rust".into(),
                            env_path: "/usr/bin:/bin".into(),
                            python_pycache_prefix,
                        },
                    ),
                    engineering_enabled,
                )
            })
            .transpose()?;
        let model = companion("AIOS_MODEL_SERVICE_BIN", "aios-model-service")
            .map(|binary| ServiceClient::spawn(&binary, ClientOptions::default()))
            .transpose()?;
        let budgets =
            DRFAdmissionController::new(2000, 512 * 1024 * 1024, 32, 1.0, 1000, 1_000_000);
        if let Some(worker) = &worker {
            let manager = worker.cgroup_manager();
            if manager.root().is_some() {
                budgets.set_freeze_hook(manager.clone());
                budgets.set_qos_hook(manager);
            }
        }
        let services = Arc::new(Services {
            storage: Lsfs::open(&data.join("storage"))?,
            memory: Mutex::new(MemoryStore::new(2 * 1024 * 1024, 2)),
            worker,
            model,
            budgets: budgets.clone(),
            pending: Mutex::new(HashMap::new()),
            quarantine: OnceLock::new(),
        });
        let policy = if rr {
            SchedulerPolicy::Rr {
                time_slice: Duration::from_millis(50),
            }
        } else {
            SchedulerPolicy::default()
        };
        let service = services.clone();
        let scheduler = NativeSchedulerEngine::with_sync_executor_on(
            policy,
            budgets,
            runtime.clone(),
            move |info| service.execute(info),
        );
        services
            .quarantine
            .set(Box::new(scheduler.quarantine_reporter()))
            .map_err(|_| "quarantine reporter already installed")?;
        scheduler.start();
        Ok(Self {
            scheduler,
            services,
            engineering_enabled,
        })
    }

    pub fn engineering_worker(&self) -> Option<ProcessService> {
        self.services
            .worker
            .clone()
            .filter(|_| self.engineering_enabled)
    }

    pub fn cgroup_manager(&self) -> Option<Arc<aios_cgroup::CgroupManager>> {
        self.services
            .worker
            .as_ref()
            .map(ProcessService::cgroup_manager)
    }

    pub fn query(&self, body: Value) -> Reply {
        let name = body["agent_name"]
            .as_str()
            .unwrap_or("anonymous_agent")
            .to_owned();
        let kind = body["query_type"].as_str().unwrap_or("").to_owned();
        let target = match kind.as_str() {
            "tool" => SyscallTarget::Tool,
            "storage" => SyscallTarget::Storage,
            "memory" => SyscallTarget::Memory,
            "llm" => SyscallTarget::Llm,
            _ => return Reply::json(400, json!({"error":"Unsupported query type"})),
        };
        if !valid_name(&name) || !body["query_data"].is_object() {
            return Reply::json(400, json!({"error":"Invalid agent or query data"}));
        }
        if let Some(raw) = body.get("priority_class") {
            let Ok(class) = serde_json::from_value::<aios_proto::PriorityClass>(raw.clone()) else {
                return Reply::json(400, json!({"error":"Unsupported priority class"}));
            };
            if let Err(error) = self.services.budgets.set_agent_priority(&name, class, 1.0) {
                return Reply::json(503, json!({"error":error.to_string()}));
            }
        }
        let id = self.scheduler.tracker().next_id();
        let began = now();
        let resources = matches!(target, SyscallTarget::Tool)
            .then(|| ResourceVector::new(250, 64 * 1024 * 1024, 4));
        let cloud = target == SyscallTarget::Llm && body["query_data"]["model"] != "mock-aios-core";
        let deadline = if target == SyscallTarget::Llm {
            Duration::from_millis(llm_deadline_ms(&body["query_data"]))
        } else {
            CONTROL_DEADLINE
        };
        {
            let mut pending = self.services.pending.lock();
            if pending.len() >= MAX_PENDING {
                return Reply::json(503, json!({"error":"Syscall queue is full"}));
            }
            pending.insert(id, body);
        }
        let outcome = self
            .scheduler
            .submit_identified(id, &name, target, cloud, resources, Some(deadline))
            .ok()
            .and_then(|rx| rx.blocking_recv().ok());
        self.services.pending.lock().remove(&id);
        let Some(outcome) = outcome else {
            return Reply::json(503, json!({"error":"Scheduler is unavailable"}));
        };
        let response = if outcome.payload.is_object() {
            outcome.payload
        } else {
            json!({"response_message":null,"status_code":outcome.status_code,
                   "finished":outcome.finished,"error":outcome.error,"metadata":{}})
        };
        Reply::json(
            200,
            json!({"syscall_id":id,"agent_name":name,"query_type":kind,"response":response,
            "metrics":{"start_times":[began+outcome.waiting_time_s],"end_times":[began+outcome.turnaround_time_s],
                       "waiting_times":[outcome.waiting_time_s],"turnaround_times":[outcome.turnaround_time_s],"slices":1}}),
        )
    }

    pub fn history(&self) -> Value {
        json!({"syscalls":self.scheduler.tracker().history(100)})
    }

    pub fn set_psi_trigger_active(&self, active: bool) {
        self.services.budgets.set_psi_trigger_active(active);
    }

    pub fn drf_snapshot(&self) -> Value {
        self.services.budgets.snapshot()
    }

    pub fn control_agent(&self, name: &str, op: &str) -> Reply {
        if !valid_name(name) || self.services.budgets.get_agent(name).is_none() {
            return Reply::json(404, json!({"error": "Agent 不存在"}));
        }
        match op {
            "pause" | "resume" => match self
                .services
                .budgets
                .set_existing_agent_paused(name, op == "pause")
            {
                Ok(state) => Reply::json(
                    200,
                    json!({"state": state, "in_flight_policy": "drain_before_release"}),
                ),
                Err(_) => Reply::json(400, json!({"error": "控制操作无效"})),
            },
            "terminate" => {
                if let Some(worker) = &self.services.worker {
                    worker.terminate(name);
                }
                match self.services.budgets.terminate_agent(name) {
                    Ok((acb, _)) => Reply::json(
                        200,
                        json!({
                            "state": acb.state.as_str(),
                            "in_flight_policy": "drain_before_release"
                        }),
                    ),
                    Err(_) => Reply::json(400, json!({"error": "控制操作无效"})),
                }
            }
            _ => Reply::json(400, json!({"error": "控制操作无效"})),
        }
    }

    pub fn model_call(&self, method: &str, body: Value) -> Reply {
        use aios_model_service::client::ClientError;

        let Some(client) = self.services.model.as_ref() else {
            return Reply::json(503, json!({"error": "Model service unavailable"}));
        };
        match client.request(method, body, &mut |_| {}, CONTROL_DEADLINE) {
            Ok(value) => Reply::json(200, value),
            Err(ClientError::Remote { code, .. }) if code == "MODEL_SERVICE_BUSY" => {
                Reply::json(400, json!({"error": "Model service has active requests"}))
            }
            Err(ClientError::Remote { code, .. }) if code == "INVALID_PROFILE" => {
                Reply::json(400, json!({"error": "Invalid model profile"}))
            }
            Err(_) => Reply::json(503, json!({"error": "Model service unavailable"})),
        }
    }

    pub fn model_status(&self) -> Option<Value> {
        self.services.model.as_ref().and_then(|client| {
            client
                .request("status", json!({}), &mut |_| {}, Duration::from_secs(2))
                .ok()
        })
    }

    pub fn storage_execute(&self, op: &str, params: &Value) -> io::Result<Value> {
        self.services.storage.execute(op, params)
    }

    pub fn memory_save(&self, body: &Value) -> Result<Value, (u16, &'static str)> {
        let user = body["user_id"].as_str().unwrap_or("default");
        let agent = body["agent_id"]
            .as_str()
            .or_else(|| body["agent"].as_str())
            .unwrap_or("console_agent");
        if !valid_name(user) || !valid_name(agent) {
            return Err((400, "Invalid memory owner or agent"));
        }
        let content = body["content"].as_str().unwrap_or("").trim();
        if content.is_empty() || content.len() > 16 * 1024 {
            return Err((400, "Invalid memory content"));
        }
        let shared = body["shared"].as_bool().unwrap_or(false) || body["policy"] == "shared";
        let keywords: Vec<String> = body["keywords"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .take(12)
                    .collect()
            })
            .unwrap_or_default();
        let tags: Vec<String> = body["tags"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .take(12)
                    .collect()
            })
            .unwrap_or_default();
        let mut memory = self.services.memory.lock();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let note = Note::new(
            id.clone(),
            content.to_owned(),
            user.to_owned(),
            agent.to_owned(),
            shared,
            keywords,
            tags,
            now(),
            mono_ns(),
        );
        let changes = memory
            .add(note, 0.35, 3)
            .map_err(|_| (400, "Memory capacity exceeded"))?;
        Ok(json!({
            "memory_id": id,
            "user_id": user,
            "agent_id": agent,
            "shared": shared,
            "evolved_links": changes.changed.len().saturating_sub(1),
            "evicted": changes.removed,
            "used_bytes": memory.used_bytes(),
        }))
    }

    pub fn memory_summary(&self) -> Value {
        let memory = self.services.memory.lock();
        json!({
            "used_bytes": memory.used_bytes(),
            "users": memory.users(),
            "latest_user": memory.latest_user(),
        })
    }

    pub fn chat_model(
        &self,
        agent: &str,
        query: Value,
        delta: &mut dyn FnMut(&str),
        timeout: Duration,
        cancelled: &CancelHandle,
    ) -> Result<Value, &'static str> {
        use aios_model_service::client::ClientError;
        let model = self.services.model.as_ref().ok_or("模型服务不可用")?;
        let reserved = query["messages"].to_string().len() as u64
            + query["max_new_tokens"].as_u64().unwrap_or(1024);
        let reservation = self
            .services
            .budgets
            .reserve_model_call(agent, reserved)
            .map_err(|_| "会话模型预算耗尽")?;
        let result = model
            .complete_cancellable(query, delta, timeout, cancelled)
            .map_err(|err| match err {
                ClientError::Timeout => "模型响应超时",
                ClientError::Remote { ref code, .. } if code.contains("TIMEOUT") => "模型响应超时",
                ClientError::Unavailable(_) => "模型服务传输中断",
                ClientError::Protocol(_) => "模型服务协议错误",
                _ => "模型请求未完成",
            });
        if let Ok(value) = &result {
            if let Some((input, output)) = confirmed_model_usage(value) {
                reservation.settle(input, output);
            }
        }
        result
    }

    pub fn chat_model_name(&self) -> String {
        self.services
            .model
            .as_ref()
            .and_then(|client| {
                client
                    .request("status", json!({}), &mut |_| {}, Duration::from_secs(2))
                    .ok()
            })
            .and_then(|value| value["model"].as_str().map(str::to_owned))
            .unwrap_or_else(|| "模型服务不可用".into())
    }

    pub fn stop(&self) -> Result<(), Box<dyn Error>> {
        self.scheduler.stop();
        if let Some(client) = &self.services.model {
            client.close(Duration::from_secs(2));
        }
        if let Some(worker) = &self.services.worker {
            worker.close()?;
        }
        Ok(())
    }
}

fn confirmed_model_usage(reply: &Value) -> Option<(u64, u64)> {
    if reply["status_code"] != 200 {
        return None;
    }
    let usage = &reply["usage"];
    let consistent = |primary: &str, compatible: &str| match (
        usage[primary].as_u64(),
        usage[compatible].as_u64(),
    ) {
        (Some(a), Some(b)) if a != b => None,
        (a, b) => a.or(b),
    };
    let input = consistent("input_tokens", "prompt_tokens")?;
    let output = consistent("output_tokens", "completion_tokens")?;
    let total = usage["total_tokens"].as_u64()?;
    (total > 0 && input.checked_add(output) == Some(total)).then_some((input, output))
}

#[cfg(test)]
#[test]
fn confirmed_usage_accepts_chat_completions_counts_and_rejects_conflicts() {
    let reply = json!({
        "status_code": 200,
        "usage": {
            "prompt_tokens": 180,
            "completion_tokens": 85,
            "total_tokens": 265,
        }
    });
    assert_eq!(confirmed_model_usage(&reply), Some((180, 85)));
    let mut malformed = reply.clone();
    malformed["usage"]["input_tokens"] = json!(181);
    assert_eq!(confirmed_model_usage(&malformed), None);
    let mut bad_status = reply;
    bad_status["status_code"] = json!(504);
    assert_eq!(confirmed_model_usage(&bad_status), None);
}

impl Services {
    fn execute(&self, info: SyscallExecInfo) -> SyscallOutcome {
        let body = self.pending.lock().remove(&info.id);
        let Some(body) = body else {
            return SyscallOutcome::error(503, "Request unavailable");
        };
        let data = &body["query_data"];
        let result = match info.target {
            SyscallTarget::Storage => self
                .storage
                .execute(
                    data["operation_type"].as_str().unwrap_or(""),
                    &data["params"],
                )
                .map(response)
                .map_err(|_| (400, "Storage request failed")),
            SyscallTarget::Memory => self.memory(&info.agent_name, &body, data),
            SyscallTarget::Tool => self.tool(&info, data),
            SyscallTarget::Llm => self.llm(&info.agent_name, data, info.time_limit),
        };
        match result {
            Ok(value) => {
                let code = value["status_code"].as_u64().unwrap_or(500) as u16;
                let mut outcome = SyscallOutcome::ok(value);
                outcome.status_code = code;
                outcome.finished = code == 200;
                outcome
            }
            Err((status, error)) => SyscallOutcome::error(status, error),
        }
    }

    fn memory(&self, agent: &str, body: &Value, data: &Value) -> SubsystemResult {
        let user = data["user_id"]
            .as_str()
            .or_else(|| body["user_id"].as_str())
            .unwrap_or("default");
        if !valid_name(user) {
            return Err((400, "Invalid memory owner"));
        }
        let mut memory = self.memory.lock();
        let params = &data["params"];
        match data["operation_type"].as_str() {
            Some("add_memory") => {
                let Some(text) = params["content"]
                    .as_str()
                    .filter(|text| !text.is_empty() && text.len() <= 16 * 1024)
                else {
                    return Err((400, "Invalid memory content"));
                };
                let id = uuid::Uuid::new_v4().simple().to_string();
                let shared = params["metadata"]["policy"] == "shared";
                let note = Note::new(
                    id.clone(),
                    text.to_owned(),
                    user.into(),
                    agent.into(),
                    shared,
                    vec![],
                    vec![],
                    now(),
                    mono_ns(),
                );
                memory
                    .add(note, 0.5, 3)
                    .map_err(|_| (400, "Memory capacity exceeded"))?;
                let mut saved = response(json!("Memory stored"));
                saved["memory_id"] = json!(id);
                Ok(saved)
            }
            Some("get_memory") => {
                let id = params["id"].as_str().unwrap_or("");
                let note = memory.note(id).ok_or((404, "Memory not found"))?;
                if note.user != user || note.agent != agent && !note.shared {
                    return Err((403, "Memory access denied"));
                }
                let value = response(json!({"id":note.id,"content":note.content}));
                memory.touch(id, mono_ns());
                Ok(value)
            }
            _ => Err((400, "Unsupported memory operation")),
        }
    }

    fn tool(&self, info: &SyscallExecInfo, data: &Value) -> SubsystemResult {
        let worker = self.worker.as_ref().ok_or((503, "Worker is unavailable"))?;
        let calls = data["tool_calls"]
            .as_array()
            .filter(|calls| calls.len() == 1)
            .ok_or((400, "Expected one tool call"))?;
        let operation = match calls[0]["name"].as_str() {
            Some("math.calculate" | "math/calculate") => Operation::MathCalculate,
            Some("text.stats" | "text/stats") => Operation::TextStats,
            _ => return Err((400, "Tool is not available through standalone RPC")),
        };
        let limits = ResourceLimits {
            cpu_milli: info.resources.cpu_milli as u32,
            memory_bytes: info.resources.memory_bytes,
            pids: info.resources.pids as u32,
        };
        match worker.run(
            &info.agent_name,
            operation,
            &calls[0]["parameters"],
            Some(limits),
            info.time_limit
                .map_or(3.0, |limit| limit.as_secs_f64().min(3.0)),
            None,
        ) {
            Ok(value) => Ok(response(value)),
            Err(aios_worker::ProcessServiceError::CleanupUnconfirmed { .. }) => {
                if let Some(mark) = self.quarantine.get() {
                    mark(&info.agent_name);
                }
                Err((503, "Worker cleanup unconfirmed; admission closed"))
            }
            Err(aios_worker::ProcessServiceError::DeadlineExceeded) => {
                Err((504, "Worker deadline exceeded"))
            }
            Err(_) => Err((400, "Worker failed")),
        }
    }

    fn llm(&self, agent: &str, data: &Value, remaining: Option<Duration>) -> SubsystemResult {
        use aios_model_service::client::ClientError;
        let model = self
            .model
            .as_ref()
            .ok_or((503, "Model service is unavailable"))?;
        let mut query = data.clone();
        let input_bytes = query["messages"].to_string().len() as u64;
        let output = query["max_new_tokens"]
            .as_u64()
            .unwrap_or(1024)
            .clamp(1, MAX_OUTPUT_TOKENS_CAP);
        let requested = llm_deadline_ms(data);
        let timeout_ms = remaining.map_or(requested, |limit| {
            limit.as_millis().min(u128::from(requested)) as u64
        });
        if timeout_ms == 0 {
            return Err((504, "Model request expired before dispatch"));
        }
        query["max_new_tokens"] = json!(output);
        query["timeout_ms"] = json!(timeout_ms);
        query.as_object_mut().unwrap().retain(|name, _| {
            matches!(
                name.as_str(),
                "messages"
                    | "model"
                    | "tools"
                    | "action_type"
                    | "temperature"
                    | "max_new_tokens"
                    | "seed"
                    | "tool_choice"
                    | "stream"
                    | "timeout_ms"
            )
        });
        self.budgets
            .consume_model_budget(agent, 1, input_bytes + output)
            .map_err(|_| (429, "Model budget exhausted"))?;
        let ipc_deadline = if timeout_ms < requested {
            Duration::from_millis(timeout_ms)
        } else {
            Duration::from_millis(timeout_ms).saturating_add(Duration::from_secs(2))
        };
        let mut value = model
            .request("complete", query, &mut |_| {}, ipc_deadline)
            .map_err(|err| match err {
                ClientError::Timeout => (504, "Model request timed out; no replay"),
                ClientError::Remote { ref code, .. } if code.contains("TIMEOUT") => {
                    (504, "Model request timed out; no replay")
                }
                _ => (502, "Model service failed"),
            })?;
        let reply = value
            .as_object_mut()
            .ok_or((502, "Invalid model response"))?;
        reply.entry("metadata").or_insert_with(|| json!({}));
        Ok(value)
    }
}

fn response(message: Value) -> Value {
    json!({"response_message":message,"status_code":200,"finished":true,"error":null,"metadata":{}})
}

fn valid_name(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn mono_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod pycache_tests {
    use super::*;

    fn fixture(root: &Path) {
        fs::create_dir_all(root.join("aios/tool")).expect("fixture directories");
        fs::write(root.join("aios/__init__.py"), "VALUE = 1\n").expect("fixture source");
        fs::write(root.join("aios/tool/engineering.py"), "VALUE = 2\n").expect("fixture source");
    }

    #[test]
    fn cache_directory_is_per_data_dir_and_outside_source() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let data = temporary.path().join("data");
        let source = temporary.path().join("source");
        fixture(&source);
        let cache = pycache_directory(&data, &source).expect("cache path");
        assert_eq!(cache, data.join(PYCACHE_DIR_NAME));
        assert!(!cache.starts_with(&source));

        let nested_data = source.join("data");
        assert!(pycache_directory(&nested_data, &source).is_err());
    }

    #[test]
    fn d5_skips_precompile_and_records_status() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let data = temporary.path().join("data");
        let source = temporary.path().join("source");
        fixture(&source);
        assert!(prepare_python_pycache_inner(&data, Path::new("python3"), &source, true).is_none());
        assert!(!data.join(PYCACHE_DIR_NAME).exists());
        let status: Value =
            serde_json::from_slice(&fs::read(data.join(PYCACHE_STATUS_NAME)).expect("status"))
                .expect("status json");
        assert_eq!(status["enabled"], false);
        assert_eq!(status["reason"], "D5");
    }

    #[test]
    fn precompile_failure_is_non_fatal_and_disables_cache() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let data = temporary.path().join("data");
        let source = temporary.path().join("source");
        fixture(&source);
        let missing_python = temporary.path().join("missing-python");
        assert!(prepare_python_pycache_inner(&data, &missing_python, &source, false).is_none());
        assert!(!data.join(PYCACHE_DIR_NAME).exists());
        let status: Value =
            serde_json::from_slice(&fs::read(data.join(PYCACHE_STATUS_NAME)).expect("status"))
                .expect("status json");
        assert_eq!(status["enabled"], false);
        assert_eq!(status["reason"], "precompile_failed");
    }

    #[test]
    fn precompile_command_uses_only_the_minimal_environment() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let source = temporary.path().join("source");
        let data = temporary.path().join("data");
        fs::create_dir(&data).expect("data directory");
        let cache = data.join(PYCACHE_DIR_NAME);
        fixture(&source);
        let command = precompile_command(Path::new("python3"), &source, &cache);
        let environment: std::collections::BTreeMap<OsString, OsString> = command
            .get_envs()
            .filter_map(|(key, value)| value.map(|value| (key.to_owned(), value.to_owned())))
            .collect();
        #[cfg(unix)]
        assert_eq!(environment.len(), 4);
        #[cfg(windows)]
        assert!((4..=5).contains(&environment.len()));
        for key in [
            "PATH",
            "LANG",
            "PYTHONDONTWRITEBYTECODE",
            "PYTHONPYCACHEPREFIX",
        ] {
            assert!(environment.contains_key(OsString::from(key).as_os_str()));
        }
        for key in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "SSH_AUTH_SOCK",
            "OPENAI_API_KEY",
            "DEEPSEEK_API_KEY",
            "PYTHONPATH",
        ] {
            assert!(!environment.contains_key(OsString::from(key).as_os_str()));
        }
    }

    #[cfg(unix)]
    #[test]
    fn reset_private_pycache_sets_0700_and_removes_stale_files() {
        use std::os::unix::fs::PermissionsExt;

        let temporary = tempfile::tempdir().expect("tempdir");
        let cache = temporary.path().join(PYCACHE_DIR_NAME);
        reset_private_pycache(&cache).expect("create cache");
        fs::write(cache.join("stale.pyc"), b"stale").expect("stale cache");
        reset_private_pycache(&cache).expect("reset cache");
        let metadata = fs::metadata(&cache).expect("cache metadata");
        assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
        assert_eq!(fs::read_dir(&cache).expect("cache entries").count(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn reset_private_pycache_rejects_symlink_without_touching_target() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let outside = temporary.path().join("outside");
        fs::create_dir(&outside).expect("outside directory");
        fs::write(outside.join("keep"), b"keep").expect("outside file");
        let cache = temporary.path().join(PYCACHE_DIR_NAME);
        std::os::unix::fs::symlink(&outside, &cache).expect("cache symlink");
        assert!(reset_private_pycache(&cache).is_err());
        assert_eq!(
            fs::read(outside.join("keep")).expect("outside file"),
            b"keep".to_vec()
        );
    }

    #[test]
    fn precompile_stdout_requires_typed_object_and_cache_invariants() {
        let valid = json!({
            "source_files": 2,
            "source_bytes": 20,
            "pyc_files": 2,
            "pyc_bytes": 400,
            "peak_written_bytes": 400,
            "force_rebuild": true,
        });
        assert!(validate_precompile_stdout(valid.to_string().as_bytes()).is_ok());
        for invalid in [
            b"[]".to_vec(),
            b"null".to_vec(),
            b"{}".to_vec(),
            br#"{"source_files":"2","source_bytes":20,"pyc_files":2,"pyc_bytes":400,"peak_written_bytes":400,"force_rebuild":true}"#.to_vec(),
            br#"{"source_files":2,"source_bytes":20,"pyc_files":2,"pyc_bytes":400,"peak_written_bytes":401,"force_rebuild":true}"#.to_vec(),
            br#"{"source_files":2,"source_bytes":20,"pyc_files":2,"pyc_bytes":400,"peak_written_bytes":400,"force_rebuild":false}"#.to_vec(),
        ] {
            assert!(validate_precompile_stdout(&invalid).is_err());
        }
    }

    #[test]
    fn successful_precompile_reports_peak_and_private_cache() {
        let temporary = tempfile::tempdir().expect("tempdir");
        let source = temporary.path().join("source");
        let data = temporary.path().join("data");
        fs::create_dir(&data).expect("data directory");
        let cache = data.join(PYCACHE_DIR_NAME);
        fixture(&source);
        reset_private_pycache(&cache).expect("create cache");
        let python = env::var("PYTHON").unwrap_or_else(|_| "python3".to_owned());
        let stats = precompile_python_sources(Path::new(&python), &source, &cache)
            .expect("precompile fixtures");
        assert!(stats["source_files"]
            .as_u64()
            .is_some_and(|value| value >= 2));
        assert_eq!(stats["source_files"], stats["pyc_files"]);
        assert_eq!(stats["pyc_bytes"], stats["peak_written_bytes"]);
        assert!(stats["peak_written_bytes"]
            .as_u64()
            .is_some_and(|value| value <= PYCACHE_MAX_BYTES));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&cache)
                    .expect("cache metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn precompile_timeout_kills_the_child_process_group() {
        use std::os::unix::process::CommandExt;

        let mut command = Command::new("/bin/sh");
        command.args(["-c", "/bin/sleep 30 & wait"]);
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        command.process_group(0);
        let began = Instant::now();
        let error = run_command_with_timeout(command, Duration::from_millis(50))
            .expect_err("timeout expected");
        assert!(
            error.to_string().contains("timed out"),
            "unexpected timeout error: {error}"
        );
        assert!(began.elapsed() < Duration::from_secs(2));
    }
}
