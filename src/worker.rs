use rust_runtime::{KernelServices, Node, Operation, Resources};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);
type AgentGroups = BTreeMap<PathBuf, BTreeMap<u64, Resources>>;

static AGENT_GROUPS: LazyLock<Mutex<AgentGroups>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));
static SCRATCH: OnceLock<PathBuf> = OnceLock::new();
static WORKERS: LazyLock<Mutex<WorkerStatus>> =
    LazyLock::new(|| Mutex::new(WorkerStatus::default()));

#[derive(Default)]
struct WorkerStatus {
    active: BTreeMap<u64, ActiveWorker>,
    terminated: BTreeSet<String>,
    quarantined: BTreeSet<String>,
    receipts: VecDeque<Value>,
}

struct ActiveWorker {
    agent: String,
    cancelled: Arc<AtomicBool>,
    #[cfg(target_os = "linux")]
    pidfd: Option<std::os::fd::OwnedFd>,
}

pub fn snapshot() -> Value {
    let status = WORKERS.lock().expect("worker status");
    json!({"active":status.active.len(),"quarantined_agents":status.quarantined,"receipts":status.receipts})
}

pub fn terminate_agent(agent: &str) -> Result<(), String> {
    let mut status = WORKERS.lock().map_err(|_| "worker status unavailable")?;
    status.terminated.insert(agent.to_owned());
    for worker in status
        .active
        .values()
        .filter(|worker| worker.agent == agent)
    {
        worker.cancelled.store(true, Ordering::Release);
        #[cfg(target_os = "linux")]
        if let Some(pidfd) = &worker.pidfd {
            use std::os::fd::AsRawFd;
            // The pidfd still refers to the original child after its numeric PID is recycled.
            unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    pidfd.as_raw_fd(),
                    libc::SIGKILL,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                );
            }
        }
    }
    Ok(())
}

pub const TERMINATED: &str = "isolated Worker terminated with its Agent";

struct WorkerRun<'a> {
    agent: &'a str,
    id: u64,
    cancelled: Arc<AtomicBool>,
}

impl<'a> WorkerRun<'a> {
    fn start(agent: &'a str) -> Result<Self, String> {
        let mut status = WORKERS.lock().map_err(|_| "worker status unavailable")?;
        if status.terminated.contains(agent) {
            return Err(TERMINATED.into());
        }
        if status.quarantined.contains(agent) {
            return Err("agent was quarantined after an unconfirmed Worker cleanup".into());
        }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let cancelled = Arc::new(AtomicBool::new(false));
        status.active.insert(
            id,
            ActiveWorker {
                agent: agent.to_owned(),
                cancelled: cancelled.clone(),
                #[cfg(target_os = "linux")]
                pidfd: None,
            },
        );
        Ok(Self {
            agent,
            id,
            cancelled,
        })
    }

    fn attach_child(&self, pid: u32) {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::{FromRawFd, OwnedFd};
            // This process owns the child and has yet to reap it.
            let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
            if raw >= 0 {
                let fd = unsafe { OwnedFd::from_raw_fd(raw as libc::c_int) };
                if let Some(worker) = WORKERS
                    .lock()
                    .expect("worker status")
                    .active
                    .get_mut(&self.id)
                {
                    worker.pidfd = Some(fd);
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = pid;
    }

    fn record(&self, receipt: Value, quarantined: bool) {
        let mut status = WORKERS.lock().expect("worker status");
        if quarantined {
            status.quarantined.insert(self.agent.to_owned());
        }
        if status.receipts.len() >= 100 {
            status.receipts.pop_front();
        }
        status.receipts.push_back(receipt);
    }
}

impl Drop for WorkerRun<'_> {
    fn drop(&mut self) {
        WORKERS
            .lock()
            .expect("worker status")
            .active
            .remove(&self.id);
    }
}

pub struct Scratch {
    _directory: tempfile::TempDir,
    _lease: std::fs::File,
}

pub fn setup_scratch(state: Option<&Path>) -> rust_runtime::Result<Scratch> {
    #[cfg(unix)]
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};

    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0;
    if let Some(state) = state {
        std::fs::create_dir_all(state)?;
    }
    let root = state.map_or_else(
        || std::env::temp_dir().join(format!("rust-runtime-{uid}-workers")),
        |state| state.join("worker-scratch"),
    );
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    match builder.create(&root) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(error) => return Err(error.into()),
    }
    let metadata = std::fs::symlink_metadata(&root)?;
    if !metadata.is_dir() {
        return Err("worker scratch root must be a directory".into());
    }
    #[cfg(unix)]
    if metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err("worker scratch root must be private to the current user".into());
    }
    let root = root.canonicalize()?;
    let startup = std::fs::File::open(&root)?;
    startup.lock()?;
    for entry in std::fs::read_dir(&root)? {
        let entry = entry?;
        let owned_name = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix("run-"))
            .is_some_and(|suffix| {
                suffix.len() == 16 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
            });
        if owned_name && entry.file_type()?.is_dir() {
            let previous = std::fs::File::open(entry.path())?;
            if previous.try_lock().is_ok() {
                std::fs::remove_dir_all(entry.path())?;
            }
        }
    }
    let directory = tempfile::Builder::new()
        .prefix("run-")
        .rand_bytes(16)
        .tempdir_in(&root)?;
    let lease = std::fs::File::open(directory.path())?;
    lease.lock_shared()?;
    SCRATCH
        .set(directory.path().to_owned())
        .map_err(|_| "worker scratch is already configured")?;
    Ok(Scratch {
        _directory: directory,
        _lease: lease,
    })
}

static ROOT_START: LazyLock<String> = LazyLock::new(|| {
    process_identity(std::process::id())
        .ok()
        .flatten()
        .map(|(_, start)| start)
        .unwrap_or_else(|| "0".into())
});

fn process_identity(pid: u32) -> std::io::Result<Option<(bool, String)>> {
    let stat = match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let fields = stat
        .rsplit_once(')')
        .map(|(_, fields)| fields)
        .ok_or(std::io::Error::other("invalid process identity"))?;
    let items: Vec<_> = fields.split_whitespace().collect();
    let state = items
        .first()
        .ok_or(std::io::Error::other("missing process state"))?;
    let start = items
        .get(19)
        .ok_or(std::io::Error::other("missing process start time"))?;
    Ok(Some((!matches!(*state, "Z" | "X"), (*start).into())))
}

/// Claim the configured delegated root and reclaim only recognizable groups
/// whose owning runtime is no longer alive.
pub fn recover_root() -> rust_runtime::Result<Option<std::fs::File>> {
    let Some(root) = std::env::var_os("AIOS_CGROUP_ROOT") else {
        return Ok(None);
    };
    let root = PathBuf::from(root);
    let lock = std::fs::File::open(&root)?;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // The descriptor is open for the lifetime of the delegated root guard.
        if unsafe { libc::fstatfs(lock.as_raw_fd(), info.as_mut_ptr()) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }
        if unsafe { info.assume_init() }.f_type != libc::CGROUP2_SUPER_MAGIC {
            return Err("worker root must be on a cgroup v2 filesystem".into());
        }
    }
    lock.try_lock()
        .map_err(|_| "worker cgroup root is already owned")?;
    let controls = std::fs::read_to_string(root.join("cgroup.subtree_control"))?;
    if !["cpu", "memory", "pids"]
        .iter()
        .all(|name| controls.split_whitespace().any(|control| control == *name))
    {
        return Err("cgroup root must delegate cpu, memory and pids".into());
    }
    let mut cleanup = Vec::new();
    for entry in std::fs::read_dir(&root)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let label = entry.file_name();
        let fields = label
            .to_str()
            .and_then(|label| label.strip_prefix("rust-agent-"))
            .ok_or("worker cgroup root contains a foreign group")?
            .split('-')
            .collect::<Vec<_>>();
        let (pid, start, agent) = match fields.as_slice() {
            [pid, agent] => (*pid, None, *agent),
            [pid, start, agent] if start.parse::<u64>().is_ok() => (*pid, Some(*start), *agent),
            _ => return Err("worker cgroup has an invalid owner name".into()),
        };
        let pid_number = pid
            .parse::<u32>()
            .ok()
            .filter(|pid| *pid > 0)
            .ok_or("invalid previous runtime PID")?;
        if agent.len() != 24 || !agent.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("worker cgroup has an invalid agent name".into());
        }
        if let Some((true, actual)) = process_identity(pid_number)?
            && start.is_none_or(|start| start == "0" || start == actual)
        {
            return Err("worker cgroup still belongs to a living runtime".into());
        }
        let mut children = Vec::new();
        let prefix = format!("rust-{pid}-");
        for child in std::fs::read_dir(entry.path())? {
            let child = child?;
            if !child.file_type()?.is_dir() {
                continue;
            }
            if child
                .file_name()
                .to_str()
                .and_then(|name| name.strip_prefix(&prefix))
                .and_then(|number| number.parse::<u64>().ok())
                .is_none()
            {
                return Err("worker cgroup contains an unrecognized child".into());
            }
            for entry in std::fs::read_dir(child.path())? {
                if entry?.file_type()?.is_dir() {
                    return Err("worker cgroup contains an unrecognized descendant".into());
                }
            }
            children.push(child.path());
        }
        cleanup.push((entry.path(), children));
    }
    for (agent, children) in cleanup {
        std::fs::write(agent.join("cgroup.kill"), "1")?;
        for child in children {
            reclaim_cgroup(&child)?;
        }
        reclaim_cgroup(&agent)?;
    }
    Ok(Some(lock))
}

struct AgentGroup {
    path: PathBuf,
    worker_id: u64,
}

impl AgentGroup {
    fn open(root: &Path, name: &str, worker_id: u64, limit: Resources) -> Result<Self, String> {
        let digest = format!("{:x}", Sha256::digest(name.as_bytes()));
        let path = root.join(format!(
            "rust-agent-{}-{}-{}",
            std::process::id(),
            *ROOT_START,
            &digest[..24]
        ));
        let mut groups = AGENT_GROUPS
            .lock()
            .map_err(|_| "agent cgroup registry unavailable")?;
        if let Some(active) = groups.get_mut(&path) {
            let previous = active
                .values()
                .copied()
                .reduce(Resources::min)
                .expect("active cgroup");
            let effective = previous.min(limit);
            if effective != previous
                && let Err(error) = set_limits(&path, effective)
            {
                let _ = set_limits(&path, previous);
                return Err(error);
            }
            active.insert(worker_id, limit);
        } else {
            std::fs::create_dir(&path).map_err(|error| error.to_string())?;
            let initialized = set_limits(&path, limit).and_then(|_| {
                std::fs::write(path.join("cgroup.subtree_control"), "+cpu +memory +pids")
                    .map_err(|error| error.to_string())
            });
            if let Err(error) = initialized {
                let _ = std::fs::remove_dir(&path);
                return Err(error);
            }
            groups.insert(path.clone(), BTreeMap::from([(worker_id, limit)]));
        }
        Ok(Self { path, worker_id })
    }
}

impl Drop for AgentGroup {
    fn drop(&mut self) {
        if let Ok(mut groups) = AGENT_GROUPS.lock()
            && let Some(active) = groups.get_mut(&self.path)
            && let Some(released) = active.remove(&self.worker_id)
        {
            if let Some(effective) = active.values().copied().reduce(Resources::min) {
                if effective.min(released) != effective
                    && let Err(error) = set_limits(&self.path, effective)
                {
                    eprintln!("agent cgroup limit restoration failed: {error}");
                }
            } else {
                if let Err(error) = std::fs::remove_dir(&self.path) {
                    eprintln!("agent cgroup cleanup failed: {error}");
                }
                groups.remove(&self.path);
            }
        }
    }
}

pub(crate) struct WorkerGroup {
    path: PathBuf,
    _agent: AgentGroup,
}

impl WorkerGroup {
    pub(crate) fn open(agent: &str, limit: Resources) -> Result<Option<Self>, String> {
        let Some(root) = std::env::var_os("AIOS_CGROUP_ROOT") else {
            return Ok(None);
        };
        let root = PathBuf::from(root);
        let controls = std::fs::read_to_string(root.join("cgroup.subtree_control"))
            .map_err(|error| error.to_string())?;
        if !["cpu", "memory", "pids"]
            .iter()
            .all(|item| controls.split_whitespace().any(|value| value == *item))
        {
            return Err("cgroup root must delegate cpu, memory and pids".into());
        }
        let worker_id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let agent = AgentGroup::open(&root, agent, worker_id, limit)?;
        let path = agent.path.join(format!("rust-{}-{worker_id}", std::process::id()));
        std::fs::create_dir(&path).map_err(|error| error.to_string())?;
        Ok(Some(Self { path, _agent: agent }))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn constrain(&self, limit: Resources) -> Result<(), String> {
        set_limits(&self.path, limit)
    }

    pub(crate) fn attach(&self, pid: u32) -> std::io::Result<()> {
        std::fs::write(self.path.join("cgroup.procs"), pid.to_string())
    }

    pub(crate) fn reclaim(&self) -> std::io::Result<()> {
        reclaim_cgroup(&self.path)
    }
}

fn set_limits(group: &std::path::Path, resources: Resources) -> Result<(), String> {
    let write = |name: &str, value: String| {
        std::fs::write(group.join(name), value).map_err(|error| error.to_string())
    };
    write(
        "cpu.max",
        format!(
            "{} 100000",
            resources.cpu_milli.saturating_mul(100).max(1000)
        ),
    )?;
    write("memory.max", resources.memory_bytes.to_string())?;
    write("memory.swap.max", "0".into())?;
    write("pids.max", resources.pids.to_string())
}

fn usage_sample(group: &Path) -> Value {
    Value::Object(
        ["cpu.stat", "memory.events", "pids.events"]
            .into_iter()
            .filter_map(|name| {
                std::fs::read_to_string(group.join(name))
                    .ok()
                    .map(|value| (name.to_owned(), json!(value)))
            })
            .collect(),
    )
}

pub fn child_main() -> Result<(), Box<dyn std::error::Error>> {
    let _scratch = std::env::var_os("AIOS_WORKER_SCRATCH")
        .map(|directory| {
            let lease = std::fs::File::open(directory)?;
            lease.lock_shared()?;
            Ok::<_, std::io::Error>(lease)
        })
        .transpose()?;
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let (node, dependencies): (Node, BTreeMap<String, Value>) = serde_json::from_str(&input)?;
    let result = if matches!(node.operation.base(), Operation::Syscall { query_type, .. } if query_type.eq_ignore_ascii_case("tool"))
    {
        KernelServices::open(None)
            .map_err(|error| error.to_string())?
            .execute_node(&node, &dependencies)
    } else {
        node.operation.run(&dependencies)
    };
    serde_json::to_writer(std::io::stdout(), &result)?;
    Ok(())
}

fn exit_code(status: ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status
            .code()
            .unwrap_or_else(|| -status.signal().unwrap_or(1))
    }
    #[cfg(not(unix))]
    {
        status.code().unwrap_or(-1)
    }
}

/// The child waits for its input until it has been assigned to the cgroup.
pub fn execute(
    node: &Node,
    dependencies: &BTreeMap<String, Value>,
    interrupt_before_start: bool,
) -> Result<(Option<Value>, Value), String> {
    execute_with_limit(
        node,
        dependencies,
        interrupt_before_start,
        node.resources,
        None,
    )
}

fn execute_with_limit(
    node: &Node,
    dependencies: &BTreeMap<String, Value>,
    interrupt_before_start: bool,
    agent_limit: Resources,
    timeout: Option<Duration>,
) -> Result<(Option<Value>, Value), String> {
    let agent = node.agent.as_deref().unwrap_or("anonymous_agent");
    let running = WorkerRun::start(agent)?;
    let worker_group = WorkerGroup::open(agent, agent_limit)?;
    let group = worker_group.as_ref().map(WorkerGroup::path);
    let mut random = [0u8; 16];
    if let Err(error) = getrandom::fill(&mut random) {
        if let Some(group) = &group {
            let _ = std::fs::remove_dir(group);
        }
        return Err(error.to_string());
    }
    let id = random
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let mut child_pid = None;
    let mut child_returncode = None;
    let mut result = (|| -> Result<(Option<Value>, Value), String> {
        if let Some(group) = &worker_group {
            group.constrain(node.resources)?;
        }
        let input = if interrupt_before_start {
            None
        } else {
            Some(serde_json::to_vec(&(node, dependencies)).map_err(|error| error.to_string())?)
        };
        let executable = std::env::current_exe().map_err(|error| error.to_string())?;
        if running.cancelled.load(Ordering::Acquire) {
            return Err(TERMINATED.into());
        }
        let output_file = tempfile::tempfile().map_err(|error| error.to_string())?;
        let mut command = Command::new(executable);
        command
            .arg("__worker")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::from(
                output_file.try_clone().map_err(|error| error.to_string())?,
            ))
            .stderr(Stdio::null());
        if let Some(directory) = SCRATCH.get() {
            command
                .env("TMPDIR", directory)
                .env("AIOS_WORKER_SCRATCH", directory);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        rust_runtime::process_lifetime::terminate_with_parent(&mut command);
        let mut child = command.spawn().map_err(|error| error.to_string())?;
        let pid = child.id();
        child_pid = Some(pid);
        if let Some(group) = &worker_group
            && let Err(error) = group.attach(pid)
        {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error.to_string());
        }
        running.attach_child(pid);
        if running.cancelled.load(Ordering::Acquire) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(TERMINATED.into());
        }
        let (value, status) = if interrupt_before_start {
            if let Err(error) = child.kill() {
                let _ = child.wait();
                return Err(error.to_string());
            }
            let status = child.wait().map_err(|error| error.to_string())?;
            (None, status)
        } else {
            let written = child
                .stdin
                .take()
                .ok_or("worker stdin unavailable")?
                .write_all(input.as_deref().ok_or("worker input unavailable")?);
            if let Err(error) = written {
                let _ = child.kill();
                let _ = child.wait();
                if running.cancelled.load(Ordering::Acquire) {
                    return Err(TERMINATED.into());
                }
                return Err(error.to_string());
            }
            let output = wait_for_worker(child, output_file, timeout, &running.cancelled)?;
            child_returncode = Some(exit_code(output.status));
            if !output.status.success() {
                return Err(format!("worker exited: {}", output.status));
            }
            let value = serde_json::from_slice::<Result<Value, String>>(&output.stdout)
                .map_err(|error| format!("invalid worker output: {error}"))??;
            (Some(value), output.status)
        };
        let (operation, parameters) = match node.operation.base() {
            Operation::Syscall { query_data, .. } => (
                query_data["tool_calls"][0]["name"]
                    .as_str()
                    .unwrap_or("node"),
                &query_data["tool_calls"][0]["parameters"],
            ),
            _ => ("node", &Value::Null),
        };
        let parameters_sha256 = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(parameters).map_err(|error| error.to_string())?)
        );
        let result_sha256 = value
            .as_ref()
            .map(|result| {
                serde_json::to_vec(result).map(|bytes| format!("{:x}", Sha256::digest(bytes)))
            })
            .transpose()
            .map_err(|error| error.to_string())?;
        Ok((
            value,
            json!({"id":id,"agent":node.agent,"pid":pid,"operation":operation,
            "parameters_sha256":parameters_sha256,"result_sha256":result_sha256,"returncode":exit_code(status),
            "interrupted_before_start":interrupt_before_start,"reclaimed":true,
            "enforcement":if group.is_some() {"cgroup_v2"} else {"process_group"},
            "cgroup_path":group,"resource_limit":node.resources}),
        ))
    })();
    let enforcement = if group.is_some() {
        "cgroup_v2"
    } else {
        "process_group"
    };
    let usage = group.map(usage_sample);
    if let Ok((_, receipt)) = &mut result
        && let Some(usage) = &usage
    {
        receipt["usage"] = usage.clone();
    }
    let cleanup = match &worker_group {
        Some(group) => {
            group.reclaim().map_err(|error| format!("worker cgroup cleanup failed: {error}"))
        }
        None => child_pid.map_or(Ok(()), reclaim_process_group),
    };
    if let Err(detail) = cleanup {
        running.record(
            json!({"id":id,"agent":agent,"pid":child_pid,"enforcement":enforcement,
            "cgroup_path":group,"resource_limit":node.resources,"returncode":child_returncode,
            "usage":usage,"reclaimed":false}),
            true,
        );
        return Err(detail);
    }
    running.record(
        match &result {
            Ok((_, receipt)) => receipt.clone(),
            Err(detail) => json!({"id":id,"agent":agent,"pid":child_pid,"enforcement":enforcement,
            "cgroup_path":group,"resource_limit":node.resources,"returncode":child_returncode,
            "usage":usage,"reclaimed":true,"failed":true,"terminated":detail == TERMINATED}),
        },
        false,
    );
    result
}

fn reclaim_process_group(pid: u32) -> Result<(), String> {
    #[cfg(unix)]
    {
        // Reclaim descendants in the worker's dedicated process group.
        let code = unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
        if code != 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH) {
            return Err("worker process group cleanup failed".into());
        }
        let start = std::time::Instant::now();
        loop {
            let present = unsafe { libc::kill(-(pid as i32), 0) };
            if present != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                break;
            }
            if start.elapsed() > std::time::Duration::from_secs(5) {
                return Err("worker process group remains active".into());
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
    Ok(())
}

pub fn run(
    node: &Node,
    dependencies: &BTreeMap<String, Value>,
    agent_limit: Resources,
) -> Result<Value, String> {
    execute_with_limit(node, dependencies, false, agent_limit, None)?
        .0
        .ok_or_else(|| "worker returned no result".into())
}

pub fn run_direct(node: &Node, timeout: Duration) -> Result<(Value, Value), String> {
    run_scoped(node, timeout, Resources::CAPACITY)
}

pub fn run_scoped(
    node: &Node,
    timeout: Duration,
    limit: Resources,
) -> Result<(Value, Value), String> {
    let (output, receipt) =
        execute_with_limit(node, &BTreeMap::new(), false, limit, Some(timeout))?;
    Ok((output.ok_or("worker returned no result")?, receipt))
}

pub fn tool_timeout(data: &Value) -> Result<Option<Duration>, &'static str> {
    data.get("execution_timeout")
        .filter(|value| !value.is_null())
        .map(|value| {
            value
                .as_f64()
                .filter(|seconds| *seconds > 0.0 && *seconds <= 60.0)
                .map(Duration::from_secs_f64)
                .ok_or("invalid worker timeout")
        })
        .transpose()
}

pub fn run_tool_query(
    agent: &str,
    calls: Vec<Value>,
    resources: Resources,
    limit: Resources,
    timeout: Option<Duration>,
    mut execute_local: impl FnMut(Value) -> Result<Value, String>,
) -> Result<Value, String> {
    let single = calls.len() == 1;
    let mut results = Vec::with_capacity(calls.len());
    let mut receipts = Vec::new();
    let mut response = 'batch: {
        for call in calls {
            let name = call["name"].as_str().unwrap_or_default().to_owned();
            let mut response = if rust_runtime::is_isolated_tool(&name) {
                let timeout = timeout.unwrap_or_else(|| {
                    Duration::from_secs(if name == "web.fetch" { 40 } else { 10 })
                });
                let node = serde_json::from_value::<Node>(json!({
                    "id":"direct-tool","agent":agent,"resources":resources,
                    "operation":{"type":"syscall","query_type":"tool","query_data":{"tool_calls":[call]}}
                }))
                .map_err(|error| error.to_string())?;
                KernelServices::worker_tool_response(run_scoped(&node, timeout, limit))
            } else {
                execute_local(call)?
            };
            if single {
                return Ok(response);
            }
            if let Some(receipt) = response["metadata"]
                .as_object_mut()
                .and_then(|meta| meta.remove("worker"))
            {
                receipts.push(receipt);
            }
            if !response["error"].is_null() {
                break 'batch response;
            }
            results.push(json!({"tool":name,"result":response["response_message"].take()}));
        }
        KernelServices::tool_batch_response(results)
    };
    if !receipts.is_empty() {
        response["metadata"]["workers"] = json!(receipts);
    }
    Ok(response)
}

fn wait_for_worker(
    mut child: std::process::Child,
    mut file: std::fs::File,
    timeout: Option<Duration>,
    cancelled: &AtomicBool,
) -> Result<std::process::Output, String> {
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().map_err(|error| error.to_string())? {
            if !status.success() && cancelled.load(Ordering::Acquire) {
                return Err(TERMINATED.into());
            }
            break status;
        }
        let reason = if cancelled.load(Ordering::Acquire) {
            Some(TERMINATED)
        } else if timeout.is_some_and(|timeout| start.elapsed() >= timeout) {
            Some("worker execution timed out")
        } else {
            None
        };
        if let Some(reason) = reason {
            let _ = child.kill();
            let _ = child.wait();
            return Err(reason.into());
        }
        std::thread::sleep(Duration::from_millis(2));
    };
    file.rewind().map_err(|error| error.to_string())?;
    let mut stdout = Vec::new();
    file.take(16 * 1024 * 1024 + 1)
        .read_to_end(&mut stdout)
        .map_err(|error| error.to_string())?;
    if stdout.len() > 16 * 1024 * 1024 {
        return Err("worker output exceeds limit".into());
    }
    Ok(std::process::Output {
        status,
        stdout,
        stderr: Vec::new(),
    })
}

fn reclaim_cgroup(path: &std::path::Path) -> std::io::Result<()> {
    std::fs::write(path.join("cgroup.kill"), "1")?;
    let start = Instant::now();
    loop {
        match std::fs::remove_dir(path) {
            Err(error)
                if error.raw_os_error() == Some(libc::EBUSY)
                    && start.elapsed() < Duration::from_secs(2) =>
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            result => return result,
        }
    }
}
