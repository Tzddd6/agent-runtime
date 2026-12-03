use crate::worker::WorkerGroup;
use rust_runtime::{
    AgentRegistry, AgentState, KernelServices, Operation, QueryRequest, Resources, Result,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_FRAME: u64 = 16 * 1024 * 1024;
const MAX_RESTARTS: usize = 3;
const MAX_WORKERS: usize = 64;
const TERMINATED: &str = "resident Worker terminated with its Agent";

type WorkerMap = BTreeMap<String, Arc<Slot>>;

#[derive(Default)]
pub struct Supervisor {
    workers: Mutex<WorkerMap>,
}

struct Slot {
    worker: Mutex<Resident>,
    shutdown: Arc<Mutex<ShutdownState>>,
}

#[derive(Default)]
struct ShutdownState {
    closed: bool,
    socket: Option<UnixStream>,
}

struct Resident {
    agent: String,
    limit: Resources,
    shutdown: Arc<Mutex<ShutdownState>>,
    connection: Option<Connection>,
    restart_count: usize,
    heartbeats: usize,
    rss_bytes: Option<u64>,
    failed: bool,
}

struct Connection {
    child: Child,
    stream: BufReader<UnixStream>,
    group: Option<WorkerGroup>,
}

impl Connection {
    fn start(agent: &str, limit: Resources, shutdown: &Mutex<ShutdownState>) -> Result<Self> {
        let mut shutdown = shutdown.lock().map_err(|_| "worker shutdown unavailable")?;
        if shutdown.closed {
            return Err(TERMINATED.into());
        }
        let (parent, child) = UnixStream::pair()?;
        let shutdown_socket = parent.try_clone()?;
        let write_fd: OwnedFd = child.try_clone()?.into();
        let read_fd: OwnedFd = child.into();
        let executable = std::env::current_exe()?;
        let group = WorkerGroup::open(agent, limit)?;
        let child = (|| -> Result<Child> {
            if let Some(group) = &group {
                group.constrain(limit)?;
            }
            Ok(Command::new(executable)
                .arg("__resident_worker")
                .env_clear()
                .stdin(Stdio::from(read_fd))
                .stdout(Stdio::from(write_fd))
                .stderr(Stdio::null())
                .spawn()?)
        })();
        let child = match child {
            Ok(child) => child,
            Err(error) => {
                if let Some(group) = &group {
                    group.reclaim()?;
                }
                return Err(error);
            }
        };
        let connection = Self {
            child,
            stream: BufReader::new(parent),
            group,
        };
        if let Some(group) = &connection.group {
            group.attach(connection.child.id())?;
        }
        shutdown.socket = Some(shutdown_socket);
        Ok(connection)
    }

    fn rpc(&mut self, input: &Value, timeout: Duration) -> Result<Value> {
        if self.child.try_wait()?.is_some() {
            return Err("worker exited".into());
        }
        self.stream.get_ref().set_write_timeout(Some(timeout))?;
        self.stream.get_ref().set_read_timeout(Some(timeout))?;
        write_frame(self.stream.get_mut(), input)?;
        read_frame(&mut self.stream)?.ok_or_else(|| "worker closed its connection".into())
    }

    fn stop(&mut self) -> Result<()> {
        if self.child.try_wait()?.is_none() {
            if let Err(error) = self.child.kill()
                && self.child.try_wait()?.is_none()
            {
                return Err(error.into());
            }
            self.child.wait()?;
        }
        if let Some(group) = &self.group {
            group.reclaim()?;
            self.group = None;
        }
        Ok(())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl Resident {
    fn closed(&self) -> Result<bool> {
        Ok(self
            .shutdown
            .lock()
            .map_err(|_| "worker shutdown unavailable")?
            .closed)
    }

    fn apply_limit(&mut self, agents: &AgentRegistry) -> Result<()> {
        let limit = agents
            .resource_limit(&self.agent)
            .unwrap_or(Resources::CAPACITY);
        if limit != self.limit && std::env::var_os("AIOS_CGROUP_ROOT").is_some() {
            self.stop()?;
            self.connection = Some(Connection::start(&self.agent, limit, &self.shutdown)?);
            self.limit = limit;
            self.rss_bytes = None;
        }
        Ok(())
    }

    fn ping(&mut self) -> Result<Value> {
        if self.closed()? {
            return Err(TERMINATED.into());
        }
        if let Some(connection) = self.connection.as_mut()
            && let Ok(reply) = connection.rpc(&json!({"op":"ping"}), Duration::from_secs(3))
            && reply["ok"] == true
        {
            self.heartbeats += 1;
            self.rss_bytes = reply["rss_bytes"].as_u64();
            return Ok(reply);
        }
        let pid = self.restart()?;
        Ok(json!({"ok":true,"restarted":true,"pid":pid,"restarts":self.restart_count}))
    }

    fn restart(&mut self) -> Result<u32> {
        if self.closed()? {
            return Err(TERMINATED.into());
        }
        self.stop()?;
        self.rss_bytes = None;
        if self.restart_count >= MAX_RESTARTS {
            self.failed = true;
            return Err("worker restart limit exceeded".into());
        }
        self.restart_count += 1;
        let connection = Connection::start(&self.agent, self.limit, &self.shutdown)?;
        let pid = connection.child.id();
        self.connection = Some(connection);
        Ok(pid)
    }

    fn stop(&mut self) -> Result<()> {
        if let Some(connection) = &mut self.connection {
            connection.stop()?;
            self.connection = None;
        }
        Ok(())
    }

    fn execute(&mut self, name: &str, params: &Value, timeout: Duration) -> Result<Value> {
        if self.closed()? {
            return Err(TERMINATED.into());
        }
        let alive = self
            .connection
            .as_mut()
            .is_some_and(|c| matches!(c.child.try_wait(), Ok(None)));
        if !alive {
            self.restart()?;
        }
        let connection = self
            .connection
            .as_mut()
            .ok_or("missing worker connection")?;
        let result = connection.rpc(&json!({"op":"exec","name":name,"params":params}), timeout);
        match result {
            Ok(reply) if reply["ok"] == true => Ok(reply["result"].clone()),
            Ok(reply) => Err(reply["error"]
                .as_str()
                .unwrap_or("worker tool failed")
                .to_owned()
                .into()),
            Err(_) if self.closed()? => Err(TERMINATED.into()),
            Err(error) => {
                let restart = self.restart();
                let state = if restart.is_ok() {
                    "restarted for future requests"
                } else {
                    "restart failed"
                };
                Err(
                    format!("worker lost its connection during execution ({state}): {error}")
                        .into(),
                )
            }
        }
    }
}

impl Supervisor {
    fn worker(&self, agents: &AgentRegistry, agent: &str) -> Result<Arc<Slot>> {
        let mut workers = self.workers.lock().expect("worker supervisor");
        // Check admission under the map lock so a queued request cannot create a
        // new Worker after termination has removed the original slot.
        if agents.state(agent) == Some(AgentState::Terminated) {
            return Err(TERMINATED.into());
        }
        if let Some(worker) = workers.get(agent) {
            return Ok(worker.clone());
        }
        if workers.len() >= MAX_WORKERS {
            return Err("resident worker capacity exceeded".into());
        }
        let shutdown = Arc::new(Mutex::new(ShutdownState::default()));
        let limit = agents.resource_limit(agent).unwrap_or(Resources::CAPACITY);
        let connection = Connection::start(agent, limit, &shutdown)?;
        let worker = Arc::new(Slot {
            worker: Mutex::new(Resident {
                agent: agent.to_owned(),
                limit,
                shutdown: shutdown.clone(),
                connection: Some(connection),
                restart_count: 0,
                heartbeats: 0,
                rss_bytes: None,
                failed: false,
            }),
            shutdown,
        });
        workers.insert(agent.to_owned(), worker.clone());
        Ok(worker)
    }

    pub fn ping(&self, agents: &AgentRegistry, agent: &str) -> Result<Value> {
        let slot = self.worker(agents, agent)?;
        let mut worker = slot.worker.lock().expect("resident worker");
        worker.apply_limit(agents)?;
        worker.ping()
    }

    pub fn execute(
        &self,
        agents: &AgentRegistry,
        agent: &str,
        name: &str,
        params: &Value,
        timeout: Duration,
    ) -> Result<Value> {
        let slot = self.worker(agents, agent)?;
        let mut worker = slot.worker.lock().expect("resident worker");
        worker.apply_limit(agents)?;
        worker.execute(name, params, timeout)
    }

    pub fn terminate(&self, agent: &str) -> Result<bool> {
        let slot = self
            .workers
            .lock()
            .expect("worker supervisor")
            .get(agent)
            .cloned();
        let Some(slot) = slot else {
            return Ok(false);
        };
        {
            let mut shutdown = slot
                .shutdown
                .lock()
                .map_err(|_| "worker shutdown unavailable")?;
            shutdown.closed = true;
            if let Some(socket) = shutdown.socket.take() {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }
        slot.worker.lock().expect("resident worker").stop()?;
        Ok(self
            .workers
            .lock()
            .expect("worker supervisor")
            .remove(agent)
            .is_some())
    }

    pub fn heartbeat(&self) {
        let workers: Vec<_> = self
            .workers
            .lock()
            .expect("worker supervisor")
            .values()
            .cloned()
            .collect();
        for worker in workers {
            if let Ok(mut worker) = worker.worker.try_lock()
                && !worker.failed
            {
                let _ = worker.ping();
            }
        }
    }

    pub fn snapshot(&self) -> Value {
        let workers = self.workers.lock().expect("worker supervisor").clone();
        json!(workers.into_iter().map(|(agent, worker)| {
            let mut worker = worker.worker.lock().expect("resident worker");
            let pid = worker.connection.as_mut().and_then(|connection| {
                matches!(connection.child.try_wait(), Ok(None)).then(|| connection.child.id())
            });
            let state = if pid.is_some() { "running" } else if worker.failed { "failed" } else { "stopped" };
            let group = worker.connection.as_ref().and_then(|connection| connection.group.as_ref());
            let info = json!({"agent":agent,"pid":pid,"transport":"unix","state":state,
                "cgroup_path":group.map(WorkerGroup::path),
                "heartbeats":worker.heartbeats,"restarts":worker.restart_count,"last_rss_bytes":worker.rss_bytes});
            (agent, info)
        }).collect::<BTreeMap<_,_>>())
    }
}

fn read_frame(reader: &mut impl BufRead) -> Result<Option<Value>> {
    let mut frame = Vec::new();
    reader.take(MAX_FRAME + 1).read_until(b'\n', &mut frame)?;
    if frame.is_empty() {
        return Ok(None);
    }
    if frame.len() as u64 > MAX_FRAME || frame.last() != Some(&b'\n') {
        return Err("invalid worker frame size".into());
    }
    Ok(Some(serde_json::from_slice(&frame)?))
}

fn write_frame(writer: &mut impl Write, value: &Value) -> Result<()> {
    let frame = serde_json::to_vec(value)?;
    if frame.len() as u64 >= MAX_FRAME {
        return Err("worker frame exceeds limit".into());
    }
    writer.write_all(&frame)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn worker_rss() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kib: u64 = status
        .lines()
        .find_map(|row| row.strip_prefix("VmRSS:"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    Some(kib * 1024)
}

pub fn child_main() -> Result<()> {
    let mut input = std::io::stdin().lock();
    // The parent attaches the child to its cgroup before sending the first frame.
    let mut request = read_frame(&mut input)?;
    if request.is_none() {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    std::thread::spawn(|| {
        // The private socket closes when the parent dies even when the worker
        // is busy and cannot read its next request yet.
        let mut peer = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLRDHUP,
            revents: 0,
        };
        loop {
            let result = unsafe { libc::poll(&mut peer, 1, -1) };
            if result > 0
                && peer.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)
                    != 0
            {
                std::process::exit(0);
            }
            if result < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                std::process::exit(1);
            }
        }
    });
    let mut output = std::io::stdout().lock();
    let mut kernel = KernelServices::open(None)?;
    while let Some(frame) = request {
        let result = match frame["op"].as_str() {
            Some("ping") => json!({"ok":true,"pid":std::process::id(),"rss_bytes":worker_rss(),
                "ts":SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64()}),
            Some("exec") => {
                let query_data =
                    json!({"tool_calls":[{"name":frame["name"],"parameters":frame["params"]}]});
                let operation = Operation::Syscall {
                    query_type: "tool".into(),
                    query_data: query_data.clone(),
                };
                if operation.requires_kernel_tool() {
                    json!({"ok":false,"error":"stateful tool requires the kernel"})
                } else {
                    let response = kernel.query(QueryRequest {
                        agent_name: None,
                        user_id: None,
                        query_type: "tool".into(),
                        query_data,
                    });
                    if response["response"]["error"].is_null() {
                        json!({"ok":true,"result":response["response"]["response_message"]})
                    } else {
                        json!({"ok":false,"error":response["response"]["error"]})
                    }
                }
            }
            _ => json!({"ok":false,"error":"unknown worker operation"}),
        };
        write_frame(&mut output, &result)?;
        request = read_frame(&mut input)?;
    }
    Ok(())
}
