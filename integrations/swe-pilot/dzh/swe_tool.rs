//! External Docker tool lane for the native openEuler engineering pilot.
#[path = "segment_policy.rs"]
mod segment_policy;
#[path = "segment_store.rs"]
mod segment_store;
#[path = "workflow_coordinator.rs"]
mod workflow_coordinator;

use aios_scheduler::{
    drf::DRFAdmissionController,
    resource::ResourceVector,
    scheduler::{NativeSchedulerEngine, SchedulerPolicy, SyscallOutcome, SyscallTarget},
};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env,
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::{
        fs::PermissionsExt,
        io::OwnedFd,
        net::{UnixListener, UnixStream},
        process::ExitStatusExt,
    },
    path::Path,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use workflow_coordinator::{Coordinator, ManagedSegment};

const RESERVATION: ResourceVector = ResourceVector::new(1000, 64 << 20, 1);

#[derive(Deserialize)]
struct Request {
    run: String,
    action: String,
    argv_sha256: String,
    command_sha256: String,
    args: Vec<String>,
    client_pid: u32,
    #[serde(skip)]
    managed: Option<ManagedSegment>,
}

impl Request {
    fn header(&self, id: u64) -> Value {
        let mut fields = json!({"syscall_id": id, "run": self.run, "action_id": self.action,
               "command_sha256": self.command_sha256, "argv_sha256": self.argv_sha256,
               "client_pid": self.client_pid, "lane": "Tool"});
        if let Some(segment) = &self.managed {
            fields["workflow"] = json!(self.run);
            fields["segment"] = json!(segment.lease.segment);
            fields["generation"] = json!(segment.lease.generation);
        }
        fields
    }

    // Accept only mini's docker exec layout. The daemon never executes commands on the host shell.
    fn container_index(&self) -> io::Result<usize> {
        let bad = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected docker exec [-w dir] [-e env] CONTAINER INTERPRETER COMMAND",
            )
        };
        if self.args.first().map(String::as_str) != Some("exec")
            || self.run.is_empty()
            || self.action.len() != 32
            || !self.action.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(bad());
        }
        let mut i = 1;
        while matches!(
            self.args.get(i).map(String::as_str),
            Some("-w" | "-e" | "--workdir" | "--env")
        ) {
            i += 2;
        }
        let container = self.args.get(i).ok_or_else(bad)?;
        if container.is_empty()
            || container.starts_with('-')
            || !container
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
            || self.args.len() < i + 2
        {
            return Err(bad());
        }
        Ok(i)
    }
}

#[derive(Clone)]
struct Trace(Arc<Mutex<File>>);
impl Trace {
    fn write(&self, mut row: Value, event: &str, fields: Value) {
        row["event"] = json!(event);
        row["unix_ns"] = json!(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64);
        row.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let mut file = self.0.lock();
        writeln!(file, "{row}").expect("write tool trace");
    }
}

type Pending = Arc<Mutex<HashMap<u64, (Arc<Request>, Instant)>>>;

#[derive(Clone)]
struct ToolLane {
    engine: NativeSchedulerEngine,
    tasks: Pending,
    trace: Trace,
    workflow_blocked: Arc<AtomicBool>,
}

fn execute(
    id: u64,
    req: &Request,
    submitted: Instant,
    binary: &str,
    trace: &Trace,
) -> io::Result<Value> {
    let index = req.container_index()?;
    let header = req.header(id);
    let container = &req.args[index];
    trace.write(
        header.clone(),
        "allocated",
        json!({"wait_ms": submitted.elapsed().as_secs_f64()*1000.0,
        "container": container, "reservation": RESERVATION}),
    );
    let tag = format!("DZH-PID-{}:", req.action);
    // One short trampoline emits its namespace PID before exec replaces it with the exact original interpreter.
    let (mut input, writer) = UnixStream::pair()?;
    let err = writer.try_clone()?;
    let mut command = Command::new(binary);
    command
        .args(&req.args[..=index])
        .args([
            "/bin/sh",
            "-c",
            "printf '%s%s\\n' \"$0\" \"$$\"; exec \"$@\"",
            &tag,
        ])
        .args(&req.args[index + 1..])
        .stdin(Stdio::null())
        .stdout(Stdio::from(OwnedFd::from(writer)))
        .stderr(Stdio::from(OwnedFd::from(err)));
    let mut child = command.spawn()?;
    drop(command);
    trace.write(
        header.clone(),
        "worker_spawn",
        json!({"host_cli_pid":child.id(),"container":container}),
    );
    let captured = (|| -> io::Result<Vec<u8>> {
        let mut reader = BufReader::new(&mut input);
        let mut data = Vec::new();
        let mut line = Vec::new();
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            // Docker can multiplex stderr ahead of stdout even though the trampoline printed first.
            if let Some(offset) = line
                .windows(tag.len())
                .position(|part| part == tag.as_bytes())
            {
                if let Some(pid) = std::str::from_utf8(&line[offset + tag.len()..])
                    .ok()
                    .and_then(|s| s.trim_end().parse::<u32>().ok())
                {
                    data.extend_from_slice(&line[..offset]);
                    trace.write(header.clone(), "container_exec", json!({"container":container,"container_pid":pid,"host_cli_pid":child.id()}));
                    reader.read_to_end(&mut data)?;
                    break;
                }
            }
            data.extend_from_slice(&line);
        }
        Ok(data)
    })();
    let status = child.wait()?;
    let code = status.code().unwrap_or(128 + status.signal().unwrap_or(0));
    trace.write(
        header,
        "worker_exit",
        json!({"host_cli_pid":child.id(),"code":code}),
    );
    Ok(json!({"code":code,"output":String::from_utf8_lossy(&captured?)}))
}

fn handle(
    stream: UnixStream,
    lane: &ToolLane,
    coordinator: Option<&Coordinator>,
) -> io::Result<()> {
    let mut line = Vec::new();
    let mut input = BufReader::new(&stream).take(4 * 1024 * 1024);
    input.read_until(b'\n', &mut line)?;
    if line.last() != Some(&b'\n') {
        return Err(io::Error::other("incomplete request"));
    }
    let value: Value = serde_json::from_slice(&line)?;
    if value.get("op").is_some() {
        let response = coordinator
            .ok_or_else(|| io::Error::other("managed execution requires DZH_WORKFLOW_STATE"))
            .and_then(|coordinator| coordinator.request(value));
        let response = match response {
            Ok(result) => json!({"ok":true,"result":result}),
            Err(error) => json!({"ok":false,"error":error.to_string()}),
        };
        serde_json::to_writer(&stream, &response)?;
        return Ok(());
    }
    let req: Arc<Request> = Arc::new(serde_json::from_value(value)?);
    req.container_index()?;
    let outcome = lane.submit(req);
    let result = if outcome.status_code == 200 {
        outcome.payload
    } else {
        json!({"code":125,"output":format!("DZH tool dispatch failed: {}\n",outcome.error.unwrap_or_default())})
    };
    serde_json::to_writer(&stream, &result)?;
    Ok(())
}

impl ToolLane {
    fn submit(&self, req: Arc<Request>) -> SyscallOutcome {
        let id = self.engine.tracker().next_id();
        self.tasks.lock().insert(id, (req.clone(), Instant::now()));
        self.trace.write(
            req.header(id),
            "queued",
            json!({"queue_depth_before": self.engine.queue_depth(SyscallTarget::Tool)}),
        );
        let reply = self.engine.submit_identified(
            id,
            req.run.clone(),
            SyscallTarget::Tool,
            false,
            Some(RESERVATION),
            None,
        );
        let outcome = match reply {
            Ok(rx) => rx
                .blocking_recv()
                .unwrap_or_else(|e| SyscallOutcome::error(503, e.to_string())),
            Err(e) => SyscallOutcome::error(503, e.to_string()),
        };
        self.tasks.lock().remove(&id);
        self.trace.write(req.header(id), "completed", json!({"scheduler_status": outcome.status_code,
        "engine_wait_ms":outcome.waiting_time_s * 1000.0, "turnaround_ms":outcome.turnaround_time_s * 1000.0,
        "resources_used_after_reply": self.engine.drf().used(), "scheduler_error":outcome.error}));
        outcome
    }
}

fn main() -> io::Result<()> {
    let socket = env::var("DZH_SOCKET").expect("DZH_SOCKET");
    let binary = env::var("DZH_DOCKER").unwrap_or_else(|_| "docker".into());
    let slots: u64 = env::var("DZH_SLOTS")
        .unwrap_or_else(|_| "2".into())
        .parse()
        .map_err(|_| io::Error::other("invalid DZH_SLOTS"))?;
    if !(1..=4).contains(&slots) {
        return Err(io::Error::other("DZH tool lane supports 1 to 4 slots"));
    }
    let trace = Trace(Arc::new(Mutex::new(
        File::options()
            .create(true)
            .append(true)
            .open(env::var("DZH_TRACE").expect("DZH_TRACE"))?,
    )));
    let work: Pending = Default::default();
    let workflow_blocked = Arc::new(AtomicBool::new(false));
    let executor_blocked = workflow_blocked.clone();
    let executor_work = work.clone();
    let executor_trace = trace.clone();
    let executor_binary = binary.clone();
    let drf = DRFAdmissionController::new(
        RESERVATION.cpu_milli * slots,
        RESERVATION.memory_bytes * slots,
        slots,
        2.0,
        1000,
        1_000_000,
    );
    let engine =
        NativeSchedulerEngine::with_async_executor(SchedulerPolicy::default(), drf, move |info| {
            let task = executor_work.lock().get(&info.id).cloned();
            let logger = executor_trace.clone();
            let docker = executor_binary.clone();
            let blocked = executor_blocked.clone();
            async move {
                let Some((req, submitted)) = task else {
                    return SyscallOutcome::error(500, "action missing");
                };
                match tokio::task::spawn_blocking(move || {
                    if let Some(segment) = &req.managed {
                        segment.execute(|| execute(info.id, &req, submitted, &docker, &logger))
                    } else if blocked.load(Ordering::Acquire) {
                        Err(io::Error::other(
                            "resolve all stale workflow leases before starting tools",
                        ))
                    } else {
                        execute(info.id, &req, submitted, &docker, &logger)
                    }
                })
                .await
                {
                    Ok(Ok(result)) => SyscallOutcome::ok(result),
                    Ok(Err(e)) => SyscallOutcome::error(500, e.to_string()),
                    Err(e) => SyscallOutcome::error(500, e.to_string()),
                }
            }
        })
        .with_admission_timeout(Duration::from_secs(300));
    let listener = UnixListener::bind(Path::new(&socket))?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    engine.start();
    trace.write(json!({}),"engine_start",json!({"pid":std::process::id(),"slots":slots,"engine":"aios_scheduler::NativeSchedulerEngine"}));
    let lane = ToolLane {
        engine,
        tasks: work,
        trace,
        workflow_blocked,
    };
    let coordinator = env::var_os("DZH_WORKFLOW_STATE")
        .map(|path| Coordinator::start(path, binary, lane.clone(), slots))
        .transpose()?;
    for connection in listener.incoming() {
        let stream = connection?;
        let (lane, coordinator) = (lane.clone(), coordinator.clone());
        thread::spawn(move || {
            if let Err(error) = handle(stream, &lane, coordinator.as_ref()) {
                eprintln!("tool client: {error}");
            }
        });
    }
    Ok(())
}
