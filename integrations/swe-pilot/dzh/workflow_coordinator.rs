use crate::segment_policy::{select, Candidate, Policy};
use crate::segment_store::{Lease, SegmentStore};
use crate::{Request, ToolLane};
use parking_lot::{Condvar, Mutex};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    env,
    ffi::OsString,
    io::{self, Write},
    process::{Command, Stdio},
    sync::{atomic::Ordering, Arc},
    thread,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Operation {
    Register {
        workflow_id: String,
        input_sha256: String,
        container: String,
        segments: Vec<SegmentSpec>,
        deadline_ms: Option<u64>,
        #[serde(default)]
        restore_cost_ms: u64,
    },
    Start {
        workflow_id: String,
    },
    Status {
        workflow_id: String,
        #[serde(default)]
        brief: bool,
    },
    Reclaim {
        workflow_id: String,
        container: String,
        generation: u64,
    },
    Publish {
        workflow_id: String,
        input_sha256: String,
    },
}

#[derive(Deserialize)]
struct SegmentSpec {
    args: Vec<String>,
    estimate_ms: u64,
}

struct Segment {
    args: Vec<String>,
    estimate_ms: u64,
    binding: String,
    command_sha256: String,
    argv_sha256: String,
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Idle,
    Ready,
    Running,
    Failed,
    Complete,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Failed => "failed",
            Self::Complete => "complete",
        }
    }
}

struct Plan {
    container: String,
    segments: Vec<Segment>,
    deadline_ms: Option<u64>,
    restore_cost_ms: u64,
    workflow_order: u64,
    ready_order: u64,
    ready_since: u64,
    next: usize,
    phase: Phase,
    error: Option<String>,
}

struct Inner {
    store: SegmentStore,
    plans: HashMap<String, Plan>,
    blocked: HashSet<String>,
    unavailable: bool,
    order: u64,
}

impl Inner {
    fn order(&mut self) -> u64 {
        self.order += 1;
        self.order
    }

    fn status(&self, workflow: &str, brief: bool) -> io::Result<Value> {
        let mut state = self.store.status(workflow)?;
        let count = state.receipts.len();
        let phase = self.plans.get(workflow).map_or_else(
            || {
                if state.active.is_some() {
                    "stale"
                } else if count == state.command_sha256s.len() {
                    "complete"
                } else {
                    "idle"
                }
            },
            |plan| {
                if state.active.is_some() && plan.phase != Phase::Running {
                    "stale"
                } else {
                    plan.phase.name()
                }
            },
        );
        let error = self
            .plans
            .get(workflow)
            .and_then(|plan| plan.error.as_ref());
        if brief {
            for receipt in &mut state.receipts {
                receipt
                    .result
                    .as_object_mut()
                    .map(|result| result.remove("output"));
            }
        }
        Ok(json!({"state": state, "phase": phase, "error": error}))
    }
}

struct Shared {
    inner: Mutex<Inner>,
    ready: Condvar,
    lane: ToolLane,
    binary: String,
    policy: Policy,
    started: Instant,
    fault_pause: Option<String>,
}

#[derive(Clone)]
pub(crate) struct Coordinator(Arc<Shared>);

pub(crate) struct ManagedSegment {
    shared: Arc<Shared>,
    workflow: String,
    pub(crate) lease: Lease,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn conflict(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, message.into())
}

fn valid_container(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn digest(data: &[u8]) -> io::Result<String> {
    let mut hasher = Command::new("sha256sum")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let written = hasher
        .stdin
        .take()
        .expect("piped checksum stdin")
        .write_all(data);
    let output = hasher.wait_with_output()?;
    written?;
    if !output.status.success() {
        return Err(io::Error::other("sha256sum failed"));
    }
    let output = String::from_utf8_lossy(&output.stdout);
    output
        .split_whitespace()
        .next()
        .filter(|value| valid_container(value))
        .map(str::to_owned)
        .ok_or_else(|| io::Error::other("invalid sha256sum response"))
}

fn make_segment(spec: SegmentSpec, container: &str) -> io::Result<Segment> {
    if spec.estimate_ms == 0 {
        return Err(invalid("segment estimate must be positive"));
    }
    let probe = Request {
        run: "segment".into(),
        action: "0".repeat(32),
        argv_sha256: String::new(),
        command_sha256: String::new(),
        args: spec.args,
        client_pid: 0,
        managed: None,
    };
    let index = probe.container_index()?;
    if probe.args[index] != container || probe.args.len() < index + 3 {
        return Err(invalid(
            "segment args do not identify the plan's exact container and command",
        ));
    }
    let mut binding_args = probe.args.clone();
    binding_args.remove(index);
    let binding = digest(&serde_json::to_vec(&binding_args)?)?;
    let command_sha256 = digest(
        probe
            .args
            .last()
            .expect("container and command checked")
            .as_bytes(),
    )?;
    let argv_sha256 = digest(&serde_json::to_vec(&probe.args)?)?;
    Ok(Segment {
        args: probe.args,
        estimate_ms: spec.estimate_ms,
        binding,
        command_sha256,
        argv_sha256,
    })
}

impl Shared {
    fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn event(&self, workflow: &str, kind: &str, detail: Value) {
        self.lane.trace.write(
            json!({"workflow":workflow,"broker_elapsed_ms":self.elapsed_ms()}),
            kind,
            detail,
        );
    }

    fn sync_blocked(&self, inner: &Inner) {
        self.lane.workflow_blocked.store(
            inner.unavailable || !inner.blocked.is_empty(),
            Ordering::Release,
        );
    }

    fn docker(&self, args: &[&str]) -> io::Result<Vec<u8>> {
        let output = Command::new("timeout")
            .args(["-k", "2s", "15s", &self.binary])
            .args(args)
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "Docker {} failed: {}",
                args[0],
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        Ok(output.stdout)
    }

    fn clean_container(&self, container: &str) -> io::Result<()> {
        let inspect = self.docker(&[
            "inspect",
            "--type",
            "container",
            "--format",
            "{{json .}}",
            container,
        ])?;
        let inspect: Value = serde_json::from_slice(&inspect)?;
        let host = &inspect["HostConfig"];
        let empty_list =
            |value: &Value| value.is_null() || value.as_array().is_some_and(Vec::is_empty);
        if inspect["Id"].as_str() != Some(container)
            || inspect["State"]["Running"].as_bool() != Some(true)
            || host["NetworkMode"].as_str() != Some("none")
            || host["Privileged"].as_bool() != Some(false)
            || !matches!(host["PidMode"].as_str(), Some("" | "private"))
            || !empty_list(&host["Binds"])
            || !empty_list(&inspect["Mounts"])
        {
            return Err(invalid(
                "managed segments require a running isolated container without mounts",
            ));
        }
        let processes = self.docker(&["top", container, "-eo", "pid,args"])?;
        if String::from_utf8_lossy(&processes)
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count()
            != 2
        {
            return Err(conflict(
                "managed container does not have a clean process boundary",
            ));
        }
        Ok(())
    }

    fn container_absent(&self, container: &str) -> io::Result<()> {
        let remaining = self.docker(&[
            "ps",
            "-aq",
            "--no-trunc",
            "--filter",
            &format!("id={container}"),
        ])?;
        if !String::from_utf8_lossy(&remaining).trim().is_empty() {
            return Err(conflict(
                "remove the old leased container before reclaiming",
            ));
        }
        Ok(())
    }

    fn pause_at(&self, workflow: &str, segment: usize, phase: &str) {
        if self.fault_pause.as_deref() == Some(&format!("{workflow}:{segment}:{phase}")) {
            self.event(
                workflow,
                "workflow_test_pause",
                json!({"segment":segment,"phase":phase}),
            );
            loop {
                thread::park();
            }
        }
    }
}

impl ManagedSegment {
    pub(crate) fn execute(&self, execute: impl FnOnce() -> io::Result<Value>) -> io::Result<Value> {
        let result = self.execute_and_checkpoint(execute);
        if result.is_err() {
            let mut inner = self.shared.inner.lock();
            inner.blocked.insert(self.workflow.clone());
            self.shared.sync_blocked(&inner);
        }
        result
    }

    fn execute_and_checkpoint(
        &self,
        execute: impl FnOnce() -> io::Result<Value>,
    ) -> io::Result<Value> {
        let container = &self.lease.container;
        self.shared.clean_container(container)?;
        let started = Instant::now();
        let mut result = execute()?;
        let cleanup_started = Instant::now();
        self.shared.clean_container(container)?;
        self.shared.event(&self.workflow, "workflow_boundary",
            json!({"segment":self.lease.segment,"generation":self.lease.generation,"container":container,
                "cleanup_ms":cleanup_started.elapsed().as_secs_f64()*1000.0}));
        result["elapsed_ms"] = json!(started.elapsed().as_secs_f64() * 1000.0);
        result["finished_unix_ms"] = json!(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64);
        if result["code"].as_i64() == Some(0) {
            self.shared
                .pause_at(&self.workflow, self.lease.segment, "before_commit");
            let commit_started = Instant::now();
            let receipt = self.shared.inner.lock().store.commit(
                &self.workflow,
                self.lease.generation,
                result.clone(),
            )?;
            self.shared.event(&self.workflow, "workflow_committed",
                json!({"segment":receipt.segment,"generation":receipt.generation,
                    "elapsed_ms":receipt.result["elapsed_ms"],"finished_unix_ms":receipt.result["finished_unix_ms"],
                    "commit_ms":commit_started.elapsed().as_secs_f64()*1000.0}));
            self.shared
                .pause_at(&self.workflow, self.lease.segment, "after_commit");
        } else {
            self.shared.inner.lock().store.reclaim(
                &self.workflow,
                self.lease.generation,
                container,
            )?;
        }
        Ok(result)
    }
}

impl Coordinator {
    pub(crate) fn start(
        path: OsString,
        binary: String,
        lane: ToolLane,
        slots: u64,
    ) -> io::Result<Self> {
        let policy = env::var("DZH_WORKFLOW_POLICY").unwrap_or_else(|_| "dzh".into());
        let policy =
            Policy::parse(&policy).ok_or_else(|| invalid("invalid DZH_WORKFLOW_POLICY"))?;
        let store = SegmentStore::open(path)?;
        let blocked = store.active_workflows().into_iter().collect();
        let shared = Arc::new(Shared {
            inner: Mutex::new(Inner {
                store,
                plans: HashMap::new(),
                blocked,
                unavailable: false,
                order: 0,
            }),
            ready: Condvar::new(),
            lane,
            binary,
            policy,
            started: Instant::now(),
            fault_pause: env::var("DZH_WORKFLOW_TEST_PAUSE").ok(),
        });
        shared.sync_blocked(&shared.inner.lock());
        for index in 0..slots {
            let shared = Arc::clone(&shared);
            thread::Builder::new()
                .name(format!("workflow-{index}"))
                .spawn(move || run_lane(shared, index))?;
        }
        Ok(Self(shared))
    }

    pub(crate) fn request(&self, request: Value) -> io::Result<Value> {
        let shared = &self.0;
        match serde_json::from_value(request)? {
            Operation::Register {
                workflow_id,
                input_sha256,
                container,
                segments,
                deadline_ms,
                restore_cost_ms,
            } => {
                if !valid_container(&container) || segments.is_empty() || segments.len() > 256 {
                    return Err(invalid(
                        "use a full isolated container ID and 1 to 256 segments",
                    ));
                }
                let segments = segments
                    .into_iter()
                    .map(|spec| make_segment(spec, &container))
                    .collect::<io::Result<Vec<_>>>()?;
                let mut inner = shared.inner.lock();
                if inner
                    .plans
                    .get(&workflow_id)
                    .is_some_and(|plan| matches!(plan.phase, Phase::Ready | Phase::Running))
                {
                    return Err(conflict("workflow is already queued or running"));
                }
                if inner.store.active_container_owned(&container)
                    || inner
                        .plans
                        .iter()
                        .any(|(other, plan)| workflow_id != *other && plan.container == container)
                {
                    return Err(conflict("container already belongs to a managed workflow"));
                }
                let bindings = segments
                    .iter()
                    .map(|segment| segment.binding.clone())
                    .collect::<Vec<_>>();
                let state = inner
                    .store
                    .register(&workflow_id, &input_sha256, &bindings)?;
                if state.active.is_some() {
                    return Err(conflict("reclaim the existing workflow lease before registering a replacement container"));
                }
                let now = shared.elapsed_ms();
                let deadline_ms = deadline_ms.map(|deadline| now.saturating_add(deadline));
                let next = state.receipts.len();
                let phase = if next == segments.len() {
                    Phase::Complete
                } else {
                    Phase::Idle
                };
                inner.plans.insert(
                    workflow_id.clone(),
                    Plan {
                        container,
                        segments,
                        deadline_ms,
                        restore_cost_ms,
                        next,
                        phase,
                        workflow_order: 0,
                        ready_order: 0,
                        ready_since: now,
                        error: None,
                    },
                );
                shared.event(
                    &workflow_id,
                    "workflow_registered",
                    json!({"next_segment":next,"deadline_ms":deadline_ms}),
                );
                inner.status(&workflow_id, false)
            }
            Operation::Start { workflow_id } => {
                let mut inner = shared.inner.lock();
                if inner.unavailable || !inner.blocked.is_empty() {
                    return Err(conflict(
                        "resolve all stale workflow leases before starting tools",
                    ));
                }
                let order = inner.order();
                let plan = inner
                    .plans
                    .get_mut(&workflow_id)
                    .ok_or_else(|| conflict("register this workflow before starting"))?;
                if plan.phase == Phase::Idle {
                    let now = shared.elapsed_ms();
                    plan.workflow_order = order;
                    plan.ready_order = order;
                    plan.ready_since = now;
                    plan.phase = Phase::Ready;
                    shared.event(
                        &workflow_id,
                        "workflow_ready",
                        json!({"segment":plan.next,"ready_order":order}),
                    );
                    shared.ready.notify_one();
                }
                inner.status(&workflow_id, false)
            }
            Operation::Status { workflow_id, brief } => {
                shared.inner.lock().status(&workflow_id, brief)
            }
            Operation::Reclaim {
                workflow_id,
                container,
                generation,
            } => {
                if !valid_container(&container) {
                    return Err(invalid("reclaim requires the full old container ID"));
                }
                let mut inner = shared.inner.lock();
                let state = inner.store.status(&workflow_id)?;
                let lease = state
                    .active
                    .ok_or_else(|| conflict("workflow has no active lease"))?;
                if lease.generation != generation || lease.container != container {
                    return Err(conflict("the requested lease no longer matches"));
                }
                if inner
                    .plans
                    .get(&workflow_id)
                    .is_some_and(|plan| plan.phase == Phase::Running)
                {
                    return Err(conflict("the prior worker is still running"));
                }
                shared.container_absent(&container)?;
                inner.store.reclaim(&workflow_id, generation, &container)?;
                inner.plans.remove(&workflow_id);
                inner.blocked.remove(&workflow_id);
                shared.sync_blocked(&inner);
                shared.ready.notify_all();
                shared.event(
                    &workflow_id,
                    "workflow_reclaimed",
                    json!({"segment":lease.segment,"generation":generation,"container":container}),
                );
                inner.status(&workflow_id, false)
            }
            Operation::Publish {
                workflow_id,
                input_sha256,
            } => {
                let mut inner = shared.inner.lock();
                let before = inner.store.status(&workflow_id)?;
                let report = inner.store.publish(&workflow_id, &input_sha256)?;
                if before.publication.is_none() {
                    shared.event(
                        &workflow_id,
                        "workflow_published",
                        json!({"publication":report.publication}),
                    );
                }
                Ok(serde_json::to_value(report)?)
            }
        }
    }
}

fn candidates(inner: &Inner, continuation: &Option<String>) -> (Vec<String>, Vec<Candidate>) {
    let mut names = Vec::new();
    let mut choices = Vec::new();
    for (name, plan) in &inner.plans {
        if plan.phase != Phase::Ready {
            continue;
        }
        let remaining = &plan.segments[plan.next..];
        names.push(name.clone());
        choices.push(Candidate {
            workflow_order: plan.workflow_order,
            ready_order: plan.ready_order,
            ready_since_ms: plan.ready_since,
            deadline_ms: plan.deadline_ms,
            remaining_path_ms: remaining.iter().fold(0u64, |total, segment| {
                total.saturating_add(segment.estimate_ms)
            }),
            restore_cost_ms: plan.restore_cost_ms,
            continuation: continuation.as_ref() == Some(name),
            next_segment_ms: remaining[0].estimate_ms,
        });
    }
    (names, choices)
}

fn dispatch(shared: &Arc<Shared>, lane: u64, continuation: &Option<String>) -> Arc<Request> {
    let mut inner = shared.inner.lock();
    loop {
        if inner.unavailable || !inner.blocked.is_empty() {
            shared.ready.wait(&mut inner);
            continue;
        }
        let (names, choices) = candidates(&inner, continuation);
        let Some(decision) = select(shared.policy, shared.elapsed_ms(), &choices) else {
            shared.ready.wait(&mut inner);
            continue;
        };
        let workflow = &names[decision.index];
        let plan = &inner.plans[workflow];
        let segment_index = plan.next;
        let segment = &plan.segments[segment_index];
        let container = plan.container.clone();
        let binding = segment.binding.clone();
        let ready: Vec<_> = names.iter().zip(&choices).map(|(name, candidate)| json!({
            "workflow":name,"segment":inner.plans[name].next,"ready_order":candidate.ready_order,
            "deadline_ms":candidate.deadline_ms,"remaining_path_ms":candidate.remaining_path_ms,
            "next_segment_ms":candidate.next_segment_ms,"continuation":candidate.continuation,
        })).collect();
        let slack_ms = decision
            .slack_ms
            .map(|slack| slack.clamp(i64::MIN as i128, i64::MAX as i128) as i64);
        shared.event(
            workflow,
            "workflow_choice",
            json!({"lane":lane,"segment":segment_index,
            "policy":format!("{:?}", shared.policy),"reason":decision.reason,"slack_ms":slack_ms,
            "ready":ready}),
        );
        let request_order = inner.order();
        let claim_started = Instant::now();
        let lease = inner
            .store
            .claim(workflow, segment_index, &container, &binding);
        let lease = match lease {
            Ok(lease) => lease,
            Err(error) => {
                if inner.store.status(workflow).is_err() {
                    inner.unavailable = true;
                    shared.sync_blocked(&inner);
                }
                let plan = inner.plans.get_mut(workflow).expect("selected plan");
                plan.error = Some(error.to_string());
                plan.phase = Phase::Failed;
                shared.event(
                    workflow,
                    "workflow_failed",
                    json!({"segment":segment_index,"error":plan.error}),
                );
                continue;
            }
        };
        let plan = inner.plans.get_mut(workflow).expect("selected plan");
        plan.phase = Phase::Running;
        let segment = &plan.segments[segment_index];
        shared.event(
            workflow,
            "workflow_lease",
            json!({"lane":lane,"segment":lease.segment,
            "generation":lease.generation,"container":container,"claim_ms":claim_started.elapsed().as_secs_f64()*1000.0}),
        );
        return Arc::new(Request {
            run: workflow.clone(),
            action: format!("{:016x}{:016x}", std::process::id(), request_order),
            argv_sha256: segment.argv_sha256.clone(),
            command_sha256: segment.command_sha256.clone(),
            args: segment.args.clone(),
            client_pid: std::process::id(),
            managed: Some(ManagedSegment {
                shared: Arc::clone(shared),
                workflow: workflow.clone(),
                lease,
            }),
        });
    }
}

fn run_lane(shared: Arc<Shared>, lane: u64) {
    let mut continuation = None;
    loop {
        let request = dispatch(&shared, lane, &continuation);
        let workflow = &request.run;
        let segment = request
            .managed
            .as_ref()
            .expect("managed request")
            .lease
            .segment;
        let outcome = shared.lane.submit(Arc::clone(&request));
        let mut inner = shared.inner.lock();
        if outcome.status_code != 200 || outcome.payload["code"].as_i64() != Some(0) {
            match inner.store.status(workflow) {
                Ok(state) if state.active.is_some() => {
                    inner.blocked.insert(workflow.clone());
                }
                Err(_) => inner.unavailable = true,
                _ => (),
            }
            shared.sync_blocked(&inner);
        }
        let ready_order = inner.order();
        let plan = inner
            .plans
            .get_mut(workflow)
            .expect("running plan retained");
        if outcome.status_code == 200 && outcome.payload["code"].as_i64() == Some(0) {
            plan.next += 1;
            continuation = Some(workflow.clone());
            if plan.next == plan.segments.len() {
                plan.phase = Phase::Complete;
                shared.event(
                    workflow,
                    "workflow_completed",
                    json!({"lane":lane,"segments":plan.next}),
                );
            } else {
                plan.phase = Phase::Ready;
                plan.ready_order = ready_order;
                plan.ready_since = shared.elapsed_ms();
                shared.event(
                    workflow,
                    "workflow_ready",
                    json!({"lane":lane,"segment":plan.next,"ready_order":ready_order}),
                );
                shared.ready.notify_one();
            }
        } else {
            plan.phase = Phase::Failed;
            plan.error = Some(outcome.error.unwrap_or_else(|| {
                format!("segment exited with code {}", outcome.payload["code"])
            }));
            shared.event(
                workflow,
                "workflow_failed",
                json!({"lane":lane,"segment":segment,"error":plan.error}),
            );
            continuation = None;
        }
    }
}
