use rust_runtime::{
    ContextStats, Policy, Result, TaskAttempt, TaskError, WorkflowContexts, WorkflowOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::io::{BufRead, Read, Write};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

const FRAME_BYTES: u64 = 24 * 1024 * 1024;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct LegacyOptions {
    pub shared_policy: Option<Policy>,
    pub deadline_at: Option<f64>,
    pub admission_timeout: Option<f64>,
    pub context_holder: Option<String>,
}

pub(crate) fn policy_name(policy: Policy) -> &'static str {
    match policy {
        Policy::Fifo => "fifo",
        Policy::Drf => "drf",
        Policy::CriticalPath => "critical_path",
    }
}

impl LegacyOptions {
    pub fn settings(&self) -> Result<WorkflowOptions<'_>> {
        if self
            .context_holder
            .as_ref()
            .is_some_and(|holder| holder.len() > 256)
        {
            return Err("invalid context holder".into());
        }
        let admission_timeout = self
            .admission_timeout
            .map(|seconds| -> Result<Duration> {
                if seconds > 0.0 && seconds <= 300.0 {
                    Ok(Duration::try_from_secs_f64(seconds)?)
                } else {
                    Err("admission_timeout must be between 0 and 300".into())
                }
            })
            .transpose()?;
        let deadline = self
            .deadline_at
            .map(|deadline| {
                if self.shared_policy.is_none() || !deadline.is_finite() {
                    return Err("a finite monotonic deadline requires shared dispatch".into());
                }
                monotonic_deadline(deadline)
            })
            .transpose()?;
        Ok(WorkflowOptions {
            admission_timeout,
            deadline,
            context_holder: self
                .context_holder
                .as_deref()
                .filter(|holder| !holder.is_empty()),
            ..Default::default()
        })
    }
}

fn monotonic_deadline(deadline: f64) -> Result<Instant> {
    #[cfg(unix)]
    {
        let instant = Instant::now();
        let mut clock = std::mem::MaybeUninit::<libc::timespec>::uninit();
        if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, clock.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let clock = unsafe { clock.assume_init() };
        let remaining = deadline - (clock.tv_sec as f64 + clock.tv_nsec as f64 / 1e9);
        let distance = Duration::try_from_secs_f64(remaining.abs())?;
        let deadline = if remaining >= 0.0 {
            instant.checked_add(distance)
        } else {
            instant.checked_sub(distance)
        };
        deadline.ok_or_else(|| "monotonic deadline is outside the supported range".into())
    }
    #[cfg(not(unix))]
    {
        let _ = deadline;
        Err("monotonic deadlines require a POSIX clock".into())
    }
}

pub struct KernelContexts {
    pub client: reqwest::blocking::Client,
    pub endpoint: String,
    pub token: String,
}

impl KernelContexts {
    fn request<T: serde::de::DeserializeOwned>(&self, request: Value) -> Result<T> {
        let response = self
            .client
            .post(&self.endpoint)
            .header("X-AgentRT-SDK-Token", &self.token)
            .json(&request)
            .send()?;
        if response.status().is_success() {
            return Ok(response.json()?);
        }
        let detail: Value = response.json()?;
        Err(detail["error"]
            .as_str()
            .unwrap_or("context request failed")
            .to_owned()
            .into())
    }
}

impl WorkflowContexts for KernelContexts {
    fn publish(
        &mut self,
        owner: &str,
        holder: &str,
        value: &Value,
        readers: &BTreeSet<String>,
    ) -> Result<String> {
        let holder = format!("sdk:{holder}");
        self.request(json!({"operation":"put","agent":owner,"holder":holder,"value":value,"readers":readers}))
    }

    fn allows(&self, id: &str, reader: &str) -> Result<bool> {
        self.request(json!({"operation":"can-read","ctx_id":id,"agent":reader}))
    }

    fn grant(&mut self, id: &str, sender: &str, recipient: &str, retain: bool) -> Result<()> {
        self.request(json!({"operation":"grant","ids":[id],"agent":sender,"recipient":recipient,"retain":retain}))
    }

    fn view(&self, id: &str, reader: &str, budget: usize) -> Result<Value> {
        self.request(json!({"operation":"budget-view","ctx_id":id,"agent":reader,"budget":budget}))
    }

    fn statistics(&self) -> Result<ContextStats> {
        self.request(json!({"operation":"stats"}))
    }
}

type Output = std::result::Result<Value, TaskError>;

#[derive(Default)]
struct Pending {
    closed: bool,
    next_id: u64,
    calls: HashMap<u64, mpsc::Sender<Output>>,
}

#[derive(Deserialize)]
pub(crate) struct Reply {
    id: u64,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Outcome {
    Succeeded { result: Value },
    Failed { error: String },
    Interrupted { receipt: Value },
    NeedsReconciliation { error: String },
}

type Emit = dyn Fn(&Value) -> Result<()> + Send + Sync;

pub struct Callbacks {
    pending: Mutex<Pending>,
    emit: Box<Emit>,
}

impl Callbacks {
    pub fn new(emit: impl Fn(&Value) -> Result<()> + Send + Sync + 'static) -> Self {
        Self {
            pending: Mutex::default(),
            emit: Box::new(emit),
        }
    }

    pub fn start() -> Result<Arc<Self>> {
        let calls = Arc::new(Self::new(write_frame));
        let replies = calls.clone();
        std::thread::Builder::new()
            .name("python-callback-replies".into())
            .spawn(move || {
                let mut input = std::io::stdin().lock();
                while let Ok(Some(reply)) = read_reply(&mut input) {
                    replies.reply(reply);
                }
                replies.close();
            })?;
        Ok(calls)
    }

    pub fn reply(&self, reply: Reply) -> bool {
        let output = match reply.outcome {
            Outcome::Succeeded { result } => Ok(result),
            Outcome::Failed { error } => Err(TaskError::Failed(error)),
            Outcome::Interrupted { receipt } => Err(TaskError::Interrupted(receipt)),
            Outcome::NeedsReconciliation { error } => Err(TaskError::NeedsReconciliation(error)),
        };
        self.pending
            .lock()
            .expect("callback registry")
            .calls
            .remove(&reply.id)
            .is_some_and(|sender| sender.send(output).is_ok())
    }

    pub fn close(&self) {
        let mut pending = self.pending.lock().expect("callback registry");
        pending.closed = true;
        pending.calls.clear();
    }

    pub fn invoke(&self, handler: &str, task: TaskAttempt<'_>) -> Output {
        let (sender, receiver) = mpsc::channel();
        let id = {
            let mut pending = self.pending.lock().expect("callback registry");
            if pending.closed {
                return Err(disconnected());
            }
            pending.next_id += 1;
            let id = pending.next_id;
            pending.calls.insert(id, sender);
            id
        };
        if (self.emit)(
            &json!({"kind":"callback","id":id,"handler":handler,"workflow_id":task.workflow_id,
            "task":task.node,"upstream":task.dependencies,"attempt":task.attempt}),
        )
        .is_err()
        {
            self.pending
                .lock()
                .expect("callback registry")
                .calls
                .remove(&id);
            return Err(disconnected());
        }
        receiver.recv().map_err(|_| disconnected())?
    }
}

fn disconnected() -> TaskError {
    TaskError::NeedsReconciliation(
        "Python callback connection closed before a result was confirmed".into(),
    )
}

fn read_reply(input: &mut impl BufRead) -> Result<Option<Reply>> {
    let mut bytes = Vec::new();
    if input.take(FRAME_BYTES + 1).read_until(b'\n', &mut bytes)? == 0 {
        return Ok(None);
    }
    if bytes.len() as u64 > FRAME_BYTES || bytes.last() != Some(&b'\n') {
        return Err("invalid Python callback frame".into());
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}

pub fn write_frame(value: &Value) -> Result<()> {
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, value)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}
