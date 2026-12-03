use super::*;
use crate::callbacks::{Callbacks, LegacyOptions, Reply, policy_name};
use rust_runtime::{
    AdmissionTimeout, DispatchPool, TaskError, Workflow, execute_shared_with_options,
};
use serde::Deserialize;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use tokio::sync::mpsc;

pub(super) struct SdkWorkflows {
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    queues: Mutex<HashMap<String, Queue>>,
    pub(super) pool: Arc<DispatchPool>,
    capacity: Arc<Semaphore>,
}

impl Default for SdkWorkflows {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
            queues: Mutex::default(),
            pool: Arc::default(),
            capacity: Arc::new(Semaphore::new(128)),
        }
    }
}

struct Session {
    callbacks: Callbacks,
    cancelled: AtomicBool,
}

struct Queue {
    slots: usize,
    aging_ms: u64,
    policy: Policy,
    dispatch: Arc<SharedDispatch>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Submission {
    workflow: Workflow,
    config: Config,
    checkpoint: Option<PathBuf>,
    resume: bool,
    python_plan_signature: Option<String>,
    queue: Option<QueueSpec>,
    options: LegacyOptions,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueSpec {
    id: String,
    slots: usize,
    aging_ms: u64,
}

impl SdkWorkflows {
    fn dispatch(
        &self,
        submission: &Submission,
    ) -> std::result::Result<Arc<SharedDispatch>, ApiError> {
        let Some(spec) = &submission.queue else {
            if submission.options.shared_policy.is_some() {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "missing shared dispatch queue",
                ));
            }
            return Ok(Arc::new(
                SharedDispatch::new(submission.config.clone()).with_pool(self.pool.clone()),
            ));
        };
        let policy = submission
            .options
            .shared_policy
            .ok_or_else(|| error(StatusCode::BAD_REQUEST, "missing shared dispatch policy"))?;
        if spec.id.len() != 32
            || !spec.id.bytes().all(|byte| byte.is_ascii_hexdigit())
            || !(1..=32).contains(&spec.slots)
            || spec.aging_ms == 0
        {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "invalid shared dispatch queue",
            ));
        }
        let mut queues = ipc_lock(&self.queues)?;
        let queue = queues.entry(spec.id.clone()).or_insert_with(|| Queue {
            slots: spec.slots,
            aging_ms: spec.aging_ms,
            policy,
            dispatch: Arc::new(
                SharedDispatch::new(Config {
                    slots: spec.slots,
                    aging_ms: spec.aging_ms,
                    policy,
                    ..Config::default()
                })
                .with_pool(self.pool.clone()),
            ),
        });
        if queue.slots != spec.slots
            || queue.aging_ms != spec.aging_ms
            || policy_name(queue.policy) != policy_name(policy)
        {
            return Err(error(
                StatusCode::CONFLICT,
                "shared dispatch queue settings changed",
            ));
        }
        Ok(queue.dispatch.clone())
    }
}

struct Frames {
    frames: mpsc::Receiver<Option<Bytes>>,
    session: Arc<Session>,
}

impl tokio_stream::Stream for Frames {
    type Item = std::result::Result<Bytes, std::convert::Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.frames
            .poll_recv(cx)
            .map(|message| message.flatten().map(Ok))
    }
}

impl Drop for Frames {
    fn drop(&mut self) {
        self.session.cancelled.store(true, Ordering::Release);
        self.session.callbacks.close();
    }
}

fn frame(data: &Value) -> Bytes {
    let mut bytes = serde_json::to_vec(data).expect("JSON workflow event");
    bytes.push(b'\n');
    Bytes::from(bytes)
}

pub(super) async fn start(
    State(runtime): State<Runtime>,
    headers: HeaderMap,
    Json(submission): Json<Submission>,
) -> std::result::Result<Response, ApiError> {
    require_sdk(&runtime, &headers)?;
    if submission.options.settings().is_err() {
        return Err(error(StatusCode::BAD_REQUEST, "invalid workflow options"));
    }
    let id = &submission.workflow.id;
    if id.len() > 96
        || !id
            .bytes()
            .next()
            .is_some_and(|value| value.is_ascii_alphanumeric())
        || !id
            .bytes()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, b'-' | b'_'))
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid workflow identifier",
        ));
    }
    if !(1..=32).contains(&submission.config.slots)
        || !(1..=32).contains(&submission.config.per_workflow)
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid workflow concurrency",
        ));
    }
    let dispatch = runtime.sdk_workflows.dispatch(&submission)?;
    let permit = runtime
        .sdk_workflows
        .capacity
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            error(
                StatusCode::TOO_MANY_REQUESTS,
                "workflow submission queue is full",
            )
        })?;
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "workflow session unavailable",
        )
    })?;
    use base64::Engine;
    let session_id = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random);
    let (sender, receiver) = mpsc::channel(32);
    let callback_frames = sender.clone();
    let session = Arc::new(Session {
        callbacks: Callbacks::new(move |event| {
            callback_frames
                .blocking_send(Some(frame(event)))
                .map_err(|_| "workflow client disconnected".into())
        }),
        cancelled: AtomicBool::new(false),
    });
    sender
        .try_send(Some(frame(&json!({"kind":"session","id":session_id}))))
        .expect("new workflow stream");
    ipc_lock(&runtime.sdk_workflows.sessions)?.insert(session_id.clone(), session.clone());
    let frames = Frames {
        frames: receiver,
        session: session.clone(),
    };
    tokio::spawn(async move {
        let execution_runtime = runtime.clone();
        let worker = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            match run(&execution_runtime, submission, &dispatch, &session) {
                Ok(result) => result,
                Err(cause) if cause.is::<AdmissionTimeout>() => {
                    json!({"kind":"admission_timeout","error":cause.to_string()})
                }
                Err(cause) => json!({"kind":"error","error":cause.to_string()}),
            }
        })
        .await;
        runtime
            .sdk_workflows
            .sessions
            .lock()
            .expect("workflow sessions")
            .remove(&session_id);
        let result =
            worker.unwrap_or_else(|_| json!({"kind":"error","error":"workflow service failed"}));
        let _ = sender.send(Some(frame(&result))).await;
        let _ = sender.send(None).await;
    });
    Ok(Response::builder()
        .header("Content-Type", "application/x-ndjson")
        .body(Body::from_stream(frames))
        .expect("workflow stream response"))
}

fn run(
    runtime: &Runtime,
    submission: Submission,
    dispatch: &Arc<SharedDispatch>,
    session: &Session,
) -> Result<Value> {
    let Submission {
        workflow,
        config,
        checkpoint,
        resume,
        python_plan_signature,
        queue: _,
        options,
    } = submission;
    let policy = options.shared_policy.map_or_else(
        || format!("local:{}", policy_name(config.policy)),
        |policy| format!("shared:{}", policy_name(policy)),
    );
    let default_holder = format!(
        "sdk:{}",
        serde_json::to_string(&("workflow", &workflow.id))?
    );
    let mut settings = options.settings()?;
    settings.context_holder = settings.context_holder.or(Some(&default_holder));
    settings.sdk_policy = Some(&policy);
    settings.cancelled = Some(&session.cancelled);
    let store = checkpoint
        .as_ref()
        .map(Store::open)
        .transpose()?
        .map(Mutex::new);
    let separate_contexts = checkpoint
        .as_ref()
        .filter(|path| runtime.store_dir.is_none() || path.join("contexts.sqlite3").is_file())
        .map(ContextStore::open)
        .transpose()?
        .map(Mutex::new);
    let contexts = separate_contexts
        .as_ref()
        .unwrap_or(&runtime.workflow_contexts);
    if let Some(signature) = python_plan_signature {
        let (Some(source), Some(store), true) = (&runtime.store_dir, &store, resume) else {
            return Err("Python snapshot adoption requires imported state and resume".into());
        };
        let result = (|| -> Result<()> {
            let snapshot = crate::python_import::read_snapshot(source, &workflow.id)?;
            if snapshot["plan_signature"] != signature {
                return Err("Python task plan changed or its signature cannot be verified".into());
            }
            let contents = contexts
                .lock()
                .map_err(|_| "workflow context store unavailable")?;
            store
                .lock()
                .map_err(|_| "checkpoint store unavailable")?
                .adopt_python_snapshot_with_contexts(
                    &workflow,
                    &snapshot,
                    &contents,
                    Some(&policy),
                )?;
            Ok(())
        })();
        if let Err(cause) = result {
            return Ok(json!({"kind":"needs_reconciliation","error":cause.to_string()}));
        }
    }
    let handle = tokio::runtime::Handle::current();
    let report = execute_shared_with_options(
        vec![workflow],
        &config,
        SharedExecution {
            dispatch,
            store: store.as_ref(),
            contexts,
            resume,
            observe: None,
        },
        &runtime.agents,
        settings,
        |task| {
            if let Operation::Callback { handler } = task.node.operation.base() {
                return session.callbacks.invoke(handler, task);
            }
            (|| {
                if let Some(mut query) = KernelServices::node_query(task.node, task.dependencies)? {
                    if isolated_tool_query(&query) {
                        query.query_data["resources"] = json!(task.node.resources);
                    }
                    let reply = run_internal_query(runtime, &handle, query, &mut |_| {}, true)?;
                    if let Some(cause) = reply["response"]["error"].as_str() {
                        return Err(cause.to_owned());
                    }
                    return Ok(reply["response"]["response_message"].clone());
                }
                task.node.operation.run(task.dependencies)
            })()
            .map_err(TaskError::Failed)
        },
    )?;
    Ok(json!({"kind":"result","result":report}))
}

pub(super) async fn reply(
    State(runtime): State<Runtime>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(reply): Json<Reply>,
) -> std::result::Result<Json<Value>, ApiError> {
    require_sdk(&runtime, &headers)?;
    let session = ipc_lock(&runtime.sdk_workflows.sessions)?
        .get(&id)
        .cloned()
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "workflow session is closed"))?;
    if !session.callbacks.reply(reply) {
        return Err(error(
            StatusCode::CONFLICT,
            "workflow callback is no longer waiting",
        ));
    }
    Ok(Json(Value::Null))
}

pub(super) async fn queue(
    State(runtime): State<Runtime>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Json<Value>, ApiError> {
    require_sdk(&runtime, &headers)?;
    let queues = ipc_lock(&runtime.sdk_workflows.queues)?;
    Ok(Json(queues.get(&id).map_or_else(
        || json!({"active":0,"waiting":0,"peak_active":0}),
        |queue| queue.dispatch.snapshot(),
    )))
}

pub(super) async fn cancel(
    State(runtime): State<Runtime>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Json<Value>, ApiError> {
    require_sdk(&runtime, &headers)?;
    if let Some(session) = ipc_lock(&runtime.sdk_workflows.sessions)?.get(&id).cloned() {
        session.cancelled.store(true, Ordering::Release);
        session.callbacks.close();
    }
    Ok(Json(Value::Null))
}
