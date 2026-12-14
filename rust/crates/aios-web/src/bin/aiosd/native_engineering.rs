//! Native DAG for controlled engineering repair projects.
//!
//! Rust owns workflow admission, WAL, receipts, Harmony policy binding, and ZIP
//! publication. The isolated project worker retains the existing Python AST and
//! unittest judge across single-file and multi-file curated projects.

use super::RuntimePsi;
use aios_harmony::{ComposedHarnessPolicy, HarmonyHarnessManager, ParetoArchive};
use aios_ipc::{Envelope, Mailboxes};
use aios_proto::{Operation, PsiMetrics, PsiThresholds, ResourceLimits};
use aios_scheduler::drf::{DRFAdmissionController, RuntimeFeedbackObservation};
use aios_storage::context_store::PreparedContext;
use aios_storage::{context_store::ContextStore, job_store::JobStore, optimization_enabled};
use aios_web::{
    engineering::{
        build_delivery_zip_bytes_with_evidence, compute_tree_sha256, sanitize_context_for_model,
        verify_delivery_zip_bytes, DeliveryInput, SourceTree,
    },
    Reply,
};
use aios_worker::{process_service::WorkerTiming, ProcessService};
use aios_workflow::{
    checkpoint::measure_syncs,
    dag::{DagNodeSpec, TaskResourceSpec, TaskState},
    engine::{
        compute_plan_signature, NativeWorkflowEngine, SchedulingStrategy, TaskFuture,
        WorkflowContextHook, WorkflowRunOptions, WorkflowTaskExecutor,
    },
};
use parking_lot::{Condvar, Mutex, RwLock};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{broadcast, Notify};

#[path = "native_engineering/dispatch.rs"]
mod dispatch;

const ORDER_PROJECT: &str = "order_service";
const DEFAULT_WORKER_SECONDS: f64 = 15.0;
const ZIP_LIMIT: usize = 16 * 1024 * 1024;
const CONTEXT_GZIP_THRESHOLD: usize = 32 * 1024;
const MAX_ENGINEERING_CONTEXT_BYTES: usize = 1024 * 1024;
const PSI_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_CONCURRENT_JOBS: usize = 4;
const FIXTURE_CACHE_CAPACITY: usize = 32;
const MIN_DISPATCH_BUDGET: Duration = Duration::from_millis(20);
const FILE_NAMES: [&str; 3] = ["pricing.py", "refunds.py", "shipping.py"];
const ONLINE_OUTPUT_TOKENS: u64 = 4096;
const MAX_MODEL_CALLS_BUDGET: u64 = 2;
const MIN_OUTPUT_TOKENS_BUDGET: u64 = 256;
const MAX_OUTPUT_TOKENS_BUDGET: u64 = 8192;

const ONLINE_SYSTEM: &str = "修复受控 Python 订单服务。保持原函数签名和现有模块白名单，严禁修改测试。只输出 JSON 对象 {\"files\":{\"pricing.py\":\"完整源码\",\"shipping.py\":\"完整源码\",\"refunds.py\":\"完整源码\"}}，不要输出 Markdown 代码块或任何解释。";
const ONLINE_SINGLE_SYSTEM: &str = "你是严谨的 Python 工程修复代理。注意受控 AST 规则：严禁使用任何 import/from-import、类型注解、默认参数、for/while/try/with/lambda/class 或以下划线开头的私有名称；仅允许顶层 def 函数定义，且函数名与参数名必须与原文件逐字一致；金额百分比折扣与按比例退款必须先乘后整数整除 // 防止精度损失；空白规范化须使用 .strip().split() 与 \" \".join(...)。只输出纯 JSON 对象 {\"source\":\"完整Python源码\"}，不要输出 Markdown 代码块或任何解释。";

const REQUIREMENTS: &str = "计价先按整个商品行应用阶梯折扣并向下取整，再扣优惠券，小计不得低于 0。商品小计达到 5000 分免基础运费，未达到时首重 1000g 收 500 分、此后每满或不足 1000g 加 200 分，远程地址始终加 300 分。商品退款为 (subtotal * returned_qty) // total_qty。仅未发货且全退时退运费，已退金额超过商品小计加运费则报错，本次退款不得超过剩余可退余额。";

pub const SUPPORTED_PROJECTS: [&str; 4] = [
    "order_service",
    "pricing",
    "intervals",
    "text_normalization",
];

#[derive(Clone, Copy)]
struct ProjectSpec {
    id: &'static str,
    title_offline: &'static str,
    title_online: &'static str,
    display_file: &'static str,
    single_file: &'static str,
    multi_file: bool,
    requirements: &'static str,
    offline_patch: &'static str,
}

fn canonical_project(raw: &str) -> Option<&'static str> {
    match raw {
        "order_service" | "order-service" => Some("order_service"),
        "pricing" | "integer-pricing" => Some("pricing"),
        "intervals" | "time-intervals" => Some("intervals"),
        "text_normalization" | "text-normalization" => Some("text_normalization"),
        _ => None,
    }
}

fn matches_resume_scope(job: &Value, tenant: &str, project: &str) -> bool {
    // Pre-tenant records without a label can only resume in the default lane.
    job.get("tenant_id")
        .map_or(tenant == "default", |stored| stored == tenant)
        && job["project"].as_str().and_then(canonical_project) == Some(project)
}

fn project_spec(raw: &str) -> Option<ProjectSpec> {
    match canonical_project(raw)? {
        "order_service" => Some(ProjectSpec {
            id: ORDER_PROJECT,
            title_offline: "多文件订单服务 · 离线固定补丁",
            title_online: "多文件订单服务 · 模型补丁",
            display_file: "order_service/",
            single_file: "",
            multi_file: true,
            requirements: REQUIREMENTS,
            offline_patch: OFFLINE_PATCH,
        }),
        "pricing" => Some(ProjectSpec {
            id: "pricing",
            title_offline: "金额计算 · 离线固定补丁",
            title_online: "金额计算 · 模型补丁",
            display_file: "pricing.py",
            single_file: "pricing.py",
            multi_file: false,
            requirements: "line_total_cents: apply percentage discount_pct (0..100) to whole line and floor once. shipping_cents: free shipping (0) for subtotal_cents >= 5000, else 599. refund_cents: prorate whole paid_cents * returned_qty // total_qty and floor once.",
            offline_patch: PRICING_OFFLINE_PATCH,
        }),
        "intervals" => Some(ProjectSpec {
            id: "intervals",
            title_offline: "时间区间 · 离线固定补丁",
            title_online: "时间区间 · 模型补丁",
            display_file: "intervals.py",
            single_file: "intervals.py",
            multi_file: false,
            requirements: "overlap_seconds: return non-negative overlap duration (0 when disjoint). bucket_floor: align timestamp down to multiple of window. is_expired: true when now >= issued_at + ttl.",
            offline_patch: INTERVALS_OFFLINE_PATCH,
        }),
        "text_normalization" => Some(ProjectSpec {
            id: "text_normalization",
            title_offline: "文本规范化 · 离线固定补丁",
            title_online: "文本规范化 · 模型补丁",
            display_file: "text_normalization.py",
            single_file: "text_normalization.py",
            multi_file: false,
            requirements: "normalize_spaces: collapse consecutive whitespace to single spaces and strip ends. word_count: return count of whitespace-delimited words (0 for blank string). has_prefix_ci: case-insensitive prefix match after stripping leading/trailing whitespace from both text and prefix.",
            offline_patch: TEXT_OFFLINE_PATCH,
        }),
        _ => None,
    }
}

pub type ProposePatch = Arc<dyn Fn(&str, Value) -> Result<Value, &'static str> + Send + Sync>;

struct ModelConcurrencyGate {
    limit: usize,
    active: Mutex<usize>,
    ready: Condvar,
}

impl ModelConcurrencyGate {
    fn new(limit: usize) -> Self {
        Self {
            limit: limit.max(1),
            active: Mutex::new(0),
            ready: Condvar::new(),
        }
    }

    fn acquire(&self) -> ModelConcurrencyGuard<'_> {
        let mut active = self.active.lock();
        while *active >= self.limit {
            self.ready.wait(&mut active);
        }
        *active += 1;
        ModelConcurrencyGuard(self)
    }
}

struct ModelConcurrencyGuard<'a>(&'a ModelConcurrencyGate);

impl Drop for ModelConcurrencyGuard<'_> {
    fn drop(&mut self) {
        let mut active = self.0.active.lock();
        *active = active.saturating_sub(1);
        self.0.ready.notify_one();
    }
}

fn model_gate() -> Option<&'static ModelConcurrencyGate> {
    static GATE: OnceLock<Option<ModelConcurrencyGate>> = OnceLock::new();
    GATE.get_or_init(|| {
        std::env::var("AIOS_MODEL_CONCURRENCY_LIMIT")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .map(|n| ModelConcurrencyGate::new(n.clamp(1, 32)))
    })
    .as_ref()
}

fn configured_tester_cpu_milli(
    policy: Option<&ComposedHarnessPolicy>,
    configured: Option<&str>,
) -> u64 {
    if let Some(policy) = policy {
        return policy.env.cpu_milli;
    }
    configured
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| (100..=2000).contains(value))
        .unwrap_or(400)
}

fn configured_slot_capacity() -> usize {
    let configured = std::env::var("AIOS_MAX_CONCURRENT_JOBS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|n| n.clamp(1, 16))
        .unwrap_or(MAX_CONCURRENT_JOBS);
    #[cfg(target_os = "linux")]
    if let Ok(membership) = fs::read_to_string("/proc/self/cgroup") {
        if let Some(path) = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::/"))
        {
            let root = Path::new("/sys/fs/cgroup");
            return root
                .join(path)
                .ancestors()
                .take_while(|dir| dir.starts_with(root))
                .filter_map(|dir| fs::read_to_string(dir.join("cpu.max")).ok())
                .filter_map(|quota| engineering_slots_from_quota(&quota))
                .fold(configured, usize::min);
        }
    }
    configured
}

#[cfg(any(target_os = "linux", test))]
fn engineering_slots_from_quota(limit: &str) -> Option<usize> {
    let mut fields = limit.split_whitespace();
    let quota = fields.next()?.parse::<u64>().ok()?;
    let period = fields.next()?.parse::<u64>().ok()?;
    if quota == 0 || period == 0 || fields.next().is_some() {
        return None;
    }
    // Keep room to overlap CPU-bound tests with model I/O within the quota.
    Some(quota.saturating_mul(2).div_ceil(period).clamp(1, 16) as usize)
}

// Serialize only equal request ids. No mutex is held while looking up a
// durable record or syncing it to disk. Failed writers wake all same-id retries.
#[derive(Default)]
struct AdmissionChecks {
    checking: Mutex<std::collections::BTreeSet<String>>,
    changed: Condvar,
}

struct AdmissionCheck<'a>(&'a AdmissionChecks, &'a str);

impl AdmissionChecks {
    fn enter<'a>(&'a self, id: &'a str) -> AdmissionCheck<'a> {
        let mut checking = self.checking.lock();
        while checking.contains(id) {
            self.changed.wait(&mut checking);
        }
        checking.insert(id.to_owned());
        AdmissionCheck(self, id)
    }
}

impl Drop for AdmissionCheck<'_> {
    fn drop(&mut self) {
        self.0.checking.lock().remove(self.1);
        self.0.changed.notify_all();
    }
}

struct PendingJob {
    confirmed: bool,
    id: String,
    request: Value,
    tenant: String,
    deadline: f64,
}

pub struct NativeEngineering {
    order_budget: super::order_budget::OrderBudget,
    inner: Arc<Inner>,
    runtime: tokio::runtime::Handle,
    canary_salt: uuid::Uuid,
    active: RwLock<Vec<Option<ActiveJob>>>,
    slot_capacity: usize,
    dispatch: Option<dispatch::Policy>,
    proposer: Option<ProposePatch>,
    pending: Mutex<VecDeque<PendingJob>>,
    checks: AdmissionChecks,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
    model_ready: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

struct ActiveJob {
    forecast: Option<dispatch::Running>,
    id: String,
    handle: tokio::task::JoinHandle<()>,
    finished: Arc<AtomicBool>,
}

struct CompletionNotice {
    finished: Arc<AtomicBool>,
    queue_ready: Arc<Notify>,
}

impl Drop for CompletionNotice {
    fn drop(&mut self) {
        self.finished.store(true, Ordering::Release);
        self.queue_ready.notify_one();
    }
}

struct Inner {
    engine: NativeWorkflowEngine,
    drf: DRFAdmissionController,
    available: Arc<AtomicBool>,
    worker: ProcessService,
    jobs: JobStore,
    jobs_root: PathBuf,
    harmony: Option<Arc<HarmonyHarnessManager>>,
    runtime_psi: Option<Arc<RuntimePsi>>,
    context: Arc<Mutex<ContextStore>>,
    model_lane: Arc<tokio::sync::Semaphore>,
    fixtures: Mutex<BTreeMap<(String, &'static str), FixtureSlot>>,
    ipc_metrics: Arc<ContextIpcMetrics>,
    pressure: Mutex<Option<(Instant, PsiMetrics)>>,
    queue_ready: Arc<Notify>,
    job_changes: broadcast::Sender<String>,
}

type FixtureSlot = Arc<tokio::sync::Mutex<Option<Value>>>;

#[derive(Default)]
struct StageTiming {
    model_wait_us: AtomicU64,
    model_call_us: AtomicU64,
}

struct ScopedContext {
    store: Arc<Mutex<ContextStore>>,
    scope: String,
    mailbox: Mailboxes,
    secret: uuid::Uuid,
    metrics: Arc<ContextIpcMetrics>,
}

#[derive(Default)]
struct ContextIpcMetrics {
    sent: AtomicU64,
    acked: AtomicU64,
    reference_bytes: AtomicU64,
}

impl ScopedContext {
    fn identity(&self, agent: &str) -> String {
        format!("{}/{}", self.scope, agent)
    }

    fn token(&self, identity: &str) -> String {
        let token = digest(format!("{}:{identity}", self.secret).as_bytes());
        self.mailbox.issue(identity, token.clone());
        token
    }

    fn send_context(&self, id: &str, owner: &str, reader: &str, grant: bool) -> Result<(), String> {
        let request_id = digest(format!("{owner}\0{reader}\0{id}").as_bytes());
        let token = self.token(owner);
        let bytes = serde_json::to_vec(&json!({"context_ref": id})).map_err(|e| e.to_string())?;
        let reference_bytes = bytes.len();
        self.mailbox
            .send(
                Envelope {
                    sender: owner.to_owned(),
                    recipient: reader.to_owned(),
                    request_id,
                    payload: bytes.into(),
                    payload_layout: Default::default(),
                    refs: vec![id.to_owned()],
                },
                Some(&token),
                1024,
                || {
                    if grant {
                        self.store
                            .lock()
                            .grant(&[id.to_owned()], owner, reader, false, None)?;
                    }
                    Ok::<_, aios_storage::context_store::Error>(())
                },
            )
            .map_err(|_| "engineering context handoff failed".to_owned())?;
        self.metrics.sent.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .reference_bytes
            .fetch_add(reference_bytes as u64, Ordering::Relaxed);
        Ok(())
    }
}

impl WorkflowContextHook for ScopedContext {
    fn put(&self, owner: &str, value: &Value, readers: &[String]) -> Result<String, String> {
        let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        let names = readers
            .iter()
            .map(|id| self.identity(id))
            .collect::<Vec<_>>();
        let owner = self.identity(owner);
        let id = if optimization_enabled("B3") {
            PreparedContext::new(bytes, CONTEXT_GZIP_THRESHOLD).and_then(|payload| {
                self.store
                    .lock()
                    .put_prepared(&owner, payload, &names, &[], None)
            })
        } else {
            self.store.lock().put(&owner, bytes, &names, &[], None)
        }
        .map_err(|_| "engineering context write failed".to_owned())?;
        for reader in names {
            self.send_context(&id, &owner, &reader, false)?;
        }
        Ok(id)
    }

    fn build_budget_view(
        &self,
        id: &str,
        reader: &str,
        prompt_budget: usize,
    ) -> Result<Value, String> {
        let reader = self.identity(reader);
        let token = self.token(&reader);
        let message = self.mailbox.receive_reference(&reader, id, Some(&token))?;
        let budget = prompt_budget.min(MAX_ENGINEERING_CONTEXT_BYTES);
        let unavailable = || "engineering context reference unavailable or unauthorized".to_owned();
        let view = if optimization_enabled("B3") {
            // ACL and integrity are checked before handing out immutable bytes.
            let raw = self
                .store
                .lock()
                .get(id, &reader)
                .map_err(|_| unavailable())?;
            let text = std::str::from_utf8(&raw).map_err(|_| unavailable())?;
            aios_proto::structural_budget_view(id, text, budget, None).map_err(|_| unavailable())?
        } else {
            self.store
                .lock()
                .structural_view(id, &reader, budget, None)
                .map_err(|_| unavailable())?
        };
        let value: Value = serde_json::from_str(&view.content).map_err(|e| e.to_string())?;
        if let Some(message) = message {
            if self
                .mailbox
                .ack(&reader, &message.receipt.message_id, Some(&token))?
            {
                self.metrics.acked.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(json!({"content": value}))
    }

    fn grant_access(&self, id: &str, owner: &str, target: &str) -> Result<(), String> {
        self.send_context(id, &self.identity(owner), &self.identity(target), true)
    }
}

async fn model_lease(
    lane: Arc<tokio::sync::Semaphore>,
    cfg: &JobExecutionConfig,
) -> Result<tokio::sync::OwnedSemaphorePermit, &'static str> {
    tokio::time::timeout(cfg.remaining()?, lane.acquire_owned())
        .await
        .map_err(|_| "工程任务已超过截止时间")?
        .map_err(|_| "模型资源租约不可用")
}

struct EngineeringExecutor {
    worker: ProcessService,
    proposer: Option<ProposePatch>,
    lane: Arc<tokio::sync::Semaphore>,
    config: Arc<JobExecutionConfig>,
    slot: usize,
    fixture: Option<FixtureSlot>,
    timing: Arc<StageTiming>,
}

impl WorkflowTaskExecutor for EngineeringExecutor {
    fn delegates_admission(&self, task: &DagNodeSpec) -> Result<bool, String> {
        Ok(task.id == "patch" && self.proposer.is_some())
    }

    fn execute(&self, task: DagNodeSpec, upstream: BTreeMap<String, Value>, _: u32) -> TaskFuture {
        let worker = self.worker.clone();
        let proposer = self.proposer.clone();
        let lane = Arc::clone(&self.lane);
        let cfg = Arc::clone(&self.config);
        let slot = self.slot;
        let fixture = self.fixture.clone();
        let timing = Arc::clone(&self.timing);
        Box::pin(async move {
            if task.id == "baseline" {
                if let Some(fixture) = fixture {
                    let remaining = cfg.remaining().map_err(str::to_owned)?;
                    let mut saved = tokio::time::timeout(remaining, fixture.lock())
                        .await
                        .map_err(|_| "工程任务已超过截止时间".to_owned())?;
                    cfg.remaining().map_err(str::to_owned)?;
                    if let Some(snapshot) = saved.as_ref() {
                        let mut snapshot = snapshot.clone();
                        snapshot["fixture_reused"] = json!(true);
                        return Ok(snapshot);
                    }
                    let spec = cfg.spec;
                    let outcome = tokio::task::spawn_blocking(move || {
                        execute(&worker, &task, &upstream, proposer.as_ref(), slot, &cfg)
                    })
                    .await
                    .map_err(|_| "工程基线节点异常结束".to_owned())??;
                    *saved = fixture_snapshot(spec, &outcome);
                    return Ok(outcome);
                }
            }
            let model_started = Instant::now();
            let _model_lease = if task.id == "patch" && proposer.is_some() {
                let permit = model_lease(lane, &cfg).await.map_err(str::to_owned)?;
                timing.model_wait_us.store(
                    model_started.elapsed().as_micros() as u64,
                    Ordering::Relaxed,
                );
                Some(permit)
            } else {
                None
            };
            cfg.remaining().map_err(str::to_owned)?;
            if matches!(task.id.as_str(), "diagnose" | "audit" | "review") {
                return execute(&worker, &task, &upstream, proposer.as_ref(), slot, &cfg);
            }
            tokio::task::spawn_blocking(move || {
                let patch_started = Instant::now();
                let result = execute(&worker, &task, &upstream, proposer.as_ref(), slot, &cfg);
                if task.id == "patch" && proposer.is_some() {
                    timing.model_call_us.store(
                        patch_started.elapsed().as_micros() as u64,
                        Ordering::Relaxed,
                    );
                }
                result
            })
            .await
            .map_err(|_| "工程节点异常结束".to_owned())?
        })
    }
}

#[derive(Clone)]
struct JobExecutionConfig {
    spec: ProjectSpec,
    max_output_tokens: u64,
    max_calls: u64,
    max_patch_rounds: u64,
    allow_repair_round_2: bool,
    thinking_mode: &'static str,
    worker_timeout_s: f64,
    context_byte_budget: u64,
    tester_cpu_milli: u64,
    tester_memory_bytes: u64,
    tester_pids_max: u64,
    harmony_policy: Option<ComposedHarnessPolicy>,
    policy_task_type: String,
    harmony_auto_evolve: bool,
    harmony_auto_promote_canary: bool,
    tenant_id: String,
    http_admission_ms: f64,
    blocking_queue_ms: f64,
    deadline: Option<Instant>,
    deadline_duration: Option<Duration>,
    submitted_at: Option<Instant>,
}

impl JobExecutionConfig {
    fn worker_budget(&self) -> Result<f64, &'static str> {
        let timeout = self.worker_timeout_s.clamp(1.0, 60.0);
        if optimization_enabled("A1") {
            Ok(self.remaining()?.as_secs_f64().min(timeout))
        } else {
            Ok(timeout)
        }
    }

    fn remaining(&self) -> Result<Duration, &'static str> {
        match self.deadline {
            Some(t) => t
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or("工程任务已超过截止时间"),
            None => Ok(Duration::from_secs(90)),
        }
    }
}

fn finish_deadline(job: &mut Value, deadline: Option<Instant>, finished: Instant) {
    let published = job["status"] == "succeeded"
        && job["engineering"]["accepted"] == true
        && job["engineering"]["artifact"]["zip_worker_reclaimed"] == true
        && job["engineering"]["artifact"]["zip_unpacked_test_passed"] == true
        && job["engineering"]["artifact"]["readback_verified"] == true;
    job["deadline_scope"] = json!("server_publication");
    job["deadline_met"] = json!(deadline.map(|at| published && finished <= at));
}

fn valid_admission_id(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn parse_thinking_mode(value: Option<&Value>) -> Result<&'static str, &'static str> {
    match value {
        None => Ok("provider_default"),
        Some(value) => match value.as_str() {
            Some("provider_default") => Ok("provider_default"),
            Some("enabled") => Ok("enabled"),
            Some("disabled") => Ok("disabled"),
            _ => Err("thinking_mode 必须是 provider_default、enabled 或 disabled"),
        },
    }
}

fn bind_thinking_mode(
    requested: Option<&Value>,
    saved: Option<&Value>,
    resume: bool,
    online: bool,
) -> Result<&'static str, &'static str> {
    let selected = parse_thinking_mode(requested)?;
    let mode = if resume {
        let original = parse_thinking_mode(saved)?;
        if requested.is_some() && original != selected {
            return Err("恢复工程任务时必须沿用原思考模式");
        }
        original
    } else {
        selected
    };
    if !online && mode != "provider_default" {
        return Err("思考模式仅适用于真实模型工程任务");
    }
    Ok(mode)
}

fn query_with_thinking_mode(mut query: Value, mode: &str) -> Value {
    if mode != "provider_default" {
        query["thinking_mode"] = json!(mode);
    }
    query
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn fail(status: u16, detail: &str) -> Reply {
    Reply::json(status, json!({"error": detail}))
}

impl NativeEngineering {
    pub fn job_changes(&self) -> broadcast::Receiver<String> {
        self.inner.job_changes.subscribe()
    }

    pub fn wake_dispatcher(&self) {
        self.inner.queue_ready.notify_one();
    }

    pub fn ipc_metrics(&self) -> Value {
        let metrics = &self.inner.ipc_metrics;
        json!({
            "references_sent": metrics.sent.load(Ordering::Relaxed),
            "references_acked": metrics.acked.load(Ordering::Relaxed),
            "reference_payload_bytes": metrics.reference_bytes.load(Ordering::Relaxed),
        })
    }

    pub fn open(
        root: &Path,
        worker: ProcessService,
        jobs: JobStore,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let jobs_root = root.join("jobs");
        let available = Arc::new(AtomicBool::new(true));
        let slot_capacity = configured_slot_capacity();
        let drf_slots = (slot_capacity as u64).max(8);
        let drf = DRFAdmissionController::new(
            drf_slots * 500,
            drf_slots * 160 * 1024 * 1024,
            drf_slots * 16,
            1.0,
            1,
            8192,
        );
        let manager = worker.cgroup_manager();
        if manager.root().is_some() {
            drf.set_freeze_hook(manager.clone());
            drf.set_qos_hook(manager);
        }
        let engine = NativeWorkflowEngine::new(
            drf.clone(),
            Arc::clone(&available),
            Some(root.join("engineering-checkpoints")),
        )?;
        let model_slots = std::env::var("AIOS_ENGINEERING_MODEL_SLOTS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| (1..=16).contains(n))
            .unwrap_or_else(|| slot_capacity.max(2));
        let context = ContextStore::open(
            &root.join("engineering-context"),
            CONTEXT_GZIP_THRESHOLD,
            1024,
            true,
        )
        .map_err(|_| "cannot open engineering context store".to_owned())?;
        Ok(Self {
            inner: Arc::new(Inner {
                engine,
                drf,
                available,
                worker,
                jobs,
                jobs_root,
                harmony: None,
                runtime_psi: None,
                context: Arc::new(Mutex::new(context)),
                model_lane: Arc::new(tokio::sync::Semaphore::new(model_slots)),
                fixtures: Mutex::new(BTreeMap::new()),
                ipc_metrics: Arc::default(),
                pressure: Mutex::new(None),
                queue_ready: Arc::default(),
                job_changes: broadcast::Sender::new(128),
            }),
            runtime,
            canary_salt: uuid::Uuid::new_v4(),
            order_budget: Default::default(),
            active: RwLock::new((0..slot_capacity).map(|_| None).collect()),
            slot_capacity,
            dispatch: dispatch::Policy::from_env(slot_capacity)?,
            proposer: None,
            pending: Mutex::new(VecDeque::new()),
            checks: AdmissionChecks::default(),
            dispatcher: Mutex::new(None),
            model_ready: None,
        })
    }

    pub(super) fn with_order_budget(mut self, budget: super::order_budget::OrderBudget) -> Self {
        self.order_budget = budget;
        self
    }

    pub fn with_model(
        mut self,
        proposer: ProposePatch,
        ready: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.model_ready = Some(ready);
        self.proposer = Some(proposer);
        self
    }

    pub fn with_harmony(mut self, harmony: Arc<HarmonyHarnessManager>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.harmony = Some(harmony);
        }
        self
    }

    pub(super) fn with_runtime_psi(mut self, runtime_psi: Arc<RuntimePsi>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.drf.set_psi_trigger_active(runtime_psi.active());
            inner.runtime_psi = Some(runtime_psi);
        }
        self
    }

    pub fn start_dispatcher(self: &Arc<Self>) -> io::Result<()> {
        {
            let mut pending = self.pending.lock();
            for entry in std::fs::read_dir(&self.inner.jobs_root)? {
                let path = entry?.path();
                if path.extension().is_none_or(|ext| ext != "json") {
                    continue;
                }
                let Some(id) = path.file_stem().and_then(|name| name.to_str()) else {
                    continue;
                };
                let Ok(job) = self.inner.jobs.read_console_job(id) else {
                    continue;
                };
                if let Some(deadline) = job["deadline_unix"]
                    .as_f64()
                    .filter(|_| job["status"] == "queued")
                {
                    pending.push_back(PendingJob {
                        confirmed: true,
                        id: id.into(),
                        request: job["admission_request"].clone(),
                        tenant: job["tenant_id"].as_str().unwrap_or("default").into(),
                        deadline,
                    });
                }
            }
            if pending.len() > 32 {
                return Err(io::Error::other(
                    "Persisted admission queue exceeds capacity",
                ));
            }
        }
        let weak = Arc::downgrade(self);
        let queue_ready = Arc::clone(&self.inner.queue_ready);
        let runtime = self.runtime.clone();
        let thread = thread::Builder::new()
            .name("aios-engineering-queue".into())
            .spawn(move || {
                let mut prior = String::new();
                while let Some(service) = weak.upgrade() {
                    if !service.inner.available.load(Ordering::Acquire) {
                        break;
                    }
                    while service.dispatch_one(&mut prior) {}
                    let deadline = service
                        .pending
                        .lock()
                        .iter()
                        .filter(|job| job.confirmed)
                        .map(|job| job.deadline)
                        .min_by(f64::total_cmp);
                    drop(service);
                    runtime.block_on(async {
                        let wake = queue_ready.notified();
                        if let Some(deadline) = deadline {
                            let wait = (deadline - now() - MIN_DISPATCH_BUDGET.as_secs_f64())
                                .clamp(0.005, 0.5);
                            let _ = tokio::time::timeout(Duration::from_secs_f64(wait), wake).await;
                        } else {
                            wake.await;
                        }
                    });
                }
            })?;
        *self.dispatcher.lock() = Some(thread);
        Ok(())
    }

    fn dispatch_one(&self, prior: &mut String) -> bool {
        let active = self.active.read();
        let has_slot = active.iter().any(|slot| {
            slot.as_ref()
                .is_none_or(|job| job.finished.load(Ordering::Acquire))
        });
        let snapshot = self
            .dispatch
            .as_ref()
            .filter(|_| has_slot)
            .map(|policy| policy.snapshot(&active, self.order_budget));
        drop(active);
        let has_online = has_slot && {
            let pending = self.pending.lock();
            if pending.is_empty() {
                return false;
            }
            pending
                .iter()
                .any(|job| job.confirmed && job.request["deterministic_stub"] == false)
        };
        let model_ready = has_online && self.model_ready.as_ref().is_some_and(|ready| ready());
        let mut selected: Option<(usize, String, Value, String, bool)> = None;
        let mut receipt = None;
        {
            let pending = self.pending.lock();
            if pending.is_empty() {
                return false;
            }
            let now_ts = now();
            let min_budget = MIN_DISPATCH_BUDGET.as_secs_f64();
            let eligible = pending.iter().enumerate().filter(|(_, j)| {
                j.confirmed
                    && (j.deadline - now_ts <= min_budget
                        || (has_slot && (j.request["deterministic_stub"] != false || model_ready)))
            });
            if let Some(idx) = eligible
                .clone()
                .min_by(|(_, a), (_, b)| {
                    (a.deadline - now_ts > min_budget, a.tenant == *prior)
                        .cmp(&(b.deadline - now_ts > min_budget, b.tenant == *prior))
                        .then_with(|| a.deadline.total_cmp(&b.deadline))
                })
                .map(|(idx, _)| idx)
            {
                // Expiration always wins, including when no slot/model is ready.
                let idx = if let Some(view) =
                    snapshot.filter(|_| pending[idx].deadline - now_ts > min_budget)
                {
                    let (chosen, trace) = view.pick(now_ts, eligible, idx);
                    receipt = Some(trace);
                    chosen
                } else {
                    idx
                };
                let job = &pending[idx];
                selected = Some((
                    idx,
                    job.id.clone(),
                    job.request.clone(),
                    job.tenant.clone(),
                    job.deadline - now_ts <= min_budget,
                ));
            }
        }
        let Some((index, job_id, request, tenant, expired)) = selected else {
            return false;
        };
        if !expired {
            match self.submit_inner(&request, Some(&job_id)).status_code() {
                409 | 503 => return false,
                200 => {
                    if let Some(trace) = receipt {
                        let _ = writeln!(io::stderr().lock(), "NN_DISPATCH {trace}");
                    }
                    prior.clone_from(&tenant);
                    let mut pending = self.pending.lock();
                    if pending.get(index).is_some_and(|p| p.id == job_id) {
                        pending.remove(index);
                    } else if let Some(pos) = pending.iter().position(|p| p.id == job_id) {
                        pending.remove(pos);
                    }
                    return true;
                }
                _ => {}
            }
        }
        let Ok(mut saved) = self.inner.jobs.read_console_job(&job_id) else {
            return false;
        };
        if saved["status"] == "queued" {
            saved["status"] = json!(if expired { "expired" } else { "failed" });
            saved["error"] = json!(if expired {
                "工程任务准入时剩余时间不足"
            } else {
                "持久化任务无法启动"
            });
            if expired {
                saved["deadline_met"] = json!(false);
            }
            saved["finished"] = json!(now());
            if self.inner.persist(&saved).is_err() {
                return false;
            }
        }
        let mut pending = self.pending.lock();
        if pending.get(index).is_some_and(|p| p.id == job_id) {
            pending.remove(index);
        } else if let Some(pos) = pending.iter().position(|p| p.id == job_id) {
            pending.remove(pos);
        }
        true
    }

    fn enqueue(&self, body: &Value, tenant: &str) -> Reply {
        self.enqueue_with(body, tenant, |job| self.inner.persist(job))
    }

    fn enqueue_with(
        &self,
        body: &Value,
        tenant: &str,
        save: impl Fn(&Value) -> io::Result<()>,
    ) -> Reply {
        let created = now();
        let Some(request_id) = body["request_id"]
            .as_str()
            .filter(|s| valid_admission_id(s))
        else {
            return fail(400, "排队任务需要合法 request_id");
        };
        let Some(deadline_ms) = body["deadline_ms"]
            .as_u64()
            .filter(|x| (50..=600_000).contains(x))
        else {
            return fail(400, "截止时间必须为 50 至 600000 毫秒");
        };
        let mut request = serde_json::Map::new();
        for key in [
            "preset",
            "project",
            "workers",
            "deterministic_stub",
            "thinking_mode",
            "allow_repair_round_2",
            "harmony_preference",
            "harmony_allow_canary",
            "harmony_auto_evolve",
            "harmony_auto_promote_canary",
            "harmony_policy_task_type",
        ] {
            if let Some(value) = body.get(key) {
                if !(value.is_boolean()
                    || value.is_number()
                    || value.as_str().is_some_and(|s| s.len() <= 64))
                {
                    return fail(400, "排队任务字段格式无效");
                }
                request.insert(key.into(), value.clone());
            }
        }
        if body.get("model_budget").is_some() {
            request.insert(
                "model_budget".into(),
                json!({
                    "calls": body["model_budget"]["calls"].as_u64(),
                    "output_tokens": body["model_budget"]["output_tokens"].as_u64()
                }),
            );
        }
        if self.dispatch.is_some() {
            if let Some(hints) = body.get("nn_dispatch") {
                let Some(clean) = dispatch::validated(hints) else {
                    return fail(400, "无效的 nn_dispatch 预测字段");
                };
                request.insert("nn_dispatch".into(), clean);
            }
        }
        request.insert("tenant_id".into(), json!(tenant));
        request.insert("deadline_ms".into(), json!(deadline_ms));
        let request = Value::Object(request);
        let id = digest(&serde_json::to_vec(&(tenant, request_id)).expect("string tuple"))[..32]
            .to_owned();
        let reserve = optimization_enabled("B1");
        let _check = reserve.then(|| self.checks.enter(&id));
        let locked = (!reserve).then(|| self.pending.lock());
        match self.inner.jobs.read_console_job(&id) {
            Ok(saved) if saved["admission_request"] == request => {
                // A rename may have succeeded even when the parent fsync
                // failed. Such a slot remains reserved but undispatchable.
                // The same-id guard prevents overlapping reconciliation.
                if saved["status"] == "queued" {
                    let mut pending = locked.unwrap_or_else(|| self.pending.lock());
                    if pending.iter().any(|j| j.id == id && !j.confirmed) {
                        let result = if reserve {
                            parking_lot::MutexGuard::unlocked(&mut pending, || save(&saved))
                        } else {
                            save(&saved)
                        };
                        if result.is_err() {
                            return fail(500, "工程准入持久化尚未确认");
                        }
                        let Some(slot) = pending.iter_mut().find(|j| j.id == id) else {
                            return fail(500, "工程准入预占丢失");
                        };
                        slot.confirmed = true;
                        drop(pending);
                        self.wake_dispatcher();
                    }
                }
                return Reply::json(
                    200,
                    json!({"id": id, "status": saved["status"], "replayed": true}),
                );
            }
            Ok(_) => return fail(409, "同一租户请求 ID 与已保存参数冲突"),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return fail(500, "无法确认已保存工程准入"),
        }
        let mut pending = locked.unwrap_or_else(|| self.pending.lock());
        // A previously indeterminate record is now definitely absent.
        pending.retain(|j| j.confirmed || j.id != id);
        let deadline = created + deadline_ms as f64 / 1000.0;
        if deadline - now() <= MIN_DISPATCH_BUDGET.as_secs_f64() {
            return fail(408, "工程任务准入时剩余时间不足");
        }
        if pending.len() >= 32 || pending.iter().filter(|j| j.tenant == tenant).count() >= 8 {
            return fail(429, "工程持久队列已满");
        }
        if !self.inner.available.load(Ordering::Acquire) {
            return fail(503, "工程服务正在关闭");
        }
        let record = json!({
            "id": id,
            "preset": "engineering",
            "project": body["project"].as_str().unwrap_or(ORDER_PROJECT),
            "status": "queued",
            "created": created,
            "deadline_unix": deadline,
            "tenant_id": tenant,
            "admission_request": request,
            "admission_timings": {
                "http_admission_ms": body["_server_timings"]["http_admission_ms"].as_f64(),
                "blocking_queue_ms": body["_server_timings"]["blocking_queue_ms"].as_f64(),
            },
            "native_offline_engineering": body["deterministic_stub"] == true,
            "native_online_engineering": body["deterministic_stub"] == false,
            "round_two_ledger": 1,
            "model_calls": 0,
        });
        // In-flight writes count toward the global and tenant limits, but
        // never enter dispatch or deadline expiration until persistence succeeds.
        pending.push_back(PendingJob {
            confirmed: false,
            id: id.clone(),
            request,
            tenant: tenant.into(),
            deadline,
        });
        let write = || {
            let result = save(&record);
            // Absence permits a complete rollback. An uncertain or visible
            // record must keep its capacity until a durable retry or restart.
            let absent = result.is_err()
                && self
                    .inner
                    .jobs
                    .read_console_job(&id)
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound);
            (result, absent)
        };
        let (persisted, absent) = if reserve {
            parking_lot::MutexGuard::unlocked(&mut pending, write)
        } else {
            write()
        };
        let Some(index) = pending.iter().position(|entry| entry.id == id) else {
            return fail(500, "工程准入预占丢失");
        };
        if persisted.is_err() {
            if absent {
                pending.remove(index);
            }
            return fail(500, "无法持久化工程准入");
        }
        pending[index].confirmed = true;
        drop(pending);
        self.wake_dispatcher();
        Reply::json(
            202,
            json!({"id": id, "status": "queued", "deadline_unix": deadline}),
        )
    }

    pub fn submit(&self, body: &Value) -> Reply {
        self.submit_inner(body, None)
    }

    fn submit_inner(&self, body: &Value, queued_id: Option<&str>) -> Reply {
        if body["preset"] != "engineering" {
            return fail(400, "无效的工程任务类型");
        }
        let raw_project = body["project"].as_str().unwrap_or(ORDER_PROJECT);
        let Some(spec) = project_spec(raw_project) else {
            return fail(
                400,
                "此入口仅支持受控工程: order_service, pricing, intervals, text_normalization",
            );
        };

        let proposer = match body["deterministic_stub"].as_bool() {
            Some(true) => None,
            Some(false) if self.proposer.is_some() => self.proposer.clone(),
            _ => return fail(400, "请选择已启用的修复方式"),
        };
        let online = proposer.is_some();

        let harmony_pref = body
            .get("harmony_preference")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let allow_canary = body["harmony_allow_canary"].as_bool().unwrap_or(false);
        let auto_evolve = body["harmony_auto_evolve"].as_bool().unwrap_or(false);
        let auto_promote_canary = body["harmony_auto_promote_canary"]
            .as_bool()
            .unwrap_or(true);
        let tenant_id = body
            .get("tenant_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_owned();
        if !valid_admission_id(&tenant_id) {
            return fail(400, "租户标签格式无效");
        }

        if online && spec.id == ORDER_PROJECT && !self.order_budget.allows_order(body) {
            return fail(400, "NN 订单容量实验仅支持默认租户");
        }

        let http_admission_ms = body
            .get("_server_timings")
            .and_then(|v| v["http_admission_ms"].as_f64())
            .unwrap_or(0.0);
        let blocking_queue_ms = body
            .get("_server_timings")
            .and_then(|v| v["blocking_queue_ms"].as_f64())
            .unwrap_or(0.0);
        let policy_task_type = body
            .get("harmony_policy_task_type")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(spec.id)
            .to_owned();
        let fresh_job_id = uuid::Uuid::new_v4().simple().to_string();
        let selection_id = queued_id
            .or_else(|| body["resume_job_id"].as_str())
            .unwrap_or(&fresh_job_id);
        let population_key = format!("{}:{selection_id}", self.canary_salt);
        let harmony_policy = match (harmony_pref, &self.inner.harmony) {
            (Some(pref), Some(mgr)) => {
                match mgr.select_for_runtime_execution(
                    &policy_task_type,
                    pref,
                    allow_canary,
                    &population_key,
                ) {
                    Ok(policy) => Some(policy),
                    Err(_) => return fail(500, "无法读取 Harmony 策略档案"),
                }
            }
            _ => None,
        };

        let (max_calls, max_output_tokens) = if let Some(ref policy) = harmony_policy {
            let calls = body["model_budget"]["calls"]
                .as_u64()
                .unwrap_or(policy.general.max_patch_rounds)
                .clamp(1, MAX_MODEL_CALLS_BUDGET);
            (calls, policy.general.max_output_tokens)
        } else if online {
            let budget = &body["model_budget"];
            let Some(calls) = budget["calls"].as_u64() else {
                return fail(
                    400,
                    "真实模型修复需要显式设置 model_budget.calls (1-2) 和 output_tokens (256-8192)",
                );
            };
            let Some(toks) = budget["output_tokens"].as_u64() else {
                return fail(
                    400,
                    "真实模型修复需要显式设置 model_budget.calls (1-2) 和 output_tokens (256-8192)",
                );
            };
            if !(1..=MAX_MODEL_CALLS_BUDGET).contains(&calls)
                || !(MIN_OUTPUT_TOKENS_BUDGET..=MAX_OUTPUT_TOKENS_BUDGET).contains(&toks)
            {
                return fail(
                    400,
                    "模型预算超出受控边界 (calls: 1-2, output_tokens: 256-8192)",
                );
            }
            (calls, toks)
        } else {
            (1, ONLINE_OUTPUT_TOKENS)
        };

        let max_patch_rounds = harmony_policy
            .as_ref()
            .map(|p| p.general.max_patch_rounds)
            .unwrap_or(max_calls)
            .min(MAX_MODEL_CALLS_BUDGET);
        let allow_repair_round_2 = online
            && body
                .get("allow_repair_round_2")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            && max_calls >= 2
            && max_patch_rounds >= 2;
        let worker_timeout_s = harmony_policy
            .as_ref()
            .map(|p| p.env.worker_timeout_s)
            .unwrap_or(DEFAULT_WORKER_SECONDS);
        let context_byte_budget = harmony_policy
            .as_ref()
            .map(|p| p.general.context_byte_budget)
            .unwrap_or(16000);
        let tester_cpu_milli = configured_tester_cpu_milli(
            harmony_policy.as_ref(),
            std::env::var("AIOS_ENGINEERING_TESTER_CPU_MILLI")
                .ok()
                .as_deref(),
        );
        let tester_memory_bytes = harmony_policy
            .as_ref()
            .map(|p| p.env.memory_bytes)
            .unwrap_or(128 * 1024 * 1024);
        let tester_pids_max = harmony_policy.as_ref().map(|p| p.env.pids_max).unwrap_or(8);

        let workers = match body.get("workers") {
            None => 2,
            Some(value) => match value.as_u64() {
                Some(n @ 1..=4) => n as usize,
                _ => return fail(400, "并发数必须为 1 至 4"),
            },
        };
        if queued_id.is_none() && body["queue"] == true {
            if body.get("resume_job_id").is_some() {
                return fail(400, "恢复请求不能重复排队");
            }
            if let Err(error) = parse_thinking_mode(body.get("thinking_mode")) {
                return fail(400, error);
            }
            return self.enqueue(body, &tenant_id);
        }
        let mut active = self.active.write();
        if !self.inner.available.load(Ordering::Acquire) {
            return fail(503, "工程服务正在关闭");
        }
        for slot in active.iter_mut() {
            if slot
                .as_ref()
                .is_some_and(|job| job.finished.load(Ordering::Acquire))
            {
                slot.take();
            }
        }
        let resume_id = body["resume_job_id"].as_str();
        if active
            .iter()
            .flatten()
            .any(|job| Some(job.id.as_str()) == resume_id)
        {
            return fail(409, "此工程任务正在执行中");
        }
        let Some(slot_index) = active.iter().position(Option::is_none) else {
            return fail(
                409,
                &format!("已达到 {} 个在途工程任务上限", self.slot_capacity),
            );
        };

        let (id, mut job, resume) = if let Some(id) = queued_id {
            let Ok(job) = self.inner.jobs.read_console_job(id) else {
                return fail(404, "工程任务不存在");
            };
            if job["status"] != "queued" || job["tenant_id"] != tenant_id {
                return fail(400, "持久准入状态无效");
            }
            (id.to_owned(), job, false)
        } else if let Some(value) = body.get("resume_job_id") {
            let Some(id) = value.as_str().filter(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            }) else {
                return fail(400, "工程任务 ID 无效");
            };
            let Ok(job) = self.inner.jobs.read_console_job(id) else {
                return fail(404, "工程任务不存在");
            };
            let expected = if online {
                "native_online_engineering"
            } else {
                "native_offline_engineering"
            };
            if job[expected] != true || job["status"] != "interrupted" {
                return fail(409, "只能恢复本服务的已中断工程任务");
            }
            if !matches_resume_scope(&job, &tenant_id, spec.id)
                || (online && spec.id == ORDER_PROJECT && !self.order_budget.allows_order(&job))
            {
                return fail(409, "恢复任务的租户或项目不匹配");
            }
            (id.to_owned(), job, true)
        } else {
            let id = fresh_job_id;
            let job = json!({
                "id": id,
                "preset": "engineering",
                "project": spec.id,
                "tenant_id": tenant_id,
                "created": now(),
                "native_offline_engineering": !online,
                "native_online_engineering": online,
                "model_calls": 0,
                "policy": "native_drf",
                "states": {},
                "attempts": {},
                "context_refs": {},
                "round_two_ledger": 1,
                "events": [],
                "results": {},
                "graph": []
            });
            (id, job, false)
        };
        let thinking_mode = match bind_thinking_mode(
            body.get("thinking_mode"),
            job.get("thinking_mode"),
            resume,
            online,
        ) {
            Ok(mode) => mode,
            Err(error) => return fail(400, error),
        };
        if thinking_mode != "provider_default"
            && (auto_evolve || harmony_policy.as_ref().is_some_and(|p| p.is_canary))
        {
            return fail(400, "显式思考模式不能与 Harmony 自动演化或候选验证同时使用");
        }
        let now_ts = now();
        let (deadline, deadline_duration, submitted_at) = match job["deadline_unix"].as_f64() {
            Some(target) => {
                let remaining = target - now_ts;
                if !(0.0..=600.0).contains(&remaining) || remaining == 0.0 {
                    return fail(408, "工程任务已超过截止时间");
                }
                let created = job["created"].as_f64().unwrap_or(now_ts);
                let total_secs = (target - created).clamp(remaining, 600.0);
                let queue_secs = (now_ts - created).max(0.0);
                let sub_at = Instant::now()
                    .checked_sub(Duration::from_secs_f64(queue_secs))
                    .unwrap_or_else(Instant::now);
                (
                    Some(Instant::now() + Duration::from_secs_f64(remaining)),
                    Some(Duration::from_secs_f64(total_secs)),
                    Some(sub_at),
                )
            }
            None => match body["deadline_ms"].as_u64() {
                Some(ms) if (50..=600_000).contains(&ms) => {
                    let dur = Duration::from_millis(ms);
                    let inst = Instant::now();
                    (Some(inst + dur), Some(dur), Some(inst))
                }
                Some(_) => return fail(400, "截止时间必须为 50 至 600000 毫秒"),
                None => (None, None, Some(Instant::now())),
            },
        };
        if queued_id.is_some() {
            job["admission_queue_ms"] = json!(job["created"]
                .as_f64()
                .map(|created| ((now_ts - created) * 1000.0).max(0.0)));
        }
        job["status"] = json!("running");
        job["deadline_met"] = Value::Null;
        job["workers"] = json!(workers);
        if online {
            job["model_budget"] = json!({"calls": max_calls, "output_tokens": max_output_tokens});
            job["thinking_mode"] = json!(thinking_mode);
        }
        job.as_object_mut().unwrap().remove("finished");
        job.as_object_mut().unwrap().remove("error");
        let wal_save_started = Instant::now();
        if self.inner.persist(&job).is_err() {
            return fail(500, "未能保存工程任务记录");
        }
        let initial_wal_ms = wal_save_started.elapsed().as_secs_f64() * 1000.0;

        // The active write lock spans launch and forecast accounting. Retries,
        // persistence failures and unconfirmed jobs never charge a forecast.
        let forecast = self
            .dispatch
            .as_ref()
            .map(|policy| policy.started(body, &tenant_id));
        let exec_cfg = JobExecutionConfig {
            spec,
            max_output_tokens,
            max_calls,
            max_patch_rounds,
            allow_repair_round_2,
            thinking_mode,
            worker_timeout_s,
            context_byte_budget,
            tester_cpu_milli,
            tester_memory_bytes,
            tester_pids_max,
            harmony_policy,
            policy_task_type,
            harmony_auto_evolve: auto_evolve,
            harmony_auto_promote_canary: auto_promote_canary,
            tenant_id,
            http_admission_ms: job["admission_timings"]["http_admission_ms"]
                .as_f64()
                .unwrap_or(http_admission_ms),
            blocking_queue_ms: job["admission_timings"]["blocking_queue_ms"]
                .as_f64()
                .unwrap_or(blocking_queue_ms),
            deadline,
            deadline_duration,
            submitted_at,
        };

        let inner = Arc::clone(&self.inner);
        let finished = Arc::new(AtomicBool::new(false));
        let completion = CompletionNotice {
            finished: Arc::clone(&finished),
            queue_ready: Arc::clone(&inner.queue_ready),
        };
        let handle = self.runtime.spawn(async move {
            let _completion = completion;
            let result = inner
                .run(&mut job, workers, resume, proposer, slot_index, exec_cfg)
                .await;
            if let Err(error) = result {
                job["status"] = json!(if error == "工程任务已超过截止时间" {
                    job["deadline_met"] = json!(false);
                    "expired"
                } else if resume
                    || !inner.available.load(Ordering::Acquire)
                    || error.starts_with("注入中断点：")
                {
                    "interrupted"
                } else {
                    "failed"
                });
                job["error"] = json!(error);
            }
            // The workflow and the ZIP precede the publication receipt. Only
            // the terminal job can attest to the complete server-side operation.
            finish_deadline(&mut job, deadline, Instant::now());
            job["finished"] = json!(now());
            if let Some(timings) = job
                .get_mut("stage_timings_ms")
                .and_then(Value::as_object_mut)
            {
                let prev = timings
                    .get("wal_write_ms")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                timings.insert(
                    "wal_write_ms".to_owned(),
                    json!(((prev + initial_wal_ms) * 1000.0).round() / 1000.0),
                );
            }
            let persist_inner = Arc::clone(&inner);
            let persist_job = job.clone();
            let persisted =
                tokio::task::spawn_blocking(move || persist_inner.persist(&persist_job))
                    .await
                    .map_err(|_| io::Error::other("persist task panicked"))
                    .and_then(|res| res);
            if persisted.is_err() {
                eprintln!("aiosd: failed to persist engineering result");
                return;
            }
            if job["status"] == "succeeded" {
                if let Some(id) = job["id"].as_str().map(str::to_owned) {
                    let round2_used = job["round2_used"] == true;
                    let cleanup_inner = Arc::clone(&inner);
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = cleanup_inner.engine.checkpoint_store().purge_workflow(&id);
                        if !round2_used {
                            let _ = fs::remove_file(
                                RoundTwoLedger::for_job(&cleanup_inner.jobs_root, &id).0,
                            );
                        }
                    })
                    .await;
                }
            }
        });
        active[slot_index] = Some(ActiveJob {
            forecast,
            id: id.clone(),
            handle,
            finished,
        });
        Reply::json(200, json!({"id": id}))
    }

    pub fn status(&self, id: &str) -> Option<Value> {
        if id.len() != 32
            || !id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
        let mut job = self.inner.jobs.read_console_job(id).ok()?;
        if job["native_offline_engineering"] != true && job["native_online_engineering"] != true {
            return None;
        }
        if job["status"] == "interrupted" && job["finished"].is_null() {
            let is_running = self
                .active
                .read()
                .iter()
                .flatten()
                .any(|job| job.id == id && !job.finished.load(Ordering::Acquire));
            if is_running {
                job["status"] = json!("running");
                job["deadline_met"] = Value::Null;
                if let Some(graph) = self.inner.engine.graph(id) {
                    job["graph"] = json!(graph.nodes);
                    job["states"] = Value::Object(
                        graph
                            .nodes
                            .iter()
                            .map(|node| (node.id.clone(), json!(node.state)))
                            .collect(),
                    );
                }
            }
        }
        Some(job)
    }

    pub fn stop(&self) {
        self.inner.available.store(false, Ordering::Release);
        self.wake_dispatcher();
        if let Some(dispatcher) = self.dispatcher.lock().take() {
            let _ = dispatcher.join();
        }
        let handles: Vec<_> = self
            .active
            .write()
            .iter_mut()
            .filter_map(|slot| slot.take().map(|job| job.handle))
            .collect();
        self.runtime.block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
        });
    }
}

impl Drop for NativeEngineering {
    fn drop(&mut self) {
        self.wake_dispatcher();
    }
}

fn plan(online: bool, cfg: &JobExecutionConfig) -> Vec<DagNodeSpec> {
    let prefix = cfg.spec.id;
    [
        (
            "baseline",
            format!("{prefix}_baseline_agent"),
            &[][..],
            true,
        ),
        (
            "diagnose",
            format!("{prefix}_analyst_agent"),
            &["baseline"][..],
            false,
        ),
        (
            "audit",
            format!("{prefix}_auditor_agent"),
            &["baseline"][..],
            false,
        ),
        (
            "patch",
            format!("{prefix}_patcher_agent"),
            &["diagnose"][..],
            false,
        ),
        (
            "verify",
            format!("{prefix}_tester_agent"),
            &["patch"][..],
            true,
        ),
        (
            "review",
            format!("{prefix}_reviewer_agent"),
            &["baseline", "audit", "verify"][..],
            false,
        ),
    ]
    .into_iter()
    .map(|(id, agent, deps, worker)| {
        let mut task = DagNodeSpec::new(id);
        task.agent = Some(agent);
        task.depends_on = deps
            .iter()
            .map(|dependency| (*dependency).to_owned())
            .collect();
        task.resources = if worker {
            TaskResourceSpec {
                cpu_milli: cfg.tester_cpu_milli,
                memory_bytes: cfg.tester_memory_bytes,
                pids: cfg.tester_pids_max,
            }
        } else {
            TaskResourceSpec {
                cpu_milli: 50,
                memory_bytes: 16 * 1024 * 1024,
                pids: 1,
            }
        };
        if id == "patch" {
            task.query_data = Some(if online {
                json!({
                    "project": cfg.spec.id,
                    "budget_reservation_calls": cfg.max_calls,
                    "budget_reservation_output_tokens": cfg.max_output_tokens,
                })
            } else {
                json!({
                    "project": cfg.spec.id,
                    "fixture_sha256": digest(cfg.spec.offline_patch.as_bytes()),
                })
            });
        }
        task
    })
    .collect()
}

fn combine_usage(first: Option<&Value>, second: Option<&Value>) -> Value {
    match (
        first.filter(|v| v.is_object()),
        second.filter(|v| v.is_object()),
    ) {
        (None, None) => Value::Null,
        (Some(a), None) => a.clone(),
        (None, Some(b)) => b.clone(),
        (Some(a), Some(b)) => {
            let sum_opt = |k: &str| match (a[k].as_u64(), b[k].as_u64()) {
                (Some(x), Some(y)) => x.checked_add(y),
                (Some(x), None) => Some(x),
                (None, Some(y)) => Some(y),
                (None, None) => None,
            };
            json!({
                "input_tokens": sum_opt("input_tokens"),
                "output_tokens": sum_opt("output_tokens"),
                "total_tokens": sum_opt("total_tokens"),
            })
        }
    }
}

fn has_complete_usage(usage: &Value) -> bool {
    ["input_tokens", "output_tokens", "total_tokens"]
        .iter()
        .all(|&field| usage[field].as_u64().is_some())
}

// Each attempt has its own cgroup. Report a complete sum or no observation.
fn counter_total(receipts: &[Value], file: &str, key: &str) -> Option<u64> {
    if receipts.is_empty() {
        return None;
    }
    receipts.iter().try_fold(0u64, |sum, receipt| {
        let raw = receipt["usage"][file].as_str()?;
        let count = raw.lines().find_map(|line| {
            let (name, value) = line.split_once(' ')?;
            (name == key)
                .then(|| value.trim().parse::<u64>().ok())
                .flatten()
        })?;
        sum.checked_add(count)
    })
}

fn peak_worker_memory(receipts: &[Value]) -> Option<u64> {
    receipts
        .iter()
        .map(|r| {
            r["usage"]["memory.peak"]
                .as_str()?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .collect::<Option<Vec<_>>>()?
        .into_iter()
        .max()
}

/// Persist an external effect boundary separately from the completed first DAG.
struct RoundTwoLedger(PathBuf);

impl RoundTwoLedger {
    fn for_job(jobs_root: &Path, id: &str) -> Self {
        Self(jobs_root.join(format!("{id}_round_two.wal")))
    }

    fn read(&self) -> io::Result<Option<Value>> {
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = match options.open(&self.0) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("Invalid round two ledger"));
        }
        let mut bytes = Vec::new();
        file.take(1024 * 1024 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > 1024 * 1024 {
            return Err(io::Error::other("Oversize round two ledger"));
        }
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    fn write_full(
        &self,
        phase: &str,
        proposal: &Value,
        verification: Option<&Value>,
        artifact: Option<&Value>,
    ) -> io::Result<()> {
        let parent = self
            .0
            .parent()
            .ok_or_else(|| io::Error::other("Missing ledger directory"))?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        let record = json!({
            "phase": phase, "proposal": proposal, "verification": verification, "artifact": artifact,
        });
        if optimization_enabled("B4") {
            // Serde emits many small writes. Coalesce them before the same
            // file and directory fsyncs, including the publication intent.
            let mut writer = io::BufWriter::new(tmp.as_file_mut());
            serde_json::to_writer(&mut writer, &record)?;
            writer.flush()?;
        } else {
            serde_json::to_writer(tmp.as_file_mut(), &record)?;
        }
        tmp.as_file().sync_all()?;
        tmp.persist(&self.0)?;
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn write(&self, phase: &str, proposal: &Value, verification: Option<&Value>) -> io::Result<()> {
        self.write_full(phase, proposal, verification, None)
    }
}

fn should_trigger_fault(job_id: &str, point: &str) -> bool {
    let Ok(target) = std::env::var("AIOS_TEST_FAULT_POINT") else {
        return false;
    };
    if target != point {
        return false;
    }
    if let Ok(dir) = std::env::var("AIOS_TEST_FAULT_ONCE_DIR") {
        let marker_dir = PathBuf::from(dir);
        let _ = fs::create_dir_all(&marker_dir);
        let marker = marker_dir.join(format!("{job_id}_{point}.tripped"));
        if marker.exists() {
            return false;
        }
        let _ = fs::write(&marker, b"tripped\n");
    }
    true
}

fn round_ms(ms: f64) -> f64 {
    (ms * 1000.0).round() / 1000.0
}

fn classify_proposal_failure(proposal: &Value) -> &'static str {
    if proposal["error"].is_null() {
        return "none";
    }
    match proposal["model_failure_kind"].as_str().unwrap_or("") {
        "output_truncated" => "model_truncated",
        "invalid_patch" => "patch_format_error",
        _ => "model_uncertain",
    }
}

fn is_retryable_failure_class(failure_class: &str) -> bool {
    matches!(failure_class, "patch_format_error" | "test_failure")
}

fn estimate_tokens_from_bytes(bytes: u64) -> u64 {
    if bytes == 0 {
        0
    } else {
        bytes.div_ceil(4).max(1)
    }
}

fn build_token_accounting(
    p1: &Value,
    p2: Option<&Value>,
    r1_tests_passed: bool,
    accepted: bool,
) -> Value {
    let mut actual_in = 0_u64;
    let mut actual_out = 0_u64;
    let mut actual_total = 0_u64;
    let mut calls_with_usage = 0_u64;
    let mut missing_usage_calls = 0_u64;
    let mut est_in = 0_u64;
    let mut est_out = 0_u64;
    let mut est_total = 0_u64;
    let mut failed_calls = 0_u64;
    let mut failed_in = 0_u64;
    let mut failed_out = 0_u64;
    let mut failed_total = 0_u64;

    let attempts: Vec<(&Value, bool)> = match p2 {
        Some(second) => vec![
            (p1, r1_tests_passed && p1["error"].is_null()),
            (second, accepted && second["error"].is_null()),
        ],
        None => vec![(p1, accepted && p1["error"].is_null())],
    };

    for (prop, succeeded) in attempts {
        let calls = prop["model_calls"].as_u64().unwrap_or(0);
        if calls == 0 {
            continue;
        }
        let u = &prop["model_usage"];
        let u_in = u["input_tokens"].as_u64();
        let u_out = u["output_tokens"].as_u64();
        let (c_in, c_out, c_tot) = if let (Some(i), Some(o)) = (u_in, u_out) {
            let t = u["total_tokens"].as_u64().unwrap_or(i + o);
            actual_in += i;
            actual_out += o;
            actual_total += t;
            calls_with_usage += 1;
            (i, o, t)
        } else {
            missing_usage_calls += 1;
            let p_bytes = prop["prompt_utf8_bytes"].as_u64().unwrap_or(0);
            let r_bytes = prop["response_utf8_bytes"].as_u64().unwrap_or(0);
            let ei = u_in.unwrap_or_else(|| estimate_tokens_from_bytes(p_bytes));
            let eo = u_out.unwrap_or_else(|| estimate_tokens_from_bytes(r_bytes));
            let et = u["total_tokens"].as_u64().unwrap_or(ei + eo);
            est_in += ei;
            est_out += eo;
            est_total += et;
            (ei, eo, et)
        };
        if !succeeded {
            failed_calls += calls;
            failed_in += c_in;
            failed_out += c_out;
            failed_total += c_tot;
        }
    }

    let combined_in = actual_in + est_in;
    let combined_out = actual_out + est_out;
    let combined_tot = actual_total + est_total;
    let cost_rmb = ((combined_in as f64) * 2.0 / 1_000_000.0
        + (combined_out as f64) * 8.0 / 1_000_000.0 * 10000.0)
        / 1.0; // keep full calculation clean below
    let _ = cost_rmb;
    let est_cost_rmb = (((combined_in as f64) * 2.0 / 1_000_000.0
        + (combined_out as f64) * 8.0 / 1_000_000.0)
        * 1_000_000.0)
        .round()
        / 1_000_000.0;

    json!({
        "provider_actual": {
            "input_tokens": actual_in,
            "output_tokens": actual_out,
            "total_tokens": actual_total,
            "calls_with_usage": calls_with_usage,
        },
        "missing_usage_calls": missing_usage_calls,
        "estimated_for_missing": {
            "input_tokens": est_in,
            "output_tokens": est_out,
            "total_tokens": est_total,
            "method": "utf8_bytes_div_4",
        },
        "combined_total": {
            "input_tokens": combined_in,
            "output_tokens": combined_out,
            "total_tokens": combined_tot,
        },
        "failed_attempt_calls": failed_calls,
        "failed_attempt_tokens": {
            "input_tokens": failed_in,
            "output_tokens": failed_out,
            "total_tokens": failed_total,
        },
        "pricing_rmb_per_1m": {
            "input": 2.0,
            "output": 8.0,
        },
        "estimated_cost_rmb": est_cost_rmb,
    })
}

fn average_output_tokens(usage: &Value, calls: u64, reported: u64) -> Option<f64> {
    if calls == 0 || calls != reported {
        return None;
    }
    Some(usage["output_tokens"].as_u64()? as f64 / calls as f64)
}

impl Inner {
    fn persist(&self, job: &Value) -> io::Result<()> {
        self.jobs.save(job)?;
        if let Some(id) = job["id"].as_str() {
            let _ = self.job_changes.send(id.to_owned());
        }
        Ok(())
    }

    fn pressure_sample(&self) -> PsiMetrics {
        let mut previous = self.pressure.lock();
        if let Some((stamp, sample)) = previous.as_ref() {
            if stamp.elapsed() < PSI_SAMPLE_INTERVAL {
                return sample.clone();
            }
        }
        let manager = self.worker.cgroup_manager();
        let thresholds = PsiThresholds::default();
        let sample = match manager.root() {
            Some(root) => aios_cgroup::sample_cgroup_pressure(root, &thresholds),
            None => aios_cgroup::sample_host_pressure(&thresholds),
        };
        *previous = Some((Instant::now(), sample.clone()));
        drop(previous);
        if let Some(runtime_psi) = &self.runtime_psi {
            self.drf.set_psi_trigger_active(runtime_psi.active());
        }
        let _ = self.drf.apply_psi_feedback(&sample);
        sample
    }

    async fn run(
        self: &Arc<Self>,
        job: &mut Value,
        workers: usize,
        resume: bool,
        proposer: Option<ProposePatch>,
        slot: usize,
        cfg: JobExecutionConfig,
    ) -> Result<(), &'static str> {
        let id = job["id"].as_str().unwrap_or_default().to_owned();
        let online = proposer.is_some();
        let mut tasks = plan(online, &cfg);
        let signature = compute_plan_signature(&tasks).map_err(|_| "无法校验工程计划")?;
        if resume {
            self.reconcile(&id, &signature, online)?;
        }
        // Keep the persisted plan identity stable across upgrades. Internal receipts
        // and source files are lossless; only the query sent to a model is compacted.
        for task in &mut tasks {
            task.context_byte_budget = Some(MAX_ENGINEERING_CONTEXT_BYTES);
        }

        if let (Some(mgr), Some(policy)) = (&self.harmony, &cfg.harmony_policy) {
            if policy.is_canary {
                let effective =
                    ParetoArchive::expected_effective_policy(&policy.general, &policy.env);
                let _ = mgr.begin_canary_run(
                    &id,
                    &cfg.policy_task_type,
                    &policy.candidate_id,
                    &policy.policy_signature(),
                    &effective,
                    &cfg.tenant_id,
                );
            }
        }

        let run_started = Instant::now();
        self.pressure_sample();
        let timing = Arc::new(StageTiming::default());
        // Only verified starter fixtures are reusable, scoped to one tenant.
        // Every proposed patch still enters its own isolated verifier and produces fresh receipts.
        let fixture = if (online
            || (cfg.spec.id == ORDER_PROJECT
                && optimization_enabled("B5")
                && optimization_enabled("B5_STARTER")))
            && !resume
            && job["admission_request"].is_object()
            && cfg.harmony_policy.is_none()
        {
            let key = (cfg.tenant_id.clone(), cfg.spec.id);
            let mut fixtures = self.fixtures.lock();
            if fixtures.len() < FIXTURE_CACHE_CAPACITY || fixtures.contains_key(&key) {
                Some(Arc::clone(fixtures.entry(key).or_default()))
            } else {
                None
            }
        } else {
            None
        };
        let cfg_arc = Arc::new(cfg.clone());
        let executor = Arc::new(EngineeringExecutor {
            worker: self.worker.clone(),
            proposer: proposer.clone(),
            lane: Arc::clone(&self.model_lane),
            config: Arc::clone(&cfg_arc),
            slot,
            fixture,
            timing: Arc::clone(&timing),
        });
        let engine = self
            .engine
            .clone()
            .with_context_hook(Arc::new(ScopedContext {
                store: Arc::clone(&self.context),
                scope: id.clone(),
                mailbox: Mailboxes::new(true),
                secret: uuid::Uuid::new_v4(),
                metrics: Arc::clone(&self.ipc_metrics),
            }));

        let (report, checkpoint_syncs) = measure_syncs(engine.run_workflow(
            &id,
            tasks,
            WorkflowRunOptions {
                resume,
                plan_signature: Some(signature),
                max_workers: workers,
                byte_budget_per_dep: cfg.context_byte_budget as usize,
                admission_timeout: Duration::from_secs(5),
                strategy: SchedulingStrategy::CriticalPath,
                deadline: cfg.deadline_duration,
                submitted_at: cfg.submitted_at,
                replayable_tasks: &["diagnose", "audit", "review"],
                ..WorkflowRunOptions::default()
            },
            executor,
        ))
        .await;
        let report = report.map_err(|err| {
            if err.contains("工程任务已超过截止时间") || cfg.remaining().is_err() {
                "工程任务已超过截止时间"
            } else {
                "工程工作流未完成；请核对检查点"
            }
        })?;

        job["states"] = json!(report.states);
        job["attempts"] = json!(report.attempts);
        job["context_refs"] = json!(report.context_refs);
        job["strategy"] = json!(report.strategy);
        job["workflow_deadline_met"] = json!(report.deadline_met);
        job["submission_delay_ms"] = json!(report.submission_delay_ms);
        job["workflow_latency_ms"] = json!(report.latency_ms);
        job["events"] = json!(report.events);
        job["graph"] = json!(report.graph.nodes);

        let baseline = report.results.get("baseline").cloned().unwrap_or_default();
        let mut checked = report.results.get("verify").cloned().unwrap_or_default();
        let mut round2_used = false;
        let mut round2_proposal: Option<Value> = None;
        let mut extra_wal_us: u64 = 0;
        let mut reused_nodes: Vec<&'static str> = Vec::new();
        let mut zip_publish_count: u64 = 0;

        let p1_init = report.results.get("patch").cloned().unwrap_or_default();
        let r1_failure_class = if !p1_init["error"].is_null() {
            classify_proposal_failure(&p1_init)
        } else if checked["failure_class"].as_str() == Some("patch_format_error") {
            "patch_format_error"
        } else if checked["success"] != true {
            "test_failure"
        } else {
            "none"
        };
        let r1_verify_ran = report
            .states
            .get("verify")
            .is_some_and(|s| s == "succeeded");
        let r1_tests_passed = r1_verify_ran && checked["success"] == true;
        let r1_confirmed_completed = !online
            || (p1_init["model_status_code"].as_u64() == Some(200)
                && p1_init["model_finish_reason"].as_str() == Some("stop"));

        let ledger = RoundTwoLedger::for_job(&self.jobs_root, &id);
        let prior = ledger
            .read()
            .map_err(|_| "第二轮日志无法读取，已暂停恢复")?;

        if online
            && cfg.allow_repair_round_2
            && cfg.max_calls >= 2
            && cfg.max_patch_rounds >= 2
            && r1_confirmed_completed
            && !r1_tests_passed
            && is_retryable_failure_class(r1_failure_class)
        {
            if let Some(ref p_fn) = proposer {
                if resume && job["round_two_ledger"] != 1 {
                    return Err("旧任务没有第二轮回执，已暂停恢复");
                }
                let p2 = match prior.as_ref().and_then(|r| r["phase"].as_str()) {
                    Some("proposed" | "verified" | "publication_ready" | "published") => {
                        reused_nodes.push("patch_round_2");
                        prior.as_ref().unwrap()["proposal"].clone()
                    }
                    Some(_) => return Err("第二轮模型或 Worker 状态未知，已暂停恢复"),
                    None if prior.is_some() => return Err("第二轮日志格式无效"),
                    None => {
                        let _r2_lease = model_lease(Arc::clone(&self.model_lane), &cfg).await?;
                        cfg.remaining()?;
                        let query2 = bound_model_context(
                            build_round2_query(
                                &cfg,
                                &baseline,
                                &p1_init,
                                &checked,
                                r1_failure_class,
                            ),
                            cfg.context_byte_budget as usize,
                        )
                        .map_err(|_| "第二轮工程模型上下文格式无效")?;
                        let w0 = Instant::now();
                        ledger
                            .write("proposal_pending", &Value::Null, None)
                            .map_err(|_| "无法持久化第二轮模型意图")?;
                        extra_wal_us += w0.elapsed().as_micros() as u64;
                        let p2 = tokio::task::spawn_blocking({
                            let p_fn = p_fn.clone();
                            let agent = format!("{}_patcher_agent", cfg.spec.id);
                            move || propose_online(&p_fn, &agent, &query2, cfg.spec.multi_file)
                        })
                        .await
                        .map_err(|_| "第二轮修复异常结束")?;
                        let w1 = Instant::now();
                        ledger
                            .write("proposed", &p2, None)
                            .map_err(|_| "无法持久化第二轮模型回执")?;
                        extra_wal_us += w1.elapsed().as_micros() as u64;
                        if should_trigger_fault(&id, "after_patch_round_2") {
                            return Err("注入中断点：第二轮补丁生成后模拟进程中断");
                        }
                        p2
                    }
                };
                round2_used = true;
                round2_proposal = Some(p2.clone());
                if p2["error"].is_null() {
                    let verify_task = {
                        let mut t = DagNodeSpec::new("verify_round_2");
                        t.agent = Some(format!("{}_tester_agent", cfg.spec.id));
                        t.resources = TaskResourceSpec {
                            cpu_milli: cfg.tester_cpu_milli,
                            memory_bytes: cfg.tester_memory_bytes,
                            pids: cfg.tester_pids_max,
                        };
                        t
                    };
                    let verify_params = if cfg.spec.multi_file {
                        json!({"project": cfg.spec.id, "files": p2["files"]})
                    } else {
                        json!({"project": cfg.spec.id, "source": p2["source"]})
                    };
                    let w2_res = if prior.as_ref().is_some_and(|r| {
                        matches!(
                            r["phase"].as_str(),
                            Some("verified" | "publication_ready" | "published")
                        )
                    }) {
                        reused_nodes.push("verify_round_2");
                        Ok(prior.as_ref().unwrap()["verification"].clone())
                    } else {
                        let w0 = Instant::now();
                        ledger
                            .write("verify_pending", &p2, None)
                            .map_err(|_| "无法持久化第二轮 Worker 意图")?;
                        extra_wal_us += w0.elapsed().as_micros() as u64;
                        let executed = tokio::task::spawn_blocking({
                            let worker = self.worker.clone();
                            let timeout_s = cfg.worker_budget()?;
                            move || {
                                run_check(
                                    &worker,
                                    &verify_task,
                                    slot,
                                    Operation::ProjectPatchCheck,
                                    verify_params,
                                    timeout_s,
                                )
                            }
                        })
                        .await
                        .map_err(|_| "第二轮独立测试异常结束")?;
                        if let Ok(ref output) = executed {
                            let w1 = Instant::now();
                            ledger
                                .write("verified", &p2, Some(output))
                                .map_err(|_| "无法持久化第二轮 Worker 回执")?;
                            extra_wal_us += w1.elapsed().as_micros() as u64;
                            if should_trigger_fault(&id, "after_verify_round_2") {
                                return Err("注入中断点：第二轮独立测试后模拟进程中断");
                            }
                        }
                        executed
                    };
                    if let Ok(v2) = w2_res {
                        checked = v2;
                        let audit = report.results.get("audit").cloned().unwrap_or_default();
                        let review_ok =
                            verify_checked(&baseline, &audit, &checked, cfg.spec).is_ok();
                        job["states"]["verify_round_2"] = json!("succeeded");
                        job["states"]["patch_round_2"] = json!("succeeded");
                        job["states"]["review"] =
                            json!(if review_ok { "succeeded" } else { "failed" });
                    }
                }
            }
        }

        let mut trunc_count: u64 = 0;
        let mut last_patch_error: Option<String> = None;
        let mut model_inflight_ms = 0.0_f64;

        if online {
            let p1 = p1_init.clone();
            let mut total_calls = p1["model_calls"].as_u64().unwrap_or(0);
            let mut total_usage = p1["model_usage"].clone();
            let mut usage_reports = u64::from(has_complete_usage(&total_usage));
            model_inflight_ms += p1["model_inflight_ms"].as_f64().unwrap_or(0.0);
            if p1["truncation_502"] == true {
                trunc_count += 1;
            }
            let mut last_status_code = p1.get("model_status_code").cloned();
            let mut last_finish_reason = p1.get("model_finish_reason").cloned();
            let mut last_returned_model = p1.get("model_returned_model").cloned();
            let mut last_failure_kind = p1.get("model_failure_kind").cloned();
            if let Some(err) = p1["error"].as_str() {
                last_patch_error = Some(err.to_owned());
            }
            if let Some(ref p2) = round2_proposal {
                total_calls += p2["model_calls"].as_u64().unwrap_or(0);
                usage_reports += u64::from(has_complete_usage(&p2["model_usage"]));
                total_usage = combine_usage(Some(&total_usage), Some(&p2["model_usage"]));
                model_inflight_ms += p2["model_inflight_ms"].as_f64().unwrap_or(0.0);
                if p2["truncation_502"] == true {
                    trunc_count += 1;
                }
                last_status_code = p2.get("model_status_code").cloned();
                last_finish_reason = p2.get("model_finish_reason").cloned();
                last_returned_model = p2.get("model_returned_model").cloned();
                last_failure_kind = p2.get("model_failure_kind").cloned();
                last_patch_error = p2["error"].as_str().map(str::to_owned);
            }
            let r2_failure_class = round2_proposal.as_ref().map(|p2| {
                if !p2["error"].is_null() {
                    classify_proposal_failure(p2)
                } else if checked["failure_class"].as_str() == Some("patch_format_error") {
                    "patch_format_error"
                } else if checked["success"] != true {
                    "test_failure"
                } else {
                    "none"
                }
            });
            let final_failure_class = r2_failure_class.unwrap_or(r1_failure_class);
            job["model_calls"] = json!(total_calls);
            job["model_usage_reported_calls"] = json!(usage_reports);
            job["model_usage_complete"] = json!(
                total_calls > 0 && total_calls == usage_reports && has_complete_usage(&total_usage)
            );
            job["model_usage"] = total_usage;
            job["model_prompt_sha256"] = p1["model_prompt_sha256"].clone();
            job["model_status_code"] = last_status_code.unwrap_or(Value::Null);
            job["model_finish_reason"] = last_finish_reason.unwrap_or(Value::Null);
            job["model_returned_model"] = last_returned_model.unwrap_or(Value::Null);
            job["model_failure_kind"] = last_failure_kind.unwrap_or(Value::Null);
            job["failure_class"] = json!(final_failure_class);
            job["r1_failure_class"] = json!(r1_failure_class);
            if let Some(fc2) = r2_failure_class {
                job["r2_failure_class"] = json!(fc2);
            }
            job["truncation_502_count"] = json!(trunc_count);
            job["round2_used"] = json!(round2_used);
        }

        let review_succeeded = if round2_used {
            job["states"]["review"] == "succeeded"
        } else {
            report
                .states
                .get("review")
                .is_some_and(|state| state == "succeeded")
        };

        let mut phases: Vec<Value> = [
            ("原始失败", "baseline", &baseline["public"]),
            ("缺陷诊断", "diagnose", &Value::Null),
            ("标准测试哈希审计", "audit", &Value::Null),
            (if online { "模型生成补丁" } else { "应用固定补丁" }, "patch", &Value::Null),
            ("独立公开测试", "verify", &checked["public"]),
            ("保留测试与源码哈希复核", "review", &checked["heldout"]),
        ]
        .into_iter()
        .map(|(label, name, results)| {
            json!({
                "label": label,
                "id": name,
                "status": job["states"].get(name).unwrap_or(&Value::Null),
                "results": results,
                "agent": report.graph.nodes.iter().find(|node| node.id == name).map(|node| &node.agent),
                "error": report.results.get(name).and_then(|result| result["error"].as_str()),
            })
        })
        .collect();
        if round2_used {
            phases.push(json!({
                "label": "第二轮反馈修复与独立复测",
                "id": "verify_round_2",
                "status": job["states"].get("verify_round_2").cloned().unwrap_or(json!("failed")),
                "results": &checked["public"],
                "agent": format!("{}_tester_agent", cfg.spec.id),
                "error": last_patch_error,
            }));
        }

        let raw_receipts: Vec<Value> = [&baseline, &checked]
            .into_iter()
            .filter_map(|run| {
                let receipt = &run["worker_receipt"];
                receipt.is_object().then(|| receipt.clone())
            })
            .collect();

        let telemetry_rows: Vec<Value> = raw_receipts
            .iter()
            .filter_map(|receipt| {
                Some(json!({
                    "agent_id": receipt["agent"].as_str()?,
                    "state": "reclaimed",
                    "last_pid": receipt["pid"],
                    "cgroup_path": receipt["cgroup_path"],
                    "enforcement": receipt["enforcement"],
                    "cpu_milli_limit": cfg.tester_cpu_milli,
                    "memory_bytes_limit": cfg.tester_memory_bytes,
                    "model_calls_used": 0,
                }))
            })
            .collect();

        let tests_intact = if cfg.spec.multi_file {
            checked["tests_intact"].clone()
        } else {
            json!(true)
        };
        job["engineering"] = json!({
            "title": if online { cfg.spec.title_online } else { cfg.spec.title_offline },
            "file": cfg.spec.display_file,
            "multi_file": cfg.spec.multi_file,
            "accepted": false,
            "phases": phases,
            "original_source": baseline["source"],
            "patched_source": checked["source"],
            "unified_diff": checked["unified_diff"],
        });
        job["agent_telemetry"] = json!(telemetry_rows);
        job["performance"] = json!({
            "workflow_sync": checkpoint_syncs,
            "baseline_reused": baseline["fixture_reused"] == true,
            "model_slot_wait_ms": online.then(|| timing.model_wait_us.load(Ordering::Relaxed) as f64 / 1000.0),
            "model_call_ms": online.then(|| timing.model_call_us.load(Ordering::Relaxed) as f64 / 1000.0),
            "baseline_worker": baseline["worker_timing"],
            "baseline_evaluator": baseline["evaluator_timing"],
            "baseline_worker_cpu": baseline["worker_receipt"]["usage"]["cpu.stat"],
            "verify_worker": checked["worker_timing"],
            "verify_evaluator": checked["evaluator_timing"],
            "verify_worker_cpu": checked["worker_receipt"]["usage"]["cpu.stat"],
            "tester_limits": {
                "cpu_milli": cfg.tester_cpu_milli,
                "memory_bytes": cfg.tester_memory_bytes,
                "pids_max": cfg.tester_pids_max,
            },
        });
        job["results"] = json!({
            "baseline": baseline["public"],
            "public": checked["public"],
            "heldout": checked["heldout"],
            "tests_intact": tests_intact,
        });

        let accepted = review_succeeded && checked["success"] == true;
        let mut zip_publish_ms = 0.0_f64;
        if accepted {
            if should_trigger_fault(&id, "before_publish_zip") {
                return Err("注入中断点：交付打包前模拟进程中断");
            }
            let execution_evidence = build_execution_evidence(
                &id,
                cfg.spec,
                &checked,
                &raw_receipts,
                &p1_init,
                round2_proposal.as_ref(),
                resume,
                job["strategy"].clone(),
                job["workflow_deadline_met"].clone(),
                job["context_refs"].clone(),
            )?;
            let reused_artifact = prior
                .as_ref()
                .filter(|r| matches!(r["phase"].as_str(), Some("publication_ready" | "published")))
                .and_then(|r| r.get("artifact"))
                .filter(|a| a.is_object())
                .cloned();
            let source_sha = checked["source_sha256"]
                .as_str()
                .ok_or("缺少已验证源码哈希")?;
            let dest = self.jobs_root.join(format!("{id}_delivery.zip"));
            let recover_started = Instant::now();
            let saved = reused_artifact
                .map(|artifact| recover_delivery(&dest, artifact, source_sha, cfg.spec.multi_file))
                .transpose()
                .map_err(|_| "未能确认已发布交付包的完整性")?
                .flatten();
            let mut artifact = if let Some(mut artifact) = saved {
                reused_nodes.push("publish_delivery");
                // Old WAL timings describe a previous attempt and are not
                // charged to this one. Preserve them separately for audit.
                job["performance"]["original_artifact"] = artifact["timing"].take();
                artifact["timing"] =
                    json!({"recovery_us":recover_started.elapsed().as_micros() as u64});
                artifact
            } else {
                let deliver_inner = Arc::clone(self);
                let deliver_id = id.clone();
                let deliver_checked = if optimization_enabled("B4") {
                    checked.take()
                } else {
                    checked.clone()
                };
                let deliver_cfg = cfg.clone();
                let deliver_evidence = execution_evidence;
                let deliver_ledger = RoundTwoLedger::for_job(&self.jobs_root, &id);
                let deliver_proposal = round2_proposal.clone().unwrap_or(Value::Null);
                let (delivered, wal_delta_us, verified) = tokio::task::spawn_blocking(move || {
                    let mut delta_us = 0u64;
                    let artifact = deliver_inner.deliver(
                        &deliver_id,
                        &deliver_checked,
                        &deliver_cfg,
                        slot,
                        Some(&deliver_evidence),
                        |artifact| {
                            let started = Instant::now();
                            deliver_ledger
                                .write_full(
                                    "publication_ready",
                                    &deliver_proposal,
                                    Some(&deliver_checked),
                                    Some(artifact),
                                )
                                .map_err(|_| "无法保存交付包发布意图")?;
                            delta_us += started.elapsed().as_micros() as u64;
                            Ok(())
                        },
                    )?;
                    Ok::<_, &'static str>((artifact, delta_us, deliver_checked))
                })
                .await
                .map_err(|_| "交付打包任务异常结束")??;
                extra_wal_us += wal_delta_us;
                checked = verified;
                zip_publish_count = u64::from(delivered.1);
                delivered.0
            };
            if should_trigger_fault(&id, "after_publish_zip") {
                return Err("注入中断点：交付打包后模拟进程中断");
            }
            let build_us = artifact["timing"]["build_us"].as_u64().unwrap_or(0);
            let publish_us = artifact["timing"]["publish_us"].as_u64().unwrap_or(0);
            zip_publish_ms = (build_us + publish_us) as f64 / 1000.0;
            job["performance"]["artifact"] = artifact["timing"].take();
            artifact["zip_download_url"] = json!(format!("/api/jobs/{id}/download"));
            artifact["readback_verified"] = json!(true);
            job["engineering"]["source_sha256"] = checked["source_sha256"].clone();
            job["engineering"]["artifact"] = artifact;
            job["engineering"]["accepted"] = json!(true);
            job["status"] = json!("succeeded");
        } else {
            job["status"] = json!(if report
                .states
                .values()
                .any(|state| matches!(state.as_str(), "waiting" | "interrupted"))
            {
                "interrupted"
            } else {
                "failed"
            });
            let reason = last_patch_error
                .unwrap_or_else(|| "工程结果未通过原始失败、独立测试和源码校验".to_owned());
            job["error"] = json!(reason);
        }

        if online {
            job["token_accounting"] = build_token_accounting(
                &p1_init,
                round2_proposal.as_ref(),
                r1_tests_passed,
                accepted,
            );
        }
        job["wal_recovery"] = json!({
            "resumed": resume,
            "reused_nodes": reused_nodes,
            "zip_publish_count": zip_publish_count,
            "zip_publication": if job["engineering"]["accepted"] == true {
                Some(if zip_publish_count == 1 { "created" } else { "reused" })
            } else {
                None
            },
        });

        let sum_worker_us = |field: &str| -> u64 {
            [&baseline, &checked]
                .into_iter()
                .map(|r| r["worker_timing"][field].as_u64().unwrap_or(0))
                .sum()
        };
        let worker_exec_ms =
            (sum_worker_us("launch_us") + sum_worker_us("execution_us")) as f64 / 1000.0;
        let worker_reclaim_ms = sum_worker_us("cleanup_us") as f64 / 1000.0;
        let wal_write_ms = (checkpoint_syncs.elapsed_us + extra_wal_us) as f64 / 1000.0;
        let total_job_ms = run_started.elapsed().as_secs_f64() * 1000.0;
        let zip_ms = |name: &str| {
            job["performance"]["artifact"][name]
                .as_u64()
                .map(|us| round_ms(us as f64 / 1000.0))
        };
        job["stage_timings_ms"] = json!({
            "zip_build_ms": zip_ms("build_us"),
            "zip_stage_ms": zip_ms("stage_us"),
            "zip_verify_ms": zip_ms("verify_us"),
            "zip_receipt_ms": zip_ms("receipt_us"),
            "zip_commit_ms": zip_ms("commit_us"),
            "zip_recovery_ms": zip_ms("recovery_us"),
            "http_admission_ms": round_ms(cfg.http_admission_ms),
            "blocking_queue_ms": round_ms(cfg.blocking_queue_ms),
            "model_inflight_ms": round_ms(model_inflight_ms),
            "worker_exec_ms": round_ms(worker_exec_ms),
            "worker_reclaim_ms": round_ms(worker_reclaim_ms),
            "wal_write_ms": round_ms(wal_write_ms),
            "zip_publish_ms": round_ms(zip_publish_ms),
            "total_job_ms": round_ms(total_job_ms),
        });

        let elapsed_s = round_ms(total_job_ms) / 1000.0;
        if let (Some(mgr), Some(policy)) = (&self.harmony, &cfg.harmony_policy) {
            let security_ok = !raw_receipts
                .iter()
                .any(|r| r["reclaimed"] != true || r["security_violation"] == true);
            let calls_n = job["model_calls"].as_u64().unwrap_or(0);
            let reported = job["model_usage_reported_calls"].as_u64().unwrap_or(0);
            let total_out = job["model_usage"]["output_tokens"].as_u64();
            let avg_wait_ms = round_ms(cfg.http_admission_ms + cfg.blocking_queue_ms);
            let mut psi = self.pressure_sample();
            if let Some(watcher) = &self.runtime_psi {
                psi.pressure_level = psi.pressure_level.max(watcher.recent_level());
            }
            let oom_kills = counter_total(&raw_receipts, "memory.events", "oom_kill");
            let hh_tel = json!({
                "elapsed_s": elapsed_s,
                "truncation_502_count": trunc_count,
                "avg_queue_wait_ms": avg_wait_ms,
                "oom_kill_count": oom_kills,
                "nr_throttled": counter_total(&raw_receipts, "cpu.stat", "nr_throttled"),
                "worker_cpu_us": counter_total(&raw_receipts, "cpu.stat", "usage_usec"),
                "peak_memory_bytes": peak_worker_memory(&raw_receipts),
                "worker_resource_source": "cgroup_attempt_receipts",
                "psi": psi,
                "provider_status_code": job["model_status_code"],
                "avg_output_tokens": average_output_tokens(&job["model_usage"], calls_n, reported),
                "total_output_tokens": total_out,
                "model_calls": calls_n,
                "model_usage_reported_calls": reported,
            });
            job["harmony_policy"] = policy.to_value();
            job["harmony_policy_receipt"] = json!({
                "run_id": id,
                "tenant_id": cfg.tenant_id,
                "policy_task_type": cfg.policy_task_type,
                "is_canary": policy.is_canary,
                "policy_signature": policy.policy_signature(),
                "requested": policy.to_value(),
                "effective": ParetoArchive::expected_effective_policy(&policy.general, &policy.env),
                "requested_only": {
                    "cloud_concurrency": {
                        "requested": policy.general.cloud_concurrency,
                        "status": "requested_only",
                        "reason": "single_turn_engineering_dag_runs_sequential_model_calls",
                    }
                },
                "security_ok": security_ok,
                "telemetry": hh_tel,
            });
            if cfg.harmony_auto_evolve || policy.is_canary {
                let tick =
                    cfg.deadline_duration
                        .zip(oom_kills)
                        .and_then(|(deadline, oom_kills)| {
                            self.drf
                                .record_runtime_feedback(RuntimeFeedbackObservation {
                                    task_type: &cfg.policy_task_type,
                                    latency: cfg.submitted_at.unwrap_or(run_started).elapsed(),
                                    deadline,
                                    psi: &psi,
                                    psi_freeze_events: self
                                        .runtime_psi
                                        .as_ref()?
                                        .freeze_events()?,
                                    oom_kills,
                                    group_commit: &engine.checkpoint_store().group_commit_stats(),
                                })
                        });
                let evolution = if let Some(tick) = tick {
                    job["harmony_runtime_feedback"] = json!(tick);
                    mgr.evolve_from_scheduler_feedback(
                        policy,
                        &hh_tel,
                        &tick,
                        accepted,
                        security_ok,
                        &id,
                        &cfg.tenant_id,
                        cfg.harmony_auto_promote_canary,
                    )
                } else {
                    mgr.evolve_from_runtime_feedback(
                        &cfg.policy_task_type,
                        policy,
                        &hh_tel,
                        accepted,
                        security_ok,
                        Some(&id),
                        &cfg.tenant_id,
                        cfg.harmony_auto_promote_canary,
                    )
                };
                if let Ok(evo) = evolution {
                    job["harmony_evolution"] = evo;
                }
            }
        }

        if accepted && should_trigger_fault(&id, "before_final_state") {
            job["engineering"]["accepted"] = json!(false);
            return Err("注入中断点：交付完成后、最终状态落盘前模拟中断");
        }
        Ok(())
    }

    fn reconcile(&self, id: &str, signature: &str, online: bool) -> Result<(), &'static str> {
        let checkpoint = self.engine.checkpoint_store();
        let snapshot = checkpoint
            .load_checkpoint(id)
            .map_err(|_| "无法读取工程检查点")?;
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        if snapshot.plan_signature.as_deref() != Some(signature) {
            return Err("工程计划发生变化，无法恢复旧任务");
        }
        if online
            && snapshot
                .states
                .get("patch")
                .is_some_and(|state| matches!(state.as_str(), "running" | "failed"))
        {
            return Err("上次模型请求可能已计费，无法确认补丁结果，禁止自动重放");
        }
        let pending: Vec<_> = snapshot
            .states
            .iter()
            .filter_map(|(id, state)| (state == "running").then_some(id))
            .collect();
        if pending
            .iter()
            .any(|id| !matches!(id.as_str(), "diagnose" | "audit" | "patch" | "review"))
        {
            return Err("无法确认旧测试进程已退出，已暂停自动恢复");
        }
        for id_in_plan in pending {
            let event =
                json!({"task": id_in_plan, "state": "waiting", "reason": "pure_phase_reconciled"});
            checkpoint
                .append_terminal(
                    id,
                    Some(signature),
                    id_in_plan,
                    TaskState::Waiting,
                    None,
                    None,
                    &event,
                )
                .map_err(|_| "无法保存工程对账记录")?;
        }
        Ok(())
    }

    fn deliver(
        &self,
        id: &str,
        checked: &Value,
        cfg: &JobExecutionConfig,
        slot: usize,
        evidence: Option<&Value>,
        record_artifact: impl FnOnce(&Value) -> Result<(), &'static str>,
    ) -> Result<(Value, bool), &'static str> {
        let spec = cfg.spec;
        let files = if spec.multi_file {
            source_tree(&checked["files"]).map_err(|_| "已验证的源码集合无效")?
        } else {
            let src = checked["source"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("缺少已验证单文件源码")?;
            SourceTree::from([(spec.single_file.to_owned(), src.to_owned())])
        };
        let source_sha256 = checked["source_sha256"]
            .as_str()
            .ok_or("缺少已验证源码哈希")?;
        let tests_intact = if spec.multi_file {
            checked["tests_intact"].as_bool().unwrap_or(false)
        } else {
            true
        };
        let build_started = Instant::now();
        let (bytes, mut metadata) = build_delivery_zip_bytes_with_evidence(
            &DeliveryInput {
                workflow_id: id,
                project: spec.id,
                source_sha256,
                files: &files,
                public_test: Some(public_test_for(spec)),
                unified_diff: checked["unified_diff"].as_str().unwrap_or_default(),
                public: &checked["public"],
                heldout: &checked["heldout"],
                tests_intact,
            },
            spec.multi_file,
            evidence,
        )
        .map_err(|_| "未能生成交付包")?;
        let build_us = build_started.elapsed().as_micros() as u64;
        let destination = self.jobs_root.join(format!("{id}_delivery.zip"));
        let publish_started = Instant::now();
        if bytes.len() > ZIP_LIMIT {
            return Err("交付压缩包超过大小上限");
        }
        let staging_dir =
            std::path::absolute(&self.jobs_root).map_err(|_| "未能准备交付包验证目录")?;
        let mut staged =
            tempfile::NamedTempFile::new_in(staging_dir).map_err(|_| "未能暂存交付压缩包")?;
        staged.write_all(&bytes).map_err(|_| "未能暂存交付压缩包")?;
        let stage_us = publish_started.elapsed().as_micros() as u64;
        let verify_started = Instant::now();
        let receipt = Mutex::new(None);
        let mut zip_timing = Default::default();
        let checked_zip = self
            .worker
            .verify_project_zip_measured(
                &format!("{}_tester_agent_slot_{slot}", spec.id),
                staged.path(),
                Some(ResourceLimits {
                    cpu_milli: cfg.tester_cpu_milli as u32,
                    memory_bytes: cfg.tester_memory_bytes,
                    pids: cfg.tester_pids_max as u32,
                }),
                cfg.remaining()?.as_secs_f64().min(cfg.worker_timeout_s),
                Some(&|record| *receipt.lock() = Some(json!(record))),
                &mut zip_timing,
            )
            .map_err(|_| "交付压缩包解包独立测试未通过")?;
        let verify_us = verify_started.elapsed().as_micros() as u64;
        let receipt = receipt
            .into_inner()
            .filter(|r| r["reclaimed"] == true)
            .ok_or("未确认 ZIP Worker 回收")?;
        if checked_zip["zip_unpacked_test_passed"] != true {
            return Err("未能确认交付压缩包验证与 Worker 回收");
        }
        metadata["zip_unpacked_test_passed"] = json!(true);
        metadata["zip_worker_reclaimed"] = json!(true);
        metadata["zip_worker_receipt"] = receipt;
        if zip_timing.spawn_method.as_deref() == Some("ZygoteOneShot") {
            if checked_zip["executor"] != json!({"pid": 1, "ppid": 0})
                || !checked_zip["sandbox"].is_object()
            {
                return Err("未确认预热 ZIP 复验进程隔离");
            }
            metadata["zip_executor"] = checked_zip["executor"].clone();
            metadata["zip_memory_scope"] = checked_zip["memory_scope"].clone();
            if let Some(mode) = checked_zip.get("template_cow") {
                metadata["zip_template_cow"] = mode.clone();
            }
        }
        metadata["zip_worker_spawn"] = json!(zip_timing.spawn_method);
        metadata["zip_worker_timing"] = json!(zip_timing);
        if let Some(sandbox) = checked_zip.get("sandbox") {
            metadata["zip_sandbox"] = sandbox.clone();
        }
        metadata["timing"] = json!({
            "build_us": build_us,
            "stage_us": stage_us,
            "verify_us": verify_us,
        });
        let receipt_started = Instant::now();
        record_artifact(&metadata)?;
        metadata["timing"]["receipt_us"] = json!(receipt_started.elapsed().as_micros() as u64);
        if should_trigger_fault(id, "after_publication_intent") {
            return Err("注入中断点：交付包发布意图落盘后模拟中断");
        }
        let commit_started = Instant::now();
        let hash = metadata["zip_sha256"].as_str().ok_or("交付包缺少哈希")?;
        let created =
            publish_staged_zip(staged, &destination, hash).map_err(|_| "未能确认交付包落盘完整")?;
        metadata["timing"]["commit_us"] = json!(commit_started.elapsed().as_micros() as u64);
        metadata["timing"]["publish_us"] = json!(publish_started.elapsed().as_micros() as u64);
        Ok((metadata, created))
    }
}

fn public_test_for(spec: ProjectSpec) -> &'static str {
    match spec.id {
        "pricing" => PRICING_PUBLIC_TEST,
        "intervals" => INTERVALS_PUBLIC_TEST,
        "text_normalization" => TEXT_PUBLIC_TEST,
        _ => PUBLIC_TEST,
    }
}

fn execute(
    worker: &ProcessService,
    task: &DagNodeSpec,
    upstream: &BTreeMap<String, Value>,
    proposer: Option<&ProposePatch>,
    slot: usize,
    cfg: &JobExecutionConfig,
) -> Result<Value, String> {
    let failed = || "工程节点缺少经过检查的上游结果".to_owned();
    match task.id.as_str() {
        "baseline" => {
            let result = run_check(
                worker,
                task,
                slot,
                Operation::ProjectTest,
                json!({"project": cfg.spec.id}),
                cfg.worker_budget()?,
            )?;
            let pub_failed = positive(&result["public"]["failed"]).is_some()
                || positive(&result["public"]["errors"]).is_some();
            if result["success"] != false || !pub_failed {
                return Err("未在基线测试中观察到原始断言失败".to_owned());
            }
            if cfg.spec.multi_file
                && (result["tests_intact"] != true || result["public"]["timed_out"] != false)
            {
                return Err("基线测试完整性或超时检查失败".to_owned());
            }
            Ok(result)
        }
        "diagnose" => {
            let baseline = upstream.get("baseline").ok_or_else(failed)?;
            if proposer.is_some() {
                return online_query_with_budget(baseline, cfg.spec, cfg.max_output_tokens)
                    .and_then(|query| bound_model_context(query, cfg.context_byte_budget as usize))
                    .map(|query| query_with_thinking_mode(query, cfg.thinking_mode));
            }
            Ok(json!({"project": cfg.spec.id, "multi_file": cfg.spec.multi_file}))
        }
        "audit" => {
            let baseline = upstream.get("baseline").ok_or_else(failed)?;
            if cfg.spec.multi_file {
                if baseline["test_hashes"]["tests/test_public.py"] != digest(PUBLIC_TEST.as_bytes())
                    || baseline["tests_intact"] != true
                {
                    return Err("标准公开测试与本次执行的测试哈希不一致".to_owned());
                }
                return Ok(json!({"test_hashes": baseline["test_hashes"]}));
            }
            Ok(json!({"source_sha256": baseline["source_sha256"]}))
        }
        "patch" => {
            let diagnosis = upstream.get("diagnose").ok_or_else(failed)?;
            if let Some(proposer) = proposer {
                return Ok(propose_online(
                    proposer,
                    task.agent_name(),
                    diagnosis,
                    cfg.spec.multi_file,
                ));
            }
            serde_json::from_str(cfg.spec.offline_patch).map_err(|_| "固定补丁不可读取".to_owned())
        }
        "verify" => {
            let patch = upstream.get("patch").ok_or_else(failed)?;
            let params = if proposer.is_some() {
                if let Some(error) = patch["error"].as_str() {
                    return Err(error.to_owned());
                }
                if cfg.spec.multi_file {
                    source_tree(&patch["files"])?;
                    json!({"project": cfg.spec.id, "files": patch["files"]})
                } else {
                    let src = patch["source"]
                        .as_str()
                        .filter(|s| !s.is_empty() && s.len() <= 32 * 1024)
                        .ok_or_else(|| "补丁缺少有效的单文件源码".to_owned())?;
                    json!({"project": cfg.spec.id, "source": src})
                }
            } else if cfg.spec.multi_file {
                source_tree(patch)?;
                json!({"project": cfg.spec.id, "files": patch})
            } else {
                let src = patch["source"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| "离线固定补丁格式无效".to_owned())?;
                json!({"project": cfg.spec.id, "source": src})
            };
            run_check(
                worker,
                task,
                slot,
                Operation::ProjectPatchCheck,
                params,
                cfg.worker_budget()?,
            )
        }
        "review" => {
            let baseline = upstream.get("baseline").ok_or_else(failed)?;
            let audit = upstream.get("audit").ok_or_else(failed)?;
            let checked = upstream.get("verify").ok_or_else(failed)?;
            verify_checked(baseline, audit, checked, cfg.spec)?;
            Ok(json!({"verified_source_sha256": checked["source_sha256"]}))
        }
        _ => Err("无法识别工程节点".to_owned()),
    }
}

fn run_check(
    worker: &ProcessService,
    task: &DagNodeSpec,
    slot: usize,
    operation: Operation,
    input: Value,
    worker_timeout_s: f64,
) -> Result<Value, String> {
    let receipt = Mutex::new(None);
    let mut timing = WorkerTiming::default();
    let limits = ResourceLimits {
        cpu_milli: task.resources.cpu_milli as u32,
        memory_bytes: task.resources.memory_bytes,
        pids: task.resources.pids as u32,
    };
    let worker_agent = format!("{}_slot_{slot}", task.agent_name());
    let mut result = worker
        .run_measured(
            &worker_agent,
            operation,
            &input,
            Some(limits),
            worker_timeout_s,
            Some(&|record| {
                *receipt.lock() = Some(json!(record));
            }),
            &mut timing,
        )
        .map_err(|_| "独立测试进程未完成，或未确认资源已回收".to_owned())?;
    let receipt = receipt
        .into_inner()
        .filter(|record| record["reclaimed"] == true)
        .ok_or_else(|| "未收到 Worker 回收确认".to_owned())?;
    if !result.is_object() || !result["project"].is_string() {
        return Err("独立测试结果格式无效".to_owned());
    }
    if result["multi_file"] == true && result["workspace_written"] != true {
        return Err("独立测试结果缺少工作区落盘确认".to_owned());
    }
    result["worker_receipt"] = receipt;
    if let Some(eval) = timing.evaluator.take() {
        result["evaluator_timing"] = eval;
    }
    result["worker_timing"] = json!(timing);
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn build_execution_evidence(
    workflow_id: &str,
    spec: ProjectSpec,
    checked: &Value,
    raw_receipts: &[Value],
    p1: &Value,
    p2: Option<&Value>,
    resumed: bool,
    strategy: Value,
    workflow_deadline_met: Value,
    context_refs: Value,
) -> Result<Value, &'static str> {
    let verified_sha = checked["source_sha256"]
        .as_str()
        .ok_or("缺少已验证源码哈希")?;
    let active_patch = p2.unwrap_or(p1);
    let candidate_sha256 = if spec.multi_file {
        source_tree(&active_patch["files"])
            .or_else(|_| source_tree(active_patch))
            .ok()
            .map(|tree| compute_tree_sha256(&tree))
            .unwrap_or_else(|| verified_sha.to_owned())
    } else {
        active_patch["source"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| digest(s.as_bytes()))
            .unwrap_or_else(|| verified_sha.to_owned())
    };
    let summarize_patch = |patch: &Value| {
        json!({
            "model_calls": patch["model_calls"],
            "model_status_code": patch["model_status_code"],
            "model_finish_reason": patch["model_finish_reason"],
            "model_prompt_sha256": patch["model_prompt_sha256"],
        })
    };
    Ok(json!({
        "schema_version": 1,
        "workflow_id": workflow_id,
        "project": spec.id,
        "verified_source_sha256": verified_sha,
        "candidate_sha256": candidate_sha256,
        "resumed": resumed,
        "strategy": strategy,
        "deadline_met": null,
        "deadline_scope": "pending_publication",
        "workflow_deadline_met": workflow_deadline_met,
        "context_refs": context_refs,
        "verification_workers": raw_receipts,
        "model": {
            "patch": summarize_patch(p1),
            "patch_round_2": p2.map(summarize_patch),
        },
    }))
}

#[allow(dead_code)]
fn online_query(baseline: &Value) -> Result<Value, String> {
    online_query_with_budget(
        baseline,
        project_spec(ORDER_PROJECT).expect("order_service spec"),
        ONLINE_OUTPUT_TOKENS,
    )
}

fn online_query_with_budget(
    baseline: &Value,
    spec: ProjectSpec,
    max_output_tokens: u64,
) -> Result<Value, String> {
    if spec.multi_file {
        let files = source_tree(&baseline["files"])?;
        if baseline["test_hashes"]["tests/test_public.py"] != digest(PUBLIC_TEST.as_bytes()) {
            return Err("公开测试夹具未通过哈希校验".to_owned());
        }
        let payload = json!({
            "project": spec.id,
            "requirements": spec.requirements,
            "files": files,
            "public_tests": PUBLIC_TEST,
            "baseline_public": {
                "failed": baseline["public"]["failed"].as_u64().unwrap_or(0),
                "passed": baseline["public"]["passed"].as_u64().unwrap_or(0),
                "errors": baseline["public"]["errors"].as_u64().unwrap_or(0),
            }
        });
        Ok(json!({
            "action_type": "chat",
            "model": null,
            "temperature": 0,
            "max_new_tokens": max_output_tokens,
            "messages": [
                {"role": "system", "content": ONLINE_SYSTEM},
                {"role": "user", "content": payload.to_string()},
            ],
        }))
    } else {
        let source = baseline["source"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "基线缺少源码".to_owned())?;
        let payload = json!({
            "project": spec.id,
            "file": spec.single_file,
            "requirements": spec.requirements,
            "source": source,
            "baseline_public": sanitize_context_for_model(&baseline["public"]),
        });
        Ok(json!({
            "action_type": "chat",
            "model": null,
            "temperature": 0,
            "max_new_tokens": max_output_tokens,
            "messages": [
                {"role": "system", "content": ONLINE_SINGLE_SYSTEM},
                {"role": "user", "content": payload.to_string()},
            ],
        }))
    }
}

fn bound_model_context(mut query: Value, budget: usize) -> Result<Value, String> {
    let prompt = query["messages"][1]["content"]
        .as_str()
        .ok_or_else(|| "工程模型上下文格式无效".to_owned())?;
    if prompt.len() > budget {
        let view = aios_proto::structural_budget_view("engineering-prompt", prompt, budget, None)
            .map_err(str::to_owned)?;
        query["messages"][1]["content"] = json!(view.content);
    }
    Ok(query)
}

fn build_round2_query(
    cfg: &JobExecutionConfig,
    baseline: &Value,
    prev_proposal: &Value,
    prev_checked: &Value,
    failure_class: &str,
) -> Value {
    let feedback = sanitize_context_for_model(&json!({
        "failure_class": failure_class,
        "format_error": prev_proposal["error"].as_str().or_else(|| prev_checked["format_error"].as_str()),
        "public": prev_checked["public"],
        "failing_count": prev_checked["failing_count"],
        "heldout_passed": prev_checked["heldout"]["success"],
    }));
    let payload = if cfg.spec.multi_file {
        json!({
            "project": cfg.spec.id,
            "requirements": cfg.spec.requirements,
            "previous_files": prev_proposal["files"],
            "public_tests": PUBLIC_TEST,
            "verification_feedback": feedback,
            "baseline_public": baseline["public"],
        })
    } else {
        json!({
            "project": cfg.spec.id,
            "file": cfg.spec.single_file,
            "requirements": cfg.spec.requirements,
            "previous_source": prev_proposal["source"],
            "verification_feedback": feedback,
            "baseline_source": baseline["source"],
        })
    };
    let guidance = if failure_class == "patch_format_error" {
        "上一轮输出违反受控 JSON 或 AST 白名单格式要求（严禁 import/注解/默认参数/循环/try/with/lambda/下划线名称，且必须保留原函数名与参数名）。请严格输出合法 JSON 并修正："
    } else {
        "上一轮补丁未通过独立验证测试，请根据失败反馈逐一修复边界条件并生成完整源码："
    };
    query_with_thinking_mode(
        json!({
            "action_type": "chat",
            "model": null,
            "temperature": 0,
            "max_new_tokens": cfg.max_output_tokens,
            "messages": [
                {"role": "system", "content": if cfg.spec.multi_file { ONLINE_SYSTEM } else { ONLINE_SINGLE_SYSTEM }},
                {"role": "user", "content": format!("{guidance}{payload}")},
            ],
        }),
        cfg.thinking_mode,
    )
}

fn propose_online(proposer: &ProposePatch, agent: &str, query: &Value, multi_file: bool) -> Value {
    let messages_json = query["messages"].to_string();
    let prompt_bytes = messages_json.len() as u64;
    let prompt_sha256 = digest(messages_json.as_bytes());
    let mut recorded = json!({
        "model_calls": 1,
        "model_usage": Value::Null,
        "prompt_utf8_bytes": prompt_bytes,
        "response_utf8_bytes": 0,
        "model_inflight_ms": 0.0,
        "files": Value::Null,
        "source": Value::Null,
        "model_status_code": Value::Null,
        "model_finish_reason": Value::Null,
        "model_returned_model": Value::Null,
        "model_failure_kind": "unconfirmed",
        "truncation_502": false,
        "model_prompt_sha256": prompt_sha256,
        "error": "模型请求未确认，未自动重试",
    });
    let _gate_guard = model_gate().map(ModelConcurrencyGate::acquire);
    let inflight_started = Instant::now();
    let reply = match proposer(agent, query.clone()) {
        Ok(reply) => reply,
        Err(err) => {
            recorded["model_inflight_ms"] =
                json!(round_ms(inflight_started.elapsed().as_secs_f64() * 1000.0));
            let (kind, msg, calls) = match err {
                "会话模型预算耗尽" => ("budget_rejected", "模型预算拒绝，未发起请求", 0),
                _ => ("unconfirmed", "模型请求未确认，未自动重试", 1),
            };
            recorded["model_failure_kind"] = json!(kind);
            recorded["error"] = json!(msg);
            recorded["model_calls"] = json!(calls);
            return recorded;
        }
    };
    recorded["model_inflight_ms"] =
        json!(round_ms(inflight_started.elapsed().as_secs_f64() * 1000.0));
    let text_bytes = reply["response_message"].as_str().unwrap_or("").len() as u64;
    recorded["response_utf8_bytes"] = json!(text_bytes);
    let usage = &reply["usage"];
    let input = usage["prompt_tokens"]
        .as_u64()
        .or_else(|| usage["input_tokens"].as_u64());
    let output = usage["completion_tokens"]
        .as_u64()
        .or_else(|| usage["output_tokens"].as_u64());
    let total = usage["total_tokens"]
        .as_u64()
        .or_else(|| input?.checked_add(output?));
    if input.is_some() || output.is_some() || total.is_some() {
        recorded["model_usage"] = json!({
            "input_tokens": input,
            "output_tokens": output,
            "total_tokens": total,
        });
    }
    let status_code = reply["status_code"].as_u64().unwrap_or(500);
    let finish_reason = reply["finish_reason"].as_str().unwrap_or("");
    recorded["model_status_code"] = json!(status_code);
    if !finish_reason.is_empty() {
        recorded["model_finish_reason"] = json!(finish_reason);
    }
    if let Some(m) = reply["model"].as_str().filter(|s| !s.is_empty()) {
        recorded["model_returned_model"] = json!(m);
    }
    let failure = if finish_reason == "length" {
        recorded["truncation_502"] = json!(true);
        Some(("output_truncated", "模型输出达到长度上限，未自动重试"))
    } else if status_code == 504 || finish_reason == "timeout" {
        Some(("timeout", "模型响应超时，未自动重试"))
    } else if status_code == 502 {
        Some(("upstream_incomplete", "模型服务未返回完整结果，未自动重试"))
    } else if status_code != 200 {
        Some(("provider_error", "模型服务报错，未自动重试"))
    } else if reply["finished"] != true {
        Some(("upstream_incomplete", "模型服务未返回完整结果，未自动重试"))
    } else {
        None
    };
    if let Some((kind, message)) = failure {
        recorded["model_failure_kind"] = json!(kind);
        recorded["error"] = json!(message);
        return recorded;
    }

    let text = reply["response_message"].as_str().unwrap_or("");
    if multi_file {
        if let Some(files) = parse_model_files(text) {
            recorded["files"] = json!(files);
            recorded["error"] = Value::Null;
        } else {
            recorded["error"] = json!("模型返回的补丁不是三个指定源码文件的完整 JSON");
        }
    } else if let Some(src) = parse_model_source(text) {
        recorded["source"] = json!(src);
        recorded["error"] = Value::Null;
    } else {
        recorded["error"] = json!("模型返回的补丁不是包含 source 字段的完整 JSON");
    }
    recorded["model_failure_kind"] = if recorded["error"].is_null() {
        Value::Null
    } else {
        json!("invalid_patch")
    };
    recorded
}

fn strip_markdown_fences(raw: &str) -> String {
    let trimmed = raw.trim().trim_start_matches('\u{feff}');
    if let Some(after_open) = trimmed.strip_prefix("```") {
        let mut lines = after_open.lines();
        let _lang = lines.next();
        let mut collected: Vec<&str> = lines.collect();
        if collected.last().is_some_and(|l| l.trim() == "```") {
            collected.pop();
        }
        return collected.join("\n").trim().to_owned();
    }
    trimmed.to_owned()
}

fn extract_json_value(text: &str) -> Option<Value> {
    if text.len() > 128 * 1024 {
        return None;
    }
    let cleaned = strip_markdown_fences(text);
    if let Ok(v) = serde_json::from_str::<Value>(&cleaned) {
        return Some(v);
    }
    if let (Some(start), Some(end)) = (cleaned.find('{'), cleaned.rfind('}')) {
        if end > start {
            if let Ok(v) = serde_json::from_str::<Value>(&cleaned[start..=end]) {
                return Some(v);
            }
        }
    }
    None
}

fn parse_model_files(text: &str) -> Option<SourceTree> {
    let value = extract_json_value(text)?;
    let obj = value.as_object()?;
    if obj.len() == 1 && obj.contains_key("files") {
        let files_val = match &obj["files"] {
            Value::String(s) => serde_json::from_str::<Value>(s).ok()?,
            other => other.clone(),
        };
        return source_tree(&files_val).ok();
    }
    if obj.len() == FILE_NAMES.len() && FILE_NAMES.iter().all(|k| obj.contains_key(*k)) {
        return source_tree(&value).ok();
    }
    None
}

fn parse_model_source(text: &str) -> Option<String> {
    let value = extract_json_value(text)?;
    let obj = value.as_object()?;
    let src = obj.get("source")?.as_str()?;
    if src.trim().is_empty() || src.len() > 32 * 1024 {
        return None;
    }
    Some(src.to_owned())
}

// Only these immutable starter bytes qualify for multi-file baseline reuse.
// Deploy a new frozen source tree with a fresh process to invalidate snapshots.
const ORDER_STARTER_TREE_SHA256: &str =
    "bb7696a92c4a8d4f1be5360a429c3617799da12a7660390190af01227b8f92de";
const ORDER_HIDDEN_TEST_SHA256: &str =
    "59af35282569347f4a83e76d8a1f1a845cb44f13d791b2bcee6c233a2d9d7e64";

fn fixture_snapshot(spec: ProjectSpec, outcome: &Value) -> Option<Value> {
    let mut snapshot = json!({
        "success": outcome["success"],
        "source": outcome["source"],
        "source_sha256": outcome["source_sha256"],
        "public": outcome["public"],
    });
    if spec.multi_file {
        let files = source_tree(&outcome["files"]).ok()?;
        if spec.id != ORDER_PROJECT
            || outcome["success"] != false
            || positive(&outcome["public"]["failed"]).is_none()
            || outcome["public"]["errors"] != 0
            || outcome["public"]["timed_out"] != false
            || outcome["heldout"]["timed_out"] != false
            || outcome["tests_intact"] != true
            || outcome["source_sha256"] != ORDER_STARTER_TREE_SHA256
            || compute_tree_sha256(&files) != ORDER_STARTER_TREE_SHA256
            || outcome["test_hashes"]["tests/test_public.py"] != digest(PUBLIC_TEST.as_bytes())
            || outcome["test_hashes"]["tests/test_hidden.py"] != ORDER_HIDDEN_TEST_SHA256
        {
            return None;
        }
        snapshot["files"] = outcome["files"].clone();
        snapshot["tests_intact"] = json!(true);
        snapshot["test_hashes"] = outcome["test_hashes"].clone();
    }
    Some(snapshot)
}

fn verify_checked(
    baseline: &Value,
    audit: &Value,
    checked: &Value,
    spec: ProjectSpec,
) -> Result<(), String> {
    if spec.multi_file {
        let files = source_tree(&checked["files"])?;
        let baseline_files = source_tree(&baseline["files"])?;
        let source_hash = compute_tree_sha256(&files);
        if checked["success"] != true
            || checked["tests_intact"] != true
            || checked["test_hashes"] != audit["test_hashes"]
            || source_hash != checked["source_sha256"]
            || FILE_NAMES
                .iter()
                .any(|path| files[*path] == baseline_files[*path])
            || !["public", "heldout"].into_iter().all(|key| {
                let run = &checked[key];
                run["success"] == true
                    && run["timed_out"] == false
                    && positive(&run["passed"]).is_some()
            })
        {
            return Err("独立公开测试、保留测试或源码完整性验证失败".to_owned());
        }
        Ok(())
    } else {
        let src = checked["source"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "缺少已验证单文件源码".to_owned())?;
        let base_src = baseline["source"].as_str().unwrap_or("");
        if src == base_src {
            return Err("候选补丁未修改原始缺陷源码".to_owned());
        }
        let actual_hash = digest(src.as_bytes());
        if checked["success"] != true
            || actual_hash != checked["source_sha256"]
            || !["public", "heldout"].into_iter().all(|key| {
                let run = &checked[key];
                run["success"] == true && positive(&run["passed"]).is_some()
            })
        {
            return Err("独立公开测试、保留测试或源码哈希校验失败".to_owned());
        }
        Ok(())
    }
}

fn positive(value: &Value) -> Option<u64> {
    value.as_u64().filter(|&n| n > 0)
}

fn source_tree(value: &Value) -> Result<SourceTree, String> {
    let files: SourceTree =
        serde_json::from_value(value.clone()).map_err(|_| "补丁文件格式无效".to_owned())?;
    if files.len() != FILE_NAMES.len()
        || !FILE_NAMES.iter().all(|path| {
            files
                .get(*path)
                .is_some_and(|source| !source.is_empty() && source.len() <= 32 * 1024)
        })
    {
        return Err("补丁只能包含三个指定源码文件".to_owned());
    }
    Ok(files)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn publish_staged_zip(
    staged: tempfile::NamedTempFile,
    path: &Path,
    expected_zip: &str,
) -> io::Result<bool> {
    staged.as_file().sync_all()?;
    let created = match staged.persist_noclobber(path) {
        Ok(_) => true,
        Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => false,
        Err(err) => return Err(err.error),
    };
    read_published_delivery(path, expected_zip)?;
    sync_delivery_directory(path)?;
    Ok(created)
}

#[allow(dead_code)]
fn publish_zip(
    path: &Path,
    bytes: &[u8],
    expected_zip: &str,
    source_sha256: &str,
    multi_file: bool,
) -> io::Result<()> {
    verify_delivery_zip_bytes(bytes, source_sha256, multi_file).map_err(io::Error::other)?;
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("Missing job directory"))?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    if let Err(error) = tmp.persist_noclobber(path) {
        if error.error.kind() != io::ErrorKind::AlreadyExists {
            return Err(error.error);
        }
    }
    read_published_delivery(path, expected_zip)?;
    sync_delivery_directory(path)
}

fn read_published_delivery(path: &Path, expected_zip: &str) -> io::Result<Vec<u8>> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(0x00200000);
    }
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(io::Error::other("Delivery must not be a reparse point"));
        }
    }
    if !metadata.is_file() {
        return Err(io::Error::other("Expected a regular delivery file"));
    }
    let mut saved = Vec::new();
    file.take(ZIP_LIMIT as u64 + 1).read_to_end(&mut saved)?;
    if saved.len() > ZIP_LIMIT || digest(&saved) != expected_zip {
        return Err(io::Error::other("Stored delivery hash mismatch"));
    }
    Ok(saved)
}

fn sync_delivery_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("Missing job directory"))?,
    )?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn recover_delivery(
    path: &Path,
    artifact: Value,
    source_sha: &str,
    multi_file: bool,
) -> io::Result<Option<Value>> {
    let expected_zip = artifact["zip_sha256"]
        .as_str()
        .filter(|_| {
            artifact["source_tree_sha256"].as_str() == Some(source_sha)
                && artifact["zip_worker_reclaimed"] == true
                && artifact["zip_unpacked_test_passed"] == true
        })
        .ok_or_else(|| io::Error::other("Invalid durable delivery receipt"))?;
    let bytes = match read_published_delivery(path, expected_zip) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    verify_delivery_zip_bytes(&bytes, source_sha, multi_file).map_err(io::Error::other)?;
    sync_delivery_directory(path)?;
    Ok(Some(artifact))
}

const PRICING_PUBLIC_TEST: &str = r###"import unittest
from pricing import line_total_cents, shipping_cents, refund_cents

class TestPricingPublic(unittest.TestCase):
    def test_public_pricing_cases(self):
        self.assertEqual(line_total_cents(199, 3, 10), 537)
        self.assertEqual(shipping_cents(5000), 0)
        self.assertEqual(refund_cents(100, 1, 3), 33)

if __name__ == '__main__':
    unittest.main()
"###;

const INTERVALS_PUBLIC_TEST: &str = r###"import unittest
from intervals import overlap_seconds, bucket_floor, is_expired

class TestIntervalsPublic(unittest.TestCase):
    def test_public_intervals_cases(self):
        self.assertEqual(overlap_seconds(0, 5, 10, 15), 0)
        self.assertEqual(bucket_floor(125, 60), 120)
        self.assertEqual(is_expired(100, 30, 130), True)

if __name__ == '__main__':
    unittest.main()
"###;

const TEXT_PUBLIC_TEST: &str = r###"import unittest
from text_normalization import normalize_spaces, word_count, has_prefix_ci

class TestTextNormalizationPublic(unittest.TestCase):
    def test_public_text_cases(self):
        self.assertEqual(normalize_spaces("  hello   world  "), "hello world")
        self.assertEqual(word_count("   "), 0)
        self.assertEqual(has_prefix_ci("  AIOS Kernel", "aios"), True)

if __name__ == '__main__':
    unittest.main()
"###;

const OFFLINE_PATCH: &str = r###"{"pricing.py":"def line_subtotal_cents(unit_cents, quantity, tier_discount_pct, coupon_cents):\n    if unit_cents < 0 or quantity <= 0 or tier_discount_pct < 0 or tier_discount_pct > 100 or coupon_cents < 0:\n        raise ValueError(\"invalid pricing input\")\n    gross = unit_cents * quantity\n    after_tier = (gross * (100 - tier_discount_pct)) // 100\n    return max(0, after_tier - coupon_cents)\n","refunds.py":"from pricing import line_subtotal_cents\nfrom shipping import calculate_shipping_cents\n\ndef compute_refund_cents(unit_cents, total_qty, returned_qty, tier_discount_pct, coupon_cents, weight_grams, is_remote, shipped, already_refunded_cents):\n    if returned_qty <= 0 or returned_qty > total_qty or already_refunded_cents < 0:\n        raise ValueError(\"invalid refund input\")\n    subtotal = line_subtotal_cents(unit_cents, total_qty, tier_discount_pct, coupon_cents)\n    shipping = calculate_shipping_cents(subtotal, weight_grams, is_remote)\n    total_paid = subtotal + shipping\n    if already_refunded_cents > total_paid:\n        raise ValueError(\"invalid refund input\")\n    item_refund = (subtotal * returned_qty) // total_qty\n    shipping_refund = shipping if (not shipped and returned_qty == total_qty) else 0\n    raw_refund = item_refund + shipping_refund\n    remaining = max(0, total_paid - already_refunded_cents)\n    return min(raw_refund, remaining)\n","shipping.py":"from pricing import line_subtotal_cents\n\ndef calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n    if subtotal_cents < 0 or weight_grams <= 0:\n        raise ValueError(\"invalid shipping input\")\n    remote_fee = 300 if is_remote else 0\n    if subtotal_cents >= 5000:\n        return remote_fee\n    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n    base = 500 + extra_kg * 200\n    return base + remote_fee\n"}"###;

const PRICING_OFFLINE_PATCH: &str = r###"{"source":"def line_total_cents(unit_cents, quantity, discount_pct):\n    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:\n        raise ValueError(\"invalid\")\n    return (unit_cents * quantity * (100 - discount_pct)) // 100\n\ndef shipping_cents(subtotal_cents):\n    if subtotal_cents < 0:\n        raise ValueError(\"invalid\")\n    if subtotal_cents >= 5000:\n        return 0\n    return 599\n\ndef refund_cents(paid_cents, returned_qty, total_qty):\n    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:\n        raise ValueError(\"invalid\")\n    return (paid_cents * returned_qty) // total_qty\n"}"###;

const INTERVALS_OFFLINE_PATCH: &str = r###"{"source":"def overlap_seconds(start_a, end_a, start_b, end_b):\n    if end_a < start_a or end_b < start_b:\n        raise ValueError(\"invalid\")\n    return max(0, min(end_a, end_b) - max(start_a, start_b))\n\ndef bucket_floor(timestamp, window):\n    if timestamp < 0 or window <= 0:\n        raise ValueError(\"invalid\")\n    return (timestamp // window) * window\n\ndef is_expired(issued_at, ttl, now):\n    if ttl < 0:\n        raise ValueError(\"invalid\")\n    return now >= issued_at + ttl\n"}"###;

const TEXT_OFFLINE_PATCH: &str = r###"{"source":"def normalize_spaces(text):\n    return \" \".join(text.strip().split())\n\ndef word_count(text):\n    return len(text.strip().split())\n\ndef has_prefix_ci(text, prefix):\n    return text.strip().lower().startswith(prefix.strip().lower())\n"}"###;

const PUBLIC_TEST: &str = r###"import unittest
from pricing import line_subtotal_cents
from shipping import calculate_shipping_cents
from refunds import compute_refund_cents

class TestOrderServicePublic(unittest.TestCase):
    def test_tier_discount_before_coupon_and_free_shipping_threshold(self):
        # 3000 * 2 = 6000 -> 10% tier discount = 5400 -> minus 400 coupon = 5000
        sub = line_subtotal_cents(3000, 2, 10, 400)
        self.assertEqual(sub, 5000)
        # Exactly 5000 qualifies for free base shipping, non-remote = 0
        self.assertEqual(calculate_shipping_cents(sub, 1500, False), 0)

    def test_remote_surcharge_and_unshipped_full_refund(self):
        sub = line_subtotal_cents(3000, 2, 10, 400)
        # Remote surcharge (300) still applies even when subtotal >= 5000
        ship = calculate_shipping_cents(sub, 1500, True)
        self.assertEqual(ship, 300)
        # Full return before shipment refunds both subtotal (5000) and shipping (300)
        ref = compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, False, 0)
        self.assertEqual(ref, 5300)

    def test_partial_refund_proration_and_idempotent_cap(self):
        # 100 * 3 = 300, no discount/coupon -> 1 returned = 100
        self.assertEqual(compute_refund_cents(100, 3, 1, 0, 0, 500, False, True, 0), 100)
        # 100 * 1 = 100 -> 10% off = 90 -> 3 items = 270; 100*3 with 33% off = 201; 2 returned = (201*2)//3 = 134
        self.assertEqual(compute_refund_cents(100, 3, 2, 33, 0, 500, False, True, 0), 134)

if __name__ == '__main__':
    unittest.main()
"###;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn capacity_resume_matches_canonical_project_and_original_tenant() {
        let mut job = json!({"project":"order-service"});
        assert!(matches_resume_scope(&job, "default", ORDER_PROJECT));
        assert!(!matches_resume_scope(&job, "other", ORDER_PROJECT));
        job["tenant_id"] = json!("tenant_a");
        assert!(!matches_resume_scope(&job, "default", ORDER_PROJECT));
        assert!(matches_resume_scope(&job, "tenant_a", ORDER_PROJECT));
        assert!(!matches_resume_scope(&job, "tenant_a", "pricing"));
    }

    #[test]
    fn deadline_waits_for_independent_publication_and_reclamation() {
        let at = Instant::now();
        let mut job = json!({"status":"succeeded","workflow_deadline_met":true,
            "engineering":{"accepted":true,"artifact":{"zip_worker_reclaimed":true,
                "zip_unpacked_test_passed":true,"readback_verified":false}}});
        finish_deadline(&mut job, Some(at), at);
        assert_eq!(job["deadline_met"], false);
        job["engineering"]["artifact"]["readback_verified"] = json!(true);
        finish_deadline(&mut job, Some(at), at + Duration::from_nanos(1));
        assert_eq!(job["deadline_met"], false);
        finish_deadline(&mut job, Some(at), at);
        assert_eq!(job["deadline_met"], true);
        job["status"] = json!("interrupted");
        finish_deadline(&mut job, Some(at), at);
        assert_eq!(job["deadline_met"], false);
        finish_deadline(&mut job, None, at);
        assert!(job["deadline_met"].is_null());
    }

    #[test]
    fn tester_cpu_limit_defaults_to_four_hundred_milli() {
        for configured in [None, Some(""), Some("400")] {
            assert_eq!(configured_tester_cpu_milli(None, configured), 400);
        }
        assert_eq!(configured_tester_cpu_milli(None, Some("100")), 100);
        assert_eq!(configured_tester_cpu_milli(None, Some("2000")), 2000);
    }

    #[test]
    fn tester_cpu_limit_rejects_invalid_diagnostic_values() {
        for configured in ["99", "2001", "-1", "1.5", "abc", " 400", "400 "] {
            assert_eq!(configured_tester_cpu_milli(None, Some(configured)), 400);
        }
    }

    #[test]
    fn harmony_policy_tester_cpu_limit_ignores_diagnostic_override() {
        let policy = ComposedHarnessPolicy {
            candidate_id: "review-fixture".into(),
            preference_name: "review".into(),
            preference_weights: [1.0, 0.0, 0.0],
            general: aios_harmony::GeneralHarness::default(),
            env: aios_harmony::EnvAdaptation {
                cpu_milli: 750,
                ..aios_harmony::EnvAdaptation::default()
            },
            objectives: aios_harmony::ObjectiveVector {
                correctness: 1.0,
                security_compliance: 1.0,
                efficiency: 1.0,
            },
            generation: 1,
            is_canary: false,
        };
        for configured in [None, Some("100"), Some("2000"), Some("invalid")] {
            assert_eq!(configured_tester_cpu_milli(Some(&policy), configured), 750);
        }
    }

    #[test]
    fn selected_tester_cpu_limit_reaches_dag_resources() {
        let spec = project_spec("pricing").unwrap();
        let cfg = JobExecutionConfig {
            spec,
            max_output_tokens: 2048,
            max_calls: 1,
            max_patch_rounds: 1,
            allow_repair_round_2: false,
            thinking_mode: "provider_default",
            worker_timeout_s: 5.0,
            context_byte_budget: 8192,
            tester_cpu_milli: configured_tester_cpu_milli(None, Some("1250")),
            tester_memory_bytes: 64 * 1024 * 1024,
            tester_pids_max: 4,
            harmony_policy: None,
            policy_task_type: "engineering".into(),
            harmony_auto_evolve: false,
            harmony_auto_promote_canary: false,
            tenant_id: "tenant_limits".into(),
            http_admission_ms: 1.0,
            blocking_queue_ms: 1.0,
            deadline: Some(Instant::now() + Duration::from_secs(10)),
            deadline_duration: Some(Duration::from_secs(10)),
            submitted_at: Some(Instant::now()),
        };
        let verify = plan(false, &cfg)
            .into_iter()
            .find(|node| node.id == "verify")
            .unwrap();
        assert_eq!(verify.resources.cpu_milli, cfg.tester_cpu_milli);
        assert_eq!(verify.resources.cpu_milli, 1250);
    }

    #[test]
    fn engineering_slots_follow_finite_ancestor_quota() {
        assert_eq!(engineering_slots_from_quota("200000 100000"), Some(4));
        assert_eq!(engineering_slots_from_quota("150000 100000"), Some(3));
        assert_eq!(engineering_slots_from_quota("25000 100000"), Some(1));
        assert_eq!(engineering_slots_from_quota("max 100000"), None);
        assert_eq!(engineering_slots_from_quota("100000 0"), None);
    }

    #[test]
    fn round_two_ledger_replays_only_committed_effects() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = RoundTwoLedger(dir.path().join("job_round_two.wal"));
        assert!(ledger.read().unwrap().is_none());
        ledger
            .write("proposal_pending", &Value::Null, None)
            .unwrap();
        assert_eq!(ledger.read().unwrap().unwrap()["phase"], "proposal_pending");
        let proposal = json!({"files": {"pricing.py": "checked"}, "model_calls": 1});
        ledger.write("proposed", &proposal, None).unwrap();
        assert_eq!(ledger.read().unwrap().unwrap()["proposal"], proposal);
        ledger.write("verify_pending", &proposal, None).unwrap();
        assert_eq!(ledger.read().unwrap().unwrap()["phase"], "verify_pending");
        let verification = json!({"success": true});
        ledger
            .write("verified", &proposal, Some(&verification))
            .unwrap();
        let saved = ledger.read().unwrap().unwrap();
        assert_eq!(saved["phase"], "verified");
        assert_eq!(saved["verification"], verification);
    }

    #[test]
    fn publish_receipt_distinguishes_create_from_existing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.zip");
        let offer = |bytes: &[u8]| {
            let mut staged = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
            staged.write_all(bytes).unwrap();
            publish_staged_zip(staged, &path, &digest(bytes))
        };
        assert!(offer(b"receipt").unwrap());
        assert!(!offer(b"receipt").unwrap());
        assert!(offer(b"different").is_err());
        assert_eq!(fs::read(path).unwrap(), b"receipt");
    }

    #[test]
    fn zip_publication_reuses_only_the_verified_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("delivery.zip");
        let files = SourceTree::from([(
            "pricing.py".to_owned(),
            "def price(): return 1\n".to_owned(),
        )]);
        let source_sha = digest(files["pricing.py"].as_bytes());
        let (bytes, _) = aios_web::engineering::build_delivery_zip_bytes(&DeliveryInput {
            workflow_id: "test",
            project: "pricing",
            source_sha256: &source_sha,
            files: &files,
            public_test: None,
            unified_diff: "",
            public: &json!({"success": true}),
            heldout: &json!({"success": true}),
            tests_intact: true,
        })
        .unwrap();
        let zip_sha = digest(&bytes);
        publish_zip(&path, &bytes, &zip_sha, &source_sha, false).unwrap();
        publish_zip(&path, &bytes, &zip_sha, &source_sha, false).unwrap();

        std::fs::write(&path, b"other file").unwrap();
        assert!(publish_zip(&path, &bytes, &zip_sha, &source_sha, false).is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"other file");
    }

    #[test]
    fn provider_input_contains_only_checked_public_material_and_fixed_budget() {
        let baseline = json!({
            "files": {"pricing.py": "def a(): pass", "refunds.py": "def b(): pass", "shipping.py": "def c(): pass"},
            "test_hashes": {"tests/test_public.py": digest(PUBLIC_TEST.as_bytes())},
            "public": {"failed": 2, "passed": 1, "log": "PRIVATE PATH MUST NOT LEAK"},
            "heldout": {"log": "HIDDEN TEST MUST NOT LEAK"},
            "reference_fix": "OFFLINE ANSWER MUST NOT LEAK",
        });
        let query = online_query(&baseline).unwrap();
        assert_eq!(query["max_new_tokens"], ONLINE_OUTPUT_TOKENS);
        assert_eq!(query["temperature"], 0);
        let text = query["messages"][1]["content"].as_str().unwrap();
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["public_tests"], PUBLIC_TEST);
        assert_eq!(payload["baseline_public"]["failed"], 2);
        assert!(!text.contains("MUST NOT LEAK"));
        assert!(!text.contains("tests/test_hidden.py"));
    }

    #[test]
    fn provider_completion_is_used_once_and_exactly_three_source_files_are_accepted() {
        let invocations = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&invocations);
        let proposer: ProposePatch = Arc::new(move |agent, _| {
            assert_eq!(agent, "order_patcher_agent");
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(json!({
                "status_code": 200,
                "finished": true,
                "finish_reason": "stop",
                "model": "deepseek-chat",
                "response_message": format!(r#"```json
{{"files":{OFFLINE_PATCH}}}
```"#),
                "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
            }))
        });
        let record = propose_online(
            &proposer,
            "order_patcher_agent",
            &json!({"messages": []}),
            true,
        );
        assert_eq!(invocations.load(Ordering::SeqCst), 1);
        assert!(record["error"].is_null());
        assert_eq!(record["model_usage"]["output_tokens"], 20);
        assert_eq!(record["model_finish_reason"], "stop");
        assert_eq!(record["model_returned_model"], "deepseek-chat");
        assert!(source_tree(&record["files"]).is_ok());

        // Also accept direct top-level 3-file JSON without outer {"files": ...} wrapper
        assert!(parse_model_files(OFFLINE_PATCH).is_some());
        // Reject path traversal
        assert!(parse_model_files(r#"{"files":{"../bad.py":"invalid"}}"#).is_none());
        // Single-file extraction
        assert_eq!(
            parse_model_source("```json\n{\"source\":\"def f(): return 1\"}\n```").as_deref(),
            Some("def f(): return 1")
        );

        let truncated: ProposePatch = Arc::new(|_, _| {
            Ok(json!({
                "status_code": 502,
                "finished": true,
                "finish_reason": "length",
                "model": "deepseek-chat",
                "response_message": "partial",
                "usage": {"total_tokens": 123},
            }))
        });
        let rejected = propose_online(
            &truncated,
            "order_patcher_agent",
            &json!({"messages": []}),
            true,
        );
        assert_eq!(rejected["model_usage"]["total_tokens"], 123);
        assert_eq!(rejected["model_status_code"], 502);
        assert_eq!(rejected["model_finish_reason"], "length");
        assert_eq!(rejected["truncation_502"], true);
        assert_eq!(rejected["model_failure_kind"], "output_truncated");
        assert!(rejected["files"].is_null());
        assert_eq!(rejected["model_calls"], 1);
    }

    #[test]
    fn only_explicit_length_exhaustion_feeds_the_harmony_truncation_counter() {
        for (status, finished, reason, expected, counted) in [
            (502, true, "error", "upstream_incomplete", false),
            (502, true, "", "upstream_incomplete", false),
            (504, true, "timeout", "timeout", false),
            (429, false, "error", "provider_error", false),
            (200, false, "", "upstream_incomplete", false),
            (200, true, "stop", "invalid_patch", false),
            (200, true, "length", "output_truncated", true),
        ] {
            let broker: ProposePatch = Arc::new(move |_, _| {
                Ok(json!({"status_code": status, "finished": finished,
                    "finish_reason": reason, "response_message": "not a patch"}))
            });
            let result = propose_online(
                &broker,
                "order_patcher_agent",
                &json!({"messages": []}),
                false,
            );
            assert_eq!(result["model_failure_kind"], expected);
            assert_eq!(result["truncation_502"], counted);
            assert_eq!(result["model_calls"], 1);
            assert!(result["source"].is_null());
        }
    }

    #[test]
    fn partial_usage_never_reduces_the_harmony_output_budget() {
        let known = json!({"input_tokens": 10, "output_tokens": 12, "total_tokens": 22});
        let unknown = json!({"input_tokens": 15, "output_tokens": null, "total_tokens": null});
        assert!(has_complete_usage(&known));
        assert!(!has_complete_usage(&unknown));
        let partial = combine_usage(Some(&known), Some(&unknown));
        assert_eq!(partial["output_tokens"], 12);
        assert_eq!(average_output_tokens(&partial, 2, 1), None);
        let complete = combine_usage(Some(&known), Some(&known));
        assert_eq!(average_output_tokens(&complete, 2, 2), Some(12.0));
    }

    #[test]
    fn engineering_thinking_mode_is_validated_and_inherited_on_resume() {
        let off = json!("disabled");
        let on = json!("enabled");
        assert_eq!(
            bind_thinking_mode(Some(&off), None, false, true),
            Ok("disabled")
        );
        assert_eq!(
            bind_thinking_mode(None, Some(&off), true, true),
            Ok("disabled")
        );
        assert_eq!(
            bind_thinking_mode(None, None, true, true),
            Ok("provider_default")
        );
        assert!(bind_thinking_mode(Some(&on), Some(&off), true, true).is_err());
        assert!(bind_thinking_mode(Some(&off), None, false, false).is_err());
        assert!(bind_thinking_mode(Some(&json!(false)), None, false, true).is_err());
        assert!(query_with_thinking_mode(json!({}), "provider_default")
            .get("thinking_mode")
            .is_none());
        assert_eq!(
            query_with_thinking_mode(json!({"max_new_tokens": 2048}), "disabled"),
            json!({"max_new_tokens": 2048, "thinking_mode": "disabled"})
        );
    }

    #[test]
    fn token_accounting_splits_actual_missing_and_failed_attempts() {
        let p1 = json!({
            "model_calls": 1,
            "model_usage": {"input_tokens": 120, "output_tokens": 30, "total_tokens": 150},
            "prompt_utf8_bytes": 400,
            "response_utf8_bytes": 80,
            "error": Value::Null,
        });
        let p2 = json!({
            "model_calls": 1,
            "model_usage": Value::Null,
            "prompt_utf8_bytes": 400,
            "response_utf8_bytes": 80,
            "error": Value::Null,
        });
        let acct = build_token_accounting(&p1, Some(&p2), false, true);
        assert_eq!(acct["provider_actual"]["input_tokens"], 120);
        assert_eq!(acct["provider_actual"]["output_tokens"], 30);
        assert_eq!(acct["provider_actual"]["calls_with_usage"], 1);
        assert_eq!(acct["missing_usage_calls"], 1);
        assert_eq!(acct["estimated_for_missing"]["input_tokens"], 100);
        assert_eq!(acct["estimated_for_missing"]["output_tokens"], 20);
        assert_eq!(acct["combined_total"]["input_tokens"], 220);
        assert_eq!(acct["combined_total"]["output_tokens"], 50);
        assert_eq!(acct["failed_attempt_calls"], 1);
        assert_eq!(acct["failed_attempt_tokens"]["total_tokens"], 150);
    }

    #[test]
    fn round_two_ledger_records_published_artifact_and_classifies_failures() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = RoundTwoLedger(dir.path().join("job_round_two.wal"));
        let art = json!({"zip_sha256": "abc123", "zip_unpacked_test_passed": true});
        ledger
            .write_full(
                "published",
                &json!({"model_calls": 1}),
                Some(&json!({"success": true})),
                Some(&art),
            )
            .unwrap();
        let saved = ledger.read().unwrap().unwrap();
        assert_eq!(saved["phase"], "published");
        assert_eq!(saved["artifact"], art);

        assert_eq!(
            classify_proposal_failure(
                &json!({"error": "x", "model_failure_kind": "output_truncated"})
            ),
            "model_truncated"
        );
        assert!(!is_retryable_failure_class("model_truncated"));
        assert!(!is_retryable_failure_class("model_uncertain"));
        assert!(is_retryable_failure_class("patch_format_error"));
        assert!(is_retryable_failure_class("test_failure"));
    }

    #[test]
    fn admission_id_and_execution_evidence_match_contract() {
        assert!(valid_admission_id("req_01-abc"));
        assert!(!valid_admission_id(""));
        assert!(!valid_admission_id("bad/slash"));

        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(
            &dir.path().join("jobs"),
            aios_storage::job_store::JobLayout::Console,
        )
        .unwrap();
        let worker = ProcessService::new(aios_worker::ProcessServiceConfig::new(
            dir.path().join("workers"),
            aios_worker::ExecutorConfig {
                cgroup_root: None,
                python: PathBuf::new(),
                project_root: dir.path().to_owned(),
                worker_binary: PathBuf::from("/bin/true"),
                backend: "rust".into(),
                env_path: "/usr/bin:/bin".into(),
                oneshot_zygote: None,
            },
        ))
        .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let eng =
            NativeEngineering::open(dir.path(), worker, store, runtime.handle().clone()).unwrap();

        let body = json!({
            "preset": "engineering",
            "project": "pricing",
            "deterministic_stub": true,
            "queue": true,
            "request_id": "req_unit_1",
            "deadline_ms": 60000,
            "tenant_id": "tenant_a",
        });
        let first = eng.submit(&body);
        assert_eq!(first.status_code(), 202);
        let first_json: Value = serde_json::from_slice(first.body_bytes()).unwrap();
        assert_eq!(first_json["status"], "queued");

        let replay = eng.submit(&body);
        assert_eq!(replay.status_code(), 200);
        let replay_json: Value = serde_json::from_slice(replay.body_bytes()).unwrap();
        assert_eq!(replay_json["replayed"], true);
        assert_eq!(replay_json["id"], first_json["id"]);

        let mut changed = body.clone();
        changed["project"] = json!("intervals");
        assert_eq!(eng.submit(&changed).status_code(), 409);

        let mut expired = body.clone();
        expired["request_id"] = json!("req_unit_expired");
        expired["deadline_ms"] = json!(50);
        let exp_reply = eng.submit(&expired);
        assert_eq!(exp_reply.status_code(), 202);
        let exp_id = serde_json::from_slice::<Value>(exp_reply.body_bytes()).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        std::thread::sleep(Duration::from_millis(80));
        let mut prior = String::new();
        assert!(eng.dispatch_one(&mut prior));
        let saved = eng.status(&exp_id).unwrap();
        assert_eq!(saved["status"], "expired");
        assert_eq!(saved["deadline_met"], false);
    }

    #[test]
    fn concurrent_admission_serializes_replays_and_respects_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(
            &dir.path().join("jobs"),
            aios_storage::job_store::JobLayout::Console,
        )
        .unwrap();
        let worker = ProcessService::new(aios_worker::ProcessServiceConfig::new(
            dir.path().join("workers"),
            aios_worker::ExecutorConfig {
                cgroup_root: None,
                python: PathBuf::new(),
                project_root: dir.path().to_owned(),
                worker_binary: PathBuf::from("/bin/true"),
                backend: "rust".into(),
                env_path: "/usr/bin:/bin".into(),
                oneshot_zygote: None,
            },
        ))
        .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let eng =
            NativeEngineering::open(dir.path(), worker, store, runtime.handle().clone()).unwrap();
        let submit = |i: usize| {
            eng.submit(&json!({"preset":"engineering","project":"pricing","queue":true,
            "deterministic_stub":true,"request_id":format!("req_{i}"),"deadline_ms":60_000,"tenant_id":"tenant_a"})).status_code()
        };
        let run = |same_id: bool| {
            thread::scope(|scope| {
                let threads = (0..16)
                    .map(|i| scope.spawn(move || submit(if same_id { 0 } else { i + 1 })))
                    .collect::<Vec<_>>();
                threads
                    .into_iter()
                    .map(|t| t.join().unwrap())
                    .collect::<Vec<_>>()
            })
        };
        // Force an actual write failure without changing filesystem privileges.
        let root = dir.path().join("jobs");
        fs::remove_dir(&root).unwrap();
        assert_eq!(submit(0), 500);
        assert!(eng.pending.lock().is_empty());
        fs::create_dir(&root).unwrap();
        let replay = run(true);
        assert_eq!(replay.iter().filter(|&&code| code == 202).count(), 1);
        assert_eq!(replay.iter().filter(|&&code| code == 200).count(), 15);
        // A write that reached rename but could not confirm directory
        // persistence must neither release capacity nor become dispatchable.
        let retry = json!({"preset":"engineering", "project":"pricing",
            "queue":true, "request_id":"ambiguous", "deadline_ms":60_000,
            "tenant_id":"tenant_a", "deterministic_stub":true});
        let fail_after_rename = |job: &Value| {
            eng.inner.jobs.save(job)?;
            Err(io::Error::other("injected parent sync failure"))
        };
        for _ in 0..2 {
            assert_eq!(
                eng.enqueue_with(&retry, "tenant_a", fail_after_rename)
                    .status_code(),
                500
            );
            let pending = eng.pending.lock();
            assert_eq!(pending.len(), 2);
            assert!(!pending.back().unwrap().confirmed);
        }
        assert_eq!(eng.submit(&retry).status_code(), 200);
        assert_eq!(eng.pending.lock().len(), 2);
        assert!(eng.pending.lock().iter().all(|j| j.confirmed));
        let distinct = run(false);
        assert_eq!(distinct.iter().filter(|&&code| code == 202).count(), 6);
        assert_eq!(distinct.iter().filter(|&&code| code == 429).count(), 10);
        assert_eq!(eng.pending.lock().len(), 8);
        assert!(eng.pending.lock().iter().all(|job| job.confirmed));
    }

    #[test]
    fn min_dispatch_budget_expires_queued_job_early() {
        let dir = tempfile::tempdir().unwrap();
        let store = JobStore::open(
            &dir.path().join("jobs"),
            aios_storage::job_store::JobLayout::Console,
        )
        .unwrap();
        let worker = ProcessService::new(aios_worker::ProcessServiceConfig::new(
            dir.path().join("workers"),
            aios_worker::ExecutorConfig {
                cgroup_root: None,
                python: PathBuf::new(),
                project_root: dir.path().to_owned(),
                worker_binary: PathBuf::from("/bin/true"),
                backend: "rust".into(),
                env_path: "/usr/bin:/bin".into(),
                oneshot_zygote: None,
            },
        ))
        .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let eng =
            NativeEngineering::open(dir.path(), worker, store, runtime.handle().clone()).unwrap();

        let body = json!({
            "preset": "engineering",
            "project": "pricing",
            "deterministic_stub": true,
            "queue": true,
            "request_id": "req_min_budget",
            "deadline_ms": 50,
            "tenant_id": "tenant_b",
        });
        let reply = eng.submit(&body);
        assert_eq!(reply.status_code(), 202);
        let jid = serde_json::from_slice::<Value>(reply.body_bytes()).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned();
        // Remaining budget drops below MIN_DISPATCH_BUDGET (20ms) before 50ms wall elapses.
        std::thread::sleep(Duration::from_millis(36));
        let mut prior = String::new();
        assert!(eng.dispatch_one(&mut prior));
        let saved = eng.status(&jid).unwrap();
        assert_eq!(saved["status"], "expired");
        assert_eq!(saved["error"], "工程任务准入时剩余时间不足");
    }

    #[test]
    fn modified_order_fixture_does_not_seed_baseline_reuse() {
        let altered = json!({
            "success": false, "tests_intact": true,
            "files": {"pricing.py": "changed", "shipping.py": "changed", "refunds.py": "changed"},
            "source_sha256": ORDER_STARTER_TREE_SHA256,
            "public": {"failed": 1, "errors": 0, "timed_out": false},
            "heldout": {"timed_out": false},
            "test_hashes": {
                "tests/test_public.py": digest(PUBLIC_TEST.as_bytes()),
                "tests/test_hidden.py": ORDER_HIDDEN_TEST_SHA256,
            },
        });
        assert!(fixture_snapshot(project_spec(ORDER_PROJECT).unwrap(), &altered).is_none());
    }

    #[test]
    fn baseline_fixture_reuses_snapshot_and_tracks_stage_timing() {
        let dir = tempfile::tempdir().unwrap();
        let worker = ProcessService::new(aios_worker::ProcessServiceConfig::new(
            dir.path().join("workers"),
            aios_worker::ExecutorConfig {
                cgroup_root: None,
                python: PathBuf::new(),
                project_root: dir.path().to_owned(),
                worker_binary: PathBuf::from("/bin/true"),
                backend: "rust".into(),
                env_path: "/usr/bin:/bin".into(),
                oneshot_zygote: None,
            },
        ))
        .unwrap();
        let timing = Arc::new(StageTiming::default());
        let slot: FixtureSlot = Arc::new(tokio::sync::Mutex::new(Some(json!({
            "success": false,
            "source": "def f(): return 0",
            "source_sha256": "abc",
            "public": {"failed": 1, "passed": 0},
        }))));
        let cfg = Arc::new(JobExecutionConfig {
            spec: project_spec("pricing").unwrap(),
            max_output_tokens: 2048,
            max_calls: 1,
            max_patch_rounds: 1,
            allow_repair_round_2: false,
            thinking_mode: "provider_default",
            worker_timeout_s: 5.0,
            context_byte_budget: 8192,
            tester_cpu_milli: 250,
            tester_memory_bytes: 64 * 1024 * 1024,
            tester_pids_max: 4,
            harmony_policy: None,
            policy_task_type: "engineering".into(),
            harmony_auto_evolve: false,
            harmony_auto_promote_canary: false,
            tenant_id: "tenant_cache".into(),
            http_admission_ms: 1.0,
            blocking_queue_ms: 1.0,
            deadline: Some(Instant::now() + Duration::from_secs(10)),
            deadline_duration: Some(Duration::from_secs(10)),
            submitted_at: Some(Instant::now()),
        });
        let exec = EngineeringExecutor {
            worker,
            proposer: Some(Arc::new(|_, _| Ok(json!({"files": {}})))),
            lane: Arc::new(tokio::sync::Semaphore::new(1)),
            config: cfg,
            slot: 0,
            fixture: Some(slot),
            timing: Arc::clone(&timing),
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt
            .block_on(exec.execute(DagNodeSpec::new("baseline"), BTreeMap::new(), 1))
            .unwrap();
        assert_eq!(out["fixture_reused"], true);
        assert_eq!(out["source_sha256"], "abc");
        assert!(out["worker_receipt"].is_null());

        timing.model_wait_us.store(12_500, Ordering::Relaxed);
        timing.model_call_us.store(81_250, Ordering::Relaxed);
        assert_eq!(
            timing.model_wait_us.load(Ordering::Relaxed) as f64 / 1000.0,
            12.5
        );
        assert_eq!(
            timing.model_call_us.load(Ordering::Relaxed) as f64 / 1000.0,
            81.25
        );
    }

    #[test]
    fn proposal_distinguishes_local_budget_refusal_from_uncertain_timeout() {
        let budget: ProposePatch = Arc::new(|_, _| Err("会话模型预算耗尽"));
        let input = json!({"messages": [{"role": "user", "content": "fix"}]});
        let rejected = propose_online(&budget, "test_agent", &input, false);
        assert_eq!(rejected["model_failure_kind"], "budget_rejected");
        assert_eq!(rejected["model_calls"], 0);
        assert_eq!(rejected["error"], "模型预算拒绝，未发起请求");

        let timeout: ProposePatch = Arc::new(|_, _| Err("模型响应超时"));
        let uncertain = propose_online(&timeout, "test_agent", &input, false);
        assert_eq!(uncertain["model_failure_kind"], "unconfirmed");
        assert_eq!(uncertain["model_calls"], 1);
    }
}
