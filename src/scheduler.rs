use crate::{
    AgentRegistry, AgentState, AgentStatus, Config, ContextStats, ContextStore, Node, Policy,
    Resources, Result, Store, Workflow,
};
use crate::context::workflow_holder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Waiting,
    Running,
    Succeeded,
    Failed,
    Blocked,
    Interrupted,
    NeedsReconciliation,
    Unschedulable,
}

impl State {
    fn terminal(self) -> bool {
        !matches!(self, Self::Waiting | Self::Running)
    }
}

pub enum TaskError {
    Failed(String),
    Interrupted(Value),
    NeedsReconciliation(String),
}

pub struct TaskAttempt<'a> {
    pub workflow_id: &'a str,
    pub node: &'a Node,
    pub dependencies: &'a BTreeMap<String, Value>,
    pub attempt: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeReport {
    pub id: String,
    pub state: State,
    pub attempts: u32,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub queue_wait_ms: Option<f64>,
    pub execution_ms: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_ref: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub input_refs: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spawned: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interruption_receipt: Option<Value>,
}

#[derive(Debug, Serialize)]
pub struct WorkflowReport {
    pub id: String,
    pub latency_ms: f64,
    pub submission_delay_ms: f64,
    pub successful: bool,
    pub deadline_met: Option<bool>,
    pub nodes: Vec<NodeReport>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub context_refs: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub graph: Vec<Value>,
}

#[derive(Debug, Serialize)]
pub struct BatchReport {
    pub peak_active: usize,
    pub resources_remaining: Resources,
    pub context_store: ContextStats,
    pub workflows: Vec<WorkflowReport>,
}

pub struct Execution<'a> {
    pub store: Option<&'a Store>,
    pub resume: bool,
}

#[derive(Default)]
pub struct WorkflowOptions<'a> {
    pub contexts: Option<&'a mut dyn WorkflowContexts>,
    pub admission_timeout: Option<Duration>,
    pub deadline: Option<Instant>,
    pub context_holder: Option<&'a str>,
    pub sdk_policy: Option<&'a str>,
    pub cancelled: Option<&'a AtomicBool>,
}

#[derive(Debug)]
pub struct AdmissionTimeout;

impl std::fmt::Display for AdmissionTimeout {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str("Workflow resource admission timed out")
    }
}

impl std::error::Error for AdmissionTimeout {}

pub trait WorkflowContexts {
    fn publish(
        &mut self,
        owner: &str,
        holder: &str,
        value: &Value,
        readers: &BTreeSet<String>,
    ) -> Result<String>;
    fn allows(&self, id: &str, reader: &str) -> Result<bool>;
    fn grant(&mut self, id: &str, sender: &str, recipient: &str, retain: bool) -> Result<()>;
    fn view(&self, id: &str, reader: &str, budget: usize) -> Result<Value>;
    fn statistics(&self) -> Result<ContextStats>;
}

impl WorkflowContexts for ContextStore {
    fn publish(
        &mut self,
        owner: &str,
        holder: &str,
        value: &Value,
        readers: &BTreeSet<String>,
    ) -> Result<String> {
        self.put_authorized(owner, holder, value, readers)
    }

    fn allows(&self, id: &str, reader: &str) -> Result<bool> {
        Ok(self.can_read(id, reader))
    }

    fn grant(&mut self, id: &str, sender: &str, recipient: &str, retain: bool) -> Result<()> {
        self.grant_access(&[id.to_owned()], sender, recipient, retain)
    }

    fn view(&self, id: &str, reader: &str, budget: usize) -> Result<Value> {
        self.budget_view(id, reader, budget)
    }

    fn statistics(&self) -> Result<ContextStats> {
        Ok(self.stats())
    }
}

enum ActiveContexts<'a> {
    Local(&'a Mutex<ContextStore>),
    Remote(&'a mut dyn WorkflowContexts),
}

impl ActiveContexts<'_> {
    fn with<T>(
        &mut self,
        access: impl FnOnce(&mut dyn WorkflowContexts) -> Result<T>,
    ) -> Result<T> {
        match self {
            Self::Local(store) => {
                let mut store = store
                    .lock()
                    .map_err(|_| "workflow context store unavailable")?;
                access(&mut *store)
            }
            Self::Remote(store) => access(*store),
        }
    }
}

struct Graph {
    plan: Workflow,
    dependencies: Vec<Vec<usize>>,
    topological: Vec<usize>,
    path_ms: Vec<u64>,
    ready: Vec<Option<Instant>>,
    reports: Vec<NodeReport>,
    dirty_reports: BTreeSet<usize>,
    observed: Vec<(&'static str, u32)>,
    events: Vec<Value>,
    persisted_events: usize,
    active: usize,
    submitted: Option<Instant>,
    finished: Option<Instant>,
    contextual_tasks: bool,
    deadline: Option<Instant>,
    blocked_since: Option<Instant>,
    dispatch_event: Option<(usize, Value)>,
}

const DAY_MS: u64 = 86_400_000;

impl Graph {
    fn new(plan: Workflow, config: &Config) -> Result<Self> {
        if plan.id.trim().is_empty() || plan.nodes.is_empty() {
            return Err("every workflow needs an ID and at least one node".into());
        }
        if plan.nodes.len() > 1024 {
            return Err("a workflow can contain at most 1024 nodes".into());
        }
        if plan.arrival_ms > DAY_MS || plan.deadline_ms.is_some_and(|value| value > DAY_MS) {
            return Err("arrival and deadline must be within 24 hours".into());
        }

        let mut names = BTreeMap::new();
        let mut unschedulable = HashSet::new();
        for (index, node) in plan.nodes.iter().enumerate() {
            if node.id.trim().is_empty() || names.insert(node.id.as_str(), index).is_some() {
                return Err(format!("empty or duplicate node ID in {}", plan.id).into());
            }
            let agent = node.agent.as_deref().unwrap_or(&plan.id);
            if agent.trim().is_empty() || agent.len() > 128 {
                return Err(format!("invalid agent name for {}", node.id).into());
            }
            if node.operation.options().is_some_and(|options| {
                options
                    .authorize_agents
                    .iter()
                    .any(|agent| agent.trim().is_empty() || agent.len() > 128)
            }) {
                return Err(format!("invalid context reader for {}", node.id).into());
            }
            if !node.resources.fits(config.resources)
                || !node.resources.fits(agent_capacity(config, agent))
            {
                if node
                    .operation
                    .options()
                    .is_some_and(|options| options.declarative)
                {
                    unschedulable.insert(index);
                } else {
                    return Err(
                        format!("node {} requests more than available capacity", node.id).into(),
                    );
                }
            }
            if node.estimate_ms > DAY_MS
                || node.retries > 10
                || node.context_byte_budget.is_some_and(|budget| budget < 2)
            {
                return Err(format!(
                    "invalid estimate, retry limit or context budget for {}",
                    node.id
                )
                .into());
            }
        }

        let mut parents = vec![Vec::new(); plan.nodes.len()];
        let mut children = parents.clone();
        for (index, node) in plan.nodes.iter().enumerate() {
            let mut seen = HashSet::new();
            for name in &node.depends_on {
                let parent = *names
                    .get(name.as_str())
                    .ok_or_else(|| format!("unknown dependency {name}"))?;
                if !seen.insert(parent) {
                    return Err(format!("duplicate dependency {name} on {}", node.id).into());
                }
                parents[index].push(parent);
                children[parent].push(index);
            }
        }
        let mut remaining: Vec<_> = parents.iter().map(Vec::len).collect();
        let mut available: VecDeque<_> = (0..remaining.len())
            .filter(|&i| remaining[i] == 0)
            .collect();
        let mut topological = Vec::new();
        while let Some(parent) = available.pop_front() {
            topological.push(parent);
            for &child in &children[parent] {
                remaining[child] -= 1;
                if remaining[child] == 0 {
                    available.push_back(child);
                }
            }
        }
        if topological.len() != plan.nodes.len() {
            return Err(format!("workflow {} has a dependency cycle", plan.id).into());
        }
        let mut path_ms = vec![0u64; topological.len()];
        for &index in topological.iter().rev() {
            path_ms[index] = plan.nodes[index].estimate_ms.saturating_add(
                children[index]
                    .iter()
                    .map(|&child| path_ms[child])
                    .max()
                    .unwrap_or(0),
            );
        }
        let reports = plan
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| NodeReport {
                id: node.id.clone(),
                state: if unschedulable.contains(&index) {
                    State::Unschedulable
                } else {
                    State::Waiting
                },
                attempts: 0,
                result: None,
                error: unschedulable
                    .contains(&index)
                    .then(|| "requested resources exceed the admission capacity".into()),
                queue_wait_ms: None,
                execution_ms: None,
                context_ref: None,
                input_refs: BTreeMap::new(),
                spawned: Vec::new(),
                interruption_receipt: None,
            })
            .collect();

        let contextual_tasks = plan.nodes.iter().any(|node| {
            node.operation.options().is_some()
                || matches!(node.operation.base(), crate::Operation::Callback { .. })
        });
        Ok(Self {
            plan,
            dependencies: parents,
            topological,
            path_ms,
            reports,
            dirty_reports: BTreeSet::new(),
            observed: Vec::new(),
            events: Vec::new(),
            persisted_events: 0,
            ready: vec![None; children.len()],
            active: 0,
            submitted: None,
            finished: None,
            contextual_tasks,
            deadline: None,
            blocked_since: None,
            dispatch_event: None,
        })
    }

    fn inputs(
        &mut self,
        index: usize,
        store: &mut dyn WorkflowContexts,
        context_holder: Option<&str>,
    ) -> Result<BTreeMap<String, Value>> {
        let mut inputs = BTreeMap::new();
        let mut refs = BTreeMap::new();
        for &parent in &self.dependencies[index] {
            let node = &self.plan.nodes[index];
            let report = &self.reports[parent];
            let value = report.result.as_ref().unwrap_or(&Value::Null);
            let input = if let Some(id) = &report.context_ref {
                let reader = node.agent.as_deref().unwrap_or(&self.plan.id);
                let mut view = store.view(id, reader, node.context_byte_budget.unwrap_or(512))?;
                refs.insert(report.id.clone(), id.clone());
                view["content"].take()
            } else if let Some(budget) = node.context_byte_budget {
                let default_holder = workflow_holder(&self.plan.id);
                let holder = context_holder.unwrap_or(&default_holder);
                let producer = self.plan.nodes[parent]
                    .agent
                    .as_deref()
                    .unwrap_or(&self.plan.id);
                let id = store.publish(producer, holder, value, &BTreeSet::new())?;
                let mut view = store.view(&id, producer, budget)?;
                view["content"].take()
            } else {
                value.clone()
            };
            inputs.insert(report.id.clone(), input);
        }
        self.reports[index].input_refs = refs;
        Ok(inputs)
    }

    fn collect_changes(&mut self) -> Vec<Value> {
        let mut events = Vec::new();
        self.observed.resize(self.reports.len(), ("", 0));
        for (index, report) in self.reports.iter().enumerate() {
            let state = match report.state {
                State::Waiting if report.error.is_some() && report.attempts > 0 => "retrying",
                State::Waiting if self.ready[index].is_some() => "ready",
                State::Waiting => "waiting",
                State::Running => "running",
                State::Succeeded => "succeeded",
                State::Failed => "failed",
                State::Blocked => "blocked",
                State::Interrupted => "interrupted",
                State::NeedsReconciliation => "needs_reconciliation",
                State::Unschedulable => "unschedulable",
            };
            let snapshot = (state, report.attempts);
            if self.observed[index] != snapshot {
                self.observed[index] = snapshot;
                let node = &self.plan.nodes[index];
                let mut event = serde_json::json!({"kind":"task", "workflow_id":self.plan.id,
                    "task_id":node.id, "agent":node.agent.as_deref().unwrap_or(&self.plan.id),
                    "state":state, "attempt":report.attempts, "depends_on":node.depends_on,
                    "queue_wait_ms":report.queue_wait_ms,"execution_ms":report.execution_ms,
                    "error":report.error,"time":wall_time()});
                if state == "running"
                    && self
                        .dispatch_event
                        .as_ref()
                        .is_some_and(|(chosen, _)| *chosen == index)
                {
                    event["dispatch"] = self.dispatch_event.take().expect("selected dispatch").1;
                }
                if let Some(version) = node
                    .operation
                    .options()
                    .and_then(|options| options.evidence.as_ref())
                {
                    if report.state == State::Running {
                        event["input_version"] = version.clone();
                        event["input_refs"] = serde_json::json!(report.input_refs);
                    }
                    if let Some(reference) = &report.context_ref {
                        event["result_sha256"] = serde_json::json!(reference.strip_prefix("ctx_"));
                    }
                }
                if let Some(reference) = &report.context_ref {
                    event["context_ref"] = serde_json::json!(reference);
                    event["spawned"] = serde_json::json!(report.spawned);
                }
                if matches!(
                    report.state,
                    State::Interrupted | State::NeedsReconciliation
                ) && let Some(receipt) = &report.interruption_receipt
                {
                    event["receipt"] = receipt.clone();
                }
                events.push(event);
            }
        }
        events
    }

    fn update_ready(&mut self, now: Instant) {
        let mut paused = vec![false; self.reports.len()];
        for &index in &self.topological {
            let report = &self.reports[index];
            paused[index] = report.state == State::Interrupted
                && self.plan.nodes[index]
                    .operation
                    .options()
                    .is_some_and(|options| options.recover_after_interrupt);
            if self.reports[index].state != State::Waiting {
                continue;
            }
            let parents = &self.dependencies[index];
            if parents.iter().any(|&p| {
                !paused[p]
                    && self.reports[p].state.terminal()
                    && self.reports[p].state != State::Succeeded
            }) {
                self.reports[index].state = State::Blocked;
                self.reports[index].error = Some("dependency failed".into());
                self.dirty_reports.insert(index);
                self.ready[index] = None;
            } else if parents
                .iter()
                .all(|&p| self.reports[p].state == State::Succeeded)
            {
                self.ready[index].get_or_insert(now);
            } else {
                paused[index] = parents.iter().any(|&parent| paused[parent]);
            }
        }
    }

    fn apply_agent_limits(&mut self, controls: &BTreeMap<String, AgentStatus>) -> bool {
        let mut changed = false;
        for (index, (node, report)) in self.plan.nodes.iter().zip(&mut self.reports).enumerate() {
            if report.state != State::Waiting {
                continue;
            }
            let name = node.agent.as_deref().unwrap_or(&self.plan.id);
            let Some(status) = controls.get(name) else {
                continue;
            };
            if status.state == AgentState::Terminated {
                report.state = State::Failed;
                report.error = Some("agent terminated".into());
            } else if status
                .resource_limit
                .is_some_and(|limit| !node.resources.fits(limit))
            {
                report.state = State::Unschedulable;
                report.error = Some("requested resources exceed the Agent capacity".into());
            } else {
                continue;
            }
            self.ready[index] = None;
            self.dirty_reports.insert(index);
            changed = true;
        }
        changed
    }

    fn prepare_spawn(
        &self,
        parent: usize,
        result: &Value,
        config: &Config,
    ) -> Result<Option<Self>> {
        let specs = if let Some(specs) = result.get("spawn_tasks") {
            specs
                .as_array()
                .ok_or("spawn_tasks must be an array")?
                .as_slice()
        } else {
            self.plan.nodes[parent]
                .operation
                .options()
                .map_or(&[][..], |options| options.spawn_tasks.as_slice())
        };
        let children = specs
            .iter()
            .cloned()
            .map(Node::from_submission)
            .collect::<Result<Vec<_>>>()?;
        if children.is_empty() {
            return Ok(None);
        }
        if self.plan.nodes.len().saturating_add(children.len()) > 1024 {
            return Err("a workflow can contain at most 1024 nodes".into());
        }
        let mut expanded = self.plan.clone();
        let parent_id = expanded.nodes[parent].id.clone();
        for mut child in children {
            if !child.depends_on.contains(&parent_id) {
                child.depends_on.push(parent_id.clone());
            }
            for join_id in &child.wire_into {
                let join = expanded
                    .nodes
                    .iter()
                    .position(|node| node.id == *join_id)
                    .filter(|&index| index < self.reports.len())
                    .ok_or_else(|| format!("unknown join node {join_id}"))?;
                if self.reports[join].state != State::Waiting {
                    return Err(
                        format!("join node {join_id} has already started or finished").into(),
                    );
                }
                if !expanded.nodes[join].depends_on.contains(&child.id) {
                    expanded.nodes[join].depends_on.push(child.id.clone());
                }
            }
            expanded.nodes.push(child);
        }
        // Validate the entire candidate graph before making any mutations visible.
        Ok(Some(Self::new(expanded, config)?))
    }

    fn apply_spawn(&mut self, mut validated: Self) {
        let original_len = self.reports.len();
        self.reports.extend(validated.reports.drain(original_len..));
        self.dirty_reports.extend(original_len..self.reports.len());
        self.ready.resize(self.reports.len(), None);
        for (index, node) in validated.plan.nodes[..original_len].iter().enumerate() {
            if node.depends_on != self.plan.nodes[index].depends_on {
                self.ready[index] = None;
            }
        }
        self.plan = validated.plan;
        self.dependencies = validated.dependencies;
        self.topological = validated.topological;
        self.path_ms = validated.path_ms;
        self.contextual_tasks |= validated.contextual_tasks;
    }

    fn publish_context(
        index: usize,
        output: &Value,
        plan: &Workflow,
        store: &mut dyn WorkflowContexts,
        holder: Option<&str>,
    ) -> Result<String> {
        let node = &plan.nodes[index];
        let agent = node.agent.as_deref().unwrap_or(&plan.id);
        let mut readers = node
            .operation
            .options()
            .map(|options| BTreeSet::from_iter(options.authorize_agents.iter().cloned()))
            .unwrap_or_default();
        readers.extend(
            plan.nodes
                .iter()
                .filter(|other| other.depends_on.contains(&node.id))
                .map(|other| other.agent.as_deref().unwrap_or(&plan.id).to_owned()),
        );
        if let Some(holder) = holder {
            store.publish(agent, holder, output, &readers)
        } else {
            let holder = workflow_holder(&plan.id);
            store.publish(agent, &holder, output, &readers)
        }
    }

    fn delegate_contexts(
        &self,
        spawn: &Self,
        parent: usize,
        store: &mut dyn WorkflowContexts,
    ) -> Result<()> {
        let producer = self.plan.nodes[parent]
            .agent
            .as_deref()
            .unwrap_or(&self.plan.id);
        for i in self.plan.nodes.len()..spawn.plan.nodes.len() {
            let reader = spawn.plan.nodes[i]
                .agent
                .as_deref()
                .unwrap_or(&spawn.plan.id);
            for dependency in &spawn.dependencies[i] {
                if let Some(reference) = self
                    .reports
                    .get(*dependency)
                    .and_then(|report| report.context_ref.as_deref())
                    && store.allows(reference, producer)?
                {
                    store.grant(reference, producer, reader, false)?;
                }
            }
        }
        Ok(())
    }

    fn restore(
        &mut self,
        store: &Store,
        config: &Config,
        sdk_policy: Option<&str>,
    ) -> Result<usize> {
        let saved = store.restore(&self.plan, sdk_policy)?;
        if let Some(expanded) = saved.expanded_plan {
            if expanded.id != self.plan.id
                || expanded.arrival_ms != self.plan.arrival_ms
                || expanded.deadline_ms != self.plan.deadline_ms
            {
                return Err("expanded checkpoint does not match the workflow envelope".into());
            }
            *self = Self::new(expanded, config)?;
        }
        if saved.reports.len() != self.reports.len()
            || saved
                .reports
                .iter()
                .zip(&self.reports)
                .any(|(a, b)| a.id != b.id)
        {
            return Err("checkpoint nodes do not match the plan".into());
        }
        if saved.legacy {
            store.convert_legacy(&self.plan.id, &saved.reports, &saved.events)?;
        }
        self.reports = saved.reports;
        self.events = saved.events;
        let historical_events = self.events.len();
        self.persisted_events = historical_events;
        if self.contextual_tasks {
            self.collect_changes();
        }
        for (index, (node, report)) in self.plan.nodes.iter().zip(&mut self.reports).enumerate() {
            if report.state == State::Running && node.may_call_model_provider() {
                report.state = State::NeedsReconciliation;
                report.error = Some("model request outcome is unknown after interruption".into());
                self.dirty_reports.insert(index);
            }
        }
        if !self.dirty_reports.is_empty() {
            self.save(Some(store), false, None)?;
        }
        let mut recovered = BTreeSet::new();
        for &index in &self.topological {
            let report = &mut self.reports[index];
            let node = &self.plan.nodes[index];
            match report.state {
                State::Running
                    if node.can_replay()
                        && !node
                            .operation
                            .options()
                            .is_some_and(|options| options.declarative)
                        && !matches!(node.operation.base(), crate::Operation::Callback { .. }) =>
                {
                    report.state = State::Waiting;
                    self.dirty_reports.insert(index);
                }
                State::Interrupted
                    if node
                        .operation
                        .options()
                        .is_some_and(|option| option.recover_after_interrupt)
                        && report
                            .interruption_receipt
                            .as_ref()
                            .is_some_and(confirmed_interruption) =>
                {
                    report.state = State::Waiting;
                    report.error = None;
                    self.dirty_reports.insert(index);
                    self.events
                        .push(serde_json::json!({"kind":"task","workflow_id":self.plan.id,
                        "task_id":node.id,"agent":node.agent.as_deref().unwrap_or(&self.plan.id),
                        "state":"resumed","attempt":report.attempts,"time":wall_time()}));
                    recovered.insert(index);
                }
                State::Blocked
                    if self.dependencies[index]
                        .iter()
                        .any(|parent| recovered.contains(parent)) =>
                {
                    report.state = State::Waiting;
                    report.error = None;
                    self.dirty_reports.insert(index);
                    recovered.insert(index);
                }
                State::Running | State::Interrupted | State::NeedsReconciliation => {
                    return Err(
                        format!("node {} needs reconciliation before recovery", node.id).into(),
                    );
                }
                _ => (),
            }
        }
        Ok(historical_events)
    }

    fn record_finish(&mut self) {
        if self.reports.iter().zip(&self.ready).all(|(node, ready)| {
            node.state.terminal() || (node.state == State::Waiting && ready.is_none())
        }) {
            self.finished = Some(Instant::now());
        }
    }

    fn save(
        &mut self,
        store: Option<&Store>,
        expanded: bool,
        observe: Option<&dyn Fn(Value)>,
    ) -> Result<()> {
        let changes = if self.contextual_tasks || observe.is_some() {
            self.collect_changes()
        } else {
            Vec::new()
        };
        if self.contextual_tasks {
            self.events.extend(changes.iter().cloned());
        }
        if let Some(store) = store {
            store.save(
                &self.plan.id,
                &self.reports,
                &self.dirty_reports,
                expanded.then_some(&self.plan),
                self.persisted_events,
                &self.events[self.persisted_events..],
            )?;
        }
        self.dirty_reports.clear();
        self.persisted_events = self.events.len();
        if let Some(observe) = observe {
            changes.into_iter().for_each(observe);
        }
        Ok(())
    }

    fn report(self, origin: Instant) -> WorkflowReport {
        let arrival = origin + Duration::from_millis(self.plan.arrival_ms);
        let finished = self.finished.expect("completed graph");
        let elapsed = finished.duration_since(arrival);
        let successful = self
            .reports
            .iter()
            .all(|node| node.state == State::Succeeded);
        let graph = if self.contextual_tasks {
            self.plan
                .nodes
                .iter()
                .zip(&self.reports)
                .map(|(node, report)| {
                    serde_json::json!({"id":node.id,
                "agent":node.agent.as_deref().unwrap_or(&self.plan.id),"depends_on":node.depends_on,
                "state":report.state,"attempts":report.attempts})
                })
                .collect()
        } else {
            Vec::new()
        };
        WorkflowReport {
            id: self.plan.id,
            latency_ms: elapsed.as_secs_f64() * 1000.0,
            submission_delay_ms: self
                .submitted
                .expect("submitted graph")
                .duration_since(arrival)
                .as_secs_f64()
                * 1000.0,
            successful,
            deadline_met: self
                .deadline
                .map(|deadline| successful && finished <= deadline)
                .or_else(|| {
                    self.plan
                        .deadline_ms
                        .map(|deadline| successful && elapsed <= Duration::from_millis(deadline))
                }),
            context_refs: self
                .reports
                .iter()
                .filter_map(|node| Some((node.id.clone(), node.context_ref.as_ref()?.clone())))
                .collect(),
            nodes: self.reports,
            events: self.events,
            graph,
        }
    }
}

struct Work {
    index: (usize, usize),
    node: Node,
    dependencies: BTreeMap<String, Value>,
    workflow_id: String,
    attempt: u32,
    shared_lease: Option<SharedLease>,
}

struct Completion {
    shared_lease: Option<SharedLease>,
    index: (usize, usize),
    elapsed_ms: f64,
    output: std::result::Result<Value, TaskError>,
}

#[derive(Default)]
struct AgentUsage {
    used: Resources,
    active: usize,
}

#[derive(Default)]
pub struct DispatchPool(Mutex<DispatchUsage>);

#[derive(Default)]
struct DispatchUsage {
    used: Resources,
    agents: BTreeMap<String, AgentUsage>,
}

impl DispatchPool {
    pub fn snapshot(&self) -> Value {
        let usage = self.0.lock().expect("dispatch resource pool");
        let agents: BTreeMap<_, _> = usage.agents.iter().map(|(agent, usage)| {
            (agent, serde_json::json!({"allocated": usage.used, "dominant_share": usage.used.share(Resources::CAPACITY)}))
        }).collect();
        serde_json::json!({"used": usage.used, "agents": agents})
    }
}

/// Coordinates ready nodes from independent submissions. Every lease covers the
/// actual worker lifetime, even if its batch's HTTP client disconnects.
pub struct SharedDispatch {
    config: Config,
    use_batch_policy: bool,
    inner: Mutex<SharedState>,
    pool: Option<Arc<DispatchPool>>,
}

#[derive(Default)]
struct SharedState {
    next: u64,
    pending: BTreeMap<u64, Vec<Candidate>>,
    active: BTreeMap<u64, Candidate>,
    workflows: HashSet<String>,
    peak_active: usize,
}

#[derive(Clone)]
struct Candidate {
    index: (usize, usize),
    ready: Instant,
    deadline: Option<Instant>,
    path_ms: u64,
    agent: String,
    resources: Resources,
    agent_limit: Resources,
    agent_slots: usize,
}

impl Candidate {
    fn rank(&self, config: &Config, used: Resources, now: Instant) -> (u8, f64, u64, Instant) {
        match config.policy {
            Policy::Fifo => (0, 0.0, 0, self.ready),
            Policy::Drf => (0, used.share(config.resources), 0, self.ready),
            Policy::CriticalPath
                if now.saturating_duration_since(self.ready)
                    >= Duration::from_millis(config.aging_ms) =>
            {
                (0, 0.0, 0, self.ready)
            }
            Policy::CriticalPath => {
                let slack = self.deadline.map_or(f64::INFINITY, |deadline| {
                    let delta = if deadline >= now {
                        deadline.duration_since(now).as_secs_f64()
                    } else {
                        -now.duration_since(deadline).as_secs_f64()
                    };
                    delta * 1000.0 - self.path_ms as f64
                });
                (1, slack, self.path_ms, self.ready)
            }
        }
    }
}

type DispatchRank = (u8, f64, u64, Instant);

fn compare_rank(a: DispatchRank, b: DispatchRank) -> std::cmp::Ordering {
    a.0.cmp(&b.0)
        .then_with(|| a.1.total_cmp(&b.1))
        .then_with(|| b.2.cmp(&a.2))
        .then_with(|| a.3.cmp(&b.3))
}

struct BatchRegistration {
    dispatch: Arc<SharedDispatch>,
    id: u64,
    workflows: Vec<String>,
}

struct SharedLease {
    dispatch: Arc<SharedDispatch>,
    id: u64,
    evidence: Option<Value>,
}

impl SharedDispatch {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            use_batch_policy: false,
            inner: Mutex::default(),
            pool: None,
        }
    }

    pub fn with_batch_policy(config: Config) -> Self {
        Self {
            use_batch_policy: true,
            ..Self::new(config)
        }
    }

    pub fn with_pool(mut self, pool: Arc<DispatchPool>) -> Self {
        self.pool = Some(pool);
        self
    }

    fn register(self: &Arc<Self>, plans: &[Workflow]) -> Result<BatchRegistration> {
        self.register_ids(plans.iter().map(|plan| plan.id.as_str()))
    }

    pub fn reserve_workflow(self: &Arc<Self>, id: &str) -> Result<impl Drop + use<>> {
        self.register_ids([id])
    }

    fn register_ids<'a>(
        self: &Arc<Self>,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<BatchRegistration> {
        let mut inner = self.inner.lock().expect("shared dispatch");
        let mut workflows = HashSet::new();
        for id in ids {
            if !workflows.insert(id.to_owned()) {
                return Err(format!("duplicate workflow ID {id}").into());
            }
            if inner.workflows.contains(id) {
                return Err(format!("workflow {id} is already active").into());
            }
        }
        inner.workflows.extend(workflows.iter().cloned());
        inner.next += 1;
        Ok(BatchRegistration {
            dispatch: self.clone(),
            id: inner.next,
            workflows: workflows.into_iter().collect(),
        })
    }

    pub fn snapshot(&self) -> Value {
        let inner = self.inner.lock().expect("shared dispatch");
        let waiting = inner.pending.values().map(Vec::len).sum::<usize>();
        let mut used = Resources::default();
        let mut allocations = BTreeMap::<&str, (Resources, Resources)>::new();
        for candidate in inner.active.values() {
            used = used.add(candidate.resources);
            let limits = candidate
                .agent_limit
                .min(self.config.resource_limit(Some(&candidate.agent)));
            let entry = allocations
                .entry(&candidate.agent)
                .or_insert((Resources::default(), limits));
            entry.0 = entry.0.add(candidate.resources);
            entry.1 = entry.1.min(limits);
        }
        let agents = allocations.into_iter().map(|(agent, (allocated, limit))| (agent,
            serde_json::json!({"allocated":allocated,"resource_limit":limit,"dominant_share":allocated.share(self.config.resources)})))
            .collect::<BTreeMap<_,_>>();
        serde_json::json!({"policy":self.config.policy,"slots":self.config.slots,"active":inner.active.len(),"peak_active":inner.peak_active,
            "waiting":waiting,"used":used,"capacity":self.config.resources,"agents":agents})
    }
}

impl BatchRegistration {
    fn clear_pending(&self) {
        self.dispatch
            .inner
            .lock()
            .expect("shared dispatch")
            .pending
            .remove(&self.id);
    }

    fn acquire(
        &self,
        candidates: Vec<Candidate>,
        controls: &BTreeMap<String, AgentStatus>,
        batch_config: &Config,
        record_evidence: bool,
    ) -> Option<((usize, usize), SharedLease)> {
        let mut state = self.dispatch.inner.lock().expect("shared dispatch");
        if candidates.is_empty() {
            state.pending.remove(&self.id);
        } else {
            state.pending.insert(self.id, candidates);
        }
        if state.active.len() >= self.dispatch.config.slots {
            return None;
        }
        let ranking = if self.dispatch.use_batch_policy && state.pending.len() == 1 {
            batch_config
        } else {
            &self.dispatch.config
        };
        let now = Instant::now();
        let used = state
            .active
            .values()
            .fold(Resources::default(), |sum, row| sum.add(row.resources));
        let mut pool = self
            .dispatch
            .pool
            .as_ref()
            .map(|pool| pool.0.lock().expect("dispatch resource pool"));
        let mut best: Option<(u64, usize, DispatchRank)> = None;
        for (&batch, requests) in &state.pending {
            for (index, request) in requests.iter().enumerate() {
                if controls
                    .get(&request.agent)
                    .is_some_and(|s| !s.can_start(request.resources))
                    || !request
                        .resources
                        .fits_with_allocation(used, self.dispatch.config.resources)
                    || pool.as_ref().is_some_and(|usage| {
                        !request
                            .resources
                            .fits_with_allocation(usage.used, Resources::CAPACITY)
                    })
                {
                    continue;
                }
                let mut agent_usage = AgentUsage::default();
                let mut cap = request
                    .agent_limit
                    .min(self.dispatch.config.resource_limit(Some(&request.agent)));
                let mut slots = request.agent_slots.min(self.dispatch.config.per_agent);
                for active in state
                    .active
                    .values()
                    .filter(|active| active.agent == request.agent)
                {
                    agent_usage.used = agent_usage.used.add(active.resources);
                    agent_usage.active += 1;
                    cap = cap.min(active.agent_limit);
                    slots = slots.min(active.agent_slots);
                }
                let usage = pool
                    .as_ref()
                    .and_then(|pool| pool.agents.get(&request.agent))
                    .unwrap_or(&agent_usage);
                if usage.active >= slots || !request.resources.fits_with_allocation(usage.used, cap) {
                    continue;
                }
                let rank = request.rank(ranking, usage.used, now);
                if best
                    .as_ref()
                    .is_none_or(|(_, _, previous)| compare_rank(rank, *previous).is_lt())
                {
                    best = Some((batch, index, rank));
                }
            }
        }
        let (batch, index, _) = best?;
        if batch != self.id {
            return None;
        }
        // Other entries for this submission can become ineligible after the
        // grant, so publish them again before making another decision.
        let candidate = state.pending.remove(&batch)?.swap_remove(index);
        let selected = candidate.index;
        let evidence = record_evidence.then(|| {
            let waiting = now.saturating_duration_since(candidate.ready);
            let allocated = pool.as_ref().and_then(|pool| pool.agents.get(&candidate.agent))
                .map_or_else(|| state.active.values().filter(|active| active.agent == candidate.agent)
                    .fold(Resources::default(), |sum, active| sum.add(active.resources)), |usage| usage.used);
            let slack = candidate.deadline.map(|deadline| {
                let distance = if deadline >= now { deadline.duration_since(now).as_secs_f64() }
                    else { -now.duration_since(deadline).as_secs_f64() };
                distance * 1000.0 - candidate.path_ms as f64
            });
            let reason = match ranking.policy {
                Policy::Fifo => "fifo",
                Policy::Drf => "drf",
                Policy::CriticalPath if waiting >= Duration::from_millis(ranking.aging_ms) => "aging",
                Policy::CriticalPath => "slack",
            };
            serde_json::json!({"policy": ranking.policy, "reason": reason, "ready_wait_ms": waiting.as_secs_f64()*1000.0,
                "path_ms": candidate.path_ms, "dominant_share": allocated.share(ranking.resources), "slack_ms": slack})
        });
        state.next += 1;
        let id = state.next;
        if let Some(pool) = &mut pool {
            pool.used = pool.used.add(candidate.resources);
            let usage = pool.agents.entry(candidate.agent.clone()).or_default();
            usage.active += 1;
            usage.used = usage.used.add(candidate.resources);
        }
        state.active.insert(id, candidate);
        state.peak_active = state.peak_active.max(state.active.len());
        Some((
            selected,
            SharedLease {
                dispatch: self.dispatch.clone(),
                id,
                evidence,
            },
        ))
    }
}

impl Drop for BatchRegistration {
    fn drop(&mut self) {
        let mut state = self.dispatch.inner.lock().expect("shared dispatch");
        state.pending.remove(&self.id);
        for workflow in &self.workflows {
            state.workflows.remove(workflow);
        }
    }
}

impl Drop for SharedLease {
    fn drop(&mut self) {
        let mut state = self.dispatch.inner.lock().expect("shared dispatch");
        if let Some(candidate) = state.active.remove(&self.id)
            && let Some(pool) = &self.dispatch.pool
        {
            let mut pool = pool.0.lock().expect("dispatch resource pool");
            pool.used = pool.used.subtract(candidate.resources);
            let usage = pool
                .agents
                .get_mut(&candidate.agent)
                .expect("reserved Agent");
            usage.active -= 1;
            usage.used = usage.used.subtract(candidate.resources);
            if usage.active == 0 {
                pool.agents.remove(&candidate.agent);
            }
        }
    }
}

pub struct SharedExecution<'a> {
    pub dispatch: &'a Arc<SharedDispatch>,
    pub store: Option<&'a Mutex<Store>>,
    pub contexts: &'a Mutex<ContextStore>,
    pub resume: bool,
    pub observe: Option<&'a dyn Fn(Value)>,
}

fn with_store<T>(
    local: Option<&Store>,
    shared: Option<&SharedExecution<'_>>,
    read: impl FnOnce(Option<&Store>) -> Result<T>,
) -> Result<T> {
    if let Some(store) = shared.and_then(|shared| shared.store) {
        let store = store.lock().map_err(|_| "checkpoint store unavailable")?;
        read(Some(&store))
    } else {
        read(local)
    }
}

fn agent_capacity(config: &Config, agent: &str) -> Resources {
    config.resource_limit(Some(agent))
}

fn ready_candidates(
    graphs: &[Graph],
    config: &Config,
    available: Resources,
    agents: &BTreeMap<String, AgentUsage>,
    controls: &BTreeMap<String, AgentStatus>,
    origin: Instant,
) -> Vec<Candidate> {
    graphs
        .iter()
        .enumerate()
        .filter(|(_, g)| {
            g.submitted.is_some() && g.finished.is_none() && g.active < config.per_workflow
        })
        .flat_map(|(i, graph)| {
            graph
                .ready
                .iter()
                .enumerate()
                .filter_map(move |(j, ready)| {
                    let ready = (*ready)?;
                    let node = &graph.plan.nodes[j];
                    let agent = node.agent.as_deref().unwrap_or(&graph.plan.id);
                    let capacity = agent_capacity(config, agent).min(
                        controls
                            .get(agent)
                            .and_then(|status| status.resource_limit)
                            .unwrap_or(config.resources),
                    );
                    let usage = agents.get(agent);
                    if controls
                        .get(agent)
                        .is_some_and(|status| !status.can_start(node.resources))
                        || !node.resources.fits(available)
                        || usage.is_some_and(|usage| {
                            usage.active >= config.per_agent
                                || !node.resources.fits_with_allocation(usage.used, capacity)
                        })
                    {
                        return None;
                    }
                    Some(Candidate {
                        index: (i, j),
                        ready,
                        path_ms: graph.path_ms[j],
                        agent: agent.to_owned(),
                        deadline: graph.deadline.or_else(|| {
                            graph.plan.deadline_ms.map(|deadline| {
                                origin + Duration::from_millis(graph.plan.arrival_ms + deadline)
                            })
                        }),
                        resources: node.resources,
                        agent_limit: capacity,
                        agent_slots: config.per_agent,
                    })
                })
        })
        .collect()
}

/// Execute a finite batch with a shared pool and dependency-scoped inputs.
/// A custom handler must be safe to replay if checkpoint recovery is enabled.
pub fn execute<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(&Node, &BTreeMap<String, Value>) -> std::result::Result<Value, String> + Sync,
{
    execute_controlled(plans, config, execution, &AgentRegistry::default(), handler)
}

/// Execute a batch with a shared, externally controllable agent registry.
pub fn execute_controlled<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    registry: &AgentRegistry,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(&Node, &BTreeMap<String, Value>) -> std::result::Result<Value, String> + Sync,
{
    execute_impl(
        plans,
        config,
        execution,
        None,
        WorkflowOptions::default(),
        registry,
        |task| handler(task.node, task.dependencies).map_err(TaskError::Failed),
    )
}

pub fn execute_with_attempts<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    execute_with_contexts(plans, config, execution, None, handler)
}

pub fn execute_with_contexts<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    contexts: Option<&mut dyn WorkflowContexts>,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    execute_with_options(
        plans,
        config,
        execution,
        WorkflowOptions {
            contexts,
            ..Default::default()
        },
        handler,
    )
}

pub fn execute_with_options<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    options: WorkflowOptions<'_>,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    execute_impl(
        plans,
        config,
        execution,
        None,
        options,
        &AgentRegistry::default(),
        handler,
    )
}

pub fn execute_shared<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: SharedExecution<'_>,
    registry: &AgentRegistry,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(&Node, &BTreeMap<String, Value>) -> std::result::Result<Value, String> + Sync,
{
    execute_shared_with_attempts(plans, config, execution, registry, |task| {
        handler(task.node, task.dependencies).map_err(TaskError::Failed)
    })
}

pub fn execute_shared_with_attempts<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: SharedExecution<'_>,
    registry: &AgentRegistry,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    execute_shared_with_options(
        plans,
        config,
        execution,
        registry,
        WorkflowOptions::default(),
        handler,
    )
}

pub fn execute_shared_with_options<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: SharedExecution<'_>,
    registry: &AgentRegistry,
    options: WorkflowOptions<'_>,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    if !(1..=32).contains(&config.slots) || !(1..=32).contains(&config.per_agent) {
        return Err("slot counts must be 1–32".into());
    }
    let mut bounded = config.clone();
    let limit = &execution.dispatch.config;
    bounded.resources = bounded.resources.min(limit.resources);
    if options.sdk_policy.is_none() {
        bounded.slots = bounded.slots.min(limit.slots);
    }
    bounded.per_agent = bounded.per_agent.min(limit.per_agent);
    for (agent, resources) in &limit.agent_resources {
        let local = bounded.resource_limit(Some(agent));
        bounded
            .agent_resources
            .insert(agent.clone(), local.min(*resources));
    }
    execute_impl(
        plans,
        &bounded,
        Execution {
            store: None,
            resume: execution.resume,
        },
        Some(&execution),
        options,
        registry,
        handler,
    )
}

fn execute_impl<F>(
    plans: Vec<Workflow>,
    config: &Config,
    execution: Execution<'_>,
    shared: Option<&SharedExecution<'_>>,
    mut options: WorkflowOptions<'_>,
    registry: &AgentRegistry,
    handler: F,
) -> Result<BatchReport>
where
    F: Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
{
    if !(1..=32).contains(&config.slots)
        || !(1..=32).contains(&config.per_workflow)
        || !(1..=32).contains(&config.per_agent)
        || config.aging_ms == 0
    {
        return Err("slot counts must be 1–32 and aging must be positive".into());
    }
    if execution.resume
        && execution.store.is_none()
        && shared.and_then(|shared| shared.store).is_none()
    {
        return Err("resume requires a checkpoint store".into());
    }
    let registration = shared
        .map(|shared| shared.dispatch.register(&plans))
        .transpose()?;
    let mut ids = HashSet::new();
    let mut graphs = Vec::with_capacity(plans.len());
    for plan in plans {
        if !ids.insert(plan.id.clone()) {
            return Err(format!("duplicate workflow ID {}", plan.id).into());
        }
        let mut graph = Graph::new(plan, config)?;
        if execution.resume {
            let historical_events = with_store(execution.store, shared, |store| {
                graph.restore(
                    store.expect("validated checkpoint store"),
                    config,
                    options.sdk_policy,
                )
            })?;
            if let Some(observe) = shared.and_then(|shared| shared.observe) {
                graph.events[historical_events..]
                    .iter()
                    .cloned()
                    .for_each(observe);
            }
        }
        graph.deadline = options.deadline;
        graphs.push(graph);
    }

    let (send_work, receive_work) = mpsc::channel::<Work>();
    let receive_work = Arc::new(Mutex::new(receive_work));
    let (send_done, receive_done) = mpsc::channel::<Completion>();

    let local_contexts;
    let mut contexts = if let Some(store) = options.contexts.take() {
        ActiveContexts::Remote(store)
    } else if let Some(shared) = shared {
        ActiveContexts::Local(shared.contexts)
    } else {
        local_contexts = Mutex::new(match execution.store {
            Some(store) => ContextStore::open(&store.directory)?,
            None => ContextStore::default(),
        });
        ActiveContexts::Local(&local_contexts)
    };
    let observe = shared.and_then(|shared| shared.observe);
    let (peak_active, used, origin) = std::thread::scope(|scope| -> Result<_> {
        let send_work = send_work;
        let start_worker = || -> Result<()> {
            let receive = Arc::clone(&receive_work);
            let send = send_done.clone();
            let handler = &handler;
            std::thread::Builder::new().spawn_scoped(scope, move || {
                loop {
                    let work = receive.lock().expect("worker queue lock").recv();
                    let Ok(work) = work else { break };
                    let start = Instant::now();
                    let output = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        handler(TaskAttempt {
                            workflow_id: &work.workflow_id,
                            node: &work.node,
                            dependencies: &work.dependencies,
                            attempt: work.attempt,
                        })
                    }))
                    .unwrap_or_else(|_| Err(TaskError::Failed("node handler panicked".into())));
                    let completion = Completion {
                        shared_lease: work.shared_lease,
                        index: work.index,
                        elapsed_ms: start.elapsed().as_secs_f64() * 1000.0,
                        output,
                    };
                    if send.send(completion).is_err() {
                        break;
                    }
                }
            })?;
            Ok(())
        };
        let mut workers = 0;
        if shared.is_none() || options.sdk_policy.is_none() {
            while workers < config.slots {
                start_worker()?;
                workers += 1;
            }
        }

        let origin = Instant::now();
        registry.register_all(graphs.iter().flat_map(|graph| {
            graph
                .plan
                .nodes
                .iter()
                .map(|node| node.agent.as_deref().unwrap_or(&graph.plan.id))
        }));
        let mut active = 0;
        let mut peak_active = 0;
        let mut used = Resources::default();
        let store = execution.store;
        let mut agents = BTreeMap::<String, AgentUsage>::new();
        let mut leases = BTreeMap::new();
        loop {
            let cancelled = options
                .cancelled
                .is_some_and(|cancel| cancel.load(Ordering::Acquire));
            if cancelled {
                if active == 0 {
                    return Err("workflow client disconnected".into());
                }
                if let Some(shared) = &registration {
                    shared.clear_pending();
                }
            }
            let now = Instant::now();
            for graph in graphs.iter_mut().filter(|g| g.submitted.is_none()) {
                if now >= origin + Duration::from_millis(graph.plan.arrival_ms) {
                    graph.submitted = Some(Instant::now());
                    if !execution.resume {
                        with_store(store, shared, |store| {
                            if let Some(store) = store {
                                store.create(&graph.plan, &graph.reports, options.sdk_policy)?;
                            }
                            Ok(())
                        })?;
                    }
                    graph.update_ready(Instant::now());
                    with_store(store, shared, |store| graph.save(store, false, observe))?;
                    graph.record_finish();
                }
            }
            let changed = registry.with_statuses(|controls| {
                graphs
                    .iter_mut()
                    .filter(|graph| graph.submitted.is_some() && graph.finished.is_none())
                    .filter_map(|graph| graph.apply_agent_limits(controls).then_some(graph))
                    .collect::<Vec<_>>()
            });
            for graph in changed {
                graph.update_ready(now);
                with_store(store, shared, |store| graph.save(store, false, observe))?;
                graph.record_finish();
            }
            if graphs.iter().all(|graph| graph.finished.is_some()) {
                break;
            }
            while !cancelled && active < config.slots {
                let now = Instant::now();
                let selected = registry.with_statuses(|controls| {
                    let candidates = ready_candidates(
                        &graphs,
                        config,
                        config.resources.subtract(used),
                        &agents,
                        controls,
                        origin,
                    );
                    if let Some(shared) = &registration {
                        return shared
                            .acquire(candidates, controls, config, options.sdk_policy.is_some())
                            .map(|(index, lease)| (index, Some(lease)));
                    }
                    candidates
                        .into_iter()
                        .map(|candidate| {
                            let used = agents
                                .get(&candidate.agent)
                                .map_or(Resources::default(), |usage| usage.used);
                            (candidate.index, candidate.rank(config, used, now))
                        })
                        .min_by(|(_, a), (_, b)| compare_rank(*a, *b))
                        .map(|(index, _)| (index, None))
                });
                let Some(((i, j), mut shared_lease)) = selected else {
                    break;
                };
                let graph = &mut graphs[i];
                let mut node = graph.plan.nodes[j].clone();
                node.agent.get_or_insert_with(|| graph.plan.id.clone());
                let Some(lease) = registry.try_start_with_resources(
                    node.agent.as_deref().expect("agent assigned"),
                    node.resources,
                ) else {
                    continue;
                };
                let ready_at = graph.ready[j].take().expect("selected ready node");
                graph.blocked_since = None;
                let dependencies = match contexts.with(|store| graph.inputs(j, store, options.context_holder)) {
                    Ok(inputs) => inputs,
                    Err(error) => {
                        graph.reports[j].state = State::Failed;
                        graph.reports[j].error = Some(error.to_string());
                        graph.dirty_reports.insert(j);
                        graph.update_ready(Instant::now());
                        with_store(store, shared, |store| graph.save(store, false, observe))?;
                        graph.record_finish();
                        continue;
                    }
                };
                if workers == active {
                    start_worker()?;
                    workers += 1;
                }
                let report = &mut graph.reports[j];
                report.state = State::Running;
                report.attempts += 1;
                let attempt = report.attempts;
                report.queue_wait_ms = Some(now.duration_since(ready_at).as_secs_f64() * 1000.0);
                graph.dirty_reports.insert(j);
                graph.dispatch_event = shared_lease
                    .as_mut()
                    .and_then(|lease| lease.evidence.take())
                    .map(|evidence| (j, evidence));
                with_store(store, shared, |store| graph.save(store, false, observe))?;
                used = used.add(node.resources);
                let agent = node.agent.clone().unwrap_or_else(|| graph.plan.id.clone());
                let usage = agents.entry(agent).or_default();
                usage.used = usage.used.add(node.resources);
                usage.active += 1;
                graph.active += 1;
                active += 1;
                peak_active = peak_active.max(active);
                leases.insert((i, j), lease);
                send_work.send(Work {
                    index: (i, j),
                    node,
                    dependencies,
                    workflow_id: graph.plan.id.clone(),
                    attempt,
                    shared_lease,
                })?;
            }

            if graphs.iter().all(|graph| graph.finished.is_some()) {
                break;
            }
            let next_arrival = graphs
                .iter()
                .filter(|g| g.submitted.is_none())
                .map(|g| origin + Duration::from_millis(g.plan.arrival_ms))
                .min();
            let mut poll =
                Duration::from_millis(if shared.is_some() || options.admission_timeout.is_some() {
                    5
                } else {
                    50
                });
            if !cancelled && let Some(timeout) = options.admission_timeout {
                for graph in &mut graphs {
                    if graph.active < config.per_workflow && graph.ready.iter().any(Option::is_some)
                    {
                        let start = *graph.blocked_since.get_or_insert_with(Instant::now);
                        let remaining = timeout.saturating_sub(start.elapsed());
                        if remaining.is_zero() {
                            return Err(AdmissionTimeout.into());
                        }
                        poll = poll.min(remaining);
                    } else {
                        graph.blocked_since = None;
                    }
                }
            }
            let done = match next_arrival {
                Some(next) => match receive_done
                    .recv_timeout(next.saturating_duration_since(Instant::now()).min(poll))
                {
                    Ok(done) => done,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(error) => return Err(error.into()),
                },
                None => match receive_done.recv_timeout(poll) {
                    Ok(done) => done,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(error) => return Err(error.into()),
                },
            };
            let (i, j) = done.index;
            let graph = &mut graphs[i];
            let node = &graph.plan.nodes[j];
            active -= 1;
            graph.active -= 1;
            let agent = node.agent.as_deref().unwrap_or(&graph.plan.id);
            let usage = agents.get_mut(agent).expect("active agent");
            usage.used = usage.used.subtract(node.resources);
            usage.active -= 1;
            used = used.subtract(node.resources);
            let retry_limit = if node.can_replay() {
                u32::from(node.retries)
            } else {
                0
            };
            let original_len = graph.plan.nodes.len();
            let mut expanded = false;
            let output = done
                .output
                .and_then(|value| {
                    node.contract.validate(&value).map_err(TaskError::Failed)?;
                    Ok(value)
                })
                .and_then(|value| {
                    let spawn = graph
                        .prepare_spawn(j, &value, config)
                        .map_err(|error| TaskError::Failed(error.to_string()))?;
                    if graph.contextual_tasks
                        || spawn.as_ref().is_some_and(|graph| graph.contextual_tasks)
                    {
                        let plan = spawn
                            .as_ref()
                            .map_or(&graph.plan, |expanded| &expanded.plan);
                        let reference = contexts
                            .with(|store| {
                                if let Some(spawn) = &spawn {
                                    graph.delegate_contexts(spawn, j, store)?;
                                }
                                Graph::publish_context(
                                    j,
                                    &value,
                                    plan,
                                    store,
                                    options.context_holder,
                                )
                            })
                            .map_err(|error| TaskError::Failed(error.to_string()))?;
                        graph.reports[j].context_ref = Some(reference);
                    }
                    if let Some(spawn) = spawn {
                        graph.reports[j].spawned = spawn.plan.nodes[original_len..]
                            .iter()
                            .map(|node| node.id.clone())
                            .collect();
                        graph.apply_spawn(spawn);
                        expanded = true;
                    }
                    Ok(value)
                });
            let report = &mut graph.reports[j];
            report.execution_ms = Some(done.elapsed_ms);
            match output {
                Ok(result) => {
                    report.result = Some(result);
                    report.state = State::Succeeded;
                    report.error = None;
                }
                Err(TaskError::Failed(error)) => {
                    report.error = Some(error);
                    report.state = if report.attempts <= retry_limit {
                        State::Waiting
                    } else {
                        State::Failed
                    };
                }
                Err(TaskError::Interrupted(receipt)) => {
                    report.state = if confirmed_interruption(&receipt) {
                        State::Interrupted
                    } else {
                        State::NeedsReconciliation
                    };
                    report.error = Some("callback was interrupted".into());
                    report.interruption_receipt = Some(receipt);
                }
                Err(TaskError::NeedsReconciliation(error)) => {
                    report.state = State::NeedsReconciliation;
                    report.error = Some(error);
                }
            }
            graph.dirty_reports.insert(j);
            graph.update_ready(Instant::now());
            with_store(store, shared, |store| graph.save(store, expanded, observe))?;
            // A different workflow may claim the slot as soon as the shared lease drops.
            // Keep the safe point durable before making either resource lease available.
            drop(done.shared_lease);
            drop(leases.remove(&(i, j)));
            if expanded {
                registry.register_all(
                    graph.plan.nodes[original_len..]
                        .iter()
                        .map(|node| node.agent.as_deref().unwrap_or(&graph.plan.id)),
                );
            }
            graph.record_finish();
        }
        Ok((peak_active, used, origin))
    })?;

    Ok(BatchReport {
        peak_active,
        resources_remaining: used,
        context_store: contexts.with(|store| store.statistics())?,
        workflows: graphs
            .into_iter()
            .map(|graph| graph.report(origin))
            .collect(),
    })
}

fn confirmed_interruption(receipt: &Value) -> bool {
    receipt["reclaimed"] == true
        && receipt["interrupted_before_start"] == true
        && receipt["returncode"].as_i64().is_some_and(|code| code != 0)
}

fn wall_time() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_dispatch_defers_requests_that_would_overflow_capacity() {
        let resources = Resources {
            cpu_milli: u64::MAX,
            ..Resources::default()
        };
        let config = Config {
            slots: 2,
            resources,
            ..Config::default()
        };
        let dispatch = Arc::new(SharedDispatch::new(config.clone()));
        let first = dispatch.register_ids(["first"]).unwrap();
        let second = dispatch.register_ids(["second"]).unwrap();
        let candidate = Candidate {
            index: (0, 0),
            ready: Instant::now(),
            deadline: None,
            path_ms: 0,
            agent: "shared".into(),
            resources,
            agent_limit: resources,
            agent_slots: 2,
        };
        let controls = BTreeMap::new();
        let (_, lease) = first
            .acquire(vec![candidate.clone()], &controls, &config, false)
            .unwrap();
        assert!(
            second
                .acquire(vec![candidate.clone()], &controls, &config, false)
                .is_none()
        );
        drop(lease);
        assert!(
            second
                .acquire(vec![candidate], &controls, &config, false)
                .is_some()
        );
    }
}
