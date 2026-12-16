//! Workflow DAG state machine, cycle detection, dynamic spawning, and fault isolation.

use aios_proto::{sha256_hex, ExecutionVersions};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;

const MAX_GRAPH_NODES: usize = 100;
const DEFAULT_CPU_MILLI: u64 = 250;
const DEFAULT_MEMORY_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_PIDS: u64 = 4;

fn default_true() -> bool {
    true
}

/// Execution state of a single node in a workflow DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Waiting,
    Running,
    Succeeded,
    Failed,
    IsolatedSkipped,
    Unschedulable,
    Interrupted,
    ManualReview,
}

impl TaskState {
    /// Returns the snake_case string representation matching Python state strings.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::IsolatedSkipped => "isolated_skipped",
            Self::Unschedulable => "unschedulable",
            Self::Interrupted => "interrupted",
            Self::ManualReview => "manual_review",
        }
    }

    /// Parses a snake_case task state string.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "waiting" => Ok(Self::Waiting),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "isolated_skipped" => Ok(Self::IsolatedSkipped),
            "unschedulable" => Ok(Self::Unschedulable),
            "interrupted" => Ok(Self::Interrupted),
            "manual_review" => Ok(Self::ManualReview),
            other => Err(format!("Invalid task state: '{other}'")),
        }
    }

    /// Returns whether upstream failure propagation treats this state as failed/blocked.
    pub fn blocks_downstream(&self) -> bool {
        matches!(
            self,
            Self::Failed | Self::IsolatedSkipped | Self::Unschedulable | Self::ManualReview
        )
    }
}

impl FromStr for TaskState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_str(s)
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validates a workflow identifier against `[a-zA-Z0-9][a-zA-Z0-9_-]{0,95}`.
pub fn validate_workflow_id(workflow_id: &str) -> Result<(), String> {
    let bytes = workflow_id.as_bytes();
    if bytes.is_empty() || bytes.len() > 96 {
        return Err("Invalid workflow identifier".to_string());
    }
    if !bytes[0].is_ascii_alphanumeric() {
        return Err("Invalid workflow identifier".to_string());
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
    {
        return Err("Invalid workflow identifier".to_string());
    }
    Ok(())
}

/// Resource request configuration for a workflow task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskResourceSpec {
    #[serde(default = "default_cpu_milli")]
    pub cpu_milli: u64,
    #[serde(default = "default_memory_bytes")]
    pub memory_bytes: u64,
    #[serde(default = "default_pids")]
    pub pids: u64,
}

fn default_cpu_milli() -> u64 {
    DEFAULT_CPU_MILLI
}

fn default_memory_bytes() -> u64 {
    DEFAULT_MEMORY_BYTES
}

fn default_pids() -> u64 {
    DEFAULT_PIDS
}

impl Default for TaskResourceSpec {
    fn default() -> Self {
        Self {
            cpu_milli: DEFAULT_CPU_MILLI,
            memory_bytes: DEFAULT_MEMORY_BYTES,
            pids: DEFAULT_PIDS,
        }
    }
}

/// Declarative specification of a workflow DAG node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagNodeSpec {
    pub id: String,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub wire_into: Vec<String>,
    #[serde(default)]
    pub max_retries: u32,
    #[serde(default)]
    pub resources: TaskResourceSpec,
    #[serde(default)]
    pub contract: Option<Value>,
    #[serde(default)]
    pub context_byte_budget: Option<usize>,
    #[serde(default)]
    pub authorize_agents: Vec<String>,
    #[serde(default)]
    pub spawn_tasks: Vec<DagNodeSpec>,
    #[serde(default)]
    pub query_type: Option<String>,
    #[serde(default)]
    pub query_data: Option<Value>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub epoch: Option<u64>,
    #[serde(default)]
    pub versions: Option<ExecutionVersions>,
    #[serde(default)]
    pub side_effect_key: Option<String>,
    #[serde(default = "default_true")]
    pub cacheable: bool,
    #[serde(default)]
    pub idempotent: bool,
    #[serde(default)]
    pub self_contained_key: bool,
}

impl DagNodeSpec {
    /// Creates a minimal node specification with default resources and no dependencies.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            agent: None,
            depends_on: Vec::new(),
            wire_into: Vec::new(),
            max_retries: 0,
            resources: TaskResourceSpec::default(),
            contract: None,
            context_byte_budget: None,
            authorize_agents: Vec::new(),
            spawn_tasks: Vec::new(),
            query_type: None,
            query_data: None,
            tenant_id: None,
            epoch: None,
            versions: None,
            side_effect_key: None,
            cacheable: true,
            idempotent: false,
            self_contained_key: false,
        }
    }

    /// Returns the effective agent name (`agent` if set, otherwise `id`).
    pub fn agent_name(&self) -> &str {
        self.agent.as_deref().unwrap_or(&self.id)
    }
}

/// Mutable runtime state of a node inside a `WorkflowDag`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DagNodeState {
    pub spec: DagNodeSpec,
    pub state: TaskState,
    pub attempts: u32,
    pub result: Option<Value>,
    pub context_ref: Option<String>,
    #[serde(default)]
    pub execution_key: Option<String>,
    #[serde(default)]
    pub vec_hit: bool,
    #[serde(default)]
    pub capability_id: Option<String>,
}

/// Read-only projection of a node for graph inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowGraphNode {
    pub id: String,
    pub agent: String,
    pub state: TaskState,
    pub depends_on: Vec<String>,
    pub attempts: u32,
}

/// Snapshot of a workflow graph capped at 100 nodes for zero-copy sharing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowGraphSnapshot {
    pub id: String,
    pub nodes: Vec<WorkflowGraphNode>,
    pub truncated: bool,
}

/// Definitions of a successful dynamic spawn in durable completion order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpawnedTaskBatch {
    pub parent: String,
    pub tasks: Vec<DagNodeSpec>,
}

/// In-memory workflow DAG supporting cycle checks, dynamic spawning, and fault isolation.
#[derive(Debug, Clone)]
pub struct WorkflowDag {
    workflow_id: String,
    order: Vec<String>,
    nodes: HashMap<String, DagNodeState>,
    spawned: Vec<SpawnedTaskBatch>,
}

impl WorkflowDag {
    /// Builds a validated `WorkflowDag` from initial task specifications.
    pub fn new(workflow_id: &str, specs: Vec<DagNodeSpec>) -> Result<Self, String> {
        validate_workflow_id(workflow_id)?;

        let mut order = Vec::with_capacity(specs.len());
        let mut nodes = HashMap::with_capacity(specs.len());
        for spec in specs {
            let tid = spec.id.clone();
            if nodes.contains_key(&tid) {
                return Err(format!("Duplicate task id: '{tid}'"));
            }
            order.push(tid.clone());
            nodes.insert(
                tid,
                DagNodeState {
                    spec,
                    state: TaskState::Waiting,
                    attempts: 0,
                    result: None,
                    context_ref: None,
                    execution_key: None,
                    vec_hit: false,
                    capability_id: None,
                },
            );
        }

        let dag = Self {
            workflow_id: workflow_id.to_string(),
            order,
            nodes,
            spawned: Vec::new(),
        };
        if let Some(cycle) = dag.detect_cycle()? {
            return Err(format!(
                "Cyclic dependency detected in workflow '{}': {}",
                dag.workflow_id,
                cycle.join(" -> ")
            ));
        }
        Ok(dag)
    }

    /// Returns the workflow identifier.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// Returns node IDs in deterministic insertion order.
    pub fn node_ids(&self) -> &[String] {
        &self.order
    }

    /// Looks up a node by ID.
    pub fn get(&self, id: &str) -> Option<&DagNodeState> {
        self.nodes.get(id)
    }

    /// Mutably looks up a node by ID.
    pub fn get_mut(&mut self, id: &str) -> Option<&mut DagNodeState> {
        self.nodes.get_mut(id)
    }

    /// Checks whether a task ID exists in the DAG.
    pub fn contains(&self, id: &str) -> bool {
        self.nodes.contains_key(id)
    }

    /// Detects missing dependencies or cycles in the dependency graph.
    pub fn detect_cycle(&self) -> Result<Option<Vec<String>>, String> {
        self.detect_cycle_from(&self.order, |_| true)
    }

    fn detect_cycle_from(
        &self,
        roots: &[String],
        descend: impl Fn(&str) -> bool,
    ) -> Result<Option<Vec<String>>, String> {
        let mut visiting = HashSet::new();
        let mut visited = HashSet::new();
        let mut path = Vec::new();
        for root in roots {
            if visited.contains(root.as_str()) {
                continue;
            }
            visiting.insert(root.as_str());
            path.push((root.as_str(), self.nodes[root].spec.depends_on.iter()));
            while let Some((id, edges)) = path.last_mut() {
                let Some(dep) = edges.next() else {
                    visited.insert(*id);
                    visiting.remove(*id);
                    path.pop();
                    continue;
                };
                let node = self
                    .nodes
                    .get(dep)
                    .ok_or_else(|| format!("Task '{id}' depends on non-existent task '{dep}'"))?;
                if visiting.contains(dep.as_str()) {
                    let mut cycle: Vec<_> = path.iter().map(|(key, _)| (*key).to_owned()).collect();
                    cycle.push(dep.clone());
                    return Ok(Some(cycle));
                }
                if !visited.contains(dep.as_str()) && descend(dep) {
                    visiting.insert(dep.as_str());
                    path.push((dep.as_str(), node.spec.depends_on.iter()));
                }
            }
        }
        Ok(None)
    }

    /// Atomically spawns a batch of child tasks for `parent_id`, wiring `wire_into` into waiting
    /// join nodes and rolling back all mutations (including `wire_into`) if a cycle or error occurs.
    pub fn spawn_batch(
        &mut self,
        parent_id: &str,
        spawned: Vec<DagNodeSpec>,
    ) -> Result<Vec<String>, String> {
        if spawned.is_empty() {
            return Ok(Vec::new());
        }

        let mut added_ids: Vec<String> = Vec::with_capacity(spawned.len());
        let mut saved_join_lengths = HashMap::new();

        for mut nt in spawned {
            let nt_id = nt.id.clone();
            if self.nodes.contains_key(&nt_id) {
                self.rollback_spawn(&added_ids, saved_join_lengths);
                return Err(format!("Dynamic spawn duplicate task id: '{nt_id}'"));
            }

            dedup_preserve_order(&mut nt.depends_on);
            if !nt.depends_on.iter().any(|d| d == parent_id) {
                nt.depends_on.push(parent_id.to_string());
            }

            let wire_into = nt.wire_into.clone();
            self.order.push(nt_id.clone());
            self.nodes.insert(
                nt_id.clone(),
                DagNodeState {
                    spec: nt,
                    state: TaskState::Waiting,
                    attempts: 0,
                    result: None,
                    context_ref: None,
                    execution_key: None,
                    vec_hit: false,
                    capability_id: None,
                },
            );
            added_ids.push(nt_id.clone());

            for join_tid in wire_into {
                if let Some(join_node) = self.nodes.get_mut(&join_tid) {
                    if join_node.state == TaskState::Waiting
                        && !join_node.spec.depends_on.iter().any(|d| d == &nt_id)
                    {
                        saved_join_lengths
                            .entry(join_tid)
                            .or_insert(join_node.spec.depends_on.len());
                        join_node.spec.depends_on.push(nt_id.clone());
                    }
                }
            }
        }

        // Every added edge touches a new child. Without a rewired existing join,
        // an old node cannot lead back into the batch.
        let added: HashSet<&str> = added_ids.iter().map(String::as_str).collect();
        let rewired_old_join = saved_join_lengths
            .keys()
            .any(|id| !added.contains(id.as_str()));
        match self.detect_cycle_from(&added_ids, |id| rewired_old_join || added.contains(id)) {
            Ok(None) => {
                let tasks = added_ids
                    .iter()
                    .filter_map(|id| {
                        let mut spec = self.nodes.get(id)?.spec.clone();
                        spec.wire_into.retain(|target| {
                            self.nodes
                                .get(target)
                                .is_some_and(|join| join.spec.depends_on.contains(id))
                        });
                        Some(spec)
                    })
                    .collect();
                self.spawned.push(SpawnedTaskBatch {
                    parent: parent_id.to_owned(),
                    tasks,
                });
                Ok(added_ids)
            }
            Ok(Some(cycle)) => {
                // The path can start with an observer outside the closed cycle.
                let closing = cycle.last().expect("cycle paths include a closing node");
                let members: HashSet<_> = cycle.iter().skip_while(|id| *id != closing).collect();
                let offending = added_ids
                    .iter()
                    .find(|id| members.contains(id))
                    .or_else(|| added_ids.last())
                    .cloned()
                    .unwrap_or_default();
                self.rollback_spawn(&added_ids, saved_join_lengths);
                Err(format!("Dynamic task '{offending}' introduced a cycle"))
            }
            Err(err) => {
                self.rollback_spawn(&added_ids, saved_join_lengths);
                Err(err)
            }
        }
    }

    fn rollback_spawn(&mut self, added_ids: &[String], saved_join_lengths: HashMap<String, usize>) {
        for (join_tid, original_len) in saved_join_lengths {
            if let Some(join_node) = self.nodes.get_mut(&join_tid) {
                join_node.spec.depends_on.truncate(original_len);
            }
        }
        for id in added_ids {
            self.nodes.remove(id);
        }
        self.order.truncate(self.order.len() - added_ids.len());
    }

    /// Marks waiting nodes whose dependencies failed, were isolated-skipped, or are unschedulable
    /// as `IsolatedSkipped` until reaching a fixed point, returning newly skipped task IDs.
    pub fn propagate_fault_isolation(&mut self) -> Vec<String> {
        let mut newly_skipped = Vec::new();
        loop {
            let mut progressed = false;
            for tid in &self.order {
                let Some(node) = self.nodes.get(tid) else {
                    continue;
                };
                if node.state != TaskState::Waiting {
                    continue;
                }
                let blocked = node.spec.depends_on.iter().any(|dep| {
                    self.nodes
                        .get(dep)
                        .is_some_and(|d| d.state.blocks_downstream())
                });
                if blocked {
                    if let Some(mut_node) = self.nodes.get_mut(tid) {
                        mut_node.state = TaskState::IsolatedSkipped;
                        newly_skipped.push(tid.clone());
                        progressed = true;
                    }
                }
            }
            if !progressed {
                break;
            }
        }
        newly_skipped
    }

    pub(crate) fn spawned_batches(&self) -> &[SpawnedTaskBatch] {
        &self.spawned
    }

    /// Returns waiting task IDs whose dependencies have all succeeded.
    pub fn ready_ids(&self) -> Vec<String> {
        self.order
            .iter()
            .filter(|tid| {
                self.nodes.get(*tid).is_some_and(|node| {
                    node.state == TaskState::Waiting
                        && node.spec.depends_on.iter().all(|dep| {
                            self.nodes
                                .get(dep)
                                .is_some_and(|d| d.state == TaskState::Succeeded)
                        })
                })
            })
            .cloned()
            .collect()
    }

    /// Returns whether any node is still waiting or running.
    pub fn has_pending(&self) -> bool {
        self.nodes
            .values()
            .any(|n| matches!(n.state, TaskState::Waiting | TaskState::Running))
    }

    /// Collects all agent names downstream of `task_id` (plus any explicit `authorize_agents`).
    pub fn downstream_agents_for(&self, task_id: &str) -> Vec<String> {
        let mut out = HashSet::new();
        if let Some(node) = self.nodes.get(task_id) {
            for ag in &node.spec.authorize_agents {
                out.insert(ag.clone());
            }
        }
        for other in self.nodes.values() {
            if other.spec.depends_on.iter().any(|d| d == task_id) {
                out.insert(other.spec.agent_name().to_string());
            }
        }
        let mut result: Vec<String> = out.into_iter().collect();
        result.sort();
        result
    }

    /// Builds a graph snapshot capped at 100 nodes.
    pub fn graph_snapshot(&self) -> WorkflowGraphSnapshot {
        self.graph_with_limit(MAX_GRAPH_NODES)
    }

    /// Builds a full graph snapshot without the 100-node truncation limit.
    pub fn full_graph(&self) -> WorkflowGraphSnapshot {
        self.graph_with_limit(self.order.len())
    }

    pub fn graph_with_limit(&self, limit: usize) -> WorkflowGraphSnapshot {
        let total = self.order.len();
        let nodes = self
            .order
            .iter()
            .take(limit)
            .filter_map(|tid| {
                self.nodes.get(tid).map(|n| WorkflowGraphNode {
                    id: tid.clone(),
                    agent: n.spec.agent_name().to_string(),
                    state: n.state,
                    depends_on: n.spec.depends_on.clone(),
                    attempts: n.attempts,
                })
            })
            .collect();
        WorkflowGraphSnapshot {
            id: self.workflow_id.clone(),
            nodes,
            truncated: total > limit,
        }
    }

    /// Returns a map of task ID -> state string.
    pub fn states_map(&self) -> std::collections::BTreeMap<String, String> {
        self.order
            .iter()
            .filter_map(|tid| {
                self.nodes
                    .get(tid)
                    .map(|n| (tid.clone(), n.state.as_str().to_string()))
            })
            .collect()
    }

    /// Returns a map of task ID -> attempt count.
    pub fn attempts_map(&self) -> std::collections::BTreeMap<String, u32> {
        self.order
            .iter()
            .filter_map(|tid| self.nodes.get(tid).map(|n| (tid.clone(), n.attempts)))
            .collect()
    }

    /// Returns a map of task ID -> result value for tasks that have produced a result/error.
    pub fn results_map(&self) -> std::collections::BTreeMap<String, Value> {
        self.order
            .iter()
            .filter_map(|tid| {
                self.nodes
                    .get(tid)
                    .and_then(|n| n.result.as_ref().map(|r| (tid.clone(), r.clone())))
            })
            .collect()
    }

    /// Returns a map of task ID -> context reference ID.
    pub fn context_refs_map(&self) -> std::collections::BTreeMap<String, String> {
        self.order
            .iter()
            .filter_map(|tid| {
                self.nodes
                    .get(tid)
                    .and_then(|n| n.context_ref.as_ref().map(|c| (tid.clone(), c.clone())))
            })
            .collect()
    }

    /// Computes bottom-level critical path depth (1 for terminal sinks, 1 + max downstream depth).
    pub fn critical_path_depths(&self) -> HashMap<String, usize> {
        let mut children: HashMap<&str, Vec<&str>> = HashMap::with_capacity(self.order.len());
        for tid in &self.order {
            children.entry(tid.as_str()).or_default();
        }
        for tid in &self.order {
            if let Some(node) = self.nodes.get(tid) {
                for dep in &node.spec.depends_on {
                    children.entry(dep.as_str()).or_default().push(tid.as_str());
                }
            }
        }
        let mut memo: HashMap<String, usize> = HashMap::with_capacity(self.order.len());
        fn depth<'a>(
            id: &'a str,
            children: &HashMap<&'a str, Vec<&'a str>>,
            memo: &mut HashMap<String, usize>,
        ) -> usize {
            if let Some(&val) = memo.get(id) {
                return val;
            }
            let best_child = children
                .get(id)
                .map(|list| {
                    list.iter()
                        .map(|c| depth(c, children, memo))
                        .max()
                        .unwrap_or(0)
                })
                .unwrap_or(0);
            let val = 1 + best_child;
            memo.insert(id.to_owned(), val);
            val
        }
        for tid in &self.order {
            depth(tid.as_str(), &children, &mut memo);
        }
        memo
    }

    /// Returns node IDs in deterministic topological order (parents before children).
    pub fn topological_order(&self) -> Vec<String> {
        let mut indegree: HashMap<&str, usize> = HashMap::with_capacity(self.order.len());
        let mut children: HashMap<&str, Vec<&str>> = HashMap::with_capacity(self.order.len());
        for tid in &self.order {
            if let Some(node) = self.nodes.get(tid) {
                indegree.insert(tid.as_str(), node.spec.depends_on.len());
                for dep in &node.spec.depends_on {
                    children.entry(dep.as_str()).or_default().push(tid.as_str());
                }
            }
        }
        let mut ready: std::collections::VecDeque<&str> = self
            .order
            .iter()
            .map(String::as_str)
            .filter(|tid| indegree.get(tid).copied().unwrap_or(0) == 0)
            .collect();
        let mut out = Vec::with_capacity(self.order.len());
        while let Some(tid) = ready.pop_front() {
            out.push(tid.to_owned());
            if let Some(kids) = children.get(tid) {
                for &kid in kids {
                    if let Some(deg) = indegree.get_mut(kid) {
                        *deg -= 1;
                        if *deg == 0 {
                            ready.push_back(kid);
                        }
                    }
                }
            }
        }
        out
    }

    /// Computes the transitive closure of nodes affected by spec changes relative to `previous`.
    pub fn affected_subgraph(&self, previous: &HashMap<String, DagNodeSpec>) -> HashSet<String> {
        let mut dirty = HashSet::new();
        for tid in self.topological_order() {
            let Some(node) = self.nodes.get(&tid) else {
                continue;
            };
            let parent_dirty = node.spec.depends_on.iter().any(|dep| dirty.contains(dep));
            let spec_changed = previous.get(&tid).is_none_or(|prev| {
                canonical_node_spec_digest(&node.spec) != canonical_node_spec_digest(prev)
            });
            if parent_dirty || spec_changed {
                dirty.insert(tid);
            }
        }
        dirty
    }
}

/// Deterministic SHA-256 digest of a node's execution-defining specification fields.
pub fn canonical_node_spec_digest(spec: &DagNodeSpec) -> String {
    let payload = if spec.self_contained_key {
        serde_json::json!({
            "id": spec.id,
            "agent": spec.agent_name(),
            "contract": spec.contract,
            "query_type": spec.query_type,
            "query_data": spec.query_data,
            "versions": spec.versions,
            "side_effect_key": spec.side_effect_key,
            "cacheable": spec.cacheable,
            "self_contained_key": true,
        })
    } else {
        serde_json::json!({
            "id": spec.id,
            "agent": spec.agent_name(),
            "depends_on": spec.depends_on,
            "contract": spec.contract,
            "query_type": spec.query_type,
            "query_data": spec.query_data,
            "versions": spec.versions,
            "side_effect_key": spec.side_effect_key,
            "cacheable": spec.cacheable,
        })
    };
    sha256_hex(serde_json::to_string(&payload).unwrap_or_default().as_bytes())
}

fn dedup_preserve_order(items: &mut Vec<String>) {
    let mut seen = HashSet::with_capacity(items.len());
    items.retain(|item| seen.insert(item.clone()));
}
