use rust_runtime::{
    AgentRegistry, BatchReport, Config, ContextStore, Node, Operation, Resources, Result,
    SharedDispatch, SharedExecution, Store, TaskAttempt, TaskError, TaskOptions, Workflow,
    WorkflowOptions, execute_shared_with_options,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

pub struct RoleGraph<'a> {
    pub id: &'a str,
    pub dispatch: &'a Arc<SharedDispatch>,
    pub deadline: Option<std::time::Instant>,
    pub contexts: &'a Mutex<ContextStore>,
    pub agents: &'a AgentRegistry,
    pub checkpoint: Option<Checkpoint<'a>>,
}

#[derive(Clone, Copy)]
pub struct Checkpoint<'a> {
    pub store: &'a Mutex<Store>,
    pub resume: bool,
}

pub fn isolated_failure(mut event: Value) -> Value {
    if event["state"] == "blocked" {
        event["state"] = json!("isolated_skipped");
    }
    event
}

impl RoleGraph<'_> {
    pub fn run(
        &self,
        nodes: Vec<Node>,
        config: &Config,
        observe: &dyn Fn(Value),
        handler: impl Fn(TaskAttempt<'_>) -> std::result::Result<Value, TaskError> + Sync,
    ) -> Result<BatchReport> {
        execute_shared_with_options(
            vec![Workflow {
                id: self.id.to_owned(),
                arrival_ms: 0,
                deadline_ms: None,
                nodes,
            }],
            config,
            SharedExecution {
                dispatch: self.dispatch,
                contexts: self.contexts,
                store: self.checkpoint.map(|checkpoint| checkpoint.store),
                resume: self.checkpoint.is_some_and(|checkpoint| checkpoint.resume),
                observe: Some(observe),
            },
            self.agents,
            WorkflowOptions {
                deadline: self.deadline,
                ..Default::default()
            },
            handler,
        )
    }
}

pub fn node(
    id: &str,
    agent: &str,
    dependencies: &[&str],
    resources: Resources,
    budget: usize,
    evidence: Option<Value>,
) -> Node {
    Node {
        id: id.into(),
        agent: Some(agent.into()),
        depends_on: dependencies.iter().map(|id| (*id).to_owned()).collect(),
        estimate_ms: 50,
        retries: 0,
        resources,
        context_byte_budget: Some(budget),
        contract: Default::default(),
        replay_safe: false,
        wire_into: Vec::new(),
        operation: Operation::Task {
            operation: Box::new(Operation::Collect),
            options: TaskOptions {
                declarative: true,
                evidence,
                ..TaskOptions::default()
            },
        },
    }
}
