use rust_runtime::{
    AgentRegistry, Config, Execution, KernelServices, Node, Operation, Resources, State, Store,
    Workflow,
    agent_hub::{AgentHub, Manifest, ResourceQuota},
    execute, execute_controlled,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

fn node(id: &str, parents: &[&str], operation: Operation) -> Node {
    Node {
        id: id.into(),
        depends_on: parents.iter().map(|name| (*name).into()).collect(),
        estimate_ms: 10,
        resources: Resources::NODE,
        retries: 0,
        operation,
        agent: None,
        contract: Default::default(),
        wire_into: vec![],
        replay_safe: true,
        context_byte_budget: None,
    }
}

fn workflow(nodes: Vec<Node>) -> Workflow {
    Workflow {
        id: "test".into(),
        arrival_ms: 0,
        deadline_ms: None,
        nodes,
    }
}

fn memory() -> Execution<'static> {
    Execution {
        store: None,
        resume: false,
    }
}

#[test]
fn joins_outputs_and_releases_resources() {
    let config = Config {
        resources: Resources::NODE,
        ..Config::default()
    };
    let plan = workflow(vec![
        node("join", &["a", "b"], Operation::Collect),
        node("a", &[], Operation::Mock { response: json!(1) }),
        node("b", &[], Operation::Mock { response: json!(2) }),
    ]);
    let report = execute(vec![plan], &config, memory(), |node, inputs| {
        node.operation.run(inputs)
    })
    .unwrap();
    assert_eq!(report.peak_active, 1);
    assert_eq!(report.resources_remaining, Resources::default());
    assert_eq!(
        report.workflows[0].nodes[0].result,
        Some(json!({"a": 1, "b": 2}))
    );
}

#[test]
fn failure_blocks_only_descendants_after_retry_limit() {
    let failure = Node {
        retries: 1,
        ..node(
            "failure",
            &[],
            Operation::Fail {
                message: "fixture error".into(),
            },
        )
    };
    let plan = workflow(vec![
        node("transitive", &["dependent"], Operation::Collect),
        node("dependent", &["failure"], Operation::Collect),
        failure,
        node(
            "independent",
            &[],
            Operation::Mock {
                response: json!("ok"),
            },
        ),
    ]);
    let reports = execute(vec![plan], &Config::default(), memory(), |node, inputs| {
        node.operation.run(inputs)
    })
    .unwrap();
    let nodes = &reports.workflows[0].nodes;
    assert!(!reports.workflows[0].successful);
    assert_eq!(nodes[0].state, State::Blocked);
    assert_eq!(nodes[1].attempts, 0);
    assert_eq!(nodes[2].attempts, 2);
    assert_eq!(nodes[2].state, State::Failed);
    assert_eq!(nodes[3].state, State::Succeeded);
}

#[test]
fn real_model_requests_are_not_replayed() {
    let remote = node(
        "remote",
        &[],
        Operation::Syscall {
            query_type: "llm".into(),
            query_data: json!({"model": "deepseek-chat"}),
        },
    );
    assert!(!remote.can_replay());
    let automatic = node(
        "automatic",
        &[],
        Operation::Syscall {
            query_type: "llm".into(),
            query_data: json!({}),
        },
    );
    assert!(!automatic.can_replay());
    let mock = node(
        "mock",
        &[],
        Operation::Syscall {
            query_type: "llm".into(),
            query_data: json!({"model": "mock-aios-core"}),
        },
    );
    assert!(mock.can_replay());
}

#[test]
fn mutating_syscall_failure_is_not_retried() {
    for (query_type, query_data) in [
        ("storage", json!({"operation_type": "write"})),
        ("memory", json!({"operation_type": "retrieve_memory"})),
        ("tool", json!({"tool_calls": [{"name": "memory.recall"}]})),
    ] {
        let plan = workflow(vec![Node {
            retries: 3,
            ..node(
                "syscall",
                &[],
                Operation::Syscall {
                    query_type: query_type.into(),
                    query_data,
                },
            )
        }]);
        let report = execute(vec![plan], &Config::default(), memory(), |_, _| {
            Err("syscall result unknown".into())
        })
        .unwrap();
        let report = &report.workflows[0].nodes[0];
        assert_eq!(report.attempts, 1, "{query_type}");
        assert_eq!(report.state, State::Failed, "{query_type}");
    }
}

#[test]
fn retries_can_recover_and_release_dependent() {
    let plan = workflow(vec![
        Node {
            retries: 1,
            ..node("flaky", &[], Operation::Collect)
        },
        node("after", &["flaky"], Operation::Collect),
    ]);
    let calls = AtomicUsize::new(0);
    let report = execute(vec![plan], &Config::default(), memory(), |node, inputs| {
        if node.id == "flaky" && calls.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err("transient".into());
        }
        node.operation.run(inputs)
    })
    .unwrap();
    assert!(report.workflows[0].successful);
    assert_eq!(report.workflows[0].nodes[0].attempts, 2);
    assert!(report.workflows[0].nodes[0].error.is_none());
}

#[test]
fn rejects_cycles_and_impossible_requests_before_execution() {
    let cycle = workflow(vec![
        node("a", &["b"], Operation::Collect),
        node("b", &["a"], Operation::Collect),
    ]);
    let excessive = workflow(vec![Node {
        resources: Resources {
            pids: u64::MAX,
            ..Resources::NODE
        },
        ..node("a", &[], Operation::Collect)
    }]);
    for plan in [cycle, excessive] {
        assert!(
            execute(
                vec![plan],
                &Config::default(),
                memory(),
                |_, _| unreachable!()
            )
            .is_err()
        );
    }
}

#[test]
fn persistent_resume_keeps_results_and_rejects_changed_plan() {
    let directory = std::env::temp_dir().join(format!("rust-runtime-test-{}", std::process::id()));
    let plan = workflow(vec![node("a", &[], Operation::Mock { response: json!(9) })]);
    let config = Config::default();
    {
        let store = Store::open(&directory).unwrap();
        execute(
            vec![plan.clone()],
            &config,
            Execution {
                store: Some(&store),
                resume: false,
            },
            |node, inputs| node.operation.run(inputs),
        )
        .unwrap();
        assert!(Store::open(&directory).is_err());
    }
    let store = Store::open(&directory).unwrap();
    let report = execute(
        vec![plan.clone()],
        &config,
        Execution {
            store: Some(&store),
            resume: true,
        },
        |_, _| unreachable!("completed node must be reused"),
    )
    .unwrap();
    assert_eq!(report.workflows[0].nodes[0].attempts, 1);
    assert_eq!(report.workflows[0].nodes[0].result, Some(json!(9)));
    let mut changed = plan;
    changed.nodes[0].operation = Operation::Collect;
    assert!(
        execute(
            vec![changed],
            &config,
            Execution {
                store: Some(&store),
                resume: true
            },
            |_, _| unreachable!()
        )
        .is_err()
    );
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn dynamically_spawned_nodes_are_checked_wired_and_restored() {
    let root = std::env::temp_dir().join(format!("rust-runtime-dynamic-{}", std::process::id()));
    let store = Store::open(&root).unwrap();
    let config = Config::default();
    let plan = workflow(vec![
        node(
            "plan",
            &[],
            Operation::Mock {
                response: json!({
                    "spawn_tasks": [
                        {"id": "child", "agent": "new-agent", "wire_into": ["join"], "operation": {"type": "mock", "response": {"done": true}}}
                    ]
                }),
            },
        ),
        node("join", &["plan"], Operation::Collect),
    ]);
    let report = execute(
        vec![plan.clone()],
        &config,
        Execution {
            store: Some(&store),
            resume: false,
        },
        |node, inputs| node.operation.run(inputs),
    )
    .unwrap();
    assert!(report.workflows[0].successful);
    assert_eq!(
        report.workflows[0].nodes[1].result.as_ref().unwrap()["child"],
        json!({"done": true})
    );
    let recovered = execute(
        vec![plan],
        &config,
        Execution {
            store: Some(&store),
            resume: true,
        },
        |_, _| unreachable!("restored graph should have no pending tasks"),
    )
    .unwrap();
    assert_eq!(recovered.workflows[0].nodes.len(), 3);
    assert_eq!(recovered.workflows[0].nodes[2].attempts, 1);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn malformed_dynamic_plan_and_contract_failures_isolate_healthy_branches() {
    let plan = workflow(vec![
        node(
            "bad-plan",
            &[],
            Operation::Mock {
                response: json!({
                    "spawn_tasks": [{"id": "bad-child", "depends_on": ["join"],
                                     "wire_into": ["join"], "operation": {"type": "collect"}}]
                }),
            },
        ),
        node("join", &["bad-plan"], Operation::Collect),
        Node {
            contract: rust_runtime::Contract {
                required_keys: vec!["answer".into()],
                ..Default::default()
            },
            ..node(
                "contract",
                &[],
                Operation::Mock {
                    response: json!({"answer": null}),
                },
            )
        },
        node("independent", &[], Operation::Mock { response: json!(1) }),
    ]);
    let report = execute(vec![plan], &Config::default(), memory(), |node, inputs| {
        node.operation.run(inputs)
    })
    .unwrap();
    let nodes = &report.workflows[0].nodes;
    assert_eq!(nodes.len(), 4);
    assert!(nodes[0].error.as_deref().unwrap().contains("cycle"));
    assert_eq!(nodes[1].state, State::Blocked);
    assert!(
        nodes[2]
            .error
            .as_deref()
            .unwrap()
            .contains("contract violation")
    );
    assert_eq!(nodes[3].state, State::Succeeded);
}

#[test]
fn budgeted_dependencies_keep_goal_and_deduplicate() {
    let plan = workflow(vec![
        node(
            "source",
            &[],
            Operation::Mock {
                response: json!({
                    "goal": "验证工作流", "details": "x".repeat(4096)
                }),
            },
        ),
        Node {
            context_byte_budget: Some(160),
            ..node("a", &["source"], Operation::Collect)
        },
        Node {
            context_byte_budget: Some(160),
            ..node("b", &["source"], Operation::Collect)
        },
    ]);
    let report = execute(vec![plan], &Config::default(), memory(), |node, inputs| {
        node.operation.run(inputs)
    })
    .unwrap();
    assert_eq!(report.context_store.unique_objects, 1);
    assert_eq!(report.context_store.dedup_hits, 1);
    let result = report.workflows[0].nodes[1].result.as_ref().unwrap();
    assert_eq!(result["source"]["goal"], "验证工作流");
    assert!(result["source"].get("details").is_none());
}

#[test]
fn a_single_agent_shares_admission_across_workflows() {
    let config = Config {
        agent_resources: std::collections::BTreeMap::from([("shared".into(), Resources::NODE)]),
        ..Config::default()
    };
    let plans = (0..3)
        .map(|id| Workflow {
            id: format!("workflow-{id}"),
            arrival_ms: 0,
            deadline_ms: None,
            nodes: vec![Node {
                agent: Some("shared".into()),
                ..node("wait", &[], Operation::Sleep { milliseconds: 5 })
            }],
        })
        .collect();
    let report = execute(plans, &config, memory(), |node, inputs| {
        node.operation.run(inputs)
    })
    .unwrap();
    assert_eq!(report.peak_active, 1);
    assert_eq!(report.resources_remaining, Resources::default());
}

#[test]
fn agent_hub_quota_applies_to_syscalls_and_workflow_admission() {
    let registry = AgentRegistry::default();
    let mut kernel = KernelServices::open(None).unwrap();
    kernel.set_agent_registry(registry.clone());
    let app = "test/app";
    let mut hub = AgentHub::default();
    hub.publish(
        Manifest {
            app_id: app.into(),
            name: "Test application".into(),
            version: "1".into(),
            author: "test".into(),
            description: String::new(),
            required_syscalls: vec!["llm".into(), "tool".into()],
            allowed_tools: None,
            resource_quota: ResourceQuota {
                resources: Resources::CAPACITY,
                max_concurrent: 1,
                max_model_calls: 1,
                max_tokens: 1024,
            },
        },
        |client, _| client.query("llm", json!({})),
    )
    .unwrap();
    let first = hub
        .run(app, None, "tester", &mut kernel, &json!({}))
        .unwrap();
    assert_eq!(first["output"]["response"]["status_code"], 200);
    assert_eq!(first["acb_snapshot"]["active_tasks"], 0);
    assert_eq!(first["acb_snapshot"]["max_concurrent"], 1);
    let second = hub
        .run(app, None, "tester", &mut kernel, &json!({}))
        .unwrap();
    assert_eq!(second["output"]["response"]["status_code"], 429);
    let oversized = json!({"resources":{"pids":Resources::CAPACITY.pids + 1}});
    assert!(kernel.begin_query_agent(app, &oversized).is_err());
    let lease = kernel.begin_query_agent(app, &json!({})).unwrap().unwrap();
    assert!(registry.try_start(app).is_none());
    drop(lease);
    assert_eq!(
        registry.snapshot()[app].allocated,
        Some(Resources::default())
    );

    let plan = workflow(
        (0..3)
            .map(|index| Node {
                agent: Some(app.into()),
                ..node(
                    &index.to_string(),
                    &[],
                    Operation::Sleep { milliseconds: 5 },
                )
            })
            .collect(),
    );
    let report = execute_controlled(
        vec![plan],
        &Config::default(),
        memory(),
        &registry,
        |node, inputs| node.operation.run(inputs),
    )
    .unwrap();
    assert!(report.workflows[0].successful);
    assert_eq!(report.peak_active, 1);
}

#[test]
fn version_zero_database_can_be_reopened_and_resumed() {
    let root = std::env::temp_dir().join(format!("rust-runtime-legacy-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let db = rusqlite::Connection::open(root.join("workflows.sqlite3")).unwrap();
    db.execute_batch(
        "CREATE TABLE workflows(id TEXT PRIMARY KEY, plan TEXT NOT NULL, nodes TEXT NOT NULL)",
    )
    .unwrap();
    let input =
        json!({"id":"old", "nodes":[{"id":"answer","operation":{"type":"mock","response":7}}]});
    let nodes = json!([{"id":"answer","state":"succeeded","attempts":1,"result":7,
                        "error":null,"queue_wait_ms":0,"execution_ms":0}]);
    db.execute(
        "INSERT INTO workflows VALUES (?, ?, ?)",
        rusqlite::params!["old", input.to_string(), nodes.to_string()],
    )
    .unwrap();
    drop(db);
    let store = Store::open(&root).unwrap();
    let report = execute(
        vec![serde_json::from_value(input).unwrap()],
        &Config::default(),
        Execution {
            store: Some(&store),
            resume: true,
        },
        |_, _| unreachable!(),
    )
    .unwrap();
    assert_eq!(report.workflows[0].nodes[0].result, Some(json!(7)));
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn stateful_tool_writes_are_not_replayable() {
    let node: rust_runtime::Node = serde_json::from_value(serde_json::json!({"id":"write", "operation":{"type":"syscall", "query_type":"tool", "query_data":{"tool_calls":[{"name":"file.write", "parameters":{"path":"a", "content":"b"}}]}}})).unwrap();
    assert!(!node.can_replay());
    assert!(node.operation.requires_kernel_tool());
    let read: rust_runtime::Node = serde_json::from_value(serde_json::json!({"id":"read", "operation":{"type":"syscall", "query_type":"tool", "query_data":{"tool_calls":[{"name":"file.read", "parameters":{"path":"a"}}]}}})).unwrap();
    assert!(read.can_replay());
    assert!(read.operation.requires_kernel_tool());
}

#[test]
fn listing_and_deleting_use_exact_directory_boundaries() {
    use rust_runtime::QueryRequest;

    let mut kernel = KernelServices::open(None).unwrap();
    let mut storage = |operation: &str, path: &str| {
        let value = kernel.query(QueryRequest {
            agent_name: Some("test".into()),
            query_type: "storage".into(),
            query_data: json!({"operation_type":operation,"params":{"path":path,"content":"data"}}),
            user_id: None,
        });
        value["response"].clone()
    };
    for path in ["目录/甲", "目录/子/乙", "目录0/丙", "目录!/丁"] {
        assert_eq!(storage("write", path)["status_code"], 200);
    }
    assert_eq!(storage("write", "目录/甲")["status_code"], 200);
    let entries = storage("list", "目录");
    let entries: Vec<String> =
        serde_json::from_str(entries["response_message"].as_str().unwrap()).unwrap();
    assert_eq!(entries, ["子", "甲"]);
    assert_eq!(storage("delete_dir", "目录")["status_code"], 200);
    assert_eq!(storage("read", "目录/子/乙")["status_code"], 404);
    assert_eq!(storage("read", "目录0/丙")["response_message"], "data");
    assert_eq!(storage("read", "目录!/丁")["response_message"], "data");
}
