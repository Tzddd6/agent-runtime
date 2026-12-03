use crate::Request;
use rust_runtime::{BatchReport, ContextStore, MailRequest, Mailbox, Result};
use serde_json::{Value, json};

pub fn workflow(
    id: &str,
    preset: &str,
    prompt: &str,
    workers: u64,
    deadline: Option<u64>,
    policy: &str,
) -> Result<Request> {
    let node = |name: &str, deps: &[&str], operation: Value| {
        json!({"id":name,"depends_on":deps,"agent":format!("{id}-{name}"),
            "operation":{"type":"task","options":{"declarative":true},"operation":operation}})
    };
    let syscall = |name: &str, deps: &[&str], kind: &str, data: Value| {
        node(
            name,
            deps,
            json!({"type":"syscall","query_type":kind,"query_data":data}),
        )
    };
    let tool = |name: &str, deps: &[&str], tool_name: &str, args: Value| {
        syscall(
            name,
            deps,
            "tool",
            json!({"tool_calls":[{"name":tool_name,"parameters":args}]}),
        )
    };
    let nodes = match preset {
        "document" => vec![
            tool("stats", &[], "text.stats", json!({"text":prompt})),
            node("report", &["stats"], json!({"type":"collect"})),
        ],
        "dynamic" => {
            let mut extra = node(
                "extra",
                &["plan"],
                json!({"type":"sleep","milliseconds":150}),
            );
            extra["wire_into"] = json!(["report"]);
            let mut plan = node("plan", &[], json!({"type":"mock","response":{"ready":true}}));
            plan["operation"]["options"]["spawn_tasks"] = json!([extra]);
            vec![
                plan,
                node(
                    "analysis",
                    &["plan"],
                    json!({"type":"sleep","milliseconds":150}),
                ),
                node(
                    "probe",
                    &["plan"],
                    json!({"type":"fail","message":"Synthetic isolated branch failure"}),
                ),
                node("probe_report", &["probe"], json!({"type":"collect"})),
                node("report", &["analysis"], json!({"type":"collect"})),
            ]
        }
        "kernel" => vec![
            tool(
                "calculate",
                &[],
                "math.calculate",
                json!({"expression":"(12+3)*2"}),
            ),
            syscall(
                "remember",
                &[],
                "memory",
                json!({"operation_type":"add_memory","user_id":"local","params":{"content":"native kernel verification"}}),
            ),
            syscall(
                "store",
                &[],
                "storage",
                json!({"operation_type":"write","params":{"path":format!("verification/{id}.txt"),"content":"native verification"}}),
            ),
        ],
        "resources" => (0..4)
            .map(|index| {
                let mut value = tool(
                    &format!("worker-{index}"),
                    &[],
                    "runtime.load",
                    json!({"seconds":0.4,"memory_mib":8}),
                );
                value["resources"] = json!({"cpu_milli":250,"memory_bytes":67108864,"pids":4});
                value["estimate_ms"] = json!(450);
                value
            })
            .collect(),
        "litecua" => vec![
            tool("observe_boot", &[], "litecua/observe", json!({})),
            tool(
                "click_search",
                &["observe_boot"],
                "litecua/click",
                json!({"element_id":"input_search_bar"}),
            ),
            tool(
                "type_query",
                &["click_search"],
                "litecua/type",
                json!({"element_id":"input_search_bar","text":if prompt.is_empty() {"AIOS LiteCUA"} else {prompt},"append":false}),
            ),
            tool(
                "restore_boot",
                &["type_query"],
                "litecua/snapshot",
                json!({"action":"restore","name":"boot"}),
            ),
        ],
        _ => return Err("unsupported workflow preset".into()),
    };
    let value = json!({"config":{"slots":workers,"per_workflow":workers,"policy":policy},
        "workflows":[{"id":id,"deadline_ms":deadline,"nodes":nodes}]});
    Ok(serde_json::from_value(value)?)
}

pub fn report(batch: BatchReport) -> Value {
    let Some(workflow) = batch.workflows.first() else {
        return json!({"status":"failed","error":"missing workflow report"});
    };
    let mut states = serde_json::Map::new();
    let mut attempts = serde_json::Map::new();
    let mut results = serde_json::Map::new();
    let mut events = Vec::new();
    for node in &workflow.nodes {
        let state = json!(node.state);
        states.insert(node.id.clone(), state.clone());
        attempts.insert(node.id.clone(), json!(node.attempts));
        if let Some(result) = &node.result {
            results.insert(node.id.clone(), result.clone());
        } else if let Some(detail) = &node.error {
            results.insert(node.id.clone(), json!({"error":detail}));
        }
        events.push(
            json!({"task_id":node.id,"state":state,"attempt":node.attempts,"error":node.error}),
        );
    }
    json!({"status":if workflow.successful {"succeeded"} else {"completed_with_failures"},
        "workflow_id":workflow.id,"states":states,"attempts":attempts,"results":results,"events":events,
        "context_refs":workflow.context_refs,"context_stats":batch.context_store,"workflow":workflow})
}

pub fn exchange(
    id: &str,
    prompt: &str,
    contexts: &mut ContextStore,
    mailbox: &mut Mailbox,
) -> Result<Value> {
    let sender = format!("{id}-sender");
    let recipient = format!("{id}-recipient");
    let holder = format!("workflow:{id}");
    let delivered = (|| {
        let send_token = mailbox.issue_token(&sender)?;
        let receive_token = mailbox.issue_token(&recipient)?;
        let reference = contexts.put_held(
            &sender,
            &holder,
            &json!({"summary":if prompt.is_empty() {"native IPC fixture"} else {prompt}}),
        )?;
        let message = mailbox.send(
            contexts,
            &sender,
            &send_token,
            MailRequest {
                request_id: id.into(),
                recipient: recipient.clone(),
                payload: json!({"reference":reference}),
                context_refs: vec![reference.clone()],
            },
        )?;
        let deliveries = mailbox.receive(&recipient, &receive_token, 1)?;
        let delivery = deliveries.first().ok_or("missing IPC delivery")?;
        let result = contexts.get(&reference, &recipient)?;
        let acked = mailbox.ack(&recipient, &receive_token, &delivery.id)?;
        Ok(json!({"received":result,"message_id":message.id,"acknowledged":acked}))
    })();
    mailbox.revoke_token(&sender);
    mailbox.revoke_token(&recipient);
    contexts.release_agent(&recipient)?;
    if delivered.is_err() {
        contexts.release_agent(&holder)?;
    }
    delivered
}
