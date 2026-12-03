use rust_runtime::{
    Config, Execution, KernelServices, Node, Policy, Resources, Result, Workflow, execute,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, num::NonZeroU32, time::Instant};

const PATTERN: [&str; 6] = ["long", "mixed", "short", "short", "mixed", "short"];

pub fn single() -> Result<Value> {
    let nodes: Vec<_> = [("long", 6, 500, 8), ("short", 3, 150, 32)]
        .into_iter()
        .flat_map(|(kind, count, cpu, memory)| {
            (1..=count).map(move |index| {
                json!({"id":format!("{kind}-{index}"),"agent":kind,
            "resources":{"cpu_milli":cpu,"memory_bytes":memory*1024*1024,"pids":1},
            "operation":{"type":"mock","response":null}})
            })
        })
        .collect();
    let plan: Workflow =
        serde_json::from_value(json!({"id":"scheduling-comparison","nodes": nodes }))?;
    let temp = tempfile::tempdir()?;
    let order = [Policy::Fifo, Policy::Drf, Policy::Drf, Policy::Fifo];
    let mut trials = Vec::new();
    let mut digests = Vec::new();
    for (run, policy) in order.into_iter().enumerate() {
        let folder = temp.path().join(run.to_string());
        std::fs::create_dir(&folder)?;
        let config = Config {
            slots: 2,
            per_workflow: 2,
            policy,
            ..Config::default()
        };
        let start = Instant::now();
        let report = execute(
            vec![plan.clone()],
            &config,
            Execution {
                store: None,
                resume: false,
            },
            |node, _| {
                let mut digest = [0u8; 32];
                let started = start.elapsed().as_secs_f64() * 1000.0;
                let iterations = if node.agent.as_deref() == Some("long") {
                    850_000
                } else {
                    12_000
                };
                ring::pbkdf2::derive(
                    ring::pbkdf2::PBKDF2_HMAC_SHA256,
                    NonZeroU32::new(iterations).unwrap(),
                    b"aios-scheduling-v1",
                    node.id.as_bytes(),
                    &mut digest,
                );
                std::fs::write(folder.join(&node.id), digest).map_err(|e| e.to_string())?;
                let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
                Ok(json!({"id":node.id,"agent":node.agent,"wait_ms":started,
                "finish_ms":start.elapsed().as_secs_f64()*1000.0,"digest":digest}))
            },
        )?;
        let workflow = &report.workflows[0];
        let mut timeline: Vec<_> = workflow
            .nodes
            .iter()
            .filter_map(|node| node.result.clone())
            .collect();
        timeline.sort_by(|a, b| number(&a["wait_ms"]).total_cmp(&number(&b["wait_ms"])));
        let waits: Vec<_> = timeline
            .iter()
            .filter(|row| row["agent"] == "short")
            .map(|row| number(&row["wait_ms"]))
            .collect();
        let mut finishes: Vec<_> = timeline
            .iter()
            .filter(|row| row["agent"] == "long")
            .map(|row| number(&row["finish_ms"]))
            .collect();
        finishes.sort_by(f64::total_cmp);
        let states: BTreeMap<_, _> = workflow
            .nodes
            .iter()
            .map(|node| (&node.id, node.state))
            .collect();
        let hashes: BTreeMap<_, _> = timeline
            .iter()
            .map(|row| (row["id"].to_string(), row["digest"].clone()))
            .collect();
        digests.push(hashes);
        trials.push(json!({"policy":policy,"duration_ms":workflow.latency_ms,"timeline":timeline,
            "short_first_ms":waits.first(),"short_p95_ms":percentile(&waits),"short_completed":waits.len(),
            "long_completed":finishes.len(),"long_completion_ms":finishes,"states":states,
            "used_after":report.resources_remaining,"resources_released":report.resources_remaining==Resources::default()}));
    }
    let same = digests[0].len() == 9 && digests.iter().all(|output| *output == digests[0]);
    let summaries: BTreeMap<_, _> = ["fifo", "drf"]
        .into_iter()
        .map(|policy| {
            let runs: Vec<_> = trials
                .iter()
                .filter(|trial| trial["policy"] == policy)
                .collect();
            let result: BTreeMap<_, _> = ["short_first_ms", "short_p95_ms", "duration_ms"]
                .into_iter()
                .map(|field| {
                    let values: Vec<_> =
                        runs.iter().filter_map(|run| run[field].as_f64()).collect();
                    (
                        field,
                        (values.len() == 2).then(|| (values[0] + values[1]) / 2.0),
                    )
                })
                .collect();
            (policy, result)
        })
        .collect();
    let verified = same
        && trials
            .iter()
            .all(|trial| trial["resources_released"] == true);
    Ok(
        json!({"workers":2,"trials":trials,"summaries":summaries,"same_outputs":same,"verified":verified,
        "workload":{"long":{"count":6,"iterations":850000,"resources":{"cpu_milli":500,"memory_bytes":8388608,"pids":1}},
            "short":{"count":3,"iterations":12000,"resources":{"cpu_milli":150,"memory_bytes":33554432,"pids":1}}}}),
    )
}

pub fn mixed(count: usize) -> Result<Value> {
    if !(6..=120).contains(&count) {
        return Err("trial size must be 6–120".into());
    }
    let refs: Value = serde_json::from_str(include_str!("../assets/engineering-reference.json"))?;
    let order = [
        Policy::Fifo,
        Policy::Drf,
        Policy::CriticalPath,
        Policy::CriticalPath,
        Policy::Drf,
        Policy::Fifo,
    ];
    let plans: Vec<_> = (0..count).map(|index| {
        let id = format!("mixed-load-{index:03}");
        let kind = PATTERN[index % PATTERN.len()];
        let node = |name, dependencies: &[&str], estimate, operation: Value|
            json!({"id":name,"depends_on":dependencies,"estimate_ms":estimate,"operation":operation});
        let mock = |name, label: &str, dependencies: &[&str]| node(name,dependencies,32,json!({"type":"syscall",
            "query_type":"llm","query_data":{"model":"mock-aios-core","max_new_tokens":128,
                "messages":[{"role":"user","content":format!("{label} for {id}")}]}}));
        let verify = |dependencies: &[&str]| node("verify",dependencies,195,json!({"type":"syscall",
            "query_type":"tool","query_data":{"tool_calls":[{"name":"project.patch_check",
                "parameters":{"project":"json_pointer","files":refs["json_pointer"]["files"]}}]}}));
        let (deadline, nodes) = match kind {
            "short" => (250,vec![mock("answer","Summarize the input label",&[])]),
            "long" => (2500,vec![verify(&[])]),
            _ => (1350,vec![node("index",&[],75,json!({"type":"text_stats","text":"controlled project review text"})),
                mock("plan","Plan the validation",&[]),verify(&["plan"]),mock("report","Report completion",&["index","verify"])]),
        };
        serde_json::from_value::<Workflow>(json!({"id":id,"arrival_ms":index*24,"deadline_ms":deadline,"nodes":nodes}))
    }).collect::<serde_json::Result<_>>()?;
    let mut trials = Vec::new();
    let mut outputs = Vec::new();
    for policy in order {
        let config = Config {
            policy,
            ..Config::default()
        };
        let report = execute(
            plans.clone(),
            &config,
            Execution {
                store: None,
                resume: false,
            },
            execute_node,
        )?;
        let workflows: Vec<_> = report.workflows.iter().enumerate().map(|(index,job)| {
            let mut results = BTreeMap::new();
            let mut success = job.successful;
            for node in &job.nodes {
                if node.id == "verify" {
                    if let Some(result) = &node.result {
                        success &= result["success"] == true && result["tests_intact"] == true;
                        results.insert(&node.id,json!({"source_sha256":result["source_sha256"],
                            "public":result["public"]["passed"],"heldout":result["heldout"]["passed"]}));
                    }
                } else {
                    results.insert(&node.id,json!(node.result));
                }
            }
            let digest = format!("{:x}",Sha256::digest(json!(results).to_string().as_bytes()));
            json!({"id":job.id,"kind":PATTERN[index%PATTERN.len()],"latency_ms":job.latency_ms,
                "planned_ms":plans[index].arrival_ms,"deadline_ms":plans[index].deadline_ms,
                "deadline_met":job.deadline_met,"nodes":job.nodes,"success":success,"digest":digest})
        }).collect();
        outputs.push(
            workflows
                .iter()
                .map(|job| (job["success"] == true, job["digest"].clone()))
                .collect::<Vec<_>>(),
        );
        trials.push(json!({"policy":policy,"workflows":workflows,"used_after":report.resources_remaining,
            "peak_active":report.peak_active,"resources_released":report.resources_remaining==Resources::default()}));
    }
    let same =
        outputs.iter().all(|output| *output == outputs[0]) && outputs[0].iter().all(|(ok, _)| *ok);
    let summaries: BTreeMap<_, _> = ["fifo", "drf", "critical_path"]
        .into_iter()
        .map(|policy| {
            let jobs: Vec<_> = trials
                .iter()
                .filter(|trial| trial["policy"] == policy)
                .flat_map(|trial| trial["workflows"].as_array().into_iter().flatten())
                .collect();
            let mut latencies: Vec<_> = jobs.iter().map(|job| number(&job["latency_ms"])).collect();
            latencies.sort_by(f64::total_cmp);
            (
                policy,
                json!({"sample_size":jobs.len(),"workflow_p95_ms":percentile(&latencies),
            "deadline_met":jobs.iter().filter(|job| job["deadline_met"] == true).count()}),
            )
        })
        .collect();
    let verified = same
        && trials
            .iter()
            .all(|trial| trial["resources_released"] == true);
    Ok(
        json!({"jobs_per_trial":count,"slots":4,"aging_ms":350,"arrival_step_ms":24,"sorting":order,"trials":trials,
        "summaries":summaries,"deadlines_ms":{"long":2500,"mixed":1350,"short":250},"same_outputs":same,"verified":verified}),
    )
}

fn execute_node(node: &Node, _: &BTreeMap<String, Value>) -> std::result::Result<Value, String> {
    if node.id == "verify" {
        return crate::worker::run_direct(node, std::time::Duration::from_secs(10))
            .map(|(value, _)| value);
    }
    KernelServices::open(None)
        .map_err(|e| e.to_string())?
        .execute_node(node, &BTreeMap::new())
}

fn number(value: &Value) -> f64 {
    value.as_f64().unwrap_or_default()
}
fn percentile(values: &[f64]) -> Option<f64> {
    values
        .get((values.len() * 95).div_ceil(100).saturating_sub(1))
        .copied()
}
