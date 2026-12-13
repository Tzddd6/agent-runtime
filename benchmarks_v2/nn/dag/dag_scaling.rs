//! Eight deterministic dependency chains. Times the native engine, including validation,
//! admission, event and report construction, excluding the graph input and runtime startup.
use aios_scheduler::drf::DRFAdmissionController;
use aios_workflow::checkpoint::measure_syncs;
use aios_workflow::dag::DagNodeSpec;
use aios_workflow::engine::{
    NativeWorkflowEngine, SchedulingStrategy, TaskFuture, WorkflowRunOptions,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::Instant;

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let n: usize = args
        .next()
        .ok_or("missing node count")?
        .parse()
        .map_err(|_| "invalid size")?;
    let strategy = match args.next().as_deref() {
        Some("drf") | None => SchedulingStrategy::Drf,
        Some("critical_path") => SchedulingStrategy::CriticalPath,
        Some("fifo") => SchedulingStrategy::Fifo,
        _ => return Err("expected drf, critical_path, or fifo".into()),
    };
    let checkpoint = args.next().map(std::path::PathBuf::from);
    let durable = checkpoint.is_some();
    let drf = DRFAdmissionController::new(2000, 1024 * 1024 * 1024, 128, 2.0, 1000, 2_000_000);
    let engine = NativeWorkflowEngine::new(drf, Arc::new(AtomicBool::new(true)), checkpoint)?;
    const WIDTH: usize = 8;
    let tasks = (0..n)
        .map(|i| {
            let mut task = DagNodeSpec::new(format!("n{i}"));
            task.agent = Some(format!("a{}", i % WIDTH));
            if i >= WIDTH {
                task.depends_on.push(format!("n{}", i - WIDTH));
            }
            task
        })
        .collect();
    let options = WorkflowRunOptions {
        strategy,
        max_workers: WIDTH,
        ..Default::default()
    };
    let exec = Arc::new(
        |task: DagNodeSpec, inputs: BTreeMap<String, Value>, attempt: u32| -> TaskFuture {
            Box::pin(async move {
                if inputs.len() != task.depends_on.len() || attempt != 1 {
                    return Err("invalid attempt or input count".into());
                }
                Ok(json!(
                    inputs.values().next().and_then(Value::as_u64).unwrap_or(0) + 1
                ))
            })
        },
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .map_err(|e| e.to_string())?;
    let t = Instant::now();
    let (report, syncs) = runtime.block_on(measure_syncs(engine.run_workflow(
        "dag_scaling",
        tasks,
        options,
        exec,
    )));
    let elapsed_us = t.elapsed().as_micros();
    let r = report?;
    if r.states.len() != n
        || r.events.len() != n * 2
        || !(0..n).all(|i| {
            let id = format!("n{i}");
            r.states.get(&id).is_some_and(|s| s == "succeeded")
                && r.attempts.get(&id) == Some(&1)
                && r.results.get(&id).and_then(Value::as_u64) == Some((1 + i / WIDTH) as u64)
        })
    {
        return Err("DAG validation failed".into());
    }
    println!(
        "{}",
        json!({"nodes":n,"width":WIDTH,"strategy":r.strategy,"elapsed_us":elapsed_us,
       "engine_ms":r.latency_ms,"completed":r.results.len(),"events":r.events.len(),"durable":durable,
       "sync_count":syncs.count,"sync_us":syncs.elapsed_us,"disabled":std::env::var("AIOS_NN_DISABLE").unwrap_or_default()})
    );
    Ok(())
}
