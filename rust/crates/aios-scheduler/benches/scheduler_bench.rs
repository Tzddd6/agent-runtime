//! Real scheduler submissions from 1,000 clients released at one monotonic instant.
#![deny(unsafe_code)]

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aios_scheduler::drf::DRFAdmissionController;
use aios_scheduler::resource::ResourceVector;
use aios_scheduler::scheduler::{
    NativeSchedulerEngine, SchedulerPolicy, SyscallOutcome, SyscallTarget,
};
use criterion::{Criterion, Throughput};
use serde::Serialize;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{watch, Semaphore};

const CONCURRENCY: usize = 1_000;
const AGENTS: usize = 16;
const SAMPLES: usize = 20;
const GROUP: &str = "scheduler_1000_concurrent";
const BENCH: &str = "scheduler_1000_concurrent_throughput_and_p99";

// One slot per client, in creation order. A missing slot means the task panicked or timed out.
// The tuple is (offset at submit, offset at receipt, response code, finished without error).
#[derive(Serialize)]
struct Request(u64, u64, u16, bool);

#[derive(Serialize)]
struct Batch {
    wall_ns: u64,
    requests: Vec<Option<Request>>,
}

impl Batch {
    fn succeeded(&self) -> usize {
        self.requests
            .iter()
            .flatten()
            .filter(|r| r.2 == 200 && r.3)
            .count()
    }
}

fn client_runtime() -> Runtime {
    Builder::new_multi_thread()
        .enable_all()
        .thread_name("aios-bench-client")
        .build()
        .unwrap()
}

fn build_scheduler(batch_interval: Duration, agents: &[String]) -> NativeSchedulerEngine {
    let drf = DRFAdmissionController::new(
        100_000,
        64 * 1024 * 1024 * 1024,
        10_000,
        2.0,
        1_000_000,
        100_000_000,
    );
    for agent in agents {
        drf.register_agent(agent, 128, 1_000_000, 100_000_000, None);
    }
    let policy = SchedulerPolicy::Fifo {
        batch_interval,
        cloud_concurrency: 8,
    };
    NativeSchedulerEngine::with_sync_executor(policy, drf, |_| {
        SyscallOutcome::ok(serde_json::Value::Null)
    })
}

async fn batch(
    engine: &NativeSchedulerEngine,
    agents: &[String],
    count: usize,
    cloud: bool,
) -> Batch {
    let targets = [
        SyscallTarget::Llm,
        SyscallTarget::Memory,
        SyscallTarget::Storage,
        SyscallTarget::Tool,
    ];
    let resources = ResourceVector::new(10, 1024 * 1024, 1);
    let ready = Arc::new(Semaphore::new(0));
    let (start, release) = watch::channel(None::<Instant>);
    let mut handles = Vec::with_capacity(count);
    for i in 0..count {
        let engine = engine.clone();
        let mut release = release.clone();
        let ready = Arc::clone(&ready);
        let agent = agents[i % agents.len()].clone();
        let target = if cloud {
            SyscallTarget::Llm
        } else {
            targets[i % targets.len()]
        };
        handles.push(tokio::spawn(async move {
            ready.add_permits(1);
            let origin = release.wait_for(Option::is_some).await.unwrap().unwrap();
            let sent = origin.elapsed().as_nanos() as u64;
            let response = match engine.submit_async(agent, target, cloud, Some(resources), None) {
                Ok(receipt) => receipt.await.ok(),
                Err(_) => None,
            };
            let finished = origin.elapsed().as_nanos() as u64;
            let (code, ok) = response.map_or((0, false), |r| {
                (r.status_code, r.finished && r.error.is_none())
            });
            Request(sent, finished, code, ok)
        }));
    }
    ready.acquire_many(count as u32).await.unwrap().forget();
    let origin = Instant::now();
    start.send(Some(origin)).unwrap();

    let mut requests = Vec::with_capacity(count);
    let collected = tokio::time::timeout(Duration::from_secs(30), async {
        for handle in &mut handles {
            requests.push(handle.await.ok());
        }
    })
    .await;
    if collected.is_err() {
        for task in &handles {
            task.abort();
        }
        requests.resize_with(count, || None);
    }
    let wall_ns = if requests.iter().all(Option::is_some) {
        requests.iter().flatten().map(|r| r.1).max().unwrap()
    } else {
        origin.elapsed().as_nanos() as u64
    };
    Batch { wall_ns, requests }
}

#[derive(Serialize)]
struct Measurements<'a> {
    format: &'static str,
    concurrency: usize,
    groups: &'a VecDeque<Vec<Batch>>,
}

fn save_measurements(path: &Path, groups: &VecDeque<Vec<Batch>>) {
    let mut out =
        BufWriter::new(File::create(path).expect("cannot create raw scheduler measurements"));
    serde_json::to_writer(
        &mut out,
        &Measurements {
            format: "aios-scheduler-common-release-v1",
            concurrency: CONCURRENCY,
            groups,
        },
    )
    .unwrap();
    out.flush().unwrap();
}

fn bench_1000(c: &mut Criterion, agents: &[String], raw: &Path) {
    let rt = client_runtime();
    let engine = build_scheduler(Duration::ZERO, agents);
    engine.start();
    let mut recorded = VecDeque::with_capacity(SAMPLES);
    let mut group = c.benchmark_group(GROUP);
    group.sample_size(SAMPLES);
    group.measurement_time(Duration::from_secs(5));
    group.throughput(Throughput::Elements(CONCURRENCY as u64));
    group.bench_function(BENCH, |b| {
        b.iter_custom(|iters| {
            let mut measured = Vec::with_capacity(iters as usize);
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let stats = rt.block_on(batch(&engine, agents, CONCURRENCY, false));
                let succeeded = stats.succeeded();
                total += Duration::from_nanos(stats.wall_ns);
                measured.push(stats);
                if succeeded != CONCURRENCY {
                    recorded.push_back(measured);
                    save_measurements(raw, &recorded);
                    panic!("only {succeeded}/{CONCURRENCY} requests completed successfully; retained partial samples at {}", raw.display());
                }
            }
            // Criterion calls this closure during warmup, then once per measured sample.
            // The independent verifier matches every retained group against new/sample.json.
            if recorded.len() == SAMPLES { recorded.pop_front(); }
            recorded.push_back(measured);
            total
        });
    });
    group.finish();
    engine.stop();
    if recorded.len() == SAMPLES {
        save_measurements(raw, &recorded);
        let batches = recorded.iter().flatten().count();
        println!(
            "[BENCH_RAW] samples={} batches={batches} requests={} path={}",
            recorded.len(),
            batches * CONCURRENCY,
            raw.display()
        );
    }
}

fn bench_cloud(c: &mut Criterion, agents: &[String]) {
    let rt = client_runtime();
    let engine = build_scheduler(Duration::from_millis(20), agents);
    engine.start();
    let mut group = c.benchmark_group("scheduler_cloud_8way");
    group.sample_size(SAMPLES);
    group.measurement_time(Duration::from_secs(5));
    group.throughput(Throughput::Elements(64));
    group.bench_function("scheduler_cloud_8way_dispatch", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let stats = rt.block_on(batch(&engine, agents, 64, true));
                assert_eq!(stats.succeeded(), 64);
                total += Duration::from_nanos(stats.wall_ns);
            }
            total
        });
    });
    group.finish();
    engine.stop();
}

fn main() {
    let dir = std::env::var_os("CRITERION_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::var_os("CARGO_TARGET_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target"))
                .join("criterion")
        });
    std::fs::create_dir_all(&dir).unwrap();
    let raw = dir.join("requests.json");
    let mut criterion = Criterion::default()
        .output_directory(&dir)
        .configure_from_args();
    let agents: Vec<String> = (0..AGENTS).map(|i| format!("agent-{i:02}")).collect();
    bench_1000(&mut criterion, &agents, &raw);
    bench_cloud(&mut criterion, &agents);
    criterion.final_summary();
}
