use rust_runtime::{KernelServices, QueryRequest};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Semaphore, time::Instant};

pub struct RoundRobin {
    slot: Semaphore,
    slice: Duration,
}

impl RoundRobin {
    pub fn configured() -> Option<Self> {
        if std::env::var("AIOS_SCHEDULER").as_deref() != Ok("rr") {
            return None;
        }
        let milliseconds = std::env::var("AIOS_LLM_SLICE_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(50)
            .clamp(1, 10_000);
        Some(Self {
            slot: Semaphore::new(1),
            slice: Duration::from_millis(milliseconds),
        })
    }

    pub fn accepts(request: &QueryRequest) -> bool {
        request.query_type.eq_ignore_ascii_case("llm")
            && !rust_runtime::model_host::ModelHost::handles_request(&request.query_data)
    }

    pub async fn run<F, Fut>(
        &self,
        kernel: Arc<Mutex<KernelServices>>,
        request: QueryRequest,
        admitted: bool,
        created: f64,
        mut updates: F,
    ) -> Result<Value, String>
    where
        F: FnMut(Value) -> Fut,
        Fut: Future<Output = ()>,
    {
        let delay = request.query_data["per_token_delay"]
            .as_f64()
            .filter(|delay| delay.is_finite())
            .unwrap_or(0.0)
            .clamp(0.0, 0.05);
        let delay = Duration::from_secs_f64(delay);
        let agent = request
            .agent_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or("anonymous_agent")
            .to_owned();
        let services = kernel.clone();
        let (mut result, _active, history) = tokio::task::spawn_blocking(move || {
            let mut kernel = services.lock().map_err(|_| "kernel unavailable")?;
            let lease = if admitted { None } else {
                match kernel.begin_query_agent(&agent, &request.query_data) {
                    Ok(lease) => lease,
                    Err(message) => return Ok::<_, String>((json!({"agent_name":agent,"query_type":"llm",
                        "response":{"status_code":409,"error":message,"response_message":null,"finished":true,"metadata":{}}}), None, None)),
                }
            };
            let result = kernel.query_admitted(request, &mut |_| {});
            let record = if result["response"]["error"].is_null()
                && result["response"]["response_message"].as_str().is_some_and(|message| !message.is_empty()) {
                result["syscall_id"].as_u64().and_then(|id| kernel.take_syscall_record(id))
            } else { None };
            Ok((result, lease, record))
        })
        .await
        .map_err(|error| error.to_string())??;
        if !result["response"]["error"].is_null() {
            return Ok(result);
        }
        let Some(answer) = result["response"]["response_message"].as_str() else {
            return Ok(result);
        };
        let tokens = result["response"]["usage"]["total_tokens"]
            .as_u64()
            .unwrap_or_default();
        let mut remaining = if tokens == 1 {
            vec![answer]
        } else {
            answer.split_inclusive(' ').collect()
        }
        .into_iter()
        .peekable();
        let mut prefix = String::new();
        let mut starts = Vec::new();
        let mut ends = Vec::new();
        let mut waits = Vec::new();
        let mut turns = Vec::new();
        let mut pending_since = created;
        while remaining.peek().is_some() {
            let permit = self
                .slot
                .acquire()
                .await
                .map_err(|_| "scheduler unavailable")?;
            let start = time();
            let deadline = Instant::now() + self.slice;
            let mut chunk = String::new();
            for token in remaining.by_ref() {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                chunk.push_str(token);
                if Instant::now() >= deadline {
                    break;
                }
            }
            let end = time();
            starts.push(start);
            ends.push(end);
            waits.push((start - pending_since).max(0.0));
            turns.push((end - pending_since).max(0.0));
            pending_since = end;
            drop(permit);
            if let Some(history) = &history {
                let mut record = history.clone();
                let finished = remaining.peek().is_none();
                record["status"] = json!(if finished { "done" } else { "suspended" });
                record["slice"] = json!(starts.len());
                record["start_time"] = json!(start);
                record["end_time"] = json!(end);
                record["waiting_time"] = json!(waits.last());
                record["turnaround_time"] = json!(turns.last());
                if finished {
                    record["slices"] = json!(starts.len());
                }
                kernel
                    .lock()
                    .map_err(|_| "kernel unavailable")?
                    .append_syscall_record(record);
            }
            prefix.push_str(&chunk);
            updates(json!({"delta":chunk,"text":prefix,"slice":starts.len()})).await;
            tokio::task::yield_now().await;
        }
        if !starts.is_empty() {
            result["metrics"] = json!({"start_times":starts,"end_times":ends,"waiting_times":waits,
                "turnaround_times":turns,"slices":starts.len()});
        }
        Ok(result)
    }
}

fn time() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}
