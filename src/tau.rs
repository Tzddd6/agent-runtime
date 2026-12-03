use crate::{KernelServices, QueryRequest, Result};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{BufRead, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::Instant,
};

const CNY_UNITS: u64 = 100_000_000;
const MAX_PROMPT: u64 = 1_048_576;
const MAX_OUTPUT: u64 = 4096;

#[derive(Default)]
struct BudgetState {
    spent: u64,
    calls: u64,
    reservations: BTreeMap<u64, (u64, u64)>,
}

pub struct EvaluationBudget {
    limit: u64,
    max_calls: u64,
    ledger: Option<PathBuf>,
    _ledger_lock: Option<File>,
    state: Mutex<BudgetState>,
}

pub struct Reservation {
    id: u64,
    peak: u64,
}

impl EvaluationBudget {
    pub fn new(limit: f64, max_calls: u64, ledger: Option<PathBuf>) -> Result<Self> {
        if !limit.is_finite()
            || limit <= 0.0
            || max_calls == 0
            || limit * CNY_UNITS as f64 > u64::MAX as f64
        {
            return Err("finite positive budget required".into());
        }
        let limit = (limit * CNY_UNITS as f64).floor() as u64;
        let (lock, state) = if let Some(path) = &ledger {
            std::fs::create_dir_all(parent_directory(path))?;
            let mut lock_path = path.as_os_str().to_os_string();
            lock_path.push(".lock");
            let lock = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(lock_path)?;
            lock.try_lock()
                .map_err(|_| "evaluation ledger is already open")?;
            let state = match File::open(path) {
                Ok(file) => {
                    let saved: Value = serde_json::from_reader(file)?;
                    if saved["limit_cny"].as_f64() != Some(money(limit))
                        || saved
                            .get("max_calls")
                            .is_some_and(|value| value.as_u64() != Some(max_calls))
                    {
                        return Err("evaluation ledger limit mismatch".into());
                    }
                    let spent = saved["spent_or_reserved_cny"]
                        .as_f64()
                        .filter(|spent| *spent >= 0.0 && *spent <= money(limit))
                        .map(|spent| (spent * CNY_UNITS as f64).round() as u64)
                        .ok_or("invalid ledger balance")?;
                    let calls = saved["calls"]
                        .as_u64()
                        .filter(|calls| *calls <= max_calls)
                        .ok_or("invalid ledger call count")?;
                    BudgetState {
                        spent,
                        calls,
                        ..BudgetState::default()
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    BudgetState::default()
                }
                Err(error) => return Err(error.into()),
            };
            (Some(lock), state)
        } else {
            (None, BudgetState::default())
        };
        let budget = Self {
            limit,
            max_calls,
            ledger,
            _ledger_lock: lock,
            state: Mutex::new(state),
        };
        {
            let state = budget
                .state
                .lock()
                .map_err(|_| "evaluation budget unavailable")?;
            budget.persist(state.spent, state.calls)?;
        }
        Ok(budget)
    }

    pub fn reserve(&self, output_tokens: u64) -> Result<Reservation> {
        if !(1..=MAX_OUTPUT).contains(&output_tokens) {
            return Err("invalid output token allowance".into());
        }
        let peak = MAX_PROMPT * 200 + output_tokens * 800;
        let mut state = self
            .state
            .lock()
            .map_err(|_| "evaluation budget unavailable")?;
        if state.calls >= self.max_calls || peak > self.limit.saturating_sub(state.spent) {
            return Err("evaluation budget exhausted".into());
        }
        let id = state.calls + 1;
        let spent = state.spent + peak;
        self.persist(spent, id)?;
        state.calls = id;
        state.spent = spent;
        state.reservations.insert(id, (peak, output_tokens));
        Ok(Reservation { id, peak })
    }

    pub fn settle(&self, reservation: Reservation, usage: &Value) -> Result<Option<f64>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "evaluation budget unavailable")?;
        let &(peak, output_budget) = state
            .reservations
            .get(&reservation.id)
            .filter(|(peak, _)| *peak == reservation.peak)
            .ok_or("unknown budget reservation")?;
        let prompt = usage["prompt_tokens"].as_u64().filter(|n| *n <= MAX_PROMPT);
        let output = usage["completion_tokens"]
            .as_u64()
            .filter(|n| *n <= output_budget);
        let (Some(prompt), Some(output)) = (prompt, output) else {
            state.reservations.remove(&reservation.id);
            return Ok(None);
        };
        let hits = usage["prompt_cache_hit_tokens"]
            .as_u64()
            .filter(|n| *n <= prompt)
            .unwrap_or_default();
        let cost = (prompt - hits) * 200 + hits * 4 + output * 800;
        let spent = state.spent - peak + cost;
        self.persist(spent, state.calls)?;
        state.spent = spent;
        state.reservations.remove(&reservation.id);
        Ok(Some(money(cost)))
    }

    pub fn snapshot(&self) -> Result<Value> {
        let state = self
            .state
            .lock()
            .map_err(|_| "evaluation budget unavailable")?;
        Ok(self.summary(state.spent, state.calls))
    }

    fn summary(&self, spent: u64, calls: u64) -> Value {
        json!({"limit_cny":money(self.limit),"spent_or_reserved_cny":money(spent),"calls":calls,"max_calls":self.max_calls})
    }

    fn retain(&self, reservation: Reservation) -> Result<()> {
        self.state
            .lock()
            .map_err(|_| "evaluation budget unavailable")?
            .reservations
            .remove(&reservation.id);
        Ok(())
    }

    fn persist(&self, spent: u64, calls: u64) -> Result<()> {
        if let Some(file) = &self.ledger {
            let directory = parent_directory(file);
            let mut temporary = tempfile::NamedTempFile::new_in(directory)?;
            serde_json::to_writer(&mut temporary, &self.summary(spent, calls))?;
            temporary.flush()?;
            temporary.as_file().sync_all()?;
            temporary.persist(file)?;
            #[cfg(unix)]
            File::open(directory)?.sync_all()?;
        }
        Ok(())
    }
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

pub fn serve_session(model: &str, ledger: PathBuf, cny: f64, max_calls: u64) -> Result<()> {
    use std::sync::Arc;
    if model.is_empty() || model == "mock-aios-core" {
        return Err("a frozen provider model is required".into());
    }
    let host = Arc::new(crate::model_host::ModelHost::start(
        &std::env::current_exe()?,
    )?);
    let status = host.request("evaluation_ready", &json!(model), &mut |_| {})?;
    if status["ready"] != true {
        return Err(
            "evaluation requires a configured provider and credentials for the frozen model".into(),
        );
    }
    let mut task_kernel = None;
    let budget = EvaluationBudget::new(cny, max_calls, Some(ledger))?;
    let mut out = std::io::stdout().lock();
    writeln!(out, "{}", json!({"ready":true,"budget":budget.snapshot()?}))?;
    out.flush()?;
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        let response = serde_json::from_str::<Value>(&line)
            .map_err(|_| "invalid evaluation request".into())
            .and_then(|request| {
                if request["operation"] == "budget" {
                    return Ok(json!({"budget":budget.snapshot()?}));
                }
                session_turn(model, &budget, &mut task_kernel, &host, request)
            });
        let value = response.unwrap_or_else(|error| json!({"error": error.to_string()}));
        writeln!(out, "{value}")?;
        out.flush()?;
    }
    Ok(())
}

fn session_turn(
    model: &str,
    budget: &EvaluationBudget,
    task_kernel: &mut Option<(u64, KernelServices)>,
    host: &std::sync::Arc<crate::model_host::ModelHost>,
    request: Value,
) -> Result<Value> {
    let actor = request["actor"]
        .as_str()
        .filter(|actor| matches!(*actor, "agent" | "simulator" | "judge"))
        .ok_or("invalid evaluation actor")?;
    let arm = request["arm"]
        .as_str()
        .filter(|arm| matches!(*arm, "runtime" | "direct"))
        .ok_or("invalid evaluation arm")?;
    let task = request["task"].as_u64().ok_or("invalid evaluation task")?;
    let mut data = request["query"].clone();
    if request["operation"] != "complete" || data["model"] != model || !data["messages"].is_array()
    {
        return Err("invalid frozen evaluation input".into());
    }
    let max_tokens = data["max_new_tokens"]
        .as_u64()
        .ok_or("invalid output allowance")?;
    let use_kernel = arm == "runtime" && actor == "agent";
    if use_kernel
        && task_kernel
            .as_ref()
            .is_none_or(|(current, _)| *current != task)
    {
        if task_kernel
            .as_ref()
            .is_some_and(|(current, _)| *current > task)
        {
            return Err("evaluation task sequence cannot move backwards".into());
        }
        let mut kernel = KernelServices::open_with_model_host(None, host.clone())?;
        kernel.register_model_budget("tau-agent", 256, 524_288);
        *task_kernel = Some((task, kernel));
    }
    let reservation = budget.reserve(max_tokens)?;
    let started = Instant::now();
    data["stream"] = json!(false);
    let (response, syscall, waiting) = if use_kernel {
        let (_, kernel) = task_kernel.as_mut().expect("evaluation kernel initialized");
        let output = kernel.query(QueryRequest {
            agent_name: Some("tau-agent".into()),
            query_type: "llm".into(),
            query_data: data,
            user_id: None,
        });
        let waiting: f64 = output["metrics"]["waiting_times"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_f64)
            .sum();
        (
            output["response"].clone(),
            output["syscall_id"].clone(),
            Some(waiting),
        )
    } else {
        (host.complete(&data, &mut |_| {}), Value::Null, None)
    };
    let succeeded = response["status_code"] == 200
        && response["finished"] == true
        && response["error"].is_null();
    let usage = &response["usage"];
    let peak = money(reservation.peak);
    let cost = if succeeded {
        budget.settle(reservation, usage)?
    } else {
        budget.retain(reservation)?;
        None
    };
    let record = json!({"actor":actor,"arm":arm,"calls":1,"status":if succeeded {"succeeded"} else {"failed"},
        "syscall_id":syscall,"queue_wait_seconds":waiting,"seconds":started.elapsed().as_secs_f64(),
        "usage":usage,"reserved_peak_cny":peak,"settled_cost_cny":cost});
    Ok(json!({"response":response,"record":record}))
}

pub struct TauBridge {
    pub budget: EvaluationBudget,
    records: Vec<Value>,
}

impl TauBridge {
    pub fn new(output: &Path, cny: f64, calls: u64) -> Result<Self> {
        std::fs::create_dir_all(output)?;
        Ok(Self {
            budget: EvaluationBudget::new(cny, calls, Some(output.join("tau_ledger.json")))?,
            records: Vec::new(),
        })
    }

    pub fn generate_turn(
        &mut self,
        kernel: &mut KernelServices,
        agent: &str,
        mut query: Value,
    ) -> Result<Value> {
        if !query.is_object() || !query["messages"].is_array() {
            return Err("invalid evaluation input".into());
        }
        let max_tokens = query
            .get("max_new_tokens")
            .map_or(Some(1024), Value::as_u64)
            .ok_or("invalid output allowance")?;
        let reservation = self.budget.reserve(max_tokens)?;
        let peak = money(reservation.peak);
        query["max_new_tokens"] = json!(max_tokens);
        let started = Instant::now();
        let output = kernel.query(QueryRequest {
            agent_name: Some(agent.into()),
            query_type: "llm".into(),
            query_data: query,
            user_id: None,
        });
        let response = &output["response"];
        let usage = &response["usage"];
        let cost = self.budget.settle(reservation, usage)?;
        let record = json!({"syscall_id":output["syscall_id"],"agent":agent,
            "status":if response["error"].is_null() && response["finished"] == true {"succeeded"} else {"failed"},
            "reserved_peak_cny":peak,"settled_cost_cny":cost,"usage":usage,"seconds":started.elapsed().as_secs_f64()});
        self.records.push(record.clone());
        Ok(json!({"response":response,"record":record}))
    }

    pub fn records(&self) -> &[Value] {
        &self.records
    }
}

fn money(units: u64) -> f64 {
    units as f64 / CNY_UNITS as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persists_reservation_then_settles_usage_before_further_calls() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("ledger.json");
        let budget = EvaluationBudget::new(3.0, 2, Some(path.clone())).unwrap();
        assert!(EvaluationBudget::new(3.0, 2, Some(path.clone())).is_err());
        let first = budget.reserve(1024).unwrap();
        assert!(budget.reserve(1024).is_err());
        let cost = budget
            .settle(
                first,
                &json!({"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":50}),
            )
            .unwrap();
        assert_eq!(cost, Some(0.000262));
        let second = budget.reserve(1024).unwrap();
        assert!(
            budget
                .settle(second, &json!({"completion_tokens":0}))
                .unwrap()
                .is_none()
        );
        assert!(budget.reserve(1).is_err());
        let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(stored, budget.snapshot().unwrap());
        drop(budget);
        let reopened = EvaluationBudget::new(3.0, 2, Some(path)).unwrap();
        assert_eq!(stored, reopened.snapshot().unwrap());
        assert!(reopened.reserve(1).is_err());
    }
}
