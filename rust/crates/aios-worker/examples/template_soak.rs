//! Unscored, delegated NN soak. One service and two templates for the entire run.
//! Arguments: worker_binary work_dir correct_files.json delivery.zip rounds_per_thread
//! stdout is NDJSON. All times ending in _us refer to the same monotonic clock.
#![deny(unsafe_code)]

#[cfg(not(target_os = "linux"))]
fn main() {}

#[cfg(target_os = "linux")]
fn main() -> linux::Result<()> {
    linux::run()
}

#[cfg(target_os = "linux")]
mod linux {
    use aios_proto::{Operation, Receipt, ResourceLimits};
    use aios_worker::oneshot::OneShotZygoteConfig;
    use aios_worker::process_service::WorkerTiming;
    use aios_worker::{
        ExecutorConfig, ProcessService, ProcessServiceConfig, ZIP_ALLOW_LANDLOCK_ENOSYS_ENV,
    };
    use parking_lot::Mutex;
    use serde_json::{json, Value};
    use std::io::{self, Write};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Barrier};
    use std::time::{Duration, Instant};
    use std::{env, fs, process, thread};

    pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
    const LANES: usize = 4;
    const LIMITS: ResourceLimits = ResourceLimits {
        cpu_milli: 400,
        memory_bytes: 128 * 1024 * 1024,
        pids: 8,
    };

    fn require(ok: bool, message: &str) -> Result<()> {
        if !ok {
            return Err(message.into());
        }
        Ok(())
    }

    fn emit(row: Value) -> Result<()> {
        // Serialize outside the stdout lock. Each complete line belongs to one lane.
        let line = serde_json::to_string(&row)?;
        let mut output = io::stdout().lock();
        writeln!(output, "{line}")?;
        output.flush()?;
        Ok(())
    }

    fn children() -> Result<Vec<u32>> {
        let file = format!("/proc/self/task/{}/children", process::id());
        Ok(fs::read_to_string(file)?
            .split_whitespace()
            .map(str::parse::<u32>)
            .collect::<std::result::Result<_, _>>()?)
    }

    fn starttime(pid: u32) -> Result<u64> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
        // comm may contain spaces or parentheses. Field 3 starts after the last ')'.
        let tail = stat.rsplit_once(')').ok_or("invalid template stat")?.1;
        let fields: Vec<_> = tail.split_whitespace().collect();
        require(
            fields.len() >= 20
                && !matches!(fields[0], "Z" | "X")
                && (pid == process::id() || fields[1].parse::<u32>()? == process::id()),
            "dead or reparented process",
        )?;
        Ok(fields[19].parse()?)
    }

    struct Template {
        role: &'static str,
        pid: u32,
        starttime: u64,
    }

    impl Template {
        fn discover(service: &ProcessService) -> Result<[Self; 2]> {
            // Before any attempt the only direct children are the two templates.
            // Templates::iter visits probe (disabled), then ZIP, then judge.
            let pids = children()?;
            let zip = service
                .executor()
                .oneshot_zygote_pid()
                .ok_or("missing ZIP template")?;
            require(
                pids.len() == 2 && pids.contains(&zip),
                "expected two template children",
            )?;
            let judge = pids
                .into_iter()
                .find(|p| *p != zip)
                .ok_or("missing judge template")?;
            Ok([
                Self {
                    role: "judge",
                    pid: judge,
                    starttime: starttime(judge)?,
                },
                Self {
                    role: "zip",
                    pid: zip,
                    starttime: starttime(zip)?,
                },
            ])
        }

        fn sample(&self, origin: Instant, phase: &str) -> Result<()> {
            let base = PathBuf::from(format!("/proc/{}", self.pid));
            require(
                starttime(self.pid)? == self.starttime,
                "template identity changed",
            )?;
            let at = origin.elapsed().as_micros();
            let rollup = fs::read_to_string(base.join("smaps_rollup")).ok();
            let kib = |key: &str| -> Option<u64> {
                let raw = rollup
                    .as_ref()?
                    .lines()
                    .find_map(|line| line.strip_prefix(key))?;
                raw.split_whitespace().next()?.parse().ok()
            };
            let fds = fs::read_dir(base.join("fd"))
                .and_then(|mut entries| entries.try_fold(0_usize, |n, entry| entry.map(|_| n + 1)))
                .ok();
            require(
                starttime(self.pid)? == self.starttime,
                "template changed during sample",
            )?;
            emit(json!({
                "kind": if self.pid == process::id() { "controller" } else { "template" },
                "role": self.role, "phase": phase, "at_us": at,
                "pid": self.pid, "starttime": self.starttime, "fds": fds,
                "private_dirty_kib": kib("Private_Dirty:"), "pss_anon_kib": kib("Pss_Anon:"),
                "pss_kib": kib("Pss:"),
            }))
        }
    }

    struct Soak {
        service: ProcessService,
        origin: Instant,
        parameters: Value,
        archive: PathBuf,
        cow: Option<Value>,
        counters: bool,
    }

    fn check_judge(result: &Value, files: &Value) -> Result<Value> {
        let public = &result["public"];
        let hidden = &result["heldout"];
        require(
            result["success"] == true
                && result["tests_intact"] == true
                && &result["files"] == files
                && result["workspace_written"] == true
                && public["passed"] == 3
                && public["tests_run"] == 3
                && hidden["passed"] == 2
                && hidden["tests_run"] == 2
                && hidden.get("log").is_none()
                && hidden.get("details").is_none(),
            "judge fixture or independent suites failed",
        )?;
        let public_pid = public["evaluator_pid"]
            .as_u64()
            .ok_or("missing public evaluator")?;
        let hidden_pid = hidden["evaluator_pid"]
            .as_u64()
            .ok_or("missing hidden evaluator")?;
        require(
            public_pid > 0 && hidden_pid > 0 && public_pid != hidden_pid,
            "invalid suite identities",
        )?;
        Ok(
            json!({"success": true, "public": public["passed"], "heldout": hidden["passed"],
                  "public_pid": public_pid, "heldout_pid": hidden_pid, "tests_intact": true}),
        )
    }

    fn check_zip(result: &Value) -> Result<Value> {
        let sandbox = &result["sandbox"];
        let namespaces = sandbox["namespaces_applied"]
            .as_array()
            .ok_or("missing ZIP namespaces")?;
        require(
            result["zip_unpacked_test_passed"] == true
                && result["executor"] == json!({"pid": 1, "ppid": 0})
                && result["memory_scope"] == "post_fork"
                && sandbox["no_new_privs_applied"] == true
                && sandbox["rlimits_applied"] == true
                && [
                    "mount",
                    "network",
                    "pivot_root_ro",
                    "pid_children",
                    "ipc",
                    "user",
                ]
                .iter()
                .all(|name| namespaces.iter().any(|v| v.as_str() == Some(*name))),
            "ZIP fixture or namespace enforcement failed",
        )?;
        Ok(
            json!({"zip_unpacked_test_passed": true, "executor": result["executor"],
                  "memory_scope": result["memory_scope"], "namespaces": namespaces}),
        )
    }

    impl Soak {
        fn attempt(&self, agent: &str, zip: bool) -> Result<Value> {
            let receipts = Mutex::new(Vec::new());
            let observe = |r: &Receipt| receipts.lock().push(r.clone());
            let mut timing = WorkerTiming::default();
            let start = self.origin.elapsed().as_micros();
            let result = if zip {
                self.service.verify_project_zip_measured(
                    agent,
                    &self.archive,
                    Some(LIMITS),
                    15.0,
                    Some(&observe),
                    &mut timing,
                )?
            } else {
                self.service.run_measured(
                    agent,
                    Operation::ProjectPatchCheck,
                    &self.parameters,
                    Some(LIMITS),
                    15.0,
                    Some(&observe),
                    &mut timing,
                )?
            };
            let end = self.origin.elapsed().as_micros();
            let captured = receipts.into_inner();
            let [receipt] = captured.as_slice() else {
                return Err("expected exactly one attempt receipt".into());
            };
            let operation = if zip {
                aios_proto::OP_PROJECT_ZIP_VERIFY
            } else {
                Operation::ProjectPatchCheck.as_str()
            };
            require(
                receipt.operation == operation
                    && receipt.agent == agent
                    && receipt.pid > 0
                    && receipt.reclaimed
                    && receipt.enforcement == "cgroup_v2"
                    && !Path::new(&receipt.cgroup_path).try_exists()?
                    && timing.spawn_method.as_deref() == Some("ZygoteOneShot")
                    && timing.fallback_errno.is_none(),
                "fallback or unreclaimed worker",
            )?;
            if self.counters {
                let stat = receipt
                    .usage
                    .get("memory.stat")
                    .ok_or("missing memory.stat")?;
                for field in ["pgfault", "pgmajfault"] {
                    require(
                        stat.lines().any(|line| {
                            line.split_once(' ').is_some_and(|(key, value)| {
                                key == field && value.trim().parse::<u64>().is_ok()
                            })
                        }),
                        "missing fault counter",
                    )?;
                }
            }
            let (mut row, proof) = if zip {
                (check_zip(&result)?, &result)
            } else {
                let evaluator = timing
                    .evaluator
                    .as_ref()
                    .ok_or("missing evaluator timing")?;
                require(
                    evaluator["launch_mode"] == "zygote_oneshot",
                    "cold judge evaluator",
                )?;
                let mut judge = check_judge(&result, &self.parameters["files"])?;
                judge["launch_mode"] = evaluator["launch_mode"].clone();
                (judge, evaluator)
            };
            require(
                proof.get("template_cow") == self.cow.as_ref(),
                "template COW mode mismatch",
            )?;
            if let Some(mode) = proof.get("template_cow") {
                row["template_cow"] = mode.clone();
            }
            row["id"] = json!(receipt.id);
            row["cgroup_path"] = json!(receipt.cgroup_path);
            row["pid"] = json!(receipt.pid);
            row["reclaimed"] = json!(receipt.reclaimed);
            row["enforcement"] = json!(receipt.enforcement);
            row["usage"] = json!(receipt.usage);
            row["spawn_method"] = json!(timing.spawn_method);
            row["timing"] = json!(timing);
            // WorkerTiming omits evaluator details from normal serialization.
            // The soak needs the trusted runner receipt to audit every pair.
            if let Some(evaluator) = timing.evaluator {
                row["timing"]["evaluator"] = evaluator;
            }
            row["start_us"] = json!(start);
            row["end_us"] = json!(end);
            row["wall_us"] = json!(end - start);
            Ok(row)
        }

        fn pair(&self, lane: usize, index: i64) -> Result<()> {
            let agent = format!("order_service_tester_agent_slot_{lane}");
            let start = self.origin.elapsed().as_micros();
            let judge = self.attempt(&agent, false)?;
            let zip = self.attempt(&agent, true)?;
            let end = self.origin.elapsed().as_micros();
            emit(
                json!({"kind": "pair", "warmup": index < 0, "lane": lane, "index": index,
                "start_us": start, "end_us": end, "wall_us": end - start, "judge": judge, "zip": zip}),
            )
        }

        fn exercise(&self, rounds: u32) -> Result<()> {
            let templates = Template::discover(&self.service)?;
            let controller = Template {
                role: "controller",
                pid: process::id(),
                starttime: starttime(process::id())?,
            };
            let sample = |phase| {
                controller.sample(self.origin, phase)?;
                templates
                    .iter()
                    .try_for_each(|t| t.sample(self.origin, phase))
            };
            sample("start")?;
            self.pair(0, -1)?;
            sample("ready")?;
            let start = Barrier::new(LANES);
            let stop = AtomicBool::new(false);
            let (tx, rx) = mpsc::channel();
            thread::scope(|scope| -> Result<()> {
                for lane in 0..LANES {
                    let (tx, start, stop) = (tx.clone(), &start, &stop);
                    scope.spawn(move || {
                        start.wait();
                        for index in 0..rounds {
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                            if let Err(error) = self.pair(lane, index.into()) {
                                stop.store(true, Ordering::Release);
                                let _ = tx.send(format!("lane {lane}, index {index}: {error}"));
                                break;
                            }
                        }
                    });
                }
                drop(tx);
                loop {
                    match rx.recv_timeout(Duration::from_secs(2)) {
                        Ok(message) => return Err(message.into()),
                        Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            if let Err(error) = sample("sample") {
                                stop.store(true, Ordering::Release);
                                return Err(error);
                            }
                        }
                    }
                }
            })?;
            require(
                self.service.active_count() == 0 && self.service.quarantined_agents().is_empty(),
                "worker service failed to drain",
            )?;
            sample("drain")
        }
    }

    fn empty(root: &Path) -> Result<()> {
        require(
            fs::read_to_string(root.join("cgroup.procs"))?
                .trim()
                .is_empty(),
            "delegated root contains processes",
        )?;
        for entry in fs::read_dir(root)? {
            require(
                !entry?.file_type()?.is_dir(),
                "delegated root contains child groups",
            )?;
        }
        Ok(())
    }

    pub fn run() -> Result<()> {
        let args: Vec<_> = env::args_os().skip(1).collect();
        let [binary, work, files, archive, rounds] = args.as_slice() else {
            return Err("usage: template_soak worker_binary work_dir correct_files.json delivery.zip rounds_per_thread".into());
        };
        let rounds = rounds.to_str().ok_or("invalid rounds")?.parse::<u32>()?;
        require(
            rounds > 0 && !nix::unistd::geteuid().is_root(),
            "positive rounds and delegated non-root user required",
        )?;
        require(
            env::var(ZIP_ALLOW_LANDLOCK_ENOSYS_ENV)?.as_str() == "1",
            "NN ZIP namespace opt-in required",
        )?;
        let root = PathBuf::from(env::var_os("AIOS_TEST_CGROUP_ROOT").ok_or("missing delegation")?)
            .canonicalize()?;
        empty(&root)?;
        let paths = env::var("AIOS_TEST_PYTHON_ZYGOTE")?;
        let mut paths = paths.splitn(3, ',').map(PathBuf::from);
        let library = paths.next().ok_or("missing library")?;
        let executable = paths.next().ok_or("missing interpreter")?;
        let project = paths.next().ok_or("missing checkout")?.canonicalize()?;
        let files: Value = serde_json::from_slice(&fs::read(files)?)?;
        let archive = fs::canonicalize(archive)?;
        let cow = env::var("AIOS_NN_TEMPLATE_COW").ok().map(Value::String);
        let counters = env::var("AIOS_NN_COW_COUNTERS").as_deref() == Ok("1");
        fs::create_dir_all(work)?;
        let config = ExecutorConfig {
            cgroup_root: Some(root.clone()),
            python: executable.clone(),
            project_root: project.clone(),
            worker_binary: fs::canonicalize(binary)?,
            backend: "rust".into(),
            env_path: "/usr/bin:/bin".into(),
            oneshot_zygote: Some(OneShotZygoteConfig {
                library,
                executable,
                project,
                judge: true,
                zip: true,
            }),
        };
        let origin = Instant::now();
        let service = ProcessService::with_python_fixture(
            ProcessServiceConfig::new(fs::canonicalize(work)?, config),
            true,
        )?;
        let soak = Soak {
            service,
            origin,
            archive,
            parameters: json!({"project": "order_service", "files": files}),
            cow,
            counters,
        };
        let result = soak.exercise(rounds);
        // close() drains both controllers, waits for their processes and removes agent groups.
        soak.service.close()?;
        empty(&root)?;
        require(children()?.is_empty(), "unreaped template process")?;
        result?;
        emit(
            json!({"kind": "closed", "pairs": u64::from(rounds) * LANES as u64,
                    "lanes": LANES, "at_us": origin.elapsed().as_micros(),
                    "reclaimed": true, "groups_empty": true}),
        )
    }
}
