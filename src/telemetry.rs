use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
pub struct Sampler {
    cached: Option<(Instant, Value)>,
    host_cpu: Option<(u64, u64)>,
    cgroup_cpu: Option<(Instant, u64, Option<f64>)>,
}

impl Sampler {
    pub fn sample(&mut self) -> Value {
        let now = Instant::now();
        if let Some((previous, result)) = &self.cached
            && now.duration_since(*previous) < Duration::from_millis(500)
        {
            return result.clone();
        }
        let mut host = json!({"source":"unavailable","cpu_percent":null,"logical_cpus":4,
            "memory_total_bytes":null,"memory_used_bytes":null});
        // Read the host's online CPU count. Rust's available_parallelism also applies process quotas.
        let cpus = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        if cpus > 0 {
            host["logical_cpus"] = json!(cpus);
        }
        if let Some((total, idle)) = host_cpu() {
            if let Some((last_total, last_idle)) = self.host_cpu
                && total > last_total
            {
                let idle = idle.saturating_sub(last_idle);
                host["cpu_percent"] = json!(
                    (100.0 * (1.0 - idle as f64 / (total - last_total) as f64)).clamp(0.0, 100.0)
                );
            }
            self.host_cpu = Some((total, idle));
        }
        if let Some((total, available)) = memory() {
            host["source"] = json!("procfs");
            host["memory_total_bytes"] = json!(total);
            host["memory_used_bytes"] = json!(total.saturating_sub(available));
        }
        let root = std::env::var_os("AIOS_CGROUP_ROOT").map(PathBuf::from);
        let service = self.cgroup(root.as_deref().and_then(Path::parent), now);
        let result = json!({"host":host,"service":service,"time":SystemTime::now()
            .duration_since(UNIX_EPOCH).unwrap_or_default().as_secs_f64()});
        self.cached = Some((now, result.clone()));
        result
    }

    fn cgroup(&mut self, root: Option<&Path>, now: Instant) -> Value {
        let mut result = json!({"source":"unavailable","cpu_cores":null,"cpu_total_seconds":null,
            "memory_bytes":null,"memory_peak_bytes":null,"pids":null,"throttled_periods":null,
            "cpu_limit_cores":null,"memory_limit_bytes":null,"pids_limit":null});
        let Some(root) = root else {
            return result;
        };
        let Ok(stat) = std::fs::read_to_string(root.join("cpu.stat")) else {
            return result;
        };
        let Some(usage) = value(&stat, "usage_usec") else {
            return result;
        };
        let cores = match self.cgroup_cpu {
            Some((time, last, previous)) if usage >= last => {
                let elapsed = now.duration_since(time).as_secs_f64();
                if elapsed >= 0.1 {
                    let cores = Some((usage - last) as f64 / 1e6 / elapsed);
                    self.cgroup_cpu = Some((now, usage, cores));
                    cores
                } else {
                    previous
                }
            }
            _ => {
                self.cgroup_cpu = Some((now, usage, None));
                None
            }
        };
        result["source"] = json!("cgroup_v2");
        result["cpu_cores"] = json!(cores);
        result["cpu_total_seconds"] = json!(usage as f64 / 1e6);
        result["throttled_periods"] = json!(value(&stat, "nr_throttled").unwrap_or_default());
        for (key, file) in [
            ("memory_bytes", "memory.current"),
            ("memory_peak_bytes", "memory.peak"),
            ("pids", "pids.current"),
        ] {
            result[key] = json!(
                std::fs::read_to_string(root.join(file))
                    .ok()
                    .and_then(|value| value.trim().parse::<u64>().ok())
            );
        }
        result
    }
}

fn value(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let (label, value) = line.split_once(char::is_whitespace)?;
        if label == key {
            value.split_whitespace().next()?.parse().ok()
        } else {
            None
        }
    })
}

fn host_cpu() -> Option<(u64, u64)> {
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let ticks: Vec<u64> = stat
        .lines()
        .next()?
        .strip_prefix("cpu")?
        .split_whitespace()
        .take(8)
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()
        .ok()?;
    Some((ticks.iter().sum(), ticks.get(3)? + ticks.get(4)?))
}

fn memory() -> Option<(u64, u64)> {
    let data = std::fs::read_to_string("/proc/meminfo").ok()?;
    Some((
        value(&data, "MemTotal:")?.saturating_mul(1024),
        value(&data, "MemAvailable:")?.saturating_mul(1024),
    ))
}
