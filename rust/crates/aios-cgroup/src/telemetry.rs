//! Host and service (`cgroup v2`) resource telemetry with a zero-lock cache.
//! OWNER: cgroup-win-telemetry
//!
//! This is a byte-compatible port of `aios/os_kernel/telemetry.py`:
//!
//! * [`CgroupSampler`] reads `cpu.stat`, `memory.current`, `memory.peak` and
//!   `pids.current` below one cgroup root. `cpu_cores` is a differential over a
//!   window of at least 0.1 s, and the previous sample is only replaced when
//!   the cumulative `usage_usec` counter is monotonic (a reset re-seeds it).
//! * [`MachineSampler`] adds the host view from `/proc/stat` + `/proc/meminfo`
//!   and serves the whole document through an [`ArcSwap`] cache with a 0.5 s
//!   TTL, so the hot path never takes a lock.
//! * On platforms without `/proc` (Windows) the host document degrades exactly
//!   like Python does: `source == "unavailable"` with null counters, while
//!   `logical_cpus` still reports the number of logical CPUs.
//!
//! The published keys are part of the Python compatibility contract and must
//! not change (host: `source`, `cpu_percent`, `logical_cpus`,
//! `memory_total_bytes`, `memory_used_bytes`; service: `source`, `cpu_cores`,
//! `cpu_total_seconds`, `memory_bytes`, `memory_peak_bytes`, `pids`,
//! `throttled_periods`, `cpu_limit_cores`, `memory_limit_bytes`, `pids_limit`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aios_proto::{PressureLevel, PsiMetrics, PsiResource, PsiStall, PsiThresholds};
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Cache time-to-live of [`MachineSampler`] (Python: `0.5` seconds).
const CACHE_TTL: Duration = Duration::from_millis(500);
/// Minimum window before a `cpu.stat` differential is meaningful (Python: 0.1 s).
const MIN_CPU_WINDOW: Duration = Duration::from_millis(100);
/// Fallback logical CPU count when the platform cannot report one (Python: `or 4`).
const FALLBACK_LOGICAL_CPUS: u64 = 4;

/// One telemetry document: host counters, service (`cgroup`) counters and the
/// wall-clock sample time, mirroring the Python `{"host", "service", "time"}`
/// dictionary returned by `MachineSampler.sample()`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceSnapshot {
    /// Host counters (`/proc/stat` + `/proc/meminfo`; `unavailable` on Windows).
    pub host: Value,
    /// Service attempt-group counters (`cgroup v2`; `unavailable` when absent).
    pub service: Value,
    /// Wall-clock seconds since the Unix epoch (`time.time()`).
    pub time: f64,
}

impl ResourceSnapshot {
    /// Serialise into the `{"host", "service", "time"}` JSON document that the
    /// Python facade and the PyO3 bindings consume.
    #[must_use]
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// Per-root previous `cpu.stat` observation used for the differential.
#[derive(Debug, Clone, Copy)]
struct CgroupPrevious {
    /// Monotonic instant of the previous accepted observation.
    at: Instant,
    /// Cumulative `usage_usec` at that instant.
    usage_usec: u64,
    /// Last computed `cpu_cores` (kept across sub-100 ms polls, like Python).
    cores: Option<f64>,
}

/// Cached machine document and the monotonic instant it was produced at.
#[derive(Debug)]
struct CachedSample {
    /// Typed view of [`CachedSample::json`].
    snapshot: ResourceSnapshot,
    /// Pre-serialised document returned to callers without any lock.
    json: Value,
    /// `None` until the first sample; the TTL gate treats it as expired.
    sampled: Option<Instant>,
}

/// Host `/proc/stat` ticks of the previous sample (`total`, `idle`).
type HostTicks = (u64, u64);

/// Read-only `cgroup v2` sampler with one previous-observation slot per root.
#[derive(Debug, Default)]
pub struct CgroupSampler {
    /// Root path -> previous cumulative observation.
    previous: Mutex<HashMap<PathBuf, CgroupPrevious>>,
}

impl CgroupSampler {
    /// Create an empty sampler with no previous observations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sample one attempt group root, returning the Python-compatible service
    /// document (7 keys, `source: "unavailable"` when the root is absent).
    #[must_use]
    pub fn sample(&self, root: Option<&Path>) -> Value {
        let Some(root) = root else {
            return unavailable_service();
        };
        let cpu_stat = match std::fs::read_to_string(root.join("cpu.stat")) {
            Ok(text) => text,
            Err(_) => return unavailable_service(),
        };
        // Python: `dict(line.split() for line in text.splitlines())` — any line
        // without exactly two fields raises ValueError and degrades the sample.
        let Some(values) = parse_two_field_lines(&cpu_stat) else {
            return unavailable_service();
        };
        // Python: `int(values["usage_usec"])` — a missing/invalid key (or a
        // `ValueError`) degrades the whole service document.
        let Some(usage_usec) = values
            .get("usage_usec")
            .and_then(|value| value.parse::<u64>().ok())
        else {
            return unavailable_service();
        };
        let throttled = match values.get("nr_throttled") {
            None => 0_u64,
            Some(value) => match value.parse::<u64>() {
                Ok(parsed) => parsed,
                Err(_) => return unavailable_service(),
            },
        };
        let cores = self.differential(root, usage_usec);
        service_document(cores, usage_usec, throttled, root)
    }

    /// Apply the Python differential rule for one root and update its slot.
    fn differential(&self, root: &Path, usage_usec: u64) -> Option<f64> {
        let now = Instant::now();
        let mut previous = self.previous.lock();
        let entry = previous.get(root).copied();
        match entry {
            Some(prev)
                if now.duration_since(prev.at) >= MIN_CPU_WINDOW
                    && usage_usec >= prev.usage_usec =>
            {
                let window = now.duration_since(prev.at).as_secs_f64();
                let cores = (usage_usec - prev.usage_usec) as f64 / 1e6 / window;
                previous.insert(
                    root.to_path_buf(),
                    CgroupPrevious {
                        at: now,
                        usage_usec,
                        cores: Some(cores),
                    },
                );
                Some(cores)
            }
            // Counter reset (or first observation): re-seed without a value.
            Some(prev) if usage_usec < prev.usage_usec => {
                previous.insert(
                    root.to_path_buf(),
                    CgroupPrevious {
                        at: now,
                        usage_usec,
                        cores: None,
                    },
                );
                None
            }
            // Too soon for another differential: reuse the last computed
            // value and leave the slot untouched (exactly like Python).
            Some(prev) => prev.cores,
            None => {
                previous.insert(
                    root.to_path_buf(),
                    CgroupPrevious {
                        at: now,
                        usage_usec,
                        cores: None,
                    },
                );
                None
            }
        }
    }
}
/// Machine-level sampler (`host` + `service`) with a 0.5 s zero-lock cache.
#[derive(Debug)]
pub struct MachineSampler {
    /// Parent of the attempts directory, i.e. the service cgroup root.
    service: Option<PathBuf>,
    /// Zero-lock cached document.
    cached: ArcSwap<CachedSample>,
    /// Service sampler (owns its own previous-observation map).
    cgroups: CgroupSampler,
    /// Previous host `/proc/stat` ticks.
    host_previous: Mutex<Option<HostTicks>>,
}

impl MachineSampler {
    /// Create a sampler whose service view reads the parent of `attempts`.
    ///
    /// This mirrors Python `MachineSampler(attempts)`:
    /// `Path(attempts).parent` is the service cgroup path and `None` means the
    /// service view is always `source: "unavailable"`.
    #[must_use]
    pub fn new(attempts: Option<PathBuf>) -> Self {
        let service = attempts
            .as_deref()
            .and_then(Path::parent)
            .map(Path::to_path_buf);
        let initial = CachedSample {
            snapshot: ResourceSnapshot {
                host: unavailable_host(),
                service: unavailable_service(),
                time: 0.0,
            },
            json: Value::Null,
            sampled: None,
        };
        Self {
            service,
            cached: ArcSwap::from_pointee(initial),
            cgroups: CgroupSampler::new(),
            host_previous: Mutex::new(None),
        }
    }

    /// The service cgroup root derived from `attempts` (if any).
    #[must_use]
    pub fn service_root(&self) -> Option<&Path> {
        self.service.as_deref()
    }

    /// Return the cached document, refreshing it when the 0.5 s TTL expired.
    ///
    /// The fast path only performs an atomic [`ArcSwap`] load; the refresh path
    /// serialises writers behind one mutex and double-checks the TTL.
    #[must_use]
    pub fn sample(&self) -> Value {
        let cached = self.cached.load();
        if is_fresh(cached.sampled) {
            return cached.json.clone();
        }
        drop(cached);
        let mut host_previous = self.host_previous.lock();
        let cached = self.cached.load();
        if is_fresh(cached.sampled) {
            return cached.json.clone();
        }
        drop(cached);
        let snapshot = self.build(&mut host_previous);
        let json = snapshot.to_json();
        self.cached.store(Arc::new(CachedSample {
            snapshot,
            json: json.clone(),
            sampled: Some(Instant::now()),
        }));
        json
    }

    /// Typed access to the same document returned by [`MachineSampler::sample`].
    #[must_use]
    pub fn snapshot(&self) -> ResourceSnapshot {
        let cached = self.cached.load();
        if is_fresh(cached.sampled) {
            return cached.snapshot.clone();
        }
        drop(cached);
        let _ = self.sample();
        self.cached.load().snapshot.clone()
    }

    /// Build a fresh document from `/proc` and the service cgroup root.
    fn build(&self, host_previous: &mut Option<HostTicks>) -> ResourceSnapshot {
        let host = sample_host(host_previous);
        let mut service = self.cgroups.sample(self.service.as_deref());
        if let Value::Object(map) = &mut service {
            // Python: `service.update(cpu_limit_cores=None, memory_limit_bytes=None, pids_limit=None)`
            // The Python sampler never fills these in; they exist so readers can
            // see that no explicit limit was sampled for the service root.
            map.insert("cpu_limit_cores".to_owned(), Value::Null);
            map.insert("memory_limit_bytes".to_owned(), Value::Null);
            map.insert("pids_limit".to_owned(), Value::Null);
        }
        ResourceSnapshot {
            host,
            service,
            time: system_time_seconds(),
        }
    }
}

/// Whether a cached sample is still inside the 0.5 s TTL.
fn is_fresh(sampled: Option<Instant>) -> bool {
    sampled.is_some_and(|instant| instant.elapsed() < CACHE_TTL)
}

/// The `source: "unavailable"` service document (Python `empty` dictionary).
fn unavailable_service() -> Value {
    let mut service = Map::new();
    service.insert("source".to_owned(), Value::String("unavailable".to_owned()));
    service.insert("cpu_cores".to_owned(), Value::Null);
    service.insert("cpu_total_seconds".to_owned(), Value::Null);
    service.insert("memory_bytes".to_owned(), Value::Null);
    service.insert("memory_peak_bytes".to_owned(), Value::Null);
    service.insert("pids".to_owned(), Value::Null);
    service.insert("throttled_periods".to_owned(), Value::Null);
    Value::Object(service)
}

/// The `source: "unavailable"` host document (Python initial `host` dictionary).
fn unavailable_host() -> Value {
    let mut host = Map::new();
    host.insert("source".to_owned(), Value::String("unavailable".to_owned()));
    host.insert("cpu_percent".to_owned(), Value::Null);
    host.insert("logical_cpus".to_owned(), Value::from(logical_cpus()));
    host.insert("memory_total_bytes".to_owned(), Value::Null);
    host.insert("memory_used_bytes".to_owned(), Value::Null);
    Value::Object(host)
}

/// Build the full `cgroup_v2` service document for a readable root.
fn service_document(cores: Option<f64>, usage_usec: u64, throttled: u64, root: &Path) -> Value {
    let mut service = Map::new();
    service.insert("source".to_owned(), Value::String("cgroup_v2".to_owned()));
    service.insert(
        "cpu_cores".to_owned(),
        cores.map_or(Value::Null, Value::from),
    );
    service.insert(
        "cpu_total_seconds".to_owned(),
        Value::from(usage_usec as f64 / 1e6),
    );
    service.insert(
        "memory_bytes".to_owned(),
        read_number(&root.join("memory.current")),
    );
    service.insert(
        "memory_peak_bytes".to_owned(),
        read_number(&root.join("memory.peak")),
    );
    service.insert("pids".to_owned(), read_number(&root.join("pids.current")));
    service.insert("throttled_periods".to_owned(), Value::from(throttled));
    Value::Object(service)
}

/// Python `_number`: `"max"`, unreadable and unparsable values become `null`.
fn read_number(path: &Path) -> Value {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let trimmed = text.trim();
            if trimmed == "max" {
                Value::Null
            } else {
                trimmed.parse::<u64>().map_or(Value::Null, Value::from)
            }
        }
        Err(_) => Value::Null,
    }
}

/// Parse a `key value` document, rejecting lines without exactly two fields.
fn parse_two_field_lines(document: &str) -> Option<HashMap<&str, &str>> {
    let mut parsed = HashMap::new();
    for line in document.lines() {
        let mut fields = line.split_whitespace();
        let key = fields.next()?;
        let value = fields.next()?;
        if fields.next().is_some() {
            return None;
        }
        parsed.insert(key, value);
    }
    Some(parsed)
}

/// Number of logical CPUs, falling back to 4 exactly like Python `or 4`.
fn logical_cpus() -> u64 {
    std::thread::available_parallelism().map_or(FALLBACK_LOGICAL_CPUS, |count| count.get() as u64)
}

/// Wall-clock seconds since the Unix epoch (`time.time()` semantics).
fn system_time_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

/// Sample host Linux pressure stall information without fabricating pressure
/// measurements on systems without PSI.
pub fn sample_host_pressure(thresholds: &PsiThresholds) -> PsiMetrics {
    sample_pressure(Path::new("/proc/pressure"), "", "proc_pressure", thresholds)
}

/// Sample pressure reported by the delegated cgroup rather than the entire host.
pub fn sample_cgroup_pressure(root: &Path, thresholds: &PsiThresholds) -> PsiMetrics {
    sample_pressure(root, ".pressure", "cgroup_v2", thresholds)
}

fn sample_pressure(
    root: &Path,
    suffix: &str,
    source: &str,
    thresholds: &PsiThresholds,
) -> PsiMetrics {
    let read = |resource: &str| {
        std::fs::read_to_string(root.join(format!("{resource}{suffix}")))
            .ok()
            .and_then(|text| parse_pressure(&text))
    };
    let cpu = read("cpu");
    let memory = read("memory");
    let io = read("io");
    let critical = cpu.is_some_and(|sample| sample.some.avg10 >= thresholds.cpu_some_critical)
        || memory
            .and_then(|sample| sample.full)
            .is_some_and(|full| full.avg10 >= thresholds.mem_full_critical)
        || io
            .and_then(|sample| sample.full)
            .is_some_and(|full| full.avg10 >= thresholds.io_full_critical);
    let elevated = cpu.is_some_and(|sample| sample.some.avg10 >= thresholds.cpu_some_elevated)
        || memory.is_some_and(|sample| sample.some.avg10 >= thresholds.mem_some_elevated);
    PsiMetrics {
        source: if cpu.is_some() || memory.is_some() || io.is_some() {
            source.to_owned()
        } else {
            "unavailable".to_owned()
        },
        cpu,
        memory,
        io,
        pressure_level: if critical {
            PressureLevel::Critical
        } else if elevated {
            PressureLevel::Elevated
        } else {
            PressureLevel::Nominal
        },
        sampled_at: system_time_seconds(),
    }
}

fn parse_pressure(text: &str) -> Option<PsiResource> {
    let parse = |name| {
        let line = text.lines().find_map(|line| {
            let (class, fields) = line.split_once(char::is_whitespace)?;
            (class == name).then_some(fields)
        })?;
        let field = |key| {
            line.split_whitespace().find_map(|item| {
                let (name, value) = item.split_once('=')?;
                (name == key).then_some(value)
            })
        };
        let average = |key| {
            let value: f64 = field(key)?.parse().ok()?;
            (0.0..=100.0).contains(&value).then_some(value)
        };
        Some(PsiStall {
            avg10: average("avg10")?,
            avg60: average("avg60")?,
            avg300: average("avg300")?,
            total_usec: field("total")?.parse().ok()?,
        })
    };
    Some(PsiResource {
        some: parse("some")?,
        full: parse("full"),
    })
}

/// Host document from `/proc/stat` + `/proc/meminfo`, degrading to
/// `source: "unavailable"` on platforms without `procfs` (Windows).
fn sample_host(previous: &mut Option<HostTicks>) -> Value {
    let mut host = unavailable_host();
    #[cfg(target_os = "linux")]
    sample_host_linux(&mut host, previous);
    #[cfg(not(target_os = "linux"))]
    let _ = (previous, &mut host);
    host
}

/// Linux `/proc` host counters (Python `MachineSampler.sample` body).
#[cfg(target_os = "linux")]
fn sample_host_linux(host: &mut Value, previous: &mut Option<HostTicks>) {
    // Python reads /proc/stat first; a failure leaves the document untouched.
    if let Ok(stat) = std::fs::read_to_string("/proc/stat") {
        if let Some((total, idle)) = parse_proc_stat(&stat) {
            if let Some((previous_total, previous_idle)) = *previous {
                if total > previous_total {
                    let delta_total = (total - previous_total) as f64;
                    let delta_idle = idle as f64 - previous_idle as f64;
                    let percent = (100.0 * (1.0 - delta_idle / delta_total)).clamp(0.0, 100.0);
                    if let Value::Object(map) = host {
                        map.insert("cpu_percent".to_owned(), Value::from(percent));
                    }
                }
            }
            // Python updates the previous ticks before touching /proc/meminfo.
            *previous = Some((total, idle));
        }
    }
    // Python only flips `source` to procfs once the memory document parsed.
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
        if let Some((total, available)) = parse_proc_meminfo(&meminfo) {
            if let Value::Object(map) = host {
                map.insert("source".to_owned(), Value::String("procfs".to_owned()));
                map.insert("memory_total_bytes".to_owned(), Value::from(total));
                map.insert(
                    "memory_used_bytes".to_owned(),
                    Value::from(total.saturating_sub(available)),
                );
            }
        }
    }
}

/// Parse the first `/proc/stat` line into `(total, idle)` CPU ticks.
#[cfg(target_os = "linux")]
fn parse_proc_stat(stat: &str) -> Option<HostTicks> {
    let first = stat.lines().next()?;
    let mut fields = first.split_whitespace();
    // Python skips the leading "cpu" label: `.split()[1:9]`.
    if fields.next()? != "cpu" {
        return None;
    }
    let mut ticks = Vec::with_capacity(8);
    for field in fields.take(8) {
        ticks.push(field.parse::<u64>().ok()?);
    }
    // `ticks[3] + ticks[4]` needs at least five counters.
    if ticks.len() < 5 {
        return None;
    }
    let total = ticks.iter().sum();
    let idle = ticks[3] + ticks[4];
    Some((total, idle))
}

/// Parse `/proc/meminfo` into `(MemTotal, MemAvailable)` in bytes.
#[cfg(target_os = "linux")]
fn parse_proc_meminfo(meminfo: &str) -> Option<(u64, u64)> {
    let mut total = None;
    let mut available = None;
    for line in meminfo.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        // Python requires at least three whitespace-separated fields, which
        // keeps the `kB` unit (and skips malformed lines).
        if fields.len() < 3 {
            continue;
        }
        let Some((key, _)) = line.split_once(':') else {
            continue;
        };
        let value = fields.get(1)?.parse::<u64>().ok()? * 1024;
        match key {
            "MemTotal" => total = Some(value),
            "MemAvailable" => available = Some(value),
            _ => {}
        }
    }
    Some((total?, available?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_documents_match_python_keys() {
        let service = unavailable_service();
        let map = service.as_object().expect("service document");
        let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "cpu_cores",
                "cpu_total_seconds",
                "memory_bytes",
                "memory_peak_bytes",
                "pids",
                "source",
                "throttled_periods",
            ]
        );
        assert_eq!(map["source"], Value::String("unavailable".to_owned()));
        let host = unavailable_host();
        let host = host.as_object().expect("host document");
        assert_eq!(host["source"], Value::String("unavailable".to_owned()));
        assert_eq!(host["logical_cpus"], Value::from(logical_cpus()));
    }

    #[test]
    fn cpu_stat_parser_rejects_bad_lines() {
        assert_eq!(
            parse_two_field_lines("usage_usec 5\nnr_throttled 1\n")
                .and_then(|map| map.get("usage_usec").map(|value| value.to_string())),
            Some("5".to_owned())
        );
        assert!(parse_two_field_lines("usage_usec 5 6\n").is_none());
    }
}
