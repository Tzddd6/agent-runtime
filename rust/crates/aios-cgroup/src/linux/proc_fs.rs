//! `/proc` sampling helpers. OWNER: cgroup-linux
//!
//! Small, allocation-light readers used by the attempt-group telemetry and by
//! Linux cgroup tests. Every function returns `None`/empty instead of failing:
//! `/proc` fields vary across kernels and a missing counter must never break a
//! launch. This module is Linux-only and intentionally dependency free.

#![allow(dead_code)]

use std::path::Path;

/// Read a `Vm*` field (in bytes) from `/proc/<pid>/status`.
#[must_use]
pub fn status_bytes(pid: u32, field: &str) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let prefix = format!("{field}:");
    for line in status.lines() {
        let Some(rest) = line.strip_prefix(&prefix) else {
            continue;
        };
        let mut fields = rest.split_whitespace();
        let value = fields.next()?.parse::<u64>().ok()?;
        let unit = fields.next().unwrap_or("");
        return Some(match unit {
            "kB" => value.saturating_mul(1024),
            _ => value,
        });
    }
    None
}

/// Resident set size of a process in bytes (`VmRSS`).
#[must_use]
pub fn rss_bytes(pid: u32) -> Option<u64> {
    status_bytes(pid, "VmRSS")
}

/// Peak resident set size of a process in bytes (`VmHWM`).
#[must_use]
pub fn peak_rss_bytes(pid: u32) -> Option<u64> {
    status_bytes(pid, "VmHWM")
}

/// Resident set size of the current process in bytes.
#[must_use]
pub fn self_rss_bytes() -> Option<u64> {
    rss_bytes(std::process::id())
}

/// `(total_bytes, available_bytes)` from `/proc/meminfo`.
#[must_use]
pub fn memory_info() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let mut total = None;
    let mut available = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = rest.split_whitespace().next()?.parse::<u64>().ok();
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            available = rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    Some((total?.saturating_mul(1024), available?.saturating_mul(1024)))
}

/// First aggregate CPU line of `/proc/stat` as `(busy_ticks, total_ticks)`.
///
/// `busy` excludes `idle` and `iowait`; the caller differentiates two samples
/// to obtain a 0..=1 utilisation ratio.
#[must_use]
pub fn cpu_ticks() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().find(|line| line.starts_with("cpu "))?;
    let mut fields = line
        .split_whitespace()
        .skip(1)
        .map(|f| f.parse::<u64>().ok());
    let user = fields.next()??;
    let nice = fields.next()??;
    let system = fields.next()??;
    let idle = fields.next()??;
    let iowait = fields.next()??;
    let irq = fields.next()??;
    let softirq = fields.next()??;
    let steal = fields.next().unwrap_or(Some(0))?;
    let busy = user + nice + system + irq + softirq + steal;
    let total = busy + idle + iowait;
    Some((busy, total))
}

/// Whether `path` exists (helper used by the cgroup driver).
#[must_use]
pub fn exists(path: &Path) -> bool {
    path.exists()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_rss_is_plausible() {
        let rss = self_rss_bytes().expect("VmRSS must be readable on Linux");
        assert!(rss > 0, "rss={rss}");
    }

    #[test]
    fn memory_info_is_plausible() {
        let (total, available) = memory_info().expect("/proc/meminfo must be readable");
        assert!(total >= 64 * 1024 * 1024, "total={total}");
        assert!(available <= total, "available={available} total={total}");
    }

    #[test]
    fn cpu_ticks_increase_or_equal() {
        let (_, total) = cpu_ticks().expect("/proc/stat must be readable");
        assert!(total > 0);
    }

    #[test]
    fn missing_pid_is_none() {
        assert!(rss_bytes(u32::MAX).is_none());
    }
}
