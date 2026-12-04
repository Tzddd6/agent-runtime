//! `runtime.load`: deterministic bounded CPU busy-loop plus physical-page
//! touching, used to make cgroup v2 `cpu.max` throttling and `memory.max` OOM
//! kills fire deterministically on Linux (plan §4.6).

use std::time::Instant;

use serde_json::{json, Value};

use crate::tools::{invalid, parameters_object, ToolError};

/// Maximum accepted wall-clock load duration in seconds.
pub const MAX_SECONDS: f64 = 3.0;
/// Maximum accepted resident allocation in MiB.
pub const MAX_MEMORY_MIB: i64 = 64;
/// Page stride used to touch every physical page of the allocation.
const PAGE_TOUCH_STRIDE: usize = 4096;

fn load_limit() -> ToolError {
    invalid("Load exceeds bounded experiment limits")
}

/// Seconds of CPU time consumed by this process so far (`time.process_time()`).
#[cfg(target_os = "linux")]
fn process_cpu_seconds() -> f64 {
    // `/proc/self/stat` fields 14 (`utime`) and 15 (`stime`) are expressed in
    // clock ticks; the Linux userspace clock tick is 100 Hz on every x86-64
    // configuration AIOS targets.
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(close) = stat.rfind(')') {
            let fields: Vec<&str> = stat[close + 1..].split_whitespace().collect();
            let field = |index: usize| -> u64 {
                fields
                    .get(index)
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0)
            };
            // After `comm`: [0]=state, so utime=11 and stime=12.
            return (field(11) + field(12)) as f64 / 100.0;
        }
    }
    0.0
}

/// Seconds of CPU time consumed by this process so far, via `GetProcessTimes`.
#[cfg(windows)]
#[allow(unsafe_code)]
fn process_cpu_seconds() -> f64 {
    #[repr(C)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    extern "system" {
        fn GetCurrentProcess() -> isize;
        fn GetProcessTimes(
            handle: isize,
            creation: *mut FileTime,
            exit: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
    }

    let mut creation = FileTime { low: 0, high: 0 };
    let mut exit = FileTime { low: 0, high: 0 };
    let mut kernel = FileTime { low: 0, high: 0 };
    let mut user = FileTime { low: 0, high: 0 };
    // SAFETY: the four out-pointers reference live, correctly sized `FILETIME`
    // records for the duration of the call and the pseudo handle needs no
    // closing; `GetProcessTimes` is available in kernel32 on every Windows
    // version AIOS supports.
    let succeeded = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    };
    if succeeded == 0 {
        return 0.0;
    }
    let to_seconds = |time: FileTime| {
        let ticks = (u64::from(time.high) << 32) | u64::from(time.low);
        ticks as f64 / 10_000_000.0
    };
    to_seconds(kernel) + to_seconds(user)
}

/// Fallback for platforms without a cheap process-CPU clock.
#[cfg(not(any(target_os = "linux", windows)))]
fn process_cpu_seconds() -> f64 {
    0.0
}

/// `runtime.load`: `{"wall_seconds": <f64>, "cpu_seconds": <f64>}`.
///
/// # Errors
/// Returns [`ToolError::Invalid`] unless `seconds` is a number in `(0, 3]` and
/// `memory_mib` is an integer in `[0, 64]` (booleans, strings and floats are
/// rejected exactly like the Python type checks in `aios/tool/worker.py`).
pub fn runtime_load(parameters: &Value) -> Result<Value, ToolError> {
    let map = parameters_object(parameters)?;

    let seconds = match map.and_then(|map| map.get("seconds")) {
        None => 1.0,
        Some(Value::Number(number)) => number.as_f64().ok_or_else(load_limit)?,
        Some(_) => return Err(load_limit()),
    };
    if !(seconds > 0.0 && seconds <= MAX_SECONDS) {
        return Err(load_limit());
    }

    let memory_mib = match map.and_then(|map| map.get("memory_mib")) {
        // `as_i64` only succeeds for integer-backed JSON numbers, so `8.0`
        // (a Python float) is rejected just like `type(memory) is not int`.
        None => 0i64,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(load_limit)?,
        Some(_) => return Err(load_limit()),
    };
    if !(0..=MAX_MEMORY_MIB).contains(&memory_mib) {
        return Err(load_limit());
    }

    let bytes = (memory_mib as usize).saturating_mul(1024 * 1024);
    let mut block = vec![0u8; bytes];
    for offset in (0..bytes).step_by(PAGE_TOUCH_STRIDE) {
        block[offset] = 1;
    }

    // Reserve the allocation until after the busy loop so the resident set
    // really holds the pages while the CPU cap is exercised.
    let started = Instant::now();
    let cpu_started = process_cpu_seconds();
    while started.elapsed().as_secs_f64() < seconds {
        std::hint::spin_loop();
    }
    let wall_seconds = started.elapsed().as_secs_f64();
    let cpu_seconds = (process_cpu_seconds() - cpu_started).max(0.0);
    drop(block);

    Ok(json!({
        "wall_seconds": wall_seconds,
        "cpu_seconds": cpu_seconds,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_short_load_are_accepted() {
        let value = runtime_load(&json!({ "seconds": 0.02 })).unwrap();
        let wall = value["wall_seconds"].as_f64().unwrap();
        let cpu = value["cpu_seconds"].as_f64().unwrap();
        assert!(wall >= 0.02, "wall {wall}");
        assert!(cpu >= 0.0, "cpu {cpu}");
        assert!(value["wall_seconds"].is_f64());
        assert!(value["cpu_seconds"].is_f64());
    }

    #[test]
    fn zero_memory_allocation_is_allowed() {
        let value = runtime_load(&json!({ "seconds": 0.01, "memory_mib": 0 })).unwrap();
        assert!(value["wall_seconds"].as_f64().unwrap() >= 0.01);
    }

    #[test]
    fn bounds_reject_bad_parameters() {
        assert!(runtime_load(&json!({ "seconds": 0 })).is_err());
        assert!(runtime_load(&json!({ "seconds": 3.5 })).is_err());
        assert!(runtime_load(&json!({ "seconds": "1" })).is_err());
        assert!(runtime_load(&json!({ "seconds": 1, "memory_mib": 65 })).is_err());
        assert!(runtime_load(&json!({ "seconds": 1, "memory_mib": -1 })).is_err());
        assert!(runtime_load(&json!({ "seconds": 1, "memory_mib": 8.0 })).is_err());
        assert!(runtime_load(&json!({ "seconds": 1, "memory_mib": "8" })).is_err());
    }
}
