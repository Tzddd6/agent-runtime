//! Win32 Job Object lifetime + counters. OWNER: cgroup-win-telemetry
//!
//! Windows has no `cgroup v2`, so an attempt group is a real kernel Job Object:
//!
//! * `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` — the whole tree dies when the last
//!   handle closes (the backstop that replaces `taskkill /T /F`),
//! * `JOB_OBJECT_LIMIT_PROCESS_MEMORY` — per-process commit hard cap,
//! * `JOB_OBJECT_LIMIT_ACTIVE_PROCESS` — pid/tree size cap,
//! * `JOB_OBJECT_UILIMIT_*` — no clipboard, desktop, handle or display access.
//!
//! Failures to apply the limits are reported as errors: a job without limits
//! must never masquerade as kernel-enforced isolation in a receipt.
#![allow(unsafe_code)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use aios_proto::{ResourceLimits, ResourceUsage};
use windows_sys::Win32::Foundation::{CloseHandle, GetLastError, HANDLE, STILL_ACTIVE};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
    JobObjectBasicUIRestrictions, JobObjectExtendedLimitInformation, QueryInformationJobObject,
    SetInformationJobObject, TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_BASIC_UI_RESTRICTIONS, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_ACTIVE_PROCESS, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOB_OBJECT_LIMIT_PROCESS_MEMORY, JOB_OBJECT_UILIMIT_DESKTOP,
    JOB_OBJECT_UILIMIT_DISPLAYSETTINGS, JOB_OBJECT_UILIMIT_EXITWINDOWS,
    JOB_OBJECT_UILIMIT_GLOBALATOMS, JOB_OBJECT_UILIMIT_HANDLES, JOB_OBJECT_UILIMIT_READCLIPBOARD,
    JOB_OBJECT_UILIMIT_SYSTEMPARAMETERS, JOB_OBJECT_UILIMIT_WRITECLIPBOARD,
};
use windows_sys::Win32::System::Threading::{
    GetExitCodeProcess, OpenProcess, CREATE_NO_WINDOW, PROCESS_QUERY_LIMITED_INFORMATION,
    PROCESS_SET_QUOTA, PROCESS_TERMINATE,
};

use crate::error::{CgroupError, CgroupResult};

/// Process-wide unique counter for the synthetic `job_object://<id>` label.
static NEXT_JOB_ID: AtomicU64 = AtomicU64::new(1);

/// One Win32 Job Object owned by an attempt.
///
/// The handle is closed exactly once (on drop), which also triggers
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: a leak-proof kill for the whole tree.
pub struct JobObject {
    /// Owned job handle; null only after [`Drop`] ran.
    handle: HANDLE,
    /// Synthetic receipt path (`job_object://<pid>-<counter>`), also used in
    /// error messages: Windows has no on-disk cgroup path to report.
    path: PathBuf,
}

// SAFETY: a Job Object handle is a kernel object handle. The Win32 job APIs
// used here (`AssignProcessToJobObject`, `TerminateJobObject`,
// `QueryInformationJobObject`, `CloseHandle`) are thread-safe for one handle,
// and every `&self` method only performs synchronous calls on it. The handle is
// closed only in `Drop`, which needs `&mut self`.
unsafe impl Send for JobObject {}
// SAFETY: same reasoning as the `Send` impl above: the handle is never mutated
// after construction except by `Drop`, which requires exclusive access.
unsafe impl Sync for JobObject {}

impl fmt::Debug for JobObject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobObject")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// Convert the current Win32 error code into a [`CgroupError::Io`] for `path`.
fn win32_io(path: &Path, operation: &str) -> CgroupError {
    // SAFETY: `GetLastError` has no preconditions and is read immediately after
    // the failing call by every caller of this helper.
    let code = unsafe { GetLastError() };
    CgroupError::Io {
        path: path.to_path_buf(),
        source: io::Error::other(format!("{operation} failed with Win32 error {code}")),
    }
}

/// Length of a Win32 information structure as a `u32` length argument.
fn info_len<T>() -> u32 {
    u32::try_from(std::mem::size_of::<T>()).unwrap_or(u32::MAX)
}

impl JobObject {
    /// Create a job object and apply the attempt resource limits.
    ///
    /// Applies `KILL_ON_JOB_CLOSE`, a per-process memory hard cap and an active
    /// process cap, then installs the minimal UI restrictions. Any failure is
    /// reported to the caller: a job that could not be configured is *not*
    /// silently downgraded to `taskkill`.
    ///
    /// # Errors
    /// Returns [`CgroupError::InvalidLimits`] for out-of-range limits,
    /// [`CgroupError::Io`] when a Win32 call fails (with its error code).
    pub fn create(limits: &ResourceLimits) -> CgroupResult<Self> {
        limits
            .validate()
            .map_err(|error| CgroupError::InvalidLimits(error.to_string()))?;
        let object = Self::create_raw()?;
        object.apply_limits(limits)?;
        Ok(object)
    }

    /// Create a job that only enforces `KILL_ON_JOB_CLOSE` (no resource caps).
    ///
    /// Used by [`crate::fallback::FallbackIsolation`] when the full attempt job
    /// cannot be configured but a kill-on-close container still can: the
    /// fallback may then reap the tree atomically while reporting
    /// `process_group` (never `job_object`) in the receipt.
    pub(crate) fn create_kill_on_close() -> CgroupResult<Self> {
        let object = Self::create_raw()?;
        object.apply_kill_on_close()?;
        Ok(object)
    }

    /// Create the bare unnamed job object and give it a synthetic receipt path.
    fn create_raw() -> CgroupResult<Self> {
        // SAFETY: null attributes/name ask for an unnamed, default-security job.
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if handle.is_null() {
            let path = PathBuf::from("job_object://uncreated");
            return Err(win32_io(&path, "CreateJobObjectW"));
        }
        let id = format!(
            "{}-{}",
            std::process::id(),
            NEXT_JOB_ID.fetch_add(1, Ordering::Relaxed)
        );
        Ok(Self {
            handle,
            path: PathBuf::from(format!("job_object://{id}")),
        })
    }

    /// Install the attempt limits and the minimal UI restrictions.
    fn apply_limits(&self, limits: &ResourceLimits) -> CgroupResult<()> {
        let process_memory = usize::try_from(limits.memory_bytes).map_err(|_| {
            CgroupError::InvalidLimits(format!("memory_bytes {} too large", limits.memory_bytes))
        })?;
        let mut extended: JOBOBJECT_EXTENDED_LIMIT_INFORMATION =
            // SAFETY: all-zero is the documented "no limit" initial value for
            // this plain-old-data structure.
            unsafe { std::mem::zeroed() };
        extended.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            | JOB_OBJECT_LIMIT_PROCESS_MEMORY
            | JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
        extended.BasicLimitInformation.ActiveProcessLimit = limits.pids;
        extended.ProcessMemoryLimit = process_memory;
        self.set_extended(&extended)?;
        self.apply_ui_restrictions()
    }

    /// Install only the kill-on-close backstop (fallback container).
    fn apply_kill_on_close(&self) -> CgroupResult<()> {
        let mut extended: JOBOBJECT_EXTENDED_LIMIT_INFORMATION =
            // SAFETY: zeroed is a valid "no limit" initial value for this POD
            // structure.
            unsafe { std::mem::zeroed() };
        extended.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        self.set_extended(&extended)?;
        self.apply_ui_restrictions()
    }

    /// Apply one `JOBOBJECT_EXTENDED_LIMIT_INFORMATION` document.
    fn set_extended(&self, extended: &JOBOBJECT_EXTENDED_LIMIT_INFORMATION) -> CgroupResult<()> {
        // SAFETY: `extended` outlives the call and the length matches its size.
        let applied = unsafe {
            SetInformationJobObject(
                self.handle,
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(extended).cast(),
                info_len::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(),
            )
        };
        if applied == 0 {
            return Err(win32_io(
                &self.path,
                "SetInformationJobObject(JobObjectExtendedLimitInformation)",
            ));
        }
        Ok(())
    }

    /// Install the `JOB_OBJECT_UILIMIT_*` capability restrictions.
    fn apply_ui_restrictions(&self) -> CgroupResult<()> {
        let restrictions = JOBOBJECT_BASIC_UI_RESTRICTIONS {
            UIRestrictionsClass: JOB_OBJECT_UILIMIT_HANDLES
                | JOB_OBJECT_UILIMIT_READCLIPBOARD
                | JOB_OBJECT_UILIMIT_WRITECLIPBOARD
                | JOB_OBJECT_UILIMIT_SYSTEMPARAMETERS
                | JOB_OBJECT_UILIMIT_DISPLAYSETTINGS
                | JOB_OBJECT_UILIMIT_GLOBALATOMS
                | JOB_OBJECT_UILIMIT_EXITWINDOWS
                | JOB_OBJECT_UILIMIT_DESKTOP,
        };
        // SAFETY: `restrictions` outlives the call and the length matches.
        let restricted = unsafe {
            SetInformationJobObject(
                self.handle,
                JobObjectBasicUIRestrictions,
                std::ptr::from_ref(&restrictions).cast(),
                info_len::<JOBOBJECT_BASIC_UI_RESTRICTIONS>(),
            )
        };
        if restricted == 0 {
            return Err(win32_io(
                &self.path,
                "SetInformationJobObject(JobObjectBasicUIRestrictions)",
            ));
        }
        Ok(())
    }

    /// Synthetic group path used by receipts: `job_object://<id>`.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Receipt label for one attempt: `job_object://agent/<agent>/attempt/<attempt>`.
    #[must_use]
    pub fn label(&self, agent: &str, attempt: &str) -> String {
        format!("job_object://agent/{agent}/attempt/{attempt}")
    }

    /// Put one process (and, from then on, its children) into the job.
    ///
    /// # Errors
    /// Returns [`CgroupError::Io`] when `OpenProcess` or
    /// `AssignProcessToJobObject` fails (for example because the process exited
    /// before it could be grouped).
    pub fn assign(&self, pid: u32) -> CgroupResult<()> {
        // SAFETY: `pid` is a caller-supplied process id; the returned handle is
        // owned locally and closed below on every path.
        let process = unsafe { OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid) };
        if process.is_null() {
            return Err(win32_io(&self.path, "OpenProcess"));
        }
        // SAFETY: both handles are valid for the duration of the call.
        let assigned = unsafe { AssignProcessToJobObject(self.handle, process) };
        let error = if assigned == 0 {
            Some(win32_io(&self.path, "AssignProcessToJobObject"))
        } else {
            None
        };
        // SAFETY: `process` was opened above and is not used afterwards.
        unsafe {
            CloseHandle(process);
        }
        error.map_or(Ok(()), Err)
    }

    /// Terminate every process in the job (`TerminateJobObject`).
    ///
    /// # Errors
    /// Returns [`CgroupError::Io`] when the Win32 call fails.
    pub fn kill(&self) -> CgroupResult<()> {
        // SAFETY: `self.handle` is a live job handle owned by this object.
        let terminated = unsafe { TerminateJobObject(self.handle, 1) };
        if terminated == 0 {
            return Err(win32_io(&self.path, "TerminateJobObject"));
        }
        Ok(())
    }

    /// Whether the job currently has no active processes.
    ///
    /// # Errors
    /// Returns [`CgroupError::Io`] when `QueryInformationJobObject` fails.
    pub fn is_empty(&self) -> CgroupResult<bool> {
        let mut accounting: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION =
            // SAFETY: zeroed is a valid initial value for this POD structure.
            unsafe { std::mem::zeroed() };
        // SAFETY: the output buffer lives on the stack and the length matches.
        let queried = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectBasicAccountingInformation,
                std::ptr::from_mut(&mut accounting).cast(),
                info_len::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>(),
                std::ptr::null_mut(),
            )
        };
        if queried == 0 {
            return Err(win32_io(
                &self.path,
                "QueryInformationJobObject(JobObjectBasicAccountingInformation)",
            ));
        }
        Ok(accounting.ActiveProcesses == 0)
    }

    /// Block (bounded) until the job has no active processes.
    ///
    /// # Errors
    /// Returns [`CgroupError::ReclaimTimeout`] after `timeout`, or
    /// [`CgroupError::Io`] when the accounting query fails.
    pub fn wait_empty(&self, timeout: Duration) -> CgroupResult<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.is_empty()? {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(CgroupError::ReclaimTimeout {
                    path: self.path.clone(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                });
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Capture the job counters before the handle is closed.
    ///
    /// Best effort by contract (no `Result`): counters that cannot be queried
    /// are simply omitted. Keys are the Windows `job.*` receipt vocabulary:
    /// `job.peak_process_memory_bytes`, `job.peak_job_memory_bytes`,
    /// `job.total_processes`, `job.active_processes`, `job.cpu_total_seconds`.
    #[must_use]
    pub fn capture_usage(&self) -> ResourceUsage {
        let mut usage = ResourceUsage::new();
        let mut extended: JOBOBJECT_EXTENDED_LIMIT_INFORMATION =
            // SAFETY: zeroed is a valid initial value for this POD structure.
            unsafe { std::mem::zeroed() };
        // SAFETY: stack buffer with the exact structure size.
        let queried = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectExtendedLimitInformation,
                std::ptr::from_mut(&mut extended).cast(),
                info_len::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(),
                std::ptr::null_mut(),
            )
        };
        if queried != 0 {
            usage.insert(
                "job.peak_process_memory_bytes",
                extended.PeakProcessMemoryUsed.to_string(),
            );
            usage.insert(
                "job.peak_job_memory_bytes",
                extended.PeakJobMemoryUsed.to_string(),
            );
        }
        let mut accounting: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION =
            // SAFETY: zeroed is a valid initial value for this POD structure.
            unsafe { std::mem::zeroed() };
        // SAFETY: stack buffer with the exact structure size.
        let queried = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectBasicAccountingInformation,
                std::ptr::from_mut(&mut accounting).cast(),
                info_len::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>(),
                std::ptr::null_mut(),
            )
        };
        if queried != 0 {
            usage.insert("job.total_processes", accounting.TotalProcesses.to_string());
            usage.insert(
                "job.active_processes",
                accounting.ActiveProcesses.to_string(),
            );
            // `TotalUserTime`/`TotalKernelTime` are 100 ns units.
            let seconds = (accounting
                .TotalUserTime
                .saturating_add(accounting.TotalKernelTime)) as f64
                / 1e7;
            usage.insert("job.cpu_total_seconds", format!("{seconds:.6}"));
        }
        usage
    }

    /// Spawn a process directly into this job.
    ///
    /// The child is created with `CREATE_NO_WINDOW` and an explicit environment
    /// (`env` is authoritative: the parent environment is never inherited).
    /// `stdout_log`/`stderr_log` redirect a stream to an appended log file;
    /// `None` inherits the parent stream, and `stderr_log == None` together with
    /// a `stdout_log` merges both streams into that one file (Python:
    /// `stderr=STDOUT`).
    ///
    /// The child is assigned to the job immediately after creation; if the
    /// assignment fails it is killed and the error returned, so an uncontained
    /// process is never handed back to the caller.
    ///
    /// # Errors
    /// Returns [`CgroupError::Spawn`] when `Command::spawn` fails and
    /// [`CgroupError::Io`] when a log file cannot be opened or the job
    /// assignment fails.
    // The seven arguments mirror `manager::SpawnSpec` one-to-one (the manager's
    // Windows branch calls this with exactly these fields); grouping them into a
    // new struct would only add a conversion layer in `manager.rs`.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        &self,
        program: &Path,
        args: &[OsString],
        env: &BTreeMap<OsString, OsString>,
        cwd: Option<&Path>,
        stdin_pipe: bool,
        stdout_log: Option<&Path>,
        stderr_log: Option<&Path>,
    ) -> CgroupResult<(u32, Child, Option<ChildStdin>)> {
        let mut command = Command::new(program);
        command.args(args);
        command.env_clear();
        command.envs(env);
        if let Some(cwd) = cwd {
            command.current_dir(cwd);
        }
        command.stdin(if stdin_pipe {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        match (stdout_log, stderr_log) {
            (Some(stdout_path), None) => {
                // Merge stderr into the stdout log, the Python `stderr=STDOUT`
                // equivalent. Both handles append, so interleaving is safe.
                let file = open_log(stdout_path)?;
                let merged = file
                    .try_clone()
                    .map_err(|error| CgroupError::io(stdout_path, error))?;
                command.stdout(Stdio::from(file));
                command.stderr(Stdio::from(merged));
            }
            (Some(stdout_path), Some(stderr_path)) => {
                command.stdout(Stdio::from(open_log(stdout_path)?));
                command.stderr(Stdio::from(open_log(stderr_path)?));
            }
            (None, Some(stderr_path)) => {
                command.stdout(Stdio::inherit());
                command.stderr(Stdio::from(open_log(stderr_path)?));
            }
            (None, None) => {
                command.stdout(Stdio::inherit());
                command.stderr(Stdio::inherit());
            }
        }
        command.creation_flags(CREATE_NO_WINDOW);
        let mut child = command
            .spawn()
            .map_err(|error| CgroupError::Spawn(error.to_string()))?;
        let pid = child.id();
        if let Err(error) = self.assign(pid) {
            // Fail-closed: never return a process that escaped the job.
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
        let stdin = child.stdin.take();
        Ok((pid, child, stdin))
    }

    /// Kill the whole job tree, wait (bounded) for it to drain, capture the
    /// counters and close the only handle.
    ///
    /// Closing the handle is the final `KILL_ON_JOB_CLOSE` backstop, so the
    /// method is safe to call even when `kill()`/`wait_empty()` failed. It is
    /// idempotent by ownership: calling it consumes the object.
    #[must_use]
    pub fn remove(self) -> ResourceUsage {
        let _ = self.kill();
        let _ = self.wait_empty(Duration::from_millis(500));
        self.capture_usage()
        // `Drop` closes the handle, triggering `KILL_ON_JOB_CLOSE` once more.
    }
}

impl Drop for JobObject {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            // SAFETY: the handle was created by `CreateJobObjectW` and is
            // owned exclusively by this object; `handle` is nulled afterwards.
            unsafe {
                CloseHandle(self.handle);
            }
            self.handle = std::ptr::null_mut();
        }
    }
}

/// Open an append-only log file for one spawned process stream.
fn open_log(path: &Path) -> CgroupResult<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| CgroupError::io(path, error))
}

/// Best-effort liveness probe for a pid (`fallback` process-group degradation).
///
/// Returns `false` when the process is gone *or* cannot be opened; callers use
/// this only to decide when a tree has drained.
#[must_use]
pub fn process_alive(pid: u32) -> bool {
    // SAFETY: `pid` is a caller-supplied id; the handle is closed below.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if process.is_null() {
        return false;
    }
    let mut exit_code = 0_u32;
    // SAFETY: `process` is a valid handle for the duration of the call.
    let queried = unsafe { GetExitCodeProcess(process, &mut exit_code) };
    // SAFETY: `process` was opened above and is not used afterwards.
    unsafe {
        CloseHandle(process);
    }
    queried != 0 && exit_code as i32 == STILL_ACTIVE
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The environment a test child needs on Windows (never the API keys).
    fn child_env() -> BTreeMap<OsString, OsString> {
        let mut env = BTreeMap::new();
        for key in [
            "SystemRoot",
            "windir",
            "PATH",
            "TEMP",
            "TMP",
            "ComSpec",
            "PATHEXT",
        ] {
            if let Some(value) = std::env::var_os(key) {
                env.insert(OsString::from(key), value);
            }
        }
        env
    }

    /// Spawn `cmd /c ping -n <count> 127.0.0.1` directly into `job`.
    fn ping_job(job: &JobObject, count: &str) -> (u32, Child, Option<ChildStdin>) {
        let args = [
            OsString::from("/c"),
            OsString::from(format!("ping -n {count} 127.0.0.1 > NUL")),
        ];
        job.spawn(
            Path::new("cmd"),
            &args,
            &child_env(),
            None,
            true,
            None,
            None,
        )
        .expect("spawn into job object")
    }

    #[test]
    fn rejects_invalid_limits_before_touching_the_kernel() {
        let invalid = ResourceLimits {
            cpu_milli: 0,
            ..ResourceLimits::default()
        };
        match JobObject::create(&invalid) {
            Err(CgroupError::InvalidLimits(message)) => {
                assert!(message.contains("cpu_milli"), "{message}");
            }
            other => panic!("expected InvalidLimits, got {other:?}"),
        }
    }

    #[test]
    fn real_job_object_tracks_kills_and_reports_usage() {
        let job = JobObject::create(&ResourceLimits::default()).expect("create job");
        assert!(job.path().to_string_lossy().starts_with("job_object://"));
        assert_eq!(
            job.label("agent_a", "attempt-1"),
            "job_object://agent/agent_a/attempt/attempt-1"
        );
        assert!(job.is_empty().expect("empty before spawn"));
        let (pid, mut child, stdin) = ping_job(&job, "8");
        assert!(stdin.is_some(), "stdin must be piped");
        assert!(process_alive(pid), "child {pid} should be alive");
        assert!(!job.is_empty().expect("not empty after spawn"));

        // Peak memory is only reported once the child committed memory.
        let mut usage = job.capture_usage();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let peak = usage
                .get("job.peak_process_memory_bytes")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            if peak > 0 || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
            usage = job.capture_usage();
        }
        let peak = usage
            .get("job.peak_process_memory_bytes")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        assert!(peak > 0, "capture_usage = {usage:?}");
        let total = usage
            .get("job.total_processes")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        assert!(total >= 1, "capture_usage = {usage:?}");

        job.kill().expect("terminate job");
        job.wait_empty(Duration::from_secs(5))
            .expect("job drains after kill");
        assert!(job.is_empty().expect("empty after kill"));
        let status = child.wait().expect("reap child");
        assert!(
            !status.success(),
            "killed child must not succeed: {status:?}"
        );

        let final_usage = job.remove();
        assert!(
            final_usage.get("job.peak_process_memory_bytes").is_some(),
            "{final_usage:?}"
        );
        assert_eq!(final_usage.get("job.active_processes"), Some("0"));
    }

    #[test]
    fn closing_the_only_handle_kills_the_tree() {
        let job = JobObject::create(&ResourceLimits::default()).expect("create job");
        let (pid, mut child, _) = ping_job(&job, "20");
        assert!(process_alive(pid));
        drop(job); // last handle closes -> JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        let deadline = Instant::now() + Duration::from_secs(5);
        while process_alive(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !process_alive(pid),
            "KILL_ON_JOB_CLOSE must reap descendant {pid}"
        );
        let _ = child.wait();
    }

    #[test]
    fn assign_reaps_an_externally_spawned_process() {
        let job = JobObject::create(&ResourceLimits::default()).expect("create job");
        let mut command = Command::new("cmd");
        command.args(["/c", "ping -n 20 127.0.0.1 > NUL"]);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command.creation_flags(CREATE_NO_WINDOW);
        let mut child = command.spawn().expect("spawn plain child");
        let pid = child.id();
        assert!(process_alive(pid));
        job.assign(pid).expect("assign external process");
        assert!(!job.is_empty().expect("assigned process active"));
        job.kill().expect("kill assigned job");
        job.wait_empty(Duration::from_secs(5))
            .expect("assigned process drains");
        let _ = child.wait();
        assert!(job.is_empty().expect("empty after reaping"));
    }
}
