//! Strict cgroup v2 hierarchy driver. OWNER: cgroup-linux
//!
//! Owns the two-level hierarchy used by every launch:
//!
//! ```text
//! <delegated-root>/                    (validated once, fail-closed)
//!   agent_<sha256(agent)[:24]>/        (agent limits + subtree_control)
//!     <attempt>-attempt-<n>/           (attempt limits, leaf)
//! ```
//!
//! Reclamation is event driven (`cgroup.events` + inotify) and idempotent:
//! `kill()` may be repeated, `remove()` may be retried, counters are captured
//! *before* the rmdir so receipts carry real kernel numbers.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use aios_proto::{ResourceLimits, ResourceUsage};

use crate::error::{CgroupError, CgroupResult};
use crate::linux::inotify;
use crate::manager::{
    agent_dir_name, apply_limits, sanitize_component, verify_member, write_control, SpawnSpec,
    SpawnedProcess,
};

/// How long [`LinuxAttempt::remove`] waits for `populated 0` before failing.
pub const DEFAULT_RECLAIM_TIMEOUT: Duration = Duration::from_secs(5);

/// Attempt-count document captured on removal, in the Python receipt order.
pub const USAGE_FILES: [&str; 5] = [
    "memory.peak",
    "memory.events",
    "cpu.stat",
    "pids.peak",
    "pids.events",
];

/// Linux cgroup v2 manager state.
#[derive(Debug)]
pub struct LinuxManager {
    root: PathBuf,
    agents: Mutex<BTreeMap<String, PathBuf>>,
    next_attempt: Mutex<HashMap<(String, String), u64>>,
    closed: AtomicBool,
}

impl LinuxManager {
    /// Build a manager for an already validated (canonical) delegated root.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            agents: Mutex::new(BTreeMap::new()),
            next_attempt: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    /// The validated delegated root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn ensure_open(&self) -> CgroupResult<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(CgroupError::delegation(
                "cgroup manager is already closed; no new attempts may be created",
            ));
        }
        Ok(())
    }

    /// Create (or reuse) `agent_<sha256(agent)[:24]>`, enable the controllers
    /// for its children and write the agent-level caps.
    pub fn ensure_agent(&self, agent: &str, limits: ResourceLimits) -> CgroupResult<PathBuf> {
        self.ensure_open()?;
        let name = agent_dir_name(agent);
        let path = self.root.join(&name);
        {
            let mut agents = self
                .agents
                .lock()
                .map_err(|_| CgroupError::delegation("agent registry poisoned"))?;
            agents.insert(name, path.clone());
        }
        std::fs::create_dir_all(&path).map_err(|error| CgroupError::io(&path, error))?;
        // The agent group only holds child groups, so it is legal (and
        // required by the no-internal-process rule) to enable controllers.
        write_control(&path.join("cgroup.subtree_control"), "+cpu +memory +pids\n")?;
        apply_limits(&path, &limits, false)?;
        Ok(path)
    }

    /// Known agent roots, sorted for deterministic reporting.
    pub fn agent_roots(&self) -> Vec<PathBuf> {
        match self.agents.lock() {
            Ok(agents) => agents.values().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Create the second-level attempt group `<attempt>-attempt-<n>`.
    pub fn create_attempt(
        &self,
        agent: &str,
        attempt: &str,
        limits: ResourceLimits,
    ) -> CgroupResult<LinuxAttempt> {
        self.ensure_open()?;
        let agent_path = self.ensure_agent(agent, limits)?;
        let key = sanitize_component(attempt);
        let sequence = {
            let mut counters = self
                .next_attempt
                .lock()
                .map_err(|_| CgroupError::delegation("attempt registry poisoned"))?;
            let counter = counters
                .entry((agent_dir_name(agent), key.clone()))
                .or_insert(0);
            *counter += 1;
            *counter
        };
        let name = format!("{key}-attempt-{sequence}");
        let path = agent_path.join(&name);
        std::fs::create_dir(&path).map_err(|error| CgroupError::io(&path, error))?;
        if let Err(error) = apply_limits(&path, &limits, true) {
            // Never leave a half-configured attempt group behind.
            let _ = std::fs::remove_dir(&path);
            return Err(error);
        }
        Ok(LinuxAttempt { path })
    }

    /// Best-effort cleanup followed by the strict post-condition check: the
    /// delegated root must have no child cgroup and an empty `cgroup.procs`.
    pub fn close(&self) -> CgroupResult<()> {
        self.closed.store(true, Ordering::SeqCst);

        let agents: Vec<PathBuf> = self
            .agents
            .lock()
            .map(|agents| agents.values().cloned().collect())
            .unwrap_or_default();
        for agent_path in agents {
            if !agent_path.exists() {
                continue;
            }
            let _ = write_control(&agent_path.join("cgroup.kill"), "1");
            if let Ok(entries) = std::fs::read_dir(&agent_path) {
                for entry in entries.flatten() {
                    let is_dir = entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false);
                    if !is_dir {
                        continue;
                    }
                    let attempt_path = entry.path();
                    let _ = write_control(&attempt_path.join("cgroup.kill"), "1");
                    let _ = inotify::wait_populated_zero(&attempt_path, DEFAULT_RECLAIM_TIMEOUT);
                    let _ = std::fs::remove_dir(&attempt_path);
                }
            }
            let _ = std::fs::remove_dir(&agent_path);
        }

        let mut leftovers = Vec::new();
        let entries =
            std::fs::read_dir(&self.root).map_err(|error| CgroupError::io(&self.root, error))?;
        for entry in entries.flatten() {
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                leftovers.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        if !leftovers.is_empty() {
            leftovers.sort();
            return Err(CgroupError::delegation(format!(
                "cgroup root {} still has residual child cgroups after close: {}",
                self.root.display(),
                leftovers.join(",")
            )));
        }
        let procs_path = self.root.join("cgroup.procs");
        let procs = std::fs::read_to_string(&procs_path)
            .map_err(|error| CgroupError::io(&procs_path, error))?;
        if procs.trim().is_empty() {
            Ok(())
        } else {
            Err(CgroupError::delegation(format!(
                "cgroup root {} still has member pids after close: {}",
                self.root.display(),
                procs.trim()
            )))
        }
    }
}

/// One attempt group (leaf) inside an agent group.
#[derive(Debug, Clone)]
pub struct LinuxAttempt {
    path: PathBuf,
}

impl LinuxAttempt {
    /// Real cgroup directory of the attempt.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the attempt directory still exists.
    #[must_use]
    pub fn exists(&self) -> bool {
        self.path.exists()
    }

    /// Whether the group has no members (missing directory counts as empty).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.path.exists() || !inotify::is_populated(&self.path)
    }

    /// Write `1` to `cgroup.kill` (kernel kills every member). Idempotent.
    pub fn kill(&self) -> CgroupResult<()> {
        if !self.path.exists() {
            return Ok(());
        }
        let kill_file = self.path.join("cgroup.kill");
        if !kill_file.exists() {
            return Ok(());
        }
        match write_control(&kill_file, "1") {
            Ok(()) => Ok(()),
            Err(CgroupError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(())
            }
            Err(other) => Err(other),
        }
    }

    /// Move `pid` into the group and verify by reading `cgroup.procs` back.
    pub fn write_procs_and_verify(&self, pid: u32) -> CgroupResult<()> {
        let procs = self.path.join("cgroup.procs");
        write_control(&procs, &format!("{pid}\n"))?;
        verify_member(&procs, pid)
    }

    /// Event-driven wait for `populated 0`.
    pub fn wait_empty(&self, timeout: Duration) -> CgroupResult<()> {
        inotify::wait_populated_zero(&self.path, timeout)
    }

    /// Capture the raw cgroup counter files (missing files are skipped).
    #[must_use]
    pub fn capture_usage(&self) -> ResourceUsage {
        let mut usage = ResourceUsage::new();
        for name in USAGE_FILES {
            let path = self.path.join(name);
            if let Ok(text) = std::fs::read_to_string(&path) {
                usage.insert(name, text);
            }
        }
        usage
    }

    /// `kill` -> `wait_empty` -> `capture_usage` -> `rmdir`, safe to retry.
    pub fn remove(&self) -> CgroupResult<ResourceUsage> {
        if !self.path.exists() {
            return Ok(ResourceUsage::new());
        }
        let kill_error = self.kill().err();
        self.wait_empty(DEFAULT_RECLAIM_TIMEOUT)?;
        let usage = self.capture_usage();
        if let Some(error) = kill_error {
            // The group is empty, but a failed kill is still reported instead
            // of being swallowed: the receipt must stay honest.
            return Err(error);
        }
        let mut last_error = None;
        for attempt in 0..3u32 {
            match std::fs::remove_dir(&self.path) {
                Ok(()) => return Ok(usage),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(usage),
                Err(error) => {
                    last_error = Some(error);
                    if attempt < 2 {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            }
        }
        Err(CgroupError::io(
            &self.path,
            last_error.unwrap_or_else(|| std::io::Error::from_raw_os_error(16)),
        ))
    }

    /// Spawn one worker inside this attempt group.
    pub fn spawn(&self, spec: &SpawnSpec) -> CgroupResult<SpawnedProcess> {
        crate::linux::spawn::spawn_attempt(&self.path, spec)
    }
}
