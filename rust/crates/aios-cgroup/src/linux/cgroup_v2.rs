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

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aios_proto::{FreezeState, FreezeTransition, ResourceLimits, ResourceUsage};

use crate::error::{CgroupError, CgroupResult};
use crate::linux::inotify;
use crate::linux::psi_trigger::{self, FreezeOutcome, FreezePulse};
use crate::manager::{
    agent_dir_name, apply_limits, child_cgroups, sanitize_component, tenant_dir_name,
    verify_member, write_control, SpawnSpec, SpawnedProcess,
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

fn fault_counters(raw: &str) -> String {
    raw.lines()
        .filter(|line| {
            matches!(
                line.split_whitespace().next(),
                Some("pgfault" | "pgmajfault")
            )
        })
        .fold(String::new(), |mut result, line| {
            result.push_str(line);
            result.push('\n');
            result
        })
}

#[test]
fn fault_counters_preserve_missing_values() {
    assert_eq!(
        fault_counters("pgfault 23\nfile 8\npgmajfault 1\npgfault_other 1\n"),
        "pgfault 23\npgmajfault 1\n"
    );
    assert_eq!(fault_counters("anon 2048\n"), "");
    assert_eq!(fault_counters("pgfault 0\n"), "pgfault 0\n");
}

/// Linux cgroup v2 manager state.
#[derive(Debug)]
pub struct LinuxManager {
    root: PathBuf,
    agents: Mutex<BTreeMap<String, AgentCgroupSlot>>,
    closed: AtomicBool,
}

#[derive(Debug)]
struct AgentCgroupSlot {
    path: PathBuf,
    explicit_quota: Option<ResourceLimits>,
    freeze: Arc<Mutex<FreezeOwners>>,
    cpu_weight: Option<u32>,
    // Allocate names under the existing agent lock. ProcessService assigns
    // unique request IDs, so retaining one counter per ID grows without bound.
    last_attempt: u64,
}

#[derive(Debug, Default)]
struct FreezeOwners {
    manual: bool,
    psi: FreezePulse,
}

impl LinuxManager {
    /// Build a manager for an already validated (canonical) delegated root.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            agents: Mutex::new(BTreeMap::new()),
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
        let mut agents = self.agents.lock();
        self.ensure_open()?;
        let slot = self.ensure_agent_slot(&mut agents, agent_dir_name(agent), self.root.clone())?;
        if slot.explicit_quota != Some(limits) {
            slot.explicit_quota = None;
            apply_limits(&slot.path, &limits, false)?;
            slot.explicit_quota = Some(limits);
        }
        Ok(slot.path.clone())
    }

    fn ensure_tenant_root(&self, tenant: &str) -> CgroupResult<PathBuf> {
        let t_path = self.root.join(tenant_dir_name(tenant));
        if !t_path.exists() {
            std::fs::create_dir(&t_path).map_err(|error| CgroupError::io(&t_path, error))?;
            if let Err(error) = write_control(
                &t_path.join("cgroup.subtree_control"),
                "+cpu +memory +pids\n",
            ) {
                let _ = std::fs::remove_dir(&t_path);
                return Err(error);
            }
        }
        Ok(t_path)
    }

    fn ensure_agent_slot<'a>(
        &self,
        agents: &'a mut BTreeMap<String, AgentCgroupSlot>,
        key: String,
        parent_dir: PathBuf,
    ) -> CgroupResult<&'a mut AgentCgroupSlot> {
        use std::collections::btree_map::Entry;
        match agents.entry(key) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let dir_name = entry
                    .key()
                    .rsplit_once('/')
                    .map_or(entry.key().as_str(), |(_, a)| a);
                let path = parent_dir.join(dir_name);
                let created = match std::fs::create_dir(&path) {
                    Ok(()) => true,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
                    Err(error) => return Err(CgroupError::io(&path, error)),
                };
                if created {
                    // Agent groups hold only child groups. Enable controllers once
                    // and leave aggregate limits at the inherited defaults.
                    if let Err(error) =
                        write_control(&path.join("cgroup.subtree_control"), "+cpu +memory +pids\n")
                    {
                        let _ = std::fs::remove_dir(&path);
                        return Err(error);
                    }
                }
                Ok(entry.insert(AgentCgroupSlot {
                    path,
                    explicit_quota: None,
                    freeze: Arc::new(Mutex::new(FreezeOwners::default())),
                    cpu_weight: None,
                    last_attempt: 0,
                }))
            }
        }
    }

    /// Known agent roots, sorted for deterministic reporting.
    pub fn agent_roots(&self) -> Vec<PathBuf> {
        self.agents
            .lock()
            .values()
            .map(|slot| slot.path.clone())
            .collect()
    }

    /// Create the second-level attempt group `<attempt>-attempt-<n>`.
    pub fn create_attempt_for_tenant(
        &self,
        tenant: Option<&str>,
        agent: &str,
        attempt: &str,
        limits: ResourceLimits,
    ) -> CgroupResult<LinuxAttempt> {
        let (agent_path, sequence) = {
            let mut agents = self.agents.lock();
            self.ensure_open()?;
            let (parent_dir, key) = match tenant {
                Some(t) => {
                    let t_dir = self.ensure_tenant_root(t)?;
                    let a_dir = agent_dir_name(agent);
                    let composite = format!("{}/{a_dir}", tenant_dir_name(t));
                    (t_dir, composite)
                }
                None => (self.root.clone(), agent_dir_name(agent)),
            };
            let slot = self.ensure_agent_slot(&mut agents, key, parent_dir)?;
            // Never recycle a suffix, even after reclaim or failed creation.
            // This also handles different IDs with the same sanitized name.
            slot.last_attempt = slot.last_attempt.checked_add(1).ok_or_else(|| {
                CgroupError::delegation("agent cgroup attempt sequence exhausted")
            })?;
            (slot.path.clone(), slot.last_attempt)
        };
        let key = sanitize_component(attempt);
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

    pub fn kill_tenant(&self, tenant: &str) -> CgroupResult<()> {
        let mut agents = self.agents.lock();
        let prefix = format!("{}/", tenant_dir_name(tenant));
        let tenant_path = self.root.join(tenant_dir_name(tenant));
        if tenant_path.exists() {
            let _ = write_control(&tenant_path.join("cgroup.kill"), "1");
            let _ = inotify::wait_populated_zero(&tenant_path, DEFAULT_RECLAIM_TIMEOUT);
            remove_empty_subtree(&tenant_path)?;
        }
        agents.retain(|k, _| !k.starts_with(&prefix));
        Ok(())
    }

    pub fn set_frozen(
        &self,
        agent: &str,
        frozen: bool,
        timeout: Duration,
    ) -> CgroupResult<FreezeTransition> {
        let (path, freeze) = {
            let mut agents = self.agents.lock();
            self.ensure_open()?;
            let slot =
                self.ensure_agent_slot(&mut agents, agent_dir_name(agent), self.root.clone())?;
            (slot.path.clone(), Arc::clone(&slot.freeze))
        };
        let mut owners = freeze.lock();
        let control = path.join("cgroup.freeze");
        let events = path.join("cgroup.events");
        let before = read_freeze_request(&control)?;
        if inotify::read_event_flag(&events, "frozen")
            .map_err(|error| CgroupError::io(&events, error))?
            .is_none()
        {
            return Err(CgroupError::Unsupported(format!(
                "{} has no frozen event",
                events.display()
            )));
        }

        let started = Instant::now();
        if before != frozen {
            write_control(&control, if frozen { "1" } else { "0" })?;
        }
        if let Err(error) = inotify::wait_event_flag(&path, "frozen", frozen, timeout) {
            if before != frozen {
                if let Err(rollback) = write_control(&control, if before { "1" } else { "0" }) {
                    tracing::warn!(agent, %rollback, "could not restore original cgroup.freeze request");
                }
            }
            return Err(error);
        }
        owners.manual = frozen;
        // A manual resume explicitly clears any transient PSI freeze.
        if !frozen {
            owners.psi = FreezePulse::default();
        }
        Ok(FreezeTransition {
            agent: agent.to_owned(),
            state: if frozen {
                FreezeState::Frozen
            } else {
                FreezeState::Thawed
            },
            latency_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            cgroup_path: Some(path.display().to_string()),
        })
    }

    pub fn set_cpu_weight(&self, agent: &str, weight: u32) -> CgroupResult<()> {
        let mut agents = self.agents.lock();
        self.ensure_open()?;
        let slot =
            self.ensure_agent_slot(&mut agents, agent_dir_name(agent), self.root.clone())?;
        let mut owners = slot.freeze.lock();
        if weight != aios_proto::CpuWeightPolicy::default().background_weight {
            if owners.manual {
                owners.psi = FreezePulse::default();
            } else {
                owners.psi.release(&slot.path)?;
            }
        }
        psi_trigger::write_weight(&slot.path, weight)?;
        slot.cpu_weight = Some(weight);
        Ok(())
    }

    pub fn preempt_background(&self) -> CgroupResult<u64> {
        let targets: Vec<(PathBuf, Arc<Mutex<FreezeOwners>>)> = {
            let agents = self.agents.lock();
            self.ensure_open()?;
            let background = aios_proto::CpuWeightPolicy::default().background_weight;
            agents
                .values()
                .filter(|slot| slot.cpu_weight == Some(background))
                .map(|slot| (slot.path.clone(), Arc::clone(&slot.freeze)))
                .collect()
        };
        let mut frozen = 0;
        for (path, freeze) in targets {
            let mut owners = freeze.lock();
            if !owners.manual && owners.psi.start(&path)? == FreezeOutcome::Confirmed {
                frozen += 1;
            }
        }
        Ok(frozen)
    }

    pub fn restore_background(&self) -> CgroupResult<u64> {
        let targets: Vec<(PathBuf, Arc<Mutex<FreezeOwners>>)> = {
            let agents = self.agents.lock();
            agents
                .values()
                .map(|slot| (slot.path.clone(), Arc::clone(&slot.freeze)))
                .collect()
        };
        let mut restored = 0;
        let mut failure = None;
        for (path, freeze) in targets {
            let mut owners = freeze.lock();
            if !owners.psi.is_owned() {
                continue;
            }
            if owners.manual {
                owners.psi = FreezePulse::default();
            } else {
                match owners.psi.release(&path) {
                    Ok(confirmed) => restored += u64::from(confirmed),
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        failure.map_or(Ok(restored), Err)
    }

    pub fn freeze_state(&self, agent: &str) -> CgroupResult<FreezeState> {
        let path = self
            .agents
            .lock()
            .get(&agent_dir_name(agent))
            .map(|slot| slot.path.clone())
            .ok_or_else(|| CgroupError::Unsupported(format!("agent {agent} has no cgroup")))?;
        let request = read_freeze_request(&path.join("cgroup.freeze"))?;
        let events = path.join("cgroup.events");
        match inotify::read_event_flag(&events, "frozen")
            .map_err(|error| CgroupError::io(&events, error))?
        {
            Some(true) => Ok(FreezeState::Frozen),
            Some(false) if request => Ok(FreezeState::Freezing),
            Some(false) => Ok(FreezeState::Thawed),
            None => Err(CgroupError::Unsupported(format!(
                "{} has no frozen event",
                events.display()
            ))),
        }
    }

    /// Best-effort cleanup followed by the strict post-condition check: the
    /// delegated root must have no child cgroup and an empty `cgroup.procs`.
    pub fn close(&self) -> CgroupResult<()> {
        let agents = self.agents.lock();
        self.closed.store(true, Ordering::SeqCst);

        for slot in agents.values() {
            let agent_path = &slot.path;
            if !agent_path.exists() {
                continue;
            }
            let _ = write_control(&agent_path.join("cgroup.kill"), "1");
            if let Ok(entries) = std::fs::read_dir(agent_path) {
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
            let _ = std::fs::remove_dir(agent_path);
        }
        if let Ok(entries) = std::fs::read_dir(&self.root) {
            for entry in entries.flatten() {
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with("tenant_"))
                {
                    let _ = remove_empty_subtree(&entry.path());
                }
            }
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

pub(super) fn read_freeze_request(path: &Path) -> CgroupResult<bool> {
    let value = std::fs::read_to_string(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            CgroupError::Unsupported(format!("{} is unavailable", path.display()))
        } else {
            CgroupError::io(path, error)
        }
    })?;
    match value.trim() {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(CgroupError::io(
            path,
            std::io::ErrorKind::InvalidData.into(),
        )),
    }
}

/// Recover only AIOS-owned groups, after checking the complete root for foreign groups.
pub(crate) fn reap_aios_orphans(root: &Path) -> CgroupResult<()> {
    let groups = child_cgroups(root)?;
    for group in &groups {
        let is_hex = |id: &str, expected_len: usize| {
            id.len() == expected_len
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        let owned = group
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                name.strip_prefix("agent_").is_some_and(|id| is_hex(id, 24))
                    || name.strip_prefix("tenant_").is_some_and(|id| is_hex(id, 16))
            });
        if !owned {
            return Err(CgroupError::delegation(format!(
                "refusing to reap unrecognized cgroup {}",
                group.display()
            )));
        }
    }
    for group in groups {
        write_control(&group.join("cgroup.kill"), "1")?;
        inotify::wait_populated_zero(&group, DEFAULT_RECLAIM_TIMEOUT)?;
        remove_empty_subtree(&group)?;
    }
    Ok(())
}

fn remove_empty_subtree(group: &Path) -> CgroupResult<()> {
    for child in child_cgroups(group)? {
        remove_empty_subtree(&child)?;
    }
    std::fs::remove_dir(group).map_err(|error| CgroupError::io(group, error))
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
        // Isolated template diagnostics only. Read after reclamation, before
        // removing the cgroup. Faults include first-touch and file-backed pages.
        static COW_COUNTERS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if *COW_COUNTERS.get_or_init(|| std::env::var("AIOS_NN_COW_COUNTERS").as_deref() == Ok("1"))
        {
            if let Ok(raw) = std::fs::read_to_string(self.path.join("memory.stat")) {
                let faults = fault_counters(&raw);
                if !faults.is_empty() {
                    usage.insert("memory.stat", faults);
                }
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
