//! Linux PSI trigger registration, interruptible POLLPRI wait, and bounded freezer pulses.

use aios_proto::{AgentQosHook, PressureLevel, PsiTriggerConfig, PsiTriggerEvent};
use parking_lot::Mutex;
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{mpsc::SyncSender, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::inotify;
use crate::manager::write_control;
use crate::{CgroupError, CgroupResult};

#[derive(Clone, Debug, Default, Serialize)]
pub struct PsiPreemptionStats {
    pub psi_trigger_events: u64,
    pub psi_freeze_events: u64,
    pub psi_restore_events: u64,
    pub psi_queued: u64,
    pub psi_completed: u64,
    pub psi_slo_hits: u64,
    pub psi_planned_hold_us: u64,
    pub psi_cooldown_skips: u64,
    pub last_error: Option<String>,
}

fn adaptive_enabled() -> bool {
    !std::env::var("AIOS_NN_DISABLE").is_ok_and(|v| v.split(',').any(|s| s.trim() == "A2"))
}

impl PsiPreemptionStats {
    fn note(&mut self, event: u8) {
        match event {
            b'Q' => self.psi_queued = self.psi_queued.saturating_add(1),
            b'H' | b'M' if self.psi_completed < self.psi_queued => {
                self.psi_completed += 1;
                self.psi_slo_hits += u64::from(event == b'H');
            }
            _ => {}
        }
    }

    /// A live PSI edge is mandatory. Fresh pressure while work is queued
    /// may use the full configured pulse, never more. As the backlog drains,
    /// yield more CPU to background work, especially when SLOs are met.
    fn pulse(&self, max_hold: Duration, sustained: bool) -> Duration {
        if self.psi_queued == 0 {
            return max_hold;
        }
        let backlog = self.psi_queued.saturating_sub(self.psi_completed);
        if backlog == 0 {
            return Duration::ZERO;
        }
        let pending = backlog as f64 / self.psi_queued as f64;
        let missed = 1.0 - self.psi_slo_hits as f64 / self.psi_completed.max(1) as f64;
        let pressure = if sustained { 0.25 } else { 0.125 };
        max_hold.mul_f64((pressure + 0.5 * pending + 0.25 * missed).min(1.))
    }
}

/// Watches PSI trigger descriptors on one thread. The only scheduled wakeup
/// is the deadline of an outstanding freezer pulse.
pub struct PsiTriggerWatcher {
    shutdown: Option<UnixStream>,
    thread: Option<JoinHandle<()>>,
    stats: Arc<Mutex<PsiPreemptionStats>>,
}

impl PsiTriggerWatcher {
    pub fn start(
        root: &Path,
        config: PsiTriggerConfig,
        hook: Arc<dyn AgentQosHook>,
        hold: Duration,
    ) -> CgroupResult<Self> {
        Self::start_inner(root, config, hook, hold, None)
    }

    /// Send trigger notifications to a bounded channel. A slow consumer may
    /// miss notifications, while kernel and freezer counters remain exact.
    pub fn start_with_events(
        root: &Path,
        config: PsiTriggerConfig,
        hook: Arc<dyn AgentQosHook>,
        hold: Duration,
        events: SyncSender<PsiTriggerEvent>,
    ) -> CgroupResult<Self> {
        Self::start_inner(root, config, hook, hold, Some(events))
    }

    fn start_inner(
        root: &Path,
        config: PsiTriggerConfig,
        hook: Arc<dyn AgentQosHook>,
        hold: Duration,
        events: Option<SyncSender<PsiTriggerEvent>>,
    ) -> CgroupResult<Self> {
        if !(500_000..=10_000_000).contains(&config.window_us)
            || config.some_stall_us == 0
            || config.some_stall_us > config.window_us
            || hold.is_zero()
            || hold > Duration::from_millis(100)
        {
            return Err(CgroupError::Unsupported(
                "invalid PSI stall/window or freezer pulse (must be <=100 ms)".into(),
            ));
        }
        let mut watches = Vec::new();
        for (resource, enabled) in [
            ("cpu", config.monitor_cpu),
            ("memory", config.monitor_memory),
            ("io", config.monitor_io),
        ] {
            if !enabled {
                continue;
            }
            let path = if root == Path::new("/proc/pressure") {
                root.join(resource)
            } else {
                root.join(format!("{resource}.pressure"))
            };
            let mut fd = OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
                .open(&path)
                .map_err(|error| CgroupError::io(&path, error))?;
            let fs_magic = if root == Path::new("/proc/pressure") {
                libc::PROC_SUPER_MAGIC
            } else {
                libc::CGROUP2_SUPER_MAGIC
            };
            verify_fs(fd.as_fd(), fs_magic).map_err(|error| CgroupError::io(&path, error))?;
            let trigger = format!("some {} {}\0", config.some_stall_us, config.window_us);
            // A trigger must be installed by exactly one write.
            let length = fd
                .write(trigger.as_bytes())
                .map_err(|error| CgroupError::io(&path, error))?;
            if length != trigger.len() {
                return Err(CgroupError::io(&path, io::ErrorKind::WriteZero.into()));
            }
            watches.push((resource, fd));
        }
        if watches.is_empty() {
            return Err(CgroupError::Unsupported(
                "no PSI resources were selected".into(),
            ));
        }

        let (shutdown, read_shutdown) =
            UnixStream::pair().map_err(|error| CgroupError::io(root, error))?;
        let stats = Arc::new(Mutex::new(PsiPreemptionStats::default()));
        let thread_stats = Arc::clone(&stats);
        let thread = thread::Builder::new()
            .name("aios-psi-trigger".into())
            .spawn(move || {
                run(
                    &watches,
                    read_shutdown.as_raw_fd(),
                    &config,
                    hook.as_ref(),
                    hold,
                    &thread_stats,
                    events,
                );
            })
            .map_err(|error| CgroupError::io(root, error))?;
        Ok(Self {
            shutdown: Some(shutdown),
            thread: Some(thread),
            stats,
        })
    }

    #[must_use]
    pub fn stats(&self) -> PsiPreemptionStats {
        self.stats.lock().clone()
    }

    /// Record a queued urgent task (Q), on-time completion (H) or miss (M).
    /// Unknown bytes and unmatched completions are ignored.
    pub fn note_urgent(&self, event: u8) {
        self.stats.lock().note(event);
    }

    /// Stop the watcher, restore any pulse-owned freezes, and collect final counters.
    pub fn stop(mut self) -> PsiPreemptionStats {
        self.stop_and_join();
        self.stats()
    }

    fn stop_and_join(&mut self) {
        // Closing the write end wakes poll(POLLHUP) even if no PSI events arrive.
        self.shutdown.take();
        if let Some(thread) = self.thread.take() {
            if thread.join().is_err() {
                self.stats.lock().last_error = Some("PSI watcher panicked".into());
            }
        }
    }
}

impl Drop for PsiTriggerWatcher {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

fn run(
    watches: &[(&str, File)],
    shutdown: RawFd,
    config: &PsiTriggerConfig,
    hook: &dyn AgentQosHook,
    hold: Duration,
    stats: &Mutex<PsiPreemptionStats>,
    events: Option<SyncSender<PsiTriggerEvent>>,
) {
    let mut fds = Vec::with_capacity(watches.len() + 1);
    fds.push(libc::pollfd {
        fd: shutdown,
        events: libc::POLLIN,
        revents: 0,
    });
    fds.extend(watches.iter().map(|(_, file)| libc::pollfd {
        fd: file.as_raw_fd(),
        events: libc::POLLPRI,
        revents: 0,
    }));
    let mut deadline: Option<Instant> = None;
    let adaptive = adaptive_enabled();
    let mut previous_trigger: Option<Instant> = None;
    let mut resume_after: Option<Instant> = None;
    loop {
        let timeout = deadline.map_or(-1, |end| {
            let remaining = end.saturating_duration_since(Instant::now());
            remaining.as_micros().div_ceil(1_000) as libc::c_int
        });
        // SAFETY: fds owns a writable, initialized pollfd array for the entire call.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            stats.lock().last_error = Some(format!("PSI poll failed: {error}"));
            break;
        }
        if fds[0].revents != 0 {
            break;
        }
        if deadline.is_some_and(|end| end <= Instant::now()) {
            deadline = None;
            if !restore(hook, stats) {
                break;
            }
            if adaptive {
                resume_after = Some(Instant::now() + hold);
            }
        }
        if fds[1..]
            .iter()
            .any(|fd| fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0)
        {
            stats.lock().last_error =
                Some("kernel PSI trigger descriptor became unavailable".into());
            break;
        }
        for ((resource, _), fd) in watches.iter().zip(&fds[1..]) {
            if fd.revents & libc::POLLPRI == 0 {
                continue;
            }
            let pulse_started = Instant::now();
            let sustained = previous_trigger.is_some_and(|last| {
                pulse_started.duration_since(last)
                    <= Duration::from_micros(config.window_us).saturating_mul(2)
            });
            previous_trigger = Some(pulse_started);
            let active_hold = {
                let mut snapshot = stats.lock();
                snapshot.psi_trigger_events += 1;
                if adaptive && resume_after.is_some_and(|t| t > pulse_started) {
                    snapshot.psi_cooldown_skips += 1;
                    Duration::ZERO
                } else if adaptive {
                    snapshot.pulse(hold, sustained)
                } else {
                    hold
                }
            };
            if deadline.is_none() && !active_hold.is_zero() {
                stats.lock().psi_planned_hold_us += active_hold.as_micros() as u64;
                match hook.preempt_background(resource) {
                    Ok(frozen) => {
                        stats.lock().psi_freeze_events += frozen;
                        if frozen != 0 {
                            deadline = Some(pulse_started + active_hold);
                        }
                    }
                    Err(error) => {
                        stats.lock().last_error = Some(error);
                        restore(hook, stats);
                        return;
                    }
                }
            }
            if let Some(sender) = &events {
                let _ = sender.try_send(PsiTriggerEvent {
                    resource: (*resource).to_owned(),
                    stall_us: config.some_stall_us,
                    window_us: config.window_us,
                    level: PressureLevel::Elevated,
                    triggered_at: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_or(0.0, |duration| duration.as_secs_f64()),
                });
            }
        }
    }
    restore(hook, stats);
}

fn restore(hook: &dyn AgentQosHook, stats: &Mutex<PsiPreemptionStats>) -> bool {
    match hook.restore_background() {
        Ok(restored) => {
            stats.lock().psi_restore_events += restored;
            true
        }
        Err(error) => {
            stats.lock().last_error = Some(error);
            false
        }
    }
}

fn verify_fs(fd: BorrowedFd<'_>, expected: libc::c_long) -> io::Result<()> {
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: fd is live, stat points to writable space for one statfs.
    if unsafe { libc::fstatfs(fd.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful fstatfs initialized stat.
    let stat = unsafe { stat.assume_init() };
    if stat.f_type as libc::c_long == expected {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unexpected filesystem type for PSI or cgroup control",
        ))
    }
}

pub(crate) fn write_weight(path: &Path, weight: u32) -> CgroupResult<()> {
    if !(1..=10_000).contains(&weight) {
        return Err(CgroupError::Unsupported(
            "cpu.weight must be in 1..=10000".into(),
        ));
    }
    let control = path.join("cpu.weight");
    write_control(&control, &weight.to_string())?;
    let actual =
        std::fs::read_to_string(&control).map_err(|error| CgroupError::io(&control, error))?;
    if actual.trim().parse::<u32>() != Ok(weight) {
        return Err(CgroupError::Unsupported(format!(
            "cpu.weight readback mismatch on {}",
            path.display()
        )));
    }
    Ok(())
}

const FREEZER_ACK_TIMEOUT: Duration = Duration::from_millis(20);

#[derive(Debug, Default)]
pub(crate) struct FreezePulse {
    owned: bool,
    confirmed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FreezeOutcome {
    Skipped,
    Confirmed,
    AckTimedOut,
}

/// A real cgroup.events descriptor reports POLLPRI directly. Re-reading the
/// same descriptor after wakeup avoids an inotify registration race and the
/// teardown delay of a per-pulse watch. Ordinary files keep the fixture path.
fn wait_freezer_ack(path: &Path, expected: bool, deadline: Instant) -> CgroupResult<()> {
    let fallback = || {
        inotify::wait_event_flag(
            path,
            "frozen",
            expected,
            deadline.saturating_duration_since(Instant::now()),
        )
    };
    if !adaptive_enabled() {
        return fallback();
    }
    let events = path.join("cgroup.events");
    let mut file = File::open(&events).map_err(|e| CgroupError::io(&events, e))?;
    if verify_fs(file.as_fd(), libc::CGROUP2_SUPER_MAGIC).is_err() {
        return fallback();
    }
    let mut content = String::new();
    loop {
        content.clear();
        file.rewind()
            .and_then(|()| file.read_to_string(&mut content))
            .map_err(|e| CgroupError::io(&events, e))?;
        match content
            .lines()
            .find_map(|line| line.strip_prefix("frozen "))
        {
            Some("0") if !expected => return Ok(()),
            Some("1") if expected => return Ok(()),
            Some("1" | "0") => {}
            _ => {
                return Err(CgroupError::Unsupported(
                    "cgroup.events lacks a valid frozen flag".into(),
                ))
            }
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(CgroupError::io(&events, io::ErrorKind::TimedOut.into()));
        }
        let mut pollfd = libc::pollfd {
            fd: file.as_raw_fd(),
            events: libc::POLLPRI,
            revents: 0,
        };
        // SAFETY: One initialized, writable descriptor. The file stays open.
        let ready = unsafe {
            libc::poll(
                &mut pollfd,
                1,
                remaining.as_micros().div_ceil(1000) as libc::c_int,
            )
        };
        if ready < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(CgroupError::io(&events, err));
        }
        if ready > 0 && pollfd.revents & libc::POLLPRI == 0 {
            return Err(CgroupError::io(
                &events,
                io::Error::other("cgroup.events descriptor unavailable"),
            ));
        }
    }
}

impl FreezePulse {
    pub(crate) fn is_owned(&self) -> bool {
        self.owned
    }

    pub(crate) fn start(&mut self, path: &Path) -> CgroupResult<FreezeOutcome> {
        if self.owned {
            return Ok(FreezeOutcome::Skipped);
        }
        let events = path.join("cgroup.events");
        match inotify::read_event_flag(&events, "populated")
            .map_err(|error| CgroupError::io(&events, error))?
        {
            Some(true) => {}
            Some(false) => return Ok(FreezeOutcome::Skipped),
            None => {
                return Err(CgroupError::Unsupported(format!(
                    "{} has no populated event",
                    events.display()
                )));
            }
        }
        let control = path.join("cgroup.freeze");
        if super::cgroup_v2::read_freeze_request(&control)? {
            // An existing freezer request has a different owner.
            return Ok(FreezeOutcome::Skipped);
        }
        match inotify::read_event_flag(&events, "frozen")
            .map_err(|error| CgroupError::io(&events, error))?
        {
            Some(false) => {}
            Some(true) => return Ok(FreezeOutcome::Skipped),
            None => {
                return Err(CgroupError::Unsupported(format!(
                    "{} has no frozen event",
                    events.display()
                )));
            }
        }

        let deadline = Instant::now() + FREEZER_ACK_TIMEOUT;
        write_control(&control, "1")?;
        self.owned = true;
        let confirmation = wait_freezer_ack(path, true, deadline);
        let failure = match confirmation {
            Ok(()) if Instant::now() <= deadline => {
                self.confirmed = true;
                return Ok(FreezeOutcome::Confirmed);
            }
            Ok(()) => None,
            Err(CgroupError::Io { source, .. }) if source.kind() == io::ErrorKind::TimedOut => None,
            Err(error) => Some(error),
        };

        // Cancel immediately on a missed acknowledgement. The caller can retry
        // cleanup if either the cancel write or its readback fails.
        self.release(path)?;
        failure.map_or(Ok(FreezeOutcome::AckTimedOut), Err)
    }

    /// Return true only for a previously confirmed pulse that is now thawed.
    pub(crate) fn release(&mut self, path: &Path) -> CgroupResult<bool> {
        if !self.owned {
            return Ok(false);
        }
        let control = path.join("cgroup.freeze");
        if super::cgroup_v2::read_freeze_request(&control)? {
            write_control(&control, "0")?;
        }
        if super::cgroup_v2::read_freeze_request(&control)? {
            return Err(CgroupError::io(
                &control,
                io::Error::other("PSI freezer cancellation request did not clear"),
            ));
        }
        wait_freezer_ack(path, false, Instant::now() + FREEZER_ACK_TIMEOUT)?;
        let confirmed = self.confirmed;
        *self = Self::default();
        Ok(confirmed)
    }
}

/// Narrow hook for an already provisioned foreground/background sibling pair.
pub struct CgroupQosPair {
    interactive: PathBuf,
    background: PathBuf,
    state: Mutex<PairPulseState>,
}

#[derive(Default)]
struct PairPulseState {
    pulse: FreezePulse,
    freeze_ack_timeouts: u64,
}

impl CgroupQosPair {
    pub fn new(root: &Path, interactive: &Path, background: &Path) -> CgroupResult<Self> {
        let canonical = |path: &Path| {
            path.canonicalize()
                .map_err(|error| CgroupError::io(path, error))
        };
        let root = canonical(root)?;
        let interactive = canonical(interactive)?;
        let background = canonical(background)?;
        if interactive == background
            || interactive.parent() != Some(root.as_path())
            || background.parent() != Some(root.as_path())
        {
            return Err(CgroupError::Unsupported(
                "PSI QoS requires distinct sibling cgroups directly below its pressure root".into(),
            ));
        }
        for path in [&root, &interactive, &background] {
            let fd = File::open(path).map_err(|error| CgroupError::io(path, error))?;
            verify_fs(fd.as_fd(), libc::CGROUP2_SUPER_MAGIC)
                .map_err(|error| CgroupError::io(path, error))?;
        }
        Ok(Self {
            interactive,
            background,
            state: Mutex::new(PairPulseState::default()),
        })
    }

    /// Requests canceled after the acknowledgement budget, with thaw verified.
    pub fn freeze_ack_timeouts(&self) -> u64 {
        self.state.lock().freeze_ack_timeouts
    }
}

impl AgentQosHook for CgroupQosPair {
    fn set_cpu_weight(&self, agent: &str, weight: u32) -> Result<(), String> {
        let path = match agent {
            "interactive" => &self.interactive,
            "background" => &self.background,
            _ => return Err(format!("unknown PSI QoS group {agent}")),
        };
        write_weight(path, weight).map_err(|error| error.to_string())
    }

    fn preempt_background(&self, _reason: &str) -> Result<u64, String> {
        let mut state = self.state.lock();
        match state
            .pulse
            .start(&self.background)
            .map_err(|error| error.to_string())?
        {
            FreezeOutcome::Skipped => Ok(0),
            FreezeOutcome::Confirmed => Ok(1),
            FreezeOutcome::AckTimedOut => {
                state.freeze_ack_timeouts += 1;
                Ok(0)
            }
        }
    }

    fn restore_background(&self) -> Result<u64, String> {
        self.state
            .lock()
            .pulse
            .release(&self.background)
            .map(u64::from)
            .map_err(|error| error.to_string())
    }
}

impl Drop for CgroupQosPair {
    fn drop(&mut self) {
        if let Err(error) = self.restore_background() {
            tracing::warn!(%error, "could not restore PSI QoS background group");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backlog_and_slo_restrict_pulses_to_configured_budget() {
        let mut stats = PsiPreemptionStats::default();
        let max = Duration::from_millis(20);
        assert_eq!(stats.pulse(max, false), max);
        for byte in b"H?QQQQ" {
            stats.note(*byte);
        }
        assert_eq!(stats.psi_completed, 0);
        assert_eq!(stats.pulse(max, true), max);
        assert!(stats.pulse(max, false) < max);
        let mut slow = stats.clone();
        slow.note(b'M');
        stats.note(b'H');
        assert!(stats.pulse(max, true) < slow.pulse(max, true));
        for byte in b"HHMM" {
            stats.note(*byte);
        }
        assert_eq!(stats.psi_completed, 4);
        assert_eq!(stats.psi_slo_hits, 3);
        assert_eq!(stats.pulse(max, true), Duration::ZERO);
    }

    #[test]
    fn missed_freeze_ack_is_canceled_and_never_counted_as_a_restore() {
        let group = tempfile::tempdir().unwrap();
        let control = group.path().join("cgroup.freeze");
        std::fs::write(&control, "0").unwrap();
        std::fs::write(
            group.path().join("cgroup.events"),
            "populated 1\nfrozen 0\n",
        )
        .unwrap();
        let mut pulse = FreezePulse::default();

        assert_eq!(
            pulse.start(group.path()).unwrap(),
            FreezeOutcome::AckTimedOut
        );
        assert_eq!(std::fs::read_to_string(control).unwrap(), "0");
        assert!(!pulse.is_owned());
        assert!(!pulse.release(group.path()).unwrap());
    }

    #[test]
    fn already_frozen_groups_are_not_claimed_or_thawed() {
        let group = tempfile::tempdir().unwrap();
        let control = group.path().join("cgroup.freeze");
        let events = group.path().join("cgroup.events");
        std::fs::write(&events, "populated 1\nfrozen 1\n").unwrap();
        let mut pulse = FreezePulse::default();

        for request in ["0", "1"] {
            std::fs::write(&control, request).unwrap();
            assert_eq!(pulse.start(group.path()).unwrap(), FreezeOutcome::Skipped);
            assert!(!pulse.release(group.path()).unwrap());
            assert_eq!(std::fs::read_to_string(&control).unwrap(), request);
        }
    }

    #[test]
    fn delayed_thaw_keeps_ownership_until_readback_and_counts_once() {
        let group = tempfile::tempdir().unwrap();
        let control = group.path().join("cgroup.freeze");
        let events = group.path().join("cgroup.events");
        std::fs::write(&control, "1").unwrap();
        std::fs::write(&events, "populated 1\nfrozen 1\n").unwrap();
        let mut pulse = FreezePulse {
            owned: true,
            confirmed: true,
        };

        assert!(pulse.release(group.path()).is_err());
        assert_eq!(std::fs::read_to_string(&control).unwrap(), "0");
        assert!(pulse.is_owned());

        std::fs::write(&events, "populated 1\nfrozen 0\n").unwrap();
        assert!(pulse.release(group.path()).unwrap());
        assert!(!pulse.is_owned());
        assert!(!pulse.release(group.path()).unwrap());
    }
}
