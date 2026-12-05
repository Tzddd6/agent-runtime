//! inotify-driven zero-poll reclamation wait. OWNER: cgroup-linux
//!
//! The Python R6.2.1 executor polled `cgroup.events` every 20 ms. This module
//! replaces that busy-wait with an `inotify(IN_MODIFY)` watch on
//! `cgroup.events` plus `poll(2)` on the inotify descriptor: the kernel
//! notifies us when the `populated` counter drops to zero, so a graceful
//! reclaim costs exactly one wakeup and zero polling.
//!
//! Only async-signal-safe libc calls are used here; no allocation happens in
//! any forked child (there is no fork in this module at all).

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::error::{CgroupError, CgroupResult};

/// Name of the cgroup v2 event file that carries the `populated` counter.
const EVENTS_FILE: &str = "cgroup.events";
/// Name of the file that lists member pids.
const PROCS_FILE: &str = "cgroup.procs";
/// Milliseconds granularity used when the fallback polling path is taken.
const FALLBACK_SLICE: Duration = Duration::from_millis(5);

/// Read the `populated` flag from a `cgroup.events` file.
///
/// Returns `Ok(None)` when the file exists but has no `populated` line (some
/// kernels/older formats), `Err(NotFound)` when the group disappeared.
pub fn read_populated(events: &Path) -> std::io::Result<Option<bool>> {
    read_event_flag(events, "populated")
}

pub(super) fn read_event_flag(events: &Path, key: &str) -> std::io::Result<Option<bool>> {
    let text = std::fs::read_to_string(events)?;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() == Some(key) {
            return match fields.next() {
                Some("0") => Ok(Some(false)),
                Some("1") => Ok(Some(true)),
                _ => Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid boolean cgroup event {key}"),
                )),
            };
        }
    }
    Ok(None)
}

/// Whether the attempt group currently has live members.
///
/// Missing files are reported as "not populated": a removed group is empty by
/// definition and reclamation is idempotent.
#[must_use]
pub fn is_populated(group: &Path) -> bool {
    match read_populated(&group.join(EVENTS_FILE)) {
        Ok(Some(populated)) => populated,
        Ok(None) => !procs_empty(group),
        Err(_) => false,
    }
}

fn procs_empty(group: &Path) -> bool {
    match std::fs::read_to_string(group.join(PROCS_FILE)) {
        Ok(text) => text.split_whitespace().next().is_none(),
        Err(_) => true,
    }
}

fn reclaim_timeout(group: &Path, timeout: Duration) -> CgroupError {
    CgroupError::ReclaimTimeout {
        path: group.to_path_buf(),
        timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
    }
}

/// Block until `cgroup.events` reports `populated 0`, or fail with
/// [`CgroupError::ReclaimTimeout`].
///
/// The wait is event driven: we register one inotify watch, then `poll(2)` the
/// descriptor. A 5 ms fallback slice is only used for synthetic fixture
/// directories that lack a real `cgroup.events` file (never for a real cgroup).
pub fn wait_populated_zero(group: &Path, timeout: Duration) -> CgroupResult<()> {
    wait_event_flag(group, "populated", false, timeout)
}

/// Wait for the kernel-reported cgroup event flag, without treating an absent
/// feature or a vanished group as a successful freeze/thaw.
pub(super) fn wait_event_flag(
    group: &Path,
    key: &str,
    expected: bool,
    timeout: Duration,
) -> CgroupResult<()> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        CgroupError::Unsupported("cgroup event timeout is out of range".to_owned())
    })?;
    let events = group.join(EVENTS_FILE);
    let reclaim = key == "populated" && !expected;
    let reached = || -> CgroupResult<bool> {
        if reclaim {
            Ok(group_has_no_members(group))
        } else {
            read_event_flag(&events, key)
                .map_err(|error| CgroupError::io(&events, error))?
                .map(|value| value == expected)
                .ok_or_else(|| {
                    CgroupError::Unsupported(format!("cgroup.events does not expose {key}"))
                })
        }
    };

    if reached()? {
        return Ok(());
    }
    let mut watch = match InotifyWatch::new(&events) {
        Ok(watch) => Some(watch),
        Err(error) if reclaim && error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(CgroupError::io(&events, error)),
    };
    loop {
        if reached()? {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            if reclaim {
                return Err(reclaim_timeout(group, timeout));
            }
            return Err(CgroupError::io(
                &events,
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("cgroup did not report {key} {}", u8::from(expected)),
                ),
            ));
        }
        let Some(watcher) = watch.as_mut() else {
            // Synthetic cgroup fixture without cgroup.events.
            std::thread::sleep(remaining.min(FALLBACK_SLICE));
            continue;
        };
        if watcher
            .wait(remaining)
            .map_err(|error| CgroupError::io(&events, error))?
            && watcher
                .drain()
                .map_err(|error| CgroupError::io(&events, error))?
        {
            if reached()? {
                return Ok(());
            }
            match watcher.add_watch() {
                Ok(()) => {}
                Err(error) if reclaim && error.kind() == std::io::ErrorKind::NotFound => {
                    watch = None;
                }
                Err(error) => return Err(CgroupError::io(&events, error)),
            }
        }
    }
}

/// True when the group is gone or neither `cgroup.events` nor `cgroup.procs`
/// shows any member.
fn group_has_no_members(group: &Path) -> bool {
    if !group.exists() {
        return true;
    }
    match read_populated(&group.join(EVENTS_FILE)) {
        Ok(Some(populated)) => !populated,
        Ok(None) => procs_empty(group),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => procs_empty(group),
        Err(_) => false,
    }
}

/// One inotify watch on `cgroup.events`, closed on drop.
struct InotifyWatch {
    fd: libc::c_int,
    path: CString,
}

impl InotifyWatch {
    fn new(events: &Path) -> std::io::Result<Self> {
        let path = CString::new(events.as_os_str().as_bytes())
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
        // SAFETY: plain libc call with a valid flags argument.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let watch = Self { fd, path };
        // SAFETY: `path` is a valid NUL-terminated string for the call.
        let wd = unsafe { libc::inotify_add_watch(watch.fd, watch.path.as_ptr(), libc::IN_MODIFY) };
        if wd < 0 {
            let error = std::io::Error::last_os_error();
            return Err(error);
        }
        debug_assert!(wd >= 0);
        Ok(watch)
    }
    fn add_watch(&mut self) -> std::io::Result<()> {
        // SAFETY: `path` is a valid NUL-terminated string for the call.
        let wd = unsafe { libc::inotify_add_watch(self.fd, self.path.as_ptr(), libc::IN_MODIFY) };
        if wd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    /// Block until the descriptor is readable or `timeout` elapses.
    ///
    /// Returns `Ok(true)` when an event is pending, `Ok(false)` on timeout.
    fn wait(&mut self, timeout: Duration) -> std::io::Result<bool> {
        let mut pollfd = libc::pollfd {
            fd: self.fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let millis = i32::try_from(timeout.as_millis())
            .unwrap_or(i32::MAX)
            .max(1);
        // SAFETY: valid pollfd array of length one; timeout is a plain integer.
        let ready = unsafe { libc::poll(&mut pollfd, 1, millis) };
        if ready < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                return Ok(false);
            }
            return Err(error);
        }
        Ok(ready > 0)
    }

    /// Drain pending inotify events. Returns `true` when the watch was removed.
    fn drain(&mut self) -> std::io::Result<bool> {
        let mut buffer = [0u8; 4096];
        let mut ignored = false;
        loop {
            // SAFETY: the buffer pointer/length pair is valid for the call.
            let read = unsafe {
                libc::read(
                    self.fd,
                    buffer.as_mut_ptr().cast::<libc::c_void>(),
                    buffer.len(),
                )
            };
            if read < 0 {
                let error = std::io::Error::last_os_error();
                return match error.kind() {
                    std::io::ErrorKind::WouldBlock => Ok(ignored),
                    std::io::ErrorKind::Interrupted => continue,
                    _ => Err(error),
                };
            }
            if read == 0 {
                return Ok(ignored);
            }
            let mut offset = 0usize;
            let total = read as usize;
            let header = std::mem::size_of::<libc::inotify_event>();
            while offset + header <= total {
                // SAFETY: there are at least header bytes in the initialized
                // region. A byte buffer does not guarantee struct alignment.
                let event = unsafe {
                    buffer
                        .as_ptr()
                        .add(offset)
                        .cast::<libc::inotify_event>()
                        .read_unaligned()
                };
                if event.mask & libc::IN_IGNORED != 0 {
                    ignored = true;
                }
                offset += header + event.len as usize;
            }
        }
    }
}

impl Drop for InotifyWatch {
    fn drop(&mut self) {
        // SAFETY: `fd` was returned by `inotify_init1` and is owned here.
        unsafe { libc::close(self.fd) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn parses_populated_lines() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("cgroup.events");
        std::fs::write(&events, "populated 1\nfrozen 0\n").unwrap();
        assert_eq!(read_populated(&events).unwrap(), Some(true));
        std::fs::write(&events, "populated 0\nfrozen 0\n").unwrap();
        assert_eq!(read_populated(&events).unwrap(), Some(false));
        assert!(!is_populated(dir.path()));
    }

    #[test]
    fn missing_group_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!is_populated(&dir.path().join("gone")));
        assert!(wait_populated_zero(&dir.path().join("gone"), Duration::from_millis(50)).is_ok());
    }

    #[test]
    fn already_empty_group_returns_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let mut events = std::fs::File::create(dir.path().join("cgroup.events")).unwrap();
        writeln!(events, "populated 0").unwrap();
        let started = Instant::now();
        wait_populated_zero(dir.path(), Duration::from_secs(5)).unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn times_out_when_still_populated() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("cgroup.events"), "populated 1\n").unwrap();
        let started = Instant::now();
        let error = wait_populated_zero(dir.path(), Duration::from_millis(120)).unwrap_err();
        assert!(matches!(error, CgroupError::ReclaimTimeout { .. }));
        assert!(started.elapsed() >= Duration::from_millis(100));
    }

    #[test]
    fn wakes_on_inotify_modify() {
        let dir = tempfile::tempdir().unwrap();
        let events = dir.path().join("cgroup.events");
        std::fs::write(&events, "populated 1\n").unwrap();
        let path = events.clone();
        let worker = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(80));
            std::fs::write(&path, "populated 0\n").unwrap();
        });
        let started = Instant::now();
        wait_populated_zero(dir.path(), Duration::from_secs(5)).unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        worker.join().unwrap();
    }
}
