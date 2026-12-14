//! Defense-in-depth applied by an isolated worker before evaluating a tool.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use aios_proto::{LandlockPolicy, NamespacePolicy, RlimitPolicy, SandboxPolicy, SandboxReport};

use crate::error::{CgroupError, CgroupResult};

mod zip_namespace;

const READ_FILE: u64 = 1 << 2;
const READ_DIR: u64 = 1 << 3;
const WRITE_FILE: u64 = 1 << 1;
const EXECUTE: u64 = 1 << 0;
const REFER: u64 = 1 << 13;
const TRUNCATE: u64 = 1 << 14;
const FS_V1: u64 = (1 << 13) - 1;
const NET_BIND_TCP: u64 = 1 << 0;
const NET_CONNECT_TCP: u64 = 1 << 1;
const RULE_PATH_BENEATH: libc::c_int = 1;
const RULE_NET_PORT: libc::c_int = 2;
const RULESET_VERSION: libc::c_uint = 1;

#[repr(C)]
struct RulesetAttr {
    handled_fs: u64,
    handled_net: u64,
}

#[repr(C, packed)]
struct PathRule {
    allowed: u64,
    parent_fd: libc::c_int,
}

#[repr(C)]
struct NetRule {
    allowed: u64,
    port: u64,
}

pub(crate) fn apply(policy: &SandboxPolicy) -> CgroupResult<SandboxReport> {
    apply_inner(policy, None)
}

pub(crate) fn apply_zip(
    policy: &SandboxPolicy,
    workspace: &Path,
    interpreter: &Path,
) -> CgroupResult<SandboxReport> {
    if !policy.landlock.enabled
        || !policy.landlock.strict
        || !policy.landlock.allow_net_connect_ports.is_empty()
    {
        return Err(CgroupError::Unsupported(
            "ZIP sandbox requires strict Landlock policy without port exceptions".into(),
        ));
    }
    apply_inner(policy, Some((workspace, interpreter)))
}

fn apply_inner(policy: &SandboxPolicy, zip: Option<(&Path, &Path)>) -> CgroupResult<SandboxReport> {
    let mut report = SandboxReport::default();
    // Finish any optional namespace setup before taking away privileges the
    // process may need to set up its own namespace and UID/GID mapping.
    apply_namespaces(&policy.namespaces, &mut report)?;
    if policy.no_new_privs || policy.landlock.enabled {
        // SAFETY: mutates only the caller's no-new-privileges bit.
        let rc = unsafe {
            libc::prctl(
                libc::PR_SET_NO_NEW_PRIVS,
                1 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        };
        if rc != 0 {
            return Err(CgroupError::io(
                "PR_SET_NO_NEW_PRIVS",
                io::Error::last_os_error(),
            ));
        }
        report.no_new_privs_applied = true;
    }
    report.rlimits_applied = apply_limits(&policy.rlimits)?;
    if policy.landlock.enabled {
        match query_abi() {
            Ok(abi) => {
                report.landlock_abi = Some(abi);
                if abi < 4 {
                    let reason = format!("Landlock ABI {abi} does not constrain TCP ports");
                    if policy.landlock.strict {
                        return Err(CgroupError::Unsupported(reason));
                    }
                    report.landlock_degradation = Some(reason);
                }
                match restrict_landlock(&policy.landlock, abi) {
                    Ok(()) => report.landlock_enforced = true,
                    Err(error) if policy.landlock.strict => {
                        return Err(CgroupError::io("Landlock restrict worker", error));
                    }
                    Err(error) => report.landlock_degradation = Some(error.to_string()),
                }
            }
            Err(error) if error.raw_os_error() == Some(libc::ENOSYS) && zip.is_some() => {
                if let Some((workspace, interpreter)) = zip {
                    // Clamp the current limits without increasing tighter
                    // limits supplied by the launch policy.
                    report.rlimits_applied |= apply_limits(&RlimitPolicy {
                        core_bytes: Some(0),
                        nofile: Some(128),
                        fsize_bytes: Some(64 * 1024 * 1024),
                        ..RlimitPolicy::default()
                    })?;
                    zip_namespace::restrict(workspace, interpreter, &mut report)
                        .map_err(|error| CgroupError::io("ZIP namespace sandbox", error))?;
                }
            }
            Err(error) if error.raw_os_error() == Some(libc::ENOSYS) => {
                let allow_net = !policy.landlock.allow_net_connect_ports.is_empty();
                zip_namespace::apply_worker_seccomp_and_caps(allow_net, true, &mut report)
                    .map_err(|err| CgroupError::io("worker seccomp sandbox", err))?;
                report.landlock_degradation = Some(
                    "ENOSYS: enforced seccomp-BPF + namespace/capability fallback".to_owned(),
                );
            }
            Err(error) if policy.landlock.strict => {
                return Err(CgroupError::io("Landlock ABI", error));
            }
            Err(error) => report.landlock_degradation = Some(error.to_string()),
        }
    }
    if policy.namespaces.strict && !report.seccomp_enforced {
        let allow_net = !policy.landlock.allow_net_connect_ports.is_empty();
        zip_namespace::apply_worker_seccomp_and_caps(allow_net, false, &mut report)
            .map_err(|err| CgroupError::io("worker strict seccomp", err))?;
    }
    Ok(report)
}

fn apply_limits(policy: &RlimitPolicy) -> CgroupResult<bool> {
    let mut applied = false;
    for (resource, requested) in [
        (libc::RLIMIT_CPU, policy.cpu_secs),
        (libc::RLIMIT_FSIZE, policy.fsize_bytes),
        (libc::RLIMIT_NOFILE, policy.nofile),
        (libc::RLIMIT_CORE, policy.core_bytes),
        (libc::RLIMIT_AS, policy.address_space_bytes),
    ] {
        let Some(requested) = requested else {
            continue;
        };
        let mut current = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes one process-local limit to current.
        if unsafe { libc::getrlimit(resource, &mut current) } != 0 {
            return Err(CgroupError::io("getrlimit", io::Error::last_os_error()));
        }
        #[allow(clippy::unnecessary_cast)]
        let value = (requested.min(current.rlim_cur as u64)) as libc::rlim_t;
        let limit = libc::rlimit {
            rlim_cur: value,
            rlim_max: value,
        };
        // SAFETY: the kernel copies this complete limit and changes only our process.
        if unsafe { libc::setrlimit(resource, &limit) } != 0 {
            return Err(CgroupError::io("setrlimit", io::Error::last_os_error()));
        }
        applied = true;
    }
    Ok(applied)
}

fn query_abi() -> io::Result<u32> {
    // SAFETY: the version query takes no user pointer.
    let abi = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<RulesetAttr>(),
            0usize,
            RULESET_VERSION,
        )
    };
    if abi < 0 {
        return Err(io::Error::last_os_error());
    }
    u32::try_from(abi).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn restrict_landlock(policy: &LandlockPolicy, abi: u32) -> io::Result<()> {
    let handled_fs = FS_V1 | if abi >= 2 { REFER } else { 0 } | if abi >= 3 { TRUNCATE } else { 0 };
    let handled_net = if abi >= 4 {
        NET_BIND_TCP | NET_CONNECT_TCP
    } else {
        0
    };
    let attributes = RulesetAttr {
        handled_fs,
        handled_net,
    };
    let attributes_size = if abi >= 4 {
        std::mem::size_of::<RulesetAttr>()
    } else {
        std::mem::size_of::<u64>()
    };
    // SAFETY: kernel reads the supported prefix of the initialized attributes.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            &attributes,
            attributes_size,
            0u32,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = libc::c_int::try_from(fd)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    // SAFETY: the successful syscall returned an owned descriptor.
    let ruleset = unsafe { File::from_raw_fd(fd) };

    let fs_read = READ_FILE | READ_DIR;
    // Exclude device-node creation from the writable subtree.
    let fs_write = handled_fs & !(EXECUTE | (1 << 6) | (1 << 11));
    for (paths, access) in [
        (&policy.read_only_paths, fs_read),
        (&policy.read_write_paths, fs_read | fs_write),
        (&policy.exec_paths, fs_read | EXECUTE),
    ] {
        for path in paths {
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_PATH | libc::O_CLOEXEC)
                .open(path)?;
            let allowed = if file.metadata()?.is_dir() {
                access
            } else {
                access & (EXECUTE | READ_FILE | WRITE_FILE | TRUNCATE)
            };
            let rule = PathRule {
                allowed,
                parent_fd: file.as_raw_fd(),
            };
            // SAFETY: the ruleset fd and packed path attributes remain valid for this call.
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_landlock_add_rule,
                    ruleset.as_raw_fd(),
                    RULE_PATH_BENEATH,
                    &rule,
                    0u32,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    if abi >= 4 {
        for port in &policy.allow_net_connect_ports {
            let rule = NetRule {
                allowed: NET_CONNECT_TCP,
                port: u64::from(*port),
            };
            // SAFETY: the ruleset fd and net attributes remain valid for this call.
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_landlock_add_rule,
                    ruleset.as_raw_fd(),
                    RULE_NET_PORT,
                    &rule,
                    0u32,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    // SAFETY: restrict_self only adds constraints to the current thread and descendants.
    let rc = unsafe { libc::syscall(libc::SYS_landlock_restrict_self, ruleset.as_raw_fd(), 0u32) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn apply_namespaces(policy: &NamespacePolicy, report: &mut SandboxReport) -> CgroupResult<()> {
    let mut failures = Vec::new();
    if policy.unprivileged_user {
        // SAFETY: read the caller's numeric IDs before changing its namespace.
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        if let Err(error) = unshare(libc::CLONE_NEWUSER) {
            failures.push(format!("user: {error}"));
        } else {
            // Once unshared, a failed mapping cannot safely be reported as
            // ordinary degradation: the process entered an unmapped namespace.
            for (path, value) in [
                ("/proc/self/setgroups", "deny".to_owned()),
                ("/proc/self/uid_map", format!("{uid} {uid} 1")),
                ("/proc/self/gid_map", format!("{gid} {gid} 1")),
            ] {
                fs::write(path, value).map_err(|error| CgroupError::io(path, error))?;
            }
            report.namespaces_applied.push("user".to_owned());
        }
    }
    if policy.mount_ns {
        if let Err(error) = unshare(libc::CLONE_NEWNS) {
            failures.push(format!("mount: {error}"));
        } else {
            // SAFETY: make mounts private inside the new namespace before work.
            let rc = unsafe {
                libc::mount(
                    std::ptr::null(),
                    c"/".as_ptr(),
                    std::ptr::null(),
                    libc::MS_PRIVATE | libc::MS_REC,
                    std::ptr::null(),
                )
            };
            if rc != 0 {
                return Err(CgroupError::io(
                    "private mount namespace",
                    io::Error::last_os_error(),
                ));
            }
            report.namespaces_applied.push("mount".to_owned());
        }
    }
    if policy.net_ns {
        if let Err(error) = unshare(libc::CLONE_NEWNET) {
            failures.push(format!("network: {error}"));
        } else {
            report.namespaces_applied.push("network".to_owned());
        }
    }
    if !failures.is_empty() {
        let reason = failures.join(", ");
        if policy.strict {
            return Err(CgroupError::Unsupported(reason));
        }
        report.namespaces_degradation = Some(reason);
    }
    Ok(())
}

fn unshare(flags: libc::c_int) -> io::Result<()> {
    // SAFETY: the syscall changes only the calling process namespace.
    if unsafe { libc::unshare(flags) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_seccomp_enforces_no_new_privs_and_denies_ptrace_and_unshare() {
        // Run inside a forked child so seccomp does not taint the test runner process.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            let mut policy = SandboxPolicy::default();
            policy.namespaces.strict = true;
            let report = apply(&policy).expect("apply sandbox");
            assert!(report.no_new_privs_applied);
            assert!(report.seccomp_enforced);
            let ptrace_rc = unsafe { libc::ptrace(libc::PTRACE_TRACEME, 0, 0, 0) };
            assert_eq!(ptrace_rc, -1);
            assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EACCES));
            let unshare_rc = unsafe { libc::unshare(libc::CLONE_NEWUSER) };
            assert_eq!(unshare_rc, -1);
            assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EACCES));
            unsafe { libc::_exit(0) };
        }
        let mut status: libc::c_int = 0;
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        assert_eq!(waited, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
    }
}
