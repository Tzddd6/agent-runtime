//! Fail-closed namespace equivalent for the dedicated ZIP verifier process.

use std::path::Path;

use aios_proto::SandboxReport;

#[cfg(all(
    any(target_arch = "x86_64", target_arch = "aarch64"),
    target_endian = "little",
    target_pointer_width = "64"
))]
mod linux {
    use std::env;
    use std::ffi::CString;
    use std::fs;
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
    use std::path::{Path, PathBuf};
    use std::ptr;

    use super::SandboxReport;

    const ROOT_FLAGS: libc::c_ulong = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
    const OLD_ROOT: &str = ".aios-old-root";
    const STAGING: &str = ".aios-mount-root";

    fn invalid(message: &'static str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidInput, message)
    }

    fn checked(result: libc::c_int) -> io::Result<()> {
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn cpath(path: &Path) -> io::Result<CString> {
        CString::new(path.as_os_str().as_bytes()).map_err(|_| invalid("path contains a NUL"))
    }

    fn inherited_fds(workspace: &Path) -> io::Result<()> {
        if fs::read_dir("/proc/self/task")?.count() != 1 {
            return Err(invalid("ZIP namespace setup requires one thread"));
        }
        let descriptors = Path::new("/proc/self/fd");
        let entries = fs::read_dir(descriptors)?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<io::Result<Vec<_>>>()?;
        for name in entries {
            if matches!(name.to_str(), Some("0" | "1" | "2")) {
                continue;
            }
            // The directory iterator's own FD has already been closed.
            match fs::read_link(descriptors.join(name)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                _ => return Err(invalid("unexpected inherited descriptor")),
            }
        }
        for fd in 0..=2 {
            let path = PathBuf::from(format!("/proc/self/fd/{fd}"));
            let metadata = fs::metadata(&path)?;
            let kind = metadata.file_type();
            let allowed = kind.is_fifo()
                || (kind.is_char_device() && metadata.rdev() == libc::makedev(1, 3))
                || (kind.is_file() && fs::read_link(path)?.starts_with(workspace));
            if !allowed {
                return Err(invalid("unsafe inherited standard descriptor"));
            }
        }
        Ok(())
    }

    fn target(root: &Path, path: &Path) -> io::Result<PathBuf> {
        let relative = path
            .strip_prefix("/")
            .map_err(|_| invalid("mount path is not absolute"))?;
        let destination = root.join(relative);
        if fs::metadata(path)?.is_dir() {
            fs::create_dir_all(&destination)?;
        } else {
            let parent = destination
                .parent()
                .ok_or_else(|| invalid("missing mount parent"))?;
            fs::create_dir_all(parent)?;
            fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&destination)?;
        }
        Ok(destination)
    }

    fn bind(root: &Path, path: &Path, flags: libc::c_ulong) -> io::Result<()> {
        let destination = cpath(&target(root, path)?)?;
        let source = cpath(path)?;
        // SAFETY: both paths are live C strings; mount propagation is private.
        // Non-recursive binds intentionally do not copy nested host mounts.
        checked(unsafe {
            libc::mount(
                source.as_ptr(),
                destination.as_ptr(),
                ptr::null(),
                libc::MS_BIND,
                ptr::null(),
            )
        })?;
        // SAFETY: changes flags only on the new namespace-local bind mount.
        checked(unsafe {
            libc::mount(
                ptr::null(),
                destination.as_ptr(),
                ptr::null(),
                libc::MS_BIND | libc::MS_REMOUNT | flags,
                ptr::null(),
            )
        })
    }

    struct Staging {
        path: PathBuf,
        mounted: bool,
    }

    impl Drop for Staging {
        fn drop(&mut self) {
            if self.mounted {
                if let Ok(path) = cpath(&self.path) {
                    // SAFETY: path names only this worker's private tmpfs.
                    unsafe { libc::umount2(path.as_ptr(), libc::MNT_DETACH) };
                }
            }
            let _ = fs::remove_dir(&self.path);
        }
    }

    fn switch_root(staging: &mut Staging) -> io::Result<()> {
        let old_root = staging.path.join(OLD_ROOT);
        fs::create_dir(&old_root)?;
        let stage = cpath(&staging.path)?;
        let old = cpath(&old_root)?;
        // SAFETY: paths name the staging mount and a fresh directory within it.
        if unsafe { libc::syscall(libc::SYS_pivot_root, stage.as_ptr(), old.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // The host-side mount point is now only an empty directory reached
        // through the workspace bind, not a handle to the previous root.
        staging.mounted = false;
        env::set_current_dir("/")?;
        // SAFETY: remove the old root only from this private namespace.
        checked(unsafe { libc::umount2(c"/.aios-old-root".as_ptr(), libc::MNT_DETACH) })?;
        fs::remove_dir(Path::new("/").join(OLD_ROOT))?;
        fs::remove_dir(&staging.path)?;
        // SAFETY: remount the new tmpfs root without writes, not its children.
        checked(unsafe {
            libc::mount(
                ptr::null(),
                c"/".as_ptr(),
                ptr::null(),
                libc::MS_REMOUNT | libc::MS_RDONLY | ROOT_FLAGS,
                ptr::null(),
            )
        })
    }

    #[repr(C)]
    struct CapabilityHeader {
        version: u32,
        pid: i32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default, PartialEq, Eq)]
    struct Capabilities {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }

    fn drop_capabilities() -> io::Result<()> {
        const NOROOT_LOCKED: libc::c_ulong = 3; // SECBIT_NOROOT | SECBIT_NOROOT_LOCKED
                                                // SAFETY: securebits and bounding set belong to this worker thread.
        let securebits = unsafe { libc::prctl(libc::PR_GET_SECUREBITS) };
        if securebits < 0 {
            return Err(io::Error::last_os_error());
        }
        checked(unsafe {
            libc::prctl(
                libc::PR_SET_SECUREBITS,
                securebits as libc::c_ulong | NOROOT_LOCKED,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        })?;
        for capability in 0..64 as libc::c_ulong {
            let query = || {
                // SAFETY: the kernel validates the capability number.
                unsafe {
                    libc::prctl(
                        libc::PR_CAPBSET_READ,
                        capability,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                    )
                }
            };
            let bound = query();
            if bound < 0 {
                let error = io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::EINVAL) {
                    break; // end of the kernel's contiguous capability numbers
                }
                return Err(error);
            }
            if bound != 0 {
                // SAFETY: irreversible drop is limited to this worker thread.
                checked(unsafe {
                    libc::prctl(
                        libc::PR_CAPBSET_DROP,
                        capability,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                        0 as libc::c_ulong,
                    )
                })?;
                if query() != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "capability remained in bounding set",
                    ));
                }
            }
        }
        // SAFETY: process-local ambient capability command; NNP is already set.
        checked(unsafe {
            libc::prctl(
                libc::PR_CAP_AMBIENT,
                libc::PR_CAP_AMBIENT_CLEAR_ALL as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        })?;
        let mut header = CapabilityHeader {
            version: 0x2008_0522,
            pid: 0,
        };
        let empty = [Capabilities::default(); 2];
        let mut actual = empty;
        // SAFETY: Linux capability ABI v3 takes two records; pid 0 is caller.
        if unsafe { libc::syscall(libc::SYS_capset, &header, empty.as_ptr()) } != 0
            || unsafe { libc::syscall(libc::SYS_capget, &mut header, actual.as_mut_ptr()) } != 0
        {
            return Err(io::Error::last_os_error());
        }
        if actual != empty {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "capabilities remained after drop",
            ));
        }
        Ok(())
    }

    const fn insn(code: u16, jt: u8, jf: u8, k: u32) -> libc::sock_filter {
        libc::sock_filter { code, jt, jf, k }
    }

    fn install_filter(allow_network_ports: bool) -> io::Result<()> {
        #[cfg(target_arch = "x86_64")]
        const AUDIT_ARCH: u32 = 0xc000_003e;
        #[cfg(target_arch = "aarch64")]
        const AUDIT_ARCH: u32 = 0xc000_00b7;
        const LD: u16 = 0x20;
        const EQ: u16 = 0x15;
        const SET: u16 = 0x45;
        const RET: u16 = 0x06;
        const KILL: u32 = 0x8000_0000;
        const ERRNO: u32 = 0x0005_0000;
        let deny = insn(RET, 0, 0, ERRNO | libc::EACCES as u32);
        let mut code = vec![
            insn(LD, 0, 0, 4), // seccomp_data.arch
            insn(EQ, 1, 0, AUDIT_ARCH),
            insn(RET, 0, 0, KILL),
            insn(LD, 0, 0, 0), // seccomp_data.nr
        ];
        #[cfg(target_arch = "x86_64")]
        code.extend([insn(0x35, 0, 1, 0x4000_0000), insn(RET, 0, 0, KILL)]); // x32 ABI
        if !allow_network_ports {
            for syscall in [libc::SYS_socket, libc::SYS_bind, libc::SYS_connect] {
                code.extend([insn(EQ, 0, 1, syscall as u32), deny]);
            }
        }
        for syscall in [
            libc::SYS_unshare,
            libc::SYS_setns,
            libc::SYS_mount,
            libc::SYS_fsopen,
            libc::SYS_fsconfig,
            libc::SYS_fsmount,
            libc::SYS_open_tree,
            libc::SYS_move_mount,
            libc::SYS_mount_setattr,
            libc::SYS_umount2,
            libc::SYS_pivot_root,
            libc::SYS_chroot,
            libc::SYS_io_uring_setup,
            libc::SYS_io_uring_enter,
            libc::SYS_io_uring_register,
            libc::SYS_keyctl,
            libc::SYS_add_key,
            libc::SYS_request_key,
            libc::SYS_bpf,
            libc::SYS_perf_event_open,
            libc::SYS_open_by_handle_at,
            libc::SYS_ptrace,
            libc::SYS_process_vm_readv,
            libc::SYS_process_vm_writev,
        ] {
            code.extend([insn(EQ, 0, 1, syscall as u32), deny]);
        }
        // Rust's exec error handshake can use an unnamed local socket pair.
        // It needs no access to filesystem, abstract or network socket names.
        code.extend([
            insn(EQ, 0, 4, libc::SYS_socketpair as u32),
            insn(LD, 0, 0, 16),
            insn(EQ, 1, 0, libc::AF_UNIX as u32),
            deny,
            insn(RET, 0, 0, 0x7fff_0000), // allow
            // Preserve libc's ordinary process/thread creation fallback.
            insn(EQ, 0, 1, libc::SYS_clone3 as u32),
            insn(RET, 0, 0, ERRNO | libc::ENOSYS as u32),
            insn(EQ, 0, 3, libc::SYS_clone as u32),
            insn(LD, 0, 0, 16), // low word of seccomp_data.args[0]
            insn(
                SET,
                0,
                1,
                (libc::CLONE_NEWNS
                    | libc::CLONE_NEWCGROUP
                    | libc::CLONE_NEWUTS
                    | libc::CLONE_NEWIPC
                    | libc::CLONE_NEWUSER
                    | libc::CLONE_NEWPID
                    | libc::CLONE_NEWNET) as u32,
            ),
            deny,
            insn(RET, 0, 0, 0x7fff_0000), // allow
        ]);
        let program = libc::sock_fprog {
            len: u16::try_from(code.len()).map_err(|_| invalid("seccomp program is too long"))?,
            filter: code.as_mut_ptr(),
        };
        // SAFETY: kernel copies the live filter; NNP is already set.
        checked(unsafe {
            libc::prctl(
                libc::PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER as libc::c_ulong,
                &program,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            )
        })
    }

    pub(super) fn apply(
        workspace: &Path,
        interpreter: &Path,
        report: &mut SandboxReport,
    ) -> io::Result<()> {
        if !report.no_new_privs_applied
            || !workspace.is_absolute()
            || workspace != workspace.canonicalize()?
            || !workspace.is_dir()
            || !interpreter.is_absolute()
            || interpreter != interpreter.canonicalize()?
            || !interpreter.is_file()
        {
            return Err(invalid(
                "ZIP sandbox requires canonical workspace and Python paths",
            ));
        }
        let mut executable_roots = ["/usr", "/lib", "/lib64"]
            .into_iter()
            .map(PathBuf::from)
            .filter(|path| path.is_dir())
            .collect::<Vec<_>>();
        if !interpreter.starts_with("/usr") {
            let bin = interpreter
                .parent()
                .ok_or_else(|| invalid("missing Python bin directory"))?;
            let prefix = bin
                .parent()
                .ok_or_else(|| invalid("missing Python prefix"))?;
            if bin.file_name().and_then(|name| name.to_str()) != Some("bin")
                || prefix == Path::new("/")
            {
                return Err(invalid("unsupported Python prefix"));
            }
            executable_roots.push(interpreter.to_owned());
            let mut libraries = ["lib", "lib64"]
                .map(|name| prefix.join(name))
                .into_iter()
                .filter(|path| path.is_dir())
                .peekable();
            if libraries.peek().is_none() {
                return Err(invalid("Python prefix has no library directory"));
            }
            for directory in libraries {
                if directory != directory.canonicalize()? {
                    return Err(invalid("Python library path must not be a symlink"));
                }
                executable_roots.push(directory);
            }
        }
        if ["/etc", "/dev", "/proc", "/sys"]
            .into_iter()
            .map(Path::new)
            .chain(executable_roots.iter().map(PathBuf::as_path))
            .any(|path| path.starts_with(workspace) || workspace.starts_with(path))
        {
            return Err(invalid("workspace overlaps reserved sandbox paths"));
        }
        inherited_fds(workspace)?;

        // SAFETY: these calls only read or unshare this single-threaded worker.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        if uid != 0 {
            checked(unsafe { libc::unshare(libc::CLONE_NEWUSER) })?;
            fs::write("/proc/self/setgroups", "deny")?;
            fs::write("/proc/self/uid_map", format!("{uid} {uid} 1"))?;
            fs::write("/proc/self/gid_map", format!("{gid} {gid} 1"))?;
            report.namespaces_applied.push("user".to_owned());
        }
        // Python (spawned later) is PID 1 of the child PID namespace; its
        // untrusted test subprocesses cannot address the host's processes.
        checked(unsafe {
            libc::unshare(
                libc::CLONE_NEWNS | libc::CLONE_NEWNET | libc::CLONE_NEWPID | libc::CLONE_NEWIPC,
            )
        })?;
        // SAFETY: recursive private propagation isolates all mount changes.
        checked(unsafe {
            libc::mount(
                ptr::null(),
                c"/".as_ptr(),
                ptr::null(),
                libc::MS_PRIVATE | libc::MS_REC,
                ptr::null(),
            )
        })?;

        let path = workspace.join(STAGING);
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        let mut staging = Staging {
            path,
            mounted: false,
        };
        let stage = cpath(&staging.path)?;
        // SAFETY: destination is our newly created private staging directory.
        checked(unsafe {
            libc::mount(
                c"tmpfs".as_ptr(),
                stage.as_ptr(),
                c"tmpfs".as_ptr(),
                ROOT_FLAGS,
                c"size=1m,mode=0755".as_ptr().cast(),
            )
        })?;
        staging.mounted = true;

        for path in executable_roots {
            bind(
                &staging.path,
                &path,
                libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV,
            )?;
        }
        let cache = Path::new("/etc/ld.so.cache");
        if cache.is_file() {
            bind(&staging.path, cache, libc::MS_RDONLY | ROOT_FLAGS)?;
        }
        bind(&staging.path, workspace, ROOT_FLAGS)?;
        let null_path = Path::new("/dev/null");
        let null = fs::symlink_metadata(null_path)?;
        if !null.file_type().is_char_device() || null.rdev() != libc::makedev(1, 3) {
            return Err(invalid("invalid /dev/null device"));
        }
        // Only this individually checked device lacks NODEV. Randomness comes
        // from getrandom; no host /dev or /proc is mounted.
        // A read-only mount protects the backing device inode's metadata.
        // Opening the character device for I/O must still work.
        bind(
            &staging.path,
            null_path,
            libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NOEXEC,
        )?;
        switch_root(&mut staging)?;
        env::set_current_dir(workspace)?;
        drop_capabilities()?;
        report.caps_dropped = true;
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(null_path)?;
        install_filter(false)?;
        report.seccomp_enforced = true;
        report.namespaces_applied.extend(
            ["mount", "network", "pivot_root_ro", "pid_children", "ipc"].map(str::to_owned),
        );
        report.landlock_degradation = Some(
            "ENOSYS: enforced audited CLONE_NEWNET+CLONE_NEWNS+pivot_root_ro equivalent".to_owned(),
        );
        Ok(())
    }

    pub(super) fn apply_worker_seccomp_and_caps(
        allow_network_ports: bool,
        single_threaded_userns: bool,
        report: &mut SandboxReport,
    ) -> io::Result<()> {
        let mut entered_userns = report.namespaces_applied.iter().any(|n| n == "user");
        if !entered_userns
            && single_threaded_userns
            && fs::read_dir("/proc/self/task").is_ok_and(|it| it.count() == 1)
        {
            // SAFETY: single-threaded process; read caller IDs before entering userns.
            let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
            if uid != 0 && unsafe { libc::unshare(libc::CLONE_NEWUSER) } == 0 {
                let _ = fs::write("/proc/self/setgroups", "deny");
                let _ = fs::write("/proc/self/uid_map", format!("{uid} {uid} 1"));
                let _ = fs::write("/proc/self/gid_map", format!("{gid} {gid} 1"));
                report.namespaces_applied.push("user".to_owned());
                entered_userns = true;
                if !allow_network_ports
                    && !report.namespaces_applied.iter().any(|n| n == "network")
                    && unsafe { libc::unshare(libc::CLONE_NEWNET) } == 0
                {
                    report.namespaces_applied.push("network".to_owned());
                }
            }
        }
        if entered_userns {
            drop_capabilities()?;
            report.caps_dropped = true;
        }
        install_filter(allow_network_ports)?;
        report.seccomp_enforced = true;
        Ok(())
    }
}

pub(super) fn apply_worker_seccomp_and_caps(
    allow_network_ports: bool,
    single_threaded_userns: bool,
    report: &mut SandboxReport,
) -> std::io::Result<()> {
    #[cfg(all(
        any(target_arch = "x86_64", target_arch = "aarch64"),
        target_endian = "little",
        target_pointer_width = "64"
    ))]
    {
        linux::apply_worker_seccomp_and_caps(
            allow_network_ports,
            single_threaded_userns,
            report,
        )
    }
    #[cfg(not(all(
        any(target_arch = "x86_64", target_arch = "aarch64"),
        target_endian = "little",
        target_pointer_width = "64"
    )))]
    {
        let _ = (allow_network_ports, single_threaded_userns, report);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "worker seccomp filter is not audited on this target",
        ))
    }
}

pub(super) fn restrict(
    workspace: &Path,
    interpreter: &Path,
    report: &mut SandboxReport,
) -> std::io::Result<()> {
    #[cfg(all(
        any(target_arch = "x86_64", target_arch = "aarch64"),
        target_endian = "little",
        target_pointer_width = "64"
    ))]
    {
        linux::apply(workspace, interpreter, report)
    }
    #[cfg(not(all(
        any(target_arch = "x86_64", target_arch = "aarch64"),
        target_endian = "little",
        target_pointer_width = "64"
    )))]
    {
        let _ = (workspace, interpreter, report);
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "ZIP namespace syscall filter is not audited on this target",
        ))
    }
}
