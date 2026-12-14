//! Linux experiment process. One driver, one ledger, no daemon or model configuration.
#![deny(unsafe_code)]

#[cfg(target_os = "linux")]
#[allow(dead_code)] // The daemon's environment-gated start() stays unused here.
#[path = "../src/bin/aiosd/bundle_dispatch.rs"]
mod bundle_dispatch;

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    use aios_scheduler::dispatch::{Resources, POLICIES};
    use std::io::ErrorKind::{InvalidInput, PermissionDenied};
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::os::unix::net::UnixStream;
    use std::{env, fs, path::Path, time::Duration};

    let args: Vec<_> = env::args().skip(1).collect();
    let [path, policy, limits, driver] = args.as_slice() else {
        return Err(InvalidInput.into());
    };
    let cap: Resources = serde_json::from_str(limits)?;
    let pid: i32 = driver.parse().map_err(|_| InvalidInput)?;
    let path = Path::new(path);
    if !path.is_absolute()
        || pid <= 0
        || !POLICIES.contains(&policy.as_str())
        || cap.contains(&0)
        || cap[0] > 2000
        || cap[1] > 768
        || cap[2] > 120
    {
        return Err(InvalidInput.into());
    }
    let dir = fs::symlink_metadata(path.parent().ok_or(InvalidInput)?)?;
    let node = fs::symlink_metadata(path)?;
    if !dir.is_dir()
        || dir.mode() & 0o777 != 0o700
        || !node.file_type().is_socket()
        || node.mode() & 0o777 != 0o600
        || node.uid() != dir.uid()
    {
        return Err(PermissionDenied.into());
    }
    let socket = UnixStream::connect(path)?;
    let peer = rustix::net::sockopt::socket_peercred(&socket)?;
    if peer.pid.as_raw_pid() != pid || peer.uid.as_raw() != dir.uid() {
        return Err(PermissionDenied.into());
    }
    socket.set_read_timeout(Some(Duration::from_secs(610)))?;
    socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    bundle_dispatch::serve(socket, policy.clone(), cap)
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}
