//! Context-only process for applications which never run tools or zygotes.
//! Both transports use exactly the normal worker's credential, digest,
//! sealing, receipt and release protocol. The default worker is unchanged.
#![deny(unsafe_code)]
// Crate dependencies include rustls, tokio, tracing. See THIRD_PARTY_NOTICES.md.
use std::io;

#[cfg(target_os = "linux")]
fn main() -> io::Result<()> {
    use aios_worker::context_consumer::{self, ContextPublisher};
    use std::path::Path;

    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "bad reader arguments");
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [mode, path, pid, uid, gid] = args.as_slice() else {
        return Err(invalid());
    };
    let copy = match mode.as_str() {
        "--consume-context" => false,
        "--consume-context-copy" => true,
        _ => return Err(invalid()),
    };
    let source = ContextPublisher {
        pid: pid.parse().map_err(|_| invalid())?,
        uid: uid.parse().map_err(|_| invalid())?,
        gid: gid.parse().map_err(|_| invalid())?,
    };
    if source.pid == 0 {
        return Err(invalid());
    }
    context_consumer::run(
        Path::new(path),
        source,
        copy,
        io::stdin().lock(),
        io::stdout().lock(),
    )
}

#[cfg(not(target_os = "linux"))]
fn main() -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "requires Linux"))
}
