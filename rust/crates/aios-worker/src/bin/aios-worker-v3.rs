// Crate dependencies include rustls, tokio, tracing. See THIRD_PARTY_NOTICES.md.
//! Linux worker companion for the opt-in V3 modes of aios-worker.
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::process::ExitCode;

#[cfg(target_os = "linux")]
const USAGE: &str = r#"usage: aios-worker <mode>

  --consume-context <socket-path> <pid> <uid> <gid>
        verify a sealed context supplied by the given Linux Unix peer
  --consume-context-copy <socket-path> <pid> <uid> <gid>
        verify a by-value context supplied by the given Linux Unix peer
  --zygote <delegated-root>
        start a Linux CoW resident worker controller over NDJSON
  --cold-resident <delegated-root> <cgroup> <socket-path>
        start a cold resident and verify its delegated Linux cgroup enrollment
  --zygote-python <delegated-root> <libpython> <python> <project-root>
        warm a bounded Python resident and clone into each delegated cgroup
  --cold-resident-python <delegated-root> <cgroup> <socket-path> <libpython> <python> <project-root>
        start the same bounded Python resident without CoW prewarming
"#;

#[cfg(target_os = "linux")]
fn main() -> ExitCode {
    match run(std::env::args().skip(1)) {
        Ok(code) => ExitCode::from(code),
        Err(message) => {
            eprintln!("aios-worker: {message}");
            ExitCode::from(2u8)
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> ExitCode {
    eprintln!("This worker companion requires Linux");
    ExitCode::from(2u8)
}

#[cfg(target_os = "linux")]
fn run(mut args: impl Iterator<Item = String>) -> Result<u8, String> {
    match args.next().as_deref() {
        Some(mode @ ("--consume-context" | "--consume-context-copy")) => {
            run_context_consumer(args, mode == "--consume-context-copy")
        }
        Some(
            mode @ ("--zygote" | "--cold-resident" | "--zygote-python" | "--cold-resident-python"),
        ) => run_zygote_mode(args, mode.starts_with("--cold"), mode.ends_with("-python")),
        _ => Err(USAGE.to_owned()),
    }
}

#[cfg(target_os = "linux")]
fn run_context_consumer(mut args: impl Iterator<Item = String>, copy: bool) -> Result<u8, String> {
    use aios_worker::context_consumer::{self, ContextPublisher};
    let path = args
        .next()
        .map(PathBuf::from)
        .ok_or_else(|| USAGE.to_owned())?;
    let mut number = |name: &str| {
        args.next()
            .and_then(|value| value.parse::<u32>().ok())
            .ok_or_else(|| format!("context consumer requires a valid sender {name}"))
    };
    let source = ContextPublisher {
        pid: number("PID")?,
        uid: number("UID")?,
        gid: number("GID")?,
    };
    if source.pid == 0 || args.next().is_some() {
        return Err(USAGE.to_owned());
    }
    context_consumer::run(
        &path,
        source,
        copy,
        std::io::stdin().lock(),
        std::io::stdout().lock(),
    )
    .map_err(|error| error.to_string())?;
    Ok(0)
}

#[cfg(target_os = "linux")]
fn run_zygote_mode(
    mut args: impl Iterator<Item = String>,
    cold: bool,
    python: bool,
) -> Result<u8, String> {
    use aios_worker::zygote::{self, PythonPaths};
    let mut path = || {
        args.next()
            .map(PathBuf::from)
            .ok_or_else(|| USAGE.to_owned())
    };
    let root = path()?;
    let target = if cold { Some((path()?, path()?)) } else { None };
    let python_paths = if python {
        Some((path()?, path()?, path()?))
    } else {
        None
    };
    if args.next().is_some() {
        return Err(USAGE.to_owned());
    }
    let paths = python_paths
        .as_ref()
        .map(|(library, executable, project)| PythonPaths {
            library,
            executable,
            project,
        });
    let policy = aios_worker::trusted_sandbox_policy()?;
    let result = if let Some((cgroup, socket)) = target {
        zygote::cold_resident(&root, &cgroup, &socket, &policy, paths)
    } else {
        zygote::serve(&root, policy, paths)
    };
    result.map_err(|error| error.to_string())?;
    Ok(0)
}
