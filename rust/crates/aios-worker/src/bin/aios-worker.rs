//! `aios-worker` command line entry point. OWNER: worker-tools
//!
//! Modes:
//! * `--once --ticket <path> --result <path> [--workspace <dir>]`
//!   one-shot Go-gate execution used by the native executor;
//! * `--stdio` resident worker over stdin/stdout NDJSON (Windows transport);
//! * `--listen <path>` resident worker as an AF_UNIX server (Linux transport);
//! * `--consume-context[-copy]` verify a peer-authenticated context (Linux);
//! * `--version` print the binary version.
//!
//! The parser is hand written on purpose: the binary must stay tiny and the
//! one-shot path must not pull in a CLI framework. In `--stdio` mode nothing
//! except protocol frames may ever reach stdout; all diagnostics go to stderr.

use std::path::PathBuf;
use std::process::ExitCode;

use aios_worker::oneshot::{self, OneShotConfig};

const USAGE: &str = "\
usage: aios-worker <mode>

modes:
  --once --ticket <path> --result <path> [--workspace <dir>]
        run one Go-gated isolated operation (native executor transport)
  --stdio
        resident worker over stdin/stdout NDJSON frames
  --listen <socket-path>
        resident worker as an AF_UNIX server (unix only)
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
  --version
        print the binary version";

fn main() -> ExitCode {
    match run(std::env::args().skip(1)) {
        Ok(code) => ExitCode::from(code),
        Err(message) => {
            eprintln!("aios-worker: {message}");
            ExitCode::from(2u8)
        }
    }
}

fn run(mut arguments: impl Iterator<Item = String>) -> Result<u8, String> {
    let first = arguments.next();
    if let Some(mode @ ("--consume-context" | "--consume-context-copy")) = first.as_deref() {
        return run_context_consumer(arguments, mode == "--consume-context-copy");
    }
    if let Some(
        mode @ ("--zygote" | "--cold-resident" | "--zygote-python" | "--cold-resident-python"),
    ) = first.as_deref()
    {
        return run_zygote_mode(
            arguments,
            mode.starts_with("--cold"),
            mode.ends_with("-python"),
        );
    }
    let mut arguments = first.into_iter().chain(arguments);
    let mut once = false;
    let mut stdio = false;
    let mut listen: Option<PathBuf> = None;
    let mut ticket: Option<PathBuf> = None;
    let mut result: Option<PathBuf> = None;
    let mut workspace: Option<PathBuf> = None;
    let mut version = false;
    let mut seen_mode = false;

    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--once" => {
                once = true;
                seen_mode = true;
            }
            "--stdio" => {
                stdio = true;
                seen_mode = true;
            }
            "--listen" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--listen requires a socket path".to_owned())?;
                listen = Some(PathBuf::from(value));
                seen_mode = true;
            }
            "--ticket" => {
                ticket = Some(PathBuf::from(
                    arguments
                        .next()
                        .ok_or_else(|| "--ticket requires a path".to_owned())?,
                ));
            }
            "--result" => {
                result = Some(PathBuf::from(
                    arguments
                        .next()
                        .ok_or_else(|| "--result requires a path".to_owned())?,
                ));
            }
            "--workspace" => {
                workspace =
                    Some(PathBuf::from(arguments.next().ok_or_else(|| {
                        "--workspace requires a directory".to_owned()
                    })?));
            }
            "--version" | "-V" => version = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(0);
            }
            other => return Err(format!("unrecognised argument {other:?}\n{USAGE}")),
        }
    }

    if version {
        println!("aios-worker {}", env!("CARGO_PKG_VERSION"));
        return Ok(0);
    }

    let modes = usize::from(once) + usize::from(stdio) + usize::from(listen.is_some());
    if modes == 0 {
        return Err(format!("no mode selected\n{USAGE}"));
    }
    if modes > 1 {
        return Err(format!("exactly one mode may be selected\n{USAGE}"));
    }

    if !seen_mode {
        return Err(format!("no mode selected\n{USAGE}"));
    }

    if once {
        return run_once(ticket, result, workspace);
    }
    if stdio {
        return run_stdio();
    }
    let path = listen.ok_or_else(|| "--listen requires a socket path".to_owned())?;
    run_listen(path)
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

#[cfg(not(target_os = "linux"))]
fn run_context_consumer(_args: impl Iterator<Item = String>, _copy: bool) -> Result<u8, String> {
    Err("Context consumer requires Linux".to_owned())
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
    let policy = trusted_sandbox_policy()?;
    let result = if let Some((cgroup, socket)) = target {
        zygote::cold_resident(&root, &cgroup, &socket, &policy, paths)
    } else {
        zygote::serve(&root, policy, paths)
    };
    result.map_err(|error| error.to_string())?;
    Ok(0)
}

#[cfg(not(target_os = "linux"))]
fn run_zygote_mode(
    _args: impl Iterator<Item = String>,
    _cold: bool,
    _python: bool,
) -> Result<u8, String> {
    Err("Zygote mode requires Linux".to_owned())
}

fn run_once(
    ticket: Option<PathBuf>,
    result: Option<PathBuf>,
    workspace: Option<PathBuf>,
) -> Result<u8, String> {
    let ticket = ticket.ok_or_else(|| "--once requires --ticket <path>".to_owned())?;
    let result = result.ok_or_else(|| "--once requires --result <path>".to_owned())?;
    let mut config = OneShotConfig::new(ticket, result);
    config.workspace = workspace;
    let policy = trusted_sandbox_policy()?;
    if std::env::var_os(aios_worker::ZIP_ALLOW_LANDLOCK_ENOSYS_ENV).as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        config.zip_sandbox_policy = Some(policy);
    } else {
        config.sandbox = Some(aios_cgroup::apply_sandbox(&policy).map_err(|e| e.to_string())?);
    }
    let code = oneshot::run(&config);
    u8::try_from(code).map_err(|_| format!("invalid one-shot exit code {code}"))
}

fn run_stdio() -> Result<u8, String> {
    let sandbox = sandbox()?;
    aios_worker::daemon::serve_stdio_with_sandbox(Some(&sandbox))
        .map_err(|error| format!("resident stdio failure: {error}"))?;
    Ok(0)
}

#[cfg(unix)]
fn run_listen(path: PathBuf) -> Result<u8, String> {
    let sandbox = sandbox()?;
    aios_worker::daemon::serve_unix_with_sandbox(&path, Some(&sandbox))
        .map_err(|error| format!("resident listener failure: {error}"))?;
    Ok(0)
}

fn sandbox() -> Result<aios_proto::SandboxReport, String> {
    aios_cgroup::apply_sandbox(&trusted_sandbox_policy()?).map_err(|error| error.to_string())
}

fn trusted_sandbox_policy() -> Result<aios_proto::SandboxPolicy, String> {
    match std::env::var(aios_worker::SANDBOX_POLICY_ENV) {
        Ok(raw) => serde_json::from_str(&raw)
            .map_err(|error| format!("invalid trusted sandbox policy: {error}")),
        Err(std::env::VarError::NotPresent) => Ok(aios_proto::SandboxPolicy::default()),
        Err(error) => Err(format!("invalid sandbox environment: {error}")),
    }
}

#[cfg(not(unix))]
fn run_listen(_path: PathBuf) -> Result<u8, String> {
    Err("--listen is only supported on unix; use --stdio on Windows".to_owned())
}
