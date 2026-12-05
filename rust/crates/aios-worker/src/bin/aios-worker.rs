//! `aios-worker` command line entry point. OWNER: worker-tools
//!
//! Modes:
//! * `--once --ticket <path> --result <path> [--workspace <dir>]`
//!   one-shot Go-gate execution used by the native executor;
//! * `--stdio` resident worker over stdin/stdout NDJSON (Windows transport);
//! * `--listen <path>` resident worker as an AF_UNIX server (Linux transport);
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
