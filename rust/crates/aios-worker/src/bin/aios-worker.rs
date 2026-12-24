// Crate dependencies include rustls, tokio, tracing. See THIRD_PARTY_NOTICES.md.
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
use aios_worker::trusted_sandbox_policy;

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
  --sandbox-exec <workspace> <python> [args...]
        apply strict workspace/network kernel sandbox and exec python inside workspace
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
    if let Some(
        mode @ ("--consume-context"
        | "--consume-context-copy"
        | "--zygote"
        | "--cold-resident"
        | "--zygote-python"
        | "--cold-resident-python"),
    ) = first.as_deref()
    {
        return exec_v3(mode, arguments);
    }
    if first.as_deref() == Some("--sandbox-exec") {
        return run_sandbox_exec(arguments);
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
fn exec_v3(mode: &str, args: impl Iterator<Item = String>) -> Result<u8, String> {
    use std::os::unix::process::CommandExt;
    // Keep sandbox and cgroup launch state, authenticated PID, and stdio FDs.
    // Resolve only the companion installed beside this known executable.
    let worker = std::env::current_exe()
        .map_err(|error| error.to_string())?
        .with_file_name("aios-worker-v3");
    let error = std::process::Command::new(&worker)
        .arg(mode)
        .args(args)
        .exec();
    Err(format!(
        "cannot run worker companion {}: {error}",
        worker.display()
    ))
}

#[cfg(not(target_os = "linux"))]
fn exec_v3(_mode: &str, _args: impl Iterator<Item = String>) -> Result<u8, String> {
    Err("This worker mode requires Linux".to_owned())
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

#[cfg(unix)]
fn run_sandbox_exec(mut arguments: impl Iterator<Item = String>) -> Result<u8, String> {
    use std::os::unix::process::CommandExt;
    use std::path::Path;

    let workspace_arg = arguments
        .next()
        .ok_or_else(|| "--sandbox-exec requires <workspace> <python> [args...]".to_owned())?;
    let python_arg = arguments
        .next()
        .ok_or_else(|| "--sandbox-exec requires <workspace> <python> [args...]".to_owned())?;
    let raw_workspace = PathBuf::from(&workspace_arg);
    let raw_python = PathBuf::from(&python_arg);
    let workspace = raw_workspace
        .canonicalize()
        .map_err(|e| format!("invalid --sandbox-exec workspace '{}': {e}", raw_workspace.display()))?;
    let python = raw_python
        .canonicalize()
        .map_err(|e| format!("invalid --sandbox-exec python '{}': {e}", raw_python.display()))?;

    let mut policy = aios_proto::SandboxPolicy {
        no_new_privs: true,
        rlimits: aios_proto::RlimitPolicy {
            core_bytes: Some(0),
            nofile: Some(128),
            fsize_bytes: Some(64 * 1024 * 1024),
            cpu_secs: Some(30),
            address_space_bytes: None,
        },
        landlock: aios_proto::LandlockPolicy {
            enabled: true,
            strict: true,
            ..Default::default()
        },
        ..Default::default()
    };
    policy.landlock.read_write_paths.push(workspace.display().to_string());
    if Path::new("/dev/null").exists() {
        policy.landlock.read_write_paths.push("/dev/null".to_owned());
    }
    if Path::new("/dev/urandom").exists() {
        policy.landlock.read_only_paths.push("/dev/urandom".to_owned());
    }
    if Path::new("/etc/ld.so.cache").is_file() {
        policy.landlock.read_only_paths.push("/etc/ld.so.cache".to_owned());
    }
    for dir in ["/usr", "/lib", "/lib64"] {
        if Path::new(dir).is_dir() {
            policy.landlock.exec_paths.push(dir.to_owned());
        }
    }
    for py_path in [&python, &raw_python] {
        if let Some(prefix) = py_path.parent().and_then(Path::parent) {
            if prefix != Path::new("/") && prefix.is_dir() {
                let text = prefix.display().to_string();
                if !policy.landlock.exec_paths.contains(&text) {
                    policy.landlock.exec_paths.push(text.clone());
                }
                if !policy.landlock.read_only_paths.contains(&text) {
                    policy.landlock.read_only_paths.push(text);
                }
            }
        }
    }
    let report = aios_cgroup::apply_zip_sandbox(&policy, &workspace, &python)
        .map_err(|e| format!("sandbox-exec failed: {e}"))?;
    let _ = report;

    let extra_args: Vec<String> = arguments.collect();
    let mut cmd = std::process::Command::new(&python);
    cmd.args(&extra_args)
        .current_dir(&workspace)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("LANG", "C.UTF-8")
        .env("PYTHONDONTWRITEBYTECODE", "1");
    let mut py_paths = vec![workspace.display().to_string()];
    let src_dir = workspace.join("src");
    if src_dir.is_dir() {
        py_paths.insert(0, src_dir.display().to_string());
    }
    cmd.env("PYTHONPATH", py_paths.join(":"));
    let err = cmd.exec();
    Err(format!("exec {} failed: {err}", python.display()))
}

#[cfg(not(unix))]
fn run_sandbox_exec(_arguments: impl Iterator<Item = String>) -> Result<u8, String> {
    Err("--sandbox-exec requires unix".to_owned())
}

#[cfg(not(unix))]
fn run_listen(_path: PathBuf) -> Result<u8, String> {
    Err("--listen is only supported on unix; use --stdio on Windows".to_owned())
}
