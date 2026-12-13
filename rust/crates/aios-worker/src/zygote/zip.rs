//! A ZIP supervisor runs on the host side of CLONE_NEWPID. Only its next
//! child becomes PID 1 and may open the archive or execute public tests.

use super::python::Interpreter;
use super::{invalid, wait_reaped};
use crate::oneshot::{apply_zip_policy, run_with_verifier, OneShotConfig};
use crate::tools;
use aios_proto::SandboxPolicy;
use nix::fcntl::OFlag;
use nix::sys::prctl::set_pdeathsig;
use nix::sys::signal::Signal;
use nix::unistd::{dup2, fork, getpid, getppid, pipe2, ForkResult, Pid};
use serde_json::{json, Value};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::path::Path;

pub(super) fn run(
    python: &Interpreter,
    parent: Pid,
    cwd: &Path,
    ticket: &Path,
    result: &Path,
    policy: SandboxPolicy,
) -> i32 {
    let mut config = OneShotConfig::new(ticket, result);
    config.workspace = Some(cwd.to_owned());
    config.zip_sandbox_policy = Some(policy);
    run_with_verifier(&config, |config| {
        let policy = config
            .zip_sandbox_policy
            .as_ref()
            .ok_or_else(|| tools::invalid("missing ZIP sandbox policy"))?;
        // Retire the SCM_RIGHTS gate before the sandbox audits inherited FDs.
        // No attempt descriptor except the workspace log may stay open.
        redirect_stdio(false).map_err(|error| tools::invalid(error.to_string()))?;
        let (_, sandbox) = apply_zip_policy(policy, &python.executable)?;
        if !sandbox.no_new_privs_applied
            || !sandbox.rlimits_applied
            || !["mount", "network", "pivot_root_ro", "pid_children", "ipc"]
                .into_iter()
                .all(|name| sandbox.namespaces_applied.iter().any(|ns| ns == name))
        {
            return Err(tools::invalid("ZIP namespace isolation is incomplete"));
        }
        let identity = verify(python, parent)
            .map_err(|error| tools::invalid(format!("delivery verification failed: {error}")))?;
        let mut verified = json!({
            "zip_unpacked_test_passed": true,
            "sandbox": sandbox,
            "executor": identity,
            "memory_scope": "post_fork",
        });
        // verify() requires PID 1 to have restored GC and completed the real
        // verifier successfully. No extra control FD enters the sandbox.
        if let Some(mode) = python.template_cow {
            verified["template_cow"] = json!(mode);
        }
        Ok(verified)
    })
}

fn redirect_stdio(all: bool) -> io::Result<()> {
    let null = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    dup2(null.as_raw_fd(), libc::STDIN_FILENO)?;
    if all {
        dup2(null.as_raw_fd(), libc::STDOUT_FILENO)?;
        dup2(null.as_raw_fd(), libc::STDERR_FILENO)?;
    }
    Ok(())
}

fn verify(python: &Interpreter, parent: Pid) -> io::Result<Value> {
    set_pdeathsig(Signal::SIGKILL)?;
    if getppid() != parent {
        return Err(invalid("ZIP controller exited during sandbox setup"));
    }
    // A fresh pipe is local to this attempt and is closed before public code.
    let (reader, writer) = pipe2(OFlag::O_CLOEXEC)?;
    python.before_fork();
    // SAFETY: the dedicated interpreter has one thread, as verified by the
    // namespace sandbox. Pair each fork outcome with the CPython fork hook.
    let outcome = unsafe { fork() };
    if matches!(outcome, Ok(ForkResult::Child)) {
        python.after_fork_child();
        drop(reader);
        let _ = child(python, writer.into());
        // SAFETY: the verifier normally calls os._exit itself. A bootstrap
        // failure or unexpected return must not run supervisor destructors.
        unsafe { libc::_exit(1) };
    }
    python.after_fork_parent();
    let ForkResult::Parent { child } = outcome? else {
        return Err(invalid("unexpected ZIP fork result"));
    };
    drop(writer);
    let identity = serde_json::from_reader::<_, Value>(File::from(reader).take(128));
    let status = wait_reaped(child)?;
    let identity = identity?;
    if status != 0 || identity != json!({"pid": 1, "ppid": 0}) {
        return Err(invalid(
            "ZIP verifier failed or was outside the PID namespace",
        ));
    }
    Ok(identity)
}

fn child(python: &Interpreter, writer: File) -> io::Result<()> {
    set_pdeathsig(Signal::SIGKILL)?;
    redirect_stdio(true)?;
    let (pid, ppid) = (getpid().as_raw(), getppid().as_raw());
    if (pid, ppid) != (1, 0) {
        return Err(invalid("ZIP verifier must be PID 1"));
    }
    serde_json::to_writer(writer, &json!({"pid": pid, "ppid": ppid}))?;
    python.verify_zip()
}
