//! Optional CPython executable comparator. Only the dedicated zygote or cold
//! worker process loads Python. The native worker has no libpython dependency.

use serde::Serialize;
use std::ffi::{CStr, CString};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};

use super::{invalid, OneShotProfile};

const WARM: &str = include_str!("python_resident.py");
pub(super) const TEMPLATE_COW_ENV: &str = "AIOS_NN_TEMPLATE_COW";

pub(super) fn template_cow_mode() -> io::Result<Option<&'static str>> {
    match std::env::var(TEMPLATE_COW_ENV).as_deref() {
        Ok("freeze") => Ok(Some("freeze")),
        Ok("prepare") => Ok(Some("prepare")),
        Ok("both") => Ok(Some("both")),
        Err(std::env::VarError::NotPresent) => Ok(None),
        _ => Err(invalid(
            "Expected AIOS_NN_TEMPLATE_COW=freeze, prepare or both",
        )),
    }
}

// Run before any role imports. The template never handles a ticket in Python.
const TEMPLATE_START: &str = r#"
import gc as _aios_gc
import os
_AIOS_TEMPLATE_COW = os.environ.pop("AIOS_NN_TEMPLATE_COW")
_AIOS_TEMPLATE_ROLE = os.environ["AIOS_ONESHOT_ROLE"]
_AIOS_FREEZE = _AIOS_TEMPLATE_COW in ("freeze", "both")
if _AIOS_FREEZE:
    _aios_gc.disable()

def _aios_activate_child():
    if _AIOS_FREEZE:
        _aios_gc.enable()
    if not _aios_gc.isenabled():
        raise RuntimeError("worker GC is disabled")
"#;

// Freeze once, after the role bootstrap frame has returned. Counting the
// permanent generation walks its entire list, so never repeat it per attempt.
const TEMPLATE_READY: &str = r#"
_aios_frozen = 0
if _AIOS_FREEZE:
    if _aios_gc.isenabled():
        raise RuntimeError("template enabled GC during preload")
    _aios_gc.freeze()
    _aios_frozen = _aios_gc.get_freeze_count()
    if _aios_frozen <= 0:
        raise RuntimeError("template failed to freeze tracked objects")
print(f"AIOS_TEMPLATE_COW role={_AIOS_TEMPLATE_ROLE} mode={_AIOS_TEMPLATE_COW} frozen={_aios_frozen}",
      file=sys.stderr, flush=True)
"#;

type ForkHook = unsafe extern "C" fn();
type Run = unsafe extern "C" fn(*const libc::c_char, *mut libc::c_void) -> libc::c_int;

pub(super) struct Interpreter {
    pub(super) role: Option<OneShotProfile>,
    pub(super) template_cow: Option<&'static str>,
    pub(super) executable: PathBuf,
    // CPython borrows the program name on versions that keep the pointer.
    _program: Vec<libc::wchar_t>,
    before_fork: ForkHook,
    after_parent: ForkHook,
    after_child: ForkHook,
    run: Run,
}

#[derive(Clone, Copy)]
pub struct PythonPaths<'a> {
    pub library: &'a Path,
    pub executable: &'a Path,
    pub project: &'a Path,
}

impl Interpreter {
    pub(super) fn load(paths: PythonPaths<'_>) -> io::Result<Self> {
        let role = match std::env::var("AIOS_ONESHOT_ROLE").as_deref() {
            Ok("zip") => Some(OneShotProfile::Zip),
            Ok("judge") => Some(OneShotProfile::Judge),
            Err(std::env::VarError::NotPresent) => None,
            _ => return Err(invalid("Invalid one-shot zygote role")),
        };
        let template_cow = if role.is_some() {
            template_cow_mode()?
        } else {
            None
        };
        let library = paths.library.canonicalize()?;
        let project = paths.project.canonicalize()?;
        // Preserve a venv's program path instead of following the interpreter
        // symlink out of the environment.
        let executable = std::path::absolute(paths.executable)?;
        if !executable.is_file()
            || !library.is_file()
            || !project.join("aios/tool/worker.py").is_file()
        {
            return Err(invalid(
                "Invalid trusted Python interpreter or project path",
            ));
        }
        let executable = executable
            .to_str()
            .ok_or_else(|| invalid("Invalid Python executable path"))?;
        let project = project
            .to_str()
            .ok_or_else(|| invalid("Invalid Python project path"))?;
        let library = CString::new(library.as_os_str().as_bytes()).map_err(io::Error::other)?;
        let program: Vec<libc::wchar_t> = executable
            .chars()
            .map(|character| character as libc::wchar_t)
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: operator-selected, canonical library; flags kept global so
        // CPython's trusted stdlib extension modules can resolve its symbols.
        let handle = unsafe { libc::dlopen(library.as_ptr(), libc::RTLD_NOW | libc::RTLD_GLOBAL) };
        if handle.is_null() {
            // SAFETY: dlerror returns a thread-local, NUL-terminated error or NULL.
            let message = unsafe {
                let ptr = libc::dlerror();
                if ptr.is_null() {
                    "libpython could not be opened".into()
                } else {
                    CStr::from_ptr(ptr).to_string_lossy().into_owned()
                }
            };
            return Err(io::Error::other(message));
        }
        // The only owner is the dedicated process. Keep libpython mapped for
        // the process lifetime so inherited executable pages and C API pointers
        // stay alive. Resolve the documented signatures before initialization.
        // SAFETY: symbol types correspond to the CPython C API. This process
        // has no initialized Python and no other thread that can load it.
        let interpreter = unsafe {
            let isolate = symbol(handle, c"Py_IsolatedFlag")?.cast::<libc::c_int>();
            let no_site = symbol(handle, c"Py_NoSiteFlag")?.cast::<libc::c_int>();
            let no_pyc = symbol(handle, c"Py_DontWriteBytecodeFlag")?.cast::<libc::c_int>();
            let set_name: unsafe extern "C" fn(*const libc::wchar_t) =
                std::mem::transmute(symbol(handle, c"Py_SetProgramName")?);
            let initialize: unsafe extern "C" fn(libc::c_int) =
                std::mem::transmute(symbol(handle, c"Py_InitializeEx")?);
            let is_initialized: unsafe extern "C" fn() -> libc::c_int =
                std::mem::transmute(symbol(handle, c"Py_IsInitialized")?);
            let result = Self {
                role,
                template_cow,
                executable: PathBuf::from(executable),
                _program: program,
                before_fork: std::mem::transmute::<*mut libc::c_void, ForkHook>(symbol(
                    handle,
                    c"PyOS_BeforeFork",
                )?),
                after_parent: std::mem::transmute::<*mut libc::c_void, ForkHook>(symbol(
                    handle,
                    c"PyOS_AfterFork_Parent",
                )?),
                after_child: std::mem::transmute::<*mut libc::c_void, ForkHook>(symbol(
                    handle,
                    c"PyOS_AfterFork_Child",
                )?),
                run: std::mem::transmute::<*mut libc::c_void, Run>(symbol(
                    handle,
                    c"PyRun_SimpleStringFlags",
                )?),
            };
            if is_initialized() != 0 {
                return Err(io::Error::other(
                    "Python zygote library was already initialized",
                ));
            }
            if role.is_some() {
                // Keep dedicated one-shot interpreters in the same UTF-8 mode
                // as the cold "-X utf8" runners before importing any modules.
                symbol(handle, c"Py_UTF8Mode")?
                    .cast::<libc::c_int>()
                    .write(1);
            }
            isolate.write(1);
            no_site.write(1);
            no_pyc.write(1);
            set_name(result._program.as_ptr());
            initialize(0);
            result
        };
        let bootstrap = match role {
            // The ZIP verifier never imports the project. Only the post-sandbox
            // grandchild can access an archive or execute its tests.
            Some(OneShotProfile::Zip) => format!(
                "_AIOS_ZIP_SOURCE = {}\n_AIOS_ZIP_NAME = {}\n{}",
                python_literal(crate::project_zip::PYTHON_VERIFY)?,
                python_literal(crate::project_zip::ARCHIVE_NAME)?,
                include_str!("python_zip.py")
            ),
            Some(OneShotProfile::Judge) => format!(
                "import sys\nsys.path.insert(0, {})\n_AIOS_JUDGE_SOURCE = {}\n{}",
                python_literal(project)?,
                python_literal(crate::executor::PYTHON_RUNNER_SOURCE)?,
                include_str!("python_judge.py")
            ),
            None => format!(
                "import sys\nsys.path.insert(0, {})\n{WARM}",
                python_literal(project)?
            ),
        };
        if template_cow.is_some() {
            interpreter.eval(TEMPLATE_START)?;
        }
        interpreter.eval(&bootstrap)?;
        if template_cow.is_some() {
            interpreter.eval(TEMPLATE_READY)?;
        }
        Ok(interpreter)
    }

    pub(super) fn before_fork(&self) {
        // SAFETY: the template remains on its initializing Python thread.
        unsafe { (self.before_fork)() }
    }

    pub(super) fn after_fork_parent(&self) {
        // SAFETY: paired with before_fork in the parent, also on syscall error.
        unsafe { (self.after_parent)() }
    }

    pub(super) fn after_fork_child(&self) {
        // SAFETY: this is the sole inherited initializing thread in the child.
        unsafe { (self.after_child)() }
    }

    pub(super) fn serve(
        &self,
        path: &Path,
        sandbox: &impl Serialize,
        ready: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        // Bind in Rust to attest actual readiness to the control peer.
        let listener = UnixListener::bind(path)?;
        let result = (|| {
            ready()?;
            let (stream, _) = listener.accept()?;
            drop(listener);
            let report_json = serde_json::to_string(sandbox)?;
            self.eval(&format!(
                "aios_resident_serve({}, {})",
                stream.as_raw_fd(),
                python_literal(&report_json)?
            ))
        })();
        let _ = std::fs::remove_file(path);
        result
    }

    pub(super) fn verify_zip(&self) -> io::Result<()> {
        self.eval("_aios_verify_zip()")
    }

    pub(super) fn serve_oneshot(
        &self,
        ticket: &Path,
        result: &Path,
        profile: &str,
        probe: Option<super::OneShotProbe>,
        sandbox: &impl Serialize,
    ) -> io::Result<()> {
        let ticket = ticket
            .to_str()
            .ok_or_else(|| invalid("Invalid one-shot ticket path"))?;
        let result = result
            .to_str()
            .ok_or_else(|| invalid("Invalid one-shot result path"))?;
        let probe = match probe {
            Some(probe) => python_literal(match probe {
                super::OneShotProbe::Ping => "ping",
                super::OneShotProbe::Fail => "fail",
                super::OneShotProbe::Hang => "hang",
                super::OneShotProbe::HangBeforeReady => "hang_before_ready",
            })?,
            None => "None".to_owned(),
        };
        let sandbox = serde_json::to_string(sandbox)?;
        self.eval(&format!(
            "aios_resident_oneshot({}, {}, {}, {}, {})",
            python_literal(ticket)?,
            python_literal(result)?,
            python_literal(profile)?,
            probe,
            python_literal(&sandbox)?
        ))
    }

    fn eval(&self, program: &str) -> io::Result<()> {
        let program = CString::new(program).map_err(io::Error::other)?;
        // SAFETY: program is live and NUL-terminated, and this is Python's
        // initializing thread. The optional compiler flags pointer is NULL.
        let result = unsafe { (self.run)(program.as_ptr(), std::ptr::null_mut()) };
        if result != 0 {
            return Err(io::Error::other(
                "Python resident bootstrap or session failed",
            ));
        }
        Ok(())
    }
}

fn python_literal(value: &str) -> io::Result<String> {
    serde_json::to_string(value).map_err(Into::into)
}

unsafe fn symbol(handle: *mut libc::c_void, name: &CStr) -> io::Result<*mut libc::c_void> {
    // SAFETY: the caller owns a live dlopen handle, and the symbol name is terminated.
    let pointer = unsafe { libc::dlsym(handle, name.as_ptr()) };
    if pointer.is_null() {
        return Err(io::Error::other(format!(
            "Missing Python C API symbol {name:?}"
        )));
    }
    Ok(pointer)
}
