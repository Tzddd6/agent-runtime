"""独立进程、启动许可、进程组清理。cgroup 严格模式需要 Linux 委派子树。

With ``AIOS_BACKEND=rust`` the launch/cleanup engine is the native
``aios_worker::executor::NativeExecutor``: it performs strict Linux cgroup v2
delegation checks (fail-closed), atomically groups the child (``clone3``
``CLONE_INTO_CGROUP`` with a verified ``cgroup.procs`` + Go-gate fallback),
waits for reclamation with cgroup events instead of 20 ms polling and captures
the real counters before removing the attempt group.  Windows uses a Win32 Job
Object with kill-on-close.  Every Python-visible attribute of this class is
preserved so the reference backend, tests and monkeypatch seams keep working.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time
from hashlib import sha256
from pathlib import Path

from aios.backend import selected_backend
from aios.os_kernel import native


class _NativeProcessShim:
    """``subprocess.Popen``-compatible view of the native attempt root process."""

    def __init__(self, handle):
        self._handle = handle

    @property
    def pid(self):
        return self._handle.pid

    @property
    def returncode(self):
        return self._handle.poll()

    def poll(self):
        return self._handle.poll()

    def wait(self, timeout=None):
        try:
            return self._handle.wait(timeout)
        except subprocess.TimeoutExpired:
            raise
        except Exception as exc:  # native wait only reports its own timeout
            raise subprocess.TimeoutExpired('aios-worker', timeout) from exc

    def kill(self):
        self._handle.kill()


class _NativeExpiry:
    """``threading.Event``-compatible view of the native deadline flag."""

    def __init__(self, handle):
        self._handle = handle

    def is_set(self):
        return bool(self._handle.expired)

    def set(self):
        self._handle.kill()


class Executor:
    def __init__(self, cgroup_root=None):
        self.backend = 'spawn'
        self.preloader = None
        self._session_leased = False
        self.stats={'backend':self.backend,'launches':0,'preloader_startup_seconds':0,'launch_seconds':0}
        self.root = Path(cgroup_root).resolve() if cgroup_root else None
        self.agent_roots={}
        self._native = None
        if native.native_enabled():
            extension = native.extension()
            if extension is not None and hasattr(extension, 'NativeExecutor'):
                # Strict delegation validation happens here: an explicit
                # cgroup_root on a non-Linux host (or a root that is not a
                # properly delegated /sys/fs/cgroup subtree) raises instead of
                # silently downgrading to process-only isolation.
                self._native = extension.NativeExecutor(
                    str(self.root) if self.root else None,
                    native.python_executable(),
                    native.project_root(),
                    native.require_worker_binary(),
                    native.backend_name(),
                    native.env_path(),
                )
                self.backend = 'rust'
                self.stats['backend'] = 'rust'
                return
        if self.root:
            if sys.platform != 'linux' or not str(self.root).startswith('/sys/fs/cgroup/'):
                raise RuntimeError('严格模式需要 /sys/fs/cgroup 下的 Linux 委派子树')
            controls = (self.root / 'cgroup.subtree_control').read_text().split()
            if not {'cpu', 'memory', 'pids'} <= set(controls):
                raise RuntimeError('委派子树尚未向子级启用 cpu/memory/pids 控制器')

    # ------------------------------------------------------------------ native
    def _launch_native(self, payload, directory, limits):
        started = time.monotonic()
        handle = self._native.launch(payload, str(directory), limits)
        self.stats['launches'] += 1
        self.stats['launch_seconds'] += time.monotonic() - started
        group_label = handle.group_label or None
        return {
            'proc': _NativeProcessShim(handle),
            'output': None,
            'group': group_label,
            'directory': directory,
            'payload_path': None,
            'started': started,
            'expired': _NativeExpiry(handle),
            '_cleanup_lock': threading.RLock(),
            '_native_handle': handle,
            '_native': self._native,
            '_enforcement': handle.enforcement,
            '_group_label': group_label,
            '_usage': {},
        }

    def _cleanup_native(self, handle):
        with handle['_cleanup_lock']:
            if '_cleanup_result' in handle:
                return handle['_cleanup_result']
            try:
                code, output, usage = handle['_native'].cleanup(handle['_native_handle'])
            except Exception as exc:
                message = str(exc)
                if 'CLEANUP_FAILED' not in message:
                    message = 'CLEANUP_FAILED: ' + message
                raise RuntimeError(message) from None
            handle['_usage'] = dict(usage or {})
            result = (int(code), output or '', dict(usage or {}))
            handle['_cleanup_result'] = result
            return result

    # ------------------------------------------------------------------ public
    def ensure_agent(self, agent, quota):
        if self._native is not None:
            group = self._native.ensure_agent(agent, quota.cpu_milli, quota.memory_bytes, quota.pids)
        else:
            group = self.root / ('agent_' + sha256(agent.encode()).hexdigest()[:24])
            group.mkdir(exist_ok=True)
            for name, value in {'cpu.max': f'{quota.cpu_milli * 100} 100000',
                                'memory.max': quota.memory_bytes, 'memory.swap.max': 0,
                                'pids.max': quota.pids}.items():
                (group / name).write_text(str(value))
            (group / 'cgroup.subtree_control').write_text('+cpu +memory +pids')
        self.agent_roots[agent] = group

    def launch(self, payload, directory, limits):
        if self._native is not None:
            return self._launch_native(payload, directory, limits)
        started = time.monotonic()
        directory.mkdir(parents=True)
        payload_path = directory / '.payload.json'
        parent=self.agent_roots.get(payload.get('agent',payload['id']),self.root)
        group = parent / f'{directory.parent.name}-{directory.name}' if parent else None
        proc = handle = None
        output = (directory / 'worker.log').open('w+', encoding='utf-8')
        try:
            if group:
                group.mkdir()
                for name, value in {'memory.max': limits['memory_bytes'], 'memory.swap.max': 0,
                                    'pids.max': limits['pids'],
                                    'cpu.max': f"{limits['cpu_milli'] * 100} 100000"}.items():
                    (group / name).write_text(str(value))
                if not (group / 'cgroup.kill').exists():
                    raise RuntimeError('严格模式要求 cgroup.kill')
            # A private bounded file replaces the large blocking stdin payload.
            total = 0
            descriptor = os.open(str(payload_path),os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            with os.fdopen(descriptor,'wb') as target:
                for chunk in json.JSONEncoder(ensure_ascii=False).iterencode(
                        {**payload,'_workspace':str(directory)}):
                    raw=chunk.encode('utf-8')
                    total+=len(raw)
                    if total>16*1024**2:raise ValueError('Worker payload 超过 16 MiB')
                    target.write(raw)
            # Workers get an allowlist, not the coordinator's ambient secrets,
            # proxy settings, SSH agents or provider credentials.
            environment={'PATH':os.defpath,'LANG':'C.UTF-8','PYTHONDONTWRITEBYTECODE':'1',
                         'AIOS_BACKEND':selected_backend}
            if os.name=='nt' and os.environ.get('SystemRoot'):
                # Windows Winsock's name resolution needs SystemRoot even for
                # loopback RPC. Keep the allowlist; never inherit API/SSH keys.
                environment['SystemRoot']=os.environ['SystemRoot']
            proc = subprocess.Popen([sys.executable, '-X', 'utf8', '-m', 'aios.tool.worker',
                                     str(directory / 'result.json'),str(payload_path)],
                                    stdin=subprocess.PIPE, stdout=output, stderr=subprocess.STDOUT,
                                    text=True, encoding='utf-8', env=environment,cwd=Path(__file__).resolve().parents[2],
                                    start_new_session=(os.name == 'posix'))
            self.stats['launches']+=1;self.stats['launch_seconds']+=time.monotonic()-started
            handle={'proc':proc,'output':output,'group':group,'directory':directory,
                    'payload_path':payload_path,'started':started,'expired':threading.Event(),
                    '_cleanup_lock':threading.RLock()}
            if group:
                (group / 'cgroup.procs').write_text(str(proc.pid))
                if str(proc.pid) not in (group / 'cgroup.procs').read_text().split():
                    raise RuntimeError('Worker cgroup 归组核验失败')
            def expire():
                with handle['_cleanup_lock']:
                    if not handle.get('_reclaimed') and proc.poll() is None:
                        handle['expired'].set()
                        self._signal(handle)
            timer=threading.Timer(max(0,started+payload.get('timeout',10)-time.monotonic()),expire)
            timer.daemon=True
            handle['_timer']=timer
            timer.start()
            try:proc.stdin.write('G')
            except BrokenPipeError:
                if not handle['expired'].is_set():raise
            finally:
                try:proc.stdin.close()
                except BrokenPipeError:
                    if not handle['expired'].is_set():raise
            return handle
        except BaseException:
            if handle is not None:self.cleanup(handle)
            else:
                if proc:
                    proc.kill();proc.wait(timeout=5)
                output.close()
                if group and group.exists():group.rmdir()
                payload_path.unlink(missing_ok=True)
            raise

    def close(self):
        if self._native is not None:
            self._native.close()
            self.agent_roots.clear()
            return
        for group in self.agent_roots.values():
            group.rmdir()
        self.agent_roots.clear()
        if self._session_leased:
            self.worker_session.release();self._session_leased=False
        if self.preloader is not None:self.preloader.close();self.preloader=None

    def _signal(self, handle):
        if handle.get('_native') is not None:
            handle['_native'].signal(handle['_native_handle'])
            return []
        proc,group=handle['proc'],handle['group']
        errors=[]
        if group and group.exists():
            try:(group/'cgroup.kill').write_text('1')
            except OSError as exc:errors.append(str(exc))
        elif os.name=='posix':
            try:os.killpg(proc.pid,signal.SIGKILL)
            except ProcessLookupError:pass
            except OSError as exc:errors.append(str(exc))
        elif proc.poll() is None:
            try:
                subprocess.run(['taskkill','/PID',str(proc.pid),'/T','/F'],
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=5)
            except (OSError,subprocess.TimeoutExpired) as exc:errors.append(str(exc))
        if proc.poll() is None:
            try:proc.kill()
            except ProcessLookupError:pass
            except OSError as exc:errors.append(str(exc))
        return errors

    def cleanup(self, handle):
        if handle.get('_native') is not None:
            return self._cleanup_native(handle)
        lock=handle.setdefault('_cleanup_lock',threading.RLock())
        with lock:
            if '_cleanup_result' in handle:return handle['_cleanup_result']
            proc,group=handle['proc'],handle['group']
            timer=handle.get('_timer')
            if timer:timer.cancel()
            diagnostic=[]
            usage=handle.setdefault('_usage',{})
            try:
                if not handle.get('_reclaimed'):
                    diagnostic.extend(self._signal(handle))
                    proc.wait(timeout=5)
                    if group and group.exists():
                        end=time.monotonic()+5
                        while 'populated 1' in (group/'cgroup.events').read_text():
                            if time.monotonic()>=end:raise RuntimeError('cgroup 仍有存活成员')
                            time.sleep(.02)
                        for name in ('memory.peak','memory.events','cpu.stat','pids.events','pids.peak'):
                            try:usage[name]=(group/name).read_text()
                            except OSError as exc:diagnostic.append('统计不可读: '+str(exc))
                        group.rmdir()
                    handle['_reclaimed']=True
            except (OSError,subprocess.TimeoutExpired,RuntimeError) as exc:
                raise RuntimeError('CLEANUP_FAILED: '+str(exc)) from exc
            finally:
                if proc.stdin and not proc.stdin.closed:
                    try:proc.stdin.close()
                    except OSError:pass
                try:handle['output'].close()
                except OSError as exc:diagnostic.append('日志关闭失败: '+str(exc))
            payload_path=handle.get('payload_path')
            if payload_path:
                try:payload_path.unlink(missing_ok=True)
                except OSError as exc:diagnostic.append('临时payload清理失败: '+str(exc))
            try:
                with (handle['directory']/'worker.log').open('rb') as log:
                    log.seek(0,2);log.seek(max(0,log.tell()-65536))
                    output=log.read().decode('utf-8',errors='replace')
            except OSError as exc:
                output=''
                diagnostic.append('日志不可读（进程已回收）: '+str(exc))
            if diagnostic:output+='\n'+'\n'.join(diagnostic)
            handle['_cleanup_result']=(proc.returncode,output,dict(usage))
            return handle['_cleanup_result']
