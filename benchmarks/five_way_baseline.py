#!/usr/bin/env python3
"""Run the shared local DAG benchmark on five workspace runtimes."""

import argparse
from datetime import datetime, timezone
import gzip
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import platform
import socket
import statistics
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PREVIOUS = ROOT / 'aios-offline-comparison' / 'compare.py'
LU = ROOT / 'agent-runtime-lu' / 'main' / 'aios-proj3'
DEFAULT_LU_BUILD = ROOT / '.cache' / 'agent-runtime-lu-build'
BACKENDS = ('rust', 'agent', 'lu_rust', 'upstream', 'langgraph')
PERSISTENT = ((12, 2, False), (6, 4, True))


def import_previous():
    from importlib.util import module_from_spec, spec_from_file_location

    spec = spec_from_file_location('previous_comparison', PREVIOUS)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def require_offline():
    names = {name for _, name in socket.if_nameindex()}
    if names != {'lo'}:
        raise RuntimeError(f'expected a loopback-only benchmark namespace, found {sorted(names)}')


def lu_adapter(base, persistent):
    sys.path.insert(0, str(LU))
    from aios.backend import native_extension, selected_backend
    from aios.scheduler.drf_admission import DRFAdmissionController
    from aios.scheduler.workflow_engine import WorkflowEngine
    from runtime.launch import AIOSKernelRuntime

    extension_dir = Path(os.environ['PYTHONPATH']).resolve()
    assert selected_backend == 'rust'
    assert Path(native_extension.__file__).parent.resolve() == extension_dir
    assert Path(sys.modules[WorkflowEngine.__module__].__file__).is_relative_to(LU)

    class LuRustBackend:
        def __init__(self, slots):
            self.temp = tempfile.TemporaryDirectory(prefix='lu-rust-benchmark-')
            root = Path(self.temp.name)
            self.checkpoints = root / 'checkpoints' if persistent else None
            self.kernel = AIOSKernelRuntime(storage_root=str(root / 'storage'), log_mode='silent')
            self.controller = DRFAdmissionController(cpu_milli_budget=slots * 250)
            self.kernel.scheduler.drf_controller = self.controller
            self.kernel.process_service.admission = self.controller
            self.engine = WorkflowEngine(self.kernel, self.checkpoints)
            self.kernel.workflow_engine = self.engine
            assert isinstance(self.engine._native_engine, native_extension.workflow.NativeWorkflowEngine)
            self.kernel.__enter__()

        def run(self, job, kind, deadline):
            tasks = []
            for name, parents in base.DEPENDENCIES[kind].items():
                def handler(task, upstream, attempt, node=name):
                    return base.work(node)

                tasks.append({'id': name, 'agent': job, 'depends_on': parents, 'handler': handler,
                              'estimate_seconds': base.DURATION[name]})
            result = self.engine.run_workflow(job, tasks, max_workers=2)
            if set(result['states'].values()) != {'succeeded'}:
                raise RuntimeError(f'Lu Rust workflow failed: {result["states"]}')
            return result['results']

        def close(self):
            try:
                assert self.controller._rust.used_tuple() == (0, 0, 0)
                if self.checkpoints:
                    assert self.engine.load_checkpoint('job-000')['states'] == {'verify': 'succeeded'}
            finally:
                self.kernel.__exit__(None, None, None)
                self.temp.cleanup()

    return LuRustBackend


def python_worker(backend, jobs, slots, arrival, fixed, persistent):
    require_offline()
    logging.disable(logging.CRITICAL)
    previous = import_previous()
    base = previous.load('shared_workload', previous.BENCH)
    if fixed:
        outputs = {node: value for kind in base.DEADLINES for node, value in base.expected(kind).items()}
        base.work = outputs.__getitem__

    if backend == 'lu_rust':
        adapter = lu_adapter(base, persistent)
    elif backend == 'upstream':
        assert not persistent
        adapter = base.UpstreamBackend
    elif backend == 'agent':
        class AgentBackend(base.NativeBackend):
            def __init__(self, slots):
                super().__init__(slots)
                self.checkpoints = Path(self.temp.name) / 'checkpoints' if persistent else None
                if self.checkpoints:
                    self.checkpoints.mkdir()
                self.kernel.workflow_engine.checkpoint_dir = str(self.checkpoints) if persistent else None

            def close(self):
                try:
                    if self.checkpoints:
                        checkpoint = self.kernel.workflow_engine.load_checkpoint('job-000')
                        assert checkpoint['states'] == {'verify': 'succeeded'}
                finally:
                    super().close()

        adapter = AgentBackend
    else:
        sys.path[:0] = [str(previous.LANGGRAPH / 'libs' / lib) for lib in
                       ('langgraph', 'checkpoint', 'checkpoint-sqlite', 'prebuilt', 'sdk-py')]
        from langgraph.graph import StateGraph

        assert Path(sys.modules[StateGraph.__module__].__file__).is_relative_to(previous.LANGGRAPH / 'libs')

        class LangGraphBackend(base.LangGraphBackend):
            def __init__(self, slots):
                super().__init__(slots)
                if persistent:
                    from contextlib import ExitStack
                    from langgraph.checkpoint.sqlite import SqliteSaver

                    self.stack = ExitStack()
                    root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
                    saver = self.stack.enter_context(SqliteSaver.from_conn_string(str(root / 'checkpoint.sqlite3')))
                    self.graphs = {key: graph.builder.compile(checkpointer=saver)
                                   for key, graph in self.graphs.items()}

            def run(self, job, kind, deadline):
                config = {'configurable': {'thread_id': job}} if persistent else None
                return self.graphs[kind].invoke({'results': {}}, config)['results']

            def close(self):
                if persistent:
                    try:
                        config = {'configurable': {'thread_id': 'job-000'}}
                        state = self.graphs['long'].get_state(config)
                        assert not state.next and state.values['results'] == base.expected('long')
                    finally:
                        self.stack.close()

        adapter = LangGraphBackend

    print(json.dumps(base.trial(adapter, jobs, slots, arrival)))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def git_identity(path):
    command = ['git', '-C', str(path)]
    head = subprocess.check_output([*command, 'rev-parse', 'HEAD'], text=True).strip()
    diff = subprocess.check_output([*command, 'diff', '--binary', 'HEAD'])
    return {'commit': head, 'tracked_diff_sha256': sha256(diff).hexdigest() if diff else None}


def source_digest(project, paths):
    result = sha256()
    for directory in paths:
        for path in sorted((project / directory).rglob('*')):
            if path.suffix in ('.rs', '.py', '.toml', '.lock') and path.is_file():
                result.update(f'{path.relative_to(project)} {digest(path)}\n'.encode())
    return result.hexdigest()


def save_report(path, report):
    data = (json.dumps(report, ensure_ascii=False, indent=2) + '\n').encode()
    scratch = path.with_name(path.name + '.partial')
    scratch.write_bytes(gzip.compress(data, mtime=0))
    scratch.replace(path)


def scenario_summary(previous, runs, arrival):
    summary = previous.summarize(runs, arrival)
    for kind, entry in summary['by_kind'].items():
        groups = [[row['latency_ms'] for row in run['rows'] if row['kind'] == kind] for run in runs]
        entry['p95_ms'] = previous.percentile([time for group in groups for time in group], .95)
        entry['p95_per_run_median_ms'] = statistics.median(previous.percentile(group, .95) for group in groups)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path, help='gzip JSON evidence file')
    parser.add_argument('--lu-python', type=Path, default=DEFAULT_LU_BUILD / 'venv' / 'bin' / 'python')
    parser.add_argument('--lu-extension', type=Path,
                        default=DEFAULT_LU_BUILD / 'five-way-python' / '_aios_native.so')
    parser.add_argument('--jobs', type=int, default=60)
    parser.add_argument('--repeats', type=int, default=10)
    parser.add_argument('--quick', action='store_true')
    args = parser.parse_args()
    if args.jobs < 6 or args.repeats < 1:
        parser.error('at least six jobs and one measured repeat are required')
    require_offline()
    previous = import_previous()
    native = previous.load('rust_comparison', previous.RUST_BENCH)
    base = previous.load('workspace_benchmark', previous.BENCH)
    lu_extension = args.lu_extension.absolute()

    report = {
        'started_at_utc': datetime.now(timezone.utc).isoformat(),
        'complete': False,
        'jobs': args.jobs,
        'repeats': args.repeats,
        'warmups_per_scenario_backend': 1,
        'environment': {
            'platform': platform.platform(), 'python': platform.python_version(),
            'network_interfaces': sorted(name for _, name in socket.if_nameindex()),
            'affinity': sorted(os.sched_getaffinity(0)),
            'cpu': next(line.split(':', 1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
                        if line.startswith('model name')),
            'delegated_cgroup': False,
        },
        'fingerprints': {
            'rust_runtime_binary_sha256': digest(native.BINARY),
            'lu_native_extension_sha256': digest(lu_extension),
            'lu_cargo_lock_sha256': digest(LU / 'rust' / 'Cargo.lock'),
            'lu_source_sha256': source_digest(LU, ('rust', 'aios', 'cerebrum', 'runtime')),
            'agent': git_identity(previous.AGENT),
            'upstream': git_identity(previous.ROOT / 'aios-upstream'),
            'langgraph': git_identity(previous.LANGGRAPH),
            'workload_sha256': digest(previous.BENCH),
            'verification_fixture_sha256': digest(native.FIXTURE),
            'driver_sha256': digest(Path(__file__)),
        },
        'scenarios': [],
    }
    configs = [(*case, False) for case in previous.CONFIGS] + [(*case, True) for case in PERSISTENT]
    if args.quick:
        configs = [configs[0], configs[-1]]
    for arrival, slots, fixed, persistent in configs:
        active = tuple(name for name in BACKENDS if not persistent or name != 'upstream')
        runs = {name: [] for name in active}
        spec = native.plans(base, args.jobs, slots, arrival)
        for repeat in range(-1, args.repeats):
            shift = max(repeat, 0) % len(active)
            for name in active[shift:] + active[:shift]:
                label = 'warmup' if repeat < 0 else f'{repeat + 1}/{args.repeats}'
                print(f'{arrival} ms / {slots} slots / fixed={fixed} / checkpoint={persistent} / {label} / {name}',
                      flush=True)
                if name == 'rust':
                    with tempfile.TemporaryDirectory() as directory:
                        root = Path(directory)
                        rows, timing = native.run_rust(root, base, spec, persistent, fixed)
                        if persistent:
                            assert (root / 'state' / 'workflows.sqlite3').is_file()
                else:
                    command = [sys.executable]
                    if name == 'langgraph':
                        command = [str(previous.LANGGRAPH / '.venv' / 'bin' / 'python')]
                    if name == 'lu_rust':
                        command = ['env', 'AIOS_BACKEND=rust', f'PYTHONPATH={lu_extension.parent}', str(args.lu_python)]
                    if name == 'agent':
                        command = ['env', 'AIOS_BACKEND=python', *command]
                    rows, timing = previous.timed_worker([
                        *command, '-B', str(Path(__file__).resolve()), '--worker', name,
                        *map(str, (args.jobs, slots, arrival, int(fixed), int(persistent))),
                    ])
                if len(rows) != args.jobs or any(row['error'] for row in rows):
                    raise RuntimeError(f'{name}: incorrect results: {[row for row in rows if row["error"]][:4]}')
                if repeat >= 0:
                    runs[name].append({**timing, 'rows': rows})
        summary = {name: scenario_summary(previous, values, arrival) for name, values in runs.items()}
        report['scenarios'].append({'arrival_ms': arrival, 'slots': slots, 'fixed_tools': fixed,
                                    'checkpoints': persistent, 'summary': summary, 'runs': runs})
        save_report(args.output, report)
    report['complete'] = True
    report['finished_at_utc'] = datetime.now(timezone.utc).isoformat()
    save_report(args.output, report)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--worker':
        python_worker(sys.argv[2], *map(int, sys.argv[3:]))
    else:
        main()
