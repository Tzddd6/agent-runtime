"""Observe kernel CPU, memory and PID enforcement on Rust Workers."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from runtime_support import rpc, rust_server


def counters(receipt, name):
    return {field: int(value) for field, value in (
        line.split() for line in receipt['usage'][name].splitlines()
    )}


def run(address, agent, name, parameters, *, cpu, memory, pids):
    response = rpc(address, '/query', {
        'agent_name': agent, 'query_type': 'tool',
        'query_data': {
            'resources': {'cpu_milli': cpu, 'memory_bytes': memory * 1024 ** 2, 'pids': pids},
            'tool_calls': [{'name': name, 'parameters': parameters}],
        },
    })['response']
    processes = rpc(address, '/core/status')['processes']
    receipt = next(row for row in reversed(processes['receipts']) if row['agent'] == agent)
    assert processes['active'] == 0
    assert receipt['enforcement'] == 'cgroup_v2' and receipt['reclaimed'] is True, receipt
    assert not Path(receipt['cgroup_path']).exists()
    return response, receipt


def main():
    group = Path(os.environ['AIOS_CGROUP_ROOT'])
    assert {'cpu', 'memory', 'pids'} <= set((group / 'cgroup.subtree_control').read_text().split())
    assert not any(path.is_dir() for path in group.iterdir())
    with TemporaryDirectory() as state, rust_server(state) as address:
        cpu, receipt = run(address, 'cpu-fixture', 'runtime.load', {'seconds': 1, 'memory_mib': 8},
                           cpu=200, memory=64, pids=4)
        assert cpu['status_code'] == 200, cpu
        duration = cpu['response_message']
        ratio = duration['cpu_seconds'] / duration['wall_seconds']
        throttled = counters(receipt, 'cpu.stat')['nr_throttled']
        assert 0 < ratio < 0.4 and throttled > 0, (ratio, receipt)

        memory, receipt = run(address, 'memory-fixture', 'runtime.load', {'seconds': 1, 'memory_mib': 48},
                              cpu=250, memory=24, pids=4)
        oom = counters(receipt, 'memory.events')['oom_kill']
        assert memory['status_code'] >= 400 and oom > 0 and receipt['returncode'] == -9, receipt

        pid, receipt = run(address, 'pid-fixture', 'project.test', {'project': 'pricing'},
                           cpu=250, memory=64, pids=1)
        denied = counters(receipt, 'pids.events')['max']
        assert pid['status_code'] >= 400 and denied > 0, (pid, receipt)
        after, _ = run(address, 'pid-fixture', 'text.stats', {'text': 'after cleanup'},
                       cpu=250, memory=64, pids=4)
        assert after['status_code'] == 200 and after['response_message']['words'] == 2, after
    assert not any(path.is_dir() for path in group.iterdir())
    assert not (group / 'cgroup.procs').read_text().strip()
    print('RUST_NATIVE_LINUX_VALIDATION ' + json.dumps({
        'cpu_core_ratio': round(ratio, 4), 'nr_throttled': throttled,
        'oom_kill': oom, 'pids_denied': denied, 'zero_orphan_groups': True,
    }), flush=True)


if __name__ == '__main__':
    main()
