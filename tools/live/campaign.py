"""Opt-in online experiments on a local delegated cgroup. Never run on the NN offline host."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import resource
import sys
import time

from release_workload import audit
from runtime_probe import Upstream, launch, pack, require


def write(out, name, value):
    with (out / (name + '.json')).open('x') as fh:
        print(pack(value), file=fh, flush=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def delegated():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'benchmarks_v2'))
    from isolation import prepare_delegation
    root = prepare_delegation()
    attempts = root / 'attempts'
    attempts.mkdir()
    (attempts / 'cgroup.subtree_control').write_text('+cpu +memory +pids')
    return root, attempts


def reconcile(rt, logs, receipts, upstream):
    history = rt.history(logs)
    status = rt.status()
    require(status['enforcement'] == 'cgroup_v2', 'worker isolation')
    counts = Counter(r['agent'] for r in receipts)
    require(status['used'] == len(receipts) == upstream.count and
            counts == Counter(status['agents']), 'ledger')
    ids = [r['id_hash'] for r in receipts if 'id_hash' in r]
    require(len(ids) == len(set(ids)), 'duplicate upstream id')
    return dict(status=status, history=history)


def paired(args, rt, upstream):
    receipts = []
    seeds = {'preflight': [8599], 'paired': range(8600, 8610), 'replication': range(8610, 8620)}
    for seed in seeds[args.phase]:
        order = ['full', 'indexed']
        if seed % 2:
            order.reverse()
        for position, mode in enumerate(order):
            if (seed, position) == (8600, 0) and args.resume_first:
                continue
            row = audit(rt, seed, mode)
            receipts.extend(row['receipts'])
            name = f'{seed}-{position}-{mode}'
            write(args.out, name, row)
            print(name, 'valid', row['verified'], 'wall', row['wall_ms'], 'phase', row.get('failed_phase'),
                  'calls', len(row['receipts']), 'tokens', [r.get('total') for r in row['receipts']])
            status = reconcile(rt, row['syscalls'], receipts, upstream)
            write(args.out, 'check-'+name, status)
            require(all(x.get('http') not in (401, 403) for x in row['receipts']), 'authentication')
        if seed % 2 or args.phase == 'preflight':
            meter(args.out, str(seed), upstream)


def meter(out, key, upstream):
    try:
        upstream.checkpoint()
    finally:
        data = dict(cny_delta=upstream.observed, requests=upstream.count, **{
            k: v - upstream.initial_counts[k] for k, v in upstream.counts.items()})
        write(out, 'meter-'+key, data)
        print('aggregate meter delta', data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--credentials-fd', type=int, required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--phase', choices=['preflight', 'paired', 'replication', 'online'], required=True)
    parser.add_argument('--scheduler', type=Path, help='Rust live_admission binary for --phase online')
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--resume-first', type=Path,
                        help='already persisted initial arm after a terminated campaign, never reissue it')
    args = parser.parse_args()
    os.umask(0o077)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    require(hashlib.sha256((os.uname().nodename+'\n').encode()).hexdigest() !=
            'a1cb001bd2e442ee76d807f9bc45a34423c5e2e0e4283702ee5cc6964a48478e', 'offline host')
    root, attempts = delegated()
    args.out.mkdir()
    if args.phase == 'online':
        from live_matrix import MAX_CALLS, campaign
        require(args.scheduler and args.scheduler.is_file(), 'scheduler')
        limit = MAX_CALLS
    else:
        limit = {'preflight': 4, 'paired': 40, 'replication': 40}[args.phase]
    prior = None
    if args.resume_first:
        first = json.loads(args.resume_first.read_text())
        require(args.phase == 'paired' and args.resume_first.name == '8600-0-full.json'
                and first['seed'] == 8600 and first['mode'] == 'full'
                and len(first['receipts']) == 2, 'first arm')
        limit -= 2
        prior = sha(args.resume_first)
    spending = 6
    write(args.out, 'plan', dict(phase=args.phase, request_limit=limit, prior=prior, model=args.model,
          reasoning_effort='low', max_tokens=768, soft_delta_cny=spending, retries=0,
          binaries={name: sha(args.binary.parent / name) for name in ('aiosd', 'aios-model-service', 'aios-worker')},
          source={p.name: sha(p) for p in Path(__file__).parent.glob('*.py')},
          limits={k: (root / k).read_text().strip() for k in ('cpu.max', 'memory.max', 'memory.swap.max')}))
    u = Upstream(args.credentials_fd, limit, spending)
    with launch(args.binary, u, args.model, attempts) as rt:
        require(rt.status()['used'] == 0 and rt.status()['enforcement'] == 'cgroup_v2', 'guard')
        if args.phase == 'online':
            campaign(args, rt, u)
        else:
            paired(args, rt, u)
        write(args.out, 'final', dict(status=rt.status(), requests=u.count,
              peak=int((root / 'memory.peak').read_text()), cpu=(root / 'cpu.stat').read_text()))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        # No provider responses, paths, prompts or credentials are printed.
        trace = error.__traceback__
        while trace.tb_next:
            trace = trace.tb_next
        print(type(error).__name__, trace.tb_frame.f_code.co_name, trace.tb_lineno, file=sys.stderr)
        sys.exit(1)
