"""NN-only held-out bundles. Python owns arrival/reap and independent checks."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
import json
import random
import socket
import struct
import tempfile
from pathlib import Path

from deadline_experiment import ab, check, read, run, ENV, prepare_delegation, CLOCK
from deadline_policy import choose

CAPS = {'calls': (2000, 768, 12), 'cpu': (1000, 768, 32), 'memory': (2000, 384, 32)}
POLICIES = ('fifo', 'drf', 'edf', 'fewest', 'joint', 'adaptive', 'balanced', 'joint2')


def held_out(seed):
    rng = random.Random(seed)
    jobs = []
    for wave, base in enumerate((0, 875, 2325, 3300)):
        fields = [[1, 1, 2, 2, 3, 3], [500, 600, 700, 800, 900, 1000],
                  [128, 160, 192, 256, 320, 384], list('abcabc'),
                  [710, 1220, 1880, 2360, 3050, 3700]]
        for col in fields:
            rng.shuffle(col)
        for i, (n, cpu, mem, tenant, slack) in enumerate(zip(*fields)):
            arrival = base + (i * 72 + rng.randrange(45) if wave % 2 else 0)
            duration = 140*n + (200 + mem*2//5 + 165*n)*1000//cpu
            jobs.append(dict(id=f'j{len(jobs):02d}', tenant=tenant, calls=n, cpu=cpu,
                             memory=mem, arrival=arrival, duration=duration,
                             deadline=arrival+duration+slack+rng.randrange(180)))
    return jobs


class Controller:
    def __init__(self, args, stack):
        self.stack = stack
        self.jobs = held_out(args.seed)
        self.capacity = CAPS[args.scenario]
        path = stack.enter_context(tempfile.TemporaryDirectory()) + '/admit'
        self.listener = stack.enter_context(socket.socket(socket.AF_UNIX))
        self.listener.settimeout(5)
        self.listener.bind(path)
        self.listener.listen(1)
        self.options = dict(AIOS_NN_DISPATCH=args.policy, AIOS_NN_BUNDLE_SOCKET=path,
                            AIOS_NN_BUNDLE_LIMITS=json.dumps(self.capacity))

    def connect(self):
        sock = self.stack.enter_context(self.listener.accept()[0])
        sock.settimeout(5)
        self.pid, _, _ = struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        self.channel = self.stack.enter_context(sock.makefile('rwb'))

    def __call__(self, now, ready, running, reports):
        raw = json.dumps(dict(now=now, ready=ready, running=running, reports=reports))
        self.channel.write(raw.encode()+b'\n')
        self.channel.flush()
        reply = json.loads(self.channel.readline(65536))
        check(reply['pid'] == self.pid, 'wrong scheduler process')
        return reply


def queue_probe(args):
    """Outside the matrix, force competition in the inner engineering queue."""
    check(os.geteuid() != 0 and [n for _, n in socket.if_nameindex()] == ['lo'], 'private network')
    group = prepare_delegation()
    attempts = group/'attempts'
    attempts.mkdir()
    (attempts/'cgroup.subtree_control').write_text('+cpu +memory +pids')
    args.out.mkdir()
    args.disable = ''
    args.daemon_env = dict(ENV, AIOS_NN_DISPATCH=args.policy, AIOS_MAX_CONCURRENT_JOBS='1')
    with ab.server(args, attempts) as (port, csrf, watch):
        with ThreadPoolExecutor(max_workers=6) as pool:
            origin = CLOCK()
            futures = [pool.submit(ab.order, port, csrf, i, origin, args.out) for i in range(6)]
            rows = [f.result() for f in futures]
        ab.write(args.out/'probe.json', rows)
        check(all(r['verified'] for r in rows), 'queue probe verification')
    traces = queue_log(args)
    check(any(r['eligible'] > 1 and r['fallback'] is None for r in traces), 'no contention')


def replay(args):
    # Never run the Python selector on the measured path.
    data = read(args.out/'input.json')
    tasks = {j['id']: j for j in data['tasks']}
    for event in read(args.out/'events.json'):
        if args.policy not in ('adaptive','balanced','joint2'):
            baseline = choose(args.policy, event['now'], [tasks[k] for k in event['ready']],
                              event['free'], data['capacity'], event['usage'])
            check(baseline == event['take'], 'reference policy drift')
    queue_log(args)


def queue_log(args):
    logged = [json.loads(line.split(' ', 1)[1]) for line in (args.out/'aiosd.log').read_text().splitlines()
              if line.startswith('NN_DISPATCH ')]
    published = read(args.out/'publications.json')['files']
    check(len(logged) == len(published) and {r['job_id'] for r in logged} == set(published)
          and all(r['policy'] == args.policy for r in logged), 'native queue coverage')
    return logged


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    for key in ('binary', 'source', 'out'):
        parser.add_argument('--'+key, type=Path, required=True)
    parser.add_argument('--seed', type=int, required=True)
    parser.add_argument('--scenario', choices=(*CAPS, "queue"), required=True)
    parser.add_argument('--policy', choices=POLICIES, required=True)
    args = parser.parse_args()
    if args.scenario == 'queue':
        queue_probe(args)
    else:
        with ExitStack() as stack:
            run(args, Controller(args, stack))
        replay(args)
