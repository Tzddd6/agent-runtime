"""Offline, external admission for multi-delivery jobs against the real NN daemon.

A job is an atomic bundle for scoring only. It consumes a fixed number of
individually verified, unique orders. The parent cgroup covers the whole arm;
per-job CPU and memory limits cover the client, its context and its judges.
"""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import zlib
import json
import os
from pathlib import Path
import random
import socket
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'benchmarks_v2/nn'))
import order_ab as ab
from order_judge import check, sha
from isolation import prepare_delegation, counters, run_isolated
from deadline_policy import choose

POLICIES = ('fifo', 'drf', 'edf', 'joint')
CAP = (2000, 768, 14)
TENANTS = ('a', 'b', 'c')
CLOCK = time.monotonic_ns
ENV = dict(AIOS_NN_ORDER_MAX_CALLS='121', AIOS_NN_ONESHOT='both',
           AIOS_NN_STATUS_SUMMARY='1', AIOS_NN_TEMPLATE_COW='both')


def trace(seed, scenario):
    """Permute demands and client labels independently. All sizes disclosed on arrival."""
    rng = random.Random(seed)
    tasks = []
    for wave in range(1 if scenario == 'loose' else 4):
        calls = [1, 1, 1, 2, 2, 3]
        cpu = [500, 500, 800, 800, 1000, 1000]
        mem = [128, 128, 256, 256, 384, 384]
        clients = list(TENANTS)*2
        slack = [800, 1250, 1750, 2400, 3200, 4200]
        for seq in (calls, cpu, mem, clients, slack):
            rng.shuffle(seq)
        for n, c, m, tenant, extra in zip(calls, cpu, mem, clients, slack):
            arrival = wave*1150
            duration = 140*n + (200 + m*2//5 + 165*n)*1000//c
            tasks.append(dict(id=f'j{len(tasks):02d}', tenant=tenant, calls=n, cpu=c,
                              memory=m, arrival=arrival, duration=duration,
                              deadline=arrival+(12000 if scenario == 'loose' else duration+extra)))
    return tasks


def worker(job, port, out, origin):
    # The context is synthetic. Materialize private pages and check them after
    # execution. No contents from one client are visible to another client.
    expected = job['memory'] // 2 << 20
    context = bytearray([int(job['id'][1:])+1])*expected
    digest = zlib.crc32(context)
    verified = True
    receipts = []
    for k in range(job['calls']):
        idx = 3*int(job['id'][1:])+k
        row = ab.order(port, os.environ['NN_LOCAL_CSRF'], idx, origin+job['arrival']*10**6, out)
        ab.write(out / f'order-{idx}.json', row)
        verified = verified and row.get('verified', False)
        receipts.append(idx)
    print(json.dumps(dict(orders=receipts, verified=verified, context_crc32=digest, context_bytes=expected,
                          intact=zlib.crc32(context)==digest)))


def execute(parent, job, port, csrf, out, origin):
    # Gate before importing the driver, so imports, hashing and judges count.
    code = ("import sys,os;sys.stdin.buffer.read(1)==b'G' or sys.exit(3);"
            "os.execv(sys.executable,[sys.executable,'-B',*sys.argv[1:]])")
    cmd = [sys.executable, '-B', '-c', code, str(Path(__file__).resolve()), 'worker',
           json.dumps(job), str(port), str(out), str(origin)]
    env = dict(PATH='/usr/bin:/bin', LANG='C.UTF-8', PYTHONDONTWRITEBYTECODE='1',
               NN_LOCAL_CSRF=csrf, LD_LIBRARY_PATH=os.environ.get('LD_LIBRARY_PATH',''))
    raw, stats = run_isolated(parent, job['id'], cmd, env, 35, job['memory'] << 20, 16, job['cpu'])
    ended = CLOCK()
    return dict(end_ns=ended, group=stats, result=json.loads(raw) if stats['returncode']==0 else None)


def demand(j):
    return (j['cpu'], j['memory'], j['calls'])


def schedule(policy, jobs, capacity, invoke, out, decide=None):
    """Online dispatcher. Admission consumes calls permanently, CPU/RAM until reap."""
    active, done = {}, {}
    assigned = defaultdict(int)
    pending = {j['id']:j for j in jobs}
    events = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        origin = CLOCK()
        while pending or active:
            reports = {}
            for future in list(active):
                if future.done():
                    j = active.pop(future)
                    v = done[j['id']] = future.result()
                    result = v['result']
                    reports[j['id']] = dict(end_ns=v['end_ns']-origin,
                                            verified=bool(result and result['verified'] and result['intact']))
            now = (CLOCK()-origin)//10**6
            usage = {t:[0,0,v] for t,v in assigned.items()}
            for j in active.values():
                q = usage[j['tenant']]
                q[0] += j['cpu']
                q[1] += j['memory']
            free = tuple(x-sum(v[i] for v in usage.values()) for i,x in enumerate(capacity))
            ready = [dict(j) for j in pending.values() if j['arrival']<=now]
            start = CLOCK()
            running = [j['id'] for j in active.values()]
            if decide is None:
                take = choose(policy, now, ready, free, capacity, dict(usage)) if ready else []
            else:
                native = decide(now, ready, running, reports)
                check(native['free'] == list(free) and native['policy'] == policy, 'native ledger')
                take = native['take']
            cost = CLOCK()-start
            before = dict(now=now, free=free, usage=usage, ready=[j['id'] for j in ready],
                          take=take, decision_ns=cost, running=running)
            if decide is not None:
                before['native'] = native
            events.append(before)
            left = list(free)
            for key in take:
                j = pending.pop(key)
                check(j['arrival']<=now and now+j['duration']<=j['deadline'], 'invalid admission')
                left = [x-y for x,y in zip(left,demand(j))]
                check(min(left)>=0, 'capacity exceeded')
                assigned[j['tenant']] += j['calls']
                active[pool.submit(invoke, j, origin)] = j
            for j in list(pending.values()):
                if j['arrival']<=now and (now+j['duration']>j['deadline'] or j['calls']>left[2]):
                    pending.pop(j['id'])
                    done[j['id']] = dict(reject='budget' if j['calls']>left[2] else 'slack')
            future_times = [j['arrival'] for j in pending.values() if j['arrival']>now]
            delay = max(0, (min(future_times)-(CLOCK()-origin)/1e6)/1000) if future_times else None
            if active:
                wait(active, timeout=delay, return_when=FIRST_COMPLETED)
            elif delay is not None:
                time.sleep(delay)
            else:
                check(not pending, 'non-work-conserving policy')
    ab.write(out/'events.json', events)
    ab.write(out/'finished.json', done)
    return origin, done, sum(assigned.values())


def run(a, controller=None):
    check(os.geteuid()!=0 and [n for _,n in socket.if_nameindex()]==['lo'], 'private network required')
    root = prepare_delegation()
    limits = [(root/f).read_text().strip() for f in ('cpu.max','memory.max','memory.swap.max')]
    check(limits==['200000 100000','1073741824','0'], 'wrong group')
    attempts, clients = root/'attempts', root/'clients'
    for group in (attempts, clients):
        group.mkdir()
        (group/'cgroup.subtree_control').write_text('+cpu +memory +pids')
    a.out.mkdir()
    a.disable, a.daemon_env = '', ENV
    if controller is None:
        jobs, capacity = trace(a.seed,a.scenario), CAP
    else:
        jobs, capacity = controller.jobs, controller.capacity
        a.daemon_env = dict(ENV, **controller.options)
    ab.write(a.out/'input.json', dict(tasks=jobs,capacity=capacity,seed=a.seed,scenario=a.scenario,
                                    limits=limits,env=ENV))
    with ab.server(a,attempts) as (port,csrf,watch):
        warm = ab.order(port,csrf,-1,CLOCK(),a.out)
        ab.write(a.out/'warmup.json',warm)
        check(warm['verified'],'warmup')
        if controller is not None:
            controller.connect()
        before = counters(root)
        origin, done, booked = schedule(a.policy,jobs,capacity,
            lambda j,o:execute(clients,j,port,csrf,a.out,o),a.out,controller)
        elapsed = CLOCK()-origin
        after = counters(root)
        budget = ab.diagnostic_snapshot(port)['model_budget']
    summary = dict(policy=a.policy, cgroup=str(root), elapsed_ns=elapsed, origin=origin,
                   before=before, after=after, budget=budget, booked=booked, post=counters(root),
                   leftovers=[str(p) for g in (clients,attempts) for p in g.iterdir() if p.is_dir()])
    if controller is not None:
        summary['pid'] = controller.pid
    ab.write(a.out/'meta.json',summary)
    result = audit(a.out)
    ab.write(a.out/'result.json',result)
    print(a.out.name,result['valid'],result['outcomes'],flush=True)


def read(p):
    return json.loads(p.read_bytes())


def audit(out):
    meta, data, done = (read(out/(k+'.json')) for k in ('meta','input','finished'))
    tasks = data['tasks']
    check(set(done)=={j['id'] for j in tasks} and len(done)==len(tasks),'incomplete denominator')
    pub = read(out/'publications.json')
    budget = meta['budget']
    provider = (out/'provider.jsonl').read_text().splitlines()
    check(budget['max_model_calls']==121 and budget['model_calls_used']==len(provider)
          and len(provider)<=meta['booked']+1<=data['capacity'][2]+1,'budget')
    check(not meta['leftovers'] and not meta['post']['memory_events']['oom_kill'],'resource leak')
    rows = [read(out/'warmup.json')]
    counts, valid, orders, missed = Counter(), [], [], []
    for j in tasks:
        v = done[j['id']]
        if 'reject' in v:
            counts[v['reject']]+=1
            continue
        if not v['result'] or not v['result']['intact']:
            counts['failure']+=1
            continue
        rr = [read(out/f'order-{i}.json') for i in v['result']['orders']]
        rows.extend(rr)
        passed = len(rr)==j['calls'] and all(r['verified'] for r in rr)
        on_time = (v['end_ns']-meta['origin'])<=j['deadline']*10**6
        counts['valid' if passed and on_time else 'late' if passed else 'failure']+=1
        if passed and on_time:
            valid.append(j['id'])
            orders.extend(v['result']['orders'])
        else:
            missed.append(j['id'])
    files = {}
    for r in rows:
        if not r['verified']:
            continue
        check(r['model_calls']==1 and r['wal_recovery']['zip_publish_count']==1
              and r['performance']['verify_evaluator']['template_cow']=='both'
              and r['artifact']['zip_template_cow']=='both'
              and r['artifact']['zip_worker_reclaimed']
              and r['zip_sha256']==sha((out/f"{r['index']:04d}.zip").read_bytes()),'invalid order')
        files[r['job_id']]=r['zip_sha256']
    check(not pub['watch_loss'] and Counter(e['job_id'] for e in pub['events'])==Counter(files.keys())
          and {k:v['sha256'] for k,v in pub['files'].items()}==files,'publication')
    return dict(valid=len(valid), ids=valid, valid_components=len(orders), outcomes=counts,
                used=len(provider)-1, http429=sum(r.get('http')==429 for r in rows),
                cpu_ms=(meta['after']['cpu_stat']['usage_usec']-meta['before']['cpu_stat']['usage_usec'])/1000,
                peak_mib=meta['post']['memory_peak_bytes']/2**20)


if __name__=='__main__':
    if sys.argv[1]=='worker':
        worker(json.loads(sys.argv[2]),int(sys.argv[3]),Path(sys.argv[4]),int(sys.argv[5]))
    else:
        parser=argparse.ArgumentParser()
        for k in ('binary','source','out'):
            parser.add_argument('--'+k,type=Path,required=True)
        parser.add_argument('--seed',type=int,required=True)
        parser.add_argument('--scenario',choices=['loose','mixed'],required=True)
        parser.add_argument('--policy',choices=(*POLICIES, "fewest"),required=True)
        run(parser.parse_args())
