"""Bounded online integration, not the NN offline score. One resident SDK budget across all arms."""
from collections import Counter
import json
from pathlib import Path
import random
import threading

from analyze_live import CGROUP_LIMITS, check_ledger, check_receipts, metrics
from live_admission import RESOURCES, run_batch
from release_workload import audit
from runtime_probe import digest, pack, require


POLICIES = ('fifo', 'fewest', 'joint', 'joint2')
LIMITS = (1500, 480, 6)
BLOCKS = (9127, 9128, 9129, 9130)
MAX_CALLS = len(POLICIES) * len(BLOCKS) * LIMITS[2]


def jobs(seed):
    rng = random.Random(seed)
    columns = [[1, 1, 2, 2, 3, 3], [600, 650, 700, 750, 800, 900],
               [160, 192, 224, 256, 288, 320], list('abcabc'), [2500, 3700, 4800, 6400, 8000, 10800]]
    for col in columns:
        rng.shuffle(col)
    return [dict(id=f'r{i}', tenant=t, arrival=0, calls=k, duration=3300*k, deadline=3300*k+s,
                 cpu=c, memory=m, corpus_seed=10*seed+i)
            for i, (k, c, m, t, s) in enumerate(zip(*columns))]


def design():
    for block, seed in enumerate(BLOCKS):
        for position, index in enumerate((0, 1, 3, 2)):
            policy = POLICIES[(block+index) % len(POLICIES)]
            yield f'{block}-{position}-{policy}', dict(seed=seed, policy=policy, limits=list(LIMITS), jobs=jobs(seed))


def campaign(args, rt, upstream):
    from campaign import meter, sha, write
    executable = args.scheduler.resolve(strict=True)
    write(args.out, 'matrix', dict(scheduler=sha(executable), arms=dict(design())))
    rows = []
    for arm, config in design():
        start = upstream.count
        lock = threading.Lock()
        observed = {}

        def execute(job):
            result = audit(rt, job['corpus_seed'], 'indexed', job['calls'], arm+'-')
            # Save a write-once trace even if an arm fails before final settlement.
            with lock:
                write(args.out, 'job-'+arm+'-'+job['id'], result)
                rows.append(result)
                observed.update({x['id']: x for x in rt.rpc('/core/syscalls')['syscalls']})
            return result

        batch = run_batch(executable, config['policy'], LIMITS, config['jobs'], execute)
        write(args.out, 'arm-'+arm, batch)
        summary = batch['summary']
        measured = upstream.count - start
        print(arm, summary, 'upstream', measured, flush=True)
        require(measured <= summary['reserved_calls'] <= LIMITS[2], 'calls')
        # Merge snapshots taken at each completion to cover arms longer than the tail of 100.
        ledger = rt.status()
        require(ledger['used'] == upstream.count, 'upstream ledger')
        require(all(isinstance(v.get('result'), dict) for v in batch['results'].values()
                    if v['admitted']), 'missing callback receipt, do not retry')
        logs = sorted((log for r in batch['results'].values() if r['admitted']
                       for log in r['result']['syscalls']), key=lambda x: x['id'])
        history = [observed[x['id']] for x in logs]
        check_ledger(dict(status=ledger, history=history), rows, logs)
        write(args.out, 'check-'+arm, dict(status=ledger, history=history, syscalls=len(logs), actual=measured))
        require(all(r.get('http') not in (401, 403) for row in rows for r in row['receipts']), 'auth')
        if arm[2] in ('1', '3'):
            meter(args.out, arm, upstream)
    require(sha(executable) == json.loads((args.out/'matrix.json').read_text())['scheduler'], 'engine changed')


def check_outcome(v, job, admitted_at):
    require(type(v['admitted']) is bool and type(v['verified']) is bool, 'outcome flags')
    if not v['admitted']:
        require(not v['verified'] and v['on_time'] is False and v['status'] == 'not_admitted'
                and v['start_ns'] is v['end_ns'] is v['result'] is None, 'non-admission')
        return
    require(admitted_at <= v['start_ns'] <= v['end_ns'], 'task timing')
    status = ('failed' if not v['verified'] else
              'on_time' if v['end_ns'] <= job['deadline'] * 1_000_000 else 'late')
    require(status == v['status'] and (status == 'on_time') is v['on_time'], 'deadline')


def verify(root):
    def load(name):
        return json.loads((root/(name+'.json')).read_bytes())
    plan = load('plan')
    require(plan['phase'] == 'online' and plan['request_limit'] == MAX_CALLS and plan['retries'] == 0
            and plan['max_tokens'] == 768 and plan['reasoning_effort'] == 'low'
            and plan.get('prior') is None and plan['limits'] == CGROUP_LIMITS, 'protocol')
    require(load('matrix')['arms'] == dict(design()), 'design')
    rows, seen, summary, samples, indexed = [], set(), {}, {}, {}
    verified_logs = 0
    for arm, config in design():
        batch, check = load('arm-'+arm), load('check-'+arm)
        policy = config['policy']
        jobs_by_id = {j['id']: j for j in config['jobs']}
        outcomes = batch['results']
        require(set(outcomes) == set(jobs_by_id) and batch['limits'] == config['limits']
                and batch['policy'] == policy, 'denominator')
        charged, active, used, last = set(), set(), 0, -1
        arrivals = {}
        for event in batch['events']:
            req, reply = event['request'], event['reply']
            now = req['now']
            require(last <= now and reply['pid'] == batch['pid'] and reply['policy'] == policy, 'chronology')
            last = now
            for key, report in req['reports'].items():
                require(key in active and report['verified'] == outcomes[key]['verified']
                        and report['end_ns'] == outcomes[key]['end_ns'] < (now+1)*1_000_000, 'settlement')
                active.remove(key)
            free = [LIMITS[i]-sum(jobs_by_id[k][f] for k in (active if i < 2 else charged))
                    for i, f in enumerate(RESOURCES)]
            require(set(req['running']) == active and len(req['running']) == len(active)
                    and reply['free'] == free and reply['long_calls'] ==
                    sum(jobs_by_id[k]['calls'] for k in charged if jobs_by_id[k]['calls'] >= 3), 'ledger')
            ready = {j['id']:j for j in req['ready']}
            require(len(ready) == len(req['ready']), 'duplicate contender')
            for key, job in ready.items():
                require(key not in charged and job['arrival'] <= now <= job['deadline'] - job['duration']
                        and {**job, 'corpus_seed': jobs_by_id[key]['corpus_seed']} == jobs_by_id[key], 'input')
            for key in reply['take']:
                require(key in ready and key not in charged, 'double booking')
                charged.add(key)
                active.add(key)
                arrivals[key] = now*1_000_000
                free = [x-ready[key][k] for x,k in zip(free, RESOURCES)]
            require(min(free) >= 0 and event['free_after'] == free, 'capacity')
        require(not active and charged == {k for k,v in outcomes.items() if v['admitted']}, 'drain')
        logs = []
        for key, v in outcomes.items():
            j = jobs_by_id[key]
            check_outcome(v, j, arrivals.get(key))
            if not v['admitted']:
                continue
            row = v['result']
            require(row['mode'] == 'indexed' and row == load('job-'+arm+'-'+key) and row['stages'] == j['calls']
                    and row['seed'] == j['corpus_seed'] and row['verified'] == v['verified'], 'task')
            calls = check_receipts(row, seen)
            used += len(calls)
            logs.extend(row['syscalls'])
            rows.append(row)
        logs.sort(key=lambda x: x['id'])
        require(check['actual'] == used <= sum(jobs_by_id[k]['calls'] for k in charged) <= LIMITS[2]
                and check['syscalls'] == len(logs), 'account')
        check_ledger(check, rows, logs)
        verified_logs += len(check['history'])
        stats = Counter(r['status'] for r in outcomes.values())
        stats.update(total=len(outcomes), booked=sum(jobs_by_id[k]['calls'] for k in charged),
                     actual=used, long_on_time=sum(outcomes[k]['status'] == 'on_time' for k in jobs_by_id
                                                  if jobs_by_id[k]['calls']==3))
        require(all(batch['summary'][k] == stats[k] for k in ('total','on_time','late','failed','not_admitted'))
                and batch['summary']['admitted'] == len(charged)
                and batch['summary']['verified'] == stats['on_time'] + stats['late']
                and batch['summary']['remaining_calls'] == LIMITS[2] - stats['booked']
                and batch['summary']['reserved_calls'] == stats['booked'], 'summary')
        summary.setdefault(policy, Counter()).update(stats)
        samples.setdefault(policy, []).append(stats['on_time'])
        indexed[arm] = dict(stats=stats, selected=[e['reply']['take'] for e in batch['events'] if e['reply']['take']],
                            elapsed_ms=batch['elapsed_ns']/1e6)
    final = load('final')
    check_ledger(final, rows, [])
    require(0 < final['requests'] <= MAX_CALLS, 'request count')
    return dict(summary=summary, on_time=samples, by_arm=indexed, all_started=metrics(rows),
                checked_tracker_entries=verified_logs, syscalls=sum(len(r['syscalls']) for r in rows),
                source_design=digest(pack(dict(design()))))


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='Audit an already finished live matrix, no requests.')
    parser.add_argument('directory', type=Path)
    print(json.dumps(verify(parser.parse_args().directory), indent=2, allow_nan=False))
