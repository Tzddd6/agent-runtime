"""Read-only audit: python3 -B joint2_audit.py MATRIX [--base 362100].

Keep balance's per-arm, equal-weight paired statistics. For throughput and
efficiency, bootstrap ratios of totals over whole seeds, not means of ratios.
"""
import argparse
import json
import math
from pathlib import Path
import random
from statistics import mean

import dispatch_receipts as receipts
from dispatch_receipts import read, require

POL = ('joint', 'adaptive', 'balanced', 'joint2')
BASE = 362100
RATES = {'valid_per_second': ('elapsed_ms', 1000), 'valid_per_100_calls': ('spent', 100)}


def audit_arm(path, policy, scenario, seed, seen, order):
    row = receipts.check_arm(path, policy, scenario, seed, seen, order)
    require(row['jain'] is not None, 'zero valid jobs')
    row.update(miss=int(not row['min_rate']), no_long=int(not row['long']))
    if policy in ('balanced', 'joint2'):
        receipts.audit_feedback(path, row)
    origin = read(path/'meta.json')['origin']
    tasks = {j['id']: j for j in read(path/'input.json')['tasks']}
    done = read(path/'finished.json')
    starts = {k: e['now'] for e in read(path/'events.json') for k in e['take']}
    require(len(starts) == row['valid'] + row['outcomes']['late'], 'started count')
    # now is the dispatch decision timestamp (integer ms), not OS process start.
    latency = {}
    for k, start in starts.items():
        require(done[k]['result']['verified'] and 'reject' not in done[k], 'completion')
        end = done[k]['end_ns'] - origin
        latency[k] = dict(arrival_ms=(end - tasks[k]['arrival']*10**6)/1e6,
                          dispatch_ms=(end - start*10**6)/1e6)
    row.update(reap=latency, started=len(starts))
    return row


def percentile(samples):
    values = sorted(samples)
    n = len(values)
    return dict(n=n, **{f'p{p}': values[math.ceil(n*p/100)-1] for p in (50, 95, 99)})


def metrics(rows, group, policy):
    r = receipts.metrics(rows, group, policy)
    groups = [[rows[b, s, policy] for s in group] for b in receipts.MEASURE]
    items = [x for g in groups for x in g]
    r['miss'] = sum(x['miss'] for x in items)
    for key in ('jain', 'miss', 'min_rate', 'no_long', 'components', 'spent', 'cpu_ms', 'elapsed_ms'):
        r['by_block'][key] = [mean(x[key] for x in g) for g in groups]
    if policy in ('balanced', 'joint2'):
        errors = [e for x in items for e in x['errors']]
        r['mae'] = [mean(col) for col in zip(*errors)]
        targets = [t for x in items for t in x['targets']]
        r['target'] = [min(targets), mean(targets), max(targets)]
    r['elapsed_ms_total'] = sum(x['elapsed_ms'] for x in items)
    r['started'] = sum(x['started'] for x in items)
    for name, (key, factor) in RATES.items():
        r[name] = factor*r['valid']/sum(x[key] for x in items)
        blocks = r['by_block']
        blocks[name] = [factor*v/d for v, d in zip(blocks['valid'], blocks[key])]
    for key in ('arrival_ms', 'dispatch_ms'):
        r['reap_from_'+key] = percentile(t[key] for x in items for t in x['reap'].values())
    return r


def rate_draws(table, draws):
    out = {}
    for policy, row in table.items():
        b = row['by_block']
        samples = {name: [] for name in RATES}
        for indices in draws:
            valid = sum(b['valid'][i] for i in indices)
            for name, (key, factor) in RATES.items():
                samples[name].append(factor*valid/sum(b[key][i] for i in indices))
        out[policy] = samples
    return out


def compare(table, draws):
    samples = rate_draws(table, draws)
    candidate = table['joint2']
    intervals = {}
    for policy in POL[:-1]:
        ref = table[policy]
        result = {}
        for k, values in candidate['by_block'].items():
            pair = receipts.paired(values, ref['by_block'][k])
            if k in RATES:
                diffs = sorted(a-b for a, b in zip(samples['joint2'][k], samples[policy][k]))
                pair.update(delta=candidate[k]-ref[k], ci95=[diffs[249], diffs[9749]])
            result[k] = pair
        intervals[policy] = result
    return intervals


def analyze(root, base=BASE):
    manifest = root/'RESULTS.sha256'
    receipts.verify_manifest(manifest, {'./'+str(f.relative_to(root)) for f in root.rglob('*')
                                       if f.is_file() and f != manifest})
    seen, order, rows, arms = set(), [0], {}, {}
    scenarios = list(receipts.CAP)
    for b in range(14):
        part = 'warmup' if b < 2 else 'measure'
        trace = None
        for s in scenarios[b%3:] + scenarios[:b%3]:
            inputs = set()
            for pos, idx in enumerate((0, 1, 3, 2)):
                policy = POL[(idx+b)%4]
                path = root/f'{part}-{s}-{b}-{pos}-{policy}'
                try:
                    raw = (path/'input.json').read_bytes()
                    inputs.add(raw)
                    tasks = json.loads(raw)['tasks']
                    if trace is None:
                        trace = tasks
                    require(tasks == trace, 'trace drift')
                    row = audit_arm(path, policy, s, base+b, seen, order)
                except Exception as err:
                    raise ValueError(path) from err
                rows[b, s, policy] = arms[path.name] = row
            require(len(inputs) == 1, 'input mismatch')
    require(len(seen) == len(rows) == 168 and
            set(arms) == {p.name for p in root.iterdir() if p.is_dir()}, 'matrix')
    rng = random.Random(20261213)
    n = len(receipts.MEASURE)
    draws = [rng.choices(range(n), k=n) for _ in range(10000)]
    summary, intervals = {}, {}
    for label in [*scenarios, 'pooled']:
        group = scenarios if label == 'pooled' else [label]
        table = {p: metrics(rows, group, p) for p in POL}
        summary[label] = table
        intervals[label] = compare(table, draws)
    return dict(metrics=summary, intervals=intervals, arms=arms,
                seeds=[base+b for b in receipts.MEASURE], capacities=receipts.CAP,
                comparison='joint2 minus baseline, 10000 paired seed draws, wins count positive deltas',
                rates='total valid over summed arm wall time or measured calls, excluding preparation',
                latency='nearest rank through reap, all started bundles including late, in ms')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('matrix', type=Path)
    parser.add_argument('--base', '--seed-base', type=int, default=BASE)
    args = parser.parse_args()
    print(json.dumps(analyze(args.matrix, args.base), indent=2, allow_nan=False))
