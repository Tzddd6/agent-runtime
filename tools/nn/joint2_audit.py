"""Read-only audit: python3 -B joint2_audit.py MATRIX [--all-policies] [--base SEED].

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
from native_workload import held_out

POL = ('joint', 'adaptive', 'balanced', 'joint2')
BASE = 362100
RATES = {'valid_per_second': ('elapsed_ms', 1000), 'valid_per_100_calls': ('spent', 100)}
ALL_POL = ('fifo', 'drf', 'edf', 'fewest', *POL)
ALL_ORDER = (0, 1, 7, 2, 6, 3, 5, 4)
ALL_MEASURE = range(2, 10)
ALL_BASE = 473200
ALL_RATES = {**RATES, 'valid_per_cpu_second': ('cpu_ms', 1000)}


def account(row, meta):
    """The fixture spends 120 input and 90 output tokens even on late work."""
    budget = meta['budget']
    used = row['spent'] + 1  # One independently checked preparation request.
    require(budget['agent'] == 'order_service_patcher_agent'
            and budget['model_calls_used'] == used
            and budget['global_model_calls'] == {'limit': 1000, 'used': used}
            and budget['max_tokens'] == 200_000
            and budget['tokens_used'] == 210 * used
            and budget['input_tokens_used'] == 120 * used
            and budget['output_tokens_used'] == 90 * used
            and budget['global_output_tokens']['used'] == 210 * used
            and budget['global_output_tokens']['limit'] == 1_000_000, 'fixture settlement')
    before, after, post = [meta[k]['cpu_stat']['usage_usec'] for k in ('before', 'after', 'post')]
    require(0 <= before < after <= post, 'cgroup CPU counters')
    row.update(late=row['outcomes']['late'], slack=row['outcomes']['slack'],
               budget=row['outcomes']['budget'], late_calls=row['spent'] - row['components'],
               spent_with_prep=used, tokens=budget['tokens_used'] - 210,
               cpu_through_post_ms=post / 1000)
    require(row['late'] <= row['late_calls'] <= 3 * row['late'], 'late calls')


def audit_arm(path, policy, scenario, seed, seen, order, all_policies=False):
    row = receipts.check_arm(path, policy, scenario, seed, seen, order)
    meta = read(path/'meta.json')
    if all_policies:
        account(row, meta)
    else:
        require(row['jain'] is not None, 'zero valid jobs')
    row.update(miss=int(not row['min_rate']), no_long=int(not row['long']))
    if policy in ('balanced', 'joint2'):
        receipts.audit_feedback(path, row)
    origin = meta['origin']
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


def metrics(rows, group, policy, measure=receipts.MEASURE, rates=RATES):
    r = receipts.metrics(rows, group, policy, measure)
    groups = [[rows[b, s, policy] for s in group] for b in measure]
    items = [x for g in groups for x in g]
    r['miss'] = sum(x['miss'] for x in items)
    keys = ('jain', 'miss', 'min_rate', 'no_long', 'components', 'spent', 'cpu_ms', 'elapsed_ms')
    if 'late_calls' in items[0]:
        keys += ('late', 'late_calls', 'slack', 'budget', 'cpu_through_post_ms')
        for key in ('late', 'late_calls', 'slack', 'budget', 'spent_with_prep', 'tokens'):
            r[key] = sum(x[key] for x in items)
        r['cpu_through_post_ms_total'] = sum(x['cpu_through_post_ms'] for x in items)
    for key in keys:
        if key == 'jain' and r['jain_undefined']:
            # Never drop a zero-delivery arm or treat it as perfectly fair.
            r['jain'] = r['by_block'][key] = None
        else:
            r['by_block'][key] = [mean(x[key] for x in g) for g in groups]
    if policy in ('balanced', 'joint2'):
        errors = [e for x in items for e in x['errors']]
        r['mae'] = [mean(col) for col in zip(*errors)]
        targets = [t for x in items for t in x['targets']]
        r['target'] = [min(targets), mean(targets), max(targets)]
    r['elapsed_ms_total'] = sum(x['elapsed_ms'] for x in items)
    r['started'] = sum(x['started'] for x in items)
    for name, (key, factor) in rates.items():
        r[name] = factor*r['valid']/sum(x[key] for x in items)
        blocks = r['by_block']
        blocks[name] = [factor*v/d for v, d in zip(blocks['valid'], blocks[key])]
    for key in ('arrival_ms', 'dispatch_ms'):
        r['reap_from_'+key] = percentile(t[key] for x in items for t in x['reap'].values())
    return r


def rate_draws(table, draws, rates=RATES):
    out = {}
    for policy, row in table.items():
        b = row['by_block']
        samples = {name: [] for name in rates}
        for indices in draws:
            valid = sum(b['valid'][i] for i in indices)
            for name, (key, factor) in rates.items():
                samples[name].append(factor*valid/sum(b[key][i] for i in indices))
        out[policy] = samples
    return out


def compare(table, draws, measure=receipts.MEASURE, rates=RATES, *, samples=None):
    if samples is None:
        samples = rate_draws(table, draws, rates)
    candidate = table['joint2']
    intervals = {}
    for policy in table:
        if policy == 'joint2':
            continue
        ref = table[policy]
        result = {}
        for k, values in candidate['by_block'].items():
            if values is None or ref['by_block'][k] is None:
                result[k] = None
                continue
            pair = receipts.paired(values, ref['by_block'][k], measure)
            if k in rates:
                diffs = sorted(a-b for a, b in zip(samples['joint2'][k], samples[policy][k]))
                pair.update(delta=candidate[k]-ref[k], ci95=[diffs[249], diffs[9749]])
            result[k] = pair
        intervals[policy] = result
    return intervals


def strongest(table, samples, rates):
    """Re-select the strongest of the seven controls separately in every draw."""
    controls = [p for p in table if p != 'joint2']
    result = {}
    for key in rates:
        best = max(table[p][key] for p in controls)
        draws = zip(*(samples[p][key] for p in controls))
        diffs = sorted(value - max(refs) for value, refs in zip(samples['joint2'][key], draws))
        result[key] = dict(policies=[p for p in controls if table[p][key] == best],
                           reference=best, delta=table['joint2'][key]-best,
                           ci95=[diffs[249], diffs[9749]])
    return result


def analyze(root, base=None, *, all_policies=False):
    if all_policies:
        policies, rotation, measure, rates = ALL_POL, ALL_ORDER, ALL_MEASURE, ALL_RATES
        base = ALL_BASE if base is None else base
        require(ALL_BASE <= base <= 999909, 'reserved or invalid seed range')
    else:
        policies, rotation, measure, rates = POL, (0, 1, 3, 2), receipts.MEASURE, RATES
        base = BASE if base is None else base
    manifest = root/'RESULTS.sha256'
    receipts.verify_manifest(manifest, {'./'+str(f.relative_to(root)) for f in root.rglob('*')
                                       if f.is_file() and f != manifest})
    seen, order, rows, arms = set(), [0], {}, {}
    scenarios = list(receipts.CAP)
    for b in range(measure.stop):
        part = 'warmup' if b < 2 else 'measure'
        trace = held_out(base+b) if all_policies else None
        for s in scenarios[b%3:] + scenarios[:b%3]:
            inputs = set()
            for pos, idx in enumerate(rotation):
                policy = policies[(idx+b) % len(policies)]
                path = root/f'{part}-{s}-{b}-{pos}-{policy}'
                try:
                    raw = (path/'input.json').read_bytes()
                    inputs.add(raw)
                    tasks = json.loads(raw)['tasks']
                    if trace is None:
                        trace = tasks
                    require(tasks == trace, 'trace drift')
                    row = audit_arm(path, policy, s, base+b, seen, order, all_policies)
                except Exception as err:
                    raise ValueError(path) from err
                rows[b, s, policy] = arms[path.name] = row
            require(len(inputs) == 1, 'input mismatch')
    require(len(seen) == len(rows) == measure.stop * len(scenarios) * len(policies) and
            set(arms) == {p.name for p in root.iterdir() if p.is_dir()}, 'matrix')
    rng = random.Random(20261213)
    n = len(measure)
    draws = [rng.choices(range(n), k=n) for _ in range(10000)]
    summary, intervals, best = {}, {}, {}
    for label in [*scenarios, 'pooled']:
        group = scenarios if label == 'pooled' else [label]
        table = {p: metrics(rows, group, p, measure, rates) for p in policies}
        summary[label] = table
        samples = rate_draws(table, draws, rates)
        intervals[label] = compare(table, draws, measure, rates, samples=samples)
        if all_policies:
            best[label] = strongest(table, samples, rates)
    result = dict(metrics=summary, intervals=intervals, arms=arms,
                  seeds=[base+b for b in measure], capacities=receipts.CAP,
                  comparison='joint2 minus baseline, 10000 paired seed draws, wins count positive deltas',
                  rates='total valid over summed arm wall time or measured calls, excluding preparation',
                  latency='nearest rank through reap, all started bundles including late, in ms')
    if all_policies:
        result.update(strongest=best, scored=False,
                      rates='ratio of totals, wall and parent cgroup CPU seconds or 100 settled calls, '
                            'including late work, excluding preparation',
                      costs='spent and tokens exclude one preparation per arm. cpu_through_post_ms '
                            'includes setup and preparation through the post-server cgroup snapshot',
                      method='descriptive 95% intervals, no multiplicity adjustment. Strongest control '
                             'reselected per rate and draw. All scenarios kept together per seed')
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('matrix', type=Path)
    parser.add_argument('--all-policies', action='store_true', help='audit joint2-all, default seed 473200')
    parser.add_argument('--base', '--seed-base', type=int)
    args = parser.parse_args()
    print(json.dumps(analyze(args.matrix, args.base, all_policies=args.all_policies),
                     indent=2, allow_nan=False))
