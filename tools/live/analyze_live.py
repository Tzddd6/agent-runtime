"""Check typed receipts without network access. No prompts, responses or upstream credentials required."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import random
from statistics import median

from release_workload import dataset
from runtime_probe import digest, pack, require

FIELDS = ('prompt', 'completion', 'total', 'cached', 'reasoning')
MODES = ('full', 'indexed')
PAIR_SEEDS = {'preflight': (8599,), 'paired': range(8600, 8610), 'replication': range(8610, 8620)}
FIRST = '8600-0-full.json'
CGROUP_LIMITS = {'cpu.max': '200000 100000', 'memory.max': '1073741824', 'memory.swap.max': '0'}


def read(path):
    return json.loads(path.read_bytes())


def stats(values):
    if not values:
        return None
    data = sorted(values)
    return dict(n=len(data), p50=data[math.ceil(len(data)*.5)-1], p95=data[math.ceil(len(data)*.95)-1],
                sum=sum(data))


def check_receipts(row, seen, *, corpus=dataset, groups=16):
    target, chunks, truth, expected = corpus(row['seed'])
    require(row['corpus'] == digest(pack([target, chunks])), 'corpus')
    calls = row['receipts']
    logs = row['syscalls']
    require(len(logs) == len({x['id'] for x in logs}), 'syscall collision')
    queries = [x for x in logs if x['target'] == 'llm']
    require(type(row['verified']) is bool and len(calls) == len(queries) <= row['stages'], 'call count')
    for q, r, role in zip(queries, calls, ('extractor', 'reviewer', 'approver')):
        require(q['agent'] == r['agent'] == role and r['max_tokens'] == 768, 'profile')
        if r.get('verified_receipt'):
            require(q['status'] == r['http'] == 200 and r['relay'] and r['model_match']
                    and r['id_hash'] not in seen and r['finish'] == 'stop'
                    and r['total'] == r['prompt'] + r['completion']
                    and 0 < r['completion'] <= 768 and r['prompt'] > 0, 'proof')
            seen.add(r['id_hash'])
    if row['verified']:
        require(len(calls) == row['stages'] and all(r.get('verified_receipt') for r in calls)
                and all(row[k] for k in ('denied', 'tool', 'readback', 'handoff'))
                and row['artifact'] == digest(pack(expected if row['stages'] >= 2 else truth)), 'oracle')
        require(sum(x['status'] == 403 and x['target'] == 'memory' for x in logs) == 1
                and sum(x['status'] != 200 for x in logs) == 1 and
                [x['target'] for x in logs if x['target'] in ('tool', 'storage')]
                == ['tool', 'storage', 'storage'], 'subsystem')
        require(row['published'] == groups and ((row['mode'] == 'full' and row['fetched'] == groups) or
                (row['mode'] == 'indexed' and 1 <= row['fetched'] <= 3)), 'view')
    return calls


def metrics(rows):
    rows = list(rows)
    records = [r for row in rows for r in row['receipts']]
    ok = [r for r in records if r.get('verified_receipt')]
    q = [x for row in rows for x in row['syscalls'] if x['target'] == 'llm']
    return dict(offered=len(rows), valid=sum(row['verified'] for row in rows),
                failed=[(row['seed'], row['failed_phase']) for row in rows if not row['verified']],
                acl_denied=sum(bool(x.get('denied')) for x in rows),
                handoffs=sum(bool(x.get('handoff')) for x in rows),
                tools=sum(bool(x.get('tool')) for x in rows), readbacks=sum(bool(x.get('readback')) for x in rows),
                calls=len(records), upstream_http=dict(Counter(str(x.get('http')) for x in records)),
                successful_receipts=len(ok), **{f: stats([r[f] for r in ok if r.get(f) is not None]) for f in FIELDS},
                first_prompt=stats([r['prompt'] for r in ok if r['agent'] == 'extractor']),
                wall_ms=stats([r['wall_ms'] for r in rows]), llm_query_ms=stats([x['wall'] for x in q]),
                upstream_ms=stats([r['upstream_ms'] for r in records if 'upstream_ms' in r]),
                wait_ms=stats([r['wait'] for r in q]), context_bytes=stats([r['context_bytes'] for r in rows]),
                preparation_ms=stats([r['prepare_ms'] for r in rows]),
                non_llm_ms=stats([r['wall_ms'] - sum(x['wall'] for x in r['syscalls']
                                      if x['target'] == 'llm') for r in rows]),
                syscall_request_bytes=stats([sum(x['request_bytes'] for x in row['syscalls']) for row in rows]))


def paired_measure(pairs, fn, ratio=True):
    table = [(fn(a), fn(b)) for a, b in pairs]
    if not table:
        return None

    def effect(data):
        a, b = zip(*data)
        if ratio:
            return 100 * (1 - sum(b) / sum(a))
        return median(y-x for x, y in data)

    rng = random.Random(861031)
    draws = sorted(effect(rng.choices(table, k=len(table))) for _ in range(10000))
    return dict(n=len(table), effect=effect(table), ci95=[draws[249], draws[9749]],
                smaller=sum(b < a for a, b in table))


def check_ledger(check, rows, logs):
    status = check.get('status', check)
    all_calls = [x for r in rows for x in r['receipts']]
    require(status['enforcement'] == 'cgroup_v2' and status['used'] == len(all_calls)
            and Counter(status['agents']) == Counter(x['agent'] for x in all_calls), 'budget')
    if logs is None:  # Budget-only legacy preflight.
        return
    if logs:
        require('history' in check and len(check['history']) == len(logs), 'history length')
        for src, trace in zip(logs, check['history']):
            require(src['id'] == trace['id'] and src['status'] == trace['status_code']
                    and src['agent'] == trace['agent_name'] and src['target'] == trace['target'].lower()
                    and (src['status'] != 200 or trace['finished'] and src['finished']), 'tracker')
    else:
        require('status' in check and check.get('requests') == len(all_calls) and
                sorted(x['serial'] for x in all_calls) == list(range(1, len(all_calls)+1)), 'serial')
        ids = [log['id'] for row in rows for log in row['syscalls']]
        require(sorted(ids) == list(range(1, len(ids)+1)), 'session syscall ids')


def check_pair_plan(plan, model, binaries):
    phase = plan['phase']
    resumed = plan.get('prior') is not None
    require(phase in PAIR_SEEDS and (not resumed or phase == 'paired')
            and plan['request_limit'] == 4*len(PAIR_SEEDS[phase]) - 2*resumed
            and plan['model'] == model and plan['binaries'] == binaries and plan['retries'] == 0
            and plan['max_tokens'] == 768 and plan['reasoning_effort'] == 'low'
            and plan['limits'] == CGROUP_LIMITS, 'pair plan')


def interrupted_first(path, model, binaries, seen):
    # The original driver stopped before writing its first tracker snapshot.
    root = path.parent
    require(path.name == FIRST and {p.name for p in root.glob('*.json')} == {'plan.json', FIRST},
            'unexpected files in interrupted campaign')
    plan = read(root/'plan.json')
    check_pair_plan(plan, model, binaries)
    require(plan['phase'] == 'paired' and plan.get('prior') is None, 'first plan')
    raw = path.read_bytes()
    row = json.loads(raw)
    require((row['seed'], row['mode'], row['stages']) == (8600, 'full', 2)
            and not row['verified'] and row['failed_phase'] == 'review', 'first arm')
    calls = check_receipts(row, seen)
    require([(x['serial'], x['http']) for x in calls] == [(1, 200), (2, 503)]
            and calls[0].get('verified_receipt') and calls[1]['relay']
            and [x['status'] for x in row['syscalls'] if x['target'] == 'llm'] == [200, 503],
            'unreconciled first arm')
    return row, hashlib.sha256(raw).hexdigest()


def paired(roots):
    rows, seen, unchecked = {}, set(), []
    reference = read(roots[0]/'plan.json')
    prior = interrupted = None
    missing_final = []
    for root in roots:
        plan = read(root/'plan.json')
        check_pair_plan(plan, reference['model'], reference['binaries'])
        phase = plan['phase']
        require(phase != 'preflight' or len(roots) == 1, 'preflight is separate')
        if not (root/'final.json').is_file():
            require(phase == 'paired' and (8600, 'full') not in rows, 'missing final')
            row, interrupted = interrupted_first(root/FIRST, plan['model'], plan['binaries'], seen)
            rows[8600, 'full'] = row
            unchecked.append((8600, 'full'))
            missing_final.append(root.name)
            continue
        expected = {f'{seed}-{(i+seed)%2}-{mode}.json': (seed, mode) for seed in PAIR_SEEDS[phase]
                    for i, mode in enumerate(MODES)}
        if plan.get('prior') is not None:
            prior = plan['prior']
            del expected[FIRST]
        require({p.name for p in root.glob('[0-9]*.json')} == expected.keys() and
                {p.name for p in root.glob('check-*.json')} == {'check-'+name for name in expected},
                'incomplete phase')
        session = []
        for name, key in sorted(expected.items()):
            row = read(root/name)
            require(key not in rows and (row['seed'], row['mode']) == key and row['stages'] == 2, 'pairing')
            check_receipts(row, seen)
            rows[key] = row
            session.append(row)
            check = read(root/('check-'+name))
            # Legacy preflight persisted a bare budget snapshot, with no tracker history.
            legacy = phase == 'preflight' and 'prior' not in plan and set(check) == {'agents', 'enforcement', 'used'}
            check_ledger(check, session, None if legacy else row['syscalls'])
            if legacy:
                unchecked.append(key)
        final = read(root/'final.json')
        check_ledger(final, session, [])
        require(final['requests'] <= plan['request_limit'] and
                [x['serial'] for r in session for x in r['receipts']] == list(range(1, final['requests']+1)),
                'request order')
    require(prior == interrupted, 'unmatched resume digest')
    seeds = sorted(set(seed for seed, _ in rows))
    require(len(seeds) > 0 and len(rows) == len(seeds)*2, 'incomplete pairs')
    pairs = [(rows[seed,'full'], rows[seed,'indexed']) for seed in seeds]
    valid = [(a,b) for a,b in pairs if a['verified'] and b['verified']]
    first = [(a,b) for a,b in pairs if all(r['receipts'] and r['receipts'][0].get('verified_receipt')
                                            for r in (a,b))]
    for a, b in valid:
        require(a['artifact'] == b['artifact'] and a['corpus'] == b['corpus'] and
                a['receipts'][1]['prompt_hash'] == b['receipts'][1]['prompt_hash'], 'changed review')
    effects = {k+'_saving_pct': paired_measure(valid, lambda r: sum(x[k] for x in r['receipts']))
               for k in ('total', 'prompt')}
    effects.update(first_prompt_saving_pct=paired_measure(first, lambda r: r['receipts'][0]['prompt']),
                   wall_difference_ms=paired_measure(valid, lambda r: r['wall_ms'], False),
                   request_saving_pct=paired_measure(valid, lambda r: sum(x['request_bytes'] for x in r['syscalls'])))
    for key, fn in {
        'non_llm_ms': lambda r: r['wall_ms']-sum(x['wall'] for x in r['syscalls'] if x['target']=='llm'),
        'preparation_ms': lambda r: r['prepare_ms'],
        'upstream_ms': lambda r: sum(x['upstream_ms'] for x in r['receipts']),
    }.items():
        effects[key] = paired_measure(valid, fn, False)
    return dict(seeds=seeds, all={m: metrics(rows[s,m] for s in seeds) for m in MODES},
                matched={m: metrics(ab[i] for ab in valid) for i,m in enumerate(MODES)},
                effects=effects, unchecked=unchecked, incomplete_sessions=missing_final,
                accounting='All requests include failed runs. Paired totals use jointly verified workflows. '
                           'First prompts use all pairs with two first-step receipts. Savings use ratio of sums. '
                           'Latency is median of indexed minus full. Percentile bootstrap resamples whole seeds.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('roots', nargs='+', type=Path)
    args = parser.parse_args()
    print(json.dumps(paired(args.roots), indent=2, allow_nan=False))
