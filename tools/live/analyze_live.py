"""Check typed receipts without network access. No prompts, responses or upstream credentials required."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import random
from statistics import median

from release_workload import dataset
from runtime_probe import digest, pack, require

FIELDS = ('prompt', 'completion', 'total', 'cached', 'reasoning')
MODES = ('full', 'indexed')


def read(path):
    return json.loads(path.read_bytes())


def stats(values):
    if not values:
        return None
    data = sorted(values)
    return dict(n=len(data), p50=data[math.ceil(len(data)*.5)-1], p95=data[math.ceil(len(data)*.95)-1],
                sum=sum(data))


def check_receipts(row, seen):
    target, chunks, truth, expected = dataset(row['seed'])
    require(row['corpus'] == digest(pack([target, chunks])), 'corpus')
    calls = row['receipts']
    logs = row['syscalls']
    require(len(logs) == len({x['id'] for x in logs}), 'syscall collision')
    queries = [x for x in logs if x['target'] == 'llm']
    require(len(calls) == len(queries) <= row['stages'], 'call count')
    for q, r in zip(queries, calls):
        require(q['agent'] == r['agent'] and r['max_tokens'] == 768, 'profile')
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
        require(row['published'] == 16 and ((row['mode'] == 'full' and row['fetched'] == 16) or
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
    if 'history' in check:
        require(len(check['history']) == len(logs), 'history length')
        for src, trace in zip(logs, check['history']):
            require(src['id'] == trace['id'] and src['status'] == trace['status_code']
                    and src['agent'] == trace['agent_name'] and src['target'] == trace['target'].lower()
                    and (src['status'] != 200 or trace['finished'] and src['finished']), 'tracker')


def paired(roots):
    rows, seen, unchecked = {}, set(), []
    binary = read(roots[0] / 'plan.json')['binaries']
    missing_final = []
    for root in roots:
        plan = read(root/'plan.json')
        require(plan['binaries'] == binary and plan['retries'] == 0 and plan['max_tokens'] == 768
                and plan['reasoning_effort'] == 'low' and plan['limits'] == {
                    'cpu.max': '200000 100000', 'memory.max': '1073741824', 'memory.swap.max': '0'}, 'limits')
        session = []
        for path in sorted(root.glob('8*-*.json')):
            row = read(path)
            key = (row['seed'], row['mode'])
            position = (int(row['mode'] == 'indexed') + row['seed']) % 2
            require(key not in rows and path.name == f"{row['seed']}-{position}-{row['mode']}.json"
                    and row['stages'] == 2, 'pairing')
            check_receipts(row, seen)
            rows[key] = row
            session.append(row)
            check = root/('check-'+path.name)
            if check.exists():
                check_ledger(read(check), session, row['syscalls'])
            else:
                require(not row['verified'], 'missing ledger')
                unchecked.append(key)
        if not (root/'final.json').is_file():
            missing_final.append(root.name)
        else:
            final = read(root/'final.json')
            check_ledger(final, session, [])
            require(final['requests'] == sum(len(r['receipts']) for r in session)
                    <= plan['request_limit'], 'request count')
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
