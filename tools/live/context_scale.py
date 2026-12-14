"""Size sensitivity of real model input. Keep the release and its referenced records unchanged."""
import argparse
from functools import partial
import json
from pathlib import Path
import random
from statistics import mean

from analyze_live import check_ledger, check_receipts, metrics, paired_measure
from release_workload import audit, dataset
from runtime_probe import require

SIZES = (4, 12, 36)
SEEDS = range(8800, 8806)
REQUESTS = len(SIZES) * len(SEEDS) * 2


def scaled(size, seed):
    target, chunks, truth, answer = dataset(seed)
    rng = random.Random(seed + 718208)
    if size < 12:
        keep = [x for x in chunks if x[0]['type'] == 'build' and x[0]['service'] != target][:size-1]
        chunks = [x for x in chunks if x[0]['type'] == 'policy' or x[0]['service'] == target or x in keep]
    for i in range(12, size):
        release = rng.randrange(30, 120)
        extra = [dict(type='build', service=f'extra-{i}', revision=j, rule=f'rule-{rng.randrange(4)}',
                      digest=f'{rng.getrandbits(40):010x}', east=rng.randrange(1,18), west=rng.randrange(1,14))
                 for j in (release-1, release)]
        rng.shuffle(extra)
        chunks.insert(rng.randrange(len(chunks)+1), extra)
    require(len(chunks) == size + 4, 'size')
    return target, chunks, truth, answer


def design():
    for i, seed in enumerate(SEEDS):
        order = SIZES[i%3:] + SIZES[:i%3]
        if i >= 3:
            order = order[::-1]
        for size in order:
            for mode in (('full','indexed') if i%2 == 0 else ('indexed','full')):
                yield f'{seed}-{size}-{mode}', seed, size, mode


def campaign(args, rt, upstream):
    from campaign import meter, reconcile, write
    receipts = []
    for n,(name, seed, size, mode) in enumerate(design(), 1):
        row = audit(rt, seed, mode, 1, f's{size}-', corpus=partial(scaled,size))
        write(args.out, name, row)
        receipts.extend(row['receipts'])
        print(name, row['verified'], [x.get('prompt') for x in row['receipts']], flush=True)
        write(args.out, 'check-'+name, reconcile(rt, row['syscalls'], receipts, upstream))
        require(all(r.get('http') not in (401,403) for r in row['receipts']), 'auth')
        if n%6 == 0:
            meter(args.out, str(seed), upstream)


def analyze(root):
    def read(name):
        return json.loads((root/(name+'.json')).read_bytes())

    plan = read('plan')
    require(plan['phase'] == 'scale' and plan['request_limit'] == REQUESTS and not plan['retries'], 'plan')
    seen, records, session = set(), {}, []
    for name, seed, size, mode in design():
        row = read(name)
        require((seed, mode, 1) == (row['seed'],row['mode'],row['stages']), 'arm')
        check_receipts(row, seen, corpus=partial(scaled,size), groups=size+4)
        session.append(row)
        check_ledger(read('check-'+name), session, row['syscalls'])
        records[seed,size,mode] = row
    check_ledger(read('final'), session, [])
    for seed in SEEDS:
        for field in ('view_hash', 'prompt_hash'):
            hashes = {r['receipts'][0][field] if field == 'prompt_hash' else r[field]
                      for size in SIZES for r in [records[seed,size,'indexed']]}
            require(len(hashes) == 1, 'changed indexed payload')
        require(len({r['artifact'] for size in SIZES for mode in ('full','indexed')
                     for r in [records[seed,size,mode]] if r['verified']}) <= 1, 'output drift')
    summary = {}
    for size in SIZES:
        groups = {m: [records[s,size,m] for s in SEEDS] for m in ('full','indexed')}
        billed = [(a,b) for a,b in zip(*groups.values())
                  if all(r['receipts'] and r['receipts'][0].get('verified_receipt') for r in (a,b))]
        pairs = [(a,b) for a,b in zip(*groups.values()) if a['verified'] and b['verified']]
        def prompt(row):
            return row['receipts'][0]['prompt']
        summary[size] = dict(arms={k: metrics(v) for k,v in groups.items()},
                             billed_prompt_mean=[mean(prompt(ab[i]) for ab in billed) for i in (0,1)] if billed else None,
                             billed_prompt_saving=paired_measure(billed, prompt),
                             paired_prompt_mean=[mean(prompt(ab[i]) for ab in pairs) for i in (0,1)] if pairs else None,
                             paired_prompt_saving=paired_measure(pairs, prompt))
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Verify completed live size experiment, offline only')
    parser.add_argument('root', type=Path)
    print(json.dumps(analyze(parser.parse_args().root), indent=2, allow_nan=False))
