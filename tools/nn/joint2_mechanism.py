"""NN-only offline replay. Run under diagnostic/probe.lock, outside the evidence tree.

python3 -B tools/nn/joint2_mechanism.py MATRIX [--all-policies] [--base SEED]
No daemon, model, ZIP execution, or new orders. The checked matrix is read only.
Each intervention uses the actual pre-choice state, never a simulated trajectory.
"""
import argparse
from functools import lru_cache
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from dispatch_receipts import digest, read, require
import joint2_audit as audit

ROOT = Path(__file__).resolve().parents[2]
SCHED = Path('rust/crates/aios-scheduler/src')
LEDGER = Path('rust/crates/aios-web/src/bin/aiosd/bundle_dispatch.rs')
EXACT_LIMIT = 6
# Each patch applies independently to the verified original selector. Fail on
# source drift rather than inadvertently comparing two identical executables.
PATCHES = {
    'no_risk': [('utility += weight * (coverage + long - c.cost) - risk;',
                 'utility += weight * (coverage + long - c.cost);')],
    'no_credit': [('credit: plan.credit.get(&j.tenant).copied().unwrap_or_default(),',
                   'credit: 0.0,'),
                  ('let coverage = 1.0 / (1.0 + c.credit + prior as f64);',
                   'let coverage = 1.0;')],
    'no_long': [('long_due: plan.long_credit\n'
                 '            < plan.target * capacity[2].saturating_sub(free[2]).max(1) as f64,',
                 'long_due: false,')],
    'no_price': [('cost: work + j.calls as f64 * price[2],', 'cost: 0.0,')],
    'single_order': [('let orders = [urgent, cost, edf, cheap, latest, catch_up];',
                      'let orders = [urgent];')],
    'no_swaps': [('for &first in &anchors {',
                  'for &first in &anchors {\n'
                  '    if queue.iter().find(|&&i| fits(w[i].job, self.free)) != Some(&first) '
                  '{ continue; }')],
    'no_count': [('((served.len(), utility), batch)', '((0, utility), batch)')],
    'no_releases': [('releases: running\n', 'releases: running[..0]\n')],
}
VARIANTS = (*PATCHES, 'no_online')
MEANING = {
    'no_risk': 'Drop only the 15% slack penalty.',
    'no_credit': 'Remove tenant history and within-projection diminishing returns. Keep unit reward.',
    'no_long': 'Disable both the long-job bonus and long-debt catch-up ordering.',
    'no_price': 'Zero all candidate costs in sorting and utility. Keep the pressure-based long target.',
    'single_order': 'Use the urgency-adjusted cost order alone with its own first feasible job.',
    'no_swaps': 'Keep six orders, each with only its own first feasible job.',
    'no_count': 'Compare secondary utility alone, removing the projected-count primary key.',
    'no_releases': 'Hold currently active CPU and memory throughout projections. Never refund calls.',
    'no_online': 'Zero only the two duration residuals for this decision. Retain cold priors and flights.',
}

# These accessors are appended only to the private build copy. No public API.
ACCESSORS = """
impl Feedback {
    pub(crate) fn replay_releases(&self, now: u64) -> Vec<(u64, u64, u64)> {
        self.active.values().map(|f| (f.remaining(now), f.cpu, f.memory)).collect()
    }
    pub(crate) fn reset_replay_correction(&mut self) {
        self.correction = [0.0; 2];
    }
}
"""
MAIN = """#![forbid(unsafe_code)]
#![allow(dead_code, unused_variables)]
type Selector = fn(u64, &[dispatch::Job], dispatch::Resources, dispatch::Resources,
                   &balanced::Plan, &[(u64, u64, u64)]) -> Vec<String>;
fn main() { ledger::replay(); }
"""


def source_check(matrix):
    entries = dict(line.split('  ', 1)[::-1] for line in (matrix/'source.sha256').read_text().splitlines())
    paths = [LEDGER, *(SCHED/(name+'.rs') for name in ('dispatch', 'balanced', 'joint2', 'adaptive'))]
    hashes = {}
    for path in paths:
        raw = (ROOT/path).read_bytes()
        expected = entries.get('./'+str(path))
        if path == LEDGER:
            # The later standalone client exposes serve() to its parent module.
            # Restore the old visibility only if every byte then matches its seal.
            if digest(raw) != expected:
                raw = raw.replace(b'pub(super) fn serve(', b'fn serve(', 1)
            ledger = raw.decode()
        actual = digest(raw)
        require(expected == actual, f'{path}: not the measured source')
        hashes[str(path)] = actual
    return hashes, ledger


def compile_replay(work, ledger):
    src = ROOT/'rust'
    for name in ('Cargo.lock', 'Cargo.toml'):
        shutil.copyfile(src/name, work/name)
    shutil.copytree(src/'.cargo', work/'.cargo')
    shutil.copytree(src/'crates', work/'crates')
    (work/'vendor').symlink_to(src/'vendor', target_is_directory=True)
    directory = work/SCHED.relative_to('rust')/'bin'
    parts = directory/'parts'
    parts.mkdir(parents=True)
    require(ledger.count('use aios_scheduler::') == 2, 'ledger imports')
    # Resolve the same modules locally so the probe can use crate-private selectors.
    (parts/'ledger.rs').write_text(ledger.replace('use aios_scheduler::', 'use crate::')
                                   + '\n' + Path(__file__).with_suffix('.rs').read_text())
    (parts/'balanced.rs').write_text((directory.parent/'balanced.rs').read_text() + ACCESSORS)
    main = MAIN
    for module in ('adaptive', 'dispatch', 'joint2'):
        main += f'#[path = "../{module}.rs"] mod {module};\n'
    main += '#[path = "parts/balanced.rs"] mod balanced;\n'
    main += '#[path = "parts/ledger.rs"] mod ledger;\n'
    original = (ROOT/SCHED/'joint2.rs').read_text()
    variant_hashes = {}
    for module, patches in PATCHES.items():
        text = original
        for old, new in patches:
            require(text.count(old) == 1, f'{module}: expected exactly one patch location')
            text = text.replace(old, new)
        (parts/f'{module}.rs').write_text(text)
        variant_hashes[module] = digest(text.encode())
        main += f'#[path = "parts/{module}.rs"] mod {module};\n'
    main += 'const VARIANTS: &[(&str, Selector)] = &[\n'
    main += ''.join(f'    ("{name}", {name}::select),\n' for name in PATCHES)
    (directory/'joint2_mechanism.rs').write_text(main + '];\n')
    env = dict(os.environ, CARGO_NET_OFFLINE='true', CARGO_TARGET_DIR=str(work/'target'),
               CARGO_INCREMENTAL='0', CARGO_PROFILE_DEV_DEBUG='0')
    command = ['cargo', 'build', '--offline', '--locked', '-j', '1', '-p', 'aios-scheduler',
               '--bin', 'joint2_mechanism']
    subprocess.run(command, cwd=work, env=env, check=True)
    binary = work/'target/debug/joint2_mechanism'
    return binary, dict(command=command, selector_variants_sha256=variant_hashes,
                        binary_sha256=digest(binary.read_bytes()),
                        cargo_lock_sha256=digest((work/'Cargo.lock').read_bytes()),
                        rustc=subprocess.check_output(['rustc', '-Vv'], cwd=work, text=True).strip())


def frames(path, tasks, events):
    # Recover only reports visible at each recorded decision, in ledger order.
    done = read(path/'finished.json')
    origin = read(path/'meta.json')['origin']
    active = set()
    inputs = []
    for event in events:
        running = set(event['running'])
        require(running <= active, 'unexpected running job')
        reports = {}
        for key in sorted(active-running):
            row = done[key]
            result = row['result']
            reports[key] = dict(end_ns=row['end_ns']-origin,
                                verified=result['verified'] and result['intact'])
        inputs.append(dict(now=event['now'], ready=[tasks[k] for k in event['ready']],
                           running=event['running'], reports=reports))
        active = running | set(event['take'])
    require(not active, 'undrained arm')
    return inputs


def exact(tasks, event, releases, choices, capacity):
    """Maximum predicted completions of visible eligible jobs with fixed estimates.

    With all jobs available now, a start between releases can be shifted left
    to now or the preceding release without harming later feasibility. Branch
    on each possible start and on waiting, even if a feasible job could start.
    In-flight jobs consume slots until their predicted releases, but do not
    count toward the objective. Their calls are already absent from free.
    """
    now = event['now']
    estimates = event['native']['plan']['estimates']
    pending = tuple(sorted(estimates))
    busy = tuple(sorted((now+d, c, m) for d, c, m in releases))
    calls = event['free'][2]

    def available(active):
        return tuple(capacity[i]-sum(j[i+1] for j in active) for i in range(2))

    require(available(busy) == tuple(event['free'][:2]), 'in-flight release accounting')

    def add(clock, active, key):
        j = tasks[key]
        return tuple(sorted((*active, (clock+estimates[key], j['cpu'], j['memory']))))

    def wait(left, active, budget):
        if not active:
            return ()
        t = active[0][0]
        return solve(t, left, tuple(x for x in active if x[0] > t), budget)

    @lru_cache(None)
    def solve(clock, left, active, budget):
        if not left or not budget:
            return ()
        best = wait(left, active, budget)
        cpu, memory = available(active)
        for key in left:
            j = tasks[key]
            if (j['cpu'] > cpu or j['memory'] > memory or j['calls'] > budget
                    or clock + max(j['duration'], estimates[key]) > j['deadline']):
                continue
            rest = solve(clock, tuple(k for k in left if k != key),
                         add(clock, active, key), budget-j['calls'])
            if 1 + len(rest) > len(best):
                best = ((clock, key), *rest)
        return best

    witness = solve(now, pending, busy, calls)
    forced = {}
    for name, take in choices.items():
        active, budget, count = busy, calls, 0
        for key in take:
            active = add(now, active, key)
            budget -= tasks[key]['calls']
            # Predicted-late backfill still occupies both resources and spends calls.
            count += int(now+estimates[key] <= tasks[key]['deadline'])
        left = tuple(k for k in pending if k not in take)
        forced[name] = count + len(wait(left, active, budget))
        require(forced[name] <= len(witness), 'impossible forced upper bound')
    states = solve.cache_info().currsize
    solve.cache_clear()
    return dict(optimum=len(witness), witness=witness, forced=forced, explored_states=states)


def check_oracle():
    # Waiting for a running job can save two deadlines. Its release must not
    # create new model budget. There is no need to run a model for this check.
    jobs = {'a': dict(cpu=1, memory=1, calls=1, duration=50, deadline=100),
            'b': dict(cpu=2, memory=2, calls=1, duration=10, deadline=20)}
    event = dict(now=0, free=[1, 1, 2], native=dict(plan=dict(estimates={'a': 50, 'b': 10})))
    values = exact(jobs, event, [(10, 1, 1)], {'start': ['a'], 'wait': []}, [2, 2, 3])
    require(values['optimum'] == 2 and values['forced'] == {'start': 1, 'wait': 2},
            'oracle missed voluntary waiting')
    event['free'][2] = 1
    require(exact(jobs, event, [(10, 1, 1)], {}, [2, 2, 3])['optimum'] == 1, 'refunded calls')


def decision(tasks, event, result, cap):
    native = event['native']
    for key in ('take', 'free', 'long_calls', 'plan'):
        require(result[key] == native[key], f'production replay disagrees on {key}')
    variants = result['variants']
    require(set(variants) == set(VARIANTS), 'incomplete interventions')
    free = event['free']
    keys = native['plan']['estimates']
    launchable = [k for k in keys if tasks[k]['cpu'] <= free[0] and tasks[k]['memory'] <= free[1]]
    choices = dict(full=event['take'], **variants)
    costs = {}
    for name, take in choices.items():
        require(len(set(take)) == len(take) and set(take) <= set(launchable), 'invalid choice')
        cost = [sum(tasks[k][resource] for k in take) for resource in ('cpu', 'memory', 'calls')]
        require(all(d <= f for d, f in zip(cost, free)), 'overcommit')
        costs[name] = cost[2]
    changed = {k: v for k, v in variants.items() if v != event['take']}
    row = dict(now=event['now'], take=event['take'], launchable=len(launchable),
               eligible=len(keys), changed=changed,
               call_deltas={k: costs[k]-costs['full'] for k in changed})
    if len(launchable) >= 2 and len(keys) <= EXACT_LIMIT:
        row['exact'] = exact(tasks, event, result['releases'], choices, cap)
    return row


def summarize(rows):
    checked = [r['exact'] for r in rows if 'exact' in r]
    counts = {}
    for name in VARIANTS:
        changes = [r for r in rows if name in r['changed']]
        swaps = [r for r in changes if set(r['take']) != set(r['changed'][name])]
        counts[name] = dict(
            changed=len(changes), set_changed=len(swaps), order_only=len(changes)-len(swaps),
            first_changed=sum(r['take'][:1] != r['changed'][name][:1] for r in changes),
            new_starts=sum(len(set(r['changed'][name])-set(r['take'])) for r in swaps),
            dropped_starts=sum(len(set(r['take'])-set(r['changed'][name])) for r in swaps),
            call_delta_on_same_states=sum(r['call_deltas'][name] for r in swaps))
    gaps = {}
    for name in ('full', *VARIANTS):
        differences = [x['optimum']-x['forced'][name] for x in checked]
        gaps[name] = dict(attainable=differences.count(0), gap_sum=sum(differences),
                          max_gap=max(differences, default=None),
                          better_than_full=sum(x['forced'][name] > x['forced']['full'] for x in checked),
                          worse_than_full=sum(x['forced'][name] < x['forced']['full'] for x in checked))
    return dict(events=len(rows), decisions_with_starts=sum(bool(r['take']) for r in rows),
                contested=sum(r['launchable'] >= 2 for r in rows), variants=counts,
                exact=dict(states=len(checked), comparisons=gaps))


def example(path, index, row, tasks, event, result, cap):
    plan = event['native']['plan']
    spent = cap[2]-event['free'][2]
    # All NN windows have at most 24 jobs, below the selector's 32-job cut.
    window = {k: d for k, d in plan['estimates'].items() if event['now']+d <= tasks[k]['deadline']}
    work = [sum(tasks[k][key]*d for k, d in window.items()) for key in ('cpu', 'memory')]
    work.append(sum(tasks[k]['calls'] for k in window))
    norm = max(1e-9, sum(p*p for p in plan['pressure']))
    price = [p*p*len(window)/(norm*max(total, 1)) for p, total in zip(plan['pressure'], work)]
    considered = []
    for k, predicted in plan['estimates'].items():
        j = tasks[k]
        remaining = j['deadline']-event['now']
        cost = predicted*(j['cpu']*price[0]+j['memory']*price[1]) + j['calls']*price[2]
        considered.append(dict(**j, estimate_ms=predicted, slack_ms=remaining-predicted,
                               cold_ms=result['cold_estimates'][k],
                               projected_cost=cost if k in window else None,
                               first_coverage=1/(1+plan['credit'].get(j['tenant'], 0)),
                               launch_fits=j['cpu'] <= event['free'][0] and j['memory'] <= event['free'][1],
                               risk_if_projected_now=max(0., 1.-(remaining-predicted)/predicted/.15)
                               if remaining >= predicted else None))
    return dict(arm=path, event_index=index, free=event['free'], capacity=cap, decision=row,
                releases_ms_cpu_mib=result['releases'], candidates=considered,
                credit=plan['credit'], pressure=plan['pressure'], long_credit=plan['long_credit'],
                target=plan['target'], long_due=plan['long_credit'] < plan['target']*max(1, spent))


def analyze(matrix, base, all_policies):
    require(digest(subprocess.check_output(['hostname'])) ==
            'a1cb001bd2e442ee76d807f9bc45a34423c5e2e0e4283702ee5cc6964a48478e'
            and subprocess.check_output(['id', '-un']).strip() == b'aiosqa', 'verified NN only')
    check_oracle()
    seal = digest((matrix/'RESULTS.sha256').read_bytes())
    # Use the original matrix audit for ZIP checks, settlements, resource limits,
    # cross-arm input identity, event order and the complete denominator.
    audited = audit.analyze(matrix, base, all_policies=all_policies)
    seeds = audited['seeds']
    sources, ledger = source_check(matrix)
    inputs, streams = {}, {}
    for name, row in audited['arms'].items():
        if row['policy'] != 'joint2':
            continue
        path = matrix/name
        data = read(path/'input.json')
        tasks = {j['id']: j for j in data['tasks']}
        events = read(path/'events.json')
        streams[name] = tasks, events, row['scenario'], row['seed']
        inputs[name] = dict(capacity=data['capacity'], frames=frames(path, tasks, events))
    require(len(inputs) == (len(seeds)+2)*len(audited['capacities']), 'missing Joint 2.0 arm')
    with tempfile.TemporaryDirectory(prefix='joint2-replay-') as td:
        binary, build = compile_replay(Path(td), ledger)
        build['workspace_ledger_sha256'] = digest((ROOT/LEDGER).read_bytes())
        replayed = json.loads(subprocess.check_output([str(binary)], cwd=td,
                                                      input=json.dumps(inputs).encode()))
    require(replayed.keys() == streams.keys(), 'arm mismatch')
    warmup, measured, examples, arms = [], [], {}, {}
    by_scenario = {s: [] for s in audited['capacities']}
    by_seed = {seed: [] for seed in seeds}
    for name, (tasks, events, scenario, seed) in streams.items():
        cap = inputs[name]['capacity']
        results = replayed[name]
        require(len(results) == len(events), f'{name}: missing event')
        rows = []
        for i, (event, result) in enumerate(zip(events, results)):
            try:
                row = decision(tasks, event, result, cap)
            except Exception as exc:
                raise ValueError(f'{name}: event {i}') from exc
            rows.append(row)
            if seed not in by_seed:
                continue
            witnesses = [k for k, v in row['changed'].items() if set(v) != set(row['take'])]
            if 'exact' in row:
                bound = row['exact']
                if bound['forced']['full'] < bound['optimum']:
                    witnesses.append('full_gap')
                if bound['forced']['single_order'] < bound['forced']['full']:
                    witnesses.append('multi_order_advantage')
            for key in witnesses:
                if key not in examples:
                    examples[key] = example(name, i, row, tasks, event, result, cap)
        arms[name] = dict(seed=seed, scenario=scenario, measured=seed in by_seed,
                          summary=summarize(rows), decisions=rows)
        if seed in by_seed:
            measured.extend(rows)
            by_scenario[scenario].extend(rows)
            by_seed[seed].extend(rows)
        else:
            warmup.extend(rows)
    require(digest((matrix/'RESULTS.sha256').read_bytes()) == seal, 'matrix manifest changed')
    return dict(
        scored=False, commit=(matrix/'commit').read_text().strip(), results_sha256=seal,
        measured_source_sha256=sources, build=build,
        probe_sha256={p.name: digest(p.read_bytes()) for p in
                      (Path(__file__), Path(__file__).with_suffix('.rs'))},
        observed_plan_and_batch_matches=len(measured)+len(warmup),
        scope='Original Joint 2.0 states only. No counterfactual is fed back. Changes are not '
              'realized throughput, fairness, model spend or causal end-to-end improvements.',
        definitions={
            'contested': 'At least two individually startable jobs under raw gates and current free resources.',
            'changed': 'Ordered launch list differs. set_changed excludes order-only changes.',
            'call_delta_on_same_states': 'Alternative minus observed calls at current decisions only.',
            'exact': f'Contested states with at most {EXACT_LIMIT} budget- and raw-time-eligible jobs. '
                     'Freeze observed estimates and predicted releases, no new arrivals. '
                     'Enumerate starts and waiting to releases. Count only new predicted on-time jobs. '
                     'Each fixed first batch is followed by its best continuation. '
                     'Attainable counts states where that continuation reaches the unrestricted optimum. '
                     'Repeated snapshots overlap and gaps must not be added to measured completions.',
            'examples': 'First measured set change per intervention and first witnesses of the named '
                        'oracle comparisons. Zero-based indexes into the original events.json.',
        },
        interventions=MEANING, measured=summarize(measured), warmup=summarize(warmup),
        by_scenario={s: summarize(rows) for s, rows in by_scenario.items()},
        by_seed={s: summarize(rows) for s, rows in by_seed.items()},
        examples=examples, arms=arms)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('matrix', type=Path)
    parser.add_argument('--all-policies', action='store_true', help='eight-policy joint2-all matrix')
    parser.add_argument('--base', type=int)
    args = parser.parse_args()
    print(json.dumps(analyze(args.matrix, args.base, args.all_policies), indent=2, allow_nan=False))
