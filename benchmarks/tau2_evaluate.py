"""Run the pinned upstream tau2 airline evaluator against the Rust runtime."""

import argparse
from contextlib import chdir, contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys


UPSTREAM = 'fc0055dc4e0a316c3f83133267fbd6faaa770992'
ROOT = Path(__file__).resolve().parents[1]
MODEL = 'deepseek-flash'


@contextmanager
def rust_session(binary, ledger, limit, calls):
    with subprocess.Popen(
        [binary, 'tau-session', MODEL, ledger, str(limit), str(calls)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding='utf-8',
    ) as process:
        def read():
            line = process.stdout.readline()
            if not line:
                raise RuntimeError('Rust evaluation session exited without a reply')
            return json.loads(line)

        def request(payload):
            process.stdin.write(json.dumps(payload) + '\n')
            process.stdin.flush()
            reply = read()
            if 'error' in reply:
                raise RuntimeError(reply['error'])
            return reply

        try:
            ready = read()
            if ready.get('ready') is not True:
                raise RuntimeError('Rust evaluation session did not start')
            yield request, ready['budget']
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=35)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def convert(response, seconds):
    from tau2.data_model.message import AssistantMessage, ToolCall

    calls = []
    for call in response.get('tool_calls') or []:
        function = call.get('function') or {}
        arguments = function.get('arguments', call.get('parameters', {}))
        if isinstance(arguments, str):
            arguments = json.loads(arguments)
        if not isinstance(arguments, dict):
            raise ValueError('Invalid official tool arguments')
        calls.append(ToolCall(id=call['id'], name=function.get('name', call.get('name')),
                              arguments=arguments))
    return AssistantMessage(role='assistant', content=response['response_message'] or None,
                            tool_calls=calls or None, usage=response.get('usage'),
                            generation_time_seconds=seconds)


@contextmanager
def transport(session, arm, task_number, record):
    import tau2.agent.llm_agent as agent_module
    import tau2.user.user_simulator as user_module
    from tau2.utils.llm_utils import to_litellm_messages, validate_message_history

    def generate(model, messages, tools=None, tool_choice=None, call_name=None, **kwargs):
        if model != MODEL or set(kwargs) - {'max_tokens', 'temperature', 'seed'}:
            raise ValueError('Frozen model or generation options differ from the benchmark')
        validate_message_history(messages)
        actor = {'user_simulator_response': 'simulator', 'agent_response': 'agent'}.get(call_name, 'judge')
        reply = session({'operation': 'complete', 'arm': arm, 'actor': actor,
                         'task': task_number, 'query': {
                             'model': model, 'messages': to_litellm_messages(messages),
                             'tools': [tool.openai_schema for tool in tools] if tools else None,
                             'tool_choice': tool_choice, 'max_new_tokens': kwargs.get('max_tokens', 2048),
                             'temperature': kwargs.get('temperature', 0.0), 'seed': kwargs.get('seed'),
                             'thinking': False,
                         }})
        metric = reply['record']
        record(metric)
        if metric['status'] != 'succeeded':
            raise RuntimeError('Incomplete evaluation turn')
        return convert(reply['response'], metric['seconds'])

    previous = agent_module.generate, user_module.generate
    agent_module.generate = user_module.generate = generate
    try:
        yield
    finally:
        agent_module.generate, user_module.generate = previous


def atomic_report(path, report):
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as output:
        json.dump(report, output, indent=2)
        output.flush()
        os.fsync(output.fileno())
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--official-root', type=Path, required=True)
    parser.add_argument('--runtime', type=Path, default=ROOT / 'target/release/rust-runtime')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--limit-cny', type=float)
    parser.add_argument('--max-calls', type=int, default=10000)
    parser.add_argument('--tasks', type=int, choices=range(1, 51), default=2)
    parser.add_argument('--trials', type=int, choices=range(1, 5), default=1)
    parser.add_argument('--seed', type=int, default=400)
    parser.add_argument('--run', action='store_true')
    args = parser.parse_args()
    if args.run and (args.ledger is None or args.output is None or args.limit_cny is None):
        parser.error('--run requires --ledger, --output and --limit-cny')

    official = args.official_root.resolve()
    commit = subprocess.check_output(['git', '-C', official, 'rev-parse', 'HEAD'], text=True).strip()
    if commit != UPSTREAM:
        raise ValueError('Official source revision differs from the Python benchmark')
    status = subprocess.check_output(['git', '-C', official, 'status', '--porcelain', '--', 'src', 'data'], text=True)
    if status:
        raise ValueError('Official evaluator and data must match the pinned revision')
    sys.path.insert(0, str(official / 'src'))
    os.environ['TAU2_DATA_DIR'] = str(official / 'data')
    os.environ['LITELLM_LOCAL_MODEL_COST_MAP'] = 'True'

    from tau2.data_model.message import AssistantMessage, ToolCall, ToolMessage, UserMessage
    from tau2.data_model.simulation import Results, TextRunConfig
    from tau2.data_model.tasks import RewardType
    from tau2.evaluator.evaluator import EvaluationType
    from tau2.runner.batch import run_single_task
    from tau2.runner.helpers import get_info, get_tasks
    from tau2.utils.llm_utils import to_litellm_messages, validate_message_history

    history = [UserMessage(role='user', content='fixture'),
               AssistantMessage(role='assistant', tool_calls=[ToolCall(id='test', name='probe', arguments={})]),
               ToolMessage(role='tool', id='test', content='fixture')]
    validate_message_history(history)
    if to_litellm_messages(history)[-1]['tool_call_id'] != 'test':
        raise RuntimeError('Upstream tool history conversion failed')
    tasks = get_tasks('airline', 'base')
    if len(tasks) != 50 or any(task.evaluation_criteria and RewardType.NL_ASSERTION
                               in task.evaluation_criteria.reward_basis for task in tasks):
        raise ValueError('Upstream airline task set differs from the pinned evaluation protocol')
    print(json.dumps({'official_commit': commit, 'airline_tasks': len(tasks), 'message_preflight': 'passed'}), flush=True)
    if not args.run:
        return

    config = TextRunConfig(
        domain='airline', task_split_name='base', llm_agent=MODEL, llm_user=MODEL,
        llm_args_agent={'temperature': 0.0, 'max_tokens': 2048},
        llm_args_user={'temperature': 0.0, 'max_tokens': 2048},
        num_trials=args.trials, max_concurrency=1, max_retries=0, hallucination_retries=0,
        auto_resume=False, auto_review=False, seed=args.seed, max_steps=200,
    )
    selected = tasks[:args.tasks]
    arms = ('runtime', 'direct')
    with chdir(official):
        results = {arm: Results(info=get_info(config), tasks=selected, simulations=[]) for arm in arms}
    completed, failures = [], []
    if args.output.exists():
        raise FileExistsError('Evaluation output directory already exists')
    with rust_session(args.runtime.resolve(), args.ledger.resolve(), args.limit_cny, args.max_calls) as (session, before):
        args.output.mkdir(parents=True, exist_ok=False, mode=0o700)
        atomic_report(args.output / 'protocol.json', {
            'official_commit': commit, 'config': config.model_dump(mode='json'),
            'budget_before': before, 'budget_actors': ['agent', 'simulator', 'judge'],
            'model_thinking': False,
            'runtime_arm': 'Rust LLM syscall for agent, direct model service for simulator',
            'direct_arm': 'same model service for agent and simulator',
        })
        with (args.output / 'calls.jsonl').open('w', encoding='utf-8') as calls:
            try:
                for trial in range(args.trials):
                    for index, task in enumerate(selected):
                        for arm in (arms if (trial + index) % 2 == 0 else arms[::-1]):
                            key = {'trial': trial, 'task_index': index, 'task_id': task.id, 'arm': arm}
                            metrics = []

                            def record(metric):
                                metrics.append(metric)
                                calls.write(json.dumps({**key, **metric}) + '\n')
                                calls.flush()
                                os.fsync(calls.fileno())

                            with transport(session, arm, trial * args.tasks + index, record):
                                sim = run_single_task(config, task, seed=args.seed + trial,
                                                      evaluation_type=EvaluationType.ALL,
                                                      save_dir=args.output / 'official-logs')
                            if not metrics or any(row['status'] != 'succeeded' for row in metrics):
                                raise RuntimeError('Incomplete model calls during evaluation')
                            if sim.reward_info is None:
                                raise RuntimeError('Official evaluator returned no reward')
                            sim.trial, sim.seed = trial, args.seed + trial
                            results[arm].simulations.append(sim)
                            results[arm].save(args.output / f'{arm}-results.json')
                            completed.append({**key, 'reward': sim.reward_info.reward, 'calls': len(metrics),
                                              'termination': str(sim.termination_reason)})
                            atomic_report(args.output / 'progress.json', {'completed': completed})
            except Exception as exc:
                failures.append({**key, 'error_type': type(exc).__name__, 'no_replay': True})
            finally:
                atomic_report(args.output / 'summary.json', {
                    'official_commit': commit, 'completed': completed, 'failures': failures,
                    'expected': args.tasks * args.trials * len(arms),
                    'budget_after': json.loads(args.ledger.read_text(encoding='utf-8')),
                    'full_coverage': len(completed) == len(tasks) * args.trials * len(arms),
                })
    if failures:
        raise SystemExit('Evaluation stopped. The summary and budget ledger retain the recorded attempts.')


if __name__ == '__main__':
    main()
