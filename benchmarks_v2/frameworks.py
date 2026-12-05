"""Native and upstream runtime adapters for one fixed batch of independent tasks."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, TypedDict
import asyncio
import importlib
import json
import operator


def native_batch(ids, execute, checkpoint_metrics=None):
    from _aios_native.scheduler import PyDRFController
    from _aios_native.workflow import NativeWorkflowEngine

    class Adapter:
        def uses_syscall(self, name):
            return False

        def execute(self, name, depends_on, upstream, attempt):
            return json.dumps(execute(name))

    nodes = [{"id": name, "agent": f"tenant-{index % 4}"} for index, name in enumerate(ids)]
    with TemporaryDirectory(prefix="aios-workflow-") as scratch:
        engine = NativeWorkflowEngine(PyDRFController(), Path(scratch))
        report = json.loads(engine.run(
            "bench", json.dumps(nodes), "bench-v2-v1", False, 1024, 8, 30.0, Adapter(), False
        ))
        if checkpoint_metrics is not None:
            checkpoint_metrics.update(json.loads(engine.checkpoint_store().group_commit_stats()))
    if any(state != "succeeded" for state in report["states"].values()):
        raise RuntimeError(f"Native workflow execution failed: {report['states']}")
    return report["results"]


def graph_batch(ids, execute, max_parallel):
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph

    class State(TypedDict):
        completed: Annotated[list, operator.add]

    def job(name):
        def apply(state):
            return {"completed": [(name, execute(name))]}

        return apply

    builder = StateGraph(State)
    for name in ids:
        builder.add_node(name, job(name))
        builder.add_edge(START, name)
    builder.add_edge(ids, END)
    with TemporaryDirectory(prefix="aios-langgraph-") as scratch:
        with SqliteSaver.from_conn_string(str(Path(scratch) / "state.sqlite")) as store:
            compiled = builder.compile(checkpointer=store)
            result = compiled.invoke(
                {"completed": []}, {"configurable": {"thread_id": "bench"}, "max_concurrency": max_parallel}
            )
    return dict(result["completed"])


@dataclass(frozen=True)
class Job:
    name: str


async def _autogen_batch(ids, execute, max_parallel):
    from autogen_core import AgentId, MessageContext, RoutedAgent, SingleThreadedAgentRuntime, message_handler

    class WorkerAgent(RoutedAgent):
        @message_handler
        async def work(self, message: Job, ctx: MessageContext) -> dict:
            return await asyncio.to_thread(execute, message.name)

    runtime = SingleThreadedAgentRuntime()
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=max_parallel))
    await WorkerAgent.register(runtime, "worker", lambda: WorkerAgent("AIOS benchmark task runtime"))
    runtime.start()
    try:
        response = await asyncio.gather(*(
            runtime.send_message(Job(name), AgentId("worker", name)) for name in ids
        ))
        return dict(zip(ids, response, strict=True))
    finally:
        await runtime.stop_when_idle()


async def _async_batch(ids, execute):
    responses = await asyncio.gather(*(asyncio.to_thread(execute, name) for name in ids))
    return dict(zip(ids, responses, strict=True))


class _RayExecutor:
    def execute(self, callback, name):
        return callback(name)


def ray_batch(ids, execute):
    import ray

    with TemporaryDirectory(prefix="ab-", dir="/tmp") as scratch:
        ray.init(
            num_cpus=2, object_store_memory=96 * 1024 * 1024, include_dashboard=False,
            _temp_dir=scratch, _node_ip_address="127.0.0.1", logging_level="ERROR",
        )
        try:
            actor_type = ray.remote(num_cpus=0)(_RayExecutor)
            actors = [actor_type.remote() for _ in range(min(len(ids), 4))]
            futures = [actors[i % len(actors)].execute.remote(execute, name) for i, name in enumerate(ids)]
            return dict(zip(ids, ray.get(futures, timeout=45), strict=True))
        finally:
            ray.shutdown()


def batch(runtime, ids, execute, max_parallel=8, *, checkpoint_metrics=None):
    match runtime:
        case "aios":
            return native_batch(ids, execute, checkpoint_metrics)
        case "langgraph":
            return graph_batch(ids, execute, max_parallel)
        case "autogen":
            return asyncio.run(_autogen_batch(ids, execute, max_parallel))
        case "asyncio":
            return asyncio.run(_async_batch(ids, execute))
        case "ray":
            return ray_batch(ids, execute)
        case _:
            raise ValueError(f"Unsupported task runtime: {runtime}")


def preload(runtime):
    """Keep Python import overhead outside the measured release-to-event window."""
    modules = {
        "aios": ("_aios_native",),
        "langgraph": ("langgraph.graph", "langgraph.checkpoint.sqlite"),
        "autogen": ("autogen_core",),
        "asyncio": (),
        "ray": ("ray",),
    }
    for module in modules[runtime]:
        importlib.import_module(module)
