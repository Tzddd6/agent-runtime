"""B4 sensitivity lane using native LangGraph state and AutoGen broadcasts."""

from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from random import Random
from statistics import median
from tempfile import TemporaryDirectory
from typing import Annotated, TypedDict
import asyncio
import base64
import operator
import time

from context_fanout import _consume_bytes
from frameworks import preload
from isolation import process_cgroup, tree_pss


def _langgraph(body, readers, consume, directory):
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph

    class State(TypedDict):
        payload: bytes
        receipts: Annotated[list, operator.add]

    def reader_fn(reader):
        def node(state):
            return {"receipts": [(reader, consume(state["payload"]))]}

        return node

    graph = StateGraph(State)
    for name in readers:
        graph.add_node(name, reader_fn(name))
        graph.add_edge(START, name)
    graph.add_edge(readers, END)
    with SqliteSaver.from_conn_string(str(directory / "state.sqlite")) as saver:
        result = graph.compile(checkpointer=saver).invoke(
            {"payload": body, "receipts": []},
            {"configurable": {"thread_id": "arena-context"}, "max_concurrency": 8},
        )
    return dict(result["receipts"])


@dataclass(frozen=True)
class ContextMessage:
    payload_b64: str


async def _autogen(body, readers, consume):
    from autogen_core import MessageContext, RoutedAgent, SingleThreadedAgentRuntime, TopicId, TypeSubscription
    from autogen_core import message_handler

    receipts = {}
    runtime = SingleThreadedAgentRuntime()

    class Reader(RoutedAgent):
        def __init__(self, name):
            super().__init__("Context subscriber")
            self.name = name

        @message_handler
        async def receive(self, message: ContextMessage, ctx: MessageContext) -> None:
            payload = base64.b64decode(message.payload_b64, validate=True)
            receipts[self.name] = await asyncio.to_thread(consume, payload)

    for name in readers:
        agent_type = name.replace("-", "_")
        await Reader.register(runtime, agent_type, lambda name=name: Reader(name))
        await runtime.add_subscription(TypeSubscription("shared-context", agent_type))
    runtime.start()
    try:
        encoded = base64.b64encode(body).decode("ascii")
        await runtime.publish_message(ContextMessage(encoded), TopicId("shared-context", "fixture"))
    finally:
        await runtime.stop_when_idle()
    return receipts


def measure(runtime, consumers, payload_bytes):
    preload(runtime)
    body = Random(42).randbytes(payload_bytes)
    expected = sha256(body).hexdigest()
    readers = [f"reader-{index:02}" for index in range(consumers)]
    with TemporaryDirectory(prefix="aios-state-fanout-") as scratch, ProcessPoolExecutor(
        max_workers=min(consumers, 8), mp_context=get_context("spawn"),
    ) as executor:
        started = time.perf_counter_ns()

        def consume(payload):
            digest = executor.submit(_consume_bytes, payload).result(timeout=25)
            return {"digest": digest, "completed_ns": time.perf_counter_ns() - started}

        if runtime == "langgraph":
            receipts = _langgraph(body, readers, consume, Path(scratch))
        elif runtime == "autogen":
            receipts = asyncio.run(_autogen(body, readers, consume))
        else:
            raise ValueError(f"Unsupported state/message runtime: {runtime}")
        if set(receipts) != set(readers) or any(row["digest"] != expected for row in receipts.values()):
            raise RuntimeError("Context state or broadcast did not deliver every expected payload")
        latency = [row["completed_ns"] for row in receipts.values()]
        pss = tree_pss([process_cgroup("self")])
        persisted = sum(path.stat().st_size for path in Path(scratch).glob("state.sqlite*"))
        return {
            "latency_ns": median(latency), "completion_latency_ns": latency, "context_sha256": expected,
            "application_payload_argument_bytes": consumers * payload_bytes, "ipc_wire_bytes": None,
            "topic_encoded_payload_bytes": 4 * ((payload_bytes + 2) // 3) if runtime == "autogen" else None,
            "checkpoint_bytes": persisted if runtime == "langgraph" else None,
            "acl_denied": None,
            "mechanism": "StateGraph state with SQLite checkpoint" if runtime == "langgraph"
            else "AutoGen Core topic broadcast to distinct subscribers",
            **pss,
        }
