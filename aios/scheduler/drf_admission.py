from dataclasses import dataclass, field
from functools import cache
from types import SimpleNamespace
import json
import threading
import time
from typing import Any, Dict, Iterator, List, Optional, Tuple

from aios.backend import native_extension, selected_backend

_USE_RUST = selected_backend == "rust" and native_extension is not None


@cache
def _native_clock_offset() -> float:
    return time.monotonic() - native_extension.scheduler.PyDRFController.clock_now()


@dataclass
class ResourceVector:
    cpu_milli: int = 250
    memory_bytes: int = 64 * 1024 * 1024
    pids: int = 4


@dataclass
class AgentControlBlock:
    """
    OS-level Agent Control Block (ACB) (Proj3 Requirement 4.3).
    Models an Agent as a first-class OS citizen with explicit lifecycle state machine
    (created -> ready -> running -> paused -> terminated), OS resource vector bindings,
    concurrency slots, and cumulative model call/token budgets.
    """
    agent_name: str
    state: str = "ready"  # created, ready, running, paused, terminated
    allocated: ResourceVector = field(default_factory=lambda: ResourceVector(0, 0, 0))
    active_tasks: int = 0
    resource_limit: Optional[ResourceVector] = None
    max_concurrent: int = 4
    total_syscalls: int = 0
    model_calls_used: int = 0
    max_model_calls: int = 100
    tokens_used: int = 0
    input_tokens_used: int = 0
    output_tokens_used: int = 0
    max_tokens: int = 200_000
    dominant_share: float = 0.0
    cgroup_slices: List[Dict[str, Any]] = field(default_factory=list)
    state_history: List[str] = field(default_factory=lambda: ["created", "ready"])
    last_scheduled_at: float = field(default_factory=time.monotonic)

    def transition_to(self, new_state: str) -> None:
        if self.state == "terminated" and new_state != "terminated":
            raise RuntimeError(f"Terminated agent '{self.agent_name}' cannot transition to '{new_state}'")
        if self.state != new_state:
            self.state = new_state
            self.state_history.append(new_state)


class _LiveResourceVector(ResourceVector):
    """Live view over a Rust-owned ResourceVector (supports .cpu_milli/.memory_bytes/.pids and .__dict__)."""

    def __init__(self, getter: Any):
        object.__setattr__(self, "_getter", getter)

    @property
    def cpu_milli(self) -> int:
        return int(object.__getattribute__(self, "_getter")()[0])

    @property
    def memory_bytes(self) -> int:
        return int(object.__getattribute__(self, "_getter")()[1])

    @property
    def pids(self) -> int:
        return int(object.__getattribute__(self, "_getter")()[2])

    @property
    def __dict__(self) -> Dict[str, int]:
        c, m, p = object.__getattribute__(self, "_getter")()
        return {"cpu_milli": int(c), "memory_bytes": int(m), "pids": int(p)}

    def __eq__(self, other: object) -> bool:
        if isinstance(other, ResourceVector):
            c, m, p = object.__getattribute__(self, "_getter")()
            return (int(c), int(m), int(p)) == (other.cpu_milli, other.memory_bytes, other.pids)
        return NotImplemented

    def __repr__(self) -> str:
        c, m, p = object.__getattribute__(self, "_getter")()
        return f"ResourceVector(cpu_milli={c}, memory_bytes={m}, pids={p})"


class _LiveAgentControlBlock(AgentControlBlock):
    """Live view over a Rust-owned AgentControlBlock so mutations reflect immediately."""

    def __init__(self, rust_ctrl: Any, agent_name: str):
        object.__setattr__(self, "_rust", rust_ctrl)
        object.__setattr__(self, "_name", agent_name)
        object.__setattr__(
            self,
            "_allocated_proxy",
            _LiveResourceVector(lambda: self._allocated_tuple()),
        )

    def _snapshot(self):
        rust_ctrl = object.__getattribute__(self, "_rust")
        name = object.__getattribute__(self, "_name")
        if hasattr(rust_ctrl, "agent_snapshot"):
            result = rust_ctrl.agent_snapshot(name)
        else:
            raw = rust_ctrl.get_agent_state(name)
            result = None
            if raw is not None:
                fields = json.loads(raw)
                for name_key in ("allocated", "resource_limit"):
                    vector = fields[name_key]
                    fields[name_key] = tuple(vector[key] for key in ("cpu_milli", "memory_bytes", "pids"))
                result = SimpleNamespace(**fields)
        if result is None:
            raise KeyError(name)
        return result

    def _allocated_tuple(self) -> Tuple[int, int, int]:
        return self._snapshot().allocated

    @property
    def agent_name(self) -> str:
        return object.__getattribute__(self, "_name")

    @property
    def state(self) -> str:
        return self._snapshot().state

    @property
    def allocated(self) -> ResourceVector:
        return object.__getattribute__(self, "_allocated_proxy")

    @property
    def active_tasks(self) -> int:
        return int(self._snapshot().active_tasks)

    @property
    def resource_limit(self) -> ResourceVector:
        return ResourceVector(*self._snapshot().resource_limit)

    @property
    def max_concurrent(self) -> int:
        return int(self._snapshot().max_concurrent)

    @property
    def total_syscalls(self) -> int:
        return int(self._snapshot().total_syscalls)

    @property
    def model_calls_used(self) -> int:
        return int(self._snapshot().model_calls_used)

    @property
    def max_model_calls(self) -> int:
        return int(self._snapshot().max_model_calls)

    @property
    def tokens_used(self) -> int:
        return int(self._snapshot().tokens_used)

    @property
    def input_tokens_used(self) -> int:
        return int(self._snapshot().input_tokens_used)

    @property
    def output_tokens_used(self) -> int:
        return int(self._snapshot().output_tokens_used)

    @property
    def max_tokens(self) -> int:
        return int(self._snapshot().max_tokens)

    @property
    def dominant_share(self) -> float:
        return float(self._snapshot().dominant_share)

    @property
    def cgroup_slices(self) -> List[Dict[str, Any]]:
        return self._rust.cgroup_handles(self._name)

    @property
    def state_history(self) -> List[str]:
        return list(self._snapshot().state_history)

    @property
    def last_scheduled_at(self) -> float:
        stamp = float(self._snapshot().last_scheduled_at)
        return _native_clock_offset() + stamp

    def transition_to(self, new_state: str) -> None:
        rust_ctrl = object.__getattribute__(self, "_rust")
        name = object.__getattribute__(self, "_name")
        if new_state == "paused":
            rust_ctrl.pause_agent(name)
        elif new_state in ("ready", "running"):
            rust_ctrl.resume_agent(name)
        elif new_state == "terminated":
            rust_ctrl.terminate_agent(name)
        else:
            cur = self.state
            if cur == "terminated":
                raise RuntimeError(f"Terminated agent '{name}' cannot transition to '{new_state}'")


class _LiveAgentsMap:
    """Dict-like proxy over agents registered inside PyDRFController."""

    def __init__(self, rust_ctrl: Any):
        self._rust = rust_ctrl

    def _has_agent(self, name: str) -> bool:
        if hasattr(self._rust, "has_agent"):
            return self._rust.has_agent(name)
        return self._rust.get_agent_state(name) is not None

    def __contains__(self, name: object) -> bool:
        if not isinstance(name, str):
            return False
        return self._has_agent(name)

    def __getitem__(self, name: str) -> AgentControlBlock:
        if not self._has_agent(name):
            raise KeyError(name)
        return _LiveAgentControlBlock(self._rust, name)

    def get(self, name: str, default: Any = None) -> Any:
        if not self._has_agent(name):
            return default
        return _LiveAgentControlBlock(self._rust, name)

    def keys(self) -> List[str]:
        return list(self._rust.agent_names())

    def values(self) -> List[AgentControlBlock]:
        return [_LiveAgentControlBlock(self._rust, n) for n in self._rust.agent_names()]

    def items(self) -> List[Tuple[str, AgentControlBlock]]:
        return [(n, _LiveAgentControlBlock(self._rust, n)) for n in self._rust.agent_names()]

    def __len__(self) -> int:
        return len(self._rust.agent_names())

    def __iter__(self) -> Iterator[str]:
        return iter(self._rust.agent_names())


class DRFAdmissionController:
    """
    Dominant Resource Fairness (DRF), Aging & Agent Lifecycle Controller (Proj3 Requirements 4.2 & 4.3).
    """

    def __init__(
        self,
        cpu_milli_budget: int = 4000,
        memory_bytes_budget: int = 1024 * 1024 * 1024,
        pids_budget: int = 128,
        aging_threshold_sec: float = 2.0,
        global_max_model_calls: int = 1000,
        global_max_tokens: int = 2_000_000,
    ):
        self._lock = threading.RLock()
        if _USE_RUST:
            self._rust = native_extension.scheduler.PyDRFController(
                cpu_milli_budget=cpu_milli_budget,
                memory_bytes_budget=memory_bytes_budget,
                pids_budget=pids_budget,
                aging_threshold_sec=aging_threshold_sec,
                global_max_model_calls=global_max_model_calls,
                global_max_tokens=global_max_tokens,
            )
            c, m, p = self._rust.capacity_tuple()
            self.capacity = ResourceVector(cpu_milli=c, memory_bytes=m, pids=p)
            self.used = _LiveResourceVector(self._rust.used_tuple)
            self.agents: Any = _LiveAgentsMap(self._rust)
            self._aging_threshold_sec = aging_threshold_sec
            self._global_max_model_calls = global_max_model_calls
            self._global_model_calls_used = 0
            self._global_max_tokens = global_max_tokens
            self._global_tokens_used = 0
        else:
            self._rust = None
            self.capacity = ResourceVector(
                cpu_milli=max(1, cpu_milli_budget),
                memory_bytes=max(1, memory_bytes_budget),
                pids=max(1, pids_budget),
            )
            self.used = ResourceVector(0, 0, 0)
            self._aging_threshold_sec = aging_threshold_sec
            self._global_max_model_calls = global_max_model_calls
            self._global_model_calls_used = 0
            self._global_max_tokens = global_max_tokens
            self._global_tokens_used = 0
            self.agents: Dict[str, AgentControlBlock] = {}

    @property
    def aging_threshold_sec(self) -> float:
        if self._rust is not None:
            return float(self._rust.aging_threshold_sec)
        return self._aging_threshold_sec

    @aging_threshold_sec.setter
    def aging_threshold_sec(self, value: float) -> None:
        if self._rust is not None:
            self._rust.aging_threshold_sec = float(value)
        else:
            self._aging_threshold_sec = float(value)

    @property
    def global_max_model_calls(self) -> int:
        if self._rust is not None:
            return int(self._rust.global_max_model_calls)
        return self._global_max_model_calls

    @global_max_model_calls.setter
    def global_max_model_calls(self, value: int) -> None:
        if self._rust is not None:
            self._rust.global_max_model_calls = int(value)
        else:
            self._global_max_model_calls = int(value)

    @property
    def global_model_calls_used(self) -> int:
        if self._rust is not None:
            return int(self._rust.global_model_calls_used)
        return self._global_model_calls_used

    @global_model_calls_used.setter
    def global_model_calls_used(self, value: int) -> None:
        if self._rust is not None:
            self._rust.global_model_calls_used = int(value)
        else:
            self._global_model_calls_used = int(value)

    @property
    def global_max_tokens(self) -> int:
        if self._rust is not None:
            return int(self._rust.global_max_tokens)
        return self._global_max_tokens

    @global_max_tokens.setter
    def global_max_tokens(self, value: int) -> None:
        if self._rust is not None:
            self._rust.global_max_tokens = int(value)
        else:
            self._global_max_tokens = int(value)

    @property
    def global_tokens_used(self) -> int:
        if self._rust is not None:
            return int(self._rust.global_tokens_used)
        return self._global_tokens_used

    @global_tokens_used.setter
    def global_tokens_used(self, value: int) -> None:
        if self._rust is not None:
            self._rust.global_tokens_used = int(value)
        else:
            self._global_tokens_used = int(value)

    def _update_dominant_share(self, acb: AgentControlBlock) -> float:
        cpu_s = acb.allocated.cpu_milli / self.capacity.cpu_milli
        mem_s = acb.allocated.memory_bytes / self.capacity.memory_bytes
        pid_s = acb.allocated.pids / self.capacity.pids
        acb.dominant_share = max(cpu_s, mem_s, pid_s)
        return acb.dominant_share

    def register_agent(
        self,
        agent_name: str,
        max_concurrent: int = 4,
        max_model_calls: int = 100,
        max_tokens: int = 200_000,
        resource_limit: Optional[ResourceVector] = None,
    ) -> AgentControlBlock:
        if self._rust is not None:
            limit_tuple = (
                (int(resource_limit.cpu_milli), int(resource_limit.memory_bytes), int(resource_limit.pids))
                if resource_limit is not None
                else None
            )
            self._rust.register_agent(
                agent_name,
                max_concurrent=max_concurrent,
                max_model_calls=max_model_calls,
                max_tokens=max_tokens,
                resource_limit=limit_tuple,
            )
            return _LiveAgentControlBlock(self._rust, agent_name)
        with self._lock:
            if agent_name not in self.agents:
                self.agents[agent_name] = AgentControlBlock(
                    agent_name=agent_name,
                    resource_limit=resource_limit or ResourceVector(**self.capacity.__dict__),
                    max_concurrent=max_concurrent,
                    max_model_calls=max_model_calls,
                    max_tokens=max_tokens,
                )
            return self.agents[agent_name]

    def get_or_create_agent(self, agent_name: str) -> AgentControlBlock:
        if self._rust is not None:
            self._rust.get_or_create_agent(agent_name)
            return _LiveAgentControlBlock(self._rust, agent_name)
        return self.register_agent(agent_name)

    def pause_agent(self, agent_name: str) -> AgentControlBlock:
        if self._rust is not None:
            self._rust.pause_agent(agent_name)
            return _LiveAgentControlBlock(self._rust, agent_name)
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            acb.transition_to("paused")
            return acb

    def set_existing_agent_paused(self, agent_name: str, paused: bool) -> str:
        if self._rust is not None:
            return self._rust.set_existing_agent_paused(agent_name, bool(paused))
        with self._lock:
            agent = self.agents[agent_name]
            if agent.state == "terminated":
                raise ValueError("Agent 已终止")
            state = "paused" if paused else ("running" if agent.active_tasks else "ready")
            agent.transition_to(state)
            return agent.state

    def resume_agent(self, agent_name: str) -> AgentControlBlock:
        if self._rust is not None:
            self._rust.resume_agent(agent_name)
            return _LiveAgentControlBlock(self._rust, agent_name)
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            acb.transition_to("ready" if acb.active_tasks == 0 else "running")
            return acb

    def terminate_agent(
        self,
        agent_name: str,
        ipc_manager: Any = None,
        cgroup_manager: Any = None,
    ) -> AgentControlBlock:
        """
        Terminate admission and revoke IPC credentials. In-process calls retain
        their reservations until they exit and call release().
        """
        if self._rust is not None:
            with self._lock:
                _, native_slices = self._rust.terminate_agent(agent_name)
                handles = self._rust.cgroup_handles(agent_name)
                handles.extend(json.loads(raw) for raw in native_slices)
                if ipc_manager is not None:
                    ipc_manager.revoke_token(agent_name)
                if cgroup_manager is not None:
                    for handle in list(handles):
                        cgroup_manager.destroy_syscall_slice(handle)
                    handles.clear()
                return _LiveAgentControlBlock(self._rust, agent_name)
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            acb.transition_to("terminated")
            if ipc_manager is not None:
                ipc_manager.revoke_token(agent_name)
            if cgroup_manager is not None:
                for slice_info in list(acb.cgroup_slices):
                    cgroup_manager.destroy_syscall_slice(slice_info)
                acb.cgroup_slices.clear()
            return acb

    def consume_model_budget(self, agent_name: str, calls: int = 1, tokens: int = 0) -> None:
        if self._rust is not None:
            if type(calls) is not int or type(tokens) is not int or calls < 0 or tokens < 0:
                agent = self.get_or_create_agent(agent_name)
                if agent.state in ("paused", "terminated"):
                    raise RuntimeError(f"Agent is {agent.state}")
                raise ValueError("Budget charges must be nonnegative integers")
            self._rust.consume_model_budget(agent_name, calls, tokens)
            return
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            if acb.state in ("paused", "terminated"):
                raise RuntimeError(f"Agent is {acb.state}")
            if type(calls) is not int or type(tokens) is not int or calls < 0 or tokens < 0:
                raise ValueError("Budget charges must be nonnegative integers")
            if self.global_model_calls_used + calls > self.global_max_model_calls:
                raise RuntimeError("Global kernel model call budget exceeded")
            if self.global_tokens_used + tokens > self.global_max_tokens:
                raise RuntimeError("Global kernel output token budget exceeded")
            if acb.model_calls_used + calls > acb.max_model_calls:
                raise RuntimeError(f"Agent '{agent_name}' model call budget ({acb.max_model_calls}) exceeded")
            if acb.tokens_used + tokens > acb.max_tokens:
                raise RuntimeError(f"Agent '{agent_name}' token budget ({acb.max_tokens}) exceeded")
            self.global_model_calls_used += calls
            self.global_tokens_used += tokens
            acb.model_calls_used += calls
            acb.tokens_used += tokens

    def record_token_usage(self, agent_name: str, input_tokens: int = 0, output_tokens: int = 0) -> None:
        if self._rust is not None:
            self._rust.record_token_usage(
                agent_name,
                max(0, int(input_tokens or 0)),
                max(0, int(output_tokens or 0)),
            )
            return
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            acb.input_tokens_used += max(0, int(input_tokens or 0))
            acb.output_tokens_used += max(0, int(output_tokens or 0))

    def can_admit(self, req: Optional[ResourceVector] = None, agent_name: Optional[str] = None) -> bool:
        r = req or ResourceVector()
        if self._rust is not None:
            return bool(self._rust.can_admit(r.cpu_milli, r.memory_bytes, r.pids, agent_name))
        with self._lock:
            if (
                r.cpu_milli > self.capacity.cpu_milli
                or r.memory_bytes > self.capacity.memory_bytes
                or r.pids > self.capacity.pids
            ):
                return False
            if agent_name is not None:
                acb = self.get_or_create_agent(agent_name)
                if acb.state in ("paused", "terminated"):
                    return False
                if acb.active_tasks >= acb.max_concurrent:
                    return False
                if any(getattr(acb.allocated, key) + getattr(r, key) > getattr(acb.resource_limit, key)
                       for key in ('cpu_milli', 'memory_bytes', 'pids')):
                    return False
            return (
                self.used.cpu_milli + r.cpu_milli <= self.capacity.cpu_milli
                and self.used.memory_bytes + r.memory_bytes <= self.capacity.memory_bytes
                and self.used.pids + r.pids <= self.capacity.pids
            )

    def acquire(self, agent_name: str, req: Optional[ResourceVector] = None) -> ResourceVector:
        r = req or ResourceVector()
        if self._rust is not None:
            c, m, p = self._rust.acquire(agent_name, r.cpu_milli, r.memory_bytes, r.pids)
            return ResourceVector(cpu_milli=c, memory_bytes=m, pids=p)
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            if acb.state in ("paused", "terminated"):
                raise RuntimeError(f"Agent '{agent_name}' is {acb.state} and cannot execute syscalls")
            if min(r.cpu_milli, r.memory_bytes, r.pids) < 0 or not self.can_admit(r, agent_name):
                raise RuntimeError("Resource reservation exceeds available capacity or Agent concurrency")
            acb.transition_to("running")
            acb.active_tasks += 1
            self.used.cpu_milli += r.cpu_milli
            self.used.memory_bytes += r.memory_bytes
            self.used.pids += r.pids
            acb.allocated.cpu_milli += r.cpu_milli
            acb.allocated.memory_bytes += r.memory_bytes
            acb.allocated.pids += r.pids
            acb.total_syscalls += 1
            acb.last_scheduled_at = time.monotonic()
            self._update_dominant_share(acb)
            return r

    def release(self, agent_name: str, req: ResourceVector) -> None:
        if self._rust is not None:
            self._rust.release(agent_name, req.cpu_milli, req.memory_bytes, req.pids)
            return
        with self._lock:
            acb = self.get_or_create_agent(agent_name)
            acb.active_tasks = max(0, acb.active_tasks - 1)
            if acb.active_tasks == 0 and acb.state == "running":
                acb.transition_to("ready")
            self.used.cpu_milli = max(0, self.used.cpu_milli - req.cpu_milli)
            self.used.memory_bytes = max(0, self.used.memory_bytes - req.memory_bytes)
            self.used.pids = max(0, self.used.pids - req.pids)
            acb.allocated.cpu_milli = max(0, acb.allocated.cpu_milli - req.cpu_milli)
            acb.allocated.memory_bytes = max(0, acb.allocated.memory_bytes - req.memory_bytes)
            acb.allocated.pids = max(0, acb.allocated.pids - req.pids)
            self._update_dominant_share(acb)

    def select_next_syscall(self, candidates: List[Any]) -> Tuple[int, Any]:
        if not candidates:
            raise ValueError("Cannot select from empty candidate list")
        if len(candidates) == 1:
            return 0, candidates[0]

        now = time.time()
        if self._rust is not None:
            pairs = [(sc.agent_name, float(sc.get_created_time() or now)) for sc in candidates]
            best_idx = self._rust.select_next_index(pairs, now)
            return best_idx, candidates[best_idx]

        with self._lock:
            aged_indices = [
                idx
                for idx, sc in enumerate(candidates)
                if (now - (sc.get_created_time() or now)) >= self.aging_threshold_sec
            ]
            pool = aged_indices if aged_indices else list(range(len(candidates)))

            def drf_key(idx: int) -> Tuple[float, float]:
                sc = candidates[idx]
                acb = self.get_or_create_agent(sc.agent_name)
                return (self._update_dominant_share(acb), sc.get_created_time() or now)

            best_idx = min(pool, key=drf_key)
            return best_idx, candidates[best_idx]

    def snapshot(self) -> Dict[str, Any]:
        if self._rust is not None:
            return json.loads(self._rust.snapshot_json())
        with self._lock:
            return {
                "capacity": dict(self.capacity.__dict__),
                "used": dict(self.used.__dict__),
                "global_model_calls": {
                    "used": self.global_model_calls_used,
                    "limit": self.global_max_model_calls,
                },
                "global_output_tokens": {"used": self.global_tokens_used, "limit": self.global_max_tokens, "accounting": "reserved_ceiling"},
                "agents": {
                    name: {
                        "state": acb.state,
                        "state_history": list(acb.state_history),
                        "active_tasks": acb.active_tasks,
                        "allocated": dict(acb.allocated.__dict__),
                        "resource_limit": dict(acb.resource_limit.__dict__),
                        "dominant_share": round(acb.dominant_share, 4),
                        "total_syscalls": acb.total_syscalls,
                        "model_calls_used": acb.model_calls_used,
                        "max_model_calls": acb.max_model_calls,
                        "tokens_used": acb.tokens_used,
                        "input_tokens_used": acb.input_tokens_used,
                        "output_tokens_used": acb.output_tokens_used,
                        "max_tokens": acb.max_tokens,
                    }
                    for name, acb in self.agents.items()
                },
            }
