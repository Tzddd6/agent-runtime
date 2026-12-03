from dataclasses import dataclass, field
import time
from typing import Any, Dict, List, Optional

from rust_runtime.legacy import AdmissionController as DRFAdmissionController, ResourceVector


class ModelBudgetExceeded(RuntimeError):
    def __init__(self, scope, message):
        super().__init__(message)
        self.scope = scope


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

