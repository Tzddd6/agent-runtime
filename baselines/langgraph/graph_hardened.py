"""LangGraph-hardened composite baseline: official StateGraph+SqliteSaver + app idempotency + aios-worker sandbox."""
from __future__ import annotations

from typing import Any, Dict

from baselines.langgraph.graph_stock import run_langgraph_crash_trial, run_langgraph_stage


def run_hardened_stage(**kwargs) -> Dict[str, Any]:
    return run_langgraph_stage(hardened=True, **kwargs)


def run_hardened_crash_trial(**kwargs) -> Dict[str, Any]:
    return run_langgraph_crash_trial(hardened=True, **kwargs)
