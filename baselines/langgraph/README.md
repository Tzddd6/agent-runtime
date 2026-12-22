# Official LangGraph Baselines (`LangGraph-stock` & `LangGraph-hardened`)

[Experiment design and results](../../experiments/comparison/README.md) · [Frozen dependencies](requirements.lock)

- **Locked dependencies**: [`requirements.lock`](requirements.lock) (`langgraph==1.3.3`, `langgraph-checkpoint-sqlite==3.2.0`, `openai==3.69.1`).
- **`LangGraph-stock`** (`graph_stock.py`): Uses official `langgraph.graph.StateGraph`, persistent on-disk `SqliteSaver` checkpoints, official `Send` dynamic fan-out, identical DeepSeek (`deepseek-flash`) prompts, identical `order_service` fixtures, and standard Python subprocess tests with NO custom compensation.
- **`LangGraph-hardened` (Composite Baseline)** (`graph_hardened.py` + `idempotency_store.py`): Explicitly wraps official LangGraph + `SqliteSaver` with (1) an application-layer SQLite WAL `AppIdempotencyStore` for external publish deduplication and (2) external `aios-worker --sandbox-exec` OS isolation around test execution and ZIP retest. Kept in clearly separated modules to document what must be assembled above LangGraph in application code vs what VIEG provides natively in the runtime.
