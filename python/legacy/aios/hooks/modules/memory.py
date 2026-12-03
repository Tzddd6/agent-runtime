from rust_runtime import useMemoryRequestQueue
from aios.memory.manager import MemoryManager


def useMemoryManager(memory_limit=104857600, eviction_k=2, log_mode="console", provider=None):
    return MemoryManager(memory_limit, eviction_k, log_mode, provider)
