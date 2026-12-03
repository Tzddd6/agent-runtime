"""Expose the legacy MemoryManager object API using the native note store."""

from dataclasses import fields
from threading import Lock
from urllib.error import HTTPError
from weakref import finalize

from .compat import AIOSKernelRuntime, _dto
from .hooks import Subsystem


class MemoryManager(Subsystem):
    def __init__(self, memory_limit=None, eviction_k=None, log_mode='console', provider=None, *, kernel=None):
        from aios.config import config
        from aios.memory.amem import AMemEngine
        from aios.memory.write_barrier import MemoryWriteBarrier

        options = config.get_memory_config()
        self.memory_limit = int(options.get('memory_limit', 104857600) if memory_limit is None else memory_limit)
        self.eviction_k = int(options.get('eviction_k', 2) if eviction_k is None else eviction_k)
        self.log_mode = log_mode
        self.provider_name = provider or options.get('provider', 'in-house')
        self.barrier = MemoryWriteBarrier(config=options.get('write_barrier') or {})
        self.amem = AMemEngine()
        super().__init__('memory', memory_limit=self.memory_limit, eviction_k=self.eviction_k,
                         provider=self.provider_name)
        self.kernel = kernel
        self._owned = None
        self._close_owned = None
        self._lock = Lock()

    def _backend(self):
        if self.kernel is not None:
            return self.kernel
        with self._lock:
            if self._owned is None:
                self._owned = AIOSKernelRuntime(memory_limit=self.memory_limit, eviction_k=self.eviction_k,
                                               log_mode=self.log_mode).start()
                self._close_owned = finalize(self, self._owned.stop)
            return self._owned

    def cleanup(self):
        with self._lock:
            if self._close_owned is not None:
                self._close_owned()
                self._owned = self._close_owned = None
        super().cleanup()

    @staticmethod
    def _note(record):
        if record is None:
            return None
        from aios.memory.note import MemoryNote
        values = {field.name: record[field.name] for field in fields(MemoryNote) if field.name in record}
        return MemoryNote(memory_id=record['id'], **values)

    def _manage(self, action, **data):
        try:
            return self._backend()._sdk_memory(action, **data)
        except HTTPError as error:
            if error.code == 400:
                from json import load
                with error:
                    raise ValueError(load(error)['error']) from error
            raise

    @property
    def known_user_ids(self):
        return set(self._manage('users'))

    @property
    def latest_user_id(self):
        return next(iter(self._manage('users')), None)

    def add_memory(self, content, user_id='default', agent_id='global', keywords=None, tags=None, metadata=None):
        query = _dto('memory', 'Query', {'operation_type': 'add_memory', 'user_id': user_id or 'default',
                     'params': {'content': str(content), 'keywords': keywords, 'tags': tags, 'metadata': metadata}})
        response = self._backend().execute_request(agent_id or 'global', query)['response']
        if response.error:
            raise ValueError(response.error)
        return self._note(self._manage('inspect', memory_id=response.memory_id))

    def get_memory(self, memory_id):
        return self._note(self._manage('get_memory', memory_id=memory_id))

    def update_memory(self, memory_id, content):
        return self._note(self._manage('update_memory', memory_id=memory_id, content=content))

    def remove_memory(self, memory_id):
        return bool(self._manage('remove_memory', memory_id=memory_id))

    def search_notes(self, query_text='', user_id=None, agent_id=None, k=5):
        results = self._manage('search', query=query_text, user_id=user_id or None, agent_id=agent_id or None, k=int(k))
        return [self._note(record).to_dict() for record in results]

    def list_notes(self, user_id=None):
        return [self._note(record).to_dict() for record in self._manage('list', user_id=user_id)]

    def address_request(self, syscall):
        return self._backend().execute_request(syscall.agent_name, syscall.query)['response']
