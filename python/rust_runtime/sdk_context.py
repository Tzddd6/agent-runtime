"""Python access to the context store and mailbox owned by the Rust kernel."""

from dataclasses import asdict, dataclass, field
import json
from threading import Lock
import time
from urllib.error import HTTPError
from uuid import uuid4
from weakref import finalize

from .compat import AIOSKernelRuntime


class ContextStore:
    def __init__(self, storage_dir=None, *, kernel=None):
        self.storage_dir = storage_dir
        self.kernel = kernel
        self._owned = None
        self._close_owned = None
        self._lock = Lock()

    def _backend(self):
        if self.kernel is not None:
            return self.kernel
        with self._lock:
            if self._owned is None:
                self._owned = AIOSKernelRuntime(storage_root=self.storage_dir).start()
                self._close_owned = finalize(self, self._owned.stop)
            return self._owned

    def close(self):
        with self._lock:
            if self._close_owned is not None:
                self._close_owned()
                self._owned = self._close_owned = None

    def _request(self, service, operation, **payload):
        kernel = self._backend()
        try:
            return kernel._request(f'/core/sdk/{service}', {'operation': operation, **payload},
                                   headers={'X-AgentRT-SDK-Token': kernel._sdk_token})
        except HTTPError as error:
            if error.code in (400, 403, 409):
                with error:
                    detail = json.load(error)['error']
                exception = {400: ValueError, 403: PermissionError, 409: RuntimeError}[error.code]
                if detail == 'context access denied':
                    exception = PermissionError
                raise exception(detail) from error
            raise

    def put(self, owner_agent, data, authorized_agents=None, *, holder_agent=None):
        return self._request('context', 'put', agent=owner_agent, holder=holder_agent or owner_agent,
                             value=data, readers=list(authorized_agents or ()))

    def get(self, ctx_id, reader_agent):
        return self._request('context', 'get', ctx_id=ctx_id, agent=reader_agent)

    def read_page(self, ctx_id, reader_agent, offset=0, limit=512):
        content = json.dumps(self.get(ctx_id, reader_agent), ensure_ascii=False)
        start = max(0, int(offset))
        end = min(len(content), start + max(1, int(limit)))
        return {'ctx_id': ctx_id, 'offset': start, 'limit': limit, 'total_chars': len(content),
                'has_more': end < len(content), 'slice': content[start:end]}

    def grant_access(self, ctx_id, grantor_agent, target_agent):
        self.grant_access_batch([ctx_id], grantor_agent, target_agent, retain_holder=False)

    def grant_access_batch(self, ctx_ids, grantor_agent, target_agent, retain_holder=True):
        self._request('context', 'grant', ids=list(ctx_ids), agent=grantor_agent,
                      recipient=target_agent, retain=retain_holder)

    def release_agent(self, agent_name):
        self._request('context', 'release', agent=agent_name)

    def stats(self):
        stats = self._request('context', 'stats')
        logical = stats['logical_bytes_written']
        stats['storage_saving_ratio'] = round(1 - stats['physical_bytes_stored'] / logical, 4) if logical else 0.0
        return stats


@dataclass
class IPCMessage:
    message_id: str
    request_id: str
    sender: str
    recipient: str
    payload: object
    context_refs: list[str] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    acked: bool = False
    delivery_count: int = 0

    def to_dict(self):
        return asdict(self)


class IPCManager:
    def __init__(self, context_store=None):
        self.context_store = context_store if context_store is not None else ContextStore()

    def _request(self, operation, **payload):
        return self.context_store._request('ipc', operation, **payload)

    @staticmethod
    def _message(wire):
        return {**{key: value for key, value in wire.items() if key not in ('id', 'created_at_ms')},
                'message_id': wire['id'], 'created_at': wire['created_at_ms'] / 1000}

    def issue_token(self, agent_name):
        return self._request('issue-token', agent=agent_name)['token']

    def revoke_token(self, agent_name):
        self._request('revoke-token', agent=agent_name)

    def verify_token(self, agent_name, token):
        self._request('verify-token', agent=agent_name, token=token)

    def send(self, sender, recipient, payload, request_id=None, context_refs=None, grant_refs=True, token=None):
        message = {'request_id': request_id or f'req_{uuid4().hex[:12]}', 'recipient': recipient,
                   'payload': payload, 'context_refs': list(context_refs or ())}
        return self._message(self._request('send', agent=sender, message=message, token=token, grant_refs=grant_refs))

    def receive(self, recipient, limit=10, include_unacked=True, token=None):
        reply = self._request('receive', agent=recipient, token=token, limit=max(1, limit),
                              include_unacked=include_unacked)
        return [self._message(message) for message in reply['messages']]

    def ack(self, recipient, message_id, token=None):
        return self._request('ack', agent=recipient, token=token, id=message_id)['acked']

    def snapshot(self):
        return self._request('snapshot')
