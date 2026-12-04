"""Adapt SDK requests and Python handlers to the native scheduler."""

from queue import Empty
from functools import partial
from types import SimpleNamespace
import time

from aios.backend import native_extension
from aios.scheduler.drf_admission import ResourceVector
from cerebrum.utils.communication import Response


class _CloudQueue:
    def __init__(self, engine):
        self.engine = engine

    def qsize(self):
        return self.engine.cloud_backlog()


class RustDispatch:
    def start(self):
        if self.active:
            return
        self._engine = native_extension.scheduler.PySchedulerEngine(
            self.drf_controller._rust, self._policy,
            self.batch_interval if self._policy == "fifo" else self.time_slice,
            getattr(self, "_cloud_concurrency", 8),
        )
        self.drf_controller._rust.set_active(True)
        self._engine.start()
        self.active = True
        if self._policy == "fifo":
            self._cloud_pool = SimpleNamespace(_work_queue=_CloudQueue(self._engine))
        # Native runtime queues submit directly to Tokio. Only an independently
        # supplied reader needs a blocking adapter (e.g. an SDK plugin).
        processors = []
        for target in ("llm", "memory", "storage", "tool"):
            queue = getattr(self, "_source_queues", {}).get(target)
            reader = getattr(self, f"get_{target}_syscall")
            if queue is not None and reader == queue.read:
                queue.route(partial(self._accept, target=target),
                            partial(self._engine.queue_depth, target))
            else:
                if queue is not None:
                    queue.route(None)
                processors.append(getattr(self, f"process_{target}_requests"))
        self.start_processing_threads(processors)

    @staticmethod
    def _read(reader, timeout):
        if timeout is None:
            return reader()
        # Old plugins may supply a zero-argument reader. Never retry TypeError:
        # an exception inside the reader can follow a successful dequeue.
        func = getattr(reader, "__func__", reader)
        code = getattr(func, "__code__", None)
        bound_args = int(getattr(reader, "__self__", None) is not None)
        if code is not None and code.co_argcount == bound_args and not code.co_flags & 0x04:
            return reader()
        return reader(timeout)

    def _pop_llm_syscall(self, timeout=None):
        return self._read(self.get_llm_syscall, timeout)

    def _accept(self, sc, target):
        if self._is_wake_sentinel(sc):
            return False
        if not self.active:
            self._cancel_syscall(sc)
            return False
        resources = getattr(sc.query, "resources", None) or {}
        try:
            vector = ResourceVector(**resources)
            cloud = target == "llm" and self._policy == "fifo" and self._is_cloud_api_syscall(sc)
            self._engine.submit(sc.agent_name, target, cloud,
                                (vector.cpu_milli, vector.memory_bytes, vector.pids),
                                sc, self._execute_admitted, self._finish)
            return cloud
        except Exception as exc:
            if not self.active:
                self._cancel_syscall(sc)
            else:
                self._failed(sc, exc)
                self._finish(sc, 500, None)
            return False

    def _consume(self, target):
        timeout = None
        while self.active:
            reader = getattr(self, f"get_{target}_syscall")
            try:
                sc = self._read(reader, timeout)
            except Empty:
                timeout = None
                continue
            if self._is_wake_sentinel(sc):
                continue
            if not self.active:
                self._cancel_syscall(sc)
                break
            cloud = self._accept(sc, target)
            # The native batch window runs concurrently with the source reader.
            timeout = self.batch_interval if target == "llm" and self._policy == "fifo" and not cloud else None

    def process_llm_requests(self):
        self._consume("llm")

    def process_memory_requests(self):
        self._consume("memory")

    def process_storage_requests(self):
        self._consume("storage")

    def process_tool_requests(self):
        self._consume("tool")

    def _failed(self, sc, exc):
        self.logger.log(f"Error executing {sc.target} syscall: {type(exc).__name__}", "error")
        sc.set_response(Response(error="System call execution failed", status_code=500,
                                 metadata={"failure_type": type(exc).__name__}))
        sc.set_status("failed")
        sc.set_end_time(time.time())

    def _execute_admitted(self, sc, time_limit):
        if time_limit is not None and sc.get_time_limit() is None:
            sc.set_time_limit(time_limit)
        sc.set_status("executing")
        sc.set_start_time(time.time())
        self.logger.log(f"{sc.agent_name} is executing {sc.target} syscall.", "executing")
        try:
            if sc.target == "llm":
                response = self.llm.execute_llm_syscall(sc)
            else:
                manager = getattr(self, f"{sc.target}_manager")
                response = manager.address_request(sc)
            sc.set_response(response)
            finished = getattr(response, "finished", True)
            sc.set_status("done" if finished else "suspended")
            sc.set_end_time(time.time())
            return getattr(response, "status_code", 200), finished
        except Exception as exc:
            self._failed(sc, exc)
            return 500, True
        finally:
            service = getattr(self.tool_manager, "process_service", None)
            if service is not None and sc.agent_name in service.quarantined_agents:
                self._engine.quarantine_agent(sc.agent_name)

    @staticmethod
    def _finish(sc, code, error):
        try:
            if sc.get_response() is None and error is not None:
                sc.set_response(Response(error=error, status_code=code))
                sc.set_status("cancelled" if code == 503 else "failed")
                sc.set_end_time(time.time())
        finally:
            sc.event.set()

    def stop(self):
        if self.active:
            self.active = False
            self.drf_controller._rust.set_active(False)
            if self.processing_threads:
                self.stop_processing_threads()
            for target, queue in getattr(self, "_source_queues", {}).items():
                queue.route(partial(self._accept, target=target))
            self._engine.stop()
            if self._policy == "fifo":
                self._cloud_pool = None
        for target in ("llm", "memory", "storage", "tool"):
            if target in getattr(self, "_source_queues", {}):
                continue
            reader = getattr(self, f"get_{target}_syscall")
            while True:
                try:
                    sc = self._read(reader, 0.0)
                except (Empty, TypeError):
                    break
                if not self._is_wake_sentinel(sc):
                    self._cancel_syscall(sc)
