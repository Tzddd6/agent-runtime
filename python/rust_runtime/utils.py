"""Compatibility helpers for local Python schedulers and benchmark clients."""
import logging
import os
import sys
from uuid import uuid4


def generator_tool_call_id():
    return f'call_{uuid4().hex[:12]}'


def status_print(*args, **kwargs):
    try:
        print(*args, **kwargs)
        return True
    except (BrokenPipeError, ConnectionResetError):
        if kwargs.get('file') is None or kwargs.get('file') is sys.stdout:
            sys.stdout = open(os.devnull, 'w', encoding='utf-8')
        return False


class SafeStreamHandler(logging.StreamHandler):
    def __init__(self):
        super().__init__()
        self.dropped_logs = 0

    def handleError(self, _record):
        self.dropped_logs += 1


class SchedulerLogger:
    def __init__(self, name, log_mode='console'):
        self.name, self.log_mode = name, log_mode
        self._logger = logging.getLogger(f'aios.{name}')
        if not self._logger.handlers:
            handler = SafeStreamHandler()
            handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - [%(levelname)s] %(message)s'))
            self._logger.addHandler(handler)
            self._logger.setLevel(logging.INFO)
            self._logger.propagate = False

    @property
    def dropped_logs(self):
        return sum(getattr(handler, 'dropped_logs', 0) for handler in self._logger.handlers)

    def log(self, message, level='info'):
        if self.log_mode == 'silent':
            return
        target = {'error': logging.ERROR, 'failed': logging.ERROR,
                  'warning': logging.WARNING, 'warn': logging.WARNING}
        self._logger.log(target.get(level, logging.INFO), str(message).strip())
