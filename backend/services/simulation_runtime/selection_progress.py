"""Per-future monotonic selection timing. Only verified node results renew progress."""

from contextvars import ContextVar
from datetime import UTC, datetime
from threading import Lock
import time

_current = ContextVar("simulation_selection_progress", default=None)


def node_completed() -> None:
    progress = _current.get()
    if progress is not None:
        progress.record_node()


class SelectionProgress:
    def __init__(self, *, queued: float, timeout: float, local_sim: bool):
        self.queued = queued
        self.timeout = timeout
        # Match the native WSL watchdog ceiling for an entire sequence of seeds.
        # Neither waiting in the pool nor scheduler polling counts as node progress.
        self.limit = max(3600.0, timeout) if local_sim else timeout
        self.local_sim = local_sim
        self.lock = Lock()
        self.start = self.last = self.end = None
        self.worker_started_at = None
        self.nodes = 0

    def run(self, worker, **kwargs):
        with self.lock:
            self.start = self.last = time.monotonic()
            self.worker_started_at = datetime.now(UTC).isoformat()
        token = _current.set(self)
        try:
            return worker(**kwargs)
        finally:
            _current.reset(token)
            with self.lock:
                self.end = time.monotonic()

    def record_node(self):
        with self.lock:
            self.nodes += 1
            self.last = time.monotonic()

    def snapshot(self, now: float):
        with self.lock:
            until = self.end if self.end is not None else now
            queued = max(0.0, (self.start if self.start is not None else until) - self.queued)
            work = max(0.0, until - self.start) if self.start is not None else 0.0
            idle = max(0.0, until - self.last) if self.last is not None else 0.0
            phase = "QUEUED" if self.start is None else "RUNNING" if self.end is None else "FINISHED"
            expired = None
            if not self.local_sim:
                if until - self.queued >= self.timeout:
                    expired = "ELAPSED"
            elif phase == "QUEUED" and queued >= self.limit:
                expired = "QUEUE"
            elif work >= self.limit:
                expired = "EXECUTION"
            elif idle >= self.timeout:
                expired = "NO_PROGRESS"
            return {
                "worker_phase": phase,
                "worker_started_at": self.worker_started_at,
                "queue_seconds": round(queued, 3),
                "execution_seconds": round(work, 3),
                "since_progress_seconds": round(idle, 3),
                "completed_nodes": self.nodes,
                "execution_limit_seconds": self.limit,
                "expired_budget": expired,
            }
