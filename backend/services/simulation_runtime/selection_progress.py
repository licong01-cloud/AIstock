"""Per-future monotonic selection timing. Only verified node results renew progress."""

from contextvars import ContextVar
from datetime import UTC, datetime
from threading import Lock
import time

from backend.services.trading_core.errors import ArtifactGenerationFailedError

_current = ContextVar("simulation_selection_progress", default=None)


class SelectionBudgetExpired(ArtifactGenerationFailedError):
    """Cooperative stop at a worker boundary, enriched by the owning scheduler."""


def check_budget() -> None:
    progress = _current.get()
    if progress is not None:
        progress.check_budget()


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
        self.expired = []

    def run(self, worker, **kwargs):
        with self.lock:
            now = time.monotonic()
            self._check(now)
            self.start = self.last = now
            self.worker_started_at = datetime.now(UTC).isoformat()
        token = _current.set(self)
        try:
            result = worker(**kwargs)
        finally:
            _current.reset(token)
            with self.lock:
                self.end = time.monotonic()
                # Never mask a real worker exception with a deadline exception.
                self._timing(self.end)
        with self.lock:
            self._check(self.end)
        return result

    def _check(self, now):
        if self.local_sim:
            timing = self._timing(now)
            if timing["expired_budget"]:
                raise SelectionBudgetExpired("LocalSIM selection budget expired", context={
                    **timing, "reason_code": "SIMULATION_SELECTION_INFERENCE_TIMEOUT",
                    "failure_stage": "SELECTION_INFERENCE", "thread_isolated": True,
                })

    def check_budget(self):
        with self.lock:
            self._check(time.monotonic())

    def record_node(self):
        with self.lock:
            now = time.monotonic()
            self._check(now)
            self.nodes += 1
            self.last = now

    def snapshot(self, now: float):
        with self.lock:
            return self._timing(now)

    def _timing(self, now):
        until = self.end if self.end is not None else now
        queued = max(0.0, (self.start if self.start is not None else until) - self.queued)
        work = max(0.0, until - self.start) if self.start is not None else 0.0
        idle = max(0.0, until - self.last) if self.last is not None else 0.0
        if not self.local_sim:
            if until - self.queued >= self.timeout and not self.expired:
                self.expired.append("ELAPSED")
        elif self.start is None:
            if queued >= self.limit and not self.expired:
                self.expired.append("QUEUE")
                self.end = until
        else:
            # Keep the first overrun even when the absolute ceiling later wins.
            if idle >= self.timeout and self.last + self.timeout < self.start + self.limit and not self.expired:
                self.expired.append("NO_PROGRESS")
            if work >= self.limit and "EXECUTION" not in self.expired:
                self.expired.append("EXECUTION")
        return {
            "worker_phase": "FINISHED" if self.end is not None else "QUEUED" if self.start is None else "RUNNING",
            "worker_started_at": self.worker_started_at,
            "queue_seconds": round(queued, 3),
            "execution_seconds": round(work, 3),
            "since_progress_seconds": round(idle, 3),
            "completed_nodes": self.nodes,
            "execution_limit_seconds": self.limit,
            "expired_budget": self.expired[-1] if self.expired else None,
            "expired_budgets": list(self.expired),
        }
