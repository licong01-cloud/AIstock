"""Scheduler-specific transition ownership for the causal LocalSIM minute loop."""

from datetime import datetime, time

from backend.services.simulation_execution.localsim import LocalSimBackend


class SchedulerLocalSimBackend(LocalSimBackend):
    """Expire an unchanged capital wait as one transition on the closing tick."""

    def advance_realtime_execution(self, *, as_of_time: datetime):
        if as_of_time.time() < time(15):
            return super().advance_realtime_execution(as_of_time=as_of_time)
        # A new bar can leave an existing capital wait completely unchanged.
        # Capture its exact predecessor before the broker evaluates the bar.
        with self._lock:
            self._closing_predecessors = {
                state.state_id: state.state_hash
                for state in self.export_execution_snapshot()["execution_states"]
                if not state.is_terminal
            }
            try:
                return super().advance_realtime_execution(as_of_time=as_of_time)
            finally:
                del self._closing_predecessors

    def _expire_residual_after_complete_close(self, *, state, increment_sequence, **kwargs):
        unchanged = getattr(self, "_closing_predecessors", {}).get(state.state_id) == state.state_hash
        # Delegate all close-bar, suspension, residual and identity checks.
        # Never rewrite an emitted state or relax the repository CAS.
        return super()._expire_residual_after_complete_close(
            state=state,
            increment_sequence=increment_sequence or unchanged,
            **kwargs,
        )
