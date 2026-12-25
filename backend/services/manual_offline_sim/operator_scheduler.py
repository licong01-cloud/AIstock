"""Single-operator serial action scheduler (C03/C04).

All symbols and both buy/sell sides share ONE operator timeline. No two actions
may be clicked in parallel or at the same second. Missed cutoffs are never backfilled.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
import heapq
from typing import Any, Literal


class OperatorActionType(str, Enum):
    CANCEL_RECONCILE = "CANCEL_RECONCILE"
    QUERY_STATUS = "QUERY_STATUS"
    EARLY_RECHECK = "EARLY_RECHECK"
    NORMAL_SELL = "NORMAL_SELL"
    NORMAL_BUY = "NORMAL_BUY"
    BATCH_REVIEW = "BATCH_REVIEW"


PRIORITY_TIER_BY_ACTION: dict[OperatorActionType, int] = {
    OperatorActionType.CANCEL_RECONCILE: 0,
    OperatorActionType.QUERY_STATUS: 0,
    OperatorActionType.EARLY_RECHECK: 1,
    OperatorActionType.BATCH_REVIEW: 1,
    OperatorActionType.NORMAL_SELL: 2,
    OperatorActionType.NORMAL_BUY: 3,
}


@dataclass(frozen=True)
class OperatorEvent:
    event_id: str
    symbol: str
    action_type: OperatorActionType
    market_occurred_at: datetime
    visible_at: datetime
    deadline_at: datetime
    duration_sec: int
    frozen_plan_order: int
    feedback_delay_sec: int = 65
    alert_delay_sec: int = 0
    payload: dict[str, Any] = field(default_factory=dict)

    @property
    def priority_tier(self) -> int:
        return PRIORITY_TIER_BY_ACTION[self.action_type]

    @property
    def ready_at(self) -> datetime:
        return self.visible_at + timedelta(seconds=self.alert_delay_sec)


@dataclass(frozen=True)
class OperatorActionRecord:
    event_id: str
    symbol: str
    action_type: OperatorActionType
    status: Literal["EXECUTED", "MISSED_OPERATOR_BUSY", "MISSED_CUTOFF", "SKIPPED_CONDITION_FAILED"]
    market_occurred_at: datetime
    visible_at: datetime
    operator_review_start_at: datetime | None
    operator_click_at: datetime | None
    order_effective_at: datetime | None
    receipt_confirmed_at: datetime | None
    reason: str = ""
    payload: dict[str, Any] = field(default_factory=dict)


class SingleOperatorScheduler:
    """Deterministic single-person serial queue across all symbols and directions."""

    def __init__(self, *, busy_until: datetime | None = None) -> None:
        self._busy_until: datetime | None = busy_until
        self._queue: list[tuple[datetime, int, int, str, OperatorEvent]] = []
        self._history: list[OperatorActionRecord] = []

    @property
    def busy_until(self) -> datetime | None:
        return self._busy_until

    @property
    def history(self) -> tuple[OperatorActionRecord, ...]:
        return tuple(self._history)

    def enqueue_event(self, event: OperatorEvent) -> None:
        if event.duration_sec <= 0:
            raise ValueError("operator action duration_sec must be positive")
        if event.visible_at < event.market_occurred_at:
            raise ValueError("visible_at cannot precede market_occurred_at (PIT violation)")
        heapq.heappush(
            self._queue,
            (event.ready_at, event.priority_tier, event.frozen_plan_order, event.event_id, event),
        )

    def _pick_next_ready_index(self, effective_clock: datetime) -> int:
        """Among all events ready by effective_clock, choose strictly by priority then frozen order."""
        eligible_indices = [
            idx for idx, item in enumerate(self._queue) if item[0] <= effective_clock
        ]
        if not eligible_indices:
            return 0
        best_idx = min(
            eligible_indices,
            key=lambda idx: (
                self._queue[idx][1],  # priority_tier
                self._queue[idx][2],  # frozen_plan_order
                self._queue[idx][0],  # ready_at
                self._queue[idx][3],  # event_id
            ),
        )
        return best_idx

    def next_executable_action(self) -> OperatorActionRecord | None:
        if not self._queue:
            return None
        earliest_ready = self._queue[0][0]
        effective_clock = (
            max(earliest_ready, self._busy_until) if self._busy_until is not None else earliest_ready
        )
        idx = self._pick_next_ready_index(effective_clock)
        _, _, _, _, event = self._queue.pop(idx)
        heapq.heapify(self._queue)

        review_start = (
            max(event.ready_at, self._busy_until) if self._busy_until is not None else event.ready_at
        )
        click_at = review_start + timedelta(seconds=event.duration_sec)

        if event.ready_at >= event.deadline_at:
            record = OperatorActionRecord(
                event_id=event.event_id,
                symbol=event.symbol,
                action_type=event.action_type,
                status="MISSED_CUTOFF",
                market_occurred_at=event.market_occurred_at,
                visible_at=event.visible_at,
                operator_review_start_at=None,
                operator_click_at=None,
                order_effective_at=None,
                receipt_confirmed_at=None,
                reason="EVENT_READY_AT_OR_AFTER_DEADLINE",
                payload=dict(event.payload),
            )
            self._history.append(record)
            return record

        if click_at >= event.deadline_at:
            status: Literal["MISSED_OPERATOR_BUSY", "MISSED_CUTOFF"] = (
                "MISSED_OPERATOR_BUSY"
                if (self._busy_until is not None and self._busy_until > event.ready_at)
                else "MISSED_CUTOFF"
            )
            record = OperatorActionRecord(
                event_id=event.event_id,
                symbol=event.symbol,
                action_type=event.action_type,
                status=status,
                market_occurred_at=event.market_occurred_at,
                visible_at=event.visible_at,
                operator_review_start_at=review_start,
                operator_click_at=None,
                order_effective_at=None,
                receipt_confirmed_at=None,
                reason="COMPLETION_EXCEEDS_DEADLINE",
                payload=dict(event.payload),
            )
            self._history.append(record)
            return record

        self._busy_until = click_at
        effective_at = click_at
        receipt_confirmed_at = effective_at + timedelta(seconds=event.feedback_delay_sec)
        record = OperatorActionRecord(
            event_id=event.event_id,
            symbol=event.symbol,
            action_type=event.action_type,
            status="EXECUTED",
            market_occurred_at=event.market_occurred_at,
            visible_at=event.visible_at,
            operator_review_start_at=review_start,
            operator_click_at=click_at,
            order_effective_at=effective_at,
            receipt_confirmed_at=receipt_confirmed_at,
            reason="EXECUTED_SERIAL",
            payload=dict(event.payload),
        )
        self._history.append(record)
        return record

    def drain_all(self) -> list[OperatorActionRecord]:
        results: list[OperatorActionRecord] = []
        while self._queue:
            rec = self.next_executable_action()
            if rec is not None:
                results.append(rec)
        return results
