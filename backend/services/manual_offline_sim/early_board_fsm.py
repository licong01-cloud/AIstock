"""Early board-price limit order FSM and late-report cancel reconciliation (C04)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, time
from decimal import Decimal
from enum import Enum
from typing import Literal

from backend.services.trading_core.models import OrderSide

from .data_pit_adapter import ObservedMinuteBar


class EarlyBoardState(str, Enum):
    IDLE = "IDLE"
    ELIGIBLE_OBSERVED = "ELIGIBLE_OBSERVED"
    EARLY_ORDER_ACTIVE = "EARLY_ORDER_ACTIVE"
    CANCEL_RECONCILING = "CANCEL_RECONCILING"
    UNRECONCILED = "UNRECONCILED"
    REMAINDER_READY_FOR_NORMAL_WINDOW = "REMAINDER_READY_FOR_NORMAL_WINDOW"
    COMPLETED = "COMPLETED"
    ABANDONED_TO_NORMAL_WINDOW = "ABANDONED_TO_NORMAL_WINDOW"


@dataclass(frozen=True)
class LateFillReport:
    report_id: str
    order_id: str
    symbol: str
    quantity: int
    fill_price: Decimal
    occurred_at: datetime
    reported_at: datetime
    verified_minute_evidence: bool
    belongs_to_order: bool


@dataclass
class EarlyBoardIntentTracker:
    """Tracks one original daily intent through early board trigger, cancel, and remainder rollback."""

    intent_id: str
    symbol: str
    side: OrderSide
    original_qty: int
    must_be_effective_before: time = time(14, 0, 0)
    state: EarlyBoardState = EarlyBoardState.IDLE
    early_attempts: int = 0
    early_order_id: str | None = None
    early_order_effective_at: datetime | None = None
    early_limit_price: Decimal | None = None
    verified_filled_qty: int = 0
    active_inflight_qty: int = 0
    cancel_requested_at: datetime | None = None
    cancel_confirmed_at: datetime | None = None
    normal_window_earliest_at: datetime | None = None
    last_reason: str = ""
    applied_report_ids: set[str] = field(default_factory=set)

    @property
    def early_sell_advances_normal_buy_window(self) -> Literal[False]:
        return False

    @property
    def re_orderable_qty(self) -> int:
        """Return safely re-orderable remainder for normal window.

        Strictly 0 while active, cancel-reconciling, or unreconciled.
        """
        if self.state in {
            EarlyBoardState.EARLY_ORDER_ACTIVE,
            EarlyBoardState.CANCEL_RECONCILING,
            EarlyBoardState.UNRECONCILED,
            EarlyBoardState.COMPLETED,
        }:
            return 0
        if self.state in {
            EarlyBoardState.IDLE,
            EarlyBoardState.ELIGIBLE_OBSERVED,
            EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW,
        }:
            return max(0, self.original_qty - self.verified_filled_qty - self.active_inflight_qty)
        # REMAINDER_READY_FOR_NORMAL_WINDOW
        return max(0, self.original_qty - self.verified_filled_qty - self.active_inflight_qty)

    def cap_replacement_qty(self, requested_qty: int) -> tuple[int, int]:
        """Cap a replacement/normal-window order quantity to safely re-orderable remainder.

        Returns ``(allowed_qty, deducted_qty)``. Strictly ``(0, requested_qty)`` whenever
        the intent is active, reconciling, unreconciled, or fully filled.
        """
        if requested_qty <= 0:
            return 0, 0
        allowed = min(requested_qty, self.re_orderable_qty)
        return allowed, requested_qty - allowed

    def observe_touch_and_recheck(
        self,
        *,
        trigger_bar: ObservedMinuteBar | None,
        recheck_bar: ObservedMinuteBar | None,
        expected_order_effective_at: datetime,
        order_id: str,
        has_available_cash: bool = True,
        has_free_seat: bool = True,
    ) -> EarlyBoardState:
        """Evaluate early board placement strictly before 14:00:00 after recheck."""
        if self.early_attempts >= 1:
            self.last_reason = "MAX_EARLY_ATTEMPTS_REACHED"
            return self.state

        if trigger_bar is None or recheck_bar is None:
            self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
            self.last_reason = "MISSING_VISIBLE_BOARD_BAR"
            return self.state

        if not trigger_bar.has_valid_units_and_bounds() or not recheck_bar.has_valid_units_and_bounds():
            self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
            self.last_reason = "BOARD_LIMIT_PRICE_UNKNOWN"
            return self.state

        if expected_order_effective_at.time() >= self.must_be_effective_before:
            self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
            self.last_reason = "EFFECTIVE_AT_OR_AFTER_1400_CUTOFF"
            return self.state

        if self.side == OrderSide.SELL:
            touched = trigger_bar.high >= trigger_bar.up_limit
            still_sealed = recheck_bar.close >= recheck_bar.up_limit and recheck_bar.high >= recheck_bar.up_limit
            board_price = recheck_bar.up_limit
        else:
            if not has_available_cash or not has_free_seat:
                self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
                self.last_reason = "EARLY_BUY_MISSING_CASH_OR_SEAT"
                return self.state
            touched = trigger_bar.low <= trigger_bar.down_limit
            still_sealed = recheck_bar.close <= recheck_bar.down_limit and recheck_bar.low <= recheck_bar.down_limit
            board_price = recheck_bar.down_limit

        if not touched:
            self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
            self.last_reason = "NO_FULL_MINUTE_BOARD_TOUCH"
            return self.state

        if not still_sealed:
            self.state = EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
            self.last_reason = "BOARD_OPENED_ON_RECHECK"
            return self.state

        self.early_attempts = 1
        self.early_order_id = order_id
        self.early_order_effective_at = expected_order_effective_at
        self.early_limit_price = board_price
        self.active_inflight_qty = self.original_qty - self.verified_filled_qty
        self.state = EarlyBoardState.EARLY_ORDER_ACTIVE
        self.last_reason = "EARLY_BOARD_ORDER_PLACED"
        return self.state

    def record_known_fill(self, qty: int) -> None:
        if qty < 0 or self.verified_filled_qty + qty > self.original_qty:
            raise ValueError("invalid known early fill quantity")
        self.verified_filled_qty += qty
        self.active_inflight_qty = max(0, self.original_qty - self.verified_filled_qty)
        if self.verified_filled_qty == self.original_qty:
            self.active_inflight_qty = 0
            self.state = EarlyBoardState.COMPLETED
            self.last_reason = "EARLY_ORDER_FULLY_FILLED"

    def request_cancel_remainder(self, requested_at: datetime) -> EarlyBoardState:
        """Freeze re-orderable quantity to 0 until cancel & late reports reconcile."""
        if self.state == EarlyBoardState.COMPLETED:
            return self.state
        if self.state != EarlyBoardState.EARLY_ORDER_ACTIVE:
            raise ValueError(f"cannot request cancel from state {self.state.value}")
        self.cancel_requested_at = requested_at
        self.state = EarlyBoardState.CANCEL_RECONCILING
        self.last_reason = "AWAITING_CANCEL_AND_LATE_FILL_RECONCILIATION"
        return self.state

    def reconcile_cancel_and_late_reports(
        self,
        *,
        cancel_confirmed_at: datetime | None,
        late_reports: list[LateFillReport],
        normal_window_base_at: datetime,
    ) -> EarlyBoardState:
        """Reconcile cancel confirmation and any pre-cancel late fill reports.

        Example (C04): original 1,000, known filled 300, verified late pre-cancel 100
        -> before reconciliation re_orderable_qty == 0; after reconciliation == 600.
        If cancel is unconfirmed or any late report lacks verification/ownership ->
        UNRECONCILED with re_orderable_qty == 0.
        """
        if self.state == EarlyBoardState.COMPLETED:
            return self.state
        if self.state not in {EarlyBoardState.CANCEL_RECONCILING, EarlyBoardState.UNRECONCILED}:
            raise ValueError(f"cannot reconcile cancel from state {self.state.value}")

        if cancel_confirmed_at is None:
            self.state = EarlyBoardState.UNRECONCILED
            self.last_reason = "CANCEL_CONFIRMATION_MISSING"
            return self.state

        for report in late_reports:
            if report.report_id in self.applied_report_ids:
                continue
            if (
                not report.verified_minute_evidence
                or not report.belongs_to_order
                or report.order_id != self.early_order_id
                or report.symbol != self.symbol
            ):
                self.state = EarlyBoardState.UNRECONCILED
                self.last_reason = "UNVERIFIED_OR_AMBIGUOUS_LATE_FILL_REPORT"
                return self.state
            if report.quantity < 0 or self.verified_filled_qty + report.quantity > self.original_qty:
                self.state = EarlyBoardState.UNRECONCILED
                self.last_reason = "LATE_FILL_EXCEEDS_ORIGINAL_QTY"
                return self.state

        for report in late_reports:
            if report.report_id in self.applied_report_ids:
                continue
            self.applied_report_ids.add(report.report_id)
            self.verified_filled_qty += report.quantity

        self.cancel_confirmed_at = cancel_confirmed_at
        self.active_inflight_qty = 0
        # Never backfill if cancel confirmation arrived after normal window start
        self.normal_window_earliest_at = max(normal_window_base_at, cancel_confirmed_at)
        if self.verified_filled_qty >= self.original_qty:
            self.state = EarlyBoardState.COMPLETED
            self.last_reason = "FILLED_AFTER_LATE_REPORT_RECONCILIATION"
        else:
            self.state = EarlyBoardState.REMAINDER_READY_FOR_NORMAL_WINDOW
            self.last_reason = "REMAINDER_ROLLED_BACK_TO_NORMAL_WINDOW"
        return self.state
