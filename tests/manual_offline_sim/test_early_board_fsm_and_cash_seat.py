"""C04 early-board FSM (1000-300-100=600, late unverified=0, anchor 14:30+300s) and C05 cash/seat separation tests."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import pytest

from backend.services.manual_offline_sim.contracts import FeeScheduleV1
from backend.services.manual_offline_sim.early_board_fsm import (
    EarlyBoardIntentTracker,
    EarlyBoardState,
    LateFillReport,
)
from backend.services.manual_offline_sim.ledger_accounting import ManualAccountLedger
from backend.services.trading_core.models import OrderSide
from ._fixtures import CST, make_bar


def test_c04_early_board_cancel_late_unverified_zero_and_verified_1000_300_100_equals_600() -> None:
    day = date(2026, 4, 7)
    sealed = make_bar(day, 10, 10, high="11.00", low="10.90", close="11.00", up_limit="11.00", down_limit="9.00")
    opened = make_bar(day, 10, 12, high="11.00", low="10.80", close="10.85", up_limit="11.00", down_limit="9.00")

    abandoned = EarlyBoardIntentTracker(intent_id="i_open", symbol="002840.SZ", side=OrderSide.SELL, original_qty=1000)
    assert abandoned.observe_touch_and_recheck(trigger_bar=sealed, recheck_bar=opened, expected_order_effective_at=datetime(2026, 4, 7, 10, 13, 0, tzinfo=CST), order_id="e_open") == EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW
    assert abandoned.re_orderable_qty == 1000

    late_cut = EarlyBoardIntentTracker(intent_id="i_cut", symbol="002840.SZ", side=OrderSide.SELL, original_qty=1000)
    assert late_cut.observe_touch_and_recheck(trigger_bar=sealed, recheck_bar=sealed, expected_order_effective_at=datetime(2026, 4, 7, 14, 0, 0, tzinfo=CST), order_id="e_cut") == EarlyBoardState.ABANDONED_TO_NORMAL_WINDOW

    tr = EarlyBoardIntentTracker(intent_id="i_main", symbol="002840.SZ", side=OrderSide.SELL, original_qty=1000)
    assert tr.early_sell_advances_normal_buy_window is False
    assert tr.observe_touch_and_recheck(trigger_bar=sealed, recheck_bar=sealed, expected_order_effective_at=datetime(2026, 4, 7, 10, 13, 0, tzinfo=CST), order_id="early_ord_1") == EarlyBoardState.EARLY_ORDER_ACTIVE
    assert tr.early_limit_price == Decimal("11.00")

    tr.record_known_fill(300)
    tr.request_cancel_remainder(datetime(2026, 4, 7, 14, 0, 20, tzinfo=CST))
    assert tr.state == EarlyBoardState.CANCEL_RECONCILING and tr.re_orderable_qty == 0

    normal_base = datetime(2026, 4, 7, 14, 30, 0, tzinfo=CST)
    bad_rep = LateFillReport("rep_bad", "early_ord_1", "002840.SZ", 100, Decimal("11.00"), datetime(2026, 4, 7, 13, 59, 0, tzinfo=CST), datetime(2026, 4, 7, 14, 1, 0, tzinfo=CST), False, True)
    assert tr.reconcile_cancel_and_late_reports(cancel_confirmed_at=datetime(2026, 4, 7, 14, 1, 15, tzinfo=CST), late_reports=[bad_rep], normal_window_base_at=normal_base) == EarlyBoardState.UNRECONCILED
    assert tr.re_orderable_qty == 0

    ok_rep = LateFillReport("rep_ok", "early_ord_1", "002840.SZ", 100, Decimal("11.00"), datetime(2026, 4, 7, 13, 59, 0, tzinfo=CST), datetime(2026, 4, 7, 14, 2, 0, tzinfo=CST), True, True)
    assert tr.reconcile_cancel_and_late_reports(cancel_confirmed_at=datetime(2026, 4, 7, 14, 2, 10, tzinfo=CST), late_reports=[ok_rep], normal_window_base_at=normal_base) == EarlyBoardState.REMAINDER_READY_FOR_NORMAL_WINDOW
    assert tr.re_orderable_qty == 600 and tr.normal_window_earliest_at == normal_base


def test_c04_no_normal_sell_anchor_is_1430_plus_300s() -> None:
    t = datetime(2026, 4, 7, 14, 30, 0, tzinfo=CST)
    assert ManualAccountLedger.compute_normal_buy_anchor(
        sell_start_at=t, no_normal_sell_anchor_at=t, last_normal_sell_confirm_at=None, first_positive_net_cash_at=None, wait_after_anchor_sec=300,
    ) == datetime(2026, 4, 7, 14, 35, 0, tzinfo=CST)


def test_c05_2026_04_07_partial_sell_does_not_release_seat_and_2026_01_07_fee_aware_shrink() -> None:
    ledger = ManualAccountLedger(portfolio_id="test_0407", initial_cash=Decimal("1000000.00"), seat_count=1)
    t_prev = datetime(2026, 4, 6, 14, 40, 0, tzinfo=CST)
    ledger.apply_fill(parent_order_id="b1", symbol="002840.SZ", side=OrderSide.BUY, qty=1000, price=Decimal("10.00"), trade_time=t_prev, receipt_confirmed_at=t_prev)
    ledger.settle_trade_date(date(2026, 4, 7))
    t_1438, t_1439 = datetime(2026, 4, 7, 14, 38, 0, tzinfo=CST), datetime(2026, 4, 7, 14, 39, 0, tzinfo=CST)
    ledger.apply_fill(parent_order_id="s1", symbol="002840.SZ", side=OrderSide.SELL, qty=600, price=Decimal("10.50"), trade_time=t_1438, receipt_confirmed_at=t_1438)
    assert ledger.free_seats == 0
    with pytest.raises(ValueError, match="NO_FREE_SEAT"):
        ledger.reserve_buy(parent_order_id="b2", symbol="002591.SZ", qty=100, limit_price=Decimal("10.00"), timestamp=t_1438)
    ledger.apply_fill(parent_order_id="s1", symbol="002840.SZ", side=OrderSide.SELL, qty=400, price=Decimal("10.50"), trade_time=t_1439, receipt_confirmed_at=t_1439)
    assert ledger.free_seats == 1
    assert any(ev.event_type == "SEAT_RELEASED" and ev.timestamp == t_1439 for ev in ledger.events)

    # 2026-01-07 300136.SZ fee-aware shrink 14,200 -> 13,800
    sched = FeeScheduleV1(fee_schedule_version="c05_shrink", commission_rate=Decimal("0.028"))
    l_0107 = ManualAccountLedger(portfolio_id="test_0107", initial_cash=Decimal("10000000.00"), seat_count=10, fee_schedule=sched)
    sized = l_0107.size_buy_quantity_with_fees(symbol="300136.SZ", target_budget_cny=Decimal("284000.00"), limit_price=Decimal("20.00"))
    assert sized == 13800
    assert Decimal(13800) * Decimal("20.00") + l_0107.fee_calculator.estimate_max_buy_fee(symbol="300136.SZ", qty=13800, limit_price=Decimal("20.00")) <= Decimal("284000.00")
    assert Decimal(13900) * Decimal("20.00") + l_0107.fee_calculator.estimate_max_buy_fee(symbol="300136.SZ", qty=13900, limit_price=Decimal("20.00")) > Decimal("284000.00")
