"""D-06 / C03 deterministic static fixtures: strict next-minute rule, pricing formulas, partial-fill remainder, TWAP pure slices."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import pytest

from backend.services.manual_offline_sim.data_pit_adapter import QuoteCustodyCatalog
from backend.services.manual_offline_sim.shared_capacity_matcher import (
    AccountMinuteCapacityPool,
    SharedMinuteCapacityMatcher,
    generate_twap_pure_slices,
    validate_declared_order_qty,
)
from backend.services.trading_core.models import OrderSide
from ._fixtures import CST, make_bar, make_order, make_registry


TRADE_DAY = date(2026, 5, 11)


def test_strict_next_complete_minute_rule_including_equality_recovery_and_cutoff() -> None:
    """D-06: bar.start > order_effective_at (14:30:25 -> 14:31; equality 14:31:00 -> 14:32; cutoff -> 0 fill + rollback)."""
    reg = make_registry()
    matcher = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    b1430 = make_bar(TRADE_DAY, 14, 30, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    b1431 = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.30", close="10.15", amount="1015000.00")
    b1432 = make_bar(TRADE_DAY, 14, 32, low="10.00", high="10.30", close="10.18", amount="1018000.00")

    o_mid = make_order("o_143025", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 25, tzinfo=CST))
    r0 = matcher.match_minute(minute_bar=b1430, active_orders=[o_mid], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b1430))
    assert r0[0].filled_qty == 0 and r0[0].reason_code == "BAR_NOT_STRICTLY_AFTER_EFFECTIVE_AT"
    r1 = matcher.match_minute(minute_bar=b1431, active_orders=[o_mid], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b1431))
    assert r1[0].filled_qty == 500 and r1[0].bar_start == b1431.bar_start
    assert r1[0].receipt_confirmed_at is not None and r1[0].receipt_confirmed_at >= b1431.visible_at and r1[0].receipt_confirmed_at > b1431.bar_end

    o_eq = make_order("o_143100_eq", limit_price="10.20", effective_at=datetime(2026, 5, 11, 14, 31, 0, tzinfo=CST), is_recovered=True)
    req1 = matcher.match_minute(minute_bar=b1431, active_orders=[o_eq], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b1431), entry_point="checkpoint_recovery")
    assert req1[0].filled_qty == 0 and req1[0].reason_code == "BAR_NOT_STRICTLY_AFTER_EFFECTIVE_AT"
    req2 = matcher.match_minute(minute_bar=b1432, active_orders=[o_eq], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b1432), entry_point="checkpoint_recovery")
    assert req2[0].filled_qty == 500 and req2[0].bar_start == b1432.bar_start

    late_o = make_order("o_late", side=OrderSide.SELL, qty=400, limit_price="10.10", effective_at=datetime(2026, 5, 11, 14, 56, 10, tzinfo=CST))
    late_res = matcher.match_order_across_bars(order=late_o, day_bars=[make_bar(TRADE_DAY, 14, 56), make_bar(TRADE_DAY, 14, 57)])
    assert len(late_res) == 1 and late_res[0].filled_qty == 0 and late_res[0].unfilled_rolled_back is True


def test_normal_limit_and_preplaced_board_price_and_ref_price_fail_closed() -> None:
    reg = make_registry()
    matcher = SharedMinuteCapacityMatcher(registry=reg, ref_price_source="FROZEN_1MIN_RAW_VWAP")
    bar = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.40", close="10.30", volume=100_000, amount="1025000.00")
    t_eff = datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)

    # Normal BUY & SELL formulas
    bt = matcher.match_minute(minute_bar=bar, active_orders=[make_order("bt", qty=200, limit_price="10.20", effective_at=t_eff)], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar))
    bw = matcher.match_minute(minute_bar=bar, active_orders=[make_order("bw", qty=200, limit_price="10.35", effective_at=t_eff)], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar))
    st = matcher.match_minute(minute_bar=bar, active_orders=[make_order("st", side=OrderSide.SELL, qty=200, limit_price="10.30", effective_at=t_eff)], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar))
    assert bt[0].exec_price == Decimal("10.20") and bw[0].exec_price == Decimal("10.25") and st[0].exec_price == Decimal("10.30")

    # Pre-placed board-price orders: strictly exact up_limit / down_limit + capacity cap + ZERO re-rounding of partial remainder!
    b_board = make_bar(TRADE_DAY, 10, 15, low="9.00", high="11.00", close="10.00", volume=50_000, amount="500000.00")
    es = make_order("es", account_id="ACC_03", side=OrderSide.SELL, qty=1000, limit_price="11.00", effective_at=datetime(2026, 5, 11, 10, 14, 30, tzinfo=CST), is_early_board=True)
    res_es = matcher.match_minute(minute_bar=b_board, active_orders=[es], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_03", bar=b_board))
    assert res_es[0].exec_price == Decimal("11.00") and res_es[0].filled_qty == 454 and res_es[0].remaining_qty_after == 546
    assert es.filled_qty == 454 and es.remaining_qty == 546 and res_es[0].evidence_level == "SIMULATED_FILL_UNDER_FROZEN_PROXY"

    eb = make_order("eb", account_id="ACC_04", side=OrderSide.BUY, qty=1000, limit_price="9.00", effective_at=datetime(2026, 5, 11, 10, 14, 30, tzinfo=CST), is_early_board=True)
    res_eb = matcher.match_minute(minute_bar=b_board, active_orders=[eb], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_04", bar=b_board))
    assert res_eb[0].exec_price == Decimal("9.00") and res_eb[0].filled_qty == 500

    # Invalid ref_exec_price (out-of-range VWAP) -> fail-closed UNFILLABLE / UNKNOWN
    bad_bar = make_bar(TRADE_DAY, 14, 35, low="10.00", high="10.40", close="10.20", volume=100_000, amount="1500000.00")
    out_bad = matcher.match_minute(
        minute_bar=bad_bar, active_orders=[make_order("ob", qty=100, limit_price="10.30", effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST))],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bad_bar),
    )
    assert out_bad[0].filled_qty == 0 and out_bad[0].evidence_level == "UNKNOWN" and out_bad[0].reason_code == "UNFILLABLE_MISSING_OR_INVALID_REF_PRICE"


def test_declared_lot_size_vs_partial_fill_remainder_and_same_fixture_twap_vs_manual_independence() -> None:
    """Exact same static fixtures verify BOTH Account 01 pure TWAP slices and Account 02 manual with zero cross-account contention."""
    reg = make_registry()
    assert validate_declared_order_qty(symbol="002840.SZ", side=OrderSide.BUY, qty=300) == 300
    assert validate_declared_order_qty(symbol="688001.SH", side=OrderSide.BUY, qty=203) == 203
    assert validate_declared_order_qty(symbol="002840.SZ", side=OrderSide.SELL, qty=47, held_qty=47) == 47
    with pytest.raises(ValueError):
        validate_declared_order_qty(symbol="002840.SZ", side=OrderSide.BUY, qty=150)

    bars = [
        make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.30", close="10.15", volume=40_000, amount="406000.00"),
        make_bar(TRADE_DAY, 14, 32, low="10.00", high="10.30", close="10.20", volume=40_000, amount="408000.00"),
        make_bar(TRADE_DAY, 14, 33, low="10.00", high="10.30", close="10.18", volume=40_000, amount="407200.00"),
    ]
    twap_slices = generate_twap_pure_slices(
        account_id="ACC_01", parent_order_id="p_twap_01", symbol="002840.SZ", side=OrderSide.BUY,
        total_qty=600, limit_price=Decimal("10.25"), slice_schedule_bars=bars, split_count=3,
    )
    assert sum(s.original_qty for s in twap_slices) == 600 and all(s.is_twap_slice for s in twap_slices)

    m01 = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    m02 = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    twap_filled = sum(
        r.filled_qty
        for slc, bar in zip(twap_slices, bars)
        for r in m01.match_minute(minute_bar=bar, active_orders=[slc], capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_01", bar=bar))
    )
    m_order = make_order("m_02", qty=600, limit_price="10.25", effective_at=datetime(2026, 5, 11, 14, 30, 30, tzinfo=CST))
    m_outcomes = m02.match_order_across_bars(order=m_order, day_bars=bars)
    assert twap_filled == 600 and sum(o.filled_qty for o in m_outcomes) == 600
    assert len([o for o in m_outcomes if o.filled_qty > 0]) == 2


def test_p1_2_matcher_rejects_forged_exemption_flags_and_enforces_min_feedback_delay_floor() -> None:
    """P1-2: Caller-forged recovery/prior-fill/reconciled flags cannot bypass board-lot admission; partial fill remainder & delay floor honored."""
    from datetime import timedelta

    reg = make_registry()
    matcher = SharedMinuteCapacityMatcher(registry=reg, account_feedback_delay_sec=65)
    bar = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.40", close="10.20", volume=50_000, amount="510000.00", receipt_offset_sec=0)
    bar2 = make_bar(TRADE_DAY, 14, 32, low="10.00", high="10.40", close="10.20", volume=100_000, amount="1020000.00", receipt_offset_sec=0)
    t_eff = datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)

    # Forged flags on odd-lot BUY / SELL rejected in BOTH admit_new_order and direct match_minute!
    forged_cases = [
        make_order("f_rec_buy", qty=150, limit_price="10.25", effective_at=t_eff, is_recovered=True),
        make_order("f_ded_buy", qty=200, remaining_qty=150, limit_price="10.25", effective_at=t_eff, competing_deduction=50),
        make_order("f_rec_sell", side=OrderSide.SELL, qty=150, limit_price="10.15", effective_at=t_eff, is_recovered=True),
    ]
    for bad in forged_cases:
        with pytest.raises(ValueError, match="violates board-lot rule|UNVERIFIED_LOT_EXEMPTION"):
            matcher.admit_new_order(bad, held_qty=0)
        with pytest.raises(ValueError, match="violates board-lot rule|UNVERIFIED_LOT_EXEMPTION"):
            matcher.match_minute(
                minute_bar=bar, active_orders=[bad],
                capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar),
            )

    # Legitimate partial fill (1000 -> 500 filled, 500 remaining, or 1000 -> 454 filled, 546 remaining) stamps verified proof & succeeds next minute
    b_cap = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.40", close="10.20", volume=45_400, amount="463080.00", receipt_offset_sec=0)
    legit = make_order("legit_1000", qty=1000, limit_price="10.25", effective_at=t_eff)
    r1 = matcher.match_minute(
        minute_bar=b_cap, active_orders=[legit],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b_cap),
        min_feedback_delay_sec=120,
    )
    assert r1[0].filled_qty == 454 and legit.remaining_qty == 546
    assert r1[0].receipt_confirmed_at == b_cap.bar_start + timedelta(seconds=120)

    r2 = matcher.match_minute(
        minute_bar=bar2, active_orders=[legit],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar2),
        min_feedback_delay_sec=120,
    )
    assert r2[0].filled_qty == 546 and legit.remaining_qty == 0
    assert r2[0].receipt_confirmed_at == bar2.bar_start + timedelta(seconds=120)
