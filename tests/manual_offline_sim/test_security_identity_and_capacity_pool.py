"""C02/C03 security identity, PIT visibility, cross-section custody, C03-A/C03-B, and serial operator tests."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import pytest

from backend.services.manual_offline_sim.data_pit_adapter import (
    MinuteCustodyConflictError,
    MissingBarEvidence,
    ObservedMinuteBar,
    QuoteCustodyCatalog,
)
from backend.services.manual_offline_sim.operator_scheduler import (
    OperatorActionType,
    OperatorEvent,
    SingleOperatorScheduler,
)
from backend.services.manual_offline_sim.security_identity import (
    SecurityIdentityError,
    validate_canonical_security_id,
)
from backend.services.manual_offline_sim.shared_capacity_matcher import (
    AccountMinuteCapacityPool,
    SharedMinuteCapacityMatcher,
)
from backend.services.trading_core.models import OrderSide
from ._fixtures import CST, make_bar, make_order, make_registry


TRADE_DAY = date(2026, 4, 7)


def test_c03_a_unverified_competing_order_is_zero_and_rejects_lowercase_alias() -> None:
    """C03-A (REV_N_01BF96_DF0CD3): unverified competing order = 0 fill; lowercase 002840.sz & wrong exchange 002840.SH rejected."""
    reg = make_registry()
    matcher = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    with pytest.raises(SecurityIdentityError, match="NON_CANONICAL_SECURITY_ID"):
        validate_canonical_security_id("002840.sz", trade_date=TRADE_DAY, registry=reg)
    with pytest.raises(SecurityIdentityError, match="EXCHANGE_MAPPING_MISMATCH"):
        validate_canonical_security_id("002840.SH", trade_date=TRADE_DAY, registry=reg)

    bar_1431 = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.20", close="10.10", volume=200_000, amount="2020000.00")
    order_c03a = make_order(
        "ord_c03a", side=OrderSide.SELL, qty=1000, limit_price="10.05",
        effective_at=datetime(2026, 4, 7, 14, 30, 20, tzinfo=CST), unreconciled_competing=True,
    )
    out = matcher.match_minute(
        minute_bar=bar_1431, active_orders=[order_c03a],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar_1431),
    )
    assert out[0].filled_qty == 0 and out[0].evidence_level == "UNKNOWN" and out[0].reason_code == "UNVERIFIED_COMPETING_ORDER"


def test_c03_b_verified_competing_order_fills_legal_700() -> None:
    """C03-B: verified competing deduction (300 of 1000) fills exact legal remainder 700."""
    reg = make_registry()
    matcher = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    bar_1431 = make_bar(TRADE_DAY, 14, 31, low="10.00", high="10.20", close="10.10", volume=200_000, amount="2020000.00")
    order_c03b = make_order(
        "ord_c03b", side=OrderSide.SELL, qty=1000, remaining_qty=700, limit_price="10.05",
        effective_at=datetime(2026, 4, 7, 14, 30, 20, tzinfo=CST), competing_deduction=300,
    )
    out = matcher.match_minute(
        minute_bar=bar_1431, active_orders=[order_c03b],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=bar_1431),
    )
    assert out[0].filled_qty == 700 and out[0].remaining_qty_after == 0 and out[0].evidence_level == "SIMULATED_FILL_UNDER_FROZEN_PROXY"


@pytest.mark.parametrize("entry_point", ["order_submission", "order_chain", "minute_support", "full_pool", "checkpoint_recovery"])
def test_cross_sectional_minute_deletion_and_source_swap_rejected_across_all_5_entries(entry_point: str) -> None:
    reg = make_registry()
    catalog = QuoteCustodyCatalog(reg)
    b1 = make_bar(TRADE_DAY, 14, 31)
    b2 = make_bar(TRADE_DAY, 14, 32)
    catalog.seal_day(account_id="ACC_02", trade_date=TRADE_DAY, expected_symbols=["002840.SZ"], bars_by_symbol={"002840.SZ": [b1, b2]})
    assert isinstance(
        catalog.get_visible_bar(
            account_id="ACC_02", trade_date=TRADE_DAY, symbol="002840.SZ",
            minute_end_sec=b1.minute_end_sec, as_of=datetime(2026, 4, 7, 14, 33, 0, tzinfo=CST),
            entry_point="order_submission",
        ),
        ObservedMinuteBar,
    )
    with pytest.raises(MinuteCustodyConflictError, match="MINUTE_CONTENT_CONFLICT"):
        catalog.verify_cross_section_custody(account_id="ACC_02", trade_date=TRADE_DAY, symbol="002840.SZ", provided_bars=[b2], entry_point=entry_point)
    swapped = make_bar(TRADE_DAY, 14, 31, source_id="alternate_vendor_v2")
    with pytest.raises(MinuteCustodyConflictError, match="MINUTE_SOURCE_CONFLICT"):
        catalog.verify_cross_section_custody(account_id="ACC_02", trade_date=TRADE_DAY, symbol="002840.SZ", provided_bars=[swapped, b2], entry_point=entry_point)


def test_pit_visibility_timestamp_and_coverage_report_never_zero_fill() -> None:
    reg = make_registry()
    catalog = QuoteCustodyCatalog(reg)
    bar = make_bar(TRADE_DAY, 14, 31, receipt_offset_sec=8, avail_offset_sec=3)
    assert bar.visible_at == datetime(2026, 4, 7, 14, 32, 8, tzinfo=CST)
    cov = catalog.seal_day(account_id="ACC_02", trade_date=TRADE_DAY, expected_symbols=["002840.SZ", "002591.SZ"], bars_by_symbol={"002840.SZ": [bar]})
    assert cov.selection_complete is True and cov.minute_market_complete is False and cov.evidence_level == "UNKNOWN"
    early = catalog.get_visible_bar(
        account_id="ACC_02", trade_date=TRADE_DAY, symbol="002840.SZ",
        minute_end_sec=bar.minute_end_sec, as_of=datetime(2026, 4, 7, 14, 32, 7, tzinfo=CST),
    )
    assert isinstance(early, MissingBarEvidence) and early.evidence_level == "NA"
    missing = catalog.get_latest_visible_bar(
        account_id="ACC_02", trade_date=TRADE_DAY, symbol="002591.SZ", as_of=datetime(2026, 4, 7, 14, 55, 0, tzinfo=CST),
    )
    assert isinstance(missing, MissingBarEvidence) and missing.evidence_level == "UNKNOWN"


def test_single_operator_serial_scheduler_forbids_parallel_clicks_and_backfill() -> None:
    sched = SingleOperatorScheduler()
    t0, cutoff = datetime(2026, 4, 7, 14, 56, 30, tzinfo=CST), datetime(2026, 4, 7, 14, 57, 0, tzinfo=CST)
    for idx, sym in enumerate(("002840.SZ", "002591.SZ"), start=1):
        sched.enqueue_event(
            OperatorEvent(
                event_id=f"ev_{idx}", symbol=sym, action_type=OperatorActionType.NORMAL_SELL,
                market_occurred_at=t0 - timedelta(seconds=5), visible_at=t0, deadline_at=cutoff,
                duration_sec=20, frozen_plan_order=idx,
            )
        )
    res = sched.drain_all()
    assert res[0].status == "EXECUTED" and res[0].operator_click_at == datetime(2026, 4, 7, 14, 56, 50, tzinfo=CST)
    assert res[1].status == "MISSED_OPERATOR_BUSY" and res[1].operator_click_at is None
