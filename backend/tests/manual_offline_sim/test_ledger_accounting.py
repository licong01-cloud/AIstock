from datetime import datetime
from decimal import Decimal
from pickle import dumps

import pytest

from backend.services.manual_offline_sim.ledger_accounting import ManualAccountLedger
from backend.services.trading_core.models import OrderSide

SYMBOL = "600000.SH"
DAY_ONE = datetime(2026, 1, 5, 10)
DAY_TWO = datetime(2026, 1, 6, 10)


def fill(ledger, side, price, when=DAY_ONE):
    return ledger.apply_fill(
        parent_order_id=f"p_{side.name}",
        symbol=SYMBOL,
        side=side,
        qty=100,
        price=Decimal(price),
        trade_time=when,
        receipt_confirmed_at=when,
    )


def assert_rejected(ledger, side, price, reason):
    before = dumps(ledger)
    fees = ledger.fee_calculator.export_states()
    with pytest.raises(ValueError, match=reason):
        fill(ledger, side, price)
    assert ledger.fee_calculator.export_states() == fees
    assert dumps(ledger) == before


def test_empty_sell_rejection_preserves_minimum_commission_on_retry():
    ledger = ManualAccountLedger(portfolio_id="a", initial_cash=Decimal("10000.00"))
    assert_rejected(ledger, OrderSide.SELL, "12", "SELL_EXCEEDS_HELD_QUANTITY")
    fill(ledger, OrderSide.BUY, "10")
    fill(ledger, OrderSide.BUY, "10.01")
    ledger.settle_trade_date(DAY_TWO.date())
    assert fill(ledger, OrderSide.SELL, "12", DAY_TWO).delta_commission == Decimal("5.00")
    assert fill(ledger, OrderSide.SELL, "12.01", DAY_TWO).delta_commission == 0
    assert ledger.cash_avail == Decimal("10388.76")
    assert not ledger.positions
    assert len(ledger.fee_breakdowns) == 4
    report = ledger.verify_daily_conservation(trade_date=DAY_TWO.date(), raw_marks={})
    assert report.residual_cny == 0


def test_insufficient_cash_preserves_buy_reservation():
    ledger = ManualAccountLedger(portfolio_id="a", initial_cash=Decimal("1100.00"))
    ledger.reserve_buy(
        parent_order_id="p_BUY", symbol=SYMBOL, qty=100, limit_price=Decimal("10"), timestamp=DAY_ONE
    )
    assert_rejected(ledger, OrderSide.BUY, "12", "INSUFFICIENT_CASH")
    assert fill(ledger, OrderSide.BUY, "10").delta_commission == Decimal("5.00")
    assert ledger.cash_frozen == 0
    assert ledger.cash_avail == Decimal("94.99")


def test_t1_rejection_preserves_locked_position_and_fees():
    ledger = ManualAccountLedger(portfolio_id="a", initial_cash=Decimal("10000.00"))
    fill(ledger, OrderSide.BUY, "10")
    assert_rejected(ledger, OrderSide.SELL, "12", "T1_LOCKED")
    ledger.settle_trade_date(DAY_TWO.date())
    assert fill(ledger, OrderSide.SELL, "12", DAY_TWO).delta_commission == Decimal("5.00")
