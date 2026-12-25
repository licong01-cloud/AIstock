"""C06/C07/D-04 tests: single canonical fee debit, same-day corp actions, sold-out bonus receivables, delisting, attribution."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
import pytest

from backend.services.manual_offline_sim.attribution_engine import AccountReturnInput, AttributionEngine
from backend.services.manual_offline_sim.contracts import FeeScheduleV1
from backend.services.manual_offline_sim.ledger_accounting import (
    LedgerConservationError,
    ManualAccountLedger,
    SameDayCorpActionEvidence,
)
from backend.services.trading_core.corporate_actions import DistributionTerms
from backend.services.trading_core.models import OrderSide
from ._fixtures import CST


def test_single_canonical_fee_debit_no_double_charging_and_parent_order_identity() -> None:
    ledger = ManualAccountLedger(portfolio_id="acc_fee", initial_cash=Decimal("100000.00"), fee_schedule=FeeScheduleV1())
    t1 = datetime(2026, 5, 11, 14, 31, 0, tzinfo=CST)
    b1 = ledger.apply_fill(parent_order_id="p_1", symbol="600519.SH", side=OrderSide.BUY, qty=100, price=Decimal("20.00"), trade_time=t1, receipt_confirmed_at=t1)
    b2 = ledger.apply_fill(parent_order_id="p_1", symbol="600519.SH", side=OrderSide.BUY, qty=100, price=Decimal("20.00"), trade_time=t1 + timedelta(minutes=1), receipt_confirmed_at=t1 + timedelta(minutes=1))
    b3 = ledger.apply_fill(parent_order_id="p_2", symbol="600519.SH", side=OrderSide.BUY, qty=100, price=Decimal("20.00"), trade_time=t1 + timedelta(minutes=2), receipt_confirmed_at=t1 + timedelta(minutes=2))
    assert b1.delta_commission == Decimal("5.00") and b2.delta_commission == Decimal("0.00") and b3.delta_commission == Decimal("5.00")
    assert b1.stamp_tax == Decimal("0.00") and b1.transfer_fee == Decimal("0.02")
    assert ledger.cash_avail == Decimal("100000.00") - Decimal("6000.00") - (b1.total_fee + b2.total_fee + b3.total_fee)


def test_symmetric_corp_actions_same_day_visibility_and_sold_out_bonus_receivables() -> None:
    d_rec, d_ex, d_list = date(2026, 6, 10), date(2026, 6, 11), date(2026, 6, 12)
    t_ok = DistributionTerms(symbol="002840.SZ", known_at=d_rec, record_date=d_rec, ex_date=d_ex, cash_pay_date=d_ex, stock_list_date=d_list, cash_yuan_per_record_share=Decimal("0.50"), stock_per_record_share=Decimal("0.20"), source_rows_sha256="a" * 64, terms_sha256="b" * 64)
    t_unv = DistributionTerms(symbol="002840.SZ", known_at=d_rec, record_date=d_rec, ex_date=d_ex, cash_pay_date=d_ex, stock_list_date=None, cash_yuan_per_record_share=Decimal("0.10"), stock_per_record_share=Decimal("0"), source_rows_sha256="c" * 64, terms_sha256="d" * 64)

    ledger = ManualAccountLedger(portfolio_id="acc_ca", initial_cash=Decimal("100000.00"))
    t_buy = datetime(2026, 6, 9, 14, 40, 0, tzinfo=CST)
    ledger.apply_fill(parent_order_id="buy_ca", symbol="002840.SZ", side=OrderSide.BUY, qty=1000, price=Decimal("10.00"), trade_time=t_buy, receipt_confirmed_at=t_buy)
    ledger.settle_trade_date(d_rec)
    ledger.advance_corporate_actions(trade_date=d_rec, phase="OPEN", record_terms=(), record_source_sha256="e" * 64)
    ledger.advance_corporate_actions(
        trade_date=d_rec, phase="CLOSE", record_terms=[t_ok, t_unv], record_source_sha256="e" * 64,
        same_day_evidence={t_ok.terms_sha256: SameDayCorpActionEvidence(t_ok.terms_sha256, datetime(2026, 6, 10, 8, 30, 0, tzinfo=CST), datetime(2026, 6, 10, 15, 0, 0, tzinfo=CST), True)},
    )
    assert len(ledger.unverified_corp_action_evidence) == 1 and ledger.unverified_corp_action_evidence[0]["status"] == "UNVERIFIED_CORP_ACTION_EVIDENCE"

    cash_pre = ledger.cash_avail
    ledger.advance_corporate_actions(trade_date=d_ex, phase="OPEN", record_terms=(), record_source_sha256="f" * 64)
    assert ledger.cash_avail == cash_pre + Decimal("500.00")

    # Sell 100% of original shares on ex-date; conservation MUST preserve 200 in-flight bonus share receivables!
    t_sell = datetime(2026, 6, 11, 14, 35, 0, tzinfo=CST)
    ledger.apply_fill(parent_order_id="sell_ex", symbol="002840.SZ", side=OrderSide.SELL, qty=1000, price=Decimal("8.00"), trade_time=t_sell, receipt_confirmed_at=t_sell)
    assert "002840.SZ" not in ledger.positions
    ledger.advance_corporate_actions(trade_date=d_ex, phase="CLOSE", record_terms=(), record_source_sha256="f" * 64)
    cons_ex = ledger.verify_daily_conservation(trade_date=d_ex, raw_marks={"002840.SZ": Decimal("8.10")})
    assert cons_ex.physical_holdings_mv == Decimal("0.00") and cons_ex.verified_in_flight_shares_receivable_mv == Decimal("1620.00") and cons_ex.residual_cny <= Decimal("0.01")
    ledger.advance_corporate_actions(trade_date=d_list, phase="OPEN", record_terms=(), record_source_sha256="1" * 64)
    assert ledger.positions["002840.SZ"].quantity == 200


def test_delisted_frozen_unknown_recovery_and_no_definitive_winner_attribution() -> None:
    ledger = ManualAccountLedger(portfolio_id="acc_del", initial_cash=Decimal("100000.00"), seat_count=2)
    t_buy = datetime(2026, 6, 1, 14, 35, 0, tzinfo=CST)
    ledger.apply_fill(parent_order_id="b_del", symbol="002840.SZ", side=OrderSide.BUY, qty=1000, price=Decimal("5.00"), trade_time=t_buy, receipt_confirmed_at=t_buy)
    cash_before = ledger.cash_avail
    rec = ledger.freeze_delisted_position(symbol="002840.SZ", delist_date=date(2026, 6, 15), last_verified_close=Decimal("4.20"), last_verified_close_date=date(2026, 6, 12))
    assert rec.status == "DELISTED_FROZEN" and rec.recovery_status == "UNKNOWN_RECOVERY"
    assert ledger.cash_avail == cash_before and ledger.free_seats == 1

    cons = ledger.verify_daily_conservation(trade_date=date(2026, 6, 15), raw_marks={})
    sens = cons.delisted_sensitivity[0]
    assert cons.has_unknown_recovery is True and sens["zero_recovery_scenario_cny"] == "0.00" and sens["dated_last_close_reference_scenario_cny"] == "4200.00"
    assert sens["is_provable_upper_bound"] is False and sens["provable_bounds_status"] == "UNKNOWN"
    with pytest.raises(LedgerConservationError):
        ledger.verify_daily_conservation(trade_date=date(2026, 6, 15), raw_marks={}, expected_nav=cons.nav_verified + Decimal("1.00"))

    # P1-3: Independent cash corruption & duplicate share overlap MUST fail conservation even without expected_nav!
    corrupted = ManualAccountLedger(portfolio_id="acc_corr", initial_cash=Decimal("100000.00"))
    corrupted.cash_avail += Decimal("100.00")
    with pytest.raises(LedgerConservationError):
        corrupted.verify_daily_conservation(trade_date=date(2026, 6, 15), raw_marks={})

    dup_l = ManualAccountLedger(portfolio_id="acc_dup", initial_cash=Decimal("100000.00"))
    dup_l.apply_fill(parent_order_id="b1", symbol="002840.SZ", side=OrderSide.BUY, qty=1000, price=Decimal("10.00"), trade_time=t_buy, receipt_confirmed_at=t_buy)
    dup_l._expected_physical_qty["002840.SZ"] = 900  # Unexplained physical/entitlement discrepancy
    with pytest.raises(LedgerConservationError, match="PHYSICAL_POSITION_RECONCILIATION_MISMATCH"):
        dup_l.verify_daily_conservation(trade_date=date(2026, 6, 1), raw_marks={"002840.SZ": Decimal("10.00")})

    attr = AttributionEngine()
    assert attr.rule_unification_impact(r01_unified_twap=Decimal("0.08"), r_hist_twap=Decimal("0.12"), r02_unified_manual=Decimal("0.06"), r_hist_manual=Decimal("0.06"))["delta_twap_rule"] == Decimal("-0.04")
    cand = attr.evaluate_candidate(r01=Decimal("0.08"), r02=Decimal("0.06"), candidate_slot="03", r_i=Decimal("0.06"))
    assert cand.manual_gain_vs_02 == Decimal("0.00") and cand.signed_gap_to_twap_01 == Decimal("-0.02")

    inter = attr.compute_interactions({"02": Decimal("0.06"), "03": Decimal("0.07"), "04": Decimal("0.065"), "05": Decimal("0.072"), "06": Decimal("0.063"), "07": Decimal("0.064"), "08": Decimal("0.070"), "09": Decimal("0.085"), "10": Decimal("0.088")})
    assert inter == {"I_early": Decimal("-0.003"), "I_res": Decimal("0.003"), "I_all": Decimal("0.003"), "delta_repl": Decimal("0.003")}

    ranking = attr.rank_accounts_with_uncertainty([
        AccountReturnInput("02", Decimal("0.06"), has_unknown_recovery=True, zero_recovery_return=Decimal("0.05"), dated_last_close_return=Decimal("0.065"), dated_last_close_as_of="2026-06-12", unprovable_upper_bound=True),
        AccountReturnInput("05", Decimal("0.07")),
    ])
    assert ranking.verdict == "NO_DEFINITIVE_WINNER" and ranking.sensitivity_scenarios["02"]["is_provable_upper_bound"] is False
