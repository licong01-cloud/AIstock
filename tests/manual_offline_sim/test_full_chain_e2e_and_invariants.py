"""Comprehensive full-chain E2E acceptance, fault-injection, cross-symbol settlement, and C01-C08 invariant suite."""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
import json
from pathlib import Path
from typing import Any
import pytest

from backend.services.manual_offline_sim import (
    AccountMinuteCapacityPool,
    AttributionEngine,
    BaseRuleContractV1,
    CheckpointStore,
    ManualConfigValidationError,
    ManualOfflineSimulator,
    ManualPlanCompiler,
    ManualSimArchiveBridge,
    ManualSimClaimAuthority,
    MatcherOrder,
    QuoteCustodyCatalog,
    SecurityRegistryEntry,
    SharedMinuteCapacityMatcher,
    TradeDateSecurityRegistry,
    build_ten_account_scenarios,
    compile_ten_accounts,
    render_account_report_markdown,
    render_ten_account_summary_markdown,
)
from backend.services.manual_offline_sim.checkpoint_store import CheckpointError, ClaimAuthorityError
from backend.services.manual_offline_sim.operator_scheduler import OperatorActionType, OperatorEvent
from backend.services.qe_archive.semantic_identity import decide_duplicate, parse_identity
from backend.services.trading_core.corporate_actions import DistributionTerms
from backend.services.trading_core.models import OrderSide
from scripts.manual_offline_sim_cli import main as cli_main
from ._fixtures import CST, InMemoryQEArchiveRepo, make_bar, make_base_contract, make_order


def _extended_registry() -> TradeDateSecurityRegistry:
    return TradeDateSecurityRegistry(
        [
            SecurityRegistryEntry("002840.SZ", "SZ", date(2017, 1, 1)),
            SecurityRegistryEntry("002591.SZ", "SZ", date(2011, 1, 1)),
            SecurityRegistryEntry("300136.SZ", "SZ", date(2010, 1, 1)),
            SecurityRegistryEntry("600519.SH", "SH", date(2001, 8, 27)),
            SecurityRegistryEntry("688001.SH", "SH", date(2019, 7, 22)),
        ]
    )


def _distinct_lookups(identity_sha: str) -> dict[str, dict[str, str]]:
    return {
        "warehouse_lookup": {"state": "NO_MATCH", "identity_sha256": identity_sha},
        "in_flight_lookup": {"state": "NO_MATCH", "identity_sha256": identity_sha},
    }


def test_cross_symbol_chronological_sell_to_buy_settlement_clock(tmp_path: Path) -> None:
    """GAP-AI-1: Selling 600519.SH releases cash & seat at receipt_confirmed_at for 002840.SZ BUY; premature BUY before confirm fails closed."""
    reg = _extended_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    # 1-seat contract so seat turnover strictly depends on sell confirmation before buy!
    base = BaseRuleContractV1(
        contract_id="BASE_CROSS_SYM",
        dataset_release="fixture_cross_sym",
        dataset_manifest_sha256="f003224d" + "0" * 56,
        upstream_selection_sha256="1" * 64,
        date_start=d1,
        date_end=d2,
        initial_cash_cny=Decimal("100000.00"),
        seat_count=1,
        seat_target_weight=Decimal("0.90"),
        cash_buffer_ratio=Decimal("0.10"),
        account_feedback_delay_sec=65,
        security_registry_sha256=reg.registry_sha256,
        corporate_action_asset_sha256="c" * 64,
    )
    plan02 = compile_ten_accounts(base)["02"]

    # Day 1: buy 600519.SH (occupies the sole seat, ~80,000 CNY)
    b1_600 = make_bar(d1, 14, 31, symbol="600519.SH", low="79.50", high="80.50", close="80.00", volume=200_000, amount="16000000.00", up_limit="88.00", down_limit="72.00")
    b1_002 = make_bar(d1, 14, 31, symbol="002840.SZ", low="9.90", high="10.10", close="10.00", volume=200_000, amount="2000000.00")

    # Day 2: sell 600519.SH at 14:30:20 -> fills 14:31 bar -> confirms at 14:32:05 (65s floor)
    b2_600_31 = make_bar(d2, 14, 31, symbol="600519.SH", low="81.50", high="82.50", close="82.00", volume=200_000, amount="16400000.00", up_limit="88.00", down_limit="72.00", receipt_offset_sec=0)
    b2_002_32 = make_bar(d2, 14, 32, symbol="002840.SZ", low="9.90", high="10.20", close="10.00", volume=200_000, amount="2000000.00", receipt_offset_sec=0)
    b2_002_38 = make_bar(d2, 14, 38, symbol="002840.SZ", low="9.90", high="10.20", close="10.10", volume=200_000, amount="2020000.00", receipt_offset_sec=0)

    bars = {
        d1: {"600519.SH": [b1_600], "002840.SZ": [b1_002]},
        d2: {"600519.SH": [b2_600_31], "002840.SZ": [b2_002_32, b2_002_38]},
    }
    marks = {
        d1: {"600519.SH": Decimal("80.00"), "002840.SZ": Decimal("10.00")},
        d2: {"600519.SH": Decimal("82.00"), "002840.SZ": Decimal("10.10")},
    }

    # Case A: Premature BUY of 002840.SZ at 14:31:30 (BEFORE 600519.SH confirm at 14:32:05) -> MUST FAIL CLOSED!
    auth_bad = ManualSimClaimAuthority(tmp_path / "hub_bad.sqlite")
    cid_bad = auth_bad.claim_slot(
        auth_group_id="G_CS", account_slot="02",
        canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256,
        job_name="premature_buy", enforce_sequential_gate=False,
    ).claim_id
    with pytest.raises(ValueError, match="NO_FREE_SEAT"):
        ManualOfflineSimulator(work_dir=tmp_path / "w_bad").run_account(
            plan=plan02, claim_id=cid_bad, auth_group_id="G_CS", claim_authority=auth_bad,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={
                d1: [make_order("b_600", symbol="600519.SH", qty=1000, limit_price="80.50", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))],
                d2: [
                    make_order("s_600", symbol="600519.SH", side=OrderSide.SELL, qty=1000, limit_price="81.50", effective_at=datetime(2026, 5, 12, 14, 30, 20, tzinfo=CST)),
                    make_order("b_002_early", symbol="002840.SZ", side=OrderSide.BUY, qty=2000, limit_price="10.20", effective_at=datetime(2026, 5, 12, 14, 31, 30, tzinfo=CST)),
                ],
            },
            bars_by_date_symbol=bars, raw_marks_by_date=marks, required_trade_dates=[d1, d2],
        )

    # Case B: Compliant BUY of 002840.SZ at 14:37:05 (AFTER 14:32:05 + 300s wait) -> SUCCEEDS despite '002840.SZ' < '600519.SH'!
    auth_ok = ManualSimClaimAuthority(tmp_path / "hub_ok.sqlite")
    cid_ok = auth_ok.claim_slot(
        auth_group_id="G_CS", account_slot="02",
        canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256,
        job_name="compliant_turnover", enforce_sequential_gate=False,
    ).claim_id
    bundle = ManualOfflineSimulator(work_dir=tmp_path / "w_ok").run_account(
        plan=plan02, claim_id=cid_ok, auth_group_id="G_CS", claim_authority=auth_ok,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={
            d1: [make_order("b_600", symbol="600519.SH", qty=1000, limit_price="80.50", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))],
            d2: [
                make_order("s_600", symbol="600519.SH", side=OrderSide.SELL, qty=1000, limit_price="81.50", effective_at=datetime(2026, 5, 12, 14, 30, 20, tzinfo=CST)),
                make_order("b_002_ok", symbol="002840.SZ", side=OrderSide.BUY, qty=2000, limit_price="10.20", effective_at=datetime(2026, 5, 12, 14, 37, 5, tzinfo=CST)),
            ],
        },
        bars_by_date_symbol=bars, raw_marks_by_date=marks, required_trade_dates=[d1, d2],
    )
    # Case C (R1 P1-1): Same-minute cross-symbol ordering — A (002840.SZ) BUY at 14:32:40 MUST NOT prematurely flush
    # 14:32:05 sell proceeds for B (300136.SZ) BUY at 14:31:30 (or 14:32:00 < 14:32:05)!
    b2_300_33 = make_bar(d2, 14, 33, symbol="300136.SZ", low="19.90", high="20.20", close="20.00", volume=200_000, amount="4000000.00", up_limit="22.00", down_limit="18.00", receipt_offset_sec=0)
    b2_002_33 = make_bar(d2, 14, 33, symbol="002840.SZ", low="9.90", high="10.20", close="10.00", volume=200_000, amount="2000000.00", receipt_offset_sec=0)
    bars_same_min = {
        d1: {"600519.SH": [b1_600], "002840.SZ": [b1_002], "300136.SZ": [make_bar(d1, 14, 31, symbol="300136.SZ", low="19.90", high="20.10", close="20.00", volume=200_000, amount="4000000.00", up_limit="22.00", down_limit="18.00")]},
        d2: {"600519.SH": [b2_600_31], "002840.SZ": [b2_002_33], "300136.SZ": [b2_300_33]},
    }
    auth_sm = ManualSimClaimAuthority(tmp_path / "hub_same_min.sqlite")
    cid_sm = auth_sm.claim_slot(
        auth_group_id="G_CS", account_slot="02",
        canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256,
        job_name="same_min_leak_test", enforce_sequential_gate=False,
    ).claim_id
    # Both 002840.SZ (14:32:40 > confirm 14:32:05) and 300136.SZ (14:32:00 < confirm 14:32:05) target 14:33 bar.
    # Because 300136.SZ is globally earlier (14:32:00), it MUST run first and fail with NO_FREE_SEAT!
    with pytest.raises(ValueError, match="NO_FREE_SEAT"):
        ManualOfflineSimulator(work_dir=tmp_path / "w_same_min").run_account(
            plan=plan02, claim_id=cid_sm, auth_group_id="G_CS", claim_authority=auth_sm,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={
                d1: [make_order("b_600", symbol="600519.SH", qty=1000, limit_price="80.50", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))],
                d2: [
                    make_order("s_600", symbol="600519.SH", side=OrderSide.SELL, qty=1000, limit_price="81.50", effective_at=datetime(2026, 5, 12, 14, 30, 20, tzinfo=CST)),
                    make_order("b_002_later", symbol="002840.SZ", side=OrderSide.BUY, qty=1000, limit_price="10.20", effective_at=datetime(2026, 5, 12, 14, 32, 40, tzinfo=CST)),
                    make_order("b_300_earlier_pre_confirm", symbol="300136.SZ", side=OrderSide.BUY, qty=500, limit_price="20.20", effective_at=datetime(2026, 5, 12, 14, 32, 0, tzinfo=CST)),
                ],
            },
            bars_by_date_symbol=bars_same_min,
            raw_marks_by_date={d1: {"600519.SH": Decimal("80.00")}, d2: {"600519.SH": Decimal("82.00"), "002840.SZ": Decimal("10.00"), "300136.SZ": Decimal("20.00")}},
            required_trade_dates=[d1, d2],
        )

    assert bundle.metrics["total_fills"] == 3
    assert Decimal(bundle.metrics["max_conservation_residual_cny"]) == Decimal("0.00")
    assert Decimal(bundle.metrics["total_stamp_tax_cny"]) > Decimal("0.00")
    assert bundle.three_state.economic_validity_state == "VALID"


def test_cancel_replace_slot10_and_forbid_chase_price_and_fresh_min_commission(tmp_path: Path) -> None:
    """GAP-AI-2: Slot 09 rejects cancel-replace; Slot 10 allows <=1 non-chasing replacement with fresh 5 CNY commission floor."""
    reg = _extended_registry()
    d1 = date(2026, 5, 11)
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_REPL", date_start=d1, date_end=d1))
    plan09, plan10 = plans["09"], plans["10"]
    b1 = make_bar(d1, 14, 31, low="10.10", high="10.30", close="10.20", volume=100_000, amount="1020000.00")
    b2 = make_bar(d1, 14, 35, low="9.90", high="10.10", close="10.00", volume=100_000, amount="1000000.00")

    def _run(plan, orders, db_name: str):
        auth = ManualSimClaimAuthority(tmp_path / db_name)
        cid = auth.claim_slot(
            auth_group_id="G_R", account_slot=plan.scenario.account_slot or "10",
            canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
            job_name=db_name, enforce_sequential_gate=False,
        ).claim_id
        return ManualOfflineSimulator(work_dir=tmp_path / f"w_{db_name}").run_account(
            plan=plan, claim_id=cid, auth_group_id="G_R", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={d1: orders}, bars_by_date_symbol={d1: {"002840.SZ": [b1, b2]}},
            raw_marks_by_date={d1: {"002840.SZ": Decimal("10.00")}}, required_trade_dates=[d1],
        )

    orig_o = MatcherOrder(
        order_id="o_orig", parent_order_id="p_orig", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST), frozen_plan_order=1,
    )
    repl_ok = MatcherOrder(
        order_id="o_repl_1", parent_order_id="p_repl_1", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )

    # 1. Slot 09 forbids cancel-replace
    with pytest.raises(ValueError, match="SCENARIO_FORBIDS_NORMAL_CANCEL_REPLACE"):
        _run(plan09, [orig_o, repl_ok], "slot09.sqlite")

    # 2. Slot 10 rejects chasing BUY price (10.10 > original 10.05)
    repl_chase = MatcherOrder(
        order_id="o_chase", parent_order_id="p_chase", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.10"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )
    with pytest.raises(ValueError, match="CANCEL_REPLACE_CHASE_PRICE_FORBIDDEN"):
        _run(plan10, [orig_o, repl_chase], "slot10_chase.sqlite")

    # 3. Slot 10 rejects 2nd replacement attempt
    repl_2 = MatcherOrder(
        order_id="o_repl_2", parent_order_id="p_repl_2", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.00"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 30, tzinfo=CST), frozen_plan_order=3,
        replaces_order_id="o_orig", replacement_attempt=2, original_limit_price=Decimal("10.05"),
    )
    with pytest.raises(ValueError, match="SCENARIO_FORBIDS_NORMAL_CANCEL_REPLACE"):
        _run(plan10, [orig_o, repl_2], "slot10_2nd.sqlite")

    # 4. Slot 10 rejects reusing same parent_order_id on replacement
    repl_same_pid = MatcherOrder(
        order_id="o_same_pid", parent_order_id="p_orig", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )
    with pytest.raises(ValueError, match="CANCEL_REPLACE_REQUIRES_FRESH_PARENT_ORDER_ID"):
        _run(plan10, [orig_o, repl_same_pid], "slot10_pid.sqlite")

    # 4b. R1 P1-3: Two replacements both passing replacement_attempt=1 for same original -> REJECTED!
    repl_dup_1 = MatcherOrder(
        order_id="o_r1", parent_order_id="p_r1", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )
    repl_dup_2 = MatcherOrder(
        order_id="o_r2", parent_order_id="p_r2", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.00"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 20, tzinfo=CST), frozen_plan_order=3,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )
    with pytest.raises(ValueError, match="SCENARIO_FORBIDS_NORMAL_CANCEL_REPLACE"):
        _run(plan10, [orig_o, repl_dup_1, repl_dup_2], "slot10_dup1.sqlite")

    # 4c. R1 P1-3: Missing original order or forged original_limit_price -> REJECTED fail-closed!
    repl_missing_orig = MatcherOrder(
        order_id="o_miss", parent_order_id="p_miss", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.90"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="nonexistent_orig", replacement_attempt=1,
    )
    with pytest.raises(ValueError, match="CANCEL_REPLACE_ORIGINAL_ORDER_NOT_FOUND"):
        _run(plan10, [repl_missing_orig], "slot10_missing.sqlite")

    repl_forged_price = MatcherOrder(
        order_id="o_forge_px", parent_order_id="p_forge_px", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.10"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig", replacement_attempt=1, original_limit_price=Decimal("10.50"),
    )
    with pytest.raises(ValueError, match="CANCEL_REPLACE_ORIGINAL_PRICE_MISMATCH"):
        _run(plan10, [orig_o, repl_forged_price], "slot10_forged_px.sqlite")

    # 5. R1 P1-2: Partial fill on original (100 of 200 filled on b1 via 1% capacity cap) -> cancel-replace cancels orig
    # and caps replacement strictly to remaining 100 (NEVER double-fills 200 -> 300!), incurring 5.00 + 5.00 = 10.00 CNY!
    b1_cap100 = make_bar(d1, 14, 31, low="9.90", high="10.10", close="10.00", volume=10_000, amount="100000.00")
    b2_full = make_bar(d1, 14, 35, low="9.90", high="10.10", close="10.00", volume=100_000, amount="1000000.00")
    orig_200 = MatcherOrder(
        order_id="o_orig_200", parent_order_id="p_orig_200", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=200, remaining_qty=200, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST), frozen_plan_order=1,
    )
    # Caller requests 200 on replacement, but engine MUST cancel orig_200 (100 rem) and cap repl to 100!
    repl_valid = MatcherOrder(
        order_id="o_repl_ok", parent_order_id="p_repl_ok", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=200, remaining_qty=200, limit_price=Decimal("10.05"),
        order_effective_at=datetime(2026, 5, 11, 14, 34, 10, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_orig_200", replacement_attempt=1, original_limit_price=Decimal("10.05"),
    )
    auth_ok = ManualSimClaimAuthority(tmp_path / "slot10_ok.sqlite")
    cid_ok = auth_ok.claim_slot(
        auth_group_id="G_R", account_slot="10",
        canonical_economic_identity_sha256=plan10.manual_semantic_identity_sha256,
        job_name="slot10_ok", enforce_sequential_gate=False,
    ).claim_id
    b_ok = ManualOfflineSimulator(work_dir=tmp_path / "w_slot10_ok").run_account(
        plan=plan10, claim_id=cid_ok, auth_group_id="G_R", claim_authority=auth_ok,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [orig_200, repl_valid]}, bars_by_date_symbol={d1: {"002840.SZ": [b1_cap100, b2_full]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.00")}}, required_trade_dates=[d1],
    )
    assert orig_200.filled_qty == 100 and orig_200.remaining_qty == 0
    assert repl_valid.filled_qty == 100 and repl_valid.remaining_qty == 0
    assert b_ok.metrics["total_fills"] == 2
    assert Decimal(b_ok.metrics["total_commission_cny"]) == Decimal("10.00")
    assert Decimal(b_ok.metrics["max_conservation_residual_cny"]) == Decimal("0.00")

    # 6. R2 P1-2 residual: Late replacement after symbol's last eligible bar STILL cancels original BUY & releases seat
    # for another symbol's BUY on a later bar!
    base_1seat = BaseRuleContractV1(
        contract_id="BASE_LATE_REPL", dataset_release="fixture", dataset_manifest_sha256="f003224d" + "0" * 56,
        upstream_selection_sha256="1" * 64, date_start=d1, date_end=d1, initial_cash_cny=Decimal("100000.00"),
        seat_count=1, seat_target_weight=Decimal("0.90"), cash_buffer_ratio=Decimal("0.10"),
        security_registry_sha256=reg.registry_sha256, corporate_action_asset_sha256="c" * 64,
    )
    plan10_1seat = compile_ten_accounts(base_1seat)["10"]
    b_002_only = make_bar(d1, 14, 31, symbol="002840.SZ", low="10.20", high="10.40", close="10.30", volume=100_000, amount="1030000.00")
    b_600_later = make_bar(d1, 14, 40, symbol="600519.SH", low="79.50", high="80.50", close="80.00", volume=100_000, amount="8000000.00", up_limit="88.00", down_limit="72.00")
    orig_unfilled_002 = MatcherOrder(
        order_id="o_002_orig", parent_order_id="p_002_orig", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.00"),
        order_effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST), frozen_plan_order=1,
    )
    # Replacement at 14:35 has NO future bar for 002840.SZ, yet MUST cancel o_002_orig & free the sole seat for 600519.SH at 14:36!
    late_repl_002 = MatcherOrder(
        order_id="o_002_late_repl", parent_order_id="p_002_late_repl", account_id="ACC_10", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("10.00"),
        order_effective_at=datetime(2026, 5, 11, 14, 35, 0, tzinfo=CST), frozen_plan_order=2,
        replaces_order_id="o_002_orig", replacement_attempt=1, original_limit_price=Decimal("10.00"),
    )
    buy_600_after = MatcherOrder(
        order_id="o_600_after", parent_order_id="p_600_after", account_id="ACC_10", symbol="600519.SH",
        side=OrderSide.BUY, original_qty=100, remaining_qty=100, limit_price=Decimal("80.50"),
        order_effective_at=datetime(2026, 5, 11, 14, 36, 0, tzinfo=CST), frozen_plan_order=3,
    )
    auth_lr = ManualSimClaimAuthority(tmp_path / "slot10_lr.sqlite")
    cid_lr = auth_lr.claim_slot(auth_group_id="G_LR", account_slot="10", canonical_economic_identity_sha256=plan10_1seat.manual_semantic_identity_sha256, job_name="lr", enforce_sequential_gate=False).claim_id
    b_lr = ManualOfflineSimulator(work_dir=tmp_path / "w_lr").run_account(
        plan=plan10_1seat, claim_id=cid_lr, auth_group_id="G_LR", claim_authority=auth_lr,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [orig_unfilled_002, late_repl_002, buy_600_after]},
        bars_by_date_symbol={d1: {"002840.SZ": [b_002_only], "600519.SH": [b_600_later]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.30"), "600519.SH": Decimal("80.00")}},
        required_trade_dates=[d1],
    )
    assert orig_unfilled_002.remaining_qty == 0 and late_repl_002.remaining_qty == 0
    assert buy_600_after.filled_qty == 100 and b_lr.metrics["total_fills"] == 1


def test_full_ten_account_e2e_lifecycle_crash_resume_archive_reports_and_incremental_reuse(tmp_path: Path) -> None:
    """Full 01-10 E2E: manifest -> identity -> dedupe -> sequential claim -> crash/resume -> archive readback -> CLI reports -> delta reuse."""
    reg = _extended_registry()
    d1, d2, d3 = date(2026, 5, 11), date(2026, 5, 12), date(2026, 5, 13)
    base = make_base_contract(
        contract_id="BASE_E2E_10",
        date_start=d1,
        date_end=d3,
    )
    plans = compile_ten_accounts(base)
    assert len(plans) == 10

    # Multi-day bars with peak -> drawdown (d2 drop) -> recovery (d3 rebound) + corporate action + STAR/ChiNext/Main board symbols
    bars = {
        d1: {
            "002840.SZ": [
                make_bar(d1, 14, 31, symbol="002840.SZ", low="9.90", high="10.20", close="10.10", volume=200_000, amount="2020000.00"),
                make_bar(d1, 14, 32, symbol="002840.SZ", low="10.00", high="10.25", close="10.15", volume=200_000, amount="2030000.00"),
            ],
            "688001.SH": [
                make_bar(d1, 14, 31, symbol="688001.SH", low="29.80", high="30.40", close="30.20", volume=100_000, amount="3020000.00", up_limit="36.00", down_limit="24.00"),
            ],
        },
        d2: {
            "002840.SZ": [
                # True post-ex-right economic drawdown day (theoretical ex-right ~9.03; drops to 8.20)
                make_bar(d2, 14, 31, symbol="002840.SZ", low="8.15", high="8.40", close="8.20", volume=200_000, amount="1640000.00", up_limit="10.12", down_limit="8.10"),
            ],
            "688001.SH": [
                make_bar(d2, 14, 31, symbol="688001.SH", low="25.80", high="26.50", close="26.00", volume=100_000, amount="2600000.00", up_limit="36.24", down_limit="24.16"),
            ],
        },
        d3: {
            "002840.SZ": [
                make_bar(d3, 14, 31, symbol="002840.SZ", low="9.70", high="10.00", close="9.90", volume=200_000, amount="1980000.00", up_limit="10.12", down_limit="8.28"),
            ],
            "688001.SH": [
                make_bar(d3, 14, 31, symbol="688001.SH", low="30.80", high="31.50", close="31.20", volume=100_000, amount="3120000.00", up_limit="34.08", down_limit="22.72"),
            ],
        },
    }
    marks = {
        d1: {"002840.SZ": Decimal("10.15"), "688001.SH": Decimal("30.20")},
        d2: {"002840.SZ": Decimal("8.20"), "688001.SH": Decimal("26.00")},
        d3: {"002840.SZ": Decimal("9.90"), "688001.SH": Decimal("31.20")},
    }
    ca_terms = DistributionTerms(
        symbol="002840.SZ", known_at=date(2026, 5, 10), record_date=d1, ex_date=d2,
        cash_pay_date=d2, stock_list_date=d3, cash_yuan_per_record_share=Decimal("0.20"),
        stock_per_record_share=Decimal("0.10"), source_rows_sha256="a" * 64, terms_sha256="b" * 64,
    )
    corp_actions = {
        d1: ([ca_terms], "e" * 64, None),
        d2: ([], "e" * 64, None),
        d3: ([], "e" * 64, None),
    }

    auth = ManualSimClaimAuthority(tmp_path / "hub_claims.sqlite")
    repo = InMemoryQEArchiveRepo()
    bundles: dict[str, Any] = {}
    archived_candidates: list[dict[str, Any]] = []
    sealed_paths: dict[str, Path] = {}

    for slot in sorted(plans.keys()):
        plan = plans[slot]
        raw_id = plan.semantic_identity.model_dump(mode="python")
        parsed = parse_identity(raw_id)
        assert parsed.missing == () and parsed.experiment_sha256 == plan.manual_semantic_identity_sha256

        # Dedupe check against previously archived slots (slot 01 -> NO_MATCH, slots 02-10 -> NEAR_MATCH!)
        dup_dec = decide_duplicate(parsed, archived_candidates)
        if slot == "01":
            assert dup_dec["state"] == "NO_MATCH"
        else:
            assert dup_dec["state"] == "NEAR_MATCH" and "compiled_scenario_canonical_json" in dup_dec["differences"]

        # Sequential idempotent claim
        dec = auth.claim_slot(
            hub_claim_id="MSC_0123456789ABCDEF" if slot == "01" else f"MSC_{int(slot):016X}",
            auth_group_id="GRP_E2E_10",
            account_slot=slot,
            canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
            job_name=f"e2e_slot_{slot}",
            enforce_sequential_gate=True,
        )
        assert dec.action == "CLAIMED_NEW"
        cid = dec.claim_id

        # Duplicate retry -> IN_FLIGHT_FOLLOW (zero double-claim!)
        dup_claim = auth.claim_slot(
            auth_group_id="GRP_E2E_10",
            account_slot=slot,
            canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
            job_name=f"e2e_slot_{slot}_retry",
            enforce_sequential_gate=True,
        )
        assert dup_claim.action == "IN_FLIGHT_FOLLOW" and dup_claim.claim_id == cid

        sim = ManualOfflineSimulator(work_dir=tmp_path / f"work_{slot}")
        op_events = {
            d1: [
                OperatorEvent(
                    event_id=f"op_{slot}_1", symbol="002840.SZ", action_type=OperatorActionType.NORMAL_BUY,
                    market_occurred_at=datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST),
                    visible_at=datetime(2026, 5, 11, 14, 30, 5, tzinfo=CST),
                    deadline_at=datetime(2026, 5, 11, 14, 57, 0, tzinfo=CST),
                    duration_sec=20, frozen_plan_order=1, payload={"order_id": f"buy_002_{slot}"},
                ),
                OperatorEvent(
                    event_id=f"op_{slot}_2", symbol="688001.SH", action_type=OperatorActionType.NORMAL_BUY,
                    market_occurred_at=datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST),
                    visible_at=datetime(2026, 5, 11, 14, 30, 5, tzinfo=CST),
                    deadline_at=datetime(2026, 5, 11, 14, 57, 0, tzinfo=CST),
                    duration_sec=20, frozen_plan_order=2, payload={"order_id": f"buy_688_{slot}"},
                ),
            ]
        }

        if slot == "01":
            bundle = sim.run_account(
                plan=plan, claim_id=cid, auth_group_id="GRP_E2E_10", claim_authority=auth,
                matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
                orders_by_date={},
                twap_intents_by_date={
                    d1: [
                        {"parent_order_id": "tw_002", "symbol": "002840.SZ", "side": "BUY", "total_qty": 1000, "limit_price": "10.20"},
                        {"parent_order_id": "tw_688", "symbol": "688001.SH", "side": "BUY", "total_qty": 203, "limit_price": "30.30"},
                    ]
                },
                bars_by_date_symbol=bars, raw_marks_by_date=marks,
                required_trade_dates=[d1, d2, d3], corporate_actions_by_date=corp_actions,
            )
        elif slot == "05":
            # Mid-run crash injection on day 2 after day 1 checkpoint, followed by EXTERNAL_OUTCOME_UNKNOWN & exclusive recovery!
            cp_dir = tmp_path / "cp_slot05"
            orders_d1 = [
                make_order(f"buy_002_{slot}", account_id="ACC_05", symbol="002840.SZ", qty=1000, limit_price="10.20", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
                make_order(f"buy_688_{slot}", account_id="ACC_05", symbol="688001.SH", qty=203, limit_price="30.30", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
            ]
            with pytest.raises(ValueError, match="violates board-lot rule"):
                sim.run_account(
                    plan=plan, claim_id=cid, auth_group_id="GRP_E2E_10", claim_authority=auth,
                    matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
                    orders_by_date={
                        d1: orders_d1,
                        d2: [make_order("crash_bad_lot", account_id="ACC_05", qty=150, limit_price="9.30", effective_at=datetime(2026, 5, 12, 14, 30, 10, tzinfo=CST))],
                    },
                    bars_by_date_symbol=bars, raw_marks_by_date=marks,
                    required_trade_dates=[d1, d2, d3], corporate_actions_by_date=corp_actions,
                    operator_events_by_date=op_events, checkpoint_dir=cp_dir,
                )
            assert auth.economic_start_count(claim_id=cid) == 1
            auth.mark_outcome_unknown(cid)
            # Tampered checkpoint fails closed
            cp_d1 = cp_dir / f"checkpoint_{d1.isoformat()}.json"
            tampered_cp = tmp_path / "tampered_cp.json"
            cp_obj = json.loads(cp_d1.read_text(encoding="utf-8"))
            cp_obj["cash_avail"] = "99999999.00"
            tampered_cp.write_text(json.dumps(cp_obj), encoding="utf-8")
            with pytest.raises(CheckpointError, match="CHECKPOINT_DIGEST_MISMATCH"):
                CheckpointStore(tmp_path).load_and_restore(
                    checkpoint_path=tampered_cp, expected_claim_id=cid,
                    expected_identity_sha256=plan.manual_semantic_identity_sha256,
                    ledger=ManualOfflineSimulator(work_dir=tmp_path / "dummy").__dict__.get("_", None)  # type: ignore[arg-type]
                    if False else __import__("backend.services.manual_offline_sim.ledger_accounting", fromlist=["ManualAccountLedger"]).ManualAccountLedger(portfolio_id="x", initial_cash=Decimal("1")),
                    custody_catalog=QuoteCustodyCatalog(reg),
                )
            # Authorized recovery from intact checkpoint -> economic_start_count remains 1!
            rec_tok = auth.acquire_recovery_ownership(
                claim_id=cid, canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
                auth_group_id="GRP_E2E_10", account_slot="05",
            )
            bundle = ManualOfflineSimulator(work_dir=tmp_path / "work_05_resumed").run_account(
                plan=plan, claim_id=cid, auth_group_id="GRP_E2E_10", claim_authority=auth,
                matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
                orders_by_date={}, bars_by_date_symbol=bars, raw_marks_by_date=marks,
                required_trade_dates=[d1, d2, d3], corporate_actions_by_date=corp_actions,
                resume_from=cp_d1, recovery_owner_token=rec_tok,
            )
            assert auth.economic_start_count(claim_id=cid) == 1
            assert bundle.metrics["operator_click_count"] == 2
            assert bundle.metrics["operator_active_seconds"] == 40
        else:
            orders_d1 = [
                make_order(f"buy_002_{slot}", account_id=f"ACC_{slot}", symbol="002840.SZ", qty=1000, limit_price="10.20", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
                make_order(f"buy_688_{slot}", account_id=f"ACC_{slot}", symbol="688001.SH", qty=203, limit_price="30.30", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
            ]
            bundle = sim.run_account(
                plan=plan, claim_id=cid, auth_group_id="GRP_E2E_10", claim_authority=auth,
                matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
                orders_by_date={d1: orders_d1}, bars_by_date_symbol=bars, raw_marks_by_date=marks,
                required_trade_dates=[d1, d2, d3], corporate_actions_by_date=corp_actions,
                operator_events_by_date=op_events,
            )

        assert bundle.three_state.economic_validity_state == "VALID"
        assert Decimal(bundle.metrics["max_conservation_residual_cny"]) == Decimal("0.00")
        assert bundle.metrics["max_drawdown"] < 0.0  # Day 2 price drop produced measurable negative MDD!
        assert bundle.metrics["mdd_trough_date"] == d2.isoformat()

        # Seal bundle + archive to warehouse + independent readback verification
        payload = ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan, bundle=bundle, node_id="N_E2E_ACCEPT", stage="RUNNING", node_revision=1,
            attempt_id=f"ATT_{slot}", job_id=f"JOB_{slot}", task_id=f"TASK_{slot}",
            warehouse_lookup={"state": dup_dec["state"], "identity_sha256": plan.manual_semantic_identity_sha256, "differences": dup_dec.get("differences", [])},
            in_flight_lookup={"state": "NO_MATCH", "identity_sha256": plan.manual_semantic_identity_sha256},
        )
        if slot != "01":
            from backend.services.qe_archive.payload_extractor import QEArchivePayloadExtractor

            assert not QEArchivePayloadExtractor().extract(payload).run.research_valid
            # Exercise successful archive against an independent empty warehouse.
            payload = ManualSimArchiveBridge.build_qe_archive_payload(
                plan=plan, bundle=bundle, node_id="N_E2E_ACCEPT", stage="RUNNING", node_revision=1,
                attempt_id=f"ATT_{slot}", job_id=f"JOB_{slot}", task_id=f"TASK_{slot}",
                warehouse_lookup={"state": "NO_MATCH", "identity_sha256": plan.manual_semantic_identity_sha256},
                in_flight_lookup={"state": "NO_MATCH", "identity_sha256": plan.manual_semantic_identity_sha256},
            )
        sealed_p = ManualSimArchiveBridge.save_bundle(tmp_path / "sealed" / f"slot_{slot}.json", bundle, payload)
        sealed_paths[slot] = sealed_p
        arch = ManualSimArchiveBridge.retry_archive_from_bundle(
            bundle_path=sealed_p,
            archive_writer=lambda p: repo.store_completed(p),
            repository=repo,
            node_id="N_E2E_ACCEPT", stage="RUNNING", node_revision=1,
            attempt_id=f"ATT_{slot}", job_id=f"JOB_{slot}", environment="DEV",
        )
        assert arch["warehouse_archive_state"] == "ARCHIVED_VERIFIED"
        auth.mark_archived_verified(cid, external_run_id=arch["run_id"])

        archived_candidates.append(
            {"record_id": arch["run_id"], "channel": "WAREHOUSE", "identity": raw_id, "readback_verified": True}
        )
        bundles[slot] = bundle

    # Verify EXACT_REUSE on re-requesting slot 02 (0 extra starts!)
    reuse_dec = auth.claim_slot(
        auth_group_id="GRP_E2E_10", account_slot="02",
        canonical_economic_identity_sha256=plans["02"].manual_semantic_identity_sha256,
        job_name="e2e_slot_02_reuse", enforce_sequential_gate=True,
    )
    assert reuse_dec.action == "EXACT_REUSE"
    assert auth.economic_start_count() == 10  # Strictly 1 start per slot across all 10 accounts!

    # Verify CLI verify-bundle & render-report + cross-account summary report
    rep_out = tmp_path / "reports" / "slot_05_report.md"
    assert cli_main(["verify-bundle", "--bundle", str(sealed_paths["05"])]) == 0
    assert cli_main(["render-report", "--bundle", str(sealed_paths["05"]), "--output", str(rep_out)]) == 0
    rep_text = rep_out.read_text(encoding="utf-8")
    assert "Slot `05`" in rep_text and "ENGINEERING_FIXTURE_NON_ECONOMIC" in rep_text and "Max Daily Conservation Residual" in rep_text

    summary_md = render_ten_account_summary_markdown(bundles, attribution_engine=AttributionEngine())
    assert "Interaction Decomposition" in summary_md and "DEFINITIVE_RANKING" in summary_md

    # Verify small-config-delta incremental reuse: alias rename -> EXACT_REUSE; 1 knob delta -> NEAR_MATCH + 0-cost preview
    scenarios = build_ten_account_scenarios(base.contract_id)
    compiler = ManualPlanCompiler(templates={"SLOT_02_BASELINE_MANUAL": scenarios["02"].model_dump(mode="python")})
    delta_plan = compiler.compile(
        base,
        {
            "scenario_id": "DELTA_SELL_0945",
            "display_name_zh": "09:45 增量微调验证",
            "base_contract_ref": base.contract_id,
            "extends_template": "SLOT_02_BASELINE_MANUAL",
            "normal_window": {"sell_start_time": time(9, 45, 0)},
        },
    )
    diff = compiler.preview_diff(plans["02"], delta_plan)
    assert diff.zero_economic_accounts is True and "normal_window.sell_start_time" in diff.changed_fields
    delta_dup = decide_duplicate(parse_identity(delta_plan.semantic_identity.model_dump(mode="python")), archived_candidates)
    assert delta_dup["state"] == "NEAR_MATCH"

    # Negative: forbidden QMT / conditional order / out-of-scope slot 11/12 rejected fail-closed
    for bad_cfg in (
        {"scenario_id": "BAD_QMT", "display_name_zh": "x", "base_contract_ref": base.contract_id, "qmt_account": "888"},
        {"scenario_id": "BAD_COND", "display_name_zh": "x", "base_contract_ref": base.contract_id, "auto_conditional_order": True},
    ):
        with pytest.raises(ManualConfigValidationError, match="FORBIDDEN_SCENARIO_OVERRIDE"):
            compiler.compile(base, bad_cfg)
    for bad_slot in ("11", "12"):
        with pytest.raises(ClaimAuthorityError, match="SLOT_OWNED_BY_QE"):
            auth.claim_slot(
                auth_group_id="GRP_E2E_10", account_slot=bad_slot,
                canonical_economic_identity_sha256=plans["01"].manual_semantic_identity_sha256,
                job_name="illegal_qe_slot",
            )


def test_limit_up_limit_down_suspended_and_uncertainty_gated_report(tmp_path: Path) -> None:
    """Verify LIMIT_UP_BUY_BLOCKED, LIMIT_DOWN_SELL_BLOCKED, SUSPENDED (no censoring), and NO_DEFINITIVE_WINNER."""
    reg = _extended_registry()
    d1 = date(2026, 5, 11)
    matcher = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=QuoteCustodyCatalog(reg))
    t_eff = datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)

    b_up = make_bar(d1, 14, 31, low="11.00", high="11.00", close="11.00", up_limit="11.00", down_limit="9.00", amount="1100000.00")
    out_up = matcher.match_minute(
        minute_bar=b_up,
        active_orders=[make_order("buy_limup", qty=200, limit_price="11.00", effective_at=t_eff)],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b_up),
    )
    assert out_up[0].filled_qty == 0 and out_up[0].reason_code == "LIMIT_UP_BUY_BLOCKED"

    b_dn = make_bar(d1, 14, 32, low="9.00", high="9.00", close="9.00", up_limit="11.00", down_limit="9.00", amount="900000.00")
    out_dn = matcher.match_minute(
        minute_bar=b_dn,
        active_orders=[make_order("sell_limdn", side=OrderSide.SELL, qty=200, limit_price="9.00", effective_at=t_eff)],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b_dn),
    )
    assert out_dn[0].filled_qty == 0 and out_dn[0].reason_code == "LIMIT_DOWN_SELL_BLOCKED"

    b_susp = make_bar(d1, 14, 33, low="10.00", high="10.00", close="10.00", volume=0, amount="0.00", is_suspended=True)
    out_susp = matcher.match_minute(
        minute_bar=b_susp,
        active_orders=[make_order("sell_susp", side=OrderSide.SELL, qty=200, limit_price="10.00", effective_at=t_eff)],
        capacity_pool=AccountMinuteCapacityPool.from_bar(account_id="ACC_02", bar=b_susp),
    )
    assert out_susp[0].filled_qty == 0 and out_susp[0].reason_code == "SUSPENDED"

    # Delisted / PARTIAL_UNKNOWN account -> report strictly renders NO_DEFINITIVE_WINNER
    base = make_base_contract(contract_id="BASE_UNC", date_start=d1, date_end=d1)
    plans = compile_ten_accounts(base)
    auth = ManualSimClaimAuthority(tmp_path / "hub_unc.sqlite")
    cid02 = auth.claim_slot(
        auth_group_id="G_U", account_slot="02",
        canonical_economic_identity_sha256=plans["02"].manual_semantic_identity_sha256,
        job_name="u02", enforce_sequential_gate=False,
    ).claim_id
    b_good = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    bundle_unk = ManualOfflineSimulator(work_dir=tmp_path / "w_u02").run_account(
        plan=plans["02"], claim_id=cid02, auth_group_id="G_U", claim_authority=auth,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [make_order("b_u", symbol="002840.SZ", qty=500, limit_price="10.20", effective_at=t_eff)]},
        bars_by_date_symbol={d1: {"002840.SZ": [b_good]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
        required_trade_dates=[d1],
        delistings_by_date={d1: []},
    )
    assert bundle_unk.three_state.economic_validity_state == "VALID"
    # Missing bar for ordered symbol produces PARTIAL_UNKNOWN -> NO_DEFINITIVE_WINNER in cross-account summary!
    cid03 = auth.claim_slot(
        auth_group_id="G_U", account_slot="03",
        canonical_economic_identity_sha256=plans["03"].manual_semantic_identity_sha256,
        job_name="u03", enforce_sequential_gate=False,
    ).claim_id
    bundle_part = ManualOfflineSimulator(work_dir=tmp_path / "w_u03").run_account(
        plan=plans["03"], claim_id=cid03, auth_group_id="G_U", claim_authority=auth,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [make_order("b_miss", account_id="ACC_03", symbol="002591.SZ", qty=500, limit_price="10.20", effective_at=t_eff)]},
        bars_by_date_symbol={d1: {"002840.SZ": [b_good]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
        required_trade_dates=[d1],
    )
    assert bundle_part.three_state.economic_validity_state == "PARTIAL_UNKNOWN"
    summary_unc = render_ten_account_summary_markdown({"02": bundle_unk, "03": bundle_part})
    assert "NO_DEFINITIVE_WINNER" in summary_unc
    assert "GATED (NON_DEFINITIVE_OR_INCOMPLETE_EVIDENCE)" in summary_unc
    # R1 P1-4: Single VALID account subset MUST NOT claim DEFINITIVE_RANKING when 01..10 slots are missing!
    summary_single = render_ten_account_summary_markdown({"02": bundle_unk})
    assert "NO_DEFINITIVE_WINNER" in summary_single
    assert "MISSING_EVIDENCE_CAN_FLIP_RANKING" in summary_single
    assert "GATED (NON_DEFINITIVE_OR_INCOMPLETE_EVIDENCE)" in summary_single
    rep_md = render_account_report_markdown(bundle_part)
    assert "PARTIAL_UNKNOWN" in rep_md


def test_r1_p2_legacy_checkpoint_fee_reconstruction_and_full_metric_parity(tmp_path: Path) -> None:
    """R1 P2-2: Legacy v1 checkpoint without itemized fee keys reconstructs exact commission/stamp/transfer from parent_order_fee_states; continuous == resumed across all metrics."""
    reg = _extended_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    base = make_base_contract(contract_id="BASE_PARITY", date_start=d1, date_end=d2)
    plan02 = compile_ten_accounts(base)["02"]
    b1 = make_bar(d1, 14, 31, symbol="002840.SZ", low="9.90", high="10.20", close="10.10", volume=200_000, amount="2020000.00")
    b2 = make_bar(d2, 14, 31, symbol="002840.SZ", low="9.40", high="9.80", close="9.50", volume=200_000, amount="1900000.00")
    bars = {d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}}
    marks = {d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("9.50")}}
    op_evs = {
        d1: [
            OperatorEvent(
                event_id="op_p1", symbol="002840.SZ", action_type=OperatorActionType.NORMAL_BUY,
                market_occurred_at=datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST),
                visible_at=datetime(2026, 5, 11, 14, 30, 5, tzinfo=CST),
                deadline_at=datetime(2026, 5, 11, 14, 57, 0, tzinfo=CST),
                duration_sec=20, frozen_plan_order=1, payload={"order_id": "b_p1"},
            )
        ]
    }
    orders = {d1: [make_order("b_p1", symbol="002840.SZ", qty=1000, limit_price="10.20", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))]}

    auth_c = ManualSimClaimAuthority(tmp_path / "hub_cont.sqlite")
    cid = auth_c.claim_slot(auth_group_id="G_P", account_slot="02", canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, job_name="cont", enforce_sequential_gate=False).claim_id
    cp_dir = tmp_path / "cp_par"
    cont = ManualOfflineSimulator(work_dir=tmp_path / "w_cont").run_account(
        plan=plan02, claim_id=cid, auth_group_id="G_P", claim_authority=auth_c,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date=orders, bars_by_date_symbol=bars, raw_marks_by_date=marks,
        required_trade_dates=[d1, d2], operator_events_by_date=op_evs, checkpoint_dir=cp_dir,
    )

    # Full-metric parity on resumed run (same claim_id in isolated recovery DB)
    auth_r = ManualSimClaimAuthority(tmp_path / "hub_rec.sqlite")
    with auth_r._connect() as conn:
        now = auth_r._now_iso()
        conn.execute("INSERT INTO manual_sim_claims VALUES (?, 'G_P', '02', ?, 'rec', 'EXTERNAL_OUTCOME_UNKNOWN', ?, ?, ?)", (cid, plan02.manual_semantic_identity_sha256, cont.external_run_id, now, now))
        conn.execute("INSERT INTO manual_sim_claim_executions VALUES (?, ?, 'G_P', '02', ?, 'IN_FLIGHT', 'own', NULL, 0, NULL, NULL, 'd', ?)", (cid, plan02.manual_semantic_identity_sha256, cont.external_run_id, now))
        conn.execute("INSERT INTO manual_sim_economic_starts (claim_id, canonical_economic_identity_sha256, auth_group_id, account_slot, work_dir, started_at) VALUES (?, ?, 'G_P', '02', 'd', ?)", (cid, plan02.manual_semantic_identity_sha256, now))
    tok = auth_r.acquire_recovery_ownership(claim_id=cid, canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, auth_group_id="G_P", account_slot="02")
    resumed = ManualOfflineSimulator(work_dir=tmp_path / "w_rec").run_account(
        plan=plan02, claim_id=cid, auth_group_id="G_P", claim_authority=auth_r,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={}, bars_by_date_symbol=bars, raw_marks_by_date=marks,
        required_trade_dates=[d1, d2], resume_from=cp_dir / f"checkpoint_{d1.isoformat()}.json", recovery_owner_token=tok,
    )
    assert resumed == cont
    assert resumed.metrics == cont.metrics
    assert resumed.bundle_sha256 == cont.bundle_sha256

    # Legacy v1 checkpoint missing itemized fee fields -> reconstructs exact commission & transfer fee from parent_order_fee_states!
    cp_d1 = cp_dir / f"checkpoint_{d1.isoformat()}.json"
    raw_cp = json.loads(cp_d1.read_text(encoding="utf-8"))
    raw_cp.pop("checkpoint_sha256")
    for k in ("total_commission_cny", "total_stamp_tax_cny", "total_transfer_fee_cny"):
        raw_cp.pop(k, None)
    from backend.services.manual_offline_sim.contracts import canonical_json, sha256_canonical
    raw_cp["checkpoint_sha256"] = sha256_canonical(raw_cp)
    legacy_cp = tmp_path / "legacy_v1_cp.json"
    legacy_cp.write_text(canonical_json(raw_cp), encoding="utf-8")

    from backend.services.manual_offline_sim.ledger_accounting import ManualAccountLedger
    restored = CheckpointStore(tmp_path).load_and_restore(
        checkpoint_path=legacy_cp, expected_claim_id=cid,
        expected_identity_sha256=plan02.manual_semantic_identity_sha256,
        ledger=ManualAccountLedger(portfolio_id="p", initial_cash=Decimal("10000000.00")),
        custody_catalog=QuoteCustodyCatalog(reg),
    )
    assert restored["total_commission_cny"] == Decimal(cont.metrics["total_commission_cny"])
    assert restored["total_transfer_fee_cny"] == Decimal(cont.metrics["total_transfer_fee_cny"])
    assert (
        restored["total_commission_cny"] + restored["total_stamp_tax_cny"] + restored["total_transfer_fee_cny"]
        == restored["total_fees_cny"]
    )
