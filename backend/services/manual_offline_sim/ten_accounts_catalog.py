"""Declarative 10-ledger catalog (01-10), preserving QE ownership of 11-12 and legacy 7/13 paths (C01)."""

from __future__ import annotations

from datetime import time

from .compiler import ManualPlanCompiler
from .contracts import (
    BaseRuleContractV1,
    CompiledManualPlan,
    EarlyBoardWindowConfigV1,
    ManualScenarioConfigV1,
    NormalWindowConfigV1,
    NormalWindowReplacementConfigV1,
    OperatorConfigV1,
    ResourceRecheckConfigV1,
)


TEN_ACCOUNT_SLOTS: tuple[str, ...] = ("01", "02", "03", "04", "05", "06", "07", "08", "09", "10")
QE_RESERVED_SLOTS: frozenset[str] = frozenset({"11", "12"})


def build_ten_account_scenarios(base_contract_ref: str) -> dict[str, ManualScenarioConfigV1]:
    """Build the exact declarative 10-account matrix (01-10) specified in v1.3 Section 4.7."""
    common_op = OperatorConfigV1()
    common_norm = NormalWindowConfigV1(
        sell_start_time=time(14, 30, 0),
        buy_anchor_rule="MAX_OF_LAST_NORMAL_SELL_CONFIRM_AND_FIRST_POSITIVE_NET_CASH",
        buy_wait_after_anchor_seconds=300,
        no_normal_sell_anchor_time=time(14, 30, 0),
        cash_wait_timeout_seconds=600,
        terminal_cutoff_time=time(14, 57, 0),
    )

    specs: list[ManualScenarioConfigV1] = [
        ManualScenarioConfigV1(
            scenario_id="SLOT_01_TWAP_MATCHED",
            account_slot="01",
            display_name_zh="01 同一撮合约束的实股 TWAP",
            mode="twap_matched",
            base_contract_ref=base_contract_ref,
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(enabled=False),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_02_BASELINE_MANUAL",
            account_slot="02",
            display_name_zh="02 同一撮合约束的原定人工",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(enabled=False),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_03_EARLY_SELL_ONLY",
            account_slot="03",
            display_name_zh="03 仅涨停提前卖且未成回原计划",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(
                enabled=True,
                sell_at_up_limit_enabled=True,
                buy_at_down_limit_enabled=False,
            ),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_04_EARLY_BUY_ONLY",
            account_slot="04",
            display_name_zh="04 仅跌停提前买且未成回原计划",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(
                enabled=True,
                sell_at_up_limit_enabled=False,
                buy_at_down_limit_enabled=True,
            ),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_05_DUAL_EARLY_FALLBACK",
            account_slot="05",
            display_name_zh="05 双侧板价且未成回原计划",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(
                enabled=True,
                sell_at_up_limit_enabled=True,
                buy_at_down_limit_enabled=True,
            ),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_06_RECHECK_CASH_ONLY",
            account_slot="06",
            display_name_zh="06 仅在回款确认后重查",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(enabled=False),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=True, refresh_seat_once=False),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_07_RECHECK_SEAT_ONLY",
            account_slot="07",
            display_name_zh="07 仅在清仓确认后重查可用空席",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(enabled=False),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=False, refresh_seat_once=True),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_08_RECHECK_CASH_AND_SEAT",
            account_slot="08",
            display_name_zh="08 回款和空席均重查",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(enabled=False),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=True, refresh_seat_once=True),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_09_COMBINED_EARLY_AND_RECHECK",
            account_slot="09",
            display_name_zh="09 回款与空席重查叠加双侧板价回退",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(
                enabled=True,
                sell_at_up_limit_enabled=True,
                buy_at_down_limit_enabled=True,
            ),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=True, refresh_seat_once=True),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=0),
        ),
        ManualScenarioConfigV1(
            scenario_id="SLOT_10_COMBINED_PLUS_ONE_REPLACE",
            account_slot="10",
            display_name_zh="10 合并后仅普通单至多一次人工撤补",
            mode="manual_offline",
            base_contract_ref=base_contract_ref,
            extends_template="SLOT_02_BASELINE_MANUAL",
            operator=common_op,
            normal_window=common_norm,
            early_board_window=EarlyBoardWindowConfigV1(
                enabled=True,
                sell_at_up_limit_enabled=True,
                buy_at_down_limit_enabled=True,
            ),
            resource_recheck=ResourceRecheckConfigV1(refresh_cash_once=True, refresh_seat_once=True),
            normal_window_replacement=NormalWindowReplacementConfigV1(max_cancel_replace_per_normal_order=1),
        ),
    ]
    return {spec.account_slot or spec.scenario_id: spec for spec in specs}


def compile_ten_accounts(base_contract: BaseRuleContractV1) -> dict[str, CompiledManualPlan]:
    """Compile all 10 accounts (01-10) and verify 10 unique economic semantic identities."""
    compiler = ManualPlanCompiler()
    scenarios = build_ten_account_scenarios(base_contract.contract_id)
    compiled = {slot: compiler.compile(base_contract, scenario) for slot, scenario in scenarios.items()}
    unique_ids = {plan.manual_semantic_identity_sha256 for plan in compiled.values()}
    if len(unique_ids) != 10:
        raise ValueError("ten-account matrix must yield 10 distinct semantic identities")
    return compiled
