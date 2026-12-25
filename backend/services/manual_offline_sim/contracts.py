"""Immutable Pydantic v2 contracts for pure-manual offline trading simulation."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib
import json
from typing import Any, Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, model_validator


MatcherRefPriceSource = Literal["FROZEN_1MIN_RAW_VWAP", "FROZEN_1MIN_RAW_CLOSE"]
EvidenceLevel = Literal[
    "PROVEN_UNORDERABLE",
    "CONDITIONAL_CAPACITY_BOUND",
    "SIMULATED_FILL_UNDER_FROZEN_PROXY",
    "RAW_TRADE_RECEIPT_FACT",
    "UNKNOWN",
    "NA",
]
SimulationMode = Literal["manual_offline", "twap_matched"]
DelistingPositionStatus = Literal["DELISTED_FROZEN"]
DelistingRecoveryStatus = Literal["UNKNOWN_RECOVERY", "VERIFIED_LIQUIDATION"]

SHA256_HEX_PATTERN = r"^[a-f0-9]{64}$"
MANUAL_SIM_IDENTITY_SCHEMA = "manual_sim_semantic_identity_v1"
MANUAL_SIM_SOURCE_SYSTEM = "manual_offline_sim"
MANUAL_SIM_SOURCE_TYPE = "manual_account_study"


def _normalize_canonical(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return _normalize_canonical(value.model_dump(mode="python"))
    if isinstance(value, Mapping):
        return {str(k): _normalize_canonical(v) for k, v in sorted(value.items(), key=lambda item: str(item[0]))}
    if isinstance(value, (list, tuple)):
        return [_normalize_canonical(v) for v in value]
    if isinstance(value, Decimal):
        return format(value.normalize(), "f") if value == value.to_integral() else str(value)
    if isinstance(value, (date, time)):
        return value.isoformat()
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(_normalize_canonical(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_canonical(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


class FeeScheduleV1(BaseModel):
    """Versioned itemized A-share fee schedule (single canonical debit authority)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    fee_schedule_version: str = Field(default="a_share_itemized_v1", min_length=1, max_length=80)
    commission_rate: Decimal = Field(default=Decimal("0.00025"), ge=Decimal("0"))
    min_commission_cny: Decimal = Field(default=Decimal("5.00"), ge=Decimal("0"))
    stamp_tax_sell_rate: Decimal = Field(default=Decimal("0.0005"), ge=Decimal("0"))
    transfer_fee_sh_rate: Decimal = Field(default=Decimal("0.00001"), ge=Decimal("0"))
    transfer_fee_sz_rate: Decimal = Field(default=Decimal("0.00001"), ge=Decimal("0"))


class BaseRuleContractV1(BaseModel):
    """Frozen immutable base contract; scenarios can never override these fields."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["base_rule_contract_v1"] = "base_rule_contract_v1"
    contract_id: str = Field(min_length=1, max_length=120)
    dataset_release: str = Field(min_length=1, max_length=120)
    dataset_manifest_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    upstream_selection_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    date_start: date
    date_end: date
    initial_cash_cny: Decimal = Field(default=Decimal("10000000.00"), gt=Decimal("0"))
    seat_count: int = Field(default=10, ge=1, le=100)
    seat_target_weight: Decimal = Field(default=Decimal("0.095"), gt=Decimal("0"), le=Decimal("1"))
    cash_buffer_ratio: Decimal = Field(default=Decimal("0.05"), ge=Decimal("0"), lt=Decimal("1"))
    fee_schedule: FeeScheduleV1 = Field(default_factory=FeeScheduleV1)
    closure_delay_sec: int = Field(default=5, ge=0, le=300)
    account_feedback_delay_sec: int = Field(default=65, ge=0, le=600)
    vol_cap_ratio: Decimal = Field(default=Decimal("0.01"), gt=Decimal("0"), le=Decimal("1"))
    amount_cap_ratio: Decimal = Field(default=Decimal("0.01"), gt=Decimal("0"), le=Decimal("1"))
    matcher_ref_price_source: MatcherRefPriceSource = "FROZEN_1MIN_RAW_VWAP"
    matcher_version: str = Field(default="shared_capacity_matcher_v1", min_length=1, max_length=80)
    evidence_policy_version: str = Field(default="five_tier_evidence_v1", min_length=1, max_length=80)
    security_registry_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    corporate_action_asset_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    random_seed: int = Field(default=0)

    @model_validator(mode="after")
    def _validate_contract(self) -> BaseRuleContractV1:
        if self.date_start > self.date_end:
            raise ValueError("date_start must be <= date_end")
        if self.seat_count * self.seat_target_weight + self.cash_buffer_ratio > Decimal("1.0000001"):
            raise ValueError("seat_count * seat_target_weight + cash_buffer_ratio exceeds 1.0")
        return self

    @property
    def base_rule_contract_sha256(self) -> str:
        return sha256_canonical(self.model_dump(mode="python"))

    @property
    def matcher_version_sha256(self) -> str:
        return sha256_canonical(
            {
                "matcher_version": self.matcher_version,
                "matcher_ref_price_source": self.matcher_ref_price_source,
                "vol_cap_ratio": str(self.vol_cap_ratio),
                "amount_cap_ratio": str(self.amount_cap_ratio),
                "closure_delay_sec": self.closure_delay_sec,
                "account_feedback_delay_sec": self.account_feedback_delay_sec,
            }
        )

    def min_receipt_confirmed_at(self, *, bar_start: datetime, visible_at: datetime) -> datetime:
        """Return the plan's immutable minimum receipt confirmation timestamp for a fill."""
        return max(visible_at, bar_start + timedelta(seconds=self.account_feedback_delay_sec))


class OperatorConfigV1(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    operator_count: Literal[1] = 1
    alert_seconds: int = Field(default=5, ge=0, le=300)
    review_seconds_per_batch: int = Field(default=60, ge=0, le=1800)
    click_seconds_per_order: int = Field(default=20, ge=1, le=300)
    cancel_click_seconds: int = Field(default=20, ge=1, le=300)
    query_seconds: int = Field(default=10, ge=0, le=300)
    priority_policy: Literal["CANCEL_THEN_FROZEN_PLAN_ORDER"] = "CANCEL_THEN_FROZEN_PLAN_ORDER"
    calibration_source: str = Field(default="CONTRACT_03F_SYNTHETIC_ASSUMPTION_V1", min_length=1, max_length=120)


class NormalWindowConfigV1(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    sell_start_time: time = Field(default=time(14, 30, 0))
    buy_anchor_rule: Literal[
        "MAX_OF_LAST_NORMAL_SELL_CONFIRM_AND_FIRST_POSITIVE_NET_CASH",
        "FIXED_NORMAL_BUY_START",
    ] = "MAX_OF_LAST_NORMAL_SELL_CONFIRM_AND_FIRST_POSITIVE_NET_CASH"
    buy_wait_after_anchor_seconds: int = Field(default=300, ge=0, le=3600)
    no_normal_sell_anchor_time: time = Field(default=time(14, 30, 0))
    cash_wait_timeout_seconds: int = Field(default=600, ge=0, le=7200)
    on_cash_timeout: Literal["PROCEED_WITH_AVAILABLE_CASH_AND_LOG_TIMEOUT"] = (
        "PROCEED_WITH_AVAILABLE_CASH_AND_LOG_TIMEOUT"
    )
    terminal_cutoff_time: time = Field(default=time(14, 57, 0))

    @model_validator(mode="after")
    def _validate_times(self) -> NormalWindowConfigV1:
        if self.terminal_cutoff_time > time(14, 57, 0):
            raise ValueError("after-hours trading is forbidden: terminal_cutoff_time must be <= 14:57:00")
        if self.sell_start_time < time(9, 30, 0) or self.sell_start_time >= self.terminal_cutoff_time:
            raise ValueError("sell_start_time must lie within [09:30:00, terminal_cutoff_time)")
        if self.no_normal_sell_anchor_time < time(9, 30, 0) or self.no_normal_sell_anchor_time >= self.terminal_cutoff_time:
            raise ValueError("no_normal_sell_anchor_time must lie within [09:30:00, terminal_cutoff_time)")
        return self


class EarlyBoardWindowConfigV1(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    enabled: bool = False
    sell_at_up_limit_enabled: bool = False
    buy_at_down_limit_enabled: bool = False
    must_be_effective_before: time = Field(default=time(14, 0, 0))
    cancel_sweep_start_time: time = Field(default=time(14, 0, 0))
    require_full_visible_minute_touch: Literal[True] = True
    recheck_before_click: Literal[True] = True
    max_early_attempts_per_original_intent: Literal[1] = 1
    remainder_policy: Literal["CANCEL_RECONCILE_THEN_NORMAL_WINDOW_REMAINDER_ONLY"] = (
        "CANCEL_RECONCILE_THEN_NORMAL_WINDOW_REMAINDER_ONLY"
    )
    early_sell_advances_normal_buy_window: Literal[False] = False

    @model_validator(mode="after")
    def _validate_early_board(self) -> EarlyBoardWindowConfigV1:
        if not self.enabled and (self.sell_at_up_limit_enabled or self.buy_at_down_limit_enabled):
            raise ValueError("sell/buy early board flags cannot be true when early_board_window.enabled is false")
        if self.enabled and not (self.sell_at_up_limit_enabled or self.buy_at_down_limit_enabled):
            raise ValueError("early_board_window.enabled requires at least one of sell/buy early board enabled")
        if self.must_be_effective_before > time(14, 0, 0):
            raise ValueError("early board orders must be effective strictly before 14:00:00")
        if self.cancel_sweep_start_time < self.must_be_effective_before or self.cancel_sweep_start_time > time(14, 30, 0):
            raise ValueError("cancel_sweep_start_time must be within [must_be_effective_before, 14:30:00]")
        return self


class ResourceRecheckConfigV1(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    refresh_cash_once: bool = False
    refresh_seat_once: bool = False
    recheck_target_scope: Literal["UNSENT_ORIGINAL_QUEUE_ONLY"] = "UNSENT_ORIGINAL_QUEUE_ONLY"


class NormalWindowReplacementConfigV1(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    max_cancel_replace_per_normal_order: int = Field(default=0, ge=0, le=1)
    forbid_chase_price: Literal[True] = True


class ManualScenarioConfigV1(BaseModel):
    """Declarative pure-manual or matched-TWAP scenario specification (zero executable code)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["manual_scenario_v1"] = "manual_scenario_v1"
    scenario_id: str = Field(min_length=1, max_length=120)
    account_slot: str | None = Field(default=None, pattern=r"^(0[1-9]|10)$")
    display_name_zh: str = Field(min_length=1, max_length=200)
    mode: SimulationMode = "manual_offline"
    base_contract_ref: str = Field(min_length=1, max_length=120)
    extends_template: str | None = Field(default=None, max_length=120)
    operator: OperatorConfigV1 = Field(default_factory=OperatorConfigV1)
    normal_window: NormalWindowConfigV1 = Field(default_factory=NormalWindowConfigV1)
    early_board_window: EarlyBoardWindowConfigV1 = Field(default_factory=EarlyBoardWindowConfigV1)
    resource_recheck: ResourceRecheckConfigV1 = Field(default_factory=ResourceRecheckConfigV1)
    normal_window_replacement: NormalWindowReplacementConfigV1 = Field(default_factory=NormalWindowReplacementConfigV1)
    twap_split_count: int = Field(default=6, ge=1, le=240)

    @model_validator(mode="after")
    def _validate_mode_exclusivity(self) -> ManualScenarioConfigV1:
        if self.mode == "twap_matched":
            if (
                self.early_board_window.enabled
                or self.resource_recheck.refresh_cash_once
                or self.resource_recheck.refresh_seat_once
                or self.normal_window_replacement.max_cancel_replace_per_normal_order > 0
            ):
                raise ValueError("twap_matched mode cannot enable manual early-board, recheck, or cancel-replace knobs")
        return self

    def economic_scenario_dict(self) -> dict[str, Any]:
        """Return canonical economic semantics excluding display names, IDs, paths, and runtime labels."""
        data = self.model_dump(mode="python")
        for non_economic_key in ("scenario_id", "display_name_zh", "extends_template", "account_slot"):
            data.pop(non_economic_key, None)
        return data


class ManualSemanticIdentityV1(BaseModel):
    """Canonical factorless semantic identity for manual offline simulation runs (C08 / D-05)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["manual_sim_semantic_identity_v1"] = MANUAL_SIM_IDENTITY_SCHEMA
    config_capture_complete: Literal[True] = True
    factor_list: list[str] = Field(default_factory=list)
    dataset_manifest_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    upstream_selection_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    date_range: dict[str, str]
    initial_cash: str = Field(min_length=1, max_length=64)
    base_rule_contract_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    compiled_scenario_canonical_json: str = Field(min_length=2)
    matcher_version_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    fee_schedule_version: str = Field(min_length=1, max_length=80)
    corporate_action_asset_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    evidence_policy_version: str = Field(min_length=1, max_length=80)
    random_seed: int

    @model_validator(mode="after")
    def _validate_identity(self) -> ManualSemanticIdentityV1:
        if self.factor_list != []:
            raise ValueError("manual_sim_semantic_identity_v1 requires factor_list == []")
        try:
            start = date.fromisoformat(self.date_range["start"])
            end = date.fromisoformat(self.date_range["end"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("date_range must contain valid ISO start and end dates") from exc
        if start > end:
            raise ValueError("date_range.start must be <= date_range.end")
        if Decimal(self.initial_cash) <= 0:
            raise ValueError("initial_cash must be positive")
        return self

    @property
    def manual_semantic_identity_sha256(self) -> str:
        return sha256_canonical(self.model_dump(mode="python"))


class CompiledManualPlan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    base_contract: BaseRuleContractV1
    scenario: ManualScenarioConfigV1
    compiled_scenario_canonical_json: str
    semantic_identity: ManualSemanticIdentityV1
    manual_semantic_identity_sha256: str = Field(pattern=SHA256_HEX_PATTERN)
    config_sha256: str = Field(pattern=SHA256_HEX_PATTERN)


class PlanDiffPreview(BaseModel):
    """Non-economic configuration diff preview (guaranteed zero economic accounts consumed)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    zero_economic_accounts: Literal[True] = True
    ref_scenario_id: str
    candidate_scenario_id: str
    ref_identity_sha256: str
    candidate_identity_sha256: str
    economically_identical: bool
    changed_fields: dict[str, dict[str, Any]]
    synthetic_preview_summary: dict[str, Any]
