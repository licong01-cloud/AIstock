"""Full Advisory Program lifecycle service.

The Advisory Program layer is deliberately non-trading: it manages long-running
recommendation programs, daily reviews, episode return snapshots, replay, and
leaderboard metrics without creating orders or writing execution-side state.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from math import isfinite
from typing import Any, Callable, Iterable, Mapping, Protocol
from uuid import uuid4
from zoneinfo import ZoneInfo

import psycopg2.extras

from backend.db.pg_pool import get_conn
from backend.services.advisory_quality import generate_quality_report
from backend.services.advisory_historical_range.program_performance import (
    ProgramPerformanceMarketReader,
    compare_program_outcomes,
    cost_contract,
    episode_performance,
    fixed_five_day_outcomes,
    net_return,
    performance_metrics,
    performance_metrics_from_views,
    reporting_cutoff,
)
from backend.services.advisory_universe import (
    AdvisoryUniverseContractError,
    AdvisoryUniverseResolver,
    CoreIndexAdvisoryUniverseResolver,
    build_universe_admission_receipt,
    normalize_advisory_universe_selection,
)
from backend.services.advisory_list_transition import (
    ACTION_ENTER as TRANSITION_ACTION_ENTER,
    ACTION_EXIT as TRANSITION_ACTION_EXIT,
    ACTION_HOLD as TRANSITION_ACTION_HOLD,
    ACTION_WAITING as TRANSITION_ACTION_WAITING,
    ACTION_WATCH as TRANSITION_ACTION_WATCH,
    AdvisoryListTransitionEngine,
    AdvisoryTransitionCandidateV1,
    AdvisoryTransitionEpisodeV1,
    AdvisoryTransitionPolicyV1,
    AdvisoryTransitionRankObservationV1,
)
from backend.services.paper_trading_v2.symbol_names import PaperV2SymbolNameResolver
from backend.services.selection_center.runtime_profile import (
    SELECTION_CONTROLS_VERSION,
    SELECTION_CONTROL_FIELDS,
    SelectionControlsInput,
    SelectionRuntimeProfile,
    parse_selection_controls_profile,
    selection_controls_view,
    strip_selection_controls,
)
from backend.services.selection_center.models import SelectionMode, SelectionRun, SelectionRunStatus
from backend.services.selection_center.result_enrichment import SELECTION_PRICE_MODE_DAILY_DB_ONLY
from backend.services.selection_center.service import SelectionCenterService
from backend.services.trading_calendar_status import TradingCalendarStatusService
from backend.services.trading_core.errors import (
    DataUnavailableError,
    InvalidStateTransitionError,
    RuntimeConfigInvalidError,
    UnsupportedFeatureError,
)


logger = logging.getLogger(__name__)


PROGRAM_STATUS_DRAFT = "DRAFT"
PROGRAM_STATUS_ENABLED = "ENABLED"
PROGRAM_STATUS_PAUSED = "PAUSED"
PROGRAM_STATUS_REVIEWING = "REVIEWING"
PROGRAM_STATUS_WAITING_DATA = "WAITING_DATA"
PROGRAM_STATUS_REVIEW_FAILED = "REVIEW_FAILED"
PROGRAM_STATUS_ARCHIVED = "ARCHIVED"
ACTIVE_PROGRAM_STATUSES = {PROGRAM_STATUS_ENABLED, PROGRAM_STATUS_REVIEWING, PROGRAM_STATUS_WAITING_DATA}

PACKAGE_MODE_SINGLE = "single_package"
PACKAGE_MODE_FUSION = "fusion_pool"
PACKAGE_MODE_WEIGHTED_RANK_FUSION = "weighted_rank_fusion"
PACKAGE_MODE_UNION = "union"
PACKAGE_MODE_INTERSECTION = "intersection"
PACKAGE_MODE_SLEEVE_FUTURE = "sleeve_mode_future"
PACKAGE_MODES_REQUIRING_MULTI_PACKAGE = {
    PACKAGE_MODE_FUSION,
    PACKAGE_MODE_WEIGHTED_RANK_FUSION,
    PACKAGE_MODE_UNION,
    PACKAGE_MODE_INTERSECTION,
}

PRICE_BASIS_NEXT_OPEN = "next_open_executable"
PRICE_BASIS_SIGNAL_CLOSE = "signal_close"
PRICE_BASIS_NEXT_CLOSE = "next_close"
SUPPORTED_PRICE_BASIS = {PRICE_BASIS_NEXT_OPEN, PRICE_BASIS_SIGNAL_CLOSE, PRICE_BASIS_NEXT_CLOSE}

REVIEW_STATUS_SUCCEEDED = "SUCCEEDED"
REVIEW_STATUS_WAITING_DATA = "WAITING_DATA"
REVIEW_STATUS_REVIEW_FAILED = "REVIEW_FAILED"
REVIEW_STATUS_STALE = "STALE"

EPISODE_STATUS_ACTIVE = "ACTIVE"
EPISODE_STATUS_EXITED = "EXITED"

ACTION_ENTER = "ENTER"
ACTION_HOLD = "HOLD"
ACTION_EXIT = "EXIT"
ACTION_WAITING = "WAITING"

BINDING_STATUS_DRAFT = "DRAFT"
BINDING_STATUS_ACTIVE = "ACTIVE"
BINDING_STATUS_RETIRED = "RETIRED"
BINDING_INTERVAL_SEMANTICS = "LEFT_CLOSED_RIGHT_OPEN"

REASON_BINDING_EFFECTIVE_DATE_REQUIRED = "ADVISORY_BINDING_EFFECTIVE_DATE_REQUIRED"
REASON_BINDING_EFFECTIVE_DATE_IN_PAST = "ADVISORY_BINDING_EFFECTIVE_DATE_IN_PAST"
REASON_BINDING_EFFECTIVE_DATE_NOT_TRADING = "ADVISORY_BINDING_EFFECTIVE_DATE_NOT_TRADING"
REASON_ADVISORY_UNIVERSE_BINDING_MISMATCH = "ADVISORY_UNIVERSE_BINDING_MISMATCH"
REASON_BINDING_INTERVAL_OVERLAP = "ADVISORY_BINDING_INTERVAL_OVERLAP"
REASON_BINDING_EXPECTED_VERSION_CONFLICT = "ADVISORY_BINDING_EXPECTED_VERSION_CONFLICT"
REASON_LEGACY_NULL_BINDING_RESEARCH_ONLY = "ADVISORY_PHASE0A_LEGACY_NULL_BINDING_RESEARCH_ONLY"

REVIEW_RUN_TYPE_PREVIEW = "PREVIEW"
REVIEW_RUN_TYPE_RUN = "RUN"
REVIEW_RUN_TYPE_REPLAY = "REPLAY"
REVIEW_RUN_STATUS_SUCCEEDED = "SUCCEEDED"
REVIEW_RUN_STATUS_WAITING_DATA = "WAITING_DATA"
REVIEW_RUN_STATUS_FAILED = "FAILED"

LIST_VERSION_STATUS_PREVIEW = "PREVIEW"
LIST_VERSION_STATUS_PUBLISHED = "PUBLISHED"
LIST_VERSION_STATUS_REPLAY = "REPLAY"

EXIT_NONE = "NONE"
EXIT_STOP_LOSS = "STOP_LOSS"
EXIT_STOP_LOSS_DEFERRED_T1 = "STOP_LOSS_DEFERRED_T1"
EXIT_TAKE_PROFIT = "TAKE_PROFIT"
EXIT_TRAILING_TAKE_PROFIT = "TRAILING_TAKE_PROFIT"
EXIT_ALPHA_RANK_DROP = "ALPHA_RANK_DROP_EXIT"
EXIT_TIME_STOP = "TIME_STOP"
EXIT_REPLACEMENT_BUDGET = "REPLACEMENT_BUDGET_LIMIT"
EXIT_REPLAY_END = "REPLAY_END_MARK"

REVIEW_REASON_WAITING_EVIDENCE = "WAITING_EVIDENCE"
REVIEW_REASON_WAITING_PRICE = "WAITING_PRICE"
REVIEW_REASON_NOT_IN_CURRENT_TOPK = "NOT_IN_CURRENT_TOPK"

REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED = "ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED"
REASON_ADVISORY_EXIT_OBSERVATION_DEPTH_INSUFFICIENT = "ADVISORY_EXIT_OBSERVATION_DEPTH_INSUFFICIENT"

WIN_INCLUDED = "INCLUDED"
WIN_EXCLUDED = "EXCLUDED"
WIN_OPEN_MARK = "OPEN_MARK_TO_MARKET"

MARKET_PRICE_UNIT_DIVISOR = 1000.0
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

DEFAULT_REVIEW_POLICY: dict[str, Any] = {
    "rank_enter_threshold": 20,
    "rank_exit_threshold": 40,
    "rank_exit_confirm_days": 2,
    "daily_replacement_budget": 5,
    "stop_loss_bps": 800,
    "take_profit_bps": 1800,
    "trailing_stop_bps": 700,
    "time_stop_days": 20,
    "take_profit_mode": "trailing",
}


def normalize_advisory_review_policy(
    raw: Mapping[str, Any] | None,
    *,
    target_count: int,
) -> dict[str, Any]:
    """Build the canonical policy shared by current and historical Advisory."""

    if target_count <= 0 or target_count > 100:
        raise RuntimeConfigInvalidError(
            "advisory target_count must be between 1 and 100",
            context={"target_count": target_count},
        )
    policy = {
        **DEFAULT_REVIEW_POLICY,
        "rank_enter_threshold": target_count,
        "rank_exit_threshold": target_count * 2,
        **dict(raw or {}),
    }
    for key in (
        "rank_enter_threshold",
        "rank_exit_threshold",
        "rank_exit_confirm_days",
        "daily_replacement_budget",
        "stop_loss_bps",
        "take_profit_bps",
        "trailing_stop_bps",
        "time_stop_days",
    ):
        policy[key] = int(policy[key])
        if policy[key] < 0:
            raise RuntimeConfigInvalidError(
                "advisory review policy values must be non-negative",
                context={"field": key},
            )
    if policy["rank_enter_threshold"] <= 0 or policy["rank_exit_threshold"] < policy["rank_enter_threshold"]:
        raise RuntimeConfigInvalidError("rank_exit_threshold must be >= rank_enter_threshold > 0")
    if policy["daily_replacement_budget"] <= 0:
        raise RuntimeConfigInvalidError("daily_replacement_budget must be positive")
    return policy


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class AdvisoryProgram:
    program_id: str
    program_name: str
    status: str
    target_count: int
    package_mode: str
    package_ids: list[str]
    package_weights: dict[str, float]
    fusion_method: str | None
    package_set_hash: str
    fusion_policy_sha256: str | None
    review_policy: dict[str, Any]
    review_policy_sha256: str
    entry_price_basis: str
    exit_price_basis: str
    review_schedule: dict[str, Any]
    version: int = 1
    created_by: str | None = None
    enabled_since: datetime | None = None
    last_review_status: str | None = None
    latest_review_trade_date: date | None = None
    created_at: datetime = field(default_factory=_utcnow)
    updated_at: datetime = field(default_factory=_utcnow)
    recommendation_policy_version: str = "advisory_recommendation_legacy_v1"


@dataclass(frozen=True)
class AdvisoryStrategyBindingVersion:
    binding_version_id: str
    program_id: str
    program_version: int
    package_mode: str
    package_ids: list[str]
    package_weights: dict[str, float]
    fusion_method: str | None
    package_set_hash: str
    fusion_policy_sha256: str | None
    runtime_config_json: dict[str, Any] = field(default_factory=dict)
    effective_from_trade_date: date | None = None
    effective_to_trade_date: date | None = None
    activation_status: str = BINDING_STATUS_ACTIVE
    activation_reason: str | None = None
    source_replay_run_id: str | None = None
    created_by: str | None = None
    created_at: datetime = field(default_factory=_utcnow)
    activated_at: datetime | None = None


@dataclass(frozen=True)
class AdvisoryReviewRun:
    review_run_id: str
    program_id: str
    binding_version_id: str
    trade_date: date
    run_type: str
    status: str
    data_source: str
    selection_run_id: str | None = None
    selection_run_ids: list[str] = field(default_factory=list)
    runtime_config_json: dict[str, Any] = field(default_factory=dict)
    started_at: datetime = field(default_factory=_utcnow)
    finished_at: datetime | None = None
    error_json: dict[str, Any] | None = None
    created_by: str | None = None


@dataclass(frozen=True)
class AdvisoryRecommendationListVersion:
    list_version_id: str
    program_id: str
    binding_version_id: str
    review_run_id: str
    trade_date: date
    previous_list_version_id: str | None
    version_status: str
    target_count: int
    active_count: int
    entered_count: int
    held_count: int
    exited_count: int
    waiting_count: int
    changed_count: int
    turnover_rate: float | None
    overlap_rate: float | None
    summary_json: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=_utcnow)


@dataclass(frozen=True)
class AdvisoryRecommendationListItem:
    list_item_id: str
    list_version_id: str
    program_id: str
    binding_version_id: str
    symbol: str
    item_state: str
    action: str
    reason_code: str
    stock_name: str | None = None
    episode_id: str | None = None
    previous_action: str | None = None
    rank: int | None = None
    score: float | None = None
    previous_rank: int | None = None
    previous_score: float | None = None
    entry_price: float | None = None
    exit_price: float | None = None
    price_basis: str | None = None
    effective_trade_date: date | None = None
    operation_advice_json: dict[str, Any] = field(default_factory=dict)
    component_scores_json: dict[str, Any] = field(default_factory=dict)
    evidence_json: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=_utcnow)


@dataclass(frozen=True)
class AdvisoryCandidate:
    symbol: str
    rank: int
    score: float | None = None
    reference_price: float | None = None
    signal_close: float | None = None
    next_open_executable: float | None = None
    next_close: float | None = None
    component_scores: dict[str, Any] = field(default_factory=dict)
    stock_name: str | None = None
    source_run_id: str | None = None
    selection_entry_price_time: str | None = None
    reference_price_trade_date: date | None = None


@dataclass(frozen=True)
class AdvisoryMarketMark:
    symbol: str
    trade_date: date
    mark_price: float | None = None
    signal_close: float | None = None
    next_open_executable: float | None = None
    next_close: float | None = None
    suspended: bool = False
    price_quality_status: str = "OK"


@dataclass(frozen=True)
class AdvisoryMetricMarketMark:
    episode_id: str
    symbol: str
    trade_date: date
    mark_price: float
    max_price: float | None = None
    min_price: float | None = None
    observation_count: int = 0


@dataclass(frozen=True)
class AdvisoryEpisode:
    episode_id: str
    program_id: str
    program_version: int
    symbol: str
    status: str
    signal_date: date
    effective_entry_date: date
    entry_price: float
    entry_price_basis: str
    entry_rank: int
    stock_name: str | None = None
    entry_score: float | None = None
    current_rank: int | None = None
    current_score: float | None = None
    exit_signal_date: date | None = None
    effective_exit_date: date | None = None
    exit_price: float | None = None
    exit_price_basis: str | None = None
    exit_reason: str | None = None
    holding_trading_days: int = 0
    return_bps: float | None = None
    is_win: bool | None = None
    win_rate_inclusion_status: str = WIN_INCLUDED
    max_runup_bps: float | None = None
    max_drawdown_bps: float | None = None
    still_active_mark_price: float | None = None
    price_quality_status: str = "OK"
    weak_rank_confirm_days: int = 0
    source_run_id: str | None = None
    evidence_json: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=_utcnow)
    updated_at: datetime = field(default_factory=_utcnow)


@dataclass(frozen=True)
class AdvisoryReviewDecision:
    program_id: str
    program_version: int
    trade_date: date
    symbol: str
    action: str
    reason_code: str
    review_status: str
    stock_name: str | None = None
    episode_id: str | None = None
    rank: int | None = None
    score: float | None = None
    entry_price: float | None = None
    exit_price: float | None = None
    return_bps: float | None = None
    binding_version_id: str | None = None
    review_run_id: str | None = None
    list_version_id: str | None = None
    evidence_json: dict[str, Any] = field(default_factory=dict)
    operation_advice_json: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=_utcnow)


@dataclass(frozen=True)
class AdvisoryReviewResult:
    program: AdvisoryProgram
    trade_date: date
    review_status: str
    decisions: list[AdvisoryReviewDecision]
    active_pool: list[AdvisoryEpisode]
    metrics: dict[str, Any]
    preview: bool = False
    binding_version_id: str | None = None
    review_run_id: str | None = None
    list_version_id: str | None = None
    change_summary: dict[str, Any] = field(default_factory=dict)
    list_items: list[AdvisoryRecommendationListItem] = field(default_factory=list)


class AdvisoryProgramRepository(Protocol):
    def create_program(self, program: AdvisoryProgram) -> AdvisoryProgram: ...
    def create_program_with_binding(
        self, program: AdvisoryProgram, binding: AdvisoryStrategyBindingVersion
    ) -> AdvisoryProgram: ...
    def update_program(self, program: AdvisoryProgram) -> AdvisoryProgram: ...
    def replace_program_binding(
        self,
        program: AdvisoryProgram,
        binding: AdvisoryStrategyBindingVersion,
        *,
        expected_program_version: int,
        expected_binding_version_id: str,
    ) -> tuple[AdvisoryProgram, AdvisoryStrategyBindingVersion]: ...
    def get_program(self, program_id: str) -> AdvisoryProgram: ...
    def list_programs(self, *, include_archived: bool = False) -> list[AdvisoryProgram]: ...
    def create_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion: ...
    def activate_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion: ...
    def get_active_binding_version(self, program_id: str) -> AdvisoryStrategyBindingVersion | None: ...
    def list_binding_versions(self, program_id: str) -> list[AdvisoryStrategyBindingVersion]: ...
    def create_review_run(self, review_run: AdvisoryReviewRun) -> AdvisoryReviewRun: ...
    def latest_acquired_decision_date(self, program_id: str) -> date | None: ...
    def latest_list_version(
        self, program_id: str, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None: ...
    def list_version_for_date(
        self, program_id: str, trade_date: date, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None: ...
    def create_list_version(
        self, list_version: AdvisoryRecommendationListVersion, items: list[AdvisoryRecommendationListItem]
    ) -> AdvisoryRecommendationListVersion: ...
    def list_versions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryRecommendationListVersion]: ...
    def get_list_version(self, list_version_id: str) -> AdvisoryRecommendationListVersion: ...
    def list_version_items(self, list_version_id: str) -> list[AdvisoryRecommendationListItem]: ...
    def active_episodes(self, program_id: str) -> list[AdvisoryEpisode]: ...
    def all_latest_episodes(self, program_id: str) -> list[AdvisoryEpisode]: ...
    def insert_episode_snapshot(self, episode: AdvisoryEpisode) -> AdvisoryEpisode: ...
    def insert_review_decision_once(self, decision: AdvisoryReviewDecision) -> AdvisoryReviewDecision: ...
    def list_review_decisions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryReviewDecision]: ...
    def count_review_decisions(self, program_id: str) -> int: ...
    def insert_metric_snapshot(self, program_id: str, metrics: dict[str, Any]) -> dict[str, Any]: ...
    def latest_metric_snapshot(self, program_id: str) -> dict[str, Any] | None: ...
    def create_replay_run(self, payload: dict[str, Any]) -> dict[str, Any]: ...


class AdvisoryTradingCalendarProvider(Protocol):
    def list_trading_days(self, start_date: date, end_date: date) -> list[date]: ...
    def next_trading_day(self, anchor_date: date, *, inclusive: bool = False) -> date: ...


def _binding_error(reason_code: str, message: str, **context: Any) -> RuntimeConfigInvalidError:
    return RuntimeConfigInvalidError(message, context={"reason_code": reason_code, **context})


def _advisory_package_controls(
    config: Mapping[str, Any], package_id: str,
) -> SelectionRuntimeProfile:
    override = config.get(package_id)
    # Selection shallowly overlays the package settings before resolving the profile.
    effective = {**config, **override} if isinstance(override, dict) else config
    return parse_selection_controls_profile(effective)


def advisory_phase2_position_controls(*, config: Mapping[str, Any], package_id: str,
                                      target_date: date, cutoff: date | None,
                                      holding_symbols: set[str]) -> dict[str, Any] | None:
    """Freeze the same dated controls for publication, review and settlement."""
    override = config.get(package_id)
    effective = {**config, **override} if isinstance(override, dict) else config
    phase2 = {"manual_buy_blacklist", "st_force_exit"}
    if not (phase2.intersection(effective) or phase2.intersection(effective.get("runtime_profile") or {})):
        return None
    controls = parse_selection_controls_profile(effective)
    st_exits = {}
    if controls.st_force_exit and holding_symbols:
        from backend.services.selection_center.risk_policy import confirmed_st_exit_decisions
        from backend.services.selection_center.runtime_profile import parse_selection_runtime_profile

        if cutoff is None:
            raise DataUnavailableError("Advisory ST exit requires the frozen decision cutoff",
                                       context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
        st_exits = confirmed_st_exit_decisions(
            symbols=sorted(holding_symbols), trade_date=target_date, cutoff_date=cutoff,
            profile=parse_selection_runtime_profile(effective).risk_policy,
        )
    return {"schema_version": "advisory_phase2_position_controls_v1", "target_date": target_date.isoformat(),
            "cutoff": cutoff.isoformat() if cutoff else None, "holding_symbols": sorted(holding_symbols),
            "manual_buy_blocks": controls.manual_buy_blocks(target_date), "st_force_exit": bool(controls.st_force_exit),
            "st_exit_suggestions": {symbol: value.model_dump(mode="json") for symbol, value in st_exits.items()}}


def _require_advisory_hmm_off(enabled: bool) -> None:
    if enabled:
        raise RuntimeConfigInvalidError(
            "a new binding cannot enable HMM without daily admission",
            context={"reason_code": "HMM_DAILY_ADMISSION_NOT_AVAILABLE"},
        )


def _advisory_review_selection_defaults(profile: dict[str, Any]) -> None:
    profile.setdefault(
        "hmm",
        {"enabled": False, "model_config_id": None, "model_snapshot_id": None, "signal_preset": None},
    )
    profile.setdefault("industry_blacklist", [])


def _pin_package_selection_controls(config: dict[str, Any], package_ids: Iterable[str]) -> None:
    runtime_profile = config["runtime_profile"]
    for package_id in package_ids:
        override = config.get(package_id)
        if not isinstance(override, Mapping):
            continue
        normalized = strip_selection_controls(override)
        if "runtime_profile" in normalized:
            normalized["runtime_profile"] = {
                **(normalized["runtime_profile"] or {}),
                **{key: deepcopy(runtime_profile[key]) for key in SELECTION_CONTROL_FIELDS if key in runtime_profile},
            }
        config[package_id] = normalized


def _freeze_selection_controls(
    config: dict[str, Any], controls: SelectionControlsInput, package_id: str, *,
    previous_package_id: str | None = None,
) -> dict[str, Any]:
    source = _advisory_package_controls(config, package_id)
    if not controls.disable_hmm:
        previous_hmm_enabled = (
            previous_package_id is not None and previous_package_id != package_id
            and _advisory_package_controls(config, previous_package_id).hmm.enabled
        )
        _require_advisory_hmm_off(source.hmm.enabled or previous_hmm_enabled)
    controls.require_known_industries()
    controls.require_known_manual_symbols()
    controls = controls.model_copy(update={
        key: getattr(source, key) for key in ("manual_buy_blacklist", "st_force_exit")
        if getattr(controls, key) is None and getattr(source, key) is not None
    })
    result = strip_selection_controls(config)
    result["selection_controls_version"] = SELECTION_CONTROLS_VERSION
    profile = result["runtime_profile"] = dict(result.get("runtime_profile") or {})
    profile.update(
        industry_blacklist=controls.industry_blacklist,
        risk_policy=controls.selection_risk(source.risk_policy.model_dump(mode="json", exclude_unset=True)),
        hmm={"enabled": False},
    )
    for key in ("manual_buy_blacklist", "st_force_exit"):
        if getattr(controls, key) is not None:
            profile[key] = controls.model_dump(mode="json")[key]
    validated = parse_selection_controls_profile(result)
    profile.update(
        industry_blacklist=validated.industry_blacklist,
        risk_policy=validated.risk_policy.model_dump(mode="json", exclude_unset=True),
        hmm=validated.hmm.model_dump(mode="json", exclude_unset=True),
    )
    _pin_package_selection_controls(result, (package_id,))
    return result


def _successor_runtime_config(
    active_binding: AdvisoryStrategyBindingVersion,
    requested_binding: Mapping[str, Any],
) -> dict[str, Any]:
    requested = requested_binding.get("runtime_config_json")
    if requested is None:
        config = deepcopy(active_binding.runtime_config_json)
        runtime_config_was_explicit = False
    elif not isinstance(requested, Mapping):
        raise RuntimeConfigInvalidError("advisory binding runtime_config_json must be an object")
    else:
        config = deepcopy(dict(requested))
        runtime_config_was_explicit = True
    explicit_selection = requested_binding.get("universe_selection")
    embedded_selection = config.get("universe_selection")
    try:
        normalized_explicit = (
            normalize_advisory_universe_selection(explicit_selection) if explicit_selection is not None else None
        )
        normalized_embedded = (
            normalize_advisory_universe_selection(embedded_selection) if embedded_selection is not None else None
        )
    except AdvisoryUniverseContractError as exc:
        raise RuntimeConfigInvalidError(
            str(exc),
            context={"reason_code": exc.reason_code, **exc.context},
        ) from exc
    if (
        runtime_config_was_explicit
        and normalized_explicit is not None
        and normalized_embedded is not None
        and normalized_explicit != normalized_embedded
    ):
        raise RuntimeConfigInvalidError(
            "advisory binding universe_selection conflicts with runtime_config_json",
            context={
                "reason_code": REASON_ADVISORY_UNIVERSE_BINDING_MISMATCH,
                "explicit_universe_selection": normalized_explicit,
                "runtime_universe_selection": normalized_embedded,
            },
        )
    if normalized_explicit is not None:
        config["universe_selection"] = normalized_explicit
    elif normalized_embedded is not None:
        config["universe_selection"] = normalized_embedded
    elif active_binding.runtime_config_json.get("universe_selection") is not None:
        try:
            config["universe_selection"] = normalize_advisory_universe_selection(
                active_binding.runtime_config_json["universe_selection"]
            )
        except AdvisoryUniverseContractError as exc:
            raise RuntimeConfigInvalidError(
                str(exc),
                context={"reason_code": exc.reason_code, **exc.context},
            ) from exc
    return config


def _latest_acquired_decision_date_with_cursor(cur: Any, program_id: str) -> date | None:
    cur.execute(
        """
        SELECT MAX(trade_date) AS latest_trade_date
        FROM (
            SELECT trade_date
            FROM app.advisory_review_run
            WHERE program_id = %s AND run_type = %s
            UNION ALL
            SELECT trade_date
            FROM app.advisory_recommendation_list_version
            WHERE program_id = %s AND version_status = %s
        ) AS acquired_decision_dates
        """,
        (program_id, REVIEW_RUN_TYPE_RUN, program_id, LIST_VERSION_STATUS_PUBLISHED),
    )
    row = cur.fetchone()
    if not row:
        return None
    value = row.get("latest_trade_date") if isinstance(row, Mapping) else row[0]
    return _parse_date(value)


def _validate_successor_binding(
    *,
    binding: AdvisoryStrategyBindingVersion,
    existing_bindings: Iterable[AdvisoryStrategyBindingVersion],
    active_binding: AdvisoryStrategyBindingVersion | None,
) -> None:
    if binding.effective_from_trade_date is None:
        raise _binding_error(
            REASON_BINDING_EFFECTIVE_DATE_REQUIRED, "advisory binding effective_from_trade_date is required"
        )
    if (
        binding.effective_to_trade_date is not None
        and binding.effective_to_trade_date <= binding.effective_from_trade_date
    ):
        raise _binding_error(
            REASON_BINDING_INTERVAL_OVERLAP,
            "advisory binding interval must be non-empty and left-closed/right-open",
        )
    if (
        active_binding is not None
        and active_binding.effective_from_trade_date is not None
        and binding.effective_from_trade_date <= active_binding.effective_from_trade_date
    ):
        raise _binding_error(
            REASON_BINDING_INTERVAL_OVERLAP,
            "successor binding must start after the active dated binding",
            active_effective_from_trade_date=active_binding.effective_from_trade_date.isoformat(),
            requested_effective_from_trade_date=binding.effective_from_trade_date.isoformat(),
        )
    for row in existing_bindings:
        if row.binding_version_id == binding.binding_version_id or row.binding_version_id == (
            active_binding.binding_version_id if active_binding else None
        ):
            continue
        if row.effective_from_trade_date is None:
            continue
        existing_to = row.effective_to_trade_date or date.max
        successor_to = binding.effective_to_trade_date or date.max
        if binding.effective_from_trade_date < existing_to and row.effective_from_trade_date < successor_to:
            raise _binding_error(
                REASON_BINDING_INTERVAL_OVERLAP,
                "successor binding overlaps an existing dated binding",
                conflicting_binding_version_id=row.binding_version_id,
                requested_effective_from_trade_date=binding.effective_from_trade_date.isoformat(),
            )


class InMemoryAdvisoryProgramRepository:
    def __init__(self) -> None:
        self.programs: dict[str, AdvisoryProgram] = {}
        self.binding_versions: list[AdvisoryStrategyBindingVersion] = []
        self.review_runs: list[AdvisoryReviewRun] = []
        self.list_versions_store: list[AdvisoryRecommendationListVersion] = []
        self.list_items: list[AdvisoryRecommendationListItem] = []
        self.episode_snapshots: list[AdvisoryEpisode] = []
        self.review_decisions: dict[tuple[str, str, date], AdvisoryReviewDecision] = {}
        self.metric_snapshots: list[dict[str, Any]] = []
        self.replay_runs: list[dict[str, Any]] = []

    def create_program(self, program: AdvisoryProgram) -> AdvisoryProgram:
        if program.program_id in self.programs:
            raise RuntimeConfigInvalidError(
                "advisory program already exists", context={"program_id": program.program_id}
            )
        self.programs[program.program_id] = program
        return program

    def create_program_with_binding(
        self, program: AdvisoryProgram, binding: AdvisoryStrategyBindingVersion
    ) -> AdvisoryProgram:
        if program.program_id in self.programs:
            raise RuntimeConfigInvalidError(
                "advisory program already exists", context={"program_id": program.program_id}
            )
        if binding.program_id != program.program_id or binding.program_version != program.version:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "initial binding must belong to the created advisory program version",
            )
        _validate_successor_binding(binding=binding, existing_bindings=[], active_binding=None)
        self.programs[program.program_id] = program
        self.binding_versions.append(binding)
        return program

    def update_program(self, program: AdvisoryProgram) -> AdvisoryProgram:
        if program.program_id not in self.programs:
            raise DataUnavailableError("advisory program does not exist", context={"program_id": program.program_id})
        self.programs[program.program_id] = program
        return program

    def replace_program_binding(
        self,
        program: AdvisoryProgram,
        binding: AdvisoryStrategyBindingVersion,
        *,
        expected_program_version: int,
        expected_binding_version_id: str,
    ) -> tuple[AdvisoryProgram, AdvisoryStrategyBindingVersion]:
        current = self.get_program(program.program_id)
        if current.version != expected_program_version:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "advisory program version changed before binding replacement",
                expected_program_version=expected_program_version,
                actual_program_version=current.version,
            )
        active = self.get_active_binding_version(program.program_id)
        if active is None or active.binding_version_id != expected_binding_version_id:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "advisory active binding changed before replacement",
                expected_binding_version_id=expected_binding_version_id,
                actual_binding_version_id=active.binding_version_id if active else None,
            )
        if binding.program_id != current.program_id or binding.program_version != program.version:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "successor binding must use the updated advisory program version",
            )
        existing = [row for row in self.binding_versions if row.program_id == program.program_id]
        _validate_successor_binding(binding=binding, existing_bindings=existing, active_binding=active)
        latest_acquired_date = self.latest_acquired_decision_date(program.program_id)
        if latest_acquired_date is not None and binding.effective_from_trade_date <= latest_acquired_date:
            raise _binding_error(
                REASON_BINDING_EFFECTIVE_DATE_IN_PAST,
                "successor binding cannot cover an already acquired decision date",
                latest_acquired_decision_date=latest_acquired_date.isoformat(),
                requested_effective_from_trade_date=binding.effective_from_trade_date.isoformat(),
            )

        retired_active = replace(
            active,
            activation_status=BINDING_STATUS_RETIRED,
            effective_to_trade_date=(
                binding.effective_from_trade_date
                if active.effective_from_trade_date is not None
                else active.effective_to_trade_date
            ),
        )
        self.binding_versions = [
            retired_active if row.binding_version_id == active.binding_version_id else row
            for row in self.binding_versions
        ]
        self.programs[program.program_id] = program
        self.binding_versions.append(binding)
        return program, binding

    def get_program(self, program_id: str) -> AdvisoryProgram:
        program = self.programs.get(program_id)
        if program is None:
            raise DataUnavailableError("advisory program does not exist", context={"program_id": program_id})
        return program

    def list_programs(self, *, include_archived: bool = False) -> list[AdvisoryProgram]:
        rows = list(self.programs.values())
        if not include_archived:
            rows = [row for row in rows if row.status != PROGRAM_STATUS_ARCHIVED]
        return sorted(rows, key=lambda row: (row.created_at, row.program_id))

    def create_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion:
        if any(row.binding_version_id == binding.binding_version_id for row in self.binding_versions):
            raise RuntimeConfigInvalidError(
                "advisory binding version already exists", context={"binding_version_id": binding.binding_version_id}
            )
        if binding.activation_status == BINDING_STATUS_ACTIVE:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "direct ACTIVE binding writes are retired; use replace_program_binding",
                program_id=binding.program_id,
            )
        self.binding_versions.append(binding)
        return binding

    def activate_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion:
        raise _binding_error(
            REASON_BINDING_EXPECTED_VERSION_CONFLICT,
            "direct binding activation is retired; use replace_program_binding",
            program_id=binding.program_id,
        )

    def get_active_binding_version(self, program_id: str) -> AdvisoryStrategyBindingVersion | None:
        rows = [
            row
            for row in self.binding_versions
            if row.program_id == program_id and row.activation_status == BINDING_STATUS_ACTIVE
        ]
        if len(rows) > 1:
            raise _binding_error(
                REASON_BINDING_INTERVAL_OVERLAP,
                "advisory program has multiple active binding versions",
                program_id=program_id,
                active_binding_version_ids=sorted(row.binding_version_id for row in rows),
            )
        return sorted(rows, key=lambda row: row.created_at)[-1] if rows else None

    def list_binding_versions(self, program_id: str) -> list[AdvisoryStrategyBindingVersion]:
        return sorted(
            [row for row in self.binding_versions if row.program_id == program_id],
            key=lambda row: (row.created_at, row.binding_version_id),
            reverse=True,
        )

    def create_review_run(self, review_run: AdvisoryReviewRun) -> AdvisoryReviewRun:
        self.review_runs.append(review_run)
        return review_run

    def latest_acquired_decision_date(self, program_id: str) -> date | None:
        review_dates = [
            row.trade_date
            for row in self.review_runs
            if row.program_id == program_id and row.run_type == REVIEW_RUN_TYPE_RUN
        ]
        published_dates = [
            row.trade_date
            for row in self.list_versions_store
            if row.program_id == program_id and row.version_status == LIST_VERSION_STATUS_PUBLISHED
        ]
        dates = [*review_dates, *published_dates]
        return max(dates) if dates else None

    def latest_list_version(
        self, program_id: str, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None:
        rows = [
            row for row in self.list_versions_store if row.program_id == program_id and row.version_status == status
        ]
        return sorted(rows, key=lambda row: (row.trade_date, row.created_at, row.list_version_id))[-1] if rows else None

    def list_version_for_date(
        self, program_id: str, trade_date: date, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None:
        rows = [
            row
            for row in self.list_versions_store
            if row.program_id == program_id and row.trade_date == trade_date and row.version_status == status
        ]
        return sorted(rows, key=lambda row: (row.created_at, row.list_version_id))[-1] if rows else None

    def create_list_version(
        self, list_version: AdvisoryRecommendationListVersion, items: list[AdvisoryRecommendationListItem]
    ) -> AdvisoryRecommendationListVersion:
        self.list_versions_store.append(list_version)
        self.list_items.extend(items)
        return list_version

    def list_versions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryRecommendationListVersion]:
        rows = [row for row in self.list_versions_store if row.program_id == program_id]
        return sorted(rows, key=lambda row: (row.trade_date, row.created_at), reverse=True)[offset : offset + limit]

    def get_list_version(self, list_version_id: str) -> AdvisoryRecommendationListVersion:
        for row in self.list_versions_store:
            if row.list_version_id == list_version_id:
                return row
        raise DataUnavailableError(
            "advisory recommendation list version does not exist", context={"list_version_id": list_version_id}
        )

    def list_version_items(self, list_version_id: str) -> list[AdvisoryRecommendationListItem]:
        return sorted(
            [row for row in self.list_items if row.list_version_id == list_version_id],
            key=lambda row: (row.action == ACTION_EXIT, row.rank or 999999, row.symbol),
        )

    def active_episodes(self, program_id: str) -> list[AdvisoryEpisode]:
        return _recommendation_tracking_episodes(self.all_latest_episodes(program_id))

    def all_latest_episodes(self, program_id: str) -> list[AdvisoryEpisode]:
        latest: dict[str, AdvisoryEpisode] = {}
        for row in self.episode_snapshots:
            if row.program_id != program_id:
                continue
            current = latest.get(row.episode_id)
            if current is None or row.updated_at >= current.updated_at:
                latest[row.episode_id] = row
        return sorted(latest.values(), key=lambda row: (row.signal_date, row.symbol, row.episode_id))

    def insert_episode_snapshot(self, episode: AdvisoryEpisode) -> AdvisoryEpisode:
        self.episode_snapshots.append(episode)
        return episode

    def insert_review_decision_once(self, decision: AdvisoryReviewDecision) -> AdvisoryReviewDecision:
        key = (decision.program_id, decision.symbol, decision.trade_date)
        existing = self.review_decisions.get(key)
        if existing is not None:
            return existing
        self.review_decisions[key] = decision
        return decision

    def list_review_decisions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryReviewDecision]:
        rows = [row for row in self.review_decisions.values() if row.program_id == program_id]
        return sorted(rows, key=lambda row: (row.trade_date, row.symbol), reverse=True)[offset : offset + limit]

    def count_review_decisions(self, program_id: str) -> int:
        return sum(1 for row in self.review_decisions.values() if row.program_id == program_id)

    def insert_metric_snapshot(self, program_id: str, metrics: dict[str, Any]) -> dict[str, Any]:
        snapshot = {
            "program_id": program_id,
            "snapshot_id": f"advm_{uuid4().hex}",
            "created_at": _utcnow(),
            **deepcopy(metrics),
        }
        self.metric_snapshots.append(snapshot)
        return snapshot

    def latest_metric_snapshot(self, program_id: str) -> dict[str, Any] | None:
        rows = [row for row in self.metric_snapshots if row["program_id"] == program_id]
        return sorted(rows, key=lambda row: row["created_at"])[-1] if rows else None

    def create_replay_run(self, payload: dict[str, Any]) -> dict[str, Any]:
        row = {"replay_run_id": f"adv_replay_{uuid4().hex}", "created_at": _utcnow(), **deepcopy(payload)}
        self.replay_runs.append(row)
        return row


class AdvisoryProgramPGRepository:
    def __init__(self, conn_factory: Any | None = None) -> None:
        self._conn_factory = conn_factory or get_conn

    def create_program(self, program: AdvisoryProgram) -> AdvisoryProgram:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_program (
                        program_id, program_name, status, target_count, package_mode,
                        package_ids, package_weights, fusion_method, package_set_hash,
                        fusion_policy_sha256, review_policy, review_policy_sha256,
                        entry_price_basis, exit_price_basis, review_schedule, version,
                        created_by, enabled_since, last_review_status,
                        latest_review_trade_date, program_payload_json, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    _program_sql_params(program),
                )
                self._replace_program_packages(cur, program)
        return program

    def create_program_with_binding(
        self, program: AdvisoryProgram, binding: AdvisoryStrategyBindingVersion
    ) -> AdvisoryProgram:
        if binding.program_id != program.program_id or binding.program_version != program.version:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "initial binding must belong to the created advisory program version",
            )
        _validate_successor_binding(binding=binding, existing_bindings=[], active_binding=None)
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                _insert_program_row(cur, program)
                self._replace_program_packages(cur, program)
                _insert_binding_row(cur, binding)
        return program

    def update_program(self, program: AdvisoryProgram) -> AdvisoryProgram:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_program
                    SET program_name = %s, status = %s, target_count = %s, package_mode = %s,
                        package_ids = %s, package_weights = %s, fusion_method = %s,
                        package_set_hash = %s, fusion_policy_sha256 = %s, review_policy = %s,
                        review_policy_sha256 = %s, entry_price_basis = %s, exit_price_basis = %s,
                        review_schedule = %s, version = %s, created_by = %s, enabled_since = %s,
                        last_review_status = %s, latest_review_trade_date = %s,
                        program_payload_json = %s, updated_at = %s
                    WHERE program_id = %s
                    """,
                    (
                        program.program_name,
                        program.status,
                        program.target_count,
                        program.package_mode,
                        psycopg2.extras.Json(program.package_ids),
                        psycopg2.extras.Json(program.package_weights),
                        program.fusion_method,
                        program.package_set_hash,
                        program.fusion_policy_sha256,
                        psycopg2.extras.Json(program.review_policy),
                        program.review_policy_sha256,
                        program.entry_price_basis,
                        program.exit_price_basis,
                        psycopg2.extras.Json(program.review_schedule),
                        program.version,
                        program.created_by,
                        program.enabled_since,
                        program.last_review_status,
                        program.latest_review_trade_date,
                        psycopg2.extras.Json(program_to_dict(program)),
                        program.updated_at,
                        program.program_id,
                    ),
                )
                if cur.rowcount == 0:
                    raise DataUnavailableError(
                        "advisory program does not exist", context={"program_id": program.program_id}
                    )
                self._replace_program_packages(cur, program)
        return program

    def replace_program_binding(
        self,
        program: AdvisoryProgram,
        binding: AdvisoryStrategyBindingVersion,
        *,
        expected_program_version: int,
        expected_binding_version_id: str,
    ) -> tuple[AdvisoryProgram, AdvisoryStrategyBindingVersion]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT version FROM app.advisory_program WHERE program_id = %s FOR UPDATE",
                    (program.program_id,),
                )
                program_row = cur.fetchone()
                if program_row is None:
                    raise DataUnavailableError(
                        "advisory program does not exist", context={"program_id": program.program_id}
                    )
                current_version = int(program_row["version"])
                if current_version != expected_program_version:
                    raise _binding_error(
                        REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                        "advisory program version changed before binding replacement",
                        expected_program_version=expected_program_version,
                        actual_program_version=current_version,
                    )
                cur.execute(
                    "SELECT * FROM app.advisory_strategy_binding_version WHERE program_id = %s FOR UPDATE",
                    (program.program_id,),
                )
                existing = [_binding_from_row(row) for row in cur.fetchall()]
                active_rows = [row for row in existing if row.activation_status == BINDING_STATUS_ACTIVE]
                if len(active_rows) > 1:
                    raise _binding_error(
                        REASON_BINDING_INTERVAL_OVERLAP,
                        "advisory program has multiple active binding versions",
                        program_id=program.program_id,
                        active_binding_version_ids=sorted(row.binding_version_id for row in active_rows),
                    )
                active = active_rows[0] if active_rows else None
                if active is None or active.binding_version_id != expected_binding_version_id:
                    raise _binding_error(
                        REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                        "advisory active binding changed before replacement",
                        expected_binding_version_id=expected_binding_version_id,
                        actual_binding_version_id=active.binding_version_id if active else None,
                    )
                if binding.program_id != program.program_id or binding.program_version != program.version:
                    raise _binding_error(
                        REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                        "successor binding must use the updated advisory program version",
                    )
                _validate_successor_binding(binding=binding, existing_bindings=existing, active_binding=active)
                latest_acquired_date = _latest_acquired_decision_date_with_cursor(cur, program.program_id)
                if latest_acquired_date is not None and binding.effective_from_trade_date <= latest_acquired_date:
                    raise _binding_error(
                        REASON_BINDING_EFFECTIVE_DATE_IN_PAST,
                        "successor binding cannot cover an already acquired decision date",
                        latest_acquired_decision_date=latest_acquired_date.isoformat(),
                        requested_effective_from_trade_date=binding.effective_from_trade_date.isoformat(),
                    )
                _update_program_row(cur, program)
                self._replace_program_packages(cur, program)
                retired_active = replace(
                    active,
                    activation_status=BINDING_STATUS_RETIRED,
                    effective_to_trade_date=(
                        binding.effective_from_trade_date
                        if active.effective_from_trade_date is not None
                        else active.effective_to_trade_date
                    ),
                )
                cur.execute(
                    """
                    UPDATE app.advisory_strategy_binding_version
                    SET activation_status = %s,
                        effective_to_trade_date = %s,
                        binding_payload_json = %s
                    WHERE binding_version_id = %s
                    """,
                    (
                        BINDING_STATUS_RETIRED,
                        retired_active.effective_to_trade_date,
                        psycopg2.extras.Json(_binding_payload(retired_active)),
                        active.binding_version_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise _binding_error(
                        REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                        "active advisory binding disappeared during replacement",
                        binding_version_id=active.binding_version_id,
                    )
                _insert_binding_row(cur, binding)
        return program, binding

    def get_program(self, program_id: str) -> AdvisoryProgram:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM app.advisory_program WHERE program_id = %s", (program_id,))
                row = cur.fetchone()
        if row is None:
            raise DataUnavailableError("advisory program does not exist", context={"program_id": program_id})
        return _program_from_row(row)

    def list_programs(self, *, include_archived: bool = False) -> list[AdvisoryProgram]:
        where = "" if include_archived else "WHERE status <> 'ARCHIVED'"
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(f"SELECT * FROM app.advisory_program {where} ORDER BY created_at ASC, program_id ASC")
                rows = cur.fetchall()
        return [_program_from_row(row) for row in rows]

    def create_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion:
        if binding.activation_status == BINDING_STATUS_ACTIVE:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "direct ACTIVE binding writes are retired; use replace_program_binding",
                program_id=binding.program_id,
            )
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_strategy_binding_version (
                        binding_version_id, program_id, program_version, package_mode, package_ids,
                        package_weights, fusion_method, package_set_hash, fusion_policy_sha256,
                        runtime_config_json, effective_from_trade_date, effective_to_trade_date,
                        activation_status, activation_reason, source_replay_run_id, created_by,
                        created_at, activated_at, binding_payload_json
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    _binding_sql_params(binding),
                )
        return binding

    def activate_binding_version(self, binding: AdvisoryStrategyBindingVersion) -> AdvisoryStrategyBindingVersion:
        raise _binding_error(
            REASON_BINDING_EXPECTED_VERSION_CONFLICT,
            "direct binding activation is retired; use replace_program_binding",
            program_id=binding.program_id,
        )

    def get_active_binding_version(self, program_id: str) -> AdvisoryStrategyBindingVersion | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_strategy_binding_version
                    WHERE program_id = %s AND activation_status = %s
                    ORDER BY activated_at DESC NULLS LAST, created_at DESC
                    LIMIT 2
                    """,
                    (program_id, BINDING_STATUS_ACTIVE),
                )
                rows = cur.fetchall()
        if len(rows) > 1:
            raise _binding_error(
                REASON_BINDING_INTERVAL_OVERLAP,
                "advisory program has multiple active binding versions",
                program_id=program_id,
                active_binding_version_ids=sorted(str(row["binding_version_id"]) for row in rows),
            )
        return _binding_from_row(rows[0]) if rows else None

    def list_binding_versions(self, program_id: str) -> list[AdvisoryStrategyBindingVersion]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_strategy_binding_version
                    WHERE program_id = %s
                    ORDER BY created_at DESC, binding_version_id DESC
                    """,
                    (program_id,),
                )
                rows = cur.fetchall()
        return [_binding_from_row(row) for row in rows]

    def create_review_run(self, review_run: AdvisoryReviewRun) -> AdvisoryReviewRun:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                if review_run.run_type == REVIEW_RUN_TYPE_RUN:
                    cur.execute(
                        "SELECT program_id FROM app.advisory_program WHERE program_id = %s FOR UPDATE",
                        (review_run.program_id,),
                    )
                    if cur.fetchone() is None:
                        raise DataUnavailableError(
                            "advisory program does not exist",
                            context={"program_id": review_run.program_id},
                        )
                    cur.execute(
                        "SELECT * FROM app.advisory_strategy_binding_version WHERE program_id = %s FOR UPDATE",
                        (review_run.program_id,),
                    )
                    bindings = [_binding_from_row(row) for row in cur.fetchall()]
                    matching = [
                        row
                        for row in bindings
                        if row.activation_status != BINDING_STATUS_DRAFT
                        and row.effective_from_trade_date is not None
                        and row.effective_from_trade_date <= review_run.trade_date
                        and (row.effective_to_trade_date is None or review_run.trade_date < row.effective_to_trade_date)
                    ]
                    if len(matching) != 1 or matching[0].binding_version_id != review_run.binding_version_id:
                        raise _binding_error(
                            REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                            "formal advisory run binding is not the unique binding for its decision date",
                            program_id=review_run.program_id,
                            trade_date=review_run.trade_date.isoformat(),
                            expected_binding_version_id=(
                                matching[0].binding_version_id if len(matching) == 1 else None
                            ),
                            actual_binding_version_id=review_run.binding_version_id,
                        )
                cur.execute(
                    """
                    INSERT INTO app.advisory_review_run (
                        review_run_id, program_id, binding_version_id, trade_date, run_type,
                        status, data_source, selection_run_id, selection_run_ids,
                        runtime_config_json, started_at, finished_at, error_json, created_by,
                        run_payload_json
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    _review_run_sql_params(review_run),
                )
        return review_run

    def latest_acquired_decision_date(self, program_id: str) -> date | None:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                return _latest_acquired_decision_date_with_cursor(cur, program_id)

    def latest_list_version(
        self, program_id: str, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_recommendation_list_version
                    WHERE program_id = %s AND version_status = %s
                    ORDER BY trade_date DESC, created_at DESC
                    LIMIT 1
                    """,
                    (program_id, status),
                )
                row = cur.fetchone()
        return _list_version_from_row(row) if row else None

    def list_version_for_date(
        self, program_id: str, trade_date: date, *, status: str = LIST_VERSION_STATUS_PUBLISHED
    ) -> AdvisoryRecommendationListVersion | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_recommendation_list_version
                    WHERE program_id = %s AND trade_date = %s AND version_status = %s
                    ORDER BY created_at DESC, list_version_id DESC
                    LIMIT 1
                    """,
                    (program_id, trade_date, status),
                )
                row = cur.fetchone()
        return _list_version_from_row(row) if row else None

    def create_list_version(
        self, list_version: AdvisoryRecommendationListVersion, items: list[AdvisoryRecommendationListItem]
    ) -> AdvisoryRecommendationListVersion:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_recommendation_list_version (
                        list_version_id, program_id, binding_version_id, review_run_id, trade_date,
                        previous_list_version_id, version_status, target_count, active_count,
                        entered_count, held_count, exited_count, waiting_count, changed_count,
                        turnover_rate, overlap_rate, summary_json, created_at, list_payload_json
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    _list_version_sql_params(list_version),
                )
                for item in items:
                    cur.execute(
                        """
                        INSERT INTO app.advisory_recommendation_list_item (
                            list_item_id, list_version_id, program_id, binding_version_id, episode_id,
                            symbol, item_state, action, previous_action, rank, score, previous_rank,
                            previous_score, entry_price, exit_price, price_basis, effective_trade_date,
                            reason_code, operation_advice_json, component_scores_json, evidence_json,
                            created_at, item_payload_json
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                        )
                        """,
                        _list_item_sql_params(item),
                    )
        return list_version

    def list_versions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryRecommendationListVersion]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_recommendation_list_version
                    WHERE program_id = %s
                    ORDER BY trade_date DESC, created_at DESC
                    LIMIT %s OFFSET %s
                    """,
                    (program_id, limit, offset),
                )
                rows = cur.fetchall()
        return [_list_version_from_row(row) for row in rows]

    def get_list_version(self, list_version_id: str) -> AdvisoryRecommendationListVersion:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM app.advisory_recommendation_list_version WHERE list_version_id = %s",
                    (list_version_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise DataUnavailableError(
                "advisory recommendation list version does not exist", context={"list_version_id": list_version_id}
            )
        return _list_version_from_row(row)

    def list_version_items(self, list_version_id: str) -> list[AdvisoryRecommendationListItem]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_recommendation_list_item
                    WHERE list_version_id = %s
                    ORDER BY (action = 'EXIT') ASC, rank ASC NULLS LAST, symbol ASC
                    """,
                    (list_version_id,),
                )
                rows = cur.fetchall()
        return [_list_item_from_row(row) for row in rows]

    def active_episodes(self, program_id: str) -> list[AdvisoryEpisode]:
        return _recommendation_tracking_episodes(self.all_latest_episodes(program_id))

    def all_latest_episodes(self, program_id: str) -> list[AdvisoryEpisode]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT DISTINCT ON (episode_id) *
                    FROM app.advisory_episode_return
                    WHERE program_id = %s
                    ORDER BY episode_id, updated_at DESC, created_at DESC
                    """,
                    (program_id,),
                )
                rows = cur.fetchall()
        return [_episode_from_row(row) for row in rows]

    def insert_episode_snapshot(self, episode: AdvisoryEpisode) -> AdvisoryEpisode:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_episode_return (
                        episode_id, program_id, program_version, symbol, episode_status,
                        signal_date, effective_entry_date, entry_price, entry_price_basis,
                        entry_rank, entry_score, current_rank, current_score, exit_signal_date,
                        effective_exit_date, exit_price, exit_price_basis, exit_reason,
                        holding_trading_days, return_bps, is_win, win_rate_inclusion_status,
                        max_runup_bps, max_drawdown_bps, still_active_mark_price,
                        price_quality_status, weak_rank_confirm_days, source_run_id,
                        evidence_json, episode_payload_json, created_at, updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    _episode_sql_params(episode),
                )
        return episode

    def insert_review_decision_once(self, decision: AdvisoryReviewDecision) -> AdvisoryReviewDecision:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_daily_review (
                        program_id, program_version, episode_id, binding_version_id, review_run_id,
                        list_version_id, watchlist_item_id, code, trade_date, evidence_id, score,
                        rank, current_price, entry_band_json, stop_price, take_price, action,
                        reason_code, policy_sha256, guidance_status, price_basis,
                        feature_availability_ts, t1_note, layer, review_status,
                        fusion_evidence_json, decision_input_json
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, NULL, %s, %s, NULL, %s, %s, %s, NULL, NULL,
                        NULL, %s, %s, %s, %s, %s, %s, NULL, 'advisory_program', %s, %s, %s
                    )
                    ON CONFLICT (program_id, code, trade_date) WHERE program_id IS NOT NULL DO NOTHING
                    """,
                    (
                        decision.program_id,
                        decision.program_version,
                        decision.episode_id,
                        decision.binding_version_id,
                        decision.review_run_id,
                        decision.list_version_id,
                        decision.symbol,
                        decision.trade_date,
                        decision.score,
                        decision.rank,
                        decision.exit_price if decision.action == ACTION_EXIT else decision.entry_price,
                        decision.action,
                        decision.reason_code,
                        decision.evidence_json.get("review_policy_sha256") or "unknown",
                        decision.evidence_json.get("guidance_status") or "rule_default",
                        decision.evidence_json.get("price_basis") or PRICE_BASIS_NEXT_OPEN,
                        decision.created_at,
                        decision.review_status,
                        psycopg2.extras.Json(decision.evidence_json),
                        psycopg2.extras.Json(decision_to_dict(decision)),
                    ),
                )
        return decision

    def list_review_decisions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[AdvisoryReviewDecision]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_daily_review
                    WHERE program_id = %s
                    ORDER BY trade_date DESC, code ASC
                    LIMIT %s
                    OFFSET %s
                    """,
                    (program_id, limit, offset),
                )
                rows = cur.fetchall()
        return [_decision_from_row(row) for row in rows]

    def count_review_decisions(self, program_id: str) -> int:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM app.advisory_daily_review WHERE program_id = %s",
                    (program_id,),
                )
                row = cur.fetchone()
        return int(row[0]) if row else 0

    def insert_metric_snapshot(self, program_id: str, metrics: dict[str, Any]) -> dict[str, Any]:
        payload = deepcopy(metrics)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_program_metric_snapshot (
                        program_id, snapshot_date, enabled_since, entered_episode_count,
                        active_count, take_profit_count, stop_loss_count, win_rate,
                        avg_return_bps, median_return_bps, max_drawdown_bps,
                        avg_holding_days, last_review_status, metrics_json
                    ) VALUES (%s, CURRENT_DATE, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        program_id,
                        payload.get("enabled_since"),
                        payload.get("entered_episode_count"),
                        payload.get("active_count"),
                        payload.get("take_profit_count"),
                        payload.get("stop_loss_count"),
                        payload.get("win_rate"),
                        payload.get("avg_return_bps"),
                        payload.get("median_return_bps"),
                        payload.get("max_drawdown_bps"),
                        payload.get("avg_holding_days"),
                        payload.get("last_review_status"),
                        psycopg2.extras.Json(payload),
                    ),
                )
                row = cur.fetchone()
        return dict(row or payload)

    def latest_metric_snapshot(self, program_id: str) -> dict[str, Any] | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_program_metric_snapshot
                    WHERE program_id = %s
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (program_id,),
                )
                row = cur.fetchone()
        return dict(row) if row else None

    def create_replay_run(self, payload: dict[str, Any]) -> dict[str, Any]:
        replay_run_id = f"adv_replay_{uuid4().hex}"
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_replay_run (
                        replay_run_id, program_id, program_version, start_date, end_date,
                        entry_price_basis, exit_price_basis, status, replay_config_json, summary_json
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        replay_run_id,
                        payload.get("program_id"),
                        payload.get("program_version"),
                        payload.get("start_date"),
                        payload.get("end_date"),
                        payload.get("entry_price_basis"),
                        payload.get("exit_price_basis"),
                        payload.get("status"),
                        psycopg2.extras.Json(payload.get("replay_config_json") or {}),
                        psycopg2.extras.Json(payload.get("summary_json") or {}),
                    ),
                )
                row = cur.fetchone()
        return dict(row or {"replay_run_id": replay_run_id, **payload})

    @staticmethod
    def _replace_program_packages(cur: Any, program: AdvisoryProgram) -> None:
        cur.execute(
            "DELETE FROM app.advisory_program_package WHERE program_id = %s AND program_version = %s",
            (program.program_id, program.version),
        )
        for index, package_id in enumerate(program.package_ids, start=1):
            cur.execute(
                """
                INSERT INTO app.advisory_program_package (
                    program_id, program_version, package_id, weight, package_role, package_order
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    program.program_id,
                    program.version,
                    package_id,
                    program.package_weights[package_id],
                    "primary" if program.package_mode == PACKAGE_MODE_SINGLE else "fusion_member",
                    index,
                ),
            )


class AdvisoryProgramService:
    def __init__(
        self,
        *,
        repository: AdvisoryProgramRepository | None = None,
        selection_service: SelectionCenterService | Any | None = None,
        calendar_provider: AdvisoryTradingCalendarProvider | Any | None = None,
        symbol_name_resolver: PaperV2SymbolNameResolver | Any | None = None,
        universe_resolver: AdvisoryUniverseResolver | Any | None = None,
        now_provider: Callable[[], datetime] | None = None,
    ) -> None:
        self.repository = repository or AdvisoryProgramPGRepository()
        self.selection_service = selection_service or SelectionCenterService()
        self.calendar_provider = calendar_provider or TradingCalendarStatusService()
        self.symbol_name_resolver = symbol_name_resolver or PaperV2SymbolNameResolver()
        self.universe_resolver = universe_resolver or CoreIndexAdvisoryUniverseResolver()
        self._now_provider = now_provider or _utcnow

    def create_program(
        self,
        *,
        program_name: str,
        package_mode: str,
        package_ids: list[str],
        target_count: int = 20,
        package_weights: Mapping[str, Any] | None = None,
        review_policy: Mapping[str, Any] | None = None,
        entry_price_basis: str = PRICE_BASIS_NEXT_OPEN,
        exit_price_basis: str = PRICE_BASIS_NEXT_OPEN,
        review_schedule: Mapping[str, Any] | None = None,
        universe_selection: Mapping[str, Any] | None = None,
        selection_controls: Mapping[str, Any] | None = None,
        created_by: str | None = None,
        status: str = PROGRAM_STATUS_DRAFT,
    ) -> AdvisoryProgram:
        config = self._validated_config(
            program_name=program_name,
            package_mode=package_mode,
            package_ids=package_ids,
            target_count=target_count,
            package_weights=package_weights,
            review_policy=review_policy,
            entry_price_basis=entry_price_basis,
            exit_price_basis=exit_price_basis,
            review_schedule=review_schedule,
        )
        clean_status = self._normalize_status(status)
        if clean_status == PROGRAM_STATUS_REVIEWING:
            raise RuntimeConfigInvalidError("new advisory program cannot start in REVIEWING status")
        now = self._now_provider()
        program = AdvisoryProgram(
            program_id=f"advp_{uuid4().hex}",
            recommendation_policy_version="advisory_recommendation_signal_v1",
            status=clean_status,
            created_by=created_by,
            enabled_since=now if clean_status == PROGRAM_STATUS_ENABLED else None,
            created_at=now,
            updated_at=now,
            **config,
        )
        runtime_config = {"universe_selection": self._normalize_universe_selection(universe_selection)}
        if selection_controls is not None:
            self._require_editable_selection_controls(program.package_ids[0])
            runtime_config = _freeze_selection_controls(
                runtime_config, SelectionControlsInput.model_validate(selection_controls), program.package_ids[0],
            )
        initial_binding = _binding_from_program(
            program,
            activation_reason="initial advisory program binding",
            created_by=created_by,
            effective_from_trade_date=self._next_eligible_binding_trade_date(
                program_id=program.program_id, active_binding=None
            ),
            runtime_config_json=runtime_config,
        )
        return self.repository.create_program_with_binding(program, initial_binding)

    def update_program(self, program_id: str, updates: Mapping[str, Any]) -> AdvisoryProgram:
        program = self.repository.get_program(program_id)
        if program.status == PROGRAM_STATUS_ARCHIVED:
            raise InvalidStateTransitionError(
                "archived advisory program cannot be updated", context={"program_id": program_id}
            )
        active = self._ensure_active_binding(program)
        program_config_fields = {
            "program_name",
            "package_mode",
            "package_ids",
            "target_count",
            "package_weights",
            "review_policy",
            "entry_price_basis",
            "exit_price_basis",
            "review_schedule",
        }
        binding_config_fields = {"universe_selection"}
        concurrency_fields = {"expected_program_version", "expected_binding_version_id", "effective_from_trade_date"}
        unknown = set(updates) - program_config_fields - binding_config_fields - {"status"} - concurrency_fields
        if unknown:
            raise RuntimeConfigInvalidError(
                "unsupported advisory program update fields", context={"fields": sorted(unknown)}
            )
        changed_program_config = any(field_name in updates for field_name in program_config_fields)
        changed_config = changed_program_config or "universe_selection" in updates
        binding_semantics_changed = any(
            field_name in updates
            for field_name in {"package_mode", "package_ids", "package_weights", "universe_selection"}
        )
        if changed_program_config:
            requested_package_ids = list(updates.get("package_ids", program.package_ids))
            package_weights = updates.get("package_weights")
            if package_weights is None and requested_package_ids != program.package_ids:
                package_weights = None
            elif package_weights is None:
                package_weights = program.package_weights
            config = self._validated_config(
                program_name=str(updates.get("program_name", program.program_name)),
                package_mode=str(updates.get("package_mode", program.package_mode)),
                package_ids=requested_package_ids,
                target_count=int(updates.get("target_count", program.target_count)),
                package_weights=package_weights,
                review_policy=updates.get("review_policy", program.review_policy),
                entry_price_basis=str(updates.get("entry_price_basis", program.entry_price_basis)),
                exit_price_basis=str(updates.get("exit_price_basis", program.exit_price_basis)),
                review_schedule=updates.get("review_schedule", program.review_schedule),
            )
            program = replace(program, updated_at=self._now_provider(), **config)
        if changed_config:
            program = replace(program, version=program.version + 1, updated_at=self._now_provider())
        if "status" in updates:
            if self._normalize_status(str(updates["status"])) == PROGRAM_STATUS_ENABLED:
                self._require_native_package_config(
                    package_mode=program.package_mode,
                    package_ids=program.package_ids,
                    operation="update_program.enable",
                )
            program = self._with_status(program, str(updates["status"]))
        updated = (
            program if changed_config or "status" in updates else replace(program, updated_at=self._now_provider())
        )
        if not binding_semantics_changed:
            return self.repository.update_program(updated)

        expected_program_version, expected_binding_version_id = self._expected_binding_versions(updates)
        effective_from_trade_date = self._resolve_successor_effective_date(
            program_id=program_id,
            active_binding=active,
            requested_date=updates.get("effective_from_trade_date"),
        )
        successor = _binding_from_program(
            updated,
            activation_reason="advisory program binding semantics update",
            created_by=updated.created_by,
            effective_from_trade_date=effective_from_trade_date,
            runtime_config_json=_successor_runtime_config(active, updates),
        )
        updated, _binding = self.repository.replace_program_binding(
            updated,
            successor,
            expected_program_version=expected_program_version,
            expected_binding_version_id=expected_binding_version_id,
        )
        return updated

    def change_status(self, program_id: str, status: str) -> AdvisoryProgram:
        program = self.repository.get_program(program_id)
        if self._normalize_status(status) == PROGRAM_STATUS_ENABLED:
            self._require_native_package_config(
                package_mode=program.package_mode,
                package_ids=program.package_ids,
                operation="change_status.enable",
            )
        return self.repository.update_program(self._with_status(program, status))

    def clone_program(
        self, program_id: str, *, program_name: str | None = None, created_by: str | None = None
    ) -> AdvisoryProgram:
        source = self.repository.get_program(program_id)
        source_binding = self.repository.get_active_binding_version(program_id)
        if source_binding is None:
            raise DataUnavailableError(
                "advisory program has no active binding to clone",
                context={"reason_code": REASON_BINDING_EFFECTIVE_DATE_REQUIRED, "program_id": program_id},
            )
        self._require_native_package_config(
            package_mode=source.package_mode,
            package_ids=source.package_ids,
            operation="clone_program",
        )
        clone = replace(
            source,
            program_id=f"advp_{uuid4().hex}",
            program_name=program_name or f"{source.program_name} Copy",
            status=PROGRAM_STATUS_DRAFT,
            version=1,
            created_by=created_by or source.created_by,
            enabled_since=None,
            last_review_status=None,
            latest_review_trade_date=None,
            created_at=self._now_provider(),
            updated_at=self._now_provider(),
        )
        initial_binding = _binding_from_program(
            clone,
            activation_reason="cloned advisory program binding",
            created_by=clone.created_by,
            effective_from_trade_date=self._next_eligible_binding_trade_date(
                program_id=clone.program_id, active_binding=None
            ),
            runtime_config_json=deepcopy(source_binding.runtime_config_json),
        )
        return self.repository.create_program_with_binding(clone, initial_binding)

    def list_programs(self, *, include_archived: bool = False) -> list[AdvisoryProgram]:
        return self.repository.list_programs(include_archived=include_archived)

    def get_program(self, program_id: str) -> AdvisoryProgram:
        return self.repository.get_program(program_id)

    def binding_versions(self, program_id: str) -> list[dict[str, Any]]:
        self.repository.get_program(program_id)
        return [binding_to_dict(row) for row in self.repository.list_binding_versions(program_id)]

    def active_binding(self, program_id: str) -> dict[str, Any]:
        program = self.repository.get_program(program_id)
        return binding_to_dict(self._ensure_active_binding(program))

    def _selection_controls_role_locked(self, package_id: str) -> bool:
        from backend.services.strategy_package.account_decision_contract import uses_account_decision

        manifest = self.selection_service.package_repository.get(package_id).current_manifest()
        return uses_account_decision(manifest)

    def _require_editable_selection_controls(self, package_id: str) -> None:
        if self._selection_controls_role_locked(package_id):
            raise RuntimeConfigInvalidError(
                "selection controls are locked by the account role contract",
                context={"reason_code": "SELECTION_ACCOUNT_ROLE_CONTRACT", "package_id": package_id},
            )

    def selection_controls(self, package_id: str, program_id: str | None) -> dict[str, Any]:
        locked = self._selection_controls_role_locked(package_id)
        binding = self.repository.get_active_binding_version(program_id) if program_id else None
        if program_id and binding is None:
            raise RuntimeConfigInvalidError("Advisory selection controls require an existing binding")
        raw = binding.runtime_config_json if binding else {}
        current = (
            self._review_runtime_config(_program_with_binding(self.repository.get_program(program_id), binding), raw)
            if binding else raw
        )
        current_package_id = binding.package_ids[0] if binding else package_id
        result = selection_controls_view(
            _advisory_package_controls(current, current_package_id),
            role_locked=locked, historical_adapter_missing=False,
        )
        if binding and not locked:
            successor = _advisory_package_controls(raw, package_id)
            successor_hmm = successor.hmm
            if not successor_hmm.enabled and package_id != current_package_id:
                successor_hmm = _advisory_package_controls(raw, current_package_id).hmm
            result["successor_industry_blacklist"] = successor.industry_blacklist
            result["successor_manual_buy_blacklist"] = [row.model_dump(mode="json") for row in successor.manual_buy_blacklist or []]
            result["successor_st_force_exit"] = bool(successor.st_force_exit)
            result["hmm"]["successor_enabled"] = successor_hmm.enabled
            if successor_hmm.enabled:
                result["hmm"]["successor_snapshot_id"] = successor_hmm.model_snapshot_id
                result["hmm"]["successor_preset"] = successor_hmm.signal_preset
        result["binding_version_id"] = binding.binding_version_id if binding else None
        return result

    def binding_defaults(self, program_id: str) -> dict[str, Any]:
        program = self.repository.get_program(program_id)
        active = self._ensure_active_binding(program)
        return {
            "program_id": program.program_id,
            "expected_program_version": program.version,
            "expected_binding_version_id": active.binding_version_id,
            "effective_from_trade_date": self._next_eligible_binding_trade_date(
                program_id=program.program_id,
                active_binding=active,
            ).isoformat(),
            "binding_interval_semantics": BINDING_INTERVAL_SEMANTICS,
        }

    def apply_binding(
        self,
        program_id: str,
        *,
        binding: Mapping[str, Any],
        activation_reason: str,
        source_replay_run_id: str | None = None,
        effective_from_trade_date: date | None = None,
        created_by: str | None = None,
        expected_program_version: int | None = None,
        expected_binding_version_id: str | None = None,
    ) -> dict[str, Any]:
        if not str(activation_reason or "").strip():
            raise RuntimeConfigInvalidError("advisory binding activation_reason is required")
        program = self.repository.get_program(program_id)
        requested_package_ids = list(binding.get("package_ids", program.package_ids))
        package_weights = binding.get("package_weights")
        if package_weights is None and requested_package_ids != program.package_ids:
            package_weights = None
        elif package_weights is None:
            package_weights = program.package_weights
        config = self._validated_config(
            program_name=program.program_name,
            package_mode=str(binding.get("package_mode", program.package_mode)),
            package_ids=requested_package_ids,
            target_count=int(binding.get("target_count", program.target_count)),
            package_weights=package_weights,
            review_policy=program.review_policy,
            entry_price_basis=program.entry_price_basis,
            exit_price_basis=program.exit_price_basis,
            review_schedule=program.review_schedule,
        )
        expected_program_version, expected_binding_version_id = self._expected_binding_versions(
            {
                "expected_program_version": expected_program_version,
                "expected_binding_version_id": expected_binding_version_id,
            }
        )
        active = self._ensure_active_binding(program)
        successor_date = self._resolve_successor_effective_date(
            program_id=program.program_id,
            active_binding=active,
            requested_date=effective_from_trade_date,
        )
        updated = replace(program, version=program.version + 1, updated_at=self._now_provider(), **config)
        runtime_config = _successor_runtime_config(active, binding)
        if binding.get("selection_controls") is not None:
            if binding.get("runtime_config_json") is not None:
                raise RuntimeConfigInvalidError("selection_controls and runtime_config_json cannot be submitted together")
            self._require_editable_selection_controls(updated.package_ids[0])
            runtime_config = _freeze_selection_controls(
                runtime_config, SelectionControlsInput.model_validate(binding["selection_controls"]),
                updated.package_ids[0], previous_package_id=active.package_ids[0],
            )
        else:
            legacy_aliases = {"industry_blacklist", "sector_blacklist", "enable_sector_hmm"}
            profile = parse_selection_controls_profile(runtime_config)
            if legacy_aliases.intersection(runtime_config):
                _require_advisory_hmm_off(profile.hmm.enabled)
                runtime_config["runtime_profile"] = {
                    **(runtime_config.get("runtime_profile") or {}),
                    "industry_blacklist": profile.industry_blacklist,
                    "hmm": profile.hmm.model_dump(mode="json", exclude_unset=True),
                }
            if binding.get("runtime_config_json") is not None:
                _require_advisory_hmm_off(
                    profile.hmm.enabled and bool(profile.hmm.model_snapshot_id or profile.hmm.model_config_id)
                )
            # Advisory's legacy review injects an OFF profile for a bare top-level HMM flag.
            effective_profile = dict(runtime_config.get("runtime_profile") or {})
            _advisory_review_selection_defaults(effective_profile)
            current = {**runtime_config, "runtime_profile": effective_profile}
            profile = parse_selection_controls_profile(current)
            package_profiles = {package_id: _advisory_package_controls(current, package_id)
                                for package_id in updated.package_ids}
            _require_advisory_hmm_off(profile.hmm.enabled or any(value.hmm.enabled for value in package_profiles.values()))
            if binding.get("runtime_config_json") is not None:
                position_configs = {(tuple(value.manual_buy_blacklist or ()), bool(value.st_force_exit))
                                    for value in package_profiles.values()}
                if len(position_configs) > 1 and any(value.manual_buy_blacklist or value.st_force_exit for value in package_profiles.values()):
                    raise RuntimeConfigInvalidError("Advisory packages must share one frozen position-control policy",
                                                   context={"reason_code": "ADVISORY_POSITION_CONTROL_CONFLICT"})
                for package_id, value in package_profiles.items():
                    if value.manual_buy_blacklist or value.st_force_exit:
                        self._require_editable_selection_controls(package_id)
                        SelectionControlsInput(
                            industry_blacklist=value.industry_blacklist, st_block_buy=False,
                            manual_buy_blacklist=value.manual_buy_blacklist,
                        ).require_known_manual_symbols()
        successor = _binding_from_program(
            updated,
            activation_reason=str(activation_reason).strip(),
            source_replay_run_id=source_replay_run_id,
            created_by=created_by,
            effective_from_trade_date=successor_date,
            runtime_config_json=runtime_config,
        )
        updated, active_binding = self.repository.replace_program_binding(
            updated,
            successor,
            expected_program_version=expected_program_version,
            expected_binding_version_id=expected_binding_version_id,
        )
        return {"program": program_to_dict(updated), "binding": binding_to_dict(active_binding)}

    def repair_legacy_binding(
        self,
        program_id: str,
        *,
        binding: Mapping[str, Any],
        repair_reason: str,
        expected_program_version: int,
        expected_binding_version_id: str,
        effective_from_trade_date: date | None = None,
        created_by: str | None = None,
    ) -> dict[str, Any]:
        if not str(repair_reason or "").strip():
            raise RuntimeConfigInvalidError("legacy advisory binding repair_reason is required")
        program = self.repository.get_program(program_id)
        active = self.repository.get_active_binding_version(program_id)
        if active is None or active.binding_version_id != expected_binding_version_id:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "advisory active binding changed before legacy repair",
                expected_binding_version_id=expected_binding_version_id,
                actual_binding_version_id=active.binding_version_id if active else None,
            )
        if active.effective_from_trade_date is not None:
            raise _binding_error(
                REASON_LEGACY_NULL_BINDING_RESEARCH_ONLY,
                "legacy repair only accepts an active null-date binding",
                binding_version_id=active.binding_version_id,
            )
        if program.version != expected_program_version:
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "advisory program version changed before legacy repair",
                expected_program_version=expected_program_version,
                actual_program_version=program.version,
            )
        requested_package_ids = list(binding.get("package_ids", program.package_ids))
        package_weights = binding.get("package_weights")
        if package_weights is None and requested_package_ids != program.package_ids:
            package_weights = None
        elif package_weights is None:
            package_weights = program.package_weights
        config = self._validated_config(
            program_name=program.program_name,
            package_mode=str(binding.get("package_mode", program.package_mode)),
            package_ids=requested_package_ids,
            target_count=int(binding.get("target_count", program.target_count)),
            package_weights=package_weights,
            review_policy=program.review_policy,
            entry_price_basis=program.entry_price_basis,
            exit_price_basis=program.exit_price_basis,
            review_schedule=program.review_schedule,
        )
        successor_date = self._resolve_successor_effective_date(
            program_id=program.program_id,
            active_binding=None,
            requested_date=effective_from_trade_date,
        )
        updated = replace(program, version=program.version + 1, updated_at=self._now_provider(), **config)
        successor = _binding_from_program(
            updated,
            activation_reason=str(repair_reason).strip(),
            created_by=created_by,
            effective_from_trade_date=successor_date,
            runtime_config_json=_successor_runtime_config(active, binding),
        )
        updated, repaired_binding = self.repository.replace_program_binding(
            updated,
            successor,
            expected_program_version=expected_program_version,
            expected_binding_version_id=expected_binding_version_id,
        )
        return {"program": program_to_dict(updated), "binding": binding_to_dict(repaired_binding)}

    def leaderboard(self, *, sort_by: str = "win_rate", include_archived: bool = False) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for program in self.repository.list_programs(include_archived=include_archived):
            if program.status not in ACTIVE_PROGRAM_STATUSES and not include_archived:
                continue
            rows.append(
                {
                    **program_to_dict(program),
                    **self._program_metrics(program),
                    **self._latest_recommendation_payload(program),
                }
            )
        return sorted(rows, key=self._leaderboard_key(sort_by))

    def active_pool(self, program_id: str) -> list[dict[str, Any]]:
        program = self.repository.get_program(program_id)
        active = [row for row in self._episodes_for_metrics(program) if row.status == EPISODE_STATUS_ACTIVE]
        return self._enrich_display_names([episode_to_dict(row) for row in active])

    def review_history(self, program_id: str, *, limit: int = 100, offset: int = 0) -> list[dict[str, Any]]:
        self.repository.get_program(program_id)
        return self._enrich_display_names(
            [
                decision_to_dict(row)
                for row in self.repository.list_review_decisions(program_id, limit=limit, offset=offset)
            ]
        )

    def review_history_page(self, program_id: str, *, limit: int = 100, offset: int = 0) -> dict[str, Any]:
        self.repository.get_program(program_id)
        reviews = self._enrich_display_names(
            [
                decision_to_dict(row)
                for row in self.repository.list_review_decisions(program_id, limit=limit, offset=offset)
            ]
        )
        return {
            "reviews": reviews,
            "total_count": self.repository.count_review_decisions(program_id),
            "limit": limit,
            "offset": offset,
        }

    def recommendation_list_versions(
        self, program_id: str, *, limit: int = 100, offset: int = 0
    ) -> list[dict[str, Any]]:
        self.repository.get_program(program_id)
        return [
            list_version_to_dict(row) for row in self.repository.list_versions(program_id, limit=limit, offset=offset)
        ]

    def _latest_recommendation_payload(self, program: AdvisoryProgram) -> dict[str, Any]:
        versions = [
            row
            for row in self.repository.list_versions(program.program_id, limit=20, offset=0)
            if row.version_status == LIST_VERSION_STATUS_PUBLISHED
        ]
        latest = versions[0] if versions else None
        published_targets = [
            str(_list_version_advisory_date_context(row)["target_trade_date"] or row.trade_date.isoformat())
            for row in versions
        ]
        payload: dict[str, Any] = {
            "latest_recommendation_list_version_id": None,
            "latest_recommendation_trade_date": None,
            "latest_recommendation_target_trade_date": None,
            "latest_recommendation_selection_as_of_trade_date": None,
            "latest_recommendation_generated_at": None,
            "latest_recommendation_version_status": None,
            "published_recommendation_target_trade_dates": published_targets,
        }
        if latest is None:
            return payload
        context = _list_version_advisory_date_context(latest)
        payload.update(
            {
                "latest_recommendation_list_version_id": latest.list_version_id,
                "latest_recommendation_trade_date": latest.trade_date.isoformat(),
                "latest_recommendation_target_trade_date": context["target_trade_date"]
                or latest.trade_date.isoformat(),
                "latest_recommendation_selection_as_of_trade_date": context["selection_as_of_trade_date"],
                "latest_recommendation_generated_at": latest.created_at,
                "latest_recommendation_version_status": latest.version_status,
            }
        )
        return _json_ready(payload)

    def recommendation_list_version_detail(self, list_version_id: str) -> dict[str, Any]:
        list_version = self.repository.get_list_version(list_version_id)
        items = self.repository.list_version_items(list_version_id)
        return {
            "list_version": list_version_to_dict(list_version),
            "items": self._enrich_display_names([list_item_to_dict(row) for row in items]),
        }

    def return_history(self, program_id: str) -> list[dict[str, Any]]:
        return self.return_snapshot(program_id)["returns"]

    def return_snapshot(self, program_id: str, *, buy_cost_bps: float | None = None,
                        sell_cost_bps: float | None = None) -> dict[str, Any]:
        """Bind rows and metrics to one episode read and one reporting clock."""
        program = self.repository.get_program(program_id)
        cost = cost_contract(buy_cost_bps, sell_cost_bps)
        now = self._now_provider()
        episodes = self._episodes_for_metrics(program, now=now)
        rows = []
        views = []
        for episode in episodes:
            original = episode_to_dict(episode)
            view = episode_performance(original, now=now)
            views.append((original, view))
            # Planned exits and displayed returns must not overwrite the metric inputs.
            row = {**original, **view}
            gross = view["realized_gross_return_bps"]
            row["realized_net_return_bps"] = net_return(gross, cost) if gross is not None and cost is not None else None
            row["cost_drag_bps"] = gross - row["realized_net_return_bps"] if row["realized_net_return_bps"] is not None else None
            row["return_bps"] = view["realized_gross_return_bps"] if view["performance_state"] == "SETTLED" else view["unrealized_gross_return_bps"]
            row["is_win"] = row["return_bps"] > 0 if row["return_bps"] is not None else None
            row["realized_inclusion_status"] = "INCLUDED" if view["performance_state"] == "SETTLED" else "EXCLUDED"
            if episode.status == EPISODE_STATUS_EXITED and view["performance_state"] != "SETTLED":
                row["planned_exit_price"] = row["exit_price"]
                row["exit_price"] = None
                row["win_rate_inclusion_status"] = WIN_EXCLUDED
            rows.append(row)
        return {
            "returns": self._enrich_display_names(rows),
            "metrics": performance_metrics_from_views(program_to_dict(program), views, now=now, cost=cost),
        }

    def _enrich_display_names(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not rows:
            return rows
        try:
            names = self.symbol_name_resolver.resolve(row.get("symbol") or row.get("code") for row in rows)
        except Exception:
            return rows
        enriched: list[dict[str, Any]] = []
        for row in rows:
            copied = dict(row)
            symbol = str(copied.get("symbol") or copied.get("code") or "").strip()
            name = _display_stock_name(copied) or names.get(symbol)
            if name:
                copied["stock_name"] = name
                copied["symbol_name"] = name
            enriched.append(copied)
        return enriched

    def _enrich_candidate_display_names(self, candidates: list[AdvisoryCandidate]) -> list[AdvisoryCandidate]:
        if not candidates or all(candidate.stock_name for candidate in candidates):
            return candidates
        try:
            names = self.symbol_name_resolver.resolve(candidate.symbol for candidate in candidates)
        except Exception:
            return candidates
        if not names:
            return candidates
        return [
            replace(candidate, stock_name=candidate.stock_name or names.get(candidate.symbol))
            for candidate in candidates
        ]

    def _effective_trade_date(
        self, signal_date: date, basis: str, *, candidate: AdvisoryCandidate | None = None
    ) -> date:
        return _effective_date(
            signal_date,
            basis,
            candidate=candidate,
            calendar_provider=self.calendar_provider,
        )

    def program_metrics(self, program_id: str) -> dict[str, Any]:
        program = self.repository.get_program(program_id)
        return self._program_metrics(program)

    def _program_metrics(self, program: AdvisoryProgram) -> dict[str, Any]:
        now = self._now_provider()
        return compute_program_metrics(program, self._episodes_for_metrics(program, now=now), now=now)

    def performance_comparison(
        self, *, start_date: date, end_date: date, program_ids: list[str] | None = None,
        buy_cost_bps: float | None = None, sell_cost_bps: float | None = None,
        benchmark_instrument: str = "000300.SH",
    ) -> dict[str, Any]:
        if start_date > end_date:
            raise RuntimeConfigInvalidError("performance start_date must not exceed end_date")
        if end_date > date.max - timedelta(days=21):
            raise RuntimeConfigInvalidError("end_date does not leave room for the five-session calendar tail")
        cost = cost_contract(buy_cost_bps, sell_cost_bps)
        programs = ([self.repository.get_program(identity) for identity in dict.fromkeys(program_ids)]
                    if program_ids else [row for row in self.repository.list_programs(include_archived=False)
                                         if row.status in ACTIVE_PROGRAM_STATUSES])
        now = self._now_provider()
        cutoff = reporting_cutoff(now)
        rows = []
        for program in programs:
            bindings = self.repository.list_binding_versions(program.program_id)
            for episode in self.repository.all_latest_episodes(program.program_id):
                if not start_date <= episode.effective_entry_date <= end_date:
                    continue
                row = episode_to_dict(episode)
                matches = [binding for binding in bindings if binding.effective_from_trade_date is not None
                           and binding.effective_from_trade_date <= episode.effective_entry_date
                           and (binding.effective_to_trade_date is None or episode.effective_entry_date < binding.effective_to_trade_date)
                           and binding.activation_status in {BINDING_STATUS_ACTIVE, BINDING_STATUS_RETIRED}]
                row["entry_binding_identity"] = ({
                    "status": "EXACT_HISTORICAL_INTERVAL", "binding_version_id": matches[0].binding_version_id,
                    "package_ids": matches[0].package_ids, "package_set_hash": matches[0].package_set_hash,
                } if len(matches) == 1 else {"status": "UNRESOLVED_HISTORICAL_BINDING"})
                rows.append(row)
        conn_factory = getattr(self.repository, "_conn_factory", None)
        if conn_factory is None:
            raise DataUnavailableError("program performance comparison requires the read-only daily database source")
        benchmark = benchmark_instrument.strip().upper()
        if not benchmark:
            raise RuntimeConfigInvalidError("benchmark_instrument is required")
        try:
            market = ProgramPerformanceMarketReader(conn_factory).load(
                symbols=sorted({row["symbol"] for row in rows}), start=start_date, end=end_date,
                cutoff=cutoff, benchmark=benchmark,
            )
        except psycopg2.Error as exc:
            raise DataUnavailableError("performance market source unavailable", context={
                "reason_code": "ADVISORY_PERFORMANCE_MARKET_SOURCE_UNAVAILABLE", "sqlstate": exc.pgcode,
            }) from exc
        outcomes = fixed_five_day_outcomes(rows, market, cutoff=cutoff, cost=cost)
        response = compare_program_outcomes(
            outcomes, program_ids=[program.program_id for program in programs],
            calendar=[row["cal_date"] for row in market["calendar"] if row["is_trading"]],
            start=start_date, end=end_date, cost=cost, benchmark=benchmark,
        )
        response.update(reported_at=now.isoformat(), metric_as_of_trade_date=cutoff.isoformat())
        for metrics, program in zip(response["programs"], programs, strict=True):
            metrics["program_name"] = program.program_name
            versions = []
            offset = 0
            while True:
                page = self.repository.list_versions(program.program_id, limit=100, offset=offset)
                versions.extend(row for row in page if start_date <= row.trade_date <= end_date
                                and row.version_status == LIST_VERSION_STATUS_PUBLISHED)
                if len(page) < 100 or page[-1].trade_date < start_date:
                    break
                offset += 100
            metrics["daily_list_changes"] = [{
                "trade_date": row.trade_date.isoformat(), "list_version_id": row.list_version_id,
                "binding_version_id": row.binding_version_id, "entered_count": row.entered_count,
                "held_count": row.held_count, "exited_count": row.exited_count,
                "changed_count": row.changed_count, "turnover_rate": row.turnover_rate,
                "paired_list_rotation_count": min(row.entered_count, row.exited_count),
                "rotation_basis": "PAIRED_ENTER_EXIT_COUNTS_NOT_EXECUTED_TRADES",
                "basis": "RECOMMENDATION_LIST_CHANGES_NOT_EXECUTED_TRADES",
            } for row in sorted(versions, key=lambda item: item.trade_date)]
        return response

    def prepare_forward_selection(
        self,
        program_id: str,
        *,
        decision_as_of_trade_date: date,
        target_trade_date: date,
        expected_program_version: int,
        expected_binding_version_id: str,
        input_bindings: dict[str, Any],
        data_source: str = "DB_HISTORICAL",
        before_selection: Callable[[], None] | None = None,
    ) -> tuple[AdvisoryProgram, AdvisoryStrategyBindingVersion, SelectionRun, dict[str, Any]]:
        program = self.repository.get_program(program_id)
        binding = self._ensure_active_binding(program)
        if (program.status != PROGRAM_STATUS_ENABLED or program.version != expected_program_version
                or binding.binding_version_id != expected_binding_version_id):
            raise DataUnavailableError("Advisory Program or binding changed before forward Selection",
                                       context={"program_id": program_id, "target_trade_date": target_trade_date.isoformat()})
        bound_program = _program_with_binding(program, binding)
        self._require_native_package_config(
            package_mode=bound_program.package_mode,
            package_ids=bound_program.package_ids,
            operation="prepare_forward_selection",
        )
        config = self._with_advisory_date_context(
            binding.runtime_config_json,
            target_trade_date=target_trade_date,
            selection_as_of_trade_date=decision_as_of_trade_date,
        )
        # This receipt is an output of the native account adapter, never a
        # caller-supplied selection override for a weighted strategy package.
        config.pop("advisory_account_decision_receipt", None)
        if not input_bindings or set(input_bindings) != set(bound_program.package_ids):
            raise RuntimeConfigInvalidError("forward input bindings differ from active packages")
        config["selection_artifact_config"]["input_readiness_by_package"] = deepcopy(input_bindings)
        # Selection overlays per-package settings on the program config.
        # A legacy package override must not erase the new mandatory pin.
        for package_id in bound_program.package_ids:
            if isinstance(config.get(package_id), dict):
                per_artifact = deepcopy(config[package_id].get("selection_artifact_config") or
                                        config[package_id].get("selection_artifact") or config["selection_artifact_config"])
                per_artifact.update(input_readiness_by_package=deepcopy(input_bindings),
                                    cutoff_date=decision_as_of_trade_date.isoformat(),
                                    cutoff_policy="FIXED_CUTOFF", fixed_cutoff=True)
                config[package_id]["selection_artifact_config"] = per_artifact
        if before_selection is not None:
            before_selection()
        run = self._selection_run_for_review(
            program=bound_program,
            trade_date=target_trade_date,
            selection_run_id=None,
            data_source=data_source,
            runtime_config=config,
            before_selection=before_selection,
        )
        # Account decisions carry their exact snapshot/plan into the same
        # forward publication transaction, rather than losing it in a view.
        if "advisory_account_decision_receipt" in run.runtime_config:
            config["advisory_account_decision_receipt"] = run.runtime_config["advisory_account_decision_receipt"]
        effective = {**config, **(config.get(binding.package_ids[0]) or {})}
        if effective.get("st_force_exit") or (effective.get("runtime_profile") or {}).get("st_force_exit"):
            from backend.services.selection_center.canonical_pit_runtime import CANONICAL_PIT_RUNTIME_LEASE_KEY

            if run.runtime_config.get(CANONICAL_PIT_RUNTIME_LEASE_KEY):
                config[CANONICAL_PIT_RUNTIME_LEASE_KEY] = deepcopy(run.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY])
        return bound_program, binding, run, config

    def evaluate_forward_settlement(
        self,
        *,
        program: AdvisoryProgram,
        target_trade_date: date,
        candidates: list[AdvisoryCandidate],
        market_by_symbol: Mapping[str, AdvisoryMarketMark],
        active_episodes: list[AdvisoryEpisode],
        account_decision_receipt: dict[str, Any] | None = None,
        position_controls: Mapping[str, Any] | None = None,
    ) -> AdvisoryReviewResult:
        if any(mark.trade_date != target_trade_date for mark in market_by_symbol.values()):
            raise RuntimeConfigInvalidError("forward settlement market marks must match target_trade_date")
        if position_controls is not None:
            if (position_controls.get("schema_version") != "advisory_phase2_position_controls_v1"
                    or position_controls.get("target_date") != target_trade_date.isoformat()
                    or (position_controls.get("st_force_exit") and
                        {episode.symbol for episode in active_episodes} - set(position_controls.get("holding_symbols", [])))):
                raise DataUnavailableError("forward settlement position controls do not cover its held population",
                                           context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
        return self._evaluate_review(
            program=program,
            trade_date=target_trade_date,
            candidates=candidates,
            market_by_symbol=market_by_symbol,
            active_episodes=active_episodes,
            preview=False,
            execution_trade_date=target_trade_date,
            episode_identity_allocator=lambda candidate: _forward_episode_id(
                program_id=program.program_id,
                target_trade_date=target_trade_date,
                symbol=candidate.symbol,
            ),
            account_decision_receipt=account_decision_receipt,
            manual_buy_blocks=(position_controls or {}).get("manual_buy_blocks"),
            st_exit_suggestions=(position_controls or {}).get("st_exit_suggestions"),
        )

    def active_episode_objects(self, program_id: str) -> list[AdvisoryEpisode]:
        return self.repository.active_episodes(program_id)

    def load_forward_market_marks(
        self,
        *,
        symbols: list[str],
        target_trade_date: date,
        signal_policy: bool = False,
        suspension_pin: Mapping[str, Any] | None = None,
    ) -> dict[str, AdvisoryMarketMark]:
        conn_factory = getattr(self.repository, "_conn_factory", None)
        if conn_factory is None:
            raise DataUnavailableError(
                "target-open settlement requires the Advisory PostgreSQL repository",
                context={"trade_date": target_trade_date.isoformat()},
            )
        normalized = sorted({str(symbol).strip().upper() for symbol in symbols if str(symbol).strip()})
        if not normalized:
            return {}
        if suspension_pin is not None:
            from backend.services.advisory_forward.input_readiness import verify_suspension
            from backend.services.data_integrity.repository import IntegrityRepository
            # Both the EXISTS query and the full-day projection must see
            # exactly the event scan certified at the forward preflight.
            market_connection = IntegrityRepository(conn_factory).transaction(readonly=True)
        else:
            market_connection = conn_factory()
        with market_connection as conn:
            if suspension_pin is not None:
                verify_suspension(conn, target_trade_date, suspension_pin)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        TRIM(s.symbol) AS symbol,
                        k.open_li,
                        k.close_li,
                        EXISTS (
                            SELECT 1
                            FROM market.suspend_d sd
                            WHERE sd.trade_date = %s
                              AND TRIM(sd.ts_code) = TRIM(s.symbol)
                              AND COALESCE(TRIM(sd.suspend_type), 'S') = 'S'
                        ) AS suspended
                    FROM unnest(%s::text[]) AS s(symbol)
                    LEFT JOIN market.kline_daily_raw k ON k.trade_date = %s AND TRIM(k.ts_code) = TRIM(s.symbol)
                    """,
                    (target_trade_date, normalized, target_trade_date),
                )
                rows = cur.fetchall()
                if signal_policy:
                    from backend.services.selection_center.suspension_provider import project_selection_suspension_days
                    cur.execute("SELECT ts_code,trade_date,suspend_type,suspend_timing FROM market.suspend_d "
                                "WHERE trade_date=%s AND ts_code=ANY(%s) AND suspend_type='S'",
                                (target_trade_date, normalized))
                    events = [dict(r) for r in cur.fetchall()]
                    projected, _ = project_selection_suspension_days(events, symbols=normalized,
                        required_dates=[target_trade_date], usage="D_EFFECTIVE_MARKET_STATE")
                    if any(r["state"] == "UNRESOLVED" for r in projected):
                        raise DataUnavailableError("recommendation suspension authority is unresolved")
                    by_symbol = {r["ts_code"]: r["state"] == "FULL_DAY_SUSPENDED" for r in projected}
                    if any(str(event["ts_code"]).strip().upper() not in by_symbol for event in events):
                        raise DataUnavailableError("recommendation suspension projection omitted an event")
                    for row in rows:
                        symbol = str(row["symbol"]).strip().upper()
                        if symbol in by_symbol:
                            row["suspended"] = by_symbol[symbol]
                        # Projection is sparse. For no-event symbols retain the
                        # completed SQL EXISTS result, rather than inventing a row.
        marks: dict[str, AdvisoryMarketMark] = {}
        for row in rows:
            symbol = str(row["symbol"]).strip().upper()
            close_price = _li_price(row.get("close_li"))
            marks[symbol] = AdvisoryMarketMark(
                symbol=symbol,
                trade_date=target_trade_date,
                mark_price=close_price,
                signal_close=close_price,
                next_open_executable=_li_price(row.get("open_li")),
                next_close=close_price,
                suspended=bool(row.get("suspended")),
                price_quality_status="SUSPENDED" if row.get("suspended") else "OK",
            )
        return marks

    def _episodes_for_metrics(self, program: AdvisoryProgram, *, now: datetime | None = None) -> list[AdvisoryEpisode]:
        cutoff = reporting_cutoff(now or self._now_provider())
        episodes = self.repository.all_latest_episodes(program.program_id)
        episodes = self._with_settled_episode_metric_prices(episodes, cutoff=cutoff)
        return self._with_latest_open_episode_metric_marks(program, episodes, cutoff=cutoff)

    def run_review_from_selection(
        self,
        program_id: str,
        *,
        trade_date: date,
        target_trade_date: date | None = None,
        selection_as_of_trade_date: date | None = None,
        selection_run_id: str | None = None,
        data_source: str = "DB_HISTORICAL",
        runtime_config: dict[str, Any] | None = None,
        candidates: list[Mapping[str, Any]] | None = None,
        market_by_symbol: Mapping[str, Mapping[str, Any]] | None = None,
        preview: bool = False,
    ) -> AdvisoryReviewResult:
        review_trade_date = target_trade_date or trade_date
        if target_trade_date is not None and target_trade_date != trade_date:
            raise RuntimeConfigInvalidError(
                "advisory review trade_date must match target_trade_date",
                context={"trade_date": trade_date.isoformat(), "target_trade_date": target_trade_date.isoformat()},
            )
        program = self.repository.get_program(program_id)
        binding = self._ensure_active_binding(program)
        bound_program = _program_with_binding(program, binding)
        self._require_native_package_config(
            package_mode=bound_program.package_mode,
            package_ids=bound_program.package_ids,
            operation="run_review_from_selection",
        )
        effective_runtime_config = self._with_advisory_date_context(
            self._runtime_config_for_binding(binding, runtime_config, manual_review=True),
            target_trade_date=review_trade_date,
            selection_as_of_trade_date=selection_as_of_trade_date,
        )
        selection_run_ids: list[str] = []
        if candidates is None:
            run = self._selection_run_for_review(
                program=bound_program,
                trade_date=review_trade_date,
                selection_run_id=selection_run_id,
                data_source=data_source,
                runtime_config=effective_runtime_config,
                advisory_archive_context=None if preview else {
                    "artifact_root": os.getenv("AISTOCK_ADVISORY_MODEL_ROOT", "").strip(),
                    "program_id": program.program_id, "binding_version_id": binding.binding_version_id,
                    "review_policy_sha256": bound_program.review_policy_sha256,
                    "decision_as_of_trade_date": (effective_runtime_config.get("advisory_date_context") or {}).get(
                        "selection_as_of_trade_date"),
                },
            )
            selection_run_ids = [run.run_id]
            archive_ref = run.runtime_config.get("advisory_frozen_input_archive")
            if archive_ref is not None:
                from backend.services.selection_center.advisory_input_archive import validate_archive_reference
                validate_archive_reference(archive_ref, run=run, program_id=program.program_id,
                                           binding_version_id=binding.binding_version_id,
                                           review_policy_sha256=bound_program.review_policy_sha256)
                effective_runtime_config["advisory_frozen_input_archive"] = archive_ref
            normalized_candidates = candidates_from_selection_run(run)
            if _advisory_package_controls(effective_runtime_config, bound_program.package_ids[0]).st_force_exit:
                from backend.services.selection_center.canonical_pit_runtime import CANONICAL_PIT_RUNTIME_LEASE_KEY

                if run.runtime_config.get(CANONICAL_PIT_RUNTIME_LEASE_KEY):
                    effective_runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY] = deepcopy(
                        run.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
                    )
        else:
            normalized_candidates = [_candidate_from_mapping(row) for row in candidates]
        market = {
            symbol: _market_from_mapping(symbol, payload, trade_date=review_trade_date)
            for symbol, payload in (market_by_symbol or {}).items()
        }
        return self.run_review(
            program_id,
            trade_date=review_trade_date,
            candidates=normalized_candidates,
            market_by_symbol=market,
            preview=preview,
            program_override=bound_program,
            binding_version_id=binding.binding_version_id,
            data_source=data_source,
            runtime_config=effective_runtime_config,
            selection_run_id=selection_run_id or (selection_run_ids[0] if selection_run_ids else None),
            selection_run_ids=selection_run_ids,
        )

    def run_review(
        self,
        program_id: str,
        *,
        trade_date: date,
        candidates: list[AdvisoryCandidate | Mapping[str, Any]],
        market_by_symbol: Mapping[str, AdvisoryMarketMark] | None = None,
        preview: bool = False,
        initial_active_episodes: list[AdvisoryEpisode] | None = None,
        program_override: AdvisoryProgram | None = None,
        binding_version_id: str | None = None,
        data_source: str = "DB_HISTORICAL",
        runtime_config: Mapping[str, Any] | None = None,
        selection_run_id: str | None = None,
        selection_run_ids: list[str] | None = None,
    ) -> AdvisoryReviewResult:
        program = program_override or self.repository.get_program(program_id)
        self._require_native_package_config(
            package_mode=program.package_mode,
            package_ids=program.package_ids,
            operation="run_review",
        )
        binding = self._ensure_active_binding(program) if binding_version_id is None else None
        effective_binding_id = binding_version_id or (
            binding.binding_version_id if binding else _binding_from_program(program).binding_version_id
        )
        if not preview and program.status not in {
            PROGRAM_STATUS_ENABLED,
            PROGRAM_STATUS_WAITING_DATA,
            PROGRAM_STATUS_REVIEW_FAILED,
        }:
            raise InvalidStateTransitionError(
                "advisory program must be enabled before daily review",
                context={"program_id": program_id, "status": program.status},
            )
        normalized_candidates = [
            row if isinstance(row, AdvisoryCandidate) else _candidate_from_mapping(row) for row in candidates
        ]
        effective_runtime_config = (
            self._runtime_config_for_binding(binding, runtime_config)
            if binding is not None
            else deepcopy(dict(runtime_config or {}))
        )
        normalized_candidates, effective_runtime_config = self._filter_candidates_for_universe(
            normalized_candidates,
            trade_date=trade_date,
            runtime_config=effective_runtime_config,
        )
        package_override = effective_runtime_config.get(program.package_ids[0])
        control_config = ({**effective_runtime_config, **package_override}
                          if isinstance(package_override, dict) else effective_runtime_config)
        phase2 = {"manual_buy_blacklist", "st_force_exit"}
        controls = (_advisory_package_controls(effective_runtime_config, program.package_ids[0])
                    if phase2.intersection(control_config) or phase2.intersection(control_config.get("runtime_profile") or {})
                    else None)
        manual_blocks = controls.manual_buy_blocks(trade_date) if controls is not None else {}
        if manual_blocks:
            normalized_candidates = [
                replace(row, component_scores={**row.component_scores, "manual_buy_blacklist": manual_blocks[row.symbol]})
                if row.symbol in manual_blocks else row for row in normalized_candidates
            ]
        normalized_candidates = self._enrich_candidate_display_names(normalized_candidates)
        normalized_market = {
            symbol: row
            if isinstance(row, AdvisoryMarketMark)
            else _market_from_mapping(symbol, row, trade_date=trade_date)
            for symbol, row in dict(market_by_symbol or {}).items()
        }
        active_episodes = (
            initial_active_episodes
            if initial_active_episodes is not None
            else self.repository.active_episodes(program_id)
        )
        self._require_exit_observation_depth(
            program=program,
            candidates=normalized_candidates,
            active_episodes=active_episodes,
        )
        normalized_market = self._with_active_episode_market_marks(
            trade_date=trade_date,
            candidates=normalized_candidates,
            market_by_symbol=normalized_market,
            active_episodes=active_episodes,
        )
        if not preview and self.repository.list_version_for_date(
            program_id, trade_date, status=LIST_VERSION_STATUS_PUBLISHED
        ):
            raise InvalidStateTransitionError(
                "advisory review already published for trade_date",
                context={"program_id": program_id, "trade_date": trade_date.isoformat()},
            )
        st_exits = {}
        if controls is not None and controls.st_force_exit and active_episodes:
            from backend.services.selection_center.risk_policy import confirmed_st_exit_decisions
            from backend.services.selection_center.runtime_profile import parse_selection_runtime_profile

            raw_cutoff = (effective_runtime_config.get("advisory_date_context") or {}).get("selection_as_of_trade_date")
            if not raw_cutoff:
                raise DataUnavailableError("Advisory ST exit requires the frozen decision cutoff",
                                           context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
            # Preserve the actual canonical PIT lease returned by Selection.
            risk_profile = parse_selection_runtime_profile(control_config).risk_policy
            st_exits = confirmed_st_exit_decisions(
                symbols=[item.symbol for item in active_episodes],
                trade_date=trade_date, cutoff_date=date.fromisoformat(raw_cutoff), profile=risk_profile,
            )
        result = self._evaluate_review(
            program=program,
            trade_date=trade_date,
            candidates=normalized_candidates,
            market_by_symbol=normalized_market,
            active_episodes=active_episodes,
            preview=preview,
            manual_buy_blocks=manual_blocks,
            st_exit_suggestions={symbol: value.model_dump(mode="json") for symbol, value in st_exits.items()},
        )
        run_status = (
            REVIEW_RUN_STATUS_SUCCEEDED
            if result.review_status == REVIEW_STATUS_SUCCEEDED
            else REVIEW_RUN_STATUS_WAITING_DATA
        )
        review_run = self.repository.create_review_run(
            AdvisoryReviewRun(
                review_run_id=f"advrun_{uuid4().hex}",
                program_id=program.program_id,
                binding_version_id=effective_binding_id,
                trade_date=trade_date,
                run_type=REVIEW_RUN_TYPE_PREVIEW if preview else REVIEW_RUN_TYPE_RUN,
                status=run_status,
                data_source=data_source,
                selection_run_id=selection_run_id,
                selection_run_ids=list(selection_run_ids or ([] if selection_run_id is None else [selection_run_id])),
                runtime_config_json=effective_runtime_config,
                finished_at=_utcnow(),
            )
        )
        previous_list = self.repository.latest_list_version(program_id, status=LIST_VERSION_STATUS_PUBLISHED)
        previous_items = self.repository.list_version_items(previous_list.list_version_id) if previous_list else []
        list_version, list_items, change_summary = self._build_list_version(
            program=program,
            binding_version_id=effective_binding_id,
            review_run_id=review_run.review_run_id,
            trade_date=trade_date,
            result=result,
            previous_list=previous_list,
            previous_items=previous_items,
            version_status=LIST_VERSION_STATUS_PREVIEW if preview else LIST_VERSION_STATUS_PUBLISHED,
            date_context=effective_runtime_config.get("advisory_date_context"),
            universe_receipt=effective_runtime_config.get("advisory_universe_receipt"),
            frozen_input_archive=effective_runtime_config.get("advisory_frozen_input_archive"),
        )
        self.repository.create_list_version(list_version, list_items)
        enriched_decisions = [
            replace(
                decision,
                binding_version_id=effective_binding_id,
                review_run_id=review_run.review_run_id,
                list_version_id=list_version.list_version_id,
            )
            for decision in result.decisions
        ]
        result = replace(
            result,
            decisions=enriched_decisions,
            binding_version_id=effective_binding_id,
            review_run_id=review_run.review_run_id,
            list_version_id=list_version.list_version_id,
            change_summary=change_summary,
            list_items=list_items,
        )
        if preview:
            return result
        for episode in result.active_pool:
            self.repository.insert_episode_snapshot(episode)
        for decision in result.decisions:
            self.repository.insert_review_decision_once(decision)
        metric_snapshot = self.repository.insert_metric_snapshot(program.program_id, result.metrics)
        updated = replace(
            program,
            status=PROGRAM_STATUS_ENABLED
            if result.review_status == REVIEW_STATUS_SUCCEEDED
            else PROGRAM_STATUS_WAITING_DATA,
            last_review_status=result.review_status,
            latest_review_trade_date=trade_date,
            updated_at=_utcnow(),
        )
        updated = self.repository.update_program(updated)
        return replace(
            result, program=updated, metrics={**result.metrics, "snapshot_id": metric_snapshot.get("snapshot_id")}
        )

    def run_replay(
        self,
        program_id: str,
        *,
        start_date: date,
        end_date: date,
        candidates_by_date: Mapping[date | str, list[Mapping[str, Any]]],
        market_by_date: Mapping[date | str, Mapping[str, Mapping[str, Any]]],
        data_source: str = "DB_HISTORICAL",
        runtime_config: Mapping[str, Any] | None = None,
        entry_price_basis: str | None = None,
        exit_price_basis: str | None = None,
        draft_binding: Mapping[str, Any] | None = None,
        compare_to_binding_version_id: str | None = None,
        include_daily_items: bool = True,
    ) -> dict[str, Any]:
        if start_date > end_date:
            raise RuntimeConfigInvalidError("advisory replay start_date must be <= end_date")
        source_program = self.repository.get_program(program_id)
        if draft_binding is not None:
            active_source_binding = self.repository.get_active_binding_version(source_program.program_id)
            if active_source_binding is None:
                raise DataUnavailableError(
                    "advisory program has no active binding for replay",
                    context={"program_id": source_program.program_id},
                )
            draft_config = self._validated_config(
                program_name=source_program.program_name,
                package_mode=str(draft_binding.get("package_mode", source_program.package_mode)),
                package_ids=list(draft_binding.get("package_ids", source_program.package_ids)),
                target_count=int(draft_binding.get("target_count", source_program.target_count)),
                package_weights=draft_binding.get("package_weights", source_program.package_weights),
                review_policy=source_program.review_policy,
                entry_price_basis=entry_price_basis or source_program.entry_price_basis,
                exit_price_basis=exit_price_basis or source_program.exit_price_basis,
                review_schedule=source_program.review_schedule,
            )
            source_program = replace(source_program, **draft_config)
            binding = _binding_from_program(
                source_program,
                activation_status=BINDING_STATUS_DRAFT,
                activation_reason="advisory replay draft binding",
                runtime_config_json=_successor_runtime_config(active_source_binding, draft_binding),
            )
            self.repository.create_binding_version(binding)
        else:
            binding = self._ensure_active_binding(source_program)
        program = replace(
            _program_with_binding(source_program, binding),
            entry_price_basis=self._normalize_price_basis(entry_price_basis or source_program.entry_price_basis),
            exit_price_basis=self._normalize_price_basis(exit_price_basis or source_program.exit_price_basis),
        )
        self._require_native_package_config(
            package_mode=program.package_mode,
            package_ids=program.package_ids,
            operation="run_replay",
        )
        replay_runtime_config = self._runtime_config_for_binding(binding, runtime_config)
        active: list[AdvisoryEpisode] = []
        daily: list[AdvisoryReviewResult] = []
        daily_list_versions: list[dict[str, Any]] = []
        previous_replay_list: AdvisoryRecommendationListVersion | None = None
        previous_replay_items: list[AdvisoryRecommendationListItem] = []
        for current in self.calendar_provider.list_trading_days(start_date, end_date):
            day_runtime_config = self._with_advisory_date_context(
                replay_runtime_config,
                target_trade_date=current,
                selection_as_of_trade_date=None,
            )
            raw_candidates = candidates_by_date.get(current) or candidates_by_date.get(current.isoformat())
            raw_market = market_by_date.get(current) or market_by_date.get(current.isoformat())
            selection_run_ids: list[str] = []
            if raw_candidates is None:
                run = self._selection_run_for_review(
                    program=program,
                    trade_date=current,
                    selection_run_id=None,
                    data_source=data_source,
                    runtime_config=day_runtime_config,
                )
                selection_run_ids = [run.run_id]
                candidates = candidates_from_selection_run(run)
            else:
                candidates = [_candidate_from_mapping(row) for row in raw_candidates]
            candidates, day_runtime_config = self._filter_candidates_for_universe(
                candidates,
                trade_date=current,
                runtime_config=day_runtime_config,
            )
            self._require_exit_observation_depth(
                program=program,
                candidates=candidates,
                active_episodes=active,
            )
            normalized_market = {
                symbol: _market_from_mapping(symbol, payload, trade_date=current)
                for symbol, payload in (raw_market or {}).items()
            }
            normalized_market = self._with_active_episode_market_marks(
                trade_date=current,
                candidates=candidates,
                market_by_symbol=normalized_market,
                active_episodes=active,
            )
            result = self._evaluate_review(
                program=program,
                trade_date=current,
                candidates=candidates,
                market_by_symbol=normalized_market,
                active_episodes=active,
                preview=True,
            )
            review_run = self.repository.create_review_run(
                AdvisoryReviewRun(
                    review_run_id=f"advrun_{uuid4().hex}",
                    program_id=program.program_id,
                    binding_version_id=binding.binding_version_id,
                    trade_date=current,
                    run_type=REVIEW_RUN_TYPE_REPLAY,
                    status=REVIEW_RUN_STATUS_SUCCEEDED
                    if result.review_status == REVIEW_STATUS_SUCCEEDED
                    else REVIEW_RUN_STATUS_WAITING_DATA,
                    data_source=data_source,
                    selection_run_id=selection_run_ids[0] if selection_run_ids else None,
                    selection_run_ids=selection_run_ids,
                    runtime_config_json=day_runtime_config,
                    finished_at=_utcnow(),
                )
            )
            list_version, list_items, change_summary = self._build_list_version(
                program=program,
                binding_version_id=binding.binding_version_id,
                review_run_id=review_run.review_run_id,
                trade_date=current,
                result=result,
                previous_list=previous_replay_list,
                previous_items=previous_replay_items,
                version_status=LIST_VERSION_STATUS_REPLAY,
                universe_receipt=day_runtime_config.get("advisory_universe_receipt"),
            )
            self.repository.create_list_version(list_version, list_items)
            enriched_decisions = [
                replace(
                    decision,
                    binding_version_id=binding.binding_version_id,
                    review_run_id=review_run.review_run_id,
                    list_version_id=list_version.list_version_id,
                )
                for decision in result.decisions
            ]
            result = replace(
                result,
                decisions=enriched_decisions,
                binding_version_id=binding.binding_version_id,
                review_run_id=review_run.review_run_id,
                list_version_id=list_version.list_version_id,
                change_summary=change_summary,
                list_items=list_items,
            )
            previous_replay_list = list_version
            previous_replay_items = list_items
            active = [row for row in result.active_pool if row.status == EPISODE_STATUS_ACTIVE]
            daily.append(result)
            daily_list_versions.append(
                {
                    "list_version": list_version_to_dict(list_version),
                    "items": [list_item_to_dict(row) for row in list_items] if include_daily_items else [],
                }
            )
        latest = _latest_by_episode_id([row for result in daily for row in result.active_pool])
        summary = {
            **compute_program_metrics(program, latest),
            "manual_gate": False,
            "binding_version_id": binding.binding_version_id,
            "draft_binding": _json_ready(dict(draft_binding or {})),
            "compare_to_binding_version_id": compare_to_binding_version_id,
        }
        replay = self.repository.create_replay_run(
            {
                "program_id": program.program_id,
                "program_version": program.version,
                "start_date": start_date,
                "end_date": end_date,
                "entry_price_basis": program.entry_price_basis,
                "exit_price_basis": program.exit_price_basis,
                "status": REVIEW_STATUS_SUCCEEDED if daily else REVIEW_STATUS_WAITING_DATA,
                "replay_config_json": {
                    "pit_required": True,
                    "entry_price_basis": program.entry_price_basis,
                    "exit_price_basis": program.exit_price_basis,
                    "draft_binding": _json_ready(dict(draft_binding or {})),
                    "compare_to_binding_version_id": compare_to_binding_version_id,
                    "manual_gate": False,
                },
                "summary_json": summary,
            }
        )
        return {
            "replay_run": _json_ready(replay),
            "daily_reviews": [review_result_to_dict(row) for row in daily],
            "daily_list_versions": daily_list_versions,
            "episodes": [episode_to_dict(row) for row in latest],
            "summary": summary,
            "compare_summary": {"manual_gate": False, "compare_to_binding_version_id": compare_to_binding_version_id},
        }

    @staticmethod
    def _expected_binding_versions(updates: Mapping[str, Any]) -> tuple[int, str]:
        expected_program_version = updates.get("expected_program_version")
        expected_binding_version_id = str(updates.get("expected_binding_version_id") or "").strip()
        if (
            not isinstance(expected_program_version, int)
            or expected_program_version < 1
            or not expected_binding_version_id
        ):
            raise _binding_error(
                REASON_BINDING_EXPECTED_VERSION_CONFLICT,
                "expected_program_version and expected_binding_version_id are required for binding replacement",
            )
        return expected_program_version, expected_binding_version_id

    def _next_trading_day(self, anchor_date: date, *, inclusive: bool) -> date:
        next_trading_day = getattr(self.calendar_provider, "next_trading_day", None)
        if not callable(next_trading_day):
            raise DataUnavailableError(
                "authoritative trading calendar does not provide next_trading_day",
                context={"reason_code": REASON_BINDING_EFFECTIVE_DATE_REQUIRED, "anchor_date": anchor_date.isoformat()},
            )
        next_date = next_trading_day(anchor_date, inclusive=inclusive)
        if not isinstance(next_date, date):
            raise DataUnavailableError(
                "authoritative trading calendar returned an invalid next trading day",
                context={"reason_code": REASON_BINDING_EFFECTIVE_DATE_REQUIRED, "anchor_date": anchor_date.isoformat()},
            )
        return next_date

    def _next_eligible_binding_trade_date(
        self,
        *,
        program_id: str,
        active_binding: AdvisoryStrategyBindingVersion | None,
    ) -> date:
        activation_now = self._now_provider()
        activation_date = (
            activation_now.astimezone(SHANGHAI_TZ).date()
            if activation_now.tzinfo is not None
            else activation_now.date()
        )
        candidates = [self._next_trading_day(activation_date, inclusive=False)]
        acquired_date = self.repository.latest_acquired_decision_date(program_id)
        if acquired_date is not None:
            candidates.append(self._next_trading_day(acquired_date, inclusive=False))
        if active_binding is not None and active_binding.effective_from_trade_date is not None:
            candidates.append(self._next_trading_day(active_binding.effective_from_trade_date, inclusive=False))
        return max(candidates)

    def _resolve_successor_effective_date(
        self,
        *,
        program_id: str,
        active_binding: AdvisoryStrategyBindingVersion | None,
        requested_date: Any,
    ) -> date:
        earliest = self._next_eligible_binding_trade_date(program_id=program_id, active_binding=active_binding)
        if requested_date is None:
            return earliest
        if not isinstance(requested_date, date):
            raise _binding_error(
                REASON_BINDING_EFFECTIVE_DATE_REQUIRED,
                "effective_from_trade_date must be a date",
            )
        if requested_date < earliest:
            raise _binding_error(
                REASON_BINDING_EFFECTIVE_DATE_IN_PAST,
                "requested effective_from_trade_date is before the first eligible trading date",
                requested_effective_from_trade_date=requested_date.isoformat(),
                earliest_effective_from_trade_date=earliest.isoformat(),
            )
        if self._next_trading_day(requested_date, inclusive=True) != requested_date:
            raise _binding_error(
                REASON_BINDING_EFFECTIVE_DATE_NOT_TRADING,
                "effective_from_trade_date must be an authoritative trading day",
                requested_effective_from_trade_date=requested_date.isoformat(),
            )
        return requested_date

    def _ensure_active_binding(self, program: AdvisoryProgram) -> AdvisoryStrategyBindingVersion:
        binding = self.repository.get_active_binding_version(program.program_id)
        if binding is None:
            raise DataUnavailableError(
                "advisory program has no active dated binding",
                context={"reason_code": REASON_BINDING_EFFECTIVE_DATE_REQUIRED, "program_id": program.program_id},
            )
        if binding.effective_from_trade_date is None:
            raise DataUnavailableError(
                "legacy null-date binding is research-only and cannot run the formal path",
                context={"reason_code": REASON_LEGACY_NULL_BINDING_RESEARCH_ONLY, "program_id": program.program_id},
            )
        if (
            binding.effective_to_trade_date is not None
            and binding.effective_to_trade_date <= binding.effective_from_trade_date
        ):
            raise _binding_error(
                REASON_BINDING_INTERVAL_OVERLAP,
                "active advisory binding has an empty interval",
                binding_version_id=binding.binding_version_id,
            )
        if binding.effective_to_trade_date is not None:
            raise _binding_error(
                REASON_BINDING_INTERVAL_OVERLAP,
                "active advisory binding must have an open-ended interval",
                binding_version_id=binding.binding_version_id,
            )
        return binding

    def _with_active_episode_market_marks(
        self,
        *,
        trade_date: date,
        candidates: list[AdvisoryCandidate],
        market_by_symbol: Mapping[str, AdvisoryMarketMark],
        active_episodes: list[AdvisoryEpisode],
    ) -> dict[str, AdvisoryMarketMark]:
        market = dict(market_by_symbol)
        candidate_symbols = {row.symbol for row in candidates}
        missing_symbols = sorted(
            {
                episode.symbol
                for episode in active_episodes
                if episode.symbol not in candidate_symbols and episode.symbol not in market
            }
        )
        if not missing_symbols:
            return market
        try:
            loaded = self._load_daily_market_marks(missing_symbols, trade_date=trade_date)
        except Exception:
            logger.exception(
                "advisory active-holding market hydration failed for trade_date=%s symbols=%s",
                trade_date.isoformat(),
                missing_symbols,
            )
            return market
        return {**loaded, **market}

    def _load_daily_market_marks(self, symbols: list[str], *, trade_date: date) -> dict[str, AdvisoryMarketMark]:
        conn_factory = getattr(self.repository, "_conn_factory", None)
        if conn_factory is None:
            return {}
        with conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT TRIM(ts_code) AS symbol, open_li, close_li
                    FROM market.kline_daily_raw
                    WHERE trade_date = %s
                      AND TRIM(ts_code) = ANY(%s)
                      AND (
                          (open_li IS NOT NULL AND open_li > 0)
                          OR (close_li IS NOT NULL AND close_li > 0)
                      )
                    """,
                    (trade_date, symbols),
                )
                rows = cur.fetchall()
        marks: dict[str, AdvisoryMarketMark] = {}
        for row in rows:
            symbol = str(row["symbol"]).strip().upper()
            close_price = _li_price(row.get("close_li"))
            marks[symbol] = AdvisoryMarketMark(
                symbol=symbol,
                trade_date=trade_date,
                mark_price=close_price,
                signal_close=close_price,
                next_open_executable=_li_price(row.get("open_li")),
                next_close=close_price,
                price_quality_status="OK",
            )
        return marks

    def _with_latest_open_episode_metric_marks(
        self,
        program: AdvisoryProgram,
        episodes: list[AdvisoryEpisode],
        *,
        cutoff: date | None = None,
    ) -> list[AdvisoryEpisode]:
        active = [row for row in episodes if row.entry_price > 0 and (row.status == EPISODE_STATUS_ACTIVE
                  or (cutoff is not None and row.effective_exit_date is not None and row.effective_exit_date > cutoff))]
        if not active:
            return episodes
        try:
            marks = self._load_latest_open_episode_metric_marks(active, cutoff=cutoff)
        except Exception as exc:
            logger.warning("Advisory metric marks unavailable (%s)", type(exc).__name__)
            return [replace(row, return_bps=None, evidence_json={**row.evidence_json, "metric_mark_read_status": "MARK_SOURCE_UNAVAILABLE"})
                    if row in active else row for row in episodes]
        if not marks:
            return episodes
        return [
            _episode_with_metric_mark(row, marks[row.episode_id], program=program) if row.episode_id in marks else row
            for row in episodes
        ]

    def _load_latest_open_episode_metric_marks(
        self, episodes: list[AdvisoryEpisode], *, cutoff: date | None = None,
    ) -> dict[str, AdvisoryMetricMarketMark]:
        conn_factory = getattr(self.repository, "_conn_factory", None)
        if conn_factory is None:
            return {}
        values: list[Any] = []
        placeholders: list[str] = []
        for episode in episodes:
            placeholders.append("(%s::text, %s::text, %s::date)")
            values.extend([episode.episode_id, episode.symbol, episode.effective_entry_date])
        if not placeholders:
            return {}
        sql = f"""
            WITH active(episode_id, symbol, effective_entry_date) AS (
                VALUES {", ".join(placeholders)}
            ),
            priced AS (
                SELECT
                    active.episode_id,
                    active.symbol,
                    k.trade_date,
                    NULLIF(k.close_li, 0) / %s::float AS mark_price,
                    COALESCE(NULLIF(k.high_li, 0), NULLIF(k.close_li, 0), NULLIF(k.open_li, 0)) / %s::float AS high_price,
                    COALESCE(NULLIF(k.low_li, 0), NULLIF(k.close_li, 0), NULLIF(k.open_li, 0)) / %s::float AS low_price
                FROM active
                JOIN market.kline_daily_raw k
                  ON k.ts_code = active.symbol
                 AND k.trade_date >= active.effective_entry_date
                 AND k.trade_date >= %s
                 AND k.trade_date <= %s
                WHERE k.close_li > 0
            ),
            latest AS (
                SELECT DISTINCT ON (episode_id)
                    episode_id, symbol, trade_date, mark_price
                FROM priced
                ORDER BY episode_id, trade_date DESC
            ),
            aggregate_marks AS (
                SELECT
                    episode_id,
                    MAX(high_price) AS max_price,
                    MIN(low_price) AS min_price,
                    COUNT(*)::int AS observation_count
                FROM priced
                GROUP BY episode_id
            )
            SELECT
                latest.episode_id,
                latest.symbol,
                latest.trade_date,
                latest.mark_price,
                aggregate_marks.max_price,
                aggregate_marks.min_price,
                aggregate_marks.observation_count
            FROM latest
            JOIN aggregate_marks USING (episode_id)
        """
        with conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    sql, [*values, MARKET_PRICE_UNIT_DIVISOR, MARKET_PRICE_UNIT_DIVISOR, MARKET_PRICE_UNIT_DIVISOR,
                          min(row.effective_entry_date for row in episodes),
                          cutoff or reporting_cutoff(self._now_provider())]
                )
                rows = cur.fetchall()
        marks: dict[str, AdvisoryMetricMarketMark] = {}
        for row in rows:
            mark_price = _optional_float(row.get("mark_price"))
            if mark_price is None or mark_price <= 0:
                continue
            episode_id = str(row["episode_id"])
            marks[episode_id] = AdvisoryMetricMarketMark(
                episode_id=episode_id,
                symbol=str(row["symbol"]).strip().upper(),
                trade_date=row["trade_date"],
                mark_price=mark_price,
                max_price=_optional_float(row.get("max_price")),
                min_price=_optional_float(row.get("min_price")),
                observation_count=int(row.get("observation_count") or 0),
            )
        return marks

    def _with_settled_episode_metric_prices(self, episodes: list[AdvisoryEpisode], *, cutoff: date) -> list[AdvisoryEpisode]:
        """Reconcile legacy planned reference prices without altering the ledger."""
        due = [row for row in episodes if row.status == EPISODE_STATUS_EXITED
               and row.effective_exit_date is not None and row.effective_entry_date <= row.effective_exit_date <= cutoff]
        conn_factory = getattr(self.repository, "_conn_factory", None)
        if not due or conn_factory is None:
            return episodes
        placeholders = ", ".join("(%s::text, %s::text, %s::date, %s::date)" for _ in due)
        values = [value for row in due for value in (row.episode_id, row.symbol, row.effective_entry_date, row.effective_exit_date)]
        symbols = sorted({row.symbol for row in due})
        start_date = min(row.effective_entry_date for row in due)
        end_date = max(row.effective_exit_date for row in due)
        source_error = None
        try:
            with conn_factory() as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(f"""
                        WITH due(episode_id, symbol, entry_date, exit_date) AS (VALUES {placeholders}),
                        priced AS MATERIALIZED (
                            SELECT ts_code, trade_date, open_li, close_li
                            FROM market.kline_daily_raw
                            WHERE ts_code = ANY(%s) AND trade_date BETWEEN %s AND %s
                        ), suspended AS MATERIALIZED (
                            SELECT ts_code, trade_date FROM market.suspend_d
                            WHERE ts_code = ANY(%s) AND trade_date BETWEEN %s AND %s
                              AND COALESCE(TRIM(suspend_type), 'S') = 'S'
                        )
                        SELECT due.episode_id, entry.open_li AS entry_open, entry.close_li AS entry_close,
                               exit.open_li AS exit_open, exit.close_li AS exit_close,
                               EXISTS (SELECT 1 FROM suspended s WHERE s.ts_code = due.symbol
                                   AND s.trade_date IN (due.entry_date, due.exit_date)) AS suspended
                        FROM due
                        LEFT JOIN priced entry ON entry.ts_code = due.symbol AND entry.trade_date = due.entry_date
                        LEFT JOIN priced exit ON exit.ts_code = due.symbol AND exit.trade_date = due.exit_date
                        """, [*values, symbols, start_date, end_date, symbols, start_date, end_date])
                    price_rows = cur.fetchall()
                    prices = {str(row["episode_id"]): dict(row) for row in price_rows}
                    if len(prices) != len(price_rows):
                        raise DataUnavailableError("duplicate settlement market identity")
        except Exception as exc:
            logger.warning("Advisory settlement metric source unavailable (%s)", type(exc).__name__)
            prices = {}
            source_error = getattr(exc, "pgcode", None) or type(exc).__name__
        due_ids = {row.episode_id for row in due}
        result = []
        for row in episodes:
            if row.episode_id not in due_ids:
                result.append(row)
                continue
            price = prices.get(row.episode_id, {})
            entry = _li_price(price.get("entry_open" if row.entry_price_basis == PRICE_BASIS_NEXT_OPEN else "entry_close"))
            exit_price = _li_price(price.get("exit_open" if row.exit_price_basis == PRICE_BASIS_NEXT_OPEN else "exit_close"))
            reason = ("SETTLEMENT_SOURCE_UNAVAILABLE" if source_error else "SUSPENDED" if price.get("suspended") else "SETTLEMENT_MARKET_DATA_MISSING"
                      if not entry or not exit_price or not _li_price(price.get("exit_close")) else None)
            evidence = {**row.evidence_json, "metric_settlement": {
                "trade_date": row.effective_exit_date.isoformat(), "source": "market.kline_daily_raw",
                "recorded_entry_price": row.entry_price, "recorded_exit_price": row.exit_price,
                "recorded_max_drawdown_bps": row.max_drawdown_bps,
                "entry_price_basis": row.entry_price_basis, "exit_price_basis": row.exit_price_basis,
                "reason_code": reason, "execution_evidence_level": "REFERENCE_HYPOTHETICAL",
                "source_error_code": source_error,
            }}
            if reason:
                result.append(replace(row, return_bps=None, is_win=None, win_rate_inclusion_status=WIN_EXCLUDED, evidence_json=evidence))
            else:
                gross = (exit_price / entry - 1) * 10000
                result.append(replace(row, entry_price=entry, exit_price=exit_price, return_bps=gross,
                                      is_win=gross > 0, win_rate_inclusion_status=WIN_INCLUDED, evidence_json=evidence,
                                      max_drawdown_bps=row.max_drawdown_bps if entry == row.entry_price else None))
        return result

    def _build_list_version(
        self,
        *,
        program: AdvisoryProgram,
        binding_version_id: str,
        review_run_id: str,
        trade_date: date,
        result: AdvisoryReviewResult,
        previous_list: AdvisoryRecommendationListVersion | None,
        previous_items: list[AdvisoryRecommendationListItem],
        version_status: str,
        date_context: Mapping[str, Any] | None = None,
        universe_receipt: Mapping[str, Any] | None = None,
        frozen_input_archive: Mapping[str, Any] | None = None,
    ) -> tuple[AdvisoryRecommendationListVersion, list[AdvisoryRecommendationListItem], dict[str, Any]]:
        previous_by_symbol = {row.symbol: row for row in previous_items}
        episode_by_id = {row.episode_id: row for row in result.active_pool}
        list_version_id = f"advlv_{uuid4().hex}"
        items: list[AdvisoryRecommendationListItem] = []
        for decision in result.decisions:
            episode = episode_by_id.get(decision.episode_id or "")
            previous = previous_by_symbol.get(decision.symbol)
            item_state = (
                EPISODE_STATUS_EXITED
                if decision.action == ACTION_EXIT
                else "WAITING"
                if decision.action == ACTION_WAITING
                else "WATCH"
                if decision.action == TRANSITION_ACTION_WATCH and decision.reason_code in {"MANUAL_BUY_BLACKLIST_ACTIVE", "ST_FORCE_EXIT_CONFIRMED"}
                else EPISODE_STATUS_ACTIVE
            )
            effective_trade_date = None
            if episode is not None:
                effective_trade_date = (
                    episode.effective_exit_date if decision.action == ACTION_EXIT else episode.effective_entry_date
                )
            price_basis = program.exit_price_basis if decision.action == ACTION_EXIT else program.entry_price_basis
            advice = decision.operation_advice_json or _operation_advice(
                action=decision.action,
                reason_code=decision.reason_code,
                trade_date=trade_date,
                price_basis=price_basis,
                effective_trade_date=effective_trade_date,
                rank=decision.rank,
                score=decision.score,
                entry_price=decision.entry_price,
                exit_price=decision.exit_price,
            )
            items.append(
                AdvisoryRecommendationListItem(
                    list_item_id=f"advli_{uuid4().hex}",
                    list_version_id=list_version_id,
                    program_id=program.program_id,
                    binding_version_id=binding_version_id,
                    episode_id=decision.episode_id,
                    symbol=decision.symbol,
                    item_state=item_state,
                    action=decision.action,
                    stock_name=_display_stock_name(decision.evidence_json)
                    or decision.stock_name
                    or (episode.stock_name if episode else None),
                    previous_action=previous.action if previous else None,
                    rank=decision.rank,
                    score=decision.score,
                    previous_rank=previous.rank if previous else None,
                    previous_score=previous.score if previous else None,
                    entry_price=decision.entry_price,
                    exit_price=decision.exit_price,
                    price_basis=price_basis,
                    effective_trade_date=effective_trade_date,
                    reason_code=decision.reason_code,
                    operation_advice_json=advice,
                    component_scores_json=dict(decision.evidence_json.get("component_scores") or {}),
                    evidence_json=decision.evidence_json,
                )
            )
        active_symbols = {row.symbol for row in items if row.item_state == EPISODE_STATUS_ACTIVE}
        previous_active_symbols = {row.symbol for row in previous_items if row.item_state == EPISODE_STATUS_ACTIVE}
        entered_count = sum(1 for row in items if row.action == ACTION_ENTER)
        held_count = sum(1 for row in items if row.action == ACTION_HOLD)
        exited_count = sum(1 for row in items if row.action == ACTION_EXIT)
        waiting_count = sum(1 for row in items if row.action == ACTION_WAITING)
        changed_count = entered_count + exited_count + waiting_count
        overlap_rate = (
            (len(active_symbols & previous_active_symbols) / len(previous_active_symbols))
            if previous_active_symbols
            else None
        )
        turnover_rate = ((entered_count + exited_count) / max(program.target_count, 1)) if items else 0.0
        summary = {
            "entered_count": entered_count,
            "held_count": held_count,
            "exited_count": exited_count,
            "waiting_count": waiting_count,
            "changed_count": changed_count,
            "active_count": len(active_symbols),
            "overlap_rate": overlap_rate,
            "turnover_rate": turnover_rate,
            "previous_list_version_id": previous_list.list_version_id if previous_list else None,
            "manual_gate": False,
        }
        if date_context:
            summary["advisory_date_context"] = _json_ready(dict(date_context))
        if universe_receipt:
            summary["advisory_universe_receipt"] = _json_ready(dict(universe_receipt))
        if frozen_input_archive:
            summary["advisory_frozen_input_archive"] = _json_ready(dict(frozen_input_archive))
        list_version = AdvisoryRecommendationListVersion(
            list_version_id=list_version_id,
            program_id=program.program_id,
            binding_version_id=binding_version_id,
            review_run_id=review_run_id,
            trade_date=trade_date,
            previous_list_version_id=previous_list.list_version_id if previous_list else None,
            version_status=version_status,
            target_count=program.target_count,
            active_count=len(active_symbols),
            entered_count=entered_count,
            held_count=held_count,
            exited_count=exited_count,
            waiting_count=waiting_count,
            changed_count=changed_count,
            turnover_rate=turnover_rate,
            overlap_rate=overlap_rate,
            summary_json=summary,
        )
        return list_version, items, summary

    @staticmethod
    def quality_report(records: Iterable[Mapping[str, Any]], *, min_bucket_size: int = 30) -> dict[str, Any]:
        return generate_quality_report(records, min_bucket_size=min_bucket_size)

    def _evaluate_review(
        self,
        *,
        program: AdvisoryProgram,
        trade_date: date,
        candidates: list[AdvisoryCandidate],
        market_by_symbol: Mapping[str, AdvisoryMarketMark],
        active_episodes: list[AdvisoryEpisode],
        preview: bool,
        episode_identity_allocator: Callable[[AdvisoryTransitionCandidateV1], str] | None = None,
        execution_trade_date: date | None = None,
        account_decision_receipt: dict[str, Any] | None = None,
        manual_buy_blocks: Mapping[str, Any] | None = None,
        st_exit_suggestions: dict[str, dict[str, Any]] | None = None,
    ) -> AdvisoryReviewResult:
        """Project current Advisory inputs through the shared lifecycle engine.

        Current readiness and persistence remain in this wrapper.  The engine
        owns only the lifecycle order; this mapping preserves the existing
        dataclasses, random current IDs, price basis, and metric contract.
        """

        evidence_by_symbol = {row.symbol: row for row in candidates}
        transition_candidates: list[AdvisoryTransitionCandidateV1] = []

        def candidate_port(evidence: AdvisoryCandidate) -> AdvisoryTransitionCandidateV1:
            price_candidate = None if execution_trade_date is not None else evidence
            entry_price = _price_for_basis(market_by_symbol.get(evidence.symbol), price_candidate, program.entry_price_basis)
            exit_price = _price_for_basis(market_by_symbol.get(evidence.symbol), price_candidate, program.exit_price_basis)
            return AdvisoryTransitionCandidateV1(
                symbol=evidence.symbol,
                rank=evidence.rank,
                score=evidence.score,
                entry_mark=entry_price,
                exit_mark=exit_price,
                entry_mark_available=entry_price is not None,
                exit_mark_available=exit_price is not None,
                stock_name=evidence.stock_name,
                source_run_id=evidence.source_run_id,
                reason_code=_candidate_reason_code(evidence),
                evidence={**_candidate_evidence(evidence, program),
                          "suspended": bool(market_by_symbol.get(evidence.symbol) and market_by_symbol[evidence.symbol].suspended),
                          **({"manual_buy_blacklist": manual_buy_blocks[evidence.symbol]} if evidence.symbol in manual_buy_blocks else {}),
                          **({"st_force_exit": st_exit_suggestions[evidence.symbol]}
                             if evidence.symbol in st_exit_suggestions else {})},
            )

        manual_buy_blocks = manual_buy_blocks or {}
        st_exit_suggestions = st_exit_suggestions or {}
        transition_candidates.extend(candidate_port(item) for item in candidates)
        synthetic_missing_rank = _not_in_current_topk_rank(candidates)
        for episode in active_episodes:
            if episode.symbol in evidence_by_symbol:
                continue
            synthetic = _not_in_current_topk_candidate(
                episode,
                rank=synthetic_missing_rank,
                trade_date=trade_date,
                candidate_count=len(candidates),
            )
            evidence_by_symbol[episode.symbol] = synthetic
            transition_candidates.append(candidate_port(synthetic))

        policy = AdvisoryTransitionPolicyV1(
            target_count=program.target_count,
            rank_enter_threshold=int(program.review_policy["rank_enter_threshold"]),
            rank_exit_threshold=int(program.review_policy["rank_exit_threshold"]),
            rank_exit_confirm_days=int(program.review_policy["rank_exit_confirm_days"]),
            daily_replacement_budget=int(program.review_policy["daily_replacement_budget"]),
            stop_loss_bps=int(program.review_policy["stop_loss_bps"]),
            take_profit_bps=int(program.review_policy["take_profit_bps"]),
            trailing_stop_bps=int(program.review_policy["trailing_stop_bps"]),
            time_stop_days=int(program.review_policy["time_stop_days"]),
            take_profit_mode=str(program.review_policy.get("take_profit_mode") or "trailing"),
            recommendation_policy_version=program.recommendation_policy_version,
        )
        core_episodes = tuple(
            AdvisoryTransitionEpisodeV1(
                episode_id=episode.episode_id,
                symbol=episode.symbol,
                entry_signal_date=episode.signal_date,
                effective_entry_date=episode.effective_entry_date,
                entry_price=episode.entry_price,
                entry_rank=episode.entry_rank,
                entry_score=episode.entry_score,
                current_rank=episode.current_rank,
                current_score=episode.current_score,
                holding_trading_days=episode.holding_trading_days,
                return_bps=episode.return_bps,
                max_runup_bps=episode.max_runup_bps,
                max_drawdown_bps=episode.max_drawdown_bps,
                still_active_mark_price=episode.still_active_mark_price,
                weak_rank_confirm_days=episode.weak_rank_confirm_days,
                stock_name=episode.stock_name,
                source_run_id=episode.source_run_id,
                evidence=episode.evidence_json,
            )
            for episode in active_episodes
        )
        transition_builder = AdvisoryListTransitionEngine().transition
        account_args = {}
        if account_decision_receipt is not None:
            from backend.services.advisory_account_decision.transition import account_plan_transition
            transition_builder = account_plan_transition
            account_args["receipt"] = account_decision_receipt
        transition = transition_builder(
            **account_args,
            policy=policy,
            decision_trade_date=trade_date,
            candidates=tuple(transition_candidates),
            active_episodes=core_episodes,
            rank_observation=AdvisoryTransitionRankObservationV1(
                status="COMPLETE",
                observed_max_selection_rank=max((item.rank for item in candidates), default=0),
                active_rank_by_symbol={item.symbol: evidence_by_symbol[item.symbol].rank for item in active_episodes},
            ),
            episode_identity_allocator=episode_identity_allocator or (lambda _candidate: f"advep_{uuid4().hex}"),
            effective_entry_date=lambda candidate: execution_trade_date or self._effective_trade_date(
                trade_date,
                program.entry_price_basis,
                candidate=evidence_by_symbol[candidate.symbol],
            ),
            effective_exit_date=lambda _episode: execution_trade_date or self._effective_trade_date(trade_date, program.exit_price_basis),
            defer_stop_before_effective_entry=True,
            historical_mode=False,
            entry_mark_unavailable_action=TRANSITION_ACTION_WAITING,
        )
        if transition.blocking_diagnostics:
            raise RuntimeConfigInvalidError(
                "shared Advisory transition returned an unexpected current blocking diagnostic",
                context={"diagnostics": list(transition.blocking_diagnostics)},
            )

        previous_by_episode = {item.episode_id: item for item in active_episodes}
        decisions: list[AdvisoryReviewDecision] = []
        snapshots: list[AdvisoryEpisode] = []
        review_status = REVIEW_STATUS_SUCCEEDED

        def map_active(
            generic: AdvisoryTransitionEpisodeV1,
            evidence: AdvisoryCandidate,
        ) -> AdvisoryEpisode:
            base = previous_by_episode[generic.episode_id]
            return_bps = generic.return_bps
            return replace(
                base,
                current_rank=generic.current_rank,
                current_score=generic.current_score,
                holding_trading_days=generic.holding_trading_days,
                return_bps=return_bps,
                is_win=(return_bps > 0) if return_bps is not None else base.is_win,
                max_runup_bps=generic.max_runup_bps,
                max_drawdown_bps=generic.max_drawdown_bps,
                still_active_mark_price=generic.still_active_mark_price,
                weak_rank_confirm_days=generic.weak_rank_confirm_days,
                evidence_json={**_candidate_evidence(evidence, program), **(generic.evidence or {})},
                updated_at=_utcnow(),
            )

        for decision in transition.decisions:
            if decision.action == TRANSITION_ACTION_WATCH:
                from backend.services.advisory_signal_policy import is_tracking
                if decision.episode is not None and is_tracking(decision.episode):
                    base = previous_by_episode[decision.episode.episode_id]
                    paused = replace(base, status=EPISODE_STATUS_EXITED, return_bps=None, is_win=None,
                        win_rate_inclusion_status=WIN_EXCLUDED, still_active_mark_price=None,
                        weak_rank_confirm_days=decision.episode.weak_rank_confirm_days,
                        evidence_json={**base.evidence_json, **(decision.episode.evidence or {})},
                        price_quality_status=decision.reason_code, updated_at=_utcnow())
                    snapshots.append(paused)
                    decisions.append(self._decision(program, trade_date, paused.symbol, TRANSITION_ACTION_WATCH,
                        decision.reason_code, REVIEW_STATUS_SUCCEEDED, paused, evidence_by_symbol[paused.symbol]))
                elif decision.reason_code in {"MANUAL_BUY_BLACKLIST_ACTIVE", "ST_FORCE_EXIT_CONFIRMED"}:
                    decisions.append(self._decision(program, trade_date, decision.symbol, TRANSITION_ACTION_WATCH,
                        decision.reason_code, REVIEW_STATUS_SUCCEEDED, None, evidence_by_symbol[decision.symbol]))
                # Preserve the older wrapper's treatment of ordinary WATCH rows.
                continue
            evidence = evidence_by_symbol[decision.symbol]
            if decision.action == TRANSITION_ACTION_ENTER:
                generic = decision.episode
                if generic is None or decision.entry_price is None:
                    raise RuntimeConfigInvalidError("shared transition ENTER lacks episode or price")
                episode = AdvisoryEpisode(
                    episode_id=generic.episode_id,
                    program_id=program.program_id,
                    program_version=program.version,
                    symbol=generic.symbol,
                    status=EPISODE_STATUS_ACTIVE,
                    signal_date=trade_date,
                    effective_entry_date=generic.effective_entry_date,
                    entry_price=decision.entry_price,
                    entry_price_basis=program.entry_price_basis,
                    entry_rank=generic.entry_rank,
                    stock_name=evidence.stock_name,
                    entry_score=generic.entry_score,
                    current_rank=generic.current_rank,
                    current_score=generic.current_score,
                    still_active_mark_price=generic.still_active_mark_price,
                    max_runup_bps=generic.max_runup_bps,
                    max_drawdown_bps=generic.max_drawdown_bps,
                    source_run_id=evidence.source_run_id,
                    evidence_json=_candidate_evidence(evidence, program),
                )
                snapshots.append(episode)
                decisions.append(
                    self._decision(
                        program,
                        trade_date,
                        episode.symbol,
                        ACTION_ENTER,
                        ACTION_ENTER,
                        REVIEW_STATUS_SUCCEEDED,
                        episode,
                        evidence,
                        entry_price=decision.entry_price,
                    )
                )
                continue
            if decision.action == TRANSITION_ACTION_WAITING and decision.episode is None:
                review_status = REVIEW_STATUS_WAITING_DATA
                decisions.append(
                    self._decision(
                        program,
                        trade_date,
                        decision.symbol,
                        ACTION_WAITING,
                        decision.reason_code,
                        REVIEW_STATUS_WAITING_DATA,
                        None,
                        evidence,
                    )
                )
                continue
            if decision.episode is None:
                raise RuntimeConfigInvalidError("shared transition active decision lacks an episode")
            mapped = map_active(decision.episode, evidence)
            if decision.action == TRANSITION_ACTION_WAITING:
                if decision.reason_code == REVIEW_REASON_WAITING_PRICE:
                    review_status = REVIEW_STATUS_WAITING_DATA
                if decision.reason_code == EXIT_STOP_LOSS_DEFERRED_T1:
                    mapped = replace(
                        mapped,
                        return_bps=None,
                        is_win=None,
                        win_rate_inclusion_status=WIN_EXCLUDED,
                        price_quality_status=EXIT_STOP_LOSS_DEFERRED_T1,
                    )
                else:
                    mapped = replace(mapped, price_quality_status=REVIEW_REASON_WAITING_PRICE)
                snapshots.append(mapped)
                decisions.append(
                    self._decision(
                        program,
                        trade_date,
                        mapped.symbol,
                        ACTION_WAITING,
                        decision.reason_code,
                        REVIEW_STATUS_WAITING_DATA
                        if decision.reason_code == REVIEW_REASON_WAITING_PRICE
                        else REVIEW_STATUS_SUCCEEDED,
                        mapped,
                        evidence,
                    )
                )
            elif decision.action == TRANSITION_ACTION_EXIT:
                from backend.services.advisory_signal_policy import is_tracking
                if is_tracking(decision.episode):
                    paused = replace(mapped, status=EPISODE_STATUS_EXITED, return_bps=None, is_win=None,
                        exit_signal_date=trade_date, effective_exit_date=execution_trade_date,
                        exit_reason=decision.reason_code, exit_price=None, exit_price_basis=program.exit_price_basis,
                        win_rate_inclusion_status=WIN_EXCLUDED, still_active_mark_price=None,
                        evidence_json={**mapped.evidence_json, **(decision.episode.evidence or {})},
                        price_quality_status=decision.reason_code)
                    snapshots.append(paused)
                    decisions.append(self._decision(program, trade_date, paused.symbol, ACTION_EXIT,
                        decision.reason_code, REVIEW_STATUS_SUCCEEDED, paused, evidence))
                    continue
                if decision.exit_price is None:
                    raise RuntimeConfigInvalidError("shared transition EXIT lacks a price")
                exited = _episode_exited(
                    mapped,
                    trade_date=trade_date,
                    exit_price=decision.exit_price,
                    exit_basis=program.exit_price_basis,
                    exit_reason=decision.reason_code,
                    calendar_provider=self.calendar_provider,
                    effective_exit_date=execution_trade_date,
                )
                if execution_trade_date is not None:
                    exited = replace(exited, evidence_json={**exited.evidence_json, "reference_execution": {
                        "trade_date": execution_trade_date.isoformat(), "price": decision.exit_price,
                        "price_basis": program.exit_price_basis, "execution_evidence_level": "REFERENCE_HYPOTHETICAL",
                    }})
                snapshots.append(exited)
                decisions.append(
                    self._decision(
                        program,
                        trade_date,
                        exited.symbol,
                        ACTION_EXIT,
                        decision.reason_code,
                        REVIEW_STATUS_SUCCEEDED,
                        exited,
                        evidence,
                    )
                )
            elif decision.action == TRANSITION_ACTION_HOLD:
                snapshots.append(mapped)
                decisions.append(
                    self._decision(
                        program,
                        trade_date,
                        mapped.symbol,
                        ACTION_HOLD,
                        decision.reason_code,
                        REVIEW_STATUS_SUCCEEDED,
                        mapped,
                        evidence,
                    )
                )
            else:
                raise RuntimeConfigInvalidError("shared transition returned an unsupported current action")

        if account_decision_receipt is not None:
            native_by_symbol = {item.symbol: item for item in transition.decisions}
            account_evidence = {
                "account_id": account_decision_receipt["snapshot"]["account_id"],
                "snapshot_sha256": account_decision_receipt["snapshot"]["snapshot_sha256"],
                "receipt_sha256": account_decision_receipt["receipt_sha256"],
                "price_basis": "RECOMMENDATION_REFERENCE_NOT_ACCOUNT_COST",
                "execution_evidence_level": "REFERENCE_HYPOTHETICAL_NOT_ACCOUNT_FILL",
            }
            decisions = [replace(item,
                reason_code=native_by_symbol[item.symbol].reason_code,
                rank=None if evidence_by_symbol[item.symbol].component_scores.get("rank_status") == "UNKNOWN_UNSCORED_ACCOUNT_HOLDING" else item.rank,
                evidence_json={**item.evidence_json, "account_decision": account_evidence},
                operation_advice_json={**item.operation_advice_json, "account_decision": account_evidence,
                    "reason_code": native_by_symbol[item.symbol].reason_code,
                    "account_orders": [order for order in account_decision_receipt["plan"]["orders"] if order["symbol"] == item.symbol],
                    "human_label": "按已绑定账户的原始计划跟踪；价格及收益为荐股参考，非账户成交"})
                for item in decisions]
            snapshots = [replace(item, evidence_json={**item.evidence_json, "account_decision": account_evidence})
                         for item in snapshots]
        if manual_buy_blocks:
            decisions = [replace(item,
                evidence_json={**item.evidence_json, "manual_buy_blacklist": manual_buy_blocks[item.symbol]},
                operation_advice_json={**item.operation_advice_json, "manual_buy_blacklist": manual_buy_blocks[item.symbol],
                                       **({"human_label": "个股禁买，暂不进入荐股列表"}
                                          if item.reason_code == "MANUAL_BUY_BLACKLIST_ACTIVE" else {})})
                if item.symbol in manual_buy_blocks else item for item in decisions]
        if st_exit_suggestions:
            decisions = [
                replace(item, evidence_json={**item.evidence_json, "st_force_exit": st_exit_suggestions[item.symbol]},
                        operation_advice_json={**item.operation_advice_json,
                                               "st_force_exit": {"status": "EXIT_RECOMMENDED",
                                                                 "evidence": st_exit_suggestions[item.symbol]},
                                               "human_label": "ST 强退建议，实际成交状态待独立确认"})
                if item.symbol in st_exit_suggestions else item for item in decisions
            ]
        latest = _latest_by_episode_id(snapshots)
        status_program = replace(program, last_review_status=review_status, latest_review_trade_date=trade_date)
        metrics = compute_program_metrics(status_program, latest, now=self._now_provider())
        return AdvisoryReviewResult(
            status_program, trade_date, review_status, decisions, latest, metrics, preview=preview
        )

    @staticmethod
    def _decision(
        program: AdvisoryProgram,
        trade_date: date,
        symbol: str,
        action: str,
        reason_code: str,
        review_status: str,
        episode: AdvisoryEpisode | None,
        evidence: AdvisoryCandidate | None,
        *,
        entry_price: float | None = None,
    ) -> AdvisoryReviewDecision:
        return AdvisoryReviewDecision(
            program_id=program.program_id,
            program_version=program.version,
            trade_date=trade_date,
            symbol=symbol,
            action=action,
            reason_code=reason_code,
            review_status=review_status,
            stock_name=(evidence.stock_name if evidence else None) or (episode.stock_name if episode else None),
            episode_id=episode.episode_id if episode else None,
            rank=evidence.rank if evidence else episode.current_rank if episode else None,
            score=evidence.score if evidence else episode.current_score if episode else None,
            entry_price=entry_price or (episode.entry_price if episode else None),
            exit_price=episode.exit_price if episode else None,
            return_bps=episode.return_bps if episode else None,
            evidence_json=_candidate_evidence(evidence, program)
            if evidence
            else {"review_policy_sha256": program.review_policy_sha256},
            operation_advice_json=_operation_advice(
                action=action,
                reason_code=reason_code,
                trade_date=trade_date,
                price_basis=program.exit_price_basis if action == ACTION_EXIT else program.entry_price_basis,
                effective_trade_date=(
                    episode.effective_exit_date if action == ACTION_EXIT else episode.effective_entry_date
                )
                if episode
                else None,
                rank=evidence.rank if evidence else episode.current_rank if episode else None,
                score=evidence.score if evidence else episode.current_score if episode else None,
                entry_price=entry_price or (episode.entry_price if episode else None),
                exit_price=episode.exit_price if episode else None,
            ),
        )

    def _selection_run_for_review(
        self,
        *,
        program: AdvisoryProgram,
        trade_date: date,
        selection_run_id: str | None,
        data_source: str,
        runtime_config: dict[str, Any],
        advisory_archive_context: dict[str, Any] | None = None,
        before_selection: Callable[[], None] | None = None,
    ) -> SelectionRun:
        runtime_config = {**runtime_config,
            "advisory_recommendation_policy_version": program.recommendation_policy_version}
        if selection_run_id:
            run = self.selection_service.get_run(selection_run_id)
        else:
            package_reader = getattr(self.selection_service, "package_repository", None)
            if len(program.package_ids) == 1 and package_reader is not None:
                from backend.services.strategy_package.r2719_policy import R2719_COMBINATION
                manifest = package_reader.get(program.package_ids[0]).current_manifest()
                if manifest.alpha_combination_policy.method == R2719_COMBINATION:
                    from backend.services.advisory_account_decision.selection import run_account_selection
                    if program.recommendation_policy_version == "advisory_recommendation_signal_v1":
                        active_binding = self.repository.get_active_binding_version(program.program_id)
                        if active_binding is None:
                            raise RuntimeConfigInvalidError("Advisory role recommendations require an active program binding")
                        runtime_config = {**runtime_config,
                            "advisory_strategy_binding_version_id": active_binding.binding_version_id}
                    if before_selection is not None:
                        before_selection()
                    return run_account_selection(package_id=program.package_ids[0], program=program,
                        trade_date=trade_date, data_source=data_source, config=runtime_config,
                        selection_service=self.selection_service)
            mode = _selection_mode_for_package_mode(program.package_mode)
            config = self._review_runtime_config(program, runtime_config)
            if mode == SelectionMode.WEIGHTED_FUSION:
                config["package_weights"] = program.package_weights
            if before_selection is not None:
                before_selection()
            run = self.selection_service.run_packages(
                package_ids=program.package_ids,
                mode=mode,
                trade_date=trade_date,
                data_source=data_source,
                runtime_config=config,
                **({"advisory_archive_context": advisory_archive_context} if advisory_archive_context is not None else {}),
            )
        if run.status != SelectionRunStatus.SUCCEEDED:
            raise InvalidStateTransitionError(
                "selection run must be succeeded for advisory review",
                context={"run_id": run.run_id, "status": run.status.value},
            )
        if sorted(run.package_ids) != sorted(program.package_ids):
            raise RuntimeConfigInvalidError(
                "selection run packages must match advisory program packages", context={"run_id": run.run_id}
            )
        if run.trade_date != trade_date:
            raise RuntimeConfigInvalidError(
                "selection run trade_date must match advisory review trade_date", context={"run_id": run.run_id}
            )
        return run

    @staticmethod
    def _with_advisory_date_context(
        runtime_config: Mapping[str, Any] | None,
        *,
        target_trade_date: date,
        selection_as_of_trade_date: date | None,
    ) -> dict[str, Any]:
        config = deepcopy(dict(runtime_config or {}))
        date_context = dict(config.get("advisory_date_context") or {})
        date_context["target_trade_date"] = target_trade_date.isoformat()
        if selection_as_of_trade_date is not None:
            if selection_as_of_trade_date >= target_trade_date:
                raise RuntimeConfigInvalidError(
                    "selection_as_of_trade_date must be before target_trade_date",
                    context={
                        "target_trade_date": target_trade_date.isoformat(),
                        "selection_as_of_trade_date": selection_as_of_trade_date.isoformat(),
                    },
                )
            config["selection_price_mode"] = SELECTION_PRICE_MODE_DAILY_DB_ONLY
            date_context["selection_as_of_trade_date"] = selection_as_of_trade_date.isoformat()
            artifact_config = deepcopy(
                config.get("selection_artifact_config") or config.get("selection_artifact") or {}
            )
            if not isinstance(artifact_config, dict):
                raise RuntimeConfigInvalidError(
                    "advisory review selection_artifact_config must be an object",
                    context={"selection_artifact_config_type": type(artifact_config).__name__},
                )
            artifact_config["cutoff_date"] = selection_as_of_trade_date.isoformat()
            artifact_config.setdefault("pit_mode", "PREVIOUS_TRADING_DAY_CLOSE")
            artifact_config["cutoff_policy"] = "FIXED_CUTOFF"
            artifact_config["fixed_cutoff"] = True
            config["selection_artifact_config"] = artifact_config
            if "selection_artifact" in config:
                config["selection_artifact"] = artifact_config

            runtime_profile = deepcopy(config.get("runtime_profile") or {})
            if not isinstance(runtime_profile, dict):
                raise RuntimeConfigInvalidError(
                    "advisory review runtime_config.runtime_profile must be an object",
                    context={"runtime_profile_type": type(runtime_profile).__name__},
                )
            tradability = deepcopy(runtime_profile.get("tradability") or {})
            if not isinstance(tradability, dict):
                raise RuntimeConfigInvalidError(
                    "advisory review runtime_config.runtime_profile.tradability must be an object",
                    context={"tradability_type": type(tradability).__name__},
                )
            # Tomorrow's suspend_d is not available after today's close; the
            # target list is generated from the explicit PIT cutoff and later
            # reviews re-check tradability when data exists.
            tradability["exclude_suspended"] = False
            runtime_profile["tradability"] = tradability
            config["runtime_profile"] = runtime_profile
        config["advisory_date_context"] = date_context
        return config

    @staticmethod
    def _review_runtime_config(program: AdvisoryProgram, runtime_config: Mapping[str, Any] | None) -> dict[str, Any]:
        config = deepcopy(dict(runtime_config or {}))
        config["advisory_recommendation_policy_version"] = program.recommendation_policy_version
        display_top_n = int(config.get("display_top_n") or config.get("top_k") or program.target_count)
        requested_top_k = int(config.get("top_k") or display_top_n)
        top_k = max(requested_top_k, int(program.review_policy["rank_exit_threshold"]), program.target_count)
        runtime_profile = deepcopy(config.get("runtime_profile") or {})
        if not isinstance(runtime_profile, dict):
            raise RuntimeConfigInvalidError(
                "advisory review runtime_config.runtime_profile must be an object",
                context={"program_id": program.program_id, "runtime_profile_type": type(runtime_profile).__name__},
            )
        selection_profile = deepcopy(runtime_profile.get("selection") or {})
        if not isinstance(selection_profile, dict):
            raise RuntimeConfigInvalidError(
                "advisory review runtime_profile.selection must be an object",
                context={"program_id": program.program_id, "selection_type": type(selection_profile).__name__},
            )
        selection_profile["top_k"] = max(int(selection_profile.get("top_k") or 0), top_k)
        runtime_profile["selection"] = selection_profile
        runtime_profile.setdefault("tradability", {"exclude_suspended": True})
        _advisory_review_selection_defaults(runtime_profile)
        artifact_config = deepcopy(config.get("selection_artifact_config") or config.get("selection_artifact") or {})
        if not isinstance(artifact_config, dict):
            raise RuntimeConfigInvalidError(
                "advisory review selection_artifact_config must be an object",
                context={
                    "program_id": program.program_id,
                    "selection_artifact_config_type": type(artifact_config).__name__,
                },
            )
        artifact_config.setdefault("auto_generate", True)
        artifact_config.setdefault("inference_backend", "wsl")
        artifact_config.setdefault("pit_mode", "PREVIOUS_TRADING_DAY_CLOSE")
        config["top_k"] = top_k
        config["display_top_n"] = display_top_n
        config["st_pit_authoritative"] = bool(config.get("st_pit_authoritative", True))
        config["runtime_profile"] = runtime_profile
        config["selection_artifact_config"] = artifact_config
        return config

    @staticmethod
    def _normalize_universe_selection(value: Mapping[str, Any] | None) -> dict[str, Any]:
        try:
            return normalize_advisory_universe_selection(value)
        except AdvisoryUniverseContractError as exc:
            raise RuntimeConfigInvalidError(
                str(exc),
                context={"reason_code": exc.reason_code, **exc.context},
            ) from exc

    def _runtime_config_for_binding(
        self,
        binding: AdvisoryStrategyBindingVersion,
        override: Mapping[str, Any] | None,
        *,
        manual_review: bool = False,
    ) -> dict[str, Any]:
        base = deepcopy(binding.runtime_config_json)
        bound_selection = self._normalize_universe_selection(base.get("universe_selection"))
        requested = deepcopy(dict(override or {}))
        if "universe_selection" in requested:
            requested_selection = self._normalize_universe_selection(requested.get("universe_selection"))
            if requested_selection != bound_selection:
                raise RuntimeConfigInvalidError(
                    "advisory review universe_selection must match the active binding",
                    context={
                        "reason_code": REASON_ADVISORY_UNIVERSE_BINDING_MISMATCH,
                        "binding_version_id": binding.binding_version_id,
                        "bound_universe_selection": bound_selection,
                        "requested_universe_selection": requested_selection,
                    },
                )
        versioned_controls = base.get("selection_controls_version") == SELECTION_CONTROLS_VERSION
        if manual_review or versioned_controls:
            requested_profile = requested.get("runtime_profile")
            requested = strip_selection_controls(requested)
            if isinstance(requested_profile, Mapping) and not versioned_controls:
                bound_profile = base.get("runtime_profile")
                bound_hmm = bound_profile.get("hmm") if isinstance(bound_profile, Mapping) else None
                requested_hmm = requested_profile.get("hmm")
                if (
                    isinstance(bound_hmm, Mapping) and bound_hmm.get("enabled") is False
                    and isinstance(requested_hmm, Mapping) and "enabled" not in requested_hmm
                ):
                    # Legacy reviews may supply metadata for a disabled HMM.
                    requested["runtime_profile"]["hmm"] = dict(requested_hmm)
            requested.pop("selection_controls_version", None)
            for package_id in binding.package_ids:
                if not isinstance(requested.get(package_id), Mapping):
                    continue
                package_override = strip_selection_controls(requested[package_id])
                if manual_review and not versioned_controls and isinstance(package_override.get("runtime_profile"), dict):
                    bound_package = base.get(package_id)
                    if not isinstance(bound_package, Mapping) or "runtime_profile" not in bound_package:
                        # A new package-level profile replaces the inherited global profile at selection time.
                        package_profile = deepcopy(dict(base.get("runtime_profile") or {}))
                        _advisory_review_selection_defaults(package_profile)
                        package_override["runtime_profile"] = _deep_merge_dicts(
                            package_profile, package_override["runtime_profile"]
                        )
                requested[package_id] = package_override
        merged = _deep_merge_dicts(base, requested)
        merged["universe_selection"] = bound_selection
        if versioned_controls:
            _pin_package_selection_controls(merged, binding.package_ids)
        return merged

    @staticmethod
    def _universe_as_of_trade_date(
        *,
        target_trade_date: date,
        runtime_config: Mapping[str, Any],
    ) -> date:
        context = runtime_config.get("advisory_date_context")
        if context is None:
            return target_trade_date
        if not isinstance(context, Mapping):
            raise RuntimeConfigInvalidError(
                "advisory_date_context must be an object",
                context={"advisory_date_context_type": type(context).__name__},
            )
        raw_target = context.get("target_trade_date")
        if raw_target is not None and str(raw_target) != target_trade_date.isoformat():
            raise RuntimeConfigInvalidError(
                "advisory_date_context target_trade_date must match review trade_date",
                context={
                    "target_trade_date": target_trade_date.isoformat(),
                    "context_target_trade_date": str(raw_target),
                },
            )
        raw_as_of = context.get("selection_as_of_trade_date")
        if raw_as_of is None:
            return target_trade_date
        try:
            resolved = date.fromisoformat(str(raw_as_of))
        except ValueError as exc:
            raise RuntimeConfigInvalidError(
                "advisory selection_as_of_trade_date must use YYYY-MM-DD",
                context={"selection_as_of_trade_date": str(raw_as_of)},
            ) from exc
        if resolved >= target_trade_date:
            raise RuntimeConfigInvalidError(
                "advisory selection_as_of_trade_date must be before target_trade_date",
                context={
                    "selection_as_of_trade_date": resolved.isoformat(),
                    "target_trade_date": target_trade_date.isoformat(),
                },
            )
        return resolved

    def _filter_candidates_for_universe(
        self,
        candidates: list[AdvisoryCandidate],
        *,
        trade_date: date,
        runtime_config: Mapping[str, Any] | None,
    ) -> tuple[list[AdvisoryCandidate], dict[str, Any]]:
        config = deepcopy(dict(runtime_config or {}))
        universe_as_of_trade_date = self._universe_as_of_trade_date(
            target_trade_date=trade_date,
            runtime_config=config,
        )
        selection = self._normalize_universe_selection(config.get("universe_selection"))
        config["universe_selection"] = selection
        if selection["mode"] == "stock_universe":
            config["advisory_universe_receipt"] = build_universe_admission_receipt(
                selection=selection,
                trade_date=trade_date,
                universe_as_of_trade_date=universe_as_of_trade_date,
                input_count=len(candidates),
                output_count=len(candidates),
                membership_revision="selection_runtime_canonical_pit",
                symbol_set_sha256=None,
            )
            return candidates, config
        try:
            snapshot = self.universe_resolver.resolve(selection, universe_as_of_trade_date)
        except AdvisoryUniverseContractError as exc:
            raise DataUnavailableError(
                str(exc),
                context={"reason_code": exc.reason_code, **exc.context},
            ) from exc
        filtered: list[AdvisoryCandidate] = []
        for candidate in candidates:
            if candidate.symbol not in snapshot.eligible_symbols:
                continue
            component_scores = deepcopy(candidate.component_scores)
            component_scores["advisory_universe_admission"] = {
                "original_selection_rank": candidate.rank,
                "source_pool_ids": list(snapshot.source_pool_ids_by_symbol.get(candidate.symbol, ())),
            }
            filtered.append(
                replace(
                    candidate,
                    rank=len(filtered) + 1,
                    component_scores=component_scores,
                )
            )
        config["advisory_universe_receipt"] = build_universe_admission_receipt(
            selection=selection,
            trade_date=trade_date,
            universe_as_of_trade_date=universe_as_of_trade_date,
            input_count=len(candidates),
            output_count=len(filtered),
            membership_revision=snapshot.membership_revision,
            symbol_set_sha256=snapshot.symbol_set_sha256,
            pit_source=snapshot.pit_source,
            pit_universe_key=snapshot.pit_universe_key,
            pit_rule_version=snapshot.pit_rule_version,
            pit_revision=snapshot.pit_revision,
        )
        return filtered, config

    def apply_universe_admission(
        self,
        candidates: list[AdvisoryCandidate],
        *,
        trade_date: date,
        runtime_config: Mapping[str, Any] | None,
    ) -> tuple[list[AdvisoryCandidate], dict[str, Any]]:
        """Apply the active Advisory universe at the shared pre-ranking boundary."""

        return self._filter_candidates_for_universe(
            candidates,
            trade_date=trade_date,
            runtime_config=runtime_config,
        )

    def _validated_config(
        self,
        *,
        program_name: str,
        package_mode: str,
        package_ids: list[str],
        target_count: int,
        package_weights: Mapping[str, Any] | None,
        review_policy: Mapping[str, Any] | None,
        entry_price_basis: str,
        exit_price_basis: str,
        review_schedule: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        name = str(program_name or "").strip()
        if not name:
            raise RuntimeConfigInvalidError("advisory program_name is required")
        mode = str(package_mode or "").strip()
        clean_package_ids = [str(item).strip() for item in package_ids if str(item).strip()]
        if len(clean_package_ids) != len(set(clean_package_ids)):
            raise RuntimeConfigInvalidError("advisory package_ids must be unique")
        self._require_native_package_config(
            package_mode=mode,
            package_ids=clean_package_ids,
            operation="validate_config",
        )
        if target_count <= 0 or target_count > 100:
            raise RuntimeConfigInvalidError(
                "advisory target_count must be between 1 and 100", context={"target_count": target_count}
            )
        weights = self._normalize_weights(clean_package_ids, package_weights)
        policy = self._normalize_review_policy(review_policy, target_count=target_count)
        entry_basis = self._normalize_price_basis(entry_price_basis)
        exit_basis = self._normalize_price_basis(exit_price_basis)
        fusion_method = (
            "weighted_rank_fusion"
            if mode in {PACKAGE_MODE_FUSION, PACKAGE_MODE_WEIGHTED_RANK_FUSION}
            else mode
            if mode in {PACKAGE_MODE_UNION, PACKAGE_MODE_INTERSECTION}
            else None
        )
        fusion_sha = (
            _canonical_sha256({"method": fusion_method, "package_ids": clean_package_ids, "package_weights": weights})
            if fusion_method
            else None
        )
        return {
            "program_name": name,
            "package_mode": mode,
            "package_ids": clean_package_ids,
            "target_count": target_count,
            "package_weights": weights,
            "fusion_method": fusion_method,
            "package_set_hash": _canonical_sha256({"package_mode": mode, "package_ids": clean_package_ids}),
            "fusion_policy_sha256": fusion_sha,
            "review_policy": policy,
            "review_policy_sha256": _canonical_sha256(policy),
            "entry_price_basis": entry_basis,
            "exit_price_basis": exit_basis,
            "review_schedule": dict(review_schedule or {"frequency": "daily_after_close"}),
        }

    @staticmethod
    def _require_native_package_config(
        *,
        package_mode: str,
        package_ids: Iterable[str],
        operation: str,
    ) -> None:
        clean_ids = [str(item).strip() for item in package_ids if str(item).strip()]
        if package_mode == PACKAGE_MODE_SINGLE and len(clean_ids) == 1:
            return
        raise UnsupportedFeatureError(
            "advisory manual multi-package mode is retired; select one single-alpha package or one native multi-alpha parent package",
            context={
                "reason_code": REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED,
                "operation": operation,
                "package_mode": package_mode,
                "package_ids": clean_ids,
                "required_package_mode": PACKAGE_MODE_SINGLE,
                "required_package_count": 1,
            },
        )

    @staticmethod
    def _require_exit_observation_depth(
        *,
        program: AdvisoryProgram,
        candidates: list[AdvisoryCandidate],
        active_episodes: list[AdvisoryEpisode],
    ) -> None:
        if not active_episodes:
            return
        candidate_symbols = {row.symbol for row in candidates}
        missing_symbols = sorted({row.symbol for row in active_episodes} - candidate_symbols)
        if not missing_symbols:
            return
        observed_max_rank = max((row.rank for row in candidates), default=0)
        required_rank = int(program.review_policy["rank_exit_threshold"])
        if observed_max_rank >= required_rank:
            return
        raise DataUnavailableError(
            "advisory selection evidence is too shallow to evaluate holdings missing from the current candidates",
            context={
                "reason_code": REASON_ADVISORY_EXIT_OBSERVATION_DEPTH_INSUFFICIENT,
                "program_id": program.program_id,
                "required_rank_exit_threshold": required_rank,
                "observed_max_rank": observed_max_rank,
                "candidate_count": len(candidates),
                "missing_active_symbols": missing_symbols,
            },
        )

    @staticmethod
    def _normalize_weights(package_ids: list[str], raw: Mapping[str, Any] | None) -> dict[str, float]:
        values = dict(raw or {package_id: 1.0 for package_id in package_ids})
        if set(values) != set(package_ids):
            raise RuntimeConfigInvalidError(
                "advisory package_weights must match package_ids exactly",
                context={"package_ids": package_ids, "weight_keys": sorted(values)},
            )
        out: dict[str, float] = {}
        for package_id in package_ids:
            value = _optional_float(values[package_id])
            if value is None or value <= 0:
                raise RuntimeConfigInvalidError(
                    "advisory package weight must be positive", context={"package_id": package_id}
                )
            out[package_id] = value
        return out

    @staticmethod
    def _normalize_review_policy(raw: Mapping[str, Any] | None, *, target_count: int) -> dict[str, Any]:
        return normalize_advisory_review_policy(raw, target_count=target_count)

    @staticmethod
    def _normalize_price_basis(value: str) -> str:
        text = str(value or "").strip()
        if text not in SUPPORTED_PRICE_BASIS:
            raise RuntimeConfigInvalidError(
                "unsupported advisory price basis",
                context={"price_basis": value, "supported": sorted(SUPPORTED_PRICE_BASIS)},
            )
        return text

    @staticmethod
    def _normalize_status(value: str) -> str:
        text = str(value or "").strip().upper()
        allowed = {
            PROGRAM_STATUS_DRAFT,
            PROGRAM_STATUS_ENABLED,
            PROGRAM_STATUS_PAUSED,
            PROGRAM_STATUS_REVIEWING,
            PROGRAM_STATUS_WAITING_DATA,
            PROGRAM_STATUS_REVIEW_FAILED,
            PROGRAM_STATUS_ARCHIVED,
        }
        if text not in allowed:
            raise RuntimeConfigInvalidError("unsupported advisory program status", context={"status": value})
        return text

    def _with_status(self, program: AdvisoryProgram, status: str) -> AdvisoryProgram:
        target = self._normalize_status(status)
        if program.status == PROGRAM_STATUS_ARCHIVED and target != PROGRAM_STATUS_ARCHIVED:
            raise InvalidStateTransitionError(
                "archived advisory program cannot be reactivated", context={"program_id": program.program_id}
            )
        if target == PROGRAM_STATUS_REVIEWING:
            raise RuntimeConfigInvalidError("use run_review for REVIEWING state")
        enabled_since = program.enabled_since
        if target == PROGRAM_STATUS_ENABLED and enabled_since is None:
            enabled_since = _utcnow()
        return replace(program, status=target, enabled_since=enabled_since, updated_at=_utcnow())

    @staticmethod
    def _leaderboard_key(sort_by: str) -> Any:
        desc = {
            "win_rate": "win_rate",
            "all_episode_win_rate": "win_rate",
            "avg_return_bps": "avg_return_bps",
            "median_return_bps": "median_return_bps",
            "entered_episode_count": "entered_episode_count",
        }
        asc = {"enabled_since": "enabled_since", "max_drawdown_bps": "max_drawdown_bps"}
        if sort_by in asc:
            field_name = asc[sort_by]
            return lambda row: (_sort_none_last(row.get(field_name)), row["program_id"])
        field_name = desc.get(sort_by, "win_rate")
        return lambda row: (-_sort_number(row.get(field_name)), row["program_id"])


def candidates_from_selection_run(run: SelectionRun) -> list[AdvisoryCandidate]:
    return [
        AdvisoryCandidate(
            symbol=item.symbol,
            rank=item.rank,
            score=item.score,
            reference_price=item.reference_price,
            signal_close=item.previous_close,
            next_open_executable=item.selection_entry_price,
            next_close=item.current_price,
            component_scores=dict(item.component_scores or {}),
            stock_name=item.stock_name,
            source_run_id=run.run_id,
            selection_entry_price_time=item.selection_entry_price_time,
            reference_price_trade_date=_candidate_reference_trade_date_from_selection(
                item, run.trade_date, runtime_config=run.runtime_config
            ),
        )
        for item in run.aggregate_results
    ]


def _candidate_reference_trade_date_from_selection(
    item: Any, fallback: date, *, runtime_config: Mapping[str, Any] | None = None
) -> date:
    display = (getattr(item, "component_scores", None) or {}).get("selection_result_display")
    display = display if isinstance(display, dict) else {}
    point_in_time = (runtime_config or {}).get("point_in_time_context")
    point_in_time = point_in_time if isinstance(point_in_time, dict) else {}
    for raw in (
        display.get("reference_price_trade_date"),
        (getattr(item, "component_scores", None) or {}).get("reference_price_trade_date"),
        point_in_time.get("reference_price_trade_date"),
        point_in_time.get("cutoff_date"),
        getattr(item, "selection_entry_price_time", None),
        display.get("selection_entry_price_time"),
    ):
        parsed = _date_from_candidate_time(raw)
        if parsed is not None:
            return parsed
    return fallback


def compute_program_metrics(
    program: AdvisoryProgram, episodes: Iterable[AdvisoryEpisode], *, now: datetime | None = None,
    cost: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return performance_metrics(program_to_dict(program), [episode_to_dict(row) for row in episodes], now=now or _utcnow(), cost=cost)


def program_to_dict(program: AdvisoryProgram) -> dict[str, Any]:
    return _json_ready(asdict(program))


def episode_to_dict(episode: AdvisoryEpisode) -> dict[str, Any]:
    return _json_ready(asdict(episode))


def binding_to_dict(binding: AdvisoryStrategyBindingVersion) -> dict[str, Any]:
    payload = _json_ready(asdict(binding))
    try:
        payload["universe_selection"] = normalize_advisory_universe_selection(
            binding.runtime_config_json.get("universe_selection")
        )
    except AdvisoryUniverseContractError as exc:
        raise RuntimeConfigInvalidError(
            str(exc),
            context={"reason_code": exc.reason_code, **exc.context},
        ) from exc
    payload["binding_interval_semantics"] = BINDING_INTERVAL_SEMANTICS
    payload["binding_payload_hash"] = hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return payload


def list_version_to_dict(list_version: AdvisoryRecommendationListVersion) -> dict[str, Any]:
    payload = _json_ready(asdict(list_version))
    context = _list_version_advisory_date_context(list_version)
    payload["target_trade_date"] = context["target_trade_date"] or list_version.trade_date.isoformat()
    payload["selection_as_of_trade_date"] = context["selection_as_of_trade_date"]
    return payload


def list_item_to_dict(item: AdvisoryRecommendationListItem) -> dict[str, Any]:
    return _json_ready(asdict(item))


def decision_to_dict(decision: AdvisoryReviewDecision) -> dict[str, Any]:
    return _json_ready(asdict(decision))


def review_result_to_dict(result: AdvisoryReviewResult) -> dict[str, Any]:
    return {
        "program": program_to_dict(result.program),
        "trade_date": result.trade_date.isoformat(),
        "review_status": result.review_status,
        "decisions": [decision_to_dict(row) for row in result.decisions],
        "active_pool": [episode_to_dict(row) for row in result.active_pool],
        "metrics": _json_ready(result.metrics),
        "preview": result.preview,
        "binding_version_id": result.binding_version_id,
        "review_run_id": result.review_run_id,
        "list_version_id": result.list_version_id,
        "change_summary": _json_ready(result.change_summary),
        "list_items": [list_item_to_dict(row) for row in result.list_items],
    }


def _list_version_advisory_date_context(list_version: AdvisoryRecommendationListVersion) -> dict[str, str | None]:
    summary = dict(list_version.summary_json or {})
    context = dict(summary.get("advisory_date_context") or {})
    target = context.get("target_trade_date") or summary.get("target_trade_date")
    selection_as_of = context.get("selection_as_of_trade_date") or summary.get("selection_as_of_trade_date")
    return {
        "target_trade_date": str(target) if target else None,
        "selection_as_of_trade_date": str(selection_as_of) if selection_as_of else None,
    }


def _candidate_from_mapping(row: Mapping[str, Any]) -> AdvisoryCandidate:
    symbol = str(row.get("symbol") or row.get("code") or "").strip().upper()
    if not symbol:
        raise RuntimeConfigInvalidError("advisory candidate symbol is required")
    rank = _optional_int(row.get("rank"))
    if rank is None or rank <= 0:
        raise RuntimeConfigInvalidError(
            "advisory candidate rank must be positive", context={"symbol": symbol, "rank": row.get("rank")}
        )
    return AdvisoryCandidate(
        symbol=symbol,
        rank=rank,
        score=_optional_float(row.get("score")),
        reference_price=_optional_float(row.get("reference_price")),
        signal_close=_optional_float(row.get("signal_close")),
        next_open_executable=_optional_float(row.get("next_open_executable")),
        next_close=_optional_float(row.get("next_close")),
        component_scores=dict(row.get("component_scores") or row.get("fusion_evidence") or {}),
        stock_name=row.get("stock_name"),
        source_run_id=row.get("source_run_id"),
        selection_entry_price_time=row.get("selection_entry_price_time"),
        reference_price_trade_date=_candidate_reference_trade_date_from_mapping(row),
    )


def _candidate_reference_trade_date_from_mapping(row: Mapping[str, Any]) -> date | None:
    component_scores = row.get("component_scores") or row.get("fusion_evidence") or {}
    display = component_scores.get("selection_result_display") if isinstance(component_scores, dict) else None
    display = display if isinstance(display, dict) else {}
    for raw in (
        row.get("reference_price_trade_date"),
        display.get("reference_price_trade_date"),
        component_scores.get("reference_price_trade_date") if isinstance(component_scores, dict) else None,
        row.get("selection_entry_price_time"),
        display.get("selection_entry_price_time"),
    ):
        parsed = _date_from_candidate_time(raw)
        if parsed is not None:
            return parsed
    return None


def _market_from_mapping(symbol: str, row: Mapping[str, Any], *, trade_date: date) -> AdvisoryMarketMark:
    return AdvisoryMarketMark(
        symbol=str(row.get("symbol") or symbol).strip().upper(),
        trade_date=date.fromisoformat(str(row["trade_date"])) if row.get("trade_date") else trade_date,
        mark_price=_optional_float(row.get("mark_price") or row.get("current_price")),
        signal_close=_optional_float(row.get("signal_close")),
        next_open_executable=_optional_float(row.get("next_open_executable")),
        next_close=_optional_float(row.get("next_close")),
        suspended=bool(row.get("suspended", False)),
        price_quality_status=str(row.get("price_quality_status") or "OK"),
    )


def _candidate_evidence(candidate: AdvisoryCandidate | None, program: AdvisoryProgram) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "program_id": program.program_id,
        "program_version": program.version,
        "review_policy_sha256": program.review_policy_sha256,
        "price_basis": program.entry_price_basis,
        "package_mode": program.package_mode,
        "package_ids": program.package_ids,
        "fusion_policy_sha256": program.fusion_policy_sha256,
    }
    if candidate is not None:
        payload.update(
            {
                "symbol": candidate.symbol,
                "rank": candidate.rank,
                "score": candidate.score,
                "stock_name": candidate.stock_name,
                "source_run_id": candidate.source_run_id,
                "selection_entry_price_time": candidate.selection_entry_price_time,
                "reference_price_trade_date": candidate.reference_price_trade_date.isoformat()
                if candidate.reference_price_trade_date
                else None,
                "component_scores": deepcopy(candidate.component_scores),
            }
        )
    return payload


def _display_stock_name(row: Mapping[str, Any]) -> str | None:
    for key in ("stock_name", "symbol_name"):
        value = row.get(key)
        if value:
            return str(value)
    metadata = row.get("metadata")
    if isinstance(metadata, dict):
        for key in ("stock_name", "symbol_name"):
            value = metadata.get(key)
            if value:
                return str(value)
    evidence = (
        row.get("evidence_json")
        or row.get("evidence")
        or row.get("component_scores_json")
        or row.get("component_scores")
    )
    if isinstance(evidence, dict):
        for key in ("stock_name", "symbol_name"):
            value = evidence.get(key)
            if value:
                return str(value)
        display = evidence.get("selection_result_display")
        if isinstance(display, dict):
            for key in ("stock_name", "symbol_name"):
                value = display.get(key)
                if value:
                    return str(value)
    return None


def _episode_with_mark(
    episode: AdvisoryEpisode, *, evidence: AdvisoryCandidate, price: float, program: AdvisoryProgram
) -> AdvisoryEpisode:
    return_bps = (float(price) / episode.entry_price - 1.0) * 10000.0
    weak_days = (
        episode.weak_rank_confirm_days + 1 if evidence.rank > int(program.review_policy["rank_exit_threshold"]) else 0
    )
    return replace(
        episode,
        current_rank=evidence.rank,
        current_score=evidence.score,
        holding_trading_days=episode.holding_trading_days + 1,
        return_bps=return_bps,
        is_win=return_bps > 0,
        max_runup_bps=max(_coalesce_float(episode.max_runup_bps, return_bps), return_bps),
        max_drawdown_bps=min(_coalesce_float(episode.max_drawdown_bps, return_bps), return_bps),
        still_active_mark_price=price,
        weak_rank_confirm_days=weak_days,
        evidence_json=_candidate_evidence(evidence, program),
        updated_at=_utcnow(),
    )


def _episode_with_metric_mark(
    episode: AdvisoryEpisode, mark: AdvisoryMetricMarketMark, *, program: AdvisoryProgram
) -> AdvisoryEpisode:
    return_bps = (float(mark.mark_price) / episode.entry_price - 1.0) * 10000.0
    runup_bps = return_bps
    drawdown_bps = return_bps
    if mark.max_price is not None and mark.max_price > 0:
        runup_bps = (float(mark.max_price) / episode.entry_price - 1.0) * 10000.0
    if mark.min_price is not None and mark.min_price > 0:
        drawdown_bps = (float(mark.min_price) / episode.entry_price - 1.0) * 10000.0
    exit_reason = _metric_exit_reason(
        return_bps=return_bps,
        max_runup_bps=max(_coalesce_float(episode.max_runup_bps, runup_bps), runup_bps),
        holding_days=max(int(episode.holding_trading_days or 0), int(mark.observation_count or 0)),
        program=program,
    )
    return replace(
        episode,
        holding_trading_days=max(int(episode.holding_trading_days or 0), int(mark.observation_count or 0)),
        return_bps=return_bps,
        is_win=return_bps > 0,
        win_rate_inclusion_status=WIN_OPEN_MARK,
        max_runup_bps=max(_coalesce_float(episode.max_runup_bps, runup_bps), runup_bps),
        max_drawdown_bps=min(_coalesce_float(episode.max_drawdown_bps, drawdown_bps), drawdown_bps),
        still_active_mark_price=mark.mark_price,
        price_quality_status="OPEN_MARK_TO_MARKET",
        evidence_json={
            **deepcopy(episode.evidence_json),
            "open_mark_to_market": {
                "trade_date": mark.trade_date.isoformat(),
                "mark_price": mark.mark_price,
                "observation_count": mark.observation_count,
                "metric_exit_reason": exit_reason,
            },
        },
    )


def _metric_exit_reason(
    *,
    return_bps: float,
    max_runup_bps: float,
    holding_days: int,
    program: AdvisoryProgram,
) -> str | None:
    policy = program.review_policy
    if int(policy["stop_loss_bps"]) > 0 and return_bps <= -int(policy["stop_loss_bps"]):
        return EXIT_STOP_LOSS
    if int(policy["time_stop_days"]) > 0 and holding_days >= int(policy["time_stop_days"]):
        return EXIT_TIME_STOP
    take_bps = int(policy["take_profit_bps"])
    trailing_bps = int(policy["trailing_stop_bps"])
    if take_bps > 0:
        if str(policy.get("take_profit_mode") or "trailing") == "fixed" and return_bps >= take_bps:
            return EXIT_TAKE_PROFIT
        if max_runup_bps >= take_bps and trailing_bps > 0 and return_bps <= max_runup_bps - trailing_bps:
            return EXIT_TRAILING_TAKE_PROFIT
    return None


def _not_in_current_topk_candidate(
    episode: AdvisoryEpisode,
    *,
    rank: int,
    trade_date: date,
    candidate_count: int,
) -> AdvisoryCandidate:
    component_scores = {
        **deepcopy(episode.evidence_json.get("component_scores") or {}),
        "active_holding_review": {
            "reason_code": REVIEW_REASON_NOT_IN_CURRENT_TOPK,
            "trade_date": trade_date.isoformat(),
            "candidate_count": candidate_count,
            "previous_rank": episode.current_rank,
            "previous_score": episode.current_score,
        },
    }
    return AdvisoryCandidate(
        symbol=episode.symbol,
        rank=rank,
        score=episode.current_score,
        reference_price=episode.still_active_mark_price or episode.entry_price,
        stock_name=episode.stock_name,
        source_run_id=episode.source_run_id,
        component_scores=component_scores,
    )


def _not_in_current_topk_rank(candidates: list[AdvisoryCandidate]) -> int:
    observed_max_rank = max((row.rank for row in candidates), default=0)
    return observed_max_rank + 1


def _hold_reason(evidence: AdvisoryCandidate) -> str:
    if _candidate_reason_code(evidence) == REVIEW_REASON_NOT_IN_CURRENT_TOPK:
        return REVIEW_REASON_NOT_IN_CURRENT_TOPK
    return EXIT_NONE


def _candidate_reason_code(candidate: AdvisoryCandidate | None) -> str | None:
    component_scores = candidate.component_scores if candidate else None
    if not isinstance(component_scores, dict):
        return None
    active_review = component_scores.get("active_holding_review")
    if isinstance(active_review, dict) and active_review.get("reason_code"):
        return str(active_review["reason_code"])
    return None


def _exit_reason(episode: AdvisoryEpisode, *, evidence: AdvisoryCandidate, program: AdvisoryProgram) -> str | None:
    policy = program.review_policy
    return_bps = episode.return_bps
    if return_bps is None:
        return None
    if int(policy["stop_loss_bps"]) > 0 and return_bps <= -int(policy["stop_loss_bps"]):
        return EXIT_STOP_LOSS
    if int(policy["time_stop_days"]) > 0 and episode.holding_trading_days >= int(policy["time_stop_days"]):
        return EXIT_TIME_STOP
    if evidence.rank > int(policy["rank_exit_threshold"]):
        return EXIT_ALPHA_RANK_DROP
    take_bps = int(policy["take_profit_bps"])
    trailing_bps = int(policy["trailing_stop_bps"])
    if take_bps > 0:
        if str(policy.get("take_profit_mode") or "trailing") == "fixed" and return_bps >= take_bps:
            return EXIT_TAKE_PROFIT
        if (
            (episode.max_runup_bps or 0) >= take_bps
            and trailing_bps > 0
            and return_bps <= float(episode.max_runup_bps or 0) - trailing_bps
        ):
            return EXIT_TRAILING_TAKE_PROFIT
    return None


def _li_price(value: Any) -> float | None:
    parsed = _optional_float(value)
    if parsed is None or parsed <= 0:
        return None
    return parsed / MARKET_PRICE_UNIT_DIVISOR


def _forward_episode_id(*, program_id: str, target_trade_date: date, symbol: str) -> str:
    payload = "\x1f".join((program_id, target_trade_date.isoformat(), symbol.strip().upper()))
    return f"advep_{hashlib.sha256(payload.encode('utf-8')).hexdigest()[:32]}"


def _episode_exited(
    episode: AdvisoryEpisode,
    *,
    trade_date: date,
    exit_price: float,
    exit_basis: str,
    exit_reason: str,
    calendar_provider: AdvisoryTradingCalendarProvider | Any | None = None,
    effective_exit_date: date | None = None,
) -> AdvisoryEpisode:
    return_bps = (float(exit_price) / episode.entry_price - 1.0) * 10000.0
    return replace(
        episode,
        status=EPISODE_STATUS_EXITED,
        exit_signal_date=trade_date,
        effective_exit_date=effective_exit_date or _effective_date(trade_date, exit_basis, calendar_provider=calendar_provider),
        exit_price=exit_price,
        exit_price_basis=exit_basis,
        exit_reason=exit_reason,
        return_bps=return_bps,
        is_win=return_bps > 0,
        still_active_mark_price=None,
        updated_at=_utcnow(),
    )


def _price_for_basis(mark: AdvisoryMarketMark | None, candidate: AdvisoryCandidate | None, basis: str) -> float | None:
    if basis == PRICE_BASIS_NEXT_OPEN:
        values = [getattr(mark, "next_open_executable", None), getattr(candidate, "next_open_executable", None)]
    elif basis == PRICE_BASIS_SIGNAL_CLOSE:
        values = [
            getattr(mark, "signal_close", None),
            getattr(candidate, "signal_close", None),
            getattr(candidate, "reference_price", None),
            getattr(mark, "mark_price", None),
        ]
    else:
        values = [
            getattr(mark, "next_close", None),
            getattr(candidate, "next_close", None),
            getattr(mark, "mark_price", None),
            getattr(candidate, "reference_price", None),
        ]
    if mark is not None and mark.suspended:
        return None
    for value in values:
        parsed = _optional_float(value)
        if parsed is not None and parsed > 0:
            return parsed
    return None


def _effective_date(
    signal_date: date,
    basis: str,
    *,
    candidate: AdvisoryCandidate | None = None,
    calendar_provider: AdvisoryTradingCalendarProvider | Any | None = None,
) -> date:
    if basis == PRICE_BASIS_SIGNAL_CLOSE:
        return signal_date
    anchor = _candidate_reference_date(candidate) or signal_date
    if calendar_provider is not None:
        next_day = getattr(calendar_provider, "next_trading_day", None)
        if callable(next_day):
            return next_day(anchor, inclusive=False)
    return anchor + timedelta(days=1)


def _candidate_reference_date(candidate: AdvisoryCandidate | None) -> date | None:
    if candidate is None:
        return None
    if candidate.reference_price_trade_date is not None:
        return candidate.reference_price_trade_date
    return _date_from_candidate_time(candidate.selection_entry_price_time)


def _date_from_candidate_time(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, date):
        return value
    text = str(value)
    if len(text) >= 10:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    return None


def _latest_by_episode_id(rows: Iterable[AdvisoryEpisode]) -> list[AdvisoryEpisode]:
    latest: dict[str, AdvisoryEpisode] = {}
    for row in rows:
        current = latest.get(row.episode_id)
        if current is None or row.updated_at >= current.updated_at:
            latest[row.episode_id] = row
    return sorted(
        latest.values(),
        key=lambda row: (row.status != EPISODE_STATUS_ACTIVE, row.entry_rank, row.symbol, row.episode_id),
    )


def _selection_mode_for_package_mode(package_mode: str) -> SelectionMode:
    if package_mode == PACKAGE_MODE_SINGLE:
        return SelectionMode.SINGLE_PACKAGE
    if package_mode in {PACKAGE_MODE_FUSION, PACKAGE_MODE_WEIGHTED_RANK_FUSION}:
        return SelectionMode.WEIGHTED_FUSION
    if package_mode == PACKAGE_MODE_UNION:
        return SelectionMode.UNION
    if package_mode == PACKAGE_MODE_INTERSECTION:
        return SelectionMode.INTERSECTION
    raise RuntimeConfigInvalidError("unsupported advisory package_mode", context={"package_mode": package_mode})


def _binding_from_program(
    program: AdvisoryProgram,
    *,
    activation_status: str = BINDING_STATUS_ACTIVE,
    activation_reason: str | None = None,
    source_replay_run_id: str | None = None,
    created_by: str | None = None,
    effective_from_trade_date: date | None = None,
    runtime_config_json: dict[str, Any] | None = None,
) -> AdvisoryStrategyBindingVersion:
    return AdvisoryStrategyBindingVersion(
        binding_version_id=f"advb_{uuid4().hex}",
        program_id=program.program_id,
        program_version=program.version,
        package_mode=program.package_mode,
        package_ids=list(program.package_ids),
        package_weights=dict(program.package_weights),
        fusion_method=program.fusion_method,
        package_set_hash=program.package_set_hash,
        fusion_policy_sha256=program.fusion_policy_sha256,
        runtime_config_json=deepcopy(runtime_config_json or {}),
        effective_from_trade_date=effective_from_trade_date,
        activation_status=activation_status,
        activation_reason=activation_reason,
        source_replay_run_id=source_replay_run_id,
        created_by=created_by,
        activated_at=_utcnow() if activation_status == BINDING_STATUS_ACTIVE else None,
    )


def _program_with_binding(program: AdvisoryProgram, binding: AdvisoryStrategyBindingVersion) -> AdvisoryProgram:
    return replace(
        program,
        package_mode=binding.package_mode,
        package_ids=list(binding.package_ids),
        package_weights=dict(binding.package_weights),
        fusion_method=binding.fusion_method,
        package_set_hash=binding.package_set_hash,
        fusion_policy_sha256=binding.fusion_policy_sha256,
    )


def _operation_advice(
    *,
    action: str,
    reason_code: str,
    trade_date: date,
    price_basis: str,
    effective_trade_date: date | None,
    rank: int | None,
    score: float | None,
    entry_price: float | None,
    exit_price: float | None,
) -> dict[str, Any]:
    labels = {
        ACTION_ENTER: "建议进入荐股列表",
        ACTION_HOLD: "建议保留在荐股列表",
        ACTION_EXIT: "建议退出荐股列表",
        ACTION_WAITING: "等待数据或可交易性确认",
    }
    price = exit_price if action == ACTION_EXIT else entry_price
    return {
        "advice_type": action,
        "human_label": labels.get(action, action),
        "reason_code": reason_code,
        "reason_summary": reason_code,
        "trade_date": trade_date.isoformat(),
        "price_basis": price_basis,
        "suggested_price": price,
        "effective_trade_date": effective_trade_date.isoformat() if effective_trade_date else None,
        "rank": rank,
        "score": score,
        "fallback_plan": "若数据未就绪、停牌或无法成交，则保持 WAITING 并在下一交易日继续复评。",
        "risk_note": "该建议为模型复评结果，不保证实际成交价格或收益；系统不以回放收益或换手指标作为自动门禁。",
    }


def _binding_payload(binding: AdvisoryStrategyBindingVersion) -> dict[str, Any]:
    return _json_ready(asdict(binding))


def _binding_sql_params(binding: AdvisoryStrategyBindingVersion) -> tuple[Any, ...]:
    return (
        binding.binding_version_id,
        binding.program_id,
        binding.program_version,
        binding.package_mode,
        psycopg2.extras.Json(binding.package_ids),
        psycopg2.extras.Json(binding.package_weights),
        binding.fusion_method,
        binding.package_set_hash,
        binding.fusion_policy_sha256,
        psycopg2.extras.Json(binding.runtime_config_json),
        binding.effective_from_trade_date,
        binding.effective_to_trade_date,
        binding.activation_status,
        binding.activation_reason,
        binding.source_replay_run_id,
        binding.created_by,
        binding.created_at,
        binding.activated_at,
        psycopg2.extras.Json(_binding_payload(binding)),
    )


def _insert_program_row(cur: Any, program: AdvisoryProgram) -> None:
    cur.execute(
        """
        INSERT INTO app.advisory_program (
            program_id, program_name, status, target_count, package_mode,
            package_ids, package_weights, fusion_method, package_set_hash,
            fusion_policy_sha256, review_policy, review_policy_sha256,
            entry_price_basis, exit_price_basis, review_schedule, version,
            created_by, enabled_since, last_review_status,
            latest_review_trade_date, program_payload_json, created_at, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        """,
        _program_sql_params(program),
    )


def _update_program_row(cur: Any, program: AdvisoryProgram) -> None:
    cur.execute(
        """
        UPDATE app.advisory_program
        SET program_name = %s, status = %s, target_count = %s, package_mode = %s,
            package_ids = %s, package_weights = %s, fusion_method = %s,
            package_set_hash = %s, fusion_policy_sha256 = %s, review_policy = %s,
            review_policy_sha256 = %s, entry_price_basis = %s, exit_price_basis = %s,
            review_schedule = %s, version = %s, created_by = %s, enabled_since = %s,
            last_review_status = %s, latest_review_trade_date = %s,
            program_payload_json = %s, updated_at = %s
        WHERE program_id = %s
        """,
        (
            program.program_name,
            program.status,
            program.target_count,
            program.package_mode,
            psycopg2.extras.Json(program.package_ids),
            psycopg2.extras.Json(program.package_weights),
            program.fusion_method,
            program.package_set_hash,
            program.fusion_policy_sha256,
            psycopg2.extras.Json(program.review_policy),
            program.review_policy_sha256,
            program.entry_price_basis,
            program.exit_price_basis,
            psycopg2.extras.Json(program.review_schedule),
            program.version,
            program.created_by,
            program.enabled_since,
            program.last_review_status,
            program.latest_review_trade_date,
            psycopg2.extras.Json(program_to_dict(program)),
            program.updated_at,
            program.program_id,
        ),
    )
    if cur.rowcount == 0:
        raise DataUnavailableError("advisory program does not exist", context={"program_id": program.program_id})


def _insert_binding_row(cur: Any, binding: AdvisoryStrategyBindingVersion) -> None:
    cur.execute(
        """
        INSERT INTO app.advisory_strategy_binding_version (
            binding_version_id, program_id, program_version, package_mode, package_ids,
            package_weights, fusion_method, package_set_hash, fusion_policy_sha256,
            runtime_config_json, effective_from_trade_date, effective_to_trade_date,
            activation_status, activation_reason, source_replay_run_id, created_by,
            created_at, activated_at, binding_payload_json
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        """,
        _binding_sql_params(binding),
    )


def _review_run_payload(review_run: AdvisoryReviewRun) -> dict[str, Any]:
    return _json_ready(asdict(review_run))


def _review_run_sql_params(review_run: AdvisoryReviewRun) -> tuple[Any, ...]:
    return (
        review_run.review_run_id,
        review_run.program_id,
        review_run.binding_version_id,
        review_run.trade_date,
        review_run.run_type,
        review_run.status,
        review_run.data_source,
        review_run.selection_run_id,
        psycopg2.extras.Json(review_run.selection_run_ids),
        psycopg2.extras.Json(review_run.runtime_config_json),
        review_run.started_at,
        review_run.finished_at,
        psycopg2.extras.Json(review_run.error_json or {}),
        review_run.created_by,
        psycopg2.extras.Json(_review_run_payload(review_run)),
    )


def _list_version_payload(list_version: AdvisoryRecommendationListVersion) -> dict[str, Any]:
    return _json_ready(asdict(list_version))


def _list_version_sql_params(list_version: AdvisoryRecommendationListVersion) -> tuple[Any, ...]:
    return (
        list_version.list_version_id,
        list_version.program_id,
        list_version.binding_version_id,
        list_version.review_run_id,
        list_version.trade_date,
        list_version.previous_list_version_id,
        list_version.version_status,
        list_version.target_count,
        list_version.active_count,
        list_version.entered_count,
        list_version.held_count,
        list_version.exited_count,
        list_version.waiting_count,
        list_version.changed_count,
        list_version.turnover_rate,
        list_version.overlap_rate,
        psycopg2.extras.Json(list_version.summary_json),
        list_version.created_at,
        psycopg2.extras.Json(_list_version_payload(list_version)),
    )


def _list_item_payload(item: AdvisoryRecommendationListItem) -> dict[str, Any]:
    return _json_ready(asdict(item))


def _list_item_sql_params(item: AdvisoryRecommendationListItem) -> tuple[Any, ...]:
    return (
        item.list_item_id,
        item.list_version_id,
        item.program_id,
        item.binding_version_id,
        item.episode_id,
        item.symbol,
        item.item_state,
        item.action,
        item.previous_action,
        item.rank,
        item.score,
        item.previous_rank,
        item.previous_score,
        item.entry_price,
        item.exit_price,
        item.price_basis,
        item.effective_trade_date,
        item.reason_code,
        psycopg2.extras.Json(item.operation_advice_json),
        psycopg2.extras.Json(item.component_scores_json),
        psycopg2.extras.Json(item.evidence_json),
        item.created_at,
        psycopg2.extras.Json(_list_item_payload(item)),
    )


def _program_sql_params(program: AdvisoryProgram) -> tuple[Any, ...]:
    return (
        program.program_id,
        program.program_name,
        program.status,
        program.target_count,
        program.package_mode,
        psycopg2.extras.Json(program.package_ids),
        psycopg2.extras.Json(program.package_weights),
        program.fusion_method,
        program.package_set_hash,
        program.fusion_policy_sha256,
        psycopg2.extras.Json(program.review_policy),
        program.review_policy_sha256,
        program.entry_price_basis,
        program.exit_price_basis,
        psycopg2.extras.Json(program.review_schedule),
        program.version,
        program.created_by,
        program.enabled_since,
        program.last_review_status,
        program.latest_review_trade_date,
        psycopg2.extras.Json(program_to_dict(program)),
        program.created_at,
        program.updated_at,
    )


def _episode_sql_params(episode: AdvisoryEpisode) -> tuple[Any, ...]:
    return (
        episode.episode_id,
        episode.program_id,
        episode.program_version,
        episode.symbol,
        episode.status,
        episode.signal_date,
        episode.effective_entry_date,
        episode.entry_price,
        episode.entry_price_basis,
        episode.entry_rank,
        episode.entry_score,
        episode.current_rank,
        episode.current_score,
        episode.exit_signal_date,
        episode.effective_exit_date,
        episode.exit_price,
        episode.exit_price_basis,
        episode.exit_reason,
        episode.holding_trading_days,
        episode.return_bps,
        episode.is_win,
        episode.win_rate_inclusion_status,
        episode.max_runup_bps,
        episode.max_drawdown_bps,
        episode.still_active_mark_price,
        episode.price_quality_status,
        episode.weak_rank_confirm_days,
        episode.source_run_id,
        psycopg2.extras.Json(episode.evidence_json),
        psycopg2.extras.Json(episode_to_dict(episode)),
        episode.created_at,
        episode.updated_at,
    )


def _program_from_row(row: Mapping[str, Any]) -> AdvisoryProgram:
    payload = dict(row.get("program_payload_json") or {})
    if payload:
        return AdvisoryProgram(
            program_id=str(payload["program_id"]),
            program_name=str(payload["program_name"]),
            status=str(payload["status"]),
            target_count=int(payload["target_count"]),
            package_mode=str(payload["package_mode"]),
            package_ids=list(payload["package_ids"]),
            package_weights={str(k): float(v) for k, v in dict(payload["package_weights"]).items()},
            fusion_method=payload.get("fusion_method"),
            package_set_hash=str(payload["package_set_hash"]),
            fusion_policy_sha256=payload.get("fusion_policy_sha256"),
            review_policy=dict(payload["review_policy"]),
            review_policy_sha256=str(payload["review_policy_sha256"]),
            entry_price_basis=str(payload["entry_price_basis"]),
            exit_price_basis=str(payload["exit_price_basis"]),
            review_schedule=dict(payload["review_schedule"]),
            version=int(payload.get("version") or 1),
            created_by=payload.get("created_by"),
            enabled_since=_parse_datetime(payload.get("enabled_since")),
            last_review_status=payload.get("last_review_status"),
            latest_review_trade_date=_parse_date(payload.get("latest_review_trade_date")),
            created_at=_parse_datetime(payload.get("created_at")) or _utcnow(),
            updated_at=_parse_datetime(payload.get("updated_at")) or _utcnow(),
            recommendation_policy_version=payload.get("recommendation_policy_version", "advisory_recommendation_signal_v1"),
        )
    return AdvisoryProgram(
        program_id=str(row["program_id"]),
        program_name=str(row["program_name"]),
        status=str(row["status"]),
        target_count=int(row["target_count"]),
        package_mode=str(row["package_mode"]),
        package_ids=list(row.get("package_ids") or []),
        package_weights={str(k): float(v) for k, v in dict(row.get("package_weights") or {}).items()},
        fusion_method=row.get("fusion_method"),
        package_set_hash=str(row["package_set_hash"]),
        fusion_policy_sha256=row.get("fusion_policy_sha256"),
        review_policy=dict(row.get("review_policy") or {}),
        review_policy_sha256=str(row["review_policy_sha256"]),
        entry_price_basis=str(row["entry_price_basis"]),
        exit_price_basis=str(row["exit_price_basis"]),
        review_schedule=dict(row.get("review_schedule") or {}),
        version=int(row.get("version") or 1),
        created_by=row.get("created_by"),
        enabled_since=row.get("enabled_since"),
        last_review_status=row.get("last_review_status"),
        latest_review_trade_date=row.get("latest_review_trade_date"),
        created_at=row.get("created_at") or _utcnow(),
        updated_at=row.get("updated_at") or _utcnow(),
        recommendation_policy_version="advisory_recommendation_signal_v1",
    )


def _binding_from_row(row: Mapping[str, Any]) -> AdvisoryStrategyBindingVersion:
    payload = dict(row.get("binding_payload_json") or {})
    source = payload if payload else row
    return AdvisoryStrategyBindingVersion(
        binding_version_id=str(source["binding_version_id"]),
        program_id=str(source["program_id"]),
        program_version=int(source.get("program_version") or 1),
        package_mode=str(source["package_mode"]),
        package_ids=list(source.get("package_ids") or []),
        package_weights={str(k): float(v) for k, v in dict(source.get("package_weights") or {}).items()},
        fusion_method=source.get("fusion_method"),
        package_set_hash=str(source["package_set_hash"]),
        fusion_policy_sha256=source.get("fusion_policy_sha256"),
        runtime_config_json=dict(source.get("runtime_config_json") or {}),
        effective_from_trade_date=_parse_date(source.get("effective_from_trade_date")),
        effective_to_trade_date=_parse_date(source.get("effective_to_trade_date")),
        activation_status=str(source.get("activation_status") or BINDING_STATUS_ACTIVE),
        activation_reason=source.get("activation_reason"),
        source_replay_run_id=source.get("source_replay_run_id"),
        created_by=source.get("created_by"),
        created_at=_parse_datetime(source.get("created_at")) or _utcnow(),
        activated_at=_parse_datetime(source.get("activated_at")),
    )


def _list_version_from_row(row: Mapping[str, Any]) -> AdvisoryRecommendationListVersion:
    payload = dict(row.get("list_payload_json") or {})
    source = payload if payload else row
    return AdvisoryRecommendationListVersion(
        list_version_id=str(source["list_version_id"]),
        program_id=str(source["program_id"]),
        binding_version_id=str(source["binding_version_id"]),
        review_run_id=str(source["review_run_id"]),
        trade_date=_parse_date(source.get("trade_date")) or row["trade_date"],
        previous_list_version_id=source.get("previous_list_version_id"),
        version_status=str(source["version_status"]),
        target_count=int(source["target_count"]),
        active_count=int(source.get("active_count") or 0),
        entered_count=int(source.get("entered_count") or 0),
        held_count=int(source.get("held_count") or 0),
        exited_count=int(source.get("exited_count") or 0),
        waiting_count=int(source.get("waiting_count") or 0),
        changed_count=int(source.get("changed_count") or 0),
        turnover_rate=_optional_float(source.get("turnover_rate")),
        overlap_rate=_optional_float(source.get("overlap_rate")),
        summary_json=dict(source.get("summary_json") or {}),
        created_at=_parse_datetime(source.get("created_at")) or _utcnow(),
    )


def _list_item_from_row(row: Mapping[str, Any]) -> AdvisoryRecommendationListItem:
    payload = dict(row.get("item_payload_json") or {})
    source = payload if payload else row
    return AdvisoryRecommendationListItem(
        list_item_id=str(source["list_item_id"]),
        list_version_id=str(source["list_version_id"]),
        program_id=str(source["program_id"]),
        binding_version_id=str(source["binding_version_id"]),
        episode_id=source.get("episode_id"),
        symbol=str(source["symbol"]),
        item_state=str(source["item_state"]),
        action=str(source["action"]),
        stock_name=source.get("stock_name") or _display_stock_name(source),
        previous_action=source.get("previous_action"),
        rank=_optional_int(source.get("rank")),
        score=_optional_float(source.get("score")),
        previous_rank=_optional_int(source.get("previous_rank")),
        previous_score=_optional_float(source.get("previous_score")),
        entry_price=_optional_float(source.get("entry_price")),
        exit_price=_optional_float(source.get("exit_price")),
        price_basis=source.get("price_basis"),
        effective_trade_date=_parse_date(source.get("effective_trade_date")),
        reason_code=str(source["reason_code"]),
        operation_advice_json=dict(source.get("operation_advice_json") or {}),
        component_scores_json=dict(source.get("component_scores_json") or {}),
        evidence_json=dict(source.get("evidence_json") or {}),
        created_at=_parse_datetime(source.get("created_at")) or _utcnow(),
    )


def _episode_from_row(row: Mapping[str, Any]) -> AdvisoryEpisode:
    payload = dict(row.get("episode_payload_json") or {})
    if payload:
        return _episode_from_payload(payload)
    return AdvisoryEpisode(
        episode_id=str(row["episode_id"]),
        program_id=str(row["program_id"]),
        program_version=int(row.get("program_version") or 1),
        symbol=str(row["symbol"]),
        status=str(row.get("episode_status") or EPISODE_STATUS_ACTIVE),
        signal_date=row["signal_date"],
        effective_entry_date=row["effective_entry_date"],
        entry_price=float(row["entry_price"]),
        entry_price_basis=str(row["entry_price_basis"]),
        entry_rank=int(row["entry_rank"]),
        stock_name=_display_stock_name(row),
        entry_score=_optional_float(row.get("entry_score")),
        current_rank=_optional_int(row.get("current_rank")),
        current_score=_optional_float(row.get("current_score")),
        exit_signal_date=row.get("exit_signal_date"),
        effective_exit_date=row.get("effective_exit_date"),
        exit_price=_optional_float(row.get("exit_price")),
        exit_price_basis=row.get("exit_price_basis"),
        exit_reason=row.get("exit_reason"),
        holding_trading_days=int(row.get("holding_trading_days") or 0),
        return_bps=_optional_float(row.get("return_bps")),
        is_win=row.get("is_win"),
        win_rate_inclusion_status=str(row.get("win_rate_inclusion_status") or WIN_INCLUDED),
        max_runup_bps=_optional_float(row.get("max_runup_bps")),
        max_drawdown_bps=_optional_float(row.get("max_drawdown_bps")),
        still_active_mark_price=_optional_float(row.get("still_active_mark_price")),
        price_quality_status=str(row.get("price_quality_status") or "OK"),
        weak_rank_confirm_days=int(row.get("weak_rank_confirm_days") or 0),
        source_run_id=row.get("source_run_id"),
        evidence_json=dict(row.get("evidence_json") or {}),
        created_at=row.get("created_at") or _utcnow(),
        updated_at=row.get("updated_at") or _utcnow(),
    )


def _episode_from_payload(payload: Mapping[str, Any]) -> AdvisoryEpisode:
    return AdvisoryEpisode(
        episode_id=str(payload["episode_id"]),
        program_id=str(payload["program_id"]),
        program_version=int(payload["program_version"]),
        symbol=str(payload["symbol"]),
        status=str(payload["status"]),
        signal_date=_parse_date(payload["signal_date"]) or date.today(),
        effective_entry_date=_parse_date(payload["effective_entry_date"]) or date.today(),
        entry_price=float(payload["entry_price"]),
        entry_price_basis=str(payload["entry_price_basis"]),
        entry_rank=int(payload["entry_rank"]),
        stock_name=payload.get("stock_name") or _display_stock_name(payload),
        entry_score=_optional_float(payload.get("entry_score")),
        current_rank=_optional_int(payload.get("current_rank")),
        current_score=_optional_float(payload.get("current_score")),
        exit_signal_date=_parse_date(payload.get("exit_signal_date")),
        effective_exit_date=_parse_date(payload.get("effective_exit_date")),
        exit_price=_optional_float(payload.get("exit_price")),
        exit_price_basis=payload.get("exit_price_basis"),
        exit_reason=payload.get("exit_reason"),
        holding_trading_days=int(payload.get("holding_trading_days") or 0),
        return_bps=_optional_float(payload.get("return_bps")),
        is_win=payload.get("is_win"),
        win_rate_inclusion_status=str(payload.get("win_rate_inclusion_status") or WIN_INCLUDED),
        max_runup_bps=_optional_float(payload.get("max_runup_bps")),
        max_drawdown_bps=_optional_float(payload.get("max_drawdown_bps")),
        still_active_mark_price=_optional_float(payload.get("still_active_mark_price")),
        price_quality_status=str(payload.get("price_quality_status") or "OK"),
        weak_rank_confirm_days=int(payload.get("weak_rank_confirm_days") or 0),
        source_run_id=payload.get("source_run_id"),
        evidence_json=dict(payload.get("evidence_json") or {}),
        created_at=_parse_datetime(payload.get("created_at")) or _utcnow(),
        updated_at=_parse_datetime(payload.get("updated_at")) or _utcnow(),
    )


def _decision_from_row(row: Mapping[str, Any]) -> AdvisoryReviewDecision:
    payload = dict(row.get("decision_input_json") or {})
    if payload.get("program_id") and payload.get("symbol"):
        return AdvisoryReviewDecision(
            program_id=str(payload["program_id"]),
            program_version=int(payload["program_version"]),
            trade_date=_parse_date(payload["trade_date"]) or row["trade_date"],
            symbol=str(payload["symbol"]),
            action=str(payload["action"]),
            reason_code=str(payload["reason_code"]),
            review_status=str(payload["review_status"]),
            stock_name=payload.get("stock_name") or _display_stock_name(payload),
            episode_id=payload.get("episode_id"),
            rank=_optional_int(payload.get("rank")),
            score=_optional_float(payload.get("score")),
            entry_price=_optional_float(payload.get("entry_price")),
            exit_price=_optional_float(payload.get("exit_price")),
            return_bps=_optional_float(payload.get("return_bps")),
            binding_version_id=payload.get("binding_version_id"),
            review_run_id=payload.get("review_run_id"),
            list_version_id=payload.get("list_version_id"),
            evidence_json=dict(payload.get("evidence_json") or {}),
            operation_advice_json=dict(payload.get("operation_advice_json") or {}),
            created_at=_parse_datetime(payload.get("created_at")) or _utcnow(),
        )
    return AdvisoryReviewDecision(
        program_id=str(row["program_id"]),
        program_version=int(row.get("program_version") or 1),
        trade_date=row["trade_date"],
        symbol=str(row["code"]),
        action=str(row["action"]),
        reason_code=str(row["reason_code"]),
        review_status=str(row.get("review_status") or REVIEW_STATUS_SUCCEEDED),
        stock_name=_display_stock_name(row),
        episode_id=row.get("episode_id"),
        rank=_optional_int(row.get("rank")),
        score=_optional_float(row.get("score")),
        exit_price=_optional_float(row.get("current_price")),
        binding_version_id=row.get("binding_version_id"),
        review_run_id=row.get("review_run_id"),
        list_version_id=row.get("list_version_id"),
        evidence_json=dict(row.get("fusion_evidence_json") or {}),
        operation_advice_json=dict((row.get("decision_input_json") or {}).get("operation_advice_json") or {}),
        created_at=row.get("created_at") or _utcnow(),
    )


def _json_ready(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _json_ready(child) for key, child in value.items()}
    if isinstance(value, list):
        return [_json_ready(child) for child in value]
    return value


def _parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _parse_datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def _canonical_sha256(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def _deep_merge_dicts(base: Mapping[str, Any] | None, override: Mapping[str, Any] | None) -> dict[str, Any]:
    merged = deepcopy(dict(base or {}))
    for key, value in dict(override or {}).items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            merged[key] = _deep_merge_dicts(merged[key], value)
        else:
            merged[key] = deepcopy(value)
    return merged


def _optional_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if isfinite(parsed) else None


def _optional_int(value: Any) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _coalesce_float(value: float | None, fallback: float) -> float:
    return float(value) if value is not None else float(fallback)


def _sort_number(value: Any) -> float:
    parsed = _optional_float(value)
    return parsed if parsed is not None else -(10**18)


def _sort_none_last(value: Any) -> Any:
    if value is None:
        return (1, "")
    return (0, str(value))


def _recommendation_tracking_episodes(rows):
    latest = {}
    for row in rows:
        old = latest.get(row.symbol)
        if old is None or (row.signal_date, row.updated_at) > (old.signal_date, old.updated_at):
            latest[row.symbol] = row
    return [row for row in latest.values() if row.status == EPISODE_STATUS_ACTIVE
            or (row.evidence_json.get("advisory_signal_tracking") or {}).get("state") in {"PAUSED", "EXIT_PENDING"}]
