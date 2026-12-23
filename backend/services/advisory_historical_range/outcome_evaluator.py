"""Production adapter that wires read-only source slices to R4 projection engines."""

from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
import logging
import multiprocessing
from hashlib import sha256

from collections.abc import Mapping
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any, Protocol

import psycopg2.extras
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from backend.services.advisory_historical_range.models import (
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRevisionReason,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeSubjectType,
    HistoricalRangeOutcomeWorkItemV1,
)
from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
from backend.services.advisory_historical_range.outcome_projection import (
    EpisodeLifecycleOutcomeEngine,
    ExecutablePathOutcomeEngine,
    CompactAggregateCalculation,
    CompactProjectionResult,
    HistoricalRangeAggregateCalculationResultV1,
    HistoricalRangeBatchValuationCore,
    HistoricalRangeProjectionResultV1,
    RecommendationPathOutcomeEngine,
    map_historical_range_maturity,
)
from .outcome_benchmark import HistoricalRangeBenchmarkInput, bind_benchmark_source
from .outcome_source_fast import CompactSourceRevisionSet, CompactSymbolPathRequest
from .outcome_parallel import CandidateBatchTransport, publish_candidate_batch
from .outcome_fast_contract import primitive_bytes
from backend.services.advisory_historical_range.outcome_source import (
    HistoricalRangeOutcomeSourceError,
    HistoricalRangeSymbolPathReceiptV1,
    HistoricalRangeSymbolPathRequestV1,
    PostgresHistoricalRangeOutcomeSourceProvider,
)
from backend.services.advisory_historical_range.outcome_planner import (
    HistoricalRangeOutcomeInputIdentityV1,
    CompactOutcomeWorkItem, CompactOutcomeInputIdentity,
    HistoricalRangeOutcomeSubjectSeedV1,
    InitialCandidateWork,
)
from backend.services.advisory_historical_range.retrospective_projection import (
    PostgresHistoricalRangeCandidateProjectionLoader,
)
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_phase1.label_policy import (
    BarrierPolicy,
    BenchmarkPolicy,
    CashReturnPolicy,
    CostPolicy,
    EntryExecutionPolicy,
    MarketDataPolicy,
    Projection,
    TerminalPolicy,
    TradingCalendar,
)
from backend.services.advisory_phase1.outcome_engine import (
    BenchmarkPortfolio,
    CorporateActionEffect,
    MissingSourceReceipt,
    OutcomeCalculationRequest,
    OutcomeCalculationResult,
    OutcomeOwner,
    HistoricalRangeSubjectOwner,
    PricePath,
    SourceMemberBinding,
    TerminalDisposition,
    TerminalResolution,
)
from backend.services.advisory_phase1.source_revision import SourceRevisionSet
from backend.services.advisory_historical_range.models import require_sha256


logger = logging.getLogger(__name__)


class HistoricalRangeValuationPolicyBundleV1(BaseModel):
    """Normalized executable values derived from the range-native policy artifact.

    This deliberately omits Phase 0A handoff/admission identity.  A composition
    adapter must supply the typed component payloads and prove their hashes before
    constructing this value object.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    policy_bundle_hash: str = Field(min_length=64, max_length=64)
    calendar_version: str = Field(min_length=1, max_length=160)
    calendar_hash: str = Field(min_length=64, max_length=64)
    component_hashes: dict[str, str]
    component_set_hash: str | None = Field(default=None, min_length=64, max_length=64)
    horizons: tuple[int, ...] = Field(min_length=1)
    projections_by_horizon: dict[int, tuple[Projection, ...]]
    gap_1d_enabled: bool = False
    candidate_reference_notional: Decimal = Field(gt=Decimal("0"))
    benchmark_portfolio_notional: Decimal = Field(gt=Decimal("0"))

    @field_validator("policy_bundle_hash", "calendar_hash", "component_set_hash")
    @classmethod
    def _hash(cls, value: str | None, info) -> str | None:  # type: ignore[no-untyped-def]
        return require_sha256(value, field_name=info.field_name) if value is not None else None

    @model_validator(mode="after")
    def _identity(self) -> "HistoricalRangeValuationPolicyBundleV1":
        if self.horizons != tuple(sorted(set(self.horizons))) or any(item < 1 for item in self.horizons):
            raise ValueError("range valuation horizons must be sorted, unique, and positive")
        if set(self.projections_by_horizon) != set(self.horizons):
            raise ValueError("range valuation projection keys must exactly cover horizons")
        required_roles = {
            "CALENDAR",
            "MARKET_DATA",
            "EXECUTION",
            "COST",
            "BENCHMARK",
            "CASH_RETURN",
            "TERMINAL",
            "BARRIER",
            "CORPORATE_ACTION",
        }
        if set(self.component_hashes) != required_roles:
            raise ValueError("range valuation policy requires the complete component hash set")
        hashes = {
            role: require_sha256(value, field_name=f"component_hashes[{role}]")
            for role, value in sorted(self.component_hashes.items())
        }
        digest = canonical_json_sha256(hashes)
        if self.component_set_hash is not None and self.component_set_hash != digest:
            raise ValueError("component_set_hash does not match range policy components")
        object.__setattr__(self, "component_hashes", hashes)
        object.__setattr__(self, "component_set_hash", digest)
        return self


class HistoricalRangeValuationPolicySetV1(BaseModel):
    """Frozen component payloads used by the shared valuation core."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    bundle: HistoricalRangeValuationPolicyBundleV1
    calendar: TradingCalendar
    market_data: MarketDataPolicy
    execution: EntryExecutionPolicy
    cost: CostPolicy
    benchmark: BenchmarkPolicy
    cash_return: CashReturnPolicy
    barrier: BarrierPolicy
    terminal: TerminalPolicy

    @model_validator(mode="after")
    def _calendar_identity(self) -> "HistoricalRangeValuationPolicySetV1":
        if (
            self.bundle.calendar_version != self.calendar.calendar_version
            or self.bundle.calendar_hash != self.calendar.calendar_hash
        ):
            raise ValueError("range policy and calendar identities differ")
        return self


class HistoricalRangeOutcomeCalculationRequestV1(BaseModel):
    """R4 calculation request with an explicit lifecycle-window discriminator."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    owner: OutcomeOwner | HistoricalRangeSubjectOwner
    policies: HistoricalRangeValuationPolicySetV1
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trading_days: int = Field(ge=0)
    projection: Projection
    label_as_of_ts: datetime
    label_source_revision_set: SourceRevisionSet
    price_path: PricePath
    corporate_actions: tuple[CorporateActionEffect, ...] = ()
    terminal: TerminalResolution
    benchmark: BenchmarkPortfolio | HistoricalRangeBenchmarkInput | None = None
    missing_source_receipts: tuple[MissingSourceReceipt, ...] = ()

    @field_validator("label_as_of_ts")
    @classmethod
    def _aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("label_as_of_ts must be timezone-aware")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _closure(self) -> "HistoricalRangeOutcomeCalculationRequestV1":
        if self.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
            if self.horizon_trading_days != 0:
                raise ValueError("episode lifecycle calculation requires horizon sentinel zero")
            allowed = {
                projection
                for projections in self.policies.bundle.projections_by_horizon.values()
                for projection in projections
            }
        else:
            if self.horizon_trading_days < 1:
                raise ValueError("fixed-horizon calculation requires a positive horizon")
            allowed = set(self.policies.bundle.projections_by_horizon.get(self.horizon_trading_days, ()))
        if self.projection not in allowed:
            raise ValueError("projection is absent from the frozen range policy")
        if not self.label_source_revision_set.research_only:
            raise ValueError("range outcome source revision set must be research only")
        if self.label_source_revision_set.label_as_of_ts != self.label_as_of_ts:
            raise ValueError("label as-of must exactly match source revision set")
        if self.price_path.symbol != self.owner.symbol:
            raise ValueError("owner symbol does not match price path")
        members = {member.member_key: member for member in self.label_source_revision_set.members}
        bindings = [
            *(bar.price_source for bar in self.price_path.bars),
            *(bar.adjustment_source for bar in self.price_path.bars),
            *(bar.tradability_source for bar in self.price_path.bars),
        ]
        bindings.extend(action.source for action in self.corporate_actions)
        if self.terminal.source is not None:
            bindings.append(self.terminal.source)
        if isinstance(self.benchmark, HistoricalRangeBenchmarkInput):
            if (self.benchmark.decision_trade_date != self.owner.decision_as_of_trade_date
                    or self.benchmark.source_closed_at > self.label_as_of_ts):
                raise ValueError("benchmark proof differs from the owner decision or label cutoff")
            bindings.append(self.benchmark.source)
        elif self.benchmark is not None:
            bindings.append(self.benchmark.constituent_source)
            for leg in self.benchmark.legs:
                for bar in leg.price_path.bars:
                    bindings.extend(
                        (bar.price_source, bar.adjustment_source, bar.tradability_source)
                    )
                bindings.extend(action.source for action in leg.corporate_actions)
                if leg.terminal.source is not None:
                    bindings.append(leg.terminal.source)
        for binding in set(bindings):
            member = members.get(binding.source_member_key)
            if member is None or member.source_role != binding.source_role or member.partition_content_hash != binding.partition_content_hash:
                raise ValueError("range calculation source binding is absent from its frozen revision set")
        if len({receipt.source_role for receipt in self.missing_source_receipts}) != len(self.missing_source_receipts):
            raise ValueError("range source failure roles must be unique")
        if any(receipt.source_revision_set_hash != self.label_source_revision_set.source_revision_set_hash for receipt in self.missing_source_receipts):
            raise ValueError("range source failure receipt does not belong to the frozen revision set")
        if self.terminal.disposition is not TerminalDisposition.NONE:
            if self.terminal.event_closed_at is None or self.terminal.event_closed_at > self.label_as_of_ts:
                raise ValueError("range terminal evidence must be observed by label-as-of")
        return self

    def missing_receipt_for(self, source_role: str) -> MissingSourceReceipt | None:
        return next(
            (item for item in self.missing_source_receipts if item.source_role == source_role),
            None,
        )


@dataclass(frozen=True, slots=True)
class CompactCalculationRequest:
    """Internal request sharing one verified source/path closure across projections."""

    owner: OutcomeOwner | HistoricalRangeSubjectOwner
    policies: HistoricalRangeValuationPolicySetV1
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trading_days: int
    projection: Projection
    label_as_of_ts: datetime
    label_source_revision_set: SourceRevisionSet
    price_path: PricePath
    corporate_actions: tuple[CorporateActionEffect, ...]
    terminal: TerminalResolution
    benchmark: BenchmarkPortfolio | HistoricalRangeBenchmarkInput | None
    missing_source_receipts: tuple[MissingSourceReceipt, ...] = ()
    model_fields = HistoricalRangeOutcomeCalculationRequestV1.model_fields

    def missing_receipt_for(self, source_role):
        return HistoricalRangeOutcomeCalculationRequestV1.missing_receipt_for(self, source_role)

    def model_dump(self, *, mode="python"):
        return {name: getattr(self, name) for name in self.model_fields}

    @classmethod
    def model_validate(cls, data):
        # The shared core's exceptional fallback retains the native request
        # validation path, rather than accepting arbitrary external dictionaries.
        if isinstance(data, cls):
            return HistoricalRangeOutcomeCalculationRequestV1._closure(data)
        return HistoricalRangeOutcomeCalculationRequestV1.model_validate(data)


class HistoricalRangeOutcomeSubjectInputV1(BaseModel):
    """Exact R3 subject data required to build a calculation request."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    owner: OutcomeOwner | HistoricalRangeSubjectOwner
    label_as_of_ts: datetime
    source_artifact_ref_set_hash: str = Field(min_length=64, max_length=64)
    source_revision_set: SourceRevisionSet
    price_source: SourceMemberBinding
    adjustment_source: SourceMemberBinding
    tradability_source: SourceMemberBinding
    terminal: TerminalResolution = TerminalResolution(disposition=TerminalDisposition.NONE)
    corporate_actions: tuple[CorporateActionEffect, ...] = ()
    benchmark: BenchmarkPortfolio | HistoricalRangeBenchmarkInput | None = None
    price_source_revision_hash: str | None = None
    lifecycle_timeline: tuple[date, date, date, date] | None = None
    episode_closed: bool = False

    @field_validator("source_artifact_ref_set_hash")
    @classmethod
    def _source_ref_hash(cls, value: str) -> str:
        return require_sha256(value, field_name="source_artifact_ref_set_hash")


@dataclass(frozen=True, slots=True)
class CompactSubjectInput:
    owner: Any
    label_as_of_ts: datetime
    source_artifact_ref_set_hash: str
    source_revision_set: CompactSourceRevisionSet
    price_source: Any
    adjustment_source: Any
    tradability_source: Any
    terminal: TerminalResolution
    corporate_actions: tuple = ()
    benchmark: Any = None
    price_source_revision_hash: str | None = None
    lifecycle_timeline: tuple | None = None
    episode_closed: bool = False


class HistoricalRangeOutcomeSubjectInputProvider(Protocol):
    def load(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeOutcomeSubjectInputV1: ...


class PostgresHistoricalRangeOutcomeSubjectInputProvider:
    """Resolve candidate/episode identity from immutable R3 facts only."""

    def __init__(
        self,
        *,
        conn_factory,
        source_provider: PostgresHistoricalRangeOutcomeSourceProvider,
        policy_provider: "HistoricalRangeOutcomePolicyProvider",
        candidate_projection_loader: PostgresHistoricalRangeCandidateProjectionLoader,
    ) -> None:
        self._conn_factory = conn_factory
        self._source_provider = source_provider
        self._policy_provider = policy_provider
        self._candidate_projection_loader = candidate_projection_loader
        self._ordinary_terminal = TerminalResolution(disposition=TerminalDisposition.NONE)
        self.benchmark_provider = None

    def load(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeOutcomeSubjectInputV1:
        metadata = self._metadata(work_item)
        self._policy_provider.load(work_item.policy_bundle_hash)
        if any(
            value is None
            for value in (
                work_item.intended_entry_trade_date,
                work_item.earliest_sell_trade_date,
                work_item.exit_trade_date,
            )
        ):
            raise ValueError("planned outcome timeline is incomplete")
        timeline = (
            work_item.decision_trade_date,
            work_item.intended_entry_trade_date,
            work_item.earliest_sell_trade_date,
            work_item.exit_trade_date,
        )
        label_as_of_ts = datetime.combine(
            work_item.label_as_of_trade_date,
            time(23, 59, 59),
            tzinfo=UTC,
        )
        resolve = self._source_provider.resolve_source_revision_bundle
        if isinstance(work_item, CompactOutcomeWorkItem) and work_item.subject_type in {
            HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
        }:
            resolve = getattr(self._source_provider, "resolve_compact_source_revision_bundle", resolve)
        source_bundle = resolve(
            symbol=metadata["symbol"],
            start_trade_date=timeline[0],
            end_trade_date=min(timeline[3], work_item.label_as_of_trade_date),
            label_as_of_ts=label_as_of_ts,
        )
        market_revision_hash = source_bundle.source_revision_set.source_revision_set_hash
        benchmark_result = (self.benchmark_provider.get(timeline[0], timeline[1], timeline[3])
                            if self.benchmark_provider is not None else None)
        if (self.benchmark_provider is not None and benchmark_result is None
                and work_item.evaluation_window_type is HistoricalRangeEvaluationWindowType.FIXED_HORIZON):
            raise ValueError("frozen benchmark manifest lacks the required decision window")
        source_bundle, benchmark = bind_benchmark_source(source_bundle, benchmark_result)
        if benchmark_result is not None and benchmark_result.artifact_ref not in work_item.source_revision_refs:
            raise ValueError("benchmark manifest is absent from frozen source refs")
        if (
            source_bundle.source_revision_set.source_revision_set_hash
            != work_item.source_revision_set_hash
        ):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_REVISION_CONFLICT",
                "historical source changed after work-item planning",
                context={
                    "range_run_id": work_item.range_run_id,
                    "subject_id": work_item.subject_id,
                },
            )
        terminal = self._ordinary_terminal
        if (
            work_item.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE
            and not metadata["episode_closed"]
        ):
            terminal = TerminalResolution(
                disposition=TerminalDisposition.RIGHT_CENSORED,
                symbol=metadata["symbol"],
                event_trade_date=timeline[3],
                event_closed_at=label_as_of_ts,
                source=source_bundle.tradability_source,
                censor_reason_code="RANGE_END_ACTIVE",
            )
        if work_item.subject_type is HistoricalRangeOutcomeSubjectType.CANDIDATE:
            owner = self._load_candidate_owner(work_item)
        else:
            owner = HistoricalRangeSubjectOwner(
                owner_key=work_item.subject_id,
                range_run_id=work_item.range_run_id,
                subject_ref_hash=work_item.subject_ref.semantic_content_hash,
                symbol=metadata["symbol"],
                decision_as_of_trade_date=work_item.decision_trade_date,
                subject_type=work_item.subject_type.value,
                evaluation_window_type=work_item.evaluation_window_type.value,
                horizon_trading_days=work_item.horizon_trade_days,
            )
        subject_type = CompactSubjectInput if isinstance(source_bundle.source_revision_set, CompactSourceRevisionSet) else HistoricalRangeOutcomeSubjectInputV1
        return subject_type(
            owner=owner,
            label_as_of_ts=label_as_of_ts,
            source_artifact_ref_set_hash=str(
                work_item.source_artifact_ref_set_hash
            ),
            source_revision_set=source_bundle.source_revision_set,
            price_source=source_bundle.price_source,
            adjustment_source=source_bundle.adjustment_source,
            tradability_source=source_bundle.tradability_source,
            terminal=terminal,
            benchmark=benchmark,
            price_source_revision_hash=market_revision_hash,
            lifecycle_timeline=timeline
            if work_item.evaluation_window_type
            is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE
            else None,
            episode_closed=bool(metadata["episode_closed"]),
        )

    def _load_candidate_owner(self, work_item):
        projection_args = dict(
            candidate_id=work_item.subject_id, range_run_id=work_item.range_run_id,
            policy_bundle_ref=work_item.policy_bundle_ref, policy_bundle_hash=work_item.policy_bundle_hash,
        )
        load_owner = getattr(self._candidate_projection_loader, "load_owner", None)
        return (load_owner(**projection_args) if load_owner is not None
                else self._candidate_projection_loader.load(**projection_args).owner)

    def initial_candidate_owner(self, work_item):
        metadata = self._metadata(work_item)
        if (metadata["symbol"] != work_item.seed.symbol
                or metadata.get("decision_trade_date", metadata["end_decision_trade_date"]) != work_item.timeline[0]):
            raise ValueError("initial candidate seed differs from its immutable subject metadata")
        if work_item.subject_type is HistoricalRangeOutcomeSubjectType.LIST_MEMBER:
            owner = HistoricalRangeSubjectOwner(owner_key=work_item.subject_id,
                range_run_id=work_item.range_run_id, subject_type="LIST_MEMBER",
                subject_ref_hash=work_item.subject_ref.semantic_content_hash, symbol=metadata["symbol"],
                decision_as_of_trade_date=work_item.timeline[0], evaluation_window_type="FIXED_HORIZON",
                horizon_trading_days=work_item.horizon_trade_days)
        else:
            owner = self._load_candidate_owner(work_item)
        if owner.symbol != work_item.seed.symbol or owner.decision_as_of_trade_date != work_item.timeline[0]:
            raise ValueError("initial candidate owner differs from the seed")
        return owner

    def release_valuation_sources(self):
        release = getattr(self._candidate_projection_loader, "release_valuation_sources", None)
        if release is not None:
            release()

    def _metadata(self, work_item: HistoricalRangeOutcomeWorkItemV1) -> dict[str, Any]:
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                if work_item.subject_type is HistoricalRangeOutcomeSubjectType.CANDIDATE:
                    cur.execute(
                        """
                        SELECT candidate.symbol, day.decision_trade_date AS end_decision_trade_date,
                               FALSE AS episode_closed
                        FROM app.advisory_historical_range_candidate candidate
                        JOIN app.advisory_historical_range_day_run day
                          ON day.day_run_id = candidate.day_run_id
                        WHERE candidate.candidate_id = %s
                          AND day.range_run_id = %s
                          AND candidate.artifact_ref = %s
                        """,
                        (
                            work_item.subject_id,
                            work_item.range_run_id,
                            psycopg2.extras.Json(
                                work_item.subject_ref.model_dump(mode="json")
                            ),
                        ),
                    )
                elif work_item.subject_type is HistoricalRangeOutcomeSubjectType.LIST_MEMBER:
                    cur.execute(
                        """
                        SELECT item.symbol, day.decision_trade_date AS end_decision_trade_date,
                               FALSE AS episode_closed
                        FROM app.advisory_historical_range_list_item item
                        JOIN app.advisory_historical_range_list_version list ON list.list_version_id=item.list_version_id
                        JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                        WHERE item.list_item_id=%s AND list.range_run_id=%s AND day.day_receipt_ref=%s
                          AND item.action='HOLD'
                          AND NOT EXISTS(SELECT 1 FROM app.advisory_historical_range_candidate c
                              WHERE c.day_run_id=day.day_run_id AND c.symbol=item.symbol AND c.membership_status='INCLUDED')
                        """, (work_item.subject_id, work_item.range_run_id,
                                 psycopg2.extras.Json(work_item.subject_ref.model_dump(mode="json"))),
                    )
                elif work_item.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE:
                    cur.execute(
                        """
                        SELECT episode.symbol,
                               COALESCE(episode.exit_decision_trade_date, episode.decision_trade_date)
                                    AS end_decision_trade_date,
                               (episode.recommendation_state = 'EXITED') AS episode_closed
                        FROM app.advisory_historical_range_episode_snapshot episode
                        JOIN app.advisory_historical_range_list_version list
                          ON list.list_version_id = episode.list_version_id
                        JOIN app.advisory_historical_range_day_run day
                          ON day.day_run_id = list.day_run_id
                        WHERE episode.episode_id = %s
                          AND episode.range_run_id = %s
                          AND day.day_receipt_ref = %s
                        """,
                        (
                            work_item.subject_id,
                            work_item.range_run_id,
                            psycopg2.extras.Json(
                                work_item.subject_ref.model_dump(mode="json")
                            ),
                        ),
                    )
                else:
                    raise ValueError("raw valuation input is only valid for candidate, list member or episode subjects")
                rows = tuple(dict(row) for row in cur.fetchall())
            conn.rollback()
        if len(rows) != 1:
            raise ValueError("R4 outcome subject metadata is unavailable or ambiguous")
        return rows[0]


class HistoricalRangeOutcomePolicyProvider(Protocol):
    def load(self, policy_bundle_hash: str) -> HistoricalRangeValuationPolicySetV1: ...


def calculation_projections(work_item, policy):
    if work_item.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
        allowed = {
            projection
            for projections in policy.bundle.projections_by_horizon.values()
            for projection in projections
        }
    else:
        allowed = set(policy.bundle.projections_by_horizon.get(work_item.horizon_trade_days, ()))
    if work_item.projection is HistoricalRangeOutcomeProjection.RECOMMENDATION:
        allowed &= {
            Projection.RETURN_GROSS,
            Projection.RETURN_NET_ABSOLUTE,
            Projection.RETURN_NET_EXCESS,
            Projection.PATH_MFE,
            Projection.PATH_MAE,
        }
    else:
        allowed &= {
            Projection.RETURN_GROSS,
            Projection.RETURN_NET_ABSOLUTE,
            Projection.RETURN_NET_EXCESS,
            Projection.EXECUTABLE_MFE,
            Projection.EXECUTABLE_MAE,
        }
    if not allowed:
        raise ValueError("frozen policy has no calculation projections for the requested group")
    return allowed


class FrozenHistoricalRangeOutcomeInputFactory:
    """Build typed valuation inputs from immutable subject/policy providers."""

    def __init__(
        self,
        *,
        subject_provider: HistoricalRangeOutcomeSubjectInputProvider,
        policy_provider: HistoricalRangeOutcomePolicyProvider,
    ) -> None:
        self._subject_provider = subject_provider
        self._policy_provider = policy_provider
        self._input_cache: OrderedDict[tuple, tuple[HistoricalRangeOutcomeSubjectInputV1, HistoricalRangeValuationPolicySetV1]] = OrderedDict()
        self._source_requests = OrderedDict()

    def release_valuation_sources(self):
        self._input_cache.clear()
        self._source_requests.clear()
        release = getattr(self._subject_provider, "release_valuation_sources", None)
        if release is not None:
            release()

    @staticmethod
    def _valuation_input_key(work_item):
        if isinstance(work_item, CompactOutcomeWorkItem):
            return work_item.valuation_input_key
        return tuple(getattr(work_item, name) for name in type(work_item).model_fields
                     if name not in {"projection", "outcome_logical_id", "outcome_input_hash"})

    def _subject_and_policy(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> tuple[HistoricalRangeOutcomeSubjectInputV1, HistoricalRangeValuationPolicySetV1]:
        key = self._valuation_input_key(work_item)
        cached = self._input_cache.get(key)
        if cached is not None:
            self._input_cache.move_to_end(key)
            return cached
        subject = self._subject_provider.load(work_item)
        if (
            subject.source_artifact_ref_set_hash
            != work_item.source_artifact_ref_set_hash
        ):
            raise ValueError("subject source artifact set differs from the planned work item")
        policy = self._policy_provider.load(work_item.policy_bundle_hash)
        if policy.bundle.policy_bundle_hash != work_item.policy_bundle_hash:
            raise ValueError("policy provider returned a different frozen policy bundle")
        self._input_cache[key] = (subject, policy)
        if len(self._input_cache) > 256:
            self._input_cache.popitem(last=False)
        return subject, policy

    def source_request(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeSymbolPathRequestV1:
        key = self._valuation_input_key(work_item)
        cached = self._source_requests.get(key)
        if cached is not None:
            self._source_requests.move_to_end(key)
            return cached[0]
        subject, policy = self._subject_and_policy(work_item)
        timeline = self.timeline(work_item)
        # Future bars are intentionally not requested before their label cutoff;
        # the shared core then emits NOT_DUE/MATURING instead of a fabricated value.
        end_trade_date = min(timeline[3], work_item.label_as_of_trade_date)
        observed_at = max(member.available_at_min for member in subject.source_revision_set.members)
        request_type = CompactSymbolPathRequest if isinstance(subject.source_revision_set, CompactSourceRevisionSet) else HistoricalRangeSymbolPathRequestV1
        request = request_type(
            symbol=subject.owner.symbol,
            start_trade_date=timeline[0],
            end_trade_date=end_trade_date,
            label_as_of_trade_date=work_item.label_as_of_trade_date,
            source_available_at=observed_at,
            price_source=subject.price_source,
            adjustment_source=subject.adjustment_source,
            tradability_source=subject.tradability_source,
            expected_source_revision_set_hash=subject.price_source_revision_hash or work_item.source_revision_set_hash,
        )
        request_hash = request.request_hash if isinstance(request, CompactSymbolPathRequest) else canonical_json_sha256(request.model_dump(mode="json"))
        self._source_requests[key] = (request, request_hash)
        if len(self._source_requests) > 256:
            self._source_requests.popitem(last=False)
        return request

    def calculation_requests(
        self,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        source: HistoricalRangeSymbolPathReceiptV1,
    ) -> Mapping[Projection, HistoricalRangeOutcomeCalculationRequestV1]:
        subject, policy = self._subject_and_policy(work_item)
        self.source_request(work_item)
        request_key = self._valuation_input_key(work_item)
        if source.request_hash != self._source_requests[request_key][1]:
            raise ValueError("source receipt does not match the frozen source request")
        if source.source_revision_set_hash != (subject.price_source_revision_hash or work_item.source_revision_set_hash):
            raise ValueError("source receipt revision set differs from the planned market path")
        return self.build_calculation_requests(work_item, source, subject, policy)

    @staticmethod
    def build_calculation_requests(work_item, source, subject, policy):
        allowed = calculation_projections(work_item, policy)
        compact = isinstance(work_item, CompactOutcomeWorkItem) and work_item.evaluation_window_type is HistoricalRangeEvaluationWindowType.FIXED_HORIZON
        request_type = CompactCalculationRequest if compact else HistoricalRangeOutcomeCalculationRequestV1
        benchmark_failure = ()
        if isinstance(subject.benchmark, HistoricalRangeBenchmarkInput) and subject.benchmark.reason_code:
            benchmark_failure = (MissingSourceReceipt(source_role="BENCHMARK",
                source_revision_set_hash=subject.source_revision_set.source_revision_set_hash,
                failure_observed_at=subject.label_as_of_ts, reason_code=subject.benchmark.reason_code),)
        requests = {
            projection: request_type(
                owner=subject.owner,
                policies=policy,
                evaluation_window_type=work_item.evaluation_window_type,
                horizon_trading_days=work_item.horizon_trade_days,
                projection=projection,
                label_as_of_ts=subject.label_as_of_ts,
                label_source_revision_set=subject.source_revision_set,
                price_path=source.price_path,
                corporate_actions=subject.corporate_actions,
                terminal=subject.terminal,
                benchmark=subject.benchmark,
                missing_source_receipts=benchmark_failure,
            )
            for projection in sorted(allowed, key=lambda item: item.value)
        }
        return requests

    def timeline(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> tuple[date, date, date, date]:
        subject, policy = self._subject_and_policy(work_item)
        if work_item.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
            if subject.lifecycle_timeline is None:
                raise ValueError("episode subject lacks its exact lifecycle timeline")
            return subject.lifecycle_timeline
        return policy.calendar.timeline(
            decision_date=work_item.decision_trade_date,
            horizon_trading_days=work_item.horizon_trade_days,
        )

    def episode_closed(self, work_item: HistoricalRangeOutcomeWorkItemV1) -> bool:
        subject, _policy = self._subject_and_policy(work_item)
        return subject.episode_closed


class HistoricalRangeOutcomeInputFactory(Protocol):
    def source_request(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeSymbolPathRequestV1: ...

    def calculation_requests(
        self,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        source: HistoricalRangeSymbolPathReceiptV1,
    ) -> Mapping[Projection, OutcomeCalculationRequest | HistoricalRangeOutcomeCalculationRequestV1]: ...

    def timeline(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> tuple[date, date, date, date]: ...

    def episode_closed(self, work_item: HistoricalRangeOutcomeWorkItemV1) -> bool: ...


class HistoricalRangeAggregateOutcomeProvider(Protocol):
    def list_child_outcomes_for_aggregate(
        self, *, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> tuple[HistoricalRangeOutcomeFactV1, ...]: ...

    def list_child_outcomes_for_identity(
        self,
        *,
        range_run_id: str,
        subject_type: HistoricalRangeOutcomeSubjectType,
        subject_id: str,
        projection: HistoricalRangeOutcomeProjection,
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
        policy_bundle_hash: str,
        label_as_of_trade_date: date,
    ) -> tuple[HistoricalRangeOutcomeFactV1, ...]: ...


class PostgresHistoricalRangeOutcomeInputIdentityResolver:
    """Freeze DB source revisions or exact aggregate children before work hashing."""

    def __init__(
        self,
        *,
        source_provider: PostgresHistoricalRangeOutcomeSourceProvider,
        aggregate_provider: HistoricalRangeAggregateOutcomeProvider,
        compact_sources: bool = False,
        benchmark_provider=None,
    ) -> None:
        self._source_provider = source_provider
        self._aggregate_provider = aggregate_provider
        self._compact_sources = compact_sources
        self._benchmark_provider = benchmark_provider

    def benchmark_for_timeline(self, timeline, subject_type=None):
        result = (self._benchmark_provider.get(timeline[0], timeline[1], timeline[3])
                  if self._benchmark_provider is not None else None)
        if (self._benchmark_provider is not None and result is None
                and subject_type in {HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER}):
            raise ValueError("frozen benchmark manifest lacks the required decision window")
        return result

    def begin_slice(self):
        reset = getattr(self._aggregate_provider, "begin_snapshot", None)
        if reset is not None:
            reset()

    def resolve(
        self,
        *,
        request: Any,
        seed: HistoricalRangeOutcomeSubjectSeedV1,
        projection: HistoricalRangeOutcomeProjection,
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
        timeline: tuple[date, date, date, date],
    ) -> HistoricalRangeOutcomeInputIdentityV1:
        self._source_provider.begin_operation(str(request.request_hash))
        if seed.subject_type in {
            HistoricalRangeOutcomeSubjectType.CANDIDATE,
            HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
            HistoricalRangeOutcomeSubjectType.EPISODE,
        }:
            if seed.symbol is None:
                raise ValueError("raw outcome subject lacks its immutable symbol")
            label_as_of_ts = datetime.combine(
                request.label_as_of_trade_date,
                time(23, 59, 59),
                tzinfo=UTC,
            )
            resolve = self._source_provider.resolve_source_revision_bundle
            if self._compact_sources and seed.subject_type in {
                HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
            }:
                resolve = getattr(self._source_provider, "resolve_compact_source_revision_bundle", resolve)
            bundle = resolve(
                symbol=seed.symbol,
                start_trade_date=timeline[0],
                end_trade_date=min(timeline[3], request.label_as_of_trade_date),
                label_as_of_ts=label_as_of_ts,
            )
            benchmark = self.benchmark_for_timeline(timeline, seed.subject_type)
            bundle, _ = bind_benchmark_source(bundle, benchmark)
            refs = tuple((*seed.source_revision_refs, request.policy_bundle_ref,
                          *((benchmark.artifact_ref,) if benchmark is not None else ())))
            source_hash = bundle.source_revision_set.source_revision_set_hash
        else:
            children = self._aggregate_provider.list_child_outcomes_for_identity(
                range_run_id=seed.range_run_id,
                subject_type=seed.subject_type,
                subject_id=seed.subject_id,
                projection=projection,
                evaluation_window_type=evaluation_window_type,
                horizon_trade_days=horizon_trade_days,
                policy_bundle_hash=request.policy_bundle_hash,
                label_as_of_trade_date=request.label_as_of_trade_date,
            )
            child_refs = tuple(item.outcome_artifact_ref for item in children)
            refs = tuple(
                (*seed.source_revision_refs, request.policy_bundle_ref, *child_refs)
            )
            source_hash = canonical_json_sha256(
                [item.model_dump(mode="json") for item in child_refs]
            )
        identity_type = CompactOutcomeInputIdentity if self._compact_sources else HistoricalRangeOutcomeInputIdentityV1
        return identity_type(source_revision_refs=refs, source_revision_set_hash=source_hash)


class HistoricalRangeAggregateOutcomeEvaluator:
    """Aggregate list/range outcomes from frozen child outcome artifacts only."""

    def __init__(
        self,
        *,
        provider: HistoricalRangeAggregateOutcomeProvider,
        artifact_store: HistoricalRangeArtifactStore,
        policy_provider: HistoricalRangeOutcomePolicyProvider | None = None,
    ) -> None:
        self._provider = provider
        self._artifact_store = artifact_store
        self._policy_provider = policy_provider

    def evaluate(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeProjectionResultV1:
        children = self._provider.list_child_outcomes_for_aggregate(work_item=work_item)
        child_source_hash = canonical_json_sha256(
            [
                item.outcome_artifact_ref.model_dump(mode="json")
                for item in children
            ]
        )
        if child_source_hash != work_item.source_revision_set_hash:
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_REVISION_CONFLICT",
                "aggregate child outcome set changed after work-item planning",
                context={
                    "range_run_id": work_item.range_run_id,
                    "subject_id": work_item.subject_id,
                },
            )
        if any(
            child.maturity_status is HistoricalRangeOutcomeStatus.FAILED
            for child in children
        ):
            return HistoricalRangeProjectionResultV1(
                projection_group=work_item.projection,
                evaluation_window_type=work_item.evaluation_window_type,
                horizon_trade_days=work_item.horizon_trade_days,
                maturity_status=HistoricalRangeOutcomeStatus.FAILED,
                reason_codes=("CHILD_OUTCOME_FAILED",),
            )
        fine: dict[Projection, list[tuple[HistoricalRangeOutcomeFactV1, Any]]] = {}
        for child in children:
            compact = getattr(child, "calculations", None)
            if compact is not None:
                for calculation in compact:
                    fine.setdefault(calculation.projection, []).append((child, calculation))
                continue
            artifact = child.validated_artifact
            if not HistoricalRangeArtifactStore.is_bundle_ref(child.outcome_artifact_ref):
                envelope = self._artifact_store.load_readonly(child.outcome_artifact_ref)
                if envelope.payload != child.canonical_outcome_json:
                    raise ValueError("aggregate child outcome fact differs from its exact artifact")
            for raw in artifact.calculation_results:
                calculation = (
                    HistoricalRangeAggregateCalculationResultV1.model_validate(raw)
                    if raw.get("calculation_kind") == "AGGREGATE_COHORT"
                    else OutcomeCalculationResult.model_validate(raw)
                )
                fine.setdefault(calculation.projection, []).append((child, calculation))
        if self._policy_provider is not None:
            policy = self._policy_provider.load(work_item.policy_bundle_hash)
            projections = sorted(calculation_projections(work_item, policy), key=lambda item: item.value)
            if set(fine) - set(projections):
                raise HistoricalRangeOutcomeSourceError(
                    "ADVISORY_HR_OUTCOME_CHILD_CALCULATION_CONFLICT",
                    "aggregate child carries a projection outside the frozen policy",
                )
        elif children:
            projections = sorted(fine, key=lambda item: item.value)
        else:
            raise ValueError("empty aggregate requires the frozen calculation projection catalog")
        compact_refs = None
        if isinstance(work_item, CompactOutcomeWorkItem):
            refs = tuple(sorted((child.outcome_artifact_ref for child in children),
                                key=lambda ref: ref.semantic_content_hash))
            if len({ref.semantic_content_hash for ref in refs}) != len(refs):
                raise ValueError("aggregate child outcome refs must be unique")
            compact_refs = (refs, [ref.model_dump(mode="json") for ref in refs])
        results = tuple(
            self._aggregate_projection(
                work_item=work_item,
                projection=projection,
                children=children,
                values=fine.get(projection, []),
                compact_refs=compact_refs,
            )
            for projection in projections
        )
        statuses = {item.maturity_status for item in results}
        maturity = _aggregate_maturity(statuses)
        next_refresh = None
        if maturity in {
            HistoricalRangeOutcomeStatus.NOT_DUE,
            HistoricalRangeOutcomeStatus.MATURING,
        }:
            next_refresh = min(
                item.next_refresh_trade_date
                for item in results
                if item.next_refresh_trade_date is not None
            )
        if compact_refs is not None:
            calculation_bytes = primitive_bytes(tuple(item.payload for item in results))
            reasons = {reason for result in results for reason in result.reason_codes}
            if not children:
                reasons.add("VALID_EMPTY_CHILD_OUTCOME_SET")
            return CompactProjectionResult(
                work_item.projection, work_item.evaluation_window_type, work_item.horizon_trade_days,
                maturity, next_refresh, results, sha256(calculation_bytes).hexdigest(),
                tuple(sorted(reasons)), calculation_bytes,
            )
        return HistoricalRangeProjectionResultV1(
            projection_group=work_item.projection,
            evaluation_window_type=work_item.evaluation_window_type,
            horizon_trade_days=work_item.horizon_trade_days,
            maturity_status=maturity,
            next_refresh_trade_date=next_refresh,
            calculation_results=results,
            reason_codes=("VALID_EMPTY_CHILD_OUTCOME_SET",) if not children else (),
        )

    def _aggregate_projection(
        self,
        *,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        projection: Projection,
        children: tuple[HistoricalRangeOutcomeFactV1, ...],
        values: list[tuple[HistoricalRangeOutcomeFactV1, Any]],
        compact_refs=None,
    ) -> HistoricalRangeAggregateCalculationResultV1:
        expected_refs = {child.outcome_artifact_ref.semantic_content_hash for child in children}
        actual_refs = {child.outcome_artifact_ref.semantic_content_hash for child, _item in values}
        if (
            len(expected_refs) != len(children)
            or len(values) != len(children)
            or actual_refs != expected_refs
            or any(
                item.projection is not projection
                or item.horizon_trading_days != work_item.horizon_trade_days
                for _child, item in values
            )
        ):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_CHILD_CALCULATION_CONFLICT",
                "aggregate requires exactly one matching calculation per frozen child",
            )
        # A child's outer status includes sibling projections (e.g. pending
        # excess benchmark). Derive this cohort's status from this projection's
        # calculation only, using the same native mapping as leaf results.
        projection_statuses = [map_historical_range_maturity(item) for _child, item in values]
        counts = {status.value.lower(): 0 for status in HistoricalRangeOutcomeStatus}
        for status in projection_statuses:
            counts[status.value.lower()] += 1
        counts["eligible_total"] = len(children)
        statuses = set(projection_statuses)
        maturity = _aggregate_maturity(statuses) if statuses else HistoricalRangeOutcomeStatus.CENSORED
        numeric = [
            item.projection_value_decimal
            for _child, item in values
            if item.projection_value_decimal is not None
        ]
        value = None
        if (
            children
            and len(numeric) == len(children)
            and maturity
            in {
                HistoricalRangeOutcomeStatus.COMPLETE,
                HistoricalRangeOutcomeStatus.TERMINAL,
            }
        ):
            value = sum(numeric, Decimal("0")) / Decimal(len(numeric))
        elif maturity in {
            HistoricalRangeOutcomeStatus.COMPLETE,
            HistoricalRangeOutcomeStatus.TERMINAL,
        }:
            maturity = HistoricalRangeOutcomeStatus.CENSORED
        next_dates = [
            item.next_refresh_trade_date
            if isinstance(item.maturity_status, HistoricalRangeOutcomeStatus)
            else item.scheduled_maturity_ts.date()
            for (_child, item), status in zip(values, projection_statuses)
            if status in {HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING}
        ]
        next_refresh = min(next_dates) if maturity in {
            HistoricalRangeOutcomeStatus.NOT_DUE,
            HistoricalRangeOutcomeStatus.MATURING,
        } and next_dates else None
        if maturity in {
            HistoricalRangeOutcomeStatus.NOT_DUE,
            HistoricalRangeOutcomeStatus.MATURING,
        } and next_refresh is None:
            next_refresh = work_item.label_as_of_trade_date
        decision_dates = [
            getattr(item, "decision_trade_date") for _child, item in values
        ]
        fields = dict(
            projection=projection,
            horizon_trading_days=work_item.horizon_trade_days,
            decision_trade_date=min(decision_dates) if decision_dates else work_item.decision_trade_date,
            maturity_status=maturity,
            projection_value_decimal=value,
            next_refresh_trade_date=next_refresh,
            maturity_coverage=counts,
            reason_codes=tuple(sorted({reason for _child, item in values for reason in item.reason_codes})),
        )
        if compact_refs is not None:
            refs, payloads = compact_refs
            return CompactAggregateCalculation.create(child_outcome_refs=refs, child_ref_payloads=payloads, **fields)
        return HistoricalRangeAggregateCalculationResultV1(
            child_outcome_refs=tuple(child.outcome_artifact_ref for child in children), **fields,
        )


class PostgresHistoricalRangeOutcomeEvaluator:
    """Evaluate exact work items without consulting mutable/current tables."""

    def __init__(
        self,
        *,
        source_provider: PostgresHistoricalRangeOutcomeSourceProvider,
        input_factory: HistoricalRangeOutcomeInputFactory,
        aggregate_evaluator: HistoricalRangeAggregateOutcomeEvaluator | None = None,
        compact_results: bool = False,
    ) -> None:
        self._source_provider = source_provider
        self._input_factory = input_factory
        self._aggregate_evaluator = aggregate_evaluator
        self._compact_results = compact_results
        self._parallel_pool = None
        self._parallel_failed = False
        self.parallel_worker_metrics = []

    def submit_initial_slice(self, items, *, resolved_request_hash, request_hash, artifact_root):
        """Prepare verified source inputs and submit an independent candidate slice.

        The controller owns leases and all durable database changes.
        """
        if (not self._compact_results or self._parallel_failed or len(items) < 500
                or not all(isinstance(item, InitialCandidateWork)
                    and item.subject_type in {HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER}
                    and item.revision_reason is HistoricalRangeOutcomeRevisionReason.INITIAL
                    for item in items)):
            return None
        if self._parallel_pool is None:
            self._parallel_pool = ProcessPoolExecutor(
                max_workers=3, mp_context=multiprocessing.get_context("spawn"),
            )
        try:
            self._source_provider.begin_operation(request_hash)
            grouped = {}
            for item in items:
                grouped.setdefault((item.range_run_id, item.subject_id), []).append(item)
            prepared = []
            policies = {}
            for group in grouped.values():
                first = group[0]
                policy = policies.get(first.policy_bundle_hash)
                if policy is None:
                    policy = self._input_factory._policy_provider.load(first.policy_bundle_hash)
                    policies[first.policy_bundle_hash] = policy
                owner = self._input_factory._subject_provider.initial_candidate_owner(first)
                end = min(max(item.timeline[3] for item in group), first.label_as_of_trade_date)
                snapshot = self._source_provider.frozen_worker_window(
                    symbol=first.seed.symbol, start_trade_date=first.timeline[0],
                    end_trade_date=end, label_as_of_trade_date=first.label_as_of_trade_date,
                )
                data = (owner, policy, snapshot, end)
                prepared.extend((item, data) for item in group)
            return self._parallel_pool.submit(
                publish_candidate_batch, tuple(prepared), resolved_request_hash, str(artifact_root),
            )
        except Exception:
            logger.exception("parallel historical candidate preparation failed; retrying the exact slice serially")
            self._parallel_failed = True
            return None

    def finish_initial_slice(self, future, items, *, resolved_request_hash):
        try:
            return CandidateBatchTransport(future.result(), tuple(items), resolved_request_hash)
        except Exception:
            # No worker appends database facts. Retry through the complete
            # serial calculation and publication path, with the same inputs.
            logger.exception("parallel historical candidate slice failed; retrying the exact slice serially")
            self._parallel_failed = True
            return None

    def close_parallel(self):
        if self._parallel_pool is not None:
            self._parallel_pool.shutdown(wait=True, cancel_futures=True)
            self._parallel_pool = None

    def release_valuation_sources(self):
        self.close_parallel()
        self.begin_slice()
        release_inputs = getattr(self._input_factory, "release_valuation_sources", None)
        if release_inputs is not None:
            release_inputs()
        release = getattr(self._source_provider, "release_valuation_sources", None)
        if release is not None:
            release()

    def begin_slice(self):
        if self._aggregate_evaluator is not None:
            reset = getattr(self._aggregate_evaluator._provider, "begin_snapshot", None)
            if reset is not None:
                reset()

    def evaluate(
        self, work_item: HistoricalRangeOutcomeWorkItemV1
    ) -> HistoricalRangeProjectionResultV1:
        if work_item.subject_type in {
            HistoricalRangeOutcomeSubjectType.LIST_VERSION,
            HistoricalRangeOutcomeSubjectType.RANGE,
        }:
            if self._aggregate_evaluator is None:
                raise ValueError("list/range outcome requires the aggregate evaluator")
            return self._aggregate_evaluator.evaluate(work_item)
        source = self._source_provider.load_symbol_path(
            self._input_factory.source_request(work_item)
        )
        requests = self._input_factory.calculation_requests(work_item, source)
        if not requests:
            raise ValueError("R4 outcome evaluator received no typed projection requests")
        timeline = self._input_factory.timeline(work_item)
        if work_item.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
            return EpisodeLifecycleOutcomeEngine(valuation_core=HistoricalRangeBatchValuationCore(compact_results=self._compact_results)).calculate(
                projection_group=work_item.projection,
                requests=requests,
                timeline=timeline,
                episode_closed=self._input_factory.episode_closed(work_item),
            )
        if work_item.projection is HistoricalRangeOutcomeProjection.RECOMMENDATION:
            return RecommendationPathOutcomeEngine(valuation_core=HistoricalRangeBatchValuationCore(compact_results=self._compact_results)).calculate(
                requests=requests,
                timeline=timeline,
                evaluation_window_type=work_item.evaluation_window_type,
                horizon_trade_days=work_item.horizon_trade_days,
            )
        return ExecutablePathOutcomeEngine(valuation_core=HistoricalRangeBatchValuationCore(compact_results=self._compact_results)).calculate(
            requests=requests,
            timeline=timeline,
            evaluation_window_type=work_item.evaluation_window_type,
            horizon_trade_days=work_item.horizon_trade_days,
        )


def _aggregate_maturity(
    statuses: set[HistoricalRangeOutcomeStatus],
) -> HistoricalRangeOutcomeStatus:
    if HistoricalRangeOutcomeStatus.FAILED in statuses:
        return HistoricalRangeOutcomeStatus.FAILED
    if HistoricalRangeOutcomeStatus.MATURING in statuses:
        return HistoricalRangeOutcomeStatus.MATURING
    if HistoricalRangeOutcomeStatus.NOT_DUE in statuses:
        return HistoricalRangeOutcomeStatus.NOT_DUE
    if HistoricalRangeOutcomeStatus.CENSORED in statuses:
        return HistoricalRangeOutcomeStatus.CENSORED
    if HistoricalRangeOutcomeStatus.TERMINAL in statuses:
        return HistoricalRangeOutcomeStatus.TERMINAL
    return HistoricalRangeOutcomeStatus.COMPLETE
