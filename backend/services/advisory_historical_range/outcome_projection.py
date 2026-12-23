"""Pure Phase 1R outcome projections over the shared Phase 1 valuation core."""

from __future__ import annotations

from datetime import date, datetime
from dataclasses import dataclass, replace
from bisect import bisect_left
from functools import lru_cache
from types import SimpleNamespace
from hashlib import sha256
import orjson
from decimal import Decimal
from typing import Any, Iterable, Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from backend.services.advisory_historical_range.canonical import (
    canonical_json_sha256,
    canonicalize,
)
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeArtifactV2,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRevisionReason,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeWorkItemV1,
    derive_prefixed_id,
    require_sha256,
)
from .outcome_benchmark import HistoricalRangeBenchmarkInput
from .outcome_fast_contract import CompactOutcomeArtifact, CompactOutcomeFact, primitive_bytes
from backend.services.historical_storage_core.fast_canonical import normalize_json_tree, normalize_json_value
from .outcome_source_fast import CompactDailyBar, CompactPricePath
from backend.services.advisory_phase1.label_policy import Projection
from backend.services.advisory_phase1.outcome_engine import (
    EntryStatus,
    MaturityStatus,
    OutcomeCalculationRequest,
    OutcomeCalculationResult,
    OutcomeEventStatus,
    PositionPathValuationCore,
    TerminalDisposition, OutcomeContractError, REASON_CALENDAR_INVALID, REASON_SOURCE_INCOMPLETE, REASON_ENTRY_UNAVAILABLE,
    _KnownUnavailable, _MissingInput, CalculationEvidenceBundle,
    CALCULATION_EVIDENCE_SCHEMA_VERSION, OUTCOME_CALCULATION_SCHEMA_VERSION,
    _normalized_reasons, _outcome_policy_bundle_hash,
)


_RECOMMENDATION_PROJECTIONS = {
    Projection.RETURN_GROSS,
    Projection.RETURN_NET_ABSOLUTE,
    Projection.RETURN_NET_EXCESS,
    Projection.PATH_MFE,
    Projection.PATH_MAE,
}
_EXECUTABLE_PROJECTIONS = {
    Projection.RETURN_GROSS,
    Projection.RETURN_NET_ABSOLUTE,
    Projection.RETURN_NET_EXCESS,
    Projection.EXECUTABLE_MFE,
    Projection.EXECUTABLE_MAE,
}


class HistoricalRangeProjectionError(ValueError):
    pass


class HistoricalRangeAggregateCalculationResultV1(BaseModel):
    """One list/range cohort projection derived only from child outcomes."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    calculation_kind: Literal["AGGREGATE_COHORT"] = "AGGREGATE_COHORT"
    projection: Projection
    horizon_trading_days: int = Field(ge=0)
    decision_trade_date: date
    maturity_status: HistoricalRangeOutcomeStatus
    projection_value_decimal: Decimal | None = None
    next_refresh_trade_date: date | None = None
    child_outcome_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    maturity_coverage: dict[str, int]
    reason_codes: tuple[str, ...] = ()
    maturity_coverage_hash: str | None = Field(default=None, min_length=64, max_length=64)
    calculation_evidence_hash: str | None = Field(default=None, min_length=64, max_length=64)

    @field_validator("maturity_coverage_hash", "calculation_evidence_hash")
    @classmethod
    def _hash(cls, value: str | None, info: Any) -> str | None:
        return require_sha256(value, field_name=info.field_name) if value is not None else None

    @model_validator(mode="after")
    def _closure(self) -> "HistoricalRangeAggregateCalculationResultV1":
        refs = tuple(sorted(self.child_outcome_refs, key=lambda item: item.semantic_content_hash))
        if len(refs) != len({item.semantic_content_hash for item in refs}):
            raise ValueError("aggregate child outcome refs must be unique")
        if self.maturity_coverage.get("eligible_total") != len(refs):
            raise ValueError("aggregate maturity coverage differs from child outcome set")
        terminal = self.maturity_status in {
            HistoricalRangeOutcomeStatus.COMPLETE,
            HistoricalRangeOutcomeStatus.TERMINAL,
        }
        if terminal != (self.projection_value_decimal is not None):
            raise ValueError("aggregate numeric value must match complete/terminal maturity")
        if self.maturity_status in {
            HistoricalRangeOutcomeStatus.NOT_DUE,
            HistoricalRangeOutcomeStatus.MATURING,
        }:
            if self.next_refresh_trade_date is None:
                raise ValueError("incomplete aggregate requires next refresh date")
        elif self.next_refresh_trade_date is not None:
            raise ValueError("terminal aggregate cannot retain next refresh date")
        coverage_hash = canonical_json_sha256(self.maturity_coverage)
        if self.maturity_coverage_hash is not None and self.maturity_coverage_hash != coverage_hash:
            raise ValueError("aggregate maturity coverage hash differs")
        evidence_hash = canonical_json_sha256(
            {
                "projection": self.projection.value,
                "horizon_trading_days": self.horizon_trading_days,
                "decision_trade_date": self.decision_trade_date,
                "maturity_status": self.maturity_status.value,
                "projection_value_decimal": self.projection_value_decimal,
                "next_refresh_trade_date": self.next_refresh_trade_date,
                "reason_codes": sorted(set(self.reason_codes)),
                "child_outcome_refs": [item.model_dump(mode="json") for item in refs],
                "maturity_coverage_hash": coverage_hash,
            }
        )
        if self.calculation_evidence_hash is not None and self.calculation_evidence_hash != evidence_hash:
            raise ValueError("aggregate calculation evidence hash differs")
        object.__setattr__(self, "child_outcome_refs", refs)
        object.__setattr__(self, "reason_codes", tuple(sorted(set(self.reason_codes))))
        object.__setattr__(self, "maturity_coverage_hash", coverage_hash)
        object.__setattr__(self, "calculation_evidence_hash", evidence_hash)
        return self


class HistoricalRangeProjectionResultV1(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    projection_group: HistoricalRangeOutcomeProjection
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trade_days: int = Field(ge=0)
    maturity_status: HistoricalRangeOutcomeStatus
    next_refresh_trade_date: date | None = None
    calculation_results: tuple[
        OutcomeCalculationResult | HistoricalRangeAggregateCalculationResultV1, ...
    ] = ()
    calculation_result_set_hash: str | None = Field(default=None, min_length=64, max_length=64)
    reason_codes: tuple[str, ...] = ()

    @field_validator("calculation_result_set_hash")
    @classmethod
    def _hash(cls, value: str | None) -> str | None:
        return require_sha256(value, field_name="calculation_result_set_hash") if value is not None else None

    @model_validator(mode="after")
    def _closure(self) -> "HistoricalRangeProjectionResultV1":
        results = tuple(sorted(self.calculation_results, key=lambda item: item.projection.value))
        if self.maturity_status is HistoricalRangeOutcomeStatus.FAILED:
            if results or not self.reason_codes or self.next_refresh_trade_date is not None:
                raise ValueError("FAILED projection requires reasons, no result, and no refresh date")
            digest = canonical_json_sha256([])
            if self.calculation_result_set_hash is not None and self.calculation_result_set_hash != digest:
                raise ValueError("failed projection result-set hash is invalid")
            object.__setattr__(self, "calculation_result_set_hash", digest)
            object.__setattr__(self, "reason_codes", tuple(sorted(set(self.reason_codes))))
            return self
        if len(results) != len({item.projection for item in results}):
            raise ValueError("projection calculation results must be unique")
        statuses = {map_historical_range_maturity(item) for item in results}
        expected = _combine_maturity(statuses)
        if self.maturity_status is not expected:
            raise ValueError("outer maturity does not match calculation results")
        if expected in {HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING}:
            scheduled = [
                item.scheduled_maturity_ts.date()
                if isinstance(item, OutcomeCalculationResult)
                else item.next_refresh_trade_date
                for item in results
                if map_historical_range_maturity(item)
                in {HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING}
            ]
            if any(item is None for item in scheduled):
                raise ValueError("incomplete projection result lacks refresh date")
            expected_refresh = min(scheduled)
            if self.next_refresh_trade_date != expected_refresh:
                raise ValueError("incomplete projection requires the earliest exact refresh date")
        elif self.next_refresh_trade_date is not None:
            raise ValueError("terminal projection cannot retain a next refresh date")
        calculations = tuple(canonicalize(item.model_dump(mode="python")) for item in results)
        digest = canonical_json_sha256(calculations)
        if self.calculation_result_set_hash is not None and self.calculation_result_set_hash != digest:
            raise ValueError("calculation_result_set_hash does not match results")
        reasons = tuple(sorted({reason for result in results for reason in result.reason_codes} | set(self.reason_codes)))
        object.__setattr__(self, "calculation_results", results)
        object.__setattr__(self, "calculation_result_set_hash", digest)
        object.__setattr__(self, "reason_codes", reasons)
        return self


class HistoricalRangeCalculationEvidenceBundle(CalculationEvidenceBundle):
    @model_validator(mode="after")
    def _derive_hash(self):
        if self.schema_version != CALCULATION_EVIDENCE_SCHEMA_VERSION:
            raise ValueError("unsupported calculation evidence schema version")
        # This range-only evidence payload is already normalized using the
        # byte-equivalent historical canonical contract.
        digest = canonical_json_sha256({"schema_version": self.schema_version, "evidence_payload": self.evidence_payload})
        if self.evidence_hash is not None and self.evidence_hash != digest:
            raise ValueError("calculation evidence hash does not match canonical payload")
        object.__setattr__(self, "evidence_hash", digest)
        return self


def _normalized_json_hash(payload):
    return sha256(orjson.dumps(payload, option=orjson.OPT_SORT_KEYS)).hexdigest()


@lru_cache(maxsize=4096)
def _owner_fields(owner):
    return tuple(canonicalize(owner.model_dump(mode="python")).items())


@dataclass(frozen=True, slots=True)
class CompactCashflowResult:
    terminal_value_yuan: Decimal
    payload: dict[str, Any]

    @classmethod
    def create(cls, values, *, evidence_only_field):
        persisted = {key: value for key, value in values.items() if key != evidence_only_field}
        if any(not value.is_finite() for value in persisted.values()):
            raise ValueError("valuation cashflow must contain finite decimals")
        if any(persisted[key] < 0 for key in (
            "entry_quantity", "exit_quantity", "buy_notional_yuan", "sell_notional_yuan",
            "buy_fee_yuan", "sell_fee_yuan", "entry_cash_yuan", "residual_cash_yuan",
        )):
            raise ValueError("valuation cashflow quantities, notionals, fees and residual cash must be nonnegative")
        if persisted["buy_execution_price_yuan"] <= 0 or persisted["sell_execution_price_yuan"] <= 0:
            raise ValueError("valuation execution prices must be positive")
        normalized = normalize_json_tree(values)
        digest = _normalized_json_hash(normalized)
        del normalized[evidence_only_field]
        normalized["cost_breakdown_hash"] = digest
        return cls(persisted["terminal_value_yuan"], normalized)


@dataclass(frozen=True, slots=True)
class CompactPositionResult:
    """Range-only projection output of the shared valuation formulas."""

    payload: dict[str, Any]
    projection: Projection
    maturity_status: MaturityStatus
    outcome_event_status: OutcomeEventStatus
    entry_status: EntryStatus
    scheduled_maturity_ts: datetime
    missing_source_receipt_hash: str | None
    observed_holding_trading_days: int | None
    exit_trade_date: date | None
    intended_entry_trade_date: date
    reason_codes: tuple[str, ...]

    @classmethod
    def create(cls, fields, group_evidence, evidence_template, normalization_cache):
        maturity = fields["maturity_status"]
        projection = fields["projection"]
        value, event = fields["projection_value_decimal"], fields["projection_event_code"]
        for key in ("scheduled_maturity_ts", "source_closed_at", "event_closed_at", "failure_observed_at"):
            ts = fields[key]
            if ts is not None and (ts.tzinfo is None or ts.utcoffset() is None):
                raise ValueError(f"{key} must be timezone-aware")
        if maturity in (MaturityStatus.PENDING, MaturityStatus.UNAVAILABLE):
            if value is not None or event is not None:
                raise ValueError("incomplete valuation cannot carry a projection value/event")
            if maturity is MaturityStatus.UNAVAILABLE and (
                fields["failure_observed_at"] is None or fields["missing_source_receipt_hash"] is None
            ):
                raise ValueError("unavailable result requires exact failure evidence")
        elif maturity is MaturityStatus.RIGHT_CENSORED:
            if fields["event_closed_at"] is None or event != "RIGHT_CENSORED" or (value is None) == (projection is Projection.SURVIVAL):
                raise ValueError("right-censored result has invalid closure/value")
        else:
            if fields["source_closed_at"] is None:
                raise ValueError("matured result requires source closure")
            if projection is Projection.BARRIER:
                valid = value is None and event is not None
            elif projection is Projection.SURVIVAL:
                valid = value is not None and event is not None
            else:
                valid = value is not None and event is None
            if not valid:
                raise ValueError("matured result has invalid projection value/event")
        if fields["missing_source_receipt_hash"] is not None:
            require_sha256(fields["missing_source_receipt_hash"], field_name="missing_source_receipt_hash")
        holding = fields["observed_holding_trading_days"]
        if holding is not None and holding < 0:
            raise ValueError("observed holding days cannot be negative")
        cashflow = fields["cashflow"]
        payload = {}
        for key, value in fields.items():
            if key in ("owner", "cashflow"):
                continue
            value_type = type(value)
            if value is None or value_type in (str, int, bool):
                payload[key] = value
            elif value_type in (Projection, MaturityStatus, OutcomeEventStatus, EntryStatus):
                payload[key] = value.value
            elif value_type in (Decimal, date, datetime):
                cache_key = (key, value)
                if cache_key not in normalization_cache:
                    normalization_cache[cache_key] = normalize_json_value(value, key=key)
                payload[key] = normalization_cache[cache_key]
            else:
                payload[key] = normalize_json_value(value, key=key)
        payload["cashflow"] = cashflow.payload if isinstance(cashflow, CompactCashflowResult) else normalize_json_tree(cashflow)
        payload["owner"] = group_evidence["owner"]
        projection_hash = _normalized_json_hash(payload)
        evidence = {"schema_version": CALCULATION_EVIDENCE_SCHEMA_VERSION,
                    "evidence_payload": {**group_evidence, "projection_payload_hash": projection_hash}}
        prefix, suffix = evidence_template
        digest = sha256(prefix)
        digest.update(b'"' + projection_hash.encode("ascii") + b'"')
        digest.update(suffix)
        evidence["evidence_hash"] = digest.hexdigest()
        payload.update(projection_payload_hash=projection_hash, calculation_evidence=evidence)
        return cls(payload, projection, maturity, fields["outcome_event_status"], fields["entry_status"],
                   fields["scheduled_maturity_ts"], fields["missing_source_receipt_hash"], holding,
                   fields["exit_trade_date"], fields["intended_entry_trade_date"], fields["reason_codes"])

    def model_dump(self, *, mode="python"):
        return self.payload


@dataclass(frozen=True, slots=True)
class CompactAggregateCalculation:
    payload: dict[str, Any]
    projection: Projection
    maturity_status: HistoricalRangeOutcomeStatus
    next_refresh_trade_date: date | None
    reason_codes: tuple[str, ...]

    @classmethod
    def create(cls, *, child_outcome_refs, child_ref_payloads, maturity_coverage, reason_codes,
               projection, horizon_trading_days, decision_trade_date, maturity_status,
               projection_value_decimal, next_refresh_trade_date):
        if maturity_coverage.get("eligible_total") != len(child_outcome_refs):
            raise ValueError("aggregate maturity coverage differs from child outcome set")
        terminal = maturity_status in (HistoricalRangeOutcomeStatus.COMPLETE, HistoricalRangeOutcomeStatus.TERMINAL)
        if terminal != (projection_value_decimal is not None):
            raise ValueError("aggregate numeric value must match complete/terminal maturity")
        incomplete = maturity_status in (HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING)
        if incomplete != (next_refresh_trade_date is not None):
            raise ValueError("aggregate refresh date differs from its maturity")
        reasons = tuple(sorted(set(reason_codes)))
        coverage_hash = _normalized_json_hash(maturity_coverage)
        payload = normalize_json_tree({
            "projection": projection.value, "horizon_trading_days": horizon_trading_days,
            "decision_trade_date": decision_trade_date, "maturity_status": maturity_status.value,
            "projection_value_decimal": projection_value_decimal, "next_refresh_trade_date": next_refresh_trade_date,
            "reason_codes": reasons, "maturity_coverage_hash": coverage_hash,
        })
        payload["child_outcome_refs"] = child_ref_payloads
        evidence_hash = _normalized_json_hash(payload)
        payload.update(calculation_kind="AGGREGATE_COHORT", maturity_coverage=maturity_coverage,
                       calculation_evidence_hash=evidence_hash)
        return cls(payload, projection, maturity_status, next_refresh_trade_date, reasons)


@dataclass(frozen=True, slots=True)
class CompactProjectionResult:
    projection_group: HistoricalRangeOutcomeProjection
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trade_days: int
    maturity_status: HistoricalRangeOutcomeStatus
    next_refresh_trade_date: date | None
    calculation_results: tuple[CompactPositionResult | CompactAggregateCalculation, ...]
    calculation_result_set_hash: str
    reason_codes: tuple[str, ...]
    calculation_bytes: bytes


class HistoricalRangeBatchValuationCore(PositionPathValuationCore):
    """Reuse position and entry evidence across one validated range projection group.

    The shared Phase 1 projection-specific formulas and result constructors
    remain the authority. This adapter shares the immutable path/timeline work
    only for requests constructed by the range-native input factory.
    """

    def __init__(self, *, compact_results=False):
        self._group_evidence = None
        self._compact_results = compact_results
        self._evidence_template = None
        self._group_position = None
        self._candidate_cashflow = None
        self._extrema_cache = {}
        self._source_close_cache = {}
        self._normalization_cache = {}

    def _benchmark_returns(self, request, entry_date, exit_date):
        benchmark = request.benchmark
        if isinstance(benchmark, HistoricalRangeBenchmarkInput):
            if (benchmark.reason_code or benchmark.net_return is None or benchmark.gross_return is None
                    or benchmark.entry_trade_date != entry_date or benchmark.exit_trade_date != exit_date):
                raise _MissingInput("BENCHMARK", "ADVISORY_HR_BENCHMARK_WINDOW_UNAVAILABLE")
            return benchmark.net_return, benchmark.gross_return, benchmark.source_closed_at
        return super()._benchmark_returns(request, entry_date, exit_date)

    def calculate_group(self, requests, *, timeline, require_entry_executable, entry_mark_trade_date=None):
        try:
            return self._calculate_group(requests, timeline=timeline,
                                         require_entry_executable=require_entry_executable,
                                         entry_mark_trade_date=entry_mark_trade_date)
        finally:
            self._group_evidence = None
            self._evidence_template = None
            self._group_position = None
            self._candidate_cashflow = None
            self._extrema_cache.clear()
            self._source_close_cache.clear()
            self._normalization_cache.clear()

    def _calculate_group(self, requests, *, timeline, require_entry_executable, entry_mark_trade_date):
        ordered = tuple(requests[key] for key in sorted(requests, key=lambda item: item.value))
        first = ordered[0]
        supported = _RECOMMENDATION_PROJECTIONS | _EXECUTABLE_PROJECTIONS
        common_fields = tuple(name for name in type(first).model_fields if name != "projection")
        if (timeline is None or any(request.projection not in supported for request in ordered)
                or any(type(request) is not type(first) or any(
                    getattr(request, name) is not getattr(first, name)
                    and getattr(request, name) != getattr(first, name)
                    for name in common_fields
                ) for request in ordered)):
            if isinstance(first.price_path, CompactPricePath):
                raise HistoricalRangeProjectionError("compact range group has inconsistent or unsupported valuation inputs")
            return tuple(self.calculate(request, timeline_override=timeline,
                                        require_entry_executable=require_entry_executable,
                                        entry_mark_trade_date=entry_mark_trade_date) for request in ordered)

        # Each request came through the strict range constructor. Recheck its
        # cross-field closure without rebuilding unchanged nested policy/path
        # objects, which are identical within this group.
        if self._compact_results:
            # All shared fields have been compared above. Validate their closure
            # once and verify each requested projection against the policy.
            type(first).model_validate(first)
            if getattr(first, "evaluation_window_type", None) is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
                allowed = set().union(*first.policies.bundle.projections_by_horizon.values())
            else:
                allowed = first.policies.bundle.projections_by_horizon.get(first.horizon_trading_days, ())
            if any(request.projection not in allowed for request in ordered):
                raise ValueError("projection is absent from the frozen range policy")
        else:
            for request in ordered:
                type(request).model_validate(request)
        self._group_evidence = canonicalize({
            "owner": None,
            "policy_bundle_hash": _outcome_policy_bundle_hash(first.policies.bundle),
            "label_source_revision_set_id": first.label_source_revision_set.source_revision_set_id,
            "label_source_revision_set_hash": first.label_source_revision_set.source_revision_set_hash,
            "price_path": None if isinstance(first.price_path, CompactPricePath) else first.price_path.model_dump(mode="python"),
            "corporate_actions": [item.model_dump(mode="python") for item in first.corporate_actions],
            "terminal": first.terminal.model_dump(mode="python"),
            "benchmark": first.benchmark.model_dump(mode="python") if first.benchmark else None,
            "formula_schema_version": OUTCOME_CALCULATION_SCHEMA_VERSION,
        })
        self._group_evidence["owner"] = dict(_owner_fields(first.owner))
        if isinstance(first.price_path, CompactPricePath):
            self._group_evidence["price_path"] = first.price_path.payload
        if self._compact_results:
            evidence = {"schema_version": CALCULATION_EVIDENCE_SCHEMA_VERSION,
                        "evidence_payload": {**self._group_evidence, "projection_payload_hash": None}}
            prefix, marker, suffix = primitive_bytes(evidence).partition(b'"projection_payload_hash":null')
            if not marker:
                raise ValueError("compact valuation evidence lacks projection hash field")
            self._evidence_template = (prefix + b'"projection_payload_hash":', suffix)
        decision_date, entry_date, sell_date, exit_date = timeline
        if decision_date != first.owner.decision_as_of_trade_date:
            raise OutcomeContractError(REASON_CALENDAR_INVALID, "explicit valuation timeline must preserve the owner decision date")
        trading_dates = first.policies.calendar.trading_dates
        positions = tuple(bisect_left(trading_dates, value) for value in timeline)
        if any(index >= len(trading_dates) or trading_dates[index] != value for index, value in zip(positions, timeline, strict=True)):
            raise OutcomeContractError(REASON_CALENDAR_INVALID, "explicit valuation timeline is absent from the frozen calendar")
        if tuple(sorted(positions)) != positions or not (positions[0] < positions[1] < positions[2] <= positions[3]):
            raise OutcomeContractError(REASON_CALENDAR_INVALID, "explicit valuation timeline must preserve T < E < S <= X")
        scheduled = self._timestamp(exit_date, first.policies.execution.exit_time)
        terminal_known = (
            first.terminal.disposition is not TerminalDisposition.NONE
            and first.terminal.event_closed_at is not None
            and first.terminal.event_closed_at <= first.label_as_of_ts
        )
        dates = dict(decision_date=decision_date, entry_date=entry_date, sell_date=sell_date,
                     exit_date=exit_date, scheduled=scheduled)

        def unavailable(request, missing):
            if isinstance(missing, _KnownUnavailable):
                return self._result(
                    request, **dates, maturity=MaturityStatus.UNAVAILABLE,
                    event_status=OutcomeEventStatus.NONE, entry_status=missing.entry_status,
                    failure_observed_at=missing.evidence_observed_at, missing_source_receipt_hash=missing.evidence_hash,
                    reason_codes=(missing.reason_code,),
                )
            return self._source_state(request, **dates, source_role=missing.source_role, reason_code=missing.reason_code)

        if first.label_as_of_ts < scheduled and not terminal_known:
            return tuple(self._result(
                request, **dates, maturity=MaturityStatus.PENDING,
                event_status=OutcomeEventStatus.NONE, entry_status=EntryStatus.UNAVAILABLE,
                reason_codes=(REASON_SOURCE_INCOMPLETE,),
            ) for request in ordered)
        try:
            entry_bar = self._entry_bar(first, entry_date, require_executable=require_entry_executable,
                                        mark_trade_date=entry_mark_trade_date)
            right_censored = first.terminal.disposition is TerminalDisposition.RIGHT_CENSORED and terminal_known
            if not right_censored:
                values = self._position_values(first, entry_bar, exit_date)
                self._group_position = values
                if values.exit_trade_date is not None:
                    self._require_action_sources(first, entry_date, values.exit_trade_date)
        except (_KnownUnavailable, _MissingInput) as missing:
            return tuple(unavailable(request, missing) for request in ordered)
        results = []
        for request in ordered:
            try:
                projection = request.projection
                if right_censored:
                    result = self._right_censored_result(request, decision_date, entry_date, sell_date, exit_date, scheduled, entry_bar)
                elif projection is Projection.RETURN_GROSS:
                    result = self._gross_result(request, decision_date, entry_date, sell_date, exit_date, scheduled, values)
                elif projection in {Projection.PATH_MFE, Projection.PATH_MAE}:
                    result = self._path_result(request, decision_date, entry_date, sell_date, exit_date, scheduled, values)
                elif projection in {Projection.EXECUTABLE_MFE, Projection.EXECUTABLE_MAE}:
                    result = self._executable_path_result(request, decision_date, entry_date, sell_date, exit_date, scheduled, values)
                else:
                    result = self._net_result(request, decision_date, entry_date, sell_date, exit_date, scheduled, values)
            except (_KnownUnavailable, _MissingInput) as missing:
                result = unavailable(request, missing)
            results.append(result)
        return tuple(results)

    def _cashflow(self, request, *, actions, values, initial_notional, zero_lot_as_cash=False):
        # Both net projections consume the same candidate cashflow in a
        # validated projection group. Benchmark legs keep their own calculation.
        shared = (self._compact_results and not zero_lot_as_cash and values is self._group_position
                  and actions is request.corporate_actions
                  and initial_notional == request.policies.bundle.candidate_reference_notional)
        if shared and self._candidate_cashflow is not None:
            return self._candidate_cashflow
        result = super()._cashflow(request, actions=actions, values=values, initial_notional=initial_notional,
                                   zero_lot_as_cash=zero_lot_as_cash)
        if shared:
            self._candidate_cashflow = result
        return result

    def _cashflow_result(self, payload, *, evidence_only_field):
        if self._compact_results:
            return CompactCashflowResult.create(payload, evidence_only_field=evidence_only_field)
        return super()._cashflow_result(payload, evidence_only_field=evidence_only_field)

    def _path_extrema(self, request, *, start, end, executable_only):
        if self._group_evidence is None:
            return super()._path_extrema(request,start=start,end=end,executable_only=executable_only)
        key = (start,end,executable_only)
        if key not in self._extrema_cache:
            self._extrema_cache[key] = super()._path_extrema(request,start=start,end=end,executable_only=executable_only)
        return self._extrema_cache[key]

    def _source_closed_at(self, request, values, *, include_path=False, path_end=None):
        if values is not self._group_position:
            return super()._source_closed_at(request,values,include_path=include_path,path_end=path_end)
        key=(include_path,path_end)
        if key not in self._source_close_cache:
            self._source_close_cache[key]=super()._source_closed_at(request,values,include_path=include_path,path_end=path_end)
        return self._source_close_cache[key]

    def _entry_bar(self, request, entry_date, *, require_executable=True, mark_trade_date=None):
        if mark_trade_date is None or not isinstance(request.price_path, CompactPricePath):
            return super()._entry_bar(request, entry_date, require_executable=require_executable,
                                      mark_trade_date=mark_trade_date)
        mark = request.price_path.bar_for(mark_trade_date)
        if mark is None or mark.close_li is None or mark.adj_factor is None:
            raise _MissingInput("DECISION_MARK", REASON_ENTRY_UNAVAILABLE)
        # Retain the shared core's entry date and execution checks, using the
        # same frozen recommendation mark in a lightweight daily-bar record.
        marked = CompactDailyBar.create(
            trade_date=entry_date, open_li=mark.close_li, high_li=mark.close_li,
            low_li=mark.close_li, close_li=mark.close_li, adj_factor=mark.adj_factor,
            entry_executable=True, sell_executable=mark.sell_executable,
            source_available_at=mark.source_available_at, price_source=mark.price_source,
            adjustment_source=mark.adjustment_source, tradability_source=mark.tradability_source,
        )
        proxy = SimpleNamespace(price_path=CompactPricePath.create(request.price_path.symbol,(marked,)),
                                label_as_of_ts=request.label_as_of_ts)
        return super()._entry_bar(proxy, entry_date, require_executable=require_executable)

    def _result(self, request, **kwargs):
        if self._group_evidence is None:
            return super()._result(request, **kwargs)
        # Exact Phase1 result fields and hash contract; the unchanged evidence
        # base is already canonicalized once for the complete projection group.
        fields = {
            "owner": request.owner, "projection": request.projection,
            "horizon_trading_days": request.horizon_trading_days,
            "decision_trade_date": kwargs["decision_date"],
            "intended_entry_trade_date": kwargs["entry_date"],
            "earliest_sell_eligible_trade_date": kwargs["sell_date"],
            "exit_trade_date": kwargs["exit_date"],
            "scheduled_maturity_ts": kwargs["scheduled"],
            "maturity_status": kwargs["maturity"], "outcome_event_status": kwargs["event_status"],
            "entry_status": kwargs["entry_status"], "projection_value_decimal": kwargs.get("projection_value"),
            "projection_event_code": kwargs.get("projection_event_code"),
            "entry_price_raw_yuan": kwargs.get("entry_raw"), "entry_adj_factor": kwargs.get("entry_adj"),
            "exit_price_raw_yuan": kwargs.get("exit_raw"), "exit_adj_factor": kwargs.get("exit_adj"),
            "source_closed_at": kwargs.get("source_closed_at"), "event_closed_at": kwargs.get("event_closed_at"),
            "failure_observed_at": kwargs.get("failure_observed_at"),
            "missing_source_receipt_hash": kwargs.get("missing_source_receipt_hash"),
            "cashflow": kwargs.get("cashflow"), "benchmark_gross_total_return": kwargs.get("benchmark_gross"),
            "benchmark_net_total_return": kwargs.get("benchmark_net"), "barrier": kwargs.get("barrier"),
            "observed_holding_trading_days": kwargs.get("observed_holding_days"),
            "reason_codes": _normalized_reasons(kwargs.get("reason_codes", ())),
        }
        if self._compact_results:
            return CompactPositionResult.create(fields, self._group_evidence, self._evidence_template, self._normalization_cache)
        projection_hash = canonical_json_sha256(fields)
        evidence = HistoricalRangeCalculationEvidenceBundle(
            evidence_payload={**self._group_evidence, "projection_payload_hash": projection_hash},
        )
        return OutcomeCalculationResult(**fields, projection_payload_hash=projection_hash, calculation_evidence=evidence)


class RecommendationPathOutcomeEngine:
    """Evaluate exact R3 recommendation marks without requiring executable entry."""

    def __init__(self, *, valuation_core: PositionPathValuationCore | None = None) -> None:
        self._valuation_core = valuation_core or PositionPathValuationCore()

    def calculate(
        self,
        *,
        requests: Mapping[Projection, OutcomeCalculationRequest],
        timeline: tuple[date, date, date, date],
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
    ) -> HistoricalRangeProjectionResultV1:
        if not requests or not set(requests) <= _RECOMMENDATION_PROJECTIONS:
            raise HistoricalRangeProjectionError("recommendation projection set is empty or invalid")
        if isinstance(self._valuation_core, HistoricalRangeBatchValuationCore):
            results = self._valuation_core.calculate_group(
                requests, timeline=timeline, require_entry_executable=False,
                entry_mark_trade_date=timeline[0],
            )
        else:
            results = tuple(
                self._valuation_core.calculate(
                    requests[projection], timeline_override=timeline,
                    require_entry_executable=False, entry_mark_trade_date=timeline[0],
                )
                for projection in sorted(requests, key=lambda item: item.value)
            )
        return _projection_result(
            group=HistoricalRangeOutcomeProjection.RECOMMENDATION,
            evaluation_window_type=evaluation_window_type,
            horizon_trade_days=horizon_trade_days,
            results=results,
        )


class ExecutablePathOutcomeEngine:
    """Evaluate actual next-open and exit/terminal evidence."""

    def __init__(self, *, valuation_core: PositionPathValuationCore | None = None) -> None:
        self._valuation_core = valuation_core or PositionPathValuationCore()

    def calculate(
        self,
        *,
        requests: Mapping[Projection, OutcomeCalculationRequest],
        timeline: tuple[date, date, date, date] | None,
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
    ) -> HistoricalRangeProjectionResultV1:
        if not requests or not set(requests) <= _EXECUTABLE_PROJECTIONS:
            raise HistoricalRangeProjectionError("executable projection set is empty or invalid")
        if isinstance(self._valuation_core, HistoricalRangeBatchValuationCore):
            results = self._valuation_core.calculate_group(requests, timeline=timeline, require_entry_executable=True)
        else:
            results = tuple(
                self._valuation_core.calculate(
                    requests[projection], timeline_override=timeline, require_entry_executable=True,
                )
                for projection in sorted(requests, key=lambda item: item.value)
            )
        return _projection_result(
            group=HistoricalRangeOutcomeProjection.EXECUTABLE,
            evaluation_window_type=evaluation_window_type,
            horizon_trade_days=horizon_trade_days,
            results=results,
        )


class EpisodeLifecycleOutcomeEngine:
    """Episode window adapter; open episodes remain explicitly right-censored."""

    def __init__(self, *, valuation_core: PositionPathValuationCore | None = None) -> None:
        core = valuation_core or PositionPathValuationCore()
        self._valuation_core = core
        self._recommendation = RecommendationPathOutcomeEngine(valuation_core=core)
        self._executable = ExecutablePathOutcomeEngine(valuation_core=core)

    def calculate(
        self,
        *,
        projection_group: HistoricalRangeOutcomeProjection,
        requests: Mapping[Projection, OutcomeCalculationRequest],
        timeline: tuple[date, date, date, date],
        episode_closed: bool,
    ) -> HistoricalRangeProjectionResultV1:
        early_censor_reason: str | None = None
        if not episode_closed:
            for request in requests.values():
                if request.terminal.disposition.value != "RIGHT_CENSORED":
                    raise HistoricalRangeProjectionError(
                        "open episode requires exact right-censor evidence and cannot synthesize EXIT"
                    )
            if timeline[3] < timeline[2]:
                early_censor_reason = "EPISODE_RIGHT_CENSORED_BEFORE_EARLIEST_SELL"
                if timeline[3] < timeline[1]:
                    calculated = tuple(
                        self._valuation_core.right_censored_before_entry(
                            requests[projection],
                            timeline=timeline,
                            reason_code=early_censor_reason,
                        )
                        for projection in sorted(requests, key=lambda item: item.value)
                    )
                    result = _projection_result(
                        group=projection_group,
                        evaluation_window_type=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
                        horizon_trade_days=0,
                        results=calculated,
                    )
                    return self._normalize_result(
                        result=result,
                        early_censor_reason=early_censor_reason,
                        requests=requests,
                        episode_closed=episode_closed,
                    )
                timeline = (timeline[0], timeline[1], timeline[2], timeline[2])
        else:
            if any(request.terminal.disposition.value == "RIGHT_CENSORED" for request in requests.values()):
                raise HistoricalRangeProjectionError(
                    "closed episode cannot use right-censor evidence"
                )
        engine = self._recommendation if projection_group is HistoricalRangeOutcomeProjection.RECOMMENDATION else self._executable
        result = engine.calculate(
            requests=requests,
            timeline=timeline,
            evaluation_window_type=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
            horizon_trade_days=0,
        )
        return self._normalize_result(
            result=result,
            early_censor_reason=early_censor_reason,
            requests=requests,
            episode_closed=episode_closed,
        )

    @staticmethod
    def _normalize_result(
        *,
        result: HistoricalRangeProjectionResultV1,
        early_censor_reason: str | None,
        requests: Mapping[Projection, OutcomeCalculationRequest],
        episode_closed: bool,
    ) -> HistoricalRangeProjectionResultV1:
        # Episode lifecycle uses the explicit zero sentinel at both outer and
        # fine-grained result levels; the timeline, not a synthetic horizon,
        # carries the actual observed holding interval.
        if isinstance(result, CompactProjectionResult):
            compact_items = []
            for item in result.calculation_results:
                observed = item.observed_holding_trading_days
                if episode_closed and item.maturity_status is MaturityStatus.MATURED and observed is None:
                    if item.exit_trade_date is None:
                        raise HistoricalRangeProjectionError("closed matured episode calculation lacks an exit date")
                    observed = len(requests[item.projection].policies.calendar.trading_days_inclusive(
                        item.intended_entry_trade_date, item.exit_trade_date,
                    )) - 1
                if observed is not None and observed < 0:
                    raise HistoricalRangeProjectionError("episode observed holding days cannot be negative")
                payload = dict(item.payload, horizon_trading_days=0, observed_holding_trading_days=observed)
                payload["projection_payload_hash"] = _normalized_json_hash({
                    name: value for name, value in payload.items() if name not in ("projection_payload_hash", "calculation_evidence")
                })
                compact_items.append(replace(item, payload=payload, observed_holding_trading_days=observed))
            ordered = tuple(compact_items)
            calculation_bytes = primitive_bytes(tuple(item.payload for item in ordered))
            reasons = tuple(sorted(set(result.reason_codes) | ({early_censor_reason} if early_censor_reason else set())))
            return CompactProjectionResult(
                result.projection_group, result.evaluation_window_type, 0, result.maturity_status,
                result.next_refresh_trade_date, ordered, sha256(calculation_bytes).hexdigest(), reasons, calculation_bytes,
            )
        normalized_items = []
        for item in result.calculation_results:
            payload = {
                **item.model_dump(mode="python"),
                "horizon_trading_days": 0,
                "projection_payload_hash": None,
            }
            if (
                episode_closed
                and item.maturity_status is MaturityStatus.MATURED
                and item.observed_holding_trading_days is None
            ):
                if item.exit_trade_date is None:
                    raise HistoricalRangeProjectionError(
                        "closed matured episode calculation lacks an exit date"
                    )
                payload["observed_holding_trading_days"] = (
                    len(
                        requests[item.projection]
                        .policies.calendar.trading_days_inclusive(
                            item.intended_entry_trade_date,
                            item.exit_trade_date,
                        )
                    )
                    - 1
                )
            normalized_items.append(OutcomeCalculationResult.model_validate(payload))
        normalized = tuple(normalized_items)
        return HistoricalRangeProjectionResultV1(
            projection_group=result.projection_group,
            evaluation_window_type=result.evaluation_window_type,
            horizon_trade_days=0,
            maturity_status=result.maturity_status,
            next_refresh_trade_date=result.next_refresh_trade_date,
            calculation_results=normalized,
            reason_codes=tuple(
                sorted(
                    set(result.reason_codes)
                    | ({early_censor_reason} if early_censor_reason else set())
                )
            ),
        )


class HistoricalRangeOutcomeProjectionBuilder:
    """Close a work item, calculation results, artifact, and append-only fact."""

    def build(
        self,
        *,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        result: HistoricalRangeProjectionResultV1,
        outcome_version: int,
        outcome_artifact_ref: HistoricalRangeArtifactRefV1,
        predecessor: HistoricalRangeOutcomeFactV1 | None = None,
    ) -> tuple[HistoricalRangeOutcomeArtifactV2, HistoricalRangeOutcomeFactV1]:
        artifact = self.build_artifact(
            work_item=work_item,
            result=result,
            outcome_version=outcome_version,
            predecessor=predecessor,
        )
        fact = self.build_fact(
            work_item=work_item,
            result=result,
            artifact=artifact,
            outcome_artifact_ref=outcome_artifact_ref,
            outcome_version=outcome_version,
            predecessor=predecessor,
        )
        return artifact, fact

    def build_artifact(
        self,
        *,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        result: HistoricalRangeProjectionResultV1,
        outcome_version: int,
        predecessor: HistoricalRangeOutcomeFactV1 | None = None,
    ) -> HistoricalRangeOutcomeArtifactV2:
        if result.projection_group is not work_item.projection:
            raise HistoricalRangeProjectionError("work item and result projection groups differ")
        if result.evaluation_window_type is not work_item.evaluation_window_type:
            raise HistoricalRangeProjectionError("work item and result windows differ")
        if result.horizon_trade_days != work_item.horizon_trade_days:
            raise HistoricalRangeProjectionError("work item and result horizons differ")
        if (predecessor is None) != (outcome_version == 1):
            raise HistoricalRangeProjectionError("outcome version/predecessor pair is invalid")
        if predecessor is not None and predecessor.outcome_logical_id != work_item.outcome_logical_id:
            raise HistoricalRangeProjectionError("predecessor belongs to another logical outcome")
        _validate_revision_transition(
            work_item=work_item,
            result=result,
            predecessor=predecessor,
        )
        calculations = tuple(
            item.payload if isinstance(item, (CompactPositionResult, CompactAggregateCalculation)) else canonicalize(item.model_dump(mode="python"))
            for item in result.calculation_results
        )
        upstream_by_hash = {
            item.semantic_content_hash: item
            for item in (
                work_item.subject_ref,
                work_item.policy_bundle_ref,
                *work_item.source_revision_refs,
                *(
                    (work_item.predecessor_outcome_ref,)
                    if work_item.predecessor_outcome_ref is not None
                    else ()
                ),
                *(
                    (work_item.revision_evidence_ref,)
                    if work_item.revision_evidence_ref is not None
                    else ()
                ),
            )
        }
        upstream = tuple(upstream_by_hash[key] for key in sorted(upstream_by_hash))
        version_id = derive_prefixed_id(
            "ahrov",
            {
                "outcome_logical_id": work_item.outcome_logical_id,
                "outcome_version": outcome_version,
                "outcome_input_hash": work_item.outcome_input_hash,
            },
        )
        artifact_type = CompactOutcomeArtifact.create if isinstance(result, CompactProjectionResult) else HistoricalRangeOutcomeArtifactV2
        compact_fields = {"calculation_bytes": result.calculation_bytes} if isinstance(result, CompactProjectionResult) else {}
        return artifact_type(
            outcome_logical_id=str(work_item.outcome_logical_id),
            outcome_version_id=version_id,
            outcome_input_hash=str(work_item.outcome_input_hash),
            subject_ref=work_item.subject_ref,
            direct_upstream_refs=upstream,
            projection_group=work_item.projection,
            evaluation_window_type=work_item.evaluation_window_type,
            horizon_trade_days=work_item.horizon_trade_days,
            policy_bundle_ref=work_item.policy_bundle_ref,
            policy_bundle_hash=work_item.policy_bundle_hash,
            label_as_of_trade_date=work_item.label_as_of_trade_date,
            source_revision_set_hash=work_item.source_revision_set_hash,
            maturity_status=result.maturity_status,
            next_refresh_trade_date=result.next_refresh_trade_date,
            reason_codes=result.reason_codes,
            calculation_results=calculations,
            calculation_result_set_hash=str(result.calculation_result_set_hash),
            predecessor_outcome_ref=work_item.predecessor_outcome_ref,
            producer_code_hash=work_item.producer_code_hash,
            **compact_fields,
        )

    def build_fact(
        self,
        *,
        work_item: HistoricalRangeOutcomeWorkItemV1,
        result: HistoricalRangeProjectionResultV1,
        artifact: HistoricalRangeOutcomeArtifactV2,
        outcome_artifact_ref: HistoricalRangeArtifactRefV1,
        outcome_version: int,
        predecessor: HistoricalRangeOutcomeFactV1 | None = None,
    ) -> HistoricalRangeOutcomeFactV1:
        if outcome_artifact_ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME:
            raise HistoricalRangeProjectionError("outcome_artifact_ref must be OUTCOME")
        if artifact.outcome_input_hash != work_item.outcome_input_hash:
            raise HistoricalRangeProjectionError("outcome artifact differs from work item")
        return self.build_fact_from_payload(
            work_item=work_item, outcome_json=canonicalize(artifact.model_dump(mode="python")),
            outcome_artifact_ref=outcome_artifact_ref, outcome_version=outcome_version,
            predecessor=predecessor,
        )

    def build_fact_from_payload(self, *, work_item, outcome_json, outcome_artifact_ref,
                                outcome_version, predecessor=None, compact_artifact=None):
        if outcome_artifact_ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME:
            raise HistoricalRangeProjectionError("outcome_artifact_ref must be OUTCOME")
        if outcome_json["outcome_input_hash"] != work_item.outcome_input_hash:
            raise HistoricalRangeProjectionError("outcome artifact differs from work item")
        fact_type = CompactOutcomeFact if compact_artifact is not None else HistoricalRangeOutcomeFactV1
        compact_fields = {"validated_artifact": compact_artifact} if compact_artifact is not None else {}
        fact = fact_type(
            outcome_version_id=outcome_json["outcome_version_id"],
            outcome_logical_id=str(work_item.outcome_logical_id),
            outcome_version=outcome_version,
            subject_type=work_item.subject_type,
            subject_id=work_item.subject_id,
            projection=work_item.projection,
            evaluation_window_type=work_item.evaluation_window_type,
            horizon_trade_days=work_item.horizon_trade_days,
            historical_range_policy_bundle_hash=work_item.policy_bundle_hash,
            outcome_input_hash=str(work_item.outcome_input_hash),
            revision_reason=work_item.revision_reason,
            producer_code_hash=work_item.producer_code_hash,
            outcome_contract_version=work_item.outcome_contract_version,
            source_revision_set_hash=work_item.source_revision_set_hash,
            predecessor_outcome_version_id=predecessor.outcome_version_id if predecessor else None,
            predecessor_outcome_hash=predecessor.outcome_content_hash if predecessor else None,
            revision_evidence_ref=work_item.revision_evidence_ref,
            revision_evidence_hash=(
                work_item.revision_evidence_ref.semantic_content_hash if work_item.revision_evidence_ref else None
            ),
            maturity_status=outcome_json["maturity_status"],
            label_as_of_trade_date=work_item.label_as_of_trade_date,
            next_refresh_trade_date=outcome_json["next_refresh_trade_date"],
            calculation_evidence_ref=None,
            outcome_artifact_ref=outcome_artifact_ref,
            outcome_json=outcome_json,
            **compact_fields,
        )
        return fact


def _validate_revision_transition(
    *,
    work_item: HistoricalRangeOutcomeWorkItemV1,
    result: HistoricalRangeProjectionResultV1,
    predecessor: HistoricalRangeOutcomeFactV1 | None,
) -> None:
    if predecessor is None:
        if work_item.revision_reason is not HistoricalRangeOutcomeRevisionReason.INITIAL:
            raise HistoricalRangeProjectionError("first outcome version must be INITIAL")
        return
    if work_item.predecessor_outcome_ref != predecessor.outcome_artifact_ref:
        raise HistoricalRangeProjectionError("work item predecessor ref differs from latest outcome")
    if work_item.outcome_input_hash == predecessor.outcome_input_hash:
        raise HistoricalRangeProjectionError("successor outcome must change its input hash")
    if work_item.revision_reason is HistoricalRangeOutcomeRevisionReason.MATURITY_ADVANCE:
        allowed = {
            HistoricalRangeOutcomeStatus.NOT_DUE: {
                HistoricalRangeOutcomeStatus.MATURING,
                HistoricalRangeOutcomeStatus.COMPLETE,
                HistoricalRangeOutcomeStatus.CENSORED,
                HistoricalRangeOutcomeStatus.TERMINAL,
            },
            HistoricalRangeOutcomeStatus.MATURING: {
                HistoricalRangeOutcomeStatus.COMPLETE,
                HistoricalRangeOutcomeStatus.CENSORED,
                HistoricalRangeOutcomeStatus.TERMINAL,
            },
        }
        if result.maturity_status not in allowed.get(predecessor.maturity_status, set()):
            raise HistoricalRangeProjectionError("invalid maturity-advance transition")
        return
    if work_item.revision_reason is HistoricalRangeOutcomeRevisionReason.SOURCE_CORRECTION:
        if work_item.source_revision_set_hash == predecessor.source_revision_set_hash:
            raise HistoricalRangeProjectionError("source correction must change source revision identity")
        return
    if work_item.revision_reason is HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION:
        if (
            work_item.producer_code_hash == predecessor.producer_code_hash
            and work_item.outcome_contract_version == predecessor.outcome_contract_version
        ):
            raise HistoricalRangeProjectionError("calculation correction must change producer identity")
        return
    raise HistoricalRangeProjectionError("successor outcome has an invalid revision reason")


def _projection_result(
    *,
    group: HistoricalRangeOutcomeProjection,
    evaluation_window_type: HistoricalRangeEvaluationWindowType,
    horizon_trade_days: int,
    results: Iterable[OutcomeCalculationResult],
) -> HistoricalRangeProjectionResultV1:
    calculated = tuple(results)
    status = _combine_maturity(
        {map_historical_range_maturity(item) for item in calculated}
    )
    next_refresh = None
    if status in {HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING}:
        next_refresh = min(
            item.scheduled_maturity_ts.date()
            for item in calculated
            if map_historical_range_maturity(item)
            in {HistoricalRangeOutcomeStatus.NOT_DUE, HistoricalRangeOutcomeStatus.MATURING}
        )
    if calculated and all(isinstance(item, CompactPositionResult) for item in calculated):
        ordered = tuple(sorted(calculated, key=lambda item: item.projection.value))
        if len(ordered) != len({item.projection for item in ordered}):
            raise ValueError("projection calculation results must be unique")
        reasons = tuple(sorted({reason for item in ordered for reason in item.reason_codes}))
        calculation_bytes = primitive_bytes(tuple(item.payload for item in ordered))
        return CompactProjectionResult(group, evaluation_window_type, horizon_trade_days, status, next_refresh,
                                       ordered, sha256(calculation_bytes).hexdigest(), reasons, calculation_bytes)
    return HistoricalRangeProjectionResultV1(
        projection_group=group,
        evaluation_window_type=evaluation_window_type,
        horizon_trade_days=horizon_trade_days,
        maturity_status=status,
        next_refresh_trade_date=next_refresh,
        calculation_results=calculated,
    )


def map_historical_range_maturity(
    result: OutcomeCalculationResult | HistoricalRangeAggregateCalculationResultV1,
) -> HistoricalRangeOutcomeStatus:
    if isinstance(result.maturity_status, HistoricalRangeOutcomeStatus):
        return result.maturity_status
    if result.maturity_status is MaturityStatus.PENDING:
        return HistoricalRangeOutcomeStatus.NOT_DUE
    if result.maturity_status is MaturityStatus.MATURED:
        return (
            HistoricalRangeOutcomeStatus.TERMINAL
            if result.outcome_event_status is OutcomeEventStatus.TERMINAL
            else HistoricalRangeOutcomeStatus.COMPLETE
        )
    if result.maturity_status is MaturityStatus.RIGHT_CENSORED:
        return HistoricalRangeOutcomeStatus.CENSORED
    if result.maturity_status is MaturityStatus.UNAVAILABLE:
        if result.entry_status is EntryStatus.NOT_EXECUTABLE or result.missing_source_receipt_hash is not None:
            return HistoricalRangeOutcomeStatus.CENSORED
        return HistoricalRangeOutcomeStatus.MATURING
    raise HistoricalRangeProjectionError(f"unsupported Phase 1 maturity {result.maturity_status}")


def _combine_maturity(statuses: set[HistoricalRangeOutcomeStatus]) -> HistoricalRangeOutcomeStatus:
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
