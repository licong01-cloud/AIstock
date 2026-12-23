"""Deterministic R4 outcome work-set expansion over immutable R3 subject seeds."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import date
from dataclasses import dataclass, field
from hashlib import sha256
from functools import lru_cache
import orjson
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactRefV1,
    HistoricalRangeArtifactKind,
    OUTCOME_WORK_ITEM_SCHEMA_VERSION,
    derive_outcome_logical_id,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRefreshRequestV1,
    HistoricalRangeOutcomeRevisionReason,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeSubjectType,
    HistoricalRangeOutcomeWorkItemV1,
    require_sha256,
)


class HistoricalRangeOutcomeSubjectSeedV1(BaseModel):
    """Exact R3 subject identity used to expand candidate/episode/list/range work."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    range_run_id: str = Field(min_length=1, max_length=160)
    subject_type: HistoricalRangeOutcomeSubjectType
    subject_id: str = Field(min_length=1, max_length=160)
    subject_ref: HistoricalRangeArtifactRefV1
    symbol: str | None = Field(default=None, min_length=1, max_length=32)
    decision_trade_date: date
    label_as_of_trade_date: date
    source_revision_refs: tuple[HistoricalRangeArtifactRefV1, ...] = Field(min_length=1)
    intended_entry_trade_date: date | None = None
    earliest_sell_trade_date: date | None = None
    exit_trade_date: date | None = None
    episode_closed: bool = False

    @field_validator("source_revision_refs")
    @classmethod
    def _source_refs(cls, value: tuple[HistoricalRangeArtifactRefV1, ...]) -> tuple[HistoricalRangeArtifactRefV1, ...]:
        ordered = tuple(sorted(value, key=lambda item: item.semantic_content_hash))
        if len(ordered) != len({item.semantic_content_hash for item in ordered}):
            raise ValueError("subject source refs must be unique")
        return ordered


class HistoricalRangeOutcomeSubjectSeedProvider(Protocol):
    def list_subject_seeds(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        after_key: tuple[str, str, str] | None,
        limit: int,
    ) -> tuple[HistoricalRangeOutcomeSubjectSeedV1, ...]: ...


class HistoricalRangeOutcomeCalendar(Protocol):
    def timeline(
        self,
        *,
        policy_bundle_hash: str,
        decision_trade_date: date,
        horizon_trade_days: int,
    ) -> tuple[date, date, date, date]: ...

    def next_trading_day(self, *, policy_bundle_hash: str, current_trade_date: date) -> date: ...


class HistoricalRangeOutcomeInputIdentityV1(BaseModel):
    """Exact upstream artifacts plus the frozen calculation-source identity."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    source_revision_refs: tuple[HistoricalRangeArtifactRefV1, ...] = Field(min_length=1)
    source_revision_set_hash: str = Field(min_length=64, max_length=64)

    @field_validator("source_revision_refs")
    @classmethod
    def _refs(cls, value: tuple[HistoricalRangeArtifactRefV1, ...]) -> tuple[HistoricalRangeArtifactRefV1, ...]:
        ordered = tuple(
            sorted(
                value,
                key=lambda item: (
                    item.artifact_kind.value,
                    item.semantic_content_hash,
                    item.relative_path,
                ),
            )
        )
        if len(ordered) != len(
            {(item.artifact_kind, item.semantic_content_hash, item.relative_path) for item in ordered}
        ):
            raise ValueError("outcome input artifact refs must be unique")
        return ordered

    @field_validator("source_revision_set_hash")
    @classmethod
    def _hash(cls, value: str) -> str:
        return require_sha256(value, field_name="source_revision_set_hash")


@dataclass(frozen=True, slots=True)
class CompactOutcomeInputIdentity:
    source_revision_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    source_revision_set_hash: str

    def __post_init__(self):
        if not self.source_revision_refs:
            raise ValueError("outcome input artifact refs cannot be empty")
        refs = HistoricalRangeOutcomeInputIdentityV1._refs(self.source_revision_refs)
        require_sha256(self.source_revision_set_hash, field_name="source_revision_set_hash")
        object.__setattr__(self, "source_revision_refs", refs)


class HistoricalRangeOutcomeInputIdentityResolver(Protocol):
    def resolve(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        seed: HistoricalRangeOutcomeSubjectSeedV1,
        projection: Any,
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
        timeline: tuple[date, date, date, date],
    ) -> HistoricalRangeOutcomeInputIdentityV1: ...


class SeedArtifactOutcomeInputIdentityResolver:
    """Deterministic contract-test resolver; production composition injects DB freezing."""

    def resolve(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        seed: HistoricalRangeOutcomeSubjectSeedV1,
        projection: Any,
        evaluation_window_type: HistoricalRangeEvaluationWindowType,
        horizon_trade_days: int,
        timeline: tuple[date, date, date, date],
    ) -> HistoricalRangeOutcomeInputIdentityV1:
        del projection, evaluation_window_type, horizon_trade_days, timeline
        refs = tuple((*seed.source_revision_refs, request.policy_bundle_ref))
        return HistoricalRangeOutcomeInputIdentityV1(
            source_revision_refs=refs,
            source_revision_set_hash=canonical_json_sha256(
                [item.model_dump(mode="json") for item in seed.source_revision_refs]
            ),
        )


@lru_cache(maxsize=8192)
def _ref_fields(ref):
    return tuple(ref.model_dump(mode="json").items())


def _ref_json(ref):
    return dict(_ref_fields(ref))


def _plain_hash(value):
    return sha256(orjson.dumps(value, option=orjson.OPT_SORT_KEYS)).hexdigest()


@lru_cache(maxsize=2048)
def _small_ref_set_identity(refs):
    ordered = tuple(sorted(refs, key=lambda ref: ref.semantic_content_hash))
    if not ordered or len(ordered) != len({ref.semantic_content_hash for ref in ordered}):
        raise ValueError("source revision refs must be unique and non-empty")
    return ordered, _plain_hash(tuple(_ref_json(ref) for ref in ordered))


@dataclass(frozen=True, slots=True)
class CompactOutcomeWorkItem:
    """Operation-local work identity derived from the validated request and seed."""

    range_run_id: str
    subject_type: HistoricalRangeOutcomeSubjectType
    subject_id: str
    subject_ref: HistoricalRangeArtifactRefV1
    policy_bundle_ref: HistoricalRangeArtifactRefV1
    projection: HistoricalRangeOutcomeProjection
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trade_days: int
    policy_bundle_hash: str
    decision_trade_date: date
    intended_entry_trade_date: date | None
    earliest_sell_trade_date: date | None
    exit_trade_date: date | None
    label_as_of_trade_date: date
    source_revision_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    source_revision_set_hash: str
    producer_code_hash: str
    outcome_contract_version: str
    revision_reason: HistoricalRangeOutcomeRevisionReason
    predecessor_outcome_ref: HistoricalRangeArtifactRefV1 | None = None
    revision_evidence_ref: HistoricalRangeArtifactRefV1 | None = None
    schema_version: str = OUTCOME_WORK_ITEM_SCHEMA_VERSION
    source_artifact_ref_set_hash: str | None = None
    outcome_logical_id: str | None = None
    outcome_input_hash: str | None = None
    valuation_input_key: tuple = field(init=False, repr=False, compare=False)

    model_fields = HistoricalRangeOutcomeWorkItemV1.model_fields

    def __post_init__(self):
        if self.policy_bundle_ref.artifact_kind is not HistoricalRangeArtifactKind.REQUEST or self.policy_bundle_ref.payload_sha256 != self.policy_bundle_hash:
            raise ValueError("work item policy artifact ref/hash pair does not match")
        if len(self.source_revision_refs) <= 8:
            refs, refs_hash = _small_ref_set_identity(self.source_revision_refs)
        else:
            refs = tuple(sorted(self.source_revision_refs, key=lambda item: item.semantic_content_hash))
            if len(refs) != len({item.semantic_content_hash for item in refs}):
                raise ValueError("source revision refs must be unique")
            refs_hash = _plain_hash(tuple(_ref_json(item) for item in refs))
        if self.source_artifact_ref_set_hash is not None and self.source_artifact_ref_set_hash != refs_hash:
            raise ValueError("source_artifact_ref_set_hash does not match exact refs")
        if self.revision_reason is HistoricalRangeOutcomeRevisionReason.INITIAL:
            if self.predecessor_outcome_ref is not None or self.revision_evidence_ref is not None:
                raise ValueError("initial outcome work cannot carry predecessor/correction evidence")
        elif self.predecessor_outcome_ref is None or self.predecessor_outcome_ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME:
            raise ValueError("non-initial outcome work requires an exact OUTCOME predecessor")
        if self.revision_reason in (HistoricalRangeOutcomeRevisionReason.SOURCE_CORRECTION,
                                    HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION) and self.revision_evidence_ref is None:
            raise ValueError("correction work requires immutable revision evidence")
        logical_id = derive_outcome_logical_id(self.subject_type, self.subject_id, self.projection,
                                               self.evaluation_window_type, self.horizon_trade_days, self.policy_bundle_hash)
        object.__setattr__(self, "source_revision_refs", refs)
        object.__setattr__(self, "source_artifact_ref_set_hash", refs_hash)
        payload = self.model_dump(mode="json", exclude={"outcome_logical_id", "outcome_input_hash"})
        input_hash = _plain_hash(payload)
        if self.outcome_logical_id is not None and self.outcome_logical_id != logical_id:
            raise ValueError("outcome_logical_id does not match work identity")
        if self.outcome_input_hash is not None and self.outcome_input_hash != input_hash:
            raise ValueError("outcome_input_hash does not match canonical work item")
        object.__setattr__(self, "outcome_logical_id", logical_id)
        object.__setattr__(self, "outcome_input_hash", input_hash)
        object.__setattr__(self, "valuation_input_key", tuple(getattr(self,name) for name in self.model_fields
            if name not in {"projection", "outcome_logical_id", "outcome_input_hash"}))

    def model_dump(self, *, mode="python", exclude=()):
        result = {name: getattr(self, name) for name in self.model_fields if name not in exclude}
        if mode == "json":
            for name in ("subject_ref", "policy_bundle_ref", "predecessor_outcome_ref", "revision_evidence_ref"):
                if name in result and result[name] is not None:
                    result[name] = _ref_json(result[name])
            if "source_revision_refs" in result:
                result["source_revision_refs"] = [_ref_json(item) for item in self.source_revision_refs]
            for name in ("subject_type", "projection", "evaluation_window_type", "revision_reason"):
                if name in result:
                    result[name] = result[name].value
            for name in ("decision_trade_date", "intended_entry_trade_date", "earliest_sell_trade_date", "exit_trade_date", "label_as_of_trade_date"):
                if name in result and result[name] is not None:
                    result[name] = result[name].isoformat()
        return result


@dataclass(frozen=True, slots=True)
class InitialCandidateWork:
    """Stable candidate identity before the worker derives frozen source hashes."""

    seed: HistoricalRangeOutcomeSubjectSeedV1
    projection: HistoricalRangeOutcomeProjection
    horizon_trade_days: int
    timeline: tuple[date, date, date, date]
    policy_bundle_ref: HistoricalRangeArtifactRefV1
    policy_bundle_hash: str
    producer_code_hash: str
    outcome_contract_version: str
    outcome_logical_id: str
    benchmark_result: Any = None
    evaluation_window_type = HistoricalRangeEvaluationWindowType.FIXED_HORIZON
    revision_reason = HistoricalRangeOutcomeRevisionReason.INITIAL
    @property
    def subject_type(self):
        return self.seed.subject_type

    @property
    def range_run_id(self):
        return self.seed.range_run_id

    @property
    def subject_id(self):
        return self.seed.subject_id

    @property
    def subject_ref(self):
        return self.seed.subject_ref

    @property
    def label_as_of_trade_date(self):
        return self.seed.label_as_of_trade_date

    def bind_source(self, source_revision_set_hash):
        return CompactOutcomeWorkItem(
            range_run_id=self.range_run_id, subject_type=self.subject_type,
            subject_id=self.subject_id, subject_ref=self.subject_ref, policy_bundle_ref=self.policy_bundle_ref,
            projection=self.projection, evaluation_window_type=self.evaluation_window_type,
            horizon_trade_days=self.horizon_trade_days, policy_bundle_hash=self.policy_bundle_hash,
            decision_trade_date=self.timeline[0], intended_entry_trade_date=self.timeline[1],
            earliest_sell_trade_date=self.timeline[2], exit_trade_date=self.timeline[3],
            label_as_of_trade_date=self.label_as_of_trade_date,
            source_revision_refs=(*self.seed.source_revision_refs, self.policy_bundle_ref,
                                  *((self.benchmark_result.artifact_ref,) if self.benchmark_result is not None else ())),
            source_revision_set_hash=source_revision_set_hash,
            producer_code_hash=self.producer_code_hash, outcome_contract_version=self.outcome_contract_version,
            revision_reason=self.revision_reason, outcome_logical_id=self.outcome_logical_id,
        )


@dataclass(frozen=True, slots=True)
class CompactOutcomeSlice:
    items: tuple[CompactOutcomeWorkItem | InitialCandidateWork, ...]
    next_cursor: dict[str, Any] | None
    exhausted: bool

    def __post_init__(self):
        if self.exhausted == (self.next_cursor is not None):
            raise ValueError("exhausted slice must omit cursor and non-exhausted slice must retain cursor")
        keys = [_item_key(item) for item in self.items]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ValueError("outcome slice items must be sorted by unique stable key")


class HistoricalRangeOutcomePlanner:
    """Expand immutable subjects into one item per projection/window/horizon."""

    def __init__(
        self,
        *,
        subject_provider: HistoricalRangeOutcomeSubjectSeedProvider,
        calendar: HistoricalRangeOutcomeCalendar,
        producer_code_hash: str,
        outcome_contract_version: str,
        input_identity_resolver: HistoricalRangeOutcomeInputIdentityResolver | None = None,
        latest_outcome: Callable[[str], HistoricalRangeOutcomeFactV1 | None] | None = None,
        aggregate_commit_boundaries: bool = False,
        compact_work_items: bool = False,
    ) -> None:
        self._subject_provider = subject_provider
        self._calendar = calendar
        self._producer_code_hash = require_sha256(producer_code_hash, field_name="producer_code_hash")
        self._outcome_contract_version = outcome_contract_version
        self._input_identity_resolver = input_identity_resolver or SeedArtifactOutcomeInputIdentityResolver()
        self._latest_outcome = latest_outcome or (lambda _logical_id: None)
        self._aggregate_commit_boundaries = aggregate_commit_boundaries
        self._compact_work_items = compact_work_items

    def plan_slice(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        cursor: dict[str, Any] | None,
        limit: int,
        candidate_only: bool = False,
    ) -> "HistoricalRangeOutcomeSliceV1":
        if limit < 1:
            raise ValueError("outcome planner limit must be positive")
        if request.producer_code_hash != self._producer_code_hash:
            raise ValueError("planner producer code hash differs from refresh request")
        if request.outcome_contract_version != self._outcome_contract_version:
            raise ValueError("planner outcome contract version differs from refresh request")
        reset = getattr(self._input_identity_resolver, "begin_slice", None)
        if reset is not None:
            reset()
        after_key = _cursor_key(cursor)
        # The provider includes the cursor's subject so any remaining
        # projection/horizon items can be reconstructed after a checkpoint.
        # A subject expands into multiple projection/horizon work items.  Keep
        # subject paging bounded so a 500-item slice cannot precompute and then
        # discard thousands of later-subject source revisions.
        seed_limit = (
            min(2000, max(1, limit // max(1, len(request.horizons) * len(request.requested_projections)) + 2))
            if self._aggregate_commit_boundaries else min(limit + 1, 51)
        )
        fresh_candidate_roster = False
        if request.requested_outcome_logical_ids:
            seed_pages: list[HistoricalRangeOutcomeSubjectSeedV1] = []
            scan_after = after_key[:3] if after_key is not None else None
            while True:
                page = self._subject_provider.list_subject_seeds(
                    request=request,
                    after_key=scan_after,
                    limit=seed_limit,
                )
                fresh = tuple(
                    seed
                    for seed in page
                    if scan_after is None
                    or (seed.range_run_id, seed.subject_type.value, seed.subject_id)
                    > scan_after
                    # The initial cursor subject may still have unconsumed
                    # projection/horizon items; only later seed pages exclude it.
                    or (
                        not seed_pages
                        and (seed.range_run_id, seed.subject_type.value, seed.subject_id)
                        == scan_after
                    )
                )
                seed_pages.extend(fresh)
                if len(page) < seed_limit or not fresh:
                    break
                last = fresh[-1]
                scan_after = (
                    last.range_run_id,
                    last.subject_type.value,
                    last.subject_id,
                )
            seeds = tuple(seed_pages)
            all_seeds_loaded = True
        else:
            seed_cursor = after_key[:3] if after_key is not None else None
            initial_loader = getattr(self._subject_provider, "list_initial_candidate_seeds", None)
            initial_seeds = (initial_loader(request=request, after_key=seed_cursor, limit=seed_limit)
                             if candidate_only and initial_loader is not None else None)
            if initial_seeds is not None:
                if not initial_seeds:
                    return None
                seeds = initial_seeds
                fresh_candidate_roster = True
                # Other subject types still follow the candidate phase.
                all_seeds_loaded = (len(seeds) < seed_limit and
                                    request.requested_subject_types == (HistoricalRangeOutcomeSubjectType.CANDIDATE,))
            else:
                seeds = self._subject_provider.list_subject_seeds(
                    request=request, after_key=seed_cursor, limit=seed_limit,
                )
                all_seeds_loaded = len(seeds) < seed_limit
        items = []
        item_type = CompactOutcomeWorkItem if self._compact_work_items else HistoricalRangeOutcomeWorkItemV1
        scanned_through = after_key
        phase = None
        for seed in seeds:
            if candidate_only and seed.subject_type not in {
                HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
            }:
                if (after_key is not None and seed.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE
                        and (seed.range_run_id, seed.subject_type.value, seed.subject_id,
                             request.requested_projections[-1].value, "EPISODE_LIFECYCLE", 0) <= after_key):
                    continue
                if not items:
                    return None
                all_seeds_loaded = False
                break
            next_phase = (seed.range_run_id, seed.subject_type)
            if self._aggregate_commit_boundaries and phase is not None and phase != next_phase and any(
                after_key is None or _item_key(item) > after_key for item in items
            ):
                # A list/range aggregate must resolve its child set from committed
                # facts, including the final child page crossing this boundary.
                all_seeds_loaded = False
                break
            phase = next_phase
            if seed.label_as_of_trade_date != request.label_as_of_trade_date:
                raise ValueError("subject seed label-as-of differs from refresh request")
            windows = (
                ((HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE, 0),)
                if seed.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE
                else tuple((HistoricalRangeEvaluationWindowType.FIXED_HORIZON, horizon) for horizon in request.horizons)
            )
            for window, horizon in windows:
                projections = request.requested_projections
                if window is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE:
                    projections = request.requested_projections
                for projection in projections:
                    pre_key = (seed.range_run_id, seed.subject_type.value, seed.subject_id,
                               projection.value, window.value, horizon)
                    if after_key is not None and pre_key <= after_key:
                        continue
                    if window is HistoricalRangeEvaluationWindowType.FIXED_HORIZON:
                        timeline = self._calendar.timeline(
                            policy_bundle_hash=str(request.policy_bundle_hash),
                            decision_trade_date=seed.decision_trade_date,
                            horizon_trade_days=horizon,
                        )
                        intended_entry, earliest_sell, exit_date = timeline[1:]
                    else:
                        intended_entry = self._calendar.next_trading_day(
                            policy_bundle_hash=str(request.policy_bundle_hash),
                            current_trade_date=seed.decision_trade_date,
                        )
                        earliest_sell = self._calendar.next_trading_day(
                            policy_bundle_hash=str(request.policy_bundle_hash),
                            current_trade_date=intended_entry,
                        )
                        if seed.exit_trade_date is None:
                            raise ValueError("episode seed lacks exact EXIT/range-end decision date")
                        if seed.episode_closed:
                            projected_exit_date = (
                                self._calendar.next_trading_day(
                                    policy_bundle_hash=str(request.policy_bundle_hash),
                                    current_trade_date=seed.exit_trade_date,
                                )
                                if projection is HistoricalRangeOutcomeProjection.EXECUTABLE
                                else seed.exit_trade_date
                            )
                            exit_date = max(projected_exit_date, earliest_sell)
                        else:
                            exit_date = seed.exit_trade_date
                        timeline = (
                            seed.decision_trade_date,
                            intended_entry,
                            earliest_sell,
                            exit_date,
                        )
                    if candidate_only:
                        logical_id = derive_outcome_logical_id(
                            seed.subject_type, seed.subject_id, projection, window, horizon, request.policy_bundle_hash,
                        )
                        if not fresh_candidate_roster and self._latest_outcome(logical_id) is not None:
                            return None
                        benchmark_for_timeline = getattr(self._input_identity_resolver, "benchmark_for_timeline", None)
                        benchmark_result = benchmark_for_timeline(timeline, seed.subject_type) if benchmark_for_timeline else None
                        items.append(InitialCandidateWork(
                            seed, projection, horizon, timeline, request.policy_bundle_ref, request.policy_bundle_hash,
                            self._producer_code_hash, self._outcome_contract_version, logical_id, benchmark_result,
                        ))
                        if scanned_through is None or pre_key > scanned_through:
                            scanned_through = pre_key
                        continue
                    input_identity = self._input_identity_resolver.resolve(
                        request=request,
                        seed=seed,
                        projection=projection,
                        evaluation_window_type=window,
                        horizon_trade_days=horizon,
                        timeline=timeline,
                    )
                    logical_hint = item_type(
                        range_run_id=seed.range_run_id,
                        subject_type=seed.subject_type,
                        subject_id=seed.subject_id,
                        subject_ref=seed.subject_ref,
                        policy_bundle_ref=request.policy_bundle_ref,
                        projection=projection,
                        evaluation_window_type=window,
                        horizon_trade_days=horizon,
                        policy_bundle_hash=str(request.policy_bundle_hash),
                        decision_trade_date=seed.decision_trade_date,
                        intended_entry_trade_date=intended_entry,
                        earliest_sell_trade_date=earliest_sell,
                        exit_trade_date=exit_date,
                        label_as_of_trade_date=seed.label_as_of_trade_date,
                        source_revision_refs=input_identity.source_revision_refs,
                        source_revision_set_hash=input_identity.source_revision_set_hash,
                        producer_code_hash=self._producer_code_hash,
                        outcome_contract_version=self._outcome_contract_version,
                        revision_reason=HistoricalRangeOutcomeRevisionReason.INITIAL,
                    )
                    key = _item_key(logical_hint)
                    if scanned_through is None or key > scanned_through:
                        scanned_through = key
                    if (
                        request.requested_outcome_logical_ids
                        and str(logical_hint.outcome_logical_id)
                        not in request.requested_outcome_logical_ids
                    ):
                        continue
                    predecessor = self._latest_outcome(str(logical_hint.outcome_logical_id))
                    if predecessor is not None:
                        if (request.calculation_upgrade_evidence_ref is not None
                                and predecessor.outcome_contract_version == "advisory_phase1r_r4_outcome_v1"
                                and logical_hint.outcome_contract_version == "advisory_phase1r_r4_outcome_v2"):
                            if predecessor.label_as_of_trade_date > request.label_as_of_trade_date:
                                raise ValueError("automatic calculation correction cannot move label-as-of backward")
                            revision_reason = HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION
                            revision_evidence_ref = request.calculation_upgrade_evidence_ref
                        elif request.correction_reason is None:
                            if predecessor.source_revision_set_hash != logical_hint.source_revision_set_hash:
                                raise ValueError(
                                    "changed source revision set requires explicit SOURCE_CORRECTION evidence"
                                )
                            if (
                                predecessor.producer_code_hash != logical_hint.producer_code_hash
                                or predecessor.outcome_contract_version != logical_hint.outcome_contract_version
                            ):
                                raise ValueError(
                                    "changed producer identity requires explicit CALCULATION_CORRECTION evidence"
                                )
                            if predecessor.maturity_status in {
                                HistoricalRangeOutcomeStatus.COMPLETE,
                                HistoricalRangeOutcomeStatus.CENSORED,
                                HistoricalRangeOutcomeStatus.TERMINAL,
                                HistoricalRangeOutcomeStatus.FAILED,
                            }:
                                continue
                            if (
                                predecessor.next_refresh_trade_date is not None
                                and predecessor.next_refresh_trade_date > request.label_as_of_trade_date
                            ):
                                continue
                            revision_reason = HistoricalRangeOutcomeRevisionReason.MATURITY_ADVANCE
                            revision_evidence_ref = None
                        else:
                            if (
                                request.correction_reason
                                is HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION
                                and predecessor.producer_code_hash
                                == logical_hint.producer_code_hash
                                and predecessor.outcome_contract_version
                                == logical_hint.outcome_contract_version
                            ):
                                if (
                                    predecessor.source_revision_set_hash
                                    != logical_hint.source_revision_set_hash
                                ):
                                    raise ValueError(
                                        "changed source revision set requires explicit SOURCE_CORRECTION evidence"
                                    )
                                continue
                            if (
                                request.correction_reason
                                is HistoricalRangeOutcomeRevisionReason.SOURCE_CORRECTION
                                and predecessor.source_revision_set_hash
                                == logical_hint.source_revision_set_hash
                            ):
                                if (
                                    predecessor.producer_code_hash
                                    != logical_hint.producer_code_hash
                                    or predecessor.outcome_contract_version
                                    != logical_hint.outcome_contract_version
                                ):
                                    raise ValueError(
                                        "changed producer identity requires explicit CALCULATION_CORRECTION evidence"
                                    )
                                continue
                            revision_reason = request.correction_reason
                            revision_evidence_ref = request.correction_evidence_ref
                        payload = logical_hint.model_dump(
                            mode="python",
                            exclude={"outcome_logical_id", "outcome_input_hash"},
                        )
                        payload.update(
                            revision_reason=revision_reason,
                            predecessor_outcome_ref=predecessor.outcome_artifact_ref,
                            revision_evidence_ref=revision_evidence_ref,
                        )
                        logical_hint = item_type(**payload)
                    items.append(logical_hint)
        items.sort(key=_item_key)
        if after_key is not None:
            items = [item for item in items if _item_key(item) > after_key]
        if candidate_only and not items:
            return None
        selected = tuple(items[:limit])
        exhausted = all_seeds_loaded and len(items) <= limit
        next_cursor = None
        if not exhausted:
            # Advance through all scanned keys only when every selected item
            # fits. Reused/terminal items still constitute scan progress, even
            # on an empty page. If work was truncated, retain the last emitted
            # key so the next slice cannot skip any unprocessed item.
            continuation = _item_key(selected[-1]) if len(items) > limit else scanned_through
            if continuation is None or (after_key is not None and continuation <= after_key):
                raise ValueError("outcome subject page did not advance stable key")
            next_cursor = {"key": list(continuation)}
        slice_type = CompactOutcomeSlice if self._compact_work_items else HistoricalRangeOutcomeSliceV1
        return slice_type(
            items=selected,
            next_cursor=next_cursor,
            exhausted=exhausted,
        )

    def plan_initial_candidate_slice(self, *, request, cursor, limit):
        """Do not resolve the next dependent subject phase during prefetch."""
        return self.plan_slice(request=request, cursor=cursor, limit=limit, candidate_only=True)


class HistoricalRangeOutcomeSliceV1(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    items: tuple[HistoricalRangeOutcomeWorkItemV1, ...]
    next_cursor: dict[str, Any] | None = None
    exhausted: bool

    @model_validator(mode="after")
    def _closure(self) -> "HistoricalRangeOutcomeSliceV1":
        if self.exhausted == (self.next_cursor is not None):
            raise ValueError("exhausted slice must omit cursor and non-exhausted slice must retain cursor")
        keys = [_item_key(item) for item in self.items]
        if keys != sorted(keys) or len(keys) != len(set(keys)):
            raise ValueError("outcome slice items must be sorted by unique stable key")
        return self

    @classmethod
    def from_items(
        cls, items: Iterable[HistoricalRangeOutcomeWorkItemV1], *, exhausted: bool
    ) -> "HistoricalRangeOutcomeSliceV1":
        ordered = tuple(sorted(items, key=_item_key))
        return cls(
            items=ordered,
            exhausted=exhausted,
            next_cursor=({"key": list(_item_key(ordered[-1]))} if ordered and not exhausted else None),
        )


def _item_key(item: HistoricalRangeOutcomeWorkItemV1) -> tuple[str, str, str, str, str, int]:
    return (
        item.range_run_id,
        item.subject_type.value,
        item.subject_id,
        item.projection.value,
        item.evaluation_window_type.value,
        item.horizon_trade_days,
    )


def _cursor_key(
    cursor: dict[str, Any] | None,
) -> tuple[str, str, str, str, str, int] | None:
    if not cursor:
        return None
    key = cursor.get("key")
    if not isinstance(key, list) or len(key) != 6:
        raise ValueError("outcome planner cursor is malformed")
    return (
        str(key[0]),
        str(key[1]),
        str(key[2]),
        str(key[3]),
        str(key[4]),
        int(key[5]),
    )
