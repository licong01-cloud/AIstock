from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRevisionReason,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeSubjectType,
    HistoricalRangeOutcomeWorkItemV1,
)
from backend.services.advisory_historical_range.outcome_evaluator import (
    FrozenHistoricalRangeOutcomeInputFactory,
    HistoricalRangeAggregateOutcomeEvaluator,
    HistoricalRangeOutcomeSubjectInputV1,
    HistoricalRangeValuationPolicyBundleV1,
    HistoricalRangeValuationPolicySetV1,
    PostgresHistoricalRangeOutcomeEvaluator,
    PostgresHistoricalRangeOutcomeSubjectInputProvider,
)
from backend.services.advisory_historical_range.outcome_source import (
    HistoricalRangeOutcomeSourceError,
    HistoricalRangeSymbolPathReceiptV1,
)
from backend.services.advisory_historical_range.outcome_projection import (
    ExecutablePathOutcomeEngine,
    HistoricalRangeAggregateCalculationResultV1,
    HistoricalRangeOutcomeProjectionBuilder,
)
from backend.services.advisory_phase1.label_policy import Projection
from backend.services.advisory_phase1.outcome_engine import (
    OutcomeOwner,
    OwnerType,
    TerminalDisposition,
    TerminalResolution,
)
from backend.tests.advisory_phase1.test_outcome_engine import (
    AS_OF,
    _path,
    _policies,
    _request as _calculation_request,
    _source_binding,
    _source_revision_set,
)
from backend.tests.advisory_historical_range.test_r4_outcome_service import (
    _Evaluator as _ChildEvaluator,
    _work_item as _child_work_item,
)


def _ref(kind: HistoricalRangeArtifactKind, char: str) -> HistoricalRangeArtifactRefV1:
    digest = char * 64
    namespace = {
        HistoricalRangeArtifactKind.REQUEST: "requests",
        HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT: "candidate-artifacts",
        HistoricalRangeArtifactKind.DAY_RECEIPT: "day-receipts",
    }[kind]
    return HistoricalRangeArtifactRefV1(
        artifact_kind=kind,
        relative_path=f"{namespace}/{digest}.json",
        producer_contract_version="r4_test",
        payload_schema_version="r4_test",
        semantic_content_hash=digest,
        payload_sha256=digest,
        file_sha256=digest,
    )


def _range_policy(policy_hash: str) -> HistoricalRangeValuationPolicySetV1:
    formal = _policies()
    component_hashes = {
        role: str(index) * 64
        for index, role in enumerate(
            (
                "CALENDAR",
                "MARKET_DATA",
                "EXECUTION",
                "COST",
                "BENCHMARK",
                "CASH_RETURN",
                "TERMINAL",
                "BARRIER",
                "CORPORATE_ACTION",
            ),
            start=1,
        )
    }
    return HistoricalRangeValuationPolicySetV1(
        bundle=HistoricalRangeValuationPolicyBundleV1(
            policy_bundle_hash=policy_hash,
            calendar_version=formal.calendar.calendar_version,
            calendar_hash=str(formal.calendar.calendar_hash),
            component_hashes=component_hashes,
            horizons=(1, 2),
            projections_by_horizon={
                1: (
                    Projection.RETURN_GROSS,
                    Projection.RETURN_NET_ABSOLUTE,
                    Projection.RETURN_NET_EXCESS,
                    Projection.PATH_MFE,
                    Projection.PATH_MAE,
                    Projection.EXECUTABLE_MFE,
                    Projection.EXECUTABLE_MAE,
                ),
                2: (Projection.RETURN_GROSS,),
            },
            candidate_reference_notional=formal.bundle.candidate_reference_notional,
            benchmark_portfolio_notional=formal.bundle.benchmark_portfolio_notional,
        ),
        calendar=formal.calendar,
        market_data=formal.market_data,
        execution=formal.execution,
        cost=formal.cost,
        benchmark=formal.benchmark,
        cash_return=formal.cash_return,
        barrier=formal.barrier,
        terminal=formal.terminal,
    )


class _PolicyProvider:
    def __init__(self, policy: HistoricalRangeValuationPolicySetV1) -> None:
        self.policy = policy

    def load(self, policy_bundle_hash: str) -> HistoricalRangeValuationPolicySetV1:
        assert policy_bundle_hash == self.policy.bundle.policy_bundle_hash
        return self.policy


class _SubjectProvider:
    def __init__(self, subject: HistoricalRangeOutcomeSubjectInputV1) -> None:
        self.subject = subject
        self.calls = 0

    def load(self, work_item: HistoricalRangeOutcomeWorkItemV1) -> HistoricalRangeOutcomeSubjectInputV1:
        self.calls += 1
        return self.subject


class _SourceProvider:
    def __init__(self, receipt: HistoricalRangeSymbolPathReceiptV1) -> None:
        self.receipt = receipt

    def load_symbol_path(self, request):
        assert canonical_json_sha256(request.model_dump(mode="json")) == self.receipt.request_hash
        return self.receipt


class _MetadataCursor:
    def __init__(self, rows: tuple[dict[str, object], ...]) -> None:
        self.rows = rows
        self.query = ""
        self.params: tuple[object, ...] = ()

    def __enter__(self) -> "_MetadataCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, query: str, params: tuple[object, ...]) -> None:
        self.query = query
        self.params = params

    def fetchall(self) -> list[dict[str, object]]:
        return list(self.rows)


class _MetadataConnection:
    def __init__(self, rows: tuple[dict[str, object], ...]) -> None:
        self.cursor_instance = _MetadataCursor(rows)

    def __enter__(self) -> "_MetadataConnection":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def set_session(self, **_kwargs: object) -> None:
        return None

    def cursor(self, **_kwargs: object) -> _MetadataCursor:
        return self.cursor_instance

    def rollback(self) -> None:
        return None


def _work_item(
    *,
    subject_type: HistoricalRangeOutcomeSubjectType = HistoricalRangeOutcomeSubjectType.CANDIDATE,
    projection: HistoricalRangeOutcomeProjection = HistoricalRangeOutcomeProjection.RECOMMENDATION,
    window: HistoricalRangeEvaluationWindowType = HistoricalRangeEvaluationWindowType.FIXED_HORIZON,
    horizon: int = 1,
    exit_trade_date: date = date(2026, 7, 8),
) -> HistoricalRangeOutcomeWorkItemV1:
    ref = _ref(
        HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT
        if subject_type is HistoricalRangeOutcomeSubjectType.CANDIDATE
        else HistoricalRangeArtifactKind.DAY_RECEIPT,
        "a",
    )
    source_hash = canonical_json_sha256([ref.model_dump(mode="json")])
    return HistoricalRangeOutcomeWorkItemV1(
        range_run_id="run-1",
        subject_type=subject_type,
        subject_id="candidate-1"
        if subject_type is HistoricalRangeOutcomeSubjectType.CANDIDATE
        else "episode-1",
        subject_ref=ref,
        policy_bundle_ref=_ref(HistoricalRangeArtifactKind.REQUEST, "f"),
        projection=projection,
        evaluation_window_type=window,
        horizon_trade_days=horizon,
        policy_bundle_hash="f" * 64,
        decision_trade_date=date(2026, 7, 3),
        intended_entry_trade_date=date(2026, 7, 6),
        earliest_sell_trade_date=date(2026, 7, 7),
        exit_trade_date=exit_trade_date,
        label_as_of_trade_date=date(2026, 7, 10),
        source_revision_refs=(ref,),
        source_revision_set_hash=source_hash,
        producer_code_hash="e" * 64,
        outcome_contract_version="r4_v1",
        revision_reason=HistoricalRangeOutcomeRevisionReason.INITIAL,
    )


def test_postgres_subject_metadata_binds_episode_to_exact_day_receipt() -> None:
    item = _work_item(
        subject_type=HistoricalRangeOutcomeSubjectType.EPISODE,
        projection=HistoricalRangeOutcomeProjection.RECOMMENDATION,
        window=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
        horizon=0,
    )
    connection = _MetadataConnection(
        (
            {
                "symbol": "000001.SZ",
                "end_decision_trade_date": date(2026, 7, 8),
                "episode_closed": True,
            },
        )
    )
    provider = object.__new__(PostgresHistoricalRangeOutcomeSubjectInputProvider)
    provider._conn_factory = lambda: connection

    metadata = provider._metadata(item)

    assert metadata["episode_closed"] is True
    assert "day.day_receipt_ref = %s" in connection.cursor_instance.query
    assert "LIMIT 1" not in connection.cursor_instance.query.upper()
    assert connection.cursor_instance.params[-1].adapted == item.subject_ref.model_dump(
        mode="json"
    )


def test_postgres_subject_metadata_rejects_ambiguous_exact_ref_rows() -> None:
    item = _work_item()
    row = {
        "symbol": "000001.SZ",
        "end_decision_trade_date": date(2026, 7, 3),
        "episode_closed": False,
    }
    connection = _MetadataConnection((row, row))
    provider = object.__new__(PostgresHistoricalRangeOutcomeSubjectInputProvider)
    provider._conn_factory = lambda: connection

    with pytest.raises(ValueError, match="unavailable or ambiguous"):
        provider._metadata(item)

    assert "candidate.artifact_ref = %s" in connection.cursor_instance.query


def _subject(
    item: HistoricalRangeOutcomeWorkItemV1,
    *,
    terminal: TerminalResolution | None = None,
    episode_closed: bool = False,
) -> HistoricalRangeOutcomeSubjectInputV1:
    return HistoricalRangeOutcomeSubjectInputV1(
        owner=OutcomeOwner(
            owner_type=OwnerType.CANDIDATE,
            owner_key=item.subject_id,
            canonical_signal_id=f"range-signal:{item.subject_id}",
            observation_version_id=f"range-observation:{item.subject_id}",
            candidate_stage_evidence_id=f"range-stage:{item.subject_id}",
            symbol="000001.SZ",
            decision_as_of_trade_date=item.decision_trade_date,
        ),
        label_as_of_ts=AS_OF,
        source_artifact_ref_set_hash=item.source_revision_set_hash,
        source_revision_set=_source_revision_set(),
        price_source=_source_binding(),
        adjustment_source=_source_binding(),
        tradability_source=_source_binding(),
        terminal=terminal or TerminalResolution(disposition=TerminalDisposition.NONE),
        lifecycle_timeline=(
            item.decision_trade_date,
            item.intended_entry_trade_date,
            item.earliest_sell_trade_date,
            item.exit_trade_date,
        )
        if item.evaluation_window_type is HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE
        else None,
        episode_closed=episode_closed,
    )


def test_range_native_factory_uses_t_mark_without_phase0a_policy_identity() -> None:
    item = _work_item()
    policy = _range_policy(item.policy_bundle_hash)
    subject = _subject(item)
    provider = _SubjectProvider(subject)
    factory = FrozenHistoricalRangeOutcomeInputFactory(
        subject_provider=provider,
        policy_provider=_PolicyProvider(policy),
    )
    source_request = factory.source_request(item)
    receipt = HistoricalRangeSymbolPathReceiptV1(
        request_hash=canonical_json_sha256(source_request.model_dump(mode="json")),
        source_revision_set_hash=item.source_revision_set_hash,
        price_path=_path(),
        row_count=len(_path().bars),
    )
    evaluator = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt),
        input_factory=factory,
    )

    result = evaluator.evaluate(item)

    assert result.calculation_results[0].entry_price_raw_yuan == 10
    assert result.calculation_results[0].calculation_evidence.evidence_payload["policy_bundle_hash"] == "f" * 64
    assert "phase1_handoff_bundle_hash" not in policy.bundle.model_dump(mode="json")
    assert "admission_scope_id" not in policy.bundle.model_dump(mode="json")
    assert provider.calls == 1


def test_range_native_episode_stays_open_and_zero_sentinel() -> None:
    item = _work_item(
        subject_type=HistoricalRangeOutcomeSubjectType.EPISODE,
        projection=HistoricalRangeOutcomeProjection.EXECUTABLE,
        window=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
        horizon=0,
    )
    terminal = TerminalResolution(
        disposition=TerminalDisposition.RIGHT_CENSORED,
        symbol="000001.SZ",
        event_trade_date=date(2026, 7, 8),
        event_closed_at=AS_OF,
        source=_source_binding(),
        censor_reason_code="RANGE_END_ACTIVE",
    )
    subject = _subject(item, terminal=terminal, episode_closed=False)
    factory = FrozenHistoricalRangeOutcomeInputFactory(
        subject_provider=_SubjectProvider(subject),
        policy_provider=_PolicyProvider(_range_policy(item.policy_bundle_hash)),
    )
    source_request = factory.source_request(item)
    receipt = HistoricalRangeSymbolPathReceiptV1(
        request_hash=canonical_json_sha256(source_request.model_dump(mode="json")),
        source_revision_set_hash=item.source_revision_set_hash,
        price_path=_path(),
        row_count=len(_path().bars),
    )

    result = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt),
        input_factory=factory,
    ).evaluate(item)

    assert result.maturity_status.value == "CENSORED"
    assert result.horizon_trade_days == 0
    assert {entry.horizon_trading_days for entry in result.calculation_results} == {0}
    compact = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt), input_factory=factory, compact_results=True,
    ).evaluate(item)
    assert compact.calculation_result_set_hash == result.calculation_result_set_hash


def test_compact_closed_episode_preserves_native_holding_evidence() -> None:
    item = _work_item(
        subject_type=HistoricalRangeOutcomeSubjectType.EPISODE,
        projection=HistoricalRangeOutcomeProjection.EXECUTABLE,
        window=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
        horizon=0,
    )
    factory = FrozenHistoricalRangeOutcomeInputFactory(
        subject_provider=_SubjectProvider(_subject(item, episode_closed=True)),
        policy_provider=_PolicyProvider(_range_policy(item.policy_bundle_hash)),
    )
    request = factory.source_request(item)
    receipt = HistoricalRangeSymbolPathReceiptV1(
        request_hash=canonical_json_sha256(request.model_dump(mode="json")),
        source_revision_set_hash=item.source_revision_set_hash, price_path=_path(),
        row_count=len(_path().bars),
    )
    native = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt), input_factory=factory,
    ).evaluate(item)
    compact = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt), input_factory=factory, compact_results=True,
    ).evaluate(item)
    assert compact.calculation_result_set_hash == native.calculation_result_set_hash


def test_range_native_episode_censored_before_entry_preserves_range_end() -> None:
    range_end = date(2026, 7, 3)
    item = _work_item(
        subject_type=HistoricalRangeOutcomeSubjectType.EPISODE,
        projection=HistoricalRangeOutcomeProjection.RECOMMENDATION,
        window=HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE,
        horizon=0,
        exit_trade_date=range_end,
    )
    terminal = TerminalResolution(
        disposition=TerminalDisposition.RIGHT_CENSORED,
        symbol="000001.SZ",
        event_trade_date=range_end,
        event_closed_at=AS_OF,
        source=_source_binding(),
        censor_reason_code="RANGE_END_ACTIVE",
    )
    subject = _subject(item, terminal=terminal, episode_closed=False)
    factory = FrozenHistoricalRangeOutcomeInputFactory(
        subject_provider=_SubjectProvider(subject),
        policy_provider=_PolicyProvider(_range_policy(item.policy_bundle_hash)),
    )
    source_request = factory.source_request(item)
    receipt = HistoricalRangeSymbolPathReceiptV1(
        request_hash=canonical_json_sha256(source_request.model_dump(mode="json")),
        source_revision_set_hash=item.source_revision_set_hash,
        price_path=_path(),
        row_count=len(_path().bars),
    )

    result = PostgresHistoricalRangeOutcomeEvaluator(
        source_provider=_SourceProvider(receipt),
        input_factory=factory,
    ).evaluate(item)

    calculation = result.calculation_results[0]
    assert result.maturity_status.value == "CENSORED"
    assert "EPISODE_RIGHT_CENSORED_BEFORE_EARLIEST_SELL" in result.reason_codes
    assert calculation.projection_value_decimal is None
    assert calculation.entry_status.value == "UNAVAILABLE"
    assert calculation.exit_trade_date == range_end
    assert calculation.observed_holding_trading_days == 0
    assert calculation.event_closed_at == AS_OF


class _AggregateProvider:
    def __init__(self, children):
        self.children = children

    def list_child_outcomes_for_aggregate(self, *, work_item):
        return self.children


def _publish_child(store, child_item, child_result):
    builder = HistoricalRangeOutcomeProjectionBuilder()
    artifact = builder.build_artifact(
        work_item=child_item,
        result=child_result,
        outcome_version=1,
    )
    stored = store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
        producer_contract_version="r4_v1",
        payload_schema_version=artifact.schema_version,
        resolved_request_hash="9" * 64,
        payload=artifact.model_dump(mode="json"),
        range_run_id="run-1",
        upstream_refs=artifact.direct_upstream_refs,
    )
    return builder.build_fact(
        work_item=child_item,
        result=child_result,
        artifact=artifact,
        outcome_artifact_ref=stored.ref,
        outcome_version=1,
    )
def _cohort_item(children, subject_type=HistoricalRangeOutcomeSubjectType.LIST_VERSION):
    list_item = _work_item(
        subject_type=subject_type,
        projection=HistoricalRangeOutcomeProjection.EXECUTABLE,
    )
    list_payload = list_item.model_dump(
        mode="python", exclude={"outcome_logical_id", "outcome_input_hash"}
    )
    list_payload.update(
        source_revision_refs=(
            *list_item.source_revision_refs,
            *(child.outcome_artifact_ref for child in children),
        ),
        source_artifact_ref_set_hash=None,
        source_revision_set_hash=canonical_json_sha256(
            [child.outcome_artifact_ref.model_dump(mode="json") for child in children]
        ),
    )
    return HistoricalRangeOutcomeWorkItemV1.model_validate(list_payload)


def test_list_aggregate_uses_child_outcome_artifacts_without_price_read(tmp_path: Path) -> None:
    child_item = _child_work_item()
    store = HistoricalRangeArtifactStore(root=tmp_path)
    child_fact = _publish_child(store, child_item, _ChildEvaluator().evaluate(child_item))
    list_item = _cohort_item((child_fact,))

    result = HistoricalRangeAggregateOutcomeEvaluator(
        provider=_AggregateProvider((child_fact,)),
        artifact_store=store,
    ).evaluate(list_item)

    aggregate = result.calculation_results[0]
    assert isinstance(aggregate, HistoricalRangeAggregateCalculationResultV1)
    assert aggregate.projection_value_decimal == Decimal("0.089108910891")
    assert aggregate.child_outcome_refs == (child_fact.outcome_artifact_ref,)


def test_mature_absolute_return_survives_pending_excess_in_list_and_range(tmp_path):
    store = HistoricalRangeArtifactStore(root=tmp_path)
    child_item = _child_work_item()
    result = ExecutablePathOutcomeEngine().calculate(
        requests={projection: _calculation_request(projection) for projection in
                  (Projection.RETURN_GROSS, Projection.RETURN_NET_EXCESS)},
        timeline=None, evaluation_window_type=HistoricalRangeEvaluationWindowType.FIXED_HORIZON,
        horizon_trade_days=1,
    )
    assert result.maturity_status is HistoricalRangeOutcomeStatus.NOT_DUE
    child = _publish_child(store, child_item, result)
    expected = Decimal(child.outcome_json["calculation_results"][0]["projection_value_decimal"])
    for subject_type in (HistoricalRangeOutcomeSubjectType.LIST_VERSION, HistoricalRangeOutcomeSubjectType.RANGE):
        item = _cohort_item((child,), subject_type)
        aggregate = HistoricalRangeAggregateOutcomeEvaluator(
            provider=_AggregateProvider((child,)), artifact_store=store,
        ).evaluate(item)
        by_projection = {calculation.projection: calculation for calculation in aggregate.calculation_results}
        gross = by_projection[Projection.RETURN_GROSS]
        excess = by_projection[Projection.RETURN_NET_EXCESS]
        assert gross.maturity_status is HistoricalRangeOutcomeStatus.COMPLETE
        assert gross.projection_value_decimal == expected
        assert gross.maturity_coverage["complete"] == gross.maturity_coverage["eligible_total"] == 1
        assert gross.next_refresh_trade_date is None
        assert excess.maturity_status is HistoricalRangeOutcomeStatus.NOT_DUE
        assert excess.projection_value_decimal is None
        assert excess.maturity_coverage["not_due"] == 1
        assert "ADVISORY_PHASE1C3_BENCHMARK_UNAVAILABLE" in excess.reason_codes
        assert aggregate.maturity_status is HistoricalRangeOutcomeStatus.NOT_DUE
        child = _publish_child(store, item, aggregate)


@pytest.mark.parametrize("copies", [0, 2])
def test_aggregate_missing_or_duplicate_child_calculation_fails_closed(tmp_path, copies):
    store = HistoricalRangeArtifactStore(root=tmp_path)
    child_item = _child_work_item()
    result = _ChildEvaluator().evaluate(child_item)
    child = _publish_child(store, child_item, result)
    evaluator = HistoricalRangeAggregateOutcomeEvaluator(provider=_AggregateProvider((child,)), artifact_store=store)
    with pytest.raises(HistoricalRangeOutcomeSourceError, match="exactly one"):
        evaluator._aggregate_projection(
            work_item=_cohort_item((child,)), projection=Projection.RETURN_GROSS,
            children=(child,), values=[(child, result.calculation_results[0])] * copies,
        )


def test_empty_list_keeps_frozen_projection_catalog_through_range(tmp_path):
    store = HistoricalRangeArtifactStore(root=tmp_path)
    empty_item = _cohort_item(())
    policy = _range_policy(empty_item.policy_bundle_hash)
    empty = HistoricalRangeAggregateOutcomeEvaluator(
        provider=_AggregateProvider(()), artifact_store=store, policy_provider=_PolicyProvider(policy),
    ).evaluate(empty_item)
    expected = {Projection.RETURN_GROSS, Projection.RETURN_NET_ABSOLUTE, Projection.RETURN_NET_EXCESS,
                Projection.EXECUTABLE_MFE, Projection.EXECUTABLE_MAE}
    assert {item.projection for item in empty.calculation_results} == expected
    assert all(item.maturity_status is HistoricalRangeOutcomeStatus.CENSORED
               for item in empty.calculation_results)
    assert all(item.maturity_coverage['eligible_total'] == 0 for item in empty.calculation_results)


def test_twenty_carried_holds_are_exact_aggregate_members():
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.repository import PostgresHistoricalRangeRepository as Repository

    rows = [{"parent_subject_id": "list-hold", "expected_count": 20, "active_item_id": f"item-{i}",
             "child_subject_type": "LIST_MEMBER", "child_subject_id": f"item-{i}"} for i in range(20)]
    roster = Repository._aggregate_member_roster(rows)
    facts = tuple(SimpleNamespace(subject_type=HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
                                  subject_id=f"item-{i}") for i in range(20))
    assert Repository.require_aggregate_children(roster, "list-hold", facts) == facts
    with pytest.raises(HistoricalRangeOutcomeSourceError, match="every frozen member"):
        Repository.require_aggregate_children(roster, "list-hold", facts[:-1])
    with pytest.raises(HistoricalRangeOutcomeSourceError, match="every frozen member"):
        Repository.require_aggregate_children(roster, "list-hold", (*facts[:-1], facts[0]))
    with pytest.raises(HistoricalRangeOutcomeSourceError, match="active count"):
        Repository._aggregate_member_roster(rows[:-1])
    with pytest.raises(HistoricalRangeOutcomeSourceError, match="unique frozen subject"):
        Repository._aggregate_member_roster([{**rows[0], "child_subject_id": None}])
    sql = Repository._aggregate_subject_sql(HistoricalRangeOutcomeSubjectType.LIST_VERSION)
    assert "LEFT JOIN app.advisory_historical_range_candidate" in sql
    assert "WHEN item.action='HOLD' THEN item.list_item_id" in sql


def test_mixed_empty_and_twenty_hold_range_has_complete_projection_set(tmp_path):
    store = HistoricalRangeArtifactStore(root=tmp_path)
    empty_item = _cohort_item(())
    policy = _range_policy(empty_item.policy_bundle_hash)
    expected = {Projection.RETURN_GROSS, Projection.RETURN_NET_ABSOLUTE, Projection.RETURN_NET_EXCESS,
                Projection.EXECUTABLE_MFE, Projection.EXECUTABLE_MAE}
    empty = HistoricalRangeAggregateOutcomeEvaluator(provider=_AggregateProvider(()), artifact_store=store,
                 policy_provider=_PolicyProvider(policy)).evaluate(empty_item)
    empty_fact = _publish_child(store, empty_item, empty)
    result = ExecutablePathOutcomeEngine().calculate(
        requests={projection: _calculation_request(projection) for projection in expected}, timeline=None,
        evaluation_window_type=HistoricalRangeEvaluationWindowType.FIXED_HORIZON, horizon_trade_days=1)
    facts = []
    for index in range(20):
        fields = _child_work_item(subject_id=f"hold-{index}").model_dump(mode="python", exclude={"outcome_logical_id", "outcome_input_hash"})
        fields.update(subject_type=HistoricalRangeOutcomeSubjectType.LIST_MEMBER,
                      subject_ref=_ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "a"))
        facts.append(_publish_child(store, HistoricalRangeOutcomeWorkItemV1.model_validate(fields), result))
    fields = _cohort_item(tuple(facts)).model_dump(mode="python", exclude={"outcome_logical_id", "outcome_input_hash"})
    fields["subject_id"] = "nonempty-list"
    full_item = HistoricalRangeOutcomeWorkItemV1.model_validate(fields)
    full = HistoricalRangeAggregateOutcomeEvaluator(provider=_AggregateProvider(tuple(facts)), artifact_store=store,
               policy_provider=_PolicyProvider(policy)).evaluate(full_item)
    assert all(item.maturity_coverage["eligible_total"] == 20 for item in full.calculation_results)
    children = (empty_fact, _publish_child(store, full_item, full))
    aggregate = HistoricalRangeAggregateOutcomeEvaluator(provider=_AggregateProvider(children), artifact_store=store,
                    policy_provider=_PolicyProvider(policy)).evaluate(_cohort_item(children, HistoricalRangeOutcomeSubjectType.RANGE))
    assert {item.projection for item in aggregate.calculation_results} == expected
    assert all(item.maturity_coverage["eligible_total"] == 2 for item in aggregate.calculation_results)
