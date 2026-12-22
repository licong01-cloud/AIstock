"""Performance gates for the existing Phase 1R outcome contracts."""
from datetime import UTC, date, datetime

import pytest

from backend.services.advisory_historical_range.outcome_source import (
    PostgresHistoricalRangeOutcomeSourceProvider,
    freeze_database_outcome_binding,
)
from backend.services.advisory_historical_range.repository import PostgresHistoricalRangeRepository
from backend.tests.advisory_historical_range.test_r4_outcome_source import (
    _Connection,
    _fallback_calendars,
    _path_row,
)


def test_bound_source_bulk_preload_reuses_dates_and_preserves_source_hash():
    from backend.services.advisory_historical_range.outcome_perf import BatchedDatabaseOutcomeSourceProvider

    batch, label, calendar_rows, trading_days = _fallback_calendars()
    binding = freeze_database_outcome_binding(
        conn_factory=lambda: _Connection(calendar_rows), batch=batch,
        label_as_of_trade_date=label, file_binding={"binding_hash": "a" * 64},
        file_calendar=(trading_days[0],),
    )
    rows = tuple({**_path_row(adjustment_present=True, limit_present=True), "trade_date": day} for day in trading_days)
    old_connections = iter((_Connection(calendar_rows), _Connection(rows)))
    old = PostgresHistoricalRangeOutcomeSourceProvider(
        conn_factory=lambda: next(old_connections), database_source_binding=binding,
    )
    columns = ("trade_date", "open_li", "high_li", "low_li", "close_li", "adj_factor",
               "adjustment_present", "suspended", "up_limit", "down_limit", "limit_present")
    market_rows = tuple((symbol, *(row[column] for column in columns))
                        for symbol in ("000001.SZ", "000002.SZ") for row in rows)
    connections = iter((_Connection(calendar_rows), _Connection(market_rows)))
    new = BatchedDatabaseOutcomeSourceProvider(
        conn_factory=lambda: next(connections), database_source_binding=binding,
    )
    new.preload_symbols(request_hash="b" * 64, symbols=("000001.SZ", "000002.SZ"))
    as_of = datetime.combine(label, datetime.max.time(), tzinfo=UTC)
    for start in trading_days[:-1]:
        args = dict(symbol="000001.SZ", start_trade_date=start, end_trade_date=trading_days[-1], label_as_of_ts=as_of)
        assert new.resolve_source_revision_bundle(**args) == old.resolve_source_revision_bundle(**args)
    from backend.services.advisory_historical_range.outcome_source import HistoricalRangeSymbolPathRequestV1

    bundle = new.resolve_source_revision_bundle(**args)
    path_request = HistoricalRangeSymbolPathRequestV1(
        symbol=args["symbol"], start_trade_date=args["start_trade_date"],
        end_trade_date=args["end_trade_date"], label_as_of_trade_date=label,
        source_available_at=as_of, price_source=bundle.price_source,
        adjustment_source=bundle.adjustment_source, tradability_source=bundle.tradability_source,
        expected_source_revision_set_hash=bundle.source_revision_set.source_revision_set_hash,
    )
    first = new.load_symbol_path(path_request)
    assert first == old.load_symbol_path(path_request)
    assert new.load_symbol_path(path_request) is first
    with pytest.raises(ValueError, match="preloaded"):
        new.resolve_source_revision_bundle(symbol="000003.SZ", start_trade_date=trading_days[0],
                                           end_trade_date=trading_days[-1], label_as_of_ts=as_of)
    with pytest.raises(StopIteration):
        next(connections)


def test_exact_outcome_batch_lookup_uses_one_query(tmp_path):
    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore

    conn = _Connection(())
    calls = []
    original_execute = conn.cursor_instance.execute

    def execute(query, params):
        calls.append((query, params))
        original_execute(query, params)

    conn.cursor_instance.execute = execute
    repository = PostgresHistoricalRangeRepository(
        conn_factory=lambda: conn, artifact_store=HistoricalRangeArtifactStore(root=tmp_path),
    )
    assert repository.find_outcomes_by_inputs(tuple((f"logical-{i}", f"{i:064x}") for i in range(500))) == {}
    assert len(calls) == 1
    assert "UNNEST" in calls[0][0].upper()


def test_subject_identity_prefetch_checks_all_exact_refs_with_one_query(tmp_path):
    from types import SimpleNamespace

    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
    from backend.tests.advisory_historical_range.test_r4_outcome_service import _work_item

    item = _work_item()
    facts = tuple(
        SimpleNamespace(subject_type=item.subject_type, subject_id=f"candidate-{i}",
                        validated_artifact=SimpleNamespace(subject_ref=item.subject_ref))
        for i in range(500)
    )
    rows = tuple({"ordinality": i + 1, "range_run_id": "run-1", "day_run_id": "day-1",
                  "request_payload_sha256": "9" * 64} for i in range(len(facts)))
    conn = _Connection(rows)
    calls = []
    original = conn.cursor_instance.execute

    def execute(query, params):
        calls.append(query)
        original(query, params)

    conn.cursor_instance.execute = execute
    repo = PostgresHistoricalRangeRepository(
        conn_factory=lambda: conn, artifact_store=HistoricalRangeArtifactStore(root=tmp_path),
    )
    snapshot = repo._preload_outcome_subject_identities(facts)
    for fact in facts:
        assert repo._get_outcome_subject_identity(
            subject_type=fact.subject_type.value, subject_id=fact.subject_id, subject_ref=item.subject_ref,
        ) == ("run-1", "9" * 64, "day-1")
    assert len(calls) == 1
    assert "UNNEST" in calls[0].upper()
    # A concurrent prefetch can rotate the bounded repository cache. The
    # prepared append must keep the exact identities for its own slice.
    repo._outcome_subject_identities.clear()
    assert len(snapshot) == len(facts)
    assert all(snapshot[(fact.subject_type.value, fact.subject_id, item.subject_ref)]
               == ("run-1", "9" * 64, "day-1") for fact in facts)


def test_streamed_summary_preserves_exact_metrics_and_hashes(tmp_path):
    from backend.services.advisory_historical_range.models import (
        HistoricalRangeArtifactKind,
        HistoricalRangeEvaluationWindowType,
        HistoricalRangeOutcomeProjection,
        HistoricalRangeOutcomeSubjectType,
        HistoricalRangeSummaryPolicyV1,
    )
    from backend.services.advisory_historical_range.outcome_perf import (
        OutcomePerformanceReadCache,
        StreamingSummaryOutcomeSetLoader,
    )
    from backend.services.advisory_historical_range.outcome_projection import HistoricalRangeOutcomeProjectionBuilder
    from backend.services.advisory_historical_range.summary_service import (
        HistoricalRangeSummaryService,
        PostgresHistoricalRangeSummaryOutcomeSetLoader,
    )
    from backend.tests.advisory_historical_range.test_r4_outcome_service import _Evaluator, _work_item
    from backend.tests.advisory_historical_range.test_r4_summary_service import _ContextProvider, _OutcomeRepository

    item = _work_item()
    result = _Evaluator().evaluate(item)
    builder = HistoricalRangeOutcomeProjectionBuilder()
    artifact = builder.build_artifact(work_item=item, result=result, outcome_version=1)
    store = OutcomePerformanceReadCache(root=tmp_path)
    stored = store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
        producer_contract_version="r4_v1",
        payload_schema_version=artifact.schema_version,
        resolved_request_hash="9" * 64,
        payload=artifact.model_dump(mode="json"),
        range_run_id="run-1",
        upstream_refs=artifact.direct_upstream_refs,
    )
    fact = builder.build_fact(
        work_item=item, result=result, artifact=artifact,
        outcome_artifact_ref=stored.ref, outcome_version=1,
    )

    class StreamingRepository(_OutcomeRepository):
        def iter_outcomes_for_summary(self, **kwargs):
            yield from self.list_outcomes_for_summary(**kwargs)

    repository = StreamingRepository(fact)
    policy = HistoricalRangeSummaryPolicyV1(
        subject_types=(HistoricalRangeOutcomeSubjectType.CANDIDATE,),
        projection_groups=(HistoricalRangeOutcomeProjection.EXECUTABLE,),
        evaluation_window_types=(HistoricalRangeEvaluationWindowType.FIXED_HORIZON,),
        horizons=(1,),
        outcome_policy_bundle_hash=item.policy_bundle_hash,
        recall_k_values=(2,),
    )
    args = dict(repository=repository, artifact_store=store, context_provider=_ContextProvider())
    request = dict(range_run_id="run-1", label_as_of_trade_date=date(2026, 7, 10), policy=policy)
    old_set = PostgresHistoricalRangeSummaryOutcomeSetLoader(**args).load(**request)
    new_set = StreamingSummaryOutcomeSetLoader(**args).load(**request)
    assert new_set == old_set
    calculator = HistoricalRangeSummaryService()
    summaries = [
        calculator.calculate(
            range_run_id="run-1", rows=outcomes.rows, policy=policy,
            producer_code_hash="d" * 64, recall_denominator_set=outcomes.recall_denominator_set,
        )
        for outcomes in (old_set, new_set)
    ]
    assert summaries[0] == summaries[1]
    assert fact.validated_artifact == artifact


def test_cached_typed_proof_and_evicted_header_reject_changed_bytes(tmp_path):
    from backend.services.advisory_historical_range.models import HistoricalRangeArtifactKind
    from backend.services.advisory_historical_range.outcome_perf import OutcomePerformanceReadCache

    store = OutcomePerformanceReadCache(root=tmp_path)
    stored = store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.REQUEST,
        producer_contract_version="test_v1", payload_schema_version="test_v1",
        resolved_request_hash="9" * 64, payload={"frozen": "value"},
    )
    envelope = store.load_readonly(stored.ref)
    store._cache.clear()
    store._cached_bytes = 0
    header = store.load_upstream_header(stored.ref)
    assert header.upstream_refs == envelope.upstream_refs
    assert header.resolved_request_hash == envelope.resolved_request_hash
    assert not store.verified_typed_root(stored.ref)
    store.remember_typed_root(stored.ref)
    assert store.verified_typed_root(stored.ref)
    stored.path.write_bytes(stored.path.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="changed after verification"):
        store.load_upstream_header(stored.ref)
    with pytest.raises(ValueError, match="changed after verification"):
        store.verified_typed_root(stored.ref)


def test_summary_regime_cache_retains_full_year_candidate_and_receipt_stamps(tmp_path):
    from backend.services.advisory_historical_range.models import HistoricalRangeArtifactKind
    from backend.services.advisory_historical_range.outcome_perf import (
        BatchedDatabaseSummaryContextProvider,
        OutcomePerformanceReadCache,
    )

    store = OutcomePerformanceReadCache(root=tmp_path)
    stored = store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.REQUEST,
        producer_contract_version="test_v1", payload_schema_version="test_v1",
        resolved_request_hash="9" * 64, payload={"frozen": "value"},
    )
    context = BatchedDatabaseSummaryContextProvider(
        conn_factory=None, artifact_store=store, source_provider=None, range_run_ids=("run-1",),
    )
    evidence = [(stored.ref, context._regime_stamp(stored.ref))]
    for i in range(2 * 223):
        assert context._remember_regime(str(i), "R1", evidence) == "R1"
    assert len(context._regime_cache) == 446
    assert context._regime_cache["0"] == ("R1", tuple(evidence))
    stored.path.write_bytes(stored.path.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="changed during verification"):
        context._remember_regime("new", "R1", evidence)


def test_canonical_fast_path_preserves_numeric_and_mixed_json_contract():
    import json
    from decimal import Decimal

    from backend.services.advisory_historical_range.canonical import canonical_json_bytes, canonicalize

    for payload in (
        {"中文": [None, True, 1, 2**80, {"price": "1.123456", "x": ("a", "b")}]},
        {"price": Decimal("1.123456789"), "float": 1.23456789012345,
         "date": date(2026, 12, 18), "int_key": {1: True}, "set": {"b", "a"}},
    ):
        expected = json.dumps(
            canonicalize(payload), ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        assert canonical_json_bytes(payload) == expected
