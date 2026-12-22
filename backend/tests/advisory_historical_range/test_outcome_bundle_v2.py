"""Bundle integrity, compact receipt and summary compatibility contracts."""
from datetime import date

import pytest

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactEnvelopeV1,
    HistoricalRangeArtifactKind,
    HistoricalRangeContractError,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRefreshReceiptV2,
    HistoricalRangeOutcomeSubjectType,
    HistoricalRangeSummaryArtifactV3,
    HistoricalRangeSummaryArtifactV4,
    HistoricalRangeSummaryPolicyV1,
    parse_summary_artifact,
)
from backend.services.advisory_historical_range.outcome_perf import OutcomePerformanceReadCache
from backend.services.advisory_historical_range.outcome_projection import HistoricalRangeOutcomeProjectionBuilder
from backend.services.advisory_historical_range.outcome_ref_set import (
    iter_outcome_refs, iter_summary_outcome_refs, make_refresh_receipt, parse_refresh_receipt,
)
from backend.services.advisory_historical_range.summary_service import (
    HistoricalRangeSummaryCoordinatorService, HistoricalRangeSummaryError,
    HistoricalRangeSummaryService, PostgresHistoricalRangeSummaryOutcomeSetLoader,
)
from backend.tests.advisory_historical_range.test_r4_outcome_service import _Evaluator, _work_item
from backend.tests.advisory_historical_range.test_r4_summary_service import (
    _ContextProvider, _OutcomeRepository, _OutcomeSetLoader, _SummaryRepository,
)


def _envelope(logical_id):
    return HistoricalRangeArtifactEnvelopeV1(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
        producer_contract_version="test",
        payload_schema_version="test",
        resolved_request_hash="9" * 64,
        range_run_id="run-1",
        payload={"outcome_logical_id": logical_id, "result": "123.456"},
    )


def test_bundle_exact_dual_read_and_tamper(tmp_path):
    store = OutcomePerformanceReadCache(root=tmp_path)
    envelopes = [_envelope("b"), _envelope("a")]
    legacy = store.publish(envelopes[0])
    stored = store.publish_outcome_bundle(envelopes)
    assert len({item.ref.relative_path for item in stored}) == 1
    assert store.load(legacy.ref) == envelopes[0]
    assert [store.load(item.ref) for item in stored] == envelopes
    assert [store.verify_published_outcome(item) for item in stored] == envelopes
    assert store.publish_outcome_bundle(envelopes)[0].ref == stored[0].ref
    reader = store._bundle_reader(stored[0].ref.file_sha256)
    reader.bundle_path.write_bytes(reader.bundle_path.read_bytes() + b"tamper")
    with pytest.raises(HistoricalRangeContractError, match="bundle verification failed"):
        store.load(stored[0].ref)
    assert store.load(legacy.ref) == envelopes[0]


def test_compact_receipt_full_bundle_and_mixed_legacy_subset(tmp_path):
    store = OutcomePerformanceReadCache(root=tmp_path)
    bundle = store.publish_outcome_bundle([_envelope("a"), _envelope("b")])
    old = store.publish(_envelope("legacy"))
    for refs in ((bundle[0].ref, bundle[1].ref), (bundle[0].ref, old.ref)):
        receipt = make_refresh_receipt(
            store, compact=True, operation_id="op", request_hash="b" * 64,
            status="COMPLETED", outcome_refs=refs, processed_count=len(refs),
        )
        assert isinstance(receipt, HistoricalRangeOutcomeRefreshReceiptV2)
        raw = receipt.model_dump_json()
        assert len(raw) < 4096
        assert set(iter_outcome_refs(store, parse_refresh_receipt(receipt.model_dump(mode="json")))) == set(refs)
        bad = receipt.model_copy(update={"outcome_set_merkle_sha256": "0" * 64})
        with pytest.raises(ValueError, match="digest"):
            tuple(iter_outcome_refs(store, bad))


@pytest.mark.parametrize("compact_first", [False, True])
def test_compact_summary_metric_and_covered_hash_parity(tmp_path, monkeypatch, compact_first):
    store = OutcomePerformanceReadCache(root=tmp_path)
    item = _work_item()
    result = _Evaluator().evaluate(item)
    builder = HistoricalRangeOutcomeProjectionBuilder()
    artifact = builder.build_artifact(work_item=item, result=result, outcome_version=1)
    envelope = HistoricalRangeArtifactEnvelopeV1(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
        producer_contract_version="r4_v1", payload_schema_version=artifact.schema_version,
        resolved_request_hash="9" * 64, range_run_id="run-1",
        upstream_refs=artifact.direct_upstream_refs, payload=artifact.model_dump(mode="json"),
    )
    stored = store.publish_outcome_bundle([envelope])[0]
    fact = builder.build_fact(work_item=item, result=result, artifact=artifact,
                             outcome_artifact_ref=stored.ref, outcome_version=1)
    compact = store.compact_outcome_payload(stored.ref, fact.outcome_json)
    assert "calculation_results" not in compact
    assert store.restore_outcome_payload(stored.ref, compact) == fact.outcome_json
    assert store.restore_outcome_payload(
        stored.ref, {**compact, "outcome_bundle_ref": stored.ref.model_dump(mode="json")}
    ) == fact.outcome_json
    with pytest.raises(ValueError, match="identity"):
        store.restore_outcome_payload(stored.ref, {**compact, "subject_ref": None})
    policy = HistoricalRangeSummaryPolicyV1(
        subject_types=(HistoricalRangeOutcomeSubjectType.CANDIDATE,),
        projection_groups=(HistoricalRangeOutcomeProjection.EXECUTABLE,),
        evaluation_window_types=(HistoricalRangeEvaluationWindowType.FIXED_HORIZON,),
        horizons=(1,), outcome_policy_bundle_hash=item.policy_bundle_hash, recall_k_values=(2,),
    )
    rows = PostgresHistoricalRangeSummaryOutcomeSetLoader(
        repository=_OutcomeRepository(fact), artifact_store=store, context_provider=_ContextProvider(),
    ).load(range_run_id="run-1", label_as_of_trade_date=date(2026,7,10), policy=policy)
    calculator = HistoricalRangeSummaryService()
    kwargs = dict(range_run_id="run-1", rows=rows.rows, policy=policy, producer_code_hash="d"*64,
                  recall_denominator_set=rows.recall_denominator_set)
    legacy = calculator.calculate(**kwargs)
    compact = calculator.calculate(**kwargs, compact_store=store)
    assert isinstance(compact, HistoricalRangeSummaryArtifactV3)
    assert compact.metrics == legacy.metrics
    assert compact.expanded_unavailable_metrics() == legacy.unavailable_metrics
    assert compact.maturity_coverage == legacy.maturity_coverage
    assert compact.covered_outcome_set_hash == legacy.covered_outcome_set_hash
    assert compact.summary_input_hash == legacy.summary_input_hash
    assert tuple(iter_summary_outcome_refs(store, parse_summary_artifact(compact.model_dump(mode="json")))) == legacy.covered_outcome_refs

    assert isinstance(compact, HistoricalRangeSummaryArtifactV4)
    assert compact.missing_recall_metric_count > 0
    summary_repository = _SummaryRepository()
    loader = _OutcomeSetLoader(rows.rows)

    def coordinator(compact_outcomes):
        return HistoricalRangeSummaryCoordinatorService(
            repository=summary_repository, artifact_store=store,
            outcome_set_loader=loader, policy=policy,
            label_as_of_trade_date=date(2026, 7, 10), producer_code_hash="d" * 64,
            compact_outcomes=compact_outcomes,
        )

    original = coordinator(compact_first).refresh(range_run_id="run-1")
    retry = coordinator(not compact_first)
    assert retry.refresh(range_run_id="run-1") == original
    assert len(summary_repository.summaries) == 1

    calculate = retry._calculator.calculate

    def changed_calculation(*args, **kwargs):
        payload = calculate(*args, **kwargs).model_dump(mode="json")
        payload["metrics"][0]["value"] = "999.000000000000"
        payload["metrics_hash"] = canonical_json_sha256(payload["metrics"])
        return parse_summary_artifact(payload)

    def changed_unavailable(*args, **kwargs):
        calculated = calculate(*args, **kwargs)
        payload = calculated.model_dump(mode="json")
        if isinstance(calculated, HistoricalRangeSummaryArtifactV4):
            for dimension in payload["missing_recall_dimensions"]:
                dimension[4] += 1000
            descriptor = {key: payload[key] for key in (
                "missing_recall_condition_sets", "missing_recall_dimensions",
                "missing_recall_metric_count",
            )}
            payload["missing_recall_descriptor_hash"] = canonical_json_sha256(descriptor)
        else:
            payload["unavailable_metrics"][0]["metric_key"] += ":changed"
        return parse_summary_artifact(payload)

    for changed in (changed_calculation, changed_unavailable):
        with monkeypatch.context() as patch:
            patch.setattr(retry._calculator, "calculate", changed)
            with pytest.raises(HistoricalRangeSummaryError, match="exact retry payload differs"):
                retry.refresh(range_run_id="run-1")
        assert len(summary_repository.summaries) == 1


def test_bundle_single_fsync_and_single_immutable_file(tmp_path, monkeypatch):
    import os
    from backend.services.historical_storage_core import bundle_cas
    real_fsync = os.fsync
    calls = []

    def count_fsync(fd):
        calls.append(fd)
        return real_fsync(fd)

    monkeypatch.setattr(bundle_cas.os, "fsync", count_fsync)
    store = OutcomePerformanceReadCache(root=tmp_path)
    refs = store.publish_outcome_bundle([_envelope("a"), _envelope("b")])
    assert len(calls) == 1
    assert len([path for path in tmp_path.rglob("*") if path.is_file()]) == 1
    assert store.load(refs[0].ref).payload["outcome_logical_id"] == "a"


def test_public_outcome_api_restores_bundle_payload(tmp_path):
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.service import HistoricalRangeApplicationService

    store = OutcomePerformanceReadCache(root=tmp_path)
    envelope = _envelope("a")
    stored = store.publish_outcome_bundle([envelope])[0]
    raw = stored.ref.model_dump(mode="json")
    payload = store.compact_outcome_payload(stored.ref, envelope.payload)
    old = store.publish(_envelope("legacy"))
    query = SimpleNamespace(list_outcomes=lambda **kwargs: {
        "items": [
            {"outcome_artifact_ref": raw, "outcome_json": payload},
            {"outcome_artifact_ref": old.ref.model_dump(mode="json"), "outcome_json": old.envelope.payload},
        ],
        "page": {},
    })
    runtime = SimpleNamespace(query=query, artifact_store=store)
    service = HistoricalRangeApplicationService(runtime_factory=lambda: runtime)
    rows = service.list_outcomes("run-1")["items"]
    assert rows[0]["outcome_json"] == envelope.payload
    assert rows[1]["outcome_json"] == old.envelope.payload


def test_v2_attempt_recovery_and_exact_retry_preserves_committed_refs(tmp_path):
    from backend.services.advisory_historical_range.outcome_service import HistoricalRangeOutcomeApplicationService
    from backend.tests.advisory_historical_range.test_r4_outcome_service import (
        _Repository, _Planner, _SecondItemRecoveringEvaluator, _request_contract,
    )

    store = OutcomePerformanceReadCache(root=tmp_path)

    class BundleRepository(_Repository):
        def append_published_outcomes(self, facts, stored):
            for fact, artifact in zip(facts, stored, strict=True):
                assert fact.outcome_artifact_ref == artifact.ref
                store.verify_published_outcome(artifact)
            return self.append_outcomes(facts)

    repository = BundleRepository()
    planner = _Planner((_work_item(), _work_item(subject_id="candidate-2", subject_ref_char="d")))
    service = HistoricalRangeOutcomeApplicationService(
        repository=repository, artifact_store=store, planner=planner,
        evaluator=_SecondItemRecoveringEvaluator(), bundle_writes=True,
    )
    request = _request_contract()
    first, _ = service.refresh_until_stable_boundary(
        request=request, resolved_request_hash="f"*64, worker_id="worker-1",
    )
    first_refs = tuple(iter_outcome_refs(store, first))
    assert first.status == "WAITING_INPUT" and len(first_refs) == 1
    second, second_ref = service.refresh_until_stable_boundary(
        request=request, resolved_request_hash="f"*64, worker_id="worker-2",
    )
    assert second.status == "COMPLETED" and second.processed_count == 2
    assert set(first_refs) <= set(iter_outcome_refs(store, second))
    assert repository.append_count == 2
    retry, retry_ref = service.refresh_until_stable_boundary(
        request=request, resolved_request_hash="f"*64, worker_id="worker-3",
    )
    assert retry == second and retry_ref == second_ref
    assert repository.append_count == 2


def test_compact_work_artifact_envelope_fact_exact_native_identity(tmp_path):
    from backend.services.advisory_historical_range.canonical import canonical_json_bytes, canonicalize
    from backend.services.advisory_historical_range.models import HistoricalRangeOutcomeFactV1
    from backend.services.advisory_historical_range.outcome_fast_contract import CompactOutcomeArtifact, CompactOutcomeEnvelope
    from backend.services.advisory_historical_range.outcome_planner import CompactOutcomeWorkItem
    from backend.services.advisory_historical_range.outcome_projection import HistoricalRangeOutcomeProjectionBuilder
    from backend.tests.advisory_historical_range.test_r4_outcome_service import _Evaluator

    item = _work_item()
    work = CompactOutcomeWorkItem(**{name: getattr(item, name) for name in type(item).model_fields})
    assert work.model_dump(mode="json") == item.model_dump(mode="json")
    builder = HistoricalRangeOutcomeProjectionBuilder()
    artifact = builder.build_artifact(work_item=item, result=_Evaluator().evaluate(item), outcome_version=1)
    compact = CompactOutcomeArtifact.create(**{
        name: getattr(artifact, name) for name in type(artifact).model_fields if name != "schema_version"
    })
    assert compact.payload == canonicalize(artifact.model_dump(mode="python"))
    envelope = CompactOutcomeEnvelope.create(compact, producer_contract_version=item.outcome_contract_version,
        resolved_request_hash="9"*64, range_run_id=item.range_run_id)
    native_envelope = HistoricalRangeArtifactEnvelopeV1(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME, producer_contract_version=item.outcome_contract_version,
        payload_schema_version=artifact.schema_version, resolved_request_hash="9"*64, range_run_id=item.range_run_id,
        payload=compact.payload, upstream_refs=artifact.direct_upstream_refs,
    )
    assert envelope.record_bytes == canonical_json_bytes(native_envelope.model_dump(mode="json")) + b"\n"
    store = OutcomePerformanceReadCache(root=tmp_path)
    stored = store.publish_outcome_bundle([envelope])[0]
    assert store.verify_published_outcomes([stored]) == (envelope,)
    fact = builder.build_fact_from_payload(work_item=work, outcome_json=envelope.payload, outcome_artifact_ref=stored.ref,
        outcome_version=1, compact_artifact=compact)
    native_fact = HistoricalRangeOutcomeFactV1.model_validate(fact.model_dump(mode="json"))
    assert native_fact.model_dump(mode="json") == fact.model_dump(mode="json")
    assert store.load(stored.ref).payload == envelope.payload
    from dataclasses import replace
    from backend.services.advisory_historical_range.outcome_fast_contract import (
        PublishedOutcomeEnvelope, SealedOutcomeArtifact, reduce_candidate_calculations,
    )

    storage_payload = store.compact_outcome_payload(stored.ref, fact.outcome_json)
    sealed_artifact = SealedOutcomeArtifact(storage_payload, compact.subject_ref, compact.direct_upstream_refs,
        reduce_candidate_calculations(compact.calculation_results), envelope.payload_view())
    sealed_fact = builder.build_fact_from_payload(
        work_item=work, outcome_json=storage_payload, outcome_artifact_ref=stored.ref,
        outcome_version=1, compact_artifact=sealed_artifact,
    )
    assert sealed_fact.outcome_content_hash == fact.outcome_content_hash
    transported, proof = PublishedOutcomeEnvelope.from_sealed(
        sealed_fact, envelope, compact_payload=storage_payload,
    )
    assert transported.outcome_content_hash == fact.outcome_content_hash
    assert store.verify_published_outcomes([replace(stored, envelope=proof)]) == (proof,)
    proof.verify_fact(transported)
    with pytest.raises(ValueError, match="compact proof"):
        proof.verify_fact(replace(transported, outcome_content_hash="0" * 64))
    with pytest.raises(ValueError, match="immutable index"):
        store.verify_published_outcomes([replace(stored, envelope=replace(proof, record_sha256="0"*64))])
    store.remember_typed_root(stored.ref, envelope)
    store.remember_compact_outcome(fact)
    store.remember_committed_outcomes((fact,), (stored,))
    descriptors, digest = store.describe_committed_outcome_refs((stored.ref,))
    assert store.verify_committed_reference_set(
        descriptors, digest, count=1, resolved_request_hash=envelope.resolved_request_hash,
        range_run_id=item.range_run_id, covered_hash=store.committed_coverage_hash(descriptors),
    )
    with pytest.raises(ValueError, match="reference set differs"):
        store.verify_committed_reference_set(descriptors, "0"*64, count=1)
    row = fact.model_dump(mode="json")
    row["outcome_json"] = store.compact_outcome_payload(stored.ref, fact.outcome_json)
    assert store.compact_outcome_from_row(row, range_run_id=item.range_run_id, bundle_stamps={}) is not None
    row["subject_id"] = "tampered"
    with pytest.raises(ValueError, match="stored outcome columns"):
        store.compact_outcome_from_row(row, range_run_id=item.range_run_id, bundle_stamps={})


def test_compact_aggregate_payload_matches_native_contract(tmp_path):
    from decimal import Decimal
    from backend.services.advisory_phase1.label_policy import Projection
    from backend.services.advisory_historical_range.canonical import canonicalize
    from backend.services.advisory_historical_range.models import HistoricalRangeOutcomeStatus
    from backend.services.advisory_historical_range.outcome_projection import (
        CompactAggregateCalculation, HistoricalRangeAggregateCalculationResultV1,
    )

    store = OutcomePerformanceReadCache(root=tmp_path)
    refs = tuple(sorted((item.ref for item in store.publish_outcome_bundle([_envelope("a"), _envelope("b")])),
                        key=lambda ref: ref.semantic_content_hash))
    fields = dict(
        projection=Projection.RETURN_GROSS, horizon_trading_days=1,
        decision_trade_date=date(2026, 7, 3), maturity_status=HistoricalRangeOutcomeStatus.COMPLETE,
        projection_value_decimal=Decimal("0.012345678901"), next_refresh_trade_date=None,
        maturity_coverage={"eligible_total": 2, "complete": 2}, reason_codes=("B", "A", "A"),
    )
    native = HistoricalRangeAggregateCalculationResultV1(child_outcome_refs=refs, **fields)
    compact = CompactAggregateCalculation.create(
        child_outcome_refs=refs, child_ref_payloads=[ref.model_dump(mode="json") for ref in refs], **fields,
    )
    assert compact.payload == canonicalize(native.model_dump(mode="python"))
    assert HistoricalRangeAggregateCalculationResultV1.model_validate(compact.payload) == native


def test_worker_transport_rejects_corrupt_bytes():
    import pickle
    from hashlib import sha256
    import pyarrow as pa
    from backend.services.advisory_historical_range.outcome_parallel import decode_candidate_batch

    raw = pickle.dumps(("fixture",), protocol=5)
    compressed = pa.Codec("zstd", compression_level=1).compress(raw).to_pybytes()
    assert decode_candidate_batch((len(raw), compressed, sha256(raw).hexdigest())) == ("fixture",)
    with pytest.raises(ValueError, match="transport digest differs"):
        decode_candidate_batch((len(raw), compressed, "0"*64))


def test_committed_bundle_root_proof_avoids_reopening_verified_bundle(tmp_path, monkeypatch):
    store = OutcomePerformanceReadCache(root=tmp_path)
    stored = store.publish_outcome_bundle([_envelope("proof")])[0]
    store.remember_typed_root(stored.ref, stored.envelope)

    def unexpected_read(*args, **kwargs):
        pytest.fail("already verified immutable bundle was reopened")

    monkeypatch.setattr(store, "_bundle_reader", unexpected_read)
    assert store.verified_typed_root(stored.ref, resolved_request_hash=stored.envelope.resolved_request_hash,
        range_run_id=stored.envelope.range_run_id, bundle_stamps={})
    with stored.path.open("ab") as file:
        file.write(b"tampered")
    with pytest.raises(ValueError, match="changed after verification"):
        store.verified_typed_root(stored.ref, bundle_stamps={})


def test_compact_source_market_index_and_receipt_exact_native_hash():
    from datetime import datetime, timezone
    from decimal import Decimal
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256, canonicalize
    from backend.services.advisory_historical_range.outcome_source import (
        HistoricalRangeSymbolPathRequestV1, HistoricalRangeSymbolPathReceiptV1, _source_partition_hashes,
    )
    from backend.services.advisory_historical_range.outcome_source_fast import (
        CompactDailyBar, CompactMarketHashIndex, CompactPathReceipt, CompactPricePath,
        CompactSymbolPathRequest, CompactSourceBinding,
    )
    from backend.services.advisory_phase1.outcome_engine import DailyPriceBar, PricePath, SourceMemberBinding
    from backend.services.historical_storage_core.batch_market_index import MarketPath

    columns = ("trade_date", "open_li", "high_li", "low_li", "close_li", "adj_factor",
               "adjustment_present", "suspended", "up_limit", "down_limit", "limit_present")
    rows = [(date(2026, 1, day), Decimal("12300.20"), Decimal("13000"), Decimal("12000"), Decimal("12100"),
             Decimal("1.023456"), True, False, Decimal("13.2"), Decimal("10.7"), True) for day in (5, 6, 7)]
    index = CompactMarketHashIndex.create(MarketPath.from_rows(rows), columns)
    for start in range(len(rows)):
        for end in range(start, len(rows)):
            assert index.hashes(rows[start][0], rows[end][0]) == _source_partition_hashes(
                tuple(dict(zip(columns, row)) for row in rows[start:end+1]))
    raw_binding = CompactSourceBinding("PRICE_PATH", "a"*64, "b"*64)
    binding = SourceMemberBinding(**raw_binding.model_dump())
    available = datetime(2026, 12, 18, 23, 59, 59, tzinfo=timezone.utc)
    fields = dict(trade_date=rows[0][0], open_li=rows[0][1], high_li=rows[0][2], low_li=rows[0][3], close_li=rows[0][4],
        adj_factor=rows[0][5], entry_executable=True, sell_executable=True, source_available_at=available)
    native_bar = DailyPriceBar(**fields, price_source=binding, adjustment_source=binding, tradability_source=binding)
    compact_bar = CompactDailyBar.create(**fields, price_source=raw_binding, adjustment_source=raw_binding, tradability_source=raw_binding)
    assert compact_bar.payload == canonicalize(native_bar.model_dump(mode="python"))
    common = dict(symbol="000001.SZ", start_trade_date=rows[0][0], end_trade_date=rows[0][0],
                  label_as_of_trade_date=available.date(), source_available_at=available, expected_source_revision_set_hash="c"*64)
    old_request = HistoricalRangeSymbolPathRequestV1(**common, price_source=binding, adjustment_source=binding, tradability_source=binding)
    new_request = CompactSymbolPathRequest(**common, price_source=raw_binding, adjustment_source=raw_binding, tradability_source=raw_binding)
    assert old_request.model_dump(mode="json") == new_request.model_dump(mode="json")
    request_hash = canonical_json_sha256(old_request.model_dump(mode="json"))
    native_receipt = HistoricalRangeSymbolPathReceiptV1(request_hash=request_hash, source_revision_set_hash="c"*64,
        price_path=PricePath(symbol=common["symbol"], bars=(native_bar,)), row_count=1)
    compact_receipt = CompactPathReceipt(request_hash, "c"*64, CompactPricePath.create(common["symbol"], (compact_bar,)), (), 1)
    assert compact_receipt.content_hash == native_receipt.content_hash
