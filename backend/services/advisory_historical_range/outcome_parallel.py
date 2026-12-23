"""Bounded CPU evaluation of independent initial candidate work items."""

from __future__ import annotations

import pickle
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from datetime import UTC, datetime, time

from backend.services.historical_storage_core.bundle_cas import BundleRecord
from backend.services.historical_storage_core.batch_market_index import MarketPath
from .artifact_store import HistoricalRangeArtifactStore, StoredHistoricalRangeArtifact
from .models import HistoricalRangeArtifactKind, HistoricalRangeArtifactRefV1, HistoricalRangeOutcomeProjection
from .outcome_fast_contract import (
    CompactOutcomeEnvelope, PublishedOutcomeEnvelope, SealedOutcomeArtifact, SealedOutcomeEnvelope,
)
from .outcome_source import HistoricalRangeOutcomeSourceProvider
from .outcome_benchmark import bind_benchmark_source
from .outcome_source_fast import CompactMarketHashIndex, CompactSymbolPathRequest
from .canonical import canonical_sequence_sha256
from backend.services.advisory_phase1.outcome_engine import TerminalDisposition, TerminalResolution
from .outcome_projection import (
    ExecutablePathOutcomeEngine,
    HistoricalRangeBatchValuationCore,
    HistoricalRangeOutcomeProjectionBuilder,
    RecommendationPathOutcomeEngine,
)


class FrozenCandidateSource(HistoricalRangeOutcomeSourceProvider):
    """An exact immutable subset of the controller's registered source window."""

    def __init__(self, symbol, start, end, label, snapshot):
        super().__init__()
        self.symbol, self.start, self.end, self.label = symbol, start, end, label
        self.rows, self.dates, self._source_revision_context, self._database_source_context = snapshot
        columns = ("trade_date", "open_li", "high_li", "low_li", "close_li", "adj_factor",
                   "adjustment_present", "suspended", "up_limit", "down_limit", "limit_present")
        self.index = CompactMarketHashIndex.create(MarketPath.from_rows(
            tuple(bool(row.get(name)) if name == "adjustment_present" else row.get(name) for name in columns)
            for row in self.rows
        ), columns)

    def _load_symbol_rows_as_of(self, *, symbol, start_trade_date, end_trade_date, label_as_of_trade_date):
        if (symbol != self.symbol or start_trade_date < self.start or end_trade_date > self.end
                or label_as_of_trade_date != self.label):
            raise ValueError("candidate worker source exceeds its verified frozen window")
        return tuple(row for row in self.rows if start_trade_date <= row["trade_date"] <= end_trade_date)

    def _trading_dates(self, start, end):
        return tuple(day for day in self.dates if start <= day <= end)

    def _partition_hashes(self, rows, key):
        return self.index.hashes(key[1], key[2])


@dataclass(frozen=True, slots=True)
class CandidateBundleSeal:
    manifest_sha256: str
    record_count: int
    ordered_stream_sha256: str
    file_stamp: tuple[int, ...]


def publish_candidate_batch(prepared_items, resolved_request_hash: str, artifact_root: str) -> tuple[int, bytes, str]:
    """Workers publish exact immutable records; only the controller appends facts."""
    builder = HistoricalRangeOutcomeProjectionBuilder()
    store = HistoricalRangeArtifactStore(root=Path(artifact_root))
    pending = []
    evaluation_seconds = 0.0
    from .outcome_evaluator import CompactSubjectInput, FrozenHistoricalRangeOutcomeInputFactory
    from .outcome_perf import CompactCalculation
    terminal = TerminalResolution(disposition=TerminalDisposition.NONE)

    def records():
        nonlocal evaluation_seconds
        sources, paths = {}, {}
        for spec, data in sorted(prepared_items, key=lambda value: value[0].outcome_logical_id):
            start = perf_counter()
            owner, policy, snapshot, end = data
            if spec.subject_type.value == "LIST_MEMBER" and owner.horizon_trading_days != spec.horizon_trade_days:
                owner = owner.model_copy(update={"horizon_trading_days": spec.horizon_trade_days})
            key = (spec.range_run_id, spec.subject_id)
            source = sources.get(key)
            if source is None:
                source = FrozenCandidateSource(spec.seed.symbol, spec.timeline[0], end, spec.label_as_of_trade_date, snapshot)
                sources[key] = source
            path_key = (*key, spec.horizon_trade_days)
            frozen = paths.get(path_key)
            if frozen is None:
                label = datetime.combine(spec.label_as_of_trade_date, time(23, 59, 59), tzinfo=UTC)
                bundle = source.resolve_compact_source_revision_bundle(
                    symbol=spec.seed.symbol, start_trade_date=spec.timeline[0],
                    end_trade_date=min(spec.timeline[3], spec.label_as_of_trade_date), label_as_of_ts=label,
                )
                market_revision_hash = bundle.source_revision_set.source_revision_set_hash
                bundle, benchmark = bind_benchmark_source(bundle, spec.benchmark_result)
                request = CompactSymbolPathRequest(
                    symbol=spec.seed.symbol, start_trade_date=spec.timeline[0],
                    end_trade_date=min(spec.timeline[3], spec.label_as_of_trade_date),
                    label_as_of_trade_date=spec.label_as_of_trade_date,
                    source_available_at=max(member.available_at_min for member in bundle.source_revision_set.members),
                    price_source=bundle.price_source, adjustment_source=bundle.adjustment_source,
                    tradability_source=bundle.tradability_source,
                    expected_source_revision_set_hash=market_revision_hash,
                )
                path = source.load_symbol_path(request)
                frozen = (bundle, path, label, benchmark, market_revision_hash)
                paths[path_key] = frozen
            bundle, path, label, benchmark, market_revision_hash = frozen
            item = spec.bind_source(bundle.source_revision_set.source_revision_set_hash)
            subject = CompactSubjectInput(
                owner, label, item.source_artifact_ref_set_hash, bundle.source_revision_set,
                bundle.price_source, bundle.adjustment_source, bundle.tradability_source, terminal,
                benchmark=benchmark, price_source_revision_hash=market_revision_hash,
            )
            requests = FrozenHistoricalRangeOutcomeInputFactory.build_calculation_requests(item, path, subject, policy)
            core = HistoricalRangeBatchValuationCore(compact_results=True)
            if item.projection is HistoricalRangeOutcomeProjection.RECOMMENDATION:
                engine = RecommendationPathOutcomeEngine(valuation_core=core)
            else:
                engine = ExecutablePathOutcomeEngine(valuation_core=core)
            result = engine.calculate(
                requests=requests,
                timeline=spec.timeline,
                evaluation_window_type=item.evaluation_window_type,
                horizon_trade_days=item.horizon_trade_days,
            )
            artifact = builder.build_artifact(work_item=item, result=result, outcome_version=1)
            envelope = CompactOutcomeEnvelope.create(
                artifact, producer_contract_version=item.outcome_contract_version,
                resolved_request_hash=resolved_request_hash, range_run_id=item.range_run_id,
            )
            # Retain identity only. Both the full Python calculation tree and
            # uncompressed record are released as each frame is published.
            pending.append((item, envelope.payload_schema_version, envelope.upstream_refs,
                            envelope.payload_sha256, envelope.semantic_content_hash,
                            envelope.payload_offset, envelope.payload_size,
                            store.compact_outcome_identity(envelope.payload, envelope.semantic_content_hash),
                            tuple(CompactCalculation.from_payload(raw) for raw in artifact.calculation_results)))
            evaluation_seconds += perf_counter() - start
            yield BundleRecord(envelope.semantic_content_hash, item.outcome_logical_id,
                               envelope.payload_sha256, envelope.record_bytes,
                               {"producer_contract_version": envelope.producer_contract_version,
                                "payload_schema_version": envelope.payload_schema_version})

    start = perf_counter()
    bundle = store._bundles.publish(records())
    publish_seconds = perf_counter() - start - evaluation_seconds
    reader = store._bundle_reader(bundle.manifest_sha256)
    if len(reader.entries) != len(pending):
        raise ValueError("candidate worker bundle does not contain its complete slice")
    start = perf_counter()
    published = []
    for metadata, (identity, raw) in zip(pending, reader.iter_records(), strict=True):
        item, schema, upstream, payload_sha, semantic_sha, offset, size, payload, calculations = metadata
        if identity != semantic_sha:
            raise ValueError("candidate worker manifest order differs from the sealed input")
        payload_bytes = memoryview(raw)[offset:offset + size]
        if sha256(payload_bytes).hexdigest() != payload_sha:
            raise ValueError("candidate worker payload differs from the published record")
        ref = HistoricalRangeArtifactRefV1(
            artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
            relative_path=bundle.manifest_path.relative_to(store.root).as_posix(),
            producer_contract_version=item.outcome_contract_version, payload_schema_version=schema,
            semantic_content_hash=semantic_sha, payload_sha256=payload_sha, file_sha256=bundle.manifest_sha256,
        )
        artifact = SealedOutcomeArtifact(payload, item.subject_ref,
                                         tuple(sorted(upstream, key=lambda value: value.semantic_content_hash)),
                                         calculations, payload_bytes)
        envelope = SealedOutcomeEnvelope(item.outcome_contract_version, schema, resolved_request_hash,
                                         item.range_run_id, upstream, payload_sha, semantic_sha, raw)
        fact = builder.build_fact_from_payload(
            work_item=item, outcome_json=payload, outcome_artifact_ref=ref, outcome_version=1,
            compact_artifact=artifact,
        )
        transported, proof = PublishedOutcomeEnvelope.from_sealed(
            fact, envelope, compact_payload=payload, bind_individual_proof=False,
        )
        entry = reader.entries[semantic_sha]
        if entry["record_sha256"] != proof.record_sha256 or entry["outcome_content_hash"] != payload_sha:
            raise ValueError("candidate worker proof does not match its immutable bundle entry")
        published.append((transported, StoredHistoricalRangeArtifact(ref, bundle.manifest_path, False, proof)))
    reader.verify_stamp()
    seal = CandidateBundleSeal(bundle.manifest_sha256, len(published), reader.ordered_record_sha256, reader.bundle_stamp)
    metrics = {"evaluation_seconds": evaluation_seconds, "bundle_seconds": publish_seconds,
               "fact_seconds": perf_counter() - start}
    # Return only the compact, index-bound facts and publication proofs. The
    # full calculation records are never sent across process boundaries.
    import pyarrow as pa
    from .repository import PostgresHistoricalRangeRepository

    start = perf_counter()
    csv = "".join(PostgresHistoricalRangeRepository._outcome_copy_line(
        PostgresHistoricalRangeRepository._outcome_insert_values(fact)) for fact, _stored in published).encode("utf-8")
    metrics["copy_prepare_seconds"] = perf_counter() - start
    raw = pickle.dumps((tuple(published), metrics, csv, seal), protocol=5)
    return len(raw), pa.Codec("zstd", compression_level=1).compress(raw).to_pybytes(), sha256(raw).hexdigest()


@dataclass(frozen=True, slots=True)
class CandidateBatchTransport:
    wire: tuple[int, bytes, str]
    items: tuple
    resolved_request_hash: str


def decode_candidate_batch(result: tuple[int, bytes, str]):
    import pyarrow as pa

    size, compressed, digest = result
    raw = pa.Codec("zstd").decompress(compressed, decompressed_size=size)
    if len(raw) != size or sha256(raw).hexdigest() != digest:
        raise ValueError("candidate batch transport digest differs")
    return pickle.loads(raw)


def verify_candidate_transport(transport: CandidateBatchTransport):
    """Validate the exact controller roster without reserializing each fact."""
    published, metrics, csv, seal = decode_candidate_batch(transport.wire)
    by_id = {fact.outcome_logical_id: (fact, stored) for fact, stored in published}
    if len(by_id) != len(published) or set(by_id) != {item.outcome_logical_id for item in transport.items}:
        raise ValueError("parallel valuation returned a different candidate roster")
    for item in transport.items:
        fact, stored = by_id[item.outcome_logical_id]
        envelope = stored.envelope
        expected_upstream = {*item.seed.source_revision_refs, item.policy_bundle_ref, item.subject_ref}
        if item.benchmark_result is not None:
            expected_upstream.add(item.benchmark_result.artifact_ref)
        if (not isinstance(envelope, PublishedOutcomeEnvelope)
                or fact.outcome_artifact_ref != stored.ref
                or envelope.range_run_id != item.range_run_id
                or envelope.resolved_request_hash != transport.resolved_request_hash
                or envelope.producer_contract_version != item.outcome_contract_version
                or fact.validated_artifact.subject_ref != item.subject_ref
                or fact.subject_type is not item.subject_type
                or fact.subject_id != item.subject_id or fact.projection is not item.projection
                or fact.horizon_trade_days != item.horizon_trade_days
                or fact.historical_range_policy_bundle_hash != item.policy_bundle_hash
                or fact.label_as_of_trade_date != item.label_as_of_trade_date
                or fact.producer_code_hash != item.producer_code_hash
                or set(fact.validated_artifact.direct_upstream_refs) != expected_upstream):
            raise ValueError("parallel valuation envelope differs from planned identity")
    if not isinstance(csv, bytes) or not csv:
        raise ValueError("candidate batch has no exact database COPY stream")
    if (not isinstance(seal, CandidateBundleSeal) or seal.record_count != len(published)
            or any(stored.ref.file_sha256 != seal.manifest_sha256 for _fact, stored in published)
            or canonical_sequence_sha256((fact.outcome_logical_id, stored.ref.payload_sha256)
                                        for fact, stored in published) != seal.ordered_stream_sha256):
        raise ValueError("candidate batch does not close its sealed bundle manifest")
    return published, metrics, csv, seal
