"""Operation-local transport optimizations for the unchanged R4 outcome semantics."""
from backend.services.historical_storage_core.batch_market_index import MarketPath
from collections import OrderedDict, defaultdict
from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, NamedTuple
from itertools import islice
from hashlib import sha256
from functools import lru_cache
import orjson
import psycopg2.extras
from .outcome_fast_contract import PublishedOutcomeFact

from .canonical import canonical_sequence_sha256
from .models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeSubjectType,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeBundleRefV2,
    HistoricalRangeOutcomeStatus,
    derive_outcome_logical_id,
)
from .outcome_file_inputs import HistoricalRangeOutcomeReadCache
from .outcome_source_fast import CompactMarketHashIndex
from .outcome_source import (
    HistoricalRangeOutcomeSourceError,
    PostgresHistoricalRangeOutcomeSourceProvider,
)
from .outcome_projection import map_historical_range_maturity
from backend.services.advisory_phase1.outcome_engine import EntryStatus, MaturityStatus, OutcomeEventStatus
from backend.services.advisory_phase1.label_policy import Projection
from .summary_service import (
    HistoricalRangeRecallDenominatorSetV1,
    HistoricalRangeSummaryError,
    HistoricalRangeSummaryOutcomeSetV1,
    PostgresHistoricalRangeSummaryContextProvider,
    PostgresHistoricalRangeSummaryOutcomeSetLoader,
)


_PATH_COLUMNS = (
    "trade_date", "open_li", "high_li", "low_li", "close_li", "adj_factor",
    "adjustment_present", "suspended", "up_limit", "down_limit", "limit_present",
)


class BatchedDatabaseOutcomeSourceProvider(PostgresHistoricalRangeOutcomeSourceProvider):
    """Prefetch the registered DB calendar for the exact frozen subject roster.

    Retain compact tuples, rather than a copy of every row for each start date.
    Pricing, cutoff, source binding and partition hash calculation remain in the
    existing provider. No lookup may silently extend the registered snapshot.
    """

    def __init__(self, *, conn_factory, database_source_binding, symbols_per_query=128):
        super().__init__(conn_factory=conn_factory, database_source_binding=database_source_binding)
        if self._bound_calendar is None or symbols_per_query < 1:
            raise ValueError("bulk outcome source requires a registered DB calendar and positive batch size")
        self._symbols_per_query = symbols_per_query
        self._symbol_paths = {}
        self._bundle_cache = OrderedDict()
        self._compact_bundle_cache = OrderedDict()
        self._market_hash_indexes = {}
        self._path_cache = OrderedDict()
        self._partition_cache = OrderedDict()
        self._calendar_slices = {}

    def begin_operation(self, request_hash):
        if request_hash != self._active_operation_hash:
            self._symbol_paths.clear()
            self._bundle_cache.clear()
            self._compact_bundle_cache.clear()
            self._market_hash_indexes.clear()
            self._path_cache.clear()
            self._partition_cache.clear()
            self._calendar_slices.clear()
        super().begin_operation(request_hash)

    def preload_symbols(self, *, request_hash, symbols):
        self.begin_operation(request_hash)
        roster = sorted({symbol.upper() for symbol in symbols})
        if self._symbol_paths:
            if set(roster) != self._symbol_paths.keys():
                raise ValueError("preloaded outcome symbol roster changed within an operation")
            return
        paths = {}
        for offset in range(0, len(roster), self._symbols_per_query):
            chunk = roster[offset:offset + self._symbols_per_query]
            grouped = defaultdict(list)
            with self._conn_factory() as conn:
                conn.set_session(readonly=True, autocommit=False)
                with conn.cursor() as cur:
                    cur.execute("""
                        WITH symbols AS (SELECT unnest(%s::text[]) AS symbol),
                        calendar AS (
                            SELECT cal_date FROM market.trading_calendar
                            WHERE is_trading=TRUE AND cal_date BETWEEN %s AND %s
                        ), price AS MATERIALIZED (
                            SELECT ts_code, trade_date, open_li, high_li, low_li, close_li
                            FROM market.kline_daily_raw
                            WHERE ts_code=ANY(%s) AND trade_date BETWEEN %s AND %s
                        ), adjustment AS MATERIALIZED (
                            SELECT ts_code, trade_date, adj_factor FROM market.adj_factor
                            WHERE ts_code=ANY(%s) AND trade_date BETWEEN %s AND %s
                        ), limits AS MATERIALIZED (
                            SELECT ts_code, trade_date, up_limit, down_limit FROM market.stk_limit
                            WHERE ts_code=ANY(%s) AND trade_date BETWEEN %s AND %s
                        ), suspended AS MATERIALIZED (
                            SELECT DISTINCT s.ts_code, s.trade_date
                            FROM market.suspend_d s
                            WHERE s.ts_code=ANY(%s) AND s.trade_date BETWEEN %s AND %s AND s.suspend_type='S'
                              AND (s.suspend_timing IS NULL OR trim(s.suspend_timing)='')
                        )
                        SELECT symbols.symbol, calendar.cal_date, price.open_li, price.high_li,
                               price.low_li, price.close_li, adjustment.adj_factor,
                               (adjustment.adj_factor IS NOT NULL), (suspended.ts_code IS NOT NULL),
                               limits.up_limit, limits.down_limit,
                               (limits.up_limit IS NOT NULL AND limits.down_limit IS NOT NULL)
                        FROM symbols CROSS JOIN calendar
                        LEFT JOIN price
                          ON price.ts_code=symbols.symbol AND price.trade_date=calendar.cal_date
                        LEFT JOIN adjustment
                          ON adjustment.ts_code=symbols.symbol AND adjustment.trade_date=calendar.cal_date
                        LEFT JOIN limits
                          ON limits.ts_code=symbols.symbol AND limits.trade_date=calendar.cal_date
                        LEFT JOIN suspended
                          ON suspended.ts_code=symbols.symbol AND suspended.trade_date=calendar.cal_date
                        ORDER BY symbols.symbol, calendar.cal_date
                    """, (chunk, self._bound_start, self._bound_end) * 5)
                    for row in cur.fetchall():
                        grouped[row[0]].append(tuple(row[1:]))
                conn.rollback()
            for symbol in chunk:
                rows = tuple(grouped[symbol])
                paths[symbol] = MarketPath.from_rows(rows)
        self._symbol_paths = paths

    def _load_symbol_rows_as_of(self, *, symbol, start_trade_date, end_trade_date, label_as_of_trade_date):
        if (label_as_of_trade_date != self._bound_end or start_trade_date < self._bound_start
                or end_trade_date > label_as_of_trade_date):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE", "DB path exceeds registered outcome window",
            )
        if symbol.upper() not in self._symbol_paths:
            raise ValueError("outcome symbol is outside the preloaded frozen roster")
        path = self._symbol_paths[symbol.upper()]
        try:
            values = path.window(start_trade_date, end_trade_date, expected_dates=self._trading_dates(start_trade_date, end_trade_date))
        except ValueError as exc:
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE", "DB symbol calendar is incomplete or duplicated",
            ) from exc
        rows = tuple(dict(zip(_PATH_COLUMNS, row, strict=True)) for row in values)
        # As in the bound legacy adapter, missing data outside this exact
        # requested window must not invalidate an otherwise valid subject.
        for row in rows:
            if row["suspended"]:
                continue
            if (any(row.get(field) is None for field in ("open_li", "high_li", "low_li", "close_li", "adj_factor", "up_limit", "down_limit"))
                    or row["adj_factor"] <= 0 or not row["adjustment_present"] or not row["limit_present"]):
                raise HistoricalRangeOutcomeSourceError(
                    "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE", "ordinary tradable stock has missing DB price, adjustment or limits",
                    context={"symbol": symbol, "trade_date": row["trade_date"].isoformat()},
                )
        return rows

    def _trading_dates(self, start, end):
        key = (start, end)
        if key not in self._calendar_slices:
            self._calendar_slices[key] = super()._trading_dates(start, end)
        return self._calendar_slices[key]

    def _partition_hashes(self, rows, key):
        # Source rows cannot change after the operation's exact symbol/calendar
        # preload. Reuse the identical canonical partition hashes between
        # planning and valuation.
        if key not in self._partition_cache:
            symbol, start, end, _ = key
            index = self._market_hash_indexes.get(symbol)
            if index is None:
                index = CompactMarketHashIndex.create(self._symbol_paths[symbol], _PATH_COLUMNS)
                self._market_hash_indexes[symbol] = index
            self._partition_cache[key] = index.hashes(start, end)
            if len(self._partition_cache) > 3500:
                self._partition_cache.popitem(last=False)
        self._partition_cache.move_to_end(key)
        return self._partition_cache[key]

    def resolve_source_revision_bundle(self, *, symbol, start_trade_date, end_trade_date, label_as_of_ts):
        key = (symbol.upper(), start_trade_date, end_trade_date, label_as_of_ts)
        if key not in self._bundle_cache:
            self._bundle_cache[key] = super().resolve_source_revision_bundle(
                symbol=symbol, start_trade_date=start_trade_date, end_trade_date=end_trade_date,
                label_as_of_ts=label_as_of_ts,
            )
            if len(self._bundle_cache) > 3500:
                self._bundle_cache.popitem(last=False)
        self._bundle_cache.move_to_end(key)
        return self._bundle_cache[key]

    def resolve_compact_source_revision_bundle(self, *, symbol, start_trade_date, end_trade_date, label_as_of_ts):
        key = (symbol.upper(), start_trade_date, end_trade_date, label_as_of_ts)
        if key not in self._compact_bundle_cache:
            self._compact_bundle_cache[key] = super().resolve_compact_source_revision_bundle(
                symbol=symbol, start_trade_date=start_trade_date, end_trade_date=end_trade_date, label_as_of_ts=label_as_of_ts,
            )
            if len(self._compact_bundle_cache) > 3500:
                self._compact_bundle_cache.popitem(last=False)
        self._compact_bundle_cache.move_to_end(key)
        return self._compact_bundle_cache[key]

    def release_valuation_sources(self):
        # The immutable preloaded roster supports a later exact retry of this
        # service. Only derived valuation/window caches are disposable.
        self._bundle_cache.clear()
        self._compact_bundle_cache.clear()
        self._market_hash_indexes.clear()
        self._path_cache.clear()
        self._partition_cache.clear()

    def load_symbol_path(self, request):
        # Both outer projections may consume the very same frozen bars and
        # source bindings. Preserve the native path validation on the first
        # read and reuse it only for the complete typed request identity.
        key = tuple(getattr(request, name) for name in type(request).model_fields)
        if key not in self._path_cache:
            self._path_cache[key] = super().load_symbol_path(request)
            if len(self._path_cache) > 512:
                self._path_cache.popitem(last=False)
        self._path_cache.move_to_end(key)
        return self._path_cache[key]


class BatchedOutcomeSeedProvider:
    """Load latest facts once per native subject page before planning its items."""

    def __init__(self, repository, frozen_inputs=None):
        self._repository = repository
        self._frozen_inputs = frozen_inputs
        self._latest = {}
        self._request_hash = None
        self._seed_cache = ()
        self._seed_keys = ()
        self._seed_cache_complete = False
        self._initial_request_hash = None
        self._initial_roster = None
        self._initial_keys = ()

    def list_initial_candidate_seeds(self, *, request, after_key, limit):
        if (self._frozen_inputs is None or len(request.range_run_ids) != 1
                or HistoricalRangeOutcomeSubjectType.CANDIDATE not in request.requested_subject_types
                or (after_key is not None and after_key[1] != "CANDIDATE")):
            return None
        if self._initial_request_hash != request.request_hash or after_key is None:
            self._initial_request_hash = request.request_hash
            self._initial_roster = None
            if not self._repository.has_candidate_outcomes(request.range_run_ids[0]):
                self._initial_roster = self._frozen_inputs.initial_candidate_seeds(request)
                self._initial_keys = tuple((seed.range_run_id, seed.subject_type.value, seed.subject_id)
                                           for seed in self._initial_roster)
        if self._initial_roster is None:
            return None
        offset = bisect_left(self._initial_keys, after_key) if after_key is not None else 0
        seeds = self._initial_roster[offset:offset + limit]
        self._repository.remember_frozen_candidate_seeds(seeds, self._frozen_inputs)
        return seeds

    def list_subject_seeds(self, *, request, after_key, limit):
        new_request = self._request_hash != request.request_hash
        if new_request:
            self._seed_cache = ()
            self._seed_keys = ()
            self._seed_cache_complete = False
        if request.requested_outcome_logical_ids or not request.range_run_ids:
            seeds = self._repository.list_subject_seeds(request=request, after_key=after_key, limit=limit)
        else:
            offset = bisect_left(self._seed_keys, after_key) if after_key is not None else 0
            cache_covers = bool(self._seed_keys) and after_key is not None and after_key >= self._seed_keys[0]
            if not cache_covers or (len(self._seed_cache) - offset < limit and not self._seed_cache_complete):
                page_size = max(limit, 2000)
                self._seed_cache = self._repository.list_subject_seeds(
                    request=request, after_key=after_key, limit=page_size,
                )
                self._seed_keys = tuple((seed.range_run_id, seed.subject_type.value, seed.subject_id)
                                        for seed in self._seed_cache)
                self._seed_cache_complete = len(self._seed_cache) < page_size
                offset = 0
            seeds = self._seed_cache[offset:offset + limit]
        if new_request or not request.requested_outcome_logical_ids:
            self._latest.clear()
            self._request_hash = request.request_hash
        targeted = set(request.requested_outcome_logical_ids)
        logical_ids = []
        for seed in seeds:
            if seed.subject_type is HistoricalRangeOutcomeSubjectType.EPISODE:
                window = HistoricalRangeEvaluationWindowType.EPISODE_LIFECYCLE
                horizons = (0,)
            else:
                window = HistoricalRangeEvaluationWindowType.FIXED_HORIZON
                horizons = request.horizons
            for horizon in horizons:
                for projection in request.requested_projections:
                    logical_id = derive_outcome_logical_id(
                        seed.subject_type, seed.subject_id, projection, window, horizon, request.policy_bundle_hash,
                    )
                    if not targeted or logical_id in targeted:
                        logical_ids.append(logical_id)
        facts = self._repository.load_latest_outcomes(logical_ids)
        self._latest.update((logical_id, facts.get(logical_id)) for logical_id in logical_ids)
        return seeds

    def latest_outcome(self, outcome_logical_id):
        if outcome_logical_id in self._latest:
            return self._latest[outcome_logical_id]
        return self._repository.load_latest_outcome(outcome_logical_id=outcome_logical_id)


class BatchedAggregateOutcomeProvider:
    def __init__(self, repository):
        self._repository = repository
        self._key = None
        self._groups = {}

    def begin_snapshot(self):
        self._key = None
        self._groups = {}

    def list_child_outcomes_for_identity(self, *, range_run_id, subject_type, subject_id, projection,
                                         evaluation_window_type, horizon_trade_days, policy_bundle_hash,
                                         label_as_of_trade_date):
        key = (range_run_id, subject_type, policy_bundle_hash, label_as_of_trade_date)
        if self._key != key:
            self._groups = self._repository.load_aggregate_child_groups(
                range_run_id=range_run_id, subject_type=subject_type, policy_bundle_hash=policy_bundle_hash,
                label_as_of_trade_date=label_as_of_trade_date,
            )
            self._key = key
        if self._groups is None:
            return self._repository.list_child_outcomes_for_identity(
                range_run_id=range_run_id, subject_type=subject_type, subject_id=subject_id,
                projection=projection, evaluation_window_type=evaluation_window_type,
                horizon_trade_days=horizon_trade_days, policy_bundle_hash=policy_bundle_hash,
                label_as_of_trade_date=label_as_of_trade_date,
            )
        roster, groups = self._groups
        facts = groups.get((subject_id, projection.value, evaluation_window_type.value, horizon_trade_days), ())
        return self._repository.require_aggregate_children(roster, subject_id, facts)

    def list_child_outcomes_for_aggregate(self, *, work_item):
        return self.list_child_outcomes_for_identity(
            range_run_id=work_item.range_run_id, subject_type=work_item.subject_type,
            subject_id=work_item.subject_id, projection=work_item.projection,
            evaluation_window_type=work_item.evaluation_window_type, horizon_trade_days=work_item.horizon_trade_days,
            policy_bundle_hash=work_item.policy_bundle_hash, label_as_of_trade_date=work_item.label_as_of_trade_date,
        )


@dataclass(frozen=True)
class VerifiedUpstreamHeader:
    artifact_kind: HistoricalRangeArtifactKind
    resolved_request_hash: str
    range_run_id: str | None
    day_run_id: str | None
    payload_schema_version: str
    upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]


@dataclass(frozen=True, slots=True)
class CommittedOutcomeBundle:
    descriptor: HistoricalRangeOutcomeBundleRefV2
    members: tuple
    refs: frozenset
    stamp: tuple
    resolved_request_hash: str
    range_run_id: str


class OutcomePerformanceReadCache(HistoricalRangeOutcomeReadCache):
    """Share verified immutable closure evidence across one outcome command.

    Header-only traversal never substitutes for typed day receipt validation.
    Evicted payloads still require the exact file SHA before their header can be
    reused. The typed proof is recorded only after the repository has validated
    the payload and exact upstream closure, and is bounded to this command.
    """

    def __init__(self, *, root):
        super().__init__(root=root, max_verified_bytes=128 * 1024 * 1024, max_verified_entries=150_000)
        self.outcome_closure_cache = OrderedDict()
        self.outcome_closure_limit = 350_000
        self._typed_roots = OrderedDict()
        self._compact_outcomes = OrderedDict()
        self._bundle_reader_limit = 12
        self._bundle_reader_record_limit = 36_000
        self._committed_outcome_bundles = OrderedDict()
        self._committed_bundle_records = 0
        self._committed_reference_sets = OrderedDict()

    def publish(self, envelope):
        stored = super().publish(envelope)
        if stored.ref.payload_schema_version == "advisory_hr_benchmark_windows_v1":
            # Publication has validated the canonical envelope and readback.
            # Keep only its header for the later upstream-closure traversal.
            stamp = self._file_stamp(stored.path)
            self.verify_ref_bytes(stored.ref)
            if self._file_stamp(stored.path) != stamp:
                raise ValueError("sealed benchmark changed during verification")
            self._remember_verified_header(stored.ref, stamp, stored.envelope)
        return stored

    def remember_committed_outcomes(self, facts, stored, *, seal=None, stamp=None):
        grouped = defaultdict(list)
        for fact, item in zip(facts, stored, strict=True):
            grouped[item.ref.file_sha256].append((fact, item))
        for file_sha, group in grouped.items():
            first = group[0][1].envelope
            if any(item.envelope.resolved_request_hash != first.resolved_request_hash
                   or item.envelope.range_run_id != first.range_run_id for _fact, item in group):
                continue
            if seal is not None:
                if seal.manifest_sha256 != file_sha or seal.record_count != len(group):
                    raise ValueError("committed candidate bundle differs from its admitted manifest")
                count, ordered_hash, bundle_stamp = seal.record_count, seal.ordered_stream_sha256, stamp
            else:
                reader = self._bundle_reader(file_sha)
                if len(group) != len(reader.entries):
                    continue
                count, ordered_hash = len(reader.entries), reader.ordered_record_sha256
                bundle_stamp = self.bundle_stamp(group[0][1].ref)
            members = tuple(sorted(((fact.outcome_logical_id, item.ref) for fact, item in group),
                                   key=lambda value: (value[0], value[1].payload_sha256, value[1].semantic_content_hash)))
            refs = frozenset(ref for _logical, ref in members)
            if len(refs) != count or any(
                self._typed_roots.get(ref) != (bundle_stamp, first.resolved_request_hash, first.range_run_id)
                for ref in refs
            ):
                continue
            descriptor = HistoricalRangeOutcomeBundleRefV2(
                manifest_sha256=file_sha, record_count=count, ordered_stream_sha256=ordered_hash,
            )
            if file_sha in self._committed_outcome_bundles:
                self._committed_bundle_records -= self._committed_outcome_bundles.pop(file_sha).descriptor.record_count
            self._committed_outcome_bundles[file_sha] = CommittedOutcomeBundle(
                descriptor, members, refs, bundle_stamp, first.resolved_request_hash, first.range_run_id,
            )
            self._committed_bundle_records += count
            while self._committed_bundle_records > 150_000:
                _file, evicted = self._committed_outcome_bundles.popitem(last=False)
                self._committed_bundle_records -= evicted.descriptor.record_count
                self._committed_reference_sets.clear()

    def _committed_set_proof(self, descriptors):
        key = tuple(descriptors)
        proof = self._committed_reference_sets.get(key)
        if proof is None:
            members = tuple(sorted(
                (entry for descriptor in descriptors
                 for entry in self._committed_outcome_bundles[descriptor.manifest_sha256].members),
                key=lambda value: (value[0], value[1].payload_sha256, value[1].semantic_content_hash),
            ))
            if len({ref.semantic_content_hash for _logical, ref in members}) != len(members):
                raise ValueError("committed bundle set contains duplicate outcome artifacts")
            stream_digest = canonical_sequence_sha256((logical, ref.payload_sha256) for logical, ref in members)
            covered_hash = canonical_sequence_sha256(
                ref.model_dump(mode="json") for ref in sorted((ref for _logical, ref in members),
                                                              key=lambda ref: ref.semantic_content_hash)
            )
            proof = (stream_digest, covered_hash, len(members))
            self._committed_reference_sets[key] = proof
            if len(self._committed_reference_sets) > 8:
                self._committed_reference_sets.popitem(last=False)
        return proof

    def describe_committed_outcome_refs(self, refs):
        if not refs:
            return None
        groups = defaultdict(set)
        for ref in refs:
            if not self.is_bundle_ref(ref):
                return None
            groups[ref.file_sha256].add(ref)
        if sum(len(group) for group in groups.values()) != len(refs):
            return None
        descriptors = []
        for file_sha, group in groups.items():
            bundle = self._committed_outcome_bundles.get(file_sha)
            if bundle is None or group != bundle.refs:
                return None
            descriptors.append(bundle.descriptor)
        descriptors = tuple(sorted(descriptors, key=lambda descriptor: descriptor.manifest_sha256))
        digest, _coverage, count = self._committed_set_proof(descriptors)
        if not self.verify_committed_reference_set(descriptors, digest, count=count):
            return None
        return descriptors, digest

    def verify_committed_reference_set(self, descriptors, digest, *, count, resolved_request_hash=None,
                                       range_run_id=None, covered_hash=None):
        from backend.services.historical_storage_core.bundle_cas import _stamp

        if not descriptors:
            return False
        for descriptor in descriptors:
            proof = self._committed_outcome_bundles.get(descriptor.manifest_sha256)
            if (proof is None or descriptor != proof.descriptor
                    or (resolved_request_hash is not None and proof.resolved_request_hash != resolved_request_hash)
                    or (range_run_id is not None and proof.range_run_id != range_run_id)):
                return False
            path, expected, bundle_path, bundle_stamp = proof.stamp
            if _stamp(path) != expected or _stamp(bundle_path) != bundle_stamp:
                raise ValueError("committed outcome bundle changed after validation")
        actual_digest, actual_coverage, actual_count = self._committed_set_proof(descriptors)
        if (actual_digest != digest or actual_count != count
                or (covered_hash is not None and actual_coverage != covered_hash)):
            raise ValueError("committed outcome reference set differs from receipt or summary")
        return True

    def committed_coverage_hash(self, descriptors):
        return self._committed_set_proof(descriptors)[1]

    def release_compact_outcomes(self):
        self._compact_outcomes.clear()

    def remember_compact_outcome(self, fact):
        """Only called after the application's evaluated fact is durably appended."""
        ref = fact.outcome_artifact_ref
        if not self.is_bundle_ref(ref):
            return
        artifact = fact.validated_artifact
        calculations = tuple(raw if isinstance(raw, CompactCalculation) else CompactCalculation.from_payload(raw)
                             for raw in artifact.calculation_results)
        db_hash = None
        if not isinstance(fact, PublishedOutcomeFact):
            db_fields = fact.model_dump(mode="json", exclude={"outcome_json"})
            db_fields["outcome_json"] = self.compact_outcome_payload(ref, fact.outcome_json)
            db_hash = _compact_db_hash(db_fields)
        proof = CompactOutcome(
            artifact.subject_ref, fact.outcome_artifact_ref, fact.outcome_logical_id,
            fact.outcome_version, fact.subject_type, fact.subject_id, fact.projection,
            fact.evaluation_window_type, fact.horizon_trade_days, fact.historical_range_policy_bundle_hash,
            fact.maturity_status, calculations, db_hash,
            fact.outcome_version_id, fact.outcome_content_hash,
        )
        key = (ref.semantic_content_hash, ref.file_sha256)
        self._compact_outcomes[key] = proof
        self._compact_outcomes.move_to_end(key)
        while len(self._compact_outcomes) > 150_000:
            self._compact_outcomes.popitem(last=False)

    def has_compact_outcomes(self):
        return bool(self._compact_outcomes)

    def compact_roster_digest(self, *, range_run_id):
        proofs = sorted(
            (proof for proof in self._compact_outcomes.values()
             if self._typed_roots.get(proof.outcome_artifact_ref, (None, None, None))[2] == range_run_id),
            key=lambda proof: proof.outcome_logical_id,
        )
        if not proofs or len({proof.outcome_logical_id for proof in proofs}) != len(proofs):
            return None
        digest = sha256()
        for proof in proofs:
            ref = proof.outcome_artifact_ref
            values = (
                proof.outcome_logical_id, str(proof.outcome_version), proof.outcome_version_id,
                proof.outcome_content_hash, ref.semantic_content_hash, proof.subject_type.value, proof.subject_id,
                ref.schema_version, ref.artifact_kind.value, ref.relative_path, ref.producer_contract_version,
                ref.payload_schema_version, ref.semantic_content_hash, ref.payload_sha256, ref.file_sha256,
            )
            encoded = "".join(f"{len(value)}:{value}" for value in values).encode("utf-8")
            digest.update(sha256(encoded).digest())
        return proofs, digest.hexdigest()

    def compact_outcome_from_identity(self, row, *, range_run_id, bundle_stamps):
        raw_ref = row["outcome_artifact_ref"]
        proof = self._compact_outcomes.get((raw_ref["semantic_content_hash"], raw_ref["file_sha256"]))
        if proof is None:
            return None
        ref = proof.outcome_artifact_ref
        if (raw_ref != ref.model_dump(mode="json") or row["outcome_artifact_hash"] != ref.semantic_content_hash
                or row["outcome_version_id"] != proof.outcome_version_id or row["outcome_version"] != proof.outcome_version
                or row["outcome_logical_id"] != proof.outcome_logical_id or row["outcome_content_hash"] != proof.outcome_content_hash
                or row["subject_type"] != proof.subject_type.value or row["subject_id"] != proof.subject_id):
            raise ValueError("stored outcome identity differs from the committed immutable proof")
        if not self.verified_typed_root(ref, range_run_id=range_run_id, bundle_stamps=bundle_stamps):
            return None
        return proof

    def consume_compact_outcome(self, proof):
        ref = proof.outcome_artifact_ref
        self._compact_outcomes.pop((ref.semantic_content_hash, ref.file_sha256), None)

    def compact_outcome_from_row(self, row, ref=None, *, range_run_id, bundle_stamps, consume=False):
        raw_ref = row["outcome_artifact_ref"]
        key = (raw_ref["semantic_content_hash"], raw_ref["file_sha256"])
        proof = self._compact_outcomes.get(key)
        if proof is None:
            return None
        if proof.db_hash is None:
            # The worker proof and narrow DB identity are sufficient for the
            # streaming path. A caller asking for the full DB row still uses
            # the archive reader's native complete-payload validation.
            return None
        exact_ref = proof.outcome_artifact_ref
        if ref is not None and ref != exact_ref:
            raise ValueError("stored outcome ref differs from the committed compact proof")
        if not self.verified_typed_root(exact_ref, range_run_id=range_run_id, bundle_stamps=bundle_stamps):
            return None
        fields = {name: row[name] for name in HistoricalRangeOutcomeFactV1.model_fields}
        if _compact_db_hash(fields) != proof.db_hash:
            raise ValueError("stored outcome columns differ from the committed compact proof")
        if consume:
            self._compact_outcomes.pop(key)
        return proof

    def load_upstream_header(self, ref):
        candidate_proof = self.verified_candidate_header(ref)
        if candidate_proof is not None:
            return VerifiedUpstreamHeader(**candidate_proof[1])
        if self.is_bundle_ref(ref) or ref.artifact_kind is HistoricalRangeArtifactKind.DAY_RECEIPT:
            return self.load_readonly(ref)
        key = ref
        cached = self._cache.get(key)
        verified = self._verified_headers.get(key)
        if cached is not None or verified is None:
            return self.load_readonly(ref)
        path = (self.root / ref.relative_path).resolve(strict=True)
        stamp, fields, _ = verified
        if self._file_stamp(path) != stamp:
            raise ValueError("sealed outcome input changed after verification")
        self.verify_ref_bytes(ref)
        if self._file_stamp(path) != stamp:
            raise ValueError("sealed outcome input changed during verification")
        self._verified_headers.move_to_end(key)
        return VerifiedUpstreamHeader(**{name: fields[name] for name in VerifiedUpstreamHeader.__dataclass_fields__})

    def remember_typed_root(self, ref, envelope=None, *, bundle_stamps=None):
        if self.is_bundle_ref(ref):
            stamp = bundle_stamps.get(ref.file_sha256) if bundle_stamps is not None else None
            if stamp is None:
                stamp = self.bundle_stamp(ref)
                if bundle_stamps is not None:
                    bundle_stamps[ref.file_sha256] = stamp
        else:
            stamp = self._file_stamp((self.root / ref.relative_path).resolve(strict=True))
        request_hash = envelope.resolved_request_hash if envelope is not None else None
        run_id = envelope.range_run_id if envelope is not None else None
        self._typed_roots[ref] = (stamp, request_hash, run_id)
        self._typed_roots.move_to_end(ref)
        if len(self._typed_roots) > 150_000:
            self._typed_roots.popitem(last=False)

    def verified_typed_root(self, ref, *, resolved_request_hash=None, range_run_id=None, bundle_stamps=None):
        proof = self._typed_roots.get(ref)
        if proof is None:
            return False
        stamp, request_hash, run_id = proof
        if resolved_request_hash is not None and request_hash != resolved_request_hash:
            return False
        if range_run_id is not None and run_id != range_run_id:
            return False
        if self.is_bundle_ref(ref):
            observed = bundle_stamps.get(ref.file_sha256) if bundle_stamps is not None else None
            if observed is None:
                # The exact member/index and file bytes were verified at root
                # admission. Recheck the physical immutable bundle stamp once;
                # opening an evicted BundleReader would hash the whole file again.
                from backend.services.historical_storage_core.bundle_cas import _stamp
                observed = (stamp[0], _stamp(stamp[0]), stamp[2], _stamp(stamp[2]))
                if bundle_stamps is not None:
                    bundle_stamps[ref.file_sha256] = observed
            if observed != stamp:
                raise ValueError("sealed typed outcome bundle changed after verification")
        else:
            path = (self.root / ref.relative_path).resolve(strict=True)
            if self._file_stamp(path) != stamp:
                raise ValueError("sealed typed outcome artifact changed after verification")
            self.verify_ref_bytes(ref)
            if self._file_stamp(path) != stamp:
                raise ValueError("sealed typed outcome artifact changed during verification")
        self._typed_roots.move_to_end(ref)
        return True


class BatchedDatabaseSummaryContextProvider(PostgresHistoricalRangeSummaryContextProvider):
    """Bulk read the same exact subject/PIT context used by the DB summary."""

    def __init__(self, *, conn_factory, artifact_store, source_provider, range_run_ids):
        super().__init__(conn_factory=conn_factory, artifact_store=artifact_store, source_provider=source_provider)
        self._range_run_ids = list(range_run_ids)
        self._frozen_metadata = None
        self._ambiguous_metadata = set()
        self._industry_spans = {}

    def _prepare(self):
        if self._frozen_metadata is not None:
            return
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("""
                    SELECT day.range_run_id, 'CANDIDATE' AS subject_type, candidate.candidate_id AS subject_id,
                           candidate.artifact_ref AS subject_ref, candidate.symbol,
                           candidate.selection_effective_rank AS strategy_rank, day.decision_trade_date,
                           CASE WHEN item.action IN ('ENTER','HOLD') THEN list.list_version_id ELSE NULL END AS list_version_id,
                           NULL::BOOLEAN AS episode_closed
                    FROM app.advisory_historical_range_candidate candidate
                    JOIN app.advisory_historical_range_day_run day ON day.day_run_id=candidate.day_run_id
                    LEFT JOIN app.advisory_historical_range_list_version list ON list.day_run_id=day.day_run_id
                    LEFT JOIN app.advisory_historical_range_list_item item ON item.list_version_id=list.list_version_id AND item.symbol=candidate.symbol
                    WHERE day.range_run_id=ANY(%s) AND candidate.membership_status='INCLUDED'
                    UNION ALL
                    SELECT day.range_run_id, 'EPISODE', episode.episode_id, day.day_receipt_ref,
                           episode.symbol, NULL::INTEGER, episode.enter_decision_trade_date,
                           episode.list_version_id, (episode.recommendation_state='EXITED')
                    FROM app.advisory_historical_range_episode_snapshot episode
                    JOIN app.advisory_historical_range_list_version list ON list.list_version_id=episode.list_version_id
                    JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                    WHERE day.range_run_id=ANY(%s)
                    UNION ALL
                    SELECT day.range_run_id, 'LIST_MEMBER', item.list_item_id, day.day_receipt_ref,
                           item.symbol, NULL::INTEGER, day.decision_trade_date, list.list_version_id, NULL::BOOLEAN
                    FROM app.advisory_historical_range_list_item item
                    JOIN app.advisory_historical_range_list_version list ON list.list_version_id=item.list_version_id
                    JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                    WHERE day.range_run_id=ANY(%s) AND item.action='HOLD'
                    UNION ALL
                    SELECT day.range_run_id, 'LIST_VERSION', list.list_version_id, day.day_receipt_ref,
                           NULL::TEXT, NULL::INTEGER, day.decision_trade_date, list.list_version_id, NULL::BOOLEAN
                    FROM app.advisory_historical_range_list_version list
                    JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                    WHERE day.range_run_id=ANY(%s)
                    UNION ALL
                    SELECT run.range_run_id, 'RANGE', run.range_run_id, run.final_receipt_ref,
                           NULL::TEXT, NULL::INTEGER, MIN(day.decision_trade_date), NULL::TEXT, NULL::BOOLEAN
                    FROM app.advisory_historical_range_run run
                    JOIN app.advisory_historical_range_day_run day ON day.range_run_id=run.range_run_id
                    WHERE run.range_run_id=ANY(%s) GROUP BY run.range_run_id, run.final_receipt_ref
                """, (self._range_run_ids,) * 5)
                rows = cur.fetchall()
                metadata = {}
                ambiguous = set()
                for row in rows:
                    if row["subject_ref"] is None:
                        continue
                    ref = HistoricalRangeArtifactRefV1.model_validate(row["subject_ref"])
                    key = (row["range_run_id"], row["subject_type"], row["subject_id"], ref)
                    if key in metadata:
                        ambiguous.add(key)
                    metadata[key] = {name: row[name] for name in ("symbol", "strategy_rank", "decision_trade_date", "list_version_id", "episode_closed")}
                dates = [row["decision_trade_date"] for row in metadata.values() if row["decision_trade_date"] is not None]
                symbols = sorted({row["symbol"].upper() for row in metadata.values() if row["symbol"] is not None})
                spans = defaultdict(list)
                if symbols and dates:
                    for offset in range(0, len(symbols), 256):
                        cur.execute("""
                            SELECT ts_code, l1_code, l1_name, l2_code, l2_name, l3_code, l3_name, in_date, out_date
                            FROM market.sw_index_member
                            WHERE ts_code=ANY(%s) AND in_date<=%s AND (out_date IS NULL OR out_date>=%s)
                            ORDER BY ts_code, in_date DESC, out_date DESC NULLS LAST,
                                     l3_code NULLS LAST, l2_code NULLS LAST, l1_code NULLS LAST
                        """, (symbols[offset:offset + 256], max(dates), min(dates)))
                        for row in cur.fetchall():
                            spans[row["ts_code"]].append(dict(row))
            conn.rollback()
        self._industry_spans = {symbol: tuple(spans[symbol]) for symbol in symbols}
        self._ambiguous_metadata = ambiguous
        self._frozen_metadata = metadata

    def _subject_metadata(self, fact, *, subject_ref):
        self._prepare()
        key = (fact.range_run_id, fact.subject_type.value, fact.subject_id, subject_ref)
        if key in self._ambiguous_metadata:
            raise HistoricalRangeSummaryError("summary subject metadata is unavailable or ambiguous")
        metadata = self._frozen_metadata.get(key)
        if metadata is None:
            # The native planner emits included candidates. Historical facts
            # outside that roster still use the exact original ref lookup.
            return super()._subject_metadata(fact, subject_ref=subject_ref)
        if metadata["decision_trade_date"] is None:
            raise HistoricalRangeSummaryError("summary subject metadata is unavailable or ambiguous")
        return metadata

    def _remember_regime(self, key, regime, evidence):
        # One 223-day range has up to 446 candidate/day receipt identities.
        # Retain their small verified stamps across interleaved logical IDs.
        for ref, stamp in evidence:
            if self._regime_stamp(ref) != stamp:
                raise HistoricalRangeSummaryError("sealed regime evidence changed during verification")
        if self._regime_snapshot is not None:
            self._regime_snapshot.update(evidence)
        self._regime_cache[key] = (regime, tuple(evidence))
        while len(self._regime_cache) > 8192:
            self._regime_cache.popitem(last=False)
        return regime

    def _load_summary_industry_at_t(self, *, symbol, decision_trade_date):
        self._prepare()
        if symbol.upper() not in self._industry_spans:
            return super()._load_summary_industry_at_t(symbol=symbol, decision_trade_date=decision_trade_date)
        rows = [row for row in self._industry_spans[symbol.upper()]
                if row["in_date"] <= decision_trade_date and (row["out_date"] is None or row["out_date"] >= decision_trade_date)]
        if not rows:
            return "UNKNOWN_AT_T"
        latest_in = rows[0]["in_date"]
        latest = [row for row in rows if row["in_date"] == latest_in]
        fields = ("l1_code", "l1_name", "l2_code", "l2_name", "l3_code", "l3_name")
        distinct = {tuple(row.get(field) for field in fields) for row in latest}
        if len(distinct) > 1:
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_INDUSTRY_MEMBERSHIP_CONFLICT", "latest effective PIT industry memberships conflict at T",
                context={"symbol": symbol.upper(), "decision_trade_date": decision_trade_date.isoformat(),
                         "latest_in_date": latest_in.isoformat(), "latest_membership_count": len(latest),
                         "distinct_industry_count": len(distinct), "resolution_policy": "LATEST_EFFECTIVE_IN_DATE_V1"},
            )
        selected = latest[0]
        return str(selected.get("l3_code") or selected.get("l2_code") or selected.get("l1_code") or "UNKNOWN_AT_T")


class _SummaryOutcomePage:
    """Already latest-version-selected facts from one native ordered cursor."""

    def __init__(self, resolved_request_hash):
        self.resolved_request_hash = resolved_request_hash
        self.facts = ()

    def list_outcomes_for_summary(self, **_kwargs):
        return self.facts

    def load_run_resolved_request_hash(self, **_kwargs):
        return self.resolved_request_hash


def _compact_db_hash(fields):
    return sha256(orjson.dumps(fields, option=orjson.OPT_SORT_KEYS)).hexdigest()


@lru_cache(maxsize=1024)
def _summary_date(value):
    return date.fromisoformat(value)


@lru_cache(maxsize=1024)
def _summary_timestamp_date(value):
    return datetime.fromisoformat(value).date()


@lru_cache(maxsize=32768)
def _summary_string(value):
    return value


@lru_cache(maxsize=512)
def _summary_reasons(values):
    return values


class CompactCalculation(NamedTuple):
    projection: Projection
    maturity_status: HistoricalRangeOutcomeStatus
    projection_value_decimal: Decimal | None
    observed_holding_trading_days: int | None
    symbol: str | None
    decision_trade_date: date
    canonical_signal_id: str | None
    aggregate: bool
    horizon_trading_days: int
    next_refresh_trade_date: date | None
    reason_codes: tuple[str, ...]

    @classmethod
    def from_payload(cls, raw):
        aggregate = raw.get("calculation_kind") == "AGGREGATE_COHORT"
        if aggregate:
            maturity = HistoricalRangeOutcomeStatus(raw["maturity_status"])
            symbol = signal_id = holding = None
            next_date = raw["next_refresh_trade_date"]
            refresh = _summary_date(next_date) if next_date else None
        else:
            from types import SimpleNamespace
            maturity = map_historical_range_maturity(SimpleNamespace(
                maturity_status=MaturityStatus(raw["maturity_status"]),
                outcome_event_status=OutcomeEventStatus(raw["outcome_event_status"]),
                entry_status=EntryStatus(raw["entry_status"]),
                missing_source_receipt_hash=raw["missing_source_receipt_hash"],
            ))
            owner = raw["owner"]
            symbol = _summary_string(owner["symbol"].upper())
            signal_id = _summary_string(owner.get("canonical_signal_id"))
            holding = raw["observed_holding_trading_days"]
            refresh = _summary_timestamp_date(raw["scheduled_maturity_ts"])
        value = raw["projection_value_decimal"]
        return cls(Projection(raw["projection"]), maturity, Decimal(value) if value is not None else None,
                   holding, symbol, _summary_date(raw["decision_trade_date"]), signal_id, aggregate,
                   raw["horizon_trading_days"], refresh, _summary_reasons(tuple(raw["reason_codes"])))


class CompactOutcome(NamedTuple):
    subject_ref: HistoricalRangeArtifactRefV1
    outcome_artifact_ref: HistoricalRangeArtifactRefV1
    outcome_logical_id: str
    outcome_version: int
    subject_type: Any
    subject_id: str
    projection: Any
    evaluation_window_type: Any
    horizon_trade_days: int
    historical_range_policy_bundle_hash: str
    maturity_status: HistoricalRangeOutcomeStatus
    calculations: tuple[CompactCalculation, ...]
    db_hash: str | None
    outcome_version_id: str
    outcome_content_hash: str


@dataclass(frozen=True, slots=True)
class CompactSubjectIdentity:
    range_run_id: str
    subject_type: Any
    subject_id: str


class CompactSummaryRow(NamedTuple):
    outcome_ref: HistoricalRangeArtifactRefV1
    outcome_logical_id: str
    canonical_signal_id: str
    subject_type: Any
    subject_id: str
    projection_group: Any
    projection: str
    evaluation_window_type: Any
    horizon_trade_days: int
    decision_trade_date: date
    list_version_id: str | None
    symbol: str | None
    strategy_rank: int | None
    maturity_status: Any
    value: Decimal | None
    observed_holding_trading_days: int | None
    episode_closed: bool | None
    industry_at_t: str | None
    market_regime_at_t: str | None


@dataclass(frozen=True, slots=True)
class CompactSummaryOutcomeSet:
    range_run_id: str
    label_as_of_trade_date: date
    resolved_request_hash: str
    rows: tuple[CompactSummaryRow, ...]
    recall_denominator_set: HistoricalRangeRecallDenominatorSetV1


class StreamingSummaryOutcomeSetLoader(PostgresHistoricalRangeSummaryOutcomeSetLoader):
    """Use committed compact proofs, falling back to native archived validation."""

    def __init__(self, *, compact_rows=False, **kwargs):
        super().__init__(**kwargs)
        self._compact_rows = compact_rows

    def _compact_summary_rows(self, fact, range_run_id, policy, context_cache):
        if (fact.subject_type not in policy.subject_types or fact.projection not in policy.projection_groups
                or fact.evaluation_window_type not in policy.evaluation_window_types
                or fact.horizon_trade_days not in policy.horizons
                or fact.historical_range_policy_bundle_hash != policy.outcome_policy_bundle_hash):
            return ()
        first = fact.calculations[0] if fact.calculations else None
        if first is not None and any(item.aggregate != first.aggregate for item in fact.calculations):
            raise HistoricalRangeSummaryError("one outcome artifact cannot mix aggregate and position calculations")
        symbol = first.symbol if first else None
        decision_date = first.decision_trade_date if first and not first.aggregate else None
        signal_id = (first.canonical_signal_id if first else None) or f"range-subject:{fact.subject_type.value}:{fact.subject_id}"
        key = (fact.subject_type, fact.subject_id, fact.subject_ref, symbol, decision_date, signal_id)
        context = context_cache.get(key)
        if context is None:
            identity = CompactSubjectIdentity(range_run_id, fact.subject_type, fact.subject_id)
            context = self._context_provider.load_fields(
                fact=identity, subject_ref=fact.subject_ref, symbol=symbol,
                decision_date=decision_date, canonical_signal_id=signal_id,
            )
            context_cache[key] = context
        return tuple(CompactSummaryRow(
            fact.outcome_artifact_ref, fact.outcome_logical_id, context.canonical_signal_id,
            fact.subject_type, fact.subject_id, fact.projection, calculation.projection.value if calculation else "OUTER_GROUP",
            fact.evaluation_window_type, fact.horizon_trade_days, context.decision_trade_date,
            context.list_version_id, context.symbol, context.strategy_rank,
            calculation.maturity_status if calculation else fact.maturity_status,
            calculation.projection_value_decimal if calculation and calculation.maturity_status in (
                HistoricalRangeOutcomeStatus.COMPLETE, HistoricalRangeOutcomeStatus.TERMINAL) else None,
            calculation.observed_holding_trading_days if calculation else None,
            context.episode_closed, context.industry_at_t, context.market_regime_at_t,
        ) for calculation in (fact.calculations or (None,)))

    def load(self, *, range_run_id, label_as_of_trade_date, policy):
        resolved = self._repository.load_run_resolved_request_hash(range_run_id=range_run_id)
        page = _SummaryOutcomePage(resolved)
        native = PostgresHistoricalRangeSummaryOutcomeSetLoader(
            repository=page, artifact_store=self._artifact_store, context_provider=self._context_provider,
        )
        native._bundle_facts_verified = self._compact_rows
        rows = []
        context_cache = {}
        compact = self._compact_rows and hasattr(self._context_provider, "load_fields")
        options = {"compact": True} if compact else {}
        facts = self._repository.iter_outcomes_for_summary(
            range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date, **options,
        )
        begin_snapshot = getattr(self._context_provider, "begin_regime_snapshot", None)
        finish_snapshot = getattr(self._context_provider, "finish_regime_snapshot", None)
        if begin_snapshot is not None:
            begin_snapshot()
        try:
            while batch := tuple(islice(facts, 256)):
                page.facts = tuple(fact for fact in batch if not isinstance(fact, CompactOutcome))
                for fact in batch:
                    if isinstance(fact, CompactOutcome):
                        rows.extend(self._compact_summary_rows(fact, range_run_id, policy, context_cache))
                if not page.facts:
                    continue
                native_rows = native.load(range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
                                          policy=policy).rows
                if self._compact_rows:
                    rows.extend(CompactSummaryRow(**row.__dict__) for row in native_rows)
                else:
                    rows.extend(native_rows)
                page.facts = ()
        finally:
            facts.close()
            if finish_snapshot is not None:
                finish_snapshot()
        materialized = tuple(rows)
        denominator = (self._denominator_provider.load(range_run_id=range_run_id, rows=materialized, policy=policy)
                       if self._denominator_provider is not None else HistoricalRangeRecallDenominatorSetV1.not_configured())
        outcome_set = CompactSummaryOutcomeSet if self._compact_rows else HistoricalRangeSummaryOutcomeSetV1
        return outcome_set(
            range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
            resolved_request_hash=resolved, rows=materialized, recall_denominator_set=denominator,
        )
