"""Operation-local transport optimizations for the unchanged R4 outcome semantics."""
from bisect import bisect_left, bisect_right
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from itertools import islice
import psycopg2.extras

from .canonical import canonical_json_sha256
from .models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType,
    HistoricalRangeOutcomeSubjectType,
    derive_outcome_logical_id,
)
from .outcome_file_inputs import HistoricalRangeOutcomeReadCache
from .outcome_source import (
    HistoricalRangeOutcomeSourceError,
    PostgresHistoricalRangeOutcomeSourceProvider,
)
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
        self._path_cache = OrderedDict()

    def begin_operation(self, request_hash):
        if request_hash != self._active_operation_hash:
            self._symbol_paths.clear()
            self._bundle_cache.clear()
            self._path_cache.clear()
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
                paths[symbol] = (tuple(row[0] for row in rows), rows)
        self._symbol_paths = paths

    def _load_symbol_rows_as_of(self, *, symbol, start_trade_date, end_trade_date, label_as_of_trade_date):
        if (label_as_of_trade_date != self._bound_end or start_trade_date < self._bound_start
                or end_trade_date > label_as_of_trade_date):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE", "DB path exceeds registered outcome window",
            )
        if symbol.upper() not in self._symbol_paths:
            raise ValueError("outcome symbol is outside the preloaded frozen roster")
        dates, values = self._symbol_paths[symbol.upper()]
        start = bisect_left(dates, start_trade_date)
        end = bisect_right(dates, end_trade_date)
        if dates[start:end] != self._trading_dates(start_trade_date, end_trade_date):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE", "DB symbol calendar is incomplete or duplicated",
            )
        rows = tuple(dict(zip(_PATH_COLUMNS, row, strict=True)) for row in values[start:end])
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

    def resolve_source_revision_bundle(self, *, symbol, start_trade_date, end_trade_date, label_as_of_ts):
        key = (symbol.upper(), start_trade_date, end_trade_date, label_as_of_ts)
        if key not in self._bundle_cache:
            self._bundle_cache[key] = super().resolve_source_revision_bundle(
                symbol=symbol, start_trade_date=start_trade_date, end_trade_date=end_trade_date,
                label_as_of_ts=label_as_of_ts,
            )
            if len(self._bundle_cache) > 4096:
                self._bundle_cache.popitem(last=False)
        self._bundle_cache.move_to_end(key)
        return self._bundle_cache[key]

    def load_symbol_path(self, request):
        # Both outer projections may consume the very same frozen bars and
        # source bindings. Preserve the native path validation on the first
        # read and reuse it only for the complete typed request identity.
        key = canonical_json_sha256(request.model_dump(mode="json"))
        if key not in self._path_cache:
            self._path_cache[key] = super().load_symbol_path(request)
            if len(self._path_cache) > 512:
                self._path_cache.popitem(last=False)
        self._path_cache.move_to_end(key)
        return self._path_cache[key]


class BatchedOutcomeSeedProvider:
    """Load latest facts once per native subject page before planning its items."""

    def __init__(self, repository):
        self._repository = repository
        self._latest = {}
        self._request_hash = None

    def list_subject_seeds(self, *, request, after_key, limit):
        seeds = self._repository.list_subject_seeds(request=request, after_key=after_key, limit=limit)
        if self._request_hash != request.request_hash or not request.requested_outcome_logical_ids:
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


@dataclass(frozen=True)
class VerifiedUpstreamHeader:
    artifact_kind: HistoricalRangeArtifactKind
    resolved_request_hash: str
    range_run_id: str | None
    day_run_id: str | None
    payload_schema_version: str
    upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]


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

    def load_upstream_header(self, ref):
        if ref.artifact_kind is HistoricalRangeArtifactKind.DAY_RECEIPT:
            return self.load_readonly(ref)
        key = canonical_json_sha256(ref.model_dump(mode="json"))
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

    def remember_typed_root(self, ref):
        path = (self.root / ref.relative_path).resolve(strict=True)
        self._typed_roots[ref] = self._file_stamp(path)
        self._typed_roots.move_to_end(ref)
        if len(self._typed_roots) > 150_000:
            self._typed_roots.popitem(last=False)

    def verified_typed_root(self, ref):
        stamp = self._typed_roots.get(ref)
        if stamp is None:
            return False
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
                """, (self._range_run_ids,) * 4)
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


class StreamingSummaryOutcomeSetLoader(PostgresHistoricalRangeSummaryOutcomeSetLoader):
    """Reuse the native row conversion, releasing full outcome facts per page."""

    def load(self, *, range_run_id, label_as_of_trade_date, policy):
        resolved = self._repository.load_run_resolved_request_hash(range_run_id=range_run_id)
        page = _SummaryOutcomePage(resolved)
        native = PostgresHistoricalRangeSummaryOutcomeSetLoader(
            repository=page, artifact_store=self._artifact_store, context_provider=self._context_provider,
        )
        rows = []
        facts = self._repository.iter_outcomes_for_summary(
            range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
        )
        try:
            while batch := tuple(islice(facts, 256)):
                page.facts = batch
                rows.extend(native.load(range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
                                        policy=policy).rows)
                page.facts = ()
        finally:
            facts.close()
        materialized = tuple(rows)
        denominator = (self._denominator_provider.load(range_run_id=range_run_id, rows=materialized, policy=policy)
                       if self._denominator_provider is not None else HistoricalRangeRecallDenominatorSetV1.not_configured())
        return HistoricalRangeSummaryOutcomeSetV1(
            range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
            resolved_request_hash=resolved, rows=materialized, recall_denominator_set=denominator,
        )
