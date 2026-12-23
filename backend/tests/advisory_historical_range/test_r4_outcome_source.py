from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.outcome_source import (
    HistoricalRangeOutcomeSourceError,
    HistoricalRangeSymbolPathRequestV1,
    PostgresHistoricalRangeOutcomeSourceProvider,
    freeze_database_outcome_binding,
)


class _Cursor:
    def __init__(self, rows: tuple[dict[str, object], ...]) -> None:
        self.rows = rows
        self.query = ""

    def __enter__(self) -> "_Cursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, query: str, _params: tuple[object, ...]) -> None:
        self.query = query

    def fetchall(self) -> list[dict[str, object]]:
        return list(self.rows)


class _Connection:
    def __init__(self, rows: tuple[dict[str, object], ...]) -> None:
        self.cursor_instance = _Cursor(rows)

    def __enter__(self) -> "_Connection":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def set_session(self, **_kwargs: object) -> None:
        return None

    def cursor(self, **_kwargs: object) -> _Cursor:
        return self.cursor_instance

    def rollback(self) -> None:
        return None


def _membership(*, l3_code: str, in_date: str = "2026-01-01") -> dict[str, object]:
    return {
        "l1_code": "L1",
        "l1_name": "L1_NAME",
        "l2_code": "L2",
        "l2_name": "L2_NAME",
        "l3_code": l3_code,
        "l3_name": l3_code,
        "in_date": in_date,
        "out_date": None,
    }


def test_industry_at_t_fails_closed_on_conflicting_overlaps() -> None:
    connection = _Connection((_membership(l3_code="L3-A"), _membership(l3_code="L3-B")))
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: connection)

    with pytest.raises(HistoricalRangeOutcomeSourceError) as exc_info:
        provider.load_industry_at_t(symbol="000001.SZ", decision_trade_date=date(2026, 7, 1))

    assert exc_info.value.reason_code == "ADVISORY_HR_OUTCOME_INDUSTRY_MEMBERSHIP_CONFLICT"
    assert "LIMIT 1" not in connection.cursor_instance.query.upper()


def test_industry_at_t_accepts_equivalent_duplicate_memberships_deterministically() -> None:
    first = _membership(l3_code="L3-A", in_date="2026-06-01")
    second = _membership(l3_code="L3-A", in_date="2026-01-01")
    connection = _Connection((first, second))
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: connection)

    industry, evidence_hash = provider.load_industry_at_t(symbol="000001.SZ", decision_trade_date=date(2026, 7, 1))

    assert industry == "L3-A"
    assert evidence_hash == canonical_json_sha256(first)


def test_industry_at_t_returns_typed_unknown_when_no_membership_exists() -> None:
    connection = _Connection(())
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: connection)

    industry, evidence_hash = provider.load_industry_at_t(symbol="000001.SZ", decision_trade_date=date(2026, 7, 1))

    assert industry == "UNKNOWN_AT_T"
    assert evidence_hash == canonical_json_sha256(
        {
            "symbol": "000001.SZ",
            "decision_trade_date": date(2026, 7, 1),
            "industry": "UNKNOWN_AT_T",
        }
    )


def _path_row(*, adjustment_present: bool, limit_present: bool) -> dict[str, object]:
    return {
        "trade_date": date(2026, 7, 1),
        "open_li": 10000,
        "high_li": 10500,
        "low_li": 9500,
        "close_li": 10100,
        "adj_factor": 1 if adjustment_present else None,
        "adjustment_present": adjustment_present,
        "suspended": False,
        "up_limit": 11000 if limit_present else None,
        "down_limit": 9000 if limit_present else None,
        "limit_present": limit_present,
    }


def _path_request(
    provider: PostgresHistoricalRangeOutcomeSourceProvider,
) -> HistoricalRangeSymbolPathRequestV1:
    bundle = provider.resolve_source_revision_bundle(
        symbol="000001.SZ",
        start_trade_date=date(2026, 7, 1),
        end_trade_date=date(2026, 7, 1),
        label_as_of_ts=datetime(2026, 7, 1, 12, tzinfo=UTC),
    )
    return HistoricalRangeSymbolPathRequestV1(
        symbol="000001.SZ",
        start_trade_date=date(2026, 7, 1),
        end_trade_date=date(2026, 7, 1),
        label_as_of_trade_date=date(2026, 7, 1),
        source_available_at=datetime(2026, 7, 1, 12, tzinfo=UTC),
        price_source=bundle.price_source,
        adjustment_source=bundle.adjustment_source,
        tradability_source=bundle.tradability_source,
        expected_source_revision_set_hash=str(bundle.source_revision_set.source_revision_set_hash),
    )


@pytest.mark.parametrize(
    ("adjustment_present", "limit_present"),
    ((False, True), (True, False)),
)
def test_symbol_path_fails_closed_when_adjustment_or_limits_are_missing(
    adjustment_present: bool,
    limit_present: bool,
) -> None:
    connection = _Connection(
        (
            _path_row(
                adjustment_present=adjustment_present,
                limit_present=limit_present,
            ),
        )
    )
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: connection)
    request = _path_request(provider)

    with pytest.raises(HistoricalRangeOutcomeSourceError) as exc_info:
        provider.load_symbol_path(request)

    assert exc_info.value.reason_code == "ADVISORY_HR_OUTCOME_SOURCE_UNAVAILABLE"


def test_operation_scoped_path_cache_reuses_one_label_as_of_query_and_resets() -> None:
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: None)
    calls: list[tuple[date, date]] = []
    rows = (
        {**_path_row(adjustment_present=True, limit_present=True), "trade_date": date(2026, 7, 1)},
        {**_path_row(adjustment_present=True, limit_present=True), "trade_date": date(2026, 7, 2)},
    )

    def load_rows(*, symbol: str, start_trade_date: date, end_trade_date: date):  # type: ignore[no-untyped-def]
        del symbol
        calls.append((start_trade_date, end_trade_date))
        return rows

    provider._load_symbol_rows = load_rows
    provider.begin_operation("a" * 64)
    first = provider._load_symbol_rows_as_of(
        symbol="000001.SZ",
        start_trade_date=date(2026, 7, 1),
        end_trade_date=date(2026, 7, 1),
        label_as_of_trade_date=date(2026, 7, 2),
    )
    second = provider._load_symbol_rows_as_of(
        symbol="000001.SZ",
        start_trade_date=date(2026, 7, 1),
        end_trade_date=date(2026, 7, 2),
        label_as_of_trade_date=date(2026, 7, 2),
    )
    provider.begin_operation("b" * 64)
    provider._load_symbol_rows_as_of(
        symbol="000001.SZ",
        start_trade_date=date(2026, 7, 1),
        end_trade_date=date(2026, 7, 2),
        label_as_of_trade_date=date(2026, 7, 2),
    )

    assert tuple(row["trade_date"] for row in first) == (date(2026, 7, 1),)
    assert tuple(row["trade_date"] for row in second) == (
        date(2026, 7, 1),
        date(2026, 7, 2),
    )
    assert calls == [
        (date(2026, 7, 1), date(2026, 7, 2)),
        (date(2026, 7, 1), date(2026, 7, 2)),
    ]


def _fallback_calendars():
    start, end, label = date(2026, 11, 30), date(2026, 12, 4), date(2026, 12, 18)
    all_days = tuple(start + timedelta(days=i) for i in range((label - start).days + 1))
    calendar_rows = tuple((day, day.weekday() < 5, True) for day in all_days)
    trading_days = tuple(day for day in all_days if day.weekday() < 5)
    batch = {"start_trade_date": start, "end_trade_date": end,
             "ordered_trade_dates_hash": canonical_json_sha256([str(day) for day in trading_days if day <= end])}
    return batch, label, calendar_rows, trading_days


@pytest.mark.parametrize("missing", [None, "calendar", "market", "grid"])
def test_freeze_database_outcome_route_requires_complete_canonical_market_calendar(missing):
    batch, label, calendar_rows, trading_days = _fallback_calendars()
    if missing == "calendar":
        calendar_rows = calendar_rows[:3] + calendar_rows[4:]
    elif missing == "market":
        calendar_rows = calendar_rows[:-1] + ((label, True, False),)
    elif missing == "grid":
        batch["ordered_trade_dates_hash"] = "f" * 64
    connection = _Connection(calendar_rows)
    args = dict(conn_factory=lambda: connection, batch=batch, label_as_of_trade_date=label,
                file_binding={"binding_hash": "a" * 64}, file_calendar=(date(2026, 11, 30),))
    if missing:
        with pytest.raises(HistoricalRangeOutcomeSourceError, match="calendar|market"):
            freeze_database_outcome_binding(**args)
        return
    result = freeze_database_outcome_binding(**args)
    assert result["trading_dates"] == [str(day) for day in trading_days]
    assert result["file_calendar_end"] == "2026-11-30"
    assert result["binding_hash"] == canonical_json_sha256({k: v for k, v in result.items() if k != "binding_hash"})


@pytest.mark.parametrize("missing", [None, "price", "adjustment", "limit", "date", "calendar_drift"])
def test_database_outcome_path_preserves_suspension_and_source_fingerprints(missing):
    batch, label, calendar_rows, trading_days = _fallback_calendars()
    binding = freeze_database_outcome_binding(conn_factory=lambda: _Connection(calendar_rows), batch=batch,
        label_as_of_trade_date=label, file_binding={"binding_hash": "a" * 64}, file_calendar=(date(2026, 11, 30),))
    rows = [{**_path_row(adjustment_present=True, limit_present=True), "trade_date": day} for day in trading_days]
    rows[1].update(suspended=True, open_li=None, high_li=None, low_li=None, close_li=None,
                   adj_factor=None, adjustment_present=False, up_limit=None, down_limit=None, limit_present=False)
    # A later date outside the subject's requested horizon may be absent; it
    # cannot contaminate or invalidate the earlier proven path.
    rows[-1]["open_li"] = None
    if missing == "price":
        rows[2]["open_li"] = None
    elif missing == "adjustment":
        rows[2]["adjustment_present"] = False
    elif missing == "limit":
        rows[2]["limit_present"] = False
    elif missing == "date":
        rows.pop(2)
    elif missing == "calendar_drift":
        calendar_rows = calendar_rows[:2] + ((calendar_rows[2][0], False, True),) + calendar_rows[3:]
    calendar_conn, market_conn = _Connection(calendar_rows), _Connection(tuple(rows))
    connections = iter((calendar_conn, market_conn))
    if missing == "calendar_drift":
        with pytest.raises(HistoricalRangeOutcomeSourceError, match="calendar changed"):
            PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: next(connections), database_source_binding=binding)
        return
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: next(connections), database_source_binding=binding)
    args = dict(symbol="000001.SZ", start_trade_date=batch["start_trade_date"], end_trade_date=batch["end_trade_date"],
                label_as_of_ts=datetime(2026, 12, 18, 23, 59, tzinfo=UTC))
    if missing:
        with pytest.raises(HistoricalRangeOutcomeSourceError, match="missing|calendar"):
            provider.resolve_source_revision_bundle(**args)
        return
    bundle = provider.resolve_source_revision_bundle(**args)
    assert all(member.partition_key["database_source"]["binding_hash"] == binding["binding_hash"]
               for member in bundle.source_revision_set.members)
    assert {member.dataset_name for member in bundle.source_revision_set.members} == {
        "market.kline_daily_raw", "market.adj_factor", "market.suspend_d+market.stk_limit"}
    receipt = provider.load_symbol_path(HistoricalRangeSymbolPathRequestV1(
        symbol=args["symbol"], start_trade_date=args["start_trade_date"], end_trade_date=args["end_trade_date"],
        label_as_of_trade_date=label, source_available_at=args["label_as_of_ts"], price_source=bundle.price_source,
        adjustment_source=bundle.adjustment_source, tradability_source=bundle.tradability_source,
        expected_source_revision_set_hash=bundle.source_revision_set.source_revision_set_hash))
    assert receipt.row_count == 5 and not receipt.missing_trade_dates
    assert receipt.source_revision_set_hash == bundle.source_revision_set.source_revision_set_hash
    assert not receipt.price_path.bars[1].entry_executable
    assert receipt.price_path.bars[-1].trade_date == batch["end_trade_date"]
    assert "market.trading_calendar" in market_conn.cursor_instance.query


def test_database_fallback_refresh_writes_real_outcome_and_summary_artifacts(tmp_path):
    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
    from backend.services.advisory_historical_range.models import (
        HistoricalRangeOutcomeRefreshRequestV1, HistoricalRangeOutcomeWorkItemV1, HistoricalRangeSummaryPolicyV1,
    )
    from backend.services.advisory_historical_range.outcome_evaluator import PostgresHistoricalRangeOutcomeEvaluator
    from backend.services.advisory_historical_range.outcome_service import HistoricalRangeOutcomeApplicationService
    from backend.services.advisory_historical_range.summary_service import (
        HistoricalRangeSummaryCoordinatorService, PostgresHistoricalRangeSummaryOutcomeSetLoader,
    )
    from backend.services.advisory_phase1.label_policy import Projection
    from backend.tests.advisory_historical_range.test_r4_outcome_service import _Planner, _Repository, _request_contract, _work_item
    from backend.tests.advisory_historical_range.test_r4_summary_service import _ContextProvider, _SummaryRepository
    from backend.tests.advisory_phase1.test_outcome_engine import _request

    start, end, label = date(2026, 7, 3), date(2026, 7, 7), date(2026, 7, 10)
    calendar = tuple((day, day.weekday() < 5, True) for day in
                     (start + timedelta(days=i) for i in range((label - start).days + 1)))
    days = [row[0] for row in calendar if row[1]]
    binding = freeze_database_outcome_binding(conn_factory=lambda: _Connection(calendar),
        batch={"start_trade_date": start, "end_trade_date": end,
               "ordered_trade_dates_hash": canonical_json_sha256([str(day) for day in days if day <= end])},
        label_as_of_trade_date=label, file_binding={"binding_hash": "a" * 64}, file_calendar=(start,))
    rows = tuple({**_path_row(adjustment_present=True, limit_present=True), "trade_date": day} for day in days)
    connections = iter((_Connection(calendar), _Connection(rows)))
    provider = PostgresHistoricalRangeOutcomeSourceProvider(conn_factory=lambda: next(connections), database_source_binding=binding)
    as_of = datetime(2026, 7, 10, 23, 59, tzinfo=UTC)
    bundle = provider.resolve_source_revision_bundle(symbol="000001.SZ", start_trade_date=start,
                                                       end_trade_date=end, label_as_of_ts=as_of)
    item = HistoricalRangeOutcomeWorkItemV1.model_validate({
        **_work_item().model_dump(mode="python", exclude={"outcome_logical_id", "outcome_input_hash"}),
        "intended_entry_trade_date": date(2026, 7, 6), "earliest_sell_trade_date": end,
        "exit_trade_date": end, "source_revision_set_hash": bundle.source_revision_set.source_revision_set_hash,
    })
    request = HistoricalRangeOutcomeRefreshRequestV1.model_validate({
        **_request_contract().model_dump(mode="python", exclude={"request_hash"}),
        "policy_bundle_hash": item.policy_bundle_hash, "policy_bundle_ref": item.policy_bundle_ref,
        "database_source_binding": binding,
    })

    class Inputs:
        def source_request(self, work_item):
            return HistoricalRangeSymbolPathRequestV1(symbol="000001.SZ", start_trade_date=start, end_trade_date=end,
                label_as_of_trade_date=label, source_available_at=as_of, price_source=bundle.price_source,
                adjustment_source=bundle.adjustment_source, tradability_source=bundle.tradability_source,
                expected_source_revision_set_hash=work_item.source_revision_set_hash)

        def calculation_requests(self, work_item, source):
            original = _request(Projection.RETURN_GROSS)
            return {Projection.RETURN_GROSS: type(original).model_validate({**original.model_dump(mode="python"),
                "label_as_of_ts": as_of, "label_source_revision_set": bundle.source_revision_set,
                "price_path": source.price_path})}

        def timeline(self, work_item):
            return (start, date(2026, 7, 6), end, end)

    class Repository(_Repository):
        def list_outcomes_for_summary(self, **kwargs):
            return tuple(self.outcomes.values())

        def load_run_resolved_request_hash(self, **kwargs):
            return "f" * 64

    repo, summaries = Repository(), _SummaryRepository()
    store = HistoricalRangeArtifactStore(root=tmp_path / "artifacts")
    policy = HistoricalRangeSummaryPolicyV1(subject_types=(item.subject_type,), projection_groups=(item.projection,),
        evaluation_window_types=(item.evaluation_window_type,), horizons=(1,), outcome_policy_bundle_hash=item.policy_bundle_hash)
    coordinator = HistoricalRangeSummaryCoordinatorService(repository=summaries, artifact_store=store,
        outcome_set_loader=PostgresHistoricalRangeSummaryOutcomeSetLoader(repository=repo, artifact_store=store,
            context_provider=_ContextProvider()), policy=policy, label_as_of_trade_date=label, producer_code_hash="f" * 64)
    service = HistoricalRangeOutcomeApplicationService(repository=repo, artifact_store=store,
        planner=_Planner(item), evaluator=PostgresHistoricalRangeOutcomeEvaluator(source_provider=provider, input_factory=Inputs()),
        summary_coordinator=coordinator)
    receipt, ref = service.refresh_until_stable_boundary(request=request, resolved_request_hash="f" * 64, worker_id="test")
    assert receipt.status == "COMPLETED" and receipt.processed_count == 1
    assert len(receipt.outcome_refs) == len(receipt.summary_refs) == len(summaries.summaries) == 1
    assert store.load(ref).payload["summary_refs"]
    assert summaries.summaries[0].summary_artifact_ref == receipt.summary_refs[0]


def test_benchmark_window_binds_market_revision_and_native_result():
    from datetime import UTC, datetime
    from decimal import Decimal
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.models import HistoricalRangeArtifactRefV1
    from backend.services.advisory_historical_range.outcome_benchmark import (
        BenchmarkWindow, FrozenBenchmarkResult, bind_benchmark_source,
    )
    from backend.services.advisory_historical_range.outcome_projection import HistoricalRangeBatchValuationCore
    from backend.services.advisory_phase1.outcome_engine import OutcomeEngine
    from backend.services.advisory_phase1.label_policy import Projection
    from backend.tests.advisory_phase1.test_outcome_engine import _request, _benchmark
    from backend.services.advisory_historical_range.outcome_source import HistoricalRangeOutcomeSourceProvider

    row = _path_row(adjustment_present=True, limit_present=True)
    class Source(HistoricalRangeOutcomeSourceProvider):
        def _load_symbol_rows(self, **kwargs):
            return (row,)
        def _trading_dates(self, *args):
            return (row["trade_date"],)
    provider = Source()
    label = datetime(2026, 7, 21, 23, 59, 59, tzinfo=UTC)
    args = dict(symbol="000001.SZ",start_trade_date=row["trade_date"],end_trade_date=row["trade_date"],label_as_of_ts=label)
    legacy = provider.resolve_source_revision_bundle(**args)
    compact = provider.resolve_compact_source_revision_bundle(**args)
    expected = OutcomeEngine().calculate(_request(Projection.RETURN_NET_EXCESS, benchmark=_benchmark()))
    ref = HistoricalRangeArtifactRefV1(artifact_kind="REQUEST", relative_path="requests/"+"a"*64+".json",
        producer_contract_version="benchmark_test",payload_schema_version="advisory_hr_benchmark_windows_v1",semantic_content_hash="a"*64,
        file_sha256="b"*64,payload_sha256="c"*64)
    window = BenchmarkWindow(date(2026,7,1),date(2026,7,2),date(2026,7,3))
    frozen = FrozenBenchmarkResult(ref,"d"*64,window,expected.benchmark_net_total_return,
                                   expected.benchmark_gross_total_return,label,None)
    native, benchmark = bind_benchmark_source(legacy, frozen)
    updated, compact_benchmark = bind_benchmark_source(compact, frozen)
    assert native.source_revision_set.source_revision_set_hash == updated.source_revision_set.source_revision_set_hash
    assert native.source_revision_set.source_revision_set_hash != legacy.source_revision_set.source_revision_set_hash
    assert benchmark == compact_benchmark and benchmark.source.partition_content_hash == frozen.window_hash
    net, gross, closed = HistoricalRangeBatchValuationCore()._benchmark_returns(
        SimpleNamespace(benchmark=benchmark),window.entry,window.exit)
    assert (net, gross, closed) == (expected.benchmark_net_total_return, expected.benchmark_gross_total_return, label)
    assert net is not None and isinstance(net,Decimal)
    other = FrozenBenchmarkResult(ref,"e"*64,window,frozen.net_return,frozen.gross_return,label,None)
    changed, _ = bind_benchmark_source(compact,other)
    assert changed.source_revision_set.source_revision_set_hash != updated.source_revision_set.source_revision_set_hash


@pytest.mark.parametrize("notional,entry_executable", [(1000, True), (50, True), (1000, False)])
def test_compact_benchmark_uses_exact_native_cashflow(notional, entry_executable):
    from decimal import Decimal
    from backend.services.advisory_historical_range.outcome_benchmark import BenchmarkValuationCore
    from backend.services.advisory_phase1.outcome_engine import PositionPathValuationCore
    from backend.services.advisory_phase1.label_policy import Projection
    from backend.tests.advisory_phase1.test_outcome_engine import _request, _benchmark, _path, _policies

    request = _request(Projection.RETURN_NET_EXCESS, benchmark=_benchmark(_path(entry_executable=entry_executable)),
                       policies=_policies(benchmark_notional=Decimal(notional)))
    _, entry, _, exit_date = request.policies.calendar.timeline(decision_date=request.owner.decision_as_of_trade_date,
                                                              horizon_trading_days=request.horizon_trading_days)
    native = PositionPathValuationCore()._benchmark_returns(request, entry, exit_date)
    optimized = BenchmarkValuationCore()._benchmark_returns(request, entry, exit_date)
    assert optimized == native
