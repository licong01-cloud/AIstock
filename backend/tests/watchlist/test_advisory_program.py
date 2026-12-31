from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
import inspect
import logging

import pytest

from backend.services.advisory_program import (
    ACTION_ENTER,
    ACTION_EXIT,
    ACTION_HOLD,
    EXIT_ALPHA_RANK_DROP,
    EXIT_REPLACEMENT_BUDGET,
    EXIT_STOP_LOSS,
    EXIT_STOP_LOSS_DEFERRED_T1,
    EXIT_TIME_STOP,
    PACKAGE_MODE_SINGLE,
    PRICE_BASIS_NEXT_OPEN,
    REASON_ADVISORY_EXIT_OBSERVATION_DEPTH_INSUFFICIENT,
    REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED,
    AdvisoryMarketMark,
    AdvisoryProgramService,
    InMemoryAdvisoryProgramRepository,
    normalize_advisory_review_policy,
)
from backend.services.selection_center.models import SelectionCandidate, SelectionMode, SelectionRun, SelectionRunStatus
from backend.services.trading_core.errors import DataUnavailableError, UnsupportedFeatureError


class InMemorySymbolNames:
    def resolve(self, symbols) -> dict[str, str]:
        return {}


class FakeTradingCalendar:
    def __init__(self, trading_days: list[date]) -> None:
        self.trading_days = trading_days
        self.requests: list[tuple[date, date]] = []

    def list_trading_days(self, start_date: date, end_date: date) -> list[date]:
        self.requests.append((start_date, end_date))
        return [day for day in self.trading_days if start_date <= day <= end_date]

    def next_trading_day(self, anchor_date: date, *, inclusive: bool = False) -> date:
        start = anchor_date if inclusive else anchor_date + timedelta(days=1)
        eligible = [day for day in self.trading_days if day >= start]
        return eligible[0] if eligible else start


def _calendar_days(start_date: date, end_date: date) -> list[date]:
    current = start_date
    days: list[date] = []
    while current <= end_date:
        days.append(current)
        current += timedelta(days=1)
    return days


def _offline_service(**kwargs) -> AdvisoryProgramService:
    return AdvisoryProgramService(symbol_name_resolver=InMemorySymbolNames(), **kwargs)


def _service() -> tuple[AdvisoryProgramService, InMemoryAdvisoryProgramRepository]:
    repo = InMemoryAdvisoryProgramRepository()
    return _offline_service(repository=repo, selection_service=None, calendar_provider=FakeTradingCalendar([])), repo


def test_canonical_review_policy_normalizes_empty_and_partial_inputs() -> None:
    empty = normalize_advisory_review_policy({}, target_count=5)
    partial = normalize_advisory_review_policy(
        {"daily_replacement_budget": 2, "take_profit_mode": "fixed"},
        target_count=20,
    )

    assert empty == {
        "rank_enter_threshold": 5,
        "rank_exit_threshold": 10,
        "rank_exit_confirm_days": 2,
        "daily_replacement_budget": 5,
        "stop_loss_bps": 800,
        "take_profit_bps": 1800,
        "trailing_stop_bps": 700,
        "time_stop_days": 20,
        "take_profit_mode": "trailing",
    }
    assert partial["rank_enter_threshold"] == 20
    assert partial["rank_exit_threshold"] == 40
    assert partial["daily_replacement_budget"] == 2
    assert partial["take_profit_mode"] == "fixed"


def _program(service: AdvisoryProgramService, *, target_count: int = 2, **policy_overrides):
    return service.create_program(
        program_name="Top advisory",
        package_mode=PACKAGE_MODE_SINGLE,
        package_ids=["pkg_a"],
        target_count=target_count,
        status="ENABLED",
        review_policy={
            "rank_enter_threshold": target_count,
            "rank_exit_threshold": target_count * 2,
            "rank_exit_confirm_days": 2,
            "daily_replacement_budget": 1,
            "stop_loss_bps": 800,
            "take_profit_bps": 1800,
            "trailing_stop_bps": 600,
            "time_stop_days": 20,
            **policy_overrides,
        },
    )


def _candidate(symbol: str, rank: int, price: float, *, score: float = 1.0) -> dict:
    return {
        "symbol": symbol,
        "rank": rank,
        "score": score,
        "reference_price": price,
        "next_open_executable": price,
        "component_scores": {"package_ranks": {"pkg_a": rank}},
    }


def test_advisory_program_accepts_one_native_package_and_retires_manual_multi_package() -> None:
    service, _repo = _service()

    single = service.create_program(
        program_name="Single",
        package_mode=PACKAGE_MODE_SINGLE,
        package_ids=["pkg_a"],
    )
    assert single.fusion_policy_sha256 is None

    updated = service.update_program(single.program_id, {"target_count": 30})
    assert updated.version == single.version + 1

    cloned = service.clone_program(single.program_id, program_name="Single copy")
    assert cloned.program_id != single.program_id
    assert cloned.status == "DRAFT"
    assert cloned.package_ids == single.package_ids

    with pytest.raises(UnsupportedFeatureError) as excinfo:
        service.create_program(program_name="bad", package_mode=PACKAGE_MODE_SINGLE, package_ids=["pkg_a", "pkg_b"])
    assert excinfo.value.context["reason_code"] == REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED
    with pytest.raises(UnsupportedFeatureError) as excinfo:
        service.create_program(program_name="future", package_mode="sleeve_mode_future", package_ids=["pkg_a", "pkg_b"])
    assert excinfo.value.context["reason_code"] == REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED


def test_historical_manual_multi_package_remains_readable_but_all_continuation_paths_are_retired() -> None:
    service, repo = _service()
    original = service.create_program(
        program_name="Historical manual multi",
        package_mode=PACKAGE_MODE_SINGLE,
        package_ids=["pkg_a"],
        status="PAUSED",
    )
    legacy = replace(
        original,
        package_mode="weighted_rank_fusion",
        package_ids=["pkg_a", "pkg_b"],
        package_weights={"pkg_a": 0.6, "pkg_b": 0.4},
        fusion_method="weighted_rank_fusion",
    )
    repo.update_program(legacy)
    repo.binding_versions = [
        replace(
            binding,
            package_mode="weighted_rank_fusion",
            package_ids=["pkg_a", "pkg_b"],
            package_weights={"pkg_a": 0.6, "pkg_b": 0.4},
            fusion_method="weighted_rank_fusion",
        )
        for binding in repo.binding_versions
    ]

    assert service.get_program(legacy.program_id).package_ids == ["pkg_a", "pkg_b"]
    assert service.list_programs()[0].program_id == legacy.program_id

    operations = [
        lambda: service.update_program(legacy.program_id, {"target_count": 30}),
        lambda: service.change_status(legacy.program_id, "ENABLED"),
        lambda: service.clone_program(legacy.program_id),
        lambda: service.run_review(
            legacy.program_id,
            trade_date=date(2026, 6, 1),
            candidates=[_candidate("000001.SZ", 1, 10.0)],
            preview=True,
        ),
        lambda: service.run_review_from_selection(
            legacy.program_id,
            trade_date=date(2026, 6, 1),
            preview=True,
        ),
        lambda: service.run_replay(
            legacy.program_id,
            start_date=date(2026, 6, 1),
            end_date=date(2026, 6, 1),
            candidates_by_date={"2026-06-01": [_candidate("000001.SZ", 1, 10.0)]},
            market_by_date={},
        ),
        lambda: service.apply_binding(
            legacy.program_id,
            binding={
                "package_mode": "union",
                "package_ids": ["pkg_a", "pkg_b"],
                "package_weights": {"pkg_a": 1.0, "pkg_b": 1.0},
                "target_count": 20,
            },
            activation_reason="must be rejected",
        ),
    ]
    for operation in operations:
        with pytest.raises(UnsupportedFeatureError) as excinfo:
            operation()
        assert excinfo.value.context["reason_code"] == REASON_ADVISORY_MANUAL_MULTI_PACKAGE_DEPRECATED


def test_advisory_list_items_show_stock_name_and_effective_date_uses_candidate_data_day_next_trading_day() -> None:
    trading_days = [date(2026, 6, 5), date(2026, 6, 8), date(2026, 6, 9)]
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=None,
        calendar_provider=FakeTradingCalendar(trading_days),
    )
    program = _program(service, target_count=1)

    result = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 8),
        candidates=[
            {
                "symbol": "000001.SZ",
                "stock_name": "平安银行",
                "rank": 1,
                "score": 0.9,
                "reference_price": 10,
                "next_open_executable": 10,
                "selection_entry_price_time": "2026-06-05",
            }
        ],
        preview=False,
    )

    assert result.active_pool[0].stock_name == "平安银行"
    assert result.active_pool[0].effective_entry_date == date(2026, 6, 8)
    assert result.list_items[0].stock_name == "平安银行"
    assert result.list_items[0].effective_trade_date == date(2026, 6, 8)
    detail = service.recommendation_list_version_detail(result.list_version_id or "")
    assert detail["items"][0]["stock_name"] == "平安银行"
    assert detail["items"][0]["symbol_name"] == "平安银行"


def test_top20_review_merges_active_pool_hysteresis_and_budget() -> None:
    service, _repo = _service()
    program = _program(service, target_count=2)

    first = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[_candidate("000001.SZ", 1, 10), _candidate("000002.SZ", 2, 20)],
        preview=False,
    )
    assert [row.symbol for row in first.active_pool] == ["000001.SZ", "000002.SZ"]
    assert [row.action for row in first.decisions] == [ACTION_ENTER, ACTION_ENTER]

    second = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[
            _candidate("000001.SZ", 5, 10),
            _candidate("000002.SZ", 5, 21),
            _candidate("000003.SZ", 1, 30),
        ],
        preview=False,
    )
    assert {row.symbol for row in second.active_pool if row.status == "ACTIVE"} == {"000001.SZ", "000002.SZ"}
    assert any(row.reason_code == ACTION_HOLD or row.reason_code == "NONE" for row in second.decisions)

    third = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 3),
        candidates=[
            _candidate("000001.SZ", 5, 10),
            _candidate("000002.SZ", 6, 21),
            _candidate("000003.SZ", 1, 30),
            _candidate("000004.SZ", 2, 40),
        ],
        preview=False,
    )
    exited = [row for row in third.active_pool if row.status == "EXITED"]
    assert len([row for row in exited if row.exit_reason == EXIT_ALPHA_RANK_DROP]) == 1
    assert len([row for row in third.active_pool if row.status == "ACTIVE" and row.symbol in {"000003.SZ", "000004.SZ"}]) == 1
    assert any(decision.reason_code == EXIT_REPLACEMENT_BUDGET for decision in third.decisions)


def test_stop_loss_take_profit_time_stop_and_metrics() -> None:
    service, _repo = _service()
    program = _program(service, target_count=1, take_profit_bps=1000, trailing_stop_bps=300, time_stop_days=5)

    service.run_review(program.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000001.SZ", 1, 10)], preview=False)
    stopped = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[_candidate("000001.SZ", 1, 9.0)],
        market_by_symbol={"000001.SZ": {"next_open_executable": 9.0, "mark_price": 9.0}},
        preview=False,
    )
    assert any(row.exit_reason == EXIT_STOP_LOSS for row in stopped.active_pool)
    assert stopped.metrics["stop_loss_count"] == 1

    second = _program(service, target_count=1, take_profit_bps=1000, trailing_stop_bps=300, time_stop_days=5)
    service.run_review(second.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000002.SZ", 1, 10)], preview=False)
    service.run_review(
        second.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[_candidate("000002.SZ", 1, 12.0)],
        market_by_symbol={"000002.SZ": {"next_open_executable": 12.0, "mark_price": 12.0}},
        preview=False,
    )
    taken = service.run_review(
        second.program_id,
        trade_date=date(2026, 6, 3),
        candidates=[_candidate("000002.SZ", 1, 11.4)],
        market_by_symbol={"000002.SZ": {"next_open_executable": 11.4, "mark_price": 11.4}},
        preview=False,
    )
    assert taken.metrics["take_profit_count"] == 1
    assert taken.metrics["win_rate"] == 1.0

    third = _program(service, target_count=1, time_stop_days=1)
    # Time-stop liquidation belongs to the sealed legacy recommendation policy.
    # Current signal policy intentionally retains the holding and emits review due.
    legacy = replace(third, recommendation_policy_version="advisory_recommendation_legacy_v1")
    service.run_review(third.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000003.SZ", 1, 10)],
                       program_override=legacy, preview=False)
    timed = service.run_review(
        third.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[_candidate("000003.SZ", 1, 10.2)],
        market_by_symbol={"000003.SZ": {"next_open_executable": 10.2, "mark_price": 10.2}},
        program_override=legacy,
        preview=False,
    )
    assert any(row.exit_reason == EXIT_TIME_STOP for row in timed.active_pool)


def test_next_open_basis_does_not_fallback_to_reference_or_mark_price() -> None:
    service, _repo = _service()
    program = _program(service, target_count=1)

    result = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[{"symbol": "000001.SZ", "rank": 1, "reference_price": 10}],
        market_by_symbol={"000001.SZ": {"mark_price": 10}},
        program_override=replace(program, recommendation_policy_version="advisory_recommendation_legacy_v1"),
        preview=False,
    )

    assert result.review_status == "WAITING_DATA"
    assert result.active_pool == []
    assert result.decisions[0].reason_code == "MISSING_ENTRY_PRICE"


def test_same_day_stop_loss_is_deferred_until_effective_t1_entry() -> None:
    service, _repo = _service()
    program = _program(service, target_count=1, stop_loss_bps=500)

    service.run_review(program.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000001.SZ", 1, 10)], preview=False)
    result = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[_candidate("000001.SZ", 1, 9.0)],
        market_by_symbol={"000001.SZ": {"next_open_executable": 9.0}},
        preview=True,
    )

    episode = result.active_pool[0]
    assert episode.status == "ACTIVE"
    assert episode.exit_reason is None
    assert episode.return_bps is None
    assert result.decisions[0].reason_code == EXIT_STOP_LOSS_DEFERRED_T1


def test_multi_program_isolation_leaderboard_and_no_sample_fields() -> None:
    service, _repo = _service()
    strong = _program(service, target_count=1)
    weak = service.create_program(
        program_name="Single weak",
        package_mode=PACKAGE_MODE_SINGLE,
        package_ids=["pkg_b"],
        target_count=1,
        status="ENABLED",
        review_policy={"take_profit_mode": "fixed", "take_profit_bps": 500, "daily_replacement_budget": 1},
    )

    service.run_review(strong.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000001.SZ", 1, 10)], preview=False)
    service.run_review(strong.program_id, trade_date=date(2026, 6, 2), candidates=[_candidate("000001.SZ", 1, 11)], preview=False)
    service.run_review(weak.program_id, trade_date=date(2026, 6, 1), candidates=[_candidate("000001.SZ", 1, 20)], preview=False)

    assert {row["symbol"] for row in service.active_pool(strong.program_id)} == {"000001.SZ"}
    assert {row["symbol"] for row in service.active_pool(weak.program_id)} == {"000001.SZ"}

    board = service.leaderboard(sort_by="win_rate")
    assert {row["program_id"] for row in board} == {strong.program_id, weak.program_id}
    assert "last_review_status" in board[0]
    assert "eligible_episode_count" not in board[0]
    assert "data_excluded_count" not in board[0]


def test_leaderboard_marks_open_active_episodes_from_latest_market_data() -> None:
    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, _sql, _params):
            return None

        def fetchall(self):
            return rows

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self, **_kwargs):
            return FakeCursor()

    service, repo = _service()
    program = _program(service, target_count=2, take_profit_bps=500, take_profit_mode="fixed")

    initial = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[
            _candidate("000001.SZ", 1, 10.0),
            _candidate("000002.SZ", 2, 20.0),
        ],
        preview=False,
    )
    episode_ids = {row.symbol: row.episode_id for row in initial.active_pool}
    rows = [
        {
            "episode_id": episode_ids["000001.SZ"],
            "symbol": "000001.SZ",
            "trade_date": date(2026, 6, 2),
            "mark_price": 11.0,
            "max_price": 11.0,
            "min_price": 10.5,
            "observation_count": 2,
        },
        {
            "episode_id": episode_ids["000002.SZ"],
            "symbol": "000002.SZ",
            "trade_date": date(2026, 6, 2),
            "mark_price": 18.0,
            "max_price": 20.0,
            "min_price": 18.0,
            "observation_count": 2,
        },
    ]
    repo._conn_factory = lambda: FakeConnection()

    metrics = service.program_metrics(program.program_id)
    board_row = next(row for row in service.leaderboard(sort_by="win_rate") if row["program_id"] == program.program_id)
    active_rows = {row["symbol"]: row for row in service.active_pool(program.program_id)}
    return_rows = {row["symbol"]: row for row in service.return_history(program.program_id)}

    assert metrics["take_profit_count"] == 0
    assert metrics["stop_loss_count"] == 0
    assert metrics["win_rate"] is None
    assert metrics["avg_return_bps"] is None
    assert metrics["median_return_bps"] is None
    assert metrics["max_drawdown_bps"] is None
    assert metrics["avg_holding_days"] is None
    assert metrics["unrealized"]["gross"]["win_rate"] == 0.5
    assert metrics["unrealized"]["gross"]["avg_return_bps"] == pytest.approx(0.0)
    assert metrics["metric_status"] == "UNREALIZED_ONLY"
    assert metrics["metric_evaluable_count"] == 0
    assert metrics["open_mark_count"] == 2
    assert metrics["missing_open_mark_count"] == 0
    assert metrics["metric_mark_trade_date"] == "2026-06-02"
    assert board_row["take_profit_count"] == 0
    assert board_row["stop_loss_count"] == 0
    assert board_row["win_rate"] is None
    assert board_row["metric_status"] == "UNREALIZED_ONLY"
    assert active_rows["000001.SZ"]["return_bps"] == pytest.approx(1000.0)
    assert active_rows["000001.SZ"]["win_rate_inclusion_status"] == "OPEN_MARK_TO_MARKET"
    assert return_rows["000002.SZ"]["still_active_mark_price"] == 18.0


def test_replay_uses_default_next_open_entry_basis_and_records_win_rate() -> None:
    repo = InMemoryAdvisoryProgramRepository()
    service = _offline_service(
        repository=repo,
        selection_service=None,
        calendar_provider=FakeTradingCalendar(_calendar_days(date(2026, 6, 1), date(2026, 6, 2))),
    )
    program = _program(service, target_count=1)

    replay = service.run_replay(
        program.program_id,
        start_date=date(2026, 6, 1),
        end_date=date(2026, 6, 2),
        candidates_by_date={
            "2026-06-01": [_candidate("000001.SZ", 1, 10)],
            "2026-06-02": [_candidate("000001.SZ", 1, 11)],
        },
        market_by_date={
            "2026-06-01": {"000001.SZ": {"next_open_executable": 10}},
            "2026-06-02": {"000001.SZ": {"next_open_executable": 11, "mark_price": 11}},
        },
    )

    episode = replay["episodes"][0]
    assert episode["entry_price_basis"] == PRICE_BASIS_NEXT_OPEN
    assert episode["effective_entry_date"] == "2026-06-02"
    assert episode["return_bps"] == pytest.approx(1000.0)  # holding mark, not a settled exit
    assert replay["summary"]["win_rate"] is None
    assert replay["summary"]["avg_return_bps"] is None
    assert replay["summary"]["metric_evaluable_count"] == 0


def test_replay_can_run_real_selection_service_when_fixture_candidates_are_absent() -> None:
    class FakeSelectionService:
        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config):
            assert mode == SelectionMode.SINGLE_PACKAGE
            assert data_source == "DB_HISTORICAL"
            price = 10.0 if trade_date == date(2026, 6, 1) else 11.0
            return SelectionRun(
                mode=mode,
                trade_date=trade_date,
                data_source=data_source,
                package_ids=list(package_ids),
                runtime_config=dict(runtime_config),
                status=SelectionRunStatus.SUCCEEDED,
                aggregate_results=[
                    SelectionCandidate(
                        symbol="000001.SZ",
                        rank=1,
                        score=0.9,
                        selection_entry_price=price,
                        reference_price=price,
                    )
                ],
            )

    repo = InMemoryAdvisoryProgramRepository()
    service = _offline_service(
        repository=repo,
        selection_service=FakeSelectionService(),
        calendar_provider=FakeTradingCalendar(_calendar_days(date(2026, 6, 1), date(2026, 6, 2))),
    )
    program = _program(service, target_count=1)

    replay = service.run_replay(
        program.program_id,
        start_date=date(2026, 6, 1),
        end_date=date(2026, 6, 2),
        candidates_by_date={},
        market_by_date={},
    )

    assert len(replay["daily_reviews"]) == 2
    assert replay["summary"]["win_rate"] is None
    assert replay["summary"]["settled"]["gross"]["sample_count"] == 0


def test_replay_hydrates_missing_active_market_marks_like_daily_review(monkeypatch) -> None:
    days = _calendar_days(date(2026, 6, 1), date(2026, 6, 2))
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=None,
        calendar_provider=FakeTradingCalendar(days),
    )
    program = _program(service, target_count=1)
    calls: list[tuple[list[str], date]] = []

    def load_marks(symbols: list[str], *, trade_date: date) -> dict[str, AdvisoryMarketMark]:
        calls.append((symbols, trade_date))
        return {
            "000001.SZ": AdvisoryMarketMark(
                symbol="000001.SZ",
                trade_date=trade_date,
                next_open_executable=10.0,
            )
        }

    monkeypatch.setattr(service, "_load_daily_market_marks", load_marks)
    replay = service.run_replay(
        program.program_id,
        start_date=days[0],
        end_date=days[1],
        candidates_by_date={
            days[0].isoformat(): [_candidate("000001.SZ", 1, 10.0)],
            days[1].isoformat(): [_candidate("000002.SZ", 1, 20.0), _candidate("000003.SZ", 2, 30.0)],
        },
        market_by_date={},
    )

    second = replay["daily_reviews"][1]
    assert calls == [(["000001.SZ"], days[1])]
    assert second["review_status"] == "SUCCEEDED"
    assert not any(row["action"] == "WAITING" for row in second["decisions"])


def test_replay_does_not_reenter_a_symbol_exited_on_the_same_review() -> None:
    days = _calendar_days(date(2026, 6, 1), date(2026, 6, 2))
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=None,
        calendar_provider=FakeTradingCalendar(days),
    )
    program = _program(service, target_count=1)

    replay = service.run_replay(
        program.program_id,
        start_date=days[0],
        end_date=days[1],
        candidates_by_date={
            days[0].isoformat(): [_candidate("000001.SZ", 1, 10.0)],
            days[1].isoformat(): [_candidate("000001.SZ", 1, 9.0)],
        },
        market_by_date={},
    )

    actions = [row["action"] for row in replay["daily_reviews"][1]["decisions"] if row["symbol"] == "000001.SZ"]
    assert actions == [ACTION_EXIT]
    assert replay["daily_reviews"][1]["active_pool"][0]["status"] == "EXITED"


def test_active_market_hydration_failure_is_logged(monkeypatch, caplog) -> None:
    day = date(2026, 6, 1)
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=None,
        calendar_provider=FakeTradingCalendar([day]),
    )
    program = _program(service, target_count=1)
    first = service.run_review(
        program.program_id,
        trade_date=day,
        candidates=[_candidate("000001.SZ", 1, 10.0)],
        market_by_symbol={},
        preview=True,
    )

    def fail_load(_symbols: list[str], *, trade_date: date) -> dict[str, AdvisoryMarketMark]:
        raise RuntimeError(f"market lookup failed for {trade_date}")

    monkeypatch.setattr(service, "_load_daily_market_marks", fail_load)
    with caplog.at_level(logging.ERROR):
        marks = service._with_active_episode_market_marks(
            trade_date=day,
            candidates=[],
            market_by_symbol={},
            active_episodes=first.active_pool,
        )

    assert marks == {}
    assert "advisory active-holding market hydration failed" in caplog.text


def test_review_from_selection_builds_default_authoritative_runtime_config() -> None:
    class FakeSelectionService:
        def __init__(self) -> None:
            self.runtime_config = None

        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config):
            self.runtime_config = dict(runtime_config)
            return SelectionRun(
                mode=mode,
                trade_date=trade_date,
                data_source=data_source,
                package_ids=list(package_ids),
                runtime_config=dict(runtime_config),
                status=SelectionRunStatus.SUCCEEDED,
                aggregate_results=[
                    SelectionCandidate(
                        symbol="000001.SZ",
                        rank=1,
                        score=0.9,
                        selection_entry_price=10.0,
                        reference_price=10.0,
                    )
                ],
            )

    fake_selection = FakeSelectionService()
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=fake_selection,
        calendar_provider=FakeTradingCalendar([]),
    )
    program = _program(service, target_count=20)

    result = service.run_review_from_selection(program.program_id, trade_date=date(2026, 6, 8), preview=True)

    assert result.review_status == "SUCCEEDED"
    assert fake_selection.runtime_config["top_k"] == 40
    assert fake_selection.runtime_config["display_top_n"] == 20
    assert fake_selection.runtime_config["st_pit_authoritative"] is True
    assert fake_selection.runtime_config["selection_artifact_config"]["auto_generate"] is True
    assert fake_selection.runtime_config["selection_artifact_config"]["pit_mode"] == "PREVIOUS_TRADING_DAY_CLOSE"
    assert fake_selection.runtime_config["runtime_profile"]["selection"]["top_k"] == 40


def test_review_from_selection_passes_canonical_pit_lease_for_package_st_force_exit(monkeypatch) -> None:
    from backend.services.selection_center.canonical_pit_runtime import CANONICAL_PIT_RUNTIME_LEASE_KEY
    from backend.services.selection_center.risk_policy import RiskDecision
    from backend.tests.selection_center.test_risk_policy import _advisory_risk_profile

    cutoff, target = date(2026, 11, 20), date(2026, 11, 23)
    lease = _advisory_risk_profile().canonical_pit_runtime_lease

    class FakeSelectionService:
        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config):
            assert runtime_config["pkg_a"]["runtime_profile"]["st_force_exit"] is True
            assert not runtime_config["runtime_profile"].get("st_force_exit")
            return SelectionRun(
                mode=mode, trade_date=trade_date, data_source=data_source,
                package_ids=package_ids, status=SelectionRunStatus.SUCCEEDED,
                runtime_config={**runtime_config, CANONICAL_PIT_RUNTIME_LEASE_KEY: lease},
                aggregate_results=[SelectionCandidate(symbol="000001.SZ", rank=1, score=1.0,
                                                      selection_entry_price=10.0, reference_price=10.0)],
            )

    repo = InMemoryAdvisoryProgramRepository()
    service = _offline_service(repository=repo, selection_service=FakeSelectionService(),
                                     calendar_provider=FakeTradingCalendar([cutoff, target]))
    monkeypatch.setattr(service, "_selection_controls_role_locked", lambda _: False)
    program = _program(service, target_count=1)
    service.run_review(program.program_id, trade_date=cutoff,
                       candidates=[_candidate("000001.SZ", 1, 10.0)], preview=False)
    active_binding = service.active_binding(program.program_id)
    service.apply_binding(
        program.program_id,
        binding={"runtime_config_json": {"pkg_a": {"runtime_profile": {
            "st_force_exit": True, "risk_policy": {"enabled": True, "providers": ["st_pit"],
                                                   "hard_actions": ["force_exit"]},
        }}}},
        activation_reason="package ST force exit",
        expected_program_version=program.version,
        expected_binding_version_id=active_binding["binding_version_id"],
    )
    calls = []

    def confirmed(**kwargs):
        assert kwargs["profile"].canonical_pit_runtime_lease == lease
        assert kwargs["cutoff_date"] == cutoff and kwargs["trade_date"] == target
        calls.append(kwargs["symbols"])
        return {"000001.SZ": RiskDecision(symbol="000001.SZ", force_exit=True, can_buy=False,
                                           sell_only=True, position_target_override=0,
                                           reason_codes=["ST_FORCE_EXIT_CONFIRMED"])}

    monkeypatch.setattr("backend.services.selection_center.risk_policy.confirmed_st_exit_decisions", confirmed)
    result = service.run_review_from_selection(
        program.program_id, trade_date=target, selection_as_of_trade_date=cutoff, preview=True,
        market_by_symbol={"000001.SZ": {"next_open_executable": 10.0, "mark_price": 10.0}},
    )
    assert calls == [["000001.SZ"]]
    assert result.list_items[0].action == ACTION_EXIT


def test_native_multi_alpha_parent_uses_single_package_path_and_merges_binding_runtime_config() -> None:
    class FakeSelectionService:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config):
            self.calls.append(
                {
                    "package_ids": list(package_ids),
                    "mode": mode,
                    "trade_date": trade_date,
                    "runtime_config": dict(runtime_config),
                }
            )
            return SelectionRun(
                mode=mode,
                trade_date=trade_date,
                data_source=data_source,
                package_ids=list(package_ids),
                runtime_config=dict(runtime_config),
                status=SelectionRunStatus.SUCCEEDED,
                aggregate_results=[
                    SelectionCandidate(
                        symbol="000001.SZ",
                        rank=1,
                        score=0.9,
                        selection_entry_price=10.0,
                        reference_price=10.0,
                        component_scores={"multi_alpha_artifact_id": "artifact_parent_v1"},
                    )
                ],
            )

    fake_selection = FakeSelectionService()
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=fake_selection,
        calendar_provider=FakeTradingCalendar([date(2026, 6, 8), date(2026, 6, 9)]),
    )
    program = _program(service, target_count=1)
    active_binding = service.active_binding(program.program_id)
    service.apply_binding(
        program.program_id,
        binding={
            "package_mode": PACKAGE_MODE_SINGLE,
            "package_ids": ["pkg_multi_alpha_parent"],
            "package_weights": {"pkg_multi_alpha_parent": 1.0},
            "target_count": 1,
            "runtime_config_json": {
                "selection_artifact_config": {"inference_backend": "local", "package_setting": "binding"},
                "runtime_profile": {
                    "hmm": {"enabled": False, "signal_preset": "binding"},
                    "tradability": {"exclude_suspended": True, "limit_policy": "binding"},
                },
            },
        },
        activation_reason="activate validated native multi-alpha parent",
        expected_program_version=program.version,
        expected_binding_version_id=str(active_binding["binding_version_id"]),
    )

    result = service.run_review_from_selection(
        program.program_id,
        trade_date=date(2026, 6, 9),
        selection_as_of_trade_date=date(2026, 6, 8),
        runtime_config={
            "selection_artifact_config": {"package_setting": "request"},
            "runtime_profile": {"hmm": {"signal_preset": "request"}},
        },
        preview=True,
    )

    call = fake_selection.calls[0]
    runtime_config = call["runtime_config"]
    assert call["package_ids"] == ["pkg_multi_alpha_parent"]
    assert call["mode"] == SelectionMode.SINGLE_PACKAGE
    assert runtime_config["selection_artifact_config"]["inference_backend"] == "local"
    assert runtime_config["selection_artifact_config"]["package_setting"] == "request"
    assert runtime_config["selection_artifact_config"]["cutoff_date"] == "2026-06-08"
    assert runtime_config["runtime_profile"]["hmm"] == {"enabled": False, "signal_preset": "request"}
    assert runtime_config["runtime_profile"]["tradability"]["exclude_suspended"] is False
    assert runtime_config["runtime_profile"]["tradability"]["limit_policy"] == "binding"
    assert runtime_config["advisory_date_context"]["target_trade_date"] == "2026-06-09"
    assert result.list_items[0].component_scores_json["multi_alpha_artifact_id"] == "artifact_parent_v1"


def test_review_requires_candidate_depth_before_treating_missing_holding_as_rank_drop() -> None:
    service, _repo = _service()
    program = _program(service, target_count=1, rank_exit_threshold=3, rank_exit_confirm_days=2)
    service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[_candidate("000001.SZ", 1, 10.0)],
        preview=False,
    )

    with pytest.raises(DataUnavailableError) as excinfo:
        service.run_review(
            program.program_id,
            trade_date=date(2026, 6, 2),
            candidates=[_candidate("000002.SZ", 1, 20.0)],
            market_by_symbol={"000001.SZ": {"next_open_executable": 10.0, "mark_price": 10.0}},
            preview=False,
        )
    assert excinfo.value.context["reason_code"] == REASON_ADVISORY_EXIT_OBSERVATION_DEPTH_INSUFFICIENT
    assert excinfo.value.context["required_rank_exit_threshold"] == 3
    assert excinfo.value.context["observed_max_rank"] == 1

    deep_review = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[
            _candidate("000002.SZ", 1, 20.0),
            _candidate("000003.SZ", 2, 30.0),
            _candidate("000004.SZ", 3, 40.0),
        ],
        market_by_symbol={"000001.SZ": {"next_open_executable": 10.0, "mark_price": 10.0}},
        preview=False,
    )
    active = next(row for row in deep_review.active_pool if row.symbol == "000001.SZ")
    assert active.current_rank == 4


def test_review_from_selection_accepts_target_date_with_explicit_data_cutoff() -> None:
    class FakeSelectionService:
        def __init__(self) -> None:
            self.calls: list[dict] = []

        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config, advisory_archive_context=None):
            self.calls.append(
                {
                    "package_ids": list(package_ids),
                    "mode": mode,
                    "trade_date": trade_date,
                    "data_source": data_source,
                    "runtime_config": dict(runtime_config),
                    "advisory_archive_context": advisory_archive_context,
                }
            )
            cutoff = runtime_config["advisory_date_context"]["selection_as_of_trade_date"]
            return SelectionRun(
                mode=mode,
                trade_date=trade_date,
                data_source=data_source,
                package_ids=list(package_ids),
                runtime_config={
                    **runtime_config,
                    "point_in_time_context": {
                        "reference_price_trade_date": cutoff,
                        "cutoff_date": cutoff,
                    },
                },
                status=SelectionRunStatus.SUCCEEDED,
                aggregate_results=[
                    SelectionCandidate(
                        symbol="000001.SZ",
                        rank=1,
                        score=0.9,
                        selection_entry_price=10.0,
                        selection_entry_price_time=f"{trade_date.isoformat()}T10:00:00+08:00",
                        reference_price=10.0,
                    )
                ],
            )

    fake_selection = FakeSelectionService()
    service = _offline_service(
        repository=InMemoryAdvisoryProgramRepository(),
        selection_service=fake_selection,
        calendar_provider=FakeTradingCalendar([date(2026, 6, 8), date(2026, 6, 9), date(2026, 6, 10)]),
    )
    program = _program(service, target_count=1)

    result = service.run_review_from_selection(
        program.program_id,
        trade_date=date(2026, 6, 9),
        target_trade_date=date(2026, 6, 9),
        selection_as_of_trade_date=date(2026, 6, 8),
        preview=False,
    )

    runtime_config = fake_selection.calls[0]["runtime_config"]
    assert fake_selection.calls[0]["trade_date"] == date(2026, 6, 9)
    assert runtime_config["advisory_date_context"] == {
        "target_trade_date": "2026-06-09",
        "selection_as_of_trade_date": "2026-06-08",
    }
    assert runtime_config["selection_artifact_config"]["cutoff_date"] == "2026-06-08"
    assert runtime_config["selection_artifact_config"]["cutoff_policy"] == "FIXED_CUTOFF"
    assert runtime_config["selection_price_mode"] == "DAILY_DB_ONLY"
    assert runtime_config["runtime_profile"]["tradability"]["exclude_suspended"] is False
    assert result.active_pool[0].effective_entry_date == date(2026, 6, 9)
    assert result.list_items[0].effective_trade_date == date(2026, 6, 9)
    assert result.list_items[0].evidence_json["reference_price_trade_date"] == "2026-06-08"
    assert result.change_summary["advisory_date_context"]["selection_as_of_trade_date"] == "2026-06-08"
    archive_context = fake_selection.calls[0]["advisory_archive_context"]
    assert archive_context["program_id"] == program.program_id
    assert archive_context["review_policy_sha256"] == program.review_policy_sha256
    assert archive_context["decision_as_of_trade_date"] == "2026-06-08"


def test_review_marks_active_holding_not_in_current_topk_instead_of_waiting_evidence() -> None:
    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, _sql, _params):
            return None

        def fetchall(self):
            return [{"symbol": "000001.SZ", "open_li": 11000, "close_li": 11000}]

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self, **_kwargs):
            return FakeCursor()

    service, repo = _service()
    repo._conn_factory = lambda: FakeConnection()
    program = _program(service, target_count=1, rank_exit_threshold=1, rank_exit_confirm_days=2)

    service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 1),
        candidates=[_candidate("000001.SZ", 1, 10.0)],
        preview=False,
    )
    first_review = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 2),
        candidates=[_candidate("000002.SZ", 1, 20.0)],
        preview=False,
    )

    active = next(row for row in first_review.active_pool if row.symbol == "000001.SZ")
    decision = next(row for row in first_review.decisions if row.symbol == "000001.SZ")
    assert first_review.review_status == "SUCCEEDED"
    assert active.return_bps == pytest.approx(1000.0)
    assert active.current_rank == 2
    assert active.price_quality_status == "OK"
    assert decision.action == ACTION_HOLD
    assert decision.reason_code == "NOT_IN_CURRENT_TOPK"
    assert decision.review_status == "SUCCEEDED"
    assert decision.return_bps == pytest.approx(1000.0)
    assert decision.evidence_json["component_scores"]["active_holding_review"]["reason_code"] == "NOT_IN_CURRENT_TOPK"
    assert first_review.metrics["win_rate"] is None  # HOLD mark is not a settled win.

    second_review = service.run_review(
        program.program_id,
        trade_date=date(2026, 6, 3),
        candidates=[_candidate("000002.SZ", 1, 20.0)],
        market_by_symbol={"000001.SZ": {"next_open_executable": 11.5, "mark_price": 11.5}},
        preview=False,
    )

    assert any(row.symbol == "000001.SZ" and row.exit_reason == EXIT_ALPHA_RANK_DROP for row in second_review.active_pool)


def test_replay_uses_trading_calendar_and_skips_weekend_fixture_gaps() -> None:
    class RejectWeekendSelectionService:
        def run_packages(self, *, package_ids, mode, trade_date, data_source, runtime_config):
            raise AssertionError(f"selection service should not run for replay fixture gap on {trade_date}")

    trading_days = [
        date(2026, 5, 28),
        date(2026, 5, 29),
        date(2026, 6, 1),
        date(2026, 6, 2),
        date(2026, 6, 3),
    ]
    calendar = FakeTradingCalendar(trading_days)
    repo = InMemoryAdvisoryProgramRepository()
    service = _offline_service(
        repository=repo,
        selection_service=RejectWeekendSelectionService(),
        calendar_provider=calendar,
    )
    program = _program(service, target_count=1)

    replay = service.run_replay(
        program.program_id,
        start_date=date(2026, 5, 28),
        end_date=date(2026, 6, 3),
        candidates_by_date={day.isoformat(): [_candidate("000001.SZ", 1, 10.0)] for day in trading_days},
        market_by_date={day.isoformat(): {"000001.SZ": {"next_open_executable": 10.0, "mark_price": 10.0}} for day in trading_days},
    )

    assert calendar.requests == [(date(2026, 5, 28), date(2026, 6, 3))]
    assert [row["trade_date"] for row in replay["daily_reviews"]] == [day.isoformat() for day in trading_days]
    assert "2026-05-30" not in {row["trade_date"] for row in replay["daily_reviews"]}
    assert "2026-05-31" not in {row["trade_date"] for row in replay["daily_reviews"]}


def test_advisory_program_has_no_order_broker_or_ledger_writes() -> None:
    import backend.routers.advisory as advisory_router
    import backend.services.advisory_program as advisory_program

    source = inspect.getsource(advisory_program) + inspect.getsource(advisory_router)

    for forbidden in ("create_order", "submit_order", "broker", "position_ledger", "paper_v2"):
        assert forbidden not in source


def test_program_package_binding_delete_preserves_historical_versions() -> None:
    import backend.services.advisory_program as advisory_program

    source = inspect.getsource(advisory_program.AdvisoryProgramPGRepository._replace_program_packages)

    assert "program_version = %s" in source
