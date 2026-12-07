"""Native historical replay closure: no second execution or invented close prices."""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, time, timedelta
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from backend.services.simulation_execution.localsim.suspension import NATIVE_PRE_CLOSE_KEY
from backend.services.simulation_runtime.localsim_replay_runtime import LocalSimHistoricalReplayDayExecutor
from backend.services.simulation_runtime.successor_models import LocalSimReplayStatus
from backend.services.trading_core.errors import DataUnavailableError
from backend.tests.paper_trading_v2.test_repository_position_authority import database_position_reader
from backend.tests.simulation_execution.test_localsim_runtime import _halt_reference
from backend.tests.simulation_runtime import test_lifecycle_scheduler as native


class ClosingHistoricalProvider(native.FakeLocalSimMarketDataProvider):
    include_close = True

    def load_symbol_input(self, **kwargs):
        result = super().load_symbol_input(**kwargs)
        if self.include_close:
            closing = result.minute_bars[-1].model_copy(update={
                "bar_time": datetime.combine(kwargs["trade_date"], time(15)),
                "open": 10.8, "high": 10.9, "low": 10.7, "close": 10.8,
            })
            result = replace(result, minute_bars=[*result.minute_bars, closing])
        return result


def historical_day(monkeypatch, *, no_orders=False, include_close=True, retain_positions=False,
                   holding_quantity_offset=0):
    release, binding, _, repo = native._release_and_bindings(qmt_only=False)
    binding = binding.model_copy(update={
        "broker_account_id": binding.strategy_id,
        "effective_from": native.TRADE_DATE, "effective_to": native.TRADE_DATE,
        "binding_config_json": {"metadata": {"localsim_account_id": binding.strategy_id,
                                               "account_schema_version": "simulation_account_v1"}},
    })
    repo.bindings[binding.binding_id] = binding
    paper = native.InMemoryPaperTradingV2Repository()
    provider = ClosingHistoricalProvider()
    provider.include_close = include_close
    held = {candidate.symbol: native.PositionLot(
        portfolio_id="paper_historical_close", symbol=candidate.symbol,
        quantity=candidate.target_quantity + holding_quantity_offset,
        available_quantity=candidate.target_quantity + holding_quantity_offset,
        avg_cost=9.0, trade_date=native.TRADE_DATE - timedelta(days=1),
    ) for candidate in native._candidate_rows()[:1]} if retain_positions else {}
    context = native._local_sim_context_with_real_broker(
        portfolio_id="paper_historical_close", release=release, paper_repository=paper,
        market_data_provider=provider, positions=held,
    )
    job = SimpleNamespace(
        replay_job_id="original-replay", simulation_account_id=binding.strategy_id,
        historical_source_id="market.kline_minute_raw.v1", binding_id=binding.binding_id,
        release_id=release.release_id, start_trade_date=native.TRADE_DATE,
        end_trade_date=native.TRADE_DATE, status=LocalSimReplayStatus.RUNNING_HISTORICAL,
        live_release_id=None,
    )
    scheduler = native.SimulationLifecycleScheduler(
        repository=repo,
        selection_service=native.FakeSelectionService(
            release, candidates=[] if no_orders and not retain_positions else native._candidate_rows(),
            valid_no_candidate=no_orders and not retain_positions),
        context_provider=native.StaticSimulationRunContextProvider(by_binding_id={binding.binding_id: context}),
        localsim_successor_repository=SimpleNamespace(list_replay_jobs=lambda **_kwargs: [job]),
    )
    def now():
        return datetime(2026, 5, 22, tzinfo=ZoneInfo("Asia/Shanghai"))
    monkeypatch.setattr("backend.services.simulation_runtime.lifecycle.scheduler_now", now)
    monkeypatch.setattr("backend.services.simulation_runtime.scheduler.scheduler_now", now)
    return SimpleNamespace(scheduler=scheduler, repo=repo, paper=paper, context=context, job=job,
                           provider=provider, binding=binding, release=release,
                           executor=LocalSimHistoricalReplayDayExecutor(lifecycle_scheduler=scheduler))


def current_run(day):
    return day.repo.get_simulation_daily_run_by_key(
        strategy_id=day.job.simulation_account_id, binding_id=day.job.binding_id,
        trade_date=native.TRADE_DATE,
    )


def economic_facts(day, run_id):
    return deepcopy({"fills": day.paper.list_fills_for_run(run_id),
                     "cash": day.paper.cash_entries.get(run_id, []),
                     "orders": day.paper.orders.get(run_id, []),
                     "positions": {symbol: (lot.quantity, lot.avg_cost) for symbol, lot
                                   in day.context.local_broker.query_positions().items()},
                     "cash_balance": day.context.local_broker.query_account().cash})


@pytest.mark.parametrize("no_orders", [False, True])
def test_native_replay_closes_original_day_once_without_repeating_economics(monkeypatch, no_orders):
    day = historical_day(monkeypatch, no_orders=no_orders)
    day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    snapshot = day.paper.snapshots[run.run_id]
    assert snapshot.snapshot_time.time() == time(15)
    assert snapshot.market_value == pytest.approx(sum(
        position.quantity * 10.8 for position in day.paper.positions[run.run_id]))
    assert run.run_payload_json["local_sim_projection_outbox_v1"]["status"] == "PROJECTED"
    assert run.run_payload_json["local_sim_close_valuation_v1"]["parent_resubmitted"] is False
    assert run.run_payload_json["broker_called"] is (not no_orders)
    assert bool(day.paper.list_fills_for_run(run.run_id)) is (not no_orders)
    facts, generation = economic_facts(day, run.run_id), run.run_payload_json["local_sim_economic_generation"]
    day.executor(day.job, native.TRADE_DATE)
    assert current_run(day).run_id == run.run_id
    assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation
    assert economic_facts(day, run.run_id) == facts
    assert day.paper.snapshots[run.run_id] == snapshot
    assert len(day.scheduler.selection_service.calls) == 1


def test_missing_closing_bar_keeps_original_execution_then_recovers_without_duplicate_fills(monkeypatch):
    day = historical_day(monkeypatch, include_close=False)
    with pytest.raises(DataUnavailableError, match="closing (marks|minute)"):
        day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    assert run.status in {native.SimulationDailyRunStatus.SUCCEEDED, native.SimulationDailyRunStatus.FAILED_TERMINAL}
    assert day.paper.snapshots[run.run_id].snapshot_time.time() < time(15)
    assert "local_sim_close_valuation_v1" not in run.run_payload_json
    before = economic_facts(day, run.run_id)
    generation = run.run_payload_json["local_sim_economic_generation"]
    day.provider.include_close = True
    day.executor(day.job, native.TRADE_DATE)
    assert current_run(day).run_id == run.run_id
    assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation + 1
    assert day.paper.snapshots[run.run_id].snapshot_time.time() == time(15)
    assert economic_facts(day, run.run_id) == before
    assert len(day.scheduler.selection_service.calls) == 1


def test_close_retry_uses_frozen_halt_for_holding_outside_order_plan(monkeypatch):
    day = historical_day(monkeypatch, include_close=False, retain_positions=True)
    symbol = next(iter(day.context.current_positions))
    day.context = replace(day.context, top_k=2)
    day.scheduler.context_provider = native.StaticSimulationRunContextProvider(
        by_binding_id={day.binding.binding_id: day.context},
    )
    ref = _halt_reference(symbol, native.TRADE_DATE)
    for key in ("reference_close", "reference_source", "reference_price_availability", "evidence_sha256"):
        del ref[key]
    ref.update(schema_version=NATIVE_PRE_CLOSE_KEY, pre_close=9.8, up_limit=11.76,
               down_limit=7.84, price_source="market.stk_limit.pre_close")
    ref["evidence_sha256"] = native.canonical_json_sha256(ref)
    suspended = {"suspend_status": {"is_suspended": True}, NATIVE_PRE_CLOSE_KEY: ref}
    day.context.pre_trade_tradability[symbol] = suspended
    with pytest.raises(DataUnavailableError, match="closing (marks|minute)"):
        day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    plan = day.repo.get_execution_plan(run.execution_plan_id)
    assert plan.intents and all(intent.symbol != symbol for intent in plan.intents)
    before = economic_facts(day, run.run_id)
    generation = run.run_payload_json["local_sim_economic_generation"]
    assert day.paper.snapshots[run.run_id].snapshot_time.time() < time(15)

    loaded_symbols = []

    def load_statuses(*, symbols, trade_date, valuation_symbols):
        assert trade_date == native.TRADE_DATE
        assert symbols == valuation_symbols
        loaded_symbols.extend(symbols)
        return {item: suspended if item == symbol else {"suspend_status": {"is_suspended": False}}
                for item in symbols}

    day.context = native._local_sim_context_with_real_broker(
        portfolio_id=day.context.portfolio_id,
        release=day.release,
        paper_repository=day.paper,
        positions={lot.symbol: lot for lot in day.paper.positions[run.run_id]},
        cash=before["cash_balance"],
        market_data_provider=day.provider,
    )
    day.scheduler.context_provider = native.StaticSimulationRunContextProvider(
        by_binding_id={day.binding.binding_id: day.context},
    )
    monkeypatch.setattr(day.context.local_broker, "_historical_suspension_provider",
                        SimpleNamespace(load_statuses=load_statuses))
    original_load = day.provider.load_symbol_input

    def load_trading_minutes(**kwargs):
        assert kwargs["symbol"] != symbol, "a halted holding must not load minute bars for valuation"
        return original_load(**kwargs)

    monkeypatch.setattr(day.provider, "load_symbol_input", load_trading_minutes)
    day.provider.include_close = True
    day.executor(day.job, native.TRADE_DATE)
    closed = current_run(day)
    assert closed.run_id == run.run_id
    assert closed.run_payload_json["local_sim_economic_generation"] == generation + 1
    assert day.paper.snapshots[run.run_id].snapshot_time.time() == time(15)
    marks = closed.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]["marks"]
    mark = next(record for record in marks if record["symbol"] == symbol)
    assert (mark["price"], mark["provenance"], mark["suspension_reference"]) == (9.8, "SUSPENDED_PREV_CLOSE", ref)
    assert loaded_symbols.count(symbol) == 1
    assert economic_facts(day, run.run_id) == before
    day.executor(day.job, native.TRADE_DATE)
    assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation + 1
    assert loaded_symbols.count(symbol) == 1
    assert economic_facts(day, run.run_id) == before


@pytest.mark.parametrize("drift", [None, "cash", "quantity", "available_quantity", "avg_cost", "trade_date"])
def test_fresh_broker_closes_restored_overnight_positions_without_repeating_economics(monkeypatch, drift):
    day = historical_day(monkeypatch, include_close=False, retain_positions=True, holding_quantity_offset=100)
    with pytest.raises(DataUnavailableError, match="closing (marks|minute)"):
        day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    before = economic_facts(day, run.run_id)
    payload = run.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]
    rows = [{**lot.model_dump(), "trade_date": native.TRADE_DATE,
             "metadata": {"position_trade_date": lot.trade_date.isoformat()}}
            for lot in day.paper.positions[run.run_id]]
    restored = database_position_reader(rows).load_latest_positions(day.context.portfolio_id, native.TRADE_DATE)
    assert any(lot.trade_date < native.TRADE_DATE for lot in restored.values())
    cash = payload["account_snapshot"]["cash"]
    if drift == "cash":
        cash += 0.01
    elif drift is not None:
        symbol = next(iter(restored))
        lot = restored[symbol]
        value = native.TRADE_DATE if drift == "trade_date" else getattr(lot, drift) + (
            -1 if drift == "available_quantity" else 1)
        restored[symbol] = lot.model_copy(update={drift: value})
    day.provider.include_close = True
    day.context = native._local_sim_context_with_real_broker(
        portfolio_id=day.context.portfolio_id, release=day.release, paper_repository=day.paper,
        positions=restored, cash=cash, market_data_provider=day.provider,
    )
    day.scheduler.context_provider = native.StaticSimulationRunContextProvider(
        by_binding_id={day.binding.binding_id: day.context})
    if drift is not None:
        generation = current_run(day).run_payload_json["local_sim_economic_generation"]
        snapshot = day.paper.snapshots[run.run_id].model_copy(deep=True)
        with pytest.raises(DataUnavailableError) as exc:
            day.executor(day.job, native.TRADE_DATE)
        assert exc.value.context["reason_code"] == "LOCALSIM_DUPLICATE_ECONOMIC_STATE_CONFLICT"
        assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation
        assert day.paper.snapshots[run.run_id] == snapshot
        assert day.paper.list_fills_for_run(run.run_id) == before["fills"]
        assert day.paper.cash_entries[run.run_id] == before["cash"]
        return
    day.executor(day.job, native.TRADE_DATE)
    assert day.paper.snapshots[run.run_id].snapshot_time.time() == time(15)
    assert economic_facts(day, run.run_id) == before
    generation = current_run(day).run_payload_json["local_sim_economic_generation"]
    day.executor(day.job, native.TRADE_DATE)
    assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation
    assert economic_facts(day, run.run_id) == before
    assert len(day.scheduler.selection_service.calls) == 1


def test_no_rebalance_day_revalues_existing_holdings_without_trade_or_fee(monkeypatch):
    day = historical_day(monkeypatch, no_orders=True, retain_positions=True)
    before = economic_facts(day, "not-created")
    day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    assert run.run_payload_json["no_rebalance_required"] is True
    assert run.run_payload_json["broker_called"] is False
    assert economic_facts(day, run.run_id) == before
    snapshot = day.paper.snapshots[run.run_id]
    assert snapshot.snapshot_time.time() == time(15)
    assert snapshot.market_value == pytest.approx(1000 * 10.8)
    assert snapshot.cash == 100_000


@pytest.mark.parametrize("clock", ["PAY_DATE_BEFORE_ORDERS", "PAY_DATE_AFTER_CLOSE"])
def test_distribution_record_payment_and_close_retry_are_bound_to_original_generation(monkeypatch, clock):
    from backend.services.simulation_runtime.localsim_economic_context import pending_economic_context
    from backend.services.trading_core.corporate_actions import (
        DISTRIBUTION_STATE_KEY, DistributionTerms, advance_distributions,
    )

    day = historical_day(monkeypatch, no_orders=True, retain_positions=True)
    portfolio_id = day.context.portfolio_id
    source = "a" * 64
    record_day = native.TRADE_DATE
    pay_day = record_day + timedelta(days=1)
    positions = day.context.local_broker.query_positions()
    symbol = next(iter(positions))
    terms = DistributionTerms(
        symbol=symbol, known_at=record_day - timedelta(days=1), record_date=record_day,
        ex_date=pay_day, cash_pay_date=pay_day, stock_list_date=pay_day,
        cash_yuan_per_record_share="0.12", stock_per_record_share="0.4",
        source_rows_sha256=source, terms_sha256="b" * 64,
    )
    opened = advance_distributions(
        portfolio_id=portfolio_id, trade_date=record_day, phase="OPEN", clock=clock,
        state=None, positions=positions, record_terms=(), record_source_sha256=source,
    )
    day.context = replace(day.context, distribution_state=opened.state)
    day.scheduler.context_provider = native.StaticSimulationRunContextProvider(
        by_binding_id={day.binding.binding_id: day.context},
    )
    reads = []

    def load_record_distributions(**kwargs):
        assert kwargs["trade_date"] == record_day
        assert set(kwargs["held_symbols"]) == {symbol}
        reads.append(kwargs["trade_date"])
        return (terms,), source

    monkeypatch.setattr(
        "backend.services.trading_core.corporate_action_source.load_record_distributions", load_record_distributions,
    )
    original_save = day.paper.save_daily_snapshot
    failed = []

    def fail_projection_once(**kwargs):
        if not failed:
            failed.append(True)
            raise native.psycopg2.OperationalError("injected distribution close projection failure")
        return original_save(**kwargs)

    monkeypatch.setattr(day.paper, "save_daily_snapshot", fail_projection_once)
    with pytest.raises(DataUnavailableError):
        day.executor(day.job, record_day)
    run = current_run(day)
    generation = run.run_payload_json["local_sim_economic_generation"]
    day.executor(day.job, record_day)
    day.executor(day.job, record_day)
    run = current_run(day)
    state_payload = run.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"][DISTRIBUTION_STATE_KEY]
    assert state_payload["phase"] == "CLOSE"
    assert run.run_payload_json["local_sim_economic_generation"] == generation
    assert not day.paper.list_fills_for_run(run.run_id)
    assert reads == [record_day]
    assert len(day.scheduler.selection_service.calls) == 1
    positions, cash, _, closed = pending_economic_context(
        runtime_repository=day.repo, paper_repository=day.paper, strategy_id=run.strategy_id,
        portfolio_id=portfolio_id, trade_date=pay_day, include_projected=True,
    )
    assert cash == 100_000
    assert [fact.operation for fact in closed.facts] == ["RECORD"]
    paid = advance_distributions(
        portfolio_id=portfolio_id, trade_date=pay_day, phase="OPEN", clock=clock,
        state=closed, positions=positions, record_terms=(), record_source_sha256=source,
    )
    before_orders = clock == "PAY_DATE_BEFORE_ORDERS"
    assert paid.positions[symbol].quantity == 1400
    assert paid.positions[symbol].available_quantity == 1400
    assert paid.cash_delta == (Decimal("120") if before_orders else 0)
    assert paid.state.cash_receivable == (0 if before_orders else Decimal("120"))
    after = advance_distributions(
        portfolio_id=portfolio_id, trade_date=pay_day, phase="CLOSE", clock=clock,
        state=paid.state, positions=paid.positions, record_terms=(), record_source_sha256="c" * 64,
    )
    assert paid.cash_delta + after.cash_delta == Decimal("120")
    assert after.state.cash_receivable == 0
    assert sum(fact.operation == "CASH" for fact in after.state.facts) == 1


def test_frozen_distribution_claim_crosses_database_boundary_after_position_is_sold():
    from datetime import date

    from backend.services.trading_core.corporate_actions import DistributionTerms, advance_distributions

    record_day, ex_day, posting_day = date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)
    portfolio, symbol = "raw_holding_test", "300976.SZ"
    frozen_sha, database_sha = "a" * 64, "b" * 64
    term = DistributionTerms(
        symbol=symbol, record_date=record_day, ex_date=ex_day, known_at=date(2026, 11, 19),
        cash_pay_date=posting_day, stock_list_date=posting_day, cash_yuan_per_record_share="0.12345",
        stock_per_record_share="0.4", source_rows_sha256="c" * 64, terms_sha256="d" * 64,
    )
    position = native.PositionLot(
        portfolio_id=portfolio, symbol=symbol, quantity=1500, available_quantity=1500, avg_cost=8,
        trade_date=date(2026, 11, 27),
    )

    def advance(day, phase, state, positions, source, terms=()):
        return advance_distributions(
            portfolio_id=portfolio, trade_date=day, phase=phase, clock="PAY_DATE_BEFORE_ORDERS",
            state=state, positions=positions, record_terms=terms, record_source_sha256=source,
        )

    started = advance(record_day, "OPEN", None, {symbol: position}, frozen_sha)
    record = advance(record_day, "CLOSE", started.state, started.positions, frozen_sha, (term,))
    recognized = advance(ex_day, "OPEN", record.state, record.positions, frozen_sha)
    assert recognized.state.receivable_value({symbol: 5.50}) == Decimal("3485.17")
    ex_closed = advance(ex_day, "CLOSE", recognized.state, {}, database_sha)
    assert ex_closed.positions == {}
    assert set(ex_closed.state.mark_positions({})) == {symbol}
    posted = advance(posting_day, "OPEN", ex_closed.state, {}, database_sha)
    assert posted.cash_delta == Decimal("185.17")
    assert posted.positions[symbol].quantity == posted.positions[symbol].available_quantity == 600
    assert posted.state.receivable_value({}) == 0
    assert [fact.source_rows_sha256 for fact in posted.state.facts] == [term.source_rows_sha256] * 2


def test_close_projection_failure_replays_same_committed_generation(monkeypatch):
    day = historical_day(monkeypatch)
    original = day.paper.save_daily_snapshot
    failed = []

    def fail_close_once(**kwargs):
        if kwargs["snapshot"].snapshot_time.time() == time(15) and not failed:
            failed.append(True)
            raise native.psycopg2.OperationalError("injected close projection failure")
        return original(**kwargs)

    monkeypatch.setattr(day.paper, "save_daily_snapshot", fail_close_once)
    with pytest.raises(DataUnavailableError):
        day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    assert failed
    generation = run.run_payload_json["local_sim_economic_generation"]
    before = economic_facts(day, run.run_id)
    day.executor(day.job, native.TRADE_DATE)
    assert current_run(day).run_payload_json["local_sim_economic_generation"] == generation
    assert current_run(day).run_payload_json["local_sim_projection_outbox_v1"]["status"] == "PROJECTED"
    assert day.paper.snapshots[run.run_id].snapshot_time.time() == time(15)
    assert economic_facts(day, run.run_id) == before


@pytest.mark.parametrize("field", ["strategy_id", "binding_id", "release_id", "trade_date"])
def test_close_rejects_foreign_scope_without_changing_account(monkeypatch, field):
    day = historical_day(monkeypatch)
    day.executor(day.job, native.TRADE_DATE)
    run = current_run(day)
    args = {"run_id": run.run_id, "trade_date": native.TRADE_DATE,
            "strategy_id": run.strategy_id, "binding_id": run.binding_id, "release_id": run.release_id}
    args[field] = native.TRADE_DATE.replace(day=22) if field == "trade_date" else "foreign"
    facts = economic_facts(day, run.run_id)
    with pytest.raises(DataUnavailableError, match="scope does not match"):
        day.scheduler.complete_localsim_replay_close(**args)
    assert economic_facts(day, run.run_id) == facts
