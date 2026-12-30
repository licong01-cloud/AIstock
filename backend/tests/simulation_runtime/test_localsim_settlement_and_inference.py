"""In-memory LocalSIM regression cases. No live selection, broker or database."""

from contextlib import contextmanager, nullcontext
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from threading import Event, RLock
from types import SimpleNamespace
from unittest.mock import MagicMock

import psycopg2
import pytest

from backend.services.simulation_runtime import selection_progress
from backend.services.simulation_runtime.successor_repository import InMemoryLocalSimSuccessorRepository
from backend.services.simulation_runtime.localsim_historical_settlement import CARRIER
from backend.services.simulation_runtime.localsim_scheduler_backend import SchedulerLocalSimBackend
from backend.services.simulation_runtime.models import (
    SimulationBrokerBackend,
    SimulationDailyRunStatus as Status,
    canonical_json_sha256,
)
from backend.services.simulation_runtime.scheduler import SimulationLifecycleScheduler as Scheduler
from backend.services.trading_core.errors import (
    ArtifactGenerationFailedError,
    DataUnavailableError,
    InvalidStateTransitionError,
)
from backend.services.trading_core.models import RunStatus
from backend.tests.simulation_runtime import test_lifecycle_scheduler as native


@pytest.fixture(autouse=True)
def forbid_database(monkeypatch):
    monkeypatch.setattr(psycopg2, "connect", lambda *a, **k: pytest.fail("unexpected SQL connection"))


DAY = native.TRADE_DATE
NEXT = DAY + timedelta(days=1)
LOCAL = SimulationBrokerBackend.LOCAL_SIM


def _context(release, paper, cash=100_000, positions=None):
    return native._local_sim_realtime_context_with_real_broker(
        portfolio_id="strategy_local_scheduler",
        release=release,
        paper_repository=paper,
        cash=cash,
        positions=positions or {},
    )


def _day(day, *, finish, cash=100_000, positions=None, native_binding=False, pending=False):
    release, binding, _, repo = native._release_and_bindings()
    if native_binding:
        repo.bindings.pop(binding.binding_id)
        account = binding.strategy_id
        binding = native.StrategyRuntimeReleaseService(repository=repo).create_binding(
            strategy_id=account,
            release=release,
            broker_backend=LOCAL,
            capital_allocation=100_000,
            broker_account_id=account,
            account_group_id=account,
            approval_state=binding.approval_state,
            binding_metadata={"localsim_account_id": account},
        )
    paper = native.InMemoryPaperTradingV2Repository()
    context = _context(release, paper, cash=cash, positions=positions)
    scheduler = Scheduler(
        repository=repo,
        localsim_successor_repository=InMemoryLocalSimSuccessorRepository(),
        selection_service=native.FakeSelectionService(release, candidates=native._candidate_rows()),
        context_provider=native.StaticSimulationRunContextProvider(by_binding_id={binding.binding_id: context}),
    )
    for minute in [22, 32, 34, 36] if finish else [22, 32]:
        if pending and minute == 36:
            scheduler._local_sim_position_marks = _missing_mark
        batch = scheduler.run_once(
            trade_date=day,
            data_source="TDX_REALTIME",
            broker_backend=LOCAL,
            submit=minute != 22,
            as_of_time=datetime.combine(day, time(9, minute)),
            raise_on_error=True,
        )
        run = repo.get_simulation_daily_run(batch.results[0].run.run_id)
        if run.status == Status.SUCCEEDED:
            break
        if run.status == Status.INTRADAY_RUNNING:
            broker = context.local_broker
            context = _context(release, paper, float(broker.query_account().cash), broker.query_positions())
            scheduler.context_provider = native.StaticSimulationRunContextProvider(
                by_binding_id={binding.binding_id: context},
            )
    if pending:
        del scheduler._local_sim_position_marks
        outbox = run.run_payload_json["local_sim_projection_outbox_v1"]
        assert outbox["status"] == "PENDING" and outbox["generation"] == 3
        assert outbox["projection_payload"]["completed_persistence"]["terminal"] is True
        assert outbox["projection_payload"]["valuation_snapshot_time"] == "2026-05-21T09:36:00+08:00"
        assert paper.get_run(run.run_id).status == RunStatus.RUNNING
    assert run.status == (Status.SUCCEEDED if finish and not pending else Status.INTRADAY_RUNNING)
    return scheduler, repo, paper, run


def _failed(repo, run):
    return repo.update_simulation_daily_run(
        run.run_id,
        status=Status.FAILED_RETRYABLE,
        payload_patch={
            "submit_failure": {"stage": "LOCAL_SIM_ECONOMIC_COMMIT_FAILED"},
            "last_stage": Status.FAILED_RETRYABLE.value,
        },
    )


def _pair(day=DAY):
    scheduler, repo, paper, original = _day(day, finish=False)
    failed = _failed(repo, original)
    prior = original.run_payload_json["local_sim_persistence"]
    positions = original.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]["positions"]
    _, later_repo, later_paper, later = _day(
        day + timedelta(days=1),
        finish=True,
        cash=prior["cash"],
        positions={v["symbol"]: native.PositionLot.model_validate(v) for v in positions},
    )
    _import_sessions(repo, paper, later_repo, later_paper)
    later = repo.update_simulation_daily_run(
        later.run_id,
        payload_patch={
            "target_equity_basis": {
                "strategy_id": later.strategy_id,
                "binding_id": later.binding_id,
                "broker_backend": "local_sim",
                "source": "paper_v2_portfolio_dynamic_equity",
                "position_count": prior["position_count"],
                "cash": prior["cash"],
                "frozen_cash": 0,
            }
        },
    )
    return scheduler, repo, paper, failed, later


def _import_sessions(repo, paper, later_repo, later_paper):
    # Import separately committed sessions, modelling a restart that skipped the failed close.
    for name in ("bindings", "releases", "execution_plans", "daily_runs", "daily_run_key_index"):
        getattr(repo, name).update(getattr(later_repo, name))
    for name, records in vars(later_paper).items():
        if isinstance(records, dict):
            getattr(paper, name).update(records)
        elif isinstance(records, list):
            getattr(paper, name).extend(records)


def test_three_crossed_december_sessions_are_sealed_once_with_all_generations():
    # Exercise the three calendar pairs with the isolated native TWAP writer.
    pairs = [_pair(DAY.replace(month=12, day=d)) for d in (15, 21, 29)]
    scheduler, repo, paper, first, _ = pairs[0]
    for _, other, ledger, *_ in pairs[1:]:
        _import_sessions(repo, paper, other, ledger)
    today = first.trade_date.replace(day=30)
    scan = dict(trade_date=today, broker_backend=LOCAL, strategy_id=first.strategy_id,
                limit=10, as_of_time=datetime.combine(today, time(15, 10)), raise_on_error=True)
    untouched = deepcopy((paper.positions, paper.fills, paper.cash_entries, paper.snapshots))
    results = scheduler._terminalize_stale_localsim_failed_runs(**scan)
    assert len(results) == 3 and all(row["status"] == "FAILED_TERMINAL" for row in results)
    assert scheduler._terminalize_stale_localsim_failed_runs(**scan) == []
    for *_, old, later in pairs:
        evidence = repo.daily_runs[old.run_id].run_payload_json[CARRIER]
        assert evidence["successor"]["run_id"] == later.run_id
        assert evidence["successor"]["verified_fill_count"] == len(paper.fills[later.run_id]) == 6
        assert repo.daily_runs[later.run_id] == later
    assert untouched == (paper.positions, paper.fills, paper.cash_entries, paper.snapshots)


def _close(scheduler, run):
    return scheduler._terminalize_historical_localsim_durable_run_if_safe(
        run=run,
        scheduler_trade_date=NEXT,
        as_of_time=datetime.combine(NEXT, time(15, 10)),
    )


def test_incomplete_crossed_day_is_sealed_once_and_never_replayed():
    scheduler, repo, paper, run, later = _pair()
    later_before = deepcopy(later)
    untouched = deepcopy((paper.snapshots, paper.positions, paper.get_run(later.run_id)))
    (result,) = scheduler._terminalize_stale_localsim_failed_runs(
        trade_date=NEXT,
        broker_backend=LOCAL,
        strategy_id=run.strategy_id,
        limit=10,
        as_of_time=datetime.combine(NEXT, time(15, 10)),
        raise_on_error=True,
    )
    assert result["status"] == "FAILED_TERMINAL"
    saved = repo.get_simulation_daily_run(run.run_id)
    audit = dict(saved.run_payload_json[CARRIER])
    digest = audit.pop("audit_sha256")
    assert canonical_json_sha256(audit) == digest
    assert audit["successor"]["run_id"] == later.run_id
    assert audit["active_states"] and not audit["prior_close_committed"]
    assert saved.run_payload_json["submit_failure"] == run.run_payload_json["submit_failure"]
    for key in (
        "local_sim_execution_states_v1",
        "local_sim_projection_outbox_v1",
        "local_sim_economic_receipts_v1",
        "local_sim_persistence",
    ):
        assert saved.run_payload_json[key] == run.run_payload_json[key]
    assert paper.get_run(run.run_id).status == RunStatus.FAILED
    assert paper.get_run(run.run_id).error["audit_sha256"] == digest
    assert _close(scheduler, saved) is None
    assert (
        scheduler._terminalize_stale_localsim_failed_runs(
            trade_date=NEXT,
            broker_backend=LOCAL,
            strategy_id=run.strategy_id,
            limit=10,
            as_of_time=datetime.combine(NEXT, time(15, 11)),
            raise_on_error=True,
        )
        == []
    )
    assert repo.get_simulation_daily_run(later.run_id) == later_before
    assert (paper.snapshots, paper.positions, paper.get_run(later.run_id)) == untouched
    saved.run_payload_json[CARRIER]["audit_sha256"] = "tampered"
    with pytest.raises(DataUnavailableError, match="carrier"):
        _close(scheduler, saved)


def test_committed_terminal_snapshot_repairs_only_lagging_status():
    scheduler, repo, paper, original = _day(DAY, finish=True)
    run = _failed(repo, original)
    paper.runs[run.run_id] = paper.get_run(run.run_id).model_copy(
        update={"status": RunStatus.RUNNING, "completed_at": None},
    )
    assert _close(scheduler, run)["status"] == "SUCCEEDED"
    saved = repo.get_simulation_daily_run(run.run_id)
    assert saved.run_payload_json[CARRIER]["prior_close_committed"]
    assert (
        saved.run_payload_json["local_sim_economic_receipts_v1"]
        == original.run_payload_json["local_sim_economic_receipts_v1"]
    )
    assert paper.get_run(run.run_id).status == RunStatus.SUCCEEDED
    assert _close(scheduler, saved) is None


@pytest.mark.parametrize("status", [Status.INTRADAY_RUNNING, Status.RECONCILING, Status.SUBMITTING])
@pytest.mark.parametrize("race", [None, "new_fact", "wrong_token", "lease_changed", "cancelled"])
@pytest.mark.parametrize("economic", [RunStatus.RUNNING, RunStatus.SUCCEEDED])
def test_active_sweep_owns_the_claimed_version(monkeypatch, status, race, economic):
    scheduler, repo, paper, original = _day(DAY, finish=True)
    key = original.run_id
    repo.update_simulation_daily_run(key, status=status)
    if economic == RunStatus.RUNNING:
        paper.runs[key] = paper.runs[key].model_copy(update={"status": economic, "completed_at": None})
    prior_paper = deepcopy(paper.runs[key])
    scan = dict(trade_date=NEXT, broker_backend=LOCAL, strategy_id=original.strategy_id,
                limit=10, as_of_time=datetime.combine(NEXT, time(15, 10)), raise_on_error=True)
    claim = repo.claim_simulation_retry_attempt

    def take(**kwargs):
        decision = claim(**kwargs)
        assert decision.should_execute and decision.claim_token
        if race == "new_fact":
            repo.update_simulation_daily_run(key, payload_patch={"third_party": 123})
        if race == "cancelled":
            repo.update_simulation_daily_run(key, status=Status.CANCELLED)
        if race == "lease_changed":
            renewed = claim(**{**kwargs, "as_of_time": kwargs["as_of_time"] + timedelta(days=1)})
            assert renewed.claim_token != decision.claim_token
        if race == "wrong_token":
            return replace(decision, claim_token="0" * 64)
        return decision

    monkeypatch.setattr(repo, "claim_simulation_retry_attempt", take)
    if race:
        with pytest.raises(DataUnavailableError) as caught:
            scheduler._terminalize_stale_localsim_active_runs(**scan)
        assert caught.value.context["reason_code"] == "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT"
        assert repo.daily_runs[key].status == (Status.CANCELLED if race == "cancelled" else status)
        assert paper.runs[key] == prior_paper
        assert CARRIER not in repo.daily_runs[key].run_payload_json
        assert "localsim_historical_durable_terminalization_v1" not in repo.daily_runs[key].run_payload_json
        if race == "new_fact":
            assert repo.daily_runs[key].run_payload_json["third_party"] == 123
        if race == "lease_changed":
            assert "simulation_scheduler_retry_claims_v1" in repo.daily_runs[key].run_payload_json
        return
    (result,) = scheduler._terminalize_stale_localsim_active_runs(**scan)
    assert result["previous_status"] == status.value and result["status"] == "SUCCEEDED"
    assert repo.daily_runs[key].status == Status.SUCCEEDED and paper.runs[key].status == RunStatus.SUCCEEDED
    if economic == RunStatus.RUNNING:
        assert repo.daily_runs[key].run_payload_json[CARRIER]["prior_close_committed"]
    else:
        assert paper.runs[key] == prior_paper
        assert repo.daily_runs[key].run_payload_json["localsim_historical_durable_terminalization_v1"]
    assert "simulation_scheduler_retry_claims_v1" not in repo.daily_runs[key].run_payload_json
    assert scheduler._terminalize_stale_localsim_active_runs(**scan) == []


def _missing_mark(**kwargs):
    raise DataUnavailableError("missing price", context={"reason_code": "LOCALSIM_MARK_PRICE_MISSING"})


def _pending_day(monkeypatch):
    # Keep the actual six-slice TWAP plan, economic writer and frozen valuation clock.
    observe = native.FakeLocalSimMarketDataProvider.load_observed_intraday
    zone = timezone(timedelta(hours=8))

    def aware_bars(provider, **kwargs):
        observed = observe(provider, **kwargs)
        return replace(observed, minute_bars=[
            bar.model_copy(update={"bar_time": bar.bar_time.replace(tzinfo=zone)})
            for bar in observed.minute_bars
        ])

    monkeypatch.setattr(native.FakeLocalSimMarketDataProvider, "load_observed_intraday", aware_bars)
    scheduler, repo, paper, run = _day(DAY, finish=True, native_binding=True, pending=True)
    now = datetime.combine(NEXT, time(15, 10), zone)
    monkeypatch.setattr(scheduler, "_scheduler_now", lambda: now)
    scan = dict(trade_date=NEXT, broker_backend=LOCAL, strategy_id=run.strategy_id, limit=10, as_of_time=now)
    return scheduler, repo, paper, run, scan


def _ledger(paper):
    return (paper.runs, paper.positions, paper.snapshots, paper.snapshot_metadata, paper.run_events,
            paper.events, paper.fills, paper.cash_entries)


@pytest.mark.parametrize("available", [True, False])
@pytest.mark.parametrize("race", [None, "cancel_at_claim", "cancel_at_marks", "payload", "takeover"])
@pytest.mark.parametrize("strict,failed", [(True, False), (False, False), (False, True)])
def test_pending_valuation_owns_claim_through_commit(monkeypatch, available, race, strict, failed):
    scheduler, repo, paper, run, scan = _pending_day(monkeypatch)
    if failed:
        run = _failed(repo, run)
    key = run.run_id
    before = deepcopy(_ledger(paper))
    claim = repo.claim_simulation_retry_attempt
    marks = scheduler._local_sim_position_marks
    peer = []
    claims = []
    writes = []
    save = paper.save_positions

    def save_positions(**kwargs):
        writes.append(kwargs["run_id"])
        return save(**kwargs)

    def take(**kwargs):
        decision = claim(**kwargs)
        assert decision.should_execute and decision.claim_token
        claims.append((kwargs, decision.claim_token))
        if race == "cancel_at_claim":
            peer.append(deepcopy(repo.update_simulation_daily_run(key, status=Status.CANCELLED)))
        return decision

    def price(**kwargs):
        if race in {"cancel_at_marks", "payload"}:
            peer.append(deepcopy(repo.update_simulation_daily_run(
                key, status=Status.CANCELLED if race == "cancel_at_marks" else None,
                payload_patch={"third_party": {"keep": True}},
            )))
        elif race == "takeover":
            args, token = claims[-1]
            renewed = claim(**{**args, "as_of_time": args["as_of_time"] + timedelta(days=1)})
            assert renewed.should_execute and renewed.claim_token != token
            peer.append(renewed.run)
        return marks(**kwargs) if available else _missing_mark(**kwargs)

    monkeypatch.setattr(repo, "claim_simulation_retry_attempt", take)
    monkeypatch.setattr(scheduler, "_local_sim_position_marks", price)
    monkeypatch.setattr(paper, "save_positions", save_positions)
    sweep = (scheduler._terminalize_stale_localsim_failed_runs if failed
             else scheduler._terminalize_stale_localsim_active_runs)
    if race and strict:
        with pytest.raises(DataUnavailableError) as caught:
            sweep(**scan, raise_on_error=True)
        assert caught.value.context["reason_code"] == "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT"
    else:
        (result,) = sweep(**scan, raise_on_error=strict)
    current = repo.get_simulation_daily_run(key)
    audit_key = "localsim_historical_valuation_recovery_v1"
    if race:
        if not strict:
            assert result["status"] == "RECOVERY_FAILED" and result["terminalization_succeeded"] is False
            assert result["error"]["context"]["reason_code"] == "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT"
        assert peer == [current] and audit_key not in current.run_payload_json
        assert not writes and before == _ledger(paper)
        return
    assert "simulation_scheduler_retry_claims_v1" not in current.run_payload_json
    assert current.run_payload_json["local_sim_economic_receipts_v1"] == run.run_payload_json["local_sim_economic_receipts_v1"]
    outbox = current.run_payload_json["local_sim_projection_outbox_v1"]
    if available:
        assert result["reason_code"] == "LOCALSIM_HISTORICAL_VALUATION_RECOVERED"
        assert current.status == Status.SUCCEEDED and paper.runs[key].status == RunStatus.SUCCEEDED
        assert outbox["status"] == "PROJECTED" and current.run_payload_json[audit_key]["generation"] == 3
        assert writes == [key] and before[2] != paper.snapshots and len(paper.run_events) == len(before[4]) + 1
        after = deepcopy(_ledger(paper))
        assert sweep(**scan, raise_on_error=strict) == []
        assert _ledger(paper) == after and repo.daily_runs[key] == current
    else:
        assert result["reason_code"] == "LOCALSIM_HISTORICAL_VALUATION_INPUT_NOT_READY"
        assert current.status == Status.INTRADAY_RUNNING and outbox["status"] == "PENDING"
        assert audit_key not in current.run_payload_json
        assert scheduler._terminalize_stale_localsim_active_runs(**scan, raise_on_error=strict) == [result]
        assert not writes and before == _ledger(paper)
        assert "simulation_scheduler_retry_claims_v1" not in repo.daily_runs[key].run_payload_json


@pytest.mark.parametrize("available", [True, False])
def test_pending_valuation_reuses_due_retry_entry(monkeypatch, available):
    scheduler, repo, paper, run, scan = _pending_day(monkeypatch)
    stage = "STALE_LOCALSIM_TERMINALIZATION"
    retry_key = "RECOVERY:" + stage
    repo.record_simulation_retry_failure(
        run_id=run.run_id, retry_key=retry_key,
        source_fingerprint=scheduler._simulation_retry_source_fingerprint(run=run, retry_key=retry_key),
        failure_fingerprint="1" * 64, failure_stage=stage, error={"type": "failure", "message": "failed"},
        as_of_time=scan["as_of_time"] - timedelta(seconds=60), base_delay_seconds=5, max_delay_seconds=10,
    )
    marks = scheduler._local_sim_position_marks

    def price(**kwargs):
        payload = repo.daily_runs[run.run_id].run_payload_json
        entry = payload["simulation_scheduler_retry_control_v1"]["entries"][retry_key]
        assert entry["attempt_lease_until"] and "simulation_scheduler_retry_claims_v1" not in payload
        return marks(**kwargs) if available else _missing_mark(**kwargs)

    monkeypatch.setattr(scheduler, "_local_sim_position_marks", price)
    (result,) = scheduler._terminalize_stale_localsim_active_runs(**scan, raise_on_error=True)
    current = repo.daily_runs[run.run_id]
    assert result["status"] == ("SUCCEEDED" if available else "INTRADAY_RUNNING")
    assert "simulation_scheduler_retry_control_v1" not in current.run_payload_json
    assert paper.runs[run.run_id].status == (RunStatus.SUCCEEDED if available else RunStatus.RUNNING)


@pytest.mark.parametrize("failure", ["retryable", "terminal", "readback", "cancel_at_error", "cancel_at_audit",
                                     "cancel_at_readback", "cancel_at_retry", "cancel_at_clear"])
def test_pending_valuation_errors_and_late_writers(monkeypatch, failure):
    scheduler, repo, paper, run, scan = _pending_day(monkeypatch)
    key = run.run_id
    before = deepcopy(_ledger(paper))
    update = repo.update_simulation_daily_run
    audit = "localsim_historical_valuation_recovery_v1"
    peer = []

    def cancel():
        peer.append(deepcopy(update(key, status=Status.CANCELLED, payload_patch={"owner": "peer"})))

    def fail(**kwargs):
        if failure == "cancel_at_readback":
            cancel()
        if failure == "terminal":
            raise ValueError("invalid projection")
        raise psycopg2.OperationalError("projection interrupted")

    def guarded_write(*args, **kwargs):
        patch = kwargs.get("payload_patch") or {}
        if ((failure == "cancel_at_error" and kwargs.get("status") == Status.FAILED_RETRYABLE)
                or (failure == "cancel_at_audit" and audit in patch)):
            cancel()
        return update(*args, **kwargs)

    monkeypatch.setattr(repo, "update_simulation_daily_run", guarded_write)
    if failure in {"retryable", "terminal", "cancel_at_error"}:
        monkeypatch.setattr(paper, "save_run_event", fail)
    elif failure in {"readback", "cancel_at_readback"}:
        monkeypatch.setattr(paper, "readback_local_sim_projection", fail)
    elif failure in {"cancel_at_retry", "cancel_at_clear"}:
        method = "record_simulation_retry_failure" if failure == "cancel_at_retry" else "clear_simulation_retry_control"
        original = getattr(repo, method)

        def change_before_retry(**kwargs):
            cancel()
            return original(**kwargs)

        monkeypatch.setattr(repo, method, change_before_retry)
        monkeypatch.setattr(scheduler, "_local_sim_position_marks", fail if failure == "cancel_at_retry" else _missing_mark)
    (result,) = scheduler._terminalize_stale_localsim_active_runs(**scan)
    current = repo.daily_runs[key]
    assert result["status"] == "RECOVERY_FAILED" and not result["terminalization_succeeded"]
    assert audit not in current.run_payload_json
    if failure.startswith("cancel_"):
        assert peer == [current]
        assert result["error"]["context"]["reason_code"] == "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT"
    else:
        assert current.status == (Status.FAILED_TERMINAL if failure == "terminal" else Status.FAILED_RETRYABLE)
        assert "simulation_scheduler_retry_control_v1" in current.run_payload_json
        assert "simulation_scheduler_retry_claims_v1" not in current.run_payload_json
        if failure == "readback":
            assert current.run_payload_json["local_sim_projection_readback_failure"]["attempt_count"] == 1
        else:
            assert current.run_payload_json["local_sim_projection_outbox_v1"]["attempt_count"] == 1
    if failure in {"readback", "cancel_at_readback", "cancel_at_audit"}:
        # Independent readback happens after a valid economic commit.
        assert paper.runs[key].status == RunStatus.SUCCEEDED and len(paper.run_events) == len(before[4]) + 1
    else:
        assert _ledger(paper) == before


@pytest.mark.parametrize("race", [None, "cancel", "token", "expired", "version"])
def test_postgres_pending_valuation_locks_before_any_projection(monkeypatch, race):
    from backend.services.simulation_execution.localsim.projection import LocalSimProjectionCommitRequest, LocalSimProjector
    from backend.services.simulation_runtime.repository import LocalSimValuationRecovery, SimulationRuntimeRepository

    _, memory, _, run, scan = _pending_day(monkeypatch)
    now = scan["as_of_time"]
    decision = memory.claim_simulation_retry_attempt(
        run_id=run.run_id, retry_key="test", source_fingerprint="1" * 64, as_of_time=now, lease_seconds=60,
    )
    recovery = LocalSimValuationRecovery(
        decision.run, "test", "f" * 64 if race == "token" else decision.claim_token,
        lambda: now + timedelta(seconds=60 if race == "expired" else 0),
    )
    row = decision.run.model_dump(mode="python")
    if race == "cancel":
        row["status"] = Status.CANCELLED
    if race == "version":
        row["updated_at"] += timedelta(seconds=1)
    trace = []
    conn = MagicMock(autocommit=True)
    cursor = conn.cursor.return_value.__enter__.return_value
    runtime = SimulationRuntimeRepository(conn_factory=lambda: nullcontext(conn))

    def execute(sql, params):
        assert conn.autocommit is False and params[-1] == run.run_id
        if sql.startswith("SELECT"):
            assert "SELECT *" in sql and "FOR UPDATE" in sql
            trace.append("locked")
            cursor.fetchone.return_value = row
        else:
            assert "UPDATE paper_v2.simulation_daily_run" in sql and "RETURNING *" in sql
            trace.append("updated")
            cursor.fetchone.return_value = dict(row, status=params[0], run_payload_json=params[1].adapted,
                                                updated_at=run.updated_at + timedelta(seconds=5))

    cursor.execute.side_effect = execute
    paper = SimpleNamespace(local_sim_economic_transaction=lambda _: runtime._retry_transaction())
    projector = LocalSimProjector(runtime_repository=runtime, paper_repository=paper)
    outbox = row["run_payload_json"]["local_sim_projection_outbox_v1"]
    request = LocalSimProjectionCommitRequest(
        run_id=run.run_id, outbox_id=outbox["outbox_id"], generation=outbox["generation"],
        final_status=Status.SUCCEEDED, projection_result={"generation": 3}, payload_patch={}, payload_unset=(),
        recovery=recovery, apply_paper_projection=lambda: trace.append("paper"), readback=lambda _: trace.append("readback"),
    )
    if race:
        with pytest.raises(DataUnavailableError, match="ownership changed"):
            projector.commit(request)
        assert trace == ["locked"] and conn.rollback.call_count == 1 and not conn.commit.called
        assert recovery.expected_run == decision.run
    else:
        projector.commit(request)
        assert trace == ["locked", "updated", "paper", "readback"] and conn.commit.call_count == 1
        assert recovery.expected_run.status == Status.SUCCEEDED
        assert recovery.expected_run.updated_at == run.updated_at + timedelta(seconds=5)
    assert conn.autocommit is True


@pytest.mark.parametrize("action,fault", [
    (action, fault) for action in ("failure", "clear", "noop")
    for fault in (None, "commit", "missing", "different", "write")
    if action != "noop" or fault in (None, "commit")
])
def test_retry_result_frozen_under_lock(action, fault):
    from backend.services.simulation_runtime.repository import SimulationRuntimeRepository

    _, memory, _, run = _day(DAY, finish=False)
    claimed = memory.claim_simulation_retry_attempt(
        run_id=run.run_id, retry_key="test", source_fingerprint="1" * 64, as_of_time=run.updated_at, lease_seconds=60,
    )
    original = claimed.run if action != "noop" else run
    row = original.model_dump(mode="python")
    conn = MagicMock(autocommit=True)
    cursor = conn.cursor.return_value.__enter__.return_value
    repo = SimulationRuntimeRepository(conn_factory=lambda: nullcontext(conn))
    written = []

    def execute(sql, params):
        assert not conn.autocommit
        if sql.startswith("SELECT"):
            assert "SELECT *" in sql and "FOR UPDATE" in sql
            cursor.fetchone.return_value = row
            return
        assert "UPDATE paper_v2.simulation_daily_run" in sql and "RETURNING *" in sql
        assert action != "noop"
        if fault == "write":
            raise RuntimeError("write failed")
        result = dict(row, run_payload_json=params[0].adapted, updated_at=original.updated_at + timedelta(seconds=2))
        written.append(deepcopy(result))
        if fault == "different":
            result["status"] = Status.CANCELLED
        cursor.fetchone.return_value = None if fault == "missing" else result

    def commit():
        assert not conn.autocommit
        if fault == "commit":
            raise RuntimeError("commit failed")
        row.update(status=Status.CANCELLED, run_payload_json={"peer": 1})

    cursor.execute.side_effect = execute
    conn.commit.side_effect = commit
    repo.get_simulation_daily_run = lambda _: repo._daily_run_from_row(row)
    args = dict(run_id=run.run_id, retry_key="test",
                expected_claim_token=claimed.claim_token if action != "noop" else None)
    if action == "failure":
        call = repo.record_simulation_retry_failure
        args.update(source_fingerprint="1" * 64, failure_fingerprint="2" * 64, failure_stage="unit",
                    error={"type": "failure", "message": "failed"}, as_of_time=run.updated_at,
                    base_delay_seconds=5, max_delay_seconds=10)
    else:
        call = repo.clear_simulation_retry_control
    if fault:
        with pytest.raises((RuntimeError, DataUnavailableError)):
            call(**args)
        assert conn.rollback.call_count == 1 and conn.commit.call_count == int(fault == "commit")
    else:
        returned = call(**args)
        assert returned == (repo._daily_run_from_row(written[0]) if written else original)
        assert repo.get_simulation_daily_run(run.run_id).status == Status.CANCELLED
        assert cursor.execute.call_count == (1 if action == "noop" else 2)
        assert conn.commit.call_count == 1 and not conn.rollback.called
    assert conn.autocommit is True


def test_postgres_claim_returns_the_locked_version_without_an_unlocked_reread():
    from backend.services.simulation_runtime.repository import SimulationRuntimeRepository

    _, _, _, day = _day(DAY, finish=True)
    conn = MagicMock()
    conn.autocommit = True
    cursor = conn.cursor.return_value.__enter__.return_value
    repo = SimulationRuntimeRepository(conn_factory=lambda: nullcontext(conn))
    row = day.model_dump(mode="python")

    def execute(sql, params):
        assert conn.autocommit is False
        if sql.startswith("SELECT"):
            assert "FOR UPDATE" in sql and "SELECT *" in sql
            cursor.fetchone.return_value = row
        else:
            assert "UPDATE paper_v2.simulation_daily_run" in sql and "RETURNING *" in sql
            cursor.fetchone.return_value = dict(row, run_payload_json=params[0].adapted,
                                                updated_at=day.updated_at + timedelta(seconds=1))

    cursor.execute.side_effect = execute
    decision = repo.claim_simulation_retry_attempt(run_id=day.run_id, retry_key="test", source_fingerprint="1" * 64,
                                                   as_of_time=day.updated_at, lease_seconds=60)
    assert decision.run.updated_at == day.updated_at + timedelta(seconds=1)
    assert decision.claim_token and cursor.execute.call_count == 2
    assert conn.autocommit is True and conn.commit.call_count == 1

    # The simulation-only recovery path must not overwrite a newer row either.
    cursor.execute.reset_mock()
    with pytest.raises(DataUnavailableError) as caught:
        repo.update_simulation_daily_run(day.run_id, status=Status.SUCCEEDED, expected_run=decision.run)
    assert caught.value.context["detail"] == "concurrent run change"
    assert conn.autocommit is True and conn.rollback.call_count == 1
    assert cursor.execute.call_count == 1 and conn.commit.call_count == 1


@pytest.mark.parametrize(
    "fault", ["basis", "positions", "projection", "concurrent", "not_terminal", "receipt", "rollback"]
)
def test_cross_day_failure_preserves_both_runs(monkeypatch, fault):
    scheduler, repo, paper, run, later = _pair()
    if fault == "basis":
        later.run_payload_json["target_equity_basis"]["cash"] += 1
    elif fault == "positions":
        fills = paper.list_fills_for_run(later.run_id)
        assert fills
        fills[0]["quantity"] += 1
        monkeypatch.setattr(paper, "list_fills_for_run", lambda _: fills)
    elif fault == "projection":
        paper.snapshot_metadata[(later.strategy_id, NEXT)]["local_sim_economic_hash"] = "tampered"
    elif fault == "concurrent":
        repo.update_simulation_daily_run(run.run_id, payload_patch={"new_fact": True})
    elif fault == "not_terminal":
        repo.update_simulation_daily_run(later.run_id, status=Status.INTRADAY_RUNNING)
    elif fault == "receipt":
        later.run_payload_json["local_sim_projection_receipts_v1"] = {}
    else:

        def reject(*a, **kw):
            assert paper.get_run(run.run_id).status == RunStatus.FAILED
            raise DataUnavailableError("simulated second write failure")

        monkeypatch.setattr(repo, "update_simulation_daily_run", reject)
    before = deepcopy((repo.daily_runs, paper.runs, paper.snapshots))
    with pytest.raises(DataUnavailableError):
        _close(scheduler, run)
    assert before == (repo.daily_runs, paper.runs, paper.snapshots)


@pytest.mark.parametrize("which", ["original", "successor"])
@pytest.mark.parametrize("fault", ["portfolio_id", "quantity", "avg_cost", "trade_date", "price", "metadata",
                                   "order_id", "cash", "extra", "missing_prefix", "prelock"])
def test_settlement_rejects_changed_economic_details(monkeypatch, which, fault):
    scheduler, repo, paper, run, later = _pair()
    key = (run if which == "original" else later).run_id
    positions, fills, cash = paper.positions[key], paper.fills[key], paper.cash_entries[key]
    if fault in ("portfolio_id", "quantity", "avg_cost", "trade_date"):
        changes = {"portfolio_id": "other", "quantity": positions[0].quantity + 1,
                   "avg_cost": positions[0].avg_cost + 1, "trade_date": DAY - timedelta(days=1)}
        positions[0] = positions[0].model_copy(update={fault: changes[fault]})
    elif fault in ("price", "metadata", "order_id"):
        changes = {"price": fills[0].price + 1, "metadata": {"algo_code": "other"}, "order_id": "other"}
        fills[0] = fills[0].model_copy(update={fault: changes[fault]})
    elif fault == "cash":
        cash[0] = replace(cash[0], notional=cash[0].notional + 1)
    elif fault == "extra":
        fills.append(fills[0].model_copy(update={"fill_id": "extra"}))
        cash.append(replace(cash[0], fill_id="extra"))
    elif fault == "missing_prefix":
        del fills[0], cash[0]
    else:
        transaction = paper.local_sim_economic_transaction

        @contextmanager
        def drift(run_id):
            fills[0] = fills[0].model_copy(update={"price": fills[0].price + 1})
            with transaction(run_id) as conn:
                yield conn

        monkeypatch.setattr(paper, "local_sim_economic_transaction", drift)
    before = deepcopy((repo.daily_runs, paper.runs, paper.snapshots, paper.positions, paper.fills, paper.cash_entries))
    if fault == "prelock":
        before[4][key][0].price += 1
    early_readback = fault == "missing_prefix" and which == "original"
    with pytest.raises(InvalidStateTransitionError if early_readback else DataUnavailableError) as caught:
        _close(scheduler, run)
    assert caught.value.context["reason_code"] == (
        "LOCALSIM_ECONOMIC_FACT_READBACK_FAILED" if early_readback else "LOCALSIM_HISTORICAL_SUCCESSOR_CONFLICT"
    )
    assert before == (repo.daily_runs, paper.runs, paper.snapshots, paper.positions, paper.fills, paper.cash_entries)
    assert CARRIER not in repo.daily_runs[run.run_id].run_payload_json


def _sql_facts(paper, day, table):
    run_id = day.run_id
    if table == "positions":
        payload = day.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]
        marks = {mark["symbol"]: mark["price"] for mark in payload["marks"]}
        return [dict(item.model_dump(), run_id=run_id, trade_date=day.trade_date, market_price=marks[item.symbol],
                     market_value=item.quantity * marks[item.symbol], metadata={"position_trade_date": item.trade_date.isoformat()})
                for item in paper.positions[run_id]]
    if table == "fills":
        tz = timezone(timedelta(hours=8))
        return [dict(item.model_dump(), run_id=run_id, trade_time=item.trade_time.replace(tzinfo=tz),
                     bar_time=item.bar_time.replace(tzinfo=tz), intended_price=None, fill_market_context=None)
                for item in paper.fills[run_id]]
    assert table == "cash_ledger"
    rows = [dict(asdict(item), run_id=run_id) for item in paper.cash_entries[run_id]]
    for row in rows:
        for key in ("notional", "fee", "cash_delta", "cash_after"):
            row[key] = row[key].quantize(Decimal("0.000001"))
    return rows


@pytest.mark.parametrize("miss", [None, "run", "simulation_daily_run", "positions", "fills", "cash_ledger",
                                  "session_date", "lot_date", "market_price", "market_value", "price", "cash_delta"])
def test_status_sql_is_bound_to_old_day_only_and_checks_each_write(monkeypatch, miss):
    scheduler, repo, paper, run, later = _pair()
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    writes = []
    reads = []

    def execute(sql, params):
        if sql.strip().startswith("SELECT"):
            assert "FOR UPDATE" in sql
            day = repo.get_simulation_daily_run(params[0])
            table = sql.split("FROM paper_v2.")[1].split()[0]
            reads.append((day.run_id, table))
            if table != "simulation_daily_run":
                assert "WHERE run_id = %s" in sql
                rows = _sql_facts(paper, day, table)
                if table == miss and day == later:
                    rows[0]["run_id"] = run.run_id
                if table == "positions" and day == run:
                    if miss == "session_date":
                        rows[0]["trade_date"] = later.trade_date
                    elif miss == "lot_date":
                        rows[0]["metadata"]["position_trade_date"] = later.trade_date.isoformat()
                    elif miss in ("market_price", "market_value"):
                        rows[0][miss] += 1
                if table == "fills" and day == later and miss == "price":
                    rows[0]["price"] += 1
                if table == "cash_ledger" and day == later and miss == "cash_delta":
                    rows[0]["cash_delta"] += Decimal("0.000001")
                cursor.fetchall.return_value = rows
                return
            assert "FOR UPDATE OF d, r, s" in sql
            snap = paper.snapshots[day.run_id]
            cursor.fetchone.return_value = dict(
                day=day,
                portfolio_id=day.strategy_id,
                trade_date=day.trade_date,
                paper_status=paper.get_run(day.run_id).status.value,
                metadata=paper.snapshot_metadata[(day.strategy_id, day.trade_date)],
                snapshot_time=snap.snapshot_time,
                cash=snap.cash,
                market_value=snap.market_value,
                nav=snap.nav,
            )
            return
        assert sql.strip().startswith("UPDATE paper_v2.") and "WHERE run_id = %s AND status =" in sql
        table = sql.split()[1].split(".")[1]
        writes.append(table)
        assert params[2 if table == "run" else 3] == run.run_id and later.run_id not in params
        cursor.rowcount = 0 if table == miss else 1

    cursor.execute.side_effect = execute
    monkeypatch.setattr(paper, "local_sim_economic_transaction", lambda _: nullcontext(conn))
    monkeypatch.setattr(repo, "_daily_run_from_row", lambda row: row["day"], raising=False)
    if miss:
        with pytest.raises(DataUnavailableError, match="proof"):
            _close(scheduler, run)
    else:
        assert _close(scheduler, run)["status"] == "FAILED_TERMINAL"
    days = (run,) if miss in ("session_date", "lot_date", "market_price", "market_value") else (run, later)
    assert reads == [(run.run_id, "simulation_daily_run"), (later.run_id, "simulation_daily_run")] + [
        (day.run_id, table) for day in days for table in ("positions", "fills", "cash_ledger")]
    if miss not in (None, "run", "simulation_daily_run"):
        assert not writes
    else:
        assert writes == (["run"] if miss == "run" else ["run", "simulation_daily_run"])


def test_legacy_null_group_requires_the_frozen_native_binding():
    scheduler, repo, _, run = _day(DAY, finish=False, native_binding=True)
    plan = repo.get_execution_plan(run.execution_plan_id)
    binding = repo.bindings[run.binding_id]
    assert run.account_group_id == run.strategy_id
    inputs = dict(run=run, plan=plan, binding=binding, runtime_release=repo.releases[run.release_id])
    assert plan.account_group_id is None
    check = scheduler._validate_historical_localsim_recovery_identity
    check(**inputs)
    check(**{**inputs, "run": run.model_copy(update={"account_group_id": None})})
    assert plan.account_group_id is None
    for key, field, value in (
        ("plan", "strategy_id", "other"),
        ("plan", "account_group_id", "other"),
        ("plan", "binding_hash", "changed"),
        ("plan", "selection_evidence_hash", "changed"),
        ("plan", "portfolio_id", "other"),
        ("plan", "package_id", "other"),
        ("run", "account_group_id", "other"),
        ("binding", "broker_account_id", "other"),
        ("binding", "binding_config_json", {}),
        ("binding", "account_group_id", "other"),
        ("runtime_release", "manifest_sha256", "other"),
        ("plan", "strategy_slot_id", "other"),
    ):
        with pytest.raises(DataUnavailableError) as exc:
            check(**{**inputs, key: inputs[key].model_copy(update={field: value})})
        assert exc.value.context["reason_code"] == "LOCALSIM_HISTORICAL_RECOVERY_IDENTITY_CONFLICT"


@pytest.mark.parametrize("changed", [False, True])
def test_close_expiry_owns_one_transition_even_when_new_bar_does_not_change_wait(monkeypatch, changed):
    from backend.services.simulation_execution.localsim import LocalSimBackend
    from backend.services.simulation_runtime.repository import _merge_local_sim_state_batch

    _, repo, _, run = _day(DAY, finish=False)
    state = next(x for x in repo.list_local_sim_execution_states(run.run_id) if not x.is_terminal)
    broker = object.__new__(SchedulerLocalSimBackend)
    broker._lock = RLock()

    def wait(item, quantity):
        return broker._waiting_execution_state(
            state=item,
            runtime_status=native.LocalSimExecutionRuntimeStatus.WAITING_FOR_CAPITAL,
            reason_code="LOCALSIM_WAITING_FOR_SELL_PROCEEDS",
            context={"waiting_quantity": quantity},
        )

    prior = wait(state, 700)
    broker.export_execution_snapshot = lambda: {"execution_states": [prior]}
    closing = datetime.combine(DAY, time(15))
    kwargs = dict(
        observed_bars=[SimpleNamespace(bar_time=closing)],
        as_of_time=closing,
        market_context={},
        increment_sequence=False,
    )
    incoming = wait(prior, 600 if changed else 700)
    key = "local_sim_execution_states_v1"

    def commit(item):
        return _merge_local_sim_state_batch(
            run_id=run.run_id,
            payload={key: {prior.state_id: prior.model_dump(mode="json")}},
            states=[item],
            expected_versions={prior.state_id: (prior.sequence, prior.state_hash)},
        )

    if not changed:
        with pytest.raises(InvalidStateTransitionError, match="advance by exactly one"):
            commit(LocalSimBackend._expire_residual_after_complete_close(broker, state=incoming, **kwargs))

    def close(self, *, as_of_time):
        return self._expire_residual_after_complete_close(state=incoming, **kwargs)

    monkeypatch.setattr(LocalSimBackend, "advance_realtime_execution", close)
    terminal = broker.advance_realtime_execution(as_of_time=closing)
    assert terminal.sequence == prior.sequence + 1 and terminal.is_terminal
    assert terminal.remaining_quantity == prior.remaining_quantity
    assert commit(terminal)[key][prior.state_id]["state_hash"] == terminal.state_hash
    assert not hasattr(broker, "_closing_predecessors")


def test_selection_progress_excludes_queue_and_only_verified_nodes_renew(monkeypatch):
    clock = [1230.0]
    monkeypatch.setattr(selection_progress, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    tracker = selection_progress.SelectionProgress(queued=0, timeout=600, local_sim=True)
    assert tracker.snapshot(1230)["expired_budget"] is None

    def worker():
        for _ in range(10):
            clock[0] += 240
            assert tracker.snapshot(clock[0])["expired_budget"] is None
            selection_progress.node_completed()

    tracker.run(worker)
    selection_progress.node_completed()
    stats = tracker.snapshot(9999)
    assert stats["queue_seconds"] == 1230 and stats["execution_seconds"] == 2400
    assert stats["worker_phase"] == "FINISHED" and stats["completed_nodes"] == 10
    assert stats["expired_budget"] is None


@pytest.fixture
def selection_pool(monkeypatch):
    from backend.services.simulation_runtime import scheduler as module

    now = [0.0]
    clock = SimpleNamespace(monotonic=lambda: now[0])
    monkeypatch.setattr(selection_progress, "time", clock)
    monkeypatch.setattr(module, "monotonic_time", clock)
    release, binding, _, repo = native._release_and_bindings()
    scheduler = Scheduler(repository=repo, selection_service=native.FakeSelectionService(release),
                          selection_inference_timeout_seconds=600, selection_inference_max_workers=1)
    monkeypatch.setattr(scheduler, "_authoritative_selection_artifact_exists", lambda **kw: False)

    def dispatch(day=DAY):
        return scheduler._run_auto_generated_selection_nonblocking(
            binding=binding,
            runtime_release=release,
            trade_date=day,
            data_source="DB_HISTORICAL",
            runtime_config={},
            created_by="unit-test",
        )

    try:
        yield scheduler, dispatch, now
    finally:
        scheduler.shutdown_selection_inference()


@pytest.mark.parametrize("poll", [True, False, "timer"])
def test_queue_deadline_prevents_worker_start_even_without_poll(monkeypatch, selection_pool, poll):
    scheduler, dispatch, now = selection_pool
    release = Event()
    pool = scheduler._selection_inference_executor
    blocker = pool.submit(release.wait, 5)
    worker = MagicMock()
    monkeypatch.setattr(scheduler, "_run_selection_sync", worker)
    timers = []
    if poll == "timer":
        def make_timer(delay, callback):
            timers.append((delay, callback))
            return MagicMock()

        monkeypatch.setattr("threading.Timer", make_timer)
    try:
        with pytest.raises(DataUnavailableError):
            dispatch()
        entry = next(iter(scheduler._selection_inference_inflight.values()))
        now[0] = 3600
        if poll:
            if poll == "timer":
                timers[0][1]()
                assert entry.future.cancelled() and not scheduler._selection_inference_inflight
            with pytest.raises(ArtifactGenerationFailedError) as timeout:
                dispatch()
            assert entry.future.cancelled()
        else:
            release.set()
            assert isinstance(entry.future.exception(timeout=2), selection_progress.SelectionBudgetExpired)
            with pytest.raises(ArtifactGenerationFailedError) as timeout:
                dispatch()
        assert timeout.value.context["expired_budget"] == "QUEUE"
        assert timeout.value.context["worker_started_at"] is None
        assert not scheduler._selection_inference_inflight and not scheduler._selection_inference_completed
    finally:
        release.set()
    assert blocker.result(timeout=2)
    pool.submit(lambda: None).result(timeout=2)
    worker.assert_not_called()


@pytest.mark.parametrize("boundary", ["complete", "start"])
@pytest.mark.parametrize("budget", ["NO_PROGRESS", "EXECUTION"])
def test_verified_node_boundary_stops_before_further_inference(monkeypatch, budget, boundary):
    from backend.services.simulation_runtime.localsim_selection_inference import LocalSimSharedInferenceProvider

    now = [0.0]
    monkeypatch.setattr(selection_progress, "time", SimpleNamespace(monotonic=lambda: now[0]))
    tracker = selection_progress.SelectionProgress(queued=0, timeout=600, local_sim=True)
    advanced = []

    def worker():
        if budget == "EXECUTION":
            for _ in range(7):
                now[0] += 500
                selection_progress.node_completed()
            now[0] = 3600
        else:
            now[0] = 600
        if boundary == "complete":
            selection_progress.node_completed()
        else:
            LocalSimSharedInferenceProvider._run_workspaces(None, {}, trade_date=DAY, cutoff_date=None)
        advanced.append("unexpected")

    with pytest.raises(selection_progress.SelectionBudgetExpired) as caught:
        tracker.run(worker)
    assert caught.value.context["expired_budget"] == budget
    assert not advanced and tracker.nodes == (7 if budget == "EXECUTION" else 0)
    assert tracker.snapshot(5000)["worker_phase"] == "FINISHED"


@pytest.mark.parametrize("finish_kind", ["late_result", "late_error", "late_node"])
def test_running_timeout_keeps_owner_and_reports_both_stages(monkeypatch, selection_pool, finish_kind):
    scheduler, dispatch, now = selection_pool
    started, finish = Event(), Event()
    calls = []

    def worker(**kwargs):
        calls.append(kwargs["trade_date"])
        started.set()
        assert finish.wait(5)
        if finish_kind == "late_error":
            raise ValueError("selection integrity failure")
        if finish_kind == "late_node":
            selection_progress.node_completed()
            pytest.fail("advanced a node after timeout")
        return object()

    monkeypatch.setattr(scheduler, "_run_selection_sync", worker)
    try:
        with pytest.raises(DataUnavailableError):
            dispatch()
        assert started.wait(2)
        entry = next(iter(scheduler._selection_inference_inflight.values()))
        monkeypatch.setattr(scheduler, "_authoritative_selection_artifact_exists", lambda **kw: True)
        for instant, budget in [(600, "NO_PROGRESS"), (601, "NO_PROGRESS"), (3600, "EXECUTION")]:
            now[0] = instant
            with pytest.raises(ArtifactGenerationFailedError) as timeout:
                dispatch()
            assert timeout.value.context["expired_budget"] == budget
            assert timeout.value.context["worker_phase"] == "RUNNING"
            assert scheduler._selection_inference_inflight[entry.key] is entry
        assert timeout.value.context["expired_budgets"] == ["NO_PROGRESS", "EXECUTION"]
    finally:
        finish.set()
    entry.future.exception(timeout=3)
    if finish_kind == "late_error":
        with pytest.raises(ValueError, match="integrity"):
            dispatch()
    else:
        with pytest.raises(ArtifactGenerationFailedError) as caught:
            dispatch()
        assert caught.value.context["expired_budget"] == "EXECUTION"
        assert caught.value.context["worker_phase"] == "FINISHED"
    assert calls == [DAY] and not scheduler._selection_inference_inflight and not scheduler._selection_inference_completed


@pytest.mark.parametrize("kind", ["success", "timeout", "failure"])
def test_unpolled_completion_reaped_across_days(monkeypatch, selection_pool, caplog, kind):
    scheduler, dispatch, now = selection_pool
    finish = Event()
    started = Event()
    calls = []
    timers = []

    def timer(delay, callback):
        timers.append((delay, callback))
        return MagicMock()

    def worker(**kwargs):
        calls.append(kwargs["trade_date"])
        started.set()
        assert finish.wait(5)
        if kind == "failure":
            raise ValueError("late error")
        return object()

    monkeypatch.setattr("threading.Timer", timer)
    monkeypatch.setattr(scheduler, "_run_selection_sync", worker)
    try:
        with pytest.raises(DataUnavailableError):
            dispatch()
        assert started.wait(2)
        if kind != "success":
            now[0] = 601
    finally:
        finish.set()
    scheduler._selection_inference_executor.submit(lambda: None).result(timeout=2)
    assert scheduler._selection_inference_status()["in_flight_count"] == 0
    assert len(scheduler._selection_inference_completed) == 1
    if kind != "success":
        assert "NO_PROGRESS" in caplog.text
        assert ("ValueError" if kind == "failure" else "ArtifactGenerationFailedError") in caplog.text
    (delay, expire), = timers
    now[0] += delay + 86400
    expire()
    assert scheduler._selection_completion_timer is None and not scheduler._selection_inference_completed
    assert calls == [DAY]
