"""In-memory LocalSIM regression cases. No live selection, broker or database."""

from copy import deepcopy
from datetime import datetime, time, timedelta
from threading import Event, RLock
from types import SimpleNamespace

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


def _day(day, *, finish, cash=100_000, positions=None, native_binding=False):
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
    assert run.status == (Status.SUCCEEDED if finish else Status.INTRADAY_RUNNING)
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


def _pair():
    scheduler, repo, paper, original = _day(DAY, finish=False)
    failed = _failed(repo, original)
    prior = original.run_payload_json["local_sim_persistence"]
    positions = original.run_payload_json["local_sim_projection_outbox_v1"]["projection_payload"]["positions"]
    _, later_repo, later_paper, later = _day(
        NEXT,
        finish=True,
        cash=prior["cash"],
        positions={v["symbol"]: native.PositionLot.model_validate(v) for v in positions},
    )
    # Import a separately committed session, modelling a restart that skipped the failed close.
    for name in ("bindings", "releases", "execution_plans", "daily_runs", "daily_run_key_index"):
        getattr(repo, name).update(getattr(later_repo, name))
    for name, records in vars(later_paper).items():
        if isinstance(records, dict):
            getattr(paper, name).update(records)
        elif isinstance(records, list):
            getattr(paper, name).extend(records)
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


@pytest.mark.parametrize("miss", [None, "run", "simulation_daily_run"])
def test_status_sql_is_bound_to_old_day_only_and_checks_each_write(monkeypatch, miss):
    from contextlib import nullcontext
    from unittest.mock import MagicMock

    scheduler, repo, paper, run, later = _pair()
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    writes = []
    reads = []

    def execute(sql, params):
        if sql.strip().startswith("SELECT"):
            reads.append(params[0])
            assert "FOR UPDATE" in sql
            day = repo.get_simulation_daily_run(params[0])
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
    assert reads == [run.run_id, later.run_id]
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
    assert tracker.snapshot(3600)["expired_budget"] == "QUEUE"

    def worker():
        for _ in range(10):
            clock[0] += 240
            assert tracker.snapshot(clock[0])["expired_budget"] is None
            selection_progress.node_completed()
        assert tracker.snapshot(clock[0] + 600)["expired_budget"] == "NO_PROGRESS"
        assert tracker.snapshot(4830)["expired_budget"] == "EXECUTION"

    tracker.run(worker)
    selection_progress.node_completed()
    stats = tracker.snapshot(9999)
    assert stats["queue_seconds"] == 1230 and stats["execution_seconds"] == 2400
    assert stats["worker_phase"] == "FINISHED" and stats["completed_nodes"] == 10
    assert stats["expired_budget"] is None


@pytest.mark.parametrize("fail", [True, False])
def test_real_timeout_rejoins_one_future_until_result_or_worker_error(monkeypatch, fail):
    release, binding, _, repo = native._release_and_bindings()
    scheduler = Scheduler(repository=repo, selection_service=native.FakeSelectionService(release))
    started, finish = Event(), Event()
    calls = []
    sentinel = object()

    def worker(**kwargs):
        calls.append(kwargs["binding"].binding_id)
        started.set()
        assert finish.wait(5)
        if fail:
            raise ValueError("selection integrity failure")
        return sentinel

    monkeypatch.setattr(scheduler, "_run_selection_sync", worker)
    monkeypatch.setattr(scheduler, "_authoritative_selection_artifact_exists", lambda **kw: False)

    def dispatch():
        return scheduler._run_auto_generated_selection_nonblocking(
            binding=binding,
            runtime_release=release,
            trade_date=DAY,
            data_source="DB_HISTORICAL",
            runtime_config={},
            created_by="unit-test",
        )

    try:
        with pytest.raises(DataUnavailableError):
            dispatch()
        assert started.wait(2)
        entry = next(iter(scheduler._selection_inference_inflight.values()))
        entry.progress.last -= 601
        with pytest.raises(ArtifactGenerationFailedError) as timeout:
            dispatch()
        assert timeout.value.context["expired_budget"] == "NO_PROGRESS"
        with pytest.raises(DataUnavailableError) as pending:
            dispatch()
        assert pending.value.context["timed_out"] is True
        assert pending.value.context["worker_phase"] == "RUNNING"
        finish.set()
        entry.future.exception(timeout=3)
        if fail:
            with pytest.raises(ValueError, match="integrity"):
                dispatch()
        else:
            assert dispatch() is sentinel
        assert calls == [binding.binding_id] and not scheduler._selection_inference_inflight
    finally:
        finish.set()
        scheduler.shutdown_selection_inference()
