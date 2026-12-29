"""Isolated ledger -> scheduler -> selection -> publication boundary tests."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from backend.services.advisory_forward.input_readiness import AdvisoryInputReadiness
from backend.services.advisory_forward.models import AdvisoryForwardRunV1
from backend.services.advisory_forward.repository import AdvisoryForwardPGRepository
from backend.services.advisory_forward.scheduler import AdvisoryForwardScheduler
from backend.services.advisory_forward.service import AdvisoryForwardService
from backend.services.advisory_program import AdvisoryProgramService
from backend.services.data_integrity import inputs
from backend.services.data_integrity.catalog import CN, RULE_VERSION, SCOPE_VERSION, obligations
from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
from backend.services.data_integrity.contracts import DENSE_TRADED_BASIS
from backend.services.data_integrity.service import DailyIntegrityService
from backend.services.strategy_package.live_inference import WslStrategyPackageInferenceProvider
from backend.services.trading_core.errors import DataUnavailableError
from backend.tests.advisory_model_first.test_forward_boundaries import _Calendar, _Programs, _Repository, _program
from backend.tests.advisory_model_first.test_forward_postgres import _Connection, _publication_inputs

DAY = date(2026, 8, 14)  # Friday
PAST = date(2026, 8, 13)
TARGET = date(2026, 8, 17)
PACKAGE = "pkg_plan"


def _row(dataset, day=DAY, revision=1):
    return dict(dataset=dataset, trade_date=day, validation_status="VALID", validation_id=f"v{revision}",
                scope_version=SCOPE_VERSION, rule_version=RULE_VERSION, data_revision=revision,
                validated_revision=revision, metadata={"validation": {"checks": {"coverage_basis": DENSE_TRADED_BASIS}}})


class Ledger(DailyIntegrityService):
    def __init__(self):
        super().__init__(repository=self)
        self.now = datetime.combine(DAY, time(17, 52), CN)
        self.rows = {(DAY, o.dataset): _row(o.dataset) for o in obligations()[0] if o.lag_trading_days == 0}
        self.rows[PAST, "adj_factor"] = _row("adj_factor", PAST)
        self.datasets = {}
        self.reads = []
        self.active = False
        self.snapshots = 0

    @contextmanager
    def transaction(self, *, readonly):
        assert readonly and not self.active
        self.active = True
        self.snapshots += 1
        try:
            yield self
        finally:
            self.active = False

    def _read(self, conn, start, end):
        assert self.active and conn is self and start == end == DAY
        return {DAY: True, TARGET: True}, [], {}, self.rows

    def _day(self, day, calendar, schedules, summaries, partitions, now):
        return super()._day(day, calendar, schedules, summaries, partitions, self.now)

    def readiness(self, *, data_date, consumer, binding_id, _snapshot):
        assert self.active and _snapshot[0] is self
        assert data_date == str(DAY) and consumer == "ADVISORY"
        self.reads.append(binding_id)
        deps = ConsumerDependencies(self.datasets.get(binding_id, ("adj_factor",)), ("close",), 2, "dep")
        result = project_readiness(deps, [PAST, DAY], self.rows, pit_binding={"universe_key": "canonical"})
        return dict(result, consumer=consumer, binding_id=binding_id, manifest_sha256="a" * 64,
                    data_date=data_date, fact_date=data_date)


@pytest.fixture
def case(monkeypatch):
    ledger = Ledger()
    repo = _Repository()
    programs = _Programs(_program("plan"))
    wsl = Mock()
    monkeypatch.setattr(WslStrategyPackageInferenceProvider, "run", wsl)
    original = programs.prepare_forward_selection

    def selection(pid, **kwargs):
        assert not ledger.active
        assert kwargs["decision_as_of_trade_date"] == DAY and kwargs["target_trade_date"] == TARGET
        for package_id in kwargs["input_bindings"]:
            WslStrategyPackageInferenceProvider().run(workspace=package_id, trade_date=TARGET, cutoff_date=DAY)
        return original(pid, **kwargs)

    programs.prepare_forward_selection = Mock(side_effect=selection)
    repo.begin_attempt = Mock(wraps=repo.begin_attempt)
    repo.wait_for_inputs = Mock(wraps=repo.wait_for_inputs)
    repo.commit_publication = Mock(wraps=repo.commit_publication)
    repo.pending_publications = lambda before, **_: (
        [repo.run] if repo.run and repo.run["publication_status"] != "PUBLISHED" and DAY < before else [])
    repo.get = lambda rid: {"forward_run": repo.run, "model_observation": {"status": "UNAVAILABLE"}}
    extras = SimpleNamespace(run_once=Mock(return_value={"status": "OK"}))
    service = AdvisoryForwardService(
        repository=repo, program_service=programs, input_readiness=AdvisoryInputReadiness(ledger),
        model_service=SimpleNamespace(model_root=lambda: ""), calendar=_Calendar(), now_provider=lambda: ledger.now,
        after_close_hour=16, after_close_minute=30, entry_price_service=extras, entry_value_service=extras,
        lstm_shadow_service=extras, sector_price_service=extras,
    )
    scheduler = AdvisoryForwardScheduler(service=service, notification_service=extras)
    return SimpleNamespace(ledger=ledger, repo=repo, programs=programs, service=service, wsl=wsl,
                           scheduler=scheduler, poll=lambda: scheduler.run_once()["results"][0])


def _no_attempt(case):
    case.repo.begin_attempt.assert_not_called()
    case.programs.prepare_forward_selection.assert_not_called()
    case.wsl.assert_not_called()
    case.repo.commit_publication.assert_not_called()


def test_partial_day_uses_only_daily_ledger_then_reuses_original_run_across_entrypoints(case, monkeypatch):
    from backend.routers import advisory

    monkeypatch.setattr(advisory, "advisory_forward_scheduler", case.scheduler)
    rows = case.ledger.rows
    rows[DAY, "adj_factor"]["data_revision"] = 2
    rows[DAY, "sector_data"]["validation_status"] = "INCOMPLETE"
    del rows[DAY, "daily_basic"]
    # Drive exactly one iteration of the real loop, without a thread or sleep.
    stop = case.scheduler._stop_event
    monkeypatch.setattr(stop, "wait", lambda _: stop.set())
    case.scheduler._run_loop()
    result = case.scheduler.status()["last_result"]["results"][0]
    assert result["status"] == "WAITING_DATA" and result["context"]["state"] == "PARTIAL"
    assert result["context"]["package_ids"] == [PACKAGE]
    blocked = {b["dataset"]: b for b in result["context"]["blockers"]}
    assert blocked["sector_data"]["state"] == "INCOMPLETE"
    assert blocked["adj_factor"]["state"] == "UNVERIFIED"
    assert blocked["daily_basic"]["state"] == "NOT_DUE" and blocked["daily_basic"]["due_at"]
    assert advisory.run_forward_once()["results"][0] == result
    assert case.ledger.reads == [] and case.ledger.snapshots == 2
    assert case.repo.run["attempt_count"] == 1 and case.repo.wait_for_inputs.call_count == 1
    _no_attempt(case)
    for name in blocked:
        rows[DAY, name] = _row(name, revision=2)
    published = case.poll()
    assert published["status"] == "PUBLISHED" and published["forward_run_id"] == result["forward_run_id"]
    assert advisory.run_forward_once()["results"][0]["status"] == "IDEMPOTENT_REPLAY"
    assert case.ledger.reads == [PACKAGE] and case.ledger.snapshots == 3
    case.wsl.assert_called_once_with(workspace=PACKAGE, trade_date=TARGET, cutoff_date=DAY)
    case.repo.begin_attempt.assert_called_once()
    case.repo.commit_publication.assert_called_once()
    assert case.repo.commit_publication.call_args.kwargs["require_before_open"] is True


@pytest.mark.parametrize("full", [True, False])
def test_real_daily_flags_and_lagged_obligations(case, full):
    lagged = {o.dataset for o in obligations()[0] if o.lag_trading_days}
    assert lagged == {"margin_detail", "etf_share_size"}
    if full:
        for name in lagged:
            case.ledger.rows[DAY, name] = _row(name)
    with case.ledger.advisory_snapshot(DAY) as (daily, _):
        assert daily["all_sync_complete"] is full and daily["same_day_complete"] is (not full)
    assert case.poll()["status"] == "PUBLISHED"
    case.wsl.assert_called_once()


def test_required_lagged_partition_and_missing_history_keep_refs_but_never_launch(case):
    case.ledger.datasets[PACKAGE] = ("adj_factor", "etf_share_size")
    case.ledger.rows[PAST, "etf_share_size"] = _row("etf_share_size", PAST)
    del case.ledger.rows[PAST, "adj_factor"]
    with case.ledger.advisory_snapshot(DAY) as (_, read):
        assert len(read(PACKAGE)["partition_refs"]) == 4
    first = case.poll()
    assert first["status"] == "WAITING_DATA"
    gap = first["context"]["packages"][0]
    assert gap["package_id"] == PACKAGE
    assert {(r["dataset"], r["fact_date"]) for r in gap["blockers"]} == {
        ("adj_factor", str(PAST)), ("etf_share_size", str(DAY))}
    assert case.poll() == first
    case.repo.wait_for_inputs.assert_called_once()
    _no_attempt(case)
    case.ledger.rows[PAST, "adj_factor"] = _row("adj_factor", PAST)
    assert case.poll()["status"] == "WAITING_DATA"
    _no_attempt(case)
    case.ledger.rows[DAY, "etf_share_size"] = _row("etf_share_size")
    assert case.poll()["status"] == "PUBLISHED"
    case.wsl.assert_called_once()


def test_real_readiness_reads_the_package_and_all_partitions_in_the_daily_snapshot(case, monkeypatch):
    from backend.services import canonical_equity_pit as pit_module
    from backend.services.data_integrity import advisory_scope, consumers
    from backend.services.strategy_package.models import StrategyPackageManifest
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding

    ledger = case.ledger
    ledger.readiness = DailyIntegrityService.readiness.__get__(ledger)
    digest = "a" * 64

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params):
            assert ledger.active and sql.startswith("SELECT")
            assert params in ((PACKAGE,), (DAY, 2))

        def fetchone(self):
            return {"manifest_json": {}, "manifest_sha256": digest, "package_status": "DRAFT"}

        def fetchall(self):
            return [(DAY,), (PAST,)]

    ledger.cursor = lambda **_: Cursor()
    ledger.partitions = Mock(return_value=list(ledger.rows.values()))
    monkeypatch.setattr(StrategyPackageManifest, "model_validate", lambda *_: SimpleNamespace(manifest_sha256=digest))
    monkeypatch.setattr(inputs, "require_advisory_assets", Mock())
    monkeypatch.setattr(consumers, "package_dependencies", lambda *_: ConsumerDependencies(
        ("adj_factor",), ("factor",), 2, "dependency"))
    monkeypatch.setattr(pit_module.CanonicalPitAuthorityResolver, "resolve_live_binding",
                        lambda _: replace(_binding(generation=1, active=True), coverage_end=DAY))
    monkeypatch.setattr(advisory_scope, "resolve_scope", lambda *_: ({"scope": "exact"}, {"000001.SZ"}))
    ledger.rows[PAST, "adj_factor"]["data_revision"] = 2
    result = case.poll()
    assert result["context"]["packages"][0]["blockers"][0]["fact_date"] == str(PAST)
    ledger.partitions.assert_called_once_with(ledger, PAST, DAY)
    assert ledger.snapshots == 1
    _no_attempt(case)
    ledger.rows[PAST, "adj_factor"]["validated_revision"] = 2
    assert case.poll()["status"] == "PUBLISHED" and ledger.snapshots == 2
    case.wsl.assert_called_once()


@pytest.mark.parametrize("change", [
    {"consumer_ready": False}, {"prediction_ready": False}, {"consumer_ready": 1}, {"prediction_ready": None},
    {"state": "UNKNOWN"}, {"state": "WAITING"}, {"blockers": [{"dataset": "adj_factor"}]}, {"blockers": None},
    {"data_date": str(PAST)}, {"binding_id": "wrong"}, {"consumer": "QE"}, {"partition_refs": []},
    {"global_pit": None}, {"partition_refs": [{"dataset": "adj_factor", "fact_date": str(DAY)}]},
])
def test_admission_requires_consistent_positive_proof(case, change):
    read = case.ledger.readiness
    case.ledger.readiness = lambda **kwargs: {**read(**kwargs), **change}
    result = case.poll()
    assert result["status"] == "WAITING_DATA" and result["context"]["packages"][0]["package_id"] == PACKAGE
    _no_attempt(case)


@pytest.mark.parametrize("method", ["readiness", "_read"])
def test_read_failures_are_visible_and_do_not_leak_exception_details(case, method):
    setattr(case.ledger, method, Mock(side_effect=RuntimeError("sensitive transport detail")))
    result = case.poll()
    assert result["status"] == "WAITING_DATA" and "RuntimeError" in str(result)
    assert "sensitive" not in str(result) and case.poll() == result
    _no_attempt(case)


@pytest.mark.parametrize("change", [{"state": "UNKNOWN"}, {"is_trading": None}, {"partitions": []},
                                    {"fact_date": str(PAST)}, {"same_day_complete": None}, {"same_day_complete": False},
                                    {"all_sync_complete": True}, {"obligations": []}])
def test_integrity_unknown_or_inconsistent_is_closed(case, change):
    day = case.ledger._day
    case.ledger._day = lambda *args: {**day(*args), **change}
    assert case.poll()["status"] == "WAITING_DATA" and not case.ledger.reads
    _no_attempt(case)


def test_all_binding_ids_gate_together_and_independent_program_can_publish(case):
    case.ledger.datasets["second"] = ("margin_detail",)
    group = replace(case.programs.program, package_ids=[PACKAGE, "second"])
    other = _program("other")
    case.programs.list_programs = lambda **_: [group, other]

    def get_program(pid):
        case.programs.program = group if pid == "plan" else other
        return case.programs.program

    case.programs.get_program = get_program
    case.repo.publication_for_target = lambda run: None
    result, independent = case.scheduler.run_once()["results"]
    assert independent["status"] == "PUBLISHED" and independent["program_id"] == "other"
    assert case.ledger.reads.pop() == "pkg_other"
    assert result["status"] == "WAITING_DATA" and case.ledger.reads == [PACKAGE, "second"]
    assert case.ledger.snapshots == 2
    assert [p["package_id"] for p in result["context"]["packages"]] == ["second"]
    case.repo.begin_attempt.assert_called_once()
    case.programs.prepare_forward_selection.assert_called_once()
    assert case.programs.prepare_forward_selection.call_args.args == ("other",)
    case.wsl.assert_called_once_with(workspace="pkg_other", trade_date=TARGET, cutoff_date=DAY)
    for day in [PAST, DAY]:
        case.ledger.rows[day, "margin_detail"] = _row("margin_detail", day)
    assert set(case.service.input_readiness.prepare([PACKAGE, "second"], DAY)) == {PACKAGE, "second"}


@pytest.mark.parametrize("version,binding_id", [(2, "advb-test"), (1, "new-binding")])
def test_active_binding_replaced_after_readiness_cannot_start_selection(case, version, binding_id):
    program = replace(case.programs.program, version=version)
    repository = SimpleNamespace(get_program=lambda pid: program, get_active_binding_version=lambda pid:
                                 SimpleNamespace(binding_version_id=binding_id, effective_from_trade_date=DAY,
                                                 effective_to_trade_date=None))
    programs = AdvisoryProgramService(repository=repository, selection_service=Mock())
    programs._selection_run_for_review = Mock()
    with pytest.raises(DataUnavailableError, match="before forward Selection"):
        programs.prepare_forward_selection(
            "plan", decision_as_of_trade_date=DAY, target_trade_date=TARGET, expected_program_version=1,
            expected_binding_version_id="advb-test", input_bindings=case.service.input_readiness.prepare([PACKAGE], DAY),
        )
    programs._selection_run_for_review.assert_not_called()
    case.wsl.assert_not_called()


def test_waiting_preserves_settlement_and_outcome_refresh_and_original_binding(case):
    case.repo.pending_settlements = lambda **_: [{"program_id": "plan"}]
    case.service._settle = Mock(return_value={"status": "SETTLED"})
    case.service._evaluate_mature_model_observations = Mock()
    del case.ledger.rows[DAY, "sector_data"]
    assert [r["status"] for r in case.service.run_once()["results"]] == ["SETTLED", "WAITING_DATA"]
    case.service._settle.assert_called_once()
    case.service._evaluate_mature_model_observations.assert_called_once()
    case.ledger.rows[DAY, "sector_data"] = _row("sector_data")
    case.programs.active_binding = lambda pid: {"binding_version_id": "other", "package_ids": [PACKAGE]}
    assert case.service.run_once()["results"][-1]["status"] == "WAITING_DATA"
    assert case.repo.run["binding_version_id"] == "advb-test"
    _no_attempt(case)


@pytest.mark.parametrize("day,clock,expected", [
    (date(2026, 8, 15), time(0, 5), "PUBLISHED"),
    (TARGET, time(9, 29, 59), "PUBLISHED"),  # unrelated 08:30 item already overdue
    (TARGET, time(9, 30), "SKIPPED_TARGET_OPEN_PASSED"),
    (TARGET, time(9, 31), "SKIPPED_TARGET_OPEN_PASSED"),
])
def test_cross_day_auto_recovery_honors_original_cutoff_and_target_open(case, day, clock, expected):
    del case.ledger.rows[DAY, "adj_factor"]
    first = case.poll()
    assert first["status"] == "WAITING_DATA"
    case.ledger.rows[DAY, "adj_factor"] = _row("adj_factor")
    case.ledger.now = datetime.combine(day, clock, CN)
    result = case.poll()
    assert result["status"] == expected and result["forward_run_id"] == first["forward_run_id"]
    if expected == "PUBLISHED":
        assert case.repo.run["decision_as_of_trade_date"] == DAY and case.repo.run["target_trade_date"] == TARGET
        assert case.repo.run["binding_version_id"] == "advb-test"
        assert case.scheduler.run_once()["results"] == []
        case.wsl.assert_called_once_with(workspace=PACKAGE, trade_date=TARGET, cutoff_date=DAY)
    else:
        _no_attempt(case)


def test_bounded_recovery_also_requires_the_daily_gate(case):
    del case.ledger.rows[DAY, "sector_data"]
    case.poll()
    case.ledger.now = datetime.combine(TARGET, time(8), CN)
    result = case.service.recover_pending_publications(through=DAY, program_ids=["plan"])
    assert result["status"] == "BLOCKED" and result["results"][0]["status"] == "WAITING_DATA"
    _no_attempt(case)


def test_revision_during_inference_rejected_under_publication_lock_then_revalidated(case, monkeypatch):
    conn = _Connection()
    postgres = AdvisoryForwardPGRepository(conn_factory=lambda: conn)
    revisions = []

    def verify_current(transaction, bindings, *, lock):
        assert transaction is conn and lock is True
        refs = bindings[PACKAGE]["partition_refs"]
        revisions.append(refs[-1]["data_revision"])
        inputs.verify_partition_refs(refs, list(case.ledger.rows.values()))

    monkeypatch.setattr(inputs, "verify_current", verify_current)
    publish = case.repo.commit_publication

    def commit(**kwargs):
        # Use the real repository transaction and input summary checks with an
        # isolated cursor, forwarding only successful commits to the test store.
        kwargs["expected_program_version"] = 3  # SQL cursor fixture version
        postgres.commit_publication(**kwargs)
        return publish(**kwargs)

    case.repo.commit_publication = commit
    case.wsl.side_effect = lambda **_: case.ledger.rows[DAY, "adj_factor"].update(data_revision=2)
    first = case.poll()
    assert first["status"] == "WAITING_DATA" and first["context"]["dataset"] == "adj_factor"
    assert conn.rolled_back and revisions == [1] and case.repo.failure["waiting_data"]
    publish.assert_not_called()
    assert case.poll()["status"] == case.poll()["status"] == "WAITING_DATA"
    assert case.wsl.call_count == case.repo.begin_attempt.call_count == 1
    case.ledger.rows[DAY, "adj_factor"] = _row("adj_factor", revision=2)
    assert case.poll()["status"] == "PUBLISHED"
    assert case.poll()["status"] == "IDEMPOTENT_REPLAY" and revisions == [1, 2]
    assert case.wsl.call_count == case.repo.begin_attempt.call_count == 2
    publish.assert_called_once()


def test_crossing_open_during_preflight_never_starts_an_attempt(case):
    del case.ledger.rows[DAY, "sector_data"]
    case.poll()
    case.ledger.rows[DAY, "sector_data"] = _row("sector_data")
    case.ledger.now = datetime.combine(TARGET, time(9, 29), CN)
    read = case.ledger.readiness

    def advance(**kwargs):
        case.ledger.now = datetime.combine(TARGET, time(9, 30), CN)
        return read(**kwargs)

    case.ledger.readiness = advance
    assert case.poll()["status"] == "SKIPPED_TARGET_OPEN_PASSED"
    _no_attempt(case)


def test_crossing_open_during_inference_rolls_back_before_any_list_write():
    conn = _Connection(fail_on="INSERT INTO")
    cursor = conn.cursor_instance
    execute = cursor.execute

    def at_open(sql, params=()):
        execute(sql, params)
        if "clock_timestamp()" in sql:
            cursor.one = {"published_at": datetime.combine(TARGET, time(9, 30), CN)}

    cursor.execute = at_open
    review, version, item, payload = _publication_inputs()
    with pytest.raises(inputs.InputReadinessError, match="已开盘"):
        AdvisoryForwardPGRepository(conn_factory=lambda: conn).commit_publication(
            forward_run_id="advfwd-test", expected_program_version=3, expected_binding_version_id="advb-test",
            review_run=review, list_version=version, items=[item], model_resolution={},
            publication_payload=payload, require_before_open=True,
        )
    assert conn.rolled_back and not conn.committed


def test_wait_upsert_never_rebinds_or_increments_a_waiting_or_published_run():
    conn = _Connection()
    cursor = conn.cursor_instance
    cursor.execute = Mock()
    cursor.one = {"forward_run_id": "id"}
    repo = AdvisoryForwardPGRepository(conn_factory=lambda: conn)
    run = AdvisoryForwardRunV1("plan", 1, "binding", DAY, TARGET)
    repo.wait_for_inputs(run, reason_code="ADVISORY_INPUT_NOT_READY", error={"message": "gap"})
    repo.begin_attempt(run)
    wait, attempt = cursor.execute.call_args_list
    sql, params = wait.args
    assert sql.count("%s") == len(params)
    assert params[6] == "WAITING_DATA" and params[9] == 1 and params[11].adapted == {"awaiting_first_attempt": True}
    assert attempt.args[1][6] == "PENDING" and attempt.args[1][11].adapted == {}
    assert "WHEN EXCLUDED.publication_status = 'WAITING_DATA'" in sql
    assert "OR f.run_payload_json->>'awaiting_first_attempt' = 'true'" in sql
    assert "WHERE f.publication_status <> 'PUBLISHED'" in sql
    for key in ("program_version", "binding_version_id", "decision_as_of_trade_date"):
        assert f"AND f.{key} = EXCLUDED.{key}" in sql
        assert key not in sql.split("DO UPDATE SET")[1].split("WHERE")[0]
