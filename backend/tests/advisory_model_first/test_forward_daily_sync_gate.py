"""Isolated ledger -> scheduler -> selection -> publication boundary tests."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, time, timedelta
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
from backend.services.trading_core.errors import DataUnavailableError, InvalidStateTransitionError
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
        self.probes = []

    def probe(self, sql, params):
        assert self.active and "LEFT JOIN market.dataset_date_refresh_audit" in sql
        assert "SELECT *" not in sql and sql.count("%s") == len(params)
        dataset, day, package, manifest, gap_day, decision, window = params
        assert gap_day == day and decision == str(DAY) and window > 0
        self.probes.append((package, dataset, day))
        if manifest != "a" * 64:
            return None
        return dict(self.rows.get((date.fromisoformat(day), dataset), {"dataset": None}))

    def cursor(self, **_):
        cursor = _Connection().cursor_instance

        def execute(sql, params):
            assert self.active
            if "LEFT JOIN market.dataset_date_refresh_audit" in sql:
                cursor.one = self.probe(sql, params)
            elif "SELECT manifest_json" in sql:
                assert params == (PACKAGE,)
                cursor.one = self.package
            elif "SELECT cal_date" in sql:
                assert params == (DAY, len(self.dates))
                cursor.rows = [(day,) for day in reversed(self.dates)]
            else:
                assert "SELECT * FROM market.dataset_date_refresh_audit" in sql
                assert params == ("canonical_db", self.dates[0], DAY)
                cursor.rows = list(self.rows.values())
                self.range_reads.append(len(cursor.rows))

        cursor.execute = execute
        return cursor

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
    with case.ledger.advisory_snapshot(DAY) as (daily, _, _):
        assert daily["all_sync_complete"] is full and daily["same_day_complete"] is (not full)
    assert case.poll()["status"] == "PUBLISHED"
    case.wsl.assert_called_once()


def test_required_lagged_partition_and_missing_history_keep_refs_but_never_launch(case):
    case.ledger.datasets[PACKAGE] = ("adj_factor", "etf_share_size")
    case.ledger.rows[PAST, "etf_share_size"] = _row("etf_share_size", PAST)
    del case.ledger.rows[PAST, "adj_factor"]
    with case.ledger.advisory_snapshot(DAY) as (_, read, _):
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
            self.checking = "LEFT JOIN market.dataset_date_refresh_audit" in sql
            if self.checking:
                self.result = ledger.probe(sql, params)
                return
            assert params in ((PACKAGE,), (DAY, 2))

        def fetchone(self):
            if self.checking:
                return self.result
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
    (TARGET, time(9, 29, 59, 999999), "PUBLISHED"),
    (TARGET, time(9, 30), "SKIPPED_TARGET_OPEN_PASSED"),
    (TARGET, time(9, 30, 0, 1), "SKIPPED_TARGET_OPEN_PASSED"),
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
    assert "p.version=%s" in sql and "b.activation_status='ACTIVE'" in sql and "FOR SHARE OF p,b" in sql
    assert "b.program_version" not in sql and "b.effective_from_trade_date <= %s" in sql
    assert "SELECT MIN(cal_date)" in sql and params[-7:] == ("plan", 1, "binding", TARGET, DAY, DAY, TARGET)
    for key in ("program_version", "binding_version_id", "decision_as_of_trade_date"):
        assert f"AND f.{key} = EXCLUDED.{key}" in sql
        assert key not in sql.split("DO UPDATE SET")[1].split("WHERE")[0]
    cursor.one = None  # Concurrent update invalidated the pair before INSERT ... SELECT.
    with pytest.raises(InvalidStateTransitionError, match="identity changed"):
        repo.wait_for_inputs(run, reason_code="ADVISORY_INPUT_NOT_READY", error={"message": "gap"})
    with pytest.raises(InvalidStateTransitionError, match="identity changed"):
        repo.begin_attempt(run)


@pytest.mark.parametrize("delay", ["last_item", "update", "none", "history"])
@pytest.mark.parametrize("after_open_us", [0, 1000000])
def test_database_clock_after_all_publication_writes(delay, after_open_us):
    conn = _Connection()
    cursor = conn.cursor_instance
    execute = cursor.execute
    before = datetime.combine(TARGET, time(9, 29, 59), CN)
    after = datetime.combine(TARGET, time(9, 30), CN) + timedelta(microseconds=after_open_us)
    now = after if delay == "history" else before
    events = []
    writes = []

    def advance(sql, params=()):
        nonlocal now
        execute(sql, params)
        if "clock_timestamp()" in sql:
            events.append(("clock", now))
            cursor.one = {"published_at": now}
        if "INSERT INTO app.advisory_recommendation_list_item" in sql:
            if delay == "last_item" and params[0] == "last":
                now = after
            events.append((params[0], now))
        if "UPDATE app.advisory_forward_run" in sql:
            if delay == "update":
                now = after
            events.append(("update", now))
            writes.append(params)

    cursor.execute = advance
    review, version, item, payload = _publication_inputs()
    repo = AdvisoryForwardPGRepository(conn_factory=lambda: conn)

    def publish():
        return repo.commit_publication(
            forward_run_id="advfwd-test", expected_program_version=3, expected_binding_version_id="advb-test",
            review_run=review, list_version=version, items=[item, replace(item, list_item_id="last")],
            model_resolution={}, publication_payload=payload, require_before_open=delay != "history")

    if delay in {"last_item", "update"}:
        with pytest.raises(inputs.InputReadinessError, match="已开盘"):
            publish()
        assert conn.rolled_back and not conn.committed
        assert events[0] == ("clock", before) and events[-2:] == [("update", after), ("clock", after)]
    else:
        assert publish()["publication_status"] == "PUBLISHED" and conn.committed and not conn.rolled_back
        if delay == "none":
            assert events[-2:] == [("update", before), ("clock", before)]
    assert len(writes) == 1
    update = writes[0]
    assert update[0] == ("NOT_ENTERED" if delay == "history" else "NOT_DUE")
    timing = update[7].adapted["publication_timing"]
    assert timing["execution_eligible"] is (delay != "history")
    assert timing["published_at"] == update[9].isoformat() == events[0][1].isoformat()


@pytest.mark.parametrize("missing", [True, False])
def test_concurrent_rebinding_never_registers_torn_program_identity(case, missing):
    if missing:
        del case.ledger.rows[DAY, "daily_basic"]
    successor = replace(case.programs.program, version=2)
    original = case.programs.prepare_forward_selection

    def switch(pid):
        case.programs.program = successor
        return {"binding_version_id": "B2", "program_version": 2, "package_ids": [PACKAGE]}

    def select(pid, **kwargs):
        assert (kwargs["expected_program_version"], kwargs["expected_binding_version_id"]) == (2, "B2")
        program, binding, run, config = original(pid, **kwargs)
        binding.binding_version_id = "B2"
        return program, binding, run, config

    case.programs.active_binding = switch
    case.programs.prepare_forward_selection = Mock(side_effect=select)
    conflict = case.poll()
    assert conflict["status"] == "WAITING_DATA" and "before registration" in conflict["message"]
    assert case.repo.run is None
    case.repo.wait_for_inputs.assert_not_called()
    _no_attempt(case)
    if missing:
        assert case.poll()["status"] == "WAITING_DATA"
        assert (case.repo.run["program_version"], case.repo.run["binding_version_id"]) == (2, "B2")
        case.ledger.rows[DAY, "daily_basic"] = _row("daily_basic")
    assert case.poll()["status"] == "PUBLISHED"
    assert case.poll()["status"] == "IDEMPOTENT_REPLAY"
    case.repo.begin_attempt.assert_called_once()
    case.wsl.assert_called_once()
    case.repo.commit_publication.assert_called_once()


def test_config_only_version_increment_keeps_older_active_binding(case):
    case.programs.program = replace(case.programs.program, version=2)
    case.programs.active_binding = lambda pid: {
        "program_version": 1, "binding_version_id": "advb-test", "package_ids": [PACKAGE]}
    assert case.poll()["status"] == "PUBLISHED"
    assert (case.repo.run["program_version"], case.repo.run["binding_version_id"]) == (2, "advb-test")
    case.wsl.assert_called_once()


def test_registration_wait_crosses_open_no_selection_or_retry(case):
    del case.ledger.rows[DAY, "sector_data"]
    waiting = case.poll()
    case.ledger.rows[DAY, "sector_data"] = _row("sector_data")
    case.ledger.now = datetime.combine(TARGET, time(9, 29, 59), CN)

    def delayed(run):
        row = _Repository.begin_attempt(case.repo, run)
        case.ledger.now += timedelta(seconds=2)
        return row

    case.repo.begin_attempt.side_effect = delayed
    result = case.poll()
    assert result["status"] == case.repo.failure["reason_code"] == "SKIPPED_TARGET_OPEN_PASSED"
    assert result["forward_run_id"] == waiting["forward_run_id"] and not case.repo.failure["waiting_data"]
    assert case.poll()["status"] == "SKIPPED_TARGET_OPEN_PASSED"
    case.repo.begin_attempt.assert_called_once()
    case.programs.prepare_forward_selection.assert_not_called()
    case.wsl.assert_not_called()
    case.repo.commit_publication.assert_not_called()
    conn = _Connection()
    cursor = conn.cursor_instance
    cursor.execute = Mock(wraps=cursor.execute)
    repo = AdvisoryForwardPGRepository(conn_factory=lambda: conn)
    repo.pending_publications(before=TARGET)
    repo.pending_publications(before=TARGET, program_ids=["plan"])
    auto, bounded = cursor.execute.call_args_list
    assert "f.last_reason_code IS DISTINCT FROM %s" in auto.args[0]
    assert auto.args[1][1:3] == (False, result["reason_code"])
    assert bounded.args[1][1:3] == (True, result["reason_code"])


@pytest.mark.parametrize("delay", ["binding", "manifest"])
def test_expiry_while_preparing_selection_stops_at_real_handoff(case, delay):
    from backend.services.advisory_program import _binding_from_program

    del case.ledger.rows[DAY, "daily_basic"]
    assert case.poll()["status"] == "WAITING_DATA"
    case.ledger.rows[DAY, "daily_basic"] = _row("daily_basic")
    case.ledger.now = datetime.combine(TARGET, time(9, 29, 59), CN)
    program = case.programs.program
    binding = replace(_binding_from_program(program, effective_from_trade_date=DAY), binding_version_id="advb-test")

    def read_binding(pid):
        if delay == "binding":
            case.ledger.now += timedelta(seconds=2)
        return binding

    def read_manifest():
        case.ledger.now += timedelta(seconds=2)
        return SimpleNamespace(alpha_combination_policy=SimpleNamespace(method="identity"))

    center = Mock()
    center.package_repository.get.return_value.current_manifest.side_effect = read_manifest
    programs = AdvisoryProgramService(repository=SimpleNamespace(
        get_program=lambda pid: program, get_active_binding_version=read_binding), selection_service=center)
    case.programs.prepare_forward_selection = programs.prepare_forward_selection
    assert case.poll()["status"] == "SKIPPED_TARGET_OPEN_PASSED"
    assert center.package_repository.get.call_count == int(delay == "manifest")
    center.run_packages.assert_not_called()
    case.repo.begin_attempt.assert_called_once()
    case.wsl.assert_not_called()
    case.repo.commit_publication.assert_not_called()


def _real_window(case, monkeypatch, tmp_path, field):
    from backend.services import canonical_equity_pit as pit_module
    from backend.services.data_integrity import advisory_scope
    from backend.services.data_integrity.repository import IntegrityRepository
    from backend.services.strategy_package.models import AlphaMode, FactorAsset
    from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding
    from backend.tests.strategy_package.test_advisory_input_projection import _component, _manifest, _runtime

    ledger = case.ledger
    store = LocalPackageAssetStore(tmp_path / "assets")
    blob = store.put(f"def compute(data):\n    return data['{field}']\n".encode(), kind="factor_code")
    manifest = _manifest(alpha_mode=AlphaMode.SINGLE_ALPHA, components=[_component("single", ["factor_a"])],
        factors=[FactorAsset(factor_id="factor_a", factor_name="Momentum_120D", asset_ref=blob.uri, sha256=blob.sha256)],
        runtime_assets=_runtime())
    manifest.package_id = PACKAGE
    manifest.model_asset[0].model_type = "LGBModel"
    ledger.package = {"manifest_json": manifest.model_dump(mode="json"), "manifest_sha256": manifest.manifest_sha256,
                      "package_status": "DRAFT"}
    ledger.asset_store = store
    store.get = Mock(wraps=store.get)
    ledger.dates = sorted(d for i in range(182) if (d := DAY - timedelta(days=i)).weekday() < 5)
    assert len(ledger.dates) == 130
    for d in ledger.dates[:-1]:
        for obligation in obligations()[0]:
            ledger.rows[d, obligation.dataset] = _row(obligation.dataset, d)
    assert len(ledger.rows) == 3248
    ledger.range_reads = []
    ledger.partitions = IntegrityRepository.partitions
    ledger.readiness = DailyIntegrityService.readiness.__get__(ledger)
    monkeypatch.setattr(inputs, "require_advisory_assets", Mock())
    monkeypatch.setattr(pit_module.CanonicalPitAuthorityResolver, "resolve_live_binding",
                        lambda _: replace(_binding(generation=1, active=True), coverage_end=DAY))
    scope = Mock(return_value=({"scope": "exact"}, {"000001.SZ"}))
    monkeypatch.setattr(advisory_scope, "resolve_scope", scope)
    return scope


def test_six_margin_gap_polls_read_only_one_full_130_day_window(case, monkeypatch, tmp_path):
    scope = _real_window(case, monkeypatch, tmp_path, "md_rzye")
    ledger = case.ledger
    first = case.poll()
    assert first["status"] == "WAITING_DATA"
    assert first["context"]["packages"][0]["blockers"] == [
        {"fact_date": str(DAY), "dataset": "margin_detail", "state": "UNVERIFIED"}]
    for _ in range(5):
        assert case.poll() == first
    assert ledger.probes == [(PACKAGE, "margin_detail", str(DAY))] * 5
    assert ledger.range_reads == [3248] and ledger.asset_store.get.call_count == scope.call_count == 1
    case.repo.wait_for_inputs.assert_called_once()
    _no_attempt(case)
    ledger.rows[DAY, "margin_detail"] = _row("margin_detail")
    assert case.poll()["status"] == "PUBLISHED"
    assert ledger.range_reads == [3248, 3249] and ledger.asset_store.get.call_count == scope.call_count == 2
    assert case.poll()["status"] == "IDEMPOTENT_REPLAY"
    case.wsl.assert_called_once()
    case.repo.commit_publication.assert_called_once()


def test_resolved_blocker_never_licenses_start_and_probe_rejects_changed_rules_or_manifest(case):
    ledger = case.ledger
    ledger.datasets[PACKAGE] = ("adj_factor", "margin_detail")
    ledger.rows[PAST, "margin_detail"] = _row("margin_detail", PAST)
    ledger.rows[DAY, "margin_detail"] = dict(_row("margin_detail"), data_revision=2)
    first = case.poll()
    assert case.poll() == first and ledger.reads == [PACKAGE]
    for key in ("rule_version", "catalogue_id", "manifest_sha256"):
        case.repo.run["last_error_json"]["context"]["wait_probe"][key] = "changed"
        assert case.poll()["status"] == "WAITING_DATA"
    assert ledger.reads == [PACKAGE] * 4
    ledger.rows[DAY, "margin_detail"] = _row("margin_detail", revision=2)
    del ledger.rows[PAST, "adj_factor"]
    assert case.poll()["context"]["wait_probe"]["dataset"] == "adj_factor"
    _no_attempt(case)
    ledger.rows[PAST, "adj_factor"] = _row("adj_factor", PAST)
    assert case.poll()["status"] == "PUBLISHED"
    assert len(ledger.reads) == 6
    case.wsl.assert_called_once()


@pytest.mark.parametrize("change", ["during_inference", "after_signal", "revalidated", "missing", "unknown"])
def test_signal_suspension_is_read_and_locked_against_same_daily_pin(case, monkeypatch, tmp_path, change):
    _real_window(case, monkeypatch, tmp_path, "db_volume_ratio")
    case.programs.program = replace(case.programs.program, recommendation_policy_version="advisory_recommendation_signal_v1")
    rows = case.ledger.rows
    key = (DAY, "suspend_d")
    events = []
    reads = []
    locks = []
    market = _Connection()
    market.autocommit = True
    market.commit, market.rollback = Mock(), Mock()
    reader = AdvisoryProgramService(repository=SimpleNamespace(_conn_factory=lambda: market), selection_service=Mock())
    case.programs.load_forward_market_marks = reader.load_forward_market_marks

    def market_read(sql, params=()):
        assert not market.autocommit
        cur = market.cursor_instance
        if "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY" in sql:
            reads.append("snapshot")
        elif "dataset='suspend_d'" in sql:
            assert params == (DAY,) and reads[-1] == "snapshot"
            reads.append("pin")
            cur.one = rows.get(key)
        elif "TRIM(s.symbol)" in sql:
            assert params[0] == params[2] == DAY and reads[-1] == "pin"
            reads.append("close")
            cur.rows = [dict(symbol=s, close_li=100000, open_li=100000, suspended=bool(events) and s == "000001.SZ")
                        for s in params[1]]
        else:
            assert "suspend_timing FROM market.suspend_d" in sql and params[0] == DAY and reads[-1] == "close"
            reads.append("events")
            cur.rows = events

    market.cursor_instance.execute = market_read
    conn = _Connection()
    cursor = conn.cursor_instance
    execute = cursor.execute
    postgres = AdvisoryForwardPGRepository(conn_factory=lambda: conn)

    def verify_sql(sql, params=()):
        execute(sql, params or ())
        if "FROM app.advisory_forward_run" in sql:
            cursor.one["decision_as_of_trade_date"] = DAY
        elif "FROM market.stock_universe_pit_authority_pointer" in sql:
            assert "FOR SHARE" in sql
            cursor.one = ("authority",)
        elif "FROM strategy_pkg.package" in sql:
            assert "FOR SHARE" in sql
            cursor.one = ("a" * 64, "DRAFT", case.ledger.package["manifest_json"])
        elif "to_regprocedure" in sql:
            cursor.one = (True,)
        elif "FROM market.dataset_date_refresh_audit" in sql:
            assert "FOR SHARE" in sql
            if "dataset='suspend_d'" in sql:
                assert params == (DAY,)
                locks.append("suspend_d")
                cursor.one = rows.get(key)
            else:
                assert params[2] == ["adj_factor", "daily_basic", "kline_daily_raw"]
                cursor.rows = [r for (d, name), r in rows.items() if name in params[2]]
                assert len(cursor.rows) == 390
                locks.append("package")

    cursor.execute = verify_sql
    publish = case.repo.commit_publication
    attempts = []

    def revise(**_):
        events.append(dict(ts_code="000001.SZ", trade_date=DAY, suspend_type="S", suspend_timing=None))
        if change == "missing":
            del rows[key]
        elif change == "unknown":
            rows[key]["validation_status"] = "UNKNOWN"
        elif change == "revalidated":
            rows[key] = _row("suspend_d", revision=2)
        else:
            rows[key]["data_revision"] = 2

    def commit(**kwargs):
        pin = kwargs["publication_payload"]["signal_inputs"]["suspend_d"]
        assert pin["fact_date"] == str(DAY) and pin["data_revision"] == pin["validated_revision"]
        enters = [item.symbol for item in kwargs["items"] if item.action == "ENTER"]
        attempts.append((pin["data_revision"], enters))
        if pin["data_revision"] == 1:
            revise()
        postgres.commit_publication(**{**kwargs, "expected_program_version": 3})
        return publish(**kwargs)

    case.repo.commit_publication = commit
    if change == "during_inference":
        case.wsl.side_effect = revise
    first = case.poll()
    assert first["status"] == "WAITING_DATA" and first["context"]["dataset"] == "suspend_d", first
    original_id = case.repo.run["forward_run_id"]
    publish.assert_not_called()
    if change == "during_inference":
        market.rollback.assert_called_once()
        assert not attempts and not locks and reads == ["snapshot", "pin"]
        case.wsl.side_effect = None
    else:
        assert attempts == [(1, ["000001.SZ"])] and locks == ["package", "suspend_d"]
        assert conn.rolled_back and not conn.committed
    if change != "revalidated":
        assert case.poll()["status"] == "WAITING_DATA"
        case.wsl.assert_called_once()
    rows[key] = _row("suspend_d", revision=2)
    result = case.poll()
    assert result["status"] == "PUBLISHED" and result["forward_run_id"] == original_id, result
    assert attempts[-1] == (2, []) and locks[-2:] == ["package", "suspend_d"]
    assert conn.committed and case.poll()["status"] == "IDEMPOTENT_REPLAY"
    publish.assert_called_once()
    assert case.wsl.call_count == 2
