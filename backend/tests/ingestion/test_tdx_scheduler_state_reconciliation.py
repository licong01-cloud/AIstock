import asyncio
from copy import deepcopy
import datetime as dt
import json
import os
from contextlib import nullcontext
from pathlib import Path
from threading import get_ident
import re
from typing import Any
import uuid
from types import SimpleNamespace

from dotenv import load_dotenv
import psycopg2
import pandas as pd
import pytest

import backend.db.init_tushare_schedules as schedule_catalog_module
import backend.ingestion.tdx_scheduler as scheduler_module
import scripts.ingest_tushare_daily_basic as daily_basic_ingestion
from backend.db.init_tushare_schedules import _DEFAULT_SCHEDULES, _validate_default_schedules
from backend.ingestion.tdx_scheduler import TDXScheduler
from backend.services.audit_backed_data_health import AuditDatasetCheckResult


def test_pit_day_roll_uses_existing_executor_and_never_duplicates_inflight_work():
    from concurrent.futures import Future
    from threading import RLock
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._schedule_thread = object()
    scheduler._lock = RLock()
    future = Future()
    calls = []
    scheduler._executor = SimpleNamespace(submit=lambda fn: calls.append(fn) or future)
    scheduler._dispatch_canonical_pit_roll()
    scheduler._dispatch_canonical_pit_roll()
    assert len(calls) == 1
    future.set_result({"status": "ready"})
    scheduler._dispatch_canonical_pit_roll()
    assert len(calls) == 1  # cheap sweep is throttled even after completion


@pytest.mark.parametrize("state", ["recovering", "recovered", "incomplete", "obsolete_green"])
def test_partition_retry_alarm_reflects_current_data_and_active_repair(monkeypatch, state):
    from backend.services.data_integrity.catalog import SCOPE_VERSION, RULE_VERSION
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    partition = {"dataset": "bak_basic", "data_revision": 2, "validated_revision": 2,
                 "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION,
                 "validation_id": "dated-check", "validation_status": "INCOMPLETE",
                 "metadata": {"validation": {"checks": {"coverage_basis": "independent_dated_traded_stock_keys"}}}}
    if state in {"recovered", "obsolete_green"}:
        partition["validation_status"] = "VALID"
    if state == "obsolete_green":
        partition["metadata"] = {"validation": {"checks": {"provider": "tushare"}}}
    scheduler._fetchall = lambda *_: [{"partition": partition,
        "recovery_target_ids": ["repair"] if state == "recovering" else []}]
    alerts, reconciled, updates = [], [], []
    scheduler._execute = lambda query, params=(): updates.append((query, params))
    scheduler._reconcile_recovered_target_state = lambda **kw: reconciled.append(kw)
    monkeypatch.setattr(scheduler_module, "DataHealthAlerter", lambda *_: SimpleNamespace(
        flush=lambda values: alerts.extend(values) or {"written": len(values)}))
    target = {"dataset": "bak_basic", "target_date": dt.date(2026, 10, 27),
              "target_id": "expired", "target_status": "final_blocked",
              "failure_category": "canonical_partition_not_validated", "attempt_count": 6}
    scheduler._flush_final_data_sync_alerts([target])
    if state == "recovered":
        assert not alerts and len(reconciled) == 1
    elif state == "recovering":
        assert not reconciled and len(alerts) == 1
        assert alerts[0].alert_type == "gap" and alerts[0].severity == "warning"
        assert alerts[0].details["retry_result"] == "pending"
        assert alerts[0].details["recovery_target_ids"] == ["repair"]
        assert any("data_alerts" in query and "acknowledged" in query for query, _ in updates)
    else:
        assert not reconciled and len(alerts) == 1
        assert alerts[0].alert_type == "retry_exhausted"


def test_native_tushare_schedule_preserves_failed_result_reason(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    updates = []
    scheduler._update_ingestion_schedule = lambda sid, **kw: updates.append(kw)
    monkeypatch.setattr(scheduler_module, "TushareSyncEngine", lambda: SimpleNamespace(
        sync=lambda **kw: SimpleNamespace(ok=False, error="bak_basic: provider permission denied")))
    scheduler._run_tushare_engine_sync(uuid.uuid4(), "schedule", "bak_basic", "incremental", "unit", {})
    assert updates[0]["last_status"] == "failed"
    assert updates[0]["last_error"] == "bak_basic: provider permission denied"


@pytest.mark.parametrize("pending", [False, True])
def test_pending_gap_warning_dedup_does_not_suppress_real_gap(monkeypatch, pending):
    from unittest.mock import Mock
    from backend.services.data_health_alerter import DataHealthAlerter
    alerter = DataHealthAlerter({"dbname": "unused"})
    cursor = Mock()
    cursor.fetchone.return_value = None
    conn = SimpleNamespace(cursor=lambda: nullcontext(cursor))
    monkeypatch.setattr(alerter, "_conn", lambda: nullcontext(conn))
    assert not alerter._alert_exists_today("stk_alert", "gap", "2024-04-01",
        retry_result="pending" if pending else None)
    query, params = cursor.execute.call_args.args
    assert "retry_result" in query
    assert params[-1] == ("pending" if pending else "")


def test_pending_warning_write_failure_keeps_old_error_visible(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    scheduler._fetchall = lambda *_: [{"partition": None, "recovery_target_ids": ["repair"]}]
    scheduler._execute = lambda *_: pytest.fail("old error must not be acknowledged before replacement is saved")
    def fail(_alerts):
        raise RuntimeError("alert persistence failed")
    monkeypatch.setattr(scheduler_module, "DataHealthAlerter", lambda *_: SimpleNamespace(flush=fail))
    with pytest.raises(RuntimeError, match="alert persistence failed"):
        scheduler._flush_final_data_sync_alerts([{"dataset": "bak_basic", "target_date": dt.date(2026, 10, 27),
            "target_id": "expired", "target_status": "final_blocked"}])


def test_alert_recovery_cannot_acknowledge_partition_changed_since_readback(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    statements = []
    class Cursor:
        def __enter__(self):
            return self
        def __exit__(self, *_):
            pass
        def execute(self, sql, params):
            statements.append(sql)
        def fetchone(self):
            return {"dataset": "bak_basic", "data_revision": 3, "validated_revision": 2,
                    "validation_status": "VALID", "validation_id": "previous"}
    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_: nullcontext(
        SimpleNamespace(cursor=lambda **_: Cursor())))
    result = scheduler._reconcile_recovered_target_state(dataset="bak_basic", target_id="expired",
        target_date=dt.date(2026, 10, 27), trigger_source="unit",
        context={"canonical_validation_id": "previous"})
    assert result == {"targets_reconciled": 0, "alerts_acknowledged": 0}
    assert len(statements) == 1 and "FOR UPDATE" in statements[0]


def test_existing_final_sweep_reclassifies_old_provider_alert_without_refetch():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._reconcile_recovered_schedule_states = lambda: None
    queries, alerts = [], []
    target = {"dataset": "bak_basic", "target_id": "expired", "target_date": dt.date(2026, 10, 27),
              "data_source": "tushare", "target_status": "final_blocked"}
    def fetch(query, params=()):
        queries.append(query)
        return [target]
    scheduler._fetchall = fetch
    scheduler._flush_final_data_sync_alerts = lambda values: alerts.extend(values)
    scheduler._check_dataset_recovered = lambda *_: pytest.fail("provider target uses canonical ledger readback")
    scheduler._reconcile_recovered_final_targets()
    assert alerts == [target]
    assert "'tushare'" in queries[0] and "'integrity_repair'" in queries[0]


ROOT = Path(__file__).resolve().parents[3]


def test_sector_source_partial_is_waiting_without_another_physical_scan(monkeypatch):
    import backend.services.sector_data_builder as sector_builder_module
    scheduler = TDXScheduler.__new__(TDXScheduler)
    day = dt.date(2026, 11, 4)
    queries, logs, retries = [], [], []
    scheduler._fetchall = lambda *_: pytest.fail("must reuse producer preflight, not add another check")
    scheduler._execute = lambda *_: None
    scheduler._log_ingestion_run = lambda *a, **kw: logs.append(a)
    scheduler._schedule_delayed_retry = lambda *a, **kw: retries.append((a, kw))
    def pending(*args):
        queries.append(args)
        raise sector_builder_module.SectorDataSourcePending("missing_sw_daily_facts=4902")
    builder = SimpleNamespace(build_range=pending)
    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: builder)
    scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "unit",
        {"start_date": str(day), "end_date": str(day)})
    assert logs[0][4] == "delayed" and len(retries) == 1
    assert len(queries) == 1
BUG_1106_MIGRATION = (
    ROOT / "backend" / "migrations" / "ingestion_jobs_scheduler_scan_indexes_20260816.sql"
)
BUG_1106_EXPECTED_INDEXES = {
    "ix_ingestion_jobs_stale_running_started_at",
    "ix_ingestion_jobs_stale_queued_created_at",
    "ix_ingestion_jobs_recent_dataset_mode_created_at",
    "ix_ingestion_jobs_go_init_success_finished_at",
}


@pytest.fixture(autouse=True)
def _deny_implicit_target_database(monkeypatch):
    """Unit retry tests must never mutate targets through the default repository."""
    class EmptyRepository:
        def list_fillable_targets(self, **_kwargs):
            return []

        def __getattr__(self, name):
            raise RuntimeError(f"unit test requires an explicit fake target repository: {name}")

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", EmptyRepository)


class _DailyBasicCursor:
    def __enter__(self) -> "_DailyBasicCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None


class _DailyBasicConnection:
    def cursor(self) -> _DailyBasicCursor:
        return _DailyBasicCursor()


def _complete_daily_basic_row(
    trade_date: dt.date,
    code: str,
    *,
    turnover_rate_f: object = 1.0,
    volume_ratio: object = 1.0,
) -> dict[str, object]:
    return {
        "trade_date": trade_date,
        "ts_code": code,
        "turnover_rate_f": turnover_rate_f,
        "volume_ratio": volume_ratio,
    }


def _runtime_repo_root() -> Path:
    git_file = ROOT / ".git"
    if git_file.is_file():
        match = re.search(r"gitdir:\s*(.+)", git_file.read_text(encoding="utf-8"))
        if match:
            git_dir = Path(match.group(1).strip())
            if git_dir.parent.name == "worktrees":
                common_root = git_dir.parents[2]
                if (common_root / ".git").exists():
                    return common_root
    return ROOT


def _bug_1106_dev_dsn() -> dict[str, object]:
    if os.getenv("AISTOCK_RUN_BUG1106_DEV_DB") != "1":
        pytest.skip("requires explicitly authorized BUG-1106 DEV PostgreSQL gate")
    load_dotenv(_runtime_repo_root() / ".env", override=False)
    dsn: dict[str, object] = {
        "host": os.getenv("TDX_DB_DEV_HOST"),
        "port": int(os.getenv("TDX_DB_DEV_PORT", "0")),
        "dbname": os.getenv("TDX_DB_DEV_NAME"),
        "user": os.getenv("TDX_DB_DEV_USER"),
        "password": os.getenv("TDX_DB_DEV_PASSWORD"),
        "connect_timeout": 5,
    }
    if dsn["host"] != "127.0.0.1" or dsn["port"] != 5433 or "dev" not in str(dsn["dbname"]).lower():
        raise AssertionError(f"refusing non-DEV BUG-1106 target {dsn['host']}:{dsn['port']}/{dsn['dbname']}")
    if not dsn["user"] or not dsn["password"]:
        pytest.fail("guarded DEV credentials are unavailable")
    return dsn


def _plan_index_names(plan: Any) -> set[str]:
    names: set[str] = set()
    if isinstance(plan, dict):
        index_name = plan.get("Index Name")
        if isinstance(index_name, str):
            names.add(index_name)
        for value in plan.values():
            names.update(_plan_index_names(value))
    elif isinstance(plan, list):
        for value in plan:
            names.update(_plan_index_names(value))
    return names


def _explain_index_names(cur, sql: str) -> set[str]:
    cur.execute("EXPLAIN (FORMAT JSON) " + sql)
    return _plan_index_names(cur.fetchone()[0])


def _scheduler_with_execute_capture():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    def _execute(sql, params=()):
        calls.append((sql, params))

    scheduler._execute = _execute
    return scheduler, calls


def test_canonical_weekend_compensation_is_weekly_saturday_and_defaults_are_unique():
    _validate_default_schedules(_DEFAULT_SCHEDULES)

    weekend = next(item for item in _DEFAULT_SCHEDULES if item["dataset"] == "_weekend_compensation")
    daily_basic = next(item for item in _DEFAULT_SCHEDULES if item["dataset"] == "daily_basic")
    assert weekend["frequency"] == "weekly"
    assert weekend["day_of_week"] == "saturday"
    assert weekend["at"] == "10:00"
    assert daily_basic["at"] == "20:30"

    with pytest.raises(ValueError, match="mode-insensitive default dataset has multiple schedules"):
        _validate_default_schedules(
            [
                {"dataset": "stock_basic", "mode": "init", "frequency": "daily"},
                {"dataset": "stock_basic", "mode": "incremental", "frequency": "daily"},
            ]
        )


@pytest.mark.parametrize(
    ("frequency", "options", "expected_time"),
    [
        ("daily", {"at": "20:30"}, dt.time(20, 30)),
        (
            "weekly",
            {"day_of_week": "saturday", "at": "10:00"},
            dt.time(10, 0),
        ),
    ],
)
def test_fixed_time_schedules_use_authoritative_china_timezone(
    frequency,
    options,
    expected_time,
):
    scheduler = scheduler_module.schedule.Scheduler()
    job = scheduler_module._build_frequency_job(scheduler, frequency, options).do(
        lambda: None
    )

    assert job.at_time_zone.zone == "Asia/Shanghai"
    next_run_cn = scheduler_module._coerce_datetime(job.next_run).astimezone(
        scheduler_module._CN_TZ
    )
    assert next_run_cn.time().replace(tzinfo=None) == expected_time


@pytest.fixture
def next_run_scheduler(monkeypatch, tmp_path):
    monkeypatch.setattr(scheduler_module, "DEFAULT_TEST_OUTPUT_DIR", tmp_path)
    scheduler = TDXScheduler()
    updates = []
    submissions = []
    scheduler._execute = lambda *_a, **_kw: None
    scheduler._recent_dataset_submission_exists = lambda *_: False
    scheduler._is_trading_day = lambda _: True
    scheduler._compute_auto_range = lambda _: (dt.date(2026, 12, 14),) * 2
    scheduler._submit_ingestion = scheduler._submit_testing = lambda *args: submissions.append(args)
    scheduler._update_ingestion_schedule = lambda sid, **kw: updates.append(("ingestion", sid, kw))
    scheduler._update_testing_schedule = lambda sid, **kw: updates.append(("testing", sid, kw))
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda _: scheduler._stop_event.set())

    def tick():
        scheduler._stop_event.clear()
        scheduler._run_loop()

    yield scheduler, updates, submissions, tick
    scheduler.shutdown()


def _next_run_row(frequency="1h", **options):
    return dict(schedule_id="a", dataset="stock_basic", mode="incremental", frequency=frequency, options=options)


@pytest.mark.parametrize(
    ("kind", "row"),
    [
        ("ingestion", _next_run_row()),
        ("ingestion", _next_run_row("daily", at="18:31")),
        ("ingestion", _next_run_row("weekly", day_of_week="saturday", at="10:00")),
        ("testing", _next_run_row("15m")),
    ],
)
def test_next_run_written_after_real_job_advances(next_run_scheduler, kind, row):
    scheduler, updates, submissions, tick = next_run_scheduler
    schedules = ([row], []) if kind == "testing" else ([], [row])
    scheduler._update_jobs(*schedules)
    job = scheduler._jobs["a"]
    updates.clear()
    job.next_run = dt.datetime.now() - dt.timedelta(seconds=5)
    tick()
    expected = scheduler_module._coerce_datetime(job.next_run)
    assert expected > scheduler_module._now()
    assert [u for u in updates if "next_run" in u[2]] == [(kind, "a", {"next_run": expected})]
    assert updates[0][2]["last_status"] == "queued"
    updates.clear()
    scheduler._update_jobs(*schedules)
    tick()
    assert not updates
    assert len(submissions) == 1


@pytest.mark.parametrize("result", ["duplicate_running", "duplicate_recent", "not_saturday", "failed"])
def test_next_run_preserves_skipped_or_failed_submission(next_run_scheduler, result):
    scheduler, updates, submissions, tick = next_run_scheduler
    row = _next_run_row()
    if result == "not_saturday":
        row["dataset"] = "_weekend_compensation"
        scheduler._weekend_compensation_due = lambda: False
    elif result == "failed":
        def fail(*_args, **_kwargs):
            raise ValueError("failed")

        scheduler._submit_ingestion = fail
    scheduler._tracker.is_running = lambda _: result == "duplicate_running"
    scheduler._recent_dataset_submission_exists = lambda *_: result == "duplicate_recent"
    scheduler._update_jobs([], [row])
    updates.clear()
    scheduler._jobs["a"].next_run = dt.datetime.now() - dt.timedelta(seconds=5)
    tick()
    assert not submissions
    assert updates[0][2]["last_status"] == ("failed" if result == "failed" else "skipped")
    assert updates[0][2]["last_error"] == result
    assert "next_run" not in updates[0][2]
    assert updates[1:] == [("ingestion", "a", {"next_run": scheduler._next_run_for("a")})]


@pytest.mark.parametrize("replace", [False, True])
def test_next_run_does_not_publish_retired_job(next_run_scheduler, replace):
    scheduler, updates, _, tick = next_run_scheduler
    scheduler._update_jobs([], [_next_run_row()])
    old = scheduler._jobs["a"]
    old.next_run = dt.datetime.now() - dt.timedelta(seconds=5)
    scheduler._submit_ingestion = lambda *_: scheduler._update_jobs([], [_next_run_row("4h")] if replace else [])
    updates.clear()
    tick()
    projected = [u[2]["next_run"] for u in updates if "next_run" in u[2]]
    assert projected == ([scheduler._next_run_for("a")] if replace else [])
    assert old is not scheduler._jobs.get("a")


def test_next_run_retries_projection_without_resubmission(next_run_scheduler, monkeypatch):
    scheduler, updates, submissions, tick = next_run_scheduler
    scheduler._update_jobs([], [_next_run_row(), dict(_next_run_row(), schedule_id="b")])
    updates.clear()
    for job in scheduler._jobs.values():
        job.next_run = dt.datetime.now() - dt.timedelta(seconds=5)
    write = scheduler._update_ingestion_schedule
    failed = []

    def fail_once(sid, **fields):
        if sid == "a" and "next_run" in fields and not failed:
            failed.append(sid)
            raise RuntimeError("temporary write failure")
        write(sid, **fields)

    scheduler._update_ingestion_schedule = fail_once
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: 100.0)
    tick()
    tick()
    assert failed == ["a"]
    assert [u[1] for u in updates if "next_run" in u[2]] == ["b"]
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: 160.0)
    tick()
    tick()
    assert [u[1] for u in updates if "next_run" in u[2]] == ["b", "a"]
    assert updates[-1][2] == {"next_run": scheduler._next_run_for("a")}
    assert len(submissions) == 2


@pytest.mark.parametrize("kind", ["testing", "ingestion", "failed"])
def test_manual_submission_does_not_republish_expired_next_run(next_run_scheduler, kind):
    scheduler, updates, _, _ = next_run_scheduler
    row = _next_run_row()
    scheduler._update_jobs(*(([row], []) if kind == "testing" else ([], [row])))
    scheduler._fetchall = lambda *_: []
    job = scheduler._jobs["a"]
    expired = job.next_run = dt.datetime.now() - dt.timedelta(seconds=5)
    updates.clear()
    if kind == "testing":
        scheduler.run_testing_for_schedule("a")
    elif kind == "ingestion":
        scheduler.run_ingestion_for_schedule("a", "stock_basic", "incremental")
    else:
        def fail(*_):
            raise ValueError("failed")

        scheduler._submit_ingestion = fail
        with pytest.raises(ValueError, match="failed"):
            scheduler.run_ingestion_for_schedule("a", "stock_basic", "incremental")
    assert job.next_run == expired
    assert len(updates) == 1 and "next_run" not in updates[0][2]
    assert updates[0][2]["last_status"] == ("failed" if kind == "failed" else "queued")


def test_next_run_publishes_completed_jobs_when_later_callback_raises(next_run_scheduler):
    scheduler, updates, _, tick = next_run_scheduler
    scheduler._update_jobs([], [_next_run_row(), dict(_next_run_row(), schedule_id="b")])
    updates.clear()
    scheduler._jobs["a"].next_run = dt.datetime.now() - dt.timedelta(seconds=10)
    scheduler._jobs["b"].next_run = dt.datetime.now() - dt.timedelta(seconds=5)

    def fail():
        raise RuntimeError("second callback failed")

    scheduler._jobs["b"].job_func = fail
    tick()
    assert scheduler._jobs["b"].last_run is None
    assert [u for u in updates if "next_run" in u[2]] == [
        ("ingestion", "a", {"next_run": scheduler._next_run_for("a")})
    ]


def test_default_schedule_catalog_rejects_mode_insensitive_duplicate(monkeypatch):
    duplicate = dict(next(item for item in _DEFAULT_SCHEDULES if item["dataset"] == "stock_basic"))
    duplicate["mode"] = "incremental"
    monkeypatch.setattr(schedule_catalog_module, "_DEFAULT_SCHEDULES", [*_DEFAULT_SCHEDULES, duplicate])

    catalog = schedule_catalog_module.get_default_schedule_catalog()

    assert catalog["complete"] is False
    assert "mode-insensitive default dataset has multiple schedules: stock_basic" in catalog["errors"]


def test_targeted_dividend_refresh_uses_current_and_next_window(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    updates = []
    scheduler._resolve_suspend_d_refresh_range = lambda strategy: (
        dt.date(2026, 8, 10),
        dt.date(2026, 8, 11),
    )
    scheduler._update_ingestion_schedule = lambda schedule_id, **kwargs: updates.append(
        (schedule_id, kwargs)
    )

    class _Engine:
        def sync(self, **kwargs):
            calls.append(kwargs)
            return SimpleNamespace(ok=True, error=None)

    monkeypatch.setattr(scheduler_module, "TushareSyncEngine", _Engine)
    scheduler._run_targeted_tushare_refresh(
        uuid.uuid4(),
        "schedule-dividend",
        "dividend",
        "incremental",
        "schedule",
        {"date_strategy": "current_and_next_trading_day"},
    )
    assert calls[0]["spec"].name == "dividend"
    assert calls[0]["start_date"] == dt.date(2026, 8, 10)
    assert calls[0]["end_date"] == dt.date(2026, 8, 11)
    assert updates[0][1]["last_status"] == "success"


def test_schedule_hygiene_reports_without_automatic_cleanup():
    findings = TDXScheduler._schedule_hygiene_findings(
        [
            {"schedule_id": "stock-init", "dataset": "stock_basic", "mode": "init", "frequency": "daily", "options": {}},
            {
                "schedule_id": "stock-incremental",
                "dataset": "stock_basic",
                "mode": "incremental",
                "frequency": "daily",
                "options": {},
            },
            {"schedule_id": "suspend-hourly", "dataset": "suspend_d", "mode": "incremental", "frequency": "1h", "options": {}},
            {
                "schedule_id": "suspend-fixed",
                "dataset": "_suspend_d_preopen_0905",
                "mode": "incremental",
                "frequency": "daily",
                "options": {"at": "09:05"},
            },
            {"schedule_id": "anns", "dataset": "anns_metadata", "mode": "incremental", "frequency": "1h", "options": {}},
            {
                "schedule_id": "weekend",
                "dataset": "_weekend_compensation",
                "mode": "incremental",
                "frequency": "daily",
                "options": {"at": "10:00"},
            },
        ]
    )

    by_code = {finding["code"]: finding for finding in findings}
    assert by_code["duplicate_mode_insensitive_dataset"]["action"] == "review_only_no_automatic_delete"
    assert by_code["unbounded_high_frequency_review"]["action"] == "preserve_until_availability_window_is_approved"
    assert by_code["overlapping_suspend_refresh_cadence"]["action"] == "review_only_preserve_pretrade_coverage"
    assert by_code["weekend_compensation_not_weekly"]["action"] == "align_with_canonical_saturday_schedule"


def test_non_saturday_legacy_weekend_schedule_skips_before_job_creation():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    scheduler._weekend_compensation_due = lambda: False
    scheduler._next_run_for = lambda _schedule_id: None
    scheduler._update_ingestion_schedule = lambda *args, **kwargs: calls.append((args, kwargs))
    scheduler._submit_ingestion = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("non-Saturday legacy cadence must stop before job submission")
    )

    scheduler._scheduled_ingestion_run(
        "weekend-schedule",
        "_weekend_compensation",
        "incremental",
        {"at": "10:00"},
        "daily",
    )

    assert calls[0][0] == ("weekend-schedule",)
    assert calls[0][1]["last_status"] == "skipped"
    assert calls[0][1]["last_error"] == "not_saturday"


def test_scheduled_fire_proceeds_without_any_cooldown_gate():
    """BUG-966: no default cooldown is allowed — a daily schedule must fire at
    its due time even if it already fired hours earlier (the removed 23h DB
    claim cooldown silently swallowed a full trading day of core syncs)."""
    assert not hasattr(TDXScheduler, "_claim_scheduled_fire")
    assert not hasattr(TDXScheduler, "_frequency_cooldown_seconds")

    scheduler = TDXScheduler.__new__(TDXScheduler)
    submitted = []
    scheduler._tracker = SimpleNamespace(is_running=lambda _key: False)
    scheduler._recent_dataset_submission_exists = lambda *_args, **_kwargs: False
    scheduler._is_trading_day = lambda _d: True
    scheduler._compute_auto_range = lambda _dataset: (dt.date(2026, 8, 3), dt.date(2026, 8, 3))
    scheduler._execute = lambda *_args, **_kwargs: None
    scheduler._submit_ingestion = lambda *args, **kwargs: submitted.append((args, kwargs))
    scheduler._next_run_for = lambda _schedule_id: None
    scheduler._update_ingestion_schedule = lambda *args, **kwargs: None

    scheduler._scheduled_ingestion_run(
        "daily-schedule",
        "kline_daily_raw",
        "incremental",
        {"at": "16:10"},
        "daily",
    )

    assert len(submitted) == 1
    args, _kwargs = submitted[0]
    assert args[:4] == ("daily-schedule", "kline_daily_raw", "incremental", "schedule")
    assert args[4]["start_date"] == "2026-08-03"
    assert args[4]["end_date"] == "2026-08-03"
    assert "job_id" in args[4]


def _go_audit_sweep_scheduler(job_rows, audit_max):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    recorded = []
    for row in job_rows:
        row.setdefault("finished_at", dt.datetime(2026, 8, 3, 18, tzinfo=dt.timezone.utc))

    def _fetchall(sql, params=()):
        if "FROM market.ingestion_jobs" in sql:
            return job_rows
        if "dataset_date_refresh_audit" in sql:
            day = params[1]
            return [{"cal_date": day, "proven": audit_max is not None and audit_max >= day,
                     "superseded": False}]
        raise AssertionError(f"unexpected SQL: {sql[:80]}")

    scheduler._fetchall = _fetchall
    scheduler._record_refresh_audit_from_table_range = lambda **kwargs: recorded.append(kwargs)
    return scheduler, recorded


def _go_job(job_id, start, end, dataset="kline_daily_raw"):
    return {"job_id": job_id, "finished_at": dt.datetime.combine(end, dt.time(18), tzinfo=dt.timezone.utc), "summary": {
        "dataset": dataset, "start_date": start.isoformat(), "end_date": end.isoformat(), "via": "go_init",
    }}


def _go_audit_history(jobs, evidence, *, incomplete=(), protected=()):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    writes, cleared = [], []

    def fetch(sql, params=()):
        if "dataset_date_refresh_audit" not in sql:
            return jobs
        start, end, dataset, job_id, finished_at = params
        assert finished_at == next(j["finished_at"] for j in jobs if j["job_id"] == job_id)
        days = (start + dt.timedelta(days=i) for i in range((end - start).days + 1))
        return [{"cal_date": day, "proven": evidence.get((dataset, day)) == job_id,
                 "superseded": day in protected} for day in days if day.weekday() < 5]

    def record(dataset, job_id, start_date, end_date, **_kwargs):
        writes.append((job_id, start_date, end_date))
        if job_id in incomplete:
            return False
        for i in range((end_date - start_date).days + 1):
            evidence[dataset, start_date + dt.timedelta(days=i)] = job_id
        return True

    scheduler._fetchall = fetch
    scheduler._record_refresh_audit_from_table_range = record
    scheduler._execute = lambda _sql, params: cleared.append(params[1])
    return scheduler, writes, cleared


@pytest.mark.parametrize("existing", ["older", "latest", None])
def test_go_audit_reconcile_overlapping_day_has_one_stable_owner(existing):
    day = dt.date(2026, 12, 14)
    key = ("kline_daily_raw", day)
    jobs = [_go_job("latest", day, day), _go_job("older", day, day)]
    jobs[0]["summary"] = json.dumps(dict(jobs[0]["summary"], dataset="", data_kind="kline_daily_raw_go"))
    evidence = {key: existing}
    scheduler, writes, _ = _go_audit_history(jobs, evidence)
    for _ in range(2):
        scheduler._last_go_audit_reconcile_sweep = None
        scheduler._reconcile_go_job_refresh_audit()
        assert evidence[key] == "latest"
    assert writes == ([] if existing == "latest" else [("latest", day, day)])


def test_go_audit_reconcile_keeps_uncovered_dates_and_separate_datasets():
    first, second, third, fourth = (dt.date(2026, 12, n) for n in range(14, 18))
    jobs = [_go_job("latest", second, second), _go_job("older", first, fourth),
            _go_job("minute", second, second, "kline_minute_raw")]
    evidence = {("kline_daily_raw", third): "older"}
    scheduler, writes, cleared = _go_audit_history(jobs, evidence)
    scheduler._reconcile_go_job_refresh_audit()
    assert writes == [("latest", second, second), ("older", first, first), ("older", fourth, fourth),
                      ("minute", second, second)]
    assert "older" not in cleared
    writes.clear()
    scheduler._last_go_audit_reconcile_sweep = None
    scheduler._reconcile_go_job_refresh_audit()
    assert not writes


def test_go_audit_reconcile_does_not_fall_back_after_failed_validation():
    day = dt.date(2026, 12, 14)
    jobs = [_go_job("latest", day, day), _go_job("older", day, day)]
    scheduler, writes, cleared = _go_audit_history(jobs, {}, incomplete={"latest"})
    scheduler._reconcile_go_job_refresh_audit()
    assert writes == [("latest", day, day)]
    assert not cleared


def test_go_audit_reconcile_preserves_newer_failure_and_batches_adjacent_dates():
    first, second, third = (dt.date(2026, 12, n) for n in range(14, 17))
    scheduler, writes, cleared = _go_audit_history([_go_job("older", first, third)], {}, protected={third})
    scheduler._reconcile_go_job_refresh_audit()
    assert writes == [("older", first, second)]
    assert not cleared


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "kline_minute_raw"])
def test_go_audit_rejection_precedes_enqueue_and_does_not_claim_ownership(monkeypatch, dataset):
    day = dt.date(2026, 12, 14)
    job = _go_job(uuid.uuid4(), day, day, dataset)
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    scheduler._fetchall = lambda *_: [{"cal_date": day}]
    scheduler._recent_trading_floor = lambda _: day
    scheduler._raw_date_observation = lambda *_: (1, None, {"expected_symbols": 1, "incomplete_symbols": 0})
    calls = []
    cursor = SimpleNamespace(execute=lambda sql, args: calls.append((sql, args)), fetchone=lambda: None)
    conn = SimpleNamespace(autocommit=True, cursor=lambda: nullcontext(cursor),
                           rollback=lambda: calls.append("rollback"), commit=lambda: pytest.fail("stale commit"))
    monkeypatch.setattr(scheduler_module, "_get_conn", lambda _: nullcontext(conn))
    args = dict(dataset=dataset, job_id=job["job_id"], start_date=day, end_date=day, data_source="tdx_api")
    stamp = job["finished_at"].isoformat()
    assert scheduler._record_refresh_audit_from_table_range(
        **args, metadata={"audit_reconcile": True, "go_finished_at": stamp},
    ) is False
    lock, owner, end = calls
    assert "pg_advisory_xact_lock" in lock[0] and lock[1] == (dataset, day)
    assert "FOR SHARE OF j" in owner[0] and stamp in owner[1]
    assert end == "rollback" and conn.autocommit is True
    with pytest.raises(scheduler_module.GoAuditSuperseded):
        scheduler._record_refresh_audit_from_table_range(**args, metadata={"go_task_id": "live"})


def test_go_audit_late_watcher_preserves_newer_schedule(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    day = dt.date(2026, 12, 14)
    scheduler._latest_completed_trading_day = lambda: day
    changes = []
    scheduler._execute = lambda sql, *_: changes.append(sql)
    scheduler._log_ingestion_run = lambda *_, **_kw: None
    scheduler._update_ingestion_schedule = lambda *_, **_kw: pytest.fail("late schedule overwrite")

    def superseded(**_):
        changes.append("rejected")
        raise scheduler_module.GoAuditSuperseded("newer receipt")

    scheduler._record_refresh_audit_from_table_range = superseded
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda _: None)
    for method, payload in (("post", {"task_id": "accepted"}), ("get", {"status": "success"})):
        monkeypatch.setattr(scheduler_module.requests, method, lambda *_, data=payload, **_kw: SimpleNamespace(
            raise_for_status=lambda: None, json=lambda: {"code": 0, "data": data}))
    scheduler._run_go_incremental(uuid.uuid4(), "schedule", "kline_daily_raw", "schedule", {
        "start_date": str(day), "end_date": str(day), "codes": ["000001.SZ"]})
    assert changes[-1] == "rejected"
    assert not any("status='failed'" in sql for sql in changes)


@pytest.mark.parametrize("interleave", [
    "later_success", "later_failure", "before_eligibility", "before_receipt",
    "before_schedule", "changed_completion", "changed_before_receipt", "unchanged",
])
def test_go_audit_dev_interleaving_retains_current_owner(monkeypatch, interleave):
    """Use the real PostgreSQL statements. Keep all writes inside a rolled-back DEV transaction."""
    if os.getenv("AISTOCK_RUN_BUG2334_DEV_DB") != "1":
        pytest.skip("requires the existing local DEV database")
    from dotenv import dotenv_values
    from backend.services.data_refresh_audit import DataRefreshAuditRepository

    settings = dotenv_values(_runtime_repo_root() / ".env")
    dsn = {k: settings[f"TDX_DB_DEV_{v}"] for k, v in (
        ("host", "HOST"), ("port", "PORT"), ("dbname", "NAME"), ("user", "USER"), ("password", "PASSWORD"),
    )}
    assert (dsn["host"], str(dsn["port"]), dsn["dbname"]) == ("127.0.0.1", "5433", "aistock_dev")
    conn = psycopg2.connect(**dsn, connect_timeout=5, options="-c statement_timeout=10000 -c lock_timeout=1500")
    try:
        scheduler = TDXScheduler.__new__(TDXScheduler)
        scheduler._db_cfg = {}
        monkeypatch.setattr(scheduler_module, "_get_conn", lambda _: nullcontext(conn))
        cur = conn.cursor()
        cur.execute("SELECT current_database()")
        assert cur.fetchone() == ("aistock_dev",)
        day = dt.date(2026, 12, 14)
        ds = "kline_daily_raw"
        first, second, schedule_id = (uuid.uuid4() for _ in range(3))
        summary = json.dumps(_go_job(first, day, day)["summary"])
        cur.execute("""INSERT INTO market.ingestion_schedules
            (schedule_id, dataset, mode, frequency, enabled, last_status, last_error)
            VALUES (%s, %s, 'incremental', 'daily', TRUE, 'failed', 'watcher error')""", (schedule_id, ds))
        cur.execute("""INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at, finished_at, summary)
            VALUES (%s, 'incremental', 'success', NOW()-interval '5 min', NOW()-interval '3 min', %s)""",
                    (first, summary))

        def receipt():
            cur.execute("""SELECT job_id::text, status, metadata, row_count, error_message, ctid
                FROM market.dataset_date_refresh_audit WHERE dataset=%s AND trade_date=%s AND data_source='tdx_api'""",
                        (ds, day))
            return cur.fetchone()

        def invalidate():
            cur.execute("""UPDATE market.ingestion_jobs SET status=%s, finished_at=NOW() WHERE job_id=%s""",
                        ("success" if interleave.startswith("changed_") else "failed", first))

        snapshot, checks, accepted = [], [], []
        original_fetch = scheduler._fetchall
        original_write = scheduler._record_refresh_audit_from_table_range

        def fetch(sql, params=()):
            if "summary->>'via' = 'go_init'" in sql:
                rows = original_fetch(sql, params)
                return [r for r in rows if str(r["job_id"]) in {str(first), str(second)}]
            if "WITH days AS" in sql and interleave == "before_eligibility":
                invalidate()
            return original_fetch(sql, params)

        def observe(*_):
            checks.append(day)
            return 5223, None, {"expected_symbols": 5223, "incomplete_symbols": 0}

        def write(**kw):
            result = original_write(**kw)
            accepted.append(result)
            return result

        record_success = DataRefreshAuditRepository.record_success

        def publish(repo, **kw):
            if interleave in {"before_receipt", "changed_before_receipt"}:
                invalidate()
            if interleave.startswith("later_") and not snapshot:
                state = "success" if interleave == "later_success" else "failed"
                cur.execute("""INSERT INTO market.ingestion_jobs
                    (job_id, job_type, status, created_at, finished_at, summary)
                    VALUES (%s, 'incremental', %s, NOW()-interval '2 min', NOW(), %s)""", (second, state, summary))
                args = dict(dataset=ds, trade_date=day, data_source="tdx_api", job_id=str(second), conn=conn,
                            metadata={"raw_date_completeness": {"expected_symbols": 5223}, "writer": "watcher"})
                if state == "success":
                    record_success(repo, row_count=5223, **args)
                else:
                    repo.record_failure(error_message="newer failure", **args)
                snapshot.append(receipt())
            return record_success(repo, **kw)

        def update(sql, params):
            assert "UPDATE market.ingestion_schedules" in sql
            if interleave in {"before_schedule", "changed_completion"}:
                invalidate()
            cur.execute(sql + " AND schedule_id=%s", (*params, schedule_id))

        monkeypatch.setattr(DataRefreshAuditRepository, "record_success", publish)
        scheduler._fetchall, scheduler._execute = fetch, update
        scheduler._raw_date_observation = observe
        scheduler._record_refresh_audit_from_table_range = write
        scheduler._reconcile_go_job_refresh_audit()
        if interleave.startswith("later_"):
            assert len(snapshot) == 1 and receipt() == snapshot[0]
            assert receipt()[:2] == (str(second), "success" if interleave == "later_success" else "failed")
            assert receipt()[2]["writer"] == "watcher"
            assert accepted == [False]
            scheduler._last_go_audit_reconcile_sweep = None
            scheduler._reconcile_go_job_refresh_audit()
            assert receipt() == snapshot[0] and checks == [day]
        elif interleave in {"before_eligibility", "before_receipt", "changed_before_receipt"}:
            assert receipt() is None
            assert checks == ([] if interleave == "before_eligibility" else [day])
            assert accepted == ([] if interleave == "before_eligibility" else [False])
        else:
            assert accepted == [True] and receipt()[:2] == (str(first), "success")
        cur.execute("SELECT last_status, last_error FROM market.ingestion_schedules WHERE schedule_id=%s", (schedule_id,))
        expected = ("success", None) if interleave == "unchanged" else ("failed", "watcher error")
        assert cur.fetchone() == expected
        cur.execute("SELECT status FROM market.ingestion_jobs WHERE job_id=%s", (first,))
        assert cur.fetchone() == ("failed" if interleave.startswith("before_") else "success",)
    finally:
        conn.rollback()
        conn.close()


def test_go_audit_reconcile_backfills_when_audit_lags():
    """BUG-972: router-triggered Go jobs (summary carries data_kind, not
    dataset) must get audit rows backfilled when the audit cursor lags."""
    job_rows = [
        {
            "job_id": "8d804e81-74a3-4914-9fd0-8428c822dcd3",
            "summary": {
                "data_kind": "kline_minute_raw",
                "mode": "incremental",
                "via": "go_init",
                "start_date": "2026-08-03",
                "end_date": "2026-08-03",
            },
        }
    ]
    scheduler, recorded = _go_audit_sweep_scheduler(job_rows, dt.date(2026, 7, 31))

    scheduler._reconcile_go_job_refresh_audit()

    assert len(recorded) == 1
    call = recorded[0]
    assert call["dataset"] == "kline_minute_raw"
    assert call["start_date"] == dt.date(2026, 8, 3)
    assert call["end_date"] == dt.date(2026, 8, 3)
    assert call["data_source"] == "tdx_api"
    assert call["job_id"] == "8d804e81-74a3-4914-9fd0-8428c822dcd3"


def test_go_audit_reconcile_maps_daily_go_data_kind():
    job_rows = [
        {
            "job_id": "56fefd4d-3e00-4865-964c-5c8ba57c21eb",
            "summary": json.dumps(
                {
                    "data_kind": "kline_daily_raw_go",
                    "via": "go_init",
                    "start_date": "2026-08-03",
                    "end_date": "2026-08-03",
                }
            ),
        }
    ]
    scheduler, recorded = _go_audit_sweep_scheduler(job_rows, None)

    scheduler._reconcile_go_job_refresh_audit()

    assert len(recorded) == 1
    assert recorded[0]["dataset"] == "kline_daily_raw"


def test_go_audit_reconcile_skips_when_audit_current():
    job_rows = [
        {
            "job_id": "abc",
            "summary": {
                "dataset": "kline_minute_raw",
                "via": "go_init",
                "start_date": "2026-08-03",
                "end_date": "2026-08-03",
            },
        }
    ]
    scheduler, recorded = _go_audit_sweep_scheduler(job_rows, dt.date(2026, 8, 3))

    scheduler._reconcile_go_job_refresh_audit()

    assert recorded == []


def test_go_audit_reconcile_cadence_gates_repeat_sweeps():
    job_rows = [
        {
            "job_id": "abc",
            "summary": {
                "dataset": "kline_minute_raw",
                "via": "go_init",
                "start_date": "2026-08-03",
                "end_date": "2026-08-03",
            },
        }
    ]
    scheduler, recorded = _go_audit_sweep_scheduler(job_rows, dt.date(2026, 7, 31))

    scheduler._reconcile_go_job_refresh_audit()
    assert len(recorded) == 1
    # second sweep within the 10-minute cadence window must not touch the DB
    scheduler._fetchall = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("cadence gate must short-circuit before any SQL")
    )
    scheduler._reconcile_go_job_refresh_audit()
    assert len(recorded) == 1


def test_success_ingestion_schedule_update_clears_previous_error():
    scheduler, calls = _scheduler_with_execute_capture()

    scheduler._update_ingestion_schedule("schedule-id", last_status="success")

    sql, params = calls[0]
    assert "last_status=%s" in sql
    assert "last_error=NULL" in sql
    assert "schedule-id" in params


def test_queued_ingestion_schedule_update_keeps_previous_error():
    scheduler, calls = _scheduler_with_execute_capture()

    scheduler._update_ingestion_schedule("schedule-id", last_status="queued")

    sql, _ = calls[0]
    assert "last_status=%s" in sql
    assert "last_error" not in sql


def test_stale_queued_reconciliation_marks_schedule_created_jobs_failed():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    seen = {}
    job_id = uuid.uuid4()
    schedule_id = uuid.uuid4()

    def _fetchall(sql, params=()):
        seen["sql"] = sql
        seen["params"] = params
        return [{"job_id": job_id, "schedule_id": str(schedule_id)}]

    def _execute(sql, params=()):
        seen["schedule_sql"] = sql
        seen["schedule_params"] = params

    scheduler._fetchall = _fetchall
    scheduler._execute = _execute

    count = scheduler._reconcile_stale_queued_ingestion_jobs(
        older_than_minutes=0,
        dataset="ANNS_METADATA",
        mode="INCREMENTAL",
        reason="unit_test",
    )

    assert count == 1
    assert "status = 'failed'" in seen["sql"]
    assert "started_at IS NULL" in seen["sql"]
    assert "triggered_by', '') IN ('schedule', 'data_sync_target_due')" in seen["sql"]
    assert "triggered_by', '') = 'schedule'" in seen["sql"]
    assert "triggered_by', '') = 'data_sync_target_due'" in seen["sql"]
    assert seen["params"][2] == "120"
    assert seen["params"][3] == "anns_metadata"
    assert seen["params"][5] == "incremental"
    assert "UPDATE market.ingestion_schedules" in seen["schedule_sql"]
    assert "last_status = 'failed'" in seen["schedule_sql"]
    assert seen["schedule_params"] == ("unit_test", str(schedule_id))


def test_stale_target_queue_job_releases_target_without_deleting_history(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    job_id = uuid.uuid4()

    scheduler._fetchall = lambda _sql, _params=(): [
        {
            "job_id": job_id,
            "schedule_id": None,
            "data_sync_target_id": "target-1",
            "triggered_by": "data_sync_target_due",
        }
    ]
    scheduler._execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("target-created jobs must not update an unrelated schedule")
    )

    class _Repo:
        def mark_retry(self, target_id, **kwargs):
            calls.append(("retry", target_id, kwargs))

        def record_attempt(self, record):
            calls.append(("attempt", record.status, record.target_id, record.job_id))

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())

    assert scheduler._reconcile_stale_queued_ingestion_jobs() == 1
    assert calls[0][0:2] == ("retry", "target-1")
    assert calls[1] == ("attempt", "retry", "target-1", str(job_id))


def test_normal_ingestion_options_cannot_claim_compute_identity(monkeypatch):
    from backend.routers import ingestion as api

    injected = {
        "dataset": "factor_metrics_compute", "mode": "host_continuation",
        "job_type": "factor_metrics_compute", "status_source": "dispatch",
        "dispatch_task_id": "copied", "continuation_grant": {}, "host_continuation": True,
        "publication_status": "published", "via": "go_init", "resumed_from_task_id": "copied",
    }
    created = []
    submitted = []
    job = uuid.uuid4()

    def create(job_type, summary):
        created.append((job_type, summary))
        return job

    monkeypatch.setattr(api, "_create_job", create)
    monkeypatch.setattr(api.scheduler, "run_ingestion_now", lambda **kwargs: submitted.append(kwargs) or "run")
    api.trigger_ingestion_run(api.IngestionRunRequest(
        dataset="sector_data", mode="incremental", options={**injected, "workers": 2},
    ))
    assert created == [("incremental", {"dataset": "sector_data", "mode": "incremental", "workers": 2})]
    assert submitted[0]["options"] == {"workers": 2, "job_id": str(job)}


def test_stale_running_reconciliation_times_out_only_expired_job_and_updates_schedule():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    seen = {}
    job_id = uuid.uuid4()
    schedule_id = uuid.uuid4()

    def _fetchall(sql, params=()):
        seen["sql"] = sql
        seen["params"] = params
        return [{"job_id": job_id, "schedule_id": str(schedule_id), "data_sync_target_id": None}]

    def _execute(sql, params=()):
        seen["schedule_sql"] = sql
        seen["schedule_params"] = params

    scheduler._fetchall = _fetchall
    scheduler._execute = _execute

    count = scheduler._reconcile_stale_running_ingestion_jobs(
        older_than_minutes=120,
        dataset="SECTOR_DATA",
        mode="INCREMENTAL",
        reason="unit_test_stale_running",
    )

    assert count == 1
    assert "status = 'timeout'" in seen["sql"]
    assert "status = 'running'" in seen["sql"]
    assert "started_at IS NOT NULL" in seen["sql"]
    assert "started_at < NOW() - (%s || ' minutes')::interval" in seen["sql"]
    assert "finished_at = NOW()" in seen["sql"]
    assert seen["params"][1:] == (
        "120",
        "sector_data",
        "sector_data",
        "incremental",
        "incremental",
    )
    summary_patch = json.loads(seen["params"][0])
    assert summary_patch["schema_version"] == "ingestion_stale_running_reconciliation_v1"
    assert summary_patch["stale_previous_status"] == "running"
    assert summary_patch["stale_running_timeout_minutes"] == 120
    assert "UPDATE market.ingestion_schedules" in seen["schedule_sql"]
    assert "last_status IN ('queued', 'running')" in seen["schedule_sql"]
    assert seen["schedule_params"] == ("unit_test_stale_running", str(schedule_id))


def test_stale_running_target_job_releases_retry_target_with_explicit_attempt(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    job_id = uuid.uuid4()
    scheduler._fetchall = lambda _sql, _params=(): [
        {
            "job_id": job_id,
            "schedule_id": None,
            "data_sync_target_id": "target-stale-running",
            "triggered_by": "data_sync_target_due",
        }
    ]
    scheduler._execute = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("target-created stale job must not update an unrelated schedule")
    )

    class _Repo:
        def mark_retry(self, target_id, **kwargs):
            calls.append(("retry", target_id, kwargs))

        def record_attempt(self, record):
            calls.append(("attempt", record))

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())

    assert scheduler._reconcile_stale_running_ingestion_jobs() == 1
    assert calls[0][0:2] == ("retry", "target-stale-running")
    attempt = calls[1][1]
    assert attempt.status == "retry"
    assert attempt.trigger_source == "stale_running_reconciliation"
    assert attempt.job_id == str(job_id)
    assert attempt.context_json["previous_status"] == "running"


def test_script_ingestion_job_started_at_uses_database_clock(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    job_id = uuid.uuid4()

    class CompletedProcess:
        returncode = 0
        stdout = ""
        stderr = ""

    def _execute(sql, params=()):
        calls.append((sql, params))

    scheduler._execute = _execute
    scheduler._extract_job_id_from_cmd = lambda _cmd: job_id
    scheduler._update_ingestion_schedule = lambda *args, **kwargs: None
    scheduler._log_ingestion_run = lambda *args, **kwargs: None
    scheduler._extract_cmd_arg = lambda *args, **kwargs: None
    scheduler._parse_cmd_date = lambda *args, **kwargs: None
    scheduler._record_refresh_audit_from_table_range = lambda *args, **kwargs: None

    monkeypatch.setattr(
        "backend.ingestion.tdx_scheduler.subprocess.run",
        lambda *args, **kwargs: CompletedProcess(),
    )

    scheduler._run_ingestion_process(
        uuid.uuid4(),
        str(uuid.uuid4()),
        "anns_metadata",
        "incremental",
        "schedule",
        ["python", "scripts/sync_anns_metadata_incremental.py", "--job-id", str(job_id)],
    )

    first_sql, first_params = calls[0]
    assert "started_at=COALESCE(started_at, NOW())" in first_sql
    assert first_params == (job_id,)



def test_refresh_schedules_reconciles_due_sync_targets():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    scheduler._reconcile_lost_go_jobs = lambda: calls.append("go_identity")
    scheduler._reconcile_stale_running_ingestion_jobs = lambda: calls.append("stale_running")
    scheduler._reconcile_stale_queued_ingestion_jobs = lambda: calls.append("stale_queued")
    scheduler._fetchall = lambda sql, params=(): []
    scheduler._update_jobs = lambda testing, ingestion: calls.append(("jobs", list(testing), list(ingestion)))
    scheduler._reconcile_recovered_final_targets = lambda: calls.append("final_recovery")
    scheduler._reconcile_due_data_sync_targets = lambda: calls.append("due")

    scheduler.refresh_schedules()

    assert calls == ["go_identity", "stale_running", "stale_queued", ("jobs", [], []), "final_recovery", "due"]


def test_go_provider_population_includes_real_ipo_quotes_without_widening_buy_pool():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    def fetch(sql, params):
        assert "UNION" in sql and "market.kline_daily_raw" in sql
        assert "stock_universe" not in sql
        assert params == (dt.date(2026, 10, 15), dt.date(2026, 10, 15))
        return [{"ts_code": "301569.SZ"}, {"ts_code": "920162.BJ"}]
    scheduler._fetchall = fetch
    assert scheduler._go_provider_codes(dt.date(2026, 10, 15), dt.date(2026, 10, 15)) == ["301569.SZ"]


def test_go_default_population_ends_before_delisting_effective_day_but_keeps_quote_evidence():
    scheduler = TDXScheduler.__new__(TDXScheduler)

    def fetch(sql, params):
        assert "delist_date>start_day" in sql
        assert "delist_date>=start_day" not in sql
        assert "k.trade_date BETWEEN start_day AND end_day" in sql
        assert "k.volume_hand>0 OR k.volume_shares>0" in sql
        assert "stock_universe" not in sql and "list_status='L'" not in sql
        assert params == (dt.date(2026, 10, 23), dt.date(2026, 10, 23))
        return [{"ts_code": "000001.SZ"}]

    scheduler._fetchall = fetch
    assert scheduler._go_provider_codes(dt.date(2026, 10, 23), dt.date(2026, 10, 23)) == ["000001.SZ"]


def test_go_provider_population_excludes_b_shares_from_both_source_branches():
    scheduler = TDXScheduler.__new__(TDXScheduler)

    def fetch(sql, params):
        assert "stock_universe" not in sql
        assert "population" in sql
        assert "00[0-9]{4}[.]SZ" in sql and "6[0-9]{5}[.]SH" in sql
        assert "\\.BJ$" not in sql
        return [{"ts_code": code} for code in ("000001.SZ", "200706.SZ", "201872.SZ", "900901.SH", "920162.BJ")]

    scheduler._fetchall = fetch
    assert scheduler._go_provider_codes(dt.date(2026, 10, 20), dt.date(2026, 10, 20)) == ["000001.SZ"]


def test_explicit_go_population_does_not_fall_back_when_only_b_shares_requested():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._fetchall = lambda *_: pytest.fail("explicit codes must not widen to the default population")
    day = dt.date(2026, 10, 20)
    assert scheduler._go_provider_codes(day, day, requested_codes=["200706.SZ", "900901.SH"]) == []
    assert scheduler._go_provider_codes(day, day, requested_codes=["200706.SZ", "000001.SZ"]) == ["000001.SZ"]
    assert scheduler._go_provider_codes(day, day, requested_codes=["920296.BJ", "BJ430047"]) == []


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "kline_minute_raw"])
@pytest.mark.parametrize("missing_a", [False, True])
def test_raw_completion_excludes_old_b_quotes_but_preserves_a_share_gaps(dataset, missing_a):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    latest = dt.datetime(2026, 10, 20, 15)
    daily = [{"ts_code": code, "volume_hand": 10, "volume_shares": 1000, "invalid_fact": False}
             for code in ["000001.SZ", "200706.SZ", "920296.BJ"]]
    minute = [{"ts_code": code, "freq": "1m", "bars": 240, "bad_bars": 0,
               "traded": True, "data_max_at": latest} for code in ["000001.SZ", "900901.SH", "920296.BJ"]]
    if missing_a:
        (daily if dataset == "kline_daily_raw" else minute).pop(0)

    def fetch(sql, _params=()):
        if "suspend_d" in sql:
            return []
        if "WITH bounds" in sql:
            return [{"ts_code": code} for code in ["000001.SZ", "200706.SZ", "900901.SH", "920296.BJ"]]
        if "kline_daily_raw" in sql:
            return daily
        if "kline_minute_raw" in sql:
            return minute
        return [{"ts_code": code} for code in ["000001.SZ", "200706.SZ", "900901.SH"]]

    scheduler._fetchall = fetch
    count, _, coverage = scheduler._raw_date_observation(dataset, dt.date(2026, 10, 20))
    assert count == (0 if missing_a else 1 if dataset == "kline_daily_raw" else 240)
    assert coverage == {"expected_symbols": 1, "incomplete_symbols": int(missing_a)}


@pytest.mark.parametrize("missing,invalid,suspended", [(False,False,False), (True,False,False), (False,True,False), (True,False,True)])
def test_daily_completion_does_not_depend_on_minute_schedule(missing, invalid, suspended):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    day = dt.date(2026, 10, 26)
    scheduler._go_provider_codes = lambda start, end: ["000001.SZ", "200706.SZ"]
    minute_reads = []

    def fetch(sql, params=()):
        if "kline_minute_raw" in sql:
            minute_reads.append(sql)
            return []
        if "suspend_d" in sql:
            return [{"ts_code": "000001.SZ", "trade_date": day,
                     "suspend_type": "S", "suspend_timing": None}] if suspended else []
        if "kline_daily_raw" in sql:
            return [] if missing else [{"ts_code": "000001.SZ", "volume_hand": 10,
                                        "volume_shares": 1000, "invalid_fact": invalid}]
        return [{"ts_code": "000001.SZ"}, {"ts_code": "200706.SZ"}]

    scheduler._fetchall = fetch
    count, maximum, coverage = scheduler._raw_date_observation("kline_daily_raw", day)
    assert minute_reads == [], "daily completion must not scan or wait for minute input"
    assert maximum is None and count == int(not missing)
    assert coverage == {"expected_symbols": int(not suspended),
                        "incomplete_symbols": int((missing or invalid) and not suspended)}


def test_full_day_suspension_does_not_excuse_conflicting_actual_turnover():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    day = dt.date(2026, 9, 1)
    scheduler._go_provider_codes = lambda *_a: ["000001.SZ"]
    def fetch(query, _parameters=()):
        if "suspend_d" in query:
            return [{"ts_code": "000001.SZ", "trade_date": day, "suspend_type": "S", "suspend_timing": None}]
        return [{"ts_code": "000001.SZ", "invalid_fact": False, "volume_hand": 1, "volume_shares": 100}]
    scheduler._fetchall = fetch
    count, _maximum, coverage = scheduler._raw_date_observation("kline_daily_raw", day, include_details=True)
    assert count == 1 and coverage["incomplete_symbols"] == 1
    assert coverage["invalid_symbols"] == ["000001.SZ"]


@pytest.mark.parametrize("data_kind", ["kline_minute_raw", "kline_daily_raw_go"])
@pytest.mark.parametrize("entry", ["init", "init_default", "incremental"])
def test_go_manual_routes_pass_explicit_non_b_population(monkeypatch, data_kind, entry):
    from backend.routers import ingestion as api

    day = dt.date(2026, 10, 20)
    calls = []
    selected = []

    def population(start, end, *, requested_codes=None):
        assert start == end == day
        selected.append(requested_codes)
        return ["000001.SZ"]

    monkeypatch.setattr(api.scheduler, "_go_provider_codes", population)
    monkeypatch.setattr(api, "_latest_trading_day_on_or_before", lambda *_: day)
    monkeypatch.setattr(api, "_fetchall", lambda *_: [{"latest": day}])
    monkeypatch.setattr(api, "_create_init_job", lambda *_: uuid.uuid4())
    monkeypatch.setattr(api, "_create_job", lambda *_: uuid.uuid4())
    monkeypatch.setattr(api, "_execute", lambda *_: None)
    monkeypatch.setattr(api.requests, "post", lambda url, **kw: calls.append(kw["json"]) or SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {"code": 0, "data": {"task_id": str(uuid.uuid4())}}))

    if entry in {"init", "init_default"}:
        options = {"start_date": str(day)}
        if entry == "init":
            options["codes"] = ["200706.SZ", "000001.SZ"]
        api.start_ingestion_init(api.IngestionInitRequest(dataset=data_kind, options=options))
        assert selected == [options.get("codes")]
    else:
        api.trigger_go_incremental(api.GoIncrementalRequest(data_kind=data_kind, start_date=str(day)))
        assert selected == [None]
    assert len(calls) == 1
    assert calls[0]["codes"] == ["000001.SZ"]


@pytest.mark.parametrize("data_kind", ["kline_minute_raw", "kline_daily_raw_go"])
def test_go_init_b_only_never_creates_job_or_dispatches_all(monkeypatch, data_kind):
    from fastapi import HTTPException
    from backend.routers import ingestion as api

    monkeypatch.setattr(api, "_latest_trading_day_on_or_before", lambda *_: dt.date(2026, 10, 20))
    monkeypatch.setattr(api, "_create_init_job", lambda *_: pytest.fail("must reject before creating a job"))
    monkeypatch.setattr(api.requests, "post", lambda *_a, **_kw: pytest.fail("empty codes must never mean all"))
    with pytest.raises(HTTPException, match="no non-B-share"):
        api.start_ingestion_init(api.IngestionInitRequest(
            dataset=data_kind, options={"codes": ["200706.SZ", "900901.SH"]}))


@pytest.mark.parametrize("requested", [["200706.SZ"], ["200706.SZ", "000001.SZ"]])
def test_scheduled_explicit_go_codes_exclude_b_before_dispatch(monkeypatch, requested):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    day = dt.date(2026, 10, 20)
    scheduler._latest_completed_trading_day = lambda: day
    scheduler._execute = lambda *_: None
    logs, posted = [], []
    scheduler._log_ingestion_run = lambda *args, **_kwargs: logs.append(args)
    scheduler._record_refresh_audit_from_table_range = lambda **_kw: True
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda *_: None)
    monkeypatch.setattr(scheduler_module.requests, "post", lambda _url, **kw: posted.append(kw["json"]) or SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {"code": 0, "data": {"task_id": str(uuid.uuid4())}}))
    monkeypatch.setattr(scheduler_module.requests, "get", lambda *_a, **_kw: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {"code": 0, "data": {"status": "done"}}))
    scheduler._run_go_incremental(uuid.uuid4(), None, "kline_daily_raw", "unit", {
        "start_date": str(day), "end_date": str(day), "codes": requested})
    if requested == ["200706.SZ"]:
        assert posted == []
        assert logs[-1][4] == "failed"
    else:
        assert len(posted) == 1
        assert posted[0]["codes"] == ["000001.SZ"]


@pytest.mark.parametrize("go_state,expected", [("missing", 1), ("running", 0), ("transport_error", 0),
                                              ("malformed", 0), ("list_disagrees", 0), ("bad_summary", 0)])
def test_orphan_go_reconciliation_requires_explicit_native_absence(monkeypatch, go_state, expected):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    job_id, task_id = uuid.uuid4(), uuid.uuid4()
    queries = []
    def fetch(sql, params=()):
        queries.append((sql, params))
        if "UPDATE market.ingestion_jobs" in sql:
            return [{"job_id": job_id}]
        return [{"job_id": job_id, "summary": "{" if go_state == "bad_summary" else {"dataset": "kline_minute_raw", "via": "go_init"},
                 "accepted_message": json.dumps({"detail": {"phase": "go_task_accepted"},
                                                "summary": {"go_task_id": str(task_id)}})}]
    scheduler._fetchall = fetch
    scheduler._execute = lambda *_: pytest.fail("must not change unrelated schedules")
    def get(url, **kwargs):
        if url.endswith("/api/tasks"):
            tasks = [{"id": str(task_id), "status": "running"}] if go_state == "list_disagrees" else []
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"code": 0, "data": tasks})
        assert url.endswith(str(task_id))
        if go_state == "transport_error":
            raise scheduler_module.requests.ConnectionError("unavailable")
        payload = ({"code": -1, "message": "legacy missing message"} if go_state in {"missing", "list_disagrees"} else
                   {"code": 0, "data": {"status": "running"}} if go_state == "running" else {})
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)
    monkeypatch.setattr(scheduler_module.requests, "get", get)
    assert scheduler._reconcile_lost_go_jobs() == expected
    updates = [sql for sql, _ in queries if "UPDATE market.ingestion_jobs" in sql]
    assert bool(updates) == bool(expected)
    if updates:
        assert "status='running'" in updates[0] and "summary=%s::jsonb" in updates[0]
    # Repeated refreshes must not flood the Go API.
    assert scheduler._reconcile_lost_go_jobs() == 0


def test_orphan_go_reconciliation_has_bounded_refresh_budget(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._fetchall = lambda *_: [{"summary": {}}]
    ticks = iter([0, 11])
    monkeypatch.setattr(scheduler_module.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(scheduler_module.requests, "get", lambda *_: pytest.fail("budget exceeded"))
    assert scheduler._reconcile_lost_go_jobs() == 0


def test_final_target_recovery_sweep_repairs_historical_recovered_family(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._reconcile_recovered_schedule_states = lambda: None
    calls = []
    fixed_now = dt.datetime(2026, 7, 17, 2, 0, tzinfo=dt.timezone.utc)
    monkeypatch.setattr(scheduler_module, "_now", lambda: fixed_now)
    scheduler._fetchall = lambda sql, params=(): [
        {
            "target_id": "target-sector-old",
            "dataset": "sector_data",
            "target_date": dt.date(2026, 7, 15),
        },
        {
            "target_id": "target-other-stale",
            "dataset": "cyq_perf",
            "target_date": dt.date(2026, 7, 15),
        },
    ]
    scheduler._check_dataset_recovered = lambda dataset, target_date: SimpleNamespace(
        status="ok" if dataset == "sector_data" else "stale",
        expected_date=target_date,
    )
    scheduler._reconcile_recovered_target_state = lambda **kwargs: calls.append(kwargs)

    assert scheduler._reconcile_recovered_final_targets() == ["target-sector-old"]
    assert calls == [
        {
            "dataset": "sector_data",
            "target_id": "target-sector-old",
            "target_date": dt.date(2026, 7, 15),
            "trigger_source": "data_sync_target_final_recovery_sweep",
            "finished_at": fixed_now,
            "context": {"precheck": "historical_target_already_recovered"},
        }
    ]
    assert scheduler._reconcile_recovered_final_targets() == []


def test_final_recovery_sweep_repairs_schedule_even_when_targets_already_reconciled(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 11, 6, tzinfo=dt.timezone.utc))
    scheduler._fetchall = lambda *_: []  # no final targets remain after recovery
    scheduler._reconcile_recovered_schedule_states = lambda: calls.append("schedule_projection")
    assert scheduler._reconcile_recovered_final_targets() == []
    assert calls == ["schedule_projection"]
    scheduler._reconcile_recovered_final_targets()
    assert calls == ["schedule_projection"]  # reuse the existing ten-minute sweep


def test_alarm_recovery_candidates_are_fair_and_include_reconciled_targets():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._reconcile_recovered_schedule_states = lambda: None
    captured = []
    scheduler._fetchall = lambda query, params=(): captured.append(query) or []
    scheduler._reconcile_recovered_final_targets()
    query = captured[0]
    assert "ROW_NUMBER() OVER (PARTITION BY dataset" in query
    assert "'reconciled'" in query and "market.data_alerts" in query
    assert "LIMIT 100" in query


@pytest.mark.parametrize("validated", [False, True])
def test_reconciled_target_alarm_requires_current_canonical_validation(monkeypatch, validated):
    from backend.services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    partition = {"dataset": "stock_daily_afterhours", "data_revision": 1, "validated_revision": 1,
                 "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION,
                 "validation_status": "VALID" if validated else "UNVERIFIED", "validation_id": "check"}
    scheduler._fetchall = lambda *_: [{"partition": partition}]
    recovered, alarms = [], []
    scheduler._reconcile_recovered_target_state = lambda **kw: recovered.append(kw)
    monkeypatch.setattr(scheduler_module, "DataHealthAlerter", lambda *_: SimpleNamespace(
        flush=lambda values: alarms.extend(values) or {}))
    scheduler._flush_final_data_sync_alerts([{"target_status": "reconciled", "dataset": "stock_daily_afterhours",
        "target_id": "already-done", "target_date": dt.date(2026, 11, 5)}])
    assert bool(recovered) is validated
    assert alarms == []  # neither target status alone nor source success can fabricate completeness


def test_successful_sector_retry_clears_previous_active_error(monkeypatch):
    import backend.services.sector_data_builder as sector_builder
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []
    scheduler._execute = lambda query, params=(): queries.append((query, params))
    scheduler._audit_sector_build = lambda **_: None
    scheduler._log_ingestion_run = lambda *_a, **_kw: None
    monkeypatch.setattr(sector_builder, "SectorDataBuilder", lambda: SimpleNamespace(build_range=lambda *_: 4920))
    scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "delayed_retry",
        {"job_id": str(uuid.uuid4()), "start_date": "2026-11-06", "end_date": "2026-11-06"})
    patch = next(json.loads(params[1]) for query, params in queries if "summary=" in query)
    assert "error" in patch and patch["error"] is None
    assert "delay_reason" in patch and patch["delay_reason"] is None


def test_recovered_schedule_projection_uses_only_bounded_current_ledger_metadata():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []
    scheduler._execute = lambda query, params=(): queries.append((query, params))
    scheduler._reconcile_recovered_schedule_states()
    query, _params = queries[0]
    assert "LIMIT 100" in query and "SKIP LOCKED" in query
    assert "data_revision=p.validated_revision" in query
    assert "p.refreshed_at>=s.updated_at" not in query
    assert "j.finished_at>p.refreshed_at" in query
    assert "s.last_status IN ('failed','delayed')" in query
    assert "s.last_run_at AT TIME ZONE 'Asia/Shanghai'" in query
    assert "UPDATE market.ingestion_jobs" not in query and "market.kline" not in query


def test_schedule_projection_error_is_visible_and_does_not_stop_other_recovery(monkeypatch, caplog):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    reads = []
    scheduler._fetchall = lambda query, params=(): reads.append(query) or []
    def fail():
        raise RuntimeError("DEV injected projection error")
    scheduler._reconcile_recovered_schedule_states = fail
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 11, 6, tzinfo=dt.timezone.utc))
    assert scheduler._reconcile_recovered_final_targets() == []
    assert len(reads) == 1 and "final_blocked" in reads[0]
    assert "DEV injected projection error" in caplog.text


def test_recent_submission_keeps_running_job_visible_outside_recent_window():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    seen = {}

    def _fetchall(sql, params=()):
        seen["sql"] = sql
        seen["params"] = params
        return [{"job_id": uuid.uuid4()}]

    scheduler._fetchall = _fetchall

    assert scheduler._recent_dataset_submission_exists("index_daily", "incremental") is True
    assert "status IN ('queued', 'pending', 'running')" in seen["sql"]
    assert "status = 'success'" in seen["sql"]
    assert seen["params"][:2] == ("index_daily", "incremental")


def test_recent_submission_can_exclude_current_delayed_job():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    seen = {}
    job_id = uuid.uuid4()

    def _fetchall(sql, params=()):
        seen["sql"] = sql
        seen["params"] = params
        return []

    scheduler._fetchall = _fetchall

    assert scheduler._recent_dataset_submission_exists(
        "sector_data",
        "incremental",
        exclude_job_id=str(job_id),
    ) is False
    assert "job_id::text <> %s::text" in seen["sql"]
    assert seen["params"][2:4] == (str(job_id), str(job_id))


def test_shenwan_reference_targets_use_own_verdict_and_keep_current_fetch(monkeypatch):
    from unittest.mock import Mock

    scheduler = TDXScheduler.__new__(TDXScheduler)
    repo = Mock()
    day = dt.date(2026, 12, 14)
    reference_targets = [
        {"target_id": key, "dataset": "sw_sector", "data_source": "integrity_repair",
         "target_date": fact_date, "metadata": {"integrity_dataset": "sw_index_member"}}
        for key, fact_date in [
            ("current-gap", day), ("verified", dt.date(2026, 12, 13)), ("historical", dt.date(2026, 12, 11)),
        ]
    ]
    repo.list_fillable_targets.return_value = reference_targets
    repo.claim_fillable_target.return_value = True
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 12, 14, 12, tzinfo=dt.timezone.utc))
    scheduler._settle_sw_reference_retry = Mock(side_effect=[False, True, True])
    scheduler._defer_completed_event_fetch = Mock(return_value=False)
    scheduler._defer_obsolete_integrity_fetch = Mock(return_value=False)
    scheduler._check_dataset_recovered = Mock(side_effect=AssertionError("sw_daily cannot prove member recovery"))
    scheduler._final_deadline_for_target = Mock(return_value=None)
    scheduler._recent_dataset_submission_exists = Mock(return_value=False)
    scheduler._target_retry_window_open = Mock(return_value=True)
    scheduler._enqueue_target_retry = Mock(return_value=uuid.uuid4())

    assert scheduler._reconcile_due_data_sync_targets({"sw_sector": {"mode": "incremental"}}) == ["sw_sector"]
    assert [call.kwargs["target_id"] for call in scheduler._settle_sw_reference_retry.call_args_list] == [
        "current-gap", "verified", "historical",
    ]
    assert all(call.kwargs["reference"] == "sw_index_member"
               for call in scheduler._settle_sw_reference_retry.call_args_list)
    assert repo.claim_fillable_target.call_args.args == ("current-gap",)
    assert scheduler._enqueue_target_retry.call_args.kwargs["target"] == reference_targets[0]
    scheduler._check_dataset_recovered.assert_not_called()


def test_shenwan_reference_retry_finalizer_does_not_consume_sw_daily_verdict(monkeypatch):
    from concurrent.futures import Future
    from unittest.mock import Mock

    scheduler = TDXScheduler.__new__(TDXScheduler)
    repo = Mock()
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    day = dt.date(2026, 12, 13)
    scheduler._target_date_for_retry = Mock(return_value=day)
    scheduler._check_dataset_recovered = Mock(side_effect=AssertionError("parent verdict is unrelated"))
    scheduler._settle_sw_reference_retry = Mock(return_value=True)
    future = Future()
    future.set_result(None)
    options = {"data_sync_target_dataset": "sw_sector", "data_sync_target_source": "integrity_repair",
               "integrity_dataset": "sw_index_member"}

    scheduler._finalize_data_sync_target_retry(
        future, target_id="member-retry", dataset="sw_sector", mode="incremental", options=options,
    )

    assert scheduler._settle_sw_reference_retry.call_args.kwargs["reference"] == "sw_index_member"
    assert scheduler._settle_sw_reference_retry.call_args.kwargs["day"] == day
    scheduler._check_dataset_recovered.assert_not_called()
    repo.mark_retry.assert_not_called()


def test_parked_shenwan_target_can_be_reconciled_by_later_dated_proof(monkeypatch):
    from unittest.mock import Mock

    scheduler = TDXScheduler.__new__(TDXScheduler)
    target = {"target_id": "member", "dataset": "sw_sector", "target_date": dt.date(2026, 12, 11),
              "data_source": "integrity_repair", "metadata": {"integrity_dataset": "sw_index_member"},
              "target_status": "final_blocked"}
    scheduler._fetchall = Mock(return_value=[target])
    scheduler._reconcile_recovered_schedule_states = Mock()
    scheduler._settle_sw_reference_retry = Mock(return_value=True)
    scheduler._flush_final_data_sync_alerts = Mock()
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", Mock())

    scheduler._reconcile_recovered_final_targets()

    assert scheduler._settle_sw_reference_retry.call_args.kwargs["target_id"] == "member"
    assert scheduler._settle_sw_reference_retry.call_args.kwargs["reference"] == "sw_index_member"
    scheduler._flush_final_data_sync_alerts.assert_not_called()


def test_due_target_already_covered_is_reconciled_without_job(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    fixed_now = dt.datetime(2026, 7, 13, 16, 0, tzinfo=dt.timezone.utc)
    target_date = dt.date(2026, 7, 13)
    target = {
        "target_id": "target-1",
        "dataset": "index_daily",
        "target_date": target_date,
        "attempt_count": 9,
    }

    class _Repo:
        def list_fillable_targets(self, **kwargs):
            assert kwargs == {"limit": 100, "exclude_operation": "VALIDATE_ONLY", "latest_per_dataset": True}
            return [target]

        def claim_fillable_target(self, *_args, **_kwargs):
            raise AssertionError("covered target must not be leased")

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(scheduler_module, "_now", lambda: fixed_now)
    scheduler._schedule_map_for_enabled_datasets = lambda: {
        "index_daily": {"schedule_id": "schedule-1", "mode": "incremental"}
    }
    scheduler._check_dataset_recovered = lambda dataset, expected_date=None: SimpleNamespace(
        status="ok", dataset=dataset, expected_date=expected_date
    )
    scheduler._reconcile_recovered_target_state = lambda **kwargs: calls.append(("reconcile_state", kwargs))
    scheduler._enqueue_target_retry = lambda **_kwargs: (_ for _ in ()).throw(
        AssertionError("covered target must not submit a job")
    )

    submitted = scheduler._reconcile_due_data_sync_targets()

    assert submitted == []
    assert calls[0] == (
        "reconcile_state",
        {
            "dataset": "index_daily",
            "target_id": "target-1",
            "target_date": target_date,
            "trigger_source": "data_sync_target_precheck",
            "finished_at": fixed_now,
            "context": {"precheck": "already_recovered", "expected_date": "2026-07-13"},
        },
    )


@pytest.mark.parametrize("dataset,verdict,expected", [
    ("kline_daily_raw", {"state": "INCOMPLETE", "gaps": [{"classification": "MISSING", "symbols": ["920680.BJ"]}]}, True),
    ("kline_daily_raw", {"state": "INCOMPLETE", "gaps": [{"classification": "MISSING", "symbols": ["000001.SZ"]}]}, False),
    ("cyq_perf", {"state": "UNVERIFIED", "reason": "complete_source_scan_not_bound_to_revision"}, True),
    ("sector_data", {"state": "INCOMPLETE", "gaps": [{"classification": "INVALID", "ts_code": "000001.SZ"}]}, False),
])
def test_integrity_retry_revalidates_obsolete_scope_before_refetch(monkeypatch, dataset, verdict, expected):
    from backend.services.data_integrity import repository
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queued = []
    scheduler._fetchall = lambda *_a, **_kw: [{"validation_status": verdict["state"], "validation": verdict}]
    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_kw: nullcontext(object()))
    monkeypatch.setattr(repository, "enqueue_validation", lambda _conn, ds, day: queued.append((ds, day)))
    target = {"dataset": dataset, "data_source": "integrity_repair", "target_date": dt.date(2025, 8, 22)}
    assert scheduler._defer_obsolete_integrity_fetch(target) is expected
    assert queued == ([(dataset, dt.date(2025, 8, 22))] if expected else [])
    target["data_source"] = "normal_sync"
    assert scheduler._defer_obsolete_integrity_fetch(target) is False


@pytest.mark.parametrize("confirmed,missing_count,expected", [(True, 1, True), (False, 1, False), (True, 2, False)])
def test_delisting_panel_retry_preserves_gap_without_refetch(monkeypatch, confirmed, missing_count, expected):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    verdict = {"counts": [{"expected": 10, "valid": 10-missing_count, "missing": missing_count,
                           "invalid": 0, "unverified": 0, "legal_na": 0}],
               "gaps": [{"classification": "MISSING", "symbols": ["002731.SZ"]}]}
    def read(query, params):
        if "stock_st_events" in query:
            assert "pub_date<=%s" in query and "imp_date<=%s" in query
            return [{"ts_code": "002731.SZ"}] if confirmed else []
        return [{"validation_status": "INCOMPLETE", "validation": verdict}]
    scheduler._fetchall = read
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: SimpleNamespace(
        mark_retry=lambda *args, **kwargs: calls.append((args, kwargs))))
    target = {"target_id": "target-retired", "dataset": "bak_basic", "data_source": "integrity_repair",
              "target_date": dt.date(2026, 10, 28)}
    assert scheduler._defer_obsolete_integrity_fetch(target) is expected
    assert bool(calls) is expected
    if expected:
        assert calls[0][1]["reason"] == "delisting_panel_optional_fetch_deferred"
        assert calls[0][1]["context"]["source_gap_preserved"] is True


def test_obsolete_integrity_fetch_never_reaches_collector_dispatch(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    target = {"target_id": "old-bse-gap", "dataset": "kline_daily_raw", "data_source": "integrity_repair",
              "target_date": dt.date(2025, 8, 22), "metadata": {"integrity_dataset": "kline_daily_raw"}}
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: SimpleNamespace(
        list_fillable_targets=lambda **_kw: [target]))
    scheduler._defer_obsolete_integrity_fetch = lambda row: row is target
    scheduler._check_dataset_recovered = lambda *_a: pytest.fail("no collector precheck after deferred verification")
    scheduler._enqueue_target_retry = lambda **_kw: pytest.fail("no refetch for an obsolete unsupported gap")
    assert scheduler._reconcile_due_data_sync_targets({"kline_daily_raw": {"mode": "incremental"}}) == []


@pytest.mark.parametrize("metadata", [None, {}, {"schedule_dataset": "sw_sector"},
    {"schedule_dataset": "sw_daily"}, '{"schedule_dataset":"sw_daily"}'])
def test_sw_daily_target_uses_sw_sector_schedule_owner(monkeypatch, metadata):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    target = {
        "target_id": "target-sw",
        "dataset": "sw_daily",
        "target_date": dt.date(2026, 7, 14),
        "attempt_count": 0,
        "metadata": metadata,
    }

    class _Repo:
        def list_fillable_targets(self, **_kwargs):
            return [target]

        def claim_fillable_target(self, target_id, **_kwargs):
            calls.append(("claim", target_id))
            return True

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 8, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._check_dataset_recovered = lambda dataset, expected_date=None: calls.append(
        ("check", dataset, expected_date)
    ) or SimpleNamespace(status="stale", failure_category="audit_stale")
    scheduler._target_retry_window_open = lambda dataset, **kwargs: calls.append(("window", dataset)) or True
    scheduler._recent_dataset_submission_exists = lambda dataset, mode: calls.append(("recent", dataset, mode)) or False
    scheduler._enqueue_target_retry = lambda **kwargs: calls.append(("enqueue", kwargs)) or uuid.uuid4()

    submitted = scheduler._reconcile_due_data_sync_targets(
        {"sw_sector": {"schedule_id": "schedule-sw", "mode": "incremental"}}
    )

    assert submitted == ["sw_sector"]
    assert ("check", "sw_daily", dt.date(2026, 7, 14)) in calls
    assert ("recent", "sw_sector", "incremental") in calls
    enqueue = next(call[1] for call in calls if call[0] == "enqueue")
    assert enqueue["target"] is target
    assert enqueue["execution_dataset"] == "sw_sector"


@pytest.mark.parametrize("dataset,metadata,expected", [
    ("sw_daily", {"schedule_dataset": " SW_DAILY "}, "sw_sector"),
    ("sw_daily", "not-json", "sw_sector"),
    ("sw_daily", {"schedule_dataset": "custom_owner"}, "custom_owner"),
    ("moneyflow_ts", {"schedule_dataset": "stock_moneyflow_ts"}, "stock_moneyflow_ts"),
    ("orphan_dataset", None, "orphan_dataset"),
])
def test_retry_owner_alias_normalization_preserves_other_owners(dataset, metadata, expected):
    assert TDXScheduler._retry_schedule_dataset(dataset, metadata) == expected


def test_sw_daily_level_coverage_normalizes_l1_and_l2_rows():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._fetchall = lambda _sql, _params=(): [
        {
            "trade_date": dt.date(2026, 9, 4),
            "level": "L1",
            "expected": 31,
            "present": 30,
            "missing_codes": ["801010.SI"],
        },
        {
            "trade_date": dt.date(2026, 9, 4),
            "level": "L2",
            "expected": 124,
            "present": 124,
            "missing_codes": [],
        },
    ]

    coverage = scheduler._sw_daily_level_coverage(dt.date(2026, 9, 4))

    assert coverage == {
        "status": "ok",
        "trade_date": dt.date(2026, 9, 4),
        "levels": {
            "L1": {"expected": 31, "present": 30, "missing_codes": ["801010.SI"]},
            "L2": {"expected": 124, "present": 124, "missing_codes": []},
        },
    }


def test_sw_daily_l1_incomplete_is_warning_retry_not_job_failure(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    scheduler._execute = lambda *_args, **_kwargs: None
    scheduler._sw_daily_level_coverage = lambda _end: {
        "status": "ok",
        "trade_date": dt.date(2026, 9, 4),
        "levels": {
            "L1": {"expected": 31, "present": 30, "missing_codes": ["801010.SI"]},
            "L2": {"expected": 124, "present": 124, "missing_codes": []},
        },
    }
    scheduler._schedule_delayed_retry = lambda *args, **kwargs: calls.append((args, kwargs))

    class _Engine:
        def sync(self, *, spec, mode, start_date, end_date, job_id):
            inserted = 154 if spec.name == "sw_daily" else 1
            return SimpleNamespace(ok=True, inserted_rows=inserted)

    monkeypatch.setattr(scheduler_module, "TushareSyncEngine", _Engine)

    scheduler._run_sw_sector_composite_sync(
        run_id=uuid.uuid4(),
        schedule_id=None,
        mode="incremental",
        triggered_by="unit",
        options={},
    )

    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args == ("sw_sector", "incremental")
    assert kwargs["delay_minutes"] == 60
    assert "present=30" in kwargs["reason"]


@pytest.mark.parametrize("failure", ["member_result", "member_exception", "member_and_quote", "classify_result", "none"])
def test_sw_composite_member_failure_does_not_skip_independent_quotes(monkeypatch, failure):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls, writes, updates = [], [], []
    scheduler._execute = lambda query, params=(): writes.append((query, params))
    scheduler._update_ingestion_schedule = lambda sid, **kw: updates.append(kw)
    scheduler._sw_daily_level_coverage = lambda _end: {
        "status": "ok", "levels": {"L1": {"expected": 31, "present": 31},
                                   "L2": {"expected": 124, "present": 124}},
    }
    scheduler._schedule_delayed_retry = lambda *_a, **_kw: pytest.fail("complete quotes need no retry")

    class Engine:
        def sync(self, *, spec, **_kwargs):
            calls.append(spec.name)
            bad = ((failure.startswith("member") and spec.name == "sw_index_member")
                   or (failure == "member_and_quote" and spec.name == "sw_daily")
                   or (failure == "classify_result" and spec.name == "sw_index_classify"))
            if spec.name == "sw_index_member" and failure == "member_exception":
                raise RuntimeError("member transport failed")
            return SimpleNamespace(ok=not bad, inserted_rows=0 if bad else 155,
                                   error="source failed: " + spec.name if bad else None)

    monkeypatch.setattr(scheduler_module, "TushareSyncEngine", Engine)
    children = [str(uuid.uuid4()) for _ in range(3)]
    parent = str(uuid.uuid4())
    scheduler._run_sw_sector_composite_sync(uuid.uuid4(), "schedule", "incremental", "unit",
                                           {"sub_job_ids": children, "job_id": parent})
    assert calls == ["sw_index_classify", "sw_index_member", "sw_daily"]
    assert updates[-1]["last_status"] == ("success" if failure == "none" else "failed")
    parent_result = [params for query, params in writes if "finished_at=NOW()" in query
                     and len(params) == 4 and str(params[-1]) == parent][-1]
    parent_summary = json.loads(parent_result[2])
    if failure == "none":
        assert updates[-1]["last_error"] is None
        assert parent_summary == {"errors": [], "error": None}
    else:
        failing = "sw_index_classify" if failure == "classify_result" else "sw_index_member"
        assert failing in updates[-1]["last_error"]
        assert failing in parent_summary["error"]
    quote = [params for query, params in writes if "finished_at=NOW()" in query
             and len(params) == 3 and str(params[-1]) == children[2]]
    assert quote[-1][0] == ("failed" if failure == "member_and_quote" else "success")
    if failure == "member_and_quote":
        assert "sw_daily" in updates[-1]["last_error"]


@pytest.mark.parametrize(
    ("inserted_rows", "coverage", "expected_reason"),
    [
        (0, {"status": "ok", "levels": {}}, "sw_daily_zero_rows_provider_not_ready"),
        (155, {"status": "unavailable"}, "sw_daily_l1_coverage_unavailable"),
        (
            155,
            {
                "status": "ok",
                "trade_date": dt.date(2026, 9, 4),
                "levels": {"L1": {"expected": 31, "present": 31}},
            },
            None,
        ),
    ],
)
def test_sw_daily_retry_reason(inserted_rows, coverage, expected_reason):
    assert TDXScheduler._sw_daily_retry_reason(inserted_rows, coverage) == expected_reason


def test_due_target_without_schedule_owner_records_retry_state(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    class _Repo:
        def list_fillable_targets(self, **_kwargs):
            return [
                {
                    "target_id": "target-orphan",
                    "dataset": "orphan_dataset",
                    "target_date": dt.date(2026, 7, 14),
                }
            ]

        def mark_retry(self, target_id, **kwargs):
            calls.append(("retry", target_id, kwargs))

        def record_attempt(self, record):
            calls.append(("attempt", record.status, record.error_message))

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 8, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._check_dataset_recovered = lambda *_args, **_kwargs: SimpleNamespace(status="stale")
    scheduler._enqueue_target_retry = lambda **_kwargs: (_ for _ in ()).throw(
        AssertionError("a target without an owner must not submit")
    )

    assert scheduler._reconcile_due_data_sync_targets({}) == []
    assert calls[0][0:2] == ("retry", "target-orphan")
    assert calls[0][2]["context"]["schedule_dataset"] == "orphan_dataset"
    assert calls[1] == ("attempt", "retry", "schedule_owner_missing")


def test_index_daily_target_retry_waits_until_post_close(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 8, 59, tzinfo=dt.timezone.utc),
    )

    assert scheduler._target_retry_window_open("index_daily") is False

    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 9, 0, tzinfo=dt.timezone.utc),
    )
    assert scheduler._target_retry_window_open("index_daily") is True


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "kline_minute_raw"])
@pytest.mark.parametrize("target,expected", [(29, True), (30, False), (31, False)])
def test_raw_retry_uses_completed_day_not_just_calendar_date(dataset, target, expected):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    now = dt.datetime(2026, 10, 30, 13, 57, tzinfo=scheduler_module._CN_TZ)
    scheduler._latest_completed_trading_day = lambda now=None: dt.date(2026, 10, 29)
    assert scheduler._target_retry_window_open(dataset, target_date=dt.date(2026, 10, target), now=now) is expected


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "kline_minute_raw"])
def test_raw_retry_reuses_existing_china_complete_day_clock(dataset):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._latest_trading_day = lambda as_of_date=None: as_of_date
    day = dt.date(2026, 10, 30)
    before = dt.datetime(2026, 10, 30, 7, 59, tzinfo=dt.timezone.utc)
    after = dt.datetime(2026, 10, 30, 8, 0, tzinfo=dt.timezone.utc)
    assert scheduler._target_retry_window_open(dataset, target_date=day, now=before) is False
    assert scheduler._target_retry_window_open(dataset, target_date=day, now=after) is True
    scheduler._latest_completed_trading_day = lambda now=None: None
    assert scheduler._target_retry_window_open(dataset, target_date=day, now=after) is False


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "kline_minute_raw"])
@pytest.mark.parametrize("source", ["normal_sync", "integrity_repair"])
def test_unpublished_raw_target_does_not_create_failed_collector_job(monkeypatch, dataset, source):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    target = {"target_id": "unpublished", "dataset": dataset, "data_source": source,
              "target_date": dt.date(2026, 10, 30), "attempt_count": 3}
    dispatched = []
    repo = SimpleNamespace(list_fillable_targets=lambda **_kw: [target],
                           claim_fillable_target=lambda *_a, **_kw: True)
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 10, 30, 5, 57, tzinfo=dt.timezone.utc))
    scheduler._latest_completed_trading_day = lambda now=None: dt.date(2026, 10, 29)
    scheduler._defer_obsolete_integrity_fetch = lambda _: False
    scheduler._check_dataset_recovered = lambda *_a, **_kw: SimpleNamespace(status="stale")
    scheduler._final_deadline_for_target = lambda *_a: dt.datetime(2026, 10, 31, tzinfo=dt.timezone.utc)
    scheduler._recent_dataset_submission_exists = lambda *_a, **_kw: False
    scheduler._enqueue_target_retry = lambda **kw: dispatched.append(kw) or uuid.uuid4()
    scheduler._reconcile_due_data_sync_targets({dataset: {"mode": "incremental"}})
    assert dispatched == []


@pytest.mark.parametrize("ownership", ["available", "changed", "leased", "active"])
def test_expired_due_target_only_blocks_when_it_owns_terminal_state(monkeypatch, ownership):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    target_date = dt.date(2026, 7, 13)
    deadline = dt.datetime(2026, 7, 13, 15, 30, tzinfo=dt.timezone.utc)

    snapshot = {
        "target_id": "target-1", "target_key_sha256": "key", "dataset": "index_daily",
        "target_date": target_date, "required_before": deadline, "attempt_count": 9,
        "updated_at": deadline, "next_retry_at": None, "metadata": {},
    }
    conn = object()

    class _Repo:
        def list_fillable_targets(self, **_kwargs):
            return [snapshot]

        def lock_retry_target(self, transaction, target_id):
            assert transaction is conn and target_id == snapshot["target_id"]
            current = dict(snapshot)
            if ownership == "changed":
                current["updated_at"] += dt.timedelta(seconds=1)
            if ownership == "leased":
                current["next_retry_at"] = deadline + dt.timedelta(days=1)
            return current

        def has_active_retry_job(self, transaction, **_kwargs):
            assert transaction is conn
            return ownership == "active"

        def mark_final_blocked(self, target_id, **kwargs):
            assert kwargs["conn"] is conn
            calls.append(("final", target_id, kwargs))

        def record_attempt(self, record, *, conn):
            calls.append(("attempt", record.status, record.target_id, record.trigger_source))
            return {"attempt_id": "attempt-1"}

        def claim_fillable_target(self, *_args, **_kwargs):
            raise AssertionError("expired target must not be leased")

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_kw: nullcontext(conn))
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 7, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._schedule_map_for_enabled_datasets = lambda: {
        "index_daily": {"schedule_id": "schedule-1", "mode": "incremental"}
    }
    scheduler._check_dataset_recovered = lambda _dataset, _expected=None: SimpleNamespace(
        status="stale", failure_category="audit_stale"
    )
    scheduler._flush_final_data_sync_alerts = lambda targets: calls.append(("alert", targets))
    scheduler._enqueue_target_retry = lambda **_kwargs: (_ for _ in ()).throw(
        AssertionError("expired target must not submit a job")
    )

    submitted = scheduler._reconcile_due_data_sync_targets()

    assert submitted == []
    if ownership != "available":
        assert calls == []
        return
    assert calls[0][0:2] == ("final", "target-1")
    assert calls[1] == ("attempt", "final_blocked", "target-1", "data_sync_target_precheck")
    assert calls[2][0] == "alert"


@pytest.mark.parametrize("source", ["tushare", "integrity_repair"])
def test_historical_event_target_gets_real_retry_not_expired_fact_deadline(monkeypatch, source):
    from unittest.mock import Mock
    scheduler = TDXScheduler.__new__(TDXScheduler)
    target = {"target_id": "event-history", "dataset": "stk_alert", "data_source": source,
        "target_date": dt.date(2024, 4, 1), "created_at": dt.datetime(2026, 11, 7, tzinfo=dt.timezone.utc)}
    repo = Mock()
    repo.list_fillable_targets.return_value = [target]
    repo.claim_fillable_target.return_value = True
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 11, 8, tzinfo=dt.timezone.utc))
    scheduler._defer_obsolete_integrity_fetch = lambda _: False
    scheduler._defer_completed_event_fetch = lambda *_a: False
    scheduler._check_dataset_recovered = lambda *_a: SimpleNamespace(status="stale", failure_category="canonical_partition_not_validated")
    scheduler._recent_dataset_submission_exists = lambda *_a: False
    scheduler._enqueue_target_retry = Mock(return_value=uuid.uuid4())
    assert scheduler._reconcile_due_data_sync_targets({"stk_alert": {"mode": "incremental"}}) == ["stk_alert"]
    repo.mark_final_blocked.assert_not_called()


@pytest.mark.parametrize("source,status,revision,scan_revision,expected", [
    ("tushare", "success", 0, 0, True), ("tushare", "failed", 0, 0, False),
    ("tushare", "success", 1, 0, False), ("tushare", "success", 1, 1, True),
    ("canonical_db", "success", 0, 0, False)])
def test_event_source_success_waits_for_physical_validation_without_false_alarm(
        monkeypatch, source, status, revision, scan_revision, expected):
    from contextlib import nullcontext
    from unittest.mock import Mock
    from backend.services.data_integrity import repository
    scheduler = TDXScheduler.__new__(TDXScheduler)
    row = {"data_revision": revision, "validation_status": "UNVERIFIED", "status": status,
        "metadata": {"event_scan": {"complete": True, "schema_version": "tushare_event_scan_v1"},
                     "integrity_observed_revision": scan_revision}}
    cursor = Mock()
    cursor.fetchone.return_value = row
    conn = Mock()
    conn.cursor.return_value = nullcontext(cursor)
    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_: nullcontext(conn))
    queued = Mock()
    monkeypatch.setattr(repository, "enqueue_validation", queued)
    repo = Mock()
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    result = scheduler._defer_completed_event_fetch({"target_id": "event", "dataset": "stk_alert",
        "data_source": source, "target_date": dt.date(2024, 4, 1)})
    assert result is expected and queued.called is expected
    repo.mark_reconciled.assert_not_called()  # source success is not a physical VALID verdict
    assert repo.mark_retry.called is expected


@pytest.mark.parametrize("source_failed", [False, True])
def test_event_retry_finalizer_separates_source_failure_from_pending_validation(monkeypatch, source_failed):
    from concurrent.futures import Future
    from unittest.mock import Mock
    scheduler = TDXScheduler.__new__(TDXScheduler)
    repo = Mock()
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    scheduler._check_dataset_recovered = lambda *_a: SimpleNamespace(status="stale",
        failure_category="canonical_partition_not_validated")
    scheduler._fetchall = Mock(return_value=[{"status": "failed", "error_message": "HTTP 502"}]
        if source_failed else [{"status": "success", "error_message": None}])
    scheduler._defer_completed_event_fetch = Mock(return_value=not source_failed)
    scheduler._flush_final_data_sync_alerts = Mock()
    future = Future()
    future.set_result(None)  # native engine failure can be persisted, not raised
    scheduler._finalize_data_sync_target_retry(future, target_id="history", dataset="stk_alert",
        mode="incremental", options={"target_date": "2024-04-01", "historical_event_retry": True,
                                     "data_sync_target_source": "tushare"})
    repo.mark_final_blocked.assert_not_called()
    scheduler._flush_final_data_sync_alerts.assert_not_called()
    if source_failed:
        assert repo.mark_retry.call_args.kwargs["reason"] == "HTTP 502"
        assert repo.mark_retry.call_args.kwargs["context"]["failure_category"] == "event_query_incomplete"
    else:
        repo.mark_retry.assert_not_called()  # helper owns the validation-only wait


def test_historical_event_retry_does_not_erase_explicit_request_deadline():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    assert not scheduler._historical_event_retry({"dataset": "stk_alert", "target_date": dt.date(2024, 4, 1),
        "required_before": "2026-11-07T12:00:00Z", "metadata": {"retry_intent": "historical_event_backfill"}})


def test_enqueue_target_retry_anchors_original_date_and_isolates_schedule(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    target_date = dt.date(2026, 7, 13)
    deadline = dt.datetime(2026, 7, 13, 15, 30, tzinfo=dt.timezone.utc)

    scheduler._lock = scheduler_module.threading.RLock()
    scheduler._tracker = SimpleNamespace(is_running=lambda _key: False)
    scheduler._recent_dataset_submission_exists = lambda *_args, **_kwargs: False
    scheduler._execute = lambda sql, params=(): calls.append(("execute", sql, params))
    scheduler._submit_ingestion = lambda *args, **kwargs: calls.append(("submit", args, kwargs)) or uuid.uuid4()

    class _Repo:
        def record_attempt(self, record):
            calls.append(("attempt", record))
            return {"attempt_id": "attempt-1"}

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())

    job_id = scheduler._enqueue_target_retry(
        target={
            "target_id": "target-1",
            "dataset": "index_daily",
            "target_date": target_date,
            "required_before": deadline,
        },
        schedule={"schedule_id": "schedule-1", "mode": "incremental"},
        retry_mode="incremental",
        triggered_by="data_sync_target_due",
        attempt=10,
    )

    assert job_id is not None
    submit_args = next(call[1] for call in calls if call[0] == "submit")
    assert submit_args[0] is None
    assert submit_args[1:4] == ("index_daily", "incremental", "data_sync_target_due")
    options = submit_args[4]
    assert options["target_date"] == "2026-07-13"
    assert options["start_date"] == "2026-07-13"
    assert options["end_date"] == "2026-07-13"
    assert options["target_required_before"] == deadline.isoformat()


def test_audit_checker_uses_physical_fallback_for_stale_explicit_target_date():
    from backend.services.audit_backed_data_health import AuditBackedDataHealthChecker

    checker = AuditBackedDataHealthChecker.__new__(AuditBackedDataHealthChecker)
    checker._latest_trading_day = lambda: dt.date(2026, 7, 14)
    checker._fetch_audit_rows = lambda _dataset, _expected: (
        {
            "trade_date": dt.date(2026, 7, 10),
            "row_count": 871,
            "quality_status": "ok",
            "failure_category": "audit_stale",
        },
        None,
    )
    checker._status_from_audit = lambda **_kwargs: AuditDatasetCheckResult(
        dataset="index_daily",
        table_name="market.index_daily",
        date_column="trade_date",
        tier="light",
        max_date=dt.date(2026, 7, 10),
        expected_date=dt.date(2026, 7, 13),
        status="stale",
        failure_category="audit_stale",
    )
    checker._from_physical_fallback = lambda _dataset, expected, _elapsed: AuditDatasetCheckResult(
        dataset="index_daily",
        table_name="market.index_daily",
        date_column="trade_date",
        tier="light",
        max_date=dt.date(2026, 7, 13),
        expected_date=expected,
        status="ok",
        source="physical_fallback",
    )

    result = checker.check_dataset("index_daily", expected_date=dt.date(2026, 7, 13))

    assert result.status == "ok"
    assert result.max_date == dt.date(2026, 7, 13)
    assert result.source == "physical_fallback"


def test_daily_basic_audit_without_required_field_receipt_is_not_ready():
    from backend.services.audit_backed_data_health import AuditBackedDataHealthChecker

    checker = AuditBackedDataHealthChecker({})
    result = checker._status_from_audit(
        dataset="daily_basic",
        expected_date=dt.date(2026, 9, 4),
        latest_success={
            "trade_date": dt.date(2026, 9, 4),
            "row_count": 5548,
            "quality_status": "ok",
            "metadata": {"audit_from_target_table": True},
        },
        latest_expected=None,
    )

    assert result.status == "low_coverage"
    assert result.is_fresh is False
    assert result.failure_category == "required_field_coverage_unproven"
    assert result.summary()["error_message"] == "daily_basic required-field coverage receipt is missing or invalid"


def test_daily_basic_audit_without_receipt_uses_physical_table_fallback():
    """BUG-1425: historical audit rows without the receipt must not hard-fail
    closed when the physical table proves full coverage."""
    from backend.services.audit_backed_data_health import AuditBackedDataHealthChecker

    checker = AuditBackedDataHealthChecker({})
    checker._verify_daily_basic_coverage_from_table = lambda **kwargs: {
        "schema_version": "daily_basic_required_field_coverage_v1",
        "field": "turnover_rate_f",
        "finite_count": 5549,
        "row_count": 5549,
        "ratio": 1.0,
        "required_ratio": 0.95,
    }

    result = checker._status_from_audit(
        dataset="daily_basic",
        expected_date=dt.date(2026, 9, 8),
        latest_success={
            "trade_date": dt.date(2026, 9, 8),
            "row_count": 5549,
            "quality_status": "ok",
            "metadata": {"tushare_api": "daily_basic", "mode": "by_date"},
        },
        latest_expected=None,
    )

    assert result.status == "ok"
    assert result.is_fresh is True
    assert result.failure_category is None


def test_daily_basic_audit_without_receipt_fails_closed_when_table_mismatch():
    """BUG-1425: fallback must not fabricate evidence when physical rows
    disagree with the audit row count."""
    from backend.services.audit_backed_data_health import AuditBackedDataHealthChecker

    checker = AuditBackedDataHealthChecker({})
    checker._verify_daily_basic_coverage_from_table = lambda **kwargs: None

    result = checker._status_from_audit(
        dataset="daily_basic",
        expected_date=dt.date(2026, 9, 8),
        latest_success={
            "trade_date": dt.date(2026, 9, 8),
            "row_count": 5549,
            "quality_status": "ok",
            "metadata": {"tushare_api": "daily_basic", "mode": "by_date"},
        },
        latest_expected=None,
    )

    assert result.status == "low_coverage"
    assert result.failure_category == "required_field_coverage_unproven"


def test_daily_basic_fetch_declares_full_provider_field_contract() -> None:
    calls: list[dict[str, object]] = []

    class _Provider:
        def daily_basic(self, **kwargs: object) -> pd.DataFrame:
            calls.append(dict(kwargs))
            return pd.DataFrame()

    daily_basic_ingestion._fetch_daily_basic_for_date(_Provider(), dt.date(2026, 9, 4))

    assert calls[0]["fields"] == ",".join(daily_basic_ingestion.DAILY_BASIC_PROVIDER_FIELDS)


def test_daily_basic_required_turnover_coverage_fails_closed_before_upsert(monkeypatch: Any) -> None:
    trade_date = dt.date(2026, 9, 4)
    rows = [
        _complete_daily_basic_row(trade_date, f"{index:06d}.SZ", turnover_rate_f=None)
        for index in range(100)
    ]
    upserts: list[object] = []
    monkeypatch.setattr(daily_basic_ingestion, "_date_range", lambda *_args: [trade_date])
    monkeypatch.setattr(daily_basic_ingestion, "_fetch_daily_basic_for_date", lambda *_args: rows)
    monkeypatch.setattr(
        daily_basic_ingestion,
        "_upsert_daily_basic",
        lambda *_args: upserts.append(object()) or len(rows),
    )
    monkeypatch.setattr(daily_basic_ingestion, "_update_job_progress", lambda *_args: None)
    monkeypatch.setattr(daily_basic_ingestion, "_log", lambda *_args: None)

    stats = daily_basic_ingestion.run_ingestion(
        _DailyBasicConnection(),
        object(),
        "incremental",
        trade_date,
        trade_date,
        uuid.UUID("00000000-0000-0000-0000-000000000002"),
        0,
    )

    assert stats["failed_days"] == 1
    assert stats["success_days"] == 0
    assert upserts == []


def test_daily_basic_required_volume_ratio_coverage_fails_closed_before_upsert(monkeypatch: Any) -> None:
    trade_date = dt.date(2026, 9, 4)
    rows = [
        _complete_daily_basic_row(trade_date, f"{index:06d}.SZ", volume_ratio=None)
        for index in range(100)
    ]
    upserts: list[object] = []
    monkeypatch.setattr(daily_basic_ingestion, "_date_range", lambda *_args: [trade_date])
    monkeypatch.setattr(daily_basic_ingestion, "_fetch_daily_basic_for_date", lambda *_args: rows)
    monkeypatch.setattr(
        daily_basic_ingestion,
        "_upsert_daily_basic",
        lambda *_args: upserts.append(object()) or len(rows),
    )
    monkeypatch.setattr(daily_basic_ingestion, "_update_job_progress", lambda *_args: None)
    monkeypatch.setattr(daily_basic_ingestion, "_log", lambda *_args: None)

    stats = daily_basic_ingestion.run_ingestion(
        _DailyBasicConnection(),
        object(),
        "incremental",
        trade_date,
        trade_date,
        uuid.UUID("00000000-0000-0000-0000-000000000003"),
        0,
    )

    assert stats["failed_days"] == 1
    assert stats["success_days"] == 0
    assert upserts == []


def test_daily_basic_required_turnover_coverage_allows_bounded_symbol_gaps() -> None:
    trade_date = dt.date(2026, 9, 4)
    rows = [
        _complete_daily_basic_row(
            trade_date,
            f"{index:06d}.SZ",
            turnover_rate_f=None if index < 5 else 1.0,
            volume_ratio=None if index < 5 else 1.0,
        )
        for index in range(100)
    ]

    receipt = daily_basic_ingestion._validate_required_field_coverage(rows, trade_date)

    assert receipt["required_field_coverage"]["turnover_rate_f"]["finite_count"] == 95
    assert receipt["required_field_coverage"]["volume_ratio"]["finite_count"] == 95


def test_daily_basic_audit_with_required_field_receipt_is_ready():
    from backend.services.audit_backed_data_health import AuditBackedDataHealthChecker

    checker = AuditBackedDataHealthChecker({})
    result = checker._status_from_audit(
        dataset="daily_basic",
        expected_date=dt.date(2026, 9, 4),
        latest_success={
            "trade_date": dt.date(2026, 9, 4),
            "row_count": 5548,
            "quality_status": "ok",
            "metadata": {
                "required_field_coverage": {
                    "schema_version": "daily_basic_required_field_coverage_v1",
                    "field": "turnover_rate_f",
                    "finite_count": 5540,
                    "row_count": 5548,
                    "ratio": 5540 / 5548,
                    "required_ratio": 0.95,
                }
            },
        },
        latest_expected=None,
    )

    assert result.status == "ok"


@pytest.mark.parametrize("failure_category", ["required_field_low_coverage", "raw_traded_date_incomplete",
    "independent_dated_stock_panel_incomplete", "complete_source_scan_not_bound_to_revision", None])
def test_quality_retry_replays_exact_partition_instead_of_advancing_cursor(failure_category):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    target = dt.date(2026, 9, 4)
    scheduler._compute_auto_range = lambda _dataset: (
        dt.date(2026, 9, 5),
        dt.date(2026, 9, 7),
    )

    assert scheduler._retry_range_for_health_failure(
        "daily_basic",
        target_date=target,
        failure_category=failure_category,
    ) == (target, target)


def test_daily_basic_refresh_audit_records_required_field_low_coverage(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    trade_date = dt.date(2026, 9, 4)
    captured = []

    def fake_fetchall(sql, _params=()):
        if "FROM market.daily_basic" in sql:
            assert "required_turnover_rate_f_count" in sql
            assert "required_volume_ratio_count" in sql
            return [
                {
                    "trade_date": trade_date,
                    "row_count": 5548,
                    "data_max_at": trade_date,
                    "required_turnover_rate_f_count": 5548,
                    "required_volume_ratio_count": 0,
                }
            ]
        if "FROM market.trading_calendar" in sql:
            return [{"cal_date": trade_date}]
        raise AssertionError(sql)

    class _Repo:
        def record_success(self, **kwargs):
            captured.append(("success", kwargs))

        def record_failure(self, **kwargs):
            captured.append(("failure", kwargs))

    class _Conn:
        def __enter__(self):
            return object()

        def __exit__(self, *_args):
            return None

    scheduler._fetchall = fake_fetchall
    monkeypatch.setattr(scheduler_module, "DataRefreshAuditRepository", _Repo)
    monkeypatch.setattr(scheduler_module, "_get_conn", lambda _cfg: _Conn())

    scheduler._record_refresh_audit_from_table_range(
        dataset="daily_basic",
        job_id=None,
        start_date=trade_date,
        end_date=trade_date,
        data_source="script",
    )

    assert captured[0][0] == "failure"
    assert captured[0][1]["quality_status"] == "low_coverage"
    assert captured[0][1]["failure_category"] == "required_field_low_coverage"
    assert "field=volume_ratio" in captured[0][1]["error_message"]
    coverage = captured[0][1]["metadata"]["required_field_coverage"]
    assert coverage["finite_count"] == 5548
    assert coverage["row_count"] == 5548
    coverages = captured[0][1]["metadata"]["required_field_coverages"]
    assert coverages["schema_version"] == "daily_basic_required_field_coverages_v2"
    assert coverages["fields"]["volume_ratio"]["finite_count"] == 0


def test_finalize_data_sync_target_retry_closes_recovered_target(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    fixed_now = dt.datetime(2026, 5, 18, 12, 0, tzinfo=dt.timezone.utc)

    class _Future:
        def exception(self):
            return None

    class _TargetRepo:
        pass

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _TargetRepo())
    monkeypatch.setattr(scheduler_module, "_now", lambda: fixed_now)
    scheduler._target_date_for_retry = lambda _dataset, _options=None: dt.date(2026, 5, 18)
    scheduler._final_deadline_for_target = lambda _dataset, _target_date: dt.datetime(
        2026, 5, 18, 23, 30, tzinfo=dt.timezone.utc
    )
    scheduler._check_dataset_recovered = lambda _dataset, expected_date=None: SimpleNamespace(
        status="ok", expected_date=expected_date
    )
    scheduler._reconcile_recovered_target_state = lambda **kwargs: calls.append(("reconcile_state", kwargs))

    job_id = str(uuid.uuid4())
    scheduler._finalize_data_sync_target_retry(
        _Future(),
        target_id="target-1",
        dataset="cyq_perf",
        mode="incremental",
        options={"job_id": job_id, "triggered_by": "unit"},
    )

    assert calls[0] == (
        "reconcile_state",
        {
            "dataset": "cyq_perf",
            "target_id": "target-1",
            "target_date": dt.date(2026, 5, 18),
            "trigger_source": "data_sync_target_retry",
            "job_id": job_id,
            "finished_at": fixed_now,
            "context": {
                "mode": "incremental",
                "job_id": job_id,
                "triggered_by": "unit",
                "finalizer": "data_sync_target_retry",
                "health_dataset": "cyq_perf",
                "schedule_dataset": "cyq_perf",
            },
        },
    )


def test_recovered_target_reconciles_readiness_family_and_matching_retry_alerts(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    executions = []
    transaction_args = []

    class _Cursor:
        rowcount = 0

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, sql, params=()):
            executions.append((sql, params))
            if "UPDATE market.data_sync_targets" in sql:
                self.rowcount = 1
            elif "UPDATE market.data_alerts" in sql:
                self.rowcount = 2
            else:
                self.rowcount = 0

        def fetchall(self):
            return [
                {"target_id": "target-original", "target_status": "reconciled"},
                {"target_id": "target-delayed", "target_status": "final_blocked"},
                {"target_id": "target-auto", "target_status": "final_blocked"},
            ]

        def fetchone(self):
            return {"next_attempt_no": 2}

    class _Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self, **_kwargs):
            return _Cursor()

    def _get_conn(**kwargs):
        transaction_args.append(kwargs)
        return _Connection()

    monkeypatch.setattr(scheduler_module, "get_conn", _get_conn)

    result = scheduler._reconcile_recovered_target_state(
        dataset="sector_data",
        target_id="target-original",
        target_date=dt.date(2026, 7, 15),
        trigger_source="unit_recovery",
        finished_at=dt.datetime(2026, 7, 16, 22, 23, tzinfo=dt.timezone.utc),
        context={"precheck": "already_recovered"},
    )

    assert transaction_args == [{"autocommit": False, "manage_transaction": True}]
    assert result == {"targets_reconciled": 2, "alerts_acknowledged": 2}
    select_sql, select_params = executions[0]
    assert "data_source = 'readiness_gate'" in select_sql
    assert select_params == (
        "target-original",
        dt.date(2026, 7, 15),
        "sector_data",
        dt.date(2026, 7, 15),
    )
    target_sql, target_params = next(
        (sql, params) for sql, params in executions if "UPDATE market.data_sync_targets" in sql
    )
    assert "blocked_at = NULL" in target_sql
    assert "last_attempt_status = 'reconciled'" in target_sql
    assert target_params[2] in {"target-delayed", "target-auto"}
    insert_attempts = [sql for sql, _params in executions if "INSERT INTO market.data_sync_attempts" in sql]
    assert len(insert_attempts) == 2
    attempt_number_queries = [sql for sql, _params in executions if "MAX(attempt_no)" in sql]
    assert len(attempt_number_queries) == 2
    assert all("AS next_attempt_no" in sql for sql in attempt_number_queries)
    alert_sql, alert_params = next(
        (sql, params) for sql, params in executions if "UPDATE market.data_alerts" in sql
    )
    assert "alert_type = 'retry_exhausted'" in alert_sql
    assert "details->>'target_id' = ANY(%s)" in alert_sql
    assert alert_params == (
        "sector_data",
        ["target-original", "target-delayed", "target-auto"],
    )


def test_recovered_target_state_failure_is_not_silently_ignored(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)

    class _BrokenConnection:
        def __enter__(self):
            raise RuntimeError("db unavailable")

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_kwargs: _BrokenConnection())

    with pytest.raises(RuntimeError, match="db unavailable"):
        scheduler._reconcile_recovered_target_state(
            dataset="sector_data",
            target_id="target-original",
            target_date=dt.date(2026, 7, 15),
            trigger_source="unit_recovery",
        )


def test_delayed_retry_persists_target_before_timer(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._delayed_retry_keys = set()
    calls = []

    class _Timer:
        def __init__(self, delay_seconds, fn):
            calls.append(("timer", delay_seconds))
            self.daemon = False

        def start(self):
            calls.append(("timer_start",))

    monkeypatch.setattr(scheduler_module.threading, "Timer", _Timer)
    scheduler._target_date_for_retry = lambda _dataset, _opts=None: dt.date(2026, 5, 18)
    scheduler._final_deadline_for_target = lambda _dataset, _target_date: dt.datetime(
        2026, 5, 18, 23, 30, tzinfo=dt.timezone.utc
    )
    scheduler._record_retry_target = lambda dataset, target_date, **kwargs: calls.append(
        ("target", dataset, target_date, kwargs["target_status"], kwargs["next_retry_at"], kwargs["required_before"])
    ) or "target-1"

    scheduler._schedule_delayed_retry(
        "cyq_perf",
        "incremental",
        delay_minutes=60,
        reason="success_without_data_update",
        options={"triggered_by": "unit"},
    )

    target_call = calls[0]
    assert target_call[0] == "target"
    assert target_call[1] == "cyq_perf"
    assert target_call[3] == "retry"
    assert target_call[4] is not None
    assert target_call[5] is not None
    assert ("timer", 3600) in calls


def test_delayed_retry_excludes_its_own_job_from_recent_dedupe(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._delayed_retry_keys = set()
    calls = []
    job_id = uuid.uuid4()

    class _Timer:
        def __init__(self, _delay_seconds, fn):
            self._fn = fn
            self.daemon = False

        def start(self):
            self._fn()

    monkeypatch.setattr(scheduler_module.threading, "Timer", _Timer)
    scheduler._target_date_for_retry = lambda _dataset, _opts=None: dt.date(2026, 7, 15)
    scheduler._final_deadline_for_target = lambda _dataset, _target_date: dt.datetime(
        2026, 7, 15, 18, 0, tzinfo=dt.timezone.utc
    )
    scheduler._record_retry_target = lambda *_args, **_kwargs: "target-1"

    def _recent(dataset, mode, window_seconds=60, exclude_job_id=None):
        calls.append(("recent", dataset, mode, window_seconds, exclude_job_id))
        return False

    scheduler._recent_dataset_submission_exists = _recent
    scheduler.run_ingestion_now = lambda dataset, mode, **kwargs: calls.append(
        ("run", dataset, mode, kwargs)
    ) or uuid.uuid4()

    scheduler._schedule_delayed_retry(
        "sector_data",
        "incremental",
        delay_minutes=0,
        reason="upstream not ready",
        options={"job_id": str(job_id), "delayed_attempt": 1},
    )

    assert calls[0] == ("recent", "sector_data", "incremental", 60, str(job_id))
    assert calls[1][0:3] == ("run", "sector_data", "incremental")
    assert calls[1][3]["options"]["job_id"] == str(job_id)


def test_latest_completed_trading_day_stays_on_previous_day_before_close():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    seen = []
    scheduler._latest_trading_day = lambda as_of_date=None: seen.append(as_of_date) or as_of_date

    before_close = scheduler._latest_completed_trading_day(
        dt.datetime(2026, 7, 16, 0, 2, tzinfo=scheduler_module._CN_TZ)
    )
    after_close = scheduler._latest_completed_trading_day(
        dt.datetime(2026, 7, 16, 16, 1, tzinfo=scheduler_module._CN_TZ)
    )

    assert before_close == dt.date(2026, 7, 15)
    assert after_close == dt.date(2026, 7, 16)
    assert seen == [dt.date(2026, 7, 15), dt.date(2026, 7, 16)]


def test_final_deadline_uses_china_local_time():
    scheduler = TDXScheduler.__new__(TDXScheduler)

    deadline = scheduler._final_deadline_for_target("cyq_perf", dt.date(2026, 5, 18))

    assert deadline == dt.datetime(2026, 5, 18, 15, 30, tzinfo=dt.timezone.utc)


def test_sector_data_recovery_deadline_extends_to_next_day_0200_china_time():
    scheduler = TDXScheduler.__new__(TDXScheduler)

    deadline = scheduler._final_deadline_for_target("sector_data", dt.date(2026, 7, 15))

    assert deadline == dt.datetime(2026, 7, 15, 18, 0, tzinfo=dt.timezone.utc)


@pytest.mark.parametrize("start,end,expected", [
    ("2026-10-29", "2026-10-29", "success"),
    ("2026-10-29", None, "failed"),
    (None, "2026-10-29", "failed"),
    ("2026-10-29", "2026-10-28", "failed"),
    ("invalid", "2026-10-29", "failed"),
])
def test_sector_exact_repair_never_drains_unrelated_history(monkeypatch, start, end, expected):
    import backend.services.sector_data_builder as sector_builder_module

    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls, logs = [], []
    builder = SimpleNamespace(build_range=lambda a, b: calls.append((a, b)) or 4902,
        pending_dates=lambda *_: pytest.fail("exact repair must not drain historical revisions"))
    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: builder)
    scheduler._query_max_date = lambda *_: pytest.fail("exact repair must not use the global maximum")
    scheduler._execute = lambda *_: None
    scheduler._record_refresh_audit_from_table_range = lambda **kw: calls.append(kw) or True
    scheduler._log_ingestion_run = lambda *args, **kw: logs.append((args, kw))
    options = {key: value for key, value in {"start_date": start, "end_date": end}.items() if value is not None}
    scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "unit", options)
    assert logs[0][0][4] == expected
    if expected == "success":
        day = dt.date(2026, 10, 29)
        assert calls[0] == (day, day)
        assert calls[1]["start_date"] == calls[1]["end_date"] == day
    else:
        assert calls == []


def test_sector_data_upstream_delay_finalizes_job_as_delayed(monkeypatch):
    import backend.services.sector_data_builder as sector_builder_module

    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    job_id = uuid.uuid4()
    max_dates = {
        "market.sector_data": dt.date(2026, 7, 14),
        "market.sw_daily": dt.date(2026, 7, 14),
        "market.moneyflow_ts": dt.date(2026, 7, 15),
    }

    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: SimpleNamespace(pending_dates=lambda through: []))
    scheduler._query_max_date = lambda table, _date_col: max_dates[table]
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 15)
    scheduler._execute = lambda sql, params=(): calls.append(("execute", sql, params))
    scheduler._schedule_delayed_retry = lambda *args, **kwargs: calls.append(
        ("retry", args, kwargs)
    )
    scheduler._log_ingestion_run = lambda *args, **kwargs: calls.append(
        ("log", args, kwargs)
    )

    scheduler._run_sector_data_build(
        uuid.uuid4(),
        None,
        "incremental",
        "auto_retry",
        {"job_id": str(job_id), "delayed_attempt": 0},
    )

    sql_text = "\n".join(call[1] for call in calls if call[0] == "execute")
    assert "status='running', started_at=NOW(), finished_at=NULL" in sql_text
    assert "status='delayed', finished_at=NOW()" in sql_text
    assert "status='success'" not in sql_text
    retry = next(call for call in calls if call[0] == "retry")
    assert retry[1][0:2] == ("sector_data", "incremental")
    assert retry[2]["options"]["job_id"] == str(job_id)
    assert retry[2]["options"]["delayed_attempt"] == 1


@pytest.mark.parametrize("upstream_delayed,build_failure", [(False, False), (True, False), (False, True)])
def test_sector_incremental_replays_only_dirty_dates_even_if_max_is_current(monkeypatch, upstream_delayed, build_failure):
    import backend.services.sector_data_builder as sector_builder_module

    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []
    ready = dt.date(2026, 7, 14)
    dirty = dt.date(2026, 7, 1)

    def build(day):
        calls.append(("build", day))
        if build_failure:
            raise RuntimeError("source preflight failed")
        return 3

    builder = SimpleNamespace(pending_dates=lambda through: [dirty], build_date=build,
                              build_range=lambda *args: pytest.fail("no full-history rebuild"))
    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: builder)
    scheduler._query_max_date = lambda *args: ready
    scheduler._latest_completed_trading_day = lambda: ready + dt.timedelta(days=int(upstream_delayed))
    scheduler._execute = lambda sql, params=(): calls.append(("execute", sql, params))
    scheduler._record_refresh_audit_from_table_range = lambda **kwargs: calls.append(("audit", kwargs))
    scheduler._schedule_delayed_retry = lambda *args, **kwargs: calls.append(("retry", args, kwargs))
    scheduler._log_ingestion_run = lambda *args, **kwargs: calls.append(("log", args, kwargs))
    scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "unit", {"job_id": str(uuid.uuid4())})
    assert ("build", dirty) in calls
    if build_failure:
        final = next(call for call in calls if call[0] == "execute" and "SET status=%s" in call[1])
        assert final[2][0] == "partial"
        assert "source preflight failed" in final[2][1]
        assert not any("status='success'" in call[1] for call in calls if call[0] == "execute")
    else:
        audit = next(call[1] for call in calls if call[0] == "audit")
        assert audit["start_date"] == audit["end_date"] == dirty
        assert audit["metadata"]["repair_kind"] == "source_revision"
        if upstream_delayed:
            assert any(call[0] == "retry" for call in calls)
            assert not any("status='success'" in call[1] for call in calls if call[0] == "execute")


def test_sector_incremental_does_not_build_pending_new_date_twice(monkeypatch):
    import backend.services.sector_data_builder as sector_builder_module

    scheduler = TDXScheduler.__new__(TDXScheduler)
    ready, old = dt.date(2026, 7, 15), dt.date(2026, 7, 14)
    calls = []
    builder = SimpleNamespace(pending_dates=lambda through: [ready],
        build_date=lambda day: pytest.fail("append already includes this date"),
        build_range=lambda a, b: calls.append((a, b)) or 5)
    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: builder)
    scheduler._query_max_date = lambda table, column: old if table == "market.sector_data" else ready
    scheduler._latest_completed_trading_day = lambda: ready
    scheduler._execute = lambda *args, **kwargs: None
    scheduler._record_refresh_audit_from_table_range = lambda **kwargs: None
    scheduler._log_ingestion_run = lambda *args, **kwargs: None
    scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "unit", {})
    assert calls == [(ready, ready)]


def test_sector_revision_retry_preserves_already_completed_dates(monkeypatch):
    import backend.services.sector_data_builder as sector_builder_module

    scheduler = TDXScheduler.__new__(TDXScheduler)
    first, second = dt.date(2026, 7, 1), dt.date(2026, 7, 2)
    pending, seen = [first, second], []
    def build(day):
        seen.append(day)
        if day == second and seen.count(second) == 1:
            raise RuntimeError("transient source error")
        pending.remove(day)  # Formal builder clears only its committed day.
        return 1
    monkeypatch.setattr(sector_builder_module, "SectorDataBuilder", lambda: SimpleNamespace(
        pending_dates=lambda through: list(pending), build_date=build,
        build_range=lambda *args: pytest.fail("completed history cannot be exported again")))
    scheduler._query_max_date = lambda *args: dt.date(2026, 7, 14)
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 14)
    scheduler._execute = lambda *args, **kwargs: None
    scheduler._record_refresh_audit_from_table_range = lambda **kwargs: None
    scheduler._log_ingestion_run = lambda *args, **kwargs: None
    for _ in range(2):
        scheduler._run_sector_data_build(uuid.uuid4(), None, "incremental", "unit", {})
    assert seen == [first, second, second]
    assert pending == []


def test_margin_detail_uses_previous_trading_day_and_t_plus_one_window():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._latest_trading_day = lambda as_of_date=None: (
        dt.date(2026, 7, 14) if as_of_date is None else dt.date(2026, 7, 13)
    )
    scheduler._next_trading_day = lambda anchor_date, *, inclusive=False: (
        dt.date(2026, 7, 14) if anchor_date == dt.date(2026, 7, 13) else dt.date(2026, 7, 15)
    )

    assert scheduler._target_date_for_retry("margin_detail") == dt.date(2026, 7, 13)
    assert scheduler._final_deadline_for_target("margin_detail", dt.date(2026, 7, 13)) == dt.datetime(
        2026, 7, 14, 15, 30, tzinfo=dt.timezone.utc
    )
    assert scheduler._target_retry_window_open(
        "margin_detail",
        target_date=dt.date(2026, 7, 13),
        now=dt.datetime(2026, 7, 14, 11, 9, tzinfo=dt.timezone.utc),
    ) is False
    assert scheduler._target_retry_window_open(
        "margin_detail",
        target_date=dt.date(2026, 7, 13),
        now=dt.datetime(2026, 7, 14, 11, 10, tzinfo=dt.timezone.utc),
    ) is True


def test_margin_detail_auto_range_stops_at_previous_trading_day():
    scheduler = TDXScheduler.__new__(TDXScheduler)

    def _fetchall(sql, _params=()):
        if "FROM market.data_stats_config" in sql:
            return [{"table_name": "market.margin_detail", "date_column": "trade_date", "extra_info": {}}]
        if "MAX(trade_date)" in sql:
            return [{"mx": dt.date(2026, 7, 10)}]
        return []

    scheduler._fetchall = _fetchall
    scheduler._latest_trading_day = lambda as_of_date=None: (
        dt.date(2026, 7, 14) if as_of_date is None else dt.date(2026, 7, 13)
    )
    scheduler._next_trading_day = lambda _anchor_date, *, inclusive=False: dt.date(2026, 7, 13)

    assert scheduler._compute_auto_range("margin_detail") == (
        dt.date(2026, 7, 13),
        dt.date(2026, 7, 13),
    )


def _stub_trading_calendar(scheduler):
    scheduler._latest_trading_day = lambda as_of_date=None: (
        dt.date(2026, 7, 14) if as_of_date is None else dt.date(2026, 7, 13)
    )
    scheduler._next_trading_day = lambda _anchor_date, *, inclusive=False: dt.date(2026, 7, 13)


def test_non_minute_auto_range_refresh_audit_cursor_skips_physical_max_scan():
    """Keep the existing audit opt-in for non-minute datasets unchanged."""
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []

    def _fetchall(sql, _params=()):
        queries.append(sql)
        if "FROM market.data_stats_config" in sql:
            return [{
                "table_name": "market.margin_detail",
                "date_column": "trade_date",
                "extra_info": {"cursor_source": "refresh_audit"},
            }]
        if "FROM market.dataset_date_refresh_audit" in sql:
            return [{"mx": dt.date(2026, 7, 10)}]
        raise AssertionError(f"unexpected query: {sql}")

    scheduler._fetchall = _fetchall
    _stub_trading_calendar(scheduler)

    assert scheduler._compute_auto_range("margin_detail") == (
        dt.date(2026, 7, 13),
        dt.date(2026, 7, 13),
    )
    assert not any("FROM market.margin_detail" in sql for sql in queries)


def test_non_minute_auto_range_refresh_audit_empty_falls_back_to_bounded_physical_scan():
    """BUG-957: audit cursor configured but no audit rows -> bounded physical scan."""
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []

    def _fetchall(sql, _params=()):
        queries.append(sql)
        if "FROM market.data_stats_config" in sql:
            return [{
                "table_name": "market.margin_detail",
                "date_column": "trade_date",
                "extra_info": {"cursor_source": "refresh_audit"},
            }]
        if "FROM market.dataset_date_refresh_audit" in sql:
            return []
        if "INTERVAL '45 days'" in sql:
            return [{"mx": dt.date(2026, 7, 10)}]
        raise AssertionError(f"unexpected query: {sql}")

    scheduler._fetchall = _fetchall
    _stub_trading_calendar(scheduler)

    assert scheduler._compute_auto_range("margin_detail") == (
        dt.date(2026, 7, 13),
        dt.date(2026, 7, 13),
    )
    assert any("INTERVAL '45 days'" in sql for sql in queries)
    assert not any(
        "FROM market.margin_detail" in sql and "INTERVAL" not in sql for sql in queries
    )


@pytest.mark.parametrize("audit_config", [{}, {"cursor_source": "refresh_audit"}])
def test_minute_auto_range_replays_partial_day_using_bounded_index_probe(audit_config):
    """Neither an old success audit nor a physical timestamp proves a complete day."""
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []

    def _fetchall(sql, _params=()):
        queries.append(sql)
        if "FROM market.data_stats_config" in sql:
            return [{
                "table_name": "market.kline_minute_raw",
                "date_column": "trade_time",
                "extra_info": audit_config,
            }]
        if "INTERVAL '45 days'" in sql:
            return [{"mx": dt.date(2026, 7, 10)}]
        if "dataset_date_refresh_audit" in sql:
            return []
        raise AssertionError(f"unexpected query: {sql}")

    scheduler._fetchall = _fetchall
    _stub_trading_calendar(scheduler)
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 13)

    assert scheduler._compute_auto_range("kline_minute_raw") == (
        dt.date(2026, 7, 10),
        dt.date(2026, 7, 13),
    )
    assert not any("MAX(trade_time)" in sql for sql in queries)
    probe = next(sql for sql in queries if "FROM market.kline_minute_raw" in sql)
    assert "ORDER BY trade_time DESC" in probe and "LIMIT 1" in probe
    assert "AT TIME ZONE 'Asia/Shanghai'" in probe
    assert "freq='1m'" in probe


@pytest.mark.parametrize("observed_day", [dt.date(2026, 7, 13), dt.date(2026, 7, 14)])
def test_minute_auto_range_does_not_skip_same_day_or_accept_future_facts(observed_day):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._fetchall = lambda sql, *_: (
        [{"table_name": "market.kline_minute_raw", "date_column": "trade_time", "extra_info": {}}]
        if "data_stats_config" in sql else [{"mx": observed_day}]
    )
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 13)
    if observed_day.day == 14:
        with pytest.raises(RuntimeError, match="beyond latest trading date"):
            scheduler._compute_auto_range("kline_minute_raw")
    else:
        assert scheduler._compute_auto_range("kline_minute_raw") == (observed_day, observed_day)


def test_minute_auto_range_keeps_disabled_configuration_inactive():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []
    scheduler._fetchall = lambda sql, *_: queries.append(sql) or []
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 13)
    assert scheduler._compute_auto_range("kline_minute_raw") == (None, None)
    assert len(queries) == 1 and "data_stats_config" in queries[0]


def test_minute_auto_range_never_falls_back_to_full_history():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    queries = []

    def _fetchall(sql, _params=()):
        queries.append(sql)
        if "FROM market.data_stats_config" in sql:
            return [{
                "table_name": "market.kline_minute_raw",
                "date_column": "trade_time",
                "extra_info": {},
            }]
        if "INTERVAL '45 days'" in sql:
            return [{"mx": None}]
        if "MAX(trade_time)" in sql:
            return [{"mx": dt.date(2026, 5, 20)}]
        raise AssertionError(f"unexpected query: {sql}")

    scheduler._fetchall = _fetchall
    _stub_trading_calendar(scheduler)
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 7, 13)

    with pytest.raises(RuntimeError, match="no recent cursor"):
        scheduler._compute_auto_range("kline_minute_raw")
    bounded = [sql for sql in queries if "INTERVAL '45 days'" in sql]
    unbounded = [
        sql for sql in queries
        if "FROM market.kline_minute_raw" in sql and "INTERVAL" not in sql
    ]
    assert len(bounded) == 1
    assert not unbounded


def test_freshness_target_persists_schedule_owner_retry_time_and_t_plus_one_deadline(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    captured = []

    class _Repo:
        def upsert_target(self, record):
            captured.append(record)
            return {"target_id": "target-margin"}

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 7, 14, 10, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._latest_trading_day = lambda as_of_date=None: (
        dt.date(2026, 7, 14) if as_of_date is None else dt.date(2026, 7, 13)
    )
    scheduler._next_trading_day = lambda _anchor_date, *, inclusive=False: dt.date(2026, 7, 14)
    result = SimpleNamespace(
        dataset="margin_detail",
        status="stale",
        expected_date=dt.date(2026, 7, 13),
        failure_category="audit_stale",
        summary=lambda: {"status": "stale"},
    )

    assert scheduler._record_freshness_retry_targets([result]) == ["target-margin"]

    record = captured[0]
    assert record.dataset == "margin_detail"
    assert record.target_date == dt.date(2026, 7, 13)
    assert record.next_retry_at == dt.datetime(2026, 7, 14, 11, 0, tzinfo=dt.timezone.utc)
    assert record.required_before == dt.datetime(2026, 7, 14, 15, 30, tzinfo=dt.timezone.utc)
    assert record.metadata["schedule_dataset"] == "margin_detail"
    assert record.metadata["raw_expected_date"] == "2026-07-13"


def _nightly_retry_report(monkeypatch, scenario, *, jobs=(), schedule_id=None):
    day = dt.date(2026, 12, 14)
    dataset = "kline_daily_raw" if scenario == "unverified" else "index_daily"
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    parent = uuid.uuid4()
    writes, dispatched, waits, sleeps = [], [], [], []
    check = SimpleNamespace(dataset=dataset, expected_date=day, max_date=day,
                            status="ok" if scenario == "healthy" else "gap", coverage_pct=0, gaps=[])
    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker",
                        lambda _: SimpleNamespace(check_all=lambda: [check]))
    monkeypatch.setattr(scheduler_module.time, "sleep", sleeps.append)
    scheduler._reconcile_stale_running_ingestion_jobs = lambda **_: 0
    scheduler._reconcile_due_data_sync_targets = lambda *_, **_kw: []
    def fetch(sql, *_):
        if "summary->>'triggered_by' = 'auto_retry'" in sql:
            assert "finished_at IS NULL" in sql and "CURRENT_DATE" not in sql
            return [row for row in jobs if row["triggered_by"] == "auto_retry"
                    and row["status"] in {"queued", "pending", "running"}]
        return list(jobs)

    scheduler._fetchall = fetch
    scheduler._schedule_map_for_enabled_datasets = lambda: (
        {} if scenario == "no_schedule" else {dataset: {"mode": "incremental"}}
    )
    scheduler._target_date_for_retry = lambda _: day
    scheduler._final_deadline_for_target = lambda *_: None
    scheduler._record_retry_target = lambda *_, **_kw: "target"
    scheduler._retry_range_for_health_failure = lambda *_, **_kw: (day, day)
    scheduler._reconcile_recovered_target_state = lambda **_: None
    scheduler._finalize_data_sync_target_retry = lambda *_, **_kw: None
    scheduler._job_update_outcome = lambda _: (
        {} if scenario == "unverified" else
        {"status": "running" if scenario in {"timeout", "native_running"} else "success"}
    )
    scheduler._check_dataset_recovered = lambda _: SimpleNamespace(
        status="ok" if scenario in ("recovered", "no_job_id") or len(dispatched) > 1 else "gap", coverage_pct=0,
    )
    scheduler._recent_dataset_submission_exists = lambda *_: (
        scenario == "already_running" or (scenario != "recovered_on_second" and bool(dispatched))
    )

    def queue(*_):
        if scenario == "no_job_id":
            raise RuntimeError("no job row")
        return uuid.uuid4()

    scheduler._queue_nightly_retry_job = queue

    def execute(sql, params=()):
        if "finished_at=NOW(), summary=%s" in sql and params[-1] == parent:
            writes.append((params[0], json.loads(params[1])))

    def result(timeout):
        waits.append(timeout)
        if scenario == "timeout":
            raise TimeoutError()

    def submit(*args):
        if scenario == "dispatch_failed":
            raise RuntimeError("executor refused dispatch")
        dispatched.append(dict(args[-1]))
        return future

    future = SimpleNamespace(result=result, done=lambda: scenario != "timeout", add_done_callback=lambda _: None)
    scheduler._executor = SimpleNamespace(submit=submit)
    scheduler._tracker = SimpleNamespace(is_running=lambda _: scenario == "local_duplicate",
                                         add=lambda *_: None,
                                         get_future=lambda _: None if scenario == "unverified" else future)
    scheduler._execute = execute
    scheduler._update_ingestion_schedule = lambda *_args, **_kw: None
    scheduler._run_auto_retry_stale(uuid.uuid4(), schedule_id, "schedule", {"job_id": str(parent)})
    assert len(writes) == 1
    return (*writes[0], dispatched, waits, sleeps)


@pytest.mark.parametrize("timing", ["before", "crossing", "after"])
@pytest.mark.parametrize("completion", ["success", "failed", "completed_failure"])
def test_nightly_retry_last_timeout_defers_to_actual_completion(monkeypatch, timing, completion):
    from concurrent.futures import Future

    day = dt.date(2026, 12, 14)
    deadline = dt.datetime(2026, 12, 15, 2, tzinfo=scheduler_module._CN_TZ)
    after_deadline = timing != "before"
    now = deadline + dt.timedelta(minutes=1 if timing == "after" else -18)
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    parent = uuid.uuid4()
    reports, jobs, waits, sleeps, events = [], [], [], [], []
    health = SimpleNamespace(dataset="index_daily", expected_date=day, max_date=day, status="gap",
                             coverage_pct=0, gaps=[], failure_category="missing_index")
    repo = SimpleNamespace(
        mark_retry=lambda *a, **kw: events.append(("retry", kw["reason"])),
        mark_final_blocked=lambda *a, **kw: events.append(("blocked", kw["reason"])),
        lock_retry_target=lambda *_: {"dataset": "index_daily", "metadata": {}},
        has_active_retry_job=lambda *a, **kw: False,
        record_attempt=lambda record, **kw: events.append(("attempt", record.status)),
    )
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    monkeypatch.setattr(scheduler_module, "get_conn", lambda **_: nullcontext(object()))
    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker",
                        lambda _: SimpleNamespace(check_all=lambda: [health]))
    monkeypatch.setattr(scheduler_module, "_now", lambda: now)
    monkeypatch.setattr(scheduler_module.time, "sleep", sleeps.append)
    scheduler._reconcile_stale_running_ingestion_jobs = lambda **_: 0
    scheduler._reconcile_due_data_sync_targets = lambda *_, **_kw: []
    scheduler._schedule_map_for_enabled_datasets = lambda: {"index_daily": {"mode": "incremental"}}
    scheduler._fetchall = lambda *_: []
    scheduler._target_date_for_retry = lambda *_: day
    scheduler._final_deadline_for_target = lambda *_: deadline
    scheduler._record_retry_target = lambda *_, **_kw: "target"
    scheduler._queue_nightly_retry_job = lambda *_: uuid.uuid4()
    scheduler._retry_range_for_health_failure = lambda *_, **_kw: (day, day)
    scheduler._check_dataset_recovered = lambda *_: health
    scheduler._recent_dataset_submission_exists = lambda *_: False
    scheduler._reconcile_recovered_target_state = lambda **kw: events.append(("recovered", kw["job_id"]))
    scheduler._flush_final_data_sync_alerts = lambda rows: events.append(("alert", rows[0]["target_id"]))

    class Child(Future):
        def result(self, timeout=None):
            nonlocal now
            waits.append(timeout)
            if not self.done():
                now = deadline + dt.timedelta(seconds=1080 if timing == "after" else (1 if after_deadline else -1))
                raise TimeoutError()
            return super().result(timeout=0)

    def submit(*args):
        child = Child()
        jobs.append((args[-1]["job_id"], child))
        if len(jobs) < 3:
            child.set_exception(RuntimeError("source failed"))
        elif completion == "completed_failure":
            child.set_exception(RuntimeError("last attempt failed"))
        return child

    def outcome(job):
        fut = next(f for key, f in jobs if key == str(job))
        return {"status": ("failed" if fut.exception() else "success") if fut.done() else "running"}

    def execute(sql, params):
        if "finished_at=NOW(), summary=%s" in sql and params[-1] == parent:
            reports.append((params[0], json.loads(params[1])))

    scheduler._execute = execute
    scheduler._job_update_outcome = outcome
    scheduler._executor = SimpleNamespace(submit=submit)
    scheduler._tracker = SimpleNamespace(is_running=lambda _: False, add=lambda *_: None, remove=lambda _: None,
                                         get_future=lambda _: jobs[-1][1])
    scheduler._run_auto_retry_stale(uuid.uuid4(), None, "schedule", {"job_id": str(parent)})
    assert len(reports) == 1 and waits == [600, 600, 600] and sleeps == [60, 180]
    status, report = reports[0]
    entry = report["datasets"][0]
    if completion == "completed_failure":
        expired = timing == "after"
        assert entry["retry_status"] == ("exhausted" if expired else "retry_waiting_deadline")
        assert len([e for e in events if e[0] == "alert"]) == int(expired)
        assert len([e for e in events if e[0] == "blocked"]) == int(expired)
        assert [e[1] for e in events if e[0] == "attempt"] == [
            "retry", "retry", "final_blocked" if expired else "retry",
        ]
        return
    assert entry["retry_status"] == "waiting_active" and entry["wait_timed_out"]
    assert status == report["overall"] == "partial" and not report["retry_errors"]
    assert entry["retry_attempts"] == 3 and entry["retry_job_ids"] == [key for key, _ in jobs]
    assert report["retried_datasets"] == ["index_daily"] and not report["delayed_retry_datasets"]
    assert [key for key, _ in events] == ["retry", "attempt"] * 2
    events.clear()
    job_id, active = jobs[-1]
    if completion == "success":
        health.status = "ok"
        active.set_result(None)
        assert events == [("recovered", job_id)]
    else:
        active.set_exception(RuntimeError("late failure"))
        if after_deadline:
            assert events == [("blocked", "late failure"), ("attempt", "final_blocked"), ("alert", "target")]
        else:
            assert events == [("retry", "late failure"), ("attempt", "retry")]


@pytest.mark.parametrize("active_status", ["queued", "pending", "running"])
@pytest.mark.parametrize("fresh", [True, False])
def test_nightly_retry_reentry_waits_for_previous_child(monkeypatch, active_status, fresh):
    child = str(uuid.uuid4())
    previous = {"dataset": "index_daily", "status": active_status, "job_id": child,
                "triggered_by": "auto_retry", "inserted_rows": None, "start_date": None, "end_date": None,
                "skipped": None, "message": None}
    latest = dict(previous, job_id=str(uuid.uuid4()), triggered_by="schedule", status="success", inserted_rows=4207)
    rows = [latest, previous]
    status, report, submissions, waits, _ = _nightly_retry_report(
        monkeypatch, "healthy" if fresh else "already_running", jobs=rows,
    )
    entry = report["datasets"][0]
    assert status == report["overall"] == "partial"
    assert entry["retry_status"] == "waiting_active" and entry["active_retry_job_ids"] == [child]
    assert not submissions and not waits and not report["retried_datasets"] and not entry.get("retry_job_ids")
    assert entry["is_fresh"] == fresh
    previous["status"] = "success"
    status, report, submissions, _, _ = _nightly_retry_report(monkeypatch, "healthy", jobs=rows)
    assert status == "success" and report["overall"] == "ok"
    assert not submissions and not report["datasets"][0].get("active_retry_job_ids")


@pytest.mark.parametrize("case,expected", [
    ("unverified", "completion_unverified"), ("native_running", "waiting_active"),
])
def test_nightly_retry_waits_for_job_evidence(monkeypatch, case, expected):
    status, report, submissions, _, _ = _nightly_retry_report(monkeypatch, case)
    assert len(submissions) == 1 and status == report["overall"] == "partial"
    entry = report["datasets"][0]
    assert entry["retry_job_ids"] == [submissions[0]["job_id"]]
    assert entry["retry_status"] == expected
    assert bool(report["retry_errors"]) == (case == "unverified")


@pytest.mark.parametrize("preloaded", [True, False])
def test_nightly_retry_active_target_survives_due_sweep(monkeypatch, preloaded):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    targets = [{"dataset": "index_daily", "target_scope": {"stage": "auto_retry"}, "target_id": "accepted",
                "target_date": dt.date(2026, 12, 14), "required_before": dt.datetime(2026, 12, 14, 18, tzinfo=dt.timezone.utc)}]
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository",
                        lambda: SimpleNamespace(list_fillable_targets=lambda **_: targets))
    monkeypatch.setattr(scheduler_module, "_now", lambda: dt.datetime(2026, 12, 14, 19, tzinfo=dt.timezone.utc))
    active = {"index_daily": [str(uuid.uuid4())]}
    scheduler._active_auto_retry_jobs = lambda: active
    scheduler._check_dataset_recovered = lambda *_: pytest.fail("active target must wait for completion")
    assert not scheduler._reconcile_due_data_sync_targets(
        {"index_daily": {"mode": "incremental"}}, active_retries=active if preloaded else None,
    )


@pytest.fixture
def nightly_retry_dev_conn(monkeypatch):
    """Run the production SQL against the existing DEV schema, with rollback."""
    if os.getenv("AISTOCK_RUN_BUG2335_DEV_DB") != "1":
        pytest.skip("requires the existing local DEV database")
    from dotenv import dotenv_values

    settings = dotenv_values(_runtime_repo_root() / ".env")
    dsn = {k: settings[f"TDX_DB_DEV_{v}"] for k, v in (
        ("host", "HOST"), ("port", "PORT"), ("dbname", "NAME"), ("user", "USER"), ("password", "PASSWORD"),
    )}
    assert (dsn["host"], str(dsn["port"]), dsn["dbname"]) == ("127.0.0.1", "5433", "aistock_dev")
    conn = psycopg2.connect(**dsn, connect_timeout=5, options="-c statement_timeout=10000 -c lock_timeout=1500")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            assert cur.fetchone() == ("aistock_dev",)
        monkeypatch.setattr(scheduler_module, "get_conn", lambda **_: nullcontext(conn))
        yield conn
    finally:
        conn.rollback()
        conn.close()


def _nightly_retry_dev_scheduler(monkeypatch, conn, dataset, health):
    from backend.services.data_sync_targets import DataSyncTargetRepository

    repo = DataSyncTargetRepository(lambda: nullcontext(conn))
    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: repo)
    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker",
                        lambda _: SimpleNamespace(check_all=lambda: [health]))
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda _: None)
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    scheduler._reconcile_stale_running_ingestion_jobs = lambda **_: 0
    scheduler._reconcile_due_data_sync_targets = lambda *_, **_kw: []
    scheduler._schedule_map_for_enabled_datasets = lambda: {dataset: {"mode": "incremental"}}
    scheduler._target_date_for_retry = lambda *_: health.expected_date
    scheduler._check_dataset_recovered = lambda *_: health
    scheduler._recent_dataset_submission_exists = lambda *_: False
    scheduler._retry_range_for_health_failure = lambda *_, **_kw: (health.expected_date, health.expected_date)
    fetch = scheduler._fetchall

    def fetch_dataset(sql, params=()):
        rows = fetch(sql, params)
        if "CURRENT_DATE" in sql or "summary->>'triggered_by' = 'auto_retry'" in sql:
            return [row for row in rows if row["dataset"] == dataset]
        return rows

    scheduler._fetchall = fetch_dataset
    return scheduler, repo


def _run_dev_nightly_parent(scheduler):
    parent = uuid.uuid4()
    scheduler._execute(
        """INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at)
           VALUES (%s, 'incremental', 'queued', NOW())""",
        (parent,),
    )
    scheduler._run_auto_retry_stale(uuid.uuid4(), None, "schedule", {"job_id": str(parent)})
    row, = scheduler._fetchall("SELECT status, summary FROM market.ingestion_jobs WHERE job_id=%s", (parent,))
    entry, = row["summary"]["datasets"]
    return row["status"], row["summary"]["overall"], entry


@pytest.mark.parametrize("completion", ["success", "failed"])
def test_nightly_retry_dev_expired_sweep_rechecks_third_admission(monkeypatch, nightly_retry_dev_conn, completion):
    from concurrent.futures import Future, ThreadPoolExecutor
    from threading import Event

    conn = nightly_retry_dev_conn
    dataset, day = "index_daily", dt.date(2001, 1, 3)
    deadline = dt.datetime.combine(day + dt.timedelta(days=1), dt.time(2), scheduler_module._CN_TZ)
    monkeypatch.setattr(scheduler_module, "_now", lambda: deadline + dt.timedelta(minutes=1))
    health = SimpleNamespace(dataset=dataset, expected_date=day, max_date=day, status="gap",
                             coverage_pct=0, gaps=[], failure_category="missing_index")
    scheduler, repo = _nightly_retry_dev_scheduler(monkeypatch, conn, dataset, health)
    scheduler._final_deadline_for_target = lambda *_: deadline
    jobs, alerts = [], []
    scheduler._flush_final_data_sync_alerts = alerts.extend

    class Child(Future):
        def result(self, timeout=None):
            return super().result(timeout=0)

    def set_job(job, status):
        scheduler._execute(
            """UPDATE market.ingestion_jobs SET status=%s, started_at=COALESCE(started_at, NOW()),
               finished_at=CASE WHEN %s='running' THEN NULL ELSE NOW() END WHERE job_id=%s""",
            (status, status, job),
        )

    def submit(_schedule, _dataset, _mode, _trigger, opts, *, on_retry_submitted, **_):
        job_id = uuid.UUID(opts["job_id"])
        child = Child()
        jobs.append((job_id, child))
        set_job(job_id, "running")
        if len(jobs) < 3:
            set_job(job_id, "failed")
            child.set_exception(RuntimeError("source failed"))
        on_retry_submitted(child)

    scheduler._submit_ingestion = submit
    snapshot_taken, resume = Event(), Event()
    sweeper = TDXScheduler.__new__(TDXScheduler)
    sweeper._check_dataset_recovered = lambda *_: health
    sweeper._flush_final_data_sync_alerts = alerts.extend
    selected_target = None
    read_targets = repo.list_fillable_targets
    monkeypatch.setattr(repo, "list_fillable_targets", lambda **kw: [
        row for row in read_targets(**{**kw, "dataset": dataset, "due_at": deadline + dt.timedelta(minutes=1)})
        if row["target_id"] == selected_target
    ])

    def take_active_snapshot():
        snapshot = scheduler._active_auto_retry_jobs()
        assert dataset not in snapshot
        snapshot_taken.set()
        assert resume.wait(10)
        return snapshot

    sweeper._active_auto_retry_jobs = take_active_snapshot
    queue = scheduler._queue_nightly_retry_job
    with ThreadPoolExecutor(max_workers=1) as pool:
        sweep = None

        def interleave(target_id, day, dataset, mode, attempt):
            nonlocal sweep, selected_target
            if attempt == 3:
                selected_target = target_id
                sweep = pool.submit(sweeper._reconcile_due_data_sync_targets,
                                    scheduler._schedule_map_for_enabled_datasets())
                assert snapshot_taken.wait(10)
            return queue(target_id, day, dataset, mode, attempt)

        scheduler._queue_nightly_retry_job = interleave
        try:
            status, overall, entry = _run_dev_nightly_parent(scheduler)
            assert status == overall == "partial" and entry["retry_status"] == "waiting_active"
            job_ids = [str(job) for job, _ in jobs]
            assert entry["retry_job_ids"] == job_ids and len(set(job_ids)) == 3
            assert scheduler._active_auto_retry_jobs()[dataset] == job_ids[-1:]
        finally:
            resume.set()
        assert sweep.result(timeout=10) == []

    assert repo.get_target(selected_target)["target_status"] == "retry"
    assert [row["status"] for row in repo.list_attempts(selected_target)] == ["retry", "retry"]
    assert not alerts
    job_id, child = jobs[-1]
    set_job(job_id, completion)
    if completion == "success":
        health.status = "ok"
        child.set_result(None)
    else:
        child.set_exception(RuntimeError("last source failure"))
    scheduler._finalize_data_sync_target_retry(
        child, target_id=selected_target, dataset=dataset, mode="incremental",
        options={"triggered_by": "auto_retry", "job_id": str(job_id)},
    )
    terminal = "reconciled" if completion == "success" else "final_blocked"
    assert repo.get_target(selected_target)["target_status"] == terminal
    attempts = repo.list_attempts(selected_target)
    assert [row["status"] for row in attempts] == [terminal, "retry", "retry"]
    assert {str(row["job_id"]) for row in attempts} == set(job_ids)
    assert len(alerts) == int(completion == "failed")


@pytest.mark.parametrize("trigger", ["auto_retry", "schedule", "manual"])
def test_nightly_retry_dev_moneyflow_start_preserves_round_identity(monkeypatch, nightly_retry_dev_conn, trigger):
    from scripts.ingest_tushare_moneyflow_ts import _finish_job, _start_existing_job

    conn = nightly_retry_dev_conn
    dataset, day = "stock_moneyflow_ts", dt.date(2001, 1, 3)
    health = SimpleNamespace(dataset=dataset, expected_date=day, max_date=day, status="ok",
                             coverage_pct=100, gaps=[])
    scheduler, _ = _nightly_retry_dev_scheduler(monkeypatch, conn, dataset, health)
    scheduler._submit_ingestion = lambda *_, **_kw: pytest.fail("healthy reentry must not dispatch a job")
    job_id = uuid.uuid4()
    queued = {"dataset": dataset, "mode": "incremental", "triggered_by": trigger}
    if trigger == "auto_retry":
        queued.update(attempt=1, data_sync_target_id="test-retry-owner")
    scheduler._execute(
        """INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at, summary)
           VALUES (%s, 'incremental', 'queued', NOW(), %s)""",
        (job_id, json.dumps(queued)),
    )
    started = {"dataset": dataset, "mode": "incremental", "start_date": str(day), "end_date": str(day)}
    _start_existing_job(conn, job_id, started)
    row, = scheduler._fetchall("SELECT status, finished_at, summary FROM market.ingestion_jobs WHERE job_id=%s", (job_id,))
    assert row == {"status": "running", "finished_at": None, "summary": {**queued, **started}}
    status, overall, entry = _run_dev_nightly_parent(scheduler)
    if trigger == "auto_retry":
        assert status == overall == "partial"
        assert entry["retry_status"] == "waiting_active" and entry["active_retry_job_ids"] == [str(job_id)]
    else:
        assert (status, overall) == ("success", "ok") and not entry.get("active_retry_job_ids")
    _finish_job(conn, job_id, "success", {"inserted_rows": 1})
    status, overall, entry = _run_dev_nightly_parent(scheduler)
    assert (status, overall) == ("success", "ok") and not entry.get("active_retry_job_ids")


def test_auto_retry_timeout_then_duplicate_keeps_real_submission(monkeypatch, caplog):
    status, report, dispatches, waits, sleeps = _nightly_retry_report(monkeypatch, "timeout")
    assert len(dispatches) == 1 and waits == [600] and sleeps == [60]
    assert status == report["overall"] == "partial"
    assert report["retried_datasets"] == ["index_daily"]
    entry = report["datasets"][0]
    assert entry["retry_job_ids"] == [dispatches[0]["job_id"]]
    assert entry["retry_attempts"] == 1 and entry["wait_timed_out"] is True
    assert entry["retry_status"] == "skipped_duplicate_recent"
    assert "index_daily failed:" not in caplog.text


@pytest.mark.parametrize("scenario", ["already_running", "local_duplicate", "no_schedule"])
def test_auto_retry_unresolved_duplicate_never_claims_success_or_submission(monkeypatch, scenario):
    status, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, scenario)
    assert status == report["overall"] == "partial"
    assert not dispatches and not waits and not report["retried_datasets"]
    assert not report["datasets"][0].get("retry_job_ids")


def test_auto_retry_recovery_only_reports_persisted_job_ids(monkeypatch):
    _, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, "recovered")
    assert len(dispatches) == 1 and waits == [600]
    assert report["retried_datasets"] == ["index_daily"]
    entry = report["datasets"][0]
    assert entry["retry_status"] == "recovered"
    assert entry["retry_job_ids"] == [dispatches[0]["job_id"]]


def test_auto_retry_does_not_dispatch_without_persisted_job(monkeypatch):
    status, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, "no_job_id")
    assert status == "partial" and report["overall"] == "failed"
    assert report["datasets"][0]["retry_status"] == "admission_unverified"
    assert report["retry_errors"] and not dispatches and not waits and not report["retried_datasets"]


def test_auto_retry_lists_dataset_once_with_each_accepted_job(monkeypatch):
    _, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, "recovered_on_second")
    assert len(dispatches) == 2 and waits == [600, 600]
    assert report["retried_datasets"] == ["index_daily"]
    entry = report["datasets"][0]
    assert entry["retry_attempts"] == 2 and entry["retry_status"] == "recovered"
    assert entry["retry_job_ids"] == [d["job_id"] for d in dispatches]


def test_auto_retry_no_gap_keeps_clean_summary(monkeypatch):
    status, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, "healthy")
    assert status == "success" and report["overall"] == "ok"
    assert not dispatches and not waits and not report["retried_datasets"]


def test_scheduled_nightly_refresh_records_cache_results_without_changing_sync_status(monkeypatch):
    from backend.routers import ingestion

    refresh = {"refreshed": ["daily_basic"], "pending": [], "failed": ["kline_minute_raw"]}
    monkeypatch.setattr(ingestion, "refresh_stale_data_stats", lambda: refresh)
    status, report, _, _, _ = _nightly_retry_report(monkeypatch, "healthy", schedule_id="nightly")
    assert status == "success" and report["overall"] == "ok"
    assert report["stats_refresh"] == refresh


def test_auto_retry_dispatch_error_is_not_a_submission(monkeypatch):
    failed = []
    monkeypatch.setattr(TDXScheduler, "_mark_job_failed_before_start",
                        lambda self, job, ds, mode, reason: failed.append((job, ds, reason)))
    status, report, dispatches, waits, _ = _nightly_retry_report(monkeypatch, "dispatch_failed")
    assert len(failed) == 1 and failed[0][0] and failed[0][1:] == ("index_daily", "executor refused dispatch")
    assert status != "success" and report["overall"] == "failed" and report["retry_errors"]
    assert not dispatches and not waits and not report["retried_datasets"]


def test_auto_retry_exhaustion_before_final_deadline_marks_retry_not_alert(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    class _Repo:
        def mark_retry(self, target_id, **kwargs):
            calls.append(("retry", target_id, kwargs))

        def mark_final_blocked(self, target_id, **kwargs):
            calls.append(("final", target_id, kwargs))

    monkeypatch.setattr(scheduler_module, "DataSyncTargetRepository", lambda: _Repo())
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 5, 18, 12, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._target_date_for_retry = lambda _dataset: dt.date(2026, 5, 18)
    scheduler._final_deadline_for_target = lambda _dataset, _target_date: dt.datetime(
        2026, 5, 18, 15, 30, tzinfo=dt.timezone.utc
    )
    scheduler._flush_final_data_sync_alerts = lambda targets: calls.append(("alert", targets))
    scheduler._schedule_delayed_retry = lambda *args, **kwargs: calls.append(("delayed", args, kwargs))
    scheduler._recent_dataset_submission_exists = lambda *_args, **_kwargs: False
    scheduler._compute_auto_range = lambda _dataset: (dt.date(2026, 5, 18), dt.date(2026, 5, 18))
    scheduler._submit_ingestion = lambda *args, **kwargs: calls.append(("submit", args, kwargs))
    scheduler._check_dataset_recovered = lambda _dataset: SimpleNamespace(
        status="stale",
        coverage_pct=0,
    )
    scheduler._job_update_outcome = lambda _job_id: {"status": "failed", "inserted_rows": 0}
    scheduler._fetchall = lambda sql, params=(): []
    scheduler._schedule_map_for_enabled_datasets = lambda: {
        "cyq_perf": {"schedule_id": "schedule-1", "mode": "incremental"}
    }
    scheduler._record_retry_target = lambda *args, **kwargs: "target-1"
    scheduler._queue_nightly_retry_job = lambda *_: uuid.uuid4()
    scheduler._execute = lambda sql, params=(): None
    scheduler._tracker = SimpleNamespace(get_future=lambda key: None)

    scheduler._db_cfg = {}

    def _fake_check_datasets(_datasets):
        return [
            SimpleNamespace(
                dataset="cyq_perf",
                status="stale",
                is_fresh=False,
                max_date=dt.date(2026, 5, 17),
                failure_category="audit_missing",
                source_dataset=None,
            )
        ]

    class _Checker:
        def __init__(self, _db_cfg):
            pass

        def check_all(self):
            result = _fake_check_datasets(["cyq_perf"])[0]
            result.expected_date = dt.date(2026, 5, 18)
            result.coverage_pct = 0
            result.gaps = []
            return [result]

        def check_datasets(self, datasets):
            return _fake_check_datasets(datasets)

    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker", _Checker)
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda _seconds: None)

    scheduler._run_auto_retry_stale(
        run_id=uuid.uuid4(),
        schedule_id=None,
        triggered_by="unit",
        options={"datasets": ["cyq_perf"]},
    )

    assert any(call[0] == "retry" for call in calls)
    assert all(call[1][0] is None for call in calls if call[0] == "submit")
    assert not any(call[0] == "final" for call in calls)
    assert not any(call[0] == "alert" for call in calls)


def test_auto_retry_recovery_reconciles_target_family_before_reporting_success(monkeypatch):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime(2026, 5, 18, 12, 0, tzinfo=dt.timezone.utc),
    )
    scheduler._target_date_for_retry = lambda _dataset: dt.date(2026, 5, 18)
    scheduler._recent_dataset_submission_exists = lambda *_args, **_kwargs: False
    scheduler._compute_auto_range = lambda _dataset: (dt.date(2026, 5, 18), dt.date(2026, 5, 18))
    scheduler._submit_ingestion = lambda *args, **kwargs: calls.append(("submit", args, kwargs))
    scheduler._check_dataset_recovered = lambda _dataset: SimpleNamespace(status="ok", coverage_pct=100)
    scheduler._fetchall = lambda sql, params=(): []
    scheduler._schedule_map_for_enabled_datasets = lambda: {
        "cyq_perf": {"schedule_id": "schedule-1", "mode": "incremental"}
    }
    scheduler._record_retry_target = lambda *args, **kwargs: "target-1"
    scheduler._queue_nightly_retry_job = lambda *_: uuid.uuid4()
    scheduler._reconcile_recovered_target_state = lambda **kwargs: calls.append(("reconcile_state", kwargs))
    scheduler._flush_final_data_sync_alerts = lambda targets: calls.append(("alert", targets))
    scheduler._execute = lambda sql, params=(): None
    scheduler._tracker = SimpleNamespace(get_future=lambda key: None)
    scheduler._db_cfg = {}

    class _Checker:
        def __init__(self, _db_cfg):
            pass

        def check_all(self):
            return [
                SimpleNamespace(
                    dataset="cyq_perf",
                    status="stale",
                    is_fresh=False,
                    max_date=dt.date(2026, 5, 17),
                    expected_date=dt.date(2026, 5, 18),
                    coverage_pct=0,
                    gaps=[],
                    failure_category="audit_missing",
                    source_dataset=None,
                )
            ]

    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker", _Checker)
    monkeypatch.setattr(scheduler_module.time, "sleep", lambda _seconds: None)

    scheduler._run_auto_retry_stale(
        run_id=uuid.uuid4(),
        schedule_id=None,
        triggered_by="unit",
        options={"datasets": ["cyq_perf"]},
    )

    reconcile = next(call[1] for call in calls if call[0] == "reconcile_state")
    assert reconcile == {
        "dataset": "cyq_perf",
        "target_id": "target-1",
        "target_date": dt.date(2026, 5, 18),
        "trigger_source": "data_sync_target_auto_retry",
        "job_id": reconcile["job_id"],
        "finished_at": scheduler_module._now(),
        "context": {"triggered_by": "auto_retry", "attempt": 1},
    }
    assert not any(call[0] == "alert" for call in calls)


def test_auto_range_uses_calendar_service_for_trade_date_dataset():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    def _fetchall(sql, params=()):
        calls.append((sql, params))
        if "FROM market.data_stats_config" in sql:
            return [
                {
                    "table_name": "market.stk_limit",
                    "date_column": "trade_date",
                    "extra_info": {},
                }
            ]
        if "MAX(trade_date)" in sql:
            return [{"mx": dt.date(2026, 5, 22)}]
        return []

    scheduler._fetchall = _fetchall
    scheduler._latest_trading_day = lambda as_of_date=None: dt.date(2026, 5, 25)
    scheduler._next_trading_day = lambda anchor_date, *, inclusive=False: dt.date(2026, 5, 25)

    assert scheduler._compute_auto_range("stk_limit") == (dt.date(2026, 5, 25), dt.date(2026, 5, 25))
    assert not any("market.trading_calendar" in sql for sql, _params in calls)


def test_auto_range_calendar_dataset_keeps_natural_day_progression():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    calls = []

    def _fetchall(sql, params=()):
        calls.append((sql, params))
        if "FROM market.data_stats_config" in sql:
            return [
                {
                    "table_name": "market.stock_st_events",
                    "date_column": "pub_date",
                    "extra_info": {"date_sequence": "calendar"},
                }
            ]
        if "MAX(pub_date)" in sql:
            return [{"mx": dt.date.today() - dt.timedelta(days=1)}]
        return []

    scheduler._fetchall = _fetchall
    scheduler._latest_trading_day = lambda as_of_date=None: (_ for _ in ()).throw(AssertionError("trading service unused"))
    scheduler._next_trading_day = lambda anchor_date, *, inclusive=False: (_ for _ in ()).throw(AssertionError("next service unused"))

    start, end = scheduler._compute_auto_range("stock_st_events")

    assert start == dt.date.today()
    assert end == dt.date.today()
    assert not any("market.trading_calendar" in sql for sql, _params in calls)


def test_suspend_d_refresh_range_uses_calendar_service_without_direct_sql():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._fetchall = lambda sql, params=(): (_ for _ in ()).throw(AssertionError(sql))
    scheduler._is_trading_day = lambda day: False
    scheduler._next_trading_day = lambda anchor_date, *, inclusive=False: dt.date(2026, 5, 25)

    assert scheduler._resolve_suspend_d_refresh_range(
        "current_or_next_trading_day",
        today=dt.date(2026, 5, 24),
    ) == (dt.date(2026, 5, 25), dt.date(2026, 5, 25))


def test_suspend_d_current_trading_day_rejects_non_trading_day():
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._is_trading_day = lambda day: False

    try:
        scheduler._resolve_suspend_d_refresh_range("current_trading_day", today=dt.date(2026, 5, 24))
    except RuntimeError as exc:
        assert "non-trading day" in str(exc)
    else:
        raise AssertionError("expected current_trading_day to reject non-trading day")


@pytest.mark.parametrize(
    ("today", "expected_start", "expected_lookback", "expected_max_findings"),
    [
        (dt.date(2026, 9, 13), None, 60, 200),
        (dt.date(2026, 9, 12), dt.date(2018, 8, 1), None, 500),
    ],
)
def test_freshness_check_runs_daily_or_weekly_suspend_coverage_fail_closed(
    monkeypatch, today, expected_start, expected_lookback, expected_max_findings
):
    scheduler = TDXScheduler.__new__(TDXScheduler)
    scheduler._db_cfg = {}
    scheduler._latest_completed_trading_day = lambda: dt.date(2026, 8, 31)
    scheduler._record_freshness_retry_targets = lambda _results: []
    scheduler._execute = lambda *_args, **_kwargs: None
    updates = []
    scheduler._update_ingestion_schedule = lambda schedule_id, **kwargs: updates.append(
        (schedule_id, kwargs)
    )
    conn = object()
    monkeypatch.setattr(scheduler_module, "_get_conn", lambda _cfg: nullcontext(conn))

    class _Checker:
        def __init__(self, _cfg):
            pass

        def check_all(self):
            return []

    monkeypatch.setattr(scheduler_module, "AuditBackedDataHealthChecker", _Checker)
    monkeypatch.setattr(
        scheduler_module,
        "_now",
        lambda: dt.datetime.combine(today, dt.time(12, 0), tzinfo=dt.timezone.utc),
    )
    calls = []
    monkeypatch.setattr(
        scheduler_module,
        "audit_suspend_d_coverage",
        lambda observed_conn, **kwargs: calls.append((observed_conn, kwargs))
        or {
            "summary": {"coverage_complete": False, "unresolved_run_count": 2},
            "database_write_performed": False,
        },
    )

    scheduler._run_data_freshness_check(
        uuid.uuid4(),
        "freshness",
        "schedule",
        {},
    )

    assert calls[0][0] is conn
    assert calls[0][1]["start_date"] == expected_start
    assert calls[0][1]["lookback_trading_days"] == expected_lookback
    assert calls[0][1]["max_findings"] == expected_max_findings
    assert updates[0][1]["last_status"] == "failed"


def test_suspend_d_full_history_due_only_on_saturday():
    assert TDXScheduler._suspend_d_full_history_due(dt.date(2026, 9, 12)) is True
    assert TDXScheduler._suspend_d_full_history_due(dt.date(2026, 9, 13)) is False


def test_bug_1106_migration_is_idempotent_and_contains_no_business_dml():
    sql = BUG_1106_MIGRATION.read_text(encoding="utf-8")

    assert sql.count("CREATE INDEX IF NOT EXISTS") == 4
    assert "ANALYZE market.ingestion_jobs" in sql
    assert "INSERT " not in sql.upper()
    assert "UPDATE " not in sql.upper()
    assert "DELETE " not in sql.upper()
    assert "DROP " not in sql.upper()


def test_bug_1106_dev_postgres_uses_bounded_scheduler_index_paths():
    sql = BUG_1106_MIGRATION.read_text(encoding="utf-8")
    conn = psycopg2.connect(**_bug_1106_dev_dsn())
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cur.execute(sql)
            cur.execute(
                """
                SELECT indexname,
                       obj_description(
                           to_regclass(format('%%I.%%I', schemaname, indexname)),
                           'pg_class'
                       )
                  FROM pg_indexes
                 WHERE schemaname = 'market'
                   AND tablename = 'ingestion_jobs'
                   AND indexname = ANY(%s)
                 ORDER BY indexname
                """,
                (sorted(BUG_1106_EXPECTED_INDEXES),),
            )
            rows = cur.fetchall()
            assert {row[0] for row in rows} == BUG_1106_EXPECTED_INDEXES
            assert all(str(row[1] or "").startswith("BUG-1106:") for row in rows)

            cur.execute("SET enable_seqscan = off")
            running_indexes = _explain_index_names(
                cur,
                """
                UPDATE market.ingestion_jobs
                   SET status = 'timeout'
                 WHERE status = 'running'
                   AND started_at IS NOT NULL
                   AND started_at < NOW() - INTERVAL '120 minutes'
                """,
            )
            queued_indexes = _explain_index_names(
                cur,
                """
                UPDATE market.ingestion_jobs
                   SET status = 'failed'
                 WHERE status IN ('queued', 'pending')
                   AND started_at IS NULL
                   AND COALESCE(summary->>'triggered_by', '') IN ('schedule', 'data_sync_target_due')
                   AND (
                       (COALESCE(summary->>'triggered_by', '') = 'schedule'
                        AND created_at < NOW() - INTERVAL '5 minutes')
                       OR
                       (COALESCE(summary->>'triggered_by', '') = 'data_sync_target_due'
                        AND created_at < NOW() - INTERVAL '120 minutes')
                   )
                """,
            )
            recent_indexes = _explain_index_names(
                cur,
                """
                SELECT job_id
                  FROM market.ingestion_jobs
                 WHERE lower(summary->>'dataset') = 'sector_data'
                   AND lower(COALESCE(summary->>'mode', '')) = 'incremental'
                   AND (
                       (
                           status IN ('queued', 'pending', 'running')
                           AND COALESCE(started_at, created_at) >= NOW() - INTERVAL '120 minutes'
                       )
                       OR
                       (
                           status = 'success'
                           AND created_at >= NOW() - INTERVAL '300 seconds'
                       )
                   )
                 ORDER BY created_at DESC
                 LIMIT 1
                """,
            )
            go_audit_indexes = _explain_index_names(
                cur,
                """
                SELECT job_id, summary
                  FROM market.ingestion_jobs
                 WHERE status = 'success'
                   AND finished_at >= NOW() - INTERVAL '3 days'
                   AND summary->>'via' = 'go_init'
                 ORDER BY finished_at DESC
                 LIMIT 50
                """,
            )

        assert "ix_ingestion_jobs_stale_running_started_at" in running_indexes
        assert "ix_ingestion_jobs_stale_queued_created_at" in queued_indexes
        assert "ix_ingestion_jobs_recent_dataset_mode_created_at" in recent_indexes
        assert "ix_ingestion_jobs_go_init_success_finished_at" in go_audit_indexes
    finally:
        conn.close()


@pytest.fixture
def completion_owner(tmp_path, monkeypatch):
    monkeypatch.setattr(scheduler_module, "DEFAULT_TEST_OUTPUT_DIR", tmp_path)
    scheduler = scheduler_module.TDXScheduler()
    state = {
        "rows": [
            {
                "dataset": "sector_data",
                "trade_date": dt.date(2026, 10, 14),
                "refreshed_at": dt.datetime(2026, 10, 14, 12, tzinfo=dt.timezone.utc),
                "status": "success",
                "row_count": 131,
            }
        ],
        "queries": [],
    }

    def fetch(sql, params=()):
        state["queries"].append((sql, params))
        return list(state["rows"])

    monkeypatch.setattr(scheduler, "_fetchall", fetch)
    yield scheduler, state
    scheduler.shutdown()


async def _settle_completion(scheduler):
    pending = [entry.future for entry in scheduler._completion_callbacks.values() if entry.future is not None]
    if pending:
        await asyncio.gather(*(asyncio.wrap_future(future) for future in pending), return_exceptions=True)


def test_completion_change_dispatches_once_and_explicit_request_recovers(completion_owner):
    scheduler, state = completion_owner

    async def scenario():
        calls = []

        async def callback():
            calls.append(get_ident())

        scheduler.register_completion_callback("hmm", datasets=("sector_data", "sw_daily"), callback=callback)
        await asyncio.to_thread(scheduler._dispatch_completion_callbacks)
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert calls == [get_ident()]
        assert state["queries"][0][1][0] == ["sector_data", "sw_daily"]
        assert "dataset_date_refresh_audit" in state["queries"][0][0]

        state["rows"][0] = {**state["rows"][0], "refreshed_at": dt.datetime(2026, 10, 14, 13, tzinfo=dt.timezone.utc)}
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 2
        assert scheduler.request_completion_check("hmm") is True
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        assert len(calls) == 3

    asyncio.run(scenario())


def test_historical_revision_wakes_callback_without_advancing_latest_day(completion_owner):
    scheduler, state = completion_owner
    async def scenario():
        calls = []
        async def callback():
            calls.append(1)
        scheduler.register_completion_callback("old-repair", datasets=("sector_data",), callback=callback)
        state["rows"][0]["integrity_watermark"] = "old-date-R1"
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 1
        latest = state["rows"][0]["trade_date"]
        state["rows"][0]["integrity_watermark"] = "old-date-R2"
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 2 and state["rows"][0]["trade_date"] == latest
        assert "data_source='canonical_db'" in state["queries"][0][0]
    asyncio.run(scenario())


def test_single_flight_preserves_watermark_and_requests_arriving_in_flight(completion_owner):
    scheduler, state = completion_owner

    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def callback():
            calls.append(1)
            started.set()
            await release.wait()

        scheduler.register_completion_callback("hmm", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        await asyncio.wait_for(started.wait(), timeout=2)
        state["rows"][0] = {**state["rows"][0], "row_count": 132}
        scheduler.request_completion_check("hmm")
        for _ in range(3):
            scheduler._dispatch_completion_callbacks()
        assert len(calls) == 1
        release.set()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 2

    asyncio.run(scenario())


def test_restart_catchup_without_audit_does_not_certify_data_ready(completion_owner):
    scheduler, state = completion_owner
    state["rows"] = []

    async def scenario():
        calls = []

        async def callback():
            calls.append("consumer_checks_authority")

        scheduler.register_completion_callback("hmm", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert calls == ["consumer_checks_authority"]

    asyncio.run(scenario())


def test_failure_isolated_and_not_consumed_then_retried_on_existing_refresh(completion_owner, caplog):
    scheduler, _ = completion_owner

    async def scenario():
        calls = []

        async def callback():
            calls.append(1)
            return len(calls) > 1

        scheduler.register_completion_callback("hmm", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 2

    asyncio.run(scenario())


def test_failed_audit_query_does_not_block_other_callbacks(completion_owner, monkeypatch, caplog):
    scheduler, state = completion_owner
    original = scheduler._fetchall

    def fetch(sql, params=()):
        if params[0] == ["sw_daily"]:
            raise RuntimeError("audit temporarily unavailable")
        return original(sql, params)

    monkeypatch.setattr(scheduler, "_fetchall", fetch)

    async def scenario():
        calls = []

        async def callback():
            calls.append(1)

        scheduler.register_completion_callback("broken", datasets=("sw_daily",), callback=callback)
        scheduler.register_completion_callback("healthy", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        assert calls == [1]
        assert "broken" in caplog.text

    asyncio.run(scenario())


def test_callback_exception_is_visible_and_retried_without_blocking_owner(completion_owner, caplog):
    scheduler, _ = completion_owner

    async def scenario():
        calls = []

        async def callback():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("consumer temporarily unavailable")

        scheduler.register_completion_callback("hmm", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert "consumer temporarily unavailable" in caplog.text
        scheduler._dispatch_completion_callbacks()
        await _settle_completion(scheduler)
        scheduler._dispatch_completion_callbacks()
        assert len(calls) == 2

    asyncio.run(scenario())


def test_unregistration_prevents_queued_callback_and_does_not_change_schedules(completion_owner):
    scheduler, _ = completion_owner

    async def scenario():
        calls = []

        async def callback():
            calls.append(1)

        scheduled = scheduler._scheduler.every().day.at("20:00").do(lambda: None)
        original_executor = scheduler._executor
        scheduler.register_completion_callback("hmm", datasets=("sector_data",), callback=callback)
        scheduler._dispatch_completion_callbacks()
        pending = scheduler._completion_callbacks["hmm"].future
        status = scheduler.completion_callback_status("hmm")
        assert status == {
            "registered": True,
            "owner_running": False,
            "loop_running": True,
            "in_flight": True,
            "datasets": ["sector_data"],
        }
        assert scheduler.unregister_completion_callback("hmm") is True
        await asyncio.wrap_future(pending)
        scheduler._dispatch_completion_callbacks()
        assert not calls
        assert scheduler._scheduler.jobs == [scheduled]
        assert scheduler._executor is original_executor
        assert scheduler.request_completion_check("hmm") is False
        assert scheduler.completion_callback_status("hmm")["registered"] is False

    asyncio.run(scenario())


def test_refresh_schedules_uses_shared_dispatch_after_existing_work(completion_owner, monkeypatch):
    scheduler, _ = completion_owner
    order = []
    for name in (
        "_reconcile_stale_running_ingestion_jobs",
        "_reconcile_stale_queued_ingestion_jobs",
        "_reconcile_recovered_final_targets",
        "_reconcile_go_job_refresh_audit",
        "_reconcile_due_data_sync_targets",
    ):
        monkeypatch.setattr(scheduler, name, lambda name=name: order.append(name))
    monkeypatch.setattr(scheduler, "_fetchall", lambda *_: [])
    monkeypatch.setattr(scheduler, "_update_jobs", lambda *_: order.append("existing_jobs"))
    monkeypatch.setattr(scheduler, "_dispatch_completion_callbacks", lambda: order.append("completion_dispatch"))
    scheduler.refresh_schedules()
    assert order[-2:] == ["_reconcile_due_data_sync_targets", "completion_dispatch"]
    assert "existing_jobs" in order
# Complete-day cursor regression uses the existing scheduled-sync CI lane.
COMMITTED_DAY = dt.date(2026, 10, 23)
NEXT_COMMITTED_DAY = dt.date(2026, 10, 26)
COMMITTED_PROOF = {
    'status': 'success', 'quality_status': 'ok', 'row_count': 480,
    'data_max_at': dt.datetime(2026, 10, 23, 15, tzinfo=dt.timezone(dt.timedelta(hours=8))),
    'metadata': {'audit_from_target_table': True, 'table': 'market.kline_minute_raw',
                 'raw_date_completeness': {'expected_symbols': 2, 'incomplete_symbols': 0}},
}


def _committed_cursor_scheduler(proof, latest=NEXT_COMMITTED_DAY):
    obj = TDXScheduler.__new__(TDXScheduler)
    obj._minute_replay_start = lambda: COMMITTED_DAY
    obj._next_trading_day = lambda day: NEXT_COMMITTED_DAY
    obj._latest_completed_trading_day = lambda: latest
    queries = []

    def fetch(sql, params=()):
        queries.append((sql, params))
        if 'data_stats_config' in sql:
            return [{'table_name': 'market.kline_minute_raw', 'date_column': 'trade_time', 'extra_info': {}}]
        assert 'dataset_date_refresh_audit' in sql
        assert 'ORDER BY refreshed_at DESC' in sql
        assert 'LIMIT 1' in sql
        assert params == (COMMITTED_DAY,)
        return [proof] if proof is not None else []

    obj._fetchall = fetch
    return obj, queries


def test_complete_physical_day_advances_to_new_date():
    obj, _ = _committed_cursor_scheduler(deepcopy(COMMITTED_PROOF))
    assert obj._compute_auto_range('kline_minute_raw') == (NEXT_COMMITTED_DAY, NEXT_COMMITTED_DAY)


@pytest.mark.parametrize('mutation', [
    {'status': 'failed'}, {'quality_status': 'low_coverage'}, {'row_count': 479},
    {'data_max_at': dt.datetime(2026, 10, 23, 14, 59)},
    {'data_max_at': dt.datetime(2026, 10, 22, 15)},
    {'metadata': {}}, {'metadata': {'audit_from_target_table': 'true'}},
    {'metadata': {'audit_from_target_table': True, 'table': 'market.kline_minute_raw',
                  'raw_date_completeness': {'expected_symbols': 2, 'incomplete_symbols': 1}}},
])
def test_legacy_partial_or_latest_failed_receipt_cannot_skip_day(mutation):
    proof = {**deepcopy(COMMITTED_PROOF), **mutation}
    obj, _ = _committed_cursor_scheduler(proof)
    assert obj._compute_auto_range('kline_minute_raw') == (COMMITTED_DAY, NEXT_COMMITTED_DAY)


def test_absent_proof_replays_and_complete_current_day_is_noop():
    obj, _ = _committed_cursor_scheduler(None)
    assert obj._compute_auto_range('kline_minute_raw') == (COMMITTED_DAY, NEXT_COMMITTED_DAY)
    obj, _ = _committed_cursor_scheduler(deepcopy(COMMITTED_PROOF), latest=COMMITTED_DAY)
    assert obj._compute_auto_range('kline_minute_raw') == (None, None)


@pytest.mark.parametrize('explicit', [False, True])
def test_dispatch_uses_proven_cursor_but_explicit_repair_preserves_exact_window(monkeypatch, explicit):
    obj, _ = _committed_cursor_scheduler(deepcopy(COMMITTED_PROOF))
    posted, logs = [], []
    obj._execute = lambda *_: None
    obj._log_ingestion_run = lambda *args, **kwargs: logs.append(args)
    obj._go_provider_codes = lambda *_a, **_kw: ['000001.SZ']
    obj._record_refresh_audit_from_table_range = lambda **_kw: True
    monkeypatch.setattr(scheduler_module.time, 'sleep', lambda *_: None)
    monkeypatch.setattr(scheduler_module.requests, 'post', lambda _url, **kw: posted.append(kw['json']) or SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {'code': 0, 'data': {'task_id': str(uuid.uuid4())}}))
    monkeypatch.setattr(scheduler_module.requests, 'get', lambda *_a, **_kw: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: {'code': 0, 'data': {'status': 'done'}}))
    options = {'start_date': str(COMMITTED_DAY), 'end_date': str(NEXT_COMMITTED_DAY)} if explicit else {}
    obj._run_go_incremental(uuid.uuid4(), None, 'kline_minute_raw', 'unit', options)
    assert len(posted) == 1
    assert posted[0]['start_time'][:10] == str(COMMITTED_DAY if explicit else NEXT_COMMITTED_DAY)
    assert posted[0]['end_time'] == str(NEXT_COMMITTED_DAY)
    assert not any(r[4] == 'failed' for r in logs)


def test_completed_current_day_noop_does_not_submit_go_or_fake_new_source_job(monkeypatch):
    obj, _ = _committed_cursor_scheduler(deepcopy(COMMITTED_PROOF), latest=COMMITTED_DAY)
    logs, updates = [], []
    obj._execute = lambda *args: updates.append(args)
    obj._log_ingestion_run = lambda *args, **_kw: logs.append(args)
    monkeypatch.setattr(scheduler_module.requests, 'post', lambda *_a, **_kw: pytest.fail('complete day must not be re-ingested'))
    obj._run_go_incremental(uuid.uuid4(), None, 'kline_minute_raw', 'unit', {'job_id': str(uuid.uuid4())})
    assert logs[-1][4] == 'success'
    assert logs[-1][5]['already_complete'] is True
    assert not any('INSERT' in sql for sql, _ in updates)
