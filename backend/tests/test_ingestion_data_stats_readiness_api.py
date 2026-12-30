import datetime as dt

import pytest

from backend.routers import ingestion


def test_stats_observation_time_for_event_and_undated_reference(monkeypatch):
    observed = dt.datetime(2026, 12, 16, 23, tzinfo=dt.timezone.utc)
    cached = observed + dt.timedelta(minutes=1)
    snapshots = [
        {"data_kind": "stock_basic", "max_date": "2026-12-08", "stats_date_column": "list_date"},
        {"data_kind": "sw_index_classify", "max_date": None, "stats_date_column": None},
        {"data_kind": "daily_basic", "max_date": "2026-12-15", "stats_date_column": "trade_date"},
    ]
    for item in snapshots:
        item.update(audit_ready_date="2026-12-16", audit_refreshed_at=observed, stat_generated_at=cached)
    monkeypatch.setattr(ingestion, "_fetchall", lambda sql: snapshots if "WITH latest_audit" in sql else [])
    rows = ingestion.list_data_stats()["items"]
    assert [item["cache_state"] for item in rows] == ["fresh", "fresh", "stale"]
    assert rows[0]["stats_max_date"] == "2026-12-08" and rows[1]["stats_max_date"] is None


def test_nightly_stats_refresh_isolates_failures_and_preserves_pending_partition(monkeypatch):
    configs = [
        {"data_kind": "daily_basic", "date_column": "trade_date"},
        {"data_kind": "kline_minute_raw", "date_column": "trade_time"},
        {"data_kind": "stock_basic", "date_column": "list_date"},
    ]
    monkeypatch.setattr(ingestion, "_fetchall", lambda sql: configs)

    def refresh_partition(config):
        if config["data_kind"] == "kline_minute_raw":
            raise TimeoutError
        return False

    monkeypatch.setattr(ingestion, "_refresh_data_stats_partition", refresh_partition)
    monkeypatch.setattr(ingestion, "_refresh_one_data_stats", lambda cfg, **kwargs: None)
    assert ingestion.refresh_stale_data_stats() == {
        "refreshed": ["stock_basic"], "pending": ["daily_basic"], "failed": ["kline_minute_raw"],
    }


def test_data_stats_overlays_audit_readiness_and_cache_state(monkeypatch):
    calls = []

    def _fake_fetchall(sql, params=()):
        calls.append(sql)
        if "FROM market.data_stats ds" in sql:
            return [
                {
                    "data_kind": "cyq_perf",
                    "table_name": "market.cyq_perf",
                    "min_date": dt.date(2026, 5, 1),
                    "max_date": dt.date(2026, 5, 17),
                    "row_count": 100,
                    "table_bytes": 1,
                    "index_bytes": 1,
                    "last_updated_at": dt.datetime(2026, 5, 18, 23, 0, tzinfo=dt.timezone.utc),
                    "stat_generated_at": dt.datetime(2026, 5, 18, 23, 0, tzinfo=dt.timezone.utc),
                    "extra_info": {"desc": "Tushare cyq_perf"},
                    "audit_ready_date": dt.date(2026, 5, 18),
                    "audit_row_count": 5000,
                    "audit_refreshed_at": dt.datetime(2026, 5, 18, 23, 20, tzinfo=dt.timezone.utc),
                    "audit_quality_status": "ok",
                }
            ]
        if "FROM market.data_sync_targets" in sql:
            return [
                {
                    "dataset": "cyq_perf",
                    "target_date": dt.date(2026, 5, 18),
                    "sync_status": "retry",
                    "failure_category": "audit_success_stats_stale",
                    "next_retry_at": dt.datetime(2026, 5, 19, 0, 0, tzinfo=dt.timezone.utc),
                    "final_deadline_at": dt.datetime(2026, 5, 19, 1, 0, tzinfo=dt.timezone.utc),
                    "target_updated_at": dt.datetime(2026, 5, 18, 23, 30, tzinfo=dt.timezone.utc),
                }
            ]
        return []

    monkeypatch.setattr(ingestion, "_fetchall", _fake_fetchall)

    response = ingestion.list_data_stats()

    item = response["items"][0]
    assert item["data_kind"] == "cyq_perf"
    assert item["ready_date"] == "2026-05-18"
    assert item["audit_ready_date"] == "2026-05-18"
    assert item["stats_max_date"] == "2026-05-17"
    assert item["physical_max_date"] is None
    assert item["physical_max_date_source"] == "not_probed"
    assert item["stats_date_source"] == "data_stats_cache"
    assert item["readiness_status"] == "audit_success"
    assert item["cache_state"] == "stale"
    assert item["readiness_source"] == "dataset_date_refresh_audit"
    assert item["operator_action_required"] is False
    assert item["sync_status"] == "retry"
    assert item["next_retry_at"].startswith("2026-05-19T00:00:00")


def test_data_stats_marks_final_target_as_operator_action_required(monkeypatch):
    def _fake_fetchall(sql, params=()):
        if "FROM market.data_stats ds" in sql:
            return [
                {
                    "data_kind": "cyq_perf",
                    "table_name": "market.cyq_perf",
                    "min_date": dt.date(2026, 5, 1),
                    "max_date": dt.date(2026, 5, 18),
                    "row_count": 100,
                    "table_bytes": 1,
                    "index_bytes": 1,
                    "last_updated_at": None,
                    "stat_generated_at": None,
                    "extra_info": {},
                    "audit_ready_date": dt.date(2026, 5, 18),
                    "audit_row_count": 100,
                    "audit_refreshed_at": None,
                    "audit_quality_status": "ok",
                }
            ]
        if "FROM market.data_sync_targets" in sql:
            return [
                {
                    "dataset": "cyq_perf",
                    "target_date": dt.date(2026, 5, 19),
                    "sync_status": "final_blocked",
                    "failure_category": "provider_unavailable",
                    "next_retry_at": None,
                    "final_deadline_at": None,
                    "target_updated_at": None,
                }
            ]
        return []

    monkeypatch.setattr(ingestion, "_fetchall", _fake_fetchall)

    item = ingestion.list_data_stats()["items"][0]

    assert item["cache_state"] == "fresh"
    assert item["operator_action_required"] is True
    assert item["sync_target_date"] == "2026-05-19"


def test_data_stats_marks_provider_contract_failure_as_operator_action_required(monkeypatch):
    def _fake_fetchall(sql, params=()):
        if "FROM market.data_stats ds" in sql:
            return [
                {
                    "data_kind": "cyq_perf",
                    "table_name": "market.cyq_perf",
                    "min_date": dt.date(2026, 5, 1),
                    "max_date": dt.date(2026, 5, 18),
                    "row_count": 100,
                    "table_bytes": 1,
                    "index_bytes": 1,
                    "last_updated_at": None,
                    "stat_generated_at": None,
                    "extra_info": {},
                    "audit_ready_date": dt.date(2026, 5, 18),
                    "audit_row_count": 100,
                    "audit_refreshed_at": None,
                    "audit_quality_status": "ok",
                }
            ]
        if "FROM market.data_sync_targets" in sql:
            return [
                {
                    "dataset": "cyq_perf",
                    "target_date": dt.date(2026, 5, 19),
                    "sync_status": "retry",
                    "failure_category": "provider_contract_error",
                    "next_retry_at": None,
                    "final_deadline_at": None,
                    "target_updated_at": None,
                }
            ]
        return []

    monkeypatch.setattr(ingestion, "_fetchall", _fake_fetchall)

    item = ingestion.list_data_stats()["items"][0]

    assert item["sync_status"] == "retry"
    assert item["failure_category"] == "provider_contract_error"
    assert item["operator_action_required"] is True


def test_preset_stats_physical_fallback_is_display_only(monkeypatch):
    monkeypatch.setattr(ingestion, "_DAILY_PRESETS", [("cyq_perf", "incremental")])

    def _fake_fetchone(sql, params=()):
        if "FROM market.data_stats_config" in sql:
            return {"table_name": "market.cyq_perf", "date_column": "trade_date"}
        if "FROM market.dataset_date_refresh_audit" in sql:
            return None
        return None

    class _Cursor:
        description = [("max",)]

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params=()):
            return None

        def fetchone(self):
            return (dt.date(2026, 5, 18),)

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def cursor(self):
            return _Cursor()

    monkeypatch.setattr(ingestion, "_fetchone", _fake_fetchone)
    monkeypatch.setattr(ingestion, "get_conn", lambda: _Conn())

    item = ingestion.get_preset_stats()["items"][0]

    assert item["current_max_date"] is None
    assert item["ready_date"] is None
    assert item["physical_max_date"] == "2026-05-18"
    assert item["stats_source"] == "physical_fallback_display_only"
    assert item["readiness_source"] == "dataset_date_refresh_audit"
    assert item["audit_missing"] is True


def test_auto_range_with_audit_cursor_requires_reconcile_when_audit_missing(monkeypatch):
    def _fake_fetchall(sql, params=()):
        if "FROM market.data_stats_config" in sql:
            return [
                {
                    "data_kind": "cyq_perf",
                    "table_name": "market.cyq_perf",
                    "date_column": "trade_date",
                    "extra_info": {"cursor_source": "refresh_audit"},
                }
            ]
        if "FROM market.dataset_date_refresh_audit" in sql:
            return [{"mx": None}]
        return []

    class _Cursor:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params=()):
            return None

        def fetchone(self):
            return (dt.date(2026, 5, 18),)

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def cursor(self):
            return _Cursor()

    monkeypatch.setattr(ingestion, "_fetchall", _fake_fetchall)
    monkeypatch.setattr(ingestion, "get_conn", lambda: _Conn())

    response = ingestion.get_ingestion_auto_range("cyq_perf")

    assert response["start_date"] is None
    assert response["current_max_date"] is None
    assert response["data_max_date"] == "2026-05-18"
    assert response["cursor_source"] == "refresh_audit_missing"
    assert response["readiness_source"] == "dataset_date_refresh_audit"
    assert response["audit_missing"] is True
    assert response["needs_reconcile"] is True
    assert response["up_to_date"] is False



@pytest.mark.parametrize("updated_column", ["trade_time", "received_at", ""])
def test_refresh_data_stats_uses_recent_window_for_minute_table(monkeypatch, updated_column):
    executed: list[tuple[str, tuple]] = []

    class _Cursor:
        description = None

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params=()):
            normalized = " ".join(sql.split())
            executed.append((normalized, params))
            if "SET statement_timeout" in sql:
                self._row = None
            elif "FROM market.data_stats_config" in sql:
                self.description = [
                    ("data_kind",),
                    ("table_name",),
                    ("date_column",),
                    ("updated_column",),
                    ("extra_info",),
                ]
                self._rows = [
                    (
                        "kline_minute_raw",
                        "market.kline_minute_raw",
                        "trade_time",
                        updated_column,
                        {"desc": "minute raw"},
                    )
                ]
            elif "COUNT(*)" in sql and "market" in sql and "kline_minute_raw" in sql:
                self.description = [("count",), ("min",), ("max",)]
                self._row = (123, dt.date(2026, 4, 2), dt.date(2026, 7, 1),
                             dt.datetime(2026, 7, 1, 15, 0, tzinfo=dt.timezone.utc) if updated_column else None)
            elif "MAX(" in sql and "market" in sql and "kline_minute_raw" in sql:
                self.description = [("max",)]
                self._row = (dt.datetime(2026, 7, 1, 15, 0, tzinfo=dt.timezone.utc),)
            elif "pg_total_relation_size" in sql:
                self.description = [("table_bytes",), ("index_bytes",)]
                self._row = (1000, 200)
            elif "INSERT INTO market.data_stats" in sql:
                self.description = None
                self._row = None
            else:
                raise AssertionError(f"unexpected SQL: {sql}")

        def fetchall(self):
            return self._rows

        def fetchone(self):
            return self._row

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def cursor(self):
            return _Cursor()

    monkeypatch.setattr(ingestion, "get_conn", lambda: _Conn())

    response = ingestion.refresh_data_stats()

    assert response["success"] is True
    assert response["items"][0]["stats_scope"] == "recent_window"
    count_sql, count_params = next((sql, params) for sql, params in executed if "COUNT(*)" in sql)
    assert "WHERE \"trade_time\" >= CURRENT_DATE - (%s::text)::interval" in count_sql
    assert count_params == ("3 months",)
    minute_scans = [sql for sql, _params in executed if "FROM \"market\".\"kline_minute_raw\"" in sql]
    assert minute_scans
    assert len(minute_scans) == 1
    assert (f'MAX("{updated_column}") AS last_updated_at' if updated_column
            else 'NULL::timestamptz AS last_updated_at') in count_sql
    assert all("WHERE \"trade_time\" >= CURRENT_DATE - (%s::text)::interval" in sql for sql in minute_scans)
    insert_sql, insert_params = next((sql, params) for sql, params in executed if "INSERT INTO market.data_stats" in sql)
    assert insert_params[0] == "kline_minute_raw"
    assert insert_params[7] == (dt.datetime(2026, 7, 1, 15, 0, tzinfo=dt.timezone.utc)
                                if updated_column else None)
    assert '"stats_scope": "recent_window"' in insert_params[-1]
    assert '"window_months": 3' in insert_params[-1]
    assert '"full_history_count": false' in insert_params[-1]
    size_sql, size_params = next((sql, params) for sql, params in executed if "pg_total_relation_size" in sql)
    assert "hypertable_detailed_size" in size_sql
    assert "total_bytes" in size_sql
    assert size_params == ("market.kline_minute_raw",)


def test_minute_gap_presence_is_bounded_in_exchange_timezone():
    sql, params = ingestion._data_gap_presence_query(
        "kline_minute_raw", "market.kline_minute_raw", "trade_time",
        dt.date(2026, 10, 8), dt.date(2026, 10, 19),
    )
    assert '"trade_time"::date' not in sql
    assert '"trade_time" >= (cal_date::timestamp AT TIME ZONE \'Asia/Shanghai\')' in sql
    assert '"trade_time" < ((cal_date + 1)::timestamp AT TIME ZONE \'Asia/Shanghai\')' in sql
    assert params == (dt.date(2026, 10, 8), dt.date(2026, 10, 19),
                      dt.date(2026, 10, 8), dt.date(2026, 10, 20))


def test_daily_gap_presence_preserves_date_semantics():
    sql, params = ingestion._data_gap_presence_query(
        "kline_daily_raw", "market.kline_daily_raw", "trade_date",
        dt.date(2026, 10, 8), dt.date(2026, 10, 19),
    )
    assert '"trade_date"::date = cal_date' in sql
    assert params == (dt.date(2026, 10, 8), dt.date(2026, 10, 19))


@pytest.mark.parametrize("table,column", [
    ("market.kline_minute_raw", "created_at"),
    ("market.kline_minute_raw; SELECT 1", "trade_time"),
    ("market.kline_minute_raw", 'trade_time" OR TRUE'),
])
def test_minute_gap_presence_rejects_invalid_configuration(table, column):
    with pytest.raises(ValueError):
        ingestion._data_gap_presence_query(
            "kline_minute_raw", table, column, dt.date(2026, 10, 8), dt.date(2026, 10, 19),
        )


def test_refresh_data_stats_isolates_per_dataset_failure(monkeypatch):
    """BUG-960: one failing dataset must not abort the remaining datasets."""
    executed: list[tuple[str, tuple]] = []

    class _Cursor:
        description = None

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params=()):
            normalized = " ".join(sql.split())
            executed.append((normalized, params))
            if "SET statement_timeout" in sql:
                self._row = None
            elif "FROM market.data_stats_config" in sql:
                self.description = [
                    ("data_kind",),
                    ("table_name",),
                    ("date_column",),
                    ("updated_column",),
                    ("extra_info",),
                ]
                self._rows = [
                    ("aaa_broken", "market.aaa_broken", "trade_date", "", {}),
                    ("zzz_ok", "market.zzz_ok", "trade_date", "", {}),
                ]
            elif "FROM \"market\".\"aaa_broken\"" in sql or "FROM market.aaa_broken" in sql:
                raise RuntimeError("canceling statement due to statement timeout")
            elif "COUNT(*)" in sql and "zzz_ok" in sql:
                self.description = [("count",), ("min",), ("max",)]
                self._row = (7, dt.date(2026, 6, 1), dt.date(2026, 7, 1))
            elif "pg_total_relation_size" in sql:
                self.description = [("table_bytes",), ("index_bytes",)]
                self._row = (1000, 200)
            elif "INSERT INTO market.data_stats" in sql:
                self.description = None
                self._row = None
            else:
                raise AssertionError(f"unexpected SQL: {sql}")

        def fetchall(self):
            return self._rows

        def fetchone(self):
            return self._row

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def cursor(self):
            return _Cursor()

    monkeypatch.setattr(ingestion, "get_conn", lambda: _Conn())

    response = ingestion.refresh_data_stats()

    assert response["success"] is False
    assert response["items_refreshed"] == 1
    assert response["items_failed"] == 1
    assert [item["data_kind"] for item in response["items"]] == ["zzz_ok"]
    assert response["failures"][0]["data_kind"] == "aaa_broken"
    assert "statement timeout" in response["failures"][0]["error"]
    stats_inserts = [params for sql, params in executed if "INSERT INTO market.data_stats" in sql]
    # success upsert for zzz_ok + failure marker upsert for aaa_broken
    assert any(params[0] == "zzz_ok" for params in stats_inserts)
    failure_markers = [params for params in stats_inserts if params[0] == "aaa_broken"]
    assert failure_markers
    assert '"reason_code": "data_stats_refresh_failed"' in failure_markers[0][-1]


def test_list_data_stats_exposes_recent_window_scope_label(monkeypatch):
    def _fake_fetchall(sql, params=()):
        if "FROM market.data_stats ds" in sql:
            return [
                {
                    "data_kind": "kline_minute_raw",
                    "table_name": "market.kline_minute_raw",
                    "min_date": dt.date(2026, 4, 2),
                    "max_date": dt.date(2026, 7, 1),
                    "row_count": 123,
                    "table_bytes": 1,
                    "index_bytes": 1,
                    "last_updated_at": None,
                    "stat_generated_at": None,
                    "extra_info": {
                        "stats_scope": "recent_window",
                        "window_months": 3,
                        "full_history_count": False,
                    },
                    "audit_ready_date": dt.date(2026, 7, 1),
                    "audit_row_count": 1000,
                    "audit_refreshed_at": None,
                    "audit_quality_status": "ok",
                }
            ]
        if "FROM market.data_sync_targets" in sql:
            return []
        return []

    monkeypatch.setattr(ingestion, "_fetchall", _fake_fetchall)

    item = ingestion.list_data_stats()["items"][0]

    assert item["stats_scope"] == "recent_window"
    assert item["stats_window_months"] == 3
    assert item["full_history_count"] is False
    assert "3" in item["stats_scope_label"]
    assert item["stats_scope_label"]


class _ResultCursor:
    """Each execute exposes a new, ordered DB-API result set."""

    def __init__(self, results):
        self.results = iter(results)
        self.queries = []
        self.description_reads = 0

    def execute(self, sql, params=()):
        self.queries.append((sql, params))
        if not sql.startswith("SET "):
            self.columns, self.rows = next(self.results)

    @property
    def description(self):
        self.description_reads += 1
        return [(name,) for name in self.columns]

    def fetchall(self):
        return self.rows

    def cursor(self):
        from contextlib import nullcontext
        return nullcontext(self)


def _use_results(monkeypatch, results):
    from contextlib import nullcontext
    cursor = _ResultCursor(results)
    monkeypatch.setattr(ingestion, "get_conn", lambda: nullcontext(cursor))
    return cursor


@pytest.mark.parametrize("rows", [[], [(1,), (2, None, 4), (3, 5, 6, 7)]])
def test_fetchall_preserves_zip_truncation_and_last_duplicate_column(monkeypatch, rows):
    columns = ["a", "b", "a"]
    cursor = _use_results(monkeypatch, [(columns, rows)])
    assert ingestion._fetchall("SELECT ...") == [dict(zip(columns, row)) for row in rows]
    assert cursor.description_reads == len(cursor.queries) == 1


@pytest.mark.parametrize(("summary", "progress", "total", "done", "success", "failed"), [
    ({}, 0, 0, 0, 0, 0),
    ({"stats": {"total_codes": 3, "success_codes": 1}, "failed_codes": 1, "total_days": 8}, 66, 3, 2, 1, 1),
    ({"total_days": 2, "done_days": 3}, 100, 2, 3, 0, 0),
    ({"counters": {"total": 5, "done": 1, "success": None}, "progress": "32.9"}, 32, 5, 1, None, 0),
    ({"counters": {"total": 4, "done": 3, "progress": "bad"}}, 75, 4, 3, 0, 0),
    ({"counters": {"total": "bad", "done": 3}}, 0, "bad", 3, 0, 0),
    ({"counters": {"total": 1, "progress": 0}, "progress": 99}, 0, 1, 0, 0, 0),
])
def test_job_views_preserve_summary_priority_and_distinct_fallbacks(
    monkeypatch, summary, progress, total, done, success, failed,
):
    from uuid import UUID
    jid, missing = UUID(int=1), UUID(int=2)
    summary = dict(summary, rows=9, datasets=["kline_daily_raw"], start="2026-09-01", date="2026-09-30")
    jobs = (["job_id", "job_type", "created_at", "summary"], [(jid, "full", dt.datetime(2026, 9, 1), summary)])
    single = _use_results(monkeypatch, [jobs, ([], []), (["message"], [(None,), ("ok",)]), ([], [])])
    result = ingestion._job_status(jid)
    assert len(single.queries) == 4
    expected = {
        "job_id": str(jid), "job_type": "full", "status": None, "summary": summary,
        "created_at": "2026-09-01T00:00:00+00:00", "started_at": None, "finished_at": None,
        "progress": progress, "logs": ["ok"], "error_samples": [],
        "counters": {"total": total, "done": done, "running": 0, "pending": 0, "failed": failed,
                     "success": success, "inserted_rows": 9, "success_codes": success or 0},
        "meta": {"dataset": "kline_daily_raw", "mode": "init", "type": "full", "source": "tdx_api",
                 "start_date": "2026-09-01", "end_date": "2026-09-30", "exchanges": None,
                 "freq_minutes": None, "symbols_scope": None},
    }
    assert result == expected
    batch = _use_results(monkeypatch, [
        jobs, ([], []), ([], []), (["jid", "message"], [(str(jid), None), (str(jid), "ok")]), ([], []),
    ])
    assert ingestion._batch_job_statuses([]) == []
    expected = {**expected, "logs": ["None", "ok"], "counters": {**expected["counters"], "inserted_rows": 0}}
    ids = [missing, jid, jid]
    assert ingestion._batch_job_statuses(ids) == [expected, expected]
    assert len(batch.queries) == batch.description_reads == 5
    assert all(params == tuple(map(str, ids)) for _, params in batch.queries)


def test_batch_progress_keeps_request_and_log_order_with_active_tasks(monkeypatch):
    from uuid import UUID
    first, second = UUID(int=1), UUID(int=2)
    a, b = str(first), str(second)
    cursor = _use_results(monkeypatch, [
        (["job_id", "summary"], [(first, {"total_days": 99}), (second, {"rows": 15})]),
        (["jid", "status", "cnt"], [(a, "success", 2), (a, "queued", 1), (b, "running", 1)]),
        (["jid", "avg_progress"], [(a, 10), (b, "78.9")]),
        (["jid", "message"], [(a, "latest"), (b, "active"), (a, "older")]),
        (["jid", "run_id", "ts_code", "message", "detail"], [(b, 2, "A", "bad", None)]),
    ])
    items = ingestion._batch_job_statuses([second, first, second])
    assert [(item["job_id"], item["progress"]) for item in items] == [(b, 78), (a, 66), (b, 78)]
    assert items[0]["counters"]["running"] == items[1]["counters"]["pending"] == 1
    assert items[0]["error_samples"] == [{"run_id": "2", "ts_code": "A", "message": "bad", "detail": None}]
    assert items[1]["logs"] == ["latest", "older"]
    assert len(cursor.queries) == 5


def test_job_status_missing_and_invalid_totals_keep_failure_contract(monkeypatch):
    from uuid import UUID
    jid = UUID(int=1)
    _use_results(monkeypatch, [([], [])])
    with pytest.raises(ingestion.HTTPException) as missing:
        ingestion._job_status(jid)
    assert (missing.value.status_code, missing.value.detail) == (404, "Job not found")
    _use_results(monkeypatch, [(["summary"], [({"total_codes": "bad"},)]), ([], [])])
    with pytest.raises(ValueError, match="invalid literal"):
        ingestion._job_status(jid)


@pytest.mark.parametrize("covered", [[], [1, 4], [4, 1, 1], [1, 2, 3, 4]])
def test_gap_rows_keep_calendar_order_and_read_metadata_once(monkeypatch, covered):
    days = [dt.date(2026, 9, day) for day in (1, 2, 3, 4)]
    rows = [(None, days[i - 1]) for i in covered]
    cursor = _use_results(monkeypatch, [
        (["table_name", "date_column"], [("market.example", "trade_date")]),
        (["cal_date"], [(d,) for d in days]), (["other", "d"], rows),
    ])
    actual = ingestion.get_data_gaps("example", str(days[0]), str(days[-1]), True)
    legacy = [dict(zip(["other", "d"], row)) for row in rows]
    missing = [d for d in days if d not in {r["d"] for r in legacy}]
    assert actual == {
        "data_kind": "example", "table_name": "market.example",
        "start_date": str(days[0]), "end_date": str(days[-1]), "total_trading_days": 4,
        "missing_days": len(missing), "covered_days": 4 - len(missing), "symbol_count": None,
        "missing_ranges": [{"start": str(missing[0]), "end": str(missing[-1]), "days": len(missing)}]
        if missing else [],
    }
    assert len(cursor.queries) == 4
    assert cursor.description_reads == 2 + bool(rows)


def test_gap_rows_keep_missing_date_column_error(monkeypatch):
    day = dt.date(2026, 9, 1)
    _use_results(monkeypatch, [
        (["table_name", "date_column"], [("market.example", "trade_date")]),
        (["cal_date"], [(day,)]), (["other"], [(day,)]),
    ])
    with pytest.raises(KeyError, match="'d'"):
        ingestion.get_data_gaps("example", str(day), str(day), True)
