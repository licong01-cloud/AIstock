import datetime as dt
import uuid
from dataclasses import replace
from types import SimpleNamespace

import pytest

import backend.services.tushare_sync_engine as sync_engine
import backend.services.event_signal.tushare_event_raw_sync as raw_sync_module
import backend.services.stock_universe_pit_service as pit_service
from backend.services.tushare_dataset_specs import (
    CYQ_PERF,
    BAK_BASIC,
    DATASET_REGISTRY,
    DIVIDEND,
    QueryMode,
    STOCK_ST_EVENTS,
    SUSPEND_D,
    SW_DAILY,
    SW_INDEX_MEMBER,
    TUSHARE_FORECAST_RAW,
)
from backend.services.tushare_sync_engine import (
    DividendSourceVersionConflict,
    TushareSyncEngine,
    _canonicalize_dividend_rows,
)


class _NoopTargetRepository:
    def upsert_target(self, record):
        return {"target_id": "test-target"}

    def record_attempt(self, record):
        return {"attempt_id": "test-attempt"}


@pytest.fixture(autouse=True)
def _isolate_sync_target_repository(monkeypatch):
    monkeypatch.setattr(sync_engine, "DataSyncTargetRepository", _NoopTargetRepository)


class _FakeCursor:
    def __init__(self, conn):
        self._conn = conn

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self._conn.executed.append((sql, params))

    def fetchone(self):
        return self._conn.fetchone_value

    @property
    def description(self):
        return []

    def fetchall(self):
        return []


class _FakeConn:
    def __init__(self):
        self.autocommit = True
        self.executed = []
        self.commits = 0
        self.rollbacks = 0
        self.fetchone_value = (0,)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return _FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class _PeriodCursor(_FakeCursor):
    def __init__(self, conn):
        super().__init__(conn)
        self._rows = []

    def execute(self, sql, params=None):
        super().execute(sql, params)
        if "GROUP BY" in sql and "market.tushare_forecast_raw" in sql:
            self._rows = [(dt.date(2024, 2, 1), 3)]
        else:
            self._rows = []

    def fetchall(self):
        return self._rows


class _PeriodConn(_FakeConn):
    def cursor(self):
        return _PeriodCursor(self)


@pytest.mark.parametrize("symbol,day,expected", [
    ("603616.SH", dt.date(2026, 1, 22), "ok"),
    ("000001.SZ", dt.date(2026, 9, 1), "low_coverage"),
])
def test_suspend_sync_preserves_mixed_events_and_records_authority(monkeypatch, symbol, day, expected):
    engine, conn = TushareSyncEngine(), _FakeConn()
    rows = [dict(ts_code=symbol, trade_date=day.strftime("%Y%m%d"), suspend_type=kind,
                 suspend_timing=None) for kind in ("S", "R")]
    writes, audits = [], []
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_args: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _conn, _spec, batch: writes.append(batch) or len(batch))
    monkeypatch.setattr(engine, "_update_progress", lambda *_args: None)
    monkeypatch.setattr(engine._refresh_audit, "record_success", lambda **kwargs: audits.append(kwargs))
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _seconds: None)
    engine._sync_by_date(conn, SUSPEND_D, day, day, uuid.uuid4())
    assert writes == [rows] and [row["suspend_type"] for row in rows] == ["S", "R"]
    assert audits[0]["quality_status"] == expected
    evidence = audits[0]["metadata"]["suspension_day_authority"]
    assert evidence["raw_events_modified"] is False
    assert evidence["unresolved_count"] == int(expected == "low_coverage")


def test_sync_by_date_replaces_suspend_d_date_even_when_tushare_returns_empty(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    trade_date = dt.date(2026, 4, 28)
    upserted = []

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: [])
    monkeypatch.setattr(engine, "_upsert_batch", lambda conn, spec, rows: upserted.append(rows) or 0)
    monkeypatch.setattr(engine, "_update_progress", lambda conn, job_id, result: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, SUSPEND_D, trade_date, trade_date, uuid.uuid4())

    assert result.failed_batches == 0
    assert conn.executed[0] == ("DELETE FROM market.suspend_d WHERE trade_date = %s RETURNING trade_date", (trade_date,))
    assert any("dataset_date_refresh_audit" in sql for sql, _params in conn.executed)
    assert upserted == [[]]
    assert conn.commits == 2  # date replacement plus atomic observation/validation target
    assert conn.rollbacks == 0
    assert conn.autocommit is True


def test_suspend_sync_excludes_bse_without_querying_a_bse_authority(monkeypatch):
    engine, conn = TushareSyncEngine(), _FakeConn()
    day = dt.date(2025, 9, 16)
    original = [dict(ts_code=code, trade_date=d.strftime("%Y%m%d"),
                     suspend_type="S", suspend_timing=None) for d in (day, day + dt.timedelta(days=1))
                     for code in ("831961.BJ", "920961.BJ", "000001.SZ")]
    calls, writes, audits = [], [], []
    def fetch(spec, params):
        calls.append(spec.tushare_api)
        return [
            row for row in original if row["trade_date"] == params["trade_date"]]
    monkeypatch.setattr(engine, "_fetch_from_tushare", fetch)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _c, _s, rows: writes.extend(rows) or len(rows))
    monkeypatch.setattr(engine, "_update_progress", lambda *_args: None)
    monkeypatch.setattr(engine._refresh_audit, "record_success", lambda **kwargs: audits.append(kwargs))
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _seconds: None)
    result = engine._sync_by_date(conn, SUSPEND_D, day, day + dt.timedelta(days=1), uuid.uuid4())
    assert result.failed_batches == 0 and calls == ["suspend_d", "suspend_d"]
    assert [r["ts_code"] for r in writes] == ["000001.SZ"] * 2
    assert all(r["suspend_type"] == "S" and r["suspend_timing"] is None for r in writes)
    assert len(original) == 6  # original provider rows stay untouched
    assert all('source_security_mapping' not in a['metadata'] for a in audits)


def test_sync_by_date_treats_empty_stock_st_events_as_valid_no_change(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    publish_date = dt.date(2026, 7, 13)

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: [])
    monkeypatch.setattr(engine, "_upsert_batch", lambda conn, spec, rows: 0)
    monkeypatch.setattr(engine, "_update_progress", lambda conn, job_id, result: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(
        conn,
        STOCK_ST_EVENTS,
        publish_date,
        publish_date,
        uuid.uuid4(),
    )

    assert result.failed_batches == 0
    assert result.success_batches == 1
    assert result.inserted_rows == 0
    assert conn.executed[0] == (
        "DELETE FROM market.stock_st_events WHERE pub_date = %s RETURNING pub_date",
        (publish_date,),
    )
    audit_params = next(
        params
        for sql, params in conn.executed
        if "dataset_date_refresh_audit" in sql
    )
    assert audit_params[4] == "success"
    assert audit_params[-2] == "empty_valid"


def test_sync_by_date_treats_empty_dividend_as_valid_complete_set(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    ex_date = dt.date(2026, 8, 12)

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: [])
    monkeypatch.setattr(engine, "_upsert_batch", lambda conn, spec, rows: 0)
    monkeypatch.setattr(engine, "_update_progress", lambda conn, job_id, result: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, DIVIDEND, ex_date, ex_date, uuid.uuid4())

    assert result.ok is True
    assert result.success_batches == 1
    assert result.inserted_rows == 0
    assert conn.executed[0] == (
        "DELETE FROM market.dividend WHERE ex_date = %s RETURNING ex_date",
        (ex_date,),
    )
    audit_params = next(
        params
        for sql, params in conn.executed
        if "dataset_date_refresh_audit" in sql
    )
    assert audit_params[4] == "success"
    assert audit_params[-2] == "empty_valid"


def _dividend_row(**overrides):
    row = {
        "ts_code": "872931.BJ",
        "end_date": "20231231",
        "ann_date": "20240426",
        "div_proc": "实施",
        "stk_div": 0.0,
        "stk_bo_rate": None,
        "stk_co_rate": None,
        "cash_div": 0.1,
        "cash_div_tax": 0.1,
        "record_date": "20240626",
        "ex_date": "20240627",
        "pay_date": "20240627",
        "div_listdate": None,
        "imp_ann_date": "20240620",
        "base_date": "20240626",
        "base_share": 9018.0,
    }
    row.update(overrides)
    return row


def test_dividend_equivalent_source_revisions_are_canonicalized_deterministically():
    rows = [
        _dividend_row(ts_code="872931.bj ", div_proc="实施 ", base_share=9018.0),
        _dividend_row(base_share=9393.0),
    ]

    canonical, removed = _canonicalize_dividend_rows(rows)

    assert removed == 1
    assert len(canonical) == 1
    assert canonical[0]["ts_code"] == "872931.BJ"
    assert canonical[0]["div_proc"] == "实施"
    assert canonical[0]["base_share"] == 9393.0


def test_dividend_same_source_identity_with_different_economics_fails_closed():
    rows = [
        _dividend_row(cash_div=0.1, cash_div_tax=0.1),
        _dividend_row(cash_div=0.2, cash_div_tax=0.2),
    ]

    with pytest.raises(DividendSourceVersionConflict) as caught:
        _canonicalize_dividend_rows(rows)

    assert caught.value.failure_category == "source_version_conflict"
    assert caught.value.context == {
        "scope": "primary_key",
        "ts_code": "872931.BJ",
        "end_date": "2023-12-31",
        "ann_date": "2024-04-26",
        "div_proc": "实施",
        "version_count": 2,
        "economic_action_count": 2,
    }


def test_dividend_later_timestamped_revision_supersedes_older_economics():
    rows = [
        _dividend_row(base_date="20231231", cash_div=0.1, cash_div_tax=0.1),
        _dividend_row(base_date="20240626", cash_div=0.2, cash_div_tax=0.2),
    ]

    canonical, removed = _canonicalize_dividend_rows(rows)

    assert removed == 1
    assert len(canonical) == 1
    assert canonical[0]["base_date"] == "20240626"
    assert canonical[0]["cash_div_tax"] == 0.2


def test_dividend_unimplemented_lifecycle_row_does_not_conflict_with_final_action():
    rows = [
        _dividend_row(),
        _dividend_row(
            ann_date="20240823",
            div_proc="预案",
            cash_div=0.0,
            cash_div_tax=0.93,
            imp_ann_date=None,
            base_date="20240823",
        ),
    ]

    canonical, removed = _canonicalize_dividend_rows(rows)

    assert removed == 0
    assert len(canonical) == 2


def test_dividend_distinct_actions_on_same_symbol_ex_date_are_preserved():
    rows = [
        _dividend_row(),
        _dividend_row(end_date="20240630", ann_date="20240701", cash_div_tax=0.2),
    ]

    canonical, removed = _canonicalize_dividend_rows(rows)

    assert removed == 0
    assert len(canonical) == 2


def test_sync_by_date_writes_one_canonical_dividend_revision_and_audits_count(monkeypatch):
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    conn = _FakeConn()
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    trade_date = dt.date(2024, 6, 27)
    written = []
    rows = [
        _dividend_row(ts_code="000001.SZ", div_proc="实施 ", base_share=9018.0),
        _dividend_row(ts_code="000001.SZ", base_share=9393.0),
    ]

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda _spec, _params: rows)
    monkeypatch.setattr(
        engine,
        "_replace_date_batch",
        lambda _conn, _spec, _date, fetched: written.extend(fetched) or len(fetched),
    )
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, DIVIDEND, trade_date, trade_date, uuid.uuid4())

    assert result.ok is True
    assert result.inserted_rows == 1
    assert result.canonicalized_source_revisions == 1
    assert len(written) == 1
    assert written[0]["div_proc"] == "实施"
    assert written[0]["base_share"] == 9393.0
    assert audit.success_calls[0]["metadata"]["canonicalized_source_revisions"] == 1


def test_sync_by_date_records_typed_dividend_source_conflict_without_db_write(monkeypatch):
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    conn = _FakeConn()
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    trade_date = dt.date(2024, 6, 27)
    writes = []
    rows = [_dividend_row(ts_code="000001.SZ"), _dividend_row(ts_code="000001.SZ", cash_div=0.2, cash_div_tax=0.2)]

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda _spec, _params: rows)
    monkeypatch.setattr(
        engine,
        "_replace_date_batch",
        lambda *_args: writes.append(True) or len(rows),
    )
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, DIVIDEND, trade_date, trade_date, uuid.uuid4())

    assert result.failed_batches == 1
    assert result.success_batches == 0
    assert writes == []
    assert len(audit.failure_calls) == 1
    failure = audit.failure_calls[0]
    assert failure["failure_category"] == "source_version_conflict"
    assert failure["quality_status"] == "error"
    assert failure["metadata"]["failure_context"]["scope"] == "primary_key"


def test_sync_by_date_uses_upsert_only_when_replace_existing_dates_is_disabled(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    trade_date = dt.date(2026, 4, 28)
    spec = replace(SUSPEND_D, name="suspend_d_append_only", replace_existing_dates=False)
    rows = [{"trade_date": "20260428", "ts_code": "000001.SZ", "suspend_type": "S"}]
    upserted = []

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda conn, spec, rows: upserted.append(rows) or len(rows))
    monkeypatch.setattr(engine, "_update_progress", lambda conn, job_id, result: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, spec, trade_date, trade_date, uuid.uuid4())

    assert result.inserted_rows == 1
    assert all("DELETE FROM market.suspend_d" not in sql for sql, _params in conn.executed)
    assert any("dataset_date_refresh_audit" in sql for sql, _params in conn.executed)
    assert upserted == [rows]
    assert conn.commits == 1  # audit and validation target share a transaction


def test_financial_event_raw_dataset_specs_use_period_vip_sync_mode():
    for name, api in {
        "tushare_forecast_raw": "forecast_vip",
        "tushare_express_raw": "express_vip",
        "tushare_fina_indicator_raw": "fina_indicator_vip",
    }.items():
        spec = DATASET_REGISTRY[name]
        assert spec.query_mode == QueryMode.BY_PERIOD
        assert spec.tushare_api == api
        assert spec.date_column == "ann_date"
        assert spec.incremental_cursor_from_audit is True


def test_dividend_dataset_is_target_ex_date_refreshable() -> None:
    assert DATASET_REGISTRY["dividend"] is DIVIDEND
    assert DIVIDEND.query_mode == QueryMode.BY_DATE
    assert DIVIDEND.tushare_api == "dividend"
    assert DIVIDEND.date_column == "ex_date"
    assert DIVIDEND.date_param_name == "ex_date"
    assert DIVIDEND.replace_existing_dates is True
    assert DIVIDEND.incremental_cursor_from_audit is True
    assert DIVIDEND.nullable_identity_columns == ["ann_date"]
    assert DIVIDEND.create_table_script.endswith(
        "add_advisory_price_range_dividend_20260810.sql"
    )


def test_dividend_provider_contract_preserves_nullable_plan_announcement_date() -> None:
    row = {
        "ts_code": "300750.SZ",
        "end_date": "20260630",
        "ann_date": None,
        "div_proc": "implemented",
        "ex_date": "20260810",
        "imp_ann_date": "20260804",
        "cash_div_tax": 1.411,
    }

    TushareSyncEngine()._validate_rows_for_date(DIVIDEND, [row], dt.date(2026, 8, 10))

    missing_symbol = {**row, "ts_code": None}
    with pytest.raises(RuntimeError, match="missing required fields.*ts_code"):
        TushareSyncEngine()._validate_rows_for_date(
            DIVIDEND,
            [missing_symbol],
            dt.date(2026, 8, 10),
        )


def test_provider_contract_rejects_nullable_identity_columns_outside_primary_keys() -> None:
    invalid_spec = replace(DIVIDEND, nullable_identity_columns=["imp_ann_date"])

    with pytest.raises(RuntimeError, match="nullable identity columns are not primary keys"):
        TushareSyncEngine()._validate_rows_for_date(
            invalid_spec,
            [{"ts_code": "300750.SZ"}],
            dt.date(2026, 8, 10),
        )


@pytest.mark.parametrize("wrong_row", [0, 10, 14])
def test_by_date_validates_request_date_beyond_first_ten_rows(wrong_row) -> None:
    rows = [{"ts_code": f"{index:06d}.SZ", "trade_date": "20261009", "suspend_type": "S"}
            for index in range(15)]
    rows[wrong_row]["trade_date"] = "20260930"
    with pytest.raises(RuntimeError, match="provider_contract_error returned date outside request"):
        TushareSyncEngine()._validate_rows_for_date(SUSPEND_D, rows, dt.date(2026, 10, 9))


def test_by_date_accepts_full_same_date_batch() -> None:
    rows = [{"ts_code": f"{index:06d}.SZ", "trade_date": "20261009", "suspend_type": "S"}
            for index in range(15)]
    TushareSyncEngine()._validate_rows_for_date(SUSPEND_D, rows, dt.date(2026, 10, 9))


def test_sync_by_period_uses_financial_raw_service_and_records_sparse_audit(monkeypatch):
    calls = []

    class _FakeRawService:
        def sync_ann_window(self, dataset, *, start_date, end_date, job_id=None):
            calls.append((dataset, start_date, end_date, job_id))
            return SimpleNamespace(fetched_rows=5, written_rows=1, skipped_rows=1,
                written_rows_by_date=(("2024-02-01", 1),))

    monkeypatch.setattr(raw_sync_module, "TushareEventRawSyncService", _FakeRawService)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    engine = TushareSyncEngine()
    conn = _PeriodConn()
    job_id = uuid.uuid4()
    result = engine._sync_by_period(
        conn,
        TUSHARE_FORECAST_RAW,
        dt.date(2024, 2, 1),
        dt.date(2024, 2, 2),
        job_id,
    )

    assert result.ok is True
    assert result.periods is None
    assert result.inserted_rows == 1
    assert calls == [("forecast", dt.date(2024, 2, 1), dt.date(2024, 2, 2), job_id)]
    audit_rows = [
        params
        for sql, params in conn.executed
        if "INSERT INTO market.dataset_date_refresh_audit" in sql
    ]
    assert len(audit_rows) == 2
    assert audit_rows[0][0] == "tushare_forecast_raw"
    assert audit_rows[0][1] == dt.date(2024, 2, 1)
    assert audit_rows[0][5] == 3
    assert audit_rows[0][9] == 1
    assert audit_rows[0][12] == "ok"
    assert audit_rows[1][1] == dt.date(2024, 2, 2)
    assert audit_rows[1][5] == 0
    assert audit_rows[1][9] == 0
    assert audit_rows[1][12] == "empty_valid"


def test_financial_ann_date_failure_does_not_certify_missing_date(monkeypatch):
    calls = []

    class Service:
        def sync_ann_window(self, dataset, *, start_date, end_date, job_id=None):
            calls.append((start_date, end_date))
            if start_date.day == 30:
                raise RuntimeError("source unavailable")
            return SimpleNamespace(fetched_rows=0, written_rows=0, skipped_rows=0,
                source_identities=(), written_rows_by_date=())

    monkeypatch.setattr(raw_sync_module, "TushareEventRawSyncService", Service)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    conn = _PeriodConn()
    result = TushareSyncEngine()._sync_by_period(conn, DATASET_REGISTRY["tushare_fina_indicator_raw"],
        dt.date(2026, 10, 29), dt.date(2026, 10, 30), uuid.uuid4())
    assert calls == [(dt.date(2026,10,29), dt.date(2026,10,29)), (dt.date(2026,10,30), dt.date(2026,10,30))]
    assert not result.ok and result.success_batches == 1 and result.failed_batches == 1
    audits = [args for query, args in conn.executed if "INSERT INTO market.dataset_date_refresh_audit" in query]
    assert {(args[1], args[4]) for args in audits} == {(dt.date(2026,10,29), "success"), (dt.date(2026,10,30), "failed")}


def test_announcement_sync_does_not_trigger_global_pit():
    assert sync_engine.PIT_SOURCE_DATASETS == {"stock_basic", "stock_st"}


@pytest.mark.parametrize("dataset", ["stock_basic", "stock_st"])
@pytest.mark.parametrize("status", ["ready", "waiting", "failed"])
def test_pit_source_hook_uses_the_same_stock_status_roll(monkeypatch, dataset, status):
    class Service:
        def __init__(self, *, existing_schema_only):
            assert existing_schema_only

        def advance_canonical_trade_day(self):
            return {"status": status, "rebuilt": False}

    monkeypatch.setattr(pit_service, "StockUniversePitService", Service)
    result = TushareSyncEngine()._run_stock_universe_pit_post_sync_hook(dataset)

    assert result["ok"] is (status == "ready")
    assert result["ensure"]["status"] == status
    assert result["published_state_preserved_during_build"] is True


class _RowsCursor(_FakeCursor):
    def __init__(self, conn):
        super().__init__(conn)
        self._rows = []

    def execute(self, sql, params=None):
        super().execute(sql, params)
        self._rows = self._conn.query_results.pop(0) if self._conn.query_results else []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class _RowsConn(_FakeConn):
    def __init__(self, query_results=None):
        super().__init__()
        self.query_results = list(query_results or [])

    def cursor(self, *args, **kwargs):
        return _RowsCursor(self)


def test_trade_date_tushare_specs_use_trading_day_sequence():
    for name in {"daily_basic", "adj_factor", "bak_basic", "margin_detail", "stk_limit", "cyq_perf"}:
        spec = DATASET_REGISTRY[name]
        assert spec.query_mode == QueryMode.BY_DATE
        assert spec.date_column == "trade_date"
        assert spec.trading_day_only is True

    assert DATASET_REGISTRY["stock_st_events"].trading_day_only is False
    assert DATASET_REGISTRY["stock_st_events"].date_column == "pub_date"
    assert DATASET_REGISTRY["suspend_d"].trading_day_only is False
    assert DATASET_REGISTRY["suspend_d"].replace_existing_dates is True
    assert "suspend_d" in sync_engine.ZERO_ROW_VALID_DATASETS
    assert "stk_limit" not in sync_engine.ZERO_ROW_VALID_DATASETS
    assert "margin_detail" not in sync_engine.ZERO_ROW_VALID_DATASETS


def test_stock_st_events_requests_current_tushare_st_type_field():
    """BUG-994: Tushare fixed the historical "st_tpye" typo; the spec must
    request the current "st_type" field so the mapped column is populated."""
    spec = DATASET_REGISTRY["stock_st_events"]
    assert "st_type" in spec.columns
    assert spec.api_field_map == {}


def test_trading_day_sequence_uses_calendar_service_for_trade_date_specs(monkeypatch):
    engine = TushareSyncEngine(target_repository=None)
    calls = []

    def _list_trading_days_from_conn(conn, start_date, end_date, *, allow_empty=False):
        calls.append((conn, start_date, end_date, allow_empty))
        return [dt.date(2026, 5, 25)]

    monkeypatch.setattr(
        sync_engine.TradingCalendarStatusService,
        "list_trading_days_from_conn",
        staticmethod(_list_trading_days_from_conn),
    )
    conn = _FakeConn()

    days = engine._date_sequence_for_by_date(
        conn,
        DATASET_REGISTRY["stk_limit"],
        dt.date(2026, 5, 23),
        dt.date(2026, 5, 25),
    )

    assert days == [dt.date(2026, 5, 25)]
    assert calls == [(conn, dt.date(2026, 5, 23), dt.date(2026, 5, 25), True)]


def test_sync_by_date_skips_non_trading_days_for_stk_limit_and_margin_detail(monkeypatch):
    for dataset in ["stk_limit", "margin_detail"]:
        engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
        conn = _FakeConn()
        fetched = []

        def _list_trading_days_from_conn(conn, start_date, end_date, *, allow_empty=False):
            assert start_date == dt.date(2026, 5, 23)
            assert end_date == dt.date(2026, 5, 25)
            return [dt.date(2026, 5, 25)]

        monkeypatch.setattr(
            sync_engine.TradingCalendarStatusService,
            "list_trading_days_from_conn",
            staticmethod(_list_trading_days_from_conn),
        )
        monkeypatch.setattr(
            engine,
            "_fetch_from_tushare",
            lambda spec, params: fetched.append((spec.name, params)) or [
                {"trade_date": "20260525", "ts_code": "000001.SZ", "pre_close": 10.0}
            ],
        )
        monkeypatch.setattr(engine, "_upsert_batch", lambda _conn, _spec, rows: len(rows))
        monkeypatch.setattr(engine, "_update_progress", lambda _conn, _job_id, _result: None)
        monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

        result = engine._sync_by_date(
            conn,
            replace(DATASET_REGISTRY[dataset], min_expected_rows=None),
            dt.date(2026, 5, 23),
            dt.date(2026, 5, 25),
            uuid.uuid4(),
        )

        assert result.ok is True
        assert result.total_batches == 1
        assert result.success_batches == 1
        assert result.failed_batches == 0
        assert fetched == [(dataset, {"trade_date": "20260525"})]
        failure_audits = [
            params
            for sql, params in conn.executed
            if "INSERT INTO market.dataset_date_refresh_audit" in sql and params[4] == "failed"
        ]
        assert failure_audits == []


def test_cyq_dataset_specs_are_registered_with_independent_tables_and_limits():
    assert DATASET_REGISTRY["cyq_perf"] is CYQ_PERF
    assert "cyq_chips" not in DATASET_REGISTRY
    assert CYQ_PERF.query_mode == QueryMode.BY_DATE
    assert CYQ_PERF.target_table == "market.cyq_perf"
    assert CYQ_PERF.primary_keys == ["trade_date", "ts_code"]
    assert CYQ_PERF.initial_start_date == "2018-01-01"
    assert CYQ_PERF.fetch_params["limit"] == 4900
    assert CYQ_PERF.fetch_params["max_pages"] == 3
    assert CYQ_PERF.incremental_cursor_from_audit is True
    assert CYQ_PERF.trading_day_only is True


def test_fetch_from_tushare_paginates_when_limit_is_configured(monkeypatch):
    calls = []

    class _PagingHttpResponse:
        status_code = 200
        text = ""

        def __init__(self, payload):
            self._payload = payload

        def json(self):
            return self._payload

    def _paging_post(url, payload, timeout):
        params = payload["params"]
        fields = str(payload["fields"]).split(",")
        calls.append(params)
        offset = int(params.get("offset") or 0)
        count = 4900 if offset == 0 else 1
        items = [[f"v{offset + i}" for _ in fields] for i in range(count)]
        return _PagingHttpResponse({"code": 0, "data": {"fields": fields, "items": items}})

    class _NoopLimiter:
        def acquire(self):
            return None

    monkeypatch.setattr(sync_engine, "get_limiter", lambda *_args, **_kwargs: _NoopLimiter())
    monkeypatch.setattr(sync_engine, "_http_post", _paging_post)
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    engine = TushareSyncEngine()

    rows = engine._fetch_from_tushare(CYQ_PERF, {"trade_date": "20260518"})

    assert len(rows) == 4901
    assert calls[0]["limit"] == 4900
    assert calls[0]["offset"] == 0
    assert calls[1]["offset"] == 4900


def test_incremental_cursor_from_audit_does_not_fall_back_to_physical_cursor():
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [],  # audit cursor missing
        [],  # physical table also empty
    ])

    cursor = engine._get_incremental_cursor(conn, CYQ_PERF)

    assert cursor is None
    assert not any("SELECT max" in sql.lower() and "market.cyq_perf" in sql for sql, _params in conn.executed)


def test_resolve_incremental_start_seeds_physical_rows_then_uses_first_gap():
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [],  # no audit rows
        [(dt.date(2026, 5, 15), 42), (dt.date(2026, 5, 18), 43)],  # physical row counts
        [
            (dt.date(2026, 5, 15), True),
            (dt.date(2026, 5, 16), False),
            (dt.date(2026, 5, 17), False),
            (dt.date(2026, 5, 18), True),
        ],  # trading-date sequence
        [],  # INSERT for 2026-05-15 audit row
        [],  # INSERT for 2026-05-18 audit row
    ])

    start, metadata = engine._resolve_incremental_start_date(conn, CYQ_PERF, dt.date(2026, 5, 18))

    assert start == dt.date(2026, 5, 19)
    assert metadata["safe_audit_cursor_date"] == "2026-05-18"
    assert metadata["audit_reconciled_to_end_date"] is True
    audit_params = [params for sql, params in conn.executed if "INSERT INTO market.dataset_date_refresh_audit" in sql]
    assert len(audit_params) == 2
    assert {params[1] for params in audit_params} == {dt.date(2026, 5, 15), dt.date(2026, 5, 18)}


def test_seed_missing_audit_does_not_fabricate_empty_success():
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [],  # no physical row counts
    ])

    seeded = engine._seed_missing_audit_from_physical(
        conn, CYQ_PERF, dt.date(2026, 5, 16), dt.date(2026, 5, 16)
    )

    assert seeded == 0
    assert not any("INSERT INTO market.dataset_date_refresh_audit" in sql for sql, _params in conn.executed)


def test_physical_audit_seed_records_gap_failure_and_stops_safe_cursor(monkeypatch):
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [(dt.date(2026, 5, 14), 10), (dt.date(2026, 5, 18), 11)],  # physical rows
        [],  # seed 2026-05-14 success
        [],  # seed 2026-05-15 gap failure
    ])
    monkeypatch.setattr(
        engine,
        "_date_sequence_for_by_date",
        lambda _conn, _spec, start, end: [
            day
            for day in [dt.date(2026, 5, 14), dt.date(2026, 5, 15), dt.date(2026, 5, 18)]
            if start <= day <= end
        ],
    )

    seeded = engine._seed_refresh_audit_from_physical_table(conn, CYQ_PERF)

    assert seeded is not None
    assert seeded.safe_cursor == dt.date(2026, 5, 14)
    assert seeded.max_table_date == dt.date(2026, 5, 18)
    assert seeded.success_dates == 1
    assert seeded.failed_gap_dates == 1
    assert any(
        "market.dataset_date_refresh_audit" in sql and params[1] == dt.date(2026, 5, 15) and params[13] == "physical_gap"
        for sql, params in conn.executed
    )


def test_resolve_incremental_start_reconciles_physical_rows_then_uses_first_gap(monkeypatch):
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [],  # no audit rows
        [(dt.date(2026, 5, 14), 10), (dt.date(2026, 5, 15), 11)],  # physical row counts
        [],  # INSERT for seeded 2026-05-14 audit row
        [],  # INSERT for seeded 2026-05-15 audit row
    ])
    monkeypatch.setattr(
        engine,
        "_date_sequence_for_by_date",
        lambda _conn, _spec, start, end: [
            day
            for day in [dt.date(2026, 5, 14), dt.date(2026, 5, 15), dt.date(2026, 5, 18)]
            if start <= day <= end
        ],
    )

    start, metadata = engine._resolve_incremental_start_date(conn, CYQ_PERF, dt.date(2026, 5, 18))

    assert start == dt.date(2026, 5, 18)
    assert metadata["safe_audit_cursor_date"] == "2026-05-15"


def test_resolve_incremental_start_skips_when_physical_and_audit_cover_end(monkeypatch):
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [(dt.date(2026, 5, 18), True)],  # audit rows cover end date
        [(dt.date(2026, 5, 18),)],  # trading-date sequence
    ])
    monkeypatch.setattr(
        engine,
        "_date_sequence_for_by_date",
        lambda _conn, _spec, start, end: [dt.date(2026, 5, 18)],
    )

    start, metadata = engine._resolve_incremental_start_date(conn, CYQ_PERF, dt.date(2026, 5, 18))

    assert start == dt.date(2026, 5, 19)
    assert metadata["audit_reconciled_to_end_date"] is True


def test_sync_incremental_reconciles_audit_before_fetching_first_gap(monkeypatch):
    engine = TushareSyncEngine(target_repository=None)
    conn = _RowsConn([
        [],  # audit cursor absent
        [(dt.date(2026, 5, 14), 10), (dt.date(2026, 5, 15), 11)],  # physical row counts
        [],  # seed 2026-05-14
        [],  # seed 2026-05-15
        [],  # create ingestion job
        [],  # write start log
        [],  # finish job select summary
        [],  # finish job update
    ])
    created_job = uuid.uuid4()
    sync_calls = []
    finish_calls = []
    summaries = []

    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_ensure_target_table_exists", lambda _conn, _spec: None)
    monkeypatch.setattr(
        engine,
        "_date_sequence_for_by_date",
        lambda _conn, _spec, start, end: [
            day
            for day in [dt.date(2026, 5, 14), dt.date(2026, 5, 15), dt.date(2026, 5, 18)]
            if start <= day <= end
        ],
    )

    def _create_job(_conn, job_type, summary):
        summaries.append((job_type, summary))
        return created_job

    def _sync_by_date(_conn, spec, start_date, end_date, job_id):
        sync_calls.append((spec.name, start_date, end_date, job_id))
        return sync_engine.SyncResult(
            dataset=spec.name,
            mode="sync",
            job_id=job_id,
            total_batches=1,
            success_batches=1,
            inserted_rows=7,
        )

    monkeypatch.setattr(engine, "_create_job", _create_job)
    monkeypatch.setattr(engine, "_sync_by_date", _sync_by_date)
    monkeypatch.setattr(engine, "_finish_job", lambda _conn, job_id, status, summary: finish_calls.append((job_id, status, summary)))

    result = engine.sync(CYQ_PERF, mode="incremental", end_date=dt.date(2026, 5, 18))

    assert result.ok is True
    assert sync_calls == [("cyq_perf", dt.date(2026, 5, 18), dt.date(2026, 5, 18), created_job)]
    assert summaries[0][1]["start_date"] == "2026-05-18"
    assert summaries[0][1]["safe_audit_cursor_date"] == "2026-05-15"
    assert finish_calls[0][1] == "success"
    audit_params = [
        params
        for sql, params in conn.executed
        if "INSERT INTO market.dataset_date_refresh_audit" in sql
    ]
    assert len(audit_params) == 2
    assert {params[1] for params in audit_params} == {dt.date(2026, 5, 14), dt.date(2026, 5, 15)}


def test_sync_by_date_rejects_provider_contract_date_mismatch(monkeypatch):
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [(dt.date(2026, 5, 18), True)],  # trading days
        [],  # create target swallowed by repo fallback
        [],  # audit failure insert
        [],  # progress update
    ])
    job_id = uuid.uuid4()
    rows = [{
        "trade_date": "20260517",
        "ts_code": "000001.SZ",
        "his_low": 1,
        "his_high": 2,
        "cost_5pct": 1,
        "cost_15pct": 1,
        "cost_50pct": 1,
        "cost_85pct": 1,
        "cost_95pct": 1,
        "weight_avg": 1,
        "winner_rate": 1,
    }]
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda _spec, _params: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda *_args, **_kwargs: 1)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, CYQ_PERF, dt.date(2026, 5, 18), dt.date(2026, 5, 18), job_id)

    assert result.failed_batches == 1
    audit_params = [
        params
        for sql, params in conn.executed
        if "INSERT INTO market.dataset_date_refresh_audit" in sql
    ]
    assert audit_params[-1][13] == "provider_contract_error"
    assert not any("INSERT INTO market.cyq_perf" in sql for sql, _params in conn.executed)


def test_sync_fails_fast_when_physical_table_is_missing_before_cold_floor(monkeypatch):
    engine = TushareSyncEngine()
    conn = _RowsConn([
        [(None,)],  # to_regclass(target table) says physical table is absent
        [],  # create failed job
        [],  # finish failed job select summary
        [],  # finish failed job update
    ])
    created_job = uuid.uuid4()

    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_create_job", lambda _conn, _mode, _summary: created_job)

    result = engine.sync(CYQ_PERF, mode="incremental", end_date=dt.date(2026, 5, 18))

    assert result.ok is False
    assert "target table market.cyq_perf is missing" in (result.error or "")
    assert "scripts/create_cyq_tables.py" in (result.error or "")
    assert not any("dataset_date_refresh_audit" in sql for sql, _params in conn.executed)


def _member_row(ts_code, l2_code="801767.SI", in_date="19960628", out_date=None):
    return {
        "l1_code": "801760.SI",
        "l1_name": "能源",
        "l2_code": l2_code,
        "l2_name": "数字媒体",
        "l3_code": "851767.SI",
        "l3_name": "测试三级行业",
        "ts_code": ts_code,
        "name": "测试股",
        "in_date": in_date,
        "out_date": out_date,
        "is_new": "Y",
    }


def _stub_execute_values(monkeypatch):
    def _record(cur, sql, values, *args, **kwargs):
        cur._conn.executed.append((sql, None))
        return [] if kwargs.get("fetch") else None

    monkeypatch.setattr(sync_engine.pgx, "execute_values", _record)


@pytest.mark.parametrize("changed", [[], [(dt.date(2026, 7, 1),)]])
def test_sector_source_upsert_marks_only_returned_changes_in_same_transaction(monkeypatch, changed):
    import backend.services.sector_data_repair as repair

    conn = _FakeConn()
    marked = []

    def upsert(cur, sql, values, **kwargs):
        assert conn.autocommit is False
        assert "IS DISTINCT FROM" in sql and "RETURNING trade_date" in sql
        assert kwargs == {"fetch": True}
        return changed

    def mark(actual, dates, dependency):
        assert actual is conn and conn.autocommit is False and conn.commits == 0
        marked.append((dates, dependency))

    monkeypatch.setattr(sync_engine.pgx, "execute_values", upsert)
    monkeypatch.setattr(repair, "mark_revision_dates", mark)
    assert TushareSyncEngine()._upsert_plain_batch(conn, SW_DAILY, [{"ts_code": "801012.SI", "trade_date": "20260701"}]) == 1
    assert marked == [([item[0] for item in changed], "sw_daily")]
    assert conn.commits == 1 and conn.autocommit is True


def test_sector_source_marker_failure_rolls_back_owned_source_write(monkeypatch):
    import backend.services.sector_data_repair as repair

    conn = _FakeConn()
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda *args, **kwargs: [(dt.date(2026, 7, 1),)])

    def fail(*args):
        raise RuntimeError("invalidation storage failed")

    monkeypatch.setattr(repair, "mark_revision_dates", fail)
    with pytest.raises(RuntimeError, match="invalidation storage"):
        TushareSyncEngine()._upsert_plain_batch(conn, SW_DAILY, [{"ts_code": "801012.SI", "trade_date": "20260701"}])
    assert conn.commits == 0 and conn.rollbacks == 1 and conn.autocommit is True


def test_sw_index_member_spec_preserves_history_and_paginates():
    assert SW_INDEX_MEMBER.replace_by_code is False
    assert SW_INDEX_MEMBER.fetch_params["limit"] == 2000
    assert SW_DAILY.replace_by_code is False


def test_sw_daily_spec_selects_only_published_sw2021_l1_and_l2():
    normalized = " ".join((SW_DAILY.code_source_sql or "").split())

    assert "level IN ('L1', 'L2')" in normalized
    assert "src = 'SW2021'" in normalized
    assert "is_pub = '1'" in normalized
    assert "ORDER BY index_code" in normalized


def test_replace_code_batch_deletes_then_inserts_in_single_transaction(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    _stub_execute_values(monkeypatch)
    rows = [_member_row("000406.SZ"), _member_row("000817.SZ", in_date="19980528")]

    spec = replace(SW_INDEX_MEMBER, name="example_member", target_table="market.example_member", replace_by_code=True)
    inserted = engine._replace_code_batch(conn, spec, "801767.SI", rows)

    assert inserted == 2
    assert conn.executed[0] == (
        "DELETE FROM market.example_member WHERE l2_code = %s",
        ("801767.SI",),
    )
    assert any("INSERT INTO market.example_member" in sql for sql, _ in conn.executed)
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert conn.autocommit is True


def test_replace_code_batch_rolls_back_when_insert_fails(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()

    def _boom(conn, spec, rows):
        raise RuntimeError("insert failed")

    monkeypatch.setattr(engine, "_upsert_batch", _boom)

    with pytest.raises(RuntimeError, match="insert failed"):
        spec = replace(SW_INDEX_MEMBER, name="example_member", target_table="market.example_member", replace_by_code=True)
        engine._replace_code_batch(conn, spec, "801767.SI", [_member_row("000406.SZ")])

    assert conn.commits == 0
    assert conn.rollbacks == 1
    assert conn.autocommit is True


def _patch_by_code_loop(engine, monkeypatch, conn, codes, payload):
    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_fetch_code_list", lambda _conn, _spec: codes)
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: (
        [r for r in payload if r.get("is_new") == params["is_new"]]
        if spec.name == "sw_index_member" else payload
    ))
    monkeypatch.setattr(engine, "_log", lambda *args, **kwargs: None)
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(engine, "_record_by_code_audit", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    _stub_execute_values(monkeypatch)


def test_by_code_batched_preserves_history_without_delete(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    _patch_by_code_loop(
        engine, monkeypatch, conn, ["801767.SI"], [_member_row("000406.SZ")]
    )

    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())

    assert result.success_batches == 1
    assert result.failed_batches == 0
    assert result.inserted_rows == 1
    assert not any("DELETE FROM market.sw_index_member" in sql for sql, _ in conn.executed)
    assert any("INSERT INTO market.sw_index_member" in sql for sql, _ in conn.executed)
    assert any("INSERT INTO market.sw_industry_source_fact_v1" in sql for sql, _ in conn.executed)


def test_sw_by_code_scan_uses_the_committed_projection_keys(monkeypatch):
    from backend.services.data_integrity.provider import verify_scan

    engine, conn = TushareSyncEngine(), _FakeConn()
    raw = _member_row("688691.SH", l2_code="801081.SI", in_date="20260924")
    committed = dict(raw, in_date="20260928")
    scans = []
    _patch_by_code_loop(engine, monkeypatch, conn, ["801081.SI"], [raw])
    monkeypatch.setattr(engine._refresh_audit, "record_success", lambda **kw: scans.append(kw))
    monkeypatch.setattr(engine, "_upsert_sw_member_batch", lambda _conn, _spec, rows: (len(rows), [committed]))

    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())

    assert result.success_batches == result.total_batches == 1
    assert result.failed_batches == 0
    assert raw["in_date"] == "20260924"
    assert len(scans) == 1
    scan = scans[0]["metadata"]["provider_scan"]
    assert verify_scan(SW_INDEX_MEMBER, scan, [committed]) == ([], [])
    assert verify_scan(SW_INDEX_MEMBER, scan, [raw])[0] == [["801081.SI", "688691.SH", "2026-09-28"]]


def test_sw_by_code_audit_records_structured_deduped_omitted_delisted_active_retained(monkeypatch):
    import json
    from backend.services import sw_industry_history_store

    engine, conn = TushareSyncEngine(), _FakeConn()
    live = _member_row("000002.SZ", l2_code="801101.SI", in_date="20210730")
    scans, logs = [], []
    # Replay the same L2 code twice within one job to verify log and metadata deduplication.
    _patch_by_code_loop(engine, monkeypatch, conn, ["801101.SI", "801101.SI"], [live])
    monkeypatch.setattr(engine, "_log", lambda _conn, _job, level, msg: logs.append((level, msg)))
    monkeypatch.setattr(engine._refresh_audit, "record_success", lambda **kw: scans.append(kw))
    seen_l2_codes = []

    def _fake_store(_conn, rows, _write_projection, *, l2_code=None, retained_omissions=None, **_kwargs):
        seen_l2_codes.append(l2_code)
        if retained_omissions is not None:
            retained_omissions.append({
                "l1_code": "801750.SI",
                "l2_code": "801101.SI",
                "l3_code": "851014.SI",
                "ts_code": "002898.SZ",
                "in_date": "2026-07-01",
                "out_date": None,
                "is_new": "Y",
                "list_status": "D",
                "delist_date": "2026-07-17",
            })
        return len(rows), rows

    monkeypatch.setattr(sw_industry_history_store, "store_member_refresh", _fake_store)

    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())

    assert result.ok and result.success_batches == 2 and result.failed_batches == 0
    assert seen_l2_codes == ["801101.SI", "801101.SI"]
    retention_logs = [msg for level, msg in logs if level == "info" and "omitted_delisted_active_retained" in msg]
    assert len(retention_logs) == 1
    parsed = json.loads(retention_logs[0].split(" ", 2)[2])
    assert parsed == {
        "count": 1,
        "event": "omitted_delisted_active_retained",
        "items": [{
            "delist_date": "2026-07-17",
            "in_date": "2026-07-01",
            "list_status": "D",
            "out_date": None,
            "ts_code": "002898.SZ",
        }],
        "l2_code": "801101.SI",
    }
    assert len(scans) == 1
    retained_audit = scans[0]["metadata"]["omitted_delisted_active_retained"]
    assert retained_audit["count"] == 1
    assert len(retained_audit["items"]) == 1
    assert retained_audit["items"][0]["ts_code"] == "002898.SZ"
    assert retained_audit["items"][0]["out_date"] is None


def test_sw_by_code_empty_response_routes_through_omission_validation(monkeypatch):
    from backend.services import sw_industry_history_store

    engine, conn = TushareSyncEngine(), _FakeConn()
    conn.fetchone_value = (1,)
    logs = []
    _patch_by_code_loop(engine, monkeypatch, conn, ["801101.SI"], [])
    monkeypatch.setattr(engine, "_log", lambda _conn, _job, level, msg: logs.append((level, msg)))

    def _raise_unexplained(_conn, _rows, _write, *, l2_code=None, **_kwargs):
        assert l2_code == "801101.SI"
        raise ValueError("SW unexplained active member omission: 000001.SZ/801101.SI")

    monkeypatch.setattr(sw_industry_history_store, "store_member_refresh", _raise_unexplained)
    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())
    assert result.failed_batches == 1 and result.success_batches == 0
    assert any("SW unexplained active member omission: 000001.SZ/801101.SI" in msg for _, msg in logs)


def test_by_code_batched_refuses_to_mirror_empty_payload(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    conn.fetchone_value = (3,)  # local rows exist for the code
    _patch_by_code_loop(engine, monkeypatch, conn, ["801767.SI"], [])

    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())

    assert result.success_batches == 0
    assert result.failed_batches == 1
    assert result.inserted_rows == 0
    assert any(
        "SELECT EXISTS(SELECT 1 FROM market.sw_index_member WHERE l2_code = %s)" in sql
        for sql, _ in conn.executed
    )
    assert not any("DELETE FROM market.sw_index_member" in sql for sql, _ in conn.executed)


@pytest.mark.parametrize("exists", [False, True])
def test_by_code_existence_probe_does_not_count_history(exists):
    conn = _FakeConn()
    conn.fetchone_value = (exists,)
    assert TushareSyncEngine()._has_code_rows(conn, SW_DAILY, "801012.SI") is exists
    assert conn.executed == [(
        "SELECT EXISTS(SELECT 1 FROM market.sw_daily WHERE ts_code = %s)",
        ("801012.SI",),
    )]


def test_by_code_batched_accepts_empty_payload_when_local_empty(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()  # fetchone_value defaults to (0,): no local rows
    _patch_by_code_loop(engine, monkeypatch, conn, ["801217.SI"], [])

    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())

    assert result.success_batches == 1
    assert result.failed_batches == 0
    assert result.inserted_rows == 0
    assert not any("DELETE FROM market.sw_index_member" in sql for sql, _ in conn.executed)
    assert sum("SELECT EXISTS(" in sql for sql, _ in conn.executed) == 1


def test_by_code_batched_keeps_upsert_when_replace_by_code_disabled(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    spec = replace(SW_INDEX_MEMBER, replace_by_code=False)
    _patch_by_code_loop(
        engine, monkeypatch, conn, ["801767.SI"], [_member_row("000406.SZ")]
    )

    result = engine._sync_by_code_batched(spec, None, None, uuid.uuid4())

    assert result.success_batches == 1
    assert result.failed_batches == 0
    assert not any("DELETE FROM market.sw_index_member" in sql for sql, _ in conn.executed)
    assert any("INSERT INTO market.sw_index_member" in sql for sql, _ in conn.executed)


def test_sw_replacement_is_rejected_even_if_spec_is_misconfigured():
    with pytest.raises(RuntimeError, match="destructive replacement"):
        TushareSyncEngine()._replace_code_batch(_FakeConn(), SW_INDEX_MEMBER, "801767.SI", [])


def test_sw_refresh_explicitly_requests_current_and_historical_members(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    _patch_by_code_loop(engine, monkeypatch, conn, ["801767.SI"], [])
    requests = []
    def fetch(spec, params):
        requests.append(params)
        return [_member_row("000406.SZ")] if params["is_new"] == "Y" else []
    monkeypatch.setattr(engine, "_fetch_from_tushare", fetch)
    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())
    assert result.ok
    assert [r["is_new"] for r in requests] == ["Y", "N"]
    assert conn.commits == 2  # source history plus the reference-scan observation


def test_sw_provider_ignoring_history_flag_cannot_change_local_facts(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    _patch_by_code_loop(engine, monkeypatch, conn, ["801767.SI"], [])
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: [_member_row("000406.SZ")])
    result = engine._sync_by_code_batched(SW_INDEX_MEMBER, None, None, uuid.uuid4())
    assert not result.ok and result.inserted_rows == 0
    assert not any("INSERT INTO market.sw_index_member" in sql for sql, _ in conn.executed)


def test_sw_failed_source_append_rolls_back_before_projection_write(monkeypatch):
    import backend.services.sw_industry_history_store as history
    engine = TushareSyncEngine()
    conn = _FakeConn()
    def boom(*args):
        raise RuntimeError("source append failed")
    monkeypatch.setattr(history, "append_source_facts", boom)
    with pytest.raises(RuntimeError, match="source append failed"):
        engine._upsert_batch(conn, SW_INDEX_MEMBER, [_member_row("000406.SZ")])
    assert conn.rollbacks == 1 and conn.commits == 0 and conn.autocommit
    assert not any("INSERT INTO market.sw_index_member" in sql for sql, _ in conn.executed)


# ---------------------------------------------------------------------------
# BUG-947: tushare falsy-Response masking — direct dataapi transport
# ---------------------------------------------------------------------------


class _FakeHttpResponse:
    def __init__(self, status_code=200, payload=None, text=""):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = text

    def json(self):
        return self._payload


def test_query_tushare_dataapi_raises_on_http_error(monkeypatch):
    monkeypatch.setattr(
        sync_engine,
        "_http_post",
        lambda url, payload, timeout: _FakeHttpResponse(503, text="Bad Gateway"),
    )

    with pytest.raises(sync_engine.TushareHttpError, match="HTTP 503"):
        sync_engine._query_tushare_dataapi("sw_daily", {"ts_code": "801033.SI"}, "ts_code", token="t")


def test_query_tushare_dataapi_raises_on_nonzero_code(monkeypatch):
    monkeypatch.setattr(
        sync_engine,
        "_http_post",
        lambda url, payload, timeout: _FakeHttpResponse(200, {"code": 40020, "msg": "token invalid"}),
    )

    with pytest.raises(sync_engine.TushareHttpError, match="code=40020"):
        sync_engine._query_tushare_dataapi("sw_daily", {}, "ts_code", token="t")


def test_query_tushare_dataapi_returns_rows_and_genuine_empty(monkeypatch):
    responses = iter([
        _FakeHttpResponse(200, {"code": 0, "data": {"fields": ["ts_code", "close"], "items": [["801033.SI", 12.3]]}}),
        _FakeHttpResponse(200, {"code": 0, "data": {"fields": [], "items": []}}),
    ])
    monkeypatch.setattr(sync_engine, "_http_post", lambda url, payload, timeout: next(responses))

    rows = sync_engine._query_tushare_dataapi("sw_daily", {}, "ts_code,close", token="t")
    assert rows == [{"ts_code": "801033.SI", "close": 12.3}]
    # protocol-level success with zero items = legitimate empty, not an error
    assert sync_engine._query_tushare_dataapi("sw_daily", {}, "ts_code,close", token="t") == []


@pytest.mark.parametrize("body", [
    [], {"code": False, "data": {"fields": [], "items": []}},
    {"code": 0}, {"code": 0, "data": None}, {"code": 0, "data": {}},
    {"code": 0, "data": {"fields": [], "items": None}},
    {"code": 0, "data": {"fields": None, "items": []}},
])
def test_contract_drift_is_not_a_successful_empty_sparse_partition(monkeypatch, body):
    response = SimpleNamespace(status_code=200, json=lambda: body)
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: response)
    with pytest.raises(sync_engine.TushareHttpError):
        sync_engine._query_tushare_dataapi("suspend_d", {}, "ts_code,trade_date", token="t")


@pytest.mark.parametrize("columns,item", [
    (["ts_code", "out_date"], ["000001.SZ"]),
    (["ts_code", "out_date"], ["000001.SZ", None, "discarded"]),
    (["ts_code", "ts_code"], ["000001.SZ", "000002.SZ"]),
    (["ts_code", None], ["000001.SZ", None]),
    ("ts_code", ["000001.SZ"]),
])
def test_contract_drift_rejects_malformed_rows_for_all_shared_apis(monkeypatch, columns, item):
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": columns, "items": [item]}}))
    with pytest.raises(sync_engine.TushareHttpError):
        sync_engine._query_tushare_dataapi("index_member_all", {}, "ts_code,out_date", token="t")


def test_contract_drift_rejects_omitted_membership_out_date_not_explicit_null(monkeypatch):
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": ["ts_code"], "items": [["000001.SZ"]]}}))
    with pytest.raises(sync_engine.TushareHttpError):
        sync_engine._query_tushare_dataapi("index_member_all", {}, "ts_code,out_date", token="t")


def test_contract_drift_preserves_explicit_null_and_reordered_added_fields(monkeypatch):
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": ["out_date", "new_field", "ts_code"],
                                  "items": [[None, 12, "000001.SZ"]]}}))
    assert sync_engine._query_tushare_dataapi("index_member_all", {}, "ts_code,out_date", token="t") == [
        {"ts_code": "000001.SZ", "out_date": None, "new_field": 12}]


def test_stock_st_requests_only_published_snapshot_keys_and_preserves_legacy_columns(monkeypatch):
    spec = DATASET_REGISTRY["stock_st"]
    assert spec.columns == {"ann_date": "date", "ts_code": "text"}
    assert spec.api_field_map == {"ann_date": "trade_date"}
    assert spec.date_column == "ann_date"
    conn = _FakeConn()
    statements = []
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda _, sql, values, **kwargs:
                        statements.append((sql, values)) or [])
    TushareSyncEngine()._upsert_batch(conn, spec, [{"ann_date": "20261030", "ts_code": "000001.SZ"}])
    sql, values = statements[0]
    assert "ON CONFLICT (ts_code, ann_date) DO NOTHING" in sql
    assert all(column not in sql for column in ("start_date", "end_date", "market=", "exchange"))
    assert values == [(dt.date(2026, 10, 30), "000001.SZ")]


def test_legacy_stock_st_entrypoint_delegates_the_same_source_and_write_contract(monkeypatch):
    from scripts import ingest_tushare_stock_st as legacy

    fetched, written = [], []
    day = dt.date(2026, 10, 30)
    rows = [{"ts_code": "000001.SZ", "ann_date": "20261030"}]
    monkeypatch.setattr(TushareSyncEngine, "_fetch_from_tushare",
                        lambda self, spec, params: fetched.append((spec, params)) or rows)
    monkeypatch.setattr(TushareSyncEngine, "_upsert_batch",
                        lambda self, conn, spec, batch: written.append((spec, batch)) or len(batch))
    assert legacy._fetch_stock_st_for_date(None, day) == rows
    assert legacy._upsert_stock_st(_FakeConn(), rows) == 1
    assert fetched == [(DATASET_REGISTRY["stock_st"], {"trade_date": "20261030"})]
    assert written == [(DATASET_REGISTRY["stock_st"], rows)]


def test_contract_drift_failure_never_writes_or_publishes_sparse_success(monkeypatch):
    engine = TushareSyncEngine()
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _: None)
    monkeypatch.setattr(sync_engine, "get_limiter", lambda *_: SimpleNamespace(acquire=lambda: None))
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(200, {"code": 0, "data": None}))
    day = dt.date(2026, 10, 30)
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda *_: [day])
    monkeypatch.setattr(engine, "_upsert_sync_target", lambda *_, **__: None)
    monkeypatch.setattr(engine, "_log", lambda *_, **__: None)
    monkeypatch.setattr(engine, "_update_progress", lambda *_, **__: None)
    writes, successes, failures = [], [], []
    monkeypatch.setattr(engine, "_replace_date_batch", lambda *args: writes.append(args) or 0)
    monkeypatch.setattr(engine, "_upsert_batch", lambda *args: writes.append(args) or 0)
    engine._refresh_audit = SimpleNamespace(record_success=lambda **kwargs: successes.append(kwargs),
                                           record_failure=lambda **kwargs: failures.append(kwargs))
    result = engine._sync_by_date(_FakeConn(), SUSPEND_D, day, day, uuid.uuid4())
    assert result.failed_batches == 1 and not result.ok
    assert not writes and not successes
    assert len(failures) == 1


def test_financial_native_http_failure_is_not_a_successful_empty_period(monkeypatch):
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(503, text="Bad Gateway"))
    with pytest.raises(sync_engine.TushareHttpError, match="HTTP 503"):
        raw_sync_module.fetch_period_rows(None, raw_sync_module.DATASET_CONFIGS["forecast"], period="20260930")


def test_financial_default_service_does_not_open_database_after_http_failure(monkeypatch):
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(429, text="rate limited"))
    opened = []
    monkeypatch.setattr(raw_sync_module, "get_conn", lambda **kwargs: opened.append(kwargs))
    with pytest.raises(sync_engine.TushareHttpError, match="HTTP 429"):
        raw_sync_module.TushareEventRawSyncService().sync_period("forecast", period="20260930", ensure_schema=False)
    assert not opened


def test_financial_native_http_keeps_explicit_null_and_true_empty(monkeypatch):
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    payloads = iter([
        {"code": 0, "data": {"fields": ["ts_code", "ann_date", "end_date", "eps"],
                              "items": [["000001.SZ", "20261030", "20260930", None]]}},
        {"code": 0, "data": {"fields": [], "items": []}},
        {"code": 0, "data": {"fields": [], "items": []}},
    ])
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(200, next(payloads)))
    config = raw_sync_module.DATASET_CONFIGS["fina_indicator"]
    _, params, rows = raw_sync_module.fetch_period_rows(None, config, period="20260930",
                                      fields=["ts_code", "ann_date", "end_date", "eps"])
    assert params["period"] == "20260930"
    assert params["fields"] == "ts_code,ann_date,end_date,eps"
    assert params["pagination"]["terminal_empty"] is True
    assert rows[0]["eps"] is None
    assert raw_sync_module.fetch_period_rows(None, config, period="20260930")[2] == []


@pytest.mark.parametrize("missing", ["dv_ratio", "dv_ttm", "turnover_rate_f"])
def test_daily_basic_rejects_missing_requested_field_before_null_normalization(monkeypatch, missing):
    requested = ["ts_code", "trade_date", "dv_ratio", "dv_ttm", "turnover_rate_f"]
    columns = [column for column in requested if column != missing]
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": columns, "items": [[None] * len(columns)]}},
    ))
    with pytest.raises(sync_engine.TushareHttpError, match="daily_basic response schema"):
        sync_engine._query_tushare_dataapi("daily_basic", {}, ",".join(requested), token="t")


@pytest.mark.parametrize("columns,item", [
    (["ts_code", "dv_ratio"], ["000001.SZ"]),
    (["ts_code", "dv_ratio"], ["000001.SZ", 1.0, 2.0]),
    (["ts_code", "dv_ratio", "dv_ratio"], ["000001.SZ", 1.0, 2.0]),
    (["ts_code", None, "dv_ratio"], ["000001.SZ", 1.0, 2.0]),
])
def test_daily_basic_rejects_malformed_field_schema_and_row_width(monkeypatch, columns, item):
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": columns, "items": [item]}},
    ))
    with pytest.raises(sync_engine.TushareHttpError, match="daily_basic response schema"):
        sync_engine._query_tushare_dataapi("daily_basic", {}, "ts_code,dv_ratio", token="t")


def test_daily_basic_preserves_explicit_null_extra_fields_and_reordered_schema(monkeypatch):
    columns = ["dv_ttm", "ts_code", "dv_ratio", "extra"]
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": columns, "items": [[None, "000001.SZ", None, 3.0]]}},
    ))
    assert sync_engine._query_tushare_dataapi("daily_basic", {}, "ts_code,dv_ratio,dv_ttm", token="t") == [
        {"dv_ttm": None, "ts_code": "000001.SZ", "dv_ratio": None, "extra": 3.0},
    ]


def test_daily_basic_schema_failure_retries_and_never_returns_fabricated_null(monkeypatch):
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _: None)
    monkeypatch.setattr(sync_engine, "get_limiter", lambda *_: SimpleNamespace(acquire=lambda: None))
    calls = []
    def response(*args):
        calls.append(args)
        return _FakeHttpResponse(200, {"code": 0, "data": {
            "fields": ["ts_code", "trade_date"], "items": [["000001.SZ", "20260930"]],
        }})
    monkeypatch.setattr(sync_engine, "_http_post", response)
    with pytest.raises(RuntimeError, match="failed after 3 retries"):
        TushareSyncEngine()._fetch_from_tushare(DATASET_REGISTRY["daily_basic"], {"trade_date": "20260930"})
    assert len(calls) == 3


def test_stk_limit_rejects_omitted_pre_close_before_normalization(monkeypatch):
    monkeypatch.setattr(sync_engine, "_http_post", lambda *_: _FakeHttpResponse(
        200, {"code": 0, "data": {"fields": ["ts_code", "trade_date", "up_limit", "down_limit"],
                                  "items": [["000001.SZ", "20260901", 11, 9]]}},
    ))
    with pytest.raises(sync_engine.TushareHttpError, match="stk_limit response schema"):
        sync_engine._query_tushare_dataapi("stk_limit", {}, "ts_code,trade_date,pre_close,up_limit,down_limit", token="t")


@pytest.mark.parametrize("value", [None, "NaN", float("inf"), 0, -1, True])
def test_stk_limit_entire_pre_close_unpublished_is_retryable(value):
    receipt, quality = sync_engine._stk_limit_publication_quality([
        {"pre_close": value, "up_limit": 11, "down_limit": 9},
    ])
    assert quality == {"quality_status": "low_coverage", "failure_category": "required_source_field_unpublished"}
    assert receipt["pre_close_positive_count"] == 0
    assert receipt["scope"] == "fetched_batch_only"


def test_stk_limit_keeps_individual_provider_nulls_without_percent_gate():
    rows = [{"pre_close": None, "up_limit": None, "down_limit": None}] * 99
    rows += [{"pre_close": "10.01", "up_limit": 11, "down_limit": 9}]
    receipt, quality = sync_engine._stk_limit_publication_quality(rows)
    assert receipt["row_count"] == 100
    assert receipt["pre_close_positive_count"] == 1
    assert quality == {"quality_status": "ok"}
    assert rows[0]["pre_close"] is None


def test_stk_limit_null_retry_preserves_fields_and_finite_revisions(monkeypatch):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    calls = []
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda _cur, sql, values, **kw: calls.append((sql, values)))
    TushareSyncEngine()._upsert_plain_batch(_FakeConn(), STK_LIMIT, [
        {"ts_code": "001205.SZ", "trade_date": "20260508", "pre_close": None, "up_limit": 16.83, "down_limit": 13.77},
    ])
    assert "pre_close=COALESCE(EXCLUDED.pre_close, stk_limit.pre_close)" in calls[0][0]
    assert "up_limit=COALESCE(EXCLUDED.up_limit, stk_limit.up_limit)" in calls[0][0]
    assert calls[0][1][0][2:] == (None, 16.83, 13.77)


def test_stk_limit_daily_supplement_upsert_cannot_overwrite_existing_finite_reference(monkeypatch):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    calls = []
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda _cur, sql, values, **kw: calls.append((sql, values)))
    rows = [{"ts_code": code, "trade_date": "20240723", "pre_close": 16.9,
             "up_limit": 20.28, "down_limit": 13.52} for code in ("300280.SZ", "300630.SZ")]
    TushareSyncEngine()._upsert_batch(_FakeConn(), STK_LIMIT, rows, reference_fill_only_codes={"300630.SZ"})
    assert len(calls) == 2
    assert "pre_close=COALESCE" in calls[0][0]
    assert "pre_close=CASE WHEN stk_limit.pre_close IS NULL" in calls[1][0]
    assert "ELSE stk_limit.pre_close END" in calls[1][0]
    assert "('NaN','Infinity','-Infinity')" in calls[1][0]
    assert calls[0][1][0][1] == "300280.SZ" and calls[1][1][0][1] == "300630.SZ"


def test_stk_limit_preserves_provider_zero_lower_bound_without_fabricating_price(monkeypatch):
    from backend.services.tushare_dataset_specs import STK_LIMIT, stk_limit_prices_valid
    calls = []
    row = {"ts_code": "920196.BJ", "trade_date": "20261016", "pre_close": 14.21,
           "up_limit": 99999.99, "down_limit": 0.0}
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda _cur, sql, values, **kw: calls.append(values))
    assert TushareSyncEngine()._upsert_plain_batch(_FakeConn(), STK_LIMIT, [row]) == 1
    assert calls[0][0][-1] == 0.0
    assert not stk_limit_prices_valid(row)  # consumer execution contract is unchanged.


@pytest.mark.parametrize("reference,upper,lower", [(10, 9, 0), (10, 11, -1), (10, 11, 12)])
def test_stk_limit_invalid_relations_cannot_overwrite_finite_facts(monkeypatch, reference, upper, lower):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda *_: pytest.fail("invalid relation reached SQL"))
    with pytest.raises(ValueError, match="invalid provider price relation"):
        TushareSyncEngine()._upsert_plain_batch(_FakeConn(), STK_LIMIT, [{
            "ts_code": "920196.BJ", "trade_date": "20261016", "pre_close": reference,
            "up_limit": upper, "down_limit": lower}])


def test_stk_limit_readback_distinguishes_provider_zero_boundary_from_missing_price(monkeypatch):
    class Cursor(_FakeCursor):
        def fetchall(self):
            return [("920196.BJ", 14.21, 99999.99, 0)]
    conn = _FakeConn()
    monkeypatch.setattr(conn, "cursor", lambda: Cursor(conn))
    receipt, quality = TushareSyncEngine()._stk_limit_readback_quality(conn, dt.date(2026, 10, 16))
    assert quality == {"quality_status": "ok"}
    assert receipt["source_zero_lower_bound_count"] == 1
    assert receipt["invalid_count"] == 0


@pytest.mark.parametrize("value", [float("nan"), float("inf"), "NaN", True, 0, -1])
def test_stk_limit_rejects_invalid_source_price_before_writing(monkeypatch, value):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    monkeypatch.setattr(sync_engine.pgx, "execute_values", lambda *_: pytest.fail("invalid price reached SQL"))
    with pytest.raises(ValueError, match="stk_limit.pre_close"):
        TushareSyncEngine()._upsert_plain_batch(_FakeConn(), STK_LIMIT, [
            {"ts_code": "001205.SZ", "trade_date": "20260508", "pre_close": value, "up_limit": 16.83, "down_limit": 13.77},
        ])


def test_stk_limit_readback_detects_one_missing_traded_key_without_percentage(monkeypatch):
    class Cursor(_FakeCursor):
        def fetchall(self):
            return [("001205.SZ", None, 16.83, 13.77), ("000001.SZ", 10, 11, 9)]
    conn = _FakeConn()
    monkeypatch.setattr(conn, "cursor", lambda: Cursor(conn))
    receipt, quality = TushareSyncEngine()._stk_limit_readback_quality(conn, dt.date(2026, 5, 8))
    assert receipt["required_traded_equity_count"] == 2
    assert receipt["invalid_count"] == 1
    assert receipt["invalid_sample"] == ["001205.SZ"]
    assert quality == {"quality_status": "low_coverage", "failure_category": "traded_equity_limit_fact_incomplete"}
    assert conn.executed[0][1] == (dt.date(2026, 5, 8),)
    assert "LEFT JOIN market.stk_limit" in conn.executed[0][0]


def test_stk_limit_rechecks_a_bounded_tail_and_pending_dates():
    assert sync_engine.LATE_PUBLICATION_TAIL_DAYS["stk_limit"] == 5


@pytest.mark.parametrize("missing", [None, float("nan"), 0, -1])
def test_stk_limit_daily_reference_is_same_day_fact_not_shifted_close(missing):
    from backend.services.tushare_dataset_specs import complete_stk_limit_daily_references
    day = dt.date(2024, 7, 23)
    raw = {"ts_code": "300280.SZ", "trade_date": "20240723", "pre_close": missing,
           "up_limit": 20.28, "down_limit": 13.52}
    # Today's official reference is 16.90; today's close must not be used.
    daily = {"ts_code": "300280.SZ", "trade_date": "20240723", "pre_close": 16.90, "close": 16.26}
    rows, proof = complete_stk_limit_daily_references([raw], [daily], day)
    assert rows[0]["pre_close"] == 16.90
    assert proof["filled_reference_count"] == 1
    assert proof["facts"][0]["pre_close"] == "16.9"
    assert rows[0]["up_limit"] == raw["up_limit"]
    assert raw["pre_close"] is missing


def test_stk_limit_daily_reference_preserves_finite_source_and_unproven_missing():
    from backend.services.tushare_dataset_specs import complete_stk_limit_daily_references
    day = dt.date(2024, 7, 23)
    raw = {"ts_code": "300280.SZ", "trade_date": "20240723", "pre_close": 16.9,
           "up_limit": 20.28, "down_limit": 13.52}
    rows, proof = complete_stk_limit_daily_references([raw], [dict(raw, pre_close=17)], day)
    assert rows == [raw] and proof["filled_reference_count"] == 0
    for daily in ([], [dict(raw, pre_close=None)], [dict(raw, pre_close=30)]):
        rows, proof = complete_stk_limit_daily_references([dict(raw, pre_close=None)], daily, day)
        assert rows[0]["pre_close"] is None and proof["filled_reference_count"] == 0


@pytest.mark.parametrize("change", ["wrong_day", "duplicate"])
def test_stk_limit_daily_reference_rejects_identity_conflict(change):
    from backend.services.tushare_dataset_specs import complete_stk_limit_daily_references
    raw = {"ts_code": "300280.SZ", "trade_date": "20240723", "pre_close": None,
           "up_limit": 20.28, "down_limit": 13.52}
    daily = dict(raw, pre_close=16.9)
    sources = [dict(daily, trade_date="20240724")] if change == "wrong_day" else [daily, daily]
    with pytest.raises(ValueError):
        complete_stk_limit_daily_references([raw], sources, dt.date(2024, 7, 23))


def test_stk_limit_partial_traded_readback_cannot_mark_sync_success(monkeypatch):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit = engine._refresh_audit = _CapturingAudit()
    day = dt.date(2026, 5, 8)
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_: [
        {"ts_code": "000001.SZ", "trade_date": "20260508", "pre_close": 10, "up_limit": 11, "down_limit": 9}])
    monkeypatch.setattr(engine, "_upsert_batch", lambda *_: 1)
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda *_: [day])
    monkeypatch.setattr(engine, "_update_progress", lambda *_: None)
    monkeypatch.setattr(engine, "_stk_limit_readback_quality", lambda *_: (
        {"required_traded_equity_count": 2, "invalid_count": 1},
        {"quality_status": "low_coverage", "failure_category": "traded_equity_limit_fact_incomplete"}))
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _: None)
    result = engine._sync_by_date(_FakeConn(), STK_LIMIT, day, day, uuid.uuid4())
    assert result.success_batches == 0 and result.failed_batches == 1
    assert audit.success_calls[0]["failure_category"] == "traded_equity_limit_fact_incomplete"
    assert audit.success_calls[0]["metadata"]["traded_equity_readback"]["invalid_count"] == 1


def test_stk_limit_sync_reuses_shared_same_day_reference_enrichment(monkeypatch):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit = engine._refresh_audit = _CapturingAudit()
    day = dt.date(2024, 7, 23)
    raw = {"ts_code": "300280.SZ", "trade_date": "20240723", "pre_close": None,
           "up_limit": 20.28, "down_limit": 13.52}
    calls, written = [], []

    def fetch(spec, request):
        calls.append((spec.tushare_api, request))
        return [raw] if spec.tushare_api == "stk_limit" else [dict(raw, pre_close=16.9)]

    monkeypatch.setattr(engine, "_fetch_from_tushare", fetch)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _conn, _spec, rows, **_kw: written.extend(rows) or len(rows))
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda *_: [day])
    monkeypatch.setattr(engine, "_update_progress", lambda *_: None)
    monkeypatch.setattr(engine, "_stk_limit_readback_quality", lambda *_: ({"invalid_count": 0}, {"quality_status": "ok"}))
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _: None)
    result = engine._sync_by_date(_FakeConn(), STK_LIMIT, day, day, uuid.uuid4())
    assert result.success_batches == 1 and result.failed_batches == 0
    assert [api for api, _ in calls] == ["stk_limit", "daily"]
    assert all(request == {"trade_date": "20240723"} for _, request in calls)
    assert written == [dict(raw, pre_close=16.9)] and raw["pre_close"] is None
    assert audit.success_calls[0]["metadata"]["reference_enrichment"]["filled_reference_count"] == 1


@pytest.mark.parametrize("pre_close,expected", [(15.30, True), (None, False), (float("nan"), False), (float("inf"), False), (20, False)])
def test_shared_stk_limit_price_contract(pre_close, expected):
    from backend.services.tushare_dataset_specs import stk_limit_prices_valid
    assert stk_limit_prices_valid({"pre_close": pre_close, "up_limit": 16.83, "down_limit": 13.77}) is expected


@pytest.mark.parametrize("pre_close,min_expected,expected_failure", [
    (None, None, "required_source_field_unpublished"),
    (10, 2, "low_coverage"),
])
def test_stk_limit_sync_records_unpublished_field_as_low_coverage(monkeypatch, pre_close, min_expected, expected_failure):
    from backend.services.tushare_dataset_specs import STK_LIMIT
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit = engine._refresh_audit = _CapturingAudit()
    rows = [{"ts_code": "000001.SZ", "trade_date": "20260901", "pre_close": pre_close, "up_limit": 11, "down_limit": 9}]
    day = dt.date(2026, 9, 1)
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda *_: 1)
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda *_: [day])
    monkeypatch.setattr(engine, "_update_progress", lambda *args: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda _: None)
    engine._sync_by_date(_FakeConn(), replace(STK_LIMIT, min_expected_rows=min_expected), day, day, uuid.uuid4())
    call = audit.success_calls[0]
    assert call["quality_status"] == "low_coverage"
    assert call["failure_category"] == expected_failure
    assert call["metadata"]["publication_quality"]["schema_version"] == "stk_limit_publication_quality_v1"


def test_fetch_from_tushare_retries_after_http_error_then_succeeds(monkeypatch):
    engine = TushareSyncEngine()
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    calls = []

    def _flaky(url, payload, timeout):
        calls.append(url)
        if len(calls) < 3:
            return _FakeHttpResponse(429, text="Too Many Requests")
        columns = payload["fields"].split(",")
        row = {"l2_code": "801767.SI", "ts_code": "000406.SZ"}
        return _FakeHttpResponse(
            200,
            {"code": 0, "data": {"fields": columns, "items": [[row.get(column) for column in columns]]}},
        )

    monkeypatch.setattr(sync_engine, "_http_post", _flaky)

    rows = engine._fetch_from_tushare(SW_INDEX_MEMBER, {"l2_code": "801767.SI"})

    assert len(calls) == 3
    assert any(r["ts_code"] == "000406.SZ" for r in rows)


def test_fetch_from_tushare_raises_after_three_http_errors(monkeypatch):
    engine = TushareSyncEngine()
    monkeypatch.setenv("TUSHARE_TOKEN", "test-token")
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(
        sync_engine,
        "_http_post",
        lambda url, payload, timeout: _FakeHttpResponse(500, text="boom"),
    )

    with pytest.raises(RuntimeError, match="failed after 3 retries"):
        engine._fetch_from_tushare(SW_INDEX_MEMBER, {"l2_code": "801767.SI"})


def test_by_code_batched_warns_on_empty_upsert_with_local_history(monkeypatch):
    engine = TushareSyncEngine()
    conn = _FakeConn()
    conn.fetchone_value = (124,)  # sw_daily has local history for this code
    spec = SW_DAILY
    logs = []
    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_fetch_code_list", lambda _conn, _spec: ["801217.SI"])
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda spec, params: [])
    monkeypatch.setattr(engine, "_log", lambda *args: logs.append(args))
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(engine, "_record_by_code_audit", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    _stub_execute_values(monkeypatch)

    result = engine._sync_by_code_batched(spec, None, None, uuid.uuid4())

    assert result.success_batches == 1
    assert result.failed_batches == 0
    warnings = [args for args in logs if len(args) >= 4 and str(args[2]).lower() == "warning"]
    assert len(warnings) == 1
    assert "upstream returned no rows but local history exists" in warnings[0][3]


class _CapturingAudit:
    def __init__(self):
        self.success_calls = []
        self.failure_calls = []

    def record_success(self, **kwargs):
        self.success_calls.append(kwargs)

    def record_failure(self, **kwargs):
        self.failure_calls.append(kwargs)


@pytest.mark.parametrize("spec", [BAK_BASIC, CYQ_PERF], ids=lambda s: s.name)
@pytest.mark.parametrize("source_state", ["available", "empty", "error", "wrong_code", "wrong_date", "duplicate"])
def test_dense_panel_supplements_only_missing_source_keys(monkeypatch, spec, source_state):
    engine = TushareSyncEngine()
    day = dt.date(2026, 5, 20)
    missing = {"000663.SZ"}
    queries, writes = [], []

    def observe(*_):
        return {"expected_rows": 2, "valid_rows": 2-len(missing),
                "missing_symbols": sorted(missing), "invalid_symbols": []}

    monkeypatch.setattr(engine, "_dense_panel_observation", observe, raising=False)
    def fetch(_spec, params):
        queries.append(params)
        if source_state == "error":
            raise RuntimeError("HTTP 502")
        if source_state == "empty":
            return []
        row = {"ts_code": "000663.SZ", "trade_date": "20260520"}
        if source_state == "wrong_code":
            row["ts_code"] = "000001.SZ"
        if source_state == "wrong_date":
            row["trade_date"] = "20260519"
        return [row, row] if source_state == "duplicate" else [row]
    monkeypatch.setattr(engine, "_fetch_from_tushare", fetch)
    def write(_conn, _spec, rows):
        writes.extend(rows)
        missing.clear()
        return len(rows)
    monkeypatch.setattr(engine, "_upsert_batch", write)
    if source_state not in {"available", "empty"}:
        with pytest.raises((RuntimeError, ValueError)):
            engine._complete_dense_panel(_FakeConn(), spec, day)
        assert not writes
    else:
        receipt, count = engine._complete_dense_panel(_FakeConn(), spec, day)
        assert receipt["missing_symbols"] == ([] if source_state == "available" else ["000663.SZ"])
        assert count == len(writes) == int(source_state == "available")
        assert receipt["provider_absence_established"] is False
    assert queries == [{"trade_date": "20260520", "ts_code": "000663.SZ"}]


def test_dense_panel_no_extra_fetch_for_complete_existing_facts(monkeypatch):
    engine = TushareSyncEngine()
    monkeypatch.setattr(engine, "_dense_panel_observation", lambda *_: {
        "expected_rows": 2, "valid_rows": 2, "missing_symbols": [], "invalid_symbols": []}, raising=False)
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_: pytest.fail("unneeded provider query"))
    receipt, written = engine._complete_dense_panel(_FakeConn(), BAK_BASIC, dt.date(2026,5,20))
    assert written == 0 and receipt["valid_rows"] == 2


@pytest.mark.parametrize("spec", [BAK_BASIC, CYQ_PERF], ids=lambda s: s.name)
def test_dense_panel_null_retry_preserves_existing_facts(monkeypatch, spec):
    statements = []
    def execute(_cursor, statement, values, **_):
        statements.append(statement)
        return []
    monkeypatch.setattr(sync_engine.pgx, "execute_values", execute)
    TushareSyncEngine()._upsert_plain_batch(_FakeConn(), spec, [{"ts_code":"000663.SZ","trade_date":"20260520"}])
    field = "eps" if spec.name == "bak_basic" else "cost_50pct"
    expression = f"COALESCE(EXCLUDED.{field}, {spec.name}.{field})"
    assert expression in statements[0].split(" WHERE ")[0]
    assert expression in statements[0].split(" WHERE ")[1]


@pytest.mark.parametrize("expected,missing,provider_rows", [(2, 0, 1), (2, 0, 0), (2, 1, 1), (0, 0, 1)])
def test_dense_panel_native_daily_audit_uses_actual_readback(monkeypatch, expected, missing, provider_rows):
    engine, conn, day = TushareSyncEngine(), _FakeConn(), dt.date(2026,5,20)
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda *_: [day])
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_: [
        {"trade_date":"20260520", "ts_code":"000001.SZ"}] * provider_rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _c,_s,rows: len(rows))
    monkeypatch.setattr(engine, "_complete_dense_panel", lambda *_: ({
        "expected_rows":expected,"valid_rows":expected-missing,
        "missing_symbols":["000663.SZ"] * missing,"invalid_symbols":[],
        "provider_absence_established":False},0))
    monkeypatch.setattr(engine, "_update_progress", lambda *_: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda *_: None)
    result=engine._sync_by_date(conn,BAK_BASIC,day,day,uuid.uuid4())
    complete=bool(expected and not missing)
    assert result.success_batches == int(complete)
    assert result.failed_batches == int(not complete)
    assert audit.success_calls[0]["quality_status"] == ("ok" if complete else "low_coverage")
    assert audit.success_calls[0]["row_count"] == expected-missing
    assert audit.success_calls[0]["written_rows"] == provider_rows
    assert audit.success_calls[0]["metadata"]["dense_panel_readback"]["provider_absence_established"] is False


def test_dense_panel_transport_failure_is_not_success_or_empty(monkeypatch):
    engine, day = TushareSyncEngine(), dt.date(2026,5,20)
    audit=_CapturingAudit()
    engine._refresh_audit=audit
    monkeypatch.setattr(engine,"_iter_sync_dates",lambda *_: [day])
    monkeypatch.setattr(engine,"_fetch_from_tushare",lambda *_: [{"trade_date":"20260520","ts_code":"000001.SZ"}])
    monkeypatch.setattr(engine,"_upsert_batch",lambda *_: 1)
    def fail(*_):
        raise RuntimeError("HTTP 502")
    monkeypatch.setattr(engine,"_complete_dense_panel",fail)
    monkeypatch.setattr(engine,"_update_progress",lambda *_: None)
    monkeypatch.setattr(sync_engine.time,"sleep",lambda *_: None)
    result=engine._sync_by_date(_FakeConn(),BAK_BASIC,day,day,uuid.uuid4())
    assert result.failed_batches == 1 and not result.success_batches
    assert not audit.success_calls and len(audit.failure_calls)==1
    assert "502" in audit.failure_calls[0]["error_message"]
    assert "502" in (result.error or "")  # Job summary must retain the native failure too.


def test_dense_panel_repair_budget_does_not_hide_remaining_keys(monkeypatch):
    engine, calls = TushareSyncEngine(), []
    missing=[f"{n:06d}.SZ" for n in range(1,41)]
    monkeypatch.setattr(engine,"_dense_panel_observation",lambda *_: {
        "expected_rows":40,"valid_rows":0,"missing_symbols":missing,"invalid_symbols":[]})
    monkeypatch.setattr(engine,"_fetch_from_tushare",lambda _s,p: calls.append(p) or [])
    receipt,written=engine._complete_dense_panel(_FakeConn(),BAK_BASIC,dt.date(2026,5,20))
    assert len(calls)==sync_engine.DENSE_PANEL_REPAIR_BATCH==32
    assert receipt["missing_symbols"]==missing and written==0


@pytest.mark.parametrize("spec",[BAK_BASIC,CYQ_PERF],ids=lambda s:s.name)
@pytest.mark.parametrize("value",[float("nan"),float("inf"),False])
def test_dense_panel_rejects_nonfinite_without_erasing_facts(spec,value):
    field="eps" if spec.name=="bak_basic" else "cost_50pct"
    with pytest.raises(ValueError,match="non-finite provider fact"):
        TushareSyncEngine()._upsert_plain_batch(_FakeConn(),spec,[{
            "trade_date":"20260520","ts_code":"000663.SZ",field:value}])


def _run_by_date_with_rows(monkeypatch, spec, count, *, written_count=None):
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    conn = _FakeConn()
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    trade_date = dt.date(2026, 8, 21)
    required = (set(spec.primary_keys) | {spec.date_column}) - set(spec.nullable_identity_columns)

    def _row(i):
        row = {
            col: ("20260821" if col == spec.date_column else f"{col}-{i}")
            for col in required
        }
        if spec.name == "suspend_d":
            row.update(suspend_type="S", suspend_timing=None)
        return row

    rows = [_row(i) for i in range(count)]

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda _spec, _params: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _conn, _spec, fetched: len(fetched) if written_count is None else written_count)
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)

    result = engine._sync_by_date(conn, spec, trade_date, trade_date, uuid.uuid4())
    return result, audit


def test_min_expected_rows_marks_partial_day_low_coverage_by_date(monkeypatch):
    spec = replace(SUSPEND_D, min_expected_rows=5000)

    result, audit = _run_by_date_with_rows(monkeypatch, spec, 100)

    assert result.failed_batches == 1
    assert not result.ok
    assert len(audit.success_calls) == 1
    call = audit.success_calls[0]
    assert call["quality_status"] == "low_coverage"
    assert call["failure_category"] == "low_coverage"
    assert call["expected_rows"] == 5000
    assert call["coverage_ratio"] == pytest.approx(100 / 5000)
    assert call["written_rows"] == 100


def test_min_expected_rows_boundary_count_stays_ok(monkeypatch):
    spec = replace(SUSPEND_D, min_expected_rows=100)

    result, audit = _run_by_date_with_rows(monkeypatch, spec, 100)

    assert result.failed_batches == 0
    call = audit.success_calls[0]
    assert call["quality_status"] == "ok"
    assert "expected_rows" not in call
    assert "coverage_ratio" not in call
    assert "failure_category" not in call


def test_without_min_expected_rows_partial_day_stays_ok(monkeypatch):
    spec = replace(SUSPEND_D, min_expected_rows=None)

    result, audit = _run_by_date_with_rows(monkeypatch, spec, 3)

    assert result.failed_batches == 0
    call = audit.success_calls[0]
    assert call["quality_status"] == "ok"
    assert "expected_rows" not in call


@pytest.mark.parametrize("written_count", [3, 2, 4])
def test_margin_success_freezes_provider_response_denominator(monkeypatch, written_count):
    from backend.services.tushare_dataset_specs import MARGIN_DETAIL
    spec = replace(MARGIN_DETAIL, min_expected_rows=2)
    monkeypatch.setattr(TushareSyncEngine, "_iter_sync_dates", lambda *args: [dt.date(2026, 8, 21)])
    result, audit = _run_by_date_with_rows(monkeypatch, spec, 3, written_count=written_count)
    assert result.failed_batches == (0 if written_count == 3 else 1)
    call = audit.success_calls[0]
    assert call["expected_rows"] == 3
    assert call["coverage_ratio"] == pytest.approx(written_count / 3)
    proof = call["metadata"]["provider_publication"]
    assert proof["source"] == "tushare_response"
    assert proof["row_count"] == 3
    assert len(proof["source_rows_sha256"]) == 64
    assert call["quality_status"] == ("ok" if written_count == 3 else "low_coverage")
    if written_count != 3:
        assert call["failure_category"] == "provider_persistence_count_differs"


def test_min_expected_rows_does_not_change_zero_row_semantics(monkeypatch):
    spec = replace(SUSPEND_D, min_expected_rows=5000)

    result, audit = _run_by_date_with_rows(monkeypatch, spec, 0)

    assert result.failed_batches == 0
    call = audit.success_calls[0]
    assert call["quality_status"] == "empty_valid"
    assert "expected_rows" not in call


def test_record_by_code_audit_marks_partial_day_low_coverage(monkeypatch):
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    conn = _FakeConn()
    spec = replace(SW_DAILY, min_expected_rows=100)
    trade_date = dt.date(2026, 8, 21)
    job_id = uuid.uuid4()
    result = sync_engine.SyncResult(dataset=spec.name, mode="sync", job_id=job_id, success_batches=1)

    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_trading_dates_between", lambda _conn, start, end: [trade_date])
    monkeypatch.setattr(engine, "_table_row_counts_by_date", lambda _conn, _spec, start, end: {trade_date: 42})

    engine._record_by_code_audit(spec, trade_date, trade_date, job_id, result)

    assert len(audit.success_calls) == 1
    call = audit.success_calls[0]
    assert call["quality_status"] == "low_coverage"
    assert call["failure_category"] == "low_coverage"
    assert call["expected_rows"] == 100
    assert call["coverage_ratio"] == pytest.approx(42 / 100)
    assert call["written_rows"] == 42


def test_record_by_code_audit_full_day_stays_ok(monkeypatch):
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit = _CapturingAudit()
    engine._refresh_audit = audit
    conn = _FakeConn()
    spec = replace(SW_DAILY, min_expected_rows=100)
    trade_date = dt.date(2026, 8, 21)
    job_id = uuid.uuid4()
    result = sync_engine.SyncResult(dataset=spec.name, mode="sync", job_id=job_id, success_batches=1)

    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    monkeypatch.setattr(engine, "_trading_dates_between", lambda _conn, start, end: [trade_date])
    monkeypatch.setattr(engine, "_table_row_counts_by_date", lambda _conn, _spec, start, end: {trade_date: 131})

    engine._record_by_code_audit(spec, trade_date, trade_date, job_id, result)

    call = audit.success_calls[0]
    assert call["quality_status"] == "ok"
    assert "expected_rows" not in call


@pytest.mark.parametrize("failure", ["none", "case", "source", "commit", "wrong_key", "wrong_date", "truncated", "empty", "catalogue_change"])
def test_actual_index_engine_preserves_completed_query_scan(monkeypatch, failure):
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    spec = replace(INDEX_DAILY, batch_sleep=0, row_limit=2)
    day, next_day = dt.date(2026, 10, 27), dt.date(2026, 10, 28)
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    audit, conn = _CapturingAudit(), _FakeConn()
    engine._refresh_audit = audit
    monkeypatch.setattr(sync_engine, "get_conn", lambda: conn)
    catalog_reads = []
    def codes(*_args):
        catalog_reads.append(True)
        return ["h00300.CSI" if failure == "case" else "000300.SH", "000985.CSI"] + (["399006.SZ"] if failure == "catalogue_change" and len(catalog_reads)>1 else [])
    monkeypatch.setattr(engine, "_fetch_code_list", codes)
    monkeypatch.setattr(engine, "_trading_dates_between", lambda *_args: [day, next_day])
    monkeypatch.setattr(engine, "_has_code_rows", lambda *_args: False)
    monkeypatch.setattr(engine, "_log", lambda *_args: None)
    monkeypatch.setattr(engine, "_update_progress", lambda *_args: None)
    monkeypatch.setattr(engine, "_record_by_code_audit", lambda *_args: None)
    def fetch(_spec, params):
        code = params["ts_code"]
        if failure == "source" and code == "000985.CSI":
            raise RuntimeError("provider unavailable")
        if failure == "empty":
            return []
        value = {"ts_code": "wrong" if failure == "wrong_key" else code.upper() if failure == "case" else code,
                 "trade_date": "20261029" if failure == "wrong_date" else "20261027"}
        return [value, value] if failure == "truncated" else [value]
    def write(_conn, _spec, rows):
        if failure == "commit":
            raise RuntimeError("commit failed")
        return len(rows)
    monkeypatch.setattr(engine, "_fetch_from_tushare", fetch)
    monkeypatch.setattr(engine, "_upsert_batch", write)
    result = engine._sync_by_code_batched(spec, day, next_day, uuid.uuid4())
    if failure in {"source", "commit", "wrong_key", "wrong_date", "truncated"}:
        assert not result.ok
        assert audit.success_calls == []
        return
    assert result.ok
    assert len(audit.success_calls) == 2
    first, second = audit.success_calls
    assert first["metadata"]["provider_query_scope_complete"] is (failure != "catalogue_change")
    assert first["metadata"]["audit_from_target_table"] is False
    assert len(first["metadata"]["provider_scan"]["entries"]) == (0 if failure == "empty" else 2)
    assert second["metadata"]["provider_scan"]["entries"] == []
    assert second["quality_status"] == "empty_valid"
    if failure == "case":
        assert {e["key"][0] for e in first["metadata"]["provider_scan"]["entries"]} == {"H00300.CSI", "000985.CSI"}


def test_chip_and_margin_specs_carry_min_expected_rows():
    from backend.services.tushare_dataset_specs import MARGIN_DETAIL

    assert CYQ_PERF.min_expected_rows == 5000
    assert MARGIN_DETAIL.min_expected_rows == 4000
    assert SW_DAILY.min_expected_rows == 100


@pytest.mark.parametrize("finite_count", [0, 94, 95, 100])
@pytest.mark.parametrize("missing_field", ["turnover_rate", "turnover_rate_f", "volume_ratio", "total_mv", "circ_mv"])
def test_daily_basic_by_date_audit_includes_required_field_coverage_receipt(monkeypatch, finite_count, missing_field):
    from backend.services.tushare_dataset_specs import DAILY_BASIC

    trade_date = dt.date(2026, 9, 8)
    engine = TushareSyncEngine(target_repository=_NoopTargetRepository())
    conn = _FakeConn()
    audit = _CapturingAudit()
    engine._refresh_audit = audit

    rows = []
    for index in range(100):
        row = {
            col: ("20260908" if col == "trade_date" else f"000{index:03}.SZ" if col == "ts_code" else 1.0)
            for col in DAILY_BASIC.columns
        }
        row.update(turnover_rate=1.0, turnover_rate_f=1.0, volume_ratio=1.0, total_mv=1.0, circ_mv=1.0)
        row[missing_field] = 1.5 if index < finite_count else None
        row["dv_ratio"] = row["dv_ttm"] = None  # Legitimately nullable, not mandatory.
        rows.append(row)

    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda _spec, _params: rows)
    monkeypatch.setattr(engine, "_upsert_batch", lambda _conn, _spec, fetched: len(fetched))
    monkeypatch.setattr(engine, "_iter_sync_dates", lambda _conn, _spec, start, end: [trade_date])
    monkeypatch.setattr(engine, "_update_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(sync_engine.time, "sleep", lambda seconds: None)
    attempts = []
    monkeypatch.setattr(engine, "_record_sync_attempt", lambda _target, status, **_kwargs: attempts.append(status))

    result = engine._sync_by_date(conn, DAILY_BASIC, trade_date, trade_date, uuid.uuid4())

    complete = finite_count >= 95
    assert result.failed_batches == (0 if complete else 1)
    assert attempts == ["reconciled" if complete else "retry"]
    assert len(audit.success_calls) == 1
    call = audit.success_calls[0]
    assert call["quality_status"] == ("ok" if complete else "low_coverage")
    coverage = call["metadata"]["required_field_coverage"]
    assert coverage["schema_version"] == "daily_basic_required_field_coverage_v1"
    assert coverage["field"] == "turnover_rate_f"
    assert coverage["row_count"] == 100
    legacy_count = finite_count if missing_field == "turnover_rate_f" else 100
    assert coverage["finite_count"] == legacy_count
    assert coverage["ratio"] == pytest.approx(legacy_count / 100)
    assert coverage["required_fields_ratio"] == pytest.approx(finite_count / 100)
    assert coverage["required_ratio"] == 0.95


def test_daily_basic_coverage_receipt_treats_nan_string_as_non_finite():
    rows = [
        {"ts_code": f"{i:06d}.SZ", "turnover_rate_f": ("NaN" if i == 0 else 1.5)}
        for i in range(10)
    ]
    receipt = sync_engine._daily_basic_required_field_coverage_receipt(rows)
    assert receipt["finite_count"] == 9
    assert receipt["ratio"] == pytest.approx(0.9)


def test_daily_basic_field_observation_includes_nullable_fields_without_new_thresholds():
    rows = [
        {"turnover_rate_f": 1.0, "dv_ratio": None, "dv_ttm": float("nan"), "close": 10.0},
        {"turnover_rate_f": 2.0, "dv_ratio": 3.0, "dv_ttm": 0.0, "close": 11.0},
    ]
    receipt = sync_engine._daily_basic_required_field_coverage_receipt(rows)
    fields = receipt["source_field_observation"]["fields"]
    assert len(fields) == 16
    assert fields["dv_ratio"] == {"finite_count": 1, "non_finite_count": 1}
    assert fields["dv_ttm"] == {"finite_count": 1, "non_finite_count": 1}
    assert fields["close"] == {"finite_count": 2, "non_finite_count": 0}
    assert receipt["source_field_observation"]["scope"] == "fetched_batch_only"
    assert receipt["source_field_observation"]["threshold_enforced"] is False
    assert receipt["ratio"] == 1.0
    assert receipt["required_ratio"] == 0.95


@pytest.mark.parametrize('calendar_fails', [False, True])
def test_index_query_audit_captures_one_calendar_without_changing_source_facts(monkeypatch, calendar_fails):
    from contextlib import nullcontext
    from datetime import date
    from unittest.mock import Mock
    from backend.services.data_integrity.index_quote_calendar import HK_EQUITY_INDICES
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    day = date(2026, 10, 19)
    engine = sync_engine.TushareSyncEngine()
    facts = [dict(ts_code=code, trade_date=day, close=None, vol=0, amount=0)
             for code in sorted(HK_EQUITY_INDICES)]
    original = [dict(row) for row in facts]
    monkeypatch.setattr(sync_engine, 'get_conn', lambda: nullcontext(object()))
    monkeypatch.setattr(engine, '_trading_dates_between', lambda *_: [day])
    monkeypatch.setattr(engine, '_fetch_code_list', lambda *_: sorted(HK_EQUITY_INDICES))
    monkeypatch.setattr(engine, '_tushare_token', lambda: 'unit-test-token')
    monkeypatch.setattr(sync_engine.time, 'sleep', lambda _: None)
    monkeypatch.setattr(sync_engine, 'get_limiter', lambda *_: Mock())
    audit = Mock()
    engine._refresh_audit = audit
    calls = []
    def query(api, parameters, fields, **_kwargs):
        calls.append((api, parameters, fields))
        if calendar_fails:
            raise RuntimeError('calendar query unavailable')
        return [dict(cal_date='20261019', is_open=0)]
    monkeypatch.setattr(sync_engine, '_query_tushare_dataapi', query)
    engine._record_index_query_audit(INDEX_DAILY, day, day, None, sorted(HK_EQUITY_INDICES), {day: facts})
    metadata = audit.record_success.call_args.kwargs['metadata']
    assert metadata['provider_query_scope_complete'] is True
    assert metadata['index_market_session']['status'] == ('UNAVAILABLE' if calendar_fails else 'CONFIRMED')
    assert len(metadata['provider_scan']['entries']) == 33
    assert len(calls) == (3 if calendar_fails else 1)
    assert all(c[0] == 'hk_tradecal' for c in calls)
    assert audit.record_success.call_args.kwargs['row_count'] == 33
    assert facts == original and all(row['close'] is None for row in facts)


def test_index_query_audit_adds_no_calendar_request_for_ordinary_published_quotes(monkeypatch):
    from contextlib import nullcontext
    from datetime import date
    from unittest.mock import Mock
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    engine = sync_engine.TushareSyncEngine()
    day = date(2026, 10, 20)
    monkeypatch.setattr(sync_engine, 'get_conn', lambda: nullcontext(object()))
    monkeypatch.setattr(engine, '_trading_dates_between', lambda *_: [day])
    monkeypatch.setattr(engine, '_fetch_code_list', lambda *_: ['H11100.CSI'])
    monkeypatch.setattr(sync_engine, '_query_tushare_dataapi', lambda *_a, **_kw:
                        pytest.fail('no extra network query for normal quote'))
    engine._refresh_audit = Mock()
    engine._record_index_query_audit(INDEX_DAILY, day, day, None, ['H11100.CSI'],
        {day: [dict(ts_code='H11100.CSI', trade_date=day, close=2096)]})
    assert 'index_market_session' not in engine._refresh_audit.record_success.call_args.kwargs['metadata']


@pytest.mark.parametrize('published_close', [None, 2096])
def test_index_batched_pipeline_preserves_close_for_calendar_decision(monkeypatch, published_close):
    from contextlib import nullcontext
    from datetime import date
    from unittest.mock import Mock
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    engine = sync_engine.TushareSyncEngine()
    day = date(2026, 10, 19)
    monkeypatch.setattr(sync_engine, 'get_conn', lambda: nullcontext(object()))
    monkeypatch.setattr(engine, '_fetch_code_list', lambda *_: ['H11100.CSI'])
    monkeypatch.setattr(engine, '_trading_dates_between', lambda *_: [day])
    monkeypatch.setattr(engine, '_fetch_from_tushare', lambda *_:
        [dict(ts_code='H11100.CSI', trade_date='20261019', close=published_close)])
    monkeypatch.setattr(engine, '_upsert_batch', lambda _c, _s, rows: len(rows))
    monkeypatch.setattr(engine, '_update_progress', Mock())
    monkeypatch.setattr(engine, '_log', Mock())
    monkeypatch.setattr(engine, '_tushare_token', lambda: 'unit-test-token')
    monkeypatch.setattr(sync_engine.time, 'sleep', lambda _: None)
    monkeypatch.setattr(sync_engine, 'get_limiter', lambda *_: Mock())
    calls = []
    def query(*_a, **_kw):
        calls.append('hk_tradecal')
        return [dict(cal_date='20261019', is_open=0)]
    monkeypatch.setattr(sync_engine, '_query_tushare_dataapi', query)
    engine._refresh_audit = Mock()
    result = engine._sync_by_code_batched(INDEX_DAILY, day, day, None)
    assert result.ok and result.inserted_rows == 1
    assert len(calls) == (1 if published_close is None else 0)
