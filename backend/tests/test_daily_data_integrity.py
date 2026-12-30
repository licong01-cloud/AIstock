"""Direct contracts for the shared daily ledger (no market/network access)."""
from datetime import date, datetime, time, timezone
from decimal import Decimal

import pytest
from backend.services.data_integrity import stock_scope

from backend.services.data_integrity.contracts import (
    CheckCounts, PartitionState, ValidationResult, aggregate_day, effective_partition,
    completion_kind, finite_number, release_contains_revision,
)
from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
from backend.services.data_integrity.provider import provider_scan, verify_scan
from backend.services.tushare_dataset_specs import DAILY_BASIC, DIVIDEND


@pytest.mark.parametrize(("phase", "expected_state", "closed", "pending"), [
    ("normal_wait", "IN_PROGRESS", True, 2),
    ("same_day_still_pending", "IN_PROGRESS", False, 2),
    ("same_day_stale", "UNVERIFIED", False, 2),
    ("cross_day_deadline", "UNVERIFIED", False, 1),
    ("cross_day_overdue", "UNVERIFIED", False, 1),
    ("cross_day_incomplete", "PARTIAL", False, 1),
    ("all_sources_verified", "COMPLETE", False, 0),
    ("unknown_next_session", "UNVERIFIED", False, 0),
    ("future", "UNVERIFIED", False, 0),
])
def test_daily_calendar_separates_same_day_completion_from_full_source_verdict(
    monkeypatch, phase, expected_state, closed, pending,
):
    from backend.services.data_integrity import service
    from backend.services.data_integrity.catalog import CN, Obligation

    friday = date(2026, 11, 20)
    monday = date(2026, 11, 23)
    calendar = {friday: True, date(2026, 11, 21): False, date(2026, 11, 22): False, monday: True}
    same_day = Obligation("index_daily", "daily_series", "20:00")
    etf = Obligation("etf_share_size", "daily_series", "08:30", lag_trading_days=1)
    margin = Obligation("margin_detail", "daily_series", "19:10", lag_trading_days=1)
    monkeypatch.setattr(service, "obligations", lambda *_: ([same_day, etf, margin], "catalogue"))

    def verdict(obligation, state="VALID", *, stale=False):
        return {"dataset": obligation.dataset, "validation_status": state, "validation_id": "receipt",
                "data_revision": 2, "validated_revision": 1 if stale else 2,
                "scope_version": obligation.scope_version, "rule_version": obligation.rule_version}

    partitions = {(friday, same_day.dataset): verdict(same_day, stale=phase == "same_day_stale")}
    now = datetime.combine(friday, time(21), CN)
    if phase == "same_day_still_pending":
        partitions.clear()
        now = datetime.combine(friday, time(19), CN)
    elif phase in {"cross_day_deadline", "cross_day_overdue", "cross_day_incomplete"}:
        now = datetime.combine(monday, time(8, 30 if phase == "cross_day_deadline" else 31), CN)
        if phase == "cross_day_incomplete":
            partitions[(friday, etf.dataset)] = verdict(etf, "INCOMPLETE")
    elif phase == "all_sources_verified":
        for obligation in (etf, margin):
            partitions[(friday, obligation.dataset)] = verdict(obligation)
        now = datetime.combine(monday, time(20), CN)
    elif phase == "unknown_next_session":
        del calendar[monday]
    elif phase == "future":
        now = datetime(2026, 11, 19, 21, tzinfo=CN)
        partitions.clear()

    result = service.DailyIntegrityService._day(friday, calendar, [], {}, partitions, now)
    assert result["state"] == expected_state
    assert result["same_day_complete"] is closed
    assert result["next_session_pending_count"] == pending
    assert result["all_sync_complete"] == (phase == "all_sources_verified")
    assert result["source_complete"] == result["all_sync_complete"]
    if phase in {"normal_wait", "cross_day_deadline", "cross_day_overdue"}:
        etf_partition = next(p for p in result["partitions"] if p["dataset"] == etf.dataset)
        assert etf_partition["due_at"] == datetime.combine(monday, time(8, 30), CN)
        assert etf_partition["overdue"] == (phase == "cross_day_overdue")


def test_newly_supported_contract_wakes_validation_not_facts_or_a_valid_verdict():
    from contextlib import nullcontext
    from types import SimpleNamespace
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    queries = []
    cursor = SimpleNamespace(execute=lambda query, params: queries.append((query, params)),
        fetchall=lambda: [{"dataset": "idx_anns", "target_date": date(2026, 10, 30)}])
    conn = SimpleNamespace(cursor=lambda **_: nullcontext(cursor))
    result = DailyIntegrityWorker._wake_supported_contracts(conn, ["idx_anns"], today=date(2026, 11, 6), limit=10)
    assert result == [{"dataset": "idx_anns", "target_date": date(2026, 10, 30)}]
    query, params = queries[0]
    assert "non_daily_dataset_contract" in query and "UNVERIFIED" in query
    assert "SKIP LOCKED" in query and "lease_until" in query and "LIMIT %s" in query
    assert "UPDATE market.data_sync_targets" in query
    assert "UPDATE market.dataset_date_refresh_audit" not in query
    assert "VALID'" not in query and "market.kline" not in query
    assert params[0:2] == (["idx_anns"], date(2026, 11, 6))
    assert set(params[2]) == {"stk_shock", "stk_high_shock", "stk_alert", "idx_anns", "stk_seasoned"}
    assert params[3] == 10
    assert "complete_current_event_query_required" in query and "NOT EXISTS" in query


def test_rearmed_contract_validation_gets_a_slot_without_increasing_worker_budget():
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    import inspect
    source = inspect.getsource(DailyIntegrityWorker.run_once)
    assert "_wake_supported_contracts" in source and "optional_input_contract" in source
    assert "woken" in source and "limit - len(woken)" in source
    assert inspect.signature(DailyIntegrityWorker.run_once).parameters["limit"].default == 10


@pytest.mark.parametrize("missing", [False, True])
@pytest.mark.parametrize("bad_price", [None, float("nan"), 0, -1, float("inf"), 10])
def test_stk_limit_validation_retains_physical_count_without_hiding_price_gaps(monkeypatch, bad_price, missing):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation, RULE_VERSION, SCOPE_VERSION
    day = date(2026, 11, 5)
    def read(_conn, query, _params=()):
        if isinstance(query, str) and "dataset='kline_daily_raw'" in query:
            return [{"data_revision": 1, "validated_revision": 1, "validation_status": "VALID",
                     "validation_id": "daily-valid", "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION}]
        return [{"ts_code": "000001.SZ", "pre_close": 10, "up_limit": 11, "down_limit": 9},
                {"ts_code": "000002.SZ", "pre_close": bad_price, "up_limit": 11, "down_limit": 9}]
    monkeypatch.setattr(validation, "rows", read)
    validator = validation.PhysicalValidator()
    monkeypatch.setattr(validator, "_traded", lambda *_: ["000001.SZ", "000002.SZ"] + (["000003.SZ"] if missing else []))
    result = validator.validate(None, Obligation("stk_limit", "daily_series", "09:10"), day, 1)
    assert result.checks["physical_rows"] == 2
    invalid = bad_price != 10
    assert result.state == (PartitionState.INCOMPLETE if missing or invalid else PartitionState.VALID)
    assert result.counts[0].missing == int(missing) and result.counts[0].invalid == int(invalid)
    assert {gap["classification"] for gap in result.gaps} == (
        ({"MISSING"} if missing else set()) | ({"INVALID"} if invalid else set()))


def test_history_validation_backoff_is_bounded_and_recent_data_stays_fast():
    from backend.services.data_integrity.repository import validation_retry_minutes
    today = date(2026, 11, 5)
    assert validation_retry_minutes(date(2026, 11, 4), today=today, unchanged=True, attempts=80) == 30
    assert validation_retry_minutes(date(2026, 5, 20), today=today, unchanged=False, attempts=80) == 30
    assert validation_retry_minutes(date(2026, 5, 20), today=today, unchanged=True, attempts=80) == 1440


@pytest.mark.parametrize("complete", [True, False])
def test_completed_provider_scan_rearms_validation_without_fact_changes(monkeypatch, complete):
    from backend.tests.test_dataset_refresh_audit import _FakeConn
    from backend.services.data_refresh_audit import DataRefreshAuditRepository
    from backend.services.data_integrity import repository
    calls = []
    monkeypatch.setattr(repository, "schema_installed", lambda _: True)
    monkeypatch.setattr(repository, "enqueue_validation", lambda *a, **kw: calls.append((a, kw)))
    conn = _FakeConn(fetchone_result=(3,))
    DataRefreshAuditRepository(conn_factory=lambda: conn).record_success(
        dataset="index_daily", trade_date=date(2026, 10, 28), row_count=1005,
        metadata={"provider_scan": {"entries": ["fact"]}, "provider_query_scope_complete": complete})
    assert len(calls) == 1 and calls[0][1] == {"source_completed": complete}


@pytest.mark.parametrize("reason", ["complete_source_scan_not_bound_to_revision",
    "row_count_seed_is_not_a_complete_source_scan", "index_quote_query_scope_incomplete"])
def test_unproven_source_scan_creates_exact_fetch_instead_of_endless_validation(monkeypatch, reason):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import Mock
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    import backend.services.data_sync_targets as targets
    repo = Mock()
    monkeypatch.setattr(targets, "DataSyncTargetRepository", lambda: repo)
    worker = DailyIntegrityWorker(repository=SimpleNamespace(transaction=lambda: nullcontext(object())))
    worker._repair_target(Obligation("index_daily", "daily_series", "16:50"), date(2026, 10, 28),
        ValidationResult(PartitionState.UNVERIFIED, (), {}, reason=reason))
    record = repo.upsert_target.call_args.args[0]
    assert record.dataset == "index_daily" and record.target_date == date(2026, 10, 28)
    assert record.target_scope == {"operation": "FETCH", "scope": "exact_fact_date"}


def test_historical_shenwan_reference_revalidation_does_not_create_or_reopen_fetch():
    from unittest.mock import Mock
    from backend.services.data_integrity.catalog import CN
    from backend.services.data_sync_targets import DataSyncTargetRecord, DataSyncTargetRepository

    from datetime import timedelta
    day = datetime.now(CN).date() - timedelta(days=1)
    provider = Mock(side_effect=AssertionError("historical reference must not queue a live source scan"))
    repo = DataSyncTargetRepository(provider)
    record = DataSyncTargetRecord(
        dataset="sw_sector", data_source="integrity_repair", target_date=day,
        target_scope={"operation": "FETCH", "scope": "exact_fact_date"},
        next_retry_at=datetime(2026, 12, 14, 4, tzinfo=CN),
        metadata={"integrity_dataset": "sw_index_member"},
    )

    assert repo.upsert_target(record) == {}
    provider.assert_not_called()


@pytest.mark.parametrize("dataset,expected", [("stk_alert", True), ("idx_anns", True), ("daily_basic", False)])
def test_missing_event_query_proof_requeues_source_not_a_false_valid(monkeypatch, dataset, expected):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import Mock
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    import backend.services.data_sync_targets as targets
    repo = Mock()
    monkeypatch.setattr(targets, "DataSyncTargetRepository", lambda: repo)
    worker = DailyIntegrityWorker(repository=SimpleNamespace(transaction=lambda: nullcontext(object())))
    worker._repair_target(Obligation(dataset, "event", "23:59"), date(2024, 4, 1),
        ValidationResult(PartitionState.UNVERIFIED, (), {}, reason="complete_current_event_query_required"))
    assert repo.upsert_target.called is expected
    if expected:
        record = repo.upsert_target.call_args.args[0]
        assert record.data_source == "integrity_repair" and record.target_status == "retry"
        assert record.target_date == date(2024, 4, 1)
        assert record.target_scope == {"operation": "FETCH", "scope": "exact_fact_date"}


@pytest.mark.parametrize("dataset,category,lag,clock,expected", [
    ("etf_share_size", "daily_series", 1, "2026-11-13T08:30:00+08:00", True),
    ("etf_share_size", "daily_series", 1, "2026-11-13T08:29:59+08:00", False),
    ("margin_detail", "daily_series", 1, "2026-11-13T19:10:00+08:00", True),
    ("stock_basic", "reference", 0, "2026-11-13T20:00:00+08:00", False),
    ("tushare_forecast_raw", "event", 0, "2026-11-13T20:00:00+08:00", False),
    ("not_a_registered_source", "daily_series", 0, "2026-11-13T20:00:00+08:00", False),
])
def test_unproven_dated_query_fetch_obeys_source_contract_and_publication_clock(
        monkeypatch, dataset, category, lag, clock, expected):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import Mock
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    import backend.services.data_sync_targets as targets
    repo = Mock()
    monkeypatch.setattr(targets, "DataSyncTargetRepository", lambda: repo)
    worker = DailyIntegrityWorker(repository=SimpleNamespace(transaction=lambda: nullcontext(object())))
    day = date(2026, 11, 12)
    ready = "19:10" if dataset == "margin_detail" else "08:30"
    worker._repair_target(Obligation(dataset, category, ready, lag), day,
        ValidationResult(PartitionState.UNVERIFIED, (), {}, reason="historical_source_query_unproven"),
        calendar={day: True, date(2026, 11, 13): True}, now=datetime.fromisoformat(clock))
    assert repo.upsert_target.called is expected
    if expected:
        record = repo.upsert_target.call_args.args[0]
        assert record.dataset == dataset and record.target_date == day
        assert record.target_scope == {"operation": "FETCH", "scope": "exact_fact_date"}


@pytest.mark.parametrize("calendar", [None, {}, {date(2026, 11, 12): False},
    {date(2026, 11, 12): True}])
def test_unproven_dated_query_keeps_unknown_calendar_unresolved(monkeypatch, calendar):
    from unittest.mock import Mock
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    import backend.services.data_sync_targets as targets
    repo = Mock()
    monkeypatch.setattr(targets, "DataSyncTargetRepository", lambda: repo)
    worker = DailyIntegrityWorker(repository=Mock())
    worker._repair_target(Obligation("etf_share_size", "daily_series", "08:30", 1),
        date(2026, 11, 12), ValidationResult(PartitionState.UNVERIFIED, (), {},
            reason="historical_source_query_unproven"), calendar=calendar,
        now=datetime.fromisoformat("2026-11-13T09:00:00+08:00"))
    assert not repo.upsert_target.called


@pytest.mark.skipif(__import__("os").environ.get("AISTOCK_INTEGRITY_DEV_TEST") != "1",
                    reason="explicit existing DEV opt-in")
def test_unproven_dated_query_dev_reuses_exact_target_and_rejects_stale_revision():
    import os
    from pathlib import Path
    from contextlib import nullcontext
    from types import SimpleNamespace
    import psycopg2
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    from scripts.prepare_canonical_pit_monthly import _load_database_config
    cfg = _load_database_config("dev", Path(os.environ["AISTOCK_INTEGRITY_ENV_FILE"]))
    assert cfg.dbname == "aistock_dev" and cfg.port == 5433 and cfg.host in {"127.0.0.1", "localhost"}
    conn = psycopg2.connect(host=cfg.host, port=cfg.port, dbname=cfg.dbname,
                           user=cfg.user, password=cfg.password, options="-c statement_timeout=10000")
    day, next_day = date(2099, 1, 5), date(2099, 1, 6)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM market.dataset_date_refresh_audit WHERE dataset='etf_share_size' AND trade_date=%s", (day,))
            assert cur.fetchone() is None
            cur.execute("SELECT 1 FROM market.data_sync_targets WHERE dataset='etf_share_size' AND target_date=%s", (day,))
            assert cur.fetchone() is None
            cur.execute("""INSERT INTO market.dataset_date_refresh_audit(dataset,trade_date,data_source,status,
                validation_status,data_revision) VALUES('etf_share_size',%s,'canonical_db','failed','UNVERIFIED',7)""", (day,))
        worker = DailyIntegrityWorker(repository=SimpleNamespace(transaction=lambda: nullcontext(conn)))
        obligation = Obligation("etf_share_size", "daily_series", "08:30", 1)
        result = ValidationResult(PartitionState.UNVERIFIED, (), {}, reason="historical_source_query_unproven")
        kwargs = dict(calendar={day: True, next_day: True},
                      now=datetime(2099, 1, 6, 9, tzinfo=__import__("zoneinfo").ZoneInfo("Asia/Shanghai")))
        worker._repair_target(obligation, day, result, revision=6, **kwargs)
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM market.data_sync_targets WHERE dataset='etf_share_size' AND target_date=%s", (day,))
            assert cur.fetchone()[0] == 0
        worker._repair_target(obligation, day, result, revision=7, **kwargs)
        with conn.cursor() as cur:
            cur.execute("SELECT target_id,next_retry_at FROM market.data_sync_targets WHERE dataset='etf_share_size' AND target_date=%s", (day,))
            original = cur.fetchone()
        worker._repair_target(obligation, day, result, revision=7, **kwargs)
        with conn.cursor() as cur:
            cur.execute("SELECT target_id,next_retry_at FROM market.data_sync_targets WHERE dataset='etf_share_size' AND target_date=%s", (day,))
            assert cur.fetchall() == [original]  # no duplicate and no retry deadline starvation
            cur.execute("SELECT validation_status,data_revision FROM market.dataset_date_refresh_audit WHERE dataset='etf_share_size' AND trade_date=%s", (day,))
            assert cur.fetchone() == ("UNVERIFIED", 7)
    finally:
        conn.rollback()
        conn.close()


def test_fair_validation_query_uses_only_the_small_target_ledger():
    import ast
    import inspect
    import textwrap
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    tree = ast.parse(textwrap.dedent(inspect.getsource(DailyIntegrityWorker.run_once)))
    query = next(n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
                 and isinstance(n.value, str) and n.value.startswith("WITH due AS"))
    assert "ROW_NUMBER() OVER (PARTITION BY dataset" in query
    assert "dataset_rank" in query and "LIMIT %s" in query
    assert "market.kline" not in query and "market.sector_data" not in query
    assert inspect.signature(DailyIntegrityWorker.run_once).parameters["limit"].default == 10
    assert inspect.signature(DailyIntegrityWorker.run_once).parameters["budget_seconds"].default == 45


@pytest.mark.skipif(__import__("os").environ.get("AISTOCK_INTEGRITY_DEV_TEST") != "1", reason="explicit existing DEV opt-in")
def test_fair_validation_native_dev_plan_does_not_starve_recent_partitions():
    import ast
    import inspect
    import json
    import os
    from pathlib import Path
    import textwrap
    from datetime import timedelta
    import psycopg2
    from psycopg2.extras import execute_values
    from scripts.prepare_canonical_pit_monthly import _load_database_config
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    c = _load_database_config("dev", Path(os.environ["AISTOCK_INTEGRITY_ENV_FILE"]))
    assert c.port == 5433 and c.dbname == "aistock_dev" and c.host in {"localhost", "127.0.0.1"}
    tree = ast.parse(textwrap.dedent(inspect.getsource(DailyIntegrityWorker.run_once)))
    query = next(n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
                 and isinstance(n.value, str) and n.value.startswith("WITH due AS"))
    query = query.replace("market.data_sync_targets", "pg_temp.integrity_worker_queue")
    conn = psycopg2.connect(host=c.host, port=c.port, dbname=c.dbname, user=c.user, password=c.password,
        options="-c statement_timeout=3000 -c lock_timeout=1000", application_name="BUG-2176-DEV-queue-plan")
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE integrity_worker_queue (LIKE market.data_sync_targets INCLUDING DEFAULTS) ON COMMIT DROP")
            values = [(f"old_{i}", "adj_factor", date(2010, 1, 1)+timedelta(days=i), "retry", f"old_key_{i}") for i in range(2000)]
            values += [("new_announcement", "anns_metadata", date(2026, 11, 4), "pending", "new_ann"),
                       ("new_basic", "bak_basic", date(2026, 11, 4), "pending", "new_basic")]
            execute_values(cur, """INSERT INTO pg_temp.integrity_worker_queue
                (target_id,dataset,target_date,target_status,target_key_sha256,data_source,target_scope,priority,next_retry_at)
                VALUES %s""", [(a,b,c,d,e,"canonical_db",'{"operation":"VALIDATE_ONLY"}',50,"2026-01-01") for a,b,c,d,e in values])
            params = (date(2026, 11, 5), ["adj_factor", "anns_metadata", "bak_basic"], 10)
            cur.execute("""SELECT dataset FROM pg_temp.integrity_worker_queue WHERE target_date<=%s
                ORDER BY (dataset=ANY(%s::text[])) DESC,priority,COALESCE(next_retry_at,created_at),target_date LIMIT %s""", params)
            assert {r[0] for r in cur.fetchall()} == {"adj_factor"}
            cur.execute(query, params)
            selected = cur.fetchall()
            assert {r[0] for r in selected[:3]} == {"adj_factor", "anns_metadata", "bak_basic"}
            cur.execute("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + query, params)
            plan = cur.fetchone()[0][0]
            assert plan["Execution Time"] < 1000
            print(json.dumps({"queued": len(values), "selected": len(selected), "execution_ms": plan["Execution Time"]}))
    finally:
        conn.rollback()
        conn.close()


@pytest.mark.parametrize("dataset", ["tushare_forecast_raw", "tushare_express_raw", "tushare_fina_indicator_raw"])
def test_raw_financial_scans_share_supported_stock_scope_without_rewriting_legacy_hash(dataset):
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    from backend.services.data_integrity.contracts import digest
    from backend.services.data_integrity.provider import scoped_scan_entries
    spec = DATASET_REGISTRY[dataset]
    supported = {"source_record_key": f"{dataset}:000001.SZ:20261028:20260930", "source_row_hash": "a"*64}
    excluded = {"source_record_key": f"{dataset}:920306.BJ:20261028:20260930", "source_row_hash": "b"*64}
    scan = provider_scan(spec, [supported, excluded], parameters={"period": "20260930"})
    assert len(scan["entries"]) == 1
    scan["entries"].append({"key": [excluded[k] for k in spec.primary_keys]})
    scan["scan_sha256"] = digest({k: v for k, v in scan.items() if k != "scan_sha256"})
    original = digest(scan)
    assert len(scoped_scan_entries(spec, scan)) == 1
    assert verify_scan(spec, scan, [supported]) == ([], [])
    missing, invalid = verify_scan(spec, scan, [])
    assert missing == [[supported[k] for k in spec.primary_keys]] and invalid == []
    assert digest(scan) == original
    unknown = {**excluded, "source_record_key": "opaque:" + excluded["source_record_key"]}
    unknown_scan = provider_scan(spec, [unknown], parameters={})
    assert verify_scan(spec, unknown_scan, [])[0] == [[unknown[k] for k in spec.primary_keys]]


@pytest.mark.parametrize("value,expected", [(0, True), (Decimal("0"), True), (None, False),
    (float("nan"), False), (Decimal("NaN"), False), (float("inf"), False), (True, False), ("1", False)])
def test_field_finite_contract_distinguishes_real_zero(value, expected):
    assert finite_number(value) == expected
    assert not finite_number(value, positive=True) if value == 0 else True


def test_disjoint_counts_and_no_unknown_to_zero():
    assert CheckCounts("stock_date", 3, 2, 1, 0, 0, 0).complete
    assert not CheckCounts("stock_date", None, 2, None, None, None, None).complete
    with pytest.raises(ValueError, match="partition"):
        CheckCounts("stock_date", 3, 3, 1, 0, 0, 0)
    with pytest.raises(ValueError, match="non-vacuous"):
        ValidationResult(PartitionState.VALID, (), {})


@pytest.mark.parametrize("code,day", [
    ("000787.SZ", date(2008, 9, 25)),
    ("000805.SZ", date(2009, 12, 31)),
    ("600680.SH", date(2018, 10, 10)),
])
def test_dated_adj_factor_suspension_requires_disclosure_and_yields_to_trades(monkeypatch, code, day):
    from backend.services.data_integrity import validation
    from backend.data_service.security_source_identity import load_default_security_source_identity_manifest

    authority = load_default_security_source_identity_manifest()
    monkeypatch.setattr(validation, "rows", lambda *_: [])
    evidence = validation.adj_factor_suspension_evidence(object(), day, {code, "000001.SZ"}, authority)
    assert set(evidence) == {code}
    assert validation.adj_factor_suspension_evidence(object(), date(2026, 11, 25), {code}, authority) == {}
    result = validation.adj_factor_result({code, "000001.SZ"}, {"000001.SZ": {"adj_factor": 1}},
                                         {"status": "PARTIAL", "failed_symbols": [code]},
                                         suspension_evidence=evidence)
    assert result.state.value == "VALID" and result.counts[0].legal_na == 1 and result.gaps == ()
    invalid = validation.adj_factor_result({code}, {code: {"adj_factor": 0}}, suspension_evidence=evidence)
    assert invalid.state.value == "INCOMPLETE" and invalid.counts[0].invalid == 1
    alias = authority.resolve(code, day, "market.kline_daily_raw").source_ts_code
    monkeypatch.setattr(validation, "rows", lambda _conn, query, _params: [{"ts_code": alias}]
                        if "market.kline_daily_raw" in query else [])
    assert validation.adj_factor_suspension_evidence(object(), day, {code}, authority) == {}


@pytest.mark.parametrize("state,failed,expected", [
    ("COMPLETE", [], PartitionState.VALID),
    ("PARTIAL", ["300506.SZ"], PartitionState.INCOMPLETE),
    ("PARTIAL", ["688109.SH"], PartitionState.VALID),
    ("RUNNING", [], PartitionState.UNVERIFIED),
    ("INTERRUPTED", [], PartitionState.UNVERIFIED),
])
def test_adj_factor_baseline_conflict_is_not_hidden_by_positive_latest_value(state, failed, expected):
    from backend.services.data_integrity.validation import adj_factor_result
    result = adj_factor_result({"300506.SZ"}, {"300506.SZ": {"adj_factor": 1}},
                               {"status": state, "failed_symbols": failed})
    assert result.state == expected


def test_dirty_revision_or_rule_never_reuses_old_green():
    row = {"data_revision": 8, "validated_revision": 8, "scope_version": "s1", "rule_version": "r1",
           "validation_status": "VALID", "validation_id": "v1"}
    assert effective_partition(row, scope_version="s1", rule_version="r1")["source_complete"]
    for changed in ({"data_revision": 9}, {"rule_version": "r2"}, {"validation_id": None},
                    {"data_revision": -1, "validated_revision": -1}, {"validation_id": ""}):
        result = effective_partition({**row, **changed}, scope_version="s1", rule_version="r1")
        assert result["state"] == "UNVERIFIED" and not result["source_complete"]


@pytest.mark.parametrize("dataset", ["bak_basic", "cyq_perf"])
def test_dense_panel_legacy_scan_green_is_not_current_traded_scope(dataset):
    from backend.services.data_integrity.catalog import SCOPE_VERSION, RULE_VERSION
    row = {"dataset": dataset, "data_revision": 1, "validated_revision": 1,
           "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION,
           "validation_status": "VALID", "validation_id": "old-provider-scan",
           "metadata": {"validation": {"checks": {"provider": "tushare"}}}}
    old = effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
    assert old["state"] == "UNVERIFIED" and not old["source_complete"]
    row["metadata"]["validation"]["checks"]["coverage_basis"] = "independent_dated_traded_stock_keys"
    assert effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)["source_complete"]
    row["validation_status"] = "INCOMPLETE"
    assert not effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)["source_complete"]
    row.update(dataset="index_daily", validation_status="VALID", metadata={})
    assert effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)["source_complete"]


@pytest.mark.parametrize("metadata", [None, "invalid", {"validation": []}, {"validation": {"checks": "invalid"}}])
def test_malformed_dense_validation_metadata_is_unknown_not_green_or_api_error(metadata):
    row = {"dataset": "bak_basic", "data_revision": 1, "validated_revision": 1,
           "scope_version": "s1", "rule_version": "r1", "validation_status": "VALID",
           "validation_id": "old", "metadata": metadata}
    assert effective_partition(row, scope_version="s1", rule_version="r1")["state"] == "UNVERIFIED"


@pytest.mark.parametrize("parts,expected", [([], "UNVERIFIED"),
    ([{"state": "VALID", "source_complete": True}], "COMPLETE"),
    ([{"state": "WAIT_UPSTREAM"}], "IN_PROGRESS"),
    ([{"state": "INCOMPLETE"}, {"state": "VERIFYING"}], "PARTIAL"),
    ([{"state": "WAIT_UPSTREAM", "overdue": True}], "PARTIAL"),
    ([{"state": "UNVERIFIED", "overdue": True}], "UNVERIFIED"),
    ([{"state": "ERROR"}, {"state": "INCOMPLETE"}], "ERROR")])
def test_day_state_precedence(parts, expected):
    assert aggregate_day(parts, trading_day=True)["state"] == expected
    assert aggregate_day(parts, trading_day=False)["state"] == "NOT_TRADING"
    assert aggregate_day(parts, trading_day=True, future=True)["state"] == "UNVERIFIED"


def test_legacy_release_without_pins_is_unknown_not_missing():
    d = date(2026, 10, 1)
    assert release_contains_revision({}, None, cutoff=d, fact_date=d) is None
    assert release_contains_revision({}, [], cutoff=d, fact_date=d) is False


def test_independent_provider_keys_detect_missing_row_not_only_count():
    facts = [{"ts_code": "000001.SZ", "trade_date": "20260930", "circ_mv": 10},
             {"ts_code": "000002.SZ", "trade_date": "20260930", "circ_mv": None}]
    scan = provider_scan(DAILY_BASIC, facts, parameters={"trade_date": "20260930"})
    missing, invalid = verify_scan(DAILY_BASIC, scan, [facts[0], {**facts[1], "ts_code": "000003.SZ"}])
    assert len(missing) == 1 and not invalid
    # No provider-value equality gate over an independently corrected DB fact.
    assert verify_scan(DAILY_BASIC, scan, [{**r, "circ_mv": 25} for r in facts]) == ([], [])
    with pytest.raises(ValueError, match="identity differs"):
        verify_scan(DAILY_BASIC, {**scan, "complete": False}, facts)


def test_formally_nullable_source_identity_not_fabricated():
    value = {"ts_code": "600000.SH", "end_date": "20251231", "ann_date": None, "div_proc": "实施"}
    scan = provider_scan(DIVIDEND, [value], parameters={"ex_date": "20260630"})
    assert None in scan["entries"][0]["key"]
    assert verify_scan(DIVIDEND, scan, [value]) == ([], [])


def test_daily_basic_admission_ratio_is_not_zero_gap_certification():
    from backend.services.data_integrity.validation import daily_basic_result
    from backend.services.tushare_sync_engine import DAILY_BASIC_REQUIRED_FIELDS
    facts = {f"{index:06}.SZ": dict.fromkeys(DAILY_BASIC_REQUIRED_FIELDS, 1) for index in range(20)}
    facts["000001.SZ"]["volume_ratio"] = None
    result = daily_basic_result(facts, facts)
    assert result.checks["coverage"]["required_fields_ratio"] == .95
    assert result.state == PartitionState.INCOMPLETE
    count = next(c for c in result.counts if c.unit == "field_cell:volume_ratio")
    assert count.missing == 1 and count.valid == 19
    facts["000001.SZ"]["volume_ratio"] = 0  # Real zero is valid, not a fabricated fill.
    facts["000001.SZ"]["dv_ratio"] = None  # Formally nullable valuation.
    assert daily_basic_result(facts, facts).state == PartitionState.VALID
    facts["000001.SZ"]["circ_mv"] = float("nan")
    assert daily_basic_result(facts, facts).state == PartitionState.INCOMPLETE


def test_traded_scope_reuses_shared_legacy_code_normalization():
    from backend.services.data_integrity.validation import PhysicalValidator
    from backend.data_service.security_source_identity import load_default_security_source_identity_manifest
    authority = load_default_security_source_identity_manifest()
    codes = PhysicalValidator._canonical_raw_codes(authority,
        ["SZ000001 ", "000001.SZ", "sh600000", "SZ200002", "SH900901"], date(2026, 2, 9))
    assert codes == {"000001.SZ", "600000.SH"}
    assert {authority.resolve(code, date(2026, 2, 9), "market.daily_basic").source_ts_code for code in codes} == codes
    with pytest.raises(ValueError, match="canonical_ts_code is invalid"):
        for code in PhysicalValidator._canonical_raw_codes(authority, ["bad-symbol"], date(2026, 2, 9)):
            authority.resolve(code, date(2026, 2, 9), "market.daily_basic")


@pytest.mark.parametrize("dataset", ["cyq_perf", "bak_basic"])
@pytest.mark.parametrize("mutation", ["valid", "zero", "missing", "nan", "missing_feature", "dependency"])
def test_dense_historical_facts_use_traded_keys_not_sparse_scan_receipts(monkeypatch, dataset, mutation):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation, SCOPE_VERSION, RULE_VERSION
    validator = validation.PhysicalValidator()
    partition = {"data_revision": 1, "validated_revision": 1, "scope_version": SCOPE_VERSION,
                 "rule_version": RULE_VERSION, "validation_status": "VALID", "validation_id": "raw-valid"}
    if mutation == "dependency":
        partition["data_revision"] = 2
    fact = {"ts_code": "000001.SZ", "weight_avg": 2, "cost_50pct": 2, "winner_rate": 0,
            "his_low": 1, "his_high": 3, "cost_15pct": 1, "cost_85pct": 3}
    if mutation == "nan":
        fact["weight_avg"] = float("nan")
    if mutation == "zero":
        fact["cost_50pct"] = 0  # A finite provider zero is not a missing cell.
    if mutation == "missing_feature":
        fact["his_high"] = None
    facts = [] if mutation == "missing" else [fact]
    monkeypatch.setattr(validation, "rows", lambda _c, q, _p=(): [partition]
        if "dataset_date_refresh_audit" in str(q) else facts)
    monkeypatch.setattr(validator, "_traded", lambda *_a: {"000001.SZ"})
    monkeypatch.setattr("backend.services.data_integrity.stock_scope.delisting_panel_exclusions", lambda *_a: {})
    monkeypatch.setattr(validator, "_scan_contract", lambda *_a: pytest.fail("dense facts must not require a source scan"))
    result = validator.validate(None, Obligation(dataset, "daily_series", "21:00"), date(2025, 8, 22), 0)
    expected = (PartitionState.UNVERIFIED if mutation == "dependency" else PartitionState.INCOMPLETE
                if mutation == "missing" or mutation in {"nan", "missing_feature"} and dataset == "cyq_perf" else PartitionState.VALID)
    assert result.state == expected


def test_daily_basic_only_proven_new_listing_ratio_na_is_legal():
    from backend.services.data_integrity.validation import daily_basic_result
    from backend.services.tushare_sync_engine import DAILY_BASIC_REQUIRED_FIELDS
    facts = {"301718.SZ": dict.fromkeys(DAILY_BASIC_REQUIRED_FIELDS, 1)}
    facts["301718.SZ"]["volume_ratio"] = None
    proof = {"301718.SZ": {"list_date": "2026-10-22", "listed_trading_days": 5}}
    result = daily_basic_result(facts, facts, volume_ratio_warmup=proof)
    assert result.state == PartitionState.VALID
    count = next(c for c in result.counts if c.unit == "field_cell:volume_ratio")
    assert count.legal_na == 1 and count.missing == 0 and count.valid == 0
    assert facts["301718.SZ"]["volume_ratio"] is None
    assert daily_basic_result(facts, facts).state == PartitionState.INCOMPLETE
    facts["301718.SZ"]["circ_mv"] = None
    assert daily_basic_result(facts, facts, volume_ratio_warmup=proof).state == PartitionState.INCOMPLETE
    facts["301718.SZ"]["circ_mv"] = 1
    facts["301718.SZ"]["volume_ratio"] = float("nan")
    assert daily_basic_result(facts, facts, volume_ratio_warmup=proof).state == PartitionState.VALID
    assert daily_basic_result(facts, facts).state == PartitionState.INCOMPLETE
    from decimal import Decimal
    facts["301718.SZ"]["volume_ratio"] = Decimal("NaN")
    assert daily_basic_result(facts, facts, volume_ratio_warmup=proof).state == PartitionState.VALID
    facts["301718.SZ"]["volume_ratio"] = float("inf")
    assert daily_basic_result(facts, facts, volume_ratio_warmup=proof).state == PartitionState.INCOMPLETE
    assert daily_basic_result(facts, {}, volume_ratio_warmup=proof).state == PartitionState.INCOMPLETE


@pytest.mark.parametrize("events,expected", [
    ([], 240), ([("S", None)], 0), ([("R", None)], 240),
    ([("S", "13:00-15:00")], 120), ([("S", "10:00-10:30")], 210),
    ([("S", "13:00-9:30")], None), ([("S", "09:30-09:30")], None),
    ([("S", None), ("R", None)], None),
])
def test_shared_suspension_minutes_keep_real_unknown_and_regular_boundaries(events, expected):
    from backend.data_service.suspension_day_authority import required_minute_end_times
    day = date(2026, 9, 1)
    rows = [{"ts_code": "000001.SZ", "trade_date": day, "suspend_type": kind, "suspend_timing": timing}
            for kind, timing in events]
    authority = {"schema_version": "aistock_suspension_day_authority_v1",
                 "policy": "provider_events_with_disclosure_resolution_v1", "entries": []}
    result = required_minute_end_times("000001.SZ", day, rows, authority=authority)
    assert (len(result) if result is not None else None) == expected
    if events == [("S", "10:00-10:30")]:
        assert time(10, 0) in result and time(10, 30) not in result and time(10, 31) in result


def test_raw_counts_are_disjoint_and_full_day_suspension_is_legal_na(monkeypatch):
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.data_integrity.validation import PhysicalValidator
    validator = PhysicalValidator()
    class Raw:
        def _raw_date_observation(self, *_a, **_kw):
            return 2, None, {"expected_symbols": 2, "incomplete_symbols": 1,
                "expected_symbol_keys": ["000001.SZ", "000002.SZ"], "legal_na_symbols": ["000003.SZ"],
                "missing_symbols": ["000001.SZ"], "invalid_symbols": ["000001.SZ"]}
    monkeypatch.setattr(validator, "_raw_scheduler", lambda *_a, **_kw: Raw())
    result = validator.validate(None, Obligation("kline_daily_raw", "daily_series", "16:10"), date(2026, 9, 1), 1)
    assert result.counts[0] == CheckCounts("security_date", 3, 1, 1, 0, 1, 0)
    assert result.state == PartitionState.INCOMPLETE


def test_consumer_not_blocked_by_unused_delayed_dataset_and_unknown_not_ready():
    day = date(2026, 10, 23)
    dependency = ConsumerDependencies(("adj_factor",), ("factor",), 1, "frozen-input")
    row = {"data_revision": 1, "validated_revision": 1, "scope_version": "full_provider_fact_scope_v1",
           "rule_version": "existing_dataset_quality_contracts_v1", "validation_id": "v1", "validation_status": "VALID"}
    partitions = {(day, "adj_factor"): row, (day, "margin_detail"): {"validation_status": "WAIT_UPSTREAM"}}
    result = project_readiness(dependency, [day], partitions, pit_binding={"activation_generation": 3})
    assert result["consumer_ready"] and result["prediction_ready"]
    assert not result["prediction_started"]
    partitions[(day, "adj_factor")] = {**row, "data_revision": 2}
    assert not project_readiness(dependency, [day], partitions, pit_binding={"activation_generation": 3})["consumer_ready"]
    assert project_readiness(None, [], {}, pit_binding=None)["state"] == "UNKNOWN"


@pytest.mark.parametrize("previous,expected", [({}, "HISTORICAL_VERIFIED"),
    ({"ever_complete": True, "ever_incomplete": True, "gap_since_complete": False}, "SOURCE_REVISED"),
    ({"ever_complete": True, "gap_since_complete": True}, "RECOVERED")])
def test_completion_distinguishes_historical_verification_revision_and_actual_recovery(previous, expected):
    kind, on_time = completion_kind(previous, as_of=datetime.now(timezone.utc), due_at=None, timing_known=False)
    assert kind == expected and on_time is None


@pytest.mark.parametrize("state", [PartitionState.UNVERIFIED, PartitionState.VALID])
def test_index_request_catalogue_is_not_a_required_quote_universe(monkeypatch, state):
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.data_integrity.validation import PhysicalValidator
    validator = PhysicalValidator()
    result = ValidationResult(state, (CheckCounts("contract_check", 1, 1 if state == PartitionState.VALID else 0,
        0, 0, 0, 1 if state == PartitionState.UNVERIFIED else 0),), {})
    monkeypatch.setattr(validator, "_scan_contract", lambda *_a: result)
    assert validator.validate(None, Obligation("index_daily", "daily_series", "16:50"), date(2026, 10, 27), 1) is result


@pytest.mark.parametrize("mutation,expected", [("valid", PartitionState.VALID),
    ("close_only", PartitionState.VALID), ("nullable_volume", PartitionState.VALID),
    ("nan_open", PartitionState.INCOMPLETE), ("zero_open", PartitionState.INCOMPLETE),
    ("negative_volume", PartitionState.INCOMPLETE), ("null_close", PartitionState.INCOMPLETE),
    ("missing", PartitionState.INCOMPLETE), ("nan", PartitionState.INCOMPLETE),
    ("partial_query", PartitionState.UNVERIFIED), ("old_revision", PartitionState.UNVERIFIED)])
def test_index_complete_query_keys_and_finite_quotes_are_both_required(monkeypatch, mutation, expected):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    day = date(2026, 10, 27)
    facts = [{"ts_code": code, "trade_date": day, "open": 1, "high": 2, "low": 1,
              "close": 2, "vol": 0, "amount": 0} for code in ["000300.SH", "000985.CSI"]]
    scan = provider_scan(INDEX_DAILY, facts, parameters={"index_markets": None})
    source = {"status": "success", "quality_status": "ok", "data_source": "tushare",
        "metadata": {"integrity_observed_revision": 1, "provider_query_scope_complete": mutation != "partial_query",
                     "provider_scan": scan}}
    actual = [dict(r) for r in facts]
    if mutation == "missing":
        actual.pop()
    if mutation == "nan":
        actual[0]["close"] = float("nan")
    if mutation == "close_only":
        actual[0].update(open=None, high=None, low=None, vol=None, amount=None)
    if mutation == "nullable_volume":
        actual[0].update(vol=None, amount=None)
    if mutation == "nan_open":
        actual[0]["open"] = float("nan")
    if mutation == "zero_open":
        actual[0]["open"] = 0
    if mutation == "negative_volume":
        actual[0]["vol"] = -1
    if mutation == "null_close":
        actual[0]["close"] = None
    if mutation == "old_revision":
        source["metadata"]["integrity_observed_revision"] = 0
    monkeypatch.setattr(validation, "rows", lambda _c, query, _p=(): [source]
        if "dataset_date_refresh_audit" in str(query) else actual)
    result = validation.PhysicalValidator()._scan_contract(None, Obligation("index_daily", "daily_series", "16:50"), day, 1)
    assert result.state == expected
    if mutation == "valid":
        assert result.checks["coverage_basis"] == "complete_query_returned_keys_not_catalogue_availability"
    if mutation in {"close_only", "nullable_volume"}:
        assert result.checks["quote_field_contract"]["required_fields"] == ["close"]
        assert result.counts[-1].legal_na == (5 if mutation == "close_only" else 2)
def test_stock_fact_scope_is_shsz_not_pit_buy_eligibility():
    from backend.services.data_integrity.stock_scope import (
        filter_stock_rows, is_supported_stock_code, stock_exchange_selection, stock_scope_sql,
    )
    assert all(is_supported_stock_code(c) for c in ['000001.SZ', 'SH600000', '300001.SZ', '688001.SH'])
    assert not any(is_supported_stock_code(c) for c in ['920296.BJ', 'BJ430047', '200001.SZ', '900901.SH'])
    # No ST/IPO/exit-period admission check is allowed in a quote fact scope.
    rows = [{'ts_code': '000001.SZ', 'name': '*ST sample'}, {'ts_code': '920296.BJ'},
            {'ts_code': 'BJ430047'}, {'ts_code': '200001.SZ'}, {'ts_code': 'bad-source-key'}]
    assert filter_stock_rows(rows) == [rows[0], rows[-1]]  # malformed facts still reach existing errors
    assert stock_exchange_selection(['all']) == ['sh', 'sz']
    assert stock_exchange_selection(['bj']) == []
    assert 'BJ' not in stock_scope_sql('k.ts_code')
    from backend.services.sector_data_builder import sector_fact_comparison_sql
    assert stock_scope_sql() in sector_fact_comparison_sql()


def test_legacy_provider_scan_bse_keys_do_not_become_required_stock_facts():
    from backend.services.data_integrity.contracts import digest
    from backend.services.data_integrity.provider import provider_scan, verify_scan
    from backend.services.tushare_dataset_specs import DAILY_BASIC, INDEX_DAILY
    facts = [{'ts_code': '000001.SZ', 'trade_date': '20261028'},
             {'ts_code': '920296.BJ', 'trade_date': '20261028'}]
    scan = provider_scan(DAILY_BASIC, facts, parameters={})
    assert len(scan['entries']) == 1
    # A genuine old completed scan may contain BSE. Verify its original digest,
    # then apply supported scope; never rewrite the old signed source identity.
    scan['entries'].append({'key': ['2026-10-28', '920296.BJ']})
    scan['scan_sha256'] = digest({k: v for k, v in scan.items() if k != 'scan_sha256'})
    assert verify_scan(DAILY_BASIC, scan, facts[:1]) == ([], [])
    assert verify_scan(DAILY_BASIC, scan, []) == ([['2026-10-28', '000001.SZ']], [])
    index = provider_scan(INDEX_DAILY, facts, parameters={})
    assert len(index['entries']) == 2  # never apply an equity scope to index catalogues


class Cursor:
    def __init__(self, records):
        self.records = records
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, statement, parameters):
        self.calls.append((statement, parameters))

    def fetchall(self):
        return self.records


class Connection:
    def __init__(self, records=()):
        self.query = Cursor(records)

    def cursor(self):
        return self.query


def _legacy_completion(day, dataset="stock_st", api="stock_st", mode="by_date", count=1):
    source = {"dataset": dataset, "trade_date": day, "data_source": "tushare", "status": "success",
        "quality_status": "ok" if count else "empty_valid", "row_count": count,
        "job_id": "job-legacy", "refreshed_at": datetime(2026, 10, 19, 12, tzinfo=timezone.utc),
        "metadata": {"mode": mode, "tushare_api": api}}
    job = {"job_id": "job-legacy", "status": "success", "summary": {"dataset": dataset,
        "start_date": str(day), "end_date": str(day), "stats": {"dataset": dataset,
            "job_id": "job-legacy", "total_batches": 1, "success_batches": 1, "failed_batches": 0,
            "error": None}}}
    return source, job


def test_legacy_partition_requires_real_complete_job_and_physical_validation():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_ST
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day)
    facts = [{"ts_code": "000001.SZ", "ann_date": day}]
    result = legacy_completion_result(STOCK_ST, day, 0, source, job, facts)
    assert result.state == PartitionState.VALID
    assert result.checks['coverage_basis'] == 'completed_legacy_job_current_database_partition'
    assert result.checks['historical_vintage_proven'] is False
    assert 'provider_scan' not in source['metadata']
    missing = legacy_completion_result(STOCK_ST, day, 0, source, job, [])
    assert missing.state == PartitionState.INCOMPLETE and missing.counts[0].missing == 1
    bad = legacy_completion_result(STOCK_ST, day, 0, source, job, [{"ts_code": None, "ann_date": day}])
    assert bad.state == PartitionState.INCOMPLETE and bad.counts[-1].invalid == 1


def _legacy_dated_attempt(day):
    return {'attempt_id': 'dsa-completed-date', 'dataset': 'suspend_d', 'data_source': 'tushare',
        'target_date': day, 'target_scope': {'query_mode': 'by_date'}, 'job_id': 'job-legacy',
        'status': 'reconciled', 'trigger_source': 'tushare_sync_engine',
        'finished_at': datetime(2026, 10, 19, 12, 0, 1, tzinfo=timezone.utc),
        'rows_observed': 1, 'error_message': None, 'context_json': {'quality_status': 'ok'}}


def test_legacy_completed_date_survives_later_parent_timeout():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import SUSPEND_D
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'suspend_d', 'suspend_d')
    job.update(status='timeout', summary={'dataset': 'suspend_d', 'start_date': str(day),
        'end_date': '2026-10-22', 'error': 'scheduler_stale_running_reconciliation'})
    facts = [{'ts_code': '000001.SZ', 'trade_date': day, 'suspend_type': 'S', 'suspend_timing': None}]
    attempt = _legacy_dated_attempt(day)
    result = legacy_completion_result(SUSPEND_D, day, 0, source, job, facts, attempt=attempt)
    assert result.state == PartitionState.VALID
    assert result.checks['legacy_partition_attempt_id'] == attempt['attempt_id']
    assert result.checks['legacy_parent_job_status'] == 'timeout'
    assert result.checks['historical_vintage_proven'] is False
    assert source['metadata'] == {'mode': 'by_date', 'tushare_api': 'suspend_d'}
    assert job['status'] == 'timeout'


@pytest.mark.parametrize('mutation', ['wrong_day', 'wrong_job', 'wrong_dataset', 'wrong_provider',
    'wrong_mode', 'wrong_trigger', 'failed', 'missing_finish', 'old_finish', 'count_mismatch',
    'bool_count', 'quality_failure', 'error', 'new_revision', 'changed_source', 'partial_source',
    'wrong_job_range', 'missing_attempt', 'missing_job'])
def test_legacy_partition_attempt_never_masks_unproven_scope(mutation):
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import SUSPEND_D
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'suspend_d', 'suspend_d')
    job['status'] = 'timeout'
    attempt, revision = _legacy_dated_attempt(day), 0
    if mutation == 'wrong_day':
        attempt['target_date'] = date(2026, 10, 20)
    elif mutation == 'wrong_job':
        attempt['job_id'] = 'other-job'
    elif mutation == 'wrong_dataset':
        attempt['dataset'] = 'stock_st'
    elif mutation == 'wrong_provider':
        attempt['data_source'] = 'physical_audit_seed'
    elif mutation == 'wrong_mode':
        attempt['target_scope'] = {'query_mode': 'by_period'}
    elif mutation == 'wrong_trigger':
        attempt['trigger_source'] = 'manual'
    elif mutation == 'failed':
        attempt['status'] = 'retry'
    elif mutation == 'missing_finish':
        attempt['finished_at'] = None
    elif mutation == 'old_finish':
        attempt['finished_at'] = datetime(2026, 10, 18, tzinfo=timezone.utc)
    elif mutation == 'count_mismatch':
        attempt['rows_observed'] = 0
    elif mutation == 'bool_count':
        attempt['rows_observed'] = True
    elif mutation == 'quality_failure':
        attempt['context_json']['quality_status'] = 'low_coverage'
    elif mutation == 'error':
        attempt['error_message'] = 'query failed'
    elif mutation == 'new_revision':
        revision = 1
    elif mutation == 'changed_source':
        source['metadata']['integrity_observed_revision'] = 0
    elif mutation == 'partial_source':
        source['metadata']['pagination_complete'] = False
    elif mutation == 'wrong_job_range':
        job['summary']['end_date'] = '2026-10-18'
    elif mutation == 'missing_attempt':
        attempt = None
    elif mutation == 'missing_job':
        job = None
    result = legacy_completion_result(SUSPEND_D, day, revision, source, job,
        [{'ts_code': '000001.SZ', 'trade_date': day, 'suspend_type': 'S', 'suspend_timing': None}], attempt=attempt)
    assert result.state == PartitionState.UNVERIFIED


@pytest.mark.parametrize('variant', ['good', 'latest_attempt_failed', 'missing_fact', 'invalid_semantics'])
def test_native_legacy_date_attempt_is_exact_and_preserves_physical_checks(monkeypatch, variant):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'suspend_d', 'suspend_d')
    job['status'] = 'timeout'
    attempt = _legacy_dated_attempt(day)
    facts = [{'ts_code': '000001.SZ', 'trade_date': day, 'suspend_type': 'S', 'suspend_timing': None}]
    if variant == 'latest_attempt_failed':
        attempt['status'] = 'retry'
    elif variant == 'missing_fact':
        facts = []
    elif variant == 'invalid_semantics':
        facts[0]['suspend_timing'] = 'not-a-time'
    queries = []
    def read(_conn, query, parameters=()):
        queries.append((str(query), parameters))
        if 'dataset_date_refresh_audit' in str(query):
            return [source]
        if 'ingestion_jobs' in str(query):
            return [job]
        if 'data_sync_attempts' in str(query):
            assert parameters == ('suspend_d', day, 'job-legacy')
            assert 'LIMIT 1' in str(query) and 'NULLS LAST' in str(query)
            return [attempt]
        return facts
    monkeypatch.setattr(validation, 'rows', read)
    result = validation.PhysicalValidator().validate(None,
        Obligation('suspend_d', 'event', '17:00'), day, 0)
    assert result.state == {'good': PartitionState.VALID,
        'latest_attempt_failed': PartitionState.UNVERIFIED,
        'missing_fact': PartitionState.INCOMPLETE, 'invalid_semantics': PartitionState.INCOMPLETE}[variant]
    assert len(queries) == 4


@pytest.mark.parametrize('mutation', ['failed_job', 'incomplete_batches', 'wrong_dataset', 'wrong_day',
    'wrong_job_id', 'missing_job', 'seed', 'partial_query', 'query_error', 'new_revision', 'bound_other_revision'])
def test_legacy_completion_never_relaxes_unknown_or_changed_scope(mutation):
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_ST
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day)
    revision = 0
    if mutation == 'failed_job':
        job['status'] = 'failed'
    elif mutation == 'incomplete_batches':
        job['summary']['stats']['success_batches'] = 0
    elif mutation == 'wrong_dataset':
        job['summary']['dataset'] = 'dividend'
    elif mutation == 'wrong_day':
        job['summary']['end_date'] = '2026-10-18'
    elif mutation == 'wrong_job_id':
        job['summary']['stats']['job_id'] = 'different-job'
    elif mutation == 'missing_job':
        job = None
    elif mutation == 'seed':
        source['metadata']['mode'] = 'physical_audit_seed'
    elif mutation == 'partial_query':
        source['metadata']['pagination_complete'] = False
    elif mutation == 'query_error':
        job['summary']['stats']['error'] = 'query failed'
    elif mutation == 'new_revision':
        revision = 1
    elif mutation == 'bound_other_revision':
        source['metadata']['integrity_observed_revision'] = 1
    result = legacy_completion_result(STOCK_ST, day, revision, source, job,
        [{"ts_code": '000001.SZ', "ann_date": day}])
    assert result.state == PartitionState.UNVERIFIED


def test_legacy_zero_events_require_complete_period_scope_not_row_count_alone():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import TUSHARE_EXPRESS_RAW
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'tushare_express_raw', 'express_vip', 'by_period', 0)
    result = legacy_completion_result(TUSHARE_EXPRESS_RAW, day, 0, source, job, [])
    assert result.state == PartitionState.UNVERIFIED
    source['metadata'].update(periods=['20260930'], date_column='ann_date', sparse_event_dataset=True)
    job['summary']['stats']['periods'] = ['20260930']
    result = legacy_completion_result(TUSHARE_EXPRESS_RAW, day, 0, source, job, [])
    assert result.state == PartitionState.VALID
    assert result.checks['query_periods'] == ['20260930']
    job['summary']['stats']['periods'] = ['20260630']
    assert legacy_completion_result(TUSHARE_EXPRESS_RAW, day, 0, source, job, []).state == PartitionState.UNVERIFIED


def test_legacy_reference_current_table_cannot_stand_in_for_historical_snapshot():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_BASIC
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'stock_basic', 'stock_basic', 'single_call')
    result = legacy_completion_result(STOCK_BASIC, day, 0, source, job,
        [{"ts_code": '000001.SZ', 'list_date': date(1991, 4, 3)}])
    assert result.state == PartitionState.UNVERIFIED
    assert result.reason == 'historical_reference_scope_unproven'


def test_legacy_etf_share_validation_reuses_publication_quality():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import ETF_SHARE_SIZE
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'etf_share_size', 'etf_share_size')
    facts = [{'ts_code': '510300.SH', 'trade_date': day, 'total_share': 10, 'total_size': None}]
    assert legacy_completion_result(ETF_SHARE_SIZE, day, 0, source, job, facts).state == PartitionState.INCOMPLETE
    facts[0]['total_size'] = 20
    assert legacy_completion_result(ETF_SHARE_SIZE, day, 0, source, job, facts).state == PartitionState.VALID


@pytest.mark.parametrize('mutation', ['duplicate', 'wrong_date', 'missing_date', 'blank_identity', 'malformed_identity'])
def test_legacy_physical_identity_defects_remain_explicit(mutation):
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_ST
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day)
    facts = [{'ts_code': '000001.SZ', 'ann_date': day}]
    if mutation == 'duplicate':
        facts.append(dict(facts[0]))
    elif mutation == 'wrong_date':
        facts[0]['ann_date'] = date(2026, 10, 20)
    elif mutation == 'missing_date':
        facts[0]['ann_date'] = None
    elif mutation == 'blank_identity':
        facts[0]['ts_code'] = ''
    else:
        facts[0]['ts_code'] = 'UNKNOWN'
    assert legacy_completion_result(STOCK_ST, day, 0, source, job, facts).state == PartitionState.INCOMPLETE


def test_legacy_supported_scope_retains_old_raw_count_without_requiring_bse():
    from copy import deepcopy
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_ST
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, count=2)
    facts = [{'ts_code': '000001.SZ', 'ann_date': day}, {'ts_code': '920296.BJ', 'ann_date': day}]
    original = deepcopy((source, job, facts))
    result = legacy_completion_result(STOCK_ST, day, 0, source, job, facts)
    assert result.state == PartitionState.VALID
    assert result.checks['physical_rows'] == 1 and result.counts[0].expected == 2
    assert (source, job, facts) == original


def test_dated_legacy_etf_snapshot_requires_all_official_param_sets():
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import ETF_BASIC_SNAPSHOTS
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day, 'etf_basic_snapshots', 'etf_basic', 'single_call')
    facts = [{'snapshot_date': day, 'ts_code': '510300.SH'}]
    assert legacy_completion_result(ETF_BASIC_SNAPSHOTS, day, 0, source, job, facts).state == PartitionState.UNVERIFIED
    job['summary']['stats'].update(total_batches=3, success_batches=3)
    assert legacy_completion_result(ETF_BASIC_SNAPSHOTS, day, 0, source, job, facts).state == PartitionState.VALID
    facts[0]['snapshot_date'] = date(2026, 10, 20)
    assert legacy_completion_result(ETF_BASIC_SNAPSHOTS, day, 0, source, job, facts).state == PartitionState.INCOMPLETE


@pytest.mark.parametrize('variant', ['new_revision', 'old_bound_revision', 'latest_failure', 'partial_quality', 'good'])
def test_legacy_native_scan_fallback_is_bounded_and_preserves_new_contracts(monkeypatch, variant):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day)
    if variant == 'old_bound_revision':
        source['metadata']['integrity_observed_revision'] = 1
    if variant == 'latest_failure':
        source['status'] = 'failed'
    if variant == 'partial_quality':
        source['quality_status'] = 'low_coverage'
    queries = []
    def read(_conn, query, params=()):
        queries.append((query, params))
        if 'dataset_date_refresh_audit' in str(query):
            return [source]
        if 'ingestion_jobs' in str(query):
            return [job]
        return [{'ts_code': '000001.SZ', 'ann_date': day}]
    monkeypatch.setattr(validation, 'rows', read)
    result = validation.PhysicalValidator().validate(None,
        Obligation('stock_st', 'event', '17:00'), day, 1 if variant == 'new_revision' else 0)
    expected = {'new_revision': PartitionState.UNVERIFIED, 'old_bound_revision': PartitionState.UNVERIFIED,
        'latest_failure': PartitionState.WAIT_UPSTREAM, 'partial_quality': PartitionState.INCOMPLETE,
        'good': PartitionState.VALID}
    assert result.state == expected[variant]
    assert len(queries) == (3 if variant == 'good' else 1)


def test_legacy_source_only_validation_cannot_trigger_fetches_or_false_green_without_scope():
    from backend.services.data_integrity.legacy_validation import validate_legacy_partition
    from backend.services.data_integrity.catalog import Obligation
    result = validate_legacy_partition(None, Obligation('anns_metadata', 'event', '23:59'),
        date(2026, 10, 19), 0, [], read=lambda *_: [
            {'ts_code': '000001.SZ', 'ann_date': date(2026, 10, 19), 'title': 'real title'}])
    assert result.state == PartitionState.UNVERIFIED
    assert result.checks['physical_rows'] == 1
    assert result.reason == 'historical_source_query_unproven'


def test_legacy_unproven_history_does_not_create_repeat_fetch_target(monkeypatch):
    from backend.services.data_integrity.worker import DailyIntegrityWorker
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.data_integrity.legacy_validation import legacy_completion_result
    from backend.services.tushare_dataset_specs import STOCK_ST
    day = date(2026, 10, 19)
    source, job = _legacy_completion(day)
    job['status'] = 'failed'
    result = legacy_completion_result(STOCK_ST, day, 0, source, job,
        [{'ts_code': '000001.SZ', 'ann_date': day}])
    worker = DailyIntegrityWorker(repository=object())
    worker._repair_target(Obligation('stock_st', 'event', '17:00'), day, result, revision=0)


@pytest.mark.parametrize("dataset", ["bak_basic", "cyq_perf", "market.bak_basic"])
def test_dated_consolidation_exclusion_is_one_bounded_shared_query(dataset):
    day = date(2026, 10, 23)
    conn = Connection([("002731.SZ", day)])
    excluded = stock_scope.delisting_panel_exclusions(conn, dataset, day, {"002731.SZ", "000001.SZ"})
    assert excluded == {"002731.SZ": day}
    assert len(conn.query.calls) == 1
    statement, parameters = conn.query.calls[0]
    assert "market.stock_st_events" in statement and "ANY(" in statement
    assert "pub_date" in statement and "imp_date" in statement
    assert "stock_basic" in statement and "list_date" in statement
    assert "stock_universe_pit" not in statement
    assert parameters[0] == ["000001.SZ", "002731.SZ"]
    assert parameters[1] == "退市整理期"
    assert parameters[2:] == (day, day, day)


@pytest.mark.parametrize("dataset", ["kline_daily_raw", "market.kline_minute_raw", "daily_basic", "stk_limit", "moneyflow_ts"])
def test_consolidation_scope_never_hides_holdings_quotes_or_other_facts(dataset):
    conn = Connection([("002731.SZ", date(2026, 10, 23))])
    assert stock_scope.delisting_panel_exclusions(conn, dataset, date(2026, 10, 29), {"002731.SZ"}) == {}
    assert not conn.query.calls


def test_no_codes_means_no_extra_query():
    conn = Connection()
    assert stock_scope.delisting_panel_exclusions(conn, "bak_basic", date(2026, 10, 23), set()) == {}
    assert not conn.query.calls


def test_only_dated_rows_are_filtered_and_existing_rows_are_not_deleted(monkeypatch):
    from backend.services.tushare_dataset_specs import BAK_BASIC

    rows = [{"ts_code": "002731.SZ", "trade_date": "20261022"},
            {"ts_code": "002731.SZ", "trade_date": "20261023"},
            {"ts_code": "000001.SZ", "trade_date": "20261023"}]
    monkeypatch.setattr(stock_scope, "delisting_panel_exclusions", lambda _c, _ds, d, _codes:
                        {"002731.SZ": date(2026, 10, 23)} if d >= date(2026, 10, 23) else {})
    original = [dict(row) for row in rows]
    assert stock_scope.filter_delisting_panel_rows(None, BAK_BASIC, rows) == [rows[0], rows[2]]
    assert rows == original


def test_unknown_event_remains_required_instead_of_using_current_delisted_name():
    conn = Connection()
    assert stock_scope.delisting_panel_exclusions(conn, "bak_basic", date(2026, 1, 1), {"000004.SZ"}) == {}
    assert "delist_date -" not in conn.query.calls[0][0]


@pytest.mark.parametrize("dataset", ["bak_basic", "cyq_perf"])
@pytest.mark.parametrize("ordinary_missing", [False, True])
def test_validator_uses_same_scope_and_keeps_real_ordinary_gaps(monkeypatch, dataset, ordinary_missing):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation, RULE_VERSION, SCOPE_VERSION
    from backend.services.data_integrity.contracts import PartitionState

    raw = {"data_revision": 1, "validated_revision": 1, "validation_id": "raw-valid",
           "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION, "validation_status": "VALID"}
    fact = dict(ts_code="000001.SZ", his_low=1, his_high=2, cost_15pct=1, cost_50pct=1,
                cost_85pct=2, weight_avg=1, winner_rate=0)
    validator = validation.PhysicalValidator()
    monkeypatch.setattr(validator, "_traded", lambda *_: {"000001.SZ", "002731.SZ"})
    monkeypatch.setattr(stock_scope, "delisting_panel_exclusions", lambda *_: {"002731.SZ": date(2026, 10, 23)})
    monkeypatch.setattr(validation, "rows", lambda _c, statement, *_: [raw]
                        if "dataset_date_refresh_audit" in str(statement) else [] if ordinary_missing else [fact])
    result = validator.validate(None, Obligation(dataset, "daily_series", "21:00"), date(2026, 10, 29), 1)
    assert result.state == (PartitionState.INCOMPLETE if ordinary_missing else PartitionState.VALID)
    assert result.counts[0].expected == 1
    assert result.checks["excluded_delisting_symbols"] == ["002731.SZ"]
    assert result.checks["applicability_policy"] == stock_scope.DELISTING_PANEL_POLICY
    assert all("002731.SZ" not in gap.get("symbols", []) for gap in result.gaps)


def test_dense_supplement_does_not_request_excluded_security(monkeypatch):
    from backend.services import tushare_sync_engine as module
    from backend.services.tushare_dataset_specs import BAK_BASIC

    engine = module.TushareSyncEngine()
    monkeypatch.setattr("backend.services.data_integrity.validation.PhysicalValidator._traded",
                        lambda *_: {"000001.SZ", "002731.SZ"})
    monkeypatch.setattr(stock_scope, "delisting_panel_exclusions", lambda *_: {"002731.SZ": date(2026, 10, 23)})
    monkeypatch.setattr("backend.services.data_integrity.validation.rows", lambda *_: [{"ts_code": "000001.SZ"}])
    monkeypatch.setattr(engine, "_fetch_from_tushare", lambda *_: pytest.fail("excluded key must not be fetched"))
    receipt, written = engine._complete_dense_panel(None, BAK_BASIC, date(2026, 10, 29))
    assert written == 0 and receipt["missing_symbols"] == [] and receipt["expected_rows"] == 1
    assert receipt["excluded_delisting_symbols"] == ["002731.SZ"]


def test_real_upsert_filters_only_panels_before_writing(monkeypatch):
    from backend.services.tushare_sync_engine import TushareSyncEngine
    from backend.services.tushare_dataset_specs import BAK_BASIC

    engine = TushareSyncEngine()
    monkeypatch.setattr(stock_scope, "delisting_panel_exclusions", lambda *_: {"002731.SZ": date(2026, 10, 23)})
    written = []
    monkeypatch.setattr(engine, "_upsert_plain_batch", lambda _c, _s, rows: written.extend(rows) or len(rows))
    rows = [{"ts_code": "002731.SZ", "trade_date": "20261029"},
            {"ts_code": "000001.SZ", "trade_date": "20261029"}]
    assert engine._upsert_batch(None, BAK_BASIC, rows) == 1
    assert written == [rows[1]]


def test_late_lifecycle_event_wakes_only_affected_old_validation_targets(monkeypatch):
    from backend.services.data_integrity import repository

    day = date(2026, 10, 29)
    conn = Connection([('bak_basic', day)])
    queued = []
    monkeypatch.setattr(repository, 'schema_installed', lambda _: True)
    monkeypatch.setattr(repository, 'enqueue_validation', lambda _c, ds, d, **kw: queued.append((ds, d, kw)))
    assert stock_scope.wake_delisting_panel_validations(conn, [{'ts_code': '002731.SZ', 'st_type': '退市整理期'}]) == 1
    assert queued == [('bak_basic', day, {'source_completed': True})]
    statement, _ = conn.query.calls[0]
    assert "p.validation_status='INCOMPLETE'" in statement
    assert "excluded_delisting_symbols" in statement and "'{validation,gaps}'" in statement


def test_ordinary_st_event_does_not_wake_or_exempt_panels():
    conn = Connection()
    assert stock_scope.wake_delisting_panel_validations(conn, [{'ts_code': '002731.SZ', 'st_type': '*ST'}]) == 0
    assert not conn.query.calls


def _hk_session(day=date(2026, 10, 19), is_open=0):
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    facts = {day: [{'ts_code': 'H11100.CSI', 'close': None}]}
    return capture_index_sessions(facts, lambda _a, _b:
        [{'cal_date': day.strftime('%Y%m%d'), 'is_open': is_open}])[day]


def test_index_hk_holiday_placeholder_is_legal_without_manufacturing_prices():
    from backend.services.data_integrity.validation import index_quote_result
    row = dict(close=None, open=None, high=None, low=None, vol=0, amount=0, pre_close=2125.5917)
    original = dict(row)
    result = index_quote_result({'H11100.CSI'}, {'H11100.CSI': row},
        session=_hk_session(), trade_date=date(2026, 10, 19))
    assert result.state == PartitionState.VALID
    assert result.counts[0].expected == result.counts[0].legal_na == 1
    assert result.counts[0].valid == 0 and not result.gaps
    assert row == original and row['close'] is None


@pytest.mark.parametrize('code', ['000300.SH', '930999.CSI', 'UNKNOWN.CSI'])
def test_index_hk_calendar_does_not_exempt_domestic_mixed_or_unknown_indices(code):
    from backend.services.data_integrity.validation import index_quote_result
    result = index_quote_result({code}, {code: dict(close=None, vol=0, amount=0)},
        session=_hk_session(), trade_date=date(2026, 10, 19))
    assert result.state == PartitionState.INCOMPLETE
    assert result.counts[0].invalid == 1 and result.counts[0].legal_na == 0


@pytest.mark.parametrize('session_kind', ['open', 'absent', 'wrong_date', 'tampered', 'unknown'])
def test_index_hk_empty_quote_requires_correct_confirmed_closed_session(session_kind):
    from backend.services.data_integrity.validation import index_quote_result
    session = _hk_session(is_open=1) if session_kind == 'open' else _hk_session()
    if session_kind == 'absent':
        session = None
    elif session_kind == 'wrong_date':
        session = _hk_session(day=date(2026, 10, 20))
    elif session_kind == 'tampered':
        session['exchange'] = 'SSE'
    elif session_kind == 'unknown':
        session = {'status': 'UNAVAILABLE'}
    result = index_quote_result({'H11100.CSI'}, {'H11100.CSI': dict(close=None, vol=0, amount=0)},
        session=session, trade_date=date(2026, 10, 19))
    assert result.state != PartitionState.VALID
    assert result.counts[0].legal_na == 0


@pytest.mark.parametrize('change', [dict(close=0), dict(close=float('nan')),
    dict(close=-1), dict(open=1), dict(vol=1), dict(amount=1), dict(vol=float('nan'))])
def test_index_hk_closed_day_does_not_hide_bad_or_nonplaceholder_values(change):
    from backend.services.data_integrity.validation import index_quote_result
    row = dict(close=None, open=None, high=None, low=None, vol=0, amount=0)
    row.update(change)
    result = index_quote_result({'H11100.CSI'}, {'H11100.CSI': row},
        session=_hk_session(), trade_date=date(2026, 10, 19))
    assert result.state == PartitionState.INCOMPLETE
    assert result.counts[0].legal_na == 0


def test_index_hk_calendar_never_invents_absent_rows_or_rejects_valid_published_quotes():
    from backend.services.data_integrity.validation import index_quote_result
    missing = index_quote_result({'H11100.CSI'}, {}, session=_hk_session(), trade_date=date(2026, 10, 19))
    assert missing.state != PartitionState.VALID and missing.counts[0].missing == 1
    present = index_quote_result({'H11100.CSI'}, {'H11100.CSI': dict(close=2125.5)},
        session=_hk_session(), trade_date=date(2026, 10, 19))
    assert present.state == PartitionState.VALID and present.counts[0].valid == 1


def test_index_calendar_capture_is_bounded_and_not_needed_for_normal_quotes():
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    calls = []
    def query(a, b):
        calls.append((a, b))
        return [{'cal_date': '20261019', 'is_open': 0}]
    days = {date(2026, 10, 19): [{'ts_code': 'H11100.CSI', 'close': None},
                                {'ts_code': '930709.CSI', 'close': None}]}
    assert capture_index_sessions(days, query)[date(2026, 10, 19)]['is_open'] is False
    assert calls == [('20261019', '20261019')]
    assert capture_index_sessions({date(2026, 10, 19): [{'ts_code':'000300.SH','close':None}]},
        lambda *_: pytest.fail('do not fetch HK calendar for domestic missing quote')) == {}
    assert capture_index_sessions({date(2026, 10, 20): [{'ts_code':'H11100.CSI','close':2096}]},
        lambda *_: pytest.fail('positive published quotes need no extra calendar query')) == {}


@pytest.mark.parametrize('returned', [[], [{'cal_date': '20261019', 'is_open': None}],
    [{'cal_date': '20261019', 'is_open': float('nan')}],
    [{'cal_date': '20261019', 'is_open': 0}, {'cal_date': '20261019', 'is_open': 1}]])
def test_index_calendar_missing_invalid_or_conflicting_response_is_not_closed(returned):
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    result = capture_index_sessions({date(2026, 10, 19): [{'ts_code':'H11100.CSI','close':None}]},
        lambda *_: returned)
    assert result[date(2026, 10, 19)]['status'] == 'UNAVAILABLE'


def test_index_calendar_unrelated_malformed_row_does_not_block_confirmed_neighbor():
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    result = capture_index_sessions({date(2026, 10, 19): [{'ts_code':'H11100.CSI','close':None}],
                                    date(2026, 10, 20): [{'ts_code':'H11100.CSI','close':None}]},
        lambda *_: [{'cal_date':'20261019','is_open':0}, {'cal_date':'bad','is_open':0}])
    assert result[date(2026, 10, 19)]['status'] == 'CONFIRMED'
    assert result[date(2026, 10, 20)]['status'] == 'UNAVAILABLE'


def test_index_calendar_transport_failure_stays_explicit_without_discarding_quotes():
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    def failed(*_):
        raise RuntimeError('upstream calendar unavailable')
    result = capture_index_sessions({date(2026, 10, 19): [{'ts_code':'H11100.CSI','close':None}]}, failed)
    assert result[date(2026, 10, 19)]['status'] == 'UNAVAILABLE'
    assert result[date(2026, 10, 19)]['reason'] == 'RuntimeError'


def test_index_native_provider_scan_receives_dated_session_contract(monkeypatch):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.data_integrity.provider import provider_scan
    from backend.services.tushare_dataset_specs import INDEX_DAILY
    day = date(2026, 10, 19)
    row = dict(ts_code='H11100.CSI', trade_date=day, close=None, vol=0, amount=0)
    metadata = dict(integrity_observed_revision=7, provider_query_scope_complete=True,
        provider_scan=provider_scan(INDEX_DAILY, [row], parameters={'trade_date': str(day)}),
        index_market_session=_hk_session())
    source = dict(status='success', quality_status='ok', data_source='tushare', metadata=metadata)
    monkeypatch.setattr(validation, 'rows', lambda _c, query, *_:
        [source] if "data_source<>" in str(query) else [row])
    result = validation.PhysicalValidator().validate(None, Obligation('index_daily','daily_series','16:50'), day, 7)
    assert result.state == PartitionState.VALID and result.counts[2].legal_na == 1
    assert result.counts[0].valid == 1 and not result.gaps
    metadata['index_market_session'] = _hk_session(is_open=1)
    assert validation.PhysicalValidator().validate(None,
        Obligation('index_daily','daily_series','16:50'), day, 7).state == PartitionState.INCOMPLETE


def test_dividend_point_reset_closes_are_real_quotes_in_the_bound_scan(monkeypatch):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.tushare_dataset_specs import INDEX_DAILY

    day = date(2026, 12, 14)
    facts = [
        dict(ts_code='H30402.CSI', trade_date=day, close=Decimal('0.0000'), pre_close=Decimal('103.1688')),
        dict(ts_code='H50060.CSI', trade_date=day, close=Decimal('0.0000'), pre_close=Decimal('87.0877')),
        dict(ts_code='000300.SH', trade_date=day, close=Decimal('3998.2548')),
    ]
    scan = provider_scan(INDEX_DAILY, facts, parameters={'trade_date': str(day)})
    metadata = dict(integrity_observed_revision=7, provider_query_scope_complete=True, provider_scan=scan)
    source = dict(status='success', quality_status='ok', data_source='tushare', metadata=metadata)
    calendar_calls = []

    def read(_conn, sql, params):
        if 'dataset_date_refresh_audit' in str(sql):
            return [source]
        if 'trading_calendar' in str(sql):
            calendar_calls.append(params)
            return [dict(cal_date=date(2026, 12, d), is_trading=d not in (12, 13)) for d in range(7, 15)]
        return facts

    monkeypatch.setattr(validation, 'rows', read)
    validator = validation.PhysicalValidator()
    obligation = Obligation('index_daily', 'daily_series', '16:50')
    result = validator.validate(None, obligation, day, 7)
    assert result.state == PartitionState.VALID and not result.gaps
    assert result.counts[2] == CheckCounts('security_date', 3, 3, 0, 0, 0, 0)
    assert result.checks['quote_field_contract']['dividend_point_zero_closes'] == {
        'H30402.CSI': 'annual_reset', 'H50060.CSI': 'annual_reset',
    }
    assert calendar_calls == [(date(2026, 12, 7), day)]
    assert facts[0]['close'] == facts[1]['close'] == Decimal('0.0000')
    metadata['provider_query_scope_complete'] = False
    assert validator.validate(None, obligation, day, 7).state == PartitionState.UNVERIFIED
    metadata['provider_query_scope_complete'] = True
    metadata['integrity_observed_revision'] = 6
    assert validator.validate(None, obligation, day, 7).state == PartitionState.UNVERIFIED
    metadata['integrity_observed_revision'] = 7
    facts.pop(0)
    missing = validator.validate(None, obligation, day, 7)
    assert missing.state == PartitionState.INCOMPLETE
    assert missing.counts[0].missing == missing.counts[2].missing == 1
    assert missing.counts[2].valid == 2


@pytest.mark.parametrize('code', ['H30401.CSI', 'H30402.CSI', 'H50059.CSI', 'H50060.CSI', '931997.CSI'])
def test_dividend_point_zero_can_continue_into_next_year_without_a_new_reset(code):
    from backend.services.data_integrity.validation import index_quote_result

    day = date(2024, 1, 2)
    row = dict(ts_code=code, trade_date=day, close=0, pre_close=Decimal('0'))
    result = index_quote_result({code}, {code: row}, trade_date=day,
                                read_calendar=lambda *_: pytest.fail('unexpected calendar query'))
    assert result.state == PartitionState.VALID
    assert result.counts[0].valid == 1 and result.counts[0].legal_na == 0
    assert result.checks['dividend_point_zero_closes'] == {code: 'continued_zero'}


@pytest.mark.parametrize('field,value', [
    ('close', None), ('close', False), ('close', '0'), ('close', -1), ('close', Decimal('NaN')),
    ('pre_close', None), ('pre_close', False), ('pre_close', '0'), ('pre_close', -1),
    ('pre_close', float('inf')), ('trade_date', date(2026, 12, 11)), ('open', 1),
    ('high', 0), ('low', -1), ('amount', -1), ('vol', float('nan')),
])
def test_dividend_point_zero_does_not_hide_invalid_fields(field, value):
    from backend.services.data_integrity.validation import index_quote_result

    code, day = 'H30402.CSI', date(2026, 12, 14)
    row = dict(ts_code=code, trade_date=day, close=0, pre_close=0)
    row[field] = value
    result = index_quote_result({code}, {code: row}, trade_date=day)
    assert result.state == PartitionState.INCOMPLETE and result.gaps


@pytest.mark.parametrize('day,closed_days,missing,valid', [
    (date(2026, 12, 11), (), None, False),  # the closing quote precedes the reset
    (date(2026, 12, 14), (12, 13), 11, False),
    (date(2026, 12, 14), (12, 13, 14), None, False),
    (date(2026, 12, 15), (12, 13), None, False),  # already traded on Monday
    (date(2026, 12, 15), (11, 12, 13, 14), None, True),
    (date(2026, 12, 14), (7, 8, 9, 10, 11, 12, 13), None, False),
    (date(2024, 12, 16), (14, 15), None, True),
    (date(2024, 1, 2), (), None, False),
])
def test_dividend_point_drop_needs_the_first_session_after_reset(day, closed_days, missing, valid):
    from backend.services.data_integrity.validation import index_quote_result

    code = 'H50060.CSI'
    row = dict(ts_code=code, trade_date=day, close=0, pre_close=87.0877)

    def calendar(start, end):
        return {date(day.year, 12, d): d not in closed_days
                for d in range(start.day, end.day + 1) if d != missing}

    result = index_quote_result({code}, {code: row}, trade_date=day, read_calendar=calendar)
    assert result.state == (PartitionState.VALID if valid else PartitionState.INCOMPLETE)
    assert index_quote_result({code}, {code: row}, trade_date=day).state == PartitionState.INCOMPLETE


def test_dividend_point_and_hk_holiday_do_not_excuse_other_zero_or_missing_indices():
    from backend.services.data_integrity.validation import index_quote_result

    day = date(2026, 10, 19)
    facts = {code: dict(ts_code=code, trade_date=day, close=0, pre_close=0)
             for code in ('H30402.CSI', '000300.SH', 'H30402.SH', 'H30403.CSI')}
    facts['H11100.CSI'] = dict(close=None, vol=0, amount=0)
    result = index_quote_result(set(facts) | {'H50060.CSI'}, facts, session=_hk_session(), trade_date=day)
    assert result.state == PartitionState.INCOMPLETE
    assert result.counts[0] == CheckCounts('security_date', 6, 1, 1, 1, 3, 0)
    assert result.checks['closed_session_legal_na'] == ['H11100.CSI']
    assert result.checks['dividend_point_zero_closes'] == {'H30402.CSI': 'continued_zero'}
    assert result.gaps == (
        {'classification': 'MISSING', 'symbols': ['H50060.CSI']},
        {'classification': 'INVALID', 'symbols': ['000300.SH', 'H30402.SH', 'H30403.CSI']},
    )


def test_index_calendar_backfill_queries_are_year_bounded_and_reuse_each_response():
    from backend.services.data_integrity.index_quote_calendar import capture_index_sessions
    days = [date(2024, 1, 2), date(2024, 12, 30), date(2025, 1, 2)]
    facts = {day: [{'ts_code':'H11100.CSI','close':None}] for day in days}
    calls = []
    def query(start, end):
        calls.append((start, end))
        return [{'cal_date': day.strftime('%Y%m%d'), 'is_open':0} for day in days
                if start <= day.strftime('%Y%m%d') <= end]
    sessions = capture_index_sessions(facts, query)
    assert calls == [('20240102','20241230'), ('20250102','20250102')]
    assert all(row['status'] == 'CONFIRMED' for row in sessions.values())


def _reference_job(dataset='etf_basic_snapshots', count=2):
    from datetime import datetime, timezone
    return dict(job_id='snapshot-job', status='success',
        created_at=datetime(2026, 10, 19, 12, tzinfo=timezone.utc),
        finished_at=datetime(2026, 10, 19, 12, 1, tzinfo=timezone.utc),
        summary=dict(dataset=dataset, start_date='2026-10-19', end_date='2026-10-19',
            stats=dict(dataset=dataset, job_id='snapshot-job', mode='init', inserted_rows=count,
                       total_batches=3, success_batches=3, failed_batches=0)))


def test_reference_exact_dated_snapshot_uses_retained_complete_job_without_fabricating_scan():
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    day = date(2026, 10, 19)
    actual = [dict(snapshot_date=day, ts_code='510300.SH'), dict(snapshot_date=day, ts_code='159915.SZ')]
    result = reference_result(DATASET_REGISTRY['etf_basic_snapshots'], day, 0, [_reference_job()], actual)
    assert result.state == PartitionState.VALID
    assert result.checks['historical_vintage_proven'] is False
    assert result.checks['source_receipt_rewritten'] is False
    assert result.checks['provider_scan_reconstructed'] is False
    assert result.checks['legacy_job_id'] == 'snapshot-job'


@pytest.mark.parametrize('change', ['wrong_capture_day', 'wrong_end', 'partial', 'error', 'wrong_id',
    'missing_finish', 'unknown_count', 'zero_count', 'wrong_start'])
def test_reference_snapshot_does_not_accept_wrong_or_incomplete_job(change):
    from datetime import timedelta
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    job = _reference_job(count=1)
    if change == 'wrong_capture_day':
        job['created_at'] += timedelta(days=1)
        job['finished_at'] += timedelta(days=1)
    elif change == 'wrong_end':
        job['summary']['end_date'] = '2026-10-20'
    elif change == 'partial':
        job['summary']['stats']['failed_batches'] = 1
    elif change == 'error':
        job['summary']['stats']['error'] = 'fetch failed'
    elif change == 'wrong_id':
        job['summary']['stats']['job_id'] = 'another-job'
    elif change == 'missing_finish':
        job['finished_at'] = None
    elif change == 'wrong_start':
        job['summary']['start_date'] = '2026-10-18'
    else:
        job['summary']['stats']['inserted_rows'] = None if change == 'unknown_count' else 0
    result = reference_result(DATASET_REGISTRY['etf_basic_snapshots'], date(2026, 10, 19), 0,
        [job], [dict(snapshot_date=date(2026, 10, 19), ts_code='510300.SH')])
    assert result.state != PartitionState.VALID


@pytest.mark.parametrize('change', ['missing', 'extra', 'duplicate', 'wrong_date', 'nan', 'new_revision'])
def test_reference_snapshot_detects_physical_drift_and_never_rebinds_old_job(change):
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    day = date(2026, 10, 19)
    actual = [dict(snapshot_date=day, ts_code='510300.SH', mgt_fee=0.5)]
    if change == 'missing':
        actual = []
    elif change in {'extra', 'duplicate'}:
        actual.append(dict(actual[0], ts_code='159915.SZ' if change == 'extra' else '510300.SH'))
    elif change == 'wrong_date':
        actual[0]['snapshot_date'] = date(2026, 10, 20)
    elif change == 'nan':
        actual[0]['mgt_fee'] = float('nan')
    result = reference_result(DATASET_REGISTRY['etf_basic_snapshots'], day,
        1 if change == 'new_revision' else 0, [_reference_job(count=1)], actual)
    assert result.state != PartitionState.VALID


@pytest.mark.parametrize('dataset', ['stock_basic', 'sw_index_classify', 'sw_index_member'])
def test_reference_mutable_master_is_not_certified_as_an_old_snapshot(dataset):
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    result = reference_result(DATASET_REGISTRY[dataset], date(2026, 10, 19), 0,
        [_reference_job(dataset)], [])
    assert result.state == PartitionState.UNVERIFIED
    assert result.reason == 'historical_reference_snapshot_not_retained'
    assert result.checks['historical_vintage_proven'] is False


def test_reference_native_validator_routes_missing_audit_to_dated_snapshot_contract(monkeypatch):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    calls = []
    day = date(2026, 10, 19)
    def read(_conn, query, parameters=()):
        calls.append((str(query), parameters))
        if 'dataset_date_refresh_audit' in str(query):
            return []
        if 'ingestion_jobs' in str(query):
            return [_reference_job(count=1)]
        return [dict(snapshot_date=day, ts_code='510300.SH')]
    monkeypatch.setattr(validation, 'rows', read)
    result = validation.PhysicalValidator().validate(None,
        Obligation('etf_basic_snapshots', 'reference', '20:05'), day, 0)
    assert result.state == PartitionState.VALID
    assert len(calls) == 3


def test_reference_failed_new_source_cannot_be_overridden_by_old_job(monkeypatch):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    source = dict(status='failed', quality_status='error', data_source='tushare', metadata={})
    def read(_conn, query, parameters=()):
        assert 'dataset_date_refresh_audit' in str(query), 'must not fetch old success after a source failure'
        return [source]
    monkeypatch.setattr(validation, 'rows', read)
    result = validation.PhysicalValidator().validate(None,
        Obligation('etf_basic_snapshots', 'reference', '20:05'), date(2026, 10, 19), 0)
    assert result.state == PartitionState.WAIT_UPSTREAM


@pytest.mark.parametrize('status', ['failed', 'running', 'success'])
def test_reference_later_incomplete_attempt_cannot_be_hidden_by_older_success(status):
    from copy import deepcopy
    from datetime import timedelta
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    earlier = _reference_job(count=1)
    later = deepcopy(earlier)
    later['status'] = status
    later['created_at'] += timedelta(hours=1)
    later['finished_at'] += timedelta(hours=1)
    later['summary']['stats']['success_batches'] = 2
    result = reference_result(DATASET_REGISTRY['etf_basic_snapshots'], date(2026, 10, 19), 0,
        [earlier, later], [dict(snapshot_date=date(2026, 10, 19), ts_code='510300.SH')])
    assert result.state == PartitionState.UNVERIFIED


def test_reference_job_must_be_full_capture_not_zero_delta_success():
    from backend.services.data_integrity.reference_validation import reference_result
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    job = _reference_job(count=1)
    job['summary']['stats']['mode'] = 'incremental'
    result = reference_result(DATASET_REGISTRY['etf_basic_snapshots'], date(2026, 10, 19), 0,
        [job], [dict(snapshot_date=date(2026, 10, 19), ts_code='510300.SH')])
    assert result.state == PartitionState.UNVERIFIED


@pytest.mark.parametrize('dataset', ['stock_basic', 'sw_index_classify', 'sw_index_member', 'etf_basic_snapshots'])
def test_reference_current_bound_scan_keeps_existing_native_contract(dataset, monkeypatch):
    from backend.services.data_integrity import validation
    from backend.services.data_integrity.catalog import Obligation
    from backend.services.data_integrity.provider import provider_scan
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY
    day = date(2026, 10, 19)
    spec = DATASET_REGISTRY[dataset]
    fact = dict(ts_code='000001.SZ', l2_code='801192.SI', in_date=day,
                snapshot_date=day, index_code='801192.SI')
    source = dict(status='success', quality_status='ok', data_source='tushare', metadata=dict(
        integrity_observed_revision=2, provider_scan=provider_scan(spec, [fact], parameters={})))
    def read(_conn, query, parameters=()):
        assert 'ingestion_jobs' not in str(query), 'bound source never queries legacy jobs'
        return [source] if 'dataset_date_refresh_audit' in str(query) else [fact]
    monkeypatch.setattr(validation, 'rows', read)
    assert validation.PhysicalValidator().validate(None,
        Obligation(dataset, 'reference', '20:05'), day, 2).state == PartitionState.VALID


def test_historical_factor_absence_requires_dated_evidence_and_keeps_real_gaps():
    from backend.services.data_integrity.validation import adj_factor_result

    listed = {"601268.SH", "000001.SZ", "000002.SZ"}
    facts = {"000001.SZ": {"adj_factor": 1.2}}
    uncertain = adj_factor_result(listed, facts, historical_traded=set(), raw_revision=9)
    assert uncertain.state == "UNVERIFIED"
    assert uncertain.reason == "adj_factor_history_evidence_pending"
    assert uncertain.counts[0].missing == 0
    assert uncertain.counts[0].unverified == 2
    assert uncertain.checks["adj_factor_raw_revision"] == 9

    mixed = adj_factor_result(listed, facts, historical_traded={"000002.SZ"}, raw_revision=10)
    assert mixed.state == "INCOMPLETE"
    assert mixed.counts[0].missing == 1
    assert mixed.gaps == (
        {"classification": "MISSING", "symbols": ["000002.SZ"]},
        {"classification": "UNVERIFIED", "symbols": ["601268.SH"]},
    )
    confirmed = adj_factor_result(listed, {**facts, "000002.SZ": {"adj_factor": 1.0}},
        historical_traded={"000002.SZ"}, suspension_evidence={"601268.SH": "verified full-day suspension"})
    assert confirmed.state == "VALID"
    assert confirmed.counts[0].legal_na == 1


@pytest.mark.parametrize("dataset", ["sw_index_member", "sw_index_classify", "stock_basic"])
@pytest.mark.parametrize(
    "reason",
    ["historical_reference_snapshot_not_retained", "complete_source_scan_not_bound_to_revision"],
)
def test_historical_mutable_reference_validate_only_converges_to_final_blocked_while_today_retries(dataset, reason):
    from backend.services.data_integrity.reference_validation import _REFERENCES
    from backend.services.data_integrity.repository import (
        MUTABLE_REFERENCE_DATASETS,
        validation_target_status,
    )
    from backend.services.tushare_dataset_specs import DATASET_REGISTRY

    assert MUTABLE_REFERENCE_DATASETS == frozenset(
        ds for ds in _REFERENCES if DATASET_REGISTRY[ds].snapshot_date_column is None
    )
    today = date(2026, 12, 25)
    unverified_result = ValidationResult(PartitionState.UNVERIFIED, (), {}, reason=reason)
    assert validation_target_status(dataset, date(2026, 12, 24), unverified_result, today=today) == "final_blocked"
    assert validation_target_status(dataset, today, unverified_result, today=today) == "retry"
    incomplete_result = ValidationResult(PartitionState.INCOMPLETE, (), {}, reason=reason)
    assert validation_target_status(dataset, date(2026, 12, 24), incomplete_result, today=today) == "retry"
    assert validation_target_status("etf_basic_snapshots", date(2026, 12, 24), unverified_result, today=today) == "retry"


@pytest.mark.parametrize(
    "day,expected_status,expect_retry_at",
    [
        (date(2026, 12, 24), "final_blocked", False),
        (date(2026, 12, 25), "retry", True),
    ],
)
def test_repository_publish_blocks_historical_mutable_reference_and_retries_today(
    monkeypatch, day, expected_status, expect_retry_at
):
    from contextlib import contextmanager
    from backend.services.data_integrity import repository as repo_mod

    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            base = datetime(2026, 12, 25, 10, 0, tzinfo=timezone.utc)
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(repo_mod, "datetime", _FixedDatetime)
    executed = []

    class _Cur:
        def __init__(self):
            self._row = None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=None):
            executed.append((sql, params))
            if "FROM market.dataset_date_refresh_audit" in sql:
                self._row = {"data_revision": 0, "row_count": 0, "metadata": {}, "validation_id": None}
            elif "FROM market.data_sync_targets" in sql:
                self._row = {
                    "target_id": "dst_1",
                    "dataset": "sw_index_member",
                    "target_date": day,
                    "attempt_count": 20,
                    "updated_at": datetime(2026, 12, 25, 9, 0, tzinfo=timezone.utc),
                    "lease_valid": True,
                    "metadata": {
                        "desired_revision": 0,
                        "desired_scope": "s1",
                        "desired_rule": "r1",
                        "lease_token": "tok",
                    },
                }
            elif "UPDATE market.dataset_date_refresh_audit" in sql:
                self._row = {"dataset": "sw_index_member", "trade_date": day, "validation_status": "UNVERIFIED"}
            else:
                self._row = None

        def fetchone(self):
            return self._row

    class _Conn:
        def cursor(self, **_kwargs):
            return _Cur()

    repo = repo_mod.IntegrityRepository()

    @contextmanager
    def _fake_tx(*, readonly=False):
        yield _Conn()

    monkeypatch.setattr(repo, "transaction", _fake_tx)
    result = ValidationResult(
        PartitionState.UNVERIFIED,
        (),
        {"physical_rows": 10},
        reason="historical_reference_snapshot_not_retained",
    )
    readback = repo.publish(
        dataset="sw_index_member",
        day=day,
        revision=0,
        scope_version="s1",
        rule_version="r1",
        target_id="dst_1",
        token="tok",
        result=result,
    )

    assert readback["validation_status"] == "UNVERIFIED"
    update_target = next(params for sql, params in executed if "UPDATE market.data_sync_targets" in sql)
    assert update_target[0] == expected_status
    assert (update_target[1] is not None) is expect_retry_at
    assert update_target[6] == expected_status


def test_enqueue_validation_wakeup_clears_blocked_at_on_change(monkeypatch):
    from backend.services.data_integrity import repository as repo_mod

    executed = []

    class _Cur:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=None):
            executed.append((sql, params))

    class _Conn:
        def cursor(self):
            return _Cur()

    monkeypatch.setattr(repo_mod, "schema_installed", lambda _conn: True)
    repo_mod.enqueue_validation(_Conn(), "sw_index_member", date(2026, 12, 24), source_completed=True)

    upsert_sql, upsert_params = next(item for item in executed if "INSERT INTO market.data_sync_targets" in item[0])
    assert "blocked_at=CASE WHEN" in upsert_sql
    assert "THEN NULL ELSE t.blocked_at END" in upsert_sql
    assert upsert_params[-4:] == (True, True, True, True)


@pytest.mark.parametrize("codes", [set(), {"missing"}, {"a", "z", "missing"}])
def test_index_optional_counts_match_per_field_intersections(codes):
    from backend.services.data_integrity.validation import index_quote_result

    class Quotes(dict):
        reads = 0

        def keys(self):
            self.reads += 1
            return super().keys()

    facts = Quotes(z={"close": 10, "open": 0, "vol": 0}, a={"close": 1, "open": -1, "low": 1, "amount": -1},
                   extra={"close": 10, "vol": -1})
    result = index_quote_result(codes, facts)
    # key_result checks missing and invalid separately. All optional fields share one further intersection.
    assert facts.reads == (3 if codes else 1)
    fields = ("open", "high", "low", "vol", "amount")
    gaps, legal, invalid = [], 0, 0
    for field in fields:
        values = {code: facts[code].get(field) for code in codes & facts.keys()}
        legal += sum(value is None for value in values.values())
        bad = sorted(code for code, value in values.items() if value is not None
                     and (value < 0 or (field in {"open", "high", "low"} and value == 0)))
        if bad:
            gaps.append({"classification": "INVALID", "symbols": bad, "fields": [field]})
        invalid += len(bad)
    total = len(fields) * len(codes & facts.keys())
    assert result.counts[-1] == CheckCounts("published_optional_index_quote_cell", total, total-legal-invalid,
                                           legal, 0, invalid, 0)
    assert [gap for gap in result.gaps if "fields" in gap] == gaps
    assert result.state == PartitionState.INCOMPLETE


def test_daily_basic_warmup_only_exempts_volume_ratio_and_keeps_sorted_gaps():
    from backend.services.data_integrity.validation import daily_basic_result
    from backend.services.tushare_sync_engine import DAILY_BASIC_REQUIRED_FIELDS

    facts = {code: dict.fromkeys(DAILY_BASIC_REQUIRED_FIELDS, 1) for code in ("z", "a", "extra")}
    for code in ("z", "a"):
        facts[code].update(volume_ratio=None, turnover_rate=None, total_mv=0)
    result = daily_basic_result({"z", "a", "absent"}, facts, volume_ratio_warmup={"z": {}, "a": {}})
    counts = {c.unit: c for c in result.counts}
    assert counts["field_cell:volume_ratio"].legal_na == 2
    assert counts["field_cell:turnover_rate"].missing == 3
    assert counts["field_cell:total_mv"].invalid == 2
    assert [(g["classification"], g["symbols"]) for g in result.gaps if g.get("fields") == ["volume_ratio"]] == [
        ("LEGAL_NA", ["a", "z"]), ("MISSING", ["absent"]),
    ]
    assert result.state == PartitionState.INCOMPLETE
