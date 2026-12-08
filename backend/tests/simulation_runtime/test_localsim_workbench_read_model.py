from contextlib import nullcontext
from datetime import date
import os
from pathlib import Path
from uuid import uuid4

import psycopg2
from psycopg2.extras import RealDictCursor
import pytest

from backend.services.simulation_runtime.localsim_workbench import LocalSimWorkbenchService
from backend.services.simulation_runtime.localsim_workbench_read_model import LocalSimWorkbenchReadModel
from backend.tests.paper_trading_v2.fixtures_dev_db import _dev_dsn


MIGRATION = (Path(__file__).resolve().parents[3]
             / "backend/db/migrations/add_localsim_workbench_read_model_20261208.sql")
ROLLBACK = MIGRATION.with_suffix(".rollback.sql")


def _ddl_body(path):
    script = path.read_text(encoding="utf-8").strip()
    assert script.startswith("BEGIN;") and script.endswith("COMMIT;")
    return script.removeprefix("BEGIN;").removesuffix("COMMIT;")


@pytest.fixture
def dev_read_model():
    if os.getenv("AISTOCK_DEV_DB_E2E") != "1":
        pytest.skip("run against the existing guarded DEV database")
    conn = psycopg2.connect(**_dev_dsn())
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cur.execute("SET LOCAL lock_timeout = '4s'")
            cur.execute(_ddl_body(MIGRATION))
        yield conn, LocalSimWorkbenchReadModel(conn_factory=lambda: nullcontext(conn))
    finally:
        conn.rollback()
        conn.close()


def _seed_account(cur):
    account_id = "test_int_workbench_" + uuid4().hex
    cur.execute("SELECT package_id, manifest_sha256 FROM strategy_pkg.package WHERE manifest_sha256 IS NOT NULL LIMIT 1")
    package = cur.fetchone()
    assert package, "DEV requires an existing strategy package identity"
    package_id, digest = package["package_id"], package["manifest_sha256"]
    cur.execute("""INSERT INTO paper_v2.simulation_account_v1
        (account_id, account_hash, schema_version, account_name, broker_backend, package_id,
         manifest_sha256, admission_receipt_id, initial_capital, account_config_json, status, created_by)
        VALUES (%s, %s, 'simulation_account_v1', '测试模拟账户', 'local_sim', %s, %s,
                'test_int_workbench', 1000, '{}', 'ACTIVE', 'test_int_workbench')""", (account_id, account_id, package_id, digest))
    cur.execute("""INSERT INTO paper_v2.simulation_ledger_scope_v1
        (ledger_scope_id, ledger_scope_hash, scope_kind, source_identity, native_account_id, created_by)
        VALUES (%s, %s, 'SUCCESSOR_NATIVE', %s, %s, 'test_int_workbench')""",
                (account_id, account_id, account_id, account_id))
    cur.execute("""INSERT INTO paper_v2.portfolio
        (portfolio_id, portfolio_name, package_id, manifest_sha256, frozen_manifest_json,
         initial_cash, start_date, data_source, status)
        VALUES (%s, '测试模拟账户', %s, %s, '{}', 1000, '2026-01-05', 'DB_HISTORICAL', 'PAUSED')""",
                (account_id, package_id, digest))
    for day in (date(2026, 1, 5), date(2026, 1, 6)):
        run_id = f"{account_id}-{day}"
        cur.execute("""INSERT INTO paper_v2.run(run_id, portfolio_id, trade_date, status, data_source)
            VALUES (%s, %s, %s, 'COMPLETED', 'DB_HISTORICAL')""", (run_id, account_id, day))
        cur.execute("""INSERT INTO paper_v2.daily_snapshots
            (run_id, portfolio_id, trade_date, cash, market_value, nav, position_count, snapshot_time)
            VALUES (%s, %s, %s, 1000, 0, 1000, 0, %s)""", (run_id, account_id, day, f"{day} 15:00:00+08"))
    return account_id


def test_read_model_migration_publication_and_historical_correction(dev_read_model):
    conn, service = dev_read_model
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        account_id = _seed_account(cur)
        preparing = service.overview()
        assert preparing.refreshing and not preparing.complete
        assert preparing.items is None
        assert service._publish_pending(cur) >= 1

        projection = service.overview()
        assert projection.complete and not projection.refreshing
        assert service.overview(projection.revision).items is None
        published = next(account for account in projection.items if account.key == account_id)
        before = service.curve(account_id)
        assert service.curve(account_id, before.revision).items is None
        assert [point.date for point in before.items] == ["2026-01-05", "2026-01-06"]

        workbench = LocalSimWorkbenchService(repository=None)
        legacy = next(item for item in workbench.project_accounts(workbench._read_snapshot(cur)) if item.key == account_id)
        assert published.summary == legacy.summary
        assert before.items == legacy.curve

        cur.execute("SAVEPOINT projected_ledger_change")
        cur.execute("UPDATE paper_v2.daily_snapshots SET nav = 1020 WHERE portfolio_id = %s", (account_id,))
        assert service.overview(projection.revision).refreshing
        cur.execute("ROLLBACK TO SAVEPOINT projected_ledger_change")
        assert not service.overview(projection.revision).refreshing

        cur.execute("""UPDATE paper_v2.daily_snapshots SET cash = 1010, nav = 1010
            WHERE portfolio_id = %s AND trade_date = '2026-01-06'""", (account_id,))
        cur.execute("SELECT first_affected_day FROM paper_v2.localsim_workbench_pending_v1 WHERE account_id = %s", (account_id,))
        assert cur.fetchone()["first_affected_day"] == date(2026, 1, 6)
        assert service.curve(account_id, before.revision).items is None
        assert service._publish_pending(cur) == 1
        after = service.curve(account_id, before.revision)
        assert after.revision != before.revision
        assert after.items[0] == before.items[0]
        assert after.items[-1].value == "1010.0"
        assert after.items[-1].pnl is None
        revised = next(account for account in service.overview().items if account.key == account_id)
        assert revised.summary.cumulative_pnl is None
        assert service._publish_pending(cur) == 0

        next_account = _seed_account(cur)
        preparing = service.overview()
        assert not preparing.complete and preparing.refreshing
        assert any(account.key == account_id for account in preparing.items)
        assert all(account.key != next_account for account in preparing.items)
        assert service.overview(preparing.revision).items is None
        assert service._publish_pending(cur) == 1
        assert service.overview().complete

        cur.execute(_ddl_body(ROLLBACK))
        cur.execute("UPDATE paper_v2.simulation_account_v1 SET status = 'PAUSED' WHERE account_id = %s", (account_id,))
        assert not service.overview().refreshing
        cur.execute(_ddl_body(MIGRATION))
        assert service.overview().refreshing
        assert service._publish_pending(cur) >= 2
        assert not service.overview().refreshing
