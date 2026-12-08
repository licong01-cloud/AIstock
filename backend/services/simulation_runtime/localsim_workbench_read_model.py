"""Publish ledger-derived LocalSIM display data independently of page requests."""
from __future__ import annotations

import asyncio
import logging
from collections import Counter
from datetime import UTC, datetime

from psycopg2 import errors
from psycopg2.extras import Json, RealDictCursor, execute_values
from pydantic import BaseModel

from backend.db.pg_pool import get_conn
from backend.services.trading_core.errors import DataUnavailableError
from .localsim_workbench import TZ, LocalSimWorkbenchService
from .localsim_workbench_models import WorkbenchRow, WorkbenchSummary

logger = logging.getLogger(__name__)
_PENDING = "paper_v2.localsim_workbench_pending_v1"
_PUBLICATIONS = "paper_v2.localsim_workbench_read_model_v1"
_REVISION = "paper_v2.localsim_workbench_publication_v1"
_ACCOUNTS = "paper_v2.simulation_account_v1"
_PUBLICATION_LOCK = 318012608
_BATCH_SIZE = 6


class PublishedAccount(BaseModel):
    key: str
    summary: WorkbenchSummary


class PublishedOverview(BaseModel):
    revision: str
    generated_at: str | None
    complete: bool
    refreshing: bool
    items: list[PublishedAccount] | None = None


class PublishedCurve(BaseModel):
    account_id: str
    revision: str
    generated_at: str
    items: list[WorkbenchRow] | None


class LocalSimWorkbenchReadModel:
    def __init__(self, conn_factory=None):
        self.conn_factory = conn_factory or (lambda: get_conn(autocommit=False, manage_transaction=True))

    def refresh_pending(self) -> int:
        with self.conn_factory() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cur.execute("SET LOCAL statement_timeout = '20s'")
            return self._publish_pending(cur)

    @staticmethod
    def _publish_pending(cur) -> int:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s) AS acquired", (_PUBLICATION_LOCK,))
        if not cur.fetchone()["acquired"]:
            return 0
        cur.execute(f"""SELECT account_id, first_affected_day, curve FROM (
                SELECT q.account_id, q.first_affected_day, p.curve, q.source_xid
                FROM {_PENDING} q LEFT JOIN {_PUBLICATIONS} p USING (account_id)
                UNION ALL
                SELECT p.account_id, DATE '9999-12-31', p.curve, NULL::bigint
                FROM {_PUBLICATIONS} p JOIN {_ACCOUNTS} a USING (account_id)
                WHERE (p.published_at AT TIME ZONE 'Asia/Shanghai')::date <
                      (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Shanghai')::date
                  AND NOT EXISTS(SELECT 1 FROM {_PENDING} q WHERE q.account_id = p.account_id)
            ) scheduled ORDER BY source_xid NULLS LAST, account_id LIMIT %s""", (_BATCH_SIZE,))
        pending = cur.fetchall()
        if not pending:
            return 0

        affected, prior = {}, {}
        for row in pending:
            account_id = row["account_id"]
            affected[account_id] = (row["first_affected_day"].isoformat() if row["curve"] is not None else "0001-01-01")
            if row["curve"] is not None:
                prior[account_id] = [WorkbenchRow.model_validate(point) for point in row["curve"]]
        projector = LocalSimWorkbenchService(repository=None)
        batches = projector._read_snapshot(cur, account_ids=list(affected))
        calendar = [row["cal_date"] for row in batches["calendar"]]
        first_day, last_day = min(calendar, default=None), max(calendar, default=None)
        cur.execute(f"""INSERT INTO {_PENDING} AS pending (account_id, first_affected_day, source_xid)
            SELECT account_id, CASE WHEN calendar_first IS DISTINCT FROM %s::date THEN DATE '0001-01-01'
                                    ELSE DATE '9999-12-31' END, txid_current()
            FROM {_PUBLICATIONS}
            WHERE NOT (account_id = ANY(%s))
              AND (calendar_first, calendar_last) IS DISTINCT FROM (%s::date, %s::date)
            ORDER BY account_id
            ON CONFLICT (account_id) DO UPDATE SET
                first_affected_day = EXCLUDED.first_affected_day, source_xid = EXCLUDED.source_xid
            WHERE pending.first_affected_day > EXCLUDED.first_affected_day""",
                    (first_day, list(affected), first_day, last_day))
        projections = projector.project_accounts(batches, changed_from=affected, prior_curves=prior)
        if projections:
            execute_values(cur, f"""INSERT INTO {_PUBLICATIONS} AS previous
                    (account_id, revision, published_at, calendar_first, calendar_last, summary, curve)
                VALUES %s ON CONFLICT (account_id) DO UPDATE SET revision = EXCLUDED.revision,
                    published_at = EXCLUDED.published_at, calendar_first = EXCLUDED.calendar_first,
                    calendar_last = EXCLUDED.calendar_last, summary = EXCLUDED.summary, curve = EXCLUDED.curve
                    WHERE (previous.calendar_first, previous.calendar_last, previous.summary, previous.curve)
                        IS DISTINCT FROM (EXCLUDED.calendar_first, EXCLUDED.calendar_last, EXCLUDED.summary, EXCLUDED.curve)
                    OR (previous.published_at AT TIME ZONE 'Asia/Shanghai')::date <
                       (EXCLUDED.published_at AT TIME ZONE 'Asia/Shanghai')::date""",
                [(account.key, first_day, last_day, Json(account.summary.model_dump(mode="json")),
                  Json([point.model_dump(mode="json", exclude_none=True) for point in account.curve])) for account in projections],
                template=f"(%s, nextval('{_REVISION}'), statement_timestamp(), %s, %s, %s, %s)")
        removed = sorted(set(affected) - {account.key for account in projections})
        if removed:
            cur.execute(f"DELETE FROM {_PUBLICATIONS} WHERE account_id = ANY(%s)", (removed,))
        # Under repeatable read a concurrent change to a selected row causes rollback here.
        cur.execute(f"DELETE FROM {_PENDING} WHERE account_id = ANY(%s)", (list(affected),))
        return len(pending)

    def overview(self, known_revision: str | None = None) -> PublishedOverview:
        today = datetime.now(TZ).date().isoformat()
        try:
            with self.conn_factory() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"""WITH current_accounts AS MATERIALIZED (
                        SELECT a.account_id, p.revision, p.published_at
                        FROM {_ACCOUNTS} a LEFT JOIN {_PUBLICATIONS} p USING (account_id)
                    ), version AS (
                        SELECT md5(%s || COALESCE(jsonb_agg(jsonb_build_array(account_id, revision)
                            ORDER BY account_id)::text, '[]')) AS revision,
                            max(published_at) AS published_at, count(*) = count(revision) AS complete
                        FROM current_accounts
                    ), changes AS (
                        SELECT version.*, NOT complete OR EXISTS(SELECT 1 FROM {_PENDING}) AS refreshing FROM version
                    )
                    SELECT changes.*, CASE WHEN changes.revision IS DISTINCT FROM %s
                        AND (changes.complete OR changes.published_at IS NOT NULL) THEN
                        (SELECT COALESCE(jsonb_agg(jsonb_build_object('key', p.account_id, 'summary', p.summary)
                            ORDER BY a.created_at, a.account_id), '[]'::jsonb)
                        FROM {_ACCOUNTS} a JOIN {_PUBLICATIONS} p USING (account_id)) END AS items
                    FROM changes""", (today, known_revision))
                row = cur.fetchone()
        except errors.UndefinedTable:
            return PublishedOverview(revision="preparing", generated_at=None, complete=False, refreshing=True)

        items = row["items"]
        if items is not None:
            total_names = Counter(item["summary"]["name"] for item in items)
            counts: Counter = Counter()
            for item in items:
                summary = item["summary"]
                name = summary["name"]
                counts[name] += 1
                if total_names[name] > 1:
                    summary["name"] = f"{name} · 同名账户{counts[name]}"
                valuation_day = summary.get("valuation_day")
                if valuation_day and valuation_day != today:
                    if summary["valuation_state"] == "CURRENT":
                        summary["valuation_state"] = "STALE"
                    summary["today_pnl"] = None
                    if summary.get("today_note") != "最新估值尚未通过完整性核验":
                        summary["today_note"] = f"今天尚无权威估值；最近资产时点 {summary['economic_as_of']}"
        return PublishedOverview(revision=row["revision"],
                                 generated_at=(row["published_at"].isoformat() if row["published_at"] else None),
                                 complete=row["complete"], refreshing=row["refreshing"], items=items)

    def curve(self, account_id: str, known_revision: str | None = None) -> PublishedCurve:
        try:
            with self.conn_factory() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"""SELECT p.revision, p.published_at,
                    CASE WHEN p.revision::text IS DISTINCT FROM %s THEN p.curve END AS curve
                    FROM {_PUBLICATIONS} p JOIN {_ACCOUNTS} a USING (account_id)
                    WHERE p.account_id = %s""", (known_revision, account_id))
                row = cur.fetchone()
        except errors.UndefinedTable as exc:
            raise DataUnavailableError("账户历史曲线仍在准备") from exc
        if row is None:
            raise DataUnavailableError("账户历史曲线尚未发布")
        return PublishedCurve(account_id=account_id, revision=str(row["revision"]),
                              generated_at=row["published_at"].astimezone(UTC).isoformat(), items=row["curve"])


async def run_workbench_publication(shutdown: asyncio.Event) -> None:
    read_model = LocalSimWorkbenchReadModel()
    while not shutdown.is_set():
        try:
            count = await asyncio.to_thread(read_model.refresh_pending)
            if count == _BATCH_SIZE:
                continue
        except errors.UndefinedTable:
            logger.info("LocalSIM workbench publication schema is unavailable")
            return
        except (errors.SerializationFailure, errors.DeadlockDetected):
            logger.debug("LocalSIM workbench publications will retry after concurrent ledger commit")
        except Exception:
            logger.exception("LocalSIM workbench publication failed")
        try:
            await asyncio.wait_for(shutdown.wait(), timeout=5)
        except TimeoutError:
            continue
