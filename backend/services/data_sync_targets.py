"""Repository/service for autonomous market data sync targets and attempts.

This module is intentionally passive: it records desired sync work and attempt
outcomes, but it does not schedule, dispatch, or execute sync jobs.
"""

from __future__ import annotations

import hashlib
from contextlib import nullcontext
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timezone
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from psycopg2.extras import Json, RealDictCursor

from backend.db.pg_pool import get_conn

ConnectionProvider = Callable[[], Any]

TARGET_STATUSES = {"pending", "retry", "final_blocked", "reconciled"}
ATTEMPT_STATUSES = {"started", "failed", "retry", "final_blocked", "reconciled"}
JSON_COLUMNS = {"target_scope", "metadata", "context_json"}
SW_REFERENCE_RETRY_DATASETS = frozenset({"sw_index_member", "sw_index_classify"})
SW_REFERENCE_HISTORY_PENDING = "sw_reference_historical_evidence_pending"
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def sw_reference_retry_dataset(dataset: str, source: str | None, metadata: Any) -> str | None:
    if dataset != "sw_sector" or source != "integrity_repair":
        return None
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except ValueError:
            return None
    reference = metadata.get("integrity_dataset") if isinstance(metadata, Mapping) else None
    return reference if isinstance(reference, str) and reference in SW_REFERENCE_RETRY_DATASETS else None

# A single publication policy for fetch, health expectations and retry windows.
PUBLICATION_LAG_DAYS = {"margin_detail": 1, "etf_share_size": 1}
PUBLICATION_READY_AT = {"margin_detail": time(19, 10), "etf_share_size": time(8, 30)}
LATE_PUBLICATION_TAIL_DAYS = {"daily_basic": 5, "etf_share_size": 5, "margin_detail": 5, "stk_limit": 5,
                              "vix_index": 14, "stock_daily_afterhours": 5}


def publication_target_date(dataset, latest_trading, now_cn, previous_trading_day):
    """Latest published date; callback supplies the real trading calendar."""
    target = latest_trading
    for _ in range(PUBLICATION_LAG_DAYS.get(dataset, 0)):
        target = previous_trading_day(target)
        if target is None:
            raise ValueError("publication policy requires preceding trading calendar")
    ready_at = PUBLICATION_READY_AT.get(dataset)
    if ready_at and latest_trading == now_cn.date() and now_cn.time().replace(tzinfo=None) < ready_at:
        target = previous_trading_day(target)
        if target is None:
            raise ValueError("publication policy requires preceding trading calendar")
    return target


@dataclass(frozen=True)
class DataSyncTargetRecord:
    dataset: str
    data_source: str
    target_date: date | str | None = None
    target_scope: Mapping[str, Any] = field(default_factory=dict)
    target_id: str | None = None
    target_status: str = "pending"
    priority: int = 100
    required_before: datetime | None = None
    next_retry_at: datetime | None = None
    expected_rows: int | None = None
    observed_rows: int | None = None
    data_max_at: datetime | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class DataSyncAttemptRecord:
    target_id: str
    status: str
    attempt_id: str | None = None
    trigger_source: str | None = None
    worker_id: str | None = None
    run_id: str | None = None
    job_id: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    rows_written: int | None = None
    rows_observed: int | None = None
    coverage_ratio: float | None = None
    data_max_at: datetime | None = None
    error_message: str | None = None
    retry_after: datetime | None = None
    context_json: Mapping[str, Any] = field(default_factory=dict)


class DataSyncTargetRepository:
    """Persistence boundary for market.data_sync_targets and attempts."""

    def __init__(self, connection_provider: ConnectionProvider = get_conn) -> None:
        self._connection_provider = connection_provider

    @staticmethod
    def overview_target_counts(conn, recent_start: date | None) -> list[dict[str, Any]]:
        """Keep historical totals without loading each row into the overview."""
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT CASE
                           WHEN dataset = 'sw_sector' AND data_source = 'integrity_repair'
                                AND metadata->>'integrity_dataset' IN ('sw_index_member','sw_index_classify')
                               THEN metadata->>'integrity_dataset'
                           WHEN dataset = 'sw_sector' THEN 'sw_daily'
                           ELSE dataset
                       END AS dataset,
                       CASE WHEN target_date >= %s THEN target_date END AS recent_date,
                       target_status, COUNT(*) AS target_count,
                       COUNT(*) FILTER (WHERE target_date < %s) AS historical_count
                  FROM market.data_sync_targets
                 WHERE target_status IN ('final_blocked', 'retry')
                 GROUP BY 1, 2, 3
            """, (recent_start, recent_start))
            return [dict(row) for row in cur.fetchall()]

    def upsert_target(self, record: DataSyncTargetRecord | Mapping[str, Any], *, conn=None) -> dict[str, Any]:
        if conn is not None and conn.autocommit:
            raise ValueError("caller-owned target upsert requires a transaction")
        if isinstance(record, Mapping):
            record = DataSyncTargetRecord(**dict(record))
        self._validate_target_status(record.target_status)
        target_scope = _normalize_mapping(record.target_scope)
        reference = sw_reference_retry_dataset(
            record.dataset, record.data_source, record.metadata,
        )
        if reference and target_scope.get("operation") == "FETCH":
            if record.target_date != datetime.now(_SHANGHAI).date():
                # A validation of old evidence cannot submit a new mutable-master scan.
                return {}
            target_scope["reference_dataset"] = reference
        target_key_sha256 = make_target_key_sha256(
            dataset=record.dataset,
            data_source=record.data_source,
            target_date=record.target_date,
            target_scope=target_scope,
        )
        target_id = record.target_id or make_target_id(target_key_sha256)
        row = {
            "target_id": target_id,
            "dataset": record.dataset,
            "data_source": record.data_source,
            "target_date": record.target_date,
            "target_scope": target_scope,
            "target_key_sha256": target_key_sha256,
            "target_status": record.target_status,
            "priority": record.priority,
            "required_before": record.required_before,
            "next_retry_at": record.next_retry_at,
            "expected_rows": record.expected_rows,
            "observed_rows": record.observed_rows,
            "data_max_at": record.data_max_at,
            "metadata": _normalize_mapping(record.metadata),
        }
        columns = list(row)
        update_columns = [
            "target_status",
            "priority",
            "required_before",
            "next_retry_at",
            "expected_rows",
            "observed_rows",
            "data_max_at",
            "metadata",
        ]
        assignments = ", ".join(
            "metadata = data_sync_targets.metadata || EXCLUDED.metadata" if column == "metadata"
            else "next_retry_at = CASE WHEN data_sync_targets.data_source='integrity_repair' "
                 "AND data_sync_targets.target_status IN ('pending','retry') THEN "
                 "data_sync_targets.next_retry_at "
                 "ELSE EXCLUDED.next_retry_at END" if column == "next_retry_at"
            else "required_before = COALESCE(EXCLUDED.required_before, data_sync_targets.required_before)"
            if column == "required_before" else f"{column} = EXCLUDED.{column}"
            for column in update_columns
        )
        sql = f"""
            INSERT INTO market.data_sync_targets ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (dataset, data_source, target_key_sha256) DO UPDATE SET
                {assignments},
                updated_at = NOW()
            WHERE NOT (data_sync_targets.dataset='adj_factor'
                AND data_sync_targets.data_source='integrity_repair'
                AND data_sync_targets.target_status='final_blocked'
                AND COALESCE(data_sync_targets.metadata->>'adj_factor_validation_id'
                    = EXCLUDED.metadata->>'adj_factor_validation_id', FALSE))
            RETURNING *
        """
        factor_repair = (record.dataset == "adj_factor" and record.data_source == "integrity_repair"
                         and target_scope.get("operation") == "FETCH")
        with (self._connection_provider() if conn is None else nullcontext(conn)) as conn:
            with conn.cursor() as cur:
                if factor_repair and not row["metadata"].get("adj_factor_validation_id"):
                    cur.execute("""SELECT validation_id FROM market.dataset_date_refresh_audit
                        WHERE dataset='adj_factor' AND trade_date=%s AND data_source='canonical_db'
                          AND data_revision=validated_revision""", (record.target_date,))
                    proof = cur.fetchone()
                    if proof and proof[0]:
                        row["metadata"]["adj_factor_validation_id"] = proof[0]
                cur.execute(sql, [self._adapt(column, row[column]) for column in columns])
                if factor_repair:
                    written = self._rows(cur)
                    if written:
                        return written[0]
                    # The conflict guard preserves an existing target at the same proof.
                    cur.execute("""SELECT * FROM market.data_sync_targets
                        WHERE dataset=%s AND data_source=%s AND target_key_sha256=%s""",
                        (record.dataset, record.data_source, target_key_sha256))
                return self._row(cur)

    def park_adj_factor_repair(self, target_id: str, *, validation_id: str | None, reason: str) -> bool:
        """End timed retries only while the exact dated validation is current."""
        if not validation_id:
            return False
        with self._connection_provider() as conn, conn.cursor() as cur:
            cur.execute("""WITH proof AS (
                SELECT p.trade_date FROM market.dataset_date_refresh_audit p
                JOIN market.data_sync_targets t ON t.target_date=p.trade_date
                WHERE t.target_id=%s AND p.dataset='adj_factor' AND p.data_source='canonical_db'
                  AND p.validation_id=%s AND p.data_revision=p.validated_revision
                  AND p.validation_status IN ('INCOMPLETE','UNVERIFIED')
                FOR SHARE OF p
            )
            UPDATE market.data_sync_targets t SET target_status='final_blocked',next_retry_at=NULL,
                last_error_message=%s,blocked_at=clock_timestamp(),updated_at=clock_timestamp(),
                metadata=t.metadata || jsonb_build_object('adj_factor_validation_id',%s::text,'failure_category',%s::text)
            FROM proof WHERE t.target_id=%s AND t.target_date=proof.trade_date
                AND t.dataset='adj_factor' AND t.data_source='integrity_repair'
                AND t.target_status IN ('pending','retry')""",
                (target_id, validation_id, reason, validation_id, reason, target_id))
            return cur.rowcount == 1

    def settle_sw_reference_retry(
        self, conn, *, target_id: str, reference: str, day: date, today: date,
    ) -> bool:
        """Settle an exact reference retry against its own dated validation."""
        from .data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
        from .data_integrity.contracts import effective_partition

        if reference not in SW_REFERENCE_RETRY_DATASETS or conn.autocommit:
            raise ValueError("Shenwan reference settlement requires a scoped transaction")
        if day > today:
            return True
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Canonical partition first, in the same lock order as integrity publication.
            cur.execute("""SELECT * FROM market.dataset_date_refresh_audit
                WHERE dataset=%s AND trade_date=%s AND data_source='canonical_db' FOR SHARE""",
                (reference, day))
            partition = effective_partition(cur.fetchone(), scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
            verified = partition["source_complete"] and partition["state"] == "VALID"
            if not verified and day == today:
                return False
            # The live endpoints observe today's master and cannot recapture an earlier reference date.
            status = "reconciled" if verified else "final_blocked"
            reason = None if verified else SW_REFERENCE_HISTORY_PENDING
            metadata = {
                "integrity_reference_state": "validated" if verified else "awaiting_dated_evidence",
                "canonical_validation_id": partition.get("validation_id"),
                "canonical_data_revision": partition.get("data_revision"),
            }
            if reason:
                metadata["failure_category"] = reason
            cur.execute("""UPDATE market.data_sync_targets
                SET target_status=%s,next_retry_at=NULL,last_error_message=%s,
                    metadata=(metadata-'failure_category') || %s::jsonb,updated_at=clock_timestamp(),
                    reconciled_at=CASE WHEN %s='reconciled' THEN clock_timestamp() ELSE NULL END,
                    blocked_at=CASE WHEN %s='final_blocked' THEN clock_timestamp() ELSE NULL END
                WHERE target_id=%s AND target_date=%s AND dataset='sw_sector'
                  AND data_source='integrity_repair' AND metadata->>'integrity_dataset'=%s
                  AND target_scope->>'operation'='FETCH'
                  AND (target_status IN ('pending','retry')
                       OR (target_status='final_blocked' AND %s='reconciled'))""",
                (status, reason, Json(metadata), status, status, target_id, day, reference, status))
            if cur.rowcount:
                cur.execute("""UPDATE market.data_alerts SET acknowledged=TRUE,ack_at=clock_timestamp()
                    WHERE dataset='sw_sector' AND NOT acknowledged AND details->>'target_id'=%s
                      AND (alert_type IN ('retry_pending','retry_exhausted')
                           OR (alert_type='gap' AND details->>'alert_gate'='data_sync_targets_final_state'
                               AND details->>'retry_result'='pending'))""", (target_id,))
        return True

    def get_target(self, target_id: str) -> dict[str, Any] | None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM market.data_sync_targets WHERE target_id = %s", (target_id,))
                rows = self._rows(cur)
                return rows[0] if rows else None

    def lock_retry_target(self, conn, target_id: str) -> dict[str, Any] | None:
        """Serialize retry admission and exhaustion on the persisted target."""
        if conn.autocommit:
            raise ValueError("target lock requires a transaction")
        with conn.cursor() as cur:
            cur.execute(
                """SELECT * FROM market.data_sync_targets
                    WHERE target_id=%s AND target_status IN ('pending', 'retry')
                      AND COALESCE(target_scope->>'operation', 'FETCH') <> 'VALIDATE_ONLY'
                    FOR UPDATE""",
                (target_id,),
            )
            rows = self._rows(cur)
            return rows[0] if rows else None

    def has_active_retry_job(self, conn, *, target_id: str, dataset: str, lease_minutes: int) -> bool:
        """Check the live job lease after locking the target, including legacy unlinked retries."""
        with conn.cursor() as cur:
            cur.execute(
                """SELECT EXISTS (
                    SELECT 1 FROM market.ingestion_jobs
                    WHERE status IN ('queued', 'pending', 'running') AND finished_at IS NULL
                      AND (summary->>'via' = 'go_init' OR COALESCE(started_at, created_at) >=
                           clock_timestamp() - make_interval(mins => %s))
                      AND (summary->>'data_sync_target_id' = %s
                           OR (summary->>'triggered_by' = 'auto_retry'
                               AND lower(summary->>'dataset') = %s))
                )""",
                (lease_minutes, target_id, dataset),
            )
            return bool(cur.fetchone()[0])

    def record_attempt(self, record: DataSyncAttemptRecord | Mapping[str, Any], *, conn=None) -> dict[str, Any]:
        if isinstance(record, Mapping):
            record = DataSyncAttemptRecord(**dict(record))
        self._validate_attempt_status(record.status)
        attempt_id = record.attempt_id or f"dsa_{uuid4().hex}"
        with (self._connection_provider() if conn is None else nullcontext(conn)) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COALESCE(MAX(attempt_no), 0) + 1
                    FROM market.data_sync_attempts
                    WHERE target_id = %s
                    """,
                    (record.target_id,),
                )
                attempt_no = int(cur.fetchone()[0])
                row = {
                    "attempt_id": attempt_id,
                    "target_id": record.target_id,
                    "attempt_no": attempt_no,
                    "status": record.status,
                    "trigger_source": record.trigger_source,
                    "worker_id": record.worker_id,
                    "run_id": record.run_id,
                    "job_id": record.job_id,
                    "started_at": record.started_at,
                    "finished_at": record.finished_at,
                    "rows_written": record.rows_written,
                    "rows_observed": record.rows_observed,
                    "coverage_ratio": record.coverage_ratio,
                    "data_max_at": record.data_max_at,
                    "error_message": record.error_message,
                    "retry_after": record.retry_after,
                    "context_json": _normalize_mapping(record.context_json),
                }
                columns = list(row)
                cur.execute(
                    f"""
                    INSERT INTO market.data_sync_attempts ({", ".join(columns)})
                    VALUES ({", ".join(["%s"] * len(columns))})
                    RETURNING *
                    """,
                    [self._adapt(column, row[column]) for column in columns],
                )
                attempt = self._row(cur)
                self._touch_target_after_attempt(cur, record, attempt_id)
                return attempt

    def mark_retry(
        self,
        target_id: str,
        *,
        retry_after: datetime | None = None,
        reason: str | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self._mark_target(
            target_id,
            status="retry",
            retry_after=retry_after,
            error_message=reason,
            context=context,
        )

    def mark_final_blocked(
        self,
        target_id: str,
        *,
        reason: str,
        context: Mapping[str, Any] | None = None,
        conn=None,
    ) -> dict[str, Any]:
        return self._mark_target(target_id, status="final_blocked", error_message=reason, context=context, conn=conn)

    def mark_reconciled(
        self,
        target_id: str,
        *,
        observed_rows: int | None = None,
        data_max_at: datetime | None = None,
        context: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self._mark_target(
            target_id,
            status="reconciled",
            observed_rows=observed_rows,
            data_max_at=data_max_at,
            context=context,
        )

    def list_fillable_targets(
        self,
        *,
        dataset: str | None = None,
        data_source: str | None = None,
        due_at: datetime | None = None,
        limit: int = 100,
        exclude_operation: str | None = None,
        latest_per_dataset: bool = False,
    ) -> list[dict[str, Any]]:
        due_at = due_at or datetime.now(timezone.utc)
        limit = max(1, min(int(limit or 100), 1000))
        filters = [
            "target_status IN ('pending', 'retry')",
            "(next_retry_at IS NULL OR next_retry_at <= %s)",
        ]
        params: list[Any] = [due_at]
        if dataset:
            filters.append("dataset = %s")
            params.append(dataset)
        if data_source:
            filters.append("data_source = %s")
            params.append(data_source)
        if exclude_operation:
            filters.append("COALESCE(target_scope->>'operation','FETCH') <> %s")
            params.append(exclude_operation)
        params.append(limit)
        query = f"""
            SELECT * FROM market.data_sync_targets
            WHERE {" AND ".join(filters)}
            ORDER BY priority ASC, COALESCE(required_before, created_at) ASC, created_at ASC
            LIMIT %s
        """
        if latest_per_dataset:
            # The dispatcher runs at most one retry per dataset. Rank before
            # LIMIT so one historical backlog cannot hide every other dataset.
            # Keep explicit priority, due leases and all old targets intact;
            # validation-only consumers retain the default FIFO order.
            query = f"""
                WITH due AS (
                    SELECT target_id, priority,
                           ROW_NUMBER() OVER (
                               PARTITION BY dataset
                               ORDER BY priority, target_date DESC NULLS LAST,
                                        COALESCE(required_before, created_at), created_at, target_id
                           ) AS retry_rank
                    FROM market.data_sync_targets
                    WHERE {" AND ".join(filters)}
                )
                SELECT target.* FROM market.data_sync_targets AS target
                JOIN due ON due.target_id = target.target_id
                ORDER BY due.priority, due.retry_rank, target.target_date DESC NULLS LAST,
                         COALESCE(target.required_before, target.created_at), target.created_at, target.target_id
                LIMIT %s
            """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    query,
                    params,
                )
                return self._rows(cur)

    def claim_fillable_target(
        self,
        target_id: str,
        *,
        claimed_until: datetime,
        due_at: datetime | None = None,
    ) -> dict[str, Any] | None:
        """Atomically lease one due target before creating any job or attempt row."""

        due_at = due_at or datetime.now(timezone.utc)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE market.data_sync_targets
                    SET next_retry_at = %s,
                        updated_at = NOW()
                    WHERE target_id = %s
                      AND target_status IN ('pending', 'retry')
                      AND (next_retry_at IS NULL OR next_retry_at <= %s)
                    RETURNING *
                    """,
                    (claimed_until, target_id, due_at),
                )
                rows = self._rows(cur)
                return rows[0] if rows else None

    def list_attempts(self, target_id: str, *, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM market.data_sync_attempts
                    WHERE target_id = %s
                    ORDER BY attempt_no DESC
                    LIMIT %s
                    """,
                    (target_id, limit),
                )
                return self._rows(cur)

    def _touch_target_after_attempt(self, cur: Any, record: DataSyncAttemptRecord, attempt_id: str) -> None:
        next_status = record.status if record.status in {"retry", "final_blocked", "reconciled"} else None

        status_sql = ", target_status = %s" if next_status else ""
        params: list[Any] = [
            attempt_id,
            record.status,
            record.error_message,
            record.retry_after,
            record.rows_observed,
            record.data_max_at,
        ]
        if next_status:
            params.append(next_status)
        cur.execute(
            f"""
            UPDATE market.data_sync_targets
            SET attempt_count = attempt_count + 1,
                last_attempt_id = %s,
                last_attempt_status = %s,
                last_error_message = %s,
                next_retry_at = COALESCE(%s, next_retry_at),
                observed_rows = COALESCE(%s, observed_rows),
                data_max_at = COALESCE(%s, data_max_at)
                {status_sql},
                updated_at = NOW(),
                reconciled_at = CASE WHEN %s = 'reconciled' THEN NOW() ELSE reconciled_at END,
                blocked_at = CASE WHEN %s = 'final_blocked' THEN NOW() ELSE blocked_at END
            WHERE target_id = %s
            """,
            [*params, next_status, next_status, record.target_id],
        )
        if cur.rowcount == 0:
            raise ValueError(f"data sync target not found: {record.target_id}")

    def _mark_target(
        self,
        target_id: str,
        *,
        status: str,
        retry_after: datetime | None = None,
        error_message: str | None = None,
        observed_rows: int | None = None,
        data_max_at: datetime | None = None,
        context: Mapping[str, Any] | None = None,
        conn=None,
    ) -> dict[str, Any]:
        self._validate_target_status(status)
        metadata_patch = _normalize_mapping(context or {})
        with (self._connection_provider() if conn is None else nullcontext(conn)) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE market.data_sync_targets
                    SET target_status = %s,
                        next_retry_at = %s,
                        last_error_message = COALESCE(%s, last_error_message),
                        observed_rows = COALESCE(%s, observed_rows),
                        data_max_at = COALESCE(%s, data_max_at),
                        metadata = metadata || %s::jsonb,
                        updated_at = NOW(),
                        reconciled_at = CASE WHEN %s = 'reconciled' THEN NOW() ELSE reconciled_at END,
                        blocked_at = CASE WHEN %s = 'final_blocked' THEN NOW() ELSE blocked_at END
                    WHERE target_id = %s
                    RETURNING *
                    """,
                    (
                        status,
                        retry_after,
                        error_message,
                        observed_rows,
                        data_max_at,
                        Json(metadata_patch, dumps=_json_dumps),
                        status,
                        status,
                        target_id,
                    ),
                )
                if cur.rowcount == 0:
                    raise ValueError(f"data sync target not found: {target_id}")
                return self._row(cur)

    @staticmethod
    def _validate_target_status(status: str) -> None:
        if status not in TARGET_STATUSES:
            raise ValueError(f"unsupported data sync target status: {status}")

    @staticmethod
    def _validate_attempt_status(status: str) -> None:
        if status not in ATTEMPT_STATUSES:
            raise ValueError(f"unsupported data sync attempt status: {status}")

    @staticmethod
    def _adapt(column: str, value: Any) -> Any:
        if column in JSON_COLUMNS:
            return Json(value or {}, dumps=_json_dumps)
        return value

    @staticmethod
    def _rows(cur: Any) -> list[dict[str, Any]]:
        rows = cur.fetchall()
        if not rows:
            return []
        if isinstance(rows[0], Mapping):
            return [dict(row) for row in rows]
        columns = [description[0] for description in cur.description]
        return [dict(zip(columns, row)) for row in rows]

    @classmethod
    def _row(cls, cur: Any) -> dict[str, Any]:
        rows = cls._rows(cur)
        if not rows:
            raise ValueError("data sync repository write returned no row")
        return rows[0]


class DataSyncTargetService:
    """Thin service wrapper that exposes the repository as the status source."""

    def __init__(self, repository: DataSyncTargetRepository | None = None) -> None:
        self.repository = repository or DataSyncTargetRepository()

    def upsert_target(self, record: DataSyncTargetRecord | Mapping[str, Any]) -> dict[str, Any]:
        return self.repository.upsert_target(record)

    def record_attempt(self, record: DataSyncAttemptRecord | Mapping[str, Any]) -> dict[str, Any]:
        return self.repository.record_attempt(record)

    def mark_retry(self, target_id: str, **kwargs: Any) -> dict[str, Any]:
        return self.repository.mark_retry(target_id, **kwargs)

    def mark_final_blocked(self, target_id: str, **kwargs: Any) -> dict[str, Any]:
        return self.repository.mark_final_blocked(target_id, **kwargs)

    def mark_reconciled(self, target_id: str, **kwargs: Any) -> dict[str, Any]:
        return self.repository.mark_reconciled(target_id, **kwargs)

    def get_target(self, target_id: str) -> dict[str, Any] | None:
        return self.repository.get_target(target_id)

    def list_fillable_targets(self, **kwargs: Any) -> list[dict[str, Any]]:
        return self.repository.list_fillable_targets(**kwargs)

    def claim_fillable_target(self, target_id: str, **kwargs: Any) -> dict[str, Any] | None:
        return self.repository.claim_fillable_target(target_id, **kwargs)

    def list_attempts(self, target_id: str, **kwargs: Any) -> list[dict[str, Any]]:
        return self.repository.list_attempts(target_id, **kwargs)


def make_target_key_sha256(
    *,
    dataset: str,
    data_source: str,
    target_date: date | str | None = None,
    target_scope: Mapping[str, Any] | None = None,
) -> str:
    payload = {
        "dataset": dataset,
        "data_source": data_source,
        "target_date": target_date,
        "target_scope": _normalize_mapping(target_scope or {}),
    }
    return hashlib.sha256(_json_dumps(payload).encode("utf-8")).hexdigest()


def make_target_id(target_key_sha256: str) -> str:
    return f"dst_{target_key_sha256[:24]}"


def _normalize_mapping(value: Mapping[str, Any]) -> dict[str, Any]:
    return json.loads(_json_dumps(dict(value)))


def _json_dumps(value: Any) -> str:
    return json.dumps(_normalize_json(value), ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _normalize_json(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _normalize_json(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_normalize_json(item) for item in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value
