"""Unified Tushare sync engine — replaces per-dataset ingestion scripts.

Consumes DatasetSpec definitions and uses the shared rate limiter to fetch
data from Tushare and upsert into PostgreSQL via ON CONFLICT.
"""
from __future__ import annotations

import datetime as dt
import importlib
import json
import logging
import math
import os
import time
import uuid
from zoneinfo import ZoneInfo
from contextvars import ContextVar
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional

import psycopg2
import psycopg2.extras as pgx

from ..db.pg_pool import get_conn
from .trading_calendar_status import TradingCalendarStatusService
from .data_refresh_audit import DataRefreshAuditRepository
from .data_sync_targets import (
    DataSyncAttemptRecord,
    DataSyncTargetRecord,
    DataSyncTargetRepository,
    LATE_PUBLICATION_TAIL_DAYS,
    PUBLICATION_LAG_DAYS,
    publication_target_date,
)
from .tushare_rate_limiter import get_limiter
from .tushare_event_inputs import EVENT_DATASETS
from .tushare_us_market_inputs import US_DATASETS
from .tushare_dataset_specs import (
    DAILY_BASIC, DatasetSpec, QueryMode, complete_stk_limit_daily_references, stk_limit_prices_valid,
)

PIT_SOURCE_DATASETS = {"stock_basic", "stock_st"}
FINANCIAL_EVENT_RAW_DATASETS = {
    "tushare_forecast_raw": "forecast",
    "tushare_express_raw": "express",
    "tushare_fina_indicator_raw": "fina_indicator",
}
ZERO_ROW_VALID_DATASETS = {
    "dividend",
    "suspend_d",
    "stock_st",
    "stock_st_events",
    *FINANCIAL_EVENT_RAW_DATASETS,
    *EVENT_DATASETS,
}
DENSE_STOCK_PANELS = frozenset({"bak_basic", "cyq_perf"})
NULL_PRESERVING_DATASETS = frozenset(LATE_PUBLICATION_TAIL_DAYS) | DENSE_STOCK_PANELS | US_DATASETS
# Bound one repair attempt, not completeness. Remaining keys retain the same
# existing date retry target and already committed facts are reused next time.
DENSE_PANEL_REPAIR_BATCH = 32
_SW_RETAINED_OMISSIONS_COLLECTOR: ContextVar[Optional[List[Dict[str, Any]]]] = ContextVar(
    "_SW_RETAINED_OMISSIONS_COLLECTOR",
    default=None,
)
_SW_REQUESTED_L2_CODE: ContextVar[Optional[str]] = ContextVar(
    "_SW_REQUESTED_L2_CODE",
    default=None,
)
DENSE_CYQ_FIELDS = ("his_low", "his_high", "cost_15pct", "cost_50pct",
                    "cost_85pct", "weight_avg", "winner_rate")

# BUG-1425: contract version for the daily_basic required-field coverage
# receipt written into refresh-audit metadata. Must stay in sync with
# audit_backed_data_health._status_from_audit validation.
DAILY_BASIC_COVERAGE_RECEIPT_SCHEMA = "daily_basic_required_field_coverage_v1"
DAILY_BASIC_REQUIRED_FIELD = "turnover_rate_f"
DAILY_BASIC_REQUIRED_FIELDS = ("turnover_rate", "turnover_rate_f", "volume_ratio", "total_mv", "circ_mv")
DAILY_BASIC_REQUIRED_RATIO = 0.95


def _is_finite_number(value: Any) -> bool:
    """Return True when value is a real, finite number (not NaN/inf/None)."""
    if value is None:
        return False
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float, Decimal)):
        try:
            return not math.isnan(float(value)) and not math.isinf(float(value))
        except (TypeError, ValueError, OverflowError):
            return False
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in {"nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}:
            return False
        try:
            parsed = float(text)
        except ValueError:
            return False
        return not math.isnan(parsed) and not math.isinf(parsed)
    return False


def _daily_basic_required_field_coverage_receipt(
    rows: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Build the required-field coverage receipt for a daily_basic batch.

    BUG-1425: the freshness gate in audit_backed_data_health requires this
    receipt in the refresh-audit metadata for every successful daily_basic
    sync. The receipt proves the ``turnover_rate_f`` field coverage so the
    gate does not fall back to ``required_field_coverage_unproven``.
    """
    row_count = len(rows)
    finite_count = sum(
        1
        for row in rows
        if _is_finite_number(row.get(DAILY_BASIC_REQUIRED_FIELD))
    )
    ratio = finite_count / row_count if row_count > 0 else 0.0
    # Same finite-field set as the monthly frozen-source contract. Keep the
    # legacy single-field receipt for existing health readers, but retry if
    # any mandatory column is late; nullable valuations are excluded.
    complete_rows = sum(
        all(_is_finite_number(row.get(field)) for field in DAILY_BASIC_REQUIRED_FIELDS)
        and all(float(row[field]) > 0 for field in ("total_mv", "circ_mv"))
        for row in rows
    )
    return {
        "schema_version": DAILY_BASIC_COVERAGE_RECEIPT_SCHEMA,
        "field": DAILY_BASIC_REQUIRED_FIELD,
        "finite_count": finite_count,
        "row_count": row_count,
        "ratio": ratio,
        "required_ratio": DAILY_BASIC_REQUIRED_RATIO,
        "required_fields": list(DAILY_BASIC_REQUIRED_FIELDS),
        "required_fields_ratio": complete_rows / row_count if row_count else 0.0,
        # Batch-local observations, not new completeness thresholds. Nullable
        # valuations may legitimately be NULL; preserve and expose that fact
        # instead of hiding all columns behind a row-count success receipt.
        "source_field_observation": {
            "schema_version": "daily_basic_source_field_observation_v1",
            "scope": "fetched_batch_only",
            "threshold_enforced": False,
            "fields": {
                column: {
                    "finite_count": sum(_is_finite_number(row.get(column)) for row in rows),
                    "non_finite_count": sum(not _is_finite_number(row.get(column)) for row in rows),
                }
                for column, kind in DAILY_BASIC.columns.items() if kind == "numeric"
            },
        },
    }


def _etf_share_size_publication_quality(
    rows: List[Dict[str, Any]],
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Detect the provider's shares-only intermediate publication stage.

    Tushare can publish all ETF share rows before any daily size values are
    available. Requiring a percentage would create an arbitrary universe-size
    gate and would penalize legitimate late overseas ETFs. The narrow contract
    here only rejects an entire source field being unavailable for the day.
    """

    row_count = len(rows)
    share_count = sum(1 for row in rows if _is_finite_number(row.get("total_share")))
    size_count = sum(1 for row in rows if _is_finite_number(row.get("total_size")))
    receipt = {
        "schema_version": "etf_share_size_publication_quality_v1",
        "row_count": row_count,
        "total_share_finite_count": share_count,
        "total_size_finite_count": size_count,
    }
    if row_count > 0 and share_count > 0 and size_count > 0:
        return receipt, {"quality_status": "ok"}
    return receipt, {
        "quality_status": "low_coverage",
        "failure_category": "required_source_field_unpublished",
    }


def _stk_limit_publication_quality(
    rows: List[Dict[str, Any]],
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Observe this fetched batch, without inventing a stock coverage threshold.

    Individual suspended/unlimited securities may have provider NULLs. A
    nonempty market batch with no positive pre_close, however, cannot prove
    publication of the field required by the existing monthly source contract.
    """
    positive_count = sum(
        _is_finite_number(row.get("pre_close")) and float(row["pre_close"]) > 0
        for row in rows
    )
    receipt = {
        "schema_version": "stk_limit_publication_quality_v1",
        "scope": "fetched_batch_only",
        "row_count": len(rows),
        "pre_close_positive_count": positive_count,
    }
    if positive_count:
        return receipt, {"quality_status": "ok"}
    return receipt, {
        "quality_status": "low_coverage",
        "failure_category": "required_source_field_unpublished",
    }


def _stk_limit_source_prices_valid(reference, upper, lower) -> bool:
    """Validate raw source facts, not a consumer's executable-limit contract.

    Tushare publishes a zero lower boundary on unlimited sessions (e.g. BJ IPO
    day). Preserve that fact, never invent a positive lower limit. Consumers
    retain their separate strict positive-limit / applicability checks.
    """
    if stk_limit_prices_valid({"pre_close": reference, "up_limit": upper, "down_limit": lower}):
        return True
    return (all(_is_finite_number(value) for value in (reference, upper, lower))
            and float(reference) > 0 and float(upper) >= float(reference)
            and float(lower) == 0)


_logger = logging.getLogger(__name__)

_DIVIDEND_ECONOMIC_COLUMNS = (
    "stk_div",
    "stk_bo_rate",
    "stk_co_rate",
    "cash_div",
    "cash_div_tax",
)


class DividendSourceVersionConflict(RuntimeError):
    """Tushare returned irreconcilable dividend versions for one action."""

    failure_category = "source_version_conflict"

    def __init__(self, message: str, *, context: Dict[str, Any]):
        super().__init__(message)
        self.context = context


@dataclass
class SyncResult:
    dataset: str
    mode: str
    job_id: uuid.UUID
    total_batches: int = 0
    success_batches: int = 0
    failed_batches: int = 0
    inserted_rows: int = 0
    canonicalized_source_revisions: int = 0
    error: Optional[str] = None
    periods: List[str] | None = None
    quality_warnings: List[Dict[str, Any]] | None = None

    @property
    def ok(self) -> bool:
        return self.failed_batches == 0 and self.error is None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "dataset": self.dataset,
            "mode": self.mode,
            "job_id": str(self.job_id),
            "total_batches": self.total_batches,
            "success_batches": self.success_batches,
            "failed_batches": self.failed_batches,
            "inserted_rows": self.inserted_rows,
            "canonicalized_source_revisions": self.canonicalized_source_revisions,
            "error": self.error,
            "periods": self.periods or [],
            **({"quality_warnings": self.quality_warnings} if self.quality_warnings else {}),
        }


@dataclass
class AuditSeedResult:
    max_table_date: dt.date
    safe_cursor: dt.date
    success_dates: int = 0
    failed_gap_dates: int = 0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _pro_api():
    """Lazy-load tushare and return a pro_api instance."""
    token = os.getenv("TUSHARE_TOKEN")
    if not token:
        raise RuntimeError("TUSHARE_TOKEN not set")
    ts = importlib.import_module("tushare")
    return ts.pro_api(token)


TUSHARE_DATAAPI_URL = "http://api.waditu.com/dataapi"
TUSHARE_HTTP_TIMEOUT_SECONDS = 30.0


class TushareHttpError(RuntimeError):
    """Upstream tushare dataapi returned an HTTP or protocol-level error.

    tushare<=1.4.29's ``DataApi.query`` evaluates ``if res:`` on the
    ``requests.Response`` object; a response with status >= 400 is falsy,
    so rate limiting (429) and gateway errors (5xx) are silently converted
    into an empty DataFrame instead of an exception (BUG-947). The sync
    engine must never treat those failures as a legitimate empty payload,
    so it queries the same dataapi endpoint directly and raises here.
    """


def _http_post(url: str, payload: Dict[str, Any], timeout: float):
    """Isolated HTTP POST so tests can stub transport without requests."""
    import requests

    return requests.post(url, json=payload, timeout=timeout)


def _query_tushare_dataapi(
    api_name: str,
    params: Dict[str, Any],
    fields: str,
    *,
    token: str,
    with_page_info: bool = False,
) -> List[Dict[str, Any]] | tuple[List[Dict[str, Any]], Optional[bool]]:
    """Query the tushare dataapi endpoint without masking HTTP errors.

    Returns a list of row dicts keyed by the API field names. Only a
    protocol-level success (``code == 0``) with zero items yields an
    empty list — a legitimately empty payload. HTTP status >= 400 and
    ``code != 0`` raise :class:`TushareHttpError` so the caller's retry
    loop sees real upstream failures.
    """
    payload = {
        "api_name": api_name,
        "token": token,
        "params": params,
        "fields": fields,
    }
    res = _http_post(
        f"{TUSHARE_DATAAPI_URL}/{api_name}", payload, TUSHARE_HTTP_TIMEOUT_SECONDS
    )
    status_code = int(getattr(res, "status_code", 0) or 0)
    if status_code >= 400 or status_code == 0:
        body_preview = str(getattr(res, "text", "") or "")[:200]
        raise TushareHttpError(
            f"tushare {api_name} HTTP {status_code or 'unknown'}: {body_preview}"
        )
    try:
        result = res.json()
    except ValueError as exc:
        raise TushareHttpError(
            f"tushare {api_name} returned non-JSON body: {exc}"
        ) from exc
    if not isinstance(result, dict):
        raise TushareHttpError(f"{api_name} response schema has no result object")
    code = result.get("code")
    if type(code) is not int or code != 0:
        raise TushareHttpError(
            f"tushare {api_name} code={code}: {result.get('msg')}"
        )
    # BUG-2187: a missing payload is not a completed zero-event query. Do not
    # coerce None/missing fields/items to [], or zip away malformed cells.
    data = result.get("data")
    if not isinstance(data, dict):
        raise TushareHttpError(f"{api_name} response schema has no data object")
    columns, items = data.get("fields"), data.get("items")
    requested = {field.strip() for field in fields.split(",") if field.strip()}
    if (
        not isinstance(columns, list)
        or any(not isinstance(column, str) or not column for column in columns)
        or len(set(columns)) != len(columns)
        or not isinstance(items, list)
        or (items and not requested.issubset(columns))
        or any(not isinstance(item, (list, tuple)) or len(item) != len(columns) for item in items)
    ):
        raise TushareHttpError(f"{api_name} response schema differs from requested fields or row width")
    # Extra/reordered fields and explicit provider NULL remain legitimate.
    # Empty fields+items is the provider's valid zero-record response.
    rows = [dict(zip(columns, item)) for item in items]
    if with_page_info:
        has_more = data.get("has_more")
        if has_more is not None and type(has_more) is not bool:
            raise TushareHttpError(f"{api_name} response has invalid has_more")
        return rows, has_more
    return rows


def _parse_ymd(val) -> Optional[dt.date]:
    if not val:
        return None
    try:
        s = str(val)
        if len(s) == 8:
            return dt.date(int(s[:4]), int(s[4:6]), int(s[6:]))
        return dt.date.fromisoformat(s)
    except Exception:
        _logger.warning("_parse_ymd: failed to parse date value %r", val)
        return None


def _canonical_numeric(value: Any) -> str:
    """Return a stable key while treating provider null and zero as equivalent."""
    if value is None or str(value).strip() == "":
        return "0"
    try:
        normalized = Decimal(str(value)).normalize()
    except (InvalidOperation, ValueError):
        return f"invalid:{value!s}"
    return "0" if normalized == 0 else str(normalized)


def _canonical_date(value: Any) -> str:
    parsed = _parse_ymd(value)
    return parsed.isoformat() if parsed is not None else ""


def _dividend_economic_key(row: Dict[str, Any]) -> tuple[str, ...]:
    return tuple(
        _canonical_numeric(row.get(column))
        for column in _DIVIDEND_ECONOMIC_COLUMNS
    )


def _dividend_revision_time_rank(row: Dict[str, Any]) -> tuple[str, str]:
    return (
        _canonical_date(row.get("imp_ann_date")),
        _canonical_date(row.get("base_date")),
    )


def _dividend_revision_rank(row: Dict[str, Any]) -> tuple[Any, ...]:
    """Choose one equivalent revision without relying on provider row order."""
    completeness = sum(value not in (None, "") for value in row.values())
    stable_row = json.dumps(row, ensure_ascii=False, sort_keys=True, default=str)
    return (
        _canonical_date(row.get("imp_ann_date")),
        _canonical_date(row.get("base_date")),
        _canonical_date(row.get("record_date")),
        _canonical_date(row.get("pay_date")),
        _canonical_date(row.get("div_listdate")),
        completeness,
        stable_row,
    )


def _canonicalize_dividend_rows(
    rows: List[Dict[str, Any]],
) -> tuple[List[Dict[str, Any]], int]:
    """Collapse equivalent Tushare revisions and reject economic conflicts.

    Tushare can publish several revisions with the same database identity.  A
    single PostgreSQL ``INSERT .. ON CONFLICT`` statement cannot update the
    same target row twice, so equivalent revisions are reduced before the
    replace-date transaction.  A revision with a later implementation/base-date
    rank may supersede an older one; economics that still conflict at the same
    latest rank are never guessed.
    """
    by_identity: Dict[tuple[str, ...], List[Dict[str, Any]]] = {}
    for source_row in rows:
        row = dict(source_row)
        ts_code = row.get("ts_code")
        if isinstance(ts_code, str):
            row["ts_code"] = ts_code.strip().upper()
        div_proc = row.get("div_proc")
        if isinstance(div_proc, str):
            row["div_proc"] = div_proc.strip()
        identity = (
            str(row.get("ts_code") or ""),
            _canonical_date(row.get("end_date")),
            _canonical_date(row.get("ann_date")),
            str(row.get("div_proc") or ""),
        )
        by_identity.setdefault(identity, []).append(row)

    canonical: List[Dict[str, Any]] = []
    removed = 0
    for identity, versions in by_identity.items():
        economics = {_dividend_economic_key(row) for row in versions}
        candidates = versions
        if len(economics) != 1:
            latest_rank = max(_dividend_revision_time_rank(row) for row in versions)
            candidates = [
                row
                for row in versions
                if _dividend_revision_time_rank(row) == latest_rank
            ]
        candidate_economics = {_dividend_economic_key(row) for row in candidates}
        if len(candidate_economics) != 1:
            context = {
                "scope": "primary_key",
                "ts_code": identity[0],
                "end_date": identity[1] or None,
                "ann_date": identity[2] or None,
                "div_proc": identity[3],
                "version_count": len(versions),
                "economic_action_count": len(candidate_economics),
            }
            raise DividendSourceVersionConflict(
                "dividend source_version_conflict: one source identity has "
                f"{len(candidate_economics)} economic variants",
                context=context,
            )
        canonical.append(max(candidates, key=_dividend_revision_rank))
        removed += len(versions) - 1

    canonical.sort(
        key=lambda row: (
            str(row.get("ts_code") or ""),
            _canonical_date(row.get("end_date")),
            _canonical_date(row.get("ann_date")),
            str(row.get("div_proc") or ""),
        )
    )
    return canonical, removed


def _date_range(d0: dt.date, d1: dt.date) -> List[dt.date]:
    out: List[dt.date] = []
    cur = d0
    step = dt.timedelta(days=1)
    while cur <= d1:
        out.append(cur)
        cur += step
    return out


def _to_ymd(value: dt.date) -> str:
    return value.strftime("%Y%m%d")


def _json_dump(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, default=str)


def _is_missing_relation_error(exc: Exception) -> bool:
    pg_undefined_table = getattr(pgx, "UndefinedTable", None)
    if pg_undefined_table is not None and isinstance(exc, pg_undefined_table):
        return True
    message = str(exc).lower()
    return "does not exist" in message and ("relation" in message or "table" in message)


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

class TushareSyncEngine:

    def __init__(self, target_repository: DataSyncTargetRepository | None = None):
        self._pro = None  # lazy
        self._tushare_token_cache: Optional[str] = None
        self._refresh_audit = DataRefreshAuditRepository()
        self._target_repo = target_repository
        self._late_recheck_dates: Dict[str, List[dt.date]] = {}

    @property
    def pro(self):
        if self._pro is None:
            self._pro = _pro_api()
        return self._pro

    def _tushare_token(self) -> str:
        """Token for direct dataapi queries (BUG-947 unmasked transport)."""
        if self._tushare_token_cache is None:
            token = os.getenv("TUSHARE_TOKEN")
            if not token:
                raise RuntimeError("TUSHARE_TOKEN not set")
            self._tushare_token_cache = token
        return self._tushare_token_cache

    # -- job tracking helpers (mirror existing script pattern) ---------------

    def _create_job(self, conn, job_type: str, summary: Dict[str, Any]) -> uuid.UUID:
        job_id = uuid.uuid4()
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO market.ingestion_jobs
                   (job_id, job_type, status, created_at, started_at, summary)
                   VALUES (%s, %s, 'running', NOW(), NOW(), %s)""",
                (str(job_id), job_type, _json_dump(summary)),
            )
        return job_id

    def _start_existing_job(self, conn, job_id: uuid.UUID, summary: Dict[str, Any]) -> None:
        with conn.cursor() as cur:
            cur.execute("SELECT summary FROM market.ingestion_jobs WHERE job_id=%s", (str(job_id),))
            row = cur.fetchone()
            base: Dict[str, Any] = {}
            if row and row[0]:
                try:
                    base = json.loads(row[0]) if isinstance(row[0], str) else dict(row[0])
                except Exception:
                    import logging
                    logging.getLogger(__name__).warning(
                        "_start_existing_job: failed to parse existing summary for job %s",
                        job_id,
                    )
                    base = {}
            base.update(summary or {})
            cur.execute(
                """UPDATE market.ingestion_jobs
                      SET status='running', started_at=COALESCE(started_at, NOW()), summary=%s
                    WHERE job_id=%s""",
                (_json_dump(base), str(job_id)),
            )

    def _finish_job(self, conn, job_id: uuid.UUID, status: str, summary: Dict[str, Any]) -> None:
        with conn.cursor() as cur:
            cur.execute("SELECT summary FROM market.ingestion_jobs WHERE job_id=%s", (str(job_id),))
            row = cur.fetchone()
            base: Dict[str, Any] = {}
            if row and row[0]:
                try:
                    base = json.loads(row[0]) if isinstance(row[0], str) else dict(row[0])
                except Exception:
                    import logging
                    logging.getLogger(__name__).warning("_finish_job: failed to parse existing summary for job %s", job_id)
                    base = {}
            base.update(summary or {})
            cur.execute(
                """UPDATE market.ingestion_jobs
                      SET status=%s, finished_at=NOW(), summary=%s
                    WHERE job_id=%s""",
                (status, _json_dump(base), str(job_id)),
            )

    def _log(self, conn, job_id: uuid.UUID, level: str, message: str) -> None:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO market.ingestion_logs (job_id, ts, level, message) VALUES (%s, NOW(), %s, %s)",
                (str(job_id), level.upper(), message),
            )

    def _update_progress(self, conn, job_id: uuid.UUID, result: SyncResult) -> None:
        total = result.total_batches
        done = result.success_batches + result.failed_batches
        progress = 0.0 if total <= 0 else min(100.0, 100.0 * done / total)
        counters = {
            "total": total, "done": done, "running": 0,
            "pending": max(total - done, 0),
            "failed": result.failed_batches,
            "success": result.success_batches,
            "inserted_rows": result.inserted_rows,
        }
        payload = {"counters": counters, "progress": progress,
                   "total_days": total, "done_days": done}
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE market.ingestion_jobs
                      SET summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                    WHERE job_id = %s""",
                (_json_dump(payload), str(job_id)),
            )

    # -- data fetch / upsert ------------------------------------------------

    def _fetch_from_tushare(self, spec: DatasetSpec, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Call Tushare API with rate limiting, retry, and optional pagination."""
        provider_columns = [
            column
            for column in spec.columns
            if column != spec.snapshot_date_column
        ]
        col_names = provider_columns
        db_to_api = {c: spec.api_field_map.get(c, c) for c in col_names}
        api_fields = [db_to_api[c] for c in col_names]
        api_to_db = {v: k for k, v in db_to_api.items()}

        fields = ",".join(api_fields)
        merged_base = {**spec.api_params, **spec.fetch_params, **params, "fields": fields}
        page_limit = int(merged_base.get("limit") or 0)
        paginated = page_limit > 0 and "offset" not in params
        max_pages = int(merged_base.pop("max_pages", 500) or 500)

        def _fetch_once(merged: Dict[str, Any]) -> List[Dict[str, Any]]:
            limiter = get_limiter(spec.tushare_api, spec.rate_per_minute)
            last_exc: Optional[Exception] = None
            for attempt in range(3):
                limiter.acquire()
                try:
                    # BUG-947: query the dataapi endpoint directly instead of
                    # tushare's DataApi, which masks HTTP >= 400 as an empty
                    # DataFrame. TushareHttpError now surfaces real upstream
                    # failures to this retry loop; only a protocol-level
                    # success with zero items returns [] (legitimate empty).
                    api_params = {k: v for k, v in merged.items() if k != "fields"}
                    api_rows = _query_tushare_dataapi(
                        spec.tushare_api, api_params, fields, token=self._tushare_token()
                    )
                    if not api_rows:
                        return []
                    rows: List[Dict[str, Any]] = []
                    for api_row in api_rows:
                        rows.append({api_to_db.get(f, f): api_row.get(f) for f in api_fields})
                    return rows
                except Exception as exc:
                    last_exc = exc
                    if attempt < 2:
                        if isinstance(exc, TushareHttpError):
                            # HTTP errors (rate limit / gateway) need more
                            # backoff than a transport hiccup: 5s, 10s.
                            time.sleep(min(30, 5 * (2 ** attempt)))
                        else:
                            time.sleep(2 ** attempt)
            raise RuntimeError(f"Tushare {spec.tushare_api} failed after 3 retries: {last_exc}")

        from .data_integrity.stock_scope import filter_dataset_rows
        if not paginated:
            raw_rows = _fetch_once(merged_base)
            if spec.query_mode == QueryMode.BY_DATE and spec.row_limit > 0 and len(raw_rows) >= spec.row_limit:
                raise RuntimeError(f"{spec.name} returned {len(raw_rows)} rows; row_limit={spec.row_limit} may indicate truncated Tushare data")
            return filter_dataset_rows(spec, raw_rows)

        all_rows: List[Dict[str, Any]] = []
        offset = int(merged_base.get("offset") or 0)
        for page in range(max_pages):
            merged = dict(merged_base)
            merged["offset"] = offset
            rows = _fetch_once(merged)
            all_rows.extend(rows)
            if len(rows) < page_limit:
                return filter_dataset_rows(spec, all_rows)
            offset += page_limit
        raise RuntimeError(
            f"{spec.name} pagination reached max_pages={max_pages}; "
            "provider may ignore offset or return more data than expected"
        )

    def _complete_stk_limit_references(self, spec, rows, trade_date):
        if all(_is_finite_number(row.get("pre_close")) and not isinstance(row.get("pre_close"), bool)
               and float(row["pre_close"]) > 0 for row in rows):
            return rows, None
        reference = replace(spec, name="stk_limit_daily_reference", tushare_api="daily",
                            columns={"ts_code": "text", "trade_date": "date", "pre_close": "numeric"},
                            api_field_map={})
        daily_rows = self._fetch_from_tushare(reference, {"trade_date": trade_date.strftime("%Y%m%d")})
        return complete_stk_limit_daily_references(rows, daily_rows, trade_date)

    def _upsert_batch(self, conn, spec: DatasetSpec, rows: List[Dict[str, Any]], *, reference_fill_only_codes=()) -> int:
        from .data_integrity.stock_scope import filter_dataset_rows, filter_delisting_panel_rows
        rows = filter_dataset_rows(spec, rows)
        rows = filter_delisting_panel_rows(conn, spec, rows)
        if reference_fill_only_codes:
            if spec.name != "stk_limit":
                raise ValueError("reference-only supplement is restricted to stk_limit")
            codes = set(reference_fill_only_codes)
            original = [row for row in rows if row["ts_code"] not in codes]
            supplemented = [row for row in rows if row["ts_code"] in codes]
            return (self._upsert_plain_batch(conn, spec, original)
                    + self._upsert_plain_batch(conn, spec, supplemented, fill_only_reference=True))
        if spec.name == "sw_index_member":
            count, _ = self._upsert_sw_member_batch(conn, spec, rows)
            return count
        if spec.name == "stock_basic":
            from .data_integrity.listing_scope import store_listing_refresh
            return store_listing_refresh(conn, rows, lambda accepted: self._upsert_plain_batch(conn, spec, accepted))
        if spec.name in {"vix_index", "stock_daily_afterhours", "index_global", "us_tradecal"}:
            from .tushare_supplemental_inputs import store_observations
            return store_observations(conn, spec, rows,
                                      lambda accepted: self._upsert_plain_batch(conn, spec, accepted))
        if spec.name == "daily_basic":
            from .tushare_supplemental_inputs import normalize_rows
            rows = normalize_rows(spec, rows)
        inserted = self._upsert_plain_batch(conn, spec, rows)
        if spec.name == "stock_st_events":
            from .data_integrity.stock_scope import wake_delisting_panel_validations
            wake_delisting_panel_validations(conn, rows)
        return inserted

    def _upsert_sw_member_batch(self, conn, spec: DatasetSpec, rows: List[Dict[str, Any]]):
        from .sw_industry_history_store import store_member_refresh

        retained: List[Dict[str, Any]] = []
        count, accepted = store_member_refresh(
            conn,
            rows,
            lambda accepted_rows: self._upsert_plain_batch(conn, spec, accepted_rows),
            l2_code=_SW_REQUESTED_L2_CODE.get(),
            retained_omissions=retained,
        )
        collector = _SW_RETAINED_OMISSIONS_COLLECTOR.get()
        if collector is not None and retained:
            collector.extend(retained)
        return count, accepted

    def _upsert_plain_batch(self, conn, spec: DatasetSpec, rows: List[Dict[str, Any]], *, fill_only_reference=False) -> int:
        """Upsert rows into target table using execute_values + ON CONFLICT."""
        if not rows:
            return 0
        col_names = list(spec.columns.keys())
        col_types = spec.columns
        non_pk = [c for c in col_names if c not in spec.primary_keys]

        col_list = ", ".join(col_names)
        conflict_cols = ", ".join(spec.primary_keys)
        # Late publication retries must not erase finite facts with provider NULLs.
        # Non-null revisions remain supported; adj_factor and other datasets
        # retain their own restatement contracts.
        table = spec.target_table.rsplit(".", 1)[1]
        update_set = ", ".join(
            "pre_close=CASE WHEN stk_limit.pre_close IS NULL OR stk_limit.pre_close<=0 "
            "OR stk_limit.pre_close::text IN ('NaN','Infinity','-Infinity') "
            "THEN EXCLUDED.pre_close ELSE stk_limit.pre_close END"
            if fill_only_reference and c == "pre_close" else
            f"{c}=COALESCE(EXCLUDED.{c}, {table}.{c})"
            if spec.name in NULL_PRESERVING_DATASETS else f"{c}=EXCLUDED.{c}"
            for c in non_pk
        )

        sql = f"INSERT INTO {spec.target_table} ({col_list}) VALUES %s"
        if update_set:
            sql += f" ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_set}"
        else:
            sql += f" ON CONFLICT ({conflict_cols}) DO NOTHING"

        values = []
        for r in rows:
            if (spec.name == "stk_limit" and all(r.get(c) is not None for c in
                    ("pre_close", "up_limit", "down_limit"))
                    and not _stk_limit_source_prices_valid(r["pre_close"], r["up_limit"], r["down_limit"])):
                raise ValueError("stk_limit.pre_close/up_limit/down_limit: invalid provider price relation")
            vals = []
            for c in col_names:
                v = r.get(c)
                if (spec.name in NULL_PRESERVING_DATASETS and col_types[c] == "numeric"
                        and v is not None and (not _is_finite_number(v)
                            or (spec.name == "stk_limit" and
                                (float(v) < 0 or (c != "down_limit" and float(v) == 0))))):
                    raise ValueError(f"{spec.name}.{c}: non-finite provider fact")
                if v is not None and col_types[c] == "date":
                    v = _parse_ymd(v)
                vals.append(v)
            values.append(tuple(vals))

        if not values:
            return 0
        sector_dependency = spec.target_table in {"market.sw_daily", "market.moneyflow_ts"}
        owns_transaction = conn.autocommit
        # Compare the values actually assigned, not the unmerged provider row.
        # A NULL-only retry must not dirty unchanged finite local facts.
        if update_set:
            old_values = ", ".join(f"{table}.{c}" for c in non_pk)
            # CASE/COALESCE expressions contain commas: build each assignment
            # from the same per-column rule rather than parsing SQL text.
            assignments = []
            for c in non_pk:
                if fill_only_reference and c == "pre_close":
                    assignments.append("CASE WHEN stk_limit.pre_close IS NULL OR stk_limit.pre_close<=0 "
                        "OR stk_limit.pre_close::text IN ('NaN','Infinity','-Infinity') "
                        "THEN EXCLUDED.pre_close ELSE stk_limit.pre_close END")
                elif spec.name in NULL_PRESERVING_DATASETS:
                    assignments.append(f"COALESCE(EXCLUDED.{c}, {table}.{c})")
                else:
                    assignments.append(f"EXCLUDED.{c}")
            assigned = ", ".join(assignments)
            sql += f" WHERE ROW({old_values}) IS DISTINCT FROM ROW({assigned})"
        from .data_integrity.catalog import REFERENCE
        date_key = spec.date_column if spec.date_column in col_names and spec.name not in REFERENCE else None
        sql += f" RETURNING {date_key or '1'}"
        if owns_transaction:
            conn.autocommit = False
        try:
            with conn.cursor() as cur:
                changed = pgx.execute_values(cur, sql, values, fetch=True)
            from .data_integrity.catalog import canonical_dataset
            from .data_integrity.repository import mark_changed
            changed_dates = [row[0] for row in changed or [] if row[0] is not None] if date_key else [dt.datetime.now(ZoneInfo("Asia/Shanghai")).date()] if changed else []
            if spec.name not in US_DATASETS:
                mark_changed(conn, canonical_dataset(spec.name), changed_dates,
                             reason="provider_upsert", source=spec.tushare_api)
            if sector_dependency:
                from .sector_data_repair import mark_revision_dates

                mark_revision_dates(conn, [row[0] for row in changed or []], spec.name)
            if owns_transaction:
                conn.commit()
        except Exception:
            if owns_transaction:
                conn.rollback()
            raise
        finally:
            if owns_transaction:
                conn.autocommit = True
        return len(changed or []) if spec.name in US_DATASETS else len(values)

    def _replace_code_batch(
        self,
        conn,
        spec: DatasetSpec,
        code_val: str,
        rows: List[Dict[str, Any]],
    ) -> int:
        """Mirror one BY_CODE payload: delete the code's local rows, then insert.

        BUG-930: full-refresh BY_CODE datasets (``spec.replace_by_code``) must
        take down local rows the upstream no longer returns; append-only
        upsert leaves ended mappings active forever (e.g. sw_index_member
        dual-active PIT pollution). The delete and insert run in a single
        transaction so a failure can never leave the code without rows.
        """
        if spec.target_table in {"market.sw_index_member", "market.sw_index_classify"}:
            raise RuntimeError("SW history cannot be refreshed through destructive replacement")
        previous_autocommit = conn.autocommit
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"DELETE FROM {spec.target_table} WHERE {spec.code_param_name} = %s",
                    (code_val,),
                )
            inserted = self._upsert_batch(conn, spec, rows)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.autocommit = previous_autocommit
        return inserted

    def _has_code_rows(self, conn, spec: DatasetSpec, code_val: str) -> bool:
        """Probe one BY_CODE key; empty-mirror guards do not need a full count."""
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT EXISTS(SELECT 1 FROM {spec.target_table} WHERE {spec.code_param_name} = %s)",
                (code_val,),
            )
            row = cur.fetchone()
        return bool(row[0]) if row else False

    def _validate_rows_for_date(
        self,
        spec: DatasetSpec,
        rows: List[Dict[str, Any]],
        trade_date: dt.date,
    ) -> None:
        """Fail fast on provider contract drift before writing audit success."""
        if not rows:
            return
        nullable_identity_columns = set(spec.nullable_identity_columns)
        invalid_nullable_identity_columns = nullable_identity_columns.difference(spec.primary_keys)
        if invalid_nullable_identity_columns:
            raise RuntimeError(
                f"{spec.name} contract_error nullable identity columns are not primary keys: "
                f"{sorted(invalid_nullable_identity_columns)}"
            )
        required = set(spec.primary_keys).difference(nullable_identity_columns)
        required.add(spec.date_column)
        missing = sorted(
            column
            for column in required
            if any(row.get(column) in (None, "") for row in rows)
        )
        if missing:
            raise RuntimeError(
                f"{spec.name} provider_contract_error missing required fields {missing} "
                f"for {trade_date.isoformat()}"
            )
        if spec.query_mode == QueryMode.BY_DATE:
            requested = _to_ymd(trade_date)
            mismatched = []
            for row in rows:
                if _to_ymd(_parse_ymd(row.get(spec.date_column)) or dt.date.min) != requested:
                    mismatched.append(row.get(spec.date_column))
                    if len(mismatched) == 10:
                        break
            if mismatched:
                raise RuntimeError(
                    f"{spec.name} provider_contract_error returned date outside request "
                    f"{requested}: {mismatched[:3]}"
                )

    def _replace_date_batch(
        self,
        conn,
        spec: DatasetSpec,
        trade_date: dt.date,
        rows: List[Dict[str, Any]],
    ) -> int:
        """Replace one fetched date window so upstream deletions do not leave stale rows."""
        if spec.query_mode != QueryMode.BY_DATE:
            raise RuntimeError(f"{spec.name}: replace_existing_dates only supports BY_DATE specs")
        if not spec.date_column:
            raise RuntimeError(f"{spec.name}: replace_existing_dates requires date_column")

        previous_autocommit = getattr(conn, "autocommit", None)
        try:
            if previous_autocommit is not None:
                conn.autocommit = False
            with conn.cursor() as cur:
                if rows:
                    from .data_integrity.provider import row_identity
                    columns = list(spec.columns)
                    cur.execute(f"SELECT {','.join(columns)} FROM {spec.target_table} WHERE {spec.date_column}=%s", (trade_date,))
                    existing = [dict(zip(columns, values)) for values in cur.fetchall()]
                    if sorted(row_identity(spec, row, columns) for row in existing) == sorted(
                            row_identity(spec, row, columns) for row in rows):
                        conn.commit()
                        return len(rows)
                cur.execute(
                    f"DELETE FROM {spec.target_table} WHERE {spec.date_column} = %s RETURNING {spec.date_column}",
                    (trade_date,),
                )
                deleted_dates = [row[0] for row in cur.fetchall()]
            inserted = self._upsert_batch(conn, spec, rows)
            if deleted_dates:
                from .data_integrity.repository import mark_changed
                mark_changed(conn, spec.name, deleted_dates, reason="provider_date_replacement", source=spec.tushare_api)
            conn.commit()
            return inserted
        except Exception:
            try:
                conn.rollback()
            except Exception as rollback_exc:
                import logging
                logging.getLogger(__name__).warning(
                    "%s rollback failed after replace-date error: %s",
                    spec.name,
                    rollback_exc,
                )
            raise
        finally:
            if previous_autocommit is not None:
                conn.autocommit = previous_autocommit

    def _get_incremental_cursor(self, conn, spec: DatasetSpec) -> Optional[dt.date]:
        """Return the safe incremental cursor without treating missing audit as cold start."""
        if spec.name in EVENT_DATASETS:
            # Raw risk events share a table. Never seed API A from API B.
            with conn.cursor() as cur:
                cur.execute("SELECT max(trade_date) FROM market.dataset_date_refresh_audit "
                            "WHERE dataset=%s AND data_source='tushare' AND status='success' "
                            "AND metadata#>>'{event_scan,complete}'='true'", (spec.name,))
                return cur.fetchone()[0]
        if spec.incremental_cursor_from_audit:
            cursor = self._get_safe_audit_cursor(conn, spec)
            if cursor is not None:
                return cursor
            seed = self._seed_refresh_audit_from_physical_table(conn, spec)
            return seed.safe_cursor if seed is not None else None
        return self._get_physical_cursor(conn, spec)

    def _physical_table_exists(self, conn, spec: DatasetSpec) -> bool:
        schema, _, table = spec.target_table.partition(".")
        if not table:
            schema, table = "public", schema
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s)", (f"{schema}.{table}",))
            row = cur.fetchone()
            return bool(row and row[0])

    def _ensure_target_table_exists(self, conn, spec: DatasetSpec) -> None:
        if self._physical_table_exists(conn, spec):
            return
        hint = (
            f"; run {spec.create_table_script} before syncing {spec.name}"
            if spec.create_table_script
            else ""
        )
        raise RuntimeError(f"{spec.name} target table {spec.target_table} is missing{hint}")

    def _get_safe_audit_cursor(self, conn, spec: DatasetSpec) -> Optional[dt.date]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date::date AS trade_date,
                       BOOL_OR(status = 'success') AS has_success
                  FROM market.dataset_date_refresh_audit
                 WHERE dataset = %s
                 GROUP BY trade_date::date
                 ORDER BY trade_date::date
                """,
                (spec.name,),
            )
            rows = cur.fetchall()
        success_dates = {row[0] for row in rows if row and row[0] is not None and bool(row[1])}
        if not success_dates:
            return None

        max_success = max(success_dates)
        can_infer_gaps = (spec.query_mode == QueryMode.BY_DATE and spec.name not in ZERO_ROW_VALID_DATASETS
                          and spec.name != "vix_index")
        if not can_infer_gaps:
            return max_success

        min_success = min(success_dates)
        target_dates = self._date_sequence_for_by_date(conn, spec, min_success, max_success)
        if not target_dates:
            return max_success
        previous_date: Optional[dt.date] = None
        for trade_date in target_dates:
            if trade_date in success_dates:
                previous_date = trade_date
                continue
            return previous_date
        return max_success

    def _get_physical_cursor(self, conn, spec: DatasetSpec) -> Optional[dt.date]:
        from .data_integrity.stock_scope import dataset_scope_sql
        sql = f"SELECT max({spec.date_column}) FROM {spec.target_table} WHERE TRUE {dataset_scope_sql(spec)}"
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
            if not row or row[0] is None:
                return None
            return row[0]

    def _get_physical_date_bounds(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
    ) -> tuple[Optional[dt.date], Optional[dt.date]]:
        from .data_integrity.stock_scope import dataset_scope_sql
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT MIN({spec.date_column})::date, MAX({spec.date_column})::date
                FROM {spec.target_table}
                WHERE {spec.date_column} >= %s
                  AND {spec.date_column} < %s
                  {dataset_scope_sql(spec)}
                """,
                (start_date, end_date + dt.timedelta(days=1)),
            )
            row = cur.fetchone()
        if not row or row[0] is None or row[1] is None:
            return None, None
        return row[0], row[1]

    def _get_initial_start_date(self, spec: DatasetSpec) -> Optional[dt.date]:
        return _parse_ymd(spec.initial_start_date) if spec.initial_start_date else None

    def _date_sequence_for_by_date(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
    ) -> List[dt.date]:
        if spec.trading_day_only:
            return self._trading_dates_between(conn, start_date, end_date)
        return _date_range(start_date, end_date)

    def _iter_sync_dates(self, conn, spec: DatasetSpec, start_date: dt.date, end_date: dt.date) -> List[dt.date]:
        return self._date_sequence_for_by_date(conn, spec, start_date, end_date)

    def _next_sync_date_after(
        self,
        conn,
        spec: DatasetSpec,
        cursor: dt.date,
        end_date: dt.date,
    ) -> dt.date:
        if cursor >= end_date:
            return end_date + dt.timedelta(days=1)
        candidates = self._date_sequence_for_by_date(conn, spec, cursor + dt.timedelta(days=1), end_date)
        if not candidates:
            return end_date + dt.timedelta(days=1)
        return candidates[0]

    def _first_missing_success_audit_date(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
    ) -> Optional[dt.date]:
        target_dates = self._iter_sync_dates(conn, spec, start_date, end_date)
        if not target_dates:
            return None
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date
                  FROM market.dataset_date_refresh_audit
                 WHERE dataset = %s
                   AND data_source = 'tushare'
                   AND status = 'success'
                   AND trade_date >= %s
                   AND trade_date <= %s
                """,
                (spec.name, start_date, end_date),
            )
            ready_dates = {row[0] for row in cur.fetchall()}
        for trade_date in target_dates:
            if trade_date not in ready_dates:
                return trade_date
        return None

    def _seed_refresh_audit_from_physical_table(
        self,
        conn,
        spec: DatasetSpec,
    ) -> Optional[AuditSeedResult]:
        """Seed missing audit rows from physical rows before any cold start.

        This records only dates with rows as success. For dense BY_DATE datasets
        it records inferred physical gaps as failures and returns the safe cursor
        before the first gap, so max-success cannot jump across unresolved gaps.
        """
        from .data_integrity.stock_scope import dataset_scope_sql
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {spec.date_column}::date AS trade_date,
                       COUNT(*)::bigint AS row_count
                  FROM {spec.target_table}
                 WHERE {spec.date_column} IS NOT NULL
                 {dataset_scope_sql(spec)}
                 GROUP BY {spec.date_column}::date
                 ORDER BY {spec.date_column}::date
                """
            )
            rows = cur.fetchall()
        if not rows:
            return None

        row_counts = {row[0]: int(row[1] or 0) for row in rows if row and row[0] is not None}
        if not row_counts:
            return None

        present_dates = sorted(row_counts)
        min_date = present_dates[0]
        max_date = present_dates[-1]
        can_infer_gaps = (spec.query_mode == QueryMode.BY_DATE and spec.name not in ZERO_ROW_VALID_DATASETS
                          and spec.name != "vix_index")
        target_dates = self._date_sequence_for_by_date(conn, spec, min_date, max_date) if can_infer_gaps else present_dates
        if not target_dates:
            target_dates = present_dates

        metadata = {
            "tushare_api": spec.tushare_api,
            "mode": spec.query_mode.value,
            "audit_seed_from_target_table": True,
            "seed_reason": "audit_cursor_missing",
            "table": spec.target_table,
            "date_column": spec.date_column,
        }
        success_dates = 0
        failed_gap_dates = 0
        first_missing: Optional[dt.date] = None
        previous_date: Optional[dt.date] = None
        cursor_before_first_missing: Optional[dt.date] = None

        for trade_date in target_dates:
            row_count = int(row_counts.get(trade_date, 0))
            if row_count > 0:
                if first_missing is not None and can_infer_gaps:
                    continue
                self._refresh_audit.record_success(
                    dataset=spec.name,
                    trade_date=trade_date,
                    row_count=row_count,
                    job_id=None,
                    data_source="physical_audit_seed",
                    metadata=metadata,
                    written_rows=row_count,
                    quality_status="ok",
                    conn=conn,
                )
                success_dates += 1
                previous_date = trade_date
                continue

            if first_missing is None:
                first_missing = trade_date
                cursor_before_first_missing = previous_date
            failed_gap_dates += 1
            self._refresh_audit.record_failure(
                dataset=spec.name,
                trade_date=trade_date,
                error_message=(
                    f"{spec.name} audit seed found no rows in {spec.target_table} "
                    f"for expected date {trade_date}"
                ),
                job_id=None,
                data_source="physical_audit_seed",
                metadata=metadata,
                written_rows=0,
                quality_status="empty_invalid",
                failure_category="physical_gap",
                conn=conn,
            )

        safe_cursor = cursor_before_first_missing if cursor_before_first_missing is not None else max_date
        return AuditSeedResult(
            max_table_date=max_date,
            safe_cursor=safe_cursor,
            success_dates=success_dates,
            failed_gap_dates=failed_gap_dates,
        )

    def _resolve_incremental_start_date(
        self,
        conn,
        spec: DatasetSpec,
        end_date: dt.date,
    ) -> tuple[dt.date, Dict[str, Any]]:
        """Resolve incremental start from safe audit cursor plus physical seeding."""
        if spec.name in US_DATASETS:
            from .tushare_us_market_inputs import incremental_start
            start, metadata = incremental_start(conn, spec, end_date)
            with conn.cursor() as cur:
                cur.execute("SELECT a.trade_date FROM market.dataset_date_refresh_audit a "
                            "LEFT JOIN market.us_tradecal c ON c.cal_date=a.trade_date "
                            "WHERE a.dataset=%s AND a.data_source='tushare' AND a.trade_date<%s "
                            "AND a.quality_status NOT IN ('ok','empty_valid') "
                            "AND (%s='us_tradecal' OR c.is_open IS DISTINCT FROM 0) "
                            "ORDER BY a.trade_date LIMIT 7", (spec.name, start, spec.name))
                self._late_recheck_dates[spec.name] = [row[0] for row in cur.fetchall()]
            return start, metadata
        if spec.name in EVENT_DATASETS:
            from .tushare_event_inputs import incremental_start
            return incremental_start(self, conn, spec, end_date)
        metadata: Dict[str, Any] = {}
        cursor = self._get_incremental_cursor(conn, spec)
        if cursor is not None:
            metadata["safe_audit_cursor_date"] = cursor.isoformat()
            next_start = self._next_sync_date_after(conn, spec, cursor, end_date)
            tail = LATE_PUBLICATION_TAIL_DAYS.get(spec.name, 0)
            if tail:
                # Bound the automatic recheck to recent published trading dates;
                # no full-history scan on the daily path.
                dates = self._iter_sync_dates(conn, spec, end_date - dt.timedelta(days=30), end_date)
                if dates:
                    next_start = min(next_start, dates[-tail:][0])
                    metadata["late_publication_recheck"] = True
                    metadata["late_publication_tail_days"] = tail
                pending = self._unclosed_publication_dates(conn, spec, end_date)
                self._late_recheck_dates[spec.name] = pending
                metadata["unclosed_publication_dates"] = [day.isoformat() for day in pending]
            if next_start > end_date:
                metadata["audit_reconciled_to_end_date"] = True
            return next_start, metadata

        initial_start = self._get_initial_start_date(spec)
        if initial_start is not None:
            metadata["initial_fill_from_floor"] = initial_start.isoformat()
        return initial_start or end_date, metadata

    @staticmethod
    def _unclosed_publication_dates(conn, spec, end_date):
        # A bounded exact-date queue also repairs facts published after the tail.
        # Do not widen an old target into a contiguous full-history fetch.
        with conn.cursor() as cur:
            if spec.name in EVENT_DATASETS:
                # A validator waiting on an already completed source query is
                # not another fetch obligation. Keep actual physical failures
                # eligible, even if a provider query previously succeeded.
                cur.execute("""SELECT DISTINCT t.target_date FROM market.data_sync_targets t
                    LEFT JOIN market.dataset_date_refresh_audit p ON p.dataset=t.dataset
                      AND p.trade_date=t.target_date AND p.data_source='canonical_db'
                    LEFT JOIN market.dataset_date_refresh_audit s ON s.dataset=t.dataset
                      AND s.trade_date=t.target_date AND s.data_source='tushare'
                    WHERE t.dataset=%s AND t.target_date<=%s AND t.target_date IS NOT NULL
                      AND t.data_source<>'canonical_db'
                      AND COALESCE(t.target_scope->>'operation','')<>'VALIDATE_ONLY'
                      AND t.target_status IN ('pending','retry','final_blocked')
                      AND NOT COALESCE(s.status='success'
                        AND s.metadata#>>'{event_scan,complete}'='true'
                        AND s.metadata#>>'{event_scan,schema_version}'='tushare_event_scan_v1'
                        AND s.metadata->'integrity_observed_revision'=to_jsonb(p.data_revision)
                        AND p.validation_status IN ('UNVERIFIED','VALID'),false)
                    ORDER BY t.target_date LIMIT 5""", (spec.name, end_date))
                return [row[0] for row in cur.fetchall()]
            cur.execute(
                "SELECT DISTINCT target_date FROM market.data_sync_targets "
                "WHERE dataset=%s AND target_date<=%s AND target_date IS NOT NULL "
                "AND target_status IN ('pending','retry','final_blocked') "
                "ORDER BY target_date LIMIT 5", (spec.name, end_date),
            )
            return [row[0] for row in cur.fetchall()]

    def _target_repo_or_none(self) -> DataSyncTargetRepository | None:
        if self._target_repo is not None:
            return self._target_repo
        self._target_repo = DataSyncTargetRepository()
        return self._target_repo

    def _upsert_sync_target(
        self,
        spec: DatasetSpec,
        target_date: dt.date,
        *,
        required_before: Optional[dt.datetime] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> str | None:
        repo = self._target_repo_or_none()
        if repo is None:
            return None
        try:
            row = repo.upsert_target(
                DataSyncTargetRecord(
                    dataset=spec.name,
                    data_source="tushare",
                    target_date=target_date,
                    target_scope={"query_mode": spec.query_mode.value},
                    required_before=required_before,
                    metadata={"tushare_api": spec.tushare_api, **(metadata or {})},
                )
            )
            return str(row.get("target_id") or "") or None
        except (psycopg2.Error, RuntimeError, ValueError) as exc:
            _logger.warning("data sync target: failed to persist target for %s/%s: %s", spec.name, target_date, exc)
            return None

    def _record_sync_attempt(
        self,
        target_id: str | None,
        status: str,
        *,
        job_id: Optional[uuid.UUID],
        rows_written: Optional[int] = None,
        rows_observed: Optional[int] = None,
        error_message: Optional[str] = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not target_id:
            return
        repo = self._target_repo_or_none()
        if repo is None:
            return
        try:
            repo.record_attempt(
                DataSyncAttemptRecord(
                    target_id=target_id,
                    status=status,
                    trigger_source="tushare_sync_engine",
                    job_id=str(job_id) if job_id else None,
                    finished_at=dt.datetime.now(dt.timezone.utc),
                    rows_written=rows_written,
                    rows_observed=rows_observed,
                    error_message=error_message,
                    context_json=context or {},
                )
            )
        except (psycopg2.Error, RuntimeError, ValueError) as exc:
            _logger.warning("data sync target: failed to record attempt for %s: %s", target_id, exc)
            return

    def _seed_missing_audit_from_physical(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
        *,
        job_id: Optional[uuid.UUID] = None,
        data_source: str = "tushare",
        only_missing: bool = True,
    ) -> int:
        """Seed readiness audit rows from existing physical rows for recovery.

        This never fabricates success for empty dates; it only records dates that
        already have usable rows in the target table.
        """
        if start_date > end_date:
            return 0
        rows = self._table_row_counts_by_date(conn, spec, start_date, end_date)
        if not rows:
            return 0
        existing: set[dt.date] = set()
        if only_missing:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT trade_date
                      FROM market.dataset_date_refresh_audit
                     WHERE dataset = %s
                       AND data_source = %s
                       AND trade_date >= %s
                       AND trade_date <= %s
                    """,
                    (spec.name, data_source, start_date, end_date),
                )
                existing = {row[0] for row in cur.fetchall()}
        count = 0
        metadata = {
            "tushare_api": spec.tushare_api,
            "mode": "physical_audit_seed",
            "audit_from_target_table": True,
            "table": spec.target_table,
        }
        for trade_date, row_count in sorted(rows.items()):
            if row_count <= 0 or trade_date in existing:
                continue
            self._refresh_audit.record_success(
                dataset=spec.name,
                trade_date=trade_date,
                row_count=row_count,
                job_id=str(job_id) if job_id else None,
                data_source=data_source,
                metadata=metadata,
                written_rows=row_count,
                quality_status="ok",
                conn=conn,
            )
            count += 1
        return count

    def _stk_limit_readback_quality(self, conn, trade_date):
        """Verify only real, traded A-share keys for this requested day.

        Suspended securities without trades, funds and indices do not become
        required keys just because stk_limit happens to contain them. The LEFT
        JOIN also catches absent rows, not only NULLs in returned provider rows.
        """
        with conn.cursor() as cur:
            cur.execute(r"""SELECT DISTINCT k.ts_code,s.pre_close,s.up_limit,s.down_limit
                FROM market.kline_daily_raw k
                LEFT JOIN market.stk_limit s ON s.ts_code=k.ts_code AND s.trade_date=k.trade_date
                WHERE k.trade_date=%s AND k.adjust_type='none' AND k.close_li>0
                  AND (k.volume_hand>0 OR k.volume_shares>0)
                  AND (k.ts_code ~ '^(00|30)[0-9]{4}\.SZ$'
                    OR k.ts_code ~ '^6[0-9]{5}\.SH$')
                ORDER BY k.ts_code""", (trade_date,))
            rows = cur.fetchall()
        invalid = [code for code, reference, upper, lower in rows
                   if not _stk_limit_source_prices_valid(reference, upper, lower)]
        receipt = {"schema_version": "stk_limit_traded_readback_v1", "scope": "requested_date_only",
                   "trade_date": trade_date.isoformat(), "required_traded_equity_count": len(rows),
                   "invalid_count": len(invalid), "invalid_sample": invalid[:10],
                   "source_zero_lower_bound_count": sum(
                       _is_finite_number(lower) and float(lower) == 0
                       and _stk_limit_source_prices_valid(reference, upper, lower)
                       for _, reference, upper, lower in rows)}
        quality = {"quality_status": "ok"} if not invalid else {
            "quality_status": "low_coverage", "failure_category": "traded_equity_limit_fact_incomplete"}
        return receipt, quality

    # -- sync strategies ----------------------------------------------------

    def _dense_panel_observation(self, conn, spec, day):
        """One dated SH/SZ traded scope; never PIT buy eligibility or row-count guesses."""
        from .data_integrity.validation import PhysicalValidator, rows
        expected = PhysicalValidator()._traded(conn, day, spec.target_table)
        from .data_integrity.stock_scope import DELISTING_PANEL_POLICY, delisting_panel_exclusions
        excluded = delisting_panel_exclusions(conn, spec.name, day, expected)
        expected = set(expected) - excluded.keys()
        fields = DENSE_CYQ_FIELDS if spec.name == "cyq_perf" else ()
        observed = rows(conn, f"SELECT ts_code{',' if fields else ''}{','.join(fields)} "
                        f"FROM {spec.target_table} WHERE trade_date=%s", (day,))
        facts = {str(row["ts_code"]).strip(): row for row in observed}
        if len(facts) != len(observed):
            raise RuntimeError("dense stock panel duplicate physical identity")
        missing = expected-facts.keys()
        invalid = {code for code in expected & facts.keys()
                   if any(not _is_finite_number(facts[code].get(field)) for field in fields)}
        return {"expected_rows": len(expected), "valid_rows": len(expected)-len(missing)-len(invalid),
                "missing_symbols": sorted(missing), "invalid_symbols": sorted(invalid),
                "applicability_policy": DELISTING_PANEL_POLICY,
                "excluded_delisting_symbols": sorted(excluded)}

    def _complete_dense_panel(self, conn, spec, day):
        """Only missing keys use exact provider calls; empty and HTTP failure stay distinct."""
        observation = self._dense_panel_observation(conn, spec, day)
        pending = sorted(set(observation["missing_symbols"]) | set(observation["invalid_symbols"]))
        written, empty = 0, []
        for code in pending[:DENSE_PANEL_REPAIR_BATCH]:
            supplement = self._fetch_from_tushare(spec, {spec.date_param_name: _to_ymd(day), "ts_code": code})
            self._validate_rows_for_date(spec, supplement, day)
            if len(supplement) > 1 or any(str(row.get("ts_code", "")).strip() != code for row in supplement):
                raise RuntimeError("dense stock panel exact provider identity differs")
            if supplement:
                written += self._upsert_batch(conn, spec, supplement)
            else:
                empty.append(code)
        if written:
            observation = self._dense_panel_observation(conn, spec, day)
        return {**observation, "attempted_keys": min(len(pending), DENSE_PANEL_REPAIR_BATCH),
                "source_empty_symbols": empty, "provider_absence_established": False}, written

    def _sync_by_date(
        self, conn, spec: DatasetSpec,
        start_date: dt.date, end_date: dt.date,
        job_id: uuid.UUID,
    ) -> SyncResult:
        if spec.name in US_DATASETS:
            from .tushare_us_market_inputs import sync_ranges
            return sync_ranges(self, conn, spec, start_date, end_date, job_id)
        if spec.name in EVENT_DATASETS:
            from .tushare_event_inputs import sync_events
            return sync_events(self, conn, spec, start_date, end_date, job_id)
        if spec.name == "vix_index":
            return self._sync_vix_range(conn, spec, start_date, end_date, job_id)
        if spec.name == "stock_daily_afterhours":
            start_date = max(start_date, _parse_ymd(spec.initial_start_date))
        days = self._iter_sync_dates(conn, spec, start_date, end_date)
        days = sorted(set(days).union(self._late_recheck_dates.get(spec.name, [])))
        result = SyncResult(dataset=spec.name, mode="sync", job_id=job_id,
                            total_batches=len(days))

        for d in days:
            ymd = d.strftime("%Y%m%d")
            target_id = self._upsert_sync_target(spec, d, metadata={"job_id": str(job_id)})
            try:
                rows = self._fetch_from_tushare(spec, {spec.date_param_name: ymd})
                self._validate_rows_for_date(spec, rows, d)
                reference_enrichment = None
                if spec.name == "stk_limit" and rows:
                    rows, reference_enrichment = self._complete_stk_limit_references(spec, rows, d)
                if spec.row_limit > 0 and len(rows) >= spec.row_limit and not spec.fetch_params.get("limit"):
                    raise RuntimeError(
                        f"{spec.name} {spec.date_param_name}={ymd} returned {len(rows)} rows; "
                        f"row_limit={spec.row_limit} may indicate truncated Tushare data"
                    )
                canonicalized_source_revisions = 0
                from .data_integrity.stock_scope import filter_dataset_rows
                rows = filter_dataset_rows(spec, rows)
                if spec.name == "dividend":
                    rows, canonicalized_source_revisions = _canonicalize_dividend_rows(rows)
                    self._validate_rows_for_date(spec, rows, d)
                if spec.replace_existing_dates:
                    inserted = self._replace_date_batch(conn, spec, d, rows)
                elif reference_enrichment is not None and reference_enrichment["filled_reference_count"]:
                    inserted = self._upsert_batch(conn, spec, rows,
                        reference_fill_only_codes=[row["ts_code"] for row in reference_enrichment["facts"]])
                else:
                    inserted = self._upsert_batch(conn, spec, rows)
                dense_panel = None
                if spec.name in DENSE_STOCK_PANELS:
                    dense_panel, supplemented = self._complete_dense_panel(conn, spec, d)
                    inserted += supplemented
                if inserted == 0 and spec.name not in ZERO_ROW_VALID_DATASETS and dense_panel is None:
                    raise RuntimeError(
                        f"{spec.name} {spec.date_param_name}={ymd} returned/wrote 0 rows; "
                        "treating as not ready for audit/self-healing"
                    )
                quality_status = "empty_valid" if inserted == 0 else "ok"
                audit_quality: Dict[str, Any] = {"quality_status": quality_status}
                if inserted > 0:
                    audit_quality = self._audit_quality_for_rows(spec, inserted)
                if dense_panel is not None:
                    complete = ((dense_panel["expected_rows"] > 0 or dense_panel.get("excluded_delisting_symbols"))
                                and not dense_panel["missing_symbols"]
                                and not dense_panel["invalid_symbols"])
                    audit_quality = {"quality_status": "ok" if complete else "low_coverage",
                        "expected_rows": dense_panel["expected_rows"],
                        "coverage_ratio": dense_panel["valid_rows"]/dense_panel["expected_rows"]
                            if dense_panel["expected_rows"] else 1.0 if complete else 0.0}
                    if not complete:
                        audit_quality["failure_category"] = "independent_dated_stock_panel_incomplete"
                audit_metadata = {
                    "tushare_api": spec.tushare_api,
                    "mode": spec.query_mode.value,
                }
                if spec.name == "stock_daily_afterhours":
                    audit_metadata["source_contract"] = {
                        "volume_unit": "hand_100_shares", "amount_unit": "thousand_CNY",
                        "source_floor": "2026-07-06", "publication_time_quality": "UNKNOWN",
                        "vintage_quality": "NON_VINTAGE", "optional_for_daily_complete": True,
                        "null_field_count": sum(row.get(field) is None for row in rows
                                                for field in ("ah_vol", "ah_amount")),
                    }
                from .data_integrity.provider import provider_scan
                audit_metadata["provider_scan"] = provider_scan(spec, rows, parameters={spec.date_param_name: ymd})
                if dense_panel is not None:
                    audit_metadata["dense_panel_readback"] = dense_panel
                if spec.name == "suspend_d":
                    from backend.data_service.suspension_day_authority import publication_quality as suspension_publication_quality
                    suspension, suspension_quality = suspension_publication_quality(rows, d)
                    if suspension_quality["quality_status"] == "low_coverage" or audit_quality["quality_status"] in {"ok", "empty_valid"}:
                        audit_quality.update(suspension_quality)
                    audit_metadata["suspension_day_authority"] = suspension
                if spec.name == "etf_share_size":
                    publication_quality, audit_quality = _etf_share_size_publication_quality(rows)
                    audit_metadata["publication_quality"] = publication_quality
                if spec.name == "stk_limit":
                    if reference_enrichment is not None:
                        from .dataset_release.canonical import canonical_json_bytes
                        import hashlib
                        audit_metadata["reference_enrichment"] = {
                            key: value for key, value in reference_enrichment.items() if key != "facts"}
                        audit_metadata["reference_enrichment"]["facts_sha256"] = hashlib.sha256(
                            canonical_json_bytes(reference_enrichment["facts"])).hexdigest()
                    publication_quality, field_quality = _stk_limit_publication_quality(rows)
                    audit_metadata["publication_quality"] = publication_quality
                    # Do not downgrade an existing partial-row coverage failure
                    # to ok merely because one pre_close is published.
                    if field_quality["quality_status"] != "ok":
                        audit_quality.update(field_quality)
                    readback, readback_quality = self._stk_limit_readback_quality(conn, d)
                    audit_metadata["traded_equity_readback"] = readback
                    if readback_quality["quality_status"] != "ok":
                        audit_quality.update(readback_quality)
                if spec.name == "daily_basic":
                    # BUG-1425: persist the required-field coverage receipt so
                    # the freshness gate can prove turnover_rate_f coverage
                    # instead of failing closed with
                    # required_field_coverage_unproven.
                    coverage = _daily_basic_required_field_coverage_receipt(rows)
                    audit_metadata["required_field_coverage"] = coverage
                    # The existing mandatory-field contract must also drive
                    # the durable retry queue. A receipt alone leaves a late
                    # field falsely reconciled after the rolling tail expires.
                    # Nullable valuation fields have no new threshold here.
                    if (coverage["required_fields_ratio"] < coverage["required_ratio"]
                            and audit_quality["quality_status"] in {"ok", "empty_valid"}):
                        audit_quality.update(
                            quality_status="low_coverage",
                            failure_category="required_field_coverage_below_threshold",
                        )
                if spec.name == "margin_detail" and rows:
                    # Independently bind the validated provider response, not a
                    # subsequent database COUNT or the number written by upsert.
                    from .dataset_release.canonical import canonical_json_bytes
                    import hashlib
                    audit_quality["expected_rows"] = len(rows)
                    audit_quality["coverage_ratio"] = inserted / len(rows)
                    audit_metadata["provider_publication"] = {
                        "source": "tushare_response",
                        "row_count": len(rows),
                        "source_rows_sha256": hashlib.sha256(canonical_json_bytes(rows)).hexdigest(),
                    }
                    if inserted != len(rows):
                        audit_quality.update(quality_status="low_coverage", failure_category="provider_persistence_count_differs")
                if canonicalized_source_revisions:
                    audit_metadata["canonicalized_source_revisions"] = (
                        canonicalized_source_revisions
                    )
                self._refresh_audit.record_success(
                    dataset=spec.name,
                    trade_date=d,
                    row_count=dense_panel["valid_rows"] if dense_panel is not None else inserted,
                    job_id=str(job_id),
                    data_source="tushare",
                    metadata=audit_metadata,
                    written_rows=inserted,
                    conn=conn,
                    **audit_quality,
                )
                quality_ok = audit_quality["quality_status"] in {"ok", "empty_valid"}
                self._record_sync_attempt(
                    target_id,
                    "reconciled" if quality_ok else "retry",
                    job_id=job_id,
                    rows_written=inserted,
                    rows_observed=dense_panel["valid_rows"] if dense_panel is not None else inserted,
                    context={"quality_status": audit_quality["quality_status"]},
                )
                result.inserted_rows += inserted
                result.canonicalized_source_revisions += canonicalized_source_revisions
                if quality_ok:
                    result.success_batches += 1
                else:
                    result.failed_batches += 1
                    message = f"{spec.name}/{d}: {audit_quality.get('failure_category', 'quality_incomplete')}"
                    result.error = "; ".join(filter(None, (result.error, message)))[:4000]
            except Exception as exc:
                result.failed_batches += 1
                message = f"{spec.name}/{d}: {exc}"
                result.error = "; ".join(filter(None, (result.error, message)))[:4000]
                self._log(conn, job_id, "error", f"{spec.name} {d} failed: {exc}")
                try:
                    failure_category = str(
                        getattr(exc, "failure_category", None)
                        or (
                            "empty_invalid"
                            if "0 rows" in str(exc)
                            else "provider_contract_error"
                            if "provider_contract_error" in str(exc)
                            else "provider_or_persistence_error"
                        )
                    )
                    failure_metadata = {
                        "tushare_api": spec.tushare_api,
                        "mode": spec.query_mode.value,
                    }
                    failure_context = (
                        exc.context
                        if isinstance(exc, DividendSourceVersionConflict)
                        else None
                    )
                    if isinstance(failure_context, dict):
                        failure_metadata["failure_context"] = failure_context
                    self._refresh_audit.record_failure(
                        dataset=spec.name,
                        trade_date=d,
                        error_message=str(exc),
                        job_id=str(job_id),
                        data_source="tushare",
                        metadata=failure_metadata,
                        quality_status="empty_invalid" if "0 rows" in str(exc) else "error",
                        failure_category=failure_category,
                        conn=conn,
                    )
                    self._record_sync_attempt(
                        target_id,
                        "retry",
                        job_id=job_id,
                        rows_written=0,
                        rows_observed=0,
                        error_message=str(exc),
                        context={
                            "failure_category": failure_category,
                            **(
                                {"failure_context": failure_context}
                                if isinstance(failure_context, dict)
                                else {}
                            ),
                        },
                    )
                except Exception as audit_exc:
                    self._log(conn, job_id, "error", f"{spec.name} {d} refresh audit failed: {audit_exc}")

            try:
                self._update_progress(conn, job_id, result)
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning("_sync_by_date: progress update failed for job %s: %s", job_id, exc)

            if spec.batch_sleep > 0:
                time.sleep(spec.batch_sleep)

        return result

    def _sync_by_period(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
        job_id: uuid.UUID,
    ) -> SyncResult:
        """Sync financial raw facts by the requested announcement-date window.

        The financial raw tables are source-only JSON/version tables. They
        cannot use the generic typed-column upsert path; instead they reuse the
        event raw service and then write date-level refresh audit rows for the
        requested announcement-date window.
        """

        logical_dataset = FINANCIAL_EVENT_RAW_DATASETS.get(spec.name)
        if logical_dataset is None:
            raise RuntimeError(f"{spec.name}: BY_PERIOD has no financial raw dataset mapping")

        from backend.services.event_signal.tushare_event_raw_sync import TushareEventRawSyncService

        # BY_PERIOD remains the registered legacy mode, not the provider clock.
        # Forecast/express support ann ranges. Fina start/end instead filter
        # report dates, so exact ann_date queries are necessary (including old
        # IPO/revised reports). Never revisit full report history for daily sync.
        windows = ([(day, day) for day in _date_range(start_date, end_date)]
            if logical_dataset == "fina_indicator" else [(start_date, end_date)])
        result = SyncResult(
            dataset=spec.name,
            mode="sync",
            job_id=job_id,
            total_batches=len(windows),
        )
        raw_service = TushareEventRawSyncService()
        errors: list[str] = []
        period_identities = []
        completed_dates = set()
        written_by_date = {}

        for first, last in windows:
            try:
                summary = raw_service.sync_ann_window(logical_dataset, start_date=first, end_date=last, job_id=job_id)
                result.inserted_rows += int(summary.written_rows or 0)
                result.success_batches += 1
                period_identities.extend(getattr(summary, "source_identities", ()))
                completed_dates.update(_date_range(first, last))
                for day, count in summary.written_rows_by_date:
                    written_by_date[day] = written_by_date.get(day, 0) + count
                self._log(
                    conn,
                    job_id,
                    "info",
                    (
                        f"{spec.name} ann_window={first}..{last} fetched={summary.fetched_rows} "
                        f"written={summary.written_rows} skipped={summary.skipped_rows}"
                    ),
                )
            except Exception as exc:
                result.failed_batches += 1
                errors.append(f"{first}..{last}: {exc}")
                self._log(conn, job_id, "error", f"{spec.name} ann_window={first}..{last} failed: {exc}")

            try:
                self._update_progress(conn, job_id, result)
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning("_sync_by_period: progress update failed for job %s: %s", job_id, exc)

            if spec.batch_sleep > 0:
                time.sleep(spec.batch_sleep)

        metadata = {
            "tushare_api": spec.tushare_api,
            "mode": spec.query_mode.value,
            "query_axis": "ann_date",
            "announcement_window": {"start_date": str(start_date), "end_date": str(end_date)},
            "date_column": spec.date_column,
            "sparse_event_dataset": True,
        }
        if errors:
            result.error = "; ".join(errors)[:4000]
            for d in _date_range(start_date, end_date):
                if d in completed_dates:
                    continue
                try:
                    self._refresh_audit.record_failure(
                        dataset=spec.name,
                        trade_date=d,
                        error_message=result.error,
                        job_id=str(job_id),
                        data_source="tushare",
                        metadata=metadata,
                        quality_status="error",
                        failure_category="provider_or_persistence_error",
                        conn=conn,
                    )
                except Exception as audit_exc:
                    self._log(conn, job_id, "error", f"{spec.name} {d} refresh audit failed: {audit_exc}")

        row_counts = self._table_row_counts_by_date(conn, spec, start_date, end_date)
        from backend.services.data_integrity.provider import provider_scan, value_identity
        date_identities = {}
        for row in period_identities:
            date_identities.setdefault(value_identity(row["ann_date"], "date"), []).append(row)
        for d in _date_range(start_date, end_date):
            if d not in completed_dates:
                continue
            row_count = int(row_counts.get(d, 0))
            quality_status = "ok" if row_count > 0 else "empty_valid"
            scan = provider_scan(spec, date_identities.get(str(d), []), parameters={"ann_date": str(d)})
            self._refresh_audit.record_success(
                dataset=spec.name,
                trade_date=d,
                row_count=row_count,
                job_id=str(job_id),
                data_source="tushare",
                metadata={**metadata, "provider_scan": scan},
                written_rows=written_by_date.get(str(d), 0),
                quality_status=quality_status,
                conn=conn,
            )

        return result

    def _sync_single_call(
        self, conn, spec: DatasetSpec, job_id: uuid.UUID,
    ) -> SyncResult:
        param_sets = spec.single_call_param_sets or [{}]
        result = SyncResult(dataset=spec.name, mode="sync", job_id=job_id,
                            total_batches=len(param_sets))
        source_rows = []
        for params in param_sets:
            try:
                rows = self._fetch_from_tushare(spec, params)
                if spec.snapshot_date_column:
                    snapshot_date = dt.datetime.now(ZoneInfo("Asia/Shanghai")).date()
                    rows = [
                        {**row, spec.snapshot_date_column: snapshot_date}
                        for row in rows
                    ]
                if spec.row_limit > 0 and len(rows) >= spec.row_limit:
                    raise RuntimeError(
                        f"{spec.name} single_call params={params} returned {len(rows)} rows; "
                        f"row_limit={spec.row_limit} may indicate truncated Tushare data"
                    )
                inserted = self._upsert_batch(conn, spec, rows)
                source_rows.extend(rows)
                result.inserted_rows += inserted
                result.success_batches += 1
            except Exception as exc:
                result.failed_batches += 1
                result.error = str(exc)
                self._log(conn, job_id, "error", f"{spec.name} single_call params={params} failed: {exc}")

        if result.ok:
            from .data_integrity.provider import provider_scan
            observation_day = dt.datetime.now(ZoneInfo("Asia/Shanghai")).date()
            self._refresh_audit.record_success(dataset=spec.name, trade_date=observation_day,
                row_count=len(source_rows), written_rows=result.inserted_rows, data_source="tushare",
                job_id=str(job_id), conn=conn, metadata={"mode": spec.query_mode.value,
                    "provider_scan": provider_scan(spec, source_rows, parameters=param_sets)})

        try:
            self._update_progress(conn, job_id, result)
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning("_sync_single_call: progress update failed for job %s: %s", job_id, exc)
        return result

    def _trading_dates_between(self, conn, start_date: dt.date, end_date: dt.date) -> List[dt.date]:
        return TradingCalendarStatusService.list_trading_days_from_conn(
            conn,
            start_date,
            end_date,
            allow_empty=True,
        )

    def _table_row_counts_by_date(
        self,
        conn,
        spec: DatasetSpec,
        start_date: dt.date,
        end_date: dt.date,
    ) -> Dict[dt.date, int]:
        from .data_integrity.stock_scope import dataset_scope_sql
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {spec.date_column}::date AS trade_date, COUNT(*)::bigint AS row_count
                FROM {spec.target_table}
                WHERE {spec.date_column} >= %s
                  AND {spec.date_column} < %s
                  {dataset_scope_sql(spec)}
                GROUP BY {spec.date_column}::date
                """,
                (start_date, end_date + dt.timedelta(days=1)),
            )
            return {row[0]: int(row[1]) for row in cur.fetchall()}

    def _audit_quality_for_rows(self, spec: DatasetSpec, rows: int) -> Dict[str, Any]:
        """Audit kwargs for a successfully synced day with ``rows`` > 0 persisted.

        When the spec declares ``min_expected_rows`` and the day landed below it,
        mark the audit row ``low_coverage`` so the freshness check flags the day
        and the 23:00 auto-retry re-fetches it via upsert. Otherwise the day is
        a plain ``ok`` and no extra fields are sent.
        """
        threshold = spec.min_expected_rows
        if threshold is None or rows >= threshold:
            return {"quality_status": "ok"}
        return {
            "quality_status": "low_coverage",
            "failure_category": "low_coverage",
            "expected_rows": threshold,
            "coverage_ratio": rows / threshold,
        }

    def _record_by_code_audit(
        self,
        spec: DatasetSpec,
        start_date: Optional[dt.date],
        end_date: Optional[dt.date],
        job_id: uuid.UUID,
        result: SyncResult,
    ) -> None:
        if start_date is None or end_date is None or spec.skip_date_params:
            return
        with get_conn() as conn:
            trading_dates = self._trading_dates_between(conn, start_date, end_date)
            row_counts = self._table_row_counts_by_date(conn, spec, start_date, end_date)
            for trade_date in trading_dates:
                row_count = int(row_counts.get(trade_date, 0))
                metadata = {
                    "tushare_api": spec.tushare_api,
                    "mode": spec.query_mode.value,
                    "audit_from_target_table": True,
                }
                if result.ok and row_count > 0:
                    self._refresh_audit.record_success(
                        dataset=spec.name,
                        trade_date=trade_date,
                        row_count=row_count,
                        job_id=str(job_id),
                        data_source="tushare",
                        metadata=metadata,
                        written_rows=row_count,
                        conn=conn,
                        **self._audit_quality_for_rows(spec, row_count),
                    )
                else:
                    failure_category = "empty_invalid" if row_count <= 0 else "partial_code_failure"
                    error_message = (
                        f"{spec.name} {trade_date} has {row_count} rows after BY_CODE sync"
                        if row_count <= 0
                        else f"{spec.name} BY_CODE sync had {result.failed_batches} failed code batches"
                    )
                    self._refresh_audit.record_failure(
                        dataset=spec.name,
                        trade_date=trade_date,
                        error_message=error_message,
                        job_id=str(job_id),
                        data_source="tushare",
                        metadata=metadata,
                        written_rows=row_count,
                        quality_status="empty_invalid" if row_count <= 0 else "error",
                        failure_category=failure_category,
                        conn=conn,
                    )

    def _query_index_market_calendar(self, start, end):
        """Bounded reference query shared by current collection and dated repair."""
        for attempt in range(3):
            get_limiter('hk_tradecal', 200).acquire()
            try:
                return _query_tushare_dataapi('hk_tradecal', {'start_date': start, 'end_date': end},
                    'cal_date,is_open,pretrade_date', token=self._tushare_token())
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)

    def _record_index_query_audit(self, spec, start_date, end_date, job_id, codes, rows_by_day):
        """Publish completed requests, not a post-hoc table-count certificate."""
        from .data_integrity.provider import provider_scan
        from .data_integrity.contracts import digest
        from .data_integrity.index_quote_calendar import capture_index_sessions

        # Capture before opening the audit transaction; no HTTP while holding
        # DB locks, and no per-index/per-validation calendar network requests.
        sessions = capture_index_sessions(rows_by_day, self._query_index_market_calendar)

        with get_conn() as conn:
            days = self._trading_dates_between(conn, start_date, end_date)
            required = set(self._fetch_code_list(conn, spec))
            requested = set(codes)
            complete = bool(required) and required <= requested
            if not days or set(rows_by_day)-set(days):
                raise ValueError("index response dates differ from requested trading calendar")
            parameters = {"start_date": str(start_date), "end_date": str(end_date),
                          "requested_code_count": len(requested), "requested_codes_sha256": digest(sorted(requested))}
            for day in days:
                facts = rows_by_day.get(day, [])
                self._refresh_audit.record_success(dataset=spec.name, trade_date=day, row_count=len(facts),
                    written_rows=len(facts), job_id=str(job_id), data_source="tushare", conn=conn,
                    quality_status="ok" if facts else "empty_valid",
                    metadata={"mode": spec.query_mode.value, "audit_from_target_table": False,
                              "provider_query_scope_complete": complete,
                              **({'index_market_session': sessions[day]} if day in sessions else {}),
                              "provider_scan": provider_scan(spec, facts, parameters=parameters)})

    def _fetch_code_list(self, conn, spec: DatasetSpec) -> List[str]:
        """Fetch ts_code list from DB for BY_CODE mode."""
        if not spec.code_source_sql:
            raise RuntimeError(f"{spec.name}: BY_CODE mode requires code_source_sql")
        with conn.cursor() as cur:
            cur.execute(spec.code_source_sql)
            return [str(r[0]) for r in cur.fetchall()]

    # -- public entry point -------------------------------------------------

    def sync(
        self,
        spec: DatasetSpec,
        mode: str = "incremental",
        start_date: Optional[dt.date] = None,
        end_date: Optional[dt.date] = None,
        job_id: Optional[uuid.UUID] = None,
        review_open_projects: bool = False,
    ) -> SyncResult:
        """Run a full sync for *spec*.

        Parameters
        ----------
        mode : "init" | "incremental"
        start_date / end_date : date range override
        job_id : attach to an existing ingestion_jobs row (API-created)
        """
        today = dt.date.today()
        if review_open_projects and spec.name != 'stk_seasoned':
            raise ValueError('project review is only defined for stk_seasoned')
        self._late_recheck_dates.pop(spec.name, None)
        if end_date is None:
            end_date = today
            if spec.name in US_DATASETS:
                from .tushare_us_market_inputs import default_end
                end_date = default_end(spec.name)
            if spec.name in PUBLICATION_LAG_DAYS:
                calendar = TradingCalendarStatusService()
                latest = calendar.latest_trading_day_on_or_before(today)
                if latest is None:
                    raise RuntimeError("publication policy requires latest trading calendar")
                end_date = publication_target_date(
                    spec.name, latest, dt.datetime.now(ZoneInfo("Asia/Shanghai")),
                    lambda day: calendar.latest_trading_day_on_or_before(day - dt.timedelta(days=1)),
                )

        cursor_metadata: Dict[str, Any] = {}

        # Phase 1: resolve cursor and create or start the job with short DB scope.
        try:
            with get_conn() as conn:
                self._ensure_target_table_exists(conn, spec)
                if review_open_projects:
                    start_date = end_date  # separate bounded scope review, no history-range cursor
                elif mode == "incremental" and start_date is None:
                    start_date, cursor_metadata = self._resolve_incremental_start_date(conn, spec, end_date)

                if start_date is not None and start_date > end_date:
                    print(f"[INFO] {spec.name} up to date; nothing to do")
                    # Still create a job record so the caller gets a valid job_id
                    if job_id is None:
                        job_id = self._create_job(conn, mode, {
                            "dataset": spec.name, "mode": mode, "skipped": True,
                        })
                    else:
                        self._start_existing_job(conn, job_id, {
                            "dataset": spec.name, "mode": mode, "skipped": True,
                        })
                    self._finish_job(conn, job_id, "success", {"skipped": True})
                    return SyncResult(dataset=spec.name, mode=mode, job_id=job_id)

                # Job tracking
                summary = {
                    "dataset": spec.name, "mode": mode,
                    "start_date": str(start_date) if start_date else None,
                    "end_date": str(end_date),
                    **cursor_metadata,
                }
                if job_id is not None:
                    self._start_existing_job(conn, job_id, summary)
                else:
                    job_id = self._create_job(conn, mode, summary)

                self._log(conn, job_id, "info",
                          f"start tushare {spec.name} {mode} {start_date} -> {end_date}")
        except Exception as exc:
            if job_id is None:
                try:
                    with get_conn() as conn:
                        job_id = self._create_job(conn, mode, {"dataset": spec.name, "mode": mode})
                except (psycopg2.Error, RuntimeError, ValueError) as job_exc:
                    _logger.warning("tushare sync: failed to create failure job for %s: %s", spec.name, job_exc)
                    job_id = uuid.uuid4()
            try:
                with get_conn() as conn:
                    self._finish_job(conn, job_id, "failed", {"error": str(exc)})
            except (psycopg2.Error, RuntimeError, ValueError) as finish_exc:
                _logger.warning("tushare sync: failed to mark failure job %s for %s: %s", job_id, spec.name, finish_exc)
            print(f"[ERROR] {spec.name} failed before sync: {exc}")
            return SyncResult(dataset=spec.name, mode=mode, job_id=job_id, error=str(exc))

        # Phase 2: 按模式执行同步（BY_CODE 使用分批连接）
        try:
            if review_open_projects:
                from .tushare_event_inputs import review_seasoned_projects
                with get_conn() as conn:
                    result = review_seasoned_projects(self, conn, spec, end_date, job_id)
            elif spec.query_mode == QueryMode.SINGLE_CALL:
                with get_conn() as conn:
                    result = self._sync_single_call(conn, spec, job_id)
            elif spec.query_mode == QueryMode.BY_CODE:
                if not spec.skip_date_params:
                    assert start_date is not None, (
                        f"{spec.name}: BY_CODE requires start_date when skip_date_params=False"
                    )
                result = self._sync_by_code_batched(spec, start_date, end_date, job_id)
            elif spec.query_mode == QueryMode.BY_PERIOD:
                assert start_date is not None
                with get_conn() as conn:
                    result = self._sync_by_period(conn, spec, start_date, end_date, job_id)
            else:
                assert start_date is not None
                with get_conn() as conn:
                    result = self._sync_by_date(conn, spec, start_date, end_date, job_id)

            result.mode = mode
            post_sync_hook: Optional[Dict[str, Any]] = None
            if result.ok and spec.name in PIT_SOURCE_DATASETS:
                post_sync_hook = self._run_stock_universe_pit_post_sync_hook(spec.name)
            status = "success" if result.ok else "failed"
            with get_conn() as conn:
                summary_payload: Dict[str, Any] = {"stats": result.as_dict()}
                if post_sync_hook is not None:
                    summary_payload["post_sync_hooks"] = {"stock_universe_pit": post_sync_hook}
                self._finish_job(conn, job_id, status, summary_payload)
            print(f"[DONE] {spec.name} mode={mode} {result.as_dict()}")
            return result
        except Exception as exc:
            with get_conn() as conn:
                self._finish_job(conn, job_id, "failed", {"error": str(exc)})
            print(f"[ERROR] {spec.name} failed: {exc}")
            return SyncResult(
                dataset=spec.name, mode=mode, job_id=job_id, error=str(exc),
            )

    def _run_stock_universe_pit_post_sync_hook(self, dataset: str) -> Dict[str, Any]:
        """Maintain the shared canonical PIT after source-table sync succeeds."""

        try:
            from .stock_universe_pit_service import DEFAULT_ST_PIT_START_DATE, StockUniversePitService

            service = StockUniversePitService(existing_schema_only=True)
            result = service.advance_canonical_trade_day()
            if result.get("reason") == "published_canonical_not_ready":
                # Bootstrap or rebuild a non-ready view from the same snapshot
                # source. An active ready view only uses the bounded daily roll.
                result = service.ensure_canonical_pit_universe(start_date=DEFAULT_ST_PIT_START_DATE, strict=False)
            ready = result.get("status") == "ready"
            if not ready:
                _logger.warning("canonical PIT maintenance incomplete after %s: %s", dataset, result)
            return {"ok": ready, "published_state_preserved_during_build": True, "ensure": result}
        except Exception as exc:  # noqa: BLE001
            # Source sync success must not be turned into a fake failure. The
            # Online consumers never repair facts. Preserve the derived failure
            # separately so maintenance can retry without re-fetching the source.
            return {"ok": False, "error": str(exc), "source_dataset": dataset}

    # -- BY_CODE batched (分批连接，避免长时间持有) -------------------------

    def _sync_by_code_batched(
        self,
        spec: DatasetSpec,
        start_date: Optional[dt.date],
        end_date: Optional[dt.date],
        job_id: uuid.UUID,
    ) -> SyncResult:
        """BY_CODE 模式：分批获取连接，每批 BATCH_SIZE 个代码."""
        BATCH_SIZE = 500

        # 用独立短连接获取代码列表
        with get_conn() as conn:
            codes = self._fetch_code_list(conn, spec)
        if not codes:
            with get_conn() as conn:
                self._log(conn, job_id, "warn", f"{spec.name}: no codes found, nothing to do")
            return SyncResult(dataset=spec.name, mode="sync", job_id=job_id)

        result = SyncResult(dataset=spec.name, mode="sync", job_id=job_id,
                            total_batches=len(codes))
        start_ymd = start_date.strftime("%Y%m%d") if start_date else None
        end_ymd = end_date.strftime("%Y%m%d") if end_date else None

        reference_scans = []
        omitted_delisted_retained_by_key: Dict[tuple[str, str, str], Dict[str, Any]] = {}
        index_rows_by_day = {}
        from .data_integrity.index_quote_calendar import HK_EQUITY_INDICES

        for batch_start in range(0, len(codes), BATCH_SIZE):
            batch = codes[batch_start:batch_start + BATCH_SIZE]
            with get_conn() as conn:           # 每批独立连接，持有 <2min
                for code_val in batch:
                    try:
                        params = {spec.code_param_name: code_val}
                        if not spec.skip_date_params:
                            params["start_date"] = start_ymd
                            params["end_date"] = end_ymd
                        if spec.name == "sw_index_member":
                            # No default is_new=Y: ended records explicitly close
                            # current memberships without deleting missing history.
                            rows = []
                            for is_new in ("Y", "N"):
                                returned = self._fetch_from_tushare(spec, {**params, "is_new": is_new})
                                if any(row.get("is_new") != is_new for row in returned):
                                    raise RuntimeError("SW provider ignored requested current/history identity; local facts preserved")
                                rows.extend(returned)
                        else:
                            rows = self._fetch_from_tushare(spec, params)
                        # Row limit check (e.g. index_daily 8000-row cap)
                        if spec.row_limit > 0 and len(rows) >= spec.row_limit:
                            msg = (f"{spec.name} {spec.code_param_name}={code_val} returned {len(rows)} rows "
                                   f"(>= {spec.row_limit}); narrow date range and rerun")
                            self._log(conn, job_id, "error", msg)
                            raise RuntimeError(msg)
                        index_facts = []
                        if spec.name == "index_daily":
                            for row in rows:
                                day = _parse_ymd(row.get(spec.date_column))
                                response_code = row.get(spec.code_param_name)
                                # index_basic can use h00300.CSI while daily
                                # quotes use H00300.CSI. Keep the real request
                                # and stored source spelling; case alone is not
                                # a different index. Other key/date drift fails.
                                if (day is None or not start_date <= day <= end_date
                                        or not isinstance(response_code, str)
                                        or response_code.upper() != code_val.upper()):
                                    raise ValueError("index provider returned an unexpected code or date")
                                fact = {"ts_code": response_code, "trade_date": day}
                                if response_code in HK_EQUITY_INDICES:
                                    # Keep only the field needed to decide whether
                                    # a calendar query is necessary, not a second
                                    # full quote/history panel in memory.
                                    fact['close'] = row.get('close')
                                index_facts.append((day, fact))
                        # All empty-response guards ask the same question for
                        # this code. Probe once and reuse; nonempty responses
                        # need no local-history query at all.
                        local_history_exists = not rows and self._has_code_rows(conn, spec, code_val)
                        # BUG-930: never mirror an empty upstream payload
                        # over local rows; a transient upstream gap would
                        # otherwise wipe the whole code. BUG-941: a code that
                        # is empty both upstream and locally (e.g. SW2021
                        # unpublished L2 indices such as 801217.SI/801768.SI/
                        # 801786.SI that never had members) is a legitimate
                        # no-op mirror and must not fail the batch.
                        if spec.replace_by_code and not rows:
                            if not local_history_exists:
                                self._log(
                                    conn,
                                    job_id,
                                    "info",
                                    f"{spec.name} {spec.code_param_name}={code_val} "
                                    "empty upstream and local; no-op mirror",
                                )
                                result.success_batches += 1
                                if spec.batch_sleep > 0:
                                    time.sleep(spec.batch_sleep)
                                continue
                            raise RuntimeError(
                                f"{spec.name} {spec.code_param_name}={code_val} returned no rows; "
                                "refusing to mirror-delete local rows"
                            )

                        if spec.replace_by_code:
                            inserted = self._replace_code_batch(conn, spec, code_val, rows)
                        elif spec.name == "sw_index_member":
                            # The scan verifies written identities. Original observations
                            # are retained separately by the source writer.
                            batch_retained: List[Dict[str, Any]] = []
                            collector_token = _SW_RETAINED_OMISSIONS_COLLECTOR.set(batch_retained)
                            code_token = _SW_REQUESTED_L2_CODE.set(code_val)
                            try:
                                inserted, rows = self._upsert_sw_member_batch(conn, spec, rows)
                            finally:
                                _SW_REQUESTED_L2_CODE.reset(code_token)
                                _SW_RETAINED_OMISSIONS_COLLECTOR.reset(collector_token)
                            if local_history_exists and not rows and not batch_retained:
                                raise RuntimeError("SW history refresh returned no rows; local facts preserved")
                            newly_retained: List[Dict[str, Any]] = []
                            for item in batch_retained:
                                key = (item["l2_code"], item["ts_code"], item["in_date"])
                                if key not in omitted_delisted_retained_by_key:
                                    omitted_delisted_retained_by_key[key] = item
                                    newly_retained.append(item)
                            if newly_retained:
                                payload = {
                                    "event": "omitted_delisted_active_retained",
                                    "l2_code": code_val,
                                    "count": len(newly_retained),
                                    "items": [
                                        {
                                            "ts_code": item["ts_code"],
                                            "in_date": item["in_date"],
                                            "out_date": item["out_date"],
                                            "list_status": item["list_status"],
                                            "delist_date": item["delist_date"],
                                        }
                                        for item in newly_retained
                                    ],
                                }
                                self._log(
                                    conn,
                                    job_id,
                                    "info",
                                    f"{spec.name} {code_val} "
                                    f"{json.dumps(payload, sort_keys=True, ensure_ascii=False)}",
                                )
                        else:
                            if not rows and local_history_exists:
                                # BUG-947: upsert-mode datasets (e.g. sw_daily)
                                # accept empty payloads silently; with the HTTP
                                # error unmasking above a genuine empty here is
                                # rare, so surface it for operators instead of
                                # letting a day's data go missing unnoticed.
                                self._log(
                                    conn,
                                    job_id,
                                    "warning",
                                    f"{spec.name} {spec.code_param_name}={code_val} "
                                    "upstream returned no rows but local history exists; "
                                    "verify provider publication timing",
                                )
                            inserted = self._upsert_batch(conn, spec, rows)
                        result.inserted_rows += inserted
                        result.success_batches += 1
                        for day, fact in index_facts:
                            index_rows_by_day.setdefault(day, []).append(fact)
                        if spec.skip_date_params:
                            from .data_integrity.provider import provider_scan
                            reference_scans.append(provider_scan(spec, rows, parameters=params))
                    except Exception as exc:
                        result.failed_batches += 1
                        self._log(conn, job_id, "error", f"{spec.name} {code_val} failed: {exc}")
                        # Continue with remaining codes instead of aborting entire batch
                        continue

                    if spec.batch_sleep > 0:
                        time.sleep(spec.batch_sleep)

                # 每批结束更新进度
                try:
                    self._update_progress(conn, job_id, result)
                except Exception as exc:
                    import logging
                    logging.getLogger(__name__).warning("_sync_by_code_batched: progress update failed for job %s: %s", job_id, exc)

        try:
            if spec.name == "index_daily" and result.ok:
                self._record_index_query_audit(spec, start_date, end_date, job_id, codes, index_rows_by_day)
            else:
                self._record_by_code_audit(spec, start_date, end_date, job_id, result)
            if spec.skip_date_params and result.ok:
                from .data_integrity.provider import merge_scans
                audit_metadata: Dict[str, Any] = {
                    "mode": spec.query_mode.value,
                    "provider_scan": merge_scans(
                        spec,
                        reference_scans,
                        parameters={"requested_codes": list(codes), "skip_date_params": True},
                    ),
                }
                if spec.name == "sw_index_member" and omitted_delisted_retained_by_key:
                    audit_metadata["omitted_delisted_active_retained"] = {
                        "count": len(omitted_delisted_retained_by_key),
                        "items": [
                            omitted_delisted_retained_by_key[key]
                            for key in sorted(omitted_delisted_retained_by_key)
                        ],
                    }
                with get_conn() as conn:
                    self._refresh_audit.record_success(dataset=spec.name,
                        trade_date=dt.datetime.now(ZoneInfo("Asia/Shanghai")).date(), row_count=result.inserted_rows,
                        job_id=str(job_id), data_source="tushare", conn=conn,
                        metadata=audit_metadata)
        except Exception as exc:
            result.failed_batches += 1
            result.error = f"refresh audit failed: {exc}"
            with get_conn() as conn:
                self._log(conn, job_id, "error", f"{spec.name} BY_CODE refresh audit failed: {exc}")

        return result
