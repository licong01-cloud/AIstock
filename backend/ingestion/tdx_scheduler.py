"""Background scheduler for TDX testing and ingestion jobs.

This module provides a thread-based scheduler that coordinates periodic
execution of testing and ingestion scripts. It uses the ``schedule`` library
for human friendly interval configuration and ``ThreadPoolExecutor`` for the
worker pool. Schedules are stored in TimescaleDB tables created by
``init_market_schema.py`` and mirrored in memory for execution.

Typical usage::

    from tdx_scheduler import scheduler

    scheduler.start()  # start background threads once at app start
    scheduler.run_testing_now(triggered_by="manual")
    scheduler.refresh_schedules()  # reload DB definitions after config changes

The scheduler is designed to be imported by Streamlit (or other) front-end
modules. All public methods are thread-safe.
"""
from __future__ import annotations

import datetime as dt
import asyncio
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, Future
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

import psycopg2.extras as pgx
import requests
import schedule
import logging
from dotenv import load_dotenv

from ..db.pg_pool import get_conn
from ..services.tushare_dataset_specs import DATASET_REGISTRY
from ..services.tushare_sync_engine import SyncResult, TushareSyncEngine
from ..services.trading_calendar_status import TradingCalendarStatusService
from ..services.audit_backed_data_health import AuditBackedDataHealthChecker
from ..services.data_completeness import DATASET_TABLE_MAP
from ..services.data_refresh_audit import DataRefreshAuditRepository, GoAuditSuperseded
from ..services.data_health_alerter import DataHealthAlerter, classify_retry_alert
from ..services.data_sync_targets import (
    DataSyncAttemptRecord, DataSyncTargetRecord, DataSyncTargetRepository,
    PUBLICATION_LAG_DAYS, PUBLICATION_READY_AT, publication_target_date,
    LATE_PUBLICATION_TAIL_DAYS, sw_reference_retry_dataset,
)
from ..services.suspend_d_coverage import (
    SCHEMA_VERSION as SUSPEND_D_COVERAGE_SCHEMA_VERSION,
    audit_suspend_d_coverage,
)

_logger = logging.getLogger(__name__)
_SCHEDULE_TZ_NAME = "Asia/Shanghai"
_CN_TZ = ZoneInfo(_SCHEDULE_TZ_NAME)

# Datasets that the unified engine handles (bypass subprocess scripts)
_ENGINE_DATASETS = frozenset(DATASET_REGISTRY.keys())

_AUTO_RETRY_DELAY_MINUTES = 60
_AUTO_RETRY_DEDUP_SECONDS = 60
_AUTO_RETRY_LEASE_MINUTES = 120
_ACTIVE_JOB_LEASE_MINUTES = 120
_ACTIVE_JOB_STATUSES = frozenset({"queued", "pending", "running"})
_POST_CLOSE_RETRY_READY_AT = {
    # The canonical 16:50 daily schedule gets first chance. Persisted recovery
    # targets are considered only after a short post-schedule grace period.
    "index_daily": dt.time(17, 0),
}
_AUTO_RETRY_EXCLUDED_DATASETS = frozenset(
    {
        "_data_freshness_check",
        "_auto_retry_stale",
        "_weekend_compensation",
    }
)
_AUTO_RETRY_EXCLUDED_PREFIXES = ("_suspend_d_", "correlation_", "factor_metrics_")
_AUTO_RETRY_CHECK_ALIASES = {
    # sw_sector is the scheduled composite dataset; sw_daily is the table checked.
    "sw_sector": "sw_daily",
}
_AUTO_RETRY_SCHEDULE_ALIASES = {physical: scheduled for scheduled, physical in _AUTO_RETRY_CHECK_ALIASES.items()}
_SCHEDULE_ERROR_CLEAR_STATUSES = frozenset({"success"})
_STALE_QUEUED_JOB_MINUTES = 10
_TARGET_STALE_QUEUED_JOB_MINUTES = _AUTO_RETRY_LEASE_MINUTES
_STALE_RUNNING_JOB_MINUTES = _ACTIVE_JOB_LEASE_MINUTES
_AVAILABILITY_LAG_TRADING_DAYS = PUBLICATION_LAG_DAYS
_AVAILABILITY_READY_AT = PUBLICATION_READY_AT
_DAILY_DATA_COMPLETION_READY_AT = dt.time(16, 0)
_NEXT_DAY_RECOVERY_DEADLINE_DATASETS = frozenset(
    {"index_daily", "sector_data", "stock_moneyflow_ts", "sw_daily", "sw_sector"}
)
_MODE_INSENSITIVE_SCHEDULE_DATASETS = frozenset({"stock_basic"})
_HIGH_FREQUENCY_REVIEW_DATASETS = frozenset({"suspend_d", "anns_metadata"})
_SW2021_L1_PUBLISHED_COUNT = 31

# TDX datasets whose incremental mode should go through Go backend API (not ingest_incremental.py)
_GO_INCREMENTAL_DATASETS: Dict[str, Dict[str, str]] = {
    "kline_daily_raw": {
        "data_kind": "kline_daily_raw_go",
        "go_endpoint": "/api/tasks/ingest-daily-raw-init",
        "table": "market.kline_daily_raw",
        "date_col": "trade_date",
        "default_workers": "4",
    },
    "kline_minute_raw": {
        "data_kind": "kline_minute_raw",
        "go_endpoint": "/api/tasks/ingest-minute-raw-init",
        "table": "market.kline_minute_raw",
        "date_col": "trade_time",
        "default_workers": "4",
    },
}

pgx.register_uuid()

load_dotenv(override=True)
# In the next_app backend, resolve script paths relative to the next_app/ root
ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_DB_CFG = dict(
    host=os.getenv("TDX_DB_HOST", "localhost"),
    port=int(os.getenv("TDX_DB_PORT", "5432")),
    user=os.getenv("TDX_DB_USER", "postgres"),
    password=os.getenv("TDX_DB_PASSWORD", "lc78080808"),
    dbname=os.getenv("TDX_DB_NAME", "aistock"),
)

DEFAULT_TEST_SCRIPT = ROOT_DIR / "scripts" / "test_tdx_all_api.py"
DEFAULT_TEST_OUTPUT_DIR = ROOT_DIR / "tmp" / "testing_runs"
DEFAULT_INGEST_INCREMENTAL = ROOT_DIR / "scripts" / "ingest_incremental.py"
DEFAULT_INGEST_FULL_MINUTE = ROOT_DIR / "scripts" / "ingest_full_minute.py"
DEFAULT_INGEST_FULL_DAILY_RAW = ROOT_DIR / "scripts" / "ingest_full_daily_raw.py"
DEFAULT_ADJUST_REBUILD = ROOT_DIR / "scripts" / "rebuild_adjusted_daily.py"
DEFAULT_INGEST_TUSHARE_MONEYFLOW_TS = ROOT_DIR / "scripts" / "ingest_tushare_moneyflow_ts.py"
DEFAULT_INGEST_WEEKLY_FROM_DAILY = ROOT_DIR / "scripts" / "ingest_tushare_weekly.py"
DEFAULT_INGEST_TUSHARE_ADJ_FACTOR = ROOT_DIR / "scripts" / "ingest_tushare_adj_factor.py"
DEFAULT_INGEST_TUSHARE_STOCK_BASIC = ROOT_DIR / "scripts" / "ingest_tushare_stock_basic.py"
DEFAULT_INGEST_TUSHARE_STOCK_ST = ROOT_DIR / "scripts" / "ingest_tushare_stock_st.py"
DEFAULT_INGEST_TUSHARE_BAK_BASIC = ROOT_DIR / "scripts" / "ingest_tushare_bak_basic.py"
DEFAULT_INGEST_TUSHARE_DAILY_BASIC = ROOT_DIR / "scripts" / "ingest_tushare_daily_basic.py"
DEFAULT_INGEST_TUSHARE_ANNS_D = ROOT_DIR / "scripts" / "ingest_tushare_anns_init.py"
DEFAULT_SYNC_ANNS_METADATA = ROOT_DIR / "scripts" / "sync_anns_metadata_incremental.py"
DEFAULT_DOWNLOAD_ANNS_PDF = ROOT_DIR / "scripts" / "download_anns_pdf.py"
DEFAULT_INGEST_TUSHARE_INDEX_BASIC = ROOT_DIR / "scripts" / "ingest_tushare_index_basic.py"
DEFAULT_INGEST_TUSHARE_INDEX_DAILY = ROOT_DIR / "scripts" / "ingest_tushare_index_daily.py"
DEFAULT_INGEST_TUSHARE_CYQ = ROOT_DIR / "scripts" / "ingest_tushare_cyq.py"
DEFAULT_SYNC_SYMBOL_DIM = ROOT_DIR / "scripts" / "sync_symbol_dim_from_tdx.py"
DEFAULT_INGEST_XTQUANT_PERSHARE_INDEX = ROOT_DIR / "scripts" / "ingest_xtquant_pershare_index.py"


def _ensure_directory(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def _parse_options(options: Any) -> Dict[str, Any]:
    if not options:
        return {}
    if isinstance(options, dict):
        return dict(options)
    if isinstance(options, str):
        try:
            return json.loads(options)
        except json.JSONDecodeError:
            return {}
    return {}


def _is_auto_retry_excluded_dataset(dataset: str) -> bool:
    ds = (dataset or "").strip().lower()
    return ds in _AUTO_RETRY_EXCLUDED_DATASETS or ds.startswith(_AUTO_RETRY_EXCLUDED_PREFIXES)


def _terminal_adj_factor_history(outcome: Dict[str, Any]) -> bool:
    if outcome.get("status") == "success":
        return False
    history = outcome.get("history_reconciliation") or {}
    failures = history.get("failures") or []
    return bool(failures) and all(f.get("retryable") is False for f in failures)


def _coerce_int(value: Any) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _is_zero_update_success(status: str, inserted_rows: Any) -> bool:
    return (status or "").lower() == "success" and _coerce_int(inserted_rows) == 0


@contextmanager
def _get_conn(db_cfg: Dict[str, Any]):
    """Backward-compatible connection helper.

    - Historically使用每次 psycopg2.connect(**db_cfg) 直连；
    - 现在统一委托给 backend.db.pg_pool.get_conn()，以启用连接池；
    - 参数 db_cfg 保留以兼容旧调用签名，但当前实现不再直接使用。
    """

    # 忽略 db_cfg，统一走进程级连接池；若连接池未初始化，get_conn 会退回直连。
    with get_conn() as conn:
        yield conn


def _json_dump(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, default=str)


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _make_uuid(value: Any) -> uuid.UUID:
    if isinstance(value, uuid.UUID):
        return value
    return uuid.UUID(str(value))


def _coerce_datetime(value: Optional[dt.datetime]) -> Optional[dt.datetime]:
    if value is None:
        return None
    if value.tzinfo is None:
        local_tz = dt.datetime.now().astimezone().tzinfo
        if local_tz is not None:
            value = value.replace(tzinfo=local_tz)
        else:
            value = value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


def _build_frequency_job(scheduler: schedule.Scheduler, frequency: str, options: Dict[str, Any]):
    freq = (frequency or "").strip().lower()
    if not freq or freq == "manual":
        return None
    job = None
    # support seconds-level frequency like "10s", "15s", "30s" for real-time tasks
    if freq.endswith("s") and freq[:-1].isdigit():
        seconds = int(freq[:-1])
        job = scheduler.every(seconds).seconds
    elif freq.endswith("m") and freq[:-1].isdigit():
        minutes = int(freq[:-1])
        job = scheduler.every(minutes).minutes
    elif freq.endswith("h") and freq[:-1].isdigit():
        hours = int(freq[:-1])
        job = scheduler.every(hours).hours
    elif freq in {"daily", "day", "1d"}:
        at_time = options.get("at")
        job = scheduler.every().day
        if at_time:
            job = job.at(str(at_time), _SCHEDULE_TZ_NAME)
    elif freq in {"weekly", "week", "1w"}:
        day_of_week = (options.get("day_of_week") or "").strip().lower()
        day_map = {
            "monday": scheduler.every().monday, "mon": scheduler.every().monday,
            "tuesday": scheduler.every().tuesday, "tue": scheduler.every().tuesday,
            "wednesday": scheduler.every().wednesday, "wed": scheduler.every().wednesday,
            "thursday": scheduler.every().thursday, "thu": scheduler.every().thursday,
            "friday": scheduler.every().friday, "fri": scheduler.every().friday,
            "saturday": scheduler.every().saturday, "sat": scheduler.every().saturday,
            "sunday": scheduler.every().sunday, "sun": scheduler.every().sunday,
        }
        job = day_map.get(day_of_week, scheduler.every().week)
        at_time = options.get("at")
        if at_time:
            job = job.at(str(at_time), _SCHEDULE_TZ_NAME)
    else:
        raise ValueError(f"Unsupported frequency: {frequency}")
    return job


class _FutureTracker:
    """Utility to track running futures and avoid duplicate executions."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._active: Dict[str, Future] = {}

    def add(self, key: str, future: Future) -> None:
        with self._lock:
            self._active[key] = future

    def remove(self, key: str) -> None:
        with self._lock:
            self._active.pop(key, None)

    def is_running(self, key: str) -> bool:
        with self._lock:
            fut = self._active.get(key)
            return bool(fut) and not fut.done()

    def get_future(self, key: str) -> Optional[Future]:
        with self._lock:
            return self._active.get(key)


@dataclass
class _CompletionCallback:
    datasets: tuple[str, ...]
    callback: Callable[[], Awaitable[bool | None]]
    loop: asyncio.AbstractEventLoop
    future: Future | None = None
    completed_watermark: str | None = None
    dispatched_watermark: str | None = None
    request_version: int = 1
    completed_version: int = 0
    dispatched_version: int = 0


class TDXScheduler:
    """Coordinates background execution of testing and ingestion jobs."""

    def __init__(self, db_cfg: Optional[Dict[str, Any]] = None, max_workers: int = 4) -> None:
        self._db_cfg = db_cfg or DEFAULT_DB_CFG
        self._scheduler = schedule.Scheduler()
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="tdx-worker")
        self._schedule_thread: Optional[threading.Thread] = None
        self._refresh_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._jobs: Dict[str, schedule.Job] = {}
        self._job_snapshots: Dict[str, str] = {}
        self._published_next_runs: dict[str, dt.datetime] = {}
        self._next_run_retry_at: dict[str, float] = {}
        self._lock = threading.RLock()
        self._tracker = _FutureTracker()
        self._delayed_retry_keys: set[str] = set()
        self._completion_callbacks: dict[str, _CompletionCallback] = {}
        self._canonical_pit_roll_future: Future | None = None
        self._canonical_pit_roll_next_check = 0.0
        DEFAULT_TEST_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    def register_completion_callback(
        self, name: str, *, datasets: Iterable[str], callback: Callable[[], Awaitable[bool | None]]
    ) -> None:
        """Register on the consumer's running loop, without adding schedules.

        The existing refresh sweep observes audit changes, not business cadence.
        Each registration receives one startup catch-up and is single-flight.
        The audit watermark is only a wakeup hint: the consumer must validate
        its own authority. A False result or exception retries on a later sweep.
        """
        datasets = tuple(sorted(set(datasets)))
        if not name or not datasets or any(not isinstance(value, str) or not value for value in datasets):
            raise ValueError("completion callback requires a name and dataset names")
        loop = asyncio.get_running_loop()
        with self._lock:
            if self._stop_event.is_set():
                raise RuntimeError("completion callback owner is shut down")
            existing = self._completion_callbacks.get(name)
            if existing is not None:
                if (existing.datasets, existing.callback, existing.loop) == (datasets, callback, loop):
                    return
                raise ValueError(f"completion callback already registered: {name}")
            self._completion_callbacks[name] = _CompletionCallback(datasets, callback, loop)

    def unregister_completion_callback(self, name: str) -> bool:
        """Stop future dispatch; never interrupt an already running consumer job."""
        with self._lock:
            return self._completion_callbacks.pop(name, None) is not None

    def request_completion_check(self, name: str) -> bool:
        """Wake an existing registration after subscription changes, without I/O."""
        with self._lock:
            entry = self._completion_callbacks.get(name)
            if entry is None:
                return False
            entry.request_version += 1
            return True

    def completion_callback_status(self, name: str) -> dict[str, Any]:
        """Read-only binding state; never certifies consumer data or model value."""
        with self._lock:
            entry = self._completion_callbacks.get(name)
            return {
                "registered": entry is not None,
                "owner_running": bool(self._refresh_thread and self._refresh_thread.is_alive())
                and not self._stop_event.is_set(),
                "loop_running": bool(entry and entry.loop.is_running() and not entry.loop.is_closed()),
                "in_flight": bool(entry and entry.future is not None and not entry.future.done()),
                "datasets": list(entry.datasets) if entry is not None else [],
            }

    async def _run_completion_callback(self, name: str, entry: _CompletionCallback) -> bool | None:
        with self._lock:
            if self._stop_event.is_set() or self._completion_callbacks.get(name) is not entry:
                return True
        return await entry.callback()

    def _dispatch_completion_callbacks(self) -> None:
        # Existing unit fixtures may construct only the legacy scheduler surface.
        if not getattr(self, "_completion_callbacks", None):
            return
        with self._lock:
            entries = list(self._completion_callbacks.items())
        for name, entry in entries:
            try:
                with self._lock:
                    if self._stop_event.is_set() or self._completion_callbacks.get(name) is not entry:
                        continue
                    if entry.future is not None:
                        if not entry.future.done():
                            continue
                        future, entry.future = entry.future, None
                        if future.result() is not False:
                            entry.completed_watermark = entry.dispatched_watermark
                            entry.completed_version = entry.dispatched_version
                        else:
                            _logger.warning("completion callback pending retry: %s", name)
                rows = self._fetchall(
                    """
                    SELECT latest.*, revisions.integrity_watermark
                    FROM unnest(%s::text[]) AS requested(dataset)
                    CROSS JOIN LATERAL (
                        SELECT a.dataset, a.trade_date, a.data_source, a.refreshed_at,
                               a.status, a.quality_status, a.row_count, a.job_id::text
                        FROM market.dataset_date_refresh_audit a
                        WHERE a.dataset=requested.dataset AND a.trade_date<=%s
                        ORDER BY a.trade_date DESC, a.refreshed_at DESC, a.data_source
                        LIMIT 1
                    ) latest
                    LEFT JOIN LATERAL (
                        SELECT md5(string_agg(concat_ws(':',a.trade_date::text,
                            to_jsonb(a)->>'data_revision',to_jsonb(a)->>'validated_revision',
                            to_jsonb(a)->>'validation_id',to_jsonb(a)->>'scope_version',
                            to_jsonb(a)->>'rule_version'), ',' ORDER BY a.trade_date)) AS integrity_watermark
                        FROM market.dataset_date_refresh_audit a
                        WHERE a.dataset=requested.dataset AND a.data_source='canonical_db' AND a.trade_date<=latest.trade_date
                    ) revisions ON TRUE ORDER BY latest.dataset
                    """,
                    (list(entry.datasets), dt.datetime.now(_CN_TZ).date()),
                )
                watermark = _json_dump(rows)
                with self._lock:
                    if self._stop_event.is_set() or self._completion_callbacks.get(name) is not entry:
                        continue
                    if entry.future is not None:
                        continue
                    if watermark == entry.completed_watermark and entry.request_version == entry.completed_version:
                        continue
                    coroutine = self._run_completion_callback(name, entry)
                    try:
                        entry.future = asyncio.run_coroutine_threadsafe(coroutine, entry.loop)
                    except Exception:
                        coroutine.close()
                        raise
                    entry.dispatched_watermark = watermark
                    entry.dispatched_version = entry.request_version
            except Exception:
                # Consumer failure must not fail a data sync or another callback.
                _logger.exception("completion callback dispatch failed: %s", name)

    # ------------------------------------------------------------------
    # lifecycle
    def start(self, refresh_interval: int = 30) -> None:
        with self._lock:
            if self._schedule_thread and self._schedule_thread.is_alive():
                return
            self._stop_event.clear()
            # 非懒加载：启动时立即尝试从数据库加载调度配置。
            # 若此时数据库不可用，不抛出异常阻塞 FastAPI 启动，仅打印告警，
            # 后续由后台刷新线程每 30 秒重试，直到数据库恢复。
            try:
                self.refresh_schedules()
            except Exception as exc:  # noqa: BLE001
                _logger.warning("initial refresh failed (DB unavailable?): %s", exc)
            self._schedule_thread = threading.Thread(target=self._run_loop, name="tdx-schedule", daemon=True)
            self._schedule_thread.start()
            if int(refresh_interval) > 0:
                self._refresh_thread = threading.Thread(
                    target=self._refresh_loop, args=(int(refresh_interval),), name="tdx-refresh", daemon=True
                )
                self._refresh_thread.start()
            else:
                self._refresh_thread = None

    def shutdown(self, wait: bool = False) -> None:
        self._stop_event.set()
        with self._lock:
            self._completion_callbacks.clear()
        if self._schedule_thread:
            self._schedule_thread.join(timeout=3)
        if self._refresh_thread:
            self._refresh_thread.join(timeout=3)
        self._executor.shutdown(wait=wait)

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._scheduler.run_pending()
            except Exception as exc:  # noqa: BLE001
                _logger.error("run_pending error: %s", exc)
            finally:
                self._publish_advanced_next_runs()
            time.sleep(1)

    def _publish_advanced_next_runs(self) -> None:
        # schedule.Job.run advances next_run only *after* the callback returns.
        # Re-read live registrations under the refresh lock. A replaced job must
        # never overwrite its successor's time, even if it fired in this tick.
        with self._lock:
            for schedule_id, job in self._jobs.items():
                if job.last_run is None or self._published_next_runs.get(schedule_id) == job.next_run:
                    continue
                if time.monotonic() < self._next_run_retry_at.get(schedule_id, 0.0):
                    continue
                try:
                    write = (
                        self._update_testing_schedule
                        if f"testing:{schedule_id}" in job.tags
                        else self._update_ingestion_schedule
                    )
                    # A worker may already have completed. Only project the time.
                    write(schedule_id, next_run=self._next_run_for(schedule_id))
                except Exception:  # noqa: BLE001 - retry metadata, never the dispatch.
                    self._next_run_retry_at[schedule_id] = time.monotonic() + 30
                    _logger.exception("next_run_at update failed for schedule %s", schedule_id)
                    continue
                self._published_next_runs[schedule_id] = job.next_run
                self._next_run_retry_at.pop(schedule_id, None)

    def _refresh_loop(self, interval: int) -> None:
        if int(interval) <= 0:
            return
        while not self._stop_event.is_set():
            time.sleep(interval)
            try:
                self.refresh_schedules()
            except Exception as exc:  # noqa: BLE001
                _logger.error("refresh error: %s", exc)

    # ------------------------------------------------------------------
    # DB helpers
    def _fetchall(self, sql: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
        t0 = time.time()
        with _get_conn(self._db_cfg) as conn:
            with conn.cursor(cursor_factory=pgx.RealDictCursor) as cur:
                cur.execute(sql, params)
                rows = list(cur.fetchall())
        if (os.getenv("TDX_DB_DEBUG") or "").strip().lower() in {"1", "true", "yes", "y", "on"}:
            slow_ms = int((os.getenv("TDX_DB_SLOW_MS") or "300").strip() or "300")
            cost_ms = (time.time() - t0) * 1000.0
            if cost_ms >= float(slow_ms):
                preview = " ".join((sql or "").split())[:240]
                _logger.debug(
                    "slow fetchall %.1fms thread=%s sql=%s params=%s",
                    cost_ms, threading.current_thread().name, preview, params,
                )
        return rows

    def _execute(self, sql: str, params: Tuple[Any, ...] = ()) -> None:
        t0 = time.time()
        with _get_conn(self._db_cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
        if (os.getenv("TDX_DB_DEBUG") or "").strip().lower() in {"1", "true", "yes", "y", "on"}:
            slow_ms = int((os.getenv("TDX_DB_SLOW_MS") or "300").strip() or "300")
            cost_ms = (time.time() - t0) * 1000.0
            if cost_ms >= float(slow_ms):
                preview = " ".join((sql or "").split())[:240]
                _logger.debug(
                    "slow execute %.1fms thread=%s sql=%s params=%s",
                    cost_ms, threading.current_thread().name, preview, params,
                )

    def _recent_dataset_submission_exists(
        self,
        dataset: str,
        mode: str,
        window_seconds: int = _AUTO_RETRY_DEDUP_SECONDS,
        exclude_job_id: Optional[str] = None,
    ) -> bool:
        ds = (dataset or "").strip().lower()
        md = (mode or "").strip().lower()
        excluded_job_id = str(exclude_job_id or "").strip()
        if not ds:
            return False
        try:
            rows = self._fetchall(
                """
                SELECT job_id
                  FROM market.ingestion_jobs
                 WHERE lower(summary->>'dataset') = %s
                   AND lower(COALESCE(summary->>'mode', '')) = %s
                   AND (%s::text = '' OR job_id::text <> %s::text)
                   AND (
                       (
                           status IN ('queued', 'pending', 'running')
                           AND (summary->>'via' = 'go_init'
                                OR COALESCE(started_at, created_at) >=
                                    NOW() - (%s || ' minutes')::interval)
                       )
                       OR (
                           status = 'success'
                           AND created_at >= NOW() - (%s || ' seconds')::interval
                       )
                   )
                 ORDER BY created_at DESC
                 LIMIT 1
                """,
                (
                    ds,
                    md,
                    excluded_job_id,
                    excluded_job_id,
                    str(_ACTIVE_JOB_LEASE_MINUTES),
                    str(max(int(window_seconds), 1)),
                ),
            )
            return bool(rows)
        except Exception as exc:  # noqa: BLE001
            _logger.warning("recent dataset submission check failed for %s/%s: %s", dataset, mode, exc)
            return False

    def _mark_job_skipped_duplicate(
        self,
        job_id_str: Optional[str],
        dataset: str,
        mode: str,
        reason: str,
    ) -> None:
        if not job_id_str:
            return
        try:
            job_id = uuid.UUID(str(job_id_str))
        except Exception:
            return
        payload = {
            "dataset": dataset,
            "mode": mode,
            "skipped": True,
            "skip_reason": reason,
        }
        try:
            self._execute(
                """
                UPDATE market.ingestion_jobs
                   SET status = 'success',
                       finished_at = NOW(),
                       summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                 WHERE job_id = %s
                """,
                (json.dumps(payload, ensure_ascii=False, default=str), job_id),
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("failed to mark duplicate job %s as skipped: %s", job_id, exc)

    def _mark_job_failed_before_start(
        self,
        job_id_str: Optional[str],
        dataset: str,
        mode: str,
        error: str,
    ) -> None:
        if not job_id_str:
            return
        try:
            job_id = uuid.UUID(str(job_id_str))
        except Exception:
            return
        payload = {
            "dataset": dataset,
            "mode": mode,
            "error": error,
            "failed_before_start": True,
        }
        try:
            self._execute(
                """
                UPDATE market.ingestion_jobs
                   SET status = 'failed',
                       finished_at = NOW(),
                       summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                 WHERE job_id = %s
                   AND status IN ('queued', 'pending')
                """,
                (json.dumps(payload, ensure_ascii=False, default=str), job_id),
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("failed to mark pre-start job %s as failed: %s", job_id, exc)

    def _reconcile_stale_queued_ingestion_jobs(
        self,
        older_than_minutes: int = _STALE_QUEUED_JOB_MINUTES,
        dataset: Optional[str] = None,
        mode: Optional[str] = None,
        reason: str = "scheduler_stale_queued_reconciliation",
    ) -> int:
        """Fail stale scheduler-owned queued jobs that cannot be owned after restart."""

        minutes = max(int(older_than_minutes), 0)
        ds = (dataset or "").strip().lower() or None
        md = (mode or "").strip().lower() or None
        payload = {
            "stale_reconciled": True,
            "stale_reason": reason,
            "error": reason,
        }
        rows = self._fetchall(
            """
            UPDATE market.ingestion_jobs
               SET status = 'failed',
                   finished_at = NOW(),
                   summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
             WHERE status IN ('queued', 'pending')
               AND started_at IS NULL
               AND COALESCE(summary->>'triggered_by', '') IN ('schedule', 'data_sync_target_due')
               AND (
                    (COALESCE(summary->>'triggered_by', '') = 'schedule'
                     AND created_at < NOW() - (%s || ' minutes')::interval)
                 OR (COALESCE(summary->>'triggered_by', '') = 'data_sync_target_due'
                     AND created_at < NOW() - (%s || ' minutes')::interval)
               )
               AND (%s IS NULL OR lower(summary->>'dataset') = %s)
               AND (%s IS NULL OR lower(COALESCE(summary->>'mode', '')) = %s)
             RETURNING job_id,
                       summary->>'schedule_id' AS schedule_id,
                       summary->>'data_sync_target_id' AS data_sync_target_id,
                       summary->>'triggered_by' AS triggered_by
            """,
            (
                json.dumps(payload, ensure_ascii=False, default=str),
                str(minutes),
                str(_TARGET_STALE_QUEUED_JOB_MINUTES),
                ds,
                ds,
                md,
                md,
            ),
        )
        count = len(rows)
        if count:
            _logger.warning(
                "reconciled %d stale queued ingestion jobs older than %d minutes",
                count,
                minutes,
            )
            for row in rows:
                schedule_id = row.get("schedule_id")
                if not schedule_id:
                    continue
                try:
                    uuid.UUID(str(schedule_id))
                except ValueError:
                    continue
                try:
                    self._execute(
                        """
                        UPDATE market.ingestion_schedules
                           SET last_status = 'failed',
                               last_error = %s,
                               updated_at = NOW()
                         WHERE schedule_id = %s
                           AND last_status = 'queued'
                        """,
                        (reason, schedule_id),
                    )
                except Exception as exc:  # noqa: BLE001
                    _logger.warning("failed to mark stale schedule %s as failed: %s", schedule_id, exc)
            for row in rows:
                target_id = str(row.get("data_sync_target_id") or "").strip()
                if not target_id:
                    continue
                retry_after = _now() + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES)
                context = {
                    "stale_reconciled": True,
                    "stale_reason": reason,
                    "job_id": str(row.get("job_id") or ""),
                }
                try:
                    repo = DataSyncTargetRepository()
                    repo.mark_retry(target_id, retry_after=retry_after, reason=reason, context=context)
                    repo.record_attempt(
                        DataSyncAttemptRecord(
                            target_id=target_id,
                            status="retry",
                            trigger_source="stale_queued_reconciliation",
                            job_id=str(row.get("job_id") or "") or None,
                            finished_at=_now(),
                            error_message=reason,
                            retry_after=retry_after,
                            context_json=context,
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    _logger.warning("failed to release stale target job %s: %s", row.get("job_id"), exc)
        return count

    def _reconcile_stale_running_ingestion_jobs(
        self,
        older_than_minutes: int = _STALE_RUNNING_JOB_MINUTES,
        dataset: Optional[str] = None,
        mode: Optional[str] = None,
        reason: str = "scheduler_stale_running_reconciliation",
    ) -> int:
        """Terminalize jobs whose execution lease cannot survive scheduler restart.

        This is the startup/readiness counterpart of the 23:00 zombie cleanup.
        It never touches a fresh running job and preserves the original row as
        explicit timeout evidence instead of deleting or silently replacing it.
        """

        minutes = max(int(older_than_minutes), 1)
        ds = (dataset or "").strip().lower() or None
        md = (mode or "").strip().lower() or None
        payload = {
            "schema_version": "ingestion_stale_running_reconciliation_v1",
            "stale_reconciled": True,
            "stale_previous_status": "running",
            "stale_reason": reason,
            "stale_running_timeout_minutes": minutes,
            "error": reason,
        }
        rows = self._fetchall(
            """
            UPDATE market.ingestion_jobs
               SET status = 'timeout',
                   finished_at = NOW(),
                   summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
             WHERE status = 'running'
               AND COALESCE(summary->>'via', '') <> 'go_init'
               AND COALESCE(summary->>'mode', '') <> 'host_continuation'
               AND COALESCE(summary->>'dataset', '') NOT IN ('factor_metrics_compute', 'correlation_compute')
               AND NOT (COALESCE(summary->>'status_source', '') = 'dispatch'
                        AND (starts_with(COALESCE(summary->>'dataset', ''), 'correlation_')
                             OR starts_with(COALESCE(summary->>'dataset', ''), 'factor_metrics_')))
               AND started_at IS NOT NULL
               AND started_at < NOW() - (%s || ' minutes')::interval
               AND NOT EXISTS (
                   SELECT 1 FROM infra.dispatch_tasks AS dispatch
                    WHERE (dispatch.task_type = 'official_factor_full_compute'
                           AND dispatch.config #>> '{payload,task_id}' = ingestion_jobs.job_id::text)
                       OR (dispatch.task_type = 'correlation_compute'
                           AND dispatch.config #>> '{payload,job_id}' = ingestion_jobs.job_id::text)
               )
               AND (%s IS NULL OR lower(summary->>'dataset') = %s)
               AND (%s IS NULL OR lower(COALESCE(summary->>'mode', '')) = %s)
             RETURNING job_id,
                       summary->>'schedule_id' AS schedule_id,
                       summary->>'data_sync_target_id' AS data_sync_target_id,
                       summary->>'triggered_by' AS triggered_by
            """,
            (
                json.dumps(payload, ensure_ascii=False, default=str),
                str(minutes),
                ds,
                ds,
                md,
                md,
            ),
        )
        if not rows:
            return 0

        _logger.warning(
            "reconciled %d stale running ingestion jobs older than %d minutes as timeout",
            len(rows),
            minutes,
        )
        for row in rows:
            schedule_id = str(row.get("schedule_id") or "").strip()
            if schedule_id:
                try:
                    uuid.UUID(schedule_id)
                except ValueError:
                    _logger.error(
                        "stale running job has invalid schedule_id",
                        extra={
                            "reason_code": "INGESTION_STALE_RUNNING_SCHEDULE_ID_INVALID",
                            "job_id": str(row.get("job_id") or ""),
                            "schedule_id": schedule_id,
                        },
                    )
                else:
                    try:
                        self._execute(
                            """
                            UPDATE market.ingestion_schedules
                               SET last_status = 'failed',
                                   last_error = %s,
                                   updated_at = NOW()
                             WHERE schedule_id = %s
                               AND last_status IN ('queued', 'running')
                            """,
                            (reason, schedule_id),
                        )
                    except Exception:  # noqa: BLE001 - the timed-out job remains durable and this is loud.
                        _logger.exception(
                            "failed to project stale running job %s to schedule %s",
                            row.get("job_id"),
                            schedule_id,
                        )

            target_id = str(row.get("data_sync_target_id") or "").strip()
            if not target_id:
                continue
            retry_after = _now() + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES)
            context = {
                "schema_version": "data_sync_target_stale_running_release_v1",
                "stale_reconciled": True,
                "stale_reason": reason,
                "job_id": str(row.get("job_id") or ""),
                "previous_status": "running",
            }
            try:
                repo = DataSyncTargetRepository()
                repo.mark_retry(target_id, retry_after=retry_after, reason=reason, context=context)
                repo.record_attempt(
                    DataSyncAttemptRecord(
                        target_id=target_id,
                        status="retry",
                        trigger_source="stale_running_reconciliation",
                        job_id=str(row.get("job_id") or "") or None,
                        finished_at=_now(),
                        error_message=reason,
                        retry_after=retry_after,
                        context_json=context,
                    )
                )
            except Exception:  # noqa: BLE001 - never hide a target-release failure.
                _logger.exception(
                    "failed to release stale running data-sync target job %s target=%s",
                    row.get("job_id"),
                    target_id,
                )
        return len(rows)

    def _job_update_outcome(self, job_id: uuid.UUID) -> Dict[str, Any]:
        rows = self._fetchall(
            """
            SELECT status,summary->'history_reconciliation' AS history_reconciliation,
                   COALESCE(
                       summary->>'inserted_rows',
                       summary#>>'{stats,inserted_rows}',
                       summary#>>'{counters,inserted_rows}'
                   ) AS inserted_rows
              FROM market.ingestion_jobs
             WHERE job_id = %s
            """,
            (job_id,),
        )
        return dict(rows[0]) if rows else {}

    def _check_dataset_recovered(
        self,
        dataset: str,
        expected_date: Optional[dt.date] = None,
    ) -> Optional[Any]:
        check_dataset = _AUTO_RETRY_CHECK_ALIASES.get(dataset, dataset)
        checker = AuditBackedDataHealthChecker(self._db_cfg)
        return checker.check_dataset(check_dataset, expected_date=expected_date)

    @staticmethod
    def _schedule_hygiene_findings(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
        normalized: List[Dict[str, Any]] = []
        for row in rows:
            normalized.append(
                {
                    "schedule_id": str(row.get("schedule_id") or ""),
                    "dataset": str(row.get("dataset") or "").strip().lower(),
                    "mode": str(row.get("mode") or "incremental").strip().lower(),
                    "frequency": str(row.get("frequency") or "").strip().lower(),
                    "options": _parse_options(row.get("options")),
                }
            )

        findings: List[Dict[str, Any]] = []
        for dataset in sorted(_MODE_INSENSITIVE_SCHEDULE_DATASETS):
            matches = [row for row in normalized if row["dataset"] == dataset]
            if len(matches) > 1:
                findings.append(
                    {
                        "code": "duplicate_mode_insensitive_dataset",
                        "dataset": dataset,
                        "severity": "warning",
                        "schedule_ids": [row["schedule_id"] for row in matches],
                        "modes": [row["mode"] for row in matches],
                        "action": "review_only_no_automatic_delete",
                    }
                )

        for row in normalized:
            frequency = row["frequency"]
            dataset = row["dataset"]
            if (
                dataset in _HIGH_FREQUENCY_REVIEW_DATASETS
                and frequency.endswith("h")
                and frequency[:-1].isdigit()
                and int(frequency[:-1]) <= 1
                and not row["options"].get("active_windows")
            ):
                findings.append(
                    {
                        "code": "unbounded_high_frequency_review",
                        "dataset": dataset,
                        "severity": "info",
                        "schedule_ids": [row["schedule_id"]],
                        "frequency": frequency,
                        "action": "preserve_until_availability_window_is_approved",
                    }
                )

        suspend_hourly = any(row["dataset"] == "suspend_d" and row["frequency"].endswith("h") for row in normalized)
        suspend_fixed = [row["schedule_id"] for row in normalized if row["dataset"].startswith("_suspend_d_")]
        if suspend_hourly and suspend_fixed:
            findings.append(
                {
                    "code": "overlapping_suspend_refresh_cadence",
                    "dataset": "suspend_d",
                    "severity": "info",
                    "schedule_ids": suspend_fixed,
                    "action": "review_only_preserve_pretrade_coverage",
                }
            )

        for row in normalized:
            if row["dataset"] != "_weekend_compensation":
                continue
            options = row["options"]
            if (
                row["frequency"] not in {"weekly", "week", "1w"}
                or str(options.get("day_of_week") or "").strip().lower() not in {"saturday", "sat"}
            ):
                findings.append(
                    {
                        "code": "weekend_compensation_not_weekly",
                        "dataset": row["dataset"],
                        "severity": "warning",
                        "schedule_ids": [row["schedule_id"]],
                        "action": "align_with_canonical_saturday_schedule",
                    }
                )
        return findings

    # ------------------------------------------------------------------
    # schedule management
    def refresh_schedules(self) -> None:
        """Reload enabled schedules from database and update in-memory jobs."""
        self._dispatch_canonical_pit_roll()
        try:
            self._reconcile_lost_go_jobs()
        except Exception:  # noqa: BLE001 - never infer absence from a transport failure.
            _logger.exception("Go task identity reconciliation failed")
        try:
            self._reconcile_stale_running_ingestion_jobs()
        except Exception:  # noqa: BLE001 - refresh continues so the next cadence can retry.
            _logger.exception("stale running ingestion job reconciliation failed")
        try:
            self._reconcile_stale_queued_ingestion_jobs()
        except Exception:  # noqa: BLE001
            _logger.exception("stale queued ingestion job reconciliation failed")
        testing = self._fetchall(
            """
            SELECT schedule_id, enabled, frequency, options
              FROM market.testing_schedules
             WHERE enabled = TRUE
            """
        )
        ingestion = self._fetchall(
            """
            SELECT schedule_id, dataset, mode, frequency, options, enabled
              FROM market.ingestion_schedules
             WHERE enabled = TRUE
            """
        )
        findings = self._schedule_hygiene_findings(ingestion)
        findings_fingerprint = _json_dump(findings)
        if findings_fingerprint != getattr(self, "_schedule_hygiene_fingerprint", None):
            for finding in findings:
                log_fn = _logger.warning if finding.get("severity") == "warning" else _logger.info
                log_fn("schedule hygiene finding: %s", _json_dump(finding))
            self._schedule_hygiene_fingerprint = findings_fingerprint
        self._last_schedule_hygiene_findings = findings
        self._update_jobs(testing, ingestion)
        try:
            self._reconcile_recovered_final_targets()
        except Exception:  # noqa: BLE001 - durable final targets remain available for the next sweep.
            _logger.exception("final data sync target recovery sweep failed")
        try:
            self._reconcile_go_job_refresh_audit()
        except Exception:  # noqa: BLE001 - audit self-heal must not block schedule refresh.
            _logger.exception("go job refresh audit reconciliation failed")
        self._dispatch_daily_integrity()
        try:
            self._reconcile_due_data_sync_targets()
        except Exception as exc:  # noqa: BLE001
            _logger.warning("data sync target reconciliation failed: %s", exc)
        self._dispatch_completion_callbacks()

    def _dispatch_daily_integrity(self) -> None:
        """Reuse the maintenance executor, with one bounded durable-ledger sweep."""
        if getattr(self, "_schedule_thread", None) is None:
            return
        now = time.monotonic()
        with self._lock:
            pending = getattr(self, "_daily_integrity_future", None)
            if pending is not None and not pending.done():
                return
            if now < getattr(self, "_daily_integrity_next_check", 0.0):
                return
            self._daily_integrity_next_check = now + 60.0
            self._daily_integrity_future = self._executor.submit(self._run_daily_integrity)

    @staticmethod
    def _run_daily_integrity():
        from backend.services.data_integrity.repository import IntegrityRepository, schema_installed
        from backend.services.data_integrity.worker import DailyIntegrityWorker
        try:
            repository = IntegrityRepository()
            try:
                with repository.transaction() as conn:
                    if schema_installed(conn):
                        repository.wake_adj_factor_history(conn)
            except Exception:
                _logger.exception("adj_factor history wakeup failed")
            return DailyIntegrityWorker(repository=repository).run_once()
        except Exception:
            _logger.exception("daily integrity maintenance unavailable; existing collection continues")
            return {"status": "ERROR"}

    def _dispatch_canonical_pit_roll(self) -> None:
        """Reuse the maintenance executor; never block collection or business loops."""
        if getattr(self, "_schedule_thread", None) is None:
            return
        now = time.monotonic()
        with self._lock:
            pending = getattr(self, "_canonical_pit_roll_future", None)
            if pending is not None and not pending.done():
                return
            if now < getattr(self, "_canonical_pit_roll_next_check", 0.0):
                return
            self._canonical_pit_roll_next_check = now + 60.0
            self._canonical_pit_roll_future = self._executor.submit(self._run_canonical_pit_roll)

    @staticmethod
    def _run_canonical_pit_roll() -> dict[str, Any]:
        from backend.services.stock_universe_pit_service import StockUniversePitService
        try:
            result = StockUniversePitService(existing_schema_only=True).advance_canonical_trade_day()
            if result.get("rebuilt"):
                _logger.info("canonical PIT daily roll: %s", _json_dump(result))
            return result
        except Exception as exc:  # noqa: BLE001 - retry maintenance, never re-fetch source facts.
            _logger.warning("canonical PIT daily roll waiting: %s", exc)
            return {"status": "waiting", "error": str(exc)}

    def _reconcile_lost_go_jobs(self) -> int:
        """Release only expired jobs whose accepted native task is explicitly gone.

        A Go watcher can vanish during backend restarts, while Go replaces its
        database summary. Recover its identity from the append-only acceptance
        log; elapsed time alone is never evidence that an async writer stopped.
        """
        now = _now()
        last = getattr(self, "_last_go_identity_sweep", None)
        if last is not None and now - last < dt.timedelta(minutes=10):
            return 0
        self._last_go_identity_sweep = now
        rows = self._fetchall("""
            SELECT j.job_id,j.summary,l.message AS accepted_message
              FROM market.ingestion_jobs j
              LEFT JOIN LATERAL (
                  SELECT message FROM market.ingestion_logs
                   WHERE job_id=j.job_id AND message LIKE '%%go_task_accepted%%'
                   ORDER BY ts DESC LIMIT 1
              ) l ON TRUE
             WHERE j.status='running' AND j.summary->>'via'='go_init'
               AND COALESCE(j.started_at,j.created_at)<NOW()-(%s||' minutes')::interval
             ORDER BY j.created_at LIMIT 20
            """, (str(_ACTIVE_JOB_LEASE_MINUTES),))
        count = 0
        deadline = time.monotonic() + 10
        base = os.getenv("TDX_API_BASE", "http://localhost:19080").rstrip("/")
        for row in rows:
            if time.monotonic() >= deadline:
                break  # A failed Go endpoint must not monopolize schedule refresh.
            summary = row.get("summary") or {}
            if isinstance(summary, str):
                try:
                    summary = json.loads(summary)
                except ValueError:
                    continue
            if not isinstance(summary, dict):
                continue
            task_id = summary.get("go_task_id")
            if not task_id and row.get("accepted_message"):
                try:
                    accepted = json.loads(row["accepted_message"])
                    if accepted.get("detail", {}).get("phase") == "go_task_accepted":
                        task_id = accepted.get("summary", {}).get("go_task_id")
                except (ValueError, TypeError, AttributeError):
                    continue
            try:
                task_id = str(uuid.UUID(str(task_id)))
            except (ValueError, TypeError, AttributeError):
                continue
            try:
                response = requests.get(f"{base}/api/tasks/{task_id}", timeout=5)
                response.raise_for_status()
                payload = response.json()
            except (requests.RequestException, ValueError):
                continue
            if not isinstance(payload, dict) or payload.get("code") != -1:
                continue
            # Older Go builds have a mojibake not-found message. Do not depend
            # on that text: independently confirm absence in the native list.
            try:
                listed = requests.get(f"{base}/api/tasks", timeout=5)
                listed.raise_for_status()
                inventory = listed.json()
            except (requests.RequestException, ValueError):
                continue
            if not isinstance(inventory, dict) or inventory.get("code") != 0:
                continue
            tasks = inventory.get("data")
            if not isinstance(tasks, list) or any(
                not isinstance(task, dict) or not task.get("id") for task in tasks
            ) or any(task["id"] == task_id for task in tasks):
                continue
            patch = {"failure_category": "go_task_identity_lost", "go_task_id": task_id,
                     "error": "accepted native Go task no longer exists", "reconciled_at": now.isoformat()}
            # CAS against the complete observed summary: don't overwrite a newer
            # watcher, completion or concurrently revised job identity.
            changed = self._fetchall("""UPDATE market.ingestion_jobs
                SET status='failed',finished_at=NOW(),summary=summary||%s::jsonb
                WHERE job_id=%s AND status='running' AND summary=%s::jsonb
                  AND COALESCE(started_at,created_at)<NOW()-(%s||' minutes')::interval
                RETURNING job_id""", (json.dumps(patch), row["job_id"], json.dumps(summary),
                                       str(_ACTIVE_JOB_LEASE_MINUTES)))
            count += len(changed)
        return count

    def _reconcile_go_job_refresh_audit(self) -> None:
        """Self-heal refresh-audit rows for successful Go-engine jobs (BUG-972).

        The router endpoint POST /api/ingestion/incremental (and any other
        non-scheduler trigger) hands work to the Go backend, which marks the
        job finished asynchronously — the Python side never sees completion,
        so no dataset_date_refresh_audit rows are written. The freshness
        check reads from that audit table and then reports the dataset stale
        even though the physical data is complete. The scheduled Go route
        writes audit on its own completions; this sweep closes the gap for
        every other trigger path by backfilling audit rows (idempotent
        upsert) for recently succeeded Go jobs whose audit cursor lags the
        synced range.
        """
        now = _now()
        last_sweep = getattr(self, "_last_go_audit_reconcile_sweep", None)
        if last_sweep is not None and now - last_sweep < dt.timedelta(minutes=10):
            return
        self._last_go_audit_reconcile_sweep = now
        rows = self._fetchall(
            """
            SELECT job_id, summary, status, finished_at
              FROM market.ingestion_jobs
             WHERE status = 'success'
               AND finished_at >= NOW() - INTERVAL '3 days'
               AND summary->>'via' = 'go_init'
             ORDER BY finished_at DESC, created_at DESC, job_id DESC
             LIMIT 50
            """
        )
        # There is only one tdx_api receipt per dataset and trading day.
        # Reserve a day's latest completion even when its proof is already
        # valid or its physical check fails. Older jobs may fill other dates.
        covered: Dict[str, set[dt.date]] = {}
        for row in rows:
            summary = row.get("summary") or {}
            if isinstance(summary, str):
                try:
                    summary = json.loads(summary)
                except (TypeError, ValueError):
                    continue
            if not isinstance(summary, dict):
                continue
            dataset = str(summary.get("dataset") or "").strip().lower()
            if not dataset:
                # router-endpoint jobs carry data_kind instead of dataset
                data_kind = str(summary.get("data_kind") or "").strip().lower()
                dataset = {"kline_daily_raw_go": "kline_daily_raw"}.get(data_kind, data_kind)
            if dataset not in _GO_INCREMENTAL_DATASETS:
                continue
            start_d = self._parse_cmd_date(summary.get("start_date"))
            end_d = self._parse_cmd_date(summary.get("end_date"))
            if start_d is None or end_d is None or start_d > end_d:
                continue
            owned_days = covered.setdefault(dataset, set())
            audit_rows = self._fetchall(
                """WITH days AS (
                       SELECT cal_date FROM market.trading_calendar
                        WHERE is_trading AND cal_date BETWEEN %s AND %s
                   )
                   SELECT d.cal_date,
                          a.job_id=j.job_id AND a.status='success' AND a.quality_status='ok'
                            AND a.metadata ? 'raw_date_completeness' AS proven,
                          a.job_id<>j.job_id AND (
                              (prior.finished_at, prior.created_at, prior.job_id)
                                > (j.finished_at, j.created_at, j.job_id)
                              OR (a.status='failed' AND prior.created_at>j.created_at)
                          ) AS superseded
                     FROM days d
                     LEFT JOIN market.dataset_date_refresh_audit a
                       ON a.dataset=%s AND a.trade_date=d.cal_date AND a.data_source='tdx_api'
                     JOIN market.ingestion_jobs j ON j.job_id=%s AND j.status='success' AND j.finished_at=%s
                     LEFT JOIN market.ingestion_jobs prior ON prior.job_id=a.job_id
                    ORDER BY d.cal_date""",
                (start_d, end_d, dataset, row["job_id"], row["finished_at"]),
            )
            ranges: List[Tuple[dt.date, dt.date]] = []
            owns_full_range = True
            for audit in audit_rows:
                day = audit["cal_date"]
                superseded = day in owned_days or audit["superseded"]
                owned_days.add(day)
                if superseded:
                    owns_full_range = False
                    continue
                if audit["proven"]:
                    continue
                if ranges and (day - ranges[-1][1]).days == 1:
                    ranges[-1] = (ranges[-1][0], day)
                else:
                    ranges.append((day, day))
            if not ranges:
                continue
            try:
                audit_ready = True
                for first, last in ranges:
                    ready = self._record_refresh_audit_from_table_range(
                        dataset=dataset,
                        job_id=row.get("job_id"),
                        start_date=first,
                        end_date=last,
                        data_source="tdx_api",
                        metadata={"mode": "incremental", "via": "go_init", "audit_reconcile": True,
                                  "go_finished_at": row["finished_at"].isoformat()},
                    )
                    if not ready:
                        audit_ready = False
                    _logger.info(
                        "go audit reconcile: %s %s %s→%s (job %s)",
                        "verified" if ready else "not ready", dataset, first, last, row.get("job_id"),
                    )
                if audit_ready and owns_full_range:
                    # Never clear a newer job's failure with an older completion.
                    self._execute(
                        """UPDATE market.ingestion_schedules SET last_status='success', last_error=NULL,
                                  updated_at=NOW()
                            WHERE enabled=TRUE AND dataset=%s
                              AND EXISTS (
                                  SELECT 1 FROM market.ingestion_jobs j
                                   WHERE j.job_id=%s AND j.status='success' AND j.finished_at=%s
                                     AND j.job_id=(SELECT job_id FROM market.ingestion_jobs
                                                   WHERE summary->>'dataset'=%s
                                                   ORDER BY created_at DESC, job_id DESC LIMIT 1)
                                   FOR SHARE OF j
                              )""",
                        (dataset, row["job_id"], row["finished_at"], dataset),
                    )
            except Exception as exc:  # noqa: BLE001 - one job must not block the sweep.
                _logger.warning(
                    "go audit reconcile failed for %s (job %s): %s",
                    dataset, row.get("job_id"), exc,
                )


    def _schedule_map_for_enabled_datasets(self) -> Dict[str, Dict[str, Any]]:
        active_schedules = self._fetchall(
            "SELECT schedule_id, dataset, mode FROM market.ingestion_schedules WHERE enabled = TRUE"
        )
        return {
            (r["dataset"] or "").strip().lower(): {
                "schedule_id": r["schedule_id"],
                "mode": (r.get("mode") or "incremental").strip().lower(),
            }
            for r in active_schedules
            if (r.get("dataset") or "").strip()
            and not _is_auto_retry_excluded_dataset(str(r.get("dataset")))
        }

    @staticmethod
    def _retry_schedule_dataset(dataset: str, metadata: Any = None) -> str:
        health_dataset = (dataset or "").strip().lower()
        metadata_obj = metadata
        if isinstance(metadata_obj, str):
            try:
                metadata_obj = json.loads(metadata_obj)
            except (TypeError, ValueError):
                metadata_obj = {}
        if isinstance(metadata_obj, dict):
            explicit_owner = str(metadata_obj.get("schedule_dataset") or "").strip().lower()
            if explicit_owner:
                # Integrity repair metadata can name the physical table. Its
                # existing composite schedule still owns collection/retries.
                return _AUTO_RETRY_SCHEDULE_ALIASES.get(explicit_owner, explicit_owner)
        return _AUTO_RETRY_SCHEDULE_ALIASES.get(health_dataset, health_dataset)

    def _reconcile_recovered_final_targets(self) -> List[str]:
        """Refresh existing final targets/alarms using the bounded maintenance sweep."""

        now = _now()
        last_sweep = getattr(self, "_last_final_target_recovery_sweep", None)
        if last_sweep is not None and now - last_sweep < dt.timedelta(minutes=10):
            return []
        self._last_final_target_recovery_sweep = now
        try:
            self._reconcile_recovered_schedule_states()
        except Exception:
            _logger.exception("recovered schedule projection failed; retaining current schedule states")
        candidates = self._fetchall(
            """WITH candidates AS (SELECT DISTINCT ON (t.dataset, target_date)
                      target_id, t.dataset, target_date, t.metadata, t.data_source, target_status,
                      attempt_count, last_error_message AS failure_category,
                      COALESCE(p.validation_status IN ('VALID','NOT_APPLICABLE')
                          AND p.data_revision=p.validated_revision,FALSE) AS recovered_priority,
                      EXISTS (SELECT 1 FROM market.data_alerts e WHERE e.dataset=t.dataset
                          AND NOT e.acknowledged AND e.alert_type='retry_exhausted'
                          AND e.details->>'target_id'=t.target_id) AS alarm_priority
                 FROM market.data_sync_targets AS t
                 LEFT JOIN market.dataset_date_refresh_audit p
                   ON p.dataset=CASE
                       WHEN t.dataset='sw_sector' AND t.data_source='integrity_repair'
                            AND t.metadata->>'integrity_dataset' IN ('sw_index_member','sw_index_classify')
                       THEN t.metadata->>'integrity_dataset'
                       WHEN t.dataset='stock_moneyflow_ts' THEN 'moneyflow_ts'
                       WHEN t.dataset='sw_sector' THEN 'sw_daily' ELSE t.dataset END
                  AND p.trade_date=t.target_date AND p.data_source='canonical_db'
                WHERE (target_status = 'final_blocked'
                    OR ((target_status = 'reconciled' OR (t.dataset='adj_factor'
                         AND t.data_source='integrity_repair' AND t.target_status IN ('pending','retry'))) AND EXISTS (
                        SELECT 1 FROM market.data_alerts AS a
                        WHERE a.dataset=t.dataset AND NOT a.acknowledged
                          AND (t.target_status='reconciled' OR (a.alert_type='retry_exhausted'
                               AND a.details->>'alert_gate'='data_sync_targets_final_state'))
                          AND (a.alert_type IN ('retry_exhausted','retry_pending')
                            OR (a.alert_type='gap' AND a.details->>'retry_result'='pending'
                              AND a.details->>'alert_gate'='data_sync_targets_final_state'))
                          AND a.details->>'target_id'=t.target_id)))
                  AND t.data_source IN ('readiness_gate','tushare','integrity_repair')
                  AND NOT (t.dataset='adj_factor' AND t.data_source='integrity_repair'
                      AND COALESCE(p.metadata#>>'{validation,reason}',t.last_error_message,'')='adj_factor_history_evidence_pending'
                      AND NOT EXISTS (SELECT 1 FROM market.data_alerts e WHERE e.dataset=t.dataset
                          AND NOT e.acknowledged AND e.details->>'target_id'=t.target_id)
                      AND NOT COALESCE(p.validation_status IN ('VALID','NOT_APPLICABLE')
                          AND p.data_revision=p.validated_revision,FALSE))
                  AND (t.last_error_message IS DISTINCT FROM 'sw_reference_historical_evidence_pending'
                       OR COALESCE(p.validation_status='VALID' AND p.data_revision=p.validated_revision,FALSE))
                  AND target_date IS NOT NULL
                ORDER BY t.dataset, target_date DESC, t.updated_at DESC)
                SELECT * FROM candidates
                ORDER BY recovered_priority DESC,alarm_priority DESC,
                         ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY recovered_priority DESC,
                             alarm_priority DESC,target_date DESC),
                         target_date DESC,dataset
                LIMIT 100"""
        )
        reconciled: List[str] = []
        for target in candidates:
            dataset = str(target.get("dataset") or "").strip().lower()
            target_id = str(target.get("target_id") or "").strip()
            target_date = self._coerce_target_date(target.get("target_date"))
            if not dataset or not target_id or target_date is None:
                continue
            try:
                reference = sw_reference_retry_dataset(
                    dataset, target.get("data_source"), target.get("metadata"),
                )
                if reference:
                    self._settle_sw_reference_retry(
                        repo=DataSyncTargetRepository(), target_id=target_id, reference=reference, day=target_date, now=now,
                    )
                    continue
                if (target.get("data_source", "readiness_gate") != "readiness_gate"
                        or dataset in {"bak_basic", "cyq_perf"}):
                    self._flush_final_data_sync_alerts([target])
                    continue  # no refetch or assumed success for a final provider target
                readiness = self._check_dataset_recovered(dataset, target_date)
            except Exception as exc:  # noqa: BLE001 - one dataset must not block the sweep.
                _logger.warning("final target recovery precheck failed for %s/%s: %s", dataset, target_date, exc)
                continue
            if readiness is None or getattr(readiness, "status", None) != "ok":
                # Deadline upgrades the alert, not an eternal end to provider
                # catch-up. Reopen only reviewed late-publication families.
                if dataset in LATE_PUBLICATION_TAIL_DAYS:
                    DataSyncTargetRepository().mark_retry(target_id,
                        retry_after=now+dt.timedelta(hours=6), reason="late_publication_followup",
                        context={"deadline_alerted": True, "integrity_repair": True})
                continue
            self._reconcile_recovered_target_state(
                dataset=dataset,
                target_id=target_id,
                target_date=target_date,
                trigger_source="data_sync_target_final_recovery_sweep",
                finished_at=now,
                context={"precheck": "historical_target_already_recovered"},
            )
            reconciled.append(target_id)
        return reconciled

    def _reconcile_recovered_schedule_states(self) -> None:
        """Converge old schedule cards even if their recovery targets are done.

        Reuse the ten-minute maintenance sweep and current dated verdicts only;
        never refetch facts, rewrite failed jobs or clear a newer schedule error.
        """
        from ..services.data_integrity.catalog import ALIASES, RULE_VERSION, SCOPE_VERSION
        from ..services.data_integrity.contracts import DENSE_TRADED_BASIS, DENSE_TRADED_DATASETS
        self._execute("""WITH recovered AS (
            SELECT s.schedule_id
            FROM market.ingestion_schedules AS s
            JOIN market.dataset_date_refresh_audit AS p
              ON p.dataset=COALESCE(%s::jsonb->>s.dataset,s.dataset)
             AND p.trade_date=(s.last_run_at AT TIME ZONE 'Asia/Shanghai')::date
             AND p.data_source='canonical_db'
            WHERE s.enabled=TRUE AND s.mode='incremental' AND s.last_status IN ('failed','delayed')
              AND p.data_revision>=0 AND p.data_revision=p.validated_revision AND p.validation_status='VALID'
              AND NULLIF(BTRIM(p.validation_id),'') IS NOT NULL
              AND p.scope_version=%s AND p.rule_version=%s
              AND (p.dataset<>ALL(%s::text[]) OR p.metadata->'validation'->'checks'->>'coverage_basis'=%s)
              AND p.refreshed_at>=s.last_run_at
              AND NOT EXISTS (
                  SELECT 1 FROM market.ingestion_jobs AS j
                  WHERE j.status IN ('failed','timeout')
                    AND j.created_at>=(p.trade_date::timestamp AT TIME ZONE 'Asia/Shanghai')
                    AND j.finished_at>p.refreshed_at
                    AND j.summary->>'dataset' IN (s.dataset,p.dataset)
                    AND (j.summary->>'target_date'=p.trade_date::text
                         OR (j.summary->>'target_date' IS NULL
                             AND (j.created_at AT TIME ZONE 'Asia/Shanghai')::date=p.trade_date)))
            ORDER BY s.last_run_at DESC,s.schedule_id LIMIT 100
            FOR UPDATE OF s,p SKIP LOCKED)
            UPDATE market.ingestion_schedules AS s
            SET last_status='success',last_error=NULL,updated_at=clock_timestamp()
            FROM recovered WHERE s.schedule_id=recovered.schedule_id""",
            (pgx.Json(ALIASES), SCOPE_VERSION, RULE_VERSION, sorted(DENSE_TRADED_DATASETS), DENSE_TRADED_BASIS))

    def _defer_obsolete_integrity_fetch(self, target: Dict[str, Any]) -> bool:
        """Revalidate obsolete alarms; never refetch unsupported stock gaps.

        Only integrity-generated repair targets qualify. Genuine supported
        missing facts and normal scheduled/manual collections are unchanged.
        """
        if target.get("data_source") != "integrity_repair":
            return False
        from backend.services.data_integrity.catalog import canonical_dataset
        from backend.services.data_integrity.repository import enqueue_validation
        from backend.services.data_integrity.stock_scope import is_excluded_stock_code
        dataset = canonical_dataset(str(target.get("dataset") or ""))
        day = self._coerce_target_date(target.get("target_date"))
        if day is None:
            return False
        records = self._fetchall("""SELECT validation_status,metadata->'validation' AS validation
            FROM market.dataset_date_refresh_audit WHERE dataset=%s AND trade_date=%s
            AND data_source='canonical_db'""", (dataset, day))
        if not records:
            return False
        verdict = records[0].get("validation") or {}
        gaps = [g for g in verdict.get("gaps", []) if g.get("classification") != "LEGAL_NA"]
        unsupported_only = (records[0].get("validation_status") == "INCOMPLETE" and bool(gaps)
            and all(g.get("classification") in {"MISSING", "INVALID"} and g.get("symbols")
                    and all(is_excluded_stock_code(code) for code in g["symbols"]) for g in gaps))
        dense_receipt_only = (dataset in {"cyq_perf", "bak_basic"}
            and records[0].get("validation_status") == "UNVERIFIED"
            and verdict.get("reason") in {"complete_source_scan_not_bound_to_revision", "row_count_seed_is_not_a_complete_source_scan"})
        if dataset in {"bak_basic", "cyq_perf"} and records[0].get("validation_status") == "INCOMPLETE":
            # Optional selection panels need not be repeatedly fetched during
            # confirmed delisting consolidation. Do NOT remove these securities
            # from the fact denominator, change their verdict, or hide quotes.
            counts = verdict.get("counts") or []
            missing = {str(code).strip() for gap in gaps for code in gap.get("symbols", [])}
            closed = (len(counts) == 1 and bool(missing)
                and all(g.get("classification") == "MISSING" for g in gaps)
                and counts[0].get("missing") == len(missing)
                and counts[0].get("invalid") == 0 and counts[0].get("unverified") == 0
                and all(type(counts[0].get(key)) is int for key in ("expected", "valid", "legal_na"))
                and counts[0]["expected"] == counts[0]["valid"] + counts[0]["legal_na"] + len(missing))
            if closed:
                events = self._fetchall("""SELECT DISTINCT ts_code FROM market.stock_st_events
                    WHERE ts_code=ANY(%s::text[]) AND st_type='退市整理期'
                      AND pub_date<=%s AND imp_date<=%s""", (sorted(missing), day, day))
                if missing <= {str(row["ts_code"]).strip() for row in events}:
                    DataSyncTargetRepository().mark_retry(str(target["target_id"]),
                        retry_after=_now() + dt.timedelta(days=1),
                        reason="delisting_panel_optional_fetch_deferred",
                        context={"source_gap_preserved": True, "missing_symbols": sorted(missing)})
                    return True
        if not (unsupported_only or dense_receipt_only):
            return False
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            enqueue_validation(conn, dataset, day)
        return True

    def _historical_event_retry(self, target: Dict[str, Any]) -> bool:
        """A fact-date daily deadline is not the lifetime of a new backfill.

        The creation date also recognizes durable pre-fix targets. Explicit
        request deadlines are never silently extended by this inference.
        """
        from backend.services.tushare_event_inputs import EVENT_DATASETS
        if target.get("dataset") not in EVENT_DATASETS or target.get("required_before") is not None:
            return False
        day = self._coerce_target_date(target.get("target_date"))
        created = self._coerce_target_datetime(target.get("created_at"))
        return bool(day and ((target.get("metadata") or {}).get("retry_intent") == "historical_event_backfill"
            or (created and day < created.astimezone(_CN_TZ).date())))

    def _defer_completed_event_fetch(self, target: Dict[str, Any]) -> bool:
        """Source success queues the fenced validator, never a fabricated VALID."""
        from backend.services.tushare_event_inputs import EVENT_DATASETS
        from backend.services.data_integrity.repository import enqueue_validation
        dataset, source = target.get("dataset"), target.get("data_source")
        day = self._coerce_target_date(target.get("target_date"))
        if dataset not in EVENT_DATASETS or source not in {"tushare", "integrity_repair"} or day is None:
            return False
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            with conn.cursor(cursor_factory=pgx.RealDictCursor) as cur:
                cur.execute("""SELECT p.data_revision,p.validation_status,s.status,s.metadata
                    FROM market.dataset_date_refresh_audit p
                    JOIN market.dataset_date_refresh_audit s ON s.dataset=p.dataset
                      AND s.trade_date=p.trade_date AND s.data_source='tushare'
                    WHERE p.dataset=%s AND p.trade_date=%s AND p.data_source='canonical_db'
                    FOR UPDATE OF p""", (dataset, day))
                row = cur.fetchone()
            metadata = (row or {}).get("metadata") or {}
            scan = metadata.get("event_scan") or {}
            if (not row or row["validation_status"] != "UNVERIFIED" or row["status"] != "success"
                    or scan.get("complete") is not True or scan.get("schema_version") != "tushare_event_scan_v1"
                    or metadata.get("integrity_observed_revision") != row["data_revision"]):
                return False
            enqueue_validation(conn, dataset, day)
        DataSyncTargetRepository().mark_retry(str(target["target_id"]),
            retry_after=_now() + dt.timedelta(minutes=30),
            reason="event_source_complete_validation_pending",
            context={"source_query_complete": True, "physical_validation_pending": True})
        return True

    def _settle_sw_reference_retry(self, *, repo, target_id, reference, day, now) -> bool:
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            return repo.settle_sw_reference_retry(
                conn, target_id=target_id, reference=reference, day=day, today=now.astimezone(_CN_TZ).date(),
            )

    def _active_auto_retry_jobs(self) -> Dict[str, List[str]]:
        """Keep in-flight retries separate from today's latest job, including across midnight."""
        rows = self._fetchall("""
            SELECT job_id::text AS job_id, lower(summary->>'dataset') AS dataset
              FROM market.ingestion_jobs
             WHERE status IN ('queued', 'pending', 'running') AND finished_at IS NULL
               AND summary->>'triggered_by' = 'auto_retry'
               AND (summary->>'via' = 'go_init'
                    OR COALESCE(started_at, created_at) >= NOW() - (%s || ' minutes')::interval)
             ORDER BY created_at DESC, job_id DESC
        """, (str(_ACTIVE_JOB_LEASE_MINUTES),))
        active: Dict[str, List[str]] = {}
        for row in rows:
            dataset = (row["dataset"] or "").strip()
            if dataset and not _is_auto_retry_excluded_dataset(dataset):
                active.setdefault(dataset, []).append(str(row["job_id"]))
        return active

    def _block_expired_retry_target(
        self, repo: DataSyncTargetRepository, record: DataSyncAttemptRecord, schedule_dataset: str,
        *, reason: str, metadata: Dict[str, Any], snapshot: Dict[str, Any] | None = None,
    ) -> bool:
        target_id = record.target_id
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            current = repo.lock_retry_target(conn, target_id)
            if current is None or self._retry_schedule_dataset(current["dataset"], current["metadata"]) != schedule_dataset:
                return False
            if snapshot is not None and (
                current["target_key_sha256"] != snapshot["target_key_sha256"]
                or current["updated_at"] != snapshot["updated_at"]
                or (current["next_retry_at"] is not None and current["next_retry_at"] > record.finished_at)
            ):
                return False
            if repo.has_active_retry_job(
                conn, target_id=target_id, dataset=schedule_dataset, lease_minutes=_ACTIVE_JOB_LEASE_MINUTES,
            ):
                return False
            repo.mark_final_blocked(target_id, reason=reason, context=metadata, conn=conn)
            repo.record_attempt(record, conn=conn)
        return True

    def _reconcile_due_data_sync_targets(
        self, schedule_map: Optional[Dict[str, Dict[str, Any]]] = None, *,
        active_retries: Optional[Dict[str, List[str]]] = None,
    ) -> list[str]:
        """Resume persisted retry targets that survived scheduler restart."""

        repo = DataSyncTargetRepository()
        try:
            due_targets = repo.list_fillable_targets(
                limit=100, exclude_operation="VALIDATE_ONLY", latest_per_dataset=True,
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("target retry: due-target scan skipped: %s", exc)
            return []
        if not due_targets:
            return []
        if schedule_map is None:
            schedule_map = self._schedule_map_for_enabled_datasets()
        # The independent timer may run after the parent timed out. Take one
        # snapshot for the batch before considering readiness or a deadline.
        if active_retries is None and any(
            (target.get("target_scope") or {}).get("stage") == "auto_retry" for target in due_targets
        ):
            active_retries = self._active_auto_retry_jobs()
        submitted: list[str] = []
        seen: Set[str] = set()
        now = _now()
        for target in due_targets:
            if (target.get("target_scope") or {}).get("operation") == "VALIDATE_ONLY":
                continue  # canonical validation has its own fenced claim, not a fetch job
            health_dataset = str(target.get("dataset") or "").strip().lower()
            schedule_dataset = self._retry_schedule_dataset(health_dataset, target.get("metadata"))
            if (
                not health_dataset
                or not schedule_dataset
                or _is_auto_retry_excluded_dataset(schedule_dataset)
            ):
                continue
            target_id = str(target.get("target_id") or "").strip()
            target_date = self._coerce_target_date(target.get("target_date"))
            if active_retries and schedule_dataset in active_retries:
                continue
            reference = sw_reference_retry_dataset(
                health_dataset, target.get("data_source"), target.get("metadata"),
            )
            try:
                # Settle reference targets even if another target already owns the next fetch.
                if reference and target_date is not None and self._settle_sw_reference_retry(
                    repo=repo, target_id=target_id, reference=reference, day=target_date, now=now,
                ):
                    continue
                if schedule_dataset in seen:
                    continue
                seen.add(schedule_dataset)
                if self._defer_completed_event_fetch(target) or self._defer_obsolete_integrity_fetch(target):
                    continue
            except Exception as exc:
                _logger.warning("integrity repair revalidation failed for %s/%s: %s", health_dataset, target_date, exc)
                continue

            sched = schedule_map.get(schedule_dataset)
            retry_mode = (sched or {}).get("mode") or "incremental"
            try:
                readiness = None if reference else self._check_dataset_recovered(health_dataset, target_date)
            except Exception as exc:  # noqa: BLE001
                readiness = None
                _logger.warning("target retry: precheck failed for %s/%s: %s", health_dataset, target_date, exc)
            if readiness is not None and getattr(readiness, "status", None) == "ok":
                metadata = {
                    "precheck": "already_recovered",
                    "expected_date": target_date.isoformat() if target_date else None,
                }
                self._reconcile_recovered_target_state(
                    dataset=health_dataset,
                    target_id=target_id,
                    target_date=target_date,
                    trigger_source="data_sync_target_precheck",
                    finished_at=now,
                    context=metadata,
                )
                continue

            required_before = self._coerce_target_datetime(target.get("required_before"))
            if required_before is None:
                required_before = self._final_deadline_for_target(schedule_dataset, target_date)
            continued_upstream_retry = (health_dataset in LATE_PUBLICATION_TAIL_DAYS
                or target.get("data_source") == "integrity_repair" or self._historical_event_retry(target))
            if required_before is not None and now >= required_before and not continued_upstream_retry:
                failure_category = str(
                    getattr(readiness, "failure_category", None) or "target_deadline_expired"
                )
                metadata = {
                    "precheck": "deadline_expired",
                    "expected_date": target_date.isoformat() if target_date else None,
                    "failure_category": failure_category,
                }
                record = DataSyncAttemptRecord(
                    target_id=target_id, status="final_blocked", trigger_source="data_sync_target_precheck",
                    finished_at=now, error_message=failure_category, context_json=metadata,
                )
                if not self._block_expired_retry_target(repo, record, schedule_dataset, reason=failure_category,
                                                        metadata=metadata, snapshot=target):
                    continue
                self._flush_final_data_sync_alerts(
                    [
                        {
                            "target_id": target_id,
                            "dataset": health_dataset,
                            "target_date": target_date,
                            "target_status": "final_blocked",
                            "failure_category": failure_category,
                            "required_before": required_before,
                            "metadata": metadata,
                        }
                    ]
                )
                continue

            if not sched:
                retry_after = now + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES)
                metadata = {
                    "precheck": "schedule_owner_missing",
                    "health_dataset": health_dataset,
                    "schedule_dataset": schedule_dataset,
                }
                repo.mark_retry(
                    target_id,
                    retry_after=retry_after,
                    reason="schedule_owner_missing",
                    context=metadata,
                )
                repo.record_attempt(
                    DataSyncAttemptRecord(
                        target_id=target_id,
                        status="retry",
                        trigger_source="data_sync_target_precheck",
                        finished_at=now,
                        error_message="schedule_owner_missing",
                        retry_after=retry_after,
                        context_json=metadata,
                    )
                )
                continue

            needs_publication_clock = not continued_upstream_retry or schedule_dataset in _GO_INCREMENTAL_DATASETS
            if needs_publication_clock and not self._target_retry_window_open(schedule_dataset, target_date=target_date, now=now):
                continue
            if self._recent_dataset_submission_exists(schedule_dataset, retry_mode):
                continue
            try:
                if health_dataset == "adj_factor" and target.get("data_source") == "integrity_repair":
                    if not self._scope_adj_factor_repair(target):
                        continue
                claimed = repo.claim_fillable_target(
                    target_id,
                    due_at=now,
                    claimed_until=now + dt.timedelta(minutes=_AUTO_RETRY_LEASE_MINUTES),
                )
                if not claimed:
                    continue
                job_id = self._enqueue_target_retry(
                    target=target,
                    schedule=sched,
                    retry_mode=retry_mode,
                    triggered_by="data_sync_target_due",
                    attempt=int(target.get("attempt_count") or 0) + 1,
                    execution_dataset=schedule_dataset,
                )
                if job_id is None:
                    repo.mark_retry(
                        target_id,
                        retry_after=now + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES),
                        reason="duplicate_running",
                        context={"precheck": "duplicate_running"},
                    )
                    continue
                submitted.append(schedule_dataset)
            except Exception as exc:  # noqa: BLE001
                _logger.warning("target retry: submit failed for %s: %s", schedule_dataset, exc)
        return submitted

    def _scope_adj_factor_repair(self, target: Dict[str, Any]) -> bool:
        """A dated gap repair must not launch the scheduled whole-market audit.

        Reuse the current exact partition verdict and indexed named-code lookups,
        then run the existing safe history reconciler only for its named gaps.
        Unproven/obsolete verdicts go back to validation, never to a full scan.
        """
        day = self._coerce_target_date(target.get("target_date"))
        if day is None:
            return False
        records = self._fetchall("""SELECT data_revision,validated_revision,validation_status,validation_id,
            metadata->'validation' AS validation FROM market.dataset_date_refresh_audit
            WHERE dataset='adj_factor' AND trade_date=%s AND data_source='canonical_db'""", (day,))
        row = records[0] if records else {}
        verdict = row.get("validation") or {}
        current = row.get("data_revision") is not None and row["data_revision"] == row.get("validated_revision")
        historical = (_now().astimezone(_CN_TZ).date() - day).days >= 7
        gaps = verdict.get("gaps") or []
        actionable = {"MISSING", "INVALID", "HISTORY_CONFLICT"}
        from ..services.data_integrity.stock_scope import is_supported_stock_code
        symbols = sorted({str(code).strip() for gap in gaps if gap.get("classification") in actionable
                          for code in gap.get("symbols", []) if is_supported_stock_code(str(code).strip())})
        validation_key = {"adj_factor_validation_id": row.get("validation_id")}
        if current and verdict.get("reason") == "adj_factor_history_evidence_pending":
            DataSyncTargetRepository().park_adj_factor_repair(str(target["target_id"]),
                reason="adj_factor_history_evidence_pending", validation_id=row.get("validation_id"))
            return False
        if (row.get("validation_status") == "INCOMPLETE" and current and symbols
                and all(gap.get("classification") in actionable | {"UNVERIFIED"} for gap in gaps)):
            from ..data_service.security_source_identity import load_default_security_source_identity_manifest
            authority = load_default_security_source_identity_manifest()
            quote_codes = [authority.resolve(code, day, "market.kline_daily_raw").source_ts_code for code in symbols]
            observed = self._fetchall("""WITH requested AS (
                SELECT code, quote_code, %s::date AS day
                FROM unnest(%s::character(9)[], %s::character(9)[]) AS code_pairs(code, quote_code)
            )
            SELECT r.code AS ts_code,
                (b.list_date<=r.day AND (b.delist_date IS NULL OR b.delist_date>r.day))
                OR EXISTS (SELECT 1 FROM market.adj_factor f
                    WHERE f.ts_code=r.code::text AND f.trade_date<=r.day)
                OR EXISTS (SELECT 1 FROM market.kline_daily_raw p
                    WHERE p.ts_code=r.code AND p.trade_date<=r.day
                      AND (p.volume_hand>0 OR p.amount_li>0)) AS collectable,
                b.list_status='D' AND b.delist_date<=r.day
                AND NOT EXISTS (SELECT 1 FROM market.kline_daily_raw p
                    WHERE p.ts_code IN (r.code,r.quote_code) AND p.trade_date=r.day
                      AND (p.volume_hand>0 OR p.volume_shares>0 OR p.amount_li>0)) AS retired_on_date,
                EXISTS (SELECT 1 FROM market.kline_daily_raw p WHERE p.ts_code IN (r.code,r.quote_code)
                    AND p.trade_date=r.day AND p.adjust_type='none' AND p.close_li>0
                    AND (p.volume_hand>0 OR p.volume_shares>0)) AS traded_on_date
            FROM requested r LEFT JOIN market.stock_basic b ON b.ts_code=r.code""",
                (day, symbols, quote_codes))
            retired = {str(item["ts_code"]).strip() for item in observed if item["retired_on_date"]}
            available = {str(item["ts_code"]).strip() for item in observed if item["collectable"]} - retired
            missing = sorted(set(symbols) - available - retired)
            symbols = sorted(set(symbols) & available)
            if historical and "adj_factor_raw_revision" not in (verdict.get("checks") or {}):
                # A legacy verdict did not separate physical absence from dated
                # applicability. Retain existing INVALID/HISTORY_CONFLICT keys.
                non_missing = {str(code).strip() for gap in gaps if gap.get("classification") != "MISSING"
                               for code in gap.get("symbols", [])}
                traded = {str(item["ts_code"]).strip() for item in observed if item.get("traded_on_date")}
                unknown = (set(symbols) | set(missing)) - traded - non_missing
                symbols = [code for code in symbols if code not in unknown]
                if unknown and not symbols:
                    from ..services.data_integrity.repository import enqueue_validation
                    with get_conn(autocommit=False, manage_transaction=True) as conn:
                        enqueue_validation(conn, "adj_factor", day, source_completed=True)
                    DataSyncTargetRepository().park_adj_factor_repair(str(target["target_id"]),
                        reason="adj_factor_history_evidence_pending", validation_id=row.get("validation_id"))
                    return False
            if not symbols and missing:
                DataSyncTargetRepository().mark_retry(str(target["target_id"]),
                    retry_after=_now() + dt.timedelta(days=1),
                    reason="factor_repair_local_history_unavailable",
                    context={"source_gap_preserved": True, "missing_symbols": missing})
                return False
            if symbols:
                target["metadata"] = {**(target.get("metadata") or {}),
                    **validation_key, "history_reconcile_symbols": symbols, "history_unavailable_symbols": missing}
                return True
            # A retired-only gap needs a fresh canonical verdict, not a fetch.
        from ..services.data_integrity.repository import enqueue_validation
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            enqueue_validation(conn, "adj_factor", day)
        DataSyncTargetRepository().mark_retry(str(target["target_id"]),
            retry_after=_now() + dt.timedelta(hours=6), reason="factor_repair_requires_dated_gap_validation")
        return False

    @staticmethod
    def _coerce_target_date(value: Any) -> Optional[dt.date]:
        if isinstance(value, dt.datetime):
            return value.date()
        if isinstance(value, dt.date):
            return value
        if value:
            try:
                return dt.date.fromisoformat(str(value))
            except ValueError:
                return None
        return None

    @staticmethod
    def _coerce_target_datetime(value: Any) -> Optional[dt.datetime]:
        if isinstance(value, dt.datetime):
            parsed = value
        elif value:
            try:
                parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            except ValueError:
                return None
        else:
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=dt.timezone.utc)
        return parsed.astimezone(dt.timezone.utc)

    def _target_retry_window_open(
        self,
        dataset: str,
        *,
        target_date: Optional[dt.date] = None,
        now: Optional[dt.datetime] = None,
    ) -> bool:
        dataset_key = (dataset or "").strip().lower()
        current = now or _now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=dt.timezone.utc)
        if dataset_key in _GO_INCREMENTAL_DATASETS and target_date is not None:
            # Share the collector's existing complete-day clock. An integrity
            # repair may bypass retry deadlines, never the publication boundary;
            # completed historical targets remain eligible during the daytime.
            completed = self._latest_completed_trading_day(now=current)
            return completed is not None and target_date <= completed
        if target_date is not None and dataset_key in _AVAILABILITY_LAG_TRADING_DAYS:
            try:
                availability_date = self._availability_date_for_target(dataset_key, target_date)
            except Exception as exc:  # noqa: BLE001
                _logger.warning("target retry: availability window unavailable for %s/%s: %s", dataset_key, target_date, exc)
                return False
            ready_at = _AVAILABILITY_READY_AT[dataset_key]
            ready_datetime = dt.datetime.combine(availability_date, ready_at, tzinfo=_CN_TZ)
            return current.astimezone(_CN_TZ) >= ready_datetime
        ready_at = _POST_CLOSE_RETRY_READY_AT.get(dataset_key)
        if ready_at is None:
            return True
        return current.astimezone(_CN_TZ).time() >= ready_at

    def _update_jobs(
        self, testing_rows: Iterable[Dict[str, Any]], ingestion_rows: Iterable[Dict[str, Any]]
    ) -> None:
        with self._lock:
            seen: set[str] = set()
            for row in testing_rows:
                schedule_id = str(row["schedule_id"])
                snapshot = _json_dump({"frequency": row["frequency"], "options": row.get("options")})
                seen.add(schedule_id)
                if self._job_snapshots.get(schedule_id) == snapshot:
                    continue
                self._cancel_job(schedule_id)
                job = self._register_testing_job(row)
                if job:
                    self._jobs[schedule_id] = job
                    self._job_snapshots[schedule_id] = snapshot
                    self._update_testing_schedule(schedule_id, next_run=_coerce_datetime(job.next_run))
            for row in ingestion_rows:
                schedule_id = str(row["schedule_id"])
                snapshot = _json_dump(
                    {
                        "frequency": row["frequency"],
                        "options": row.get("options"),
                        "dataset": row.get("dataset"),
                        "mode": row.get("mode"),
                    }
                )
                seen.add(schedule_id)
                if self._job_snapshots.get(schedule_id) == snapshot:
                    continue
                self._cancel_job(schedule_id)
                job = self._register_ingestion_job(row)
                if job:
                    self._jobs[schedule_id] = job
                    self._job_snapshots[schedule_id] = snapshot
                    self._update_ingestion_schedule(schedule_id, next_run=_coerce_datetime(job.next_run))
            # cancel removed items
            for schedule_id in list(self._jobs.keys()):
                if schedule_id not in seen:
                    self._cancel_job(schedule_id)
                    self._job_snapshots.pop(schedule_id, None)

    def _cancel_job(self, schedule_id: str) -> None:
        job = self._jobs.pop(schedule_id, None)
        self._published_next_runs.pop(schedule_id, None)
        self._next_run_retry_at.pop(schedule_id, None)
        if job:
            try:
                self._scheduler.cancel_job(job)
            except schedule.ScheduleError:
                pass

    # ------------------------------------------------------------------
    def _register_testing_job(self, row: Dict[str, Any]) -> Optional[schedule.Job]:
        options = _parse_options(row.get("options"))
        job = _build_frequency_job(self._scheduler, row.get("frequency", ""), options)
        if not job:
            return None
        schedule_id = str(row["schedule_id"])
        job.do(self._scheduled_testing_run, schedule_id, options).tag(f"testing:{schedule_id}")
        return job

    def _register_ingestion_job(self, row: Dict[str, Any]) -> Optional[schedule.Job]:
        options = _parse_options(row.get("options"))
        job = _build_frequency_job(self._scheduler, row.get("frequency", ""), options)
        if not job:
            return None
        schedule_id = str(row["schedule_id"])
        dataset = row.get("dataset")
        mode = row.get("mode")
        frequency = row.get("frequency", "")
        job.do(self._scheduled_ingestion_run, schedule_id, dataset, mode, options, frequency).tag(
            f"ingestion:{schedule_id}"
        )
        return job

    # ------------------------------------------------------------------
    # manual triggers
    def run_testing_now(self, triggered_by: str = "manual", options: Optional[Dict[str, Any]] = None) -> uuid.UUID:
        schedule_id = None
        return self._submit_testing(schedule_id, triggered_by, options or {})

    def run_testing_for_schedule(self, schedule_id: uuid.UUID, triggered_by: str = "manual") -> uuid.UUID:
        sched_id = str(schedule_id)
        run_id = self._submit_testing(sched_id, triggered_by, {})
        # Manual submissions do not change cadence. A concurrent scheduled
        # callback may still have the expired timestamp in memory.
        self._update_testing_schedule(sched_id, last_status="queued")
        return run_id

    def run_ingestion_now(
        self,
        dataset: str,
        mode: str,
        triggered_by: str = "manual",
        options: Optional[Dict[str, Any]] = None,
    ) -> uuid.UUID:
        schedule_id = None
        return self._submit_ingestion(schedule_id, dataset, mode, triggered_by, options or {})

    def run_ingestion_for_schedule(
        self,
        schedule_id: uuid.UUID,
        dataset: str,
        mode: str,
        triggered_by: str = "manual",
    ) -> uuid.UUID:
        sched_id = str(schedule_id)
        # Load schedule options from DB so that workers / other settings are applied
        rows = self._fetchall(
            "SELECT options FROM market.ingestion_schedules WHERE schedule_id=%s",
            (schedule_id,),
        )
        options: Dict[str, Any] = {}
        if rows:
            raw = rows[0].get("options")
            if raw:
                try:
                    options = json.loads(raw) if isinstance(raw, str) else dict(raw)
                except Exception as exc:  # noqa: BLE001
                    _logger.warning("run_ingestion_for_schedule: failed to parse options JSON for schedule %s: %s", schedule_id, exc)
                    options = {}
        try:
            run_id = self._submit_ingestion(sched_id, dataset, mode, triggered_by, options)
        except Exception as exc:
            self._update_ingestion_schedule(
                sched_id,
                last_status="failed",
                last_error=str(exc),
            )
            raise
        self._update_ingestion_schedule(sched_id, last_status="queued")
        return run_id


    # ------------------------------------------------------------------
    # internal submitters
    def _scheduled_testing_run(self, schedule_id: str, options: Dict[str, Any]) -> None:
        if self._tracker.is_running(f"testing:{schedule_id}"):
            return
        self._submit_testing(schedule_id, "schedule", options)
        if schedule_id:
            self._update_testing_schedule(
                schedule_id,
                last_run=_now(),
                last_status="queued",
            )

    # ------------------------------------------------------------------
    # auto-range & trading-day helpers for scheduled runs
    def _trading_calendar_service(self) -> TradingCalendarStatusService:
        return TradingCalendarStatusService()

    def _is_trading_day(self, d: dt.date) -> bool:
        """Check if *d* is a trading day via the canonical calendar service."""
        return self._trading_calendar_service().is_trading_day(d)

    def _latest_trading_day(self, as_of_date: Optional[dt.date] = None) -> Optional[dt.date]:
        return self._trading_calendar_service().latest_trading_day_on_or_before(as_of_date or dt.date.today())

    def _latest_completed_trading_day(
        self,
        now: Optional[dt.datetime] = None,
    ) -> Optional[dt.date]:
        """Return the latest day whose post-close datasets may be complete."""
        current = now or _now()
        if current.tzinfo is None:
            current = current.replace(tzinfo=_CN_TZ)
        current_cn = current.astimezone(_CN_TZ)
        anchor_date = current_cn.date()
        if current_cn.time() < _DAILY_DATA_COMPLETION_READY_AT:
            anchor_date -= dt.timedelta(days=1)
        return self._latest_trading_day(anchor_date)

    def _next_trading_day(self, anchor_date: dt.date, *, inclusive: bool = False) -> dt.date:
        return self._trading_calendar_service().next_trading_day(anchor_date, inclusive=inclusive)

    def _availability_adjusted_target_date(
        self,
        dataset: str,
        expected_date: Optional[dt.date],
    ) -> Optional[dt.date]:
        if expected_date is None:
            return None
        return publication_target_date(
            (dataset or "").strip().lower(), expected_date, _now().astimezone(_CN_TZ),
            lambda day: self._latest_trading_day(day - dt.timedelta(days=1)),
        )

    def _availability_date_for_target(self, dataset: str, target_date: dt.date) -> dt.date:
        availability_date = target_date
        lag_days = _AVAILABILITY_LAG_TRADING_DAYS.get((dataset or "").strip().lower(), 0)
        for _ in range(lag_days):
            availability_date = self._next_trading_day(availability_date)
        return availability_date

    def _minute_replay_start(self) -> dt.date:
        """Locate committed recent facts, not a completeness watermark.

        Use the time index with chunk-prunable bounds, never full-history MAX.
        Legacy success audits may predate whole-population/bar checks, so they
        cannot justify advancing past this day. Existing repair targets retain
        responsibility for holes before it; exact requested windows bypass it.
        """
        rows = self._fetchall(
            """SELECT (trade_time AT TIME ZONE 'Asia/Shanghai')::date AS mx
                 FROM market.kline_minute_raw
                WHERE trade_time >= CURRENT_DATE - INTERVAL '45 days' AND freq='1m'
                ORDER BY trade_time DESC LIMIT 1"""
        )
        value = rows[0].get("mx") if rows else None
        if value is None:
            raise RuntimeError("TDX incremental has no recent cursor; specify an exact date window")
        return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value))

    def _minute_incremental_start(self, latest_date: dt.date) -> dt.date:
        """Skip only a closed day with a complete, committed target-table audit.

        The physical maximum alone remains a replay cursor. Legacy successes,
        partial audits and a newer failure cannot justify skipping that day.
        Explicit user/repair windows do not call this automatic cursor.
        """
        observed = self._minute_replay_start()
        if observed > latest_date:
            raise RuntimeError("TDX source maximum date is beyond latest trading date")
        rows = self._fetchall(
            """SELECT status, quality_status, row_count, data_max_at, metadata
                 FROM market.dataset_date_refresh_audit
                WHERE dataset='kline_minute_raw' AND trade_date=%s
                ORDER BY refreshed_at DESC LIMIT 1""",
            (observed,),
        )
        if not rows:
            return observed
        row = rows[0]
        metadata = row.get("metadata")
        if not isinstance(metadata, dict):
            return observed
        completeness = metadata.get("raw_date_completeness")
        maximum = row.get("data_max_at")
        if not isinstance(completeness, dict) or not isinstance(maximum, dt.datetime):
            return observed
        expected = completeness.get("expected_symbols")
        if (row.get("status") != "success" or row.get("quality_status") != "ok"
                or metadata.get("audit_from_target_table") is not True
                or metadata.get("table") != "market.kline_minute_raw"
                or type(expected) is not int or expected <= 0
                or completeness.get("incomplete_symbols") != 0
                or row.get("row_count") != expected * 240):
            return observed
        local_maximum = (maximum.replace(tzinfo=_CN_TZ) if maximum.tzinfo is None
                         else maximum.astimezone(_CN_TZ))
        if local_maximum.date() != observed or local_maximum.time() != dt.time(15):
            return observed
        return self._next_trading_day(observed)

    def _compute_auto_range(self, dataset: str) -> Tuple[Optional[dt.date], Optional[dt.date]]:
        """Return (start_date, end_date) for incremental catch-up.

        By default, datasets advance by trading day. Event datasets can opt in
        to calendar-day progression with
        data_stats_config.extra_info.date_sequence = 'calendar'.
        """
        cfg_rows = self._fetchall(
            """
            SELECT table_name, date_column, extra_info
              FROM market.data_stats_config
             WHERE data_kind = %s AND enabled
            """,
            (dataset,),
        )
        if not cfg_rows:
            return None, None
        table_name = str(cfg_rows[0].get("table_name") or "").strip()
        date_column = str(cfg_rows[0].get("date_column") or "trade_date").strip()
        extra_info = cfg_rows[0].get("extra_info") or {}
        if isinstance(extra_info, str):
            try:
                extra_info = json.loads(extra_info)
            except Exception:
                extra_info = {}
        use_calendar_dates = str((extra_info or {}).get("date_sequence") or "").strip().lower() in {
            "calendar",
            "calendar_day",
            "natural_day",
        }
        use_refresh_audit_cursor = str((extra_info or {}).get("cursor_source") or "").strip().lower() in {
            "refresh_audit",
            "audit",
        }
        if not table_name:
            return None, None

        if dataset == "kline_minute_raw":
            latest_date = self._latest_completed_trading_day()
            if latest_date is None:
                return None, None
            start_date = self._minute_incremental_start(latest_date)
            if start_date > latest_date:
                return None, None
            return start_date, latest_date

        current_max: Optional[dt.date] = None
        if use_refresh_audit_cursor:
            # Audit cursor first: a successful refresh audit fully determines
            # the cursor, so the physical MAX scan is skipped entirely
            # (BUG-957: planning an unbounded MAX over a ~10k-chunk
            # TimescaleDB hypertable exceeds statement_timeout).
            audit_rows = self._fetchall(
                """
                SELECT MAX(trade_date)::date AS mx
                  FROM market.dataset_date_refresh_audit
                 WHERE dataset = %s
                   AND status = 'success'
                """,
                (dataset,),
            )
            audit_max = audit_rows[0].get("mx") if audit_rows else None
            if audit_max is not None:
                current_max = audit_max
        if current_max is None:
            # Bounded fast path: the incremental cursor is almost always
            # recent, so probing a trailing window prunes hypertable chunks
            # and stays within statement_timeout (BUG-957). Fall back to the
            # unbounded scan for bootstrap or long-stalled datasets.
            rows = self._fetchall(
                f"SELECT MAX({date_column})::date AS mx FROM {table_name} "
                f"WHERE {date_column} >= CURRENT_DATE - INTERVAL '45 days'"
            )
            current_max = rows[0].get("mx") if rows and rows[0].get("mx") else None
            if current_max is None:
                rows = self._fetchall(f"SELECT MAX({date_column})::date AS mx FROM {table_name}")
                current_max = rows[0].get("mx") if rows and rows[0].get("mx") else None

        if use_calendar_dates:
            if dataset == "vix_index":
                from backend.services.tushare_supplemental_inputs import latest_vix_query_date
                latest_date = latest_vix_query_date()
            else:
                latest_date: Optional[dt.date] = dt.date.today()
        else:
            latest_date = (self._latest_trading_day() if dataset in PUBLICATION_LAG_DAYS
                           else self._latest_completed_trading_day())
            latest_date = self._availability_adjusted_target_date(dataset, latest_date)
        if latest_date is None:
            return None, None

        if current_max is None:
            return None, None

        if current_max >= latest_date:
            return None, None

        if use_calendar_dates:
            start_date = current_max + dt.timedelta(days=1)
        else:
            start_date = self._next_trading_day(current_max)
        if start_date is None or start_date > latest_date:
            return None, None

        return start_date, latest_date

    def _resolve_suspend_d_refresh_range(
        self,
        date_strategy: str,
        today: Optional[dt.date] = None,
    ) -> Tuple[dt.date, dt.date]:
        """Resolve the explicit date range for scheduled suspend_d refreshes.

        ``suspend_d`` is a pre-trade mutable dataset.  Its scheduled jobs must
        re-fetch current/next trading days explicitly instead of relying on the
        incremental MAX(date)+1 cursor, because the previous evening may have
        already inserted tomorrow's rows and same-day morning refreshes still
        need to upsert newer rows.
        """
        today = today or dt.date.today()
        strategy = (date_strategy or "current_or_next_trading_day").strip().lower()
        current_is_trading = self._is_trading_day(today)

        def next_trading_day(strictly_after: bool) -> dt.date:
            try:
                return self._next_trading_day(today, inclusive=not strictly_after)
            except Exception as exc:
                raise RuntimeError("trading_calendar has no next trading day for suspend_d refresh") from exc

        if strategy == "current_trading_day":
            if not current_is_trading:
                raise RuntimeError("current_trading_day suspend_d refresh requested on a non-trading day")
            return today, today
        if strategy == "next_trading_day":
            target = next_trading_day(strictly_after=current_is_trading)
            return target, target
        if strategy == "current_and_next_trading_day":
            if current_is_trading:
                nxt = next_trading_day(strictly_after=True)
                return min(today, nxt), max(today, nxt)
            target = next_trading_day(strictly_after=False)
            return target, target
        if strategy == "current_or_next_trading_day":
            target = today if current_is_trading else next_trading_day(strictly_after=False)
            return target, target
        raise RuntimeError(f"unsupported suspend_d date_strategy: {date_strategy}")

    # ------------------------------------------------------------------
    @staticmethod
    def _weekend_compensation_due(today: Optional[dt.date] = None) -> bool:
        return (today or dt.date.today()).weekday() == 5

    def _scheduled_ingestion_run(
        self, schedule_id: str, dataset: str, mode: str, options: Dict[str, Any], frequency: str = ""
    ) -> None:
        if dataset in {"_vix_index_midday", "_index_global_midday"}:
            dataset = {"_vix_index_midday": "vix_index", "_index_global_midday": "index_global"}[dataset]
        event_aliases = {'_stk_shock_morning': 'stk_shock', '_stk_high_shock_morning': 'stk_high_shock',
                         '_stk_alert_morning': 'stk_alert', '_idx_anns_morning': 'idx_anns',
                         '_stk_seasoned_morning': 'stk_seasoned', '_stk_seasoned_project_review': 'stk_seasoned'}
        if dataset in event_aliases:
            options = dict(options)
            if dataset == '_stk_seasoned_project_review':
                options['review_open_projects'] = True
            dataset = event_aliases[dataset]
        if (dataset or "").strip().lower() == "_weekend_compensation" and not self._weekend_compensation_due():
            if schedule_id:
                self._update_ingestion_schedule(
                    schedule_id,
                    last_run=_now(),
                    last_status="skipped",
                    last_error="not_saturday",
                )
            return

        # BUG-966: the former DB claim gate (_claim_scheduled_fire, 23h daily
        # cooldown) was removed by user directive — no default cooldown is
        # allowed. It consumed the window on any fire (including non-trading
        # no-op skips) and failed silently (no job row, next_run not
        # advanced), which swallowed a full trading day of core syncs.
        # Duplicate protection remains: the in-process _tracker.is_running
        # overlap guard and the DB-level _recent_dataset_submission_exists
        # check below (queued/running within 60min, success within 60s),
        # which also covers multiple backend instances sharing one DB.
        key = f"ingestion:{(dataset or '').strip().lower()}:{(mode or '').strip().lower()}"
        if self._tracker.is_running(key):
            # avoid overlapping ingestion of same dataset/mode
            if schedule_id:
                self._update_ingestion_schedule(
                    schedule_id,
                    last_status="skipped",
                    last_error="duplicate_running",
                )
            return
        if self._recent_dataset_submission_exists(dataset, mode):
            if schedule_id:
                self._update_ingestion_schedule(
                    schedule_id,
                    last_status="skipped",
                    last_error="duplicate_recent",
                )
            return

        # --- trading-day gate: on non-trading days, check if latest trading day
        # has data; if stale, proceed with sync (API data may arrive late) ---
        # news_realtime 不受交易日限制，非交易日也需正常入库
        skip_auto_range = bool(options.get("skip_auto_range"))
        if dataset != "news_realtime" and not skip_auto_range:
            today = dt.date.today()
            try:
                if not self._is_trading_day(today) and dataset not in LATE_PUBLICATION_TAIL_DAYS:
                    # Check if the latest trading day has data
                    try:
                        start_d, end_d = self._compute_auto_range(dataset)
                        if start_d is None and end_d is None:
                            # auto_range returned (None, None) → already up to date
                            if schedule_id:
                                self._update_ingestion_schedule(
                                    schedule_id,
                                    last_run=_now(),
                                    last_status="skip_non_trade",
                                )
                            return
                        # else: data is stale → proceed with sync
                        _logger.info(
                            "non-trading day but %s is stale (auto_range %s→%s), proceeding with sync",
                            dataset, start_d, end_d,
                        )
                    except Exception as stale_check_exc:
                        _logger.error("non-trading day stale check failed for %s, proceeding: %s",
                                      dataset, stale_check_exc)
            except Exception as exc:
                _logger.error("trading-day check failed, proceeding: %s", exc)

        # --- auto-range: compute catch-up interval (skip for news_realtime) ---
        effective_options = dict(options)
        if dataset != "news_realtime" and not skip_auto_range:
            try:
                start_date, end_date = self._compute_auto_range(dataset)
                if start_date is not None and end_date is not None:
                    # An automatically injected start date would bypass the
                    # engine's bounded late-field tail and unresolved-date
                    # queue. Explicit user/target windows remain exact.
                    automatic_late = (mode == "incremental" and dataset in LATE_PUBLICATION_TAIL_DAYS
                                      and not options.get("start_date") and not options.get("end_date"))
                    if not automatic_late:
                        effective_options.setdefault("start_date", start_date.isoformat())
                    effective_options.setdefault("end_date", end_date.isoformat())
                    _logger.info("auto-range %s: %s → %s", dataset, start_date, end_date)
                elif start_date is None and end_date is None:
                    _logger.warning("auto-range for %s returned (None, None) — table may be empty or already up-to-date", dataset)
            except Exception as exc:
                _logger.error("auto-range failed for %s, proceeding with defaults: %s", dataset, exc)

        # --- create job record so it appears in the job monitor ---
        if dataset != "news_realtime" and "job_id" not in effective_options:
            try:
                job_id = uuid.uuid4()
                summary = _json_dump({
                    "dataset": dataset, "mode": mode,
                    "triggered_by": "schedule",
                    "schedule_id": schedule_id,
                })
                self._execute(
                    """INSERT INTO market.ingestion_jobs
                           (job_id, job_type, status, created_at, summary)
                       VALUES (%s, %s, 'queued', NOW(), %s)""",
                    (job_id, mode, summary),
                )
                effective_options["job_id"] = str(job_id)
            except Exception as exc:
                _logger.error("failed to create job record for %s: %s", dataset, exc)

        try:
            self._submit_ingestion(schedule_id, dataset, mode, "schedule", effective_options)
        except Exception as exc:  # noqa: BLE001
            _logger.exception("scheduled ingestion submit failed for %s/%s: %s", dataset, mode, exc)
            self._mark_job_failed_before_start(
                effective_options.get("job_id"),
                dataset,
                mode,
                str(exc),
            )
            if schedule_id:
                self._update_ingestion_schedule(
                    schedule_id,
                    last_run=_now(),
                    last_status="failed",
                    last_error=str(exc),
                )
            return
        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id,
                last_run=_now(),
                last_status="queued",
            )

    def _submit_testing(
        self, schedule_id: Optional[str], triggered_by: str, options: Dict[str, Any]
    ) -> uuid.UUID:
        run_id = uuid.uuid4()
        output_path = options.get("output_path")
        if not output_path:
            _ensure_directory(DEFAULT_TEST_OUTPUT_DIR / "placeholder")
            output_path = DEFAULT_TEST_OUTPUT_DIR / f"testing_{run_id}.json"
        else:
            output_path = Path(output_path)
            _ensure_directory(output_path)

        cmd = self._build_testing_command(options, output_path)
        future = self._executor.submit(self._run_testing_process, run_id, schedule_id, triggered_by, cmd, output_path)
        key = f"testing:{schedule_id or run_id}"
        self._tracker.add(key, future)

        def _cleanup(_future: Future) -> None:
            self._tracker.remove(key)

        future.add_done_callback(_cleanup)
        return run_id

    def _submit_ingestion(
        self,
        schedule_id: Optional[str],
        dataset: str,
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
        *,
        on_duplicate: Optional[Callable[[], None]] = None,
        on_retry_submitted: Optional[Callable[[Future], None]] = None,
    ) -> uuid.UUID:
        run_id = uuid.uuid4()
        ds_lower = (dataset or "").strip().lower()
        mode_lower = (mode or "").strip().lower()
        key = f"ingestion:{ds_lower}:{mode_lower}"
        if not options.get("allow_duplicate") and self._tracker.is_running(key):
            _logger.info("skip duplicate ingestion submission: %s/%s is already running", dataset, mode)
            self._mark_job_skipped_duplicate(
                options.get("job_id"),
                dataset,
                mode,
                "duplicate_running",
            )
            if on_duplicate is not None:
                on_duplicate()
            return run_id

        # Composite dataset: sw_sector = sw_index_classify + sw_index_member + sw_daily
        if ds_lower == "sw_sector":
            future = self._executor.submit(
                self._run_sw_sector_composite_sync,
                run_id, schedule_id, mode, triggered_by, options,
            )
        # Post-processing dataset: sector_data (PIT mapping + moneyflow aggregation)
        elif ds_lower == "sector_data":
            future = self._executor.submit(
                self._run_sector_data_build,
                run_id, schedule_id, mode, triggered_by, options,
            )
        # Data freshness check (scheduled at 18:00)
        elif ds_lower == "_data_freshness_check":
            future = self._executor.submit(
                self._run_data_freshness_check,
                run_id, schedule_id, triggered_by, options,
            )
        # Auto-retry stale/failed datasets (scheduled at 23:00)
        elif ds_lower == "_auto_retry_stale":
            future = self._executor.submit(
                self._run_auto_retry_stale,
                run_id, schedule_id, triggered_by, options,
            )
        # Weekend compensation check (scheduled daily at 10:00, only runs Saturday)
        elif ds_lower == "_weekend_compensation":
            future = self._executor.submit(
                self._run_weekend_compensation,
                run_id, schedule_id, triggered_by, options,
            )
        # Internal pre-trade/periodic suspend_d refresh schedules.
        elif ds_lower == "suspend_d" and options.get("date_strategy"):
            future = self._executor.submit(
                self._run_suspend_d_refresh,
                run_id, schedule_id, ds_lower, mode, triggered_by, options,
            )
        elif ds_lower.startswith("_suspend_d_"):
            future = self._executor.submit(
                self._run_suspend_d_refresh,
                run_id, schedule_id, ds_lower, mode, triggered_by, options,
            )
        elif ds_lower == "dividend" and options.get("date_strategy"):
            future = self._executor.submit(
                self._run_targeted_tushare_refresh,
                run_id, schedule_id, ds_lower, mode, triggered_by, options,
            )
        # adj_factor owns a mandatory full-history reconciliation contract in
        # its dedicated ingestion script.  Do not let registry membership
        # silently downgrade scheduled/retry runs to the generic date-only
        # TushareSyncEngine path.
        elif ds_lower == "adj_factor":
            cmd_opts = options.copy()
            stdin_payload = ()
            symbols = cmd_opts.get("history_reconcile_symbol")
            if (
                mode_lower == "incremental"
                and symbols is not None
                and not cmd_opts.get("args")
                and Path(cmd_opts.get("script") or DEFAULT_INGEST_TUSHARE_ADJ_FACTOR).resolve()
                == DEFAULT_INGEST_TUSHARE_ADJ_FACTOR.resolve()
            ):
                cmd_opts.pop("history_reconcile_symbol")
                if not isinstance(symbols, (list, tuple)):
                    symbols = [symbols]
                stdin_payload = (json.dumps(symbols),)
            cmd = self._build_ingestion_command(dataset, mode, cmd_opts)
            if stdin_payload:
                cmd.append("--history-reconcile-symbols-stdin")
            elif (mode_lower == "incremental" and triggered_by in {"schedule", "auto_retry", "data_sync_target_due"}
                    and symbols is None and not cmd_opts.get("args")
                    and not cmd_opts.get("history_reconcile_dry_run")
                    and Path(cmd_opts.get("script") or DEFAULT_INGEST_TUSHARE_ADJ_FACTOR).resolve()
                    == DEFAULT_INGEST_TUSHARE_ADJ_FACTOR.resolve()):
                cmd.append("--scheduled-daily")
            future = self._executor.submit(
                self._run_ingestion_process,
                run_id,
                schedule_id,
                dataset,
                mode,
                triggered_by,
                cmd,
                *stdin_payload,
            )
        # Route engine-supported datasets through TushareSyncEngine
        elif ds_lower in _ENGINE_DATASETS and not options.get("script"):
            future = self._executor.submit(
                self._run_tushare_engine_sync,
                run_id, schedule_id, ds_lower, mode, triggered_by, options,
            )
        elif ds_lower in _GO_INCREMENTAL_DATASETS and mode == "incremental":
            future = self._executor.submit(
                self._run_go_incremental,
                run_id, schedule_id, ds_lower, triggered_by, options,
            )
        else:
            cmd_opts = options.copy()
            cmd = self._build_ingestion_command(dataset, mode, cmd_opts)
            future = self._executor.submit(
                self._run_ingestion_process, run_id, schedule_id, dataset, mode, triggered_by, cmd
            )

        self._tracker.add(key, future)

        def _cleanup(_future: Future) -> None:
            self._tracker.remove(key)

        future.add_done_callback(_cleanup)
        target_id = str(options.get("data_sync_target_id") or "").strip()
        if on_retry_submitted is not None:
            # The nightly parent owns the retry budget. Give it the exact
            # Future even if cleanup has already removed it from the tracker.
            on_retry_submitted(future)
        elif target_id:
            future.add_done_callback(
                lambda done: self._finalize_data_sync_target_retry(
                    done,
                    target_id=target_id,
                    dataset=ds_lower,
                    mode=mode_lower,
                    options=dict(options),
                )
            )
        return run_id

    def _target_date_for_retry(self, dataset: str, options: Optional[Dict[str, Any]] = None) -> Optional[dt.date]:
        opts = options or {}
        for key in ("target_date", "end_date", "start_date"):
            raw = opts.get(key)
            if raw:
                try:
                    return dt.date.fromisoformat(str(raw))
                except ValueError:
                    continue
        latest_trading_day = (self._latest_trading_day() if dataset in PUBLICATION_LAG_DAYS
                              else self._latest_completed_trading_day())
        return self._availability_adjusted_target_date(dataset, latest_trading_day)

    def _final_deadline_for_target(self, dataset: str, target_date: Optional[dt.date]) -> Optional[dt.datetime]:
        if target_date is None:
            return None
        dataset_key = (dataset or "").strip().lower()
        deadline_date = self._availability_date_for_target(dataset_key, target_date)
        deadline_time = dt.time(23, 30)
        if dataset_key == "etf_share_size":
            # Overseas funds may publish later than the T+1 morning batch.
            for _ in range(4):
                deadline_date = self._next_trading_day(deadline_date)
        if dataset_key in _NEXT_DAY_RECOVERY_DEADLINE_DATASETS:
            deadline_date += dt.timedelta(days=1)
            deadline_time = dt.time(2, 0)
        local_deadline = dt.datetime.combine(deadline_date, deadline_time, tzinfo=_CN_TZ)
        return local_deadline.astimezone(dt.timezone.utc)

    def _record_retry_target(self, dataset: str, target_date: dt.date, **kwargs: Any) -> str | None:
        try:
            dataset_key = (dataset or "").strip().lower()
            metadata = dict(kwargs.get("metadata") or {})
            metadata.setdefault("schedule_dataset", self._retry_schedule_dataset(dataset_key, metadata))
            row = DataSyncTargetRepository().upsert_target(
                DataSyncTargetRecord(
                    dataset=dataset_key,
                    data_source=str(kwargs.get("data_source") or "readiness_gate"),
                    target_date=target_date,
                    target_status=str(kwargs.get("target_status") or "retry"),
                    target_scope=kwargs.get("target_scope") or {},
                    next_retry_at=kwargs.get("next_retry_at"),
                    required_before=kwargs.get("required_before"),
                    metadata=metadata,
                )
            )
            return str(row.get("target_id") or "") or None
        except Exception as exc:  # noqa: BLE001
            _logger.warning("target retry: failed to persist target for %s/%s: %s", dataset, target_date, exc)
            return None

    def _enqueue_target_retry(
        self,
        *,
        target: Dict[str, Any],
        schedule: Dict[str, Any],
        retry_mode: str,
        triggered_by: str,
        attempt: int,
        execution_dataset: Optional[str] = None,
    ) -> Optional[uuid.UUID]:
        health_dataset = str(target.get("dataset") or "").strip().lower()
        ds = str(execution_dataset or health_dataset).strip().lower()
        target_id = str(target.get("target_id") or "").strip()
        target_date = self._coerce_target_date(target.get("target_date"))
        required_before = self._coerce_target_datetime(target.get("required_before"))
        retry_opts: Dict[str, Any] = {
            "triggered_by": triggered_by,
            "data_sync_target_id": target_id,
            "data_sync_target_dataset": health_dataset,
            "integrity_repair": target.get("data_source") == "integrity_repair",
            "historical_event_retry": self._historical_event_retry(target),
            "data_sync_target_source": target.get("data_source"),
        }
        reference = sw_reference_retry_dataset(
            health_dataset, target.get("data_source"), target.get("metadata"),
        )
        if reference:
            retry_opts["integrity_dataset"] = reference
        if health_dataset == "adj_factor" and retry_opts["integrity_repair"]:
            symbols = (target.get("metadata") or {}).get("history_reconcile_symbols")
            if not isinstance(symbols, list) or not symbols:
                raise ValueError("exact adj_factor repair requires validated gap symbols")
            retry_opts["history_reconcile_symbol"] = symbols
            retry_opts["adj_factor_validation_id"] = (target.get("metadata") or {}).get("adj_factor_validation_id")
        if target_date is not None:
            target_date_text = target_date.isoformat()
            retry_opts.update(
                {
                    "target_date": target_date_text,
                    "start_date": target_date_text,
                    "end_date": target_date_text,
                }
            )
        else:
            try:
                ar_start, ar_end = self._compute_auto_range(ds)
                if ar_start is not None and ar_end is not None:
                    retry_opts["start_date"] = ar_start.isoformat()
                    retry_opts["end_date"] = ar_end.isoformat()
            except Exception as ar_exc:  # noqa: BLE001
                _logger.warning("target retry: auto-range failed for %s: %s", ds, ar_exc)
        if required_before is not None:
            retry_opts["target_required_before"] = required_before.isoformat()

        key = f"ingestion:{ds}:{(retry_mode or '').strip().lower()}"
        with self._lock:
            if self._tracker.is_running(key) or self._recent_dataset_submission_exists(ds, retry_mode):
                return None

            retry_job_id = uuid.uuid4()
            self._execute(
                """INSERT INTO market.ingestion_jobs
                       (job_id, job_type, status, created_at, summary)
                   VALUES (%s, %s, 'queued', NOW(), %s)""",
                (
                    retry_job_id,
                    retry_mode,
                    _json_dump(
                        {
                            "dataset": ds,
                            "mode": retry_mode,
                            "triggered_by": triggered_by,
                            "attempt": attempt,
                            "data_sync_target_id": target_id,
                            "data_sync_target_dataset": health_dataset,
                            "target_date": target_date.isoformat() if target_date else None,
                        }
                    ),
                ),
            )
            retry_opts["job_id"] = str(retry_job_id)
            try:
                DataSyncTargetRepository().record_attempt(
                    DataSyncAttemptRecord(
                        target_id=target_id,
                        status="started",
                        trigger_source=triggered_by,
                        job_id=str(retry_job_id),
                        started_at=_now(),
                        context_json={"attempt": attempt, "options": retry_opts},
                    )
                )
            except Exception as exc:  # noqa: BLE001
                _logger.warning("target retry: failed to record attempt for %s: %s", ds, exc)
            self._submit_ingestion(None, ds, retry_mode, triggered_by, retry_opts)
        return retry_job_id

    def _finalize_data_sync_target_retry(
        self,
        future: Future,
        *,
        target_id: str,
        dataset: str,
        mode: str,
        options: Dict[str, Any],
        defer_deadline: bool = False,
    ) -> str | None:
        repo = DataSyncTargetRepository()
        now = _now()
        error_message: str | None = None
        try:
            exc = future.exception()
            if exc is not None:
                error_message = str(exc)
        except Exception as exc:  # noqa: BLE001
            error_message = str(exc)

        health_dataset = str(options.get("data_sync_target_dataset") or dataset).strip().lower()
        target_date = self._target_date_for_retry(health_dataset, options)
        if options.get("triggered_by") == "auto_retry" and dataset in _GO_INCREMENTAL_DATASETS:
            # The Python watcher may finish while Go is still writing. A
            # later due sweep will settle the target after native completion.
            native_id = options.get("job_id")
            native = self._job_update_outcome(uuid.UUID(str(native_id))) if native_id else {}
            if not native.get("status") or native["status"] in _ACTIVE_JOB_STATUSES:
                _logger.info("auto-retry: Go completion still pending for %s/%s", dataset, native_id)
                return
        recovered = False
        failure_category = "not_ready_after_retry"
        history_failed = False
        factor_history = {}
        factor_job_succeeded = False
        if health_dataset == "adj_factor" and options.get("job_id"):
            try:
                outcome = self._job_update_outcome(uuid.UUID(str(options["job_id"])))
                factor_history = outcome.get("history_reconciliation") or {}
                factor_job_succeeded = outcome.get("status") == "success"
                history_failed = not factor_job_succeeded and bool(factor_history.get("failures"))
                if _terminal_adj_factor_history(outcome):
                    context = {"job_id": options["job_id"], "failure_category": "adj_factor_history_conflict",
                               "history_reconciliation": factor_history,
                               "adj_factor_validation_id": options.get("adj_factor_validation_id")}
                    repo.mark_final_blocked(target_id, reason="adj_factor_history_conflict", context=context)
                    repo.record_attempt(DataSyncAttemptRecord(target_id=target_id, status="final_blocked",
                        job_id=options["job_id"], trigger_source="data_sync_target_retry", finished_at=now,
                        error_message="adj_factor_history_conflict", context_json=context))
                    return
            except Exception as exc:
                history_failed = True
                error_message = error_message or str(exc)
                failure_category = "adj_factor_history_outcome_unavailable"
        reference = sw_reference_retry_dataset(
            health_dataset, options.get("data_sync_target_source"), options,
        )
        try:
            if reference and target_date is not None and self._settle_sw_reference_retry(
                repo=repo, target_id=target_id, reference=reference, day=target_date, now=now,
            ):
                return
            readiness = None if history_failed or reference else self._check_dataset_recovered(health_dataset, target_date)
            if readiness is not None and getattr(readiness, "status", None) == "ok":
                recovered = True
            elif readiness is not None and getattr(readiness, "failure_category", None):
                failure_category = str(getattr(readiness, "failure_category"))
        except Exception as exc:  # noqa: BLE001
            error_message = error_message or str(exc)
            failure_category = "readiness_check_failed"

        # Engine jobs persist a failed result without necessarily throwing from
        # their Future. Keep that actual source error instead of relabelling an
        # HTTP failure as a generic pending canonical-validation failure.
        from backend.services.tushare_event_inputs import EVENT_DATASETS
        if health_dataset in EVENT_DATASETS and not recovered:
            try:
                source_rows = self._fetchall("""SELECT status,error_message
                    FROM market.dataset_date_refresh_audit
                    WHERE dataset=%s AND trade_date=%s AND data_source='tushare'""",
                    (health_dataset, target_date))
                if source_rows and source_rows[0].get("status") == "failed":
                    error_message = error_message or source_rows[0].get("error_message")
                    failure_category = "event_query_incomplete"
            except Exception as exc:
                error_message = error_message or str(exc)
                failure_category = "source_outcome_read_failed"

        metadata = {
            "mode": mode,
            "job_id": options.get("job_id"),
            "triggered_by": options.get("triggered_by"),
            "finalizer": "data_sync_target_retry",
            "health_dataset": health_dataset,
            "schedule_dataset": dataset,
        }
        try:
            if recovered:
                self._reconcile_recovered_target_state(
                    dataset=health_dataset,
                    target_id=target_id,
                    target_date=target_date,
                    trigger_source="data_sync_target_retry",
                    job_id=options.get("job_id"),
                    finished_at=now,
                    context=metadata,
                )
                return

            if (health_dataset == "adj_factor" and options.get("integrity_repair") is True
                    and target_date is not None and (now.astimezone(_CN_TZ).date() - target_date).days >= 7
                    and options.get("adj_factor_validation_id") and error_message is None
                    and factor_job_succeeded and factor_history.get("status") == "unchanged"
                    and factor_history.get("written_row_count") == 0 and factor_history.get("completed_symbols")):
                repo.park_adj_factor_repair(target_id, reason="adj_factor_history_source_unchanged",
                                            validation_id=options["adj_factor_validation_id"])
                return

            if error_message is None and self._defer_completed_event_fetch({
                    "target_id": target_id, "dataset": health_dataset,
                    "target_date": target_date, "data_source": options.get("data_sync_target_source")}):
                return

            final_deadline_at = self._coerce_target_datetime(options.get("target_required_before"))
            if final_deadline_at is None:
                final_deadline_at = self._final_deadline_for_target(health_dataset, target_date)
            after_deadline = final_deadline_at is not None and now >= final_deadline_at
            continued_upstream_retry = (health_dataset in LATE_PUBLICATION_TAIL_DAYS
                or options.get("integrity_repair") is True
                or options.get("historical_event_retry") is True)
            if after_deadline and not continued_upstream_retry and not defer_deadline:
                record = DataSyncAttemptRecord(
                    target_id=target_id, status="final_blocked", trigger_source="data_sync_target_retry",
                    job_id=options.get("job_id"), finished_at=now, error_message=error_message,
                    context_json={**metadata, "failure_category": failure_category},
                )
                reason = error_message or failure_category
                if options.get("triggered_by") == "auto_retry":
                    if not self._block_expired_retry_target(repo, record, dataset, reason=reason, metadata=metadata):
                        return "terminal_claim_lost"
                else:
                    repo.mark_final_blocked(target_id, reason=reason, context=metadata)
                    repo.record_attempt(record)
                self._flush_final_data_sync_alerts(
                    [
                        {
                            "target_id": target_id,
                            "dataset": health_dataset,
                            "target_date": target_date,
                            "target_status": "final_blocked",
                            "failure_category": failure_category,
                            "required_before": final_deadline_at,
                            "metadata": metadata,
                        }
                    ]
                )
                return "final_blocked"

            retry_minutes = 360 if after_deadline else _AUTO_RETRY_DELAY_MINUTES
            if (options.get("integrity_repair") is True and target_date is not None
                    and (_now().astimezone(_CN_TZ).date() - target_date).days >= 7):
                retry_minutes = 1440
            repo.mark_retry(
                target_id,
                retry_after=now + dt.timedelta(minutes=retry_minutes),
                reason=error_message or failure_category,
                context={**metadata, "failure_category": failure_category},
            )
            repo.record_attempt(
                DataSyncAttemptRecord(
                    target_id=target_id,
                    status="retry",
                    trigger_source="data_sync_target_retry",
                    job_id=options.get("job_id"),
                    finished_at=now,
                    error_message=error_message,
                    retry_after=now + dt.timedelta(minutes=retry_minutes),
                    context_json={**metadata, "failure_category": failure_category},
                )
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("target retry: failed to finalize %s/%s target %s: %s", dataset, mode, target_id, exc)

    def _reconcile_recovered_target_state(
        self,
        *,
        dataset: str,
        target_id: str | None,
        target_date: dt.date | None,
        trigger_source: str,
        job_id: str | None = None,
        finished_at: dt.datetime | None = None,
        context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, int]:
        """Atomically reconcile a readiness-target family and its retry alerts."""

        dataset_key = str(dataset or "").strip().lower()
        target_id_key = str(target_id or "").strip()
        if not dataset_key or (not target_id_key and target_date is None):
            raise ValueError("recovered target reconciliation requires dataset and target identity")

        metadata_patch = {
            "recovery_reconciliation": "readiness_target_family_v1",
            "reconciled_by_target_id": target_id_key or None,
            **dict(context or {}),
        }
        finished_at = finished_at or _now()
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            with conn.cursor(cursor_factory=pgx.RealDictCursor) as cur:
                if (context or {}).get("canonical_validation_id"):
                    from ..services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
                    from ..services.data_integrity.contracts import effective_partition
                    canonical = {"stock_moneyflow_ts": "moneyflow_ts", "sw_sector": "sw_daily"}.get(dataset_key, dataset_key)
                    cur.execute("""SELECT * FROM market.dataset_date_refresh_audit
                        WHERE dataset=%s AND trade_date=%s AND data_source='canonical_db' FOR UPDATE""",
                        (canonical, target_date))
                    current = effective_partition(cur.fetchone(), scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
                    if (not current["source_complete"]
                            or current["validation_id"] != context["canonical_validation_id"]):
                        return {"targets_reconciled": 0, "alerts_acknowledged": 0}
                cur.execute(
                    """SELECT target_id, target_status
                         FROM market.data_sync_targets
                        WHERE target_id = %s
                           OR (
                                %s IS NOT NULL
                                AND lower(dataset) = %s
                                AND target_date = %s
                                AND data_source = 'readiness_gate'
                           )
                        FOR UPDATE""",
                    (target_id_key, target_date, dataset_key, target_date),
                )
                family = [dict(row) for row in cur.fetchall()]
                family_ids = [str(row["target_id"]) for row in family]
                if target_id_key and target_id_key not in family_ids:
                    raise ValueError(f"data sync target not found: {target_id_key}")
                if not family_ids:
                    return {"targets_reconciled": 0, "alerts_acknowledged": 0}

                targets_reconciled = 0
                for target in family:
                    if str(target.get("target_status") or "") == "reconciled":
                        continue
                    family_target_id = str(target["target_id"])
                    cur.execute(
                        """SELECT COALESCE(MAX(attempt_no), 0) + 1 AS next_attempt_no
                             FROM market.data_sync_attempts
                            WHERE target_id = %s""",
                        (family_target_id,),
                    )
                    attempt_row = cur.fetchone()
                    if not attempt_row or attempt_row.get("next_attempt_no") is None:
                        raise RuntimeError(f"failed to allocate next attempt number for target {family_target_id}")
                    attempt_no = int(attempt_row["next_attempt_no"])
                    attempt_id = f"dsa_{uuid.uuid4().hex}"
                    cur.execute(
                        """INSERT INTO market.data_sync_attempts
                                  (attempt_id, target_id, attempt_no, status, trigger_source,
                                   job_id, finished_at, context_json)
                           VALUES (%s, %s, %s, 'reconciled', %s, %s, %s, %s)""",
                        (
                            attempt_id,
                            family_target_id,
                            attempt_no,
                            trigger_source,
                            job_id,
                            finished_at,
                            pgx.Json(metadata_patch, dumps=_json_dump),
                        ),
                    )
                    cur.execute(
                        """UPDATE market.data_sync_targets
                              SET target_status = 'reconciled',
                                  next_retry_at = NULL,
                                  attempt_count = attempt_count + 1,
                                  last_attempt_id = %s,
                                  last_attempt_status = 'reconciled',
                                  last_error_message = NULL,
                                  metadata = metadata || %s::jsonb,
                                  updated_at = NOW(),
                                  reconciled_at = NOW(),
                                  blocked_at = NULL
                            WHERE target_id = %s""",
                        (
                            attempt_id,
                            pgx.Json(metadata_patch, dumps=_json_dump),
                            family_target_id,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise ValueError(f"data sync target not found during reconciliation: {family_target_id}")
                    targets_reconciled += 1

                cur.execute(
                    """UPDATE market.data_alerts
                          SET acknowledged = TRUE, ack_at = NOW()
                        WHERE dataset = %s
                          AND (alert_type = 'retry_exhausted' OR alert_type = 'retry_pending'
                            OR (alert_type='gap' AND details->>'retry_result'='pending'
                              AND details->>'alert_gate'='data_sync_targets_final_state'))
                          AND acknowledged = FALSE
                          AND details->>'target_id' = ANY(%s)""",
                    (dataset_key, family_ids),
                )
                alerts_acknowledged = int(cur.rowcount or 0)
                if (context or {}).get("canonical_validation_id"):
                    # The locked, current partition certifies this date even
                    # when an older alarm belongs to another fetch target.
                    cur.execute("""UPDATE market.data_alerts SET acknowledged=TRUE,ack_at=NOW()
                        WHERE dataset=%s AND acknowledged=FALSE
                          AND (alert_type IN ('retry_exhausted','retry_pending')
                            OR (alert_type='gap' AND details->>'retry_result'='pending'
                              AND details->>'alert_gate'='data_sync_targets_final_state'))
                          AND details->>'target_date'=%s
                          AND details->>'alert_gate'='data_sync_targets_final_state'""",
                        (dataset_key, str(target_date)))
                    alerts_acknowledged += int(cur.rowcount or 0)
                if target_date is not None:
                    # A retry has no schedule_id. Reconcile only the displayed
                    # same-day schedule and only against a CURRENT green ledger
                    # revision. Never rewrite failed jobs or a newer day's error.
                    from ..services.data_integrity.catalog import SCOPE_VERSION, RULE_VERSION, canonical_dataset
                    cur.execute("""UPDATE market.ingestion_schedules AS s SET
                        last_status='success',last_error=NULL,updated_at=clock_timestamp()
                        FROM market.dataset_date_refresh_audit AS p
                        WHERE p.dataset=%s AND p.trade_date=%s AND p.data_source='canonical_db'
                          AND p.data_revision=p.validated_revision AND p.validation_status='VALID'
                          AND p.validation_id IS NOT NULL AND p.scope_version=%s AND p.rule_version=%s
                          AND s.dataset=ANY(%s) AND s.mode='incremental'
                          AND s.last_status IN ('failed','delayed')
                          AND (s.last_run_at AT TIME ZONE 'Asia/Shanghai')::date=p.trade_date
                          AND p.refreshed_at>=s.last_run_at
                          AND NOT EXISTS (
                              SELECT 1 FROM market.ingestion_jobs AS j
                              WHERE j.status IN ('failed','timeout')
                                AND j.created_at>=(p.trade_date::timestamp AT TIME ZONE 'Asia/Shanghai')
                                AND j.finished_at>p.refreshed_at
                                AND j.summary->>'dataset' IN (s.dataset,p.dataset)
                                AND (j.summary->>'target_date'=p.trade_date::text
                                     OR (j.summary->>'target_date' IS NULL
                                         AND (j.created_at AT TIME ZONE 'Asia/Shanghai')::date=p.trade_date)))
                          AND s.last_run_at<=%s""",
                        (canonical_dataset(dataset_key), target_date, SCOPE_VERSION, RULE_VERSION,
                         sorted({dataset_key, _AUTO_RETRY_SCHEDULE_ALIASES.get(dataset_key, dataset_key)}), finished_at))

        return {
            "targets_reconciled": targets_reconciled,
            "alerts_acknowledged": alerts_acknowledged,
        }

    def _flush_final_data_sync_alerts(self, targets: List[Dict[str, Any]]) -> Dict[str, int]:
        alerts = []
        pending_ack = []
        for target in targets:
            status = str(target.get("target_status") or target.get("status") or "").lower()
            failure_category = str(target.get("failure_category") or "retry_exhausted")
            dataset = str(target.get("dataset") or "?")
            reopened = (dataset == "adj_factor" and target.get("data_source") == "integrity_repair"
                        and status in {"pending", "retry"})
            if (not reopened and status not in {"final_blocked", "reconciled"}
                    and failure_category not in {"db_unavailable", "provider_contract_error"}):
                continue
            target_date = target.get("target_date")
            recovery_ids = []
            if target_date is not None:
                from ..services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
                from ..services.data_integrity.contracts import effective_partition
                canonical = {"stock_moneyflow_ts": "moneyflow_ts", "sw_sector": "sw_daily"}.get(dataset, dataset)
                family = {dataset, canonical, _AUTO_RETRY_SCHEDULE_ALIASES.get(canonical, canonical)}
                if canonical == "moneyflow_ts":
                    family.add("stock_moneyflow_ts")
                observed = self._fetchall("""SELECT
                    (SELECT to_jsonb(p) FROM market.dataset_date_refresh_audit p
                     WHERE dataset=%s AND trade_date=%s AND data_source='canonical_db') AS partition,
                    ARRAY(SELECT target_id FROM market.data_sync_targets t
                        WHERE dataset=ANY(%s) AND target_date=%s AND (target_id IS DISTINCT FROM %s OR %s)
                          AND target_status IN ('pending','retry')
                          AND COALESCE(target_scope->>'operation','FETCH')<>'VALIDATE_ONLY'
                          AND (data_source='integrity_repair' OR required_before IS NULL
                               OR required_before>clock_timestamp() OR dataset=ANY(%s))) AS recovery_target_ids""",
                    (canonical, target_date, sorted(family), target_date, target.get("target_id"),
                     reopened, list(LATE_PUBLICATION_TAIL_DAYS)))
                context = observed[0] if observed else {}
                partition = effective_partition(context.get("partition"),
                    scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
                if partition["source_complete"]:
                    self._reconcile_recovered_target_state(dataset=dataset, target_id=target.get("target_id"),
                        target_date=target_date, trigger_source="final_alert_readback",
                        context={"canonical_validation_id": partition["validation_id"]})
                    continue
                if dataset == "adj_factor" and target.get("data_source") == "integrity_repair" and (
                    (partition.get("current") and partition.get("state") == "UNVERIFIED"
                     and ((partition.get("metadata") or {}).get("validation") or {}).get("reason")
                     == "adj_factor_history_evidence_pending")
                    or failure_category == "adj_factor_history_evidence_pending"
                ):
                    # The dated issue stays visible as unverified. Retire the
                    # superseded automatic-fetch alarm for this exact target.
                    self._execute("""UPDATE market.data_alerts SET acknowledged=TRUE,ack_at=NOW()
                        WHERE dataset='adj_factor' AND NOT acknowledged
                          AND details->>'target_id'=%s
                          AND details->>'alert_gate'='data_sync_targets_final_state'""", (target.get("target_id"),))
                    continue
                recovery_ids = context.get("recovery_target_ids") or []
            if status == "reconciled" or (reopened and not recovery_ids):
                continue  # a reopened alarm may only be replaced by observed pending repair
            alerts.append(
                classify_retry_alert(dataset, "exhausted", original_status=failure_category,
                                     attempt_count=target.get("attempt_count"))
            )
            alerts[-1].alert_type = "retry_exhausted"
            alerts[-1].details.update(
                {
                    "target_id": target.get("target_id"),
                    "target_date": str(target_date) if target_date else None,
                    "failure_category": failure_category,
                    "required_before": target.get("required_before"),
                    "alert_gate": "data_sync_targets_final_state",
                }
            )
            if recovery_ids:
                # A failed source target is not exhaustion of the dated repair
                # family. Keep the real gap visible without claiming success.
                alerts[-1].severity = "warning"
                # Keep the deployed alert vocabulary: pending is a detailed
                # recovery state, not an unregistered database alert type.
                alerts[-1].alert_type = "gap"
                alerts[-1].title = f"{dataset} 数据待补齐，已安排自动修复"
                alerts[-1].message = f"数据集 {dataset} / {target_date} 尚未通过完整性验证，已保留自动修复任务"
                alerts[-1].details.update(retry_result="pending", recovery_target_ids=recovery_ids)
                pending_ack.append((dataset, str(target_date)))
        if not alerts:
            return {}
        counts = DataHealthAlerter(self._db_cfg).flush(alerts)
        # Retain old errors if persisting the replacement warning failed.
        for dataset, target_date in pending_ack:
            self._execute("""UPDATE market.data_alerts SET acknowledged=TRUE,ack_at=NOW()
                    WHERE dataset=%s AND alert_type='retry_exhausted' AND acknowledged=FALSE
                      AND details->>'target_date'=%s
                      AND details->>'alert_gate'='data_sync_targets_final_state'""", (dataset, target_date))
        return counts

    def _schedule_delayed_retry(
        self,
        dataset: str,
        mode: str,
        delay_minutes: int,
        reason: str,
        options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Schedule a one-shot ingestion retry after a delay.

        Uses threading.Timer — lightweight, no persistence needed.
        If the scheduler is restarted before the timer fires, the retry is lost.
        Auto-retry at 23:00 acts as the safety net.
        """
        opts = dict(options or {})
        retry_key = f"{(dataset or '').strip().lower()}:{(mode or '').strip().lower()}"
        next_retry_at = _now() + dt.timedelta(minutes=max(int(delay_minutes), 0))
        try:
            target_date = self._target_date_for_retry(dataset, opts)
            if target_date is not None:
                self._record_retry_target(
                    dataset,
                    target_date,
                    data_source="readiness_gate",
                    target_status="retry",
                    next_retry_at=next_retry_at,
                    required_before=self._final_deadline_for_target(dataset, target_date),
                    target_scope={"mode": mode, "reason": reason},
                    metadata={
                        "source": "delayed_retry",
                        "delay_minutes": max(int(delay_minutes), 0),
                        "options": opts,
                    },
                )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("delayed_retry: failed to persist target for %s/%s: %s", dataset, mode, exc)
        if retry_key in self._delayed_retry_keys:
            _logger.info("delayed_retry: %s already scheduled, skipping duplicate", retry_key)
            return
        self._delayed_retry_keys.add(retry_key)

        def _execute() -> None:
            _logger.info(
                "delayed_retry: executing %s/%s (reason=%s, delay=%dmin)",
                dataset, mode, reason, delay_minutes,
            )
            try:
                if self._recent_dataset_submission_exists(
                    dataset,
                    mode,
                    exclude_job_id=str(opts.get("job_id") or "").strip() or None,
                ):
                    _logger.info("delayed_retry: skip %s/%s because a recent job already ran", dataset, mode)
                    return
                self.run_ingestion_now(dataset, mode, triggered_by="delayed_retry", options=opts)
            except Exception as exc:
                _logger.error("delayed_retry: %s/%s failed: %s", dataset, mode, exc)
            finally:
                self._delayed_retry_keys.discard(retry_key)

        delay_seconds = delay_minutes * 60
        _logger.info(
            "delayed_retry: scheduling %s/%s in %dmin (reason=%s)",
            dataset, mode, delay_minutes, reason,
        )
        timer = threading.Timer(delay_seconds, _execute)
        timer.daemon = True
        timer.start()

    # ------------------------------------------------------------------
    def _next_run_for(self, schedule_id: str) -> Optional[dt.datetime]:
        job = self._jobs.get(schedule_id)
        if not job:
            return None
        return _coerce_datetime(getattr(job, "next_run", None))

    def _build_testing_command(self, options: Dict[str, Any], output_path: Path) -> List[str]:
        script = Path(options.get("script") or DEFAULT_TEST_SCRIPT)
        cmd = [sys.executable, str(script)]
        if options.get("base_url"):
            cmd += ["--base-url", str(options["base_url"])]
        if options.get("codes"):
            cmd += ["--codes", str(options["codes"])]
        if options.get("index_code"):
            cmd += ["--index-code", str(options["index_code"])]
        if options.get("timeout"):
            cmd += ["--timeout", str(options["timeout"])]
        bulk_timeout = options.get("bulk_timeout")
        if bulk_timeout is not None:
            cmd += ["--bulk-timeout", str(bulk_timeout)]
        if options.get("no_tasks"):
            cmd.append("--no-tasks")
        if options.get("verbose"):
            cmd.append("--verbose")
        cmd += ["--output", str(output_path)]
        return cmd

    def _build_ingestion_command(self, dataset: str, mode: str, options: Dict[str, Any]) -> List[str]:
        """构造实际运行的 Python 命令行。

        这里要小心处理脚本路径：如果调用方没有通过 options["script"]
        显式指定脚本，则根据 dataset/mode 选择默认脚本；若仍然拿不到脚本，
        应该抛出明确的 ValueError，而不是让 Path(None) 触发 TypeError。
        """

        script_any = options.get("script") or self._default_ingestion_script(dataset, mode)
        if script_any is None:
            raise ValueError(f"No script defined for dataset={dataset} mode={mode}")

        script = Path(script_any)
        cmd: List[str] = [sys.executable, str(script)]
        extra_args = options.get("args")
        if extra_args:
            if isinstance(extra_args, str):
                cmd += extra_args.split()
            elif isinstance(extra_args, list):
                cmd += [str(arg) for arg in extra_args]
        else:
            cmd += self._default_ingestion_args(dataset, mode, options)
        return cmd

    @staticmethod
    def _default_ingestion_script(dataset: str, mode: str) -> Optional[Path]:
        dataset = (dataset or "").strip().lower()
        mode = (mode or "").strip().lower()
        # Real-time news ingestion: use dedicated script for all modes
        if dataset == "news_realtime":
            return ROOT_DIR / "scripts" / "ingest_news_realtime.py"
        # Tushare moneyflow (TS source) uses its own ingestion script for both modes
        if dataset == "stock_moneyflow_ts" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_MONEYFLOW_TS
        # Tushare adj_factor uses its own ingestion script for both modes
        if dataset == "adj_factor" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_ADJ_FACTOR
        # Tushare stock_basic uses its own ingestion script (init only)
        if dataset == "stock_basic" and mode in {"init"}:
            return DEFAULT_INGEST_TUSHARE_STOCK_BASIC
        # Tushare index_basic 指数基础信息使用独立脚本（仅 init）
        if dataset == "index_basic" and mode in {"init"}:
            return DEFAULT_INGEST_TUSHARE_INDEX_BASIC
        # Tushare index_daily 指数日线行情使用独立脚本（init + incremental）
        if dataset == "index_daily" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_INDEX_DAILY
        # Tushare stock_st uses its own ingestion script
        if dataset == "stock_st" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_STOCK_ST
        # Tushare bak_basic uses its own ingestion script
        if dataset == "bak_basic" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_BAK_BASIC
        # Tushare daily_basic uses its own ingestion script for both modes
        if dataset == "daily_basic" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_DAILY_BASIC
        # Tushare anns_d 公告数据使用独立脚本（两种模式共用）
        if dataset == "anns_d" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_ANNS_D
        if dataset == "anns_metadata" and mode in {"init", "incremental"}:
            return DEFAULT_SYNC_ANNS_METADATA
        # cyq_perf is engine-managed; cyq_chips remains on the stock-loop legacy
        # script until a separate BY_CODE per-date audit policy is implemented.
        if dataset == "cyq_perf" and mode in {"init", "incremental"}:
            return None
        if dataset == "cyq_chips" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_TUSHARE_CYQ
        # 公告 PDF 下载任务 anns_pdf：使用独立脚本，mode 目前仅使用 init 语义（单次扫描批处理）
        if dataset == "anns_pdf" and mode in {"init", "incremental"}:
            return DEFAULT_DOWNLOAD_ANNS_PDF
        # xtquant pershare_index 使用独立脚本（init + incremental）
        if dataset == "xtquant_pershare_index" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_XTQUANT_PERSHARE_INDEX
        # Weekly aggregation uses dedicated script, both modes
        if dataset == "kline_weekly" and mode in {"init", "incremental"}:
            return DEFAULT_INGEST_WEEKLY_FROM_DAILY
        if mode == "incremental":
            return DEFAULT_INGEST_INCREMENTAL
        if mode == "init" and dataset in {"kline_daily_raw"}:
            return DEFAULT_INGEST_FULL_DAILY_RAW
        if mode == "init" and dataset in {"kline_minute_raw", "minute_1m"}:
            return DEFAULT_INGEST_FULL_MINUTE
        if mode == "rebuild" and dataset in {"adjust_daily", "kline_adjust_daily"}:
            return DEFAULT_ADJUST_REBUILD
        if dataset == "symbol_dim":
            return DEFAULT_SYNC_SYMBOL_DIM
        return None

    @staticmethod
    def _default_ingestion_args(dataset: str, mode: str, options: Dict[str, Any]) -> List[str]:
        args: List[str] = []
        dataset = (dataset or "").strip().lower()
        mode = (mode or "").strip().lower()

        def add_anns_metadata_args(run_mode: str) -> None:
            args.extend(["--mode", run_mode])
            if options.get("start_date"):
                args.extend(["--start-date", str(options["start_date"])])
            if options.get("end_date"):
                args.extend(["--end-date", str(options["end_date"])])
            if options.get("lookback_days"):
                args.extend(["--lookback-days", str(options["lookback_days"])])
            if options.get("source"):
                args.extend(["--source", str(options["source"])])
            if options.get("workers"):
                args.extend(["--workers", str(options["workers"])])
            request_sleep = options.get("request_sleep", options.get("batch_sleep"))
            if request_sleep is not None:
                args.extend(["--request-sleep", str(request_sleep)])
            if options.get("max_retries"):
                args.extend(["--max-retries", str(options["max_retries"])])
            if options.get("audit_jsonl"):
                args.extend(["--audit-jsonl", str(options["audit_jsonl"])])
            if options.get("job_id"):
                args.extend(["--job-id", str(options["job_id"])])

        if mode == "incremental":
            if dataset == "adj_factor":
                # Daily adj_factor ingestion also performs mandatory per-symbol
                # full-history reconciliation inside the dedicated script.
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
                history_options = {
                    "history_reconcile_workers": "--history-reconcile-workers",
                    "history_reconcile_rate_per_minute": "--history-reconcile-rate-per-minute",
                    "history_reconcile_max_pages": "--history-reconcile-max-pages",
                    "history_reconcile_symbol": "--history-reconcile-symbol",
                }
                for option_name, argument_name in history_options.items():
                    option_value = options.get(option_name)
                    if option_value is not None:
                        values = option_value if option_name == "history_reconcile_symbol" and isinstance(option_value, (list, tuple)) else [option_value]
                        for value in values:
                            args += [argument_name, str(value)]
                if options.get("history_reconcile_dry_run"):
                    args += ["--history-reconcile-dry-run"]
            elif dataset == "index_daily":
                # 指数日线行情增量：直接透传起止日期和市场过滤 + job_id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                # index_markets 为字符串数组，拼成逗号分隔列表
                markets = options.get("index_markets")
                if markets:
                    if isinstance(markets, (list, tuple)):
                        markets_val = ",".join(str(m) for m in markets)
                    else:
                        markets_val = str(markets)
                    args += ["--index-markets", markets_val]
                # 默认每批之间休眠 0.13 秒，除非调用方显式覆盖
                sleep_val = options.get("batch_sleep", 0.13)
                args += ["--batch-sleep", str(sleep_val)]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "stock_moneyflow_ts":
                # Tushare moneyflow (TS) 增量：需要起止日期 + job_id，可选 truncate
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "daily_basic":
                # Tushare daily_basic 增量：起止日期 + job_id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "bak_basic":
                # Tushare bak_basic 增量：起止日期 + job_id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "stock_st":
                # Tushare stock_st 增量：起止日期 + job_id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "anns_d":
                # Tushare anns_d 增量：起止日期 + job_id + 可选 batch_sleep
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "anns_metadata":
                add_anns_metadata_args("incremental")
            elif dataset == "cyq_chips":
                # cyq_chips uses ts_code looping in the legacy script; do not
                # route it through the BY_DATE engine without a dedicated audit policy.
                args += ["--mode", "incremental", "--dataset", dataset]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "xtquant_pershare_index":
                # xtquant PershareIndex 增量：起止日期 + workers + job_id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("workers"):
                    args += ["--workers", str(options["workers"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "kline_weekly":
                # Weekly aggregation incremental: just pass mode + date range + job id
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            # Tushare adj_factor incremental: date range + job id
            elif dataset == "adj_factor":
                args += ["--mode", "incremental"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
                else:
                    target = options.get("datasets") or dataset
                    if target:
                        args += ["--datasets", str(target)]
                    if options.get("date"):
                        args += ["--date", str(options["date"])]
                    if options.get("start_date"):
                        args += ["--start-date", str(options["start_date"])]
                    if options.get("exchanges"):
                        args += ["--exchanges", ",".join(options["exchanges"]) if isinstance(options["exchanges"], (list, tuple)) else str(options["exchanges"])]
                    if options.get("batch_size"):
                        args += ["--batch-size", str(options["batch_size"])]
                    # max_empty: 仅当前端显式传入时才透传给脚本；
                    # 否则由 ingest_incremental.py 的默认值决定（当前默认 0，表示不因空天数提前停止）。
                    max_empty = options.get("max_empty")
                    if max_empty is not None:
                        args += ["--max-empty", str(max_empty)]
                    if options.get("job_id"):
                        args += ["--job-id", str(options["job_id"])]
                    # 可选并行度：增量日 K / 分钟 K / 其它基于 ingest_incremental.py 的任务
                    if options.get("workers"):
                        args += ["--workers", str(options["workers"])]
        elif mode == "init":
            if dataset == "stock_basic":
                # Tushare stock_basic 全量：仅需要 job_id / truncate 标记，无起止日期
                args += ["--mode", "init"]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "anns_metadata":
                add_anns_metadata_args("init")
            elif dataset in {"stock_st", "bak_basic", "daily_basic", "anns_d"}:
                # Tushare stock_st / bak_basic / daily_basic / anns_d 全量：需要起止日期 + 可选 truncate/batch_sleep + job_id
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "cyq_chips":
                args += ["--mode", "init", "--dataset", dataset]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "index_daily":
                # 指数日线行情初始化：需要起止日期 + 可选市场过滤 + 批次休眠 + job_id
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                markets = options.get("index_markets")
                if markets:
                    if isinstance(markets, (list, tuple)):
                        markets_val = ",".join(str(m) for m in markets)
                    else:
                        markets_val = str(markets)
                    args += ["--index-markets", markets_val]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "xtquant_pershare_index":
                # xtquant PershareIndex 全量：起止日期 + workers + truncate + job_id
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_sleep"):
                    args += ["--batch-sleep", str(options["batch_sleep"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("workers"):
                    args += ["--workers", str(options["workers"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "anns_pdf":
                # 公告 PDF 下载任务：使用 download_anns_pdf.py，透传 limit/sleep/timeout
                if options.get("limit") is not None:
                    args += ["--limit", str(options["limit"])]
                if options.get("sleep") is not None:
                    args += ["--sleep", str(options["sleep"])]
                if options.get("timeout") is not None:
                    args += ["--timeout", str(options["timeout"])]
                if options.get("retry_failed"):
                    args += ["--retry-failed"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            if dataset in {"kline_daily_raw"}:
                if options.get("exchanges"):
                    args += ["--exchanges", ",".join(options["exchanges"]) if isinstance(options["exchanges"], (list, tuple)) else str(options["exchanges"])]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_size"):
                    args += ["--batch-size", str(options["batch_size"])]
                if options.get("limit_codes"):
                    args += ["--limit-codes", str(options["limit_codes"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
                if options.get("workers"):
                    args += ["--workers", str(options["workers"])]
            elif dataset in {"kline_minute_raw", "minute_1m"}:
                if options.get("exchanges"):
                    args += [
                        "--exchanges",
                        ",".join(options["exchanges"]) if isinstance(options["exchanges"], (list, tuple)) else str(options["exchanges"]),
                    ]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("batch_size"):
                    args += ["--batch-size", str(options["batch_size"])]
                if options.get("limit_codes"):
                    args += ["--limit-codes", str(options["limit_codes"])]
                if options.get("max_empty"):
                    args += ["--max-empty", str(options["max_empty"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
                if options.get("workers"):
                    args += ["--workers", str(options["workers"])]
            elif dataset == "stock_moneyflow_ts":
                # Tushare moneyflow (TS) 初始化：需要起止日期 + job_id，可选 truncate
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "kline_weekly":
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
            elif dataset == "adj_factor":
                # Tushare adj_factor init: date range + optional truncate + job id
                args += ["--mode", "init"]
                if options.get("start_date"):
                    args += ["--start-date", str(options["start_date"])]
                if options.get("end_date"):
                    args += ["--end-date", str(options["end_date"])]
                if options.get("truncate"):
                    args += ["--truncate"]
                if options.get("job_id"):
                    args += ["--job-id", str(options["job_id"])]
        elif mode == "rebuild" and dataset in {"adjust_daily", "kline_adjust_daily"}:
            which = options.get("which") or "both"
            args += ["--which", str(which)]
            if options.get("exchanges"):
                args += ["--exchanges", ",".join(options["exchanges"]) if isinstance(options["exchanges"], (list, tuple)) else str(options["exchanges"])]
            if options.get("start_date"):
                args += ["--start-date", str(options["start_date"])]
            if options.get("end_date"):
                args += ["--end-date", str(options["end_date"])]
            if options.get("batch_size"):
                args += ["--batch-size", str(options["batch_size"])]
            if options.get("workers"):
                args += ["--workers", str(options["workers"])]
            if options.get("truncate"):
                args += ["--truncate"]
            if options.get("job_id"):
                args += ["--job-id", str(options["job_id"])]
        # Append session-level bulk tuning flag by default unless explicitly disabled。
        # 对于部分与数据库批量写入无关的辅助脚本（例如 anns_pdf 的文件下载，
        # 以及无需会话级调优的简单全量任务 index_basic / index_daily / cyq_chips），不需要也不支持该参数。
        use_bulk = options.get("bulk_session_tune")
        if dataset not in {"anns_pdf", "index_basic", "index_daily", "cyq_chips"}:
            if use_bulk is None or bool(use_bulk):
                args.append("--bulk-session-tune")
        
        if dataset == "symbol_dim":
            # Special case for symbol_dim sync (usually mode="init" or "incremental" both work the same)
            if options.get("exchanges"):
                val = options["exchanges"]
                args += ["--exchanges", ",".join(val) if isinstance(val, (list, tuple)) else str(val)]
            if options.get("job_id"):
                args += ["--job-id", str(options["job_id"])]

        return args

    # ------------------------------------------------------------------
    # process execution
    def _run_testing_process(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        cmd: List[str],
        output_path: Path,
    ) -> None:
        start_ts = _now()
        self._insert_testing_run(run_id, schedule_id, triggered_by, start_ts)
        log_lines: List[str] = []
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, check=False, encoding="utf-8", errors="replace")
            log_lines.append(proc.stdout)
            log_lines.append(proc.stderr)
            status = "success" if proc.returncode == 0 else "failed"
            summary: Dict[str, Any] = {"returncode": proc.returncode}
            detail: Dict[str, Any] = {"command": cmd}
            if output_path.exists():
                try:
                    with open(output_path, "r", encoding="utf-8") as fin:
                        data = json.load(fin)
                        summary.update(data.get("summary") or {})
                        detail["results_path"] = str(output_path)
                except Exception as exc:  # noqa: BLE001
                    detail["summary_error"] = str(exc)
            else:
                detail["results_path"] = str(output_path)
            self._complete_testing_run(
                run_id,
                status,
                finish_ts=_now(),
                summary=summary,
                detail=detail,
                log="\n".join([line for line in log_lines if line]),
            )
            if schedule_id:
                self._update_testing_schedule(schedule_id, last_run=start_ts, last_status=status, last_error=None)
        except Exception as exc:  # noqa: BLE001
            self._complete_testing_run(
                run_id,
                "failed",
                finish_ts=_now(),
                summary={"error": str(exc)},
                detail={"command": cmd},
                log="\n".join([line for line in log_lines if line]),
            )
            if schedule_id:
                self._update_testing_schedule(schedule_id, last_run=start_ts, last_status="failed", last_error=str(exc))

    def _run_sw_sector_composite_sync(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """顺序同步申万三张原始表: classify(全量) → member(全量) → daily(按mode).

        每个子数据集有自己的 ingestion_jobs 行（通过 sub_job_ids），
        任务监视器可以单独看到各数据集的进度。
        """
        import datetime as _dt
        import logging
        _logger = logging.getLogger(__name__)

        start_ts = _now()
        sub_job_ids = options.get("sub_job_ids", [])

        start_date = None
        end_date = None
        if options.get("start_date"):
            try:
                start_date = _dt.date.fromisoformat(str(options["start_date"]))
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)
        if options.get("end_date"):
            try:
                end_date = _dt.date.fromisoformat(str(options["end_date"]))
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)

        # 子数据集: (name, mode_override)
        # classify/member 全量采集；member 按正式非破坏性合同保留旧历史。
        # daily 跟随用户选择的 mode，不以成员刷新成功作为采集前提。
        sub_datasets = [
            ("sw_index_classify", "init"),
            ("sw_index_member", "init"),
            ("sw_daily", mode),
        ]

        overall_status = "success"
        failures = []
        try:
            engine = TushareSyncEngine()
            for i, (ds_name, ds_mode) in enumerate(sub_datasets):
                child_job_id = None
                if i < len(sub_job_ids):
                    try:
                        child_job_id = uuid.UUID(sub_job_ids[i])
                    except Exception as exc:
                        _logger.error("unexpected error: %s", exc)

                # 标记子 job 为 running
                if child_job_id:
                    try:
                        self._execute(
                            "UPDATE market.ingestion_jobs SET status='running', started_at=NOW() WHERE job_id=%s",
                            (child_job_id,),
                        )
                    except Exception as exc:
                        _logger.error("sw_sector: failed to mark child job %s as running: %s", child_job_id, exc)

                spec = DATASET_REGISTRY.get(ds_name)
                if spec is None:
                    raise RuntimeError(f"DatasetSpec '{ds_name}' not found in DATASET_REGISTRY")
                _logger.info("sw_sector composite: syncing %s (mode=%s)", ds_name, ds_mode)
                try:
                    result = engine.sync(
                        spec=spec, mode=ds_mode,
                        start_date=start_date, end_date=end_date,
                        job_id=child_job_id,
                    )
                except Exception as exc:
                    _logger.exception("sw_sector child %s failed", ds_name)
                    result = SyncResult(ds_name, ds_mode, child_job_id or run_id,
                                        failed_batches=1, error=f"{type(exc).__name__}: {exc}")

                failure = None
                if not result.ok:
                    overall_status = "failed"
                    failure = f"{ds_name}: {getattr(result, 'error', None) or 'source batches failed'}"
                    failures.append(failure)

                coverage = None
                retry_reason = None
                if ds_name == "sw_daily" and result.ok:
                    try:
                        coverage = self._sw_daily_level_coverage(end_date)
                    except Exception as exc:  # noqa: BLE001
                        coverage = {
                            "status": "unavailable",
                            "error": f"{type(exc).__name__}: {exc}",
                        }
                    retry_reason = self._sw_daily_retry_reason(result.inserted_rows, coverage)
                    if retry_reason:
                        _logger.warning(
                            "sw_sector: sw_daily publish incomplete (%s); "
                            "recording warning and scheduling delayed retry",
                            retry_reason,
                        )
                        self._schedule_delayed_retry(
                            "sw_sector",
                            mode,
                            delay_minutes=60,
                            reason=retry_reason,
                        )

                # 更新子 job 完成状态
                if child_job_id:
                    child_status = "success" if result.ok else "failed"
                    try:
                        child_summary = {
                            "inserted_rows": result.inserted_rows,
                            "dataset": ds_name,
                            "mode": ds_mode,
                        }
                        if failure:
                            child_summary["error"] = failure
                        if coverage is not None:
                            child_summary["level_coverage"] = coverage
                            child_summary["coverage_warning"] = retry_reason is not None
                        summary_patch = json.dumps(child_summary, ensure_ascii=False, default=str)
                        self._execute(
                            """UPDATE market.ingestion_jobs
                                  SET status=%s, finished_at=NOW(),
                                      summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                                WHERE job_id=%s""",
                            (child_status, summary_patch, child_job_id),
                        )
                    except Exception as exc:
                        _logger.error("unexpected error: %s", exc)

                # A member refresh failure must not hide independently
                # published quotes. Keep each child's genuine outcome and the
                # failed aggregate; existing validated catalog facts remain
                # available to the quote collector's own normal contract.

        except Exception as exc:
            overall_status = "failed"
            failures.append(f"sw_sector: {type(exc).__name__}: {exc}")
            _logger.exception("sw_sector composite sync error: %s", exc)

        # 更新父 job (由 _scheduled_ingestion_run 预创建的 sw_sector job)
        parent_job_id = options.get("job_id")
        if parent_job_id:
            try:
                pjid = uuid.UUID(str(parent_job_id))
                self._execute(
                    """UPDATE market.ingestion_jobs SET status=%s, started_at=COALESCE(started_at, %s),
                       finished_at=NOW(), summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                       WHERE job_id=%s""",
                    (overall_status, start_ts, json.dumps({"errors": failures,
                        "error": "; ".join(failures) or None}, ensure_ascii=False), pjid),
                )
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=overall_status,
                last_error="; ".join(failures) or None,
            )

    def _sw_daily_level_coverage(
        self,
        requested_end_date: Optional[dt.date],
    ) -> Dict[str, Any]:
        """Return published SW2021 L1/L2 close coverage for one trading day.

        The result is observability for the existing ``sw_sector`` job, not a
        new blocking gate.  A missing L1 row schedules the existing delayed
        retry while the composite job keeps its normal success semantics.
        """

        rows = self._fetchall(
            """
            WITH target AS (
                SELECT MAX(cal_date)::date AS trade_date
                  FROM market.trading_calendar
                 WHERE is_trading = TRUE
                   AND cal_date <= COALESCE(%s::date, CURRENT_DATE)
            )
            SELECT target.trade_date,
                   classify.level,
                   COUNT(*)::integer AS expected,
                   COUNT(daily.ts_code) FILTER (
                       WHERE daily.close IS NOT NULL
                   )::integer AS present,
                   COALESCE(
                       ARRAY_AGG(classify.index_code ORDER BY classify.index_code)
                           FILTER (
                               WHERE daily.ts_code IS NULL OR daily.close IS NULL
                           ),
                       ARRAY[]::text[]
                   ) AS missing_codes
              FROM target
              JOIN market.sw_index_classify AS classify
                ON classify.level IN ('L1', 'L2')
               AND classify.src = 'SW2021'
               AND classify.is_pub = '1'
              LEFT JOIN market.sw_daily AS daily
                ON daily.ts_code = classify.index_code
               AND daily.trade_date = target.trade_date
             GROUP BY target.trade_date, classify.level
             ORDER BY classify.level
            """,
            (requested_end_date,),
        )
        levels: Dict[str, Dict[str, Any]] = {}
        trade_date = None
        for row in rows:
            trade_date = row.get("trade_date") or trade_date
            level = str(row.get("level") or "").upper()
            if not level:
                continue
            levels[level] = {
                "expected": int(row.get("expected") or 0),
                "present": int(row.get("present") or 0),
                "missing_codes": sorted(str(code) for code in (row.get("missing_codes") or [])),
            }
        return {
            "status": "ok",
            "trade_date": trade_date,
            "levels": levels,
        }

    @staticmethod
    def _sw_daily_retry_reason(
        inserted_rows: int,
        coverage: Optional[Dict[str, Any]],
    ) -> Optional[str]:
        """Describe why the non-blocking SW daily delayed retry is needed."""

        if int(inserted_rows or 0) == 0:
            return "sw_daily_zero_rows_provider_not_ready"
        if not coverage or coverage.get("status") != "ok":
            return "sw_daily_l1_coverage_unavailable"
        l1 = dict((coverage.get("levels") or {}).get("L1") or {})
        expected = int(l1.get("expected") or 0)
        present = int(l1.get("present") or 0)
        if expected != _SW2021_L1_PUBLISHED_COUNT or present != expected:
            trade_date = coverage.get("trade_date") or "unknown"
            return (
                "sw_daily_l1_incomplete "
                f"trade_date={trade_date} catalog_expected={expected} "
                f"present={present} required={_SW2021_L1_PUBLISHED_COUNT}"
            )
        return None

    def _run_sector_data_build(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Build sector_data via SectorDataBuilder (post-processing dataset).

        sector_data 依赖 sw_index_member + sw_daily + moneyflow_ts 三张表。
        - init: 用户指定 start_date/end_date，全量构建
        - incremental: 定向消费来源修订日期，再追加 (sector_data.max+1 ~ ready_end)
        """
        import datetime as _dt
        import logging
        _logger = logging.getLogger(__name__)

        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None

        start_date = None
        end_date = None
        status = "success"
        rows = 0
        error_msg: Optional[str] = None
        delayed = False
        audit_start: Optional[_dt.date] = None
        audit_end: Optional[_dt.date] = None
        repaired_dates: List[str] = []
        revision_errors: Dict[str, str] = {}
        deferred_revisions = 0
        try:
            # Parse inside the guarded job boundary: malformed input must
            # fail this job rather than silently become an automatic rebuild.
            if options.get("start_date"):
                start_date = _dt.date.fromisoformat(str(options["start_date"]))
            if options.get("end_date"):
                end_date = _dt.date.fromisoformat(str(options["end_date"]))
            if (start_date is None) != (end_date is None) or (
                start_date is not None and end_date is not None and start_date > end_date
            ):
                raise ValueError("sector_data exact repair requires an ordered start_date/end_date pair")
            # 标记 job 为 running
            if job_id is not None:
                try:
                    self._execute(
                        "UPDATE market.ingestion_jobs SET status='running', started_at=NOW(), finished_at=NULL WHERE job_id=%s",
                        (job_id,),
                    )
                except Exception as exc:
                    _logger.error("failed to mark job %s as running: %s", job_id, exc)

            from ..services.sector_data_builder import SectorDataBuilder
            builder = SectorDataBuilder()

            if mode == "init":
                if start_date is None or end_date is None:
                    raise ValueError("sector_data init requires start_date and end_date")
                _logger.info("sector_data init: building %s ~ %s", start_date, end_date)
                rows = builder.build_range(start_date, end_date)
                audit_start, audit_end = start_date, end_date
            elif start_date is not None and end_date is not None:
                # A dated repair must fix that partition, not drain unrelated
                # source-revision history or infer its range from global MAX.
                rows = builder.build_range(start_date, end_date)
                audit_start, audit_end = start_date, end_date
            else:
                # incremental: 自动推断日期范围
                latest_sector = self._query_max_date("market.sector_data", "trade_date")
                latest_sw = self._query_max_date("market.sw_daily", "trade_date")
                latest_mf = self._query_max_date("market.moneyflow_ts", "trade_date")
                if not latest_sw or not latest_mf:
                    raise ValueError("依赖表 sw_daily 或 moneyflow_ts 无数据，无法增量构建 sector_data")

                auto_end = min(latest_sw, latest_mf)
                # 上游就绪检查：确保 sw_daily 和 moneyflow_ts 已更新到最新交易日
                latest_trading = self._latest_completed_trading_day()
                if latest_trading:
                    upstream_unready = []
                    if latest_sw < latest_trading:
                        upstream_unready.append(
                            f"sw_daily (max={latest_sw}, expected={latest_trading})"
                        )
                    if latest_mf < latest_trading:
                        upstream_unready.append(
                            f"moneyflow_ts (max={latest_mf}, expected={latest_trading})"
                        )
                    if upstream_unready:
                        _logger.warning(
                            "sector_data: upstream not ready — %s. Scheduling delayed retry.",
                            "; ".join(upstream_unready),
                        )
                        # Schedule a 30-minute delayed retry (up to 3 cascade
                        # retries covered by auto-retry at 23:00).
                        delayed_attempt = options.get("delayed_attempt", 0)
                        if delayed_attempt < 3:
                            retry_opts = options.copy()
                            retry_opts["delayed_attempt"] = delayed_attempt + 1
                            retry_opts["job_id"] = job_id_str
                            self._schedule_delayed_retry(
                                "sector_data", mode, delay_minutes=30,
                                reason=f"upstream not ready: {'; '.join(upstream_unready)}",
                                options=retry_opts,
                            )
                            status = "delayed"
                            delayed = True
                            error_msg = (
                                f"upstream not ready (attempt {delayed_attempt + 1}/3): "
                                + "; ".join(upstream_unready)
                            )
                        else:
                            # The persistent dated target remains retryable.
                            # Publication waiting is not a producer exception.
                            status, delayed = "delayed", True
                            error_msg = "upstream not ready: " + "; ".join(upstream_unready)

                if not delayed:
                    if latest_sector:
                        auto_start = latest_sector + _dt.timedelta(days=1)
                    else:
                        auto_start = _dt.date(2018, 8, 1)
                    if auto_start > auto_end:
                        _logger.info("sector_data incremental: already up-to-date (max=%s)", latest_sector)
                    else:
                        _logger.info("sector_data incremental: building %s ~ %s", auto_start, auto_end)
                        rows += builder.build_range(auto_start, auto_end)
                        audit_start, audit_end = auto_start, auto_end
                        self._audit_sector_build(
                            dataset="sector_data", job_id=job_id, start_date=auto_start, end_date=auto_end,
                            data_source="sector_builder", metadata={"mode": mode, "repair_kind": "append"},
                        )
                        audit_start = audit_end = None

                # Current appends have priority. Preserve failed historical
                # revisions in the durable queue and expose partial completion,
                # rather than allowing an old PIT error to starve every day.
                pending = sorted((day for day in builder.pending_dates(auto_end)
                                  if latest_sector is not None and day <= latest_sector), reverse=True)
                deferred_revisions = max(0, len(pending) - 10)
                for day in sorted(pending[:10]):
                    try:
                        changed_rows = builder.build_date(day)
                        rows += changed_rows
                        self._audit_sector_build(
                            dataset="sector_data", job_id=job_id, start_date=day, end_date=day,
                            data_source="sector_builder",
                            metadata={"mode": mode, "rows": changed_rows, "repair_kind": "source_revision"},
                        )
                        repaired_dates.append(day.isoformat())
                    except Exception as exc:
                        revision_errors[day.isoformat()] = str(exc)
                if not delayed and (revision_errors or deferred_revisions):
                    status = "partial"
                    error_msg = json.dumps({"source_revision_errors": revision_errors,
                                           "deferred_revision_count": deferred_revisions}, ensure_ascii=False)

            # 标记 job 状态（delayed 不标记为 success）
            if not delayed and audit_start is not None:
                self._audit_sector_build(
                    dataset="sector_data", job_id=job_id, start_date=audit_start, end_date=audit_end,
                    data_source="sector_builder", metadata={"mode": mode, "rows": rows},
                )
            if job_id is not None and delayed:
                try:
                    summary_patch = json.dumps(
                        {
                            "dataset": "sector_data",
                            "mode": mode,
                            "delay_reason": error_msg,
                            "delayed_attempt": options.get("delayed_attempt", 0),
                            "source_revision_dates": repaired_dates,
                        },
                        ensure_ascii=False,
                        default=str,
                    )
                    self._execute(
                        """UPDATE market.ingestion_jobs
                              SET status='delayed', finished_at=NOW(),
                                  summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                            WHERE job_id=%s""",
                        (summary_patch, job_id),
                    )
                except Exception as exc:
                    _logger.error("failed to mark delayed sector_data job %s: %s", job_id, exc)
            if job_id is not None and not delayed:
                try:
                    summary_patch = json.dumps(
                        {"inserted_rows": rows, "dataset": "sector_data", "mode": mode,
                         "source_revision_dates": repaired_dates, "source_revision_errors": revision_errors,
                         "deferred_revision_count": deferred_revisions,
                         "error": error_msg, "delay_reason": None},
                        ensure_ascii=False, default=str,
                    )
                    self._execute(
                        """UPDATE market.ingestion_jobs
                              SET status=%s, finished_at=NOW(),
                                  summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                            WHERE job_id=%s""",
                        (status, summary_patch, job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)

        except Exception as exc:
            source_pending = getattr(exc, "source_pending", False) is True and mode == "incremental"
            status = "delayed" if source_pending else "failed"
            error_msg = str(exc)
            if source_pending:
                _logger.warning("sector_data source pending: %s", exc)
                if options.get("delayed_attempt", 0) < 3:
                    self._schedule_delayed_retry("sector_data", mode, delay_minutes=30,
                        reason=error_msg, options={**options, "delayed_attempt": options.get("delayed_attempt", 0)+1})
            else:
                _logger.exception("sector_data build error: %s", exc)
            if job_id is not None:
                try:
                    self._execute(
                        """UPDATE market.ingestion_jobs
                              SET status=%s, finished_at=NOW(),
                                  summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                            WHERE job_id=%s""",
                        (status, json.dumps({"error": error_msg}, ensure_ascii=False), job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)

        # 写 ingestion_logs（成功和失败都写）
        self._log_ingestion_run(
            job_id or run_id,
            schedule_id,
            triggered_by,
            start_ts,
            status,
            {"dataset": "sector_data", "mode": mode, "rows": rows, "source_revision_dates": repaired_dates},
            {},
            [],
            error=error_msg,
        )

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=status, last_error=error_msg,
            )

    def _query_max_date(self, table: str, date_col: str):
        """Query MAX(date_col) from a table. Returns date or None if table is empty."""
        with _get_conn(self._db_cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT MAX({date_col})::date FROM {table}")
                row = cur.fetchone()
                return row[0] if row and row[0] else None

    def _recent_trading_floor(self, count: int) -> Optional[dt.date]:
        rows = self._fetchall(
            """
            SELECT cal_date
            FROM market.trading_calendar
            WHERE is_trading = TRUE AND cal_date <= CURRENT_DATE
            ORDER BY cal_date DESC
            LIMIT %s
            """,
            (count,),
        )
        if not rows:
            return None
        value = rows[-1].get("cal_date")
        return value if isinstance(value, dt.date) else dt.date.fromisoformat(str(value))

    @staticmethod
    def _extract_cmd_arg(cmd: List[str], flag: str) -> Optional[str]:
        try:
            idx = cmd.index(flag)
        except ValueError:
            return None
        if idx + 1 >= len(cmd):
            return None
        return str(cmd[idx + 1])

    @staticmethod
    def _parse_cmd_date(value: Optional[str]) -> Optional[dt.date]:
        if not value:
            return None
        parts = str(value).split("-")
        if len(parts) != 3 or not all(part.isdigit() for part in parts):
            return None
        year, month, day = (int(part) for part in parts)
        if not (1 <= month <= 12 and 1 <= day <= 31):
            return None
        return dt.date(year, month, day)

    def _audit_sector_build(self, **kwargs) -> None:
        """Never turn missing refresh evidence into a successful sector job."""
        try:
            if not self._record_refresh_audit_from_table_range(**kwargs):
                raise RuntimeError("sector_data refresh audit is not ready")
        except Exception:
            # build_date clears its dependency queue atomically. If the separate
            # refresh audit fails, retain an explicit retry date instead of
            # letting the physical MAX cursor hide this failure permanently.
            from ..services.sector_data_repair import _MARK_SQL

            start, end = kwargs["start_date"], kwargs["end_date"]
            dates = [start] if start == end else [row["cal_date"] for row in self._fetchall(
                "SELECT cal_date FROM market.trading_calendar WHERE is_trading=TRUE "
                "AND cal_date BETWEEN %s AND %s ORDER BY cal_date", (start, end),
            )]
            if dates:
                self._execute(_MARK_SQL, ("sector_refresh_audit", dates))
            raise

    def _record_refresh_audit_from_table_range(
        self,
        *,
        dataset: str,
        job_id: Optional[uuid.UUID],
        start_date: Optional[dt.date],
        end_date: Optional[dt.date],
        data_source: str,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Write per-date readiness rows and return whether every date is ready."""
        if start_date is None or end_date is None or start_date > end_date:
            return False
        info = DATASET_TABLE_MAP.get(dataset)
        if info is None:
            return False
        table_name, date_col = info
        if dataset == "kline_minute_raw":
            floor = self._recent_trading_floor(30)
            if floor is not None and start_date < floor:
                start_date = floor
        quality_projection = ""
        if dataset == "daily_basic":
            quality_projection = """,
                   COUNT(*) FILTER (
                       WHERE turnover_rate_f IS NOT NULL
                         AND turnover_rate_f::text NOT IN ('NaN', 'Infinity', '-Infinity')
                   )::bigint AS required_turnover_rate_f_count,
                   COUNT(*) FILTER (
                       WHERE volume_ratio IS NOT NULL
                         AND volume_ratio::text NOT IN ('NaN', 'Infinity', '-Infinity')
                   )::bigint AS required_volume_ratio_count"""
        # Raw observations already aggregate each date for cross-provider
        # completeness. Reuse their counts/maxima rather than scan the range twice.
        rows = [] if dataset in _GO_INCREMENTAL_DATASETS else self._fetchall(
            f"""
            SELECT {date_col}::date AS trade_date,
                   COUNT(*)::bigint AS row_count,
                   MAX({date_col}) AS data_max_at
                   {quality_projection}
            FROM {table_name}
            WHERE {date_col} >= %s
              AND {date_col} < %s
            GROUP BY {date_col}::date
            """,
            (start_date, end_date + dt.timedelta(days=1)),
        )
        counts = {r["trade_date"]: int(r["row_count"] or 0) for r in rows}
        max_at = {r["trade_date"]: r.get("data_max_at") for r in rows}
        daily_basic_required_counts = {
            r["trade_date"]: {
                "turnover_rate_f": int(r.get("required_turnover_rate_f_count") or 0),
                "volume_ratio": int(r.get("required_volume_ratio_count") or 0),
            }
            for r in rows
            if dataset == "daily_basic"
        }
        target_dates = self._fetchall(
            """
            SELECT cal_date
            FROM market.trading_calendar
            WHERE is_trading = TRUE
              AND cal_date >= %s
              AND cal_date <= %s
            ORDER BY cal_date
            """,
            (start_date, end_date),
        )
        repo = DataRefreshAuditRepository()
        base_metadata = dict(metadata or {})
        base_metadata.update({"audit_from_target_table": True, "table": table_name})
        all_ready = bool(target_dates)
        superseded = False
        with _get_conn(self._db_cfg) as conn:
            for row in target_dates:
                trade_date = row.get("cal_date")
                completeness = None
                if dataset in _GO_INCREMENTAL_DATASETS:
                    row_count, data_max_at, completeness = self._raw_date_observation(dataset, trade_date)
                else:
                    row_count = int(counts.get(trade_date, 0))
                    data_max_at = max_at.get(trade_date)
                if not isinstance(data_max_at, dt.datetime):
                    data_max_at = None
                row_metadata = dict(base_metadata)
                quality_status = "ok"
                failure_category = None
                if dataset in _GO_INCREMENTAL_DATASETS and row_count > 0:
                    row_metadata["raw_date_completeness"] = completeness
                    if completeness["expected_symbols"] <= 0 or completeness["incomplete_symbols"]:
                        quality_status = "low_coverage"
                        failure_category = "raw_traded_date_incomplete"
                if dataset == "daily_basic" and row_count > 0:
                    required_counts = daily_basic_required_counts.get(
                        trade_date,
                        {"turnover_rate_f": 0, "volume_ratio": 0},
                    )
                    fields = {
                        field: {
                            "finite_count": required_counts[field],
                            "row_count": row_count,
                            "ratio": required_counts[field] / row_count,
                            "required_ratio": 0.95,
                        }
                        for field in ("turnover_rate_f", "volume_ratio")
                    }
                    # Keep the v1 turnover receipt for older health readers while
                    # persisting the complete two-field contract for current audits.
                    row_metadata["required_field_coverage"] = {
                        "schema_version": "daily_basic_required_field_coverage_v1",
                        "field": "turnover_rate_f",
                        **fields["turnover_rate_f"],
                    }
                    row_metadata["required_field_coverages"] = {
                        "schema_version": "daily_basic_required_field_coverages_v2",
                        "fields": fields,
                    }
                    if any(value["ratio"] < 0.95 for value in fields.values()):
                        quality_status = "low_coverage"
                        failure_category = "required_field_low_coverage"
                if row_count > 0 and quality_status == "ok":
                    write = repo.record_success
                    details = {"row_count": row_count, "data_max_at": data_max_at}
                else:
                    error_message = f"{dataset} has 0 rows in {table_name} for {trade_date}"
                    if row_count > 0 and dataset in _GO_INCREMENTAL_DATASETS:
                        error_message = f"{dataset}/{trade_date}: {row_metadata['raw_date_completeness']}"
                    elif row_count > 0:
                        coverages = row_metadata["required_field_coverages"]["fields"]
                        failing = [
                            (field, value)
                            for field, value in coverages.items()
                            if value["ratio"] < value["required_ratio"]
                        ]
                        coverage_text = "; ".join(
                            f"field={field} finite_count={value['finite_count']} "
                            f"row_count={row_count} ratio={value['ratio']:.6f} required=0.950000"
                            for field, value in failing
                        )
                        error_message = (
                            "daily_basic required field coverage is below contract: "
                            f"trade_date={trade_date} {coverage_text}"
                        )
                    write = repo.record_failure
                    details = {"error_message": error_message, "failure_category": failure_category or "empty_invalid"}
                try:
                    write(dataset=dataset, trade_date=trade_date, job_id=str(job_id) if job_id else None,
                          data_source=data_source, metadata=row_metadata, written_rows=row_count,
                          quality_status=quality_status if row_count > 0 else "empty_invalid", conn=conn, **details)
                except GoAuditSuperseded as exc:
                    # Finish uncovered dates, but never signal ownership of this range.
                    _logger.info("%s", exc)
                    superseded = True
                else:
                    if row_count <= 0 or quality_status != "ok":
                        all_ready = False
        if superseded and all_ready and not base_metadata.get("audit_reconcile"):
            raise GoAuditSuperseded(f"{dataset}: newer evidence takes precedence over {job_id}")
        return all_ready and not superseded

    def _raw_date_completeness(self, dataset: str, trade_date: dt.date) -> Dict[str, int]:
        """Bounded cross-provider key/bar evidence; never a full-history scan."""
        return self._raw_date_observation(dataset, trade_date)[2]

    def _raw_date_observation(
        self, dataset: str, trade_date: dt.date, *, include_details: bool = False,
    ) -> Tuple[int, Optional[dt.datetime], Dict[str, int]]:
        """Observe raw totals and the existing 1m completeness contract once."""
        from backend.services.data_integrity.stock_scope import filter_stock_rows, is_excluded_stock_code

        # Keep hypertable scans independently time-prunable. Joining them
        # together can produce a nested-loop scan over thousands of chunks.
        daily_rows = self._fetchall(
            """SELECT ts_code,volume_hand,volume_shares,
                (open_li IS NULL OR high_li IS NULL OR low_li IS NULL OR close_li IS NULL
                 OR volume_hand IS NULL OR amount_li IS NULL OR open_li<=0 OR low_li<=0
                 OR high_li<low_li OR open_li NOT BETWEEN low_li AND high_li
                 OR close_li NOT BETWEEN low_li AND high_li OR volume_hand<0 OR amount_li<0
                 OR volume_shares<0) AS invalid_fact
                FROM market.kline_daily_raw WHERE trade_date=%s AND adjust_type='none'""",
            (trade_date,),
        )
        daily_rows = filter_stock_rows(daily_rows)
        daily = {str(row["ts_code"]).strip(): row for row in daily_rows}
        if dataset == "kline_daily_raw":
            # Daily runs before minute collection. A minute-derived denominator
            # is empty then, and falsely rejects an otherwise complete daily day.
            # Use the same date-valid provider directory as dispatch, never the
            # PIT buy pool. Only unambiguous full-day suspension can excuse an
            # absent quote; missing/invalid traded facts remain incomplete.
            population = {code for code in self._go_provider_codes(trade_date, trade_date)
                          if not is_excluded_stock_code(code)}
            from backend.data_service.suspension_day_authority import full_day_keys
            suspension_rows = self._fetchall(
                """SELECT ts_code,trade_date,suspend_type,suspend_timing FROM market.suspend_d
                    WHERE trade_date=%s""", (trade_date,))
            suspended = {symbol for symbol, _day in full_day_keys(filter_stock_rows(suspension_rows), required_dates=(trade_date,))}
            expected = population - suspended
            missing_codes = sorted(expected.difference(daily))
            invalid_codes = sorted(code for code, row in daily.items() if row["invalid_fact"]
                or (code in suspended and ((row["volume_hand"] or 0)>0 or (row["volume_shares"] or 0)>0)))
            incomplete = len(missing_codes) + len(invalid_codes)
            coverage = {"expected_symbols": len(expected), "incomplete_symbols": incomplete}
            if include_details:
                coverage.update(missing_symbols=missing_codes, invalid_symbols=invalid_codes,
                                expected_symbol_keys=sorted(expected), legal_na_symbols=sorted(population & suspended))
            return len(daily_rows), None, coverage
        day_start = dt.datetime.combine(trade_date, dt.time.min, tzinfo=_CN_TZ)
        minute_rows = self._fetchall(
            """SELECT ts_code,freq,COUNT(*) FILTER (WHERE
                (trade_time AT TIME ZONE 'Asia/Shanghai')::time NOT IN (TIME '09:00',TIME '09:30')) AS bars,
                MAX(trade_time) AS data_max_at,
                BOOL_OR(volume_hand > 0 OR volume_shares > 0) AS traded,
                COUNT(*) FILTER (WHERE
                  (trade_time AT TIME ZONE 'Asia/Shanghai')::time NOT IN (TIME '09:00',TIME '09:30') AND (NOT (
                    ((trade_time AT TIME ZONE 'Asia/Shanghai')::time BETWEEN TIME '09:31' AND TIME '11:30') OR
                    ((trade_time AT TIME ZONE 'Asia/Shanghai')::time BETWEEN TIME '13:01' AND TIME '15:00'))
                    OR EXTRACT(SECOND FROM trade_time)<>0
                    OR open_li IS NULL OR high_li IS NULL OR low_li IS NULL OR close_li IS NULL
                    OR volume_hand IS NULL OR amount_li IS NULL
                    OR open_li <= 0 OR low_li <= 0 OR high_li <= 0 OR close_li <= 0
                    OR high_li<low_li OR open_li NOT BETWEEN low_li AND high_li
                    OR close_li NOT BETWEEN low_li AND high_li
                    OR volume_hand < 0 OR amount_li < 0 OR volume_shares<0)) AS bad_bars
              FROM market.kline_minute_raw
             WHERE trade_time >= %s AND trade_time < %s AND freq='1m' AND adjust_type='none'
             GROUP BY ts_code,freq""",
            (day_start, day_start + dt.timedelta(days=1)),
        )
        # Old unsupported-board facts remain stored, but never enter completion
        # population after their collection has been disabled.
        minute_rows = filter_stock_rows(minute_rows)
        minute = {str(row["ts_code"]).strip(): row for row in minute_rows if row["freq"] == "1m"}
        expected = {code for code, row in daily.items()
                    if (row["volume_hand"] or 0) > 0 or (row["volume_shares"] or 0) > 0}
        missing_codes = sorted(code for code in expected if code not in minute or minute[code]["bars"] != 240)
        invalid_codes = sorted(code for code in expected if code in minute and minute[code]["bad_bars"] > 0)
        incomplete = len(set(missing_codes) | set(invalid_codes))
        row_count = sum(int(row["bars"]) for row in minute_rows)
        data_max_at = max((row["data_max_at"] for row in minute_rows
                           if row["data_max_at"] is not None), default=None)
        coverage = {"expected_symbols": len(expected), "incomplete_symbols": incomplete}
        if include_details:
            coverage.update(missing_symbols=missing_codes, invalid_symbols=invalid_codes,
                            expected_symbol_keys=sorted(expected), legal_na_symbols=[])
        return row_count, data_max_at, coverage

    def _retry_range_for_health_failure(
        self,
        dataset: str,
        *,
        target_date: Optional[dt.date],
        failure_category: Optional[str],
    ) -> Tuple[Optional[dt.date], Optional[dt.date]]:
        """A dated failure repairs that date, never a cursor-derived history scan."""

        if target_date is not None:
            return target_date, target_date
        return self._compute_auto_range(dataset)

    def _run_data_freshness_check(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """18:30 执行：检查所有数据集的完整性（新鲜度+行数+间隙）并生成报警."""
        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None
        job_status = "success"

        try:
            # 标记 job 为 running
            if job_id is not None:
                try:
                    self._execute(
                        "UPDATE market.ingestion_jobs SET status='running', started_at=NOW() WHERE job_id=%s",
                        (job_id,),
                    )
                except Exception as exc:
                    _logger.error("failed to mark job %s as running: %s", job_id, exc)

            # 1. Prefer refresh-audit checks; only fall back to direct tables
            # for datasets that do not have audit rows yet.
            checker = AuditBackedDataHealthChecker(self._db_cfg)
            check_results = checker.check_all()

            # 2. 汇总结果 (compatible with existing summary format)
            results = []
            stale: List[str] = []
            for r in check_results:
                results.append(r.summary())
                if r.status not in ("ok",):
                    stale.append(r.dataset)

            expected_date = check_results[0].expected_date if check_results else None
            suspend_coverage: Dict[str, Any]
            coverage_failed = False
            try:
                coverage_end = self._latest_completed_trading_day()
                if coverage_end is None:
                    raise RuntimeError("trading calendar has no completed trading day")
                full_history = self._suspend_d_full_history_due(
                    _now().astimezone(_CN_TZ).date()
                )
                with _get_conn(self._db_cfg) as conn:
                    suspend_coverage = audit_suspend_d_coverage(
                        conn,
                        start_date=dt.date(2018, 8, 1) if full_history else None,
                        end_date=coverage_end,
                        lookback_trading_days=None if full_history else 60,
                        max_findings=500 if full_history else 200,
                        statement_timeout_ms=600_000 if full_history else 300_000,
                    )
                coverage_failed = not suspend_coverage["summary"]["coverage_complete"]
            except Exception as exc:  # noqa: BLE001 - retain structured fail-closed evidence.
                coverage_failed = True
                suspend_coverage = {
                    "schema_version": SUSPEND_D_COVERAGE_SCHEMA_VERSION,
                    "summary": {"coverage_complete": False},
                    "error": str(exc),
                    "database_write_performed": False,
                }
                _logger.exception("suspend_d coverage audit failed during freshness check: %s", exc)
            if coverage_failed:
                stale.append("suspend_d_coverage")

            overall = "ok" if not stale else ("failed" if coverage_failed else "partial")
            job_status = "success" if overall == "ok" else overall

            target_ids = self._record_freshness_retry_targets(check_results)

            summary = {
                "dataset": "_data_freshness_check", "mode": "check",
                "expected_date": str(expected_date) if expected_date else None,
                "results": results, "overall": overall,
                "stale_datasets": stale,
                "suspend_d_coverage": suspend_coverage,
                "retry_target_ids": target_ids,
                "alert_gate": "deferred_until_retry_final_state",
            }

            # 3. 写入 job
            if job_id is not None:
                try:
                    self._execute(
                        """UPDATE market.ingestion_jobs SET status=%s, started_at=%s, finished_at=NOW(),
                           summary=%s WHERE job_id=%s""",
                        (job_status, start_ts,
                         json.dumps(summary, ensure_ascii=False, default=str), job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)

            # 4. stale 数据集写 ERROR 日志
            if stale and job_id is not None:
                for ds in stale:
                    try:
                        self._execute(
                            """INSERT INTO market.ingestion_logs (job_id, ts, level, message)
                               VALUES (%s, NOW(), 'ERROR', %s)""",
                            (job_id, f"数据集 {ds} 未更新到 {expected_date}" if expected_date else f"数据集 {ds} 状态异常"),
                        )
                    except Exception as exc:
                        _logger.error("unexpected error: %s", exc)

            # Alerting is intentionally deferred to the retry/final-state gate.
            if stale:
                _logger.info("freshness_check: deferred alerts for %s until retry final state", stale)

        except Exception as exc:
            job_status = "failed"
            if job_id is not None:
                try:
                    self._execute(
                        """UPDATE market.ingestion_jobs SET status='failed', finished_at=NOW(),
                           summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb WHERE job_id=%s""",
                        (json.dumps({"error": str(exc)}, ensure_ascii=False), job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=job_status, last_error=None,
            )

    @staticmethod
    def _suspend_d_full_history_due(today: Optional[dt.date] = None) -> bool:
        """Use Saturday's existing freshness run for the weekly historical pass."""

        return (today or dt.datetime.now(_CN_TZ).date()).weekday() == 5

    def _record_freshness_retry_targets(self, check_results: Iterable[Any]) -> List[str]:
        target_ids: List[str] = []
        try:
            repo = DataSyncTargetRepository()
        except Exception as exc:
            _logger.warning("freshness_check: data sync target repository unavailable: %s", exc)
            return target_ids
        for result in check_results:
            if getattr(result, "status", "ok") == "ok":
                continue
            dataset = str(getattr(result, "dataset", "") or "").strip().lower()
            raw_expected_date = self._coerce_target_date(getattr(result, "expected_date", None))
            # Health expected_date already applies the publication policy.
            expected_date = raw_expected_date
            if not dataset or expected_date is None:
                continue
            try:
                summary = result.summary() if hasattr(result, "summary") else {}
                schedule_dataset = self._retry_schedule_dataset(dataset)
                retry_after = _now() + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES)
                row = repo.upsert_target(
                    DataSyncTargetRecord(
                        dataset=dataset,
                        data_source="readiness_gate",
                        target_date=expected_date,
                        target_status="retry",
                        next_retry_at=retry_after,
                        required_before=self._final_deadline_for_target(schedule_dataset, expected_date),
                        target_scope={
                            "stage": "freshness_check",
                            "status": getattr(result, "status", None),
                            "failure_category": getattr(result, "failure_category", None),
                        },
                        metadata={
                            "source": "_data_freshness_check",
                            "alert_gate": "deferred_until_retry_final_state",
                            "health_summary": summary,
                            "schedule_dataset": schedule_dataset,
                            "raw_expected_date": raw_expected_date.isoformat() if raw_expected_date else None,
                        },
                    )
                )
                target_id = str(row.get("target_id") or "")
                if target_id:
                    target_ids.append(target_id)
            except Exception as exc:
                _logger.warning("freshness_check: failed to upsert retry target for %s: %s", dataset, exc)
        return target_ids


    # ------------------------------------------------------------------
    def _queue_nightly_retry_job(
        self, target_id: str, target_date: dt.date, dataset: str, mode: str, attempt: int,
    ) -> uuid.UUID | None:
        repo = DataSyncTargetRepository()
        job_id = uuid.uuid4()
        with get_conn(autocommit=False, manage_transaction=True) as conn:
            target = repo.lock_retry_target(conn, target_id)
            if (target is None or target["dataset"] != dataset or target["target_date"] != target_date
                    or target["data_source"] != "readiness_gate"
                    or target["target_scope"].get("stage") != "auto_retry"
                    or target["target_scope"].get("mode") != mode
                    or (target["next_retry_at"] is not None and target["next_retry_at"] > _now())
                    or repo.has_active_retry_job(
                        conn, target_id=target_id, dataset=dataset, lease_minutes=_ACTIVE_JOB_LEASE_MINUTES,
                    )):
                return None
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at, summary)
                       VALUES (%s, %s, 'queued', NOW(), %s)""",
                    (job_id, mode, _json_dump({"dataset": dataset, "mode": mode, "triggered_by": "auto_retry",
                                              "attempt": attempt, "data_sync_target_id": target_id})),
                )
                # Invalidate a due scan that started before admission, even if the child finishes
                # before the scan gets the target lock.
                cur.execute("UPDATE market.data_sync_targets SET updated_at=clock_timestamp() WHERE target_id=%s",
                            (target_id,))
        return job_id

    def _run_auto_retry_stale(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """23:00 执行：检查今日所有调度任务结果，生成报告，并对失败/过时数据集自动补齐.

        Phase 0: 僵尸 job 清理 — 超过 2 小时仍为 running 的 job 标记为 timeout
        Phase 1: 数据新鲜度检查 — 查询每个时序数据集的 MAX(date)
        Phase 2: 今日 job 扫描 — 提取 status + inserted_rows（兼容3种格式）
        Phase 3: 生成报告 — 每个数据集一行，含 status/rows/gap/action
        Phase 4: 分层自动重试 — 按依赖顺序分 3 层执行，每层等待完成后再提交下一层
        """
        import logging as _logging
        _log = _logging.getLogger(__name__)
        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None

        retried: list = []
        delayed: list = []
        errors: list = []
        report_rows: list = []
        latest_trading = None

        # 依赖分层定义
        _LAYER_2 = {"sw_sector", "stock_moneyflow_ts"}
        _LAYER_3 = {"sector_data"}

        try:
            if job_id is not None:
                try:
                    self._execute(
                        "UPDATE market.ingestion_jobs SET status='running', started_at=NOW() WHERE job_id=%s",
                        (job_id,),
                    )
                except Exception as exc:
                    _logger.error("failed to mark job %s as running: %s", job_id, exc)

            # ── Phase 0: 僵尸 job 清理 ──────────────────────────────────
            try:
                reconciled_running = self._reconcile_stale_running_ingestion_jobs(
                    reason="auto_retry_stale_phase0",
                )
                _log.info(
                    "auto-retry Phase 0: reconciled %d zombie running jobs (>2h)",
                    reconciled_running,
                )
            except Exception:  # noqa: BLE001 - later phases continue, but cleanup failure is loud.
                _log.exception("Phase 0 zombie cleanup failed")

            # Phase 1: run the same health checker used by alerting instead of
            # maintaining a separate hard-coded MAX(date) list here.
            checker = AuditBackedDataHealthChecker(self._db_cfg)
            check_results = checker.check_all()
            latest_trading = check_results[0].expected_date if check_results else None
            if latest_trading is None:
                raise RuntimeError("trading_calendar has no data")
            _log.info("auto-retry Phase 1: latest_trading=%s", latest_trading)

            check_map: Dict[str, Dict[str, Any]] = {}
            for r in check_results:
                item = {
                    "dataset": r.dataset,
                    "status": r.status,
                    "max_date": r.max_date,
                    "is_fresh": r.status == "ok",
                    "coverage_pct": r.coverage_pct,
                    "gaps": list(r.gaps or []),
                    "failure_category": getattr(r, "failure_category", None),
                }
                check_map[r.dataset] = item
                alias = next((k for k, v in _AUTO_RETRY_CHECK_ALIASES.items() if v == r.dataset), None)
                if alias:
                    check_map[alias] = {**item, "dataset": alias, "source_dataset": r.dataset}

            # Phase 2: scan today's job results; inserted_rows is stored in several legacy shapes.
            today_jobs = self._fetchall("""
                SELECT
                    (summary::json->>'dataset') AS dataset,
                    status,
                    COALESCE(
                        (summary::json->>'inserted_rows')::bigint,
                        (summary::json#>>'{stats,inserted_rows}')::bigint,
                        (summary::json#>>'{counters,inserted_rows}')::bigint,
                        (summary::json->>'rows')::bigint
                    ) AS inserted_rows,
                    summary::json->>'start_date' AS start_date,
                    summary::json->>'end_date' AS end_date,
                    summary::json->>'skipped' AS skipped,
                    summary::json->>'message' AS message
                FROM market.ingestion_jobs
                WHERE COALESCE(started_at, created_at) >= CURRENT_DATE
                  AND summary::json->>'dataset' IS NOT NULL
                ORDER BY COALESCE(started_at, created_at) DESC
            """)

            active_retries = self._active_auto_retry_jobs()
            job_map: Dict[str, Dict[str, Any]] = {}
            for r in today_jobs:
                ds = (r["dataset"] or "").strip().lower()
                if not ds or _is_auto_retry_excluded_dataset(ds):
                    continue
                if ds not in job_map:
                    job_map[ds] = {
                        "status": r["status"] or "unknown",
                        "inserted_rows": r["inserted_rows"],
                        "start_date": r["start_date"],
                        "end_date": r["end_date"],
                        "skipped": r["skipped"] == "True",
                        "message": r["message"],
                    }

            # Phase 3: report only real datasets. Internal schedules are excluded
            # so they never create fake stale rows or retry_exhausted alerts.
            schedule_map = self._schedule_map_for_enabled_datasets()
            resumed_targets = self._reconcile_due_data_sync_targets(schedule_map, active_retries=active_retries)
            if resumed_targets:
                delayed.extend(resumed_targets)
            all_report_datasets = sorted(set(check_map) | set(job_map) | set(schedule_map) | set(active_retries))

            for ds in all_report_datasets:
                if _is_auto_retry_excluded_dataset(ds):
                    continue
                entry: Dict[str, Any] = {"dataset": ds}
                job_info = job_map.get(ds, {})
                entry["today_job_status"] = job_info.get("status", "no_job_today")
                entry["inserted_rows"] = job_info.get("inserted_rows")
                entry["skipped"] = job_info.get("skipped", False)

                check_info = check_map.get(ds)
                mx = check_info.get("max_date") if check_info else None
                entry["data_max_date"] = str(mx) if mx else None
                entry["health_status"] = check_info.get("status") if check_info else "not_checked"
                entry["is_fresh"] = True if check_info is None else bool(check_info.get("is_fresh"))
                if check_info and check_info.get("failure_category"):
                    entry["failure_category"] = check_info["failure_category"]
                if check_info and check_info.get("source_dataset"):
                    entry["source_dataset"] = check_info["source_dataset"]

                action = "none"
                if ds in active_retries:
                    action = "wait_active"
                    entry["retry_status"] = "waiting_active"
                    entry["active_retry_job_ids"] = active_retries[ds]
                elif check_info is None:
                    entry["note"] = "no health-check rule"
                elif _is_zero_update_success(entry["today_job_status"], entry.get("inserted_rows")) and not entry["is_fresh"]:
                    action = "delay_retry"
                    entry["note"] = f"job succeeded but no rows; retry delayed {_AUTO_RETRY_DELAY_MINUTES}min"
                elif entry["today_job_status"] == "failed" and ds in schedule_map:
                    action = "retry"
                elif not entry["is_fresh"] and ds in schedule_map:
                    action = "retry"
                elif entry["skipped"] and "up to date" in str(job_info.get("message", "")):
                    entry["note"] = "already up to date"
                entry["action"] = action
                report_rows.append(entry)

            stale_count = sum(1 for e in report_rows if not e["is_fresh"])
            failed_count = sum(1 for e in report_rows if e["today_job_status"] == "failed")
            retry_count = sum(1 for e in report_rows if e["action"] == "retry")
            delayed_count = sum(1 for e in report_rows if e["action"] == "delay_retry")
            _log.info(
                "auto-retry Phase 3 report: stale=%d, failed=%d, need_retry=%d, delayed=%d",
                stale_count, failed_count, retry_count, delayed_count,
            )

            for entry in [e for e in report_rows if e["action"] == "delay_retry"]:
                ds = entry["dataset"]
                sched = schedule_map.get(ds)
                if not sched:
                    entry["action"] = "skip_no_schedule"
                    continue
                retry_mode = sched.get("mode") or "incremental"
                self._schedule_delayed_retry(
                    ds,
                    retry_mode,
                    delay_minutes=_AUTO_RETRY_DELAY_MINUTES,
                    reason="success_without_data_update",
                    options={"triggered_by": "auto_retry_delayed_no_update"},
                )
                entry["retry_status"] = "delayed"
                entry["retry_after_minutes"] = _AUTO_RETRY_DELAY_MINUTES
                delayed.append(ds)

            # ── Phase 4: 分层自动重试（3次指数退避 + 重新检查） ──────
            # Layer 1: 独立数据集 → Layer 2: sw_sector, stock_moneyflow_ts → Layer 3: sector_data
            retry_datasets = [e for e in report_rows if e["action"] == "retry"]
            layers = [
                [e for e in retry_datasets if e["dataset"] not in _LAYER_2 and e["dataset"] not in _LAYER_3],
                [e for e in retry_datasets if e["dataset"] in _LAYER_2],
                [e for e in retry_datasets if e["dataset"] in _LAYER_3],
            ]

            _MAX_RETRY_ATTEMPTS = 3
            _RETRY_BACKOFF_MINUTES = [1, 3, 7]  # after 1st failure, after 2nd failure

            for layer_idx, layer in enumerate(layers, 1):
                if not layer:
                    continue
                _log.info("auto-retry Phase 4 Layer %d: %s",
                          layer_idx, [e["dataset"] for e in layer])

                for entry in layer:
                    ds = entry["dataset"]
                    sched = schedule_map.get(ds)
                    if not sched:
                        _log.warning("auto-retry: %s has no active schedule, skipping", ds)
                        entry["action"] = "skip_no_schedule"
                        continue
                    retry_mode = sched.get("mode") or "incremental"

                    attempt = 0
                    recovered = False
                    delayed_no_update = False
                    while attempt < _MAX_RETRY_ATTEMPTS and not recovered and not delayed_no_update:
                        _log.info("auto-retry L%d: %s attempt %d/%d (reason: job=%s, max=%s)",
                                  layer_idx, ds, attempt + 1, _MAX_RETRY_ATTEMPTS,
                                  entry["today_job_status"], entry["data_max_date"])

                        # Submit ingestion
                        retry_opts: Dict[str, Any] = {"triggered_by": "auto_retry"}
                        target_id = None
                        target_date = None
                        try:
                            target_date = self._target_date_for_retry(ds) or latest_trading
                            if target_date is not None:
                                target_id = self._record_retry_target(
                                    ds,
                                    target_date,
                                    data_source="readiness_gate",
                                    target_status="retry",
                                    required_before=self._final_deadline_for_target(ds, target_date),
                                    target_scope={"mode": retry_mode, "stage": "auto_retry"},
                                    metadata={"report_entry": entry, "attempt": attempt + 1},
                                )
                                if target_id:
                                    retry_opts["data_sync_target_id"] = target_id
                        except Exception as target_exc:
                            _log.warning("auto-retry L%d: failed to persist target for %s: %s", layer_idx, ds, target_exc)
                        if not target_id:
                            entry["retry_status"] = "admission_unverified"
                            errors.append({"dataset": ds, "error": "retry target could not be persisted"})
                            break
                        if self._recent_dataset_submission_exists(ds, retry_mode):
                            _log.info("auto-retry L%d: skip %s because a recent job already exists", layer_idx, ds)
                            entry["retry_status"] = "skipped_duplicate_recent"
                            break
                        try:
                            ar_start, ar_end = self._retry_range_for_health_failure(
                                ds,
                                target_date=target_date,
                                failure_category=entry.get("failure_category"),
                            )
                            if ar_start is not None and ar_end is not None:
                                retry_opts["start_date"] = ar_start.isoformat()
                                retry_opts["end_date"] = ar_end.isoformat()
                        except Exception as ar_exc:
                            _log.warning("auto-retry L%d: auto-range failed for %s: %s",
                                        layer_idx, ds, ar_exc)

                        try:
                            retry_job_id = self._queue_nightly_retry_job(target_id, target_date, ds, retry_mode, attempt + 1)
                        except Exception as jr_exc:
                            _log.warning("auto-retry L%d: failed to create job record for %s: %s",
                                        layer_idx, ds, jr_exc)
                            entry["retry_status"] = "admission_unverified"
                            errors.append({"dataset": ds, "error": f"retry job could not be persisted: {jr_exc}"})
                            break
                        if retry_job_id is None:
                            entry["retry_status"] = "target_unavailable"
                            break
                        retry_opts["job_id"] = str(retry_job_id)

                        # Recovery must not advance the canonical schedule's
                        # last_run_at and suppress the next nominal fire.
                        submitted: List[Future] = []
                        try:
                            self._submit_ingestion(
                                None, ds, retry_mode, "auto_retry", retry_opts,
                                on_duplicate=lambda item=entry: item.update(retry_status="skipped_duplicate_recent"),
                                on_retry_submitted=submitted.append,
                            )
                        except Exception as exc:
                            # A refused submission must not look like a live child on reentry.
                            self._mark_job_failed_before_start(retry_opts.get("job_id"), ds, retry_mode, str(exc))
                            raise
                        if entry.get("retry_status") == "skipped_duplicate_recent":
                            break
                        # Count submissions when accepted, independently of later
                        # recovery, timeouts or duplicate suppression on the next pass.
                        if ds not in retried:
                            retried.append(ds)
                        entry["retry_attempts"] = attempt + 1
                        if retry_opts.get("job_id"):
                            entry.setdefault("retry_job_ids", []).append(retry_opts["job_id"])

                        # Wait for this job to complete (10 min timeout)
                        key = f"ingestion:{ds}:{retry_mode}"
                        fut = submitted[0] if submitted else self._tracker.get_future(key)
                        finalize = None
                        if submitted and target_id:
                            finalize = partial(
                                self._finalize_data_sync_target_retry, target_id=target_id,
                                dataset=ds, mode=retry_mode, options=dict(retry_opts),
                            )
                        settlement = None
                        backed_off = False
                        if fut is not None:
                            try:
                                fut.result(timeout=600)
                                _log.info("auto-retry L%d: %s attempt %d completed",
                                          layer_idx, ds, attempt + 1)
                            except TimeoutError as wait_exc:
                                if not fut.done():
                                    entry["wait_timed_out"] = True
                                    _log.info("auto-retry L%d: %s still active after wait timeout", layer_idx, ds)
                                    if ds == "adj_factor" or attempt + 1 == _MAX_RETRY_ATTEMPTS:
                                        entry["retry_status"] = "waiting_active"
                                        break
                                    # Preserve the normal retry interval, then check the
                                    # accepted child before judging health or resubmitting.
                                    time.sleep(_RETRY_BACKOFF_MINUTES[attempt] * 60)
                                    backed_off = True
                                    if not fut.done():
                                        entry["retry_status"] = "skipped_duplicate_recent"
                                        break
                                else:
                                    _log.warning("auto-retry L%d: %s wait failed: %s", layer_idx, ds, wait_exc)
                            except Exception as wait_exc:
                                _log.warning("auto-retry L%d: %s attempt %d wait failed: %s",
                                            layer_idx, ds, attempt + 1, wait_exc)
                            finally:
                                if finalize and entry.get("retry_status") in {"waiting_active", "skipped_duplicate_recent"}:
                                    # This also handles completion between checking
                                    # the timeout and registering the callback.
                                    fut.add_done_callback(finalize)

                        # Re-check freshness after retry
                        completion_confirmed = fut is not None and fut.done() and ds not in _GO_INCREMENTAL_DATASETS
                        try:
                            outcome = self._job_update_outcome(retry_job_id) if retry_opts.get("job_id") else {}
                            if outcome.get("status") in _ACTIVE_JOB_STATUSES:
                                entry["retry_status"] = "waiting_active"
                                break
                            completion_confirmed = completion_confirmed or bool(outcome.get("status"))
                            if submitted and not completion_confirmed:
                                raise RuntimeError("retry completion could not be confirmed")
                            if finalize:
                                settlement = finalize(fut, defer_deadline=attempt + 1 < _MAX_RETRY_ATTEMPTS)
                            if ds == "adj_factor" and _terminal_adj_factor_history(outcome):
                                entry["retry_status"] = "blocked_history_conflict"
                                entry["failure_category"] = "adj_factor_history_conflict"
                                if target_id:
                                    DataSyncTargetRepository().mark_final_blocked(target_id,
                                        reason="adj_factor_history_conflict", context={"job_id": str(retry_job_id)})
                                break
                            history_failed = outcome.get("status") != "success" and bool(
                                (outcome.get("history_reconciliation") or {}).get("failures"))
                            r = None if history_failed else self._check_dataset_recovered(ds)
                            if r is not None:
                                if r.status == "ok":
                                    _log.info("auto-retry L%d: %s RECOVERED on attempt %d",
                                              layer_idx, ds, attempt + 1)
                                    try:
                                        self._reconcile_recovered_target_state(
                                            dataset=ds,
                                            target_id=target_id,
                                            target_date=target_date,
                                            trigger_source="data_sync_target_auto_retry",
                                            job_id=retry_opts.get("job_id"),
                                            finished_at=_now(),
                                            context={"triggered_by": "auto_retry", "attempt": attempt + 1},
                                        )
                                    except Exception as target_exc:  # noqa: BLE001
                                        recovered = True
                                        entry["retry_status"] = "recovery_state_failed"
                                        entry["retry_attempts"] = attempt + 1
                                        errors.append({
                                            "dataset": ds,
                                            "error": f"recovery state reconciliation failed: {target_exc}",
                                        })
                                        _log.exception(
                                            "auto-retry: recovered data but failed to reconcile target state for %s",
                                            ds,
                                        )
                                        break
                                    recovered = True
                                    entry["retry_status"] = "recovered"
                                    entry["retry_attempts"] = attempt + 1
                                    break
                                else:
                                    if _is_zero_update_success(outcome.get("status", ""), outcome.get("inserted_rows")):
                                        delayed_no_update = True
                                        self._schedule_delayed_retry(
                                            ds,
                                            retry_mode,
                                            delay_minutes=_AUTO_RETRY_DELAY_MINUTES,
                                            reason="auto_retry_success_without_data_update",
                                            options={"triggered_by": "auto_retry_delayed_no_update"},
                                        )
                                        entry["retry_status"] = "delayed_no_update"
                                        entry["retry_attempts"] = attempt + 1
                                        entry["retry_after_minutes"] = _AUTO_RETRY_DELAY_MINUTES
                                        delayed.append(ds)
                                        _log.info(
                                            "auto-retry L%d: %s produced no rows; delayed next retry by %dmin",
                                            layer_idx, ds, _AUTO_RETRY_DELAY_MINUTES,
                                        )
                                        break
                                    _log.info("auto-retry L%d: %s attempt %d still %s (coverage=%.1f%%)",
                                              layer_idx, ds, attempt + 1, r.status,
                                              r.coverage_pct or 0)
                        except Exception as check_exc:
                            _log.warning("auto-retry L%d: %s re-check failed: %s",
                                        layer_idx, ds, check_exc)

                        if not completion_confirmed:
                            entry["retry_status"] = "completion_unverified"
                            errors.append({"dataset": ds, "error": "retry completion could not be confirmed"})
                            break
                        attempt += 1

                        # Backoff before next attempt (if not last)
                        if attempt < _MAX_RETRY_ATTEMPTS and not recovered and not delayed_no_update and not backed_off:
                            backoff_min = _RETRY_BACKOFF_MINUTES[attempt - 1]
                            _log.info("auto-retry L%d: %s backoff %dmin before attempt %d",
                                      layer_idx, ds, backoff_min, attempt + 1)
                            time.sleep(backoff_min * 60)

                    # After all attempts: check if exhausted
                    if delayed_no_update:
                        continue
                    if entry.get("retry_status") in {
                        "skipped_duplicate_recent", "waiting_active", "completion_unverified", "blocked_history_conflict",
                        "admission_unverified", "target_unavailable",
                    }:
                        continue
                    if not recovered:
                        _log.error("auto-retry L%d: %s EXHAUSTED after %d attempts",
                                   layer_idx, ds, _MAX_RETRY_ATTEMPTS)
                        try:
                            target_date = self._target_date_for_retry(ds) or latest_trading
                            final_deadline_at = self._final_deadline_for_target(ds, target_date) if target_date else None
                            after_deadline = final_deadline_at is not None and _now() >= final_deadline_at
                            if not after_deadline:
                                retry_after = final_deadline_at or (_now() + dt.timedelta(minutes=_AUTO_RETRY_DELAY_MINUTES))
                                if target_id:
                                    DataSyncTargetRepository().mark_retry(
                                        target_id,
                                        retry_after=retry_after,
                                        reason=entry.get("failure_category") or "retry_exhausted_before_deadline",
                                        context={
                                            "triggered_by": "auto_retry",
                                            "attempts": _MAX_RETRY_ATTEMPTS,
                                            "final_deadline_at": final_deadline_at,
                                        },
                                    )
                                entry["retry_status"] = "retry_waiting_deadline"
                                entry["retry_attempts"] = _MAX_RETRY_ATTEMPTS
                                entry["next_retry_at"] = retry_after.isoformat() if retry_after else None
                                delayed.append(ds)
                                _log.info(
                                    "auto-retry L%d: %s exhausted before final deadline %s; alert deferred",
                                    layer_idx,
                                    ds,
                                    final_deadline_at,
                                )
                                continue
                            # A fallback must acquire the same terminal ownership as the callback.
                            if target_id and settlement not in {"final_blocked", "terminal_claim_lost"}:
                                reason = entry.get("failure_category") or "retry_exhausted"
                                metadata = {"triggered_by": "auto_retry", "attempts": _MAX_RETRY_ATTEMPTS}
                                record = DataSyncAttemptRecord(
                                    target_id=target_id, status="final_blocked", trigger_source="data_sync_target_auto_retry",
                                    job_id=retry_opts["job_id"], finished_at=_now(), error_message=reason,
                                    context_json=metadata,
                                )
                                if self._block_expired_retry_target(
                                    DataSyncTargetRepository(), record, ds, reason=reason, metadata=metadata,
                                ):
                                    self._flush_final_data_sync_alerts([{
                                        "target_id": target_id,
                                        "dataset": ds,
                                        "target_date": target_date,
                                        "target_status": "final_blocked",
                                        "failure_category": reason,
                                        "required_before": final_deadline_at,
                                    }])
                        except Exception as alert_exc:
                            _log.error("auto-retry: final alert failed: %s", alert_exc)
                        errors.append({
                            "dataset": ds,
                            "error": f"exhausted after {_MAX_RETRY_ATTEMPTS} attempts",
                        })
                        entry["retry_status"] = "exhausted"
                        entry["retry_attempts"] = _MAX_RETRY_ATTEMPTS

                        # Schedule one-shot delayed retry for datasets with
                        # known API late-publish patterns (T+1 delay).
                        # The 23:00+1h = midnight retry gives the API maximum
                        # time to publish the data.
                        if ds in ("bak_basic", "sw_sector"):
                            try:
                                self._schedule_delayed_retry(
                                    ds, retry_mode, delay_minutes=_AUTO_RETRY_DELAY_MINUTES,
                                    reason=f"auto_retry exhausted after {_MAX_RETRY_ATTEMPTS} attempts",
                                )
                                delayed.append(ds)
                            except Exception as delay_exc:
                                _log.error(
                                    "auto-retry: failed to schedule delayed retry for %s: %s",
                                    ds, delay_exc,
                                )
                    else:
                        # Cooldown between datasets in same layer
                        time.sleep(30)

        except Exception as exc:
            _log.exception("auto-retry scan error: %s", exc)
            errors.append({"dataset": "_scan", "error": str(exc)})

        # ── 写入报告 ────────────────────────────────────────────────
        unresolved = any(not item["is_fresh"] or item["action"] in {"retry", "wait_active"} for item in report_rows)
        if errors and not (retried or delayed):
            overall = "failed"
        elif retried or delayed or unresolved:
            overall = "partial"
        else:
            overall = "ok"
        summary = {
            "dataset": "_auto_retry_stale",
            "mode": "check_and_retry",
            "check_time": start_ts.isoformat(),
            "latest_trading_day": str(latest_trading) if latest_trading else None,
            "overall": overall,
            "datasets": report_rows,
            "retried_datasets": retried,
            "delayed_retry_datasets": delayed,
            "retry_errors": errors,
        }
        if schedule_id and triggered_by == "schedule":
            from backend.routers.ingestion import refresh_stale_data_stats

            try:
                summary["stats_refresh"] = refresh_stale_data_stats()
            except Exception as exc:
                _log.exception("nightly stats refresh unavailable")
                summary["stats_refresh"] = {"error": type(exc).__name__}
        final_status = "success" if overall == "ok" else "partial"
        if job_id is not None:
            try:
                self._execute(
                    "UPDATE market.ingestion_jobs SET status=%s, finished_at=NOW(), summary=%s WHERE job_id=%s",
                    (final_status, json.dumps(summary, ensure_ascii=False, default=str), job_id),
                )
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=final_status, last_error=None,
            )

        _log.info("auto-retry done: overall=%s, retried=%s, errors=%s",
                  overall, retried, [e.get("dataset") for e in errors])

    # ------------------------------------------------------------------
    def _run_weekend_compensation(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Saturday 10:00: check last trading day data and retry stale datasets.

        Only runs on Saturday (weekday 5). On other days, does nothing.
        After retries, generates alerts for datasets that are still stale.
        """
        import logging as _logging
        _log = _logging.getLogger(__name__)
        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None

        # Only run on Saturday
        today = dt.date.today()
        if not self._weekend_compensation_due(today):
            _log.info("weekend_compensation: today is weekday %d (not Saturday), skipping", today.weekday())
            if job_id is not None:
                self._execute(
                    "UPDATE market.ingestion_jobs SET status='success', finished_at=NOW(),"
                    " summary=%s WHERE job_id=%s",
                    (_json_dump({"dataset": "_weekend_compensation", "skipped": True,
                                 "reason": f"not saturday (weekday={today.weekday()})"}), job_id),
                )
            if schedule_id:
                self._update_ingestion_schedule(
                    schedule_id,
                    last_run=start_ts,
                    last_status="skipped",
                    last_error="not_saturday",
                )
            return

        _log.info("weekend_compensation: Saturday check starting")

        try:
            if job_id is not None:
                self._execute(
                    "UPDATE market.ingestion_jobs SET status='running', started_at=NOW() WHERE job_id=%s",
                    (job_id,),
                )

            # 1) Run completeness check
            checker = AuditBackedDataHealthChecker(self._db_cfg)
            results = checker.check_all()
            latest_trading = results[0].expected_date if results else None

            stale_or_low = [r for r in results if r.status not in ("ok", "error")]
            _log.info("weekend_compensation: %d datasets need attention: %s",
                      len(stale_or_low), [(r.dataset, r.status) for r in stale_or_low])

            if not stale_or_low:
                _log.info("weekend_compensation: all datasets OK, nothing to retry")
                if job_id is not None:
                    self._execute(
                        "UPDATE market.ingestion_jobs SET status='success', finished_at=NOW(),"
                        " summary=%s WHERE job_id=%s",
                        (_json_dump({"dataset": "_weekend_compensation", "overall": "ok",
                                     "checked": len(results)}), job_id),
                    )
                return

            # 2) Retry each stale/low_coverage dataset (incremental, auto-range)
            retried: List[str] = []
            still_failed: List[Dict[str, Any]] = []

            for r in stale_or_low:
                ds = r.dataset
                _log.info("weekend_compensation: re-triggering %s (status=%s)", ds, r.status)
                try:
                    # Auto-range
                    start_d, end_d = self._compute_auto_range(ds)
                    retry_opts: Dict[str, Any] = {"triggered_by": "weekend_compensation"}
                    if start_d and end_d:
                        retry_opts["start_date"] = start_d.isoformat()
                        retry_opts["end_date"] = end_d.isoformat()
                    # Submit ingestion
                    self._submit_ingestion(None, ds, "incremental", "weekend_compensation", retry_opts)
                    retried.append(ds)
                except Exception as exc:
                    _log.exception("weekend_compensation: failed to submit retry for %s: %s", ds, exc)
                    still_failed.append({"dataset": ds, "error": str(exc)})

            # 3) Wait for retries (up to 30 min)
            _log.info("weekend_compensation: waiting for %d retries to complete...", len(retried))
            deadline = time.time() + 1800  # 30 min
            while time.time() < deadline:
                pending = [ds for ds in retried if self._tracker.is_running(f"ingestion:{ds}:incremental")]
                if not pending:
                    break
                time.sleep(30)
            _log.info("weekend_compensation: retries completed (or timed out)")

            # 4) Re-check still-failed datasets
            if retried:
                checker2 = AuditBackedDataHealthChecker(self._db_cfg)
                results2 = checker2.check_datasets(retried)
                still_bad = [r for r in results2 if r.status not in ("ok", "error")]
                if still_bad:
                    _log.warning("weekend_compensation: %d datasets STILL not ok after retry: %s",
                                 len(still_bad), [(r.dataset, r.status) for r in still_bad])
                    still_failed.extend(
                        {"dataset": r.dataset, "status": r.status, "coverage_pct": r.coverage_pct}
                        for r in still_bad
                    )

            # 5) Generate final alerts only after weekend retries are exhausted.
            try:
                if still_failed:
                    final_targets = []
                    repo = DataSyncTargetRepository()
                    for item in still_failed:
                        ds = str(item.get("dataset") or "")
                        target_date = item.get("target_date") or item.get("expected_date") or latest_trading
                        target_id = None
                        if ds and target_date is not None:
                            row = repo.upsert_target(
                                DataSyncTargetRecord(
                                    dataset=ds,
                                    data_source="readiness_gate",
                                    target_date=target_date,
                                    target_status="final_blocked",
                                    target_scope={"stage": "weekend_compensation"},
                                    required_before=_now(),
                                    metadata={"weekend_compensation": item},
                                )
                            )
                            target_id = str(row.get("target_id") or "")
                        final_targets.append(
                            {
                                "target_id": target_id,
                                "dataset": ds,
                                "target_date": target_date,
                                "target_status": "final_blocked",
                                "failure_category": item.get("failure_category") or item.get("status") or "weekend_compensation_failed",
                                "required_before": _now(),
                            }
                        )
                    counts = self._flush_final_data_sync_alerts(final_targets)
                    if counts:
                        _log.info("weekend_compensation: generated final alerts: %s", counts)
            except Exception as exc:
                _log.error("weekend_compensation: alert generation failed: %s", exc)

            # 6) Finalize job
            overall = "ok" if not still_failed else "partial"
            if job_id is not None:
                summary = {
                    "dataset": "_weekend_compensation",
                    "mode": "check_and_retry",
                    "overall": overall,
                    "retried": retried,
                    "still_failed": still_failed,
                }
                self._execute(
                    "UPDATE market.ingestion_jobs SET status=%s, finished_at=NOW(), summary=%s WHERE job_id=%s",
                    ("success" if overall == "ok" else "partial",
                     _json_dump(summary), job_id),
                )

        except Exception as exc:
            _log.exception("weekend_compensation error: %s", exc)
            if job_id is not None:
                self._execute(
                    "UPDATE market.ingestion_jobs SET status='failed', finished_at=NOW(),"
                    " summary=%s WHERE job_id=%s",
                    (_json_dump({"dataset": "_weekend_compensation", "error": str(exc)}), job_id),
                )

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts,
                last_status="success" if not (retried and still_failed) else "partial",
                last_error=None,
            )

    def _run_tushare_engine_sync(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        dataset: str,
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Run a Tushare dataset sync via the unified engine (in-process)."""
        import datetime as _dt
        start_ts = _now()
        spec = DATASET_REGISTRY.get(dataset)
        if spec is None:
            return

        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None

        start_date = None
        end_date = None
        if options.get("start_date"):
            try:
                start_date = _dt.date.fromisoformat(str(options["start_date"]))
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)
        if options.get("end_date"):
            try:
                end_date = _dt.date.fromisoformat(str(options["end_date"]))
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)

        error_msg = None
        try:
            engine = TushareSyncEngine()
            result = engine.sync(
                spec=spec, mode=mode,
                start_date=start_date, end_date=end_date,
                job_id=job_id,
                **({'review_open_projects': True} if options.get('review_open_projects') else {}),
            )
            status = "success" if result.ok else "failed"
            if not result.ok:
                error_msg = result.error or f"{dataset} sync failed without a native error summary"
        except Exception as exc:
            status = "failed"
            error_msg = str(exc)
            result = None
            if job_id is not None:
                try:
                    self._execute(
                        """UPDATE market.ingestion_jobs
                              SET status='failed', finished_at=NOW(),
                                  summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                            WHERE job_id=%s""",
                        (json.dumps({"error": str(exc)}, ensure_ascii=False), job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=status, last_error=error_msg,
            )

    def _run_suspend_d_refresh(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        schedule_dataset: str,
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Refresh actual ``suspend_d`` rows for current/next trading windows."""
        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None
        strategy = str(options.get("date_strategy") or "current_or_next_trading_day")
        status = "success"
        error_msg = None
        result_dict: Dict[str, Any] = {}

        try:
            if options.get("start_date") and options.get("end_date"):
                start_date = dt.date.fromisoformat(str(options["start_date"]))
                end_date = dt.date.fromisoformat(str(options["end_date"]))
            else:
                start_date, end_date = self._resolve_suspend_d_refresh_range(strategy)

            spec = DATASET_REGISTRY["suspend_d"]
            result = TushareSyncEngine().sync(
                spec=spec,
                mode=mode,
                start_date=start_date,
                end_date=end_date,
                job_id=job_id,
            )
            status = "success" if result.ok else "failed"
            result_dict = result.as_dict()
            result_dict.update(
                {
                    "schedule_dataset": schedule_dataset,
                    "actual_dataset": "suspend_d",
                    "date_strategy": strategy,
                    "refresh_start_date": start_date.isoformat(),
                    "refresh_end_date": end_date.isoformat(),
                }
            )
            if job_id is not None:
                self._execute(
                    """
                    UPDATE market.ingestion_jobs
                    SET summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                    WHERE job_id = %s
                    """,
                    (json.dumps(result_dict, ensure_ascii=False, default=str), job_id),
                )
        except Exception as exc:
            status = "failed"
            error_msg = str(exc)
            _logger.exception("suspend_d refresh failed for %s: %s", schedule_dataset, exc)
            if job_id is not None:
                self._execute(
                    """
                    UPDATE market.ingestion_jobs
                    SET status = 'failed',
                        finished_at = NOW(),
                        summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                    WHERE job_id = %s
                    """,
                    (
                        json.dumps(
                            {
                                "schedule_dataset": schedule_dataset,
                                "actual_dataset": "suspend_d",
                                "date_strategy": strategy,
                                "error": error_msg,
                            },
                            ensure_ascii=False,
                            default=str,
                        ),
                        job_id,
                    ),
                )

        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id, last_run=start_ts, last_status=status, last_error=error_msg,
            )

    def _run_targeted_tushare_refresh(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        dataset: str,
        mode: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Refresh one engine dataset for a calendar-derived current/next window."""
        start_ts = _now()
        job_id_str = options.get("job_id")
        job_id = uuid.UUID(job_id_str) if job_id_str else None
        strategy = str(options.get("date_strategy") or "current_or_next_trading_day")
        status = "success"
        error_msg = None
        try:
            if options.get("start_date") and options.get("end_date"):
                start_date = dt.date.fromisoformat(str(options["start_date"]))
                end_date = dt.date.fromisoformat(str(options["end_date"]))
            else:
                start_date, end_date = self._resolve_suspend_d_refresh_range(strategy)
            spec = DATASET_REGISTRY[dataset]
            result = TushareSyncEngine().sync(
                spec=spec,
                mode=mode,
                start_date=start_date,
                end_date=end_date,
                job_id=job_id,
            )
            status = "success" if result.ok else "failed"
            if not result.ok:
                error_msg = str(result.error or "targeted Tushare refresh failed")
        except Exception as exc:
            status = "failed"
            error_msg = str(exc)
            _logger.exception("targeted Tushare refresh failed for %s: %s", dataset, exc)
            if job_id is not None:
                try:
                    self._execute(
                        """
                        UPDATE market.ingestion_jobs
                        SET status = 'failed', finished_at = NOW(),
                            summary = COALESCE(summary::jsonb, '{}'::jsonb) || %s::jsonb
                        WHERE job_id = %s
                        """,
                        (
                            json.dumps(
                                {
                                    "dataset": dataset,
                                    "date_strategy": strategy,
                                    "error": error_msg,
                                },
                                ensure_ascii=False,
                            ),
                            job_id,
                        ),
                    )
                except Exception as record_exc:
                    _logger.error(
                        "failed to record targeted Tushare refresh error for %s: %s",
                        dataset,
                        record_exc,
                    )
        if schedule_id:
            self._update_ingestion_schedule(
                schedule_id,
                last_run=start_ts,
                last_status=status,
                last_error=error_msg,
            )

    def _run_ingestion_process(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        dataset: str,
        mode: str,
        triggered_by: str,
        cmd: List[str],
        stdin_text: Optional[str] = None,
    ) -> None:
        start_ts = _now()
        log_lines: List[str] = []
        try:
            job_uuid = self._extract_job_id_from_cmd(cmd)
            if job_uuid is not None:
                sql = (
                    """
                    UPDATE market.ingestion_jobs
                       SET status='running', started_at=COALESCE(started_at, NOW())
                     WHERE job_id=%s AND status='queued'
                    """
                )
                self._execute(sql, (job_uuid,))
        except Exception as exc:
            _logger.error("unexpected error: %s", exc)
        try:
            proc = subprocess.run(
                cmd, input=stdin_text, capture_output=True, text=True,
                check=False, encoding="utf-8", errors="replace",
            )
            log_lines.append(proc.stdout)
            log_lines.append(proc.stderr)
            status = "success" if proc.returncode == 0 else "failed"

            stdout_text = (proc.stdout or "").strip()
            stderr_text = (proc.stderr or "").strip()

            def _tail(text: str, limit: int = 800) -> str:
                if not text:
                    return ""
                return text if len(text) <= limit else "..." + text[-limit:]

            summary = {
                "returncode": proc.returncode,
                "dataset": dataset,
                "mode": mode,
                "command": cmd,
                "stdout_tail": _tail(stdout_text),
                "stderr_tail": _tail(stderr_text),
            }
            detail = {"command": cmd}
            if schedule_id:
                self._update_ingestion_schedule(schedule_id, last_run=start_ts, last_status=status, last_error=None)
            job_uuid = self._extract_job_id_from_cmd(cmd)
            log_job_id = job_uuid or run_id
            # 对于 news_realtime 任务，正常成功时不再写 ingestion_logs，只在失败时写，避免高频调度产生大量日志行。
            if not (dataset == "news_realtime" and status == "success"):
                self._log_ingestion_run(
                    log_job_id,
                    schedule_id,
                    triggered_by,
                    start_ts,
                    status,
                    summary,
                    detail,
                    log_lines,
                )
            if status != "success" and job_uuid is not None:
                # Ensure the job row is finalized as failed when the script exits non-zero before updating DB itself
                self._update_ingestion_job_status(job_uuid, status, start_ts, summary)
            # 兜底：无论成功还是失败，确保 job 不会停留在 running/queued 状态
            if job_uuid is not None:
                try:
                    sql = """
                        UPDATE market.ingestion_jobs
                           SET status=%s, finished_at=COALESCE(finished_at, NOW()),
                               summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb
                         WHERE job_id=%s AND status IN ('queued','pending','running')
                    """
                    self._execute(sql, (status, json.dumps(summary, ensure_ascii=False, default=str), job_uuid))
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)
            if status == "success":
                try:
                    audit_start = self._parse_cmd_date(self._extract_cmd_arg(cmd, "--start-date"))
                    audit_end = self._parse_cmd_date(self._extract_cmd_arg(cmd, "--end-date"))
                    self._record_refresh_audit_from_table_range(
                        dataset=(dataset or "").strip().lower(),
                        job_id=job_uuid,
                        start_date=audit_start,
                        end_date=audit_end,
                        data_source="script",
                        metadata={"script": str(cmd[1]) if len(cmd) > 1 else None, "mode": mode},
                    )
                except Exception as audit_exc:
                    _logger.warning("%s refresh audit from script output failed: %s", dataset, audit_exc)
        except Exception as exc:  # noqa: BLE001
            if schedule_id:
                self._update_ingestion_schedule(schedule_id, last_run=start_ts, last_status="failed", last_error=str(exc))
            job_uuid = self._extract_job_id_from_cmd(cmd)
            log_job_id = job_uuid or run_id
            self._log_ingestion_run(
                log_job_id,
                schedule_id,
                triggered_by,
                start_ts,
                "failed",
                {"dataset": dataset, "mode": mode, "error": str(exc)},
                {"command": cmd},
                log_lines,
                error=str(exc),
            )
            if job_uuid is not None:
                self._update_ingestion_job_status(job_uuid, "failed", start_ts, {"dataset": dataset, "mode": mode, "error": str(exc)})

    def _run_go_incremental(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        dataset: str,
        triggered_by: str,
        options: Dict[str, Any],
    ) -> None:
        """Route TDX kline_daily_raw / kline_minute_raw incremental through Go backend API.

        Replicates the same logic as POST /api/ingestion/incremental (dashboard auto-fill).
        """
        start_ts = _now()
        spec = _GO_INCREMENTAL_DATASETS[dataset]
        status = "failed"
        summary: Dict[str, Any] = {"dataset": dataset, "mode": "incremental", "via": "go_init"}
        if triggered_by == "auto_retry":
            summary["triggered_by"] = triggered_by
        # Reuse job_id created by _scheduled_ingestion_run if available
        existing_job_id = options.get("job_id")
        job_id: Optional[uuid.UUID] = None
        if existing_job_id:
            try:
                job_id = uuid.UUID(str(existing_job_id))
            except Exception as exc:
                _logger.error("unexpected error: %s", exc)

        try:
            # Default daily ingestion must not request an unfinished intraday
            # date merely because that date exists in the trading calendar.
            latest_trading = self._latest_completed_trading_day()
            if latest_trading is None:
                raise RuntimeError("no trading_calendar rows")
            if not isinstance(latest_trading, dt.date):
                latest_trading = dt.date.fromisoformat(str(latest_trading))

            # 直接查实际数据的 MAX date（TimescaleDB chunk range_end 是预分配区间，
            # 不代表实际数据的最大日期，会导致误判 "already up to date"）
            current_max = None

            requested_start = options.get("start_date")
            requested_end = options.get("end_date")
            if bool(requested_start) != bool(requested_end):
                raise RuntimeError("explicit TDX window requires both start_date and end_date")
            if requested_start:
                start_date = dt.date.fromisoformat(str(requested_start))
                end_date = dt.date.fromisoformat(str(requested_end))
                if start_date > end_date or end_date > latest_trading:
                    raise RuntimeError("explicit TDX date window is invalid")
            else:
                if dataset == "kline_minute_raw":
                    current_max = self._minute_incremental_start(latest_trading)
                else:
                    max_rows = self._fetchall(
                        f"SELECT MAX({spec['date_col']})::date AS mx FROM {spec['table']} "
                        f"WHERE {spec['date_col']} >= CURRENT_DATE - INTERVAL '45 days'"
                    )
                    current_max = max_rows[0]["mx"] if max_rows else None
                    if current_max is None:
                        raise RuntimeError("TDX incremental has no recent cursor; specify an exact date window")
                # Unproven/partial boundary dates are replayed. Only the strict
                # minute target-table receipt above advances to the next day.
                start_date = (current_max if isinstance(current_max, dt.date)
                              else dt.date.fromisoformat(str(current_max)))
                end_date = latest_trading

            if start_date > latest_trading:
                if dataset == "kline_minute_raw" and not requested_start:
                    status = "success"
                    summary.update({"already_complete": True, "end_date": latest_trading.isoformat(),
                                    "via": "committed_target_table_audit"})
                    if job_id is not None:
                        self._execute(
                            "UPDATE market.ingestion_jobs SET status='success', finished_at=NOW(), summary=%s WHERE job_id=%s",
                            (json.dumps(summary, ensure_ascii=False), job_id),
                        )
                    self._log_ingestion_run(job_id or run_id, schedule_id, triggered_by, start_ts,
                                            status, summary, {"phase": "already_complete"}, [])
                    return
                raise RuntimeError("TDX source maximum date is beyond latest trading date")

            # 2) create job record (or reuse one from _scheduled_ingestion_run)
            workers = int(options.get("workers") or spec["default_workers"])
            # Provider population is independent of buy eligibility. Explicit
            # requests must obey the same B-share exclusion as scheduled runs.
            codes = self._go_provider_codes(
                start_date, end_date, requested_codes=options.get("codes") or None,
            )
            if not codes:
                raise RuntimeError("date-valid non-B-share TDX provider population is unavailable")
            summary.update({
                "data_kind": spec["data_kind"],
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "workers": workers,
                "requested_code_count": len(codes),
            })
            if job_id:
                self._execute(
                    "UPDATE market.ingestion_jobs SET status='running', started_at=%s, summary=%s WHERE job_id=%s",
                    (start_ts, json.dumps(summary, ensure_ascii=False), job_id),
                )
            else:
                job_id = uuid.uuid4()
                self._execute(
                    "INSERT INTO market.ingestion_jobs"
                    " (job_id, job_type, status, created_at, started_at, summary)"
                    " VALUES (%s, 'incremental', 'running', %s, %s, %s)",
                    (job_id, start_ts, start_ts, json.dumps(summary, ensure_ascii=False)),
                )

            # 3) call Go backend API
            base = os.getenv("TDX_API_BASE", "http://localhost:19080").rstrip("/")
            tz = dt.timezone(dt.timedelta(hours=8))
            start_dt = dt.datetime.combine(start_date, dt.time.min).replace(tzinfo=tz)
            go_payload = {
                "job_id": str(job_id),
                "codes": codes,
                "start_time": start_dt.isoformat(),
                "end_time": end_date.isoformat(),
                "workers": workers,
                "options": {
                    "truncate_before": False,
                    "max_rows_per_chunk": 500_000,
                    "source": "tdx_api",
                },
            }
            url = f"{base}{spec['go_endpoint']}"
            resp = requests.post(url, json=go_payload, timeout=15)
            resp.raise_for_status()
            data = resp.json()

            if not isinstance(data, dict) or data.get("code") != 0:
                raise RuntimeError(f"Go task error: {data}")

            # extract go task_id
            payload_data = data.get("data") if isinstance(data, dict) else None
            go_task_id = None
            if isinstance(payload_data, dict):
                raw_tid = payload_data.get("task_id")
                if isinstance(raw_tid, str) and raw_tid.strip():
                    go_task_id = raw_tid.strip()

            if not go_task_id:
                raise RuntimeError("Go ingestion response lacks task identity")

            summary["go_task_id"] = go_task_id
            # Persist the accepted task identity before polling. A watcher
            # timeout/restart must not convert an asynchronously writing Go job
            # into a failed/re-dispatchable job.
            self._execute(
                "UPDATE market.ingestion_jobs SET summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb WHERE job_id=%s",
                (json.dumps({"go_task_id": go_task_id}), job_id),
            )
            # Go periodically replaces its summary from an in-memory snapshot.
            # Keep the accepted identity in the append-only job log as well.
            self._log_ingestion_run(job_id, schedule_id, triggered_by, start_ts,
                                    "running", dict(summary), {"phase": "go_task_accepted"}, [])

            # Poll Go task until it finishes (or timeout after 40 min).
            # Go backend's markJobFinished() already updates ingestion_jobs
            # with status, finished_at, and summary (including inserted_rows),
            # so we only need to poll for status — no need to re-update the job.
            # NOTE: kline_minute_raw takes ~33 min; timeout must exceed that.
            if go_task_id:
                poll_url = f"{base}/api/tasks/{go_task_id}"
                poll_deadline = time.time() + 2400  # 40 min
                go_status = "unknown"
                while time.time() < poll_deadline:
                    time.sleep(3)
                    try:
                        poll_resp = requests.get(poll_url, timeout=10)
                        poll_resp.raise_for_status()
                        poll_data = poll_resp.json()
                        if not isinstance(poll_data, dict) or poll_data.get('code') != 0:
                            raise RuntimeError("Go task poll returned invalid status envelope")
                        task_info = poll_data.get("data") if isinstance(poll_data, dict) else poll_data
                        if isinstance(task_info, dict):
                            go_status = str(task_info.get("status", "")).lower()
                        if go_status in ("done", "completed", "success", "finished"):
                            break
                        if go_status in ("failed", "error", "cancelled"):
                            raise RuntimeError(
                                f"Go task {go_task_id} failed: {task_info.get('error', go_status)}"
                            )
                    except requests.RequestException:
                        # Go backend may be temporarily unreachable; keep trying
                        continue
                else:
                    status = "delayed"
                    summary["watcher_pending"] = True
                    summary["error"] = f"Go task {go_task_id} remains pending after watcher timeout; status={go_status}"
                    self._log_ingestion_run(
                        job_id or run_id, schedule_id, triggered_by, start_ts,
                        status, summary, {}, [], error=summary["error"],
                    )
                    return

            status = "success"
            try:
                audit_ready = self._record_refresh_audit_from_table_range(
                    dataset=dataset,
                    job_id=job_id,
                    start_date=start_date,
                    end_date=end_date,
                    data_source="tdx_api",
                    metadata={"mode": "incremental", "via": "go_init", "go_task_id": go_task_id},
                )
                if not audit_ready:
                    raise RuntimeError("raw traded-date completeness audit is not ready")
            except GoAuditSuperseded as exc:
                # Losing an overlapping day must not reclassify the Go job or
                # overwrite the newer watcher's schedule in the finally block.
                _logger.info("%s", exc)
                schedule_id = None
                return
            except Exception as audit_exc:
                raise RuntimeError(f"{dataset} Go completion audit failed: {audit_exc}") from audit_exc

        except Exception as exc:  # noqa: BLE001
            status = "failed"
            summary["error"] = str(exc)
            if job_id is not None:
                try:
                    # A database success row alone cannot override a malformed
                    # response, missing task identity, source error or failed poll.
                    self._execute(
                        "UPDATE market.ingestion_jobs SET status='failed', finished_at=NOW(), summary=COALESCE(summary::jsonb,'{}'::jsonb)||%s::jsonb WHERE job_id=%s",
                        (json.dumps(summary, ensure_ascii=False), job_id),
                    )
                except Exception as exc:
                    _logger.error("unexpected error: %s", exc)
            self._log_ingestion_run(
                job_id or run_id, schedule_id, triggered_by, start_ts,
                status, summary, {}, [], error=str(exc),
            )
        finally:
            if schedule_id:
                self._update_ingestion_schedule(schedule_id, last_run=start_ts, last_status=status,
                                                last_error=summary.get("error"))

    # ------------------------------------------------------------------
    # DB write helpers
    def _insert_testing_run(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        start_ts: dt.datetime,
    ) -> None:
        sql = """
            INSERT INTO market.testing_runs (run_id, schedule_id, triggered_by, status, started_at)
            VALUES (%s, %s, %s, 'running', %s)
        """
        self._execute(sql, (run_id, schedule_id, triggered_by, start_ts))

    def _complete_testing_run(
        self,
        run_id: uuid.UUID,
        status: str,
        finish_ts: dt.datetime,
        summary: Dict[str, Any],
        detail: Dict[str, Any],
        log: str,
    ) -> None:
        sql = """
            UPDATE market.testing_runs
               SET status=%s,
                   finished_at=%s,
                   summary=%s,
                   detail=%s,
                   log=%s
             WHERE run_id=%s
        """
        self._execute(sql, (status, finish_ts, _json_dump(summary), _json_dump(detail), log, run_id))

    def _update_testing_schedule(
        self,
        schedule_id: str,
        last_run: Optional[dt.datetime] = None,
        last_status: Optional[str] = None,
        last_error: Optional[str] = None,
        next_run: Optional[dt.datetime] = None,
        run_id: Optional[uuid.UUID] = None,
    ) -> None:
        sets: List[str] = []
        values: List[Any] = []
        if last_run is not None:
            sets.append("last_run_at=%s")
            values.append(last_run)
        if last_status is not None:
            sets.append("last_status=%s")
            values.append(last_status)
        if last_error is not None:
            sets.append("last_error=%s")
            values.append(last_error)
        if next_run is not None:
            sets.append("next_run_at=%s")
            values.append(next_run)
        if not sets:
            return
        sets.append("updated_at=%s")
        values.append(_now())
        values.append(schedule_id)
        sql = f"UPDATE market.testing_schedules SET {', '.join(sets)} WHERE schedule_id=%s"
        self._execute(sql, tuple(values))

    def _update_ingestion_schedule(
        self,
        schedule_id: str,
        last_run: Optional[dt.datetime] = None,
        last_status: Optional[str] = None,
        last_error: Optional[str] = None,
        next_run: Optional[dt.datetime] = None,
        run_id: Optional[uuid.UUID] = None,
    ) -> None:
        sets: List[str] = []
        values: List[Any] = []
        if last_run is not None:
            sets.append("last_run_at=%s")
            values.append(last_run)
        if last_status is not None:
            sets.append("last_status=%s")
            values.append(last_status)
        if last_error is not None:
            sets.append("last_error=%s")
            values.append(last_error)
        elif str(last_status or "").strip().lower() in _SCHEDULE_ERROR_CLEAR_STATUSES:
            sets.append("last_error=NULL")
        if next_run is not None:
            sets.append("next_run_at=%s")
            values.append(next_run)
        if not sets:
            return
        sets.append("updated_at=%s")
        values.append(_now())
        values.append(schedule_id)
        sql = f"UPDATE market.ingestion_schedules SET {', '.join(sets)} WHERE schedule_id=%s"
        self._execute(sql, tuple(values))

    @staticmethod
    def _extract_job_id_from_cmd(cmd: List[str]) -> Optional[uuid.UUID]:
        for i, tok in enumerate(cmd):
            if tok == "--job-id" and i + 1 < len(cmd):
                try:
                    return _make_uuid(cmd[i + 1])
                except Exception:  # noqa: BLE001
                    _logger.warning("_extract_job_id_from_cmd: invalid UUID '%s'", cmd[i + 1])
                    return None
        return None

    def _go_provider_codes(
        self, start_date: dt.date, end_date: dt.date,
        *, requested_codes: Optional[List[str]] = None,
    ) -> List[str]:
        # Reuse the existing global PIT board identity, not its buy-eligible
        # members: preserve ST/exit quotes, but never collect unsupported boards.
        from backend.services.data_integrity.stock_scope import is_supported_stock_code, stock_scope_sql

        if requested_codes is not None:
            return [str(code).strip() for code in requested_codes if is_supported_stock_code(code)]
        # The stock-basic directory may lag an IPO. A real same-window daily
        # quote is also provider-population evidence, never PIT buy eligibility.
        # delist_date is the effective terminal boundary, not a final trading
        # day. Retain a multi-day repair reaching earlier sessions and let real
        # positive quotes override the directory if its boundary is stale.
        sql = r"""WITH bounds AS (SELECT %s::date AS end_day,%s::date AS start_day), population AS (
            SELECT ts_code FROM market.stock_basic,bounds WHERE list_date<=end_day
              AND (delist_date IS NULL OR delist_date>start_day)
            UNION
            SELECT DISTINCT k.ts_code FROM market.kline_daily_raw k,bounds
             WHERE k.trade_date BETWEEN start_day AND end_day AND k.adjust_type='none'
               AND (k.volume_hand>0 OR k.volume_shares>0)
               AND (k.ts_code ~ '^(00|20|30)[0-9]{4}\.SZ$'
                 OR k.ts_code ~ '^(6[0-9]{5}|900[0-9]{3})\.SH$'
                 )
            ) SELECT ts_code FROM population WHERE TRUE"""
        sql += stock_scope_sql("ts_code") + " ORDER BY ts_code"
        rows = self._fetchall(sql, (end_date, start_date))
        return [str(row["ts_code"]).strip() for row in rows if is_supported_stock_code(row["ts_code"])]

    def _update_ingestion_job_status(
        self, job_id: uuid.UUID, status: str, start_ts: dt.datetime, summary: Dict[str, Any]
    ) -> None:
        # 读取现有 summary，避免覆盖掉脚本创建 job 时写入的范围参数
        sql_select = "SELECT summary FROM market.ingestion_jobs WHERE job_id=%s"
        rows = self._fetchall(sql_select, (job_id,))
        base: Dict[str, Any] = {}
        if rows:
            raw = rows[0].get("summary")
            if raw:
                try:
                    base = json.loads(raw) if isinstance(raw, str) else dict(raw)
                except Exception as exc:  # noqa: BLE001
                    _logger.warning("_update_ingestion_job_status: failed to parse existing summary for job %s: %s", job_id, exc)
                    base = {}
        base.update(summary or {})
        sql = """
            UPDATE market.ingestion_jobs
               SET status=%s,
                   started_at=COALESCE(started_at, %s),
                   finished_at=NOW(),
                   summary=%s
             WHERE job_id=%s
        """
        self._execute(sql, (status, start_ts, _json_dump(base), job_id))

    def _log_ingestion_run(
        self,
        run_id: uuid.UUID,
        schedule_id: Optional[str],
        triggered_by: str,
        started_at: dt.datetime,
        status: str,
        summary: Dict[str, Any],
        detail: Dict[str, Any],
        log_lines: List[str],
        error: Optional[str] = None,
    ) -> None:
        message = "\n".join([line for line in log_lines if line])
        sql = """
            INSERT INTO market.ingestion_logs (job_id, ts, level, message)
            VALUES (%s, %s, %s, %s)
        """
        # starting/queued/running/success/delayed 视为正常信息级别，仅 failed 才标记为 ERROR
        level = "INFO" if status in {"starting", "queued", "running", "success", "delayed"} else "ERROR"
        log_payload: Dict[str, Any] = {
            "run_id": str(run_id),
            "schedule_id": schedule_id,
            "triggered_by": triggered_by,
            "status": status,
            "summary": summary,
            "detail": detail,
            "error": error,
        }
        if message:
            log_payload["logs"] = message
        self._execute(sql, (run_id, started_at, level, _json_dump(log_payload)))


# Singleton instance for application-wide usage
scheduler = TDXScheduler()
