"""因子独立指标定时计算调度器。

使用 `schedule` 库 + 轻量监控线程 + DB 持久化。
通过 `market.ingestion_schedules` 表存储调度配置（dataset LIKE 'factor_metrics_%'）。
通过 `market.ingestion_jobs` 表记录任务历史。

实际计算统一通过 dispatch -> WSL scheduler API 提交，
本调度器只负责创建业务 job、提交远端任务、轮询 dispatch 状态并回写业务表。
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import math
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import cached_property
from typing import Any, Dict, List, Optional

from ...db.pg_pool import get_conn
from ..dispatch_service import DispatchService
from .dispatch_progress import build_counters, map_dispatch_status
from .factor_universe_mask_service import OFFICIAL_FACTOR_UNIVERSE_KEY
OFFICIAL_FACTOR_WINDOW_START = "2018-08-01"


logger = logging.getLogger("aistock.factor_metrics_scheduler")

FACTOR_METRICS_DATASET_PATTERN = r"^factor_metrics_[A-Za-z0-9_]+$"
_TERMINAL_DISPATCH_STATUSES = {"success", "failed", "canceled"}
_NUMERIC_TEXT_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$")


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


class FactorMetricsScheduler:
    """定时调度因子独立指标全量计算。"""

    def __init__(self) -> None:
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="fm-sched")
        self._schedule_thread: Optional[threading.Thread] = None
        self._refresh_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.RLock()
        self._jobs: Dict[str, Any] = {}
        self._job_snapshots: Dict[str, str] = {}
        self._dispatch_service = DispatchService()

    # ── 生命周期 ──

    @cached_property
    def _scheduler(self):
        # Worker/read-only imports do not require the control-plane scheduler stack.
        import schedule
        return schedule.Scheduler()

    @cached_property
    def _tracker(self):
        from ...ingestion.tdx_scheduler import _FutureTracker
        return _FutureTracker()

    def start(self, refresh_interval: int = 60) -> None:
        # Resolve dependencies synchronously before creating a scheduling thread.
        _ = self._scheduler, self._tracker
        with self._lock:
            if self._schedule_thread and self._schedule_thread.is_alive():
                return
            self._stop_event.clear()
            try:
                self.refresh_schedules()
            except Exception as exc:
                logger.warning(f"FactorMetricsScheduler 初始刷新失败: {exc}")
            self._schedule_thread = threading.Thread(
                target=self._run_loop, name="fm-schedule", daemon=True,
            )
            self._schedule_thread.start()
            if refresh_interval > 0:
                self._refresh_thread = threading.Thread(
                    target=self._refresh_loop, args=(refresh_interval,),
                    name="fm-refresh", daemon=True,
                )
                self._refresh_thread.start()

    def shutdown(self, wait: bool = False) -> None:
        self._stop_event.set()
        if self._schedule_thread:
            self._schedule_thread.join(timeout=3)
        if self._refresh_thread:
            self._refresh_thread.join(timeout=3)
        self._executor.shutdown(wait=wait)

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._scheduler.run_pending()
            except Exception as exc:
                logger.warning(f"FactorMetricsScheduler run_pending error: {exc}")
            time.sleep(1)

    def _refresh_loop(self, interval: int) -> None:
        while not self._stop_event.is_set():
            time.sleep(interval)
            try:
                self.refresh_schedules()
            except Exception as exc:
                logger.warning(f"FactorMetricsScheduler refresh error: {exc}")

    # ── 调度管理 ──

    def refresh_schedules(self) -> None:
        """从 DB 重新加载因子指标计算调度配置。"""
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT schedule_id, dataset, mode, frequency, options, enabled
                    FROM market.ingestion_schedules
                    WHERE dataset LIKE 'factor_metrics_%%'
                      AND enabled = TRUE
                """)
                cols = [desc[0] for desc in cur.description]
                rows = [dict(zip(cols, row)) for row in cur.fetchall()]

        with self._lock:
            seen: set = set()
            for row in rows:
                schedule_id = str(row["schedule_id"])
                options = row.get("options") or {}
                if isinstance(options, str):
                    options = json.loads(options)
                snapshot = json.dumps({
                    "frequency": row.get("frequency"),
                    "options": {k: v for k, v in options.items() if k not in ("monthly_binding", "definitions", "logical_roster")},
                    "dataset": row.get("dataset"),
                }, ensure_ascii=False, default=str)
                seen.add(schedule_id)
                if self._job_snapshots.get(schedule_id) == snapshot:
                    continue
                self._cancel_job(schedule_id)
                job = self._register_job(row, options)
                if job:
                    self._jobs[schedule_id] = job
                    self._job_snapshots[schedule_id] = snapshot
                    logger.info(f"注册因子指标调度: {schedule_id} ({row.get('dataset')}, {row.get('frequency')})")
            for schedule_id in list(self._jobs.keys()):
                if schedule_id not in seen:
                    self._cancel_job(schedule_id)
                    self._job_snapshots.pop(schedule_id, None)

    def _cancel_job(self, schedule_id: str) -> None:
        import schedule

        job = self._jobs.pop(schedule_id, None)
        if job:
            try:
                self._scheduler.cancel_job(job)
            except schedule.ScheduleError as exc:
                logger.warning(f"取消调度任务异常 schedule={schedule_id}: {exc}")

    def _register_job(self, row: Dict[str, Any], options: Dict[str, Any]) -> Optional[Any]:
        from ...ingestion.tdx_scheduler import _build_frequency_job

        job = _build_frequency_job(self._scheduler, row.get("frequency", ""), options)
        if not job:
            return None
        schedule_id = str(row["schedule_id"])
        dataset = row.get("dataset", "factor_metrics_compute")
        job.do(self._scheduled_run, schedule_id, dataset, options).tag(f"factor_metrics:{schedule_id}")
        return job

    def _scheduled_run(self, schedule_id: str, dataset: str, options: Dict[str, Any]) -> dict[str, Any] | None:
        key = f"factor_metrics:{schedule_id}"
        if self._tracker.is_running(key):
            logger.info(f"跳过调度 {schedule_id}: 上一次计算仍在运行")
            return
        result = self.submit_job(schedule_id, dataset, options, triggered_by="schedule")
        if result.get("status") == "busy":
            logger.info("schedule %s blocked by official dispatch %s (%s)",
                        schedule_id, result["task_id"], result["job_status"])
        return result

    # ── 提交任务 ──

    def submit_job(
        self,
        schedule_id: Optional[str],
        dataset: str,
        options: Dict[str, Any],
        triggered_by: str = "manual",
    ) -> dict[str, Any]:
        """创建 ingestion_jobs 记录并提交 dispatch 任务。"""
        from .factor_compute_preflight import ComputeConflict, active_compute, batch_inputs, metric_publication_expectation
        from .monthly_factor_plan import preview, publication_address

        if not isinstance(dataset, str) or not re.fullmatch(FACTOR_METRICS_DATASET_PATTERN, dataset):
            raise ValueError("Expected a factor_metrics_ dataset")

        if triggered_by == "schedule" and not any(options.get(k) for k in (
                "cache_generation", "source_binding_digest", "resumed_from_task_id", "logical_binding_digest")):
            from .monthly_factor_plan import frozen_job_identity
            options = {key: value for key, value in options.items()
                       if key not in frozen_job_identity(options)
                       and key not in ("start_date", "window_train_start", "window_backtest_end")}
        bound = batch_inputs(options, correlation=False)

        address = publication_address(bound, current=not bound["factor_names"])
        if not bound["factor_names"]:
            return {**preview(bound["monthly_binding"]), **address, "ok": True, "status": "already_current"}
        existing = active_compute(bound["monthly_binding"], bound)
        if existing:
            return dict(ok=False, **existing, pending=bound["factor_names"], **preview(bound["monthly_binding"]))
        options = {**options, **bound}
        tracker = self._tracker
        job_id = uuid.uuid4()
        node_id = str(bound["monthly_binding"]["dataset_binding"].get("node_id") or options["node_id"])
        max_workers = max(1, min(16, int(options.get("workers") or 4)))
        timeout_per_factor = max(60, min(3600, int(options.get("timeout_per_factor") or 600)))

        job_type = "init"
        raw_factor_names = options.get("factor_names")
        factor_names = None
        if isinstance(raw_factor_names, str):
            factor_names = [name.strip() for name in raw_factor_names.split(",") if name.strip()] or None
        elif isinstance(raw_factor_names, list):
            factor_names = [str(name).strip() for name in raw_factor_names if str(name).strip()] or None

        payload = self._build_official_full_compute_payload(
            factor_names=factor_names,
            options=options,
            max_workers=max_workers,
            timeout_per_factor=timeout_per_factor,
        )

        summary_payload = {
            **preview(bound["monthly_binding"]), **address,
            **{k: bound[k] for k in ("logical_binding_digest", "host_runtime_binding") if k in bound},
            "dataset": dataset,
            "job_type": job_type,
            "triggered_by": triggered_by,
            "schedule_id": str(schedule_id) if schedule_id else None,
            "options": {k: v for k, v in options.items() if k not in ("monthly_binding", "definitions", "logical_roster")},
            "node_id": node_id,
            "status_source": "dispatch",
            "counters": self._build_counters("queued", 0),
            "progress": 0,
        }

        inserted_dispatch_id = None

        def insert_job(cur, dispatch_id):
            nonlocal inserted_dispatch_id
            summary = dict(summary_payload, dispatch_task_id=dispatch_id)
            if payload.get("resumed_from_task_id"):
                summary["resumed_from_task_id"] = payload["resumed_from_task_id"]
            cur.execute(
                """INSERT INTO market.ingestion_jobs
                   (job_id, job_type, status, created_at, summary)
                   VALUES (%s, %s, 'queued', NOW(), %s)""",
                (str(job_id), job_type, json.dumps(summary, ensure_ascii=False, default=str)),
            )
            inserted_dispatch_id = str(dispatch_id)

        payload["task_id"] = str(job_id)
        expected = metric_publication_expectation(payload)
        try:
            created = asyncio.run(self._dispatch_service.create_and_submit_task({
                "task_name": f"official_factor_full_compute_{payload['end_date']}_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}",
                "task_type": "official_factor_full_compute",
                "node_id": node_id,
                "payload": payload,
                "dataset_binding": bound["monthly_binding"]["dataset_binding"],
                "_insert_metrics_job": insert_job,
                "all_duration": options.get("all_duration") or "72:00:00",
            }))
        except ComputeConflict as exc:
            return dict(ok=False, **exc.conflict, pending=bound["factor_names"], **preview(bound["monthly_binding"]))
        except Exception as exc:
            logger.error("submit official factor full-compute dispatch task failed: %s", exc, exc_info=True)
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status="failed")
            if inserted_dispatch_id:
                # The callback precedes commit. Only a durable dispatch proves the joint insert committed.
                dispatch = self._dispatch_service.get_task(inserted_dispatch_id)
                if dispatch and str(dispatch["task_id"]) == inserted_dispatch_id:
                    self._update_job_status(str(job_id), "failed", {
                        "error": str(exc),
                        "node_id": node_id,
                        "counters": self._build_counters("failed", 0),
                        "progress": 0,
                    })
            raise

        dispatch_task_id = str(created["task_id"])
        initial_status = str(created.get("status") or "queued")
        local_status = self._map_dispatch_status(initial_status)
        if local_status == "success":
            # A fast dispatch still needs the same publication proof as a later completion.
            local_status = "running"
        initial_summary = {
            **preview(bound["monthly_binding"]), **address,
            "dispatch_task_id": dispatch_task_id,
            "remote_task_id": created.get("remote_task_id"),
            "node_id": node_id,
            "dispatch_status": initial_status,
            "progress": 0,
            "counters": self._build_counters(local_status, 0),
            "message": created.get("log_tail"),
        }
        self._update_job_status(str(job_id), local_status, initial_summary)

        from .task_admission import REMOTE

        if local_status in {"failed", "canceled"} and not (
                local_status == "failed" and node_id == REMOTE and expected):
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status=local_status)
            return dict(ok=False, status=local_status, job_id=str(job_id), **preview(bound["monthly_binding"]))

        key = f"factor_metrics:{schedule_id}" if schedule_id else f"factor_metrics-manual:{job_id}"
        future = self._executor.submit(
            self._monitor_dispatch_task,
            str(job_id),
            schedule_id,
            dispatch_task_id,
            bool(options.get("one_shot")),
            self._dispatch_summary_fingerprint(local_status, initial_summary),
            expected,
        )
        tracker.add(key, future)
        future.add_done_callback(lambda _: tracker.remove(key))

        if local_status == "failed":
            # The monitor still has to import a possible parked attempt.
            return dict(ok=False, status=local_status, job_id=str(job_id), **preview(bound["monthly_binding"]))
        if schedule_id:
            self._update_schedule_status(schedule_id, last_status=local_status)

        logger.info(
            "提交因子指标计算: job=%s, dispatch=%s, dataset=%s, node=%s",
            job_id, dispatch_task_id, dataset, node_id,
        )
        return {**preview(bound["monthly_binding"]), **address, "ok": True,
                "status": "submitted", "job_id": str(job_id)}

    def _build_official_full_compute_payload(
        self,
        *,
        factor_names: Optional[List[str]],
        options: Dict[str, Any],
        max_workers: int,
        timeout_per_factor: int,
    ) -> Dict[str, Any]:
        """Build the only supported scheduler payload for official metrics jobs."""
        from .factor_compute_preflight import batch_inputs

        if "monthly_binding" in options:
            plan = options["monthly_binding"]
            from .monthly_factor_plan import preview
            from .factor_identity import BINDING_FIELDS

            bound = {
                **{k: options[k] for k in BINDING_FIELDS if k in options},
                **preview(plan), "monthly_binding": plan, "factor_names": factor_names,
                "definitions": options["definitions"], "cache_generation": options.get("cache_generation"),
            }
        else:
            bound = batch_inputs({**options, "factor_names": factor_names})
        start_date = bound["start_date"]
        end_date = bound["backtest_end"]
        factor_data_dir = bound["factor_data_dir"]
        qlib_bin_path = bound["qlib_bin_path"]
        return {
            **bound,
            "task_type": "official_factor_full_compute",
            "handler_task_type": "official_factor_full_compute",
            "factor_names": bound["factor_names"],
            "factor_data_dir": factor_data_dir,
            "start_date": start_date,
            "end_date": end_date,
            "window_train_start": start_date,
            "window_backtest_end": end_date,
            "include_disabled": bool(options.get("include_disabled", False)),
            "batch_size": max(1, min(int(max_workers or 1) * 4, 32)),
            "workers": max_workers,
            "max_workers": max_workers,
            "timeout_per_factor": timeout_per_factor,
            "force": bool(options.get("force", False)),
            "qlib_bin_path": str(qlib_bin_path) if qlib_bin_path else None,
            "universe_key": str(options.get("universe_key") or OFFICIAL_FACTOR_UNIVERSE_KEY),
            "cache_source": "official_offline_backtest_factor_data",
            "code_source": "code_text",
        }

    @staticmethod
    def _normalize_window_date(value: Any) -> str:
        raw = str(value or "").strip()
        if len(raw) == 8 and raw.isdigit():
            return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
        if not raw:
            raise ValueError("official factor cache window date is required")
        try:
            dt.datetime.strptime(raw, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError(f"official factor cache window date must be YYYY-MM-DD: {raw}") from exc
        return raw

    def continuation_job(self, payload):
        from .factor_compute_preflight import metric_publication_expectation
        from .monthly_factor_plan import preview

        expected = metric_publication_expectation(payload)
        identity = preview(payload["monthly_binding"])

        def insert(cur, dispatch_id):
            summary = dict({**identity, **expected}, dispatch_task_id=str(dispatch_id), status_source="dispatch",
                           dataset="factor_metrics_compute", job_type="factor_metrics_compute",
                           mode="host_continuation", publication_status="pending",
                           counters=self._build_counters("queued", 0), progress=0,
                           continuation_grant=payload["host_continuation"]["grant"],
                           node_id=payload["host_runtime_binding"]["node_id"],
                           resumed_from_task_id=payload["resumed_from_task_id"])
            cur.execute(
                """INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at, summary)
                   VALUES (%s, 'init', 'queued', NOW(), %s)""",
                (payload["task_id"], json.dumps(summary)),
            )

        return insert

    def continuation_monitored(self, worker):
        return self._tracker.is_running("factor_metrics-manual:" + worker)

    def monitor_continuation(self, task, payload):
        from .factor_compute_preflight import metric_publication_expectation

        key = "factor_metrics-manual:" + payload["task_id"]
        tracker = self._tracker
        with self._lock:
            if self.continuation_monitored(payload["task_id"]):
                return
            future = self._executor.submit(self._monitor_dispatch_task, payload["task_id"], None, str(task["task_id"]),
                                           False, None, metric_publication_expectation(payload))
            tracker.add(key, future)
            future.add_done_callback(lambda _: tracker.remove(key))

    def _monitor_dispatch_task(
        self,
        job_id: str,
        schedule_id: Optional[str],
        dispatch_task_id: str,
        one_shot: bool,
        initial_fingerprint: Optional[str] = None,
        expected_publication: Optional[dict] = None,
    ) -> None:
        """Consume process-local dispatch observations and mirror real changes."""
        generation = 0
        last_fingerprint = initial_fingerprint
        try:
            while not self._stop_event.is_set():
                wait_observation = getattr(self._dispatch_service, "wait_for_task_observation", None)
                if callable(wait_observation):
                    generation, task = wait_observation(
                        dispatch_task_id,
                        after_generation=generation,
                        timeout=65.0,
                    )
                else:
                    task = self._dispatch_service.get_task(dispatch_task_id)
                if not task:
                    raise RuntimeError(f"dispatch task 不存在: {dispatch_task_id}")

                dispatch_status = str(task.get("status") or "queued")
                progress = self._coerce_progress(task.get("progress_pct"))
                local_status = self._map_dispatch_status(dispatch_status)

                if dispatch_status not in _TERMINAL_DISPATCH_STATUSES:
                    summary = {
                        "dispatch_task_id": dispatch_task_id,
                        "remote_task_id": task.get("remote_task_id"),
                        "node_id": task.get("node_id"),
                        "dispatch_status": dispatch_status,
                        "progress": progress,
                        "message": task.get("log_tail"),
                        "counters": self._build_counters(local_status, progress),
                    }
                    fingerprint = self._dispatch_summary_fingerprint(local_status, summary)
                    if fingerprint != last_fingerprint:
                        self._update_job_status(job_id, local_status, summary)
                        last_fingerprint = fingerprint
                    if not callable(wait_observation):
                        self._stop_event.wait(60.0)
                    continue

                result_bundle = asyncio.run(self._dispatch_service.get_task_results(dispatch_task_id))
                latest_result = result_bundle.get("latest_result") or {}
                if dispatch_status == "success" and latest_result.get("success") is False:
                    local_status = "failed"
                if expected_publication and (local_status == "success" or latest_result.get("parked")):
                    from .factor_compute_preflight import (
                        metric_publication_expectation, verify_terminal_publication,
                    )
                    from .task_admission import REMOTE

                    if expected_publication.get("required_version") and "config" not in task:
                        task = self._dispatch_service.get_task(dispatch_task_id)
                    config = task.get("config") or {}
                    if isinstance(config, str):
                        config = json.loads(config)
                    submitted = config.get("payload") or {}
                    parked = local_status == "failed" and latest_result.get("parked") is True
                    if expected_publication.get("required_version") and (
                            parked or task.get("node_id") != REMOTE or not latest_result.get("published_generation")
                            or latest_result.get("recovery") or not submitted.get("host_continuation")):
                        raise ValueError("continuation_result_unpublishable")
                    if (task.get("node_id") == REMOTE and (latest_result.get("published_generation") or parked)
                            and submitted.get("logical_roster")
                            and latest_result.get("recovery") != "publication_readback_only"):
                        from .compute_generation_transfer import pull_completed_monthly

                        if metric_publication_expectation(submitted) != expected_publication:
                            raise ValueError("dispatch_attempt_changed")
                        pull_completed_monthly(config, latest_result)
                    if local_status == "success":
                        verify_terminal_publication(expected_publication, latest_result)
                final_summary = self._build_terminal_summary(task, latest_result, local_status)
                if expected_publication and expected_publication.get("required_version"):
                    final_summary["publication_status"] = "published" if local_status == "success" else "failed"
                self._update_job_status(job_id, local_status, final_summary)
                if schedule_id:
                    self._update_schedule_status(schedule_id, last_status=local_status)
                if one_shot and schedule_id:
                    self._disable_schedule(schedule_id)
                return
        except Exception as exc:
            logger.error("监控因子指标 dispatch 任务失败 job=%s dispatch=%s: %s", job_id, dispatch_task_id, exc, exc_info=True)
            self._update_job_status(job_id, "failed", {
                "dispatch_task_id": dispatch_task_id,
                "error": str(exc),
                **({"publication_status": "failed"} if expected_publication and expected_publication.get(
                    "required_version") else {}),
                "counters": self._build_counters("failed", 0),
                "progress": 0,
            })
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status="failed")

    @staticmethod
    def _dispatch_summary_fingerprint(status: str, summary: Dict[str, Any]) -> str:
        return json.dumps(
            {"status": status, "summary": summary},
            ensure_ascii=False,
            sort_keys=True,
            default=str,
            separators=(",", ":"),
        )

    @staticmethod
    def _build_terminal_summary(
        task: Dict[str, Any],
        latest_result: Dict[str, Any],
        local_status: str,
    ) -> Dict[str, Any]:
        progress = 100 if local_status == "success" else FactorMetricsScheduler._coerce_progress(task.get("progress_pct"))
        eligible_factors = latest_result.get("eligible_factors") or []
        db_result = latest_result.get("db_result") if isinstance(latest_result.get("db_result"), dict) else None
        summary: Dict[str, Any] = {
            "dispatch_task_id": task.get("task_id"),
            "remote_task_id": task.get("remote_task_id"),
            "node_id": task.get("node_id"),
            "dispatch_status": task.get("status"),
            "progress": progress,
            "message": task.get("log_tail"),
            "error": latest_result.get("error") or task.get("error_message"),
            "eligible_factor_count": len(eligible_factors),
            "calc_batch_id": latest_result.get("calc_batch_id"),
            "snapshot_date": latest_result.get("snapshot_date"),
            "pipeline_version": latest_result.get("pipeline_version"),
            "code_source": latest_result.get("code_source"),
            "cache_source": latest_result.get("cache_source"),
            "data_start": latest_result.get("data_start"),
            "data_end": latest_result.get("data_end"),
            "factor_data_dir": latest_result.get("factor_data_dir"),
            "counters": FactorMetricsScheduler._build_counters(local_status, progress),
        }
        if local_status == "success":
            from .monthly_factor_plan import terminal_publication
            summary.update(terminal_publication(latest_result))
        if db_result is not None:
            summary["db_result"] = db_result
            inserted = db_result.get("inserted")
            if inserted is None or inserted == "":
                summary["inserted_rows"] = 0
            elif isinstance(inserted, int) and not isinstance(inserted, bool):
                summary["inserted_rows"] = int(inserted)
            elif isinstance(inserted, float) and math.isfinite(inserted):
                summary["inserted_rows"] = int(inserted)
            elif isinstance(inserted, str) and _NUMERIC_TEXT_RE.fullmatch(inserted.strip()):
                numeric_inserted = float(inserted)
                if math.isfinite(numeric_inserted):
                    summary["inserted_rows"] = int(numeric_inserted)
                else:
                    summary["inserted_rows_error"] = "invalid_inserted_count"
                    logger.warning("dispatch result returned non-finite inserted count")
            else:
                summary["inserted_rows_error"] = "invalid_inserted_count"
                logger.warning("dispatch result returned invalid inserted count type=%s", type(inserted).__name__)
        return summary

    @staticmethod
    def _coerce_progress(value: Any) -> int:
        if value is None or value == "":
            return 0
        numeric: Optional[float]
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            numeric = float(value)
        elif isinstance(value, str) and _NUMERIC_TEXT_RE.fullmatch(value.strip()):
            numeric = float(value)
        else:
            logger.warning("dispatch task returned invalid progress type=%s", type(value).__name__)
            return 0
        if not math.isfinite(numeric):
            logger.warning("dispatch task returned non-finite progress")
            return 0
        return max(0, min(100, int(numeric)))

    _build_counters = staticmethod(build_counters)
    _map_dispatch_status = staticmethod(map_dispatch_status)

    # ── 辅助方法 ──

    @staticmethod
    def _update_job_status(job_id: str, status: str, summary: Optional[dict] = None) -> None:
        sets = ["status = %s"]
        vals: list = [status]
        if status == "running":
            sets.append("started_at = COALESCE(started_at, NOW())")
        elif status in ("success", "failed", "canceled"):
            sets.append("finished_at = COALESCE(finished_at, NOW())")
        if summary:
            sets.append("summary = COALESCE(summary, '{}'::jsonb) || %s::jsonb")
            vals.append(json.dumps(summary, ensure_ascii=False, default=str))
        vals.append(job_id)
        try:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"UPDATE market.ingestion_jobs SET {', '.join(sets)} WHERE job_id = %s",
                        tuple(vals),
                    )
                    if cur.rowcount != 1:
                        raise RuntimeError(f"Missing factor metrics ingestion receipt job={job_id} status={status}")
                conn.commit()
        except Exception:
            logger.exception("Factor metrics lifecycle update failed job=%s status=%s", job_id, status)
            raise

    def _update_schedule_status(
        self,
        schedule_id: str,
        last_status: Optional[str] = None,
    ) -> None:
        sets = ["last_run_at=%s", "updated_at=%s"]
        values: List[Any] = [_now(), _now()]
        if last_status:
            sets.append("last_status=%s")
            values.append(last_status)
        job = self._jobs.get(schedule_id)
        if job and hasattr(job, "next_run") and job.next_run:
            nr = job.next_run
            if nr.tzinfo is None:
                nr = nr.replace(tzinfo=dt.timezone.utc)
            sets.append("next_run_at=%s")
            values.append(nr)
        values.append(schedule_id)
        try:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"UPDATE market.ingestion_schedules SET {', '.join(sets)} WHERE schedule_id=%s",
                        tuple(values),
                    )
                conn.commit()
        except Exception as exc:
            logger.error(f"更新调度状态失败 schedule={schedule_id}: {exc}")

    @staticmethod
    def _disable_schedule(schedule_id: str) -> None:
        """单次任务执行完后自动禁用。"""
        try:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE market.ingestion_schedules SET enabled = FALSE, updated_at = NOW() WHERE schedule_id = %s",
                        (schedule_id,),
                    )
                conn.commit()
            logger.info(f"单次任务已自动禁用: {schedule_id}")
        except Exception as exc:
            logger.error(f"禁用 one_shot 调度失败 schedule={schedule_id}: {exc} — 任务将在下次调度时重复执行！")

    def get_status(self) -> Dict[str, Any]:
        """返回调度器当前状态。"""
        with self._lock:
            return {
                "running": bool(self._schedule_thread and self._schedule_thread.is_alive()),
                "schedule_count": len(self._jobs),
                "schedules": list(self._jobs.keys()),
            }


factor_metrics_scheduler = FactorMetricsScheduler()
