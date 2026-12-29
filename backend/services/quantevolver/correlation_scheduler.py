"""因子相关性计算调度器。

使用 `schedule` 库 + 轻量监控线程 + DB 持久化。
通过 `market.ingestion_schedules` 表存储调度配置（dataset LIKE 'correlation_%'）。
通过 `market.ingestion_jobs` 表记录任务历史。

实际计算统一通过 dispatch -> WSL scheduler API 提交，
本调度器只负责创建业务 job、提交远端任务、轮询 dispatch 状态并回写业务表。
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

import schedule

from ...db.pg_pool import get_conn
from ...ingestion.tdx_scheduler import _build_frequency_job, _FutureTracker
from ...infra import g12_recovery as recovery
from ..dispatch_service import DispatchService
from .factor_eligibility_service import FactorEligibilityService

logger = logging.getLogger("aistock.correlation_scheduler")

_DEFAULT_DISPATCH_NODE_ID = os.getenv("AISTOCK_DEFAULT_GPU_NODE_ID", "wsl2-5080")
_TERMINAL_DISPATCH_STATUSES = {"success", "failed", "canceled"}


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


class CorrelationScheduler:
    """定时调度因子相关性计算任务。"""

    def __init__(self) -> None:
        self._scheduler = schedule.Scheduler()
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="corr-sched")
        self._schedule_thread: Optional[threading.Thread] = None
        self._refresh_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._tracker = _FutureTracker()
        self._lock = threading.RLock()
        self._jobs: Dict[str, schedule.Job] = {}
        self._job_snapshots: Dict[str, str] = {}
        self._dispatch_service = DispatchService()

    # ── 生命周期 ──

    def start(self, refresh_interval: int = 60) -> None:
        with self._lock:
            if self._schedule_thread and self._schedule_thread.is_alive():
                return
            self._stop_event.clear()
            try:
                self.refresh_schedules()
            except Exception as exc:
                logger.warning(f"CorrelationScheduler 初始刷新失败: {exc}")
            self._schedule_thread = threading.Thread(
                target=self._run_loop, name="corr-schedule", daemon=True,
            )
            self._schedule_thread.start()
            if refresh_interval > 0:
                self._refresh_thread = threading.Thread(
                    target=self._refresh_loop, args=(refresh_interval,),
                    name="corr-refresh", daemon=True,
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
                logger.warning(f"CorrelationScheduler run_pending error: {exc}")
            time.sleep(1)

    def _refresh_loop(self, interval: int) -> None:
        while not self._stop_event.is_set():
            time.sleep(interval)
            try:
                self.refresh_schedules()
            except Exception as exc:
                logger.warning(f"CorrelationScheduler refresh error: {exc}")

    # ── 调度管理 ──

    def refresh_schedules(self) -> None:
        """从 DB 重新加载相关性计算调度配置。"""
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT schedule_id, dataset, mode, frequency, options, enabled
                    FROM market.ingestion_schedules
                    WHERE dataset LIKE 'correlation_%%'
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
                    "options": {k: v for k, v in options.items() if k not in ("monthly_binding", "definitions")},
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
                    logger.info(f"注册相关性调度: {schedule_id} ({row.get('dataset')}, {row.get('frequency')})")
            for schedule_id in list(self._jobs.keys()):
                if schedule_id not in seen:
                    self._cancel_job(schedule_id)
                    self._job_snapshots.pop(schedule_id, None)

    def _cancel_job(self, schedule_id: str) -> None:
        job = self._jobs.pop(schedule_id, None)
        if job:
            try:
                self._scheduler.cancel_job(job)
            except schedule.ScheduleError:
                pass

    def _register_job(self, row: Dict[str, Any], options: Dict[str, Any]) -> Optional[schedule.Job]:
        job = _build_frequency_job(self._scheduler, row.get("frequency", ""), options)
        if not job:
            return None
        schedule_id = str(row["schedule_id"])
        dataset = row.get("dataset", "correlation_full")
        job.do(self._scheduled_run, schedule_id, dataset, options).tag(f"correlation:{schedule_id}")
        return job

    def _scheduled_run(self, schedule_id: str, dataset: str, options: Dict[str, Any]) -> None:
        key = f"correlation:{schedule_id}"
        if self._tracker.is_running(key):
            logger.info(f"跳过调度 {schedule_id}: 上一次计算仍在运行")
            return
        self.submit_job(schedule_id, dataset, options, triggered_by="schedule")

    # ── 提交任务 ──

    def submit_job(
        self,
        schedule_id: Optional[str],
        dataset: str,
        options: Dict[str, Any],
        triggered_by: str = "manual",
    ) -> uuid.UUID:
        """创建 ingestion_jobs 记录并提交 dispatch 任务。"""
        from .factor_compute_preflight import batch_inputs
        from .monthly_factor_plan import preview

        if triggered_by == "schedule":
            from .monthly_factor_plan import frozen_job_identity
            options = {key: value for key, value in options.items()
                       if key not in frozen_job_identity(options)
                       and key not in ("start_date", "window_train_start", "window_backtest_end")}
        from .correlation_chunks import device_route
        route = device_route(options, preserve_constraints=True)
        bound = {**batch_inputs(options, correlation=True), **route}
        if not bound["factor_names"]:
            raise ValueError("correlation requires an eligible pair")
        options = {**options, **bound}
        job_id = uuid.uuid4()
        factor_names = bound["factor_names"]
        factor_count = len(factor_names)
        node_id = str(options.get("node_id") or _DEFAULT_DISPATCH_NODE_ID)
        job_type = "init"

        summary_payload = {
            **preview(bound["monthly_binding"]),
            "cache_generation": bound["cache_generation"], "catalog_digest": bound["catalog_digest"],
            "dataset": dataset,
            "job_type": job_type,
            "triggered_by": triggered_by,
            "schedule_id": str(schedule_id) if schedule_id else None,
            "options": {k: v for k, v in options.items() if k not in ("monthly_binding", "definitions")},
            "node_id": node_id,
            "requested_factor_count": len(options.get("factor_names") or factor_names),
            "eligible_factor_count": factor_count,
            "status_source": "dispatch",
            "counters": self._build_counters("queued", 0),
            "progress": 0,
        }

        def insert_job(cur, task_id):
            summary = dict(summary_payload, dispatch_task_id=task_id) if task_id else summary_payload
            cur.execute(
                """INSERT INTO market.ingestion_jobs
                   (job_id, job_type, status, created_at, summary)
                   VALUES (%s, %s, 'queued', NOW(), %s)""",
                (str(job_id), job_type, json.dumps(summary, ensure_ascii=False, default=str)),
            )

        if not recovery.target(node_id):
            with get_conn() as conn:
                with conn.cursor() as cur:
                    insert_job(cur, None)
                conn.commit()

        if not factor_names:
            msg = f"调度 {schedule_id}: 无可计算的因子"
            logger.warning(msg)
            self._update_job_status(str(job_id), "failed", {"error": msg, "counters": self._build_counters("failed", 0), "progress": 0})
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status="failed")
            return dict(ok=False, status="failed", job_id=str(job_id), **preview(bound["monthly_binding"]))

        payload = {
            **bound,
            "factor_names": factor_names,
            "as_of_date": bound["as_of_date"],
            "job_id": str(job_id),
            "data_date": bound["data_date"],
        }

        try:
            created = asyncio.run(self._dispatch_service.create_and_submit_task({
                "task_name": f"correlation_full_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}",
                "task_type": "correlation_compute",
                "node_id": node_id,
                "payload": payload,
                "dataset_binding": bound["monthly_binding"]["dataset_binding"],
                **({"_insert_metrics_job": insert_job} if recovery.target(node_id) else {}),
            }))
        except recovery.Held as exc:
            return dict(ok=False, status="RECOVERY_HELD", job_id=str(job_id), **exc.detail)
        except Exception as exc:
            if recovery.target(node_id):
                recovery.hold("CORRELATION_SUBMISSION_UNKNOWN")
            logger.error("提交相关性 dispatch 任务失败: %s", exc, exc_info=True)
            self._update_job_status(str(job_id), "failed", {
                "error": str(exc),
                "node_id": node_id,
                "counters": self._build_counters("failed", 0),
                "progress": 0,
            })
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status="failed")
            raise

        recovery.require(node_id)
        if recovery.target(node_id) and not created.get("remote_task_id"):
            recovery.hold("MISSING_REMOTE_ID")
        dispatch_task_id = str(created["task_id"])
        initial_status = str(created.get("status") or "queued")
        local_status = self._map_dispatch_status(initial_status)
        initial_summary = {
            "dispatch_task_id": dispatch_task_id,
            "remote_task_id": created.get("remote_task_id"),
            "node_id": node_id,
            "dispatch_status": initial_status,
            "counters": self._build_counters(local_status, 0),
            "progress": 0,
            "eligible_factor_count": factor_count,
            "message": created.get("log_tail"),
        }
        self._mirror(str(job_id), local_status, initial_summary, created)

        if local_status in {"failed", "canceled"}:
            if schedule_id:
                self._update_schedule_status(schedule_id, last_status=local_status)
            return dict(ok=False, status=local_status, job_id=str(job_id), **preview(bound["monthly_binding"]))

        key = f"correlation:{schedule_id}" if schedule_id else f"correlation-manual:{job_id}"
        future = self._executor.submit(
            self._monitor_dispatch_task,
            str(job_id),
            schedule_id,
            dispatch_task_id,
            factor_count,
            self._dispatch_summary_fingerprint(local_status, initial_summary),
        )
        self._tracker.add(key, future)
        future.add_done_callback(lambda _: self._tracker.remove(key))

        if schedule_id:
            self._update_schedule_status(schedule_id, last_status=local_status)

        logger.info(
            "提交相关性计算: job=%s, dispatch=%s, factors=%d, node=%s",
            job_id, dispatch_task_id, factor_count, node_id,
        )
        return dict(ok=True, status="submitted", job_id=str(job_id), cache_generation=bound["cache_generation"],
                    catalog_digest=bound["catalog_digest"], **preview(bound["monthly_binding"]))

    def _monitor_dispatch_task(
        self,
        job_id: str,
        schedule_id: Optional[str],
        dispatch_task_id: str,
        factor_count: int,
        initial_fingerprint: Optional[str] = None,
    ) -> None:
        """Consume process-local dispatch observations and mirror real changes."""
        generation = 0
        last_fingerprint = initial_fingerprint
        task = None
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

                if (not task.get("node_id") or recovery.target(task.get("node_id"), task.get("_node_url"))) and (
                        task.get("task_id") != dispatch_task_id or not task.get("node_id")
                        or not task.get("remote_task_id") or not task.get("status")):
                    logger.warning("G12 UNKNOWN incomplete factor observation dispatch=%s", dispatch_task_id)
                    return
                recovery.require(task["node_id"], task.get("_node_url"))
                dispatch_status = str(task["status"])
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
                        "eligible_factor_count": factor_count,
                        "counters": self._build_counters(local_status, progress),
                    }
                    fingerprint = self._dispatch_summary_fingerprint(local_status, summary)
                    if fingerprint != last_fingerprint:
                        self._mirror(job_id, local_status, summary, task)
                        last_fingerprint = fingerprint
                    if not callable(wait_observation):
                        self._stop_event.wait(60.0)
                    continue

                result_bundle = asyncio.run(self._dispatch_service.get_task_results(dispatch_task_id))
                latest_result = result_bundle.get("latest_result") or {}
                if result_bundle.get("_node_url"):
                    original = task.get("_node_url")
                    if original and recovery.target(task["node_id"], original) and original.rstrip("/") != result_bundle["_node_url"]:
                        recovery.hold("NODE_BINDING_CHANGED")
                    task = dict(task, _node_url=result_bundle["_node_url"])
                if recovery.target(task["node_id"], task.get("_node_url")):
                    recovery.require(task["node_id"], task.get("_node_url"))
                    recovery.check_mirror(result_bundle, task, job_id)
                if dispatch_status == "success" and latest_result.get("success") is False:
                    local_status = "failed"
                final_summary = self._build_terminal_summary(task, latest_result, factor_count, local_status)
                with recovery.ledger.fence(task["node_id"], task.get("_node_url")):
                    self._mirror(job_id, local_status, final_summary, task)
                    if schedule_id:
                        self._update_schedule_status(schedule_id, last_status=local_status)
                return
        except Exception as exc:
            logger.error("G12 UNKNOWN correlation observation job=%s dispatch=%s error=%s",
                         job_id, dispatch_task_id, type(exc).__name__, exc_info=True)
            if task and recovery.target(task.get("node_id"), task.get("_node_url")) and not isinstance(exc, recovery.Held):
                recovery.ledger.observe(reason="CORRELATION_OBSERVATION_UNKNOWN")

            elif task and task.get("node_id") and not isinstance(exc, recovery.Held):
                self._update_job_status(job_id, "failed", {
                    "dispatch_task_id": dispatch_task_id, "error": str(exc),
                    "counters": self._build_counters("failed", 0), "progress": 0,
                })
                if schedule_id:
                    self._update_schedule_status(schedule_id, last_status="failed")

    def _mirror(self, job_id, status, summary, task):
        if not recovery.target(task.get("node_id"), task.get("_node_url")):
            return self._update_job_status(job_id, status, summary)
        from .factor_metrics_scheduler import FactorMetricsScheduler

        if not task.get("updated_at"):
            raise recovery.Held("MISSING_ROW_VERSION")
        with recovery.ledger.fence(task["node_id"], task.get("_node_url")):
            return FactorMetricsScheduler._update_job_status(job_id, status, summary, observed=task)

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
        factor_count: int,
        local_status: str,
    ) -> Dict[str, Any]:
        progress = 100 if local_status == "success" else CorrelationScheduler._coerce_progress(task.get("progress_pct"))
        summary: Dict[str, Any] = {
            "dispatch_task_id": task.get("task_id"),
            "remote_task_id": task.get("remote_task_id"),
            "node_id": task.get("node_id"),
            "dispatch_status": task.get("status"),
            "progress": progress,
            "message": task.get("log_tail"),
            "error": latest_result.get("error") or task.get("error_message"),
            "eligible_factor_count": factor_count,
            "counters": CorrelationScheduler._build_counters(local_status, progress),
        }
        if latest_result.get("as_of_date"):
            summary["as_of_date"] = latest_result.get("as_of_date")
        if latest_result.get("data_date"):
            summary["data_date"] = latest_result.get("data_date")
        if latest_result.get("hdf5_path"):
            summary["hdf5_path"] = latest_result.get("hdf5_path")
        metadata = latest_result.get("metadata")
        if isinstance(metadata, dict):
            for key in ("avg_correlation", "num_high_corr_07", "hdf5_path"):
                if key in metadata and key not in summary:
                    summary[key] = metadata[key]
        artifacts = latest_result.get("artifacts")
        if isinstance(artifacts, dict):
            summary["artifacts"] = artifacts
        return summary

    @staticmethod
    def _coerce_progress(value: Any) -> int:
        """将 dispatch 返回的 progress_pct 规整到 [0,100] 整数。

        None → 0 (合法: 任务刚入队尚无进度); 非数值 → 抛出, 不允许静默掩盖
        dispatch 返回的数据契约异常.
        """
        if value is None:
            return 0
        return max(0, min(100, int(float(value))))

    @staticmethod
    def _build_counters(status: str, progress: int) -> Dict[str, int]:
        base = {
            "total": 1,
            "done": 0,
            "running": 0,
            "pending": 0,
            "failed": 0,
            "success": 0,
            "progress": max(0, min(100, int(progress))),
        }
        if status == "queued":
            base["pending"] = 1
        elif status == "running":
            base["running"] = 1
        elif status == "success":
            base.update({"done": 1, "success": 1, "progress": 100})
        elif status in {"failed", "canceled"}:
            base.update({"done": 1, "failed": 1})
        return base

    @staticmethod
    def _map_dispatch_status(status: str) -> str:
        if status in {"pending", "queued"}:
            return "queued"
        if status in {"running", "paused"}:
            return "running"
        if status in {"success", "failed", "canceled"}:
            return status
        return "running"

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
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE market.ingestion_jobs SET {', '.join(sets)} WHERE job_id = %s",
                    tuple(vals),
                )
            conn.commit()

    @staticmethod
    def _dataset_to_mode(dataset: str) -> str:
        # 所有模式统一为 full（每次清空后全量重算）
        return "full"

    @staticmethod
    def _resolve_factor_names(mode: str, options: Dict[str, Any]) -> List[str]:
        """根据选项确定因子列表。"""
        service = FactorEligibilityService()

        if options.get("factor_names"):
            factor_names = service.get_eligible_factor_names(
                factor_names=options["factor_names"],
                include_disabled=bool(options.get("include_disabled", False)),
            )
            skipped = set(options["factor_names"]) - set(factor_names)
            if skipped:
                logger.warning(f"跳过不可用/未改造的调度因子: {skipped}")
            return factor_names

        return service.get_eligible_factor_names(
            include_disabled=bool(options.get("include_disabled", False)),
        )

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
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE market.ingestion_schedules SET {', '.join(sets)} WHERE schedule_id=%s",
                    tuple(values),
                )
            conn.commit()

    def get_status(self) -> Dict[str, Any]:
        """返回调度器当前状态。"""
        with self._lock:
            return {
                "running": bool(self._schedule_thread and self._schedule_thread.is_alive()),
                "schedule_count": len(self._jobs),
                "schedules": list(self._jobs.keys()),
            }


correlation_scheduler = CorrelationScheduler()
