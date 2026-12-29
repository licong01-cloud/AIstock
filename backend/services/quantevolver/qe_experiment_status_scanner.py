"""Background reconciliation for one-off QE experiments.

The UI and SSE log stream are not reliable lifecycle owners: browsers can be
closed, a log stream can stay open without emitting a terminal event, and
backend reloads can drop in-memory callbacks. This scanner makes the database
state converge to RD-Agent/workspace state even when no page is open.
"""

from __future__ import annotations

from backend.infra import g12_recovery as g12
import asyncio
import json
import logging
from typing import Any

from ...db.pg_pool import get_conn

logger = logging.getLogger("aistock.qe_experiment_scanner")


class QEExperimentStatusScanner:
    """Reconcile running rows in ``qe_experiments`` with RD-Agent status."""

    def __init__(self, *, batch_size: int = 50):
        self.batch_size = max(1, int(batch_size or 50))

    def _mark_malformed_running_experiment(self, experiment_id: str, error: str) -> None:
        payload = {
            "status_sync": {
                "stage": "failed",
                "source": "qe_experiment_scanner",
                "error": error,
            }
        }
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_experiments
                    SET status = 'failed',
                        result_metrics = COALESCE(result_metrics, '{}'::jsonb) || %s::jsonb,
                        completed_at = NOW()
                    WHERE experiment_id = %s
                      AND status = 'running'
                    """,
                    (json.dumps(payload, ensure_ascii=False), experiment_id),
                )
            conn.commit()

    def _load_running_experiments(self, offset=0) -> list[dict[str, Any]]:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT e.experiment_id, e.qe_task_id, e.qe_loop_id,
                           COALESCE(e.custom_params->>'execution_node_id', e.custom_params->>'node_id', 'wsl2-5080') AS node_id,
                           ARRAY(SELECT DISTINCT a.assigned_node_id FROM qe_multi_alpha_groups a
                                 WHERE a.parent_experiment_id = e.experiment_id
                                   AND a.assigned_node_id IS NOT NULL) AS assigned_nodes,
                           e.alpha_mode,
                           EXISTS (
                               SELECT 1
                               FROM qe_multi_alpha_groups g
                               WHERE g.parent_experiment_id = e.experiment_id
                                 AND g.status = 'pending'
                                 AND g.assigned_node_id IS NOT NULL
                                 AND g.qe_loop_id IS NOT NULL
                           ) AS has_pending_capacity_groups
                    FROM qe_experiments e
                    WHERE e.status = 'running'
                    ORDER BY e.started_at NULLS FIRST, e.created_at NULLS FIRST, e.experiment_id
                    LIMIT %s OFFSET %s
                    """,
                    (self.batch_size, offset),
                )
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, row)) for row in cur.fetchall()]

    def _load_pending_capacity_experiments(self, offset=0) -> list[dict[str, Any]]:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT e.experiment_id, e.qe_task_id, e.qe_loop_id,
                           COALESCE(e.custom_params->>'execution_node_id', e.custom_params->>'node_id', 'wsl2-5080') AS node_id,
                           ARRAY(SELECT DISTINCT a.assigned_node_id FROM qe_multi_alpha_groups a
                                 WHERE a.parent_experiment_id = e.experiment_id
                                   AND a.assigned_node_id IS NOT NULL) AS assigned_nodes,
                           e.alpha_mode
                    FROM qe_experiments e
                    WHERE e.status = 'pending'
                      AND e.qe_task_id IS NOT NULL
                      AND e.qe_loop_id IS NOT NULL
                      AND (
                          COALESCE(e.alpha_mode, 'single') <> 'multi'
                          OR EXISTS (
                              SELECT 1
                              FROM qe_multi_alpha_groups g
                              WHERE g.parent_experiment_id = e.experiment_id
                                AND g.status = 'pending'
                                AND g.assigned_node_id IS NOT NULL
                                AND g.qe_loop_id IS NOT NULL
                          )
                      )
                    ORDER BY e.updated_at NULLS FIRST, e.created_at NULLS FIRST, e.experiment_id
                    LIMIT %s OFFSET %s
                    """,
                    (self.batch_size, offset),
                )
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, row)) for row in cur.fetchall()]

    async def _eligible(self, load, page, stats):
        from .qe_workspace_client import require_qe_admission

        # Gather before writing: mutations of the selected statuses must not shift page offsets.
        selected = []
        offset = 0
        seen = set()
        while page:
            for row in page:
                if row["experiment_id"] in seen:
                    continue
                seen.add(row["experiment_id"])
                nodes = row.get("assigned_nodes") or [row.get("node_id")]
                try:
                    for node in nodes:
                        await require_qe_admission(node)
                    if any(g12.target(node) for node in nodes) and (
                        not row.get("qe_task_id") or (row.get("alpha_mode") != "multi" and not row.get("qe_loop_id"))
                    ):
                        raise g12.Held("MISSING_EXPERIMENT_MAPPING")
                except g12.Held as exc:
                    stats["recovery_held"] = stats.get("recovery_held", 0) + 1
                    logger.warning("QE UNKNOWN experiment=%s reason=%s", row["experiment_id"], exc.reason)
                    continue
                selected.append(row)
                if len(selected) == self.batch_size:
                    return selected
            if len(page) < self.batch_size:
                break
            offset += len(page)
            page = load(offset=offset)
            if all(r["experiment_id"] in seen for r in page):
                break
        return selected

    async def scan_once(self) -> dict[str, int]:
        """Run one reconciliation pass.

        Returns counters for monitoring/logging. Individual experiment failures
        are logged and do not abort the whole scan.
        """
        pending_rows = self._load_pending_capacity_experiments()
        rows = self._load_running_experiments()
        stats = {
            "pending_checked": 0,
            "capacity_resubmitted": 0,
            "capacity_still_waiting": 0,
            "checked": 0,
            "synced_terminal": 0,
            "still_running": 0,
            "malformed_failed": 0,
            "errors": 0,
        }
        if not rows and not pending_rows:
            return stats

        from ...routers.quantevolver import (
            _run_experiment_unified,
            _run_multi_alpha_experiment,
            reconcile_experiment_run_status,
        )

        pending_rows = await self._eligible(self._load_pending_capacity_experiments, pending_rows, stats)
        rows = await self._eligible(self._load_running_experiments, rows, stats)
        for row in pending_rows:
            nodes = row.get("assigned_nodes") or [row.get("node_id") or g12.NODE]
            if any(g12.blocked(node) for node in nodes):
                stats["recovery_held"] = stats.get("recovery_held", 0) + 1
                continue
            experiment_id = row["experiment_id"]
            alpha_mode = row.get("alpha_mode") or "single"
            stats["pending_checked"] += 1
            try:
                if alpha_mode == "multi":
                    dispatch = await _run_multi_alpha_experiment(
                        experiment_id,
                        _capacity_resume=True,
                    )
                else:
                    dispatch = await _run_experiment_unified(
                        experiment_id,
                        _capacity_resume=True,
                    )
                if dispatch.get("phase") == "waiting_capacity":
                    stats["capacity_still_waiting"] += 1
                else:
                    stats["capacity_resubmitted"] += 1
            except Exception as exc:
                stats["errors"] += 1
                logger.warning(
                    "QE capacity-wait resubmission failed: experiment=%s error=%s",
                    experiment_id,
                    exc,
                    exc_info=True,
                )
                await asyncio.sleep(0)

        for row in rows:
            nodes = row.get("assigned_nodes") or [row.get("node_id") or g12.NODE]
            if any(g12.blocked(node) for node in nodes):
                stats["recovery_held"] = stats.get("recovery_held", 0) + 1
                continue
            experiment_id = row["experiment_id"]
            alpha_mode = row.get("alpha_mode") or "single"
            try:
                if alpha_mode == "multi" and row.get("has_pending_capacity_groups"):
                    dispatch = await _run_multi_alpha_experiment(
                        experiment_id,
                        _capacity_resume=True,
                    )
                    if dispatch.get("phase") == "waiting_capacity":
                        stats["capacity_still_waiting"] += 1
                    else:
                        stats["capacity_resubmitted"] += 1
                if not row.get("qe_task_id"):
                    self._mark_malformed_running_experiment(
                        experiment_id,
                        "running experiment is missing qe_task_id",
                    )
                    stats["malformed_failed"] += 1
                    continue
                if alpha_mode != "multi" and not row.get("qe_loop_id"):
                    self._mark_malformed_running_experiment(
                        experiment_id,
                        "running single-alpha experiment is missing qe_loop_id",
                    )
                    stats["malformed_failed"] += 1
                    continue

                stats["checked"] += 1
                result = await reconcile_experiment_run_status(experiment_id)
                status = result.get("status")
                if status == "running":
                    stats["still_running"] += 1
                elif status in {"completed", "failed", "interrupted", "timeout"}:
                    stats["synced_terminal"] += 1
                else:
                    logger.warning(
                        "Unexpected QE experiment sync status: experiment=%s status=%s",
                        experiment_id,
                        status,
                    )
            except Exception as exc:
                stats["errors"] += 1
                logger.warning(
                    "QE experiment status scan failed: experiment=%s error=%s",
                    experiment_id,
                    exc,
                    exc_info=True,
                )
                await asyncio.sleep(0)

        return stats
