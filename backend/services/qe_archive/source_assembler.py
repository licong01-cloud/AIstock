"""Assemble QE archive payloads from existing AIstock database rows.

The assembler is read-only against existing QE tables. It does not inspect
or open worker-side artifacts; artifact sync/parsing is a later explicit phase.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from typing import Any

from backend.db.pg_pool import get_conn
from backend.services.quantevolver.qe_run_registry import (
    QE_ARCHIVE_REPLAY_SOURCE_PARAM,
    normalize_archive_replay_source,
    prepared_workspace_loop_index,
)
from backend.services.quantevolver.runtime_contract import (
    QE_MINUTE_RUNTIME_CONTRACT_VERSION,
    merge_qe_minute_runtime_contract,
    normalize_qe_execution_algo,
    normalize_qe_minute_freq,
    runtime_contract_missing,
)
from backend.services.trading_core.execution_algo_retirement import (
    execution_algo_retirement_projection,
    is_retired_execution_algo,
)

from .policy import resolve_archive_policy
from .asset_lifecycle import classify_qe_result, has_lifecycle_evidence


ConnectionProvider = Callable[[], Any]

EXPERIMENT_COLUMNS = (
    "experiment_id",
    "task_id",
    "experiment_name",
    "status",
    "factor_names",
    "model_id",
    "strategy_id",
    "data_split",
    "custom_params",
    "result_metrics",
    "result_files",
    "qe_task_id",
    "qe_loop_id",
    "loop_index",
    "parent_experiment_id",
    "is_evolution_loop",
    "ic",
    "icir",
    "rank_ic",
    "rank_icir",
    "annualized_return",
    "max_drawdown",
    "information_ratio",
    "excess_return_with_cost_mean",
    "excess_return_without_cost_mean",
    "annualized_return_no_cost",
    "max_drawdown_no_cost",
    "information_ratio_no_cost",
    "model_catalog_id",
    "created_at",
    "started_at",
    "completed_at",
    "updated_at",
    "alpha_mode",
    "multi_alpha_config",
)

LOOP_COLUMNS = (
    "loop_id",
    "task_id",
    "loop_index",
    "action_type",
    "config_json",
    "metrics_json",
    "agent_analysis",
    "is_sota",
    "status",
    "node_id",
    "experiment_id",
    "created_at",
    "updated_at",
)

TASK_COLUMNS = (
    "task_id",
    "task_name",
    "target_desc",
    "max_loops",
    "current_loop",
    "status",
    "base_experiment_id",
    "node_id",
    "label_horizon",
    "created_at",
    "updated_at",
    "evolution_mode",
    "model_id",
    "model_catalog_id",
    "strategy_id",
    "base_factor_names",
    "factor_blacklist",
)

TERMINAL_STATUSES = ("completed", "failed", "interrupted", "cancelled")


def _first_non_empty(*values: Any) -> Any:
    for value in values:
        if value not in (None, "", [], {}):
            return value
    return None


def _merge_archive_runtime_contract(
    custom_params: Mapping[str, Any] | None,
    *,
    config: Mapping[str, Any] | None = None,
    execution_algo: Any = None,
    execution_algo_params: Any = None,
    source: str,
) -> dict[str, Any]:
    """Project a runtime snapshot without treating archive reads as new work.

    Active algorithms keep using the executable-work runtime-contract builder.
    Retired algorithms are handled only as historical evidence: their identity
    is preserved, retirement is made explicit, and no active-algorithm gate is
    bypassed by an exception handler or algorithm substitution.
    """

    merged = _ensure_mapping(custom_params)
    cfg = _ensure_mapping(config)
    execution_section = _ensure_mapping(cfg.get("execution"))
    contract_missing = runtime_contract_missing(merged)
    raw_algo = _first_non_empty(
        execution_algo,
        merged.get("execution_algo"),
        cfg.get("execution_algo"),
        execution_section.get("execution_algo"),
        execution_section.get("algo_code"),
    )
    if not is_retired_execution_algo(raw_algo):
        if not contract_missing:
            return merged
        return merge_qe_minute_runtime_contract(
            merged,
            config=cfg,
            execution_algo=execution_algo,
            execution_algo_params=execution_algo_params,
            source=source,
            allow_default_execution_algo=False,
        )

    algo = normalize_qe_execution_algo(raw_algo)
    if algo is None:  # Defensive: is_retired_execution_algo already excludes this.
        raise ValueError("retired archive execution algorithm cannot normalize to an empty code")
    raw_algo_params = _first_non_empty(
        execution_algo_params,
        merged.get("execution_algo_params"),
        execution_section.get("execution_algo_params"),
        execution_section.get("algo_config"),
        cfg.get("execution_algo_params"),
    )
    merged["execution_algo"] = algo
    merged["execution_algo_params"] = _ensure_mapping(raw_algo_params)

    inferred_freq = normalize_qe_minute_freq(_infer_freq(merged, cfg))
    if contract_missing and inferred_freq in {"1min", "5min"}:
        merged.update(
            {
                "runtime_mode": "minute",
                "bar_freq": "1m" if inferred_freq == "1min" else "5m",
                "backtest_freq": inferred_freq,
                "runtime_contract_version": QE_MINUTE_RUNTIME_CONTRACT_VERSION,
                "runtime_contract_source": source,
            }
        )

    retirement = execution_algo_retirement_projection(algo)
    retirement["historical_artifacts_readable"] = True
    merged["execution_algo_retirement"] = retirement
    merged["runtime_contract_historical_read_only"] = True
    return merged


def _merge_missing_mapping_evidence(base: Mapping[str, Any], supplement: Mapping[str, Any]) -> dict[str, Any]:
    """Fill missing nested evidence while keeping loop metrics authoritative."""

    merged = dict(base)
    for key, value in supplement.items():
        current = merged.get(key)
        if isinstance(current, Mapping) and isinstance(value, Mapping):
            merged[key] = _merge_missing_mapping_evidence(current, value)
        elif key not in merged or current is None or current == {} or current == [] or current == "":
            merged[key] = value
    return merged


def _normalize_loop_identity(task_id: Any, loop_id: Any) -> tuple[str, str]:
    task = str(task_id or "").strip()
    raw_loop = str(loop_id or "").strip()
    if task and raw_loop.startswith(f"{task}_"):
        raw_loop = raw_loop[len(task) + 1 :]
    return task, raw_loop


def _validate_linked_experiment_identity(
    loop: Mapping[str, Any],
    experiment: Mapping[str, Any],
) -> None:
    """Fail fast when a linked experiment does not describe the same QE loop."""

    if not experiment:
        return
    loop_experiment_id = str(loop.get("experiment_id") or "").strip()
    experiment_id = str(experiment.get("experiment_id") or "").strip()
    if loop_experiment_id and experiment_id and loop_experiment_id != experiment_id:
        raise ValueError(
            "QE archive linked experiment mismatch: "
            f"loop experiment_id={loop_experiment_id}, experiment_id={experiment_id}"
        )
    if experiment_id and experiment.get("is_evolution_loop") is False:
        raise ValueError(
            "QE archive linked experiment is not marked as an evolution loop: "
            f"experiment_id={experiment_id}"
        )

    loop_task, loop_suffix = _normalize_loop_identity(loop.get("task_id"), loop.get("loop_id"))
    experiment_task, experiment_suffix = _normalize_loop_identity(
        experiment.get("qe_task_id"),
        experiment.get("qe_loop_id"),
    )
    if experiment_task and loop_task and experiment_task != loop_task:
        raise ValueError(
            "QE archive linked experiment task mismatch: "
            f"loop task_id={loop_task}, experiment qe_task_id={experiment_task}"
        )
    if experiment_suffix and loop_suffix and experiment_suffix != loop_suffix:
        raise ValueError(
            "QE archive linked experiment loop mismatch: "
            f"loop_id={loop_suffix}, experiment qe_loop_id={experiment_suffix}"
        )


class QEArchiveSourceAssembler:
    """Build archive-service payloads from existing QE DB records."""

    def __init__(self, connection_provider: ConnectionProvider = get_conn) -> None:
        self._connection_provider = connection_provider

    def list_experiment_ids(
        self,
        *,
        status: str = "completed",
        limit: int = 20,
        include_archived: bool = False,
    ) -> list[str]:
        limit = max(1, min(int(limit), 500))
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                order_col = self._preferred_existing_column(cur, "qe_experiments", ("completed_at", "updated_at", "created_at"))
                archive_filter = (
                    ""
                    if include_archived
                    else "AND NOT EXISTS (SELECT 1 FROM qe_archive.run r WHERE r.experiment_id = e.experiment_id)"
                )
                status_filter, status_params = _status_filter_sql("e.status", status)
                cur.execute(
                    f"""
                    SELECT e.experiment_id
                    FROM qe_experiments e
                    WHERE TRUE
                      {status_filter}
                      {archive_filter}
                    ORDER BY e.{order_col} DESC NULLS LAST
                    LIMIT %s
                    """,
                    [*status_params, limit],
                )
                return [str(row[0]) for row in cur.fetchall()]

    def list_loop_refs(
        self,
        *,
        status: str = "completed",
        limit: int = 20,
        include_archived: bool = False,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                order_col = self._preferred_existing_column(cur, "qe_evolution_loops", ("updated_at", "created_at"))
                archive_filter = (
                    ""
                    if include_archived
                    else """
                      AND NOT EXISTS (
                          SELECT 1
                          FROM qe_archive.run r
                          WHERE r.task_id = l.task_id
                            AND r.loop_id = l.loop_id
                      )
                    """
                )
                status_filter, status_params = _status_filter_sql("l.status", status)
                cur.execute(
                    f"""
                    SELECT l.task_id, l.loop_id, l.loop_index
                    FROM qe_evolution_loops l
                    WHERE TRUE
                      {status_filter}
                      {archive_filter}
                    ORDER BY l.{order_col} DESC NULLS LAST
                    LIMIT %s
                    """,
                    [*status_params, limit],
                )
                return [
                    {"task_id": row[0], "loop_id": row[1], "loop_index": row[2]}
                    for row in cur.fetchall()
                ]

    def list_loop_refs_for_tasks(
        self,
        task_ids: Sequence[str],
        *,
        status: str = "completed",
        include_archived: bool = False,
    ) -> list[dict[str, Any]]:
        task_ids = _dedupe_non_empty(task_ids)
        if not task_ids:
            return []

        status_filter, params = _status_filter_sql("l.status", status)
        archive_filter = (
            ""
            if include_archived
            else """
                      AND NOT EXISTS (
                          SELECT 1
                          FROM qe_archive.run r
                          WHERE r.task_id = l.task_id
                            AND r.loop_id = l.loop_id
                      )
            """
        )
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT l.task_id, l.loop_id, l.loop_index
                    FROM qe_evolution_loops l
                    WHERE l.task_id = ANY(%s)
                      {status_filter}
                      {archive_filter}
                    ORDER BY l.task_id ASC, l.loop_index ASC NULLS LAST, l.updated_at ASC NULLS LAST
                    """,
                    [task_ids, *params],
                )
                return [
                    {"task_id": row[0], "loop_id": row[1], "loop_index": row[2]}
                    for row in cur.fetchall()
                ]

    def list_loop_refs_for_task_indices(
        self,
        task_id: str,
        loop_indices: Sequence[int],
        *,
        status: str = "completed",
        include_archived: bool = False,
    ) -> list[dict[str, Any]]:
        task_id = str(task_id or "").strip()
        indices = _dedupe_positive_ints(loop_indices)
        if not task_id or not indices:
            return []

        status_filter, params = _status_filter_sql("l.status", status)
        archive_filter = (
            ""
            if include_archived
            else """
                      AND NOT EXISTS (
                          SELECT 1
                          FROM qe_archive.run r
                          WHERE r.task_id = l.task_id
                            AND r.loop_id = l.loop_id
                      )
            """
        )
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT l.task_id, l.loop_id, l.loop_index
                    FROM qe_evolution_loops l
                    WHERE l.task_id = %s
                      AND l.loop_index = ANY(%s)
                      {status_filter}
                      {archive_filter}
                    ORDER BY l.loop_index ASC NULLS LAST, l.updated_at ASC NULLS LAST
                    """,
                    [task_id, indices, *params],
                )
                return [
                    {"task_id": row[0], "loop_id": row[1], "loop_index": row[2]}
                    for row in cur.fetchall()
                ]

    def get_source_archive_status(
        self,
        *,
        experiment_ids: Sequence[str] = (),
        task_ids: Sequence[str] = (),
        loop_ids: Sequence[str] = (),
        include_recommendation: bool = True,
    ) -> dict[str, Any]:
        experiments = self._experiment_archive_status(_dedupe_non_empty(experiment_ids))
        tasks = self._task_archive_status(_dedupe_non_empty(task_ids))
        loops = self._loop_archive_status(_dedupe_non_empty(loop_ids))
        return {
            "experiments": experiments,
            "tasks": tasks,
            "loops": loops,
            "include_recommendation": bool(include_recommendation),
        }

    def list_backfill_candidates(
        self,
        *,
        status: str = "completed",
        limit: int = 100,
        offset: int = 0,
        include_archived: bool = False,
    ) -> list[dict[str, Any]]:
        """List QE source experiments/tasks with archive coverage for UI selection."""

        limit = max(1, min(int(limit or 100), 500))
        offset = max(0, int(offset or 0))
        fetch_limit = max(limit, min(offset + limit, 500))
        candidates = self._list_evolution_task_candidates(
            status=status,
            limit=fetch_limit,
            include_archived=include_archived,
        )
        candidates.extend(
            self._list_single_experiment_candidates(
                status=status,
                limit=fetch_limit,
                include_archived=include_archived,
            )
        )
        sorted_candidates = sorted(
            candidates,
            key=lambda row: str(row.get("sort_time") or ""),
            reverse=True,
        )
        return sorted_candidates[offset:offset + limit]

    def assemble_experiment_payload(self, experiment_id: str) -> dict[str, Any]:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                available = self._available_columns(cur, "qe_experiments")
                columns = [col for col in EXPERIMENT_COLUMNS if col in available]
                if "experiment_id" not in columns:
                    raise ValueError("qe_experiments.experiment_id is required for archive assembly")
                cur.execute(
                    f"""
                    SELECT {", ".join(columns)}
                    FROM qe_experiments
                    WHERE experiment_id = %s
                    """,
                    (experiment_id,),
                )
                row = cur.fetchone()
        if not row:
            raise ValueError(f"QE experiment not found: {experiment_id}")
        return self.build_experiment_payload(dict(zip(columns, row)))

    def assemble_loop_payload(
        self,
        *,
        loop_id: str | None = None,
        task_id: str | None = None,
        loop_index: int | None = None,
    ) -> dict[str, Any]:
        if not loop_id and not (task_id and loop_index is not None):
            raise ValueError("loop_id or task_id+loop_index is required")

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                loop_available = self._available_columns(cur, "qe_evolution_loops")
                task_available = self._available_columns(cur, "qe_evolution_tasks")
                experiment_available = self._available_columns(cur, "qe_experiments")
                loop_cols = [col for col in LOOP_COLUMNS if col in loop_available]
                task_cols = [col for col in TASK_COLUMNS if col in task_available]
                experiment_cols = [col for col in EXPERIMENT_COLUMNS if col in experiment_available]
                select_cols = [f"l.{col} AS loop__{col}" for col in loop_cols]
                select_cols.extend(f"t.{col} AS task__{col}" for col in task_cols)
                can_join_experiment = "experiment_id" in loop_available and "experiment_id" in experiment_available
                if can_join_experiment:
                    select_cols.extend(f"e.{col} AS experiment__{col}" for col in experiment_cols)
                where_sql = "l.loop_id = %s" if loop_id else "l.task_id = %s AND l.loop_index = %s"
                params: tuple[Any, ...] = (loop_id,) if loop_id else (task_id, loop_index)
                experiment_join = (
                    "LEFT JOIN qe_experiments e ON e.experiment_id = l.experiment_id"
                    if can_join_experiment
                    else ""
                )
                cur.execute(
                    f"""
                    SELECT {", ".join(select_cols)}
                    FROM qe_evolution_loops l
                    LEFT JOIN qe_evolution_tasks t ON t.task_id = l.task_id
                    {experiment_join}
                    WHERE {where_sql}
                    """,
                    params,
                )
                row = cur.fetchone()
                descriptions = [desc[0] for desc in cur.description or []]
        if not row:
            key = loop_id or f"{task_id}/Loop{loop_index}"
            raise ValueError(f"QE evolution loop not found: {key}")

        joined = dict(zip(descriptions, row))
        loop_row = {key.removeprefix("loop__"): value for key, value in joined.items() if key.startswith("loop__")}
        task_row = {key.removeprefix("task__"): value for key, value in joined.items() if key.startswith("task__")}
        experiment_row = {
            key.removeprefix("experiment__"): value
            for key, value in joined.items()
            if key.startswith("experiment__")
        }
        return self.build_loop_payload(loop_row, task_row, experiment_row)

    def _experiment_archive_status(self, experiment_ids: Sequence[str]) -> dict[str, Any]:
        result = {
            experiment_id: {
                "archive_status": "not_recommended",
                "run_ids": [],
                "run_count": 0,
                "eligible": False,
                "recommended": False,
                "reason": "source_not_found",
            }
            for experiment_id in experiment_ids
        }
        if not experiment_ids:
            return result
        archived: dict[str, list[str]] = {}
        lifecycle_by_run: dict[str, dict[str, Any]] = {}
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT experiment_id, array_agg(run_id ORDER BY archived_at DESC NULLS LAST) AS run_ids
                    FROM qe_archive.run
                    WHERE experiment_id = ANY(%s)
                    GROUP BY experiment_id
                    """,
                    (list(experiment_ids),),
                )
                for experiment_id, run_ids in cur.fetchall():
                    archived[str(experiment_id)] = [str(item) for item in (run_ids or [])]
                lifecycle_by_run = self._load_lifecycle_by_run_ids(
                    cur,
                    [run_id for run_ids in archived.values() for run_id in run_ids],
                )

                available = self._available_columns(cur, "qe_experiments")
                columns = [col for col in EXPERIMENT_COLUMNS if col in available]
                if "experiment_id" not in columns:
                    return result
                cur.execute(
                    f"""
                    SELECT {", ".join(columns)}
                    FROM qe_experiments
                    WHERE experiment_id = ANY(%s)
                    """,
                    (list(experiment_ids),),
                )
                for row in cur.fetchall():
                    source_row = dict(zip(columns, row))
                    experiment_id = str(source_row.get("experiment_id"))
                    run_ids = archived.get(experiment_id, [])
                    payload = self.build_experiment_payload(source_row)
                    result[experiment_id] = _archive_status_from_policy(
                        source_type="experiment",
                        source_id=experiment_id,
                        source_sub_id=None,
                        source_status=str(source_row.get("status") or ""),
                        payload=payload,
                        run_ids=run_ids,
                        persisted_lifecycle=_first_lifecycle(run_ids, lifecycle_by_run),
                    )
        for experiment_id, run_ids in archived.items():
            if run_ids and experiment_id in result and result[experiment_id].get("archive_status") != "archived":
                result[experiment_id] = _archived_status(
                    run_ids,
                    _first_lifecycle(run_ids, lifecycle_by_run),
                )
        return result

    def _loop_archive_status(self, loop_ids: Sequence[str]) -> dict[str, Any]:
        result = {
            loop_id: {
                "archive_status": "not_recommended",
                "run_ids": [],
                "run_count": 0,
                "eligible": False,
                "recommended": False,
                "reason": "source_not_found",
            }
            for loop_id in loop_ids
        }
        if not loop_ids:
            return result
        archived: dict[str, list[str]] = {}
        lifecycle_by_run: dict[str, dict[str, Any]] = {}
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT loop_id, array_agg(run_id ORDER BY archived_at DESC NULLS LAST) AS run_ids
                    FROM qe_archive.run
                    WHERE loop_id = ANY(%s)
                    GROUP BY loop_id
                    """,
                    (list(loop_ids),),
                )
                for loop_id, run_ids in cur.fetchall():
                    archived[str(loop_id)] = [str(item) for item in (run_ids or [])]
                lifecycle_by_run = self._load_lifecycle_by_run_ids(
                    cur,
                    [run_id for run_ids in archived.values() for run_id in run_ids],
                )

                loop_available = self._available_columns(cur, "qe_evolution_loops")
                task_available = self._available_columns(cur, "qe_evolution_tasks")
                loop_cols = [col for col in LOOP_COLUMNS if col in loop_available]
                task_cols = [col for col in TASK_COLUMNS if col in task_available]
                if "loop_id" not in loop_cols:
                    return result
                select_cols = [f"l.{col} AS loop__{col}" for col in loop_cols]
                select_cols.extend(f"t.{col} AS task__{col}" for col in task_cols)
                cur.execute(
                    f"""
                    SELECT {", ".join(select_cols)}
                    FROM qe_evolution_loops l
                    LEFT JOIN qe_evolution_tasks t ON t.task_id = l.task_id
                    WHERE l.loop_id = ANY(%s)
                    """,
                    (list(loop_ids),),
                )
                descriptions = [desc[0] for desc in cur.description or []]
                for row in cur.fetchall():
                    joined = dict(zip(descriptions, row))
                    loop_row = {key.removeprefix("loop__"): value for key, value in joined.items() if key.startswith("loop__")}
                    task_row = {key.removeprefix("task__"): value for key, value in joined.items() if key.startswith("task__")}
                    loop_id = str(loop_row.get("loop_id"))
                    run_ids = archived.get(loop_id, [])
                    payload = self.build_loop_payload(loop_row, task_row)
                    result[loop_id] = _archive_status_from_policy(
                        source_type="loop",
                        source_id=str(loop_row.get("task_id") or loop_id),
                        source_sub_id=loop_id,
                        source_status=str(loop_row.get("status") or ""),
                        payload=payload,
                        run_ids=run_ids,
                        persisted_lifecycle=_first_lifecycle(run_ids, lifecycle_by_run),
                    )
        for loop_id, run_ids in archived.items():
            if run_ids and loop_id in result and result[loop_id].get("archive_status") != "archived":
                result[loop_id] = _archived_status(
                    run_ids,
                    _first_lifecycle(run_ids, lifecycle_by_run),
                )
        return result

    def _task_archive_status(self, task_ids: Sequence[str]) -> dict[str, Any]:
        result = {
            task_id: {
                "archive_status": "not_archived",
                "loop_count": 0,
                "archived_loop_count": 0,
                "eligible_loop_count": 0,
                "pending_loop_count": 0,
                "recommended_loop_count": 0,
                "manual_only_loop_count": 0,
                "not_recommended_loop_count": 0,
                "run_ids": [],
            }
            for task_id in task_ids
        }
        if not task_ids:
            return result
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        l.task_id,
                        l.loop_id,
                        l.loop_index,
                        l.status,
                        l.config_json,
                        array_remove(array_agg(DISTINCT r.run_id), NULL) AS run_ids
                    FROM qe_evolution_loops l
                    LEFT JOIN qe_archive.run r
                      ON r.task_id = l.task_id
                     AND r.loop_id = l.loop_id
                    WHERE l.task_id = ANY(%s)
                    GROUP BY l.task_id, l.loop_id, l.loop_index, l.status, l.config_json
                    ORDER BY l.task_id ASC, l.loop_index ASC NULLS LAST
                    """,
                    (list(task_ids),),
                )
                rows = self._fetch_dicts(cur)
                lifecycle_by_run = self._load_lifecycle_by_run_ids(
                    cur,
                    [str(run_id) for row in rows for run_id in (row.get("run_ids") or [])],
                )

        grouped: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        for row in rows:
            grouped.setdefault(str(row.get("task_id")), []).append(row)

        for task_id, task_loops in grouped.items():
            loop_count = len(task_loops)
            completed = 0
            archived = 0
            eligible = 0
            recommended = 0
            manual_only = 0
            not_recommended = 0
            run_ids: list[str] = []
            for row in task_loops:
                row_run_ids = [str(item) for item in (row.get("run_ids") or [])]
                run_ids.extend(row_run_ids)
                if str(row.get("status") or "").lower() == "completed":
                    completed += 1
                loop_status = _loop_row_archive_status(
                    row,
                    run_ids=row_run_ids,
                    persisted_lifecycle=_first_lifecycle(row_run_ids, lifecycle_by_run),
                )
                if loop_status["archive_status"] == "archived":
                    archived += 1
                    continue
                if loop_status.get("eligible"):
                    eligible += 1
                if loop_status.get("recommended"):
                    recommended += 1
                if loop_status["archive_status"] == "manual_only":
                    manual_only += 1
                if loop_status["archive_status"] in {"not_recommended", "skipped"}:
                    not_recommended += 1
            pending = eligible
            eligible_total = archived + eligible
            if archived and pending == 0:
                status = "fully_archived"
            elif archived:
                status = "partially_archived"
            elif recommended:
                status = "recommended"
            elif eligible:
                status = "eligible"
            elif loop_count:
                status = "not_recommended"
            else:
                status = "not_archived"
            result[task_id] = {
                "archive_status": status,
                "loop_count": loop_count,
                "archived_loop_count": archived,
                "eligible_loop_count": eligible_total,
                "pending_loop_count": pending,
                "recommended_loop_count": recommended,
                "manual_only_loop_count": manual_only,
                "not_recommended_loop_count": not_recommended,
                "run_ids": sorted(set(run_ids)),
            }
        return result

    def _list_task_loop_items(
        self,
        task_ids: Sequence[str],
    ) -> dict[str, list[dict[str, Any]]]:
        task_ids = _dedupe_non_empty(task_ids)
        if not task_ids:
            return {}
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        l.task_id,
                        l.loop_id,
                        l.loop_index,
                        l.status,
                        l.action_type,
                        l.experiment_id,
                        l.is_sota,
                        l.metrics_json,
                        l.config_json,
                        l.created_at,
                        l.updated_at,
                        array_remove(array_agg(DISTINCT r.run_id), NULL) AS run_ids
                    FROM qe_evolution_loops l
                    LEFT JOIN qe_archive.run r
                      ON r.task_id = l.task_id
                     AND r.loop_id = l.loop_id
                    WHERE l.task_id = ANY(%s)
                    GROUP BY
                        l.task_id,
                        l.loop_id,
                        l.loop_index,
                        l.status,
                        l.action_type,
                        l.experiment_id,
                        l.is_sota,
                        l.metrics_json,
                        l.config_json,
                        l.created_at,
                        l.updated_at
                    ORDER BY l.task_id ASC, l.loop_index ASC NULLS LAST, l.updated_at ASC NULLS LAST
                    """,
                    (task_ids,),
                )
                rows = self._fetch_dicts(cur)
                lifecycle_by_run = self._load_lifecycle_by_run_ids(
                    cur,
                    [str(run_id) for row in rows for run_id in (row.get("run_ids") or [])],
                )

        grouped: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        for row in rows:
            row_run_ids = [str(item) for item in (row.get("run_ids") or [])]
            status, metrics = _loop_status_and_metrics(
                row,
                run_ids=row_run_ids,
                persisted_lifecycle=_first_lifecycle(row_run_ids, lifecycle_by_run),
            )
            item = {
                "task_id": row.get("task_id"),
                "loop_id": row.get("loop_id"),
                "loop_index": row.get("loop_index"),
                "status": row.get("status"),
                "action_type": row.get("action_type"),
                "experiment_id": row.get("experiment_id"),
                "is_sota": bool(row.get("is_sota")),
                "archive_status": status["archive_status"],
                "eligible": status["eligible"],
                "recommended": status["recommended"],
                "reason": status["reason"],
                "run_ids": status["run_ids"],
                "run_count": status["run_count"],
                "compute_status": status.get("compute_status"),
                "warehouse_status": status.get("warehouse_status"),
                "asset_status": status.get("asset_status"),
                "workspace_status": status.get("workspace_status"),
                "value_class": status.get("value_class"),
                "duplicate_of": status.get("duplicate_of"),
                "retention_summary": status.get("retention_summary") or {},
                "protected_owner_count": int(status.get("protected_owner_count") or 0),
                "lifecycle_reason_code": status.get("lifecycle_reason_code"),
                "asset_reason_code": status.get("asset_reason_code"),
                "created_at": _jsonable(row.get("created_at")),
                "updated_at": _jsonable(row.get("updated_at")),
            }
            for key in ("IC", "ic", "Rank_IC", "rank_ic", "annualized_return", "max_drawdown", "information_ratio"):
                if key in metrics:
                    item[key] = metrics.get(key)
            grouped.setdefault(str(row.get("task_id")), []).append(item)
        return grouped

    def _list_evolution_task_candidates(
        self,
        *,
        status: str,
        limit: int,
        include_archived: bool,
    ) -> list[dict[str, Any]]:
        status_filter, status_params = _status_filter_sql("l.status", status)
        having_filter = "" if include_archived else "AND COUNT(DISTINCT l.loop_id) > COUNT(DISTINCT r.loop_id)"
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                task_available = self._available_columns(cur, "qe_evolution_tasks")
                optional_cols = ("evolution_mode", "task_type", "node_id", "label_horizon", "model_id", "model_catalog_id", "strategy_id")
                optional_select = [
                    f"t.{col}" if col in task_available else f"NULL AS {col}"
                    for col in optional_cols
                ]
                group_cols = [
                    "t.task_id",
                    "t.task_name",
                    "t.target_desc",
                    "t.status",
                    "t.max_loops",
                    "t.current_loop",
                    "t.created_at",
                    "t.updated_at",
                    *(f"t.{col}" for col in optional_cols if col in task_available),
                ]
                cur.execute(
                    f"""
                    SELECT
                        t.task_id,
                        t.task_name,
                        t.target_desc,
                        t.status,
                        t.max_loops,
                        t.current_loop,
                        {", ".join(optional_select)},
                        t.created_at,
                        t.updated_at,
                        COUNT(DISTINCT all_l.loop_id) AS loop_count,
                        COUNT(DISTINCT l.loop_id) AS selected_loop_count,
                        COUNT(DISTINCT r.loop_id) AS archived_loop_count,
                        MIN(l.created_at) AS first_loop_created_at,
                        MAX(l.updated_at) AS latest_loop_updated_at
                    FROM qe_evolution_tasks t
                    LEFT JOIN qe_evolution_loops all_l ON all_l.task_id = t.task_id
                    LEFT JOIN qe_evolution_loops l ON l.task_id = t.task_id {status_filter}
                    LEFT JOIN qe_archive.run r
                      ON r.task_id = t.task_id
                     AND r.loop_id = l.loop_id
                    GROUP BY {", ".join(group_cols)}
                    HAVING COUNT(DISTINCT l.loop_id) > 0
                       {having_filter}
                    ORDER BY COALESCE(MAX(l.updated_at), t.updated_at, t.created_at) DESC NULLS LAST
                    LIMIT %s
                    """,
                    [*status_params, limit],
                )
                rows = self._fetch_dicts(cur)

        task_loops = self._list_task_loop_items([str(row.get("task_id")) for row in rows if row.get("task_id")])
        result: list[dict[str, Any]] = []
        for row in rows:
            selected = int(row.get("selected_loop_count") or 0)
            archived = int(row.get("archived_loop_count") or 0)
            loops = task_loops.get(str(row.get("task_id")), [])
            pending = sum(
                1
                for loop in loops
                if loop.get("eligible") and loop.get("archive_status") != "archived"
            )
            recommended = sum(1 for loop in loops if loop.get("recommended") and loop.get("archive_status") != "archived")
            manual_only = sum(1 for loop in loops if loop.get("archive_status") == "manual_only")
            not_recommended = sum(1 for loop in loops if loop.get("archive_status") in {"not_recommended", "skipped"})
            if not include_archived and pending == 0:
                continue
            result.append(
                {
                    "candidate_id": f"task:{row.get('task_id')}",
                    "candidate_type": "evolution_task",
                    "source": "task",
                    "task_id": row.get("task_id"),
                    "experiment_id": None,
                    "display_name": row.get("task_name") or row.get("task_id"),
                    "description": row.get("target_desc"),
                    "status": row.get("status"),
                    "experiment_type": row.get("task_type") or row.get("evolution_mode") or "evolution",
                    "loop_count": int(row.get("loop_count") or 0),
                    "selected_run_count": selected,
                    "archived_run_count": archived,
                    "pending_run_count": pending,
                    "recommended_run_count": recommended,
                    "manual_only_run_count": manual_only,
                    "not_recommended_run_count": not_recommended,
                    "is_fully_archived": archived > 0 and pending == 0,
                    "loops": loops,
                    "node_id": row.get("node_id"),
                    "model_id": row.get("model_id"),
                    "model_catalog_id": row.get("model_catalog_id"),
                    "strategy_id": row.get("strategy_id"),
                    "label_horizon": row.get("label_horizon"),
                    "created_at": _jsonable(row.get("created_at")),
                    "started_at": _jsonable(row.get("first_loop_created_at")),
                    "completed_at": _jsonable(row.get("latest_loop_updated_at")),
                    "updated_at": _jsonable(row.get("updated_at")),
                    "sort_time": _jsonable(row.get("latest_loop_updated_at") or row.get("updated_at") or row.get("created_at")),
                    "archive_action": "archive_all_completed_loops",
                }
            )
        return result

    def _list_single_experiment_candidates(
        self,
        *,
        status: str,
        limit: int,
        include_archived: bool,
    ) -> list[dict[str, Any]]:
        archive_filter = "" if include_archived else "AND r.run_id IS NULL"
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                available = self._available_columns(cur, "qe_experiments")
                if "experiment_id" not in available:
                    return []

                optional_cols = tuple(
                    column for column in EXPERIMENT_COLUMNS if column != "experiment_id"
                )
                optional_select = [
                    f"e.{col}" if col in available else f"NULL AS {col}"
                    for col in optional_cols
                ]
                source_filters = []
                if "is_evolution_loop" in available:
                    source_filters.append("COALESCE(e.is_evolution_loop, FALSE) = FALSE")
                if "parent_experiment_id" in available:
                    source_filters.append("e.parent_experiment_id IS NULL")
                source_filter_sql = " AND ".join(source_filters) or "TRUE"
                status_filter, status_params = (
                    _status_filter_sql("e.status", status) if "status" in available else ("", [])
                )
                order_exprs = [
                    f"e.{col}" if col in available else "NULL"
                    for col in ("completed_at", "updated_at", "created_at")
                ]
                cur.execute(
                    f"""
                    SELECT
                        e.experiment_id,
                        {", ".join(optional_select)},
                        r.run_id AS archived_run_id
                    FROM qe_experiments e
                    LEFT JOIN qe_archive.run r ON r.experiment_id = e.experiment_id
                    WHERE {source_filter_sql}
                      {status_filter}
                      {archive_filter}
                    ORDER BY COALESCE({", ".join(order_exprs)}) DESC NULLS LAST
                    LIMIT %s
                    """,
                    [*status_params, limit],
                )
                rows = self._fetch_dicts(cur)

        result: list[dict[str, Any]] = []
        for row in rows:
            archived = 1 if row.get("archived_run_id") else 0
            archive_status = _archive_status_from_policy(
                source_type="experiment",
                source_id=str(row.get("experiment_id") or ""),
                source_sub_id=None,
                source_status=str(row.get("status") or ""),
                payload=self.build_experiment_payload(row),
                run_ids=[str(row["archived_run_id"])] if archived else [],
            )
            pending = int(not archived and bool(archive_status.get("eligible")))
            if not include_archived and pending == 0:
                continue
            result.append(
                {
                    "candidate_id": f"experiment:{row.get('experiment_id')}",
                    "candidate_type": "single_experiment",
                    "source": "experiment",
                    "task_id": None,
                    "experiment_id": row.get("experiment_id"),
                    "display_name": row.get("experiment_name") or row.get("experiment_id"),
                    "description": row.get("experiment_name"),
                    "status": row.get("status"),
                    "experiment_type": row.get("alpha_mode") or "single_experiment",
                    "loop_count": 0,
                    "selected_run_count": 1,
                    "archived_run_count": archived,
                    "pending_run_count": pending,
                    "is_fully_archived": archived > 0 and pending == 0,
                    "archive_status": archive_status.get("archive_status"),
                    "compute_status": archive_status.get("compute_status"),
                    "warehouse_status": archive_status.get("warehouse_status"),
                    "asset_status": archive_status.get("asset_status"),
                    "workspace_status": archive_status.get("workspace_status"),
                    "value_class": archive_status.get("value_class"),
                    "duplicate_of": archive_status.get("duplicate_of"),
                    "retention_summary": archive_status.get("retention_summary") or {},
                    "protected_owner_count": int(
                        archive_status.get("protected_owner_count") or 0
                    ),
                    "lifecycle_reason_code": archive_status.get("lifecycle_reason_code"),
                    "asset_reason_code": archive_status.get("asset_reason_code"),
                    "node_id": None,
                    "model_id": row.get("model_id"),
                    "model_catalog_id": row.get("model_catalog_id"),
                    "strategy_id": row.get("strategy_id"),
                    "factor_count": len(_ensure_list(row.get("factor_names"))),
                    "created_at": _jsonable(row.get("created_at")),
                    "started_at": _jsonable(row.get("started_at")),
                    "completed_at": _jsonable(row.get("completed_at")),
                    "updated_at": _jsonable(row.get("updated_at")),
                    "sort_time": _jsonable(row.get("completed_at") or row.get("updated_at") or row.get("created_at")),
                    "archive_action": "archive_single_experiment",
                }
            )
        return result

    @staticmethod
    def build_experiment_payload(row: Mapping[str, Any]) -> dict[str, Any]:
        row = dict(row)
        metrics = _ensure_mapping(row.get("result_metrics"))
        custom_params = _ensure_mapping(row.get("custom_params"))

        data_split = _ensure_mapping(row.get("data_split"))
        factor_names = _ensure_list(row.get("factor_names"))
        if row.get("factor_names") is None:
            factor_names = _extract_factors_from_config(custom_params)
        _capture_execution_identity(custom_params, factor_names, row.get("model_id"), data_split)
        custom_params = _merge_archive_runtime_contract(
            custom_params,
            config=_ensure_mapping(row.get("result_files")),
            source="qe_archive_experiment_payload",
        )
        task_id = row.get("qe_task_id") or row.get("task_id")
        loop_id = row.get("qe_loop_id")
        workspace_index = prepared_workspace_loop_index(custom_params, task_id=task_id, loop_id=loop_id)
        result_files = _ensure_mapping(row.get("result_files"))
        repaired_ref = normalize_archive_replay_source(result_files.get(QE_ARCHIVE_REPLAY_SOURCE_PARAM))
        delivery_evidence = _ensure_mapping(result_files.get("hub_archive_evidence"))
        job = _capture_external_job(result_files, custom_params)
        freq = _infer_freq(custom_params, result_files)
        limit_suspend_authoritative = _infer_limit_suspend_authoritative(custom_params)

        metric_overrides = {
            "IC": row.get("ic"),
            "ICIR": row.get("icir"),
            "Rank IC": row.get("rank_ic"),
            "Rank ICIR": row.get("rank_icir"),
            "1day.excess_return_with_cost.annualized_return": row.get("annualized_return"),
            "1day.excess_return_with_cost.max_drawdown": row.get("max_drawdown"),
            "1day.excess_return_with_cost.information_ratio": row.get("information_ratio"),
            "1day.excess_return_with_cost.mean": row.get("excess_return_with_cost_mean"),
            "1day.excess_return_without_cost.mean": row.get("excess_return_without_cost_mean"),
            "1day.excess_return_without_cost.annualized_return": row.get("annualized_return_no_cost"),
            "1day.excess_return_without_cost.max_drawdown": row.get("max_drawdown_no_cost"),
            "1day.excess_return_without_cost.information_ratio": row.get("information_ratio_no_cost"),
        }
        for key, value in metric_overrides.items():
            if value is not None and metrics.get(key) is None:
                metrics[key] = value

        config = {
            "factor_list": factor_names,
            "model": {
                "model_id": row.get("model_id"),
                "model_catalog_id": row.get("model_catalog_id"),
            },
            "strategy": {"strategy_id": row.get("strategy_id")},
            "data_split": data_split,
            "runtime_flags": custom_params,
            "execution": _execution_context(custom_params),
            "data_context": {
                "freq": freq,
                "label_horizon": _first_present(custom_params, ("label_horizon",)),
                "limit_suspend_authoritative": limit_suspend_authoritative,
                "limit_handling": "authoritative" if limit_suspend_authoritative else "unknown",
                "suspend_handling": "authoritative" if limit_suspend_authoritative else "unknown",
                "data_quality_flags": {
                    "source": "qe_experiments",
                    "freq_inferred": "freq" not in custom_params and "backtest_freq" not in custom_params,
                    "worker_artifact_paths_omitted": True,
                },
            },
        }

        return {
            "source_system": "qe",
            "source_id": row.get("experiment_id"),
            "source_sub_id": row.get("qe_loop_id"),
            "logical_experiment_id": row.get("experiment_id"),
            "experiment_id": row.get("experiment_id"),
            "task_id": task_id,
            "loop_id": loop_id,
            "loop_index": workspace_index if workspace_index is not None else row.get("loop_index"),
            **({"prediction_replay_source_ref": repaired_ref} if repaired_ref and workspace_index else {}),
            **({
                "hub_archive_evidence": delivery_evidence,
                "external_job_id": job,
            } if delivery_evidence else {}),
            "run_type": "evolution_loop" if row.get("is_evolution_loop") else "single_experiment",
            "status": row.get("status") or "completed",
            "model_type": row.get("model_id"),
            "model_catalog_id": row.get("model_catalog_id"),
            "factor_list": factor_names,
            "freq": freq,
            "limit_suspend_authoritative": limit_suspend_authoritative,
            "config": config,
            "raw_config": {
                "experiment_name": row.get("experiment_name"),
                "data_split": data_split,
                "custom_params": custom_params,
                "alpha_mode": row.get("alpha_mode"),
                "multi_alpha_config": _ensure_mapping(row.get("multi_alpha_config")),
            },
            "metrics": metrics,
            "source_created_at": _jsonable(row.get("created_at")),
            "started_at": _jsonable(row.get("started_at")),
            "completed_at": _jsonable(row.get("completed_at")),
            "source_updated_at": _jsonable(row.get("updated_at")),
            "source_config_paths": {"worker_artifact_paths_omitted": True},
        }

    @staticmethod
    def build_loop_payload(
        loop_row: Mapping[str, Any],
        task_row: Mapping[str, Any] | None = None,
        experiment_row: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        loop = dict(loop_row)
        task = dict(task_row or {})
        experiment = dict(experiment_row or {})
        _validate_linked_experiment_identity(loop, experiment)
        config_json = _ensure_mapping(loop.get("config_json"))
        loop_metrics = _ensure_mapping(loop.get("metrics_json"))
        experiment_metrics = _ensure_mapping(experiment.get("result_metrics"))
        metrics = _merge_missing_mapping_evidence(loop_metrics, experiment_metrics)
        task_id = loop.get("task_id") or task.get("task_id")
        loop_id = loop.get("loop_id")
        runtime_flags = _ensure_mapping(config_json.get("runtime_flags") or config_json.get("custom_params") or {})
        from .semantic_identity import IDENTITY_PARAM

        if IDENTITY_PARAM in config_json:
            runtime_flags = {**runtime_flags, IDENTITY_PARAM: config_json[IDENTITY_PARAM]}
        strategy_params = _ensure_mapping(config_json.get("strategy_params"))
        model_params = _ensure_mapping(config_json.get("model_params"))
        for key in ("archive_policy", "archive_reason", "archive_allow_override"):
            if key not in runtime_flags:
                if key in strategy_params:
                    runtime_flags[key] = strategy_params[key]
                elif key in model_params:
                    runtime_flags[key] = model_params[key]

        factor_names = _extract_factors_from_config(config_json)
        declared = any(k in config_json for k in ("factor_list", "factors", "factor_names", "features", "feature_names"))
        if not factor_names and not declared:
            factor_names = _ensure_list(
                experiment.get("factor_names") if experiment.get("factor_names") is not None
                else task.get("base_factor_names")
            )
        merged_config = dict(config_json)
        if experiment.get("data_split") and not merged_config.get("data_split"):
            merged_config["data_split"] = _ensure_mapping(experiment["data_split"])
        merged_config.setdefault("factor_list", factor_names)
        _capture_execution_identity(
            runtime_flags, factor_names, config_json.get("model_id") or task.get("model_id"),
            _ensure_mapping(merged_config.get("data_split")), config_json,
        )
        runtime_flags = _merge_archive_runtime_contract(
            runtime_flags,
            config=config_json,
            execution_algo=task.get("execution_algo"),
            execution_algo_params=task.get("execution_algo_params"),
            source="qe_archive_loop_payload",
        )
        freq = _infer_freq(runtime_flags, config_json)
        label_horizon = _resolve_loop_label_horizon(config_json, task)
        limit_suspend_authoritative = _infer_limit_suspend_authoritative(runtime_flags)
        merged_config["runtime_flags"] = runtime_flags
        execution_context = _execution_context(runtime_flags)
        execution_context.update(_ensure_mapping(merged_config.get("execution")))
        merged_config["execution"] = execution_context
        merged_config.setdefault("data_context", {})
        data_context = _ensure_mapping(merged_config["data_context"])
        data_context.setdefault("freq", freq)
        data_context.setdefault("label_horizon", label_horizon)
        data_context.setdefault("limit_suspend_authoritative", limit_suspend_authoritative)
        data_context.setdefault("limit_handling", "authoritative" if limit_suspend_authoritative else "unknown")
        data_context.setdefault("suspend_handling", "authoritative" if limit_suspend_authoritative else "unknown")
        data_context.setdefault(
            "data_quality_flags",
            {
                "source": "qe_evolution_loops",
                "freq_inferred": "freq" not in runtime_flags and "backtest_freq" not in runtime_flags,
                "worker_artifact_paths_omitted": True,
            },
        )
        merged_config["data_context"] = data_context

        results = _ensure_mapping(experiment.get("result_files"))
        job = _capture_external_job(results, runtime_flags)
        return {
            **({"hub_archive_evidence": results["hub_archive_evidence"], "external_job_id": job}
               if results.get("hub_archive_evidence") else {}),
            "source_system": "qe_evolution",
            "source_id": task_id,
            "source_sub_id": loop_id,
            "logical_experiment_id": f"{task_id}:{loop_id}",
            "experiment_id": loop.get("experiment_id"),
            "task_id": task_id,
            "loop_id": loop_id,
            "loop_index": loop.get("loop_index"),
            "run_type": "evolution_loop",
            "status": loop.get("status") or "completed",
            "node_id": loop.get("node_id") or task.get("node_id"),
            "model_type": _first_present(config_json, ("model_type", "model_id"), default=task.get("model_id")),
            "model_catalog_id": task.get("model_catalog_id"),
            "factor_list": factor_names,
            "freq": freq,
            "limit_suspend_authoritative": limit_suspend_authoritative,
            "config": merged_config,
            "raw_config": {
                "task": {key: _jsonable(value) for key, value in task.items()},
                "loop_config_json": config_json,
                "agent_analysis": _ensure_mapping(loop.get("agent_analysis")),
                "action_type": loop.get("action_type"),
                "is_sota": loop.get("is_sota"),
                "metrics_provenance": {
                    "base_source": "qe_evolution_loops.metrics_json",
                    "enhancement_source": "qe_experiments.result_metrics" if experiment_metrics else None,
                    "linked_experiment_id": experiment.get("experiment_id") or loop.get("experiment_id"),
                },
            },
            "metrics": metrics,
            "source_created_at": _jsonable(loop.get("created_at")),
            "source_updated_at": _jsonable(loop.get("updated_at")),
            "completed_at": _jsonable(loop.get("updated_at")),
            "source_config_paths": {"worker_artifact_paths_omitted": True},
        }

    @staticmethod
    def _available_columns(cur: Any, table_name: str) -> set[str]:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = %s
            """,
            (table_name,),
        )
        return {str(row[0]) for row in cur.fetchall()}

    def _preferred_existing_column(self, cur: Any, table_name: str, candidates: Sequence[str]) -> str:
        available = self._available_columns(cur, table_name)
        for candidate in candidates:
            if candidate in available:
                return candidate
        return candidates[-1]

    @staticmethod
    def _fetch_dicts(cur: Any) -> list[dict[str, Any]]:
        rows = cur.fetchall()
        if not rows:
            return []
        columns = [desc[0] for desc in cur.description or []]
        return [dict(zip(columns, row)) for row in rows]

    @staticmethod
    def _load_lifecycle_by_run_ids(
        cur: Any,
        run_ids: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        normalized = _dedupe_non_empty(run_ids)
        if not normalized:
            return {}
        cur.execute(
            """
            SELECT DISTINCT ON (run_id)
                run_id,
                (payload_json->'_qe_asset_lifecycle') || jsonb_build_object(
                    'readback_pending', EXISTS (
                        SELECT 1 FROM qe_archive.run_source s
                        WHERE s.run_id = p.run_id AND s.metadata->>'requires_verified_readback' = 'true'
                          AND NOT EXISTS (
                              SELECT 1 FROM qe_archive.ingest_history h
                              WHERE h.run_id = p.run_id AND h.ingest_status = 'completed'
                                AND h.stats #>> '{quality,archive_state}' = 'ARCHIVED_VERIFIED'
                                AND h.result_fingerprint IS NOT NULL
                          )
                    )
                ) AS lifecycle
            FROM qe_archive.raw_payload p
            WHERE run_id = ANY(%s)
              AND payload_type = 'qe_completion_payload'
              AND payload_json ? '_qe_asset_lifecycle'
            ORDER BY run_id, created_at DESC
            """,
            (normalized,),
        )
        result: dict[str, dict[str, Any]] = {}
        for run_id, lifecycle in cur.fetchall():
            mapped = _ensure_mapping(lifecycle)
            if mapped:
                result[str(run_id)] = mapped
        return result


def _archived_status(
    run_ids: Sequence[str],
    lifecycle: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    ids = [str(item) for item in (run_ids or [])]
    persisted = dict(lifecycle or {})
    pending = persisted.get("readback_pending") is True
    return {
        "archive_status": "archive_pending" if pending else "archived",
        "run_ids": ids,
        "run_count": len(ids),
        "eligible": False,
        "recommended": False,
        "reason": "resume_archive_readback_only" if pending else "archived",
        "compute_status": "completed",
        "warehouse_status": "pending" if pending else "persisted",
        "asset_status": persisted.get("asset_status") or "pending",
        "workspace_status": persisted.get("workspace_status") or "grace_period",
        "value_class": persisted.get("value_class") or "classification_pending",
        "duplicate_of": persisted.get("duplicate_of"),
        "retention_summary": {
            "archive_run_count": len(ids),
            **(
                {"retention_class": persisted.get("retention_class")}
                if persisted.get("retention_class")
                else {}
            ),
        },
        "protected_owner_count": int(persisted.get("protected_owner_count") or 0),
        "lifecycle_reason_code": persisted.get("reason_code") or "qe_lifecycle_evidence_unavailable",
        "asset_reason_code": persisted.get("asset_reason_code"),
        "business_identity_sha256": persisted.get("business_identity_sha256"),
        "result_digest_sha256": persisted.get("result_digest_sha256"),
    }


def _archive_status_from_policy(
    *,
    source_type: str,
    source_id: str,
    source_sub_id: str | None,
    source_status: str,
    payload: Mapping[str, Any],
    run_ids: Sequence[str],
    persisted_lifecycle: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    ids = [str(item) for item in (run_ids or [])]
    lifecycle = classify_qe_result(payload) if has_lifecycle_evidence(payload) else None
    if ids:
        return _archived_status(ids, persisted_lifecycle)

    normalized_status = str(source_status or "").strip().lower()
    if normalized_status != "completed" and not (
        lifecycle is not None and lifecycle.archive_eligible
    ):
        return {
            "archive_status": "not_recommended",
            "run_ids": [],
            "run_count": 0,
            "eligible": False,
            "recommended": False,
            "reason": f"source_status:{normalized_status or 'unknown'}",
            "source_status": normalized_status or None,
            "compute_status": normalized_status or "unknown",
            "warehouse_status": "pending",
            "asset_status": "pending",
            "workspace_status": "active",
            "value_class": "classification_pending",
            "duplicate_of": None,
            "retention_summary": {},
            "protected_owner_count": 0,
        }

    lifecycle_fields = {
        "compute_status": normalized_status,
        "warehouse_status": lifecycle.warehouse_status.value if lifecycle else "pending",
        "asset_status": lifecycle.asset_status.value if lifecycle else "pending",
        "workspace_status": lifecycle.workspace_status.value if lifecycle else "active",
        "value_class": lifecycle.value_class.value if lifecycle else "classification_pending",
        "duplicate_of": lifecycle.duplicate_of if lifecycle else None,
        "retention_summary": {"retention_class": lifecycle.retention_class} if lifecycle else {},
        "protected_owner_count": lifecycle.protected_owner_count if lifecycle else 0,
        "lifecycle_reason_code": lifecycle.reason_code if lifecycle else "qe_lifecycle_evidence_unavailable",
        "asset_reason_code": lifecycle.asset_reason_code if lifecycle else None,
        "business_identity_sha256": lifecycle.business_identity_sha256 if lifecycle else None,
        "result_digest_sha256": lifecycle.result_digest_sha256 if lifecycle else None,
    }
    if lifecycle is not None and not lifecycle.archive_eligible:
        return {
            "archive_status": (
                "not_eligible" if lifecycle.value_class.value == "X" else "classification_pending"
            ),
            "run_ids": [],
            "run_count": 0,
            "eligible": False,
            "recommended": False,
            "reason": lifecycle.reason_code,
            "source_status": normalized_status,
            **lifecycle_fields,
        }

    decision = resolve_archive_policy(
        source_system=str(payload.get("source_system") or "qe"),
        source_type=source_type,
        source_id=source_id,
        source_sub_id=source_sub_id,
        payload=payload,
        runtime_config=payload.get("config") if isinstance(payload.get("config"), Mapping) else {},
    )
    if decision.archive_policy == "AUTO":
        status = "recommended"
        eligible = True
        recommended = True
    elif decision.archive_policy == "MANUAL_ONLY":
        status = "manual_only"
        eligible = True
        recommended = False
    else:
        status = "skipped"
        eligible = False
        recommended = False
    return {
        "archive_status": status,
        "run_ids": [],
        "run_count": 0,
        "eligible": eligible,
        "recommended": recommended,
        "reason": decision.reason,
        "archive_policy": decision.archive_policy,
        "archive_policy_source": decision.archive_policy_source,
        "source_status": normalized_status,
        **lifecycle_fields,
    }


def _loop_row_archive_status(
    row: Mapping[str, Any],
    *,
    run_ids: Sequence[str],
    persisted_lifecycle: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    status, _ = _loop_status_and_metrics(row, run_ids=run_ids, persisted_lifecycle=persisted_lifecycle)
    return status


def _loop_status_and_metrics(
    row: Mapping[str, Any],
    *,
    run_ids: Sequence[str],
    persisted_lifecycle: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    task_id = str(row.get("task_id") or "")
    loop_id = str(row.get("loop_id") or "")
    config = _ensure_mapping(row.get("config_json"))
    metrics = _ensure_mapping(row.get("metrics_json"))
    payload = {
        "source_system": "qe_evolution",
        "source_id": task_id,
        "source_sub_id": loop_id,
        "task_id": task_id,
        "loop_id": loop_id,
        "loop_index": row.get("loop_index"),
        "status": row.get("status"),
        "config": config,
        "raw_config": {"loop_config_json": config},
        "metrics": metrics,
    }
    status = _archive_status_from_policy(
        source_type="loop",
        source_id=task_id or loop_id,
        source_sub_id=loop_id or None,
        source_status=str(row.get("status") or ""),
        payload=payload,
        run_ids=run_ids,
        persisted_lifecycle=persisted_lifecycle,
    )
    return status, metrics


def _first_lifecycle(
    run_ids: Sequence[str],
    lifecycle_by_run: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any] | None:
    first = None
    for run_id in run_ids:
        item = lifecycle_by_run.get(str(run_id))
        if item:
            if item.get("readback_pending"):
                return dict(item)
            if first is None:
                first = item
    return dict(first) if first is not None else None


def _ensure_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        if isinstance(parsed, Mapping):
            return dict(parsed)
    return {}


def _dedupe_non_empty(values: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values or []:
        text = str(value or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result


def _dedupe_positive_ints(values: Sequence[int]) -> list[int]:
    seen: set[int] = set()
    result: list[int] = []
    for value in values or []:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            continue
        if parsed < 1 or parsed in seen:
            continue
        seen.add(parsed)
        result.append(parsed)
    return result


def _status_filter_sql(column: str, status: str) -> tuple[str, list[Any]]:
    normalized = (status or "completed").strip().lower()
    if normalized in {"all", "*"}:
        return "", []
    if normalized == "terminal":
        return f"AND {column} = ANY(%s)", [list(TERMINAL_STATUSES)]
    return f"AND {column} = %s", [normalized]


def _ensure_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return [text]
        return _ensure_list(parsed)
    if isinstance(value, Mapping):
        return list(value.values())
    return [value]


def _capture_external_job(results: Mapping[str, Any], flags: Mapping[str, Any]) -> str | None:
    """Anchor native scheduler identity to the launch and completion receipts."""
    submitted = flags.get("external_job_id")
    finished = results.get("external_job_id")
    if submitted is not None and finished is not None and submitted != finished:
        raise ValueError("ARCHIVE_EXTERNAL_JOB_ID_CONFLICT")
    job = finished if finished is not None else submitted
    if job is not None and (not isinstance(job, str) or not job.strip()):
        raise ValueError("ARCHIVE_EXTERNAL_JOB_ID_MISSING")
    return job


def _capture_execution_identity(flags, names, model, dates, config=None):
    from .semantic_identity import IDENTITY_PARAM, capture_identity, parse_identity

    fields = {**(config or {}), **flags}
    if IDENTITY_PARAM in flags:
        # Planner extras are not part of the declared algorithm. Validate only explicit execution facts.
        fields = dict(flags)
        for key in ("model_id", "random_seed", "execution_algo", "execution_algo_params"):
            value = (config or {}).get(key)
            if value is not None and value != {}:
                if fields.get(key) is not None and fields[key] != value:
                    raise ValueError(f"ARCHIVE_EXECUTION_IDENTITY_CONFLICT: {key}")
                fields[key] = value
    try:
        spec = capture_identity(fields, names, model, dates)
    except ValueError as exc:
        raise ValueError(f"ARCHIVE_EXECUTION_IDENTITY_CONFLICT: {exc}") from exc
    if not parse_identity(spec).missing or IDENTITY_PARAM in flags:
        flags[IDENTITY_PARAM] = spec


def _extract_factors_from_config(config: Mapping[str, Any]) -> list[Any]:
    for key in ("factor_list", "factors", "factor_names", "features", "feature_names"):
        factors = _ensure_list(config.get(key))
        if factors:
            return factors
    for nested_key in ("model", "dataset", "data_handler_config", "handler"):
        nested = _ensure_mapping(config.get(nested_key))
        for key in ("factor_list", "factors", "features", "feature_names"):
            factors = _ensure_list(nested.get(key))
            if factors:
                return factors
    return []


def _execution_context(params: Mapping[str, Any]) -> dict[str, Any]:
    execution_algo = params.get("execution_algo")
    execution_algo_params = _ensure_mapping(params.get("execution_algo_params"))
    context = {
        "execution_algo": execution_algo,
        "execution_algo_params": execution_algo_params,
        "filter_suspended_on_signal": params.get("filter_suspended_on_signal"),
        "suspend_filter_strict": params.get("suspend_filter_strict"),
        "unfilled_handler": params.get("unfilled_handler"),
        "limit_suspend_authoritative": _infer_limit_suspend_authoritative(params),
    }
    retirement = _ensure_mapping(params.get("execution_algo_retirement"))
    if retirement:
        context["retirement"] = retirement
    if params.get("runtime_contract_historical_read_only") is True:
        context["historical_read_only"] = True
    return context


def _infer_freq(params: Mapping[str, Any], context: Mapping[str, Any]) -> str:
    explicit = (
        params.get("backtest_freq")
        or params.get("freq")
        or params.get("qlib_freq")
        or context.get("freq")
        or context.get("backtest_freq")
    )
    if explicit:
        return str(explicit)
    algo = str(params.get("execution_algo") or context.get("execution_algo") or "").lower()
    if any(token in algo for token in ("minute", "v24", "v25", "v26", "two_stage")):
        return "1min"
    return "day"


def _infer_limit_suspend_authoritative(params: Mapping[str, Any]) -> bool:
    explicit = _as_bool(params.get("limit_suspend_authoritative"))
    if explicit is not None:
        return explicit
    algo = str(params.get("execution_algo") or "").lower()
    if any(token in algo for token in ("v24", "v25", "v26", "two_stage")):
        return True
    return False


def _as_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text in {"1", "true", "yes", "y", "on"}:
            return True
        if text in {"0", "false", "no", "n", "off"}:
            return False
    return None


def _first_present(mapping: Mapping[str, Any], keys: Sequence[str], *, default: Any = None) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value not in (None, "", [], {}):
            return value
    return default


def _resolve_loop_label_horizon(
    config: Mapping[str, Any],
    task: Mapping[str, Any],
) -> int | None:
    """Resolve a loop horizon without inheriting another loop's task default.

    Modern QE loop rows persist the authoritative horizon at the top level and
    in ``model_params``.  Older rows may carry it in ``data_context``,
    ``runtime_flags``, or ``custom_params``.  Explicit per-loop values must
    agree; the task-level value is only a legacy fallback when the loop carries
    no horizon at all.  A task may intentionally contain mixed-horizon loops,
    so a task/loop mismatch is not itself an error.
    """

    candidates = (
        ("config.label_horizon", config.get("label_horizon")),
        (
            "config.data_context.label_horizon",
            _ensure_mapping(config.get("data_context")).get("label_horizon"),
        ),
        (
            "config.model_params.label_horizon",
            _ensure_mapping(config.get("model_params")).get("label_horizon"),
        ),
        (
            "config.runtime_flags.label_horizon",
            _ensure_mapping(config.get("runtime_flags")).get("label_horizon"),
        ),
        (
            "config.custom_params.label_horizon",
            _ensure_mapping(config.get("custom_params")).get("label_horizon"),
        ),
    )
    resolved: list[tuple[str, int]] = []
    for source, raw_value in candidates:
        if raw_value in (None, ""):
            continue
        resolved.append((source, _normalize_archive_label_horizon(raw_value, source=source)))

    if resolved:
        authoritative_source, authoritative_value = resolved[0]
        conflicts = [
            f"{source}={value}"
            for source, value in resolved[1:]
            if value != authoritative_value
        ]
        if conflicts:
            raise ValueError(
                "qe_archive_loop_label_horizon_conflict: "
                f"{authoritative_source}={authoritative_value}; "
                + "; ".join(conflicts)
            )
        return authoritative_value

    task_value = task.get("label_horizon")
    if task_value in (None, ""):
        return None
    return _normalize_archive_label_horizon(task_value, source="task.label_horizon")


def _normalize_archive_label_horizon(value: Any, *, source: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"qe_archive_invalid_label_horizon: {source} must be a positive integer")
    if isinstance(value, int):
        normalized = value
    elif isinstance(value, float) and value.is_integer():
        normalized = int(value)
    elif isinstance(value, str) and value.strip().isdigit():
        normalized = int(value.strip())
    else:
        raise ValueError(f"qe_archive_invalid_label_horizon: {source} must be a positive integer")
    if normalized <= 0:
        raise ValueError(f"qe_archive_invalid_label_horizon: {source} must be a positive integer")
    return normalized


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value
