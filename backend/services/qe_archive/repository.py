"""Repository methods for the QE realtime experiment warehouse."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from datetime import date
from typing import Any

from psycopg2.extras import Json, execute_values

from backend.db.pg_pool import get_conn

from .models import (
    AccountSummaryRecord,
    ArchiveJobRecord,
    BackfillRunItemRecord,
    BackfillRunRecord,
    BootstrapMarkerRecord,
    ClaimedOutboxEvent,
    CurveRecord,
    DataContextRecord,
    ExecutionEventRecord,
    IngestHistoryRecord,
    MetricRecord,
    OutboxEventRecord,
    RawPayloadRecord,
    ReproducibilityManifestRecord,
    RunFactorImportanceRecord,
    RunFactorRecord,
    RunConfigRecord,
    RunSourceRecord,
    SkipRegistryRecord,
    SymbolSummaryRecord,
    TradeRecord,
    canonical_json_dumps,
    normalize_json,
    sha256_json,
    sha256_text,
    to_record_dict,
)


ConnectionProvider = Callable[[], Any]

ARCHIVE_ROUTING_CLASS = "archive"
PAPER_V2_OUTBOX_SKIP_SOURCE_SYSTEMS = ("paper_v2.daemon", "paper_v2")
MULTI_ALPHA_OUTBOX_SKIP_SOURCE_SYSTEMS = ("multi_alpha",)
PAPER_DAEMON_EVENT_TYPES = (
    "paper.daemon.run_started",
    "paper.daemon.intent_created",
    "paper.daemon.order_submitted",
    "paper.daemon.fill_received",
    "paper.daemon.order_rejected",
    "paper.daemon.order_cancelled",
    "paper.daemon.position_updated",
    "paper.daemon.run_completed",
    "paper.daemon.run_failed",
)
PAPER_V2_DEFERRED_ARCHIVE_EVENT_TYPES = (
    "paper.portfolio_run.completed",
    "paper.daily_snapshot.captured",
    "paper.config.changed",
)
PAPER_DAEMON_TELEMETRY_NOT_ARCHIVED = "paper_daemon_telemetry_not_archived"
PAPER_V2_ARCHIVE_DEFERRED_THROWAWAY = "paper_v2_archive_deferred_throwaway"
UNSUPPORTED_OUTBOX_EVENT_TYPE = "unsupported_outbox_event_type"


RUN_COLUMNS = (
    "run_id",
    "logical_experiment_id",
    "attempt_no",
    "is_latest_attempt",
    "source_system",
    "run_type",
    "task_id",
    "loop_id",
    "loop_index",
    "experiment_id",
    "node_id",
    "model_catalog_id",
    "model_family",
    "model_type",
    "factor_set_hash",
    "factor_count",
    "freq",
    "label_horizon",
    "status",
    "research_valid",
    "invalid_reason",
    "exclusion_tags",
    "score_total",
    "score_version",
    "priority_rank",
    "started_at",
    "completed_at",
    "archived_at",
    "source_created_at",
    "source_updated_at",
)

RUN_REQUIRED = ("run_id", "logical_experiment_id", "source_system", "run_type", "status")

RUN_SOURCE_COLUMNS = (
    "run_id",
    "source_system",
    "source_type",
    "source_id",
    "source_sub_id",
    "source_status",
    "source_uri",
    "recorder_experiment_id",
    "recorder_id",
    "mlflow_tracking_uri",
    "mlflow_artifact_uri",
    "qlib_recorder_name",
    "node_api_base_url",
    "metadata",
)

MULTI_ALPHA_RUN_COLUMNS = (
    "run_id",
    "roster_hash",
    "oos_start",
    "oos_end",
    "normalize_method",
    "walk_forward_json",
    "baseline_leg_id",
    "leg_count",
    "status",
    "logical_status",
    "reason_json",
    "archive_schema_version",
    "retry_of_run_id",
    "recovery_kind",
    "recovery_scope_json",
    "recovery_scope_hash",
    "execution_identity_json",
    "execution_identity_hash",
    "execution_identity_evidence_json",
    "source_created_at",
    "archived_at",
)

MULTI_ALPHA_RECOVERY_CHILD_COLUMNS = (
    "run_id",
    "child_id",
    "child_key",
    "child_kind",
    "status",
    "execution_disposition",
    "selected_attempt_id",
    "source_child_id",
    "source_lineage_json",
    "source_lineage_hash",
    "input_manifest_json",
    "input_manifest_hash",
    "prediction_artifact_uri",
    "prediction_artifact_hash",
    "archived_at",
)

MULTI_ALPHA_RECOVERY_ATTEMPT_COLUMNS = (
    "run_id",
    "child_id",
    "attempt_id",
    "attempt_no",
    "retry_mode",
    "execution_kind",
    "status",
    "source_attempt_id",
    "artifact_manifest_json",
    "result_manifest_json",
    "result_manifest_hash",
    "archived_at",
)

MULTI_ALPHA_LEG_COLUMNS = (
    "run_id",
    "leg_id",
    "leg_order",
    "seed_run_ids",
    "factor_set_hash",
    "factor_names",
    "factor_count",
    "model_type",
    "model_family",
    "freq",
    "label_horizon",
    "seed_count",
    "source_run_meta",
    "provenance_complete",
)

MULTI_ALPHA_LEG_SOURCE_COLUMNS = (
    "run_id",
    "leg_id",
    "source_seq",
    "seed_ref",
    "seed_ref_kind",
    "source_experiment_id",
    "source_task_id",
    "source_loop_id",
    "source_loop_index",
    "source_run_type",
    "source_model_type",
    "source_factor_set_hash",
    "resolved",
    "resolve_method",
    "resolve_note",
)

MULTI_ALPHA_SCHEME_COLUMNS = (
    "run_id",
    "weighting_scheme",
    "scheme_algorithm",
    "weights_json",
    "per_window_weights_json",
    "cagr",
    "max_drawdown",
    "sharpe",
    "calmar",
    "topk_return_20",
    "topk_hit_rate_20",
    "turnover",
    "vs_baseline_sharpe_delta",
    "vs_baseline_calmar_delta",
    "pred_persisted",
    "skipped",
    "skipped_reason",
    "is_best",
)

MULTI_ALPHA_LOO_COLUMNS = (
    "run_id",
    "weighting_scheme",
    "dropped_leg_id",
    "marginal_cagr",
    "marginal_sharpe",
    "marginal_calmar",
)

RUN_CONFIG_COLUMNS = (
    "run_id",
    "config_schema_version",
    "config_sha256",
    "canonical_config",
    "raw_config",
    "factor_list",
    "factor_set_hash",
    "model_config",
    "model_params",
    "strategy_config",
    "backtest_config",
    "data_split",
    "execution_config",
    "runtime_flags",
    "agent_context",
    "config_capture_complete",
    "config_provenance",
    "missing_config_items",
)

DATA_CONTEXT_COLUMNS = (
    "run_id",
    "context_type",
    "freq",
    "market",
    "universe",
    "benchmark",
    "train_start",
    "train_end",
    "valid_start",
    "valid_end",
    "test_start",
    "test_end",
    "backtest_start",
    "backtest_end",
    "label_horizon",
    "qlib_provider_uri",
    "qlib_dataset_version",
    "dataset_snapshot_id",
    "feature_snapshot_id",
    "factor_cache_snapshot_id",
    "data_version_hash",
    "pit_cutoff_date",
    "limit_handling",
    "suspend_handling",
    "limit_suspend_authoritative",
    "cost_config",
    "stock_pool_config",
    "data_quality_flags",
)

ACCOUNT_SUMMARY_COLUMNS = (
    "run_id",
    "initial_capital",
    "final_total_value",
    "final_account_value",
    "final_nav_value",
    "total_return",
    "cagr",
    "max_drawdown",
    "max_drawdown_date",
    "sharpe",
    "annualized_volatility",
    "avg_cash_ratio",
    "final_cash",
    "final_stock_value",
    "final_stock_count",
    "final_cash_ratio",
    "n_trading_days",
    "position_count_min",
    "position_count_avg",
    "position_count_max",
    "position_count_p95",
    "source_payload_path",
    "metadata",
)

REPRO_COLUMNS = (
    "run_id",
    "manifest_schema_version",
    "reproducibility_level",
    "verification_status",
    "config_sha256",
    "canonical_config_sha256",
    "raw_config_sha256",
    "factor_set_hash",
    "qlib_config_sha256",
    "model_params_sha256",
    "strategy_config_sha256",
    "data_context_sha256",
    "metrics_payload_sha256",
    "enhanced_metrics_sha256",
    "artifact_manifest_sha256",
    "git_commit",
    "git_dirty",
    "runner_script",
    "runner_script_sha256",
    "python_version",
    "qlib_version",
    "mlflow_version",
    "torch_version",
    "package_versions",
    "random_seed",
    "deterministic_flags",
    "source_config_paths",
    "required_artifact_types",
    "missing_items",
    "manifest_json",
)

METRIC_COLUMNS = (
    "run_id",
    "metric_key",
    "metric_scope",
    "period_start",
    "period_end",
    "horizon",
    "freq",
    "value_num",
    "value_text",
    "value_json",
    "unit",
    "direction",
    "source_key",
    "source_payload_path",
    "quality_flag",
)

CURVE_COLUMNS = (
    "run_id",
    "curve_key",
    "ts",
    "trade_date",
    "step",
    "epoch",
    "split_name",
    "value_num",
    "value_json",
    "source_key",
)

FACTOR_COLUMNS = (
    "run_id",
    "factor_catalog_id",
    "factor_name",
    "factor_source",
    "factor_version",
    "factor_order",
    "factor_group",
    "factor_classification",
    "factor_expression_hash",
    "factor_asset_hash",
    "inclusion_reason",
    "inclusion_source",
    "is_alpha158",
    "independent_metrics_snapshot",
    "official_rating_snapshot",
    "correlation_cluster",
)

FACTOR_IMPORTANCE_COLUMNS = (
    "run_id",
    "factor_catalog_id",
    "factor_name",
    "feature_name",
    "feature_index",
    "model_family",
    "model_type",
    "method",
    "method_version",
    "split_name",
    "time_bucket",
    "epoch",
    "step",
    "importance_value",
    "normalized_value",
    "weight_pct",
    "signed_value",
    "rank_in_run",
    "sample_count",
    "reliability",
    "metadata",
)

SYMBOL_SUMMARY_COLUMNS = (
    "run_id",
    "symbol",
    "source_list",
    "profit",
    "profit_pct",
    "avg_cost",
    "last_price",
    "holding_days",
    "first_date",
    "last_date",
    "rank_in_list",
    "metadata",
)

TRADE_COLUMNS = (
    "run_id",
    "trade_uid",
    "order_uid",
    "trade_date",
    "ts",
    "symbol",
    "side",
    "price",
    "quantity",
    "amount",
    "commission",
    "tax",
    "slippage",
    "pnl",
    "source_payload_path",
    "metadata",
)

EXECUTION_EVENT_COLUMNS = (
    "run_id",
    "event_ts",
    "trade_date",
    "symbol",
    "event_type",
    "severity",
    "message",
    "metadata",
)

SKIP_REGISTRY_COLUMNS = (
    "skip_id",
    "source_system",
    "source_type",
    "source_id",
    "source_sub_id",
    "event_type",
    "archive_policy",
    "archive_policy_source",
    "skip_reason",
    "allow_override",
    "override_required_token",
    "trigger_reason",
    "payload_sha256",
    "runtime_config_sha256",
    "created_by",
    "metadata",
)

INGEST_HISTORY_COLUMNS = (
    "history_id",
    "run_id",
    "logical_experiment_id",
    "event_id",
    "job_id",
    "backfill_run_id",
    "source_system",
    "source_type",
    "source_id",
    "source_sub_id",
    "trigger_reason",
    "archive_policy",
    "ingest_status",
    "attempt_no",
    "payload_sha256",
    "runtime_config_sha256",
    "result_fingerprint",
    "anomaly",
    "anomaly_reason",
    "stats",
    "error_message",
    "created_by",
)

BACKFILL_RUN_COLUMNS = (
    "backfill_run_id",
    "source_mode",
    "mode",
    "status",
    "request_payload",
    "force_rebackfill",
    "confirm_token_used",
    "requested_by",
    "candidate_count",
    "processed_count",
    "ingested_count",
    "skipped_count",
    "failed_count",
    "last_cursor",
    "error_message",
)

BACKFILL_RUN_ITEM_COLUMNS = (
    "item_id",
    "backfill_run_id",
    "source_system",
    "source_type",
    "source_id",
    "source_sub_id",
    "archive_policy",
    "status",
    "run_id",
    "skip_id",
    "error_message",
    "stats",
)

BOOTSTRAP_MARKER_COLUMNS = (
    "source_type",
    "status",
    "mode",
    "backfill_run_id",
    "operator",
    "ingested_count",
    "skipped_count",
    "failed_count",
    "stats",
)


JSON_COLUMNS = {
    "canonical_config",
    "raw_config",
    "factor_list",
    "walk_forward_json",
    "reason_json",
    "recovery_scope_json",
    "execution_identity_json",
    "execution_identity_evidence_json",
    "source_lineage_json",
    "input_manifest_json",
    "artifact_manifest_json",
    "result_manifest_json",
    "seed_run_ids",
    "factor_names",
    "source_run_meta",
    "weights_json",
    "per_window_weights_json",
    "model_config",
    "model_params",
    "strategy_config",
    "backtest_config",
    "data_split",
    "execution_config",
    "runtime_flags",
    "agent_context",
    "config_provenance",
    "missing_config_items",
    "cost_config",
    "stock_pool_config",
    "data_quality_flags",
    "package_versions",
    "deterministic_flags",
    "source_config_paths",
    "missing_items",
    "manifest_json",
    "value_json",
    "payload",
    "payload_json",
    "metadata",
    "stats",
    "request_payload",
    "last_cursor",
    "factor_classification",
    "independent_metrics_snapshot",
    "official_rating_snapshot",
}

QE_ARCHIVE_ANALYTICS_VIEW_DEFS: dict[str, dict[str, str]] = {
    "run_leaderboard": {
        "view_name": "v_run_leaderboard",
        "purpose": "Run-level CAGR/MDD/Calmar leaderboard with Top-K quality.",
        "grain": "run_id",
    },
    "topk_quality": {
        "view_name": "v_topk_quality",
        "purpose": "Run-level forward-only prediction-rank Top-K quality.",
        "grain": "run_id",
    },
    "seed_robustness": {
        "view_name": "v_seed_robustness",
        "purpose": "Multi-seed return/risk robustness with nullable Top-K aggregates.",
        "grain": "factor_set_hash x model_type x label_horizon x undertrain_mode x topk",
    },
    "factor_importance_stability": {
        "view_name": "v_factor_importance_stability",
        "purpose": "Factor importance stability across runs and seeds.",
        "grain": "factor_name x method",
    },
    "factor_performance": {
        "view_name": "v_factor_performance",
        "purpose": "Factor usage and performance footprint.",
        "grain": "factor_name",
    },
    "model_hyperparam_seed_perf": {
        "view_name": "v_model_hyperparam_seed_perf",
        "purpose": "Model hyperparameter by seed performance.",
        "grain": "model_type x hyperparam_hash x seed",
    },
    "overfit_flags": {
        "view_name": "v_overfit_flags",
        "purpose": "Run-level overfit and seed-outlier flags.",
        "grain": "run_id",
    },
    "promotion_candidates": {
        "view_name": "v_promotion_candidates",
        "purpose": "Stable dual-axis promotion candidate configs.",
        "grain": "config fingerprint",
    },
    "evolution_lineage": {
        "view_name": "v_evolution_lineage",
        "purpose": "Task, loop, experiment and run lineage.",
        "grain": "task_id x loop_index x experiment_id x run_id",
    },
}


def _clamped_limit(value: int | None, *, default: int = 20, maximum: int = 100) -> int:
    return max(1, min(int(value or default), maximum))


def _order_by_clause(value: str | None, allowed: set[str], default: str) -> str:
    column = str(value or default).strip().lower()
    if column not in allowed:
        column = default
    return f"{column} DESC NULLS LAST"


def _order_by_clause_with_direction(value: str | None, allowed: set[str], default: str, *, ascending: set[str] | None = None) -> str:
    column = str(value or default).strip().lower()
    if column not in allowed:
        column = default
    direction = "ASC" if column in (ascending or set()) else "DESC"
    return f"{column} {direction} NULLS LAST"


class QEArchiveRepository:
    """Small repository for explicit archive writes.

    The repository never reads QE worker files. Callers must provide already
    collected API payloads, normalized configs, and artifact manifests.
    """

    def __init__(self, connection_provider: ConnectionProvider = get_conn) -> None:
        self._connection_provider = connection_provider

    @contextmanager
    def run_write_transaction(self, logical_experiment_id: str) -> Iterator[QEArchiveRepository]:
        """Keep an archive bundle and its latest-attempt flag in one transaction."""

        with self._transaction_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (f"qe.archive.write/{logical_experiment_id}",),
                )
            yield QEArchiveRepository(connection_provider=lambda: nullcontext(conn))

    def upsert_run(self, run: Mapping[str, Any] | Any) -> str:
        record = self._prepare_record(run, RUN_COLUMNS, defaults={"attempt_no": 1, "is_latest_attempt": True})
        self._require(record, RUN_REQUIRED)

        columns = list(record.keys())
        placeholders = ", ".join(["%s"] * len(columns))
        assignment_parts: list[str] = []
        for column in columns:
            if column == "run_id":
                continue
            if column == "archived_at":
                assignment_parts.append(
                    "archived_at = COALESCE(EXCLUDED.archived_at, qe_archive.run.archived_at)"
                )
            else:
                assignment_parts.append(f"{column} = EXCLUDED.{column}")
        assignments = ", ".join(assignment_parts)
        sql = f"""
            INSERT INTO qe_archive.run ({", ".join(columns)})
            VALUES ({placeholders})
            ON CONFLICT (run_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
        """

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                if record.get("is_latest_attempt") is True:
                    cur.execute(
                        """
                        UPDATE qe_archive.run
                        SET is_latest_attempt = FALSE, updated_at = NOW()
                        WHERE logical_experiment_id = %s AND run_id <> %s
                        """,
                        (record["logical_experiment_id"], record["run_id"]),
                    )
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
        return str(record["run_id"])

    def mark_latest_attempt(self, logical_experiment_id: str, run_id: str) -> None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.run
                    SET is_latest_attempt = FALSE, updated_at = NOW()
                    WHERE logical_experiment_id = %s AND run_id <> %s
                    """,
                    (logical_experiment_id, run_id),
                )
                cur.execute(
                    """
                    UPDATE qe_archive.run
                    SET is_latest_attempt = TRUE, updated_at = NOW()
                    WHERE logical_experiment_id = %s AND run_id = %s
                    """,
                    (logical_experiment_id, run_id),
                )

    def upsert_run_source(self, source: RunSourceRecord | Mapping[str, Any]) -> int | None:
        if isinstance(source, Mapping):
            source = RunSourceRecord(**dict(source))
        record = self._prepare_record(source, RUN_SOURCE_COLUMNS)
        self._require(record, ("run_id", "source_system", "source_type", "source_id"))

        columns = list(record.keys())
        sql = f"""
            INSERT INTO qe_archive.run_source ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            RETURNING id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM qe_archive.run_source
                    WHERE source_system = %s
                      AND source_type = %s
                      AND source_id = %s
                      AND COALESCE(source_sub_id, '') = COALESCE(%s, '')
                    """,
                    (
                        record["source_system"],
                        record["source_type"],
                        record["source_id"],
                        record.get("source_sub_id"),
                    ),
                )
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
                row = cur.fetchone()
        return int(row[0]) if row else None

    def fetch_archive_run_for_seed(self, seed_run_id: str) -> dict[str, Any] | None:
        """Fetch the authoritative QE archive run row for a seed reference."""

        seed_run_id = str(seed_run_id or "").strip()
        if not seed_run_id:
            return None
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        r.run_id,
                        r.experiment_id,
                        r.task_id,
                        r.loop_id,
                        r.loop_index,
                        r.run_type,
                        r.model_type,
                        r.model_family,
                        r.factor_set_hash,
                        r.factor_count,
                        r.freq,
                        r.label_horizon,
                        rc.factor_list AS factor_names,
                        r.completed_at,
                        r.archived_at,
                        r.source_created_at,
                        r.source_updated_at
                    FROM qe_archive.run r
                    LEFT JOIN qe_archive.run_config rc ON rc.run_id = r.run_id
                    WHERE r.run_id = %s
                    """,
                    (seed_run_id,),
                )
                rows = self._fetch_dicts(cur)
        return rows[0] if rows else None

    def resolve_evolution_loop_seed(self, *, task_id: str, loop_index: int) -> dict[str, Any] | None:
        """Resolve qe_<task>_L<idx> style seeds through QE loop rows and archive runs."""

        task_id = str(task_id or "").strip()
        if not task_id:
            return None
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        l.task_id,
                        l.loop_id,
                        l.loop_index,
                        l.experiment_id,
                        l.status AS loop_status,
                        l.config_json,
                        l.metrics_json,
                        r.run_id,
                        r.run_type,
                        r.model_type,
                        r.model_family,
                        r.factor_set_hash,
                        r.factor_count,
                        r.freq,
                        r.label_horizon,
                        rc.factor_list AS factor_names,
                        r.completed_at,
                        r.archived_at,
                        r.source_created_at,
                        r.source_updated_at
                    FROM qe_evolution_loops l
                    LEFT JOIN qe_archive.run r
                      ON r.task_id = l.task_id
                     AND (r.loop_id = l.loop_id OR r.loop_index = l.loop_index)
                     AND r.run_type IN ('evolution_loop','single_experiment')
                    LEFT JOIN qe_archive.run_config rc ON rc.run_id = r.run_id
                    WHERE l.task_id = %s
                      AND l.loop_index = %s
                    ORDER BY r.archived_at DESC NULLS LAST, r.completed_at DESC NULLS LAST
                    LIMIT 1
                    """,
                    (task_id, loop_index),
                )
                rows = self._fetch_dicts(cur)
        return rows[0] if rows else None

    def fetch_multi_alpha_combine_run(self, run_id: str) -> dict[str, Any] | None:
        """Read the macb source-of-truth business tables for one run."""

        run_id = str(run_id or "").strip()
        if not run_id:
            return None
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM strategy_pkg.multi_alpha_combine_backtest_run
                    WHERE id = %s
                    """,
                    (run_id,),
                )
                run_rows = self._fetch_dicts(cur)
                if not run_rows:
                    return None
                cur.execute(
                    """
                    SELECT *
                    FROM strategy_pkg.multi_alpha_combine_backtest_scheme_result
                    WHERE run_id = %s
                    ORDER BY weighting_scheme
                    """,
                    (run_id,),
                )
                schemes = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM strategy_pkg.multi_alpha_combine_backtest_loo
                    WHERE run_id = %s
                    ORDER BY weighting_scheme, dropped_leg_id
                    """,
                    (run_id,),
                )
                loo = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM strategy_pkg.multi_alpha_combine_backtest_child
                    WHERE run_id = %s
                    ORDER BY ordinal, child_id
                    """,
                    (run_id,),
                )
                children = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM strategy_pkg.multi_alpha_combine_backtest_child_attempt
                    WHERE run_id = %s
                    ORDER BY child_id, attempt_no, attempt_id
                    """,
                    (run_id,),
                )
                attempts = self._fetch_dicts(cur)
        return {
            "run": run_rows[0],
            "scheme_results": schemes,
            "loo": loo,
            "children": children,
            "attempts": attempts,
        }

    def fetch_archived_multi_alpha_combine_run(self, run_id: str) -> dict[str, Any] | None:
        """Read one immutable multi-alpha Archive snapshot.

        The source durable run may have been explicitly deleted after its
        Archive delivery.  This reader therefore uses only `qe_archive` rows
        and returns the actual child/attempt history rather than inferring it
        from the run-level archive attempt number.  V1 snapshots remain
        readable with empty P0-2 recovery collections.
        """

        run_id = str(run_id or "").strip()
        if not run_id:
            return None
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        r.run_id AS archive_run_id,
                        r.logical_experiment_id,
                        r.attempt_no AS archive_attempt_no,
                        r.is_latest_attempt,
                        r.source_system,
                        r.run_type,
                        r.status AS archive_status,
                        r.research_valid,
                        r.invalid_reason,
                        r.completed_at,
                        r.archived_at AS run_archived_at,
                        ar.*
                    FROM qe_archive.run AS r
                    JOIN qe_archive.multi_alpha_run AS ar ON ar.run_id = r.run_id
                    WHERE r.run_id = %s
                      AND r.run_type = 'multi_alpha_combine'
                    """,
                    (run_id,),
                )
                header_rows = self._fetch_dicts(cur)
                if not header_rows:
                    return None
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.run_source
                    WHERE run_id = %s
                    ORDER BY source_system, source_type, source_id, source_sub_id NULLS FIRST
                    """,
                    (run_id,),
                )
                sources = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.multi_alpha_leg
                    WHERE run_id = %s
                    ORDER BY leg_order, leg_id
                    """,
                    (run_id,),
                )
                legs = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.multi_alpha_leg_source
                    WHERE run_id = %s
                    ORDER BY leg_id, source_seq
                    """,
                    (run_id,),
                )
                leg_sources = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.multi_alpha_scheme
                    WHERE run_id = %s
                    ORDER BY weighting_scheme
                    """,
                    (run_id,),
                )
                schemes = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.multi_alpha_loo
                    WHERE run_id = %s
                    ORDER BY weighting_scheme, dropped_leg_id
                    """,
                    (run_id,),
                )
                loo = self._fetch_dicts(cur)
                # Keep legacy v1 Archive readable during the independently
                # authorized Archive-v2 DDL rollout.  The capability fact is
                # returned below rather than treating absence of the additive
                # tables as a missing research result.
                cur.execute(
                    """
                    SELECT
                        to_regclass('qe_archive.multi_alpha_recovery_child') AS recovery_child_table,
                        to_regclass('qe_archive.multi_alpha_recovery_attempt') AS recovery_attempt_table
                    """
                )
                table_rows = self._fetch_dicts(cur)
                table_state = table_rows[0] if table_rows else {}
                recovery_tables_ready = bool(
                    table_state.get("recovery_child_table")
                    and table_state.get("recovery_attempt_table")
                )
                if recovery_tables_ready:
                    cur.execute(
                        """
                        SELECT *
                        FROM qe_archive.multi_alpha_recovery_child
                        WHERE run_id = %s
                        ORDER BY child_key, child_id
                        """,
                        (run_id,),
                    )
                    recovery_children = self._fetch_dicts(cur)
                    cur.execute(
                        """
                        SELECT *
                        FROM qe_archive.multi_alpha_recovery_attempt
                        WHERE run_id = %s
                        ORDER BY child_id, attempt_no, attempt_id
                        """,
                        (run_id,),
                    )
                    recovery_attempts = self._fetch_dicts(cur)
                else:
                    recovery_children = []
                    recovery_attempts = []
        header = header_rows[0]
        archive_run = {
            key: header.get(key)
            for key in (
                "archive_run_id",
                "logical_experiment_id",
                "archive_attempt_no",
                "is_latest_attempt",
                "source_system",
                "run_type",
                "archive_status",
                "research_valid",
                "invalid_reason",
                "completed_at",
                "run_archived_at",
            )
        }
        multi_alpha_run = {
            key: value
            for key, value in header.items()
            if key not in archive_run
        }
        return {
            "archive_run": archive_run,
            "run": multi_alpha_run,
            "sources": sources,
            "legs": legs,
            "leg_sources": leg_sources,
            "schemes": schemes,
            "loo": loo,
            "recovery_children": recovery_children,
            "recovery_attempts": recovery_attempts,
            "recovery_readback_evidence": {
                "available": recovery_tables_ready,
                "reason_code": (
                    None if recovery_tables_ready else "qe_archive_multi_alpha_p0_2_schema_unavailable"
                ),
                "missing": (
                    []
                    if recovery_tables_ready
                    else [
                        "qe_archive.multi_alpha_recovery_child",
                        "qe_archive.multi_alpha_recovery_attempt",
                    ]
                ),
                "acquisition_suggestions": (
                    []
                    if recovery_tables_ready
                    else [
                        "apply the separately authorized QE Archive P0-2 additive migration before expecting recovery child/attempt snapshots",
                    ]
                ),
            },
        }

    def list_multi_alpha_combine_run_ids(
        self,
        *,
        statuses: Sequence[str] = ("succeeded", "partial_failed", "partial_recovered", "failed", "cancelled"),
        include_archived: bool = False,
        limit: int = 500,
    ) -> list[str]:
        """List terminal macb business runs for manual or historical backfill."""

        normalized_statuses = [str(status).strip() for status in statuses if str(status).strip()]
        if not normalized_statuses:
            return []
        limit = max(1, min(int(limit or 500), 5000))
        archive_filter = (
            ""
            if include_archived
            else """
              AND NOT EXISTS (
                  SELECT 1
                  FROM qe_archive.multi_alpha_run ar
                  WHERE ar.run_id = r.id
              )
            """
        )
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT r.id
                    FROM strategy_pkg.multi_alpha_combine_backtest_run r
                    WHERE (
                        r.status = ANY(%s)
                        OR (
                            r.status = 'failed'
                            AND r.reason->>'logical_status' = 'partial_failed'
                            AND 'partial_failed' = ANY(%s)
                        )
                    )
                    {archive_filter}
                    ORDER BY r.created_at ASC
                    LIMIT %s
                    """,
                    (normalized_statuses, normalized_statuses, limit),
                )
                return [str(row[0]) for row in cur.fetchall()]

    def upsert_run_config(self, config: RunConfigRecord | Mapping[str, Any]) -> str:
        if isinstance(config, Mapping):
            config = RunConfigRecord(**dict(config))
        record = self._prepare_record(config, RUN_CONFIG_COLUMNS)
        self._require(record, ("run_id", "config_schema_version", "config_sha256", "canonical_config"))

        columns = list(record.keys())
        placeholders = ", ".join(["%s"] * len(columns))
        assignments = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in columns
            if column != "run_id"
        )
        sql = f"""
            INSERT INTO qe_archive.run_config ({", ".join(columns)})
            VALUES ({placeholders})
            ON CONFLICT (run_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
        return str(record["run_id"])

    def upsert_data_context(self, context: DataContextRecord | Mapping[str, Any]) -> int | None:
        if isinstance(context, Mapping):
            context = DataContextRecord(**dict(context))
        record = self._prepare_record(context, DATA_CONTEXT_COLUMNS)
        self._require(record, ("run_id", "context_type"))

        columns = list(record.keys())
        sql = f"""
            INSERT INTO qe_archive.run_data_context ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            RETURNING id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM qe_archive.run_data_context
                    WHERE run_id = %s AND context_type = %s
                    """,
                    (record["run_id"], record["context_type"]),
                )
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
                row = cur.fetchone()
        return int(row[0]) if row else None

    def upsert_account_summary(self, summary: AccountSummaryRecord | Mapping[str, Any]) -> str:
        if isinstance(summary, Mapping):
            summary = AccountSummaryRecord(**dict(summary))
        record = self._prepare_record(summary, ACCOUNT_SUMMARY_COLUMNS)
        self._require(record, ("run_id",))

        columns = list(record.keys())
        assignments = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in columns
            if column != "run_id"
        )
        sql = f"""
            INSERT INTO qe_archive.run_account_summary ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (run_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
        return str(record["run_id"])

    def upsert_reproducibility_manifest(
        self,
        manifest: ReproducibilityManifestRecord | Mapping[str, Any],
    ) -> str:
        if isinstance(manifest, Mapping):
            manifest = ReproducibilityManifestRecord(**dict(manifest))
        record = self._prepare_record(manifest, REPRO_COLUMNS)
        self._require(
            record,
            ("run_id", "manifest_schema_version", "reproducibility_level", "manifest_json"),
        )

        columns = list(record.keys())
        placeholders = ", ".join(["%s"] * len(columns))
        assignments = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in columns
            if column != "run_id"
        )
        sql = f"""
            INSERT INTO qe_archive.run_reproducibility_manifest ({", ".join(columns)})
            VALUES ({placeholders})
            ON CONFLICT (run_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record[col]) for col in columns])
        return str(record["run_id"])

    def insert_raw_payload(self, payload: RawPayloadRecord | Mapping[str, Any]) -> int | None:
        record = to_record_dict(payload)
        payload_json = record.get("payload_json")
        payload_text = record.get("payload_text")
        if not record.get("payload_sha256"):
            if payload_json is not None:
                record["payload_sha256"] = sha256_json(payload_json)
            elif payload_text is not None:
                record["payload_sha256"] = sha256_text(str(payload_text))

        columns = [
            "run_id",
            "payload_type",
            "source_system",
            "source_id",
            "payload_sha256",
            "payload_json",
            "payload_text",
            "provenance_level",
        ]
        self._require(record, ("payload_type", "source_system"))
        sql = f"""
            INSERT INTO qe_archive.raw_payload ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            RETURNING id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record.get(col)) for col in columns])
                row = cur.fetchone()
        return int(row[0]) if row else None

    def replace_raw_payloads(
        self,
        run_id: str,
        payloads: Sequence[RawPayloadRecord | Mapping[str, Any]],
    ) -> int:
        records = [to_record_dict(payload) for payload in payloads]
        if not records:
            return 0
        payload_types = sorted({str(record.get("payload_type")) for record in records if record.get("payload_type")})
        if not payload_types:
            raise ValueError("raw payload replacement requires payload_type")

        columns = [
            "run_id",
            "payload_type",
            "source_system",
            "source_id",
            "payload_sha256",
            "payload_json",
            "payload_text",
            "provenance_level",
        ]
        rows = []
        for record in records:
            record["run_id"] = run_id
            payload_json = record.get("payload_json")
            payload_text = record.get("payload_text")
            if not record.get("payload_sha256"):
                if payload_json is not None:
                    record["payload_sha256"] = sha256_json(payload_json)
                elif payload_text is not None:
                    record["payload_sha256"] = sha256_text(str(payload_text))
            self._require(record, ("run_id", "payload_type", "source_system"))
            rows.append(tuple(self._adapt_value(col, record.get(col)) for col in columns))

        sql = f"""
            INSERT INTO qe_archive.raw_payload ({", ".join(columns)})
            VALUES %s
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM qe_archive.raw_payload
                    WHERE run_id = %s AND payload_type = ANY(%s)
                    """,
                    (run_id, payload_types),
                )
                execute_values(cur, sql, rows, page_size=500)
        return len(records)

    def insert_outbox_event(self, event: OutboxEventRecord | Mapping[str, Any]) -> bool:
        if isinstance(event, Mapping):
            event = OutboxEventRecord(**dict(event))
        record = to_record_dict(event)
        columns = ("event_id", "event_type", "source_system", "source_id", "source_sub_id", "payload", "status")
        self._require(record, ("event_id", "event_type", "source_system", "source_id"))
        sql = f"""
            INSERT INTO qe_archive.outbox_event ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (event_id) DO NOTHING
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record.get(col)) for col in columns])
                return cur.rowcount == 1

    def claim_outbox_events(
        self,
        *,
        worker_id: str,
        limit: int = 10,
        event_types: Sequence[str] | None = None,
        source_systems: Sequence[str] | None = None,
        routing_class: str | None = ARCHIVE_ROUTING_CLASS,
        allow_missing_routing_class: bool = True,
    ) -> list[ClaimedOutboxEvent]:
        if limit <= 0:
            return []

        params: list[Any] = []
        event_filter = ""
        if event_types:
            event_filter = "AND event_type = ANY(%s)"
            params.append(list(event_types))
        source_filter = ""
        if source_systems:
            source_filter = "AND source_system = ANY(%s)"
            params.append(list(source_systems))
        routing_filter = ""
        if routing_class is not None:
            if allow_missing_routing_class:
                routing_filter = "AND (payload->>'routing_class' = %s OR NOT (payload ? 'routing_class'))"
            else:
                routing_filter = "AND payload->>'routing_class' = %s"
            params.append(routing_class)
        params.extend([limit, worker_id])

        sql = f"""
            WITH next_events AS (
                SELECT event_id
                FROM qe_archive.outbox_event
                WHERE status = 'pending'
                  AND next_retry_at <= NOW()
                  {event_filter}
                  {source_filter}
                  {routing_filter}
                ORDER BY next_retry_at ASC, created_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED
            )
            UPDATE qe_archive.outbox_event AS e
            SET status = 'processing',
                locked_by = %s,
                locked_at = NOW(),
                updated_at = NOW()
            FROM next_events
            WHERE e.event_id = next_events.event_id
            RETURNING
                e.event_id,
                e.event_type,
                e.source_system,
                e.source_id,
                e.source_sub_id,
                e.payload,
                e.retry_count
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = self._fetch_dicts(cur)

        return [
            ClaimedOutboxEvent(
                event_id=str(row["event_id"]),
                event_type=str(row["event_type"]),
                source_system=str(row["source_system"]),
                source_id=str(row["source_id"]),
                source_sub_id=row.get("source_sub_id"),
                payload=row.get("payload") or {},
                retry_count=int(row.get("retry_count") or 0),
            )
            for row in rows
        ]

    def complete_skipped_multi_alpha_archive_event(self, event_id: str, *, run_id: str) -> bool:
        """CAS-close this known skip only after a valid archive exists."""
        if not event_id or not run_id:
            raise ValueError("archive reconciliation requires an exact event and run")
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.outbox_event AS e
                    SET status = 'completed', locked_by = NULL, locked_at = NULL,
                        error_message = NULL, updated_at = NOW()
                    WHERE e.event_id = %s AND e.source_id = %s
                      AND e.source_system = 'multi_alpha'
                      AND e.event_type = 'qe.multi_alpha.combine.completed'
                      AND e.status = 'skipped' AND e.locked_by IS NULL
                      AND e.error_message = 'qe_lifecycle_no_evaluable_result'
                      AND EXISTS (
                          SELECT 1 FROM qe_archive.run AS r
                          WHERE r.run_id = %s AND r.source_system = 'multi_alpha'
                            AND r.run_type = 'multi_alpha_combine'
                            AND r.status = 'succeeded' AND r.research_valid IS TRUE
                      )
                    RETURNING e.event_id
                    """,
                    (event_id, run_id, run_id),
                )
                return cur.fetchone() is not None

    def complete_outbox_event(self, event_id: str) -> None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.outbox_event
                    SET status = 'completed',
                        locked_by = NULL,
                        locked_at = NULL,
                        error_message = NULL,
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (event_id,),
                )

    def skip_outbox_event(
        self,
        event: ClaimedOutboxEvent,
        *,
        reason_code: str,
        trigger_reason: str = "realtime",
    ) -> None:
        """Mark an unprocessable outbox event as an explicit audited skip.

        ``skipped`` is an honest terminal state: it is not ``completed`` (not
        archived) and not ``failed`` (not retryable). The status change and
        skip/ingest audit rows share one DB transaction.
        """

        if trigger_reason not in {"realtime", "manual"}:
            raise ValueError(
                "skip_outbox_event trigger_reason must be 'realtime' or 'manual', "
                f"got {trigger_reason!r}"
            )
        if not reason_code:
            raise ValueError("skip_outbox_event requires a non-empty reason_code")

        payload = dict(event.payload or {})
        source_type = _policy_skip_source_type(event.event_type)
        payload_sha256 = sha256_json(payload) if payload else None
        stats = {
            "reason_code": reason_code,
            "event_type": event.event_type,
            "routing_class": payload.get("routing_class"),
            "event_id": event.event_id,
        }
        archive_policy_source = "paper_v2_throwaway_policy"
        if event.source_system == "multi_alpha":
            archive_policy_source = "multi_alpha_archive_policy"
        skip_record = SkipRegistryRecord(
            source_system=event.source_system,
            source_type=source_type,
            source_id=event.source_id,
            source_sub_id=event.source_sub_id,
            event_type=event.event_type,
            archive_policy="SKIP",
            archive_policy_source=archive_policy_source,
            skip_reason=reason_code,
            trigger_reason=trigger_reason,
            payload_sha256=payload_sha256,
            created_by="qe_archive_worker",
            metadata=stats,
        )
        history_record = IngestHistoryRecord(
            source_system=event.source_system,
            source_type=source_type,
            source_id=event.source_id,
            source_sub_id=event.source_sub_id,
            trigger_reason=trigger_reason,
            archive_policy="SKIP",
            ingest_status="skipped",
            event_id=event.event_id,
            payload_sha256=payload_sha256,
            stats=stats,
            error_message=reason_code,
            created_by="qe_archive_worker",
        )
        skip_row = self._prepare_record(skip_record, SKIP_REGISTRY_COLUMNS)
        history_row = self._prepare_record(history_record, INGEST_HISTORY_COLUMNS)

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                self._assert_skip_audit_schema(cur, trigger_reason=trigger_reason)
                skip_columns = list(skip_row.keys())
                skip_assignments = ", ".join(
                    f"{column} = EXCLUDED.{column}"
                    for column in skip_columns
                    if column not in {"skip_id", "created_by"}
                )
                cur.execute(
                    f"""
                    INSERT INTO qe_archive.skip_registry ({", ".join(skip_columns)})
                    VALUES ({", ".join(["%s"] * len(skip_columns))})
                    ON CONFLICT (source_system, source_type, source_id, (COALESCE(source_sub_id, ''))) DO UPDATE SET
                        {skip_assignments},
                        last_seen_at = NOW()
                    """,
                    [self._adapt_value(col, skip_row.get(col)) for col in skip_columns],
                )
                history_columns = list(history_row.keys())
                cur.execute(
                    f"""
                    INSERT INTO qe_archive.ingest_history ({", ".join(history_columns)})
                    VALUES ({", ".join(["%s"] * len(history_columns))})
                    """,
                    [self._adapt_value(col, history_row.get(col)) for col in history_columns],
                )
                cur.execute(
                    """
                    UPDATE qe_archive.outbox_event
                    SET status = 'skipped',
                        locked_by = NULL,
                        locked_at = NULL,
                        error_message = %s,
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (reason_code, event.event_id),
                )
                if cur.rowcount != 1:
                    raise RuntimeError(
                        "skip_outbox_event expected to update exactly one outbox_event "
                        f"for event_id={event.event_id!r}; updated={cur.rowcount}"
                    )

    def fail_outbox_event(
        self,
        event_id: str,
        error: str,
        *,
        retry_after_seconds: int = 60,
        max_retries: int = 5,
    ) -> None:
        retry_after_seconds = max(0, retry_after_seconds)
        max_retries = max(1, max_retries)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.outbox_event
                    SET retry_count = retry_count + 1,
                        status = CASE WHEN retry_count + 1 >= %s THEN 'failed' ELSE 'pending' END,
                        next_retry_at = CASE
                            WHEN retry_count + 1 >= %s THEN next_retry_at
                            ELSE NOW() + make_interval(secs => %s)
                        END,
                        locked_by = NULL,
                        locked_at = NULL,
                        error_message = %s,
                        updated_at = NOW()
                    WHERE event_id = %s
                    """,
                    (max_retries, max_retries, retry_after_seconds, error, event_id),
                )

    def create_archive_job(self, job: ArchiveJobRecord | Mapping[str, Any]) -> str:
        if isinstance(job, Mapping):
            job = ArchiveJobRecord(**dict(job))
        record = to_record_dict(job)
        columns = ("job_id", "event_id", "run_id", "job_type", "status", "level", "started_at", "stats")
        record.setdefault("status", "running")
        record.setdefault("level", "A")
        record["started_at"] = record.get("started_at") or None
        self._require(record, ("job_id", "event_id", "job_type", "status", "level"))
        sql = """
            INSERT INTO qe_archive.archive_job (
                job_id, event_id, run_id, job_type, status, level, started_at, stats
            )
            VALUES (%s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()), %s)
            ON CONFLICT (job_id) DO UPDATE SET
                event_id = EXCLUDED.event_id,
                run_id = EXCLUDED.run_id,
                job_type = EXCLUDED.job_type,
                status = EXCLUDED.status,
                level = EXCLUDED.level,
                started_at = COALESCE(qe_archive.archive_job.started_at, EXCLUDED.started_at),
                stats = EXCLUDED.stats,
                updated_at = NOW()
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, record.get(col)) for col in columns])
        return str(record["job_id"])

    def complete_archive_job(
        self,
        job_id: str,
        *,
        run_id: str | None = None,
        stats: Mapping[str, Any] | None = None,
    ) -> None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.archive_job
                    SET status = 'completed',
                        run_id = COALESCE(%s, run_id),
                        completed_at = NOW(),
                        stats = COALESCE(%s, stats),
                        error_message = NULL,
                        updated_at = NOW()
                    WHERE job_id = %s
                    """,
                    (run_id, self._adapt_value("stats", stats) if stats is not None else None, job_id),
                )

    def fail_archive_job(
        self,
        job_id: str,
        error: str,
        *,
        stats: Mapping[str, Any] | None = None,
    ) -> None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.archive_job
                    SET status = 'failed',
                        completed_at = NOW(),
                        retry_count = retry_count + 1,
                        error_message = %s,
                        stats = COALESCE(%s, stats),
                        updated_at = NOW()
                    WHERE job_id = %s
                    """,
                    (error, self._adapt_value("stats", stats) if stats is not None else None, job_id),
                )

    def upsert_skip_registry(self, record: SkipRegistryRecord | Mapping[str, Any]) -> str:
        if isinstance(record, Mapping):
            record = SkipRegistryRecord(**dict(record))
        row = self._prepare_record(record, SKIP_REGISTRY_COLUMNS)
        self._require(
            row,
            ("skip_id", "source_system", "source_type", "source_id", "archive_policy", "archive_policy_source", "skip_reason", "trigger_reason"),
        )
        columns = list(row.keys())
        assignments = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in columns
            if column not in {"skip_id", "created_by"}
        )
        sql = f"""
            INSERT INTO qe_archive.skip_registry ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (source_system, source_type, source_id, (COALESCE(source_sub_id, ''))) DO UPDATE SET
                {assignments},
                last_seen_at = NOW()
            RETURNING skip_id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, row.get(col)) for col in columns])
                result = cur.fetchone()
        return str(result[0]) if result else str(row["skip_id"])

    def list_skips(
        self,
        *,
        archive_policy: str | None = None,
        source_type: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 100), 500))
        filters: list[str] = []
        params: list[Any] = []
        if archive_policy:
            filters.append("archive_policy = %s")
            params.append(archive_policy)
        if source_type:
            filters.append("source_type = %s")
            params.append(source_type)
        params.append(limit)
        # ALGO-COMPLEXITY-001: this analytics join is bounded by indexed
        # run/task/factor filters plus a hard LIMIT; it never scans raw
        # workspace artifacts or expands factor x symbol x date rows.
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT skip_id, source_system, source_type, source_id, source_sub_id,
                           event_type, archive_policy, archive_policy_source, skip_reason,
                           allow_override, trigger_reason, payload_sha256,
                           runtime_config_sha256, created_by, metadata, created_at, last_seen_at
                    FROM qe_archive.skip_registry
                    {where_sql}
                    ORDER BY last_seen_at DESC, created_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def insert_ingest_history(self, record: IngestHistoryRecord | Mapping[str, Any]) -> str:
        if isinstance(record, Mapping):
            record = IngestHistoryRecord(**dict(record))
        row = self._prepare_record(record, INGEST_HISTORY_COLUMNS)
        self._require(
            row,
            ("history_id", "source_system", "source_type", "source_id", "trigger_reason", "ingest_status"),
        )
        if self._detect_ingest_anomaly(row):
            row["anomaly"] = True
            row.setdefault("anomaly_reason", "source_fingerprint_changed")
        columns = list(row.keys())
        sql = f"""
            INSERT INTO qe_archive.ingest_history ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            RETURNING history_id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, row.get(col)) for col in columns])
                result = cur.fetchone()
        return str(result[0]) if result else str(row["history_id"])

    def _detect_ingest_anomaly(self, row: Mapping[str, Any]) -> bool:
        payload_sha = row.get("payload_sha256")
        runtime_sha = row.get("runtime_config_sha256")
        result_fp = row.get("result_fingerprint")
        if not (payload_sha or runtime_sha or result_fp):
            return False
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT payload_sha256, runtime_config_sha256, result_fingerprint
                    FROM qe_archive.ingest_history
                    WHERE source_system = %s
                      AND source_type = %s
                      AND source_id = %s
                      AND COALESCE(source_sub_id, '') = COALESCE(%s, '')
                      AND ingest_status IN ('completed','skipped','manual_only')
                    ORDER BY created_at DESC
                    LIMIT 1
                    """,
                    (row.get("source_system"), row.get("source_type"), row.get("source_id"), row.get("source_sub_id")),
                )
                existing = cur.fetchone()
        if not existing:
            return False
        old_payload, old_runtime, old_result = existing
        return any(
            new and old and new != old
            for new, old in ((payload_sha, old_payload), (runtime_sha, old_runtime), (result_fp, old_result))
        )

    def upsert_backfill_run(self, record: BackfillRunRecord | Mapping[str, Any]) -> str:
        if isinstance(record, Mapping):
            record = BackfillRunRecord(**dict(record))
        row = self._prepare_record(record, BACKFILL_RUN_COLUMNS)
        self._require(row, ("backfill_run_id", "source_mode", "mode", "status"))
        columns = list(row.keys())
        assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns if column != "backfill_run_id")
        sql = f"""
            INSERT INTO qe_archive.backfill_run ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (backfill_run_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
            RETURNING backfill_run_id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, row.get(col)) for col in columns])
                result = cur.fetchone()
        return str(result[0]) if result else str(row["backfill_run_id"])

    def update_backfill_run_status(
        self,
        backfill_run_id: str,
        *,
        status: str,
        processed_count: int | None = None,
        ingested_count: int | None = None,
        skipped_count: int | None = None,
        failed_count: int | None = None,
        candidate_count: int | None = None,
        error_message: str | None = None,
        last_cursor: Mapping[str, Any] | None = None,
    ) -> None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.backfill_run
                    SET status = %s,
                        processed_count = COALESCE(%s, processed_count),
                        ingested_count = COALESCE(%s, ingested_count),
                        skipped_count = COALESCE(%s, skipped_count),
                        failed_count = COALESCE(%s, failed_count),
                        candidate_count = COALESCE(%s, candidate_count),
                        error_message = COALESCE(%s, error_message),
                        last_cursor = COALESCE(%s, last_cursor),
                        started_at = COALESCE(started_at, NOW()),
                        completed_at = CASE WHEN %s IN ('completed','failed','partial') THEN NOW() ELSE completed_at END,
                        updated_at = NOW()
                    WHERE backfill_run_id = %s
                    """,
                    (
                        status,
                        processed_count,
                        ingested_count,
                        skipped_count,
                        failed_count,
                        candidate_count,
                        error_message,
                        self._adapt_value("last_cursor", last_cursor) if last_cursor is not None else None,
                        status,
                        backfill_run_id,
                    ),
                )

    def upsert_backfill_run_item(self, record: BackfillRunItemRecord | Mapping[str, Any]) -> str:
        if isinstance(record, Mapping):
            record = BackfillRunItemRecord(**dict(record))
        row = self._prepare_record(record, BACKFILL_RUN_ITEM_COLUMNS)
        self._require(row, ("item_id", "backfill_run_id", "source_system", "source_type", "source_id", "status"))
        columns = list(row.keys())
        assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns if column != "item_id")
        sql = f"""
            INSERT INTO qe_archive.backfill_run_item ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (item_id) DO UPDATE SET
                {assignments},
                updated_at = NOW()
            RETURNING item_id
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, row.get(col)) for col in columns])
                result = cur.fetchone()
        return str(result[0]) if result else str(row["item_id"])

    def list_backfill_runs(self, *, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        params: list[Any] = []
        where_sql = ""
        if status:
            where_sql = "WHERE status = %s"
            params.append(status)
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT *
                    FROM qe_archive.backfill_run
                    {where_sql}
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def get_backfill_run(self, backfill_run_id: str) -> dict[str, Any] | None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM qe_archive.backfill_run WHERE backfill_run_id = %s", (backfill_run_id,))
                rows = self._fetch_dicts(cur)
                if not rows:
                    return None
                run = rows[0]
                cur.execute(
                    """
                    SELECT *
                    FROM qe_archive.backfill_run_item
                    WHERE backfill_run_id = %s
                    ORDER BY created_at ASC
                    """,
                    (backfill_run_id,),
                )
                run["items"] = self._fetch_dicts(cur)
                return run

    def upsert_bootstrap_marker(self, record: BootstrapMarkerRecord | Mapping[str, Any]) -> str:
        if isinstance(record, Mapping):
            record = BootstrapMarkerRecord(**dict(record))
        row = self._prepare_record(record, BOOTSTRAP_MARKER_COLUMNS)
        self._require(row, ("source_type", "status", "mode", "backfill_run_id"))
        columns = list(row.keys())
        assignments = ", ".join(f"{column} = EXCLUDED.{column}" for column in columns if column != "source_type")
        sql = f"""
            INSERT INTO qe_archive.bootstrap_marker ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            ON CONFLICT (source_type) DO UPDATE SET
                {assignments},
                updated_at = NOW(),
                completed_at = CASE WHEN EXCLUDED.status IN ('completed','failed') THEN NOW() ELSE qe_archive.bootstrap_marker.completed_at END
            RETURNING source_type
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, [self._adapt_value(col, row.get(col)) for col in columns])
                result = cur.fetchone()
        return str(result[0]) if result else str(row["source_type"])

    def get_bootstrap_marker(self, source_type: str) -> dict[str, Any] | None:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM qe_archive.bootstrap_marker WHERE source_type = %s", (source_type,))
                rows = self._fetch_dicts(cur)
                return rows[0] if rows else None

    def list_outbox_events(self, *, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return recent outbox events for UI/API monitoring."""

        limit = max(1, min(int(limit or 50), 500))
        params: list[Any] = []
        status_filter = ""
        if status:
            status_filter = "WHERE status = %s"
            params.append(status)
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT event_id, event_type, source_system, source_id, source_sub_id,
                           status, retry_count, next_retry_at, locked_by, locked_at,
                           error_message, created_at, updated_at, payload
                    FROM qe_archive.outbox_event
                    {status_filter}
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def list_archive_jobs(self, *, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return recent archive worker jobs for UI/API monitoring."""

        limit = max(1, min(int(limit or 50), 500))
        params: list[Any] = []
        status_filter = ""
        if status:
            status_filter = "WHERE status = %s"
            params.append(status)
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT job_id, event_id, run_id, job_type, status, level,
                           started_at, completed_at, retry_count, error_message,
                           stats, created_at, updated_at
                    FROM qe_archive.archive_job
                    {status_filter}
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def list_runs(
        self,
        *,
        status: str | None = None,
        run_type: str | None = None,
        search: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return recent archived runs for selection-oriented UI/API consumers."""

        limit = max(1, min(int(limit or 100), 500))
        params: list[Any] = []
        filters: list[str] = []
        if status and status not in {"all", "*"}:
            filters.append("r.status = %s")
            params.append(status)
        if run_type and run_type not in {"all", "*"}:
            filters.append("r.run_type = %s")
            params.append(run_type)
        if search:
            params.append(f"%{search}%")
            filters.append(
                """
                (
                    r.run_id ILIKE %s
                    OR r.logical_experiment_id ILIKE %s
                    OR r.experiment_id ILIKE %s
                    OR r.task_id ILIKE %s
                    OR r.loop_id ILIKE %s
                )
                """
            )
            params.extend([params[-1]] * 4)
        # ALGO-COMPLEXITY-001: stability aggregation groups only persisted
        # per-run factor-importance facts, optionally narrowed by factor/method,
        # and is capped by LIMIT to avoid unbounded analytics results.
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        r.run_id,
                        r.source_system,
                        r.run_type,
                        r.status,
                        r.research_valid,
                        r.invalid_reason,
                        r.logical_experiment_id,
                        r.experiment_id,
                        r.task_id,
                        r.loop_id,
                        r.loop_index,
                        r.node_id,
                        r.model_type,
                        r.model_catalog_id,
                        r.factor_count,
                        r.freq,
                        r.label_horizon,
                        r.completed_at,
                        r.archived_at,
                        (SELECT COUNT(*) FROM qe_archive.run_metric m WHERE m.run_id = r.run_id) AS metric_count,
                        (SELECT COUNT(*) FROM qe_archive.run_curve c WHERE c.run_id = r.run_id) AS curve_count,
                        (SELECT COUNT(*) FROM qe_archive.run_factor f WHERE f.run_id = r.run_id) AS factor_count_rows,
                        (SELECT COUNT(*) FROM qe_archive.run_symbol_summary s WHERE s.run_id = r.run_id) AS symbol_summary_count,
                        (SELECT COUNT(*) FROM qe_archive.run_trade t WHERE t.run_id = r.run_id) AS trade_count
                    FROM qe_archive.run r
                    {where_sql}
                    ORDER BY r.archived_at DESC NULLS LAST, r.completed_at DESC NULLS LAST, r.updated_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_operator_run_options(
        self,
        *,
        search: str | None = None,
        run_type: str | None = None,
        model_type: str | None = None,
        label_horizon: int | None = None,
        completed_from: date | None = None,
        completed_to: date | None = None,
        limit: int = 30,
    ) -> dict[str, Any]:
        """Return bounded, business-labelled run choices for operator UI controls."""

        bounded = max(1, min(int(limit or 30), 50))
        filters = ["r.status = 'completed'"]
        params: list[Any] = []
        if run_type and run_type not in {"all", "*"}:
            filters.append("r.run_type = %s")
            params.append(run_type)
        if model_type:
            filters.append("r.model_type = %s")
            params.append(model_type)
        if label_horizon is not None:
            filters.append("r.label_horizon = %s")
            params.append(int(label_horizon))
        if completed_from is not None:
            filters.append("COALESCE(r.completed_at, r.archived_at)::date >= %s")
            params.append(completed_from)
        if completed_to is not None:
            filters.append("COALESCE(r.completed_at, r.archived_at)::date <= %s")
            params.append(completed_to)
        if search and search.strip():
            pattern = f"%{search.strip()}%"
            filters.append(
                "(COALESCE(t.task_name, '') ILIKE %s OR COALESCE(r.model_type, '') ILIKE %s "
                "OR COALESCE(r.run_type, '') ILIKE %s OR COALESCE(r.status, '') ILIKE %s "
                "OR COALESCE(r.completed_at, r.archived_at)::date::text ILIKE %s)"
            )
            params.extend([pattern] * 5)
        params.append(bounded)

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT r.run_id AS value, t.task_name, r.run_type, r.model_type,
                           r.label_horizon, r.factor_count, r.loop_index, r.status,
                           r.completed_at, r.archived_at
                    FROM qe_archive.run r
                    LEFT JOIN qe_evolution_tasks t ON t.task_id = r.task_id
                    WHERE {' AND '.join(filters)}
                    ORDER BY COALESCE(r.completed_at, r.archived_at) DESC NULLS LAST,
                             r.archived_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
                items = self._fetch_dicts(cur)
        return {"items": items, "limit": bounded}

    def list_prediction_artifact_link_candidates(
        self,
        *,
        run_ids: Sequence[str] = (),
        task_ids: Sequence[str] = (),
        after_run_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Page deterministic QE run identities for artifact-only backfill."""

        limit = max(1, min(int(limit or 200), 500))
        normalized_run_ids = [str(item).strip() for item in run_ids if str(item).strip()]
        normalized_task_ids = [str(item).strip() for item in task_ids if str(item).strip()]
        filters = [
            "(r.task_id IS NOT NULL OR r.run_type IN ('evolution_loop', 'single_experiment', 'qe_experiment'))"
        ]
        params: list[Any] = []
        if normalized_run_ids:
            filters.append("r.run_id = ANY(%s)")
            params.append(normalized_run_ids)
        if normalized_task_ids:
            filters.append("r.task_id = ANY(%s)")
            params.append(normalized_task_ids)
        if after_run_id:
            filters.append("r.run_id > %s")
            params.append(str(after_run_id))
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        r.run_id,
                        r.source_system,
                        r.logical_experiment_id,
                        r.experiment_id,
                        r.task_id,
                        r.loop_id,
                        r.loop_index,
                        r.run_type,
                        r.status,
                        r.freq,
                        r.label_horizon,
                        r.completed_at,
                        r.archived_at
                    FROM qe_archive.run r
                    WHERE {' AND '.join(filters)}
                    ORDER BY r.run_id ASC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def get_archive_summary(self) -> dict[str, Any]:
        """Return a compact warehouse health summary for API consumers."""

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM qe_archive.run")
                run_count = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT research_valid, COUNT(*)
                    FROM qe_archive.run
                    GROUP BY research_valid
                    ORDER BY research_valid
                    """
                )
                research_valid_counts = {str(row[0]).lower(): int(row[1]) for row in cur.fetchall()}
                cur.execute("SELECT COUNT(*) FROM qe_archive.outbox_event WHERE status = 'pending'")
                pending_outbox_count = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM qe_archive.outbox_event
                    WHERE status = 'pending'
                      AND payload->>'routing_class' = 'archive'
                    """
                )
                pending_archive_outbox_count = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM qe_archive.outbox_event
                    WHERE status = 'pending'
                      AND NOT (payload ? 'routing_class')
                    """
                )
                pending_unrouted_outbox_count = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT status, COUNT(*)
                    FROM qe_archive.outbox_event
                    GROUP BY status
                    ORDER BY status
                    """
                )
                outbox_status_counts = {str(status): int(count) for status, count in cur.fetchall()}
                cur.execute(
                    """
                    SELECT
                        source_system,
                        COALESCE(payload->>'routing_class', 'unknown') AS routing_class,
                        status,
                        COUNT(*) AS count,
                        MIN(created_at) AS oldest_created_at
                    FROM qe_archive.outbox_event
                    GROUP BY source_system, COALESCE(payload->>'routing_class', 'unknown'), status
                    ORDER BY count DESC, source_system ASC, routing_class ASC, status ASC
                    LIMIT 25
                    """
                )
                outbox_source_routing_counts = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT
                        event_id,
                        event_type,
                        source_system,
                        source_id,
                        source_sub_id,
                        COALESCE(payload->>'routing_class', 'unknown') AS routing_class,
                        status,
                        next_retry_at,
                        created_at,
                        locked_by,
                        locked_at,
                        error_message
                    FROM qe_archive.outbox_event
                    WHERE status IN ('pending', 'processing')
                    ORDER BY
                        CASE WHEN COALESCE(payload->>'routing_class', '') = 'archive' THEN 0 ELSE 1 END,
                        next_retry_at ASC,
                        created_at ASC
                    LIMIT 10
                    """
                )
                outbox_oldest_pending = self._fetch_dicts(cur)
                cur.execute(
                    """
                    SELECT status, COUNT(*)
                    FROM qe_archive.archive_job
                    GROUP BY status
                    ORDER BY status
                    """
                )
                archive_job_status_counts = {str(status): int(count) for status, count in cur.fetchall()}
                cur.execute("SELECT MAX(archived_at) FROM qe_archive.run")
                latest_archived_at = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM qe_archive.skip_registry WHERE archive_policy = 'SKIP'")
                skip_count = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM qe_archive.skip_registry WHERE archive_policy = 'MANUAL_ONLY'")
                manual_only_count = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT ingest_status, COUNT(*)
                    FROM qe_archive.ingest_history
                    GROUP BY ingest_status
                    ORDER BY ingest_status
                    """
                )
                ingest_history_status_counts = {str(status): int(count) for status, count in cur.fetchall()}
                cur.execute(
                    """
                    SELECT status, COUNT(*)
                    FROM qe_archive.backfill_run
                    GROUP BY status
                    ORDER BY status
                    """
                )
                backfill_run_status_counts = {str(status): int(count) for status, count in cur.fetchall()}
                cur.execute(
                    """
                    SELECT source_type, status, mode, backfill_run_id, updated_at
                    FROM qe_archive.bootstrap_marker
                    ORDER BY updated_at DESC
                    """
                )
                bootstrap_marker_status = self._fetch_dicts(cur)
        return {
            "run_count": run_count,
            "research_valid_counts": research_valid_counts,
            "pending_outbox_count": pending_outbox_count,
            "pending_archive_outbox_count": pending_archive_outbox_count,
            "pending_unrouted_outbox_count": pending_unrouted_outbox_count,
            "outbox_status_counts": outbox_status_counts,
            "outbox_source_routing_counts": outbox_source_routing_counts,
            "outbox_oldest_pending": outbox_oldest_pending,
            "archive_job_status_counts": archive_job_status_counts,
            "latest_archived_at": latest_archived_at,
            "skip_count": skip_count,
            "manual_only_count": manual_only_count,
            "ingest_history_status_counts": ingest_history_status_counts,
            "backfill_run_status_counts": backfill_run_status_counts,
            "bootstrap_marker_status": bootstrap_marker_status,
        }


    def check_semantic_duplicate(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        from .semantic_identity import MANUAL_SIM_IDENTITY_SCHEMA, decide_duplicate, parse_identity
        from .verified_readback import committed_readback_sha256

        if payload.get("schema_version") == MANUAL_SIM_IDENTITY_SCHEMA:
            return self.check_manual_sim_duplicate(payload)

        identity = parse_identity(payload)
        if identity.missing:
            return decide_duplicate(identity, [])

        names = payload["factor_list"]
        candidates = []
        with self._connection_provider() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT r.run_id, s.source_system, s.source_type, s.source_id, s.source_sub_id,
                       done.result_fingerprint, c.factor_list AS legacy_factors,
                       c.runtime_flags -> '_qe_archive_semantic_identity' AS identity
                FROM qe_archive.run r
                JOIN qe_archive.run_config c USING (run_id)
                JOIN qe_archive.run_source s USING (run_id)
                LEFT JOIN LATERAL (
                    SELECT h.result_fingerprint
                    FROM qe_archive.ingest_history h
                    WHERE h.run_id = r.run_id AND h.ingest_status = 'completed'
                      AND h.stats #>> '{quality,archive_state}' = 'ARCHIVED_VERIFIED'
                      AND h.result_fingerprint IS NOT NULL
                    ORDER BY h.created_at DESC, h.history_id DESC
                    LIMIT 1
                ) done ON TRUE
                WHERE r.status IN ('completed', 'succeeded', 'success', 'finished')
                  AND r.research_valid AND r.archived_at IS NOT NULL
                  AND ((c.runtime_flags #> '{_qe_archive_semantic_identity,factor_list}') ?| %s
                       OR c.factor_list ?| %s)
                ORDER BY r.run_id
                """,
                (names, names),
            )
            archived = self._fetch_dicts(cur)
            cur.execute(
                """
                SELECT experiment_id AS record_id,
                       custom_params::jsonb -> '_qe_archive_semantic_identity' AS identity,
                       factor_names::jsonb AS legacy_factors
                FROM qe_experiments
                WHERE status IN ('created', 'pending', 'queued', 'claimed', 'running', 'processing',
                                 'completed', 'succeeded', 'success', 'waiting', 'waiting_capacity')
                  AND ((custom_params::jsonb #> '{_qe_archive_semantic_identity,factor_list}') ?| %s
                       OR factor_names::jsonb ?| %s)
                ORDER BY experiment_id
                """,
                (names, names),
            )
            candidates.extend({**row, "channel": "IN_FLIGHT"} for row in self._fetch_dicts(cur))
            cur.execute(
                """
                SELECT loop_id AS record_id, config_json::jsonb -> '_qe_archive_semantic_identity' AS identity,
                       config_json::jsonb -> 'factor_list' AS legacy_factors
                FROM qe_evolution_loops
                WHERE status IN ('created','pending','queued','claimed','running','processing',
                                 'completed','succeeded','success','waiting','waiting_capacity')
                  AND (config_json::jsonb #> '{_qe_archive_semantic_identity,factor_list}') ?| %s
                ORDER BY loop_id
                """,
                (names,),
            )
            candidates.extend({**row, "channel": "IN_FLIGHT"} for row in self._fetch_dicts(cur))

        for row in archived:
            candidate = {
                "identity": row["identity"], "record_id": row["run_id"], "channel": "WAREHOUSE",
                "legacy_factors": row["legacy_factors"],
            }
            if (
                row["result_fingerprint"]
                and isinstance(row["identity"], Mapping)
                and parse_identity(row["identity"]).experiment_sha256 == identity.experiment_sha256
            ):
                source = RunSourceRecord(
                    row["run_id"], row["source_system"], row["source_type"], row["source_id"], row["source_sub_id"],
                )
                observed = self.get_committed_run_readback(source)
                candidate["readback_verified"] = (
                    observed is not None and committed_readback_sha256(observed) == row["result_fingerprint"]
                )
            candidates.append(candidate)
        return decide_duplicate(identity, candidates)

    def check_manual_sim_duplicate(
        self,
        payload: Mapping[str, Any],
        *,
        config_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Dual-channel manual_offline_sim duplicate check (config_sha256 index + full economic identity).

        CRITICAL (D-05): config_sha256 is ONLY an optional index prefilter; every candidate MUST
        be verified against the full canonical economic identity ``experiment_sha256`` and
        committed readback fingerprint (never hit on config_sha256 alone).
        """
        from .semantic_identity import MANUAL_SIM_IDENTITY_SCHEMA, decide_duplicate, parse_identity
        from .verified_readback import committed_readback_sha256

        identity = parse_identity(payload)
        if identity.missing or payload.get("schema_version") != MANUAL_SIM_IDENTITY_SCHEMA:
            return decide_duplicate(identity, [])

        candidates: list[dict[str, Any]] = []
        with self._connection_provider() as conn, conn.cursor() as cur:
            if config_sha256:
                cur.execute(
                    """
                    SELECT r.run_id, s.source_system, s.source_type, s.source_id, s.source_sub_id,
                           done.result_fingerprint, c.factor_list AS legacy_factors,
                           c.config_sha256,
                           c.runtime_flags -> '_qe_archive_semantic_identity' AS identity
                    FROM qe_archive.run r
                    JOIN qe_archive.run_config c USING (run_id)
                    JOIN qe_archive.run_source s USING (run_id)
                    LEFT JOIN LATERAL (
                        SELECT h.result_fingerprint
                        FROM qe_archive.ingest_history h
                        WHERE h.run_id = r.run_id AND h.ingest_status = 'completed'
                          AND h.stats #>> '{quality,archive_state}' = 'ARCHIVED_VERIFIED'
                          AND h.result_fingerprint IS NOT NULL
                        ORDER BY h.created_at DESC, h.history_id DESC
                        LIMIT 1
                    ) done ON TRUE
                    WHERE r.status IN ('completed', 'succeeded', 'success', 'finished')
                      AND r.research_valid AND r.archived_at IS NOT NULL
                      AND s.source_system = 'manual_offline_sim'
                      AND c.config_capture_complete = TRUE
                      AND c.config_sha256 = %s
                      AND (c.runtime_flags #>> '{_qe_archive_semantic_identity,schema_version}') = %s
                    ORDER BY r.run_id
                    """,
                    (config_sha256, MANUAL_SIM_IDENTITY_SCHEMA),
                )
            else:
                cur.execute(
                    """
                    SELECT r.run_id, s.source_system, s.source_type, s.source_id, s.source_sub_id,
                           done.result_fingerprint, c.factor_list AS legacy_factors,
                           c.config_sha256,
                           c.runtime_flags -> '_qe_archive_semantic_identity' AS identity
                    FROM qe_archive.run r
                    JOIN qe_archive.run_config c USING (run_id)
                    JOIN qe_archive.run_source s USING (run_id)
                    LEFT JOIN LATERAL (
                        SELECT h.result_fingerprint
                        FROM qe_archive.ingest_history h
                        WHERE h.run_id = r.run_id AND h.ingest_status = 'completed'
                          AND h.stats #>> '{quality,archive_state}' = 'ARCHIVED_VERIFIED'
                          AND h.result_fingerprint IS NOT NULL
                        ORDER BY h.created_at DESC, h.history_id DESC
                        LIMIT 1
                    ) done ON TRUE
                    WHERE r.status IN ('completed', 'succeeded', 'success', 'finished')
                      AND r.research_valid AND r.archived_at IS NOT NULL
                      AND s.source_system = 'manual_offline_sim'
                      AND c.config_capture_complete = TRUE
                      AND (c.runtime_flags #>> '{_qe_archive_semantic_identity,schema_version}') = %s
                    ORDER BY r.run_id
                    """,
                    (MANUAL_SIM_IDENTITY_SCHEMA,),
                )
            archived = self._fetch_dicts(cur)

            cur.execute(
                """
                SELECT experiment_id AS record_id,
                       custom_params::jsonb -> '_qe_archive_semantic_identity' AS identity,
                       factor_names::jsonb AS legacy_factors
                FROM qe_experiments
                WHERE status IN ('created', 'pending', 'queued', 'claimed', 'running', 'processing',
                                 'completed', 'succeeded', 'success', 'waiting', 'waiting_capacity')
                  AND (custom_params::jsonb #>> '{_qe_archive_semantic_identity,schema_version}') = %s
                ORDER BY experiment_id
                """,
                (MANUAL_SIM_IDENTITY_SCHEMA,),
            )
            candidates.extend({**row, "channel": "IN_FLIGHT"} for row in self._fetch_dicts(cur))

        for row in archived:
            candidate: dict[str, Any] = {
                "identity": row["identity"],
                "record_id": row["run_id"],
                "channel": "WAREHOUSE",
                "legacy_factors": row["legacy_factors"],
            }
            if (
                row["result_fingerprint"]
                and isinstance(row["identity"], Mapping)
                and parse_identity(row["identity"]).experiment_sha256 == identity.experiment_sha256
            ):
                source = RunSourceRecord(
                    row["run_id"], row["source_system"], row["source_type"], row["source_id"], row["source_sub_id"],
                )
                observed = self.get_committed_run_readback(source)
                candidate["readback_verified"] = (
                    observed is not None and committed_readback_sha256(observed) == row["result_fingerprint"]
                )
            candidates.append(candidate)

        decision = decide_duplicate(identity, candidates)
        decision["source_system"] = "manual_offline_sim"
        decision["identity_protocol"] = MANUAL_SIM_IDENTITY_SCHEMA
        return decision

    @staticmethod
    def terminal_history_id(source: RunSourceRecord) -> str:
        return "qear_hist_" + sha256_json([
            "terminal-v1", source.source_system, source.source_type, source.source_id, source.source_sub_id,
        ])[:24]

    @staticmethod
    def _event_ingest_status(status: str) -> str:
        """Ingest transport uses a smaller enum than the immutable business result."""
        from .asset_lifecycle import FAILURE_STATUSES

        if status in FAILURE_STATUSES:
            return "failed"
        if status in {"completed", "skipped"}:
            return status
        raise ValueError("ARCHIVE_TERMINAL_EVIDENCE_MISMATCH")

    def persist_terminal_event(self, source: RunSourceRecord, payload: Mapping[str, Any]) -> str:
        """Reserve a stable history key, then independently read back the committed original."""
        key = self.terminal_history_id(source)
        digest = sha256_json(payload)
        with self._connection_provider() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO qe_archive.ingest_history
                    (history_id, source_system, source_type, source_id, source_sub_id,
                     trigger_reason, ingest_status, result_fingerprint, stats)
                VALUES (%s,%s,%s,%s,%s,'realtime',%s,%s,%s)
                ON CONFLICT (history_id) DO NOTHING
                """,
                (key, source.source_system, source.source_type, source.source_id, source.source_sub_id,
                 self._event_ingest_status(payload["status"]), digest, self._adapt_value("stats", {"terminal_event": payload})),
            )
        row = self.get_terminal_event(source)
        if not row or row["result_fingerprint"] != digest:
            raise ValueError("ARCHIVE_VERIFIED_RESULT_CONFLICT")
        return key

    def get_terminal_event(self, source: RunSourceRecord) -> dict[str, Any] | None:
        with self._connection_provider() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT history_id, stats->'terminal_event', result_fingerprint, current_database(),
                       statement_timestamp(), ingest_status
                FROM qe_archive.ingest_history
                WHERE history_id=%s AND source_system=%s AND source_type=%s AND source_id=%s
                  AND source_sub_id IS NOT DISTINCT FROM %s AND run_id IS NULL
                """,
                (self.terminal_history_id(source), source.source_system, source.source_type, source.source_id,
                 source.source_sub_id),
            )
            row = cur.fetchone()
        if not row:
            return None
        key, raw, digest, database, observed, status = row
        if (
            not isinstance(raw, Mapping) or sha256_json(raw) != digest
            or self._event_ingest_status(raw.get("status")) != status
        ):
            raise ValueError("ARCHIVE_TERMINAL_EVIDENCE_MISMATCH")
        return {"record_id": key, "database_name": database, "observed_at": observed, "status": raw["status"],
                "task_id": raw["task_id"], "result_fingerprint": digest,
                "raw_payloads": [{"payload_type": "qe_completion_payload", "payload_json": raw},
                                 {"payload_type": "qe_metrics_payload", "payload_json": raw["metrics"]}]}

    def get_verified_readback_sha256(self, run_id: str) -> str | None:
        with self._connection_provider() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT result_fingerprint
                FROM qe_archive.ingest_history
                WHERE run_id = %s AND ingest_status = 'completed'
                  AND stats #>> '{quality,archive_state}' = 'ARCHIVED_VERIFIED'
                  AND result_fingerprint IS NOT NULL
                ORDER BY created_at DESC, history_id DESC
                LIMIT 1
                """,
                (run_id,),
            )
            row = cur.fetchone()
        return row[0] if row else None

    def get_committed_run_readback(self, source: RunSourceRecord) -> dict[str, Any] | None:
        """Read identity and result rows in one consistent statement after the writer commits."""

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT r.logical_experiment_id, r.status, r.research_valid, r.archived_at,
                           r.task_id, s.metadata AS source_metadata, current_database() AS database_name,
                           statement_timestamp() AS observed_at, r.factor_count,
                           c.config_capture_complete, c.config_sha256,
                           c.canonical_config, c.factor_list,
                           ARRAY(SELECT jsonb_build_object(
                               'metric_key', m.metric_key, 'metric_scope', m.metric_scope,
                               'period_start', m.period_start, 'period_end', m.period_end,
                               'horizon', m.horizon, 'freq', m.freq,
                               'value_num', m.value_num, 'value_text', m.value_text,
                               'value_json', m.value_json)
                               FROM qe_archive.run_metric m WHERE m.run_id = r.run_id
                           ) AS metrics,
                           ARRAY(SELECT jsonb_build_object(
                               'payload_type', p.payload_type, 'payload_sha256', p.payload_sha256,
                               'payload_json', p.payload_json, 'payload_text', p.payload_text)
                               FROM qe_archive.raw_payload p WHERE p.run_id = r.run_id
                               AND p.source_system = s.source_system AND p.source_id = s.source_id
                               AND p.payload_type IN ('qe_completion_payload', 'qe_metrics_payload',
                                                      'qe_enhanced_metrics_payload')
                           ) AS raw_payloads
                    FROM qe_archive.run r
                    JOIN qe_archive.run_config c USING (run_id)
                    JOIN qe_archive.run_source s USING (run_id)
                    WHERE r.run_id = %s AND s.source_system = %s AND s.source_type = %s
                      AND s.source_id = %s AND s.source_sub_id IS NOT DISTINCT FROM %s
                    """,
                    (source.run_id, source.source_system, source.source_type, source.source_id, source.source_sub_id),
                )
                rows = self._fetch_dicts(cur)
        return rows[0] if len(rows) == 1 else None

    def get_run_quality_summary(self, run_id: str) -> dict[str, Any]:
        """Return row-count based completeness checks for one archived run."""

        count_tables = {
            "source_count": "run_source",
            "data_context_count": "run_data_context",
            "account_summary_count": "run_account_summary",
            "metric_count": "run_metric",
            "curve_count": "run_curve",
            "factor_count_rows": "run_factor",
            "symbol_summary_count": "run_symbol_summary",
            "trade_count": "run_trade",
            "execution_event_count": "run_execution_event",
            "artifact_count": "run_artifact",
            "raw_payload_count": "raw_payload",
            "priority_score_count": "run_priority_score",
        }
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT run_id, source_system, run_type, status, research_valid,
                           invalid_reason, freq, label_horizon, factor_count,
                           completed_at, archived_at
                    FROM qe_archive.run
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                run_row = cur.fetchone()
                if not run_row:
                    return {"run_id": run_id, "exists": False}
                run_columns = [desc[0] for desc in cur.description or []]
                run_detail = dict(zip(run_columns, run_row))

                cur.execute(
                    """
                    SELECT config_capture_complete, jsonb_array_length(missing_config_items)
                    FROM qe_archive.run_config
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                config_row = cur.fetchone()

                cur.execute(
                    """
                    SELECT reproducibility_level, verification_status, jsonb_array_length(missing_items)
                    FROM qe_archive.run_reproducibility_manifest
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                manifest_row = cur.fetchone()

                counts: dict[str, int] = {}
                for key, table in count_tables.items():
                    cur.execute(f"SELECT COUNT(*) FROM qe_archive.{table} WHERE run_id = %s", (run_id,))
                    counts[key] = int(cur.fetchone()[0])

        return {
            "run_id": run_id,
            "exists": True,
            **run_detail,
            "config_capture_complete": config_row[0] if config_row else None,
            "missing_config_item_count": int(config_row[1]) if config_row else None,
            "reproducibility_level": manifest_row[0] if manifest_row else None,
            "manifest_verification_status": manifest_row[1] if manifest_row else None,
            "manifest_missing_item_count": int(manifest_row[2]) if manifest_row else None,
            **counts,
        }

    def query_factor_usage(self, *, limit: int = 50, min_runs: int = 1) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        min_runs = max(1, int(min_runs or 1))
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        f.factor_name,
                        COUNT(DISTINCT f.run_id) AS run_count,
                        MAX(r.completed_at) AS latest_completed_at,
                        AVG(r.score_total) AS avg_score_total,
                        SUM(CASE WHEN r.research_valid THEN 1 ELSE 0 END) AS research_valid_count
                    FROM qe_archive.run_factor f
                    JOIN qe_archive.run r ON r.run_id = f.run_id
                    GROUP BY f.factor_name
                    HAVING COUNT(DISTINCT f.run_id) >= %s
                    ORDER BY run_count DESC, avg_score_total DESC NULLS LAST
                    LIMIT %s
                    """,
                    (min_runs, limit),
                )
                return self._fetch_dicts(cur)

    def query_factor_importance(
        self,
        *,
        run_id: str | None = None,
        task_id: str | None = None,
        loop_index: int | None = None,
        factor_name: str | None = None,
        method: str | None = None,
        limit: int = 50,
        order: str = "desc",
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        direction = "ASC" if str(order or "").lower() == "asc" else "DESC"
        filters: list[str] = []
        params: list[Any] = []
        if run_id:
            filters.append("i.run_id = %s")
            params.append(run_id)
        if task_id:
            filters.append("r.task_id = %s")
            params.append(task_id)
        if loop_index is not None:
            filters.append("r.loop_index = %s")
            params.append(int(loop_index))
        if factor_name:
            filters.append("i.factor_name = %s")
            params.append(factor_name)
        if method:
            filters.append("i.method = %s")
            params.append(method)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        i.run_id,
                        r.task_id,
                        r.loop_index,
                        r.experiment_id,
                        r.logical_experiment_id,
                        r.model_family AS run_model_family,
                        r.model_type AS run_model_type,
                        r.factor_set_hash AS run_factor_set_hash,
                        r.factor_count,
                        r.freq,
                        r.label_horizon,
                        r.score_total,
                        r.research_valid,
                        r.invalid_reason,
                        r.completed_at,
                        s.source_system,
                        s.source_type,
                        s.source_id,
                        s.source_sub_id,
                        s.mlflow_artifact_uri,
                        c.config_sha256,
                        c.factor_set_hash AS config_factor_set_hash,
                        c.model_params,
                        c.strategy_config,
                        c.data_split,
                        c.execution_config,
                        c.runtime_flags,
                        repro.random_seed,
                        (repro.manifest_json ->> 'seed_policy') AS seed_policy,
                        repro.reproducibility_level,
                        repro.verification_status,
                        repro.deterministic_flags,
                        repro.package_versions,
                        repro.artifact_manifest_sha256,
                        dc.train_start,
                        dc.train_end,
                        dc.valid_start,
                        dc.valid_end,
                        dc.test_start,
                        dc.test_end,
                        dc.backtest_start,
                        dc.backtest_end,
                        acc.cagr,
                        acc.total_return,
                        acc.max_drawdown,
                        acc.sharpe,
                        acc.avg_cash_ratio,
                        acc.final_cash_ratio,
                        i.factor_name,
                        i.feature_name,
                        i.feature_index,
                        i.model_family,
                        i.model_type,
                        i.method,
                        i.split_name,
                        i.importance_value,
                        i.normalized_value,
                        i.weight_pct,
                        i.signed_value,
                        i.rank_in_run,
                        i.reliability,
                        i.metadata,
                        i.created_at
                    FROM qe_archive.run_factor_importance i
                    JOIN qe_archive.run r ON r.run_id = i.run_id
                    LEFT JOIN qe_archive.run_config c ON c.run_id = i.run_id
                    LEFT JOIN qe_archive.run_reproducibility_manifest repro ON repro.run_id = i.run_id
                    LEFT JOIN qe_archive.run_account_summary acc ON acc.run_id = i.run_id
                    LEFT JOIN qe_archive.run_data_context dc ON dc.run_id = i.run_id AND dc.context_type = 'primary'
                    LEFT JOIN qe_archive.run_source s ON s.run_id = i.run_id
                    {where_sql}
                    ORDER BY i.normalized_value {direction} NULLS LAST,
                             i.importance_value {direction},
                             i.created_at DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_factor_importance_stability(
        self,
        *,
        factor_name: str | None = None,
        method: str | None = None,
        min_runs: int = 2,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        min_runs = max(1, int(min_runs or 2))
        filters: list[str] = []
        params: list[Any] = []
        if factor_name:
            filters.append("i.factor_name = %s")
            params.append(factor_name)
        if method:
            filters.append("i.method = %s")
            params.append(method)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.extend([min_runs, limit])
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        i.factor_name,
                        i.method,
                        COUNT(DISTINCT i.run_id) AS run_count,
                        COUNT(DISTINCT repro.random_seed) FILTER (WHERE repro.random_seed IS NOT NULL) AS distinct_seed_count,
                        ARRAY_AGG(DISTINCT repro.random_seed) FILTER (WHERE repro.random_seed IS NOT NULL) AS random_seeds,
                        ARRAY_AGG(DISTINCT repro.reproducibility_level) FILTER (WHERE repro.reproducibility_level IS NOT NULL) AS reproducibility_levels,
                        ARRAY_AGG(DISTINCT repro.verification_status) FILTER (WHERE repro.verification_status IS NOT NULL) AS verification_statuses,
                        SUM(CASE WHEN lower(COALESCE(c.runtime_flags ->> 'enable_sector_hmm', 'false')) IN ('1','true','yes','on') THEN 1 ELSE 0 END) AS hmm_enabled_run_count,
                        SUM(CASE WHEN lower(COALESCE(c.runtime_flags ->> 'enable_sector_hmm', 'false')) NOT IN ('1','true','yes','on') THEN 1 ELSE 0 END) AS no_hmm_run_count,
                        AVG(i.normalized_value) AS avg_normalized_value,
                        AVG(i.weight_pct) AS avg_weight_pct,
                        STDDEV_POP(i.normalized_value) AS std_normalized_value,
                        MIN(i.normalized_value) AS min_normalized_value,
                        MAX(i.normalized_value) AS max_normalized_value,
                        AVG(i.rank_in_run) AS avg_rank,
                        MIN(i.rank_in_run) AS best_rank,
                        AVG(acc.cagr) AS avg_cagr,
                        AVG(acc.total_return) AS avg_total_return,
                        AVG(acc.max_drawdown) AS avg_max_drawdown,
                        AVG(acc.sharpe) AS avg_sharpe,
                        AVG(acc.avg_cash_ratio) AS avg_cash_ratio,
                        AVG(acc.final_cash_ratio) AS avg_final_cash_ratio,
                        MAX(r.completed_at) AS latest_completed_at
                    FROM qe_archive.run_factor_importance i
                    JOIN qe_archive.run r ON r.run_id = i.run_id
                    LEFT JOIN qe_archive.run_config c ON c.run_id = i.run_id
                    LEFT JOIN qe_archive.run_reproducibility_manifest repro ON repro.run_id = i.run_id
                    LEFT JOIN qe_archive.run_account_summary acc ON acc.run_id = i.run_id
                    LEFT JOIN qe_archive.run_data_context dc ON dc.run_id = i.run_id AND dc.context_type = 'primary'
                    LEFT JOIN qe_archive.run_source s ON s.run_id = i.run_id
                    {where_sql}
                    GROUP BY i.factor_name, i.method
                    HAVING COUNT(DISTINCT i.run_id) >= %s
                    ORDER BY avg_normalized_value DESC NULLS LAST, run_count DESC
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_model_trials(self, *, model_type: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        params: list[Any] = []
        where_sql = ""
        if model_type:
            where_sql = "WHERE r.model_type = %s OR t.model_type = %s"
            params.extend([model_type, model_type])
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        r.run_id,
                        r.task_id,
                        r.loop_index,
                        r.experiment_id,
                        COALESCE(t.model_type, r.model_type) AS model_type,
                        t.trial_id,
                        t.params,
                        t.objective_name,
                        t.objective_value,
                        r.score_total,
                        r.research_valid,
                        r.completed_at
                    FROM qe_archive.run r
                    LEFT JOIN qe_archive.run_model_trial t ON t.run_id = r.run_id
                    {where_sql}
                    ORDER BY r.completed_at DESC NULLS LAST, r.archived_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_seed_trials(self, *, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        r.run_id,
                        r.task_id,
                        r.loop_index,
                        r.experiment_id,
                        repro.random_seed,
                        r.model_type,
                        r.score_total,
                        r.research_valid,
                        r.completed_at
                    FROM qe_archive.run r
                    JOIN qe_archive.run_reproducibility_manifest repro ON repro.run_id = r.run_id
                    WHERE repro.random_seed IS NOT NULL
                    ORDER BY r.completed_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    (limit,),
                )
                return self._fetch_dicts(cur)

    def query_hyperparam_history(
        self,
        *,
        model_type: str | None = None,
        param_key: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit or 50), 500))
        params: list[Any] = []
        filters: list[str] = []
        if model_type:
            filters.append("r.model_type = %s")
            params.append(model_type)
        if param_key:
            filters.append("(c.model_params ? %s OR t.params ? %s)")
            params.extend([param_key, param_key])
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT
                        r.run_id,
                        r.task_id,
                        r.loop_index,
                        r.experiment_id,
                        r.model_type,
                        c.model_params,
                        t.params AS trial_params,
                        t.objective_name,
                        t.objective_value,
                        r.score_total,
                        r.completed_at
                    FROM qe_archive.run r
                    LEFT JOIN qe_archive.run_config c ON c.run_id = r.run_id
                    LEFT JOIN qe_archive.run_model_trial t ON t.run_id = r.run_id
                    {where_sql}
                    ORDER BY r.completed_at DESC NULLS LAST, r.archived_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def get_analytics_view_status(self) -> list[dict[str, Any]]:
        """Return compact availability and row-count metadata for analytics views."""

        view_names = [definition["view_name"] for definition in QE_ARCHIVE_ANALYTICS_VIEW_DEFS.values()]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_name
                    FROM information_schema.views
                    WHERE table_schema = 'qe_archive'
                      AND table_name = ANY(%s)
                    """,
                    (view_names,),
                )
                existing = {str(row[0]) for row in cur.fetchall()}
                result: list[dict[str, Any]] = []
                for logical_name, definition in QE_ARCHIVE_ANALYTICS_VIEW_DEFS.items():
                    view_name = definition["view_name"]
                    item: dict[str, Any] = {
                        "logical_name": logical_name,
                        "view_name": view_name,
                        "available": view_name in existing,
                        "purpose": definition["purpose"],
                        "grain": definition["grain"],
                    }
                    if view_name in existing:
                        cur.execute(f"SELECT COUNT(*) FROM qe_archive.{view_name}")
                        item["row_count"] = int(cur.fetchone()[0])
                    result.append(item)
        return result

    def query_run_leaderboard(
        self,
        *,
        model_type: str | None = None,
        min_icir: float | None = None,
        min_ir: float | None = None,
        limit: int = 20,
        order_by: str = "calmar",
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters: list[str] = []
        params: list[Any] = []
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        if min_icir is not None:
            filters.append("icir >= %s")
            params.append(float(min_icir))
        if min_ir is not None:
            filters.append("information_ratio >= %s")
            params.append(float(min_ir))
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        order_sql = _order_by_clause_with_direction(
            order_by,
            {
                "cagr",
                "sharpe",
                "information_ratio",
                "icir",
                "rank_icir",
                "completed_at",
                "score_total",
                "calmar",
                "max_drawdown",
                "topk_return_20",
                "topk_hit_rate_20",
                "within_portfolio_rankic",
            },
            "calmar",
        )
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT run_id, task_id, loop_index, experiment_id, model_type,
                           factor_count, label_horizon, ic, icir, rank_ic, rank_icir,
                           cagr, sharpe, information_ratio, max_drawdown, calmar,
                           random_seed, reproducibility_level, verification_status,
                           score_total, completed_at,
                           topk_return_20, topk_return_50, topk_hit_rate_20,
                           topk_hit_rate_50, topk_decay, within_portfolio_rankic,
                           topk_dispersion_20, topk_dispersion_50,
                           topk_quality_status, topk_source, topk_date_count,
                           topk_joined_observation_count
                    FROM qe_archive.v_run_leaderboard
                    {where_sql}
                    ORDER BY {order_sql}
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_topk_quality(
        self,
        *,
        run_id: str | None = None,
        task_id: str | None = None,
        k: int | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters: list[str] = []
        params: list[Any] = []
        if run_id:
            filters.append("run_id = %s")
            params.append(run_id)
        if task_id:
            filters.append("task_id = %s")
            params.append(task_id)
        if k is not None and int(k) not in {20, 50}:
            raise ValueError("k must be one of 20 or 50")
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT run_id, task_id, loop_index, experiment_id, model_type,
                           factor_set_hash, label_horizon, completed_at,
                           topk_return_20, topk_return_50, topk_hit_rate_20,
                           topk_hit_rate_50, topk_decay, within_portfolio_rankic,
                           topk_dispersion_20, topk_dispersion_50,
                           topk_date_count, topk_joined_observation_count,
                           topk_pred_observation_count, topk_label_observation_count,
                           topk_rankic_date_count, topk_observation_count_20,
                           topk_observation_count_50, topk_quality_status,
                           topk_source, topk_error, topk_label_source,
                           topk_rank_direction,
                           CASE WHEN %s = 20 THEN topk_return_20
                                WHEN %s = 50 THEN topk_return_50 END AS selected_topk_return,
                           CASE WHEN %s = 20 THEN topk_hit_rate_20
                                WHEN %s = 50 THEN topk_hit_rate_50 END AS selected_topk_hit_rate,
                           CASE WHEN %s = 20 THEN topk_dispersion_20
                                WHEN %s = 50 THEN topk_dispersion_50 END AS selected_topk_dispersion
                    FROM qe_archive.v_topk_quality
                    {where_sql}
                    ORDER BY completed_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    [k, k, k, k, k, k, *params],
                )
                return self._fetch_dicts(cur)

    def query_seed_robustness(
        self,
        *,
        model_type: str | None = None,
        min_seed_count: int = 2,
        stable_only: bool = False,
        limit: int = 20,
        order_by: str = "cagr_mean",
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters = ["distinct_seed_count >= %s"]
        params: list[Any] = [max(1, int(min_seed_count or 2))]
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        if stable_only:
            filters.append("is_return_stable = TRUE")
        order_sql = _order_by_clause_with_direction(
            order_by,
            {
                "cagr_mean",
                "sharpe_mean",
                "ir_mean",
                "icir_mean",
                "rank_icir_mean",
                "latest_completed_at",
                "calmar_mean",
                "max_drawdown_mean",
                "cagr_cv",
                "topk_return_20_mean",
                "topk_hit_rate_20_mean",
                "within_portfolio_rankic_mean",
            },
            "cagr_mean",
            ascending={"cagr_cv"},
        )
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT factor_set_hash, model_type, label_horizon, undertrain_mode,
                           topk, run_count, distinct_seed_count, random_seeds,
                            cagr_mean, cagr_std, cagr_cv, cagr_worst, cagr_best,
                            sharpe_mean, ir_mean, ir_worst, max_drawdown_mean,
                            icir_mean, icir_std, rank_icir_mean,
                            is_return_stable, latest_completed_at, calmar, calmar_mean,
                            topk_return_20_mean, topk_return_20_std, topk_return_20_cv,
                            topk_return_20_sample_count, topk_return_50_mean,
                            topk_hit_rate_20_mean, topk_hit_rate_50_mean, topk_decay_mean,
                            within_portfolio_rankic_mean, topk_dispersion_20_mean,
                            topk_dispersion_50_mean, topk_metric_run_count, topk_ok_run_count
                    FROM qe_archive.v_seed_robustness
                    WHERE {' AND '.join(filters)}
                    ORDER BY {order_sql}
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_factor_performance(
        self,
        *,
        factor_name: str | None = None,
        min_runs: int = 1,
        limit: int = 20,
        order_by: str = "best_cagr",
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters = ["run_count >= %s"]
        params: list[Any] = [max(1, int(min_runs or 1))]
        if factor_name:
            filters.append("factor_name = %s")
            params.append(factor_name)
        order_sql = _order_by_clause(
            order_by,
            {"best_cagr", "avg_cagr", "best_sharpe", "avg_sharpe", "best_icir", "avg_icir", "run_count", "latest_used_at"},
            "best_cagr",
        )
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT factor_name, is_alpha158, run_count, best_cagr, avg_cagr,
                           best_sharpe, avg_sharpe, best_icir, avg_icir, latest_used_at
                    FROM qe_archive.v_factor_performance
                    WHERE {' AND '.join(filters)}
                    ORDER BY {order_sql}
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_model_hyperparam_seed_perf(
        self,
        *,
        model_type: str | None = None,
        hyperparam_hash: str | None = None,
        limit: int = 20,
        order_by: str = "cagr",
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters: list[str] = []
        params: list[Any] = []
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        if hyperparam_hash:
            filters.append("hyperparam_hash = %s")
            params.append(hyperparam_hash)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        order_sql = _order_by_clause(
            order_by,
            {"cagr", "sharpe", "information_ratio", "icir", "objective_value", "completed_at"},
            "cagr",
        )
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT model_type, model_family, hyperparam_hash, label_horizon,
                           random_seed, objective_name, objective_value, ic, icir,
                           cagr, sharpe, information_ratio, max_drawdown,
                           run_id, task_id, loop_index, completed_at
                    FROM qe_archive.v_model_hyperparam_seed_perf
                    {where_sql}
                    ORDER BY {order_sql}
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_overfit_flags(
        self,
        *,
        suspicious_only: bool = True,
        model_type: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters: list[str] = []
        params: list[Any] = []
        if suspicious_only:
            filters.append("is_suspicious = TRUE")
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT run_id, task_id, loop_index, model_type, label_horizon,
                           random_seed, cagr, information_ratio, icir,
                           training_failed, convergence_ratio, overfit_ratio,
                           flag_return_without_signal, flag_undertrained_highret,
                           flag_seed_outlier, is_suspicious
                    FROM qe_archive.v_overfit_flags
                    {where_sql}
                    ORDER BY is_suspicious DESC, cagr DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_promotion_candidates(
        self,
        *,
        model_type: str | None = None,
        min_seed_count: int = 5,
        limit: int = 20,
        order_by: str = "calmar",
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit)
        filters = ["distinct_seed_count >= %s"]
        params: list[Any] = [max(1, int(min_seed_count or 5))]
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        order_sql = _order_by_clause_with_direction(
            order_by,
            {
                "cagr_mean",
                "sharpe_mean",
                "ir_mean",
                "icir_mean",
                "rank_icir_mean",
                "latest_completed_at",
                "calmar",
                "calmar_mean",
                "max_drawdown_mean",
                "cagr_cv",
                "topk_return_20_mean",
                "topk_hit_rate_20_mean",
                "within_portfolio_rankic_mean",
            },
            "calmar",
            ascending={"cagr_cv"},
        )
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT factor_set_hash, model_type, label_horizon, undertrain_mode,
                           topk, run_count, distinct_seed_count, random_seeds,
                            cagr_mean, cagr_std, cagr_cv, cagr_worst, cagr_best,
                            sharpe_mean, ir_mean, ir_worst, max_drawdown_mean,
                            icir_mean, rank_icir_mean, is_return_stable,
                            latest_completed_at, passes_gate, calmar, calmar_mean,
                            cagr_gate_passes, max_drawdown_gate_passes,
                            cagr_cv_gate_passes, overfit_gate_passes,
                            cagr_gate_threshold, max_drawdown_gate_threshold,
                            cagr_cv_gate_threshold, topk_return_20_mean,
                            topk_return_20_std, topk_return_20_cv,
                            topk_return_20_sample_count, topk_return_50_mean,
                            topk_hit_rate_20_mean, topk_hit_rate_50_mean,
                            topk_decay_mean, within_portfolio_rankic_mean,
                            topk_dispersion_20_mean, topk_dispersion_50_mean,
                            topk_metric_run_count, topk_ok_run_count,
                            topk_return_20_present, topk_soft_gate_status
                    FROM qe_archive.v_promotion_candidates
                    WHERE {' AND '.join(filters)}
                    ORDER BY {order_sql}
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def query_evolution_lineage(
        self,
        *,
        task_id: str | None = None,
        experiment_id: str | None = None,
        model_type: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        limit = _clamped_limit(limit, default=50, maximum=200)
        filters: list[str] = []
        params: list[Any] = []
        if task_id:
            filters.append("task_id = %s")
            params.append(task_id)
        if experiment_id:
            filters.append("experiment_id = %s")
            params.append(experiment_id)
        if model_type:
            filters.append("model_type = %s")
            params.append(model_type)
        where_sql = f"WHERE {' AND '.join(filters)}" if filters else ""
        params.append(limit)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT task_id, loop_index, experiment_id, run_id, model_type,
                           label_horizon, factor_count, ic, icir, cagr, sharpe,
                           information_ratio, max_drawdown, random_seed, completed_at
                    FROM qe_archive.v_evolution_lineage
                    {where_sql}
                    ORDER BY task_id, loop_index, completed_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
                return self._fetch_dicts(cur)

    def upsert_metric_batch(
        self,
        metrics: Sequence[MetricRecord | Mapping[str, Any]],
        *,
        replace_existing: bool = True,
    ) -> int:
        records = [self._prepare_record(metric, METRIC_COLUMNS) for metric in metrics]
        if not records:
            return 0
        for record in records:
            self._require(record, ("run_id", "metric_key"))

        rows = [
            tuple(self._adapt_value(col, record.get(col)) for col in METRIC_COLUMNS)
            for record in records
        ]
        insert_sql = f"""
            INSERT INTO qe_archive.run_metric ({", ".join(METRIC_COLUMNS)})
            VALUES %s
        """

        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                if replace_existing:
                    self._delete_existing_metrics(cur, records)
                execute_values(cur, insert_sql, rows, page_size=1000)
        return len(records)

    def archive_multi_alpha_bundle(
        self,
        *,
        run_header: Mapping[str, Any],
        archive_run: Mapping[str, Any],
        run_source: Mapping[str, Any],
        legs: Sequence[Mapping[str, Any]],
        leg_sources: Sequence[Mapping[str, Any]],
        schemes: Sequence[Mapping[str, Any]],
        loo: Sequence[Mapping[str, Any]],
        recovery_children: Sequence[Mapping[str, Any]] = (),
        recovery_attempts: Sequence[Mapping[str, Any]] = (),
    ) -> dict[str, Any]:
        """Idempotently write all Phase A macb archive rows in one transaction."""

        run_record = self._prepare_record(archive_run, RUN_COLUMNS, defaults={"attempt_no": 1, "is_latest_attempt": True})
        self._require(run_record, RUN_REQUIRED)
        macb_run = self._prepare_record(run_header, MULTI_ALPHA_RUN_COLUMNS)
        self._require(macb_run, ("run_id", "roster_hash", "oos_start", "oos_end", "normalize_method", "status"))
        source_record = self._prepare_record(run_source, RUN_SOURCE_COLUMNS)
        self._require(source_record, ("run_id", "source_system", "source_type", "source_id"))
        leg_records = [self._prepare_record(row, MULTI_ALPHA_LEG_COLUMNS) for row in legs]
        source_records = [self._prepare_record(row, MULTI_ALPHA_LEG_SOURCE_COLUMNS) for row in leg_sources]
        scheme_records = [self._prepare_record(row, MULTI_ALPHA_SCHEME_COLUMNS) for row in schemes]
        loo_records = [self._prepare_record(row, MULTI_ALPHA_LOO_COLUMNS) for row in loo]
        recovery_child_records = [
            self._prepare_record(row, MULTI_ALPHA_RECOVERY_CHILD_COLUMNS)
            for row in recovery_children
        ]
        recovery_attempt_records = [
            self._prepare_record(row, MULTI_ALPHA_RECOVERY_ATTEMPT_COLUMNS)
            for row in recovery_attempts
        ]
        for record in leg_records:
            self._require(record, ("run_id", "leg_id", "leg_order"))
        for record in source_records:
            self._require(record, ("run_id", "leg_id", "source_seq", "seed_ref", "seed_ref_kind", "resolve_method"))
        for record in scheme_records:
            self._require(record, ("run_id", "weighting_scheme", "scheme_algorithm"))
        for record in loo_records:
            self._require(record, ("run_id", "weighting_scheme", "dropped_leg_id"))
        for record in recovery_child_records:
            self._require(
                record,
                (
                    "run_id",
                    "child_id",
                    "child_key",
                    "child_kind",
                    "status",
                    "execution_disposition",
                    "input_manifest_hash",
                ),
            )
        for record in recovery_attempt_records:
            self._require(
                record,
                ("run_id", "child_id", "attempt_id", "attempt_no", "retry_mode", "execution_kind", "status"),
            )

        with self._transaction_connection() as conn:
            with conn.cursor() as cur:
                self._execute_upsert_run(cur, run_record)
                self._execute_upsert_run_source(cur, source_record)
                self._execute_upsert_single(
                    cur,
                    table_name="qe_archive.multi_alpha_run",
                    columns=MULTI_ALPHA_RUN_COLUMNS,
                    record=macb_run,
                    conflict_target="run_id",
                )
                run_id = str(macb_run["run_id"])
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_leg",
                    columns=MULTI_ALPHA_LEG_COLUMNS,
                    records=leg_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_leg WHERE run_id = %s",
                    delete_params=(run_id,),
                )
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_leg_source",
                    columns=MULTI_ALPHA_LEG_SOURCE_COLUMNS,
                    records=source_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_leg_source WHERE run_id = %s",
                    delete_params=(run_id,),
                )
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_scheme",
                    columns=MULTI_ALPHA_SCHEME_COLUMNS,
                    records=scheme_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_scheme WHERE run_id = %s",
                    delete_params=(run_id,),
                )
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_loo",
                    columns=MULTI_ALPHA_LOO_COLUMNS,
                    records=loo_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_loo WHERE run_id = %s",
                    delete_params=(run_id,),
                )
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_recovery_child",
                    columns=MULTI_ALPHA_RECOVERY_CHILD_COLUMNS,
                    records=recovery_child_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_recovery_child WHERE run_id = %s",
                    delete_params=(run_id,),
                )
                self._execute_replace_rows(
                    cur,
                    table_name="qe_archive.multi_alpha_recovery_attempt",
                    columns=MULTI_ALPHA_RECOVERY_ATTEMPT_COLUMNS,
                    records=recovery_attempt_records,
                    delete_sql="DELETE FROM qe_archive.multi_alpha_recovery_attempt WHERE run_id = %s",
                    delete_params=(run_id,),
                )
        return {
            "run_id": str(macb_run["run_id"]),
            "run_rows": 1,
            "leg_rows": len(leg_records),
            "leg_source_rows": len(source_records),
            "scheme_rows": len(scheme_records),
            "loo_rows": len(loo_records),
            "recovery_child_rows": len(recovery_child_records),
            "recovery_attempt_rows": len(recovery_attempt_records),
        }

    def _transaction_connection(self) -> Any:
        try:
            return self._connection_provider(autocommit=False, manage_transaction=True)
        except TypeError:
            return self._connection_provider()

    def replace_run_curves(self, run_id: str, curves: Sequence[CurveRecord | Mapping[str, Any]]) -> int:
        records = [self._prepare_record(curve, CURVE_COLUMNS) for curve in curves]
        if not records:
            return 0
        for record in records:
            record["run_id"] = run_id
            self._require(record, ("run_id", "curve_key"))

        rows = [
            tuple(self._adapt_value(col, record.get(col)) for col in CURVE_COLUMNS)
            for record in records
        ]
        sql = f"""
            INSERT INTO qe_archive.run_curve ({", ".join(CURVE_COLUMNS)})
            VALUES %s
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_curve WHERE run_id = %s", (run_id,))
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def replace_run_factors(self, run_id: str, factors: Sequence[RunFactorRecord | Mapping[str, Any]]) -> int:
        records = [self._prepare_record(factor, FACTOR_COLUMNS) for factor in factors]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_factor WHERE run_id = %s", (run_id,))
                if not records:
                    return 0
                for record in records:
                    record["run_id"] = run_id
                    self._require(record, ("run_id", "factor_name"))
                rows = [
                    tuple(self._adapt_value(col, record.get(col)) for col in FACTOR_COLUMNS)
                    for record in records
                ]
                # ALGO-COMPLEXITY-001: ingestion writes one run at a time and
                # uses execute_values paging, so batch size is bounded by the
                # source run's extracted factor list rather than full market data.
                sql = f"""
                    INSERT INTO qe_archive.run_factor ({", ".join(FACTOR_COLUMNS)})
                    VALUES %s
                """
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def replace_run_factor_importance(
        self,
        run_id: str,
        importances: Sequence[RunFactorImportanceRecord | Mapping[str, Any]],
    ) -> int:
        records = [self._prepare_record(item, FACTOR_IMPORTANCE_COLUMNS) for item in importances]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_factor_importance WHERE run_id = %s", (run_id,))
                if not records:
                    return 0
                for record in records:
                    record["run_id"] = run_id
                    self._require(record, ("run_id", "factor_name", "method", "importance_value"))
                    record.setdefault("reliability", "unknown")
                    record.setdefault("metadata", {})
                rows = [
                    tuple(self._adapt_value(col, record.get(col)) for col in FACTOR_IMPORTANCE_COLUMNS)
                    for record in records
                ]
                sql = f"""
                    INSERT INTO qe_archive.run_factor_importance ({", ".join(FACTOR_IMPORTANCE_COLUMNS)})
                    VALUES %s
                """
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def replace_run_symbol_summaries(
        self,
        run_id: str,
        summaries: Sequence[SymbolSummaryRecord | Mapping[str, Any]],
    ) -> int:
        records = [self._prepare_record(summary, SYMBOL_SUMMARY_COLUMNS) for summary in summaries]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_symbol_summary WHERE run_id = %s", (run_id,))
                if not records:
                    return 0
                for record in records:
                    record["run_id"] = run_id
                    self._require(record, ("run_id", "symbol", "source_list"))
                rows = [
                    tuple(self._adapt_value(col, record.get(col)) for col in SYMBOL_SUMMARY_COLUMNS)
                    for record in records
                ]
                sql = f"""
                    INSERT INTO qe_archive.run_symbol_summary ({", ".join(SYMBOL_SUMMARY_COLUMNS)})
                    VALUES %s
                    ON CONFLICT (run_id, source_list, symbol) DO UPDATE SET
                        profit = EXCLUDED.profit,
                        profit_pct = EXCLUDED.profit_pct,
                        avg_cost = EXCLUDED.avg_cost,
                        last_price = EXCLUDED.last_price,
                        holding_days = EXCLUDED.holding_days,
                        first_date = EXCLUDED.first_date,
                        last_date = EXCLUDED.last_date,
                        rank_in_list = EXCLUDED.rank_in_list,
                        metadata = EXCLUDED.metadata
                """
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def replace_run_trades(self, run_id: str, trades: Sequence[TradeRecord | Mapping[str, Any]]) -> int:
        records = [self._prepare_record(trade, TRADE_COLUMNS) for trade in trades]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_trade WHERE run_id = %s", (run_id,))
                if not records:
                    return 0
                for record in records:
                    record["run_id"] = run_id
                    self._require(record, ("run_id", "symbol"))
                rows = [
                    tuple(self._adapt_value(col, record.get(col)) for col in TRADE_COLUMNS)
                    for record in records
                ]
                sql = f"""
                    INSERT INTO qe_archive.run_trade ({", ".join(TRADE_COLUMNS)})
                    VALUES %s
                """
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def replace_run_execution_events(
        self,
        run_id: str,
        events: Sequence[ExecutionEventRecord | Mapping[str, Any]],
    ) -> int:
        records = [self._prepare_record(event, EXECUTION_EVENT_COLUMNS) for event in events]
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM qe_archive.run_execution_event WHERE run_id = %s", (run_id,))
                if not records:
                    return 0
                for record in records:
                    record["run_id"] = run_id
                    self._require(record, ("run_id", "event_ts", "event_type", "severity"))
                rows = [
                    tuple(self._adapt_value(col, record.get(col)) for col in EXECUTION_EVENT_COLUMNS)
                    for record in records
                ]
                sql = f"""
                    INSERT INTO qe_archive.run_execution_event ({", ".join(EXECUTION_EVENT_COLUMNS)})
                    VALUES %s
                """
                execute_values(cur, sql, rows, page_size=1000)
        return len(records)

    def upsert_artifact_manifest(
        self,
        run_id: str,
        artifacts: Sequence[Mapping[str, Any]],
        *,
        replace_existing: bool = True,
    ) -> int:
        if not artifacts:
            return 0

        columns = (
            "run_id",
            "artifact_type",
            "artifact_name",
            "storage_tier",
            "artifact_uri",
            "local_rel_path",
            "source_system",
            "source_uri",
            "source_node_id",
            "sha256",
            "size_bytes",
            "content_type",
            "compression",
            "collected_status",
            "collected_at",
            "parser_status",
            "parser_error",
            "metadata",
        )
        records = []
        for artifact in artifacts:
            record = dict(artifact)
            record["run_id"] = run_id
            record.setdefault("storage_tier", "local_hot")
            record.setdefault("collected_status", "pending")
            record.setdefault("parser_status", "not_required")
            record.setdefault("metadata", {})
            self._require(record, ("run_id", "artifact_type", "artifact_name", "artifact_uri"))
            records.append(record)

        rows = [
            tuple(self._adapt_value(col, record.get(col)) for col in columns)
            for record in records
        ]
        sql = f"""
            INSERT INTO qe_archive.run_artifact ({", ".join(columns)})
            VALUES %s
        """
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                if replace_existing:
                    for record in records:
                        cur.execute(
                            """
                            DELETE FROM qe_archive.run_artifact
                            WHERE run_id = %s AND artifact_type = %s AND artifact_name = %s
                            """,
                            (run_id, record["artifact_type"], record["artifact_name"]),
                        )
                execute_values(cur, sql, rows, page_size=500)
        return len(records)

    def list_artifact_manifest(self, run_id: str) -> list[dict[str, Any]]:
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        artifact_type,
                        artifact_name,
                        artifact_uri,
                        sha256,
                        size_bytes,
                        collected_status,
                        parser_status,
                        metadata
                    FROM qe_archive.run_artifact
                    WHERE run_id = %s
                    ORDER BY artifact_type ASC, artifact_name ASC
                    """,
                    (run_id,),
                )
                return self._fetch_dicts(cur)

    def find_lifecycle_survivor(
        self,
        *,
        business_identity_sha256: str,
        result_digest_sha256: str,
        exclude_run_id: str | None = None,
    ) -> str | None:
        """Find the canonical Archive survivor for an exact business result.

        The lifecycle envelope is stored in the existing completion raw
        payload, avoiding a schema migration.  Both full business identity and
        authoritative result digest must match; config-only or prediction-only
        similarity is intentionally insufficient.
        """

        params: list[Any] = [business_identity_sha256, result_digest_sha256]
        exclude_sql = ""
        if exclude_run_id:
            exclude_sql = "AND p.run_id <> %s"
            params.append(exclude_run_id)
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT p.run_id
                    FROM qe_archive.raw_payload AS p
                    JOIN qe_archive.run AS r ON r.run_id = p.run_id
                    WHERE p.payload_type = 'qe_completion_payload'
                      AND p.payload_json->'_qe_asset_lifecycle'->>'business_identity_sha256' = %s
                      AND p.payload_json->'_qe_asset_lifecycle'->>'result_digest_sha256' = %s
                      AND p.payload_json->'_qe_asset_lifecycle'->>'value_class' IN ('A', 'B', 'C')
                      {exclude_sql}
                    ORDER BY r.archived_at ASC NULLS LAST, p.run_id ASC
                    LIMIT 1
                    """,
                    params,
                )
                row = cur.fetchone()
        return str(row[0]) if row else None

    def update_run_source_artifact_uri(self, run_id: str, artifact_uri: str) -> int:
        normalized_uri = str(artifact_uri or "").strip()
        if not normalized_uri:
            return 0
        with self._connection_provider() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE qe_archive.run_source
                    SET mlflow_artifact_uri = %s
                    WHERE run_id = %s
                      AND mlflow_artifact_uri IS DISTINCT FROM %s
                    """,
                    (normalized_uri, run_id, normalized_uri),
                )
                return int(cur.rowcount or 0)

    @staticmethod
    def _prepare_record(
        record: Mapping[str, Any] | Any,
        allowed_columns: Iterable[str],
        *,
        defaults: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        raw = to_record_dict(record)
        if defaults:
            for key, value in defaults.items():
                raw.setdefault(key, value)
        allowed = set(allowed_columns)
        return {key: value for key, value in raw.items() if key in allowed}

    @staticmethod
    def _require(record: Mapping[str, Any], columns: Sequence[str]) -> None:
        missing = [column for column in columns if record.get(column) is None]
        if missing:
            raise ValueError(f"missing required QE archive fields: {', '.join(missing)}")

    @staticmethod
    def _adapt_value(column: str, value: Any) -> Any:
        if column in JSON_COLUMNS:
            if value is None:
                return None
            return Json(normalize_json(value), dumps=canonical_json_dumps)
        return value

    def _assert_skip_audit_schema(self, cur: Any, *, trigger_reason: str) -> None:
        required_by_table = {
            "skip_registry": {
                "source_system",
                "source_type",
                "source_id",
                "source_sub_id",
                "event_type",
                "archive_policy",
                "archive_policy_source",
                "skip_reason",
                "trigger_reason",
                "metadata",
            },
            "ingest_history": {
                "source_system",
                "source_type",
                "source_id",
                "source_sub_id",
                "trigger_reason",
                "archive_policy",
                "ingest_status",
                "stats",
                "error_message",
            },
            "outbox_event": {"event_id", "status", "error_message", "locked_by", "locked_at"},
        }
        cur.execute(
            """
            SELECT table_name, column_name
            FROM information_schema.columns
            WHERE table_schema = 'qe_archive'
              AND table_name = ANY(%s)
            """,
            (list(required_by_table),),
        )
        observed: dict[str, set[str]] = {table: set() for table in required_by_table}
        for row in cur.fetchall():
            table = str(row["table_name"] if isinstance(row, Mapping) else row[0])
            column = str(row["column_name"] if isinstance(row, Mapping) else row[1])
            observed.setdefault(table, set()).add(column)
        missing = {
            table: sorted(required - observed.get(table, set()))
            for table, required in required_by_table.items()
            if required - observed.get(table, set())
        }
        if missing:
            raise RuntimeError(f"qe_archive skip audit schema missing required columns: {missing}")

        cur.execute(
            """
            SELECT pg_get_constraintdef(c.oid) AS constraint_def
            FROM pg_constraint c
            JOIN pg_namespace n ON n.oid = c.connamespace
            JOIN pg_class rel ON rel.oid = c.conrelid
            WHERE n.nspname = 'qe_archive'
              AND rel.relname = 'ingest_history'
              AND c.conname = 'ck_qear_ingest_trigger'
            """
        )
        rows = cur.fetchall()
        if not rows:
            raise RuntimeError("qe_archive.ingest_history constraint ck_qear_ingest_trigger is missing")
        constraint_text = "\n".join(
            str(row["constraint_def"] if isinstance(row, Mapping) else row[0])
            for row in rows
        )
        if f"'{trigger_reason}'" not in constraint_text:
            raise RuntimeError(
                "qe_archive.ingest_history trigger_reason CHECK does not allow "
                f"{trigger_reason!r}: {constraint_text}"
            )

    def _execute_upsert_run(self, cur: Any, record: Mapping[str, Any]) -> None:
        columns = list(record.keys())
        placeholders = ", ".join(["%s"] * len(columns))
        assignment_parts: list[str] = []
        for column in columns:
            if column == "run_id":
                continue
            if column == "archived_at":
                assignment_parts.append(
                    "archived_at = COALESCE(EXCLUDED.archived_at, qe_archive.run.archived_at)"
                )
            else:
                assignment_parts.append(f"{column} = EXCLUDED.{column}")
        if record.get("is_latest_attempt") is True:
            cur.execute(
                """
                UPDATE qe_archive.run
                SET is_latest_attempt = FALSE, updated_at = NOW()
                WHERE logical_experiment_id = %s AND run_id <> %s
                """,
                (record["logical_experiment_id"], record["run_id"]),
            )
        cur.execute(
            f"""
            INSERT INTO qe_archive.run ({", ".join(columns)})
            VALUES ({placeholders})
            ON CONFLICT (run_id) DO UPDATE SET
                {", ".join(assignment_parts)},
                updated_at = NOW()
            """,
            [self._adapt_value(col, record[col]) for col in columns],
        )

    def _execute_upsert_run_source(self, cur: Any, record: Mapping[str, Any]) -> None:
        columns = list(record.keys())
        cur.execute(
            """
            DELETE FROM qe_archive.run_source
            WHERE source_system = %s
              AND source_type = %s
              AND source_id = %s
              AND COALESCE(source_sub_id, '') = COALESCE(%s, '')
            """,
            (
                record["source_system"],
                record["source_type"],
                record["source_id"],
                record.get("source_sub_id"),
            ),
        )
        cur.execute(
            f"""
            INSERT INTO qe_archive.run_source ({", ".join(columns)})
            VALUES ({", ".join(["%s"] * len(columns))})
            """,
            [self._adapt_value(col, record[col]) for col in columns],
        )

    def _execute_upsert_single(
        self,
        cur: Any,
        *,
        table_name: str,
        columns: Sequence[str],
        record: Mapping[str, Any],
        conflict_target: str,
    ) -> None:
        insert_columns = [column for column in columns if column in record]
        assignments = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in insert_columns
            if column != conflict_target
        )
        cur.execute(
            f"""
            INSERT INTO {table_name} ({", ".join(insert_columns)})
            VALUES ({", ".join(["%s"] * len(insert_columns))})
            ON CONFLICT ({conflict_target}) DO UPDATE SET
                {assignments}
            """,
            [self._adapt_value(col, record.get(col)) for col in insert_columns],
        )

    def _execute_replace_rows(
        self,
        cur: Any,
        *,
        table_name: str,
        columns: Sequence[str],
        records: Sequence[Mapping[str, Any]],
        delete_sql: str,
        delete_params: Sequence[Any],
    ) -> None:
        cur.execute(delete_sql, tuple(delete_params))
        if not records:
            return
        rows = [
            tuple(self._adapt_value(column, record.get(column)) for column in columns)
            for record in records
        ]
        execute_values(
            cur,
            f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES %s",
            rows,
            page_size=500,
        )

    @staticmethod
    def _fetch_dicts(cur: Any) -> list[dict[str, Any]]:
        rows = cur.fetchall()
        if not rows:
            return []
        if isinstance(rows[0], Mapping):
            return [dict(row) for row in rows]
        if not cur.description:
            return []
        columns = [desc[0] for desc in cur.description]
        return [dict(zip(columns, row)) for row in rows]

    @staticmethod
    def _delete_existing_metrics(cur: Any, records: Sequence[Mapping[str, Any]]) -> None:
        seen: set[tuple[Any, ...]] = set()
        for record in records:
            key = (
                record.get("run_id"),
                record.get("metric_key"),
                record.get("metric_scope") or "run",
                record.get("source_key"),
                record.get("period_start"),
                record.get("period_end"),
                record.get("horizon"),
                record.get("freq"),
            )
            if key in seen:
                continue
            seen.add(key)

            cur.execute(
                """
                DELETE FROM qe_archive.run_metric
                WHERE run_id = %s
                  AND metric_key = %s
                  AND metric_scope = %s
                  AND source_key IS NOT DISTINCT FROM %s
                  AND period_start IS NOT DISTINCT FROM %s
                  AND period_end IS NOT DISTINCT FROM %s
                  AND horizon IS NOT DISTINCT FROM %s
                  AND freq IS NOT DISTINCT FROM %s
                """,
                key,
            )

def _policy_skip_source_type(event_type: str) -> str:
    if event_type == "qe.multi_alpha.combine.completed":
        return "multi_alpha_combine"
    if event_type.startswith("paper.daemon."):
        return "paper_daemon_telemetry"
    if event_type == "paper.portfolio_run.completed":
        return "paper_portfolio_run"
    if event_type == "paper.daily_snapshot.captured":
        return "paper_daily_snapshot"
    if event_type == "paper.config.changed":
        return "paper_config_change"
    return "outbox_event"
