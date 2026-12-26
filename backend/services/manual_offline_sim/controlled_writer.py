"""Sealed account backfill. No generic upsert/replace or simulator entry point."""

import os
from contextlib import closing, nullcontext
from datetime import datetime, timezone
from pathlib import Path

import psycopg2

from ..qe_archive import repository as sql
from ..qe_archive.archive_service import QEArchiveService
from ..qe_archive.models import IngestHistoryRecord, sha256_json, to_record_dict
from ..qe_archive.verified_readback import export_hub_readback, verify_committed_archive
from .admission import validate_manual
from .archive_bridge import ManualSimArchiveBridge, archive_run_id


def dev_connection(readonly):
    conn = psycopg2.connect(
        dbname="aistock_dev",
        host="127.0.0.1",
        port=5433,
        user=os.environ["TDX_DB_DEV_USER"],
        password=os.environ["TDX_DB_DEV_PASSWORD"],
        options="-c default_transaction_read_only=" + ("on" if readonly else "off"),
        connect_timeout=5,
    )
    if conn.info.dbname != "aistock_dev" or conn.info.port != 5433:
        conn.close()
        raise ValueError("Manual archive requires the DEV endpoint")
    return conn


def insert(cur, table, fields, record):
    row = to_record_dict(record)
    cols = [name for name in fields.split() if row.get(name) is not None]
    values = [sql.QEArchiveRepository._adapt_value(name, row[name]) for name in cols]
    cur.execute(
        f"INSERT INTO qe_archive.{table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
        values,
    )


def append_rows(cur, x):
    if (
        x.artifact_manifest
        or x.curves
        or x.factors
        or x.factor_importance
        or x.symbol_summaries
        or x.trades
        or x.execution_events
        or len(x.data_contexts) != 1
        or not x.account_summary
        or len(x.raw_payloads) != 3
        or not x.metrics
    ):
        raise ValueError("Unsupported manual archive carriers")
    insert(
        cur,
        "run",
        """
        run_id logical_experiment_id attempt_no is_latest_attempt source_system run_type status
        research_valid invalid_reason exclusion_tags task_id node_id factor_set_hash factor_count
        started_at completed_at archived_at
    """,
        {**to_record_dict(x.run), "archived_at": datetime.now(timezone.utc)},
    )
    insert(
        cur,
        "run_source",
        """
        run_id source_system source_type source_id source_sub_id source_status metadata
    """,
        x.source,
    )
    insert(
        cur,
        "run_config",
        """
        run_id config_schema_version config_sha256 canonical_config raw_config factor_list factor_set_hash
        model_config model_params strategy_config backtest_config data_split execution_config runtime_flags
        agent_context config_capture_complete config_provenance missing_config_items
    """,
        x.config,
    )
    insert(
        cur,
        "run_reproducibility_manifest",
        """
        run_id manifest_schema_version reproducibility_level verification_status manifest_json config_sha256
        canonical_config_sha256 raw_config_sha256 factor_set_hash model_params_sha256 strategy_config_sha256
        data_context_sha256 metrics_payload_sha256 enhanced_metrics_sha256 package_versions deterministic_flags
        source_config_paths required_artifact_types missing_items
    """,
        x.reproducibility_manifest,
    )
    insert(
        cur,
        "run_data_context",
        """
        run_id context_type freq market universe benchmark backtest_start backtest_end dataset_snapshot_id
        feature_snapshot_id data_version_hash factor_cache_snapshot_id pit_cutoff_date limit_suspend_authoritative
        cost_config stock_pool_config data_quality_flags
    """,
        x.data_contexts[0],
    )
    insert(
        cur,
        "run_account_summary",
        """
        run_id total_return max_drawdown n_trading_days source_payload_path metadata
    """,
        x.account_summary,
    )
    for metric in x.metrics:
        insert(
            cur,
            "run_metric",
            """
            run_id metric_key metric_scope period_start period_end horizon freq value_num value_text
            value_json unit direction source_key source_payload_path quality_flag
        """,
            metric,
        )
    for raw in x.raw_payloads:
        row = to_record_dict(raw)
        row["payload_sha256"] = sha256_json(row["payload_json"])
        insert(
            cur,
            "raw_payload",
            """
            run_id payload_type source_system source_id payload_sha256 payload_json payload_text provenance_level
        """,
            row,
        )


def verified(repo, x):
    observed = repo.get_committed_run_readback(x.source)
    check = verify_committed_archive(x, observed)
    if not check["passed"]:
        raise ValueError(f"Manual archive conflict: {check['failures']}")
    return check["readback_sha256"]


def check_owner(cur, x, payload):
    cur.execute(
        """
        SELECT r.run_id, c.runtime_flags, s.source_id, s.source_sub_id
        FROM qe_archive.run r
        LEFT JOIN qe_archive.run_source s USING (run_id)
        LEFT JOIN qe_archive.run_config c USING (run_id)
        WHERE r.run_id=%s OR r.logical_experiment_id=%s
           OR (s.source_system='manual_offline_sim' AND (
               s.source_id=%s OR (s.source_sub_id=%s AND c.runtime_flags->>'auth_group_id'=%s)
               OR c.runtime_flags->'_qe_archive_semantic_identity'=%s::jsonb))
    """,
        (
            x.run.run_id,
            x.run.logical_experiment_id,
            x.source.source_id,
            x.source.source_sub_id,
            payload["auth_group_id"],
            sql.QEArchiveRepository._adapt_value(
                "runtime_flags", payload["runtime_flags"]["_qe_archive_semantic_identity"]
            ),
        ),
    )
    owners = cur.fetchall()
    if not owners:
        return False
    if owners != [(x.run.run_id, x.config.runtime_flags, x.source.source_id, x.source.source_sub_id)]:
        raise ValueError("Manual identity, claim or group/slot conflict")
    return True


def check_history(cur, x, digest, fingerprint):
    cur.execute(
        """
        SELECT payload_sha256, result_fingerprint FROM qe_archive.ingest_history
        WHERE run_id=%s AND source_system=%s AND source_type=%s AND source_id=%s AND source_sub_id=%s
    """,
        (x.run.run_id, x.source.source_system, x.source.source_type, x.source.source_id, x.source.source_sub_id),
    )
    if cur.fetchall() != [(digest, fingerprint)]:
        raise ValueError("Manual archive history conflict")


class ControlledWriter:
    def __init__(self, saved, connect, scope):
        self.scope = scope
        self.saved = saved
        self.connect = connect
        self.repository = sql.QEArchiveRepository(connection_provider=self.reader)

    def reader(self):
        return closing(self.connect(True))

    def __call__(self, payload):
        if sha256_json(payload) != sha256_json(self.saved["archive_payload"]):
            raise ValueError("Sealed payload changed")
        result = QEArchiveService(repository=self).process_payload(payload, dry_run=False)
        if not result.stats.get("written") and not result.stats.get("verified_reuse"):
            raise ValueError("Manual archive was not admitted")
        return result.extracted.source

    def append_manual_archive(self, x):
        p = self.saved["archive_payload"]
        digest = self.saved["archive_payload_sha256"]
        if sha256_json(p) != digest:
            raise ValueError("Manual archive payload hash mismatch")
        binding = validate_manual(p)
        run_id = binding["external_run_id"]
        if (
            x.source.source_id != p["source_id"]
            or x.source.source_sub_id != p["source_sub_id"]
            or x.run.logical_experiment_id != p["logical_experiment_id"]
            or x.run.run_id != run_id
            or x.source.run_id != run_id
            or x.run.factor_count != 0
            or not x.run.research_valid
            or not x.config.config_capture_complete
            or x.config.factor_list != []
        ):
            raise ValueError("Manual projection mismatch")
        with closing(self.connect(False)) as conn, conn, conn.cursor() as cur:
            # Each lock waiter must see the previous holder's commit on its next SELECT.
            conn.set_session(isolation_level="READ COMMITTED")
            repo = sql.QEArchiveRepository(connection_provider=lambda: nullcontext(conn))
            for key in sorted(
                (
                    p["experiment_sha256"],
                    p["logical_experiment_id"],
                    p["source_id"],
                    sha256_json([p["auth_group_id"], p["source_sub_id"]]),
                )
            ):
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
            existing = check_owner(cur, x, p)
            if not existing:
                cur.execute(
                    "SELECT history_id FROM qe_archive.ingest_history WHERE run_id=%s OR "
                    "(source_system=%s AND source_id=%s)",
                    (run_id, x.source.source_system, x.source.source_id),
                )
                if cur.fetchone() is not None:
                    raise ValueError("Manual archive orphan history conflict")
                append_rows(cur, x)
            fingerprint = verified(repo, x)
            if not existing:
                history = IngestHistoryRecord(
                    run_id=run_id,
                    logical_experiment_id=x.run.logical_experiment_id,
                    source_system=x.source.source_system,
                    source_type=x.source.source_type,
                    source_id=x.source.source_id,
                    source_sub_id=x.source.source_sub_id,
                    trigger_reason="backfill",
                    ingest_status="completed",
                    payload_sha256=digest,
                    result_fingerprint=fingerprint,
                    stats={"quality": {"archive_state": "ARCHIVED_VERIFIED"}},
                )
                insert(
                    cur,
                    "ingest_history",
                    """
                    history_id run_id logical_experiment_id source_system source_type source_id source_sub_id
                    trigger_reason ingest_status attempt_no payload_sha256 result_fingerprint stats created_by
                """,
                    history,
                )
            check_history(cur, x, digest, fingerprint)
            # Fail before COMMIT if the stored proof would be impossible to export.
            export_hub_readback(repo, x.source, **self.scope)
        with self.reader() as reader, reader.cursor() as cur:
            reader.set_session(readonly=True, isolation_level="REPEATABLE READ")
            independent = sql.QEArchiveRepository(connection_provider=lambda: nullcontext(reader))
            if not check_owner(cur, x, p) or verified(independent, x) != fingerprint:
                raise ValueError("Independent readback conflict")
            check_history(cur, x, digest, fingerprint)
            if independent.get_verified_readback_sha256(run_id) != fingerprint:
                raise ValueError("Missing verified fingerprint")
        return not existing


def backfill(bundle_path: Path, *, allow_db_write=False, authorization=None, connect=dev_connection):
    saved = ManualSimArchiveBridge.verify_sealed_bundle_file(bundle_path)
    payload = saved["archive_payload"]
    identity = validate_manual(payload)
    run_id = archive_run_id(payload["source_id"], payload["source_sub_id"])
    if (
        saved["bundle"]["external_run_id"] != run_id
        or saved["bundle"]["execution_attempt_id"] != payload["execution_attempt_id"]
    ):
        raise ValueError("Archive ID mismatch")
    result = payload["hub_archive_evidence"]["result"]
    source = result["source"]
    scope = dict(
        node_id=result["node_id"],
        stage=result["stage"],
        node_revision=result["node_revision"],
        attempt_id=source["attempt_id"],
        job_id=source["job_id"],
        environment="DEV",
    )
    expected = {**scope, "envelope_sha256": saved["envelope_sha256"], "run_id": run_id}
    if not allow_db_write:
        preview = QEArchiveService(repository=object()).process_payload(payload)
        if preview.stats["not_eligible"]:
            raise ValueError("Manual archive preview rejected")
        return {"dry_run": True, "scope": expected, "identity": identity}
    if authorization != expected:
        raise ValueError("Sealed DEV archive authorization required")
    writer = ControlledWriter(saved, connect, scope)
    return ManualSimArchiveBridge.retry_archive_from_bundle(
        bundle_path=bundle_path, archive_writer=writer, repository=writer.repository, **scope
    )
