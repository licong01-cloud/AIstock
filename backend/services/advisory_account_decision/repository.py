"""Store immutable Advisory account snapshots independently of simulation ledgers."""

from __future__ import annotations

import psycopg2.extras

from backend.db.pg_pool import get_conn
from backend.services.trading_core.errors import DataUnavailableError
from .contracts import AccountDecisionBinding, AdvisoryAccountSnapshot


class AdvisoryAccountSnapshotRepository:
    def __init__(self, *, conn_factory=None):
        self.conn_factory = conn_factory or get_conn

    def publish(self, snapshot: AdvisoryAccountSnapshot) -> AdvisoryAccountSnapshot:
        snapshot = AdvisoryAccountSnapshot.model_validate(snapshot.model_dump(mode="json"))
        with self.conn_factory() as conn, conn.cursor() as cur:
            self._require_schema(cur)
            cur.execute(
                """INSERT INTO app.advisory_account_decision_snapshot
                (snapshot_sha256, account_id, snapshot_stream_id, package_id, manifest_sha256,
                 decision_date, data_cutoff, target_trade_date, snapshot_json)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (account_id,snapshot_stream_id,package_id,manifest_sha256,decision_date,data_cutoff,target_trade_date)
                DO NOTHING""",
                (
                    snapshot.snapshot_sha256,
                    snapshot.account_id,
                    snapshot.snapshot_stream_id,
                    snapshot.package_id,
                    snapshot.manifest_sha256,
                    snapshot.decision_date,
                    snapshot.data_cutoff,
                    snapshot.target_trade_date,
                    psycopg2.extras.Json(snapshot.model_dump(mode="json")),
                ),
            )
            found = self._load(
                cur,
                snapshot.account_id,
                snapshot.snapshot_stream_id,
                snapshot.package_id,
                snapshot.manifest_sha256,
                snapshot.decision_date,
                snapshot.data_cutoff,
                snapshot.target_trade_date,
            )
            if found.snapshot_sha256 != snapshot.snapshot_sha256:
                raise DataUnavailableError(
                    "The account stream already contains a different immutable snapshot",
                    context={"reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_CONFLICT"},
                )
            return found

    def load(self, *, binding: AccountDecisionBinding, clocks, conn=None):
        if conn is not None:
            with conn.cursor() as cur:
                result = self._load(
                    cur,
                    binding.account_id,
                    binding.snapshot_stream_id,
                    binding.package_id,
                    binding.manifest_sha256,
                    clocks.decision_date,
                    clocks.data_cutoff,
                    clocks.target_trade_date,
                )
        else:
            with self.conn_factory() as connection, connection.cursor() as cur:
                result = self._load(
                    cur,
                    binding.account_id,
                    binding.snapshot_stream_id,
                    binding.package_id,
                    binding.manifest_sha256,
                    clocks.decision_date,
                    clocks.data_cutoff,
                    clocks.target_trade_date,
                )
        result.require_binding(binding, clocks)
        return result

    @staticmethod
    def _load(cur, account_id, stream, package_id, manifest, decision_date, cutoff, target):
        AdvisoryAccountSnapshotRepository._require_schema(cur)
        cur.execute(
            """SELECT snapshot_json, snapshot_sha256 FROM app.advisory_account_decision_snapshot
            WHERE account_id=%s AND snapshot_stream_id=%s AND package_id=%s AND manifest_sha256=%s
            AND decision_date=%s AND data_cutoff=%s AND target_trade_date=%s""",
            (account_id, stream, package_id, manifest, decision_date, cutoff, target),
        )
        row = cur.fetchone()
        if row is None:
            raise DataUnavailableError(
                "Advisory pre-decision account/receivable snapshot is unavailable",
                context={
                    "reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_REQUIRED",
                    "account_id": account_id,
                    "decision_date": str(decision_date),
                },
            )
        result = AdvisoryAccountSnapshot.model_validate(row[0])
        if result.snapshot_sha256 != row[1]:
            raise DataUnavailableError(
                "Advisory account snapshot storage hash mismatch",
                context={"reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_CORRUPT"},
            )
        return result

    @staticmethod
    def _require_schema(cur):
        cur.execute("SELECT to_regclass('app.advisory_account_decision_snapshot')")
        if cur.fetchone()[0] is None:
            raise DataUnavailableError(
                "Advisory account snapshot storage has not been deployed",
                context={"reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_SCHEMA_REQUIRED"},
            )
