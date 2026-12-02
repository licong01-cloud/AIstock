"""PostgreSQL M1 snapshots: bounded reads, durable leases, immutable READY rows."""
from contextlib import contextmanager
from dataclasses import asdict
import json
from uuid import uuid4

from psycopg2.extras import Json, RealDictCursor

from backend.db.pg_pool import get_conn
from backend.services.advisory_program import _list_version_from_row, list_version_to_dict
from backend.services.canonical_equity_pit import CanonicalPitAuthorityResolver
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha

FAMILY = "M1_SECTOR_PRICE_VALUE_V1"


class SectorSnapshotError(ValueError):
    def __init__(self, message, reason_code):
        super().__init__(message)
        self.reason_code = reason_code


@contextmanager
def _connection(*, readonly=False):
    with get_conn(autocommit=False, manage_transaction=False) as conn:
        conn.set_session(isolation_level="REPEATABLE READ" if readonly else "READ COMMITTED",
                         readonly=readonly, autocommit=False)
        try:
            yield conn
            conn.rollback() if readonly else conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.set_session(isolation_level="READ COMMITTED", readonly=False, autocommit=False)


class SectorSnapshotRepository:
    def __init__(self, connection_factory=None, readonly_connection_factory=None):
        self._write = connection_factory or _connection
        self._read = readonly_connection_factory or (lambda: _connection(readonly=True))

    @staticmethod
    def _cursor(conn):
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("SET LOCAL statement_timeout = 5000")
        return cur

    def binding(self):
        with self._read() as conn, self._cursor(conn) as cur:
            cur.execute("SELECT * FROM app.advisory_sector_price_binding WHERE model_family=%s", (FAMILY,))
            row = cur.fetchone()
            return dict(row) if row else None

    def set_binding(self, *, program_id=None, config_identity=None, error=None):
        with self._write() as conn, self._cursor(conn) as cur:
            cur.execute("""INSERT INTO app.advisory_sector_price_binding
                (model_family,program_id,config_identity,status,error_json) VALUES (%s,%s,%s,%s,%s)
                ON CONFLICT(model_family) DO UPDATE SET program_id=EXCLUDED.program_id,
                last_scanned_list_version_id=CASE WHEN advisory_sector_price_binding.config_identity=EXCLUDED.config_identity
                    THEN advisory_sector_price_binding.last_scanned_list_version_id ELSE NULL END,
                config_identity=EXCLUDED.config_identity,status=EXCLUDED.status,
                error_json=EXCLUDED.error_json,checked_at=clock_timestamp()""",
                (FAMILY, program_id, config_identity, "FAILED" if error else "READY", Json(error) if error else None))

    def lists(self, program_id, config_identity, *, limit=2):
        """Latest list plus one round-robin historical input, never an unbounded backfill."""
        with self._read() as conn, self._cursor(conn) as cur:
            cur.execute("""SELECT v.* FROM app.advisory_recommendation_list_version v
                WHERE v.program_id=%s AND v.version_status='PUBLISHED'
                ORDER BY v.trade_date DESC,v.created_at DESC LIMIT 1""", (program_id,))
            latest = cur.fetchone()
            if not latest:
                return []
            rows = [latest]
            if limit > 1:
                cur.execute("""SELECT v.* FROM app.advisory_recommendation_list_version v
                    LEFT JOIN app.advisory_sector_price_binding binding ON binding.model_family=%s
                        AND binding.config_identity=%s
                    LEFT JOIN app.advisory_recommendation_list_version previous
                        ON previous.list_version_id=binding.last_scanned_list_version_id
                    WHERE v.program_id=%s AND v.version_status='PUBLISHED' AND v.list_version_id<>%s
                    ORDER BY CASE WHEN previous.list_version_id IS NULL
                        OR (v.trade_date,v.list_version_id)<(previous.trade_date,previous.list_version_id)
                        THEN 0 ELSE 1 END, v.trade_date DESC,v.list_version_id DESC LIMIT 1""",
                    (FAMILY, config_identity, program_id, latest["list_version_id"]))
                older = cur.fetchone()
                if older:
                    rows.append(older)
            return [list_version_to_dict(_list_version_from_row(row)) for row in rows]

    def scanned(self, list_version_id, config_identity):
        with self._write() as conn, self._cursor(conn) as cur:
            cur.execute("""UPDATE app.advisory_sector_price_binding SET last_scanned_list_version_id=%s
                WHERE model_family=%s AND config_identity=%s""", (list_version_id, FAMILY, config_identity))

    def sources(self, version):
        """Reuse shared canonical PIT authority and DB partition revision evidence."""
        target = version["target_trade_date"]
        from datetime import date
        target = date.fromisoformat(str(target)[:10])
        with self._read() as conn, self._cursor(conn) as cur:
            @contextmanager
            def pinned():
                yield conn
            pit = CanonicalPitAuthorityResolver(connection_factory=pinned).resolve_live_binding()
            cur.execute("""SELECT cal_date FROM market.trading_calendar WHERE is_trading=TRUE
                AND cal_date < %s ORDER BY cal_date DESC LIMIT 21""", (target,))
            days = [row["cal_date"] for row in cur.fetchall()]
            if len(days) != 21:
                raise SectorSnapshotError("M1 snapshot needs the original twenty-one-session window", "ADVISORY_SECTOR_SNAPSHOT_CALENDAR_UNAVAILABLE")
            cur.execute("""SELECT dataset,trade_date,data_revision FROM market.dataset_date_refresh_audit
                WHERE data_source='canonical_db' AND trade_date BETWEEN %s AND %s
                ORDER BY dataset,trade_date""", (min(days), target))
            partitions = [dict(row) for row in cur.fetchall()]
            if not partitions:
                raise SectorSnapshotError("M1 snapshot has no shared partition revision evidence", "ADVISORY_SECTOR_SNAPSHOT_REVISION_UNAVAILABLE")
            cur.execute("""SELECT list_payload_json FROM app.advisory_recommendation_list_version
                WHERE list_version_id=%s AND program_id=%s AND version_status='PUBLISHED'""",
                (version["list_version_id"], version["program_id"]))
            current = cur.fetchone()
            if not current:
                raise SectorSnapshotError("M1 original published list disappeared", "ADVISORY_SECTOR_SNAPSHOT_LIST_CHANGED")
            cur.execute("""SELECT item_payload_json FROM app.advisory_recommendation_list_item
                WHERE list_version_id=%s ORDER BY rank NULLS LAST,symbol LIMIT 1001""",
                (version["list_version_id"],))
            items = [row["item_payload_json"] for row in cur.fetchall()]
            if len(items) > 1000:
                raise SectorSnapshotError("M1 original list exceeds its bounded roster", "ADVISORY_SECTOR_SNAPSHOT_ROSTER_OVER_BUDGET")
            value = dict(schema_version="sector_snapshot_sources_v1", list_version_id=version["list_version_id"],
                         computation_contract="sector_snapshot_computation_v1",
                         list_payload_sha256=sha(current["list_payload_json"]),
                         list_items_sha256=sha(items),
                         canonical_pit=asdict(pit), partitions=partitions)
            return json.loads(json.dumps(value, default=str))

    def read(self, *, program_id, list_version_id=None, target_date=None, config_identity):
        with self._read() as conn, self._cursor(conn) as cur:
            cur.execute("""SELECT s.* FROM app.advisory_sector_price_snapshot s
                WHERE s.program_id=%s AND s.config_identity=%s
                AND s.list_version_id=COALESCE(%s::text, (
                    SELECT v.list_version_id FROM app.advisory_recommendation_list_version v
                    WHERE v.program_id=%s AND v.version_status='PUBLISHED'
                    AND (%s::date IS NULL OR v.trade_date=%s::date)
                    ORDER BY v.trade_date DESC,v.created_at DESC LIMIT 1))
                AND (%s::date IS NULL OR s.target_date=%s::date)
                ORDER BY s.target_date DESC,s.created_at DESC LIMIT 1""",
                (program_id, config_identity, list_version_id, program_id, target_date, target_date, target_date, target_date))
            row = cur.fetchone()
            return dict(row) if row else None

    def claim(self, *, program_id, list_version_id, target_date, config_identity, sources):
        revision = sha(sources)
        snapshot_id = sha(dict(program_id=program_id, list_version_id=list_version_id,
                              config_identity=config_identity, source_revision=revision))
        token = str(uuid4())
        with self._write() as conn, self._cursor(conn) as cur:
            cur.execute("""INSERT INTO app.advisory_sector_price_snapshot
                (snapshot_id,program_id,list_version_id,target_date,config_identity,source_revision_sha256,
                 source_versions_json,status,lease_token,lease_expires_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,'GENERATING',%s,clock_timestamp()+interval '10 minutes')
                ON CONFLICT DO NOTHING RETURNING *""", (snapshot_id, program_id, list_version_id, target_date, config_identity,
                                 revision, Json(sources), token))
            row = cur.fetchone()
            if row:
                return dict(row)
            # Catch both identity indexes before retrying the same row. An INSERT
            # targeting only one unique index can race on the other index in PG.
            cur.execute("""UPDATE app.advisory_sector_price_snapshot SET status='GENERATING',lease_token=%s,
                lease_expires_at=clock_timestamp()+interval '10 minutes',attempt_no=attempt_no+1,
                retry_at=NULL,error_json=NULL WHERE snapshot_id=%s AND
                ((status='GENERATING' AND lease_expires_at<clock_timestamp())
                 OR (status='FAILED' AND retry_at<=clock_timestamp())) RETURNING *""", (token, snapshot_id))
            row = cur.fetchone()
            return dict(row) if row else None

    def complete(self, job, result, *, captured_at):
        receipt = result["candidate_receipt"]
        if (result.get("status") not in {"COMPUTED", "NO_CANDIDATES"}
                or result.get("program_id") != job["program_id"]
                or receipt["list_version_id"] != job["list_version_id"]
                or result["target_date"] != str(job["target_date"])
                or result.get("decision_use") != "NAVIGATION_ONLY" or result.get("deployable") is not False
                or result.get("fit_count") != 0 or result.get("database_written") is not False):
            raise SectorSnapshotError("M1 snapshot output identity/semantics changed", "ADVISORY_SECTOR_SNAPSHOT_OUTPUT_IDENTITY_CHANGED")
        with self._write() as conn, self._cursor(conn) as cur:
            cur.execute("""UPDATE app.advisory_sector_price_snapshot SET status='READY',payload_json=%s,
                payload_sha256=%s,captured_at=%s,completed_at=clock_timestamp(),lease_token=NULL,
                lease_expires_at=NULL,error_json=NULL WHERE snapshot_id=%s AND status='GENERATING'
                AND lease_token=%s AND lease_expires_at>clock_timestamp() RETURNING snapshot_id""",
                (Json(result), sha(result), captured_at, job["snapshot_id"], job["lease_token"]))
            if not cur.fetchone():
                raise SectorSnapshotError("M1 snapshot lease expired or changed; result was not published", "ADVISORY_SECTOR_SNAPSHOT_LEASE_CHANGED")

    def fail(self, job, error):
        with self._write() as conn, self._cursor(conn) as cur:
            cur.execute("""UPDATE app.advisory_sector_price_snapshot SET status='FAILED',error_json=%s,
                retry_at=CASE WHEN %s='ADVISORY_SECTOR_MODEL_INPUT_INCOMPATIBLE' THEN NULL
                    ELSE clock_timestamp()+interval '5 minutes' END,lease_token=NULL,lease_expires_at=NULL
                WHERE snapshot_id=%s AND status='GENERATING' AND lease_token=%s""",
                (Json(error), error.get("reason_code"), job["snapshot_id"], job["lease_token"]))
