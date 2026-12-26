"""Isolated DB-API harness. SQLite executes the nine INSERTs and transaction boundaries."""

import json
import sqlite3
import re
from pathlib import Path
from unittest.mock import Mock
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from backend.services.manual_offline_sim.archive_bridge import ManualSimArchiveBridge as Bridge
from backend.services.manual_offline_sim.checkpoint_store import ManualSimClaimAuthority
from backend.services.manual_offline_sim.controlled_writer import ControlledWriter, QEArchiveService, backfill, sql
from . import test_full_chain_e2e_and_invariants as chain


@pytest.fixture
def sealed(monkeypatch, tmp_path):
    save = Bridge.save_bundle
    paths = []

    class Sealed(Exception):
        pass

    def capture(path, bundle, payload):
        save(path, bundle, payload)
        paths.append(path)
        raise Sealed

    with monkeypatch.context() as ctx:
        ctx.setattr(Bridge, "save_bundle", staticmethod(capture))
        with pytest.raises(Sealed):
            chain.test_full_ten_account_e2e_lifecycle_crash_resume_archive_reports_and_incremental_reuse(tmp_path)
    return paths[0]


class Connection(sqlite3.Connection):
    def cursor(self):
        return Cursor(self)

    def set_session(self, **options):
        if options.get("isolation_level") == "READ COMMITTED":
            return
        assert options["readonly"]
        self.execute("PRAGMA query_only=ON")


class Cursor(sqlite3.Cursor):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def execute(self, statement, params=()):
        query = " ".join(statement.split()).replace("qe_archive.", "").replace("%s", "?")
        args = [
            v.dumps(v.adapted) if hasattr(v, "adapted") else json.dumps(v) if isinstance(v, list) else v for v in params
        ]
        if query.startswith("SELECT pg_advisory"):
            if not self.connection.in_transaction:
                super().execute("BEGIN IMMEDIATE")
            return self
        if query.startswith("INSERT INTO"):
            table = query.split()[2]
            columns = query.split("(")[1].split(")")[0].split(", ")
            ddl = Path("backend/db/init_qe_archive_schema.py").read_text("utf8")
            body = ddl.split(f"CREATE TABLE IF NOT EXISTS qe_archive.{table} (")[1].split("\n    )")[0]
            schema = re.findall(r"^        ([a-z][a-z_0-9]+) ", body, re.M)
            assert set(columns) <= set(schema), set(columns) - set(schema)
            super().execute(f"CREATE TABLE IF NOT EXISTS {table} ({', '.join(schema)})")
            return super().execute(query, args)
        if (
            query.startswith("SELECT history_id")
            and not self.connection.execute("SELECT 1 FROM sqlite_master WHERE name='ingest_history'").fetchone()
        ):
            return super().execute("SELECT 1 WHERE 0")
        if query.startswith("SELECT r.run_id"):
            if not self.connection.execute("SELECT 1 FROM sqlite_master WHERE name='run'").fetchone():
                return super().execute("SELECT 1 WHERE 0")
            query = query.replace("::jsonb", "")
        if query.startswith("SELECT r.logical_experiment_id"):
            query = """SELECT logical_experiment_id, status, research_valid, archived_at, task_id,
                       metadata AS source_metadata, factor_count, config_capture_complete, config_sha256,
                       canonical_config, factor_list, run_id
                       FROM run JOIN run_source USING(run_id) JOIN run_config USING(run_id)
                       WHERE run_id=? AND run_source.source_system=? AND source_type=?
                       AND source_id=? AND source_sub_id=?"""
        if query.startswith("SELECT result_fingerprint"):
            query = query.split("AND stats")[0] + "AND stats -> 'quality' ->> 'archive_state'='ARCHIVED_VERIFIED'"
        return super().execute(query, args)

    def fetchall(self):
        rows = super().fetchall()
        if not rows or self.description[0][0] != "logical_experiment_id":
            if rows and len(self.description) > 1 and self.description[1][0] == "runtime_flags":
                return [(key, json.loads(flags), claim, slot) for key, flags, claim, slot in rows]
            return rows
        result = []
        for row in rows:
            item = dict(zip([field[0] for field in self.description], row))
            for key in ("canonical_config", "factor_list", "source_metadata"):
                item[key] = json.loads(item[key])
            for key in ("config_capture_complete", "research_valid"):
                item[key] = bool(item[key])
            item.update(database_name="aistock_dev", observed_at=datetime.now(timezone.utc))
            for table, key in (("run_metric", "metrics"), ("raw_payload", "raw_payloads")):
                cursor = self.connection.execute(f"SELECT * FROM {table} WHERE run_id=?", (item["run_id"],))
                item[key] = [
                    {
                        field[0]: json.loads(value) if field[0] in sql.JSON_COLUMNS and value else value
                        for field, value in zip(cursor.description, values)
                    }
                    for values in cursor
                ]
            item["manual_records"] = {}
            for table in ("run_account_summary", "run_data_context", "run_reproducibility_manifest"):
                cursor = self.connection.execute(f"SELECT * FROM {table} WHERE run_id=?", (item["run_id"],))
                records = []
                for values in cursor:
                    record = dict(zip([field[0] for field in cursor.description], values))
                    for field in ("id", "created_at", "updated_at"):
                        record.pop(field, None)
                    for field, value in record.items():
                        if value is None:
                            continue
                        if field in sql.JSON_COLUMNS or field == "required_artifact_types":
                            record[field] = json.loads(value)
                        elif field in ("limit_suspend_authoritative", "git_dirty"):
                            record[field] = bool(value)
                    records.append(record)
                item["manual_records"][table] = records
            result.append(item)
        return result


def test_disconnect_retry(sealed, tmp_path):
    db = tmp_path / "warehouse.sqlite"
    connections = []

    def connect(readonly):
        connections.append(readonly)
        if len(connections) == 2:
            raise ConnectionError("lost commit acknowledgement")
        return sqlite3.connect(f"file:{db}?mode={'ro' if readonly else 'rwc'}", uri=True, factory=Connection)

    preview = backfill(sealed, connect=connect)
    assert preview["dry_run"] and not connections
    kwargs = dict(connect=connect, authorization=preview["scope"], allow_db_write=True)
    with pytest.raises(ConnectionError):
        backfill(sealed, **kwargs)
    with closing(sqlite3.connect(db)) as conn:
        before = list(conn.iterdump())
        result = backfill(sealed, **kwargs)
        assert result["run_id"] == preview["scope"]["run_id"]
        assert result["recomputed"] is False
        assert result["warehouse_archive_state"] == "ARCHIVED_VERIFIED"
        assert before == list(conn.iterdump())
        assert connections == [False, True, False, True, True, True]
        assert conn.execute("SELECT count(*) FROM ingest_history").fetchone() == (1,)
        assert conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone() == (9,)
        receipt = result["readback"]["archive_readback"][0]
        assert receipt["record_id"] == result["run_id"]
        assert result["manual_sim_claim_id"] == "MSC_0123456789ABCDEF"
        # Same claim and job label do not grant reuse of a different sealed result.
        from backend.services.manual_offline_sim.contracts import sha256_canonical

        saved = Bridge.verify_sealed_bundle_file(sealed)
        payload = saved["archive_payload"]
        payload["hub_archive_evidence"]["result"]["source"]["attempt_id"] = "ATT_CONFLICT"
        saved["archive_payload_sha256"] = sha256_canonical(payload)
        saved.pop("envelope_sha256")
        saved["envelope_sha256"] = sha256_canonical(saved)
        original = sealed.read_bytes()
        sealed.write_text(json.dumps(saved), encoding="utf8")
        with pytest.raises(ValueError, match="conflict"):
            backfill(sealed, **{**kwargs, "authorization": backfill(sealed)["scope"]})
        assert before == list(conn.iterdump())
        sealed.write_bytes(original)
        conn.execute("UPDATE ingest_history SET result_fingerprint='wrong'")
        conn.commit()
        with pytest.raises(ValueError, match="history conflict"):
            backfill(sealed, **kwargs)


def test_projection_and_tampering(sealed):
    from backend.services.manual_offline_sim.admission import IDENTITY_PARAM
    from backend.services.qe_archive.asset_lifecycle import classify_qe_result

    saved = Bridge.verify_sealed_bundle_file(sealed)
    payload = saved["archive_payload"]
    actual = QEArchiveService(repository=object()).process_payload(payload)
    assert not actual.stats["not_eligible"]
    assert actual.extracted.run.research_valid and actual.extracted.run.factor_count == 0
    assert actual.run_id == saved["bundle"]["external_run_id"]
    assert saved["bundle"]["execution_attempt_id"].startswith("msim_run_")
    assert actual.extracted.source.source_sub_id == "01"
    for key, value in (
        ("source_type", "single_experiment"),
        ("factor_list", ["fake"]),
        ("factor_count", 2),
        ("manual_sim_claim_id", ""),
        ("auth_group_id", ""),
        ("source_sub_id", "11"),
        ("economic_validity_state", "INVALID"),
        ("status", "failed"),
        ("bundle_sha256", "0" * 64),
        ("experiment_sha256", payload["experiment_sha256"][:24] + "f" * 40),
        ("canonical_config", {}),
        ("hub_archive_evidence", {}),
        ("data_split", {}),
    ):
        altered = {**payload, key: value}
        assert not classify_qe_result(altered).archive_eligible, key
    for key, value in (
        ("factor_list", ["fake"]),
        ("config_capture_complete", False),
        ("schema_version", "qe_archive_semantic_identity_v1"),
        ("date_range", {}),
        ("compiled_scenario_canonical_json", "{}"),
        ("dataset_manifest_sha256", ""),
    ):
        altered = deepcopy(payload)
        altered["runtime_flags"][IDENTITY_PARAM][key] = value
        assert not classify_qe_result(altered).archive_eligible, key
    for key in ("warehouse", "in_flight", "duplicate_check"):
        altered = deepcopy(payload)
        del altered["hub_archive_evidence"][key]["identity_sha256"]
        assert not classify_qe_result(altered).archive_eligible
    with pytest.raises(ValueError, match="APPEND_ONLY"):
        QEArchiveService(repository=object()).process_payload(payload, dry_run=False)
    with pytest.raises(ValueError, match="authorization"):
        backfill(sealed, allow_db_write=True, authorization={})
    saved["bundle"]["metrics"].clear()
    sealed.write_text(json.dumps(saved), encoding="utf8")
    with pytest.raises(ValueError, match="TAMPERED"):
        backfill(sealed)


def test_claim_conflicts_and_dispatch(tmp_path):
    from backend.services.manual_offline_sim.archive_bridge import archive_run_id
    from backend.services.manual_offline_sim.checkpoint_store import ClaimAuthorityError

    store = ManualSimClaimAuthority(tmp_path / "mirror.sqlite")
    args = dict(
        auth_group_id="group",
        account_slot="01",
        job_name="same",
        canonical_economic_identity_sha256="a" * 64,
        hub_claim_id="MSC_0123456789ABCDEF",
    )
    claim = store.claim_slot(**args).claim_id
    assert claim == args["hub_claim_id"]
    with pytest.raises(ValueError, match="conflict"):
        store.claim_slot(**{**args, "account_slot": "02"})
    with pytest.raises(ClaimAuthorityError):
        store.claim_slot(
            **{**args, "canonical_economic_identity_sha256": "b" * 64, "hub_claim_id": "MSC_0123456789ABCDE0"}
        )
    with pytest.raises(ValueError, match="ID mismatch"):
        store.mark_dispatched(claim, external_run_id="msim_run_wrong")
    store.mark_dispatched(claim, external_run_id=archive_run_id(claim, "01"))
    assert store.reconcile_claim(claim)["external_run_id"] == archive_run_id(claim, "01")


def test_dev_schema_roundtrip(sealed):
    """Use an isolated DEV schema only when explicitly configured for this process."""
    import os
    import uuid
    from psycopg2.extensions import cursor
    from backend.services.manual_offline_sim.controlled_writer import dev_connection

    if not all(os.environ.get(k) for k in ("TDX_DB_DEV_USER", "TDX_DB_DEV_PASSWORD")):
        pytest.skip("DEV credentials unavailable")
    schema = "manual_sim_" + uuid.uuid4().hex
    tables = (
        "run",
        "run_source",
        "run_config",
        "run_reproducibility_manifest",
        "run_data_context",
        "run_account_summary",
        "run_metric",
        "raw_payload",
        "ingest_history",
    )

    class Scoped(cursor):
        def execute(self, query, vars=None):
            return super().execute(query.replace("qe_archive.", schema + "."), vars)

    def connect(readonly):
        conn = dev_connection(readonly)
        conn.cursor_factory = Scoped
        return conn

    with closing(dev_connection(False)) as db:
        with db, db.cursor() as cur:
            # Local DEV forwards port 5433 to the container's port 5432.
            assert (db.info.host, db.info.port, db.info.dbname) == ("127.0.0.1", 5433, "aistock_dev")
            cur.execute("SELECT current_database()")
            assert cur.fetchone() == ("aistock_dev",)
            cur.execute(f"CREATE SCHEMA {schema}")
            for table in tables:
                cur.execute(f"CREATE TABLE {schema}.{table} (LIKE qe_archive.{table} INCLUDING ALL)")
                # LIKE copies SERIAL defaults verbatim. Never advance a shared DEV sequence.
                cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema=%s AND table_name=%s AND column_default LIKE 'nextval(%%'",
                    (schema, table),
                )
                for (column,) in cur.fetchall():
                    assert column.isidentifier()
                    cur.execute(f"ALTER TABLE {schema}.{table} ALTER COLUMN {column} DROP DEFAULT")
                    cur.execute(f"ALTER TABLE {schema}.{table} ALTER COLUMN {column} ADD GENERATED ALWAYS AS IDENTITY")
        try:
            scope = backfill(sealed)["scope"]
            for _ in range(2):
                assert (
                    backfill(sealed, connect=connect, authorization=scope, allow_db_write=True)["run_id"]
                    == scope["run_id"]
                )
            with db, db.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM {schema}.run")
                assert cur.fetchone() == (1,)
        finally:
            with db, db.cursor() as cur:
                for table in reversed(tables):
                    cur.execute(f"DROP TABLE {schema}.{table}")
                cur.execute(f"DROP SCHEMA {schema}")


def test_rollback_before_history(sealed, tmp_path, monkeypatch):
    from backend.services.manual_offline_sim import controlled_writer as writer

    database = tmp_path / "rollback.db"

    def connect(readonly):
        assert not readonly
        return sqlite3.connect(database, factory=Connection)

    def missing_history(cur, archive, digest, fingerprint):
        raise ValueError("history rejected")

    monkeypatch.setattr(writer, "check_history", missing_history)
    with pytest.raises(ValueError, match="history rejected"):
        backfill(sealed, connect=connect, allow_db_write=True, authorization=backfill(sealed)["scope"])
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone() == (0,)


def test_cli_defaults_to_preview(sealed, capsys, monkeypatch):
    from scripts.manual_offline_sim_cli import main

    capsys.readouterr()
    args = ["archive-only", "--bundle", str(sealed)]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["dry_run"]
    monkeypatch.delenv("MANUAL_SIM_DEV_AUTH_SHA256", raising=False)
    with pytest.raises(ValueError):
        main([*args, "--allow-db-write"])
    with pytest.raises(ValueError):
        main([*args, "--allow-db-write", "--authorization", str(sealed)])


@pytest.mark.parametrize("change", [{}, {"source_id": "bad"}, {"source_sub_id": "11"}, {"source_id": None}])
def test_manual_claim_validity(sealed, change):
    payload = Bridge.verify_sealed_bundle_file(sealed)["archive_payload"]
    payload.update(change)
    if change.get("source_id", "") is None:
        del payload["source_id"]
    run = QEArchiveService(repository=object()).process_payload(payload).extracted.run
    assert run.research_valid is (not change)
    if change:
        assert run.invalid_reason == "sealed_manual_identity_invalid"


@pytest.mark.parametrize("case", ["preview", "missing", "wrong", "disabled", "tampered", "scope"])
def test_writer_rejects_before_connect(sealed, case):
    saved = Bridge.verify_sealed_bundle_file(sealed)
    payload = saved["archive_payload"]
    approved = backfill(sealed)["scope"]
    scope = {k: v for k, v in approved.items() if k not in ("run_id", "envelope_sha256")}
    options = dict(allow_db_write=True, authorization=approved)
    if case == "preview":
        options.clear()
    elif case == "missing":
        options.pop("authorization")
    elif case == "wrong":
        options["authorization"] = {**approved, "envelope_sha256": "0" * 64}
    elif case == "disabled":
        options["allow_db_write"] = False
    elif case == "tampered":
        saved["bundle"]["metrics"].clear()
    else:
        scope["environment"] = "PRODUCTION"
    connect = Mock(side_effect=AssertionError("unexpected connection"))
    writer = ControlledWriter(saved, connect, scope, **options)
    service = QEArchiveService(repository=writer)
    with pytest.raises(ValueError):
        writer(payload)
    with pytest.raises(ValueError):
        writer.append_manual_archive(service.process_payload(payload).extracted)
    with pytest.raises(ValueError):
        service.process_payload(payload, dry_run=False)
    connect.assert_not_called()


def test_authorized_callback_requires_exact_sealed_input(sealed):
    saved = Bridge.verify_sealed_bundle_file(sealed)
    approved = backfill(sealed)["scope"]
    scope = {k: v for k, v in approved.items() if k not in ("run_id", "envelope_sha256")}
    connect = Mock(side_effect=AssertionError("unexpected connection"))
    writer = ControlledWriter(saved, connect, scope, allow_db_write=True, authorization=approved)
    payload = deepcopy(saved["archive_payload"])
    payload["hub_archive_evidence"]["result"]["source"]["attempt_id"] = "ATT_OTHER"
    with pytest.raises(ValueError, match="payload hash"):
        QEArchiveService(repository=writer).process_payload(payload, dry_run=False)
    connect.assert_not_called()


@pytest.mark.parametrize("table, mutation", [
    ("run_account_summary", "total_return=0.123456"),
    ("run_data_context", "market='changed'"),
    ("run_reproducibility_manifest", "manifest_json='{}'"),
])
@pytest.mark.parametrize("action", ["missing", "changed", "duplicate"])
def test_reuse_requires_exact_manual_rows(sealed, tmp_path, table, mutation, action):
    database = tmp_path / "reuse.db"

    def connect(readonly):
        return sqlite3.connect(database, factory=Connection)

    kwargs = dict(connect=connect, allow_db_write=True, authorization=backfill(sealed)["scope"])
    assert backfill(sealed, **kwargs)["warehouse_archive_state"] == "ARCHIVED_VERIFIED"
    from backend.services.qe_archive.verified_readback import committed_readback_sha256

    source = QEArchiveService(repository=object()).process_payload(
        Bridge.verify_sealed_bundle_file(sealed)["archive_payload"]
    ).extracted.source
    repo = sql.QEArchiveRepository(connection_provider=lambda: closing(connect(True)))
    original = repo.get_verified_readback_sha256(source.run_id)
    assert original == committed_readback_sha256(repo.get_committed_run_readback(source))
    with closing(sqlite3.connect(database)) as conn:
        if action == "missing":
            conn.execute(f"DELETE FROM {table}")
        elif action == "changed":
            conn.execute(f"UPDATE {table} SET {mutation}")
        else:
            conn.execute(f"INSERT INTO {table} SELECT * FROM {table}")
        conn.commit()
        before = list(conn.iterdump())
        assert original != committed_readback_sha256(repo.get_committed_run_readback(source))
        with pytest.raises(ValueError, match=table.upper()):
            backfill(sealed, **kwargs)
        assert before == list(conn.iterdump())
