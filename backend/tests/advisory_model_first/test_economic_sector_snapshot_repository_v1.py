"""Real existing DEV database only; migration persists, fixture DML rolls back."""
from contextlib import closing, contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import os
from pathlib import Path
import time
import statistics
from uuid import uuid4

import psycopg2
import pytest

from backend.services.advisory_model_first.economic_sector_snapshot_repository_v1 import SectorSnapshotRepository
from backend.services.advisory_model_first.economic_sector_snapshot_service_v1 import AdvisorySectorSnapshotService
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha
from backend.tests.advisory_model_first.test_economic_sector_snapshot_service_v1 import payload
from backend.tests.paper_trading_v2.fixtures_dev_db import _dev_dsn

pytestmark = pytest.mark.skipif(os.getenv("AISTOCK_DEV_DB_E2E") != "1", reason="existing DEV DB only")
MIGRATION = Path(__file__).resolve().parents[2] / "db/migrations/add_advisory_sector_price_snapshot_20261202.sql"


def seed(conn):
    """Minimum DEV-only parents, not copied production rows or enabled programs."""
    case_id = "test_int_m1_" + uuid4().hex
    program, binding, review, list_id = [case_id + suffix for suffix in ("_p", "_b", "_r", "_l")]
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO app.advisory_program(program_id,program_name,status,target_count,package_mode,
            package_ids,package_weights,package_set_hash,review_policy,review_policy_sha256,
            entry_price_basis,exit_price_basis,review_schedule,program_payload_json)
            VALUES (%s,%s,'DRAFT',20,'single_package','[]','{}',%s,'{}',%s,
                'next_open_executable','next_open_executable','{}','{}')""", (program, case_id, sha(case_id), sha(case_id)))
        cur.execute("""INSERT INTO app.advisory_strategy_binding_version(binding_version_id,program_id,program_version,
            package_mode,package_ids,package_weights,package_set_hash,activation_status,binding_payload_json)
            VALUES (%s,%s,1,'single_package','[]','{}',%s,'DRAFT','{}')""", (binding, program, sha(case_id)))
        cur.execute("""INSERT INTO app.advisory_review_run(review_run_id,program_id,binding_version_id,trade_date,
            run_type,status,data_source,run_payload_json) VALUES (%s,%s,%s,'2026-08-28','RUN','SUCCEEDED','DEV_TEST','{}')""",
            (review, program, binding))
        cur.execute("""INSERT INTO app.advisory_recommendation_list_version(list_version_id,program_id,binding_version_id,
            review_run_id,trade_date,version_status,target_count,active_count,entered_count,held_count,exited_count,
            waiting_count,changed_count,list_payload_json) VALUES (%s,%s,%s,%s,'2026-08-28','PUBLISHED',20,0,0,0,0,0,0,'{}')
            RETURNING program_id,list_version_id,trade_date""", (list_id, program, binding, review))
        return cur.fetchone()


@pytest.fixture(scope="module", autouse=True)
def migration():
    if os.getenv("AISTOCK_DEV_DB_E2E") != "1":
        return
    with closing(psycopg2.connect(**_dev_dsn())) as conn, conn, conn.cursor() as cur:
        cur.execute(MIGRATION.read_text(encoding="utf-8"))


@pytest.fixture
def state(migration):
    conn = psycopg2.connect(**_dev_dsn())

    @contextmanager
    def factory():
        yield conn

    try:
        original = seed(conn)
        repo = SectorSnapshotRepository(connection_factory=factory, readonly_connection_factory=factory)
        config = sha("test_int_sector_snapshot_" + str(uuid4()))
        yield conn, repo, original, config
    finally:
        conn.rollback()
        conn.close()


def request(state, revision=1):
    _, repo, (program, list_id, target), config = state
    return repo.claim(program_id=program, list_version_id=list_id, target_date=target,
                      config_identity=config, sources=dict(schema_version="sector_snapshot_sources_v1", revision=revision))


def test_real_storage_multiband_unknown_readback_and_idempotent_retry(state):
    conn, repo, (program, list_id, target), config = state
    repo.set_binding(program_id=program, config_identity=config)
    job = request(state)
    assert job and request(state) is None
    result = payload(program, list_id, str(target))
    repo.complete(job, result, captured_at=datetime.now(timezone.utc))
    assert request(state) is None
    value = AdvisorySectorSnapshotService(repository=repo, config_path="F:/not-opened.json").read_day(
        program_id=program, list_version_id=list_id, target_date=target)
    assert value["candidates"] == result["candidates"] and value["snapshot"]["storage"] == "POSTGRES"
    assert value["snapshot"]["captured_at"] >= str(target)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM app.advisory_sector_price_snapshot WHERE snapshot_id=%s", (job["snapshot_id"],))
        assert cur.fetchone()[0] == 1
        cur.execute("""SELECT count(*) FROM information_schema.columns c WHERE table_schema='app'
            AND table_name IN ('advisory_sector_price_snapshot','advisory_sector_price_binding')
            AND col_description((quote_ident(table_schema)||'.'||quote_ident(table_name))::regclass,ordinal_position) IS NULL""")
        assert cur.fetchone()[0] == 0


def test_expired_lease_resumes_but_stale_owner_cannot_complete(state):
    conn, repo, (program, list_id, target), _ = state
    old = request(state)
    with conn.cursor() as cur:
        cur.execute("UPDATE app.advisory_sector_price_snapshot SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE snapshot_id=%s", (old["snapshot_id"],))
    resumed = request(state)
    assert resumed["attempt_no"] == 2 and resumed["lease_token"] != old["lease_token"]
    with pytest.raises(ValueError, match="lease"):
        repo.complete(old, payload(program, list_id, str(target)), captured_at=datetime.now(timezone.utc))
    repo.complete(resumed, payload(program, list_id, str(target)), captured_at=datetime.now(timezone.utc))


def test_revised_inputs_append_without_overwriting_and_failed_retry_is_visible(state):
    conn, repo, (program, list_id, target), config = state
    first = request(state)
    result = payload(program, list_id, str(target))
    repo.complete(first, result, captured_at=datetime.now(timezone.utc))
    second = request(state, revision=2)
    repo.fail(second, dict(reason_code="INPUT_CHANGED", error_type="ValueError"))
    assert request(state, revision=2) is None
    latest = repo.read(program_id=program, list_version_id=list_id, target_date=target, config_identity=config)
    assert latest["status"] == "FAILED" and latest["payload_json"] is None
    with conn.cursor() as cur:
        cur.execute("SELECT status,payload_sha256 FROM app.advisory_sector_price_snapshot WHERE snapshot_id=%s", (first["snapshot_id"],))
        assert cur.fetchone() == ("READY", sha(result))
        cur.execute("UPDATE app.advisory_sector_price_snapshot SET retry_at=clock_timestamp()-interval '1 second' WHERE snapshot_id=%s", (second["snapshot_id"],))
    assert request(state, revision=2)["attempt_no"] == 2


def test_snapshot_get_latency_and_new_list_cannot_fall_back_to_old_snapshot(state):
    conn, repo, (program, list_id, target), config = state
    repo.set_binding(program_id=program, config_identity=config)
    job = request(state)
    repo.complete(job, payload(program, list_id, str(target)), captured_at=datetime.now(timezone.utc))
    service = AdvisorySectorSnapshotService(repository=repo, config_path="F:/never-opened.json")
    elapsed = []
    for _ in range(20):
        start = time.perf_counter()
        assert service.read_day(program_id=program)["snapshot"]["snapshot_id"] == job["snapshot_id"]
        elapsed.append(time.perf_counter()-start)
    p95 = sorted(elapsed)[18]
    print(f"DEV snapshot read-only GET n=20 median={statistics.median(elapsed):.6f}s p95={p95:.6f}s")
    assert p95 < 1.0
    with conn.cursor() as cur:
        newer = list_id + "_next"
        cur.execute("""INSERT INTO app.advisory_recommendation_list_version SELECT
            (jsonb_populate_record(NULL::app.advisory_recommendation_list_version,
                to_jsonb(v)||jsonb_build_object('list_version_id',%s,'trade_date','2026-08-31'))).*
            FROM app.advisory_recommendation_list_version v WHERE v.list_version_id=%s""", (newer, list_id))
    assert service.read_day(program_id=program)["status"] == "NOT_CAPTURED"


def test_shared_actual_partition_revision_changes_snapshot_identity(state):
    conn, repo, (program, list_id, target), config = state
    version = dict(program_id=program, list_version_id=list_id, target_trade_date=str(target))
    before = repo.sources(version)
    part = before["partitions"][0]
    with conn.cursor() as cur:
        cur.execute("""UPDATE market.dataset_date_refresh_audit SET data_revision=data_revision+1
            WHERE data_source='canonical_db' AND dataset=%s AND trade_date=%s""", (part["dataset"], part["trade_date"]))
    after = repo.sources(version)
    assert sha(before) != sha(after)
    assert before["canonical_pit"] == after["canonical_pit"]


def test_historical_cursor_reconciles_ready_rows_and_incompatible_inputs_are_not_retried(state):
    conn, repo, (program, list_id, target), config = state
    repo.set_binding(program_id=program, config_identity=config)
    # A second historical version uses the same original parent identities.
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO app.advisory_recommendation_list_version SELECT
            (jsonb_populate_record(NULL::app.advisory_recommendation_list_version,
                to_jsonb(v)||jsonb_build_object('list_version_id',%s,'trade_date','2026-08-27'))).*
            FROM app.advisory_recommendation_list_version v WHERE v.list_version_id=%s""", (list_id+"_old", list_id))
    versions = repo.lists(program, config)
    assert [v["list_version_id"] for v in versions] == [list_id, list_id+"_old"]
    repo.scanned(list_id+"_old", config)
    repo.set_binding(program_id=program, config_identity=config)
    assert repo.binding()["last_scanned_list_version_id"] == list_id+"_old"
    job = request(state)
    repo.fail(job, dict(reason_code="ADVISORY_SECTOR_MODEL_INPUT_INCOMPATIBLE", error_type="ValueError"))
    assert request(state) is None
    repo.set_binding(program_id=program, config_identity=sha(config))
    assert repo.binding()["last_scanned_list_version_id"] is None


def test_two_real_dev_connections_only_one_owner(migration):
    dsn = _dev_dsn()
    with closing(psycopg2.connect(**dsn)) as conn, conn:
        program, list_id, target = seed(conn)
    config = sha("test_int_sector_concurrency_" + str(uuid4()))
    jobs = []

    @contextmanager
    def factory():
        with closing(psycopg2.connect(**dsn)) as conn, conn:
            yield conn

    def claim(_):
        return SectorSnapshotRepository(connection_factory=factory).claim(program_id=program,
            list_version_id=list_id, target_date=target, config_identity=config, sources={"revision": 1})

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = list(pool.map(claim, [1, 2]))
        assert sum(job is not None for job in jobs) == 1
    finally:
        with closing(psycopg2.connect(**dsn)) as conn, conn, conn.cursor() as cur:
            cur.execute("DELETE FROM app.advisory_sector_price_snapshot WHERE config_identity=%s", (config,))
            cur.execute("DELETE FROM app.advisory_recommendation_list_version WHERE list_version_id=%s", (list_id,))
            cur.execute("DELETE FROM app.advisory_review_run WHERE program_id=%s", (program,))
            cur.execute("DELETE FROM app.advisory_strategy_binding_version WHERE program_id=%s", (program,))
            cur.execute("DELETE FROM app.advisory_program WHERE program_id=%s", (program,))


@pytest.mark.parametrize("readonly", [True, False])
def test_native_connection_scope_sets_and_restores_real_transaction_mode(monkeypatch, readonly):
    from backend.services.advisory_model_first import economic_sector_snapshot_repository_v1 as module
    conn = psycopg2.connect(**_dev_dsn())

    @contextmanager
    def pool(**kwargs):
        yield conn

    monkeypatch.setattr(module, "get_conn", pool)
    try:
        with module._connection(readonly=readonly) as active, active.cursor() as cur:
            cur.execute("SHOW transaction_read_only")
            assert cur.fetchone()[0] == ("on" if readonly else "off")
            cur.execute("SHOW transaction_isolation")
            assert cur.fetchone()[0] == ("repeatable read" if readonly else "read committed")
        assert conn.readonly is False
    finally:
        conn.rollback()
        conn.close()
