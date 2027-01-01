"""Monthly successor ledger integration. Opt in with AISTOCK_QE_DEV_ENV pointing at the DEV env file."""
import asyncio
import json
import os
import uuid
from contextlib import contextmanager
from unittest.mock import AsyncMock, Mock

import pytest

from backend.services import dispatch_service
from backend.services.quantevolver import (
    compute_generation_transfer as transfer,
    factor_compute_preflight as compute,
    factor_host_continuation as host,
    factor_identity as identity,
    factor_metrics_scheduler as metrics,
    factor_zero_base as lineage,
)
from backend.services.quantevolver.monthly_factor_plan import digest, preview


def uid():
    return str(uuid.uuid4())


@pytest.fixture
def ledger(monkeypatch):
    path = os.environ.get("AISTOCK_QE_DEV_ENV")
    if not path:
        pytest.skip("requires local DEV PostgreSQL")
    import psycopg2
    from dotenv import dotenv_values
    from psycopg2.extras import RealDictCursor
    from backend.routers import factor_metrics, factor_correlation, ingestion, quantevolver_evolution
    from backend.db import pg_pool

    env = dotenv_values(path, interpolate=False)
    cfg = {key: env["TDX_DB_DEV_" + key.upper()] for key in ("host", "port", "user", "password", "name")}
    if cfg["host"] not in ("localhost", "127.0.0.1") or cfg["port"] != "5433" or cfg["name"] != "aistock_dev":
        pytest.fail("requires the loopback DEV database")
    tables = ("market.ingestion_jobs", "infra.dispatch_tasks", "infra.compute_nodes", "market.ingestion_job_tasks",
              "market.ingestion_logs", "market.ingestion_errors", "market.ingestion_runs",
              "market.data_sync_attempts", "market.data_sync_targets")

    def isolated(base):
        class TempCursor(base):
            def execute(self, query, vars=None):
                for table in tables:
                    query = query.replace(table, "pg_temp." + table.split(".")[1])
                if "market." in query or "infra." in query:
                    pytest.fail("unexpected non-temporary table")
                return super().execute(query, vars)
        return TempCursor

    class TempConnection(psycopg2.extensions.connection):
        def cursor(self, cursor_factory=None):
            return super().cursor(cursor_factory=isolated(cursor_factory or psycopg2.extensions.cursor))

    cfg["dbname"] = cfg.pop("name")
    db = psycopg2.connect(**cfg, connection_factory=TempConnection)
    try:
        with db, psycopg2.extensions.connection.cursor(db) as cur:
            cur.execute("SELECT current_database()")
            if cur.fetchone() != ("aistock_dev",):
                pytest.fail("unexpected database")
            for table in tables:
                cur.execute(f"CREATE TEMP TABLE {table.split('.')[1]} (LIKE {table} INCLUDING ALL)")
            cur.execute("INSERT INTO pg_temp.compute_nodes (node_id, display_name, api_base_url) "
                        "VALUES (%s, 'synthetic', 'http://invalid')",
                        (host.REMOTE,))

        @contextmanager
        def connection(**options):
            if options and options != dict(autocommit=False, manage_transaction=True):
                pytest.fail("unexpected connection options")
            with db:
                yield db

        for module in (metrics, dispatch_service, factor_metrics, factor_correlation, pg_pool,
                       ingestion, quantevolver_evolution):
            monkeypatch.setattr(module, "get_conn", connection)
        with db.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
    finally:
        db.close()


def test_cloned_contract(ledger):
    import psycopg2

    sql = "INSERT INTO market.ingestion_jobs (job_id, job_type, status) VALUES (%s, %s, 'queued')"
    for kind, error in (("factor_retry_admission", psycopg2.errors.StringDataRightTruncation),
                        ("factor_metrics_compute", psycopg2.errors.StringDataRightTruncation),
                        ("retry", psycopg2.errors.CheckViolation),
                        (None, psycopg2.errors.NotNullViolation)):
        with pytest.raises(error), ledger.connection:
            ledger.execute(sql, (uid(), kind))
    for kind in ("init", "incremental"):
        ledger.execute(sql, (uid(), kind))
    ledger.execute("SELECT job_type, created_at, summary FROM market.ingestion_jobs")
    for row in ledger.fetchall():
        assert row["created_at"] and row["summary"] is None


@pytest.fixture
def successor(ledger, monkeypatch, tmp_path):
    # Synthetic node, source and recovery evidence. Keep SQL locks and consumption checks real.
    monkeypatch.setattr(compute, "generation_root", lambda plan: tmp_path / plan["binding_digest"])
    monkeypatch.setattr(compute, "cache_plan", lambda *args, **kwargs: None)
    monkeypatch.setattr(identity, "verify_continuation", lambda p: p["host_continuation"]["original"])
    monkeypatch.setattr(transfer, "empty_generation_bundle", lambda p: {})
    monkeypatch.setattr(lineage, "inspect_chain", lambda p, worker: (None, [proof]))
    monkeypatch.setattr(host, "verify_grant", lambda op: "synthetic")
    verify = host.verify_final_admission

    def check_locks(cur, envelope):
        verify(cur, envelope)
        # At final admission both operation keys must already be transaction locked.
        for key in ("authorization_ref", "idempotency_key"):
            cur.execute("""SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND granted
                           AND locktype='advisory' AND objid=hashtext(%s)::oid""",
                        ("host-continuation:" + operation[key],))
            assert cur.fetchone()

    monkeypatch.setattr(host, "verify_final_admission", check_locks)
    monkeypatch.setattr(host, "node_snapshot", lambda node: dict(node_id=node["node_id"]))
    source_id = uid()
    proof = dict(worker=uid(), version=uuid.uuid4().hex)
    plan = dict(release_id="test", manifest_sha256="a"*64, backtest_end="2026-12-31",
                dataset_binding=dict(node_id=host.LOCAL), binding_digest="b"*64)
    roster = {"1": ["alpha", "f"*64]}
    original = dict(task_id=proof["worker"], monthly_binding=plan, factor_names=["alpha"],
                    logical_binding_digest=digest([identity.logical_inputs(plan), roster]),
                    logical_roster=roster, host_runtime_binding=dict(node_id=host.LOCAL))
    source = dict(task_id=source_id, node_id=host.LOCAL, remote_task_id="288", config=dict(payload=original))
    ledger.execute("""INSERT INTO infra.dispatch_tasks
        (task_id, task_name, task_type, node_id, remote_task_id, status, config)
        VALUES (%s,'synthetic',%s,%s,'288','failed',%s)""",
                   (source_id, host.FULL, host.LOCAL, json.dumps(source["config"])))
    ledger.connection.commit()
    operation = dict(authorization_ref="synthetic-auth", idempotency_key=uid(), source_dispatch_id=source_id,
                     expected_source_config_sha256=digest(source["config"]), target_node_id=host.REMOTE,
                     expected_recovery_digest=digest(proof), expected_cache_generation=proof["version"])
    grant = dict(operation=operation, sha256="synthetic")
    scheduler = metrics.FactorMetricsScheduler()

    def build(cross):
        node = host.REMOTE if cross else host.LOCAL
        target = dict(plan, dataset_binding=dict(node_id=node), binding_digest="c"*64) if cross else plan

        payload = dict(original, task_id=uid(), monthly_binding=target, zero_base=proof,
                       resumed_from_task_id=source_id, resume_attempt_id=proof["worker"],
                       logical_binding_digest=digest([identity.logical_inputs(target), roster]),
                       logical_roster=roster, host_runtime_binding=dict(node_id=node))
        data = dict(task_name="synthetic", task_type=host.FULL, node_id=node, retry_source=source,
                    config=dict(payload=payload))
        if cross:
            payload["host_continuation"] = dict(original=original, bundle={}, grant=grant,
                                                projection=dict(target_node_id=node),
                                                receipt=dict(node_sha256=digest(dict(node_id=node))))
            data["config"]["continuation_grant"] = grant
            data["_insert_metrics_job"] = scheduler.continuation_job(payload)
        return data

    return scheduler, build, operation


@pytest.mark.parametrize("cross", [False, True])
@pytest.mark.parametrize("failure", ["job", "dispatch"])
def test_atomic_successor(ledger, successor, cross, failure):
    import psycopg2
    from backend.routers import factor_metrics, ingestion, quantevolver_evolution

    _, build, op = successor
    service = dispatch_service.DispatchService()
    data = build(cross)
    payload = data["config"]["payload"]
    # Fail the real insert after taking admission locks. A dispatch failure follows the job insert.
    table = "ingestion_jobs" if failure == "job" else "dispatch_tasks"
    ledger.execute(f"ALTER TABLE pg_temp.{table} ADD CONSTRAINT synthetic_failure CHECK (status='failed')")
    ledger.connection.commit()
    with pytest.raises(psycopg2.errors.CheckViolation, match="synthetic_failure"):
        service._insert_task(data)
    ledger.execute("SELECT count(*) AS n FROM market.ingestion_jobs")
    assert ledger.fetchone()["n"] == 0
    ledger.execute("SELECT 1 FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'")
    assert not ledger.fetchall()
    ledger.execute("SELECT task_id, status FROM infra.dispatch_tasks")
    assert ledger.fetchall() == [dict(task_id=op["source_dispatch_id"], status="failed")]
    assert host.existing_dispatch(ledger, op) is None
    ledger.execute(f"ALTER TABLE pg_temp.{table} DROP CONSTRAINT synthetic_failure")
    ledger.connection.commit()

    row = service._insert_task(data)
    dispatch = row["task_id"]
    job = payload["task_id"] if cross else dispatch
    from fastapi import HTTPException
    from backend.routers import factor_correlation

    for api in ([factor_correlation] if cross else [factor_metrics, factor_correlation]):
        with pytest.raises(HTTPException) as exc:
            api.get_job(job)
        assert exc.value.status_code == 404
    detail = (factor_metrics.get_job(job)["job"] if cross else ingestion.get_ingestion_job(uuid.UUID(job)))
    summary = detail["summary"]
    assert detail["job_type"] == "init"
    assert summary["dispatch_task_id"] == dispatch and summary["resumed_from_task_id"] == op["source_dispatch_id"]
    assert summary["logical_binding_digest"] == payload["logical_binding_digest"]
    assert summary["required_version"] == payload["zero_base"]["version"]
    assert row["config"] == data["config"]
    generic = ingestion.list_ingestion_jobs(limit=5, active_only=False)["items"][0]
    assert generic["meta"]["mode"] == summary["mode"] and generic["job_type"] == "init"
    assert ingestion.get_ingestion_job(uuid.UUID(job))["summary"] == summary
    items = quantevolver_evolution.list_factor_metrics_jobs()["items"]
    if cross:
        assert items[0]["job_id"] == job and detail["status"] == "queued"
        assert host.existing_dispatch(ledger, op)["status"] == "queued"
        assert summary["continuation_grant"] == data["config"]["continuation_grant"]
        assert summary["mode"] == "host_continuation" and summary["publication_status"] == "pending"
        for key in ("idempotency_key", "authorization_ref", "source_dispatch_id"):
            # Leave only this lookup key equal, independently exercising each OR arm.
            changed = dict(op, idempotency_key=uid(), authorization_ref=uid(), source_dispatch_id=uid())
            changed[key] = op[key]
            with pytest.raises(ValueError, match="already_claimed"):
                host.existing_dispatch(ledger, changed)
    else:
        assert items == [] and detail["status"] == "success" and detail["finished_at"]
        with pytest.raises(ValueError, match="already_claimed"):
            host.existing_dispatch(ledger, op)
        assert summary["job_type"] == summary["mode"] == "factor_retry_admission"
        assert summary["worker_task_id"] == payload["task_id"] and "publication_status" not in summary

    for target in (True, False):
        with pytest.raises(compute.ComputeConflict):
            service._insert_task(build(target))
    assert ingestion.delete_queued_ingestion_jobs() == {"deleted": 0}
    with pytest.raises(HTTPException) as caught:
        ingestion.delete_ingestion_job(uuid.UUID(job))
    assert caught.value.status_code == 409
    ledger.execute("DELETE FROM infra.dispatch_tasks WHERE task_id=%s", (dispatch,))
    ledger.connection.commit()
    with pytest.raises(HTTPException) as archived:
        ingestion.delete_ingestion_job(uuid.UUID(job))
    assert archived.value.status_code == 409
    with pytest.raises(ValueError, match="receipt_archived"):
        host.existing_dispatch(ledger, op)
    with pytest.raises(ValueError, match="successor_consumed"):
        service._insert_task(build(not cross))
    ledger.execute("SELECT count(*) AS n FROM market.ingestion_jobs")
    assert ledger.fetchone()["n"] == 1


def test_retry_receipt_is_not_a_published_job(monkeypatch):
    from backend.services.quantevolver import factor_dispatch_admission as admission

    monkeypatch.setattr(admission, "lock_compute_submission", Mock())
    cur = Mock()
    payload = dict(task_id=uid(), resumed_from_task_id=uid(), cache_generation="base")
    admission.admit_dispatch(cur, dict(task_type=host.FULL, config=dict(payload=payload), node_id=host.LOCAL), "id")
    sql, args = cur.execute.call_args.args
    assert "'init'" in sql and args[0] == "id"
    summary = json.loads(args[1])
    assert summary["cache_generation"] == "base" and summary["mode"] == "factor_retry_admission"
    assert "dataset" not in summary and "publication_status" not in summary


def publish_fixture(payload):
    """Stage a synthetic one-factor publication for the real controller readback."""
    from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS

    plan = payload["monthly_binding"]
    version = payload["zero_base"]["version"]
    batch = str(uuid.UUID(version))
    base = compute.generation_root(plan)
    root = base / version / "factor_values"
    (root / "metrics").mkdir(parents=True)
    inputs = identity.logical_inputs(plan)
    binding = plan["binding_digest"]
    logical = payload["logical_binding_digest"]
    roster = payload["logical_roster"]
    worker = payload["task_id"]
    runtime = payload["host_runtime_binding"]
    rows = [dict(eval_window=w, factor_name="alpha", factor_catalog_id="1", calc_batch_id=batch,
                 calc_engine=inputs["engine"], binding_digest=binding, snapshot_date=plan["backtest_end"])
            for w in EVAL_WINDOWS]
    values = dict(calculation_digest=digest(inputs), definition_sha256=roster["1"][1], value_sha256="d"*64)
    metric = dict(values, rows=rows)
    entry = dict(values, factor_id="1", calc_batch_id=batch, status="ok", metric_digest=digest(metric),
                 code_hash=roster["1"][1][:16], calc_engine=inputs["engine"], binding_digest=binding,
                 window_backtest_end=plan["backtest_end"])
    meta = dict(metric_contract=2, calculation_digest=digest(inputs), calc_engine=inputs["engine"],
                frozen_identity=preview(plan), logical_roster=roster, logical_binding_digest=logical,
                snapshot_status="complete", producer_attempt=worker, producer_generation=version,
                host_runtime_binding=runtime, factors=dict(alpha=entry))
    receipt = dict(preview(plan), version=version, previous=None, logical_binding_digest=logical,
                   meta_sha256=digest(meta))
    attempt = dict(task_id=worker, version=version, failed=[], base=None, publish_only=["alpha"],
                   publication_meta_sha256=digest(meta), host_runtime_binding=runtime,
                   logical_binding_digest=logical, logical_roster=roster)
    for path, value in ((compute.metric_path(root, "alpha"), metric), (root / "_meta.json", meta),
                        (root.parent / "published.json", receipt), (base / "current.json", dict(version=version)),
                        (compute.attempt_path(plan, worker), attempt)):
        path.write_text(json.dumps(value), encoding="utf-8")
    return dict(success=True, binding_digest=binding, execution_binding_digest=binding,
                logical_binding_digest=logical, host_runtime_binding=runtime, worker_task_id=worker,
                cache_generation=version, published_generation=version, calc_batch_id=batch,
                requested_factors=["alpha"])


@pytest.mark.parametrize("readable", [True, False])
def test_publication_readback(ledger, successor, monkeypatch, readable):
    from backend.routers import factor_metrics, quantevolver_evolution

    scheduler, build, op = successor
    data = build(True)
    payload = data["config"]["payload"]
    worker = payload["task_id"]
    task = dispatch_service.DispatchService()._insert_task(data)
    task_id = task["task_id"]
    result = publish_fixture(payload)
    if not readable:
        result["worker_task_id"] = uid()
    expected = compute.metric_publication_expectation(payload)
    pull = Mock()
    monkeypatch.setattr(transfer, "pull_completed_monthly", pull)
    service = Mock(get_task_results=AsyncMock(return_value=dict(latest_result=result)))
    scheduler._dispatch_service = service
    for status in ("running", "success"):
        ledger.execute("UPDATE infra.dispatch_tasks SET status=%s, remote_task_id='test' WHERE task_id=%s",
                       (status, task_id))
        ledger.connection.commit()
        if status == "running":
            scheduler._update_job_status(worker, status)
            ledger.execute("UPDATE market.ingestion_jobs SET started_at=NOW()-interval '3 hours' WHERE job_id=%s",
                           (worker,))
            ledger.connection.commit()
            assert reconcile(ledger, monkeypatch) == 0
            existing = host.existing_dispatch(ledger, op)
            assert existing["status"] == existing["job_status"] == "running"
            ledger.execute("SELECT finished_at FROM market.ingestion_jobs WHERE job_id=%s", (worker,))
            assert ledger.fetchone()["finished_at"] is None
            recover = AsyncMock(return_value=True)
            monkeypatch.setattr(host, "reconcile_unknown", recover)
            assert asyncio.run(host.replay_receipt(service, op, existing)) == existing
            recover.assert_awaited_once_with(service, task_id)
        else:
            assert host.existing_dispatch(ledger, op)["publication_status"] == "pending"
    service.wait_for_task_observation.return_value = (1, dict(task, status="success"))
    ledger.execute("SELECT clock_timestamp() AS boundary")
    boundary = ledger.fetchone()["boundary"]
    ledger.connection.commit()
    scheduler._monitor_dispatch_task(worker, None, task_id, False, expected_publication=expected)
    ledger.execute("SELECT finished_at FROM market.ingestion_jobs WHERE job_id=%s", (worker,))
    assert ledger.fetchone()["finished_at"] >= boundary
    pull.assert_called_once()
    receipt = host.existing_dispatch(ledger, op)
    assert receipt["status"] == ("success" if readable else "failed")
    assert receipt["publication_status"] == ("published" if readable else "failed")
    detail = factor_metrics.get_job(worker)
    item = quantevolver_evolution.list_factor_metrics_jobs()["items"][0]
    assert item["summary"] == detail["job"]["summary"]
    assert item["status"] == receipt["status"] and item["started_at"] and item["finished_at"]
    assert item["summary"]["continuation_grant"] == data["config"]["continuation_grant"]
    assert item["summary"]["logical_binding_digest"] == expected["logical_binding_digest"]
    assert item["summary"]["dispatch_task_id"] == task_id
    if readable:
        assert detail["publication"] == dict(binding_digest=result["binding_digest"],
                                              cache_generation=op["expected_cache_generation"])
        assert detail["published_generation"] == result["cache_generation"]
    else:
        assert "publication" not in detail and "metric_result_identity_mismatch" in item["summary"]["error"]


def reconcile(ledger, monkeypatch):
    from backend.ingestion.tdx_scheduler import TDXScheduler

    def fetch(sql, params):
        ledger.execute(sql, params)
        rows = ledger.fetchall()
        ledger.connection.commit()
        return rows

    scheduler = TDXScheduler.__new__(TDXScheduler)
    monkeypatch.setattr(scheduler, "_fetchall", fetch)
    return scheduler._reconcile_stale_running_ingestion_jobs(older_than_minutes=120)


@pytest.mark.parametrize("domain", ["factor_metrics", "correlation"])
def test_submission_dataset_domain(domain):
    from backend.routers import factor_correlation, factor_metrics
    from backend.services.quantevolver import correlation_scheduler as correlation

    if domain == "factor_metrics":
        request = factor_metrics.FactorMetricsSubmitRequest
        scheduler = metrics.factor_metrics_scheduler
        default, other = "factor_metrics_compute", "correlation_full"
    else:
        request = factor_correlation.FactorCorrelationSubmitRequest
        scheduler = correlation.correlation_scheduler
        default, other = "correlation_full", "factor_metrics_compute"
    assert request().dataset == default
    for dataset in ("daily", other, "", domain + "_", default + " "):
        with pytest.raises(ValueError):
            request(dataset=dataset)
        with pytest.raises(ValueError, match="dataset"):
            scheduler.submit_job(None, dataset, {})


def test_legacy_dataset_readback(ledger):
    from backend.routers import factor_correlation, factor_metrics

    for router, dataset in ((factor_metrics, "factor_metrics_legacy-v1"), (factor_correlation, "correlation_legacy-v1")):
        job = uid()
        ledger.execute("""INSERT INTO market.ingestion_jobs(job_id,job_type,status,summary)
                          VALUES (%s,'init','success',%s)""", (job, json.dumps(dict(dataset=dataset))))
        assert router.get_job(job)["job"]["summary"]["dataset"] == dataset


@pytest.mark.parametrize("task_type,key", [(host.FULL, "task_id"), ("correlation_compute", "job_id")])
def test_dispatch_timeout_uses_worker_identity(ledger, monkeypatch, task_type, key):
    worker, ordinary, dispatch = uid(), uid(), uid()
    ledger.execute("""INSERT INTO infra.dispatch_tasks(task_id,task_name,task_type,node_id,status,config)
                      VALUES (%s,'synthetic',%s,%s,'running',%s)""",
                   (dispatch, task_type, host.LOCAL, json.dumps({"payload": {key: worker}})))
    # Even a copied dispatch reference cannot transfer the worker's protection.
    for job in (ordinary, worker):
        ledger.execute("""INSERT INTO market.ingestion_jobs(job_id,job_type,status,started_at,summary)
                          VALUES (%s,'init','running',NOW()-interval '121 minutes',%s)""",
                       (job, json.dumps(dict(dataset="daily", dispatch_task_id=dispatch, status_source="dispatch"))))
    assert reconcile(ledger, monkeypatch) == 1
    ledger.execute("SELECT job_id::text,status FROM market.ingestion_jobs")
    assert {r["job_id"]: r["status"] for r in ledger.fetchall()} == {ordinary: "timeout", worker: "running"}


@pytest.mark.parametrize("stage", ["rejected", "rollback", "missing", "committed"])
def test_metrics_submit_receipt_lifecycle(ledger, monkeypatch, stage):
    from backend.services.quantevolver import factor_compute_preflight, monthly_factor_plan
    from backend.services.quantevolver.task_admission import AdmissionError

    scheduler = metrics.FactorMetricsScheduler()
    schedule = Mock()
    monkeypatch.setattr(scheduler, "_update_schedule_status", schedule)
    monkeypatch.setattr(factor_compute_preflight, "batch_inputs", lambda *a, **kw: dict(
        factor_names=["alpha"], monthly_binding={"dataset_binding": {"node_id": host.LOCAL}}))
    monkeypatch.setattr(factor_compute_preflight, "active_compute", lambda *a: None)
    monkeypatch.setattr(factor_compute_preflight, "metric_publication_expectation", lambda p: None)
    monkeypatch.setattr(monthly_factor_plan, "publication_address", lambda *a, **kw: {})
    monkeypatch.setattr(monthly_factor_plan, "preview", lambda plan: {})
    monkeypatch.setattr(scheduler, "_build_official_full_compute_payload", lambda **kw: {"end_date": "2026-12-31"})
    error = AdmissionError("bound_node_mismatch") if stage == "rejected" else ValueError("dispatch failed")

    async def submit(data):
        if stage == "rejected":
            raise error
        dispatch = uid()
        data["_insert_metrics_job"](ledger, dispatch)
        ledger.execute("""INSERT INTO infra.dispatch_tasks(task_id,task_name,task_type,node_id,status,config)
                          VALUES (%s,'synthetic',%s,%s,'pending',%s)""",
                       (dispatch, host.FULL, host.LOCAL, json.dumps(dict(payload=data["payload"]))))
        if stage == "rollback":
            ledger.connection.rollback()
            raise error
        ledger.connection.commit()
        if stage == "missing":
            ledger.execute("DELETE FROM market.ingestion_jobs WHERE job_id=%s", (data["payload"]["task_id"],))
            ledger.connection.commit()
            return dict(task_id=dispatch, status="pending")
        raise error

    monkeypatch.setattr(scheduler._dispatch_service, "create_and_submit_task", submit)
    try:
        if stage == "missing":
            with pytest.raises(RuntimeError, match="Missing factor metrics ingestion receipt"):
                scheduler.submit_job(None, "factor_metrics_compute", {})
        else:
            with pytest.raises(ValueError) as caught:
                scheduler.submit_job("schedule", "factor_metrics_compute", {})
            assert caught.value is error
            schedule.assert_called_once_with("schedule", last_status="failed")
        ledger.execute("SELECT status FROM market.ingestion_jobs")
        assert ledger.fetchall() == ([dict(status="failed")] if stage == "committed" else [])
    finally:
        scheduler.shutdown(wait=False)


def test_go_init_keeps_its_own_timeout_policy(ledger, monkeypatch):
    ledger.execute("""
        INSERT INTO market.ingestion_jobs(job_id,job_type,status,started_at,summary)
        VALUES (%s,'init','running',NOW()-interval '3 hours','{"dataset":"kline_daily_raw","via":"go_init"}')
    """, (uid(),))
    assert reconcile(ledger, monkeypatch) == 0
    ledger.execute("SELECT status,finished_at FROM market.ingestion_jobs")
    assert ledger.fetchall() == [dict(status="running", finished_at=None)]


@pytest.mark.parametrize("summary", [
    {"dataset": "daily"},
    {"dataset": "daily", "mode": "host_continuation"},
    {"dataset": "factor_metrics_compute"},
    {"dataset": "correlation_compute"},
    {"dataset": "correlation_full", "status_source": "dispatch"},
    {"dataset": "factor_metrics_full", "status_source": "dispatch"},
])
def test_expired_dataset_and_missing_receipt(ledger, monkeypatch, summary):
    job, worker = uid(), uid()
    ledger.execute("""
        INSERT INTO market.ingestion_jobs(job_id,job_type,status,started_at,summary)
        VALUES (%s,'incremental','running',NOW()-interval '121 minutes',%s)
    """, (job, json.dumps(summary)))
    ledger.execute("""
        INSERT INTO market.ingestion_jobs(job_id,job_type,status,started_at,summary)
        VALUES (%s,'init','running',NOW()-interval '3 hours',
                '{"dataset":"correlation_full","mode":"host_continuation","status_source":"dispatch"}')
    """, (worker,))
    ledger.execute("""INSERT INTO infra.dispatch_tasks(task_id,task_name,task_type,node_id,status,config)
                      VALUES (%s,'synthetic','correlation_compute',%s,'running',%s)""",
                   (uid(), host.LOCAL, json.dumps({"payload": {"job_id": worker}})))
    assert reconcile(ledger, monkeypatch) == 1
    ledger.execute("SELECT status,finished_at FROM market.ingestion_jobs WHERE job_id<>%s", (job,))
    assert ledger.fetchall() == [dict(status="running", finished_at=None)]
    ledger.execute("SELECT status,finished_at FROM market.ingestion_jobs WHERE job_id=%s", (job,))
    row = ledger.fetchone()
    assert row["status"] == "timeout" and row["finished_at"]
    with pytest.raises(RuntimeError, match="Missing factor metrics ingestion receipt"):
        metrics.FactorMetricsScheduler._update_job_status(uid(), "running")


def test_ordinary_deletion_and_compute_domains(ledger, monkeypatch):
    from backend.routers import factor_correlation, factor_metrics, ingestion, qmt
    from fastapi import HTTPException

    first, second, corr = uid(), uid(), uid()
    for job, dataset in [(first, "daily"), (second, "daily"), (corr, "correlation_full")]:
        ledger.execute("""INSERT INTO market.ingestion_jobs(job_id,job_type,status,summary)
                          VALUES (%s,'init','queued',%s)""",
                       (job, json.dumps(dict(dataset=dataset, dispatch_task_id=uid()) if job == corr
                                        else dict(dataset=dataset))))
    ledger.connection.commit()
    assert factor_correlation.get_job(corr)["domain"] == "factor_correlation"
    with pytest.raises(HTTPException) as caught:
        factor_metrics.get_job(corr)
    assert caught.value.status_code == 404
    monkeypatch.setattr(qmt, "_get_client", lambda: Mock(get_task_progress=Mock(return_value=None)))
    assert qmt.get_task_progress(first)["source"] == "ingestion_job"
    assert ingestion.delete_ingestion_job(uuid.UUID(first))["deleted"]
    assert ingestion.delete_queued_ingestion_jobs() == {"deleted": 1}
    ledger.execute("SELECT job_id::text FROM market.ingestion_jobs")
    assert ledger.fetchall() == [dict(job_id=corr)]


def test_forged_retry_for_host_continuation(ledger, successor):
    from backend.services.dataset_release.monthly_repair_journal import ManagedRepairImpactJournal

    db = ledger.connection
    journal = ManagedRepairImpactJournal()
    before = journal.initial_watermark(db)
    db.commit()
    data = successor[1](True)
    payload = data["config"]["payload"]
    dispatch = dispatch_service.DispatchService()._insert_task(data)["task_id"]
    receipt = dict(mode="factor_retry_admission", job_type="factor_retry_admission",
                   dispatch_task_id=dispatch, node_id=data["node_id"], worker_task_id=payload["task_id"],
                   resumed_from_task_id=payload["resumed_from_task_id"],
                   logical_binding_digest=payload["logical_binding_digest"],
                   cache_generation=payload.get("cache_generation"), required_version=payload["zero_base"]["version"])
    ledger.execute("""INSERT INTO market.ingestion_jobs(job_id,job_type,status,created_at,finished_at,summary)
                      SELECT task_id::uuid,'init','success',created_at,created_at,%s
                        FROM infra.dispatch_tasks WHERE task_id=%s""", (json.dumps(receipt), dispatch))
    overlap = f"ingestion_jobs:{dispatch}:unclassified:success"
    assert overlap in journal.overlapping_repairs(db, before)
    # Isolate each veto while keeping the forged nine-field projection identical.
    ledger.execute("DELETE FROM market.ingestion_jobs WHERE job_id=%s", (payload["task_id"],))
    plain = dict(payload)
    del plain["host_continuation"]

    def set_config(config):
        ledger.execute("UPDATE infra.dispatch_tasks SET config=%s WHERE task_id=%s", (json.dumps(config), dispatch))
        return journal.overlapping_repairs(db, before)

    assert overlap in set_config(dict(payload=payload))
    assert overlap in set_config(dict(payload=plain, continuation_grant=data["config"]["continuation_grant"]))
    assert set_config(dict(payload=plain)) == ()
    for job in (payload["task_id"], uid()):
        ledger.execute("""INSERT INTO market.ingestion_jobs(job_id,job_type,status,summary)
                          VALUES (%s,'init','queued',%s)""",
                       (job, json.dumps({} if job == payload["task_id"] else dict(dispatch_task_id=dispatch))))
        assert overlap in journal.overlapping_repairs(db, before)
        ledger.execute("DELETE FROM market.ingestion_jobs WHERE job_id=%s", (job,))
    ledger.execute("UPDATE infra.dispatch_tasks SET created_at=created_at+interval '1 second' WHERE task_id=%s",
                   (dispatch,))
    assert overlap in journal.overlapping_repairs(db, before)


@pytest.mark.parametrize("state", ["pending", "failed"])
def test_retry_progress_and_monthly_seal(ledger, successor, monkeypatch, state):
    from backend.routers import qmt
    from backend.services.dataset_release.monthly_repair_journal import ManagedRepairImpactJournal
    from fastapi import HTTPException

    monkeypatch.setattr(qmt, "_get_client", lambda: Mock(get_task_progress=Mock(return_value=None)))
    db = ledger.connection
    journal = ManagedRepairImpactJournal()
    before = journal.initial_watermark(db)
    db.commit()
    data = successor[1](False)
    if state == "failed":
        data["config"]["payload"]["task_id"] = "official_factor_retry_1798800000000_123"
    dispatch = dispatch_service.DispatchService()._insert_task(data)["task_id"]
    ledger.execute("UPDATE infra.dispatch_tasks SET status=%s WHERE task_id=%s", (state, dispatch))
    db.commit()
    with pytest.raises(HTTPException) as caught:
        qmt.get_task_progress(dispatch)
    assert caught.value.status_code == 404
    assert journal.overlapping_repairs(db, before) == ()
    after = journal.initial_watermark(db)
    assert journal.overlapping_repairs(db, after) == ()
    ledger.execute("SELECT summary FROM market.ingestion_jobs WHERE job_id=%s", (dispatch,))
    receipt = ledger.fetchone()["summary"]
    for bad in ({}, dict(mode=receipt["mode"]), {k: v for k, v in receipt.items() if k != "cache_generation"},
                *(dict(receipt, **{key: value}) for key, value in (
                    ("worker_task_id", ""), ("resumed_from_task_id", "fake"), ("node_id", "fake"),
                    ("worker_task_id", uid()), ("resumed_from_task_id", uid()), ("dispatch_task_id", uid()),
                    ("job_type", "init"), ("publication_status", "published"),
                    ("actual_dataset", "other"), ("schedule_dataset", None), ("dataset", "")))):
        ledger.execute("UPDATE market.ingestion_jobs SET summary=%s WHERE job_id=%s", (json.dumps(bad), dispatch))
        assert journal.overlapping_repairs(db, before) == (f"ingestion_jobs:{dispatch}:unclassified:success",)
    ledger.execute("UPDATE market.ingestion_jobs SET summary=%s WHERE job_id=%s", (json.dumps(receipt), dispatch))
    ledger.execute("DELETE FROM infra.dispatch_tasks WHERE task_id=%s", (dispatch,))
    assert journal.overlapping_repairs(db, before) == (f"ingestion_jobs:{dispatch}:unclassified:success",)
