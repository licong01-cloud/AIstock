"""Synthetic 8001 fault matrix. Never import a live application or start a service."""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import httpx
import pytest
from fastapi import FastAPI

from backend.infra import g12_recovery as g12
from backend.infra.compute_node_client import ComputeNodeClient
from backend.routers import dispatch as router
from backend.services import dispatch_service as dispatch
from backend.services.quantevolver import factor_metrics_scheduler as factors
from backend.services.quantevolver import correlation_scheduler as correlations
from backend.services.quantevolver import node_execution, qe_active_execution_capacity as capacity
from backend.services.quantevolver.long_trend_evaluation_phase2 import QELongTrendPhase2Service
from backend.services.quantevolver.qe_experiment_status_scanner import QEExperimentStatusScanner

URL = "http://127.0.0.1:9000"
A = "4bf1e142-ceab-4d9b-9c21-b791c942cd38"
B = A[:32] + "ffff"
NODE = dict(node_id=g12.NODE, api_base_url=URL, current_task_id=A, status="busy")
TASK = dict(task_id=A, node_id=g12.NODE, remote_task_id="286", status="running",
            updated_at="2026-12-28T14:37:19+08:00", task_type="official_factor_full_compute")


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(g12, "ledger", g12.Ledger(tmp_path / "ops" / "events.json"))
    monkeypatch.setattr(dispatch, "DISPATCH_LOGS_DIR", tmp_path / "logs")
    monkeypatch.setattr(dispatch.DispatchService, "_sync_fail_counts", {})
    monkeypatch.setattr(dispatch.DispatchService, "_node_observations", dispatch.OrderedDict())
    monkeypatch.setattr(dispatch.DispatchService, "_task_observations", dispatch.OrderedDict())

    def forbidden(*args, **kwargs):
        pytest.fail("unexpected connection or business write")

    for module in (dispatch, factors, correlations, capacity, node_execution):
        monkeypatch.setattr(module, "get_conn", forbidden)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", forbidden)


def transport(monkeypatch, *, health=None, status=None, progress=None, submit=None):
    calls = []

    def handler(req):
        calls.append((req.method, req.url.path))
        if req.url.path == "/health":
            result = health if health is not None else {"status": "ok"}
        elif req.url.path == "/recovery/status":
            if status is None:
                return httpx.Response(404)
            result = status
        elif req.url.path == "/scheduler/tasks/286/progress":
            result = progress
        elif req.url.path == "/scheduler/tasks" and req.method == "POST":
            result = submit
        else:
            pytest.fail(f"unapproved request {req.url.path}")
        if callable(result):
            result = result()
        if isinstance(result, BaseException):
            raise result
        return httpx.Response(200, json=result)

    monkeypatch.setattr(httpx.AsyncClient, "_init_transport", lambda *a, **kw: httpx.MockTransport(handler))
    return calls


@pytest.mark.parametrize("body", [
    {}, {"status": "degraded", "online": True}, {"status": "ok", "instance_id": ""},
    {"status": "ok", "recovery_read_only": "false"}, {"status": "ok", "admission_held": True},
    {"status": "ok", "observed_at": "2000-01-01T00:00:00Z"}, httpx.ReadTimeout("slow"),
])
def test_false_health_and_old_observation_never_reopen(monkeypatch, body):
    calls = transport(monkeypatch, health=body)
    service = dispatch.DispatchService()
    assert not asyncio.run(service.observe_node_health(NODE, busy=True))
    observation = service.get_node_observation(g12.NODE)[1]
    assert observation["observation"] in {"UNKNOWN", "RECOVERY_HELD"}
    assert observation["reason"] and observation["admission_held"]
    assert all(method == "GET" for method, _ in calls)
    # A fresh consumer, same journal, later 200 and legacy endpoint.
    monkeypatch.setattr(g12, "ledger", g12.Ledger(g12.ledger.path))
    transport(monkeypatch)
    result = asyncio.run(ComputeNodeClient(URL).probe_health())
    assert result["online"] and result["admission_held"]
    assert not g12.blocked("rdagent-node1", "http://192.0.2.1:9000")


@pytest.mark.parametrize("key", g12.IDENTITY)
def test_generation_change_or_downgrade_blocks_even_when_online(monkeypatch, key):
    client = ComputeNodeClient(URL)
    transport(monkeypatch, status={"status": "ok", key: "old", "admission_held": False})
    assert not asyncio.run(client.probe_health())["admission_held"]
    transport(monkeypatch, health={"status": "ok", key: "new"})
    assert asyncio.run(client.probe_health())["reason"] == "INSTANCE_DRIFT"
    with pytest.raises(g12.Held):
        asyncio.run(client.create_task({}))


@pytest.mark.parametrize("progress", [
    {}, httpx.ReadTimeout("slow"), {"error": "not found"},
    {"task_id": "287", "status": "success"}, {"status": "failed", "invocation_id": "old"},
])
@pytest.mark.parametrize("task_type,threshold", [("fin_factor", 3), ("official_factor_full_compute", 10)])
def test_fault_beyond_threshold_never_clears_pointer(monkeypatch, progress, task_type, threshold):
    calls = transport(monkeypatch, progress=progress)
    service = dispatch.DispatchService()
    service._sync_fail_counts[A] = threshold - 1
    snapshot = dict(nodes=[dict(NODE)], tasks=[dict(TASK, task_type=task_type)])
    original = copy.deepcopy(snapshot)
    for _ in range(threshold + 2):
        assert asyncio.run(service.sync_running_tasks(snapshot)) == 0
    assert snapshot == original and g12.blocked(g12.NODE)
    assert sum(path.endswith("progress") for _, path in calls) == 1
    assert not any(verb != "GET" for verb, _ in calls)
    assert service.get_task_observation(A)[1] is None


def test_held_or_missing_remote_identity_skips_hidden_progress_write(monkeypatch):
    calls = transport(monkeypatch, status={"status": "ok", "recovery_read_only": True})
    svc = dispatch.DispatchService()
    snapshot = dict(nodes=[dict(NODE)], tasks=[dict(TASK)])
    monkeypatch.setattr(svc, "load_observer_snapshot", lambda: snapshot)
    assert asyncio.run(svc.observe_dispatch_state())["task_changes"] == 0
    assert calls == [("GET", "/health"), ("GET", "/recovery/status")]
    monkeypatch.setattr(svc, "get_node", lambda _: NODE)
    with pytest.raises(g12.Held):
        asyncio.run(svc.create_and_submit_task({"node_id": g12.NODE, "task_type": "fin_model"}))
    assert len(calls) == 2
    monkeypatch.setattr(g12, "ledger", g12.Ledger(g12.ledger.path.with_name("missing.json")))
    snapshot["tasks"][0]["remote_task_id"] = None
    assert asyncio.run(svc.sync_running_tasks(snapshot)) == 0
    assert g12.ledger.view()["reason"] == "MISSING_REMOTE_ID"
    assert len(calls) == 2


def test_inflight_terminal_reply_arrives_after_new_fault(monkeypatch):
    def late():
        g12.ledger.observe(reason="UNREACHABLE")
        return {"status": "failed", "task_id": 286}

    transport(monkeypatch, progress=late)
    svc = dispatch.DispatchService()
    assert asyncio.run(svc.sync_running_tasks(dict(nodes=[NODE], tasks=[TASK]))) == 0
    assert g12.ledger.view()["reason"] == "UNREACHABLE"


@pytest.mark.parametrize("ack", [httpx.ReadTimeout("lost"), {}, {"task": {"name": "not-an-id"}}])
def test_lost_post_has_one_pending_row_no_repost_or_failed_mirror(monkeypatch, ack):
    calls = transport(monkeypatch, submit=ack)
    service = dispatch.DispatchService()
    row = dict(TASK, status="pending", remote_task_id=None)
    monkeypatch.setattr(dispatch, "_freeze_dispatch_dataset_binding", lambda **kw: None)
    monkeypatch.setattr(service, "get_node", lambda _: NODE)
    insert = Mock(return_value=row)
    event = Mock()
    monkeypatch.setattr(service, "_insert_task", insert)
    monkeypatch.setattr(service, "_add_event", event)
    request = dict(node_id=g12.NODE, task_name="fixture", task_type="official_evaluation", payload={})
    for _ in range(2):
        with pytest.raises(g12.Held):
            asyncio.run(service.create_and_submit_task(request))
    assert row["status"] == "pending" and row["remote_task_id"] is None
    assert insert.call_count == event.call_count == 1
    assert sum(method == "POST" for method, _ in calls) == 1


@pytest.mark.parametrize("found", [False, True])
def test_legacy_health_real_cas_and_pointer_share_transaction(monkeypatch, found):
    transport(monkeypatch, progress={"status": "fail", "task_id": "286"})
    cursor = MagicMock()
    cursor.fetchone.return_value = dict(TASK, status="failed") if found else None
    transactions = []

    @contextmanager
    def connect(**options):
        transactions.append(options)
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        yield conn

    monkeypatch.setattr(dispatch, "get_conn", connect)
    svc = dispatch.DispatchService()
    assert asyncio.run(svc.sync_running_tasks(dict(nodes=[NODE], tasks=[TASK]))) == int(found)
    assert transactions == [dict(autocommit=False, manage_transaction=True)]
    (sql, params) = cursor.execute.call_args_list[0].args
    assert "updated_at IS NOT DISTINCT FROM" in sql and TASK["updated_at"] in params
    assert A in params and "286" in params and g12.NODE in params
    assert cursor.execute.call_count == 1 + int(found)
    if found:
        assert cursor.execute.call_args.args[1] == (g12.NODE, A, URL)


@pytest.mark.parametrize("mode", ["missing", "empty", "held", "late", "conflict", "timeout", "absent"])
@pytest.mark.parametrize("factory", [factors.FactorMetricsScheduler, correlations.CorrelationScheduler])
def test_factor_mirror_never_settles_unknown(monkeypatch, mode, factory):
    scheduler = factory()
    service = Mock()
    task = dict(TASK, status="failed", remote_task_id=None if mode == "missing" else "286")
    service.wait_for_task_observation.return_value = (1, None if mode == "absent" else task)

    async def results(_):
        if mode == "late":
            g12.ledger.observe(reason="READ_ONLY")
        if mode == "timeout":
            raise TimeoutError
        latest = {} if mode == "empty" else dict(task_id=287 if mode == "conflict" else 286, success=False)
        return dict(latest_result=latest)

    if mode == "held":
        g12.ledger.observe(reason="READ_ONLY")
    service.get_task_results = results
    scheduler._dispatch_service = service
    for name in ("_update_job_status", "_update_schedule_status", "_disable_schedule"):
        monkeypatch.setattr(scheduler, name, Mock(side_effect=pytest.fail), raising=False)
    scheduler._monitor_dispatch_task("job", "schedule", A, True)
    scheduler._update_job_status.assert_not_called()
    scheduler._update_schedule_status.assert_not_called()
    scheduler._disable_schedule.assert_not_called()


def test_held_qe_entry_points_do_not_claim_resume_release_or_replay(monkeypatch):
    g12.ledger.observe(reason="READ_ONLY")
    monkeypatch.setattr(node_execution, "get_compute_node", lambda _: NODE)
    with pytest.raises(node_execution.QENodePreflightError) as error:
        asyncio.run(node_execution.preflight_qe_node(g12.NODE))
    assert error.value.error_code == "RECOVERY_HELD"
    repository = Mock()
    coordinator = capacity.QEWorkspaceSubmissionCoordinator(reservation_repository=repository)
    with pytest.raises(g12.Held):
        asyncio.run(coordinator.submit(client=None, source=SimpleNamespace(node_id=g12.NODE), payload=None))
    observer = capacity.QEExecutionReservationReconciler(repository=repository)
    with pytest.raises(g12.Held):
        asyncio.run(observer._reconcile_one({"node_id": g12.NODE}))
    assert not repository.mock_calls
    scanner = QEExperimentStatusScanner()
    pending = dict(experiment_id=A, node_id=g12.NODE, qe_task_id="qe", qe_loop_id="Loop1")
    monkeypatch.setattr(scanner, "_load_pending_capacity_experiments", lambda: [pending])
    monkeypatch.setattr(scanner, "_load_running_experiments", lambda: [
        dict(pending, alpha_mode="multi", node_id="other", assigned_nodes=["other", g12.NODE]),
    ])
    stats = asyncio.run(scanner.scan_once())
    assert stats["recovery_held"] == 2 and not stats["capacity_resubmitted"] and not stats["errors"]
    control = Mock()
    control.list_nonterminal.return_value = [dict(evaluation_id="qelt", node_id=g12.NODE, status="queued")]
    trend = QELongTrendPhase2Service(control_repository=control, resource_service=Mock(), secret_store=Mock())
    assert asyncio.run(trend.reconcile_nonterminal())[0]["status"] == "UNKNOWN"
    assert len(control.mock_calls) == 1


def test_held_during_inspection_does_not_release(monkeypatch):
    repo = Mock()
    client = MagicMock()

    async def inspect(*a, **kw):
        g12.ledger.observe(reason="INSTANCE_DRIFT")
        return SimpleNamespace(status="completed", task_id=A, loop_id="Loop1", submission_intent_hash="hash")

    client.inspect_loop_submission = inspect
    monkeypatch.setattr(capacity.QEWorkspaceClient, "for_node", lambda _: client)
    with pytest.raises(g12.Held):
        asyncio.run(capacity.QEExecutionReservationReconciler(repository=repo)._reconcile_one(
            dict(node_id=g12.NODE, qe_task_id=A, qe_loop_id="Loop1", submission_intent_hash="hash")))
    assert not repo.mock_calls


def event(incident, seq, kind="DOWN", minute=1):
    unit = "rdagent-qe-api.service"
    cursor = f"{incident}-{seq}"
    return dict(node_id=g12.NODE, unit=unit, boot_id="boot", invocation_id="inv", source_cursor=cursor,
                event_type=kind, incident_id=incident, seq=seq, reason="UNKNOWN", severity="ERROR",
                observed_at=f"2026-12-29T00:{minute:02}:00Z", admission="HELD",
                event_id=g12.digest([g12.NODE, unit, "boot", "inv", cursor, kind]))


def test_loopback_only_dedup_out_of_order_no_subscriber_and_cursor():
    app = FastAPI()
    app.include_router(router.router)
    url = "/dispatch/recovery/events"

    async def run():
        async def client(host):
            return httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=(host, 1)), base_url="http://test")

        newer = event("new", 4, minute=4)
        async with await client("192.0.2.2") as remote:
            assert (await remote.post(url, json=newer)).status_code == 403
        async with await client("127.0.0.1") as local:
            for bad in [dict(newer, payload="invalid"), dict(newer, event_id="0"*64), dict(newer, seq=True)]:
                assert (await local.post(url, json=bad)).status_code == 422
            assert (await local.post(url, json=newer)).json() == dict(cursor=1, duplicate=False)
            assert (await local.post(url, json=newer)).json()["duplicate"]
            assert (await local.post(url, json=dict(newer, seq=5))).status_code == 409
            for old in [event("old", 88, "API_RECOVERED_READ_ONLY", 5),
                        event("new", 3, "API_RECOVERED_READ_ONLY", 3)]:
                assert (await local.post(url, json=old)).status_code == 200
            page = (await local.get(url + "?after=1&limit=1")).json()
            assert page["cursor"] == 2 and page["has_more"] and page["latest"]["event_id"] == newer["event_id"]
            assert (await local.get(url + "?after=99")).status_code == 409
            assert (await local.get(url + "?after=2")).json()["cursor"] == 3

    asyncio.run(run())
    assert g12.blocked(g12.NODE)


def sample(**args):
    row = dict(node_id=g12.NODE, boot_id="boot", invocation_id="inv", task_id=A, remote_task_id="286",
               original_pid=2000, start_ticks=100,
               worker="worker", binding="batch", attempt=1, evidence_sha256="a"*64, sample_id="first",
               status="running", unique=True, complete=True, original_process_gone=True, scope_verified=True,
               process_match=False, scope_populated=False, descendants=False, lease=False, inflight=False,
               external_job=False, result=False, published=False, writer=False)
    return {**row, **args}


@pytest.mark.parametrize("change,expected", [
    (dict(archived=True), "HISTORY_PROTECTED"), (dict(status="failed"), "HISTORY_PROTECTED"),
    (dict(scope_populated=True), "LIVE_OBSERVED"), (dict(lease=True), "LIVE_OBSERVED"),
    (dict(descendants=True), "LIVE_OBSERVED"), (dict(process_match=True), "LIVE_OBSERVED"),
    (dict(external_job=True), "LIVE_OBSERVED"), (dict(inflight=True), "LIVE_OBSERVED"),
    (dict(pid_reused=True), "CONFLICT"), (dict(binding="changed"), "CONFLICT"),
    (dict(unique=False), "CONFLICT"), (dict(evidence_sha256="b"*64), "CONFLICT"),
    (dict(original_pid=None), "UNKNOWN"), (dict(complete=False), "UNKNOWN"), (dict(original_process_gone=None), "UNKNOWN"),
    (dict(task_id=None), "UNKNOWN"), (dict(writer=None), "UNKNOWN"), (dict(sample_id="first"), "UNKNOWN"),
    (dict(scope_verified=False), "UNKNOWN"), (dict(result=True), "UNKNOWN"), ({}, "ORPHAN_CANDIDATE"),
])
def test_five_classes(change, expected):
    assert g12.classify_pair(sample(), sample(**{"sample_id": "second", **change})) == expected


def test_full_ids_history_anonymous_and_51st_immutable_concurrent(tmp_path):
    assert A[:32] == B[:32]
    rows = [sample(status="failed"), sample(task_id=B, remote_task_id="287", status="FAILED_ARCHIVED"),
            sample(task_id=None, remote_task_id=None)]
    rows.extend(sample(task_id=f"synthetic-{i}", status="paused", lease=True) for i in range(48))
    frozen = copy.deepcopy(rows)
    files = ["tasks.jsonl", "results.jsonl", "286.log", "287.log", "progress286", "progress287",
             "recovery.json", "current.json", "FAILED_ARCHIVED", "slot-version", "outbox", "pending-index"]
    for name in files:
        (tmp_path / name).write_text(json.dumps([name, rows]), encoding="utf-8")

    def hashes():
        return {name: hashlib.sha256((tmp_path / name).read_bytes()).hexdigest() for name in files}

    before = hashes()
    pairs = [(row, dict(row, sample_id="second")) for row in rows]
    with ThreadPoolExecutor(2) as pool:
        first, second = pool.map(lambda data: g12.reconcile("incident", data), (pairs, list(reversed(pairs))))
    assert first == second and len(first) == 51 and rows == frozen and before == hashes()
    classes = {r["task_id"]: r["classification"] for r in first}
    assert classes[A] == classes[B] == "HISTORY_PROTECTED" and classes[None] == "UNKNOWN"
    assert classes["synthetic-47"] == "LIVE_OBSERVED"
    assert g12.reconcile("incident", [(rows[0], sample())])[0]["conflict"]

def test_unconfirmed_pre_restart_pending_blocks_whole_snapshot(monkeypatch):
    calls = transport(monkeypatch)
    snapshot = dict(nodes=[NODE], tasks=[TASK, dict(TASK, task_id=B, status="pending", remote_task_id=None)])
    assert asyncio.run(dispatch.DispatchService().sync_running_tasks(snapshot)) == 0
    assert calls == [] and g12.ledger.view()["reason"] == "MISSING_REMOTE_ID"


def test_concurrent_event_retries_across_independent_readers():
    item = g12.Event.model_validate(event("concurrent", 1))

    def receive(_):
        return g12.Ledger(g12.ledger.path).receive(item)

    with ThreadPoolExecutor(4) as pool:
        receipts = list(pool.map(receive, range(8)))
    assert sum(not result["duplicate"] for result in receipts) == 1
    assert g12.ledger.view()["cursor"] == 1


def test_journal_corruption_denies_new_orders():
    g12.ledger.observe({"instance_id": "once"})
    g12.ledger.path.write_text("{", encoding="utf-8")
    with pytest.raises(g12.Held, match="JOURNAL_UNAVAILABLE"):
        g12.require(g12.NODE)
    assert g12.ledger.path.read_text(encoding="utf-8") == "{"


def test_capacity_claim_and_late_remote_terminal_are_fenced():
    repo = Mock()
    repo.get_reservation_for_source.return_value = dict(node_id=g12.NODE, reservation_id=A)
    g12.ledger.observe(reason="UNREACHABLE")
    coordinator = capacity.QEWorkspaceSubmissionCoordinator(reservation_repository=repo)
    with pytest.raises(g12.Held):
        coordinator.record_authoritative_remote_status_for_source(
            source_kind="qe_experiment", source_execution_id=A, remote_status="completed")
    repo.transition_execution_reservation.assert_not_called()
    repo.claim_reservation_for_source.assert_not_called()


def test_held_evolution_skips_zombie_timeout_resume_and_completion(monkeypatch):
    from backend.services.quantevolver import qe_evolution_service as evolution

    scheduler = evolution.AutoEvolutionScheduler.__new__(evolution.AutoEvolutionScheduler)
    cursor = MagicMock()
    cursor.fetchall.return_value = [dict(node_id=g12.NODE, task_id=A, loop_id=B, loop_index=1)]
    connection = MagicMock()
    connection.__enter__.return_value.cursor.return_value.__enter__.return_value = cursor
    monkeypatch.setattr(evolution, "get_conn", lambda: connection)
    for name in ("_schedule_zombie_recovery", "_schedule_custom_evo_capacity_recovery",
                 "_get_workspace_client_for_loop", "_safe_resume_retry_loop"):
        monkeypatch.setattr(scheduler, name, Mock(side_effect=pytest.fail))
    g12.ledger.observe(reason="INSTANCE_DRIFT")
    asyncio.run(scheduler.scan_running_loops())
    assert len(cursor.execute.call_args_list) == 5
    assert all(call.args[0].strip().startswith("SELECT") for call in cursor.execute.call_args_list)


def test_factor_stale_cas_never_updates_schedule(monkeypatch):
    scheduler = factors.FactorMetricsScheduler()
    service = Mock()
    service.wait_for_task_observation.return_value = (1, dict(TASK, status="failed"))

    async def results(_):
        return {"latest_result": {"task_id": 286, "success": False, "worker_task_id": "job"}}

    service.get_task_results = results
    scheduler._dispatch_service = service
    conn = MagicMock()
    cursor = conn.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.rowcount = 0
    monkeypatch.setattr(factors, "get_conn", lambda: conn)
    monkeypatch.setattr(scheduler, "_update_schedule_status", Mock())
    monkeypatch.setattr(scheduler, "_disable_schedule", Mock())
    scheduler._monitor_dispatch_task("job", "schedule", A, True)
    assert cursor.execute.call_count == 1
    sql, params = cursor.execute.call_args.args
    assert "FOR SHARE" in sql and TASK["updated_at"] in params and A in params and "286" in params
    assert "status IN ('queued','running','pending')" in sql
    scheduler._update_schedule_status.assert_not_called()
    scheduler._disable_schedule.assert_not_called()

def test_duplicate_bindings_and_unconfirmed_qelt_after_8001_restart():
    pairs = [(sample(remote_task_id=rid), sample(remote_task_id=rid, sample_id="second"))
             for rid in ("286", "287")]
    assert {r["classification"] for r in g12.reconcile("same", pairs)} == {"CONFLICT"}
    control = Mock()
    control.list_nonterminal.return_value = [dict(evaluation_id="qelt", node_id=g12.NODE, status="submitting")]
    service = QELongTrendPhase2Service(control_repository=control, resource_service=Mock(), secret_store=Mock())
    assert asyncio.run(service.reconcile_nonterminal())[0]["reason"] == "LONG_TREND_UNCONFIRMED"
    control.claim.assert_not_called()


def test_real_qe_status_transport_detects_midflight_restart(monkeypatch):
    from backend.services.quantevolver.qe_workspace_client import QEWorkspaceClient

    generations = iter(("old", "new"))
    requests = []

    def handler(req):
        requests.append(req.url.path)
        if req.url.path == "/health":
            return httpx.Response(200, json={"status": "ok", "instance_id": next(generations)})
        if req.url.path == "/recovery/status":
            return httpx.Response(404)
        return httpx.Response(200, json={"status": "completed", "task_id": A, "loop_id": "Loop1"})

    monkeypatch.setattr(httpx.AsyncClient, "_init_transport", lambda *a, **kw: httpx.MockTransport(handler))

    async def run():
        async with QEWorkspaceClient(URL + "/api/v1/qe_workspace", node_id=g12.NODE) as client:
            await client.get_loop_status(A, "Loop1")

    with pytest.raises(g12.Held, match="INSTANCE_DRIFT"):
        asyncio.run(run())
    assert requests.count("/health") == 2 and sum(p.endswith("Loop1/status") for p in requests) == 1
