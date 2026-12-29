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
    monkeypatch.setattr(service, "load_observer_snapshot", lambda: dict(nodes=[NODE], tasks=[]))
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


OLD = "2001-01-01T00:00:00Z"
HEALTH = {"status": "ok", "instance_id": "new"}


def mock_node(monkeypatch, respond, health=HEALTH):
    calls = []

    def handler(req):
        path = req.url.path
        calls.append((req.method, path))
        if path == "/health":
            if isinstance(health, BaseException):
                raise health
            return httpx.Response(200, json=health)
        if path == "/recovery/status":
            return httpx.Response(404)
        answer = respond(req)
        return answer if isinstance(answer, httpx.Response) else httpx.Response(200, json=answer)

    monkeypatch.setattr(httpx.AsyncClient, "_init_transport", lambda *a, **kw: httpx.MockTransport(handler))
    return calls


def fake_cursor(monkeypatch, module, *, row=None, count=1):
    cursor = MagicMock()
    cursor.fetchone.return_value = row
    cursor.rowcount = count
    conn = MagicMock()
    conn.__enter__.return_value.cursor.return_value.__enter__.return_value = cursor
    monkeypatch.setattr(module, "get_conn", Mock(return_value=conn))
    return cursor


@pytest.mark.parametrize("mode", ["stale", "envelope", "item", "timeout", "wrong_id"])
def test_p0_01_full_cycle_rejects_uncertain_observations(monkeypatch, mode):
    def answer(req):
        if req.url.path.endswith("/progress"):
            if mode == "stale":
                return dict(task_id=286, status="fail", observed_at=OLD)
            return dict(task_id=286, status="running", progress_pct=77)
        assert req.url.path.endswith("/results")
        if mode == "timeout":
            raise httpx.ReadTimeout("fixture")
        item = dict(task_id=287 if mode == "wrong_id" else 286, success=False, returncode=1)
        if mode == "item":
            item["observed_at"] = OLD
        if mode == "envelope":
            return dict(items=[item], recovery_read_only=True, instance_id="old")
        return dict(items=[item])

    calls = mock_node(monkeypatch, answer)
    service = dispatch.DispatchService()
    service.load_observer_snapshot = lambda: dict(nodes=[dict(NODE, status="online")], tasks=[TASK])
    result = asyncio.run(service.observe_dispatch_state())
    assert result["task_changes"] == result["node_changes"] == 0
    assert g12.blocked(g12.NODE) and any(path.endswith("progress") for _, path in calls)


@pytest.mark.parametrize("factory", [factors.FactorMetricsScheduler, correlations.CorrelationScheduler])
def test_p0_01_real_mirror_preserves_outer_evidence(monkeypatch, factory):
    calls = mock_node(monkeypatch, lambda req: dict(instance_id="old", recovery_read_only=True,
                                                   items=[dict(task_id=286, success=False)]))
    scheduler = factory()
    service = dispatch.DispatchService()
    service.get_node = lambda node: NODE
    service.get_task = lambda tid: dict(TASK, status="failed")
    service.wait_for_task_observation = lambda *a, **kw: (1, service.get_task(A))
    scheduler._dispatch_service = service
    scheduler._mirror = Mock()
    scheduler._update_schedule_status = Mock()
    scheduler._disable_schedule = Mock()
    scheduler._monitor_dispatch_task("job", "schedule", A, True)
    assert any(path.endswith("results") for _, path in calls) and g12.blocked(g12.NODE)
    scheduler._mirror.assert_not_called()
    scheduler._update_schedule_status.assert_not_called()
    scheduler._disable_schedule.assert_not_called()


def submission_service(monkeypatch):
    service = dispatch.DispatchService()
    monkeypatch.setattr(dispatch, "_freeze_dispatch_dataset_binding", lambda **kw: None)
    service.get_node = lambda _: NODE
    service.load_observer_snapshot = lambda: dict(nodes=[NODE], tasks=[])
    service._insert_task = Mock(return_value=dict(TASK, status="pending", remote_task_id=None))
    service._add_event = Mock()
    service._start_collector = Mock()
    return service


def submit(service):
    return asyncio.run(service.create_and_submit_task(
        dict(node_id=g12.NODE, task_name="fixture", task_type="official_evaluation", payload={})))


@pytest.mark.parametrize("state", ["pending", "running", "paused"])
def test_p0_02_alias_precedes_observer_and_first_admission(monkeypatch, state):
    calls = transport(monkeypatch)
    service = submission_service(monkeypatch)
    alias = dict(NODE, node_id="alias")
    missing = dict(TASK, task_id=B, node_id="alias", status=state, remote_task_id=None)
    service.load_observer_snapshot = lambda: dict(nodes=[NODE, alias], tasks=[TASK, missing])
    with pytest.raises(g12.Held, match="MISSING_REMOTE_ID"):
        submit(service)
    monkeypatch.setattr(g12, "ledger", g12.Ledger(g12.ledger.path.with_name("observer.json")))
    assert asyncio.run(service.resume_log_collectors()) == 0
    result = asyncio.run(service.observe_dispatch_state())
    assert result["task_changes"] == result["node_changes"] == 0
    assert not calls and g12.ledger.view()["reason"] == "MISSING_REMOTE_ID"
    service._insert_task.assert_not_called()


def test_p0_02_replace_interrupted_new_reader_never_reposts(monkeypatch):
    calls = transport(monkeypatch, health=HEALTH, submit=httpx.ReadTimeout("lost"))
    service = submission_service(monkeypatch)
    g12.ledger.observe({"instance_id": "new"})
    path = g12.ledger.path
    with monkeypatch.context() as fault:
        fault.setattr(g12.os, "replace", Mock(side_effect=OSError("interrupted")))
        with pytest.raises(g12.Held, match="JOURNAL_UNAVAILABLE"):
            submit(service)
    monkeypatch.setattr(g12, "ledger", g12.Ledger(path))
    with pytest.raises(g12.Held, match="JOURNAL_UNAVAILABLE"):
        submit(service)
    assert service._insert_task.call_count == 1
    assert sum(method == "POST" for method, _ in calls) == 1


@pytest.mark.parametrize("matched", [True, False])
def test_p1_01_submission_binding_conflict_keeps_remote_id(monkeypatch, matched):
    calls = transport(monkeypatch, submit={"task": {"id": 286}})
    service = submission_service(monkeypatch)
    cursor = fake_cursor(monkeypatch, dispatch, row=TASK, count=int(matched))
    if matched:
        assert submit(service)["status"] == "running"
    else:
        for _ in range(2):
            with pytest.raises(g12.Held, match="SUBMISSION_POINTER_CONFLICT") as conflict:
                submit(service)
            if _ == 0:
                assert conflict.value.detail["remote_task_id"] == "286"
                assert conflict.value.detail["pointer_bound"] is False
    assert service._insert_task.return_value["remote_task_id"] == "286"
    assert sum(method == "POST" for method, _ in calls) == 1
    assert service._add_event.call_count == 1 + int(matched)
    assert service._start_collector.call_count == int(matched)
    sql = cursor.execute.call_args.args[0]
    assert "current_task_id IS NOT DISTINCT FROM" in sql and "api_base_url" in sql


@pytest.mark.parametrize("command,status,action", [
    ("pause", "running", "paused"), ("resume", "paused", "resumed"), ("cancel", "running", "canceled"),
])
@pytest.mark.parametrize("fault", ["id", "generation", "held", "action", None])
def test_p0_09_control_ack_and_transaction(monkeypatch, command, status, action, fault):
    reply = dict(ok=True, task_id=286, action=action)
    reply.update({"id": dict(task_id=287), "generation": dict(instance_id="old"),
                  "held": dict(recovery_read_only=True), "action": dict(action="other")}.get(fault, {}))
    calls = mock_node(monkeypatch, lambda req: reply)
    service = dispatch.DispatchService()
    service.get_node = lambda _: NODE
    service.get_task = lambda _: dict(TASK, status=status)
    cursor = fake_cursor(monkeypatch, dispatch, row=TASK)
    control = getattr(service, command + "_task")
    if fault:
        with pytest.raises(g12.Held):
            asyncio.run(control(A))
        cursor.execute.assert_not_called()
    else:
        asyncio.run(control(A))
        sql = cursor.execute.call_args_list[0].args[0]
        assert "updated_at IS NOT DISTINCT" in sql and "current_task_id = %s" in sql and "FOR UPDATE" in sql
        assert "dispatch_task_events" in cursor.execute.call_args.args[0]
        assert cursor.execute.call_count == 2 + int(command == "cancel")
        dispatch.get_conn.assert_called_once_with(autocommit=False, manage_transaction=True)
    assert sum(method == "POST" for method, _ in calls) == 1


@pytest.mark.parametrize("alias", [False, True])
def test_p0_09_held_delete_stops_local_cleanup(monkeypatch, alias):
    def deleting(req):
        assert req.method == "DELETE"
        g12.ledger.observe(reason="READ_ONLY")
        return {"ok": True}

    calls = mock_node(monkeypatch, deleting)
    service = dispatch.DispatchService()
    node = dict(NODE, node_id="alias" if alias else g12.NODE)
    service.get_node = lambda _: node
    service.get_task = lambda _: dict(TASK, status="failed", node_id=node["node_id"])
    log = dispatch.DISPATCH_LOGS_DIR / A / "output.log"
    log.parent.mkdir(parents=True)
    log.write_bytes(b"original")
    if alias:
        g12.ledger.observe(reason="READ_ONLY")
    with pytest.raises(g12.Held):
        asyncio.run(service.delete_task(A))
    assert log.read_bytes() == b"original" and sum(m == "DELETE" for m, _ in calls) == int(not alias)


@pytest.mark.parametrize("held", [True, False])
def test_p0_10_detail_no_implicit_write(monkeypatch, held):
    from backend.routers import quantevolver

    service = dispatch.DispatchService()
    service.get_node = lambda _: NODE
    calls = transport(monkeypatch, progress={"task_id": 286, "status": "running"})
    if held:
        g12.ledger.observe(reason="INSTANCE_DRIFT")
    changes, error = asyncio.run(quantevolver._read_factor_cache_remote_progress(service, TASK))
    assert changes["remote_progress_status"] == ("UNKNOWN" if held else "ok")
    assert bool(error) == held
    assert sum(path.endswith("progress") for _, path in calls) == int(not held)


def workspace(monkeypatch):
    from backend.services.quantevolver.qe_workspace_client import QEWorkspaceClient

    def create(node_id=g12.NODE):
        return QEWorkspaceClient(URL + "/api/v1/qe_workspace", node_id=node_id)

    monkeypatch.setattr(QEWorkspaceClient, "for_node", staticmethod(create))
    return create()


def trend_row(**changes):
    row = dict(node_id=g12.NODE, evaluation_id="qelt_" + "a" * 64, row_version=1, run_id="archive",
               status="queued", job_id=None, parent_task_id=A, parent_loop_index=1, request_sha="a" * 64,
               resource_session_id=B, updated_at=OLD, request_json={"schema_version": "qe_long_trend_job_request_v1"})
    return {**row, **changes}


def trend_service(control):
    return QELongTrendPhase2Service(control_repository=control, resource_service=Mock(), secret_store=Mock(),
                                    result_repository=Mock(), owner_id="test-owner")


@pytest.mark.parametrize("health", [dict(HEALTH, recovery_read_only=True), httpx.ReadTimeout("probe")])
@pytest.mark.parametrize("consumer", ["evolution", "scanner", "qelt"])
def test_p0_03_cold_first_consumer_probes_before_writes(monkeypatch, health, consumer):
    from backend.services.quantevolver import qe_evolution_service as evolution

    calls = mock_node(monkeypatch, lambda req: pytest.fail(req.url.path), health)
    workspace(monkeypatch)
    assert g12.ledger.view()["identity"] is None
    if consumer == "evolution":
        scheduler = evolution.AutoEvolutionScheduler.__new__(evolution.AutoEvolutionScheduler)
        cursor = fake_cursor(monkeypatch, evolution)
        cursor.fetchall.return_value = [dict(node_id=g12.NODE, task_id=A, loop_id=B, loop_index=1)]
        for name in ("_schedule_zombie_recovery", "_schedule_custom_evo_capacity_recovery",
                     "_get_workspace_client_for_loop", "_safe_resume_retry_loop"):
            monkeypatch.setattr(scheduler, name, Mock(side_effect=pytest.fail))
        asyncio.run(scheduler.scan_running_loops())
        assert len(cursor.execute.call_args_list) == 5
        assert all(call.args[0].strip().startswith("SELECT") for call in cursor.execute.call_args_list)
    elif consumer == "scanner":
        scanner = QEExperimentStatusScanner()
        scanner._load_pending_capacity_experiments = lambda: []
        scanner._load_running_experiments = lambda: [dict(node_id=g12.NODE, experiment_id=A, qe_task_id=None)]
        scanner._mark_malformed_running_experiment = Mock()
        assert asyncio.run(scanner.scan_once())["recovery_held"] == 1
        scanner._mark_malformed_running_experiment.assert_not_called()
    else:
        control = Mock()
        control.list_nonterminal.return_value = [trend_row()]
        assert asyncio.run(trend_service(control).reconcile_nonterminal())[0]["status"] == "UNKNOWN"
        control.bind_available_archive_run.assert_not_called()
        control.claim.assert_not_called()
    assert calls[0] == ("GET", "/health") and g12.blocked(g12.NODE)


@pytest.mark.parametrize("route", ["list", "refreshed", "direct", "claim", "submit"])
def test_p0_04_never_transfers_authorization_to_unconfirmed_row(monkeypatch, route):
    from backend.services.quantevolver.long_trend_evaluation_control_repository import (
        QELongTrendEvaluationControlRepository,
    )

    calls = mock_node(monkeypatch, lambda req: pytest.fail("unexpected POST"))
    client = workspace(monkeypatch)
    cursor = MagicMock()
    connection = MagicMock()
    connection.__enter__.return_value.cursor.return_value.__enter__.return_value = cursor
    control = QELongTrendEvaluationControlRepository()
    control._connection = lambda **kw: connection
    control.ensure_schema_ready = lambda: None
    unknown = trend_row(status="remote_state_unknown", row_version=4)
    control.list_nonterminal = Mock(return_value=[unknown if route == "list" else trend_row()])
    cursor.fetchone.side_effect = [trend_row(), unknown] if route == "claim" else [unknown]
    service = trend_service(control)
    if route == "direct":
        with pytest.raises(g12.Held):
            asyncio.run(service.reconcile(row=trend_row(), client=client))
    elif route == "submit":
        with pytest.raises(g12.Held):
            asyncio.run(service.submit(prepared=SimpleNamespace(
                ready_for_node=True, request_payload=unknown["request_json"], control_row=unknown,
                evaluation_id=unknown["evaluation_id"]), task_id=A, loop_index=1, client=client))
    else:
        assert asyncio.run(service.reconcile_nonterminal())[0]["status"] == "UNKNOWN"
    assert all(call.args[0].strip().startswith("SELECT") for call in cursor.execute.call_args_list)
    assert not any(method == "POST" for method, _ in calls)
    assert g12.ledger.view()["reason"] == "LONG_TREND_UNCONFIRMED"


@pytest.mark.parametrize("kind", ["qe", "qelt"])
@pytest.mark.parametrize("mode", ["readonly", "identity", "partial", "business"])
def test_p0_05_only_authoritative_business_rejection_can_fail(monkeypatch, kind, mode):
    from backend.services.quantevolver.qe_workspace_client import (
        QELongTrendWorkspaceError, QEWorkspaceSubmissionRejected,
    )

    def reply(req):
        assert req.method == "POST"
        if mode == "partial":
            return {"status": "accepted"}
        body = {"detail": {"reason_code": "INVALID_INPUT"}}
        if mode == "readonly":
            body.update(recovery_read_only=True, detail={"reason_code": "RECOVERY_HELD"})
        if mode == "identity":
            body.update(instance_id="old")
        return httpx.Response(409, json=body)

    calls = mock_node(monkeypatch, reply)
    client = workspace(monkeypatch)
    rejected = mode == "business"
    if kind == "qe":
        repo = Mock()
        coordinator = capacity.QEWorkspaceSubmissionCoordinator(reservation_repository=repo)
        coordinator._capacity_service = Mock()
        coordinator._capacity_service.is_wsl_node.return_value = False
        with pytest.raises(QEWorkspaceSubmissionRejected if rejected else g12.Held):
            asyncio.run(coordinator._post_with_reconciliation(
                client=client, source=SimpleNamespace(node_id=g12.NODE, submission_intent_hash="a"*64),
                payload=SimpleNamespace(task_id=A, loop_index=1, config={}, experiment_files={}, wsl_command="",
                                        model_source=None, callback_url=None, execution_identity_hash=None,
                                        execution_environment_snapshot_id=None,
                                        execution_environment_manifest_sha256=None, postprocess_descriptor=None),
                spec=SimpleNamespace(reservation_id=B), acquired=None, reservation={}, token=None))
        assert repo.transition_execution_reservation.call_count == int(rejected)
        if rejected:
            assert repo.transition_execution_reservation.call_args.kwargs["next_status"] == "failed"
    else:
        control = Mock()
        service = trend_service(control)
        from backend.services.quantevolver.long_trend_evaluation_phase2 import _request_sha

        row = trend_row(owner_id=service.owner_id)
        row["request_sha"] = _request_sha({"evaluation_id": row["evaluation_id"]})
        control.transition.return_value = dict(row, status="submitting", row_version=2)
        with pytest.raises(QELongTrendWorkspaceError if rejected else g12.Held):
            asyncio.run(service.submit(prepared=SimpleNamespace(
                ready_for_node=True, request_payload={"evaluation_id": row["evaluation_id"]}, control_row=row,
                evaluation_id=row["evaluation_id"]), task_id=A, loop_index=1, client=client, _claimed_row=row))
        assert control.transition.call_count == 1 + int(rejected)
        assert service.resource_service.mark_session_terminal.call_count == int(rejected)
    assert sum(m == "POST" for m, _ in calls) == 1
    assert g12.blocked(g12.NODE) != rejected


@pytest.mark.parametrize("mode", ["old", "old_metrics", "wrong", "empty", "500", "error", "rebound",
                                  "wrong_loop", "wrong_task", "summary", "failed"])
def test_p0_06_real_reconciliation_cas_and_legacy_summary(monkeypatch, mode):
    from backend.routers import quantevolver as router_qe

    def reply(req):
        if req.url.path.endswith("/status"):
            if mode == "old":
                return dict(status="failed", observed_at=OLD)
            return dict(status="failed" if mode == "failed" else "completed")
        assert req.url.path.endswith("/metrics")
        return {
            "old_metrics": dict(IC=0.05, observed_at=OLD), "empty": httpx.Response(200, content=b""),
            "500": httpx.Response(500), "error": dict(error="not ready"),
            "wrong": dict(instance_id="old", recovery_read_only=True, task_id=B, error="not ready"),
            "wrong_loop": dict(IC=0.05, loop_id="Loop2"), "wrong_task": dict(IC=0.05, task_id=B),
        }.get(mode, {"IC": 0.05})

    mock_node(monkeypatch, reply)
    workspace(monkeypatch)
    cursor = fake_cursor(monkeypatch, router_qe)
    cursor.description = [(col,) for col in ("status", "qe_task_id", "qe_loop_id", "result_metrics",
                                             "alpha_mode", "custom_params", "observation_version")]
    cursor.fetchone.side_effect = [
        ("running", A, "Loop1", None, "single", {"node_id": g12.NODE}, "row1"),
        (B, "Loop2", 2, False) if mode == "rebound" else (A, "Loop1", 1, False)]
    archive = Mock()
    monkeypatch.setattr(router_qe, "_archive_experiment_best_effort", archive)
    result = asyncio.run(router_qe.reconcile_experiment_run_status("experiment-1"))
    writes = [call.args for call in cursor.execute.call_args_list if call.args[0].strip().startswith("UPDATE")]
    assert len(writes) == int(mode in {"summary", "failed"})
    assert archive.call_count == int(mode == "summary")
    if writes:
        sql, args = writes[0]
        assert "xmin::text = %s" in sql and list(args[-4:]) == [A, "Loop1", "running", "row1"]
        assert result["status"] == ("completed" if mode == "summary" else "failed")
    else:
        assert result["status"] == "running" and result["observation"] == "UNKNOWN"


@pytest.mark.parametrize("status", ["completed", "not_reserved"])
def test_p0_07_expired_inspection_cannot_claim_or_wake(monkeypatch, status):
    receipt = dict(schema_version="qe_submission_receipt_v1", task_id=A, loop_id="Loop1",
                   observed_at=OLD, status=status)
    if status == "completed":
        receipt.update(submission_intent_hash="a"*64, request_digest="b"*64)
    mock_node(monkeypatch, lambda req: receipt)
    workspace(monkeypatch)
    repo = Mock()
    with pytest.raises(g12.Held, match="STALE_OBSERVATION"):
        asyncio.run(capacity.QEExecutionReservationReconciler(repository=repo)._reconcile_one(
            dict(node_id=g12.NODE, qe_task_id=A, qe_loop_id="Loop1", submission_intent_hash="a"*64)))
    assert not repo.mock_calls


def test_p0_07_late_worker_callback_preserves_session(monkeypatch):
    from backend.tests.unified_engine import test_qe_resource_phase_service as resources

    service, state = resources._service_with_fake_state()
    secret, evaluation_id = resources._make_qelt_session(service, state)
    start = resources._qelt_event(secret, evaluation_id, loop_index=4, sequence_no=1, phase="long_trend_eval")
    assert service.ingest_event(token=secret.token, payload=start)["status"] == "accepted"
    assert service.ingest_event(token=secret.token, payload=start)["status"] == "idempotent"
    before = copy.deepcopy(state.sessions)
    g12.ledger.observe(reason="INSTANCE_DRIFT")
    with pytest.raises(g12.Held):
        service.ingest_event(token=secret.token, payload=resources._qelt_event(
            secret, evaluation_id, loop_index=4, sequence_no=2, phase="failed"))
    assert state.sessions == before


@pytest.mark.parametrize("fault", ["stream", "before_publish", "between", "after_compact"])
def test_p0_08_artifact_generation_before_each_publish(monkeypatch, tmp_path, fault):
    row = trend_row(status="running", job_id="worker-1")
    evaluation = row["evaluation_id"]
    contents = b'{"status":"succeeded"}'
    entries = [
        dict(relative_path=f"artifacts/worker_{kind}_receipt.json",
             sha256=hashlib.sha256(contents).hexdigest(), size_bytes=len(contents))
        for kind in ("terminal", "compact")
    ]

    def answer(req):
        if req.url.path.endswith("/artifacts"):
            return dict(schema_version="qe_long_trend_node_artifact_catalog_v1",
                        evaluation_id=evaluation, status="succeeded", artifacts=entries)
        if req.url.path.endswith("compact_receipt.json") and fault == "stream":
            g12.ledger.observe(reason="INSTANCE_DRIFT")
        return httpx.Response(200, content=contents)

    mock_node(monkeypatch, answer)
    client = workspace(monkeypatch)
    control = Mock()
    service = trend_service(control)
    store = Mock(root=tmp_path)
    (tmp_path / "tmp").mkdir()
    publish_calls = []

    def publish(**kwargs):
        assert not g12.blocked(g12.NODE)
        publish_calls.append("publish")
        if fault == "between":
            g12.ledger.observe(reason="INSTANCE_DRIFT")
        return {"uri": "synthetic", "artifact_manifest_sha256": "a"*64}

    def compact(**kwargs):
        assert not g12.blocked(g12.NODE)
        publish_calls.append("compact")
        if fault == "after_compact":
            g12.ledger.observe(reason="INSTANCE_DRIFT")
        return {}

    store.publish = publish
    store.publish_compact_receipt = compact
    original = asyncio.to_thread

    async def queue(func, *args, **kw):
        if fault == "before_publish" and args and args[0] is publish:
            g12.ledger.observe(reason="INSTANCE_DRIFT")
        return await original(func, *args, **kw)

    monkeypatch.setattr(asyncio, "to_thread", queue)
    with pytest.raises(g12.Held, match="INSTANCE_DRIFT"):
        asyncio.run(service.collect_and_publish(
            evaluation_id=evaluation, task_id=A, loop_index=1, client=client, artifact_store=store,
            _claimed_row=row, _inspection=SimpleNamespace(status="succeeded", current_attempt_id="attempt-1")))
    assert publish_calls == {"stream": [], "before_publish": [], "between": ["publish"],
                             "after_compact": ["publish", "compact"]}[fault]
    service.result_repository.persist_published_receipt.assert_not_called()
    assert control.transition.call_count == 1


def test_p1_02_cross_incident_sequence_is_per_incident():
    items = [event("A", 8), event("B", 1, minute=3), event("A", 7, minute=4),
             event("A", 9, "API_RECOVERED_READ_ONLY", 6)]
    for body in items:
        item = g12.Event.model_validate(body)
        assert not g12.ledger.receive(item)["duplicate"]
        assert g12.ledger.receive(item)["duplicate"]
    view = g12.Ledger(g12.ledger.path).view(after=2)
    assert view["cursor"] == 4 and view["latest"]["incident_id"] == "B"
    assert [e["seq"] for e in view["events"]] == [7, 9]
    assert view["admission"] == "RECOVERY_HELD"


def test_p1_03_reverse_binding_generation_and_live_history():
    pairs = [(sample(task_id=k), sample(task_id=k, sample_id="second")) for k in (A, B)]
    results = g12.reconcile("test", pairs)
    assert len(results) == 2 and all(x["conflict"] and x["classification"] == "CONFLICT" for x in results)
    assert g12.classify_pair(sample(generation=1), sample(generation=2, sample_id="next")) == "CONFLICT"
    history = sample(status="failed", lease=True)
    result = g12.reconcile("test", [(history, dict(history, sample_id="second"))])[0]
    assert result["classification"] == "HISTORY_PROTECTED" and result["conflict"]


@pytest.mark.parametrize("body", [{"online": True}, {"status": "ok", "instance_id": 42}])
def test_p1_04_remote_health_retains_legacy_contract(monkeypatch, body):
    calls = transport(monkeypatch, health=body)
    reply = asyncio.run(ComputeNodeClient("http://192.0.2.1:9000").probe_health())
    assert reply["online"] and calls == [("GET", "/health")]
    assert "admission_held" not in reply and not g12.ledger.path.exists()


@pytest.mark.parametrize("factory", [factors.FactorMetricsScheduler, correlations.CorrelationScheduler])
def test_p1_04_remote_exception_still_mirrors_failure(factory):
    scheduler = factory()
    service = Mock()
    service.wait_for_task_observation.return_value = (1, dict(TASK, status="failed", node_id="remote"))

    async def timeout(_):
        raise TimeoutError("remote")

    service.get_task_results = timeout
    scheduler._dispatch_service = service
    scheduler._update_job_status = Mock()
    scheduler._update_schedule_status = Mock()
    scheduler._monitor_dispatch_task("job", "schedule", A, True)
    assert scheduler._update_job_status.call_args.args[:2] == ("job", "failed")
    scheduler._update_schedule_status.assert_called_once_with("schedule", last_status="failed")


@pytest.mark.parametrize("task_type,limit", [("fin_model", 3), ("official_factor_full_compute", 10)])
def test_p1_04_other_node_retains_failure_threshold(monkeypatch, task_type, limit):
    mock_node(monkeypatch, lambda req: httpx.Response(500))
    service = dispatch.DispatchService()
    service._update_observed_task_fields = Mock(return_value=None)
    snapshot = dict(nodes=[dict(NODE, node_id="remote", api_base_url="http://192.0.2.1:9000")],
                    tasks=[dict(TASK, node_id="remote", task_type=task_type)])
    for _ in range(limit - 1):
        asyncio.run(service.sync_running_tasks(snapshot))
    service._update_observed_task_fields.assert_not_called()
    asyncio.run(service.sync_running_tasks(snapshot))
    assert service._update_observed_task_fields.call_args.kwargs["status"] == "failed"
    assert not g12.blocked(g12.NODE)


@pytest.mark.parametrize("pending", [False, True])
def test_p1_05_healthy_experiment_after_first_fifty(monkeypatch, pending):
    from backend.routers import quantevolver as router_qe
    from backend.services.quantevolver import qe_experiment_status_scanner as scanners

    g12.ledger.observe(reason="RECOVERY_HELD")
    scanner = QEExperimentStatusScanner()
    cursor = fake_cursor(monkeypatch, scanners)
    cursor.description = [(key,) for key in ("experiment_id", "node_id", "qe_task_id", "qe_loop_id")]
    cursor.fetchall.side_effect = [[(str(i), g12.NODE, A, "Loop1") for i in range(50)],
                                  [("remote-experiment", "remote", B, "Loop1")]]
    if pending:
        scanner._load_running_experiments = lambda: []
    else:
        scanner._load_pending_capacity_experiments = lambda: []
    checked = []

    async def consume(exp, **kwargs):
        checked.append(exp)
        return {"status": "running"}

    monkeypatch.setattr(router_qe, "_run_experiment_unified" if pending else "reconcile_experiment_run_status", consume)
    stats = asyncio.run(scanner.scan_once())
    assert checked == ["remote-experiment"] and stats["recovery_held"] == 50
    assert cursor.execute.call_args.args[1] == (50, 50)


def test_p1_05_qelt_keyset_skips_held_page():
    from backend.services.quantevolver.long_trend_evaluation_control_repository import (
        QELongTrendEvaluationControlRepository,
    )

    g12.ledger.observe(reason="READ_ONLY")
    cursor = MagicMock()
    connection = MagicMock()
    connection.__enter__.return_value.cursor.return_value.__enter__.return_value = cursor
    control = QELongTrendEvaluationControlRepository()
    control._connection = lambda **kw: connection
    control.ensure_schema_ready = lambda: None
    first_page = [trend_row(evaluation_id=str(i)) for i in range(50)]
    remote = trend_row(node_id="other", evaluation_id="remote", request_json={},
                       platform_delivery_status_json={"worker": "not_submitted", "cas": "awaiting_data"})
    cursor.fetchall.side_effect = [first_page, [remote]]
    control.bind_available_archive_run = Mock(return_value=remote)
    results = asyncio.run(trend_service(control).reconcile_nonterminal(limit=50))
    assert len(results) == 51 and all(r["status"] == "UNKNOWN" for r in results[:50])
    assert results[-1]["status"] == "awaiting_data"
    control.bind_available_archive_run.assert_called_once_with("remote")
    assert cursor.execute.call_args.args[1][1:] == (OLD, "49", 50)


def test_p1_06_contract_loss_after_restart_is_not_legacy(monkeypatch):
    client = ComputeNodeClient(URL)
    transport(monkeypatch, health=HEALTH, status=dict(HEALTH, admission_held=False))
    assert not asyncio.run(client.probe_health())["admission_held"]
    monkeypatch.setattr(g12, "ledger", g12.Ledger(g12.ledger.path))
    transport(monkeypatch, health=HEALTH)
    result = asyncio.run(client.probe_health())
    assert result["admission_held"] and result["reason"] == "RECOVERY_CONTRACT_LOST"
    with pytest.raises(g12.Held):
        asyncio.run(client.create_task({}))


def test_p0_03_automatic_resource_scan_excludes_local_on_first_probe(monkeypatch):
    from backend.services.quantevolver.qe_resource_phase_service import QEResourcePhaseService

    calls = mock_node(monkeypatch, lambda req: pytest.fail(req.url.path), dict(HEALTH, admission_held=True))
    workspace(monkeypatch)
    service = QEResourcePhaseService()
    service.ensure_schema_ready = Mock()
    conn = MagicMock()
    cursor = conn.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (1,)
    cursor.rowcount = 0
    service._connection = lambda **kw: conn
    assert service.reconcile_automatic_terminal_sessions() == 0
    assert calls[0] == ("GET", "/health")
    assert "AND s.node_id <> 'wsl2-5080'" in cursor.execute.call_args.args[0]


@pytest.mark.parametrize("changed", [False, True])
def test_p0_04_bound_qelt_post_requires_exact_original_request(monkeypatch, changed):
    from backend.services.quantevolver.long_trend_evaluation_phase2 import _request_sha

    control = Mock()
    service = trend_service(control)
    row = trend_row(execution_environment_snapshot_id="synthetic", execution_environment_manifest_sha256="a"*64)
    row["request_json"]["evaluation_id"] = row["evaluation_id"]
    row["request_sha"] = _request_sha(row["request_json"])
    if changed:
        row["request_json"]["parent_task_id"] = B
    claimed = dict(row, owner_id=service.owner_id, row_version=2)
    control.list_nonterminal.return_value = [row]
    control.bind_available_archive_run.return_value = row
    control.claim.return_value = claimed
    control.transition.return_value = dict(claimed, row_version=3, status="submitting")
    service.secret_store.load.return_value = "synthetic"

    def answer(req):
        assert req.method == "POST"
        return dict(schema_version="qe_long_trend_job_receipt_v1", status="queued", duplicate_replay=False,
                    evaluation_id=row["evaluation_id"], job_id="job", task_id=A, loop_id="Loop1",
                    execution_environment_snapshot_id="synthetic", execution_environment_manifest_sha256="a"*64,
                    request_sha=row["request_sha"])

    calls = mock_node(monkeypatch, answer)
    workspace(monkeypatch)
    result = asyncio.run(service.reconcile_nonterminal())
    assert result[0]["status"] == ("UNKNOWN" if changed else "queued")
    assert sum(method == "POST" for method, _ in calls) == int(not changed)
    assert control.transition.call_count == (0 if changed else 2)
    assert service.resource_service.mark_session_submitted.call_count == int(not changed)
    if not changed:
        assert control.transition.call_args_list[0].kwargs["expected_statuses"] == ("queued",)
