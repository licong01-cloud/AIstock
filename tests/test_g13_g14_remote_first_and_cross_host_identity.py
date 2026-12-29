"""Offline G13/G14 contracts with real monthly files, receipts and immutable staging."""
from __future__ import annotations

import asyncio
from hashlib import sha256
import json
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pandas as pd
import pytest
from fastapi import HTTPException

from backend.routers import factor_correlation, factor_metrics
from backend.services import dispatch_service
from backend.services.quantevolver import factor_compute_preflight as checks
from backend.services.quantevolver import factor_identity as identity
from backend.services.quantevolver import node_execution, qe_batch_execution_policy as policy
from backend.services.quantevolver import official_factor_batch_compute_service as batch
from backend.services.quantevolver import task_admission as admission
from backend.services.quantevolver.factor_zero_base import INCIDENT
from backend.services.quantevolver.monthly_factor_plan import monthly_plan
from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS

R, W = admission.REMOTE, admission.LOCAL


def evidence():
    return dict(online=True, handler_available=True, code_match=True, manifest_match=True, dataset_readable=True,
                memory_available_mb=76 * 1024, vram_free_mb=5500, cpu_count=24,
                storage_writable=True, readback_verified=True, consumer_ready=True)


@pytest.mark.parametrize("task,options,first", [
    ("official_factor_full_compute", {}, R), ("correlation_compute", {}, R), ("fin_quant", {}, R),
    ("prediction_replay", {}, R), ("fin_factor", {}, R), ("fin_model", {"compute_device": "cpu"}, R),
    ("fin_model", {"required_vram_mb": 6144}, R), ("official_evaluation", {"compute_device": "cuda"}, R),
    ("fin_model", {}, W), ("qe_evolution", {}, W), ("model_training", {"required_vram_mb": 6145}, W),
])
def test_order(task, options, first):
    spec = admission.requirements(task, options)
    assert admission.candidate_nodes(spec, options)[0] == first
    if first == W:
        denied = admission.evaluate_candidate({"node_id": R}, spec, evidence())
        assert not denied["route_eligible"]
        assert "gpu_capacity_insufficient" in codes(denied)


def codes(row):
    return {reason["code"] for reason in row["blockers"]}


@pytest.mark.parametrize("change,reason,can_execute,can_publish", [
    (dict(handler_available=False), "handler_unavailable", False, True),
    (dict(worker_error="wsl_runtime_required"), "wsl_runtime_required", False, True),
    (dict(online=False), "scheduler_unreachable", False, True),
    (dict(dataset_readable=False), "dataset_unreadable", False, True),
    (dict(code_match=False), "worker_code_mismatch", False, True),
    (dict(manifest_match=False), "manifest_mismatch", False, True),
    (dict(memory_available_mb=256), "memory_insufficient", False, True),
    (dict(vram_free_mb=0), "vram_insufficient", False, True),
    (dict(vram_free_mb=None), "vram_free_mb_unverified", False, True),
    (dict(readback_verified=False), "publish_readback_unverified", True, False),
    (dict(storage_writable=False), "result_store_unavailable", True, False),
    (dict(consumer_ready=False), "downstream_consumer_unavailable", True, False),
])
def test_three_layers(change, reason, can_execute, can_publish):
    spec = admission.requirements("correlation_compute", dict(compute_device="cuda"))
    result = admission.evaluate_candidate({"node_id": R}, spec, evidence() | change)
    assert result["route_eligible"] and not result["admitted"]
    assert result["executable_verified"] is can_execute
    assert result["publish_readback_ready"] is can_publish
    assert reason in codes(result)


def test_dispatch_route_is_used_and_pins_never_fall_back(monkeypatch):
    from backend.services.dataset_release import active_task_binding

    svc = dispatch_service.DispatchService()
    monkeypatch.setattr(svc, "get_node", lambda key: dict(node_id=key))
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding",
                        lambda **kw: {"node_id": kw["node_id"]})
    observed = []

    async def observe(node, *_):
        observed.append(node["node_id"])
        return evidence() | dict(handler_available=node["node_id"] != R)

    monkeypatch.setattr(admission, "observe_node", observe)
    submit = AsyncMock(return_value={"task_id": "isolated"})
    monkeypatch.setattr(svc, "_create_rdagent_task", submit)
    request = dict(task_type="fin_quant", task_name="isolated")
    asyncio.run(svc.create_and_submit_task(request))
    assert observed == [R, W] and submit.await_args.args[1]["node_id"] == W
    observed.clear()
    with pytest.raises(admission.AdmissionError, match="no_verified") as failed:
        asyncio.run(svc.create_and_submit_task(dict(request, node_id=R)))
    assert observed == [R] and failed.value.detail["pinned"]
    assert "handler_unavailable" in codes(failed.value.detail["candidates"][0])
    with pytest.raises(admission.AdmissionError, match="bound_node_required"):
        asyncio.run(svc.create_and_submit_task(dict(request, payload={"cache_generation": uuid4().hex})))
    with pytest.raises(admission.AdmissionError, match="bound_node_mismatch"):
        asyncio.run(svc.create_and_submit_task(dict(request, node_id=W, dataset_binding={"node_id": R})))
    assert submit.await_count == 1


def test_balanced_batch_honors_explicit_and_frozen_model_pins():
    rows = policy.bind_batch_model_nodes(
        [{"model_id": "cpu", "node_id": W}, {"model_id": "cpu", "node_id": R},
         {"model_id": "gpu", "node_id": W}],
        available_nodes=[W, R], balanced=False,
        model_lookup=lambda key: {"model_type": "PTNN" if key == "gpu" else "LGBModel"})
    assert [r["node_id"] for r in rows] == [W, R, W]
    retained = policy.bind_batch_model_nodes(rows, available_nodes=[W, R], balanced=True,
                                            model_lookup=lambda key: {"model_type": "PTNN" if key == "gpu" else "LGBModel"})
    assert retained == rows
    with pytest.raises(ValueError, match="FROZEN_NODE_MISMATCH"):
        policy.bind_batch_model_nodes([dict(rows[0], dataset_binding={"node_id": R})],
                                      available_nodes=[W, R], balanced=True,
                                      model_lookup=lambda _: {"model_type": "LGBModel"})
    with pytest.raises(ValueError, match="MISMATCH"):
        policy.bind_batch_model_nodes([dict(rows[2], node_id=R)], available_nodes=[W, R],
                                     balanced=True, model_lookup=lambda _: {"model_type": "PTNN"})


def plan(node):
    root = "/srv/remote" if node == R else "/mnt/f/isolated"
    snapshot = dict(release_id="qe_hmm_full_v2_20261130", manifest_sha256="f003224d7c3c" + "a" * 52,
                    pit_version="v2", rule_digest="b" * 64, universe_key="canonical",
                    calendar_start="2018-01-01", start_date="2018-08-01", calendar_end="2026-11-30",
                    backtest_end="2026-11-30", authority_generation="same", pit_digest="c" * 64,
                    formal_digest="d" * 64, calendar_digest="e" * 64,
                    profile_sha256=sha256(root.encode()).hexdigest(), factor_data_dir=root + "/factor",
                    qlib_bin_path=root + "/qlib")
    return dict(monthly_plan(snapshot, {}), dataset_binding=dict(node_id=node, binding_sha256="a" * 64))


def catalog(n):
    return [dict(id=i, factor_name=f"factor_{i}", code_text=str(i), is_available=True,
                 code_text_hash=sha256(str(i).encode()).hexdigest()[:16]) for i in range(n)]


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    rows = catalog(3)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **k: rows)
    monkeypatch.setattr(checks, "active_compute", lambda *a: None)
    monkeypatch.setattr(node_execution, "preflight_task_candidates",
                        AsyncMock(side_effect=lambda task, req: dict(selected_node_id=req["node_id"])))
    for api in (factor_metrics, factor_correlation, checks):
        monkeypatch.setattr(api, "current_plan", lambda opts: plan(opts["node_id"]))
    for api in (factor_metrics, factor_correlation):
        monkeypatch.setattr(api, "_rows", lambda *a: rows[:20])
        monkeypatch.setattr(api, "_one", lambda *a: {"total": len(rows)})
    return rows


@pytest.mark.parametrize("api,request_type", [
    (factor_metrics, factor_metrics.FactorMetricsPlanRequest),
    (factor_correlation, factor_correlation.FactorCorrelationPlanRequest),
])
def test_606_dual_host_api_identity_and_read_only_history(tmp_path, isolated, api, request_type):
    isolated[:] = catalog(606)
    history = tmp_path / "monthly" / INCIDENT["binding"] / INCIDENT["version"] / "factor_values"
    history.mkdir(parents=True)
    original = history / "_meta.json"
    original.write_bytes(b"untouched")
    left = api.validate_inputs(request_type(node_id=W))["plan"]
    isolated.reverse()
    right = api.validate_inputs(request_type(node_id=R))["plan"]
    assert left["eligible_factor_count"] == right["eligible_factor_count"] == 606
    assert left["logical_binding_digest"].encode() == right["logical_binding_digest"].encode()
    # Also computed by the native Python 3.10.19 smoke for this synthetic fixture.
    assert left["logical_binding_digest"] == "8120e2fe3d231e520074d196f3a1b96305d3435f6b7216f08f1dd6cda187e46e"
    assert left["legacy_binding_digest"] == left["binding_digest"] != right["binding_digest"]
    assert left["host_runtime_binding"]["factor_data_dir"] != right["host_runtime_binding"]["factor_data_dir"]
    assert checks.generation_root({"binding_digest": INCIDENT["binding"]}) == history.parent.parent
    assert original.read_bytes() == b"untouched" and list(history.iterdir()) == [original]
    assert left["execution"] == right["execution"] == "TWAP"
    with pytest.raises(HTTPException) as denied:
        api.validate_inputs(request_type(node_id=R, source_binding_digest=left["binding_digest"],
                                         logical_binding_digest=left["logical_binding_digest"],
                                         cache_generation=uuid4().hex))
    assert denied.value.status_code == 409 and denied.value.detail["error_code"] == "cache_not_synchronized"


def test_factor_scheduler_resolves_remote_before_freezing_and_respects_existing_generation(isolated, monkeypatch):
    decisions = []

    async def choose(task, options):
        decisions.append(task)
        return dict(selected_node_id=R)

    monkeypatch.setattr(node_execution, "preflight_task_candidates", choose)
    monkeypatch.setattr(checks, "current_plan", lambda opts: plan(opts.get("node_id", W)))
    fresh = checks.batch_inputs({})
    assert fresh["monthly_binding"]["dataset_binding"]["node_id"] == R
    assert fresh["host_runtime_binding"]["node_id"] == R
    pinned = checks.batch_inputs(dict(node_id=W))
    assert pinned["host_runtime_binding"]["node_id"] == W
    root, _ = cache(isolated)
    bound = checks.batch_inputs({}, correlation=True)
    assert bound["host_runtime_binding"]["node_id"] == W and bound["cache_generation"] == root.parent.name
    assert decisions == ["official_factor_full_compute"]


def test_semantic_drift_invalidates_identity(isolated):
    frozen = plan(R)
    roster = identity.logical_roster(isolated)
    original = identity.batch_identity(frozen, roster)["logical_binding_digest"]
    for field in identity.LOGICAL_FIELDS:
        assert identity.batch_identity(dict(frozen, **{field: "changed"}), roster)["logical_binding_digest"] != original
    roster["2"][1] = "1" * 64
    assert identity.batch_identity(frozen, roster)["logical_binding_digest"] != original


def cache(rows, *, failed=False):
    original = plan(W)
    receipt = identity.batch_identity(original, identity.logical_roster(rows))
    root, previous = checks.stage_generation(original)
    version = root.parent.name
    calc = str(UUID(version))
    entries, metrics = {}, []
    for row in rows:
        name = row["factor_name"]
        if failed and name == "factor_2":
            entries[name] = dict(status="error", code_hash=row["code_text_hash"])
            continue
        pd.DataFrame({"x": [1., 2.]}).to_parquet(root / "single" / f"{name}.parquet")
        entries[name] = dict(factor_id=str(row["id"]), code_hash=row["code_text_hash"], status="ok",
                             binding_digest=original["binding_digest"], calc_batch_id=calc,
                             window_train_start=original["start_date"], window_backtest_end=original["backtest_end"],
                             moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION)
        metrics.extend(dict(factor_name=name, eval_window=w) for w in EVAL_WINDOWS)
    checks.write_index(root / "_meta.json", {"factors": entries, "snapshot_status": "pending" if failed else "complete"})
    checks.stage_metrics(original, root, list(entries), metrics, calc, "worker", identity=receipt)
    options = dict(node_id=R, source_binding_digest=original["binding_digest"], cache_generation=version,
                   logical_binding_digest=receipt["logical_binding_digest"])
    if failed:
        options.update(resumed_from_task_id="dispatch", source_attempt_id="worker")
    else:
        checks.publish_generation(original, root, previous)
    return root, options


def test_published_correlation_and_worker_readback(isolated):
    root, options = cache(isolated)
    result = factor_correlation.validate_inputs(factor_correlation.FactorCorrelationPlanRequest(**options))
    assert result["ok"]
    bound = checks.batch_inputs(options, correlation=True)
    assert bound["monthly_binding"]["dataset_binding"]["node_id"] == R
    assert identity.cache_plan(bound)["binding_digest"] == options["source_binding_digest"]
    assert checks.batch_inputs(options)["factor_names"] == []
    with pytest.raises(identity.BindingConflict, match="logical_binding_mismatch"):
        checks.batch_inputs(dict(options, logical_binding_digest="b" * 64))
    with pytest.raises(identity.BindingConflict, match="cross_host_force"):
        checks.batch_inputs(dict(options, force=True))
    checks.write_index(root.parent.parent / "current.json", {"version": uuid4().hex})
    with pytest.raises(identity.BindingConflict, match="generation_mismatch"):
        identity.cache_plan(bound)
    checks.write_index(root.parent.parent / "current.json", {"version": root.parent.name})
    (root / "single/factor_1.parquet").write_bytes(b"tampered")
    with pytest.raises(identity.BindingConflict, match="cache_readback_failed"):
        identity.cache_plan(bound)


def test_indexed_failure_only_resumes_exact_delta(isolated):
    root, options = cache(isolated, failed=True)
    bound = checks.batch_inputs(options)
    assert bound["factor_names"] == ["factor_2"]
    pinned = identity.cache_plan(bound)
    assert pinned["binding_digest"] == options["source_binding_digest"] != plan(R)["binding_digest"]
    stage, previous = checks.stage_generation(pinned, "worker", frozen_source=bound["source_cache"])
    assert previous is None and stage != root
    assert (stage / "single/factor_0.parquet").read_bytes() == (root / "single/factor_0.parquet").read_bytes()
    with pytest.raises(identity.BindingConflict, match="frozen_cache_changed"):
        identity.cache_plan(dict(bound, factor_names=[]))
    with pytest.raises(identity.BindingConflict, match="correlation_requires_publication"):
        checks.batch_inputs(options, correlation=True)
    marker = checks.attempt_path(pinned, "worker")
    checks.write_index(marker, dict(json.loads(marker.read_bytes()), version=uuid4().hex))
    with pytest.raises(identity.BindingConflict, match="resume_generation_mismatch"):
        identity.cache_plan(bound)


@pytest.mark.parametrize("task", ["official_factor_full_compute", "correlation_compute"])
def test_transaction_locks_same_logical_domain_and_blocks_cross_node_duplicate(isolated, task):
    _, options = cache(isolated)
    payload = checks.batch_inputs(options, correlation=True)
    locks = []
    for node in (W, R):
        cur = Mock()
        cur.fetchone.return_value = dict(task_id="already", status="running", node_id=W, remote_task_id="1")
        with pytest.raises(checks.ComputeConflict) as denied:
            checks.lock_compute_submission(cur, node, dict(payload, monthly_binding=plan(node)), task_type=task)
        assert denied.value.conflict["error_code"] == "logical_batch_already_submitted"
        lock, query = cur.execute.call_args_list
        assert "pg_advisory_xact_lock" in lock.args[0]
        assert "logical_binding_digest" in query.args[0] and "WHERE node_id =" not in query.args[0]
        locks.append(lock.args[1])
    assert locks[0] == locks[1]


def test_publication_cannot_replace_same_or_newer_generation(isolated):
    root, _ = cache(isolated)
    with pytest.raises(ValueError):
        checks.publish_generation(plan(W), root, root)
    other, _ = checks.stage_generation(plan(W))
    with pytest.raises(ValueError, match="concurrent"):
        checks.publish_generation(plan(W), other, None)
    assert checks.published_root(plan(W)) == root


def test_subset_promotion_seals_the_full_cache_identity(isolated):
    from types import SimpleNamespace

    old, options = cache(isolated)
    frozen = plan(W)
    fresh, previous = checks.stage_generation(frozen)
    assert previous == old
    before = (old / "_meta.json").read_bytes()
    entry = json.loads(before)["factors"]["factor_0"]
    subset = identity.batch_identity(frozen, identity.logical_roster(isolated[:1]))
    checks.stage_metrics(frozen, fresh, ["factor_0"], [
        dict(factor_name="factor_0", eval_window=w) for w in EVAL_WINDOWS
    ], entry["calc_batch_id"], "subset", identity=subset)
    service = batch.OfficialFactorBatchComputeService()
    service._monthly, service._generation_dir = frozen, fresh
    outcome = service._promote_snapshot_if_ready(
        overall_success=True, cfg=SimpleNamespace(task_id="subset", factor_data_dir=frozen["factor_data_dir"]),
        eligible_names=["factor_0"], start_date=frozen["start_date"], end_date=frozen["backtest_end"],
        universe_meta={}, base_cache_manifest={}, qlib_bin_path=None)
    assert outcome["status"] == "promoted"
    checks.publish_generation(frozen, fresh, previous)
    marker = json.loads(checks.attempt_path(frozen, "subset").read_bytes())
    assert marker["logical_binding_digest"] == subset["logical_binding_digest"] != options["logical_binding_digest"]
    options["cache_generation"] = fresh.parent.name
    assert checks.batch_inputs(options, correlation=True)["logical_binding_digest"] == options["logical_binding_digest"]
    assert (old / "_meta.json").read_bytes() == before


def test_native_replica_does_not_accept_an_index_without_values(isolated, tmp_path):
    from backend.services.quantevolver.task_runtime_probe import verify_replica

    root, options = cache(isolated)
    ref = (root.parent / "published.json").relative_to(tmp_path)
    expected = sha256((tmp_path / ref).read_bytes()).hexdigest()
    assert verify_replica(tmp_path, ref) == expected
    (root / "single/factor_1.parquet").write_bytes(b"")
    with pytest.raises(ValueError, match="readback_failed"):
        verify_replica(tmp_path, ref)
    with pytest.raises(identity.BindingConflict, match="cache_readback_failed"):
        checks.batch_inputs(options, correlation=True)


def test_cross_host_resume_verifies_original_worker_and_locks_failed_row(isolated, monkeypatch):
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler

    _, options = cache(isolated, failed=True)
    source = plan(W)
    target = plan(R)
    bound = checks.batch_inputs(options)
    scheduler = FactorMetricsScheduler()
    payload = scheduler._build_official_full_compute_payload(
        factor_names=bound["factor_names"], options=bound, max_workers=1, timeout_per_factor=60)
    payload.update(task_id="new-attempt")
    original_payload = dict(bound, task_id="worker", monthly_binding=source, factor_names=[
        r["factor_name"] for r in isolated], resumed_from_task_id=None)
    original_payload.pop("source_cache")
    original_payload.update(identity.batch_identity(source, identity.logical_roster(isolated)))
    original = dict(node_id=W, task_id="dispatch", remote_task_id="remote-source", status="failed",
                    task_type="official_factor_full_compute",
                    config=dict(payload=original_payload, dataset_binding=source["dataset_binding"]))
    svc = dispatch_service.DispatchService()
    monkeypatch.setattr(svc, "get_task", lambda _: original)
    monkeypatch.setattr(dispatch_service, "_freeze_dispatch_dataset_binding", lambda **kw: kw["frozen_binding"])
    monkeypatch.setattr(dispatch_service, "frozen_dataset_environment", lambda *_: {
        "QE_QLIB_DATA_PATH": target["qlib_bin_path"], "RDAGENT_FACTOR_DATA_WSL": target["factor_data_dir"]})
    client = Mock()
    client.get_scheduler_task = AsyncMock(return_value={
        "task": dict(id="remote-source", status="fail", payload=original_payload)})
    lookup = Mock(return_value=client)
    monkeypatch.setattr(svc, "get_node_client", lookup)
    req = dict(task_type="official_factor_full_compute", task_name="isolated", payload=payload,
               dataset_binding=target["dataset_binding"])
    node = dict(node_id=R, api_base_url="isolated")
    cur = Mock()
    cur.fetchone.side_effect = [None, None, {"task_id": "dispatch"}]

    class InsertVerified(Exception):
        pass

    def check_insert(data):
        assert data["node_id"] == R and data["retry_source"] == original
        attempted = data["config"]["payload"]
        assert attempted["resume_attempt_id"] == "worker" and attempted["factor_names"] == ["factor_2"]
        checks.lock_compute_submission(cur, R, attempted, original)
        assert "FOR UPDATE" in cur.execute.call_args.args[0]
        assert cur.execute.call_args.args[1][1] == W
        raise InsertVerified()

    monkeypatch.setattr(svc, "_insert_task", check_insert)
    with pytest.raises(InsertVerified):
        asyncio.run(svc._create_custom_task(req, node))
    lookup.assert_called_once_with(W)
    client.get_scheduler_task.assert_awaited_once_with("remote-source")
    client.get_scheduler_task.return_value["task"]["status"] = "running"
    with pytest.raises(ValueError, match="unverified native failure"):
        asyncio.run(svc._create_custom_task(req, node))


def test_live_adapter_reads_registered_node_dataset_and_actual_result_contract(monkeypatch):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from backend.infra import compute_node_client
    from backend.services.quantevolver import qe_workspace_client

    @asynccontextmanager
    async def workspace(node):
        yield SimpleNamespace(
            get_dataset_identity=AsyncMock(return_value=SimpleNamespace(complete=True, dataset={
                "resolved_node_id": node, "resolved_data_root_uri": "/snapshot", "dataset_manifest_sha256": "a" * 64})),
            get_execution_environment=AsyncMock(return_value=SimpleNamespace(
                execution_environment_manifest_sha256="b" * 64)))

    monkeypatch.setattr(qe_workspace_client.QEWorkspaceClient, "for_node", workspace)
    client = Mock()
    client.probe_health = AsyncMock(return_value={"online": True, "handlers": ["fin_quant"]})
    client.list_scheduler_tasks = AsyncMock(return_value={"items": [
        dict(task_type="fin_quant", id=7, status="success", rdagent_log_dir="workspace")]})
    client.get_scheduler_task = AsyncMock(return_value={"task": dict(rdagent_log_dir="workspace")})
    client.get_rdagent_loops = AsyncMock(return_value={"loops": [dict(ic=0.0)]})
    monkeypatch.setattr(compute_node_client, "ComputeNodeClient", lambda _: client)
    monkeypatch.setattr(admission, "native_observation", lambda *_: dict(
        code_sha256=admission.code_digest("fin_quant"), memory_available_mb=76000, cpu_count=24,
        handler_available=True, storage_writable=True))
    node = dict(node_id=R, api_base_url="isolated", capabilities=["fin_quant"])
    spec = admission.requirements("fin_quant", {})
    envelope = dict(binding=dict(candidate_root="/snapshot"), dataset_manifest_sha256="a" * 64)
    obs = asyncio.run(admission.observe_node(node, spec, envelope, {}))
    assert admission.evaluate_candidate(node, spec, obs)["admitted"]
    client.get_rdagent_loops.return_value = {"loops": []}
    envelope["dataset_manifest_sha256"] = "c" * 64
    obs = asyncio.run(admission.observe_node(node, spec, envelope, {}))
    assert {"manifest_mismatch", "publish_readback_unverified"} <= codes(
        admission.evaluate_candidate(node, spec, obs))
