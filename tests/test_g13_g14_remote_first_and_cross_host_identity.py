"""Offline G13/G14 contracts with real monthly files, receipts and immutable staging."""
from __future__ import annotations

import asyncio
from hashlib import sha256
from pathlib import Path
import numpy as np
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
from backend.services.quantevolver.node_execution import preflight_task_candidates
from backend.services.quantevolver import official_factor_batch_compute_service as batch
from backend.services.quantevolver import task_admission as admission
from backend.services.quantevolver.factor_zero_base import INCIDENT
from backend.services.quantevolver.monthly_factor_plan import monthly_plan
from backend.services.quantevolver.qe_eval_v2_metric_engine import EVAL_WINDOWS

R, W = admission.REMOTE, admission.LOCAL


def serving_worker(client):
    from types import SimpleNamespace

    client.get_system_metrics = AsyncMock(return_value=dict(
        versions=dict(rdagent_commit="a"*7, python_version="3.10"), running_tasks=[]))
    response = Mock()
    response.json.return_value = dict(ok=True, repo_root="/release/" + "a"*40,
                                      log_root="/state/log", workspace_root="/state/workspace")
    client.proxy_request = AsyncMock(return_value=response)
    return SimpleNamespace(execution_environment_manifest_sha256="b"*64,
                           manifest=dict(os=dict(release="kernel"), python=dict(version="3.10")))


def release_proof(kind):
    return dict(release="a"*40, kernel="kernel", python="3.10", release_sha256=admission.WORKER_DIGESTS[kind],
                runner_root="/project", interpreter="/bin/python")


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


def cache(rows, *, failed=False, failed_name="factor_2", worker="worker", producer=W, consumer=R):
    original = plan(producer)
    receipt = identity.batch_identity(original, identity.logical_roster(rows))
    root, previous = checks.stage_generation(original)
    version = root.parent.name
    calc = str(UUID(version))
    entries, metrics = {}, []
    for row in rows:
        name = row["factor_name"]
        if failed and (name in failed_name if isinstance(failed_name, set) else name == failed_name):
            entries[name] = dict(status="error", code_hash=row["code_text_hash"])
            continue
        pd.DataFrame({"x": [1., 2.]}).to_parquet(root / "single" / f"{name}.parquet")
        entries[name] = dict(factor_id=str(row["id"]), code_hash=row["code_text_hash"], status="ok",
                             binding_digest=original["binding_digest"], calc_batch_id=calc,
                             window_train_start=original["start_date"], window_backtest_end=original["backtest_end"],
                             moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION)
        metrics.extend(dict(factor_name=name, eval_window=w) for w in EVAL_WINDOWS)
    checks.write_index(root / "_meta.json", {"factors": entries, "snapshot_status": "pending" if failed else "complete"})
    checks.stage_metrics(original, root, list(entries), metrics, calc, worker, identity=receipt)
    options = dict(node_id=consumer, source_binding_digest=original["binding_digest"], cache_generation=version,
                   logical_binding_digest=receipt["logical_binding_digest"])
    if failed:
        options.update(resumed_from_task_id="dispatch", source_attempt_id=worker)
    else:
        checks.publish_generation(original, root, previous)
    return root, options


@pytest.mark.parametrize("producer,consumer", [(W, R), (R, W)])
def test_ssh_generation_promoted_and_consumed_across_hosts(isolated, tmp_path, monkeypatch, producer, consumer):
    import io
    import json
    from backend.services.quantevolver import compute_generation_transfer as xfer
    from backend.services.quantevolver.monthly_factor_plan import preview

    root, options = cache(isolated, producer=producer, consumer=consumer)
    source = plan(producer)
    request = dict(monthly_binding=source, task_id="worker", cache_generation=None, **preview(source),
                   factor_names=[row["factor_name"] for row in isolated],
                   definitions={str(row["id"]): {"digest": row["code_text_hash"]} for row in isolated},
                   **identity.batch_identity(source, identity.logical_roster(isolated)))
    stream = io.BytesIO()
    version = root.parent.name
    binding = source["binding_digest"]
    worker = request["task_id"]
    logical = request["logical_binding_digest"]
    # Reproduce the final attempt seal written by the controller-facing worker after staging.
    marker = checks.attempt_path(source, worker)
    attempt = json.loads(marker.read_bytes())
    attempt.update(publish_only=sorted(request["factor_names"]),
                   publication_meta_sha256=json.loads((root.parent / "published.json").read_bytes())["meta_sha256"])
    checks.write_index(marker, attempt)
    proof = xfer.export_monthly(batch.OFFICIAL_FACTOR_CACHE_ROOT, binding, version, worker, logical, stream)
    controller = tmp_path / "isolated_consumer"
    controller.mkdir()
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", controller)
    monkeypatch.setattr(xfer, "require_controller", lambda: None)
    result = dict(success=True, worker_task_id=worker, binding_digest=binding, published_generation=version,
                  requested_factors=request["factor_names"],
                  cache_generation=version, calc_batch_id=str(UUID(version)), execution_binding_digest=binding,
                  host_runtime_binding=request["host_runtime_binding"], logical_binding_digest=logical)
    for defect in (dict(host_runtime_binding={}), dict(requested_factors=[]),
                   dict(requested_factors=request["factor_names"][:-1]),
                   dict(requested_factors=request["factor_names"] * 2)):
        stream.seek(0)
        with pytest.raises(ValueError):
            xfer.import_publication(stream, proof, request, dict(result, **defect), max_bytes=1024**2)
        assert not checks.published_root(source)
        assert not checks.attempt_path(source, worker).exists()
        assert not (checks.generation_root(source) / version).exists()
    stream.seek(0)
    xfer.import_publication(stream, proof, request, result, max_bytes=1024**2)
    delivered = checks.published_root(source)
    assert delivered.parent.name == version
    before = {p: sha256(p.read_bytes()).digest() for p in checks.generation_root(source).rglob("*") if p.is_file()}
    for defect in (dict(host_runtime_binding=dict(node_id="unbound")), dict(requested_factors=[])):
        stream.seek(0)
        with pytest.raises(ValueError):
            xfer.import_publication(stream, proof, request, dict(result, **defect), max_bytes=1024**2)
        assert checks.published_root(source) == delivered
        assert all(sha256(p.read_bytes()).digest() == seal for p, seal in before.items())
    assert json.loads((delivered.parent / "published.json").read_bytes())["version"] == version
    checks.verify_terminal_publication(checks.metric_publication_expectation(request), result)
    projected = checks.batch_inputs(options, correlation=True)
    assert identity.cache_plan(projected)["binding_digest"] == binding
    assert projected["cache_generation"] == version
    assert request["monthly_binding"]["dataset_binding"]["node_id"] == producer
    assert projected["monthly_binding"]["dataset_binding"]["node_id"] == consumer
    values = [pd.read_parquet(delivered / "single" / f"{name}.parquet").iloc[:, 0]
              for name in projected["factor_names"]]
    assert pd.concat(values, axis=1).corr(method="spearman").eq(1).all().all()
    assert len(list(checks.metric_rows(delivered))) == len(EVAL_WINDOWS) * len(isolated)
    (delivered / "single/factor_1.parquet").write_bytes(b"corrupt")
    with pytest.raises(identity.BindingConflict, match="cache_readback_failed"):
        identity.cache_plan(projected)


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
    cur.fetchone.side_effect = [None, None, None, {"task_id": "dispatch"}]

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
                "resolved_node_id": node, "cutoff_trade_date": "20261130", "resolved_data_root_uri": "/snapshot",
                "dataset_manifest_sha256": "a" * 64})),
            get_execution_environment=AsyncMock(return_value=environment))

    monkeypatch.setattr(qe_workspace_client.QEWorkspaceClient, "for_node", workspace)
    client = Mock()
    environment = serving_worker(client)
    client.probe_health = AsyncMock(return_value={"online": True, "status": "ok", "handlers": ["fin_quant"]})
    client.list_scheduler_tasks = AsyncMock(return_value={"items": [
        dict(task_type="fin_quant", id=7, status="success", rdagent_log_dir="workspace")]})
    client.get_scheduler_task = AsyncMock(return_value={"task": dict(rdagent_log_dir="workspace")})
    client.get_rdagent_loops = AsyncMock(return_value={"loops": [dict(ic=0.0)]})
    monkeypatch.setattr(compute_node_client, "ComputeNodeClient", lambda _: client)
    monkeypatch.setattr(admission, "native_observation", lambda *_: dict(
        code_sha256=admission.code_digest("fin_quant"), memory_available_mb=76000, cpu_count=24,
        handler_available=True, storage_writable=True, cli_path="/home/worker/miniconda3/envs/rdagent-gpu/bin/rdagent",
        **release_proof("fin_quant")))
    node = dict(node_id=R, api_base_url="isolated", capabilities=["fin_quant"], linux_home="/home/worker")
    spec = admission.requirements("fin_quant", {})
    envelope = dict(binding=dict(candidate_root="/snapshot"), cutoff="2026-11-30", dataset_manifest_sha256="a" * 64)
    obs = asyncio.run(admission.observe_node(node, spec, envelope, {}))
    assert admission.evaluate_candidate(node, spec, obs)["admitted"]
    client.get_rdagent_loops.return_value = {"loops": []}
    envelope["dataset_manifest_sha256"] = "c" * 64
    obs = asyncio.run(admission.observe_node(node, spec, envelope, {}))
    assert {"manifest_mismatch", "publish_readback_unverified"} <= codes(
        admission.evaluate_candidate(node, spec, obs))


def frozen_envelope(generation="G-a", node=W, consumer="unified_backtest"):
    from backend.services.dataset_release.active_task_binding import freeze_active_dataset_task_binding

    return freeze_active_dataset_task_binding(consumer_id=consumer, node_id=node, resolver=lambda **scope: dict(
        **scope, schema_version="aistock_active_dataset_consumer_binding_v1", generation=generation,
        candidate_root="/snapshot", release_id="release", cutoff="2026-11-30", resolved_once=True,
        legacy_fallback=False, profile_sha256="a" * 64, dataset_manifest_sha256=sha256(generation.encode()).hexdigest()))


@pytest.mark.parametrize("location", ["top", "payload", "monthly", "bound", "automatic"])
def test_r1_01_request_preflight_insert_and_rotation(monkeypatch, location):
    from backend.routers import dispatch
    from backend.services.dataset_release import active_task_binding

    original = frozen_envelope()
    svc = dispatch._svc
    monkeypatch.setattr(svc, "get_node", lambda n: dict(node_id=n, api_base_url="offline",
                                                         workspace_base="/home/test/work"))
    rotated = frozen_envelope("G-b")
    bindings = {W: original, R: frozen_envelope(node=R)}
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding",
                        lambda **kw: bindings[kw["node_id"]])
    active = [original]
    monkeypatch.setattr(dispatch_service, "freeze_optional_active_dataset_task_binding", lambda **kw: active[0])
    observed = []

    async def observe(node, spec, envelope, options):
        observed.append(envelope)
        return evidence() | dict(online=node["node_id"] == W)

    monkeypatch.setattr(admission, "observe_node", observe)
    insert = Mock(side_effect=RuntimeError("isolated insert"))
    monkeypatch.setattr(svc, "_insert_task", insert)
    submit = AsyncMock()
    monkeypatch.setattr(dispatch_service.ComputeNodeClient, "create_task", submit)
    inputs = dict(task_type="fin_quant", task_name="pinned")
    if location == "top":
        inputs.update(dataset_binding=original, cache_generation="cache")
    elif location == "payload":
        inputs.update(payload=dict(dataset_binding=original))
    elif location == "monthly":
        inputs.update(payload=dict(monthly_binding=dict(dataset_binding=original)))
    elif location == "bound":
        inputs.update(bound_node_id=W)
    req = dispatch.TaskCreateRequest(**inputs)
    preflight = asyncio.run(dispatch.preflight_task(req))
    assert preflight["dataset_binding"] == original and preflight["selected_node_id"] == W
    if location != "automatic":
        assert preflight["pinned"] and observed == [original]
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(svc.create_and_submit_task(req.model_dump(exclude_none=True)))
    record = insert.call_args.args[0]
    assert record["node_id"] == W and record["config"]["dataset_binding"] == original
    assert record["env_overrides"]["AISTOCK_DATASET_GENERATION"] == "G-a"
    if location == "top":
        assert record["config"]["cache_generation"] == "cache"
    insert.reset_mock()
    active[0] = rotated
    with pytest.raises(ValueError, match="DATASET_BINDING_NOT_ACTIVE"):
        asyncio.run(svc.create_and_submit_task(req.model_dump(exclude_none=True)))
    insert.assert_not_called()
    submit.assert_not_awaited()


def test_r1_01_conflicts_and_unowned_binding_never_insert(monkeypatch):
    from backend.routers import dispatch

    insert = Mock()
    monkeypatch.setattr(dispatch._svc, "_insert_task", insert)
    for fields in (dict(cache_generation="cache"), dict(bound_node_id=R, payload=dict(dataset_binding=frozen_envelope())),
                   dict(dataset_binding=frozen_envelope(), payload=dict(monthly_binding=dict(
                       dataset_binding=frozen_envelope("G-b")))),
                   dict(bound_node_id=W, cache_generation="A", payload=dict(cache_generation="B")),
                   dict(dataset_binding={})):
        req = dispatch.TaskCreateRequest(task_name="isolated", task_type="fin_quant", **fields)
        for route in (dispatch.preflight_task, dispatch.create_task):
            with pytest.raises(HTTPException) as denied:
                asyncio.run(route(req))
            assert denied.value.status_code == 409
    insert.assert_not_called()


@pytest.mark.parametrize("task", ["fin_quant", "official_factor_full_compute"])
def test_r1_03_profile_path_is_not_admission(monkeypatch, task):
    from backend.services.dataset_release import active_task_binding

    svc = dispatch_service.DispatchService()
    monkeypatch.setattr(svc, "get_node", lambda n: dict(node_id=n, status="offline"))
    envelope = frozen_envelope(consumer=dispatch_service._TASK_TYPE_DATASET_CONSUMER[task])
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding", lambda **kw: envelope)
    insert = Mock()
    monkeypatch.setattr(svc, "_insert_task", insert)
    request = dict(task_type=task, task_name="unverified", node_id=W, payload=dict(dataset_profile_path="/audit"))
    preview = asyncio.run(svc.plan_task(request))
    with pytest.raises(admission.AdmissionError, match="no_verified_execution_node") as denied:
        asyncio.run(svc.create_and_submit_task(request))
    assert denied.value.detail["candidates"] == preview["candidates"]
    assert "node_offline" in codes(preview["candidates"][0])
    monkeypatch.setattr(svc, "get_node", lambda n: dict(node_id=n))
    monkeypatch.setattr(admission, "observe_node", AsyncMock(return_value=evidence()))
    with pytest.raises(admission.AdmissionError, match="historical_profile_unverified"):
        asyncio.run(svc.create_and_submit_task(request))
    insert.assert_not_called()


def test_r1_03_verified_historical_profile_checks_failed_source_and_owner(monkeypatch):
    svc = dispatch_service.DispatchService()
    monkeypatch.setattr(svc, "get_node", lambda n: dict(node_id=n))
    monkeypatch.setattr(admission, "observe_node", AsyncMock(return_value=evidence()))
    envelope = frozen_envelope(consumer="factor_research")
    profile = "/validated"
    payload = dict(dataset_profile_path=profile, dataset_profile_sha256=envelope["profile_sha256"],
                   factor_names=["a"], end_date=envelope["cutoff"], start_date="2018-08-01")
    task = dict(task_type="official_factor_full_compute", task_id="prior", remote_task_id="9", status="failed",
                node_id=W, config=dict(payload=payload, dataset_binding=envelope))
    monkeypatch.setattr(svc, "get_task", lambda _: task)
    request = dict(task_type=task["task_type"], task_name="retry", node_id=W, dataset_binding=envelope,
                   payload=dict(payload, resumed_from_task_id="prior"), _verified_profile=(profile, envelope))
    insert = Mock(side_effect=RuntimeError("isolated insert"))
    monkeypatch.setattr(svc, "_insert_task", insert)
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(svc.create_and_submit_task(request))
    assert insert.call_args.args[0]["config"]["dataset_binding"] == envelope
    task["node_id"] = R
    with pytest.raises(admission.AdmissionError, match="historical_source_mismatch"):
        asyncio.run(svc.create_and_submit_task(request))
    insert.assert_called_once()


def test_r1_04_05_live_handler_and_normalized_cutoff(monkeypatch, tmp_path):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from backend.infra import compute_node_client
    from backend.services.quantevolver import qe_workspace_client

    envelope = frozen_envelope(consumer="factor_research")
    data = dict(deployment_snapshot_id="s", dataset_manifest_sha256=envelope["dataset_manifest_sha256"],
                cutoff_trade_date="20261130", qlib_calendar_sha256="c"*64, qlib_instruments_sha256="d"*64,
                st_pit_snapshot_id="s", st_pit_manifest_sha256="e"*64, resolved_node_id=W,
                resolved_data_root_uri="/snapshot")
    client = Mock()
    health = dict(online=True, handlers=["official_evaluation"])
    environment = serving_worker(client)
    client.probe_health = AsyncMock(return_value=health)
    client.list_scheduler_tasks = AsyncMock(return_value=dict(items=[dict(task_type="official_evaluation",
                                                                         status="success")]))
    monkeypatch.setattr(compute_node_client, "ComputeNodeClient", lambda _: client)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    monkeypatch.setenv("AISTOCK_COMPUTE_NODE_ID", W)

    @asynccontextmanager
    async def workspace(node):
        snapshot = qe_workspace_client.QEWorkspaceClient._parse_dataset_identity(dict(
            schema_version="qe_dataset_identity_v1", complete=True, missing=[], acquisition_suggestions=[],
            reason_code=None, dataset=data))
        yield SimpleNamespace(get_dataset_identity=AsyncMock(return_value=snapshot),
                              get_execution_environment=AsyncMock(return_value=environment))

    monkeypatch.setattr(qe_workspace_client.QEWorkspaceClient, "for_node", workspace)
    task = "official_factor_full_compute"
    stat = tmp_path.stat()
    native = dict(handler_available=True, isolation_verified=True, memory_available_mb=76000, cpu_count=24,
                  storage_writable=True, code_sha256=admission.code_digest(task), cache_path=str(tmp_path),
                  **release_proof("custom"),
                  cache_stat=[stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns])
    monkeypatch.setattr(admission, "native_observation", lambda *_: native)
    node = dict(node_id=W, api_base_url="isolated")
    spec = admission.requirements(task, {})

    def check(**options):
        return admission.evaluate_candidate(node, spec, asyncio.run(admission.observe_node(node, spec, envelope, options)))

    assert "scheduler_unreachable" in codes(check())
    client.list_scheduler_tasks.assert_not_awaited()
    health["status"] = "ok"
    assert check()["admitted"]
    data["cutoff_trade_date"] = "2026-10-30"
    assert "dataset_cutoff_mismatch" in codes(check())
    data["cutoff_trade_date"] = "invalid"
    assert "dataset_cutoff_unverified" in codes(check())
    data.pop("cutoff_trade_date")
    assert "dataset_cutoff_unverified" in codes(check())
    data["cutoff_trade_date"] = "2026-11-30"
    assert "execution_environment_mismatch" in codes(check(execution_environment_manifest_sha256="0"*64))
    health.pop("handlers")
    assert check()["admitted"]
    client.list_scheduler_tasks.assert_awaited()
    client.proxy_request.assert_awaited()
    health["handlers"] = []
    assert "handler_unavailable" in codes(check())
    health["handlers"] = ["official_evaluation"]
    native["code_sha256"] = "changed"
    assert "worker_code_mismatch" in codes(check())
    native.pop("isolation_verified")
    assert "isolation_capacity_unverified" in codes(check())


def test_r1_05_worker_lease_limit_pressure_and_recovery(monkeypatch, tmp_path):
    from backend.services.quantevolver import qe_wsl_workload_guard as guard, task_runtime_probe as probe

    state = tmp_path / "aistock-qe-memory"
    state.mkdir()
    monkeypatch.setattr(probe.os, "getuid", lambda: state.stat().st_uid, raising=False)
    group = "/user.slice/test/qe-training.slice"
    unit = dict(ActiveState="active", LoadState="loaded", MemoryHigh="infinity", ControlGroup=group,
                MemoryMax=str(guard.MEMORY_BYTES), MemorySwapMax=str(guard.SWAP_BYTES))
    monkeypatch.setattr(guard, "show_unit", lambda *a: unit)
    snapshot = dict(available=56*guard.GIB, swap_free=64*guard.GIB, training_memory=0, training_swap=0,
                    memory_full_avg10=0, io_full_avg10=0)
    monkeypatch.setattr(guard, "memory_snapshot", lambda path: snapshot)
    path = state / "leases.json"
    records = {str(i): dict(pid=900000+i, start="0", unit="job", kind="cpu",
                            peak_bytes=guard.PEAK_BYTES["cpu"]) for i in range(4)}
    checks.write_index(path, records)
    before = path.read_bytes()
    assert probe.isolation_reason(tmp_path, guard.OFFICIAL) == "job_limit"
    assert path.read_bytes() == before
    checks.write_index(path, {})
    snapshot["io_full_avg10"] = 23
    assert probe.isolation_reason(tmp_path, guard.OFFICIAL) == "sustained_memory_or_io_pressure"
    snapshot["io_full_avg10"] = 0
    assert probe.isolation_reason(tmp_path, guard.OFFICIAL) is None


@pytest.fixture
def custom_dispatch(monkeypatch, tmp_path):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from backend.infra import compute_node_client
    from backend.routers import dispatch
    from backend.services.dataset_release import active_task_binding
    from backend.services.quantevolver.qe_workspace_client import QEWorkspaceClient

    def envelope(generation):
        return active_task_binding.freeze_active_dataset_task_binding(
            consumer_id="factor_research", node_id=W, resolver=lambda **scope: dict(
                **scope, schema_version="aistock_active_dataset_consumer_binding_v1", generation=generation,
                candidate_root="/snapshot/" + generation, release_id="release", cutoff="2026-11-30",
                resolved_once=True, legacy_fallback=False, profile_sha256=sha256(("profile/" + generation).encode()).hexdigest(),
                dataset_manifest_sha256=sha256(generation.encode()).hexdigest()))

    state = SimpleNamespace(active=envelope("G-a"), rotated=envelope("G-b"),
                            insert=Mock(side_effect=RuntimeError("isolated insert")), submit=AsyncMock())
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding", lambda **kw: state.active)
    monkeypatch.setattr(dispatch_service, "freeze_optional_active_dataset_task_binding", lambda **kw: state.active)
    monkeypatch.setattr(dispatch._svc, "get_node", lambda n: dict(node_id=n, api_base_url="isolated"))
    monkeypatch.setattr(dispatch._svc, "_insert_task", state.insert)
    monkeypatch.setattr(dispatch_service.ComputeNodeClient, "create_task", state.submit)
    client = Mock(probe_health=AsyncMock(return_value=dict(online=True, status="ok", handlers=["official_evaluation"])),
                  list_scheduler_tasks=AsyncMock(return_value={"items": []}))
    environment = serving_worker(client)
    monkeypatch.setattr(compute_node_client, "ComputeNodeClient", lambda _: client)

    @asynccontextmanager
    async def workspace(node):
        data = dict(deployment_snapshot_id="s", dataset_manifest_sha256=state.active["dataset_manifest_sha256"],
                    cutoff_trade_date="20261130", qlib_calendar_sha256="c"*64, qlib_instruments_sha256="d"*64,
                    st_pit_snapshot_id="s", st_pit_manifest_sha256="e"*64, resolved_node_id=node,
                    resolved_data_root_uri=state.active["binding"]["candidate_root"])
        snapshot = QEWorkspaceClient._parse_dataset_identity(dict(
            schema_version="qe_dataset_identity_v1", complete=True, missing=[], acquisition_suggestions=[],
            reason_code=None, dataset=data))
        yield SimpleNamespace(get_dataset_identity=AsyncMock(return_value=snapshot),
                              get_execution_environment=AsyncMock(return_value=environment))

    monkeypatch.setattr(QEWorkspaceClient, "for_node", workspace)
    cache_dir = tmp_path / "rdagent_assets/factor_values"
    cache_dir.mkdir(parents=True)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", cache_dir)
    monkeypatch.setenv("AISTOCK_COMPUTE_NODE_ID", W)
    stat = cache_dir.stat()
    monkeypatch.setattr(admission, "native_observation", lambda node, req: dict(
        handler_available=True, isolation_verified=True, memory_available_mb=76000, cpu_count=24,
        storage_writable=True, code_sha256=admission.code_digest(req["task_type"]), cache_path=str(cache_dir),
        **release_proof("custom"),
        cache_stat=[stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns]))
    return state


@pytest.mark.parametrize("task", ["official_evaluation", "official_factor_full_compute"])
@pytest.mark.parametrize("location", ["top", "payload"])
def test_r2_01_host_only_is_checked_after_resolution_and_before_insert(custom_dispatch, monkeypatch, task, location):
    from backend.routers import dispatch
    from backend.services.dataset_release.active_task_binding import frozen_dataset_environment

    state = custom_dispatch
    env = frozen_dataset_environment(state.active)
    host = identity.host_binding(dict(
        dataset_binding=state.active, binding_digest="f"*64, profile_sha256=state.active["profile_sha256"],
        factor_data_dir=env["RDAGENT_FACTOR_DATA_WSL"], qlib_bin_path=env["QE_QLIB_DATA_PATH"]))
    inputs = dict(task_type=task, task_name="isolated", payload=dict(factor_names=["factor_0"], data_date="2026-11-30"))
    scope = inputs if location == "top" else inputs["payload"]
    scope["host_runtime_binding"] = host
    req = dispatch.TaskCreateRequest(**inputs)
    matched = asyncio.run(dispatch.preflight_task(req))
    assert matched["selected_node_id"] == W and matched["dataset_binding"] == state.active
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(dispatch._svc.create_and_submit_task(req.model_dump(exclude_none=True)))
    record = state.insert.call_args.args[0]
    assert record["config"]["payload"]["host_runtime_binding"] == host
    assert record["config"]["dataset_binding"] == state.active
    assert env.items() <= record["env_overrides"].items()
    state.insert.reset_mock()
    for drift in (dict(candidate_root="/other"), dict(qlib_bin_path="/other"), dict(factor_data_dir="/other"),
                  dict(profile_sha256="0"*64), dict(generation="G-b"), dict(binding_sha256=None)):
        scope["host_runtime_binding"] = dict(host, **drift)
        failed = asyncio.run(dispatch.preflight_task(dispatch.TaskCreateRequest(**inputs)))
        assert not failed["selected_node_id"] and any(c.startswith("host_runtime_binding_")
                                                      for c in codes(failed["candidates"][0]))
    state.active = state.rotated
    failed = asyncio.run(dispatch.preflight_task(req))
    assert failed["selected_node_id"] is failed["dataset_binding"] is None
    assert "host_runtime_binding_mismatch" in codes(failed["candidates"][0])
    with pytest.raises(HTTPException) as denied:
        asyncio.run(dispatch.create_task(req))
    assert denied.value.status_code == 409
    with pytest.raises(HTTPException) as conflict:
        asyncio.run(dispatch.preflight_task(req.model_copy(update={"dataset_binding": state.rotated})))
    assert conflict.value.detail["error_code"] == "host_runtime_binding_mismatch"
    monkeypatch.setattr(dispatch._svc, "plan_task", AsyncMock(return_value=dict(matched, dataset_binding=state.rotated)))
    with pytest.raises(HTTPException) as stale:
        asyncio.run(dispatch.create_task(req))
    assert stale.value.detail["error_code"] == "host_runtime_binding_mismatch"
    state.insert.assert_not_called()
    state.submit.assert_not_awaited()


@pytest.mark.parametrize("task", ["official_evaluation", "official_factor_full_compute"])
def test_factor_worker_override_reaches_bound_probe_and_launch(custom_dispatch, monkeypatch, task):
    from backend.routers import dispatch
    from backend.services.quantevolver import wsl_custom_compute as scope

    observe = admission.native_observation
    key = scope.FACTOR_WORKER_ENV
    gib = scope.GIB
    monkeypatch.setattr(scope, "windows_available", lambda: 60 * gib)

    def native(node, request):
        assert request["factor_directory"] and request["factor_workers"] == 1
        plan = dict(projected_current_bytes=22_412_748_772, static_file_bytes=3_277_479_379,
                    static_worker_bytes=5_384_648_192)
        snapshot = dict(training_memory=gib, training_swap=0, available=56 * gib)
        proof = scope.factor_preflight(plan, snapshot, 1, worker_mb=request["factor_worker_mb"])
        return dict(observe(node, request), factor_headroom=proof)

    monkeypatch.setattr(admission, "native_observation", native)
    req = dict(task_type=task, task_name="isolated", node_id=W, custom_env={key: "32768"},
               payload=dict(handler_task_type=scope.guard.OFFICIAL, workers=1))
    result = asyncio.run(dispatch._svc.plan_task(req))
    assert result["selected_node_id"] is None
    candidate, = result["candidates"]
    assert "custom_compute_insufficient_headroom" in codes(candidate)
    assert candidate["factor_headroom"]["first_worker_peak_bytes"] == 43_022_024_704
    req["custom_env"] = {}
    monkeypatch.setenv(key, "14336")
    result = asyncio.run(dispatch._svc.plan_task(req, _for_submission=True))
    assert result["selected_node_id"] == W
    assert result["candidates"][0]["worker_launch"][key] == "14336"
    custom_dispatch.insert.assert_not_called()
    custom_dispatch.submit.assert_not_awaited()


@pytest.mark.parametrize("task", ["official_evaluation", "official_factor_full_compute"])
@pytest.mark.parametrize("device,peak", [(None, 40), ("cuda", 32)])
def test_r2_05_vram_floor_and_worker_use_same_lease(custom_dispatch, monkeypatch, tmp_path, task, device, peak):
    import sys
    from types import SimpleNamespace
    from backend.routers import dispatch
    from backend.services.quantevolver import qe_wsl_workload_guard as guard, task_runtime_probe as probe
    from backend.services.quantevolver import wsl_custom_compute as scope, wsl_runtime_guard

    handler = tmp_path / "backend/scripts/run_official_evaluation_wsl.py"
    handler.parent.mkdir(parents=True)
    handler.touch()
    code = probe.code_digest(task)
    monkeypatch.setattr(probe, "ROOT", tmp_path)
    monkeypatch.setattr(probe, "code_digest", lambda _: code)
    monkeypatch.setattr(admission, "code_digest", lambda _: code)
    def native(node, req):
        return probe.observe(dict(req, runner_root=str(tmp_path), interpreter=sys.executable))

    monkeypatch.setattr(admission, "native_observation", native)
    monkeypatch.setattr(probe, "observe_release", lambda req, result: result.update(
        storage_writable=True, **release_proof("custom")))
    monkeypatch.setattr(wsl_runtime_guard, "is_wsl_runtime", lambda: True)
    monkeypatch.setattr(probe.shutil, "which", lambda *a, **kw: "isolated")
    monkeypatch.setattr(probe.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout="16384, 14000"))
    monkeypatch.setattr(probe.os, "sched_getaffinity", lambda _: range(24), raising=False)
    monkeypatch.setattr(probe.os, "getuid", lambda: tmp_path.stat().st_uid, raising=False)
    mem = tmp_path / "meminfo"
    mem.write_text(f"MemAvailable: {56*1024**2} kB\nMemTotal: {64*1024**2} kB")
    monkeypatch.setattr(probe, "Path", lambda path: mem if path == "/proc/meminfo" else tmp_path)
    leases = tmp_path / "aistock-qe-memory/leases.json"
    leases.parent.mkdir()
    unit = dict(ActiveState="active", LoadState="loaded", MemoryHigh="infinity",
                ControlGroup="/user.slice/test/qe-training.slice",
                MemoryMax=str(guard.MEMORY_BYTES), MemorySwapMax=str(guard.SWAP_BYTES))
    monkeypatch.setattr(guard, "show_unit", lambda *a: unit)
    monkeypatch.setattr(guard, "memory_snapshot", lambda _: dict(
        available=56*guard.GIB, swap_free=64*guard.GIB, training_memory=0, training_swap=0,
        memory_full_avg10=0, io_full_avg10=0))
    req = dispatch.TaskCreateRequest(task_type=task, task_name="isolated", node_id=W, required_vram_mb=4096,
                                     compute_device=device, payload=dict(factor_names=["factor_0"]))
    state = custom_dispatch
    if task == guard.OFFICIAL and device:
        for route in (dispatch.preflight_task, dispatch.create_task):
            with pytest.raises(HTTPException) as denied:
                asyncio.run(route(req))
            assert denied.value.status_code == 409
            assert denied.value.detail["error_code"] == "official_factor_full_compute_requires_cpu"
        state.insert.assert_not_called()
        state.submit.assert_not_awaited()
        return
    with pytest.raises(RuntimeError, match="isolated insert"):
        asyncio.run(dispatch._svc.create_and_submit_task(req.model_dump(exclude_none=True)))
    payload = state.insert.call_args.args[0]["config"]["payload"]
    state.insert.reset_mock()
    checks.write_index(leases, {"running": dict(pid=900000, start="0", unit="job", kind="cpu",
                                              peak_bytes=guard.PEAK_BYTES["cpu"])})
    before = leases.read_bytes()
    candidate = asyncio.run(dispatch.preflight_task(req))["candidates"][0]
    assert candidate["required_memory_mb"] == (peak + 4)*1024
    assert candidate["required_vram_mb"] == 4096
    if not device:
        env_only = req.model_copy(update={"custom_env": {"compute_device": "cuda"}})
        assert "official_slice_reservations" in codes(asyncio.run(dispatch.preflight_task(env_only))["candidates"][0])
    monkeypatch.setattr(sys, "argv", [str(handler)])
    monkeypatch.setattr(scope, "_peak", scope.PEAK)
    monkeypatch.setattr(scope, "current_group", Mock(side_effect=RuntimeError("stop before cgroup")))
    with pytest.raises(RuntimeError, match="stop before cgroup"):
        scope.enter(payload)
    assert scope._peak == peak*guard.GIB
    reason = probe.isolation_reason(tmp_path, "gpu" if device else guard.OFFICIAL)
    assert candidate["admitted"] is (reason is None)
    if not device:
        assert reason == "official_slice_reservations" and reason in codes(candidate)
        with pytest.raises(HTTPException):
            asyncio.run(dispatch.create_task(req))
    else:
        assert candidate["admitted"]
    assert leases.read_bytes() == before
    state.insert.assert_not_called()
    state.submit.assert_not_awaited()


@pytest.mark.parametrize("change", ["groups", "engine"])
def test_r1_02_producer_contract_cannot_be_relabelled(isolated, tmp_path, monkeypatch, change):
    from backend.services.quantevolver import factor_official_evaluation_service, qe_eval_v2_metric_engine
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler
    from backend.services.quantevolver.task_runtime_probe import verify_replica

    old, options = cache(isolated)
    local = dict(node_id=W, cache_generation=old.parent.name)
    frozen = plan(W)
    fresh, previous = checks.stage_generation(frozen)
    before = checks.metric_path(old, "factor_1").read_bytes()
    if change == "groups":
        monkeypatch.setattr(qe_eval_v2_metric_engine, "N_GROUPS", 6)
    else:
        monkeypatch.setattr(factor_official_evaluation_service, "CALC_ENGINE", "new-engine")
    new = identity.batch_identity(frozen, identity.logical_roster(isolated))
    assert new["logical_binding_digest"] != options["logical_binding_digest"]
    with pytest.raises(identity.BindingConflict, match="metric_contract_mismatch"):
        checks.batch_inputs(local)
    with pytest.raises(identity.BindingConflict, match="metric_contract_mismatch"):
        FactorMetricsScheduler().submit_job(None, "factor_metrics_compute", dict(node_id=W))
    with pytest.raises(HTTPException) as exc:
        factor_correlation.validate_inputs(factor_correlation.FactorCorrelationPlanRequest(**local))
    assert exc.value.detail["error_code"] == "metric_contract_mismatch"
    with pytest.raises(identity.BindingConflict):
        checks.batch_inputs(dict(options, logical_binding_digest=new["logical_binding_digest"]))
    with pytest.raises(identity.BindingConflict):
        verify_replica(tmp_path, (old.parent / "published.json").relative_to(tmp_path))
    with pytest.raises(identity.BindingConflict):
        checks.stage_generation(frozen)
    with pytest.raises(identity.BindingConflict, match="metric_contract_mismatch"):
        checks.stage_metrics(frozen, fresh, ["factor_0"], [], str(uuid4()), "partial",
                             identity=identity.batch_identity(frozen, identity.logical_roster(isolated[:1])))
    with pytest.raises(identity.BindingConflict):
        checks.publish_generation(frozen, fresh, previous)
    historic = factor_metrics.get_result(binding_digest=frozen["binding_digest"], cache_generation=old.parent.name,
                                         offset=0, limit=50)
    assert historic["total"] == 15
    assert checks.published_root(frozen) == old and checks.metric_path(old, "factor_1").read_bytes() == before


def test_r1_02_same_host_subset_checks_catalog_and_published_seal(isolated, monkeypatch):
    root, _ = cache(isolated)
    subset = isolated[:1]
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **kw: subset)
    bound = checks.batch_inputs(dict(node_id=W, factor_names=["factor_0"]))
    assert not bound["factor_names"] and len(bound["logical_roster"]) == 1
    remote = checks.batch_inputs(dict(node_id=R, factor_names=["factor_0"], cache_generation=root.parent.name,
                                      source_binding_digest=plan(W)["binding_digest"],
                                      logical_binding_digest=bound["logical_binding_digest"]))
    assert remote["factor_names"] == [] and identity.cache_plan(remote)["binding_digest"] == plan(W)["binding_digest"]
    assert bound["logical_binding_digest"] != json.loads((root.parent / "published.json").read_bytes())[
        "logical_binding_digest"]
    old = subset[0]
    subset[0] = dict(old, code_text="changed", code_text_hash=sha256(b"changed").hexdigest()[:16])
    with pytest.raises(identity.BindingConflict, match="factor_definition_mismatch"):
        checks.batch_inputs(dict(node_id=W))
    subset[0] = old
    marker = root.parent / "published.json"
    checks.write_index(marker, dict(json.loads(marker.read_bytes()), meta_sha256="a"*64))
    with pytest.raises(identity.BindingConflict, match="source_receipt_mismatch"):
        checks.batch_inputs(dict(node_id=W))


def test_r1_06_generation_and_matrix_share_publication_fence(isolated, monkeypatch):
    from backend.services.quantevolver.correlation_compute_service import _activate_matrix

    root, _ = cache(isolated)
    frozen = plan(W)
    fresh, prior = checks.stage_generation(frozen)
    pointer = root / "matrices" / ("c"*64 + ".json")
    pointer.parent.mkdir()
    write = checks.write_index
    attempts = []

    def race(path, value):
        if path == pointer:
            with pytest.raises(ValueError, match="concurrent cache publication"):
                checks.publish_generation(frozen, fresh, prior)
            attempts.append(value["job"])
        write(path, value)

    monkeypatch.setattr(checks, "write_index", race)
    job = uuid4().hex
    _activate_matrix(pointer, job, None, frozen=True)
    assert attempts == [job] and checks.published_root(frozen) == root
    _activate_matrix(pointer, job, None, frozen=True)
    checks.publish_generation(frozen, fresh, prior)
    assert checks.published_root(frozen) == fresh
    for attempt in (job, uuid4().hex):
        with pytest.raises(identity.BindingConflict, match="cache_generation_mismatch"):
            _activate_matrix(pointer, attempt, job, frozen=True)
    assert json.loads(pointer.read_bytes())["job"] == job and attempts == [job]


def test_r1_07_submit_terminal_and_default_consumers_share_published_address(isolated, monkeypatch):
    import numpy as np
    from backend.services.quantevolver import correlation_compute_service as matrix
    from backend.services.quantevolver.correlation_scheduler import CorrelationScheduler
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler
    from backend.services.quantevolver.correlation_engine import CorrelationResult

    root, options = cache(isolated)
    scheduler = CorrelationScheduler()
    scheduler._dispatch_service = Mock(create_and_submit_task=AsyncMock(return_value=dict(task_id="id", status="running")))
    monkeypatch.setattr(scheduler, "_update_job_status", Mock())
    monkeypatch.setattr(scheduler, "_executor", Mock())
    monkeypatch.setattr(scheduler, "_tracker", Mock())
    submitted = scheduler.submit_job(None, "correlation_full", options)
    address = submitted["publication"]
    assert address["binding_digest"] == submitted["binding_digest"] == options["source_binding_digest"]
    assert submitted["execution_binding_digest"] == plan(R)["binding_digest"] != address["binding_digest"]
    assert address["matrix_batch"] == submitted["job_id"]
    request = scheduler._dispatch_service.create_and_submit_task.await_args.args[0]
    cur = Mock()
    request["_insert_metrics_job"](cur, "dispatch")
    assert json.loads(cur.execute.call_args.args[1][-1])["publication"] == address
    result = CorrelationResult(np.eye(3), [r["factor_name"] for r in isolated], "2026-11-30", 2, 0.1)
    result.metadata.update(hdf5_path=str(root / "matrices" / UUID(address["matrix_batch"]).hex / "matrix.h5"))
    meta = dict(address, logical_binding_digest=options["logical_binding_digest"], backtest_end=result.as_of_date)
    assert matrix._persist_correlations_batch(result.to_db_records(-1), meta, replace_all=True,
                                              correlation_result=result) == 3
    summary = scheduler._build_terminal_summary({}, dict(meta, success=True), 3, "success")
    assert summary["publication"] == address
    checks.verify_terminal_publication(submitted, dict(meta, success=True))
    with pytest.raises(identity.BindingConflict):
        checks.verify_terminal_publication(submitted, dict(meta, success=True, binding_digest=plan(R)["binding_digest"]))
    monkeypatch.setattr(factor_correlation, "_one", lambda *_: dict(summary=summary))
    job = factor_correlation.get_job("id")
    assert factor_correlation.get_matrix_ref(**job["publication"])["metadata"]["pair_count"] == 3
    metrics = FactorMetricsScheduler()
    current = metrics.submit_job(None, "factor_metrics_compute", options)
    terminal = metrics._build_terminal_summary({}, dict(meta, published_generation=root.parent.name), "success")
    assert current["publication"] == terminal["publication"]
    checks.verify_terminal_publication(current, dict(meta, published_generation=root.parent.name, success=True,
                                                     execution_binding_digest=plan(R)["binding_digest"]))
    monkeypatch.setattr(factor_metrics, "_job", lambda *_: dict(summary=terminal))
    assert factor_metrics.get_result(**factor_metrics.get_job("id")["publication"], limit=50, offset=0)["total"] == 15
    for api in (factor_correlation, factor_metrics):
        monkeypatch.setattr(api, "current_plan", lambda opts: plan(opts.get("node_id", R)))
    assert factor_correlation.get_matrix_ref()["binding_digest"] == address["binding_digest"]
    assert factor_metrics.get_result(limit=50, offset=0)["total"] == 15


@pytest.mark.parametrize("cross_host", [True, False], ids=["resume_NEW_4", "subset_refresh"])
def test_r2_07_monitor_requires_this_attempt_and_its_published_delta(isolated, monkeypatch, cross_host):
    from types import SimpleNamespace
    from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler
    from backend.services.quantevolver.wsl_custom_compute import scheduler_result

    isolated[:] = catalog(4)
    old, _ = cache(isolated, worker="old")
    if cross_host:
        row = dict(catalog(5)[-1], factor_name="NEW_4")
        isolated.append(row)
        _, options = cache(isolated, failed=True, failed_name="NEW_4")
    else:
        row = isolated[0]
        options = dict(node_id=W, force=True, factor_names=[row["factor_name"]])
        monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors",
                            lambda *a, **kw: [row] if kw.get("factor_names") else isolated)
    name = row["factor_name"]
    scheduler = FactorMetricsScheduler()
    scheduler._executor = scheduler._tracker = Mock()
    scheduler._update_job_status = Mock()
    terminal = dict(task_id="dispatch-new", remote_task_id="42", node_id=options["node_id"], status="success")
    dispatch = scheduler._dispatch_service = Mock(create_and_submit_task=AsyncMock(return_value=terminal),
                                                  wait_for_task_observation=Mock(return_value=(1, terminal)))
    job = scheduler.submit_job(None, "factor_metrics_compute", options)
    assert scheduler._update_job_status.call_args.args[1] == "running"
    monitor, *args = scheduler._executor.submit.call_args.args
    payload = dispatch.create_and_submit_task.await_args.args[0]["payload"]
    worker = payload["task_id"]
    assert job["job_id"] == worker and payload["factor_names"] == [name]
    frozen = identity.cache_plan(payload)
    source = payload.get("source_cache")
    root, base = checks.stage_generation(frozen, source and source["source_attempt_id"], frozen_source=source)
    assert base == old
    version = root.parent.name
    calc = str(UUID(version))
    pd.DataFrame({"x": [3., 4.]}).to_parquet(root / "single" / f"{name}.parquet")
    service = batch.OfficialFactorBatchComputeService()
    service._monthly, service._generation_dir = frozen, root
    entry = dict(factor_id=str(row["id"]), code_hash=row["code_text_hash"], status="ok",
                 binding_digest=frozen["binding_digest"], calc_batch_id=calc,
                 window_train_start=frozen["start_date"], window_backtest_end=frozen["backtest_end"],
                 moneyflow_unit_contract_version=checks.MONEYFLOW_UNIT_CONTRACT_VERSION)
    service._update_meta_atomic({name: entry}, data_start=frozen["start_date"], data_end=frozen["backtest_end"],
                                factor_data_dir=frozen["factor_data_dir"], qlib_bin_path=None, universe_meta={},
                                base_cache_manifest={}, task_id=worker)
    scope = {k: payload[k] for k in ("logical_binding_digest", "logical_roster", "host_runtime_binding")}
    assert checks.stage_metrics(frozen, root, [name], [dict(factor_name=name, eval_window=w) for w in EVAL_WINDOWS],
                                calc, worker, identity=scope) == (5, [])
    outcome = service._promote_snapshot_if_ready(
        overall_success=True, cfg=SimpleNamespace(task_id=worker, factor_data_dir=frozen["factor_data_dir"]),
        eligible_names=[name], start_date=frozen["start_date"], end_date=frozen["backtest_end"],
        universe_meta={}, base_cache_manifest={}, qlib_bin_path=None)
    assert outcome["status"] == "promoted"
    marker_path = checks.attempt_path(frozen, worker)
    marker = dict(json.loads(marker_path.read_bytes()), publish_only=[name],
                  publication_meta_sha256=identity.digest(service._load_meta()))
    checks.write_index(marker_path, marker)
    checks.publish_generation(frozen, root, base)
    if not cross_host:
        assert marker["logical_binding_digest"] != service._load_meta()["logical_binding_digest"]
    result = scheduler_result(dict(
        success=True, task_id=worker, requested_factors=[name], calc_batch_id=calc,
        logical_binding_digest=payload["logical_binding_digest"], binding_digest=frozen["binding_digest"],
        execution_binding_digest=payload["monthly_binding"]["binding_digest"],
        cache_generation=version, published_generation=version), payload)

    def observe(status, **changes):
        dispatch.get_task_results = AsyncMock(return_value=dict(latest_result=dict(result, **changes)))
        scheduler._update_job_status.reset_mock()
        monitor(*args)
        scheduler._update_job_status.assert_called_once()
        task, observed, summary = scheduler._update_job_status.call_args.args
        assert (task, observed) == (worker, status), summary
        monkeypatch.setattr(factor_metrics, "_job", lambda *_: dict(summary=summary))
        readback = factor_metrics.get_job(worker)
        if status == "failed":
            assert summary["error"] and "publication" not in readback
        else:
            address = readback["publication"]
            assert address == dict(binding_digest=plan(W)["binding_digest"], cache_generation=version)
            assert factor_metrics.get_result(**address, factor_name=name, limit=50, offset=0)["total"] == 5
            assert factor_metrics.get_result(**address, limit=50, offset=0)["total"] == 5*len(isolated)

    observe("success")
    stale = dict(cache_generation=old.parent.name, published_generation=old.parent.name)
    observe("failed", **stale)
    observe("failed", **stale, calc_batch_id=str(UUID(old.parent.name)))
    observe("failed", **stale, calc_batch_id=str(UUID(old.parent.name)), worker_task_id="old")
    observe("failed", worker_task_id="other")
    observe("failed", requested_factors=[])
    observe("failed", host_runtime_binding=identity.host_binding(plan(W if cross_host else R)))
    observe("failed", logical_binding_digest="a"*64)
    observe("failed", recovery="publication_readback_only")
    for drift in (dict(publish_only=[]), dict(task_id="old"), dict(publication_meta_sha256="a"*64)):
        checks.write_index(marker_path, dict(marker, **drift))
        observe("failed")
    # An internally consistent publication seal still has to belong to this job.
    meta = service._load_meta()
    receipt_path = root.parent / "published.json"
    receipt = json.loads(receipt_path.read_bytes())
    for drift in (dict(producer_attempt="old"), dict(producer_generation=old.parent.name)):
        changed = dict(meta, **drift)
        seal = identity.digest(changed)
        checks.write_index(root / "_meta.json", changed)
        checks.write_index(receipt_path, dict(receipt, meta_sha256=seal))
        checks.write_index(marker_path, dict(marker, publication_meta_sha256=seal))
        observe("failed")
        assert scheduler._update_job_status.call_args.args[2]["error"] == "metric_producer_mismatch"
    checks.write_index(root / "_meta.json", meta)
    checks.write_index(receipt_path, receipt)
    checks.write_index(marker_path, marker)
    cache(isolated, worker="later")
    observe("success")
    historical = factor_metrics.get_result(binding_digest=frozen["binding_digest"], cache_generation=old.parent.name,
                                           limit=50, offset=0)
    assert historical["total"] == 20


def test_r1_08_same_host_resume_rejects_full_set_and_rechecks_marker(isolated, monkeypatch):
    from backend.services.quantevolver import monthly_factor_plan
    from backend.services.quantevolver.official_factor_full_compute_dispatch_service import (
        OfficialFactorFullComputeDispatchService,
    )

    frozen = plan(W)
    prior = checks.batch_inputs(dict(node_id=W))
    prior["task_id"] = "worker"
    root, _ = cache(isolated, failed=True)
    dispatch = Mock(create_and_submit_task=AsyncMock(return_value=dict(task_id="dispatch-2", status="running")))
    monkeypatch.setattr(monthly_factor_plan, "verify_worker", lambda _: None)
    service = OfficialFactorFullComputeDispatchService(dispatch)

    def submit(names):
        return service.submit(factor_names=names, node_id=W, task_id="next", resumed_from_task_id="failed",
                              resume_payload=prior, factor_data_dir=frozen["factor_data_dir"],
                              start_date=frozen["start_date"], end_date=frozen["backtest_end"])

    for names in ([], ["factor_0"], ["factor_2", "factor_2"], ["factor_1", "factor_2"], prior["factor_names"]):
        with pytest.raises(ValueError):
            submit(names)
    dispatch.create_and_submit_task.assert_not_awaited()
    payload = dict(submit(["factor_2"])["payload"], resume_attempt_id="worker")
    assert identity.cache_plan(payload) == frozen
    assert payload["resume_proof"]["cache_generation"] == root.parent.name
    source = dict(task_id="failed", node_id=W, remote_task_id="77", task_type="official_factor_full_compute",
                  status="failed", config=dict(payload=prior, dataset_binding=frozen["dataset_binding"]))
    svc = dispatch_service.DispatchService()
    monkeypatch.setattr(svc, "get_task", lambda _: source)
    monkeypatch.setattr(dispatch_service, "require_frozen_dataset_task_binding", lambda value, **kw: value)
    monkeypatch.setattr(dispatch_service, "frozen_dataset_environment", lambda _: {
        "QE_QLIB_DATA_PATH": frozen["qlib_bin_path"], "RDAGENT_FACTOR_DATA_WSL": frozen["factor_data_dir"]})
    client = Mock(get_scheduler_task=AsyncMock(return_value=dict(task=dict(id="77", status="fail", payload=prior))))
    monkeypatch.setattr(dispatch_service, "ComputeNodeClient", lambda _: client)

    def insert(data):
        attempted = data["config"]["payload"]
        cur = Mock()
        cur.fetchone.side_effect = [None, None, None, dict(task_id="failed")]
        checks.lock_compute_submission(cur, W, attempted, data["retry_source"])
        assert attempted["factor_names"] == ["factor_2"] and "FOR UPDATE" in cur.execute.call_args.args[0]
        raise RuntimeError("verified insert boundary")

    monkeypatch.setattr(svc, "_insert_task", insert)
    request = dispatch.create_and_submit_task.await_args.args[0]
    node = dict(node_id=W, api_base_url="isolated")
    with pytest.raises(RuntimeError, match="verified insert boundary"):
        asyncio.run(svc._create_custom_task(request, node))
    with pytest.raises(identity.BindingConflict, match="resume_failure_mismatch"):
        asyncio.run(svc._create_custom_task(dict(request, payload=dict(payload, factor_names=prior["factor_names"])),
                                            node))
    client.create_task.assert_not_called()
    for drift in (dict(factor_names=prior["factor_names"]), dict(resume_attempt_id="other"),
                  dict(cache_generation=uuid4().hex), dict(resumed_from_task_id="other")):
        with pytest.raises(identity.BindingConflict):
            identity.cache_plan(dict(payload, **drift))
    cur = Mock()
    cur.fetchone.return_value = None
    with pytest.raises(identity.BindingConflict):
        checks.lock_compute_submission(cur, W, dict(payload, factor_names=prior["factor_names"]))
    marker = checks.attempt_path(frozen, "worker")
    checks.write_index(marker, dict(json.loads(marker.read_bytes()), task_id="other"))
    with pytest.raises(identity.BindingConflict):
        checks.staging_conflict(payload)


def test_r1_09_correlation_read_only_conflict_and_transaction_race(isolated, monkeypatch):
    from unittest.mock import MagicMock
    from backend.db import pg_pool
    from backend.services.quantevolver.correlation_scheduler import CorrelationScheduler

    _, options = cache(isolated)
    connection = MagicMock()
    cur = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = dict(task_id="active-corr", status="running", node_id=W, remote_task_id="123")
    monkeypatch.setattr(pg_pool, "get_conn", lambda: connection)
    monkeypatch.setattr(checks, "active_compute", real_active_compute)
    req = factor_correlation.FactorCorrelationPlanRequest(**options)
    response = factor_correlation.validate_inputs(req)
    assert not response["ok"] and "logical_batch_already_submitted" in response["blockers"]
    assert response["existing_job"]["task_id"] == "active-corr" and response["existing_job"]["node_id"] == W
    assert "pg_advisory_xact_lock" not in cur.execute.call_args.args[0]
    assert cur.execute.call_args.args[1][0] == "correlation_compute"
    scheduler = CorrelationScheduler()
    scheduler._dispatch_service = Mock(create_and_submit_task=AsyncMock())
    assert scheduler.submit_job(None, "correlation_full", options)["task_id"] == "active-corr"
    scheduler._dispatch_service.create_and_submit_task.assert_not_awaited()
    assert all("INSERT" not in call.args[0] for call in cur.execute.call_args_list)
    active = cur.fetchone.return_value
    cur.fetchone.return_value = None
    assert factor_correlation.validate_inputs(req)["ok"]
    cur.fetchone.return_value = active
    with pytest.raises(checks.ComputeConflict):
        checks.lock_compute_submission(cur, R, checks.batch_inputs(options, correlation=True),
                                       task_type="correlation_compute")
    assert "pg_advisory_xact_lock" in cur.execute.call_args_list[-2].args[0]
    assert all("INSERT" not in call.args[0] for call in cur.execute.call_args_list)


real_active_compute = checks.active_compute


def test_r1_08_publication_ack_only_cannot_be_used_to_recompute(isolated):
    frozen = plan(W)
    payload = checks.batch_inputs(dict(node_id=W))
    root, _ = cache(isolated)
    marker = checks.attempt_path(frozen, "worker")
    attempt = json.loads(marker.read_bytes())
    attempt.update(publish_only=sorted(payload["factor_names"]), publication_meta_sha256=attempt["meta_sha256"])
    checks.write_index(marker, attempt)
    payload.update(resumed_from_task_id="prior", resume_attempt_id="worker", task_id="next")
    payload["resume_proof"] = identity.indexed_retry(payload, "worker")
    service = batch.OfficialFactorBatchComputeService()
    service._monthly = identity.cache_plan(payload)
    result = service._recover_metric_publication(payload, "worker")
    assert result["published_generation"] == root.parent.name and result["total_metrics_inserted"] == 0
    assert result["recovery"] == "publication_readback_only"
    from backend.services.quantevolver.wsl_custom_compute import scheduler_result
    expected = checks.metric_publication_expectation(payload)
    acknowledgment = scheduler_result(result, payload)
    checks.verify_terminal_publication(expected, acknowledgment)
    with pytest.raises(identity.BindingConflict, match="publication_retry_mismatch"):
        checks.verify_terminal_publication(dict(expected, resume_proof=None), acknowledgment)
    with pytest.raises(identity.BindingConflict, match="publication_retry_mismatch"):
        identity.cache_plan(dict(payload, factor_names=payload["factor_names"][:1]))


def test_r1_07_missing_default_is_locatable_and_not_success(isolated, monkeypatch):
    for api in (factor_correlation, factor_metrics):
        monkeypatch.setattr(api, "current_plan", lambda opts: plan(opts.get("node_id", R)))
    for response in (factor_correlation.get_matrix_ref(), factor_metrics.get_result(limit=50, offset=0)):
        assert not response["ok"] and response["status"] == "pending"
        assert response["binding_digest"] == plan(R)["binding_digest"]
        assert response["error_code"].endswith("_publication_unavailable")


@pytest.mark.parametrize("fault, parked_subset", [
    ("runtime", False), pytest.param("runtime", True, id="parked-subset-preview-submit"),
    ("missing_psi", False), ("strict_swap", False), ("fork_missing_psi", False),
])
def test_same_generation_pressure_continuation(isolated, tmp_path, monkeypatch, fault, parked_subset):
    import sys

    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver import qe_eval_v2_metric_engine as engine
    from backend.services.quantevolver import native_custom_host, wsl_custom_compute as scope
    from backend.services.quantevolver.offline_code_text_factor_executor import OfflineCodeTextFactorExecutor

    dates = pd.bdate_range(end="2026-11-30", periods=145)
    index = pd.MultiIndex.from_product([dates, [f"{i:06d}.SZ" for i in range(40)]],
                                       names=["datetime", "instrument"])
    data = pd.DataFrame(dict(close=100 + np.random.default_rng(1729).normal(size=len(index))), index=index)
    close = data.close.unstack()
    data.to_hdf(tmp_path / "daily_pv.h5", key="data", format="table")
    for i, row in enumerate(isolated):
        code = f"import pandas as pd\nd = pd.read_hdf('daily_pv.h5')\nresult = (d.close-100)**{i+1}"
        row.update(code_text=code, code_text_hash=batch._code_hash(code))
    mask = Mock(metadata=Mock(return_value={}), build_eligible_index=Mock(return_value=index))
    monkeypatch.setattr(monthly, "verify_worker", lambda _: mask)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda op: None)
    monkeypatch.setattr(batch, "get_conn", lambda: pytest.fail("external DB access"))
    monkeypatch.setattr(batch, "_resource_snapshot", lambda **kw: batch.ResourceSnapshot(120, 50, 0, 48000, 100))
    monkeypatch.setattr(engine, "prepare_shared_context", lambda **kw: dict(
        close_unstacked=close, fwd_ret_mats={f"{n}d": close.shift(-n)/close-1 for n in (1, 5, 10, 20)},
        data_start=str(dates[0].date()), data_end="2026-11-30", calc_batch_id="isolated"))
    pinned = plan(R)
    pinned.update(calendar=list(dates.strftime("%Y-%m-%d")))
    monkeypatch.setattr(checks, "current_plan", lambda opts: pinned)
    request = checks.batch_inputs(dict(node_id=R))
    plan_here = request["monthly_binding"]
    monkeypatch.setenv("AISTOCK_DATASET_BINDING_SHA256", plan_here["dataset_binding"]["binding_sha256"])
    calls = []
    execute = OfflineCodeTextFactorExecutor.compute_factor

    def counted(executor, name, source):
        calls.append(name)
        return execute(executor, name, source)

    monkeypatch.setattr(OfflineCodeTextFactorExecutor, "compute_factor", counted)
    monkeypatch.setattr(scope, "_scope", None)

    monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_SWAP_GROWTH_HARD_STOP_MB", "4096")
    job_dir = tmp_path / "slice" / "job"
    job_dir.mkdir(parents=True)
    for group, limit, swap in ((job_dir, scope.OFFICIAL_PEAK, scope.guard.job_swap_bytes(scope.guard.OFFICIAL)),
                               (job_dir.parent, scope.guard.MEMORY_BYTES, scope.guard.SWAP_BYTES)):
        for field, value in {"max": limit, "current": scope.GIB, "swap.current": 0, "swap.max": swap}.items():
            (group / ("memory." + field)).write_text(str(value))
    for resource in ("memory", "io"):
        (job_dir / (resource + ".pressure")).write_text("full avg10=0 avg60=0 total=0")
    monkeypatch.setattr(scope, "ROOT", tmp_path)
    monkeypatch.setattr(scope, "_peak", scope.OFFICIAL_PEAK)
    monkeypatch.setattr(scope, "current_group", lambda: "/slice/job")
    monkeypatch.setattr(scope, "_pressure", None)
    monkeypatch.setattr(scope, "last_proof", None)

    def run_attempt(options, park):
        monkeypatch.setattr(scope, "_scope", None)
        worker = batch.OfficialFactorBatchComputeService()
        worker._eligibility_service = Mock(list_eligible_factors=Mock(side_effect=lambda **kw: [
            r for r in isolated if not kw.get("factor_names") or r["factor_name"] in kw["factor_names"]]))
        worker._load_factor_ids = lambda: {r["factor_name"]: r["id"] for r in isolated}
        worker._resolve_qlib_bin_path = lambda _: tmp_path
        assert worker._resource_limits.swap_growth_hard_stop_mb == 4096
        window = scope.PressureWindow()
        job = {"swap.current": 0, "swap.max": 24 * scope.GIB}
        parent = {"swap.current": 0, "swap.max": 32 * scope.GIB}
        sequence = 0

        def telemetry(limit, directory):
            nonlocal sequence
            sequence += 1
            if park and sequence >= 2 and fault == "runtime":
                job["swap.current"] = 8 * scope.GIB
            snapshot = dict(sample_time=sequence, swap_in_bytes=0, swap_out_bytes=0,
                            disk_free_bytes=20 * scope.GIB, swap_free=32 * scope.GIB,
                            memory_full_avg10=0, io_full_avg10=0)
            if park and calls and fault in ("missing_psi", "strict_swap") and scope._scope is None:
                snapshot.update(available=48 * scope.GIB)
                monkeypatch.setattr(scope.guard, "memory_snapshot", lambda _: snapshot)
                monkeypatch.setattr(scope, "_scope", job_dir)
                assert worker._capacity(1) == 1
                if fault == "missing_psi":
                    (job_dir / "io.pressure").unlink()
                else:
                    (job_dir / "memory.swap.current").write_text(str(5 * scope.GIB))
                snapshot_now = batch.ResourceSnapshot(120, 50, 0, 48000, 100)
                for gate in (worker._select_batch_workers, worker._select_metric_workers, worker._worker_limit):
                    with pytest.raises(scope.InsufficientHeadroom):
                        gate(2, snapshot_now)
                    assert scope.last_proof["additional_workers"] == 0
                with pytest.raises(scope.InsufficientHeadroom):
                    worker._worker_limit(1, snapshot_now, running=1)
                assert scope.last_proof["effective_max_workers"] == 1
            return window.observe(job, parent, snapshot, limit)

        monkeypatch.setattr(scope, "runtime_pressure", telemetry)
        if park and fault == "fork_missing_psi":
            from queue import Queue

            # Keep the real fork admission and drain loop on Windows. Only the child runs inline.
            queue = Queue()
            queue.close = Mock()
            queue.join_thread = Mock()

            def process(target, args, name):
                def start():
                    target(*args)
                    (job_dir / "io.pressure").unlink()

                return Mock(start=start, pid=None, is_alive=Mock(return_value=False))

            context = Mock(Queue=lambda: queue, Process=process)
            monkeypatch.setattr(batch.multiprocessing, "get_context", lambda method: context)
            monkeypatch.setattr(scope.guard, "memory_snapshot", lambda _: dict(
                available=48 * scope.GIB, sample_time=1, swap_in_bytes=0, swap_out_bytes=0,
                disk_free_bytes=20 * scope.GIB, swap_free=32 * scope.GIB,
                memory_full_avg10=0, io_full_avg10=0))
            monkeypatch.setattr(native_custom_host, "native_profile", lambda: True)
            monkeypatch.setenv("AISTOCK_OFFICIAL_FACTOR_WORKER_METRIC_PRECOMPUTE", "1")

            def fork_batch(executor, rows, *, workers, timeout_per_factor, **kwargs):
                assert workers >= 2
                monkeypatch.setattr(scope, "_scope", job_dir)
                assert worker._capacity(workers) >= 2
                return worker._compute_batch_frames_with_process_timeouts(
                    executor, rows, max_workers=workers, timeout_sec=timeout_per_factor, **kwargs)

            worker._compute_batch_frames = fork_batch
        parallel = park and fault == "fork_missing_psi"
        return worker.compute(dict(options, batch_size=3 if parallel else 1, workers=2 if parallel else 1,
                                   factor_data_dir=str(tmp_path),
                                   start_date=plan_here["start_date"], end_date=plan_here["backtest_end"]))

    monkeypatch.setattr(scope, "last_proof", None)
    monkeypatch.setattr(batch.multiprocessing, "get_all_start_methods", lambda: ["spawn"])
    first = run_attempt(dict(request, task_id="first"), True)
    assert first["parked"] and not first["success"] and calls == ["factor_0"], first
    assert not checks.published_root(plan_here)
    attempt = json.loads(checks.attempt_path(plan_here, "first").read_bytes())
    checkpoint = json.loads(Path(first["checkpoint"]["path"]).read_bytes())
    assert checkpoint["parked"] and checkpoint["completed_factor_names"] == ["factor_0"]
    assert checkpoint["retry_factor_names"] == ["factor_1", "factor_2"]
    failure = checkpoint["resource_failures"][0]
    if fault == "runtime":
        assert failure["pressure"]["swap_growth_bytes"] == 8 * scope.GIB
    else:
        assert scope.last_proof["additional_workers"] == 0
        if fault in ("missing_psi", "fork_missing_psi"):
            assert failure["reason"] == "pressure_unavailable"
            assert "io.pressure" in failure["scope"]["pressure"]["error"]
            if fault == "fork_missing_psi":
                assert failure["scope"]["running_workers"] == 1
                assert scope.last_proof["running_workers"] == 0
                assert scope.last_proof["pending_running_bytes"] == 0
        else:
            assert failure["scope"]["pressure"]["swap_growth_bytes"] == 5 * scope.GIB
            assert failure["scope"]["pressure"]["growth_limit_mb"] == 4096
    assert set(attempt["failed"]) == {"factor_1", "factor_2"}
    original = Path(first["cache_root"])
    done = sha256((original / "single/factor_0.parquet").read_bytes()).hexdigest()
    from backend.services.quantevolver import compute_generation_transfer as wire
    from backend.services.quantevolver.wsl_custom_compute import scheduler_result

    producer = batch.OFFICIAL_FACTOR_CACHE_ROOT
    controller = tmp_path / "controller"
    controller.mkdir()
    monkeypatch.setattr(wire, "require_controller", lambda: None)

    def deliver(payload, terminal):
        import tempfile

        receipt = scheduler_result(terminal, payload)
        with tempfile.TemporaryFile(dir=tmp_path) as stream:
            checksum = wire.export_monthly(producer, plan_here["binding_digest"], terminal["cache_generation"],
                                           payload["task_id"], payload["logical_binding_digest"], stream,
                                           partial=terminal["parked"])
            monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", controller)
            stream.seek(0)
            wire.import_publication(stream, checksum, payload, receipt, max_bytes=32 * 1024**2)

    deliver(dict(request, task_id="first"), first)
    assert not checks.published_root(plan_here)
    assert json.loads(checks.attempt_path(plan_here, "first").read_bytes()) == attempt
    replica = checks.generation_root(plan_here) / attempt["version"] / "factor_values"
    assert sha256((replica / "single/factor_0.parquet").read_bytes()).hexdigest() == done
    resume = dict(node_id=R, resumed_from_task_id="failed", source_attempt_id="first",
                  source_binding_digest=plan_here["binding_digest"], cache_generation=attempt["version"],
                  logical_binding_digest=request["logical_binding_digest"])
    if parked_subset:
        # Catalog ABCD, parked ABC with A complete. D must stay outside the retry identity.
        rows = [*isolated, catalog(4)[3]]
        monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors",
                            lambda self, factor_names=None, **kw: [
                                row for row in rows if not factor_names or row["factor_name"] in factor_names])
        resume.update(factor_names=[" factor_0 ", "", "factor_1", "factor_2"],
                      release_id=pinned["release_id"], binding_digest=pinned["binding_digest"])
    if fault == "runtime":
        from backend.services.dataset_release import active_task_binding

        preview_payload = {}

        async def observe(node, spec, envelope, payload):
            assert node["node_id"] == R == "rdagent-node1"
            preview_payload.update(payload)
            ref, digest = admission.cache_reference(payload)
            measured = dict(transport="generation_stream_v1", storage_writable=True, isolation_verified=True,
                            readback_sha256=digest)
            obs = evidence()
            obs["controller_headroom"] = dict(admitted=True)
            native_custom_host.remote_transport(spec["task_type"], payload, measured, obs, controller, ref, digest)
            assert obs["consumer_ready"], obs
            return obs

        with monkeypatch.context() as preview:
            preview.setattr(node_execution, "preflight_task_candidates", preflight_task_candidates)
            preview.setattr(dispatch_service.DispatchService, "get_node", lambda self, key: dict(node_id=key))
            preview.setattr(active_task_binding, "require_frozen_dataset_task_binding", lambda value, **kw: value)
            preview.setattr(admission, "require_host_binding", lambda *args: None)
            preview.setattr(admission, "observe_node", observe)
            preview.setattr(factor_metrics, "current_plan", lambda opts: pinned)
            validated = factor_metrics.validate_inputs(factor_metrics.FactorMetricsPlanRequest(**resume))
            assert validated["ok"], validated["plan"]["task_admission"]["candidates"]
            assert validated["plan"]["task_admission"]["selected_node_id"] == R
            if parked_subset:
                submit = Mock(side_effect=lambda schedule, dataset, options, **kw: checks.batch_inputs(options))
                preview.setattr(factor_metrics.factor_metrics_scheduler, "submit_job", submit)
                retry = factor_metrics.submit_confirmed(factor_metrics.FactorMetricsSubmitRequest(
                    **resume, confirm=factor_metrics.SUBMIT_FACTOR_METRICS_CONFIRM))
                assert submit.call_args.args[2]["factor_names"] == request["factor_names"]
    monkeypatch.setattr(scope, "last_proof", None)
    if not parked_subset:
        retry = checks.batch_inputs(resume)
    if fault == "runtime":
        for key in ("monthly_binding", "source_cache", "factor_names", "definitions", "cache_generation"):
            assert preview_payload.get(key) == retry[key]
    assert retry["factor_names"] == ["factor_1", "factor_2"]
    if parked_subset:
        return
    successor = dict(retry, task_id="second", resumed_from_task_id="failed", resume_attempt_id="first")
    reference, checksum = admission.cache_reference(successor)
    measured = dict(transport="generation_stream_v1", storage_writable=True, isolation_verified=True,
                    readback_sha256=checksum)
    observed = dict(handler_available=True, controller_headroom=dict(admitted=True), code_match=True)
    native_custom_host.remote_transport("official_factor_full_compute", dict(successor, _for_submission=True),
                                        measured, observed, controller, reference, checksum)
    assert observed["consumer_ready"], observed
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", producer)
    result = run_attempt(successor, False)
    assert result["success"] and calls == request["factor_names"], result
    deliver(successor, result)
    assert sha256((replica / "single/factor_0.parquet").read_bytes()).hexdigest() == done
    assert sha256((original / "single/factor_0.parquet").read_bytes()).hexdigest() == done
    published = checks.published_root(plan_here)
    assert sha256((published / "single/factor_0.parquet").read_bytes()).hexdigest() == done
    assert len(list(checks.metric_rows(published))) == 3 * len(EVAL_WINDOWS)

    from backend.services.quantevolver import correlation_compute_service as matrix
    from backend.scripts import run_correlation_compute_wsl as runner
    from backend.services.quantevolver.correlation_engine import CorrelationEngine
    from backend.services.quantevolver.factor_value_loader import FactorValueLoader

    frozen = checks.batch_inputs(dict(node_id=R), correlation=True)
    monkeypatch.setattr(matrix, "assert_wsl_runtime", lambda op: None)

    def temporary_publisher(names, as_of, job_id, date, plan, root, meta):
        assert root == published and meta["cache_generation"] == published.parent.name
        reader = FactorValueLoader(source="single", pipeline_dir=str(root))
        result = CorrelationEngine(reader, window=len(dates), half_life=10, min_stocks=20, min_days=2,
                                   hdf5_dir=str(root / "matrices"), compute_device="cpu").compute_full_matrix(
                                       names, as_of_date=as_of, save_hdf5=False)
        matrix_path = tmp_path / "remote.npy"
        np.save(matrix_path, result.matrix, allow_pickle=False)
        np.testing.assert_array_equal(np.load(matrix_path, allow_pickle=False), result.matrix)
        assert len(result.factor_names) == 3 and np.isfinite(result.matrix).all()
        return dict(success=True, matrix_digest=sha256(result.matrix.tobytes()).hexdigest())

    monkeypatch.setattr(matrix, "_compute_verified_matrix", temporary_publisher)
    payload_file = tmp_path / "frozen.json"
    payload_file.write_text(json.dumps(dict(frozen, data_date=frozen["backtest_end"].replace("-", ""),
                                             task_id="correlation", job_id=str(uuid4()), compute_device="cpu")))
    events = []
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(payload_file)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda operation: None)
    monkeypatch.setattr(runner, "_emit", events.append)
    monkeypatch.setattr(scope, "enter", lambda payload: None)
    rc = runner.main()
    outcome = events[-1]["data"]
    assert rc == 0 and outcome["success"] and outcome["cache_generation"] == published.parent.name, outcome
    assert outcome["worker_task_id"] == "correlation"
    with pytest.raises(identity.BindingConflict):
        identity.cache_plan(dict(retry, factor_names=["factor_0"]))
    print("PARK_RESUME", calls, done, outcome["matrix_digest"])


def test_monthly_route_and_read_only_projection_use_generation_consumer(tmp_path, monkeypatch):
    from backend.services.dataset_release import active_task_binding
    from backend.services.quantevolver import native_custom_host

    rows = catalog(3)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    monkeypatch.setattr(checks.FactorEligibilityService, "list_eligible_factors", lambda *a, **k: rows)
    monkeypatch.setattr(dispatch_service.DispatchService, "get_node", lambda self, key: dict(node_id=key))
    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding",
                        lambda **kw: plan(kw["node_id"])["dataset_binding"])
    measured = dict(transport="generation_stream_v1", storage_writable=True, isolation_verified=True,
                    cache_nonempty=False)
    task = "official_factor_full_compute"

    def admit(options):
        facts = evidence() | dict(controller_headroom=dict(admitted=True))
        native_custom_host.remote_transport(task, options, measured, facts, tmp_path, None, None)
        return facts

    # The offline dataset and probe inputs stand in for the two network endpoints.
    # Run the real node loop, identity verifier, cache transport and candidate evaluator.
    async def observe(node, spec, envelope, options):
        if node["node_id"] != R:
            return dict(errors=["offline"])
        return admit(options)

    monkeypatch.setattr(admission, "observe_node", observe)
    frozen, selected = checks.factor_route(plan(W), {}, correlation=False, resolver=lambda opts: plan(opts["node_id"]))
    assert selected["selected_node_id"] == R, selected
    assert selected["candidates"][0]["admitted"]
    roster = identity.logical_roster(rows)
    projection = dict(monthly_binding=frozen, **identity.batch_identity(frozen, roster),
                      definitions={str(r["id"]): dict(digest=r["code_text_hash"]) for r in rows},
                      factor_names=[r["factor_name"] for r in rows])
    assert admit(projection)["consumer_ready"]
    assert not admit(dict(projection, _for_submission=True, task_id="../other"))["consumer_ready"]
    assert not admit(dict(projection, _for_submission=True))["consumer_ready"]
    assert admit(dict(projection, _for_submission=True, task_id="authorized-attempt"))["consumer_ready"]
    with pytest.raises(identity.BindingConflict):
        admit(dict(projection, task_id="changed", _for_submission=True, logical_binding_digest="0" * 64))


def test_pinned_readback_process_preserves_pointer_on_terminal_mismatch(tmp_path):
    import sys
    from types import SimpleNamespace

    from backend.services.quantevolver import compute_generation_transfer as xfer
    from backend.services.quantevolver import native_custom_host as host
    from backend.services.quantevolver.monthly_factor_plan import preview

    settings = SimpleNamespace(node1_project_root=(tmp_path / "checkout").as_posix(), node1_python=sys.executable)
    revision = "a" * 40
    release, _ = host.pinned_release(settings, dict(commit=revision, manifest_sha256="0" * 64))
    root = Path(release)
    producer = host.native_cache_root(root)
    controller = tmp_path / "readback"
    roster = catalog(3)
    frozen = plan(R)
    initial = batch.OFFICIAL_FACTOR_CACHE_ROOT
    try:
        batch.OFFICIAL_FACTOR_CACHE_ROOT = producer
        values, _ = cache(roster, producer=R, consumer=R)
        request = dict(monthly_binding=frozen, task_id="worker", cache_generation=None, **preview(frozen),
                       factor_names=[row["factor_name"] for row in roster],
                       definitions={str(row["id"]): {"digest": row["code_text_hash"]} for row in roster},
                       **identity.batch_identity(frozen, identity.logical_roster(roster)))
        marker = checks.attempt_path(frozen, "worker")
        attempt = json.loads(marker.read_bytes())
        version = values.parent.name
        attempt.update(publish_only=sorted(request["factor_names"]),
                       publication_meta_sha256=json.loads((values.parent / "published.json").read_bytes())["meta_sha256"])
        checks.write_index(marker, attempt)
        files = []
        repo = Path(batch.__file__).resolve().parents[3]
        for module in list(sys.modules.values()):
            source = getattr(module, "__file__", None)
            if not source:
                continue
            path = Path(source).resolve()
            if not path.is_relative_to(repo / "backend") or path.suffix != ".py" or "tests" in path.parts:
                continue
            relative = path.relative_to(repo)
            target = root / relative
            if target.exists():
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            data = path.read_bytes()
            target.write_bytes(data)
            files.append(dict(path=relative.as_posix(), sha256=sha256(data).hexdigest()))
        manifest = json.dumps(dict(source_commit=revision, files=files)).encode()
        (root / "node_tools_manifest.json").write_bytes(manifest)
        tools = dict(commit=revision, manifest_sha256=sha256(manifest).hexdigest())
        stored = json.dumps(dict(payload=request, dataset_binding=frozen["dataset_binding"], monthly_tools=tools))
        latest = dict(success=True, worker_task_id="worker", cache_generation=version, published_generation=version,
                      calc_batch_id=str(UUID(version)), requested_factors=request["factor_names"],
                      binding_digest=frozen["binding_digest"], execution_binding_digest=frozen["binding_digest"],
                      host_runtime_binding=request["host_runtime_binding"],
                      logical_binding_digest=request["logical_binding_digest"])
        batch.OFFICIAL_FACTOR_CACHE_ROOT = controller
        # Move the controller workspace to a second release after persisting the submitted config.
        checkout = tmp_path / "checkout"
        checkout.mkdir()
        (checkout / "HEAD").write_text("b" * 40)
        command, body = xfer.monthly_export_command(settings, stored, latest)
        spec = json.loads(body.splitlines()[0])
        assert spec["release"] == release and spec["manifest"] == tools["manifest_sha256"]
        for invalid in (dict(host_runtime_binding={}), dict(requested_factors=[])):
            with pytest.raises(ValueError, match="metric_result_identity"):
                xfer.receive_monthly_command(command, None, body, stored, dict(latest, **invalid))
            assert not checks.published_root(frozen)
        xfer.receive_monthly_command(command, None, body, stored, latest)
        checks.verify_terminal_publication(checks.metric_publication_expectation(request), latest)
        pointer = checks.generation_root(frozen) / "current.json"
        original = pointer.read_bytes()
        archive = checks.published_root(frozen)
        before = {item: sha256(item.read_bytes()).digest() for item in archive.rglob("*") if item.is_file()}
        with pytest.raises(ValueError, match="metric_result_identity"):
            xfer.receive_monthly_command(command, None, body, stored, dict(latest, requested_factors=[]))
        assert pointer.read_bytes() == original
        assert all(sha256(item.read_bytes()).digest() == seal for item, seal in before.items())
        # A second producer attempt parks on the same base. Neither its receipt
        # nor the failed delta may supersede the previously published version.
        batch.OFFICIAL_FACTOR_CACHE_ROOT = producer
        missing = request["factor_names"][1:]
        partial, info = cache(roster, producer=R, consumer=R, worker="paused", failed=True,
                              failed_name=set(missing))
        partial_id = partial.parent.name
        retry_request = dict(request, task_id="paused", cache_generation=version)
        retry_config = dict(json.loads(stored), payload=retry_request)
        parked = dict(latest, success=False, worker_task_id="paused", cache_generation=partial_id,
                      calc_batch_id=str(UUID(partial_id)), retry_factor_names=missing, parked=True, status="failed")
        del parked["published_generation"]
        batch.OFFICIAL_FACTOR_CACHE_ROOT = controller
        command, body = xfer.monthly_export_command(settings, retry_config, parked)
        xfer.receive_monthly_command(command, None, body, retry_config, parked)
        assert pointer.read_bytes() == original and checks.published_root(frozen) == archive
        assert all(sha256(item.read_bytes()).digest() == seal for item, seal in before.items())
        proof, _, source = identity.inspect_source(frozen, info, request["logical_roster"])
        assert proof["failed"] == missing
        assert sha256((source / "single/factor_0.parquet").read_bytes()).hexdigest() == sha256(
            (partial / "single/factor_0.parquet").read_bytes()).hexdigest()
        batch.OFFICIAL_FACTOR_CACHE_ROOT = producer
        preview_retry = dict(request, factor_names=missing, source_cache=proof, cache_generation=version,
                             resumed_from_task_id="dispatch", task_id="delta")
        identity.cache_plan(preview_retry)
        sequel, _ = checks.stage_generation(frozen, "paused", frozen_source=proof, requested=missing)
        assert (sequel / "single/factor_0.parquet").read_bytes() == (source / "single/factor_0.parquet").read_bytes()
        assert checks.published_root(frozen).parent.name == version
    finally:
        batch.OFFICIAL_FACTOR_CACHE_ROOT = initial
