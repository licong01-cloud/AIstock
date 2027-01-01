"""Native node1 contracts. No DB writes, service lifecycle or scheduler calls."""
import asyncio
import io
import json
import uuid
from unittest.mock import AsyncMock, Mock

import pytest

from backend.services.quantevolver import (
    compute_generation_transfer as transfer,
    factor_compute_preflight as compute,
    factor_dispatch_admission as admission,
    factor_host_continuation as retry,
    native_custom_host as host,
    task_admission as route,
    task_runtime_probe as probe,
    wsl_custom_compute as isolation,
)


def test_controller_metering_native_worker_and_floors(monkeypatch):
    gib = host.GIB
    assert host.controller_budget(17 * gib, 21 * gib)["admitted"]
    assert not host.controller_budget(17 * gib - 1, 21 * gib)["admitted"]
    assert not host.controller_budget(17 * gib, 21 * gib - 1)["admitted"]
    with pytest.raises(ValueError):
        host.controller_budget(17 * gib, None)
    monkeypatch.setattr(isolation, "windows_available", lambda: 22 * gib)
    plan = dict(shared_base_bytes=11 * gib, projected_current_bytes=11 * gib,
                full_width=False, static_file_bytes=gib, static_worker_bytes=2 * gib)
    sample = dict(training_memory=0, training_swap=0, available=74 * gib)
    wsl = isolation.factor_preflight(plan, sample, 1)
    linux = isolation.factor_preflight(plan, sample, 1, native_linux=True)
    assert wsl["windows_error"] and not wsl["additional_workers"]
    assert linux["additional_workers"] == 1 and "windows_available_bytes" not in linux
    low = isolation.factor_preflight(plan, dict(sample, available=6 * gib), 1, native_linux=True)
    assert not low["additional_workers"]


def test_device_and_pins():
    for task in ("fin_model", "qe_evolution"):
        for data in ({}, {"compute_device": "cuda"}, {"payload": {"required_vram_mb": 9000}}):
            spec = route.requirements(task, data)
            assert route.candidate_nodes(spec, data)[0] == route.LOCAL
            candidate = route.evaluate_candidate(dict(node_id=route.REMOTE), spec, {})
            assert not candidate["route_eligible"]
            assert "gpu_capacity_insufficient" in {r["code"] for r in candidate["blockers"]}
        cpu = dict(payload=dict(compute_device="cpu"))
        assert route.candidate_nodes(route.requirements(task, cpu), cpu)[0] == route.REMOTE
        with pytest.raises(route.AdmissionError):
            route.requirements(task, dict(cpu, compute_device="cuda"))
    explicit = dict(payload=dict(required_vram_mb=6144))
    assert route.candidate_nodes(route.requirements("fin_model", explicit), explicit)[0] == route.REMOTE
    with pytest.raises(route.AdmissionError, match="bound_node_mismatch"):
        route.dispatch_binding(dict(node_id=route.REMOTE, dataset_binding=dict(node_id=route.LOCAL)))


def test_legacy_folder_requires_all_native_artifacts(tmp_path):
    job = dict(id=27, loop_n=1, created_at="2026-04-27T16:04:19+08:00", updated_at="2026-04-27T18:44:35+08:00")
    log = tmp_path / "log"
    run = tmp_path / "scheduler/logs/27.log"
    run.parent.mkdir(parents=True)
    run.write_bytes(b"fin_factor --loop-n 1 --all-duration 10")
    folder = log / "2026-04-27_08-04-19-929844"
    for part in ("feedback/feedback", "running/Qlib_execute_log"):
        path = folder / "Loop_0" / part / "7/result.pkl"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"fixture")
    paths = dict(log_root=str(log))
    assert probe.archived_factor_log(paths, job) == folder.name
    assert probe.archived_factor_log(paths, dict(job, loop_n=0)) is None
    (log / "2026-04-27_08-04-20-119900").mkdir()
    assert probe.archived_factor_log(paths, job) is None


@pytest.mark.parametrize("state", ["running", "pending", "paused", "unknown"])
def test_native_unresolved_blocks(state):
    client = AsyncMock()
    client.get_system_metrics.return_value = dict(running_tasks=[])
    client.list_scheduler_tasks.return_value = dict(items=[dict(status=state, task_type=retry.FULL)])
    with pytest.raises(ValueError):
        asyncio.run(retry.check_native_idle(client))


def test_legacy_competes_in_logical_domain(monkeypatch):
    cur = Mock()
    cur.fetchone.return_value = dict(task_id="another-claim", node_id=route.REMOTE, status="running", remote_task_id="1")
    plan = dict(release_id="example", manifest_sha256="a" * 64, backtest_end="2026-11-27",
                dataset_binding=dict(node_id=route.LOCAL))
    payload = dict(factor_names=["x"], monthly_binding=plan, resumed_from_task_id="old")
    with pytest.raises(compute.ComputeConflict):
        compute.lock_compute_submission(cur, route.LOCAL, payload)
    assert "pg_advisory_xact_lock" in cur.execute.call_args_list[0].args[0]
    assert "factor-batch:" in cur.execute.call_args_list[0].args[1][0]
    assert "node_id =" not in cur.execute.call_args_list[1].args[0]


@pytest.fixture
def sealed(tmp_path, monkeypatch):
    monkeypatch.setattr(transfer, "require_controller", lambda: host.controller_budget(25 * host.GIB, 31 * host.GIB))
    staging = tmp_path / "remote"
    staging.mkdir()
    (staging / "data").write_bytes(b"monthly proof")
    attempt = dict(version=uuid.uuid4().hex, task_id="abc-1", binding_digest="f" * 64)
    stream = io.BytesIO()
    receipt = transfer.send_generation(staging, attempt, stream)
    cache = tmp_path / "cache"
    cache.mkdir()
    return stream.getvalue(), receipt, attempt, cache


@pytest.mark.parametrize("error", ["cut", "wrong_attempt", "tamper", "receipt", "overflow", "bad_readback"])
def test_interrupted_publication(sealed, error):
    body, receipt, attempt, cache = sealed
    if error == "cut":
        body = body[:-1]
    elif error == "wrong_attempt":
        attempt["task_id"] = "other"
    elif error == "tamper":
        body = body[:-1] + b"!"
    elif error == "receipt":
        receipt = "0" * 64
    elif error == "overflow":
        body += b"!"

    def validate(path):
        if error == "bad_readback":
            raise ValueError("invalid_metrics")

    promote = Mock()
    with pytest.raises((ValueError, EOFError)):
        transfer.receive_generation(io.BytesIO(body), receipt, attempt, cache, max_bytes=1024,
                                    verify=validate, publish=promote)
    promote.assert_not_called()
    assert not list(cache.iterdir())


def test_roundtrip_and_duplicate_rejection(sealed):
    body, receipt, attempt, cache = sealed

    def verify(folder):
        assert (folder / "data").read_bytes() == b"monthly proof"

    def promote(folder):
        assert folder.parent == cache
        (cache / "published").write_text(folder.name)

    def read():
        return transfer.receive_generation(io.BytesIO(body), receipt, attempt, cache, max_bytes=1024,
                                           verify=verify, publish=promote)
    assert read()["sha256"] == receipt
    verify(cache / (cache / "published").read_text())
    with pytest.raises(FileExistsError):
        read()


@pytest.mark.parametrize("key", ["../current.json", "/tmp/result", "d:foo", "a\\b", "x/../y", ".","con.txt"])
def test_unsafe_key(key):
    with pytest.raises(ValueError):
        transfer.path_key(key)


def test_release_mismatch_and_unexpected_dependency(tmp_path):
    root = tmp_path / ("f" * 40)
    root.mkdir()
    manifest = dict(source_commit=root.name, files=[dict(path="worker.py", sha256=probe.hashlib.sha256(b"A").hexdigest())])
    content = json.dumps(manifest).encode()
    sha = probe.hashlib.sha256(content).hexdigest()
    (root / "node_tools_manifest.json").write_bytes(content)
    (root / "worker.py").write_bytes(b"A")
    probe.verify_checkout(root, sha)
    (root / "worker.py").write_bytes(b"B")
    with pytest.raises(ValueError):
        probe.verify_checkout(root, sha)
    with pytest.raises(ValueError):
        probe.verify_checkout(root, "0" * 64)


@pytest.mark.parametrize("failure", ["missing", "wrong_device", "duplicates", "unbound", "unreadable", "cross_attempt"])
def test_legacy_factor_reader_rejects_unbound_or_incomplete_proofs(monkeypatch, failure):
    from backend.services.dispatch_service import DispatchService

    folder = "2026-04-27_08-04-19-929844"
    record = dict(id=182, source="scheduler", command="fin_factor", task_type="rdagent",
                  status="success", loop_n=2, updated_at="2026-04-27T18:44:35+08:00")
    native = dict(legacy_factor_directory=folder, storage_readable=True, storage_writable=True,
                  log_root="/state/log")
    obs = dict(code_match=True, handler_available=True)
    loops = [dict(loop_id=i, exp_type="QlibFactorExperiment", tested_factors=[f"trial{i}"], tested_count=1)
             for i in range(2)]
    client = AsyncMock()
    if failure == "missing":
        loops.pop()
    if failure == "wrong_device":
        loops[1]["exp_type"] = "QlibModelExperiment"
    if failure == "duplicates":
        loops[0]["loop_id"] = 1
    if failure == "unbound":
        record["rdagent_log_dir"] = "another"
    if failure == "unreadable":
        native["storage_readable"] = False
    if failure == "cross_attempt":
        folder = "archived"
    client.get_rdagent_loops.return_value = dict(ok=True, task_id=folder, loops=loops)
    monkeypatch.setattr(DispatchService, "_validate_remote_rdagent_success", AsyncMock(return_value=(
        False, "remote_success_without_rdagent_log_dir", dict(scheduler_status="success"))))
    checker = Mock(return_value=True)
    monkeypatch.setattr(route, "match_factor_log", checker)
    asyncio.run(route.ordinary_readback(client, "fin_factor", [record], native, obs))
    assert not obs["consumer_ready"] and not obs["readback_verified"]
    checker.assert_not_called()


def test_legacy_release_drift_and_catalog_drift(monkeypatch):
    from backend.services.quantevolver import factor_identity, monthly_factor_plan

    monkeypatch.setattr(monthly_factor_plan, "verify_worker", lambda v: True)
    monkeypatch.setattr(monthly_factor_plan, "preview", lambda plan: {})
    monkeypatch.setattr(factor_identity, "logical_inputs", lambda plan: [plan["execution"], plan["rule_digest"]])
    source = dict(binding_digest="a" * 64, dataset_binding=dict(node_id=route.LOCAL),
                  execution="TWAP", rule_digest="b" * 64, manifest={}, calendar=["2026-11-27"])
    target = dict(source, binding_digest="c" * 64, dataset_binding=dict(node_id=route.REMOTE))
    catalog = dict(names={"1": "A"}, batches={}, logical_roster={"1": ["A", "5" * 64]}, definitions={"1": {"digest": "5" * 16}})
    prior = dict(factor_names=["A"], monthly_binding=source, definitions=catalog["definitions"])
    with pytest.raises(ValueError, match="continuation_release_changed"):
        retry.verify_projection(prior, dict(target, rule_digest="a" * 64), catalog)
    with pytest.raises(ValueError, match="continuation_roster_changed"):
        retry.verify_projection(prior, target, dict(catalog, logical_roster={"1": ["B", "5" * 64]}))


def test_remote_route_transport_requires_both_readers(tmp_path, monkeypatch):
    evidence = dict(handler_available=True, controller_headroom=dict(admitted=True), code_match=True)
    measured = dict(transport="generation_stream_v1", storage_writable=True, isolation_verified=True,
                    readback_sha256="a" * 64)
    monkeypatch.setattr(probe, "verify_replica", lambda root, path: "a" * 64)
    for checksum in ("a" * 64, "b" * 64):
        obs = evidence.copy()
        host.remote_transport("correlation_compute", {}, measured, obs, tmp_path, "monthly/frozen", checksum)
        assert obs["readback_verified"] == obs["consumer_ready"] == (checksum == "a" * 64)
    obs = evidence.copy()
    host.remote_transport("correlation_compute", {}, measured, obs, tmp_path, None, None)
    assert obs["cache_error"] == "remote_replica_required"


def test_remote_device_not_lost_on_fallback(monkeypatch):
    from backend.services.quantevolver import node_execution as routing
    from backend.services.dataset_release import active_task_binding

    def resolve(**request):
        return dict(node_id=request["node_id"])

    async def observe(node, request, *args):
        return dict(online=True, handler_available=True, dataset_readable=True, manifest_match=True, code_match=True,
                    cpu_count=24, memory_available_mb=40960, storage_writable=True, readback_verified=True,
                    consumer_ready=node["node_id"] == route.LOCAL)

    monkeypatch.setattr(active_task_binding, "freeze_active_dataset_task_binding", resolve)
    monkeypatch.setattr(route, "observe_node", observe)
    result = asyncio.run(routing.preflight_task_candidates("fin_factor", {}, get_node=lambda n: dict(node_id=n)))
    assert result["fallback_from"] == route.REMOTE, result["candidates"]
    assert result["selected_node_id"] == route.LOCAL
    assert result["fallback_reasons"] == result["candidates"][0]["blockers"]
    assert result["fallback_reasons"][0]["code"] == "downstream_consumer_unavailable"


def test_scheduler_host_claim_unresolved_on_network_loss():
    client = AsyncMock()
    client.get_system_metrics.side_effect = TimeoutError("source unreachable")
    with pytest.raises(TimeoutError):
        asyncio.run(retry.check_native_idle(client))


def test_producer_inventory_links_and_receipt_cannot_change(tmp_path):
    import hashlib

    root = tmp_path / ("1" * 40)
    root.mkdir()
    script = root / "runner.py"
    script.write_bytes(b"pass")
    manifest = dict(source_commit=root.name, files=[dict(path="runner.py", sha256=hashlib.sha256(b"pass").hexdigest())])
    blob = json.dumps(manifest).encode()
    (root / "node_tools_manifest.json").write_bytes(blob)
    (root / "new_file.py").write_bytes(b"import os")
    with pytest.raises(ValueError):
        probe.verify_checkout(root, hashlib.sha256(blob).hexdigest())
    assert script.read_bytes() == b"pass"


def test_generation_floor_must_hold_through_readback(sealed, monkeypatch):
    body, receipt, attempt, cache = sealed
    limits = Mock(side_effect=[True, RuntimeError("controller_memory_insufficient")])
    monkeypatch.setattr(transfer, "require_controller", limits)
    publish = Mock()
    with pytest.raises(RuntimeError, match="controller_memory_insufficient"):
        transfer.receive_generation(io.BytesIO(body), receipt, attempt, cache, max_bytes=1024,
                                    verify=lambda path: None, publish=publish)
    assert not list(cache.iterdir())
    publish.assert_not_called()


@pytest.mark.parametrize("status", ["running", "starting", "unknown"])
def test_ambiguous_native_compute_with_null_worker_id_is_busy(status):
    client = AsyncMock()
    client.get_system_metrics.return_value = dict(running_tasks=["None"])
    client.list_scheduler_tasks.return_value = dict(items=[dict(
        task_type="rdagent", source="scheduler", command=retry.FULL, id=None, status=status)])
    with pytest.raises(ValueError):
        asyncio.run(retry.check_native_idle(client))


def test_missing_receipt_never_infers_a_native_worker(monkeypatch):
    monkeypatch.setattr(route, "node_runtime_settings", lambda: None)
    with pytest.raises(ValueError, match="continuation_node_unknown"):
        retry.inspect_native_processes("unknown")


def test_loop_attribution_and_exact_factor_tokens(tmp_path):
    import subprocess
    import sys

    logs = tmp_path / "scheduler/logs"
    logs.mkdir(parents=True)
    target = logs / "42.log"

    def matches(text):
        target.write_text(text, encoding="utf8")
        result = subprocess.run([sys.executable, "-I", "-B", "-c", route.FACTOR_LOG_PROBE,
                                 str(tmp_path / "log"), "42"], input=json.dumps([["alpha1"], ["alpha10"]]),
                                capture_output=True, check=True, text=True, timeout=8)
        return json.loads(result.stdout)

    assert not matches("Loop 0: alpha10\nLoop 1: alpha10\n")
    assert not matches("Loop 0: alpha10\nLoop 1: alpha1\n")
    assert not matches("Loop 0: my_alpha1\nLoop 1: alpha10\n")
    assert matches("Loop 0: ['alpha1']\nLoop 1: alpha10\n")


def test_spool_rejects_excess_before_write_and_preserves_reserve(tmp_path):
    import shutil
    import tempfile

    def header(size):
        return json.dumps({"files": [["blob", size, "a" * 64]]}).encode() + b"\n"

    free = shutil.disk_usage(tmp_path).free
    with tempfile.TemporaryFile(dir=tmp_path) as spool:
        with pytest.raises(ValueError, match="capacity"):
            transfer.spool_generation(io.BytesIO(header(transfer.CHUNK + 1)), spool, tmp_path,
                                      max_bytes=transfer.CHUNK)
        assert spool.tell() == 0
        with pytest.raises(ValueError, match="capacity"):
            transfer.spool_generation(io.BytesIO(header(free // 2 + 1)), spool, tmp_path, max_bytes=free)
        assert spool.tell() == 0
        frame = header(transfer.CHUNK) + b"X" * transfer.CHUNK
        with pytest.raises(ValueError, match="unexpected"):
            transfer.spool_generation(io.BytesIO(frame + b"surplus"), spool, tmp_path, max_bytes=transfer.CHUNK)
        assert spool.tell() == len(frame)
        assert not (tmp_path / "current.json").exists()


def test_release_readback_uses_persisted_commit_after_controller_moves(tmp_path):
    from types import SimpleNamespace

    settings = SimpleNamespace(node1_project_root=(tmp_path / "checkout").as_posix())
    deployment = tmp_path / ".aistock-monthly-tools"
    for commit in ("a" * 40, "b" * 40):
        root = deployment / commit
        root.mkdir(parents=True)
        (root / "runner.py").write_bytes(commit.encode())
        inventory = dict(source_commit=commit, files=[dict(
            path="runner.py", sha256=probe.hashlib.sha256(commit.encode()).hexdigest())])
        raw = json.dumps(inventory).encode()
        (root / "node_tools_manifest.json").write_bytes(raw)
        if commit.startswith("a"):
            launch = json.dumps(dict(commit=commit, manifest_sha256=probe.hashlib.sha256(raw).hexdigest()))
    (tmp_path / "checkout").mkdir()
    (tmp_path / "checkout/HEAD").write_text(commit)
    release, seal = host.pinned_release(settings, json.loads(launch))
    assert release.endswith("/" + "a" * 40)
    probe.verify_checkout(type(tmp_path)(release), seal)
    with pytest.raises(ValueError, match="manifest"):
        probe.verify_checkout(root, seal)
    with pytest.raises(ValueError):
        host.pinned_release(settings, dict(commit="../HEAD", manifest_sha256=seal))


def test_continuation_closed_dtos_and_legacy_reference(monkeypatch):
    from backend.routers.dispatch import HostContinuationPreview, HostContinuationSubmit
    from pydantic import ValidationError

    pins = dict(target_node_id=route.REMOTE, preview_receipt_sha256="0"*64,
                expected_source_config_sha256="1"*64, expected_recovery_digest="2"*64,
                expected_cache_generation=retry.lineage.INCIDENT["version"],
                authorization_ref="CJ_C017B6D78D", idempotency_key="single")
    assert HostContinuationSubmit(**pins).model_dump() == pins
    with pytest.raises(ValidationError):
        HostContinuationPreview(**pins)
    for extra in ("force", "monthly_binding", "source_cache", "worker", "zero_base"):
        with pytest.raises(ValidationError):
            HostContinuationSubmit(**pins, **{extra: True})
    monkeypatch.delenv("AISTOCK_HOST_CONTINUATION_GRANTS", raising=False)
    with pytest.raises(ValueError, match="authority"):
        retry.verify_grant(pins)


@pytest.mark.parametrize("change", ["expired", "consumed", "missing", "target", "status", "valid"])
def test_exact_grant_and_durable_replay(monkeypatch, tmp_path, change):
    ref = "HC_example_01234567"
    operation = dict(authorization_ref=ref, source_dispatch_id=retry.lineage.SOURCE_DISPATCH,
                     target_node_id=route.REMOTE, idempotency_key="one", preview_receipt_sha256="0"*64)
    grant = dict(action=retry.AUTH_ACTION, status="approved", limit=1, consumed=0,
                 operation=operation, expires_at="2099-01-01T00:00:00+00:00")
    monkeypatch.setenv("AISTOCK_HOST_CONTINUATION_GRANTS", str(tmp_path))
    if change == "target":
        grant["operation"] = dict(operation, target_node_id=route.LOCAL)
    if change == "expired":
        grant["expires_at"] = "2000-01-01T00:00:00+00:00"
    if change == "consumed":
        grant["consumed"] = 1
    if change == "status":
        grant["status"] = "revoked"
    if change != "missing":
        (tmp_path / (ref + ".json")).write_text(json.dumps(grant))
    if change != "valid":
        with pytest.raises(ValueError, match="authority"):
            retry.verify_grant(operation)
        return
    receipt = dict(operation=operation, sha256=retry.verify_grant(operation))
    cur = Mock()
    cur.fetchall.return_value = []
    payload = dict(host_continuation=dict(grant=receipt))
    retry.lock_authority(cur, payload)
    assert "advisory_xact_lock" in cur.execute.call_args_list[0].args[0]
    cur.fetchall.return_value = [dict(task_id="reserved", grant=receipt, status="pending", remote_task_id=None)]
    assert retry.existing_dispatch(cur, operation)["task_id"] == "reserved"
    with pytest.raises(ValueError, match="claimed"):
        retry.existing_dispatch(cur, dict(operation, idempotency_key="two"))
    with pytest.raises(ValueError, match="authority"):
        retry.lock_authority(cur, payload)


@pytest.mark.parametrize("change", ["idle", "busy", "unknown", "endpoint"])
def test_read_only_projection_receipt_excludes_observation(monkeypatch, change):
    from backend.services.quantevolver import node_execution as routing

    original = dict(task_id="worker", factor_names=["A"], definitions={})
    config = dict(payload=original)
    envelope = dict(node_id=route.REMOTE)
    plan = dict(dataset_binding=envelope)
    proof = dict(version=retry.lineage.INCIDENT["version"])
    audit = dict(target_plan=plan, preserved_cache_generation=proof["version"], source_config_sha256=retry.digest(config), logical_roster={"1": ["A", "a"*64]},
                 source_receipt=proof, target_dataset_binding=envelope, workers=1, recovery_digest=retry.digest(proof))
    service = Mock()
    service.get_node.return_value = dict(node_id=route.REMOTE, api_base_url="https://verified.invalid")
    service.get_task.return_value = dict(config=config)
    monkeypatch.setattr(retry, "audit_empty_retry", AsyncMock(side_effect=[
        dict(audit, process_observations=dict(scanned=n)) for n in (12, 99)]))
    monkeypatch.setattr(retry, "batch_identity", lambda *_: {})
    monkeypatch.setattr(retry, "preview", lambda *_: {})
    monkeypatch.setattr(transfer, "empty_generation_bundle", lambda *_: dict(proof=proof, sha256="d"*64))
    monkeypatch.setattr(probe, "code_digest", lambda *_: "f"*64)
    candidate = dict(node_id=route.REMOTE, monthly_tools={"commit": "r"}, worker_launch={"path": "/run"},
                     blockers=[], admitted=True, running_tasks_state="verified_idle")
    result = dict(selected_node_id=route.REMOTE, dataset_binding=envelope, pinned=True, candidates=[candidate])
    monkeypatch.setattr(routing, "preflight_task_candidates", AsyncMock(return_value=result))
    if change != "idle":
        if change == "endpoint":
            service.get_node.side_effect = [service.get_node.return_value,
                                            dict(service.get_node.return_value, api_base_url="https://other.invalid"),
                                            service.get_node.return_value]
            reason = "continuation_destination_changed"
        else:
            candidate["running_tasks_state"] = change
            reason = "continuation_scheduler_not_idle"
        monkeypatch.setattr(retry, "lookup_dispatch", Mock(return_value=None))
        monkeypatch.setattr(retry, "verify_grant", Mock(return_value="approved"))
        with pytest.raises(ValueError, match=reason):
            asyncio.run(retry.submit_controlled(service, retry.lineage.SOURCE_DISPATCH, dict(target_node_id=route.REMOTE)))
        service._insert_task.assert_not_called()
        service._launch_custom.assert_not_called()
        return
    receipts = [asyncio.run(retry.preview_empty_retry(service, "origin", route.REMOTE)) for _ in range(2)]
    assert receipts[0]["preview_receipt_sha256"] == receipts[1]["preview_receipt_sha256"]
    assert receipts[0]["process_observations"] != receipts[1]["process_observations"]
    assert receipts[0]["read_only"] and receipts[0]["admitted"]
    assert all(call[0] in ("get_task", "get_node") for call in service.method_calls)


@pytest.mark.parametrize("metrics,rows,reason", [
    ([], [dict(task_type="fin_model", id=2, status="running")], "native_scheduler_not_idle"),
    ([], [dict(task_type="fin_model", id=2, status="unknown")], "native_scheduler_not_idle"),
    (["None"], [], "unresolved_native_scheduler_identity"),
    (None, [], "native_execution_unresolved"),
])
def test_continuation_second_probe_uses_frozen_workspace_and_fails_closed(monkeypatch, metrics, rows, reason):
    from unittest.mock import MagicMock
    from backend.infra import compute_node_client
    from backend.services.quantevolver import qe_workspace_client

    node = dict(node_id=route.REMOTE, api_base_url="https://a.invalid/")
    client = AsyncMock()
    client.probe_health.return_value = dict(online=True, status="ok")
    client.get_system_metrics.side_effect = [dict(running_tasks=[]), dict(running_tasks=metrics)]
    client.list_scheduler_tasks.side_effect = [dict(items=[]), dict(items=rows)]
    factory = Mock(return_value=client)
    monkeypatch.setattr(compute_node_client, "ComputeNodeClient", factory)
    workspace = MagicMock()
    probe = workspace.return_value.__aenter__.return_value
    evidence_data = dict(cutoff_trade_date="2026-12-01", resolved_node_id=route.REMOTE,
                         resolved_data_root_uri="/data", dataset_manifest_sha256="f"*64)
    probe.get_dataset_identity = AsyncMock(return_value=Mock(dataset=evidence_data, complete=True))
    probe.get_execution_environment = AsyncMock()
    monkeypatch.setattr(qe_workspace_client, "QEWorkspaceClient", workspace)
    asyncio.run(retry.check_native_idle(client))
    evidence = asyncio.run(route.observe_node(
        node, dict(task_type=retry.FULL), dict(binding={"candidate_root": "/data"}, dataset_manifest_sha256="f"*64, cutoff="2026-12-01"),
        dict(_continuation_probe=True)))
    factory.assert_called_once_with(node["api_base_url"])
    workspace.for_node.assert_not_called()
    workspace.assert_called_once_with(base_url="https://a.invalid/api/v1/qe_workspace", node_id=route.REMOTE)
    probe.get_dataset_identity.assert_awaited_once()
    probe.get_execution_environment.assert_awaited_once()
    assert evidence["errors"] == [reason] and evidence.get("running_tasks_state") != "verified_idle"
    client.proxy_request.assert_not_awaited()
    spec = route.requirements(retry.FULL, {"compute_device": "cpu"})
    candidate = route.evaluate_candidate(node, spec, evidence)
    assert not candidate["admitted"]
    assert "continuation_scheduler_not_idle" in {b["code"] for b in candidate["blockers"]}


def test_pinned_monthly_cpu_projection(monkeypatch):
    from backend.services.quantevolver import node_execution as routing

    async def inspect(task, request):
        assert request["monthly_binding"] == plan and request["factor_names"] == ["A"]
        assert request["logical_roster"] and request["node_id"] == route.REMOTE
        return dict(selected_node_id=route.REMOTE)

    plan = dict(binding_digest="c"*64, dataset_binding=dict(node_id=route.REMOTE))
    monkeypatch.setattr(compute, "_batch_payload", lambda *a, **kw: dict(
        monthly_binding=plan, logical_roster={"1": ["A", "b"*64]}, factor_names=["A"]))
    monkeypatch.setattr(compute, "published_root", lambda _: None)
    monkeypatch.setattr(routing, "preflight_task_candidates", inspect)
    resolved, _ = compute.factor_route(plan, dict(node_id=route.REMOTE), correlation=False, resolver=None)
    assert resolved == plan


def test_historical_chain_is_ordered_and_batch_is_pinned(monkeypatch):
    lineage = retry.lineage
    monkeypatch.setattr(lineage, "frozen", lambda _: lineage.INCIDENT["batch"])
    prior = dict(task_id="tip", factor_names=list(range(606)), definitions=dict.fromkeys(range(606)))
    proof = dict(worker="tip", version=lineage.INCIDENT["version"], frozen_batch=lineage.INCIDENT["batch"],
                 ancestors=[dict(dispatch=a["dispatch"], worker=a["worker"])
                            for a in (lineage.INCIDENT, lineage.LEGACY_RETRY)])
    remotes = [lineage.INCIDENT["remote"], lineage.LEGACY_RETRY["remote"], "288"]
    lineage.require_incident(lineage.SOURCE_DISPATCH, remotes, proof, prior)
    for changed in (dict(proof, ancestors=proof["ancestors"][::-1]), dict(proof, version=uuid.uuid4().hex),
                    dict(proof, frozen_batch="changed"), dict(proof, worker="other")):
        with pytest.raises(ValueError, match="lineage"):
            lineage.require_incident(lineage.SOURCE_DISPATCH, remotes, changed, prior)


def test_historical_generation_and_parked_exit_fail_before_install(monkeypatch):
    from backend.services.quantevolver import factor_identity

    version = uuid.uuid4().hex
    monkeypatch.setattr(factor_identity, "verify_identity", Mock())
    expected = dict(required_version=version, worker_task_id="id", logical_binding_digest="logical",
                    requested_factors=["A"])
    with pytest.raises(ValueError, match="generation"):
        compute.verify_metric_result(expected, {}, uuid.uuid4().hex)
    monkeypatch.setattr(compute, "metric_publication_expectation", lambda _: expected)
    monkeypatch.setattr(compute, "verify_metric_result", Mock())
    monkeypatch.setattr(transfer, "require_controller", Mock(side_effect=AssertionError("unexpected write")))
    with pytest.raises(ValueError, match="incomplete|publication"):
        transfer.import_publication(io.BytesIO(), "b"*64,
                                    dict(monthly_binding={}, host_continuation={"original": {}}),
                                    dict(success=False, parked=True, cache_generation=version), max_bytes=4096)


def test_staging_three_failures_exclusive_claim_and_changed_bytes(monkeypatch, tmp_path):
    from backend.services.quantevolver import factor_identity as identity

    lineage = retry.lineage
    base = tmp_path / "original"
    target = tmp_path / "target"
    monkeypatch.setattr(compute, "generation_root", lambda plan: base if plan["binding_digest"] == "a"*64 else target)
    monkeypatch.setattr(lineage, "generation_root", compute.generation_root)
    monkeypatch.setattr(transfer, "require_disk", Mock())
    original = dict(task_id="worker288", monthly_binding=dict(binding_digest="a"*64))
    workers = [lineage.INCIDENT["worker"], lineage.LEGACY_RETRY["worker"], original["task_id"]]
    version = base / lineage.INCIDENT["version"]
    root = version / "factor_values"
    (root / "single").mkdir(parents=True)
    (root / "checkpoints").mkdir()
    (version / "base.json").write_bytes(b"null")
    monkeypatch.setattr(lineage, "frozen", lambda _: lineage.INCIDENT["batch"])
    monkeypatch.setattr(lineage, "_progress", lambda folder, worker, *_:
                        lineage.sha((folder / "checkpoints" / (worker + ".progress.json")).read_bytes()))
    for index, worker in enumerate(workers):
        checkpoint = root / "checkpoints" / (worker + ".progress.json")
        checkpoint.write_bytes(worker.encode())
        _, proof = lineage.inspect_empty(original, worker)
        if index != 2:
            ancestor = (lineage.INCIDENT, lineage.LEGACY_RETRY)[index]
            record = lineage._claim_record(proof, ancestor["dispatch"], workers[index + 1])
            (version / lineage._claim_name(index+1)).write_text(json.dumps(record))
            original.update(zero_base=proof, resumed_from_task_id=ancestor["dispatch"], resume_attempt_id=worker)
    bundle = transfer.empty_generation_bundle(original)
    payload = dict(host_continuation=dict(bundle=bundle), zero_base=proof, task_id="next",
                   resumed_from_task_id=lineage.SOURCE_DISPATCH, monthly_binding=dict(binding_digest="b"*64))
    monkeypatch.setattr(identity, "verify_continuation", lambda req: original)
    for name in list(bundle["files"]):
        original_bytes = bundle["files"].pop(name)
        with pytest.raises(ValueError):
            transfer.install_empty_generation(payload, original)
        bundle["files"][name] = original_bytes
    bundle["sha256"] = "c"*64
    with pytest.raises(ValueError, match="checksum"):
        transfer.install_empty_generation(payload, original)
    assert not target.exists()
    bundle.update(transfer.empty_generation_bundle(original))
    installed, previous = lineage.claim_continuation(payload)
    assert previous is None and installed.parent.name == version.name
    assert json.loads((installed.parent / lineage._claim_name(3)).read_bytes())["calc_batch_id"] == str(uuid.UUID(version.name))
    assert transfer.empty_generation_bundle(original) == bundle
    transfer.verify_recovery_history(installed.parent, payload)
    with pytest.raises(ValueError, match="successor"):
        transfer.verify_recovery_history(installed.parent, dict(payload, task_id="other"))
    with pytest.raises(ValueError, match="conflict"):
        lineage.claim_continuation(payload)
    assert not (target / "current.json").exists()
    checkpoint.write_bytes(b"changed")
    assert transfer.empty_generation_bundle(original) != bundle


@pytest.mark.parametrize("unavailable,reason", [
    ("origin", "native_execution_unresolved"), ("target", "native_execution_unresolved"),
    ("ledger", "scheduler_response_invalid"), ("lease", "native_compute_still_active"),
    ("running", "native_scheduler_not_idle"), ("pending", "native_scheduler_not_idle"),
    ("unknown", "native_scheduler_not_idle"), ("idle", None)])
def test_dual_idle_evidence_cannot_be_inferred(unavailable, reason):
    clients = [Mock(), Mock()]
    for index, client in enumerate(clients):
        busy = unavailable == ("origin", "target")[index]
        client.get_system_metrics = AsyncMock(return_value=dict(running_tasks=["busy"] if busy else []))
        client.list_scheduler_tasks = AsyncMock(return_value={"items": []})
    if unavailable == "ledger":
        clients[0].list_scheduler_tasks.return_value = None
    elif unavailable == "lease":
        clients[1].list_scheduler_tasks.return_value = {"items": [
            dict(task_type=retry.FULL, id="unknown", status="pending")]}
    elif unavailable in ("running", "pending", "unknown"):
        clients[1].list_scheduler_tasks.return_value = {"items": [
            dict(task_type="fin_model", id=2, status=unavailable)]}

    async def verify():
        await asyncio.gather(*(retry.check_native_idle(client) for client in clients))

    if reason:
        with pytest.raises(ValueError, match=f"^{reason}$"):
            asyncio.run(verify())
    else:
        asyncio.run(verify())


def test_preview_drift_and_network_replay_never_launch_twice(monkeypatch):
    from backend.services.dispatch_service import DispatchService

    service = Mock(spec=DispatchService)
    request = dict(target_node_id=route.REMOTE, preview_receipt_sha256="0"*64)
    monkeypatch.setattr(retry, "lookup_dispatch", Mock(side_effect=[
        None, None, dict(task_id="durable", replayed=True)]))
    monkeypatch.setattr(retry, "verify_grant", lambda _: "a"*64)

    async def reconstruct(*args, submission):
        submission["pins"] = dict(preview_receipt_sha256="f"*64)

    monkeypatch.setattr(retry, "preview_empty_retry", reconstruct)
    with pytest.raises(ValueError, match="preview_changed"):
        asyncio.run(retry.submit_controlled(service, retry.lineage.SOURCE_DISPATCH, request))
    assert asyncio.run(retry.submit_controlled(service, retry.lineage.SOURCE_DISPATCH, request))["replayed"]
    service._insert_task.assert_not_called()
    service._launch_custom.assert_not_called()


@pytest.fixture
def frozen_288(monkeypatch):
    from backend.services.canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY
    from backend.services.quantevolver import monthly_factor_plan as monthly

    history = retry.lineage
    names = [f"factor{i}" for i in range(606)]
    hashes = {str(i): [name, retry.digest(name)] for i, name in enumerate(names)}
    definitions = {k: dict(state="enabled", digest=v[1][:16]) for k, v in hashes.items()}

    def physical(node, tag):
        return dict(dataset_binding=dict(node_id=node, binding_sha256=tag*64), manifest={}, calendar=["2026-12-01"],
                    binding_digest=tag*64, pit_digest="f"*64, execution="TWAP", release_id="release",
                    universe_key=CANONICAL_PIT_UNIVERSE_KEY,
                    manifest_sha256="b"*64, pit_version="global", start_date="2020-01-01", backtest_end="2026-12-01",
                    factor_data_dir="/data/" + tag, qlib_bin_path="/qlib/" + tag)

    source, target = physical(route.LOCAL, "a"), physical(route.REMOTE, "b")
    prior = dict(monthly_binding=source, task_id=str(uuid.uuid4()), **monthly.preview(source),
                 definitions=definitions, factor_names=names, workers=1, cache_generation=None,
                 resumed_from_task_id=history.LEGACY_RETRY["dispatch"], resume_attempt_id=history.LEGACY_RETRY["worker"])
    monkeypatch.setattr(monthly, "verify_worker", lambda _: True)
    monkeypatch.setattr(history, "frozen", lambda _: history.INCIDENT["batch"])
    monkeypatch.setitem(history.INCIDENT, "roster", retry.digest(sorted(names)))
    roster = dict(logical_roster=hashes, names={k: v[0] for k, v in hashes.items()}, definitions=definitions, batches={})
    projection = retry.verify_projection(prior, target, roster)
    config = dict(payload=prior, dataset_binding=source["dataset_binding"])
    row = dict(config=config, remote_task_id="288", node_id=route.LOCAL, task_id=history.SOURCE_DISPATCH,
               task_type=retry.FULL, status="failed")
    service = Mock()
    service.get_task.return_value = row
    proof = dict(version=history.INCIDENT["version"], worker=prior["task_id"], frozen_batch=history.INCIDENT["batch"],
                 ancestors=[dict(dispatch=x["dispatch"], worker=x["worker"]) for x in (history.INCIDENT, history.LEGACY_RETRY)])
    record = dict(source_dispatch=history.SOURCE_DISPATCH, source_remote_id="288", source_config_sha256=retry.digest(config),
                  verified_ancestors=["286", "287", "288"], catalog_batches={}, source_attempt=prior["task_id"],
                  frozen_recovery=proof)
    record.update(projection, staging_sha256="c"*64, target_plan_sha256=retry.digest(target),
                  preserved_cache_generation=proof["version"])
    operation = dict(preview_receipt_sha256=retry.digest(record), target_node_id=route.REMOTE,
                     source_dispatch_id=history.SOURCE_DISPATCH, expected_recovery_digest=retry.digest(proof),
                     expected_source_config_sha256=record["source_config_sha256"],
                     expected_cache_generation=proof["version"])
    state = dict(record=record, plan=target, prior=prior, roster=hashes, worker="next", projection=projection,
                 bundle=dict(sha256="c"*64))
    return service, state, operation


@pytest.fixture
def continuation_transaction(monkeypatch, frozen_288):
    """Exercise the real admission SQL on a rollback-only DEV connection."""
    import os
    from contextlib import contextmanager

    import psycopg2
    from dotenv import dotenv_values
    from psycopg2.extras import RealDictCursor

    from backend.db import pg_pool
    from backend.services import dispatch_service

    path = os.getenv("AISTOCK_QE_DEV_ENV")
    if not path:
        pytest.skip("requires local DEV PostgreSQL")
    env = dotenv_values(path, interpolate=False)
    settings = {key: env["TDX_DB_DEV_" + key.upper()] for key in ("host", "port", "user", "password", "name")}
    if settings["host"] not in ("localhost", "127.0.0.1") or settings["port"] != "5433" or settings["name"] != "aistock_dev":
        pytest.fail("requires loopback DEV PostgreSQL")

    class TemporaryCursor(RealDictCursor):
        def execute(self, query, args=None):
            query = query.replace("infra.", "pg_temp.").replace("market.", "pg_temp.")
            return super().execute(query, args)

    class TemporaryConnection(psycopg2.extensions.connection):
        def cursor(self, *, cursor_factory=None):
            return super().cursor(cursor_factory=TemporaryCursor)

    conn = psycopg2.connect(dbname=settings.pop("name"), connection_factory=TemporaryConnection, **settings)

    @contextmanager
    def transaction(**kwargs):
        # Keep all lookups in this session, including asyncio.to_thread calls.
        yield conn

    monkeypatch.setattr(dispatch_service, "get_conn", transaction)
    monkeypatch.setattr(pg_pool, "get_conn", transaction)
    try:
        with psycopg2.extensions.connection.cursor(conn) as ddl:
            ddl.execute("SELECT current_database()")
            assert ddl.fetchone() == ("aistock_dev",)
            ddl.execute("""
                CREATE TEMP TABLE dispatch_tasks (LIKE infra.dispatch_tasks INCLUDING ALL);
                CREATE TEMP TABLE ingestion_jobs (LIKE market.ingestion_jobs INCLUDING ALL);
                CREATE TEMP TABLE compute_nodes (LIKE infra.compute_nodes INCLUDING ALL);
            """)
        with conn.cursor() as cur:
            service, state, _ = frozen_288
            entry = retry.lineage.INCIDENT
            cur.execute("INSERT INTO pg_temp.compute_nodes (node_id, display_name, api_base_url) VALUES (%s, 'test', %s)",
                        (route.REMOTE, "https://test.invalid"))
            cur.execute("""INSERT INTO pg_temp.ingestion_jobs(job_id, job_type, status, created_at, finished_at, summary)
                           VALUES (%s, 'init', 'failed', now(), now(), %s)""",
                        (entry["worker"], json.dumps(dict(dispatch_task_id=entry["dispatch"], binding_digest=entry["binding"]))))
            state["record"]["ancestor_configs"] = {}
            for ancestor in (entry, retry.lineage.LEGACY_RETRY):
                config = dict(payload=dict(task_id=ancestor["worker"]))
                state["record"]["ancestor_configs"][ancestor["dispatch"]] = (ancestor["remote"], retry.digest(config))
                cur.execute("""INSERT INTO pg_temp.dispatch_tasks(task_id, task_name, task_type, node_id, status, config, remote_task_id)
                               VALUES (%s, 'ancestor', %s, %s, 'failed', %s, %s)""",
                            (ancestor["dispatch"], retry.FULL, route.LOCAL, json.dumps(config), ancestor["remote"]))
            cur.execute("""INSERT INTO pg_temp.dispatch_tasks(task_id, task_name, task_type, node_id, status, config, remote_task_id)
                           VALUES (%s, 'source', %s, %s, 'failed', %s, '288')""",
                        (retry.lineage.SOURCE_DISPATCH, retry.FULL, route.LOCAL,
                         json.dumps(service.get_task.return_value["config"])))
            yield cur
    finally:
        conn.rollback()
        conn.close()


def test_controlled_288_preview_submit_and_replay(monkeypatch, tmp_path, frozen_288, continuation_transaction):
    from backend.routers import dispatch
    from backend.services import dispatch_service
    from backend.services.quantevolver import node_execution
    from backend.services.quantevolver.factor_metrics_scheduler import factor_metrics_scheduler

    service, state, operation = frozen_288
    cur = continuation_transaction
    origin = retry.lineage.SOURCE_DISPATCH
    target = state["plan"]
    proof = state["record"]["frozen_recovery"]
    envelope = target["dataset_binding"]
    cur.execute("SELECT * FROM pg_temp.compute_nodes WHERE node_id = %s", (route.REMOTE,))
    service.get_node.return_value = cur.fetchone()
    service._launch_custom = AsyncMock()
    for name in ("preview_host_continuation", "submit_host_continuation", "_insert_task"):
        monkeypatch.setattr(service, name, getattr(dispatch_service.DispatchService, name).__get__(service))
    monkeypatch.setattr(dispatch, "_svc", service)
    monkeypatch.setattr(factor_metrics_scheduler, "monitor_continuation", Mock())
    monkeypatch.setattr(dispatch_service, "frozen_dataset_environment", lambda _: {
        "QE_QLIB_DATA_PATH": target["qlib_bin_path"], "RDAGENT_FACTOR_DATA_WSL": target["factor_data_dir"]})
    monkeypatch.setattr(transfer, "empty_generation_bundle", lambda _: dict(state["bundle"], proof=proof))
    monkeypatch.setattr(compute, "generation_root", lambda _: tmp_path / "empty")
    monkeypatch.setattr(retry.lineage, "inspect_chain", lambda *_: (None, [{}, {}, proof]))
    monkeypatch.setattr(retry.lineage, "verify_ancestor_entry", Mock())

    async def audit(*args, **kwargs):
        return dict(state["record"], logical_roster=state["roster"], target_plan=target, workers=1,
                    source_receipt=proof, process_observations={}, target_dataset_binding=envelope,
                    recovery_digest=retry.digest(proof))

    candidate = dict(node_id=route.REMOTE, monthly_tools={"commit": "approved"}, worker_launch={"PATH": "/bin"},
                     running_tasks_state="verified_idle", blockers=[], admitted=True)
    preflight = AsyncMock(return_value=dict(selected_node_id=route.REMOTE, dataset_binding=envelope,
                                           pinned=True, candidates=[candidate]))
    monkeypatch.setattr(retry, "audit_empty_retry", audit)
    monkeypatch.setattr(node_execution, "preflight_task_candidates", preflight)
    preview = asyncio.run(dispatch.preview_host_continuation(origin, dispatch.HostContinuationPreview(target_node_id=route.REMOTE)))
    assert preview["admitted"]
    monkeypatch.setenv("AISTOCK_HOST_CONTINUATION_GRANTS", str(tmp_path))
    operation.update(preview_receipt_sha256=preview["preview_receipt_sha256"],
                     authorization_ref="HC_test_123456789", idempotency_key="controlled-288")
    grant = dict(action=retry.AUTH_ACTION, operation=operation, status="approved", consumed=0, limit=1,
                 expires_at="2099-01-01T00:00:00+00:00")
    (tmp_path / "HC_test_123456789.json").write_text(json.dumps(grant))
    request = dispatch.HostContinuationSubmit(**{k: v for k, v in operation.items() if k != "source_dispatch_id"})

    def submit(body):
        return asyncio.run(dispatch.submit_host_continuation(origin, body))

    for invalid in (dict(authorization_ref="HC_other_123456789"), dict(preview_receipt_sha256="0"*64)):
        with pytest.raises(dispatch.HTTPException) as error:
            submit(request.model_copy(update=invalid))
        assert error.value.status_code == 409
    candidate["running_tasks_state"] = "busy"
    with pytest.raises(dispatch.HTTPException) as error:
        submit(request)
    assert error.value.status_code == 409
    candidate["running_tasks_state"] = "verified_idle"
    candidate["worker_launch"]["PATH"] = "/drift"
    with pytest.raises(dispatch.HTTPException) as error:
        submit(request)
    assert error.value.status_code == 409
    service._launch_custom.assert_not_awaited()
    candidate["worker_launch"]["PATH"] = "/bin"
    first = submit(request)
    assert first["replayed"] is False and first["job_status"] == "queued"
    replay = submit(request)
    assert replay["replayed"] and replay["task_id"] == first["task_id"]
    with pytest.raises(dispatch.HTTPException) as error:
        submit(request.model_copy(update={"idempotency_key": "different"}))
    assert error.value.status_code == 409
    service._launch_custom.assert_awaited_once()
    worker = str(uuid.UUID(first["job_id"]))
    assert preflight.await_args_list[0].args[1]["task_id"] == state["prior"]["task_id"] != worker
    assert preflight.await_args.args[1]["task_id"] == worker
    cur.execute("SELECT config FROM pg_temp.dispatch_tasks WHERE status = 'pending'")
    config, = cur.fetchall()
    assert config["config"]["payload"]["universe_key"] == target["universe_key"]
    cur.execute("SELECT job_id FROM pg_temp.ingestion_jobs WHERE status = 'queued'")
    assert [item["job_id"] for item in cur.fetchall()] == [worker]


@pytest.mark.parametrize("stage", ["preview", "submit"])
def test_host_continuation_log_allowlist(monkeypatch, caplog, stage):
    from backend.routers import dispatch
    from backend.services.quantevolver.factor_identity import BindingConflict

    handler = getattr(dispatch, stage + "_host_continuation")
    for exc, reason in ((BindingConflict("historical_attempt_changed"), "historical_attempt_changed"),
                        (ValueError("private-grant"), "continuation_unverified")):
        service = AsyncMock(side_effect=exc)
        monkeypatch.setattr(dispatch._svc, handler.__name__, service)
        with pytest.raises(dispatch.HTTPException) as error:
            asyncio.run(handler("private-source", Mock(target_node_id="private-node", model_dump=lambda: {})))
        assert error.value.status_code == 409
        assert f"stage={stage} exception={type(exc).__name__} reason_code={reason}" in caplog.text
        assert "private" not in caplog.text


def test_rebind_from_storage_into_frozen_target(monkeypatch, frozen_288):
    from backend.services.quantevolver import factor_identity as identity

    service, state, operation = frozen_288
    prior, target = state["prior"], state["plan"]
    names, proof = prior["factor_names"], state["record"]["frozen_recovery"]
    row = service.get_task.return_value
    monkeypatch.setattr(retry, "verify_grant", lambda _: "approved")
    payload, original = retry.bind_submission(service, state, operation, "approved")
    assert original == row and payload["monthly_binding"] == target
    assert payload["factor_data_dir"] == target["factor_data_dir"]
    assert payload["qlib_bin_path"] == target["qlib_bin_path"]
    assert payload["zero_base"]["version"] == proof["version"]
    assert identity.verify_continuation(json.loads(json.dumps(payload))) == prior
    assert compute.metric_publication_expectation(payload)["required_version"] == proof["version"]
    for key in ("pit_digest", "execution", "calendar", "release_id", "manifest_sha256", "binding_digest"):
        with pytest.raises(ValueError):
            identity.verify_continuation(dict(payload, monthly_binding=dict(target, **{key: "changed"})))
    for injected in (dict(universe_key="changed"), dict(force=True), dict(source_cache={"failed": []}), dict(resume_attempt_id="bogus"),
                     dict(workers=2), dict(factor_names=names[:-1]), dict(definitions={})):
        with pytest.raises(ValueError):
            identity.verify_continuation(dict(payload, **injected))
    service.get_task.return_value = dict(row, remote_task_id="not-original")
    with pytest.raises(ValueError, match="grant_changed"):
        retry.bind_submission(service, state, operation, "approved")


@pytest.mark.parametrize("drift", [True, False])
def test_controlled_insert_collector_and_timeout_replay(monkeypatch, drift):
    from backend.services import dispatch_service as dispatch
    from backend.services.quantevolver.factor_metrics_scheduler import factor_metrics_scheduler as scheduler

    origin = retry.lineage.SOURCE_DISPATCH
    service = Mock()
    node = dict(node_id=route.REMOTE, api_base_url="https://verified.invalid")
    service.get_node.return_value = dict(node, api_base_url="https://changed.invalid") if drift else node
    route_info = dict(running_tasks_state="verified_idle", worker_launch={"PATH": "/native/bin"}, monthly_tools=dict(commit="approved"))
    request = dict(target_node_id=route.REMOTE, authorization_ref="HC_single_12345678", idempotency_key="stable",
                   preview_receipt_sha256="a"*64, expected_source_config_sha256="b"*64,
                   expected_recovery_digest="c"*64, expected_cache_generation=retry.lineage.INCIDENT["version"])
    operation = dict(request, source_dispatch_id=origin)
    issued = dict(operation=operation, sha256="approved")
    payload = dict(task_id="next", host_continuation=dict(grant=issued))
    existing = retry.receipt_status(dict(task_id="successor", status="unknown", remote_task_id=None,
                                         job_status="queued", publication_status="pending", job_id="next"), replayed=True)
    replay = Mock(side_effect=[None, None] if drift else [None, existing, existing])
    monkeypatch.setattr(retry, "lookup_dispatch", replay)
    monkeypatch.setattr(retry, "verify_grant", lambda _: "approved")

    async def rebuild(service, source, destination, *, submission):
        assert source == origin and destination == route.REMOTE
        submission.update(node=retry.node_snapshot(node),
                          pins={k: v for k, v in request.items() if "expected" in k or k == "preview_receipt_sha256"},
                          record=dict(ancestor_configs={"first": ("remote", "config")},
                                      node_sha256=retry.digest(retry.node_snapshot(node)),
                                      launch_sha256=retry.digest(route_info["worker_launch"]),
                                      worker_release=route_info["monthly_tools"]), destination=route_info,
                          plan=dict(dataset_binding=dict(node_id=destination)))

    monkeypatch.setattr(retry, "preview_empty_retry", rebuild)
    monkeypatch.setattr(retry, "bind_submission", lambda *args: (payload, dict(node_id=route.LOCAL)))
    monkeypatch.setattr(dispatch, "frozen_dataset_environment", lambda *_: {})
    monkeypatch.setattr(dispatch, "_custom_worker_env", lambda *_: {})
    monkeypatch.setattr(dispatch, "_require_active_dispatch_payload", Mock())
    insert = Mock()
    monkeypatch.setattr(scheduler, "continuation_job", lambda _: insert)
    monitor = Mock()
    monkeypatch.setattr(scheduler, "monitor_continuation", monitor)
    created = dict(task_id="successor", status="pending")
    service._insert_task.return_value = created
    service._launch_custom = dispatch.DispatchService._launch_custom.__get__(service)
    client = AsyncMock()
    client.create_task.side_effect = TimeoutError("response lost")
    client.list_scheduler_tasks.return_value = {"items": []}
    factory = Mock(return_value=client)
    monkeypatch.setattr(dispatch, "ComputeNodeClient", factory)
    if drift:
        with pytest.raises(ValueError, match="^continuation_destination_changed$"):
            asyncio.run(retry.submit_controlled(service, origin, request))
        service._insert_task.assert_not_called()
        factory.assert_not_called()
        monitor.assert_not_called()
        return
    first = asyncio.run(retry.submit_controlled(service, origin, request))
    assert first["status"] == "UNKNOWN" and not first["replayed"]
    service._update_observed_task_fields.assert_called_once_with(created, status="unknown")
    service._update_task_fields.assert_not_called()
    service.get_task.return_value = dict(created, task_name="monthly_continuation_next",
                                         config=service._insert_task.call_args.args[0]["config"],
                                         node_id=route.REMOTE)
    assert asyncio.run(retry.submit_controlled(service, origin, request)) == existing
    service._insert_task.assert_called_once()
    data = service._insert_task.call_args.args[0]
    assert data["retry_source"]["node_id"] == route.LOCAL and data["node_id"] == route.REMOTE
    assert data["config"]["continuation_grant"] == issued and data["_insert_metrics_job"] == insert
    assert data["verified_ancestors"]["first"] == ("remote", "config")
    client.create_task.assert_awaited_once()
    client.list_scheduler_tasks.assert_awaited_once()
    monitor.assert_called_once_with(created, payload)


def test_native_missing_worker_exit_and_live_lease(monkeypatch):
    from types import SimpleNamespace
    from backend.services.dataset_release import monthly_subprocess

    client = Mock()
    payload = dict(monthly_binding=dict(dataset_binding=dict(node_id=route.LOCAL)))
    client.get_scheduler_task = AsyncMock(return_value={"task": None})
    with pytest.raises(ValueError, match="native"):
        asyncio.run(retry.lineage._verify_native_failure(
            client, dict(remote_task_id="288", node_id=route.LOCAL), payload, {}, source=True))
    monkeypatch.setattr(route, "node_runtime_settings", lambda: SimpleNamespace(wsl_distro="dev", wsl_python="python"))
    for lease_count in (None, 1, 0):
        scan = dict(scanned=40, active=0)
        if lease_count is not None:
            scan["leases"] = lease_count
        monkeypatch.setattr(monthly_subprocess, "run_headless",
                            lambda *a, **k: SimpleNamespace(stdout=json.dumps(scan)))
        if lease_count == 0:
            assert retry.inspect_native_processes(route.LOCAL) == scan
        else:
            with pytest.raises(ValueError):
                retry.inspect_native_processes(route.LOCAL)


@pytest.mark.parametrize("expired", [True, False])
def test_approval_source_and_ancestor_lock_before_insert(monkeypatch, tmp_path, expired):
    from backend.services.quantevolver import factor_identity, factor_zero_base as lineage

    # No connection is opened. The cursor models RealDictCursor under a single transaction.
    cur = Mock()
    cur.fetchall.return_value = []
    cur.fetchone.side_effect = [None, None, None, {"job_id": "reconciled"}, None,
                                {"remote_task_id": lineage.INCIDENT["remote"], "config": {"payload": {}}},
                                {"remote_task_id": lineage.LEGACY_RETRY["remote"], "config": {"payload": {}}},
                                {"task_id": lineage.SOURCE_DISPATCH},
                                dict(node_id=route.REMOTE, api_base_url="https://verified.invalid")]
    plan = dict(dataset_binding=dict(node_id=route.LOCAL), release_id="r", manifest_sha256="a"*64,
                backtest_end="2026-12-01", binding_digest="b"*64)
    prior = dict(task_id="tip", monthly_binding=plan, factor_names=["f"])
    config = dict(payload=prior)
    source = dict(config=config, task_id=lineage.SOURCE_DISPATCH, node_id=route.LOCAL, remote_task_id="288")
    proof = dict(version=lineage.INCIDENT["version"], worker="tip",
                 ancestors=[dict(dispatch=a["dispatch"], worker=a["worker"])
                            for a in (lineage.INCIDENT, lineage.LEGACY_RETRY)])
    operation = dict(authorization_ref="HC_example_12345678", target_node_id=route.REMOTE, idempotency_key="key",
                     source_dispatch_id=source["task_id"], expected_source_config_sha256=retry.digest(config),
                     expected_recovery_digest=retry.digest(proof), expected_cache_generation=proof["version"])
    evidence = dict(original=prior, bundle={"sha256": "a"*64}, grant=dict(operation=operation, sha256="granted"),
                    projection=dict(target_node_id=route.REMOTE))
    payload = dict(monthly_binding=dict(plan, dataset_binding=dict(node_id=route.REMOTE)), factor_names=["f"],
                   task_id="new", resumed_from_task_id=source["task_id"], resume_attempt_id="tip",
                   zero_base=proof, logical_binding_digest="c"*64, host_continuation=evidence)
    evidence["receipt"] = dict(node_sha256=retry.digest(retry.node_snapshot(
        dict(node_id=route.REMOTE, api_base_url="https://verified.invalid"))))
    from datetime import datetime, timezone
    import datetime as clock

    class TestClock(datetime):
        now_value = datetime(2027, 1, 1, tzinfo=timezone.utc)

        @classmethod
        def now(cls, tz):
            return cls.now_value

    monkeypatch.setattr(clock, "datetime", TestClock)
    monkeypatch.setenv("AISTOCK_HOST_CONTINUATION_GRANTS", str(tmp_path))
    grant = dict(action=retry.AUTH_ACTION, operation=operation, status="approved", consumed=0, limit=1,
                 expires_at="2027-01-01T00:00:01+00:00")
    (tmp_path / (operation["authorization_ref"] + ".json")).write_text(json.dumps(grant))
    evidence["grant"]["sha256"] = retry.verify_grant(operation)

    def acquire(query, args):
        if expired and "FOR UPDATE" in query and args[0] == source["task_id"]:
            TestClock.now_value = datetime(2027, 1, 1, 0, 0, 2, tzinfo=timezone.utc)

    cur.execute.side_effect = acquire
    monkeypatch.setattr(compute, "cache_plan", lambda *_a, **_k: {})
    monkeypatch.setattr(compute, "generation_root", lambda _: tmp_path / "empty")
    monkeypatch.setattr(factor_identity, "verify_continuation", lambda _: prior)
    monkeypatch.setattr(transfer, "empty_generation_bundle", lambda _: evidence["bundle"])
    monkeypatch.setattr(lineage, "inspect_chain", lambda *_: (None, [dict(), dict(), proof]))
    monkeypatch.setattr(lineage, "verify_ancestor_entry", Mock())
    hashes = {item["dispatch"]: (item["remote"], retry.digest({"payload": {}}))
              for item in (lineage.INCIDENT, lineage.LEGACY_RETRY)}
    if expired:
        with pytest.raises(ValueError, match="continuation_authority_invalid"):
            compute.lock_compute_submission(cur, route.REMOTE, payload, source, hashes)
        assert "FOR SHARE" in cur.execute.call_args.args[0]
        return
    compute.lock_compute_submission(cur, route.REMOTE, payload, source, hashes)
    commands = [c.args for c in cur.execute.call_args_list]
    assert "advisory_xact_lock" in commands[0][0] and "factor-batch:" in commands[0][1][0]
    locks = [args for query, args in commands if "FOR UPDATE" in query]
    assert [args[1] for args in locks[1:]] == [route.LOCAL] * 3
    assert [args[0] for args in locks[1:]] == [*hashes, source["task_id"]]
    assert {args[0] for query, args in commands if "official-compute:" in str(args)} == {
        "official-compute:" + route.LOCAL, "official-compute:" + route.REMOTE}


def test_untrusted_projection_never_reaches_custom_insert():
    from backend.services.dispatch_service import DispatchService

    service = Mock()
    data = dict(task_type=retry.FULL, payload={"host_continuation": {"grant": "client"}})
    with pytest.raises(ValueError, match="dedicated_continuation"):
        asyncio.run(DispatchService._create_custom_task(service, data, dict(node_id=route.REMOTE)))
    service._insert_task.assert_not_called()


def test_controller_monitor_rejects_unverified_worker_before_transfer(monkeypatch):
    from backend.services.quantevolver import factor_metrics_scheduler as metrics

    instance = metrics.FactorMetricsScheduler()
    instance._dispatch_service = Mock(spec=["get_task", "get_task_results"])
    instance._dispatch_service.get_task.return_value = dict(
        status="success", node_id=route.REMOTE, config={"payload": {}}, task_id="successor")
    instance._dispatch_service.get_task_results = AsyncMock(return_value={
        "latest_result": dict(success=True, published_generation=retry.lineage.INCIDENT["version"])})
    instance._update_job_status = Mock()
    promote = Mock()
    monkeypatch.setattr(transfer, "pull_completed_monthly", promote)
    instance._monitor_dispatch_task("worker", None, "successor", False, None,
                                    {"required_version": retry.lineage.INCIDENT["version"]})
    promote.assert_not_called()
    assert instance._update_job_status.call_args.args[1] == "failed"
    assert instance._update_job_status.call_args.args[2]["error"] == "continuation_result_unpublishable"
    assert instance._update_job_status.call_args.args[2]["publication_status"] == "failed"


@pytest.mark.parametrize("scenario", ["missing", "corrupt", "dead_unit_live", "unknown", "stale", "idle"])
def test_embedded_native_ledger_probe(monkeypatch, tmp_path, scenario):
    import hashlib
    import os
    import subprocess
    from types import SimpleNamespace
    from backend.services.dataset_release import monthly_subprocess
    from backend.services.quantevolver import qe_wsl_workload_guard as guard

    runtime = tmp_path / "user"
    folder = runtime / "aistock-qe-memory"
    folder.mkdir(parents=True)
    ledger = folder / "leases.json"
    key = hashlib.sha256(b"native-operation").hexdigest()
    entry = dict(pid=123, start="456", unit="qe-job-" + key[:40] + ".scope", peak_bytes=100, kind="cpu")
    if scenario != "missing":
        ledger.write_text("{" if scenario == "corrupt" else json.dumps({} if scenario == "idle" else {key: entry}))
    monkeypatch.setattr(route, "node_runtime_settings", lambda: SimpleNamespace(wsl_distro="dev", wsl_python="python"))
    monkeypatch.setattr(os, "getuid", lambda: runtime.stat().st_uid, raising=False)
    monkeypatch.setattr(os, "getpid", lambda: 9999)
    for pid in ("1", "2"):
        root = tmp_path / "proc" / pid
        root.mkdir(parents=True)
        (root / "cmdline").write_bytes(b"sleep")
        (root / "cgroup").write_bytes(b"0::/idle")
    parent = dict(LoadState="loaded", ActiveState="active", ControlGroup="/user.slice/x/qe-training.slice",
                  MemoryHigh="infinity", MemoryMax=str(guard.MEMORY_BYTES), MemorySwapMax=str(guard.SWAP_BYTES))
    scope = dict(LoadState="loaded", ActiveState={"dead_unit_live": "active", "unknown": "uncertain"}.get(
        scenario, "inactive"))

    def run(command, *, input, **kwargs):
        script = input.decode().replace("Path('/run/user') / str(os.getuid())", "runtime_dir")
        script = script.replace("Path('/proc')", "proc_dir").replace('Path(f"/proc/', 'Path(f"{proc_dir}/')
        script = script.replace("parent = show_unit(SLICE, env)", "show_unit = probe_unit\nparent = show_unit(SLICE, env)")
        output = []
        scope_env = dict(runtime_dir=runtime, proc_dir=tmp_path / "proc", print=output.append,
                         probe_unit=lambda unit, env: parent if unit == guard.SLICE else scope)
        try:
            exec(script, scope_env)
        except (RuntimeError, OSError, ValueError) as error:
            raise subprocess.CalledProcessError(1, command) from error
        return SimpleNamespace(stdout=output[0])

    monkeypatch.setattr(monthly_subprocess, "run_headless", run)
    if scenario in ("idle", "stale"):
        assert retry.inspect_native_processes(route.LOCAL)["leases"] == 0
    else:
        reason = "native_job_active" if scenario == "dead_unit_live" else "native_observation_unavailable"
        with pytest.raises(ValueError, match="^continuation_" + reason + "$"):
            retry.inspect_native_processes(route.LOCAL)


def test_jobless_retry_archived_before_worker_claim_blocks_controlled_submission(monkeypatch):
    source = retry.lineage.SOURCE_DISPATCH
    plan = dict(dataset_binding=dict(node_id=route.LOCAL), release_id="r", manifest_sha256="a"*64,
                backtest_end="2026-12-01")
    legacy = dict(monthly_binding=plan, resumed_from_task_id=source, task_id="legacy-worker", factor_names=["alpha"])
    cur = Mock()
    # No worker staging claim exists. Only the cache and physical staging checks are isolated.
    monkeypatch.setattr(compute, "cache_plan", Mock())
    monkeypatch.setattr(compute, "_submission_conflict", Mock(return_value=None))
    legacy["resume_attempt_id"] = "source-worker"
    prior = dict(legacy, task_id="source-worker")
    original = dict(config=dict(payload=prior), node_id=route.LOCAL, task_id=source, remote_task_id="288")
    cur.fetchone.side_effect = [None, None, {"task_id": source}]
    admission.admit_dispatch(cur, dict(config=dict(payload=legacy), node_id=route.LOCAL, task_type=retry.FULL,
                                      retry_source=original), "legacy")
    commands = cur.execute.call_args_list
    assert "advisory_xact_lock" in commands[0].args[0]
    query, params = commands[-1].args
    assert "INSERT INTO market.ingestion_jobs" in query
    summary = json.loads(params[1])
    assert summary["dispatch_task_id"] == "legacy" and summary["resumed_from_task_id"] == source
    archived = Mock()
    archived.fetchall.side_effect = [[], [dict(job_id=params[0])]]
    with pytest.raises(ValueError, match="continuation_receipt_archived"):
        retry.existing_dispatch(archived, dict(source_dispatch_id=source, authorization_ref="ref", idempotency_key="key"))
    assert "summary ->> 'resumed_from_task_id'" in archived.execute.call_args.args[0]
    target = dict(legacy, monthly_binding=dict(plan, dataset_binding=dict(node_id=route.REMOTE)),
                  host_continuation={"grant": {}})
    cur.fetchone.side_effect = [None, dict(job_id=params[0])]
    with pytest.raises(ValueError, match="continuation_successor_consumed"):
        compute.lock_compute_submission(cur, route.REMOTE, target)
    assert commands[0].args == cur.execute.call_args_list[-3].args


@pytest.mark.parametrize("state", ["unknown", "queued", "failed", "success"])
def test_archived_successor_blocks_legacy_retry_under_common_lock(state):
    cur = Mock()
    cur.fetchone.side_effect = [None, dict(job_id="consumed", status=state)]
    plan = dict(dataset_binding=dict(node_id=route.LOCAL), release_id="r", manifest_sha256="a"*64,
                backtest_end="2026-12-01")
    payload = dict(monthly_binding=plan, resumed_from_task_id=retry.lineage.SOURCE_DISPATCH, factor_names=["alpha"])
    with pytest.raises(ValueError, match="^continuation_successor_consumed$"):
        compute.lock_compute_submission(cur, route.LOCAL, payload)
    commands = cur.execute.call_args_list
    assert "advisory_xact_lock" in commands[0].args[0]
    assert "infra.dispatch_tasks" in commands[1].args[0]
    assert "market.ingestion_jobs" in commands[2].args[0]
    assert "continuation_grant" in commands[2].args[0]
    assert commands[2].args[1] == (retry.lineage.SOURCE_DISPATCH,) * 2


@pytest.mark.parametrize("match", ["exact", "ambiguous", "different", "interrupted"])
def test_recovery_attaches_only_one_matching_native_attempt(monkeypatch, match):
    from unittest.mock import MagicMock
    from backend.services import dispatch_service as dispatch
    from backend.services.quantevolver.factor_metrics_scheduler import factor_metrics_scheduler as scheduler

    service = Mock()
    service.get_node.return_value = dict(node_id=route.REMOTE, api_base_url="https://verified.invalid")
    grant = dict(operation=dict(target_node_id=route.REMOTE, idempotency_key="one"))
    payload = dict(task_id="worker", host_continuation=dict(grant=grant))
    config = dict(continuation_grant=grant, payload=payload, endpoint_sha256=retry.digest("https://verified.invalid"))
    task = dict(task_id="dispatch", task_name="monthly_continuation_worker", node_id=route.REMOTE,
                config=config, status="unknown")
    service.get_task.return_value = task
    request = retry.custom_scheduler_request(task, retry.FULL, payload, {})
    native = dict(request, status="running", id=99)
    client = AsyncMock()
    client.list_scheduler_tasks.return_value = dict(items=[native, native] if match == "ambiguous" else [native])
    if match == "different":
        native["payload"] = dict(payload, host_continuation=dict(grant={"operation": {}}))
    client.get_scheduler_task.return_value = dict(task=native)
    monkeypatch.setattr(dispatch, "ComputeNodeClient", lambda _: client)
    conn = MagicMock()
    monkeypatch.setattr(dispatch, "get_conn", lambda **kwargs: conn)
    monitor = Mock()
    monkeypatch.setattr(scheduler, "monitor_continuation", monitor)
    if match == "interrupted":
        service.publish_task_observation.side_effect = RuntimeError("controller interrupted after commit")
        with pytest.raises(RuntimeError, match="after commit"):
            asyncio.run(retry.reconcile_unknown(service, "dispatch"))
        assert task["remote_task_id"] == "99"
        monitor.assert_not_called()
        service._start_collector.assert_not_called()
        service.publish_task_observation.side_effect = None
        receipt = dict(dispatch_status="running", job_status="queued", task_id="dispatch", remote_task_id="99",
                       publication_status="pending")
        assert asyncio.run(retry.replay_receipt(service, grant["operation"], receipt)) == receipt
        monitor.assert_called_once_with(task, payload)
        service._start_collector.assert_called_once_with("dispatch", client, "99")
        client.create_task.assert_not_awaited()
        client.list_scheduler_tasks.assert_awaited_once()
        service._active_collectors = {}
        asyncio.run(retry.observe_continuation(service, dict(task, continuation_worker="worker",
                                                            endpoint_sha256=config["endpoint_sha256"]),
                                                service.get_node.return_value))
        assert monitor.call_count == service._start_collector.call_count == 2
        service._active_collectors["dispatch"] = Mock()
        service._active_collectors["dispatch"].done.return_value = False
        monkeypatch.setattr(scheduler, "continuation_monitored", Mock(return_value=True))
        asyncio.run(retry.observe_continuation(service, dict(task, continuation_worker="worker",
                                                            endpoint_sha256=config["endpoint_sha256"]),
                                                service.get_node.return_value))
        assert monitor.call_count == service._start_collector.call_count == 2
        client.list_scheduler_tasks.assert_awaited_once()
        client.create_task.assert_not_awaited()
        return
    recovered = asyncio.run(retry.reconcile_unknown(service, "dispatch"))
    client.create_task.assert_not_awaited()
    assert recovered == (match == "exact")
    if recovered:
        assert task["remote_task_id"] == "99" and task["status"] == "running"
        service._start_collector.assert_called_once_with("dispatch", client, "99")
        monitor.assert_called_once_with(task, payload)
        assert asyncio.run(retry.reconcile_unknown(service, "dispatch"))
        client.list_scheduler_tasks.assert_awaited_once()
    else:
        conn.assert_not_called()
        service._start_collector.assert_not_called()
        monitor.assert_not_called()


@pytest.mark.parametrize("verified", [True, False])
def test_cold_replay_consumes_persisted_dispatch_success(monkeypatch, verified):
    from collections import OrderedDict
    from concurrent.futures import Future

    from backend.services import dispatch_service as dispatch
    from backend.services.quantevolver import factor_metrics_scheduler as metrics

    operation = dict(target_node_id=route.REMOTE, idempotency_key="one")
    grant = dict(operation=operation)
    payload = dict(task_id="worker", host_continuation=dict(grant=grant), factor_names=["f"],
                   monthly_binding=dict(binding_digest="binding"), zero_base=dict(version="v"))
    endpoint = "https://verified.invalid"
    config = dict(continuation_grant=grant, payload=payload, endpoint_sha256=retry.digest(endpoint))
    task = dict(task_id="dispatch", task_name=retry.continuation_name("worker"), node_id=route.REMOTE,
                config=config, remote_task_id="99", status="success")
    existing = retry.receipt_status(dict(task, job_id="worker", job_status="running",
                                         publication_status="pending"), replayed=True)

    # Dispatch committed success, then the controller died before job publication.
    monkeypatch.setattr(dispatch.DispatchService, "_task_observations", OrderedDict())
    monkeypatch.setattr(dispatch, "time", Mock(monotonic=Mock(side_effect=[0.0, 66.0])))
    scheduler = metrics.FactorMetricsScheduler()
    monkeypatch.setattr(metrics, "factor_metrics_scheduler", scheduler)
    service = scheduler._dispatch_service
    client = AsyncMock()
    monkeypatch.setattr(dispatch, "ComputeNodeClient", lambda _: client)
    monkeypatch.setattr(service, "get_node", Mock(return_value=dict(node_id=route.REMOTE, api_base_url=endpoint)))
    monkeypatch.setattr(service, "get_task", Mock(return_value=task))
    monkeypatch.setattr(service, "_start_collector", Mock())
    result = dict(success=True, published_generation="v")
    monkeypatch.setattr(service, "get_task_results", AsyncMock(return_value=dict(latest_result=result)))
    scheduler._update_job_status = Mock()
    def check_publication(expected, latest):
        scheduler._update_job_status.assert_not_called()
        if not verified:
            raise ValueError("publication rejected")

    verify = Mock(side_effect=check_publication)
    monkeypatch.setattr(compute, "verify_terminal_publication", verify)

    # Run the submitted monitor outside the replay event loop, just as the executor does.
    future = Future()
    submit = Mock(return_value=future)
    monkeypatch.setattr(scheduler._executor, "submit", submit)
    assert not service._task_observations
    receipt = asyncio.run(retry.replay_receipt(service, operation, existing))
    assert receipt["submission_status"] == "CONFIRMED"
    assert receipt["status"] == "running" and receipt["publication_status"] == "pending"
    assert asyncio.run(retry.replay_receipt(service, operation, existing)) == receipt
    scheduler._update_job_status.assert_not_called()
    submit.assert_called_once()
    monitor, *args = submit.call_args.args
    future.set_result(monitor(*args))

    client.create_task.assert_not_called()
    service._start_collector.assert_not_called()
    service.get_task_results.assert_awaited_once_with("dispatch")
    verify.assert_called_once_with(compute.metric_publication_expectation(payload), result)
    scheduler._update_job_status.assert_called_once()
    worker, status, summary = scheduler._update_job_status.call_args.args
    assert worker == "worker"
    assert status == ("success" if verified else "failed")
    assert summary["publication_status"] == ("published" if verified else "failed")
    if not verified:
        assert summary["error"] == "publication rejected"


@pytest.mark.parametrize("job,publication,expected", [
    ("failed", "pending", "failed"), ("running", "pending", "running"),
    ("success", "published", "success"), ("success", None, "unknown")])
def test_replay_requires_confirmed_business_publication(job, publication, expected):
    cur = Mock()
    operation = dict(idempotency_key="one", authorization_ref="HC_approved", source_dispatch_id="source")
    cur.fetchall.return_value = [dict(task_id="dispatch", status="success", remote_task_id="99",
                                     grant=dict(operation=operation), job_id="worker", job_status=job,
                                     publication_status=publication)]
    receipt = retry.existing_dispatch(cur, operation)
    assert "market.ingestion_jobs" in cur.execute.call_args.args[0]
    assert receipt["dispatch_status"] == "success" and receipt["job_id"] == "worker"
    assert receipt["job_status"] == job and receipt["status"] == expected
    assert (receipt["publication_status"] == "published") == (expected == "success")


def test_continuation_history_contains_dataset_and_frozen_identity(monkeypatch):
    from backend.services.quantevolver.factor_metrics_scheduler import factor_metrics_scheduler as scheduler

    plan = dict(release_id="release", binding_digest="f"*64, dataset_binding={"node_id": route.REMOTE})
    payload = dict(task_id="worker", factor_names=["value"], monthly_binding=plan, zero_base=dict(version="v"),
                   host_continuation=dict(grant={"operation": {}}), host_runtime_binding=dict(node_id=route.REMOTE),
                   resumed_from_task_id=retry.lineage.SOURCE_DISPATCH)
    cur = Mock()
    data = dict(node_id=route.REMOTE, task_type=retry.FULL, config=dict(payload=payload),
                _insert_metrics_job=scheduler.continuation_job(payload))
    monkeypatch.setattr(admission, "lock_compute_submission", Mock())
    admission.admit_dispatch(cur, data, "dispatch")
    query, params = cur.execute.call_args.args
    assert "'init'" in query and params[0] == "worker"
    summary = json.loads(params[1])
    assert summary["dataset"] == "factor_metrics_compute" and summary["dispatch_task_id"] == "dispatch"
    assert summary["job_type"] == "factor_metrics_compute" and summary["mode"] == "host_continuation"
    assert summary["binding_digest"] == plan["binding_digest"] and summary["release_id"] == "release"
    assert summary["publication_status"] == "pending" and summary["required_version"] == "v"
    assert summary["resumed_from_task_id"] == retry.lineage.SOURCE_DISPATCH
