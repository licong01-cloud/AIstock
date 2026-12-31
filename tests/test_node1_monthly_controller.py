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
    monkeypatch.setattr(retry, "verify_worker", lambda v: True)
    monkeypatch.setattr(retry, "preview", lambda plan: {})
    monkeypatch.setattr(retry, "logical_inputs", lambda plan: [plan["execution"], plan["rule_digest"]])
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
