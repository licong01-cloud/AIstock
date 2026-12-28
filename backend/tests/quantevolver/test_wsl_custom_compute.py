"""No node, database, catalog, model or factor execution in these tests."""
import asyncio
import json
import os
import sys
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from backend.scripts import run_correlation_compute_wsl, run_official_evaluation_wsl, run_official_factor_full_compute_wsl
from backend.services.quantevolver import factor_zero_base as recovery
from backend.services.quantevolver import wsl_custom_compute as scope

G = scope.GIB


@pytest.mark.parametrize("runner", [run_correlation_compute_wsl, run_official_evaluation_wsl,
                                    run_official_factor_full_compute_wsl])
@pytest.mark.parametrize("failure", ["control", "launch", "oom"])
def test_bootstrap_before_any_business_import(monkeypatch, tmp_path, capsys, runner, failure):
    payload = tmp_path / "input.json"
    payload.write_text('{"task_type":"official_factor_full_compute"}')
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(payload)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda operation: None)
    monkeypatch.setattr(scope, "current_group", lambda: scope.guard.API_GROUP)
    monkeypatch.setattr(scope.guard, "validate_control_limits", lambda group: None)
    monkeypatch.setattr(scope, "ROOT", tmp_path)
    control = tmp_path / scope.guard.API_GROUP.lstrip("/")
    control.mkdir(parents=True)
    for key in ("memory.max", "memory.swap.max"):
        (control / key).write_text(str(4 * G))
    monkeypatch.setattr(scope.guard, "process_start", lambda pid: "42")
    monkeypatch.setattr(os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(os, "getpgrp", os.getpid, raising=False)
    monkeypatch.setattr(os, "getsid", lambda _: os.getpid(), raising=False)
    monkeypatch.delenv("AISTOCK_CUSTOM_SCOPE", raising=False)
    monkeypatch.setattr(scope, "_scope", None)
    monkeypatch.setattr(scope, "_peak", scope.PEAK)
    reservation = Mock()
    monkeypatch.setattr(scope, "reserve", reservation)

    def execute(binary, args, env):
        assert binary == "/usr/bin/systemd-run"
        assert {"--user", "--scope", "--slice=qe-training.slice", "--same-dir"} <= set(args)
        assert args[-3:] == [sys.executable, runner.__file__, str(payload)]
        assert f"--property=MemoryMax={20 * G}" in args
        assert f"--property=MemorySwapMax={16 * G}" in args
        if failure == "launch":
            raise OSError("scope bus unavailable")
        if failure == "oom":
            raise SystemExit(137)
        monkeypatch.setenv("AISTOCK_CUSTOM_SCOPE", env["AISTOCK_CUSTOM_SCOPE"])
        monkeypatch.setattr(scope, "Path", lambda _: tmp_path)
        (tmp_path / "aistock-qe-memory").mkdir()
        (tmp_path / "aistock-qe-memory/leases.json").write_text("{}")
        scope.enter({})

    monkeypatch.setattr(os, "execve", execute)
    if failure == "oom":
        with pytest.raises(SystemExit) as error:
            runner.main()
        assert error.value.code == 137
    else:
        assert runner.main() == 1
        row = json.loads(capsys.readouterr().out.splitlines()[-1])
        result = row.get("data", row)
        assert result["success"] is False
        assert ("identity_mismatch" if failure == "control" else "scope bus unavailable") in result["error"]
    reservation.assert_called_once()


@pytest.mark.parametrize("job_max,used,parent_used,available,expected", [
    (4, 0, 0, 57, 0), (12, 0, 0, 57, 1), (20, 5, 5, 57, 3),
    (20, 1, 49, 57, 0), (20, 0, 0, 14, 1), (20, 0, 0, 57, 3),
])
def test_budget(job_max, used, parent_used, available, expected):
    job = {"max": job_max * G, "current": used * G}
    parent = {"max": 56 * G, "current": parent_used * G}
    proof = scope.budget(job, parent, available * G, 8, 4 * G, 4 * G)
    assert proof["effective_max_workers"] == expected
    assert proof["effective_cgroup_limit_bytes"] == job_max * G
    assert proof["parent_slice_headroom_bytes"] == (56 - parent_used) * G


def test_kernel_readback_and_drift(monkeypatch, tmp_path, capsys):
    job = tmp_path / "qe-training.slice" / "qe-job-fixture.scope"
    job.mkdir(parents=True)
    for group, ram, swap in [(job, 12, 4), (job.parent, 56, 32)]:
        for key, value in {"max": ram, "current": 1, "swap.max": swap, "swap.current": 1}.items():
            (group / ("memory." + key)).write_text(str(value * G))
    monkeypatch.setattr(scope, "_scope", job)
    monkeypatch.setattr(scope, "last_proof", None)
    monkeypatch.setattr(scope, "ROOT", tmp_path)
    monkeypatch.setattr(scope, "current_group", lambda: "/qe-training.slice/qe-job-fixture.scope")
    monkeypatch.setattr(scope.guard, "memory_snapshot", lambda group: {"available": 57 * G})
    assert scope.capacity(8, base=4 * G) == 1
    assert json.loads(capsys.readouterr().out)["job"]["swap.current"] == G
    (job.parent / "memory.max").write_text(str(4 * G))
    with pytest.raises(RuntimeError, match="limits_mismatch"):
        scope.capacity(1)


def test_exit_receipt_must_be_terminal_and_bound():
    row = dict(task_id="286", success=False, returncode=-9)
    assert scope.failed_exit({"items": [row]}, "286")
    for rows in ([], [row, row], [dict(row, success=True)], [dict(row, returncode=0)], [dict(row, task_id="287")]):
        assert not scope.failed_exit({"items": rows}, "286")


@pytest.fixture
def empty(tmp_path, monkeypatch):
    from backend.services.quantevolver import official_factor_batch_compute_service as service

    monkeypatch.setattr(service, "OFFICIAL_FACTOR_CACHE_ROOT", tmp_path)
    plan = dict(binding_digest="a" * 64, release_id="release", manifest_sha256="b" * 64, pit_version="pit")
    plan["dataset_binding"] = {"node_id": "node", "binding_sha256": "a" * 64}
    names = [f"f{i}" for i in range(606)]
    payload = dict(**plan, monthly_binding=plan, factor_names=names, task_id="worker",
                   definitions={str(i): {"digest": str(i)} for i in range(606)}, compute_isolation=scope.CONTRACT)
    root = recovery.generation_root(plan) / ("c" * 32) / "factor_values"
    (root / "single").mkdir(parents=True)
    (root / "checkpoints").mkdir()
    (root.parent / "base.json").write_text("null")
    receipt = service.OfficialFactorComputeProgressReceipt("worker")
    receipt._path = root / "checkpoints/worker.progress.json"
    receipt.frozen_batch = recovery.frozen(payload)
    receipt.observe(dict(type="factor_plan_ready", eligible_count=606))
    return root, payload


def test_reuses_logical_batch_once_without_fabricating_checkpoint(empty):
    root, prior = empty
    old = next((root / "checkpoints").iterdir())
    before = old.read_bytes()
    task = dict(remote_task_id="286", task_id="original", node_id="node")
    client = Mock()
    client.get_scheduler_task = AsyncMock(return_value={"task": dict(id=286, status="fail", payload=prior)})
    client.get_scheduler_results = AsyncMock(return_value={"items": [dict(task_id=286, success=False, returncode=-9)]})
    payload = dict(prior, task_id="second", resumed_from_task_id="original", resume_attempt_id="worker")
    asyncio.run(recovery.verify_retry(client, task, prior, payload))
    assert recovery.claim(payload) == (root, None)
    assert old.read_bytes() == before
    assert list(root.parent.parent.iterdir()) == [root.parent]
    assert not recovery.attempt_path(prior["monthly_binding"], "worker").exists()
    with pytest.raises(ValueError):
        recovery.claim(payload)


@pytest.mark.parametrize("change", ["base", "meta", "file", "progress", "binding_digest", "manifest_sha256",
                                    "pit_version", "release_id", "roster", "worker", "active"])
def test_dirty_or_different_batch_refused(empty, change):
    root, payload = empty
    worker = "worker"
    if change == "base":
        (root.parent / "base.json").write_text('"published"')
    elif change == "file":
        (root / "single/x").touch()
    elif change == "meta":
        (root / "_meta.json").write_text("{}")
    elif change in ("progress", "active"):
        path = next((root / "checkpoints").iterdir())
        data = json.loads(path.read_bytes())
        if change == "progress":
            data["completed_count"] = 1
        else:
            data["active_factor_names"] = ["x"]
        path.write_text(json.dumps(data))
    elif change == "roster":
        payload["factor_names"].reverse()
    elif change == "worker":
        worker = "foreign"
    else:
        payload[change] = "wrong"
    with pytest.raises((ValueError, OSError)):
        recovery.inspect_empty(payload, worker)


def test_orphan_requires_native_and_runtime_evidence(empty, monkeypatch, tmp_path):
    root, payload = empty
    state = tmp_path / "state"
    (state / "logs/_pids").mkdir(parents=True)
    (state / "data").mkdir()
    task = dict(id=286, status="running", name="pinned", payload=payload, task_type="official_evaluation")
    raw = json.dumps(task).encode()
    (state / "data/tasks.jsonl").write_bytes(raw)
    (state / "data/results.jsonl").touch()
    (state / "logs/286.log").write_bytes(b"started")
    monkeypatch.setattr(recovery, "INCIDENT", dict(dispatch="dispatch", worker="worker", remote="286",
                        binding=payload["binding_digest"], native=recovery.sha(raw), log=recovery.sha(b"started")))
    recovery.INCIDENT["batch"] = recovery.frozen(payload)
    recovery.INCIDENT["version"] = root.parent.name
    progress = root / "checkpoints/worker.progress.json"
    data = json.loads(progress.read_bytes())
    data["frozen_batch"] = recovery.frozen(payload)
    progress.write_text(json.dumps(data))
    recovery.INCIDENT["progress"] = recovery.sha(progress.read_bytes())
    original = dict(task_id="dispatch", status="running", remote_task_id="286", config={"payload": payload},
                    task_type="official_factor_full_compute", node_id="node")
    client = Mock()
    client.get_scheduler_task = AsyncMock(return_value={"task": task})
    client.get_scheduler_results = AsyncMock(return_value={"items": []})
    client.proxy_request = AsyncMock(return_value=Mock())
    from backend.scripts import inspect_custom_compute_orphan_wsl as probe

    def evidence(path, status):
        assert status == "running"
        row = probe.orphan_record(path, recovery.INCIDENT)
        return dict(remote="286", native=recovery.sha(raw), log=recovery.sha(b"started"),
                    payload=recovery.sha(json.dumps(row["payload"], sort_keys=True, separators=(",", ":")).encode()),
                    name=row["name"], task_type=row["task_type"])

    pid = state / "logs/_pids/286.pid.json"
    pid.touch()
    with pytest.raises(ValueError):
        asyncio.run(recovery.reconcile_orphan(client, original, state, evidence))
    pid.unlink()
    with pytest.raises(ValueError):
        asyncio.run(recovery.reconcile_orphan(client, original, state, lambda *_: False))
    client.proxy_request.assert_not_called()
    client.get_scheduler_task.side_effect = [{"task": task}, {"task": dict(task, status="fail")}]
    assert asyncio.run(recovery.reconcile_orphan(client, original, state, evidence)) == "reconciled_failed"
    client.proxy_request.assert_awaited_once()


@pytest.mark.parametrize("status", ["fail", "running"])
def test_first_observation_terminal_without_waiting_for_sync_timeout(monkeypatch, status):
    from backend.services import dispatch_service as dispatch

    service = dispatch.DispatchService()
    task = dict(task_id="dispatch", remote_task_id="286", node_id="local", status="running",
                task_type="official_factor_full_compute")
    snapshot = dict(tasks=[task], nodes=[dict(node_id="local", api_base_url="isolated")])
    monkeypatch.setattr(dispatch, "get_conn", Mock(return_value=MagicMock()))
    client = Mock()
    client.get_task_progress = AsyncMock(return_value={"status": status})
    client.get_scheduler_results = AsyncMock(return_value={"items": [
        dict(task_id=286, returncode=-9, success=False)]})
    monkeypatch.setattr(dispatch, "ComputeNodeClient", lambda url: client)
    monkeypatch.setattr(service, "publish_task_observation", Mock())
    update = Mock(return_value=dict(task, status="failed"))
    monkeypatch.setattr(service, "_update_observed_task_fields", update)
    monkeypatch.setattr(service, "_add_event", Mock())
    asyncio.run(service.sync_running_tasks(snapshot=snapshot))
    assert update.call_args.kwargs["status"] == "failed"
    assert update.call_args.kwargs["finished_at"]
    assert not service._sync_fail_counts.get("dispatch")
    assert client.get_scheduler_results.await_count == int(status == "running")


def test_contention_stops_before_submission():
    from backend.services.quantevolver.factor_compute_preflight import lock_compute_submission

    cursor = Mock()
    cursor.fetchone.return_value = {"task_id": "sibling"}
    with pytest.raises(ValueError, match="active"):
        lock_compute_submission(cursor, "node", {"resumed_from_task_id": "old"})
    assert "pg_advisory_xact_lock" in cursor.execute.call_args_list[0].args[0]
    assert cursor.execute.call_args_list[1].args[1] == ("node", "old")


def test_controller_requires_business_job_failure():
    from backend.services.quantevolver.factor_compute_preflight import lock_compute_submission

    cur = Mock()
    cur.fetchone.side_effect = [None, None]
    payload = {"zero_base": {"worker": recovery.INCIDENT["worker"]},
               "resumed_from_task_id": recovery.INCIDENT["dispatch"]}
    with pytest.raises(ValueError, match="business"):
        lock_compute_submission(cur, "node", payload)
    assert "FOR UPDATE" in cur.execute.call_args.args[0]


@pytest.mark.parametrize("state", ["running", "queued", "success", "canceled", "unknown"])
def test_timeout_or_missing_pid_never_grants_retry(empty, state):
    _, prior = empty
    original = dict(task_id="dispatch", remote_task_id="286", node_id="node")
    client = Mock()
    client.get_scheduler_task = AsyncMock(return_value={"task": dict(id=286, status=state, payload=prior)})
    client.get_scheduler_results = AsyncMock(return_value={"items": []})
    payload = dict(prior, resumed_from_task_id="dispatch")
    with pytest.raises(ValueError, match="native failure"):
        asyncio.run(recovery.verify_retry(client, original, prior, payload))
    client.get_scheduler_results.assert_not_awaited()
    assert "zero_base" not in payload


def test_manager_identity_and_session_survive_reexec(monkeypatch, tmp_path, capsys):
    import hashlib

    monkeypatch.setattr(scope, "ROOT", tmp_path)
    monkeypatch.setattr(scope, "_scope", None)
    monkeypatch.setattr(scope, "last_proof", None)
    monkeypatch.setattr(os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(os, "getpgrp", os.getpid, raising=False)
    monkeypatch.setattr(os, "getsid", lambda _: os.getpid(), raising=False)
    monkeypatch.setattr(scope.guard, "process_start", lambda pid: "42")
    monkeypatch.setattr(scope.guard, "memory_snapshot", lambda _: {"available": 57 * G})
    identity = hashlib.sha256(f"{os.getpid()}:42".encode()).hexdigest()
    unit = f"qe-job-{identity[:40]}.scope"
    group = f"/user.slice/user-1000.slice/user@1000.service/qe.slice/{scope.guard.SLICE}/{unit}"
    target = tmp_path / group.lstrip("/")
    target.mkdir(parents=True)
    runtime = tmp_path / "runtime"
    leases = runtime / "aistock-qe-memory/leases.json"
    leases.parent.mkdir(parents=True)
    record = dict(unit=unit, pid=os.getpid(), start="42", peak_bytes=scope.PEAK, kind="cpu")
    leases.write_text(json.dumps({identity: record}))
    monkeypatch.setenv("AISTOCK_CUSTOM_SCOPE", identity)
    monkeypatch.setattr(scope, "Path", lambda _: runtime)
    monkeypatch.setattr(scope, "current_group", lambda: group)
    for path, ram, swap in [(target, 20, 16), (target.parent, 56, 32)]:
        for field, amount in {"max": ram, "current": 0, "swap.max": swap, "swap.current": 0}.items():
            (path / ("memory." + field)).write_text(str(amount * G))
        (path / "memory.high").write_text("max")
    payload = {"workers": 8, "max_workers": 1}
    scope.enter(payload)
    assert json.loads(capsys.readouterr().out)["cgroup"] == group
    assert payload == {"workers": 3, "max_workers": 1}
    assert (target / "memory.oom.group").read_text() == "1"
    monkeypatch.setattr(scope, "current_group", lambda: scope.guard.API_GROUP)
    with pytest.raises(RuntimeError, match="identity_mismatch"):
        scope.enter(payload)


def test_changed_native_status_and_frozen_digest_are_rechecked(empty):
    root, prior = empty
    original = dict(task_id="original", remote_task_id="286", node_id="node")
    client = Mock()
    client.get_scheduler_task = AsyncMock(return_value={"task": dict(id=286, status="fail", payload=prior)})
    client.get_scheduler_results = AsyncMock(return_value={"items": []})
    payload = dict(prior, resumed_from_task_id="original")
    with pytest.raises(ValueError, match="native crash"):
        asyncio.run(recovery.verify_retry(client, original, prior, payload))
    changed = dict(payload, factor_names=payload["factor_names"][::-1])
    with pytest.raises(ValueError, match="full retry"):
        asyncio.run(recovery.verify_retry(client, original, prior, changed))
    assert not (root.parent / "recovery.json").exists()


def test_worker_claim_precedes_publish_only_lookup(empty, monkeypatch):
    from backend.services.quantevolver import monthly_factor_plan as monthly
    from backend.services.quantevolver import official_factor_batch_compute_service as service

    root, original = empty
    request = dict(original, resume_attempt_id="worker", resumed_from_task_id="original",
                   task_id="new", start_date="2026-01-01", end_date="2026-01-05", factor_data_dir="/fixture")
    _, request["zero_base"] = recovery.inspect_empty(original, "worker")
    monkeypatch.setattr(monthly, "verify_worker", lambda config: None)
    monkeypatch.setenv("AISTOCK_DATASET_BINDING_SHA256", "a" * 64)
    monkeypatch.setattr(service, "assert_wsl_runtime", lambda operation: None)
    worker = service.OfficialFactorBatchComputeService()
    worker._recover_metric_publication = lambda *args: pytest.fail("zero base must not require an attempt index")
    worker._assert_official_cache_root = Mock(side_effect=RuntimeError("before any data"))
    with pytest.raises(RuntimeError, match="before any data"):
        worker.compute(request)
    assert worker._generation_dir == root
    assert json.loads((root.parent / "recovery.json").read_bytes())["attempt"] == "new"
